// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "exprs/function/cast/cast_base.h"

#include <algorithm>
#include <cstdint>
#include <utility>

#include "common/exception.h"
#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_struct.h"
#include "runtime/runtime_state.h"
#include "util/jsonb_writer.h"
#include "util/simd/bits.h"
namespace doris::CastWrapper {

bool has_masked_row(const NullMap::value_type* null_map, size_t rows) {
    return std::any_of(null_map, null_map + rows,
                       [](const NullMap::value_type value) { return value != 0; });
}

ChildNullMask build_child_null_mask(const NullMap::value_type* parent_null_map,
                                    const IColumn::Offsets64* offsets, const ColumnPtr& child) {
    if (parent_null_map == nullptr) {
        return {.column = child, .null_map = nullptr, .mask_holder = nullptr};
    }
    const size_t rows = offsets == nullptr ? child->size() : offsets->size();
    if (!has_masked_row(parent_null_map, rows)) {
        return {.column = child, .null_map = nullptr, .mask_holder = nullptr};
    }

    auto mask = ColumnUInt8::create(child->size(), 0);
    auto& mask_data = mask->get_data();
    if (offsets == nullptr) {
        // The children of a STRUCT share the rows of their parent.
        std::copy_n(parent_null_map, rows, mask_data.begin());
    } else {
        // ARRAY and MAP children are flattened, so the NULL of a row has to be expanded to every
        // element/entry that belongs to it.
        for (size_t row = 0; row < rows; ++row) {
            if (parent_null_map[row] == 0) {
                continue;
            }
            const size_t first_child = row == 0 ? 0 : (*offsets)[row - 1];
            std::fill(mask_data.begin() + first_child, mask_data.begin() + (*offsets)[row], 1);
        }
    }

    const auto* nullable_child = check_and_get_column<ColumnNullable>(child.get());
    if (nullable_child == nullptr) {
        return {.column = child, .null_map = mask_data.data(), .mask_holder = std::move(mask)};
    }

    // The NULL state of a child is the union of its own NULL map and the mask inherited from the
    // rows of its parent. Merge it into `mask` instead of building a second mask of the same size.
    const auto& child_null_map = nullable_child->get_null_map_data();
    for (size_t i = 0; i < mask_data.size(); ++i) {
        mask_data[i] |= child_null_map[i];
    }
    return {.column = ColumnNullable::create(nullable_child->get_nested_column_ptr(),
                                             std::move(mask)),
            .null_map = nullptr,
            .mask_holder = nullptr};
}

// Remove the duplicated keys of every map in the column, also the maps inside arrays, structs
// and map values. The last value of a key wins, as in map().
static Status deduplicate_map_keys(IColumn& column) {
    if (auto* nullable = check_and_get_column<ColumnNullable>(column)) {
        return deduplicate_map_keys(nullable->get_nested_column());
    }
    if (auto* array = check_and_get_column<ColumnArray>(column)) {
        return deduplicate_map_keys(array->get_data());
    }
    if (auto* st = check_and_get_column<ColumnStruct>(column)) {
        for (size_t i = 0; i < st->tuple_size(); ++i) {
            RETURN_IF_ERROR(deduplicate_map_keys(st->get_column(i)));
        }
        return Status::OK();
    }
    if (auto* map = check_and_get_column<ColumnMap>(column)) {
        // Values last: the ones dropped with a duplicated key are not visited.
        RETURN_IF_ERROR(map->deduplicate_keys());
        return deduplicate_map_keys(map->get_values());
    }
    return Status::OK();
}

Status cast_from_generic_to_jsonb(RuntimeState* state,
                                  const ColumnWithTypeAndName& col_with_type_and_name,
                                  ColumnWithTypeAndName& target_column, size_t input_rows_count,
                                  const NullMap::value_type* null_map) {
    auto data_type_to = target_column.type;
    const IDataType& type = *col_with_type_and_name.type;
    const IColumn& col_from = *col_with_type_and_name.column;

    auto column_string = ColumnString::create();
    JsonbWriter writer;

    ColumnUInt8::MutablePtr col_null_map_to = ColumnUInt8::create(col_from.size(), 0);
    ColumnUInt8::Container* vec_null_map_to = &col_null_map_to->get_data();
    DataTypeSerDe::FormatOptions format_options;
    format_options.converted_from_string = true;
    DataTypeSerDeSPtr from_serde = type.get_serde();
    DataTypeSerDeSPtr to_serde = data_type_to->get_serde();
    auto col_to = data_type_to->create_column();

    auto tmp_col = ColumnString::create();
    DataTypeSerDe::FormatOptions options;
    auto time_zone = cctz::utc_time_zone();
    options.timezone = state != nullptr ? &state->timezone_obj() : &time_zone;

    options.escape_char = '\\';
    for (size_t i = 0; i < input_rows_count; i++) {
        // convert to string
        tmp_col->clear();
        VectorBufferWriter write_buffer(*tmp_col.get());
        Status st = from_serde->serialize_column_to_json(col_from, i, i + 1, write_buffer, options);
        // if serialized failed, will return null
        (*vec_null_map_to)[i] = !st.ok();
        if (!st.ok()) {
            col_to->insert_default();
            continue;
        }
        write_buffer.commit();
        writer.reset();
        auto str_ref = tmp_col->get_data_at(0);
        Slice data((char*)(str_ref.data), str_ref.size);
        // first try to parse string
        st = to_serde->deserialize_one_cell_from_json(*col_to, data, format_options);
        // if parsing failed, will return null
        (*vec_null_map_to)[i] = !st.ok();
        if (!st.ok()) {
            col_to->insert_default();
        }
    }

    target_column.column = ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
    return Status::OK();
}

Status cast_from_string_to_generic(RuntimeState* /*state*/,
                                   const ColumnWithTypeAndName& col_with_type_and_name,
                                   ColumnWithTypeAndName& target_column, size_t input_rows_count,
                                   const NullMap::value_type* null_map) {
    const IColumn& col_from = *col_with_type_and_name.column;
    // result column must set type
    DCHECK(target_column.type != nullptr);
    auto data_type_to = target_column.type;
    if (const auto* col_from_string = check_and_get_column<ColumnString>(&col_from)) {
        auto col_to = data_type_to->create_column();
        auto serde = data_type_to->get_serde();
        size_t size = col_from.size();
        col_to->reserve(size);

        ColumnUInt8::MutablePtr col_null_map_to = ColumnUInt8::create(size, 0);
        ColumnUInt8::Container* vec_null_map_to = &col_null_map_to->get_data();
        const bool is_complex = is_complex_type(data_type_to->get_primitive_type());
        DataTypeSerDe::FormatOptions format_options;
        format_options.converted_from_string = true;
        format_options.escape_char = '\\';

        for (size_t i = 0; i < size; ++i) {
            const auto& val = col_from_string->get_data_at(i);
            // Note: here we should handle the null element
            if (val.size == 0) {
                col_to->insert_default();
                // empty string('') is an invalid format for complex type, set null_map to 1
                if (is_complex) {
                    (*vec_null_map_to)[i] = 1;
                }
                continue;
            }
            Slice string_slice(val.data, val.size);
            Status st =
                    serde->deserialize_one_cell_from_json(*col_to, string_slice, format_options);
            // if parsing failed, will return null
            (*vec_null_map_to)[i] = !st.ok();
            if (!st.ok()) {
                col_to->insert_default();
            }
        }
        target_column.column =
                ColumnNullable::create(std::move(col_to), std::move(col_null_map_to));
    } else {
        return Status::RuntimeError(
                "Illegal column {} of first argument of conversion function from string",
                col_from.get_name());
    }
    return Status::OK();
}

ElementWrappers get_element_wrappers(const CastOptions& options,
                                     const DataTypes& from_element_types,
                                     const DataTypes& to_element_types) {
    DCHECK(from_element_types.size() == to_element_types.size());
    ElementWrappers element_wrappers;
    element_wrappers.reserve(from_element_types.size());
    for (size_t i = 0; i < from_element_types.size(); ++i) {
        const DataTypePtr& from_element_type = from_element_types[i];
        const DataTypePtr& to_element_type = to_element_types[i];
        element_wrappers.push_back(bind_cast_executor(options, from_element_type, to_element_type));
    }
    return element_wrappers;
}

WrapperType create_unsupport_wrapper(const String error_msg) {
    return [error_msg](RuntimeState* /*state*/, const ColumnWithTypeAndName& /*source_column*/,
                       ColumnWithTypeAndName& /*target_column*/, size_t /*input_rows_count*/,
                       const NullMap::value_type* /*parent_null_map*/ = nullptr) {
        return Status::InvalidArgument(error_msg);
    };
}

WrapperType create_unsupport_wrapper(const String from_type_name, const String to_type_name) {
    const String error_msg =
            fmt::format("Conversion from {} to {} is not supported", from_type_name, to_type_name);
    return create_unsupport_wrapper(error_msg);
}

WrapperType create_identity_wrapper(const DataTypePtr&) {
    return [](RuntimeState* /*state*/, const ColumnWithTypeAndName& source_column,
              ColumnWithTypeAndName& target_column, size_t /*input_rows_count*/,
              const NullMap::value_type* /*parent_null_map*/ = nullptr) {
        target_column.column = source_column.column;
        return Status::OK();
    };
}

namespace {

template <typename Context, typename Wrapper>
Status execute_wrapper_impl(Context* context, const Wrapper& wrapper,
                            const ColumnWithTypeAndName& source_column,
                            ColumnWithTypeAndName& target_column, size_t rows) {
    if (rows == 0) {
        target_column.column = target_column.type->create_column();
        return Status::OK();
    }

    Status status;
    try {
        doris::enable_thread_catch_bad_alloc++;
        Defer defer {[&]() { doris::enable_thread_catch_bad_alloc--; }};
        status = wrapper(context, source_column, target_column, rows, nullptr);
    } catch (const Exception& e) {
        status = e.to_status();
    }
    RETURN_IF_ERROR(status);
    DCHECK(target_column.column.get() != nullptr);
    DCHECK_EQ(target_column.column->size(), rows);
    return Status::OK();
}

} // namespace

Status execute_wrapper(RuntimeState* state, const WrapperType& wrapper,
                       const ColumnWithTypeAndName& source_column,
                       ColumnWithTypeAndName& target_column, size_t rows) {
    return execute_wrapper_impl(state, wrapper, source_column, target_column, rows);
}

Status execute_wrapper(FunctionContext* context, const FunctionContextWrapperType& wrapper,
                       const ColumnWithTypeAndName& source_column,
                       ColumnWithTypeAndName& target_column, size_t rows) {
    return execute_wrapper_impl(context, wrapper, source_column, target_column, rows);
}

FunctionContextWrapperType bind_cast_executor(FunctionContext* context,
                                              const DataTypePtr& from_type,
                                              const DataTypePtr& to_type) {
    CastOptions options;
    if (context != nullptr) {
        options.strict_mode = context->enable_strict_mode();
        options.check_overflow_for_decimal = context->check_overflow_for_decimal();
        options.string_as_jsonb_string = context->string_as_jsonb_string();
        options.jsonb_string_as_string = context->jsonb_string_as_string();
    }
    auto wrapper = bind_cast_executor(options, from_type, to_type);
    return [wrapper = std::move(wrapper)](FunctionContext* function_context,
                                          const ColumnWithTypeAndName& source_column,
                                          ColumnWithTypeAndName& target_column, size_t rows,
                                          const NullMap::value_type* parent_null_map) {
        return wrapper(function_context == nullptr ? nullptr : function_context->state(),
                       source_column, target_column, rows, parent_null_map);
    };
}

/// the only difference between these two functions is throw error or not when parsing fail.
/// the return columns are both nullable columns.
Status cast_from_string_to_complex_type(RuntimeState* state,
                                        const ColumnWithTypeAndName& source_column,
                                        ColumnWithTypeAndName& target_column,
                                        size_t input_rows_count,
                                        const NullMap::value_type* null_map) {
    const auto* col_from =
            assert_cast<const DataTypeString::ColumnType*>(source_column.column.get());

    auto to_type = target_column.type;
    // string to complex type is always nullable
    MutableColumnPtr to_column = make_nullable(to_type)->create_column();
    auto& nullable_col_to = assert_cast<ColumnNullable&>(*to_column);
    if (null_map != nullptr && !simd::contain_zero(null_map, input_rows_count)) {
        nullable_col_to.insert_many_defaults(input_rows_count);
        target_column.column = std::move(to_column);
        return Status::OK();
    }
    auto to_serde = remove_nullable(to_type)->get_serde();
    auto& nested_column = nullable_col_to.get_nested_column();

    DataTypeSerDe::FormatOptions options;
    options.converted_from_string = true;
    options.escape_char = '\\';
    options.timezone = &state->timezone_obj();

    for (size_t i = 0; i < input_rows_count; ++i) {
        if (null_map && null_map[i]) {
            nullable_col_to.insert_default();
        } else {
            auto str = col_from->get_data_at(i);
            Status st = to_serde->from_string(str, nested_column, options);
            if (st.ok()) {
                nullable_col_to.get_null_map_data().push_back(0);
            } else {
                nullable_col_to.insert_default(); // fill null if fail
            }
        }
    }

    RETURN_IF_ERROR(deduplicate_map_keys(nested_column));
    target_column.column = std::move(to_column);
    return Status::OK();
}

Status cast_from_string_to_complex_type_strict_mode(RuntimeState* state,
                                                    const ColumnWithTypeAndName& source_column,
                                                    ColumnWithTypeAndName& target_column,
                                                    size_t input_rows_count,
                                                    const NullMap::value_type* null_map) {
    const auto* col_from =
            assert_cast<const DataTypeString::ColumnType*>(source_column.column.get());

    auto to_type = target_column.type;
    // string to complex type is always nullable
    MutableColumnPtr to_column = make_nullable(to_type)->create_column();
    auto& nullable_col_to = assert_cast<ColumnNullable&>(*to_column);
    if (null_map != nullptr && !simd::contain_zero(null_map, input_rows_count)) {
        nullable_col_to.insert_many_defaults(input_rows_count);
        target_column.column = std::move(to_column);
        return Status::OK();
    }
    auto to_serde = remove_nullable(to_type)->get_serde();
    auto& nested_column = nullable_col_to.get_nested_column();

    DataTypeSerDe::FormatOptions options;
    options.converted_from_string = true;
    options.escape_char = '\\';
    options.timezone = &state->timezone_obj();

    for (size_t i = 0; i < input_rows_count; ++i) {
        if (null_map && null_map[i]) {
            to_column->insert_default();
        } else {
            auto str = col_from->get_data_at(i);
            RETURN_IF_ERROR(to_serde->from_string_strict_mode(str, nested_column, options));
            // fill not null if success
            nullable_col_to.get_null_map_data().push_back(0);
        }
    }
    RETURN_IF_ERROR(deduplicate_map_keys(nested_column));
    target_column.column = std::move(to_column);
    return Status::OK();
}

} // namespace doris::CastWrapper
