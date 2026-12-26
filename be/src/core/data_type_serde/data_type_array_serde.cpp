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

#include "core/data_type_serde/data_type_array_serde.h"

#include <arrow/array/builder_nested.h>
#include <gen_cpp/types.pb.h>

#include <algorithm>
#include <type_traits>

#include "common/config.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/get_least_supertype.h"
#include "core/data_type_serde/arrow_parent_nulls.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/data_type_serde/bson_value_view.h"
#include "core/data_type_serde/complex_type_deserialize_util.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/data_type_serde/simdjson_read_context.h"
#include "core/string_ref.h"
#include "exprs/function/function_helpers.h"
#include "storage/field_type.h"
#include "util/defer_op.h"
#include "util/jsonb_document.h"
#include "util/jsonb_writer.h"

namespace doris {
class Arena;

Status DataTypeArraySerDe::serialize_column_to_json(const IColumn& column, int64_t start_idx,
                                                    int64_t end_idx, BufferWritable& bw,
                                                    FormatOptions& options) const {
    SERIALIZE_COLUMN_TO_JSON();
}

Status DataTypeArraySerDe::serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                                      BufferWritable& bw,
                                                      FormatOptions& options) const {
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;

    const auto& data_column = assert_cast<const ColumnArray&>(*ptr);
    const auto& offsets = data_column.get_offsets();
    size_t offset = offsets[row_num - 1];
    size_t next_offset = offsets[row_num];

    const IColumn& nested_column = data_column.get_data();
    //    bool is_nested_string = remove_nullable(nested_column.get_ptr())->is_column_string();

    bw.write("[", 1);
    // nested column field delim should be replaced as collection delim because this field is in array.
    //  add ' ' to keep same with origin format with array
    options.field_delim = options.collection_delim;
    options.field_delim += " ";
    RETURN_IF_ERROR(nested_serde->serialize_column_to_json(nested_column, offset, next_offset, bw,
                                                           options));
    bw.write("]", 1);
    return Status::OK();
}

Status DataTypeArraySerDe::deserialize_column_from_json_vector(IColumn& column,
                                                               std::vector<Slice>& slices,
                                                               uint64_t* num_deserialized,
                                                               const FormatOptions& options) const {
    DESERIALIZE_COLUMN_FROM_JSON_VECTOR();
    return Status::OK();
}

Status DataTypeArraySerDe::deserialize_one_cell_from_json(IColumn& column, Slice& slice,
                                                          const FormatOptions& options) const {
    if (slice.empty()) {
        return Status::InvalidArgument("slice is empty!");
    }

    auto& array_column = assert_cast<ColumnArray&>(column);
    auto& offsets = array_column.get_offsets();
    IColumn& nested_column = array_column.get_data();
    DORIS_CHECK(nested_column.is_nullable());
    if (slice[0] != '[') {
        return Status::InvalidArgument("Array does not start with '[' character, found '{}'",
                                       slice[0]);
    }
    if (slice[slice.size - 1] != ']') {
        return Status::InvalidArgument("Array does not end with ']' character, found '{}'",
                                       slice[slice.size - 1]);
    }
    // empty array []
    if (slice.size == 2) {
        auto last_off = offsets.back();
        offsets.push_back(last_off);
        return Status::OK();
    }
    slice.remove_prefix(1);
    slice.remove_suffix(1);

    // deserialize array column from text we have to know how to split from text and support nested
    //  complex type.
    //   1. get item according to collection_delimiter, but if meet collection_delimiter in string, we should ignore it.
    //   2. keep a nested level to support nested complex type.
    int nested_level = 0;
    bool has_quote = false;
    std::vector<Slice> slices;
    slices.reserve(10);
    slice.trim_prefix();
    slices.emplace_back(slice);
    size_t slice_size = slice.size;
    // pre add total slice can reduce lasted element check.
    char quote_char = 0;
    for (int idx = 0; idx < slice_size; ++idx) {
        char c = slice[idx];
        if (c == '"' || c == '\'') {
            if (!has_quote) {
                quote_char = c;
                has_quote = !has_quote;
            } else if (has_quote && quote_char == c) {
                quote_char = 0;
                has_quote = !has_quote;
            }
        } else if (!has_quote && (c == '[' || c == '{')) {
            ++nested_level;
        } else if (!has_quote && (c == ']' || c == '}')) {
            --nested_level;
        } else if (!has_quote && nested_level == 0 && c == options.collection_delim) {
            // if meet collection_delimiter and not in quote, we can make it as an item.
            auto& last_slice = slices.back();
            last_slice.remove_suffix(slice_size - idx);
            // we do not handle item in array is empty,just return error
            if (last_slice.empty()) {
                return Status::InvalidArgument("here has item in Array({}) is empty!",
                                               slice.to_string());
            }
            // add next total slice.(slice data will not change, so we can use slice directly)
            // skip delimiter
            Slice next(slice.data + idx + 1, slice_size - idx - 1);
            next.trim_prefix();
            slices.emplace_back(next);
        }
    }

    uint64_t elem_deserialized = 0;
    Status st = nested_serde->deserialize_column_from_json_vector(nested_column, slices,
                                                                  &elem_deserialized, options);
    offsets.emplace_back(offsets.back() + elem_deserialized);
    return st;
}

Status DataTypeArraySerDe::deserialize_one_cell_from_hive_text(
        IColumn& column, Slice& slice, const FormatOptions& options,
        int hive_text_complex_type_delimiter_level) const {
    if (slice.empty()) {
        // An empty Hive-text field is an empty array ([]), matching Spark/Hive semantics,
        // rather than an error (which the nullable serde would otherwise turn into a NULL).
        auto& array_column = assert_cast<ColumnArray&>(column);
        auto& offsets = array_column.get_offsets();
        offsets.push_back(offsets.back());
        return Status::OK();
    }
    auto& array_column = assert_cast<ColumnArray&>(column);
    auto& offsets = array_column.get_offsets();
    IColumn& nested_column = array_column.get_data();
    DORIS_CHECK(nested_column.is_nullable());

    char collection_delimiter =
            options.get_collection_delimiter(hive_text_complex_type_delimiter_level);

    std::vector<Slice> slices;
    for (int idx = 0, start = 0; idx <= slice.size; idx++) {
        char c = (idx == slice.size) ? collection_delimiter : slice[idx];
        if (c == collection_delimiter) {
            if (options.escape_char != 0 && idx > 0 && slice[idx - 1] == options.escape_char) {
                continue;
            }
            slices.emplace_back(slice.data + start, idx - start);
            start = idx + 1;
        }
    }

    uint64_t elem_deserialized = 0;
    Status status = nested_serde->deserialize_column_from_hive_text_vector(
            nested_column, slices, &elem_deserialized, options,
            hive_text_complex_type_delimiter_level + 1);
    offsets.emplace_back(offsets.back() + elem_deserialized);
    return status;
}

Status DataTypeArraySerDe::deserialize_column_from_hive_text_vector(
        IColumn& column, std::vector<Slice>& slices, uint64_t* num_deserialized,
        const FormatOptions& options, int hive_text_complex_type_delimiter_level) const {
    DESERIALIZE_COLUMN_FROM_HIVE_TEXT_VECTOR();
    return Status::OK();
}

Status DataTypeArraySerDe::serialize_one_cell_to_hive_text(
        const IColumn& column, int64_t row_num, BufferWritable& bw, FormatOptions& options,
        int hive_text_complex_type_delimiter_level) const {
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;

    const auto& data_column = assert_cast<const ColumnArray&>(*ptr);
    const auto& offsets = data_column.get_offsets();

    size_t start = offsets[row_num - 1];
    size_t end = offsets[row_num];

    const IColumn& nested_column = data_column.get_data();

    char delimiter = options.get_collection_delimiter(hive_text_complex_type_delimiter_level);
    for (size_t i = start; i < end; ++i) {
        if (i != start) {
            bw.write(delimiter);
        }
        RETURN_IF_ERROR(nested_serde->serialize_one_cell_to_hive_text(
                nested_column, i, bw, options, hive_text_complex_type_delimiter_level + 1));
    }
    return Status::OK();
}

Status DataTypeArraySerDe::serialize_column_to_jsonb(const IColumn& from_column, int64_t row_num,
                                                     JsonbWriter& writer,
                                                     const FormatOptions& options) const {
    const auto& data_column = assert_cast<const ColumnArray&>(from_column);
    const auto& offsets = data_column.get_offsets();

    size_t start = offsets[row_num - 1];
    size_t end = offsets[row_num];
    const IColumn& nested_column = data_column.get_data();

    if (!writer.writeStartArray()) {
        return Status::InternalError("writeStartArray failed");
    }

    for (size_t i = start; i < end; ++i) {
        RETURN_IF_ERROR(nested_serde->serialize_column_to_jsonb(nested_column, i, writer, options));
    }
    if (!writer.writeEndArray()) {
        return Status::InternalError("writeEndArray failed");
    }

    return Status::OK();
}

Status DataTypeArraySerDe::deserialize_column_from_jsonb(IColumn& column,
                                                         const JsonbValue* jsonb_value,
                                                         CastParameters& castParms) const {
    if (jsonb_value->isString()) {
        RETURN_IF_ERROR(parse_column_from_jsonb_string(column, jsonb_value, castParms));
        return Status::OK();
    }
    if (!jsonb_value->isArray()) {
        return Status::InvalidArgument("JsonbValue type is not array, type: {}",
                                       jsonb_value->typeName());
    }

    auto& array_column = assert_cast<ColumnArray&>(column);

    auto& offsets = array_column.get_offsets();
    IColumn& nested_column = array_column.get_data();
    DCHECK(nested_column.is_nullable());

    const auto* jsonb_array = jsonb_value->unpack<ArrayVal>();
    const auto array_size = jsonb_array->numElem();

    for (int i = 0; i < array_size; ++i) {
        const JsonbValue* elem = jsonb_array->get(i);
        RETURN_IF_ERROR(
                nested_serde->deserialize_column_from_jsonb(nested_column, elem, castParms));
    }

    offsets.push_back(offsets.back() + array_size);

    return Status::OK();
}

void DataTypeArraySerDe::write_one_cell_to_jsonb(const IColumn& column, JsonbWriter& result,
                                                 Arena& arena, int32_t col_id, int64_t row_num,
                                                 const FormatOptions& options) const {
    // JsonbKeyValue::keyid_type is uint16_t and col_id is int32_t, need a cast
    result.writeKey(cast_set<JsonbKeyValue::keyid_type>(col_id));
    const char* begin = nullptr;
    // maybe serialize_value_into_arena should move to here later.
    StringRef value = column.serialize_value_into_arena(row_num, arena, begin);
    result.writeStartBinary();
    result.writeBinary(value.data, value.size);
    result.writeEndBinary();
}

void DataTypeArraySerDe::read_one_cell_from_jsonb(IColumn& column, const JsonbValue* arg) const {
    const auto* blob = arg->unpack<JsonbBinaryVal>();
    column.deserialize_and_insert_from_arena(blob->getBlob());
}

Status DataTypeArraySerDe::write_column_to_arrow(const IColumn& column, const NullMap* null_map,
                                                 arrow::ArrayBuilder* array_builder, int64_t start,
                                                 int64_t end, const cctz::time_zone& ctz) const {
    const auto& array_column = static_cast<const ColumnArray&>(column);
    const auto& offsets = array_column.get_offsets();
    const auto& nested_data = array_column.get_data();
    auto& builder = assert_cast<arrow::ListBuilder&>(*array_builder);
    auto* nested_builder = builder.value_builder();
    for (size_t array_idx = start; array_idx < end; ++array_idx) {
        if (null_map && (*null_map)[array_idx]) {
            RETURN_IF_ERROR(checkArrowStatus(builder.AppendNull(), column, *array_builder));
            continue;
        }
        RETURN_IF_ERROR(checkArrowStatus(builder.Append(), column, *array_builder));
        RETURN_IF_ERROR(nested_serde->write_column_to_arrow(nested_data, nullptr, nested_builder,
                                                            offsets[array_idx - 1],
                                                            offsets[array_idx], ctz));
    }
    return Status::OK();
}

namespace {

template <typename Builder = arrow::ListBuilder, typename WriteNested>
Status write_array_column_to_target(const IColumn& column, const NullMap* null_map,
                                    arrow::ArrayBuilder* array_builder, int64_t start, int64_t end,
                                    WriteNested&& write_nested) {
    const auto& array_column = assert_cast<const ColumnArray&>(column);
    const auto& offsets = array_column.get_offsets();
    const auto& nested_data = array_column.get_data();
    auto& builder = assert_cast<Builder&>(*array_builder);
    auto* nested_builder = builder.value_builder();
    size_t dimension = 0;
    if constexpr (std::is_same_v<Builder, arrow::FixedSizeListBuilder>) {
        dimension = assert_cast<const arrow::FixedSizeListType&>(*builder.type()).list_size();
    }
    for (int64_t array_idx = start; array_idx < end; ++array_idx) {
        if (null_map != nullptr && (*null_map)[array_idx]) {
            RETURN_IF_ERROR(checkArrowStatus(builder.AppendNull(), column, *array_builder));
            continue;
        }
        // FixedSizeList has no per-row offsets. One short vector would shift all
        // subsequent rows. AppendNull above already reserves the full child width.
        if constexpr (std::is_same_v<Builder, arrow::FixedSizeListBuilder>) {
            const auto actual = offsets[array_idx] - offsets[array_idx - 1];
            if (actual != dimension) {
                return Status::InvalidArgument(
                        "Paimon vector dimension mismatch: expected {}, got {}", dimension, actual);
            }
            // Java rejects a null element when materializing a vector, even if its Arrow
            // child field is nullable. Null parents above do not expose their children.
            if (nested_data.has_null(offsets[array_idx - 1], offsets[array_idx])) {
                return Status::InvalidArgument("Paimon vector cannot contain a null element");
            }
        }
        RETURN_IF_ERROR(checkArrowStatus(builder.Append(), column, *array_builder));
        RETURN_IF_ERROR(write_nested(nested_data, nested_builder, offsets[array_idx - 1],
                                     offsets[array_idx]));
    }
    return Status::OK();
}

} // namespace

Status DataTypeArraySerDe::write_column_to_paimon_arrow(
        const std::shared_ptr<const IDataType>& type, const IColumn& column,
        const NullMap* null_map, const std::shared_ptr<arrow::Field>& field,
        arrow::ArrayBuilder* array_builder, int64_t start, int64_t end,
        const cctz::time_zone& ctz) const {
    const auto id = field->type()->id();
    if ((id != arrow::Type::LIST && id != arrow::Type::FIXED_SIZE_LIST) ||
        !field->type()->Equals(*array_builder->type())) {
        return Status::InvalidArgument("Paimon array writer requires a matching Arrow list field");
    }
    const auto& array_type = assert_cast<const DataTypeArray&>(*type);
    const auto& nested_field = field->type()->field(0);
    auto write_nested = [&](const IColumn& nested_data, arrow::ArrayBuilder* nested_builder,
                            int64_t nested_start, int64_t nested_end) {
        return nested_serde->write_column_to_paimon_arrow(array_type.get_nested_type(), nested_data,
                                                          nullptr, nested_field, nested_builder,
                                                          nested_start, nested_end, ctz);
    };
    if (id == arrow::Type::FIXED_SIZE_LIST) {
        return write_array_column_to_target<arrow::FixedSizeListBuilder>(
                column, null_map, array_builder, start, end, write_nested);
    }
    return write_array_column_to_target(column, null_map, array_builder, start, end, write_nested);
}

Status DataTypeArraySerDe::write_column_to_iceberg_arrow(
        const std::shared_ptr<const IDataType>& type, const IColumn& column,
        const NullMap* null_map, const std::shared_ptr<arrow::Field>& field,
        arrow::ArrayBuilder* array_builder, int64_t start, int64_t end,
        const cctz::time_zone& ctz) const {
    // Reject an incompatible target before casting its nested schema or builder.
    if (field->type()->id() != arrow::Type::LIST ||
        array_builder->type()->id() != arrow::Type::LIST) {
        return Status::InvalidArgument("Iceberg array writer requires an Arrow list field");
    }
    const auto& array_type = assert_cast<const DataTypeArray&>(*type);
    const auto& list_type = assert_cast<const arrow::ListType&>(*field->type());
    const auto& nested_field = list_type.value_field();
    return write_array_column_to_target(
            column, null_map, array_builder, start, end,
            [&](const IColumn& nested_data, arrow::ArrayBuilder* nested_builder,
                int64_t nested_start, int64_t nested_end) {
                return nested_serde->write_column_to_iceberg_arrow(
                        array_type.get_nested_type(), nested_data, nullptr, nested_field,
                        nested_builder, nested_start, nested_end, ctz);
            });
}

Status DataTypeArraySerDe::read_column_from_arrow(IColumn& column, const arrow::Array* arrow_array,
                                                  int64_t start, int64_t end,
                                                  const cctz::time_zone& ctz) const {
    auto& column_array = static_cast<ColumnArray&>(column);
    auto& offsets_data = column_array.get_offsets();
    const auto read_list = [&](const auto* concrete_array, const auto& read_offset) -> Status {
        const int64_t arrow_nested_start_offset = read_offset(start);
        const int64_t arrow_nested_end_offset = read_offset(end);
        const auto prev_size = offsets_data.back();
        for (int64_t i = start + 1; i <= end; ++i) {
            // Convert Arrow offsets to Doris offsets, starting at offsets.back().
            offsets_data.emplace_back(prev_size + read_offset(i) - arrow_nested_start_offset);
        }
        // A NULL row still owns its child segment: always list_size values for a fixed-size
        // list, possibly a non-empty one for a list. The values there are unspecified and are
        // not decoded.
        std::shared_ptr<arrow::Array> values;
        RETURN_IF_ERROR(mask_arrow_children_hidden_by_null_parents(
                *concrete_array, start, end, concrete_array->values(),
                [&read_offset](int64_t row) {
                    return std::pair<int64_t, int64_t>(read_offset(row), read_offset(row + 1));
                },
                &values));
        return nested_serde->read_column_from_arrow(column_array.get_data(), values.get(),
                                                    arrow_nested_start_offset,
                                                    arrow_nested_end_offset, ctz);
    };

    switch (arrow_array->type_id()) {
    case arrow::Type::LIST: {
        const auto* concrete_array = dynamic_cast<const arrow::ListArray*>(arrow_array);
        if (concrete_array == nullptr) {
            return Status::InvalidArgument("Expected Arrow ListArray, got {}",
                                           arrow_array->type()->name());
        }
        if (config::enable_arrow_input_validation) {
            check_arrow_list_offsets(*concrete_array, start, end);
        }
        const auto* offsets = concrete_array->value_offsets()->data();
        const auto array_offset = concrete_array->offset();
        return read_list(concrete_array, [offsets, array_offset](int64_t index) {
            return unaligned_load<int32_t>(offsets + (array_offset + index) * sizeof(int32_t));
        });
    }
    case arrow::Type::LARGE_LIST: {
        const auto* concrete_array = dynamic_cast<const arrow::LargeListArray*>(arrow_array);
        if (concrete_array == nullptr) {
            return Status::InvalidArgument("Expected Arrow LargeListArray, got {}",
                                           arrow_array->type()->name());
        }
        if (config::enable_arrow_input_validation) {
            check_arrow_large_list_offsets(*concrete_array, start, end);
        }
        const auto* offsets = concrete_array->value_offsets()->data();
        const auto array_offset = concrete_array->offset();
        return read_list(concrete_array, [offsets, array_offset](int64_t index) {
            return unaligned_load<int64_t>(offsets + (array_offset + index) * sizeof(int64_t));
        });
    }
    case arrow::Type::FIXED_SIZE_LIST: {
        const auto* concrete_array = dynamic_cast<const arrow::FixedSizeListArray*>(arrow_array);
        if (concrete_array == nullptr) {
            return Status::InvalidArgument("Expected Arrow FixedSizeListArray, got {}",
                                           arrow_array->type()->name());
        }
        if (config::enable_arrow_input_validation) {
            check_arrow_array_range(*concrete_array, start, end);
        }
        return read_list(concrete_array, [concrete_array](int64_t index) {
            return concrete_array->value_offset(index);
        });
    }
    default:
        return Status::InvalidArgument("Unsupported Arrow array type for Doris ARRAY: {}",
                                       arrow_array->type()->name());
    }
}

Status DataTypeArraySerDe::write_column_to_mysql_binary(const IColumn& column,
                                                        MysqlRowBinaryBuffer& result,
                                                        int64_t row_idx_of_mysql, bool col_const,
                                                        const FormatOptions& options) const {
    return Status::NotSupported("Array type does not support write to mysql binary format");
}

Status DataTypeArraySerDe::write_column_to_orc(const std::string& timezone, const IColumn& column,
                                               const NullMap* null_map,
                                               orc::ColumnVectorBatch* orc_col_batch, int64_t start,
                                               int64_t end, Arena& arena,
                                               const FormatOptions& options) const {
    auto* cur_batch = dynamic_cast<orc::ListVectorBatch*>(orc_col_batch);
    cur_batch->offsets[0] = 0;

    const auto& array_col = assert_cast<const ColumnArray&>(column);
    const IColumn& nested_column = array_col.get_data();
    const auto& offsets = array_col.get_offsets();
    const size_t source_nested_start = start == 0 ? 0 : offsets[start - 1];
    const size_t source_nested_end = end == 0 ? source_nested_start : offsets[end - 1];
    const bool has_masked_row =
            null_map != nullptr && std::any_of(null_map->begin() + start, null_map->begin() + end,
                                               [](UInt8 is_null) { return is_null != 0; });
    if (!has_masked_row) {
        for (size_t row_id = start; row_id < end; row_id++) {
            cur_batch->offsets[row_id - start + 1] = offsets[row_id] - source_nested_start;
        }
        RETURN_IF_ERROR(nested_serde->write_column_to_orc(
                timezone, nested_column, nullptr, cur_batch->elements.get(), source_nested_start,
                source_nested_end, arena, options));
        cur_batch->elements->numElements = source_nested_end - source_nested_start;
        cur_batch->numElements = end - start;
        return Status::OK();
    }

    auto packed_nested_column = nested_column.clone_empty();
    size_t packed_nested_size = 0;
    for (size_t row_id = start; row_id < end; row_id++) {
        const size_t nested_start = row_id == 0 ? 0 : offsets[row_id - 1];
        size_t next_offset = offsets[row_id];
        // ORC omits collection payload for absent parent rows, so offsets and child values must
        // be compacted together when a nullable ancestor masks a physically populated array.
        if (!(*null_map)[row_id]) {
            packed_nested_column->insert_range_from(nested_column, nested_start,
                                                    next_offset - nested_start);
            packed_nested_size += next_offset - nested_start;
        }
        cur_batch->offsets[row_id - start + 1] = packed_nested_size;
    }
    RETURN_IF_ERROR(nested_serde->write_column_to_orc(timezone, *packed_nested_column, nullptr,
                                                      cur_batch->elements.get(), 0,
                                                      packed_nested_size, arena, options));
    // String batches borrow their source bytes, but the packed column is local to this call;
    // keep only those borrowed leaves in the write Arena until Writer::add() consumes them.
    orc_serde_utils::copy_orc_string_data_to_arena(cur_batch->elements.get(), arena);
    cur_batch->elements->numElements = packed_nested_size;

    cur_batch->numElements = end - start;
    return Status::OK();
}

Status DataTypeArraySerDe::write_column_to_pb(const IColumn& column, PValues& result, int64_t start,
                                              int64_t end) const {
    const auto& array_col = assert_cast<const ColumnArray&>(column);
    auto* ptype = result.mutable_type();
    ptype->set_id(PGenericType::LIST);
    const IColumn& nested_column = array_col.get_data();
    const auto& offsets = array_col.get_offsets();
    auto* child_element = result.add_child_element();
    for (size_t row_id = start; row_id < end; row_id++) {
        size_t offset = offsets[row_id - 1];
        size_t next_offset = offsets[row_id];
        result.add_child_offset(next_offset);
        RETURN_IF_ERROR(nested_serde->write_column_to_pb(nested_column, *child_element, offset,
                                                         next_offset));
    }
    return Status::OK();
}

Status DataTypeArraySerDe::read_column_from_pb(IColumn& column, const PValues& arg) const {
    auto& array_column = assert_cast<ColumnArray&>(column);
    auto& offsets = array_column.get_offsets();
    IColumn& nested_column = array_column.get_data();
    for (int i = 0; i < arg.child_offset_size(); ++i) {
        offsets.emplace_back(arg.child_offset(i));
    }
    for (int i = 0; i < arg.child_element_size(); ++i) {
        RETURN_IF_ERROR(nested_serde->read_column_from_pb(nested_column, arg.child_element(i)));
    }
    return Status::OK();
}

template <bool is_strict_mode>
Status DataTypeArraySerDe::_from_string(StringRef& str, IColumn& column,
                                        const FormatOptions& options) const {
    if (str.empty()) {
        return Status::InvalidArgument("slice is empty!");
    }

    auto& array_column = assert_cast<ColumnArray&>(column);
    auto& offsets = array_column.get_offsets();
    IColumn& nested_column = array_column.get_data();
    DCHECK(nested_column.is_nullable());
    if (str.front() != '[') {
        return Status::InvalidArgument("Array does not start with '[' character, found '{}'",
                                       str.to_string());
    }
    if (str.back() != ']') {
        return Status::InvalidArgument("Array does not end with ']' character, found '{}'",
                                       str.to_string());
    }
    // empty array []
    if (str.size == 2) {
        auto last_off = offsets.back();
        offsets.push_back(last_off);
        return Status::OK();
    }
    str = str.substring(1, str.size - 2); // remove '[' and ']'

    auto split_result = ComplexTypeDeserializeUtil::split_by_delimiter(
            str, [&](char c) { return c == options.collection_delim; });

    for (auto& e : split_result) {
        RETURN_IF_ERROR(ComplexTypeDeserializeUtil::process_column<is_strict_mode>(
                nested_serde, nested_column, e.element, options));
    }

    offsets.emplace_back(offsets.back() + split_result.size());
    return Status::OK();
}

Status DataTypeArraySerDe::from_string(StringRef& str, IColumn& column,
                                       const FormatOptions& options) const {
    return _from_string<false>(str, column, options);
}

Status DataTypeArraySerDe::from_string_strict_mode(StringRef& str, IColumn& column,
                                                   const FormatOptions& options) const {
    return _from_string<true>(str, column, options);
}

void DataTypeArraySerDe::write_one_cell_to_binary(const IColumn& src_column,
                                                  ColumnString::Chars& chars,
                                                  int64_t row_num) const {
    const uint8_t type = static_cast<uint8_t>(FieldType::OLAP_FIELD_TYPE_ARRAY);
    const size_t old_size = chars.size();
    const size_t new_size = old_size + sizeof(uint8_t) + sizeof(size_t);
    chars.resize(new_size);
    memcpy(chars.data() + old_size, reinterpret_cast<const char*>(&type), sizeof(uint8_t));

    const auto& array_col = assert_cast<const ColumnArray&>(src_column);
    const IColumn& nested_column = array_col.get_data();
    const auto& offsets = array_col.get_offsets();
    size_t start = offsets[row_num - 1];
    size_t end = offsets[row_num];
    size_t size = end - start;
    memcpy(chars.data() + old_size + sizeof(uint8_t), reinterpret_cast<const char*>(&size),
           sizeof(size_t));
    for (size_t offset = start; offset != end; ++offset) {
        nested_serde->write_one_cell_to_binary(nested_column, chars, offset);
    }
}

const uint8_t* DataTypeArraySerDe::deserialize_binary_to_column(const uint8_t* data,
                                                                IColumn& column) {
    auto& array_col = assert_cast<ColumnArray&, TypeCheckOnRelease::DISABLE>(column);
    auto& offsets = array_col.get_offsets();
    auto& nested_column = array_col.get_data();
    const size_t nested_size = unaligned_load<size_t>(data);
    data += sizeof(size_t);
    if (nested_size == 0) [[unlikely]] {
        offsets.push_back(offsets.back());
        return data;
    }

    for (size_t i = 0; i < nested_size; ++i) {
        const uint8_t* new_data = DataTypeSerDe::deserialize_binary_to_column(data, nested_column);
        data = new_data;
    }
    offsets.push_back(offsets.back() + nested_size);
    return data;
}

const uint8_t* DataTypeArraySerDe::deserialize_binary_to_field(const uint8_t* data, Field& field,
                                                               FieldInfo& info) {
    const size_t nested_size = unaligned_load<size_t>(data);
    data += sizeof(size_t);
    field = Field::create_field<TYPE_ARRAY>(Array(nested_size));
    info.num_dimensions++;
    auto& array = field.get<TYPE_ARRAY>();
    // Element type is the common type of all elements, not the last element's type.
    // For a mixed-type array like ["1", 2, 1.1] the last-element rule picks array<double>
    // and loses the string, which crashes later when the field is re-inserted.
    PrimitiveTypeSet element_types;
    for (size_t i = 0; i < nested_size; ++i) {
        Field nested_field;
        data = DataTypeSerDe::deserialize_binary_to_field(data, nested_field, info);
        array[i] = std::move(nested_field);
        if (info.scalar_type_id != PrimitiveType::TYPE_NULL) {
            element_types.insert(info.scalar_type_id);
        }
    }
    if (element_types.empty()) {
        info.scalar_type_id = PrimitiveType::TYPE_NULL;
    } else if (element_types.size() == 1) {
        info.scalar_type_id = *element_types.begin();
    } else {
        DataTypePtr common_type;
        get_least_supertype_jsonb(element_types, &common_type);
        info.scalar_type_id = common_type->get_primitive_type();
        // Mixed-type elements need converting to the common type on insert.
        info.need_convert = true;
    }
    return data;
}

void DataTypeArraySerDe::to_string(const IColumn& column, size_t row_num, BufferWritable& bw,
                                   const FormatOptions& options) const {
    const auto& data_column = assert_cast<const ColumnArray&>(column);
    const auto& offsets = data_column.get_offsets();

    size_t offset = offsets[row_num - 1];
    size_t next_offset = offsets[row_num];

    const IColumn& nested_column = data_column.get_data();
    bw.write("[", 1);
    for (size_t i = offset; i < next_offset; ++i) {
        if (i != offset) {
            bw.write(", ", 2);
        }
        nested_serde->to_string(nested_column, i, bw, options);
    }
    bw.write("]", 1);
}

bool DataTypeArraySerDe::write_column_to_presto_text(const IColumn& column, BufferWritable& bw,
                                                     int64_t row_idx,
                                                     const FormatOptions& options) const {
    const auto& data_column = assert_cast<const ColumnArray&>(column);
    const auto& offsets = data_column.get_offsets();

    size_t offset = offsets[row_idx - 1];
    size_t next_offset = offsets[row_idx];

    const IColumn& nested_column = data_column.get_data();
    bw.write("[", 1);
    for (size_t i = offset; i < next_offset; ++i) {
        if (i != offset) {
            bw.write(", ", 2);
        }
        nested_serde->write_column_to_presto_text(nested_column, bw, i, options);
    }
    bw.write("]", 1);
    return true;
}

bool DataTypeArraySerDe::write_column_to_hive_text(const IColumn& column, BufferWritable& bw,
                                                   int64_t row_idx,
                                                   const FormatOptions& options) const {
    const auto& data_column = assert_cast<const ColumnArray&>(column);
    const auto& offsets = data_column.get_offsets();

    size_t offset = offsets[row_idx - 1];
    size_t next_offset = offsets[row_idx];

    const IColumn& nested_column = data_column.get_data();
    bw.write("[", 1);
    for (size_t i = offset; i < next_offset; ++i) {
        if (i != offset) {
            bw.write(",", 1);
        }
        nested_serde->write_column_to_hive_text(nested_column, bw, i, options);
    }
    bw.write("]", 1);
    return true;
}

namespace {

Status decode_list_orc_values(const DataTypeSerDeSPtr& nested_serde, IColumn& nested_column,
                              const OrcDecodedColumnView& orc_view) {
    const auto* orc_list = dynamic_cast<const ::orc::ListVectorBatch*>(orc_view.batch);
    if (orc_list == nullptr) {
        return Status::InternalError("Unexpected ORC list batch type {}",
                                     orc_view.batch->toString());
    }
    DORIS_CHECK(orc_view.file_type != nullptr);
    DORIS_CHECK(orc_view.selected_type != nullptr);
    DORIS_CHECK(orc_view.file_type->getSubtypeCount() == 1);
    DORIS_CHECK(orc_view.selected_type->getSubtypeCount() == 1);
    DORIS_CHECK(orc_list->elements != nullptr);
    const auto* file_element_type = orc_view.file_type->getSubtype(0);
    const auto* selected_element_type = orc_view.selected_type->getSubtype(0);
    DORIS_CHECK(file_element_type != nullptr);
    DORIS_CHECK(selected_element_type != nullptr);

    auto& array_column = assert_cast<ColumnArray&>(nested_column);
    size_t element_size = 0;
    std::vector<size_t> element_selection;
    RETURN_IF_ERROR(orc_serde_utils::append_orc_offsets(
            array_column.get_offsets(), orc_list->offsets, orc_view.rows, &element_size,
            orc_view.selected_rows, &element_selection));
    auto element_column = array_column.get_data_ptr()->assert_mutable();
    const auto child_rows = orc_view.selected_rows == nullptr
                                    ? element_size
                                    : static_cast<size_t>(orc_list->elements->numElements);
    const auto* child_selection = orc_view.selected_rows == nullptr ? nullptr : &element_selection;
    auto child_view = orc_serde_utils::make_child_orc_view(
            orc_view, file_element_type, selected_element_type, orc_list->elements.get(),
            child_rows, child_selection);
    RETURN_IF_ERROR(orc_serde_utils::read_orc_column(nested_serde, element_column, child_view));
    array_column.get_data_ptr() = std::move(element_column);
    return Status::OK();
}

} // namespace

Status DataTypeArraySerDe::read_column_from_orc(IColumn& column,
                                                const OrcDecodedColumnView& view) const {
    DORIS_CHECK(view.file_type != nullptr);
    DORIS_CHECK(view.batch != nullptr);
    DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::LIST);
    if (orc_serde_utils::orc_decode_row_count(view.rows, view.selected_rows) == 0) {
        return Status::OK();
    }
    return decode_list_orc_values(nested_serde, column, view);
}

Status DataTypeArraySerDe::decode_bson_value(IColumn& column, const BsonValueView& value,
                                             const BsonDecodeContext& context) const {
    RETURN_IF_ERROR(context.validate(value));
    if (value.missing || value.value.value_type != BSON_TYPE_ARRAY || !context.binding ||
        context.binding->children.size() != 1) {
        return Status::InvalidArgument("BSON ARRAY requires one pinned element binding");
    }
    bson_t document;
    bson_iter_t it;
    if (!bson_init_static(&document, value.value.value.v_doc.data,
                          value.value.value.v_doc.data_len) ||
        !bson_iter_init(&it, &document)) {
        return Status::InvalidArgument("Invalid BSON array");
    }
    auto& target = assert_cast<ColumnArray&>(column);
    auto& data = target.get_data();
    const size_t before = data.size();
    const size_t offsets_before = target.get_offsets().size();
    bool committed = false;
    Defer rollback([&] {
        if (!committed) {
            if (data.size() > before) {
                data.pop_back(data.size() - before);
            }
            target.get_offsets().resize(offsets_before);
        }
    });
    size_t count = 0;
    while (bson_iter_next(&it)) {
        Status status = ++count > BsonDecodeContext::MAX_ELEMENTS
                                ? Status::InvalidArgument("BSON array exceeds the element limit")
                                : nested_serde->read_one_cell_from_bson(
                                          data, BsonValueView::of(*bson_iter_value(&it)),
                                          context.child(context.binding->children.data()));
        if (!status.ok()) {
            return status;
        }
    }
    target.get_offsets().push_back(data.size());
    committed = true;
    return Status::OK();
}

Status DataTypeArraySerDe::deserialize_one_cell_from_simdjson(
        IColumn& column, simdjson::ondemand::value& input, const FormatOptions& options,
        SimdJsonReadContext& context, const std::string& column_name) const {
    if (input.type().value() != simdjson::ondemand::json_type::array) {
        return Status::DataQualityError("Json value isn't array, but the column `{}` is array.",
                                        column_name);
    }
    auto& target = assert_cast<ColumnArray&>(column);
    auto& data = target.get_data();

    size_t field_count = 0;
    for (simdjson::ondemand::value element : input.get_array()) {
        RETURN_IF_ERROR(nested_serde->deserialize_one_cell_from_simdjson(
                data, element, options, context, column_name + ".element"));
        ++field_count;
    }
    auto& offsets = target.get_offsets();
    offsets.push_back(offsets.back() + field_count);
    return Status::OK();
}

} // namespace doris
