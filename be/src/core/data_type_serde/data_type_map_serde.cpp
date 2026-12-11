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

#include "core/data_type_serde/data_type_map_serde.h"

#include <gen_cpp/types.pb.h>

#include <algorithm>

#include "arrow/array/builder_nested.h"
#include "common/config.h"
#include "common/exception.h"
#include "common/status.h"
#include "core/column/column.h"
#include "core/column/column_const.h"
#include "core/column/column_map.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type_serde/arrow_parent_nulls.h"
#include "core/data_type_serde/arrow_validation.h"
#include "core/data_type_serde/complex_type_deserialize_util.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/data_type_serde/simdjson_read_context.h"
#include "core/string_ref.h"
#include "util/defer_op.h"
#include "util/jsonb_document.h"
#include "util/jsonb_writer.h"
#include "util/simd/bits.h"

namespace doris {
class Arena;

namespace {

Status decode_map_orc_values(const DataTypeSerDeSPtr& key_serde,
                             const DataTypeSerDeSPtr& value_serde, IColumn& nested_column,
                             const OrcDecodedColumnView& orc_view) {
    const auto* orc_map = dynamic_cast<const ::orc::MapVectorBatch*>(orc_view.batch);
    if (orc_map == nullptr) {
        return Status::InternalError("Unexpected ORC map batch type {}",
                                     orc_view.batch->toString());
    }
    DORIS_CHECK(orc_view.file_type != nullptr);
    DORIS_CHECK(orc_view.selected_type != nullptr);
    DORIS_CHECK(orc_view.file_type->getSubtypeCount() == 2);
    DORIS_CHECK(orc_view.selected_type->getSubtypeCount() == 2);
    DORIS_CHECK(orc_map->keys != nullptr);
    DORIS_CHECK(orc_map->elements != nullptr);
    auto& map_column = assert_cast<ColumnMap&>(nested_column);
    size_t element_size = 0;
    std::vector<size_t> element_selection;
    RETURN_IF_ERROR(orc_serde_utils::append_orc_offsets(
            map_column.get_offsets(), orc_map->offsets, orc_view.rows, &element_size,
            orc_view.selected_rows, &element_selection));
    const auto* file_key_type = orc_view.file_type->getSubtype(0);
    const auto* selected_key_type = orc_view.selected_type->getSubtype(0);
    DORIS_CHECK(file_key_type != nullptr);
    DORIS_CHECK(selected_key_type != nullptr);
    const auto child_rows = orc_view.selected_rows == nullptr
                                    ? element_size
                                    : static_cast<size_t>(orc_map->keys->numElements);
    const auto* child_selection = orc_view.selected_rows == nullptr ? nullptr : &element_selection;
    auto key_column = map_column.get_keys_ptr()->assert_mutable();
    auto key_view =
            orc_serde_utils::make_child_orc_view(orc_view, file_key_type, selected_key_type,
                                                 orc_map->keys.get(), child_rows, child_selection);
    RETURN_IF_ERROR(orc_serde_utils::read_orc_child_column(key_serde, key_column, key_view));
    map_column.get_keys_ptr() = std::move(key_column);
    const auto* file_value_type = orc_view.file_type->getSubtype(1);
    const auto* selected_value_type = orc_view.selected_type->getSubtype(1);
    DORIS_CHECK(file_value_type != nullptr);
    DORIS_CHECK(selected_value_type != nullptr);
    auto value_column = map_column.get_values_ptr()->assert_mutable();
    auto value_view = orc_serde_utils::make_child_orc_view(
            orc_view, file_value_type, selected_value_type, orc_map->elements.get(),
            orc_view.selected_rows == nullptr ? element_size
                                              : static_cast<size_t>(orc_map->elements->numElements),
            child_selection);
    RETURN_IF_ERROR(orc_serde_utils::read_orc_child_column(value_serde, value_column, value_view));
    map_column.get_values_ptr() = std::move(value_column);
    return Status::OK();
}

} // namespace
Status DataTypeMapSerDe::serialize_column_to_json(const IColumn& column, int64_t start_idx,
                                                  int64_t end_idx, BufferWritable& bw,
                                                  FormatOptions& options) const {
    SERIALIZE_COLUMN_TO_JSON();
}

Status DataTypeMapSerDe::serialize_one_cell_to_json(const IColumn& column, int64_t row_num,
                                                    BufferWritable& bw,
                                                    FormatOptions& options) const {
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;

    const auto& map_column = assert_cast<const ColumnMap&>(*ptr);
    const ColumnArray::Offsets64& offsets = map_column.get_offsets();

    size_t offset = offsets[row_num - 1];
    size_t next_offset = offsets[row_num];

    const IColumn& nested_keys_column = map_column.get_keys();
    const IColumn& nested_values_column = map_column.get_values();
    bw.write("{", 1);
    for (size_t i = offset; i < next_offset; ++i) {
        if (i != offset) {
            bw.write(&options.collection_delim, 1);
            bw.write(" ", 1);
        }
        RETURN_IF_ERROR(key_serde->serialize_one_cell_to_json(nested_keys_column, i, bw, options));
        bw.write(&options.map_key_delim, 1);
        RETURN_IF_ERROR(
                value_serde->serialize_one_cell_to_json(nested_values_column, i, bw, options));
    }
    bw.write("}", 1);
    return Status::OK();
}

Status DataTypeMapSerDe::deserialize_one_cell_from_hive_text(
        IColumn& column, Slice& slice, const FormatOptions& options,
        int hive_text_complex_type_delimiter_level) const {
    if (slice.empty()) {
        // An empty Hive-text field is an empty map ({}), matching Spark/Hive semantics,
        // rather than an error (which the nullable serde would otherwise turn into a NULL).
        auto& map_column = assert_cast<ColumnMap&>(column);
        auto& offsets = map_column.get_offsets();
        offsets.push_back(offsets.back());
        return Status::OK();
    }
    auto& array_column = assert_cast<ColumnMap&>(column);
    auto& offsets = array_column.get_offsets();
    IColumn& nested_key_column = array_column.get_keys();
    IColumn& nested_val_column = array_column.get_values();
    DCHECK(nested_key_column.is_nullable());
    DCHECK(nested_val_column.is_nullable());

    char collection_delimiter =
            options.get_collection_delimiter(hive_text_complex_type_delimiter_level);
    char map_kv_delimiter =
            options.get_collection_delimiter(hive_text_complex_type_delimiter_level + 1);

    std::vector<Slice> key_slices;
    std::vector<Slice> value_slices;

    for (size_t i = 0, from = 0, kv = 0; i <= slice.size; i++) {
        /*
         *  In hive , when you special map key and value delimiter as ':'
         *  for map<int,timestamp> column , the query result is correct , but
         *  for map<timestamp, int> column and map<timestamp,timestamp> column , the query result is incorrect,
         *  because this field have many '_map_kv_delimiter'.
         *
         *  So i use 'kv <= from' in order to get _map_kv_delimiter that appears first.
         * */
        if (i < slice.size && slice[i] == map_kv_delimiter && kv <= from &&
            (options.escape_char == 0 || i == 0 || slice[i - 1] != options.escape_char)) {
            kv = i;
            continue;
        }
        if ((i == slice.size || slice[i] == collection_delimiter) && i >= kv + 1) {
            if (options.escape_char != 0 && i > 0 && slice[i - 1] == options.escape_char) {
                continue;
            }
            key_slices.emplace_back(slice.data + from, kv - from);
            value_slices.emplace_back(slice.data + kv + 1, i - 1 - kv);
            from = i + 1;
            kv = from;
        }
    }

    uint64_t num_keys = 0, num_values = 0;
    Status st;
    st = key_serde->deserialize_column_from_hive_text_vector(
            nested_key_column, key_slices, &num_keys, options,
            hive_text_complex_type_delimiter_level + 2);
    if (st != Status::OK()) {
        return st;
    }

    st = value_serde->deserialize_column_from_hive_text_vector(
            nested_val_column, value_slices, &num_values, options,
            hive_text_complex_type_delimiter_level + 2);
    if (st != Status::OK()) {
        return st;
    }

    CHECK(num_keys == num_values);

    offsets.push_back(offsets.back() + num_values);
    return Status::OK();
}

Status DataTypeMapSerDe::deserialize_column_from_hive_text_vector(
        IColumn& column, std::vector<Slice>& slices, uint64_t* num_deserialized,
        const FormatOptions& options, int hive_text_complex_type_delimiter_level) const {
    DESERIALIZE_COLUMN_FROM_HIVE_TEXT_VECTOR();
    return Status::OK();
}

Status DataTypeMapSerDe::serialize_one_cell_to_hive_text(
        const IColumn& column, int64_t row_num, BufferWritable& bw, FormatOptions& options,
        int hive_text_complex_type_delimiter_level) const {
    auto result = check_column_const_set_readability(column, row_num);
    ColumnPtr ptr = result.first;
    row_num = result.second;

    const auto& map_column = assert_cast<const ColumnMap&>(*ptr);
    const ColumnArray::Offsets64& offsets = map_column.get_offsets();

    size_t start = offsets[row_num - 1];
    size_t end = offsets[row_num];

    const IColumn& nested_keys_column = map_column.get_keys();
    const IColumn& nested_values_column = map_column.get_values();

    char collection_delimiter =
            options.get_collection_delimiter(hive_text_complex_type_delimiter_level);
    char map_kv_delimiter =
            options.get_collection_delimiter(hive_text_complex_type_delimiter_level + 1);

    for (size_t i = start; i < end; ++i) {
        if (i != start) {
            bw.write(collection_delimiter);
        }
        RETURN_IF_ERROR(key_serde->serialize_one_cell_to_hive_text(
                nested_keys_column, i, bw, options, hive_text_complex_type_delimiter_level + 2));
        bw.write(map_kv_delimiter);
        RETURN_IF_ERROR(value_serde->serialize_one_cell_to_hive_text(
                nested_values_column, i, bw, options, hive_text_complex_type_delimiter_level + 2));
    }
    return Status::OK();
}

Status DataTypeMapSerDe::deserialize_column_from_json_vector(IColumn& column,
                                                             std::vector<Slice>& slices,
                                                             uint64_t* num_deserialized,
                                                             const FormatOptions& options) const {
    DESERIALIZE_COLUMN_FROM_JSON_VECTOR()
    return Status::OK();
}

Status DataTypeMapSerDe::deserialize_one_cell_from_json(IColumn& column, Slice& slice,
                                                        const FormatOptions& options) const {
    if (slice.empty()) {
        return Status::InvalidArgument("slice is empty!");
    }
    auto& array_column = assert_cast<ColumnMap&>(column);
    auto& offsets = array_column.get_offsets();
    IColumn& nested_key_column = array_column.get_keys();
    IColumn& nested_val_column = array_column.get_values();
    DCHECK(nested_key_column.is_nullable());
    DCHECK(nested_val_column.is_nullable());
    if (slice[0] != '{') {
        std::stringstream ss;
        ss << slice[0] << '\'';
        return Status::InvalidArgument("Map does not start with '{' character, found '" + ss.str());
    }
    if (slice[slice.size - 1] != '}') {
        std::stringstream ss;
        ss << slice[slice.size - 1] << '\'';
        return Status::InvalidArgument("Map does not end with '}' character, found '" + ss.str());
    }
    // empty map
    if (slice.size == 2) {
        auto last_off = offsets.back();
        offsets.push_back(last_off);
        return Status::OK();
    }

    // remove '{' '}'
    slice.remove_prefix(1);
    slice.remove_suffix(1);
    slice.trim_prefix();

    // deserialize map column from text we have to know how to split from text and support nested
    //  complex type.
    //   1. get item according to collection_delimiter, but if meet collection_delimiter in string, we should ignore it.
    //   2. get kv according map_key_delimiter, but if meet map_key_delimiter in string, we should ignore it.
    //   3. keep a nested level to support nested complex type.
    int nested_level = 0;
    bool has_quote = false;
    int start_pos = 0;
    size_t slice_size = slice.size;
    bool key_added = false;
    int idx = 0;
    int elem_deserialized = 0;
    char quote_char = 0;
    for (; idx < slice_size; ++idx) {
        char c = slice[idx];
        if (c == '"' || c == '\'') {
            if (!has_quote) {
                quote_char = c;
                has_quote = !has_quote;
            } else if (has_quote && quote_char == c) {
                quote_char = 0;
                has_quote = !has_quote;
            }
        } else if (c == '\\' && idx + 1 < slice_size) { //escaped
            ++idx;
        } else if (!has_quote && (c == '[' || c == '{')) {
            ++nested_level;
        } else if (!has_quote && (c == ']' || c == '}')) {
            --nested_level;
        } else if (!has_quote && nested_level == 0 && c == options.map_key_delim && !key_added) {
            // if meet map_key_delimiter and not in quote, we can make it as key elem.
            if (idx == start_pos) {
                continue;
            }
            Slice next(slice.data + start_pos, idx - start_pos);
            next.trim_prefix();
            if (Status st =
                        key_serde->deserialize_one_cell_from_json(nested_key_column, next, options);
                !st.ok()) {
                nested_key_column.pop_back(elem_deserialized);
                nested_val_column.pop_back(elem_deserialized);
                return st;
            }
            // skip delimiter
            start_pos = idx + 1;
            key_added = true;
        } else if (!has_quote && nested_level == 0 && c == options.collection_delim && key_added) {
            // if meet collection_delimiter and not in quote, we can make it as value elem
            if (idx == start_pos) {
                continue;
            }
            Slice next(slice.data + start_pos, idx - start_pos);
            next.trim_prefix();

            if (Status st = value_serde->deserialize_one_cell_from_json(nested_val_column, next,
                                                                        options);
                !st.ok()) {
                nested_key_column.pop_back(elem_deserialized + 1);
                nested_val_column.pop_back(elem_deserialized);
                return st;
            }
            // skip delimiter
            start_pos = idx + 1;
            // reset key_added
            key_added = false;
            ++elem_deserialized;
        }
    }
    // for last value elem
    if (!has_quote && nested_level == 0 && idx == slice_size && idx != start_pos && key_added) {
        Slice next(slice.data + start_pos, idx - start_pos);
        next.trim_prefix();

        if (Status st =
                    value_serde->deserialize_one_cell_from_json(nested_val_column, next, options);
            !st.ok()) {
            nested_key_column.pop_back(elem_deserialized + 1);
            nested_val_column.pop_back(elem_deserialized);
            return st;
        }
        ++elem_deserialized;
    }

    if (nested_key_column.size() != nested_val_column.size()) {
        // nested key and value should always same size otherwise we should popback wrong data
        nested_key_column.pop_back(nested_key_column.size() - offsets.back());
        nested_val_column.pop_back(nested_val_column.size() - offsets.back());
        DCHECK(nested_key_column.size() == nested_val_column.size());
        return Status::InvalidArgument(
                "deserialize map error key_size({}) not equal to value_size{}",
                nested_key_column.size(), nested_val_column.size());
    }
    offsets.emplace_back(offsets.back() + elem_deserialized);
    return Status::OK();
}

void DataTypeMapSerDe::read_one_cell_from_jsonb(IColumn& column, const JsonbValue* arg) const {
    const auto* blob = arg->unpack<JsonbBinaryVal>();
    column.deserialize_and_insert_from_arena(blob->getBlob());
}

void DataTypeMapSerDe::write_one_cell_to_jsonb(const IColumn& column, JsonbWriter& result,
                                               Arena& arena, int32_t col_id, int64_t row_num,
                                               const FormatOptions& options) const {
    result.writeKey(cast_set<JsonbKeyValue::keyid_type>(col_id));
    const char* begin = nullptr;
    // maybe serialize_value_into_arena should move to here later.
    StringRef value = column.serialize_value_into_arena(row_num, arena, begin);
    result.writeStartBinary();
    result.writeBinary(value.data, value.size);
    result.writeEndBinary();
}

Status DataTypeMapSerDe::write_column_to_arrow(const IColumn& column, const NullMap* null_map,
                                               arrow::ArrayBuilder* array_builder, int64_t start,
                                               int64_t end, const cctz::time_zone& ctz) const {
    const auto& map_column = assert_cast<const ColumnMap&>(column);
    const IColumn& nested_keys_column = map_column.get_keys();
    const IColumn& nested_values_column = map_column.get_values();
    // now we default set key value in map is nullable
    DCHECK(nested_keys_column.is_nullable());
    DCHECK(nested_values_column.is_nullable());
    const auto& offsets = map_column.get_offsets();
    // The opted-in Flight LIST schema can retain MAP(NULL, 100), which Arrow MAP rejects.
    if (array_builder->type()->id() == arrow::Type::LIST) {
        auto& list = assert_cast<arrow::ListBuilder&>(*array_builder);
        auto& entries = assert_cast<arrow::StructBuilder&>(*list.value_builder());
        for (int64_t row = start; row < end; ++row) {
            if (null_map && (*null_map)[row]) {
                RETURN_IF_ERROR(checkArrowStatus(list.AppendNull(), column, *array_builder));
                continue;
            }
            RETURN_IF_ERROR(checkArrowStatus(list.Append(), column, *array_builder));
            RETURN_IF_ERROR(
                    checkArrowStatus(entries.AppendValues(offsets[row] - offsets[row - 1], nullptr),
                                     column, *array_builder));
            RETURN_IF_ERROR(key_serde->write_column_to_arrow(nested_keys_column, nullptr,
                                                             entries.field_builder(0),
                                                             offsets[row - 1], offsets[row], ctz));
            RETURN_IF_ERROR(value_serde->write_column_to_arrow(
                    nested_values_column, nullptr, entries.field_builder(1), offsets[row - 1],
                    offsets[row], ctz));
        }
        return Status::OK();
    }
    auto& builder = assert_cast<arrow::MapBuilder&>(*array_builder);
    const auto* keys_nullmap_data =
            assert_cast<const ColumnNullable&>(nested_keys_column).get_null_map_data().data();
    auto* key_builder = builder.key_builder();
    auto* value_builder = builder.item_builder();

    for (size_t r = start; r < end; ++r) {
        if ((null_map && (*null_map)[r])) {
            RETURN_IF_ERROR(checkArrowStatus(builder.AppendNull(), column, *array_builder));
        } else if (simd::contain_one(keys_nullmap_data + offsets[r - 1],
                                     offsets[r] - offsets[r - 1])) {
            // arrow do not support key is null, so we ignore the null key-value
            MutableColumnPtr key_mutable_data = nested_keys_column.clone_empty();
            MutableColumnPtr value_mutable_data = nested_values_column.clone_empty();
            for (size_t i = offsets[r - 1]; i < offsets[r]; ++i) {
                if (keys_nullmap_data[i] == 1) {
                    return Status::Error(ErrorCode::INVALID_ARGUMENT,
                                         "Can not write null value of map key to arrow.");
                }
                key_mutable_data->insert_from(nested_keys_column, i);
                value_mutable_data->insert_from(nested_values_column, i);
            }
            RETURN_IF_ERROR(checkArrowStatus(builder.Append(), column, *array_builder));

            RETURN_IF_ERROR(key_serde->write_column_to_arrow(
                    *key_mutable_data, nullptr, key_builder, 0, key_mutable_data->size(), ctz));
            RETURN_IF_ERROR(value_serde->write_column_to_arrow(*value_mutable_data, nullptr,
                                                               value_builder, 0,
                                                               value_mutable_data->size(), ctz));
        } else {
            RETURN_IF_ERROR(checkArrowStatus(builder.Append(), column, *array_builder));
            RETURN_IF_ERROR(key_serde->write_column_to_arrow(
                    nested_keys_column, nullptr, key_builder, offsets[r - 1], offsets[r], ctz));
            RETURN_IF_ERROR(value_serde->write_column_to_arrow(
                    nested_values_column, nullptr, value_builder, offsets[r - 1], offsets[r], ctz));
        }
    }
    return Status::OK();
}

namespace {

template <typename WriteKey, typename WriteValue>
Status write_map_column_to_target(const IColumn& column, const NullMap* null_map,
                                  arrow::ArrayBuilder* array_builder, int64_t start, int64_t end,
                                  WriteKey&& write_key, WriteValue&& write_value) {
    auto& builder = assert_cast<arrow::MapBuilder&>(*array_builder);
    const auto& map_column = assert_cast<const ColumnMap&>(column);
    const IColumn& nested_keys_column = map_column.get_keys();
    const IColumn& nested_values_column = map_column.get_values();
    DCHECK(nested_keys_column.is_nullable());
    DCHECK(nested_values_column.is_nullable());
    const auto* keys_nullmap_data =
            check_and_get_column<ColumnNullable>(nested_keys_column)->get_null_map_data().data();
    const auto& offsets = map_column.get_offsets();
    auto* key_builder = builder.key_builder();
    auto* value_builder = builder.item_builder();

    for (int64_t row = start; row < end; ++row) {
        if (null_map != nullptr && (*null_map)[row]) {
            RETURN_IF_ERROR(checkArrowStatus(builder.AppendNull(), column, *array_builder));
            continue;
        }
        if (simd::contain_one(keys_nullmap_data + offsets[row - 1],
                              offsets[row] - offsets[row - 1])) {
            return Status::Error(ErrorCode::INVALID_ARGUMENT,
                                 "Can not write null value of map key to arrow.");
        }
        RETURN_IF_ERROR(checkArrowStatus(builder.Append(), column, *array_builder));
        RETURN_IF_ERROR(write_key(nested_keys_column, key_builder, offsets[row - 1], offsets[row]));
        RETURN_IF_ERROR(
                write_value(nested_values_column, value_builder, offsets[row - 1], offsets[row]));
    }
    return Status::OK();
}

} // namespace

Status DataTypeMapSerDe::write_column_to_paimon_arrow(const std::shared_ptr<const IDataType>& type,
                                                      const IColumn& column,
                                                      const NullMap* null_map,
                                                      const std::shared_ptr<arrow::Field>& field,
                                                      arrow::ArrayBuilder* array_builder,
                                                      int64_t start, int64_t end,
                                                      const cctz::time_zone& ctz) const {
    // Reject an incompatible target before casting its nested schema or builder.
    if (field->type()->id() != arrow::Type::MAP ||
        array_builder->type()->id() != arrow::Type::MAP) {
        return Status::InvalidArgument("Paimon map writer requires an Arrow map field");
    }
    const auto& map_type = assert_cast<const DataTypeMap&>(*type);
    const auto& arrow_map_type = assert_cast<const arrow::MapType&>(*field->type());
    const auto& key_field = arrow_map_type.key_field();
    const auto& value_field = arrow_map_type.item_field();
    return write_map_column_to_target(
            column, null_map, array_builder, start, end,
            [&](const IColumn& nested_keys, arrow::ArrayBuilder* key_builder, int64_t nested_start,
                int64_t nested_end) {
                return key_serde->write_column_to_paimon_arrow(map_type.get_key_type(), nested_keys,
                                                               nullptr, key_field, key_builder,
                                                               nested_start, nested_end, ctz);
            },
            [&](const IColumn& nested_values, arrow::ArrayBuilder* value_builder,
                int64_t nested_start, int64_t nested_end) {
                return value_serde->write_column_to_paimon_arrow(
                        map_type.get_value_type(), nested_values, nullptr, value_field,
                        value_builder, nested_start, nested_end, ctz);
            });
}

Status DataTypeMapSerDe::write_column_to_iceberg_arrow(const std::shared_ptr<const IDataType>& type,
                                                       const IColumn& column,
                                                       const NullMap* null_map,
                                                       const std::shared_ptr<arrow::Field>& field,
                                                       arrow::ArrayBuilder* array_builder,
                                                       int64_t start, int64_t end,
                                                       const cctz::time_zone& ctz) const {
    // Reject an incompatible target before casting its nested schema or builder.
    if (field->type()->id() != arrow::Type::MAP ||
        array_builder->type()->id() != arrow::Type::MAP) {
        return Status::InvalidArgument("Iceberg map writer requires an Arrow map field");
    }
    const auto& map_type = assert_cast<const DataTypeMap&>(*type);
    const auto& arrow_map_type = assert_cast<const arrow::MapType&>(*field->type());
    const auto& key_field = arrow_map_type.key_field();
    const auto& value_field = arrow_map_type.item_field();
    return write_map_column_to_target(
            column, null_map, array_builder, start, end,
            [&](const IColumn& nested_keys, arrow::ArrayBuilder* key_builder, int64_t nested_start,
                int64_t nested_end) {
                return key_serde->write_column_to_iceberg_arrow(
                        map_type.get_key_type(), nested_keys, nullptr, key_field, key_builder,
                        nested_start, nested_end, ctz);
            },
            [&](const IColumn& nested_values, arrow::ArrayBuilder* value_builder,
                int64_t nested_start, int64_t nested_end) {
                return value_serde->write_column_to_iceberg_arrow(
                        map_type.get_value_type(), nested_values, nullptr, value_field,
                        value_builder, nested_start, nested_end, ctz);
            });
}

Status DataTypeMapSerDe::read_column_from_arrow(IColumn& column, const arrow::Array* arrow_array,
                                                int64_t start, int64_t end,
                                                const cctz::time_zone& ctz) const {
    auto& column_map = static_cast<ColumnMap&>(column);
    auto& offsets_data = column_map.get_offsets();
    const auto* concrete_map = dynamic_cast<const arrow::MapArray*>(arrow_array);
    // A valid non-MAP Arrow column has no map offsets; reject it before accessing them.
    if (concrete_map == nullptr) {
        return Status::InvalidArgument("Expected Arrow MapArray, got {}",
                                       arrow_array->type()->ToString());
    }
    auto arrow_offsets_array = concrete_map->offsets();
    auto* arrow_offsets = dynamic_cast<arrow::Int32Array*>(arrow_offsets_array.get());
    if (config::enable_arrow_input_validation) {
        check_arrow_map_offsets(*concrete_map, start, end);
    }
    auto prev_size = offsets_data.back();

    const auto* base_offsets_ptr = reinterpret_cast<const uint8_t*>(arrow_offsets->raw_values());
    const size_t offset_element_size = sizeof(int32_t);
    const uint8_t* start_offset_ptr = base_offsets_ptr + start * offset_element_size;
    const uint8_t* end_offset_ptr = base_offsets_ptr + end * offset_element_size;
    auto arrow_nested_start_offset = unaligned_load<int32_t>(start_offset_ptr);
    auto arrow_nested_end_offset = unaligned_load<int32_t>(end_offset_ptr);
    for (int64_t i = start + 1; i < end + 1; ++i) {
        const uint8_t* current_offset_ptr = base_offsets_ptr + i * offset_element_size;
        auto current_offset = unaligned_load<int32_t>(current_offset_ptr);
        // convert to doris offset, start from offsets.back()
        offsets_data.emplace_back(prev_size + current_offset - arrow_nested_start_offset);
    }
    // The entries of a NULL map row are unspecified, as under a NULL list row, and are not decoded.
    // The offsets buffer may be misaligned (e.g. from a Python UDF), so read it like the loop above:
    // MapArray::value_offset() is an aligned int32_t load.
    const auto entry_slots = [base_offsets_ptr](int64_t row) {
        return std::pair<int64_t, int64_t>(
                unaligned_load<int32_t>(base_offsets_ptr + row * sizeof(int32_t)),
                unaligned_load<int32_t>(base_offsets_ptr + (row + 1) * sizeof(int32_t)));
    };
    std::shared_ptr<arrow::Array> keys;
    RETURN_IF_ERROR(mask_arrow_children_hidden_by_null_parents(
            *concrete_map, start, end, concrete_map->keys(), entry_slots, &keys));
    std::shared_ptr<arrow::Array> items;
    RETURN_IF_ERROR(mask_arrow_children_hidden_by_null_parents(
            *concrete_map, start, end, concrete_map->items(), entry_slots, &items));
    RETURN_IF_ERROR(key_serde->read_column_from_arrow(column_map.get_keys(), keys.get(),
                                                      arrow_nested_start_offset,
                                                      arrow_nested_end_offset, ctz));
    RETURN_IF_ERROR(value_serde->read_column_from_arrow(column_map.get_values(), items.get(),
                                                        arrow_nested_start_offset,
                                                        arrow_nested_end_offset, ctz));
    return Status::OK();
}

Status DataTypeMapSerDe::write_column_to_mysql_binary(const IColumn& column,
                                                      MysqlRowBinaryBuffer& result, int64_t row_idx,
                                                      bool col_const,
                                                      const FormatOptions& options) const {
    return Status::NotSupported("Map type does not support write to mysql binary format");
}

Status DataTypeMapSerDe::write_column_to_orc(const std::string& timezone, const IColumn& column,
                                             const NullMap* null_map,
                                             orc::ColumnVectorBatch* orc_col_batch, int64_t start,
                                             int64_t end, Arena& arena,
                                             const FormatOptions& options) const {
    auto* cur_batch = dynamic_cast<orc::MapVectorBatch*>(orc_col_batch);
    cur_batch->offsets[0] = 0;

    const auto& map_column = assert_cast<const ColumnMap&>(column);
    const ColumnArray::Offsets64& offsets = map_column.get_offsets();
    const IColumn& nested_keys_column = map_column.get_keys();
    const IColumn& nested_values_column = map_column.get_values();
    const size_t source_nested_start = start == 0 ? 0 : offsets[start - 1];
    const size_t source_nested_end = end == 0 ? source_nested_start : offsets[end - 1];
    const bool has_masked_row =
            null_map != nullptr && std::any_of(null_map->begin() + start, null_map->begin() + end,
                                               [](UInt8 is_null) { return is_null != 0; });
    if (!has_masked_row) {
        for (size_t row_id = start; row_id < end; row_id++) {
            cur_batch->offsets[row_id - start + 1] = offsets[row_id] - source_nested_start;
        }
        RETURN_IF_ERROR(key_serde->write_column_to_orc(timezone, nested_keys_column, nullptr,
                                                       cur_batch->keys.get(), source_nested_start,
                                                       source_nested_end, arena, options));
        RETURN_IF_ERROR(value_serde->write_column_to_orc(
                timezone, nested_values_column, nullptr, cur_batch->elements.get(),
                source_nested_start, source_nested_end, arena, options));
        cur_batch->keys->numElements = source_nested_end - source_nested_start;
        cur_batch->elements->numElements = source_nested_end - source_nested_start;
        cur_batch->numElements = end - start;
        return Status::OK();
    }

    auto packed_keys_column = nested_keys_column.clone_empty();
    auto packed_values_column = nested_values_column.clone_empty();
    size_t packed_nested_size = 0;
    for (size_t row_id = start; row_id < end; row_id++) {
        const size_t nested_start = row_id == 0 ? 0 : offsets[row_id - 1];
        size_t next_offset = offsets[row_id];
        // ORC omits collection payload for absent parent rows, so keys, values, and offsets must
        // share one compacted coordinate space when a nullable ancestor masks a populated map.
        if (!(*null_map)[row_id]) {
            packed_keys_column->insert_range_from(nested_keys_column, nested_start,
                                                  next_offset - nested_start);
            packed_values_column->insert_range_from(nested_values_column, nested_start,
                                                    next_offset - nested_start);
            packed_nested_size += next_offset - nested_start;
        }
        cur_batch->offsets[row_id - start + 1] = packed_nested_size;
    }
    RETURN_IF_ERROR(key_serde->write_column_to_orc(timezone, *packed_keys_column, nullptr,
                                                   cur_batch->keys.get(), 0, packed_nested_size,
                                                   arena, options));
    RETURN_IF_ERROR(value_serde->write_column_to_orc(timezone, *packed_values_column, nullptr,
                                                     cur_batch->elements.get(), 0,
                                                     packed_nested_size, arena, options));
    // String batches borrow their source bytes, but the packed columns are local to this call;
    // keep only those borrowed leaves in the write Arena until Writer::add() consumes them.
    orc_serde_utils::copy_orc_string_data_to_arena(cur_batch->keys.get(), arena);
    orc_serde_utils::copy_orc_string_data_to_arena(cur_batch->elements.get(), arena);
    cur_batch->keys->numElements = packed_nested_size;
    cur_batch->elements->numElements = packed_nested_size;

    cur_batch->numElements = end - start;
    return Status::OK();
}

Status DataTypeMapSerDe::write_column_to_pb(const IColumn& column, PValues& result, int64_t start,
                                            int64_t end) const {
    const auto& map_column = assert_cast<const ColumnMap&>(column);
    auto* ptype = result.mutable_type();
    ptype->set_id(PGenericType::MAP);
    const ColumnArray::Offsets64& offsets = map_column.get_offsets();
    const IColumn& nested_keys_column = map_column.get_keys();
    const IColumn& nested_values_column = map_column.get_values();
    auto* key_child_element = result.add_child_element();
    auto* value_child_element = result.add_child_element();
    for (size_t row_id = start; row_id < end; row_id++) {
        size_t offset = offsets[row_id - 1];
        size_t next_offset = offsets[row_id];
        result.add_child_offset(next_offset);
        RETURN_IF_ERROR(key_serde->write_column_to_pb(nested_keys_column, *key_child_element,
                                                      offset, next_offset));
        RETURN_IF_ERROR(value_serde->write_column_to_pb(nested_values_column, *value_child_element,
                                                        offset, next_offset));
    }
    return Status::OK();
}

Status DataTypeMapSerDe::read_column_from_pb(IColumn& column, const PValues& arg) const {
    auto& map_column = assert_cast<ColumnMap&>(column);
    auto& offsets = map_column.get_offsets();
    auto& key_column = map_column.get_keys();
    auto& value_column = map_column.get_values();
    for (int i = 0; i < arg.child_offset_size(); ++i) {
        offsets.emplace_back(arg.child_offset(i));
    }
    for (int i = 0; i < arg.child_element_size(); i = i + 2) {
        RETURN_IF_ERROR(key_serde->read_column_from_pb(key_column, arg.child_element(i)));
        RETURN_IF_ERROR(value_serde->read_column_from_pb(value_column, arg.child_element(i + 1)));
    }
    return Status::OK();
}

template <bool is_strict_mode>
Status DataTypeMapSerDe::_from_string(StringRef& str, IColumn& column,
                                      const FormatOptions& options) const {
    if (str.empty()) {
        return Status::InvalidArgument("slice is empty!");
    }
    auto& map_column = assert_cast<ColumnMap&>(column);
    auto& offsets = map_column.get_offsets();
    IColumn& nested_key_column = map_column.get_keys();
    IColumn& nested_val_column = map_column.get_values();
    DCHECK(nested_key_column.is_nullable());
    DCHECK(nested_val_column.is_nullable());
    if (str.front() != '{') {
        std::stringstream ss;
        ss << str.front() << '\'';
        return Status::InvalidArgument("Map does not start with '{' character, found '" + ss.str());
    }
    if (str.back() != '}') {
        std::stringstream ss;
        ss << str.back() << '\'';
        return Status::InvalidArgument("Map does not end with '}' character, found '" + ss.str());
    }
    // empty map
    if (str.size == 2) {
        auto last_off = offsets.back();
        offsets.push_back(last_off);
        return Status::OK();
    }
    str = str.substring(1, str.size - 2); // remove '{' '}'

    auto split_result = ComplexTypeDeserializeUtil::split_by_delimiter(str, [&](char c) {
        return c == options.map_key_delim || c == options.collection_delim;
    });

    // check syntax error
    if (split_result.size() % 2 != 0) {
        return Status::InvalidArgument("Map does not have even number of key-value pairs");
    }

    std::vector<StringRef> key_slices;
    std::vector<StringRef> value_slices;

    for (int i = 0; i < split_result.size(); i += 2) {
        // : , : , : , :
        if (split_result[i].delimiter != options.map_key_delim) {
            return Status::InvalidArgument("Map key-value pair does not have map key delimiter");
        }
        if (i != 0 && split_result[i - 1].delimiter != options.collection_delim) {
            return Status::InvalidArgument("Map key-value pair does not have collection delimiter");
        }
        key_slices.push_back(split_result[i].element);
        value_slices.push_back(split_result[i + 1].element);
    }

    DCHECK(nested_key_column.is_nullable());
    DCHECK(nested_val_column.is_nullable());
    DCHECK_EQ(key_slices.size(), value_slices.size());
    uint64_t key_value_size = key_slices.size();
    for (int i = 0; i < key_value_size; i++) {
        RETURN_IF_ERROR(ComplexTypeDeserializeUtil::process_column<is_strict_mode>(
                key_serde, nested_key_column, key_slices[i], options));
        RETURN_IF_ERROR(ComplexTypeDeserializeUtil::process_column<is_strict_mode>(
                value_serde, nested_val_column, value_slices[i], options));
    }
    offsets.push_back(offsets.back() + key_value_size);
    return Status::OK();
}

Status DataTypeMapSerDe::from_string(StringRef& str, IColumn& column,
                                     const FormatOptions& options) const {
    return _from_string<false>(str, column, options);
}
Status DataTypeMapSerDe::from_string_strict_mode(StringRef& str, IColumn& column,
                                                 const FormatOptions& options) const {
    return _from_string<true>(str, column, options);
}

Status DataTypeMapSerDe::serialize_column_to_jsonb(const IColumn& from_column, int64_t row_num,
                                                   JsonbWriter& writer,
                                                   const FormatOptions& options) const {
    const auto& map_column = assert_cast<const ColumnMap&>(from_column);
    const ColumnArray::Offsets64& offsets = map_column.get_offsets();

    size_t offset = offsets[row_num - 1];
    size_t next_offset = offsets[row_num];

    const IColumn& keys_column = map_column.get_keys();
    const IColumn& values_column = map_column.get_values();

    DCHECK(keys_column.is_nullable());
    DCHECK(values_column.is_nullable());

    const auto* key_string_column = check_and_get_column<ColumnString>(
            assert_cast<const ColumnNullable&>(keys_column).get_nested_column());

    if (key_string_column == nullptr) {
        return Status::InternalError("Cast to Jsonb failed, map key is not string type");
    }

    if (!writer.writeStartObject()) {
        return Status::InternalError("writeStartObject failed");
    }
    for (size_t i = offset; i < next_offset; ++i) {
        auto key_str = key_string_column->get_data_at(i);
        // check key size
        if (key_str.size > std::numeric_limits<uint8_t>::max()) {
            return Status::InvalidArgument("key size exceeds max limit {} ", key_str.to_string());
        }
        // write key
        if (!writer.writeKey(key_str.data, (uint8_t)key_str.size)) {
            return Status::InternalError("writeKey failed : {}", key_str.to_string());
        }
        // write value
        RETURN_IF_ERROR(value_serde->serialize_column_to_jsonb(values_column, i, writer, options));
    }

    if (!writer.writeEndObject()) {
        return Status::InternalError("writeEndObject failed");
    }
    return Status::OK();
}
void DataTypeMapSerDe::to_string(const IColumn& column, size_t row_num, BufferWritable& bw,
                                 const FormatOptions& options) const {
    const auto& map_column = assert_cast<const ColumnMap&>(column);
    const ColumnArray::Offsets64& offsets = map_column.get_offsets();

    size_t offset = offsets[row_num - 1];
    size_t next_offset = offsets[row_num];

    const IColumn& nested_keys_column = map_column.get_keys();
    const IColumn& nested_values_column = map_column.get_values();
    bw.write("{", 1);
    for (size_t i = offset; i < next_offset; ++i) {
        if (i != offset) {
            bw.write(", ", 2);
        }
        key_serde->to_string(nested_keys_column, i, bw, options);
        bw.write(":", 1);
        value_serde->to_string(nested_values_column, i, bw, options);
    }
    bw.write("}", 1);
}

bool DataTypeMapSerDe::write_column_to_presto_text(const IColumn& column, BufferWritable& bw,
                                                   int64_t row_idx,
                                                   const FormatOptions& options) const {
    const auto& map_column = assert_cast<const ColumnMap&>(column);
    const ColumnArray::Offsets64& offsets = map_column.get_offsets();

    size_t offset = offsets[row_idx - 1];
    size_t next_offset = offsets[row_idx];

    const IColumn& nested_keys_column = map_column.get_keys();
    const IColumn& nested_values_column = map_column.get_values();
    bw.write("{", 1);
    for (size_t i = offset; i < next_offset; ++i) {
        if (i != offset) {
            bw.write(", ", 2);
        }
        key_serde->write_column_to_presto_text(nested_keys_column, bw, i, options);
        bw.write("=", 1);
        value_serde->write_column_to_presto_text(nested_values_column, bw, i, options);
    }
    bw.write("}", 1);

    return true;
}

bool DataTypeMapSerDe::write_column_to_hive_text(const IColumn& column, BufferWritable& bw,
                                                 int64_t row_idx,
                                                 const FormatOptions& options) const {
    const auto& map_column = assert_cast<const ColumnMap&>(column);
    const ColumnArray::Offsets64& offsets = map_column.get_offsets();

    size_t offset = offsets[row_idx - 1];
    size_t next_offset = offsets[row_idx];

    const IColumn& nested_keys_column = map_column.get_keys();
    const IColumn& nested_values_column = map_column.get_values();
    bw.write("{", 1);
    for (size_t i = offset; i < next_offset; ++i) {
        if (i != offset) {
            bw.write(",", 1);
        }
        key_serde->write_column_to_hive_text(nested_keys_column, bw, i, options);
        bw.write(":", 1);
        value_serde->write_column_to_hive_text(nested_values_column, bw, i, options);
    }
    bw.write("}", 1);

    return true;
}

Status DataTypeMapSerDe::read_column_from_orc(IColumn& column,
                                              const OrcDecodedColumnView& view) const {
    DORIS_CHECK(view.file_type != nullptr);
    DORIS_CHECK(view.batch != nullptr);
    DORIS_CHECK(view.file_type->getKind() == ::orc::TypeKind::MAP);
    if (orc_serde_utils::orc_decode_row_count(view.rows, view.selected_rows) == 0) {
        return Status::OK();
    }
    return decode_map_orc_values(key_serde, value_serde, column, view);
}

Status DataTypeMapSerDe::deserialize_one_cell_from_simdjson(IColumn& column,
                                                            simdjson::ondemand::value& input,
                                                            const FormatOptions& options,
                                                            SimdJsonReadContext& context,
                                                            const std::string& column_name) const {
    if (input.type().value() != simdjson::ondemand::json_type::object) {
        return Status::DataQualityError("Json value isn't object, but the column `{}` is map.",
                                        column_name);
    }
    auto& target = assert_cast<ColumnMap&>(column);
    auto keys_owner = target.get_keys_ptr()->assert_mutable();
    auto values_owner = target.get_values_ptr()->assert_mutable();
    auto& keys = *keys_owner;
    auto& values = *values_owner;

    size_t field_count = 0;
    for (simdjson::ondemand::field field : input.get_object()) {
        const auto key = context.decoded_key(field);
        Slice slice {key.data(), key.size()};
        // Object keys are decoded strings, not JSON tokens; preserve the reader's text conversion.
        if (keys.is_nullable()) {
            auto& nullable = assert_cast<ColumnNullable&>(keys);
            auto& nested_key = nullable.get_nested_column();
            nullable.get_null_map_data().push_back(0);
            RETURN_IF_ERROR(key_serde->get_nested_serdes()[0]->deserialize_one_cell_from_json(
                    nested_key, slice, options));
        } else {
            RETURN_IF_ERROR(key_serde->deserialize_one_cell_from_json(keys, slice, options));
        }
        auto value = field.value();
        RETURN_IF_ERROR(value_serde->deserialize_one_cell_from_simdjson(
                values, value, options, context, column_name + ".value"));
        ++field_count;
    }
    auto& offsets = target.get_offsets();
    offsets.push_back(offsets.back() + field_count);
    return Status::OK();
}

} // namespace doris
