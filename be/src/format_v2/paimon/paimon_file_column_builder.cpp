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

#include "format_v2/paimon/paimon_file_column_builder.h"

#include <algorithm>
#include <limits>
#include <string>

#include "core/column/column_array.h"
#include "core/column/column_file.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_file.h"

namespace doris::format::paimon {

namespace {
Status bind_file_references(IColumn& column, uint32_t source_id, const IColumn::Filter* visible) {
    if (auto* nullable = check_and_get_column<ColumnNullable>(column)) {
        IColumn::Filter nested_visible(nullable->size());
        const auto& null_map = nullable->get_null_map_data();
        for (size_t row = 0; row < nested_visible.size(); ++row) {
            nested_visible[row] = (!visible || (*visible)[row]) && !null_map[row];
        }
        return bind_file_references(nullable->get_nested_column(), source_id, &nested_visible);
    }
    if (auto* file = check_and_get_column<ColumnFile>(column)) {
        DORIS_CHECK(!file->has_blob_references());
        auto ids = ColumnOffset32::create(file->size(), 0);
        auto row_ids = ColumnOffset64::create(file->size(), 0);
        const auto& uri = file->get_column(DataTypeFile::URI_FIELD_INDEX);
        const auto& inline_payload = file->get_column(DataTypeFile::INLINE_FIELD_INDEX);
        for (size_t row = 0; row < file->size(); ++row) {
            // NULL parents and inline payloads must never become remote-read requests.
            if ((!visible || (*visible)[row]) && !uri.is_null_at(row) &&
                inline_payload.is_null_at(row)) {
                ids->get_data()[row] = source_id;
            }
        }
        file->set_blob_ids(std::move(ids), std::move(row_ids));
        return Status::OK();
    }
    const auto expand_visible = [&](const auto& offsets, size_t nested_size) {
        IColumn::Filter nested_visible;
        if (visible) {
            nested_visible.resize_fill(nested_size, 0);
            for (size_t row = 0; row < offsets.size(); ++row) {
                if ((*visible)[row]) {
                    std::fill(nested_visible.begin() + offsets[row - 1],
                              nested_visible.begin() + offsets[row], 1);
                }
            }
        }
        return nested_visible;
    };
    if (auto* array = check_and_get_column<ColumnArray>(column)) {
        auto nested_visible = expand_visible(array->get_offsets(), array->get_data().size());
        return bind_file_references(array->get_data(), source_id,
                                    visible ? &nested_visible : nullptr);
    }
    if (auto* map = check_and_get_column<ColumnMap>(column)) {
        auto nested_visible = expand_visible(map->get_offsets(), map->get_keys().size());
        RETURN_IF_ERROR(bind_file_references(map->get_keys(), source_id,
                                             visible ? &nested_visible : nullptr));
        return bind_file_references(map->get_values(), source_id,
                                    visible ? &nested_visible : nullptr);
    }
    if (auto* structure = check_and_get_column<ColumnStruct>(column)) {
        for (size_t child = 0; child < structure->tuple_size(); ++child) {
            RETURN_IF_ERROR(bind_file_references(structure->get_column(child), source_id, visible));
        }
    }
    return Status::OK();
}
} // namespace

Status bind_paimon_file_references(ColumnPtr* column, uint32_t source_id) {
    DORIS_CHECK(source_id > 0);
    auto mutable_column = IColumn::mutate(std::move(*column));
    auto status = bind_file_references(*mutable_column, source_id, nullptr);
    *column = std::move(mutable_column);
    return status;
}

PaimonFileColumnBuilder::PaimonFileColumnBuilder(const DataTypePtr& result_column_type,
                                                 PaimonBlobOutputMode output_mode,
                                                 int64_t max_inline_size, size_t row_count)
        : _output_mode(output_mode),
          _max_inline_size(max_inline_size),
          _result_nullable(result_column_type->is_nullable()),
          _result_column(result_column_type->create_column()),
          _file_value(Field::create_field<TYPE_FILE>(File(DataTypeFile::FIELD_COUNT))) {
    _result_column->reserve(row_count);
}

Status PaimonFileColumnBuilder::append_null() {
    if (!_result_nullable) {
        return Status::Corruption("NULL in required Paimon BLOB value");
    }
    _result_column->insert_default();
    return Status::OK();
}

Status PaimonFileColumnBuilder::_check_inline_size(int64_t payload_length) const {
    if (payload_length < 0) {
        return Status::Corruption("Negative Paimon BLOB payload length");
    }
    if (payload_length > _max_inline_size) {
        return Status::InvalidArgument(
                "Paimon BLOB inline size {} bytes exceeds paimon_blob_max_size={} bytes. "
                "Increase paimon_blob_max_size or use blob-as-descriptor=true",
                payload_length, _max_inline_size);
    }
    if (payload_length > std::numeric_limits<int32_t>::max()) {
        return Status::NotSupported("BLOB payload exceeds FILE inline VARBINARY capacity");
    }
    return Status::OK();
}

Status PaimonFileColumnBuilder::_append_inline(int64_t payload_length) {
    if (_payload_buffer.size() != static_cast<size_t>(payload_length)) {
        return Status::Corruption("Paimon BLOB payload size does not match its reference");
    }
    auto& file_fields = _file_value.get<TYPE_FILE>();
    file_fields.assign(DataTypeFile::FIELD_COUNT, Field());
    file_fields.blob_source_id = 0;
    file_fields[DataTypeFile::INLINE_FIELD_INDEX] = Field::create_field<TYPE_VARBINARY>(
            StringView(_payload_buffer.data(), static_cast<uint32_t>(_payload_buffer.size())));
    // insert() copies borrowed payload bytes before the next read reuses the buffer.
    _result_column->insert(_file_value);
    return Status::OK();
}

void PaimonFileColumnBuilder::_append_file_reference(const PaimonBlobLocation& blob_location) {
    auto& file_fields = _file_value.get<TYPE_FILE>();
    file_fields.assign(DataTypeFile::FIELD_COUNT, Field());
    file_fields.blob_source_id = 0;
    file_fields[DataTypeFile::URI_FIELD_INDEX] =
            Field::create_field<TYPE_STRING>(std::string(blob_location.uri));
    file_fields[DataTypeFile::OFFSET_FIELD_INDEX] =
            Field::create_field<TYPE_BIGINT>(blob_location.offset);
    file_fields[DataTypeFile::SIZE_FIELD_INDEX] =
            Field::create_field<TYPE_BIGINT>(blob_location.length);
    _result_column->insert(_file_value);
}

} // namespace doris::format::paimon
