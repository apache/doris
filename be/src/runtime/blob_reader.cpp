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

#include "runtime/blob_reader.h"

#include "common/logging.h"
#include "core/column/column_file.h"
#include "core/data_type/data_type_file.h"
#include "format_v2/lance/lance_blob_reader.h"
#include "format_v2/paimon/paimon_blob_reader.h"
#include "gen_cpp/PlanNodes_types.h"

namespace doris {
BlobReader::Type BlobReader::get_type(const TBlobReadResource& blob_read_resource) {
    if (blob_read_resource.__isset.lance_resource) {
        return Type::LANCE;
    }
    DORIS_CHECK(blob_read_resource.__isset.paimon_resource);
    return Type::PAIMON;
}

std::unique_ptr<BlobReader> BlobReader::create(Type blob_reader_type) {
    if (blob_reader_type == Type::LANCE) {
        return std::make_unique<format::lance::LanceBlobReader>();
    }
    DORIS_CHECK(blob_reader_type == Type::PAIMON);
    return std::make_unique<format::paimon::PaimonBlobReader>();
}

Status BlobReader::validate_resources(
        const std::map<int32_t, TBlobReadResource>& resources_by_source_id) {
    for (const auto& [source_id, blob_read_resource] : resources_by_source_id) {
        if (source_id <= 0 || !blob_read_resource.__isset.source_id ||
            blob_read_resource.source_id != source_id ||
            blob_read_resource.__isset.lance_resource ==
                    blob_read_resource.__isset.paimon_resource) {
            return Status::InvalidArgument("Incomplete FILE resource {}", source_id);
        }
        if (blob_read_resource.__isset.lance_resource) {
            RETURN_IF_ERROR(format::lance::LanceBlobReader::validate_resource(
                    blob_read_resource.lance_resource));
        } else if (!blob_read_resource.paimon_resource.__isset.file_type) {
            return Status::InvalidArgument("Paimon FILE resource requires a filesystem type");
        }
    }
    return Status::OK();
}

BlobReadRequest BlobReader::request_at(const ColumnFile& file_column, size_t row_index) {
    const auto& uri_column = file_column.get_column(DataTypeFile::URI_FIELD_INDEX);
    const auto& offset_column = file_column.get_column(DataTypeFile::OFFSET_FIELD_INDEX);
    const auto& size_column = file_column.get_column(DataTypeFile::SIZE_FIELD_INDEX);
    const auto uri_value = uri_column.is_null_at(row_index)
                                   ? StringRef()
                                   : uri_column.get_nested_column().get_data_at(row_index);
    return {.source_id = file_column.blob_source_id_at(row_index),
            .row_id = file_column.blob_row_id_at(row_index),
            .uri = std::string_view(uri_value.data, uri_value.size),
            .offset = offset_column.is_null_at(row_index)
                              ? -1
                              : offset_column.get_nested_column().get_int(row_index),
            .length = size_column.is_null_at(row_index)
                              ? -1
                              : size_column.get_nested_column().get_int(row_index),
            .output_row_index = row_index};
}

} // namespace doris
