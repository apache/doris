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
std::unique_ptr<BlobReader> BlobReader::create(const TBlobReadResource& blob_read_resource) {
    DORIS_CHECK(blob_read_resource.__isset.provider);
    if (blob_read_resource.provider == TBlobReadProvider::LANCE) {
        return std::make_unique<format::lance::LanceBlobReader>();
    }
    DORIS_CHECK(blob_read_resource.provider == TBlobReadProvider::PAIMON);
    return std::make_unique<format::paimon::PaimonBlobReader>();
}

Status validate_blob_read_resource(int32_t source_id, const TBlobReadResource& resource) {
    // Each resource needs an explicit provider and exactly one matching payload for dispatch.
    if (source_id <= 0 || !resource.__isset.source_id || resource.source_id != source_id ||
        !resource.__isset.provider ||
        resource.__isset.lance_resource == resource.__isset.paimon_resource) {
        return Status::InvalidArgument("Incomplete FILE resource {}", source_id);
    }
    switch (resource.provider) {
    case TBlobReadProvider::LANCE:
        // For example, provider=LANCE with only paimon_resource must fail before dispatch.
        if (!resource.__isset.lance_resource) {
            return Status::InvalidArgument("FILE resource {} provider/payload mismatch", source_id);
        }
        RETURN_IF_ERROR(format::lance::LanceBlobReader::validate_resource(resource.lance_resource));
        break;
    case TBlobReadProvider::PAIMON:
        if (!resource.__isset.paimon_resource) {
            return Status::InvalidArgument("FILE resource {} provider/payload mismatch", source_id);
        }
        RETURN_IF_ERROR(
                format::paimon::PaimonBlobReader::validate_resource(resource.paimon_resource));
        break;
    default:
        return Status::InvalidArgument("Unknown FILE resource {} provider {}", source_id,
                                       static_cast<int>(resource.provider));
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
