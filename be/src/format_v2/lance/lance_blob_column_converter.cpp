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

#include "format_v2/lance/lance_blob_column_converter.h"

#include <arrow/array.h>
#include <fmt/format.h>

#include <limits>

#include "core/column/column.h"
#include "core/data_type/data_type_file.h"
#include "format_v2/lance/lance_reader_helper.h"
#include "util/url_coding.h"

namespace doris::format::lance {

Status append_lance_blob_descriptors(const std::shared_ptr<arrow::Array>& descriptors,
                                     std::span<const uint64_t> row_ids,
                                     std::string_view column_name, uint32_t source_id,
                                     IColumn& output_column) {
    if (source_id == 0) {
        return Status::InvalidArgument("Lance BLOB source ID was not assigned by FE");
    }
    const auto descriptor_array = std::dynamic_pointer_cast<arrow::StructArray>(descriptors);
    if (!descriptor_array || descriptor_array->length() != row_ids.size()) {
        return Status::Corruption("Missing or misaligned Lance BLOB descriptors for '{}'",
                                  column_name);
    }
    const auto kinds =
            std::dynamic_pointer_cast<arrow::UInt8Array>(descriptor_array->GetFieldByName("kind"));
    const auto sizes =
            std::dynamic_pointer_cast<arrow::UInt64Array>(descriptor_array->GetFieldByName("size"));
    const auto base_ids = std::dynamic_pointer_cast<arrow::UInt32Array>(
            descriptor_array->GetFieldByName("blob_id"));
    const auto uris = std::dynamic_pointer_cast<arrow::StringArray>(
            descriptor_array->GetFieldByName("blob_uri"));
    if (!kinds || !sizes || !base_ids || !uris) {
        return Status::Corruption("Invalid Lance Blob v2 descriptor schema for '{}'", column_name);
    }
    output_column.reserve(output_column.size() + row_ids.size());
    for (size_t row = 0; row < row_ids.size(); ++row) {
        // Native Blob v2 treats either the struct or its kind child being NULL as a NULL Blob.
        if (descriptor_array->IsNull(row) || kinds->IsNull(row)) {
            if (!is_column_nullable(output_column)) {
                return Status::Corruption("NULL in required Lance BLOB column '{}'", column_name);
            }
            output_column.insert_default();
            continue;
        }
        const auto blob_kind = kinds->Value(row);
        if (blob_kind > 3 || sizes->IsNull(row)) {
            return Status::Corruption("Invalid Lance BLOB descriptor for '{}'", column_name);
        }
        const bool is_external = blob_kind == 3;
        if (is_external) {
            if (base_ids->IsNull(row) || uris->IsNull(row)) {
                return Status::Corruption("Invalid external Lance BLOB descriptor");
            }
            // Registered bases were inspected by FE in the pinned snapshot. An absolute external
            // reference (base ID 0) can additionally point to a BE-local object.
            if (base_ids->Value(row) == 0 && lance_blob_storage_is_local(uris->GetView(row))) {
                return Status::NotSupported("Local external Lance BLOB objects are not supported");
            }
        }
        File file_descriptor(DataTypeFile::FIELD_COUNT);
        auto file_uri = fmt::format("lance-blob://{}", row_ids[row]);
        if (!uris->IsNull(row) && uris->value_length(row) > 0) {
            std::string encoded_blob_uri;
            url_encode(uris->GetView(row), &encoded_blob_uri);
            file_uri.append("?blob_uri=").append(encoded_blob_uri);
        }
        file_descriptor[DataTypeFile::URI_FIELD_INDEX] =
                Field::create_field<TYPE_STRING>(std::move(file_uri));
        const auto size = sizes->Value(row);
        // External size=0 is a native "resolve object length" marker, not necessarily empty.
        // The physical position is deliberately not exposed as FILE.offset.
        if (!is_external || size != 0) {
            if (size > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
                return Status::Corruption("Lance BLOB size exceeds BIGINT");
            }
            file_descriptor[DataTypeFile::SIZE_FIELD_INDEX] =
                    Field::create_field<TYPE_BIGINT>(static_cast<int64_t>(size));
        }
        file_descriptor.blob_source_id = source_id;
        file_descriptor.blob_row_id = row_ids[row];
        output_column.insert(Field::create_field<TYPE_FILE>(std::move(file_descriptor)));
    }
    return Status::OK();
}

} // namespace doris::format::lance
