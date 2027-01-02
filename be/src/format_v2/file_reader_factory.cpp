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

#include "format_v2/file_reader_factory.h"

#include <utility>

#include "format_v2/avro/avro_reader.h"
#include "format_v2/delimited_text/csv_reader.h"
#include "format_v2/delimited_text/text_reader.h"
#include "format_v2/json/json_reader.h"
#include "format_v2/orc/orc_reader.h"
#include "format_v2/parquet/parquet_reader.h"
namespace doris::format {
Status FileReaderFactory::create(FileFormat format, FileReadResource resource,
                                 const FileReadSemantics& semantics,
                                 const FileReaderServices& services,
                                 const FileDecodeOptions& decode, const TextFileReadOptions& text,
                                 std::unique_ptr<FileReader>* reader) {
    DORIS_CHECK(reader != nullptr);
    if (resource.encryption.has_value() && format != FileFormat::PARQUET &&
        format != FileFormat::AVRO) {
        // Reject before I/O: encrypted unsupported-format bytes must never be parsed as plaintext.
        return Status::NotSupported("File encryption [UNSUPPORTED_FILE_FORMAT]");
    }
    // Transfer each per-open key map to the physical reader without another deep copy.
    auto properties = std::move(resource.properties);
    auto file = std::make_unique<io::FileDescription>(std::move(resource.file));
    switch (format) {
    case FileFormat::PARQUET:
        *reader = std::make_unique<parquet::ParquetReader>(
                properties, file, services.io_ctx, services.profile, decode.global_rowid_context,
                decode.mapping_timestamp_tz, decode.int96_timezone,
                semantics.uuid == UuidRepresentation::BINARY, services.parquet_profile_cache,
                std::move(resource.encryption), resource.context, resource.split_begin,
                resource.split_end,
                // Initial data and delete slices have no parent context. Reuse is scoped to the scan.
                semantics.spatial == SpatialRepresentation::BINARY, services.encrypted_file_cache,
                services.footer_tracker);
        return Status::OK();
    case FileFormat::ORC:
        *reader = std::make_unique<orc::OrcReader>(properties, file, services.io_ctx,
                                                   services.profile, decode.global_rowid_context,
                                                   decode.mapping_timestamp_tz, resource.context,
                                                   resource.split_begin, resource.split_end);
        return Status::OK();
    case FileFormat::AVRO:
        *reader = std::make_unique<avro::AvroReader>(
                properties, file, services.io_ctx, services.profile, decode.mapping_timestamp_tz,
                true, decode.global_rowid_context, semantics.schema, std::move(resource.encryption),
                services.encrypted_file_cache);
        return Status::OK();
    case FileFormat::CSV:
    case FileFormat::TEXT:
    case FileFormat::JSON:
        if (text.slots == nullptr || text.params == nullptr) {
            return Status::InvalidArgument(
                    "Text decoding requires physical file slots and parameters");
        }
        if (format == FileFormat::CSV) {
            *reader = std::make_unique<csv::CsvReader>(properties, file, services.io_ctx,
                                                       services.profile, text.params, *text.slots,
                                                       text.compression, text.load_id);
        } else if (format == FileFormat::TEXT) {
            *reader = std::make_unique<text::TextReader>(properties, file, services.io_ctx,
                                                         services.profile, text.params, *text.slots,
                                                         text.compression, text.load_id);
        } else {
            DORIS_CHECK(text.range != nullptr);
            *reader = std::make_unique<json::JsonReader>(
                    properties, file, services.io_ctx, services.profile, text.params, *text.range,
                    *text.slots, text.compression, text.load_id);
        }
        return Status::OK();
    default:
        return Status::NotSupported("Unsupported physical file format {}",
                                    static_cast<int>(format));
    }
}
} // namespace doris::format
