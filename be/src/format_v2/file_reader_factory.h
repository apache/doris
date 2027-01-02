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

#pragma once
#include <memory>
#include <optional>
#include <string>

#include "format_v2/file_format.h"
#include "format_v2/file_reader.h"
namespace doris {
class MemTrackerLimiter;
class SlotDescriptor;
class ShardedKVCache;
} // namespace doris
namespace doris::format {
namespace parquet {
class ParquetProfileCache;
}
// FROM_TABLE also decodes unannotated binary leaves when the table declares a UUID.
// Text UUIDs still use the normal string cast.
enum class UuidRepresentation { NATIVE, BINARY, FROM_TABLE };
enum class SpatialRepresentation { BINARY, NATIVE };
struct FileReadSemantics {
    SchemaInterpretation schema = SchemaInterpretation::STANDARD;
    UuidRepresentation uuid = UuidRepresentation::NATIVE;
    SpatialRepresentation spatial = SpatialRepresentation::BINARY;
    // A table can supply the instant/wall-clock distinction for a matched column.
    static Status bind_table_timestamps(ColumnDefinition& column);
    // Split history supplies type hints for a complete file, including unprojected fields.
    Status bind_history_timestamps(FileFormat format, std::vector<ColumnDefinition>& columns) const;

    static FileReadSemantics paimon() { return {.schema = SchemaInterpretation::PAIMON}; }
    static FileReadSemantics hive() { return {.schema = SchemaInterpretation::HIVE}; }
    static FileReadSemantics hudi() { return {.uuid = UuidRepresentation::FROM_TABLE}; }
    static FileReadSemantics iceberg() {
        return {.schema = SchemaInterpretation::ICEBERG,
                .uuid = UuidRepresentation::BINARY,
                .spatial = SpatialRepresentation::NATIVE};
    }
};
// Resource metadata is owned by each data/delete file. It cannot inherit the preceding file's key.
struct FileReadResource {
    std::shared_ptr<io::FileSystemProperties> properties = nullptr;
    io::FileDescription file;
    std::optional<TFileEncryptionInfo> encryption = std::nullopt;
    std::shared_ptr<const FileContext> context = nullptr;
    int64_t split_begin = -1;
    int64_t split_end = -1;
};
struct FileReaderServices {
    std::shared_ptr<io::IOContext> io_ctx = nullptr;
    RuntimeProfile* profile = nullptr;
    parquet::ParquetProfileCache* parquet_profile_cache = nullptr;
    ShardedKVCache* encrypted_file_cache = nullptr;
    std::shared_ptr<MemTrackerLimiter> footer_tracker = nullptr;
};
struct FileDecodeOptions {
    bool mapping_timestamp_tz = false;
    std::optional<std::string> int96_timezone = std::nullopt;
    std::optional<GlobalRowIdContext> global_rowid_context = std::nullopt;
};
struct TextFileReadOptions {
    TFileScanRangeParams* params = nullptr;
    const std::vector<SlotDescriptor*>* slots = nullptr;
    const TFileRangeDesc* range = nullptr;
    TFileCompressType::type compression = TFileCompressType::UNKNOWN;
    std::optional<TUniqueId> load_id = std::nullopt;
};
// Distinct from io::FileFactory: this dispatches decoding, not filesystem transport.
class FileReaderFactory {
public:
    static constexpr bool supports_physical_splits(FileFormat format) {
        return format == FileFormat::PARQUET || format == FileFormat::ORC;
    }

    static Status create(FileFormat format, FileReadResource resource,
                         const FileReadSemantics& semantics, const FileReaderServices& services,
                         const FileDecodeOptions& decode, const TextFileReadOptions& text,
                         std::unique_ptr<FileReader>* reader);
};
} // namespace doris::format
