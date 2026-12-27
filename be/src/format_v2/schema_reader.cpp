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

#include "format_v2/schema_reader.h"

#include "format_v2/file_reader_factory.h"
#include "io/file_factory.h"
#include "runtime/runtime_state.h"

namespace doris::format {

namespace {

std::unique_ptr<io::FileDescription> make_schema_file_description(const TFileRangeDesc& range) {
    auto file = std::make_unique<io::FileDescription>();
    file->path = range.path;
    file->file_size = range.__isset.file_size ? range.file_size : -1;
    file->mtime = range.__isset.modification_time ? range.modification_time : 0;
    file->range_start_offset = range.start_offset;
    file->range_size = range.__isset.size ? range.size : -1;
    file->fs_name = range.fs_name;
    if (range.__isset.file_cache_admission) {
        file->file_cache_admission = range.file_cache_admission;
    }
    return file;
}

} // namespace

Status fetch_file_schema(const TFileScanRangeParams& params, const TFileRangeDesc& range,
                         const std::shared_ptr<io::IOContext>& io_ctx, RuntimeProfile* profile,
                         std::vector<ColumnDefinition>* schema) {
    RuntimeProfile fallback_profile("FetchFileSchema");
    // Native schema callers can omit a profile, but text line readers always register counters.
    // Keep a profile alive until the reader and any asynchronous prefetch work are destroyed.
    if (profile == nullptr) {
        profile = &fallback_profile;
    }
    auto properties = std::make_shared<io::FileSystemProperties>();
    // Schema RPCs carry the filesystem kind on the range, not necessarily in scan params.
    properties->system_type = range.__isset.file_type ? range.file_type : params.file_type;
    properties->properties = params.properties;
    properties->hdfs_params = params.hdfs_params;
    properties->broker_addresses = params.broker_addresses;
    auto file = make_schema_file_description(range);
    // Schema RPCs precede NativeTableReader scans. Resolve their own physical URI too, so a default
    // ViewFS path or a file:// resource cannot inherit an unrelated backend/namespace.
    FileFactory::resolve_file_location(file->path, properties->system_type, file->fs_name);
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    // Text and JSON need scan attributes but no planned columns: their schema is discovered
    // before FE can construct slots. Range filesystem metadata also applies to pipe detection.
    auto scan_params = params;
    scan_params.__set_file_type(properties->system_type);
    const std::vector<SlotDescriptor*> slots;
    const auto compression =
            range.__isset.compress_type ? range.compress_type : TFileCompressType::UNKNOWN;
    const auto load_id =
            range.__isset.load_id ? std::optional<TUniqueId>(range.load_id) : std::nullopt;
    FileFormat format;
    switch (params.format_type) {
    case TFileFormatType::FORMAT_JSON:
        format = FileFormat::JSON;
        break;
    case TFileFormatType::FORMAT_TEXT:
        format = FileFormat::TEXT;
        break;
    case TFileFormatType::FORMAT_CSV_PLAIN:
    case TFileFormatType::FORMAT_CSV_GZ:
    case TFileFormatType::FORMAT_CSV_BZ2:
    case TFileFormatType::FORMAT_CSV_LZ4FRAME:
    case TFileFormatType::FORMAT_CSV_LZ4BLOCK:
    case TFileFormatType::FORMAT_CSV_SNAPPYBLOCK:
    case TFileFormatType::FORMAT_CSV_LZOP:
    case TFileFormatType::FORMAT_CSV_DEFLATE:
        format = FileFormat::CSV;
        break;
    case TFileFormatType::FORMAT_PARQUET:
        format = FileFormat::PARQUET;
        break;
    case TFileFormatType::FORMAT_ORC:
        format = FileFormat::ORC;
        break;
    case TFileFormatType::FORMAT_AVRO:
        format = FileFormat::AVRO;
        break;
    default:
        return Status::NotSupported("Unsupported format {} for V2 schema inference",
                                    params.format_type);
    }
    std::unique_ptr<FileReader> reader;
    RETURN_IF_ERROR(FileReaderFactory::create(
            format, {.properties = properties, .file = *file}, {},
            {.io_ctx = io_ctx, .profile = profile},
            {.mapping_timestamp_tz = params.__isset.enable_mapping_timestamp_tz &&
                                     params.enable_mapping_timestamp_tz},
            {.params = &scan_params,
             .slots = &slots,
             .range = &range,
             .compression = compression,
             .load_id = load_id},
            &reader));
    // Inference can fail after opening a stream or starting prefetch; always close it and retain
    // the original inference error if cleanup fails as well.
    const auto status = reader->infer_schema(&state, schema);
    const auto closed = reader->close();
    return status.ok() ? closed : status;
}

} // namespace doris::format
