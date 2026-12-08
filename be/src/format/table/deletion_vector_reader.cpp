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

#include "format/table/deletion_vector_reader.h"

#include <algorithm>
#include <limits>
#include <utility>

#include "format/encryption/aes_gcm_file_reader.h"
#include "format/format_common.h"
#include "gen_cpp/PlanNodes_types.h"
#include "io/file_factory.h"
#include "rapidjson/document.h"
#include "rapidjson/stringbuffer.h"
#include "runtime/runtime_state.h"
#include "util/block_compression.h"

namespace doris {
namespace {

constexpr int64_t ICEBERG_DELETION_VECTOR_MIN_BYTES =
        static_cast<int64_t>(ICEBERG_DELETION_VECTOR_BLOB_OVERHEAD_BYTES);
constexpr int64_t PAIMON_DELETION_VECTOR_MIN_BYTES = 8;
enum class DeletionVectorSizeLimitStatus {
    DATA_QUALITY,
    NOT_SUPPORTED,
};

Status validate_deletion_vector_read_range(const char* description, int64_t offset, int64_t size,
                                           int64_t min_size, int64_t max_size,
                                           DeletionVectorSizeLimitStatus size_limit_status) {
    if (offset < 0) {
        return Status::DataQualityError("{} offset must be non-negative: {}", description, offset);
    }
    if (size < min_size) {
        return Status::DataQualityError("{} size too small: {}, minimum: {}", description, size,
                                        min_size);
    }
    if (size > max_size) {
        if (size_limit_status == DeletionVectorSizeLimitStatus::NOT_SUPPORTED) {
            return Status::NotSupported("{} size exceeds Doris supported limit: {}, limit: {}",
                                        description, size, max_size);
        }
        return Status::DataQualityError("{} size exceeds limit: {}, limit: {}", description, size,
                                        max_size);
    }
    if (offset > std::numeric_limits<int64_t>::max() - size) {
        return Status::DataQualityError("{} offset plus size overflows: offset {}, size {}",
                                        description, offset, size);
    }
    return Status::OK();
}

// A deletion vector belongs to the snapshot that planned its data file, so a missing one is never a
// stale file listing. The file scanners skip a data file whose reader reports NOT_FOUND when
// ignore_not_found_file_in_external_table is on. Example: a Paimon split reads data file F with
// deletion vector D1, and D1 is gone (expired with an older snapshot, or written under a partition
// name that is never found) while F is still live. NOT_FOUND would skip F and drop its surviving rows
// together with the deleted ones, so the query must fail instead.
Status missing_file_as_error(Status status, const std::string& path) {
    if (status.is<ErrorCode::NOT_FOUND>()) {
        return Status::InternalError("Deletion vector file is missing: path {}, {}", path,
                                     status.msg());
    }
    return status;
}

} // namespace

Status validate_iceberg_deletion_vector_read_range(int64_t offset, int64_t size,
                                                   size_t& bytes_read) {
    RETURN_IF_ERROR(validate_deletion_vector_read_range(
            "Iceberg deletion vector", offset, size, ICEBERG_DELETION_VECTOR_MIN_BYTES,
            MAX_ICEBERG_DELETION_VECTOR_BYTES, DeletionVectorSizeLimitStatus::NOT_SUPPORTED));
    bytes_read = static_cast<size_t>(size);
    return Status::OK();
}

Status validate_paimon_deletion_vector_read_range(int64_t offset, int64_t size) {
    return validate_deletion_vector_read_range(
            "Paimon deletion vector", offset, size, PAIMON_DELETION_VECTOR_MIN_BYTES,
            MAX_PAIMON_DELETION_VECTOR_BYTES, DeletionVectorSizeLimitStatus::DATA_QUALITY);
}

DeletionVectorReader::~DeletionVectorReader() {
    // The file reader may retain the child IOContext. Destroy it before merging and before the
    // child statistics storage goes away.
    _file_reader.reset();
    _merge_io_statistics();
}

void DeletionVectorReader::_init_io_context() {
    if (_parent_io_ctx == nullptr) {
        return;
    }
    _reader_io_ctx = *_parent_io_ctx;
    _reader_io_ctx.file_cache_stats = &_file_cache_stats;
    _reader_io_ctx.file_reader_stats = &_file_reader_stats;
    _io_ctx = &_reader_io_ctx;
}

void DeletionVectorReader::_merge_io_statistics() {
    if (_statistics_merged || _parent_io_ctx == nullptr) {
        return;
    }
    if (_parent_io_ctx->file_cache_stats != nullptr) {
        _parent_io_ctx->file_cache_stats->merge_from(_file_cache_stats);
    }
    if (_parent_io_ctx->file_reader_stats != nullptr) {
        _parent_io_ctx->file_reader_stats->read_calls += _file_reader_stats.read_calls;
        _parent_io_ctx->file_reader_stats->read_bytes += _file_reader_stats.read_bytes;
        _parent_io_ctx->file_reader_stats->read_time_ns += _file_reader_stats.read_time_ns;
        _parent_io_ctx->file_reader_stats->read_rows += _file_reader_stats.read_rows;
    }
    _statistics_merged = true;
}

Status DeletionVectorReader::open() {
    if (_is_opened) [[unlikely]] {
        return Status::OK();
    }

    if (_desc.start_offset < 0 || _desc.size < 0) {
        return Status::DataQualityError(
                "Deletion vector range must be non-negative: path {}, offset {}, size {}",
                _desc.path, _desc.start_offset, _desc.size);
    }

    _init_system_properties();
    _init_file_description();
    // A DV blob is an independent input, including when rewriting deletes to another backend.
    FileFactory::resolve_file_location(_file_description.path, _system_properties.system_type,
                                       _file_description.fs_name);
    RETURN_IF_ERROR(missing_file_as_error(_create_file_reader(), _desc.path));

    if (_desc.encryption_info != nullptr) {
        RETURN_IF_ERROR(_open_encryption());
    }
    RETURN_IF_ERROR(validate_file_range(_desc.start_offset, _desc.size));
    _is_opened = true;
    return Status::OK();
}

Status DeletionVectorReader::validate_file_range(size_t offset, size_t size) const {
    const size_t length = file_size();
    if (offset > length || size > length - offset) {
        return Status::DataQualityError(
                "Deletion vector range exceeds file size: path {}, offset {}, size {}, file size "
                "{}",
                _desc.path, offset, size, length);
    }
    return Status::OK();
}

size_t DeletionVectorReader::file_size() const {
    return _file_reader->size();
}

Status DeletionVectorReader::read_at(size_t offset, Slice result) {
    RETURN_IF_ERROR(validate_file_range(offset, result.size));
    return _read_fully(offset, result);
}

Status DeletionVectorReader::_open_encryption() {
    // Avro and Puffin use the same AGS1 framing; keep authentication and bounded caching shared.
    return AesGcmFileReader::create(_file_reader,
                                    {.properties = _system_properties,
                                     .file = _file_description,
                                     .encryption = *_desc.encryption_info,
                                     .state = _state,
                                     .profile = _profile,
                                     .cache = _cache,
                                     .blocks_read_counter = "EncryptedDeletionVectorBlocksRead"},
                                    _io_ctx, &_file_reader);
}

Status DeletionVectorReader::_read_fully(size_t offset, Slice result) {
    if (UNLIKELY(_parent_io_ctx && _parent_io_ctx->scan_stopped())) {
        return Status::EndOfFile("stop read.");
    }
    if (_io_ctx != nullptr) {
        _io_ctx->should_stop = _parent_io_ctx->scan_stopped();
    }
    size_t bytes_read = 0;
    RETURN_IF_ERROR(missing_file_as_error(
            _file_reader->read_at(offset, result, &bytes_read, _io_ctx), _desc.path));
    if (bytes_read != result.size) [[unlikely]] {
        return Status::IOError("Failed to read fully at offset {}, expected {}, got {}", offset,
                               result.size, bytes_read);
    }
    return Status::OK();
}

Status DeletionVectorReader::_create_file_reader() {
    if (UNLIKELY(_parent_io_ctx && _parent_io_ctx->scan_stopped())) {
        return Status::EndOfFile("stop read.");
    }

    _file_description.mtime = _desc.modification_time;
    // Keep DV blobs on the normal remote-file path. When file cache is enabled this creates a
    // CachedRemoteFileReader, so a Puffin/delete-file range is persisted in the disk File Cache;
    // the query-local decoded cache above it only owns the Roaring bitmap.
    io::FileReaderOptions reader_options =
            FileFactory::get_reader_options(_state->query_options(), _file_description);
    _file_reader = DORIS_TRY(io::DelegateReader::create_file_reader(
            _profile, _system_properties, _file_description, reader_options,
            io::DelegateReader::AccessMode::RANDOM, _io_ctx));
    return Status::OK();
}

void DeletionVectorReader::_init_file_description() {
    _file_description.path = _desc.path;
    _file_description.file_size = _desc.file_size;
    _file_description.fs_name = _desc.fs_name;
}

void DeletionVectorReader::_init_system_properties() {
    _system_properties.system_type = _params.file_type;
    _system_properties.properties = _params.properties;
    _system_properties.hdfs_params = _params.hdfs_params;
    if (_params.__isset.broker_addresses) {
        _system_properties.broker_addresses.assign(_params.broker_addresses.begin(),
                                                   _params.broker_addresses.end());
    }
}

} // namespace doris
