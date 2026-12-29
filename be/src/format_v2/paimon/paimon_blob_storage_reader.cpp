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

#include "format_v2/paimon/paimon_blob_storage_reader.h"

#include <limits>

#include "format_v2/paimon/paimon_blob_helper.h"
#include "io/file_factory.h"
#include "io/fs/tracing_file_reader.h"
#include "io/io_common.h"
#include "runtime/runtime_state.h"

namespace doris::format::paimon {

void PaimonBlobStorageReader::prepare_file_description(io::FileDescription* file,
                                                       const PaimonBlobReadContext& read_context) {
    const auto scheme_end = file->path.find("://");
    if (scheme_end == std::string::npos) {
        return;
    }
    const auto path_start = file->path.find('/', scheme_end + 3);
    if (read_context.system_properties.system_type == TFileType::FILE_HDFS) {
        // A PK/external descriptor may point at a different nameservice than its anchor file.
        file->fs_name = file->path.substr(0, path_start);
    } else if (read_context.system_properties.system_type == TFileType::FILE_S3) {
        const auto scheme = file->path.substr(0, scheme_end);
        if (scheme == "s3a" || scheme == "s3n" || scheme == "oss" || scheme == "cos" ||
            scheme == "cosn" || scheme == "obs" || scheme == "bos" || scheme == "gs" ||
            scheme == "s3") {
            std::string authority = file->path.substr(scheme_end + 3, path_start - scheme_end - 3);
            const auto endpoint_it = read_context.system_properties.properties.find("AWS_ENDPOINT");
            const auto oss_it =
                    read_context.system_properties.properties.find("doris.paimon.blob.oss_uri");
            if (endpoint_it != read_context.system_properties.properties.end() &&
                oss_it != read_context.system_properties.properties.end() &&
                oss_it->second == "true") {
                auto endpoint = endpoint_it->second;
                const auto prefix = endpoint.find("://");
                if (prefix != std::string::npos) {
                    endpoint.erase(0, prefix + 3);
                }
                endpoint = endpoint.substr(0, endpoint.find('/'));
                // Only an OSS binding may rewrite bucket.endpoint; S3 bucket names can
                // legitimately contain dots, even a suffix matching the endpoint.
                const auto suffix = "." + endpoint;
                if (!endpoint.empty() && authority.size() > suffix.size() &&
                    authority.ends_with(suffix)) {
                    authority.resize(authority.size() - suffix.size());
                }
            }
            file->path = "s3://" + authority +
                         (path_start == std::string::npos ? "" : file->path.substr(path_start));
        }
    }
}

Result<io::FileReaderSPtr> PaimonBlobStorageReader::open_file(
        const std::string& path, int64_t file_size, const PaimonBlobReadContext& read_context) {
    io::FileDescription file_description;
    file_description.path = path;
    file_description.file_size = file_size;
    file_description.is_immutable = true;
    file_description.fs_name = read_context.fs_name;
    file_description.file_cache_admission = read_context.file_cache_admission;
    prepare_file_description(&file_description, read_context);
    const auto options =
            read_context.runtime_state != nullptr
                    ? FileFactory::get_reader_options(read_context.runtime_state->query_options(),
                                                      file_description)
                    : FileFactory::get_reader_options(TQueryOptions(), file_description);
    auto open_result = FileFactory::create_file_reader(
            read_context.system_properties, file_description, options, read_context.profile);
    if (!open_result.has_value()) {
        return unexpected(std::move(open_result).error());
    }
    auto file_reader = std::move(open_result).value();
    if (read_context.io_ctx != nullptr && read_context.io_ctx->file_reader_stats != nullptr) {
        file_reader = std::make_shared<io::TracingFileReader>(
                std::move(file_reader), read_context.io_ctx->file_reader_stats);
    }
    if (file_size >= 0 && file_reader->size() != static_cast<uint64_t>(file_size)) {
        file_reader->collect_profile_before_close();
        return unexpected(Status::Corruption("BLOB file size differs from its manifest: {}", path));
    }
    return file_reader;
}

void PaimonBlobStorageReader::reset() {
    for (const auto& [uri, file_reader] : _file_readers_by_uri) {
        file_reader->collect_profile_before_close();
    }
    _file_readers_by_uri.clear();
}

Status PaimonBlobStorageReader::read_payload_with_location(
        const PaimonBlobLocation& blob_location, const PaimonBlobReadContext& read_context,
        PODArray<char>* payload_buffer) {
    if (read_context.io_ctx != nullptr && read_context.io_ctx->should_stop) {
        return Status::Cancelled("Paimon BLOB read cancelled");
    }
    auto cached_file_reader_it = _file_readers_by_uri.find(blob_location.uri);
    if (cached_file_reader_it == _file_readers_by_uri.end()) {
        if (_file_readers_by_uri.size() >= MAX_OPEN_FILES) {
            _file_readers_by_uri.begin()->second->collect_profile_before_close();
            _file_readers_by_uri.erase(_file_readers_by_uri.begin());
        }
        // A descriptor contains payload length, not the size of its containing file.
        auto open_result = open_file(std::string(blob_location.uri), -1, read_context);
        if (!open_result.has_value()) {
            return std::move(open_result).error();
        }
        cached_file_reader_it =
                _file_readers_by_uri
                        .emplace(std::string(blob_location.uri), std::move(open_result).value())
                        .first;
    }
    return read_payload(cached_file_reader_it->second, blob_location, payload_buffer,
                        read_context.io_ctx, read_context.blob_max_size);
}

Status PaimonBlobStorageReader::read_payload(const io::FileReaderSPtr& file_reader,
                                             const PaimonBlobLocation& blob_location,
                                             PODArray<char>* payload_buffer,
                                             const io::IOContext* io_ctx,
                                             int64_t max_payload_size) {
    if (io_ctx != nullptr && io_ctx->should_stop) {
        return Status::Cancelled("Paimon BLOB read cancelled");
    }
    if (blob_location.offset < 0 || blob_location.length < -1) {
        return Status::Corruption("Invalid Paimon BLOB descriptor range");
    }

    const auto offset = static_cast<uint64_t>(blob_location.offset);
    if (offset > file_reader->size()) {
        return Status::Corruption("Paimon BLOB descriptor offset exceeds file size: {}",
                                  blob_location.uri);
    }
    // SDK descriptors may omit length (-1), meaning the remainder of the file. Check the
    // resolved size before allocating, including for an empty range at EOF.
    const auto length = blob_location.length == -1 ? file_reader->size() - offset
                                                   : static_cast<uint64_t>(blob_location.length);
    if (length > file_reader->size() - offset) {
        return Status::Corruption("Paimon BLOB descriptor range exceeds managed pack size: {}",
                                  blob_location.uri);
    }
    if (length > static_cast<uint64_t>(max_payload_size) ||
        length > std::numeric_limits<int32_t>::max()) {
        return Status::InvalidArgument(
                "Paimon BLOB inline size {} bytes exceeds paimon_blob_max_size={} bytes or FILE "
                "capacity",
                length, max_payload_size);
    }
    payload_buffer->resize(static_cast<size_t>(length));
    if (payload_buffer->empty()) {
        return Status::OK();
    }
    size_t bytes_read = 0;
    RETURN_IF_ERROR(file_reader->read_at(static_cast<size_t>(blob_location.offset),
                                         Slice(payload_buffer->data(), payload_buffer->size()),
                                         &bytes_read, io_ctx));
    if (bytes_read != payload_buffer->size()) {
        return Status::Corruption("Short read of Paimon BLOB payload: {}", blob_location.uri);
    }
    return Status::OK();
}

} // namespace doris::format::paimon
