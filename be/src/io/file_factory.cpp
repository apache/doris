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

#include "io/file_factory.h"

#include <fmt/format.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gen_cpp/Types_types.h>

#include <algorithm>
#include <mutex>
#include <string_view>
#include <utility>
#include <variant>

#include "common/cast_set.h"
#include "common/config.h"
#include "common/status.h"
#include "io/fs/broker_file_system.h"
#include "io/fs/broker_file_writer.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_system.h"
#include "io/fs/hdfs/hdfs_mgr.h"
#include "io/fs/hdfs_file_reader.h"
#include "io/fs/hdfs_file_system.h"
#include "io/fs/hdfs_file_writer.h"
#include "io/fs/http_file_reader.h"
#include "io/fs/http_file_system.h"
#include "io/fs/local_file_system.h"
#include "io/fs/multi_table_pipe.h"
#include "io/fs/obj_storage_file_reader.h"
#include "io/fs/obj_storage_file_system.h"
#include "io/fs/obj_storage_file_writer.h"
#include "io/fs/stream_load_pipe.h"
#include "io/hdfs_builder.h"
#include "io/hdfs_util.h"
#include "io/object_storage/be_obj_storage_config_parser.h"
#include "io/object_storage/obj_storage_rate_limiter_manager.h"
#include "load/stream_load/new_load_stream_mgr.h"
#include "load/stream_load/stream_load_context.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "service/backend_options.h"
#include "util/s3_uri.h"
#include "util/uid_util.h"

namespace doris {

constexpr std::string_view RANDOM_CACHE_BASE_PATH = "random";

// The file cache keys an external file by its path and modification time, but a path names a file
// only within one storage: the same bucket and key on two object storage endpoints, or the same
// path on two HDFS clusters, are different files. Put the storage in front of the key.
static io::FileReaderOptions with_storage_in_cache_key(const io::FileReaderOptions& options,
                                                       std::string storage) {
    auto keyed = options;
    keyed.cache_key_function = [storage = std::move(storage)](const std::string& path,
                                                              int64_t mtime) {
        return fmt::format("{}:{}:{}", storage, path, mtime);
    };
    return keyed;
}

void FileFactory::resolve_file_location(std::string& path, TFileType::type& file_type,
                                        std::string& fs_name) {
    // A delete resource can use another backend or HDFS authority than its data file/output sink.
    // Explicit Broker routing still delegates the complete URI to the broker.
    const auto colon = path.find(':');
    if (file_type == TFileType::FILE_BROKER || colon == std::string::npos) {
        return;
    }
    const auto equals_ignore_case = [](std::string_view value, std::string_view expected) {
        return std::ranges::equal(value, expected, [](char left, char right) {
            return (left >= 'A' && left <= 'Z' ? left + ('a' - 'A') : left) == right;
        });
    };
    std::string_view scheme(path.data(), colon);
    if (equals_ignore_case(scheme, "file") && path.size() > colon + 1 && path[colon + 1] == '/') {
        file_type = TFileType::FILE_LOCAL;
        fs_name.clear();
        return;
    }
    if (equals_ignore_case(scheme, "viewfs") && path.compare(colon, 2, ":/") == 0 &&
        path.compare(colon, 3, "://") != 0) {
        // Hadoop Path emits a single slash for the default mount. libhdfs requires ://, and
        // convert_path must see the same namespace prefix when stripping the resource URI.
        path.insert(colon + 2, "//");
        scheme = std::string_view(path.data(), colon);
    }
    if (path.compare(colon, 3, "://") != 0) {
        return;
    }
    const auto authority_end = path.find('/', colon + 3);
    const auto authority = std::string_view(path).substr(colon + 3, authority_end - (colon + 3));
    const auto ends_with_ignore_case = [&](std::string_view value, std::string_view suffix) {
        return value.size() >= suffix.size() &&
               equals_ignore_case(value.substr(value.size() - suffix.size()), suffix);
    };
    const auto at = authority.find('@');
    constexpr std::string_view onelake_suffix = ".dfs.fabric.microsoft.com";
    const bool onelake =
            (equals_ignore_case(scheme, "abfs") || equals_ignore_case(scheme, "abfss")) &&
            at != std::string_view::npos && at > 0 &&
            authority.size() - at - 1 > onelake_suffix.size() &&
            ends_with_ignore_case(authority, onelake_suffix);
    const bool oss_hdfs = equals_ignore_case(scheme, "oss") &&
                          ends_with_ignore_case(authority, ".oss-dls.aliyuncs.com");
    // FE preserves these Hadoop-backed URI forms instead of normalizing them to s3://.
    if (equals_ignore_case(scheme, "hdfs") || equals_ignore_case(scheme, "viewfs") ||
        equals_ignore_case(scheme, "jfs") || onelake || oss_hdfs) {
        file_type = TFileType::FILE_HDFS;
        fs_name = path.substr(0, authority_end);
        // The default ViewFS mount has no authority; its third slash is part of the namespace.
        if (authority.empty() && equals_ignore_case(scheme, "viewfs")) {
            fs_name.push_back('/');
        }
    } else if (equals_ignore_case(scheme, "s3")) {
        file_type = TFileType::FILE_S3;
        fs_name.clear();
    }
}

io::FileReaderOptions FileFactory::get_reader_options(const TQueryOptions& option,
                                                      const io::FileDescription& fd) {
    io::FileReaderOptions opts {
            .cache_base_path {},
            .file_size = fd.file_size,
            .mtime = fd.mtime,
            .storage_resource_id {},
    };
    if (config::enable_file_cache && option.__isset.enable_file_cache && option.enable_file_cache &&
        fd.file_cache_admission) {
        opts.cache_type = io::FileCachePolicy::FILE_BLOCK_CACHE;
    }
    if (option.__isset.file_cache_base_path &&
        option.file_cache_base_path != RANDOM_CACHE_BASE_PATH) {
        opts.cache_base_path = option.file_cache_base_path;
    }
    return opts;
}

int32_t get_broker_index(const std::vector<TNetworkAddress>& brokers, const std::string& path) {
    if (brokers.empty()) {
        return -1;
    }

    // firstly find local broker
    const auto local_host = BackendOptions::get_localhost();
    for (int32_t i = 0; i < brokers.size(); ++i) {
        if (brokers[i].hostname == local_host) {
            return i;
        }
    }

    // secondly select broker by hash of file path
    auto key = HashUtil::hash(path.data(), cast_set<uint32_t>(path.size()), 0);

    return key % brokers.size();
}

Result<io::FileSystemSPtr> FileFactory::create_fs(const io::FSPropertiesRef& fs_properties,
                                                  const io::FileDescription& file_description) {
    switch (fs_properties.type) {
    case TFileType::FILE_LOCAL:
        return io::global_local_filesystem();
    case TFileType::FILE_BROKER: {
        auto index = get_broker_index(*fs_properties.broker_addresses, file_description.path);
        if (index < 0) {
            return ResultError(Status::InternalError("empty broker_addresses"));
        }
        LOG_INFO("select broker: {} for file {}", (*fs_properties.broker_addresses)[index].hostname,
                 file_description.path);
        return io::BrokerFileSystem::create((*fs_properties.broker_addresses)[index],
                                            *fs_properties.properties, io::FileSystem::TMP_FS_ID);
    }
    case TFileType::FILE_S3: {
        S3URI s3_uri(file_description.path);
        RETURN_IF_ERROR_RESULT(s3_uri.parse());
        auto resource_res =
                parse_be_obj_storage_config(*fs_properties.properties, s3_uri.get_bucket());
        // Invalid storage properties must propagate as an error in this Result-returning API.
        if (!resource_res.has_value()) {
            return unexpected(std::move(resource_res).error());
        }
        auto resource = std::move(resource_res).value();
        return io::ObjStorageFileSystem::create(std::move(resource), io::FileSystem::TMP_FS_ID);
    }
    case TFileType::FILE_HDFS: {
        std::string fs_name = _get_fs_name(file_description);
        return io::HdfsFileSystem::create(*fs_properties.properties, fs_name,
                                          io::FileSystem::TMP_FS_ID);
    }
    case TFileType::FILE_HTTP: {
        const auto& kv = *fs_properties.properties;
        auto it = kv.find("uri");
        if (it == kv.end() || it->second.empty()) {
            return ResultError(Status::InternalError("http fs must set uri property"));
        }
        return io::HttpFileSystem::create(it->second, io::FileSystem::TMP_FS_ID, kv);
    }
    default:
        return ResultError(Status::InternalError("unsupported fs type: {}",
                                                 std::to_string(fs_properties.type)));
    }
}

std::string FileFactory::_get_fs_name(const io::FileDescription& file_description) {
    // If the destination path contains a schema, use the schema directly.
    // If not, use origin file_description.fs_name
    // Because the default fsname in file_description.fs_name maybe different from
    // file's.
    // example:
    //    hdfs://host:port/path1/path2  --> hdfs://host:port
    //    hdfs://nameservice/path1/path2 --> hdfs://nameservice
    std::string fs_name = file_description.fs_name;
    std::string::size_type idx = file_description.path.find("://");
    if (idx != std::string::npos) {
        idx = file_description.path.find('/', idx + 3);
        if (idx != std::string::npos) {
            fs_name = file_description.path.substr(0, idx);
        }
    }
    return fs_name;
}

Result<io::FileWriterPtr> FileFactory::create_file_writer(
        TFileType::type type, ExecEnv* env, const std::vector<TNetworkAddress>& broker_addresses,
        const std::map<std::string, std::string>& properties, const std::string& path,
        const io::FileWriterOptions& options) {
    io::FileWriterPtr file_writer;
    switch (type) {
    case TFileType::FILE_LOCAL: {
        RETURN_IF_ERROR_RESULT(io::global_local_filesystem()->create_file(path, &file_writer));
        return file_writer;
    }
    case TFileType::FILE_BROKER: {
        auto index = get_broker_index(broker_addresses, path);
        if (index < 0) {
            return ResultError(Status::InternalError("empty broker_addresses"));
        }
        LOG_INFO("select broker: {} for file {}", broker_addresses[index].hostname, path);
        return io::BrokerFileWriter::create(env, broker_addresses[index], properties, path);
    }
    case TFileType::FILE_S3: {
        S3URI s3_uri(path);
        RETURN_IF_ERROR_RESULT(s3_uri.parse());
        auto resource_res = parse_be_obj_storage_config(properties, s3_uri.get_bucket());
        // Invalid storage properties must propagate as an error in this Result-returning API.
        if (!resource_res.has_value()) {
            return unexpected(std::move(resource_res).error());
        }
        auto resource = std::move(resource_res).value();
        auto client = std::make_shared<io::ObjStorageClientHolder>(
                std::move(resource.client),
                ObjStorageRateLimiterManager::policy_for(resource.is_internal_bucket),
                resource.bucket);
        RETURN_IF_ERROR_RESULT(client->init());
        return std::make_unique<io::ObjStorageFileWriter>(
                std::move(client), std::move(resource.bucket), s3_uri.get_key(), &options,
                resource.sse_enabled);
    }
    case TFileType::FILE_HDFS: {
        THdfsParams hdfs_params = parse_properties(properties);
        std::shared_ptr<io::HdfsHandler> handler;
        RETURN_IF_ERROR_RESULT(ExecEnv::GetInstance()->hdfs_mgr()->get_or_create_fs(
                hdfs_params, hdfs_params.fs_name, &handler));
        return io::HdfsFileWriter::create(path, handler, hdfs_params.fs_name, &options);
    }
    default:
        return ResultError(
                Status::InternalError("unsupported file writer type: {}", std::to_string(type)));
    }
}

Result<io::FileReaderSPtr> FileFactory::create_file_reader(
        const io::FileSystemProperties& system_properties,
        const io::FileDescription& file_description, const io::FileReaderOptions& reader_options,
        RuntimeProfile* profile) {
    auto reader_res = _create_file_reader_internal(system_properties, file_description,
                                                   reader_options, profile);
    if (!reader_res.has_value()) {
        return unexpected(std::move(reader_res).error());
    }
    return std::move(reader_res).value();
}

Result<io::FileReaderSPtr> FileFactory::_create_file_reader_internal(
        const io::FileSystemProperties& system_properties,
        const io::FileDescription& file_description, const io::FileReaderOptions& reader_options,
        RuntimeProfile* profile) {
    TFileType::type type = system_properties.system_type;
    switch (type) {
    case TFileType::FILE_LOCAL: {
        io::FileReaderSPtr file_reader;
        RETURN_IF_ERROR_RESULT(io::global_local_filesystem()->open_file(
                file_description.path, &file_reader, &reader_options));
        return file_reader;
    }
    case TFileType::FILE_S3: {
        S3URI s3_uri(file_description.path);
        RETURN_IF_ERROR_RESULT(s3_uri.parse());
        auto resource_res =
                parse_be_obj_storage_config(system_properties.properties, s3_uri.get_bucket());
        // Invalid storage properties must propagate as an error in this Result-returning API.
        if (!resource_res.has_value()) {
            return unexpected(std::move(resource_res).error());
        }
        auto resource = std::move(resource_res).value();
        const auto* aws = std::get_if<AwsObjStorageConfig>(&resource.client);
        auto storage = aws && aws->use_sdk_endpoint
                               ? fmt::format("aws:{}", aws->region)
                               : obj_storage_connection(resource.client).endpoint;
        auto options = with_storage_in_cache_key(reader_options, std::move(storage));
        auto client_holder = std::make_shared<io::ObjStorageClientHolder>(
                std::move(resource.client),
                ObjStorageRateLimiterManager::policy_for(resource.is_internal_bucket),
                resource.bucket);
        RETURN_IF_ERROR_RESULT(client_holder->init());
        return io::ObjStorageFileReader::create(std::move(client_holder),
                                                std::move(resource.bucket), s3_uri.get_key(),
                                                file_description.file_size, profile)
                .and_then([&options](auto&& reader) {
                    return io::create_cached_file_reader(std::move(reader), options);
                });
    }
    case TFileType::FILE_HDFS: {
        std::shared_ptr<io::HdfsHandler> handler;
        // FIXME(plat1ko): Explain the difference between `system_properties.hdfs_params.fs_name`
        // and `file_description.fs_name`, it's so confused.
        const auto* fs_name = &file_description.fs_name;
        if (fs_name->empty()) {
            fs_name = &system_properties.hdfs_params.fs_name;
        }
        RETURN_IF_ERROR_RESULT(ExecEnv::GetInstance()->hdfs_mgr()->get_or_create_fs(
                system_properties.hdfs_params, *fs_name, &handler));
        // The reader's path drops the name node, so the cache key takes it from here.
        auto options = with_storage_in_cache_key(reader_options, *fs_name);
        return io::HdfsFileReader::create(file_description.path, handler->hdfs_fs, *fs_name,
                                          options)
                .and_then([&options](auto&& reader) {
                    return io::create_cached_file_reader(std::move(reader), options);
                });
    }
    case TFileType::FILE_BROKER: {
        auto index = get_broker_index(system_properties.broker_addresses, file_description.path);
        if (index < 0) {
            return ResultError(Status::InternalError("empty broker_addresses"));
        }
        LOG_INFO("select broker: {} for file {}",
                 system_properties.broker_addresses[index].hostname, file_description.path);
        // TODO(plat1ko): Create `FileReader` without FS
        return io::BrokerFileSystem::create(system_properties.broker_addresses[index],
                                            system_properties.properties, io::FileSystem::TMP_FS_ID)
                .and_then([&](auto&& fs) -> Result<io::FileReaderSPtr> {
                    io::FileReaderSPtr file_reader;
                    RETURN_IF_ERROR_RESULT(
                            fs->open_file(file_description.path, &file_reader, &reader_options));
                    return file_reader;
                });
    }
    case TFileType::FILE_HTTP: {
        // HTTP responses never enter the file cache. The cache key names an external file by its
        // path and modification time, but an HTTP source has no modification time, so a URL whose
        // content changes would keep serving the blocks cached from the old content.
        return io::HttpFileReader::create(file_description.path, system_properties.properties,
                                          reader_options, profile);
    }
    default:
        return ResultError(
                Status::InternalError("unsupported file reader type: {}", std::to_string(type)));
    }
}

// file scan node/stream load pipe
Status FileFactory::create_pipe_reader(const TUniqueId& load_id, io::FileReaderSPtr* file_reader,
                                       RuntimeState* runtime_state, bool need_schema) {
    auto stream_load_ctx = ExecEnv::GetInstance()->new_load_stream_mgr()->get(load_id);
    if (!stream_load_ctx) {
        return Status::InternalError("unknown stream load id: {}", UniqueId(load_id).to_string());
    }
    if (need_schema) {
        RETURN_IF_ERROR(stream_load_ctx->allocate_schema_buffer());
        // Here, a portion of the data is processed to parse column information
        auto pipe = std::make_shared<io::StreamLoadPipe>(
                io::kMaxPipeBufferedBytes /* max_buffered_bytes */, 64 * 1024 /* min_chunk_size */,
                stream_load_ctx->schema_buffer()->pos /* total_length */);
        stream_load_ctx->schema_buffer()->flip();
        RETURN_IF_ERROR(pipe->append(stream_load_ctx->schema_buffer()));
        RETURN_IF_ERROR(pipe->finish());
        *file_reader = std::move(pipe);
    } else {
        *file_reader = stream_load_ctx->pipe;
    }

    return Status::OK();
}

} // namespace doris
