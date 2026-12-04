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

#include "format/table/paimon/paimon_file_io.h"

#include <paimon_rust/paimon.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <mutex>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/config.h"
#include "gen_cpp/Descriptors_types.h"
#include "io/cache/block_file_cache.h"
#include "io/cache/block_file_cache_factory.h"
#include "io/cache/cache_context.h"
#include "io/cache/file_block.h"
#include "runtime/thread_context.h"
#include "runtime/workload_management/resource_context.h"

namespace doris::paimon {
namespace {

class FileCacheContext {
public:
    FileCacheContext(io::FileCacheFactory* factory, std::string cache_namespace,
                     std::shared_ptr<ResourceContext> resource_context, TUniqueId query_id)
            : _factory(factory),
              _namespace(std::move(cache_namespace)),
              _resource_context(std::move(resource_context)),
              _query_id(std::move(query_id)) {}

    static int64_t get(void* opaque, const uint8_t* path, size_t path_size, uint64_t offset,
                       size_t length, uint8_t* output) noexcept {
        try {
            auto& self = *static_cast<FileCacheContext*>(opaque);
            SCOPED_ATTACH_TASK(self._resource_context);
            if (length == 0) {
                return 0;
            }
            if (offset > std::numeric_limits<size_t>::max() - length ||
                length > static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
                return -1;
            }
            const auto key = self.key(path, path_size);
            io::ReadStatistics stats {};
            auto context = self.cache_context(&stats);
            auto blocks = self._factory->get_by_path(key)->get_or_set(key, offset, length, context);
            size_t copied = 0;
            for (const auto& block : blocks.file_blocks) {
                // A competing downloader is a miss. Rust performs the remote read without waiting.
                if (block->state() != io::FileBlock::State::DOWNLOADED) {
                    return -1;
                }
                const auto start = std::max<size_t>(offset, block->offset());
                const auto end = std::min<size_t>(offset + length, block->range().right + 1);
                const auto size = end - start;
                if (!block->read(Slice(output + copied, size), start - block->offset()).ok()) {
                    return -1;
                }
                copied += size;
            }
            return static_cast<int64_t>(copied);
        } catch (...) {
            // Cache failures are misses. No C++ exception may cross the Rust C ABI.
            return -1;
        }
    }

    static int32_t put(void* opaque, const uint8_t* path, size_t path_size, uint64_t offset,
                       const uint8_t* data, size_t length) noexcept {
        try {
            auto& self = *static_cast<FileCacheContext*>(opaque);
            SCOPED_ATTACH_TASK(self._resource_context);
            if (length == 0) {
                return 0;
            }
            if (offset > std::numeric_limits<size_t>::max() - length) {
                return -1;
            }
            const auto key = self.key(path, path_size);
            io::ReadStatistics stats {};
            auto context = self.cache_context(&stats);
            auto blocks = self._factory->get_by_path(key)->get_or_set(key, offset, length, context);
            for (const auto& block : blocks.file_blocks) {
                // Existing blocks can cover a wider range than this callback. Publish only a
                // complete block owned by this downloader; never a partial or competing write.
                if (block->offset() < offset || block->range().right >= offset + length) {
                    continue;
                }
                block->get_or_set_downloader();
                if (!block->is_downloader()) {
                    continue;
                }
                auto status = block->append(
                        Slice(data + (block->offset() - offset), block->range().size()));
                if (!status.ok()) {
                    return -1;
                }
                if (!block->finalize().ok()) {
                    return -1;
                }
            }
            return 0;
        } catch (...) {
            return -1;
        }
    }

    static int32_t invalidate_path(void* opaque, const uint8_t* path, size_t path_size) noexcept {
        try {
            auto& self = *static_cast<FileCacheContext*>(opaque);
            SCOPED_ATTACH_TASK(self._resource_context);
            const auto key = self.key(path, path_size);
            self._factory->get_by_path(key)->remove_if_cached(key);
            return 0;
        } catch (...) {
            return -1;
        }
    }

    static int32_t invalidate_prefix(void* opaque, const uint8_t* prefix,
                                     size_t prefix_size) noexcept {
        try {
            auto& self = *static_cast<FileCacheContext*>(opaque);
            SCOPED_ATTACH_TASK(self._resource_context);
            const std::string_view requested(reinterpret_cast<const char*>(prefix), prefix_size);
            std::lock_guard lock(self._mutex);
            for (auto it = self._paths.begin(); it != self._paths.end();) {
                if (std::string_view(*it).starts_with(requested)) {
                    const auto key = io::BlockFileCache::hash(self._namespace + *it);
                    self._factory->get_by_path(key)->remove_if_cached(key);
                    it = self._paths.erase(it);
                } else {
                    ++it;
                }
            }
            return 0;
        } catch (...) {
            return -1;
        }
    }

    static void destroy(void* opaque) noexcept {
        auto* self = static_cast<FileCacheContext*>(opaque);
        // Unlike IO callbacks, the final clone may be dropped synchronously by an already
        // attached Doris scanner. Preserve that task while accounting for context destruction.
        auto tracker = self->_resource_context->memory_context()->mem_tracker();
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        delete self;
    }

private:
    io::UInt128Wrapper key(const uint8_t* path, size_t size) {
        const std::string value(reinterpret_cast<const char*>(path), size);
        {
            std::lock_guard lock(_mutex);
            _paths.insert(value);
        }
        return io::BlockFileCache::hash(_namespace + value);
    }

    io::CacheContext cache_context(io::ReadStatistics* stats) const {
        io::CacheContext context;
        context.query_id = _query_id;
        context.cache_type = io::FileCacheType::INDEX;
        context.stats = stats;
        return context;
    }

    io::FileCacheFactory* _factory;
    const std::string _namespace;
    const std::shared_ptr<ResourceContext> _resource_context;
    const TUniqueId _query_id;
    std::mutex _mutex;
    std::unordered_set<std::string> _paths;
};

} // namespace

paimon_file_cache_callbacks_v1 make_file_cache_callbacks(
        io::FileCacheFactory* factory, std::string cache_namespace,
        std::shared_ptr<ResourceContext> resource_context, const TUniqueId& query_id) {
    return {new FileCacheContext(factory, std::move(cache_namespace), std::move(resource_context),
                                 query_id),
            FileCacheContext::get,
            FileCacheContext::put,
            FileCacheContext::invalidate_path,
            FileCacheContext::invalidate_prefix,
            FileCacheContext::destroy};
}

paimon_result_file_io_new create_file_io(const TPaimonTableDesc& descriptor,
                                         std::shared_ptr<ResourceContext> resource_context,
                                         const TUniqueId& query_id, bool use_cache) {
    std::vector<paimon_option> options;
    for (const auto& [key, value] : descriptor.storage_options) {
        options.push_back({key.c_str(), value.c_str()});
    }
    auto* factory = io::FileCacheFactory::instance();
    if (!use_cache || !config::enable_file_cache || factory == nullptr ||
        factory->get_cache_instance_size() == 0) {
        return paimon_file_io_create(descriptor.table_path.c_str(), options.data(), options.size());
    }
    std::string cache_namespace = "paimon-rust-metadata:";
    auto append_identity = [&](const std::string& value) {
        cache_namespace += std::to_string(value.size()) + ":" + value;
    };
    append_identity(descriptor.table_path);
    for (const auto& [key, value] : descriptor.storage_options) {
        // Different effective endpoints/credentials cannot reuse cached bytes under another
        // storage identity. Never expose this namespace in logs.
        append_identity(key);
        append_identity(value);
    }
    cache_namespace.push_back('\0');
    auto callbacks = make_file_cache_callbacks(factory, std::move(cache_namespace),
                                               std::move(resource_context), query_id);
    // Limit caching to SDK-classified immutable metadata/global-index files. In particular,
    // mutable LATEST/EARLIEST/version-hint files bypass it. Data-file caching is not enabled.
    auto result = paimon_file_io_create_with_cache_v1(descriptor.table_path.c_str(), options.data(),
                                                      options.size(), &callbacks,
                                                      config::file_cache_each_block_size, nullptr);
    if (result.error != nullptr) {
        callbacks.destroy(callbacks.context);
    }
    return result;
}

} // namespace doris::paimon
