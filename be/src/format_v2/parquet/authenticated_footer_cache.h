// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <array>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include "common/status.h"
#include "util/defer_op.h"
#include "util/lru_cache.h"

namespace doris::format::parquet {
class NativeParquetMetadata;

// One fixed scan-cache slot bounds both metadata and index overhead. A scan with many files
// must not leave one unbounded outer-cache entry per authenticated footer.
class AuthenticatedFooterCache {
public:
    static constexpr size_t MAX_BYTES = 64ULL << 20;
    static constexpr size_t MAX_ENTRIES = 8;
    using Metadata = std::shared_ptr<const NativeParquetMetadata>;

    AuthenticatedFooterCache() {
        _cache.set_capacity(MAX_BYTES);
        _cache.set_element_count_capacity(MAX_ENTRIES);
    }

#ifdef BE_TEST
    std::function<void()> on_pending_claim;
#endif

    Metadata get(const std::string& identity) {
        std::lock_guard lock(_mutex);
        return lookup(identity);
    }

    template <typename Loader>
    Status get_or_load(const std::string& identity, Metadata* result, Loader&& load) {
        std::shared_ptr<Pending> pending;
        {
            std::lock_guard lock(_mutex);
            *result = lookup(identity);
            if (*result) {
                return Status::OK();
            }
            auto it = _loads.find(identity);
            if (it == _loads.end()) {
                it = _loads.emplace(identity, std::make_shared<Pending>()).first;
            }
            pending = it->second;
        }
        Defer retire {[&] {
            std::lock_guard lock(_mutex);
            // Only the map and this caller remain. Keep a failed load retryable by a waiting reader.
            if (pending.use_count() == 2) {
                _loads.erase(identity);
            } else {
                pending.reset();
            }
        }};
        // Serialize authentication and charging only for identical files. Even an oversized
        // result can be handed directly to waiters without retaining it in the LRU.
#ifdef BE_TEST
        if (on_pending_claim) {
            on_pending_claim();
        }
#endif
        std::lock_guard load_lock(pending->mutex);
        if (!pending->metadata) {
            RETURN_IF_ERROR(load(&pending->metadata));
        }
        *result = pending->metadata;
        return Status::OK();
    }

    Metadata put(const std::string& identity, Metadata metadata, size_t bytes) {
        // Oversized footers can serve current waiters without evicting any retained entries.
        if (bytes > MAX_BYTES) {
            return metadata;
        }
        std::array<Metadata, MAX_ENTRIES> keep_alive;
        std::lock_guard lock(_mutex);
        if (auto existing = lookup(identity)) {
            return existing;
        }
        // insert() destroys victims before returning. Keep the (at most eight) owners alive
        // until after unlocking so tearing down a large schema cannot block unrelated opens.
        size_t count = 0;
        _cache.for_each_entry([&](const LRUHandle* entry) {
            keep_alive[count++] = static_cast<Value*>(entry->value)->metadata;
        });
        auto value = std::make_unique<Value>(metadata);
        auto* handle = _cache.insert(identity, hash(identity), value.get(), bytes);
        value.release();
        _cache.release(handle);
        return metadata;
    }

private:
    struct Value final : LRUCacheValueBase {
        explicit Value(Metadata owner) : metadata(std::move(owner)) {}
        Metadata metadata;
    };

    struct Pending {
        std::mutex mutex;
        Metadata metadata;
    };

    static uint32_t hash(const CacheKey& key) { return key.hash(key.data(), key.size(), 0); }

    Metadata lookup(const CacheKey& key) {
        auto* handle = _cache.lookup(key, hash(key));
        if (!handle) {
            return nullptr;
        }
        // Pinned handles cannot be evicted. Copy only the reader's shared owner and release
        // the handle before another insert can test either capacity limit.
        Defer release {[&] { _cache.release(handle); }};
        return static_cast<Value*>(reinterpret_cast<LRUHandle*>(handle)->value)->metadata;
    }

    std::mutex _mutex;
    std::unordered_map<std::string, std::shared_ptr<Pending>> _loads;
    // NUMBER uses the supplied weight verbatim. The footer estimate already includes index overhead.
    LRUCache _cache {LRUCacheType::NUMBER};
};

} // namespace doris::format::parquet
