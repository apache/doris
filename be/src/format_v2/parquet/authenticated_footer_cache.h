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

#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include "common/status.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "util/defer_op.h"

namespace doris::format::parquet {
class NativeParquetMetadata;

// One fixed scan-cache slot bounds both metadata and index overhead. A scan with many files
// must not leave one unbounded outer-cache entry per authenticated footer.
class AuthenticatedFooterCache : public std::enable_shared_from_this<AuthenticatedFooterCache>,
                                 public MemTrackerLimiter::Reclaimable {
public:
    static constexpr size_t MAX_BYTES = 64ULL << 20;
    static constexpr size_t MAX_ENTRIES = 8;
    struct Entry {
        std::string identity;
        std::shared_ptr<const NativeParquetMetadata> metadata;
        size_t bytes;
    };

    using Metadata = std::shared_ptr<const NativeParquetMetadata>;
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

    void register_tracker(const std::shared_ptr<MemTrackerLimiter>& tracker) {
        std::call_once(_register_once, [&] {
            if (auto self = weak_from_this().lock()) {
                _owner = tracker;
                tracker->register_cache(self);
            }
        });
    }

    template <typename Charge>
    bool try_charge(Charge&& charge) {
        if (charge()) {
            return true;
        }
        _evict_idle();
        return charge();
    }

    void release_idle() override;

    std::shared_ptr<const NativeParquetMetadata> put(
            const std::string& identity, std::shared_ptr<const NativeParquetMetadata> metadata,
            size_t bytes) {
        // An oversized footer remains owned by its active reader, never by this retained cache.
        if (bytes > MAX_BYTES) {
            return metadata;
        }
        // The last owner may free a large schema and its key owners. Destroy victims only
        // after unlocking so unrelated opens do not wait for that teardown.
        // Regular insertions may tear down victims concurrently. Only a failed
        // admission needs to wait for all of those releases.
        std::shared_lock reclaim(_reclamation);
        std::list<Entry> evicted;
        std::lock_guard<std::mutex> lock(_mutex);
        auto found = _entries.find(identity);
        if (found != _entries.end()) {
            _lru.splice(_lru.begin(), _lru, found->second);
            return found->second->metadata;
        }
        // Both bounds include empty/small files, whose index overhead alone can accumulate.
        while (_entries.size() >= MAX_ENTRIES || bytes > MAX_BYTES - _bytes) {
            _bytes -= _lru.back().bytes;
            _entries.erase(_lru.back().identity);
            evicted.splice(evicted.end(), _lru, std::prev(_lru.end()));
        }
        _lru.push_front({identity, metadata, bytes});
        try {
            _entries.emplace(identity, _lru.begin());
        } catch (...) {
            // Index allocation can fail after the list insertion; no orphan may evade the caps.
            _lru.pop_front();
            throw;
        }
        _bytes += bytes;
        return metadata;
    }

private:
    void _evict_idle() {
        // Another miss may already have detached the idle entries. Wait for their
        // destructors to return the bytes, then retry even if this caller found none.
        std::unique_lock reclaim(_reclamation);
        {
            std::list<Entry> idle;
            std::lock_guard lock(_mutex);
            for (auto it = _lru.begin(); it != _lru.end();) {
                if (it->metadata.use_count() == 1) {
                    _bytes -= it->bytes;
                    _entries.erase(it->identity);
                    idle.splice(idle.end(), _lru, it++);
                } else {
                    ++it;
                }
            }
        }
    }

    struct Pending {
        std::mutex mutex;
        Metadata metadata;
    };

    Metadata lookup(const std::string& identity) {
        auto found = _entries.find(identity);
        if (found == _entries.end()) {
            return nullptr;
        }
        _lru.splice(_lru.begin(), _lru, found->second);
        return found->second->metadata;
    }

    std::once_flag _register_once;
    std::weak_ptr<MemTrackerLimiter> _owner;
    std::shared_mutex _reclamation;
    std::mutex _mutex;
    std::unordered_map<std::string, std::shared_ptr<Pending>> _loads;
    std::list<Entry> _lru;
    std::unordered_map<std::string, std::list<Entry>::iterator> _entries;
    size_t _bytes = 0;
};

} // namespace doris::format::parquet
