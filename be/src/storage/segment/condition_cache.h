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

#include <butil/macros.h>
#include <glog/logging.h>
#include <stddef.h>
#include <stdint.h>

#include <array>
#include <atomic>
#include <memory>
#include <mutex>
#include <roaring/roaring.hh>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "io/fs/file_system.h"
#include "io/fs/path.h"
#include "runtime/exec_env.h"
#include "runtime/memory/lru_cache_policy.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "storage/rowset_id.h"
#include "util/lru_cache.h"
#include "util/slice.h"
#include "util/time.h"

namespace doris {

// Optional source-local Parquet hint. A set bit means "must check", including
// every unknown or partial range. The coarse result remains authoritative.
struct FineFilter {
    static constexpr int BYTE_ROWS = 8; // Exact hint: one bit per file row.
    static constexpr int GROUPED_ROWS = 16;
    static constexpr size_t MAX_GRANULES = 8192;
    int rows_per_bit = 1; // Fall back to the former 16-row granularity when exact does not fit.
    int64_t first_byte;
    size_t bytes;
    std::unique_ptr<uint8_t[]> keep;
    std::shared_ptr<MemTrackerLimiter> tracker;

    static std::shared_ptr<FineFilter> create(int64_t base, size_t count,
                                              const std::shared_ptr<MemTrackerLimiter>& tracker);
    // Charge the workspace against the shared builder limit before allocating the bitmap.
    static std::shared_ptr<FineFilter> reserve(int64_t base, size_t count,
                                               const std::shared_ptr<MemTrackerLimiter>& tracker,
                                               int rows_per_bit);
    bool initialize();
    bool adds_pruning(const std::vector<bool>& coarse, int64_t base) const;
    void transfer_to(const std::shared_ptr<MemTrackerLimiter>& cache_tracker) {
        cache_tracker->consume(bytes);
        tracker->release(bytes);
        tracker = cache_tracker;
    }
    ~FineFilter() {
        if (tracker) {
            tracker->release(bytes);
        }
    }
};

// Context passed from scan/table-reader layers to physical readers for condition cache
// integration. On MISS, readers set filter_result[granule] to true when row-level predicates keep
// at least one row in that granule. On HIT, readers skip granules whose cached bit is false.
struct ConditionCacheContext {
    bool is_hit = false;
    std::shared_ptr<std::vector<bool>> filter_result; // per-granule: true = has surviving rows
    int64_t base_granule = 0;                         // global granule index of filter_result[0]
    size_t num_granules = 0; // authoritative bitmap length; excludes allocation-only guard bits
    static constexpr int GRANULE_SIZE = 2048;
    bool allow_fine = false;
    std::shared_ptr<FineFilter> fine;
};

// Coordinates condition-cache MISS results produced by row-group children of one BE-local source
// split. An empty parent key prevents publication when the source was not cacheable.
struct ConditionCacheSplitContext {
    explicit ConditionCacheSplitContext(size_t child_count, std::string key = {})
            : remaining_children(child_count), parent_key(std::move(key)) {}

    // Existing borrowers retain their buffer until they finish. Stop lending it
    // as soon as this source can no longer publish a complete miss.
    void invalidate() {
        std::shared_ptr<FineFilter> discarded;
        std::vector<std::shared_ptr<ConditionCacheContext>> discarded_fragments;
        std::lock_guard guard(lock);
        valid = false;
        discarded = std::move(fine);
        discarded_fragments = std::move(fragments);
    }

    std::mutex lock;
    size_t remaining_children = 0;
    bool valid = true;
    const std::string parent_key;
    // Keep complete child bitmaps; assemble the union once outside the lock.
    std::vector<std::shared_ptr<ConditionCacheContext>> fragments;
    std::shared_ptr<FineFilter> fine;
};

namespace segment_v2 {

class ConditionCacheHandle;

class ConditionCache : public LRUCachePolicy {
public:
    using LRUCachePolicy::insert;

    // The cache key or segment lru cache
    struct CacheKey {
        CacheKey(RowsetId rowset_id_, int64_t segment_id_, uint64_t digest_)
                : rowset_id(rowset_id_), segment_id(segment_id_), digest(digest_) {}
        RowsetId rowset_id;
        int64_t segment_id;
        uint64_t digest;

        // Encode to a flat binary which can be used as LRUCache's key
        [[nodiscard]] std::string encode() const {
            char buf[16];
            memcpy(buf, &segment_id, 8);
            memcpy(buf + 8, &digest, 8);

            return rowset_id.to_string() + std::string(buf, 16);
        }
    };

    class CacheValue : public LRUCacheValueBase {
    public:
        std::shared_ptr<std::vector<bool>> filter_result;
        // The bitmap coordinate system is part of the cached result. A later scan may prune a
        // different first row group, so it must not derive this origin from its current plan.
        int64_t base_granule = 0;
        std::shared_ptr<FineFilter> fine;
    };

    // Cache key for external tables (Hive ORC/Parquet)
    struct ExternalCacheKey {
        static constexpr uint8_t BASE_GRANULE_AWARE_VERSION = 1;

        ExternalCacheKey() = default;
        ExternalCacheKey(const std::string& path_, int64_t modification_time_, int64_t file_size_,
                         uint64_t digest_, int64_t start_offset_, int64_t size_,
                         uint8_t format_version_ = 0)
                : path(path_),
                  modification_time(modification_time_),
                  file_size(file_size_),
                  digest(digest_),
                  start_offset(start_offset_),
                  size(size_),
                  format_version(format_version_) {}
        std::string path;
        int64_t modification_time = 0;
        int64_t file_size = 0;
        uint64_t digest = 0;
        int64_t start_offset = 0;
        int64_t size = 0;
        uint8_t format_version = 0;
        // Publication policy only. Pending and ready readers share the encoded key.
        bool may_have_fine = true;

        [[nodiscard]] std::string encode() const {
            std::string key = path;
            char buf[41];
            memcpy(buf, &modification_time, 8);
            memcpy(buf + 8, &file_size, 8);
            memcpy(buf + 16, &digest, 8);
            memcpy(buf + 24, &start_offset, 8);
            memcpy(buf + 32, &size, 8);
            buf[40] = static_cast<char>(format_version);
            key.append(buf, 41);
            return key;
        }
    };

    // Create global instance of this class
    static ConditionCache* create_global_cache(size_t capacity, uint32_t num_shards = 16) {
        auto* res = new ConditionCache(capacity, num_shards);
        return res;
    }

    // Return global instance.
    // Client should call create_global_cache before.
    static ConditionCache* instance() { return ExecEnv::GetInstance()->get_condition_cache(); }

    ConditionCache() = delete;

    ConditionCache(size_t capacity, uint32_t num_shards)
            : LRUCachePolicy(CachePolicy::CacheType::CONDITION_CACHE, capacity, LRUCacheType::SIZE,
                             config::inverted_index_cache_stale_sweep_time_sec, num_shards,
                             /*element_count_capacity*/ 0, /*enable_prune*/ true,
                             /*is_lru_k*/ true),
              _shards(num_shards),
              _fine_builders(MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::CACHE,
                                                              "ConditionCacheFineBuilders",
                                                              get_capacity() / 4)) {}

    template <typename KeyType>
    bool lookup(const KeyType& key, ConditionCacheHandle* handle);

    template <typename KeyType>
    void insert(const KeyType& key, std::shared_ptr<std::vector<bool>> filter_result,
                int64_t base_granule = 0, std::shared_ptr<FineFilter> fine = nullptr);

    // Admission and publication use the same complete-entry budget.
    std::shared_ptr<FineFilter> try_build_fine(int64_t base, size_t count,
                                               const std::shared_ptr<MemTrackerLimiter>& query,
                                               size_t key_bytes);

    // Publishers may run in parallel. Only a resize needs exclusive access.
    int64_t adjust_capacity_weighted(double weight) override {
        std::lock_guard guard(_resize_guard);
        const auto pruned = LRUCachePolicy::adjust_capacity_weighted(weight);
        _fine_builders->set_limit(get_capacity() / 4);
        return pruned;
    }

    int64_t reset_initial_capacity(double weight) override {
        std::lock_guard guard(_resize_guard);
        const auto pruned = LRUCachePolicy::reset_initial_capacity(weight);
        _fine_builders->set_limit(get_capacity() / 4);
        return pruned;
    }

private:
    // Both resize paths publish capacity / 4 atomically after resizing the shards.
    // Planning can use the last completed limit without waiting for a resize.
    size_t fine_entry_limit() const { return _fine_builders->limit() / _shards; }

    std::array<std::mutex, 64> _publish_locks;
    std::shared_mutex _resize_guard;
    const uint32_t _shards;
    // In-flight hints share one bounded cache budget, independent of resident entries.
    const std::shared_ptr<MemTrackerLimiter> _fine_builders;
};

class ConditionCacheHandle {
public:
    ConditionCacheHandle() = default;

    ConditionCacheHandle(LRUCachePolicy* cache, Cache::Handle* handle)
            : _cache(cache), _handle(handle) {}

    ~ConditionCacheHandle() {
        if (_handle != nullptr) {
            _cache->release(_handle);
        }
    }

    ConditionCacheHandle(ConditionCacheHandle&& other) noexcept {
        // we can use std::exchange if we switch c++14 on
        std::swap(_cache, other._cache);
        std::swap(_handle, other._handle);
    }

    ConditionCacheHandle& operator=(ConditionCacheHandle&& other) noexcept {
        std::swap(_cache, other._cache);
        std::swap(_handle, other._handle);
        return *this;
    }

    LRUCachePolicy* cache() const { return _cache; }

    std::shared_ptr<std::vector<bool>> get_filter_result() const {
        if (!_cache) {
            return nullptr;
        }
        return ((ConditionCache::CacheValue*)_cache->value(_handle))->filter_result;
    }

    std::shared_ptr<FineFilter> get_fine() const {
        return static_cast<ConditionCache::CacheValue*>(_cache->value(_handle))->fine;
    }

    int64_t get_base_granule() const {
        DORIS_CHECK(_cache != nullptr);
        return ((ConditionCache::CacheValue*)_cache->value(_handle))->base_granule;
    }

private:
    LRUCachePolicy* _cache = nullptr;
    Cache::Handle* _handle = nullptr;

    // Don't allow copy and assign
    DISALLOW_COPY_AND_ASSIGN(ConditionCacheHandle);
};

} // namespace segment_v2
} // namespace doris
