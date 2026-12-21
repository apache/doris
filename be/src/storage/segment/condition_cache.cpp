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

#include "storage/segment/condition_cache.h"

#include <algorithm>
#include <memory>
#include <type_traits>

#include "common/cast_set.h"
#include "cpp/sync_point.h"
#include "util/bitmap.h"
#include "util/defer_op.h"

namespace doris {

ByteBufferPtr ConditionCacheContext::allocate_rows(size_t granules) {
    if (!granules || granules > MAX_ROW_GRANULES) {
        return nullptr;
    }
    const auto bytes = granules * BYTES_PER_GRANULE;
    SCOPED_INIT_THREAD_CONTEXT();
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    // Keep the query and workload group, but isolate the optional allocation
    // from any scan reservation. Detach releases unused bytes on all exits.
    const bool nested = memory.reserved_mem() != 0;
    if (nested) {
        memory.attach_limiter_tracker(memory.limiter_mem_tracker_sptr());
    }
    Defer release([&] {
        if (nested) {
            memory.detach_limiter_tracker();
        } else {
            memory.shrink_reserved();
        }
    });
    if (!memory.try_reserve(bytes).ok()) {
        return nullptr;
    }
    SCOPED_SKIP_MEMORY_CHECK();
    TEST_SYNC_POINT_RETURN_WITH_VALUE("ConditionCache::allocate_rows", ByteBufferPtr {});
    ByteBufferPtr buffer;
    if (!ByteBuffer::allocate(bytes, &buffer).ok()) {
        return nullptr;
    }
    memset(buffer->ptr, 0, bytes);
    return buffer;
}

void ConditionCacheSplitContext::merge(ConditionCacheContext& child) {
    const auto size = child.num_granules;
    DORIS_CHECK(size <= child.filter_result->size());
    auto& bits = merged_filter_result;
    const bool first = bits.empty();
    if (first) {
        base_granule = child.base_granule;
    }
    const auto base = std::min(base_granule, child.base_granule);
    const auto end = std::max(base_granule + cast_set<int64_t>(bits.size()),
                              child.base_granule + cast_set<int64_t>(size));
    const auto span = cast_set<size_t>(end - base);
    if (span > child.max_granules) {
        valid = false; // Never publish a truncated source bitmap.
        return;
    }
    if (span != bits.size()) {
        std::vector<bool> combined(span, false);
        std::copy(bits.begin(), bits.end(), combined.begin() + (base_granule - base));
        base_granule = base;
        bits = std::move(combined);
    }
    const auto offset = cast_set<size_t>(child.base_granule - base);
    for (size_t i = 0; i < size; ++i) {
        bits[offset + i] = bits[offset + i] || (*child.filter_result)[i];
    }

    // Exact coverage is all-or-nothing. Once lost, keep only the coarse bits.
    if (!first && row_masks.empty()) {
        return;
    }
    constexpr size_t limit = ConditionCacheContext::MAX_ROW_GRANULES;
    auto& rows = child.matching_rows;
    if (!rows || span > limit ||
        mask_bytes + rows->capacity > limit * ConditionCacheContext::BYTES_PER_GRANULE) {
        row_masks.clear();
        return;
    }
    mask_bytes += rows->capacity;
    row_masks.emplace_back(child.base_granule, std::move(rows));
}

} // namespace doris

namespace doris::segment_v2 {
namespace {

// Merge only after every source child has finished, outside the split lock.
ByteBufferPtr merge_row_masks(const ConditionCacheSplitContext::RowMasks& masks, int64_t first,
                              size_t granules) {
    auto rows = ConditionCacheContext::allocate_rows(granules);
    if (!rows) {
        return nullptr;
    }
    for (const auto& [base, mask] : masks) {
        if (!mask || base < first || std::cmp_greater_equal(base - first, granules)) {
            return nullptr;
        }
        const size_t offset = (base - first) * ConditionCacheContext::BYTES_PER_GRANULE;
        if (mask->capacity > rows->capacity - offset) {
            return nullptr;
        }
        BitmapMergeOr(reinterpret_cast<uint8_t*>(rows->ptr) + offset,
                      reinterpret_cast<const uint8_t*>(mask->ptr), mask->capacity * 8);
    }
    return rows;
}

} // namespace

template <typename KeyType>
bool ConditionCache::lookup(const KeyType& key, ConditionCacheHandle* handle) {
    const auto encoded_key = key.encode();
    if (encoded_key.empty()) {
        return false;
    }
    auto* lru_handle = LRUCachePolicy::lookup(encoded_key);
    if (lru_handle == nullptr) {
        return false;
    }
    *handle = ConditionCacheHandle(this, lru_handle);
    return true;
}

template <typename KeyType>
void ConditionCache::insert(const KeyType& key, std::shared_ptr<std::vector<bool>> result,
                            int64_t base_granule,
                            const ConditionCacheSplitContext::RowMasks& masks) {
    auto encoded_key = key.encode();
    if (encoded_key.empty()) {
        return;
    }
    std::unique_ptr<ConditionCache::CacheValue> cache_value_ptr =
            std::make_unique<ConditionCache::CacheValue>();
    const size_t coarse = result->capacity();
    const size_t overhead = sizeof(LRUHandle) - 1 + encoded_key.size() + coarse;
    cache_value_ptr->filter_result = result;
    cache_value_ptr->base_granule = base_granule;
    auto& rows = cache_value_ptr->matching_rows;
    std::unique_lock lock(_lock, std::defer_lock);
    if constexpr (std::is_same_v<KeyType, ExternalCacheKey>) {
        if (key.format_version == ExternalCacheKey::ROW_MASK_VERSION && !masks.empty() &&
            overhead + result->size() * ConditionCacheContext::BYTES_PER_GRANULE <=
                    shard_capacity()) {
            // The shared copy belongs to the cache, outside the scanner's workload group.
            SCOPED_INIT_THREAD_CONTEXT();
            auto& memory = *thread_context()->thread_mem_tracker_mgr;
            memory.attach_limiter_tracker(mem_tracker(), {});
            Defer detach([&] { memory.detach_limiter_tracker(); });
            rows = merge_row_masks(masks, base_granule, result->size());
        }
        if (key.format_version == ExternalCacheKey::BASE_GRANULE_AWARE_VERSION ||
            key.format_version == ExternalCacheKey::ROW_MASK_VERSION) {
            // A concurrent resize can invalidate the planning budget.
            lock.lock();
            const auto capacity = shard_capacity();
            if (overhead > capacity) {
                return;
            }
            if (rows && overhead + rows->capacity > capacity) {
                rows.reset();
            }
        }
    }
    // ByteBuffer already charges its allocator. Only add it to LRU eviction weight.
    const size_t charge = coarse + (rows ? rows->capacity : 0);
    ConditionCacheHandle(this, LRUCachePolicy::insert(encoded_key, cache_value_ptr.release(),
                                                      charge, coarse, CachePriority::NORMAL));
}

// Explicit template instantiations
template bool ConditionCache::lookup<ConditionCache::CacheKey>(const CacheKey& key,
                                                               ConditionCacheHandle* handle);
template bool ConditionCache::lookup<ConditionCache::ExternalCacheKey>(
        const ExternalCacheKey& key, ConditionCacheHandle* handle);
template void ConditionCache::insert<ConditionCache::CacheKey>(
        const CacheKey& key, std::shared_ptr<std::vector<bool>> filter_result, int64_t base_granule,
        const ConditionCacheSplitContext::RowMasks&);
template void ConditionCache::insert<ConditionCache::ExternalCacheKey>(
        const ExternalCacheKey& key, std::shared_ptr<std::vector<bool>> filter_result,
        int64_t base_granule, const ConditionCacheSplitContext::RowMasks&);

} // namespace doris::segment_v2
