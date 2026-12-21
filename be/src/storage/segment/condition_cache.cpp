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

#include <memory>
#include <type_traits>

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
    const bool own_reservation = memory.reserved_mem() == 0;
    if (!memory.try_reserve(bytes).ok()) {
        return nullptr;
    }
    Defer release([&] {
        if (own_reservation) {
            memory.shrink_reserved();
        }
    });
    SCOPED_SKIP_MEMORY_CHECK();
    ByteBufferPtr buffer;
    if (!ByteBuffer::allocate(bytes, &buffer).ok()) {
        return nullptr;
    }
    memset(buffer->ptr, 0, bytes);
    return buffer;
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
    if (key.encode().empty()) {
        return false;
    }
    auto* lru_handle = LRUCachePolicy::lookup(key.encode());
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
        if (key.format_version == ExternalCacheKey::ROW_MASK_VERSION) {
            constexpr auto stride = ConditionCacheContext::BYTES_PER_GRANULE;
            if (!masks.empty() && overhead + result->size() * stride <= shard_capacity()) {
                // The cache is shared. Do not charge the publishing scanner's
                // workload group a second time when reserving the merged mask.
                SCOPED_INIT_THREAD_CONTEXT();
                auto& memory = *thread_context()->thread_mem_tracker_mgr;
                memory.attach_limiter_tracker(mem_tracker(), {});
                Defer detach([&] { memory.detach_limiter_tracker(); });
                rows = merge_row_masks(masks, base_granule, result->size());
            }
            // A concurrent cache resize may have changed the shard budget.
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
