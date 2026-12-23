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

#include <array>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <type_traits>

#include "util/defer_op.h"

namespace doris {
std::shared_ptr<FineFilter> FineFilter::create(int64_t base, size_t count,
                                               const std::shared_ptr<MemTrackerLimiter>& tracker) {
    constexpr size_t width = ConditionCacheContext::GRANULE_SIZE / BYTE_ROWS;
    if (!tracker || count == 0 || count > MAX_BYTES / width || base < 0 ||
        base > std::numeric_limits<int64_t>::max() / ConditionCacheContext::GRANULE_SIZE) {
        return {};
    }
    auto f = std::make_shared<FineFilter>();
    f->first_byte = base * static_cast<int64_t>(width);
    f->bytes = count * width;
    if (!tracker->try_consume(f->bytes)) return {};
    f->tracker = tracker;
    f->keep.reset(new (std::nothrow) uint8_t[f->bytes]);
    if (!f->keep) return {};
    memset(f->keep.get(), 0xff, f->bytes);
    return f;
}

bool FineFilter::adds_pruning(const std::vector<bool>& coarse, int64_t base) const {
    // The two bitmaps can start at different file granules after pruning.
    constexpr int64_t width = ConditionCacheContext::GRANULE_SIZE / BYTE_ROWS;
    static constexpr auto full = [] {
        std::array<uint8_t, width> bytes {};
        bytes.fill(0xff);
        return bytes;
    }();
    int64_t index = first_byte / width - base;
    for (size_t pos = 0; pos < bytes; pos += width, ++index) {
        if (index >= 0 && std::cmp_less(index, coarse.size()) && coarse[index] &&
            std::memcmp(keep.get() + pos, full.data(), width) != 0) {
            return true;
        }
    }
    return false;
}
} // namespace doris

namespace doris::segment_v2 {

std::shared_ptr<FineFilter> ConditionCache::try_build_fine(
        int64_t base, size_t count, const std::shared_ptr<MemTrackerLimiter>& query) {
    if (!query || !can_build_fine(count)) return {};
    const auto bytes = static_cast<int64_t>(count) *
                       (ConditionCacheContext::GRANULE_SIZE / FineFilter::BYTE_ROWS);
    const auto limit = query->limit();
    if (limit >= 0 && query->consumption() > limit - bytes) return {};
    // Do not spend a scan's page-decode budget on a speculative hint. Charge the cache
    // builder pool until publication or cancellation, without holding the resize lock.
    return FineFilter::create(base, count, _fine_builders);
}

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
                            int64_t base_granule, std::shared_ptr<FineFilter> fine) {
    auto encoded_key = key.encode();
    if (encoded_key.empty()) {
        return;
    }
    std::unique_ptr<ConditionCache::CacheValue> cache_value_ptr =
            std::make_unique<ConditionCache::CacheValue>();
    cache_value_ptr->filter_result = result;
    cache_value_ptr->base_granule = base_granule;
    size_t charge = result->capacity();
    const bool useful = fine && fine->adds_pruning(*result, base_granule);
    // A slower coarse fill must not replace a fine hint for the same key.
    // Only publishers compete here. Take the resize guard after the stripe.
    std::unique_lock<std::mutex> publisher;
    if constexpr (std::is_same_v<KeyType, ExternalCacheKey>) {
        if (key.may_have_fine) {
            const auto index = std::hash<std::string> {}(encoded_key) % _publish_locks.size();
            publisher = std::unique_lock(_publish_locks[index]);
        }
    }
    // Keep the capacity stable through insertion. During a resize, fall back
    // to the coarse entry without waiting for the optional hint.
    std::shared_lock guard(_resize_guard, std::defer_lock);
    if (useful && guard.try_lock() &&
        charge + encoded_key.size() + sizeof(LRUHandle) + fine->bytes <= fine_entry_limit()) {
        charge += fine->bytes;
        fine->transfer_to(_mem_tracker);
        cache_value_ptr->fine = std::move(fine);
    } else if (publisher.owns_lock()) {
        if (auto* resident = LRUCachePolicy::lookup(encoded_key)) {
            ConditionCacheHandle handle(this, resident);
            if (handle.get_fine()) return;
        }
    }

    ConditionCacheHandle(this,
                         LRUCachePolicy::insert(encoded_key, cache_value_ptr.release(), charge,
                                                result->capacity(), CachePriority::NORMAL));
}

// Explicit template instantiations
template bool ConditionCache::lookup<ConditionCache::CacheKey>(const CacheKey& key,
                                                               ConditionCacheHandle* handle);
template bool ConditionCache::lookup<ConditionCache::ExternalCacheKey>(
        const ExternalCacheKey& key, ConditionCacheHandle* handle);
template void ConditionCache::insert<ConditionCache::CacheKey>(
        const CacheKey& key, std::shared_ptr<std::vector<bool>> filter_result, int64_t base_granule,
        std::shared_ptr<FineFilter> fine);
template void ConditionCache::insert<ConditionCache::ExternalCacheKey>(
        const ExternalCacheKey& key, std::shared_ptr<std::vector<bool>> filter_result,
        int64_t base_granule, std::shared_ptr<FineFilter> fine);

} // namespace doris::segment_v2
