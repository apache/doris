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
    auto fine = reserve(base, count, tracker, 1);
    if (!fine || !fine->initialize()) return {};
    return fine;
}

std::shared_ptr<FineFilter> FineFilter::reserve(int64_t base, size_t count,
                                                const std::shared_ptr<MemTrackerLimiter>& tracker,
                                                int rows_per_bit) {
    if (!tracker || count == 0 || count > MAX_GRANULES || base < 0 ||
        base > std::numeric_limits<int64_t>::max() / ConditionCacheContext::GRANULE_SIZE ||
        (rows_per_bit != 1 && rows_per_bit != GROUPED_ROWS)) {
        return {};
    }
    const size_t width = ConditionCacheContext::GRANULE_SIZE / (BYTE_ROWS * rows_per_bit);
    auto f = std::make_shared<FineFilter>();
    f->rows_per_bit = rows_per_bit;
    f->first_byte = base * static_cast<int64_t>(width);
    f->bytes = count * width;
    if (!tracker->try_consume(f->bytes)) {
        return {};
    }
    f->tracker = tracker;
    return f;
}

bool FineFilter::initialize() {
    keep.reset(new (std::nothrow) uint8_t[bytes]);
    if (!keep) return false;
    memset(keep.get(), 0xff, bytes);
    return true;
}

bool FineFilter::adds_pruning(const std::vector<bool>& coarse, int64_t base) const {
    // The two bitmaps can start at different file granules after pruning.
    const int64_t width = ConditionCacheContext::GRANULE_SIZE / (BYTE_ROWS * rows_per_bit);
    static constexpr auto full = [] {
        std::array<uint8_t, ConditionCacheContext::GRANULE_SIZE / BYTE_ROWS> bytes {};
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

namespace {
bool fine_entry_fits(size_t limit, size_t coarse_charge, size_t key_bytes, size_t fine_bytes) {
    for (size_t charge : {coarse_charge, key_bytes, sizeof(LRUHandle), fine_bytes}) {
        if (charge > limit) return false;
        limit -= charge;
    }
    return true;
}

// One unknown or candidate row keeps the whole 16-row group.
uint8_t grouped_byte(const uint8_t* src) {
    static_assert(FineFilter::GROUPED_ROWS == 2 * FineFilter::BYTE_ROWS);
    uint8_t bits = 0;
    for (int bit = 0; bit < FineFilter::BYTE_ROWS; ++bit, src += 2) {
        bits |= ((src[0] | src[1]) != 0) << bit;
    }
    return bits;
}

// Different batch boundaries can leave entire regions unknown even at higher precision.
// Keep the resident exact hint only if it rejects every group the new hint rejects.
bool exact_covers_grouped(const FineFilter& exact, const FineFilter& grouped) {
    constexpr auto width = FineFilter::GROUPED_ROWS;
    if (exact.rows_per_bit != 1 || exact.first_byte != grouped.first_byte * width ||
        exact.bytes != grouped.bytes * width) {
        return false;
    }
    for (size_t i = 0; i < grouped.bytes; ++i) {
        const uint8_t rejected = ~grouped.keep[i];
        if (rejected && (grouped_byte(exact.keep.get() + i * width) & rejected)) return false;
    }
    return true;
}

// A shrink can leave room for a grouped hint but not the completed exact one.
// Allocate and fold outside the locks.
std::shared_ptr<FineFilter> fold_grouped(const FineFilter& exact,
                                         const std::shared_ptr<MemTrackerLimiter>& tracker) {
    constexpr size_t width = ConditionCacheContext::GRANULE_SIZE / FineFilter::BYTE_ROWS;
    auto grouped = FineFilter::reserve(exact.first_byte / width, exact.bytes / width, tracker,
                                       FineFilter::GROUPED_ROWS);
    if (!grouped || !grouped->initialize()) return {};
    for (size_t i = 0; i < grouped->bytes; ++i) {
        grouped->keep[i] = grouped_byte(exact.keep.get() + i * FineFilter::GROUPED_ROWS);
    }
    return grouped;
}
} // namespace

std::shared_ptr<FineFilter> ConditionCache::try_build_fine(
        int64_t base, size_t count, const std::shared_ptr<MemTrackerLimiter>& query,
        size_t key_bytes) {
    if (!query || count == 0 || count > FineFilter::MAX_GRANULES) return {};
    constexpr size_t width = ConditionCacheContext::GRANULE_SIZE / FineFilter::BYTE_ROWS;
    // Match the actual vector<bool> capacity charge of the merged source span,
    // rather than the parent reader's possibly larger temporary coarse bitmap.
    const auto coarse_charge = std::vector<bool>(count).capacity();
    // Contention at planning must not turn a brief resize into a coarse-only cache
    // hit for the rest of the entry's lifetime. Publication rechecks the current limit.
    const auto entry_limit = fine_entry_limit();
    const auto limit = query->limit();
    for (int rows_per_bit : {1, FineFilter::GROUPED_ROWS}) {
        const auto bytes = count * width / rows_per_bit;
        if (!fine_entry_fits(entry_limit, coarse_charge, key_bytes, bytes) ||
            (limit >= 0 && query->consumption() > limit - static_cast<int64_t>(bytes))) {
            continue;
        }
        auto fine = FineFilter::reserve(base, count, _fine_builders, rows_per_bit);
        if (fine && fine->initialize()) return fine;
    }
    return {};
}

template <typename KeyType>
bool ConditionCache::lookup(const KeyType& key, ConditionCacheHandle* handle) {
    auto encoded_key = key.encode();
    if (encoded_key.empty()) {
        return false;
    }
    auto lru_handle = LRUCachePolicy::lookup(encoded_key);
    if (!lru_handle) {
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
    if (fine && fine->rows_per_bit == 1) {
        const auto limit = fine_entry_limit();
        if (!fine_entry_fits(limit, charge, encoded_key.size(), fine->bytes) &&
            fine_entry_fits(limit, charge, encoded_key.size(),
                            fine->bytes / FineFilter::GROUPED_ROWS)) {
            fine = fold_grouped(*fine, _fine_builders);
        }
    }
    const bool useful = fine && fine->adds_pruning(*result, base_granule);
    // A late, less precise fill must not replace a stronger hint for the same key.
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
    const bool admit = useful && guard.try_lock() &&
                       fine_entry_fits(fine_entry_limit(), charge, encoded_key.size(), fine->bytes);
    if (publisher.owns_lock() && (!admit || fine->rows_per_bit == FineFilter::GROUPED_ROWS)) {
        // Copy only the immutable bitmap reference under the shard lock. Compare after
        // releasing it, without counting this publication as a hit or promoting the key.
        std::shared_ptr<FineFilter> resident;
        _cache->visit_if_present(encoded_key, [&](const LRUHandle* entry) {
            resident = static_cast<const CacheValue*>(entry->value)->fine;
        });
        if (resident && (!admit || exact_covers_grouped(*resident, *fine))) return;
    }
    if (admit) {
        charge += fine->bytes;
        fine->transfer_to(_mem_tracker);
        cache_value_ptr->fine = std::move(fine);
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
