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
#include "core/value/quantile_state.h"

#include <string.h>

#include <atomic>
#include <cmath>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <shared_mutex>
#include <span>
#include <type_traits>
#include <utility>

#include "common/logging.h"
#include "common/status.h"
#include "core/allocator.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/column/column_array.h"
#include "core/column/column_complex.h"
#include "core/column/column_const.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/custom_allocator.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "util/coding.h"
#include "util/defer_op.h"
#include "util/slice.h"
#include "util/tdigest.h"
#include "util/unaligned.h"

#ifdef BE_TEST
#include "cpp/sync_point.h"
#endif

namespace doris {

namespace {

// Tracks snapshots and reader-local holders (including their shared_ptr control block)
// against the allocating limiter and returns bytes there even on cross-thread drop.
template <typename T>
struct TrackedHolderAllocator {
    using value_type = T;

    std::shared_ptr<MemTrackerLimiter> owner;

    std::shared_ptr<std::atomic<size_t>> cache_bytes;

    explicit TrackedHolderAllocator(std::shared_ptr<MemTrackerLimiter> limiter,
                                    std::shared_ptr<std::atomic<size_t>> bytes = {}) noexcept
            : owner(std::move(limiter)), cache_bytes(std::move(bytes)) {}

    template <typename U>
    TrackedHolderAllocator(const TrackedHolderAllocator<U>& other) noexcept
            : owner(other.owner), cache_bytes(other.cache_bytes) {}

    T* allocate(size_t n) {
        Allocator<false> allocator;
        auto* ptr = static_cast<T*>(allocator.alloc(n * sizeof(T), alignof(T)));
        if (cache_bytes) {
            cache_bytes->fetch_add(n * sizeof(T), std::memory_order_relaxed);
        }
        return ptr;
    }

    void deallocate(T* p, size_t n) noexcept {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
        Allocator<false> allocator;
        allocator.free(p, n * sizeof(T));
        // Weak references may outlive the digest and keep the control block allocated.
        if (cache_bytes) {
            cache_bytes->fetch_sub(n * sizeof(T), std::memory_order_relaxed);
        }
    }

    template <typename U>
    bool operator==(const TrackedHolderAllocator<U>& other) const noexcept {
        return owner == other.owner && cache_bytes == other.cache_bytes;
    }
};

// Column copies inside MutableBlock::merge are synchronous on the pipeline worker.
// Only the binding is scoped to the call; the views belong to the source, not the worker.
thread_local QuantileState::CacheViews* copying_cache_views = nullptr;

} // namespace

// Shares a digest across QuantileState copies and detaches it before sample
// writes. Readers use shared locks; compression uses an exclusive lock.
struct QuantileState::TDigestHolder {
    // At C=32 the explicit state converts on sample 33. Keeping the default 8*C
    // unprocessed buffer would retain more centroids than the original 32 doubles.
    explicit TDigestHolder(float compression)
            : digest(compression, compression < QUANTILE_STATE_COMPRESSION_DEFAULT
                                          ? static_cast<Index>(std::ceil(compression))
                                          : 0) {}
    // TDigest's move constructor rebuilds weights and the cumulative index.
    // Keep the exact pending samples and extrema in a snapshot.
    // NOLINTNEXTLINE(modernize-pass-by-value)
    explicit TDigestHolder(const TDigest& source) : digest(source) {}

    // Reader-local view over an immutable pending cache snapshot: copies metadata
    // with zero centroid buffer allocation until the first read materializes a compressed copy.
    TDigestHolder(std::shared_ptr<MemTrackerLimiter> view_owner,
                  std::shared_ptr<TDigestHolder> source)
            : owner(std::move(view_owner)),
              digest(source->digest.compression(), source->digest.max_unprocessed(),
                     source->digest.max_processed()),
              cache_source(std::move(source)) {}

    static std::shared_ptr<TDigestHolder> make_cache_view(std::shared_ptr<TDigestHolder> source);

    ~TDigestHolder() {
        // The last reference to a cached row can be dropped by another query.
        // Release the buffers before the switch goes out of scope, not in member teardown.
        {
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
            const auto bytes = cache_bytes ? digest.allocated_bytes() : 0;
            digest = TDigest(0);
            if (cache_bytes) {
                cache_bytes->fetch_sub(bytes, std::memory_order_relaxed);
            }
        }
        cache_source.reset();
    }

    bool uses_current_limiter() const {
        if (cache_bytes ||
            owner.get() != thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker()) {
            return false;
        }
#ifdef BE_TEST
        TEST_SYNC_POINT("QuantileState::uses_current_limiter:before_lock");
#endif
        std::shared_lock lock(mutex);
        return !cache_source;
    }

    // Caller must hold `mutex` (shared or unique). `cache_source` is always an
    // immutable published cache snapshot with `cache_source == nullptr`.
    const TDigest& active_digest_locked() const {
        return cache_source ? cache_source->digest : digest;
    }

    const TDigestHolder* source_holder_locked() const {
        return cache_source ? cache_source.get() : this;
    }

    template <typename Read>
    auto read_processed(Read read) {
        std::shared_lock read_lock(mutex);
        if (cache_source) {
            read_lock.unlock();
            std::shared_ptr<TDigestHolder> released_source;
            {
                std::unique_lock write_lock(mutex);
                if (cache_source) {
                    // Materialize once into this reader-local view under the reader's
                    // limiter, leaving the cached snapshot immutable and releasing it
                    // once the compressed view is ready.
                    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
#ifdef BE_TEST
                    TEST_SYNC_POINT("QuantileState::read_processed:compress");
#endif
                    digest.compress_from(cache_source->digest);
                    sampled_capacity.store(digest.allocated_bytes(), std::memory_order_relaxed);
                    released_source = std::move(cache_source);
                }
            }
            released_source.reset();
            read_lock.lock();
        } else if (digest.have_unprocessed()) {
            // Direct read on an unwrapped immutable cache snapshot: keep the snapshot
            // fixed and use the reader's allocator for scratch.
            if (cache_bytes) {
                TDigest copy(digest);
                read_lock.unlock();
#ifdef BE_TEST
                TEST_SYNC_POINT("QuantileState::read_processed:compress");
#endif
                copy.compress();
                return read(copy);
            }
            read_lock.unlock();
            {
                std::unique_lock write_lock(mutex);
                if (digest.have_unprocessed()) {
                    // A reader may outlive the producing task or run under a sibling
                    // MemTable. The new buffers stay in this shared holder.
                    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(owner);
#ifdef BE_TEST
                    TEST_SYNC_POINT("QuantileState::read_processed:compress");
#endif
                    digest.compress_for_read();
                    sampled_capacity.store(digest.allocated_bytes(), std::memory_order_relaxed);
                }
            }
            read_lock.lock();
        }
        return read(digest);
    }

    // A detached copy gets its own allocating limiter, not the source's.
    const std::shared_ptr<MemTrackerLimiter> owner =
            thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr();
    TDigest digest;
    // Set only on immutable cache snapshots, before publication. Once set, `digest`
    // is never mutated, so `have_unprocessed()` may be read without taking `mutex`.
    std::shared_ptr<std::atomic<size_t>> cache_bytes;
    // Number of additional rows sharing this snapshot, fixed before publication.
    size_t aliases = 0;
    // Set only on reader-local views of an immutable pending cache snapshot.
    std::shared_ptr<TDigestHolder> cache_source;
    mutable std::shared_mutex mutex;
    // A sibling MemTable can compress this shared holder during segment sizing.
    // Publish capacity without making the pressure sampler wait behind a GC-bound read.
    std::atomic<size_t> sampled_capacity {0};
};

size_t QuantileState::cache_holder_bytes() {
    // allocate_shared rebinds the allocator to an implementation-specific control
    // block. Measure that single allocation once with an empty, bufferless digest.
    static const size_t bytes = [] {
        auto count = std::make_shared<std::atomic<size_t>>(0);
        TrackedHolderAllocator<TDigestHolder> alloc(
                thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr(), count);
        auto empty = std::allocate_shared<TDigestHolder>(alloc, QUANTILE_STATE_COMPRESSION_DEFAULT);
        return count->load(std::memory_order_relaxed);
    }();
    return bytes;
}

// Only visit the appended suffix. A struct preserves row positions, but after
// an array of three elements the next row starts at element 3, not element 1.
template <typename Column, typename Visit>
static void visit_quantile_states(Column& column, size_t first_row, const Visit& visit) {
    if constexpr (std::is_const_v<Column>) {
        if (auto* const_col = check_and_get_column<ColumnConst>(column)) {
            if (const_col->size() > first_row) {
                visit_quantile_states(const_col->get_data_column(), 0, visit);
            }
            return;
        }
    }
    if (auto* states = check_and_get_column<ColumnQuantileState>(column)) {
        for (auto& row : std::span(states->get_data()).subspan(first_row)) {
            visit(row);
        }
    } else if (auto* nullable = check_and_get_column<ColumnNullable>(column)) {
        visit_quantile_states(nullable->get_nested_column(), first_row, visit);
    } else if (auto* tuple = check_and_get_column<ColumnStruct>(column)) {
        for (size_t i = 0; i < tuple->tuple_size(); ++i) {
            visit_quantile_states(tuple->get_column(i), first_row, visit);
        }
    } else if (auto* array = check_and_get_column<ColumnArray>(column)) {
        visit_quantile_states(array->get_data(), array->offset_at(first_row), visit);
    } else if (auto* map = check_and_get_column<ColumnMap>(column)) {
        const auto offset = map->offset_at(first_row);
        visit_quantile_states(map->get_keys(), offset, visit);
        visit_quantile_states(map->get_values(), offset, visit);
    }
}

// A source block pins every key until the copy is complete. Aliases in the
// same batch (including nested columns) retain one copy of the pending samples.
struct QuantileState::DigestCopies {
    DorisMap<const TDigestHolder*, std::shared_ptr<TDigestHolder>> copies;
    // Only cache entries have a size limit and can retain bytes after eviction.
    std::optional<size_t> remaining;
    std::shared_ptr<std::atomic<size_t>> cache_bytes;

    bool retain(QuantileState& row) {
        auto& holder = row._tdigest_ptr;
        std::shared_lock lock(holder->mutex);
        const auto* key = holder->source_holder_locked();
        if (auto it = copies.find(key); it != copies.end()) {
            lock.unlock();
            if (remaining) {
                ++it->second->aliases;
            }
            holder = it->second;
            return true;
        }

        const auto& src = holder->active_digest_locked();
        // With an exact-fit entry an alias is free, but even the map node for
        // the next distinct digest could fail before we reject the entry.
        // Keep pending samples intact so downstream unions see the same input on a hit.
        std::shared_ptr<TDigestHolder> snapshot;
        if (remaining) {
            if (src.compact_bytes() + cache_holder_bytes() > *remaining) {
                return false;
            }
            if (!cache_bytes) {
                cache_bytes = std::make_shared<std::atomic<size_t>>(0);
            }
            auto owner = thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr();
            TrackedHolderAllocator<TDigestHolder> alloc(std::move(owner), cache_bytes);
            snapshot = std::allocate_shared<TDigestHolder>(alloc, src);
        } else {
            snapshot = std::make_shared<TDigestHolder>(src);
        }
        lock.unlock();
        if (remaining) {
            // Charge the allocator's actual capacity even if the copy has spare room.
            const auto allocated = snapshot->digest.allocated_bytes();
            const auto charge = allocated + cache_holder_bytes();
            if (charge > *remaining) {
                return false;
            }
            *remaining -= charge;
            snapshot->cache_bytes = cache_bytes;
            cache_bytes->fetch_add(allocated, std::memory_order_relaxed);
        }
        copies.emplace(key, snapshot);
        holder = std::move(snapshot);
        return true;
    }
};

void QuantileState::own_batch_digests(MutableBlock& block, size_t first_row) {
    DigestCopies batch;
    for (auto& column : block.mutable_columns()) {
        visit_quantile_states(*column, first_row, [&](QuantileState& row) {
            if (row._type == TDIGEST && !row._tdigest_ptr->uses_current_limiter()) {
#ifdef BE_TEST
                TEST_SYNC_POINT("QuantileState::own_batch_digests:copy");
#endif
                batch.retain(row);
            }
        });
    }
}

struct QuantileState::CacheViews::OtherViews {
    using Alloc = TrackedHolderAllocator<std::pair<const TDigestHolder* const, Entry>>;
    std::map<const TDigestHolder*, Entry, std::less<>, Alloc> entries;

    explicit OtherViews(const std::shared_ptr<MemTrackerLimiter>& owner) : entries(Alloc(owner)) {}
};

Status QuantileState::CacheViews::merge(MutableBlock& output, const Block& cached) {
    auto* previous = std::exchange(copying_cache_views, this);
    Defer restore {[&] { copying_cache_views = previous; }};
    return output.merge(cached);
}

std::shared_ptr<QuantileState::TDigestHolder> QuantileState::TDigestHolder::make_cache_view(
        std::shared_ptr<TDigestHolder> source) {
    auto create = [&] {
        auto owner = thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr();
        TrackedHolderAllocator<TDigestHolder> alloc(owner);
        return std::allocate_shared<TDigestHolder>(alloc, std::move(owner), source);
    };
    auto* views = copying_cache_views;
    // Neither distinct groups nor standalone copies need a lookup table.
    if (!source->aliases || !views) {
        return create();
    }

    // A constant argument can produce thousands of groups with just one snapshot.
    // Keep that case inline. The pinned source remains the key even after a scalar
    // read has compressed the view and released its cache_source.
    // Once all outstanding groups have drained, reuse the slot for the next one.
    if (!views->first.view && !views->others) {
        views->first_source = source.get();
    }
    const bool first = views->first_source == source.get();
    auto* entry = &views->first;
    if (!first) {
        if (!views->others) {
            auto owner = thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr();
            views->others = std::allocate_shared<CacheViews::OtherViews>(
                    TrackedHolderAllocator<CacheViews::OtherViews>(owner), owner);
        }
        entry = &views->others->entries[source.get()];
    }
    if (!entry->view) {
        entry->view = create();
        entry->remaining = source->aliases;
        return entry->view;
    }
    auto result = entry->view;
    // Do not pin processed buffers for the rest of the query or force an extra COW.
    if (--entry->remaining == 0) {
        if (first) {
            entry->view.reset();
        } else {
            views->others->entries.erase(source.get());
            if (views->others->entries.empty()) {
                views->others.reset();
            }
        }
    }
    return result;
}

bool QuantileState::cache_digests_fit(const std::vector<std::unique_ptr<Block>>& blocks,
                                      size_t budget, bool* has_digests) {
    const TDigestHolder* first_holder = nullptr;
    DorisMap<const TDigestHolder*, uint8_t> seen;
    size_t remaining = budget;
    bool fits = true;
    for (const auto& block : blocks) {
        for (const auto& col : block->get_columns_with_type_and_name()) {
            if (!col.column) {
                continue;
            }
            visit_quantile_states(*col.column, 0, [&](const QuantileState& row) {
                if (!fits || row._type != TDIGEST) {
                    return;
                }
                auto* holder = row._tdigest_ptr.get();
                const TDigestHolder* key = nullptr;
                size_t compact = 0;
                {
                    std::shared_lock lock(holder->mutex);
                    key = holder->source_holder_locked();
                    if (key == first_holder || (!seen.empty() && seen.contains(key))) {
                        return;
                    }
                    compact = holder->active_digest_locked().compact_bytes();
                }
                if (compact > remaining || cache_holder_bytes() > remaining - compact) {
                    fits = false;
                    return;
                }
                remaining -= compact + cache_holder_bytes();
                if (first_holder == nullptr) {
                    first_holder = key;
                } else {
                    seen.emplace(key, 1);
                }
            });
            if (!fits) {
                return false;
            }
        }
    }
    if (has_digests != nullptr) {
        *has_digests = first_holder != nullptr;
    }
    return true;
}

bool QuantileState::own_cache_digests(std::vector<std::unique_ptr<Block>>& blocks, size_t budget,
                                      std::shared_ptr<std::atomic<size_t>>& digest_bytes) {
    DigestCopies entry;
    entry.remaining = budget;
    bool fits = true;
    for (auto& block : blocks) {
        auto columns = block->mutate_columns_scoped();
        for (auto& column : columns.mutable_columns()) {
            // Even on incremental write-back, the old entry may be evicted independently.
            visit_quantile_states(*column, 0, [&](QuantileState& row) {
                if (fits && row._type == TDIGEST) {
                    fits = entry.retain(row);
                }
            });
            if (!fits) {
                return false;
            }
        }
    }
    digest_bytes = std::move(entry.cache_bytes);
    return true;
}

QuantileState::DigestMemory QuantileState::digest_memory() const {
    if (_type != TDIGEST) {
        return {};
    }
    std::shared_lock lock(_tdigest_ptr->mutex);
    const size_t bytes = _tdigest_ptr->digest.allocated_bytes();
    _tdigest_ptr->sampled_capacity.store(bytes, std::memory_order_relaxed);
    return {std::shared_ptr<std::atomic<size_t>>(_tdigest_ptr, &_tdigest_ptr->sampled_capacity),
            bytes};
}

QuantileState QuantileState::copy_for_result() const {
    if (_type != TDIGEST) {
        return *this;
    }
    QuantileState result(_compression);
    result._type = TDIGEST;
    // Reuse processed centroids on the next row instead of sorting the prefix again.
    result._tdigest_ptr = _tdigest_ptr->read_processed([](const TDigest& digest) {
        // Vector copies retain the elements, not the accumulator's spare write capacity.
        return std::make_shared<TDigestHolder>(digest);
    });
    return result;
}

TDigest& QuantileState::_mutable_tdigest() {
    // Even a sole remaining reference must detach before growing another task's buffers
    // or mutating a cached snapshot / view.
    if (_tdigest_ptr.use_count() == 1 && _tdigest_ptr->uses_current_limiter()) {
        return _tdigest_ptr->digest;
    }
    std::shared_ptr<TDigestHolder> detached;
    {
#ifdef BE_TEST
        TEST_SYNC_POINT("QuantileState::detach:before_lock");
#endif
        std::shared_lock lock(_tdigest_ptr->mutex);
#ifdef BE_TEST
        TEST_SYNC_POINT("QuantileState::detach:source_locked");
#endif
        detached = std::make_shared<TDigestHolder>(_tdigest_ptr->active_digest_locked());
    }
    _tdigest_ptr = std::move(detached);
    return _tdigest_ptr->digest;
}

void QuantileState::_add_to_digest(TDigest& digest, double value) const {
    const auto sample = static_cast<float>(value);
    if (_compression < QUANTILE_STATE_COMPRESSION_DEFAULT) {
        digest.add_preserving_extrema(sample);
    } else {
        digest.add(sample);
    }
}

QuantileState::QuantileState() : _compression(QUANTILE_STATE_COMPRESSION_DEFAULT) {}

QuantileState::QuantileState(const QuantileState& other)
        : _type(other._type),
          _tdigest_ptr(other._tdigest_ptr),
          _single_data(other._single_data),
          _explicit_data(other._explicit_data),
          _compression(other._compression) {
    if (UNLIKELY(_type == TDIGEST && _tdigest_ptr->cache_bytes != nullptr &&
                 _tdigest_ptr->digest.have_unprocessed())) {
        _tdigest_ptr = TDigestHolder::make_cache_view(std::move(_tdigest_ptr));
    }
}

QuantileState& QuantileState::operator=(const QuantileState& other) {
    if (this == &other) {
        return *this;
    }
    auto next_ptr = other._tdigest_ptr;
    if (UNLIKELY(other._type == TDIGEST && next_ptr->cache_bytes != nullptr &&
                 next_ptr->digest.have_unprocessed())) {
        next_ptr = TDigestHolder::make_cache_view(std::move(next_ptr));
    }
    _explicit_data = other._explicit_data;
    _type = other._type;
    _single_data = other._single_data;
    _compression = other._compression;
    _tdigest_ptr = std::move(next_ptr);
    return *this;
}

QuantileState::QuantileState(float compression) : _compression(compression) {}

QuantileState::QuantileState(const Slice& slice) {
    if (!deserialize(slice)) {
        _type = EMPTY;
    }
}

size_t QuantileState::get_serialized_size() const {
    size_t size = 1 + sizeof(float); // type(QuantileStateType) + compression(float)
    switch (_type) {
    case EMPTY:
        break;
    case SINGLE:
        size += sizeof(double);
        break;
    case EXPLICIT:
        size += sizeof(uint16_t) + sizeof(double) * _explicit_data.size();
        break;
    case TDIGEST: {
        // Compress before sizing so concurrent queries cannot change the size
        // before serialize(); writes through shared copies detach via COW.
        size += _tdigest_ptr->read_processed(
                [](const TDigest& digest) { return digest.serialized_size(); });
        break;
    }
    }
    return size;
}

void QuantileState::set_compression(float compression) {
    DCHECK(compression >= QUANTILE_STATE_COMPRESSION_MIN &&
           compression <= QUANTILE_STATE_COMPRESSION_MAX);
    this->_compression = compression;
}

bool QuantileState::is_valid(const Slice& slice) {
    if (slice.size < sizeof(float) + 1) {
        return false;
    }
    const uint8_t* ptr = (uint8_t*)slice.data;
    const uint8_t* end = (uint8_t*)slice.data + slice.size;
    float compress_value = unaligned_load<float>(ptr);
    if (!(compress_value >= QUANTILE_STATE_COMPRESSION_MIN &&
          compress_value <= QUANTILE_STATE_COMPRESSION_MAX)) {
        return false;
    }
    ptr += sizeof(float);

    auto type = (QuantileStateType)*ptr++;
    switch (type) {
    case EMPTY:
        break;
    case SINGLE: {
        if ((ptr + sizeof(double)) > end) {
            return false;
        }
        ptr += sizeof(double);
        break;
    }
    case EXPLICIT: {
        if ((ptr + sizeof(uint16_t)) > end) {
            return false;
        }
        uint16_t num_explicits = decode_fixed16_le(ptr);
        ptr += sizeof(uint16_t);
        ptr += num_explicits * sizeof(double);
        break;
    }
    case TDIGEST: {
        if ((ptr + sizeof(uint32_t)) > end) {
            return false;
        }
        uint32_t tdigest_serialized_length = decode_fixed32_le(ptr);
        ptr += tdigest_serialized_length;
        break;
    }
    default:
        return false;
    }
    return ptr == end;
}

double QuantileState::get_explicit_value_by_percentile(float percentile) const {
    DCHECK(_type == EXPLICIT);
    size_t n = _explicit_data.size();
    std::vector<double> sorted_data(_explicit_data.begin(), _explicit_data.end());
    std::sort(sorted_data.begin(), sorted_data.end());

    double index = double(n - 1) * percentile;
    int intIdx = (int)index;
    if (intIdx == n - 1) {
        return sorted_data[intIdx];
    }
    return sorted_data[intIdx + 1] * (index - intIdx) + sorted_data[intIdx] * (intIdx + 1 - index);
}

double QuantileState::get_value_by_percentile(float percentile) const {
    DCHECK(percentile >= 0 && percentile <= 1);
    switch (_type) {
    case EMPTY: {
        return NAN;
    }
    case SINGLE: {
        return _single_data;
    }
    case EXPLICIT: {
        return get_explicit_value_by_percentile(percentile);
    }
    case TDIGEST: {
        return _tdigest_ptr->read_processed([percentile](const TDigest& digest) {
            return digest.quantile_processed(percentile);
        });
    }
    default:
        break;
    }
    return NAN;
}

bool QuantileState::deserialize(const Slice& slice) {
    DCHECK(_type == EMPTY);

    // in case of insert error data caused be crashed
    if (slice.data == nullptr || slice.size <= 0) {
        return false;
    }
    // check input is valid
    if (!is_valid(slice)) {
        LOG(WARNING) << "QuantileState deserialize failed: slice is invalid";
        return false;
    }

    const uint8_t* ptr = (uint8_t*)slice.data;
    _compression = unaligned_load<float>(ptr);
    ptr += sizeof(float);
    // first byte : type
    const auto type = static_cast<QuantileStateType>(*ptr++);
    switch (type) {
    case EMPTY:
        // 1: empty
        break;
    case SINGLE: {
        // 2: single_data value
        _single_data = unaligned_load<double>(ptr);
        _type = SINGLE;
        ptr += sizeof(double);
        break;
    }
    case EXPLICIT: {
        // 3: number of explicit values
        // make sure that num_explicit is positive
        uint16_t num_explicits = decode_fixed16_le(ptr);
        ptr += sizeof(uint16_t);
        if (_compression >= QUANTILE_STATE_COMPRESSION_DEFAULT) {
            _explicit_data.reserve(std::min(num_explicits * 2, QUANTILE_STATE_EXPLICIT_MAX_NUM));
        }
        _explicit_data.resize(num_explicits);
        memcpy(&_explicit_data[0], ptr, num_explicits * sizeof(double));
        ptr += num_explicits * sizeof(double);
        _type = EXPLICIT;
        // Older writers used ceil(C): at C=32.5, their 33 explicit samples exceed the limit.
        // Keep reading those states, but enforce the current bound before exposing the value.
        if (_explicit_data.size() > _explicit_limit()) {
            _convert_to_tdigest();
        }
        break;
    }
    case TDIGEST: {
        // 4: Tdigest object value
        auto holder = std::make_shared<TDigestHolder>(0);
        holder->digest.unserialize(ptr);
        _tdigest_ptr = std::move(holder);
        _type = TDIGEST;
        break;
    }
    default:
        return false;
    }
    return true;
}

size_t QuantileState::serialize(uint8_t* dst) const {
    uint8_t* ptr = dst;
    unaligned_store<float>(ptr, _compression);
    ptr += sizeof(float);
    switch (_type) {
    case EMPTY: {
        *ptr++ = EMPTY;
        break;
    }
    case SINGLE: {
        *ptr++ = SINGLE;
        unaligned_store<double>(ptr, _single_data);
        ptr += sizeof(double);
        break;
    }
    case EXPLICIT: {
        *ptr++ = EXPLICIT;
        auto size = (uint16_t)_explicit_data.size();
        unaligned_store<uint16_t>(ptr, size);
        ptr += sizeof(uint16_t);
        memcpy(ptr, &_explicit_data[0], size * sizeof(double));
        ptr += size * sizeof(double);
        break;
    }
    case TDIGEST: {
        *ptr++ = TDIGEST;
        ptr += _tdigest_ptr->read_processed(
                [ptr](const TDigest& digest) { return digest.serialize(ptr); });
        break;
    }
    default:
        break;
    }
    return ptr - dst;
}

size_t QuantileState::_explicit_limit() const {
    // Sample counts are integral: C=32.5 permits 32 exact samples, not 33.
    return std::min<size_t>(QUANTILE_STATE_EXPLICIT_MAX_NUM, static_cast<size_t>(_compression));
}

void QuantileState::_convert_to_tdigest() {
    DCHECK(_type == SINGLE || _type == EXPLICIT);
    auto holder = std::make_shared<TDigestHolder>(_compression);
    if (_type == SINGLE) {
        _add_to_digest(holder->digest, _single_data);
    } else {
        for (double value : _explicit_data) {
            _add_to_digest(holder->digest, value);
        }
    }
    _tdigest_ptr = std::move(holder);
    // A converted group no longer needs its explicit buffer; clear() alone retains its capacity.
    std::vector<double>().swap(_explicit_data);
    _type = TDIGEST;
}

void QuantileState::_normalize_digest() {
    if (_type != TDIGEST) {
        return;
    }
    if (_tdigest_ptr->digest.compression() == _compression &&
        (_compression >= QUANTILE_STATE_COMPRESSION_DEFAULT ||
         _tdigest_ptr->digest.max_unprocessed() == static_cast<Index>(std::ceil(_compression)))) {
        return;
    }
    // A changed outer C must not leave stale inner metadata (for example, 128+2048 -> 2048).
    // Rebuild from weighted centroids; a prior low-C digest cannot regain lost precision.
    auto rebuilt = std::make_shared<TDigestHolder>(_compression);
    {
        std::shared_lock lock(_tdigest_ptr->mutex);
        rebuilt->digest.merge_bounded(&_tdigest_ptr->active_digest_locked());
    }
    _tdigest_ptr = std::move(rebuilt);
}

void QuantileState::_merge_explicit(const QuantileState& other) {
    DCHECK(other._type == EXPLICIT);
    if (_type == SINGLE && _compression >= QUANTILE_STATE_COMPRESSION_DEFAULT) {
        // Retain the high-C insertion order: copy the explicit partial, then add the singleton.
        _type = EXPLICIT;
        _explicit_data = other._explicit_data;
        add_value(_single_data);
        return;
    }
    if (_type == EXPLICIT &&
        _explicit_data.size() + other._explicit_data.size() <= _explicit_limit()) {
        _explicit_data.insert(_explicit_data.end(), other._explicit_data.begin(),
                              other._explicit_data.end());
        return;
    }
    if (_type == EXPLICIT) {
        // A historical explicit partial can exceed the newly selected low-C limit.
        _convert_to_tdigest();
    } else if (_type == SINGLE && other._explicit_data.size() + 1 > _explicit_limit()) {
        _convert_to_tdigest();
    }
    if (_type == TDIGEST) {
        auto& digest = _mutable_tdigest();
        for (double value : other._explicit_data) {
            _add_to_digest(digest, value);
        }
        return;
    }
    for (double value : other._explicit_data) {
        add_value(value);
    }
}

void QuantileState::merge(const QuantileState& other) {
    if (this == &other) {
        const QuantileState source(other);
        merge(source);
        return;
    }
    if (other._type == EMPTY) {
        return;
    }
    if (_type == EMPTY) {
        // EMPTY carries no precision choice: the first nonempty input supplies both samples and C.
        *this = other;
        _normalize_digest();
        return;
    }

    // Mixed partials use the higher requested compression in either merge order.
    // A previously compressed low-C input cannot regain the precision it already discarded.
    _compression = std::max(_compression, other._compression);
    _normalize_digest();

    if (other._type == SINGLE) {
        add_value(other._single_data);
    } else if (other._type == EXPLICIT) {
        _merge_explicit(other);
    } else if (other._type == TDIGEST) {
        if (_type != TDIGEST) {
            const auto& source_digest = other._tdigest_ptr->digest;
            const bool can_share = _compression == other._compression &&
                                   source_digest.compression() == _compression &&
                                   (_compression >= QUANTILE_STATE_COMPRESSION_DEFAULT ||
                                    source_digest.max_unprocessed() ==
                                            static_cast<Index>(std::ceil(_compression)));
            if (can_share) {
                // Sharing requires matching inner metadata; a 10000 outer header must not
                // hide a 2048 digest when a singleton meets a lower-C partial.
                _tdigest_ptr = other._tdigest_ptr;
                const auto old_type = _type;
                _type = TDIGEST;
                auto& digest = _mutable_tdigest();
                if (old_type == SINGLE) {
                    _add_to_digest(digest, _single_data);
                } else {
                    for (double value : _explicit_data) {
                        _add_to_digest(digest, value);
                    }
                    std::vector<double>().swap(_explicit_data);
                }
                return;
            }
            _convert_to_tdigest();
        }
        auto& digest = _mutable_tdigest();
        std::shared_lock lock(other._tdigest_ptr->mutex);
#ifdef BE_TEST
        TEST_SYNC_POINT("QuantileState::merge:source_locked");
#endif
        const auto& other_digest = other._tdigest_ptr->active_digest_locked();
        if (_compression < QUANTILE_STATE_COMPRESSION_DEFAULT) {
            // A high-C partial may have tens of thousands of pending centroids;
            // bulk merge would retain that allocation in this low-C result.
            digest.merge_bounded(&other_digest);
        } else {
            digest.merge_preserving_extrema(&other_digest);
        }
    }
}

void QuantileState::add_value(const double& value) {
    switch (_type) {
    case EMPTY:
        _single_data = value;
        _type = SINGLE;
        break;
    case SINGLE:
        _explicit_data.emplace_back(_single_data);
        _explicit_data.emplace_back(value);
        _type = EXPLICIT;
        break;
    case EXPLICIT:
        // A legacy explicit state may already exceed a newly selected low-C limit.
        if (_explicit_data.size() >= _explicit_limit()) {
            _convert_to_tdigest();
            _add_to_digest(_tdigest_ptr->digest, value);
        } else {
            _explicit_data.emplace_back(value);
        }
        break;
    case TDIGEST:
        _add_to_digest(_mutable_tdigest(), value);
        break;
    }
}

void QuantileState::reset() {
    _type = EMPTY;
    _tdigest_ptr.reset();
    _explicit_data.clear();
}

void QuantileState::clear() {
    reset();
    _explicit_data.shrink_to_fit();
}

} // namespace doris
