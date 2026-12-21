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

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <type_traits>
#include <utility>

#include "common/exception.h"
#include "core/allocator.h"
#include "core/pod_array.h"
#include "cpp/sync_point.h"
#include "exprs/hybrid_set.h"
#include "runtime/thread_context.h"
#include "util/simd/bits.h"

namespace doris {

// Retain the ordinary hash set for serialization, merges, and other predicate paths. Raw and
// typed integer probes share the additional exact bitmap because their values need no type conversion.
template <PrimitiveType Type>
    requires(Type == TYPE_INT || Type == TYPE_BIGINT)
class RuntimeIntegerSet final : public HybridSet<Type> {
    using Base = HybridSet<Type>;
    using Key = typename PrimitiveTypeTraits<Type>::CppType;
    using UnsignedKey = std::make_unsigned_t<Key>;

public:
    explicit RuntimeIntegerSet(bool null_aware) : Base(null_aware) {}

    using Base::insert;

    void insert(const void* data) override {
        _invalidate_indexes();
        Base::insert(data);
    }

    void insert_range_from(const ColumnPtr& column, size_t start, size_t end) override {
        _invalidate_indexes();
        Base::insert_range_from(column, start, end);
    }

    void clear() override {
        _invalidate_indexes();
        _short_probe_rows.store(0, std::memory_order_relaxed);
        _typed_probe_rows.store(0, std::memory_order_relaxed);
        Base::clear();
    }

    uint64_t get_digest(uint64_t seed) override {
        if (this->size() < 64) {
            return Base::get_digest(seed);
        }
        // Scanner and localized predicates use different seeds on the same
        // immutable RF. Reuse the original sorted digest, including the NULL bit.
        std::unique_lock lock(_digest_mutex);
        for (size_t i = 0; i < _digest_count; ++i) {
            const auto& entry = _digests[i];
            if (entry.seed == seed && entry.has_null == this->_contain_null) {
                return entry.value;
            }
        }
        // Coalesce first fills, but never serialize uncached sorts or block bitmap builds.
        if (_digest_count == _digests.size()) {
            lock.unlock();
            return Base::get_digest(seed);
        }
        const auto value = Base::get_digest(seed);
        _digests[_digest_count++] = {seed, value, this->_contain_null};
        return value;
    }

    void find_batch_raw_fixed(
            const uint8_t* values, size_t rows, size_t value_width,
            uint8_t* matches) const override { // NOLINT(readability-non-const-parameter)
        if (value_width != sizeof(Key) || !_bitmap_available(rows)) {
            Base::find_batch_raw_fixed(values, rows, value_width, matches);
            return;
        }
        for (size_t row = 0; row < rows; ++row) {
            UnsignedKey key;
            std::memcpy(&key, values + row * sizeof(key), sizeof(key));
            const bool found = _bitmap.contains(key);
            matches[row] &= found ? 1 : 0;
        }
    }

    void find_batch(const IColumn& column, size_t rows, ColumnUInt8::Container& results,
                    const uint8_t* __restrict filter = nullptr) override {
        _probe_column<false>(column, rows, nullptr, results, filter);
    }

    void find_batch_nullable(const IColumn& column, size_t rows, const NullMap& null_map,
                             ColumnUInt8::Container& results,
                             const uint8_t* __restrict filter = nullptr) override {
        _probe_column<true>(column, rows, &null_map, results, filter);
    }

private:
    struct BitmapDeleter {
        size_t bytes = 0;
        std::shared_ptr<MemTrackerLimiter> tracker;

        void operator()(uint64_t* words) const noexcept {
            // The shared filter can be destroyed on a thread attached to a different query.
            SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
            Allocator<true>().free(words, bytes);
            thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        }
    };

    struct Bitmap {
        bool contains(UnsignedKey key) const {
            const UnsignedKey offset = key - base;
            return offset < span && ((words[offset >> 6] >> (offset & 63)) & 1U);
        }

        UnsignedKey base = 0;
        uint32_t span = 0;
        std::unique_ptr<uint64_t[], BitmapDeleter> words {nullptr, BitmapDeleter {}};
    };

    template <bool typed = false>
    bool _bitmap_available(size_t rows, const uint8_t* filter = nullptr) const {
        const size_t keys = this->size();
        if (rows == 0 || keys < 64) {
            return false;
        }
        if (!_bitmap_ready.load(std::memory_order_acquire)) {
            if constexpr (typed) {
                // Typed probes do not know the size of the remaining projected columns.
                // Only build with a scanner reservation, and leave that budget intact.
                if (_typed_rejected.load(std::memory_order_relaxed)) {
                    return false;
                }
                SCOPED_INIT_THREAD_CONTEXT();
                if (std::cmp_less(thread_context()->thread_mem_tracker_mgr->reserved_mem(),
                                  PaddedPODArray<Key>::allocated_bytes_for_elements(rows))) {
                    return false;
                }
            }
            // Selective readers probe several small spans. Count their rows together so that
            // fragmentation cannot leave a frequently used set on the hash path for the whole scan.
            // One full 4096-row batch also qualifies when the build set is larger than a batch.
            // The relaxed counter only selects a build attempt. _bitmap_ready publishes the data.
            const size_t build_after_rows = std::min<size_t>(keys, 4096);
            const size_t probes =
                    filter ? rows - simd::count_zero_num(reinterpret_cast<const int8_t*>(filter),
                                                         rows)
                           : rows;
            // A rejected typed build must not cause a short raw read to build early.
            auto& seen = typed ? _typed_probe_rows : _short_probe_rows;
            if (probes == 0 ||
                (probes < build_after_rows &&
                 seen.fetch_add(probes, std::memory_order_relaxed) + probes < build_after_rows)) {
                return false;
            }
            return _prepare_bitmap(rows, typed);
        }
        return _bitmap.words != nullptr;
    }

    // Typed IN writes a new result, unlike the raw probe that intersects an existing mask.
    // Preserve inactive rows and let the RF wrapper apply null-aware semantics afterwards.
    template <bool nullable>
    void _probe_column(const IColumn& column, size_t rows, const NullMap* null_map,
                       ColumnUInt8::Container& results, const uint8_t* __restrict filter) {
        if (!_bitmap_available<true>(rows, filter)) {
            Base::template _find_batch<nullable, false>(column, rows, null_map, results, filter);
            return;
        }
        const auto* data = assert_cast<const typename Base::ColumnType&>(column).get_data().data();
        auto* output = results.data();
        for (size_t row = 0; row < rows; ++row) {
            if (filter != nullptr && !filter[row]) {
                continue;
            }
            const bool found = _bitmap.contains(static_cast<UnsignedKey>(data[row]));
            if constexpr (nullable) {
                output[row] = static_cast<uint8_t>(found) & !(*null_map)[row];
            } else {
                output[row] = found;
            }
        }
    }

    void _invalidate_indexes() {
        _digest_count = 0;
        _typed_rejected.store(false, std::memory_order_relaxed);
        // As with the hash set, inserts and clear require exclusive access. Published runtime
        // filters can be probed by multiple scanners, so lazy bitmap construction is synchronized.
        if (_bitmap_ready.load(std::memory_order_relaxed)) {
            _bitmap = Bitmap {};
            _bitmap_ready.store(false, std::memory_order_relaxed);
        }
    }

    bool _prepare_bitmap(size_t rows, bool typed) const {
        std::unique_lock lock(_bitmap_mutex, std::defer_lock);
        if (typed) {
            // A concurrent build is optional. Probe the immutable hash set rather than wait.
            if (!lock.try_lock()) {
                return false;
            }
        } else {
            lock.lock();
        }
        if (!_bitmap_ready.load(std::memory_order_relaxed)) {
            if (typed && _typed_rejected.load(std::memory_order_relaxed)) {
                return false;
            }
            _bitmap = _build_bitmap(rows, typed);
            // A typed rejection must not disable the original raw probe's build opportunity.
            if (typed && !_bitmap.words) {
                _typed_rejected.store(true, std::memory_order_relaxed);
                return false;
            }
            _bitmap_ready.store(true, std::memory_order_release);
        }
        return _bitmap.words != nullptr;
    }

    Bitmap _build_bitmap(size_t rows, bool typed) const {
        Key min = std::numeric_limits<Key>::max();
        Key max = std::numeric_limits<Key>::min();
        this->any_match_raw(Type, [&](const char* bytes, size_t) {
            Key key;
            std::memcpy(&key, bytes, sizeof(key));
            min = std::min(min, key);
            max = std::max(max, key);
            return false;
        });
        // Reject large intervals before adding one. The full BIGINT interval would
        // wrap to a span of zero, while unsigned subtraction safely computes max - min.
        // Cap the extra storage at 256 KiB for INT and 1 MiB for BIGINT, independent of NDV.
        constexpr uint32_t max_span = Type == TYPE_INT ? 1U << 21 : 1U << 23;
        const auto distance = static_cast<UnsignedKey>(max) - static_cast<UnsignedKey>(min);
        if (distance >= max_span) {
            return {};
        }
        const auto span = static_cast<uint32_t>(distance) + 1;
        // A compact INT domain can fit in a bounded bitmap even with relatively few hits.
        // Amortize the extra bytes over large sets and keep the tighter budget for smaller sets.
        const size_t key_count = this->size();
        const uint64_t max_words_per_key = Type == TYPE_INT && key_count >= 512 ? 32 : 8;
        const uint64_t words = (span + 63) / 64;
        if (words > key_count * max_words_per_key) {
            return {};
        }

        SCOPED_INIT_THREAD_CONTEXT();
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        const size_t bytes = words * sizeof(uint64_t);
        BitmapDeleter deleter {bytes, memory.limiter_mem_tracker_sptr()};
        // Reserve the bitmap and room for a full fixed-width output column atomically.
        // Different runtime filters can build their indexes against the same query limiter.
        const size_t output_bytes = PaddedPODArray<Key>::allocated_bytes_for_elements(rows);
        const size_t required_bytes = bytes + output_bytes;
        const auto previous_reservation = memory.reserved_mem();
        if (typed) {
            if (!memory.try_reserve(bytes).ok()) {
                return {};
            }
        } else if (previous_reservation == 0) {
            if (!memory.try_reserve(required_bytes).ok()) {
                return {};
            }
        } else if (memory.reserved_mem() < required_bytes) {
            return {};
        }
        Defer release_unused_reservation([&] {
            // A failed allocation returns the bytes to this thread, not to the query.
            memory.shrink_reserved_to(previous_reservation);
        });

        uint64_t* data;
        try {
            // The allocation consumes the existing reservation. Rechecking it would count the
            // same memory twice and could wait for GC with the bitmap mutex held.
            SCOPED_SKIP_MEMORY_CHECK();
#ifdef BE_TEST
            bool fail = false;
            TEST_SYNC_POINT_CALLBACK("RuntimeIntegerSet::allocate_bitmap", &fail);
            if (fail) {
                throw Exception(ErrorCode::MEM_ALLOC_FAILED, "injected bitmap allocation failure");
            }
#endif
            data = static_cast<uint64_t*>(Allocator<true>().alloc(bytes));
        } catch (const Exception& e) {
            if (e.code() != ErrorCode::MEM_ALLOC_FAILED) {
                throw;
            }
            return {};
        }
        Bitmap result {.base = static_cast<UnsignedKey>(min),
                       .span = static_cast<uint32_t>(span),
                       .words = {data, std::move(deleter)}};
        this->any_match_raw(Type, [&](const char* bytes, size_t) {
            UnsignedKey key;
            std::memcpy(&key, bytes, sizeof(key));
            const UnsignedKey offset = key - result.base;
            result.words[offset >> 6] |= uint64_t {1} << (offset & 63);
            return false;
        });
        return result;
    }

    struct Digest {
        uint64_t seed;
        uint64_t value;
        bool has_null;
    };
    std::mutex _digest_mutex;
    std::array<Digest, 2> _digests {};
    size_t _digest_count = 0;
    mutable std::mutex _bitmap_mutex;
    mutable std::atomic<size_t> _short_probe_rows {0};
    mutable std::atomic<size_t> _typed_probe_rows {0};
    mutable std::atomic<bool> _bitmap_ready {false};
    mutable std::atomic<bool> _typed_rejected {false};
    mutable Bitmap _bitmap;
};

using RuntimeInt32Set = RuntimeIntegerSet<TYPE_INT>;
using RuntimeInt64Set = RuntimeIntegerSet<TYPE_BIGINT>;

} // namespace doris
