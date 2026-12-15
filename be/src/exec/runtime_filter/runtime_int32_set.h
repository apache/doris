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
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <type_traits>
#include <utility>

#include "common/exception.h"
#include "core/allocator.h"
#include "core/pod_array.h"
#include "exprs/hybrid_set.h"
#include "runtime/thread_context.h"

namespace doris {

// Retain the ordinary hash set for serialization, merges, and other predicate paths. Only raw
// signed integer probes can use the additional exact bitmap because their values need no type conversion.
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
        _invalidate_bitmap();
        Base::insert(data);
    }

    void insert_range_from(const ColumnPtr& column, size_t start, size_t end) override {
        _invalidate_bitmap();
        Base::insert_range_from(column, start, end);
    }

    void clear() override {
        _invalidate_bitmap();
        _short_probe_rows.store(0, std::memory_order_relaxed);
        Base::clear();
    }

    void find_batch_raw_fixed(
            const uint8_t* values, size_t rows, size_t value_width,
            uint8_t* matches) const override { // NOLINT(readability-non-const-parameter)
        const size_t keys = this->size();
        if (rows == 0 || value_width != sizeof(Key) || keys < 64) {
            Base::find_batch_raw_fixed(values, rows, value_width, matches);
            return;
        }
        if (!_bitmap_ready.load(std::memory_order_acquire)) {
            // Selective readers probe several small spans. Count their rows together so that
            // fragmentation cannot leave a frequently used set on the hash path for the whole scan.
            // One full 4096-row batch also qualifies when the build set is larger than a batch.
            // The relaxed counter only selects a build attempt. _bitmap_ready publishes the data.
            const size_t build_after_rows = std::min<size_t>(keys, 4096);
            const bool short_probe = rows < build_after_rows;
            if (short_probe) {
                // Only the span crossing the threshold gets an early attempt. After a transient
                // refusal, later short probes stay on the hash path without taking the mutex.
                const size_t previous =
                        _short_probe_rows.load(std::memory_order_relaxed) >= build_after_rows
                                ? build_after_rows
                                : _short_probe_rows.fetch_add(rows, std::memory_order_relaxed);
                if (previous >= build_after_rows || previous + rows < build_after_rows) {
                    Base::find_batch_raw_fixed(values, rows, value_width, matches);
                    return;
                }
            }
            if (!_prepare_bitmap(rows, short_probe)) {
                Base::find_batch_raw_fixed(values, rows, value_width, matches);
                return;
            }
        }
        if (!_bitmap.words) {
            Base::find_batch_raw_fixed(values, rows, value_width, matches);
            return;
        }
        const auto* words = _bitmap.words.get();
        const auto base = _bitmap.base;
        const auto span = _bitmap.span;
        for (size_t row = 0; row < rows; ++row) {
            UnsignedKey key;
            std::memcpy(&key, values + row * sizeof(key), sizeof(key));
            const UnsignedKey offset = key - base;
            const bool found = offset < span && ((words[offset >> 6] >> (offset & 63)) & 1U);
            matches[row] &= found ? 1 : 0;
        }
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
        UnsignedKey base = 0;
        uint32_t span = 0;
        std::unique_ptr<uint64_t[], BitmapDeleter> words {nullptr, BitmapDeleter {}};
    };

    void _invalidate_bitmap() {
        // As with the hash set, inserts and clear require exclusive access. Published runtime
        // filters can be probed by multiple scanners, so lazy bitmap construction is synchronized.
        if (_bitmap_ready.load(std::memory_order_relaxed)) {
            _bitmap = Bitmap {};
            _bitmap_ready.store(false, std::memory_order_relaxed);
        }
    }

    bool _prepare_bitmap(size_t rows, bool short_probe) const {
        std::lock_guard lock(_bitmap_mutex);
        if (!_bitmap_ready.load(std::memory_order_relaxed)) {
            // Parquet appends multiple spans to one projected column. The set sees only this
            // span, so bound early admission by the scheduler's uint16_t selection limit,
            // including a possible null map. The unused reservation is released immediately.
            constexpr size_t max_batch = std::numeric_limits<uint16_t>::max();
            const size_t output_bytes =
                    short_probe ? PaddedPODArray<Key>::allocated_bytes_for_elements(max_batch) +
                                          PaddedPODArray<uint8_t>::allocated_bytes_for_elements(
                                                  max_batch)
                                : PaddedPODArray<Key>::allocated_bytes_for_elements(rows);
            auto bitmap = _build_bitmap(output_bytes);
            if (!bitmap && short_probe) {
                // Do not publish a transient failure. A full probe may try once more. This
                // caller must use the hash set without reading a concurrently rebuilt bitmap.
                return false;
            }
            _bitmap = std::move(bitmap).value_or(Bitmap {});
            _bitmap_ready.store(true, std::memory_order_release);
        }
        return true;
    }

    // An empty Bitmap caches an unsuitable key distribution. Only allocation or reservation
    // failures return nullopt, since those can change without mutating the set.
    std::optional<Bitmap> _build_bitmap(size_t output_bytes) const {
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
            return Bitmap {};
        }
        const auto span = static_cast<uint32_t>(distance) + 1;
        // A compact INT domain can fit in a bounded bitmap even with relatively few hits.
        // Amortize the extra bytes over large sets and keep the tighter budget for smaller sets.
        const size_t key_count = this->size();
        const uint64_t max_words_per_key = Type == TYPE_INT && key_count >= 512 ? 32 : 8;
        const uint64_t words = (span + 63) / 64;
        if (words > key_count * max_words_per_key) {
            return Bitmap {};
        }

        SCOPED_INIT_THREAD_CONTEXT();
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        const size_t bytes = words * sizeof(uint64_t);
        BitmapDeleter deleter {bytes, memory.limiter_mem_tracker_sptr()};
        // Reserve the bitmap and room for a full fixed-width output column atomically.
        // Different runtime filters can build their indexes against the same query limiter.
        const size_t required_bytes = bytes + output_bytes;
        const bool reserve_here = memory.reserved_mem() == 0;
        if (reserve_here) {
            if (!memory.try_reserve(required_bytes).ok()) {
                return std::nullopt;
            }
        } else if (memory.reserved_mem() < required_bytes) {
            return std::nullopt;
        }
        Defer release_unused_reservation([&] {
            if (reserve_here) {
                memory.shrink_reserved();
            }
        });

        uint64_t* data;
        try {
            // The allocation consumes the existing reservation. Rechecking it would count the
            // same memory twice and could wait for GC with the bitmap mutex held.
            SCOPED_SKIP_MEMORY_CHECK();
            data = static_cast<uint64_t*>(Allocator<true>().alloc(bytes));
        } catch (const Exception& e) {
            if (e.code() != ErrorCode::MEM_ALLOC_FAILED) {
                throw;
            }
            return std::nullopt;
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

    mutable std::mutex _bitmap_mutex;
    mutable std::atomic<size_t> _short_probe_rows {0};
    mutable std::atomic<bool> _bitmap_ready {false};
    mutable Bitmap _bitmap;
};

using RuntimeInt32Set = RuntimeIntegerSet<TYPE_INT>;
using RuntimeInt64Set = RuntimeIntegerSet<TYPE_BIGINT>;

} // namespace doris
