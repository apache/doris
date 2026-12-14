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
#include <mutex>
#include <type_traits>
#include <vector>

#include "common/exception.h"
#include "core/allocator.h"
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
        _bitmap = Bitmap {};
        Base::clear();
    }

    void find_batch_raw_fixed(
            const uint8_t* values, size_t rows, size_t value_width,
            uint8_t* matches) const override { // NOLINT(readability-non-const-parameter)
        const auto keys = this->size();
        if (rows == 0 || value_width != sizeof(Key) || keys < 64) {
            Base::find_batch_raw_fixed(values, rows, value_width, matches);
            return;
        }
        if (!_bitmap_ready.load(std::memory_order_acquire)) {
            // Small first probes should not pay to build an optional index.
            if (rows < keys) {
                Base::find_batch_raw_fixed(values, rows, value_width, matches);
                return;
            }
            _prepare_bitmap();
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
            _bitmap_ready.store(false, std::memory_order_relaxed);
        }
    }

    void _prepare_bitmap() const {
        std::lock_guard lock(_bitmap_mutex);
        if (!_bitmap_ready.load(std::memory_order_relaxed)) {
            _bitmap = _build_bitmap();
            // Cache rejected spans too, so sparse build keys never trigger a second traversal.
            _bitmap_ready.store(true, std::memory_order_release);
        }
    }

    Bitmap _build_bitmap() const {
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
        constexpr uint32_t max_span = Type == TYPE_INT ? 1U << 20 : 1U << 23;
        const auto distance = static_cast<UnsignedKey>(max) - static_cast<UnsignedKey>(min);
        if (distance >= max_span) {
            return {};
        }
        const auto span = static_cast<uint32_t>(distance) + 1;
        constexpr uint64_t max_words_per_key = 8;
        const uint64_t words = (span + 63) / 64;
        if (words > static_cast<uint64_t>(this->size()) * max_words_per_key) {
            return {};
        }

        SCOPED_INIT_THREAD_CONTEXT();
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        const size_t bytes = words * sizeof(uint64_t);
        BitmapDeleter deleter {bytes, memory.limiter_mem_tracker_sptr()};
        // Bitmap allocations fit below the usual accounting batch size, but their charge must
        // be visible to later scanners and checked allocations while the shared bitmap is live.
        memory.flush_untracked_mem();
        // The hash set already answers this probe when the query cannot afford the optional index.
        if (!deleter.tracker->check_limit(bytes).ok()) {
            return {};
        }
        uint64_t* data;
        try {
            const bool wait_gc = memory.wait_gc();
            // A hash probe can proceed under pressure. Preserve the scanner's GC wait for
            // required allocations and never wait for it while holding the bitmap mutex.
            memory.disable_wait_gc();
            ++enable_thread_catch_bad_alloc;
            Defer restore_alloc_check {[&] {
                --enable_thread_catch_bad_alloc;
                if (wait_gc) {
                    memory.enable_wait_gc();
                }
            }};
            data = static_cast<uint64_t*>(Allocator<true>().alloc(bytes));
        } catch (const Exception& e) {
            // Other scanners can consume the available headroom after our initial check.
            if (e.code() != ErrorCode::MEM_ALLOC_FAILED) {
                throw;
            }
            return {};
        }
        Bitmap result {.base = static_cast<UnsignedKey>(min),
                       .span = static_cast<uint32_t>(span),
                       .words = {data, std::move(deleter)}};
        memory.flush_untracked_mem();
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
    mutable std::atomic<bool> _bitmap_ready {false};
    mutable Bitmap _bitmap;
};

using RuntimeInt32Set = RuntimeIntegerSet<TYPE_INT>;
using RuntimeInt64Set = RuntimeIntegerSet<TYPE_BIGINT>;

} // namespace doris
