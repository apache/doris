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

#include <cstring>
#include <limits>
#include <mutex>
#include <new>

#include "core/column/column_string.h"
#include "core/custom_allocator.h"
#include "exec/operator/compact_count_replay.h"
#include "exec/operator/count_topk_histogram.h"

namespace doris {

struct CompactCountReplay::State {
    using Histogram = CountTopKHistogram<CustomStdAllocator>;
    // Headers grow forwards, payload backwards. Replay can skip lost bins
    // without reading their strings or following a pointer for each row.
    struct Header {
        uint32_t hash;
        uint16_t length;
        uint16_t count;
    };
    static_assert(sizeof(Header) == 8);
    static constexpr size_t PAGE_SIZE = 64 * 1024;
    static constexpr size_t PAD = 16; // readable suffix for BucketedStringKey
    struct Page {
        explicit Page(size_t capacity)
                : data(make_unique_buffer<uint8_t>(capacity)), end(capacity - PAD), tail(end) {}
        DorisUniqueBufferPtr<uint8_t> data;
        size_t end;
        size_t tail;
        size_t head = 0;
    };
    struct Bucket {
        DorisVector<Page> pages;
        uint64_t rows = 0;
    };
    // One recent key per 16-bit bin. Evicting a cache entry never loses
    // counts: a later occurrence simply starts another exact record.
    struct Recent {
        BucketedStringKey key;
        Header* header = nullptr;
    };
    struct Writer {
        explicit Writer(size_t n) : buckets(n), recent(Histogram::BINS) {}
        DorisVector<Bucket> buckets;
        DorisVector<Recent> recent;
        std::unique_ptr<Histogram> histogram = std::make_unique<Histogram>();
        Staged staged;
    };

    State(int tasks, int buckets, uint32_t limit) : active(buckets), k(limit) {
        for (int i = 0; i < tasks; ++i) {
            writers.emplace_back(std::make_unique<Writer>(buckets));
        }
    }
    size_t bucket_for(uint16_t bin) const { return (size_t(bin) * active.size()) >> 16; }

    DorisVector<std::unique_ptr<Writer>> writers;
    DorisVector<uint8_t> active;
    uint32_t k;
    std::mutex lock;
    size_t completed = 0;
    CountTopKBounds<CustomStdAllocator> bounds;
};

CompactCountReplay::CompactCountReplay(int tasks, int buckets, uint32_t k)
        : _state(std::make_unique<State>(tasks, buckets, k)) {}
CompactCountReplay::~CompactCountReplay() = default;

CompactCountReplay::Staged CompactCountReplay::append(int task, const IColumn& input,
                                                      uint32_t rows) {
    auto& w = *_state->writers[task];
    const auto& column = assert_cast<const ColumnString&>(input);
    const auto& ends = column.get_offsets();
    const auto* chars = column.get_chars().data();
    for (uint32_t i = 0; i < rows; ++i) {
        const auto begin = ends[static_cast<ssize_t>(i) - 1];
        BucketedStringKey key(chars + begin, ends[i] - begin);
        const auto bin = static_cast<uint16_t>(key.hash);
        w.histogram->add(bin, {key.data, key.size});
        auto& bucket = w.buckets[_state->bucket_for(bin)];
        ++bucket.rows;
        auto& last = w.recent[bin];
        if (last.header && key == last.key && last.header->count < UINT16_MAX) {
            ++last.header->count;
            continue;
        }
        const size_t need = sizeof(State::Header) + static_cast<size_t>(key.size);
        auto& pages = bucket.pages;
        if (pages.empty() || pages.back().tail - pages.back().head < need) {
            // Oversize strings occupy one dedicated page. The page end
            // recovers the true length even when length exceeds 16 bits.
            const auto capacity = std::max(State::PAGE_SIZE, need + State::PAD);
            pages.emplace_back(capacity);
            w.staged.bytes += capacity;
        }
        auto& page = pages.back();
        page.tail -= key.size;
        auto* dst = page.data.get() + page.tail;
        if (key.size) {
            std::memcpy(dst, key.data, key.size);
        }
        last.header = new (page.data.get() + page.head) State::Header {
                .hash = key.hash,
                .length = static_cast<uint16_t>(std::min<uint32_t>(key.size, UINT16_MAX)),
                .count = 1};
        page.head += sizeof(State::Header);
        key.data = reinterpret_cast<const char*>(dst);
        last.key = key;
        ++w.staged.records;
    }
    return w.staged;
}

uint64_t CompactCountReplay::finish(int task) {
    auto& ss = *_state;
    auto& w = *ss.writers[task];
    DorisVector<State::Recent>().swap(w.recent);
    std::lock_guard guard(ss.lock);
    ss.bounds.merge(std::move(*w.histogram));
    w.histogram.reset();
    if (++ss.completed != ss.writers.size()) {
        return 0;
    }
    // Published by the sink's existing num_sinks_finished release. No
    // source can enter replay until every histogram has been merged.
    const auto cutoff = ss.bounds.finish(ss.k);
    for (size_t i = 0; i < State::Histogram::BINS; ++i) {
        const auto bin = static_cast<uint16_t>(i);
        if (ss.bounds.keep(bin)) {
            ss.active[ss.bucket_for(bin)] = 1;
        }
    }
    return cutoff;
}

CompactCountReplay::Replayed CompactCountReplay::replay(int bucket,
                                                        BucketedStringHashMap& table) const {
    const auto& ss = *_state;
    Replayed stats;
    for (const auto& w : ss.writers) {
        const auto& b = w->buckets[bucket];
        stats.rows += b.rows;
        if (!ss.active[bucket]) {
            continue;
        }
        for (const auto& page : b.pages) {
            auto tail = page.end;
            for (size_t off = 0; off < page.head; off += sizeof(State::Header)) {
                State::Header h;
                std::memcpy(&h, page.data.get() + off, sizeof(h));
                const uint32_t len =
                        h.length == UINT16_MAX
                                ? static_cast<uint32_t>(page.end - sizeof(State::Header))
                                : h.length;
                tail -= len;
                if (!ss.bounds.keep(static_cast<uint16_t>(h.hash))) {
                    continue;
                }
                BucketedStringKey key;
                key.data = reinterpret_cast<const char*>(page.data.get() + tail);
                key.size = len;
                key.hash = h.hash;
                BucketedStringHashMap::LookupResult it;
                bool inserted = false;
                // The table mixes the cached string hash before probing and on rehash.
                table.emplace(key, it, inserted);
                auto& mapped = *::lookup_result_get_mapped(it);
                auto count = inserted ? uint64_t {0} : reinterpret_cast<uint64_t>(mapped);
                mapped = reinterpret_cast<AggregateDataPtr>(count + h.count);
                stats.kept += h.count;
            }
            DCHECK_EQ(tail, page.tail);
        }
    }
    return stats;
}

void CompactCountReplay::release(int bucket) {
    for (auto& w : _state->writers) {
        DorisVector<State::Page>().swap(w->buckets[bucket].pages);
    }
}

} // namespace doris
