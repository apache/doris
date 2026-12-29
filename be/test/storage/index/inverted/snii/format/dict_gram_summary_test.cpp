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

#include "storage/index/inverted/snii/format/dict_gram_summary.h"

#include <gtest/gtest.h>
#ifdef ADDRESS_SANITIZER
#include <sanitizer/allocator_interface.h>
#endif

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <string_view>
#include <vector>

#include "common/status.h"
#include "storage/index/inverted/snii/encoding/byte_sink.h"

namespace doris::snii::format {
namespace {

#ifdef ADDRESS_SANITIZER
// Counts the heap bytes the calling thread allocates and frees between start() and stop(), through
// the global AddressSanitizer weak hook symbols, so allocations of other threads do not disturb the
// counts and __sanitizer_install_malloc_and_free_hooks slot counts stay untouched for other suites.
class HeapWatch {
public:
    HeapWatch() = default;
    ~HeapWatch() { stop(); }
    HeapWatch(const HeapWatch&) = delete;
    HeapWatch& operator=(const HeapWatch&) = delete;

    bool installed() const { return true; }
    // peak() restarts from the bytes held now.
    void start() {
        peak_ = live_;
        t_watch = this;
    }
    void stop() { t_watch = nullptr; }
    int64_t live() const { return live_; }
    int64_t peak() const { return peak_; }

    static void on_malloc(const volatile void* /*ptr*/, size_t size) {
        if (HeapWatch* watch = t_watch; watch != nullptr) {
            watch->live_ += static_cast<int64_t>(size);
            watch->peak_ = std::max(watch->peak_, watch->live_);
        }
    }
    static void on_free(const volatile void* ptr) {
        if (HeapWatch* watch = t_watch; watch != nullptr) {
            watch->live_ -= static_cast<int64_t>(__sanitizer_get_allocated_size(ptr));
        }
    }

private:
    static inline thread_local HeapWatch* t_watch = nullptr;
    int64_t live_ = 0;
    int64_t peak_ = 0;
};
#endif

constexpr uint32_t kSpreadBlocks = 300;

// A block of kSpreadBlocks over 6000 grams: it holds about two sevenths of them and twenty of its
// own, so the blocks add rows while runs open and close.
std::vector<uint32_t> spread_block_codes(uint32_t ordinal) {
    std::vector<uint32_t> codes;
    for (uint32_t gram = 0; gram < 6000; ++gram) {
        if ((gram * 2654435761U + ordinal * 40503U) % 7 < 2 || gram / 20 == ordinal) {
            codes.push_back(0x10000U + gram);
        }
    }
    return codes;
}

void add_block(DictGramSummaryBuilder* builder, uint32_t ordinal,
               std::initializer_list<std::string_view> keys) {
    std::vector<uint32_t> codes;
    for (std::string_view key : keys) {
        append_dict_gram_codes(key, &codes);
    }
    builder->add_block(ordinal, &codes);
}

std::vector<uint8_t> finish(const DictGramSummaryBuilder& builder) {
    ByteSink sink;
    builder.finish(&sink);
    return sink.buffer();
}

uint64_t candidates(const DictGramSummaryReader& reader, std::string_view text, bool* any) {
    std::vector<uint64_t> blocks;
    const Status status = reader.candidate_blocks(text, &blocks, any);
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(blocks.size(), (reader.n_blocks() + 63) / 64);
    return blocks.empty() ? 0 : blocks[0];
}

} // namespace

TEST(SniiDictGramSummary, GramCodesAreTheThreeBytes) {
    std::vector<uint32_t> codes;
    append_dict_gram_codes("ab", &codes);
    EXPECT_TRUE(codes.empty());
    append_dict_gram_codes("abcd", &codes);
    EXPECT_EQ(codes, (std::vector<uint32_t> {0x616263U, 0x626364U}));
    codes.clear();
    append_dict_gram_codes("\xff\xfe\xfd", &codes);
    EXPECT_EQ(codes, (std::vector<uint32_t> {0xFFFEFDU}));
}

TEST(SniiDictGramSummary, NamesTheBlocksHoldingEveryGram) {
    DictGramSummaryBuilder builder;
    add_block(&builder, 0, {"apple", "cache"});
    add_block(&builder, 1, {"cab", "zzz"});
    add_block(&builder, 2, {"cached", "error"});
    add_block(&builder, 3, {"xy"});
    add_block(&builder, 4, {"cache", "cache"});
    EXPECT_EQ(builder.n_blocks(), 5U);
    EXPECT_TRUE(builder.prunes());

    DictGramSummaryReader reader;
    const Status status = DictGramSummaryReader::open(finish(builder), &reader);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(reader.n_blocks(), 5U);

    bool any = false;
    EXPECT_EQ(candidates(reader, "cache", &any), (1U << 0) | (1U << 2) | (1U << 4));
    EXPECT_TRUE(any);
    EXPECT_EQ(candidates(reader, "cached", &any), 1U << 2);
    EXPECT_TRUE(any);
    EXPECT_EQ(candidates(reader, "error", &any), 1U << 2);
    EXPECT_EQ(candidates(reader, "zzz", &any), 1U << 1);
    EXPECT_EQ(candidates(reader, "cab", &any), 1U << 1);
    // Grams of a longer text that no single block holds together.
    EXPECT_EQ(candidates(reader, "applezzz", &any), 0U);
    EXPECT_FALSE(any);
    // A gram no key holds.
    EXPECT_EQ(candidates(reader, "qqq", &any), 0U);
    EXPECT_FALSE(any);

    std::vector<uint64_t> blocks;
    EXPECT_FALSE(reader.candidate_blocks("ca", &blocks, &any).ok());
}

TEST(SniiDictGramSummary, RunsSpanConsecutiveBlocks) {
    DictGramSummaryBuilder builder;
    for (uint32_t ordinal = 0; ordinal < 200; ++ordinal) {
        if (ordinal == 3 || ordinal == 70 || ordinal == 71) {
            add_block(&builder, ordinal, {"other"});
        } else {
            add_block(&builder, ordinal, {"running"});
        }
    }
    DictGramSummaryReader reader;
    ASSERT_TRUE(DictGramSummaryReader::open(finish(builder), &reader).ok());
    std::vector<uint64_t> blocks;
    bool any = false;
    ASSERT_TRUE(reader.candidate_blocks("run", &blocks, &any).ok());
    EXPECT_TRUE(any);
    for (uint32_t ordinal = 0; ordinal < 200; ++ordinal) {
        const bool expected = ordinal != 3 && ordinal != 70 && ordinal != 71;
        EXPECT_EQ((blocks[ordinal / 64] >> (ordinal % 64)) & 1U, expected ? 1U : 0U) << ordinal;
    }
    ASSERT_TRUE(reader.candidate_blocks("other", &blocks, &any).ok());
    EXPECT_EQ(blocks[0], 1U << 3);
    EXPECT_EQ(blocks[1], (uint64_t {1} << 6) | (uint64_t {1} << 7));
    EXPECT_EQ(blocks[2], 0U);
    EXPECT_EQ(blocks[3], 0U);
}

// The per-block set collects each gram once, grows past its first size and starts over on clear.
TEST(SniiDictGramSummary, GramSetCollectsEachGramOnce) {
    DictGramSet set;
    std::vector<uint32_t> codes;
    set.reserve(16);
    codes.reserve(16);
    collect_dict_gram_codes("cache", &set, &codes);
    collect_dict_gram_codes("cached", &set, &codes);
    collect_dict_gram_codes("ab", &set, &codes);
    std::vector<uint32_t> expected;
    append_dict_gram_codes("cached", &expected);
    EXPECT_EQ(codes, expected);
    EXPECT_EQ(set.size(), 4U);

    set.reserve(50004);
    for (uint32_t code = 0; code < 50000; ++code) {
        EXPECT_TRUE(set.insert(code * 7919U % 0xFFFFFFU)) << code;
    }
    EXPECT_EQ(set.size(), 50004U);
    EXPECT_FALSE(set.insert(7919U));
    set.clear();
    EXPECT_EQ(set.size(), 0U);
    codes.clear();
    collect_dict_gram_codes("cache", &set, &codes);
    EXPECT_EQ(codes.size(), 3U);
}

// A writer charges resident_bytes() to its memory reporter, so it must be every heap byte the
// builder holds: its rows, their lookup and their runs, as the blocks add grams and close runs.
TEST(SniiDictGramSummary, ResidentBytesAreTheHeapTheBuilderHolds) {
#ifndef ADDRESS_SANITIZER
    GTEST_SKIP() << "needs the AddressSanitizer allocator hooks";
#else
    HeapWatch heap;
    ASSERT_TRUE(heap.installed());
    DictGramSummaryBuilder builder;
    for (uint32_t ordinal = 0; ordinal < kSpreadBlocks; ++ordinal) {
        std::vector<uint32_t> codes = spread_block_codes(ordinal);
        heap.start();
        builder.add_block(ordinal, &codes);
        heap.stop();
        ASSERT_EQ(static_cast<int64_t>(builder.resident_bytes()), heap.live())
                << "after block " << ordinal;
    }
#endif
}

// A writer charges the set's growth to its memory reporter before it happens, so the set grows
// only in reserve(), to what reserved_bytes() names.
TEST(SniiDictGramSummary, GramSetGrowsOnlyWhenReserved) {
    DictGramSet set;
    EXPECT_EQ(set.resident_bytes(), 0U);
    EXPECT_FALSE(set.has_room(1));
    EXPECT_TRUE(set.has_room(0));

    const size_t bytes = set.reserved_bytes(40000);
    set.reserve(40000);
    EXPECT_EQ(set.resident_bytes(), bytes);
    EXPECT_TRUE(set.has_room(40000));
    EXPECT_EQ(set.reserved_bytes(40000), bytes);
    size_t inserted = 0;
    for (uint32_t code = 0; code < 40000; ++code) {
        inserted += set.insert(code * 7919U % 0xFFFFFFU) ? 1 : 0;
    }
    EXPECT_EQ(inserted, 40000U);
    EXPECT_EQ(set.resident_bytes(), bytes);
    EXPECT_GT(set.reserved_bytes(set.size() * 4), bytes);
}

// Collecting a term into a set and codes with room for its grams allocates nothing.
TEST(SniiDictGramSummary, CollectingIntoReservedRoomAllocatesNothing) {
    constexpr std::string_view kTerm = "a key long enough to hold a few dozen grams";
    DictGramSet set;
    std::vector<uint32_t> codes;
    set.reserve(dict_gram_count(kTerm));
    codes.reserve(dict_gram_count(kTerm));
    const size_t bytes = set.resident_bytes();
#ifdef ADDRESS_SANITIZER
    HeapWatch heap;
    ASSERT_TRUE(heap.installed());
    heap.start();
#endif
    collect_dict_gram_codes(kTerm, &set, &codes);
#ifdef ADDRESS_SANITIZER
    heap.stop();
    EXPECT_EQ(heap.peak(), 0);
#endif
    EXPECT_EQ(codes.size(), dict_gram_count(kTerm));
    EXPECT_EQ(set.resident_bytes(), bytes);
}

// A writer reserves add_block_peak_bytes() before add_block allocates, so the builder must never
// hold more than that while the block goes in, the old storage of a growing array included.
TEST(SniiDictGramSummary, AddBlockStaysWithinItsPeak) {
#ifdef ADDRESS_SANITIZER
    HeapWatch heap;
    ASSERT_TRUE(heap.installed());
#endif
    DictGramSummaryBuilder builder;
    for (uint32_t ordinal = 0; ordinal < kSpreadBlocks; ++ordinal) {
        const std::vector<uint32_t> distinct = spread_block_codes(ordinal);
        std::vector<uint32_t> codes(distinct.rbegin(), distinct.rend());
        codes.insert(codes.end(), distinct.begin(), distinct.end());
        const size_t peak = builder.add_block_peak_bytes(ordinal, &codes);
        EXPECT_EQ(codes, distinct);
#ifdef ADDRESS_SANITIZER
        heap.start();
#endif
        builder.add_block(ordinal, &codes);
#ifdef ADDRESS_SANITIZER
        heap.stop();
        ASSERT_LE(heap.peak(), static_cast<int64_t>(peak)) << "block " << ordinal;
#endif
        ASSERT_LE(builder.resident_bytes(), peak) << "block " << ordinal;
    }
    EXPECT_EQ(builder.n_grams(), 6000U);
}

TEST(SniiDictGramSummary, DoesNotPruneUniformOrSingleBlockKeys) {
    DictGramSummaryBuilder single;
    add_block(&single, 0, {"cache", "error"});
    EXPECT_FALSE(single.prunes());

    DictGramSummaryBuilder uniform;
    for (uint32_t ordinal = 0; ordinal < 8; ++ordinal) {
        add_block(&uniform, ordinal, {"deadbeef", "cafe", "feed"});
    }
    EXPECT_FALSE(uniform.prunes());

    DictGramSummaryBuilder empty;
    add_block(&empty, 0, {"ab"});
    add_block(&empty, 1, {"cd"});
    EXPECT_FALSE(empty.prunes());
}

// A writer reserves serialization_sizes() before finish(), so the section must be exactly that
// long and fit a sink reserved to it without regrowing, wherever in the sink it starts.
TEST(SniiDictGramSummary, SerializationSizesMatchTheSection) {
    DictGramSummaryBuilder builder;
    // "aaa" sits in the first and the last of 400 blocks: a two-byte gap and a run still open at
    // the end. "bbb" sits in every other block: two hundred runs, a two-byte run count.
    for (uint32_t ordinal = 0; ordinal < 400; ++ordinal) {
        std::vector<uint32_t> codes;
        append_dict_gram_codes(ordinal % 2 == 0 ? "bbb" : "ccc", &codes);
        if (ordinal == 0 || ordinal == 399) {
            append_dict_gram_codes("aaa", &codes);
        }
        builder.add_block(ordinal, &codes);
    }
    const DictGramSummarySizes sizes = builder.serialization_sizes();

    ByteSink sink;
    sink.put_u8(0x5A);
    sink.reserve(sizes.section_bytes);
    const size_t capacity = sink.buffer().capacity();
    builder.finish(&sink);
    EXPECT_EQ(sink.size(), 1 + sizes.section_bytes);
    EXPECT_EQ(sink.buffer().capacity(), capacity);

    DictGramSummaryReader reader;
    const Status status = DictGramSummaryReader::open(
            std::vector<uint8_t>(sink.buffer().begin() + 1, sink.buffer().end()), &reader);
    ASSERT_TRUE(status.ok()) << status.to_string();
    std::vector<uint64_t> blocks;
    bool any = false;
    ASSERT_TRUE(reader.candidate_blocks("aaa", &blocks, &any).ok());
    EXPECT_EQ(blocks[0], 1U);
    EXPECT_EQ(blocks[6], uint64_t {1} << 15);
    ASSERT_TRUE(reader.candidate_blocks("bbb", &blocks, &any).ok());
    EXPECT_EQ(blocks[1], 0x5555555555555555ULL);
}

TEST(SniiDictGramSummary, RejectsCorruption) {
    DictGramSummaryBuilder builder;
    add_block(&builder, 0, {"cache"});
    add_block(&builder, 1, {"error"});
    const std::vector<uint8_t> good = finish(builder);
    DictGramSummaryReader reader;
    ASSERT_TRUE(DictGramSummaryReader::open(good, &reader).ok());

    std::vector<uint8_t> flipped = good;
    flipped[flipped.size() / 2] ^= 0x5A;
    EXPECT_FALSE(DictGramSummaryReader::open(flipped, &reader).ok());

    std::vector<uint8_t> truncated(good.begin(), good.end() - 1);
    EXPECT_FALSE(DictGramSummaryReader::open(truncated, &reader).ok());

    std::vector<uint8_t> versioned = good;
    versioned[0] = kDictGramSummaryVersion + 1;
    EXPECT_FALSE(DictGramSummaryReader::open(versioned, &reader).ok());

    EXPECT_FALSE(DictGramSummaryReader::open({}, &reader).ok());
}

} // namespace doris::snii::format

#ifdef ADDRESS_SANITIZER
extern "C" {

void __sanitizer_malloc_hook(const volatile void* ptr, size_t size) {
    doris::snii::format::HeapWatch::on_malloc(ptr, size);
}

void __sanitizer_free_hook(const volatile void* ptr) {
    doris::snii::format::HeapWatch::on_free(ptr);
}

} // extern "C"
#endif
