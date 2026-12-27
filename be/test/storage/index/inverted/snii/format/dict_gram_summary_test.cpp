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
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"
#include "storage/index/inverted/snii/encoding/byte_sink.h"
#include "storage/index/inverted/snii/encoding/crc32c.h"
#include "storage/index/inverted/snii/format/dict_entry.h"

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

std::vector<DictEntry> entries_of(const std::vector<std::string>& keys) {
    std::vector<DictEntry> entries(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        entries[i].term = keys[i];
    }
    return entries;
}

// The three-byte key whose only gram is `code`.
std::string key_of(uint32_t code) {
    return {static_cast<char>(code >> 16), static_cast<char>(code >> 8), static_cast<char>(code)};
}

// A block of kSpreadBlocks over 6000 grams: it holds about two sevenths of them and twenty of its
// own, so the blocks add rows while runs open and close.
std::vector<DictEntry> spread_block(uint32_t ordinal) {
    std::vector<std::string> keys;
    for (uint32_t gram = 0; gram < 6000; ++gram) {
        if ((gram * 2654435761U + ordinal * 40503U) % 7 < 2 || gram / 20 == ordinal) {
            keys.push_back(key_of(0x10000U + gram));
        }
    }
    return entries_of(keys);
}

size_t reserve_any(size_t bytes) {
    return bytes;
}

void add_block(DictGramSummaryBuilder* builder, uint32_t ordinal,
               std::initializer_list<std::string_view> keys) {
    EXPECT_TRUE(builder->add_block(ordinal, entries_of({keys.begin(), keys.end()}), reserve_any));
}

std::vector<uint8_t> finish(const DictGramSummaryBuilder& builder) {
    ByteSink sink;
    builder.finish(&sink);
    return sink.buffer();
}

// Encodes the section as dict_gram_summary.h documents it, from the blocks that hold each gram.
std::vector<uint8_t> reference_section(const std::vector<std::vector<std::string>>& blocks) {
    std::map<uint32_t, std::set<uint32_t>> blocks_of;
    for (uint32_t ordinal = 0; ordinal < blocks.size(); ++ordinal) {
        for (const std::string& key : blocks[ordinal]) {
            std::vector<uint32_t> codes;
            append_dict_gram_codes(key, &codes);
            for (const uint32_t code : codes) {
                blocks_of[code].insert(ordinal);
            }
        }
    }
    ByteSink table;
    ByteSink rows;
    for (const auto& [code, ordinals] : blocks_of) {
        table.put_fixed32(code);
        table.put_fixed32(static_cast<uint32_t>(rows.size()));
        std::vector<std::pair<uint32_t, uint32_t>> runs;
        for (const uint32_t ordinal : ordinals) {
            if (runs.empty() || runs.back().second != ordinal) {
                runs.emplace_back(ordinal, ordinal);
            }
            ++runs.back().second;
        }
        rows.put_varint32(static_cast<uint32_t>(runs.size()));
        uint32_t previous_end = 0;
        for (const auto& [begin, end] : runs) {
            rows.put_varint32(begin - previous_end);
            rows.put_varint32(end - begin - 1);
            previous_end = end;
        }
    }
    ByteSink section;
    section.put_u8(kDictGramSummaryVersion);
    section.put_varint32(static_cast<uint32_t>(blocks.size()));
    section.put_varint32(static_cast<uint32_t>(blocks_of.size()));
    section.put_bytes(table.view());
    section.put_fixed32(static_cast<uint32_t>(rows.size()));
    section.put_bytes(rows.view());
    section.put_fixed32(crc32c(section.view()));
    return section.buffer();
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

// Keys repeat grams within a key and within a block, hold more grams than one batch, and bring in
// enough new ones for the builder to grow in the middle of a block.
TEST(SniiDictGramSummary, SectionMatchesTheReferenceEncoding) {
    uint64_t state = 0x9E3779B97F4A7C15ULL;
    const auto next = [&state](uint32_t bound) {
        state = state * 6364136223846793005ULL + 1442695040888963407ULL;
        return static_cast<uint32_t>(state >> 33) % bound;
    };
    std::vector<std::vector<std::string>> blocks(150);
    DictGramSummaryBuilder builder;
    for (uint32_t ordinal = 0; ordinal < blocks.size(); ++ordinal) {
        // Block 40 has no key long enough for a gram, and later blocks draw from more letters.
        const uint32_t letters = ordinal < 75 ? 8 : 24;
        const uint32_t n_keys = ordinal == 40 ? 0 : 1 + next(60);
        blocks[ordinal].emplace_back("ab");
        for (uint32_t i = 0; i < n_keys; ++i) {
            std::string key;
            const uint32_t length = next(20) == 0 ? 700 : 1 + next(12);
            for (uint32_t j = 0; j < length; ++j) {
                key.push_back(static_cast<char>(0xF0 + next(letters)));
            }
            blocks[ordinal].push_back(std::move(key));
        }
        ASSERT_TRUE(builder.add_block(ordinal, entries_of(blocks[ordinal]), reserve_any));
    }
    EXPECT_GT(builder.n_grams(), 5000U);
    EXPECT_EQ(finish(builder), reference_section(blocks));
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
        const std::vector<DictEntry> entries = spread_block(ordinal);
        heap.start();
        const bool added = builder.add_block(ordinal, entries, reserve_any);
        heap.stop();
        ASSERT_TRUE(added);
        ASSERT_EQ(static_cast<int64_t>(builder.resident_bytes()), heap.live())
                << "after block " << ordinal;
    }
#endif
}

// The builder must hold no more than it has reserved while a block goes in, the old storage of a
// growing array included.
TEST(SniiDictGramSummary, ReservesMemoryBeforeAllocatingIt) {
#ifdef ADDRESS_SANITIZER
    HeapWatch heap;
    ASSERT_TRUE(heap.installed());
#endif
    DictGramSummaryBuilder builder;
    size_t reserved = 0;
    const auto reserve = [&](size_t bytes) {
        EXPECT_GT(bytes, reserved);
#ifdef ADDRESS_SANITIZER
        EXPECT_LE(heap.peak(), static_cast<int64_t>(reserved));
#endif
        reserved = bytes;
        return bytes;
    };
    for (uint32_t ordinal = 0; ordinal < kSpreadBlocks; ++ordinal) {
        const std::vector<DictEntry> entries = spread_block(ordinal);
#ifdef ADDRESS_SANITIZER
        heap.start();
#endif
        const bool added = builder.add_block(ordinal, entries, reserve);
#ifdef ADDRESS_SANITIZER
        heap.stop();
        ASSERT_LE(heap.peak(), static_cast<int64_t>(reserved)) << "block " << ordinal;
#endif
        ASSERT_TRUE(added);
        ASSERT_LE(builder.resident_bytes(), reserved) << "block " << ordinal;
        reserved = builder.resident_bytes();
    }
    EXPECT_EQ(builder.n_grams(), 6000U);
}

// The rows and the table both have to grow for gram 4097.
TEST(SniiDictGramSummary, RowsGrowAfterTheOldTableIsGone) {
    std::vector<std::string> keys;
    for (uint32_t gram = 0; gram < 4097; ++gram) {
        keys.push_back(key_of(0x10000U + gram));
    }
    DictGramSummaryBuilder builder;
    size_t largest = 0;
    ASSERT_TRUE(builder.add_block(0, entries_of(keys), [&](size_t bytes) {
        largest = std::max(largest, bytes);
        return bytes;
    }));
    // The share of a compaction limited to 24 MiB.
    EXPECT_LE(largest, (size_t {24} << 20) / 64);
}

// The closed runs start at the size of the first one, so many grams with few runs stay small.
TEST(SniiDictGramSummary, ClosedRunsDoubleFromTheirFirstSize) {
    DictGramSummaryBuilder builder;
    add_block(&builder, 0, {"key"});
    const size_t empty = builder.resident_bytes();
    std::vector<size_t> sizes;
    for (uint32_t ordinal = 1; ordinal <= 44 * 200; ++ordinal) {
        const size_t before = builder.resident_bytes();
        if (ordinal % 200 == 0) {
            add_block(&builder, ordinal, {"key"});
        } else {
            add_block(&builder, ordinal, {});
        }
        if (builder.resident_bytes() != before) {
            sizes.push_back(builder.resident_bytes() - empty);
        }
    }
    // The first run takes two bytes and the others three.
    EXPECT_EQ(sizes, (std::vector<size_t> {2, 5, 10, 20, 40, 80, 160}));
}

TEST(SniiDictGramSummary, StopsWhenAReservationIsRefused) {
    // The most bytes of the summary of the spread blocks.
    size_t all_bytes = 0;
    DictGramSummaryBuilder roomy;
    for (uint32_t ordinal = 0; ordinal < kSpreadBlocks; ++ordinal) {
        ASSERT_TRUE(roomy.add_block(ordinal, spread_block(ordinal), [&](size_t bytes) {
            all_bytes = bytes;
            return bytes;
        }));
    }
    // A cap on the first row, on the growth for more rows, and on the runs that close at the end.
    for (const size_t cap : {size_t {0}, all_bytes / 2, all_bytes - 1}) {
        SCOPED_TRACE(cap);
        DictGramSummaryBuilder builder;
        const auto reserve = [cap](size_t bytes) { return bytes <= cap ? bytes : 0; };
        uint32_t ordinal = 0;
        while (ordinal < kSpreadBlocks &&
               builder.add_block(ordinal, spread_block(ordinal), reserve)) {
            ++ordinal;
        }
        EXPECT_LT(ordinal, kSpreadBlocks);
        EXPECT_LE(builder.resident_bytes(), cap);
    }
}

TEST(SniiDictGramSummary, StopsPastTheGramLimit) {
    std::vector<std::string> keys;
    for (uint32_t code = 0; code < kDictGramSummaryMaxGrams; ++code) {
        keys.push_back(key_of(code * 101));
    }
    DictGramSummaryBuilder builder;
    ASSERT_TRUE(builder.add_block(0, entries_of(keys), reserve_any));
    EXPECT_EQ(builder.n_grams(), kDictGramSummaryMaxGrams);
    const size_t bytes = builder.resident_bytes();
    // Grams it has still go in, one more does not.
    ASSERT_TRUE(builder.add_block(1, entries_of({keys.front(), keys.back()}), reserve_any));
    EXPECT_FALSE(builder.add_block(2, entries_of({key_of(1)}), reserve_any));
    EXPECT_EQ(builder.n_grams(), kDictGramSummaryMaxGrams);
    EXPECT_EQ(builder.resident_bytes(), bytes);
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
        std::vector<std::string> keys {ordinal % 2 == 0 ? "bbb" : "ccc"};
        if (ordinal == 0 || ordinal == 399) {
            keys.emplace_back("aaa");
        }
        ASSERT_TRUE(builder.add_block(ordinal, entries_of(keys), reserve_any));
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
