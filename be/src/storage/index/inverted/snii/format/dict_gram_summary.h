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

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "common/status.h"
#include "storage/index/inverted/snii/format/dict_entry.h"

namespace doris::snii {
class ByteSink;
} // namespace doris::snii

namespace doris::snii::format {

// DICT gram summary: for every 3-byte window (gram) of a term key, the DICT blocks whose keys
// hold it. A wildcard or regexp expansion that must find a literal of three bytes or more in
// every term it keeps visits only the blocks that hold all of the literal's grams; a tokenized
// dictionary of log text keeps about one block in a hundred for a word-sized literal, so the
// walk neither fetches, decompresses nor scans the rest.
//
// The section is gram-major so a query reads the rows of its own grams and nothing else:
//   [u8 version = kDictGramSummaryVersion]
//   [varint32 n_blocks][varint32 n_grams]
//   [n_grams x (fixed32 gram, fixed32 row_offset)]   # ascending gram; offset within the rows
//   [fixed32 rows_length]
//   [rows]                                           # one row per gram, in table order
//   [fixed32 crc32c]                                 # over every byte before it
// A row lists the block ordinals holding the gram as runs of consecutive ordinals:
//   varint32 n_runs, then per run varint32 gap (first ordinal minus the end of the previous
//   run, which starts at 0) and varint32 length - 1.
// A gram is coded as its three bytes, first byte highest, so grams of any byte string sort
// and compare without an alphabet. A reader that does not know the version walks the whole
// dictionary, as without a section.

inline constexpr size_t kDictGramBytes = 3;
inline constexpr uint8_t kDictGramSummaryVersion = 1;
// A summary larger than this share of the DICT region is not written: keys without literal
// structure (random ids, ideographic pairs) spread over about as many grams as keys, so their
// summary would cost as much as the dictionary it lets a walk skip. A tokenized text
// dictionary stays around a twentieth; a small one with few keys per gram may reach a third.
inline constexpr uint64_t kDictGramSummaryMaxDictPercent = 50;
// More distinct grams than this means keys without literal structure: collection stops and no
// summary is written, so the dictionary build does not pay for a section it would drop.
inline constexpr size_t kDictGramSummaryMaxGrams = size_t {1} << 17;

inline uint32_t dict_gram_code(const uint8_t* bytes) {
    return (static_cast<uint32_t>(bytes[0]) << 16) | (static_cast<uint32_t>(bytes[1]) << 8) |
           static_cast<uint32_t>(bytes[2]);
}

// Appends the code of every gram of `term`, in order and with repeats, to *out.
void append_dict_gram_codes(std::string_view term, std::vector<uint32_t>* out);

// The number of grams of `term`, repeats included.
inline size_t dict_gram_count(std::string_view term) {
    return term.size() < kDictGramBytes ? 0 : term.size() - kDictGramBytes + 1;
}

// The bytes DictGramSummaryBuilder::finish() appends, and the scratch it allocates meanwhile.
struct DictGramSummarySizes {
    size_t section_bytes = 0;
    size_t scratch_bytes = 0;
};

// Collects the grams of DICT blocks in ascending ordinal order and serializes the section.
class DictGramSummaryBuilder {
public:
    // Asks for `bytes` heap bytes in all. Returns how many the builder may hold, at least `bytes`,
    // or 0 to refuse.
    using ReserveBytes = std::function<size_t(size_t bytes)>;

    // Adds block `ordinal` (one more than the previous call's, the first is 0) with the keys of its
    // entries. Memory is reserved before it is allocated, and the builder keeps only
    // resident_bytes() of it afterwards. Returns false when `reserve` refuses, or when the keys
    // hold more than kDictGramSummaryMaxGrams grams; the builder is of no use then.
    bool add_block(uint32_t ordinal, std::span<const DictEntry> entries,
                   const ReserveBytes& reserve);

    uint32_t n_blocks() const { return n_blocks_; }
    size_t n_grams() const { return n_rows_; }

    // False when the section could not skip blocks: at most one block, or keys so uniform
    // (hexadecimal ids) that most grams sit in most blocks. Such a section is not written.
    bool prunes() const;

    // Heap bytes held by the builder, for the writer's memory accounting.
    size_t resident_bytes() const {
        return n_row_chunks_ * sizeof(RowChunk) + slots_.capacity() * sizeof(uint64_t) +
               in_block_.capacity() * sizeof(uint64_t) + runs_capacity_;
    }

    // What finish() appends and allocates, so a writer can reserve both before calling it.
    DictGramSummarySizes serialization_sizes() const;

    // Appends the section to `sink`. Besides the sink, it allocates only the gram order of
    // serialization_sizes().scratch_bytes.
    void finish(ByteSink* sink) const;

private:
    // The runs of consecutive blocks that hold a gram.
    struct Row {
        // The open run: the last block that holds the gram, and those right before it.
        uint32_t run_start = 0;
        uint32_t run_end = 0;
        uint32_t prev_run_end = 0; // end of the last closed run
        uint32_t n_closed_runs = 0;
        std::vector<uint8_t> closed_runs; // encoded
    };
    static constexpr size_t kRowsPerChunk = 1024;
    using RowChunk = std::array<Row, kRowsPerChunk>;
    static_assert(kDictGramSummaryMaxGrams % kRowsPerChunk == 0);

    Row& row_at(size_t index) {
        return (*row_chunks_[index / kRowsPerChunk])[index % kRowsPerChunk];
    }
    const Row& row_at(size_t index) const {
        return (*row_chunks_[index / kRowsPerChunk])[index % kRowsPerChunk];
    }
    // The slot of `code`, or the free slot it would take. slots_ must not be empty.
    size_t find_slot(uint32_t code) const;
    // Adds grams of the last block, in any order and with repeats. False as for add_block().
    bool add_codes(std::span<const uint32_t> codes, const ReserveBytes& reserve);
    // Reserves heap bytes the builder needs in all. False when `reserve` refuses them.
    bool reserve_bytes(size_t bytes, const ReserveBytes& reserve);
    // Makes room for one more row.
    bool reserve_row(const ReserveBytes& reserve);
    bool grow_slots(const ReserveBytes& reserve);
    // Makes room for the open run of `row` among its closed runs.
    bool reserve_closed_run(Row* row, const ReserveBytes& reserve);
    static void close_run(Row* row);
    // Bytes the open run of `row` takes when encoded.
    static size_t open_run_bytes(const Row& row);
    static size_t encoded_row_bytes(const Row& row);
    static void encode_row(const Row& row, ByteSink* sink);

    // One row per gram, in the order the grams first appeared. Chunks keep rows in place as their
    // number grows.
    std::array<std::unique_ptr<RowChunk>, kDictGramSummaryMaxGrams / kRowsPerChunk> row_chunks_;
    size_t n_row_chunks_ = 0;
    size_t n_rows_ = 0;
    // Open addressing by gram code: the code in the high half and its row index plus one in the
    // low half, 0 for a free slot.
    std::vector<uint64_t> slots_;
    // One bit per row, set when the last block holds the gram, so that a gram the block repeats is
    // passed over without a look at its row.
    std::vector<uint64_t> in_block_;
    // Bytes allocated for the closed runs of all rows.
    size_t runs_capacity_ = 0;
    // Heap bytes reserved so far.
    size_t reserved_bytes_ = 0;
    uint32_t n_blocks_ = 0;
    // The (gram, block) pairs recorded.
    uint64_t incidences_ = 0;
};

// Reads a section and answers which blocks can hold every gram of a text.
class DictGramSummaryReader {
public:
    // Takes the section bytes; verifies the crc and the table. Corruption -> kCorruption.
    static Status open(std::vector<uint8_t> section, DictGramSummaryReader* out);

    uint32_t n_blocks() const { return n_blocks_; }

    // Sets the bit of every block that holds all grams of `text` (at least kDictGramBytes long)
    // in *blocks, sized to n_blocks() bits in 64-bit words. *any is false when some gram is in
    // no block at all, so no term of the dictionary can hold the text.
    Status candidate_blocks(std::string_view text, std::vector<uint64_t>* blocks, bool* any) const;

private:
    // Decodes the row of the gram at table `index` into *blocks, sized to n_blocks() bits and
    // otherwise cleared.
    Status decode_row(size_t index, std::vector<uint64_t>* blocks) const;
    bool find_gram(uint32_t gram, size_t* index) const;

    std::vector<uint8_t> section_;
    uint32_t n_blocks_ = 0;
    uint32_t n_grams_ = 0;
    size_t table_offset_ = 0;
    size_t rows_offset_ = 0;
    uint32_t rows_length_ = 0;
};

} // namespace doris::snii::format
