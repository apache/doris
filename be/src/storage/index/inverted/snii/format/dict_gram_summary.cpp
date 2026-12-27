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

#include <algorithm>
#include <utility>

#include "common/check.h"
#include "storage/index/inverted/snii/encoding/byte_sink.h"
#include "storage/index/inverted/snii/encoding/byte_source.h"
#include "storage/index/inverted/snii/encoding/crc32c.h"

namespace doris::snii::format {

namespace {

constexpr size_t kTableEntryBytes = 2 * sizeof(uint32_t);
constexpr size_t kCrcBytes = sizeof(uint32_t);
constexpr size_t kMinSlots = size_t {1} << 11;
// Grams go into the summary in batches, so that the memory they need can be fetched ahead.
constexpr size_t kGramBatch = 256;
constexpr size_t kPrefetchDistance = 8;

// Fibonacci hashing: the slot counts are powers of two, so the top bits of the product spread the
// codes, which differ mostly in their low bytes, over the table.
size_t gram_slot(uint32_t code) {
    return static_cast<size_t>((static_cast<uint64_t>(code) * 0x9E3779B97F4A7C15ULL) >> 40);
}

Status corrupted(const char* what) {
    return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
            std::string("dict gram summary: ") + what);
}

void put_varint32(std::vector<uint8_t>* out, uint32_t value) {
    while (value >= 0x80) {
        out->push_back(static_cast<uint8_t>(value | 0x80));
        value >>= 7;
    }
    out->push_back(static_cast<uint8_t>(value));
}

size_t varint32_bytes(uint32_t value) {
    size_t bytes = 1;
    for (; value >= 0x80; value >>= 7) {
        ++bytes;
    }
    return bytes;
}

// Little-endian, as ByteSink::put_fixed32 writes it; the bounds were checked at open.
uint32_t read_fixed32(const uint8_t* bytes) {
    return static_cast<uint32_t>(bytes[0]) | (static_cast<uint32_t>(bytes[1]) << 8) |
           (static_cast<uint32_t>(bytes[2]) << 16) | (static_cast<uint32_t>(bytes[3]) << 24);
}

} // namespace

void append_dict_gram_codes(std::string_view term, std::vector<uint32_t>* out) {
    if (term.size() < kDictGramBytes) {
        return;
    }
    const auto* bytes = reinterpret_cast<const uint8_t*>(term.data());
    for (size_t i = 0; i + kDictGramBytes <= term.size(); ++i) {
        out->push_back(dict_gram_code(bytes + i));
    }
}

size_t DictGramSummaryBuilder::find_slot(uint32_t code) const {
    const size_t mask = slots_.size() - 1;
    size_t slot = gram_slot(code) & mask;
    while (slots_[slot] != 0 && slots_[slot] >> 32 != code) {
        slot = (slot + 1) & mask;
    }
    return slot;
}

bool DictGramSummaryBuilder::reserve_bytes(size_t bytes, const ReserveBytes& reserve) {
    if (bytes > reserved_bytes_) {
        reserved_bytes_ = reserve(bytes);
    }
    return bytes <= reserved_bytes_;
}

bool DictGramSummaryBuilder::reserve_row(const ReserveBytes& reserve) {
    // The table grows first, so its old slots are gone when the rows grow.
    if ((n_rows_ + 1) * 2 > slots_.size() && !grow_slots(reserve)) {
        return false;
    }
    if (n_rows_ < n_row_chunks_ * kRowsPerChunk) {
        return true;
    }
    if (!reserve_bytes(resident_bytes() + sizeof(RowChunk), reserve)) {
        return false;
    }
    row_chunks_[n_row_chunks_++] = std::make_unique<RowChunk>();
    return true;
}

bool DictGramSummaryBuilder::grow_slots(const ReserveBytes& reserve) {
    // At most half of the slots are taken, so that many rows need a bit.
    const size_t n_slots = std::max(kMinSlots, slots_.size() * 2);
    const size_t n_words = n_slots / 2 / 64;
    // The old slots stay until the new ones are filled.
    if (!reserve_bytes(resident_bytes() + (n_slots + n_words) * sizeof(uint64_t), reserve)) {
        return false;
    }
    std::vector<uint64_t> old_slots(n_slots, 0);
    old_slots.swap(slots_);
    for (const uint64_t entry : old_slots) {
        if (entry != 0) {
            slots_[find_slot(static_cast<uint32_t>(entry >> 32))] = entry;
        }
    }
    std::vector<uint64_t> in_block(n_words, 0);
    std::ranges::copy(in_block_, in_block.begin());
    in_block_.swap(in_block);
    return true;
}

size_t DictGramSummaryBuilder::open_run_bytes(const Row& row) {
    return varint32_bytes(row.run_start - row.prev_run_end) +
           varint32_bytes(row.run_end - row.run_start - 1);
}

bool DictGramSummaryBuilder::reserve_closed_run(Row* row, const ReserveBytes& reserve) {
    const size_t capacity = row->closed_runs.capacity();
    const size_t size = row->closed_runs.size() + open_run_bytes(*row);
    if (size <= capacity) {
        return true;
    }
    const size_t grown = std::max(size, capacity * 2);
    // The old bytes stay until they are moved.
    if (!reserve_bytes(resident_bytes() + grown, reserve)) {
        return false;
    }
    row->closed_runs.reserve(grown);
    runs_capacity_ += row->closed_runs.capacity() - capacity;
    return true;
}

void DictGramSummaryBuilder::close_run(Row* row) {
    put_varint32(&row->closed_runs, row->run_start - row->prev_run_end);
    put_varint32(&row->closed_runs, row->run_end - row->run_start - 1);
    row->prev_run_end = row->run_end;
    ++row->n_closed_runs;
}

bool DictGramSummaryBuilder::add_block(uint32_t ordinal, std::span<const DictEntry> entries,
                                       const ReserveBytes& reserve) {
    DORIS_CHECK_EQ(ordinal, n_blocks_);
    n_blocks_ = ordinal + 1;
    std::ranges::fill(in_block_, 0);
    std::array<uint32_t, kGramBatch> codes;
    size_t n_codes = 0;
    for (const DictEntry& entry : entries) {
        const size_t n_grams = dict_gram_count(entry.term);
        const auto* bytes = reinterpret_cast<const uint8_t*>(entry.term.data());
        for (size_t i = 0; i < n_grams; ++i) {
            codes[n_codes++] = dict_gram_code(bytes + i);
            if (n_codes == codes.size()) {
                if (!add_codes(codes, reserve)) {
                    return false;
                }
                n_codes = 0;
            }
        }
    }
    if (!add_codes(std::span(codes).first(n_codes), reserve)) {
        return false;
    }
    reserved_bytes_ = resident_bytes();
    return true;
}

bool DictGramSummaryBuilder::add_codes(std::span<const uint32_t> codes,
                                       const ReserveBytes& reserve) {
    if (codes.empty()) {
        return true;
    }
    if (slots_.empty() && !reserve_row(reserve)) {
        return false;
    }
    const uint32_t ordinal = n_blocks_ - 1;
    // The rows of the grams that are new to the block.
    std::array<uint32_t, kGramBatch> rows;
    size_t n_rows = 0;
    for (size_t i = 0; i < codes.size(); ++i) {
        if (i + kPrefetchDistance < codes.size()) {
            __builtin_prefetch(
                    &slots_[gram_slot(codes[i + kPrefetchDistance]) & (slots_.size() - 1)]);
        }
        uint64_t entry = slots_[find_slot(codes[i])];
        if (entry == 0) {
            if (n_rows_ == kDictGramSummaryMaxGrams || !reserve_row(reserve)) {
                return false;
            }
            // The open run starts empty at this block and is extended below.
            row_at(n_rows_).run_start = ordinal;
            row_at(n_rows_).run_end = ordinal;
            entry = (static_cast<uint64_t>(codes[i]) << 32) | ++n_rows_;
            slots_[find_slot(codes[i])] = entry;
        }
        const uint32_t index = static_cast<uint32_t>(entry) - 1;
        uint64_t& word = in_block_[index / 64];
        const uint64_t bit = uint64_t {1} << (index % 64);
        // Written each time and kept only for a new gram: a branch here is hard to predict.
        rows[n_rows] = index;
        n_rows += (word & bit) == 0 ? 1 : 0;
        word |= bit;
    }
    for (size_t i = 0; i < n_rows; ++i) {
        if (i + kPrefetchDistance < n_rows) {
            __builtin_prefetch(&row_at(rows[i + kPrefetchDistance]));
        }
        Row& row = row_at(rows[i]);
        if (row.run_end != ordinal) {
            if (!reserve_closed_run(&row, reserve)) {
                return false;
            }
            close_run(&row);
            row.run_start = ordinal;
        }
        row.run_end = ordinal + 1;
    }
    incidences_ += n_rows;
    return true;
}

bool DictGramSummaryBuilder::prunes() const {
    if (n_blocks_ < 2 || n_rows_ == 0) {
        return false;
    }
    // The mean gram sits in this share of the blocks; above a half the walk would keep most
    // blocks for any literal, and the section would only add bytes.
    return incidences_ * 2 < static_cast<uint64_t>(n_blocks_) * n_rows_;
}

size_t DictGramSummaryBuilder::encoded_row_bytes(const Row& row) {
    return varint32_bytes(row.n_closed_runs + 1) + row.closed_runs.size() + open_run_bytes(row);
}

void DictGramSummaryBuilder::encode_row(const Row& row, ByteSink* sink) {
    // The open run closes at the end of the dictionary.
    sink->put_varint32(row.n_closed_runs + 1);
    sink->put_bytes(Slice(row.closed_runs));
    sink->put_varint32(row.run_start - row.prev_run_end);
    sink->put_varint32(row.run_end - row.run_start - 1);
}

DictGramSummarySizes DictGramSummaryBuilder::serialization_sizes() const {
    size_t rows_bytes = 0;
    for (size_t index = 0; index < n_rows_; ++index) {
        rows_bytes += encoded_row_bytes(row_at(index));
    }
    const auto n_grams = static_cast<uint32_t>(n_rows_);
    return {.section_bytes = sizeof(kDictGramSummaryVersion) + varint32_bytes(n_blocks_) +
                             varint32_bytes(n_grams) + n_grams * kTableEntryBytes +
                             sizeof(uint32_t) + rows_bytes + kCrcBytes,
            .scratch_bytes = n_grams * sizeof(uint64_t)};
}

// Writes the section straight into `sink`: the table takes each row's offset from its encoded
// size, so no row is staged before the table is written.
void DictGramSummaryBuilder::finish(ByteSink* sink) const {
    // The taken slots in gram order.
    std::vector<uint64_t> ordered;
    ordered.reserve(n_rows_);
    std::ranges::copy_if(slots_, std::back_inserter(ordered),
                         [](uint64_t entry) { return entry != 0; });
    std::ranges::sort(ordered);
    const auto row_of = [this](uint64_t entry) -> const Row& {
        return row_at(static_cast<uint32_t>(entry) - 1);
    };

    const size_t start = sink->size();
    sink->put_u8(kDictGramSummaryVersion);
    sink->put_varint32(n_blocks_);
    sink->put_varint32(static_cast<uint32_t>(ordered.size()));
    uint32_t row_offset = 0;
    for (const uint64_t entry : ordered) {
        sink->put_fixed32(static_cast<uint32_t>(entry >> 32));
        sink->put_fixed32(row_offset);
        row_offset += static_cast<uint32_t>(encoded_row_bytes(row_of(entry)));
    }
    sink->put_fixed32(row_offset);
    for (const uint64_t entry : ordered) {
        encode_row(row_of(entry), sink);
    }
    sink->put_fixed32(crc32c(Slice(sink->buffer().data() + start, sink->size() - start)));
}

Status DictGramSummaryReader::open(std::vector<uint8_t> section, DictGramSummaryReader* out) {
    if (section.size() < kCrcBytes + 3) {
        return corrupted("section too small");
    }
    const Slice covered(section.data(), section.size() - kCrcBytes);
    ByteSource trailer(Slice(section.data() + covered.size(), kCrcBytes));
    uint32_t stored_crc = 0;
    RETURN_IF_ERROR(trailer.get_fixed32(&stored_crc));
    if (crc32c(covered) != stored_crc) {
        return corrupted("crc mismatch");
    }
    ByteSource src(covered);
    uint8_t version = 0;
    RETURN_IF_ERROR(src.get_u8(&version));
    if (version != kDictGramSummaryVersion) {
        return corrupted("unknown version");
    }
    DictGramSummaryReader reader;
    RETURN_IF_ERROR(src.get_varint32(&reader.n_blocks_));
    RETURN_IF_ERROR(src.get_varint32(&reader.n_grams_));
    reader.table_offset_ = src.position();
    if (reader.n_grams_ > src.remaining() / kTableEntryBytes) {
        return corrupted("table overruns the section");
    }
    uint32_t previous_gram = 0;
    uint32_t previous_offset = 0;
    for (uint32_t i = 0; i < reader.n_grams_; ++i) {
        uint32_t gram = 0;
        uint32_t offset = 0;
        RETURN_IF_ERROR(src.get_fixed32(&gram));
        RETURN_IF_ERROR(src.get_fixed32(&offset));
        if (gram > 0xFFFFFFU || (i != 0 && (gram <= previous_gram || offset < previous_offset))) {
            return corrupted("table out of order");
        }
        previous_gram = gram;
        previous_offset = offset;
    }
    RETURN_IF_ERROR(src.get_fixed32(&reader.rows_length_));
    reader.rows_offset_ = src.position();
    if (reader.rows_length_ != src.remaining()) {
        return corrupted("rows length mismatch");
    }
    if (reader.n_grams_ != 0 && previous_offset >= reader.rows_length_) {
        return corrupted("row offset past the rows");
    }
    reader.section_ = std::move(section);
    *out = std::move(reader);
    return Status::OK();
}

bool DictGramSummaryReader::find_gram(uint32_t gram, size_t* index) const {
    const uint8_t* table = section_.data() + table_offset_;
    size_t lo = 0;
    size_t hi = n_grams_;
    while (lo < hi) {
        const size_t mid = lo + (hi - lo) / 2;
        const uint32_t code = read_fixed32(table + mid * kTableEntryBytes);
        if (code < gram) {
            lo = mid + 1;
        } else if (code > gram) {
            hi = mid;
        } else {
            *index = mid;
            return true;
        }
    }
    return false;
}

Status DictGramSummaryReader::decode_row(size_t index, std::vector<uint64_t>* blocks) const {
    const uint8_t* table = section_.data() + table_offset_;
    const uint32_t begin = read_fixed32(table + index * kTableEntryBytes + sizeof(uint32_t));
    const uint32_t end =
            index + 1 < n_grams_
                    ? read_fixed32(table + (index + 1) * kTableEntryBytes + sizeof(uint32_t))
                    : rows_length_;
    if (begin > end) {
        return corrupted("row bounds out of order");
    }
    blocks->assign((n_blocks_ + 63) / 64, 0);
    ByteSource row(Slice(section_.data() + rows_offset_ + begin, end - begin));
    uint32_t n_runs = 0;
    RETURN_IF_ERROR(row.get_varint32(&n_runs));
    uint64_t cursor = 0;
    for (uint32_t i = 0; i < n_runs; ++i) {
        uint32_t gap = 0;
        uint32_t length_minus_one = 0;
        RETURN_IF_ERROR(row.get_varint32(&gap));
        RETURN_IF_ERROR(row.get_varint32(&length_minus_one));
        const uint64_t start = cursor + gap;
        const uint64_t stop = start + length_minus_one + 1;
        if (stop > n_blocks_) {
            return corrupted("run past the last block");
        }
        for (uint64_t ordinal = start; ordinal < stop; ++ordinal) {
            (*blocks)[ordinal / 64] |= uint64_t {1} << (ordinal % 64);
        }
        cursor = stop;
    }
    if (row.remaining() != 0) {
        return corrupted("row has trailing bytes");
    }
    return Status::OK();
}

Status DictGramSummaryReader::candidate_blocks(std::string_view text, std::vector<uint64_t>* blocks,
                                               bool* any) const {
    if (text.size() < kDictGramBytes) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "dict gram summary: text shorter than a gram");
    }
    blocks->assign((n_blocks_ + 63) / 64, 0);
    *any = false;
    std::vector<uint32_t> codes;
    append_dict_gram_codes(text, &codes);
    std::ranges::sort(codes);
    const auto [duplicates_begin, duplicates_end] = std::ranges::unique(codes);
    codes.erase(duplicates_begin, duplicates_end);
    std::vector<uint64_t> row_blocks;
    bool first = true;
    for (const uint32_t code : codes) {
        size_t index = 0;
        if (!find_gram(code, &index)) {
            blocks->assign(blocks->size(), 0);
            return Status::OK();
        }
        RETURN_IF_ERROR(decode_row(index, &row_blocks));
        if (first) {
            *blocks = row_blocks;
            first = false;
        } else {
            for (size_t i = 0; i < blocks->size(); ++i) {
                (*blocks)[i] &= row_blocks[i];
            }
        }
    }
    *any = std::ranges::any_of(*blocks, [](uint64_t word) { return word != 0; });
    return Status::OK();
}

} // namespace doris::snii::format
