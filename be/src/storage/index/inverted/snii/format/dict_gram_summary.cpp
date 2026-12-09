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
#include <bit>
#include <utility>

#include "common/check.h"
#include "storage/index/inverted/snii/encoding/byte_sink.h"
#include "storage/index/inverted/snii/encoding/byte_source.h"
#include "storage/index/inverted/snii/encoding/crc32c.h"

namespace doris::snii::format {

namespace {

constexpr size_t kTableEntryBytes = 2 * sizeof(uint32_t);
constexpr size_t kCrcBytes = sizeof(uint32_t);
constexpr size_t kDictGramSetInitialSlots = size_t {1} << 14;
constexpr size_t kMinRowSlots = size_t {1} << 10;

// Fibonacci hashing: the slot counts are powers of two, so the top bits of the product spread the
// codes, which differ mostly in their low bytes, over the table.
size_t gram_slot(uint32_t code) {
    return static_cast<size_t>((static_cast<uint64_t>(code) * 0x9E3779B97F4A7C15ULL) >> 40);
}

// The capacity a vector grows to so that it holds `need`: at least twice the old one, so a long
// series of small growths reallocates O(log n) times.
size_t grown_capacity(size_t capacity, size_t need) {
    return need <= capacity ? capacity : std::max(need, capacity * 2);
}

size_t row_slots_for(size_t n_rows) {
    return std::max(kMinRowSlots, std::bit_ceil(n_rows * 2));
}

void sort_unique(std::vector<uint32_t>* codes) {
    std::ranges::sort(*codes);
    const auto [duplicates_begin, duplicates_end] = std::ranges::unique(*codes);
    codes->erase(duplicates_begin, duplicates_end);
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

bool DictGramSet::contains(uint32_t code) const {
    DORIS_CHECK_LT(code, kEmpty);
    if (slots_.empty()) {
        return false;
    }
    const size_t mask = slots_.size() - 1;
    for (size_t slot = gram_slot(code) & mask;; slot = (slot + 1) & mask) {
        if (slots_[slot] == code) {
            return true;
        }
        if (slots_[slot] == kEmpty) {
            return false;
        }
    }
}

bool DictGramSet::insert(uint32_t code) {
    DORIS_CHECK_LT(code, kEmpty);
    DCHECK(has_room(1));
    const size_t mask = slots_.size() - 1;
    for (size_t slot = gram_slot(code) & mask;; slot = (slot + 1) & mask) {
        if (slots_[slot] == code) {
            return false;
        }
        if (slots_[slot] == kEmpty) {
            slots_[slot] = code;
            ++count_;
            return true;
        }
    }
}

size_t DictGramSet::slots_for(size_t count) {
    return std::max(kDictGramSetInitialSlots, std::bit_ceil(count * 2));
}

size_t DictGramSet::reserved_bytes(size_t count) const {
    return count * 2 <= slots_.size() ? resident_bytes() : slots_for(count) * sizeof(uint32_t);
}

void DictGramSet::reserve(size_t count) {
    if (count * 2 <= slots_.size()) {
        return;
    }
    std::vector<uint32_t> old;
    old.swap(slots_);
    slots_ = std::vector<uint32_t>(slots_for(count), kEmpty);
    count_ = 0;
    for (const uint32_t code : old) {
        if (code != kEmpty) {
            insert(code);
        }
    }
}

void DictGramSet::clear() {
    std::ranges::fill(slots_, kEmpty);
    count_ = 0;
}

void collect_dict_gram_codes(std::string_view term, DictGramSet* set, std::vector<uint32_t>* out) {
    const size_t n_grams = dict_gram_count(term);
    DORIS_CHECK(set->has_room(n_grams));
    DORIS_CHECK_LE(out->size() + n_grams, out->capacity());
    const auto* bytes = reinterpret_cast<const uint8_t*>(term.data());
    for (size_t i = 0; i < n_grams; ++i) {
        const uint32_t code = dict_gram_code(bytes + i);
        if (set->insert(code)) {
            out->push_back(code);
        }
    }
}

uint32_t DictGramSummaryBuilder::find_row(uint32_t code) const {
    if (row_slots_.empty()) {
        return kNoRow;
    }
    const size_t mask = row_slots_.size() - 1;
    for (size_t slot = gram_slot(code) & mask;; slot = (slot + 1) & mask) {
        const uint32_t entry = row_slots_[slot];
        if (entry == 0) {
            return kNoRow;
        }
        if (rows_[entry - 1].code == code) {
            return entry - 1;
        }
    }
}

void DictGramSummaryBuilder::place_row(uint32_t index) {
    const size_t mask = row_slots_.size() - 1;
    size_t slot = gram_slot(rows_[index].code) & mask;
    while (row_slots_[slot] != 0) {
        slot = (slot + 1) & mask;
    }
    row_slots_[slot] = index + 1;
}

void DictGramSummaryBuilder::reserve_rows(size_t n_rows) {
    rows_.reserve(grown_capacity(rows_.capacity(), n_rows));
    if (n_rows * 2 <= row_slots_.size()) {
        return;
    }
    row_slots_ = std::vector<uint32_t>(row_slots_for(n_rows), 0);
    for (uint32_t index = 0; index < rows_.size(); ++index) {
        place_row(index);
    }
}

size_t DictGramSummaryBuilder::open_run_bytes(const Row& row) {
    return varint32_bytes(row.run_start - row.prev_run_end) + varint32_bytes(row.run_length - 1);
}

void DictGramSummaryBuilder::close_run(Row* row) {
    DORIS_CHECK_GT(row->run_length, 0U);
    const size_t capacity = row->runs.capacity();
    row->runs.reserve(grown_capacity(capacity, row->runs.size() + open_run_bytes(*row)));
    runs_capacity_ += row->runs.capacity() - capacity;
    put_varint32(&row->runs, row->run_start - row->prev_run_end);
    put_varint32(&row->runs, row->run_length - 1);
    row->prev_run_end = row->run_start + row->run_length;
    ++row->n_runs;
    row->run_length = 0;
}

void DictGramSummaryBuilder::add_ordinal(Row* row, uint32_t ordinal) {
    ++row->n_blocks;
    if (row->run_length != 0 && row->run_start + row->run_length == ordinal) {
        ++row->run_length;
        return;
    }
    if (row->run_length != 0) {
        close_run(row);
    }
    row->run_start = ordinal;
    row->run_length = 1;
}

void DictGramSummaryBuilder::add_block(uint32_t ordinal, std::vector<uint32_t>* gram_codes) {
    DORIS_CHECK_EQ(ordinal, n_blocks_);
    n_blocks_ = ordinal + 1;
    sort_unique(gram_codes);
    const size_t new_rows = std::ranges::count_if(
            *gram_codes, [this](uint32_t code) { return find_row(code) == kNoRow; });
    reserve_rows(rows_.size() + new_rows);
    for (const uint32_t code : *gram_codes) {
        uint32_t index = find_row(code);
        if (index == kNoRow) {
            index = static_cast<uint32_t>(rows_.size());
            rows_.emplace_back().code = code;
            place_row(index);
        }
        ++incidences_;
        add_ordinal(&rows_[index], ordinal);
    }
}

// Follows the growth add_block makes: rows_ and row_slots_ once for the new rows, then the runs
// of each row whose open run the block closes, one row at a time.
size_t DictGramSummaryBuilder::add_block_peak_bytes(uint32_t ordinal,
                                                    std::vector<uint32_t>* gram_codes,
                                                    size_t* prospective_grams) const {
    sort_unique(gram_codes);
    size_t new_rows = 0;
    size_t runs_growth = 0;
    size_t largest_moved_runs = 0;
    for (const uint32_t code : *gram_codes) {
        const uint32_t index = find_row(code);
        if (index == kNoRow) {
            ++new_rows;
            continue;
        }
        const Row& row = rows_[index];
        if (row.run_length == 0 || row.run_start + row.run_length == ordinal) {
            continue;
        }
        const size_t capacity = row.runs.capacity();
        const size_t grown = grown_capacity(capacity, row.runs.size() + open_run_bytes(row));
        if (grown != capacity) {
            runs_growth += grown - capacity;
            largest_moved_runs = std::max(largest_moved_runs, capacity);
        }
    }
    const size_t n_rows = rows_.size() + new_rows;
    if (prospective_grams != nullptr) {
        *prospective_grams = n_rows;
    }
    const size_t rows_capacity = grown_capacity(rows_.capacity(), n_rows);
    const size_t slots =
            n_rows * 2 <= row_slots_.size() ? row_slots_.size() : row_slots_for(n_rows);
    const size_t after =
            rows_capacity * sizeof(Row) + slots * sizeof(uint32_t) + runs_capacity_ + runs_growth;
    // An array that grows keeps its old storage until the new one is filled.
    const size_t moved_rows =
            rows_capacity != rows_.capacity() ? rows_.capacity() * sizeof(Row) : 0;
    const size_t moved_slots =
            slots != row_slots_.size() ? row_slots_.capacity() * sizeof(uint32_t) : 0;
    return after + std::max({moved_rows, moved_slots, largest_moved_runs});
}

bool DictGramSummaryBuilder::prunes() const {
    if (n_blocks_ < 2 || rows_.empty()) {
        return false;
    }
    // The mean gram sits in this share of the blocks; above a half the walk would keep most
    // blocks for any literal, and the section would only add bytes.
    return incidences_ * 2 < static_cast<uint64_t>(n_blocks_) * rows_.size();
}

size_t DictGramSummaryBuilder::encoded_row_bytes(const Row& row) {
    const bool open = row.run_length != 0;
    size_t bytes = varint32_bytes(row.n_runs + (open ? 1U : 0U)) + row.runs.size();
    if (open) {
        bytes += varint32_bytes(row.run_start - row.prev_run_end) +
                 varint32_bytes(row.run_length - 1);
    }
    return bytes;
}

void DictGramSummaryBuilder::encode_row(const Row& row, ByteSink* sink) {
    // The open run, if any, closes at the end of the dictionary.
    const bool open = row.run_length != 0;
    sink->put_varint32(row.n_runs + (open ? 1U : 0U));
    sink->put_bytes(Slice(row.runs));
    if (open) {
        sink->put_varint32(row.run_start - row.prev_run_end);
        sink->put_varint32(row.run_length - 1);
    }
}

DictGramSummarySizes DictGramSummaryBuilder::serialization_sizes() const {
    size_t rows_bytes = 0;
    for (const Row& row : rows_) {
        rows_bytes += encoded_row_bytes(row);
    }
    const auto n_grams = static_cast<uint32_t>(rows_.size());
    return {.section_bytes = sizeof(kDictGramSummaryVersion) + varint32_bytes(n_blocks_) +
                             varint32_bytes(n_grams) + n_grams * kTableEntryBytes +
                             sizeof(uint32_t) + rows_bytes + kCrcBytes,
            .scratch_bytes = n_grams * sizeof(OrderedRow)};
}

// Writes the section straight into `sink`: the table takes each row's offset from its encoded
// size, so no row is staged before the table is written.
void DictGramSummaryBuilder::finish(ByteSink* sink) const {
    std::vector<OrderedRow> ordered;
    ordered.reserve(rows_.size());
    for (const Row& row : rows_) {
        ordered.emplace_back(row.code, &row);
    }
    std::ranges::sort(ordered,
                      [](const auto& lhs, const auto& rhs) { return lhs.first < rhs.first; });

    const size_t start = sink->size();
    sink->put_u8(kDictGramSummaryVersion);
    sink->put_varint32(n_blocks_);
    sink->put_varint32(static_cast<uint32_t>(ordered.size()));
    uint32_t row_offset = 0;
    for (const auto& [code, row] : ordered) {
        sink->put_fixed32(code);
        sink->put_fixed32(row_offset);
        row_offset += static_cast<uint32_t>(encoded_row_bytes(*row));
    }
    sink->put_fixed32(row_offset);
    for (const auto& [code, row] : ordered) {
        encode_row(*row, sink);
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
