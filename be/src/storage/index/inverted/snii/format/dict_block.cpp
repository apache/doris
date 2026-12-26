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

#include "storage/index/inverted/snii/format/dict_block.h"

#include <algorithm>
#include <atomic>
#include <limits>
#include <string>
#include <string_view>
#include <utility>

#include "storage/index/inverted/snii/encoding/byte_source.h"
#include "storage/index/inverted/snii/encoding/crc32c.h"
#include "storage/index/inverted/snii/encoding/varint.h"
#include "storage/index/inverted/snii/format/sampled_term_index.h" // std_string_heap_bytes

namespace doris::snii::format {

namespace {

constexpr size_t kFooterBytes = sizeof(uint32_t);    // trailing crc32c
constexpr size_t kNAnchorsBytes = sizeof(uint32_t);  // n_anchors u32
constexpr size_t kAnchorOffBytes = sizeof(uint32_t); // per-anchor offset u32

// Estimate the encoded upper-bound byte size of one entry (no actual encoding; used by
// estimated_bytes). Take the maximum varint width of each variable-length field plus payload bytes
// to guarantee an upper bound.
size_t estimate_entry_bytes(const DictEntry& e, IndexTier tier,
                            uint64_t external_inline_prx_length = 0,
                            uint64_t external_inline_frq_length = 0) {
    size_t body = 0;
    body += varint_len(static_cast<uint32_t>(e.term.size())); // prefix_len upper bound
    body += varint_len(static_cast<uint32_t>(e.term.size())); // suffix_len upper bound
    body += e.term.size();                                    // suffix bytes upper bound
    body += 1;                                                // flags
    body += 10;                                               // df upper bound
    if (e.kind == DictEntryKind::kInline) {
        body += 10 + e.frq_bytes.size() + external_inline_frq_length;
        body += 1 + 10; // codec mode + dd uncomp_len
        if (tier >= IndexTier::kT2) {
            body += 10 + e.prx_bytes.size() + external_inline_prx_length;
        }
    } else {
        body += 10 * 2; // frq_off/frq_len
        body += e.enc == DictEntryEnc::kWindowed ? 10 : 1 + 10 + sizeof(uint32_t);
        if (tier >= IndexTier::kT2) {
            body += 10 * 2; // prx_off/prx_len
        }
    }
    return varint_len(static_cast<uint64_t>(body)) + body;
}

// Hands the covered bytes of a block on in chunks, so that the checksum and the destination see few
// large pieces instead of every field of every entry. It never holds more than one chunk.
class CoveredBytes {
public:
    explicit CoveredBytes(const std::function<Status(Slice)>& append) : append_(append) {
        chunk_.reserve(kDictBlockChunkBytes);
    }

    uint64_t written() const { return handed_on_ + chunk_.size(); }
    uint32_t crc() const { return crc_; }

    Status append(Slice bytes) {
        if (bytes.size() > kDictBlockChunkBytes - chunk_.size()) {
            RETURN_IF_ERROR(flush());
        }
        if (bytes.size() > kDictBlockChunkBytes) {
            return hand_on(bytes);
        }
        chunk_.put_bytes(bytes);
        return Status::OK();
    }

    Status flush() {
        RETURN_IF_ERROR(hand_on(chunk_.view()));
        chunk_.clear();
        return Status::OK();
    }

private:
    Status hand_on(Slice bytes) {
        RETURN_IF_ERROR(append_(bytes));
        crc_ = crc32c_extend(crc_, bytes);
        handed_on_ += bytes.size();
        return Status::OK();
    }

    const std::function<Status(Slice)>& append_;
    ByteSink chunk_;
    uint64_t handed_on_ = 0;
    uint32_t crc_ = 0;
};

// Replace the empty inline PRX field emitted by the shared entry codec with a streamed field.
Status append_external_inline_prx(
        Slice entry_bytes, uint64_t length,
        const std::function<Status(const std::function<Status(Slice)>&)>& visit,
        CoveredBytes* covered) {
    ByteSource encoded(entry_bytes);
    uint64_t body_length = 0;
    RETURN_IF_ERROR(encoded.get_varint64(&body_length));
    DORIS_CHECK(body_length != 0 && entry_bytes.data()[entry_bytes.size() - 1] == 0);
    ByteSink header;
    header.put_varint64(body_length - 1 + varint_len(length) + length);
    RETURN_IF_ERROR(covered->append(header.view()));
    RETURN_IF_ERROR(covered->append(entry_bytes.subslice(encoded.position(), body_length - 1)));
    header.clear();
    header.put_varint64(length);
    RETURN_IF_ERROR(covered->append(header.view()));
    uint64_t written = 0;
    RETURN_IF_ERROR(visit([&](Slice bytes) {
        RETURN_IF_ERROR(covered->append(bytes));
        written += bytes.size();
        return Status::OK();
    }));
    DORIS_CHECK(written == length);
    return Status::OK();
}

} // namespace

// ---- DictBlockBuilder ----

DictBlockBuilder::DictBlockBuilder(IndexTier tier, bool has_positions, uint64_t frq_base,
                                   uint64_t prx_base, uint32_t anchor_interval)
        : tier_(tier),
          has_positions_(has_positions),
          frq_base_(frq_base),
          prx_base_(prx_base),
          anchor_interval_(anchor_interval == 0 ? 1 : anchor_interval) {}

void DictBlockBuilder::add_entry(const DictEntry& entry) {
    if (is_anchor(n_entries_)) {
        ++n_anchors_;
    }
    entries_est_ += estimate_entry_bytes(entry, tier_);
    entries_.push_back(entry);
    ++n_entries_;
}

void DictBlockBuilder::add_entry(DictEntry&& entry, uint64_t external_inline_prx_length,
                                 uint64_t external_inline_frq_length) {
    if (is_anchor(n_entries_)) {
        ++n_anchors_;
    }
    // estimate_entry_bytes reads `entry`, so it MUST run before the move below:
    // sizing a moved-from (empty) entry would undercount entries_est_ and split
    // blocks incorrectly. finish() output is unaffected either way -- it depends
    // only on the entries actually queued, not on how they were appended.
    entries_est_ += estimate_entry_bytes(entry, tier_, external_inline_prx_length,
                                         external_inline_frq_length);
    entries_.push_back(std::move(entry));
    ++n_entries_;
}

size_t DictBlockBuilder::estimated_bytes() const {
    size_t header = varint_len(static_cast<uint64_t>(n_entries_)) + 2; // +ver +flags
    header += varint_len(frq_base_);
    if (has_positions_) {
        header += varint_len(prx_base_);
    }
    const size_t anchors = n_anchors_ * kAnchorOffBytes + kNAnchorsBytes;
    return header + entries_est_ + anchors + kFooterBytes;
}

void DictBlockBuilder::encode_covered(ByteSink* sink) const {
    // header.
    sink->put_varint64(static_cast<uint64_t>(n_entries_));
    sink->put_u8(kDictBlockFormatVer);
    sink->put_u8(has_positions_ ? dict_block_flags::kHasPositions : 0U);
    sink->put_varint64(frq_base_);
    if (has_positions_) {
        sink->put_varint64(prx_base_);
    }

    // entries: anchor entries use prev_term="" and record their byte offset within the block.
    std::vector<uint32_t> anchor_offsets;
    anchor_offsets.reserve(n_anchors_);
    ByteSink entry_body_scratch;
    std::string_view prev;
    for (uint32_t i = 0; i < n_entries_; ++i) {
        const bool anchor = is_anchor(i);
        if (anchor) {
            anchor_offsets.push_back(static_cast<uint32_t>(sink->size()));
        }
        const std::string_view prev_term = anchor ? std::string_view {} : prev;
        // finish() is void and entry encoding into an in-memory ByteSink cannot fail;
        // explicitly discard the (now [[nodiscard]] Status) return.
        static_cast<void>(
                encode_dict_entry(entries_[i], prev_term, tier_, sink, &entry_body_scratch));
        prev = entries_[i].term;
    }

    // anchor_offsets[] + n_anchors.
    for (uint32_t off : anchor_offsets) {
        sink->put_fixed32(off);
    }
    sink->put_fixed32(static_cast<uint32_t>(anchor_offsets.size()));
}

void DictBlockBuilder::finish(ByteSink* sink) const {
    ByteSink body; // header + entries + anchor_offsets + n_anchors (crc covered region)
    encode_covered(&body);

    // Write the entire block (including crc footer) to sink.
    sink->put_bytes(body.view());
    sink->put_fixed32(crc32c(body.view()));
}

Status DictBlockBuilder::finish_streamed(
        std::span<const uint64_t> inline_prx_lengths,
        const std::function<Status(uint32_t, const std::function<Status(Slice)>&)>& inline_prx,
        const std::function<Status(Slice)>& append) const {
    DORIS_CHECK(inline_prx_lengths.size() == entries_.size());
    size_t next = 0;
    uint32_t block_crc = 0;
    return finish_streamed_sequential(
            [&](Slice*, uint64_t* length) {
                *length = inline_prx_lengths[next++];
                return Status::OK();
            },
            inline_prx, append, &block_crc);
}

Status DictBlockBuilder::finish_streamed_sequential(
        const std::function<Status(Slice*, uint64_t*)>& next_inline_fields,
        const std::function<Status(uint32_t, const std::function<Status(Slice)>&)>& inline_prx,
        const std::function<Status(Slice)>& append, uint32_t* block_crc) const {
    CoveredBytes covered(append);
    ByteSink sink;
    sink.put_varint64(n_entries_);
    sink.put_u8(kDictBlockFormatVer);
    sink.put_u8(has_positions_ ? dict_block_flags::kHasPositions : 0U);
    sink.put_varint64(frq_base_);
    if (has_positions_) {
        sink.put_varint64(prx_base_);
    }
    RETURN_IF_ERROR(covered.append(sink.view()));
    std::vector<uint32_t> anchors;
    anchors.reserve(n_anchors_);
    ByteSink body;
    std::string_view previous;
    for (uint32_t i = 0; i < n_entries_; ++i) {
        const bool anchor = is_anchor(i);
        if (anchor && covered.written() > UINT32_MAX) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "dict block: anchor offset exceeds uint32");
        }
        if (anchor) {
            anchors.push_back(static_cast<uint32_t>(covered.written()));
        }
        sink.clear();
        const DictEntry& entry = entries_[i];
        Slice inline_frq;
        uint64_t inline_prx_length = 0;
        RETURN_IF_ERROR(next_inline_fields(&inline_frq, &inline_prx_length));
        RETURN_IF_ERROR(encode_dict_entry(entry, anchor ? std::string_view {} : previous, tier_,
                                          &sink, &body, inline_frq));
        if (inline_prx_length == 0) {
            RETURN_IF_ERROR(covered.append(sink.view()));
        } else {
            DORIS_CHECK(entry.kind == DictEntryKind::kInline && tier_ >= IndexTier::kT2 &&
                        entry.prx_bytes.empty());
            RETURN_IF_ERROR(append_external_inline_prx(
                    sink.view(), inline_prx_length,
                    [&](const std::function<Status(Slice)>& visitor) {
                        return inline_prx(i, visitor);
                    },
                    &covered));
        }
        previous = entry.term;
    }
    sink.clear();
    for (uint32_t offset : anchors) {
        sink.put_fixed32(offset);
    }
    sink.put_fixed32(static_cast<uint32_t>(anchors.size()));
    RETURN_IF_ERROR(covered.append(sink.view()));
    RETURN_IF_ERROR(covered.flush());
    sink.clear();
    sink.put_fixed32(covered.crc());
    *block_crc = crc32c_extend(covered.crc(), sink.view());
    return append(sink.view());
}

std::vector<uint8_t> DictBlockBuilder::finish_owned() const {
    ByteSink block;
    encode_covered(&block);
    const uint32_t checksum = crc32c(block.view());
    block.reserve(kFooterBytes);
    block.put_fixed32(checksum);
    return block.take();
}

// ---- DictBlockReader ----

namespace {

// Verify the block length is sufficient and validate the trailing crc; return a Slice of the covered region (excluding crc footer).
Status verify_crc(Slice block, Slice* covered) {
    if (block.size() < kFooterBytes + kNAnchorsBytes) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict_block: block too short to contain footer");
    }
    const size_t covered_len = block.size() - kFooterBytes;
    *covered = block.subslice(0, covered_len);

    ByteSource crc_src(block.subslice(covered_len, kFooterBytes));
    uint32_t stored = 0;
    RETURN_IF_ERROR(crc_src.get_fixed32(&stored));
    if (crc32c(*covered) != stored) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict_block: crc32c checksum mismatch");
    }
    return Status::OK();
}

// Read and verify that block_flags is consistent with has_positions.
Status check_flags(uint8_t flags, bool has_positions) {
    if ((flags & ~dict_block_flags::kHasPositions) != 0) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict_block: unknown block_flags");
    }
    const bool flag_pos = (flags & dict_block_flags::kHasPositions) != 0;
    if (flag_pos != has_positions) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "dict_block: has_positions inconsistent with block_flags");
    }
    return Status::OK();
}

// A LEB128 varint of at most five bytes and at most `max`, on the raw cursor. Within five bytes
// nothing is shifted out, so whatever this accepts the checked decoders accept with the same value;
// anything else, longer encodings included, returns false and is left to them.
bool read_short_varint(const uint8_t** p, const uint8_t* end, uint64_t max, uint64_t* v) {
    uint64_t value = 0;
    for (uint32_t shift = 0; shift < 35; shift += 7) {
        if (*p == end) {
            return false;
        }
        const uint8_t byte = *(*p)++;
        value |= static_cast<uint64_t>(byte & 0x7F) << shift;
        if (byte < 0x80) {
            *v = value;
            return value <= max;
        }
    }
    return false;
}

// Where an entry lies in its ByteSource.
struct EntryExtent {
    size_t body_start = 0;
    uint64_t total = 0; // entry_len
    const uint8_t* end = nullptr;
};

// Reads one entry's length and front-coded key on the raw cursor, rebuilding `key` from its
// previous value in place: no DictEntry, no allocation once `key` has grown, no Status per field. A
// walk over a whole dictionary does this for every entry, and opening a block for every anchor. On
// anything it does not read cleanly it returns false and changes nothing, and the caller decodes
// that entry with the checked decoders, which report what is wrong with it.
bool read_entry_key_fast(ByteSource* src, std::string* key, EntryExtent* extent) {
    const uint8_t* p = src->cursor();
    const uint8_t* const end = src->end();
    uint64_t total = 0;
    if (!read_short_varint(&p, end, std::numeric_limits<uint64_t>::max(), &total) ||
        std::cmp_greater(total, end - p)) {
        return false;
    }
    const uint8_t* const body = p;
    const uint8_t* const entry_end = p + total;
    uint64_t prefix = 0;
    uint64_t suffix_len = 0;
    if (!read_short_varint(&p, entry_end, std::numeric_limits<uint32_t>::max(), &prefix) ||
        !read_short_varint(&p, entry_end, std::numeric_limits<uint32_t>::max(), &suffix_len) ||
        prefix > key->size() || std::cmp_greater(suffix_len, entry_end - p)) {
        return false;
    }
    key->resize(prefix);
    key->append(reinterpret_cast<const char*>(p), suffix_len);
    *extent = {.body_start = src->position() + static_cast<size_t>(body - src->cursor()),
               .total = total,
               .end = entry_end};
    src->set_cursor(p + suffix_len);
    return true;
}

enum class WalkStep { kSkip, kStop, kVisit };

// Walks the entries of `src` in key order. `classify(key)` skips an entry, stops before it (the
// range is exhausted: *exhausted = true) or hands it to `on_hit`; only handed entries have their
// bodies decoded. The key is rebuilt in one reused buffer, which also carries the front-coding base
// from entry to entry (an anchor segment starts from an empty one).
template <typename Classify>
Status walk_entries(ByteSource* src, IndexTier tier, const Classify& classify,
                    const std::function<Status(DictEntry&&, bool*)>& on_hit, bool* exhausted) {
    std::string key;
    while (!src->eof()) {
        EntryExtent extent;
        const bool fast = read_entry_key_fast(src, &key, &extent);
        if (!fast) {
            DictEntry checked;
            RETURN_IF_ERROR(
                    decode_dict_entry_key(src, key, &checked, &extent.body_start, &extent.total));
            key = std::move(checked.term);
        }
        const WalkStep step = classify(std::string_view(key));
        if (step == WalkStep::kStop) {
            *exhausted = true;
            return Status::OK();
        }
        if (step == WalkStep::kSkip) {
            if (fast) {
                src->set_cursor(extent.end);
            } else {
                RETURN_IF_ERROR(skip_dict_entry_body(src, extent.body_start, extent.total));
            }
            continue;
        }
        DictEntry entry;
        RETURN_IF_ERROR(decode_dict_entry_rest(src, tier, extent.body_start, extent.total, &entry));
        entry.term = key;
        bool stop = false;
        RETURN_IF_ERROR(on_hit(std::move(entry), &stop));
        if (stop) {
            return Status::OK();
        }
    }
    return Status::OK();
}

} // namespace

// NOLINTNEXTLINE(readability-function-cognitive-complexity,readability-function-size) -- Keep invariant-sensitive state transitions together.
Status DictBlockReader::open(Slice block, IndexTier tier, bool has_positions,
                             DictBlockReader* out) {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("dict_block: out is null");
    }
    *out = DictBlockReader {};

    // Decode instrumentation seam: one increment per block materialization (the
    // CRC verify + anchor parse below, preceded by a zstd decompress for a
    // compressed block). A dict-block cache eliminates repeats of exactly this.
    testing::note_dict_block_decode();

    Slice covered;
    RETURN_IF_ERROR(verify_crc(block, &covered));
    out->block_ = covered;
    out->tier_ = tier;
    out->has_positions_ = has_positions;

    // header.
    ByteSource src(covered);
    uint64_t n_entries = 0;
    RETURN_IF_ERROR(src.get_varint64(&n_entries));
    uint8_t ver = 0;
    uint8_t flags = 0;
    RETURN_IF_ERROR(src.get_u8(&ver));
    RETURN_IF_ERROR(src.get_u8(&flags));
    if (ver != kDictBlockFormatVer) {
        return Status::Error<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, false>(
                "dict_block: unsupported entry_format_ver");
    }
    RETURN_IF_ERROR(check_flags(flags, has_positions));
    RETURN_IF_ERROR(src.get_varint64(&out->frq_base_));
    if (has_positions) {
        RETURN_IF_ERROR(src.get_varint64(&out->prx_base_));
    }

    out->n_entries_ = static_cast<uint32_t>(n_entries);
    out->entries_begin_ = src.position();

    // The anchor table is at the tail of covered: [... anchor_offsets[n] n_anchors(u32)].
    if (covered.size() < kNAnchorsBytes) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict_block: missing n_anchors");
    }
    ByteSource na_src(covered.subslice(covered.size() - kNAnchorsBytes, kNAnchorsBytes));
    uint32_t n_anchors = 0;
    RETURN_IF_ERROR(na_src.get_fixed32(&n_anchors));

    const size_t anchor_table_bytes = static_cast<size_t>(n_anchors) * kAnchorOffBytes;
    if (covered.size() < kNAnchorsBytes + anchor_table_bytes ||
        out->entries_begin_ + anchor_table_bytes + kNAnchorsBytes > covered.size()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict_block: anchor table out of range");
    }
    const size_t anchor_table_begin = covered.size() - kNAnchorsBytes - anchor_table_bytes;

    ByteSource at_src(covered.subslice(anchor_table_begin, anchor_table_bytes));
    out->anchor_offsets_.resize(n_anchors);
    out->anchor_terms_.resize(n_anchors);
    for (uint32_t i = 0; i < n_anchors; ++i) {
        uint32_t off = 0;
        RETURN_IF_ERROR(at_src.get_fixed32(&off));
        if (off >= anchor_table_begin) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                    "dict_block: anchor offset out of range");
        }
        // Anchor offsets must be strictly monotonically increasing, and the first anchor must be exactly the start of the entries region (entry 0 is always an anchor).
        // Otherwise scan_from_anchor's segment-length computation seg_end-seg_begin would underflow as size_t and cause an out-of-range read,
        // guarding against non-monotonic offset tables with a re-stamped crc (remote on-demand read / cache misalignment scenarios).
        if (i == 0) {
            if (off != out->entries_begin_) {
                return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                        "dict_block: first anchor offset is not the start of entries");
            }
        } else if (off <= out->anchor_offsets_[i - 1]) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                    "dict_block: anchor offsets are not strictly increasing");
        }
        out->anchor_offsets_[i] = off;
        // Anchor entries are encoded with prev_term="" and can be decoded independently to retrieve their term.
        // Only the key is needed here: the crc above covers the body, which is checked when it is
        // decoded, as for any other entry.
        ByteSource e_src(covered.subslice(off, anchor_table_begin - off));
        EntryExtent extent;
        if (!read_entry_key_fast(&e_src, &out->anchor_terms_[i], &extent)) {
            DictEntry probe;
            RETURN_IF_ERROR(decode_dict_entry(&e_src, std::string_view {}, tier, &probe));
            out->anchor_terms_[i] = std::move(probe.term);
        }
    }
    return Status::OK();
}

size_t DictBlockReader::heap_bytes() const {
    size_t bytes = anchor_offsets_.capacity() * sizeof(uint32_t) +
                   anchor_terms_.capacity() * sizeof(std::string);
    for (const auto& term : anchor_terms_) {
        bytes += std_string_heap_bytes(term);
    }
    return bytes;
}

bool DictBlockReader::locate_anchor(std::string_view target, size_t* anchor_idx) const {
    if (anchor_terms_.empty()) {
        return false;
    }
    if (target < std::string_view(anchor_terms_.front())) {
        return false;
    }
    // The last anchor_term <= target.
    size_t lo = 0;
    size_t hi = anchor_terms_.size(); // open interval
    while (lo + 1 < hi) {
        const size_t mid = lo + (hi - lo) / 2;
        if (std::string_view(anchor_terms_[mid]) <= target) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    *anchor_idx = lo;
    return true;
}

Status DictBlockReader::decode_all(std::vector<DictEntry>* out) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("dict_block: out is null");
    }
    out->clear();
    out->reserve(n_entries_);
    for (size_t a = 0; a < anchor_offsets_.size(); ++a) {
        const size_t seg_begin = anchor_offsets_[a];
        const bool is_last = a + 1 == anchor_offsets_.size();
        const size_t seg_end = is_last ? (block_.size() - kNAnchorsBytes -
                                          anchor_offsets_.size() * kAnchorOffBytes)
                                       : anchor_offsets_[a + 1];
        if (seg_end < seg_begin || seg_end > block_.size()) {
            return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                    "dict_block: anchor segment range invalid");
        }
        ByteSource src(block_.subslice(seg_begin, seg_end - seg_begin));
        std::string prev; // first entry of a segment is an anchor (prev_term="")
        while (!src.eof()) {
            DictEntry e;
            RETURN_IF_ERROR(decode_dict_entry(&src, std::string_view(prev), tier_, &e));
            prev = e.term;
            out->push_back(std::move(e));
        }
    }
    if (out->size() != n_entries_) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict_block: decoded entry count mismatch");
    }
    return Status::OK();
}

Status DictBlockReader::scan_from_anchor(size_t anchor_idx, std::string_view target, bool* found,
                                         DictEntry* out) const {
    // Byte range of this anchor segment: [anchor_offset, next anchor offset or anchor table start).
    const size_t seg_begin = anchor_offsets_[anchor_idx];
    const bool is_last = anchor_idx + 1 == anchor_offsets_.size();
    const size_t seg_end =
            is_last ? (block_.size() - kNAnchorsBytes - anchor_offsets_.size() * kAnchorOffBytes)
                    : anchor_offsets_[anchor_idx + 1];

    // Fallback: open() has already verified anchor monotonicity; this additionally guards against seg_end<seg_begin underflow/out-of-range read.
    if (seg_end < seg_begin || seg_end > block_.size()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict_block: anchor segment range invalid");
    }
    ByteSource src(block_.subslice(seg_begin, seg_end - seg_begin));
    std::string prev; // the first entry in the segment is an anchor, prev_term=""
    while (!src.eof()) {
        // Key-first: decode only the (front-coded) term key, then decide whether
        // the body is worth materializing. Non-matching entries skip their body
        // entirely -- with anchor_interval=16 that turns ~16 body decodes per
        // lookup into 1 (the matched entry) or 0 (a miss).
        DictEntry e;
        size_t body_start = 0;
        uint64_t entry_total = 0;
        RETURN_IF_ERROR(
                decode_dict_entry_key(&src, std::string_view(prev), &e, &body_start, &entry_total));
        if (e.term == target) {
            RETURN_IF_ERROR(decode_dict_entry_rest(&src, tier_, body_start, entry_total, &e));
            *found = true;
            *out = std::move(e);
            return Status::OK();
        }
        if (std::string_view(e.term) > target) {
            *found = false; // already past target; entries are sorted so it does not exist
            return Status::OK();
        }
        // Before target: skip the body but keep the key as the front-coding base.
        RETURN_IF_ERROR(skip_dict_entry_body(&src, body_start, entry_total));
        prev = std::move(e.term);
    }
    *found = false;
    return Status::OK();
}

Status DictBlockReader::find_term(std::string_view target, bool* found, DictEntry* out) const {
    if (found == nullptr || out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("dict_block: found / out is null");
    }
    *found = false;
    size_t anchor_idx = 0;
    if (!locate_anchor(target, &anchor_idx)) {
        return Status::OK();
    }
    return scan_from_anchor(anchor_idx, target, found, out);
}

Status DictBlockReader::visit_prefix_range(std::string_view prefix,
                                           const std::function<bool(std::string_view)>& accept_key,
                                           const std::function<Status(DictEntry&&, bool*)>& on_hit,
                                           bool* prefix_exhausted) const {
    if (!on_hit || prefix_exhausted == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "dict_block: null visit_prefix_range args");
    }
    *prefix_exhausted = false;
    if (anchor_offsets_.empty()) {
        return Status::OK(); // empty block: nothing to enumerate
    }

    // Anchor-jump: start at the anchor segment that may contain prefix. Earlier
    // segments hold only terms < prefix (every term is < the next anchor term
    // <= prefix), so they are skipped without any decode. An empty prefix or one
    // sorting before the first anchor starts at anchor 0.
    size_t anchor_idx = 0;
    if (!prefix.empty()) {
        locate_anchor(prefix, &anchor_idx); // false leaves anchor_idx at 0
    }

    // Scan from the chosen anchor to the end of the entries region: the prefix
    // range may span several anchor segments. Anchor entries are encoded with
    // prefix_len=0, so a single running key reconstructs every term correctly
    // even as the scan crosses segment boundaries.
    const size_t seg_begin = anchor_offsets_[anchor_idx];
    const size_t entries_end =
            block_.size() - kNAnchorsBytes - anchor_offsets_.size() * kAnchorOffBytes;
    if (entries_end < seg_begin || entries_end > block_.size()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict_block: entries region range invalid");
    }

    ByteSource src(block_.subslice(seg_begin, entries_end - seg_begin));
    return walk_entries(
            &src, tier_,
            [&](std::string_view term) {
                // Still before the range: only inside the anchor segment that straddles prefix.
                if (term < prefix) {
                    return WalkStep::kSkip;
                }
                // Sorted: no further matches here or later.
                if (!term.starts_with(prefix)) {
                    return WalkStep::kStop;
                }
                // Key-only rejection: never pay for this entry's body.
                return accept_key && !accept_key(term) ? WalkStep::kSkip : WalkStep::kVisit;
            },
            on_hit, prefix_exhausted);
}

Status DictBlockReader::visit_term_range(std::string_view lower_inclusive,
                                         std::optional<std::string_view> upper_exclusive,
                                         const std::function<bool(std::string_view)>& accept_key,
                                         const std::function<Status(DictEntry&&, bool*)>& on_hit,
                                         bool* range_exhausted) const {
    if (!on_hit || range_exhausted == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "dict_block: null visit_term_range args");
    }
    *range_exhausted = false;
    if (upper_exclusive.has_value() && *upper_exclusive <= lower_inclusive) {
        *range_exhausted = true;
        return Status::OK();
    }
    if (anchor_offsets_.empty()) {
        return Status::OK();
    }

    size_t anchor_idx = 0;
    if (!lower_inclusive.empty()) {
        locate_anchor(lower_inclusive, &anchor_idx);
    }
    const size_t seg_begin = anchor_offsets_[anchor_idx];
    const size_t entries_end =
            block_.size() - kNAnchorsBytes - anchor_offsets_.size() * kAnchorOffBytes;
    if (entries_end < seg_begin || entries_end > block_.size()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dict_block: entries region range invalid");
    }

    ByteSource src(block_.subslice(seg_begin, entries_end - seg_begin));
    return walk_entries(
            &src, tier_,
            [&](std::string_view term) {
                if (term < lower_inclusive) {
                    return WalkStep::kSkip;
                }
                if (upper_exclusive.has_value() && term >= *upper_exclusive) {
                    return WalkStep::kStop;
                }
                return accept_key && !accept_key(term) ? WalkStep::kSkip : WalkStep::kVisit;
            },
            on_hit, range_exhausted);
}

} // namespace doris::snii::format

namespace doris::snii::testing {
namespace {
std::atomic<uint64_t>& dict_decode_atomic() {
    static std::atomic<uint64_t> counter {0};
    return counter;
}
} // namespace

uint64_t dict_decode_counter() {
    return dict_decode_atomic().load(std::memory_order_relaxed);
}

void reset_dict_decode_counter() {
    dict_decode_atomic().store(0, std::memory_order_relaxed);
}

void note_dict_block_decode() {
    dict_decode_atomic().fetch_add(1, std::memory_order_relaxed);
}

} // namespace doris::snii::testing
