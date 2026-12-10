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

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "common/status.h"
#include "storage/index/inverted/snii/bkd/bkd_index_block.h"
#include "storage/index/inverted/snii/bkd/bkd_types.h"
#include "storage/index/inverted/snii/bkd/leaf_codec.h"
#include "storage/index/inverted/snii/common/slice.h"
#include "storage/index/inverted/snii/io/file_reader.h"

// Forward-declare the CRoaring C++ bitmap so this header stays free of the
// (large) roaring include, exactly as format/null_bitmap.h does.
namespace roaring {
class Roaring;
} // namespace roaring

// Reads BKD sections using the decoded index and leaf codec.
namespace doris::snii::bkd {

// Caller-owned buffers reused across queries. A new scratch is also valid for any query.
struct BkdQueryScratch {
    // Raw bytes of the leaves currently being examined, as read from bkd_data.
    std::vector<uint8_t> leaf_bytes;
    // The boundary-leaf decode (values + doc ids). Keeps its capacity across
    // leaves.
    DecodedLeafBlock decoded;
    // The whole-leaf-hit decode (doc ids only).
    std::vector<uint32_t> doc_ids;
    std::vector<LeafValueRun> runs;
    // Doc ids gathered across consecutive whole-leaf hits, SORTED before they
    // reach the bitmap. Leaves are ordered by value, so their doc ids arrive in
    // arbitrary order, and roaring inserts sorted input far more cheaply.
    std::vector<uint32_t> gathered;
    // Ping-pong buffer for the radix sort of `gathered`.
    std::vector<uint32_t> radix_scratch;
    // A wide range sets the doc ids of its whole-leaf hits here instead of sorting them: one bit
    // per doc id, in whole roaring containers of 1024 words.
    std::vector<uint64_t> doc_bits;
    // The image `doc_bits` is loaded into a bitmap through.
    std::vector<char> bitmap_image;
    // lookup_many's probe values, ordered and deduplicated internally.
    std::vector<Slice> probes;
};

// Holds a validated, immutable bkd_index and a borrowed FileReader for bkd_data. The file must outlive this reader; queries use caller-owned scratch for concurrent access.
class BkdReader {
public:
    // Validates section extents and the full bkd_index before publishing the reader. Unsupported versions return INVERTED_INDEX_NOT_SUPPORTED; malformed data returns INVERTED_INDEX_FILE_CORRUPTED, leaving out unchanged.
    // `doc_id_end` is the segment's row count. A query that meets a leaf doc id at or past it
    // fails with INVERTED_INDEX_FILE_CORRUPTED instead of returning a row the segment does not have.
    static Status open(io::FileReader* file, const BkdSections& sections, uint32_t doc_id_end,
                       std::unique_ptr<BkdReader>* out);

    // Reads all of bkd_data, at most 1 MiB at a time, and compares it with `expected`, the container
    // directory's crc32c, because a flipped leaf byte can still decode to wrong rows. A mismatch
    // returns INVERTED_INDEX_FILE_CORRUPTED, and a failed read or a status other than OK from
    // `before_read`, called before each read, is returned as it is. A nonzero `cache_block_size`
    // keeps every read inside one block of that size, counted from the start of the file, so each
    // file cache block is read from the copy that a leaf read inside it would use.
    Status check_data_crc32c(uint32_t expected, const std::function<Status()>& before_read,
                             uint64_t cache_block_size) const;

    ~BkdReader() = default;

    BkdReader(const BkdReader&) = delete;
    BkdReader& operator=(const BkdReader&) = delete;

    // Finds matching doc IDs in one pass; an empty bound is unbounded. Non-empty bounds must be KeyCoder-encoded for the index field type; hits is cleared, and scratch can be reused across calls.
    Status range(Slice lower, bool lower_inclusive, Slice upper, bool upper_inclusive,
                 roaring::Roaring* hits) const;
    Status range(Slice lower, bool lower_inclusive, Slice upper, bool upper_inclusive,
                 roaring::Roaring* hits, BkdQueryScratch* scratch) const;

    // Sorts and deduplicates values, then reads each matching leaf once. Clears hits before collecting the union of matching doc IDs.
    Status lookup_many(const std::vector<Slice>& values, roaring::Roaring* hits) const;
    Status lookup_many(const std::vector<Slice>& values, roaring::Roaring* hits,
                       BkdQueryScratch* scratch) const;

    // Estimates point count from the resident directory without leaf reads. Whole leaves count exactly; each partial boundary leaf contributes half its count, and an impossible range returns zero.
    Status estimate_cardinality(Slice lower, bool lower_inclusive, Slice upper,
                                bool upper_inclusive, uint64_t* out) const;

    // Everything the validated bkd_index header records, including the
    // field_type a caller resolves its KeyCoder from.
    // The file this reader was opened against. Callers that resolved an extent
    // from the SAME container (a blob index's null-bitmap sub-file) must read
    // through THIS reader, not through whatever IndexFileReader they happen to
    // hold: a searcher-cache hit can outlive the IndexFileReader that opened it,
    // and the caller's own may never have been init()-ed.
    io::FileReader* reader() const { return file_; }

    const BkdIndexHeader& header() const { return block_.header(); }

    uint64_t data_length() const { return sections_.data_length; }

    uint64_t point_count() const { return block_.header().point_count; }
    uint32_t doc_count() const { return block_.header().doc_count; }
    uint32_t leaf_count() const { return block_.leaf_count(); }
    // An empty index has no bounds.
    bool empty() const { return block_.empty(); }

    // Smallest / largest indexed value as sortable bytes. DORIS_CHECKs !empty().
    Slice min_value() const { return block_.min_value(); }
    Slice max_value() const { return block_.max_value(); }

    // Includes this object and its decoded index arrays.
    size_t memory_usage() const { return sizeof(*this) + block_.heap_bytes(); }

private:
    BkdReader(io::FileReader* file, const BkdSections& sections, uint32_t doc_id_end);

    // Reads the extents of leaves [first, end), which lie next to each other in bkd_data, as
    // established by the validated directory.
    Status read_leaves(uint32_t first, uint32_t end, std::vector<uint8_t>* buffer) const;
    // Decodes the whole-leaf hits between two boundary leaves into `hits`.
    Status add_whole_leaves(uint32_t first, uint32_t end, roaring::Roaring* hits,
                            BkdQueryScratch* scratch) const;

    // Decodes and filters a boundary leaf, which may contain both matching and non-matching values.
    Status scan_boundary_leaf(uint32_t index, Slice lower, bool lower_inclusive, Slice upper,
                              bool upper_inclusive, roaring::Roaring* hits,
                              BkdQueryScratch* scratch) const;

    io::FileReader* const file_;
    const BkdSections sections_;
    // Every doc id a query returns is below this.
    const uint32_t doc_id_end_;
    // The whole hot sub-file, decoded once. Immutable, owns its arrays, holds no
    // cursor.
    BkdIndexBlockReader block_;
};

} // namespace doris::snii::bkd
