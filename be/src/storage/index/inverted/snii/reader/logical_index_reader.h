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
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"
#include "storage/index/inverted/snii/common/slice.h"
#include "storage/index/inverted/snii/format/bsbf.h"
#include "storage/index/inverted/snii/format/core_metadata.h"
#include "storage/index/inverted/snii/format/dict_block.h"
#include "storage/index/inverted/snii/format/dict_block_directory.h"
#include "storage/index/inverted/snii/format/dict_entry.h"
#include "storage/index/inverted/snii/format/format_constants.h"
#include "storage/index/inverted/snii/format/metadata_blob.h"
#include "storage/index/inverted/snii/format/sampled_term_index.h"
#include "storage/index/inverted/snii/format/stats_block.h"
#include "storage/index/inverted/snii/io/file_reader.h"

// LogicalIndexReader -- read-side counterpart of LogicalIndexWriter for one
// logical index. It owns decoded Core, SampledTermIndex, and DICT block-directory
// state from one adjacent metadata group, and resolves a query term to its
// DictEntry through the documented lookup flow:
//   XFilter (reject absent) -> SampledTermIndex (candidate block ordinal) ->
//   DICT block directory (block range) -> resident small-DICT block or one
//   range read of the DICT block -> DictBlockReader::find_term.
//
// lookup() also returns the block's frq_base/prx_base (captured by the
// DictBlockReader) so callers can resolve a pod_ref entry's absolute .frq/.prx
// offsets via the writer's contract. Both deltas index into the SAME
// interleaved posting region (prx_base == frq_base; the prx span precedes the
// frq span):
//   abs_frq = posting_region.offset + frq_base + entry.frq_off_delta
//   abs_prx = posting_region.offset + prx_base + entry.prx_off_delta
//
// The reader retains no raw metadata-group bytes after open.
namespace doris::snii::io {
class BatchRangeFetcher;
}

namespace doris::snii::format {
class NormsPodReader;
class NullBitmapReader;
} // namespace doris::snii::format

namespace roaring {
class Roaring;
} // namespace roaring

namespace doris::snii::reader {

// Forward-declared: this widely-included header only names DictBlockCache* and
// shared_ptr<const DecodedDictBlock>*; the full definitions are pulled into the
// .cpp and into tests that construct a cache. Keeps the request-scoped cache
// header out of the ~500 TUs that transitively include this one.
struct DecodedDictBlock;
class DictBlockCache;

enum class LogicalIndexOpenMode : uint8_t {
    kQuery,
    kCompaction,
};

struct DictBlockScanMemory {
    uint64_t decode_bytes = 0;
    uint64_t entries_bytes = 0;
};

struct NullDocidsScanMemory {
    uint64_t frame_bytes = 0;
    uint64_t output_bytes = 0;
};

class LogicalIndexReader {
    struct BatchLookupCandidate {
        size_t term_index = 0;
        uint32_t ordinal = 0;
    };
    struct BatchLookupGroup {
        uint32_t ordinal = 0;
        size_t begin = 0;
        size_t end = 0;
    };
    struct PendingBatchLookupBlock {
        size_t group_index = 0;
        format::BlockRef ref;
        size_t handle = 0;
    };

public:
    LogicalIndexReader() = default;

    // Parses one mandatory Core/STI/DBD metadata group and binds the reader to
    // file_reader. The reader retains decoded state, not the input byte slices.
    // Every section the Core references must end at or before `sections_end`, where
    // the container's metadata begins.
    static Status open(io::FileReader* file_reader, Slice core_frame, Slice sti_blob,
                       Slice dbd_blob, uint64_t sections_end, LogicalIndexReader* out,
                       LogicalIndexOpenMode open_mode = LogicalIndexOpenMode::kQuery);

    // Resolves term to a DictEntry. *found=false when the term is absent (XFilter
    // rejection, out-of-range sample, or DICT-block miss). On a hit, *entry is
    // filled and *frq_base / *prx_base carry the candidate block's bases.
    //
    // `cache` is an optional REQUEST-SCOPED DictBlockCache: when a single query
    // threads one cache through its per-term lookups, an on-demand DICT block hit
    // by several terms is decoded once instead of once per term. nullptr keeps the
    // pre-existing behavior (each lookup materializes its own block). The cache is
    // caller-owned, single-threaded, and never mutates this (const) reader.
    Status lookup(std::string_view term, bool* found, format::DictEntry* entry, uint64_t* frq_base,
                  uint64_t* prx_base, DictBlockCache* cache = nullptr) const;

    // Whether a term may be in the dictionary, decided by the resident filter and the sampled
    // term index alone, without any read; false means the term is absent.
    Status may_contain(std::string_view term, bool* maybe_present) const;

    struct BatchLookupResult {
        bool found = false;
        format::DictEntry entry;
        uint64_t frq_base = 0;
        uint64_t prx_base = 0;
    };

    // Resolves one sorted, duplicate-free term batch. Terms are first mapped to
    // candidate DICT ordinals through the same XFilter/STI path as lookup(), then
    // distinct on-demand blocks are fetched concurrently in bounded waves.
    // Results stay aligned with `terms`; absent terms have found=false.
    Status lookup_batch(const std::vector<std::string>& terms,
                        std::vector<BatchLookupResult>* results) const;

    class BatchLookupState {
    public:
        BatchLookupState() = default;
        BatchLookupState(const BatchLookupState&) = delete;
        BatchLookupState& operator=(const BatchLookupState&) = delete;
        BatchLookupState(BatchLookupState&&) = default;
        BatchLookupState& operator=(BatchLookupState&&) = default;

        bool done() const { return next_group_ == groups_.size() && wave_ == nullptr; }

    private:
        friend class LogicalIndexReader;
        const LogicalIndexReader* owner_ = nullptr;
        const std::vector<std::string>* terms_ = nullptr;
        std::vector<BatchLookupResult>* results_ = nullptr;
        std::vector<BatchLookupCandidate> candidates_;
        std::vector<BatchLookupGroup> groups_;
        std::vector<PendingBatchLookupBlock> pending_;
        size_t next_group_ = 0;
        const io::BatchRangeFetcher* wave_ = nullptr;
    };

    // Prepares without I/O and resolves resident blocks immediately. The reader,
    // terms and results must outlive state; terms must remain unchanged.
    Status prepare_lookup_batch(const std::vector<std::string>& terms,
                                std::vector<BatchLookupResult>* results,
                                BatchLookupState* state) const;
    // Registers the next wave without I/O. Flush the same fetcher before
    // consuming this state, and consume every registered state before clearing it.
    Status prepare_lookup_wave(BatchLookupState* state, io::BatchRangeFetcher* fetcher) const;
    // Copies resolved entries into results; no result borrows the fetcher's bytes.
    Status consume_lookup_wave(BatchLookupState* state, const io::BatchRangeFetcher& fetcher) const;

    // One enumerated term whose key has the requested prefix, with its DictEntry
    // and the owning DICT block's frq/prx bases (for posting resolution).
    struct PrefixHit {
        std::string term;
        format::DictEntry entry;
        uint64_t frq_base = 0;
        uint64_t prx_base = 0;
    };

    using PrefixHitVisitor = std::function<Status(PrefixHit&& hit, bool* stop)>;

    // Ordered term enumeration: every term with `prefix`, in lexicographic order,
    // by seeking the start DICT block via the SampledTermIndex and scanning
    // forward across contiguous blocks until the terms pass the prefix range.
    // Empty prefix enumerates all terms. This is the contiguous-DICT-block design
    // the term-anchor layout was built for (MATCH_PHRASE_PREFIX / prefix / range
    // queries). The visitor form avoids materializing all hits when callers only
    // need a bounded expansion.
    // `accept_key`, when set, is a key-only predicate: a term it rejects is skipped before its
    // dictionary entry body is decoded, so a caller that keeps few of the terms (a regexp or
    // wildcard expansion over the whole dictionary) does not pay a body decode for every term.
    // `required_text`, when set, is a byte string every accepted term holds; with it the walk
    // visits only the DICT blocks the gram summary names for it (dict_gram_summary.h), so the
    // blocks without the text are neither fetched, decompressed nor scanned. `bounded` says the
    // visitor may stop the walk early; such a walk, and one over a prefix range, opens its first
    // block before it reads the summary.
    Status visit_prefix_terms(std::string_view prefix, const PrefixHitVisitor& visitor,
                              DictBlockCache* cache = nullptr,
                              const std::function<bool(std::string_view term)>& accept_key = {},
                              std::string_view required_text = {}, bool bounded = false) const;
    Status visit_term_range(std::string_view lower_inclusive,
                            std::optional<std::string_view> upper_exclusive,
                            const PrefixHitVisitor& visitor, DictBlockCache* cache = nullptr) const;
    Status prefix_terms(std::string_view prefix, std::vector<PrefixHit>* const out,
                        int32_t max_terms = 0, DictBlockCache* cache = nullptr) const;

    // ---- Sequential whole-dictionary access (T2.3, compaction index merge) ----
    // Number of DICT blocks in this index (0 for an empty dictionary).
    uint32_t n_dict_blocks() const { return dbd_.n_blocks(); }
    // Decodes EVERY entry of DICT block `ordinal` in lexicographic order into
    // *entries (each self-contained, owning its term and any inline posting
    // bytes) and returns the block's frq/prx bases. One block is materialized
    // at a time so a full-dictionary scan (SniiSegmentTermCursor) holds a single
    // block's entries, never the whole vocabulary. ordinal must be
    // < n_dict_blocks().
    Status decode_dict_block(uint32_t ordinal, std::vector<format::DictEntry>* entries,
                             uint64_t* frq_base, uint64_t* prx_base) const;
    // Returns conservative pre-allocation charges for the on-demand block decode
    // and its fully materialized DictEntry vector. Compaction cursors reserve both
    // before decoding so MEM_LIMIT_EXCEEDED is returned before the normal block
    // allocations whenever the shared merge cap cannot admit them.
    Status dict_block_scan_memory(uint32_t ordinal, DictBlockScanMemory* out) const;

    // Resolves a pod_ref entry's absolute .frq / .prx window byte range,
    // validating the locator against the posting_region length (defends against
    // corrupt entries: prelude_len > frq_len underflow, or off_delta+len past the
    // region). Both windows resolve against the single posting_region. *abs_off
    // is the absolute file offset of the window (after prelude); *len its byte
    // length.
    Status resolve_frq_window(const format::DictEntry& entry, uint64_t frq_base, uint64_t* abs_off,
                              uint64_t* len) const;
    Status resolve_prx_window(const format::DictEntry& entry, uint64_t prx_base, uint64_t* abs_off,
                              uint64_t* len) const;

    const format::SectionRefs& section_refs() const { return core_.section_refs; }
    const format::StatsBlock& stats() const { return core_.stats; }
    // Bounds on the df of this index's most common terms, resident since the segment was
    // opened. Lets a caller decide a term is too common to be worth reading without issuing
    // the dictionary read that would tell it exactly how common. Empty on indexes written
    // before the digest existed, in which case there is no bound and df must be read.
    const format::HighDfTerms& high_df_terms() const { return core_.high_df_terms; }
    format::IndexTier tier() const { return tier_; }
    bool has_positions() const { return has_positions_; }
    // Whether BM25 norms exist: current writers emit them for analyzed indexes with positions,
    // either one byte per row or, as sparse norms, one byte per non-NULL row.
    bool has_norms() const {
        return core_.section_refs.norms.length != 0 || core_.section_refs.sparse_norms.length != 0;
    }
    LogicalIndexOpenMode open_mode() const { return open_mode_; }
    // The chunking scheme of a gram-family index, read back from the core metadata this segment
    // carries. It is what the query side compiles a LIKE / REGEXP pattern against, so a pattern
    // is always derived with the very scheme the writer used, whatever the index policy says
    // today. nullopt means the index is not gram family and no pattern may be pushed down to it.
    const std::optional<segment_v2::gram::GramScheme>& gram_scheme() const {
        return core_.gram_scheme;
    }
    io::FileReader* reader() const { return reader_; }

    // Returns a reader with one norm byte per row. The first call reads and
    // validates the section, expanding sparse norms with kNullRowNorm on the NULL
    // rows; later calls share the immutable reader-owned bytes. Those loaded
    // bytes are reserved in memory_usage() before this LogicalIndexReader enters
    // the searcher cache, so lazy loading cannot make the cache under-report its
    // eventual resident size.
    Status open_norms(format::NormsPodReader* out) const;
    // Compaction scans one source norm vector at a time. This charge matches the
    // reader's full cache accounting; release_compaction_norms() drops the loaded
    // frame after its values have been scattered into destination vectors.
    size_t compaction_norms_cache_charge() const { return norms_reserved_charge_; }
    void release_compaction_norms() const;

    // Reads and validates the sparse null-bitmap side POD, then returns its
    // docids in ascending order. Work is O(null_count), not O(doc_count), which
    // lets compaction remap NULL rows without scanning the complete document
    // domain. A missing section is valid only when StatsBlock::null_count is 0.
    using NullDocidsDecodeReservation = std::function<Status(uint64_t bytes)>;
    Status read_null_docids(std::vector<uint32_t>* out,
                            const NullDocidsDecodeReservation& reserve_decode =
                                    NullDocidsDecodeReservation()) const;
    // Reads the NULL rows into *out with the checks read_null_docids() makes. An index
    // without the section leaves *out empty.
    Status read_null_bitmap(roaring::Roaring* out) const;
    Status null_docids_scan_memory(NullDocidsScanMemory* out) const;
    size_t memory_usage() const;

    // Keeps the results of exact lookups in an on-demand dictionary for the queries that share
    // this reader, so a hot term's next lookup skips the read, zstd and CRC of its DICT block.
    // The cache is bounded and memory_usage() reserves its whole footprint, so enable it before
    // the reader is charged and shared. A resident dictionary does not need it.
    void enable_term_lookup_cache();

private:
    struct NormsCacheState;
    struct TermLookupCache;

    Status read_dense_norms(std::vector<uint8_t>* bytes, format::NormsPodReader* out) const;
    Status read_sparse_norms(std::vector<uint8_t>* dense, format::NormsPodReader* out) const;
    // Reads and validates the null bitmap. *present is false when the index has
    // no section, which is valid only when it counts no NULL row.
    Status open_null_bitmap(const NullDocidsDecodeReservation& reserve_decode,
                            format::NullBitmapReader* out, bool* present) const;
    // The last NULL row must lie in the document domain.
    Status check_last_null_row(uint32_t last_null_row) const;
    // A DICT block must be the one its directory entry names: it holds the recorded entry count
    // and starts with the sampled term of its ordinal. Another valid block passes its own
    // checksum, and a lookup in it misses terms that exist.
    Status check_dict_block(uint32_t ordinal, const format::BlockRef& ref,
                            const format::DictBlockReader& block) const;
    io::FileReader* reader_ = nullptr;
    format::IndexTier tier_ = format::IndexTier::kT1;
    bool has_positions_ = false;
    LogicalIndexOpenMode open_mode_ = LogicalIndexOpenMode::kQuery;
    format::CoreMetadata core_;
    format::SampledTermIndexReader sti_;
    format::DictBlockDirectoryReader dbd_;
    format::BsbfHeader bsbf_header_; // resident header (from section ref)
    bool has_bsbf_ = false;
    // L0 tiering: when the bsbf section is small (<= kBsbfResidentMaxBytes) its
    // whole bitset is loaded here at open -> in-memory probe, no per-lookup
    // round. Larger filters keep only the parsed header here, so the small
    // header enters Doris searcher cache and lookup reads just one 32-byte body
    // block for an L1 probe.
    bool bsbf_resident_ = false;
    std::vector<uint8_t> bsbf_resident_bitset_;

    // Small DICT blocks are opened once with the index so exact lookups avoid an
    // otherwise serial S3 round for the term dictionary. Empty means the
    // dictionary exceeded the resident threshold and lookup/prefix enumeration
    // read blocks on demand. Each DictBlockReader holds a Slice into the owning
    // bytes.
    struct ResidentDictBlock {
        std::vector<uint8_t> bytes;
        format::DictBlockReader reader;
    };
    Status load_resident_dict_blocks();
    Status load_resident_bsbf();
    // Reads the gram summary and names the blocks that can hold every gram of `text`
    // (DictGramSummaryReader::candidate_blocks); the index must have the section. *blocks is
    // empty for a section version this reader does not read.
    Status dict_gram_candidates(std::string_view text, std::vector<uint64_t>* blocks) const;
    // Resolves the DictBlockReader for `ordinal`. Resident blocks return a pointer
    // into the reader-owned resident set with *pin left null (stable for the reader
    // lifetime). On-demand blocks are decoded (optionally via the request-scoped
    // `cache`) into a heap-allocated DecodedDictBlock; *pin holds it alive so *out
    // never dangles under a later cache eviction. Callers must keep *pin alive for
    // as long as they use *out.
    Status dict_block_reader_for_ordinal(uint32_t ordinal, DictBlockCache* cache,
                                         std::shared_ptr<const DecodedDictBlock>* pin,
                                         const format::DictBlockReader** out) const;
    Status locate_candidate_dict_block(std::string_view term, bool* maybe_present,
                                       uint32_t* ordinal) const;
    // Groups the candidate terms by DICT block. With `kept_results`, a term whose lookup the term
    // lookup cache kept is resolved into it and joins no group.
    Status collect_batch_lookup_groups(const std::vector<std::string>& terms,
                                       std::vector<BatchLookupCandidate>* candidates,
                                       std::vector<BatchLookupGroup>* groups,
                                       std::vector<BatchLookupResult>* kept_results) const;
    static Status resolve_batch_lookup_entries(const std::vector<std::string>& terms,
                                               const std::vector<BatchLookupCandidate>& candidates,
                                               const BatchLookupGroup& group,
                                               const format::DictBlockReader& block_reader,
                                               std::vector<BatchLookupResult>* results);
    // The term lookup cache: whether `term`'s lookup is kept (copied into *out), and keeping one.
    bool find_kept_lookup(std::string_view term, BatchLookupResult* out) const;
    void keep_lookup(std::string_view term, bool found, const format::DictEntry& entry,
                     uint64_t frq_base, uint64_t prx_base) const;
    void keep_group_lookups(const BatchLookupState& state, const BatchLookupGroup& group) const;

    std::vector<ResidentDictBlock> resident_dict_blocks_;
    std::shared_ptr<NormsCacheState> norms_cache_;
    size_t norms_reserved_charge_ = 0;
    std::shared_ptr<TermLookupCache> term_lookups_;
};

// Test-only instrumentation seam: the number of DICT blocks visit_prefix_terms has opened since
// the process started, so a test can assert that the gram summary skipped the rest.
uint64_t prefix_walk_block_count();

// Checks that every section a Core references ends at or before `sections_end`, where the
// container's metadata begins. A section past it would read metadata or another index's bytes.
Status check_section_refs(const format::SectionRefs& sections, uint64_t sections_end);

} // namespace doris::snii::reader
