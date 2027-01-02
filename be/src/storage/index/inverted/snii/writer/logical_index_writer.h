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

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/status.h"
#include "storage/index/inverted/snii/encoding/byte_sink.h"
#include "storage/index/inverted/snii/format/core_metadata.h"
#include "storage/index/inverted/snii/format/dict_block.h"
#include "storage/index/inverted/snii/format/dict_block_directory.h"
#include "storage/index/inverted/snii/format/dict_entry.h"
#include "storage/index/inverted/snii/format/dict_gram_summary.h"
#include "storage/index/inverted/snii/format/format_constants.h"
#include "storage/index/inverted/snii/format/metadata_blob.h"
#include "storage/index/inverted/snii/format/prx_pod.h"
#include "storage/index/inverted/snii/format/sampled_term_index.h"
#include "storage/index/inverted/snii/format/stats_block.h"
#include "storage/index/inverted/snii/io/file_writer.h"
#include "storage/index/inverted/snii/writer/memory_reporter.h"
#include "storage/index/inverted/snii/writer/spillable_byte_buffer.h"
#include "storage/index/inverted/snii/writer/spimi_term_buffer.h"
#include "storage/index/inverted/snii/writer/term_posting_source.h"

// Builds one logical index's posting region, DICT blocks, and metadata using offsets relative to that region. POD-backed terms append [prx][frq] spans in term order; inline terms keep their bytes in DICT entries. The container writer resolves absolute file offsets.
namespace doris::snii::writer {

class SniiStreamedIndexSession;
class StreamingTermEncoder;

struct SerializedMetadataGroup {
    std::vector<uint8_t> core;
    std::vector<uint8_t> sampled_term_index;
    std::vector<uint8_t> dict_block_directory;
};

// Inputs describing one logical index to be written.
struct SniiIndexInput {
    uint64_t index_id = 0;
    std::string index_suffix;
    format::IndexConfig config = format::IndexConfig::kDocsPositions;
    uint32_t doc_count = 0;
    std::vector<uint32_t> null_docids;
    // Per-doc 1-byte encoded norm (length doc_count); only consumed when the
    // config has scoring. May be empty otherwise.
    std::vector<uint8_t> encoded_norms;
    // Streaming merge sessions declare norms up front but supply them only before finish,
    // after rebuilding them alongside postings. The writer validates their size at finalize.
    bool write_norms = false;
    // Zstd levels for the dict-block whole-block compression and the
    // .prx window auto mode (both default 3 == the historical constants).
    // Higher levels trade import CPU for size; decode speed is unaffected.
    int dict_block_zstd_level = 3;
    int prx_zstd_level = 3;
    // Internal writer policy. Production callers keep the reader limits; unit
    // tests may only tighten them to exercise extreme-window behavior without
    // allocating hundreds of MiB.
    format::PrxWindowLimits prx_window_limits = format::kReaderPrxWindowLimits;
    // When set, the .prx windows of the index share one format::PrxZstdBudget, which replaces
    // prx_window_limits.zstd_min_saving_percent.
    bool prx_zstd_budget = false;
    // Lexicographically sorted terms with ascending-docid postings. Used when
    // `term_source` is null (callers that already hold a materialized vector,
    // e.g. unit tests). The writer reads but does not retain these.
    std::vector<TermPostings> terms;
    // Optional streaming term source. When non-null, the writer DRAINS it via
    // SpimiTermBuffer::for_each_term_sorted so that only one term's postings is
    // materialized at a time (avoiding the full TermPostings vector and its
    // second-copy peak). `terms` is ignored when this is set. The buffer is
    // consumed (emptied) by build(); the caller must keep it alive until build()
    // returns and must not reuse it afterwards.
    SpimiTermBuffer* term_source = nullptr;
    // Target DICT block size in bytes; a block is cut once its estimate reaches
    // this. 0 uses kDefaultTargetDictBlockBytes. Smaller values yield more blocks
    // (and a finer-grained sampled-term index).
    uint32_t target_dict_block_bytes = 0;
    // Whether to write the DICT gram summary (format/dict_gram_summary.h), which lets a
    // wildcard or regexp expansion skip the blocks without the literal it needs.
    bool dict_gram_summary = true;
    // Maximum resident capacity of the staged DICT region before it spills.
    // Ordinary builds keep the default unlimited local cap and use their shared
    // spill-threshold reporter. Streamed compaction sets a bounded watermark so
    // reclaimable DICT blocks cannot consume the hard-capped term workspace.
    uint64_t dict_resident_cap_bytes = std::numeric_limits<uint64_t>::max();
    // Optional writer-level build-RAM reporter (one per SniiCompoundWriter = one
    // segment inverted index). When non-null, the dict buffer reports its REAL
    // resident-byte deltas (positive on grow, negative on spill). The SPIMI side
    // (arena + slot index) reports through the SAME reporter, injected directly at
    // the term_source's construction by the caller. null in bench / unit tests -> no
    // reporting. NEVER report live_bytes_ (a gated estimate); report
    // arena_bytes()+slot_of_+dict ram_bytes_.
    MemoryReporter* mem_reporter = nullptr;
    // Present when the dictionary was generated by a gram-family tokenizer.
    std::optional<segment_v2::gram::GramScheme> gram_scheme;
    // stop-gram: a term whose df exceeds this many documents keeps its dictionary entry
    // (term key + df, marked posting_dropped) but has no posting list written. 0 disables.
    //
    // The caller owns the policy, because the safety argument is the caller's: dropping a
    // posting turns the term into one that matches every document, which is sound only
    // where the index is an approximate filter whose candidates get re-checked. The
    // caller is also the one that knows doc_count and can decide a row floor, so it hands
    // down an absolute document count rather than a ratio.
    //
    // Measured motivation: on real log text the terms above the query-side cost gate's
    // threshold are 0.7% of the vocabulary and hold 88.6% of the posting entries, and the
    // gate already refuses to read every one of them.
    uint32_t stop_gram_df_threshold = 0;
};

// Move-only ownership of a NULL-docid allocation and its precharged bytes.
// Reservation is declared first so destruction always frees the vector before
// returning its charge. Move assignment is intentionally forbidden because its
// default member order would release the destination charge before its vector.
class TrackedNullDocids {
public:
    explicit TrackedNullDocids(std::vector<uint32_t>&& docids) : docids_(std::move(docids)) {}
    TrackedNullDocids(MemoryReporter::Reservation&& reservation, std::vector<uint32_t>&& docids)
            : reservation_(std::move(reservation)), docids_(std::move(docids)) {}

    TrackedNullDocids(const TrackedNullDocids&) = delete;
    TrackedNullDocids& operator=(const TrackedNullDocids&) = delete;
    TrackedNullDocids(TrackedNullDocids&&) noexcept = default;
    TrackedNullDocids& operator=(TrackedNullDocids&&) = delete;

    bool empty() const { return docids_.empty(); }
    size_t size() const { return docids_.size(); }
    const uint32_t* data() const { return docids_.data(); }
    uint32_t operator[](size_t index) const { return docids_[index]; }
    auto begin() const { return docids_.begin(); }
    auto end() const { return docids_.end(); }

    void release() {
        std::vector<uint32_t>().swap(docids_);
        reservation_.reset();
    }

private:
    MemoryReporter::Reservation reservation_;
    std::vector<uint32_t> docids_;
};

// Move-only ownership of a destination norms allocation and its precharged
// bytes. Streamed sessions adopt both together so the vector remains accounted
// for until the writer has materialized the norms section.
class TrackedEncodedNorms {
public:
    explicit TrackedEncodedNorms(std::vector<uint8_t>&& norms) : norms_(std::move(norms)) {}
    TrackedEncodedNorms(MemoryReporter::Reservation&& reservation, std::vector<uint8_t>&& norms)
            : reservation_(std::move(reservation)), norms_(std::move(norms)) {}

    TrackedEncodedNorms(const TrackedEncodedNorms&) = delete;
    TrackedEncodedNorms& operator=(const TrackedEncodedNorms&) = delete;
    TrackedEncodedNorms(TrackedEncodedNorms&&) noexcept = default;
    TrackedEncodedNorms& operator=(TrackedEncodedNorms&&) = delete;

    bool empty() const { return norms_.empty(); }
    size_t size() const { return norms_.size(); }
    uint8_t operator[](size_t index) const { return norms_[index]; }
    auto begin() const { return norms_.begin(); }
    auto end() const { return norms_.end(); }

    void release() {
        std::vector<uint8_t>().swap(norms_);
        reservation_.reset();
    }

private:
    friend class SniiStreamedIndexSession;
    MemoryReporter::Reservation reservation_;
    std::vector<uint8_t> norms_;
};

// Term-level frequency statistics: sum(freqs) in one fused scan. The on-disk
// format stores no per-term stats (dict entries carry only df); the total only
// feeds the stats block's sum_total_term_freq (BM25 avgdl).
struct FreqStats {
    uint64_t total_freq = 0;
};

// Builds and holds the section bytes + meta sub-sections for one logical index.
class LogicalIndexWriter {
public:
    LogicalIndexWriter(const SniiIndexInput& in, TrackedNullDocids null_docids);
    // Out-of-line: stream_state_ points at the private nested BlockState, which
    // is incomplete here (unique_ptr needs the complete type at destruction).
    ~LogicalIndexWriter();

    // Builds DICT blocks, the interleaved posting region, sampled-term index, dict
    // directory, stats and bsbf. The posting region is written STRAIGHT into
    // `posting_out` as terms are produced (no temp round-trip for the bulk); the
    // orchestrator captures its absolute offset/length from posting_out->bytes_written()
    // around this call. Must be called once before the accessors below. Returns
    // InvalidArgument on a null sink or inconsistent input (e.g. norms/doc_count
    // mismatch when scoring is enabled, or non-ascending docids).
    Status build(io::FileWriter* posting_out);

    // Streamed three-phase alternative to build() (T2.1, the compaction index
    // merge fast path): the CALLER produces terms one at a time (k-way merge
    // over source segments) instead of handing the writer a term source.
    //   begin_streamed(sink) -> push_term(tp) x N -> finish_streamed()
    // push_term funnels through the SAME process_term choke point build()
    // drains through (bigram prune gates, shape validation, encode), and the
    // setup/finalize steps are shared with build() -- so the produced bytes are
    // IDENTICAL to a build() fed the same terms in the same order (the T2
    // byte-golden invariant). A writer instance runs EXACTLY ONE session:
    // build() and begin_streamed are mutually exclusive, push_term after
    // finish_streamed and a second finish_streamed are errors -- a half-fed
    // session can never masquerade as a sealed index (crash-safety invariant 6).
    // Failure poisons the session: any push_term/finish_streamed/build failure
    // past entry validation (e.g. a posting-sink append error mid-encode) moves
    // the writer to a terminal failed state where every subsequent
    // push_term/finish_streamed/build/begin_streamed is rejected, so a caller
    // that swallows an error can never seal (or re-claim) a corrupt index.
    // Entry rejections themselves (term-order / postings-shape / phase checks)
    // do not poison an active session EXCEPT postings-shape violations, which
    // fail inside the shared process_term and conservatively poison too; only
    // the term-order guard is explicitly recoverable (see the UT contract).
    Status begin_streamed(io::FileWriter* posting_out);
    // Consumes tp synchronously. Entry validation: terms must arrive in STRICTLY
    // increasing lexicographic order (the one invariant process_term cannot see
    // -- DICT blocks, the sampled term index and the reader's binary search all
    // assume it; equal terms are rejected too, the upstream merge must have
    // combined duplicates). The streaming encoder rejects invalid per-term
    // posting shapes. Returns InvalidArgument on any violation.
    Status push_term(StreamedTermPostings&& tp);
    Status finish_streamed();

    // DICT region byte length (relative; orchestrator decides its absolute offset). The
    // DICT region (zstd-compressed blocks) is built into a tiered buffer during build()
    // -- it must land contiguously AFTER the posting region (streamed concurrently), so
    // it cannot stream directly. The buffer stays in RAM while small (spill-only build)
    // and spills to a temp once it crosses the RAM cap (bounded peak RSS for a huge
    // dict). Its bytes are emitted via stream_dict_region_into below. The posting region
    // went straight to the output during build(), so it has no length accessor here --
    // the orchestrator measures it directly. norms stays in RAM (1 byte/doc).
    uint64_t dict_region_size() const { return dict_buf_.size(); }
    const std::vector<uint8_t>& norms_bytes() const { return norms_section_; }
    const std::vector<uint8_t>& null_bitmap_bytes() const { return null_bitmap_section_; }
    // Block-split bloom XFilter blob ([28B header][bitset]); empty when no terms.
    const std::vector<uint8_t>& bsbf_bytes() const { return bsbf_bytes_; }
    bool has_bsbf() const { return bsbf_built_; }
    void release_bsbf_bytes();
    // DICT gram summary section; absent when disabled or when it could not skip blocks.
    const std::vector<uint8_t>& dict_gram_summary_bytes() const { return gram_summary_bytes_; }
    bool has_dict_gram_summary() const { return gram_summary_built_; }
    // Called once the section is placed or known to be absent. The index holds no optional memory
    // from then on.
    void release_dict_gram_summary_bytes();
    void release_null_bitmap_bytes();
    void release_norms_bytes();
    bool has_null_bitmap() const { return !null_bitmap_section_.empty(); }

    // Streams the DICT region (RAM or spilled temp) into the append-only container
    // after its posting region.
    Status stream_dict_region_into(io::FileWriter* out) {
        return dict_buf_.stream_into_and_release(out);
    }

    bool has_prx() const { return has_prx_; }
    bool has_norms() const { return has_norms_; }
    // Whether norms_bytes() holds sparse norms, which the core metadata references in their own
    // field. Set by finalize_build().
    bool has_sparse_norms() const { return sparse_norms_; }
    format::IndexTier tier() const { return tier_; }
    uint64_t index_id() const { return index_id_; }
    const std::string& index_suffix() const { return index_suffix_; }
    // Dictionary entries written without a posting list (stop-gram). Non-zero raises
    // kFeatureDroppedPostings on the container's directory.
    uint64_t dropped_posting_terms() const { return dropped_posting_terms_; }

    // Builds the three mandatory v1 metadata blobs. The orchestrator writes them
    // contiguously as Core -> STI -> DBD and publishes their absolute references
    // only after all three appends succeed.
    Status finish_metadata(const format::SectionRefs& abs_refs, uint64_t dict_region_offset,
                           SerializedMetadataGroup* out) const;

private:
    friend class SniiStreamedIndexSession;

    // One DICT block's directory record. The block's serialized bytes are appended to
    // the in-RAM dict buffer as soon as the block is cut; only this compact summary
    // (offset within the dict region + length + entry count + checksum) is kept to
    // build the DICT block directory at finish_metadata time. The absolute file offset is
    // computed as dict_region_offset + rel_offset.
    struct BlockRecord {
        uint64_t rel_offset = 0; // byte offset of this block within the dict region
        uint64_t length = 0;     // ON-DISK block length (compressed when flags&kZstd)
        uint32_t n_entries = 0;
        uint32_t checksum = 0;   // crc32c of the UNCOMPRESSED block bytes
        uint8_t flags = 0;       // block_ref_flags::* (kZstd when block is compressed)
        uint64_t uncomp_len = 0; // uncompressed block length (when flags&kZstd)
        std::string first_term;
    };

    // Shared entry/exit of build() and the streamed session, extracted so the
    // two paths are byte-identical BY CONSTRUCTION (not by parallel-maintained
    // copies). prepare_build validates the sink/norms/CommonGrams identity and
    // anchors the posting region; finalize_build re-checks the stats-dependent
    // CommonGrams invariants, seals the dict buffer and materializes
    // stats/norms/null-bitmap/BSBF.
    Status prepare_build(io::FileWriter* posting_out);
    Status finalize_build();
    // Encodes the norms section, dense or sparse; part of finalize_build().
    Status build_norms_section();
    // Iterates terms (from the streaming source or the materialized vector),
    // splitting DICT blocks by target size and filling PODs + blocks_.
    Status build_blocks();
    // Per-term driver shared by every producer. It validates the term, opens a
    // block if needed, encodes it, and cuts the block at the target size.
    struct BlockState;
    Status process_term(StreamedTermPostings& tp, BlockState* st);
    Status reserve_term_hash_for_append();
    // Region-relative byte count of the posting bytes written so far (the offset basis
    // for frq_base/prx_base + frq_off_delta/prx_off_delta). During build() the only
    // writes to posting_out_ are this index's posting region, so the count is the
    // output offset advanced since the region began.
    uint64_t posting_size() const { return posting_out_->bytes_written() - posting_off0_; }
    // Serializes the current open block, streams its bytes into the dict scratch
    // file, and records a compact directory entry (no block bytes retained).
    Status flush_block(format::DictBlockBuilder* block, std::string first_term);
    Status flush_streamed_block(BlockState* state);
    Status flush_streamed_block_bytes(BlockState* state);
    // Collects the grams of a key of the block being built (dict_gram_summary.h).
    Status collect_term_grams(std::string_view term);
    // Heap bytes held by the block's gram set and codes.
    size_t block_gram_bytes() const;
    void release_block_grams();
    // Reserves gram memory before it grows, or gives the summary up (see the definition).
    Status reserve_gram_bytes(MemoryReporter::Reservation* reservation, uint64_t peak,
                              uint64_t summary_bytes, bool* reserved);
    // Folds the grams of the block just flushed into the gram summary.
    Status fold_block_grams();
    // Drops the summary for this index (the gram limit, or memory it cannot get or keep).
    void abandon_gram_summary();
    void remove_optional_holder();
    // Reserves mandatory build/finalize memory; a null reporter charges nothing.
    Status reserve_required_bytes(MemoryReporter::Reservation* reservation, uint64_t bytes);
    // The same for the sections built after the last DICT block (see the definition).
    Status reserve_section_bytes(MemoryReporter::Reservation* reservation, uint64_t bytes);
    // Serializes the summary at finalize, or leaves it out (see the definition).
    Status build_dict_gram_summary_section();
    Status build_streamed_dictionary(BlockState* state, PostingByteBuffer* plain);

    uint64_t index_id_;
    std::string index_suffix_;
    format::IndexConfig index_config_;
    format::IndexTier tier_;
    bool has_prx_;
    bool has_norms_;
    bool sparse_norms_ = false;
    uint32_t doc_count_;
    TrackedNullDocids null_docids_;
    const std::vector<TermPostings>& terms_; // materialized fallback (may be empty)
    SpimiTermBuffer* term_source_;           // streaming source (null => use terms_)
    uint64_t term_count_ = 0;                // distinct terms actually consumed
    uint64_t dropped_posting_terms_ = 0;     // of which posting_dropped (stop-gram)
    const std::vector<uint8_t>& encoded_norms_;
    std::optional<segment_v2::gram::GramScheme> gram_scheme_;
    // See SniiIndexInput::stop_gram_df_threshold. 0 leaves every posting list in place.
    uint32_t stop_gram_df_threshold_ = 0;

    // High-df digest, built as terms stream past. See format::HighDfTerms for what a reader
    // does with it, and note_high_df_term for how it is maintained.
    struct HighDfEntry {
        uint32_t df = 0;
        uint64_t term_hash = 0;
    };
    // Derived from this segment's own doc_count, so the digest scales with the index rather
    // than with a configured constant: a small segment records the terms that are common
    // FOR IT, which is the only sense in which "common" means anything to a cost gate.
    uint32_t high_df_floor_ = 0;
    std::vector<HighDfEntry> high_df_terms_; // min-heap on df, capped
    void note_high_df_term(uint64_t term_hash, uint32_t df);
    void finish_high_df_digest(format::HighDfTerms* out) const;

    uint32_t target_dict_block_bytes_;
    // Zstd levels (dict whole-block / prx auto mode), from SniiIndexInput.
    int dict_block_zstd_level_ = 3;
    int prx_zstd_level_ = 3;
    format::PrxWindowLimits prx_window_limits_ = format::kReaderPrxWindowLimits;
    // The windows of the index share it when SniiIndexInput::prx_zstd_budget is set.
    format::PrxZstdBudget prx_zstd_budget_;
    // The DICT region (zstd-compressed blocks) is staged here as blocks flush. It must
    // land contiguously AFTER the posting region (which streams concurrently to the
    // output), so it cannot stream directly; the orchestrator streams it into the
    // container right after the posting region. It has NO independent local cap -- it
    // spills to a temp via the writer's shared tracked-memory budget (the
    // MemoryReporter from SniiIndexInput, null off-Doris). This reporter covers
    // explicitly reserved structures; codec-local scratch remains governed by
    // its format window limits rather than being represented as a whole-writer
    // RSS hard cap.
    MemoryReporter* memory_reporter_ = nullptr;
    SpillableByteBuffer dict_buf_;
    // The interleaved [prx][frq] posting region streams STRAIGHT into the container
    // output during build() -- no temp. posting_out_ is the container writer (borrowed
    // for the duration of build); posting_off0_ is its absolute offset when this index's
    // region began, so posting_size() = bytes_written() - posting_off0_.
    io::FileWriter* posting_out_ = nullptr;
    uint64_t posting_off0_ = 0;
    MemoryReporter::Reservation norms_section_reservation_;
    std::vector<uint8_t> norms_section_;
    MemoryReporter::Reservation null_bitmap_section_reservation_;
    std::vector<uint8_t> null_bitmap_section_;

    std::vector<BlockRecord> blocks_;
    MemoryReporter::Reservation term_hashes_reservation_;
    MemoryReporter::Reservation bsbf_bytes_reservation_;
    // One 8-byte XXH64 (seed 0) filter key per term, collected during the build pass
    // so the whole-vocabulary string copy is never retained.
    std::vector<uint64_t> term_hashes_;
    format::StatsBlock stats_;
    std::vector<uint8_t> bsbf_bytes_; // serialized block-split bloom XFilter section
    bool bsbf_built_ = false;
    // DICT gram summary: the builder lives through the build pass, the serialized section
    // from finalize_build until the compound writer has placed it.
    bool dict_gram_summary_enabled_ = true;
    // The most the summary may hold: unlimited under a spill-threshold reporter, a share of the
    // cap under a hard limit (dict_gram_summary_budget_bytes).
    uint64_t gram_summary_budget_bytes_ = std::numeric_limits<uint64_t>::max();
    format::DictGramSummaryBuilder gram_summary_;
    MemoryReporter::Reservation gram_summary_reservation_;
    // The gram codes of the open block's keys so far, each once, folded into the summary when the
    // block is cut; the set keeps them distinct while the keys stream past.
    std::vector<uint32_t> block_gram_codes_;
    format::DictGramSet block_gram_set_;
    MemoryReporter::Reservation block_gram_reservation_;
    MemoryReporter::Reservation gram_summary_bytes_reservation_;
    // Lets the reporter ask for the summary's memory back. Set only under a hard limit; the reporter
    // of an import may be gone before this writer.
    std::optional<MemoryReporter::OptionalHolder> optional_holder_;
    std::vector<uint8_t> gram_summary_bytes_;
    bool gram_summary_built_ = false;

    // Streamed-session state (T2.1). kIdle until build()/begin_streamed claims
    // the writer; build() jumps straight to kFinished on completion so the two
    // entry points can never interleave on one instance (single-session
    // invariant). kFailed is the poison state: any failure PAST entry
    // validation (process_term inside push_term, build_blocks inside build(),
    // flush/finalize inside either finish path) may have left partial posting
    // bytes in the sink or partial term state (term_hashes_/stats_), so the
    // writer transitions to kFailed and every subsequent
    // push/finish/build/begin is rejected -- a half-fed session can never
    // masquerade as a sealed index (crash-safety invariant 6), and a dirty
    // writer can never be re-claimed for a second session. Pure entry
    // rejections (phase check, term-order guard, prepare_build validation)
    // mutate nothing and therefore do NOT poison.
    enum class StreamPhase : uint8_t { kIdle, kActive, kFinished, kFailed };
    StreamPhase stream_phase_ = StreamPhase::kIdle;
    std::unique_ptr<BlockState> stream_state_; // live only while kActive
    std::string last_pushed_term_;             // strict term-order entry guard
    bool has_pushed_term_ = false;

    friend class StreamingTermEncoder;
};

// TEST-ONLY observability seam (mirrors the reader-side decode-counter and the
// SPIMI vocab-materialization patterns). term_freq_scans() returns a
// process-global count of term-level fused freqs scans. Ordinary terms call
// fuse_freq_stats exactly once; complete CommonGrams entries call it zero times.
// note_term_freq_scan() bumps the counter; reset_term_freq_scans() zeroes it
// between tests; fuse_freq_stats_for_test() exposes the real fused helper so
// pure boundary tests exercise production code. Process-global; reset between
// tests. Not part of the production API.
namespace testing {
void note_term_freq_scan();
uint64_t term_freq_scans();
void reset_term_freq_scans();
FreqStats fuse_freq_stats_for_test(const std::vector<uint32_t>& freqs);
} // namespace testing

} // namespace doris::snii::writer
