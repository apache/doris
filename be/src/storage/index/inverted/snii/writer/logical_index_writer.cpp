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

#include "storage/index/inverted/snii/writer/logical_index_writer.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdlib>
#include <limits>
#include <memory>
#include <span>
#include <utility>

#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>

#include "storage/index/inverted/snii/common/slice.h"
#include "storage/index/inverted/snii/encoding/crc32c.h"
#include "storage/index/inverted/snii/encoding/varint.h"
#include "storage/index/inverted/snii/encoding/zstd_codec.h"
#include "storage/index/inverted/snii/format/bsbf.h"
#include "storage/index/inverted/snii/format/dict_block.h"
#include "storage/index/inverted/snii/format/dict_block_directory.h"
#include "storage/index/inverted/snii/format/frq_pod.h"
#include "storage/index/inverted/snii/format/norms_pod.h"
#include "storage/index/inverted/snii/format/null_bitmap.h"
#include "storage/index/inverted/snii/format/prx_pod.h"
#include "storage/index/inverted/snii/writer/posting_prx_encoder.h"
#include "storage/index/inverted/snii/writer/posting_window_emitter.h"
#include "util/debug_points.h"

namespace doris::snii::writer {

using format::BlockRef;
using format::DictBlockBuilder;
using format::DictBlockDirectoryBuilder;
using format::DictEntry;
using format::DictEntryEnc;
using format::DictEntryKind;
using format::SampledTermIndexBuilder;
using format::SectionRefs;

namespace {

// Target false-positive probability for the block-split bloom XFilter. Sizes
// the filter via Parquet OptimalNumOfBytes; L0 keeps the probe in memory and L1
// keeps the per-query cost at one 32-byte block.
constexpr double kBsbfFpp = 0.01;
// Force-raw level for .frq dd regions. Their plaintext is PFOR-bit-packed
// doc-deltas -- already high-entropy, so zstd shrinks ~30 MB of input by
// <0.1 MiB while burning ~0.4s CPU (and an extra crc pass over the compressed
// bytes) at 5M. We force raw here and keep zstd only on .prx (which compresses
// ~77%). Output stays self-describing: the region meta records zstd=false.
constexpr int kRawFrqRegion = 0;
// zstd level for whole-DICT-block compression comes from
// SniiIndexInput::dict_block_zstd_level (default 3: ~40% on the 64KiB
// front-coded blocks at ~120 MiB/s encode / ~600 MiB/s decode; higher levels
// trade import CPU for size, decode speed unchanged). The level and the
// .prx auto level are caller-tunable.

using format::FrqRegionMeta;

Status compress_inline_dictionary_bytes(PostingByteBuffer* plain, int level,
                                        PostingByteBuffer* output,
                                        const std::function<bool()>& reclaim_optional = nullptr) {
    if (plain->spilled()) {
        return compress_posting_bytes(plain, level, output);
    }
    // Ordinary dictionary blocks keep the existing one-shot ZSTD bytes. Their
    // complete input is already resident and bounded; admit output and context
    // before entering the existing compressor.
    const size_t context_bytes =
            ZSTD_estimateCCtxSize_usingCParams(ZSTD_getCParams(level, plain->size(), 0));
    if (ZSTD_isError(context_bytes)) {
        return Status::InternalError("dictionary zstd: {}", ZSTD_getErrorName(context_bytes));
    }
    auto scratch = plain->reporter() == nullptr ? MemoryReporter::Reservation()
                                                : plain->reporter()->make_postings_reservation();
    if (plain->reporter() != nullptr) {
        const uint64_t required = context_bytes + ZSTD_compressBound(plain->size());
        Status status = scratch.set_bytes(required);
        if (status.is<ErrorCode::MEM_LIMIT_EXCEEDED>() && reclaim_optional && reclaim_optional()) {
            status = scratch.set_bytes(required);
        }
        RETURN_IF_ERROR(status);
    }
    std::vector<uint8_t> compressed;
    const auto bytes = plain->resident_bytes();
    RETURN_IF_ERROR(zstd_compress(Slice(bytes.data(), bytes.size()), level, &compressed));
    Status append_status = output->append(compressed);
    if (append_status.is<ErrorCode::MEM_LIMIT_EXCEEDED>() && reclaim_optional &&
        reclaim_optional()) {
        append_status = output->append(compressed);
    }
    return append_status;
}

// Single-pass term-level freq statistics: total_freq (running sum), reused by
// validate_term (has_prx position-count budget) and stats_.sum_total_term_freq.
FreqStats fuse_freq_stats(const std::vector<uint32_t>& freqs) {
#ifdef BE_TEST
    testing::note_term_freq_scan();
#endif
    FreqStats fs;
    for (uint32_t f : freqs) {
        fs.total_freq += f;
    }
    return fs;
}

// Default window doc count by df: high-df windowed terms combine kFrqBaseUnit
// units into larger (kAdaptiveWindowDocs) windows. PRX limits may subsequently
// recut one of these default windows at document boundaries.
uint32_t adaptive_window_docs(uint32_t df) {
    return df >= format::kAdaptiveWindowDfThreshold ? format::kAdaptiveWindowDocs
                                                    : format::kFrqBaseUnit;
}

bool fits_prx_window_shape(uint64_t doc_count, uint64_t position_count,
                           const format::PrxWindowLimits& limits) {
    return doc_count <= limits.max_docs && position_count <= limits.max_positions;
}

} // namespace

// The DD region and the PRX window of a slim term. The terms of a dictionary block share them, so
// that a term with few postings allocates nothing.
struct LogicalIndexWriter::SlimTermBuffers {
    // The document count and at most two PFOR runs of 32-bit deltas.
    static constexpr size_t kMaxFrqBytes = format::kSlimDfThreshold * sizeof(uint32_t) + 16;
    // Covers this object, the buffers of small windows and the entry's own fields.
    static constexpr uint64_t kReservedBytes = 8192;

    explicit SlimTermBuffers(MemoryReporter* memory_reporter)
            : prx(memory_reporter, /*keep_small_buffers=*/true) {
        static_assert(sizeof(SlimTermBuffers) + kMaxFrqBytes + kSmallPrxWindowBytes <
                      kReservedBytes);
        frq.reserve(kMaxFrqBytes);
    }

    ByteSink frq;
    PostingPrxEncoder prx;
};

// The only encoder for TermPostingSource input. It borrows the block's reusable
// buffers, streams PRX windows directly to the final sink, and stages grouped DD
// regions without retaining the complete term.
class StreamingTermEncoder {
public:
    StreamingTermEncoder(LogicalIndexWriter* writer, StreamedTermPostings* postings,
                         bool term_has_prx, TermPostingBuffer* buffer, uint64_t frq_base,
                         uint64_t prx_base)
            : writer_(writer),
              postings_(postings),
              stop_gram_df_threshold_(writer->stop_gram_df_threshold_),
              term_has_prx_(term_has_prx),
              buffer_(buffer),
              frq_base_(frq_base),
              prx_base_(prx_base),
              offset_reservation_(writer->memory_reporter_ == nullptr
                                          ? MemoryReporter::Reservation()
                                          : writer->memory_reporter_->make_postings_reservation()),
              slim_reservation_(writer->memory_reporter_ == nullptr
                                        ? MemoryReporter::Reservation()
                                        : writer->memory_reporter_->make_postings_reservation()) {
        DCHECK(buffer_->empty());
    }

    ~StreamingTermEncoder() {
        buffer_->clear_reuse_and_release_excess(format::kAdaptiveWindowDfThreshold);
        if (slim_ != nullptr) {
            slim_->prx.clear();
        }
    }

    // Appends the DD and PRX bytes an inline entry carries. Any other entry has none.
    Status append_inline_fields(PostingByteBuffer* output, uint64_t* frq_length,
                                uint64_t* prx_length) {
        *frq_length = 0;
        *prx_length = 0;
        if (!inline_) {
            return Status::OK();
        }
        *frq_length = slim_->frq.size();
        RETURN_IF_ERROR(output->append(slim_->frq.buffer()));
        if (term_has_prx_) {
            *prx_length = slim_->prx.size();
            RETURN_IF_ERROR(slim_->prx.copy_to(output));
        }
        return Status::OK();
    }

    Status encode(DictEntry* entry, FreqStats* stats) {
        if (writer_->memory_reporter_ != nullptr) {
            RETURN_IF_ERROR(slim_reservation_.set_bytes(
                    LogicalIndexWriter::SlimTermBuffers::kReservedBytes));
        }
        if (postings_->source == nullptr) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: streamed term has a null posting source");
        }
        if (writer_->has_prx_ && !postings_->retain_positions) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: a positional index term must retain positions");
        }
#ifdef BE_TEST
        testing::note_term_freq_scan();
#endif
        bool exhausted = false;
        // With stop-gram on, the first fill has to be large enough to settle the question
        // outright. The decision is only free before a window is emitted: once posting
        // bytes are appended to the region they cannot be taken back, so pulling
        // threshold+1 documents up front buys an exact answer at zero wasted bytes. The
        // buffer holds one term at a time, so the extra documents are a bounded cost.
        const uint32_t first_fill =
                stop_gram_df_threshold_ > 0
                        ? std::max(format::kAdaptiveWindowDfThreshold, stop_gram_df_threshold_ + 1)
                        : format::kAdaptiveWindowDfThreshold;
        RETURN_IF_ERROR(fill(first_fill, &exhausted));
        // total_docs_ is now min(first_fill, df), and first_fill > threshold, so this is
        // true exactly when df > threshold.
        if (stop_gram_df_threshold_ > 0 && total_docs_ > stop_gram_df_threshold_) {
            return encode_dropped(entry, stats, exhausted);
        }
        if (exhausted && buffer_->document_count() < format::kAdaptiveWindowDfThreshold) {
            entry->term = std::move(postings_->term);
            entry->df = total_docs_;
            RETURN_IF_ERROR(encode_small(entry));
            *stats = stats_;
            return Status::OK();
        }

        if (!buffer_->empty()) {
            RETURN_IF_ERROR(encode_windowed_buffer(format::kAdaptiveWindowDocs));
        }
        while (!exhausted) {
            RETURN_IF_ERROR(fill(format::kAdaptiveWindowDocs, &exhausted));
            if (!buffer_->empty()) {
                RETURN_IF_ERROR(encode_windowed_buffer(format::kAdaptiveWindowDocs));
            }
        }

        entry->term = std::move(postings_->term);
        entry->df = total_docs_;
        RETURN_IF_ERROR(finish_windowed(entry));
        *stats = stats_;
        return Status::OK();
    }

private:
    // stop-gram. Drains the source without encoding anything: the posting bytes are the
    // saving and are deliberately not written, but the source still has to be consumed
    // because a streaming source shares one cursor with the terms that follow, and the df
    // has to come out exact because it is what the reader's cost gate sees. The entry
    // that remains carries the term key and the df, which is what keeps "matches every
    // document" distinguishable from "absent from the dictionary".
    Status encode_dropped(DictEntry* entry, FreqStats* stats, bool exhausted) {
        while (!exhausted) {
            RETURN_IF_ERROR(fill(format::kAdaptiveWindowDocs, &exhausted));
        }
        entry->term = std::move(postings_->term);
        entry->df = total_docs_;
        entry->posting_dropped = true;
        ++writer_->dropped_posting_terms_;
        *stats = stats_;
        return Status::OK();
    }

    Status fill(uint32_t target_docs, bool* exhausted) {
        buffer_->clear_reuse();
        *exhausted = false;
        RETURN_IF_ERROR(postings_->source->fill(target_docs, buffer_, exhausted));
        const size_t count = buffer_->document_count();
        if (count > target_docs) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: posting source exceeded target_docs");
        }
        if (!*exhausted && count != target_docs) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: posting source returned a short non-terminal fill");
        }
        if (count == 0 && !*exhausted) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: posting source returned empty before EOF");
        }
        return validate_and_accumulate();
    }

    // Where each document's positions begin in the buffered run. Only windows need it.
    Status build_position_offsets() {
        const auto freqs = buffer_->freqs();
        const size_t count = freqs.size() + 1;
        if (count > position_offsets_.capacity()) {
            MemoryReporter::Reservation replacement;
            if (writer_->memory_reporter_ != nullptr) {
                RETURN_IF_ERROR(offset_reservation_.prepare_replacement(count * sizeof(uint32_t),
                                                                        &replacement));
            }
            position_offsets_.reserve(count);
            if (writer_->memory_reporter_ != nullptr) {
                offset_reservation_ = std::move(replacement);
            }
        }
        position_offsets_.resize(count);
        position_offsets_[0] = 0;
        for (size_t doc = 0; doc < freqs.size(); ++doc) {
            position_offsets_[doc + 1] = position_offsets_[doc] + freqs[doc];
        }
        return Status::OK();
    }

    WindowEmitter& emitter() {
        if (!emitter_.has_value()) {
            emitter_.emplace(WindowEmitterOptions {
                    .posting_out = writer_->posting_out_,
                    .posting_region_offset = writer_->posting_off0_,
                    .frq_base = frq_base_,
                    .prx_base = prx_base_,
                    .has_prx = term_has_prx_,
                    .prx_zstd_level = writer_->prx_zstd_level_,
                    .prx_window_limits = writer_->prx_window_limits_,
                    .memory_reporter = writer_->memory_reporter_,
            });
        }
        return *emitter_;
    }

    Status validate_and_accumulate() {
        const auto docids = buffer_->docids();
        const auto freqs = buffer_->freqs();
        const uint64_t position_count = buffer_->position_count();
        if (postings_->retain_positions && freqs.size() != docids.size()) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: positioned source must provide one freq per docid");
        }
        if (!postings_->retain_positions && !freqs.empty() && freqs.size() != docids.size()) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: docs-only source freqs must be empty or parallel");
        }
        if (postings_->retain_positions && position_count > std::numeric_limits<uint32_t>::max()) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: one source fill exceeds uint32 position offsets");
        }
        // One fused pass serves both the positions-count validation and the
        // frequency statistics below. fill() has already capped the buffer at
        // target_docs (at most the adaptive window sizes), so a uint64 sum of
        // uint32 frequencies cannot overflow within one fill; the per-term
        // accumulation below keeps its overflow check.
        uint64_t fill_freq_sum = 0;
        for (const uint32_t freq : freqs) {
            fill_freq_sum += freq;
        }
        if (postings_->retain_positions) {
            if (fill_freq_sum != position_count) {
                return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                        "logical_index: source positions count must equal sum(freqs)");
            }
        } else {
            if (position_count != 0) {
                return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                        "logical_index: docs-only source must not provide positions");
            }
        }

        for (uint32_t docid : docids) {
            if (last_docid_.has_value() && docid <= *last_docid_) {
                return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                        "logical_index: source docids must be strictly ascending");
            }
            if (docid >= writer_->doc_count_) {
                return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                        "logical_index: source docid must be less than doc_count");
            }
            last_docid_ = docid;
        }
        if (docids.size() > std::numeric_limits<uint32_t>::max() - total_docs_) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: source document count exceeds uint32");
        }
        total_docs_ += static_cast<uint32_t>(docids.size());

        if (freqs.empty()) {
            if (docids.size() > std::numeric_limits<uint64_t>::max() - stats_.total_freq) {
                return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                        "logical_index: source total frequency overflow");
            }
            stats_.total_freq += docids.size();
        } else {
            if (fill_freq_sum > std::numeric_limits<uint64_t>::max() - stats_.total_freq) {
                return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                        "logical_index: source total frequency overflow");
            }
            stats_.total_freq += fill_freq_sum;
        }
        return Status::OK();
    }

    Status encode_small(DictEntry* entry) {
        if (total_docs_ >= format::kSlimDfThreshold ||
            (term_has_prx_ &&
             !fits_prx_window_shape(total_docs_, stats_.total_freq, writer_->prx_window_limits_))) {
            RETURN_IF_ERROR(encode_windowed_buffer(adaptive_window_docs(total_docs_)));
            return finish_windowed(entry);
        }

        if (writer_->slim_term_buffers_ == nullptr) {
            writer_->slim_term_buffers_ = std::make_unique<LogicalIndexWriter::SlimTermBuffers>(
                    writer_->memory_reporter_);
        }
        slim_ = writer_->slim_term_buffers_.get();
        PostingPrxEncoder& slim_prx = slim_->prx;
        if (term_has_prx_) {
            PostingPositionView positions {
                    .flat = buffer_->positions_spooled() ? std::span<const uint32_t> {}
                                                         : buffer_->positions_flat(),
                    .buffer = buffer_->positions_spooled() ? buffer_ : nullptr,
                    .offset = 0,
                    .count = buffer_->position_count(),
            };
            format::PrxWindowBuildOutcome outcome = format::PrxWindowBuildOutcome::kBuilt;
            RETURN_IF_ERROR(slim_prx.build(positions, buffer_->freqs(), -writer_->prx_zstd_level_,
                                           writer_->prx_window_limits_, &outcome));
            if (outcome == format::PrxWindowBuildOutcome::kNeedsSplit) {
                slim_prx.clear();
                RETURN_IF_ERROR(encode_windowed_buffer(format::kFrqBaseUnit));
                return finish_windowed(entry);
            }
        }

        ByteSink& slim_frq = slim_->frq;
        slim_frq.clear();
        FrqRegionMeta dd_meta;
        RETURN_IF_ERROR(format::build_dd_region(buffer_->docids(), /*win_base=*/0, kRawFrqRegion,
                                                &slim_frq, &dd_meta));
        entry->enc = DictEntryEnc::kSlim;
        entry->dd_meta = dd_meta;
        if (slim_frq.size() <= format::kDefaultInlineThreshold) {
            entry->kind = DictEntryKind::kInline;
            inline_ = true;
            return Status::OK();
        }

        entry->kind = DictEntryKind::kPodRef;
        if (term_has_prx_) {
            const uint64_t prx_off = writer_->posting_size();
            RETURN_IF_ERROR(slim_prx.stream_into(writer_->posting_out_));
            slim_prx.clear();
            entry->prx_off_delta = prx_off - prx_base_;
            entry->prx_len = writer_->posting_size() - prx_off;
        }
        const uint64_t frq_off = writer_->posting_size();
        RETURN_IF_ERROR(writer_->posting_out_->append(slim_frq.view()));
        entry->frq_off_delta = frq_off - frq_base_;
        entry->frq_len = writer_->posting_size() - frq_off;
        return Status::OK();
    }

    Status encode_windowed_buffer(uint32_t unit) {
        DCHECK_GT(unit, 0);
        if (term_has_prx_) {
            RETURN_IF_ERROR(build_position_offsets());
        }
        for (size_t begin = 0; begin < buffer_->document_count(); begin += unit) {
            const size_t count =
                    std::min(buffer_->document_count() - begin, static_cast<size_t>(unit));
            const auto offsets =
                    term_has_prx_
                            ? std::span<const uint32_t>(position_offsets_).subspan(begin, count + 1)
                            : std::span<const uint32_t> {};
            const auto positions =
                    term_has_prx_ && !buffer_->positions_spooled()
                            ? buffer_->positions_flat().subspan(
                                      offsets.front(),
                                      static_cast<size_t>(offsets.back() - offsets.front()))
                            : std::span<const uint32_t> {};
            RETURN_IF_ERROR(emitter().emit_window(PostingRunView {
                    .docids = buffer_->docids().subspan(begin, count),
                    .freqs = buffer_->freqs().empty() ? std::span<const uint32_t> {}
                                                      : buffer_->freqs().subspan(begin, count),
                    .position_offsets = offsets,
                    .positions_flat = positions,
                    .position_buffer =
                            term_has_prx_ && buffer_->positions_spooled() ? buffer_ : nullptr,
            }));
        }
        return Status::OK();
    }

    Status finish_windowed(DictEntry* entry) {
        TermAggregateStats emitted_stats;
        RETURN_IF_ERROR(emitter().finish_term(entry, &emitted_stats));
        DCHECK_EQ(emitted_stats.df, total_docs_);
        DCHECK_EQ(emitted_stats.total_freq, stats_.total_freq);
        return Status::OK();
    }

    LogicalIndexWriter* writer_;
    StreamedTermPostings* postings_;
    uint32_t stop_gram_df_threshold_ = 0;
    bool term_has_prx_ = false;
    TermPostingBuffer* buffer_;
    LogicalIndexWriter::SlimTermBuffers* slim_ = nullptr; // set for a slim term only
    uint64_t frq_base_ = 0;
    uint64_t prx_base_ = 0;
    MemoryReporter::Reservation offset_reservation_;
    MemoryReporter::Reservation slim_reservation_;
    // Built for the first window. Most terms have none.
    std::optional<WindowEmitter> emitter_;
    std::vector<uint32_t> position_offsets_;
    // Whether the entry keeps the slim DD region and PRX window inline.
    bool inline_ = false;
    FreqStats stats_;
    std::optional<uint32_t> last_docid_;
    uint32_t total_docs_ = 0;
};

namespace testing {
#ifdef BE_TEST
namespace {
// Function-local-static op-count seam backing term_freq_scans(). One atomic,
// relaxed: the writer build path is single-threaded, so only the COUNT matters,
// not ordering (the atomic keeps it race-clean if a test ever parallelizes).
std::atomic<uint64_t>& term_freq_scan_counter() {
    static std::atomic<uint64_t> counter {0};
    return counter;
}
} // namespace
#endif

void note_term_freq_scan() {
#ifdef BE_TEST
    term_freq_scan_counter().fetch_add(1, std::memory_order_relaxed);
#endif
}
uint64_t term_freq_scans() {
#ifdef BE_TEST
    return term_freq_scan_counter().load(std::memory_order_relaxed);
#else
    return 0;
#endif
}
void reset_term_freq_scans() {
#ifdef BE_TEST
    term_freq_scan_counter().store(0, std::memory_order_relaxed);
#endif
}

// Forwards to the real fused helper so pure boundary tests exercise production
// code (not a test-local re-implementation).
FreqStats fuse_freq_stats_for_test(const std::vector<uint32_t>& freqs) {
    return fuse_freq_stats(freqs);
}
} // namespace testing

// The df above which a term enters the high-df digest, or 0 to build no digest at all.
//
// Two indexes get no digest, and for the same reason -- nothing would ever read it:
//
//   - Anything that is not gram family. The digest exists solely so the gram query's cost
//     gate can bound a node without reading df, and no other query path consults it. An
//     ordinary full-text index would pay its bytes and its cycles for a structure it can
//     never use.
//   - A segment smaller than the divisor. Its floor would have to be clamped up to 1, at
//     which point "common" means "occurs twice" and the digest fills with terms that bound
//     nothing useful. The reader stands down at the same size (its ceiling lands at 0 and
//     the gate falls back), and so does stop-gram.
uint32_t high_df_floor_for(const SniiIndexInput& in) {
    if (!in.gram_scheme.has_value() || in.doc_count < format::kHighDfDigestDivisor) {
        return 0;
    }
    return static_cast<uint32_t>(static_cast<uint64_t>(in.doc_count) /
                                 format::kHighDfDigestDivisor);
}

namespace {

// Under a hard limit (native compaction, which falls back to a raw-column rebuild when a
// reservation is refused) the gram summary may hold this share of the cap, so an optional
// section never pushes a merge near its budget over it: 8 MiB of the default 512 MiB, which a
// text index needs a few of, while a 1 MiB test cap leaves the summary nothing.
constexpr uint64_t kDictGramSummaryHardCapShare = 64;

uint64_t dict_gram_summary_budget_bytes(const MemoryReporter* reporter) {
    if (reporter == nullptr || reporter->cap_policy() != MemoryReporter::CapPolicy::kHardLimit ||
        reporter->cap_bytes() == 0) {
        return std::numeric_limits<uint64_t>::max();
    }
    return reporter->cap_bytes() / kDictGramSummaryHardCapShare;
}

} // namespace

LogicalIndexWriter::LogicalIndexWriter(const SniiIndexInput& in, TrackedNullDocids null_docids)
        : index_id_(in.index_id),
          index_suffix_(in.index_suffix),
          index_config_(in.config),
          tier_(format::tier_of(in.config)),
          has_prx_(format::has_positions(in.config)),
          has_norms_(in.write_norms || !in.encoded_norms.empty()),
          doc_count_(in.doc_count),
          null_docids_(std::move(null_docids)),
          terms_(in.terms),
          term_source_(in.term_source),
          encoded_norms_(in.encoded_norms),
          gram_scheme_(in.gram_scheme),
          stop_gram_df_threshold_(in.stop_gram_df_threshold),
          high_df_floor_(high_df_floor_for(in)),
          target_dict_block_bytes_(in.target_dict_block_bytes != 0
                                           ? in.target_dict_block_bytes
                                           : format::kDefaultTargetDictBlockBytes),
          dict_block_zstd_level_(in.dict_block_zstd_level),
          prx_zstd_level_(in.prx_zstd_level),
          prx_window_limits_(in.prx_window_limits),
          memory_reporter_(in.mem_reporter),
          dict_buf_(in.dict_resident_cap_bytes, "dict", in.mem_reporter),
          norms_section_reservation_(in.mem_reporter == nullptr
                                             ? MemoryReporter::Reservation()
                                             : in.mem_reporter->make_reservation()),
          null_bitmap_section_reservation_(in.mem_reporter == nullptr
                                                   ? MemoryReporter::Reservation()
                                                   : in.mem_reporter->make_reservation()),
          term_hashes_reservation_(in.mem_reporter == nullptr
                                           ? MemoryReporter::Reservation()
                                           : in.mem_reporter->make_reservation()),
          bsbf_bytes_reservation_(in.mem_reporter == nullptr ? MemoryReporter::Reservation()
                                                             : in.mem_reporter->make_reservation()),
          dict_gram_summary_enabled_(in.dict_gram_summary),
          gram_summary_reservation_(in.mem_reporter == nullptr
                                            ? MemoryReporter::Reservation()
                                            : in.mem_reporter->make_reservation()),
          gram_summary_bytes_reservation_(in.mem_reporter == nullptr
                                                  ? MemoryReporter::Reservation()
                                                  : in.mem_reporter->make_reservation()) {
    prx_window_limits_.zstd_budget = in.prx_zstd_budget ? &prx_zstd_budget_ : nullptr;
    gram_summary_budget_bytes_ = dict_gram_summary_budget_bytes(memory_reporter_);
}

Status LogicalIndexWriter::reserve_term_hash_for_append() {
    if (memory_reporter_ == nullptr || term_hashes_.size() < term_hashes_.capacity()) {
        return Status::OK();
    }
    size_t target_capacity = term_hashes_.capacity() == 0 ? 1 : term_hashes_.capacity() * 2;
    if (target_capacity < term_hashes_.capacity() ||
        target_capacity > std::numeric_limits<uint64_t>::max() / sizeof(uint64_t)) {
        return Status::Error<ErrorCode::MEM_LIMIT_EXCEEDED, false>(
                "logical_index: term hash capacity overflow");
    }
    MemoryReporter::Reservation replacement;
    Status status = term_hashes_reservation_.prepare_replacement(target_capacity * sizeof(uint64_t),
                                                                 &replacement);
    if (status.is<ErrorCode::MEM_LIMIT_EXCEEDED>() && try_reclaim_gram_summary(nullptr)) {
        status = term_hashes_reservation_.prepare_replacement(target_capacity * sizeof(uint64_t),
                                                              &replacement);
    }
    RETURN_IF_ERROR(status);
    term_hashes_.reserve(target_capacity);
    DCHECK_EQ(term_hashes_.capacity(), target_capacity);
    term_hashes_reservation_ = std::move(replacement);
    return Status::OK();
}

// Serializes the current open block, zstd-compresses it (the dict region is the
// single largest section -- term keys + entry meta + inline postings -- and the
// 64KiB blocks compress ~40%), streams the compressed bytes into the dict
// scratch file, and records a directory entry. The block-level crc32c
// (rec.checksum) covers the UNCOMPRESSED bytes, so DictBlockReader::open
// verifies integrity after the reader decompresses. A compressed block also
// shrinks the bytes a term lookup fetches from S3 -- aligning with the
// read-byte thesis. If zstd does not shrink a (tiny) block, it is stored raw so
// a lookup never pays a pointless decompress.
Status LogicalIndexWriter::flush_block(DictBlockBuilder* block, std::string first_term) {
    std::vector<uint8_t> plain_bytes = block->finish_owned();
    const Slice plain(plain_bytes);
    BlockRecord rec;
    rec.rel_offset = dict_buf_.size();
    rec.n_entries = block->n_entries();
    rec.checksum = crc32c(plain); // crc over UNCOMPRESSED block bytes
    rec.first_term = std::move(first_term);

    std::vector<uint8_t> comp;
    Status zs = zstd_compress(plain, dict_block_zstd_level_, &comp);
    if (zs.ok() && comp.size() < plain.size()) {
        rec.flags = format::block_ref_flags::kZstd;
        rec.uncomp_len = static_cast<uint64_t>(plain.size());
        rec.length = static_cast<uint64_t>(comp.size());
        RETURN_IF_ERROR(dict_buf_.append_move(std::move(comp)));
    } else {
        rec.flags = 0;
        rec.uncomp_len = 0;
        rec.length = static_cast<uint64_t>(plain.size());
        RETURN_IF_ERROR(dict_buf_.append_move(std::move(plain_bytes)));
    }
    blocks_.push_back(std::move(rec));
    return Status::OK();
}

// Running state for the in-flight DICT block while terms stream past.
struct LogicalIndexWriter::BlockState {
    explicit BlockState(MemoryReporter* memory_reporter)
            : metadata(memory_reporter == nullptr ? MemoryReporter::Reservation()
                                                  : memory_reporter->make_postings_reservation()),
              gram_codes_reservation(memory_reporter == nullptr
                                             ? MemoryReporter::Reservation()
                                             : memory_reporter->make_reservation()),
              inline_bytes(memory_reporter),
              inline_lengths(memory_reporter),
              transfer_buffer(memory_reporter) {}

    std::unique_ptr<DictBlockBuilder> block;
    MemoryReporter::Reservation metadata;
    // The gram codes of the block's keys so far, each once, folded into the summary when the
    // block is cut; the set keeps them distinct while the keys stream past.
    std::vector<uint32_t> gram_codes;
    format::DictGramSet gram_set;
    MemoryReporter::Reservation gram_codes_reservation;
    // One pair of bounded streams covers both inline DD and PRX, including
    // small payloads that would otherwise accumulate inside DictEntry.
    PostingByteBuffer inline_bytes;
    PostingByteBuffer inline_lengths;
    std::string block_first_term;
    uint64_t frq_base = 0;
    uint64_t prx_base = 0;
    TermPostingBuffer transfer_buffer;
};

namespace {

Status read_inline_fields(PostingByteCursor* lengths, PostingByteCursor* payloads,
                          std::span<uint8_t> storage, Slice* frq, uint64_t* prx_length) {
    uint64_t frq_length = 0;
    RETURN_IF_ERROR(lengths->read_varint(&frq_length));
    RETURN_IF_ERROR(lengths->read_varint(prx_length));
    if (frq_length > storage.size() || frq_length > payloads->remaining() ||
        *prx_length > payloads->remaining() - frq_length) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dictionary inline posting length exceeds staged bytes or DD limit");
    }
    RETURN_IF_ERROR(payloads->read(storage.first(frq_length)));
    *frq = Slice(storage.data(), frq_length);
    return Status::OK();
}

Status append_inline_prx(PostingByteCursor* payloads, uint64_t length,
                         const std::function<Status(Slice)>& append) {
    while (length != 0) {
        std::span<const uint8_t> bytes;
        RETURN_IF_ERROR(payloads->next_span(&bytes, length));
        RETURN_IF_ERROR(append(Slice(bytes.data(), bytes.size())));
        length -= bytes.size();
    }
    return Status::OK();
}

} // namespace

Status LogicalIndexWriter::append_dictionary_entries(BlockState* state, PostingByteBuffer* plain) {
    // Keys, entry metadata and dictionary anchors are dictionary workspace,
    // separate from the posting budget. Inline posting bytes and their replay
    // cursors remain charged to the posting budget throughout serialization.
    auto scratch = memory_reporter_ == nullptr ? MemoryReporter::Reservation()
                                               : memory_reporter_->make_reservation();
    RETURN_IF_ERROR(reserve_required_bytes(
            &scratch,
            4 * (state->block->estimated_bytes() - state->inline_bytes.size()) +
                    state->block->n_entries() * sizeof(uint32_t),
            state));
    PostingByteCursor lengths(&state->inline_lengths);
    PostingByteCursor payloads(&state->inline_bytes);
    std::array<uint8_t, format::kDefaultInlineThreshold> inline_frq {};
    auto posting_scratch = memory_reporter_ == nullptr
                                   ? MemoryReporter::Reservation()
                                   : memory_reporter_->make_postings_reservation();
    // One fixed DD field plus its copies in the entry/body encoder scratch.
    RETURN_IF_ERROR(reserve_required_bytes(&posting_scratch, 4 * inline_frq.size(), state));
    RETURN_IF_ERROR(lengths.reset());
    RETURN_IF_ERROR(payloads.reset());
    uint64_t remaining_payload = 0;
    RETURN_IF_ERROR(state->block->finish_streamed_sequential(
            [&](Slice* frq, uint64_t* length) {
                RETURN_IF_ERROR(read_inline_fields(&lengths, &payloads, inline_frq, frq, length));
                remaining_payload = *length;
                return Status::OK();
            },
            [&](uint32_t, const std::function<Status(Slice)>& append) {
                return append_inline_prx(&payloads, remaining_payload, append);
            },
            [&](Slice bytes) {
                return plain->append({bytes.data(), bytes.size()});
            }));
    if (lengths.remaining() != 0 || payloads.remaining() != 0) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                "dictionary inline posting streams have trailing bytes");
    }
    return Status::OK();
}

Status LogicalIndexWriter::build_streamed_dictionary(BlockState* state, PostingByteBuffer* plain,
                                                     uint32_t* checksum) {
    RETURN_IF_ERROR(append_dictionary_entries(state, plain));
    // One pass over the whole block costs less than a checksum of each small field.
    const uint32_t crc = plain->checksum();
    ByteSink footer;
    footer.put_fixed32(crc);
    *checksum = crc32c_extend(crc, footer.view());
    return plain->append(footer.buffer());
}

Status LogicalIndexWriter::flush_streamed_block(BlockState* state) {
    RETURN_IF_ERROR(flush_streamed_block_bytes(state));
    return fold_block_grams(state);
}

// Gives the summary up for this index and frees what it held. The summary is optional: a build
// that cannot afford it (the gram limit, or a reservation refused under a memory cap) goes on
// without it, and the dictionary is walked in full as before.
void LogicalIndexWriter::abandon_gram_summary(BlockState* state) {
    dict_gram_summary_enabled_ = false;
    gram_summary_ = format::DictGramSummaryBuilder {};
    gram_summary_reservation_.reset();
    if (state != nullptr) {
        std::vector<uint32_t>().swap(state->gram_codes);
        state->gram_set = format::DictGramSet {};
        state->gram_codes_reservation.reset();
    }
}

bool LogicalIndexWriter::try_reclaim_gram_summary(BlockState* state) {
    if (!dict_gram_summary_enabled_ && gram_summary_reservation_.bytes() == 0 &&
        (state == nullptr || state->gram_codes_reservation.bytes() == 0)) {
        return false;
    }
    abandon_gram_summary(state);
    return true;
}

Status LogicalIndexWriter::reserve_required_bytes(MemoryReporter::Reservation* reservation,
                                                  uint64_t bytes, BlockState* state) {
    if (memory_reporter_ == nullptr) {
        return Status::OK();
    }
    Status status = reservation->set_bytes(bytes);
    if (status.is<ErrorCode::MEM_LIMIT_EXCEEDED>() && try_reclaim_gram_summary(state)) {
        status = reservation->set_bytes(bytes);
    }
    return status;
}

size_t LogicalIndexWriter::block_gram_bytes(const BlockState& state) {
    return state.gram_set.resident_bytes() + state.gram_codes.capacity() * sizeof(uint32_t);
}

// Reserves `peak` bytes on `reservation` before the summary or the block's grams grow to hold
// `summary_bytes` in all. When the summary's budget or the memory cap refuses them, the summary is
// given up instead and *reserved is false.
Status LogicalIndexWriter::reserve_gram_bytes(MemoryReporter::Reservation* reservation,
                                              uint64_t peak, uint64_t summary_bytes,
                                              BlockState* state, bool* reserved) {
    *reserved = false;
    if (summary_bytes > gram_summary_budget_bytes_) {
        abandon_gram_summary(state);
        return Status::OK();
    }
    if (memory_reporter_ != nullptr) {
        const Status status = reservation->set_bytes(peak);
        if (status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) {
            abandon_gram_summary(state);
            return Status::OK();
        }
        RETURN_IF_ERROR(status);
    }
    *reserved = true;
    return Status::OK();
}

Status LogicalIndexWriter::collect_term_grams(std::string_view term, BlockState* state) {
    const size_t term_grams = format::dict_gram_count(term);
    if (term_grams == 0) {
        return Status::OK();
    }
    format::DictGramSet& set = state->gram_set;
    std::vector<uint32_t>& codes = state->gram_codes;
    const auto* bytes = reinterpret_cast<const uint8_t*>(term.data());
    for (size_t i = 0; i < term_grams; ++i) {
        const uint32_t code = format::dict_gram_code(bytes + i);
        if (set.contains(code)) {
            continue;
        }
        const size_t next_set_count = set.size() + 1;
        if (next_set_count > format::kDictGramSummaryMaxGrams) {
            abandon_gram_summary(state);
            return Status::OK();
        }
        if (!set.has_room(1) || codes.size() == codes.capacity()) {
            // Grow lazily only when a previously unseen gram needs a slot, so a long repetitive
            // term never pre-reserves storage for all of its duplicate 3-byte windows.
            const size_t set_bytes = set.resident_bytes();
            const size_t codes_bytes = codes.capacity() * sizeof(uint32_t);
            const size_t grown_set_bytes = set.reserved_bytes(next_set_count);
            const size_t codes_capacity = codes.size() < codes.capacity()
                                                  ? codes.capacity()
                                                  : std::max<size_t>(64, codes.capacity() * 2);
            const size_t grown_codes_bytes = codes_capacity * sizeof(uint32_t);
            const size_t grown = grown_set_bytes + grown_codes_bytes;
            const size_t peak = set_bytes + codes_bytes +
                                (grown_set_bytes != set_bytes ? grown_set_bytes : 0) +
                                (grown_codes_bytes != codes_bytes ? grown_codes_bytes : 0);
            bool reserved = false;
            RETURN_IF_ERROR(reserve_gram_bytes(&state->gram_codes_reservation, peak,
                                               grown + gram_summary_.resident_bytes(), state,
                                               &reserved));
            if (!reserved) {
                return Status::OK();
            }
            set.reserve(next_set_count);
            codes.reserve(codes_capacity);
            DORIS_CHECK_EQ(block_gram_bytes(*state), grown);
            if (memory_reporter_ != nullptr) {
                RETURN_IF_ERROR(state->gram_codes_reservation.set_bytes(grown));
            }
        }
        const bool inserted = set.insert(code);
        DCHECK(inserted);
        codes.push_back(code);
    }
    return Status::OK();
}

Status LogicalIndexWriter::fold_block_grams(BlockState* state) {
    if (!dict_gram_summary_enabled_) {
        return Status::OK();
    }
    // The block's new rows and closed runs are reserved before add_block allocates them.
    const auto ordinal = static_cast<uint32_t>(blocks_.size() - 1);
    size_t prospective_grams = 0;
    const size_t peak =
            gram_summary_.add_block_peak_bytes(ordinal, &state->gram_codes, &prospective_grams);
    if (prospective_grams > format::kDictGramSummaryMaxGrams) {
        // Keys without literal structure (random ids, ideographic pairs): the summary would be
        // dropped at finish, so abandon before reserving or growing rows_ / row_slots_.
        abandon_gram_summary(state);
        return Status::OK();
    }
    bool reserved = false;
    RETURN_IF_ERROR(reserve_gram_bytes(&gram_summary_reservation_, peak,
                                       peak + block_gram_bytes(*state), state, &reserved));
    if (!reserved) {
        return Status::OK();
    }
    gram_summary_.add_block(ordinal, &state->gram_codes);
    DORIS_CHECK(!gram_summary_.over_gram_limit());
    DORIS_CHECK_LE(gram_summary_.resident_bytes(), peak);
    state->gram_codes.clear();
    state->gram_set.clear();
    if (memory_reporter_ != nullptr) {
        RETURN_IF_ERROR(gram_summary_reservation_.set_bytes(gram_summary_.resident_bytes()));
    }
    return Status::OK();
}

Status LogicalIndexWriter::flush_streamed_block_bytes(BlockState* state) {
    if (state->inline_bytes.size() == 0) {
        RETURN_IF_ERROR(flush_block(state->block.get(), state->block_first_term));
        return state->inline_lengths.clear_reuse();
    }
    PostingByteBuffer plain(memory_reporter_, PostingByteBuffer::kDefaultBufferBytes,
                            /*keep_checksum=*/true);
    PostingByteBuffer compressed(memory_reporter_);
    uint32_t checksum = 0;
    Status dict_status = build_streamed_dictionary(state, &plain, &checksum);
    if (dict_status.is<ErrorCode::MEM_LIMIT_EXCEEDED>() && try_reclaim_gram_summary(state)) {
        RETURN_IF_ERROR(plain.clear_reuse());
        dict_status = build_streamed_dictionary(state, &plain, &checksum);
    }
    RETURN_IF_ERROR(dict_status);
    RETURN_IF_ERROR(state->inline_bytes.clear_reuse());
    RETURN_IF_ERROR(state->inline_lengths.clear_reuse());
    BlockRecord record;
    record.rel_offset = dict_buf_.size();
    record.n_entries = state->block->n_entries();
    record.first_term = state->block_first_term;
    record.checksum = checksum;
    RETURN_IF_ERROR(compress_inline_dictionary_bytes(
            &plain, dict_block_zstd_level_, &compressed,
            [this, state]() { return try_reclaim_gram_summary(state); }));
    PostingByteBuffer* selected = &plain;
    if (compressed.size() < plain.size()) {
        selected = &compressed;
        record.flags = format::block_ref_flags::kZstd;
        record.uncomp_len = plain.size();
    }
    record.length = selected->size();
    // Keep the existing finite dictionary-output cache for ordinary blocks.
    // A streamed large block must not move its inline payload back into that
    // cache after leaving the posting workspace.
    if (plain.spilled() || compressed.spilled()) {
        RETURN_IF_ERROR(dict_buf_.spill());
    }
    PostingByteCursor cursor(selected);
    RETURN_IF_ERROR(cursor.reset());
    while (cursor.remaining() != 0) {
        std::span<const uint8_t> bytes;
        RETURN_IF_ERROR(cursor.next_span(&bytes));
        RETURN_IF_ERROR(dict_buf_.append(Slice(bytes.data(), bytes.size())));
    }
    blocks_.push_back(std::move(record));
    return Status::OK();
}

// Out-of-line so unique_ptr<BlockState> sees the complete type (see header).
LogicalIndexWriter::~LogicalIndexWriter() = default;

// Offers one term to the high-df digest. The digest keeps the highest-df terms seen, as a
// min-heap on df so the cheapest entry to evict is always at the front, which makes the
// whole pass O(terms log K) time and O(K) space -- no second sort over the vocabulary.
//
// Terms below the floor are dropped outright: the digest exists to let a query GIVE UP
// early, and a term rare enough to sit below the floor is one no cost gate would give up on.
void LogicalIndexWriter::note_high_df_term(uint64_t term_hash, uint32_t df) {
    // A zero floor means no digest for this index (see high_df_floor_for), and it has to be
    // tested separately: `df < 0` is never true, so the comparison below would let every
    // term through on exactly the indexes that want none.
    if (high_df_floor_ == 0 || df < high_df_floor_) {
        return;
    }
    const auto by_df = [](const HighDfEntry& lhs, const HighDfEntry& rhs) {
        return lhs.df > rhs.df; // greater-than gives a MIN-heap on df
    };
    if (high_df_terms_.size() < format::kMaxHighDfDigestTerms) {
        high_df_terms_.push_back({df, term_hash});
        std::ranges::push_heap(high_df_terms_, by_df);
        return;
    }
    if (df <= high_df_terms_.front().df) {
        return;
    }
    std::ranges::pop_heap(high_df_terms_, by_df);
    high_df_terms_.back() = {df, term_hash};
    std::ranges::push_heap(high_df_terms_, by_df);
}

// Turns the heap into the on-disk digest: ascending by hash so the reader can binary
// search, plus the ceiling that gives a miss its meaning.
void LogicalIndexWriter::finish_high_df_digest(format::HighDfTerms* out) const {
    out->term_hash.clear();
    out->df.clear();
    if (high_df_terms_.empty()) {
        // Nothing reached the floor, so every term in this index is below it. That is still
        // a usable bound, and a strong one.
        out->df_ceiling = high_df_floor_ == 0 ? 0 : high_df_floor_ - 1;
        return;
    }

    // The digest has to stay a rounding error against the index it describes, and the
    // absolute cap alone does not deliver that on a small segment: there the floor is a
    // handful of documents, most of the vocabulary clears it, and the cap fills with terms
    // that are "common" only in the sense of appearing twice. Sized against the vocabulary
    // as well, the digest stays proportional -- on a large index the df floor is the binding
    // limit and this cap never engages, while on a small one it is what keeps a 45 KB digest
    // off a 96 KB index.
    const size_t cap = std::min(format::kMaxHighDfDigestTerms,
                                std::max<size_t>(format::kMinHighDfDigestTerms,
                                                 static_cast<size_t>(term_count_) /
                                                         format::kHighDfDigestVocabularyShare));
    std::vector<HighDfEntry> sorted(high_df_terms_);
    if (sorted.size() > cap) {
        // Keep the `cap` largest by df; the largest one dropped becomes the bound for
        // everything the digest no longer holds.
        std::ranges::nth_element(
                sorted, sorted.begin() + static_cast<ptrdiff_t>(cap),
                [](const HighDfEntry& lhs, const HighDfEntry& rhs) { return lhs.df > rhs.df; });
        out->df_ceiling = sorted[cap].df;
        sorted.resize(cap);
    } else if (high_df_terms_.size() == format::kMaxHighDfDigestTerms) {
        // The streaming cap truncated it, so the weakest entry kept is the best bound
        // available for everything the heap evicted.
        out->df_ceiling = high_df_terms_.front().df;
    } else {
        // Nothing above the floor was omitted at all.
        out->df_ceiling = high_df_floor_ == 0 ? 0 : high_df_floor_ - 1;
    }

    std::ranges::sort(sorted, [](const HighDfEntry& lhs, const HighDfEntry& rhs) {
        return lhs.term_hash < rhs.term_hash;
    });
    out->term_hash.reserve(sorted.size());
    out->df.reserve(sorted.size());
    for (const HighDfEntry& entry : sorted) {
        // bsbf_hash collisions would put two terms at one key; keep the larger df so the
        // digest stays an upper bound for both.
        if (!out->term_hash.empty() && out->term_hash.back() == entry.term_hash) {
            out->df.back() = std::max(out->df.back(), entry.df);
            continue;
        }
        out->term_hash.push_back(entry.term_hash);
        out->df.push_back(entry.df);
    }
}

Status LogicalIndexWriter::process_term(StreamedTermPostings& tp, BlockState* st) {
    const bool term_has_prx = has_prx_ && tp.retain_positions;

    if (!st->block) {
        if (memory_reporter_ != nullptr) {
            RETURN_IF_ERROR(st->metadata.set_bytes(sizeof(BlockState)));
        }
        const uint64_t base = posting_size();
        st->frq_base = base;
        st->prx_base = base;
        st->block = std::make_unique<DictBlockBuilder>(tier_, has_prx_, st->frq_base, st->prx_base,
                                                       /*anchor_interval=*/16);
        st->block_first_term = tp.term;
    }

    RETURN_IF_ERROR(reserve_term_hash_for_append());
    const uint64_t term_hash = format::bsbf_hash(tp.term);
    if (dict_gram_summary_enabled_) {
        RETURN_IF_ERROR(collect_term_grams(tp.term, st));
    }
    DictEntry entry;
    FreqStats stats;
    uint64_t inline_frq_length = 0;
    uint64_t inline_prx_length = 0;
    StreamingTermEncoder encoder(this, &tp, term_has_prx, &st->transfer_buffer, st->frq_base,
                                 st->prx_base);
    RETURN_IF_ERROR(encoder.encode(&entry, &stats));
    RETURN_IF_ERROR(encoder.append_inline_fields(&st->inline_bytes, &inline_frq_length,
                                                 &inline_prx_length));

    term_hashes_.push_back(term_hash);
    ++term_count_;
    stats_.sum_total_term_freq += stats.total_freq;
    note_high_df_term(term_hash, entry.df);
    RETURN_IF_ERROR(st->inline_lengths.append_varint(inline_frq_length));
    RETURN_IF_ERROR(st->inline_lengths.append_varint(inline_prx_length));
    st->block->add_entry(std::move(entry), inline_prx_length, inline_frq_length);
    if (st->block->estimated_bytes() >= target_dict_block_bytes_) {
        RETURN_IF_ERROR(flush_streamed_block(st));
        st->block.reset();
    }
    return Status::OK();
}

Status LogicalIndexWriter::build_blocks() {
    BlockState st(memory_reporter_);
    if (term_source_ != nullptr) {
        RETURN_IF_ERROR(term_source_->for_each_term_sorted(
                [&](StreamedTermPostings&& tp) { return process_term(tp, &st); }));
    } else {
        for (const auto& tp : terms_) {
            SpanTermPostingSource source(tp.docids, tp.freqs, tp.positions_flat);
            StreamedTermPostings streamed {
                    .term = tp.term, .retain_positions = tp.retain_positions, .source = &source};
            RETURN_IF_ERROR(process_term(streamed, &st));
        }
    }
    // No term is left to encode. Compressing the last block needs a workspace of its own.
    slim_term_buffers_.reset();
    if (st.block) {
        RETURN_IF_ERROR(flush_streamed_block(&st));
    }
    return Status::OK();
}

Status LogicalIndexWriter::prepare_build(io::FileWriter* posting_out) {
    if (posting_out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: null posting sink");
    }
    RETURN_IF_ERROR(format::validate_prx_window_limits(prx_window_limits_));
    if (has_norms_ && !has_prx_) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: norms require positions");
    }
    for (size_t i = 0; i < null_docids_.size(); ++i) {
        if (null_docids_[i] >= doc_count_) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: null docid must be less than doc_count");
        }
        if (i != 0 && null_docids_[i] <= null_docids_[i - 1]) {
            return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                    "logical_index: null docids must be strictly ascending");
        }
    }
    // The interleaved posting region streams STRAIGHT into the container output
    // (no temp round-trip): posting_size() is the region-relative byte count,
    // derived from the output offset advanced since this index's region began.
    // The DICT region is staged in dict_buf_ (tiered: RAM under the cap =
    // spill-only; spills above it) since it must land contiguously after the
    // concurrently-streamed posting region.
    posting_out_ = posting_out;
    posting_off0_ = posting_out->bytes_written();
    return Status::OK();
}

Status LogicalIndexWriter::build_norms_section() {
    // Sparse norms drop the bytes of the NULL rows, and store a norm that every row shares once.
    // They are kept only when the null bitmap or the bloom filter follows them: a BE that predates
    // them rewrites a segment by copying it up to the end of the last section it knows, so sparse
    // norms at the end of an index would be lost. For example, an index whose rows are all empty
    // and none NULL keeps dense norms. This debug point keeps dense norms for tests.
    bool consider_sparse = !null_docids_.empty() || !term_hashes_.empty();
    DBUG_EXECUTE_IF("LogicalIndexWriter::build_norms_section.dense_norms",
                    { consider_sparse = false; });
    const std::span<const uint32_t> null_docids(null_docids_.data(), null_docids_.size());
    size_t section_size = format::NormsPodWriter::dense_section_size(doc_count_);
    bool constant = false;
    if (consider_sparse) {
        constant = format::NormsPodWriter::sparse_values_constant(encoded_norms_, null_docids);
        const size_t sparse_size = format::NormsPodWriter::sparse_section_size(
                doc_count_, doc_count_ - null_docids.size(), constant);
        // The smaller form wins; a tie keeps the dense form, which every reader of norms knows.
        if (sparse_size < section_size) {
            sparse_norms_ = true;
            section_size = sparse_size;
        }
    }
    if (sparse_norms_) {
        // The reader restores a NULL row as an empty document, so only that norm is dropped.
        for (const uint32_t null_docid : null_docids) {
            DCHECK_EQ(encoded_norms_[null_docid], format::kNullRowNorm);
        }
    }
    // The sparse payload buffer is reserved at the section size, which bounds it.
    const size_t payload_size = sparse_norms_
                                        ? section_size
                                        : varint_len(encoded_norms_.size()) + encoded_norms_.size();
    MemoryReporter::Reservation build_reservation = memory_reporter_ == nullptr
                                                            ? MemoryReporter::Reservation()
                                                            : memory_reporter_->make_reservation();
    RETURN_IF_ERROR(reserve_required_bytes(&build_reservation, payload_size));
    RETURN_IF_ERROR(reserve_required_bytes(&norms_section_reservation_, section_size));
    ByteSink nsink;
    if (sparse_norms_) {
        format::NormsPodWriter::finish_sparse(encoded_norms_, null_docids, constant, &nsink);
    } else {
        format::NormsPodWriter::finish(encoded_norms_, &nsink);
    }
    norms_section_ = nsink.take();
    DORIS_CHECK_EQ(norms_section_.capacity(), section_size);
    if (memory_reporter_ != nullptr) {
        DORIS_CHECK_EQ(norms_section_reservation_.bytes(), norms_section_.capacity());
    }
    return Status::OK();
}

Status LogicalIndexWriter::finalize_build() {
    if (has_norms_ && encoded_norms_.size() != doc_count_) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: norms length must equal doc_count");
    }
    // Seal the dict buffer so a spilled temp is flushed before
    // stream_dict_region_into reads it back. A no-op for a RAM-resident dict.
    RETURN_IF_ERROR(dict_buf_.seal());

    stats_.doc_count = doc_count_;
    stats_.indexed_doc_count = doc_count_ - static_cast<uint32_t>(null_docids_.size());
    stats_.term_count = term_count_;
    stats_.null_count = static_cast<uint32_t>(null_docids_.size());

    if (has_norms_) {
        RETURN_IF_ERROR(build_norms_section());
    }

    if (!null_docids_.empty()) {
        MemoryReporter::Reservation bitmap_build_reservation =
                memory_reporter_ == nullptr ? MemoryReporter::Reservation()
                                            : memory_reporter_->make_reservation();
        RETURN_IF_ERROR(reserve_required_bytes(
                &bitmap_build_reservation,
                format::NullBitmapWriter::build_memory_upper_bound(
                        std::span<const uint32_t>(null_docids_.data(), null_docids_.size()))));
        format::NullBitmapWriter null_writer;
        null_writer.add_many(std::span<const uint32_t>(null_docids_.data(), null_docids_.size()));
        null_docids_.release();

        format::NullBitmapSerializationSizes sizes;
        RETURN_IF_ERROR(null_writer.serialization_sizes(doc_count_, &sizes));
        if (sizes.roaring_bytes > std::numeric_limits<size_t>::max() - sizes.payload_bytes) {
            return Status::Error<ErrorCode::MEM_LIMIT_EXCEEDED, false>(
                    "logical_index: null bitmap scratch size overflows");
        }
        MemoryReporter::Reservation scratch_reservation =
                memory_reporter_ == nullptr ? MemoryReporter::Reservation()
                                            : memory_reporter_->make_reservation();
        RETURN_IF_ERROR(reserve_required_bytes(&scratch_reservation,
                                               sizes.roaring_bytes + sizes.payload_bytes));
        RETURN_IF_ERROR(
                reserve_required_bytes(&null_bitmap_section_reservation_, sizes.framed_bytes));
        ByteSink null_sink;
        RETURN_IF_ERROR(null_writer.finish(doc_count_, &null_sink));
        null_bitmap_section_ = null_sink.take();
        DORIS_CHECK_EQ(null_bitmap_section_.size(), sizes.framed_bytes);
        if (memory_reporter_ != nullptr) {
            DORIS_CHECK_LE(null_bitmap_section_.capacity(),
                           null_bitmap_section_reservation_.bytes());
        }
    }
    null_docids_.release();

    // Build the absent-term filter (block-split bloom, Parquet-canonical) from
    // the per-term keys (no retained strings) as a [28B header][bitset] blob; the
    // compound writer places it as a PHYSICAL section probed one 32-byte block on
    // demand.
    bsbf_bytes_.clear();
    bsbf_built_ = false;
    if (!term_hashes_.empty()) {
        const uint32_t bitset_bytes = format::bsbf_optimal_num_bytes(
                static_cast<uint32_t>(term_hashes_.size()), kBsbfFpp);
        const size_t serialized_bytes = format::kBsbfHeaderSize + bitset_bytes;
        MemoryReporter::Reservation builder_reservation =
                memory_reporter_ == nullptr ? MemoryReporter::Reservation()
                                            : memory_reporter_->make_reservation();
        RETURN_IF_ERROR(reserve_required_bytes(&builder_reservation, bitset_bytes));
        RETURN_IF_ERROR(reserve_required_bytes(&bsbf_bytes_reservation_, serialized_bytes));
        format::BsbfBuilder bf;
        RETURN_IF_ERROR(format::BsbfBuilder::create(static_cast<uint32_t>(term_hashes_.size()),
                                                    kBsbfFpp, &bf));
        DCHECK_EQ(bf.resident_capacity_bytes(), bitset_bytes);
        for (uint64_t k : term_hashes_) bf.insert(k);
        ByteSink bsink;
        bsink.reserve(serialized_bytes);
        RETURN_IF_ERROR(bf.serialize(&bsink));
        bsbf_bytes_ = bsink.take();
        DCHECK_EQ(bsbf_bytes_.capacity(), serialized_bytes);
        bsbf_built_ = true;
    }
    std::vector<uint64_t>().swap(term_hashes_); // release
    term_hashes_reservation_.reset();

    // The gram summary is written only where it can skip blocks (dict_gram_summary.h).
    gram_summary_bytes_.clear();
    gram_summary_built_ = false;
    if (dict_gram_summary_enabled_ && gram_summary_.prunes()) {
        RETURN_IF_ERROR(build_dict_gram_summary_section());
    }
    gram_summary_ = format::DictGramSummaryBuilder {};
    gram_summary_reservation_.reset();

    return Status::OK();
}

// Serializes the gram summary unless it would outweigh the dictionary. Its section and the scratch
// finish() takes are reserved first; the summary is optional, so a memory cap that refuses them
// leaves it out instead of failing the build.
Status LogicalIndexWriter::build_dict_gram_summary_section() {
    const format::DictGramSummarySizes sizes = gram_summary_.serialization_sizes();
    if (sizes.section_bytes * 100 > dict_buf_.size() * format::kDictGramSummaryMaxDictPercent) {
        return Status::OK();
    }
    MemoryReporter::Reservation scratch_reservation =
            memory_reporter_ == nullptr ? MemoryReporter::Reservation()
                                        : memory_reporter_->make_reservation();
    if (memory_reporter_ != nullptr) {
        Status reserved = scratch_reservation.set_bytes(sizes.scratch_bytes);
        if (reserved.ok()) {
            reserved = gram_summary_bytes_reservation_.set_bytes(sizes.section_bytes);
        }
        if (reserved.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) {
            return Status::OK();
        }
        RETURN_IF_ERROR(reserved);
    }
    ByteSink sink;
    sink.reserve(sizes.section_bytes);
    gram_summary_.finish(&sink);
    gram_summary_bytes_ = sink.take();
    DORIS_CHECK_EQ(gram_summary_bytes_.size(), sizes.section_bytes);
    if (memory_reporter_ != nullptr) {
        DORIS_CHECK_LE(gram_summary_bytes_.capacity(), gram_summary_bytes_reservation_.bytes());
    }
    gram_summary_built_ = true;
    return Status::OK();
}

void LogicalIndexWriter::release_bsbf_bytes() {
    std::vector<uint8_t>().swap(bsbf_bytes_);
    bsbf_bytes_reservation_.reset();
}

void LogicalIndexWriter::release_dict_gram_summary_bytes() {
    std::vector<uint8_t>().swap(gram_summary_bytes_);
    gram_summary_bytes_reservation_.reset();
}

void LogicalIndexWriter::release_null_bitmap_bytes() {
    std::vector<uint8_t>().swap(null_bitmap_section_);
    null_bitmap_section_reservation_.reset();
}

void LogicalIndexWriter::release_norms_bytes() {
    std::vector<uint8_t>().swap(norms_section_);
    norms_section_reservation_.reset();
}

Status LogicalIndexWriter::build(io::FileWriter* posting_out) {
    // Single-session invariant: a writer that ran (or is running) a streamed
    // session must not also build() -- the posting sink anchor and the dict
    // buffer are one-shot.
    if (stream_phase_ != StreamPhase::kIdle) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: build() on a writer with a streamed session");
    }
    // prepare_build is pure entry validation up to its final sink-anchor
    // assignments, so a failure there leaves the writer clean (still kIdle).
    RETURN_IF_ERROR(prepare_build(posting_out));
    // Poison-by-default past this point: build_blocks/finalize_build may fail
    // AFTER posting bytes hit the sink or term state advanced, and a dirty
    // writer must never accept a later begin_streamed/build (single-session +
    // crash-safety invariant 6). Only full success seals to kFinished.
    stream_phase_ = StreamPhase::kFailed;
    RETURN_IF_ERROR(build_blocks());
    RETURN_IF_ERROR(finalize_build());
    // Claim the (only) session so a later begin_streamed/push_term errors out.
    stream_phase_ = StreamPhase::kFinished;
    return Status::OK();
}

Status LogicalIndexWriter::begin_streamed(io::FileWriter* posting_out) {
    if (stream_phase_ == StreamPhase::kFailed) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: begin_streamed on a failed writer (a prior session error left "
                "partial state; allocate a fresh writer)");
    }
    if (stream_phase_ != StreamPhase::kIdle) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: begin_streamed on an already-claimed writer session");
    }
    RETURN_IF_ERROR(prepare_build(posting_out));
    stream_state_ = std::make_unique<BlockState>(memory_reporter_);
    stream_phase_ = StreamPhase::kActive;
    return Status::OK();
}

Status LogicalIndexWriter::push_term(StreamedTermPostings&& tp) {
    if (stream_phase_ != StreamPhase::kActive) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: push_term without an active streamed session");
    }
    if (has_pushed_term_ && tp.term <= last_pushed_term_) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: pushed terms must be strictly increasing ('{}' after '{}')",
                tp.term, last_pushed_term_);
    }
    last_pushed_term_ = tp.term;
    has_pushed_term_ = true;
    Status status = process_term(tp, stream_state_.get());
    // Sessions that share one memory limit take turns, so an idle one keeps no term buffers.
    slim_term_buffers_.reset();
    if (!status.ok()) {
        stream_phase_ = StreamPhase::kFailed;
        stream_state_.reset();
    }
    return status;
}

Status LogicalIndexWriter::finish_streamed() {
    if (stream_phase_ == StreamPhase::kFinished) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: finish_streamed on an already-finished session");
    }
    if (stream_phase_ == StreamPhase::kFailed) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: finish_streamed on a failed session (a prior push/finish error "
                "poisoned the writer; the partial output must be discarded)");
    }
    if (stream_phase_ != StreamPhase::kActive) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: finish_streamed without begin_streamed");
    }
    // Poison-by-default: a failed trailing flush or finalize leaves partial
    // output, so only full success below seals the session to kFinished.
    stream_phase_ = StreamPhase::kFailed;
    // Trailing-block flush mirrors the tail of build_blocks(); the shared
    // finalize_build() then seals the dict buffer and materializes the
    // stats/norms/null-bitmap/BSBF sections.
    if (stream_state_->block) {
        RETURN_IF_ERROR(flush_streamed_block(stream_state_.get()));
    }
    stream_state_.reset();
    RETURN_IF_ERROR(finalize_build());
    stream_phase_ = StreamPhase::kFinished;
    return Status::OK();
}

Status LogicalIndexWriter::finish_metadata(const SectionRefs& abs_refs, uint64_t dict_region_offset,
                                           SerializedMetadataGroup* out) const {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "logical_index: null metadata output");
    }
    *out = {};

    SampledTermIndexBuilder sti;
    for (const auto& b : blocks_) sti.add_block_first_term(b.first_term);
    ByteSink sti_sink;
    sti.finish(&sti_sink);

    DictBlockDirectoryBuilder dir;
    for (const auto& b : blocks_) {
        BlockRef ref;
        ref.offset = dict_region_offset + b.rel_offset;
        ref.length = b.length;
        ref.n_entries = b.n_entries;
        ref.flags = b.flags;
        ref.checksum = b.checksum;
        ref.uncomp_len = b.uncomp_len;
        dir.add(ref);
    }
    ByteSink dir_sink;
    dir.finish(&dir_sink);

    ByteSink sti_blob;
    RETURN_IF_ERROR(
            format::encode_metadata_blob(sti_sink.view(), format::SectionType::kSampledTermIndex,
                                         format::SectionType::kSampledTermIndexZstd, &sti_blob));
    out->sampled_term_index = sti_blob.take();

    ByteSink dbd_blob;
    RETURN_IF_ERROR(
            format::encode_metadata_blob(dir_sink.view(), format::SectionType::kDictBlockDirectory,
                                         format::SectionType::kDictBlockDirectoryZstd, &dbd_blob));
    out->dict_block_directory = dbd_blob.take();

    format::CoreMetadata core;
    core.index_config = index_config_;
    core.stats = stats_;
    core.section_refs = abs_refs;
    core.gram_scheme = gram_scheme_;
    finish_high_df_digest(&core.high_df_terms);
    ByteSink core_sink;
    RETURN_IF_ERROR(format::encode_core_metadata(core, &core_sink));
    out->core = core_sink.take();
    return Status::OK();
}

} // namespace doris::snii::writer
