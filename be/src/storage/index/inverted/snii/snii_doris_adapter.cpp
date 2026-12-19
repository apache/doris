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

#include "storage/index/inverted/snii/snii_doris_adapter.h"

#include <fmt/format.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <limits>
#include <utility>
#include <vector>

#include "common/cast_set.h"
#include "common/config.h"
#include "cpp/sync_point.h"
#include "io/cache/cached_remote_file_reader.h"
#include "runtime/exec_env.h"
#include "runtime/thread_context.h"
#include "util/countdown_latch.h"
#include "util/threadpool.h"

namespace doris::segment_v2::snii_doris {

bool bkd_data_check_covers(uint64_t length) {
    const int64_t limit = config::get_snii_bkd_data_crc_check_max_bytes();
    // A limit of 0 turns the check off. The size test alone would still check the 0-byte bkd_data
    // of an all-NULL column, since 0 <= 0.
    return limit != 0 && std::cmp_less_equal(length, limit);
}

namespace {
// Per-call cap on concurrently dispatched physical segment reads. A coalesced
// batch of at most this many segments is served as a single concurrent round
// (mirrors the "at most one serial round" contract that the test-side
// MeteredFileReader measures, and the S3 standalone reader's 16-way fan-out).
constexpr size_t kMaxConcurrentReads = 16;

// A batch is read on the calling thread only if it is small and reads have been fast lately. The
// pool pays off when reads miss the page cache, because a few of them then overlap; it costs more
// than the reads when they hit it. A read counts by how much longer it took than copying its bytes
// out of the page cache: a hit takes a few microseconds more, a miss on flash ten times that or
// more. The average of that excess (1/8 weight) is shared by every reader. On NVMe, cold phrase
// queries ran 4-8% slower with the threshold at 40 us and level with the pool at 25 us and below,
// while the warm gain held from 15 us up. It starts at zero, so a cold start reads its first
// batches inline until the average has caught up, and a batch read inline sends the segments it
// has left to the pool as soon as one of its reads is slow.
constexpr size_t kInlineMaxBatchBytes = 256 * 1024;
constexpr int64_t kSlowSmallReadNs = 20 * 1000;
// The low end of what one thread copies out of the page cache, so a hit is not taken for a miss.
constexpr int64_t kPageCacheBytesPerNs = 4;
std::atomic<int64_t> g_small_read_ns {0};
std::atomic<bool> g_slow_read_hand_off {true}; // only tests turn this off

// Notes how much longer than copying its `len` bytes a read took; returns whether it was slow.
bool note_read(int64_t ns, size_t len) {
    const int64_t excess = ns - static_cast<int64_t>(len) / kPageCacheBytesPerNs;
    const int64_t average = g_small_read_ns.load(std::memory_order_relaxed);
    g_small_read_ns.store(average + (excess - average) / 8, std::memory_order_relaxed);
    return excess >= kSlowSmallReadNs;
}
} // namespace

void DorisSniiFileReader::reset_read_latency_for_test() {
    g_small_read_ns.store(0, std::memory_order_relaxed);
}

void DorisSniiFileReader::set_slow_read_hand_off_for_test(bool enabled) {
    g_slow_read_hand_off.store(enabled, std::memory_order_relaxed);
}

thread_local const io::IOContext* DorisSniiFileReader::_scoped_io_ctx = nullptr;
ThreadPool* DorisSniiFileReader::_io_pool_for_test = nullptr;

Status DorisSniiFileWriter::append(::doris::snii::Slice data) {
    if (_writer == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("doris writer is null");
    }
    return _writer->append(Slice(reinterpret_cast<const char*>(data.data()), data.size()));
}

Status DorisSniiFileWriter::finalize() {
    if (_writer == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("doris writer is null");
    }
    return Status::OK();
}

uint64_t DorisSniiFileWriter::bytes_written() const {
    return _writer == nullptr ? 0 : _writer->bytes_appended();
}

DorisSniiFileReader::DorisSniiFileReader(io::FileReaderSPtr reader, const io::IOContext* io_ctx,
                                         bool direct_remote_io, bool local_fs)
        : _reader(std::move(reader)),
          _direct_remote_io(direct_remote_io),
          _local_fs(local_fs),
          _default_io_ctx(_make_index_io_context(io_ctx)) {}

io::IOContext DorisSniiFileReader::_make_index_io_context(const io::IOContext* io_ctx) {
    io::IOContext index_io_ctx;
    if (io_ctx != nullptr) {
        index_io_ctx = *io_ctx;
    }
    index_io_ctx.is_inverted_index = true;
    // is_index_data is inherited from io_ctx: META scopes set it true at the source
    // (index_file_reader), non-meta reads default to false.
    //
    // Every SNII remote read is funnelled through here, and nothing else is, so this
    // is where the session variable becomes a cache policy. Deciding it at the shared
    // consult site instead would need an is_snii bit on IOContext and would silently
    // catch CLucene reads, which clone the same upstream context.
    if (index_io_ctx.inverted_index_snii_read_no_write_file_cache &&
        index_io_ctx.reader_type == ReaderType::READER_QUERY && !index_io_ctx.is_warmup) {
        index_io_ctx.file_cache_miss_policy = io::FileCacheMissPolicy::REMOTE_ONLY_ON_MISS;
    }
    return index_io_ctx;
}

DorisSniiFileReader::ScopedIOContext::ScopedIOContext(const io::IOContext* io_ctx)
        : _previous(_scoped_io_ctx), _io_ctx(DorisSniiFileReader::_make_index_io_context(io_ctx)) {
    _scoped_io_ctx = &_io_ctx;
}

DorisSniiFileReader::ScopedIOContext::~ScopedIOContext() {
    _scoped_io_ctx = _previous;
}

Status DorisSniiFileReader::read_at(uint64_t offset, size_t len, std::vector<uint8_t>* out) {
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("output buffer is null");
    }
    RETURN_IF_ERROR(_check_read_range(offset, len));
    RETURN_IF_ERROR(_read_at(offset, len, out, _current_io_ctx()));
    if (len > 0) {
        _record_read_stats(cast_set<int64_t>(len), cast_set<int64_t>(len), 1, 1);
    }
    return Status::OK();
}

// NOLINTNEXTLINE(readability-non-const-parameter): out is the SNII read output buffer.
Status DorisSniiFileReader::read_into(uint64_t offset, uint8_t* out, size_t out_len) {
    if (out_len == 0) {
        return Status::OK();
    }
    if (out == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("output buffer is null");
    }
    RETURN_IF_ERROR(_check_read_range(offset, out_len));
    size_t bytes_read = 0;
    RETURN_IF_ERROR(_read_file(offset, Slice(out, out_len), &bytes_read, _current_io_ctx()));
    if (bytes_read != out_len) {
        return Status::Error<ErrorCode::IO_ERROR, false>(fmt::format(
                "short read at offset {}, expect {}, got {}", offset, out_len, bytes_read));
    }
    _record_read_stats(cast_set<int64_t>(out_len), cast_set<int64_t>(out_len), 1, 1);
    return Status::OK();
}

// NOLINTNEXTLINE(readability-non-const-parameter): out is the SNII read output buffer.
Status DorisSniiFileReader::_read_at(uint64_t offset, size_t len, std::vector<uint8_t>* out,
                                     const io::IOContext* io_ctx) const {
    DCHECK(out != nullptr);
    DCHECK(_check_read_range(offset, len).ok());
    if (len == 0) {
        out->clear();
        return Status::OK();
    }
    out->resize(len);
    size_t bytes_read = 0;
    RETURN_IF_ERROR(_read_file(offset, Slice(out->data(), len), &bytes_read, io_ctx));
    if (bytes_read != len) {
        return Status::Error<ErrorCode::IO_ERROR, false>(
                fmt::format("short read at offset {}, expect {}, got {}", offset, len, bytes_read));
    }
    return Status::OK();
}

Status DorisSniiFileReader::_read_file(uint64_t offset, Slice result, size_t* bytes_read,
                                       const io::IOContext* io_ctx) const {
    DCHECK(_reader != nullptr);
    DCHECK(io_ctx != nullptr);
    // A block that a miss fills from a peer is served from the local cache afterwards, and no check
    // read that copy. So any read that fills a block of checked bkd_data skips peer reads.
    std::optional<io::IOContext> no_peer_io_ctx;
    if (!io_ctx->bypass_peer_read && _fills_checked_bkd_data_block(offset, result.size)) {
        no_peer_io_ctx.emplace(*io_ctx);
        no_peer_io_ctx->bypass_peer_read = true;
        io_ctx = &*no_peer_io_ctx;
    }
    TEST_SYNC_POINT_RETURN_WITH_VALUE("DorisSniiFileReader::_read_at",
                                      Status::IOError("injected SNII read failure"), offset,
                                      result.size, io_ctx);
    return _reader->read_at(offset, result, bytes_read, io_ctx);
}

bool DorisSniiFileReader::_fills_checked_bkd_data_block(uint64_t offset, size_t len) const {
    DCHECK_GT(len, 0);
    // Only a cloud BE's file cache reads peers, and peer reads can be turned on at any time. A BE
    // without a file cache never checks the block size, so it can be 0 there.
    const int64_t block = config::file_cache_each_block_size;
    // A heartbeat can update cloud_unique_id during this read; use its published mode rather
    // than the mutable string, including while validation or persistence holds the config lock.
    if (!config::get_snii_bkd_cloud_mode() || block <= 0) {
        return false;
    }
    // The reads of the directory come before its extents are known.
    if (!_bkd_data_extents.has_value()) {
        return true;
    }
    // A miss fills every block of the range the file cache aligns the read to.
    const auto [align_left, align_size] =
            io::CachedRemoteFileReader::s_align_size(offset, len, _reader->size());
    const auto block_size = static_cast<uint64_t>(block);
    const uint64_t first_block = align_left / block_size;
    const uint64_t last_block = (align_left + align_size - 1) / block_size;
    return std::ranges::any_of(*_bkd_data_extents, [&](const FileExtent& extent) {
        return extent.length > 0 && bkd_data_check_covers(extent.length) &&
               extent.offset / block_size <= last_block &&
               first_block <= (extent.offset + extent.length - 1) / block_size;
    });
}

void DorisSniiFileReader::set_bkd_data_extents(std::vector<FileExtent> extents) {
    _bkd_data_extents = std::move(extents);
}

// NOLINTBEGIN(readability-non-const-parameter): outs is the SNII batch read output buffer.
Status DorisSniiFileReader::read_batch(const std::vector<::doris::snii::io::Range>& ranges,
                                       index_query::IoReadResult* outs) {
    if (outs == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("output buffers is null");
    }
    outs->clear();
    outs->views.resize(ranges.size());
    if (ranges.empty()) {
        return Status::OK();
    }

    // Plan section reads from in-memory metadata.
    struct IndexedRange {
        uint64_t offset = 0;
        size_t len = 0;
        size_t index = 0;
    };
    int64_t request_bytes = 0;
    std::vector<IndexedRange> sorted;
    sorted.reserve(ranges.size());
    for (size_t i = 0; i < ranges.size(); ++i) {
        RETURN_IF_ERROR(_check_read_range(ranges[i].offset, ranges[i].len));
        request_bytes += cast_set<int64_t>(ranges[i].len);
        if (ranges[i].len == 0) {
            continue;
        }
        sorted.push_back({ranges[i].offset, ranges[i].len, i});
    }
    if (sorted.empty()) {
        return Status::OK();
    }
    // F27: callers (BatchRangeFetcher::fetch) already pass offset-sorted ranges;
    // only pay for a sort when the input is actually out of order.
    auto by_offset = [](const IndexedRange& lhs, const IndexedRange& rhs) {
        return lhs.offset < rhs.offset;
    };
    if (!std::ranges::is_sorted(sorted, by_offset)) {
        std::ranges::sort(sorted, by_offset);
    }

    // Coalesce the sorted ranges into disjoint physical segments.
    struct Seg {
        uint64_t offset = 0;
        size_t len = 0;
        size_t begin = 0; // first index into `sorted` covered by this segment
        size_t end = 0;   // one-past-last index into `sorted`
    };
    constexpr uint64_t max_coalesced_gap = 4096;
    constexpr uint64_t max_coalesced_read = 1ULL << 20;
    std::vector<Seg> segs;
    for (size_t begin = 0; begin < sorted.size();) {
        uint64_t read_offset = sorted[begin].offset;
        uint64_t read_end = sorted[begin].offset + sorted[begin].len;
        size_t end = begin + 1;
        while (end < sorted.size()) {
            const uint64_t next_end = sorted[end].offset + sorted[end].len;
            if ((sorted[end].offset > read_end &&
                 sorted[end].offset - read_end > max_coalesced_gap) ||
                next_end - read_offset > max_coalesced_read) {
                break;
            }
            read_end = std::max(read_end, next_end);
            ++end;
        }
        Seg seg;
        seg.offset = read_offset;
        seg.len = cast_set<size_t>(read_end - read_offset);
        seg.begin = begin;
        seg.end = end;
        segs.push_back(seg);
        begin = end;
    }

    // Allocate physical buffers and private I/O contexts before submitting reads.
    const size_t num_segs = segs.size();
    const io::IOContext* base_io_ctx = _current_io_ctx();
    outs->buffers.resize(num_segs);
    std::vector<io::FileCacheStatistics> seg_stats(num_segs);
    std::vector<io::IOContext> seg_io_ctx(num_segs);
    std::vector<Status> seg_status(num_segs);
    int64_t read_bytes = 0;
    for (size_t s = 0; s < num_segs; ++s) {
        const Seg& seg = segs[s];
        outs->buffers[s].resize(seg.len);
        seg_io_ctx[s] = *base_io_ctx;
        seg_io_ctx[s].file_cache_stats =
                base_io_ctx->file_cache_stats != nullptr ? &seg_stats[s] : nullptr;
        read_bytes += cast_set<int64_t>(seg.len);
    }

    // Run the planned physical reads, concurrently when a pool is available. Returns whether the
    // read was timed and slow, i.e. probably missed the page cache.
    auto run_segment = [&](size_t s) {
        // Only local reads are timed: the average decides about local readers, and a remote or
        // cached-remote read takes a millisecond that says nothing about the page cache.
        const bool timed = _local_fs && segs[s].len <= kInlineMaxBatchBytes;
        const auto begin =
                timed ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point {};
        seg_status[s] = _read_at(segs[s].offset, segs[s].len, &outs->buffers[s], &seg_io_ctx[s]);
        if (!timed || !seg_status[s].ok()) {
            return false;
        }
        return note_read(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                 std::chrono::steady_clock::now() - begin)
                                 .count(),
                         segs[s].len);
    };
    ThreadPool* pool = _select_io_pool();
    // Reads segments [first, num_segs) on the pool, at most kMaxConcurrentReads at a time.
    auto fan_out = [&](size_t first) {
        // Carried onto the pool threads below. They are "Orphan" threads with no MemTrackerLimiter
        // of their own (buffered_reader.cpp:426), and the read does allocate down there: in cloud
        // mode _read_at reaches CachedRemoteFileReader::read_at_impl ->
        // _read_from_indirect_cache -> _read_remote_blocks_into_cache -> _execute_remote_read ->
        // _execute_s3_fallback, which does `new char[span_size]`. Without this the span is charged
        // to no tracker at all, which memory_orphan_check() (on by default) treats as a bug.
        // Same shape as the hedged-read path in cached_remote_file_reader.cpp:500-505.
        const std::shared_ptr<ResourceContext> parent_resource_ctx =
                thread_context()->resource_ctx();
        for (size_t base = first; base < num_segs; base += kMaxConcurrentReads) {
            const size_t wave_end = std::min(base + kMaxConcurrentReads, num_segs);
            ::doris::CountDownLatch latch(cast_set<int>(wave_end - base));
            for (size_t s = base; s < wave_end; ++s) {
                Status submit_st =
                        pool->submit_func([&run_segment, &latch, s, parent_resource_ctx]() {
                            std::unique_ptr<AttachTask> attach_task;
                            if (parent_resource_ctx != nullptr) {
                                attach_task = std::make_unique<AttachTask>(parent_resource_ctx);
                            }
                            run_segment(s);
                            latch.count_down();
                        });
                if (!submit_st.ok()) {
                    // Pool full/shut down: read this segment inline; never skip
                    // the count_down or the latch would not drain.
                    run_segment(s);
                    latch.count_down();
                }
            }
            latch.wait();
        }
    };
    // Submitting to the shared pool and waiting costs far more than a small read from the page
    // cache, and a query that issues thousands of such batches queues on the pool's lock. Only
    // local files take this path: a remote or cached-remote read is slow enough that fanning out
    // pays, and so is a local read that misses the page cache.
    const int32_t inline_max_segments = config::snii_inline_read_max_segments;
    const bool inline_read = _local_fs && inline_max_segments > 0 &&
                             num_segs <= static_cast<size_t>(inline_max_segments) &&
                             read_bytes <= static_cast<int64_t>(kInlineMaxBatchBytes) &&
                             g_small_read_ns.load(std::memory_order_relaxed) < kSlowSmallReadNs;
    size_t serial_rounds = _compute_num_waves(num_segs);
    if (inline_read) {
        // A read on the calling thread is one dependent round per segment. A slow one means the
        // page cache missed although recent reads hit it, so the segments left overlap in the pool.
        size_t next = 0;
        while (next < num_segs) {
            const bool slow = run_segment(next++);
            if (slow && pool != nullptr && num_segs - next > 1 &&
                g_slow_read_hand_off.load(std::memory_order_relaxed)) {
                break;
            }
        }
        serial_rounds = next + _compute_num_waves(num_segs - next);
        if (next < num_segs) {
            fan_out(next);
        }
    } else if (pool != nullptr && num_segs > 1) {
        fan_out(0);
    } else {
        // Serial fallback: no executor (e.g. tools without ExecEnv) or a single
        // segment (avoids micro-batch scheduling overhead).
        for (size_t s = 0; s < num_segs; ++s) {
            run_segment(s);
        }
    }

    // Merge per-segment statistics before returning any read error so completed I/O remains visible.
    if (base_io_ctx->file_cache_stats != nullptr) {
        for (size_t s = 0; s < num_segs; ++s) {
            _merge_file_cache_statistics(base_io_ctx->file_cache_stats, seg_stats[s]);
        }
    }
    Status first_error = Status::OK();
    int64_t completed_request_bytes = 0;
    int64_t completed_read_bytes = 0;
    for (size_t s = 0; s < num_segs; ++s) {
        if (!seg_status[s].ok()) {
            if (first_error.ok()) {
                first_error = seg_status[s];
            }
            continue;
        }
        completed_read_bytes += cast_set<int64_t>(segs[s].len);
        for (size_t i = segs[s].begin; i < segs[s].end; ++i) {
            completed_request_bytes += cast_set<int64_t>(sorted[i].len);
        }
    }
    if (!first_error.ok()) {
        // Record only what actually completed so the logical counters stay
        // truthful for the failed batch; ranges/rounds reflect what was issued.
        _record_read_stats(completed_request_bytes, completed_read_bytes,
                           cast_set<int64_t>(num_segs), cast_set<int64_t>(serial_rounds));
        return first_error;
    }
    for (size_t s = 0; s < num_segs; ++s) {
        const Seg& seg = segs[s];
        const std::span<const uint8_t> bytes(outs->buffers[s]);
        for (size_t i = seg.begin; i < seg.end; ++i) {
            const uint64_t pos = sorted[i].offset - seg.offset;
            outs->views[sorted[i].index] = bytes.subspan(cast_set<size_t>(pos), sorted[i].len);
        }
    }
    _record_read_stats(request_bytes, read_bytes, cast_set<int64_t>(num_segs),
                       cast_set<int64_t>(serial_rounds));
    return Status::OK();
}
// NOLINTEND(readability-non-const-parameter)

uint64_t DorisSniiFileReader::size() const {
    return _reader == nullptr ? 0 : _reader->size();
}

const io::IOContext* DorisSniiFileReader::_current_io_ctx() const {
    return _scoped_io_ctx != nullptr ? _scoped_io_ctx : &_default_io_ctx;
}

void DorisSniiFileReader::_record_read_stats(int64_t request_bytes, int64_t read_bytes,
                                             int64_t range_read_count,
                                             int64_t serial_read_rounds) const {
    const auto* io_ctx = _current_io_ctx();
    if (io_ctx->file_cache_stats == nullptr) {
        return;
    }
    auto* stats = io_ctx->file_cache_stats;
    stats->inverted_index_request_bytes += request_bytes;
    stats->inverted_index_read_bytes += read_bytes;
    stats->inverted_index_range_read_count += range_read_count;
    stats->inverted_index_serial_read_rounds += serial_read_rounds;
    if (_direct_remote_io) {
        // No CachedRemoteFileReader below us: every byte this reader fetched was a
        // direct remote GET, so account it as physical remote IO here.
        stats->inverted_index_remote_physical_read_bytes += read_bytes;
    }
}

void DorisSniiFileReader::set_io_thread_pool_for_test(ThreadPool* pool) {
    _io_pool_for_test = pool;
}

ThreadPool* DorisSniiFileReader::_select_io_pool() {
    if (_io_pool_for_test != nullptr) {
        return _io_pool_for_test;
    }
    if (ExecEnv::ready()) {
        return ExecEnv::GetInstance()->buffered_reader_prefetch_thread_pool();
    }
    return nullptr;
}

size_t DorisSniiFileReader::_compute_num_waves(size_t seg_count) {
    if (seg_count == 0) {
        return 0;
    }
    return (seg_count + kMaxConcurrentReads - 1) / kMaxConcurrentReads;
}

void DorisSniiFileReader::_merge_file_cache_statistics(io::FileCacheStatistics* dst,
                                                       const io::FileCacheStatistics& src) {
    if (dst == nullptr) {
        return;
    }
    // Delegate to the canonical field list so per-wave private stats can never
    // silently drop fields the general layer adds (e.g. write_cache_io_timer,
    // remote_only_on_miss_*), which a hand-rolled copy here used to do.
    dst->merge_from(src);
}

Status DorisSniiFileReader::_check_read_range(uint64_t offset, size_t len) const {
    if (_reader == nullptr) {
        return Status::Error<ErrorCode::INVALID_ARGUMENT, false>("doris reader is null");
    }
    if (offset > std::numeric_limits<uint64_t>::max() - len) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                fmt::format("read range overflows: offset {}, len {}", offset, len));
    }
    const uint64_t end = offset + len;
    if (end > _reader->size()) {
        return Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                fmt::format("read range exceeds file size: offset {}, len {}, file size {}", offset,
                            len, _reader->size()));
    }
    return Status::OK();
}

} // namespace doris::segment_v2::snii_doris
