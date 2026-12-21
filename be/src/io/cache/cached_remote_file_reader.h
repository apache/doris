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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <shared_mutex>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/status.h"
#include "io/cache/block_file_cache.h"
#include "io/cache/file_block.h"
#include "io/cache/file_cache_common.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_reader_writer_fwd.h"
#include "io/fs/path.h"
#include "util/slice.h"

namespace doris::io {
struct AsyncCacheWriteEpoch;
struct IOContext;
struct FileCacheStatistics;
struct PeerFetchResult;
class PartialBlockWritebackManager;
class RangeCacheWriteback;

} // namespace doris::io

namespace doris {
struct PeerCandidate;
}

namespace doris::io {
struct SourceReadBreakdown {
    int64_t local_bytes = 0;
    int64_t remote_bytes = 0;
    int64_t peer_bytes = 0;
};
using PeerFetchedBlockSet = std::unordered_set<const FileBlock*>;

class CachedRemoteFileReader final : public FileReader,
                                     public std::enable_shared_from_this<CachedRemoteFileReader> {
public:
    /// Construct a cached reader on top of a remote reader.
    /// @param[in] remote_file_reader Underlying reader used for remote/peer fallback reads.
    /// @param[in] opts File reader options used to initialize cache identity and policy.
    /// @return None.
    CachedRemoteFileReader(FileReaderSPtr remote_file_reader, const FileReaderOptions& opts);

    /// Destroy the cached reader and release direct cache-file ownership tracked by this reader.
    /// @return None.
    ~CachedRemoteFileReader() override;

    /// Close the underlying remote reader.
    /// @return OK on success; otherwise the close error from the underlying reader.
    Status close() override;

    /// Get the path of the underlying file.
    /// @return Reference to the remote reader path.
    const Path& path() const override { return _remote_file_reader->path(); }

    /// Get the logical size of the underlying file.
    /// @return File size in bytes.
    size_t size() const override { return _remote_file_reader->size(); }

    /// Check whether the underlying reader has been closed.
    /// @return true if the underlying reader is closed; otherwise false.
    bool closed() const override { return _remote_file_reader->closed(); }

    /// Expose the wrapped remote reader.
    /// @return Raw pointer to the underlying reader owned by this object.
    FileReader* get_remote_reader() { return _remote_file_reader.get(); }

    /// Build the immutable cache metadata used to write back consumed query read-ahead ranges.
    /// The returned object reads directly from the inner reader while retaining this wrapper,
    /// keeping its destructor from closing the source before background hole fills finish.
    /// A no-write request returns nullptr.
    std::shared_ptr<RangeCacheWriteback> make_range_cache_writeback(
            const IOContext& io_context, PartialBlockWritebackManager* partial_block_manager) const;

    /// Align a read range to file-cache block boundaries.
    /// @param[in] offset Requested read offset in bytes.
    /// @param[in] size Requested read size in bytes.
    /// @param[in] length Total file length in bytes.
    /// @return Pair of aligned start offset and aligned size.
    static std::pair<size_t, size_t> s_align_size(size_t offset, size_t size, size_t length);

    int64_t mtime() const override { return _remote_file_reader->mtime(); }

    // Use the same effective policy as a foreground read, including per-read overrides.
    bool uses_sync_cache_write(const IOContext& ctx) const {
        return _resolve_cache_write_mode(&ctx) == CacheWriteMode::SYNC_WRITE;
    }

    // Asynchronously prefetch a range of file cache blocks.
    // This method triggers read file cache in dryrun mode to warm up the cache
    // without actually reading the data into user buffers.
    //
    // Parameters:
    //   offset: Starting offset in the file
    //   size: Number of bytes to prefetch
    //   io_ctx: IO context (can be nullptr, will create a dryrun context internally)
    //
    // Note: This is a best-effort operation. Errors are logged but not returned.
    void prefetch_range(size_t offset, size_t size, const IOContext* io_ctx = nullptr);

protected:
    /// Read bytes from cache when possible and fall back to peer/S3 when needed.
    /// @param[in] offset Start offset in the file.
    /// @param[out] result Destination buffer for the requested bytes.
    /// @param[out] bytes_read Number of bytes copied into result.
    /// @param[in] io_ctx IO context carrying dry-run, warmup and statistics options.
    /// @return OK on success; otherwise an error from cache lookup or remote read.
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const IOContext* io_ctx) override;

private:
    struct AsyncReadBlock;
    struct AsyncReadPlan;
    struct AsyncRemoteSpan;

    enum class FileCacheReadType {
        DATA,
        INVERTED_INDEX,
        SEGMENT_FOOTER_INDEX,
    };

    /// Initialize cache metadata for Doris-table files.
    /// @return None.
    void _init_doris_table_cache();

    /// Initialize cache metadata for external-table files.
    /// @param[in] opts Reader options used to choose cache key and cache base path.
    /// @return None.
    void _init_external_table_cache(const FileReaderOptions& opts);

    /// Check whether this reader can read cache files directly without get_or_set.
    /// @return true when direct cache-file reads are enabled for Doris-table files.
    bool _can_read_cache_file_directly() const;

    /// Decide whether remote cache miss reads should try peer cache first.
    /// @param[in] io_ctx IO context for warmup and request-mode checks.
    /// @return true if peer read is enabled for this request; otherwise false.
    bool _should_read_from_peer(const IOContext* io_ctx) const;

    /// Resolve the write policy for the current read instead of freezing a global setting in the
    /// reader constructor. Explicit cache-population reads always remain synchronous.
    /// @param[in] io_ctx Per-read flags and an optional write-mode override.
    /// @return The effective no-write, synchronous, or asynchronous cache-write mode.
    CacheWriteMode _resolve_cache_write_mode(const IOContext* io_ctx) const;

    /// Serve a normal read while moving cache-miss writes off the query thread. The method uses
    /// the first and last remotely covered blocks as one range, matching the synchronous path's
    /// preference for a single remote operation over fine-grained hole processing.
    /// @param[in] offset Original user read offset.
    /// @param[out] result Destination buffer for the complete user request.
    /// @param[in] bytes_req Requested user bytes.
    /// @param[in] already_read Prefix bytes already filled by the direct-cache path.
    /// @param[out] bytes_read Total completed user bytes.
    /// @param[in,out] stats Per-read cache statistics.
    /// @param[in,out] source_read_breakdown Local/remote byte attribution for query profiles.
    /// @param[in] io_ctx Context passed to cache lookup and remote IO.
    /// @return OK on success; otherwise the remote-read error.
    Status _read_async_write_path(size_t offset, Slice result, size_t bytes_req,
                                  size_t already_read, size_t* bytes_read, ReadStatistics& stats,
                                  SourceReadBreakdown& source_read_breakdown,
                                  const IOContext* io_ctx);

    /// Build ordered, gap-free cache-block coverage for the unread suffix. Block offsets are
    /// cache-block aligned; only the physical EOF block may be short. Vector indexes remain
    /// identical across inflight lookup, cache probe, materialization, remote slicing, and task
    /// submission. A fully inflight-covered request skips BlockFileCache::probe; otherwise one
    /// whole-range probe returns exactly one entry per logical block.
    /// @param[in] remaining_offset First user byte not filled by the direct-cache path.
    /// @param[in] remaining_size Number of unread user bytes.
    /// @param[in] write_epoch Epoch captured before any lookup or remote IO.
    /// @param[in] io_ctx Context used to build the cache admission/probe context.
    /// @param[in,out] stats Lookup and probe counters updated during planning.
    /// @return Plan that owns any retained probe blocks and first-to-last remote range.
    AsyncReadPlan _build_async_read_plan(size_t remaining_offset, size_t remaining_size,
                                         AsyncCacheWriteEpoch write_epoch, const IOContext* io_ctx,
                                         ReadStatistics& stats);

    /// Copy one block already available from an inflight buffer or downloaded cache file. Cache
    /// state is revalidated before IO; a race is reported to the caller as a simple full-range
    /// remote fallback.
    /// @param[in] plan Plan owning the probed blocks and user boundaries.
    /// @param[in] block_index Index of the aligned block and its matching probe result.
    /// @param[in] user_offset Original user request offset used to locate the destination slice.
    /// @param[out] result Destination buffer for the complete user request.
    /// @param[in] cache_context Context used only when a successful local read touches LRU.
    /// @param[in,out] stats Local-read timing counters.
    /// @param[in,out] materialized_bytes User bytes copied from cache or inflight memory.
    /// @param[in,out] need_self_heal Set when a cache file disappears during a local read.
    /// @return true when the block was copied; false when the caller should use remote fallback.
    bool _materialize_async_block(const AsyncReadPlan& plan, size_t block_index, size_t user_offset,
                                  Slice result, const CacheContext& cache_context,
                                  ReadStatistics& stats, size_t* materialized_bytes,
                                  bool* need_self_heal);

    /// Copy only blocks before the first and after the last REMOTE block. When no REMOTE block
    /// exists, copy the entire request. DOWNLOADING blocks outside the remote span keep the
    /// existing wait behavior; blocks inside the span are covered by the same remote read.
    /// @param[in] plan Classified block list and remote boundaries.
    /// @param[in] user_offset Original user request offset.
    /// @param[out] result Destination buffer for side data.
    /// @param[in] cache_context Context used for successful local-cache touches.
    /// @param[in,out] stats Local-read statistics.
    /// @param[in,out] source_read_breakdown Local bytes copied from the covered sides.
    /// @param[in,out] indirect_read_bytes User bytes copied from the covered sides.
    /// @param[in,out] need_self_heal Whether a missing local cache file requires async cleanup.
    /// @return true when all selected cache/inflight blocks were copied; false on a race/read error.
    bool _materialize_async_cached_sides(const AsyncReadPlan& plan, size_t user_offset,
                                         Slice result, const CacheContext& cache_context,
                                         ReadStatistics& stats,
                                         SourceReadBreakdown& source_read_breakdown,
                                         size_t* indirect_read_bytes, bool* need_self_heal);

    /// Read the planned middle span once and copy only its overlap with the unread user range.
    /// Peer is tried when every block in the span is a real cache miss, or, sparsely, when the
    /// non-miss blocks between misses are cached or inflight and were first read locally.
    /// @param[in] plan Source plan containing user boundaries.
    /// @param[in] user_offset Original user request offset.
    /// @param[out] result Destination buffer for the complete user request.
    /// @param[in] need_self_heal Whether stale cache metadata should be removed before remote IO.
    /// @param[in] io_ctx Context passed to remote storage.
    /// @param[in,out] stats Remote-read timing and source flags.
    /// @param[in,out] source_read_breakdown Remote user bytes copied from this span.
    /// @param[in,out] indirect_read_bytes User bytes copied by the indirect path.
    /// @param[out] span Full aligned middle-span payload retained for async tasks.
    /// @return OK on success; otherwise the remote-read error.
    Status _read_async_remote_range(const AsyncReadPlan& plan, size_t user_offset, Slice result,
                                    bool need_self_heal, const IOContext* io_ctx,
                                    ReadStatistics& stats,
                                    SourceReadBreakdown& source_read_breakdown,
                                    size_t* indirect_read_bytes, AsyncRemoteSpan* span);

    /// Decide whether an eligible remote span is read sparsely from peer, count the decision, and
    /// start a candidate fetch when the tablet has no candidate.
    /// @param[in] plan Source plan containing the remote span.
    /// @param[in] user_offset Original user request offset.
    /// @param[out] result Destination buffer for the complete user request.
    /// @param[in] io_ctx Context deciding peer eligibility and cache admission accounting.
    /// @param[in,out] stats Local-read timing and counters.
    /// @param[in] all_misses Whether every block in the span is a real cache miss.
    /// @param[out] local_bytes User bytes copied locally; meaningful only when true is returned.
    /// @param[out] need_self_heal Set when a cached block is missing on disk.
    /// @return true when the span's hits were read locally and peer should get only the misses.
    bool _prepare_async_sparse_peer(const AsyncReadPlan& plan, size_t user_offset, Slice result,
                                    const IOContext* io_ctx, ReadStatistics& stats, bool all_misses,
                                    size_t* local_bytes, bool* need_self_heal);

    /// Copy the cached/inflight blocks inside the remote span so peer can serve only the misses.
    /// @param[in] plan Source plan containing the remote span.
    /// @param[in] user_offset Original user request offset.
    /// @param[out] result Destination buffer for the complete user request.
    /// @param[in] io_ctx Context used for cache admission accounting.
    /// @param[in,out] stats Local-read timing and counters.
    /// @param[out] local_bytes User bytes copied; meaningful only when true is returned.
    /// @param[out] need_self_heal Set when a cached block is missing on disk.
    /// @return false when the span has a DOWNLOADING block, is the whole-range fallback, or a
    /// local read fails; the caller then rereads the span from storage.
    bool _materialize_async_span_hits(const AsyncReadPlan& plan, size_t user_offset, Slice result,
                                      const IOContext* io_ctx, ReadStatistics& stats,
                                      size_t* local_bytes, bool* need_self_heal);

    /// Read only the cache misses of a span whose other blocks were already copied locally: peer
    /// receives just the miss ranges, while a storage fallback still reads the whole span and
    /// copies only the misses from it.
    /// @param[in] plan Source plan containing user boundaries.
    /// @param[in] user_offset Original user request offset.
    /// @param[out] result Destination buffer for the complete user request.
    /// @param[in] io_ctx Context passed to peer and remote storage.
    /// @param[in,out] stats Remote-read timing and source flags.
    /// @param[in] local_bytes User bytes already copied from the span's cached/inflight blocks.
    /// @param[in,out] source_read_breakdown Local, peer or remote user bytes of this span.
    /// @param[in,out] indirect_read_bytes User bytes copied by the indirect path.
    /// @param[out] span Span payload retained for async tasks.
    /// @return OK on success; otherwise the remote-read error.
    Status _read_async_sparse_peer_span(const AsyncReadPlan& plan, size_t user_offset, Slice result,
                                        const IOContext* io_ctx, ReadStatistics& stats,
                                        size_t local_bytes,
                                        SourceReadBreakdown& source_read_breakdown,
                                        size_t* indirect_read_bytes, AsyncRemoteSpan* span);

    /// Enqueue a per-block write task for each real cache-miss block in the remote span. Storage
    /// data is copied into one fixed cache-block-sized tracked buffer; peer data is wrapped without
    /// copying. `write_size` records the valid prefix for a short physical EOF block. A final
    /// insert-if-absent prevents duplicate ownership after IO.
    /// @param[in] plan Classified blocks, remote boundaries, and the epoch captured before IO.
    /// @param[in] span Payload for the plan's first-to-last remote span.
    /// @param[in] io_ctx Context converted to the worker's admission context.
    /// @param[in,out] stats Submission, rejection, allocation, and dedup counters.
    /// @return None.
    void _submit_async_write_tasks(const AsyncReadPlan& plan, const AsyncRemoteSpan& span,
                                   const IOContext* io_ctx, ReadStatistics& stats);

    /// Register a downloaded block in the direct-read map owned by this reader.
    /// @param[in] file_block Downloaded cache block to insert.
    /// @return None.
    void _insert_file_reader(FileBlockSPtr file_block);

    /// Try to satisfy the request by reading already downloaded cache files directly.
    /// @param[in] offset Requested file offset.
    /// @param[out] result Destination buffer for the request.
    /// @param[in] bytes_req Requested byte count.
    /// @param[in] is_dryrun True if local cache IO should be skipped.
    /// @param[in,out] stats Read statistics updated during the attempt.
    /// @param[in,out] already_read Bytes already filled into result by direct cache reads.
    /// @param[out] bytes_read Total bytes read when the whole request is satisfied directly.
    /// @return true if the whole request is completed by direct cache-file reads; otherwise false.
    bool _try_read_from_cached_files_directly(size_t offset, Slice result, size_t bytes_req,
                                              bool is_dryrun, ReadStatistics& stats,
                                              SourceReadBreakdown& source_read_breakdown,
                                              size_t& already_read, size_t* bytes_read);

    /// Collect blocks that still need remote data and update cache-hit statistics.
    /// @param[in] holder Cache blocks covering the aligned request range.
    /// @param[in,out] stats Read statistics updated according to block states.
    /// @return Blocks that should be fetched from peer/S3 by the current reader.
    std::vector<FileBlockSPtr> _collect_remote_read_blocks(const FileBlocksHolder& holder,
                                                           ReadStatistics& stats);

    /// Fetch missing blocks from peer/S3, write them into cache, and copy the overlap to result.
    /// @param[in] empty_blocks Blocks selected for remote fetch.
    /// @param[in] offset Original request offset.
    /// @param[in] bytes_req Original request size.
    /// @param[in] already_read Bytes already produced before this step.
    /// @param[out] result Destination buffer for the original request.
    /// @param[in] is_dryrun True if cache-file writes and local buffer copies should be skipped.
    /// @param[in,out] stats Read statistics updated for remote and local cache work.
    /// @param[in] io_ctx IO context passed to peer/S3 reads.
    /// @param[in,out] indirect_read_bytes Bytes copied into result through the indirect path.
    /// @param[out] empty_start Left boundary of the fetched contiguous empty range.
    /// @param[out] empty_end Right boundary of the fetched contiguous empty range.
    /// @param[out] peer_fetched_blocks Exact blocks fetched by peer in sparse mode; empty for S3.
    /// @return OK on success; otherwise an error from peer/S3 read.
    Status _read_remote_blocks_into_cache(const std::vector<FileBlockSPtr>& empty_blocks,
                                          size_t offset, size_t bytes_req, size_t already_read,
                                          Slice result, bool is_dryrun, ReadStatistics& stats,
                                          SourceReadBreakdown& source_read_breakdown,
                                          const IOContext* io_ctx, size_t& indirect_read_bytes,
                                          size_t& empty_start, size_t& empty_end,
                                          PeerFetchedBlockSet& peer_fetched_blocks);

    /// Read cached blocks that were not covered by the remote-fetch range, with remote fallback.
    /// @param[in] holder Cache blocks covering the aligned request range.
    /// @param[in] offset Original request offset.
    /// @param[in] bytes_req Original request size.
    /// @param[out] result Destination buffer for the original request.
    /// @param[in] is_dryrun True if local cache IO should be skipped.
    /// @param[in] empty_start Left boundary of the range already handled by remote fetch.
    /// @param[in] empty_end Right boundary of the range already handled by remote fetch.
    /// @param[in] peer_fetched_blocks Exact blocks already filled by peer; empty for S3 path.
    /// @param[in,out] stats Read statistics updated for wait, cache, and remote fallback paths.
    /// @param[in,out] indirect_read_bytes Bytes copied into result through this indirect stage.
    /// @param[out] bytes_read Total bytes covered for the original request after this stage.
    /// @return OK on success; otherwise an error from cache read or remote fallback read.
    Status _read_remaining_blocks_from_cache(const FileBlocksHolder& holder, size_t offset,
                                             size_t bytes_req, Slice result, bool is_dryrun,
                                             size_t empty_start, size_t empty_end,
                                             const PeerFetchedBlockSet& peer_fetched_blocks,
                                             ReadStatistics& stats,
                                             SourceReadBreakdown& source_read_breakdown,
                                             size_t& indirect_read_bytes, size_t* bytes_read,
                                             const IOContext* io_ctx);

    /// Read through the block-cache metadata path when direct cache-file reads are insufficient.
    /// @param[in] offset Original request offset.
    /// @param[out] result Destination buffer for the original request.
    /// @param[in] bytes_req Original request size.
    /// @param[in] already_read Bytes already produced by direct cache-file reads.
    /// @param[in] is_dryrun True if local cache IO should be skipped.
    /// @param[out] bytes_read Total bytes read for the request.
    /// @param[in,out] stats Read statistics updated across the indirect path.
    /// @param[in] io_ctx IO context passed to cache lookup and remote read.
    /// @return OK on success; otherwise an error from cache lookup or remote read.
    Status _read_from_indirect_cache(size_t offset, Slice result, size_t bytes_req,
                                     size_t already_read, bool is_dryrun, size_t* bytes_read,
                                     ReadStatistics& stats,
                                     SourceReadBreakdown& source_read_breakdown,
                                     const IOContext* io_ctx);

    /// Try to read the complete request from indexed async-write buffers. Return false without
    /// modifying `result` when any covered cache block has no in-flight entry.
    bool _try_read_from_inflight_buffers(size_t offset, Slice result, size_t bytes_req,
                                         bool is_dryrun, ReadStatistics& stats);

    /// Opt-in snapshot of cache coverage immediately before an exact remote read.
    /// Probes never populate/touch cache blocks, and their result does not alter the IO decision.
    void _trace_remote_miss(size_t offset, size_t size, const IOContext* io_ctx);

    /// Read in-flight buffers or downloaded cache blocks only when one source fully covers the
    /// request; otherwise read remote data directly without writing file cache.
    /// @param[in] offset Original request offset.
    /// @param[out] result Destination buffer for the original request.
    /// @param[in] bytes_req Original request size.
    /// @param[in] is_dryrun True if local cache IO should be skipped.
    /// @param[out] bytes_read Total bytes read for the request.
    /// @param[in,out] stats Read statistics updated for local or remote work.
    /// @param[in,out] source_read_breakdown Source bytes used by profile metrics.
    /// @param[in] io_ctx IO context passed to cache lookup and remote read.
    /// @return OK on success; otherwise an error from cache lookup, cache read, or remote read.
    Status _read_remote_only_on_cache_miss(size_t offset, Slice result, size_t bytes_req,
                                           bool is_dryrun, size_t* bytes_read,
                                           ReadStatistics& stats,
                                           SourceReadBreakdown& source_read_breakdown,
                                           const IOContext* io_ctx);

    /// Fall back to S3: clear peer_result, allocate buffer, and read from remote storage.
    /// @param[in] empty_start Start offset of the contiguous remote-read range.
    /// @param[in] span_size Size of the remote-read range in bytes.
    /// @param[in,out] buffer Span buffer that receives S3 data.
    /// @param[in,out] peer_result Cleared when non-null.
    /// @param[in,out] stats Read statistics updated for S3 execution.
    /// @param[in] io_ctx IO context passed to the remote reader.
    /// @return OK on success; otherwise the S3 read error.
    Status _execute_s3_fallback(size_t empty_start, size_t span_size,
                                std::unique_ptr<char[]>& buffer, PeerFetchResult* peer_result,
                                ReadStatistics& stats, const IOContext* io_ctx);

    /// Sequential peer-then-S3 fallback: try the best peer candidate, update affinity on
    /// success/failure, and fall back to S3 if peer fails.
    /// @param[in] empty_ranges Ranges of the blocks whose data is missing from local cache.
    /// @param[in] empty_start Start offset of the contiguous remote-read range.
    /// @param[in] span_size Size of the remote-read range in bytes.
    /// @param[in,out] buffer Span buffer that receives S3 data on S3 fallback.
    /// @param[in,out] peer_result Peer payloads populated on peer success.
    /// @param[in,out] stats Read statistics updated for peer/S3 execution.
    /// @param[in] io_ctx IO context passed to the remote reader.
    /// @param[in] candidates Peer candidates sorted by affinity.
    /// @param[in] tablet_id Tablet ID for affinity tracking.
    /// @return OK on success; otherwise the S3 read error.
    Status _execute_sequential_peer_read(const std::vector<FileBlock::Range>& empty_ranges,
                                         size_t empty_start, size_t span_size,
                                         std::unique_ptr<char[]>& buffer,
                                         PeerFetchResult* peer_result, ReadStatistics& stats,
                                         const IOContext* io_ctx,
                                         const std::vector<doris::PeerCandidate>& candidates,
                                         int64_t tablet_id);

    /// Read-only check whether this tablet currently has usable peer candidates; the UT peer
    /// debug point counts as one. Never refreshes candidate state.
    /// @return true when a peer read would have a candidate to try.
    bool _has_peer_candidates() const;

    /// Start a background candidate fetch from FE for this tablet unless it is in peer cooldown.
    /// Called when a read finds no candidate.
    /// @return None.
    void _fetch_peer_candidates_unless_cooldown() const;

    /// Execute a remote fetch for the contiguous empty range, trying peer first when enabled.
    /// @param[in] empty_ranges Ranges of the blocks whose data is missing from local cache.
    /// @param[in] empty_start Start offset of the contiguous remote-read range for S3 fallback.
    /// @param[in] span_size Size of the enclosing contiguous remote-read range for S3 fallback.
    /// @param[in,out] buffer Temporary span buffer receiving S3 data.
    /// @param[in,out] peer_result Segmented peer payloads when the peer path succeeds.
    /// @param[in,out] stats Read statistics updated for peer/S3 execution.
    /// @param[in] io_ctx IO context passed to the remote reader.
    /// @return OK on success; otherwise the peer/S3 read error.
    Status _execute_remote_read(const std::vector<FileBlock::Range>& empty_ranges,
                                size_t empty_start, size_t span_size,
                                std::unique_ptr<char[]>& buffer, PeerFetchResult* peer_result,
                                ReadStatistics& stats, const IOContext* io_ctx);

    /// Execute a winner race between peer read and S3 read for cross compute group scenarios.
    /// Launches both peer and S3 reads concurrently in bthreads and returns the first successful
    /// result. Uses bthread::Mutex and bthread::ConditionVariable for synchronization.
    /// @param[in] empty_ranges Ranges of the blocks whose data is missing from local cache.
    /// @param[in] empty_start Start offset of the contiguous remote-read range.
    /// @param[in] span_size Size of the contiguous range for the S3 fallback read.
    /// @param[in,out] buffer Temporary span buffer that receives S3 data on S3 win.
    /// @param[out] peer_result Peer fetch payloads populated when peer wins.
    /// @param[in,out] stats Read statistics updated for the winning path.
    /// @param[in] io_ctx IO context passed to both peer and S3 reads.
    /// @param[in] candidates All peer candidates for the tablet.
    /// @return OK on success with buffer or peer_result populated; otherwise an error.
    Status _execute_winner_race(const std::vector<FileBlock::Range>& empty_ranges,
                                size_t empty_start, size_t span_size,
                                std::unique_ptr<char[]>& buffer, PeerFetchResult* peer_result,
                                ReadStatistics& stats, const IOContext* io_ctx,
                                const std::vector<doris::PeerCandidate>& candidates,
                                int64_t tablet_id);

    /// Merge per-read statistics into the external file-cache statistics accumulator.
    /// @param[in] stats Statistics produced by the current read.
    /// @param[in,out] state Destination statistics accumulator; ignored when null.
    /// @param[in] read_type Logical file-cache read type used for fine-grained profile counters.
    /// @return None.
    void _update_stats(const ReadStatistics& stats,
                       const SourceReadBreakdown& source_read_breakdown, FileCacheStatistics* state,
                       FileCacheReadType read_type) const;

    /// Resolve the write mode once and dispatch adaptation, cache hits and required misses.
    Status _read_with_cache_policy(size_t offset, Slice result, size_t bytes_req,
                                   size_t* bytes_read, const IOContext* io_ctx,
                                   ReadStatistics& stats, SourceReadBreakdown& sources);

    // Time and sample each actual storage read, independently of cache writes or other GETs.
    Status _read_remote_at(size_t offset, Slice result, size_t* bytes_read, const IOContext* io_ctx,
                           ReadStatistics& stats);

    bool _io_adaptor_eligible(size_t bytes, const IOContext* io_ctx) const;
    Status _try_read_with_io_adaptor(size_t offset, Slice result, size_t bytes_req,
                                     CacheWriteMode cache_write_mode, size_t* bytes_read,
                                     const IOContext* io_ctx, ReadStatistics& stats,
                                     SourceReadBreakdown& sources, bool* handled);

    std::atomic<bool> _io_adaptor_remote_failed {false};
    bool _is_doris_table = false;
    CacheAlignMode _cache_align_mode {CacheAlignMode::ALIGN_TO_BLOCK};
    CacheWriteMode _cache_write_mode {CacheWriteMode::DEFAULT};
    int64_t _tablet_id = -1;
    std::string _storage_resource_id;
    FileReaderSPtr _remote_file_reader;
    const bool _io_adaptor_supports_fallback;
    UInt128Wrapper _cache_hash;
    BlockFileCache* _cache = nullptr;
    std::shared_mutex _mtx;
    // Downloaded blocks this reader may read directly, keyed by offset. The references are weak on
    // purpose: the cache decides when a block may go by counting strong references, and a reader
    // that lives as long as its segment must not keep a block busy. Several readers of the same
    // file can know about the same block at once.
    std::map<size_t, std::weak_ptr<FileBlock>> _cache_file_readers;
};

} // namespace doris::io
