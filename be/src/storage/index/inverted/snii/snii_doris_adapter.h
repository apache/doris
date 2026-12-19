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

#include <memory>
#include <optional>
#include <vector>

#include "common/status.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_writer.h"
#include "io/io_common.h"
#include "storage/index/inverted/snii/io/file_reader.h"
#include "storage/index/inverted/snii/io/file_writer.h"
#include "util/slice.h"

namespace doris {
class ThreadPool;
} // namespace doris

namespace doris::segment_v2::snii_doris {

// Whether queries check a bkd_data of `length` bytes against its crc32c before they read it, under
// snii_bkd_data_crc_check_max_bytes.
bool bkd_data_check_covers(uint64_t length);

class DorisSniiFileWriter final : public ::doris::snii::io::FileWriter {
public:
    explicit DorisSniiFileWriter(io::FileWriter* writer) : _writer(writer) {}

    Status append(::doris::snii::Slice data) override;
    Status finalize() override;
    uint64_t bytes_written() const override;

private:
    io::FileWriter* _writer = nullptr;
};

class DorisSniiFileReader final : public ::doris::snii::io::FileReader {
public:
    // The offset and length of one sub-file of the container.
    struct FileExtent {
        uint64_t offset = 0;
        uint64_t length = 0;
    };

    class ScopedIOContext {
    public:
        explicit ScopedIOContext(const io::IOContext* io_ctx);
        ~ScopedIOContext();

        ScopedIOContext(const ScopedIOContext&) = delete;
        ScopedIOContext& operator=(const ScopedIOContext&) = delete;

    private:
        const io::IOContext* _previous = nullptr;
        io::IOContext _io_ctx;
    };

    // `direct_remote_io` marks a reader whose byte ranges are served straight from
    // remote storage with no CachedRemoteFileReader in between (NO_CACHE on a
    // non-local filesystem). Only that layer would normally
    // account physical remote bytes, so this reader then counts its own reads as
    // physical remote IO. Never set it for cached or local readers: the former
    // double-counts, the latter reports local disk as remote fetch volume.
    // `local_fs` marks a reader over the local filesystem. A small batch read from it runs on the
    // calling thread while reads are fast (config::snii_inline_read_max_segments); remote readers
    // always fan out.
    explicit DorisSniiFileReader(io::FileReaderSPtr reader, const io::IOContext* io_ctx = nullptr,
                                 bool direct_remote_io = false, bool local_fs = false);

    Status read_at(uint64_t offset, size_t len, std::vector<uint8_t>* out) override;
    // Fills the caller's buffer directly (no vector round-trip) under the same
    // scoped-IOContext resolution as read_at. An ANN blob's input (SniiAnnInput)
    // reads through this, so both its refills and its large-read bypass land
    // blob bytes straight in the destination array.
    Status read_into(uint64_t offset, uint8_t* out, size_t out_len) override;
    Status read_batch(const std::vector<::doris::snii::io::Range>& ranges,
                      index_query::IoReadResult* outs) override;
    uint64_t size() const override;

    // Takes the extent of every bkd_data in the container's directory. Called once the directory is
    // read and before the reader is shared. Until then every read skips peer reads.
    void set_bkd_data_extents(std::vector<FileExtent> extents);

    // Test-only: inject (or clear with nullptr) the thread pool used to fan out
    // batch segment reads. nullptr (default) routes to the BE buffered-reader
    // prefetch pool when ExecEnv is ready, otherwise a serial fallback.
    static void set_io_thread_pool_for_test(ThreadPool* pool);
    // Test-only: forget the measured read latency, so the next batch is judged afresh.
    static void reset_read_latency_for_test();
    // Test-only: whether a slow read sends the rest of an inline batch to the pool. Any read can be
    // slow on a busy host, so a test that a batch stays on the calling thread turns this off.
    static void set_slow_read_hand_off_for_test(bool enabled);

private:
    static io::IOContext _make_index_io_context(const io::IOContext* io_ctx);
    Status _check_read_range(uint64_t offset, size_t len) const;
    Status _read_at(uint64_t offset, size_t len, std::vector<uint8_t>* out,
                    const io::IOContext* io_ctx) const;
    // Reads `result.size` bytes at `offset` from the file. Every read of the file passes here.
    Status _read_file(uint64_t offset, Slice result, size_t* bytes_read,
                      const io::IOContext* io_ctx) const;
    // Whether the file cache blocks that a read of `len` bytes at `offset` fills on a miss include
    // one that holds checked bkd_data, on a BE where a miss can fill blocks from a peer.
    bool _fills_checked_bkd_data_block(uint64_t offset, size_t len) const;
    const io::IOContext* _current_io_ctx() const;
    void _record_read_stats(int64_t request_bytes, int64_t read_bytes, int64_t range_read_count,
                            int64_t serial_read_rounds) const;

    // Selects the executor for parallel batch segment reads: the test seam if
    // set, else the BE prefetch pool when ExecEnv is ready, else nullptr (the
    // caller then reads segments serially).
    static ThreadPool* _select_io_pool();
    // Number of dependent serial dispatch waves for `seg_count` physical
    // segments given the per-call concurrency cap. This is the F19 metric:
    // a coalesced batch of <= cap segments is a single concurrent round.
    static size_t _compute_num_waves(size_t seg_count);
    // Folds a per-segment private stats slot back into the shared sink (disjoint
    // physical reads never race on it). Delegates to FileCacheStatistics::merge_from
    // so the field list can never drift from io_common.h.
    static void _merge_file_cache_statistics(io::FileCacheStatistics* dst,
                                             const io::FileCacheStatistics& src);

    io::FileReaderSPtr _reader;
    const bool _direct_remote_io = false;
    const bool _local_fs = false;
    io::IOContext _default_io_ctx;
    // The bkd_data extents of the directory, unset until the directory is read.
    std::optional<std::vector<FileExtent>> _bkd_data_extents;
    static thread_local const io::IOContext* _scoped_io_ctx;
    // Test seam for the batch-read executor; see set_io_thread_pool_for_test.
    static ThreadPool* _io_pool_for_test;
};

} // namespace doris::segment_v2::snii_doris
