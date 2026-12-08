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

#include "io/fs/hdfs_file_reader.h"

#include <stdint.h>

#include <algorithm>
#include <utility>

#include "bvar/latency_recorder.h"
#include "bvar/reducer.h"
#include "common/compiler_util.h" // IWYU pragma: keep
#include "cpp/sync_point.h"
#include "io/fs/err_utils.h"
#include "io/hdfs_util.h"
#include "runtime/thread_context.h"
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_management/io_throttle.h"
#include "runtime/workload_management/resource_context.h"
#include "service/backend_options.h"
#include "util/bvar_helper.h"

namespace doris::io {

bvar::Adder<uint64_t> hdfs_bytes_read_total("hdfs_file_reader", "bytes_read");
bvar::LatencyRecorder hdfs_bytes_per_read("hdfs_file_reader", "bytes_per_read"); // also QPS
bvar::PerSecond<bvar::Adder<uint64_t>> hdfs_read_througthput("hdfs_file_reader",
                                                             "hdfs_read_throughput",
                                                             &hdfs_bytes_read_total);

namespace {

FileHandleCache& hdfs_file_handle_cache() {
    static FileHandleCache cache(config::max_hdfs_file_handle_cache_num, 16,
                                 config::max_hdfs_file_handle_cache_time_sec);
    return cache;
}

Result<FileHandleCache::Accessor> get_file(FileHandleCache& cache, const hdfsFS& fs,
                                           const Path& file, int64_t mtime, int64_t file_size) {
    bool cache_hit;
    FileHandleCache::Accessor accessor;
    RETURN_IF_ERROR_RESULT(cache.get_file_handle(fs, file.native(), mtime, file_size, false,
                                                 &accessor, &cache_hit));
    return accessor;
}

} // namespace

Result<FileReaderSPtr> HdfsFileReader::create(Path full_path, const hdfsFS& fs, std::string fs_name,
                                              const FileReaderOptions& opts) {
    auto path = convert_path(full_path, fs_name);
    auto& cache = hdfs_file_handle_cache();
    return get_file(cache, fs, path, opts.mtime, opts.file_size).transform([&](auto&& accessor) {
        return std::make_shared<HdfsFileReader>(std::move(path), std::move(fs_name), &cache,
                                                std::move(accessor), opts.mtime);
    });
}

HdfsFileReader::HdfsFileReader(Path path, std::string fs_name, FileHandleCache* handle_cache,
                               FileHandleCache::Accessor accessor, int64_t mtime)
        : _path(std::move(path)),
          _fs_name(std::move(fs_name)),
          _handle_cache(handle_cache),
          _mtime(mtime) {
    DORIS_CHECK(_handle_cache != nullptr);
    DORIS_CHECK(accessor.get() != nullptr);
    _fs = accessor.get()->fs();
    _file_size = static_cast<size_t>(accessor.get()->file_size());
    _handle = std::make_shared<SharedHandle>(std::move(accessor));
}

HdfsFileReader::~HdfsFileReader() {
    static_cast<void>(close());
}

HdfsFileReader::SharedHandle::~SharedHandle() {
    // A handle that failed a read may be broken: remove it from the cache and close it instead
    // of handing it to the next reader. ~Accessor returns a healthy handle to the cache.
    if (_broken) {
        _accessor.destroy();
    }
}

Status HdfsFileReader::close() {
    _closed = true;
    return Status::OK();
}

Status HdfsFileReader::read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                                    const IOContext* io_ctx) {
    if (closed()) [[unlikely]] {
        return Status::InternalError("read closed file: {}", _path.native());
    }
    // Keep the handle alive until this read ends, even if a read in another thread fails and
    // drops it from the reader.
    std::shared_ptr<SharedHandle> handle;
    RETURN_IF_ERROR(_get_handle(&handle));
    RETURN_IF_ERROR(handle->get()->ensure_open());
    auto st = do_read_at_impl(*handle->get(), offset, result, bytes_read, io_ctx);
    if (!st.ok()) {
        _drop_failed_handle(handle);
    }
    return st;
}

Status HdfsFileReader::_get_handle(std::shared_ptr<SharedHandle>* handle) {
    std::scoped_lock lock(_handle_lock);
    // After a failed read dropped the handle, take a new one from the cache, so that a reader
    // shared by many queries, such as an index file reader, keeps working.
    if (_handle == nullptr) {
        auto accessor = DORIS_TRY(
                get_file(*_handle_cache, _fs, _path, _mtime, static_cast<int64_t>(_file_size)));
        _handle = std::make_shared<SharedHandle>(std::move(accessor));
    }
    *handle = _handle;
    return Status::OK();
}

void HdfsFileReader::_drop_failed_handle(const std::shared_ptr<SharedHandle>& handle) {
    handle->mark_broken();
    std::scoped_lock lock(_handle_lock);
    // Drop the handle only while it is still the current one. For example, reads A and B share
    // handle 1; A fails and read C takes handle 2; when B then fails, the reader keeps handle 2.
    if (_handle == handle) {
        _handle.reset();
    }
}

Status HdfsFileReader::do_read_at_impl(const HdfsFileHandle& handle, size_t offset, Slice result,
                                       size_t* bytes_read, const IOContext* /*io_ctx*/) {
    if (offset > _file_size) {
        return Status::IOError("offset exceeds file size(offset: {}, file size: {}, path: {})",
                               offset, _file_size, _path.native());
    }

    size_t bytes_req = result.size;
    char* to = result.data;
    bytes_req = std::min(bytes_req, _file_size - offset);
    *bytes_read = 0;
    if (UNLIKELY(bytes_req == 0)) {
        return Status::OK();
    }

    LIMIT_REMOTE_SCAN_IO(bytes_read);

    size_t has_read = 0;
    while (has_read < bytes_req) {
        int64_t max_to_read = bytes_req - has_read;
        tSize to_read = static_cast<tSize>(
                std::min(max_to_read, static_cast<int64_t>(std::numeric_limits<tSize>::max())));
        tSize loop_read;
        {
            SCOPED_BVAR_LATENCY(hdfs_bvar::hdfs_read_latency);
            loop_read = SYNC_POINT_HOOK_RETURN_VALUE(
                    hdfsPread(handle.fs(), handle.file(), offset + has_read, to + has_read,
                              to_read),
                    "HdfsFileReader::do_read_at_impl::hdfsPread");
        }
        {
            [[maybe_unused]] Status error_ret;
            TEST_INJECTION_POINT_RETURN_WITH_VALUE("HdfsFileReader:read_error", error_ret);
        }
        if (loop_read < 0) {
            // invoker maybe just skip Status.NotFound and continue
            // so we need distinguish between it and other kinds of errors
            std::string _err_msg = SYNC_POINT_HOOK_RETURN_VALUE(
                    hdfs_error(), "HdfsFileReader::do_read_at_impl::hdfs_error");
            if (_err_msg.find("No such file or directory") != std::string::npos) {
                return Status::NotFound(_err_msg);
            }
            return Status::InternalError(
                    "Read hdfs file failed. (BE: {}) namenode:{}, path:{}, err: {}",
                    BackendOptions::get_localhost(), _fs_name, _path.string(), _err_msg);
        }
        if (loop_read == 0) {
            break;
        }
        has_read += loop_read;
    }
    *bytes_read = has_read;
    hdfs_bytes_read_total << *bytes_read;
    hdfs_bytes_per_read << *bytes_read;
    return Status::OK();
}

} // namespace doris::io
