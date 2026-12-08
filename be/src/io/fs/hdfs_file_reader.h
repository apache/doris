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

#include <stddef.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <string>

#include "common/status.h"
#include "io/fs/file_handle_cache.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_system.h"
#include "io/fs/hdfs.h"
#include "io/fs/hdfs_file_system.h"
#include "io/fs/path.h"
#include "util/slice.h"

namespace doris::io {
struct IOContext;

class HdfsFileReader final : public FileReader {
public:
    // Accepted path format:
    // - fs_name/path_to_file
    // - /path_to_file
    // TODO(plat1ko): Support related path for cloud mode
    static Result<FileReaderSPtr> create(Path path, const hdfsFS& fs, std::string fs_name,
                                         const FileReaderOptions& opts);

    // `accessor` holds a handle from `handle_cache`. After a failed read the reader takes a new
    // handle from the same cache, so the cache must outlive the reader.
    HdfsFileReader(Path path, std::string fs_name, FileHandleCache* handle_cache,
                   FileHandleCache::Accessor accessor, int64_t mtime = 0);

    ~HdfsFileReader() override;

    Status close() override;

    const Path& path() const override { return _path; }

    size_t size() const override { return _file_size; }

    bool closed() const override { return _closed.load(std::memory_order_acquire); }

    int64_t mtime() const override { return _mtime; }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const IOContext* io_ctx) override;

    Status do_read_at_impl(const HdfsFileHandle& handle, size_t offset, Slice result,
                           size_t* bytes_read, const IOContext* io_ctx);

private:
    // A handle shared by the reads that use it. Once marked broken, it is removed from the cache
    // and closed when the last of those reads ends, instead of going back to the cache.
    class SharedHandle {
    public:
        explicit SharedHandle(FileHandleCache::Accessor accessor)
                : _accessor(std::move(accessor)) {}
        ~SharedHandle();

        CachedHdfsFileHandle* get() { return _accessor.get(); }
        void mark_broken() { _broken = true; }

    private:
        FileHandleCache::Accessor _accessor;
        std::atomic<bool> _broken = false;
    };

    Status _get_handle(std::shared_ptr<SharedHandle>* handle);
    void _drop_failed_handle(const std::shared_ptr<SharedHandle>& handle);

    Path _path;
    std::string _fs_name;
    FileHandleCache* _handle_cache = nullptr;
    hdfsFS _fs = nullptr;
    int64_t _mtime;
    size_t _file_size = 0;
    std::mutex _handle_lock;
    // Null after a failed read until the next read takes a new handle.
    std::shared_ptr<SharedHandle> _handle;
    std::atomic<bool> _closed = false;
};
} // namespace doris::io
