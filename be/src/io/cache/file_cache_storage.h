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

#include <butil/iobuf.h>

#include <mutex>

#include "common/status.h"
#include "io/cache/file_cache_common.h"
#include "util/slice.h"

namespace butil {
class IOBuf;
}

namespace doris::io {

class BlockFileCache;

using FileWriterMapKey = std::pair<UInt128Wrapper, size_t>;

enum FileCacheStorageType { DISK = 0, MEMORY = 1 };

struct FileWriterMapKeyHash {
    std::size_t operator()(const FileWriterMapKey& w) const {
        char* v1 = (char*)&w.first.value_;
        char* v2 = (char*)&w.second;
        char buf[24];
        memcpy(buf, v1, 16);
        memcpy(buf + 16, v2, 8);
        std::string_view str(buf, 24);
        return std::hash<std::string_view> {}(str);
    }
};

struct MemBlock {
    std::shared_ptr<char[]> addr;
    butil::IOBuf payload;
    size_t size {0};
    bool use_iobuf {false};
};

// The interface is for organizing datas in disk
class FileCacheStorage {
public:
    FileCacheStorage() = default;
    virtual ~FileCacheStorage() = default;
    // init the manager, read the blocks meta into memory
    virtual Status init(BlockFileCache* _mgr) = 0;
    // append datas into block
    virtual Status append(const FileCacheKey& key, const Slice& value) = 0;
    virtual Status appendv(const FileCacheKey& key, const Slice* values, size_t value_cnt) = 0;
    virtual Status append_iobuf(const FileCacheKey& key, const butil::IOBuf& value) = 0;
    // finalize the block
    virtual Status finalize(const FileCacheKey& key, const size_t size) = 0;
    // read the block
    virtual Status read(const FileCacheKey& key, size_t value_offset, Slice result) = 0;
    // Best-effort read without waiting for disk data. False may leave partial bytes.
    // Set all_paths_missing only when every possible local filename is known to be missing.
    virtual bool try_read_cached(const FileCacheKey& key, size_t value_offset, Slice result,
                                 bool& all_paths_missing) {
        all_paths_missing = false;
        return false;
    }
    // read the block and append bytes into iobuf
    virtual Status read_to_iobuf(const FileCacheKey& key, size_t value_offset, size_t bytes_req,
                                 butil::IOBuf* out, size_t* bytes_read) = 0;
    // remove the block
    virtual Status remove(const FileCacheKey& key) = 0;
    // change the block meta
    virtual Status change_key_meta_type(const FileCacheKey& key, const FileCacheType type,
                                        const size_t size) = 0;
    // Restore a file while lazy loading, with its hash absent from the cache.
    virtual void load_file_blocks_directly_unlocked(BlockFileCache* mgr, const UInt128Wrapper& hash,
                                                    int64_t tablet_id,
                                                    std::lock_guard<std::mutex>& cache_lock) {}
    // force clear all current data in the cache
    virtual Status clear(std::string& msg) = 0;
    virtual FileCacheStorageType get_type() = 0;
    // get local cached file
    virtual std::string get_local_file(const FileCacheKey& key) = 0;
    virtual Status get_file_cache_infos(std::vector<FileCacheInfo>& infos,
                                        std::lock_guard<std::mutex>& cache_lock) const {
        return Status::OK();
    };
};

} // namespace doris::io
