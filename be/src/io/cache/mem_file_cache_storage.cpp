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

#include "io/cache/mem_file_cache_storage.h"

#include <butil/iobuf.h>

#include <filesystem>
#include <mutex>
#include <system_error>

#include "common/config.h"
#include "common/logging.h"
#include "exec/common/hex.h"
#include "io/cache/block_file_cache.h"
#include "io/cache/file_block.h"
#include "io/cache/file_cache_common.h"
#include "io/cache/file_cache_storage.h"
#include "io/cache/shard_mem_cache.h"
#include "runtime/exec_env.h"

namespace doris::io {

MemFileCacheStorage::~MemFileCacheStorage() = default;

Status MemFileCacheStorage::init(BlockFileCache* _mgr) {
    LOG_INFO("init in-memory file cache storage");
    _mgr->_async_open_state.store(BlockFileCache::AsyncOpenState::SUCCEEDED,
                                  std::memory_order_release); // no data to load for memory storage

    _shard_nums = config::file_cache_mem_storage_shard_num;
    if ((_shard_nums & (_shard_nums - 1)) != 0) {
        return Status::InternalError(
                "The shard number of memory storage should be power of 2, but currently is {}",
                _shard_nums);
    }
    _shard_mask = _shard_nums - 1;

    for (uint64_t i = 0; i < _shard_nums; i++) {
        _shard_cache_map.emplace_back(std::make_shared<ShardMemHashTable>());
    }

    return Status::OK();
}

Status MemFileCacheStorage::append(const FileCacheKey& key, const Slice& value) {
    uint64_t shard_num = get_shard_num(FileWriterMapKey {std::pair {key.hash, key.offset}});
    return _shard_cache_map[shard_num]->append(key, value);
}

Status MemFileCacheStorage::appendv(const FileCacheKey& key, const Slice* values,
                                    size_t value_cnt) {
    uint64_t shard_num = get_shard_num(FileWriterMapKey {std::pair {key.hash, key.offset}});
    return _shard_cache_map[shard_num]->appendv(key, values, value_cnt);
}

Status MemFileCacheStorage::append_iobuf(const FileCacheKey& key, const butil::IOBuf& value) {
    uint64_t shard_num = get_shard_num(FileWriterMapKey {std::pair {key.hash, key.offset}});
    return _shard_cache_map[shard_num]->append_iobuf(key, value);
}

Status MemFileCacheStorage::abort(const FileCacheKey& key) {
    (void)key;
    return Status::OK();
}

Status MemFileCacheStorage::finalize(const FileCacheKey& key, const size_t size) {
    // do nothing for in memory cache coz nothing to persist
    // download state in FileBlock::finalize will inform the readers when finish
    return Status::OK();
}

Status MemFileCacheStorage::read(const FileCacheKey& key, size_t value_offset, Slice buffer) {
    uint64_t shard_num = get_shard_num(FileWriterMapKey {std::pair {key.hash, key.offset}});
    return _shard_cache_map[shard_num]->read(key, value_offset, buffer);
}

Status MemFileCacheStorage::read_to_iobuf(const FileCacheKey& key, size_t value_offset,
                                          size_t bytes_req, butil::IOBuf* out, size_t* bytes_read) {
    uint64_t shard_num = get_shard_num(FileWriterMapKey {std::pair {key.hash, key.offset}});
    return _shard_cache_map[shard_num]->read_to_iobuf(key, value_offset, bytes_req, out,
                                                      bytes_read);
}

Status MemFileCacheStorage::remove(const FileCacheKey& key) {
    uint64_t shard_num = get_shard_num(FileWriterMapKey {std::pair {key.hash, key.offset}});
    return _shard_cache_map[shard_num]->remove(key);
}

Status MemFileCacheStorage::change_key_meta_type(const FileCacheKey& key, const FileCacheType type,
                                                 const size_t size) {
    // do nothing for in memory cache coz nothing to persist
    return Status::OK();
}

void MemFileCacheStorage::load_file_blocks_directly_unlocked(
        BlockFileCache* mgr, const UInt128Wrapper& hash, int64_t tablet_id,
        std::lock_guard<std::mutex>& cache_lock) {
    // load nothing for in memory cache coz nothing is persisted
}

Status MemFileCacheStorage::clear(std::string& msg) {
    for (auto& shard_cache : _shard_cache_map) {
        Status s = shard_cache->clear();
        if (!s) {
            return s;
        }
    }

    return Status::OK();
}

std::string MemFileCacheStorage::get_local_file(const FileCacheKey& key) {
    return "";
}

} // namespace doris::io
