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

#include "io/fs/file_writer.h"

#include "common/config.h"
#include "common/logging.h"
#include "io/cache/block_file_cache.h"
#include "io/cache/block_file_cache_factory.h"

namespace doris::io {

void FileWriter::init_cache_builder(const FileWriterOptions* opts, const Path& path) {
    if (!config::enable_file_cache || opts == nullptr) {
        return;
    }

    io::UInt128Wrapper path_hash =
            BlockFileCache::hash(BlockFileCache::doris_table_cache_file_name(path.native()));
    BlockFileCache* file_cache_ptr = FileCacheFactory::instance()->get_by_path(path_hash);

    bool has_enough_file_cache_space =
            opts->allow_adaptive_file_cache_write && config::enable_file_cache_adaptive_write &&
            (opts->approximate_bytes_to_write > 0) &&
            (file_cache_ptr->approximate_available_cache_size() > opts->approximate_bytes_to_write);

    VLOG_DEBUG << "path:" << path.filename().native()
               << ", write_file_cache:" << opts->write_file_cache
               << ", allow_adaptive_file_cache_write:" << opts->allow_adaptive_file_cache_write
               << ", has_enough_file_cache_space:" << has_enough_file_cache_space
               << ", approximate_bytes_to_write:" << opts->approximate_bytes_to_write
               << ", file_cache_available_size:"
               << file_cache_ptr->approximate_available_cache_size();
    if (opts->write_file_cache || has_enough_file_cache_space) {
        _cache_builder = std::make_unique<FileCacheAllocatorBuilder>(FileCacheAllocatorBuilder {
                opts ? opts->is_cold_data : false, opts ? opts->file_cache_expiration_time : 0,
                path_hash, file_cache_ptr});
    }
}

} // namespace doris::io
