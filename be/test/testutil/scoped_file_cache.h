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
#include <memory>
#include <utility>

#include "common/config.h"
#include "io/cache/block_file_cache.h"
#include "io/cache/block_file_cache_factory.h"
#include "io/cache/fs_file_cache_storage.h"
#include "runtime/exec_env.h"

namespace doris::test {

// Local-only engines can reach Rowset::clear_cache() without installing a cache factory.
class ScopedDisableFileCache {
public:
    ScopedDisableFileCache() : _old_enabled(std::exchange(config::enable_file_cache, false)) {}
    ~ScopedDisableFileCache() { config::enable_file_cache = _old_enabled; }

    ScopedDisableFileCache(const ScopedDisableFileCache&) = delete;
    ScopedDisableFileCache& operator=(const ScopedDisableFileCache&) = delete;

private:
    const bool _old_enabled;
};

// File readers are keyed by file hash and offset, even across different cache directories.
// Install a fresh factory and FD cache together so a test cannot reuse another test's readers.
class ScopedFileCache {
public:
    ScopedFileCache() {
        auto* env = ExecEnv::GetInstance();
        _old_factory = env->file_cache_factory();
        _old_fd_cache = std::move(env->_file_cache_open_fd_cache);
        env->set_file_cache_factory(_factory.get());
        env->set_file_cache_open_fd_cache(std::make_unique<io::FDCache>());
        config::enable_file_cache = true;
        // Disk cache shutdown joins TTL workers that sleep for a full interval.
        config::file_cache_background_ttl_gc_interval_ms = 2000;
        config::file_cache_background_ttl_info_update_interval_ms = 2000;
    }

    ~ScopedFileCache() {
        // Join the cache workers before replacing their FD cache.
        _factory.reset();
        auto* env = ExecEnv::GetInstance();
        env->set_file_cache_factory(_old_factory);
        env->set_file_cache_open_fd_cache(std::move(_old_fd_cache));
        config::file_cache_background_ttl_info_update_interval_ms = _old_ttl_update;
        config::file_cache_background_ttl_gc_interval_ms = _old_ttl_gc;
        config::enable_file_cache = _old_enabled;
    }

    io::FileCacheFactory& factory() { return *_factory; }

private:
    std::unique_ptr<io::FileCacheFactory> _factory = std::make_unique<io::FileCacheFactory>();
    io::FileCacheFactory* _old_factory;
    std::unique_ptr<io::FDCache> _old_fd_cache;
    const bool _old_enabled = config::enable_file_cache;
    const int64_t _old_ttl_update = config::file_cache_background_ttl_info_update_interval_ms;
    const int64_t _old_ttl_gc = config::file_cache_background_ttl_gc_interval_ms;
};

} // namespace doris::test
