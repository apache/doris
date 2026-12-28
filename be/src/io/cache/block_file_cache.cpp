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
// This file is copied from
// https://github.com/ClickHouse/ClickHouse/blob/master/src/Interpreters/Cache/FileCache.cpp
// and modified by Doris

#include "io/cache/block_file_cache.h"

#include <gen_cpp/file_cache.pb.h>

#include <cstdio>
#include <exception>
#include <fstream>
#include <iterator>
#include <unordered_set>

#include "common/status.h"
#include "cpp/sync_point.h"
#include "runtime/exec_env.h"

#if defined(__APPLE__)
#include <sys/mount.h>
#else
#include <sys/statfs.h>
#endif

#include <chrono> // IWYU pragma: keep
#include <mutex>
#include <ranges>

#include "common/cast_set.h"
#include "common/check.h"
#include "common/config.h"
#include "common/logging.h"
#include "core/uint128.h"
#include "exec/common/sip_hash.h"
#include "io/cache/async_cache_write_manager.h"
#include "io/cache/file_block.h"
#include "io/cache/file_cache_common.h"
#include "io/cache/file_cache_disk_usage.h"
#include "io/cache/file_cache_io_adaptor.h"
#include "io/cache/fs_file_cache_storage.h"
#include "io/cache/inflight_write_buffer_index.h"
#include "io/cache/mem_file_cache_storage.h"
#include "io/cache/remote_scan_cache_write_limiter.h"
#include "runtime/runtime_profile.h"
#include "util/concurrency_stats.h"
#include "util/defer_op.h"
#include "util/mem_info.h"
#include "util/stack_util.h"
#include "util/stopwatch.hpp"
#include "util/thread.h"
#include "util/time.h"
namespace doris::io {

namespace {

constexpr size_t kTtlRelocateBatchBlocks = 256;
constexpr std::chrono::seconds kQueueSweepInterval {1};
constexpr int64_t kQueueSweepBackstopIntervalS = 24 * 60 * 60;

constexpr std::array<FileCacheType, 4> LRU_LOG_REPLAY_TYPES = {
        FileCacheType::TTL, FileCacheType::INDEX, FileCacheType::NORMAL, FileCacheType::DISPOSABLE};

} // namespace

// Insert a block pointer into one shard while swallowing allocation failures.
bool NeedUpdateLRUBlocks::insert(FileBlockSPtr block, size_t max_queue_size) {
    if (!block || max_queue_size == 0) {
        return false;
    }
    bool reserved = false;
    try {
        auto* raw_ptr = block.get();
        auto idx = shard_index(raw_ptr);
        auto& shard = _shards[idx];
        std::lock_guard lock(shard.mutex);
        if (shard.entries.contains(raw_ptr)) {
            return false;
        }
        size_t cur_size = _size.load(std::memory_order_relaxed);
        while (cur_size < max_queue_size) {
            if (_size.compare_exchange_weak(cur_size, cur_size + 1, std::memory_order_relaxed)) {
                reserved = true;
                break;
            }
        }
        if (!reserved) {
            return false;
        }
        auto [_, inserted] = shard.entries.emplace(raw_ptr, std::move(block));
        DORIS_CHECK(inserted);
        return true;
    } catch (const std::exception& e) {
        if (reserved) {
            decrease_size(1);
        }
        LOG(WARNING) << "Failed to enqueue block for LRU update: " << e.what();
    } catch (...) {
        if (reserved) {
            decrease_size(1);
        }
        LOG(WARNING) << "Failed to enqueue block for LRU update: unknown error";
    }
    return false;
}

// Drain up to `limit` unique blocks to the caller, keeping the structure consistent on failures.
size_t NeedUpdateLRUBlocks::drain(size_t limit, std::vector<FileBlockSPtr>* output) {
    if (limit == 0 || output == nullptr) {
        return 0;
    }
    size_t drained = 0;
    try {
        output->reserve(output->size() + std::min(limit, size()));
        for (auto& shard : _shards) {
            if (drained >= limit) {
                break;
            }
            std::lock_guard lock(shard.mutex);
            auto it = shard.entries.begin();
            size_t shard_drained = 0;
            while (it != shard.entries.end() && drained + shard_drained < limit) {
                output->emplace_back(std::move(it->second));
                it = shard.entries.erase(it);
                ++shard_drained;
            }
            if (shard_drained > 0) {
                decrease_size(shard_drained);
                drained += shard_drained;
            }
        }
    } catch (const std::exception& e) {
        LOG(WARNING) << "Failed to drain LRU update blocks: " << e.what();
    } catch (...) {
        LOG(WARNING) << "Failed to drain LRU update blocks: unknown error";
    }
    return drained;
}

// Remove every pending block, guarding against unexpected exceptions.
void NeedUpdateLRUBlocks::clear() {
    try {
        for (auto& shard : _shards) {
            std::lock_guard lock(shard.mutex);
            if (!shard.entries.empty()) {
                auto removed = shard.entries.size();
                shard.entries.clear();
                decrease_size(removed);
            }
        }
    } catch (const std::exception& e) {
        LOG(WARNING) << "Failed to clear LRU update blocks: " << e.what();
    } catch (...) {
        LOG(WARNING) << "Failed to clear LRU update blocks: unknown error";
    }
}

void NeedUpdateLRUBlocks::decrease_size(size_t delta) {
    size_t cur_size = _size.load(std::memory_order_relaxed);
    while (true) {
        DORIS_CHECK_GE(cur_size, delta);
        if (_size.compare_exchange_weak(cur_size, cur_size - delta, std::memory_order_relaxed)) {
            return;
        }
    }
}

size_t NeedUpdateLRUBlocks::shard_index(FileBlock* ptr) const {
    DCHECK(ptr != nullptr);
    return std::hash<FileBlock*> {}(ptr)&kShardMask;
}

namespace {

int64_t steady_clock_seconds() {
    return std::chrono::duration_cast<std::chrono::seconds>(
                   std::chrono::steady_clock::now().time_since_epoch())
            .count();
}

} // namespace

BlockFileCache::BlockFileCache(const std::string& cache_base_path,
                               const FileCacheSettings& cache_settings)
        : _io_adaptor(std::make_unique<FileCacheIOAdaptor>()),
          _cache_base_path(cache_base_path),
          _capacity(cache_settings.capacity),
          _max_file_block_size(cache_settings.max_file_block_size) {
    _cur_cache_size_metrics = std::make_shared<bvar::Status<size_t>>(_cache_base_path.c_str(),
                                                                     "file_cache_cache_size", 0);
    _cache_capacity_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_capacity", _capacity);
    _cur_ttl_cache_size_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_ttl_cache_size", 0);
    _cur_normal_queue_element_count_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_normal_queue_element_count", 0);
    _cur_ttl_cache_lru_queue_cache_size_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_ttl_cache_lru_queue_size", 0);
    _cur_ttl_cache_lru_queue_element_count_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_ttl_cache_lru_queue_element_count", 0);
    _cur_normal_queue_cache_size_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_normal_queue_cache_size", 0);
    _cur_index_queue_element_count_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_index_queue_element_count", 0);
    _cur_index_queue_cache_size_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_index_queue_cache_size", 0);
    _cur_disposable_queue_element_count_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_disposable_queue_element_count", 0);
    _cur_disposable_queue_cache_size_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_disposable_queue_cache_size", 0);

    _queue_evict_size_metrics[FileCacheType::DISPOSABLE] = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_disposable_queue_evict_size");
    _queue_evict_size_metrics[FileCacheType::NORMAL] = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_normal_queue_evict_size");
    _queue_evict_size_metrics[FileCacheType::INDEX] = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_index_queue_evict_size");
    _queue_evict_size_metrics[FileCacheType::TTL] = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_ttl_cache_evict_size");
    _total_evict_size_metrics = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_total_evict_size");
    _evict_not_downloaded_size_metrics = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_evict_not_downloaded_size");
    _evict_not_downloaded_num_metrics = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_evict_not_downloaded_num");
    _total_read_size_metrics = std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                                     "file_cache_total_read_size");
    _total_hit_size_metrics = std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                                    "file_cache_total_hit_size");
    _gc_evict_bytes_metrics = std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                                    "file_cache_gc_evict_bytes");
    _gc_evict_count_metrics = std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                                    "file_cache_gc_evict_count");
    _evict_scanned_entries_metrics = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_evict_scanned_entries");
    _evict_rotated_in_use_metrics = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_evict_rotated_in_use");
    _evict_scan_truncated_metrics = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_evict_scan_truncated");

    _evict_by_time_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::NORMAL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_disposable_to_normal");
    _evict_by_time_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::INDEX] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_disposable_to_index");
    _evict_by_time_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::TTL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_disposable_to_ttl");
    _evict_by_time_metrics_matrix[FileCacheType::NORMAL][FileCacheType::DISPOSABLE] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_normal_to_disposable");
    _evict_by_time_metrics_matrix[FileCacheType::NORMAL][FileCacheType::INDEX] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_normal_to_index");
    _evict_by_time_metrics_matrix[FileCacheType::NORMAL][FileCacheType::TTL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_normal_to_ttl");
    _evict_by_time_metrics_matrix[FileCacheType::INDEX][FileCacheType::DISPOSABLE] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_index_to_disposable");
    _evict_by_time_metrics_matrix[FileCacheType::INDEX][FileCacheType::NORMAL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_index_to_normal");
    _evict_by_time_metrics_matrix[FileCacheType::INDEX][FileCacheType::TTL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_index_to_ttl");
    _evict_by_time_metrics_matrix[FileCacheType::TTL][FileCacheType::DISPOSABLE] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_ttl_to_disposable");
    _evict_by_time_metrics_matrix[FileCacheType::TTL][FileCacheType::NORMAL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_ttl_to_normal");
    _evict_by_time_metrics_matrix[FileCacheType::TTL][FileCacheType::INDEX] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_time_ttl_to_index");

    _evict_by_self_lru_metrics_matrix[FileCacheType::DISPOSABLE] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_self_lru_disposable");
    _evict_by_self_lru_metrics_matrix[FileCacheType::NORMAL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_self_lru_normal");
    _evict_by_self_lru_metrics_matrix[FileCacheType::INDEX] = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_evict_by_self_lru_index");
    _evict_by_self_lru_metrics_matrix[FileCacheType::TTL] = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_evict_by_self_lru_ttl");

    _evict_by_size_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::NORMAL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_disposable_to_normal");
    _evict_by_size_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::INDEX] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_disposable_to_index");
    _evict_by_size_metrics_matrix[FileCacheType::DISPOSABLE][FileCacheType::TTL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_disposable_to_ttl");
    _evict_by_size_metrics_matrix[FileCacheType::NORMAL][FileCacheType::DISPOSABLE] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_normal_to_disposable");
    _evict_by_size_metrics_matrix[FileCacheType::NORMAL][FileCacheType::INDEX] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_normal_to_index");
    _evict_by_size_metrics_matrix[FileCacheType::NORMAL][FileCacheType::TTL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_normal_to_ttl");
    _evict_by_size_metrics_matrix[FileCacheType::INDEX][FileCacheType::DISPOSABLE] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_index_to_disposable");
    _evict_by_size_metrics_matrix[FileCacheType::INDEX][FileCacheType::NORMAL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_index_to_normal");
    _evict_by_size_metrics_matrix[FileCacheType::INDEX][FileCacheType::TTL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_index_to_ttl");
    _evict_by_size_metrics_matrix[FileCacheType::TTL][FileCacheType::DISPOSABLE] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_ttl_to_disposable");
    _evict_by_size_metrics_matrix[FileCacheType::TTL][FileCacheType::NORMAL] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_ttl_to_normal");
    _evict_by_size_metrics_matrix[FileCacheType::TTL][FileCacheType::INDEX] =
            std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                  "file_cache_evict_by_size_ttl_to_index");

    _evict_by_try_release = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_evict_by_try_release");
    _evict_skipped_blocks = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_evict_skipped_blocks");
    _evict_skip_limit_hits = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_evict_skip_limit_hits");
    _ttl_protected_evicted_bytes = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_ttl_protected_evicted_bytes");
    _ttl_relocated_blocks = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_ttl_relocated_blocks");
    _ttl_legacy_v2_protected_bytes = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_ttl_legacy_v2_protected_bytes", 0);
    _policy_registry = TabletCachePolicyRegistry::instance();

    _num_read_blocks = std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                             "file_cache_num_read_blocks");
    _num_hit_blocks = std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                            "file_cache_num_hit_blocks");
    _num_removed_blocks = std::make_shared<bvar::Adder<size_t>>(_cache_base_path.c_str(),
                                                                "file_cache_num_removed_blocks");

    _no_warmup_num_read_blocks = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_no_warmup_num_read_blocks");
    _no_warmup_num_hit_blocks = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_no_warmup_num_hit_blocks");

#ifndef BE_TEST
    _num_hit_blocks_5m = std::make_shared<bvar::Window<bvar::Adder<size_t>>>(
            _cache_base_path.c_str(), "file_cache_num_hit_blocks_5m", _num_hit_blocks.get(), 300);
    _num_read_blocks_5m = std::make_shared<bvar::Window<bvar::Adder<size_t>>>(
            _cache_base_path.c_str(), "file_cache_num_read_blocks_5m", _num_read_blocks.get(), 300);
    _num_hit_blocks_1h = std::make_shared<bvar::Window<bvar::Adder<size_t>>>(
            _cache_base_path.c_str(), "file_cache_num_hit_blocks_1h", _num_hit_blocks.get(), 3600);
    _num_read_blocks_1h = std::make_shared<bvar::Window<bvar::Adder<size_t>>>(
            _cache_base_path.c_str(), "file_cache_num_read_blocks_1h", _num_read_blocks.get(),
            3600);
    _no_warmup_num_hit_blocks_5m = std::make_shared<bvar::Window<bvar::Adder<size_t>>>(
            _cache_base_path.c_str(), "file_cache_no_warmup_num_hit_blocks_5m",
            _no_warmup_num_hit_blocks.get(), 300);
    _no_warmup_num_read_blocks_5m = std::make_shared<bvar::Window<bvar::Adder<size_t>>>(
            _cache_base_path.c_str(), "file_cache_no_warmup_num_read_blocks_5m",
            _no_warmup_num_read_blocks.get(), 300);
    _no_warmup_num_hit_blocks_1h = std::make_shared<bvar::Window<bvar::Adder<size_t>>>(
            _cache_base_path.c_str(), "file_cache_no_warmup_num_hit_blocks_1h",
            _no_warmup_num_hit_blocks.get(), 3600);
    _no_warmup_num_read_blocks_1h = std::make_shared<bvar::Window<bvar::Adder<size_t>>>(
            _cache_base_path.c_str(), "file_cache_no_warmup_num_read_blocks_1h",
            _no_warmup_num_read_blocks.get(), 3600);
#endif

    _hit_ratio = std::make_shared<bvar::Status<double>>(_cache_base_path.c_str(),
                                                        "file_cache_hit_ratio", 0.0);
    _hit_ratio_5m = std::make_shared<bvar::Status<double>>(_cache_base_path.c_str(),
                                                           "file_cache_hit_ratio_5m", 0.0);
    _hit_ratio_1h = std::make_shared<bvar::Status<double>>(_cache_base_path.c_str(),
                                                           "file_cache_hit_ratio_1h", 0.0);

    _no_warmup_hit_ratio = std::make_shared<bvar::Status<double>>(
            _cache_base_path.c_str(), "file_cache_no_warmup_hit_ratio", 0.0);
    _no_warmup_hit_ratio_5m = std::make_shared<bvar::Status<double>>(
            _cache_base_path.c_str(), "file_cache_no_warmup_hit_ratio_5m", 0.0);
    _no_warmup_hit_ratio_1h = std::make_shared<bvar::Status<double>>(
            _cache_base_path.c_str(), "file_cache_no_warmup_hit_ratio_1h", 0.0);

    _disk_limit_mode_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_disk_limit_mode", 0);
    _need_evict_cache_in_advance_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_need_evict_cache_in_advance", 0);
    _meta_store_write_queue_size_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_meta_store_write_queue_size", 0);

    _cache_lock_wait_time_us = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_cache_lock_wait_time_us");
    _get_or_set_latency_us = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_get_or_set_latency_us");
    // Probe timing remains available to focused tests without adding another per-disk latency
    // family to the Prometheus scrape surface.
    _probe_latency_us = std::make_shared<bvar::LatencyRecorder>();
    _storage_sync_remove_latency_us = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_storage_sync_remove_latency_us");
    _evict_scan_entries_per_reserve = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_evict_scan_entries_per_reserve");
    _storage_retry_sync_remove_latency_us = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_storage_retry_sync_remove_latency_us");
    _storage_async_remove_latency_us = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_storage_async_remove_latency_us");
    _evict_in_advance_latency_us = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_evict_in_advance_latency_us");
    _lru_dump_latency_us = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_lru_dump_latency_us");
    _recycle_keys_length_recorder = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_recycle_keys_length");
    _deleting_block_count_metrics = std::make_shared<bvar::Status<size_t>>(
            _cache_base_path.c_str(), "file_cache_deleting_block_count", 0);
    _recycle_deleting_blocks_metrics = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_recycle_deleting_blocks");
    _need_update_lru_blocks_length_recorder = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_need_update_lru_blocks_length");
    _need_update_lru_blocks_produce_metrics = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_need_update_lru_blocks_produce");
    _need_update_lru_blocks_consume_metrics = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_need_update_lru_blocks_consume");
    _update_lru_blocks_latency_us = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_update_lru_blocks_latency_us");
    _shadow_queue_levenshtein_distance = std::make_shared<bvar::LatencyRecorder>(
            _cache_base_path.c_str(), "file_cache_shadow_queue_levenshtein_distance");
    for (FileCacheType type : {FileCacheType::DISPOSABLE, FileCacheType::NORMAL,
                               FileCacheType::INDEX, FileCacheType::TTL}) {
        size_t idx = file_cache_type_index(type);
        std::string metric_prefix =
                "file_cache_lru_recorder_" + cache_type_to_string(type) + "_record_queue";
        _lru_recorder_queue_length_recorder[idx] = std::make_shared<bvar::LatencyRecorder>(
                _cache_base_path.c_str(), metric_prefix + "_length");
        _lru_recorder_queue_produce_metrics[idx] = std::make_shared<bvar::Adder<size_t>>(
                _cache_base_path.c_str(), metric_prefix + "_produce");
        _lru_recorder_queue_consume_metrics[idx] = std::make_shared<bvar::Adder<size_t>>(
                _cache_base_path.c_str(), metric_prefix + "_consume");
        _lru_recorder_shadow_queue_element_count_metrics[idx] =
                std::make_shared<bvar::Status<size_t>>(_cache_base_path.c_str(),
                                                       "file_cache_lru_recorder_" +
                                                               cache_type_to_string(type) +
                                                               "_shadow_queue_element_count",
                                                       0);
    }
    _lru_recorder_log_replay_idle_metrics = std::make_shared<bvar::Adder<size_t>>(
            _cache_base_path.c_str(), "file_cache_lru_recorder_log_replay_idle");

    _disposable_queue = LRUQueue(cache_settings.disposable_queue_size,
                                 cache_settings.disposable_queue_elements, 60 * 60);
    _index_queue = LRUQueue(cache_settings.index_queue_size, cache_settings.index_queue_elements,
                            7 * 24 * 60 * 60);
    _normal_queue = LRUQueue(cache_settings.query_queue_size, cache_settings.query_queue_elements,
                             24 * 60 * 60);
    _ttl_queue = LRUQueue(cache_settings.ttl_queue_size, cache_settings.ttl_queue_elements,
                          std::numeric_limits<int>::max());

    _lru_recorder = std::make_unique<LRUQueueRecorder>(this);
    _lru_dumper = std::make_unique<CacheLRUDumper>(this, _lru_recorder.get());
    if (cache_settings.storage == "memory") {
        _storage = std::make_unique<MemFileCacheStorage>();
        _cache_base_path = "memory";
    } else {
        _storage = std::make_unique<FSFileCacheStorage>();
    }

    LOG(INFO) << "file cache path= " << _cache_base_path << " " << cache_settings.to_string();
}

BlockFileCache::~BlockFileCache() {
    if (_async_write_manager) {
        _async_write_manager->shutdown();
    }
    {
        std::lock_guard lock(_close_mtx);
        _close = true;
    }
    _close_cv.notify_all();
    TEST_SYNC_POINT_CALLBACK("BlockFileCache::~BlockFileCache:shutdown_notified", this);
    if (_cache_background_monitor_thread.joinable()) {
        _cache_background_monitor_thread.join();
    }
    if (_cache_background_gc_thread.joinable()) {
        _cache_background_gc_thread.join();
    }
    if (_cache_background_evict_in_advance_thread.joinable()) {
        _cache_background_evict_in_advance_thread.join();
    }
    if (_cache_background_lru_dump_thread.joinable()) {
        _cache_background_lru_dump_thread.join();
    }
    if (_cache_background_lru_log_replay_thread.joinable()) {
        _cache_background_lru_log_replay_thread.join();
    }
    if (_cache_background_block_lru_update_thread.joinable()) {
        _cache_background_block_lru_update_thread.join();
    }
    if (_cache_background_queue_sweep_thread.joinable()) {
        _cache_background_queue_sweep_thread.join();
    }
}

UInt128Wrapper BlockFileCache::hash(const std::string& path) {
    uint128_t value;
    sip_hash128(path.data(), path.size(), reinterpret_cast<char*>(&value));
    return UInt128Wrapper(value);
}

BlockFileCache::QueryFileCacheContextHolderPtr BlockFileCache::get_query_context_holder(
        const TUniqueId& query_id, int file_cache_query_limit_percent) {
    SCOPED_CACHE_LOCK(_mutex, this);
    if (!config::enable_file_cache_query_limit) {
        return {};
    }

    auto holder = std::make_unique<QueryFileCacheContextHolder>(query_id, this, nullptr);
    if (query_id.lo == 0 && query_id.hi == 0) {
        return holder;
    }

    auto iter = _query_map.find(query_id);
    if (iter == _query_map.end()) {
        const size_t file_cache_query_limit_size = _capacity * file_cache_query_limit_percent / 100;
        if (file_cache_query_limit_size < 268435456) {
            LOG(WARNING)
                    << "The user-set file cache query limit (" << file_cache_query_limit_size
                    << " bytes) is less than the 256MB recommended minimum. "
                    << "Consider increasing the session variable 'file_cache_query_limit_percent'"
                    << " from its current value " << file_cache_query_limit_percent << "%.";
        }
        iter = _query_map
                       .emplace(query_id,
                                QueryContextRegistration {
                                        .context = std::make_shared<QueryFileCacheContext>(
                                                file_cache_query_limit_size)})
                       .first;
    }
    ++iter->second.holders;
    holder->context = iter->second.context;
    return holder;
}

BlockFileCache::QueryFileCacheContextPtr BlockFileCache::capture_query_context(
        const TUniqueId& query_id) {
    if (!config::enable_file_cache_query_limit || (query_id.lo == 0 && query_id.hi == 0)) {
        return nullptr;
    }
    SCOPED_CACHE_LOCK(_mutex, this);
    return get_query_context(query_id, cache_lock);
}

BlockFileCache::QueryFileCacheContextPtr BlockFileCache::get_query_context(
        const TUniqueId& query_id, std::lock_guard<std::mutex>& cache_lock) {
    auto iter = _query_map.find(query_id);
    return iter == _query_map.end() ? nullptr : iter->second.context;
}

void BlockFileCache::remove_query_context(const TUniqueId& query_id) {
    SCOPED_CACHE_LOCK(_mutex, this);
    auto iter = _query_map.find(query_id);
    DORIS_CHECK(iter != _query_map.end());
    DORIS_CHECK(iter->second.holders > 0);
    if (--iter->second.holders == 0) {
        _query_map.erase(iter);
    }
}

void QueryFileCacheContext::remove(const UInt128Wrapper& hash, size_t offset,
                                   std::lock_guard<std::mutex>& cache_lock) {
    auto pair = std::make_pair(hash, offset);
    auto record = records.find(pair);
    DCHECK(record != records.end());
    auto iter = record->second;
    records.erase(pair);
    lru_queue.remove(iter, cache_lock);
}

void QueryFileCacheContext::reserve(const UInt128Wrapper& hash, size_t offset, size_t size,
                                    std::lock_guard<std::mutex>& cache_lock) {
    auto pair = std::make_pair(hash, offset);
    if (records.find(pair) == records.end()) {
        auto queue_iter = lru_queue.add(hash, offset, size, cache_lock);
        records.insert({pair, queue_iter});
    }
}

Status BlockFileCache::initialize() {
    SCOPED_CACHE_LOCK(_mutex, this);
    return initialize_unlocked(cache_lock);
}

Status BlockFileCache::initialize_unlocked(std::lock_guard<std::mutex>& cache_lock) {
    DCHECK(!_is_initialized);
    _is_initialized = true;
    if (config::file_cache_background_lru_dump_tail_record_num > 0) {
        // requirements:
        // 1. restored data should not overwrite the last dump
        // 2. restore should happen before load and async load
        // 3. all queues should be restored sequencially to avoid conflict
        // TODO(zhengyu): we can parralize them but will increase complexity, so lets check the time cost
        // to see if any improvement is a necessary
        restore_lru_queues_from_disk(cache_lock);
    }
    RETURN_IF_ERROR(_storage->init(this));

    _inflight_write_buffer_index = std::make_unique<InflightWriteBufferIndex>(
            static_cast<size_t>(
                    config::async_file_cache_write_inflight_write_buffer_index_shard_count),
            _cache_base_path);
    // BlockFileCache is the configuration boundary for a newly created per-disk manager. Pass a
    // value snapshot so AsyncCacheWriteManager does not need to know where its settings came from.
    AsyncCacheWriteManagerOptions async_write_options;
    async_write_options.worker_count =
            static_cast<size_t>(config::async_file_cache_write_workers_per_disk);
    // A standalone cache uses the complete BE-wide value. FileCacheFactory replaces this with an
    // equal per-instance share after it knows how many cache paths initialized successfully.
    RETURN_IF_ERROR(resolve_async_file_cache_write_max_pending_bytes(
            config::async_file_cache_write_max_pending_bytes, MemInfo::mem_limit(),
            &async_write_options.max_pending_bytes));
    _async_write_manager =
            std::make_unique<AsyncCacheWriteManager>(this, std::move(async_write_options));
    // Do not create persistent per-disk workers while async writeback is disabled. The config
    // update adapter starts existing managers explicitly when the switch is enabled online.
    if (config::enable_async_file_cache_write) {
        RETURN_IF_ERROR(_async_write_manager->start());
    }

    _cache_background_monitor_thread = std::thread(&BlockFileCache::run_background_monitor, this);
    _cache_background_queue_sweep_thread =
            std::thread(&BlockFileCache::run_background_queue_sweep, this);
    _cache_background_gc_thread = std::thread(&BlockFileCache::run_background_gc, this);
    _cache_background_evict_in_advance_thread =
            std::thread(&BlockFileCache::run_background_evict_in_advance, this);
    _cache_background_block_lru_update_thread =
            std::thread(&BlockFileCache::run_background_block_lru_update, this);

    // Initialize LRU dump thread and restore queues
    _cache_background_lru_dump_thread = std::thread(&BlockFileCache::run_background_lru_dump, this);
    _cache_background_lru_log_replay_thread =
            std::thread(&BlockFileCache::run_background_lru_log_replay, this);

    return Status::OK();
}

void BlockFileCache::update_block_lru(FileBlockSPtr block,
                                      std::lock_guard<std::mutex>& cache_lock) {
    if (!block) {
        return;
    }

    FileBlockCell* cell = get_cell(block->get_hash_value(), block->offset(), cache_lock);
    if (!cell || cell->file_block.get() != block.get()) {
        return;
    }

    if (cell->queue_iterator) {
        auto& queue = get_queue(block->lru_queue_type());
        queue.move_to_end(*cell->queue_iterator, cache_lock);
        _lru_recorder->record_queue_event(block->lru_queue_type(), CacheLRULogType::MOVETOBACK,
                                          block->_key.hash, block->_key.offset,
                                          block->_block_range.size());
    }
    cell->update_atime();
}

void BlockFileCache::use_cell(const FileBlockCell& cell, FileBlocks* result, bool move_iter_flag,
                              std::lock_guard<std::mutex>& cache_lock) {
    if (result) {
        result->push_back(cell.file_block);
    }

    auto& queue = get_queue(cell.file_block->lru_queue_type());
    /// Move to the end of the queue. The iterator remains valid.
    if (!config::enable_file_cache_async_touch_on_get_or_set && cell.queue_iterator &&
        move_iter_flag) {
        queue.move_to_end(*cell.queue_iterator, cache_lock);
        _lru_recorder->record_queue_event(cell.file_block->lru_queue_type(),
                                          CacheLRULogType::MOVETOBACK, cell.file_block->_key.hash,
                                          cell.file_block->_key.offset, cell.size());
    }

    cell.update_atime();
}

template <class T>
    requires IsXLock<T>
FileBlockCell* BlockFileCache::get_cell(const UInt128Wrapper& hash, size_t offset,
                                        T& /* cache_lock */) {
    auto it = _files.find(hash);
    if (it == _files.end()) {
        return nullptr;
    }

    auto& offsets = it->second;
    auto cell_it = offsets.find(offset);
    if (cell_it == offsets.end()) {
        return nullptr;
    }

    return &cell_it->second;
}

bool BlockFileCache::need_to_move(FileCacheType cell_type, FileCacheType query_type) const {
    return query_type != FileCacheType::DISPOSABLE && cell_type != FileCacheType::DISPOSABLE;
}

FileBlocks BlockFileCache::get_impl(const UInt128Wrapper& hash, const CacheContext& context,
                                    const FileBlock::Range& range,
                                    std::lock_guard<std::mutex>& cache_lock) {
    /// Given range = [left, right] and non-overlapping ordered set of file blocks,
    /// find list [block1, ..., blockN] of blocks which intersect with given range.
    auto it = _files.find(hash);
    if (it == _files.end()) {
        if (_async_open_done) {
            return {};
        }
        _storage->load_file_blocks_directly_unlocked(this, hash, context.tablet_id, cache_lock);

        it = _files.find(hash);
        if (it == _files.end()) [[unlikely]] {
            return {};
        }
    }

    auto& file_blocks = it->second;
    if (file_blocks.empty()) {
        LOG(WARNING) << "file_blocks is empty for hash=" << hash.to_string()
                     << " cache type=" << context.cache_type
                     << " cache expiration time=" << context.expiration_time
                     << " cache range=" << range.left << " " << range.right
                     << " query id=" << context.query_id;
        DCHECK(false);
        _files.erase(hash);
        return {};
    }

    FileBlocks result;
    auto block_it = file_blocks.lower_bound(range.left);
    if (block_it == file_blocks.end()) {
        /// N - last cached block for given file hash, block{N}.offset < range.left:
        ///   block{N}                       block{N}
        /// [________                         [_______]
        ///     [__________]         OR                  [________]
        ///     ^                                        ^
        ///     range.left                               range.left

        const auto& cell = file_blocks.rbegin()->second;
        if (cell.file_block->range().right < range.left) {
            return {};
        }

        use_cell(cell, &result, need_to_move(cell.file_block->lru_queue_type(), context.cache_type),
                 cache_lock);
    } else { /// block_it <-- segmment{k}
        if (block_it != file_blocks.begin()) {
            const auto& prev_cell = std::prev(block_it)->second;
            const auto& prev_cell_range = prev_cell.file_block->range();

            if (range.left <= prev_cell_range.right) {
                ///   block{k-1}  block{k}
                ///   [________]   [_____
                ///       [___________
                ///       ^
                ///       range.left

                use_cell(prev_cell, &result,
                         need_to_move(prev_cell.file_block->lru_queue_type(), context.cache_type),
                         cache_lock);
            }
        }

        ///  block{k} ...       block{k-1}  block{k}                      block{k}
        ///  [______              [______]     [____                        [________
        ///  [_________     OR              [________      OR    [______]   ^
        ///  ^                              ^                           ^   block{k}.offset
        ///  range.left                     range.left                  range.right

        while (block_it != file_blocks.end()) {
            const auto& cell = block_it->second;
            if (range.right < cell.file_block->range().left) {
                break;
            }

            use_cell(cell, &result,
                     need_to_move(cell.file_block->lru_queue_type(), context.cache_type),
                     cache_lock);
            ++block_it;
        }
    }

    return result;
}

void BlockFileCache::add_need_update_lru_block(FileBlockSPtr block) {
    int64_t queue_limit = config::file_cache_background_block_lru_update_queue_max_size;
    size_t max_queue_size = queue_limit <= 0 ? 0 : static_cast<size_t>(queue_limit);
    if (_need_update_lru_blocks.insert(std::move(block), max_queue_size)) {
        *_need_update_lru_blocks_produce_metrics << 1;
        *_need_update_lru_blocks_length_recorder << _need_update_lru_blocks.size();
    }
}

void BlockFileCache::record_query_cache_hit(const FileBlocks& blocks) {
    // Adaptor hits skip get_or_set. Count only completed disk reads so remote bypasses and
    // failed copies retried by the planner cannot inflate disk-cache hit ratios.
    const size_t count = blocks.size();
    size_t bytes = 0;
    for (const auto& block : blocks) {
        bytes += block->range().size();
    }
    *_num_read_blocks << count;
    *_num_hit_blocks << count;
    *_no_warmup_num_read_blocks << count;
    *_no_warmup_num_hit_blocks << count;
    *_total_read_size_metrics << bytes;
    *_total_hit_size_metrics << bytes;
}

Status BlockFileCache::get_downloaded_blocks_if_fully_covered(const UInt128Wrapper& hash,
                                                              size_t offset, size_t size,
                                                              const CacheContext& context,
                                                              FileBlocks* blocks,
                                                              bool* fully_covered) {
    DCHECK(blocks != nullptr);
    DCHECK(fully_covered != nullptr);
    blocks->clear();
    *fully_covered = false;
    if (size == 0) {
        *fully_covered = true;
        return Status::OK();
    }

    // Async touch defers LRU moves; queue them after the cache lock is released, as get_or_set()
    // does. Declared before the lock so it runs after the lock guard is destroyed.
    std::vector<FileBlockSPtr> need_update_lru_blocks;
    Defer queue_lru_updates {[&]() {
        for (auto& block : need_update_lru_blocks) {
            add_need_update_lru_block(std::move(block));
        }
    }};
    FileBlock::Range range(offset, offset + size - 1);
    std::lock_guard cache_lock(_mutex);
    auto it = _files.find(hash);
    if (it == _files.end()) {
        if (_async_open_done) {
            return Status::OK();
        }
        _storage->load_file_blocks_directly_unlocked(this, hash, context.tablet_id, cache_lock);

        it = _files.find(hash);
        if (it == _files.end()) {
            return Status::OK();
        }
    }

    auto& file_blocks = it->second;
    if (file_blocks.empty()) {
        LOG(WARNING) << "file_blocks is empty for hash=" << hash.to_string()
                     << " cache type=" << context.cache_type
                     << " cache expiration time=" << context.expiration_time
                     << " cache range=" << range.left << " " << range.right
                     << " query id=" << context.query_id;
        DCHECK(false);
        _files.erase(hash);
        return Status::OK();
    }

    std::vector<FileBlockCell*> covered_cells;
    auto block_it = file_blocks.lower_bound(range.left);
    if (block_it == file_blocks.end() || block_it->second.file_block->range().left > range.left) {
        if (block_it == file_blocks.begin()) {
            return Status::OK();
        }
        --block_it;
    }

    size_t current_pos = range.left;
    while (current_pos <= range.right) {
        if (block_it == file_blocks.end()) {
            return Status::OK();
        }

        auto& cell = block_it->second;
        const auto& block_range = cell.file_block->range();
        if (block_range.right < current_pos) {
            ++block_it;
            continue;
        }
        if (block_range.left > current_pos ||
            cell.file_block->state() != FileBlock::State::DOWNLOADED) {
            return Status::OK();
        }

        covered_cells.push_back(&cell);
        if (range.right <= block_range.right) {
            *fully_covered = true;
            break;
        }
        current_pos = block_range.right + 1;
        ++block_it;
    }

    if (!*fully_covered) {
        return Status::OK();
    }
    const bool async_touch = config::enable_file_cache_async_touch_on_get_or_set;
    for (const auto* cell : covered_cells) {
        const bool move_iter = need_to_move(cell->file_block->lru_queue_type(), context.cache_type);
        use_cell(*cell, blocks, move_iter, cache_lock);
        if (async_touch && move_iter) {
            need_update_lru_blocks.push_back(cell->file_block);
        }
    }
    return Status::OK();
}

std::vector<FileBlock::Range> BlockFileCache::downloaded_ranges(const UInt128Wrapper& hash,
                                                                size_t offset, size_t size) {
    DORIS_CHECK(size > 0);
    const size_t end = offset + size;
    DORIS_CHECK(end > offset);
    std::vector<FileBlock::Range> ranges;
    std::lock_guard lock(_mutex);
    const auto file = _files.find(hash);
    if (file == _files.end()) {
        return ranges;
    }
    const auto& blocks = file->second;
    auto iterator = blocks.lower_bound(offset);
    if (iterator != blocks.begin()) {
        --iterator;
    }
    for (; iterator != blocks.end(); ++iterator) {
        const auto& block = iterator->second.file_block;
        const auto& range = block->range();
        if (range.left >= end) {
            break;
        }
        if (range.right >= offset && block->state() == FileBlock::State::DOWNLOADED) {
            ranges.emplace_back(std::max(offset, range.left), std::min(end - 1, range.right));
        }
    }
    return ranges;
}

bool BlockFileCache::is_range_downloaded_or_downloading(const UInt128Wrapper& hash, size_t offset,
                                                        size_t size, const CacheContext& context) {
    DORIS_CHECK(size > 0);
    const size_t end = offset + size;
    DORIS_CHECK(end > offset);
    SCOPED_CACHE_LOCK(_mutex, this);
    auto file = _files.find(hash);
    if (file == _files.end() && !_async_open_done) {
        _storage->load_file_blocks_directly_unlocked(this, hash, context.tablet_id, cache_lock);
        file = _files.find(hash);
    }
    if (file == _files.end()) {
        return false;
    }

    const auto& blocks = file->second;
    DORIS_CHECK(!blocks.empty());
    auto iterator = blocks.lower_bound(offset);
    if (iterator != blocks.begin()) {
        --iterator;
    }
    // Old upload boundaries can leave [0, 512 KiB) and [512 KiB, 1.5 MiB). Walk their
    // actual intervals rather than assuming one cached cell per aligned writeback block.
    size_t covered = offset;
    for (; iterator != blocks.end(); ++iterator) {
        const auto& block = iterator->second.file_block;
        const auto& range = block->range();
        if (range.right < covered) {
            continue;
        }
        if (range.left > covered) {
            return false;
        }
        const auto state = block->state();
        if (state != FileBlock::State::DOWNLOADED && state != FileBlock::State::DOWNLOADING) {
            return false;
        }
        if (range.right >= end - 1) {
            return true;
        }
        covered = range.right + 1;
    }
    return false;
}

FileBlocksProbeResult BlockFileCache::probe(const UInt128Wrapper& hash, size_t offset, size_t size,
                                            const CacheContext& context) {
    DORIS_CHECK(size > 0);
    DORIS_CHECK(_max_file_block_size > 0);
    const size_t end = offset + size;
    DORIS_CHECK(end > offset);
    const int64_t probe_start_us = MonotonicMicros();
    SCOPED_CACHE_LOCK(_mutex, this);

    auto file_iterator = _files.find(hash);
    if (file_iterator == _files.end() && !_async_open_done) {
        _storage->load_file_blocks_directly_unlocked(this, hash, context.tablet_id, cache_lock);
        file_iterator = _files.find(hash);
    }

    FileBlocksByOffset* cached_blocks = nullptr;
    FileBlocksByOffset::iterator cached_block;
    if (file_iterator != _files.end()) {
        DORIS_CHECK(!file_iterator->second.empty());
        cached_blocks = &file_iterator->second;
        cached_block = cached_blocks->lower_bound(offset);
        if (cached_block != cached_blocks->begin()) {
            const auto& previous_range = std::prev(cached_block)->second.file_block->range();
            DORIS_CHECK(previous_range.right < offset);
        }
    }

    std::vector<FileBlockSPtr> result;
    result.reserve(size / _max_file_block_size + (size % _max_file_block_size != 0));
    for (size_t block_offset = offset; block_offset < end;) {
        const size_t block_size = std::min(_max_file_block_size, end - block_offset);
        const FileBlock::Range expected_range(block_offset, block_offset + block_size - 1);
        FileBlockSPtr file_block;
        if (cached_blocks != nullptr && cached_block != cached_blocks->end() &&
            cached_block->second.file_block->range().left <= expected_range.right) {
            file_block = cached_block->second.file_block;
            DORIS_CHECK(file_block->range().left == expected_range.left);
            DORIS_CHECK(file_block->range().right >= expected_range.right);
            // File writers allocate full-size cache blocks before the final buffer size is known.
            // Only the last short probe slot can therefore have a larger cached right boundary.
            DORIS_CHECK(file_block->range().right == expected_range.right ||
                        block_size < _max_file_block_size);
            ++cached_block;
        }
        result.emplace_back(std::move(file_block));
        block_offset += block_size;
    }
    *_probe_latency_us << (MonotonicMicros() - probe_start_us);
    return FileBlocksProbeResult(std::move(result));
}

void BlockFileCache::touch_probe_block_if_cached(const FileBlockSPtr& block,
                                                 const CacheContext& context) {
    DORIS_CHECK(block != nullptr);
    FileBlockSPtr async_touch;
    {
        SCOPED_CACHE_LOCK(_mutex, this);
        auto file_iterator = _files.find(block->get_hash_value());
        if (file_iterator == _files.end()) {
            return;
        }
        auto cell_iterator = file_iterator->second.find(block->offset());
        if (cell_iterator == file_iterator->second.end() ||
            cell_iterator->second.file_block != block) {
            return;
        }
        {
            std::lock_guard block_lock(block->_mutex);
            if (block->_is_deleting) {
                return;
            }
        }
        auto& cell = cell_iterator->second;
        const bool move_iter = need_to_move(block->lru_queue_type(), context.cache_type);
        if (config::enable_file_cache_async_touch_on_get_or_set) {
            cell.update_atime();
            if (move_iter) {
                async_touch = block;
            }
        } else {
            use_cell(cell, nullptr, move_iter, cache_lock);
        }
    }
    if (async_touch) {
        add_need_update_lru_block(std::move(async_touch));
    }
}

bool BlockFileCache::is_block_deleting(const FileBlockSPtr& block) const {
    DORIS_CHECK(block != nullptr);
    SCOPED_CACHE_LOCK(_mutex, this);
    auto file_iterator = _files.find(block->get_hash_value());
    if (file_iterator == _files.end()) {
        return true;
    }
    auto cell_iterator = file_iterator->second.find(block->offset());
    if (cell_iterator == file_iterator->second.end() || cell_iterator->second.file_block != block) {
        return true;
    }
    std::lock_guard block_lock(block->_mutex);
    return block->_is_deleting;
}

template <class T>
    requires IsXLock<T>
void BlockFileCache::mark_cell_deleting(FileBlockCell& cell, T& /* cache_lock */) {
    cell.file_block->set_deleting();
    // The block stays in _files until its last reference is dropped. Remember it so that
    // run_background_gc() can finish the job if that reference is not released through
    // FileBlock::release_cache_reference(). remove() forgets it again when it erases the cell.
    _deleting_blocks.emplace(cell.file_block->get_hash_value(), cell.file_block->offset());
}

size_t BlockFileCache::recycle_deleting_blocks(size_t batch_limit) {
    if (batch_limit == 0) {
        return 0;
    }
    size_t recycled = 0;
    size_t pending = 0;
    {
        SCOPED_CACHE_LOCK(_mutex, this);
        std::vector<FileBlockSPtr> to_remove;
        for (const auto& [hash, offset] : _deleting_blocks) {
            if (to_remove.size() >= batch_limit) {
                break;
            }
            auto* cell = get_cell(hash, offset, cache_lock);
            if (cell == nullptr || !cell->file_block->is_deleting()) [[unlikely]] {
                // Cannot happen: remove() erases the key together with the cell.
                DCHECK(false) << "stale deleting block, hash=" << hash.to_string()
                              << " offset=" << offset;
                continue;
            }
            if (!cell->releasable() ||
                cell->file_block->state_unsafe() == FileBlock::State::DOWNLOADING) {
                // Still in use, or still being downloaded. Look at it again in the next round.
                continue;
            }
            to_remove.push_back(cell->file_block);
        }
        // remove() erases the key of every block it removes, so it must not run while
        // _deleting_blocks is being iterated above.
        for (auto& file_block : to_remove) {
            std::lock_guard block_lock(file_block->_mutex);
            // Deleting the file itself happens asynchronously: the storage must not be touched
            // while the cache lock is held.
            remove(file_block, cache_lock, block_lock, false);
            ++recycled;
        }
        pending = _deleting_blocks.size();
    }
    if (recycled > 0) {
        *_recycle_deleting_blocks_metrics << recycled;
        LOG(INFO) << "recycled deleting blocks, path=" << _cache_base_path << " num=" << recycled
                  << " pending=" << pending;
    }
    _deleting_block_count_metrics->set_value(pending);
    return recycled;
}

std::string BlockFileCache::clear_file_cache_async() {
    return clear_file_cache_impl(false);
}

std::string BlockFileCache::clear_file_cache_sync() {
    return clear_file_cache_impl(true);
}

std::string BlockFileCache::clear_file_cache_impl(bool sync_remove) {
    DORIS_CHECK(_async_write_manager != nullptr);
    _async_write_manager->invalidate_all_pending_writes();
    const char* action = sync_remove ? "clear_file_cache_sync" : "clear_file_cache_async";
    LOG(INFO) << "start " << action << ", path=" << _cache_base_path;
    _lru_dumper->remove_lru_dump_files();
    int64_t num_cells_all = 0;
    int64_t num_cells_to_delete = 0;
    int64_t num_cells_wait_recycle = 0;
    int64_t num_files_all = 0;
    TEST_SYNC_POINT_CALLBACK("BlockFileCache::clear_file_cache_async");
    {
        SCOPED_CACHE_LOCK(_mutex, this);

        std::vector<FileBlockCell*> deleting_cells;
        for (auto& [_, offset_to_cell] : _files) {
            ++num_files_all;
            for (auto& [_1, cell] : offset_to_cell) {
                ++num_cells_all;
                deleting_cells.push_back(&cell);
            }
        }

        // Drop the pending LRU updates before the scan below, not after it: every block still
        // queued there carries an extra reference that would make the block look busy and send
        // it down the wait-for-recycle path for no reason.
        clear_need_update_lru_blocks();

        // Do not erase while walking _files above: remove() may erase the current map element.
        //
        // sync_remove only changes how already releasable DOWNLOADED blocks are deleted from
        // storage. Busy blocks keep the existing holder lifecycle: mark them deleting and leave
        // them in _files until the last holder releases them.
        for (auto& cell : deleting_cells) {
            if (!cell->releasable()) {
                LOG(INFO) << "cell is not releasable, hash="
                          << cell->file_block->get_hash_value().to_string()
                          << " offset=" << cell->file_block->offset();
                mark_cell_deleting(*cell, cache_lock);
                ++num_cells_wait_recycle;
                continue;
            }
            FileBlockSPtr file_block = cell->file_block;
            if (file_block) {
                std::lock_guard block_lock(file_block->_mutex);
                remove(file_block, cache_lock, block_lock, sync_remove);
                ++num_cells_to_delete;
            }
        }
    }

    std::stringstream ss;
    ss << "finish " << action << ", path=" << _cache_base_path << " sync_remove=" << sync_remove
       << " num_files_all=" << num_files_all << " num_cells_all=" << num_cells_all
       << " num_cells_to_delete=" << num_cells_to_delete
       << " num_cells_wait_recycle=" << num_cells_wait_recycle;
    auto msg = ss.str();
    LOG(INFO) << msg;
    _lru_dumper->remove_lru_dump_files();
    return msg;
}

FileBlocks BlockFileCache::split_range_into_cells(const UInt128Wrapper& hash,
                                                  const CacheContext& context, size_t offset,
                                                  size_t size, FileBlock::State state,
                                                  std::lock_guard<std::mutex>& cache_lock) {
    DCHECK(size > 0);

    auto current_pos = offset;
    auto end_pos_non_included = offset + size;

    size_t current_size = 0;
    size_t remaining_size = size;

    // Space is reserved in the queue the new blocks go to: TTL while their tablet is protected.
    CacheContext reserve_context = context;
    reserve_context.cache_type = queue_type_for(context.tablet_id, context.expiration_time,
                                                cache_class_of(context.cache_type), UnixSeconds());

    FileBlocks file_blocks;
    while (current_pos < end_pos_non_included) {
        current_size = std::min(remaining_size, _max_file_block_size);
        remaining_size -= current_size;
        auto block_state = state;
        if (block_state != FileBlock::State::SKIP_CACHE &&
            context.admit_cache_write_by_remote_scan_limiter) {
            const auto& limiter = context.remote_scan_cache_write_limiter;
            DCHECK(limiter != nullptr);
            if (!limiter->try_admit_cache_write(static_cast<int64_t>(current_size))) {
                block_state = FileBlock::State::SKIP_CACHE;
            }
        }
        if (block_state != FileBlock::State::SKIP_CACHE) {
            block_state = try_reserve(hash, reserve_context, current_pos, current_size, cache_lock)
                                  ? block_state
                                  : FileBlock::State::SKIP_CACHE;
        }
        if (block_state == FileBlock::State::SKIP_CACHE) [[unlikely]] {
            FileCacheKey key;
            key.hash = hash;
            key.offset = current_pos;
            key.meta.lru_queue_type = reserve_context.cache_type;
            key.meta.expiration_time = context.expiration_time;
            key.meta.tablet_id = context.tablet_id;
            key.meta.cache_class = cache_class_of(context.cache_type);
            auto file_block = std::make_shared<FileBlock>(key, current_size, this,
                                                          FileBlock::State::SKIP_CACHE);
            file_blocks.push_back(std::move(file_block));
        } else {
            // Into the queue the space was reserved in, even if the policy changed since.
            auto* cell = add_cell_in_queue(hash, context, reserve_context.cache_type, current_pos,
                                           current_size, block_state, cache_lock);
            if (cell) {
                file_blocks.push_back(cell->file_block);
                if (!context.is_cold_data) {
                    cell->update_atime();
                }
            }
        }

        current_pos += current_size;
    }

    DCHECK(file_blocks.empty() || offset + size - 1 == file_blocks.back()->range().right);
    return file_blocks;
}

void BlockFileCache::fill_holes_with_empty_file_blocks(FileBlocks& file_blocks,
                                                       const UInt128Wrapper& hash,
                                                       const CacheContext& context,
                                                       const FileBlock::Range& range,
                                                       std::lock_guard<std::mutex>& cache_lock) {
    /// There are blocks [block1, ..., blockN]
    /// (non-overlapping, non-empty, ascending-ordered) which (maybe partially)
    /// intersect with given range.

    /// It can have holes:
    /// [____________________]         -- requested range
    ///     [____]  [_]   [_________]  -- intersecting cache [block1, ..., blockN]
    ///
    /// For each such hole create a cell with file block state EMPTY.

    auto it = file_blocks.begin();
    auto block_range = (*it)->range();

    size_t current_pos = 0;
    if (block_range.left < range.left) {
        ///    [_______     -- requested range
        /// [_______
        /// ^
        /// block1

        current_pos = block_range.right + 1;
        ++it;
    } else {
        current_pos = range.left;
    }

    while (current_pos <= range.right && it != file_blocks.end()) {
        block_range = (*it)->range();

        if (current_pos == block_range.left) {
            current_pos = block_range.right + 1;
            ++it;
            continue;
        }

        DCHECK(current_pos < block_range.left);

        auto hole_size = block_range.left - current_pos;

        file_blocks.splice(it, split_range_into_cells(hash, context, current_pos, hole_size,
                                                      FileBlock::State::EMPTY, cache_lock));

        current_pos = block_range.right + 1;
        ++it;
    }

    if (current_pos <= range.right) {
        ///   ________]     -- requested range
        ///   _____]
        ///        ^
        /// blockN

        auto hole_size = range.right - current_pos + 1;

        file_blocks.splice(file_blocks.end(),
                           split_range_into_cells(hash, context, current_pos, hole_size,
                                                  FileBlock::State::EMPTY, cache_lock));
    }
}

FileBlocksHolder BlockFileCache::get_or_set(const UInt128Wrapper& hash, size_t offset, size_t size,
                                            CacheContext& context) {
    FileBlock::Range range(offset, offset + size - 1);

    ReadStatistics* stats = context.stats;
    DCHECK(stats != nullptr);
    MonotonicStopWatch sw;
    sw.start();
    FileBlocks file_blocks;
    std::vector<FileBlockSPtr> need_update_lru_blocks;
    const bool async_touch_on_get_or_set = config::enable_file_cache_async_touch_on_get_or_set;
    int64_t duration = 0;
    {
        ConcurrencyStatsManager::instance().cached_remote_reader_get_or_set_wait_lock->increment();
        SCOPED_CACHE_LOCK(_mutex, this);
        ConcurrencyStatsManager::instance().cached_remote_reader_get_or_set_wait_lock->decrement();
        stats->lock_wait_timer += sw.elapsed_time();
        SCOPED_RAW_TIMER(&duration);
        /// Get all blocks which intersect with the given range.
        {
            SCOPED_RAW_TIMER(&stats->get_timer);
            file_blocks = get_impl(hash, context, range, cache_lock);
        }

        if (file_blocks.empty()) {
            SCOPED_RAW_TIMER(&stats->set_timer);
            file_blocks = split_range_into_cells(hash, context, offset, size,
                                                 FileBlock::State::EMPTY, cache_lock);
        } else {
            SCOPED_RAW_TIMER(&stats->set_timer);
            fill_holes_with_empty_file_blocks(file_blocks, hash, context, range, cache_lock);
        }
        DCHECK(!file_blocks.empty());
        *_num_read_blocks << file_blocks.size();
        if (!context.is_warmup) {
            *_no_warmup_num_read_blocks << file_blocks.size();
        }
        if (async_touch_on_get_or_set) {
            need_update_lru_blocks.reserve(file_blocks.size());
        }
        for (auto& block : file_blocks) {
            size_t block_size = block->range().size();
            *_total_read_size_metrics << block_size;
            if (block->state_unsafe() == FileBlock::State::DOWNLOADED) {
                *_num_hit_blocks << 1;
                *_total_hit_size_metrics << block_size;
                if (!context.is_warmup) {
                    *_no_warmup_num_hit_blocks << 1;
                }
                if (async_touch_on_get_or_set &&
                    need_to_move(block->lru_queue_type(), context.cache_type)) {
                    need_update_lru_blocks.emplace_back(block);
                }
            }
        }
    }

    if (async_touch_on_get_or_set) {
        for (auto& block : need_update_lru_blocks) {
            add_need_update_lru_block(std::move(block));
        }
    }

    *_get_or_set_latency_us << (duration / 1000);
    return FileBlocksHolder(std::move(file_blocks));
}

FileBlockCell* BlockFileCache::add_cell(const UInt128Wrapper& hash, const CacheContext& context,
                                        size_t offset, size_t size, FileBlock::State state,
                                        std::lock_guard<std::mutex>& cache_lock) {
    return add_cell_in_queue(hash, context,
                             queue_type_for(context.tablet_id, context.expiration_time,
                                            cache_class_of(context.cache_type), UnixSeconds()),
                             offset, size, state, cache_lock);
}

FileBlockCell* BlockFileCache::add_cell_in_queue(const UInt128Wrapper& hash,
                                                 const CacheContext& context,
                                                 FileCacheType queue_type, size_t offset,
                                                 size_t size, FileBlock::State state,
                                                 std::lock_guard<std::mutex>& cache_lock) {
    /// Create a file block cell and put it in `files` map by [hash][offset].
    if (size == 0) {
        return nullptr; /// Empty files are not cached.
    }

    VLOG_DEBUG << "Adding file block to cache. size=" << size << " hash=" << hash.to_string()
               << " offset=" << offset << " cache_type=" << cache_type_to_string(context.cache_type)
               << " expiration_time=" << context.expiration_time
               << " tablet_id=" << context.tablet_id;

    if (size > 1024 * 1024 * 1024) {
        LOG(WARNING) << "File block size is too large for a block, reject. size=" << size
                     << " hash=" << hash.to_string() << " offset=" << offset
                     << " stack:" << get_stack_trace();
        return nullptr;
    }

    // A block loaded back from storage (DOWNLOADED) at a position whose removal is still pending
    // is the evicted block itself: its file and meta are deleted right after the evicting thread
    // releases the cache lock. E.g. at startup, a lookup lazily loads hash H from the meta store
    // between the eviction of (H, 0) and its deferred removal; without this check (H, 0) would be
    // cached with no file behind it.
    //
    // Best effort: the removal's meta delete is only queued (CacheBlockMetaStore::delete_key), so
    // a loader reading the meta store after the removal finished can still cache (H, 0) without
    // a file, as it could before removals were deferred. The reader repairs that on NOT_FOUND.
    if (state == FileBlock::State::DOWNLOADED && _pending_storage_removes.contains(hash, offset)) {
        return nullptr;
    }

    auto& offsets = _files[hash];
    auto itr = offsets.find(offset);
    if (itr != offsets.end()) {
        VLOG_DEBUG << "Cache already exists for hash: " << hash.to_string()
                   << ", offset: " << offset << ", size: " << size
                   << ".\nCurrent cache structure: " << dump_structure_unlocked(hash, cache_lock);
        return &(itr->second);
    }

    FileCacheKey key;
    key.hash = hash;
    key.offset = offset;
    key.meta.cache_class = cache_class_of(context.cache_type);
    key.meta.lru_queue_type = queue_type;
    key.meta.expiration_time = context.expiration_time;
    key.meta.tablet_id = context.tablet_id;
    FileBlockCell cell(std::make_shared<FileBlock>(key, size, this, state), cache_lock);

    auto& queue = get_queue(cell.file_block->lru_queue_type());
    cell.queue_iterator = queue.add(hash, offset, size, cache_lock);
    _lru_recorder->record_queue_event(cell.file_block->lru_queue_type(), CacheLRULogType::ADD,
                                      cell.file_block->get_hash_value(), cell.file_block->offset(),
                                      cell.size());
    add_cached_tablet(context.tablet_id);

    auto [it, _] = offsets.insert(std::make_pair(offset, std::move(cell)));
    _cur_cache_size += size;
    return &(it->second);
}

size_t BlockFileCache::try_release() {
    SCOPED_CACHE_LOCK(_mutex, this);
    std::vector<FileBlockCell*> trash;
    for (auto& [hash, blocks] : _files) {
        for (auto& [offset, cell] : blocks) {
            if (cell.releasable()) {
                trash.emplace_back(&cell);
            } else {
                mark_cell_deleting(cell, cache_lock);
            }
        }
    }
    size_t remove_size = 0;
    for (auto& cell : trash) {
        FileBlockSPtr file_block = cell->file_block;
        std::lock_guard lc(cell->file_block->_mutex);
        remove_size += file_block->range().size();
        remove(file_block, cache_lock, lc);
        VLOG_DEBUG << "try_release " << _cache_base_path
                   << " hash=" << file_block->get_hash_value().to_string()
                   << " offset=" << file_block->offset();
    }
    *_evict_by_try_release << remove_size;
    LOG(INFO) << "Released " << trash.size() << " blocks in file cache " << _cache_base_path;
    return trash.size();
}

LRUQueue& BlockFileCache::get_queue(FileCacheType type) {
    switch (type) {
    case FileCacheType::INDEX:
        return _index_queue;
    case FileCacheType::DISPOSABLE:
        return _disposable_queue;
    case FileCacheType::NORMAL:
        return _normal_queue;
    case FileCacheType::TTL:
        return _ttl_queue;
    default:
        DCHECK(false);
    }
    return _normal_queue;
}

const LRUQueue& BlockFileCache::get_queue(FileCacheType type) const {
    switch (type) {
    case FileCacheType::INDEX:
        return _index_queue;
    case FileCacheType::DISPOSABLE:
        return _disposable_queue;
    case FileCacheType::NORMAL:
        return _normal_queue;
    case FileCacheType::TTL:
        return _ttl_queue;
    default:
        DCHECK(false);
    }
    return _normal_queue;
}

void BlockFileCache::remove_file_blocks(std::vector<FileBlockCell*>& to_evict,
                                        std::lock_guard<std::mutex>& cache_lock, bool sync,
                                        std::string& reason) {
    auto remove_file_block_if = [&](FileBlockCell* cell) {
        FileBlockSPtr file_block = cell->file_block;
        if (file_block) {
            std::lock_guard block_lock(file_block->_mutex);
            remove(file_block, cache_lock, block_lock, sync);
            VLOG_DEBUG << "remove_file_blocks"
                       << " hash=" << file_block->get_hash_value().to_string()
                       << " offset=" << file_block->offset() << " reason=" << reason;
        }
    };
    std::for_each(to_evict.begin(), to_evict.end(), remove_file_block_if);
}

bool BlockFileCache::try_collect_evict_candidate(FileBlockCell& cell, int64_t now,
                                                 std::vector<FileBlockCell*>& to_evict,
                                                 std::vector<FileBlockCell*>& to_relocate,
                                                 std::vector<FileBlockCell*>* in_use) {
    auto& block = *cell.file_block;
    const bool ttl_queue = block.lru_queue_type() == FileCacheType::TTL;
    // A tablet may gain TTL before the sweep reaches this cell. Even a busy block can move
    // queues; defer the move until the scan finishes using the queue's iterators.
    if (!ttl_queue && is_protected(block, now)) {
        if (to_relocate.size() < kTtlRelocateBatchBlocks) {
            to_relocate.push_back(&cell);
        }
        return false;
    }
    if (!cell.releasable()) {
        if (in_use != nullptr) {
            in_use->push_back(&cell);
        }
        return false;
    }

    std::lock_guard block_lock(block._mutex);
    DCHECK(block._download_state == FileBlock::State::DOWNLOADED);
    to_evict.push_back(&cell);
    if (ttl_queue && is_protected(block, now)) {
        *_ttl_protected_evicted_bytes << cell.size();
    }
    return true;
}

void BlockFileCache::find_evict_candidates(FileCacheType queue_type, size_t size,
                                           size_t cur_cache_size, size_t& removed_size,
                                           std::vector<FileBlockCell*>& to_evict,
                                           std::lock_guard<std::mutex>& cache_lock,
                                           size_t& cur_removed_size, bool evict_in_advance,
                                           EvictScanBudget& budget) {
    auto& queue = get_queue(queue_type);
    const int64_t now = UnixSeconds();
    size_t skipped = 0;
    std::vector<FileBlockCell*> to_relocate;
    std::vector<FileBlockCell*> in_use;
    for (const auto& [entry_key, entry_offset, entry_size] : queue) {
        if (!is_overflow(removed_size, size, cur_cache_size, evict_in_advance) ||
            budget.exhausted()) {
            break;
        }
        ++budget.scanned;
        auto* cell = get_cell(entry_key, entry_offset, cache_lock);

        DCHECK(cell) << "Cache became inconsistent. key: " << entry_key.to_string()
                     << ", offset: " << entry_offset;

        size_t cell_size = cell->size();
        DCHECK(entry_size == cell_size);

        if (try_collect_evict_candidate(*cell, now, to_evict, to_relocate, &in_use)) {
            removed_size += cell_size;
            cur_removed_size += cell_size;
        } else if (skip_evict_candidate(skipped)) {
            break;
        }
    }
    *_evict_skipped_blocks << skipped;
    rotate_in_use_to_end(queue, in_use, cache_lock);
    relocate_to_ttl_queue(to_relocate, cache_lock);
}

bool BlockFileCache::skip_evict_candidate(size_t& skipped) {
    if (++skipped < kMaxSkippedBlocksPerScan) {
        return false;
    }
    *_evict_skip_limit_hits << 1;
    return true;
}

void BlockFileCache::record_evict_scan(const EvictScanBudget& budget, bool reserved) {
    // Most reservations fit without evicting anything; leaving them out keeps the distribution
    // about the reservations that had to scan.
    if (budget.scanned == 0) {
        return;
    }
    *_evict_scanned_entries_metrics << budget.scanned;
    *_evict_scan_entries_per_reserve << static_cast<int64_t>(budget.scanned);
    if (!reserved && budget.exhausted()) {
        *_evict_scan_truncated_metrics << 1;
    }
}

void BlockFileCache::rotate_in_use_to_end(LRUQueue& queue,
                                          const std::vector<FileBlockCell*>& in_use,
                                          std::lock_guard<std::mutex>& cache_lock) {
    // Called after the scan: moving an entry while iterating would bring it back to the scan.
    // A rotated entry is in use right now, so the move counts as an access, as in use_cell().
    for (auto* cell : in_use) {
        // A cell taken out of the queue is never reached by a queue scan.
        DCHECK(cell->queue_iterator);
        const auto& file_block = cell->file_block;
        queue.move_to_end(*cell->queue_iterator, cache_lock);
        _lru_recorder->record_queue_event(file_block->lru_queue_type(), CacheLRULogType::MOVETOBACK,
                                          file_block->_key.hash, file_block->_key.offset,
                                          cell->size());
        cell->update_atime();
    }
    *_evict_rotated_in_use_metrics << in_use.size();
}

// 1. if async load file cache not finish
//     a. evict from lru queue
// 2. if ttl cache
//     a. evict from disposable/normal/index queue one by one
// 3. if dont reach query limit or dont have query limit
//     a. evict from other queue
//     b. evict from current queue
//         a.1 if the data belong write, then just evict cold data
// 4. if reach query limit
//     a. evict from query queue
//     b. evict from other queue
bool BlockFileCache::try_reserve(const UInt128Wrapper& hash, const CacheContext& context,
                                 size_t offset, size_t size,
                                 std::lock_guard<std::mutex>& cache_lock) {
    if (!_async_open_done) {
        return try_reserve_during_async_load(size, cache_lock);
    }
    // use this strategy in scenarios where there is insufficient disk capacity or insufficient number of inodes remaining
    // directly eliminate 5 times the size of the space
    if (_disk_resource_limit_mode) {
        size = 5 * size;
    }

    QueryFileCacheContextPtr query_context;
    if (config::enable_file_cache_query_limit &&
        (context.query_id.hi != 0 || context.query_id.lo != 0)) {
        query_context = context.query_file_cache_context
                                ? context.query_file_cache_context
                                : get_query_context(context.query_id, cache_lock);
    }
    if (!query_context) {
        return try_reserve_for_lru(hash, nullptr, context, offset, size, cache_lock);
    } else if (query_context->get_cache_size(cache_lock) + size <=
               query_context->get_max_cache_size()) {
        return try_reserve_for_lru(hash, query_context, context, offset, size, cache_lock);
    }
    int64_t cur_time = std::chrono::duration_cast<std::chrono::seconds>(
                               std::chrono::steady_clock::now().time_since_epoch())
                               .count();
    auto& queue = get_queue(context.cache_type);
    size_t removed_size = 0;
    size_t ghost_remove_size = 0;
    size_t queue_size = queue.get_capacity(cache_lock);
    size_t cur_cache_size = _cur_cache_size;
    size_t query_context_cache_size = query_context->get_cache_size(cache_lock);

    std::vector<LRUQueue::Iterator> ghost;
    std::vector<FileBlockCell*> to_evict;
    // Query-queue entries skipped because their block is in use. The query queue is the query's
    // own list, which the global queues' rotation does not touch, so they are moved to its end
    // here: with a budget of 3 and query blocks 0-2 held, every later miss would otherwise stop on
    // 0-2 again and never reach the released blocks behind them.
    std::vector<LRUQueue::Iterator> query_in_use;
    EvictScanBudget budget(config::file_cache_evict_max_scan_entries);

    size_t max_size = queue.get_max_size();
    auto is_overflow = [&] {
        return _disk_resource_limit_mode ? removed_size < size
                                         : cur_cache_size + size - removed_size > _capacity ||
                                                   (queue_size + size - removed_size > max_size) ||
                                                   (query_context_cache_size + size -
                                                            (removed_size + ghost_remove_size) >
                                                    query_context->get_max_cache_size());
    };

    const int64_t now = UnixSeconds();
    /// Select the cache from the LRU queue held by query for expulsion.
    for (auto iter = query_context->queue().begin(); iter != query_context->queue().end(); iter++) {
        if (!is_overflow() || budget.exhausted()) {
            break;
        }
        ++budget.scanned;

        auto* cell = get_cell(iter->hash, iter->offset, cache_lock);

        if (!cell) {
            /// The cache corresponding to this record may be swapped out by
            /// other queries, so it has become invalid.
            ghost.push_back(iter);
            ghost_remove_size += iter->size;
        } else {
            size_t cell_size = cell->size();
            DCHECK(iter->size == cell_size);

            if (cell->releasable()) {
                auto& file_block = cell->file_block;

                std::lock_guard block_lock(file_block->_mutex);
                DCHECK(file_block->_download_state == FileBlock::State::DOWNLOADED);
                to_evict.push_back(cell);
                removed_size += cell_size;
                if (is_protected(*file_block, now)) {
                    *_ttl_protected_evicted_bytes << cell_size;
                }
            } else {
                query_in_use.push_back(iter);
            }
        }
    }
    // Moved after the scan, as in rotate_in_use_to_end: moving an entry while iterating would
    // bring it back to the scan. splice keeps the iterators the query's records hold valid.
    for (auto& iter : query_in_use) {
        query_context->queue().move_to_end(iter, cache_lock);
    }
    *_evict_rotated_in_use_metrics << query_in_use.size();

    auto remove_file_block_if = [&](FileBlockCell* cell) {
        FileBlockSPtr file_block = cell->file_block;
        if (file_block) {
            query_context->remove(file_block->get_hash_value(), file_block->offset(), cache_lock);
            std::lock_guard block_lock(file_block->_mutex);
            remove(file_block, cache_lock, block_lock);
        }
    };

    for (auto& iter : ghost) {
        query_context->remove(iter->hash, iter->offset, cache_lock);
    }

    std::for_each(to_evict.begin(), to_evict.end(), remove_file_block_if);

    if (is_overflow() &&
        !try_reserve_from_other_queue(context.cache_type, size, cur_time, cache_lock, budget)) {
        record_evict_scan(budget, false);
        return false;
    }
    record_evict_scan(budget, true);
    query_context->reserve(hash, offset, size, cache_lock);
    return true;
}

void BlockFileCache::try_evict_in_advance(size_t size, std::lock_guard<std::mutex>& cache_lock) {
    UInt128Wrapper hash = UInt128Wrapper();
    size_t offset = 0;
    CacheContext context;
    /* we reserve for NORMAL but won't actually give space to it: NORMAL may sacrifice by LRU
     * evicting itself, and the other queues give back what they have stolen beyond their quota.
     * TTL is deliberately not reserved for. Reserving for it would LRU-evict the TTL queue even
     * while it is within its quota, i.e. evict blocks whose TTL has not expired only because the
     * cache crossed the evict-in-advance watermark. TTL blocks are only given up when the cache
     * is actually out of space, by try_reserve.
     */
    context.cache_type = FileCacheType::NORMAL;
    try_reserve_for_lru(hash, nullptr, context, offset, size, cache_lock, true);
}

// remove specific cache synchronously, for critical operations
// if in use, cache meta will be deleted after use and the block file is then deleted asynchronously
void BlockFileCache::remove_if_cached(const UInt128Wrapper& file_key) {
    DORIS_CHECK(_async_write_manager != nullptr);
    _async_write_manager->invalidate_pending_writes(file_key);
    std::string reason = "remove_if_cached";
    SCOPED_CACHE_LOCK(_mutex, this);
    auto iter = _files.find(file_key);
    std::vector<FileBlockCell*> to_remove;
    if (iter != _files.end()) {
        for (auto& [_, cell] : iter->second) {
            if (cell.releasable()) {
                to_remove.push_back(&cell);
            } else {
                mark_cell_deleting(cell, cache_lock);
            }
        }
    }
    remove_file_blocks(to_remove, cache_lock, true, reason);
}

// the async version of remove_if_cached, for background operations
// cache meta is deleted synchronously if not in use, and the block file is deleted asynchronously
// if in use, cache meta will be deleted after use and the block file is then deleted asynchronously
void BlockFileCache::remove_if_cached_async(const UInt128Wrapper& file_key) {
    DORIS_CHECK(_async_write_manager != nullptr);
    _async_write_manager->invalidate_pending_writes(file_key);
    std::string reason = "remove_if_cached_async";
    SCOPED_CACHE_LOCK(_mutex, this);

    auto iter = _files.find(file_key);
    std::vector<FileBlockCell*> to_remove;
    if (iter != _files.end()) {
        for (auto& [_, cell] : iter->second) {
            *_gc_evict_bytes_metrics << cell.size();
            *_gc_evict_count_metrics << 1;
            if (cell.releasable()) {
                to_remove.push_back(&cell);
            } else {
                mark_cell_deleting(cell, cache_lock);
            }
        }
    }
    remove_file_blocks(to_remove, cache_lock, false, reason);
}

std::vector<FileCacheType> BlockFileCache::get_other_cache_type_without_ttl(
        FileCacheType cur_cache_type) {
    switch (cur_cache_type) {
    case FileCacheType::TTL:
        return {FileCacheType::DISPOSABLE, FileCacheType::NORMAL, FileCacheType::INDEX};
    case FileCacheType::INDEX:
        return {FileCacheType::DISPOSABLE, FileCacheType::NORMAL};
    case FileCacheType::NORMAL:
        return {FileCacheType::DISPOSABLE, FileCacheType::INDEX};
    case FileCacheType::DISPOSABLE:
        return {FileCacheType::NORMAL, FileCacheType::INDEX};
    default:
        return {};
    }
    return {};
}

std::vector<FileCacheType> BlockFileCache::get_other_cache_type(FileCacheType cur_cache_type) {
    switch (cur_cache_type) {
    case FileCacheType::TTL:
        return {FileCacheType::DISPOSABLE, FileCacheType::NORMAL, FileCacheType::INDEX};
    case FileCacheType::INDEX:
        return {FileCacheType::DISPOSABLE, FileCacheType::NORMAL, FileCacheType::TTL};
    case FileCacheType::NORMAL:
        return {FileCacheType::DISPOSABLE, FileCacheType::INDEX, FileCacheType::TTL};
    case FileCacheType::DISPOSABLE:
        return {FileCacheType::NORMAL, FileCacheType::INDEX, FileCacheType::TTL};
    default:
        return {};
    }
    return {};
}

void BlockFileCache::reset_range(const UInt128Wrapper& hash, size_t offset, size_t old_size,
                                 size_t new_size, std::lock_guard<std::mutex>& cache_lock) {
    DCHECK(_files.find(hash) != _files.end() &&
           _files.find(hash)->second.find(offset) != _files.find(hash)->second.end());
    FileBlockCell* cell = get_cell(hash, offset, cache_lock);
    DCHECK(cell != nullptr);
    if (cell == nullptr) {
        LOG(WARNING) << "reset_range skipped because cache cell is missing. hash="
                     << hash.to_string() << " offset=" << offset << " old_size=" << old_size
                     << " new_size=" << new_size;
        return;
    }
    DCHECK_EQ(cell->file_block->_block_range.size(), old_size);
    if (cell->queue_iterator) {
        auto& queue = get_queue(cell->file_block->lru_queue_type());
        DCHECK(queue.contains(hash, offset, cache_lock));
        queue.resize(*cell->queue_iterator, new_size, cache_lock);
        _lru_recorder->record_queue_event(
                cell->file_block->lru_queue_type(), CacheLRULogType::RESIZE,
                cell->file_block->get_hash_value(), cell->file_block->offset(), new_size);
    }
    cell->file_block->_block_range.right = cell->file_block->_block_range.left + new_size - 1;
    _cur_cache_size -= old_size;
    _cur_cache_size += new_size;
}

bool BlockFileCache::try_reserve_from_other_queue_by_time_interval(
        FileCacheType cur_type, std::vector<FileCacheType> other_cache_types, size_t size,
        int64_t cur_time, std::lock_guard<std::mutex>& cache_lock, EvictScanBudget& budget,
        bool evict_in_advance) {
    size_t removed_size = 0;
    size_t cur_cache_size = _cur_cache_size;
    std::vector<FileBlockCell*> to_evict;
    std::vector<FileBlockCell*> to_relocate;
    const int64_t now = UnixSeconds();
    for (FileCacheType cache_type : other_cache_types) {
        DCHECK(cache_type != FileCacheType::TTL);
        auto& queue = get_queue(cache_type);
        size_t remove_size_per_type = 0;
        size_t skipped = 0;
        std::vector<FileBlockCell*> in_use;
        for (const auto& [entry_key, entry_offset, entry_size] : queue) {
            if (!is_overflow(removed_size, size, cur_cache_size, evict_in_advance) ||
                budget.exhausted()) {
                break;
            }
            ++budget.scanned;
            auto* cell = get_cell(entry_key, entry_offset, cache_lock);
            DCHECK(cell) << "Cache became inconsistent. UInt128Wrapper: " << entry_key.to_string()
                         << ", offset: " << entry_offset;

            size_t cell_size = cell->size();
            DCHECK(entry_size == cell_size);

            // Stop at the first untouched or hot block so this queue cannot spend the
            // reservation's remaining scan budget walking a run of hot blocks.
            if (cell->atime == 0 || cell->atime + queue.get_hot_data_interval() > cur_time) {
                break;
            }
            if (try_collect_evict_candidate(*cell, now, to_evict, to_relocate, &in_use)) {
                removed_size += cell_size;
                remove_size_per_type += cell_size;
            } else if (skip_evict_candidate(skipped)) {
                break;
            }
        }
        *_evict_skipped_blocks << skipped;
        rotate_in_use_to_end(queue, in_use, cache_lock);
        *(_evict_by_time_metrics_matrix[cache_type][cur_type]) << remove_size_per_type;
    }
    relocate_to_ttl_queue(to_relocate, cache_lock);
    bool is_sync_removal = !evict_in_advance;
    std::string reason = std::string("try_reserve_by_time ") +
                         " evict_in_advance=" + (evict_in_advance ? "true" : "false");
    remove_file_blocks(to_evict, cache_lock, is_sync_removal, reason);

    return !is_overflow(removed_size, size, cur_cache_size, evict_in_advance);
}

bool BlockFileCache::is_overflow(size_t removed_size, size_t need_size, size_t cur_cache_size,
                                 bool evict_in_advance) const {
    bool ret = false;
    if (evict_in_advance) { // we don't need to check _need_evict_cache_in_advance
        ret = (removed_size < need_size);
        return ret;
    }
    if (_disk_resource_limit_mode) {
        ret = (removed_size < need_size);
    } else {
        ret = (cur_cache_size + need_size - removed_size > _capacity);
    }
    return ret;
}

bool BlockFileCache::try_reserve_from_other_queue_by_size(
        FileCacheType cur_type, std::vector<FileCacheType> other_cache_types, size_t size,
        std::lock_guard<std::mutex>& cache_lock, EvictScanBudget& budget, bool evict_in_advance) {
    size_t removed_size = 0;
    size_t cur_cache_size = _cur_cache_size;
    std::vector<FileBlockCell*> to_evict;
    // we follow the privilege defined in get_other_cache_types to evict
    for (FileCacheType cache_type : other_cache_types) {
        auto& queue = get_queue(cache_type);

        // we will not drain each of them to the bottom -- i.e., we only
        // evict what they have stolen.
        size_t cur_queue_size = queue.get_capacity(cache_lock);
        size_t cur_queue_max_size = queue.get_max_size();
        if (cur_queue_size <= cur_queue_max_size) {
            continue;
        }
        size_t cur_removed_size = 0;
        find_evict_candidates(cache_type, size, cur_cache_size, removed_size, to_evict, cache_lock,
                              cur_removed_size, evict_in_advance, budget);
        *(_evict_by_size_metrics_matrix[cache_type][cur_type]) << cur_removed_size;
    }
    bool is_sync_removal = !evict_in_advance;
    std::string reason = std::string("try_reserve_by_size") +
                         " evict_in_advance=" + (evict_in_advance ? "true" : "false");
    remove_file_blocks(to_evict, cache_lock, is_sync_removal, reason);
    return !is_overflow(removed_size, size, cur_cache_size, evict_in_advance);
}

bool BlockFileCache::try_reserve_from_other_queue(FileCacheType cur_cache_type, size_t size,
                                                  int64_t cur_time,
                                                  std::lock_guard<std::mutex>& cache_lock,
                                                  EvictScanBudget& budget, bool evict_in_advance) {
    // currently, TTL cache is not considered as a candidate
    auto other_cache_types = get_other_cache_type_without_ttl(cur_cache_type);
    bool reserve_success = try_reserve_from_other_queue_by_time_interval(
            cur_cache_type, other_cache_types, size, cur_time, cache_lock, budget,
            evict_in_advance);
    if (reserve_success || !config::file_cache_enable_evict_from_other_queue_by_size) {
        return reserve_success;
    }

    // Evicting in advance only frees unprotected data: a protected block is evicted only when a
    // write needs its space.
    other_cache_types = evict_in_advance ? get_other_cache_type_without_ttl(cur_cache_type)
                                         : get_other_cache_type(cur_cache_type);
    auto& cur_queue = get_queue(cur_cache_type);
    size_t cur_queue_size = cur_queue.get_capacity(cache_lock);
    size_t cur_queue_max_size = cur_queue.get_max_size();
    // Hit the soft limit by self, cannot remove from other queues
    if (_cur_cache_size + size > _capacity && cur_queue_size + size > cur_queue_max_size) {
        return false;
    }
    return try_reserve_from_other_queue_by_size(cur_cache_type, other_cache_types, size, cache_lock,
                                                budget, evict_in_advance);
}

bool BlockFileCache::try_reserve_for_lru(const UInt128Wrapper& hash,
                                         QueryFileCacheContextPtr query_context,
                                         const CacheContext& context, size_t offset, size_t size,
                                         std::lock_guard<std::mutex>& cache_lock,
                                         bool evict_in_advance) {
    int64_t cur_time = steady_clock_seconds();
    EvictScanBudget budget(config::file_cache_evict_max_scan_entries);
    if (!try_reserve_from_other_queue(context.cache_type, size, cur_time, cache_lock, budget,
                                      evict_in_advance)) {
        size_t removed_size = 0;
        size_t cur_cache_size = _cur_cache_size;

        std::vector<FileBlockCell*> to_evict;
        size_t cur_removed_size = 0;
        find_evict_candidates(context.cache_type, size, cur_cache_size, removed_size, to_evict,
                              cache_lock, cur_removed_size, evict_in_advance, budget);
        bool is_sync_removal = !evict_in_advance;
        std::string reason = std::string("try_reserve for cache type ") +
                             cache_type_to_string(context.cache_type) +
                             " evict_in_advance=" + (evict_in_advance ? "true" : "false");
        remove_file_blocks(to_evict, cache_lock, is_sync_removal, reason);
        *(_evict_by_self_lru_metrics_matrix[context.cache_type]) << cur_removed_size;

        if (is_overflow(removed_size, size, cur_cache_size, evict_in_advance)) {
            record_evict_scan(budget, false);
            return false;
        }
    }
    record_evict_scan(budget, true);

    if (query_context) {
        query_context->reserve(hash, offset, size, cache_lock);
    }
    return true;
}

template <class T, class U>
    requires IsXLock<T> && IsXLock<U>
void BlockFileCache::remove(FileBlockSPtr file_block, T& cache_lock, U& block_lock, bool sync) {
    auto hash = file_block->get_hash_value();
    auto offset = file_block->offset();
    auto type = file_block->lru_queue_type();
    auto expiration_time = file_block->expiration_time();
    auto tablet_id = file_block->tablet_id();
    auto* cell = get_cell(hash, offset, cache_lock);
    file_block->cell = nullptr;
    // Holder cleanup can race with prior cache metadata cleanup. In that case,
    // skip the duplicate remove instead of touching a detached or replaced cell. That includes
    // _deleting_blocks: a key found there now belongs to the block that replaced this one.
    if (cell == nullptr) {
        LOG(WARNING) << "remove skipped because cache cell is missing. hash=" << hash.to_string()
                     << " offset=" << offset << " size=" << file_block->range().size()
                     << " type=" << cache_type_to_string(type)
                     << " state=" << FileBlock::state_to_string(file_block->state_unsafe())
                     << " expiration_time=" << expiration_time << " sync=" << sync;
        return;
    }
    if (cell->file_block.get() != file_block.get()) {
        auto* cell_file_block = cell->file_block.get();
        LOG(WARNING)
                << "remove skipped because cache cell points to a different file block. hash="
                << hash.to_string() << " offset=" << offset
                << " size=" << file_block->range().size() << " type=" << cache_type_to_string(type)
                << " state=" << FileBlock::state_to_string(file_block->state_unsafe())
                << " expiration_time=" << expiration_time << " sync=" << sync << " cell_block_hash="
                << (cell_file_block ? cell_file_block->get_hash_value().to_string() : "<null>")
                << " cell_block_offset="
                << (cell_file_block ? std::to_string(cell_file_block->offset()) : "<null>")
                << " cell_block_size="
                << (cell_file_block ? std::to_string(cell_file_block->range().size()) : "<null>")
                << " cell_block_type="
                << (cell_file_block ? cache_type_to_string(cell_file_block->lru_queue_type())
                                    : "<null>")
                << " cell_block_state="
                << (cell_file_block ? FileBlock::state_to_string(cell_file_block->state_unsafe())
                                    : "<null>");
        return;
    }
    // No iterator means the block was already taken out of its queue by an earlier remove()
    // that could not erase the cell because the block was still downloading.
    if (cell->queue_iterator) {
        auto& queue = get_queue(file_block->lru_queue_type());
        queue.remove(*cell->queue_iterator, cache_lock);
        _lru_recorder->record_queue_event(file_block->lru_queue_type(), CacheLRULogType::REMOVE,
                                          cell->file_block->get_hash_value(),
                                          cell->file_block->offset(), cell->size());
    }
    VLOG_DEBUG << "Removing file block from cache. hash: " << hash.to_string()
               << ", offset: " << offset << ", size: " << file_block->range().size()
               << ", type: " << cache_type_to_string(type);

    const auto state = file_block->state_unlock(block_lock);
    if (state == FileBlock::State::DOWNLOADED) {
        *_queue_evict_size_metrics[file_cache_type_index(file_block->lru_queue_type())]
                << file_block->range().size();
        *_total_evict_size_metrics << file_block->range().size();
        FileCacheKey key;
        key.hash = hash;
        key.offset = offset;
        key.meta.lru_queue_type = type;
        key.meta.expiration_time = expiration_time;
        key.meta.tablet_id = tablet_id;
        key.meta.cache_class = file_block->cache_class();
        // The recorder travels with the pending entry, so the latency lands in this path's metric
        // even when GC or a replacement block's downloader is the one that runs the removal.
        _pending_storage_removes.mark(key, sync ? _storage_sync_remove_latency_us.get()
                                                : _storage_async_remove_latency_us.get());
        DeferredStorageRemoveScope* deferred_scope = DeferredStorageRemoveScope::current();
        // Every cache-lock holder that can reach here took the lock with SCOPED_CACHE_LOCK, which
        // opens the scope. A missing or foreign scope (another cache's lock is the innermost)
        // falls back to removing inline, as before.
        const bool can_defer = deferred_scope != nullptr && deferred_scope->owned_by(this);
        if (sync && can_defer) {
            // Runs once the cache lock is released, before the evicting caller continues, so
            // the space is still freed on the caller's own thread.
            //
            // Only the evicting caller waits for it: the block admitted by this eviction is
            // already visible, so another thread may download it while the evicted file is
            // still on disk. On a disk with no free space that write fails and the block is
            // just not cached.
            deferred_scope->add(key);
        } else if (sync) {
            run_storage_remove(hash, offset, /*wait_for_owner=*/true);
        } else {
            // the file will be deleted in the bottom half
            // so there will be a window that the file is not in the cache but still in the storage
            // but it's ok, because the rowset is stale already
            bool ret = _recycle_keys.enqueue(key);
            if (ret) [[likely]] {
                *_recycle_keys_length_recorder << _recycle_keys.size_approx();
            } else {
                // Marking again switches the recorder to the retry metric. If GC already claimed
                // the entry through a stale queue item for this position, the mark makes it run
                // the removal once more.
                _pending_storage_removes.mark(key, _storage_retry_sync_remove_latency_us.get());
                if (can_defer) {
                    // A full recycle queue must not bring the file I/O back under the cache
                    // lock: remove it on this thread once the lock is released instead.
                    LOG_WARNING(
                            "Failed to push recycle key to queue, remove it after the cache lock");
                    deferred_scope->add(key);
                } else {
                    LOG_WARNING("Failed to push recycle key to queue, do it synchronously");
                    run_storage_remove(hash, offset, /*wait_for_owner=*/false);
                }
            }
        }
    } else if (state == FileBlock::State::DOWNLOADING) {
        // The block is already out of its LRU queue, but the cell stays in _files until the
        // downloader is done with it. Forget the iterator: it points at a freed queue entry now,
        // and whoever finally erases this cell must not touch it again.
        cell->queue_iterator.reset();
        mark_cell_deleting(*cell, cache_lock);
        return;
    } else {
        *_evict_not_downloaded_size_metrics << file_block->range().size();
        *_evict_not_downloaded_num_metrics << 1;
    }
    _cur_cache_size -= file_block->range().size();
    remove_cached_tablet(file_block->tablet_id());
    auto it = _files.find(hash);
    if (it != _files.end()) {
        it->second.erase(file_block->offset());
        if (file_block->is_deleting()) {
            // The key leaves _deleting_blocks together with its cell.
            _deleting_blocks.erase(AccessKeyAndOffset(hash, offset));
        }
        if (it->second.empty()) {
            _files.erase(hash);
        }
    }
    *_num_removed_blocks << 1;
}

void BlockFileCache::run_storage_remove(const UInt128Wrapper& hash, size_t offset,
                                        bool wait_for_owner) const {
    PendingStorageRemoves::Removal removal;
    // wait_and_claim returns false once the entry is gone, i.e. after a competing owner finished
    // the removal; claim returns false right away while that owner is still running.
    auto claim = [&] {
        return wait_for_owner ? _pending_storage_removes.wait_and_claim(hash, offset, &removal)
                              : _pending_storage_removes.claim(hash, offset, &removal);
    };
    bool again = claim();
    while (again) {
        TEST_SYNC_POINT_CALLBACK("BlockFileCache::run_storage_remove", &removal.key);
        remove_claimed_storage(removal);
        again = _pending_storage_removes.finish(hash, offset) && claim();
    }
}

void BlockFileCache::drain_pending_storage_remove(const UInt128Wrapper& hash, size_t offset) const {
    PendingStorageRemoves::Removal removal;
    while (_pending_storage_removes.wait_and_claim(hash, offset, &removal)) {
        TEST_SYNC_POINT_CALLBACK("BlockFileCache::drain_pending_storage_remove", &removal.key);
        remove_claimed_storage(removal);
        _pending_storage_removes.finish(hash, offset);
    }
}

void BlockFileCache::remove_claimed_storage(const PendingStorageRemoves::Removal& removal) const {
    int64_t duration_ns = 0;
    Status st;
    {
        SCOPED_RAW_TIMER(&duration_ns);
        // The storage may throw besides returning a Status (e.g. std::filesystem::is_regular_file
        // in LocalFileSystem::delete_file_impl on an I/O error). An exception must not escape:
        // this runs from ~DeferredStorageRemoveScope (would terminate) and between claim and
        // finish() (would leave the position running forever). Treat it as a failed removal.
        try {
            st = _storage->remove(removal.key);
        } catch (const std::exception& e) {
            st = Status::InternalError("storage remove threw: {}", e.what());
        } catch (...) {
            st = Status::InternalError("storage remove threw a non-standard exception");
        }
    }
    *removal.latency_us << (duration_ns / 1000);
    if (!st.ok()) {
        LOG_WARNING("failed to remove file cache block, hash={} offset={}",
                    removal.key.hash.to_string(), removal.key.offset)
                .error(st);
    }
}

PendingStorageRemoves::Shard& PendingStorageRemoves::shard_of(const FileWriterMapKey& key) const {
    return _shards[FileWriterMapKeyHash {}(key) % kShardCount];
}

void PendingStorageRemoves::mark(const FileCacheKey& key, bvar::LatencyRecorder* latency_us) {
    DORIS_CHECK(latency_us != nullptr);
    FileWriterMapKey map_key {key.hash, key.offset};
    auto& shard = shard_of(map_key);
    std::lock_guard lock(shard.mtx);
    auto [it, inserted] = shard.entries.try_emplace(map_key);
    if (!inserted && it->second.running) {
        it->second.marked_while_running = true;
    }
    it->second.removal = {key, latency_us};
}

bool PendingStorageRemoves::claim(const UInt128Wrapper& hash, size_t offset, Removal* removal) {
    FileWriterMapKey map_key {hash, offset};
    auto& shard = shard_of(map_key);
    std::lock_guard lock(shard.mtx);
    auto it = shard.entries.find(map_key);
    if (it == shard.entries.end() || it->second.running) {
        return false;
    }
    it->second.running = true;
    *removal = it->second.removal;
    return true;
}

bool PendingStorageRemoves::wait_and_claim(const UInt128Wrapper& hash, size_t offset,
                                           Removal* removal) {
    FileWriterMapKey map_key {hash, offset};
    auto& shard = shard_of(map_key);
    std::unique_lock lock(shard.mtx);
    while (true) {
        auto it = shard.entries.find(map_key);
        if (it == shard.entries.end()) {
            return false;
        }
        if (!it->second.running) {
            it->second.running = true;
            *removal = it->second.removal;
            return true;
        }
        shard.cv.wait(lock);
    }
}

bool PendingStorageRemoves::finish(const UInt128Wrapper& hash, size_t offset) {
    FileWriterMapKey map_key {hash, offset};
    auto& shard = shard_of(map_key);
    bool again = false;
    {
        std::lock_guard lock(shard.mtx);
        auto it = shard.entries.find(map_key);
        DORIS_CHECK(it != shard.entries.end() && it->second.running);
        if (it->second.marked_while_running) {
            it->second.running = false;
            it->second.marked_while_running = false;
            again = true;
        } else {
            shard.entries.erase(it);
        }
    }
    shard.cv.notify_all();
    return again;
}

bool PendingStorageRemoves::contains(const UInt128Wrapper& hash, size_t offset) const {
    FileWriterMapKey map_key {hash, offset};
    auto& shard = shard_of(map_key);
    std::lock_guard lock(shard.mtx);
    return shard.entries.contains(map_key);
}

size_t PendingStorageRemoves::size() const {
    size_t total = 0;
    for (auto& shard : _shards) {
        std::lock_guard lock(shard.mtx);
        total += shard.entries.size();
    }
    return total;
}

namespace {
thread_local DeferredStorageRemoveScope* tls_deferred_storage_remove_scope = nullptr;
} // namespace

DeferredStorageRemoveScope::DeferredStorageRemoveScope(const BlockFileCache* cache)
        : _cache(cache), _prev(tls_deferred_storage_remove_scope) {
    tls_deferred_storage_remove_scope = this;
}

DeferredStorageRemoveScope::~DeferredStorageRemoveScope() {
    // Scopes nest on one thread; nothing under the cache lock may switch threads (bthreads do not
    // migrate while blocked on a std::mutex or in a syscall), so this scope is still innermost.
    DCHECK(tls_deferred_storage_remove_scope == this);
    tls_deferred_storage_remove_scope = _prev;
    for (const auto& key : _removals) {
        _cache->run_storage_remove(key.hash, key.offset, /*wait_for_owner=*/true);
    }
}

DeferredStorageRemoveScope* DeferredStorageRemoveScope::current() {
    return tls_deferred_storage_remove_scope;
}

size_t BlockFileCache::get_used_cache_size(FileCacheType cache_type) const {
    SCOPED_CACHE_LOCK(_mutex, this);
    return get_used_cache_size_unlocked(cache_type, cache_lock);
}

size_t BlockFileCache::get_used_cache_size_unlocked(FileCacheType cache_type,
                                                    std::lock_guard<std::mutex>& cache_lock) const {
    return get_queue(cache_type).get_capacity(cache_lock);
}

size_t BlockFileCache::get_available_cache_size(FileCacheType cache_type) const {
    SCOPED_CACHE_LOCK(_mutex, this);
    return get_available_cache_size_unlocked(cache_type, cache_lock);
}

size_t BlockFileCache::get_available_cache_size_unlocked(
        FileCacheType cache_type, std::lock_guard<std::mutex>& cache_lock) const {
    return get_queue(cache_type).get_max_element_size() -
           get_used_cache_size_unlocked(cache_type, cache_lock);
}

size_t BlockFileCache::get_file_blocks_num(FileCacheType cache_type) const {
    SCOPED_CACHE_LOCK(_mutex, this);
    return get_file_blocks_num_unlocked(cache_type, cache_lock);
}

size_t BlockFileCache::get_file_blocks_num_unlocked(FileCacheType cache_type,
                                                    std::lock_guard<std::mutex>& cache_lock) const {
    return get_queue(cache_type).get_elements_num(cache_lock);
}

FileBlockCell::FileBlockCell(FileBlockSPtr file_block, std::lock_guard<std::mutex>& cache_lock)
        : file_block(file_block) {
    file_block->cell = this;
    /**
     * Cell can be created with either DOWNLOADED or EMPTY file block's state.
     * File block acquires DOWNLOADING state and creates LRUQueue iterator on first
     * successful getOrSetDownaloder call.
     */

    switch (file_block->_download_state) {
    case FileBlock::State::DOWNLOADED:
    case FileBlock::State::EMPTY:
    case FileBlock::State::SKIP_CACHE: {
        break;
    }
    default:
        DCHECK(false) << "Can create cell with either EMPTY, DOWNLOADED, SKIP_CACHE state, got: "
                      << FileBlock::state_to_string(file_block->_download_state);
    }
    if (file_block->lru_queue_type() == FileCacheType::TTL) {
        update_atime();
    }
}

LRUQueue::Iterator LRUQueue::add(const UInt128Wrapper& hash, size_t offset, size_t size,
                                 std::lock_guard<std::mutex>& /* cache_lock */) {
    cache_size += size;
    auto iter = queue.insert(queue.end(), FileKeyAndOffset(hash, offset, size));
    map.insert(std::make_pair(std::make_pair(hash, offset), iter));
    return iter;
}

LRUQueue::Iterator LRUQueue::add_front(const UInt128Wrapper& hash, size_t offset, size_t size,
                                       std::lock_guard<std::mutex>& /* cache_lock */) {
    cache_size += size;
    auto iter = queue.insert(queue.begin(), FileKeyAndOffset(hash, offset, size));
    map.insert(std::make_pair(std::make_pair(hash, offset), iter));
    return iter;
}

bool LRUQueue::pop_front(std::lock_guard<std::mutex>& /* cache_lock */) {
    if (queue.empty()) {
        return false;
    }
    auto queue_it = queue.begin();
    skip_sweep_cursor(queue_it);
    cache_size -= queue_it->size;
    map.erase(std::make_pair(queue_it->hash, queue_it->offset));
    queue.erase(queue_it);
    return true;
}

void LRUQueue::move_to_end(Iterator queue_it, std::lock_guard<std::mutex>& /* cache_lock */) {
    // A hit on the tail leaves it in place. Advancing the cursor would skip it in the next batch.
    if (std::next(queue_it) == queue.end()) {
        return;
    }
    skip_sweep_cursor(queue_it);
    queue.splice(queue.end(), queue, queue_it);
}

void LRUQueue::resize(Iterator queue_it, size_t new_size,
                      std::lock_guard<std::mutex>& /* cache_lock */) {
    cache_size -= queue_it->size;
    queue_it->size = new_size;
    cache_size += new_size;
}
bool LRUQueue::contains(const UInt128Wrapper& hash, size_t offset,
                        std::lock_guard<std::mutex>& /* cache_lock */) const {
    return map.find(std::make_pair(hash, offset)) != map.end();
}

LRUQueue::Iterator LRUQueue::get(const UInt128Wrapper& hash, size_t offset,
                                 std::lock_guard<std::mutex>& /* cache_lock */) const {
    auto itr = map.find(std::make_pair(hash, offset));
    if (itr != map.end()) {
        return itr->second;
    }
    return std::list<FileKeyAndOffset>::iterator();
}

std::string LRUQueue::to_string(std::lock_guard<std::mutex>& /* cache_lock */) const {
    std::string result;
    for (const auto& [hash, offset, size] : queue) {
        if (!result.empty()) {
            result += ", ";
        }
        result += fmt::format("{}: [{}, {}]", hash.to_string(), offset, offset + size - 1);
    }
    return result;
}

size_t LRUQueue::levenshtein_distance_from(LRUQueue& base,
                                           std::lock_guard<std::mutex>& cache_lock) {
    std::list<FileKeyAndOffset> target_queue = this->queue;
    std::list<FileKeyAndOffset> base_queue = base.queue;
    std::vector<FileKeyAndOffset> vec1(target_queue.begin(), target_queue.end());
    std::vector<FileKeyAndOffset> vec2(base_queue.begin(), base_queue.end());

    size_t m = vec1.size();
    size_t n = vec2.size();

    // Create a 2D vector (matrix) to store the Levenshtein distances
    // dp[i][j] will hold the distance between the first i elements of vec1 and the first j elements of vec2
    std::vector<std::vector<size_t>> dp(m + 1, std::vector<size_t>(n + 1, 0));

    // Initialize the first row and column of the matrix
    // The distance between an empty list and a list of length k is k (all insertions or deletions)
    for (size_t i = 0; i <= m; ++i) {
        dp[i][0] = i;
    }
    for (size_t j = 0; j <= n; ++j) {
        dp[0][j] = j;
    }

    // Fill the matrix using dynamic programming
    for (size_t i = 1; i <= m; ++i) {
        for (size_t j = 1; j <= n; ++j) {
            // Check if the current elements of both vectors are equal
            size_t cost = (vec1[i - 1].hash == vec2[j - 1].hash &&
                           vec1[i - 1].offset == vec2[j - 1].offset)
                                  ? 0
                                  : 1;
            // Calculate the minimum cost of three possible operations:
            // 1. Insertion: dp[i][j-1] + 1
            // 2. Deletion: dp[i-1][j] + 1
            // 3. Substitution: dp[i-1][j-1] + cost (0 if elements are equal, 1 if not)
            dp[i][j] = std::min({dp[i - 1][j] + 1, dp[i][j - 1] + 1, dp[i - 1][j - 1] + cost});
        }
    }
    // The bottom-right cell of the matrix contains the Levenshtein distance
    return dp[m][n];
}

std::string BlockFileCache::dump_structure(const UInt128Wrapper& hash) {
    SCOPED_CACHE_LOCK(_mutex, this);
    return dump_structure_unlocked(hash, cache_lock);
}

std::string BlockFileCache::dump_structure_unlocked(const UInt128Wrapper& hash,
                                                    std::lock_guard<std::mutex>&) {
    std::stringstream result;
    auto it = _files.find(hash);
    if (it == _files.end()) {
        return std::string("");
    }
    const auto& cells_by_offset = it->second;

    for (const auto& [_, cell] : cells_by_offset) {
        result << cell.file_block->get_info_for_log() << " "
               << cache_type_to_string(cell.file_block->lru_queue_type()) << "\n";
    }

    return result.str();
}

std::string BlockFileCache::dump_single_cache_type(const UInt128Wrapper& hash, size_t offset) {
    SCOPED_CACHE_LOCK(_mutex, this);
    return dump_single_cache_type_unlocked(hash, offset, cache_lock);
}

std::string BlockFileCache::dump_single_cache_type_unlocked(const UInt128Wrapper& hash,
                                                            size_t offset,
                                                            std::lock_guard<std::mutex>&) {
    std::stringstream result;
    auto it = _files.find(hash);
    if (it == _files.end()) {
        return std::string("");
    }
    const auto& cells_by_offset = it->second;
    const auto& cell = cells_by_offset.find(offset);

    return cache_type_to_string(cell->second.file_block->lru_queue_type());
}

bool BlockFileCache::is_protected(const FileBlock& block, int64_t now) {
    return is_protected(block.tablet_id(), static_cast<int64_t>(block.expiration_time()), now);
}

bool BlockFileCache::is_protected(int64_t tablet_id, int64_t legacy_deadline, int64_t now) {
    bool legacy = false;
    const int64_t deadline = _policy_registry->protected_until(tablet_id, legacy_deadline, &legacy);
    if (deadline <= now) {
        return false;
    }
    if (legacy) {
        int64_t next = _next_legacy_deadline.load(std::memory_order_relaxed);
        while (deadline < next && !_next_legacy_deadline.compare_exchange_weak(
                                          next, deadline, std::memory_order_relaxed)) {
        }
    }
    return true;
}

FileCacheType BlockFileCache::queue_type_for(int64_t tablet_id, int64_t legacy_deadline,
                                             FileCacheType cache_class, int64_t now) {
    DCHECK(cache_class != FileCacheType::TTL);
    return is_protected(tablet_id, legacy_deadline, now) ? FileCacheType::TTL : cache_class;
}

void BlockFileCache::move_cell_to_queue(FileBlockCell& cell, FileCacheType new_type,
                                        std::lock_guard<std::mutex>& cache_lock) {
    auto& file_block = *cell.file_block;
    const FileCacheType old_type = file_block.lru_queue_type();
    DCHECK(old_type != new_type);
    // No iterator means remove() already took the block out of its queue while it was
    // downloading. The block is deleting, so keep it out of every queue.
    if (!cell.queue_iterator) {
        file_block._key.meta.lru_queue_type = new_type;
        return;
    }
    const auto& hash = file_block.get_hash_value();
    const auto offset = file_block.offset();
    const auto size = cell.size();
    get_queue(old_type).remove(*cell.queue_iterator, cache_lock);
    _lru_recorder->record_queue_event(old_type, CacheLRULogType::REMOVE, hash, offset, size);
    auto& queue = get_queue(new_type);
    if (new_type == FileCacheType::TTL) {
        cell.queue_iterator = queue.add_front(hash, offset, size, cache_lock);
        _lru_recorder->record_queue_event(new_type, CacheLRULogType::ADDTOFRONT, hash, offset,
                                          size);
    } else {
        // Append demoted blocks so a recently touched one cannot hide older eviction candidates.
        cell.queue_iterator = queue.add(hash, offset, size, cache_lock);
        _lru_recorder->record_queue_event(new_type, CacheLRULogType::ADD, hash, offset, size);
    }
    file_block._key.meta.lru_queue_type = new_type;
    *_ttl_relocated_blocks << 1;
}

void BlockFileCache::add_cached_tablet(int64_t tablet_id) {
    if (tablet_id > 0) {
        ++_cached_tablets[tablet_id];
    }
}

void BlockFileCache::remove_cached_tablet(int64_t tablet_id) {
    if (tablet_id > 0) {
        auto it = _cached_tablets.find(tablet_id);
        DCHECK(it != _cached_tablets.end());
        if (--it->second == 0) {
            _cached_tablets.erase(it);
        }
    }
}

void BlockFileCache::relocate_to_ttl_queue(const std::vector<FileBlockCell*>& cells,
                                           std::lock_guard<std::mutex>& cache_lock) {
    for (auto* cell : cells) {
        move_cell_to_queue(*cell, FileCacheType::TTL, cache_lock);
    }
}

void BlockFileCache::complete_loaded_cell(FileBlockCell& cell, int64_t tablet_id,
                                          FileCacheType cache_class, uint64_t legacy_deadline,
                                          std::lock_guard<std::mutex>& cache_lock) {
    auto& meta = cell.file_block->_key.meta;
    remove_cached_tablet(meta.tablet_id);
    add_cached_tablet(tablet_id);
    meta.tablet_id = tablet_id;
    meta.cache_class = cache_class_of(cache_class);
    meta.expiration_time = legacy_deadline;
    const FileCacheType queue_type = queue_type_for(
            tablet_id, static_cast<int64_t>(legacy_deadline), meta.cache_class, UnixSeconds());
    if (queue_type != meta.lru_queue_type) {
        move_cell_to_queue(cell, queue_type, cache_lock);
    }
}

void BlockFileCache::start_queue_sweeps(int64_t now) {
    auto& state = _queue_sweep;
    auto is_active = [&](FileCacheType type) { return state.active[file_cache_type_index(type)]; };
    const bool backstop_due = now - state.last_backstop_at >= kQueueSweepBackstopIntervalS;
    // A pass over the TTL queue picks up blocks whose tablet lost its TTL, or whose deadline
    // passed, since the previous pass started. A pass under way is never restarted; what
    // changes meanwhile starts the next one.
    if (!is_active(FileCacheType::TTL)) {
        const uint64_t lost_version = _policy_registry->protection_lost_version();
        if (backstop_due || lost_version != state.ttl_pass_lost_version ||
            _policy_registry->has_deadline_in(state.ttl_pass_started_at, now) ||
            _next_legacy_deadline.load(std::memory_order_relaxed) <= now) {
            state.active[file_cache_type_index(FileCacheType::TTL)] = true;
            // What the next pass is compared with.
            state.ttl_pass_lost_version = lost_version;
            state.ttl_pass_started_at = now;
            state.ttl_pass_legacy_bytes = 0;
            // The pass finds again those still ahead.
            _next_legacy_deadline.store(std::numeric_limits<int64_t>::max(),
                                        std::memory_order_relaxed);
        }
    }
    // A pass over the class queues picks up blocks whose tablet gained a TTL. The three queues
    // start together so that the version they record holds for all of them.
    constexpr std::array<FileCacheType, 3> class_types {FileCacheType::INDEX, FileCacheType::NORMAL,
                                                        FileCacheType::DISPOSABLE};
    if (std::none_of(class_types.begin(), class_types.end(), is_active)) {
        const uint64_t gained_version = _policy_registry->protection_gained_version();
        if (backstop_due || gained_version != state.class_pass_gained_version) {
            for (auto type : class_types) {
                state.active[file_cache_type_index(type)] = true;
            }
            state.class_pass_gained_version = gained_version;
        }
    }
    // The backstop counts as done once every queue has a pass; a queue still busy with an older
    // pass gets its own when that one ends.
    if (backstop_due &&
        std::all_of(state.active.begin(), state.active.end(), [](bool active) { return active; })) {
        state.last_backstop_at = now;
    }
}

size_t BlockFileCache::sweep_queue(FileCacheType type, size_t budget, int64_t now,
                                   std::lock_guard<std::mutex>& cache_lock) {
    auto& active = _queue_sweep.active[file_cache_type_index(type)];
    if (!active) {
        return 0;
    }
    auto& queue = get_queue(type);
    auto& pass_left = _queue_sweep.pass_left[file_cache_type_index(type)];
    if (!queue.sweep_cursor.has_value()) {
        // A pass walks at most as many blocks as the queue holds when it starts: blocks touched
        // or added meanwhile go to the hot end, and must not keep the pass from ending. A block
        // touched before the cursor reached it may be left for the next pass.
        queue.sweep_cursor = queue.begin();
        pass_left = queue.queue.size();
    }
    // The cursor lives on the queue, so the pass resumes there after the cache lock was released.
    auto& cursor = *queue.sweep_cursor;
    size_t walked = 0;
    for (; walked < budget && pass_left > 0 && cursor != queue.end(); ++walked, --pass_left) {
        // Advance before moving the entry out of its queue.
        const auto& entry = *cursor++;
        auto* cell = get_cell(entry.hash, entry.offset, cache_lock);
        DCHECK(cell != nullptr);
        const auto& block = *cell->file_block;
        // After TTL protection ends, return the block to its class queue.
        const FileCacheType want =
                is_protected(block, now) ? FileCacheType::TTL : block.cache_class();
        if (want != type) {
            move_cell_to_queue(*cell, want, cache_lock);
        } else if (type == FileCacheType::TTL && block.tablet_id() <= 0) {
            _queue_sweep.ttl_pass_legacy_bytes += cell->size();
        }
    }
    // The pass is over; start_queue_sweeps() decides whether another one is due.
    if (pass_left == 0 || queue.sweep_cursor == queue.end()) {
        queue.sweep_cursor.reset();
        active = false;
        if (type == FileCacheType::TTL) {
            _ttl_legacy_v2_protected_bytes->set_value(_queue_sweep.ttl_pass_legacy_bytes);
        }
    }
    return walked;
}

// How often a cache path tells the policy registry which tablets it holds blocks of.
constexpr int64_t kReportCachedTabletsIntervalS = 60;

void BlockFileCache::run_background_queue_sweep() {
    Thread::set_self_name("run_background_queue_sweep");
    while (!_close) {
        {
            std::unique_lock close_lock(_close_mtx);
            _close_cv.wait_for(close_lock, kQueueSweepInterval);
            if (_close) {
                break;
            }
        }
        const int64_t now = UnixSeconds();
        // Tells the registry which tablets this path holds blocks of, so that it fetches their
        // policies when they are unknown or stale. It never waits for a fetch. Also while loading,
        // so that the registry does not forget the policies of the tablets loaded so far.
        if (now - _queue_sweep.last_report_at >= kReportCachedTabletsIntervalS) {
            std::vector<int64_t> tablet_ids;
            {
                SCOPED_CACHE_LOCK(_mutex, this);
                tablet_ids.reserve(_cached_tablets.size());
                for (const auto& [tablet_id, _] : _cached_tablets) {
                    tablet_ids.push_back(tablet_id);
                }
            }
            _policy_registry->report_cached_tablets(tablet_ids);
            _queue_sweep.last_report_at = now;
        }
        // Blocks being loaded are put in the right queue as they are loaded.
        auto budget = static_cast<size_t>(config::file_cache_queue_sweep_batch_blocks);
        if (!_async_open_done || budget == 0) {
            continue;
        }
        start_queue_sweeps(now);
        // One budget for all queues bounds how long the cache lock is held. The TTL queue goes
        // first: blocks that lost protection there hold its quota, while a protected block left
        // in a class queue is moved by the first eviction scan that meets it.
        SCOPED_CACHE_LOCK(_mutex, this);
        for (auto type : {FileCacheType::TTL, FileCacheType::INDEX, FileCacheType::NORMAL,
                          FileCacheType::DISPOSABLE}) {
            budget -= sweep_queue(type, budget, now, cache_lock);
        }
    }
}

#ifdef BE_TEST
namespace {
// (space << 32 | inode) while a usage is simulated, kRealDiskUsage otherwise. One lock-free word
// rather than an optional behind a mutex: the monitor threads of caches that outlive main() (a
// factory a test leaves in ExecEnv, or a static one destroyed during exit) still read it while the
// process exits, after a static mutex may already have been destroyed.
constexpr int64_t kRealDiskUsage = -1;
std::atomic<int64_t> g_simulated_disk_usage {kRealDiskUsage};
} // namespace

void set_simulated_disk_usage(std::optional<std::pair<int, int>> usage) {
    if (!usage.has_value()) {
        g_simulated_disk_usage.store(kRealDiskUsage);
        return;
    }
    const auto [space, inode] = *usage;
    DORIS_CHECK(space >= 0 && space <= 100) << "simulated space usage " << space << "%";
    DORIS_CHECK(inode >= 0 && inode <= 100) << "simulated inode usage " << inode << "%";
    g_simulated_disk_usage.store((static_cast<int64_t>(space) << 32) | inode);
}

std::optional<std::pair<int, int>> simulated_disk_usage() {
    const int64_t packed = g_simulated_disk_usage.load();
    if (packed == kRealDiskUsage) {
        return std::nullopt;
    }
    return std::pair {static_cast<int>(packed >> 32), static_cast<int>(packed & 0xFFFFFFFF)};
}
#endif

// @brief: get a path's disk capacity used percent, inode used percent
// @param: path
// @param: percent.first disk used percent, percent.second inode used percent
int disk_used_percentage(const std::string& path, std::pair<int, int>* percent) {
    struct statfs stat;
    int ret = statfs(path.c_str(), &stat);
    if (ret != 0) {
        return ret;
    }
    // https://github.com/coreutils/coreutils/blob/master/src/df.c#L1195
    // v->used = stat.f_blocks - stat.f_bfree
    // nonroot_total = stat.f_blocks - stat.f_bfree + stat.f_bavail
    uintmax_t u100 = (stat.f_blocks - stat.f_bfree) * 100;
    uintmax_t nonroot_total = stat.f_blocks - stat.f_bfree + stat.f_bavail;
    int capacity_percentage = int(u100 / nonroot_total + (u100 % nonroot_total != 0));

    unsigned long long inode_free = stat.f_ffree;
    unsigned long long inode_total = stat.f_files;
    int inode_percentage = cast_set<int>(inode_free * 100 / inode_total);
    percent->first = capacity_percentage;
    percent->second = 100 - inode_percentage;
#ifdef BE_TEST
    // Without this a unit test would see how full the machine's disk is, and at 90% every cache
    // refuses new blocks (file_cache_disk_usage.h). The sync point below still overrides it.
    if (auto usage = simulated_disk_usage(); usage.has_value()) {
        *percent = *usage;
    }
#endif

    // Add sync point for testing
    TEST_SYNC_POINT_CALLBACK("BlockFileCache::disk_used_percentage:1", percent);

    return 0;
}

std::string BlockFileCache::reset_capacity(size_t new_capacity) {
    using namespace std::chrono;
    int64_t space_released = 0;
    size_t old_capacity = 0;
    std::stringstream ss;
    ss << "finish reset_capacity, path=" << _cache_base_path;
    auto adjust_start_time = steady_clock::time_point();
    {
        SCOPED_CACHE_LOCK(_mutex, this);
        if (new_capacity < _capacity && new_capacity < _cur_cache_size) {
            int64_t need_remove_size = _cur_cache_size - new_capacity;
            auto remove_blocks = [&](LRUQueue& queue) -> int64_t {
                int64_t queue_released = 0;
                std::vector<FileBlockCell*> to_evict;
                for (const auto& [entry_key, entry_offset, entry_size] : queue) {
                    if (need_remove_size <= 0) {
                        break;
                    }
                    need_remove_size -= entry_size;
                    space_released += entry_size;
                    queue_released += entry_size;
                    auto* cell = get_cell(entry_key, entry_offset, cache_lock);
                    if (!cell->releasable()) {
                        mark_cell_deleting(*cell, cache_lock);
                        continue;
                    }
                    to_evict.push_back(cell);
                }
                for (auto& cell : to_evict) {
                    FileBlockSPtr file_block = cell->file_block;
                    std::lock_guard block_lock(file_block->_mutex);
                    remove(file_block, cache_lock, block_lock);
                }
                return queue_released;
            };
            int64_t queue_released = remove_blocks(_disposable_queue);
            ss << " disposable_queue released " << queue_released;
            queue_released = remove_blocks(_normal_queue);
            ss << " normal_queue released " << queue_released;
            queue_released = remove_blocks(_index_queue);
            ss << " index_queue released " << queue_released;
            queue_released = remove_blocks(_ttl_queue);
            ss << " ttl_queue released " << queue_released;

            ss << " total_space_released=" << space_released;
        }
        old_capacity = _capacity;
        _capacity = new_capacity;
        _cache_capacity_metrics->set_value(_capacity);
    }
    auto use_time = duration_cast<milliseconds>(steady_clock::time_point() - adjust_start_time);
    LOG(INFO) << "Finish tag deleted block. path=" << _cache_base_path
              << " use_time=" << cast_set<int64_t>(use_time.count());
    ss << " old_capacity=" << old_capacity << " new_capacity=" << new_capacity;
    LOG(INFO) << ss.str();
    return ss.str();
}

void BlockFileCache::check_disk_resource_limit() {
    if (_storage->get_type() != FileCacheStorageType::DISK) {
        return;
    }

    std::pair<int, int> percent;
    int ret = disk_used_percentage(_cache_base_path, &percent);
    if (ret != 0) {
        LOG_ERROR("").tag("file cache path", _cache_base_path).tag("error", strerror(errno));
        return;
    }
    auto [space_percentage, inode_percentage] = percent;
    auto is_insufficient = [](const int& percentage) {
        return percentage >= config::file_cache_enter_disk_resource_limit_mode_percent;
    };
    DCHECK_GE(space_percentage, 0);
    DCHECK_LE(space_percentage, 100);
    DCHECK_GE(inode_percentage, 0);
    DCHECK_LE(inode_percentage, 100);
    // ATTN: due to that can be changed dynamically, set it to default value if it's invalid
    // FIXME: reject with config validator
    if (config::file_cache_enter_disk_resource_limit_mode_percent <
        config::file_cache_exit_disk_resource_limit_mode_percent) {
        LOG_WARNING("config error, set to default value")
                .tag("enter", config::file_cache_enter_disk_resource_limit_mode_percent)
                .tag("exit", config::file_cache_exit_disk_resource_limit_mode_percent);
        config::file_cache_enter_disk_resource_limit_mode_percent = 88;
        config::file_cache_exit_disk_resource_limit_mode_percent = 80;
    }
    bool previous_mode = _disk_resource_limit_mode.load();
    bool is_space_insufficient = is_insufficient(space_percentage);
    bool is_inode_insufficient = is_insufficient(inode_percentage);
    // Enter when either resource reaches the enter threshold, but exit only after both
    // resources fall below the exit threshold. Values in [exit, enter) preserve the previous
    // mode through _disk_resource_limit_mode.
    if (is_space_insufficient || is_inode_insufficient) {
        _disk_resource_limit_mode = true;
    } else if (_disk_resource_limit_mode &&
               (space_percentage < config::file_cache_exit_disk_resource_limit_mode_percent) &&
               (inode_percentage < config::file_cache_exit_disk_resource_limit_mode_percent)) {
        _disk_resource_limit_mode = false;
    }
    _disk_limit_mode_metrics->set_value(_disk_resource_limit_mode.load());
    if (previous_mode != _disk_resource_limit_mode.load()) {
        // add log for disk resource limit mode switching
        if (_disk_resource_limit_mode) {
            LOG(WARNING) << "Entering disk resource limit mode: file_cache=" << get_base_path()
                         << " space_percent=" << space_percentage
                         << " inode_percent=" << inode_percentage
                         << " is_space_insufficient=" << is_space_insufficient
                         << " is_inode_insufficient=" << is_inode_insufficient
                         << " enter threshold="
                         << config::file_cache_enter_disk_resource_limit_mode_percent;
        } else {
            LOG(INFO) << "Exiting disk resource limit mode: file_cache=" << get_base_path()
                      << " space_percent=" << space_percentage
                      << " inode_percent=" << inode_percentage << " exit threshold="
                      << config::file_cache_exit_disk_resource_limit_mode_percent;
        }
    } else if (_disk_resource_limit_mode) {
        // print log for disk resource limit mode running, but less frequently
        LOG_EVERY_N(WARNING, 10) << "file_cache=" << get_base_path()
                                 << " space_percent=" << space_percentage
                                 << " inode_percent=" << inode_percentage
                                 << " is_space_insufficient=" << is_space_insufficient
                                 << " is_inode_insufficient=" << is_inode_insufficient
                                 << " mode run in resource limit";
    }
}

void BlockFileCache::check_need_evict_cache_in_advance() {
    if (_storage->get_type() != FileCacheStorageType::DISK) {
        return;
    }

    std::pair<int, int> percent;
    int ret = disk_used_percentage(_cache_base_path, &percent);
    if (ret != 0) {
        LOG_ERROR("").tag("file cache path", _cache_base_path).tag("error", strerror(errno));
        return;
    }
    auto [space_percentage, inode_percentage] = percent;
    int size_percentage = static_cast<int>(_cur_cache_size * 100 / _capacity);
    auto is_insufficient = [](const int& percentage) {
        return percentage >= config::file_cache_enter_need_evict_cache_in_advance_percent;
    };
    DCHECK_GE(space_percentage, 0);
    DCHECK_LE(space_percentage, 100);
    DCHECK_GE(inode_percentage, 0);
    DCHECK_LE(inode_percentage, 100);
    // ATTN: due to that can be changed dynamically, set it to default value if it's invalid
    // FIXME: reject with config validator
    if (config::file_cache_enter_need_evict_cache_in_advance_percent <=
        config::file_cache_exit_need_evict_cache_in_advance_percent) {
        LOG_WARNING("config error, set to default value")
                .tag("enter", config::file_cache_enter_need_evict_cache_in_advance_percent)
                .tag("exit", config::file_cache_exit_need_evict_cache_in_advance_percent);
        config::file_cache_enter_need_evict_cache_in_advance_percent = 78;
        config::file_cache_exit_need_evict_cache_in_advance_percent = 75;
    }
    bool previous_mode = _need_evict_cache_in_advance.load();
    bool is_space_insufficient = is_insufficient(space_percentage);
    bool is_inode_insufficient = is_insufficient(inode_percentage);
    bool is_size_insufficient = is_insufficient(size_percentage);
    if (is_space_insufficient || is_inode_insufficient || is_size_insufficient) {
        _need_evict_cache_in_advance = true;
        _need_evict_cache_in_advance_metrics->set_value(1);
    } else if (_need_evict_cache_in_advance &&
               (space_percentage < config::file_cache_exit_need_evict_cache_in_advance_percent) &&
               (inode_percentage < config::file_cache_exit_need_evict_cache_in_advance_percent) &&
               (size_percentage < config::file_cache_exit_need_evict_cache_in_advance_percent)) {
        _need_evict_cache_in_advance = false;
        _need_evict_cache_in_advance_metrics->set_value(0);
    }
    if (previous_mode != _need_evict_cache_in_advance.load()) {
        // add log for evict cache in advance mode switching
        if (_need_evict_cache_in_advance) {
            LOG(WARNING) << "Entering evict cache in advance mode: "
                         << "file_cache=" << get_base_path()
                         << " space_percent=" << space_percentage
                         << " inode_percent=" << inode_percentage
                         << " size_percent=" << size_percentage
                         << " is_space_insufficient=" << is_space_insufficient
                         << " is_inode_insufficient=" << is_inode_insufficient
                         << " is_size_insufficient=" << is_size_insufficient << " enter threshold="
                         << config::file_cache_enter_need_evict_cache_in_advance_percent;
        } else {
            LOG(INFO) << "Exiting evict cache in advance mode: "
                      << "file_cache=" << get_base_path() << " space_percent=" << space_percentage
                      << " inode_percent=" << inode_percentage
                      << " size_percent=" << size_percentage << " exit threshold="
                      << config::file_cache_exit_need_evict_cache_in_advance_percent;
        }
    } else if (_need_evict_cache_in_advance) {
        // print log for evict cache in advance mode running, but less frequently
        LOG_EVERY_N(WARNING, 10) << "file_cache=" << get_base_path()
                                 << " space_percent=" << space_percentage
                                 << " inode_percent=" << inode_percentage
                                 << " size_percent=" << size_percentage
                                 << " is_space_insufficient=" << is_space_insufficient
                                 << " is_inode_insufficient=" << is_inode_insufficient
                                 << " is_size_insufficient=" << is_size_insufficient
                                 << " need evict cache in advance";
    }
}

void BlockFileCache::run_background_monitor() {
    Thread::set_self_name("run_background_monitor");
    while (true) {
        {
            std::lock_guard close_lock(_close_mtx);
            if (_close) {
                break;
            }
        }
        int64_t interval_ms = config::file_cache_background_monitor_interval_ms;
        TEST_SYNC_POINT_CALLBACK("BlockFileCache::set_sleep_time", &interval_ms, this);
        check_disk_resource_limit();
        if (config::enable_evict_file_cache_in_advance) {
            check_need_evict_cache_in_advance();
        } else {
            _need_evict_cache_in_advance = false;
            _need_evict_cache_in_advance_metrics->set_value(0);
        }

        {
            std::unique_lock close_lock(_close_mtx);
            // Shutdown can notify while the monitor checks disk usage. Test the flag
            // under the mutex before sleeping, as well as when the notification arrives.
            if (_close_cv.wait_for(close_lock, std::chrono::milliseconds(interval_ms),
                                   [this] { return _close; })) {
                break;
            }
        }
        // report
        {
            SCOPED_CACHE_LOCK(_mutex, this);
            _cur_cache_size_metrics->set_value(_cur_cache_size);
            _cur_ttl_cache_size_metrics->set_value(_cur_cache_size -
                                                   _index_queue.get_capacity(cache_lock) -
                                                   _normal_queue.get_capacity(cache_lock) -
                                                   _disposable_queue.get_capacity(cache_lock));
            _cur_ttl_cache_lru_queue_cache_size_metrics->set_value(
                    _ttl_queue.get_capacity(cache_lock));
            _cur_ttl_cache_lru_queue_element_count_metrics->set_value(
                    _ttl_queue.get_elements_num(cache_lock));
            _cur_normal_queue_cache_size_metrics->set_value(_normal_queue.get_capacity(cache_lock));
            _cur_normal_queue_element_count_metrics->set_value(
                    _normal_queue.get_elements_num(cache_lock));
            _cur_index_queue_cache_size_metrics->set_value(_index_queue.get_capacity(cache_lock));
            _cur_index_queue_element_count_metrics->set_value(
                    _index_queue.get_elements_num(cache_lock));
            _cur_disposable_queue_cache_size_metrics->set_value(
                    _disposable_queue.get_capacity(cache_lock));
            _cur_disposable_queue_element_count_metrics->set_value(
                    _disposable_queue.get_elements_num(cache_lock));

            // Update meta store write queue size if storage is FSFileCacheStorage
            if (_storage->get_type() == FileCacheStorageType::DISK) {
                auto* fs_storage = dynamic_cast<FSFileCacheStorage*>(_storage.get());
                if (fs_storage != nullptr) {
                    auto* meta_store = fs_storage->get_meta_store();
                    if (meta_store != nullptr) {
                        _meta_store_write_queue_size_metrics->set_value(
                                meta_store->get_write_queue_size());
                    }
                }
            }

            if (_num_read_blocks->get_value() > 0) {
                _hit_ratio->set_value((double)_num_hit_blocks->get_value() /
                                      (double)_num_read_blocks->get_value());
            }
            if (_num_read_blocks_5m && _num_read_blocks_5m->get_value() > 0) {
                _hit_ratio_5m->set_value((double)_num_hit_blocks_5m->get_value() /
                                         (double)_num_read_blocks_5m->get_value());
            }
            if (_num_read_blocks_1h && _num_read_blocks_1h->get_value() > 0) {
                _hit_ratio_1h->set_value((double)_num_hit_blocks_1h->get_value() /
                                         (double)_num_read_blocks_1h->get_value());
            }

            if (_no_warmup_num_read_blocks->get_value() > 0) {
                _no_warmup_hit_ratio->set_value((double)_no_warmup_num_hit_blocks->get_value() /
                                                (double)_no_warmup_num_read_blocks->get_value());
            }
            if (_no_warmup_num_read_blocks_5m && _no_warmup_num_read_blocks_5m->get_value() > 0) {
                _no_warmup_hit_ratio_5m->set_value(
                        (double)_no_warmup_num_hit_blocks_5m->get_value() /
                        (double)_no_warmup_num_read_blocks_5m->get_value());
            }
            if (_no_warmup_num_read_blocks_1h && _no_warmup_num_read_blocks_1h->get_value() > 0) {
                _no_warmup_hit_ratio_1h->set_value(
                        (double)_no_warmup_num_hit_blocks_1h->get_value() /
                        (double)_no_warmup_num_read_blocks_1h->get_value());
            }
        }
    }
}

void BlockFileCache::run_background_gc() {
    Thread::set_self_name("run_background_gc");
    FileCacheKey key;
    size_t batch_count = 0;
    while (true) {
        int64_t interval_ms = config::file_cache_background_gc_interval_ms;
        size_t batch_limit = config::file_cache_remove_block_qps_limit * interval_ms / 1000;
        {
            std::unique_lock close_lock(_close_mtx);
            if (_close_cv.wait_for(close_lock, std::chrono::milliseconds(interval_ms),
                                   [this] { return _close; })) {
                break;
            }
        }

        // Blocks that were busy when they were marked deleting, but are not referenced any
        // more, are only reclaimed here.
        recycle_deleting_blocks(batch_limit);

        while (batch_count < batch_limit && _recycle_keys.try_dequeue(key)) {
            run_storage_remove(key.hash, key.offset, /*wait_for_owner=*/false);
            batch_count++;
        }
        *_recycle_keys_length_recorder << _recycle_keys.size_approx();
        batch_count = 0;
    }
}

void BlockFileCache::run_background_evict_in_advance() {
    Thread::set_self_name("run_background_evict_in_advance");
    LOG(INFO) << "Starting background evict in advance thread";
    int64_t batch = 0;
    while (true) {
        {
            std::unique_lock close_lock(_close_mtx);
            if (_close_cv.wait_for(
                        close_lock,
                        std::chrono::milliseconds(config::file_cache_evict_in_advance_interval_ms),
                        [this] { return _close; })) {
                LOG(INFO) << "Background evict in advance thread exiting due to cache closing";
                break;
            }
        }
        batch = config::file_cache_evict_in_advance_batch_bytes;

        if (_need_evict_cache_in_advance &&
            _recycle_keys.size_approx() <
                    config::file_cache_evict_in_advance_recycle_keys_num_threshold) {
            int64_t duration_ns = 0;
            {
                SCOPED_CACHE_LOCK(_mutex, this);
                SCOPED_RAW_TIMER(&duration_ns);
                try_evict_in_advance(batch, cache_lock);
            }
            *_evict_in_advance_latency_us << (duration_ns / 1000);
        }
        TEST_SYNC_POINT_CALLBACK("BlockFileCache::run_background_evict_in_advance:round_finished",
                                 this);
    }
}

void BlockFileCache::run_background_block_lru_update() {
    Thread::set_self_name("run_background_block_lru_update");
    std::vector<FileBlockSPtr> batch;
    while (true) {
        int64_t interval_ms = config::file_cache_background_block_lru_update_interval_ms;
        size_t batch_limit =
                config::file_cache_background_block_lru_update_qps_limit * interval_ms / 1000;
        {
            std::unique_lock close_lock(_close_mtx);
            if (_close_cv.wait_for(close_lock, std::chrono::milliseconds(interval_ms),
                                   [this] { return _close; })) {
                break;
            }
        }

        batch.clear();
        batch.reserve(batch_limit);
        size_t drained = _need_update_lru_blocks.drain(batch_limit, &batch);
        if (drained == 0) {
            *_need_update_lru_blocks_length_recorder << _need_update_lru_blocks.size();
            continue;
        }
        *_need_update_lru_blocks_consume_metrics << drained;

        int64_t duration_ns = 0;
        {
            SCOPED_CACHE_LOCK(_mutex, this);
            SCOPED_RAW_TIMER(&duration_ns);
            for (auto& block : batch) {
                update_block_lru(block, cache_lock);
            }
        }
        // Drop the references now instead of at the top of the next round: holding them across
        // the sleep would keep every block in this batch looking busy for a whole interval.
        batch.clear();
        *_update_lru_blocks_latency_us << (duration_ns / 1000);
        *_need_update_lru_blocks_length_recorder << _need_update_lru_blocks.size();
    }
}

std::vector<std::tuple<size_t, size_t, FileCacheType, uint64_t>>
BlockFileCache::get_hot_blocks_meta(const UInt128Wrapper& hash) const {
    const int64_t cur_time = steady_clock_seconds();
    SCOPED_CACHE_LOCK(_mutex, this);
    std::vector<std::tuple<size_t, size_t, FileCacheType, uint64_t>> blocks_meta;
    if (auto iter = _files.find(hash); iter != _files.end()) {
        for (const auto& [offset, cell] : iter->second) {
            const auto& block = *cell.file_block;
            const auto queue = block.lru_queue_type();
            if (queue == FileCacheType::DISPOSABLE ||
                (queue != FileCacheType::TTL &&
                 (cell.atime == 0 ||
                  cur_time - cell.atime >= get_queue(queue).get_hot_data_interval()))) {
                continue;
            }
            // The warmup protocol has no DISPOSABLE type. Such a block is exported only from TTL.
            const auto cache_class = block.cache_class();
            const auto warmup_type =
                    cache_class == FileCacheType::DISPOSABLE ? FileCacheType::TTL : cache_class;
            blocks_meta.emplace_back(offset, cell.size(), warmup_type, block.expiration_time());
        }
    }
    return blocks_meta;
}

bool BlockFileCache::try_reserve_during_async_load(size_t size,
                                                   std::lock_guard<std::mutex>& cache_lock) {
    size_t removed_size = 0;
    std::vector<FileBlockCell*> to_evict;
    std::vector<FileBlockCell*> to_relocate;
    const int64_t now = UnixSeconds();
    for (auto type : {FileCacheType::DISPOSABLE, FileCacheType::NORMAL, FileCacheType::INDEX}) {
        size_t skipped = 0;
        for (const auto& [entry_key, entry_offset, entry_size] : get_queue(type)) {
            if (!_disk_resource_limit_mode || removed_size >= size) {
                break;
            }
            auto* cell = get_cell(entry_key, entry_offset, cache_lock);

            DCHECK(cell) << "Cache became inconsistent. UInt128Wrapper: " << entry_key.to_string()
                         << ", offset: " << entry_offset;

            size_t cell_size = cell->size();
            DCHECK(entry_size == cell_size);

            if (try_collect_evict_candidate(*cell, now, to_evict, to_relocate)) {
                removed_size += cell_size;
            } else if (skip_evict_candidate(skipped)) {
                break;
            }
        }
        *_evict_skipped_blocks << skipped;
    }
    relocate_to_ttl_queue(to_relocate, cache_lock);
    std::string reason = "async load";
    remove_file_blocks(to_evict, cache_lock, true, reason);

    return !_disk_resource_limit_mode || removed_size >= size;
}

void BlockFileCache::clear_need_update_lru_blocks() {
    _need_update_lru_blocks.clear();
    *_need_update_lru_blocks_length_recorder << _need_update_lru_blocks.size();
}

std::map<size_t, FileBlockSPtr> BlockFileCache::get_blocks_by_key(const UInt128Wrapper& hash) {
    std::map<size_t, FileBlockSPtr> offset_to_block;
    SCOPED_CACHE_LOCK(_mutex, this);
    if (_files.contains(hash)) {
        for (auto& [offset, cell] : _files[hash]) {
            if (cell.file_block->state() == FileBlock::State::DOWNLOADED) {
                offset_to_block.emplace(offset, cell.file_block);
            }
        }
    }
    return offset_to_block;
}

void BlockFileCache::update_ttl_atime(const UInt128Wrapper& hash) {
    SCOPED_CACHE_LOCK(_mutex, this);
    if (auto iter = _files.find(hash); iter != _files.end()) {
        for (auto& [_, cell] : iter->second) {
            cell.update_atime();
        }
    };
}

void BlockFileCache::run_background_lru_log_replay() {
    Thread::set_self_name("run_background_lru_log_replay");
    while (true) {
        int64_t interval_ms = config::file_cache_background_lru_log_replay_interval_ms;
        {
            std::unique_lock close_lock(_close_mtx);
            if (_close_cv.wait_for(close_lock, std::chrono::milliseconds(interval_ms),
                                   [this] { return _close; })) {
                break;
            }
        }

        replay_lru_logs_once();
    }
}

size_t BlockFileCache::replay_lru_logs_once() {
    size_t replayed = 0;
    for (FileCacheType type : LRU_LOG_REPLAY_TYPES) {
        replayed += _lru_recorder->replay_queue_event(type);
    }

    if (replayed == 0) {
        *_lru_recorder_log_replay_idle_metrics << 1;
    }

    if (config::enable_evaluate_shadow_queue_diff) {
        SCOPED_CACHE_LOCK(_mutex, this);
        _lru_recorder->evaluate_queue_diff(_ttl_queue, "ttl", cache_lock);
        _lru_recorder->evaluate_queue_diff(_index_queue, "index", cache_lock);
        _lru_recorder->evaluate_queue_diff(_normal_queue, "normal", cache_lock);
        _lru_recorder->evaluate_queue_diff(_disposable_queue, "disposable", cache_lock);
    }
    return replayed;
}

void BlockFileCache::dump_lru_queues(bool force) {
    std::unique_lock dump_lock(_dump_lru_queues_mtx);
    if (config::file_cache_background_lru_dump_tail_record_num > 0 &&
        !ExecEnv::GetInstance()->get_is_upgrading()) {
        _lru_dumper->dump_queue("disposable", force);
        _lru_dumper->dump_queue("normal", force);
        _lru_dumper->dump_queue("index", force);
        _lru_dumper->dump_queue("ttl", force);
        _lru_dumper->set_first_dump_done();
    }
}

void BlockFileCache::run_background_lru_dump() {
    Thread::set_self_name("run_background_lru_dump");
    while (true) {
        int64_t interval_ms = config::file_cache_background_lru_dump_interval_ms;
        {
            std::unique_lock close_lock(_close_mtx);
            if (_close_cv.wait_for(close_lock, std::chrono::milliseconds(interval_ms),
                                   [this] { return _close; })) {
                break;
            }
        }
        dump_lru_queues(false);
    }
}

void BlockFileCache::restore_lru_queues_from_disk(std::lock_guard<std::mutex>& cache_lock) {
    // keep this order coz may be duplicated in different queue, we use the first appearence
    _lru_dumper->restore_queue(_ttl_queue, "ttl", cache_lock);
    _lru_dumper->restore_queue(_index_queue, "index", cache_lock);
    _lru_dumper->restore_queue(_normal_queue, "normal", cache_lock);
    _lru_dumper->restore_queue(_disposable_queue, "disposable", cache_lock);
}

std::map<std::string, double> BlockFileCache::get_stats() {
    std::map<std::string, double> stats;
    stats["hits_ratio"] = (double)_hit_ratio->get_value();
    stats["hits_ratio_5m"] = (double)_hit_ratio_5m->get_value();
    stats["hits_ratio_1h"] = (double)_hit_ratio_1h->get_value();

    stats["index_queue_max_size"] = (double)_index_queue.get_max_size();
    stats["index_queue_curr_size"] = (double)_cur_index_queue_cache_size_metrics->get_value();
    stats["index_queue_max_elements"] = (double)_index_queue.get_max_element_size();
    stats["index_queue_curr_elements"] =
            (double)_cur_index_queue_element_count_metrics->get_value();

    stats["ttl_queue_max_size"] = (double)_ttl_queue.get_max_size();
    stats["ttl_queue_curr_size"] = (double)_cur_ttl_cache_lru_queue_cache_size_metrics->get_value();
    stats["ttl_queue_max_elements"] = (double)_ttl_queue.get_max_element_size();
    stats["ttl_queue_curr_elements"] =
            (double)_cur_ttl_cache_lru_queue_element_count_metrics->get_value();

    stats["normal_queue_max_size"] = (double)_normal_queue.get_max_size();
    stats["normal_queue_curr_size"] = (double)_cur_normal_queue_cache_size_metrics->get_value();
    stats["normal_queue_max_elements"] = (double)_normal_queue.get_max_element_size();
    stats["normal_queue_curr_elements"] =
            (double)_cur_normal_queue_element_count_metrics->get_value();

    stats["disposable_queue_max_size"] = (double)_disposable_queue.get_max_size();
    stats["disposable_queue_curr_size"] =
            (double)_cur_disposable_queue_cache_size_metrics->get_value();
    stats["disposable_queue_max_elements"] = (double)_disposable_queue.get_max_element_size();
    stats["disposable_queue_curr_elements"] =
            (double)_cur_disposable_queue_element_count_metrics->get_value();

    stats["lru_recorder_index_shadow_queue_curr_elements"] =
            (double)_lru_recorder_shadow_queue_element_count_metrics[FileCacheType::INDEX]
                    ->get_value();
    stats["lru_recorder_ttl_shadow_queue_curr_elements"] =
            (double)_lru_recorder_shadow_queue_element_count_metrics[FileCacheType::TTL]
                    ->get_value();
    stats["lru_recorder_normal_shadow_queue_curr_elements"] =
            (double)_lru_recorder_shadow_queue_element_count_metrics[FileCacheType::NORMAL]
                    ->get_value();
    stats["lru_recorder_disposable_shadow_queue_curr_elements"] =
            (double)_lru_recorder_shadow_queue_element_count_metrics[FileCacheType::DISPOSABLE]
                    ->get_value();

    stats["need_evict_cache_in_advance"] = (double)_need_evict_cache_in_advance.load();
    stats["disk_resource_limit_mode"] = (double)_disk_resource_limit_mode.load();

    stats["total_removed_counts"] = (double)_num_removed_blocks->get_value();
    stats["total_hit_counts"] = (double)_num_hit_blocks->get_value();
    stats["total_read_counts"] = (double)_num_read_blocks->get_value();

    stats["total_read_size"] = (double)_total_read_size_metrics->get_value();
    stats["total_hit_size"] = (double)_total_hit_size_metrics->get_value();
    stats["total_removed_size"] = (double)_total_evict_size_metrics->get_value();
    stats["evict_not_downloaded_size"] = (double)_evict_not_downloaded_size_metrics->get_value();
    stats["evict_not_downloaded_num"] = (double)_evict_not_downloaded_num_metrics->get_value();

    return stats;
}

// for be UTs
std::map<std::string, double> BlockFileCache::get_stats_unsafe() {
    std::map<std::string, double> stats;
    stats["hits_ratio"] = (double)_hit_ratio->get_value();
    stats["hits_ratio_5m"] = (double)_hit_ratio_5m->get_value();
    stats["hits_ratio_1h"] = (double)_hit_ratio_1h->get_value();

    stats["index_queue_max_size"] = (double)_index_queue.get_max_size();
    stats["index_queue_curr_size"] = (double)_index_queue.get_capacity_unsafe();
    stats["index_queue_max_elements"] = (double)_index_queue.get_max_element_size();
    stats["index_queue_curr_elements"] = (double)_index_queue.get_elements_num_unsafe();

    stats["ttl_queue_max_size"] = (double)_ttl_queue.get_max_size();
    stats["ttl_queue_curr_size"] = (double)_ttl_queue.get_capacity_unsafe();
    stats["ttl_queue_max_elements"] = (double)_ttl_queue.get_max_element_size();
    stats["ttl_queue_curr_elements"] = (double)_ttl_queue.get_elements_num_unsafe();

    stats["normal_queue_max_size"] = (double)_normal_queue.get_max_size();
    stats["normal_queue_curr_size"] = (double)_normal_queue.get_capacity_unsafe();
    stats["normal_queue_max_elements"] = (double)_normal_queue.get_max_element_size();
    stats["normal_queue_curr_elements"] = (double)_normal_queue.get_elements_num_unsafe();

    stats["disposable_queue_max_size"] = (double)_disposable_queue.get_max_size();
    stats["disposable_queue_curr_size"] = (double)_disposable_queue.get_capacity_unsafe();
    stats["disposable_queue_max_elements"] = (double)_disposable_queue.get_max_element_size();
    stats["disposable_queue_curr_elements"] = (double)_disposable_queue.get_elements_num_unsafe();
    stats["lru_recorder_index_shadow_queue_curr_elements"] =
            (double)_lru_recorder_shadow_queue_element_count_metrics[FileCacheType::INDEX]
                    ->get_value();
    stats["lru_recorder_ttl_shadow_queue_curr_elements"] =
            (double)_lru_recorder_shadow_queue_element_count_metrics[FileCacheType::TTL]
                    ->get_value();
    stats["lru_recorder_normal_shadow_queue_curr_elements"] =
            (double)_lru_recorder_shadow_queue_element_count_metrics[FileCacheType::NORMAL]
                    ->get_value();
    stats["lru_recorder_disposable_shadow_queue_curr_elements"] =
            (double)_lru_recorder_shadow_queue_element_count_metrics[FileCacheType::DISPOSABLE]
                    ->get_value();

    stats["need_evict_cache_in_advance"] = (double)_need_evict_cache_in_advance.load();
    stats["disk_resource_limit_mode"] = (double)_disk_resource_limit_mode.load();

    stats["total_removed_counts"] = (double)_num_removed_blocks->get_value();
    stats["total_hit_counts"] = (double)_num_hit_blocks->get_value();
    stats["total_read_counts"] = (double)_num_read_blocks->get_value();

    stats["total_read_size"] = (double)_total_read_size_metrics->get_value();
    stats["total_hit_size"] = (double)_total_hit_size_metrics->get_value();
    stats["total_removed_size"] = (double)_total_evict_size_metrics->get_value();
    stats["evict_not_downloaded_size"] = (double)_evict_not_downloaded_size_metrics->get_value();
    stats["evict_not_downloaded_num"] = (double)_evict_not_downloaded_num_metrics->get_value();

    return stats;
}

template void BlockFileCache::remove(FileBlockSPtr file_block,
                                     std::lock_guard<std::mutex>& cache_lock,
                                     std::lock_guard<std::mutex>& block_lock, bool sync);

Status BlockFileCache::report_file_cache_inconsistency(std::vector<std::string>& results) {
    InconsistencyContext inconsistency_context;
    RETURN_IF_ERROR(check_file_cache_consistency(inconsistency_context));
    auto n = inconsistency_context.types.size();
    results.reserve(n);
    for (size_t i = 0; i < n; i++) {
        std::string result;
        result += "File cache info in manager:\n";
        result += inconsistency_context.infos_in_manager[i].to_string();
        result += "File cache info in storage:\n";
        result += inconsistency_context.infos_in_storage[i].to_string();
        result += inconsistency_context.types[i].to_string();
        result += "\n";
        results.push_back(std::move(result));
    }
    return Status::OK();
}

Status BlockFileCache::check_file_cache_consistency(InconsistencyContext& inconsistency_context) {
    std::lock_guard<std::mutex> cache_lock(_mutex);
    std::vector<FileCacheInfo> infos_in_storage;
    RETURN_IF_ERROR(_storage->get_file_cache_infos(infos_in_storage, cache_lock));
    std::unordered_set<AccessKeyAndOffset, KeyAndOffsetHash> confirmed_blocks;
    for (const auto& info_in_storage : infos_in_storage) {
        confirmed_blocks.insert({info_in_storage.hash, info_in_storage.offset});
        auto* cell = get_cell(info_in_storage.hash, info_in_storage.offset, cache_lock);
        if (cell == nullptr || cell->file_block == nullptr) {
            inconsistency_context.infos_in_manager.emplace_back();
            inconsistency_context.infos_in_storage.push_back(info_in_storage);
            inconsistency_context.types.emplace_back(InconsistencyType::NOT_LOADED);
            continue;
        }
        FileCacheInfo info_in_manager {
                .hash = info_in_storage.hash,
                .expiration_time = cell->file_block->expiration_time(),
                .size = cell->size(),
                .offset = info_in_storage.offset,
                .is_tmp = cell->file_block->state() == FileBlock::State::DOWNLOADING,
                // Compare the block class recorded on disk.
                .cache_type = cell->file_block->cache_class()};
        InconsistencyType inconsistent_type;
        if (info_in_storage.is_tmp != info_in_manager.is_tmp) {
            inconsistent_type |= InconsistencyType::TMP_FILE_EXPECT_DOWNLOADING_STATE;
        }
        size_t expected_size =
                info_in_manager.is_tmp ? cell->dowloading_size() : info_in_manager.size;
        if (info_in_storage.size != expected_size) {
            inconsistent_type |= InconsistencyType::SIZE_INCONSISTENT;
        }
        // Only if it is not a tmp file need we check the cache type.
        if ((inconsistent_type & InconsistencyType::TMP_FILE_EXPECT_DOWNLOADING_STATE) == 0 &&
            cache_class_of(info_in_storage.cache_type) != info_in_manager.cache_type) {
            inconsistent_type |= InconsistencyType::CACHE_TYPE_INCONSISTENT;
        }
        if (info_in_storage.expiration_time != info_in_manager.expiration_time) {
            inconsistent_type |= InconsistencyType::EXPIRATION_TIME_INCONSISTENT;
        }
        if (inconsistent_type != InconsistencyType::NONE) {
            inconsistency_context.infos_in_manager.push_back(info_in_manager);
            inconsistency_context.infos_in_storage.push_back(info_in_storage);
            inconsistency_context.types.push_back(inconsistent_type);
        }
    }

    for (const auto& [hash, offset_to_cell] : _files) {
        for (const auto& [offset, cell] : offset_to_cell) {
            if (confirmed_blocks.contains({hash, offset})) {
                continue;
            }
            const auto& block = cell.file_block;
            inconsistency_context.infos_in_manager.emplace_back(
                    hash, block->expiration_time(), cell.size(), offset,
                    cell.file_block->state() == FileBlock::State::DOWNLOADING,
                    block->cache_class());
            inconsistency_context.infos_in_storage.emplace_back();
            inconsistency_context.types.emplace_back(InconsistencyType::MISSING_IN_STORAGE);
        }
    }
    return Status::OK();
}

} // namespace doris::io
