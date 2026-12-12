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

#include "storage/segment/segment_loader.h"

#include <butil/time.h>

#include "common/config.h"
#include "common/status.h"
#include "cpp/sync_point.h"
#include "storage/olap_define.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset_meta.h"
#include "util/stopwatch.hpp"

namespace doris {

SegmentLoader* SegmentLoader::instance() {
    return ExecEnv::GetInstance()->segment_loader();
}

bool SegmentCache::lookup(const SegmentCache::CacheKey& key, SegmentCacheHandle* handle) {
    auto* lru_handle = LRUCachePolicy::lookup(key.encode());
    if (lru_handle == nullptr) {
        return false;
    }
    handle->push_segment(this, lru_handle);
    return true;
}

void SegmentCache::insert(const SegmentCache::CacheKey& key, SegmentCache::CacheValue& value,
                          SegmentCacheHandle* handle) {
    // Keep the cache weakly referenced: the cache owns the segment. The CacheValue address
    // identifies the entry, and the raw segment pointer is only compared while its own
    // initialization invokes the callback.
    value.segment->set_cache_charge_callback(
            [cache = std::weak_ptr<Cache>(_cache), encoded_key = key.encode(),
             cached_value = &value,
             segment = value.segment.get()](size_t charge, size_t meta_tracking_delta) {
                auto owner = cache.lock();
                if (!owner) {
                    return; // The Segment may outlive the cache during shutdown.
                }
                // Never lookup() here: this charge is a maintenance update, not a read. lookup()
                // would count a hit/miss on every lazy initialization (a cold read of an admitted
                // segment would report two requests) and would move the key to the front of the
                // LRU-K visits list, delaying admission of the segments actually requested.
                owner->update_charge_if_resident(encoded_key, cached_value, charge);
                // Metadata materialized after insert (every segment in the cache) is now
                // resident, so charge it to this value's trackers: exceed_prune_limit() reads
                // mem_consumption() and the memory profile attributes cached bytes via
                // value_mem_consumption(). The value destructor releases the grown amount. PK
                // pages pass 0 here; they are tracked by PKIndexPageCache and must not enter the
                // cache value trackers. Reaching this line means the entry still holds this
                // value, because the segment has a single CacheValue and the resident entry is
                // identified by its address.
                cached_value->add_tracking_bytes(meta_tracking_delta);
            });
    auto* lru_handle =
            LRUCachePolicy::insert(key.encode(), &value, value.segment->cache_charge(),
                                   value.segment->meta_mem_usage(), CachePriority::NORMAL);
    handle->push_segment(this, lru_handle);
}

void SegmentCache::erase(const SegmentCache::CacheKey& key) {
    LRUCachePolicy::erase(key.encode());
}

Status SegmentLoader::load_segment(const BetaRowsetSharedPtr& rowset, RowsetSegmentRef seg,
                                   SegmentCacheHandle* cache_handle, bool use_cache,
                                   bool need_load_pk_index_and_bf,
                                   OlapReaderStatistics* index_load_stats,
                                   const io::IOContext* io_ctx) {
    auto start = MonotonicMicros();
    SegmentCache::CacheKey cache_key(rowset->rowset_id(), seg.id);
    if (_segment_cache->lookup(cache_key, cache_handle)) {
        // Has to check the segment status here, because the segment in cache may has something wrong during
        // load index or create column reader.
        // Not merge this if logic with previous to make the logic more clear.
        if (cache_handle->pop_unhealthy_segment() == nullptr) {
            if (index_load_stats != nullptr) {
                index_load_stats->rowset_reader_load_segments_timer_ns +=
                        (MonotonicMicros() - start) * 1000;
            }
            return Status::OK();
        }
    }
    // If the segment is not healthy, then will create a new segment and will replace the unhealthy one in SegmentCache.
    segment_v2::SegmentSharedPtr segment;
    RETURN_IF_ERROR(rowset->load_segment(seg, index_load_stats, &segment, io_ctx));
    if (need_load_pk_index_and_bf) {
        RETURN_IF_ERROR(segment->load_pk_index_and_bf(index_load_stats, io_ctx));
    }
    if (use_cache && !config::disable_segment_cache) {
        // memory of SegmentCache::CacheValue will be handled by SegmentCache
        auto* cache_value = new SegmentCache::CacheValue(segment);
        _cache_mem_usage += segment->meta_mem_usage();
        _segment_cache->insert(cache_key, *cache_value, cache_handle);
    } else {
        cache_handle->push_segment(std::move(segment));
    }
    if (index_load_stats != nullptr) {
        index_load_stats->rowset_reader_load_segments_timer_ns +=
                (MonotonicMicros() - start) * 1000;
    }

    return Status::OK();
}

Status SegmentLoader::load_segments(const BetaRowsetSharedPtr& rowset,
                                    SegmentCacheHandle* cache_handle, bool use_cache,
                                    bool need_load_pk_index_and_bf,
                                    OlapReaderStatistics* index_load_stats,
                                    const io::IOContext* io_ctx) {
    TEST_SYNC_POINT_CALLBACK("SegmentLoader::load_segments", rowset.get());
    if (cache_handle->is_inited()) {
        return Status::OK();
    }
    for (auto seg : rowset->segments()) {
        RETURN_IF_ERROR(load_segment(rowset, seg.ref(), cache_handle, use_cache,
                                     need_load_pk_index_and_bf, index_load_stats, io_ctx));
    }
    cache_handle->set_inited();
    return Status::OK();
}

void SegmentLoader::erase_segment(const SegmentCache::CacheKey& key) {
    _segment_cache->erase(key);
}

void SegmentLoader::erase_segments(const RowsetMeta& rowset_meta) {
    for (auto seg : rowset_meta.segments()) {
        erase_segment(SegmentCache::CacheKey(rowset_meta.rowset_id(), seg.id()));
    }
}

} // namespace doris
