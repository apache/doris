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
#include "runtime/cache/result_cache.h"

#include <gen_cpp/internal_service.pb.h>
#include <glog/logging.h>

#include <algorithm>
#include <iostream>
#include <list>
#include <utility>

#include "common/metrics/doris_metrics.h"
#include "cpp/sync_point.h"
#include "runtime/cache/cache_utils.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "storage/olap_define.h"

namespace doris {

/**
* Remove the tail node of link
*/
ResultNode* ResultNodeList::pop() {
    remove(_head);
    return _head;
}

void ResultNodeList::remove(ResultNode* node) {
    if (!node) return;
    if (node == _head) _head = node->get_next();
    if (node == _tail) _tail = node->get_prev();
    node->unlink();
    _node_count--;
}

void ResultNodeList::push_back(ResultNode* node) {
    if (!node) return;
    if (!_head) _head = node;
    node->append(_tail);
    _tail = node;
    _node_count++;
}

void ResultNodeList::move_tail(ResultNode* node) {
    if (!node || node == _tail) return;
    if (!_head)
        _head = node;
    else if (node == _head)
        _head = node->get_next();
    node->unlink();
    node->append(_tail);
    _tail = node;
}

void ResultNodeList::delete_node(ResultNode** node) {
    (*node)->clear();
    SAFE_DELETE(*node);
}

void ResultNodeList::clear() {
    LOG(INFO) << "clear result node list.";
    while (_head) {
        ResultNode* tmp_node = _head->get_next();
        _head->clear();
        SAFE_DELETE(_head);
        _head = tmp_node;
    }
    _tail = nullptr;
    _node_count = 0;
}

ResultCache::ResultCache(int32_t max_size, int32_t elasticity_size)
        : _mem_tracker(
                  MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::CACHE, "ResultCache")),
          _max_size(static_cast<size_t>(max_size) * 1024 * 1024),
          _elasticity_size(static_cast<size_t>(elasticity_size) * 1024 * 1024) {}

ResultCache::~ResultCache() {
    _node_list.clear();
    _node_map.clear();
    _mem_tracker->set_consumption(0);
}

static size_t cache_entry_size(const ResultNode& node) {
    // libc++ stores a hash in each node. libstdc++ also caches it for the
    // potentially throwing std::hash<UniqueId>.
    return node.get_memory_size() + sizeof(ResultNodeMap::value_type) + sizeof(void*) +
           sizeof(size_t);
}

size_t ResultCache::get_cache_size() const {
    // A default-constructed map may expose a single inline bucket. On removing
    // the last key we release any allocated bucket array.
    return _entry_bytes + (_node_map.empty() ? 0 : _node_map.bucket_count() * sizeof(void*));
}

void ResultCache::update(const PUpdateCacheRequest* request, PCacheResponse* response) {
    const UniqueId sql_key = request->sql_key();
    LOG(INFO) << "update cache, sql key:" << sql_key;

    CacheWriteLock write_lock(_cache_mtx);
    auto it = _node_map.find(sql_key);
    ResultNode* resident = it == _node_map.end() ? nullptr : it->second;
    const size_t old_bytes = resident ? cache_entry_size(*resident) : 0;
    const size_t old_partitions = resident ? resident->get_partition_count() : 0;

    // Partition writes merge in place. Stage a whole SQL result separately so
    // skipping an oversized replacement also preserves the previous value.
    const bool whole_sql = request->cache_type() == CacheType::SQL_CACHE;
    ResultNode* node = resident && !whole_sql ? resident : _node_list.new_node(sql_key);
    bool update_first = false;
    const auto status = node->update_partition(request, update_first);
    response->set_status(status);
    // Elasticity delays a sweep. An indivisible result must still fit by itself
    // at the target, including the bucket array for a single key.
    static const size_t single_key_buckets = ResultNodeMap(1).bucket_count() * sizeof(void*);
    const size_t new_bytes = cache_entry_size(*node);
    if (status != PCacheStatus::CACHE_OK ||
        (whole_sql && new_bytes + single_key_buckets > _max_size)) {
        if (node != resident) {
            _node_list.delete_node(&node);
        }
        return;
    }

    if (node != resident) {
        if (resident) {
            remove(resident);
        }
        _node_list.push_back(node);
        _node_map.emplace(sql_key, node);
    } else if (update_first) {
        _node_list.move_tail(node);
    }
    _entry_bytes = _entry_bytes - old_bytes + new_bytes;
    _partition_count = _partition_count - old_partitions + node->get_partition_count();
    prune();
    update_monitor();
}

/**
 * Fetch cache through sql key, partition key, version and time
 */
void ResultCache::fetch(const PFetchCacheRequest* request, PFetchCacheResult* result) {
    bool hit_first = false;
    const UniqueId sql_key = request->sql_key();
    LOG(INFO) << "fetch cache, sql key:" << sql_key;
    {
        CacheReadLock read_lock(_cache_mtx);
        auto node_it = _node_map.find(sql_key);
        if (node_it == _node_map.end()) {
            result->set_status(PCacheStatus::NO_SQL_KEY);
            LOG(INFO) << "no such sql key:" << sql_key;
            return;
        }
        ResultNode* node = node_it->second;
        PartitionRowBatchList part_rowbatch_list;
        PCacheStatus status = node->fetch_partition(request, part_rowbatch_list, hit_first);

        for (auto part_it = part_rowbatch_list.begin(); part_it != part_rowbatch_list.end();
             part_it++) {
            PCacheValue* srcValue = (*part_it)->get_value();
            if (srcValue != nullptr) {
                PCacheValue* value = result->add_values();
                value->CopyFrom(*srcValue);
                LOG(INFO) << "fetch cache partition key:" << srcValue->param().partition_key();
            } else {
                LOG(WARNING) << "prowbatch of cache is null";
                status = PCacheStatus::EMPTY_DATA;
                break;
            }
        }
        if (status == PCacheStatus::CACHE_OK && part_rowbatch_list.empty()) {
            status = PCacheStatus::EMPTY_DATA;
        }
        result->set_status(status);
    }

    if (hit_first) {
        TEST_SYNC_POINT("ResultCache::fetch:before_promotion");
        CacheWriteLock write_lock(_cache_mtx);
        // An update may have evicted the key or rehashed the map between locks.
        auto it = _node_map.find(sql_key);
        if (it != _node_map.end()) {
            _node_list.move_tail(it->second);
        }
    }
}

bool ResultCache::contains(const UniqueId& sql_key) {
    CacheReadLock read_lock(_cache_mtx);
    return _node_map.find(sql_key) != _node_map.end();
}

/**
 * enum PClearType {
 *   CLEAR_ALL = 0,
 *   PRUNE_CACHE = 1,
 *   CLEAR_BEFORE_TIME = 2,
 *   CLEAR_SQL_KEY = 3
 * };
 */
void ResultCache::clear(const PClearCacheRequest* request, PCacheResponse* response) {
    CacheWriteLock write_lock(_cache_mtx);
    LOG(INFO) << "clear cache type" << request->clear_type()
              << ", node size:" << _node_list.get_node_count() << ", map size:" << _node_map.size();
    //0 clear, 1 prune, 2 before_time,3 sql_key
    switch (request->clear_type()) {
    case PClearType::CLEAR_ALL:
        _node_list.clear();
        // Release the shared index buckets along with the keys.
        ResultNodeMap().swap(_node_map);
        _entry_bytes = 0;
        _partition_count = 0;
        break;
    case PClearType::PRUNE_CACHE:
        prune();
        break;
    default:
        break;
    }
    update_monitor();
    response->set_status(PCacheStatus::CACHE_OK);
}

//private method
ResultNode* find_min_time_node(ResultNode* result_node) {
    if (result_node->get_prev()) {
        if (result_node->get_prev()->first_partition_last_time() <=
            result_node->first_partition_last_time()) {
            return result_node->get_prev();
        }
    }

    if (result_node->get_next()) {
        if (result_node->get_next()->first_partition_last_time() <
            result_node->first_partition_last_time()) {
            return result_node->get_next();
        }
    }
    return result_node;
}

/*
* Two-dimensional array, prune the min last_read_time PartitionRowBatch.
* The following example is the last read time array.
* 1 and 2 is the read time, nodes with pruning read time < 3
* Before:
*   1,2         //_head ResultNode*
*   1,2,3,4,5   
*   2,4,3,6,8   
*   5,7,9,11,13 //_tail ResultNode*
* After:
*   4,5         //_head
*   4,3,6,8
*   5,7,9,11,13 //_tail
*/
void ResultCache::prune() {
    if (get_cache_size() <= _max_size + _elasticity_size) {
        return;
    }
    LOG(INFO) << "begin prune cache, cache_size : " << get_cache_size()
              << ", max_size : " << _max_size << ", elasticity_size : " << _elasticity_size;
    ResultNode* result_node = _node_list.get_head();
    while (get_cache_size() > _max_size) {
        // Erasing keys leaves the bucket array allocated. Reclaim it once the entries fit.
        const size_t keys = _node_map.size();
        if (_entry_bytes <= _max_size && _node_map.bucket_count() > 2 * keys) {
            // A full table would grow again on the next insert. Leave room for 25% more
            // keys when possible and at least one insert even on a tight budget.
            const size_t budget = (_max_size - _entry_bytes) / sizeof(void*);
            _node_map.rehash(std::clamp(budget, keys + 1, keys + (keys + 3) / 4));
            // The library can round up the bucket count. Evict again if it doesn't fit.
            if (get_cache_size() <= _max_size) {
                break;
            }
        }
        result_node = find_min_time_node(result_node);
        _entry_bytes -= cache_entry_size(*result_node);
        _partition_count -= result_node->get_partition_count();
        result_node->prune_first();
        // A zero-byte result is still a cached partition. Release the key only
        // when its final partition has been evicted.
        if (result_node->get_partition_count() == 0) {
            auto* next =
                    result_node->get_next() ? result_node->get_next() : result_node->get_prev();
            remove(result_node);
            result_node = next;
        } else {
            _entry_bytes += cache_entry_size(*result_node);
            _partition_count += result_node->get_partition_count();
        }
    }
    if (_node_map.empty()) {
        ResultNodeMap().swap(_node_map);
    }
    LOG(INFO) << "finish prune, cache_size : " << get_cache_size();
}

void ResultCache::remove(ResultNode* result_node) {
    auto node_it = _node_map.find(result_node->get_sql_key());
    if (node_it != _node_map.end()) {
        _node_map.erase(node_it);
        _node_list.remove(result_node);
        _node_list.delete_node(&result_node);
    }
}

void ResultCache::update_monitor() {
    // These STL nodes and protobuf copies are allocated outside the Doris allocator.
    const size_t bytes = get_cache_size();
    _mem_tracker->set_consumption(bytes);
    DorisMetrics::instance()->query_cache_memory_total_byte->set_value(bytes);
    DorisMetrics::instance()->query_cache_sql_total_count->set_value(_node_map.size());
    DorisMetrics::instance()->query_cache_partition_total_count->set_value(_partition_count);
}

} // namespace doris
