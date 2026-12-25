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

#include <condition_variable>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "common/compiler_util.h" // IWYU pragma: keep
#include "common/status.h"
#include "load/channel/load_stream.h"
#include "util/threadpool.h"

namespace doris {

class POpenStreamSinkRequest;

class LoadStreamMgr {
public:
    LoadStreamMgr(uint32_t segment_file_writer_thread_num);
    ~LoadStreamMgr();

    Status open_load_stream(const POpenLoadStreamRequest* request, LoadStream*& load_stream);
    void clear_load(UniqueId loadid);
    void create_token(std::unique_ptr<ThreadPoolToken>& token) {
        token = _file_writer_thread_pool->new_token(ThreadPool::ExecutionMode::SERIAL);
    }

    // Returns all live load stream IDs (initialized active streams plus streams currently
    // closing/destroying outside _lock). _load_streams_map and _closing_loads are disjoint
    // under _lock.
    std::vector<std::string> get_all_load_stream_ids() {
        std::vector<std::string> result;
        std::lock_guard<std::mutex> lock(_lock);
        result.reserve(_load_streams_map.size() + _closing_loads.size());

        for (auto& [id, entry] : _load_streams_map) {
            if (entry->stream != nullptr) {
                result.push_back(id.to_string());
            }
        }
        // Include streams currently tearing down outside _lock so /api/load_streams
        // still exposes them if destruction stalls waiting on flush tasks.
        for (const auto& id : _closing_loads) {
            result.push_back(id.to_string());
        }
        return result;
    }

    // only used by ut. Under the lock, because clear_load() destroys the LoadStream outside
    // _lock while tracking it in _closing_loads: a test that waits for 0 and then destroys the
    // storage engine must wait until destruction finishes, otherwise the engine could be destroyed
    // while a rowset builder of the stream still holds a token of the engine's calc delete bitmap
    // thread pool.
    size_t get_load_stream_num() {
        std::lock_guard<std::mutex> lock(_lock);
        size_t count = _closing_loads.size();
        for (const auto& [_, entry] : _load_streams_map) {
            if (entry->stream != nullptr) {
                ++count;
            }
        }
        return count;
    }

    void set_heavy_work_pool(FifoThreadPool* pool) {
        std::unique_lock<std::shared_mutex> lock(_heavy_work_pool_lock);
        _heavy_work_pool = pool;
    }

    void clear_heavy_work_pool(FifoThreadPool* pool) {
        std::unique_lock<std::shared_mutex> lock(_heavy_work_pool_lock);
        if (_heavy_work_pool == pool) {
            _heavy_work_pool = nullptr;
        }
    }

    bool try_offer_heavy_work(FifoThreadPool::WorkFunction func) {
        std::shared_lock<std::shared_mutex> lock(_heavy_work_pool_lock);
        if (_heavy_work_pool == nullptr) {
            return false;
        }
        return _heavy_work_pool->try_offer(std::move(func));
    }

    bool is_current_thread_in_heavy_work_pool() {
        std::shared_lock<std::shared_mutex> lock(_heavy_work_pool_lock);
        return _heavy_work_pool != nullptr && _heavy_work_pool->is_current_thread_in_pool();
    }

private:
    struct LoadStreamEntry {
        // Serializes one-time LoadStream construction + init() outside LoadStreamMgr::_lock.
        std::mutex init_mutex;
        bool inited = false;
        Status init_status;
        LoadStreamPtr init_stream;

        // Guarded exclusively by LoadStreamMgr::_lock.
        int32_t opening_count = 0;
        LoadStreamPtr stream;
    };

    std::mutex _lock;
    std::condition_variable _closing_cv;
    bool _is_closing = false;
    size_t _opening_loads_count = 0;
    std::unordered_map<UniqueId, std::shared_ptr<LoadStreamEntry>> _load_streams_map;
    std::unordered_set<UniqueId> _closing_loads;
    std::unique_ptr<ThreadPool> _file_writer_thread_pool;

    std::shared_mutex _heavy_work_pool_lock;
    FifoThreadPool* _heavy_work_pool = nullptr;
};

} // namespace doris
