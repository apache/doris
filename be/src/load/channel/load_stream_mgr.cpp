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

#include "load/channel/load_stream_mgr.h"

#include <brpc/stream.h>

#include <chrono>

#include "common/logging.h"
#include "load/channel/load_channel.h"
#include "load/channel/load_stream.h"
#include "runtime/exec_env.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet_manager.h"
#include "util/lru_cache.h"
#include "util/uid_util.h"

namespace doris {

LoadStreamMgr::LoadStreamMgr(uint32_t segment_file_writer_thread_num) {
    static_cast<void>(ThreadPoolBuilder("SegmentFileWriterThreadPool")
                              .set_min_threads(segment_file_writer_thread_num)
                              .set_max_threads(segment_file_writer_thread_num)
                              .build(&_file_writer_thread_pool));
}

LoadStreamMgr::~LoadStreamMgr() {
    std::unordered_map<UniqueId, std::shared_ptr<LoadStreamEntry>> remaining;
    {
        std::unique_lock<std::mutex> l(_lock);
        _is_closing = true;
        constexpr auto kWaitInterval = std::chrono::seconds(5);
        while (_opening_loads_count != 0 || !_closing_loads.empty()) {
            if (!_closing_cv.wait_for(l, kWaitInterval, [this] {
                    return _opening_loads_count == 0 && _closing_loads.empty();
                })) {
                LOG(WARNING) << "LoadStreamMgr destructor waiting for " << _opening_loads_count
                             << " opening and " << _closing_loads.size()
                             << " closing load stream(s)";
            }
        }
        remaining.swap(_load_streams_map);
    }
    remaining.clear();
    _file_writer_thread_pool->shutdown();
}

Status LoadStreamMgr::open_load_stream(const POpenLoadStreamRequest* request,
                                       LoadStream*& load_stream) {
    load_stream = nullptr;
    UniqueId load_id(request->load_id());
    std::shared_ptr<LoadStreamEntry> entry;
    LoadStreamPtr stream;

    {
        std::lock_guard<std::mutex> l(_lock);
        if (_is_closing) {
            return Status::InternalError("load stream manager is closing, load_id={}",
                                         load_id.to_string());
        }
        // Reject immediately if the same load_id is being destroyed outside _lock in clear_load().
        // Blocking on _closing_cv here would occupy _heavy_work_pool workers and re-introduce the
        // circular-wait deadlock with ~LoadStream() -> TabletStream::wait_for_flush_tasks().
        if (_closing_loads.contains(load_id)) {
            return Status::InternalError("load stream {} is closing", load_id.to_string());
        }
        auto& slot = _load_streams_map[load_id];
        if (slot == nullptr) {
            slot = std::make_shared<LoadStreamEntry>();
        }
        entry = slot;
        entry->opening_count++;
        _opening_loads_count++;
        stream = entry->stream;
    }

    // Construct and initialize LoadStream outside _lock so other loads and clear_load()
    // are never blocked on _lock, and so add_source() never acquires LoadStream locks under _lock.
    Status st = Status::OK();
    if (stream == nullptr) {
        std::unique_lock<std::mutex> init_lock(entry->init_mutex);
        if (!entry->inited) {
            auto p = std::make_shared<LoadStream>(request->load_id(), this,
                                                  request->enable_profile());
            entry->init_status = p->init(request);
            if (entry->init_status.ok()) {
                entry->init_stream = std::move(p);
            }
            // If init failed, `p` is destroyed here outside LoadStreamMgr::_lock.
            entry->inited = true;
        }
        st = entry->init_status;
        stream = entry->init_stream;
    }

    if (st.ok()) {
        stream->add_source(request->src_id());
    }

    {
        std::unique_lock<std::mutex> l(_lock);
        if (!st.ok()) {
            entry->opening_count--;
            _opening_loads_count--;
            // Erase only when the last concurrent opener sharing this entry finishes, so peer
            // openers still inside or behind init_mutex continue to observe entry->init_status.
            if (entry->opening_count == 0) {
                _load_streams_map.erase(load_id);
            }
            entry.reset();
            if (_is_closing && _opening_loads_count == 0) {
                _closing_cv.notify_all();
            }
            return st;
        }
        if (_is_closing) {
            // Roll back add_source() before decrementing opening counts so ~LoadStreamMgr()
            // keeps waiting and entry->init_stream stays alive while outside _lock.
            l.unlock();
            stream->rollback_source(request->src_id());
            l.lock();
            entry->opening_count--;
            _opening_loads_count--;
            // `entry->init_stream` inside `_load_streams_map` still holds a reference,
            // so resetting local `stream` and `entry` here never destroys LoadStream under `_lock`.
            stream.reset();
            entry.reset();
            if (_opening_loads_count == 0) {
                _closing_cv.notify_all();
            }
            return Status::InternalError("load stream manager is closing, load_id={}",
                                         load_id.to_string());
        }
        entry->opening_count--;
        _opening_loads_count--;
        if (entry->stream == nullptr) {
            entry->stream = stream;
        }
        load_stream = entry->stream.get();
        stream.reset();
        entry.reset();
    }
    return Status::OK();
}

void LoadStreamMgr::clear_load(UniqueId load_id) {
    std::shared_ptr<LoadStreamEntry> victim_entry;
    {
        std::lock_guard<std::mutex> l(_lock);
        auto it = _load_streams_map.find(load_id);
        // Return early if load_id was already removed (e.g. duplicate clear_load or swept
        // by ~LoadStreamMgr) so we do not leave a stray entry in _closing_loads.
        if (it == _load_streams_map.end()) {
            return;
        }
        auto& entry = it->second;
        // Do not erase while another open_load_stream is in flight (opening_count > 0 or
        // entry->stream == nullptr) or while active/expected streams remain open (!can_release()),
        // otherwise an in-flight opener could receive a dangling LoadStream* or leak an opener.
        if (entry->opening_count > 0 || entry->stream == nullptr || !entry->stream->can_release()) {
            return;
        }
        victim_entry = std::move(entry);
        _load_streams_map.erase(it);
        _closing_loads.insert(load_id);
    }

    // Destroy LoadStream outside _lock: on abnormal close (without CLOSE_LOAD / pre_close),
    // ~LoadStream() -> ~IndexStream() -> TabletStream::wait_for_flush_tasks() submits a
    // flush-wait task to _heavy_work_pool and blocks in bthread::ConditionVariable::wait().
    // Holding _lock across destruction causes a circular-wait deadlock when all
    // _heavy_work_pool workers wait on _lock in open_load_stream().
    victim_entry.reset();

    {
        std::lock_guard<std::mutex> l(_lock);
        _closing_loads.erase(load_id);
        // Notify while holding _lock so ~LoadStreamMgr() cannot observe _closing_loads.empty()
        // and destroy _closing_cv before notify_all() finishes.
        _closing_cv.notify_all();
    }
}

} // namespace doris
