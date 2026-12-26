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

#include "runtime/result_buffer_mgr.h"

#include <gen_cpp/Types_types.h>
#include <gen_cpp/types.pb.h>
#include <glog/logging.h>

#include <cstdint>

// IWYU pragma: no_include <bits/chrono.h>
#include <chrono> // IWYU pragma: keep
#include <memory>
#include <ostream>
#include <utility>

#include "arrow/type_fwd.h"
#include "common/config.h"
#include "common/metrics/doris_metrics.h"
#include "common/metrics/metrics.h"
#include "common/status.h"
#include "exec/sink/writer/varrow_flight_result_writer.h"
#include "exec/sink/writer/vmysql_result_writer.h"
#include "runtime/result_block_buffer.h"
#include "util/thread.h"
#include "util/uid_util.h"

namespace doris {

DEFINE_GAUGE_METRIC_PROTOTYPE_2ARG(result_buffer_block_count, MetricUnit::NOUNIT);

ResultBufferMgr::ResultBufferMgr() : _stop_background_threads_latch(1) {
    // Each ResultBlockBufferBase has a limited queue size of 1024, it's not needed to count the
    // actual size of all ResultBlockBufferBase.
    REGISTER_HOOK_METRIC(result_buffer_block_count, [this]() {
        // std::lock_guard<std::mutex> l(_buffer_map_lock);
        return _buffer_map.size();
    });
}

void ResultBufferMgr::stop() {
    DEREGISTER_HOOK_METRIC(result_buffer_block_count);
    _stop_background_threads_latch.count_down();
    if (_clean_thread) {
        _clean_thread->join();
    }

    const auto reason = Status::Cancelled("Result buffer manager stopped");
    for (;;) {
        // Callbacks may look up another sender. Keep ownership until cancel()
        // releases the unread batches under their tracker, even if it throws.
        if (_draining_flight_buffer) {
            _draining_flight_buffer->cancel(reason);
            _draining_flight_buffer.reset();
        }

        std::unique_lock lock(_buffer_map_lock);
        if (_arrow_flight_query_buffers.empty()) {
            break;
        }
        // Remove one sender from both indexes without allocating a staging vector.
        auto query = _arrow_flight_query_buffers.begin();
        auto& ids = query->second;
        if (!ids.empty()) {
            auto sender = _buffer_map.find(*ids.begin());
            DORIS_CHECK(sender != _buffer_map.end());
            _draining_flight_buffer = std::move(sender->second);
            _buffer_map.erase(sender);
            ids.erase(ids.begin());
        }
        if (ids.empty()) {
            _arrow_flight_query_buffers.erase(query);
        }
    }
}

Status ResultBufferMgr::init() {
    RETURN_IF_ERROR(Thread::create(
            "ResultBufferMgr", "cancel_timeout_result", [this]() { this->cancel_thread(); },
            &_clean_thread));
    return Status::OK();
}

Status ResultBufferMgr::create_sender(const TUniqueId& unique_id, int buffer_size,
                                      std::shared_ptr<ResultBlockBufferBase>* sender,
                                      RuntimeState* state, bool arrow_flight,
                                      std::shared_ptr<arrow::Schema> schema) {
    {
        std::shared_lock<std::shared_mutex> rlock(_buffer_map_lock);
        auto iter = _buffer_map.find(unique_id);

        if (_buffer_map.end() != iter) {
            return Status::InternalError("ResultBlockBuffer already exist, id={}",
                                         print_id(unique_id));
        }
    }

    std::shared_ptr<ResultBlockBufferBase> control_block = nullptr;

    if (arrow_flight) {
        control_block = std::make_shared<ArrowFlightResultBlockBuffer>(unique_id, state, schema,
                                                                       buffer_size);
    } else {
        control_block = std::make_shared<MySQLResultBlockBuffer>(unique_id, state, buffer_size);
    }

    {
        std::unique_lock<std::shared_mutex> wlock(_buffer_map_lock);
        // A sender published after the final drain would never be cancelled.
        if (arrow_flight && _stop_background_threads_latch.count() == 0) {
            return Status::Cancelled("Result buffer manager stopped");
        }
        // Another instance may have registered the same id during construction.
        // Do not hand out an unregistered buffer that can outlive the manager.
        if (!_buffer_map.emplace(unique_id, control_block).second) {
            return Status::InternalError("ResultBlockBuffer already exist, id={}",
                                         print_id(unique_id));
        }
        if (arrow_flight) {
            _arrow_flight_query_buffers[state->query_id()].insert(unique_id);
        }
        // ResultBlockBufferBase should destroy after max_timeout
        // for exceed max_timeout FE will return timeout to client
        // otherwise in some case may block all fragment handle threads
        // details see issue https://github.com/apache/doris/issues/16203
        // add extra 5s for avoid corner case
        int64_t max_timeout = time(nullptr) + state->execution_timeout() + 5;
        cancel_at_time(max_timeout, unique_id);
    }
    *sender = control_block;
    return Status::OK();
}

template <typename ResultBlockBufferType>
std::shared_ptr<ResultBlockBufferType> ResultBufferMgr::_find_control_block(
        const TUniqueId& unique_id) {
    std::shared_lock<std::shared_mutex> rlock(_buffer_map_lock);
    auto iter = _buffer_map.find(unique_id);

    if (_buffer_map.end() != iter) {
        return std::dynamic_pointer_cast<ResultBlockBufferType>(iter->second);
    }

    return {};
}

template <typename ResultBlockBufferType>
Status ResultBufferMgr::find_buffer(const TUniqueId& finst_id,
                                    std::shared_ptr<ResultBlockBufferType>& buffer) {
    buffer = _find_control_block<ResultBlockBufferType>(finst_id);
    if (buffer == nullptr) {
        // A failed fragment can be cancelled before the FE fetches its schema. The data buffer
        // is already released, but this request must still receive the query's original error.
        std::shared_lock<std::shared_mutex> rlock(_buffer_map_lock);
        auto cancelled = _cancelled_arrow_flight_statuses.find(finst_id);
        if (cancelled != _cancelled_arrow_flight_statuses.end()) {
            return cancelled->second;
        }
        return Status::InternalError(
                "no arrow schema for this query, maybe query has been "
                "canceled, finst_id={}",
                print_id(finst_id));
    }
    return Status::OK();
}

bool ResultBufferMgr::cancel(const TUniqueId& unique_id, const Status& reason) {
    std::unique_lock<std::shared_mutex> wlock(_buffer_map_lock);
    _cancelled_arrow_flight_statuses.erase(unique_id);
    auto iter = _buffer_map.find(unique_id);

    auto exist = _buffer_map.end() != iter;
    if (exist) {
        if (auto arrow_buffer =
                    std::dynamic_pointer_cast<ArrowFlightResultBlockBuffer>(iter->second)) {
            // create_sender and cancel_arrow_flight_buffers update both maps under this lock.
            auto query = _arrow_flight_query_buffers.find(arrow_buffer->query_id());
            DORIS_CHECK(query != _arrow_flight_query_buffers.end());
            query->second.erase(unique_id);
            if (query->second.empty()) {
                _arrow_flight_query_buffers.erase(query);
            }
        }
        iter->second->cancel(reason);
        _buffer_map.erase(iter);
    }
    return exist;
}

void ResultBufferMgr::cancel_arrow_flight_query(const TUniqueId& buffer_id, const Status& reason) {
    std::shared_ptr<ArrowFlightResultBlockBuffer> buffer;
    if (find_buffer(buffer_id, buffer).ok()) {
        cancel_arrow_flight_buffers(buffer->query_id(), reason);
    }
}

void ResultBufferMgr::cancel_arrow_flight_buffers(const TUniqueId& query_id, const Status& reason) {
    std::vector<std::shared_ptr<ArrowFlightResultBlockBuffer>> buffers;
    {
        std::unique_lock<std::shared_mutex> lock(_buffer_map_lock);
        auto query = _arrow_flight_query_buffers.find(query_id);
        if (query == _arrow_flight_query_buffers.end()) {
            return;
        }
        for (const auto& buffer_id : query->second) {
            auto it = _buffer_map.find(buffer_id);
            DORIS_CHECK(it != _buffer_map.end());
            buffers.push_back(std::static_pointer_cast<ArrowFlightResultBlockBuffer>(it->second));
            _cancelled_arrow_flight_statuses.emplace(buffer_id, reason);
            // A failed sink's close can return before scheduling its usual deferred cleanup.
            // Bound the lifetime of the saved error even when no client fetches the schema.
            cancel_at_time(time(nullptr) + config::result_buffer_cancelled_interval_time,
                           buffer_id);
            _buffer_map.erase(it);
        }
        _arrow_flight_query_buffers.erase(query);
    }
    // Clear all sibling buffers even if their local query context has already expired.
    // Never cancel a query while holding the result-buffer map lock.
    for (const auto& buffer : buffers) {
        buffer->cancel_query(reason);
    }
}

void ResultBufferMgr::cancel_at_time(time_t cancel_time, const TUniqueId& unique_id) {
    std::lock_guard<std::mutex> l(_timeout_lock);
    auto iter = _timeout_map.find(cancel_time);

    if (_timeout_map.end() == iter) {
        _timeout_map.insert(
                std::pair<time_t, std::vector<TUniqueId>>(cancel_time, std::vector<TUniqueId>()));
        iter = _timeout_map.find(cancel_time);
    }

    iter->second.push_back(unique_id);
}

void ResultBufferMgr::cancel_thread() {
    LOG(INFO) << "result buffer manager cancel thread begin.";

    do {
        // get query
        std::vector<TUniqueId> query_to_cancel;
        time_t now_time = time(nullptr);
        {
            std::lock_guard<std::mutex> l(_timeout_lock);
            auto end = _timeout_map.upper_bound(now_time + 1);

            for (auto iter = _timeout_map.begin(); iter != end; ++iter) {
                for (const auto& id : iter->second) {
                    query_to_cancel.push_back(id);
                }
            }

            _timeout_map.erase(_timeout_map.begin(), end);
        }

        // cancel query
        for (const auto& id : query_to_cancel) {
            cancel(id, Status::Cancelled("Clean up expired ResultBlockBuffer, queryId: {}",
                                         print_id(id)));
        }
    } while (!_stop_background_threads_latch.wait_for(std::chrono::seconds(1)));

    LOG(INFO) << "result buffer manager cancel thread finish.";
}

template Status ResultBufferMgr::find_buffer(
        const TUniqueId& finst_id, std::shared_ptr<doris::ArrowFlightResultBlockBuffer>& buffer);
template Status ResultBufferMgr::find_buffer(
        const TUniqueId& finst_id,
        std::shared_ptr<doris::ResultBlockBuffer<doris::GetResultBatchCtx>>& buffer);

} // namespace doris
