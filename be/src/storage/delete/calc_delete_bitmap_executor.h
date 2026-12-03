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

#include <stdint.h>

#include <atomic>
#include <functional>
#include <iosfwd>
#include <memory>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "common/status.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/segment/segment.h"
#include "storage/tablet/tablet_fwd.h"
#include "util/threadpool.h"

namespace doris {

namespace io {
class AsyncCloseEvent;
}

class DeferredBitmapTasks;
class DataDir;
class WorkloadGroup;
class Tablet;
enum RowsetTypePB : int;

// A thin wrapper of ThreadPoolToken to submit calc delete bitmap task.
// Usage:
// 1. create a token
// 2. submit delete bitmap calculate tasks
// 3. wait all tasks complete
// 4. call `get_delete_bitmap()` to get the result of all tasks
class CalcDeleteBitmapToken {
public:
    explicit CalcDeleteBitmapToken(std::unique_ptr<ThreadPoolToken> thread_token,
                                   std::shared_ptr<AtomicStatus> load_cancel_status = nullptr,
                                   std::shared_ptr<WorkloadGroup> workload_group = nullptr,
                                   bool help_while_wait = false)
            : _workload_group(std::move(workload_group)),
              _thread_token(std::move(thread_token)),
              _load_cancel_status(std::move(load_cancel_status)),
              _help_while_wait(help_while_wait),
              _status(Status::OK()) {}

    // Drain callbacks before destroying the status and lock they access.
    ~CalcDeleteBitmapToken();

    // calculate delete bitmap of `cur_segment` to historical `target_rowsets`
    Status submit(BaseTabletSPtr tablet, RowsetSharedPtr cur_rowset,
                  const segment_v2::SegmentSharedPtr& cur_segment,
                  const std::vector<RowsetSharedPtr>& target_rowsets, int64_t end_version,
                  DeleteBitmapPtr delete_bitmap, RowsetWriter* rowset_writer,
                  DeleteBitmapPtr tablet_delete_bitmap);

    // calculate delete bitmap between `segments`
    Status submit(BaseTabletSPtr tablet, TabletSchemaSPtr schema, RowsetId rowset_id,
                  const std::vector<segment_v2::SegmentSharedPtr>& segments,
                  DeleteBitmapPtr delete_bitmap);

    // submit a generic function to the thread pool
    template <typename Func>
    Status submit_func(Func&& func) {
        return submit_when_ready(nullptr,
                                 [func = std::forward<Func>(func)](int64_t) { return func(); });
    }

    // An upload may complete before registration, after cancellation, or on an IO thread.
    // Pass the actual enqueue time to the bitmap worker for separate upload and queue timing.
    Status submit_when_ready(io::AsyncCloseEvent* event, std::function<Status(int64_t)> func);

    // wait all tasks in token to be completed.
    Status wait();

    // Teardown only: discard pending callbacks and wait for running callbacks.
    void cancel(const Status& st = Status::Cancelled("delete bitmap calculation cancelled"));

private:
    std::shared_ptr<DeferredBitmapTasks> _deferred_tasks();
    Status _get_status();
    void _set_status(const Status& st);

    // Keep the selected workload-group pool alive until the token is destroyed.
    std::shared_ptr<WorkloadGroup> _workload_group;
    std::unique_ptr<ThreadPoolToken> _thread_token;
    const std::shared_ptr<AtomicStatus> _load_cancel_status;
    const bool _help_while_wait;

    // Created only for tokens with an upload dependency. A late notification has only
    // a weak reference to this gate and never owns the rowset or its resource context.
    std::shared_ptr<DeferredBitmapTasks> _deferred;
    std::shared_mutex _lock;
    // Records the current status of the calc delete bitmap job.
    // Note: Once its value is set to Failed, it cannot return to SUCCESS.
    Status _status;
    std::atomic<size_t> _submitted_tasks {0};
    std::atomic<size_t> _finished_tasks {0};
};

// CalcDeleteBitmapExecutor is responsible for calc delete bitmap concurrently.
// It encapsulate a ThreadPool to handle all tasks.
class CalcDeleteBitmapExecutor {
public:
    CalcDeleteBitmapExecutor() = default;
    ~CalcDeleteBitmapExecutor() { _thread_pool->shutdown(); }

    // init should be called after storage engine is opened,
    void init(const std::string& name, int max_threads, ThreadPool* load_pool = nullptr);

    std::unique_ptr<CalcDeleteBitmapToken> create_token(
            std::shared_ptr<AtomicStatus> load_cancel_status = nullptr);

    std::unique_ptr<CalcDeleteBitmapToken> create_load_token(
            int64_t load_id, std::shared_ptr<AtomicStatus> load_cancel_status,
            LoadTaskPriority priority, LoadTaskType type);
    std::unique_ptr<CalcDeleteBitmapToken> create_load_token(
            int64_t load_id, LoadTaskPriority priority, LoadTaskType type,
            std::shared_ptr<WorkloadGroup> wg,
            std::shared_ptr<AtomicStatus> load_cancel_status = nullptr);

private:
    std::unique_ptr<ThreadPool> _thread_pool;
    ThreadPool* _load_pool = nullptr;
};

} // namespace doris
