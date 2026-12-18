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

#include "exec/pipeline/task_queue.h"

// IWYU pragma: no_include <bits/chrono.h>
#include <algorithm>
#include <chrono> // IWYU pragma: keep
#include <memory>
#include <string>
#include <vector>

#include "common/logging.h"
#include "exec/pipeline/pipeline_task.h"
#include "runtime/workload_group/workload_group.h"

namespace doris {

PipelineTaskSPtr SubTaskQueue::try_take(bool is_steal) {
    if (_queue.empty()) {
        return nullptr;
    }
    auto task = _queue.front();
    _queue.pop();
    return task;
}

std::queue<PipelineTaskSPtr> SubTaskQueue::take_all() {
    std::queue<PipelineTaskSPtr> tasks;
    tasks.swap(_queue);
    return tasks;
}

////////////////////  PriorityTaskQueue ////////////////////

PriorityTaskQueue::PriorityTaskQueue() : _closed(false) {
    double factor = 1;
    for (int i = SUB_QUEUE_LEVEL - 1; i >= 0; i--) {
        _sub_queues[i].set_level_factor(factor);
        factor *= LEVEL_QUEUE_TIME_FACTOR;
    }
}

void PriorityTaskQueue::close() {
    std::vector<std::queue<PipelineTaskSPtr>> tasks_to_release;
    {
        std::unique_lock<std::mutex> lock(_work_size_mutex);
        _closed = true;
        const auto total_task_size = _total_task_size.exchange(0);
        _wait_task.notify_all();
        DorisMetrics::instance()->pipeline_task_queue_size->increment(
                -static_cast<int64_t>(total_task_size));
        for (auto& sub_queue : _sub_queues) {
            tasks_to_release.emplace_back(sub_queue.take_all());
        }
        tasks_to_release.emplace_back().swap(_penalty_queue);
    }
    for (auto& tasks : tasks_to_release) {
        while (!tasks.empty()) {
            tasks.front()->pop_out_runnable_queue();
            tasks.pop();
        }
    }
}

PipelineTaskSPtr PriorityTaskQueue::_try_take_unprotected(
        bool is_steal, const std::unique_lock<std::mutex>& lock) {
    DCHECK(lock.owns_lock());
    DCHECK_EQ(lock.mutex(), &_work_size_mutex);
    if (_total_task_size == 0 || _closed) {
        return nullptr;
    }

    if (!_penalty_queue.empty()) {
        if (std::chrono::steady_clock::now() >= _penalty_deadline) {
            // Entries are already counted and timed. Recompute their levels using
            // the runtime charged by the previous worker while they were waiting.
            while (!_penalty_queue.empty()) {
                _push_to_sub_queue(_penalty_queue.front(), lock);
                _penalty_queue.pop();
            }
        } else if (_total_task_size == _penalty_queue.size()) {
            // No runnable level yet. Let the worker steal or sleep until the deadline.
            return nullptr;
        }
    }

    double min_vruntime = 0;
    int level = -1;
    for (int i = 0; i < SUB_QUEUE_LEVEL; ++i) {
        double cur_queue_vruntime = _sub_queues[i].get_vruntime();
        if (!_sub_queues[i].empty()) {
            if (level == -1 || cur_queue_vruntime < min_vruntime) {
                level = i;
                min_vruntime = cur_queue_vruntime;
            }
        }
    }
    DCHECK(level != -1);
    _queue_level_min_vruntime = uint64_t(min_vruntime);

    auto task = _sub_queues[level].try_take(is_steal);
    if (task) {
        task->update_queue_level(level);
        _total_task_size--;
        DorisMetrics::instance()->pipeline_task_queue_size->increment(-1);
    }
    return task;
}

int PriorityTaskQueue::_compute_level(uint64_t runtime) {
    for (int i = 0; i < SUB_QUEUE_LEVEL - 1; ++i) {
        if (runtime <= _queue_level_limit[i]) {
            return i;
        }
    }
    return SUB_QUEUE_LEVEL - 1;
}

PipelineTaskSPtr PriorityTaskQueue::try_take(bool is_steal) {
    // TODO other efficient lock? e.g. if get lock fail, return null_ptr
    std::unique_lock<std::mutex> lock(_work_size_mutex);
    return _try_take_unprotected(is_steal, lock);
}

PipelineTaskSPtr PriorityTaskQueue::take(uint32_t timeout_ms) {
    std::unique_lock<std::mutex> lock(_work_size_mutex);
    auto task = _try_take_unprotected(false, lock);
    if (task || _closed) {
        return task;
    }
    // A queue containing only retries must wake even if no new task arrives.
    const auto timeout = std::chrono::milliseconds(timeout_ms);
    if (!_penalty_queue.empty()) {
        auto deadline = _penalty_deadline;
        if (timeout_ms > 0) {
            deadline = std::min(deadline, std::chrono::steady_clock::now() + timeout);
        }
        _wait_task.wait_until(lock, deadline);
    } else if (timeout_ms > 0) {
        _wait_task.wait_for(lock, timeout);
    } else {
        _wait_task.wait(lock);
    }
    return _try_take_unprotected(false, lock);
}

void PriorityTaskQueue::_push_to_sub_queue(const PipelineTaskSPtr& task,
                                           const std::unique_lock<std::mutex>& lock) {
    DCHECK(lock.owns_lock());
    DCHECK_EQ(lock.mutex(), &_work_size_mutex);
    auto level = _compute_level(task->get_runtime_ns());
    // An idle subqueue should not gain priority while empty. adjust_runtime checks the
    // floor atomically with respect to workers charging their last time slice.
    if (_sub_queues[level].empty()) {
        _sub_queues[level].adjust_runtime(_queue_level_min_vruntime);
    }
    _sub_queues[level].push_back(task);
}

Status PriorityTaskQueue::push(PipelineTaskSPtr task) {
    std::unique_lock<std::mutex> lock(_work_size_mutex);
    if (_closed) {
        return Status::InternalError("WorkTaskQueue closed");
    }

    task->put_in_runnable_queue();
    if (task->is_penalized()) {
        task->set_penalized(false);
        // Later retries join the same batch without postponing earlier ones.
        if (_penalty_queue.empty()) {
            _penalty_deadline = std::chrono::steady_clock::now() + PENALTY_INTERVAL;
        }
        _penalty_queue.push(task);
    } else {
        _push_to_sub_queue(task, lock);
    }
    _total_task_size++;
    DorisMetrics::instance()->pipeline_task_queue_size->increment(1);
    _wait_task.notify_one();
    return Status::OK();
}

MultiCoreTaskQueue::~MultiCoreTaskQueue() = default;

MultiCoreTaskQueue::MultiCoreTaskQueue(int core_size)
        : _prio_task_queues(core_size), _closed(false), _core_size(core_size) {}

void MultiCoreTaskQueue::close() {
    if (_closed) {
        return;
    }
    _closed = true;
    // close all priority task queue
    std::ranges::for_each(_prio_task_queues,
                          [](auto& prio_task_queue) { prio_task_queue.close(); });
}

PipelineTaskSPtr MultiCoreTaskQueue::take(int core_id) {
    PipelineTaskSPtr task = nullptr;
    while (!_closed) {
        DCHECK(_prio_task_queues.size() > core_id)
                << " list size: " << _prio_task_queues.size() << " core_id: " << core_id
                << " _core_size: " << _core_size << " _next_core: " << _next_core.load();
        task = _prio_task_queues[core_id].try_take(false);
        if (task) {
            break;
        }
        task = _steal_take(core_id);
        if (task) {
            break;
        }
        task = _prio_task_queues[core_id].take(WAIT_CORE_TASK_TIMEOUT_MS);
        if (task) {
            break;
        }
    }
    if (task) {
        task->pop_out_runnable_queue();
    }
    return task;
}

PipelineTaskSPtr MultiCoreTaskQueue::_steal_take(int core_id) {
    DCHECK(core_id < _core_size);
    int next_id = core_id;
    for (int i = 1; i < _core_size; ++i) {
        ++next_id;
        if (next_id == _core_size) {
            next_id = 0;
        }
        DCHECK(next_id < _core_size);
        auto task = _prio_task_queues[next_id].try_take(true);
        if (task) {
            return task;
        }
    }
    return nullptr;
}

Status MultiCoreTaskQueue::push_back(PipelineTaskSPtr task) {
    int thread_id = task->get_thread_id(_core_size);
    if (thread_id < 0) {
        thread_id = _next_core.fetch_add(1) % _core_size;
    }
    return push_back(task, thread_id);
}

Status MultiCoreTaskQueue::push_back(PipelineTaskSPtr task, int core_id) {
    DCHECK(core_id < _core_size);
    return _prio_task_queues[core_id].push(task);
}

void MultiCoreTaskQueue::update_statistics(PipelineTask* task, int64_t time_spent) {
    const auto [core_id, queue_level] = task->current_dispatch();
    DCHECK_GE(core_id, 0);
    DCHECK_LT(core_id, _core_size);
    task->inc_runtime_ns(time_spent);
    _prio_task_queues[core_id].inc_sub_queue_runtime(queue_level, time_spent);
}

} // namespace doris
