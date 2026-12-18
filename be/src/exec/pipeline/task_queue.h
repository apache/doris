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

#include <glog/logging.h>
#include <stddef.h>
#include <stdint.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <ostream>
#include <queue>
#include <set>

#include "common/status.h"
#include "exec/pipeline/pipeline_task.h"

namespace doris {

class SubTaskQueue {
    friend class PriorityTaskQueue;

public:
    void push_back(PipelineTaskSPtr task) { _queue.emplace(task); }

    PipelineTaskSPtr try_take(bool is_steal);

    void set_level_factor(double level_factor) { _level_factor = level_factor; }

    // note:
    // runtime is the time consumed by the actual execution of the task
    // vruntime(means virtual runtime) = runtime / _level_factor
    double get_vruntime() { return double(_runtime) / _level_factor; }

    void inc_runtime(uint64_t delta_time) { _runtime += delta_time; }

    void adjust_runtime(uint64_t vruntime) {
        const auto runtime_floor = uint64_t(double(vruntime) * _level_factor);
        auto current = _runtime.load(std::memory_order_relaxed);
        // Workers add runtime without the queue mutex. If an increment wins the race,
        // recheck the new value so applying the floor never rolls it back.
        while (current < runtime_floor &&
               !_runtime.compare_exchange_weak(current, runtime_floor, std::memory_order_relaxed)) {
        }
    }

    bool empty() { return _queue.empty(); }

    std::queue<PipelineTaskSPtr> take_all();

private:
    std::queue<PipelineTaskSPtr> _queue;
    // depends on LEVEL_QUEUE_TIME_FACTOR
    double _level_factor = 1;

    std::atomic<uint64_t> _runtime = 0;
};

// A Multilevel Feedback Queue
class PriorityTaskQueue {
public:
    PriorityTaskQueue();

    void close();

    PipelineTaskSPtr try_take(bool is_steal, int* queue_level);

    PipelineTaskSPtr take(int* queue_level, uint32_t timeout_ms = 0);

    Status push(PipelineTaskSPtr task);

    void inc_sub_queue_runtime(int level, uint64_t runtime) {
        _sub_queues[level].inc_runtime(runtime);
    }

private:
    PipelineTaskSPtr _try_take_unprotected(bool is_steal, int* queue_level);
    void _push_to_sub_queue(const PipelineTaskSPtr& task);
    static constexpr auto LEVEL_QUEUE_TIME_FACTOR = 2;
    static constexpr size_t SUB_QUEUE_LEVEL = 6;
    SubTaskQueue _sub_queues[SUB_QUEUE_LEVEL];
    // Failed acquisitions wait outside the runnable levels until the batch is due.
    static constexpr std::chrono::milliseconds PENALTY_INTERVAL {5};
    std::queue<PipelineTaskSPtr> _penalty_queue;
    std::chrono::steady_clock::time_point _penalty_deadline;
    // 1s, 3s, 10s, 60s, 300s
    uint64_t _queue_level_limit[SUB_QUEUE_LEVEL - 1] = {1000000000, 3000000000, 10000000000,
                                                        60000000000, 300000000000};
    std::mutex _work_size_mutex;
    std::condition_variable _wait_task;
    std::atomic<size_t> _total_task_size = 0;
    bool _closed;

    // Virtual runtime floor for a subqueue becoming nonempty, protected by _work_size_mutex.
    uint64_t _queue_level_min_vruntime = 0;

    int _compute_level(uint64_t real_runtime);
};

// Need consider NUMA architecture
class MultiCoreTaskQueue {
public:
    explicit MultiCoreTaskQueue(int core_size);

#ifndef BE_TEST
    ~MultiCoreTaskQueue();
    // Return the level with the task. A second dequeue can precede the first worker's accounting.
    PipelineTaskSPtr take(int core_id, int* queue_level);
#else
    virtual ~MultiCoreTaskQueue();
    virtual PipelineTaskSPtr take(int core_id, int* queue_level);
#endif
    void close();

    // TODO combine these methods to `push_back(task, core_id = -1)`
    Status push_back(PipelineTaskSPtr task);

    Status push_back(PipelineTaskSPtr task, int core_id);

    void update_statistics(PipelineTask* task, int core_id, int queue_level, int64_t time_spent);

    int cores() const { return _core_size; }

private:
    PipelineTaskSPtr _steal_take(int core_id, int* queue_level);

    std::vector<PriorityTaskQueue> _prio_task_queues;
    std::atomic<uint32_t> _next_core = 0;
    std::atomic<bool> _closed;

    int _core_size;
    // A push only wakes the target queue. Periodically retry stealing from busy peers.
    static constexpr auto WAIT_CORE_TASK_TIMEOUT_MS = 5;
};
} // namespace doris
