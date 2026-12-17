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

#include "exec/pipeline/task_queue.h"
#include "exec/pipeline/task_scheduler.h"

namespace doris {

class DummyTaskQueue final : public MultiCoreTaskQueue {
    explicit DummyTaskQueue(int core_size) : MultiCoreTaskQueue(core_size) {}
    ~DummyTaskQueue() override = default;
    PipelineTaskSPtr take(int core_id) {
        int queue_level = -1;
        return take(core_id, &queue_level);
    }
    PipelineTaskSPtr take(int core_id, int* queue_level) override {
        std::shared_ptr<PipelineTask> task = nullptr;
        do {
            DCHECK(_prio_task_queues.size() > core_id)
                    << " list size: " << _prio_task_queues.size() << " core_id: " << core_id
                    << " _core_size: " << _core_size << " _next_core: " << _next_core.load();
            task = _prio_task_queues[core_id].try_take(false, queue_level);
            if (task) {
                break;
            }
            task = _steal_take(core_id, queue_level);
            if (task) {
                break;
            }
            task = _prio_task_queues[core_id].take(queue_level, 1);
            if (task) {
                break;
            }
        } while (false);
        if (task) {
            task->pop_out_runnable_queue();
        }
        return task;
    }
};

class MockTaskScheduler : public TaskScheduler {
public:
    MockTaskScheduler() : TaskScheduler() { _task_queue = std::make_unique<DummyTaskQueue>(1); }

    Status submit(PipelineTaskSPtr task) override {
        _submit_count++;
        return _task_queue->push_back(task);
    }

    Status start() override { return Status::OK(); }

    void stop() override {}

    std::vector<std::pair<std::string, std::vector<int>>> thread_debug_info() override {
        return {};
    }

    int submit_count() const { return _submit_count.load(); }
    void reset_submit_count() { _submit_count.store(0); }

private:
    std::unique_ptr<DummyTaskQueue> _task_queue;
    std::atomic<int> _submit_count {0};
};
} // namespace doris
