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
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "io/fs/async_close_event.h"

namespace doris {

// Owns tasks which have not entered the pool yet. Once registered, an upload thread
// may enqueue a task, but cannot keep its rowset or token alive after cancellation.
class DeferredBitmapTasks : public std::enable_shared_from_this<DeferredBitmapTasks> {
public:
    void add(io::AsyncCloseEvent& event, std::function<void()> enqueue) {
        size_t id;
        {
            std::lock_guard lock(_mutex);
            if (_stopped) {
                return;
            }
            id = _next_id++;
            _pending.emplace(id, std::move(enqueue));
        }
        event.on_ready([weak = weak_from_this(), id] {
            if (auto tasks = weak.lock()) {
                tasks->_dispatch(id);
            }
        });
    }

    void wait() {
        std::unique_lock lock(_mutex);
        _cv.wait(lock, [this] { return _pending.empty(); });
    }

    void stop() {
        std::lock_guard lock(_mutex);
        _stopped = true;
        _pending.clear();
        _cv.notify_all();
    }

private:
    void _dispatch(size_t id) {
        std::lock_guard lock(_mutex);
        if (_stopped) {
            return;
        }
        auto it = _pending.find(id);
        // Finish submission before wait() starts joining the pool token. Submission
        // failures are recorded by the token; calculation runs only on a pool worker.
        it->second();
        _pending.erase(it);
        if (_pending.empty()) {
            _cv.notify_all();
        }
    }

    std::mutex _mutex;
    std::condition_variable _cv;
    bool _stopped = false;
    size_t _next_id = 0;
    std::unordered_map<size_t, std::function<void()>> _pending;
};

} // namespace doris
