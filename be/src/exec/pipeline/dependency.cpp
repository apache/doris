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

#include "exec/pipeline/dependency.h"

#include <fmt/format.h>

#include <exception>

#include "common/exception.h"
#include "common/status.h"
#include "util/time.h"

namespace doris {

bool Dependency::is_blocked(const Callback& callback) {
    if (!callback) [[unlikely]] {
        throw Exception(ErrorCode::INVALID_ARGUMENT,
                        "Dependency::is_blocked requires a non-empty callback for {}", _name);
    }
    std::lock_guard lock(_lock);
    if (_ready) {
        return false;
    }
    // Keep our own copy because the task's callback member may be destroyed before
    // notification. The lambda captures a weak_ptr by value, so it skips the wake-up
    // if the task has already been destroyed.
    _callbacks.push_back(callback);
    _watcher.start();
    return true;
}

void Dependency::set_ready() {
    std::unique_lock lock(_lock);
    _set_ready(std::move(lock));
}

void Dependency::set_always_ready() {
    std::unique_lock lock(_lock);
    _always_ready = true;
    _set_ready(std::move(lock));
}

void Dependency::_set_ready(std::unique_lock<std::mutex> lock) {
    if (_ready) {
        return;
    }
    _watcher.stop();
    _ready = true;
    std::vector<Callback> callbacks;
    callbacks.swap(_callbacks);
    lock.unlock();

    // The waiters have already been detached. A failed notification must not strand
    // the other waiters, even if the dependency is never signalled again.
    std::exception_ptr failure;
    for (auto& callback : callbacks) {
        try {
            callback();
        } catch (...) {
            if (!failure) {
                failure = std::current_exception();
            }
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

void CountedFinishDependency::sub() {
    std::unique_lock lock(_lock);
    // Underflow would leave the query waiting forever.
    if (_counter == 0) [[unlikely]] {
        lock.unlock();
        throw Exception(ErrorCode::INTERNAL_ERROR, "CountedFinishDependency::sub() underflow on {}",
                        debug_string());
    }
    if (--_counter == 0) {
        _set_ready(std::move(lock));
    }
}

std::string Dependency::debug_string(int indentation_level) {
    std::lock_guard lock(_lock);
    fmt::memory_buffer debug_string_buffer;
    fmt::format_to(debug_string_buffer, "{}{}: id={}, block task = {}, ready={}, _always_ready={}",
                   std::string(indentation_level * 2, ' '), _name, _node_id, _callbacks.size(),
                   _ready, _always_ready);
    return fmt::to_string(debug_string_buffer);
}

std::string CountedFinishDependency::debug_string(int indentation_level) {
    std::lock_guard lock(_lock);
    fmt::memory_buffer debug_string_buffer;
    fmt::format_to(debug_string_buffer,
                   "{}{}: id={}, block_task={}, ready={}, _always_ready={}, count={}",
                   std::string(indentation_level * 2, ' '), _name, _node_id, _callbacks.size(),
                   _ready, _always_ready, _counter);
    return fmt::to_string(debug_string_buffer);
}

void RuntimeFilterTimer::call_timeout() {
    _parent->set_ready();
}

void RuntimeFilterTimer::call_ready() {
    _parent->set_ready();
}

// should check rf timeout in two case:
// 1. the rf is ready just remove the wait queue
// 2. if the rf have local dependency, the rf should start wait when all local dependency is ready
bool RuntimeFilterTimer::should_be_check_timeout() {
    if (!_parent->ready() && !_local_runtime_filter_dependencies.empty()) {
        bool all_ready = true;
        for (auto& dep : _local_runtime_filter_dependencies) {
            if (!dep->ready()) {
                all_ready = false;
                break;
            }
        }
        if (all_ready) {
            _local_runtime_filter_dependencies.clear();
            _registration_time = MonotonicMillis();
        }
        return all_ready;
    }
    return true;
}

void RuntimeFilterTimerQueue::start() {
    while (!_stop) {
        std::unique_lock<std::mutex> lk(cv_m);

        while (_que.empty() && !_stop) {
            cv.wait_for(lk, std::chrono::seconds(3), [this] { return !_que.empty() || _stop; });
        }
        if (_stop) {
            break;
        }
        {
            std::unique_lock<std::mutex> lc(_que_lock);
            std::list<std::shared_ptr<RuntimeFilterTimer>> new_que;
            for (auto& it : _que) {
                if (it.use_count() == 1) {
                    // `use_count == 1` means this runtime filter has been released
                } else if (it->should_be_check_timeout()) {
                    if (it->force_wait_timeout() || !it->_parent->ready()) {
                        // This means runtime filter is not ready, so we call timeout or continue to poll this timer.
                        int64_t ms_since_registration = MonotonicMillis() - it->registration_time();
                        if (ms_since_registration > it->wait_time_ms()) {
                            it->call_timeout();
                        } else {
                            new_que.push_back(std::move(it));
                        }
                    }
                } else {
                    new_que.push_back(std::move(it));
                }
            }
            new_que.swap(_que);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(interval));
    }
    _shutdown = true;
}

} // namespace doris
