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

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "common/factory_creator.h"
#include "util/stopwatch.hpp"

namespace doris {
class Dependency;
using DependencySPtr = std::shared_ptr<Dependency>;

static constexpr auto SLOW_DEPENDENCY_THRESHOLD = 60 * 1000L * 1000L * 1000L;
static constexpr auto TIME_UNIT_DEPENDENCY_LOG = 30 * 1000L * 1000L * 1000L;
static_assert(TIME_UNIT_DEPENDENCY_LOG < SLOW_DEPENDENCY_THRESHOLD);

class Dependency : public std::enable_shared_from_this<Dependency> {
public:
    ENABLE_FACTORY_CREATOR(Dependency);
    Dependency(int id, int node_id, std::string name, bool ready = false)
            : _id(id), _node_id(node_id), _name(std::move(name)), _ready(ready) {}
    virtual ~Dependency() = default;

    [[nodiscard]] int id() const { return _id; }
    [[nodiscard]] virtual std::string name() const { return _name; }
    virtual std::string debug_string(int indentation_level = 0);
    bool ready() const { return _ready; }
    virtual bool must_finish_after_downstream_closes() const { return false; }

    bool always_ready() {
        std::lock_guard lock(_lock);
        return _always_ready;
    }

    [[nodiscard]] int64_t watcher_elapse_time() {
        std::lock_guard lock(_lock);
        return _watcher.elapsed_time();
    }

    using Callback = std::function<void()>;

    // A true result registers exactly one notification. The callback may run before
    // is_blocked() returns. A false result leaves no registration.
    [[nodiscard]] bool is_blocked(const Callback& callback);
    void set_ready();
    void set_always_ready();

    void block() {
        std::lock_guard lock(_lock);
        _block_locked(lock);
    }

protected:
    void _block_locked(const std::lock_guard<std::mutex>& /*lock*/) {
        if (!_always_ready) {
            _ready = false;
        }
    }

    // Consumes the lock so even callbacks that re-enter this dependency run unlocked.
    void _set_ready(std::unique_lock<std::mutex> lock);

    const int _id;
    const int _node_id;
    const std::string _name;
    std::atomic<bool> _ready;

    MonotonicStopWatch _watcher;

    std::mutex _lock;
    std::vector<Callback> _callbacks;
    bool _always_ready = false;
};

class CountedFinishDependency final : public Dependency {
public:
    CountedFinishDependency(int id, int node_id, std::string name)
            : Dependency(id, node_id, std::move(name), true) {}

    void require_finish_after_downstream_closes() { _must_finish_after_downstream_closes = true; }

    bool must_finish_after_downstream_closes() const override {
        return _must_finish_after_downstream_closes.load();
    }

    void add(uint32_t count = 1) {
        std::lock_guard lock(_lock);
        if (!_counter) {
            _block_locked(lock);
        }
        _counter += count;
    }

    void sub();

    std::string debug_string(int indentation_level = 0) override;

private:
    uint32_t _counter = 0;
    std::atomic<bool> _must_finish_after_downstream_closes = false;
};

struct RuntimeFilterTimerQueue;
class RuntimeFilterTimer {
public:
    RuntimeFilterTimer(int64_t wait_start_time, int32_t wait_time_ms,
                       std::shared_ptr<Dependency> parent, bool force_wait_timeout = false)
            : _parent(std::move(parent)),
              _wait_start_time(wait_start_time),
              _wait_time_ms(wait_time_ms),
              _force_wait_timeout(force_wait_timeout) {}

    // Called by runtime filter producer.
    void call_ready();

    // Called by RuntimeFilterTimerQueue which is responsible for checking if this rf is timeout.
    void call_timeout();

    int64_t wait_start_time() const { return _wait_start_time; }
    int32_t wait_time_ms() const { return _wait_time_ms; }

    void set_wait_dependencies(const std::vector<std::weak_ptr<Dependency>>& deps) {
        _wait_dependencies = deps;
    }

    bool ready_to_check_timeout();
    bool wait_bypassed() const { return _parent->always_ready(); }

    bool force_wait_timeout() { return _force_wait_timeout; }

private:
    friend struct RuntimeFilterTimerQueue;
    std::shared_ptr<Dependency> _parent = nullptr;
    std::vector<std::weak_ptr<Dependency>> _wait_dependencies;
    std::mutex _lock;
    int64_t _wait_start_time;
    const int32_t _wait_time_ms;
    // true only for group_commit_scan_operator
    bool _force_wait_timeout;
};

struct RuntimeFilterTimerQueue {
    constexpr static int64_t interval = 10;
    void run() { _thread.detach(); }
    void start();

    void stop() {
        {
            std::lock_guard lock(_que_lock);
            _stop = true;
        }
        cv.notify_all();
        wait_for_shutdown();
    }

    void wait_for_shutdown() const {
        while (!_shutdown) {
            std::this_thread::sleep_for(std::chrono::milliseconds(interval));
        }
    }

    ~RuntimeFilterTimerQueue() = default;
    RuntimeFilterTimerQueue() { _thread = std::thread(&RuntimeFilterTimerQueue::start, this); }
    void push_filter_timer(std::vector<std::shared_ptr<RuntimeFilterTimer>>&& filter) {
        {
            std::lock_guard lock(_que_lock);
            _que.insert(_que.end(), filter.begin(), filter.end());
        }
        cv.notify_all();
    }

    std::thread _thread;
    std::condition_variable cv;
    // Protect both parts of the wait predicate so enqueue and stop cannot race with entering wait.
    std::mutex _que_lock;
    bool _stop = false;
    std::atomic_bool _shutdown = false;
    std::list<std::shared_ptr<RuntimeFilterTimer>> _que;
};

} // namespace doris
