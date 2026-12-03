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

#include <functional>
#include <mutex>
#include <utility>
#include <vector>

namespace doris::io {

// Completion can precede registration. Slices of one packed file share one event.
// Subscribers schedule work only. close(false) remains the owner of the result.
class AsyncCloseEvent {
public:
    void on_ready(std::function<void()> callback) {
        {
            std::lock_guard lock(_mutex);
            if (!_ready) {
                _callbacks.emplace_back(std::move(callback));
                return;
            }
        }
        callback();
    }

    void signal() {
        std::vector<std::function<void()>> callbacks;
        {
            std::lock_guard lock(_mutex);
            _ready = true;
            callbacks.swap(_callbacks);
        }
        for (auto& callback : callbacks) {
            callback();
        }
    }

private:
    std::mutex _mutex;
    bool _ready = false;
    std::vector<std::function<void()>> _callbacks;
};

} // namespace doris::io
