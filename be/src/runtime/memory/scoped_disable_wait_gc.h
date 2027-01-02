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

#include "runtime/thread_context.h"

namespace doris {

// Keep allocator limit checks active, but never wait for GC in the guarded scope.
class ScopedDisableWaitGC {
public:
    explicit ScopedDisableWaitGC(bool disable)
            : _memory(*thread_context()->thread_mem_tracker_mgr),
              _restore_wait_gc(disable && _memory.wait_gc()) {
        if (_restore_wait_gc) {
            _memory.disable_wait_gc();
        }
    }
    ~ScopedDisableWaitGC() {
        if (_restore_wait_gc) {
            _memory.enable_wait_gc();
        }
    }

    ScopedDisableWaitGC(const ScopedDisableWaitGC&) = delete;
    ScopedDisableWaitGC& operator=(const ScopedDisableWaitGC&) = delete;

private:
    ThreadMemTrackerMgr& _memory;
    const bool _restore_wait_gc;
};

} // namespace doris
