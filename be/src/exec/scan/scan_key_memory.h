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

#include <cstddef>
#include <cstdint>
#include <memory>

#include "common/status.h"

namespace doris {
class MemTrackerLimiter;
class OlapTuple;

// Charge native scan-key owners, which do not allocate through Doris Allocator.
// The caller reserves a conservative upper bound before copying and keeps this
// object alive until all covered tuples/cursors (including failed prepares) die.
class ScanKeyMemory {
public:
    explicit ScanKeyMemory(std::shared_ptr<MemTrackerLimiter> tracker);
    ~ScanKeyMemory();
    ScanKeyMemory(const ScanKeyMemory&) = delete;
    ScanKeyMemory& operator=(const ScanKeyMemory&) = delete;

    Status grow_to(int64_t bytes);
    Status grow_for_copies(size_t copies, int64_t bytes_per_copy);
    int64_t bytes() const { return _bytes; }

    // Covers one tuple copy, including vector growth and non-SSO string storage.
    static int64_t tuple_copy_bytes(const OlapTuple& tuple);

private:
    std::shared_ptr<MemTrackerLimiter> _tracker;
    int64_t _bytes = 0;
};
} // namespace doris
