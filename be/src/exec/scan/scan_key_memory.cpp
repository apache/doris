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

#include "exec/scan/scan_key_memory.h"

#include <limits>
#include <utility>

#include "common/cast_set.h"
#include "common/check.h"
#include "core/data_type/primitive_type.h"
#include "core/field.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "storage/olap_tuple.h"

namespace doris {
ScanKeyMemory::ScanKeyMemory(std::shared_ptr<MemTrackerLimiter> tracker)
        : _tracker(std::move(tracker)) {
    DORIS_CHECK(_tracker != nullptr);
}

ScanKeyMemory::~ScanKeyMemory() {
    _tracker->release(_bytes);
}

Status ScanKeyMemory::grow_to(int64_t bytes) {
    if (bytes <= _bytes) {
        return Status::OK();
    }
    // IN(cap+1) intersected with a prefix can become cap point keys. Charge all
    // copies, not just the prefix literal, before permitting that amplification.
    if (!_tracker->try_consume(bytes - _bytes)) {
        return Status::MemoryLimitExceeded("Scan key copies exceed the query memory limit");
    }
    _bytes = bytes;
    return Status::OK();
}

Status ScanKeyMemory::grow_for_copies(size_t copies, int64_t bytes_per_copy) {
    DORIS_CHECK(bytes_per_copy > 0);
    // A large Cartesian-key cap combined with wide existing keys can overflow
    // the estimate before the product is materialized. Never wrap the charge.
    if (copies > std::numeric_limits<int64_t>::max() / bytes_per_copy) {
        return Status::MemoryLimitExceeded("Scan key copy size overflows the memory budget");
    }
    return grow_to(cast_set<int64_t>(copies) * bytes_per_copy);
}

int64_t ScanKeyMemory::tuple_copy_bytes(const OlapTuple& tuple) {
    size_t bytes = sizeof(OlapTuple) + 2 * tuple.size() * sizeof(Field);
    for (size_t i = 0; i < tuple.size(); ++i) {
        const auto& field = tuple.get_field(i);
        if (is_string_type(field.get_type())) {
            // Copies own length+1 bytes. Factor two covers capacity growth; counting
            // SSO bytes again is intentional conservative headroom, not exact RSS.
            bytes += 2 * (field.as_string_view().size() + 1);
        }
    }
    return cast_set<int64_t>(bytes);
}
} // namespace doris
