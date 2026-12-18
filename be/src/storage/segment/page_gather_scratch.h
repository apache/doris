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

#include <array>
#include <cstddef>

#include "core/custom_allocator.h"
#include "storage/segment/common.h"

namespace doris::segment_v2 {

// Keep short gathers on the caller's stack, not in each live decoder. Larger
// batches reuse the decoder's tracked allocation across reads of the same page.
template <typename T>
class PageGatherScratch {
public:
    T* prepare(const rowid_t* rowids, size_t count, ordinal_t first_ordinal, size_t page_rows,
               DorisVector<T>& overflow) {
        // A compact read may include rows from later pages. All gather loops stop
        // at the first out-of-page rowid, so test just the first slot beyond _local.
        if (count <= _local.size() || rowids[_local.size()] - first_ordinal >= page_rows) {
            return _local.data();
        }
        overflow.resize(count);
        return overflow.data();
    }

private:
    std::array<T, 1024 / sizeof(T)> _local;
};

} // namespace doris::segment_v2
