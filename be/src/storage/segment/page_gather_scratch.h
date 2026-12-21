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
#include <new>
#include <type_traits>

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
        // Decoders stop at the first out-of-page rowid. Probe the first slot
        // beyond the stack buffer before allocating for a multi-page request.
        if (count <= kLocalCapacity || rowids[kLocalCapacity] - first_ordinal >= page_rows) {
            return std::launder(reinterpret_cast<T*>(_local));
        }
        overflow.resize(count);
        return overflow.data();
    }

private:
    static constexpr size_t kLocalBytes = 1024;
    static constexpr size_t kLocalCapacity = kLocalBytes / sizeof(T);
    // C++20 byte storage starts the lifetime of implicit-lifetime objects. Gather
    // overwrites every used slot, so do not default-initialize an array of StringRefs.
    static_assert(std::is_trivially_copy_constructible_v<T> && std::is_trivially_destructible_v<T>);
    alignas(T) std::byte _local[kLocalBytes];
};

} // namespace doris::segment_v2
