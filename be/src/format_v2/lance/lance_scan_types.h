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

#include <cstdint>
#include <string_view>

#include "common/status.h"
#include "core/custom_allocator.h"

namespace doris {
class TLanceFileDesc;
} // namespace doris

namespace doris::format::lance {

enum class SearchKind { NORMAL, VECTOR, FULL_TEXT };

inline constexpr std::string_view LANCE_DISTANCE_COLUMN = "_distance";
inline constexpr std::string_view LANCE_SCORE_COLUMN = "_score";
inline constexpr std::string_view LANCE_ROW_ID_COLUMN = "_rowid";

// Fragment IDs identify physical coverage. Index segments are packed UUIDs for lance-c.
struct LanceSplit {
    static constexpr size_t UUID_SIZE = 16;
    DorisVector<uint64_t> fragment_ids;
    DorisVector<uint8_t> index_segment_uuids;

    Status parse_fragment_ids_and_segment_uuids(const TLanceFileDesc& split_params);
    size_t index_segment_count() const { return index_segment_uuids.size() / UUID_SIZE; }
};

} // namespace doris::format::lance
