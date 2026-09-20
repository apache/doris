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

#include <optional>
#include <string>

#include "storage/olap_tuple.h"
#include "storage/row_cursor.h"

namespace doris {

// Unified key-range representation shared from OlapScanKeys down to SegmentIterator.
//
// nullopt represents an unbounded endpoint: lower == nullopt is -inf, upper == nullopt is +inf.
// Prefix invariant (matching RowCursor::encode_key_with_padding):
//   - a lower bound shorter than the full key means (lower_prefix, -inf)
//   - an upper bound shorter than the full key means (upper_prefix, +inf)
template <typename KeyT>
struct KeyRange {
    std::optional<KeyT> lower;
    std::optional<KeyT> upper;
    bool include_lower = false;
    bool include_upper = false;

    bool has_lower() const { return lower.has_value(); }
    bool has_upper() const { return upper.has_value(); }
};

using RawKeyRange = KeyRange<OlapTuple>;
using BoundKeyRange = KeyRange<RowCursor>;

inline std::string key_range_debug_string(const RawKeyRange& range) {
    std::string out;
    out.push_back(range.include_lower ? '[' : '(');
    out.append(range.lower.has_value() ? range.lower->debug_string() : "-inf");
    out.append(" : ");
    out.append(range.upper.has_value() ? range.upper->debug_string() : "+inf");
    out.push_back(range.include_upper ? ']' : ')');
    return out;
}

} // namespace doris
