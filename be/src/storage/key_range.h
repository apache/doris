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

#include <algorithm>
#include <cstddef>
#include <optional>
#include <string>

#include "storage/olap_tuple.h"

namespace doris {

// Unified key-range representation shared from OlapScanKeys down to SegmentIterator.
//
// nullopt represents an unbounded endpoint: lower == nullopt is -inf, upper == nullopt is +inf.
// Prefix invariant (matching OlapTuple::encode_key_with_padding):
//   - a lower bound shorter than the full key means (lower_prefix, -inf)
//   - an upper bound shorter than the full key means (upper_prefix, +inf)
struct KeyRange {
    std::optional<OlapTuple> lower;
    std::optional<OlapTuple> upper;
    bool include_lower = false;
    bool include_upper = false;

    bool has_lower() const { return lower.has_value(); }
    bool has_upper() const { return upper.has_value(); }

    std::string debug_string() const {
        std::string out;
        out.push_back(include_lower ? '[' : '(');
        out.append(lower.has_value() ? lower->debug_string() : "-inf");
        out.append(" : ");
        out.append(upper.has_value() ? upper->debug_string() : "+inf");
        out.push_back(include_upper ? ']' : ')');
        return out;
    }
};

// Compare the common leading columns of two key tuples (NULL < non-NULL).
inline int compare_row_key(const OlapTuple& lhs, const OlapTuple& rhs) {
    const size_t cmp_cids = std::min(lhs.size(), rhs.size());
    for (size_t cid = 0; cid < cmp_cids; ++cid) {
        const auto& lf = lhs.get_field(cid);
        const auto& rf = rhs.get_field(cid);
        if (lf.is_null() != rf.is_null()) {
            return lf.is_null() ? -1 : 1;
        }
        if (lf.is_null()) {
            continue;
        }
        auto cmp = lf <=> rf;
        if (cmp < 0) {
            return -1;
        }
        if (cmp > 0) {
            return 1;
        }
    }
    return 0;
}

} // namespace doris
