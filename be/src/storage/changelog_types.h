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
#include <limits>

namespace doris {

// The value is persisted into changelog data, so keep it stable.
enum class ChangelogOp : int64_t { APPEND = 0, UPDATE = 1, DELETE = 2, UNKNOWN = 3 };

namespace changelog {

// A live predecessor in this transaction has no independently visible commit TSO.
// Matches TSOTimestamp.UNBOUNDED_TSO, greater than every allocated TSO.
inline constexpr int64_t SAME_TXN_PREDECESSOR_TSO = std::numeric_limits<int64_t>::max();

enum class StreamChangeOp : int64_t {
    INSERT = 0,
    DELETE = 1,
    UPDATE_BEFORE = 2,
    UPDATE_AFTER = 3,
};

} // namespace changelog
} // namespace doris
