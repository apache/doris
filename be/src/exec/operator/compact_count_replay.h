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

#include <memory>

#include "exec/common/agg_utils.h"

namespace doris {

// One writer per task until EOS. Afterwards the existing bucket CAS lock
// protects one reader per bucket, including any suspended Top-K output.
class CompactCountReplay {
public:
    CompactCountReplay(int tasks, int buckets, uint32_t k);
    ~CompactCountReplay();

    struct Staged {
        size_t records = 0;
        size_t bytes = 0;
    };
    Staged append(int task, const IColumn& column, uint32_t rows);
    uint64_t finish(int task);

    struct Replayed {
        uint64_t rows = 0;
        uint64_t kept = 0;
    };
    Replayed replay(int bucket, BucketedStringHashMap& table) const;
    void release(int bucket);

private:
    struct State;
    std::unique_ptr<State> _state;
};

} // namespace doris
