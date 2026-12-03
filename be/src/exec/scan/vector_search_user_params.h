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
#include <string>

namespace doris {
#include "common/compile_check_begin.h"
// Constructed from session variables.
struct VectorSearchUserParams {
    int hnsw_ef_search = 32;
    bool hnsw_check_relative_distance = true;
    bool hnsw_bounded_queue = true;
    int ivf_nprobe = 32;
    // > 0: probe ceil(ratio * nlist) lists in each segment instead of the absolute ivf_nprobe.
    double ivf_nprobe_ratio = 0.0;
    int64_t ann_index_candidate_rows_threshold = 0;
    double ann_index_candidate_rows_percent_threshold = 0.3;

    bool operator==(const VectorSearchUserParams& other) const;

    bool should_fallback_ann_index_by_small_candidate(size_t candidate_rows,
                                                      size_t rows_of_segment) const;

    std::string to_string() const;
};
#include "common/compile_check_end.h"
} // namespace doris
