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
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "parquet_benchmark_scenarios.h"

namespace doris::parquet_benchmark::boundary {

constexpr size_t ROWS = 16384;
constexpr size_t GROUP_ROWS = 4096;
constexpr size_t BATCH = 2048;
constexpr size_t LIMIT = 1000;

enum class Stage { OPEN, FIRST, SECOND, NEXT_GROUP, SCAN, PROJECT, PREDICATE_LIMIT };
enum class Nulls { STANDARD, NONE, ONE, TAIL, ALTERNATE, SPREAD, CLUSTER };
enum class Codec { NONE, SNAPPY, ZSTD };

struct Case {
    std::string name;
    Stage stage;
    size_t batch = BATCH;
    int width = 32;
    std::vector<int> columns {0, 1};
    Nulls nulls = Nulls::STANDARD;
    ValueType physical = ValueType::INT32;
    Codec codec = Codec::NONE;
    bool evict = false;
    int null_percent = 0;
    int pass_percent = 0;
    bool front = false;
    int row_id_column = -1;
};

// The floor differences distribute exactly the requested number of NULLs.
inline size_t predicate_nulls_before(const Case& c, size_t end) {
    const size_t count = ROWS * c.null_percent / 100;
    if (c.nulls == Nulls::SPREAD) {
        return end * count / ROWS;
    }
    const size_t group = end / GROUP_ROWS;
    const size_t preceding = group * count / (ROWS / GROUP_ROWS);
    const size_t group_nulls = (group + 1) * count / (ROWS / GROUP_ROWS) - preceding;
    return preceding + std::min(end % GROUP_ROWS, group_nulls);
}

inline bool is_null(const Case& c, size_t row) {
    switch (c.nulls) {
    case Nulls::NONE:
        return false;
    case Nulls::ONE:
        return row == ROWS / 2;
    case Nulls::TAIL: {
        const size_t batch = row / BATCH;
        const size_t n = (batch + 1) * 819 / (ROWS / BATCH) - batch * 819 / (ROWS / BATCH);
        return row % BATCH >= BATCH - n;
    }
    case Nulls::ALTERNATE:
        return row % 2 == 1;
    case Nulls::SPREAD:
    case Nulls::CLUSTER:
        return predicate_nulls_before(c, row + 1) != predicate_nulls_before(c, row);
    case Nulls::STANDARD:
        return row * 37 % 101 < 11;
    }
    throw std::logic_error("unknown boundary benchmark NULL layout");
}

inline size_t total_matches(const Case& c) {
    return (ROWS - ROWS * c.null_percent / 100) * c.pass_percent / 100;
}

// The match rate is conditional on a non-NULL predicate value. A NULL never matches.
inline bool predicate_matches(const Case& c, size_t row) {
    if (is_null(c, row)) {
        return false;
    }
    const size_t rank = row - predicate_nulls_before(c, row);
    const size_t matches = total_matches(c);
    if (c.front) {
        return rank < matches;
    }
    const size_t valid = ROWS - predicate_nulls_before(c, ROWS);
    return (rank + 1) * matches / valid != rank * matches / valid;
}

inline size_t expected_rows(const Case& c) {
    switch (c.stage) {
    case Stage::OPEN:
        return 0;
    case Stage::FIRST:
    case Stage::SECOND:
    case Stage::NEXT_GROUP:
        return BATCH;
    case Stage::SCAN:
    case Stage::PROJECT:
        return ROWS;
    case Stage::PREDICATE_LIMIT:
        return std::min(LIMIT, total_matches(c));
    }
    throw std::logic_error("unknown boundary benchmark stage");
}

inline std::vector<Case> cases() {
    std::vector<Case> out;
    for (auto [stage, label] : {std::pair {Stage::OPEN, "open"},
                                {Stage::FIRST, "first_batch"},
                                {Stage::SECOND, "second_batch"},
                                {Stage::NEXT_GROUP, "next_row_group"}}) {
        out.push_back({std::string("phase/") + label, stage});
    }
    for (size_t batch : {127, 128, 129, 256, 2048}) {
        for (auto [nulls, label] : {std::pair {Nulls::NONE, "none"},
                                    {Nulls::ONE, "one"},
                                    {Nulls::TAIL, "819_batch_tail"},
                                    {Nulls::ALTERNATE, "alternating_half"}}) {
            Case c {"null_boundary/" + std::to_string(batch) + "/" + label, Stage::SCAN};
            c.batch = batch;
            c.nulls = nulls;
            c.row_id_column = c.width - 1;
            c.columns.clear();
            for (int i = 0; i < c.width; ++i) {
                c.columns.push_back(i);
            }
            out.push_back(c);
        }
    }
    for (const bool evict : {false, true}) {
#ifndef __linux__
        if (evict) {
            continue;
        }
#endif
        for (int count : {2, 8}) {
            for (const bool spread : {false, true}) {
                Case c {"projection/" + std::to_string(count) +
                                (spread ? "_spread/" : "_adjacent/") +
                                (evict ? "evict_hint" : "warm"),
                        Stage::PROJECT};
                c.width = 64;
                c.evict = evict;
                c.columns.clear();
                for (int i = 0; i < count; ++i) {
                    c.columns.push_back(spread ? i * (c.width - 1) / (count - 1) : i);
                }
                out.push_back(c);
            }
        }
    }
    for (auto [physical, type] :
         {std::pair {ValueType::INT64, "plain_int64"}, {ValueType::DOUBLE, "bss_double"}}) {
        for (auto [codec, label] : {std::pair {Codec::NONE, "uncompressed"},
                                    {Codec::SNAPPY, "snappy"},
                                    {Codec::ZSTD, "zstd"}}) {
            for (auto [stage, op] :
                 {std::pair {Stage::FIRST, "first_batch"}, {Stage::SCAN, "scan"}}) {
                Case c {std::string("codec/") + type + "/" + label + "/" + op, stage};
                c.physical = physical;
                c.codec = codec;
                out.push_back(c);
            }
        }
    }
    for (int missing : {0, 1, 10, 50, 90, 100}) {
        for (int pass : {0, 1, 10, 50, 90, 100}) {
            if (missing == 100 && pass != 0) {
                continue;
            }
            for (const bool clustered : {false, true}) {
                if (clustered && (missing == 0 || missing == 100)) {
                    continue;
                }
                for (const bool front : {false, true}) {
                    if (front && (pass == 0 || pass == 100)) {
                        continue;
                    }
                    Case c {"predicate_limit/null_" + std::to_string(missing) +
                                    (clustered ? "_cluster" : "_spread") + "/pass_" +
                                    std::to_string(pass) + (front ? "_front" : "_spread"),
                            Stage::PREDICATE_LIMIT};
                    c.width = 2;
                    c.nulls = clustered ? Nulls::CLUSTER : Nulls::SPREAD;
                    c.null_percent = missing;
                    c.pass_percent = pass;
                    c.front = front;
                    out.push_back(c);
                }
            }
        }
    }
    return out;
}
} // namespace doris::parquet_benchmark::boundary
