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
#include <bitset>
#include <numeric>
#include <random>
#include <stdexcept>
#include <unordered_set>
#include <utility>

#include "parquet_benchmark_scenarios.h"

namespace doris::parquet_benchmark::reader_detail {

constexpr size_t READER_ROWS = 1UL << 14;
constexpr size_t READER_ROW_GROUP_ROWS = 1UL << 12;

inline bool is_null_row(size_t row, int null_percent, Pattern pattern) {
    if (null_percent <= 0) {
        return false;
    }
    if (pattern == Pattern::ALTERNATING) {
        constexpr size_t NULL_PERIOD = 101;
        const size_t null_slots = (static_cast<size_t>(null_percent) * NULL_PERIOD + 99) / 100;
        return (row * 37) % NULL_PERIOD < null_slots;
    }
    constexpr size_t CLUSTER_ROWS = 1024;
    return row % CLUSTER_ROWS < CLUSTER_ROWS * static_cast<size_t>(null_percent) / 100;
}

constexpr size_t LAYOUT_BATCH_ROWS = 2048;

inline bool is_null_row(size_t row, const ReaderScenario& scenario) {
    const size_t n = scenario.null_rows;
    const size_t batch = row / LAYOUT_BATCH_ROWS;
    const size_t pos = row % LAYOUT_BATCH_ROWS;
    constexpr size_t batches = READER_ROWS / LAYOUT_BATCH_ROWS;
    const size_t in_batch = (batch + 1) * n / batches - batch * n / batches;
    switch (scenario.null_layout) {
    case NullLayout::SPREAD:
        return (row + 1) * n / READER_ROWS != row * n / READER_ROWS;
    case NullLayout::SHUFFLED: {
        // Fisher-Yates with a fixed engine and explicit index mapping is portable across libraries.
        static const auto ranks = [] {
            std::array<size_t, READER_ROWS> values;
            std::iota(values.begin(), values.end(), size_t {0});
            std::mt19937_64 generator(20261211);
            for (size_t i = values.size(); i > 1; --i) {
                std::swap(values[i - 1], values[generator() % i]);
            }
            return values;
        }();
        return ranks[row] < n;
    }
    case NullLayout::BATCH_HEAD:
        return pos < in_batch;
    case NullLayout::BATCH_MIDDLE: {
        const size_t start = (LAYOUT_BATCH_ROWS - in_batch + 1) / 2;
        return pos >= start && pos < start + in_batch;
    }
    case NullLayout::BATCH_TAIL:
        return pos >= LAYOUT_BATCH_ROWS - in_batch;
    case NullLayout::SHORT_CLUSTERS: {
        constexpr size_t stripe = 256;
        constexpr size_t stripes = READER_ROWS / stripe;
        const size_t k = row / stripe;
        const size_t size = (k + 1) * n / stripes - k * n / stripes;
        // Move the start within each stripe so adjacent batches differ in alignment.
        const size_t start = ((k * 37 + 19) % (stripe - size + 1));
        return row % stripe >= start && row % stripe < start + size;
    }
    case NullLayout::FILE_CLUSTER: {
        const size_t start = (READER_ROWS - n + 1) / 2;
        return row >= start && row < start + n;
    }
    default:
        return is_null_row(row, scenario.null_percent, scenario.null_pattern);
    }
}

inline std::vector<ReaderScenario> null_layout_scenarios() {
    std::vector<ReaderScenario> cases;
    for (auto scenario : reader_scenarios()) {
        if (scenario.operation != ReaderOperation::FULL_SCAN) {
            continue;
        }
        if (scenario.encoding == Encoding::BYTE_STREAM_SPLIT) {
            scenario.value_type = ValueType::FLOAT;
        }
        for (size_t count : {0, 1, 8, 16, 164, 819, 1638, 4096, 8192, 12288, 14746, 15565, 16220,
                             16368, 16376, 16383, 16384}) {
            std::unordered_set<std::bitset<READER_ROWS>> masks;
            for (auto layout : {NullLayout::SPREAD, NullLayout::SHUFFLED, NullLayout::BATCH_HEAD,
                                NullLayout::BATCH_MIDDLE, NullLayout::BATCH_TAIL,
                                NullLayout::FILE_CLUSTER, NullLayout::SHORT_CLUSTERS}) {
                scenario.null_rows = count;
                scenario.null_layout = layout;
                std::bitset<READER_ROWS> mask;
                for (size_t row = 0; row < READER_ROWS; ++row) {
                    mask[row] = is_null_row(row, scenario);
                }
                // Some layouts coincide at a given density. Register the first name for each mask.
                if (masks.insert(mask).second) {
                    cases.push_back(scenario);
                }
            }
        }
    }
    return cases;
}

inline std::string null_layout_name(NullLayout layout) {
    switch (layout) {
    case NullLayout::SPREAD:
        return "spread";
    case NullLayout::SHUFFLED:
        return "shuffled";
    case NullLayout::BATCH_HEAD:
        return "batch_head";
    case NullLayout::BATCH_MIDDLE:
        return "batch_middle";
    case NullLayout::BATCH_TAIL:
        return "batch_tail";
    case NullLayout::FILE_CLUSTER:
        return "file_cluster";
    case NullLayout::SHORT_CLUSTERS:
        return "short_clusters";
    default:
        throw std::logic_error("unknown NULL layout");
    }
}

} // namespace doris::parquet_benchmark::reader_detail
