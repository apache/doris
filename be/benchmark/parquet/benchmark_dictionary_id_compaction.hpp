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

#include <benchmark/benchmark.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <numeric>
#include <vector>

#include "format_v2/parquet/reader/native/common.h"

namespace doris::parquet_benchmark {
namespace dictionary_id_compaction {

// Synthetic range-copy baseline for already-decoded IDs. It models the previous fragmented
// branch's planning and compaction only when that branch would bulk-decode the fragment.
// At 4,096 rows the clustered masks and the 1% and 90% interleaved masks would previously
// use direct range decoding, so their scores do not quantify a reader-level improvement.
inline size_t compact_with_ranges(format::parquet::native::ColumnSelectVector& selection,
                                  uint32_t* ids) {
    using SelectVector = format::parquet::native::ColumnSelectVector;
    ParquetSelection ranges;
    SelectVector::DataReadType type;
    size_t pos = 0;
    while (const size_t count = selection.get_next_run<true>(&type)) {
        if (type == SelectVector::CONTENT) {
            ranges.ranges.push_back({.first = pos, .count = count});
        }
        pos += count;
    }
    size_t kept = 0;
    for (const auto& range : ranges.ranges) {
        if (range.count <= 4) {
            for (size_t i = 0; i < range.count; ++i) {
                ids[kept + i] = ids[range.first + i];
            }
        } else {
            std::memmove(ids + kept, ids + range.first, range.count * sizeof(uint32_t));
        }
        kept += range.count;
    }
    return kept;
}

inline void benchmark_compaction(benchmark::State& state, bool direct) {
    constexpr size_t rows = 4096;
    const size_t keep_percent = state.range(0);
    const bool interleaved = state.range(1) != 0;
    std::array<uint8_t, rows> mask {};
    std::array<uint32_t, rows> input;
    std::iota(input.begin(), input.end(), uint32_t {0});
    std::vector<uint32_t> expected;
    for (size_t pos = 0; pos < rows; ++pos) {
        const bool keep =
                interleaved ? (pos * 37) % 100 < keep_percent : pos < rows * keep_percent / 100;
        mask[pos] = keep;
        if (keep) {
            expected.push_back(input[pos]);
        }
    }

    format::parquet::native::FilterMap filter;
    if (auto status = filter.init(mask.data(), mask.size(), false); !status.ok()) {
        state.SkipWithError(status.to_string().c_str());
        return;
    }
    const std::vector<uint16_t> null_runs {rows};
    format::parquet::native::ColumnSelectVector selection;
    auto ids = input;
    size_t kept = 0;
    for (auto _ : state) {
        state.PauseTiming();
        ids = input;
        state.ResumeTiming();
        if (auto status = selection.init(null_runs, rows, nullptr, &filter, 0); !status.ok()) {
            state.SkipWithError(status.to_string().c_str());
            return;
        }
        kept = direct ? selection.compact_non_null_indices(ids)
                      : compact_with_ranges(selection, ids.data());
        benchmark::DoNotOptimize(kept);
        benchmark::ClobberMemory();
    }
    if (kept != expected.size() || !std::equal(expected.begin(), expected.end(), ids.begin())) {
        state.SkipWithError("Unexpected dictionary ID selection");
        return;
    }
    state.SetItemsProcessed(state.iterations() * rows);
}

BENCHMARK_CAPTURE(benchmark_compaction, DictionaryIdsSyntheticRangeCopy, false)
        ->ArgsProduct({{1, 10, 50, 90}, {0, 1}})
        ->ArgNames({"keep_pct", "interleaved"});
BENCHMARK_CAPTURE(benchmark_compaction, DictionaryIdsInPlace, true)
        ->ArgsProduct({{1, 10, 50, 90}, {0, 1}})
        ->ArgNames({"keep_pct", "interleaved"});

} // namespace dictionary_id_compaction
} // namespace doris::parquet_benchmark
