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
#include <cstddef>
#include <cstdint>
#include <random>
#include <vector>

#include "exec/runtime_filter/runtime_int32_set.h"
#include "exprs/hybrid_set.h"

namespace doris {

template <typename Set>
static void insert_runtime_in_keys(Set& set, int32_t keys, int32_t stride) {
    for (int32_t i = 0; i < keys; ++i) {
        const int32_t key = i * stride - keys;
        set.insert(&key);
    }
}

template <typename Set>
static void BM_RuntimeInInt32RawProbe(benchmark::State& state) {
    const int32_t keys = static_cast<int32_t>(state.range(0));
    const int32_t stride = static_cast<int32_t>(state.range(1));
    constexpr size_t rows = 4096;
    Set set(false);
    insert_runtime_in_keys(set, keys, stride);

    std::minstd_rand rng(17);
    std::vector<int32_t> input(rows);
    std::vector<uint8_t> initial(rows);
    std::vector<uint8_t> expected(rows);
    for (size_t row = 0; row < rows; ++row) {
        const int32_t key = static_cast<int32_t>(rng() % keys) * stride - keys;
        // Use an equal hit/miss mix even when the build keys cover a very wide domain.
        input[row] = key + static_cast<int32_t>(row & 1);
        initial[row] = row % 5 != 0;
        expected[row] = initial[row] && (row & 1) == 0;
    }

    const auto* raw = reinterpret_cast<const uint8_t*>(input.data());
    auto matches = initial;
    // Check exact membership and build the optional index before timing steady-state probes.
    set.find_batch_raw_fixed(raw, rows, sizeof(int32_t), matches.data());
    if (matches != expected) {
        state.SkipWithError("Unexpected raw runtime IN results");
        return;
    }

    for (auto _ : state) {
        std::copy(initial.begin(), initial.end(), matches.begin());
        set.find_batch_raw_fixed(raw, rows, sizeof(int32_t), matches.data());
        benchmark::DoNotOptimize(matches.data());
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * rows);
}

template <typename Set>
static void BM_RuntimeInInt32ColdProbe(benchmark::State& state) {
    const auto keys = static_cast<int32_t>(state.range(0));
    const auto stride = static_cast<int32_t>(state.range(1));
    const auto rows = static_cast<size_t>(state.range(2));
    std::vector<int32_t> input(rows);
    std::vector<uint8_t> matches(rows);
    std::vector<uint8_t> expected(rows);
    for (size_t row = 0; row < rows; ++row) {
        input[row] = static_cast<int32_t>(row) * stride - keys + static_cast<int32_t>(row % 2);
        expected[row] = row % 2 == 0;
    }
    const auto* raw = reinterpret_cast<const uint8_t*>(input.data());
    for (auto _ : state) {
        state.PauseTiming();
        {
            Set set(false);
            insert_runtime_in_keys(set, keys, stride);
            std::fill(matches.begin(), matches.end(), 1);
            // Include any lazy index construction in the first probe's time.
            state.ResumeTiming();
            set.find_batch_raw_fixed(raw, rows, sizeof(int32_t), matches.data());
            benchmark::DoNotOptimize(matches.data());
            benchmark::ClobberMemory();
            state.PauseTiming();
        }
        state.ResumeTiming();
    }
    if (matches != expected) {
        state.SkipWithError("Unexpected cold raw runtime IN results");
        return;
    }
    state.SetItemsProcessed(state.iterations() * rows);
}

BENCHMARK_TEMPLATE(BM_RuntimeInInt32RawProbe, HybridSet<TYPE_INT>)
        ->Args({16, 2})
        ->Args({64, 2})
        ->Args({4096, 2})
        ->Args({4096, 4096})
        ->Unit(benchmark::kNanosecond);
BENCHMARK_TEMPLATE(BM_RuntimeInInt32RawProbe, RuntimeInt32Set)
        ->Args({16, 2})
        ->Args({64, 2})
        ->Args({4096, 2})
        ->Args({4096, 4096})
        ->Unit(benchmark::kNanosecond);
BENCHMARK_TEMPLATE(BM_RuntimeInInt32ColdProbe, HybridSet<TYPE_INT>)
        ->Args({40000, 32768, 1})
        ->Args({4096, 2, 4096})
        ->Unit(benchmark::kNanosecond);
BENCHMARK_TEMPLATE(BM_RuntimeInInt32ColdProbe, RuntimeInt32Set)
        ->Args({40000, 32768, 1})
        ->Args({4096, 2, 4096})
        ->Unit(benchmark::kNanosecond);

} // namespace doris
