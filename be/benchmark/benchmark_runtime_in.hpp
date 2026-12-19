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
#include "exprs/block_bloom_filter.hpp"
#include "exprs/hybrid_set.h"

namespace doris {

template <typename Key = int32_t, typename Set>
static void insert_runtime_in_keys(Set& set, int32_t keys, int32_t stride) {
    for (int32_t i = 0; i < keys; ++i) {
        const Key key = static_cast<Key>(i) * stride - keys;
        set.insert(&key);
    }
}

template <typename Set, typename Key = int32_t>
static void BM_RuntimeInRawProbe(benchmark::State& state) {
    const int32_t keys = static_cast<int32_t>(state.range(0));
    const int32_t stride = static_cast<int32_t>(state.range(1));
    constexpr size_t rows = 4096;
    Set set(false);
    insert_runtime_in_keys<Key>(set, keys, stride);

    std::minstd_rand rng(17);
    std::vector<Key> input(rows);
    std::vector<uint8_t> initial(rows);
    std::vector<uint8_t> expected(rows);
    // Compare equal hit/miss mixes with uniform probes across a sparse key domain.
    for (size_t row = 0; row < rows; ++row) {
        const int32_t offset = state.range(2) == 0 ? static_cast<int32_t>(rng() % keys) * stride +
                                                             static_cast<int32_t>(row & 1)
                                                   : static_cast<int32_t>(rng() % (keys * stride));
        input[row] = offset - keys;
        initial[row] = row % 5 != 0;
        expected[row] = initial[row] && offset % stride == 0;
    }

    const auto* raw = reinterpret_cast<const uint8_t*>(input.data());
    auto matches = initial;
    // Check exact membership and build the optional index before timing steady-state probes.
    set.find_batch_raw_fixed(raw, rows, sizeof(Key), matches.data());
    if (matches != expected) {
        state.SkipWithError("Unexpected raw runtime IN results");
        return;
    }

    for (auto _ : state) {
        std::copy(initial.begin(), initial.end(), matches.begin());
        set.find_batch_raw_fixed(raw, rows, sizeof(Key), matches.data());
        benchmark::DoNotOptimize(matches);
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
        input[row] =
                static_cast<int32_t>(row % keys) * stride - keys + static_cast<int32_t>(row % 2);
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
            benchmark::DoNotOptimize(matches);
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

BENCHMARK_TEMPLATE(BM_RuntimeInRawProbe, HybridSet<TYPE_INT>)
        ->Args({16, 2, 0})
        ->Args({64, 2, 0})
        ->Args({4096, 2, 0})
        ->Args({4096, 4096, 0})
        ->Args({800, 1000, 1})
        ->Args({1000, 1200, 1})
        ->Args({32000, 25, 1})
        ->Unit(benchmark::kNanosecond);
BENCHMARK_TEMPLATE(BM_RuntimeInRawProbe, RuntimeInt32Set)
        ->Args({16, 2, 0})
        ->Args({64, 2, 0})
        ->Args({4096, 2, 0})
        ->Args({4096, 4096, 0})
        ->Args({800, 1000, 1})
        ->Args({1000, 1200, 1})
        ->Args({32000, 25, 1})
        ->Unit(benchmark::kNanosecond);
BENCHMARK_TEMPLATE(BM_RuntimeInRawProbe, HybridSet<TYPE_BIGINT>, int64_t)
        ->Args({32000, 128, 1})
        ->Args({4096, 4096, 0})
        ->Unit(benchmark::kNanosecond);
BENCHMARK_TEMPLATE(BM_RuntimeInRawProbe, RuntimeInt64Set, int64_t)
        ->Args({32000, 128, 1})
        ->Args({4096, 4096, 0})
        ->Unit(benchmark::kNanosecond);
BENCHMARK_TEMPLATE(BM_RuntimeInInt32ColdProbe, HybridSet<TYPE_INT>)
        ->Args({40000, 32768, 1})
        ->Args({4096, 2, 4096})
        ->Args({1000, 1200, 4096})
        ->Unit(benchmark::kNanosecond);
BENCHMARK_TEMPLATE(BM_RuntimeInInt32ColdProbe, RuntimeInt32Set)
        ->Args({40000, 32768, 1})
        ->Args({4096, 2, 4096})
        ->Args({1000, 1200, 4096})
        ->Unit(benchmark::kNanosecond);

template <bool Batch>
static void BM_RuntimeBloomInt32(benchmark::State& state) {
    const size_t rows = state.range(0);
    BlockBloomFilter filter;
    if (!filter.init(20, 0).ok()) {
        state.SkipWithError("Could not initialize the Bloom filter");
        return;
    }
    for (uint32_t value = 0; value < 1200000; value += 13) {
        filter.insert(value);
    }
    std::minstd_rand rng(19);
    std::vector<uint32_t> input(rows);
    std::vector<uint8_t> expected(rows);
    std::vector<uint8_t> matches(rows);
    for (size_t row = 0; row < rows; ++row) {
        input[row] = rng() % 1200000;
        expected[row] = filter.find(input[row]);
    }
    auto probe = [&] {
        if constexpr (Batch) {
            filter.find_uint32_batch(reinterpret_cast<const uint8_t*>(input.data()), rows,
                                     matches.data());
        } else {
            for (size_t row = 0; row < rows; ++row) {
                matches[row] &= filter.find(input[row]) ? 1 : 0;
            }
        }
    };
    std::fill(matches.begin(), matches.end(), 1);
    probe();
    if (matches != expected) {
        state.SkipWithError("Unexpected raw Bloom results");
        return;
    }
    for (auto _ : state) {
        std::fill(matches.begin(), matches.end(), 1);
        probe();
        benchmark::DoNotOptimize(matches);
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * rows);
}

BENCHMARK_TEMPLATE(BM_RuntimeBloomInt32, false)->Arg(32)->Arg(4096);
BENCHMARK_TEMPLATE(BM_RuntimeBloomInt32, true)->Arg(32)->Arg(4096);

} // namespace doris
