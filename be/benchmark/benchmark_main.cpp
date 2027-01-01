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

#include <benchmark/benchmark.h>

#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <vector>

#ifdef DORIS_BENCHMARK_HEADER
#include DORIS_BENCHMARK_HEADER
#else
#include "benchmark_analyzer.hpp"
#include "benchmark_array_range.hpp"
#include "benchmark_arrays_overlap.hpp"
#include "benchmark_arrow_validation.hpp"
#include "benchmark_binary_arithmetic.hpp"
#include "benchmark_bit_pack.hpp"
#include "benchmark_case_expr.hpp"
#include "benchmark_character_encoding.hpp"
#include "benchmark_column_array_view.hpp"
#include "benchmark_column_array_view_distance.hpp"
#include "benchmark_column_executor.hpp"
#include "benchmark_fastunion.hpp"
#include "benchmark_file_cache_evict_scan.hpp"
#include "benchmark_fmod.hpp"
#include "benchmark_gram_extractor.hpp"
#include "benchmark_hll_merge.hpp"
#include "benchmark_hybrid_set.hpp"
#include "benchmark_ip_prepared.hpp"
#include "benchmark_json_extract.hpp"
#include "benchmark_md5.hpp"
#include "benchmark_nullable_aggregation.hpp"
#include "benchmark_relative_day.hpp"
#include "benchmark_rowid_conversion.hpp"
#include "benchmark_runtime_in.hpp"
#include "benchmark_timestamptz_round.hpp"
#include "benchmark_variant_assembler.hpp"
#include "benchmark_zone_map_index.hpp"
#include "binary_cast_benchmark.hpp"
#include "parquet/benchmark_dictionary_id_compaction.hpp"
#include "parquet/benchmark_file_scanner_expr.hpp"
#include "parquet/benchmark_parquet_bound_raw_comparison.hpp"
#include "parquet/benchmark_parquet_decoder.hpp"
#include "parquet/benchmark_parquet_kernels.hpp"
#include "parquet/benchmark_parquet_reader.hpp"
#include "parquet/benchmark_parquet_selection.hpp"
#include "variant/benchmark_variant_arrow_input.hpp"
#include "variant/benchmark_variant_segment.hpp"
#endif

#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_string.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/memory/thread_mem_tracker_mgr.h"
#include "runtime/thread_context.h"

namespace doris { // change if need

static bool init_benchmark_config(const char* executable) {
    std::vector<std::filesystem::path> candidates;
    if (const char* doris_home = std::getenv("DORIS_HOME"); doris_home != nullptr) {
        candidates.emplace_back(std::filesystem::path(doris_home) / "conf" / "be.conf");
    }
    candidates.emplace_back(std::filesystem::current_path() / "conf" / "be.conf");
    const auto executable_dir = std::filesystem::absolute(executable).parent_path();
    candidates.emplace_back(executable_dir / ".." / ".." / "conf" / "be.conf");
    candidates.emplace_back(executable_dir / ".." / ".." / ".." / "conf" / "be.conf");
    for (const auto& candidate : candidates) {
        if (!std::filesystem::exists(candidate)) {
            continue;
        }
        if (std::getenv("DORIS_HOME") == nullptr) {
            const auto inferred_home = candidate.parent_path().parent_path().string();
            // be.conf contains paths relative to DORIS_HOME. Keep standalone benchmark launches
            // equivalent to build/test scripts after locating the same repository config.
            if (::setenv("DORIS_HOME", inferred_home.c_str(), 0) != 0) {
                return false;
            }
        }
        // Mutable config storage is populated by config::init. Reader benchmarks must use the
        // production defaults because zero-initialized safety limits reject every valid footer.
        return config::init(candidate.c_str(), false);
    }
    std::cerr << "Unable to find conf/be.conf for benchmark initialization\n";
    return false;
}

static void Example1(benchmark::State& state) {
    // init. dont time it.
    state.PauseTiming();
    Block block;
    DataTypePtr str_type = std::make_shared<DataTypeString>();
    std::vector<std::string> vals {100, "content"};
    state.ResumeTiming();

    // do test
    for ([[maybe_unused]] auto _ : state) {
        auto str_col = ColumnString::create();
        for (auto& v : vals) {
            str_col->insert_data(v.data(), v.size());
        }
        block.insert({std::move(str_col), str_type, "col"});
        benchmark::DoNotOptimize(block); // mark the watched target
    }
}
// could BENCHMARK many functions to compare them together.
BENCHMARK(Example1);
} // namespace doris

// Custom main: benchmarks that touch DataPage allocation require a Doris
// ThreadContext + mem tracker, otherwise the allocator throws E-7412. Mirrors
// the minimal subset of be/test/testutil/run_all_tests.cpp::main.
int main(int argc, char** argv) {
    if (!doris::init_benchmark_config(argv[0])) {
        return 1;
    }
    SCOPED_INIT_THREAD_CONTEXT();
    doris::ExecEnv::GetInstance()->init_mem_tracker();
    doris::thread_context()->thread_mem_tracker_mgr->init();
    auto bench_tracker = doris::MemTrackerLimiter::create_shared(
            doris::MemTrackerLimiter::Type::GLOBAL, "BE-BENCH");
    doris::thread_context()->thread_mem_tracker_mgr->attach_limiter_tracker(bench_tracker);
    doris::ExecEnv::set_tracking_memory(false);

    ::benchmark::Initialize(&argc, argv);
    if (::benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    ::benchmark::RunSpecifiedBenchmarks();
    ::benchmark::Shutdown();
    return 0;
}
