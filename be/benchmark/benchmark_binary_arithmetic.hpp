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

#include <cstdint>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <utility>

#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/function_context.h"

namespace doris {
namespace {

constexpr size_t kBinaryArithmeticRows = 4096;

// Drives one binary arithmetic function on a prepared two-column block.
// Constructed outside the timed loop; run_once is the measured unit.
struct BinaryArithmeticRunner {
    Block block;
    FunctionBasePtr func;
    std::unique_ptr<FunctionContext> ctx;
    uint32_t result_idx;

    BinaryArithmeticRunner(const std::string& name, ColumnPtr col_a, DataTypePtr type_a,
                           ColumnPtr col_b, DataTypePtr type_b, DataTypePtr res_type) {
        block.insert({std::move(col_a), type_a, "a"});
        block.insert({std::move(col_b), type_b, "b"});
        func = SimpleFunctionFactory::instance().get_function(
                name, block.get_columns_with_type_and_name(), res_type);
        if (func == nullptr) {
            throw std::runtime_error(name + " not found for benchmark argument types");
        }
        ctx = FunctionContext::create_context(nullptr, res_type, {type_a, type_b});
        if (!func->open(ctx.get(), FunctionContext::FunctionStateScope::FRAGMENT_LOCAL).ok() ||
            !func->open(ctx.get(), FunctionContext::FunctionStateScope::THREAD_LOCAL).ok()) {
            throw std::runtime_error(name + " open failed");
        }
        block.insert({nullptr, res_type, "result"});
        result_idx = block.columns() - 1;
    }

    void run_once(size_t rows) {
        Status st = func->execute(ctx.get(), block, {0, 1}, result_idx, rows);
        if (!st.ok()) {
            throw std::runtime_error(st.to_string());
        }
        benchmark::DoNotOptimize(block.get_by_position(result_idx).column);
    }
};

ColumnPtr make_int64_bench_column(size_t rows, uint64_t seed) {
    auto col = ColumnVector<TYPE_BIGINT>::create(rows);
    std::mt19937_64 rng(seed);
    std::uniform_int_distribution<int64_t> dist(1, 999'999);
    auto& data = col->get_data();
    for (size_t i = 0; i < rows; ++i) {
        data[i] = dist(rng);
    }
    return col;
}

// Share the input as in SELECT x, x DIV 7. A negative density selects a
// plain column and zero selects a nullable column with no NULLs.
ColumnPtr nullable_bench_input(const ColumnPtr& values, int64_t density) {
    if (density < 0) {
        return values;
    }
    auto mask = ColumnUInt8::create(values->size());
    std::mt19937_64 rng(0x6002);
    std::bernoulli_distribution is_null(density / 100.0);
    for (auto& flag : mask->get_data()) {
        flag = is_null(rng);
    }
    return ColumnNullable::create(values, std::move(mask));
}

void BM_integer_div_mod(benchmark::State& state, const char* name, bool const_divisor) {
    auto type = std::make_shared<DataTypeInt64>();
    auto nullable = make_nullable(type);
    auto values = make_int64_bench_column(kBinaryArithmeticRows, 0x6001);
    auto left = nullable_bench_input(values, state.range(0));
    ColumnPtr right;
    if (const_divisor) {
        right = ColumnConst::create(ColumnInt64::create(1, 7), kBinaryArithmeticRows);
    } else {
        right = make_int64_bench_column(kBinaryArithmeticRows, 0x6003);
    }
    BinaryArithmeticRunner runner(name, left, state.range(0) >= 0 ? nullable : type,
                                  std::move(right), type, nullable);
    for ([[maybe_unused]] auto _ : state) {
        runner.run_once(kBinaryArithmeticRows);
    }
    state.SetItemsProcessed(state.iterations() * kBinaryArithmeticRows);
}

BENCHMARK_CAPTURE(BM_integer_div_mod, mod_const, "mod", true)->Arg(-1)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK_CAPTURE(BM_integer_div_mod, mod_vector, "mod", false)->Arg(-1)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK_CAPTURE(BM_integer_div_mod, pmod_const, "pmod", true)->Arg(-1)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK_CAPTURE(BM_integer_div_mod, pmod_vector, "pmod", false)->Arg(-1)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK_CAPTURE(BM_integer_div_mod, div_const, "int_divide", true)
        ->Arg(-1)
        ->Arg(0)
        ->Arg(1)
        ->Arg(50);
BENCHMARK_CAPTURE(BM_integer_div_mod, div_vector, "int_divide", false)
        ->Arg(-1)
        ->Arg(0)
        ->Arg(1)
        ->Arg(50);

ColumnPtr make_double_bench_column(uint64_t seed) {
    auto data = ColumnFloat64::create(kBinaryArithmeticRows);
    std::mt19937_64 rng(seed);
    std::uniform_real_distribution<double> dist(2.0, 1000.0);
    for (auto& x : data->get_data()) {
        x = dist(rng);
    }
    return data;
}

void BM_double_mod(benchmark::State& state, const char* name, bool const_divisor) {
    auto type = std::make_shared<DataTypeFloat64>();
    auto nullable = make_nullable(type);
    const auto values = make_double_bench_column(0x6004);
    const auto left = nullable_bench_input(values, state.range(0));
    ColumnPtr right = const_divisor ? ColumnConst::create(ColumnFloat64::create(1, 7.0),
                                                          kBinaryArithmeticRows)
                                    : make_double_bench_column(0x6005);
    BinaryArithmeticRunner runner(name, left, state.range(0) >= 0 ? nullable : type,
                                  std::move(right), type, nullable);
    for ([[maybe_unused]] auto _ : state) {
        runner.run_once(kBinaryArithmeticRows);
    }
    state.SetItemsProcessed(state.iterations() * kBinaryArithmeticRows);
}

BENCHMARK_CAPTURE(BM_double_mod, mod_const, "mod", true)->Arg(-1)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK_CAPTURE(BM_double_mod, mod_vector, "mod", false)->Arg(-1)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK_CAPTURE(BM_double_mod, pmod_const, "pmod", true)->Arg(-1)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK_CAPTURE(BM_double_mod, pmod_vector, "pmod", false)->Arg(-1)->Arg(0)->Arg(1)->Arg(50);

void BM_nullable_math(benchmark::State& state, const std::string& name, bool const_base = false) {
    const size_t size = kBinaryArithmeticRows;
    auto type = std::make_shared<DataTypeFloat64>();
    auto nullable = make_nullable(type);
    const auto values = make_double_bench_column(0x6004);
    Block block;
    ColumnNumbers args;
    if (name == "log" || name == "atan2") {
        // Use independent buffers and values for the two vector operands.
        ColumnPtr first = const_base ? ColumnConst::create(ColumnFloat64::create(1, 10.0), size)
                                     : make_double_bench_column(0x6005);
        args.push_back(0);
        block.insert({std::move(first), type, "a"});
    }
    args.push_back(block.columns());
    auto input_type = state.range(0) < 0 ? type : nullable;
    block.insert({nullable_bench_input(values, state.range(0)), input_type, "x"});
    auto result_type = name == "atan2" ? input_type : nullable;
    auto func = SimpleFunctionFactory::instance().get_function(
            name, block.get_columns_with_type_and_name(), result_type);
    const auto result = block.columns();
    block.insert({nullptr, result_type, "result"});
    for ([[maybe_unused]] auto _ : state) {
        auto st = func->execute(nullptr, block, args, result, size);
        if (!st.ok()) {
            throw std::runtime_error(st.to_string());
        }
        benchmark::DoNotOptimize(block.get_by_position(result).column);
    }
    state.SetItemsProcessed(state.iterations() * size);
}

BENCHMARK_CAPTURE(BM_nullable_math, ln, "ln")->Arg(-1)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK_CAPTURE(BM_nullable_math, log_const, "log", true)->Arg(-1)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK_CAPTURE(BM_nullable_math, log_vector, "log")->Arg(-1)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK_CAPTURE(BM_nullable_math, atan2, "atan2")->Arg(-1)->Arg(0)->Arg(1)->Arg(50);

// The left operand is all NULL. Reading the clean nullable divisor would
// require scanning its entire mask before returning the same constant NULL.
void BM_all_null_dividend(benchmark::State& state, const char* name) {
    const size_t rows = kBinaryArithmeticRows;
    auto type = make_nullable(std::make_shared<DataTypeInt64>());
    auto left = nullable_bench_input(ColumnInt64::create(rows, 1), 100);
    auto right = nullable_bench_input(ColumnInt64::create(rows, 7), 0);
    BinaryArithmeticRunner runner(name, std::move(left), type, std::move(right), type, type);
    for ([[maybe_unused]] auto _ : state) {
        runner.run_once(rows);
    }
    state.SetItemsProcessed(state.iterations() * rows);
}

BENCHMARK_CAPTURE(BM_all_null_dividend, div, "int_divide");
BENCHMARK_CAPTURE(BM_all_null_dividend, mod, "mod");
BENCHMARK_CAPTURE(BM_all_null_dividend, pmod, "pmod");

void run_nullable_scalar(benchmark::State& state, const char* name, Block& block,
                         const DataTypePtr& result_type) {
    ColumnNumbers args;
    for (uint32_t i = 0; i < block.columns(); ++i) {
        args.push_back(i);
    }
    auto func = SimpleFunctionFactory::instance().get_function(
            name, block.get_columns_with_type_and_name(), result_type);
    const auto result = block.columns();
    block.insert({nullptr, result_type, "result"});
    for ([[maybe_unused]] auto _ : state) {
        auto st = func->execute(nullptr, block, args, result, kBinaryArithmeticRows);
        if (!st.ok()) {
            throw std::runtime_error(st.to_string());
        }
        benchmark::DoNotOptimize(block.get_by_position(result).column);
    }
    state.SetItemsProcessed(state.iterations() * kBinaryArithmeticRows);
}

// Keep a second reference as a scan block would. Compare a clean batch with one
// NULL in 4096 rows, where copying the whole input costs the most per NULL.
ColumnPtr sparse_bench_input(ColumnPtr values, bool one_null) {
    auto mask = ColumnUInt8::create(kBinaryArithmeticRows, 0);
    if (one_null) {
        mask->get_data()[kBinaryArithmeticRows / 2] = 1;
    }
    return ColumnNullable::create(std::move(values), std::move(mask));
}

void BM_shared_format_number(benchmark::State& state) {
    const auto input = sparse_bench_input(make_double_bench_column(0x6006), state.range(0));
    Block block;
    block.insert({input, make_nullable(std::make_shared<DataTypeFloat64>()), "x"});
    run_nullable_scalar(state, "format_number", block,
                        make_nullable(std::make_shared<DataTypeString>()));
}

void BM_shared_months_between(benchmark::State& state) {
    auto type = make_nullable(std::make_shared<DataTypeDateV2>());
    auto make_date = [&] {
        return sparse_bench_input(
                ColumnDateV2::create(kBinaryArithmeticRows, ColumnDateV2::default_value()),
                state.range(0));
    };
    const auto lhs = make_date();
    const auto rhs = make_date();
    const auto round =
            sparse_bench_input(ColumnUInt8::create(kBinaryArithmeticRows, 1), state.range(0));
    Block block;
    block.insert({lhs, type, "lhs"});
    block.insert({rhs, type, "rhs"});
    block.insert({round, make_nullable(std::make_shared<DataTypeBool>()), "round_off"});
    run_nullable_scalar(state, "months_between", block,
                        make_nullable(std::make_shared<DataTypeFloat64>()));
}

void BM_shared_float_mod(benchmark::State& state) {
    auto type = std::make_shared<DataTypeFloat32>();
    auto nullable = make_nullable(type);
    const auto left =
            sparse_bench_input(ColumnFloat32::create(kBinaryArithmeticRows, 5.5f), state.range(0));
    BinaryArithmeticRunner runner(
            "fmod", left, nullable,
            ColumnConst::create(ColumnFloat32::create(1, 2.0f), kBinaryArithmeticRows), type,
            nullable);
    for ([[maybe_unused]] auto _ : state) {
        runner.run_once(kBinaryArithmeticRows);
    }
    state.SetItemsProcessed(state.iterations() * kBinaryArithmeticRows);
}

void BM_two_constant_div(benchmark::State& state) {
    auto type = std::make_shared<DataTypeInt64>();
    Block block;
    block.insert(
            {ColumnConst::create(ColumnInt64::create(1, 42), kBinaryArithmeticRows), type, "a"});
    block.insert(
            {ColumnConst::create(ColumnInt64::create(1, 7), kBinaryArithmeticRows), type, "b"});
    run_nullable_scalar(state, "int_divide", block, make_nullable(type));
}

BENCHMARK(BM_shared_format_number)->Arg(0)->Arg(1);
BENCHMARK(BM_shared_months_between)->Arg(0)->Arg(1);
BENCHMARK(BM_shared_float_mod)->Arg(0)->Arg(1);
BENCHMARK(BM_two_constant_div);

// Keep concatenation cheap to isolate the cost of checking five nullable arguments.
void BM_nullable_export_set(benchmark::State& state) {
    const size_t rows = kBinaryArithmeticRows;
    Block block;
    auto text = make_nullable(std::make_shared<DataTypeString>());
    block.insert({nullable_bench_input(ColumnInt128::create(rows, 1), state.range(0)),
                  make_nullable(std::make_shared<DataTypeInt128>()), "bits"});
    for (const char* name : {"on", "off", "sep"}) {
        auto strings = ColumnString::create();
        strings->insert_many_defaults(rows);
        block.insert({nullable_bench_input(std::move(strings), 0), text, name});
    }
    block.insert({nullable_bench_input(ColumnInt32::create(rows, 1), 0),
                  make_nullable(std::make_shared<DataTypeInt32>()), "count"});
    run_nullable_scalar(state, "export_set", block, text);
}

void BM_nullable_uniform(benchmark::State& state) {
    const size_t rows = kBinaryArithmeticRows;
    Block block;
    auto type = std::make_shared<DataTypeInt64>();
    auto nullable = make_nullable(type);
    block.insert({ColumnConst::create(ColumnInt64::create(1, 1), rows), type, "min"});
    block.insert({ColumnConst::create(ColumnInt64::create(1, 100), rows), type, "max"});
    block.insert({nullable_bench_input(make_int64_bench_column(rows, 42), state.range(0)), nullable,
                  "seed"});
    run_nullable_scalar(state, "uniform", block, nullable);
}

void BM_nullable_width_bucket(benchmark::State& state) {
    const size_t rows = kBinaryArithmeticRows;
    Block block;
    auto type = std::make_shared<DataTypeInt64>();
    auto nullable = make_nullable(type);
    // Two mixed masks, then either a clean upper bound or an all-NULL upper bound.
    block.insert({nullable_bench_input(ColumnInt64::create(rows, 5), 10), nullable, "x"});
    block.insert({nullable_bench_input(ColumnInt64::create(rows, 0), 20), nullable, "lo"});
    block.insert(
            {nullable_bench_input(ColumnInt64::create(rows, 10), state.range(0)), nullable, "hi"});
    block.insert({ColumnConst::create(ColumnInt64::create(1, 10), rows), type, "count"});
    run_nullable_scalar(state, "width_bucket", block, nullable);
}

BENCHMARK(BM_nullable_export_set)->Arg(0)->Arg(1)->Arg(50);
BENCHMARK(BM_nullable_uniform)->Arg(0)->Arg(50);
BENCHMARK(BM_nullable_width_bucket)->Arg(0)->Arg(100);

} // namespace
} // namespace doris
