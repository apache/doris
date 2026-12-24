// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <benchmark/benchmark.h>

#include "exprs/function/function_ip.h"

namespace doris::ip_prepared_bench {

using ExecutorFunction = FunctionIPv4StringToNum<IPConvertExceptionMode::Null>;

// Preserve the previous function body, including input materialization and
// nullable wrapping, so both implementations use the same function boundary.
// Retain the materialized null map before releasing its nullable wrapper.
class OriginalFunction : public ExecutorFunction {
public:
    Status execute_impl(FunctionContext*, Block& block, const ColumnNumbers& arguments,
                        uint32_t result, size_t) const override {
        ColumnPtr column =
                block.get_by_position(arguments[0]).column->convert_to_full_column_if_const();
        ColumnPtr null_map_column;
        const NullMap* null_map = nullptr;
        if (const auto* nullable = check_and_get_column<ColumnNullable>(column.get())) {
            null_map_column = nullable->get_null_map_column_ptr();
            null_map = &nullable->get_null_map_data();
            column = nullable->get_nested_column_ptr();
        }
        auto output = convert_to_ipv4<IPConvertExceptionMode::Null, ColumnInt64>(column, null_map);
        if (null_map) {
            output = ColumnNullable::create(output, null_map_column);
        }
        block.replace_by_position(result, std::move(output));
        return Status::OK();
    }
};

inline Block make_block(size_t rows, int shape) {
    const bool constant = shape >= 5;
    const bool nullable = shape == 1 || shape == 3 || shape == 4 || shape == 7;
    const size_t physical_rows = constant ? 1 : rows;
    auto strings = ColumnString::create();
    auto nulls = ColumnUInt8::create(physical_rows, 0);
    for (size_t row = 0; row < physical_rows; ++row) {
        const bool invalid = shape == 6 || ((shape == 2 || shape == 3) && row % 7 == 0);
        const auto text = invalid ? std::string("256.123.45.6")
                                  : "192.168." + std::to_string(row % 256) + "." +
                                            std::to_string((row * 17) % 256);
        strings->insert_data(text.data(), text.size());
        nulls->get_data()[row] = shape == 4 || shape == 7 || (shape == 3 && row % 11 == 0);
    }
    DataTypePtr input_type = std::make_shared<DataTypeString>();
    ColumnPtr input = std::move(strings);
    if (nullable) {
        input_type = make_nullable(input_type);
        input = ColumnNullable::create(input, std::move(nulls));
    }
    if (constant) {
        input = ColumnConst::create(std::move(input), rows);
    }
    auto result_type = make_nullable(std::make_shared<DataTypeInt64>());
    Block block;
    block.insert({input, input_type, "input"});
    block.insert({result_type->create_column(), result_type, "result"});
    return block;
}

template <typename Function, bool Framework>
__attribute__((noinline)) void run(Function& function, Block& block, size_t rows) {
    const ColumnNumbers args {0};
    if constexpr (Framework) {
        DORIS_CHECK(function.execute(nullptr, block, args, 1, rows).ok());
    } else {
        DORIS_CHECK(function.execute_impl(nullptr, block, args, 1, rows).ok());
    }
}

template <bool UseExecutor, bool Framework>
void BM_IPv4Executor(benchmark::State& state) {
    const size_t rows = state.range(0);
    const int shape = static_cast<int>(state.range(1));
    auto block = make_block(rows, shape);
    auto reference = block;
    OriginalFunction original;
    ExecutorFunction executor;
    run<OriginalFunction, Framework>(original, reference, rows);
    run<ExecutorFunction, Framework>(executor, block, rows);
    const auto old_view = ColumnView<TYPE_BIGINT>::create(reference.get_by_position(1).column);
    const auto new_view = ColumnView<TYPE_BIGINT>::create(block.get_by_position(1).column);
    for (size_t row = 0; row < rows; ++row) {
        DORIS_CHECK(old_view.is_null_at(row) == new_view.is_null_at(row));
        if (!old_view.is_null_at(row)) {
            DORIS_CHECK(old_view.value_at(row) == new_view.value_at(row));
        }
    }
    for (auto _ : state) {
        if constexpr (UseExecutor) {
            run<ExecutorFunction, Framework>(executor, block, rows);
        } else {
            run<OriginalFunction, Framework>(original, block, rows);
        }
        const auto* output = block.get_by_position(1).column.get();
        benchmark::DoNotOptimize(output);
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * rows);
}

inline void arguments(benchmark::internal::Benchmark* bench) {
    for (int shape = 0; shape < 8; ++shape) {
        bench->Args({4096, shape});
    }
}

BENCHMARK_TEMPLATE(BM_IPv4Executor, false, false)->Apply(arguments);
BENCHMARK_TEMPLATE(BM_IPv4Executor, true, false)->Apply(arguments);
BENCHMARK_TEMPLATE(BM_IPv4Executor, false, true)->Apply(arguments);
BENCHMARK_TEMPLATE(BM_IPv4Executor, true, true)->Apply(arguments);

} // namespace doris::ip_prepared_bench
