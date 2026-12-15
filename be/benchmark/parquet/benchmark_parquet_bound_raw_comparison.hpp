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

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>

#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type.h"
#include "exprs/raw_fixed_comparison.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format_v2/parquet/reader/native/column_chunk_reader.h"

namespace doris::parquet_benchmark {

// Kernel benchmark. The bound operand lives on the stack. The reader's vector allocation,
// page decoding, and filter dispatch are outside the timed loop.
static void raw_min_max_short_spans(benchmark::State& state, bool bind_once) {
    constexpr size_t rows = 4096;
    const size_t span_size = state.range(0);
    const auto type = std::make_shared<DataTypeInt32>();
    TFunctionName fn_name;
    fn_name.__set_function_name("ge");
    TFunction fn;
    fn.__set_name(fn_name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({create_type_desc(TYPE_INT), create_type_desc(TYPE_INT)});
    fn.__set_ret_type(create_type_desc(TYPE_BOOLEAN));
    fn.__set_has_var_args(false);
    TExprNode node;
    node.__set_node_type(TExprNodeType::BINARY_PRED);
    node.__set_opcode(TExprOpcode::GE);
    node.__set_type(create_type_desc(TYPE_BOOLEAN));
    node.__set_fn(fn);
    node.__set_num_children(2);
    node.__set_is_nullable(false);

    auto expr = VectorizedFnCall::create_shared(node);
    expr->add_child(VSlotRef::create_shared(0, 0, -1, type, "value"));
    expr->add_child(VLiteral::create_shared(type, Field::create_field<TYPE_INT>(rows / 2)));
    const auto filter = RuntimeFilterExpr::create_shared(node, expr, 0.0, false, 1);
    std::array<int32_t, rows> values;
    std::iota(values.begin(), values.end(), 0);
    std::array<uint8_t, rows> matches {};

    for (auto _ : state) {
        matches.fill(1);
        const auto bound =
                bind_once ? format::parquet::native::bind_raw_fixed_comparison(*filter, type, 0)
                          : std::nullopt;
        if (bind_once && !bound) {
            state.SkipWithError("Could not bind MIN runtime filter");
            return;
        }
        for (size_t row = 0; row < rows; row += span_size) {
            const auto* raw = reinterpret_cast<const uint8_t*>(values.data() + row);
            const auto status =
                    bound ? execute_raw_fixed_comparison(*bound, raw, span_size, sizeof(int32_t),
                                                         matches.data() + row)
                          : filter->execute_on_raw_fixed_values(raw, span_size, sizeof(int32_t),
                                                                type, 0, matches.data() + row);
            if (!status.ok()) {
                state.SkipWithError(status.to_string().c_str());
                return;
            }
        }
        benchmark::DoNotOptimize(matches.data());
        benchmark::ClobberMemory();
    }
    // The complementary mask has the same number of matches for this input.
    for (size_t row = 0; row < rows; ++row) {
        if (matches[row] != static_cast<uint8_t>(values[row] >= static_cast<int32_t>(rows / 2))) {
            state.SkipWithError("Unexpected MIN runtime filter result");
            return;
        }
    }
    state.SetItemsProcessed(state.iterations() * rows);
}

// A full-batch span binds only once in either variant and serves as the dense control.
BENCHMARK_CAPTURE(raw_min_max_short_spans, BindPerSpan, false)
        ->Arg(1)
        ->Arg(8)
        ->Arg(32)
        ->Arg(128)
        ->Arg(4096);
BENCHMARK_CAPTURE(raw_min_max_short_spans, BindOnce, true)
        ->Arg(1)
        ->Arg(8)
        ->Arg(32)
        ->Arg(128)
        ->Arg(4096);

} // namespace doris::parquet_benchmark
