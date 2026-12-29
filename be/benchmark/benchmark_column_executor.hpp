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
#include <optional>
#include <string>

#include "core/column/column_executor.h"
#include "core/column/prepared_view.h"
#include "core/data_type/data_type_number.h"

namespace doris::column_executor_bench {

using column_execution::ColumnBuilder;

enum class Shape {
    Plain,
    NullableNoNull,
    NullableMixed,
    NullableAllNull,
    ConstLast,
    ConstNullableLast,
    ConstNullLast,
    ConstFirst,
    ConstBoth,
    NullableFirst,
    NullableLast,
    NullableThenConst,
    ConstThenNullable
};

constexpr bool constant_arg(Shape shape, size_t arg, size_t arity) {
    return ((shape == Shape::ConstLast || shape == Shape::ConstNullableLast ||
             shape == Shape::ConstNullLast || shape == Shape::NullableThenConst) &&
            arg == arity - 1) ||
           ((shape == Shape::ConstFirst || shape == Shape::ConstThenNullable) && arg == 0) ||
           shape == Shape::ConstBoth;
}

constexpr bool nullable_arg(Shape shape, size_t arg, size_t arity) {
    return (shape >= Shape::NullableNoNull && shape <= Shape::NullableAllNull) ||
           ((shape == Shape::ConstNullableLast || shape == Shape::ConstNullLast ||
             shape == Shape::NullableLast || shape == Shape::ConstThenNullable) &&
            arg == arity - 1) ||
           ((shape == Shape::NullableFirst || shape == Shape::NullableThenConst) && arg == 0);
}
enum class Mode { Direct, Builder, Executor };
using Inputs = std::array<ColumnPtr, 3>;

inline Int64 mix(Int64 value, int rounds) {
    auto bits = static_cast<UInt64>(value);
    for (int round = 0; round < rounds; ++round) {
        bits ^= bits >> 30;
        bits *= 0xbf58476d1ce4e5b9ULL;
        bits ^= bits >> 27;
        bits *= 0x94d049bb133111ebULL;
        bits ^= bits >> 31;
    }
    return static_cast<Int64>(bits & 0x7fffffffffffffffULL);
}

template <bool Complex>
inline Int64 kernel(Int64 a, Int64 b, Int64 c) {
    // Unsigned arithmetic keeps the synthetic expensive kernel free of overflow UB.
    auto value = static_cast<Int64>(
            (static_cast<UInt64>(a) + static_cast<UInt64>(b) + static_cast<UInt64>(c)) &
            0x7fffffffffffffffULL);
    if constexpr (Complex) {
        return mix(value, 32);
    }
    return value;
}

template <int Arity>
Inputs make_inputs(Shape shape, size_t rows) {
    Inputs inputs;
    for (size_t arg = 0; arg < inputs.size(); ++arg) {
        const bool constant = constant_arg(shape, arg, Arity);
        const size_t physical_rows = constant ? 1 : rows;
        auto values = ColumnInt64::create();
        values->get_data().resize(physical_rows);
        for (size_t row = 0; row < physical_rows; ++row) {
            values->get_data()[row] = static_cast<Int64>((row * 17 + arg * 31) % 100003 + 1);
        }
        ColumnPtr column = std::move(values);
        const bool nullable = nullable_arg(shape, arg, Arity);
        if (nullable) {
            auto nulls = ColumnUInt8::create(physical_rows, 0);
            for (size_t row = 0; row < physical_rows; ++row) {
                nulls->get_data()[row] =
                        shape == Shape::NullableAllNull || shape == Shape::ConstNullLast ||
                        ((shape == Shape::NullableMixed || shape >= Shape::NullableFirst) &&
                         (row * 1103515245ULL + arg * 12345) % 17 < 3);
            }
            column = ColumnNullable::create(column, std::move(nulls));
        }
        inputs[arg] = constant ? ColumnConst::create(column, rows) : column;
    }
    return inputs;
}

// This boundary prevents call-site input shapes from specializing the tool loop.
template <int Arity, bool Complex, bool Prepared>
__attribute__((noinline)) void run_executor(Block& block, const Inputs& inputs, size_t rows) {
    auto a = ColumnView<TYPE_BIGINT>::create(inputs[0]);
    auto b = ColumnView<TYPE_BIGINT>::create(inputs[1]);
    auto c = ColumnView<TYPE_BIGINT>::create(inputs[2]);
    auto execute = [&](auto& left, auto& right, auto& third) {
        if constexpr (Arity == 1) {
            return ColumnExecutor::execute_unary<TYPE_BIGINT>(
                    block, 0, rows, left, [](Int64 x) { return kernel<Complex>(x, 0, 0); });
        } else if constexpr (Arity == 2) {
            return ColumnExecutor::execute_binary<TYPE_BIGINT>(
                    block, 0, rows, left, right,
                    [](Int64 x, Int64 y) { return kernel<Complex>(x, y, 0); });
        } else {
            return ColumnExecutor::execute_ternary<TYPE_BIGINT>(
                    block, 0, rows, left, right, third,
                    [](Int64 x, Int64 y, Int64 z) { return kernel<Complex>(x, y, z); });
        }
    };
    if constexpr (Prepared) {
        auto prepare = [](Int64 value) { return mix(value, 16); };
        auto pa = make_prepared_view(a, prepare);
        auto pb = make_prepared_view(b, prepare);
        auto pc = make_prepared_view(c, prepare);
        DORIS_CHECK(execute(pa, pb, pc).ok());
    } else {
        DORIS_CHECK(execute(a, b, c).ok());
    }
}

template <bool Prepared>
inline Int64 read_argument(Int64 value, bool constant, std::optional<Int64>& cached) {
    if constexpr (!Prepared) {
        return value;
    }
    if (!constant) {
        return mix(value, 16);
    }
    if (!cached.has_value()) {
        cached = mix(value, 16);
    }
    return *cached;
}

// Handwritten shape dispatch happens once per batch, with encoding choices
// known inside the loop. Builder mode isolates the cost of input access.
template <Mode Output, Shape Encoding, int Arity, bool Complex, bool Prepared>
__attribute__((noinline)) void run_handwritten(Block& block, const Inputs& inputs, size_t rows) {
    auto a = ColumnView<TYPE_BIGINT>::create(inputs[0]);
    auto b = ColumnView<TYPE_BIGINT>::create(inputs[1]);
    auto c = ColumnView<TYPE_BIGINT>::create(inputs[2]);
    const std::array<const Int64*, 3> data {a.data.get_data(), b.data.get_data(),
                                            c.data.get_data()};
    const std::array<const NullMap*, 3> maps {a.null_map, b.null_map, c.null_map};
    const auto& type = block.get_by_position(0).type;
    constexpr bool nullable =
            nullable_arg(Encoding, 0, Arity) || nullable_arg(Encoding, Arity - 1, Arity);
    if (rows != 0 &&
        (a.only_null() || (Arity >= 2 && b.only_null()) || (Arity == 3 && c.only_null()))) {
        block.replace_by_position(0, type->create_column_const_with_default_value(rows));
        return;
    }

    std::optional<ColumnBuilder<TYPE_BIGINT>> builder;
    ColumnInt64::MutablePtr values;
    ColumnUInt8::MutablePtr nulls;
    if constexpr (Output == Mode::Builder) {
        builder.emplace(ColumnBuilder<TYPE_BIGINT>::create(type, rows));
    }
    if constexpr (Output == Mode::Direct) {
        values = ColumnInt64::create();
        values->get_data().resize(rows);
        if constexpr (nullable) {
            nulls = ColumnUInt8::create();
            nulls->get_data().resize_fill(rows, 0);
        }
    }
    std::array<std::optional<Int64>, 3> cached;
    for (size_t row = 0; row < rows; ++row) {
        bool is_null = false;
        std::array<Int64, 3> args {};
        for (int arg = 0; arg < Arity; ++arg) {
            if (nullable_arg(Encoding, arg, Arity)) {
                const size_t index = constant_arg(Encoding, arg, Arity) ? 0 : row;
                is_null |= (*maps[arg])[index] != 0;
            }
        }
        if (!is_null) {
            for (int arg = 0; arg < Arity; ++arg) {
                const bool constant = constant_arg(Encoding, arg, Arity);
                const size_t index = constant ? 0 : row;
                args[arg] = read_argument<Prepared>(data[arg][index], constant, cached[arg]);
            }
        }
        if constexpr (Output == Mode::Builder) {
            if (is_null) {
                builder->set_null(row);
            } else {
                builder->set_value(row, kernel<Complex>(args[0], args[1], args[2]));
            }
        } else {
            values->get_data()[row] = is_null ? 0 : kernel<Complex>(args[0], args[1], args[2]);
            if constexpr (nullable) {
                nulls->get_data()[row] = is_null;
            }
        }
    }
    if constexpr (Output == Mode::Builder) {
        block.replace_by_position(0, builder->finalize());
    } else if constexpr (nullable) {
        block.replace_by_position(0, ColumnNullable::create(std::move(values), std::move(nulls)));
    } else {
        block.replace_by_position(0, std::move(values));
    }
}

template <Mode Output, int Arity, bool Complex, bool Prepared>
void run(Block& block, const Inputs& inputs, size_t rows, Shape shape) {
    if constexpr (Output == Mode::Executor) {
        run_executor<Arity, Complex, Prepared>(block, inputs, rows);
    } else {
#define RUN_SHAPE(name)                                                                      \
    case Shape::name:                                                                        \
        run_handwritten<Output, Shape::name, Arity, Complex, Prepared>(block, inputs, rows); \
        break
        switch (shape) {
            RUN_SHAPE(Plain);
            RUN_SHAPE(NullableNoNull);
            RUN_SHAPE(NullableMixed);
            RUN_SHAPE(NullableAllNull);
            RUN_SHAPE(ConstLast);
            RUN_SHAPE(ConstNullableLast);
            RUN_SHAPE(ConstNullLast);
            RUN_SHAPE(ConstFirst);
            RUN_SHAPE(ConstBoth);
            RUN_SHAPE(NullableFirst);
            RUN_SHAPE(NullableLast);
            RUN_SHAPE(NullableThenConst);
            RUN_SHAPE(ConstThenNullable);
        }
#undef RUN_SHAPE
    }
}

template <Mode Output, int Arity, bool Complex, bool Prepared>
void bench(benchmark::State& state) {
    const size_t rows = state.range(0);
    const auto shape = static_cast<Shape>(state.range(1));
    auto inputs = make_inputs<Arity>(shape, rows);
    DataTypePtr type = std::make_shared<DataTypeInt64>();
    if (nullable_arg(shape, 0, Arity) || nullable_arg(shape, Arity - 1, Arity)) {
        type = make_nullable(type);
    }
    Block block;
    block.insert({type->create_column(), type, "result"});
    Block expected;
    expected.insert({type->create_column(), type, "result"});
    run<Mode::Direct, Arity, Complex, Prepared>(expected, inputs, rows, shape);
    run<Output, Arity, Complex, Prepared>(block, inputs, rows, shape);
    const auto expected_view = ColumnView<TYPE_BIGINT>::create(expected.get_by_position(0).column);
    const auto actual_view = ColumnView<TYPE_BIGINT>::create(block.get_by_position(0).column);
    for (size_t row = 0; row < rows; ++row) {
        DORIS_CHECK(expected_view.is_null_at(row) == actual_view.is_null_at(row));
        if (!expected_view.is_null_at(row)) {
            DORIS_CHECK(expected_view.value_at(row) == actual_view.value_at(row));
        }
    }
    for (auto _ : state) {
        run<Output, Arity, Complex, Prepared>(block, inputs, rows, shape);
        const auto* output = block.get_by_position(0).column.get();
        benchmark::DoNotOptimize(output);
        benchmark::ClobberMemory();
    }
    state.SetItemsProcessed(state.iterations() * rows);
}

template <int Arity>
void arguments(benchmark::internal::Benchmark* benchmark) {
    constexpr auto last = Arity == 2 ? Shape::ConstThenNullable : Shape::ConstNullLast;
    for (int shape = 0; shape <= static_cast<int>(last); ++shape) {
        benchmark->Args({4096, shape});
    }
}

#define EXECUTOR_BENCHMARK(mode, arity, complex, prepared)          \
    BENCHMARK_TEMPLATE(bench, Mode::mode, arity, complex, prepared) \
            ->Apply(arguments<arity>)                               \
            ->Unit(benchmark::kNanosecond)
#define EXECUTOR_COMPARISON(arity, complex, prepared)      \
    EXECUTOR_BENCHMARK(Direct, arity, complex, prepared);  \
    EXECUTOR_BENCHMARK(Builder, arity, complex, prepared); \
    EXECUTOR_BENCHMARK(Executor, arity, complex, prepared)
EXECUTOR_COMPARISON(1, false, false);
EXECUTOR_COMPARISON(2, false, false);
EXECUTOR_COMPARISON(3, false, false);
EXECUTOR_COMPARISON(2, true, false);
EXECUTOR_COMPARISON(2, true, true);
#undef EXECUTOR_COMPARISON
#undef EXECUTOR_BENCHMARK

} // namespace doris::column_executor_bench
