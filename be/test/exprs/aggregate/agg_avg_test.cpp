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

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "core/arena.h"
#include "core/column/column_decimal.h"
#include "core/column/column_fixed_length_object.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "exprs/aggregate/agg_function_test.h"
#include "exprs/aggregate/aggregate_function_avg.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"

namespace doris {

struct AggregateFunctionAvgTest : public AggregateFunctiontest {};

TEST_F(AggregateFunctionAvgTest, test_int64) {
    create_agg("avg", false, {std::make_shared<DataTypeInt64>()},
               std::make_shared<DataTypeInt64>());

    execute(Block({ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3})}),
            ColumnHelper::create_column_with_name<DataTypeFloat64>({2}));
}

TEST_F(AggregateFunctionAvgTest, test_incremental_mode_only_for_exact_sum) {
    create_agg("avg", false, {std::make_shared<DataTypeInt64>()},
               std::make_shared<DataTypeFloat64>());
    EXPECT_TRUE(agg_fn->supported_incremental_mode());

    // Floating-point sums are not exactly invertible, so sliding frames must be recomputed.
    create_agg("avg", false, {std::make_shared<DataTypeFloat64>()},
               std::make_shared<DataTypeFloat64>());
    EXPECT_FALSE(agg_fn->supported_incremental_mode());
}

namespace avg_serialization_test_detail {

struct PoisonedAvgStateGuard {
    const IAggregateFunction* fn;
    AggregateDataPtr place;

    PoisonedAvgStateGuard(Arena& arena, const IAggregateFunction& function, uint8_t poison)
            : fn(&function),
              place(arena.aligned_alloc(function.size_of_data(), function.align_of_data())) {
        std::memset(place, poison, function.size_of_data());
        fn->create(place);
    }

    ~PoisonedAvgStateGuard() { fn->destroy(place); }

    PoisonedAvgStateGuard(const PoisonedAvgStateGuard&) = delete;
    PoisonedAvgStateGuard& operator=(const PoisonedAvgStateGuard&) = delete;
};

MutableColumnPtr create_poisoned_avg_column(size_t item_size, size_t prealloc_rows,
                                            uint8_t poison) {
    auto col = ColumnFixedLengthObject::create(item_size);
    col->resize(prealloc_rows);
    std::memset(col->get_data().data(), poison, prealloc_rows * item_size);
    col->clear();
    return col;
}

void expect_avg_bytes_zero(const ColumnFixedLengthObject& col, size_t row, size_t begin, size_t end,
                           const char* label) {
    const auto* slot = col.get_data().data() + row * col.item_size();
    for (size_t offset = begin; offset < end; ++offset) {
        EXPECT_EQ(slot[offset], 0) << label << " row=" << row << " offset=" << offset
                                   << " item_size=" << col.item_size();
    }
}

template <PrimitiveType PT>
MutableColumnPtr make_avg_input_column(
        const DataTypePtr& type,
        const std::vector<typename PrimitiveTypeTraits<PT>::CppType>& values) {
    auto col = type->create_column();
    auto& typed = assert_cast<typename PrimitiveTypeTraits<PT>::ColumnType&>(*col);
    for (const auto& v : values) {
        typed.insert_value(v);
    }
    return col;
}

template <PrimitiveType InputPT, PrimitiveType ResultPT, PrimitiveType SumPT>
void verify_avg_batch_and_single_serialization(
        const AggregateFunctionAvg<InputPT, ResultPT, AggregateFunctionAvgData<SumPT>>& fn,
        const std::vector<AggregateDataPtr>& places,
        const typename AggregateFunctionAvgData<SumPT>::ResultType& expected_sum_two,
        size_t pad_begin, size_t pad_end) {
    using Data = AggregateFunctionAvgData<SumPT>;

    auto ser_col = create_poisoned_avg_column(sizeof(Data), 4, 0x55);
    fn.serialize_to_column(places, 0, ser_col, places.size());
    const auto& ser_fixed = assert_cast<const ColumnFixedLengthObject&>(*ser_col);
    ASSERT_EQ(ser_fixed.size(), 3);
    expect_avg_bytes_zero(ser_fixed, 0, pad_begin, pad_end, "serialize_to_column populated");
    expect_avg_bytes_zero(ser_fixed, 1, 0, sizeof(Data), "serialize_to_column empty");
    expect_avg_bytes_zero(ser_fixed, 2, 0, sizeof(Data), "serialize_to_column reset");
    const auto* ser_states = reinterpret_cast<const Data*>(ser_fixed.get_data().data());
    EXPECT_EQ(ser_states[0].sum, expected_sum_two);
    EXPECT_EQ(ser_states[0].count, 2);

    auto single_col = create_poisoned_avg_column(sizeof(Data), 4, 0x55);
    fn.serialize_without_key_to_column(places[0], *single_col);
    fn.serialize_without_key_to_column(places[1], *single_col);
    fn.serialize_without_key_to_column(places[2], *single_col);
    const auto& single_fixed = assert_cast<const ColumnFixedLengthObject&>(*single_col);
    ASSERT_EQ(single_fixed.size(), 3);
    expect_avg_bytes_zero(single_fixed, 0, pad_begin, pad_end,
                          "serialize_without_key_to_column populated");
    expect_avg_bytes_zero(single_fixed, 1, 0, sizeof(Data),
                          "serialize_without_key_to_column empty");
    expect_avg_bytes_zero(single_fixed, 2, 0, sizeof(Data),
                          "serialize_without_key_to_column reset");
}

template <PrimitiveType InputPT, PrimitiveType ResultPT, PrimitiveType SumPT>
MutableColumnPtr verify_avg_streaming_serialization(
        const AggregateFunctionAvg<InputPT, ResultPT, AggregateFunctionAvgData<SumPT>>& fn,
        const IColumn** cols,
        const std::vector<typename PrimitiveTypeTraits<InputPT>::CppType>& values, size_t pad_begin,
        size_t pad_end) {
    using Data = AggregateFunctionAvgData<SumPT>;
    using SumType = typename Data::ResultType;

    Arena arena;
    auto stream_col = create_poisoned_avg_column(sizeof(Data), values.size() + 2, 0x55);
    fn.streaming_agg_serialize_to_column(cols, stream_col, values.size(), arena);
    const auto& stream_fixed = assert_cast<const ColumnFixedLengthObject&>(*stream_col);
    EXPECT_EQ(stream_fixed.size(), values.size());
    const auto* stream_states = reinterpret_cast<const Data*>(stream_fixed.get_data().data());
    for (size_t row = 0; row < values.size(); ++row) {
        expect_avg_bytes_zero(stream_fixed, row, pad_begin, pad_end,
                              "streaming_agg_serialize_to_column");
        EXPECT_EQ(stream_states[row].sum, SumType(values[row]));
        EXPECT_EQ(stream_states[row].count, 1);
    }
    return stream_col;
}

template <PrimitiveType InputPT, PrimitiveType ResultPT, PrimitiveType SumPT>
void verify_avg_streaming_with_null_map(
        const AggregateFunctionAvg<InputPT, ResultPT, AggregateFunctionAvgData<SumPT>>& fn,
        const IColumn** cols,
        const std::vector<typename PrimitiveTypeTraits<InputPT>::CppType>& values, size_t pad_begin,
        size_t pad_end) {
    using Data = AggregateFunctionAvgData<SumPT>;
    using SumType = typename Data::ResultType;

    auto null_stream_col = create_poisoned_avg_column(sizeof(Data), values.size() + 2, 0x55);
    const std::vector<std::vector<UInt8>> maps = {
            std::vector<UInt8>(values.size(), 1),
            std::vector<UInt8> {1, 0},
            std::vector<UInt8>(values.size(), 0),
    };
    for (const auto& nm : maps) {
        auto& fixed_mut = assert_cast<ColumnFixedLengthObject&>(*null_stream_col);
        fixed_mut.resize(values.size() + 1);
        std::memset(fixed_mut.get_data().data(), 0x55, (values.size() + 1) * sizeof(Data));
        fixed_mut.clear();
        fn.streaming_agg_serialize_to_column_with_null_map(cols, null_stream_col, nm.size(),
                                                           nm.data());
        EXPECT_EQ(fixed_mut.size(), nm.size());
        const auto* states = reinterpret_cast<const Data*>(fixed_mut.get_data().data());
        for (size_t row = 0; row < nm.size(); ++row) {
            if (nm[row]) {
                expect_avg_bytes_zero(fixed_mut, row, 0, sizeof(Data),
                                      "streaming_with_null_map null row");
                EXPECT_EQ(states[row].count, 0);
            } else {
                expect_avg_bytes_zero(fixed_mut, row, pad_begin, pad_end,
                                      "streaming_with_null_map value row");
                EXPECT_EQ(states[row].sum, SumType(values[row]));
                EXPECT_EQ(states[row].count, 1);
            }
        }
    }
}

template <PrimitiveType InputPT, PrimitiveType ResultPT, PrimitiveType SumPT>
void verify_avg_determinism(
        const AggregateFunctionAvg<InputPT, ResultPT, AggregateFunctionAvgData<SumPT>>& fn,
        const IColumn** cols) {
    using Data = AggregateFunctionAvgData<SumPT>;
    auto serialize_with_poison = [&](uint8_t arena_poison, uint8_t col_poison) {
        Arena arena;
        PoisonedAvgStateGuard populated(arena, fn, arena_poison);
        fn.add(populated.place, cols, 0, arena);
        fn.add(populated.place, cols, 1, arena);
        PoisonedAvgStateGuard empty_state(arena, fn, arena_poison);
        PoisonedAvgStateGuard reset_state(arena, fn, arena_poison);
        fn.add(reset_state.place, cols, 0, arena);
        fn.reset(reset_state.place);

        auto col = create_poisoned_avg_column(sizeof(Data), 4, col_poison);
        std::vector<AggregateDataPtr> places = {populated.place, empty_state.place,
                                                reset_state.place};
        fn.serialize_to_column(places, 0, col, places.size());
        return col;
    };

    auto col_a = serialize_with_poison(0xAA, 0x55);
    auto col_b = serialize_with_poison(0x33, 0x77);
    const auto& fixed_a = assert_cast<const ColumnFixedLengthObject&>(*col_a);
    const auto& fixed_b = assert_cast<const ColumnFixedLengthObject&>(*col_b);
    ASSERT_EQ(fixed_a.get_data().size(), fixed_b.get_data().size());
    EXPECT_EQ(std::memcmp(fixed_a.get_data().data(), fixed_b.get_data().data(),
                          fixed_a.get_data().size()),
              0);
}

template <PrimitiveType InputPT, PrimitiveType ResultPT, PrimitiveType SumPT>
void verify_avg_legacy_dirty_padding_compat(
        const AggregateFunctionAvg<InputPT, ResultPT, AggregateFunctionAvgData<SumPT>>& fn,
        const IColumn& stream_col,
        const std::vector<typename PrimitiveTypeTraits<InputPT>::CppType>& values,
        const typename AggregateFunctionAvgData<SumPT>::ResultType& expected_sum_two,
        size_t pad_begin, size_t pad_end) {
    using Data = AggregateFunctionAvgData<SumPT>;
    using SumType = typename Data::ResultType;

    auto legacy_col = stream_col.clone();
    auto& legacy_fixed = assert_cast<ColumnFixedLengthObject&>(*legacy_col);
    for (size_t row = 0; row < legacy_fixed.size(); ++row) {
        if (pad_end > pad_begin) {
            std::memset(legacy_fixed.get_data().data() + row * sizeof(Data) + pad_begin, 0xFF,
                        pad_end - pad_begin);
        }
    }

    Arena arena;
    PoisonedAvgStateGuard from_legacy_row(arena, fn, 0xAA);
    fn.deserialize_from_column_row(from_legacy_row.place, legacy_fixed, 0, arena);
    EXPECT_EQ(fn.data(from_legacy_row.place).sum, SumType(values[0]));
    EXPECT_EQ(fn.data(from_legacy_row.place).count, 1);

    auto reser_batch = create_poisoned_avg_column(sizeof(Data), 2, 0x55);
    std::vector<AggregateDataPtr> reser_places = {from_legacy_row.place};
    fn.serialize_to_column(reser_places, 0, reser_batch, 1);
    expect_avg_bytes_zero(assert_cast<const ColumnFixedLengthObject&>(*reser_batch), 0, pad_begin,
                          pad_end, "legacy deserialize_from_column_row re-serialize batch");

    auto reser_single = create_poisoned_avg_column(sizeof(Data), 2, 0x55);
    fn.serialize_without_key_to_column(from_legacy_row.place, *reser_single);
    expect_avg_bytes_zero(assert_cast<const ColumnFixedLengthObject&>(*reser_single), 0, pad_begin,
                          pad_end, "legacy deserialize_from_column_row re-serialize single");

    PoisonedAvgStateGuard merged_range(arena, fn, 0xAA);
    fn.deserialize_and_merge_from_column_range(merged_range.place, legacy_fixed, 0, 1, arena);
    EXPECT_EQ(fn.data(merged_range.place).sum, expected_sum_two);
    EXPECT_EQ(fn.data(merged_range.place).count, 2);

    PoisonedAvgStateGuard merged_vec_state(arena, fn, 0xAA);
    std::vector<AggregateDataPtr> vec_places = {merged_vec_state.place, merged_vec_state.place};
    fn.deserialize_and_merge_vec(vec_places.data(), 0, nullptr, &legacy_fixed, arena, 2);
    EXPECT_EQ(fn.data(merged_vec_state.place).sum, expected_sum_two);
    EXPECT_EQ(fn.data(merged_vec_state.place).count, 2);

    PoisonedAvgStateGuard merged_sel_state(arena, fn, 0xAA);
    std::vector<AggregateDataPtr> sel_places = {merged_sel_state.place, nullptr};
    fn.deserialize_and_merge_vec_selected(sel_places.data(), 0, nullptr, &legacy_fixed, arena, 2);
    EXPECT_EQ(fn.data(merged_sel_state.place).sum, SumType(values[0]));
    EXPECT_EQ(fn.data(merged_sel_state.place).count, 1);
}

template <PrimitiveType InputPT, PrimitiveType ResultPT, PrimitiveType SumPT>
void verify_packed_avg(AggregateFunctionAvg<InputPT, ResultPT, AggregateFunctionAvgData<SumPT>>& fn,
                       const IColumn** cols, const IColumn& legacy,
                       const std::vector<typename PrimitiveTypeTraits<InputPT>::CppType>& values,
                       const typename AggregateFunctionAvgData<SumPT>::ResultType& expected_sum_two,
                       const std::vector<AggregateDataPtr>& places) {
    using SumType = typename AggregateFunctionAvgData<SumPT>::ResultType;
    Arena arena;
    fn.set_version(USE_PACKED_AGGREGATE_STATES_VERSION);
    constexpr size_t width = sizeof(SumType) + sizeof(UInt64);
    auto packed = fn.create_serialize_column();
    const auto& fixed = assert_cast<const ColumnFixedLengthObject&>(*packed);
    ASSERT_EQ(fixed.item_size(), width);
    fn.streaming_agg_serialize_to_column(cols, packed, values.size(), arena);
    const IColumn* inputs[] = {&legacy, packed.get()};
    for (const auto* column : inputs) {
        PoisonedAvgStateGuard result(arena, fn, 0xAA);
        fn.deserialize_from_column_row(result.place, *column, 1, arena);
        EXPECT_EQ(fn.data(result.place).sum, SumType(values[1]));
        EXPECT_EQ(fn.data(result.place).count, 1);
        fn.reset(result.place);
        fn.deserialize_and_merge_from_column_range(result.place, *column, 0, 1, arena);
        EXPECT_EQ(fn.data(result.place).sum, expected_sum_two);
        EXPECT_EQ(fn.data(result.place).count, 2);
    }
    fn.serialize_to_column(places, 0, packed, places.size());
    EXPECT_EQ(std::memcmp(fixed.get_data().data(), &expected_sum_two, sizeof(SumType)), 0);
    const UInt64 count = 2;
    EXPECT_EQ(std::memcmp(fixed.get_data().data() + sizeof(SumType), &count, sizeof(count)), 0);
    expect_avg_bytes_zero(fixed, 1, 0, width, "packed empty");
    expect_avg_bytes_zero(fixed, 2, 0, width, "packed reset");
    auto single = fn.create_serialize_column();
    for (auto* place : places) {
        fn.serialize_without_key_to_column(place, *single);
    }
    const auto& appended = assert_cast<const ColumnFixedLengthObject&>(*single);
    ASSERT_EQ(appended.byte_size(), fixed.byte_size());
    EXPECT_EQ(std::memcmp(appended.get_data().data(), fixed.get_data().data(), fixed.byte_size()),
              0);
}

template <PrimitiveType InputPT, PrimitiveType ResultPT, PrimitiveType SumPT>
void verify_avg_serialization(
        const DataTypePtr& input_type,
        const std::vector<typename PrimitiveTypeTraits<InputPT>::CppType>& values) {
    using Data = AggregateFunctionAvgData<SumPT>;
    using Func = AggregateFunctionAvg<InputPT, ResultPT, Data>;
    using SumType = typename Data::ResultType;

    constexpr size_t pad_begin = offsetof(Data, count) + sizeof(UInt64);
    constexpr size_t pad_end = sizeof(Data);
    ASSERT_GE(values.size(), 2);

    Func fn({input_type});
    fn.set_version(USE_PACKED_AGGREGATE_STATES_VERSION - 1);
    auto input_col = make_avg_input_column<InputPT>(input_type, values);
    const IColumn* cols[] = {input_col.get()};
    const SumType expected_sum_two = [&]() {
        SumType s {};
        if constexpr (InputPT == TYPE_DECIMALV2) {
            s += values[0];
            s += values[1];
        } else if constexpr (is_decimal(InputPT)) {
            s += values[0].value;
            s += values[1].value;
        } else {
            s += static_cast<SumType>(values[0]);
            s += static_cast<SumType>(values[1]);
        }
        return s;
    }();

    Arena arena;
    PoisonedAvgStateGuard populated(arena, fn, 0xAA);
    fn.add(populated.place, cols, 0, arena);
    fn.add(populated.place, cols, 1, arena);
    PoisonedAvgStateGuard empty_state(arena, fn, 0xAA);
    PoisonedAvgStateGuard reset_state(arena, fn, 0xAA);
    fn.add(reset_state.place, cols, 0, arena);
    fn.reset(reset_state.place);
    std::vector<AggregateDataPtr> places = {populated.place, empty_state.place, reset_state.place};

    verify_avg_batch_and_single_serialization<InputPT, ResultPT, SumPT>(
            fn, places, expected_sum_two, pad_begin, pad_end);
    auto stream_col = verify_avg_streaming_serialization<InputPT, ResultPT, SumPT>(
            fn, cols, values, pad_begin, pad_end);
    verify_avg_streaming_with_null_map<InputPT, ResultPT, SumPT>(fn, cols, values, pad_begin,
                                                                 pad_end);
    verify_avg_determinism<InputPT, ResultPT, SumPT>(fn, cols);
    verify_avg_legacy_dirty_padding_compat<InputPT, ResultPT, SumPT>(
            fn, *stream_col, values, expected_sum_two, pad_begin, pad_end);
    verify_packed_avg(fn, cols, *stream_col, values, expected_sum_two, places);
}

} // namespace avg_serialization_test_detail

TEST(AggregateFunctionAvgSerializationTest, ZeroesTrailingPaddingAcrossSumTypes) {
    using namespace avg_serialization_test_detail;

    // No-padding sum types (16B and 40B).
    verify_avg_serialization<TYPE_INT, TYPE_DOUBLE, TYPE_BIGINT>(std::make_shared<DataTypeInt32>(),
                                                                 {10, 20});
    verify_avg_serialization<TYPE_DOUBLE, TYPE_DOUBLE, TYPE_DOUBLE>(
            std::make_shared<DataTypeFloat64>(), {1.5, 2.5});
    verify_avg_serialization<TYPE_DECIMAL256, TYPE_DECIMAL256, TYPE_DECIMAL256>(
            std::make_shared<DataTypeDecimal256>(76, 4),
            {Decimal256(wide::Int256(1000)), Decimal256(wide::Int256(3000))});

    // 8-byte trailing padding sum types (sizeof == 32, padding at [24, 32)).
    static_assert(sizeof(AggregateFunctionAvgData<TYPE_LARGEINT>) == 32);
    static_assert(sizeof(AggregateFunctionAvgData<TYPE_DECIMAL128I>) == 32);
    static_assert(sizeof(AggregateFunctionAvgData<TYPE_DECIMALV2>) == 32);

    verify_avg_serialization<TYPE_BIGINT, TYPE_DOUBLE, TYPE_LARGEINT>(
            std::make_shared<DataTypeInt64>(), {100, 300});
    verify_avg_serialization<TYPE_LARGEINT, TYPE_DOUBLE, TYPE_LARGEINT>(
            std::make_shared<DataTypeInt128>(), {Int128(1000), Int128(3000)});
    verify_avg_serialization<TYPE_DECIMAL32, TYPE_DECIMAL128I, TYPE_DECIMAL128I>(
            std::make_shared<DataTypeDecimal32>(9, 2), {Decimal32(100), Decimal32(300)});
    verify_avg_serialization<TYPE_DECIMAL64, TYPE_DECIMAL128I, TYPE_DECIMAL128I>(
            std::make_shared<DataTypeDecimal64>(18, 4), {Decimal64(1000), Decimal64(3000)});
    verify_avg_serialization<TYPE_DECIMAL128I, TYPE_DECIMAL128I, TYPE_DECIMAL128I>(
            std::make_shared<DataTypeDecimal128>(38, 6), {Decimal128V3(1000), Decimal128V3(3000)});
    verify_avg_serialization<TYPE_DECIMALV2, TYPE_DECIMALV2, TYPE_DECIMALV2>(
            std::make_shared<DataTypeDecimalV2>(27, 9),
            {DecimalV2Value(10, 0), DecimalV2Value(30, 0)});
}

TEST(AggregateFunctionAvgSerializationTest, NullableV2WrapperZeroesTrailingPadding) {
    using namespace avg_serialization_test_detail;

    constexpr int version = USE_PACKED_AGGREGATE_STATES_VERSION - 1;
    auto check_nullable = [&](const DataTypePtr& nested_type, const DataTypePtr& result_type,
                              auto&& make_input) {
        const auto nullable_type = make_nullable(nested_type);
        auto fn = AggregateFunctionSimpleFactory::instance().get("avg", {nullable_type},
                                                                 result_type, true, version);
        ASSERT_NE(fn, nullptr);
        Arena arena;

        auto stream_dst = fn->create_serialize_column();
        auto& nullable_dst = assert_cast<ColumnNullable&>(*stream_dst);
        auto& nested_dst = assert_cast<ColumnFixedLengthObject&>(nullable_dst.get_nested_column());
        const size_t item_size = nested_dst.item_size();
        ASSERT_EQ(item_size, 32);

        for (const std::vector<UInt8>& nulls :
             {std::vector<UInt8> {1, 1, 1}, std::vector<UInt8> {1, 0, 1},
              std::vector<UInt8> {0, 0, 0}}) {
            nested_dst.resize(nulls.size() + 1);
            std::memset(nested_dst.get_data().data(), 0x55, (nulls.size() + 1) * item_size);
            nullable_dst.clear();

            auto input = make_input(nulls);
            const IColumn* cols[] = {input.get()};
            fn->streaming_agg_serialize_to_column(cols, stream_dst, nulls.size(), arena);
            ASSERT_EQ(nullable_dst.size(), nulls.size());
            for (size_t row = 0; row < nulls.size(); ++row) {
                if (nulls[row]) {
                    expect_avg_bytes_zero(nested_dst, row, 0, item_size,
                                          "nullable avg streaming null row");
                } else {
                    expect_avg_bytes_zero(nested_dst, row, 24, item_size,
                                          "nullable avg streaming value row");
                }
            }
        }

        PoisonedAvgStateGuard populated(arena, *fn, 0xAA);
        PoisonedAvgStateGuard null_only(arena, *fn, 0xAA);
        auto mixed_input = make_input({1, 0, 1});
        const IColumn* mixed_cols[] = {mixed_input.get()};
        fn->add(populated.place, mixed_cols, 1, arena);
        fn->add(null_only.place, mixed_cols, 0, arena);

        auto batch_dst = fn->create_serialize_column();
        auto& batch_nullable = assert_cast<ColumnNullable&>(*batch_dst);
        auto& batch_nested =
                assert_cast<ColumnFixedLengthObject&>(batch_nullable.get_nested_column());
        batch_nested.resize(4);
        std::memset(batch_nested.get_data().data(), 0x55, 4 * item_size);
        batch_nullable.clear();
        std::vector<AggregateDataPtr> places = {populated.place, null_only.place};
        fn->serialize_to_column(places, 0, batch_dst, places.size());
        expect_avg_bytes_zero(batch_nested, 0, 24, item_size, "nullable avg serialize_to_column");
        expect_avg_bytes_zero(batch_nested, 1, 0, item_size,
                              "nullable avg serialize_to_column null");

        auto single_dst = fn->create_serialize_column();
        auto& single_nullable = assert_cast<ColumnNullable&>(*single_dst);
        auto& single_nested =
                assert_cast<ColumnFixedLengthObject&>(single_nullable.get_nested_column());
        single_nested.resize(4);
        std::memset(single_nested.get_data().data(), 0x55, 4 * item_size);
        single_nullable.clear();
        fn->serialize_without_key_to_column(populated.place, *single_dst);
        fn->serialize_without_key_to_column(null_only.place, *single_dst);
        expect_avg_bytes_zero(single_nested, 0, 24, item_size,
                              "nullable avg serialize_without_key");
        expect_avg_bytes_zero(single_nested, 1, 0, item_size,
                              "nullable avg serialize_without_key null");
    };

    check_nullable(std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeFloat64>(),
                   [](const std::vector<UInt8>& nulls) {
                       auto data = ColumnInt64::create();
                       data->get_data().assign({7, 42, 99});
                       auto nm = ColumnUInt8::create();
                       nm->get_data().assign(nulls.begin(), nulls.end());
                       return ColumnNullable::create(std::move(data), std::move(nm));
                   });
    check_nullable(std::make_shared<DataTypeDecimal128>(38, 6),
                   std::make_shared<DataTypeDecimal128>(38, 6),
                   [](const std::vector<UInt8>& nulls) {
                       auto data = ColumnDecimal128V3::create(0, 6);
                       data->insert_value(Decimal128V3(700));
                       data->insert_value(Decimal128V3(4200));
                       data->insert_value(Decimal128V3(9900));
                       auto nm = ColumnUInt8::create();
                       nm->get_data().assign(nulls.begin(), nulls.end());
                       return ColumnNullable::create(std::move(data), std::move(nm));
                   });
}

} // namespace doris
