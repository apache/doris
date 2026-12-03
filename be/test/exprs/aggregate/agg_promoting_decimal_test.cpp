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

#include <algorithm>
#include <limits>
#include <string>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "core/arena.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/string_buffer.hpp"
#include "exprs/aggregate/aggregate_function_avg.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/aggregate_function_sum.h"

namespace doris {
namespace {

AggregateFunctionPtr get_function(const char* name, const DataTypePtr& input,
                                  const DataTypePtr& result, bool nullable = false,
                                  AggregateFunctionAttr attr = {}) {
    return AggregateFunctionSimpleFactory::instance().get(
            name, {input}, result, nullable, BeExecVersionManager::get_newest_version(), attr);
}

auto decimal_rows(std::initializer_list<Int128> values, UInt32 scale = 6) {
    auto col = ColumnDecimal<TYPE_DECIMAL128I>::create(0, scale);
    for (auto value : values) {
        col->get_data().emplace_back(value);
    }
    return col;
}

void expect_result(const IAggregateFunction& fn, ConstAggregateDataPtr place, Int128 expected) {
    auto out = fn.get_return_type()->create_column();
    fn.insert_result_into(place, *out);
    EXPECT_EQ(assert_cast<const ColumnDecimal<TYPE_DECIMAL128I>&>(*out).get_data()[0].value,
              expected);
}

class PromotingDecimalTest : public testing::TestWithParam<bool> {
protected:
    bool average() const { return GetParam(); }
    const char* name() const {
        return average() ? "__doris_adaptive_decimal_avg" : "__doris_adaptive_decimal_sum";
    }
    DataTypePtr type = std::make_shared<DataTypeDecimal128>(38, 6);
    Arena arena;
};

TEST_P(PromotingDecimalTest, DistinctFactoryAndCanonicalResultType) {
    auto regular = get_function(average() ? "avg" : "sum", type, type);
    ASSERT_NE(regular, nullptr);
    using OldSum = AggregateFunctionSumDecimalV3<TYPE_DECIMAL128I, TYPE_DECIMAL128I>;
    using OldAvg = AggregateFunctionAvg<TYPE_DECIMAL128I, TYPE_DECIMAL128I,
                                        AggregateFunctionAvgData<TYPE_DECIMAL128I>>;
    auto& function = *regular;
    EXPECT_TRUE(typeid(function) == (average() ? typeid(OldAvg) : typeid(OldSum)));
    EXPECT_EQ(regular->get_serialized_type()->get_primitive_type(), TYPE_FIXED_LENGTH_OBJECT);
    auto candidate = get_function(name(), type, type);
    ASSERT_NE(candidate, nullptr);
    EXPECT_EQ(candidate->get_serialized_type()->get_primitive_type(), TYPE_STRING);
    EXPECT_TRUE(candidate->get_return_type()->equals(*type));
    auto wide = std::make_shared<DataTypeDecimal256>(76, 6);
    EXPECT_EQ(get_function(name(), type, wide), nullptr);
    EXPECT_EQ(get_function(name(), wide, type), nullptr);
    EXPECT_EQ(get_function(name(), type, std::make_shared<DataTypeDecimal128>(37, 6)), nullptr);
    EXPECT_EQ(get_function(name(), type, std::make_shared<DataTypeDecimal128>(38, 5)), nullptr);
    AggregateFunctionAttr attr;
    attr.is_window_function = true;
    EXPECT_EQ(get_function(name(), type, type, false, attr), nullptr);
    attr.is_window_function = false;
    attr.is_foreach = true;
    EXPECT_EQ(get_function(name(), type, type, false, attr), nullptr);
}

TEST_P(PromotingDecimalTest, SignedPromotionAndMergeInEitherOrder) {
    auto agg = get_function(name(), type, type);
    ASSERT_NE(agg, nullptr);
    const Int128 half = Int128(1) << 126;
    auto col = decimal_rows({half, half, -half, -half, -1});
    const IColumn* src[] = {col.get()};
    AggregateFunctionGuard positive(agg.get()), negative(agg.get()), scalar(agg.get()),
            out(agg.get());
    // Each input fits Decimal(38,6). Merging two narrow states overflows Int128.
    agg->add(positive.data(), src, 0, arena);
    agg->add(scalar.data(), src, 1, arena);
    agg->merge(positive.data(), scalar.data(), arena);
    for (int row : {2, 3, 4}) {
        agg->add(negative.data(), src, row, arena);
    }

    auto wire = agg->create_serialize_column();
    agg->serialize_to_column({positive.data(), negative.data()}, 0, wire, 2);
    for (size_t row = 0; row < 2; ++row) {
        auto bytes = wire->get_data_at(row);
        std::string expected(average() ? 40 : 32, 0);
        // +2^127 and -2^127-1 have complementary low 256 bits.
        expected[15] = static_cast<char>(0x80);
        if (row == 1) {
            for (size_t i = 0; i < 32; ++i) {
                expected[i] = static_cast<char>(~static_cast<unsigned char>(expected[i]));
            }
        }
        if (average()) {
            expected[32] = row == 0 ? 2 : 3;
        }
        EXPECT_EQ(std::string(bytes.data, bytes.size), expected);
    }

    if (average()) {
        expect_result(*agg, positive.data(), half);
        expect_result(*agg, negative.data(), (-wide::Int256(half) * 2 - 1) / 3);
    } else {
        auto dest = type->create_column();
        EXPECT_THROW(agg->insert_result_into(positive.data(), *dest), Exception);
        EXPECT_THROW(agg->insert_result_into(negative.data(), *dest), Exception);
        EXPECT_EQ(dest->size(), 0);
    }
    for (size_t first : {0, 1}) {
        agg->deserialize_from_column_row(out.data(), *wire, first, arena);
        agg->merge(out.data(), first == 0 ? negative.data() : positive.data(), arena);
        expect_result(*agg, out.data(), average() ? 0 : -1);
    }
    agg->reset(out.data());
    agg->deserialize_and_merge_from_column_range(out.data(), *wire, 0, 1, arena);
    expect_result(*agg, out.data(), average() ? 0 : -1);
    agg->reset(out.data());
    std::vector<AggregateDataPtr> places = {out.data(), out.data()};
    auto* scratch = arena.aligned_alloc(2 * agg->size_of_data(), agg->align_of_data());
    agg->deserialize_and_merge_vec(places.data(), 0, scratch, wire.get(), arena, 2);
    expect_result(*agg, out.data(), average() ? 0 : -1);
    agg->reset(out.data());
    places[0] = nullptr;
    agg->deserialize_and_merge_vec_selected(places.data(), 0, scratch, wire.get(), arena, 2);
    agg->merge(out.data(), positive.data(), arena);
    expect_result(*agg, out.data(), average() ? 0 : -1);
}

TEST_P(PromotingDecimalTest, NullableRoundTrip) {
    auto nullable = make_nullable(type);
    for (bool v2 : {false, true}) {
        AggregateFunctionAttr attr;
        attr.enable_aggregate_function_null_v2 = v2;
        auto agg = get_function(name(), nullable, nullable, true, attr);
        ASSERT_NE(agg, nullptr);
        for (bool all_null : {false, true}) {
            auto map = ColumnUInt8::create();
            map->get_data().push_back(all_null);
            map->get_data().push_back(1);
            map->get_data().push_back(all_null);
            auto input = ColumnNullable::create(decimal_rows({5, 99, -2}), std::move(map));
            const IColumn* src[] = {input.get()};
            AggregateFunctionGuard state(agg.get()), merged(agg.get());
            agg->add_batch_single_place(3, state.data(), src, arena);
            auto wire = agg->create_serialize_column();
            agg->serialize_without_key_to_column(state.data(), *wire);
            agg->deserialize_and_merge_from_column_range(merged.data(), *wire, 0, 0, arena);
            auto out = nullable->create_column();
            agg->insert_result_into(merged.data(), *out);
            const auto& result = assert_cast<const ColumnNullable&>(*out);
            EXPECT_EQ(result.is_null_at(0), all_null);
            if (!all_null) {
                EXPECT_EQ(assert_cast<const ColumnDecimal<TYPE_DECIMAL128I>&>(
                                  result.get_nested_column())
                                  .get_data()[0]
                                  .value,
                          average() ? 1 : 3);
            }
        }
    }
}

TEST_P(PromotingDecimalTest, StreamingSerializationAndDecimalScale) {
    auto input = std::make_shared<DataTypeDecimal64>(15, 2);
    auto result = std::make_shared<DataTypeDecimal128>(38, average() ? 4 : 2);
    auto agg = get_function(name(), input, result);
    ASSERT_NE(agg, nullptr);
    EXPECT_TRUE(agg->get_return_type()->equals(*result));
    auto col = ColumnDecimal<TYPE_DECIMAL64>::create(0, 2);
    for (auto n : {-100, 1, 1}) {
        col->get_data().emplace_back(n);
    }
    const IColumn* src[] = {col.get()};
    auto singles = agg->create_serialize_column();
    agg->streaming_agg_serialize_to_column(src, singles, 3, arena);
    AggregateFunctionGuard state(agg.get());
    agg->deserialize_and_merge_from_column_range(state.data(), *singles, 0, 2, arena);
    expect_result(*agg, state.data(), average() ? -3266 : -98);
}

TEST_P(PromotingDecimalTest, PreserveNativeDecimal128ResultDomain) {
    const Int128 max_declared = common::exp10_i128(38) - 1;
    // The regular finalizer emits a native Int128 without an extra precision
    // check. The first 39-digit value is still within that defined domain.
    auto input = std::make_shared<DataTypeDecimal128>(38, average() ? 3 : 6);
    auto result = std::make_shared<DataTypeDecimal128>(38, average() ? 4 : 6);
    auto agg = get_function(name(), input, result);
    ASSERT_NE(agg, nullptr);
    auto col = average() ? decimal_rows({(max_declared + 1) / 10}, 3)
                         : decimal_rows({max_declared, 1}, 6);
    const IColumn* src[] = {col.get()};
    AggregateFunctionGuard state(agg.get());
    agg->add_batch_single_place(col->size(), state.data(), src, arena);
    expect_result(*agg, state.data(), max_declared + 1);
    auto regular = get_function(average() ? "avg" : "sum", input, result);
    ASSERT_NE(regular, nullptr);
    AggregateFunctionGuard original(regular.get());
    regular->add_batch_single_place(col->size(), original.data(), src, arena);
    expect_result(*regular, original.data(), max_declared + 1);
}

TEST(PromotingDecimalSumTest, RejectWideStateOverflow) {
    auto type = std::make_shared<DataTypeDecimal128>(38, 6);
    auto sum = get_function("__doris_adaptive_decimal_sum", type, type);
    ASSERT_NE(sum, nullptr);
    auto col = decimal_rows({1, -1});
    const IColumn* src[] = {col.get()};
    Arena arena;
    for (bool negative : {false, true}) {
        AggregateFunctionGuard state(sum.get()), one(sum.get());
        // Seed the transport boundary directly. Reaching it with valid SQL
        // rows would require more than UInt64::max() Decimal128 inputs.
        std::string extreme(32, negative ? 0 : static_cast<char>(0xff));
        extreme[31] = static_cast<char>(negative ? 0x80 : 0x7f);
        VectorBufferReader reader(StringRef(extreme.data(), extreme.size()));
        sum->deserialize(state.data(), reader, arena);
        sum->add(one.data(), src, negative ? 1 : 0, arena);
        EXPECT_THROW(sum->add(state.data(), src, negative ? 1 : 0, arena), Exception);
        EXPECT_THROW(sum->merge(state.data(), one.data(), arena), Exception);
        auto wire = sum->create_serialize_column();
        sum->serialize_without_key_to_column(state.data(), *wire);
        auto bytes = wire->get_data_at(0);
        EXPECT_EQ(std::string(bytes.data, bytes.size), extreme);
    }
}

TEST(PromotingDecimalAverageTest, CheckedCountAndScaleBeforeDivision) {
    auto input = std::make_shared<DataTypeDecimal128>(38, 3);
    auto result = std::make_shared<DataTypeDecimal128>(38, 4);
    auto avg = get_function("__doris_adaptive_decimal_avg", input, result);
    ASSERT_NE(avg, nullptr);
    const Int128 value = common::exp10_i128(37) - 1;
    auto col = decimal_rows({value, value, value}, 3);
    const IColumn* src[] = {col.get()};
    AggregateFunctionGuard state(avg.get()), other(avg.get());
    Arena arena;
    avg->add_batch_single_place(3, state.data(), src, arena);
    expect_result(*avg, state.data(), value * 10);

    // A carry into the next count byte distinguishes little-endian decoding
    // from copying or reversing the count inconsistently on the wire.
    std::string partial(40, 0);
    partial[32] = static_cast<char>(0xff);
    partial[33] = 1;
    VectorBufferReader partial_reader(StringRef(partial.data(), partial.size()));
    avg->deserialize(state.data(), partial_reader, arena);
    avg->add(state.data(), src, 0, arena);
    auto wire = avg->create_serialize_column();
    avg->serialize_without_key_to_column(state.data(), *wire);
    auto bytes = wire->get_data_at(0);
    EXPECT_EQ(bytes.data[32], 0);
    EXPECT_EQ(bytes.data[33], 2);
    expect_result(*avg, state.data(), value * 10 / 512);

    std::string full_count(40, 0);
    std::fill(full_count.begin() + 32, full_count.end(), static_cast<char>(0xff));
    VectorBufferReader full(StringRef(full_count.data(), full_count.size()));
    avg->deserialize(state.data(), full, arena);
    avg->add(other.data(), src, 0, arena);
    EXPECT_THROW(avg->add(state.data(), src, 0, arena), Exception);
    EXPECT_THROW(avg->merge(state.data(), other.data(), arena), Exception);
    EXPECT_THROW(avg->merge(other.data(), state.data(), arena), Exception);
    expect_result(*avg, state.data(), 0);
    expect_result(*avg, other.data(), value * 10);
}

INSTANTIATE_TEST_SUITE_P(SumAndAvg, PromotingDecimalTest, testing::Bool());
} // namespace
} // namespace doris
