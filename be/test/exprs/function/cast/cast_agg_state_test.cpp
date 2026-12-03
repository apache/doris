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

#include "core/column/column_array.h"
#include "core/column/column_complex.h"
#include "core/column/column_const.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_number.h"
#include "core/value/bitmap_value.h"
#include "exprs/function/cast/cast_base.h"

namespace doris {
namespace {

std::shared_ptr<DataTypeAggState> bitmap_state_type(int version) {
    return std::make_shared<DataTypeAggState>(
            DataTypes {make_nullable(std::make_shared<DataTypeBitMap>())}, false,
            "bitmap_intersect", version, nullptr);
}

ColumnPtr bitmap_states(int version) {
    auto type = bitmap_state_type(version);
    auto function = type->get_nested_function();
    Arena arena;
    AggregateFunctionGuard state(function.get());
    auto output = type->create_column();
    // Three states distinguish no input, a real empty set, and the set {7}.
    function->serialize_without_key_to_column(state.data(), *output);
    for (const auto& bitmap : {BitmapValue(), BitmapValue(uint64_t {7})}) {
        function->reset(state.data());
        auto values = ColumnBitmap::create();
        values->insert_value(bitmap);
        auto input = ColumnNullable::create(std::move(values), ColumnUInt8::create(1, 0));
        const IColumn* columns[] = {input.get()};
        function->add(state.data(), columns, 0, arena);
        function->serialize_without_key_to_column(state.data(), *output);
    }
    return output;
}

} // namespace

TEST(AggStateCastTest, BitmapVersionMatrix) {
    for (int source_version : {19, 20, 21}) {
        const auto input = bitmap_states(source_version);
        for (int target_version : {19, 20, 21}) {
            const auto source_type = bitmap_state_type(source_version);
            const auto target_type = bitmap_state_type(target_version);
            auto cast = CastWrapper::bind_cast_executor({}, source_type, target_type);
            ColumnWithTypeAndName source {input, source_type, "source"};
            ColumnWithTypeAndName target {nullptr, target_type, "target"};
            ASSERT_TRUE(cast(nullptr, source, target, 3, nullptr).ok());
            const auto expected = bitmap_states(target_version);
            for (size_t row = 0; row < 3; ++row) {
                // An upgrade preserves the old empty Bitmap. It cannot recover
                // the no-input information that the old writer discarded.
                const auto& reference = target_version >= source_version ? input : expected;
                EXPECT_EQ(target.column->get_data_at(row), reference->get_data_at(row));
            }
            if (source_version < 21 || target_version == 21) {
                EXPECT_EQ(input.get(), target.column.get());
            }
        }
    }
}

TEST(AggStateCastTest, ArrayElementCodecConversion) {
    const auto source_state = bitmap_state_type(21);
    const auto target_state = bitmap_state_type(19);
    const auto source_type = std::make_shared<DataTypeArray>(source_state);
    const auto target_type = std::make_shared<DataTypeArray>(target_state);
    EXPECT_FALSE(source_type->equals(*target_type));
    // One array row with one no-input state is enough. If element equality ignores
    // the codec, the ARRAY cast copies the v21 marker [0] into a v19 element.
    // ARRAY stores nullable elements. This element is a present state, not SQL NULL.
    auto element =
            ColumnNullable::create(bitmap_states(21)->clone_resized(1), ColumnUInt8::create(1, 0));
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(1);
    ColumnWithTypeAndName source {ColumnArray::create(std::move(element), std::move(offsets)),
                                  source_type, "source"};
    ColumnWithTypeAndName target {nullptr, target_type, "target"};
    auto cast = CastWrapper::bind_cast_executor({}, source_type, target_type);
    ASSERT_TRUE(cast(nullptr, source, target, 1, nullptr).ok());
    const auto& result = assert_cast<const ColumnArray&>(*target.column);
    // The published v19 representation is a present nullable state with an empty Bitmap.
    const auto& values = assert_cast<const ColumnNullable&>(result.get_data());
    EXPECT_FALSE(values.is_null_at(0));
    EXPECT_EQ(values.get_nested_column().get_data_at(0).to_string(), std::string("\1\1\0", 3));
}

TEST(AggStateCastTest, NestedSumCodecChangeReusesPayload) {
    // ANY_VALUE embeds the inner SUM column using the outer version (21).
    // The SUM codec change from 20 to 21 does not change that fixed column.
    auto old_sum = std::make_shared<DataTypeAggState>(DataTypes {std::make_shared<DataTypeInt64>()},
                                                      true, "sum", 20, nullptr);
    auto new_sum = std::make_shared<DataTypeAggState>(DataTypes {std::make_shared<DataTypeInt64>()},
                                                      true, "sum", 21, nullptr);
    auto old_outer =
            std::make_shared<DataTypeAggState>(DataTypes {old_sum}, true, "any_value", 21, nullptr);
    auto new_outer =
            std::make_shared<DataTypeAggState>(DataTypes {new_sum}, true, "any_value", 21, nullptr);
    Arena arena;
    auto sum = old_sum->get_nested_function();
    AggregateFunctionGuard sum_state(sum.get());
    auto values = ColumnInt64::create();
    values->insert_value(7);
    const IColumn* input[] = {values.get()};
    sum->add(sum_state.data(), input, 0, arena);
    auto inner_column = old_sum->create_column();
    sum->serialize_without_key_to_column(sum_state.data(), *inner_column);
    auto outer = old_outer->get_nested_function();
    AggregateFunctionGuard outer_state(outer.get());
    const IColumn* inner[] = {inner_column.get()};
    outer->add(outer_state.data(), inner, 0, arena);
    auto stored = old_outer->create_column();
    outer->serialize_without_key_to_column(outer_state.data(), *stored);
    ColumnWithTypeAndName source {stored->get_ptr(), old_outer, "source"};
    ColumnWithTypeAndName target {nullptr, new_outer, "target"};
    auto cast = CastWrapper::bind_cast_executor({}, old_outer, new_outer);
    ASSERT_TRUE(cast(nullptr, source, target, 1, nullptr).ok());
    EXPECT_EQ(source.column.get(), target.column.get());
    // Read the copied bytes with the new signature, then compare the recovered
    // inner state. Checking only the pointer would miss a decoder mismatch.
    auto reader = new_outer->get_nested_function();
    AggregateFunctionGuard decoded(reader.get());
    reader->deserialize_and_merge_from_column(decoded.data(), *target.column, arena);
    auto result = reader->get_return_type()->create_column();
    reader->insert_result_into(decoded.data(), *result);
    EXPECT_EQ(result->get_data_at(0), inner_column->get_data_at(0));
}

TEST(AggStateCastTest, OuterNullConstantAndEmptyBatch) {
    const auto source_type = bitmap_state_type(21);
    const auto target_type = bitmap_state_type(19);
    const auto states = bitmap_states(21);
    auto nested = states->clone_resized(0);
    // The first [0] is hidden by SQL NULL. The second is a real no-input state.
    nested->insert_from(*states, 0);
    nested->insert_range_from(*states, 0, 3);
    auto nulls = ColumnUInt8::create(4, 0);
    nulls->get_data()[0] = 1;
    ColumnPtr input = ColumnNullable::create(std::move(nested), std::move(nulls));
    ColumnWithTypeAndName source {input, make_nullable(source_type), "source"};
    ColumnWithTypeAndName target {nullptr, make_nullable(target_type), "target"};
    auto cast = CastWrapper::bind_cast_executor({}, source.type, target.type);
    ASSERT_TRUE(cast(nullptr, source, target, 4, nullptr).ok());
    const auto& result = assert_cast<const ColumnNullable&>(*target.column);
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_FALSE(result.is_null_at(1));
    EXPECT_EQ(result.get_nested_column().get_data_at(0), states->get_data_at(0));
    EXPECT_EQ(result.get_nested_column().get_data_at(1).to_string(), std::string("\1\1\0", 3));
    EXPECT_EQ(result.get_nested_column().get_data_at(2), states->get_data_at(1));
    EXPECT_EQ(result.get_nested_column().get_data_at(3), states->get_data_at(2));

    // Ordinary Bitmap states need no copy, even when the type version decreases.
    source = {states->cut(1, 2), source_type, "source"};
    target = {nullptr, target_type, "target"};
    cast = CastWrapper::bind_cast_executor({}, source.type, target.type);
    ASSERT_TRUE(cast(nullptr, source, target, 2, nullptr).ok());
    EXPECT_EQ(source.column.get(), target.column.get());

    auto one = states->clone_resized(1);
    source = {ColumnConst::create(std::move(one), 2), source_type, "source"};
    ASSERT_TRUE(cast(nullptr, source, target, 2, nullptr).ok());
    const auto& constant = assert_cast<const ColumnConst&>(*target.column);
    EXPECT_EQ(constant.size(), 2);
    EXPECT_EQ(constant.get_data_column().get_data_at(0).to_string(), std::string("\1\1\0", 3));

    // A parent container can hide one row of a constant state. Expand the constant
    // and convert only the visible row; do not replace the hidden marker.
    const NullMap parent_null_map {1, 0};
    ASSERT_TRUE(cast(nullptr, source, target, 2, parent_null_map.data()).ok());
    EXPECT_EQ(target.column->get_data_at(0), states->get_data_at(0));
    EXPECT_EQ(target.column->get_data_at(1).to_string(), std::string("\1\1\0", 3));

    source.column = states->clone_resized(0);
    ASSERT_TRUE(cast(nullptr, source, target, 0, nullptr).ok());
    EXPECT_EQ(target.column->size(), 0);
}

TEST(AggStateCastTest, CompatibleColumnsStayShared) {
    // Include a native Bitmap column. The marker conversion applies only to
    // nullable-input Bitmap states, whose storage column is String.
    for (const auto& name : {"sum", "avg", "count", "bitmap_intersect"}) {
        const bool bitmap = std::string(name) == "bitmap_intersect";
        const bool result_nullable = !bitmap && std::string(name) != "count";
        const DataTypePtr argument_type = bitmap ? std::make_shared<DataTypeBitMap>()
                                                 : make_nullable(std::make_shared<DataTypeInt64>());
        for (int source_version : {19, 20, 21}) {
            auto source_type = std::make_shared<DataTypeAggState>(
                    DataTypes {argument_type}, result_nullable, name, source_version, nullptr);
            auto function = source_type->get_nested_function();
            AggregateFunctionGuard state(function.get());
            auto input = source_type->create_column();
            function->serialize_without_key_to_column(state.data(), *input);
            ColumnPtr serialized = std::move(input);
            for (int target_version : {19, 20, 21}) {
                auto target_type = std::make_shared<DataTypeAggState>(source_type->get_sub_types(),
                                                                      result_nullable, name,
                                                                      target_version, nullptr);
                auto cast = CastWrapper::bind_cast_executor({}, source_type, target_type);
                ColumnWithTypeAndName source {serialized, source_type, "source"};
                ColumnWithTypeAndName target {nullptr, target_type, "target"};
                ASSERT_TRUE(cast(nullptr, source, target, 1, nullptr).ok());
                EXPECT_EQ(serialized.get(), target.column.get());
            }
        }
    }
}

} // namespace doris
