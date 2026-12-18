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

#include "exprs/aggregate/aggregate_function_distinct.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <string>
#include <type_traits>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "core/arena.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/string_buffer.hpp"
#include "exec/common/hash_table/phmap_fwd_decl.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "testutil/column_helper.h"

namespace doris {
namespace {

template <typename T>
class DistinctNumericMergeTest : public testing::Test {};

using IntegerTypes = testing::Types<std::integral_constant<PrimitiveType, TYPE_TINYINT>,
                                    std::integral_constant<PrimitiveType, TYPE_SMALLINT>,
                                    std::integral_constant<PrimitiveType, TYPE_INT>,
                                    std::integral_constant<PrimitiveType, TYPE_BIGINT>,
                                    std::integral_constant<PrimitiveType, TYPE_LARGEINT>>;
TYPED_TEST_SUITE(DistinctNumericMergeTest, IntegerTypes);

TYPED_TEST(DistinctNumericMergeTest, PreserveSourceAndDeduplicateRepeatedMerges) {
    using Data = AggregateFunctionDistinctSingleNumericData<TypeParam::value, false>;
    Arena arena;
    Data destination;
    Data source;
    source.data.insert({1, 2, 3});

    destination.merge(source, arena);
    EXPECT_EQ(destination.data, source.data);
    destination.data.insert(4);
    const auto capacity = destination.data.capacity();
    destination.merge(source, arena);
    EXPECT_EQ(destination.data.size(), 4);
    EXPECT_EQ(destination.data.capacity(), capacity);
    EXPECT_EQ(source.data.size(), 3);
    EXPECT_FALSE(source.data.contains(4));

    Data empty;
    destination.merge(empty, arena);
    EXPECT_EQ(destination.data.size(), 4);
    EXPECT_EQ(destination.data.capacity(), capacity);
    destination.clear();
    destination.merge(empty, arena);
    EXPECT_TRUE(destination.data.empty());
}

TYPED_TEST(DistinctNumericMergeTest, DeserializeIntoExistingDestinationWithoutPopulatingScratch) {
    using Data = AggregateFunctionDistinctSingleNumericData<TypeParam::value, false>;
    Arena arena;
    Data source;
    source.data.insert({1, 2, 3});
    ColumnString serialized;
    VectorBufferWriter writer(serialized);
    source.serialize(writer);
    writer.commit();

    Data destination;
    Data scratch;
    destination.data.insert(4);
    for (int repeat = 0; repeat < 2; ++repeat) {
        VectorBufferReader reader(serialized.get_data_at(0));
        destination.deserialize_and_merge(scratch, reader, arena);
        EXPECT_EQ(destination.data.size(), 4);
        for (int value : {1, 2, 3, 4}) {
            EXPECT_TRUE(destination.data.contains(value));
        }
        // The optimization must not materialize the serialized set in the scratch state.
        EXPECT_TRUE(scratch.data.empty());
        EXPECT_EQ(scratch.data.capacity(), 0);
    }

    Data empty;
    ColumnString serialized_empty;
    VectorBufferWriter empty_writer(serialized_empty);
    empty.serialize(empty_writer);
    empty_writer.commit();
    VectorBufferReader empty_reader(serialized_empty.get_data_at(0));
    destination.deserialize_and_merge(scratch, empty_reader, arena);
    EXPECT_EQ(destination.data.size(), 4);

    destination.clear();
    VectorBufferReader reader(serialized.get_data_at(0));
    destination.deserialize_and_merge(scratch, reader, arena);
    EXPECT_EQ(destination.data, source.data);
    EXPECT_TRUE(scratch.data.empty());
}

void add_column(const IAggregateFunction& function, AggregateDataPtr place, const IColumn& column,
                Arena& arena) {
    const IColumn* columns[] = {&column};
    function.add_batch_single_place(column.size(), place, columns, arena);
}

class DistinctMergeDispatchTest : public testing::TestWithParam<bool> {
protected:
    AggregateFunctionPtr function(const std::string& name, const DataTypePtr& input_type,
                                  const DataTypePtr& result_type, bool result_nullable) {
        auto function = AggregateFunctionSimpleFactory::instance().get(
                name, {input_type}, result_type, result_nullable,
                BeExecVersionManager::get_newest_version());
        return GetParam() ? function : make_agg_state_compatible_function(std::move(function));
    }
};

TEST_P(DistinctMergeDispatchTest, NullableSumMergesColumnRangesAndAllNullStates) {
    auto type = make_nullable(std::make_shared<DataTypeInt64>());
    auto aggregate = function("multi_distinct_sum", type, type, true);
    ASSERT_NE(aggregate, nullptr);
    Arena arena;
    AggregateFunctionGuard source(aggregate.get());
    AggregateFunctionGuard destination(aggregate.get());
    auto serialized = aggregate->get_serialized_type()->create_column();

    auto first = ColumnHelper::create_nullable_column<DataTypeInt64>({1, 2, 2, 99}, {0, 0, 0, 1});
    add_column(*aggregate, source.data(), *first, arena);
    aggregate->serialize_without_key_to_column(source.data(), *serialized);
    aggregate->reset(source.data());
    auto second = ColumnHelper::create_nullable_column<DataTypeInt64>({2, 3, 99}, {0, 0, 1});
    add_column(*aggregate, source.data(), *second, arena);
    aggregate->serialize_without_key_to_column(source.data(), *serialized);
    aggregate->reset(source.data());
    auto nulls = ColumnHelper::create_nullable_column<DataTypeInt64>({99, 99}, {1, 1});
    add_column(*aggregate, source.data(), *nulls, arena);
    aggregate->serialize_without_key_to_column(source.data(), *serialized);

    auto initial = ColumnHelper::create_nullable_column<DataTypeInt64>({10}, {0});
    add_column(*aggregate, destination.data(), *initial, arena);
    for (int repeat = 0; repeat < 2; ++repeat) {
        aggregate->deserialize_and_merge_from_column(destination.data(), *serialized, arena);
    }
    auto result = type->create_column();
    aggregate->insert_result_into(destination.data(), *result);
    EXPECT_TRUE(ColumnHelper::column_equal(
            std::move(result), ColumnHelper::create_nullable_column<DataTypeInt64>({16}, {0})));

    aggregate->reset(destination.data());
    aggregate->deserialize_and_merge_from_column_range(destination.data(), *serialized, 2, 2,
                                                       arena);
    result = type->create_column();
    aggregate->insert_result_into(destination.data(), *result);
    EXPECT_TRUE(ColumnHelper::column_equal(
            std::move(result), ColumnHelper::create_nullable_column<DataTypeInt64>({0}, {1})));
}

TEST_P(DistinctMergeDispatchTest, GroupedAndSelectedBatchMerges) {
    for (bool nullable : {false, true}) {
        DataTypePtr type = std::make_shared<DataTypeInt64>();
        if (nullable) {
            type = make_nullable(type);
        }
        auto aggregate = function("multi_distinct_sum", type, type, nullable);
        ASSERT_NE(aggregate, nullptr);
        Arena arena;
        AggregateFunctionGuard source(aggregate.get());
        AggregateFunctionGuard destination(aggregate.get());
        auto serialized = aggregate->get_serialized_type()->create_column();
        for (const auto& values : {std::vector<Int64> {1, 2, 2}, std::vector<Int64> {2, 3}}) {
            auto column = type->create_column();
            for (auto value : values) {
                column->insert(Field::create_field<TYPE_BIGINT>(value));
            }
            aggregate->reset(source.data());
            add_column(*aggregate, source.data(), *column, arena);
            aggregate->serialize_without_key_to_column(source.data(), *serialized);
        }

        auto* scratch = reinterpret_cast<AggregateDataPtr>(
                arena.aligned_alloc(2 * aggregate->size_of_data(), aggregate->align_of_data()));
        std::array<AggregateDataPtr, 2> places {destination.data(), destination.data()};
        aggregate->deserialize_and_merge_vec(places.data(), 0, scratch, serialized.get(), arena, 2);
        auto result = type->create_column();
        aggregate->insert_result_into(destination.data(), *result);
        EXPECT_EQ(type->to_string(*result, 0), "6");

        aggregate->reset(destination.data());
        places[0] = nullptr;
        aggregate->deserialize_and_merge_vec_selected(places.data(), 0, scratch, serialized.get(),
                                                      arena, 2);
        result = type->create_column();
        aggregate->insert_result_into(destination.data(), *result);
        EXPECT_EQ(type->to_string(*result, 0), "5");
    }
}

TEST_P(DistinctMergeDispatchTest, GenericStringStateOwnsKeysAfterInputBufferIsReleased) {
    auto type = std::make_shared<DataTypeString>();
    auto aggregate = function("multi_distinct_min", type, type, false);
    ASSERT_NE(aggregate, nullptr);
    auto serialized = ColumnString::create();
    const std::string first(512, 'a');
    const std::string second(512, 'b');
    {
        Arena source_arena;
        AggregateFunctionGuard source(aggregate.get());
        auto column = ColumnHelper::create_column<DataTypeString>({first, second, first});
        add_column(*aggregate, source.data(), *column, source_arena);
        aggregate->serialize_without_key_to_column(source.data(), *serialized);
    }

    Arena arena;
    AggregateFunctionGuard destination(aggregate.get());
    aggregate->deserialize_and_merge_from_column(destination.data(), *serialized, arena);
    std::fill(serialized->get_chars().begin(), serialized->get_chars().end(), '?');
    serialized.reset();
    auto result = type->create_column();
    aggregate->insert_result_into(destination.data(), *result);
    EXPECT_EQ(result->get_data_at(0).to_string(), first);
}

INSTANTIATE_TEST_SUITE_P(NullImplementations, DistinctMergeDispatchTest, testing::Bool());

TEST(AggregateFunctionDistinctGenericMemoryTest, DuplicateSingleStringDoesNotGrowArena) {
    auto input = ColumnString::create();
    const std::string value(1024, 'x');
    input->insert_data(value.data(), value.size());
    const IColumn* columns[] = {input.get()};

    Arena arena;
    AggregateFunctionDistinctSingleGenericData<false> state;
    state.add(columns, 1, 0, arena);
    const size_t used_after_first_value = arena.used_size();
    state.add(columns, 1, 0, arena);
    EXPECT_EQ(state.data.size(), 1);
    EXPECT_EQ(arena.used_size(), used_after_first_value);

    AggregateFunctionDistinctSingleGenericData<false> rhs;
    Arena rhs_arena;
    rhs.add(columns, 1, 0, rhs_arena);
    state.merge(rhs, arena);
    EXPECT_EQ(state.data.size(), 1);
    EXPECT_EQ(arena.used_size(), used_after_first_value);
}

TEST(AggregateFunctionDistinctGenericMemoryTest, DuplicateStableSingleStringDoesNotGrowArena) {
    auto input = ColumnString::create();
    const std::string value(1024, 'x');
    input->insert_data(value.data(), value.size());
    const IColumn* columns[] = {input.get()};

    Arena arena;
    AggregateFunctionDistinctSingleGenericData<true> state;
    state.add(columns, 1, 0, arena);
    const size_t used_after_first_value = arena.used_size();
    state.add(columns, 1, 0, arena);
    EXPECT_EQ(state.data.size(), 1);
    EXPECT_EQ(arena.used_size(), used_after_first_value);
}

TEST(AggregateFunctionDistinctGenericMemoryTest, DuplicateTupleDoesNotGrowArena) {
    auto input = ColumnString::create();
    const std::string value(1024, 'x');
    input->insert_data(value.data(), value.size());
    auto order = ColumnInt64::create();
    order->insert_value(7);
    const IColumn* columns[] = {input.get(), order.get()};

    Arena arena;
    AggregateFunctionDistinctMultipleGenericData<false> state;
    state.add(columns, 2, 0, arena);
    const size_t used_after_first_value = arena.used_size();
    state.add(columns, 2, 0, arena);
    EXPECT_EQ(state.data.size(), 1);
    EXPECT_EQ(arena.used_size(), used_after_first_value);

    AggregateFunctionDistinctMultipleGenericData<true> stable_state;
    Arena stable_arena;
    stable_state.add(columns, 2, 0, stable_arena);
    const size_t stable_used_after_first_value = stable_arena.used_size();
    stable_state.add(columns, 2, 0, stable_arena);
    EXPECT_EQ(stable_state.data.size(), 1);
    EXPECT_EQ(stable_arena.used_size(), stable_used_after_first_value);
}

TEST(AggregateFunctionDistinctGenericMemoryTest, DuplicateTupleAcrossArenaChunkDoesNotGrowArena) {
    auto input = ColumnString::create();
    const std::string value(80, 'x');
    input->insert_data(value.data(), value.size());
    auto order = ColumnInt64::create();
    order->insert_value(7);
    const IColumn* columns[] = {input.get(), order.get()};
    Arena arena(256);
    AggregateFunctionDistinctMultipleGenericData<false> state;
    state.add(columns, 2, 0, arena);
    // Leave room for the first serialized argument, but not for the full tuple.
    const size_t first_size = input->serialize_size_at(0);
    const size_t tuple_size = first_size + order->serialize_size_at(0);
    ASSERT_LT(first_size, tuple_size);
    const size_t remaining = arena.remaining_space_in_current_chunk();
    ASSERT_GE(remaining, first_size);
    arena.alloc(remaining - first_size);
    const size_t before = arena.used_size();
    state.add(columns, 2, 0, arena);
    EXPECT_EQ(arena.used_size(), before);
    EXPECT_EQ(state.data.size(), 1);
}

TEST(AggregateFunctionDistinctGenericMemoryTest, TupleBytesMatchLegacySerialization) {
    const auto check = [](const DataTypes& types, const std::vector<Field>& values) {
        MutableColumns inputs;
        std::vector<const IColumn*> columns;
        for (size_t i = 0; i < types.size(); ++i) {
            inputs.emplace_back(types[i]->create_column());
            inputs.back()->insert(values[i]);
            columns.push_back(inputs.back().get());
        }

        Arena legacy_arena;
        const char* begin = nullptr;
        StringRef legacy_key(static_cast<const char*>(nullptr), 0);
        for (const auto* column : columns) {
            const auto part = column->serialize_value_into_arena(0, legacy_arena, begin);
            legacy_key.data = part.data - legacy_key.size;
            legacy_key.size += part.size;
        }

        Arena arena;
        AggregateFunctionDistinctMultipleGenericData<false> state;
        state.add(columns.data(), columns.size(), 0, arena);
        ASSERT_EQ(state.data.size(), 1);
        const auto key = *state.data.begin();
        ASSERT_EQ(key.size, legacy_key.size);
        EXPECT_EQ(std::string(key.data, key.size), std::string(legacy_key.data, legacy_key.size));

        auto restored = state.get_arguments(types);
        for (size_t i = 0; i < types.size(); ++i) {
            EXPECT_TRUE(ColumnHelper::column_equal(std::move(inputs[i]), std::move(restored[i])));
        }
    };

    check({std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt64>()},
          {Field::create_field<TYPE_STRING>(String("value")), Field::create_field<TYPE_BIGINT>(7)});
    check({make_nullable(std::make_shared<DataTypeString>()), std::make_shared<DataTypeInt64>()},
          {Field(), Field::create_field<TYPE_BIGINT>(7)});
    check({std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt64>())),
           std::make_shared<DataTypeString>()},
          {Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_BIGINT>(1), Field()}),
           Field::create_field<TYPE_STRING>(String("x"))});
    auto nullable_int = make_nullable(std::make_shared<DataTypeInt64>());
    auto nullable_string = make_nullable(std::make_shared<DataTypeString>());
    check({std::make_shared<DataTypeStruct>(DataTypes {nullable_int, nullable_string}),
           std::make_shared<DataTypeInt64>()},
          {Field::create_field<TYPE_STRUCT>(
                   Struct {Field::create_field<TYPE_BIGINT>(7),
                           Field::create_field<TYPE_STRING>(String("member"))}),
           Field::create_field<TYPE_BIGINT>(8)});
    check({std::make_shared<DataTypeMap>(nullable_string, nullable_int),
           std::make_shared<DataTypeString>()},
          {Field::create_field<TYPE_MAP>(Map {
                   Field::create_field<TYPE_ARRAY>(
                           Array {Field::create_field<TYPE_STRING>(String("key"))}),
                   Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_BIGINT>(9)})}),
           Field::create_field<TYPE_STRING>(String("tail"))});
}

} // namespace
} // namespace doris
