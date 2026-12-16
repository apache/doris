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

#include <array>
#include <memory>
#include <string>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/exception.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_variant.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/value/variant/variant_batch_builder.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/aggregate_function_uniq.h"

namespace doris {
namespace {

class AggregateState {
public:
    explicit AggregateState(const IAggregateFunction& function) : _function(function) {
        place = reinterpret_cast<AggregateDataPtr>(
                arena.aligned_alloc(function.size_of_data(), function.align_of_data()));
        function.create(place);
    }

    ~AggregateState() { _function.destroy(place); }

    AggregateState(const AggregateState&) = delete;
    AggregateState& operator=(const AggregateState&) = delete;

    Arena arena;
    AggregateDataPtr place = nullptr;

private:
    const IAggregateFunction& _function;
};

ColumnVariantV2::MutablePtr encoded_values() {
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 7});
    {
        auto row = builder.begin_row();
        row.add_int(1);
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_decimal(10, 1);
        row.finish();
    }
    {
        auto row = builder.begin_row();
        row.add_null();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        auto object = row.start_object();
        object.add_key(StringRef("z"));
        row.add_int(2);
        object.add_key(StringRef("a"));
        row.add_int(1);
        object.finish();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        auto object = row.start_object();
        object.add_key(StringRef("a"));
        row.add_int(1);
        object.add_key(StringRef("z"));
        row.add_int(2);
        object.finish();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        auto array = row.start_array();
        row.add_int(1);
        row.add_int(2);
        array.finish();
        row.finish();
    }
    {
        auto row = builder.begin_row();
        auto array = row.start_array();
        row.add_int(2);
        row.add_int(1);
        array.finish();
        row.finish();
    }

    VariantBatchBuilder block = builder.finish_batch();
    auto column = ColumnVariantV2::create();
    column->insert_encoded_batch(block);
    return column;
}

ColumnVariantV2::MutablePtr typed_int_values() {
    auto values = ColumnInt64::create();
    for (int64_t value : {1, 1, 2, 0}) {
        values->insert_value(value);
    }
    auto nulls = ColumnUInt8::create();
    for (uint8_t value : {0, 0, 0, 1}) {
        nulls->insert_value(value);
    }
    return ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), std::move(nulls)),
            std::make_shared<DataTypeInt64>());
}

ColumnVariantV2::MutablePtr typed_decimal_values() {
    auto values = ColumnDecimal128V3::create(0, 2);
    values->insert_value(Decimal128V3 {100});
    values->insert_value(Decimal128V3 {200});
    auto nulls = ColumnUInt8::create(2, 0);
    return ColumnVariantV2::create_typed(
            ColumnNullable::create(std::move(values), std::move(nulls)),
            std::make_shared<DataTypeDecimal128>(38, 2));
}

void add_column(const IAggregateFunction& function, AggregateState& state, const IColumn& column) {
    const IColumn* columns[] = {&column};
    for (size_t row = 0; row < column.size(); ++row) {
        function.add(state.place, columns, row, state.arena);
    }
}

int64_t result(const IAggregateFunction& function, ConstAggregateDataPtr place) {
    auto output = ColumnInt64::create();
    function.insert_result_into(place, *output);
    return output->get_data().front();
}

TEST(AggregateFunctionUniqVariantTest, CanonicalExactStateCoversEncodedAndTypedValues) {
    AggregateFunctionUniqVariant function({std::make_shared<DataTypeVariantV2>()});
    auto encoded = encoded_values();
    AggregateState destination(function);
    add_column(function, destination, *encoded);
    EXPECT_EQ(result(function, destination.place), 5);

    const size_t used_after_unique_values = destination.arena.used_size();
    const IColumn* columns[] = {encoded.get()};
    function.add(destination.place, columns, 0, destination.arena);
    EXPECT_EQ(destination.arena.used_size(), used_after_unique_values);

    {
        AggregateState typed(function);
        auto values = typed_int_values();
        add_column(function, typed, *values);
        EXPECT_EQ(result(function, typed.place), 3);
        function.merge(destination.place, typed.place, destination.arena);
    }
    EXPECT_EQ(result(function, destination.place), 6);

    {
        AggregateState typed(function);
        auto values = typed_decimal_values();
        add_column(function, typed, *values);
        function.merge(destination.place, typed.place, destination.arena);
    }
    EXPECT_EQ(result(function, destination.place), 6);

    function.reset(destination.place);
    EXPECT_EQ(result(function, destination.place), 0);
}

TEST(AggregateFunctionUniqVariantTest, WindowHashUsesCanonicalValuesWithoutArenaKeys) {
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "multi_distinct_count", {std::make_shared<DataTypeVariantV2>()},
            std::make_shared<DataTypeInt64>(), false, BeExecVersionManager::get_newest_version(),
            {.is_window_function = true, .column_names = {}});
    ASSERT_NE(function, nullptr);
    AggregateState state(*function);
    const size_t initial = state.arena.used_size();
    auto encoded = encoded_values();
    auto ints = typed_int_values();
    auto decimals = typed_decimal_values();
    for (int frame = 0; frame < 3; ++frame) {
        const IColumn* columns[] = {encoded.get()};
        if (frame == 0) {
            add_column(*function, state, *encoded);
        } else if (frame == 1) {
            function->add_batch_single_place(encoded->size(), state.place, columns, state.arena);
        } else {
            std::vector<AggregateDataPtr> places(encoded->size(), state.place);
            function->add_batch(encoded->size(), places.data(), 0, columns, state.arena);
        }
        EXPECT_EQ(result(*function, state.place), 5);
        add_column(*function, state, *ints);
        add_column(*function, state, *decimals);
        EXPECT_EQ(result(*function, state.place), 6);
        EXPECT_EQ(state.arena.used_size(), initial);
        function->reset(state.place);
        EXPECT_EQ(result(*function, state.place), 0);
    }
}

TEST(AggregateFunctionUniqVariantTest, DistributedPartialsKeepCanonicalKeys) {
    const DataTypes types {std::make_shared<DataTypeVariantV2>()};
    const AggregateFunctionUniqVariant legacy_impl(types);
    const IAggregateFunction& legacy = legacy_impl;
    auto encoded = encoded_values();
    for (int version : {19, 20, USE_UNIFIED_NULLABLE_AGGREGATION_VERSION}) {
        auto current = AggregateFunctionSimpleFactory::instance().get(
                "multi_distinct_count", types, std::make_shared<DataTypeInt64>(), false, version);
        ASSERT_NE(current, nullptr);
        ASSERT_NE(dynamic_cast<const AggregateFunctionUniqVariant*>(current.get()), nullptr);
        for (bool old_producer : {false, true}) {
            const IAggregateFunction& producer = old_producer ? legacy : *current;
            const IAggregateFunction& consumer = old_producer ? *current : legacy;
            AggregateState source(producer);
            add_column(producer, source, *encoded);
            auto partial = producer.create_serialize_column();
            producer.serialize_without_key_to_column(source.place, *partial);
            AggregateState destination(consumer);
            consumer.deserialize_and_merge_from_column(destination.place, *partial,
                                                       destination.arena);
            EXPECT_EQ(result(consumer, destination.place), 5);
            add_column(consumer, destination, *encoded);
            EXPECT_EQ(result(consumer, destination.place), 5);
        }
    }
}

TEST(AggregateFunctionUniqVariantTest, SerializedStateOwnsOnlyCanonicalKeys) {
    AggregateFunctionUniqVariant function({std::make_shared<DataTypeVariantV2>()});
    AggregateState source(function);
    auto encoded = encoded_values();
    add_column(function, source, *encoded);

    ColumnString serialized;
    VectorBufferWriter writer(serialized);
    function.serialize(source.place, writer);
    writer.commit();

    AggregateState restored(function);
    VectorBufferReader first_reader(serialized.get_data_at(0));
    function.deserialize(restored.place, first_reader, restored.arena);
    EXPECT_EQ(result(function, restored.place), 5);

    const size_t used_after_first_deserialize = restored.arena.used_size();
    VectorBufferReader second_reader(serialized.get_data_at(0));
    function.deserialize(restored.place, second_reader, restored.arena);
    EXPECT_EQ(result(function, restored.place), 5);
    EXPECT_EQ(restored.arena.used_size(), used_after_first_deserialize);
}

TEST(AggregateFunctionUniqVariantTest, DeserializeAndMergeCopiesNewKeysIntoDestinationArena) {
    AggregateFunctionUniqVariant function({std::make_shared<DataTypeVariantV2>()});
    AggregateState destination(function);
    auto typed = typed_int_values();
    add_column(function, destination, *typed);
    EXPECT_EQ(result(function, destination.place), 3);

    AggregateState scratch(function);
    {
        AggregateState source(function);
        auto encoded = encoded_values();
        add_column(function, source, *encoded);

        ColumnString serialized;
        VectorBufferWriter writer(serialized);
        function.serialize(source.place, writer);
        writer.commit();

        VectorBufferReader reader(serialized.get_data_at(0));
        function.deserialize_and_merge(destination.place, scratch.place, reader, destination.arena);
    }
    EXPECT_EQ(result(function, destination.place), 6);
}

TEST(AggregateFunctionUniqVariantTest, NullableFactorySkipsSqlNullButCountsVariantNull) {
    const DataTypePtr variant_type = std::make_shared<DataTypeVariantV2>();
    const DataTypePtr nullable_type = make_nullable(variant_type);
    AggregateFunctionPtr function = AggregateFunctionSimpleFactory::instance().get(
            "multi_distinct_count", {nullable_type}, std::make_shared<DataTypeInt64>(), false,
            BeExecVersionManager::get_newest_version());
    ASSERT_NE(function, nullptr);

    auto nested = encoded_values();
    auto outer_nulls = ColumnUInt8::create(nested->size(), 0);
    outer_nulls->get_data()[5] = 1;
    ColumnPtr nullable = ColumnNullable::create(std::move(nested), std::move(outer_nulls));

    AggregateState state(*function);
    add_column(*function, state, *nullable);
    EXPECT_EQ(result(*function, state.place), 4);
}

TEST(AggregateFunctionUniqVariantTest, NullableByteCodecDoesNotRetainDuplicatePartialKeys) {
    // One one-byte value and two merges are enough to expose retained duplicate keys.
    // Check both the version-19 wire codec and the persistent AGG_STATE codec.
    VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 1});
    auto row = builder.begin_row();
    row.add_string(StringRef("x"));
    row.finish();
    auto batch = builder.finish_batch();
    auto value = ColumnVariantV2::create();
    value->insert_encoded_batch(batch);
    auto input = ColumnNullable::create(std::move(value), ColumnUInt8::create(1, 0));
    auto type = make_nullable(std::make_shared<DataTypeVariantV2>());
    for (bool persisted : {false, true}) {
        SCOPED_TRACE(persisted);
        auto function = AggregateFunctionSimpleFactory::instance().get(
                "multi_distinct_count", {type}, std::make_shared<DataTypeInt64>(), false,
                persisted ? USE_UNIFIED_NULLABLE_AGGREGATION_VERSION : 19);
        ASSERT_NE(function, nullptr);
        function = persisted
                           ? make_agg_state_compatible_function(std::move(function))
                           : make_nullable_wire_compatible_function(std::move(function), 19, false);
        AggregateState source(*function);
        add_column(*function, source, *input);
        auto serialized = function->create_serialize_column();
        function->serialize_without_key_to_column(source.place, *serialized);

        AggregateState destination(*function);
        function->deserialize_and_merge_from_column(destination.place, *serialized,
                                                    destination.arena);
        EXPECT_EQ(result(*function, destination.place), 1);
        const size_t used_after_first_merge = destination.arena.used_size();
        function->deserialize_and_merge_from_column(destination.place, *serialized,
                                                    destination.arena);
        EXPECT_EQ(result(*function, destination.place), 1);
        // Destroying a scratch hash set does not release its arena bytes. Equal arena use
        // proves that the repeated partial did not retain a second copy of the key.
        EXPECT_EQ(destination.arena.used_size(), used_after_first_merge);
    }
}

TEST(AggregateFunctionUniqVariantTest, FactoryAcceptsPublicVariantAlias) {
    AggregateFunctionPtr function = AggregateFunctionSimpleFactory::instance().get(
            "multi_distinct_count", {std::make_shared<DataTypeVariant>()},
            std::make_shared<DataTypeInt64>(), false, BeExecVersionManager::get_newest_version());
    ASSERT_NE(function, nullptr);
}

} // namespace
} // namespace doris
