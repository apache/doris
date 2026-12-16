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
#include <cmath>
#include <memory>
#include <string>

#include "agent/be_exec_version_manager.h"
#include "common/exception.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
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

TEST(AggregateFunctionUniqKeyTest, StringKeysAgreeAcrossRowAndBatchReaders) {
    auto values = ColumnString::create();
    values->insert_data("a", 1);
    values->insert_data("a\0b", 3);
    const IColumn* columns[] = {values.get()};
    for (const auto* name : {"multi_distinct_count", "multi_distinct_count_distribute_key"}) {
        SCOPED_TRACE(name);
        auto function = AggregateFunctionSimpleFactory::instance().get(
                name, {std::make_shared<DataTypeString>()}, std::make_shared<DataTypeInt64>(),
                false, BeExecVersionManager::get_newest_version());
        ASSERT_NE(function, nullptr);
        AggregateState source(*function);
        function->add(source.place, columns, 0, source.arena);
        function->add_batch_single_place(values->size(), source.place, columns, source.arena);

        // The distributed-key aggregate emits a count, the regular one emits the set.
        auto partial = function->create_serialize_column();
        function->serialize_without_key_to_column(source.place, *partial);
        AggregateState destination(*function);
        function->deserialize_and_merge_from_column(destination.place, *partial, destination.arena);
        EXPECT_EQ(result(*function, destination.place), 2);
    }
}

TEST(AggregateFunctionUniqCollectionTest, BatchAndSingleRowRetainOnlyFingerprints) {
    const auto type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt64>()));
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "multi_distinct_count", {type}, std::make_shared<DataTypeInt64>(), false,
            BeExecVersionManager::get_newest_version());
    ASSERT_NE(function, nullptr);
    auto array = type->create_column();
    const auto one = Field::create_field<TYPE_BIGINT>(Int64(1));
    array->insert(Field::create_field<TYPE_ARRAY>(Array {}));
    array->insert(Field::create_field<TYPE_ARRAY>(Array {one, one, one}));
    const IColumn* columns[] = {array.get()};

    AggregateState first(*function);
    AggregateState second(*function);
    const auto initial = first.arena.used_size();
    AggregateDataPtr places[] = {first.place, second.place};
    function->add_batch(2, places, 0, columns, first.arena, false);
    EXPECT_EQ(first.arena.used_size(), initial);
    EXPECT_EQ(result(*function, first.place), 1);
    EXPECT_EQ(result(*function, second.place), 1);

    // Different input lengths must give equally sized partials with one key each.
    ColumnString partials;
    function->serialize_without_key_to_column(first.place, partials);
    function->serialize_without_key_to_column(second.place, partials);
    EXPECT_EQ(partials.get_data_at(0).size, partials.get_data_at(1).size);
    function->merge(first.place, second.place, first.arena);
    EXPECT_EQ(result(*function, first.place), 2);
    ColumnString merged;
    function->serialize_without_key_to_column(first.place, merged);
    EXPECT_EQ(merged.get_data_at(0).size, partials.get_data_at(0).size + sizeof(UInt128));

    function->add_batch_single_place(2, first.place, columns, first.arena);
    add_column(*function, first, *array);
    EXPECT_EQ(result(*function, first.place), 2);
    EXPECT_EQ(first.arena.used_size(), initial);
}

TEST(AggregateFunctionUniqCollectionTest, MergePreservesNullPositions) {
    const auto type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt64>()));
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "multi_distinct_count", {type}, std::make_shared<DataTypeInt64>(), false,
            BeExecVersionManager::get_newest_version());
    ASSERT_NE(function, nullptr);
    auto array = type->create_column();
    auto one = Field::create_field<TYPE_BIGINT>(Int64(1));
    array->insert(Field::create_field<TYPE_ARRAY>(Array {Field(), one}));
    array->insert(Field::create_field<TYPE_ARRAY>(Array {one, Field()}));
    const IColumn* columns[] = {array.get()};
    AggregateState destination(*function);
    function->add(destination.place, columns, 0, destination.arena);
    {
        AggregateState source(*function);
        add_column(*function, source, *array);
        ColumnString bytes;
        function->serialize_without_key_to_column(source.place, bytes);
        VectorBufferReader reader(bytes.get_data_at(0));
        AggregateState scratch(*function);
        function->deserialize_and_merge(destination.place, scratch.place, reader,
                                        destination.arena);
    }
    const size_t used = destination.arena.used_size();
    add_column(*function, destination, *array);
    EXPECT_EQ(destination.arena.used_size(), used);
    EXPECT_EQ(result(*function, destination.place), 2);
}

TEST(AggregateFunctionUniqCollectionTest, ForEachGrowthDoesNotRetainKeyBytes) {
    const auto item =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt64>()));
    const auto input = std::make_shared<DataTypeArray>(make_nullable(item));
    AggregateFunctionAttr attr;
    attr.is_foreach = true;
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "multi_distinct_count_foreachv2", {input}, item, false,
            BeExecVersionManager::get_newest_version(), attr);
    ASSERT_NE(function, nullptr);

    // Both inputs grow from one position to two and end with one empty array at each
    // position. Only the first input needs to carry an existing key across growth.
    const auto key = Field::create_field<TYPE_ARRAY>(Array {});
    auto used_bytes = [&](const Field& first, const Field& second) {
        auto rows = input->create_column();
        rows->insert(Field::create_field<TYPE_ARRAY>(Array {first}));
        rows->insert(Field::create_field<TYPE_ARRAY>(Array {second, key}));
        AggregateState state(*function);
        add_column(*function, state, *rows);
        auto output = function->get_return_type()->create_column();
        function->insert_result_into(state.place, *output);
        const auto one = Field::create_field<TYPE_BIGINT>(Int64(1));
        EXPECT_EQ((*output)[0], Field::create_field<TYPE_ARRAY>(Array {one, one}));
        return state.arena.used_size();
    };
    EXPECT_EQ(used_bytes(key, Field()), used_bytes(Field(), key));
}

void expect_rejected_collection_state(const IAggregateFunction& function, AggregateState& state,
                                      StringRef bytes) {
    VectorBufferReader reader(bytes);
    EXPECT_THROW(function.deserialize(state.place, reader, state.arena), Exception);
    EXPECT_EQ(result(function, state.place), 0);
}

TEST(AggregateFunctionUniqCollectionTest, RejectsIncompatibleAndTruncatedStates) {
    const auto type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt64>()));
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "multi_distinct_count", {type}, std::make_shared<DataTypeInt64>(), false,
            BeExecVersionManager::get_newest_version());
    ASSERT_NE(function, nullptr);
    AggregateState state(*function);
    ColumnString legacy_bytes;
    VectorBufferWriter writer(legacy_bytes);
    writer.write_var_uint(1);
    writer.write_binary(UInt64 {42});
    writer.commit();
    writer.write_char('K');
    writer.write_var_uint(1);
    writer.write_binary(StringRef("full key"));
    writer.commit();
    for (size_t i = 0; i < legacy_bytes.size(); ++i) {
        expect_rejected_collection_state(*function, state, legacy_bytes.get_data_at(i));
    }

    auto array = type->create_column();
    array->insert(Field::create_field<TYPE_ARRAY>(Array {}));
    AggregateState source(*function);
    add_column(*function, source, *array);
    ColumnString bytes;
    function->serialize_without_key_to_column(source.place, bytes);
    const auto valid = bytes.get_data_at(0);
    for (size_t length = 0; length < valid.size; ++length) {
        expect_rejected_collection_state(*function, state, {valid.data, length});
    }

    // FOREACH serializes consecutive nested states with no per-item length prefix.
    function->serialize_without_key_to_column(source.place, bytes);
    VectorBufferReader both(StringRef(bytes.get_chars().data(), bytes.get_chars().size()));
    function->deserialize(state.place, both, state.arena);
    EXPECT_TRUE(both.has_remaining());
    function->deserialize(state.place, both, state.arena);
    EXPECT_FALSE(both.has_remaining());
    EXPECT_EQ(result(*function, state.place), 1);
}

TEST(AggregateFunctionUniqCollectionTest, FloatingKeysAgreeWithBothShuffleHashes) {
    const auto type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat64>()));
    auto array = type->create_column();
    for (double value : {-0.0, 0.0, std::nan("1"), std::nan("2")}) {
        array->insert(
                Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_DOUBLE>(value)}));
    }
    AggregateFunctionAttr attr;
    attr.is_window_function = true;
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "multi_distinct_count", {type}, std::make_shared<DataTypeInt64>(), false,
            BeExecVersionManager::get_newest_version(), attr);
    ASSERT_NE(function, nullptr);
    AggregateState state(*function);
    const size_t initial = state.arena.used_size();
    add_column(*function, state, *array);
    EXPECT_EQ(result(*function, state.place), 2);
    function->reset(state.place);
    EXPECT_EQ(result(*function, state.place), 0);
    add_column(*function, state, *array);
    EXPECT_EQ(result(*function, state.place), 2);
    EXPECT_EQ(state.arena.used_size(), initial);

    std::array<uint32_t, 4> crc {};
    array->update_crcs_with_value(crc.data(), TYPE_ARRAY, 4);
    EXPECT_EQ(crc[0], crc[1]);
    EXPECT_EQ(crc[2], crc[3]);
    crc.fill(0);
    array->update_crc32c_batch(crc.data(), nullptr);
    EXPECT_EQ(crc[0], crc[1]);
    EXPECT_EQ(crc[2], crc[3]);

    auto floats = ColumnFloat64::create();
    floats->insert_value(-0.0);
    floats->insert_value(0.0);
    Columns fields;
    fields.emplace_back(std::move(floats));
    auto structure = ColumnStruct::create(std::move(fields));
    crc.fill(0);
    structure->update_crc32c_batch(crc.data(), nullptr);
    EXPECT_EQ(crc[0], crc[1]);

    // The value codec must still distinguish -0 from +0 for row storage.
    std::string negative(array->serialize_size_at(0), '\0');
    std::string positive(array->serialize_size_at(1), '\0');
    array->serialize_impl(negative.data(), 0);
    array->serialize_impl(positive.data(), 1);
    EXPECT_NE(negative, positive);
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
