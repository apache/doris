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
#include <cmath>
#include <hll.hpp>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "common/status.h"
#include "core/column/column.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_varbinary.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_varbinary.h"
#include "exec/common/hash_table/hash.h"
#include "exprs/aggregate/aggregate_function_datasketches_hll_union_agg.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "testutil/test_config.h"

namespace doris {

void register_aggregate_function_datasketches_HLL_union_agg(
        AggregateFunctionSimpleFactory& factory);

class AggregateFunctionDataSketchesHllUnionAggTest : public ::testing::Test {
protected:
    using Data = AggregateFunctionHllSketchData<TYPE_STRING>;
    using Sketch = Data::Sketch;

    void SetUp() override { arena = std::make_unique<Arena>(); }

    void TearDown() override { arena.reset(); }

    static Sketch create_sketch(uint8_t lg_k, uint64_t start, uint64_t count) {
        Sketch sketch(lg_k, datasketches::HLL_8, false, Data::Alloc());
        for (uint64_t value = start; value < start + count; ++value) {
            sketch.update(value);
        }
        return sketch;
    }

    std::unique_ptr<Arena> arena;
};

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testBasicUnion) {
    // Create test: union multiple hll sketches and get correct cardinality estimate
    DataTypePtr input_type = std::make_shared<DataTypeString>();
    DataTypes argument_types = {input_type};

    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_STRING, AggregateFunctionHllSketchData<TYPE_STRING>>>(argument_types);

    // Create 2 different hll sketches, each with 100 unique values
    datasketches::hll_sketch sketch1(8); // lg_k=8
    for (int i = 0; i < 100; i++) {
        sketch1.update(i);
    }

    datasketches::hll_sketch sketch2(8);
    for (int i = 50; i < 150; i++) {
        sketch2.update(i);
    }

    // Serialize both sketches into string column
    auto column_string = ColumnString::create();
    const auto ser1 = sketch1.serialize_compact();
    column_string->insert_data((const char*)(ser1.data()), ser1.size());
    const auto ser2 = sketch2.serialize_compact();
    column_string->insert_data((const char*)(ser2.data()), ser2.size());

    // Create aggregate data place
    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    // Add both rows
    const IColumn* columns[1] = {column_string.get()};
    agg_func->add(place, columns, 0, *arena);
    agg_func->add(place, columns, 1, *arena);

    // Get result
    ColumnFloat64 result_column;
    agg_func->insert_result_into(place, result_column);

    double estimate = result_column.get_data()[0];
    EXPECT_GE(estimate, 130.0);
    EXPECT_LE(estimate, 170.0);

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testMergeTwoAggStates) {
    DataTypePtr input_type = std::make_shared<DataTypeString>();
    DataTypes argument_types = {input_type};

    using AggFunc =
            AggregateFunctionDataSketchesHllUnionAgg<TYPE_STRING,
                                                     AggregateFunctionHllSketchData<TYPE_STRING>>;
    auto agg_func = std::make_shared<AggFunc>(argument_types);

    // Create two separate aggregate states
    AggregateDataPtr place1 =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place1);

    AggregateDataPtr place2 =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place2);

    // Add different data to each state
    datasketches::hll_sketch sketch1(8);
    for (int i = 0; i < 100; i++) sketch1.update(i);
    const auto ser1 = sketch1.serialize_compact();

    datasketches::hll_sketch sketch2(8);
    for (int i = 100; i < 200; i++) sketch2.update(i);
    const auto ser2 = sketch2.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)(ser1.data()), ser1.size());
    column_string->insert_data((const char*)(ser2.data()), ser2.size());

    const IColumn* columns[1] = {column_string.get()};
    agg_func->add(place1, columns, 0, *arena);
    agg_func->add(place2, columns, 1, *arena);

    // Merge second state into first
    agg_func->merge(place1, place2, *arena);

    // Get result
    ColumnFloat64 result;
    agg_func->insert_result_into(place1, result);
    double estimate = result.get_data()[0];

    EXPECT_GE(estimate, 170.0);
    EXPECT_LE(estimate, 230.0); // 200 unique values expected

    agg_func->destroy(place1);
    agg_func->destroy(place2);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testMergeEmptyStateDoesNotCrash) {
    DataTypePtr input_type = std::make_shared<DataTypeString>();
    DataTypes argument_types = {input_type};

    using AggFunc =
            AggregateFunctionDataSketchesHllUnionAgg<TYPE_STRING,
                                                     AggregateFunctionHllSketchData<TYPE_STRING>>;
    auto agg_func = std::make_shared<AggFunc>(argument_types);

    AggregateDataPtr place_with_data =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place_with_data);

    AggregateDataPtr empty_rhs_place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(empty_rhs_place);

    datasketches::hll_sketch sketch(8, datasketches::HLL_8);
    for (int i = 0; i < 100; ++i) {
        sketch.update(i);
    }
    const auto ser = sketch.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)ser.data(), ser.size());
    const IColumn* columns[1] = {column_string.get()};
    agg_func->add(place_with_data, columns, 0, *arena);

    // Covers the "all NULL" style path: rhs exists but never saw add().
    EXPECT_NO_THROW(agg_func->merge(place_with_data, empty_rhs_place, *arena));

    ColumnFloat64 result;
    agg_func->insert_result_into(place_with_data, result);
    EXPECT_DOUBLE_EQ(result.get_data()[0], sketch.get_estimate());

    // Empty string is invalid serialized sketch and should be rejected by add().
    // Merge-empty-state coverage is handled by the "never saw add()" path above.

    AggregateDataPtr empty_lhs_place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(empty_lhs_place);
    EXPECT_NO_THROW(agg_func->merge(empty_lhs_place, empty_rhs_place, *arena));

    ColumnFloat64 empty_merge_result;
    agg_func->insert_result_into(empty_lhs_place, empty_merge_result);
    EXPECT_DOUBLE_EQ(empty_merge_result.get_data()[0], 0.0);

    agg_func->destroy(place_with_data);
    agg_func->destroy(empty_rhs_place);
    agg_func->destroy(empty_lhs_place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testEmptyState) {
    DataTypePtr input_type = std::make_shared<DataTypeString>();
    DataTypes argument_types = {input_type};

    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_STRING, AggregateFunctionHllSketchData<TYPE_STRING>>>(argument_types);

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    ColumnFloat64 result;
    agg_func->insert_result_into(place, result);
    EXPECT_DOUBLE_EQ(result.get_data()[0], 0.0);

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testSerializeDeserialize) {
    DataTypePtr input_type = std::make_shared<DataTypeString>();
    DataTypes argument_types = {input_type};

    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_STRING, AggregateFunctionHllSketchData<TYPE_STRING>>>(argument_types);

    // Add some data
    datasketches::hll_sketch sketch(8);
    for (int i = 0; i < 100; i++) sketch.update(i);
    const auto ser = sketch.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)(ser.data()), ser.size());

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    const IColumn* columns[1] = {column_string.get()};
    agg_func->add(place, columns, 0, *arena);

    // Serialize
    auto buffer = ColumnString::create();
    BufferWritable w(*buffer);
    agg_func->serialize(place, w);
    w.commit();

    // Deserialize into new state
    AggregateDataPtr new_place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(new_place);

    BufferReadable r(buffer->get_data_at(0));
    agg_func->deserialize(new_place, r, *arena);

    // Compare results
    ColumnFloat64 result1, result2;
    agg_func->insert_result_into(place, result1);
    agg_func->insert_result_into(new_place, result2);

    EXPECT_DOUBLE_EQ(result1.get_data()[0], result2.get_data()[0]);

    agg_func->destroy(place);
    agg_func->destroy(new_place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testReset) {
    DataTypePtr input_type = std::make_shared<DataTypeString>();
    DataTypes argument_types = {input_type};

    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_STRING, AggregateFunctionHllSketchData<TYPE_STRING>>>(argument_types);

    datasketches::hll_sketch sketch(8);
    for (int i = 0; i < 100; i++) sketch.update(i);
    auto ser = sketch.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)(ser.data()), ser.size());

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    const IColumn* columns[1] = {column_string.get()};
    agg_func->add(place, columns, 0, *arena);

    // Reset
    agg_func->reset(place);

    ColumnFloat64 result;
    agg_func->insert_result_into(place, result);
    EXPECT_DOUBLE_EQ(result.get_data()[0], 0.0);

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testResetThenAddReinitializesState) {
    DataTypePtr input_type = std::make_shared<DataTypeString>();
    DataTypes argument_types = {input_type};

    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_STRING, AggregateFunctionHllSketchData<TYPE_STRING>>>(argument_types);

    datasketches::hll_sketch sketch1(8, datasketches::HLL_8);
    for (int i = 0; i < 7; ++i) {
        sketch1.update(i);
    }
    const auto ser1 = sketch1.serialize_compact();

    datasketches::hll_sketch sketch2(8, datasketches::HLL_8);
    for (int i = 10; i < 17; ++i) {
        sketch2.update(i);
    }
    const auto ser2 = sketch2.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)ser1.data(), ser1.size());
    column_string->insert_data((const char*)ser2.data(), ser2.size());
    const IColumn* columns[1] = {column_string.get()};

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    agg_func->add(place, columns, 0, *arena);
    agg_func->reset(place);
    agg_func->add(place, columns, 1, *arena);

    ColumnFloat64 result;
    agg_func->insert_result_into(place, result);
    EXPECT_DOUBLE_EQ(result.get_data()[0], sketch2.get_estimate());

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest,
       testVarcharResetThenAddAndMergeEmptyRhsDoesNotCrash) {
    DataTypePtr input_type = std::make_shared<DataTypeString>();
    DataTypes argument_types = {std::make_shared<DataTypeString>(-1, TYPE_VARCHAR)};

    using AggFunc =
            AggregateFunctionDataSketchesHllUnionAgg<TYPE_VARCHAR,
                                                     AggregateFunctionHllSketchData<TYPE_VARCHAR>>;
    auto agg_func = std::make_shared<AggFunc>(argument_types);

    datasketches::hll_sketch sketch1(8, datasketches::HLL_8);
    for (int i = 0; i < 7; ++i) {
        sketch1.update(i);
    }
    const auto ser1 = sketch1.serialize_compact();

    datasketches::hll_sketch sketch2(8, datasketches::HLL_8);
    for (int i = 10; i < 17; ++i) {
        sketch2.update(i);
    }
    const auto ser2 = sketch2.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)ser1.data(), ser1.size());
    column_string->insert_data((const char*)ser2.data(), ser2.size());
    const IColumn* columns[1] = {column_string.get()};

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    agg_func->add(place, columns, 0, *arena);
    agg_func->reset(place);
    agg_func->add(place, columns, 1, *arena);

    ColumnFloat64 after_reset;
    agg_func->insert_result_into(place, after_reset);
    EXPECT_DOUBLE_EQ(after_reset.get_data()[0], sketch2.get_estimate());

    AggregateDataPtr empty_rhs_place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(empty_rhs_place);

    EXPECT_NO_THROW(agg_func->merge(place, empty_rhs_place, *arena));

    ColumnFloat64 after_merge;
    agg_func->insert_result_into(place, after_merge);
    EXPECT_DOUBLE_EQ(after_merge.get_data()[0], sketch2.get_estimate());

    AggregateDataPtr empty_lhs_place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(empty_lhs_place);

    EXPECT_NO_THROW(agg_func->merge(empty_lhs_place, empty_rhs_place, *arena));

    ColumnFloat64 empty_merge_result;
    agg_func->insert_result_into(empty_lhs_place, empty_merge_result);
    EXPECT_DOUBLE_EQ(empty_merge_result.get_data()[0], 0.0);

    agg_func->destroy(place);
    agg_func->destroy(empty_rhs_place);
    agg_func->destroy(empty_lhs_place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testFactoryCreateAndAliases) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_datasketches_HLL_union_agg(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    DataTypes argument_types = {std::make_shared<DataTypeString>()};

    auto fn_main =
            factory.get("datasketches_hll_union_agg", argument_types, nullptr, false, be_version);
    auto fn_alias_sr_estimate =
            factory.get("ds_hll_estimate", argument_types, nullptr, false, be_version);
    auto fn_alias_datasketches_estimate =
            factory.get("datasketches_hll_estimate", argument_types, nullptr, false, be_version);

    ASSERT_NE(fn_main, nullptr);
    ASSERT_NE(fn_alias_sr_estimate, nullptr);
    ASSERT_NE(fn_alias_datasketches_estimate, nullptr);

    DataTypes capped_argument_types = {std::make_shared<DataTypeString>(),
                                       std::make_shared<DataTypeInt32>()};
    ASSERT_NE(factory.get("datasketches_hll_union_agg", capped_argument_types, nullptr, false,
                          be_version),
              nullptr);
    ASSERT_NE(factory.get("ds_hll_estimate", capped_argument_types, nullptr, false, be_version),
              nullptr);
    ASSERT_NE(factory.get("datasketches_hll_estimate", capped_argument_types, nullptr, false,
                          be_version),
              nullptr);

    datasketches::hll_sketch sketch(8, datasketches::HLL_8);
    for (int i = 0; i < 7; ++i) sketch.update(i);
    const auto ser = sketch.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)ser.data(), ser.size());
    const IColumn* columns[1] = {column_string.get()};

    auto run_and_get_result = [&](const AggregateFunctionPtr& fn) {
        AggregateDataPtr place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
        fn->create(place);
        fn->add(place, columns, 0, *arena);
        const auto& data = *reinterpret_cast<const Data*>(place);
        EXPECT_EQ(data.hll_union_data.value().get_lg_config_k(), Data::DEFAULT_UNION_LOG_K);
        ColumnFloat64 result;
        fn->insert_result_into(place, result);
        fn->destroy(place);
        return result.get_data()[0];
    };

    double expected = sketch.get_estimate();
    EXPECT_DOUBLE_EQ(run_and_get_result(fn_main), expected);
    EXPECT_DOUBLE_EQ(run_and_get_result(fn_alias_sr_estimate), expected);
    EXPECT_DOUBLE_EQ(run_and_get_result(fn_alias_datasketches_estimate), expected);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest,
       testFactoryCreateForVarcharAndNullableAndUnsupportedType) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_datasketches_HLL_union_agg(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    DataTypes varchar_types = {std::make_shared<DataTypeString>(-1, TYPE_VARCHAR)};
    auto fn_varchar =
            factory.get("datasketches_hll_union_agg", varchar_types, nullptr, false, be_version);
    auto fn_varchar_alias =
            factory.get("ds_hll_estimate", varchar_types, nullptr, false, be_version);
    ASSERT_NE(fn_varchar, nullptr);
    ASSERT_NE(fn_varchar_alias, nullptr);

    datasketches::hll_sketch sketch(8, datasketches::HLL_8);
    for (int i = 0; i < 7; ++i) {
        sketch.update(i);
    }
    const auto ser = sketch.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)ser.data(), ser.size());
    const IColumn* columns[1] = {column_string.get()};

    auto run_and_get_result = [&](const AggregateFunctionPtr& fn) {
        AggregateDataPtr place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
        fn->create(place);
        fn->add(place, columns, 0, *arena);
        ColumnFloat64 result;
        fn->insert_result_into(place, result);
        fn->destroy(place);
        return result.get_data()[0];
    };

    double expected = sketch.get_estimate();
    EXPECT_DOUBLE_EQ(run_and_get_result(fn_varchar), expected);
    EXPECT_DOUBLE_EQ(run_and_get_result(fn_varchar_alias), expected);

    DataTypes nullable_varchar_types = {
            make_nullable(std::make_shared<DataTypeString>(-1, TYPE_VARCHAR))};
    auto fn_nullable_varchar = factory.get("datasketches_hll_union_agg", nullable_varchar_types,
                                           nullptr, false, be_version);
    ASSERT_NE(fn_nullable_varchar, nullptr);

    DataTypes unsupported_types = {std::make_shared<DataTypeInt32>()};
    auto fn_unsupported = factory.get("datasketches_hll_union_agg", unsupported_types, nullptr,
                                      false, be_version);
    EXPECT_EQ(fn_unsupported, nullptr);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testLowLgKSketchDoesNotReportCorruption) {
    DataTypes argument_types = {std::make_shared<DataTypeString>()};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_STRING, AggregateFunctionHllSketchData<TYPE_STRING>>>(argument_types);

    datasketches::hll_sketch sketch(4, datasketches::HLL_8);
    for (int i = 0; i < 100; ++i) {
        sketch.update(i);
    }
    const auto ser = sketch.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)ser.data(), ser.size());

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    const IColumn* columns[1] = {column_string.get()};
    EXPECT_NO_THROW(agg_func->add(place, columns, 0, *arena));

    ColumnFloat64 add_result;
    agg_func->insert_result_into(place, add_result);

    EXPECT_GE(add_result.get_data()[0], 50);
    EXPECT_LE(add_result.get_data()[0], 150);

    auto buf = ColumnString::create();
    BufferWritable w(*buf);
    StringRef d((const char*)ser.data(), ser.size());
    w.write_binary(d);
    w.commit();

    AggregateDataPtr place2 =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place2);

    BufferReadable r(buf->get_data_at(0));
    EXPECT_NO_THROW(agg_func->deserialize(place2, r, *arena));

    ColumnFloat64 deserialize_result;
    agg_func->insert_result_into(place2, deserialize_result);
    EXPECT_EQ(deserialize_result.get_data()[0], add_result.get_data()[0]);

    agg_func->destroy(place);
    agg_func->destroy(place2);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testDefaultLgMaxKIsOrderIndependent) {
    auto sparse = create_sketch(8, 0, 7);
    auto dense = create_sketch(16, 1000, 10000);

    EXPECT_EQ(Data::DEFAULT_UNION_LOG_K, datasketches::hll_constants::MAX_LOG_K);

    Data sparse_first;
    sparse_first.merge(sparse, Data::DEFAULT_UNION_LOG_K);
    ASSERT_TRUE(sparse_first.hll_union_data.has_value());
    EXPECT_EQ(sparse_first.hll_union_data->get_lg_config_k(), Data::DEFAULT_UNION_LOG_K);
    sparse_first.merge(dense, Data::DEFAULT_UNION_LOG_K);
    EXPECT_EQ(sparse_first.hll_union_data->get_lg_config_k(), 16);

    Data dense_first;
    dense_first.merge(dense, Data::DEFAULT_UNION_LOG_K);
    dense_first.merge(sparse, Data::DEFAULT_UNION_LOG_K);
    ASSERT_TRUE(dense_first.hll_union_data.has_value());
    EXPECT_EQ(dense_first.hll_union_data->get_lg_config_k(), 16);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testEmptySketchDoesNotInitializeUnion) {
    Sketch empty(4, datasketches::HLL_8, true, Data::Alloc());
    Data data;

    data.merge(empty, Data::DEFAULT_UNION_LOG_K);
    EXPECT_FALSE(data.hll_union_data.has_value());

    data.merge(create_sketch(12, 0, 10000), Data::DEFAULT_UNION_LOG_K);
    ASSERT_TRUE(data.hll_union_data.has_value());
    EXPECT_EQ(data.hll_union_data->get_lg_config_k(), 12);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testMixedLgKMergeKeepsAllInputs) {
    constexpr uint64_t cardinality = 100000;
    Data data;

    data.merge(create_sketch(12, 0, cardinality), Data::DEFAULT_UNION_LOG_K);
    data.merge(create_sketch(8, cardinality, cardinality), Data::DEFAULT_UNION_LOG_K);
    data.merge(create_sketch(12, 2 * cardinality, cardinality), Data::DEFAULT_UNION_LOG_K);

    ASSERT_TRUE(data.hll_union_data.has_value());
    EXPECT_EQ(data.hll_union_data->get_lg_config_k(), 8);
    EXPECT_NEAR(data.get_result(), 3 * cardinality, 0.2 * 3 * cardinality);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest,
       testHigherLgMaxKTightensHighCardinalityErrorBounds) {
    constexpr uint64_t cardinality_per_sketch = 100000;
    constexpr double exact_cardinality = 2 * cardinality_per_sketch;
    const auto first = create_sketch(16, 0, cardinality_per_sketch);
    const auto second = create_sketch(16, cardinality_per_sketch, cardinality_per_sketch);

    Data data_lg_k_7;
    data_lg_k_7.merge(first, 7);
    data_lg_k_7.merge(second, 7);
    Data data_lg_k_12;
    data_lg_k_12.merge(first, 12);
    data_lg_k_12.merge(second, 12);
    Data data_lg_k_16;
    data_lg_k_16.merge(first, 16);
    data_lg_k_16.merge(second, 16);

    ASSERT_TRUE(data_lg_k_7.hll_union_data.has_value());
    ASSERT_TRUE(data_lg_k_12.hll_union_data.has_value());
    ASSERT_TRUE(data_lg_k_16.hll_union_data.has_value());

    auto verify_accuracy = [&](const Data& data, uint8_t expected_lg_k) {
        const auto& hll_union = data.hll_union_data.value();
        EXPECT_EQ(hll_union.get_lg_config_k(), expected_lg_k);
        EXPECT_LE(hll_union.get_lower_bound(3), exact_cardinality);
        EXPECT_GE(hll_union.get_upper_bound(3), exact_cardinality);
    };
    verify_accuracy(data_lg_k_7, 7);
    verify_accuracy(data_lg_k_12, 12);
    verify_accuracy(data_lg_k_16, 16);

    auto max_relative_error = [](uint8_t lg_k) {
        return std::max(Data::Union::get_rel_err(false, true, lg_k, 3),
                        std::abs(Data::Union::get_rel_err(true, true, lg_k, 3)));
    };
    EXPECT_GT(max_relative_error(7), max_relative_error(12));
    EXPECT_GT(max_relative_error(12), max_relative_error(16));
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest,
       testSparseStateSerializationPreservesPrecision) {
    Data source;
    source.merge(create_sketch(8, 0, 7), Data::DEFAULT_UNION_LOG_K);

    auto buffer = ColumnString::create();
    BufferWritable writer(*buffer);
    source.write(writer);
    writer.commit();

    Data restored;
    BufferReadable reader(buffer->get_data_at(0));
    restored.read(reader);
    ASSERT_TRUE(restored.hll_union_data.has_value());
    EXPECT_EQ(restored.hll_union_data->get_lg_config_k(), Data::DEFAULT_UNION_LOG_K);

    restored.merge(create_sketch(12, 1000, 10000), Data::DEFAULT_UNION_LOG_K);
    EXPECT_EQ(restored.hll_union_data->get_lg_config_k(), 12);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testMixedCapStateMergeUsesMinimumLgK) {
    constexpr uint64_t cardinality = 7;
    Data low_cap_state;
    low_cap_state.merge(create_sketch(21, 0, cardinality), 7);
    ASSERT_TRUE(low_cap_state.hll_union_data.has_value());
    EXPECT_EQ(low_cap_state.hll_union_data->get_lg_config_k(), 7);

    Data high_cap_state;
    high_cap_state.merge(create_sketch(21, 100, cardinality), 21);
    ASSERT_TRUE(high_cap_state.hll_union_data.has_value());
    EXPECT_EQ(high_cap_state.hll_union_data->get_lg_config_k(), 21);

    const auto low_cap_sketch = low_cap_state.hll_union_data->get_result(datasketches::HLL_8);
    const auto high_cap_sketch = high_cap_state.hll_union_data->get_result(datasketches::HLL_8);

    Data high_then_low;
    high_then_low.merge(high_cap_sketch);
    high_then_low.merge(low_cap_sketch);
    ASSERT_TRUE(high_then_low.hll_union_data.has_value());
    EXPECT_EQ(high_then_low.hll_union_data->get_lg_config_k(), 7);

    Data low_then_high;
    low_then_high.merge(low_cap_sketch);
    low_then_high.merge(high_cap_sketch);
    ASSERT_TRUE(low_then_high.hll_union_data.has_value());
    EXPECT_EQ(low_then_high.hll_union_data->get_lg_config_k(), 7);

    EXPECT_NEAR(high_then_low.get_result(), 2 * cardinality, 1.0);
    EXPECT_NEAR(low_then_high.get_result(), 2 * cardinality, 1.0);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testDeserializeLegacyDenseMaxLgKState) {
    Sketch legacy_state(Data::DEFAULT_UNION_LOG_K, datasketches::HLL_8, true, Data::Alloc());
    for (uint64_t value = 0; value < 10000; ++value) {
        legacy_state.update(value);
    }

    auto buffer = ColumnString::create();
    BufferWritable writer(*buffer);
    const auto serialized = legacy_state.serialize_compact();
    writer.write_binary(
            StringRef(reinterpret_cast<const char*>(serialized.data()), serialized.size()));
    writer.commit();

    Data restored;
    BufferReadable reader(buffer->get_data_at(0));
    restored.read(reader);

    ASSERT_TRUE(restored.hll_union_data.has_value());
    EXPECT_EQ(restored.hll_union_data->get_lg_config_k(), Data::DEFAULT_UNION_LOG_K);
    EXPECT_DOUBLE_EQ(restored.get_result(), legacy_state.get_estimate());
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testExplicitLgMaxK) {
    using AggFunc = AggregateFunctionDataSketchesHllUnionAgg<TYPE_STRING, Data>;
    DataTypes argument_types = {std::make_shared<DataTypeString>(),
                                std::make_shared<DataTypeInt32>()};
    auto agg_func = std::make_shared<AggFunc>(argument_types);

    const auto serialized = create_sketch(16, 0, 10000).serialize_compact();
    auto sketches = ColumnString::create();
    sketches->insert_data(reinterpret_cast<const char*>(serialized.data()), serialized.size());

    for (int32_t value : {8, 16}) {
        auto lg_max_k = ColumnInt32::create();
        lg_max_k->insert_value(value);
        const IColumn* columns[2] = {sketches.get(), lg_max_k.get()};

        AggregateDataPtr place =
                arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
        agg_func->create(place);
        agg_func->add(place, columns, 0, *arena);

        const auto& data = *reinterpret_cast<const Data*>(place);
        ASSERT_TRUE(data.hll_union_data.has_value());
        EXPECT_EQ(data.hll_union_data->get_lg_config_k(), value);
        agg_func->destroy(place);
    }
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testInvalidLgMaxK) {
    using AggFunc = AggregateFunctionDataSketchesHllUnionAgg<TYPE_STRING, Data>;
    DataTypes argument_types = {std::make_shared<DataTypeString>(),
                                std::make_shared<DataTypeInt32>()};
    auto agg_func = std::make_shared<AggFunc>(argument_types);

    const auto serialized = create_sketch(12, 0, 10000).serialize_compact();
    auto sketches = ColumnString::create();
    sketches->insert_data(reinterpret_cast<const char*>(serialized.data()), serialized.size());

    for (int32_t value : {6, 22}) {
        auto lg_max_k = ColumnInt32::create();
        lg_max_k->insert_value(value);
        const IColumn* columns[2] = {sketches.get(), lg_max_k.get()};
        AggregateDataPtr place =
                arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
        agg_func->create(place);

        try {
            agg_func->add(place, columns, 0, *arena);
            ADD_FAILURE() << "Expected INVALID_ARGUMENT for lg_max_k=" << value;
        } catch (const doris::Exception& e) {
            EXPECT_EQ(e.code(), doris::ErrorCode::INVALID_ARGUMENT);
        }
        agg_func->destroy(place);
    }
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testAddEmptyStringThrows) {
    DataTypes argument_types = {std::make_shared<DataTypeString>()};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_STRING, AggregateFunctionHllSketchData<TYPE_STRING>>>(argument_types);

    auto column_string = ColumnString::create();
    column_string->insert_data("", 0);

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    const IColumn* columns[1] = {column_string.get()};

    try {
        agg_func->add(place, columns, 0, *arena);
        FAIL() << "Expected doris::Exception";
    } catch (const doris::Exception& e) {
        EXPECT_EQ(e.code(), doris::ErrorCode::CORRUPTION);
    }

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testResetOnEmptyState) {
    DataTypes argument_types = {std::make_shared<DataTypeString>()};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_STRING, AggregateFunctionHllSketchData<TYPE_STRING>>>(argument_types);

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    EXPECT_NO_THROW(agg_func->reset(place)); // cover reset() branch when union_data is nullptr

    ColumnFloat64 result;
    agg_func->insert_result_into(place, result);
    EXPECT_DOUBLE_EQ(result.get_data()[0], 0.0);

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testVarbinaryInput) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_datasketches_HLL_union_agg(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    DataTypes argument_types = {std::make_shared<DataTypeVarbinary>()};
    auto fn = factory.get("datasketches_hll_union_agg", argument_types, nullptr, false, be_version);
    ASSERT_NE(fn, nullptr);

    datasketches::hll_sketch sketch(8, datasketches::HLL_8);
    for (int i = 20; i < 30; ++i) sketch.update(i);
    const auto ser = sketch.serialize_compact();

    auto column_varbinary = ColumnVarbinary::create();
    column_varbinary->insert_data((const char*)ser.data(), ser.size());

    const IColumn* columns[1] = {column_varbinary.get()};

    AggregateDataPtr place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
    fn->create(place);
    fn->add(place, columns, 0, *arena);

    ColumnFloat64 result;
    fn->insert_result_into(place, result);
    EXPECT_DOUBLE_EQ(result.get_data()[0], sketch.get_estimate());

    fn->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testVarbinaryAddEmptyStringThrows) {
    DataTypes argument_types = {std::make_shared<DataTypeVarbinary>()};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_VARBINARY, AggregateFunctionHllSketchData<TYPE_VARBINARY>>>(argument_types);

    auto column_varbinary = ColumnVarbinary::create();
    column_varbinary->insert_data("", 0);

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    const IColumn* columns[1] = {column_varbinary.get()};

    try {
        agg_func->add(place, columns, 0, *arena);
        FAIL() << "Expected doris::Exception";
    } catch (const doris::Exception& e) {
        EXPECT_EQ(e.code(), doris::ErrorCode::CORRUPTION);
    }

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testVarbinaryCorruptedInputThrows) {
    DataTypes argument_types = {std::make_shared<DataTypeVarbinary>()};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_VARBINARY, AggregateFunctionHllSketchData<TYPE_VARBINARY>>>(argument_types);

    auto column_varbinary = ColumnVarbinary::create();
    column_varbinary->insert_data("x", 1);
    const IColumn* columns[1] = {column_varbinary.get()};

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    try {
        agg_func->add(place, columns, 0, *arena);
        FAIL() << "Expected doris::Exception";
    } catch (const doris::Exception& e) {
        EXPECT_EQ(e.code(), doris::ErrorCode::CORRUPTION);
    }

    auto corrupt_buf = ColumnString::create();
    BufferWritable corrupt_w(*corrupt_buf);
    StringRef corrupted("x", 1);
    corrupt_w.write_binary(corrupted);
    corrupt_w.commit();

    BufferReadable r(corrupt_buf->get_data_at(0));
    try {
        agg_func->deserialize(place, r, *arena);
        FAIL() << "Expected doris::Exception";
    } catch (const doris::Exception& e) {
        EXPECT_EQ(e.code(), doris::ErrorCode::CORRUPTION);
    }

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testVarbinarySerializeDeserialize) {
    DataTypes argument_types = {std::make_shared<DataTypeVarbinary>()};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_VARBINARY, AggregateFunctionHllSketchData<TYPE_VARBINARY>>>(argument_types);

    datasketches::hll_sketch sketch(8, datasketches::HLL_8);
    for (int i = 0; i < 100; ++i) {
        sketch.update(i);
    }
    const auto ser = sketch.serialize_compact();

    auto column_varbinary = ColumnVarbinary::create();
    column_varbinary->insert_data((const char*)ser.data(), ser.size());
    const IColumn* columns[1] = {column_varbinary.get()};

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);
    agg_func->add(place, columns, 0, *arena);

    auto buffer = ColumnString::create();
    BufferWritable w(*buffer);
    agg_func->serialize(place, w);
    w.commit();

    AggregateDataPtr new_place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(new_place);

    BufferReadable r(buffer->get_data_at(0));
    agg_func->deserialize(new_place, r, *arena);

    ColumnFloat64 result1, result2;
    agg_func->insert_result_into(place, result1);
    agg_func->insert_result_into(new_place, result2);

    EXPECT_DOUBLE_EQ(result1.get_data()[0], result2.get_data()[0]);

    agg_func->destroy(place);
    agg_func->destroy(new_place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testSerializeDeserializeEmptyState) {
    DataTypes argument_types = {std::make_shared<DataTypeString>()};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_STRING, AggregateFunctionHllSketchData<TYPE_STRING>>>(argument_types);

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    auto buffer = ColumnString::create();
    BufferWritable w(*buffer);
    EXPECT_NO_THROW(agg_func->serialize(place, w)); // covers write() empty-state branch
    w.commit();

    AggregateDataPtr new_place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(new_place);

    BufferReadable r(buffer->get_data_at(0));
    agg_func->deserialize(new_place, r, *arena);

    ColumnFloat64 result;
    agg_func->insert_result_into(new_place, result);
    EXPECT_DOUBLE_EQ(result.get_data()[0], 0.0);

    agg_func->destroy(place);
    agg_func->destroy(new_place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testCorruptedInputThrows) {
    DataTypes argument_types = {std::make_shared<DataTypeString>()};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_STRING, AggregateFunctionHllSketchData<TYPE_STRING>>>(argument_types);

    auto column_string = ColumnString::create();
    column_string->insert_data("x", 1); // definitely not a valid sketch
    const IColumn* columns[1] = {column_string.get()};

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    try {
        agg_func->add(place, columns, 0, *arena); // covers add() CORRUPTION catch branch
        FAIL() << "Expected doris::Exception";
    } catch (const doris::Exception& e) {
        EXPECT_EQ(e.code(), doris::ErrorCode::CORRUPTION);
    }

    auto corrupt_buf = ColumnString::create();
    BufferWritable corrupt_w(*corrupt_buf);
    StringRef corrupted("x", 1);
    corrupt_w.write_binary(corrupted);
    corrupt_w.commit();

    BufferReadable r(corrupt_buf->get_data_at(0));
    try {
        agg_func->deserialize(place, r, *arena); // covers read() CORRUPTION catch branch
        FAIL() << "Expected doris::Exception";
    } catch (const doris::Exception& e) {
        EXPECT_EQ(e.code(), doris::ErrorCode::CORRUPTION);
    }

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testAllocatorAwareSketchInput) {
    DataTypes argument_types = {std::make_shared<DataTypeString>()};
    using AggFunc =
            AggregateFunctionDataSketchesHllUnionAgg<TYPE_STRING,
                                                     AggregateFunctionHllSketchData<TYPE_STRING>>;
    auto agg_func = std::make_shared<AggFunc>(argument_types);

    using Alloc = doris::CustomStdAllocator<uint8_t>;
    using Sketch = datasketches::hll_sketch_alloc<Alloc>;

    Sketch sketch(8, datasketches::HLL_8, false, Alloc());
    for (int i = 0; i < 7; ++i) {
        sketch.update(i);
    }
    const auto ser = sketch.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)ser.data(), ser.size());
    const IColumn* columns[1] = {column_string.get()};

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    agg_func->add(place, columns, 0, *arena);

    ColumnFloat64 result;
    agg_func->insert_result_into(place, result);
    EXPECT_DOUBLE_EQ(result.get_data()[0], sketch.get_estimate());

    agg_func->destroy(place);
}

namespace {

class ScopedMemAllocFaultInjection {
public:
    explicit ScopedMemAllocFaultInjection(double probability)
            : _old_probability(doris::config::mem_alloc_fault_probability) {
        doris::test::set_config(doris::config::mem_alloc_fault_probability, probability);
        doris::enable_thread_catch_bad_alloc++;
    }

    ~ScopedMemAllocFaultInjection() {
        doris::enable_thread_catch_bad_alloc--;
        doris::test::set_config(doris::config::mem_alloc_fault_probability, _old_probability);
    }

    ScopedMemAllocFaultInjection(const ScopedMemAllocFaultInjection&) = delete;
    ScopedMemAllocFaultInjection& operator=(const ScopedMemAllocFaultInjection&) = delete;

private:
    double _old_probability;
};

} // namespace

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testMetaInfoCoversInlineMethods) {
    DataTypes argument_types = {std::make_shared<DataTypeString>()};

    using AggFunc =
            AggregateFunctionDataSketchesHllUnionAgg<TYPE_STRING,
                                                     AggregateFunctionHllSketchData<TYPE_STRING>>;
    auto agg_func = std::make_shared<AggFunc>(argument_types);

    EXPECT_EQ(AggregateFunctionHllSketchData<TYPE_STRING>::get_name(),
              "datasketches_hll_union_agg");
    EXPECT_EQ(agg_func->get_name(), "datasketches_hll_union_agg");

    auto return_type = agg_func->get_return_type();
    EXPECT_TRUE(return_type->equals(*std::make_shared<DataTypeFloat64>()));
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testAddMemAllocFailedThrowsMemAllocFailed) {
    DataTypes argument_types = {std::make_shared<DataTypeString>()};
    using AggFunc =
            AggregateFunctionDataSketchesHllUnionAgg<TYPE_STRING,
                                                     AggregateFunctionHllSketchData<TYPE_STRING>>;
    auto agg_func = std::make_shared<AggFunc>(argument_types);

    datasketches::hll_sketch sketch(12, datasketches::HLL_8);
    for (int i = 0; i < 1000; ++i) {
        sketch.update(i);
    }
    const auto ser = sketch.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)ser.data(), ser.size());
    const IColumn* columns[1] = {column_string.get()};

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    {
        ScopedMemAllocFaultInjection inject(1.0);
        try {
            agg_func->add(place, columns, 0, *arena);
            FAIL() << "Expected doris::Exception";
        } catch (const doris::Exception& e) {
            EXPECT_EQ(e.code(), doris::ErrorCode::MEM_ALLOC_FAILED);
        }
    }

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest,
       testDeserializeMemAllocFailedThrowsMemAllocFailed) {
    DataTypes argument_types = {std::make_shared<DataTypeString>()};
    using AggFunc =
            AggregateFunctionDataSketchesHllUnionAgg<TYPE_STRING,
                                                     AggregateFunctionHllSketchData<TYPE_STRING>>;
    auto agg_func = std::make_shared<AggFunc>(argument_types);

    datasketches::hll_sketch sketch(12, datasketches::HLL_8);
    for (int i = 0; i < 1000; ++i) {
        sketch.update(i);
    }
    const auto ser = sketch.serialize_compact();

    auto buffer = ColumnString::create();
    BufferWritable w(*buffer);
    StringRef d((const char*)ser.data(), ser.size());
    w.write_binary(d);
    w.commit();

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    BufferReadable r(buffer->get_data_at(0));
    {
        ScopedMemAllocFaultInjection inject(1.0);
        try {
            agg_func->deserialize(place, r, *arena);
            FAIL() << "Expected doris::Exception";
        } catch (const doris::Exception& e) {
            EXPECT_EQ(e.code(), doris::ErrorCode::MEM_ALLOC_FAILED);
        }
    }

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testVarcharAddEmptyStringThrows) {
    DataTypes argument_types = {std::make_shared<DataTypeString>(-1, TYPE_VARCHAR)};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_VARCHAR, AggregateFunctionHllSketchData<TYPE_VARCHAR>>>(argument_types);

    auto column_string = ColumnString::create();
    column_string->insert_data("", 0);

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    const IColumn* columns[1] = {column_string.get()};

    try {
        agg_func->add(place, columns, 0, *arena);
        FAIL() << "Expected doris::Exception";
    } catch (const doris::Exception& e) {
        EXPECT_EQ(e.code(), doris::ErrorCode::CORRUPTION);
    }

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testVarcharCorruptedInputThrows) {
    DataTypes argument_types = {std::make_shared<DataTypeString>(-1, TYPE_VARCHAR)};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_VARCHAR, AggregateFunctionHllSketchData<TYPE_VARCHAR>>>(argument_types);

    auto column_string = ColumnString::create();
    column_string->insert_data("x", 1);
    const IColumn* columns[1] = {column_string.get()};

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);

    try {
        agg_func->add(place, columns, 0, *arena);
        FAIL() << "Expected doris::Exception";
    } catch (const doris::Exception& e) {
        EXPECT_EQ(e.code(), doris::ErrorCode::CORRUPTION);
    }

    auto corrupt_buf = ColumnString::create();
    BufferWritable corrupt_w(*corrupt_buf);
    StringRef corrupted("x", 1);
    corrupt_w.write_binary(corrupted);
    corrupt_w.commit();

    BufferReadable r(corrupt_buf->get_data_at(0));
    try {
        agg_func->deserialize(place, r, *arena);
        FAIL() << "Expected doris::Exception";
    } catch (const doris::Exception& e) {
        EXPECT_EQ(e.code(), doris::ErrorCode::CORRUPTION);
    }

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testVarcharSerializeDeserialize) {
    DataTypes argument_types = {std::make_shared<DataTypeString>(-1, TYPE_VARCHAR)};
    auto agg_func = std::make_shared<AggregateFunctionDataSketchesHllUnionAgg<
            TYPE_VARCHAR, AggregateFunctionHllSketchData<TYPE_VARCHAR>>>(argument_types);

    datasketches::hll_sketch sketch(8, datasketches::HLL_8);
    for (int i = 0; i < 100; i++) {
        sketch.update(i);
    }
    const auto ser = sketch.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)ser.data(), ser.size());
    const IColumn* columns[1] = {column_string.get()};

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);
    agg_func->add(place, columns, 0, *arena);

    auto buffer = ColumnString::create();
    BufferWritable w(*buffer);
    agg_func->serialize(place, w);
    w.commit();

    AggregateDataPtr new_place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(new_place);

    BufferReadable r(buffer->get_data_at(0));
    agg_func->deserialize(new_place, r, *arena);

    ColumnFloat64 result1, result2;
    agg_func->insert_result_into(place, result1);
    agg_func->insert_result_into(new_place, result2);

    EXPECT_DOUBLE_EQ(result1.get_data()[0], result2.get_data()[0]);

    agg_func->destroy(place);
    agg_func->destroy(new_place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest,
       testSerializeMemAllocFailedThrowsMemAllocFailed) {
    DataTypes argument_types = {std::make_shared<DataTypeString>()};
    using AggFunc =
            AggregateFunctionDataSketchesHllUnionAgg<TYPE_STRING,
                                                     AggregateFunctionHllSketchData<TYPE_STRING>>;
    auto agg_func = std::make_shared<AggFunc>(argument_types);

    datasketches::hll_sketch sketch(12, datasketches::HLL_8);
    for (int i = 0; i < 2000; ++i) {
        sketch.update(i);
    }
    const auto ser = sketch.serialize_compact();

    auto column_string = ColumnString::create();
    column_string->insert_data((const char*)ser.data(), ser.size());
    const IColumn* columns[1] = {column_string.get()};

    AggregateDataPtr place =
            arena->aligned_alloc(agg_func->size_of_data(), agg_func->align_of_data());
    agg_func->create(place);
    agg_func->add(place, columns, 0, *arena);

    auto buffer = ColumnString::create();
    BufferWritable w(*buffer);

    {
        ScopedMemAllocFaultInjection inject(1.0);
        try {
            agg_func->serialize(place, w);
            FAIL() << "Expected doris::Exception";
        } catch (const doris::Exception& e) {
            EXPECT_EQ(e.code(), doris::ErrorCode::MEM_ALLOC_FAILED);
            EXPECT_NE(e.to_string().find("serialize HLL sketch"), std::string::npos);
        }
    }

    agg_func->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testDataMergeDownsampleMemAllocFailed) {
    using Data = AggregateFunctionHllSketchData<TYPE_STRING>;
    using Alloc = Data::Alloc;
    using Sketch = Data::Sketch;

    Data data;

    Sketch large_k_sketch(12, datasketches::HLL_8, true, Alloc());
    for (int i = 0; i < 5000; ++i) {
        large_k_sketch.update(i);
    }
    EXPECT_NO_THROW(data.merge(large_k_sketch));

    Sketch small_k_sketch(8, datasketches::HLL_8, true, Alloc());
    for (int i = 0; i < 5000; ++i) {
        small_k_sketch.update(i);
    }

    {
        ScopedMemAllocFaultInjection inject(1.0);
        try {
            data.merge(small_k_sketch);
            FAIL() << "Expected doris::Exception";
        } catch (const doris::Exception& e) {
            EXPECT_EQ(e.code(), doris::ErrorCode::MEM_ALLOC_FAILED);
            EXPECT_NE(e.to_string().find("update HLL sketch"), std::string::npos);
        }
    }
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testUnionStringAndVarbinaryOutput) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_datasketches_HLL_union_agg(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    auto sk1 = create_sketch(10, 0, 100);
    auto sk2 = create_sketch(10, 50, 100);
    const auto ser1 = sk1.serialize_compact();
    const auto ser2 = sk2.serialize_compact();

    {
        DataTypes arg_types = {std::make_shared<DataTypeString>()};
        auto fn = factory.get("datasketches_hll_union", arg_types, nullptr, false, be_version);
        ASSERT_NE(fn, nullptr);
        EXPECT_TRUE(fn->get_return_type()->equals(*std::make_shared<DataTypeString>()));

        auto col = ColumnString::create();
        col->insert_data(reinterpret_cast<const char*>(ser1.data()), ser1.size());
        col->insert_data(reinterpret_cast<const char*>(ser2.data()), ser2.size());
        const IColumn* columns[1] = {col.get()};

        AggregateDataPtr place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
        fn->create(place);
        fn->add(place, columns, 0, *arena);
        fn->add(place, columns, 1, *arena);

        auto res = ColumnString::create();
        fn->insert_result_into(place, *res);
        ASSERT_EQ(res->size(), 1);
        auto out_sketch = datasketches_hll::deserialize(res->get_data_at(0), "verify");
        EXPECT_EQ(out_sketch.get_lg_config_k(), 10);
        EXPECT_EQ(out_sketch.get_target_type(), datasketches::HLL_4);
        EXPECT_NEAR(out_sketch.get_estimate(), 150.0, 20.0);
        fn->destroy(place);
    }

    {
        DataTypes arg_types = {std::make_shared<DataTypeVarbinary>()};
        auto fn = factory.get("ds_hll_union", arg_types, nullptr, false, be_version);
        ASSERT_NE(fn, nullptr);
        EXPECT_TRUE(fn->get_return_type()->equals(*std::make_shared<DataTypeVarbinary>()));

        auto col = ColumnVarbinary::create();
        col->insert_data(reinterpret_cast<const char*>(ser1.data()), ser1.size());
        col->insert_data(reinterpret_cast<const char*>(ser2.data()), ser2.size());
        const IColumn* columns[1] = {col.get()};

        AggregateDataPtr place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
        fn->create(place);
        fn->add(place, columns, 0, *arena);
        fn->add(place, columns, 1, *arena);

        auto res = ColumnVarbinary::create();
        fn->insert_result_into(place, *res);
        ASSERT_EQ(res->size(), 1);
        auto out_sketch = datasketches_hll::deserialize(res->get_data_at(0), "verify");
        EXPECT_EQ(out_sketch.get_lg_config_k(), 10);
        EXPECT_EQ(out_sketch.get_target_type(), datasketches::HLL_4);
        EXPECT_NEAR(out_sketch.get_estimate(), 150.0, 20.0);
        fn->destroy(place);
    }
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testUnionLgMaxKAndTgtType) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_datasketches_HLL_union_agg(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    DataTypes arg_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                           std::make_shared<DataTypeString>()};
    auto fn = factory.get("datasketches_hll_union", arg_types, nullptr, false, be_version);
    ASSERT_NE(fn, nullptr);

    const auto ser = create_sketch(16, 0, 10000).serialize_compact();
    auto sk_col = ColumnString::create();
    sk_col->insert_data(reinterpret_cast<const char*>(ser.data()), ser.size());

    for (const auto& [name, expected_type] :
         std::vector<std::pair<std::string, datasketches::target_hll_type>> {
                 {"HLL_4", datasketches::HLL_4},
                 {"hll_6", datasketches::HLL_6},
                 {"HLL_8", datasketches::HLL_8}}) {
        auto k_col = ColumnInt32::create();
        k_col->insert_value(9);
        auto type_col = ColumnString::create();
        type_col->insert_data(name.data(), name.size());
        const IColumn* columns[3] = {sk_col.get(), k_col.get(), type_col.get()};

        AggregateDataPtr place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
        fn->create(place);
        fn->add(place, columns, 0, *arena);

        auto res = ColumnString::create();
        fn->insert_result_into(place, *res);
        auto out_sketch = datasketches_hll::deserialize(res->get_data_at(0), "verify");
        EXPECT_EQ(out_sketch.get_lg_config_k(), 9);
        EXPECT_EQ(out_sketch.get_target_type(), expected_type);
        fn->destroy(place);
    }
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest,
       testUnionSerializeDeserializeMergePreservesParams) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_datasketches_HLL_union_agg(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    DataTypes arg_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                           std::make_shared<DataTypeString>()};
    auto fn = factory.get("datasketches_hll_union", arg_types, nullptr, false, be_version);
    ASSERT_NE(fn, nullptr);

    const auto ser = create_sketch(14, 0, 5000).serialize_compact();
    auto sk_col = ColumnString::create();
    sk_col->insert_data(reinterpret_cast<const char*>(ser.data()), ser.size());
    auto k_col = ColumnInt32::create();
    k_col->insert_value(8);
    auto type_col = ColumnString::create();
    type_col->insert_data("HLL_8", 5);
    const IColumn* columns[3] = {sk_col.get(), k_col.get(), type_col.get()};

    AggregateDataPtr src_place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
    fn->create(src_place);
    fn->add(src_place, columns, 0, *arena);

    auto buf = ColumnString::create();
    BufferWritable w(*buf);
    fn->serialize(src_place, w);
    w.commit();

    AggregateDataPtr restored_place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
    fn->create(restored_place);
    BufferReadable r(buf->get_data_at(0));
    fn->deserialize(restored_place, r, *arena);

    AggregateDataPtr empty_place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
    fn->create(empty_place);
    fn->merge(empty_place, restored_place, *arena);

    auto res = ColumnString::create();
    fn->insert_result_into(empty_place, *res);
    auto out_sketch = datasketches_hll::deserialize(res->get_data_at(0), "verify");
    EXPECT_EQ(out_sketch.get_lg_config_k(), 8);
    EXPECT_EQ(out_sketch.get_target_type(), datasketches::HLL_8);

    fn->destroy(src_place);
    fn->destroy(restored_place);
    fn->destroy(empty_place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testUnionAllEmptySketchesOutput) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_datasketches_HLL_union_agg(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    Sketch empty_sketch(16, datasketches::HLL_8, true, Data::Alloc());
    const auto empty_ser = empty_sketch.serialize_compact();
    auto sk_col = ColumnString::create();
    sk_col->insert_data(reinterpret_cast<const char*>(empty_ser.data()), empty_ser.size());

    // Without lg_max_k -> empty output uses default empty_lg_k=12 and HLL_4.
    {
        auto fn = factory.get("datasketches_hll_union", {std::make_shared<DataTypeString>()},
                              nullptr, false, be_version);
        ASSERT_NE(fn, nullptr);
        const IColumn* columns[1] = {sk_col.get()};
        AggregateDataPtr place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
        fn->create(place);
        fn->add(place, columns, 0, *arena);

        auto res = ColumnString::create();
        fn->insert_result_into(place, *res);
        auto out_sketch = datasketches_hll::deserialize(res->get_data_at(0), "verify");
        EXPECT_TRUE(out_sketch.is_empty());
        EXPECT_EQ(out_sketch.get_lg_config_k(), 12);
        EXPECT_EQ(out_sketch.get_target_type(), datasketches::HLL_4);
        fn->destroy(place);
    }

    // With explicit lg_max_k=9 and HLL_6 -> empty output uses lgK=9 and HLL_6.
    {
        auto fn =
                factory.get("datasketches_hll_union",
                            {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                             std::make_shared<DataTypeString>()},
                            nullptr, false, be_version);
        ASSERT_NE(fn, nullptr);
        auto k_col = ColumnInt32::create();
        k_col->insert_value(9);
        auto type_col = ColumnString::create();
        type_col->insert_data("HLL_6", 5);
        const IColumn* columns[3] = {sk_col.get(), k_col.get(), type_col.get()};

        AggregateDataPtr place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
        fn->create(place);
        fn->add(place, columns, 0, *arena);

        auto res = ColumnString::create();
        fn->insert_result_into(place, *res);
        auto out_sketch = datasketches_hll::deserialize(res->get_data_at(0), "verify");
        EXPECT_TRUE(out_sketch.is_empty());
        EXPECT_EQ(out_sketch.get_lg_config_k(), 9);
        EXPECT_EQ(out_sketch.get_target_type(), datasketches::HLL_6);
        fn->destroy(place);
    }
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest,
       testUnionAllEmptySketchesPartialMergePreservesOptions) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_datasketches_HLL_union_agg(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    DataTypes arg_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                           std::make_shared<DataTypeString>()};
    auto fn = factory.get("datasketches_hll_union", arg_types, nullptr, false, be_version);
    ASSERT_NE(fn, nullptr);

    Sketch empty_sketch(16, datasketches::HLL_8, true, Data::Alloc());
    const auto empty_ser = empty_sketch.serialize_compact();
    auto sk_col = ColumnString::create();
    sk_col->insert_data(reinterpret_cast<const char*>(empty_ser.data()), empty_ser.size());
    auto k_col = ColumnInt32::create();
    k_col->insert_value(9);
    auto type_col = ColumnString::create();
    type_col->insert_data("HLL_6", 5);
    const IColumn* columns[3] = {sk_col.get(), k_col.get(), type_col.get()};

    AggregateDataPtr src_place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
    fn->create(src_place);
    fn->add(src_place, columns, 0, *arena);

    auto buf = ColumnString::create();
    BufferWritable w(*buf);
    fn->serialize(src_place, w);
    w.commit();

    AggregateDataPtr restored_place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
    fn->create(restored_place);
    BufferReadable r(buf->get_data_at(0));
    fn->deserialize(restored_place, r, *arena);

    AggregateDataPtr dst_place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
    fn->create(dst_place);
    fn->merge(dst_place, restored_place, *arena);

    auto res = ColumnString::create();
    fn->insert_result_into(dst_place, *res);
    auto out_sketch = datasketches_hll::deserialize(res->get_data_at(0), "verify");
    EXPECT_TRUE(out_sketch.is_empty());
    EXPECT_EQ(out_sketch.get_lg_config_k(), 9);
    EXPECT_EQ(out_sketch.get_target_type(), datasketches::HLL_6);

    fn->destroy(src_place);
    fn->destroy(restored_place);
    fn->destroy(dst_place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testUnionInvalidTgtTypeThrows) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_datasketches_HLL_union_agg(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    DataTypes arg_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt32>(),
                           std::make_shared<DataTypeString>()};
    auto fn = factory.get("datasketches_hll_union", arg_types, nullptr, false, be_version);
    ASSERT_NE(fn, nullptr);

    const auto ser = create_sketch(8, 0, 10).serialize_compact();
    auto sk_col = ColumnString::create();
    sk_col->insert_data(reinterpret_cast<const char*>(ser.data()), ser.size());
    auto k_col = ColumnInt32::create();
    k_col->insert_value(8);
    auto type_col = ColumnString::create();
    type_col->insert_data("HLL_5", 5);
    const IColumn* columns[3] = {sk_col.get(), k_col.get(), type_col.get()};

    AggregateDataPtr place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
    fn->create(place);
    try {
        fn->add(place, columns, 0, *arena);
        FAIL() << "Expected doris::Exception";
    } catch (const doris::Exception& e) {
        EXPECT_EQ(e.code(), doris::ErrorCode::INVALID_ARGUMENT);
    }
    fn->destroy(place);
}

TEST_F(AggregateFunctionDataSketchesHllUnionAggTest, testUnionNullableAllNullReturnsNull) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_datasketches_HLL_union_agg(factory);
    int be_version = BeExecVersionManager::get_newest_version();

    DataTypes arg_types = {make_nullable(std::make_shared<DataTypeString>())};
    auto fn = factory.get("datasketches_hll_union", arg_types, nullptr, true, be_version);
    ASSERT_NE(fn, nullptr);
    EXPECT_TRUE(fn->get_return_type()->is_nullable());

    auto nullable_col = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    nullable_col->insert_default();
    nullable_col->insert_default();
    const IColumn* columns[1] = {nullable_col.get()};

    AggregateDataPtr place = arena->aligned_alloc(fn->size_of_data(), fn->align_of_data());
    fn->create(place);
    fn->add(place, columns, 0, *arena);
    fn->add(place, columns, 1, *arena);

    auto res = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    fn->insert_result_into(place, *res);
    ASSERT_EQ(res->size(), 1);
    EXPECT_TRUE(res->is_null_at(0));

    fn->destroy(place);
}

} // namespace doris
