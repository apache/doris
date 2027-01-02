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

#include <gtest/gtest-message.h>
#include <gtest/gtest-param-test.h>
#include <gtest/gtest-test-part.h>
#include <stddef.h>

#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "core/column/column.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_spatial.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/field.h"
#include "core/string_buffer.hpp"
#include "core/string_ref.h"
#include "core/types.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "gtest/gtest_pred_impl.h"

const int agg_test_batch_size = 4096;

namespace doris {
// declare function
void register_aggregate_function_minmax(AggregateFunctionSimpleFactory& factory);

TEST(BinaryAggregateTest, SingleValueAggregatesAreNotSupported) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    for (const auto& type : DataTypes {std::make_shared<DataTypeVarbinary>(),
                                       make_nullable(std::make_shared<DataTypeVarbinary>())}) {
        for (const auto& name : {"min", "max"}) {
            EXPECT_THROW(factory.get(name, {type}, nullptr, type->is_nullable(), -1), Exception);
        }
    }
}

class SpatialSingleValueAggregateTest
        : public ::testing::TestWithParam<std::tuple<PrimitiveType, bool, const char*>> {};

TEST_P(SpatialSingleValueAggregateTest, OwnsAndMergesSerializedNullableStates) {
    const auto [primitive, nullable, name] = GetParam();
    const auto spatial = std::make_shared<DataTypeSpatial>(primitive);
    const DataTypePtr type = nullable ? make_nullable(spatial) : spatial;
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    const auto version = BeExecVersionManager::get_newest_version();
    auto function = factory.get(name, {type}, type, nullable, version);
    ASSERT_NE(function, nullptr);
    Arena arena;
    const auto state = [&]() {
        auto memory = std::make_unique<char[]>(function->size_of_data());
        function->create(memory.get());
        return memory;
    };
    auto left = state();
    auto right = state();
    auto restored = state();
    const std::string one(
            "\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@", 21);
    std::string zero = one;
    zero[11] = '\0';
    zero[12] = '\0';
    auto input = type->create_column();
    input->insert_data(one.data(), one.size());
    input->insert_data(zero.data(), zero.size());
    const IColumn* columns[] = {input.get()};
    function->add(left.get(), columns, 0, arena);
    function->add(right.get(), columns, 1, arena);
    if (nullable) {
        input->insert_default();
        function->add(left.get(), columns, 2, arena);
        function->add(right.get(), columns, 2, arena);
    }
    input.reset(); // The aggregate must own its value after the input arena is released.
    auto buffer = ColumnString::create();
    BufferWritable writer(*buffer);
    function->serialize(left.get(), writer);
    writer.commit();
    BufferReadable reader(buffer->get_data_at(0));
    function->deserialize(restored.get(), reader, arena);
    function->merge(restored.get(), right.get(), arena);
    function->destroy(left.get());
    function->destroy(right.get());
    auto result = type->create_column();
    function->insert_result_into(restored.get(), *result);
    EXPECT_EQ(result->size(), 1);
    EXPECT_FALSE(result->is_null_at(0));
    EXPECT_EQ(result->get_data_at(0).to_string(), std::string(name) == "min" ? zero : one);
    function->reset(restored.get());
    auto empty = type->create_column();
    function->insert_result_into(restored.get(), *empty);
    EXPECT_EQ(empty->is_null_at(0), nullable);
    function->destroy(restored.get());
}

INSTANTIATE_TEST_SUITE_P(SpatialKinds, SpatialSingleValueAggregateTest,
                         ::testing::Combine(::testing::Values(TYPE_GEOMETRY, TYPE_GEOGRAPHY),
                                            ::testing::Bool(),
                                            ::testing::Values("min", "max", "any_value")));

class AggMinMaxTest : public ::testing::TestWithParam<std::string> {};

TEST_P(AggMinMaxTest, min_max_test) {
    Arena arena;
    std::string min_max_type = GetParam();
    // Prepare test data.
    auto column_vector_int32 = ColumnInt32::create();
    for (int i = 0; i < agg_test_batch_size; i++) {
        column_vector_int32->insert(Field::create_field<TYPE_INT>(i));
    }

    // Prepare test function and parameters.
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    DataTypes data_types = {std::make_shared<DataTypeInt32>()};
    auto agg_function = factory.get(min_max_type, data_types, nullptr, false, -1);
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    // Do aggregation.
    const IColumn* column[1] = {column_vector_int32.get()};
    for (int i = 0; i < agg_test_batch_size; i++) {
        agg_function->add(place, column, i, arena);
    }

    // Check result.
    ColumnInt32 ans;
    agg_function->insert_result_into(place, ans);
    EXPECT_EQ(min_max_type == "min" ? 0 : agg_test_batch_size - 1, ans.get_element(0));
    agg_function->destroy(place);
}

TEST_P(AggMinMaxTest, min_max_decimal_test) {
    Arena arena;
    std::string min_max_type = GetParam();
    auto data_type = std::make_shared<DataTypeDecimalV2>();
    // Prepare test data.
    auto column_vector_decimal128 = data_type->create_column();
    for (int i = 0; i < agg_test_batch_size; i++) {
        column_vector_decimal128->insert(Field::create_field<TYPE_DECIMALV2>(DecimalV2Value(i)));
    }

    // Prepare test function and parameters.
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    DataTypes data_types = {data_type};
    auto agg_function = factory.get(min_max_type, data_types, nullptr, false, -1);
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    // Do aggregation.
    const IColumn* column[1] = {column_vector_decimal128.get()};
    for (int i = 0; i < agg_test_batch_size; i++) {
        agg_function->add(place, column, i, arena);
    }

    // Check result.
    ColumnDecimal128V2 ans(0, 9);
    agg_function->insert_result_into(place, ans);
    EXPECT_EQ(min_max_type == "min" ? 0 : agg_test_batch_size - 1, ans.get_element(0).value());
    agg_function->destroy(place);

    auto dst = agg_function->create_serialize_column();
    agg_function->streaming_agg_serialize_to_column(column, dst, agg_test_batch_size, arena);

    std::unique_ptr<char[]> memory2(new char[agg_function->size_of_data() * agg_test_batch_size]);
    std::unique_ptr<char[]> memory2_tmp(
            new char[agg_function->size_of_data() * agg_test_batch_size]);
    std::vector<AggregateDataPtr> places(agg_test_batch_size);
    for (size_t i = 0; i != agg_test_batch_size; ++i) {
        places[i] = memory2.get() + agg_function->size_of_data() * i;
        agg_function->create(places[i]);
    }
    agg_function->deserialize_and_merge_vec(places.data(), 0, memory2_tmp.get(), dst.get(), arena,
                                            agg_test_batch_size);

    ColumnDecimal128V2 result(0, 9);
    for (size_t i = 0; i != agg_test_batch_size; ++i) {
        agg_function->insert_result_into(places[i], result);
    }

    for (size_t i = 0; i != agg_test_batch_size; ++i) {
        EXPECT_EQ(i, result.get_element(i).value());
    }
}

TEST_P(AggMinMaxTest, min_max_timestamp_ns_test) {
    Arena arena;
    const std::string min_max_type = GetParam();
    const std::vector<int64_t> epoch_nanos = {0, -1, std::numeric_limits<int64_t>::max(),
                                              std::numeric_limits<int64_t>::min(), 1};

    auto data_type = std::make_shared<DataTypeTimeStampNs>();
    auto column = ColumnTimeStampNs::create();
    for (const int64_t value : epoch_nanos) {
        column->insert_value(TimeStampNsValue(value));
    }

    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    DataTypes data_types = {data_type};
    auto agg_function = factory.get(min_max_type, data_types, data_type, false, -1);
    ASSERT_NE(agg_function, nullptr);

    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    const IColumn* columns[1] = {column.get()};
    for (size_t row = 0; row < epoch_nanos.size(); ++row) {
        agg_function->add(place, columns, row, arena);
    }

    auto result = ColumnTimeStampNs::create();
    agg_function->insert_result_into(place, *result);
    const int64_t expected = min_max_type == "min" ? std::numeric_limits<int64_t>::min()
                                                   : std::numeric_limits<int64_t>::max();
    EXPECT_EQ(result->get_element(0).epoch_nanos(), expected);
    agg_function->destroy(place);
}

TEST_P(AggMinMaxTest, min_max_string_test) {
    Arena arena;
    std::string min_max_type = GetParam();
    // Prepare test data.
    auto column_vector_str = ColumnString::create();
    std::vector<std::string> str_data = {"", "xyz", "z", "zzz", "abc", "foo", "bar"};
    for (const auto& s : str_data) {
        column_vector_str->insert_data(s.c_str(), s.length());
    }

    // Prepare test function and parameters.
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    DataTypes data_types = {std::make_shared<DataTypeString>()};
    auto agg_function = factory.get(min_max_type, data_types, nullptr, false, -1);
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    // Do aggregation.
    const IColumn* column[1] = {column_vector_str.get()};
    for (int i = 0; i < str_data.size(); i++) {
        agg_function->add(place, column, i, arena);
    }

    // Check result.
    ColumnString ans;
    agg_function->insert_result_into(place, ans);
    EXPECT_EQ(min_max_type == "min" ? StringRef("") : StringRef("zzz"), ans.get_data_at(0));
    agg_function->destroy(place);
}

TEST_P(AggMinMaxTest, any_json_test) {
    Arena arena;
    // Prepare test data with JSON
    auto column_vector_json = ColumnString::create();
    std::string json_data = "{}";
    column_vector_json->insert_data(json_data.c_str(), json_data.length());

    // Set up the any function with JSONB type
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    DataTypes data_types = {std::make_shared<DataTypeJsonb>()};
    auto agg_function = factory.get("any", data_types, nullptr, false, -1);

    // Create and initialize place for aggregation
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    // Do aggregation
    const IColumn* column[1] = {column_vector_json.get()};
    agg_function->add(place, column, 0, arena);

    // Verify result
    ColumnString ans;
    agg_function->insert_result_into(place, ans);
    EXPECT_EQ(StringRef(json_data), ans.get_data_at(0));
    agg_function->destroy(place);
}

INSTANTIATE_TEST_SUITE_P(Params, AggMinMaxTest,
                         ::testing::ValuesIn(std::vector<std::string> {"min", "max"}));

// Test that nullable min/max streaming_agg_serialize_to_column produces correct results.
// This is a regression test for a bug where min/max with is_trivial()=true caused the
// streaming aggregation path to skip create(), leaving states zero-initialized instead of
// sentinel-initialized (MAX_VALUE for min, MIN_VALUE for max). This led to incorrect results
// (e.g., 0 for numeric types, empty strings for datetime types).
TEST_P(AggMinMaxTest, nullable_streaming_agg_int32_test) {
    Arena arena;
    std::string min_max_type = GetParam();

    // Create nullable Int32 column with values [100, 200, 300, 400]
    auto nested_col = ColumnInt32::create();
    auto null_map = ColumnUInt8::create();
    std::vector<int32_t> values = {100, 200, 300, 400};
    for (auto v : values) {
        nested_col->insert_value(v);
        null_map->insert_value(0); // not null
    }
    auto nullable_col = ColumnNullable::create(std::move(nested_col), std::move(null_map));

    // Create nullable aggregate function
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    DataTypes data_types = {make_nullable(std::make_shared<DataTypeInt32>())};
    auto agg_function = factory.get(min_max_type, data_types, nullptr, true, -1);
    ASSERT_NE(agg_function, nullptr);

    // Call streaming_agg_serialize_to_column — this is the bug path where the V2 nullable
    // wrapper allocates per-row states and may skip create() if is_trivial() returns true.
    auto dst = agg_function->create_serialize_column();
    const IColumn* columns[1] = {nullable_col.get()};
    agg_function->streaming_agg_serialize_to_column(columns, dst, values.size(), arena);

    // Deserialize each row and verify the value matches the original.
    // In streaming mode, each row is independently aggregated (single value per state),
    // so the result should be the original value itself.
    for (size_t i = 0; i < values.size(); ++i) {
        std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
        AggregateDataPtr place = memory.get();
        agg_function->create(place);

        agg_function->deserialize_and_merge_from_column_range(place, *dst, i, i, arena);

        auto result_col = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
        agg_function->insert_result_into(place, *result_col);

        ASSERT_FALSE(result_col->is_null_at(0)) << "Row " << i << " should not be null";
        const auto& result_nested =
                assert_cast<const ColumnInt32&>(result_col->get_nested_column());
        EXPECT_EQ(values[i], result_nested.get_element(0))
                << "Row " << i << " mismatch for " << min_max_type;
        agg_function->destroy(place);
    }
}

// Test nullable min/max streaming with some null values
TEST_P(AggMinMaxTest, nullable_streaming_agg_with_nulls_test) {
    Arena arena;
    std::string min_max_type = GetParam();

    // Create nullable Int64 column: [10, NULL, 30, NULL, 50]
    auto nested_col = ColumnInt64::create();
    auto null_map = ColumnUInt8::create();
    std::vector<int64_t> values = {10, 0, 30, 0, 50};
    std::vector<uint8_t> nulls = {0, 1, 0, 1, 0};
    for (size_t i = 0; i < values.size(); i++) {
        nested_col->insert_value(values[i]);
        null_map->insert_value(nulls[i]);
    }
    auto nullable_col = ColumnNullable::create(std::move(nested_col), std::move(null_map));

    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    DataTypes data_types = {make_nullable(std::make_shared<DataTypeInt64>())};
    auto agg_function = factory.get(min_max_type, data_types, nullptr, true, -1);
    ASSERT_NE(agg_function, nullptr);

    auto dst = agg_function->create_serialize_column();
    const IColumn* columns[1] = {nullable_col.get()};
    agg_function->streaming_agg_serialize_to_column(columns, dst, values.size(), arena);

    for (size_t i = 0; i < values.size(); ++i) {
        std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
        AggregateDataPtr place = memory.get();
        agg_function->create(place);

        agg_function->deserialize_and_merge_from_column_range(place, *dst, i, i, arena);

        auto result_col = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
        agg_function->insert_result_into(place, *result_col);

        if (nulls[i]) {
            EXPECT_TRUE(result_col->is_null_at(0)) << "Row " << i << " should be null";
        } else {
            ASSERT_FALSE(result_col->is_null_at(0)) << "Row " << i << " should not be null";
            const auto& result_nested =
                    assert_cast<const ColumnInt64&>(result_col->get_nested_column());
            EXPECT_EQ(values[i], result_nested.get_element(0))
                    << "Row " << i << " mismatch for " << min_max_type;
        }
        agg_function->destroy(place);
    }
}

// Test nullable min/max streaming with DateTimeV2 type — this was the original symptom
// where zero-initialized DateTimeV2 (0000-00-00 00:00:00) produced empty strings.
TEST_P(AggMinMaxTest, nullable_streaming_agg_datetimev2_test) {
    Arena arena;
    std::string min_max_type = GetParam();

    // Create nullable DateTimeV2 column with some timestamps.
    // DateTimeV2 is stored as UInt64 internally via ColumnDateTimeV2.
    auto nested_col = ColumnDateTimeV2::create();
    auto null_map = ColumnUInt8::create();
    // Use valid DateTimeV2 encoded values (year<<46 | month<<42 | day<<37 | hour<<32 | min<<26 |
    // sec<<20 | usec). These are 2000-01-01, 2024-06-15 10:30:45, 2024-12-25 23:59:59.
    std::vector<uint64_t> values = {140742023840792576ULL, 142454833089085440ULL,
                                    142482653553098752ULL};
    for (auto v : values) {
        nested_col->insert_value(binary_cast<uint64_t, DateV2Value<DateTimeV2ValueType>>(v));
        null_map->insert_value(0);
    }
    auto nullable_col = ColumnNullable::create(std::move(nested_col), std::move(null_map));

    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    DataTypes data_types = {make_nullable(std::make_shared<DataTypeDateTimeV2>())};
    auto agg_function = factory.get(min_max_type, data_types, nullptr, true, -1);
    ASSERT_NE(agg_function, nullptr);

    auto dst = agg_function->create_serialize_column();
    const IColumn* columns[1] = {nullable_col.get()};
    agg_function->streaming_agg_serialize_to_column(columns, dst, values.size(), arena);

    for (size_t i = 0; i < values.size(); ++i) {
        std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
        AggregateDataPtr place = memory.get();
        agg_function->create(place);

        agg_function->deserialize_and_merge_from_column_range(place, *dst, i, i, arena);

        auto result_col = ColumnNullable::create(ColumnDateTimeV2::create(), ColumnUInt8::create());
        agg_function->insert_result_into(place, *result_col);

        ASSERT_FALSE(result_col->is_null_at(0)) << "Row " << i << " should not be null";
        const auto& result_nested =
                assert_cast<const ColumnDateTimeV2&>(result_col->get_nested_column());
        EXPECT_EQ(values[i], result_nested.get_element(0).to_date_int_val())
                << "Row " << i << " mismatch for " << min_max_type;
        agg_function->destroy(place);
    }
}

// Test that any_value still works correctly with the trivial path (is_trivial() should
// still return true for any_value with fixed-length types since it uses has_value guard).
TEST(AggMinMaxTest, any_value_nullable_streaming_agg_test) {
    Arena arena;

    auto nested_col = ColumnInt32::create();
    auto null_map = ColumnUInt8::create();
    std::vector<int32_t> values = {42, 99, 7};
    for (auto v : values) {
        nested_col->insert_value(v);
        null_map->insert_value(0);
    }
    auto nullable_col = ColumnNullable::create(std::move(nested_col), std::move(null_map));

    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);
    DataTypes data_types = {make_nullable(std::make_shared<DataTypeInt32>())};
    auto agg_function = factory.get("any", data_types, nullptr, true, -1);
    ASSERT_NE(agg_function, nullptr);

    auto dst = agg_function->create_serialize_column();
    const IColumn* columns[1] = {nullable_col.get()};
    agg_function->streaming_agg_serialize_to_column(columns, dst, values.size(), arena);

    for (size_t i = 0; i < values.size(); ++i) {
        std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
        AggregateDataPtr place = memory.get();
        agg_function->create(place);

        agg_function->deserialize_and_merge_from_column_range(place, *dst, i, i, arena);

        auto result_col = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
        agg_function->insert_result_into(place, *result_col);

        ASSERT_FALSE(result_col->is_null_at(0)) << "Row " << i << " should not be null";
        const auto& result_nested =
                assert_cast<const ColumnInt32&>(result_col->get_nested_column());
        EXPECT_EQ(values[i], result_nested.get_element(0))
                << "Row " << i << " mismatch for any_value";
        agg_function->destroy(place);
    }
}

TEST(AggMinMaxTest, add_batch_range_differential_test) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_minmax(factory);

    auto run_diff = [&](const std::string& agg_name, const DataTypePtr& data_type,
                        const IColumn& col, const std::vector<std::pair<size_t, size_t>>& ranges) {
        DataTypes data_types = {data_type};
        auto agg_fn = factory.get(agg_name, data_types, nullptr, false, -1);
        ASSERT_NE(agg_fn, nullptr) << "Failed to create " << agg_name;

        Arena arena_batch;
        Arena arena_scalar;
        std::unique_ptr<char[]> mem_batch(new char[agg_fn->size_of_data()]);
        std::unique_ptr<char[]> mem_scalar(new char[agg_fn->size_of_data()]);
        AggregateDataPtr place_batch = mem_batch.get();
        AggregateDataPtr place_scalar = mem_scalar.get();
        agg_fn->create(place_batch);
        agg_fn->create(place_scalar);

        const IColumn* columns[1] = {&col};
        for (const auto& [begin, end] : ranges) {
            agg_fn->add_batch_range(begin, end, place_batch, columns, arena_batch, false);
            if (begin <= end) {
                for (size_t i = begin; i <= end; ++i) {
                    agg_fn->add(place_scalar, columns, static_cast<ssize_t>(i), arena_scalar);
                }
            }
        }

        auto res_batch = data_type->create_column();
        auto res_scalar = data_type->create_column();
        agg_fn->insert_result_into(place_batch, *res_batch);
        agg_fn->insert_result_into(place_scalar, *res_scalar);

        ASSERT_EQ(res_batch->size(), 1u);
        ASSERT_EQ(res_scalar->size(), 1u);

        if (data_type->get_primitive_type() == TYPE_DOUBLE) {
            double vb = assert_cast<const ColumnFloat64&>(*res_batch).get_element(0);
            double vs = assert_cast<const ColumnFloat64&>(*res_scalar).get_element(0);
            if (std::isnan(vs)) {
                EXPECT_TRUE(std::isnan(vb)) << "agg=" << agg_name << " expected NaN, got " << vb;
            } else {
                EXPECT_EQ(std::memcmp(&vb, &vs, sizeof(double)), 0)
                        << "agg=" << agg_name << " vb=" << vb << " vs=" << vs
                        << " signbit(vb)=" << std::signbit(vb)
                        << " signbit(vs)=" << std::signbit(vs);
            }
        } else {
            EXPECT_EQ((*res_batch)[0], (*res_scalar)[0]) << "agg=" << agg_name;
        }

        agg_fn->destroy(place_batch);
        agg_fn->destroy(place_scalar);
    };

    // 1. Consecutive add_batch_range on INT (existing state improved, unchanged, tied, empty range)
    {
        auto col = ColumnInt32::create();
        for (int32_t i = 0; i < 100; ++i) {
            col->insert_value((i * 37) % 101 - 50);
        }
        col->insert_value(std::numeric_limits<int32_t>::min());
        col->insert_value(std::numeric_limits<int32_t>::max());
        auto dt = std::make_shared<DataTypeInt32>();
        for (const auto& name : {"min", "max", "any"}) {
            run_diff(name, dt, *col, {{0, 31}, {32, 63}, {64, 99}});
            run_diff(name, dt, *col, {{10, 50}, {5, 4}, {51, 101}});
            run_diff(name, dt, *col, {{100, 101}, {0, 99}});
        }
    }

    // 2. Consecutive add_batch_range on DECIMAL64
    {
        auto col = ColumnDecimal64::create(0, 2);
        std::vector<int64_t> raw = {500, -1200, 300, 99999, -99999, 0, 42, -42, 123456};
        for (int64_t v : raw) {
            col->insert_value(Decimal64(v));
        }
        auto dt = std::make_shared<DataTypeDecimal64>(18, 2);
        for (const auto& name : {"min", "max", "any"}) {
            run_diff(name, dt, *col, {{0, 2}, {3, 5}, {6, 8}});
            run_diff(name, dt, *col, {{4, 6}, {0, 3}});
        }
    }

    // 3. DOUBLE NaN, +/-Inf, +/-0.0, and consecutive ranges
    {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        const double inf = std::numeric_limits<double>::infinity();
        const double ninf = -std::numeric_limits<double>::infinity();
        auto col = ColumnFloat64::create();
        std::vector<double> vals = {
                nan,   1.0,  -2.5, inf, ninf, // 0..4: NaN at start
                3.0,   nan,  -1.0,            // 5..7: NaN in middle
                2.0,   5.0,  nan,             // 8..10: NaN at end
                nan,   nan,  nan,             // 11..13: all NaN
                -0.0,  +0.0,                  // 14..15: -0.0 before +0.0
                +0.0,  -0.0,                  // 16..17: +0.0 before -0.0
                -10.0, 10.0                   // 18..19: finite bounds
        };
        for (double v : vals) {
            col->insert_value(v);
        }
        auto dt = std::make_shared<DataTypeFloat64>();
        for (const auto& name : {"min", "max", "any"}) {
            run_diff(name, dt, *col, {{0, 4}});
            run_diff(name, dt, *col, {{5, 7}});
            run_diff(name, dt, *col, {{8, 10}});
            run_diff(name, dt, *col, {{11, 13}});
            run_diff(name, dt, *col, {{14, 15}});
            run_diff(name, dt, *col, {{16, 17}});
            // Consecutive ranges across existing state: finite -> NaN, NaN -> finite, +/-0.0
            run_diff(name, dt, *col, {{18, 19}, {8, 10}});
            run_diff(name, dt, *col, {{11, 13}, {18, 19}});
            run_diff(name, dt, *col, {{14, 14}, {15, 15}});
            run_diff(name, dt, *col, {{16, 16}, {17, 17}});
            run_diff(name, dt, *col, {{1, 3}, {4, 4}, {0, 0}});
        }
    }

    // 4. String sub-ranges (empty, short, 15/16/17B boundary, long > arena threshold, high bytes)
    {
        auto col = ColumnString::create();
        std::string s15(15, 'a');
        std::string s16(16, 'a');
        std::string s17 = s16 + "b";
        std::string long_a(64, 'm');
        std::string long_b = std::string(63, 'm') + 'z';
        std::vector<std::string> vals = {
                "",
                "prefix_b",
                "prefix_a",
                "prefix_ab",
                s15,
                s16,
                s17,
                long_a,
                long_b,
                std::string("", 1),
                std::string("", 1),
                std::string("ÿ", 1),
        };
        for (const auto& s : vals) {
            col->insert_data(s.data(), s.size());
        }
        auto dt = std::make_shared<DataTypeString>();
        for (const auto& name : {"min", "max", "any"}) {
            run_diff(name, dt, *col, {{0, 0}});
            run_diff(name, dt, *col, {{1, 4}});
            run_diff(name, dt, *col, {{4, 8}});
            run_diff(name, dt, *col, {{7, 11}});
            run_diff(name, dt, *col, {{1, 3}, {4, 8}, {9, 11}});
            run_diff(name, dt, *col, {{9, 11}, {1, 3}, {0, 0}});
        }
    }
}

} // namespace doris
