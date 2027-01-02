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

#include <cstddef>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "common/config.h"
#include "core/column/column.h"
#include "core/column/column_complex.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "core/types.h"
#include "core/value/bitmap_value.h"
#include "exprs/aggregate/agg_function_test.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

const int agg_test_batch_size = 10;

namespace doris {
// declare function
void register_aggregate_function_bitmap(AggregateFunctionSimpleFactory& factory);

TEST(AggBitmapTest, bitmap_union_test) {
    Arena arena;
    std::string function_name = "bitmap_union";
    auto data_type = std::make_shared<DataTypeBitMap>();
    // Prepare test data.
    auto column_bitmap = data_type->create_column();
    for (int i = 0; i < agg_test_batch_size; i++) {
        BitmapValue bitmap_value(i);
        assert_cast<ColumnBitmap&>(*column_bitmap).insert_value(bitmap_value);
    }

    // Prepare test function and parameters.
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_bitmap(factory);
    DataTypes data_types = {data_type};
    auto agg_function = factory.get(function_name, data_types, nullptr, false, -1);
    agg_function->set_version(3);
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    // Do aggregation.
    const IColumn* column[1] = {column_bitmap.get()};
    for (int i = 0; i < agg_test_batch_size; i++) {
        agg_function->add(place, column, i, arena);
    }

    // Check result.
    ColumnBitmap ans;
    agg_function->insert_result_into(place, ans);
    EXPECT_EQ(ans.size(), 1);
    EXPECT_EQ(ans.get_element(0).cardinality(), agg_test_batch_size);
    agg_function->destroy(place);

    auto dst = agg_function->create_serialize_column();
    agg_function->streaming_agg_serialize_to_column(column, dst, agg_test_batch_size, arena);

    for (size_t i = 0; i != agg_test_batch_size; ++i) {
        EXPECT_EQ(std::to_string(i), assert_cast<ColumnBitmap&>(*dst).get_element(i).to_string());
    }
}

TEST(AggBitmapTest, group_bitmap_xor_test) {
    Arena arena;
    std::string function_name = "group_bitmap_xor";
    auto data_type = std::make_shared<DataTypeBitMap>();
    // Prepare test data.
    auto column_bitmap = data_type->create_column();

    // Insert first bitmap: {4, 7, 8}
    std::vector<int> values_1 = {4, 7, 8};
    BitmapValue bitmap_value_1;
    for (int value : values_1) {
        bitmap_value_1.add(value);
    }
    assert_cast<ColumnBitmap&>(*column_bitmap).insert_value(bitmap_value_1);

    // Insert second bitmap: {1, 3, 6, 15}
    std::vector<int> values_2 = {1, 3, 6, 15};
    BitmapValue bitmap_value_2;
    for (int value : values_2) {
        bitmap_value_2.add(value);
    }
    assert_cast<ColumnBitmap&>(*column_bitmap).insert_value(bitmap_value_2);

    // Insert third bitmap: {4, 7}
    std::vector<int> values_3 = {4, 7};
    BitmapValue bitmap_value_3;
    for (int value : values_3) {
        bitmap_value_3.add(value);
    }
    assert_cast<ColumnBitmap&>(*column_bitmap).insert_value(bitmap_value_3);

    // Prepare test function and parameters.
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_bitmap(factory);
    DataTypes data_types = {data_type};
    auto agg_function = factory.get(function_name, data_types, nullptr, false, -1);
    agg_function->set_version(3);
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    // Do aggregation.
    const IColumn* column[1] = {column_bitmap.get()};
    for (int i = 0; i < 3; i++) {
        agg_function->add(place, column, i, arena);
    }

    // Check result.
    ColumnBitmap ans;
    agg_function->insert_result_into(place, ans);
    EXPECT_EQ(ans.size(), 1);
    EXPECT_EQ(ans.get_element(0).cardinality(), 5); // Expected intersection: {1, 3, 6, 8, 15}
    agg_function->destroy(place);

    auto dst = agg_function->create_serialize_column();
    BitmapValue intersection_result = ans.get_element(0);
    assert_cast<ColumnBitmap&>(*dst).insert_value(intersection_result);

    std::vector<int> expected_values = {1, 3, 6, 8, 15};
    BitmapValue expected_intersection;
    for (int value : expected_values) {
        expected_intersection.add(value);
    }

    EXPECT_EQ(expected_intersection.to_string(),
              assert_cast<ColumnBitmap&>(*dst).get_element(0).to_string());
}

TEST(AggBitmapTest, bitmap_intersect_test) {
    Arena arena;
    std::string function_name = "bitmap_intersect";
    auto data_type = std::make_shared<DataTypeBitMap>();
    // Prepare test data.
    auto column_bitmap = data_type->create_column();

    // Insert first bitmap: {0, 1, 2, 3, 4, 5}
    std::vector<int> values_1 = {0, 1, 2, 3, 4, 5};
    BitmapValue bitmap_value_1;
    for (int value : values_1) {
        bitmap_value_1.add(value);
    }
    assert_cast<ColumnBitmap&>(*column_bitmap).insert_value(bitmap_value_1);

    // Insert second bitmap: {0, 1, 2, 3, 100}
    std::vector<int> values_2 = {0, 1, 2, 3, 100};
    BitmapValue bitmap_value_2;
    for (int value : values_2) {
        bitmap_value_2.add(value);
    }
    assert_cast<ColumnBitmap&>(*column_bitmap).insert_value(bitmap_value_2);

    // Prepare test function and parameters.
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_bitmap(factory);
    DataTypes data_types = {data_type};
    auto agg_function = factory.get(function_name, data_types, nullptr, false, -1);
    agg_function->set_version(3);
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    // Do aggregation.
    const IColumn* column[1] = {column_bitmap.get()};
    for (int i = 0; i < 2; i++) {
        agg_function->add(place, column, i, arena);
    }

    // Check result.
    ColumnBitmap ans;
    agg_function->insert_result_into(place, ans);
    EXPECT_EQ(ans.size(), 1);
    EXPECT_EQ(ans.get_element(0).cardinality(), 4); // Expected intersection: {0, 1, 2, 3}
    agg_function->destroy(place);

    auto dst = agg_function->create_serialize_column();
    BitmapValue intersection_result = ans.get_element(0);
    assert_cast<ColumnBitmap&>(*dst).insert_value(intersection_result);

    BitmapValue expected_intersection;
    for (int i = 0; i < 4; i++) {
        expected_intersection.add(i);
    }

    EXPECT_EQ(expected_intersection.to_string(),
              assert_cast<ColumnBitmap&>(*dst).get_element(0).to_string());
}

TEST(AggBitmapTest, bitmap_union_count_test) {
    Arena arena;
    std::string function_name = "bitmap_union_count";
    auto data_type = std::make_shared<DataTypeBitMap>();
    // Prepare test data.
    auto column_bitmap = data_type->create_column();

    std::vector<int> values = {1, 2, 3, 4, 5, 1, 2, 3, 100};
    auto values_size = values.size();
    for (int value : values) {
        BitmapValue bitmap_value(value);
        assert_cast<ColumnBitmap&>(*column_bitmap).insert_value(bitmap_value);
    }

    // Prepare test function and parameters.
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_bitmap(factory);
    auto agg_function = factory.get(function_name, {data_type}, nullptr, false, -1);
    agg_function->set_version(3);
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    // Do aggregation.
    const IColumn* column[1] = {column_bitmap.get()};
    for (int i = 0; i < values_size; i++) {
        agg_function->add(place, column, i, arena);
    }

    // Check result.
    ColumnInt64 ans;
    agg_function->insert_result_into(place, ans);
    EXPECT_EQ(ans.get_element(0), 6);
    agg_function->destroy(place);
}

static void check_bitmap_union_count_batch(AggregateFunctionSimpleFactory& factory, bool nullable,
                                           bool empty, bool grouped, int count = 4096) {
    std::vector<int> rows(count);
    for (int i = 0; i < count; ++i) {
        rows[i] = i;
    }
    DataTypePtr type = std::make_shared<DataTypeBitMap>();
    if (nullable) {
        type = make_nullable(type);
    }
    auto function = factory.get("bitmap_union_count", {type}, nullptr, false, -1);
    function->set_version(3);
    auto input = type->create_column();
    for (int i = 0; i < count; ++i) {
        // Singletons populate distinct containers. EMPTY isolates the pointer buffer.
        auto value = empty ? BitmapValue() : BitmapValue(uint64_t(i) << 16);
        input->insert(Field::create_field<TYPE_BITMAP>(value));
        if (nullable && i % 2 == 1) {
            // Leave a real value under NULL so consuming it changes the result.
            assert_cast<ColumnNullable&>(*input).get_null_map_data()[i] = 1;
        }
    }
    const auto values = nullable ? count / 2 : count;
    const IColumn* columns[] = {input.get()};
    Arena arena;
    auto state = std::make_unique<char[]>(function->size_of_data());
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-aggregate");
    function->create(state.get());
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        MemTracker batch("bitmap-batch");
        SCOPED_CONSUME_MEM_TRACKER(&batch);
        if (grouped) {
            function->add_many(state.get(), columns, rows, arena);
        } else {
            function->add_batch_single_place(count, state.get(), columns, arena);
        }
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        if (grouped && values <= 16) {
            EXPECT_EQ(batch.peak_consumption(), 0);
            EXPECT_EQ(tracker->consumption(), 0);
        } else if (empty) {
            EXPECT_GE(batch.peak_consumption(),
                      values * static_cast<int64_t>(sizeof(const BitmapValue*)));
            EXPECT_EQ(batch.consumption(), 0);
            EXPECT_EQ(tracker->consumption(), 0);
        } else {
            EXPECT_GT(tracker->consumption(), values * 2);
        }
    }
    ColumnInt64 result;
    function->insert_result_into(state.get(), result);
    EXPECT_EQ(result.get_element(0), empty ? 0 : values);
    function->destroy(state.get());
    EXPECT_EQ(tracker->consumption(), 0);
}

DORIS_TEST_CONFIG(AggBitmapTest, SmallBitmapUnionCountBatches) {
    config::enable_set_in_bitmap_value = true;
}

TEST(AggBitmapTest, SmallBitmapUnionCountBatches) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_bitmap(factory);
    for (bool nullable : {false, true}) {
        SCOPED_TRACE(nullable);
        const int stride = nullable ? 2 : 1;
        // NULL rows must not fill the inline buffer. At 17 non-null EMPTY values
        // only the pointer buffer allocates, isolating its tracked fallback.
        check_bitmap_union_count_batch(factory, nullable, false, true, 16 * stride);
        check_bitmap_union_count_batch(factory, nullable, true, true, 17 * stride);
    }
}

TEST(AggBitmapTest, BitmapUnionCountAccountsBatchState) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_bitmap(factory);
    for (bool nullable : {false, true}) {
        SCOPED_TRACE(nullable);
        for (bool empty : {false, true}) {
            SCOPED_TRACE(empty);
            for (bool grouped : {false, true}) {
                SCOPED_TRACE(grouped);
                check_bitmap_union_count_batch(factory, nullable, empty, grouped);
            }
        }
    }
}

static void check_bitmap_union_buffer(AggregateFunctionSimpleFactory& factory, bool range) {
    auto type = std::make_shared<DataTypeBitMap>();
    auto function = factory.get("bitmap_union", {type}, nullptr, false, -1);
    function->set_version(3);
    // Only the selected rows are empty. The two sentinels must stay outside the union.
    constexpr int count = 128;
    auto input = type->create_column();
    auto& column = assert_cast<ColumnBitmap&>(*input);
    column.insert_value(BitmapValue(1));
    std::vector<int> rows;
    for (int i = 1; i <= count; ++i) {
        column.insert_value(BitmapValue());
        rows.push_back(i);
    }
    column.insert_value(BitmapValue(2));
    const IColumn* columns[] = {input.get()};
    Arena arena;
    auto state = std::make_unique<char[]>(function->size_of_data());
    function->create(state.get());
    auto add = [&] {
        if (range) {
            function->add_batch_range(1, count, state.get(), columns, arena, false);
        } else {
            function->add_many(state.get(), columns, rows, arena);
        }
    };
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "bitmap-union");
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        // The temporary pointer array fits in this task's reservation even
        // when the query has no unreserved headroom.
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        tracker->set_enable_check_limit(false);
        tracker->set_limit(4096);
        ASSERT_TRUE(memory.try_reserve(tracker->limit(),
                                       ThreadMemTrackerMgr::TryReserveChecker::CHECK_TASK)
                            .ok());
        tracker->set_enable_check_limit(true);
        ++enable_thread_catch_bad_alloc;
        Defer restore([&] { --enable_thread_catch_bad_alloc; });
        MemTracker batch("bitmap-union-batch");
        SCOPED_CONSUME_MEM_TRACKER(&batch);
        EXPECT_NO_THROW(add());
        EXPECT_GE(batch.peak_consumption(),
                  count * static_cast<int64_t>(sizeof(const BitmapValue*)));
        EXPECT_EQ(batch.consumption(), 0);
        memory.shrink_reserved();
    }
    EXPECT_EQ(tracker->consumption(), 0);
    EXPECT_EQ(tracker->reserved_consumption(), 0);
    ColumnBitmap result;
    function->insert_result_into(state.get(), result);
    EXPECT_EQ(result.get_element(0).cardinality(), 0);
    function->destroy(state.get());
}

TEST(AggBitmapTest, BitmapUnionAccountsSelectedAndRangeBuffers) {
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_bitmap(factory);
    for (bool range : {false, true}) {
        SCOPED_TRACE(range);
        check_bitmap_union_buffer(factory, range);
    }
}

template <PrimitiveType T>
void validate_bitmap_union_int_test() {
    Arena arena;
    std::string function_name = "bitmap_union_int";
    DataTypePtr data_type;
    if constexpr (T == TYPE_TINYINT) {
        data_type = std::make_shared<DataTypeInt8>();
    } else if constexpr (T == TYPE_SMALLINT) {
        data_type = std::make_shared<DataTypeInt16>();
    } else if constexpr (T == TYPE_INT) {
        data_type = std::make_shared<DataTypeInt32>();
    } else if constexpr (T == TYPE_BIGINT) {
        data_type = std::make_shared<DataTypeInt64>();
    } else {
        LOG(FATAL) << "unsupported type";
    }

    // Prepare test data.
    auto column_int = data_type->create_column();

    std::vector<typename PrimitiveTypeTraits<T>::CppType> values = {1, 2, 3, 4, 5, 1, 2, 3, 100};
    auto values_size = values.size();
    for (int value : values) {
        (*column_int).insert(Field::create_field<T>(value));
    }

    // Prepare test function and parameters.
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_bitmap(factory);
    auto agg_function = factory.get(function_name, {data_type}, nullptr, false, -1);
    agg_function->set_version(3);
    std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    agg_function->create(place);

    // Do aggregation.
    const IColumn* column[1] = {column_int.get()};
    for (int i = 0; i < values_size; i++) {
        agg_function->add(place, column, i, arena);
    }

    // Check result.
    ColumnInt64 ans;
    agg_function->insert_result_into(place, ans);
    EXPECT_EQ(ans.get_element(0), 6);
    agg_function->destroy(place);
}

TEST(AggBitmapTest, bitmap_union_int_test) {
    validate_bitmap_union_int_test<TYPE_TINYINT>();
    validate_bitmap_union_int_test<TYPE_SMALLINT>();
    validate_bitmap_union_int_test<TYPE_INT>();
    validate_bitmap_union_int_test<TYPE_BIGINT>();
}

class BitmapIntegerAggregateTest : public AggregateFunctiontest {
protected:
    template <PrimitiveType T>
    void check_input(const std::vector<typename PrimitiveTypeTraits<T>::CppType>& values,
                     const BitmapValue& expected, bool nullable) {
        DataTypePtr type = std::make_shared<typename PrimitiveTypeTraits<T>::DataType>();
        if (nullable) {
            type = make_nullable(type);
        }
        auto input = type->create_column();
        for (auto value : values) {
            input->insert(Field::create_field<T>(value));
        }
        if (nullable) {
            input->insert_default();
        }
        Block block({{std::move(input), type, "input"}});

        // The shared helper covers single-place batches, streaming aggregation,
        // reset, serialization and all column-based merge paths.
        create_agg("bitmap_agg", false, {type}, std::make_shared<DataTypeBitMap>());
        execute(block, ColumnHelper::create_column_with_name<DataTypeBitMap>({expected}));
        create_agg("bitmap_union_int", false, {type}, std::make_shared<DataTypeInt64>());
        execute(block, ColumnHelper::create_column_with_name<DataTypeInt64>(
                               {static_cast<Int64>(expected.cardinality())}));
    }

    template <PrimitiveType T>
    void check_negative_inputs() {
        using CppType = typename PrimitiveTypeTraits<T>::CppType;
        constexpr auto min = std::numeric_limits<CppType>::min();
        constexpr auto max = std::numeric_limits<CppType>::max();
        for (bool nullable : {false, true}) {
            SCOPED_TRACE(nullable);
            check_input<T>({-1}, BitmapValue(), nullable);
            check_input<T>({min, -2, -1, -1}, BitmapValue(), nullable);
            BitmapValue expected(std::vector<uint64_t> {0, 1, static_cast<uint64_t>(max)});
            check_input<T>({min, -2, -1, 0, 1, 1, max}, expected, nullable);
            check_input<T>({0, 1, 1, max}, expected, nullable);

            // Cross the small-set threshold and exercise repeated negative values.
            std::vector<CppType> dense_values;
            BitmapValue dense_expected;
            for (int i = 0; i < 100; ++i) {
                dense_values.push_back(-1);
                dense_values.push_back(i);
                dense_expected.add(i);
            }
            check_input<T>(dense_values, dense_expected, nullable);
        }
        // One NULL and no non-NULL values.
        check_input<T>({}, BitmapValue(), true);
    }
};

TEST_F(BitmapIntegerAggregateTest, IgnoreNegativeTinyInt) {
    check_negative_inputs<TYPE_TINYINT>();
}

TEST_F(BitmapIntegerAggregateTest, IgnoreNegativeSmallInt) {
    check_negative_inputs<TYPE_SMALLINT>();
}

TEST_F(BitmapIntegerAggregateTest, IgnoreNegativeInt) {
    check_negative_inputs<TYPE_INT>();
}

TEST_F(BitmapIntegerAggregateTest, IgnoreNegativeBigInt) {
    check_negative_inputs<TYPE_BIGINT>();
}

TEST_F(BitmapIntegerAggregateTest, PreserveUnsignedBitmapValues) {
    const BitmapValue bitmap(std::vector<uint64_t> {0, std::numeric_limits<uint64_t>::max()});
    for (bool nullable : {false, true}) {
        DataTypePtr type = std::make_shared<DataTypeBitMap>();
        if (nullable) {
            type = make_nullable(type);
        }
        auto input = type->create_column();
        input->insert(Field::create_field<TYPE_BITMAP>(bitmap));
        input->insert(Field::create_field<TYPE_BITMAP>(bitmap));
        if (nullable) {
            input->insert_default();
        }
        create_agg("bitmap_union_count", false, {type}, std::make_shared<DataTypeInt64>());
        execute(Block({{std::move(input), type, "input"}}),
                ColumnHelper::create_column_with_name<DataTypeInt64>({2}));
    }
}

} // namespace doris
