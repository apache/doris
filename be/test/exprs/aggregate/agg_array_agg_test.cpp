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
#include <gtest/gtest-test-part.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <ostream>
#include <string>

#include "agent/be_exec_version_manager.h"
#include "common/logging.h"
#include "core/arena.h"
#include "core/column/column_array.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_agg_state.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/string_buffer.hpp"
#include "core/types.h"
#include "exprs/aggregate/agg_function_test.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_array_agg.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/aggregate_function_sort.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"

namespace doris {
class IColumn;
} // namespace doris

namespace doris {

struct AggregateFunctionArrayAggTest : public AggregateFunctiontest {};

namespace {

Field array_field(std::initializer_list<Field> values) {
    return Field::create_field<TYPE_ARRAY>(Array(values));
}

Field map_field(std::initializer_list<Field> keys, std::initializer_list<Field> values) {
    return Field::create_field<TYPE_MAP>(Map {array_field(keys), array_field(values)});
}

void add_column_to_state(const IAggregateFunction& function, AggregateDataPtr state,
                         const IColumn& column, Arena& arena) {
    const IColumn* columns[] = {&column};
    for (size_t row = 0; row < column.size(); ++row) {
        function.add(state, columns, row, arena);
    }
}

void check_complex_array_agg_state(const DataTypePtr& data_type,
                                   std::initializer_list<Field> source_values,
                                   std::initializer_list<Field> rhs_values) {
    SCOPED_TRACE(data_type->get_name());
    const auto nullable_type = make_nullable(data_type);
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "array_agg", {nullable_type}, nullptr, false,
            BeExecVersionManager::get_newest_version());
    ASSERT_NE(function, nullptr);
    function->set_version(BeExecVersionManager::get_newest_version());

    auto source_column = nullable_type->create_column();
    for (const auto& value : source_values) {
        source_column->insert(value);
    }
    auto rhs_column = nullable_type->create_column();
    for (const auto& value : rhs_values) {
        rhs_column->insert(value);
    }

    Arena arena;
    AggregateFunctionGuard source(function.get());
    AggregateFunctionGuard restored(function.get());
    AggregateFunctionGuard rhs(function.get());
    add_column_to_state(*function, source.data(), *source_column, arena);
    add_column_to_state(*function, rhs.data(), *rhs_column, arena);

    auto serialized_column = ColumnString::create();
    BufferWritable writer(*serialized_column);
    function->serialize(source.data(), writer);
    writer.commit();
    ASSERT_EQ(serialized_column->size(), 1);

    auto serialized_data = serialized_column->get_data_at(0);
    BufferReadable reader(serialized_data);
    function->deserialize(restored.data(), reader, arena);
    function->merge(restored.data(), rhs.data(), arena);

    auto result_column = function->get_return_type()->create_column();
    function->insert_result_into(restored.data(), *result_column);
    auto expected_column = function->get_return_type()->create_column();
    Array expected_values(source_values);
    expected_values.insert(expected_values.end(), rhs_values.begin(), rhs_values.end());
    expected_column->insert(Field::create_field<TYPE_ARRAY>(expected_values));
    EXPECT_TRUE(ColumnHelper::column_equal(std::move(result_column), std::move(expected_column)));
}

class ThrowOnSerializeDataType final : public DataTypeString {
public:
    char* serialize(const IColumn&, char* buf, int) const override {
        *buf = 1;
        throw Exception(ErrorCode::MEM_ALLOC_FAILED, "mock serialize allocation failure");
    }
};

static_assert(sizeof(AggregateFunctionArrayAggData<INVALID_TYPE>) == sizeof(MutableColumnPtr));
static_assert(sizeof(AggregateFunctionArrayAggData<TYPE_ARRAY>) == sizeof(MutableColumnPtr));

} // namespace

TEST_F(AggregateFunctionArrayAggTest, test_array_agg_aint64) {
    create_agg("array_agg", false, {std::make_shared<DataTypeInt64>()},
               std::make_shared<DataTypeInt64>());

    auto data_type = std::make_shared<DataTypeInt64>();
    auto array_data_type = std::make_shared<DataTypeArray>(make_nullable(data_type));

    auto off_column = ColumnOffset64::create();
    auto data_column = data_type->create_column();
    std::vector<ColumnArray::Offset64> offs = {0, 3};
    std::vector<int64_t> vals = {1, 2, 3};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    for (auto& v : vals) {
        data_column->insert_data((const char*)(&v), 0);
    }
    auto array_column =
            ColumnArray::create(make_nullable(std::move(data_column)), std::move(off_column));

    execute(Block({ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3})}),
            ColumnWithTypeAndName(std::move(array_column), array_data_type, "column"));
}

TEST_F(AggregateFunctionArrayAggTest, test_array_agg_aint64_nullable) {
    auto data_type = make_nullable(std::make_shared<DataTypeInt64>());
    create_agg("array_agg", false, {data_type}, data_type);

    auto array_data_type = std::make_shared<DataTypeArray>(data_type);

    auto off_column = ColumnOffset64::create();
    auto data_column = data_type->create_column();
    std::vector<ColumnArray::Offset64> offs = {0, 4};
    std::vector<int64_t> vals = {1, 2, 3};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    data_column->insert_default();
    for (auto& v : vals) {
        data_column->insert_data((const char*)(&v), 0);
    }
    auto array_column = ColumnArray::create(data_column->clone(), std::move(off_column));

    execute(Block({ColumnWithTypeAndName(data_column->clone(), data_type, "")}),
            ColumnWithTypeAndName(std::move(array_column), array_data_type, "column"));
}

TEST_F(AggregateFunctionArrayAggTest, test_array_agg_astr_nullable) {
    auto data_type = make_nullable(std::make_shared<DataTypeString>());
    create_agg("array_agg", false, {data_type}, data_type);

    auto array_data_type = std::make_shared<DataTypeArray>(data_type);

    auto off_column = ColumnOffset64::create();
    auto data_column = data_type->create_column();
    std::vector<ColumnArray::Offset64> offs = {0, 4};
    std::vector<int64_t> vals = {1, 2, 3};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    data_column->insert_default();
    for (auto& v : vals) {
        data_column->insert_data((const char*)(&v), sizeof(v));
    }
    auto array_column = ColumnArray::create(data_column->clone(), std::move(off_column));

    execute(Block({ColumnWithTypeAndName(data_column->clone(), data_type, "")}),
            ColumnWithTypeAndName(std::move(array_column), array_data_type, "column"));
}

TEST_F(AggregateFunctionArrayAggTest, test_array_agg_astr_foreach) {
    auto data_type = make_nullable(std::make_shared<DataTypeString>());
    auto array_data_type = std::make_shared<DataTypeArray>(data_type);
    create_agg("array_agg_foreach", false, {array_data_type}, array_data_type);

    auto off_column = ColumnOffset64::create();
    auto data_column = data_type->create_column();
    std::vector<ColumnArray::Offset64> offs = {0, 4};
    std::vector<int64_t> vals = {1, 2, 3};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    data_column->insert_default();
    for (auto& v : vals) {
        data_column->insert_data((const char*)(&v), sizeof(v));
    }
    auto array_column = ColumnArray::create(data_column->clone(), off_column->clone());

    auto off_column2 = ColumnOffset64::create();
    std::vector<ColumnArray::Offset64> offs2 = {0, 1, 2, 3, 4};
    for (size_t i = 1; i < offs2.size(); ++i) {
        off_column2->insert_data((const char*)(&offs2[i]), 0);
    }

    auto array_array_data_type = std::make_shared<DataTypeArray>(array_data_type);
    auto array_array_off_column = ColumnOffset64::create();
    array_array_off_column->insert_value(4);
    auto nested_array_column = ColumnArray::create(data_column->clone(), off_column2->clone());
    auto nested_array_size = nested_array_column->size();
    auto array_array_column =
            ColumnArray::create(ColumnNullable::create(std::move(nested_array_column),
                                                       ColumnUInt8::create(nested_array_size, 0)),
                                array_array_off_column->clone());
    ASSERT_TRUE(array_array_data_type->check_column(*array_array_column).ok());

    execute(Block({ColumnWithTypeAndName(array_column->clone(), array_data_type, "")}),
            ColumnWithTypeAndName(std::move(array_array_column), array_array_data_type, "column"));
}

TEST_F(AggregateFunctionArrayAggTest, test_array_agg_aint64_foreach) {
    auto data_type = make_nullable(std::make_shared<DataTypeInt64>());
    auto array_data_type = std::make_shared<DataTypeArray>(data_type);
    create_agg("array_agg_foreach", false, {array_data_type}, array_data_type);

    auto off_column = ColumnOffset64::create();
    auto data_column = data_type->create_column();
    std::vector<ColumnArray::Offset64> offs = {0, 4};
    std::vector<int64_t> vals = {1, 2, 3};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    data_column->insert_default();
    for (auto& v : vals) {
        data_column->insert_data((const char*)(&v), sizeof(v));
    }
    auto array_column = ColumnArray::create(data_column->clone(), off_column->clone());

    auto off_column2 = ColumnOffset64::create();
    std::vector<ColumnArray::Offset64> offs2 = {0, 1, 2, 3, 4};
    for (size_t i = 1; i < offs2.size(); ++i) {
        off_column2->insert_data((const char*)(&offs2[i]), 0);
    }

    auto array_array_data_type = std::make_shared<DataTypeArray>(array_data_type);
    auto array_array_off_column = ColumnOffset64::create();
    array_array_off_column->insert_value(4);
    auto nested_array_column = ColumnArray::create(data_column->clone(), off_column2->clone());
    auto nested_array_size = nested_array_column->size();
    auto array_array_column =
            ColumnArray::create(ColumnNullable::create(std::move(nested_array_column),
                                                       ColumnUInt8::create(nested_array_size, 0)),
                                array_array_off_column->clone());
    ASSERT_TRUE(array_array_data_type->check_column(*array_array_column).ok());

    execute(Block({ColumnWithTypeAndName(array_column->clone(), array_data_type, "")}),
            ColumnWithTypeAndName(std::move(array_array_column), array_array_data_type, "column"));
}

TEST_F(AggregateFunctionArrayAggTest, complex_type_state_serialize_deserialize_and_merge) {
    auto nullable_int = make_nullable(std::make_shared<DataTypeInt32>());
    auto nullable_string = make_nullable(std::make_shared<DataTypeString>());

    Array streamvbyte_values;
    for (int32_t value = 0; value < 65; ++value) {
        streamvbyte_values.emplace_back(Field::create_field<TYPE_INT>(value));
    }
    check_complex_array_agg_state(std::make_shared<DataTypeArray>(nullable_int),
                                  {Field::create_field<TYPE_ARRAY>(std::move(streamvbyte_values))},
                                  {});

    check_complex_array_agg_state(
            std::make_shared<DataTypeArray>(nullable_int),
            {array_field({Field::create_field<TYPE_INT>(1), Field()}), Field()},
            {array_field({Field::create_field<TYPE_INT>(2), Field::create_field<TYPE_INT>(3)})});

    check_complex_array_agg_state(
            std::make_shared<DataTypeStruct>(DataTypes {nullable_int, nullable_string}),
            {Field::create_field<TYPE_STRUCT>(Struct {Field::create_field<TYPE_INT>(1),
                                                      Field::create_field<TYPE_STRING>("one")}),
             Field()},
            {Field::create_field<TYPE_STRUCT>(
                    Struct {Field(), Field::create_field<TYPE_STRING>("two")})});

    check_complex_array_agg_state(std::make_shared<DataTypeMap>(nullable_string, nullable_int),
                                  {map_field({Field::create_field<TYPE_STRING>("one"),
                                              Field::create_field<TYPE_STRING>("null")},
                                             {Field::create_field<TYPE_INT>(1), Field()}),
                                   Field()},
                                  {map_field({Field::create_field<TYPE_STRING>("two")},
                                             {Field::create_field<TYPE_INT>(2)})});
}

TEST_F(AggregateFunctionArrayAggTest, foreach_complex_type_state_growth_and_round_trip) {
    auto nullable_int = make_nullable(std::make_shared<DataTypeInt32>());
    auto nullable_inner_array = make_nullable(std::make_shared<DataTypeArray>(nullable_int));
    auto input_type = std::make_shared<DataTypeArray>(nullable_inner_array);
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "array_agg_foreach", {input_type}, input_type, false,
            BeExecVersionManager::get_newest_version(), {.is_foreach = true, .column_names = {}});
    ASSERT_NE(function, nullptr);
    function->set_version(BeExecVersionManager::get_newest_version());

    auto input_column = input_type->create_column();
    input_column->insert(array_field({array_field({Field::create_field<TYPE_INT>(1)})}));
    input_column->insert(array_field(
            {array_field({Field::create_field<TYPE_INT>(2)}),
             array_field({Field::create_field<TYPE_INT>(3), Field::create_field<TYPE_INT>(4)}),
             Field()}));

    Arena arena;
    AggregateFunctionGuard source(function.get());
    AggregateFunctionGuard restored(function.get());
    AggregateFunctionGuard merged(function.get());
    add_column_to_state(*function, source.data(), *input_column, arena);

    auto serialized_column = ColumnString::create();
    BufferWritable writer(*serialized_column);
    function->serialize(source.data(), writer);
    writer.commit();

    auto serialized_data = serialized_column->get_data_at(0);
    BufferReadable reader(serialized_data);
    function->deserialize(restored.data(), reader, arena);
    function->merge(merged.data(), restored.data(), arena);

    auto result_column = function->get_return_type()->create_column();
    function->insert_result_into(merged.data(), *result_column);
    auto expected_column = function->get_return_type()->create_column();
    expected_column->insert(
            array_field({array_field({array_field({Field::create_field<TYPE_INT>(1)}),
                                      array_field({Field::create_field<TYPE_INT>(2)})}),
                         array_field({array_field({Field::create_field<TYPE_INT>(3),
                                                   Field::create_field<TYPE_INT>(4)})}),
                         array_field({Field()})}));
    EXPECT_TRUE(ColumnHelper::column_equal(std::move(result_column), std::move(expected_column)));
}

TEST_F(AggregateFunctionArrayAggTest, complex_type_state_write_rolls_back_on_failure) {
    auto data_type = std::make_shared<ThrowOnSerializeDataType>();
    AggregateFunctionArrayAggData<INVALID_TYPE> data(DataTypes {data_type});
    auto serialized_column = ColumnString::create();
    BufferWritable writer(*serialized_column);
    writer.write_c_string("prefix");

    EXPECT_THROW(data.write(writer, *data_type, BeExecVersionManager::get_newest_version()),
                 Exception);
    EXPECT_EQ(serialized_column->get_chars().size(), 6);

    writer.commit();
    EXPECT_EQ(serialized_column->get_data_at(0).to_string(), "prefix");
}

TEST_F(AggregateFunctionArrayAggTest, large_complex_type_state_serialization_is_tracked) {
    constexpr size_t PAYLOAD_BYTES = 2 * 1024 * 1024;
    auto nullable_string = make_nullable(std::make_shared<DataTypeString>());
    auto nullable_inner_array = make_nullable(std::make_shared<DataTypeArray>(nullable_string));
    auto input_type = std::make_shared<DataTypeArray>(nullable_inner_array);
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "array_agg_foreach", {input_type}, input_type, false,
            BeExecVersionManager::get_newest_version(), {.is_foreach = true, .column_names = {}});
    ASSERT_NE(function, nullptr);
    function->set_version(BeExecVersionManager::get_newest_version());

    auto input_column = input_type->create_column();
    input_column->insert(array_field(
            {array_field({Field::create_field<TYPE_STRING>(String(PAYLOAD_BYTES, 'x'))})}));
    Arena arena;
    AggregateFunctionGuard state(function.get());
    add_column_to_state(*function, state.data(), *input_column, arena);

    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER,
                                                    "ArrayAggLargeStateSerializationTest");
    auto switch_tracker = SwitchThreadMemTrackerLimiter(tracker);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const auto baseline = tracker->consumption();
    {
        auto serialized_column = ColumnString::create();
        BufferWritable writer(*serialized_column);
        function->serialize(state.data(), writer);
        writer.commit();
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();

        const auto tracked_bytes = tracker->consumption() - baseline;
        EXPECT_GT(tracked_bytes, PAYLOAD_BYTES);
        EXPECT_GE(tracked_bytes, serialized_column->allocated_bytes());
    }
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), baseline);
}

TEST(AggregateFunctionSortDataTest, merge_does_not_share_rhs_block) {
    auto data_type = std::make_shared<DataTypeInt64>();
    Block prototype({ColumnWithTypeAndName(data_type->create_column(), data_type, "value"),
                     ColumnWithTypeAndName(data_type->create_column(), data_type, "sort_key")});
    SortDescription sort_desc {SortColumnDescription(1, 1, 1)};

    AggregateFunctionSortData lhs(sort_desc, prototype);
    AggregateFunctionSortData rhs1(sort_desc, prototype);
    AggregateFunctionSortData rhs2(sort_desc, prototype);

    auto values = ColumnInt64::create();
    values->insert_value(10);
    values->insert_value(20);
    auto sort_keys = ColumnInt64::create();
    sort_keys->insert_value(2);
    sort_keys->insert_value(1);
    const IColumn* row0[] = {values.get(), sort_keys.get()};
    const IColumn* row1[] = {values.get(), sort_keys.get()};

    rhs1.add(row0, 2, 0);
    rhs2.add(row1, 2, 1);

    lhs.merge(rhs1);
    ASSERT_NO_THROW(lhs.merge(rhs2));
    ASSERT_EQ(lhs.block.rows(), 2);
    ASSERT_EQ(rhs1.block.rows(), 1);
}

TEST(AggregateFunctionSortDataTest, one_row_uses_small_column_capacity) {
    auto type = std::make_shared<DataTypeInt64>();
    Block prototype({ColumnWithTypeAndName(type->create_column(), type, "value"),
                     ColumnWithTypeAndName(type->create_column(), type, "sort_key")});
    AggregateFunctionSortData state({SortColumnDescription(1, 1, 1)}, prototype);
    auto value = ColumnInt64::create();
    value->insert_value(7);
    const IColumn* columns[] = {value.get(), value.get()};
    state.add(columns, 2, 0);
    EXPECT_EQ(state.block.rows(), 1);
    EXPECT_LE(state.block.get_column_by_position(0)->allocated_bytes() +
                      state.block.get_column_by_position(1)->allocated_bytes(),
              512);
}

TEST(AggregateFunctionSortDataTest, empty_wide_array_does_not_reserve_child_rows) {
    const DataTypes fields(128, make_nullable(std::make_shared<DataTypeInt64>()));
    const auto array_type = std::make_shared<DataTypeArray>(
            make_nullable(std::make_shared<DataTypeStruct>(fields)));
    const auto key_type = std::make_shared<DataTypeInt64>();
    Block prototype({ColumnWithTypeAndName(array_type->create_column(), array_type, "value"),
                     ColumnWithTypeAndName(key_type->create_column(), key_type, "sort_key")});
    AggregateFunctionSortData state({SortColumnDescription(1, 1, 1)}, prototype);
    auto values = array_type->create_column();
    values->insert_default();
    auto keys = key_type->create_column();
    keys->insert(Field::create_field<TYPE_BIGINT>(1));
    const IColumn* columns[] = {values.get(), keys.get()};
    state.add(columns, 2, 0);
    const auto& array = assert_cast<const ColumnArray&>(*state.block.get_column_by_position(0));
    EXPECT_EQ(array.get_data().allocated_bytes(), 0);
    EXPECT_LE(array.allocated_bytes(), 8192);

    AggregateFunctionSortData merged({SortColumnDescription(1, 1, 1)}, prototype);
    merged.merge(state);
    const auto& merged_array =
            assert_cast<const ColumnArray&>(*merged.block.get_column_by_position(0));
    EXPECT_EQ(merged_array.get_data().allocated_bytes(), 0);
    EXPECT_LE(merged_array.allocated_bytes(), 8192);

    AggregateFunctionSortData many({SortColumnDescription(1, 1, 1)}, prototype);
    for (size_t i = 0; i < 100; ++i) {
        many.block.get_column_by_position(0)->insert_default();
        many.block.get_column_by_position(1)->insert_default();
    }
    AggregateFunctionSortData merged_many({SortColumnDescription(1, 1, 1)}, prototype);
    merged_many.merge(many);
    const auto& many_array =
            assert_cast<const ColumnArray&>(*merged_many.block.get_column_by_position(0));
    EXPECT_EQ(many_array.get_data().allocated_bytes(), 0);
    EXPECT_LE(many_array.allocated_bytes(), 8192);
}

TEST_F(AggregateFunctionArrayAggTest, factory_fallback_tag_keeps_empty_array_children_unallocated) {
    const DataTypes fields(128, make_nullable(std::make_shared<DataTypeInt64>()));
    const auto array_type = std::make_shared<DataTypeArray>(
            make_nullable(std::make_shared<DataTypeStruct>(fields)));
    const auto nullable_array_type = make_nullable(array_type);
    const DataTypes types {nullable_array_type};
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "array_agg", types, nullptr, false, BeExecVersionManager::get_newest_version(),
            {.is_foreach = false, .column_names = {}});
    using Function = AggregateFunctionArrayAgg<AggregateFunctionArrayAggData<INVALID_TYPE>>;
    ASSERT_NE(dynamic_cast<Function*>(function.get()), nullptr);
    auto input = nullable_array_type->create_column();
    input->insert(array_field({}));

    AggregateFunctionArrayAggData<INVALID_TYPE> state(types);
    state.add(*input, 0);
    const auto& state_array = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(*state.column_data).get_nested_column());
    EXPECT_EQ(state_array.get_data().allocated_bytes(), 0);

    AggregateFunctionArrayAggData<INVALID_TYPE> merged(types);
    merged.merge(state);
    const auto& merged_array = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(*merged.column_data).get_nested_column());
    EXPECT_EQ(merged_array.get_data().allocated_bytes(), 0);

    auto serialized_type = std::make_shared<DataTypeArray>(nullable_array_type);
    auto serialized = serialized_type->create_column();
    serialized->insert(array_field({array_field({})}));
    AggregateFunctionArrayAggData<INVALID_TYPE> restored(types);
    restored.deserialize_and_merge(*serialized, 0);
    const auto& restored_array = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(*restored.column_data).get_nested_column());
    EXPECT_EQ(restored_array.get_data().allocated_bytes(), 0);
    EXPECT_EQ(restored.column_data->size(), 1);
}

TEST_F(AggregateFunctionArrayAggTest, first_merge_of_empty_strings_does_not_allocate_chars) {
    const DataTypes types {std::make_shared<DataTypeString>()};
    AggregateFunctionArrayAggData<TYPE_STRING> rhs(types);
    auto input = make_nullable(types[0])->create_column();
    input->insert(Field::create_field<TYPE_STRING>(String("")));
    for (size_t row = 0; row < 128; ++row) {
        rhs.add(*input, 0);
    }
    AggregateFunctionArrayAggData<TYPE_STRING> merged(types);
    merged.merge(rhs);
    EXPECT_EQ(merged.column_data->size(), 128);
    EXPECT_EQ(merged.nested_column->get_chars().allocated_bytes(), 0);
    EXPECT_EQ(merged.nested_column->get_offsets().allocated_bytes(), 1024);

    auto serialized_type = std::make_shared<DataTypeArray>(make_nullable(types[0]));
    auto serialized = serialized_type->create_column();
    serialized->insert(Field::create_field<TYPE_ARRAY>(
            Array(128, Field::create_field<TYPE_STRING>(String("")))));
    AggregateFunctionArrayAggData<TYPE_STRING> restored(types);
    restored.deserialize_and_merge(*serialized, 0);
    EXPECT_EQ(restored.column_data->size(), 128);
    EXPECT_EQ(restored.nested_column->get_chars().allocated_bytes(), 0);
    EXPECT_LE(restored.nested_column->get_offsets().allocated_bytes(), 1024);
}

TEST(AggregateFunctionSortDataTest, first_bulk_merge_of_empty_strings_does_not_allocate_chars) {
    auto string_type = std::make_shared<DataTypeString>();
    Block prototype({ColumnWithTypeAndName(string_type->create_column(), string_type, "sort_key")});
    AggregateFunctionSortData rhs({SortColumnDescription(0, 1, 1)}, prototype);
    for (size_t row = 0; row < 128; ++row) {
        rhs.block.get_column_by_position(0)->insert_data("", 0);
    }
    AggregateFunctionSortData merged({SortColumnDescription(0, 1, 1)}, prototype);
    merged.merge(rhs);
    const auto& strings = assert_cast<const ColumnString&>(*merged.block.get_column_by_position(0));
    EXPECT_EQ(strings.size(), 128);
    EXPECT_EQ(strings.get_chars().allocated_bytes(), 0);
    EXPECT_EQ(strings.get_offsets().allocated_bytes(), 1024);
}

TEST(AggregateFunctionSortDataTest, repeated_empty_strings_do_not_retain_chars) {
    auto string_type = std::make_shared<DataTypeString>();
    Block prototype({ColumnWithTypeAndName(string_type->create_column(), string_type, "sort_key")});
    auto input = string_type->create_column();
    input->insert_data("", 0);
    const IColumn* columns[] = {input.get()};
    AggregateFunctionSortData state({SortColumnDescription(0, 1, 1)}, prototype);
    for (size_t row = 0; row < 2049; ++row) {
        state.add(columns, 1, 0);
    }
    const auto& strings = assert_cast<const ColumnString&>(*state.block.get_column_by_position(0));
    EXPECT_EQ(strings.size(), 2049);
    EXPECT_EQ(strings.get_chars().allocated_bytes(), 0);
    EXPECT_EQ(strings.get_offsets().allocated_bytes(), 16384);
}

TEST(AggregateFunctionSortDataTest, nullable_jsonb_bulk_merge_does_not_reserve_chars) {
    auto jsonb_type = make_nullable(std::make_shared<DataTypeJsonb>());
    Block prototype({ColumnWithTypeAndName(jsonb_type->create_column(), jsonb_type, "sort_key")});
    AggregateFunctionSortData rhs({SortColumnDescription(0, 1, 1)}, prototype);
    for (size_t row = 0; row < 128; ++row) {
        rhs.block.get_column_by_position(0)->insert_default();
    }
    AggregateFunctionSortData merged({SortColumnDescription(0, 1, 1)}, prototype);
    merged.merge(rhs);
    const auto& nullable =
            assert_cast<const ColumnNullable&>(*merged.block.get_column_by_position(0));
    const auto& strings = assert_cast<const ColumnString&>(nullable.get_nested_column());
    EXPECT_EQ(nullable.size(), 128);
    EXPECT_EQ(nullable.get_null_map_data().allocated_bytes(), 256);
    EXPECT_EQ(strings.get_offsets().allocated_bytes(), 1024);
    EXPECT_EQ(strings.get_chars().allocated_bytes(), 0);
    for (size_t row = 0; row < 128; ++row) {
        EXPECT_TRUE(nullable.is_null_at(row));
    }
}

TEST_F(AggregateFunctionArrayAggTest, agg_state_sort_key_does_not_reserve_physical_array_children) {
    const DataTypes fields(128, make_nullable(std::make_shared<DataTypeInt64>()));
    const auto array_type = std::make_shared<DataTypeArray>(
            make_nullable(std::make_shared<DataTypeStruct>(fields)));
    const auto state_type = std::make_shared<DataTypeAggState>(
            DataTypes {make_nullable(array_type)}, false, "array_agg",
            BeExecVersionManager::get_newest_version());
    Block prototype({ColumnWithTypeAndName(state_type->create_column(), state_type, "sort_key")});
    auto input = state_type->create_column();
    input->insert(array_field({array_field({})}));

    AggregateFunctionSortData state({SortColumnDescription(0, 1, 1)}, prototype);
    const IColumn* columns[] = {input.get()};
    state.add(columns, 1, 0);
    const auto& outer = assert_cast<const ColumnArray&>(*state.block.get_column_by_position(0));
    const auto& inner = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(outer.get_data()).get_nested_column());
    EXPECT_EQ(inner.get_data().allocated_bytes(), 0);

    AggregateFunctionSortData merged({SortColumnDescription(0, 1, 1)}, prototype);
    merged.merge(state);
    const auto& merged_outer =
            assert_cast<const ColumnArray&>(*merged.block.get_column_by_position(0));
    const auto& merged_inner = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(merged_outer.get_data()).get_nested_column());
    EXPECT_EQ(merged_inner.get_data().allocated_bytes(), 0);
    EXPECT_EQ(merged.block.rows(), 1);
}

TEST_F(AggregateFunctionArrayAggTest, empty_wide_array_does_not_reserve_child_rows) {
    const DataTypes fields(128, make_nullable(std::make_shared<DataTypeInt64>()));
    const auto array_type = std::make_shared<DataTypeArray>(
            make_nullable(std::make_shared<DataTypeStruct>(fields)));
    const DataTypes types {array_type};
    AggregateFunctionArrayAggData<INVALID_TYPE> state(types);
    auto input = array_type->create_column();
    input->insert_default();
    state.add(*input, 0);
    const auto& array = assert_cast<const ColumnArray&>(*state.column_data);
    EXPECT_EQ(array.get_data().allocated_bytes(), 0);
    EXPECT_LE(array.allocated_bytes(), 8192);

    AggregateFunctionArrayAggData<INVALID_TYPE> merged(types);
    merged.merge(state);
    const auto& merged_array = assert_cast<const ColumnArray&>(*merged.column_data);
    EXPECT_EQ(merged_array.get_data().allocated_bytes(), 0);
    EXPECT_LE(merged_array.allocated_bytes(), 8192);

    AggregateFunctionArrayAggData<INVALID_TYPE> many(types);
    for (size_t i = 0; i < 100; ++i) {
        many.column_data->insert_default();
    }
    AggregateFunctionArrayAggData<INVALID_TYPE> merged_many(types);
    merged_many.merge(many);
    const auto& many_array = assert_cast<const ColumnArray&>(*merged_many.column_data);
    EXPECT_EQ(many_array.get_data().allocated_bytes(), 0);
    EXPECT_LE(many_array.allocated_bytes(), 8192);

    auto serialized_result =
            std::make_shared<DataTypeArray>(make_nullable(array_type))->create_column();
    serialized_result->insert(
            Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_ARRAY>(Array {})}));
    AggregateFunctionArrayAggData<INVALID_TYPE> restored({make_nullable(array_type)});
    restored.deserialize_and_merge(*serialized_result, 0);
    const auto& restored_array = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(*restored.column_data).get_nested_column());
    EXPECT_EQ(restored_array.get_data().allocated_bytes(), 0);
    EXPECT_LE(restored_array.allocated_bytes(), 8192);
}

TEST_F(AggregateFunctionArrayAggTest, one_row_uses_small_nullable_capacity) {
    const DataTypes types {std::make_shared<DataTypeInt64>()};
    AggregateFunctionArrayAggData<TYPE_BIGINT> state(types);
    auto input = make_nullable(types[0])->create_column();
    input->insert(Field::create_field<TYPE_BIGINT>(7));
    state.add(*input, 0);
    EXPECT_EQ(state.column_data->size(), 1);
    EXPECT_LE(state.column_data->allocated_bytes(), 256);
}

TEST_F(AggregateFunctionArrayAggTest, short_string_uses_small_nullable_capacity) {
    const DataTypes types {std::make_shared<DataTypeString>()};
    AggregateFunctionArrayAggData<TYPE_STRING> state(types);
    auto input = make_nullable(types[0])->create_column();
    input->insert(Field::create_field<TYPE_STRING>(String("x")));
    state.add(*input, 0);
    EXPECT_EQ(state.column_data->size(), 1);
    EXPECT_LE(state.column_data->allocated_bytes(), 512);
}

TEST_F(AggregateFunctionArrayAggTest, deserialize_and_merge_one_row_uses_small_capacity) {
    const DataTypes types {std::make_shared<DataTypeInt64>()};
    AggregateFunctionArrayAggData<TYPE_BIGINT> state(types);
    auto array_type = std::make_shared<DataTypeArray>(make_nullable(types[0]));
    auto input = array_type->create_column();
    input->insert(Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_BIGINT>(7)}));
    state.deserialize_and_merge(*input, 0);
    EXPECT_EQ(state.column_data->size(), 1);
    EXPECT_LE(state.column_data->allocated_bytes(), 256);
}

} // namespace doris
