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
#include <stddef.h>
#include <stdint.h>

#include <memory>
#include <ostream>
#include <string>
#include <utility>

#include "agent/be_exec_version_manager.h"
#include "common/logging.h"
#include "core/arena.h"
#include "core/assert_cast.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_uuid.h"
#include "core/field.h"
#include "core/string_buffer.hpp"
#include "core/types.h"
#include "exprs/aggregate/agg_function_test.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_array_agg.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "exprs/aggregate/aggregate_function_sort.h"
#include "gtest/gtest_pred_impl.h"
#include "testutil/column_helper.h"

namespace doris {
class IColumn;
} // namespace doris

namespace doris {

struct AggregateFunctionArrayAggTest : public AggregateFunctiontest {};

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
    const auto empty_array = Field::create_field<TYPE_ARRAY>(Array {});
    input->insert(empty_array);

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
    serialized->insert(Field::create_field<TYPE_ARRAY>(Array {empty_array}));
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

    // 129 empty strings still fit in the 1024 B offsets bucket (248 uint32 offsets + 32 B
    // padding). Pre-reserving offsets avoids ColumnString::insert_range_from -> offsets.assign
    // rounding 129 to 256 before adding padding (which would jump to 2048 B).
    AggregateFunctionArrayAggData<TYPE_STRING> rhs_129(types);
    for (size_t row = 0; row < 129; ++row) {
        rhs_129.add(*input, 0);
    }
    AggregateFunctionArrayAggData<TYPE_STRING> merged_129(types);
    merged_129.merge(rhs_129);
    EXPECT_EQ(merged_129.column_data->size(), 129);
    EXPECT_EQ(merged_129.nested_column->get_chars().allocated_bytes(), 0);
    EXPECT_EQ(merged_129.nested_column->get_offsets().allocated_bytes(), 1024);
}

TEST_F(AggregateFunctionArrayAggTest,
       deserialize_and_merge_into_nonempty_numeric_state_with_nulls) {
    const DataTypes types {std::make_shared<DataTypeInt64>()};
    AggregateFunctionArrayAggData<TYPE_BIGINT> state(types);
    auto nullable_input = make_nullable(types[0])->create_column();
    nullable_input->insert(Field::create_field<TYPE_BIGINT>(7));
    state.add(*nullable_input, 0);
    ASSERT_EQ(state.column_data->size(), 1);
    ASSERT_EQ(state.column_data->allocated_bytes(), 128);

    auto array_type = std::make_shared<DataTypeArray>(make_nullable(types[0]));
    auto serialized = array_type->create_column();
    serialized->insert(Field::create_field<TYPE_ARRAY>(Array {}));
    Array batch1;
    batch1.reserve(507);
    for (size_t i = 0; i < 507; ++i) {
        batch1.emplace_back(
                i % 7 == 0 ? Field()
                           : Field::create_field<TYPE_BIGINT>(static_cast<Int64>(100 + i)));
    }
    serialized->insert(Field::create_field<TYPE_ARRAY>(std::move(batch1)));
    serialized->insert(Field::create_field<TYPE_ARRAY>(
            Array {Field(), Field::create_field<TYPE_BIGINT>(999)}));
    serialized->insert(
            Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_BIGINT>(1000)}));

    state.deserialize_and_merge(*serialized, 0);
    EXPECT_EQ(state.column_data->size(), 1);
    EXPECT_EQ(state.column_data->allocated_bytes(), 128);

    state.deserialize_and_merge(*serialized, 1);
    ASSERT_EQ(state.column_data->size(), 508);
    EXPECT_EQ(state.nested_column->get_data().allocated_bytes(), 4096);
    EXPECT_EQ(state.null_map->allocated_bytes(), 1024);

    state.deserialize_and_merge(*serialized, 2);
    state.deserialize_and_merge(*serialized, 3);

    auto expected = make_nullable(types[0])->create_column();
    expected->insert(Field::create_field<TYPE_BIGINT>(7));
    for (size_t i = 0; i < 507; ++i) {
        expected->insert(i % 7 == 0
                                 ? Field()
                                 : Field::create_field<TYPE_BIGINT>(static_cast<Int64>(100 + i)));
    }
    expected->insert(Field());
    expected->insert(Field::create_field<TYPE_BIGINT>(999));
    expected->insert(Field::create_field<TYPE_BIGINT>(1000));
    EXPECT_TRUE(ColumnHelper::column_equal(std::move(state.column_data), std::move(expected)));
}

TEST_F(AggregateFunctionArrayAggTest, deserialize_and_merge_into_nonempty_string_state_with_nulls) {
    const DataTypes types {std::make_shared<DataTypeString>()};
    AggregateFunctionArrayAggData<TYPE_STRING> state(types);
    auto nullable_input = make_nullable(types[0])->create_column();
    nullable_input->insert(Field::create_field<TYPE_STRING>(String("init")));
    state.add(*nullable_input, 0);

    auto array_type = std::make_shared<DataTypeArray>(make_nullable(types[0]));
    auto serialized = array_type->create_column();
    serialized->insert(Field::create_field<TYPE_ARRAY>(Array {}));
    Array batch1;
    batch1.reserve(129);
    for (size_t i = 0; i < 129; ++i) {
        if (i % 5 == 0) {
            batch1.emplace_back(Field());
        } else {
            batch1.emplace_back(Field::create_field<TYPE_STRING>(
                    i % 3 == 0 ? String("") : String("v" + std::to_string(i))));
        }
    }
    serialized->insert(Field::create_field<TYPE_ARRAY>(std::move(batch1)));
    serialized->insert(Field::create_field<TYPE_ARRAY>(
            Array {Field(), Field::create_field<TYPE_STRING>(String("")),
                   Field::create_field<TYPE_STRING>(String("tail"))}));
    serialized->insert(Field::create_field<TYPE_ARRAY>(
            Array {Field::create_field<TYPE_STRING>(String("one"))}));

    state.deserialize_and_merge(*serialized, 0);
    EXPECT_EQ(state.column_data->size(), 1);
    state.deserialize_and_merge(*serialized, 1);
    state.deserialize_and_merge(*serialized, 2);
    state.deserialize_and_merge(*serialized, 3);

    auto expected = make_nullable(types[0])->create_column();
    expected->insert(Field::create_field<TYPE_STRING>(String("init")));
    for (size_t i = 0; i < 129; ++i) {
        if (i % 5 == 0) {
            expected->insert(Field());
        } else {
            expected->insert(Field::create_field<TYPE_STRING>(
                    i % 3 == 0 ? String("") : String("v" + std::to_string(i))));
        }
    }
    expected->insert(Field());
    expected->insert(Field::create_field<TYPE_STRING>(String("")));
    expected->insert(Field::create_field<TYPE_STRING>(String("tail")));
    expected->insert(Field::create_field<TYPE_STRING>(String("one")));
    EXPECT_TRUE(ColumnHelper::column_equal(std::move(state.column_data), std::move(expected)));
}

TEST_F(AggregateFunctionArrayAggTest,
       string_binary_write_read_round_trip_keeps_empty_chars_unallocated) {
    const DataTypes types {std::make_shared<DataTypeString>()};
    auto nullable_input = make_nullable(types[0])->create_column();
    nullable_input->insert(Field::create_field<TYPE_STRING>(String("")));
    nullable_input->insert_default();

    AggregateFunctionArrayAggData<TYPE_STRING> empty_src(types);
    auto expected = make_nullable(types[0])->create_column();
    for (size_t i = 0; i < 128; ++i) {
        const size_t row = (i % 4 == 0) ? 1 : 0;
        empty_src.add(*nullable_input, row);
        expected->insert_from(*nullable_input, row);
    }

    auto serialized = ColumnString::create();
    BufferWritable writer(*serialized);
    empty_src.write(writer);
    writer.commit();

    BufferReadable reader(serialized->get_data_at(0));
    AggregateFunctionArrayAggData<TYPE_STRING> restored(types);
    restored.read(reader);
    ASSERT_EQ(restored.column_data->size(), 128);
    EXPECT_EQ(restored.nested_column->get_chars().allocated_bytes(), 0);
    EXPECT_EQ(restored.nested_column->get_offsets().allocated_bytes(), 1024);
    EXPECT_TRUE(ColumnHelper::column_equal(std::move(restored.column_data), std::move(expected)));
}

TEST_F(AggregateFunctionArrayAggTest, string_binary_write_read_round_trip_preserves_values) {
    const DataTypes types {std::make_shared<DataTypeString>()};
    auto mixed_input = make_nullable(types[0])->create_column();
    mixed_input->insert(Field::create_field<TYPE_STRING>(String("alpha")));
    mixed_input->insert_default();
    mixed_input->insert(Field::create_field<TYPE_STRING>(String("")));
    mixed_input->insert(Field::create_field<TYPE_STRING>(String("beta")));
    AggregateFunctionArrayAggData<TYPE_STRING> mixed_src(types);
    for (size_t i = 0; i < mixed_input->size(); ++i) {
        mixed_src.add(*mixed_input, i);
    }

    auto serialized = ColumnString::create();
    BufferWritable writer(*serialized);
    mixed_src.write(writer);
    writer.commit();

    BufferReadable reader(serialized->get_data_at(0));
    AggregateFunctionArrayAggData<TYPE_STRING> restored(types);
    restored.read(reader);
    EXPECT_TRUE(
            ColumnHelper::column_equal(std::move(restored.column_data), std::move(mixed_input)));
}

TEST_F(AggregateFunctionArrayAggTest, numeric_reset_preserves_small_capacity) {
    const DataTypes types {std::make_shared<DataTypeInt64>()};
    AggregateFunctionArrayAggData<TYPE_BIGINT> state(types);
    auto input = make_nullable(types[0])->create_column();
    input->insert(Field::create_field<TYPE_BIGINT>(7));
    input->insert_default();
    input->insert(Field::create_field<TYPE_BIGINT>(42));

    state.add(*input, 0);
    ASSERT_EQ(state.column_data->allocated_bytes(), 128);
    state.reset();
    EXPECT_EQ(state.column_data->size(), 0);
    EXPECT_EQ(state.column_data->allocated_bytes(), 128);

    state.add(*input, 1);
    state.add(*input, 2);
    ASSERT_EQ(state.column_data->size(), 2);
    EXPECT_EQ(state.column_data->allocated_bytes(), 128);
    EXPECT_TRUE(state.column_data->is_null_at(0));
    EXPECT_FALSE(state.column_data->is_null_at(1));
    EXPECT_EQ(state.nested_column->get_data()[1], 42);
}

TEST_F(AggregateFunctionArrayAggTest, uuid_reset_preserves_small_capacity) {
    const DataTypes types {make_nullable(std::make_shared<DataTypeUUID>())};
    AggregateFunctionArrayAggData<TYPE_UUID> state(types);
    auto input = types[0]->create_column();
    input->insert_default();
    state.add(*input, 0);
    ASSERT_LE(state.column_data->allocated_bytes(), 128);
    state.reset();
    state.add(*input, 0);
    ASSERT_EQ(state.column_data->size(), 1);
    EXPECT_TRUE(state.column_data->is_null_at(0));
    EXPECT_LE(state.column_data->allocated_bytes(), 128);
}

TEST_F(AggregateFunctionArrayAggTest, string_reset_then_merge_129_empty_strings_keeps_bucket) {
    const DataTypes types {std::make_shared<DataTypeString>()};
    AggregateFunctionArrayAggData<TYPE_STRING> state(types);
    auto input = make_nullable(types[0])->create_column();
    input->insert(Field::create_field<TYPE_STRING>(String("")));
    state.add(*input, 0);
    state.reset();
    EXPECT_EQ(state.column_data->size(), 0);
    EXPECT_EQ(state.nested_column->get_chars().allocated_bytes(), 0);

    AggregateFunctionArrayAggData<TYPE_STRING> rhs_129(types);
    for (size_t i = 0; i < 129; ++i) {
        rhs_129.add(*input, 0);
    }
    state.merge(rhs_129);
    EXPECT_EQ(state.column_data->size(), 129);
    EXPECT_EQ(state.nested_column->get_chars().allocated_bytes(), 0);
    EXPECT_EQ(state.nested_column->get_offsets().allocated_bytes(), 1024);
}

TEST_F(AggregateFunctionArrayAggTest, one_row_uses_small_nullable_capacity) {
    const DataTypes types {std::make_shared<DataTypeInt64>()};
    AggregateFunctionArrayAggData<TYPE_BIGINT> state(types);
    auto input = make_nullable(types[0])->create_column();
    input->insert(Field::create_field<TYPE_BIGINT>(7));
    state.add(*input, 0);
    EXPECT_EQ(state.column_data->size(), 1);
    EXPECT_EQ(state.column_data->allocated_bytes(), 128);
}

TEST_F(AggregateFunctionArrayAggTest, null_uuid_uses_small_nullable_capacity) {
    const DataTypes types {make_nullable(std::make_shared<DataTypeUUID>())};
    AggregateFunctionArrayAggData<TYPE_UUID> state(types);
    auto input = types[0]->create_column();
    input->insert_default();
    state.add(*input, 0);
    ASSERT_EQ(state.column_data->size(), 1);
    EXPECT_TRUE(state.column_data->is_null_at(0));
    EXPECT_LE(state.column_data->allocated_bytes(), 128);
}

TEST_F(AggregateFunctionArrayAggTest, short_string_uses_small_nullable_capacity) {
    const DataTypes types {std::make_shared<DataTypeString>()};
    AggregateFunctionArrayAggData<TYPE_STRING> state(types);
    auto input = make_nullable(types[0])->create_column();
    input->insert(Field::create_field<TYPE_STRING>(String("x")));
    state.add(*input, 0);
    EXPECT_EQ(state.column_data->size(), 1);
    EXPECT_LE(state.column_data->allocated_bytes(), 192);
}

TEST_F(AggregateFunctionArrayAggTest, deserialize_and_merge_one_row_uses_small_capacity) {
    const DataTypes types {std::make_shared<DataTypeInt64>()};
    AggregateFunctionArrayAggData<TYPE_BIGINT> state(types);
    auto array_type = std::make_shared<DataTypeArray>(make_nullable(types[0]));
    auto input = array_type->create_column();
    input->insert(Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_BIGINT>(7)}));
    state.deserialize_and_merge(*input, 0);
    EXPECT_EQ(state.column_data->size(), 1);
    EXPECT_LE(state.column_data->allocated_bytes(), 128);
}

TEST_F(AggregateFunctionArrayAggTest, factory_fallback_uuid_uses_small_capacity) {
    const DataTypes types {make_nullable(std::make_shared<DataTypeUUID>())};
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "array_agg", types, nullptr, false, BeExecVersionManager::get_newest_version());
    using Function = AggregateFunctionArrayAgg<AggregateFunctionArrayAggData<INVALID_TYPE>>;
    ASSERT_NE(dynamic_cast<Function*>(function.get()), nullptr);
    auto input = types[0]->create_column();
    input->insert_default();
    AggregateFunctionArrayAggData<INVALID_TYPE> state(types);
    state.add(*input, 0);
    ASSERT_EQ(state.column_data->size(), 1);
    EXPECT_TRUE(state.column_data->is_null_at(0));
    EXPECT_LE(state.column_data->allocated_bytes(), 128);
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
} // namespace doris
