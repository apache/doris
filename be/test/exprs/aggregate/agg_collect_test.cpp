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
#include <utility>

#include "agent/be_exec_version_manager.h"
#include "common/logging.h"
#include "core/arena.h"
#include "core/assert_cast.h"
#include "core/column/column_array.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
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
#include "exprs/aggregate/aggregate_function_collect.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "gtest/gtest_pred_impl.h"
#include "testutil/column_helper.h"

namespace doris {
class IColumn;
} // namespace doris

namespace doris {

void register_aggregate_function_collect_list(AggregateFunctionSimpleFactory& factory);

class VAggCollectTest : public testing::Test {
public:
    void SetUp() override {
        AggregateFunctionSimpleFactory factory = AggregateFunctionSimpleFactory::instance();
        register_aggregate_function_collect_list(factory);
    }

    void TearDown() override {}

    bool is_distinct(const std::string& fn_name) { return fn_name == "collect_set"; }

    template <typename DataType>
    void agg_collect_add_elements(AggregateFunctionPtr agg_function, AggregateDataPtr place,
                                  size_t input_nums, bool support_complex = false) {
        using FieldType = typename DataType::FieldType;
        MutableColumnPtr input_col;
        if (support_complex) {
            auto type =
                    std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataType>()));
            input_col = type->create_column();
        } else {
            auto type = std::make_shared<DataType>();
            input_col = type->create_column();
        }
        for (size_t i = 0; i < input_nums; ++i) {
            for (size_t j = 0; j < _repeated_times; ++j) {
                if (support_complex) {
                    if constexpr (std::is_same_v<DataType, DataTypeString>) {
                        Array vec1 = {Field::create_field<TYPE_STRING>(
                                              String("item0" + std::to_string(i))),
                                      Field::create_field<TYPE_STRING>(
                                              String("item1" + std::to_string(i)))};
                        input_col->insert(Field::create_field<TYPE_ARRAY>(vec1));
                    } else {
                        input_col->insert_default();
                    }
                    continue;
                }
                if constexpr (std::is_same_v<DataType, DataTypeString>) {
                    auto item = std::string("item") + std::to_string(i);
                    input_col->insert_data(item.c_str(), item.size());
                } else if constexpr (std::is_same_v<DataType, DataTypeDateV2>) {
                    auto item = static_cast<uint32_t>(i);
                    input_col->insert_data(reinterpret_cast<const char*>(&item), 0);
                } else if constexpr (std::is_same_v<DataType, DataTypeDateTimeV2>) {
                    auto item = static_cast<uint64_t>(i);
                    input_col->insert_data(reinterpret_cast<const char*>(&item), 0);
                } else {
                    auto item = FieldType(static_cast<uint64_t>(i));
                    input_col->insert_data(reinterpret_cast<const char*>(&item), 0);
                }
            }
        }
        EXPECT_EQ(input_col->size(), input_nums * _repeated_times);

        const IColumn* column[1] = {input_col.get()};
        for (int i = 0; i < input_col->size(); i++) {
            agg_function->add(place, column, i, _agg_arena_pool);
        }
    }

    template <typename DataType>
    void test_agg_collect(const std::string& fn_name, size_t input_nums = 0,
                          bool support_complex = false) {
        DataTypes data_types = {(DataTypePtr)std::make_shared<DataType>()};
        if (support_complex) {
            data_types = {
                    (DataTypePtr)std::make_shared<DataTypeArray>(make_nullable(data_types[0]))};
        }
        LOG(INFO) << "test_agg_collect for " << fn_name << "(" << data_types[0]->get_name() << ")";
        AggregateFunctionSimpleFactory factory = AggregateFunctionSimpleFactory::instance();
        auto agg_function = factory.get(fn_name, data_types, nullptr, false, -1);
        EXPECT_NE(agg_function, nullptr);

        std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
        AggregateDataPtr place = memory.get();
        agg_function->create(place);

        agg_collect_add_elements<DataType>(agg_function, place, input_nums, support_complex);

        ColumnString buf;
        VectorBufferWriter buf_writer(buf);
        agg_function->serialize(place, buf_writer);
        buf_writer.commit();
        VectorBufferReader buf_reader(buf.get_data_at(0));
        agg_function->deserialize(place, buf_reader, _agg_arena_pool);

        std::unique_ptr<char[]> memory2(new char[agg_function->size_of_data()]);
        AggregateDataPtr place2 = memory2.get();
        agg_function->create(place2);

        agg_collect_add_elements<DataType>(agg_function, place2, input_nums, support_complex);

        agg_function->merge(place, place2, _agg_arena_pool);
        auto column_result =
                ColumnArray::create(std::move(make_nullable(data_types[0]->create_column())));
        agg_function->insert_result_into(place, column_result->assert_mutable_ref());
        EXPECT_EQ(column_result->size(), 1);
        EXPECT_EQ(column_result->get_offsets()[0],
                  is_distinct(fn_name) ? input_nums : 2 * input_nums * _repeated_times);

        auto column_result2 =
                ColumnArray::create(std::move(make_nullable(data_types[0]->create_column())));
        agg_function->insert_result_into(place2, column_result2->assert_mutable_ref());
        EXPECT_EQ(column_result2->size(), 1);
        EXPECT_EQ(column_result2->get_offsets()[0],
                  is_distinct(fn_name) ? input_nums : input_nums * _repeated_times);

        agg_function->destroy(place);
        agg_function->destroy(place2);
    }

private:
    const size_t _repeated_times = 2;
    Arena _agg_arena_pool;
};

TEST_F(VAggCollectTest, test_empty) {
    test_agg_collect<DataTypeInt8>("collect_list");
    test_agg_collect<DataTypeInt8>("collect_set");
    test_agg_collect<DataTypeInt16>("collect_list");
    test_agg_collect<DataTypeInt16>("collect_set");
    test_agg_collect<DataTypeInt32>("collect_list");
    test_agg_collect<DataTypeInt32>("collect_set");
    test_agg_collect<DataTypeInt64>("collect_list");
    test_agg_collect<DataTypeInt64>("collect_set");
    test_agg_collect<DataTypeInt128>("collect_list");
    test_agg_collect<DataTypeInt128>("collect_set");

    test_agg_collect<DataTypeDecimalV2>("collect_list");
    test_agg_collect<DataTypeDecimalV2>("collect_set");

    test_agg_collect<DataTypeDateV2>("collect_list");
    test_agg_collect<DataTypeDateV2>("collect_set");

    test_agg_collect<DataTypeString>("collect_list");
    test_agg_collect<DataTypeString>("collect_set");
}

TEST_F(VAggCollectTest, test_with_data) {
    test_agg_collect<DataTypeInt32>("collect_list", 7);
    test_agg_collect<DataTypeInt32>("collect_set", 9);
    test_agg_collect<DataTypeInt128>("collect_list", 20);
    test_agg_collect<DataTypeInt128>("collect_set", 30);

    test_agg_collect<DataTypeDecimalV2>("collect_list", 10);
    test_agg_collect<DataTypeDecimalV2>("collect_set", 11);

    test_agg_collect<DataTypeDateTimeV2>("collect_list", 5);
    test_agg_collect<DataTypeDateTimeV2>("collect_set", 6);

    test_agg_collect<DataTypeString>("collect_list", 10);
    test_agg_collect<DataTypeString>("collect_set", 5);
}

TEST_F(VAggCollectTest, test_complex_data_type) {
    test_agg_collect<DataTypeInt8>("collect_list", 7, true);
    test_agg_collect<DataTypeInt128>("array_agg", 9, true);

    test_agg_collect<DataTypeDateTimeV2>("collect_list", 5, true);
    test_agg_collect<DataTypeDateTimeV2>("array_agg", 6, true);

    test_agg_collect<DataTypeString>("collect_list", 10, true);
    test_agg_collect<DataTypeString>("array_agg", 5, true);
}

TEST_F(VAggCollectTest, test_merge_preserve_initialized_max_size) {
    {
        const DataTypes argument_types {std::make_shared<DataTypeInt32>()};
        AggregateFunctionCollectListData<TYPE_INT, true> lhs(argument_types);
        AggregateFunctionCollectListData<TYPE_INT, true> rhs(argument_types);
        lhs.max_size = 2;
        lhs.data.push_back(1);
        lhs.data.push_back(2);
        rhs.data.push_back(3);
        rhs.data.push_back(4);

        lhs.merge(rhs);

        EXPECT_EQ(lhs.max_size, 2);
        EXPECT_EQ(lhs.size(), 2);
    }

    {
        const DataTypes argument_types {std::make_shared<DataTypeString>()};
        AggregateFunctionCollectSetData<TYPE_STRING, true> lhs(argument_types);
        AggregateFunctionCollectSetData<TYPE_STRING, true> rhs(argument_types);
        lhs.max_size = 1;
        lhs.data_set.insert(StringRef("lhs", sizeof("lhs") - 1));
        rhs.data_set.insert(StringRef("rhs", sizeof("rhs") - 1));
        Arena arena;

        lhs.merge(rhs, arena);

        EXPECT_EQ(lhs.max_size, 1);
        EXPECT_EQ(lhs.size(), 1);
    }

    {
        const DataTypes argument_types {std::make_shared<DataTypeString>()};
        AggregateFunctionCollectListData<TYPE_STRING, true> lhs(argument_types);
        AggregateFunctionCollectListData<TYPE_STRING, true> rhs(argument_types);
        lhs.max_size = 1;
        lhs.data->insert_data("lhs", sizeof("lhs") - 1);
        rhs.data->insert_data("rhs", sizeof("rhs") - 1);

        lhs.merge(rhs);

        EXPECT_EQ(lhs.max_size, 1);
        EXPECT_EQ(lhs.size(), 1);
    }

    {
        const DataTypePtr nested_type = std::make_shared<DataTypeInt32>();
        const DataTypes argument_types {
                std::make_shared<DataTypeArray>(make_nullable(nested_type))};
        AggregateFunctionCollectListData<TYPE_ARRAY, true> lhs(argument_types);
        AggregateFunctionCollectListData<TYPE_ARRAY, true> rhs(argument_types);
        lhs.max_size = 1;
        lhs.column_data->insert_default();
        rhs.column_data->insert_default();

        lhs.merge(rhs);

        EXPECT_EQ(lhs.max_size, 1);
        EXPECT_EQ(lhs.size(), 1);
    }
}

TEST_F(VAggCollectTest, one_element_numeric_collect_list_uses_small_capacity) {
    const DataTypes argument_types {std::make_shared<DataTypeInt64>()};
    AggregateFunctionCollectListData<TYPE_BIGINT, true> state(argument_types);
    ColumnInt64 input;
    input.insert_value(7);

    state.add(input, 0);

    EXPECT_EQ(state.size(), 1);
    EXPECT_EQ(state.data.allocated_bytes(), 64);
}

TEST_F(VAggCollectTest, decimal256_collect_list_growth_matches_power_of_two_buckets) {
    const DataTypes types {std::make_shared<DataTypeDecimal256>(76, 0)};
    AggregateFunctionCollectListData<TYPE_DECIMAL256, false> state(types);
    auto input = types[0]->create_column();
    input->insert_default();

    for (size_t row = 1; row <= 127; ++row) {
        state.add(*input, 0);
        if (row == 1) {
            EXPECT_EQ(state.data.allocated_bytes(), 128);
        } else if (row == 95 || row == 100 || row == 126) {
            EXPECT_EQ(state.data.allocated_bytes(), 4096) << row;
        } else if (row == 127) {
            EXPECT_EQ(state.data.allocated_bytes(), 8192);
        }
    }
    EXPECT_EQ(state.size(), 127);
}

TEST_F(VAggCollectTest, numeric_collect_list_live_merge_does_not_skip_capacity_bucket) {
    const DataTypes int_types {std::make_shared<DataTypeInt64>()};
    AggregateFunctionCollectListData<TYPE_BIGINT, false> lhs(int_types);
    AggregateFunctionCollectListData<TYPE_BIGINT, false> rhs(int_types);
    ColumnInt64 input;
    for (size_t row = 0; row < 260; ++row) {
        input.insert_value(static_cast<Int64>(row));
    }
    for (size_t row = 0; row < 130; ++row) {
        lhs.add(input, row);
        rhs.add(input, row + 130);
    }
    EXPECT_EQ(lhs.data.allocated_bytes(), 2048);
    lhs.merge(rhs);
    ASSERT_EQ(lhs.size(), 260);
    EXPECT_EQ(lhs.data.allocated_bytes(), 4096);
    for (size_t row = 0; row < 260; ++row) {
        EXPECT_EQ(lhs.data[row], static_cast<Int64>(row));
    }

    const DataTypes decimal_types {std::make_shared<DataTypeDecimal256>(76, 0)};
    AggregateFunctionCollectListData<TYPE_DECIMAL256, false> decimal_lhs(decimal_types);
    AggregateFunctionCollectListData<TYPE_DECIMAL256, false> decimal_rhs(decimal_types);
    auto decimal_input = decimal_types[0]->create_column();
    decimal_input->insert_default();
    for (size_t row = 0; row < 34; ++row) {
        decimal_lhs.add(*decimal_input, 0);
        decimal_rhs.add(*decimal_input, 0);
    }
    EXPECT_EQ(decimal_lhs.data.allocated_bytes(), 2048);
    decimal_lhs.merge(decimal_rhs);
    EXPECT_EQ(decimal_lhs.size(), 68);
    EXPECT_EQ(decimal_lhs.data.allocated_bytes(), 4096);
}

TEST_F(VAggCollectTest, numeric_collect_list_limited_merge_exact_fill) {
    const DataTypes int_types {std::make_shared<DataTypeInt64>()};
    ColumnInt64 input;
    for (size_t row = 0; row < 260; ++row) {
        input.insert_value(static_cast<Int64>(row));
    }

    AggregateFunctionCollectListData<TYPE_BIGINT, true> lhs(int_types);
    AggregateFunctionCollectListData<TYPE_BIGINT, true> rhs(int_types);
    lhs.max_size = 260;
    rhs.max_size = 260;
    for (size_t row = 0; row < 100; ++row) {
        lhs.add(input, row);
    }
    for (size_t row = 100; row < 260; ++row) {
        rhs.add(input, row);
    }
    lhs.merge(rhs);
    ASSERT_EQ(lhs.size(), 260);
    EXPECT_EQ(lhs.data.allocated_bytes(), 4096);
    for (size_t row = 0; row < 260; ++row) {
        EXPECT_EQ(lhs.data[row], static_cast<Int64>(row));
    }
}

TEST_F(VAggCollectTest, numeric_collect_list_limited_merge_truncates_and_propagates_limit) {
    const DataTypes int_types {std::make_shared<DataTypeInt64>()};
    ColumnInt64 input;
    for (size_t row = 0; row < 401; ++row) {
        input.insert_value(static_cast<Int64>(row));
    }

    AggregateFunctionCollectListData<TYPE_BIGINT, true> lhs(int_types);
    AggregateFunctionCollectListData<TYPE_BIGINT, true> rhs(int_types);
    lhs.max_size = 260;
    rhs.max_size = 260;
    lhs.add(input, 0);
    ASSERT_EQ(lhs.data.allocated_bytes(), 64);
    for (size_t row = 1; row < 401; ++row) {
        rhs.add(input, row);
    }
    lhs.merge(rhs);
    ASSERT_EQ(lhs.size(), 260);
    EXPECT_EQ(lhs.data.allocated_bytes(), 4096);
    for (size_t row = 0; row < 260; ++row) {
        EXPECT_EQ(lhs.data[row], static_cast<Int64>(row));
    }
    lhs.merge(rhs);
    EXPECT_EQ(lhs.size(), 260);

    AggregateFunctionCollectListData<TYPE_BIGINT, true> empty_lhs(int_types);
    AggregateFunctionCollectListData<TYPE_BIGINT, true> small_rhs(int_types);
    small_rhs.max_size = 5;
    for (size_t row = 0; row < 8; ++row) {
        small_rhs.add(input, row);
    }
    empty_lhs.merge(small_rhs);
    EXPECT_EQ(empty_lhs.max_size, 5);
    ASSERT_EQ(empty_lhs.size(), 5);
    EXPECT_EQ(empty_lhs.data.allocated_bytes(), 128);
    EXPECT_EQ(empty_lhs.data[4], 4);
}

TEST_F(VAggCollectTest, numeric_collect_list_limited_merge_zero_limit_and_decimal256) {
    const DataTypes int_types {std::make_shared<DataTypeInt64>()};
    ColumnInt64 input;
    for (size_t row = 0; row < 3; ++row) {
        input.insert_value(static_cast<Int64>(row));
    }
    AggregateFunctionCollectListData<TYPE_BIGINT, true> zero_lhs(int_types);
    AggregateFunctionCollectListData<TYPE_BIGINT, true> zero_rhs(int_types);
    zero_lhs.max_size = 0;
    zero_rhs.max_size = 0;
    for (size_t row = 0; row < 3; ++row) {
        zero_rhs.add(input, row);
    }
    zero_lhs.merge(zero_rhs);
    EXPECT_EQ(zero_lhs.size(), 0);
    EXPECT_EQ(zero_lhs.data.allocated_bytes(), 0);

    const DataTypes decimal_types {std::make_shared<DataTypeDecimal256>(76, 0)};
    AggregateFunctionCollectListData<TYPE_DECIMAL256, true> lhs(decimal_types);
    AggregateFunctionCollectListData<TYPE_DECIMAL256, true> rhs(decimal_types);
    lhs.max_size = 68;
    rhs.max_size = 68;
    auto decimal_input = decimal_types[0]->create_column();
    decimal_input->insert_default();
    for (size_t row = 0; row < 34; ++row) {
        lhs.add(*decimal_input, 0);
    }
    for (size_t row = 0; row < 50; ++row) {
        rhs.add(*decimal_input, 0);
    }
    lhs.merge(rhs);
    EXPECT_EQ(lhs.size(), 68);
    EXPECT_EQ(lhs.data.allocated_bytes(), 4096);
}

TEST_F(VAggCollectTest, first_merge_of_empty_strings_does_not_allocate_chars) {
    const DataTypes types {std::make_shared<DataTypeString>()};
    AggregateFunctionCollectListData<TYPE_STRING, false> rhs(types);
    for (size_t i = 0; i < 128; ++i) {
        rhs.data->insert_data("", 0);
    }
    AggregateFunctionCollectListData<TYPE_STRING, false> merged(types);
    merged.merge(rhs);
    const auto& strings = assert_cast<const ColumnString&>(*merged.data);
    EXPECT_EQ(strings.size(), 128);
    EXPECT_EQ(strings.get_chars().allocated_bytes(), 0);
    EXPECT_EQ(strings.get_offsets().allocated_bytes(), 1024);

    AggregateFunctionCollectListData<TYPE_STRING, false> rhs_129(types);
    auto empty_input = types[0]->create_column();
    empty_input->insert_data("", 0);
    for (size_t i = 0; i < 129; ++i) {
        rhs_129.add(*empty_input, 0);
    }
    AggregateFunctionCollectListData<TYPE_STRING, false> merged_129(types);
    merged_129.merge(rhs_129);
    const auto& strings_129 = assert_cast<const ColumnString&>(*merged_129.data);
    EXPECT_EQ(strings_129.size(), 129);
    EXPECT_EQ(strings_129.get_chars().allocated_bytes(), 0);
    EXPECT_EQ(strings_129.get_offsets().allocated_bytes(), 1024);

    AggregateFunctionCollectListData<TYPE_STRING, true> limited_lhs(types);
    AggregateFunctionCollectListData<TYPE_STRING, true> limited_rhs(types);
    limited_lhs.max_size = 3;
    limited_rhs.max_size = 3;
    auto str_input = types[0]->create_column();
    str_input->insert_data("a", 1);
    str_input->insert_data("bb", 2);
    str_input->insert_data("ccc", 3);
    str_input->insert_data("dddd", 4);
    limited_lhs.add(*str_input, 0);
    limited_lhs.reset();
    limited_lhs.max_size = 3;
    limited_lhs.add(*str_input, 0);
    for (size_t i = 1; i < 4; ++i) {
        limited_rhs.add(*str_input, i);
    }
    limited_lhs.merge(limited_rhs);
    const auto& limited_strings = assert_cast<const ColumnString&>(*limited_lhs.data);
    ASSERT_EQ(limited_strings.size(), 3);
    EXPECT_EQ(limited_strings.get_data_at(0).to_string(), "a");
    EXPECT_EQ(limited_strings.get_data_at(1).to_string(), "bb");
    EXPECT_EQ(limited_strings.get_data_at(2).to_string(), "ccc");
}

TEST_F(VAggCollectTest, short_string_and_complex_collect_list_preserve_values) {
    const DataTypes string_types {std::make_shared<DataTypeString>()};
    AggregateFunctionCollectListData<TYPE_STRING, false> string_state(string_types);
    auto string_input = string_types[0]->create_column();
    string_input->insert_data("x", 1);
    string_state.add(*string_input, 0);
    EXPECT_LE(string_state.data->allocated_bytes(), 128);

    const DataTypes array_types {
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt64>()))};
    AggregateFunctionCollectListData<INVALID_TYPE, false> array_state(array_types);
    auto array_input = array_types[0]->create_column();
    array_input->insert(
            Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_BIGINT>(7)}));
    array_state.add(*array_input, 0);
    EXPECT_TRUE(
            ColumnHelper::column_equal(std::move(array_state.column_data), std::move(array_input)));
}

TEST_F(VAggCollectTest, uuid_collect_list_uses_small_column_capacity) {
    const DataTypes types {std::make_shared<DataTypeUUID>()};
    AggregateFunctionCollectListData<TYPE_UUID, false> state(types);
    auto input = types[0]->create_column();
    input->insert_default();
    state.add(*input, 0);
    EXPECT_EQ(state.size(), 1);
    EXPECT_LE(state.column_data->allocated_bytes(), 64);

    state.reset();
    state.add(*input, 0);
    EXPECT_EQ(state.size(), 1);
    EXPECT_LE(state.column_data->allocated_bytes(), 64);

    AggregateFunctionCollectListData<TYPE_UUID, false> merged(types);
    merged.merge(state);
    EXPECT_EQ(merged.size(), 1);
    EXPECT_LE(merged.column_data->allocated_bytes(), 64);
}

TEST_F(VAggCollectTest, factory_fallback_tag_does_not_reserve_empty_complex_children) {
    const DataTypes fields(128, make_nullable(std::make_shared<DataTypeInt64>()));
    const auto array_type = std::make_shared<DataTypeArray>(
            make_nullable(std::make_shared<DataTypeStruct>(fields)));
    const DataTypes types {array_type};
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "collect_list", types, nullptr, false, BeExecVersionManager::get_newest_version());
    using Function =
            AggregateFunctionCollect<AggregateFunctionCollectListData<INVALID_TYPE, false>, false>;
    ASSERT_NE(dynamic_cast<Function*>(function.get()), nullptr);
    auto input = array_type->create_column();
    input->insert(Field::create_field<TYPE_ARRAY>(Array {}));

    AggregateFunctionCollectListData<INVALID_TYPE, false> state(types);
    state.add(*input, 0);
    const auto& array = assert_cast<const ColumnArray&>(*state.column_data);
    EXPECT_EQ(array.get_data().allocated_bytes(), 0);

    AggregateFunctionCollectListData<INVALID_TYPE, false> merged(types);
    merged.merge(state);
    const auto& merged_array = assert_cast<const ColumnArray&>(*merged.column_data);
    EXPECT_EQ(merged_array.get_data().allocated_bytes(), 0);
    EXPECT_EQ(merged.size(), 1);
}

struct AggregateFunctionCollectTest : public AggregateFunctiontest {};

TEST_F(AggregateFunctionCollectTest, test_collect_list_aint64) {
    create_agg("collect_list", false, {std::make_shared<DataTypeInt64>()},
               std::make_shared<DataTypeInt64>());

    auto data_type = std::make_shared<DataTypeInt64>();
    auto array_data_type = std::make_shared<DataTypeArray>(make_nullable(data_type));

    auto off_column = ColumnOffset64::create();
    auto data_column = ColumnInt64::create();
    std::vector<ColumnArray::Offset64> offs = {0, 3};
    std::vector<int64_t> vals = {1, 2, 3};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    for (auto& v : vals) {
        data_column->insert_data((const char*)(&v), 0);
    }
    auto array_column =
            ColumnArray::create(make_nullable(data_column->clone()), std::move(off_column));

    execute(Block({ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3})}),
            ColumnWithTypeAndName(std::move(array_column), array_data_type, "column"));
}

TEST_F(AggregateFunctionCollectTest, test_collect_list_aint64_with_max_size) {
    create_agg("collect_list", false,
               {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt32>()},
               std::make_shared<DataTypeInt64>());

    auto data_type = std::make_shared<DataTypeInt64>();
    auto array_data_type = std::make_shared<DataTypeArray>(make_nullable(data_type));

    auto off_column = ColumnOffset64::create();
    auto data_column = ColumnInt64::create();
    std::vector<ColumnArray::Offset64> offs = {0, 3};
    std::vector<int64_t> vals = {1, 2, 3};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    for (auto& v : vals) {
        data_column->insert_data((const char*)(&v), 0);
    }
    auto array_column =
            ColumnArray::create(make_nullable(data_column->clone()), std::move(off_column));

    execute(Block({ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3, 4}),
                   ColumnHelper::create_column_with_name<DataTypeInt32>({3, 3, 3, 3})}),
            ColumnWithTypeAndName(std::move(array_column), array_data_type, "column"));
}

TEST_F(AggregateFunctionCollectTest, test_collect_set_aint64) {
    create_agg("collect_set", false, {std::make_shared<DataTypeInt64>()},
               std::make_shared<DataTypeInt64>());

    auto data_type = std::make_shared<DataTypeInt64>();
    auto array_data_type = std::make_shared<DataTypeArray>(make_nullable(data_type));

    auto off_column = ColumnOffset64::create();
    auto data_column = ColumnInt64::create();
    std::vector<ColumnArray::Offset64> offs = {0, 3};
    std::vector<int64_t> vals = {2, 1, 3};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    for (auto& v : vals) {
        data_column->insert_data((const char*)(&v), 0);
    }
    auto array_column =
            ColumnArray::create(make_nullable(data_column->clone()), std::move(off_column));

    execute(Block({ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3})}),
            ColumnWithTypeAndName(std::move(array_column), array_data_type, "column"));
}

TEST_F(AggregateFunctionCollectTest, test_collect_set_aint64_with_max_size) {
    create_agg("collect_set", false,
               {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt32>()},
               std::make_shared<DataTypeInt64>());

    auto data_type = std::make_shared<DataTypeInt64>();
    auto array_data_type = std::make_shared<DataTypeArray>(make_nullable(data_type));

    auto off_column = ColumnOffset64::create();
    auto data_column = ColumnInt64::create();
    std::vector<ColumnArray::Offset64> offs = {0, 3};
    std::vector<int64_t> vals = {2, 1, 3};
    for (size_t i = 1; i < offs.size(); ++i) {
        off_column->insert_data((const char*)(&offs[i]), 0);
    }
    for (auto& v : vals) {
        data_column->insert_data((const char*)(&v), 0);
    }
    auto array_column =
            ColumnArray::create(make_nullable(data_column->clone()), std::move(off_column));

    execute(Block({ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3, 4, 3}),
                   ColumnHelper::create_column_with_name<DataTypeInt32>({3, 3, 3, 3, 3})}),
            ColumnWithTypeAndName(std::move(array_column), array_data_type, "column"));
}

} // namespace doris
