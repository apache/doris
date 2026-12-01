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

#include <glog/logging.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <cmath>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/exception.h"
#include "core/arena.h"
#include "core/column/column_decimal.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_number.h"
#include "core/value/decimalv2_value.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "gtest/gtest_pred_impl.h"

namespace doris {

void register_aggregate_function_linear_histogram(AggregateFunctionSimpleFactory& factory);

std::string s1 =
        "{\"num_buckets\":10,\"buckets\":["
        "{\"lower\":0.0,\"upper\":10.0,\"count\":20,\"acc_count\":20},"
        "{\"lower\":10.0,\"upper\":20.0,\"count\":20,\"acc_count\":40},"
        "{\"lower\":20.0,\"upper\":30.0,\"count\":20,\"acc_count\":60},"
        "{\"lower\":30.0,\"upper\":40.0,\"count\":20,\"acc_count\":80},"
        "{\"lower\":40.0,\"upper\":50.0,\"count\":20,\"acc_count\":100},"
        "{\"lower\":50.0,\"upper\":60.0,\"count\":20,\"acc_count\":120},"
        "{\"lower\":60.0,\"upper\":70.0,\"count\":20,\"acc_count\":140},"
        "{\"lower\":70.0,\"upper\":80.0,\"count\":20,\"acc_count\":160},"
        "{\"lower\":80.0,\"upper\":90.0,\"count\":20,\"acc_count\":180},"
        "{\"lower\":90.0,\"upper\":100.0,\"count\":20,\"acc_count\":200}"
        "]}";
std::string s2 =
        "{\"num_buckets\":10,\"buckets\":["
        "{\"lower\":0.0,\"upper\":10.0,\"count\":10,\"acc_count\":10},"
        "{\"lower\":10.0,\"upper\":20.0,\"count\":10,\"acc_count\":20},"
        "{\"lower\":20.0,\"upper\":30.0,\"count\":10,\"acc_count\":30},"
        "{\"lower\":30.0,\"upper\":40.0,\"count\":10,\"acc_count\":40},"
        "{\"lower\":40.0,\"upper\":50.0,\"count\":10,\"acc_count\":50},"
        "{\"lower\":50.0,\"upper\":60.0,\"count\":10,\"acc_count\":60},"
        "{\"lower\":60.0,\"upper\":70.0,\"count\":10,\"acc_count\":70},"
        "{\"lower\":70.0,\"upper\":80.0,\"count\":10,\"acc_count\":80},"
        "{\"lower\":80.0,\"upper\":90.0,\"count\":10,\"acc_count\":90},"
        "{\"lower\":90.0,\"upper\":100.0,\"count\":10,\"acc_count\":100}"
        "]}";
std::string s3 =
        "{\"num_buckets\":11,\"buckets\":["
        "{\"lower\":-5.0,\"upper\":5.0,\"count\":10,\"acc_count\":10},"
        "{\"lower\":5.0,\"upper\":15.0,\"count\":20,\"acc_count\":30},"
        "{\"lower\":15.0,\"upper\":25.0,\"count\":20,\"acc_count\":50},"
        "{\"lower\":25.0,\"upper\":35.0,\"count\":20,\"acc_count\":70},"
        "{\"lower\":35.0,\"upper\":45.0,\"count\":20,\"acc_count\":90},"
        "{\"lower\":45.0,\"upper\":55.0,\"count\":20,\"acc_count\":110},"
        "{\"lower\":55.0,\"upper\":65.0,\"count\":20,\"acc_count\":130},"
        "{\"lower\":65.0,\"upper\":75.0,\"count\":20,\"acc_count\":150},"
        "{\"lower\":75.0,\"upper\":85.0,\"count\":20,\"acc_count\":170},"
        "{\"lower\":85.0,\"upper\":95.0,\"count\":20,\"acc_count\":190},"
        "{\"lower\":95.0,\"upper\":105.0,\"count\":10,\"acc_count\":200}"
        "]}";
std::string s4 =
        "{\"num_buckets\":11,\"buckets\":["
        "{\"lower\":-5.0,\"upper\":5.0,\"count\":5,\"acc_count\":5},"
        "{\"lower\":5.0,\"upper\":15.0,\"count\":10,\"acc_count\":15},"
        "{\"lower\":15.0,\"upper\":25.0,\"count\":10,\"acc_count\":25},"
        "{\"lower\":25.0,\"upper\":35.0,\"count\":10,\"acc_count\":35},"
        "{\"lower\":35.0,\"upper\":45.0,\"count\":10,\"acc_count\":45},"
        "{\"lower\":45.0,\"upper\":55.0,\"count\":10,\"acc_count\":55},"
        "{\"lower\":55.0,\"upper\":65.0,\"count\":10,\"acc_count\":65},"
        "{\"lower\":65.0,\"upper\":75.0,\"count\":10,\"acc_count\":75},"
        "{\"lower\":75.0,\"upper\":85.0,\"count\":10,\"acc_count\":85},"
        "{\"lower\":85.0,\"upper\":95.0,\"count\":10,\"acc_count\":95},"
        "{\"lower\":95.0,\"upper\":105.0,\"count\":5,\"acc_count\":100}"
        "]}";
std::string s5 =
        "{\"num_buckets\":9,\"buckets\":["
        "{\"lower\":0.0,\"upper\":0.5,\"count\":2,\"acc_count\":2},"
        "{\"lower\":0.5,\"upper\":1.0,\"count\":0,\"acc_count\":2},"
        "{\"lower\":1.0,\"upper\":1.5,\"count\":2,\"acc_count\":4},"
        "{\"lower\":1.5,\"upper\":2.0,\"count\":0,\"acc_count\":4},"
        "{\"lower\":2.0,\"upper\":2.5,\"count\":2,\"acc_count\":6},"
        "{\"lower\":2.5,\"upper\":3.0,\"count\":0,\"acc_count\":6},"
        "{\"lower\":3.0,\"upper\":3.5,\"count\":2,\"acc_count\":8},"
        "{\"lower\":3.5,\"upper\":4.0,\"count\":0,\"acc_count\":8},"
        "{\"lower\":4.0,\"upper\":4.5,\"count\":2,\"acc_count\":10}"
        "]}";
std::string s6 =
        "{\"num_buckets\":9,\"buckets\":["
        "{\"lower\":0.0,\"upper\":0.5,\"count\":1,\"acc_count\":1},"
        "{\"lower\":0.5,\"upper\":1.0,\"count\":0,\"acc_count\":1},"
        "{\"lower\":1.0,\"upper\":1.5,\"count\":1,\"acc_count\":2},"
        "{\"lower\":1.5,\"upper\":2.0,\"count\":0,\"acc_count\":2},"
        "{\"lower\":2.0,\"upper\":2.5,\"count\":1,\"acc_count\":3},"
        "{\"lower\":2.5,\"upper\":3.0,\"count\":0,\"acc_count\":3},"
        "{\"lower\":3.0,\"upper\":3.5,\"count\":1,\"acc_count\":4},"
        "{\"lower\":3.5,\"upper\":4.0,\"count\":0,\"acc_count\":4},"
        "{\"lower\":4.0,\"upper\":4.5,\"count\":1,\"acc_count\":5}"
        "]}";
std::string s7 =
        "{\"num_buckets\":9,\"buckets\":["
        "{\"lower\":-0.25,\"upper\":0.25,\"count\":2,\"acc_count\":2},"
        "{\"lower\":0.25,\"upper\":0.75,\"count\":0,\"acc_count\":2},"
        "{\"lower\":0.75,\"upper\":1.25,\"count\":2,\"acc_count\":4},"
        "{\"lower\":1.25,\"upper\":1.75,\"count\":0,\"acc_count\":4},"
        "{\"lower\":1.75,\"upper\":2.25,\"count\":2,\"acc_count\":6},"
        "{\"lower\":2.25,\"upper\":2.75,\"count\":0,\"acc_count\":6},"
        "{\"lower\":2.75,\"upper\":3.25,\"count\":2,\"acc_count\":8},"
        "{\"lower\":3.25,\"upper\":3.75,\"count\":0,\"acc_count\":8},"
        "{\"lower\":3.75,\"upper\":4.25,\"count\":2,\"acc_count\":10}"
        "]}";
std::string s8 =
        "{\"num_buckets\":9,\"buckets\":["
        "{\"lower\":-0.25,\"upper\":0.25,\"count\":1,\"acc_count\":1},"
        "{\"lower\":0.25,\"upper\":0.75,\"count\":0,\"acc_count\":1},"
        "{\"lower\":0.75,\"upper\":1.25,\"count\":1,\"acc_count\":2},"
        "{\"lower\":1.25,\"upper\":1.75,\"count\":0,\"acc_count\":2},"
        "{\"lower\":1.75,\"upper\":2.25,\"count\":1,\"acc_count\":3},"
        "{\"lower\":2.25,\"upper\":2.75,\"count\":0,\"acc_count\":3},"
        "{\"lower\":2.75,\"upper\":3.25,\"count\":1,\"acc_count\":4},"
        "{\"lower\":3.25,\"upper\":3.75,\"count\":0,\"acc_count\":4},"
        "{\"lower\":3.75,\"upper\":4.25,\"count\":1,\"acc_count\":5}"
        "]}";

class AggLinearHistogramTest : public testing::Test {
public:
    void SetUp() override {
        AggregateFunctionSimpleFactory factory = AggregateFunctionSimpleFactory::instance();
        register_aggregate_function_linear_histogram(factory);
    }

    void TearDown() override {}

    template <typename DataType>
    void agg_linear_histogram_add_elements(AggregateFunctionPtr agg_function,
                                           AggregateDataPtr place, size_t input_rows,
                                           double interval, double offset) {
        using FieldType = typename DataType::FieldType;

        std::shared_ptr<DataType> type;
        if constexpr (IsDecimalNumber<FieldType>) {
            type = std::make_shared<DataType>(9, 0);
        } else {
            type = std::make_shared<DataType>();
        }

        MutableColumns columns(3);
        columns[0] = type->create_column();
        columns[1] = ColumnFloat64::create();
        columns[2] = ColumnFloat64::create();

        for (size_t i = 0; i < input_rows; ++i) {
            auto item0 = FieldType(static_cast<uint64_t>(i));
            columns[0]->insert_data(reinterpret_cast<const char*>(&item0), 0);
            columns[1]->insert_data(reinterpret_cast<const char*>(&interval), 0);
            if (offset != 0) {
                columns[2]->insert_data(reinterpret_cast<const char*>(&offset), 0);
            }
        }

        EXPECT_EQ(columns[0]->size(), input_rows);

        if (offset != 0) {
            const IColumn* column[3] = {columns[0].get(), columns[1].get(), columns[2].get()};
            for (int i = 0; i < input_rows; i++) {
                agg_function->add(place, column, i, _agg_arena_pool);
            }
        } else {
            const IColumn* column[2] = {columns[0].get(), columns[1].get()};
            for (int i = 0; i < input_rows; i++) {
                agg_function->add(place, column, i, _agg_arena_pool);
            }
        }
    }

    template <typename DataType>
    void test_agg_linear_histogram(size_t input_rows, double interval, double offset) {
        using FieldType = typename DataType::FieldType;

        std::shared_ptr<DataType> type;
        if constexpr (IsDecimalNumber<FieldType>) {
            type = std::make_shared<DataType>(9, 0);
        } else {
            type = std::make_shared<DataType>();
        }
        DataTypes data_types1 = {(DataTypePtr)type, std::make_shared<DataTypeFloat64>()};
        DataTypes data_types2 = {(DataTypePtr)type, std::make_shared<DataTypeFloat64>(),
                                 std::make_shared<DataTypeFloat64>()};

        auto data_types = (offset == 0) ? data_types1 : data_types2;

        GTEST_LOG_(INFO) << "test_agg_linear_histogram for type"
                         << "(" << data_types[0]->get_name() << ")";

        AggregateFunctionSimpleFactory factory = AggregateFunctionSimpleFactory::instance();
        auto agg_function =
                factory.get("linear_histogram", data_types, nullptr, false,
                            BeExecVersionManager::get_newest_version(), {.column_names = {""}});
        ASSERT_NE(agg_function, nullptr);

        std::unique_ptr<char[]> memory(new char[agg_function->size_of_data()]);
        AggregateDataPtr place = memory.get();
        agg_function->create(place);
        agg_linear_histogram_add_elements<DataType>(agg_function, place, input_rows, interval,
                                                    offset);

        ColumnString buf;
        VectorBufferWriter buf_writer(buf);
        agg_function->serialize(place, buf_writer);
        buf_writer.commit();
        VectorBufferReader buf_reader(buf.get_data_at(0));
        agg_function->deserialize(place, buf_reader, _agg_arena_pool);

        std::unique_ptr<char[]> memory2(new char[agg_function->size_of_data()]);
        AggregateDataPtr place2 = memory2.get();
        agg_function->create(place2);
        agg_linear_histogram_add_elements<DataType>(agg_function, place2, input_rows, interval,
                                                    offset);
        agg_function->merge(place, place2, _agg_arena_pool);

        auto column_result1 = ColumnString::create();
        agg_function->insert_result_into(place, *column_result1);
        EXPECT_EQ(column_result1->size(), 1);
        EXPECT_TRUE(column_result1->get_offsets()[0] >= 1);

        auto column_result2 = ColumnString::create();
        agg_function->insert_result_into(place2, *column_result2);
        EXPECT_EQ(column_result2->size(), 1);
        EXPECT_TRUE(column_result2->get_offsets()[0] >= 1);

        std::string result1 = column_result1->get_data_at(0).to_string();
        std::string result2 = column_result2->get_data_at(0).to_string();

        expect_eq(input_rows, interval, offset, result1, result2);

        agg_function->destroy(place);
        agg_function->destroy(place2);
    }

    void expect_eq(size_t input_rows, double interval, double offset, std::string& result1,
                   std::string& result2) {
        // test empty data
        if (input_rows == 0) {
            std::string expect_empty_result = "{\"num_buckets\":0,\"buckets\":[]}";
            EXPECT_EQ(result1, expect_empty_result);
            EXPECT_EQ(result2, expect_empty_result);
        }

        if (input_rows == 2 && interval == 1 && offset == 0) {
            EXPECT_EQ(result1,
                      "{\"num_buckets\":2,\"buckets\":["
                      "{\"lower\":0.0,\"upper\":1.0,\"count\":2,\"acc_count\":2},"
                      "{\"lower\":1.0,\"upper\":2.0,\"count\":2,\"acc_count\":4}]}");
            EXPECT_EQ(result2,
                      "{\"num_buckets\":2,\"buckets\":["
                      "{\"lower\":0.0,\"upper\":1.0,\"count\":1,\"acc_count\":1},"
                      "{\"lower\":1.0,\"upper\":2.0,\"count\":1,\"acc_count\":2}]}");
        }

        if (input_rows == 2 && interval == 1 && offset == 0.5) {
            EXPECT_EQ(result1,
                      "{\"num_buckets\":2,\"buckets\":["
                      "{\"lower\":-0.5,\"upper\":0.5,\"count\":2,\"acc_count\":2},"
                      "{\"lower\":0.5,\"upper\":1.5,\"count\":2,\"acc_count\":4}]}");
            EXPECT_EQ(result2,
                      "{\"num_buckets\":2,\"buckets\":["
                      "{\"lower\":-0.5,\"upper\":0.5,\"count\":1,\"acc_count\":1},"
                      "{\"lower\":0.5,\"upper\":1.5,\"count\":1,\"acc_count\":2}]}");
        }

        // test with data
        if (input_rows == 100 && interval == 10 && offset == 0) {
            std::string expect_result1 = s1;
            std::string expect_result2 = s2;
            EXPECT_EQ(result1, expect_result1);
            EXPECT_EQ(result2, expect_result2);
        }

        if (input_rows == 100 && interval == 10 && offset == 5) {
            std::string expect_result1 = s3;
            std::string expect_result2 = s4;
            EXPECT_EQ(result1, expect_result1);
            EXPECT_EQ(result2, expect_result2);
        }

        if (input_rows == 5 && interval == 0.5 && offset == 0) {
            std::string expect_result1 = s5;
            std::string expect_result2 = s6;
            EXPECT_EQ(result1, expect_result1);
            EXPECT_EQ(result2, expect_result2);
        }

        if (input_rows == 5 && interval == 0.5 && offset == 0.25) {
            std::string expect_result1 = s7;
            std::string expect_result2 = s8;
            EXPECT_EQ(result1, expect_result1);
            EXPECT_EQ(result2, expect_result2);
        }
    }

    std::string run_float64_linear_histogram(const std::vector<double>& values, double interval,
                                             double offset = 0) {
        DataTypes data_types = {std::make_shared<DataTypeFloat64>(),
                                std::make_shared<DataTypeFloat64>()};
        if (offset != 0) {
            data_types.push_back(std::make_shared<DataTypeFloat64>());
        }

        AggregateFunctionSimpleFactory factory = AggregateFunctionSimpleFactory::instance();
        auto agg_function =
                factory.get("linear_histogram", data_types, nullptr, false,
                            BeExecVersionManager::get_newest_version(), {.column_names = {""}});
        EXPECT_NE(agg_function, nullptr);

        State state(agg_function);
        AggregateDataPtr place = state.place();

        auto value_column = ColumnFloat64::create();
        auto interval_column = ColumnFloat64::create();
        auto offset_column = ColumnFloat64::create();
        for (double value : values) {
            value_column->insert_data(reinterpret_cast<const char*>(&value), 0);
            interval_column->insert_data(reinterpret_cast<const char*>(&interval), 0);
            if (offset != 0) {
                offset_column->insert_data(reinterpret_cast<const char*>(&offset), 0);
            }
        }

        if (offset != 0) {
            const IColumn* columns[3] = {value_column.get(), interval_column.get(),
                                         offset_column.get()};
            for (int row = 0; row < value_column->size(); ++row) {
                agg_function->add(place, columns, row, _agg_arena_pool);
            }
        } else {
            const IColumn* columns[2] = {value_column.get(), interval_column.get()};
            for (int row = 0; row < value_column->size(); ++row) {
                agg_function->add(place, columns, row, _agg_arena_pool);
            }
        }

        auto result_column = ColumnString::create();
        agg_function->insert_result_into(place, *result_column);
        std::string result = result_column->get_data_at(0).to_string();

        return result;
    }

    struct State {
        AggregateFunctionPtr function;
        std::unique_ptr<char[]> memory;
        explicit State(AggregateFunctionPtr fn)
                : function(std::move(fn)), memory(new char[function->size_of_data()]) {
            function->create(memory.get());
        }
        ~State() { function->destroy(memory.get()); }
        AggregateDataPtr place() { return memory.get(); }
    };

    std::string run_typed_histogram(const DataTypes& types, const MutableColumns& columns,
                                    bool partial = true) {
        auto function = AggregateFunctionSimpleFactory::instance().get(
                "linear_histogram", types, nullptr, false,
                BeExecVersionManager::get_newest_version());
        EXPECT_NE(function, nullptr);
        State direct(function), first(function), second(function), restored(function);
        std::vector<const IColumn*> inputs;
        for (const auto& column : columns) {
            inputs.push_back(column.get());
        }
        for (size_t row = 0; row < columns[0]->size(); ++row) {
            function->add(direct.place(), inputs.data(), row, _agg_arena_pool);
            function->add(row % 2 ? second.place() : first.place(), inputs.data(), row,
                          _agg_arena_pool);
        }
        auto result = ColumnString::create();
        function->insert_result_into(direct.place(), *result);
        const auto expected = result->get_data_at(0).to_string();
        if (partial) {
            ColumnString bytes;
            VectorBufferWriter writer(bytes);
            function->serialize(first.place(), writer);
            writer.commit();
            VectorBufferReader reader(bytes.get_data_at(0));
            function->deserialize(restored.place(), reader, _agg_arena_pool);
            function->merge(restored.place(), second.place(), _agg_arena_pool);
            auto merged = ColumnString::create();
            function->insert_result_into(restored.place(), *merged);
            EXPECT_EQ(merged->get_data_at(0).to_string(), expected);
            // Deserializing into an occupied state must replace, not retain, its buckets.
            VectorBufferReader again(bytes.get_data_at(0));
            function->deserialize(restored.place(), again, _agg_arena_pool);
            function->merge(restored.place(), second.place(), _agg_arena_pool);
            auto repeated = ColumnString::create();
            function->insert_result_into(restored.place(), *repeated);
            EXPECT_EQ(repeated->get_data_at(0).to_string(), expected);
            function->reset(restored.place());
            auto empty = ColumnString::create();
            function->insert_result_into(restored.place(), *empty);
            EXPECT_EQ(empty->get_data_at(0).to_string(), "{\"num_buckets\":0,\"buckets\":[]}");
        }
        return expected;
    }

    std::string run_decimal_linear_histogram(const std::vector<double>& values, Int64 width = 1,
                                             UInt32 scale = 1, Int64 offset = 0,
                                             bool float32 = false) {
        DataTypes types = {float32 ? DataTypePtr(std::make_shared<DataTypeFloat32>())
                                   : DataTypePtr(std::make_shared<DataTypeFloat64>()),
                           std::make_shared<DataTypeDecimal64>(18, scale)};
        if (offset != 0) {
            types.push_back(std::make_shared<DataTypeDecimal64>(18, scale));
        }
        MutableColumns columns;
        for (const auto& type : types) {
            columns.push_back(type->create_column());
        }
        for (double value : values) {
            if (float32) {
                assert_cast<ColumnFloat32&>(*columns[0]).insert_value(static_cast<float>(value));
            } else {
                assert_cast<ColumnFloat64&>(*columns[0]).insert_value(value);
            }
            assert_cast<ColumnDecimal64&>(*columns[1]).insert_value(Decimal64(width));
            if (offset != 0) {
                assert_cast<ColumnDecimal64&>(*columns[2]).insert_value(Decimal64(offset));
            }
        }
        return run_typed_histogram(types, columns);
    }

private:
    Arena _agg_arena_pool;
};

TEST_F(AggLinearHistogramTest, test_boolean) {
    test_agg_linear_histogram<DataTypeBool>(0, 1, 0);
    test_agg_linear_histogram<DataTypeBool>(0, 1, 0.5);
    test_agg_linear_histogram<DataTypeBool>(2, 1, 0);
    test_agg_linear_histogram<DataTypeBool>(2, 1, 0.5);
}

TEST_F(AggLinearHistogramTest, test_empty) {
    test_agg_linear_histogram<DataTypeInt8>(0, 10, 0);
    test_agg_linear_histogram<DataTypeInt16>(0, 10, 0);
    test_agg_linear_histogram<DataTypeInt32>(0, 10, 0);
    test_agg_linear_histogram<DataTypeInt64>(0, 10, 0);
    test_agg_linear_histogram<DataTypeInt128>(0, 10, 0);
    test_agg_linear_histogram<DataTypeFloat32>(0, 0.5, 0);
    test_agg_linear_histogram<DataTypeFloat64>(0, 0.5, 0);

    test_agg_linear_histogram<DataTypeDecimal32>(0, 0.5, 0);
    test_agg_linear_histogram<DataTypeDecimal64>(0, 0.5, 0);
    test_agg_linear_histogram<DataTypeDecimal128>(0, 0.5, 0);
    test_agg_linear_histogram<DataTypeDecimal256>(0, 0.5, 0);
}

TEST_F(AggLinearHistogramTest, test_with_data) {
    GTEST_LOG_(INFO) << "no offset";
    test_agg_linear_histogram<DataTypeInt8>(100, 10, 0);
    test_agg_linear_histogram<DataTypeInt16>(100, 10, 0);
    test_agg_linear_histogram<DataTypeInt32>(100, 10, 0);
    test_agg_linear_histogram<DataTypeInt64>(100, 10, 0);
    test_agg_linear_histogram<DataTypeInt128>(100, 10, 0);
    test_agg_linear_histogram<DataTypeFloat32>(5, 0.5, 0);
    test_agg_linear_histogram<DataTypeFloat64>(5, 0.5, 0);

    test_agg_linear_histogram<DataTypeDecimal32>(5, 0.5, 0);
    test_agg_linear_histogram<DataTypeDecimal64>(5, 0.5, 0);
    test_agg_linear_histogram<DataTypeDecimal128>(5, 0.5, 0);
    test_agg_linear_histogram<DataTypeDecimal256>(5, 0.5, 0);

    GTEST_LOG_(INFO) << "has offset";
    test_agg_linear_histogram<DataTypeInt8>(100, 10, 5);
    test_agg_linear_histogram<DataTypeInt16>(100, 10, 5);
    test_agg_linear_histogram<DataTypeInt32>(100, 10, 5);
    test_agg_linear_histogram<DataTypeInt64>(100, 10, 5);
    test_agg_linear_histogram<DataTypeInt128>(100, 10, 5);
    test_agg_linear_histogram<DataTypeFloat32>(5, 0.5, 0.25);
    test_agg_linear_histogram<DataTypeFloat64>(5, 0.5, 0.25);

    test_agg_linear_histogram<DataTypeDecimal32>(5, 0.5, 0.25);
    test_agg_linear_histogram<DataTypeDecimal64>(5, 0.5, 0.25);
    test_agg_linear_histogram<DataTypeDecimal128>(5, 0.5, 0.25);
    test_agg_linear_histogram<DataTypeDecimal256>(5, 0.5, 0.25);
}

TEST_F(AggLinearHistogramTest, test_decimal_interval_boundary) {
    EXPECT_EQ(run_decimal_linear_histogram({0.1, 0.2, 0.3, 0.4}, 1),
              "{\"num_buckets\":4,\"buckets\":["
              "{\"lower\":0.1,\"upper\":0.2,\"count\":1,\"acc_count\":1},"
              "{\"lower\":0.2,\"upper\":0.3,\"count\":1,\"acc_count\":2},"
              "{\"lower\":0.3,\"upper\":0.4,\"count\":1,\"acc_count\":3},"
              "{\"lower\":0.4,\"upper\":0.5,\"count\":1,\"acc_count\":4}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_decimal_interval_raw_boundary_snaps) {
    EXPECT_EQ(run_decimal_linear_histogram({0.3, 0.1 + 0.2}, 1),
              "{\"num_buckets\":1,\"buckets\":["
              "{\"lower\":0.3,\"upper\":0.4,\"count\":2,\"acc_count\":2}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_decimal_interval_does_not_snap_previous_value) {
    const double value_before_boundary = std::nextafter(0.3, 0.0);
    EXPECT_EQ(run_decimal_linear_histogram({value_before_boundary, 0.3}, 1),
              "{\"num_buckets\":2,\"buckets\":["
              "{\"lower\":0.2,\"upper\":0.3,\"count\":1,\"acc_count\":1},"
              "{\"lower\":0.3,\"upper\":0.4,\"count\":1,\"acc_count\":2}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_near_decimal_interval_does_not_snap_boundary_value) {
    EXPECT_EQ(run_float64_linear_histogram({0.1}, 0.10000000000000002),
              "{\"num_buckets\":1,\"buckets\":["
              "{\"lower\":0.0,\"upper\":0.10000000000000002,\"count\":1,\"acc_count\":1}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_decimal_interval_boundary_with_offset) {
    EXPECT_EQ(run_decimal_linear_histogram({0.15, 0.25, 0.35}, 10, 2, 5),
              "{\"num_buckets\":3,\"buckets\":["
              "{\"lower\":0.15,\"upper\":0.25,\"count\":1,\"acc_count\":1},"
              "{\"lower\":0.25,\"upper\":0.35,\"count\":1,\"acc_count\":2},"
              "{\"lower\":0.35,\"upper\":0.45,\"count\":1,\"acc_count\":3}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_negative_decimal_interval_boundary) {
    EXPECT_EQ(run_decimal_linear_histogram({-0.3, -0.2, -0.1}, 1),
              "{\"num_buckets\":3,\"buckets\":["
              "{\"lower\":-0.3,\"upper\":-0.2,\"count\":1,\"acc_count\":1},"
              "{\"lower\":-0.2,\"upper\":-0.1,\"count\":1,\"acc_count\":2},"
              "{\"lower\":-0.1,\"upper\":0.0,\"count\":1,\"acc_count\":3}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_negative_decimal_interval_does_not_snap_previous_value) {
    const double value_before_boundary =
            std::nextafter(-0.3, -std::numeric_limits<double>::infinity());
    EXPECT_EQ(run_decimal_linear_histogram({value_before_boundary, -0.3}, 1),
              "{\"num_buckets\":2,\"buckets\":["
              "{\"lower\":-0.4,\"upper\":-0.3,\"count\":1,\"acc_count\":1},"
              "{\"lower\":-0.3,\"upper\":-0.2,\"count\":1,\"acc_count\":2}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_exact_integer_interval_does_not_snap_previous_value) {
    const double value_before_boundary = std::nextafter(1.0, 0.0);
    EXPECT_EQ(run_float64_linear_histogram({value_before_boundary, 1.0}, 1.0),
              "{\"num_buckets\":2,\"buckets\":["
              "{\"lower\":0.0,\"upper\":1.0,\"count\":1,\"acc_count\":1},"
              "{\"lower\":1.0,\"upper\":2.0,\"count\":1,\"acc_count\":2}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_large_value_near_boundary_does_not_snap) {
    EXPECT_EQ(run_float64_linear_histogram({999999999.999999, 1000000000.0}, 1.0),
              "{\"num_buckets\":2,\"buckets\":["
              "{\"lower\":999999999.0,\"upper\":1000000000.0,\"count\":1,\"acc_count\":1},"
              "{\"lower\":1000000000.0,\"upper\":1000000001.0,\"count\":1,\"acc_count\":2}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_large_value_near_bucket_limit_does_not_snap) {
    EXPECT_EQ(run_float64_linear_histogram({2147483646.999999}, 1.0),
              "{\"num_buckets\":1,\"buckets\":["
              "{\"lower\":2147483646.0,\"upper\":2147483647.0,\"count\":1,\"acc_count\":1}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_small_nonzero_interval_keeps_raw_boundaries) {
    EXPECT_EQ(run_float64_linear_histogram({1e-16, 2e-16}, 1e-16),
              "{\"num_buckets\":2,\"buckets\":["
              "{\"lower\":1e-16,\"upper\":2e-16,\"count\":1,\"acc_count\":1},"
              "{\"lower\":2e-16,\"upper\":3e-16,\"count\":1,\"acc_count\":2}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_explicit_double_interval_keeps_distinct_boundaries) {
    // With a DOUBLE interval, the raw 17th boundary is the double after 1.7.
    EXPECT_EQ(run_float64_linear_histogram({1.7, 1.7000000000000002}, 0.1),
              "{\"num_buckets\":2,\"buckets\":["
              "{\"lower\":1.6,\"upper\":1.7000000000000002,\"count\":1,\"acc_count\":1},"
              "{\"lower\":1.7000000000000002,\"upper\":1.8,\"count\":1,\"acc_count\":2}"
              "]}");
}

TEST_F(AggLinearHistogramTest, test_float32_collapsed_decimal_endpoints) {
    // Many boundaries, rather than only one neighboring bucket, round to 1e9f.
    EXPECT_EQ(run_decimal_linear_histogram({1e9}, 1, 0, 0, true),
              "{\"num_buckets\":1,\"buckets\":["
              "{\"lower\":1000000032.0,\"upper\":1000000033.0,\"count\":1,\"acc_count\":1}]}");
}

TEST_F(AggLinearHistogramTest, test_decimal_values_negative_floor_and_offset) {
    DataTypes types = {std::make_shared<DataTypeDecimal128>(20, 2),
                       std::make_shared<DataTypeDecimal32>(9, 1),
                       std::make_shared<DataTypeDecimal64>(18, 2)};
    MutableColumns columns;
    for (const auto& type : types) {
        columns.push_back(type->create_column());
    }
    for (Int128 value : {-16, -15, -5, 5}) {
        assert_cast<ColumnDecimal128V3&>(*columns[0]).insert_value(Decimal128V3(value));
        assert_cast<ColumnDecimal32&>(*columns[1]).insert_value(Decimal32(1));
        assert_cast<ColumnDecimal64&>(*columns[2]).insert_value(Decimal64(5));
    }
    EXPECT_EQ(run_typed_histogram(types, columns),
              "{\"num_buckets\":4,\"buckets\":["
              "{\"lower\":-0.25,\"upper\":-0.15,\"count\":1,\"acc_count\":1},"
              "{\"lower\":-0.15,\"upper\":-0.05,\"count\":1,\"acc_count\":2},"
              "{\"lower\":-0.05,\"upper\":0.05,\"count\":1,\"acc_count\":3},"
              "{\"lower\":0.05,\"upper\":0.15,\"count\":1,\"acc_count\":4}]}");
}

TEST_F(AggLinearHistogramTest, test_decimal256_scale_alignment) {
    DataTypes types = {std::make_shared<DataTypeDecimal256>(76, 76),
                       std::make_shared<DataTypeDecimal256>(76, 0)};
    MutableColumns columns;
    columns.push_back(types[0]->create_column());
    columns.push_back(types[1]->create_column());
    const auto width = common::exp10_i256(75);
    assert_cast<ColumnDecimal256&>(*columns[0]).insert_value(Decimal256(-1));
    assert_cast<ColumnDecimal256&>(*columns[1]).insert_value(Decimal256(width));
    const std::string number = "1" + std::string(75, '0') + ".0";
    EXPECT_EQ(run_typed_histogram(types, columns),
              "{\"num_buckets\":1,\"buckets\":[{\"lower\":-" + number +
                      ",\"upper\":0.0,\"count\":1,\"acc_count\":1}]}");
}

TEST_F(AggLinearHistogramTest, test_float32_underflow_of_decimal_boundaries) {
    DataTypes types = {std::make_shared<DataTypeFloat32>(),
                       std::make_shared<DataTypeDecimal256>(76, 76)};
    MutableColumns columns;
    columns.push_back(types[0]->create_column());
    columns.push_back(types[1]->create_column());
    assert_cast<ColumnFloat32&>(*columns[0]).insert_value(0.0f);
    assert_cast<ColumnDecimal256&>(*columns[1]).insert_value(Decimal256(1));
    // All legal positive boundaries collapse to FLOAT zero, so no legal bucket
    // has a strictly greater upper endpoint.
    EXPECT_THROW(run_typed_histogram(types, columns), Exception);
}

TEST_F(AggLinearHistogramTest, test_integer_parameters_and_float_offset) {
    DataTypes types = {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt32>()};
    MutableColumns columns;
    columns.push_back(types[0]->create_column());
    columns.push_back(types[1]->create_column());
    for (Int64 value : {-1, 0, 1}) {
        assert_cast<ColumnInt64&>(*columns[0]).insert_value(value);
        assert_cast<ColumnInt32&>(*columns[1]).insert_value(1);
    }
    EXPECT_EQ(run_typed_histogram(types, columns),
              "{\"num_buckets\":3,\"buckets\":["
              "{\"lower\":-1.0,\"upper\":0.0,\"count\":1,\"acc_count\":1},"
              "{\"lower\":0.0,\"upper\":1.0,\"count\":1,\"acc_count\":2},"
              "{\"lower\":1.0,\"upper\":2.0,\"count\":1,\"acc_count\":3}]}");
    types.push_back(std::make_shared<DataTypeFloat32>());
    columns.push_back(types.back()->create_column());
    for (size_t i = 0; i < 3; ++i) {
        assert_cast<ColumnFloat32&>(*columns[2]).insert_value(0.5f);
    }
    EXPECT_EQ(run_typed_histogram(types, columns),
              "{\"num_buckets\":3,\"buckets\":["
              "{\"lower\":-1.5,\"upper\":-0.5,\"count\":1,\"acc_count\":1},"
              "{\"lower\":-0.5,\"upper\":0.5,\"count\":1,\"acc_count\":2},"
              "{\"lower\":0.5,\"upper\":1.5,\"count\":1,\"acc_count\":3}]}");
}

TEST_F(AggLinearHistogramTest, test_reject_invalid_or_varying_parameters) {
    DataTypes types = {std::make_shared<DataTypeInt32>(), std::make_shared<DataTypeInt32>()};
    MutableColumns columns;
    columns.push_back(types[0]->create_column());
    columns.push_back(types[1]->create_column());
    assert_cast<ColumnInt32&>(*columns[0]).insert_value(0);
    assert_cast<ColumnInt32&>(*columns[0]).insert_value(1);
    auto& widths = assert_cast<ColumnInt32&>(*columns[1]);
    widths.insert_value(1);
    widths.insert_value(2);
    EXPECT_THROW(run_typed_histogram(types, columns), Exception);
    widths.get_data()[1] = 1;
    widths.get_data()[0] = 0;
    EXPECT_THROW(run_typed_histogram(types, columns), Exception);
    EXPECT_THROW(run_float64_linear_histogram({0}, std::numeric_limits<double>::quiet_NaN()),
                 Exception);
    EXPECT_THROW(run_float64_linear_histogram({0}, std::numeric_limits<double>::infinity()),
                 Exception);
    EXPECT_THROW(run_float64_linear_histogram({std::numeric_limits<double>::infinity()}, 1),
                 Exception);
}

TEST_F(AggLinearHistogramTest, test_reject_old_execution_version) {
    DataTypes types = {std::make_shared<DataTypeFloat64>(), std::make_shared<DataTypeFloat64>()};
    EXPECT_THROW(AggregateFunctionSimpleFactory::instance().get(
                         "linear_histogram", types, nullptr, false,
                         SUPPORT_TYPED_LINEAR_HISTOGRAM_VERSION - 1),
                 Exception);
    EXPECT_THROW(AggregateFunctionSimpleFactory::instance().get_nested(
                         "linear_histogram", types, nullptr, false,
                         SUPPORT_TYPED_LINEAR_HISTOGRAM_VERSION - 1),
                 Exception);
}

TEST_F(AggLinearHistogramTest, test_float32_decimal_boundary_previous_ulp) {
    const double previous = std::nextafter(0.3f, 0.0f);
    EXPECT_EQ(run_decimal_linear_histogram({previous, 0.3f}, 1, 1, 0, true),
              "{\"num_buckets\":2,\"buckets\":["
              "{\"lower\":0.2,\"upper\":0.3,\"count\":1,\"acc_count\":1},"
              "{\"lower\":0.3,\"upper\":0.4,\"count\":1,\"acc_count\":2}]}");
}

TEST_F(AggLinearHistogramTest, test_floating_boundary_overflow_is_an_error) {
    EXPECT_THROW(run_float64_linear_histogram({1.7e308}, 1e308), Exception);
}

TEST_F(AggLinearHistogramTest, test_reject_old_persisted_state_version) {
    EXPECT_THROW(BeExecVersionManager::check_function_compatibility(
                         SUPPORT_TYPED_LINEAR_HISTOGRAM_VERSION,
                         SUPPORT_TYPED_LINEAR_HISTOGRAM_VERSION - 1, "linear_histogram"),
                 Exception);
}

TEST_F(AggLinearHistogramTest, test_reject_inconsistent_partial_parameters_and_old_format) {
    DataTypes types = {std::make_shared<DataTypeFloat64>(),
                       std::make_shared<DataTypeDecimal64>(18, 1)};
    auto function = AggregateFunctionSimpleFactory::instance().get(
            "linear_histogram", types, nullptr, false, BeExecVersionManager::get_newest_version());
    State first(function), second(function);
    auto values = ColumnFloat64::create();
    values->insert_value(0.3);
    values->insert_value(0.3);
    auto widths = types[1]->create_column();
    assert_cast<ColumnDecimal64&>(*widths).insert_value(Decimal64(1));
    assert_cast<ColumnDecimal64&>(*widths).insert_value(Decimal64(2));
    const IColumn* columns[] = {values.get(), widths.get()};
    Arena arena;
    function->add(first.place(), columns, 0, arena);
    function->add(second.place(), columns, 1, arena);
    EXPECT_THROW(function->merge(first.place(), second.place(), arena), Exception);

    ColumnString bytes;
    VectorBufferWriter writer(bytes);
    writer.write_binary(uint32_t(0));
    writer.commit();
    VectorBufferReader reader(bytes.get_data_at(0));
    EXPECT_THROW(function->deserialize(first.place(), reader, arena), Exception);
}

TEST_F(AggLinearHistogramTest, test_decimalv2_values_and_parameters) {
    DataTypes types = {std::make_shared<DataTypeDecimalV2>(27, 9),
                       std::make_shared<DataTypeDecimalV2>(27, 9),
                       std::make_shared<DataTypeDecimalV2>(27, 9)};
    MutableColumns columns;
    for (const auto& type : types) {
        columns.push_back(type->create_column());
    }
    DecimalV2Value width;
    width.value() = 100000000;
    DecimalV2Value offset;
    offset.value() = 50000000;
    for (Int128 value : {-16, -15, -5, 5}) {
        DecimalV2Value input;
        input.value() = value * 10000000;
        assert_cast<ColumnDecimal128V2&>(*columns[0]).insert_value(input);
        assert_cast<ColumnDecimal128V2&>(*columns[1]).insert_value(width);
        assert_cast<ColumnDecimal128V2&>(*columns[2]).insert_value(offset);
    }
    EXPECT_EQ(run_typed_histogram(types, columns),
              "{\"num_buckets\":4,\"buckets\":["
              "{\"lower\":-0.25,\"upper\":-0.15,\"count\":1,\"acc_count\":1},"
              "{\"lower\":-0.15,\"upper\":-0.05,\"count\":1,\"acc_count\":2},"
              "{\"lower\":-0.05,\"upper\":0.05,\"count\":1,\"acc_count\":3},"
              "{\"lower\":0.05,\"upper\":0.15,\"count\":1,\"acc_count\":4}]}");
}

} // namespace doris
