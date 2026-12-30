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

#include "core/data_type/data_type_agg_state.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>

#include "agent/be_exec_version_manager.h"
#include "core/assert_cast.h"
#include "core/column/column.h"
#include "core/column/column_fixed_length_object.h"
#include "core/data_type/common_data_type_serder_test.h"
#include "core/data_type/common_data_type_test.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "core/types.h"
#include "exec/common/variant_util.h"
#include "storage/tablet/tablet_schema.h"

// 1. datatype meta info:
//         get_type_id, get_type_as_type_descriptor, get_storage_field_type, have_subtypes, get_pdata_type (const IDataType *data_type), to_pb_column_meta (PColumnMeta *col_meta)
//         get_family_name, get_is_parametric,
//         have_maximum_size_of_value, get_maximum_size_of_value_in_memory, get_size_of_value_in_memory
//         get_precision, get_scale
//         is_null_literal
// 2. datatype creation with column : create_column, create_column_const (size_t size, const Field &field), create_column_const_with_default_value (size_t size), get_uncompressed_serialized_bytes (const IColumn &column, int be_exec_version)
// 3. serde related: get_serde (int nesting_level=1)
//          to_string (const IColumn &column, size_t row_num, BufferWritable &ostr), to_string (const IColumn &column, size_t row_num), to_string_batch (const IColumn &column, ColumnString &column_to), from_string (ReadBuffer &rb, IColumn *column)
// 4. serialize/serialize_as_stream/deserialize/deserialize_as_stream
//          serialize (const IColumn &column, char *buf, int be_exec_version), deserialize (const char *buf, MutableColumnPtr *column, int be_exec_version)

namespace doris {

class DataTypeAggStateTest : public ::testing::TestWithParam<int> {
public:
    void SetUp() override {
        rows_value = GetParam();
        helper = std::make_unique<CommonDataTypeTest>();
    }
    std::unique_ptr<CommonDataTypeTest> helper;
    DataTypePtr sub_type = std::make_shared<DataTypeInt32>();
    DataTypes sub_types = {sub_type};
    // DataTypeAggState---> column_fixed_length_object
    DataTypePtr datatype_agg_state_count = std::make_shared<DataTypeAggState>(
            sub_types, false, "count", BeExecVersionManager::get_newest_version(),
            std::make_shared<DataTypeInt64>());
    // DataTypeAggState---> column_string
    DataTypePtr datatype_agg_state_hll_union = std::make_shared<DataTypeAggState>(
            sub_types, false, "hll_union", BeExecVersionManager::get_newest_version(),
            DataTypeFactory::instance().create_data_type(TYPE_HLL, false));
    int rows_value;
};

TEST_P(DataTypeAggStateTest, EffectiveResultTypeEquality) {
    const auto version = BeExecVersionManager::get_newest_version();
    auto input = std::make_shared<DataTypeInt32>();
    auto result = std::make_shared<DataTypeInt64>();
    auto legacy =
            std::make_shared<DataTypeAggState>(DataTypes {input}, true, "sum", version, nullptr);
    auto explicit_type =
            std::make_shared<DataTypeAggState>(DataTypes {input}, true, "sum", version, result);
    EXPECT_TRUE(legacy->equals(*explicit_type));
    EXPECT_TRUE(explicit_type->equals(*legacy));

    auto different_input =
            std::make_shared<DataTypeAggState>(DataTypes {result}, true, "sum", version, result);
    auto nullable_input = std::make_shared<DataTypeAggState>(
            DataTypes {DataTypeFactory::instance().create_data_type(TYPE_INT, true)}, true, "sum",
            version, result);
    auto non_nullable_result =
            std::make_shared<DataTypeAggState>(DataTypes {input}, false, "sum", version, result);
    auto different_function =
            std::make_shared<DataTypeAggState>(DataTypes {input}, true, "max", version, input);
    for (const auto& incompatible :
         {different_input, nullable_input, non_nullable_result, different_function}) {
        EXPECT_FALSE(legacy->equals(*incompatible));
        EXPECT_FALSE(incompatible->equals(*legacy));
    }
    PColumnMeta forwarded;
    legacy->to_pb_column_meta(&forwarded);
    EXPECT_FALSE(forwarded.has_agg_state_result_type());
    auto restored = DataTypeFactory::instance().create_data_type(forwarded);
    EXPECT_TRUE(restored->equals(*explicit_type));
    EXPECT_TRUE(explicit_type->equals(*restored));

    DataTypeAggState primitive;
    DataTypeAggState another_primitive;
    EXPECT_TRUE(primitive.equals(another_primitive));
    EXPECT_FALSE(primitive.equals(*legacy));
    EXPECT_FALSE(legacy->equals(primitive));
    EXPECT_FALSE(legacy->equals(*input));
}

TEST_P(DataTypeAggStateTest, DecimalAvgResultSignature) {
    auto input = DataTypeFactory::instance().create_data_type(TYPE_DECIMAL64, true, 18, 2);
    auto result = DataTypeFactory::instance().create_data_type(TYPE_DECIMAL256, false, 76, 4);
    const auto version = BeExecVersionManager::get_newest_version();
    auto explicit_type =
            std::make_shared<DataTypeAggState>(DataTypes {input}, true, "avg", version, result);
    auto decimal128 = std::make_shared<DataTypeAggState>(
            DataTypes {input}, true, "avg", version,
            DataTypeFactory::instance().create_data_type(TYPE_DECIMAL128I, false, 38, 4));
    EXPECT_EQ(explicit_type->get_nested_function()->get_return_type()->get_name(),
              "Nullable(Decimal(76, 4))");
    EXPECT_EQ(decimal128->get_nested_function()->get_return_type()->get_name(),
              "Nullable(Decimal(38, 4))");
    EXPECT_FALSE(explicit_type->equals(*decimal128));
    EXPECT_FALSE(decimal128->equals(*explicit_type));

    PTypeDesc signature;
    explicit_type->to_protobuf(&signature);
    EXPECT_TRUE(
            explicit_type->equals(*DataTypeFactory::instance().create_data_type(signature, false)));

    PColumnMeta metadata;
    explicit_type->to_pb_column_meta(&metadata);
    ASSERT_TRUE(metadata.has_agg_state_result_type());
    auto restored = DataTypeFactory::instance().create_data_type(metadata);
    EXPECT_TRUE(explicit_type->equals(*restored));
    ColumnPB column;
    column.set_unique_id(1);
    column.set_name("s");
    column.set_type("AGG_STATE");
    column.set_aggregation("avg");
    column.set_result_is_nullable(true);
    column.set_be_exec_version(version);
    result->to_protobuf(column.mutable_agg_state_result_type());
    auto* child = column.add_children_columns();
    child->set_unique_id(2);
    child->set_type("DECIMAL64");
    child->set_precision(18);
    child->set_frac(2);
    child->set_is_nullable(true);
    TabletColumn tablet_column(column);
    ColumnPB persisted;
    tablet_column.to_schema_pb(&persisted);
    ASSERT_TRUE(persisted.has_agg_state_result_type());
    EXPECT_TRUE(explicit_type->equals(
            *DataTypeFactory::instance().create_data_type(TabletColumn(persisted))));
    column.clear_agg_state_result_type();
    EXPECT_NE(tablet_column, TabletColumn(column));

    metadata.clear_agg_state_result_type();
    auto legacy_block = DataTypeFactory::instance().create_data_type(metadata);
    auto legacy_table = DataTypeFactory::instance().create_data_type(TabletColumn(column));
    EXPECT_TRUE(legacy_block->equals(*legacy_table));
    EXPECT_TRUE(legacy_table->equals(*decimal128));
    EXPECT_TRUE(decimal128->equals(*legacy_table));
    EXPECT_FALSE(explicit_type->equals(*legacy_table));
    EXPECT_FALSE(legacy_block->equals(*explicit_type));
    const auto* legacy = assert_cast<const DataTypeAggState*>(legacy_table.get());
    EXPECT_EQ(legacy->get_nested_function()->get_return_type()->get_name(),
              "Nullable(Decimal(38, 4))");
    EXPECT_EQ(legacy->get_nested_function()->size_of_data(),
              decimal128->get_nested_function()->size_of_data());
    PColumnMeta forwarded;
    legacy->to_pb_column_meta(&forwarded);
    EXPECT_FALSE(forwarded.has_agg_state_result_type());
    EXPECT_TRUE(legacy_table->equals(*DataTypeFactory::instance().create_data_type(forwarded)));
}

TEST(DataTypeAggStateSegmentTest, NullableArrayStateIgnoresPhysicalStreams) {
    segment_v2::ColumnMetaPB column;
    column.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_AGG_STATE));
    column.set_function_name("array_agg");
    column.set_is_nullable(true);
    column.set_result_is_nullable(false);
    column.set_be_exec_version(BeExecVersionManager::get_newest_version());
    auto* item = column.add_children_columns();
    item->set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_TINYINT));
    item->set_is_nullable(true);
    column.add_children_columns()->set_type(
            static_cast<int>(FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT));
    column.add_children_columns()->set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_TINYINT));

    auto type = DataTypeFactory::instance().create_data_type(column);
    ASSERT_TRUE(type->is_nullable());
    const auto state = remove_nullable(type);
    const auto& args = assert_cast<const DataTypeAggState&>(*state).get_sub_types();
    ASSERT_EQ(args.size(), 1);
    EXPECT_TRUE(args.front()->is_nullable());
    EXPECT_EQ(args.front()->get_primitive_type(), TYPE_TINYINT);
}

TEST_P(DataTypeAggStateTest, LegacySegmentResultSignature) {
    segment_v2::ColumnMetaPB column;
    column.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_AGG_STATE));
    column.set_function_name("avg");
    column.set_result_is_nullable(true);
    column.set_be_exec_version(BeExecVersionManager::get_newest_version());
    auto* child = column.add_children_columns();
    child->set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_DECIMAL64));
    child->set_precision(18);
    child->set_frac(2);
    child->set_is_nullable(true);
    auto restored = DataTypeFactory::instance().create_data_type(column);
    const auto* state = assert_cast<const DataTypeAggState*>(restored.get());
    EXPECT_EQ(state->get_nested_function()->get_return_type()->get_name(),
              "Nullable(Decimal(38, 4))");
    PColumnMeta forwarded;
    restored->to_pb_column_meta(&forwarded);
    EXPECT_FALSE(forwarded.has_agg_state_result_type());
    EXPECT_TRUE(restored->equals(*DataTypeFactory::instance().create_data_type(forwarded)));
}

TEST_P(DataTypeAggStateTest, MetaInfoTest) {
    auto agg_state_type_descriptor = std::make_shared<DataTypeAggState>(
            sub_types, false, "count", BeExecVersionManager::get_newest_version(),
            std::make_shared<DataTypeInt64>());
    auto col_meta = std::make_shared<PColumnMeta>();
    col_meta->set_type(PGenericType_TypeId_AGG_STATE);
    CommonDataTypeTest::DataTypeMetaInfo agg_state_meta_info_to_assert = {
            .type_id = PrimitiveType::TYPE_AGG_STATE,
            .type_as_type_descriptor = agg_state_type_descriptor,
            .family_name = "AggState",
            .has_subtypes = false,
            .storage_field_type = doris::FieldType::OLAP_FIELD_TYPE_AGG_STATE,
            .have_maximum_size_of_value = false,
            .size_of_value_in_memory = size_t(-1),
            .precision = size_t(-1),
            .scale = size_t(-1),
            .is_null_literal = false,
            .pColumnMeta = col_meta.get(),
            .default_field = Field::create_field<TYPE_STRING>(String()),
    };
    helper->meta_info_assert(datatype_agg_state_count, agg_state_meta_info_to_assert);
}

TEST_P(DataTypeAggStateTest, CreateColumnTest) {
    std::string res;
    res.resize(8);
    memset(res.data(), 0, 8);
    Field default_field = Field::create_field<TYPE_STRING>(res);
    std::cout << "create_column_assert: " << datatype_agg_state_count->get_name() << std::endl;
    auto column = (datatype_agg_state_count)->create_column();
    ASSERT_EQ(column->size(), 0);
    column->insert_default();
    auto fixed_length_column = ColumnFixedLengthObject::create(8);
    fixed_length_column->insert(default_field);
    ASSERT_EQ(fixed_length_column->size(), 1);

    for (int i = 0; i < 1; ++i) {
        ASSERT_EQ(fixed_length_column->operator[](i), column->operator[](i));
    }
    // get_uncompressed_serialized_bytes
    ASSERT_EQ(datatype_agg_state_count->get_uncompressed_serialized_bytes(
                      *column, BeExecVersionManager::get_newest_version()),
              33);
}

void insert_data_agg_state(MutableColumns* agg_state_cols, DataTypePtr datatype_agg_state,
                           int rows_value, std::vector<std::string>* data_strs = nullptr) {
    auto column_fixed = datatype_agg_state->create_column();
    agg_state_cols->push_back(column_fixed->get_ptr());
    std::cout << "insert_data_agg_state: " << datatype_agg_state->get_name() << " "
              << column_fixed->get_name() << std::endl;
    if (column_fixed->is_column_string()) {
        ASSERT_TRUE(is_string_type(assert_cast<const DataTypeAggState*>(datatype_agg_state.get())
                                           ->get_serialized_type()
                                           ->get_primitive_type()));
        auto* column = assert_cast<ColumnString*>((*agg_state_cols)[0].get());
        for (size_t i = 0; i != rows_value; ++i) {
            auto val = std::to_string(i);
            column->insert_data(val.c_str(), val.size());
            if (data_strs) {
                data_strs->push_back(val);
            }
            // std::cout<<"insert_data_agg_state: "<<val<<" "<<val.size()<<" "<<column->get_data_at(i).to_string()<<std::endl;
        }
    } else {
        auto* fixed_col = assert_cast<ColumnFixedLengthObject*>((*agg_state_cols)[0].get());
        fixed_col->set_item_size(sizeof(uint64_t));
        fixed_col->resize(rows_value);
        ASSERT_EQ(assert_cast<const DataTypeAggState*>(datatype_agg_state.get())
                          ->get_serialized_type()
                          ->get_primitive_type(),
                  TYPE_FIXED_LENGTH_OBJECT);
        ASSERT_EQ(fixed_col->item_size(), sizeof(uint64_t));
        auto& data = fixed_col->get_data();
        ASSERT_EQ(data.size(), static_cast<size_t>(rows_value) * sizeof(uint64_t));
        for (size_t i = 0; i != fixed_col->size(); ++i) {
            uint64_t value = i;
            std::memcpy(data.data() + i * sizeof(uint64_t), &value, sizeof(uint64_t));
        }
    }
    std::cout << "finish insert data" << std::endl;
}

// // not support function: get_filed

// test to_string | to_string_batch | from_string
TEST_P(DataTypeAggStateTest, FromAndToStringTest) {
    MutableColumns agg_state_cols;
    std::vector<std::string> data_strs;
    insert_data_agg_state(&agg_state_cols, datatype_agg_state_hll_union, rows_value, &data_strs);

    {
        // to_string_batch | from_string
        auto col_to = ColumnString::create();
        datatype_agg_state_hll_union->to_string_batch(*agg_state_cols[0]->get_ptr(), *col_to);
        ASSERT_EQ(col_to->size(), agg_state_cols[0]->get_ptr()->size());
        // from_string assert col_to to assert_column and check same with mutableColumn
        auto assert_column = datatype_agg_state_hll_union->create_column();
        for (int i = 0; i < col_to->size(); ++i) {
            std::string s = col_to->get_data_at(i).to_string();
            std::cout << "s: " << s << std::endl;
            StringRef rb(s.data(), s.size());
            ASSERT_EQ(Status::OK(),
                      datatype_agg_state_hll_union->from_string(rb, assert_column.get()));
            ASSERT_EQ(assert_column->operator[](i), agg_state_cols[0]->get_ptr()->operator[](i))
                    << "i: " << i << " s: " << s
                    << " datatype: " << datatype_agg_state_hll_union->get_name()
                    << " assert_column: " << assert_column->get_name()
                    << " mutableColumn:" << agg_state_cols[0]->get_ptr()->get_name() << std::endl;
        }
        std::cout << "finish to_string_batch | from_string test" << std::endl;
    }

    {
        // to_string | from_string
        auto ser_col = ColumnString::create();
        ser_col->reserve(agg_state_cols[0]->get_ptr()->size());
        VectorBufferWriter buffer_writer(*ser_col.get());
        for (int i = 0; i < agg_state_cols[0]->get_ptr()->size(); ++i) {
            datatype_agg_state_hll_union->to_string(*agg_state_cols[0]->get_ptr(), i,
                                                    buffer_writer);
            std::string res =
                    datatype_agg_state_hll_union->to_string(*agg_state_cols[0]->get_ptr(), i);
            buffer_writer.commit();
            EXPECT_EQ(data_strs[i], ser_col->get_data_at(i).to_string());
        }
        // check ser_col to assert_column and check same with mutableColumn
        auto assert_column_1 = datatype_agg_state_hll_union->create_column();
        for (int i = 0; i < ser_col->size(); ++i) {
            std::string s = ser_col->get_data_at(i).to_string();
            StringRef rb(s.data(), s.size());
            ASSERT_EQ(Status::OK(),
                      datatype_agg_state_hll_union->from_string(rb, assert_column_1.get()));
            auto aaa = assert_column_1->operator[](i);
            ASSERT_EQ(assert_column_1->operator[](i), agg_state_cols[0]->get_ptr()->operator[](i));
        }
        std::cout << "finish to_string | from_string test" << std::endl;
    }
}

// // serialize / deserialize
TEST_P(DataTypeAggStateTest, SerializeDeserializeTest) {
    MutableColumns agg_state_cols;
    insert_data_agg_state(&agg_state_cols, datatype_agg_state_hll_union, rows_value);

    auto* column = assert_cast<ColumnString*>(agg_state_cols[0].get());
    auto size = datatype_agg_state_hll_union->get_uncompressed_serialized_bytes(
            *column, BeExecVersionManager::get_newest_version());
    std::unique_ptr<char[]> buf = std::make_unique<char[]>(size);
    auto* result = datatype_agg_state_hll_union->serialize(
            *column, buf.get(), BeExecVersionManager::get_newest_version());
    ASSERT_EQ(result, buf.get() + size);

    auto column2 = datatype_agg_state_hll_union->create_column();
    datatype_agg_state_hll_union->deserialize(buf.get(), &column2,
                                              BeExecVersionManager::get_newest_version());
    for (size_t i = 0; i != rows_value; ++i) {
        auto* column_res = assert_cast<ColumnString*>(column2.get());
        ASSERT_EQ(column->get_data_at(i).to_string(), column_res->get_data_at(i).to_string());
    }
    helper->serialize_deserialize_assert(agg_state_cols, {datatype_agg_state_hll_union});
    std::cout << "finish serialize deserialize test" << std::endl;
}

// // serialize / deserialize
TEST_P(DataTypeAggStateTest, SerializeDeserializeTest2) {
    MutableColumns agg_state_cols;
    insert_data_agg_state(&agg_state_cols, datatype_agg_state_count, rows_value);

    auto* column = assert_cast<ColumnFixedLengthObject*>(agg_state_cols[0].get());
    auto size = datatype_agg_state_count->get_uncompressed_serialized_bytes(
            *column, BeExecVersionManager::get_newest_version());
    std::unique_ptr<char[]> buf = std::make_unique<char[]>(size);
    auto* result = datatype_agg_state_count->serialize(*column, buf.get(),
                                                       BeExecVersionManager::get_newest_version());
    ASSERT_EQ(result, buf.get() + size);

    auto column2 = datatype_agg_state_count->create_column();
    datatype_agg_state_count->deserialize(buf.get(), &column2,
                                          BeExecVersionManager::get_newest_version());
    auto* column_res = assert_cast<ColumnFixedLengthObject*>(column2.get());
    ASSERT_EQ(column->size(), column_res->size());
    ASSERT_EQ(column->item_size(), column_res->item_size());
    for (size_t i = 0; i != column->size(); ++i) {
        auto expected = column->get_data_at(i);
        auto actual = column_res->get_data_at(i);
        ASSERT_EQ(expected.to_string(), actual.to_string());
        ASSERT_EQ(actual.size, sizeof(uint64_t));
        uint64_t decoded = 0;
        std::memcpy(&decoded, actual.data, sizeof(uint64_t));
        ASSERT_EQ(decoded, i);
    }
    helper->serialize_deserialize_assert(agg_state_cols, {datatype_agg_state_count});
    std::cout << "finish serialize deserialize test2" << std::endl;
}

INSTANTIATE_TEST_SUITE_P(Params, DataTypeAggStateTest, ::testing::Values(0, 1, 31));

} // namespace doris