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

#include "core/data_type_serde/orc_serde_utils.h"

#include <gtest/gtest.h>

#include "core/assert_cast.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_struct.h"

namespace doris {
namespace {

TEST(OrcSerdeUtilsTest, PresenceAppendsSelectedRowsWithoutReadingValues) {
    const auto physical = orc::Type::buildTypeFromString("struct<x:int>");
    const auto selected = orc::createStructType();
    orc::StructVectorBatch batch(4, *orc::getDefaultPool());
    batch.numElements = 4;
    batch.hasNulls = true;
    batch.notNull[0] = 1;
    batch.notNull[1] = 0;
    batch.notNull[2] = 1;
    batch.notNull[3] = 0;
    std::vector<size_t> rows {1, 2, 3};
    OrcDecodedColumnView view {.file_type = physical.get(),
                               .selected_type = selected.get(),
                               .batch = &batch,
                               .rows = 4,
                               .selected_rows = &rows};
    const auto type = make_nullable(std::make_shared<DataTypeUInt8>());
    auto column = type->create_column();
    const auto serde = type->get_serde();
    ASSERT_TRUE(orc_serde_utils::read_orc_column(serde, column, view).ok());
    rows.clear();
    ASSERT_TRUE(orc_serde_utils::read_orc_column(serde, column, view).ok());
    ASSERT_EQ(column->size(), 3);

    // A subsequent batch with no PRESENT stream cannot inherit the previous nulls.
    batch.hasNulls = false;
    rows = {1, 3};
    ASSERT_TRUE(orc_serde_utils::read_orc_column(serde, column, view).ok());
    ASSERT_EQ(column->size(), 5);
    const auto& result = assert_cast<const ColumnNullable&>(*column);
    EXPECT_EQ(result.get_nested_column().size(), 5);
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_FALSE(result.is_null_at(1));
    EXPECT_TRUE(result.is_null_at(2));
    EXPECT_FALSE(result.is_null_at(3));
    EXPECT_FALSE(result.is_null_at(4));
}

TEST(OrcSerdeUtilsTest, MapSelectionUsesEntryOffsetsForStructPresence) {
    const auto physical = orc::Type::buildTypeFromString("map<int,struct<x:int>>");
    const auto selected =
            orc::createMapType(orc::createPrimitiveType(orc::INT), orc::createStructType());
    auto& pool = *orc::getDefaultPool();
    orc::MapVectorBatch batch(3, pool);
    batch.numElements = 3;
    batch.offsets[0] = 0;
    batch.offsets[1] = 1;
    batch.offsets[2] = 1;
    batch.offsets[3] = 3;
    auto keys = std::make_unique<orc::LongVectorBatch>(3, pool);
    keys->numElements = 3;
    keys->data[0] = 10;
    keys->data[1] = 20;
    keys->data[2] = 30;
    batch.keys = std::move(keys);
    batch.elements = std::make_unique<orc::StructVectorBatch>(3, pool);
    batch.elements->numElements = 3;
    batch.elements->hasNulls = true;
    batch.elements->notNull[0] = 1;
    batch.elements->notNull[1] = 0;
    batch.elements->notNull[2] = 1;

    // Keep an empty map followed by a map with two values, the first a NULL struct.
    const std::vector<size_t> rows {1, 2};
    const OrcDecodedColumnView view {.file_type = physical.get(),
                                     .selected_type = selected.get(),
                                     .batch = &batch,
                                     .rows = 3,
                                     .selected_rows = &rows};
    const DataTypeMap type(make_nullable(std::make_shared<DataTypeInt32>()),
                           make_nullable(std::make_shared<DataTypeUInt8>()));
    auto column = type.create_column();
    ASSERT_TRUE(orc_serde_utils::read_orc_column(type.get_serde(), column, view).ok());
    const auto& result = assert_cast<const ColumnMap&>(*column);
    ASSERT_EQ(result.size(), 2);
    EXPECT_EQ(result.get_offsets()[0], 0);
    EXPECT_EQ(result.get_offsets()[1], 2);
    const auto& k = assert_cast<const ColumnNullable&>(*result.get_keys_ptr());
    EXPECT_EQ(assert_cast<const ColumnInt32&>(k.get_nested_column()).get_element(0), 20);
    ASSERT_EQ(result.get_values_ptr()->size(), 2);
    EXPECT_TRUE(result.get_values_ptr()->is_null_at(0));
    EXPECT_FALSE(result.get_values_ptr()->is_null_at(1));
}

TEST(OrcSerdeUtilsTest, NestedStructPresenceAndBooleanSiblingDecodeIndependently) {
    const auto physical =
            orc::Type::buildTypeFromString("struct<child:struct<x:int>,flag:boolean>");
    auto selected = orc::createStructType();
    selected->addStructField("child", orc::createStructType());
    selected->addStructField("flag", orc::createPrimitiveType(orc::BOOLEAN));
    auto data = selected->createRowBatch(2, *orc::getDefaultPool(), false, false);
    auto& batch = dynamic_cast<orc::StructVectorBatch&>(*data);
    batch.numElements = 2;
    auto& child = *batch.fields[0];
    child.numElements = 2;
    child.hasNulls = true;
    child.notNull[0] = 0;
    child.notNull[1] = 1;
    auto& flag = dynamic_cast<orc::LongVectorBatch&>(*batch.fields[1]);
    flag.numElements = 2;
    flag.data[0] = 1;
    flag.data[1] = 0;

    const OrcDecodedColumnView view {.file_type = physical.get(),
                                     .selected_type = selected.get(),
                                     .batch = &batch,
                                     .rows = 2};
    const auto byte = make_nullable(std::make_shared<DataTypeUInt8>());
    const DataTypeStruct type(DataTypes {byte, byte}, Strings {"child", "flag"});
    auto column = type.create_column();
    ASSERT_TRUE(orc_serde_utils::read_orc_column(type.get_serde(), column, view).ok());
    const auto& result = assert_cast<const ColumnStruct&>(*column);
    ASSERT_EQ(result.size(), 2);
    EXPECT_TRUE(result.get_column(0).is_null_at(0));
    EXPECT_FALSE(result.get_column(0).is_null_at(1));
    const auto& flags = assert_cast<const ColumnNullable&>(result.get_column(1));
    EXPECT_EQ(assert_cast<const ColumnUInt8&>(flags.get_nested_column()).get_element(0), 1);
    EXPECT_EQ(assert_cast<const ColumnUInt8&>(flags.get_nested_column()).get_element(1), 0);
}

} // namespace
} // namespace doris
