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

#include "exec/sink/writer/deltalake/delta_write_validator.h"

#include <gtest/gtest.h>

#include <initializer_list>

#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_struct.h"
#include "delta_test_schema.h"

namespace doris::deltalake {
namespace {

ColumnPtr integers(std::initializer_list<UInt8> nulls) {
    auto values = ColumnInt32::create();
    values->get_data().resize(nulls.size());
    auto bitmap = ColumnUInt8::create();
    bitmap->get_data().assign(nulls.begin(), nulls.end());
    return ColumnNullable::create(std::move(values), std::move(bitmap));
}

ColumnPtr masked(ColumnPtr column, std::initializer_list<UInt8> nulls) {
    auto bitmap = ColumnUInt8::create();
    bitmap->get_data().assign(nulls.begin(), nulls.end());
    return ColumnNullable::create(std::move(column), std::move(bitmap));
}

void expect_null(const Status& status, const std::string& path) {
    EXPECT_EQ(status.code(), ErrorCode::DATA_QUALITY_ERROR);
    EXPECT_NE(status.to_string().find(path), std::string::npos) << status;
}

DataTypePtr nullable_int() {
    return make_nullable(std::make_shared<DataTypeInt32>());
}

TEST(DeltaWriteValidatorTest, RejectsRequiredTopLevelNullAndChecksConstants) {
    const auto schema = test::schema({test::field("id", TPrimitiveType::INT, false)});
    Block bad({{integers({0, 0xff}), nullable_int(), "id"}});
    expect_null(validate_write_block(schema, bad), "id");
    Block repeated_null({{ColumnConst::create(integers({1}), 7), nullable_int(), "id"}});
    expect_null(validate_write_block(schema, repeated_null), "id");
    Block repeated_value({{ColumnConst::create(integers({0}), 7), nullable_int(), "id"}});
    EXPECT_TRUE(validate_write_block(schema, repeated_value).ok());
}

TEST(DeltaWriteValidatorTest, StructMasksOnlyItsOwnNullRows) {
    auto payload = test::structure(test::field("payload", TPrimitiveType::STRUCT, true),
                                   {test::field("child", TPrimitiveType::INT, false)});
    auto type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {nullable_int()}, Strings {"child"}));
    auto check = [&](std::initializer_list<UInt8> nulls) {
        Columns children {integers({1, 0, 1})};
        Block block({{masked(ColumnStruct::create(std::move(children)), nulls), type, "payload"}});
        return validate_write_block(test::schema({payload}), block);
    };
    EXPECT_TRUE(check({1, 0, 1}).ok());
    expect_null(check({1, 0, 0}), "payload.child");
}

TEST(DeltaWriteValidatorTest, ArrayMasksElementsOfNullParents) {
    auto items = test::array(test::field("items", TPrimitiveType::ARRAY, true),
                             test::field("element", TPrimitiveType::INT, false));
    auto type = make_nullable(std::make_shared<DataTypeArray>(nullable_int()));
    auto check = [&](std::initializer_list<UInt8> nulls) {
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->get_data().assign({1, 3});
        Block block({{masked(ColumnArray::create(integers({1, 0, 0}), std::move(offsets)), nulls),
                      type, "items"}});
        return validate_write_block(test::schema({items}), block);
    };
    EXPECT_TRUE(check({1, 0}).ok());
    expect_null(check({0, 0}), "items.element");
}

TEST(DeltaWriteValidatorTest, MapEnforcesKeysAndRequiredValuesUnderVisibleParents) {
    // Even a map whose transmitted key is marked optional cannot have a NULL key.
    const auto map = test::map(test::field("attrs", TPrimitiveType::MAP, true),
                               test::field("key", TPrimitiveType::INT, true),
                               test::field("value", TPrimitiveType::INT, false));
    auto type = make_nullable(std::make_shared<DataTypeMap>(nullable_int(), nullable_int()));
    auto check = [&](std::initializer_list<UInt8> keys, std::initializer_list<UInt8> values) {
        auto offsets = ColumnMap::COffsets::create();
        offsets->get_data().assign({1, 2});
        auto entries = ColumnMap::create(integers(keys), integers(values), std::move(offsets));
        Block block({{masked(std::move(entries), {1, 0}), type, "attrs"}});
        return validate_write_block(test::schema({map}), block);
    };
    EXPECT_TRUE(check({1, 0}, {1, 0}).ok());
    expect_null(check({1, 1}, {1, 0}), "attrs.key");
    expect_null(check({1, 0}, {1, 1}), "attrs.value");
}

} // namespace
} // namespace doris::deltalake
