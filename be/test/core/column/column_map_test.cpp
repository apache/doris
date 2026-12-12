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

#include "core/column/column_map.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <initializer_list>
#include <iostream>

#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date.h"
#include "core/data_type/data_type_date_time.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/field.h"
#include "core/types.h"

namespace doris {

class ColumnMapTest : public ::testing::Test {
protected:
    void SetUp() override {}

    void TearDown() override {}
};

TEST_F(ColumnMapTest, XxHashPreservesMapBoundariesAndSkipsMaskedRows) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto column = DataTypeMap(int_type, int_type).create_column();
    auto insert_map = [&](std::initializer_list<int> keys, std::initializer_list<int> values) {
        auto make_array = [](std::initializer_list<int> entries) {
            Array fields;
            for (int entry : entries) {
                fields.push_back(Field::create_field<TYPE_INT>(entry));
            }
            return Field::create_field<TYPE_ARRAY>(std::move(fields));
        };
        column->insert(Field::create_field<TYPE_MAP>(Map {make_array(keys), make_array(values)}));
    };
    insert_map({1}, {2});
    insert_map({3, 5}, {4, 6});
    insert_map({1, 2}, {3, 5});
    insert_map({4}, {6});

    auto hash_range = [&](size_t start, size_t end, const uint8_t* null_map = nullptr) {
        uint64_t hash = 42;
        column->update_xxHash_with_value(start, end, hash, null_map);
        return hash;
    };

    EXPECT_NE(hash_range(0, 2), hash_range(2, 4));
    const uint8_t mask[] = {1, 0, 1, 1};
    EXPECT_EQ(hash_range(0, 4, mask), hash_range(1, 2));
}

} // namespace doris
