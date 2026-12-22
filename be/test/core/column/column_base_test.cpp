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
#include <gtest/gtest.h>

#include <vector>

#include "common/exception.h"
#include "core/column/column_array.h"
#include "core/column/column_decimal.h"
#include "core/column/column_map.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_number.h"
#include "testutil/column_helper.h"

namespace doris {

TEST(ColumnBaseTest, InsertZeroCopies) {
    auto check = [](MutableColumnPtr src) {
        auto dst = src->clone_empty();
        dst->insert_many_from(*src, 0, 0);
        EXPECT_TRUE(dst->empty());

        src->insert_default();
        dst->insert_many_from(*src, 0, 1);
        dst->insert_many_from(*src, src->size(), 0);
        ASSERT_EQ(dst->size(), 1);
        EXPECT_EQ(dst->compare_at(0, 0, *src, 1), 0);
    };
    ASSERT_NO_FATAL_FAILURE(check(ColumnInt32::create()));
    ASSERT_NO_FATAL_FAILURE(check(ColumnDecimal32::create(0, 2)));
}

static void check_empty_collection_insert(MutableColumnPtr src) {
    auto dst = src->clone_empty();
    dst->insert_range_from_ignore_overflow(*src, 0, 0);
    EXPECT_TRUE(dst->empty());
    EXPECT_THROW(dst->insert_range_from_ignore_overflow(*src, 1, 0), Exception);

    src->insert_default();
    dst->insert_range_from_ignore_overflow(*src, 0, 1);
    dst->insert_range_from_ignore_overflow(*src, src->size(), 0);
    ASSERT_EQ(dst->size(), 1);
    EXPECT_EQ(dst->compare_at(0, 0, *src, 1), 0);
}

TEST(ColumnBaseTest, InsertEmptyRangeAndEmptyCollection) {
    ASSERT_NO_FATAL_FAILURE(
            check_empty_collection_insert(ColumnArray::create(ColumnInt32::create())));
    ASSERT_NO_FATAL_FAILURE(check_empty_collection_insert(ColumnMap::create(
            ColumnInt32::create(), ColumnInt32::create(), ColumnMap::COffsets::create())));
}

TEST(ColumnBaseTest, TestCompare_internal) {
    auto column_data1 = ColumnHelper::create_nullable_column<DataTypeInt64>(
            {
                    1,
                    2,
                    3,
            },
            {false, false, false});
    auto column_offset1 = ColumnArray::ColumnOffsets::create();
    column_offset1->insert_value(3);
    auto column_array1 = ColumnArray::create(column_data1, std::move(column_offset1));

    auto column_data2 = ColumnHelper::create_nullable_column<DataTypeInt64>(
            {
                    3,
                    2,
                    1,
            },
            {false, false, false});
    auto column_offset2 = ColumnArray::ColumnOffsets::create();
    column_offset2->insert_value(3);
    auto column_array2 = ColumnArray::create(column_data2, std::move(column_offset2));

    std::vector<uint8_t> cmp_res = {0};
    std::vector<uint8_t> filter(3, 0);
    column_array1->compare_internal(0, *column_array2, 0, 1, cmp_res, filter.data());

    EXPECT_EQ(cmp_res.size(), 1);
    EXPECT_EQ(cmp_res[0], 1);
}

TEST(ColumnBaseTest, TestCompare_internal2) {
    auto column_data1 = ColumnHelper::create_nullable_column<DataTypeInt64>(
            {
                    1,
                    2,
                    3,
            },
            {false, false, false});
    auto column_offset1 = ColumnArray::ColumnOffsets::create();
    column_offset1->insert_value(3);
    auto column_array1 = ColumnArray::create(column_data1, std::move(column_offset1));

    auto column_data2 = ColumnHelper::create_nullable_column<DataTypeInt64>(
            {
                    3,
                    2,
                    1,
            },
            {false, false, false});
    auto column_offset2 = ColumnArray::ColumnOffsets::create();
    column_offset2->insert_value(3);
    auto column_array2 = ColumnArray::create(column_data2, std::move(column_offset2));

    std::vector<uint8_t> cmp_res = {0};
    std::vector<uint8_t> filter(3, 0);
    column_array1->compare_internal(0, *column_array2, 0, -1, cmp_res, filter.data());

    EXPECT_EQ(cmp_res.size(), 1);
    EXPECT_EQ(cmp_res[0], 1);
}
} // namespace doris