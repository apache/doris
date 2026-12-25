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

#include <limits>
#include <memory>

#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "exprs/function/simple_function_factory.h"
#include "testutil/column_helper.h"

namespace doris {

TEST(FunctionWidthBucketTest, width_bucket_nullable_inputs) {
    auto int64_type = std::make_shared<DataTypeInt64>();
    auto nullable_int64_type = make_nullable(int64_type);
    auto double_type = std::make_shared<DataTypeFloat64>();
    auto nullable_double_type = make_nullable(double_type);
    auto int8_type = std::make_shared<DataTypeInt8>();
    auto nullable_int8_type = make_nullable(int8_type);

    auto run_wb = [](Block& block, const DataTypePtr& return_type) {
        FunctionBasePtr func = SimpleFunctionFactory::instance().get_function(
                "width_bucket", block.get_columns_with_type_and_name(), return_type);
        EXPECT_NE(func, nullptr);
        block.insert({nullptr, return_type, "result"});
        return func->execute(nullptr, block, {0, 1, 2, 3}, 4, block.rows());
    };

    // Constant bounds and count need no row mask. Share the expression's map, even when
    // a bound is a non-NULL nullable constant.
    {
        auto expr_col = ColumnHelper::create_nullable_column<DataTypeInt64>({5, 9}, {0, 1});
        Block block;
        block.insert({expr_col, nullable_int64_type, "expr"});
        block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({0}), 2),
                      int64_type, "min"});
        block.insert({ColumnConst::create(
                              ColumnHelper::create_nullable_column<DataTypeInt64>({10}, {0}), 2),
                      nullable_int64_type, "max"});
        block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({10}), 2),
                      int64_type, "buckets"});

        Status st = run_wb(block, nullable_int64_type);
        ASSERT_TRUE(st.ok()) << st.to_string();
        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(4).column);
        EXPECT_EQ(res.get_null_map_column_ptr().get(),
                  assert_cast<const ColumnNullable&>(*expr_col).get_null_map_column_ptr().get());
        const auto& data = assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_EQ(data[0], 6);
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_EQ(data[1], 0);
    }

    // Mixed NULLs across expr, min, max (including masked min == max == 5 under NULL rows),
    // with nullable const num_buckets and shared input columns untouched.
    {
        auto expr_nested = ColumnHelper::create_column<DataTypeInt64>({5, 99, 3, 5, 10});
        ColumnPtr expr_col = ColumnNullable::create(
                expr_nested, ColumnHelper::create_column<DataTypeUInt8>({0, 1, 0, 0, 0}));
        auto min_col = ColumnHelper::create_nullable_column<DataTypeInt64>({0, 5, 5, 5, 0},
                                                                           {0, 0, 1, 0, 0});
        auto max_col = ColumnHelper::create_nullable_column<DataTypeInt64>({10, 5, 5, 5, 10},
                                                                           {0, 0, 0, 1, 0});
        ColumnPtr buckets_col = ColumnConst::create(
                ColumnHelper::create_nullable_column<DataTypeInt64>({10}, {0}), 5);

        Block block;
        block.insert({expr_col, nullable_int64_type, "expr"});
        block.insert({min_col, nullable_int64_type, "min"});
        block.insert({max_col, nullable_int64_type, "max"});
        block.insert({buckets_col, nullable_int64_type, "buckets"});

        Status st = run_wb(block, nullable_int64_type);
        ASSERT_TRUE(st.ok()) << st.to_string();

        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(4).column);
        const auto& res_data = assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_EQ(res_data[0], 6);
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_EQ(res_data[1], 0);
        EXPECT_TRUE(res.is_null_at(2));
        EXPECT_EQ(res_data[2], 0);
        EXPECT_TRUE(res.is_null_at(3));
        EXPECT_EQ(res_data[3], 0);
        EXPECT_FALSE(res.is_null_at(4));
        EXPECT_EQ(res_data[4], 11);
        EXPECT_EQ(assert_cast<const ColumnInt64&>(*expr_nested).get_data()[1], 99);
        EXPECT_FALSE(expr_col->is_null_at(2));
        EXPECT_FALSE(expr_col->is_null_at(3));
    }

    // DOUBLE overload with masked NaN / equal bounds under NULL rows.
    {
        const double nan = std::numeric_limits<double>::quiet_NaN();
        auto expr_col =
                ColumnHelper::create_nullable_column<DataTypeFloat64>({5.0, nan, 2.5}, {0, 1, 0});
        auto min_col =
                ColumnHelper::create_nullable_column<DataTypeFloat64>({0.0, 5.0, 0.0}, {0, 0, 0});
        auto max_col =
                ColumnHelper::create_nullable_column<DataTypeFloat64>({10.0, 5.0, 10.0}, {0, 0, 1});
        ColumnPtr buckets_col =
                ColumnConst::create(ColumnHelper::create_column<DataTypeInt8>({10}), 3);

        Block block;
        block.insert({expr_col, nullable_double_type, "expr"});
        block.insert({min_col, nullable_double_type, "min"});
        block.insert({max_col, nullable_double_type, "max"});
        block.insert({buckets_col, int8_type, "buckets"});

        Status st = run_wb(block, nullable_int64_type);
        ASSERT_TRUE(st.ok()) << st.to_string();

        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(4).column);
        const auto& res_data = assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_EQ(res_data[0], 6);
        EXPECT_TRUE(res.is_null_at(1));
        EXPECT_EQ(res_data[1], 0);
        EXPECT_TRUE(res.is_null_at(2));
        EXPECT_EQ(res_data[2], 0);
    }

    // Preserve 4.1 behavior when integer division gives a zero bucket width.
    {
        Block block;
        block.insert({ColumnHelper::create_nullable_column<DataTypeInt64>({5, 1}, {0, 1}),
                      nullable_int64_type, "expr"});
        block.insert({ColumnConst::create(ColumnInt64::create(1, 0), 2), int64_type, "min"});
        block.insert({ColumnConst::create(ColumnInt64::create(1, 10), 2), int64_type, "max"});
        block.insert({ColumnConst::create(ColumnInt64::create(1, 20), 2), int64_type, "buckets"});
        auto status = run_wb(block, nullable_int64_type);
        ASSERT_TRUE(status.ok()) << status;
        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(4).column);
        EXPECT_FALSE(res.is_null_at(0));
        EXPECT_EQ(res.get_nested_column().get_int(0), 0);
        EXPECT_TRUE(res.is_null_at(1));
    }

    // A full-range BIGINT interval needs 64 unsigned bits for the width.
    {
        constexpr auto lo = std::numeric_limits<int64_t>::min();
        constexpr auto hi = std::numeric_limits<int64_t>::max();
        auto expr = ColumnHelper::create_nullable_column<DataTypeInt64>({lo, -1, 0, hi - 1, hi, 0},
                                                                        {0, 0, 0, 0, 0, 1});
        Block block;
        block.insert({expr, nullable_int64_type, "expr"});
        block.insert({ColumnConst::create(ColumnInt64::create(1, lo), 6), int64_type, "min"});
        block.insert({ColumnConst::create(ColumnInt64::create(1, hi), 6), int64_type, "max"});
        block.insert({ColumnConst::create(ColumnInt64::create(1, 10), 6), int64_type, "buckets"});
        auto status = run_wb(block, nullable_int64_type);
        ASSERT_TRUE(status.ok()) << status;
        const auto& res = assert_cast<const ColumnNullable&>(*block.get_by_position(4).column);
        const auto& data = assert_cast<const ColumnInt64&>(res.get_nested_column()).get_data();
        EXPECT_EQ(data[0], 1);
        EXPECT_EQ(data[1], 5);
        EXPECT_EQ(data[2], 6);
        EXPECT_EQ(data[3], 10);
        EXPECT_EQ(data[4], 11);
        EXPECT_TRUE(res.is_null_at(5));
    }

    // Only a single all-NULL argument can bypass validation of the bucket count.
    // The first two masks also cover every row when combined.
    {
        auto expr = ColumnHelper::create_nullable_column<DataTypeInt64>({1, 2}, {1, 0});
        auto lo = ColumnHelper::create_nullable_column<DataTypeInt64>({0, 0}, {0, 1});
        for (bool all_null : {true, false}) {
            auto hi = ColumnHelper::create_nullable_column<DataTypeInt64>(
                    {10, 10}, {1, static_cast<UInt8>(all_null)});
            Block block;
            block.insert({expr, nullable_int64_type, "expr"});
            block.insert({lo, nullable_int64_type, "min"});
            block.insert({hi, nullable_int64_type, "max"});
            block.insert(
                    {ColumnConst::create(ColumnInt64::create(1, 0), 2), int64_type, "buckets"});

            auto status = run_wb(block, nullable_int64_type);
            if (all_null) {
                ASSERT_TRUE(status.ok()) << status;
                EXPECT_TRUE(block.get_by_position(4).column->only_null());
            } else {
                EXPECT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>()) << status;
            }
            EXPECT_FALSE(expr->is_null_at(1));
            EXPECT_FALSE(lo->is_null_at(0));
        }
    }

    // All-NULL constant num_buckets short-circuits to all-NULL without failing num_buckets <= 0.
    {
        auto expr_col = ColumnHelper::create_column<DataTypeFloat64>({1.0, 2.0});
        ColumnPtr min_col =
                ColumnConst::create(ColumnHelper::create_column<DataTypeFloat64>({0.0}), 2);
        ColumnPtr max_col =
                ColumnConst::create(ColumnHelper::create_column<DataTypeFloat64>({10.0}), 2);
        ColumnPtr buckets_col = ColumnConst::create(
                ColumnHelper::create_nullable_column<DataTypeInt8>({0}, {1}), 2);

        Block block;
        block.insert({expr_col, double_type, "expr"});
        block.insert({min_col, double_type, "min"});
        block.insert({max_col, double_type, "max"});
        block.insert({buckets_col, nullable_int8_type, "buckets"});

        Status st = run_wb(block, nullable_int64_type);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_TRUE(block.get_by_position(4).column->only_null());
        EXPECT_EQ(block.get_by_position(4).column->size(), 2);
    }

    // Empty 0-row batch returns empty nullable column.
    {
        Block block;
        block.insert({nullable_int64_type->create_column(), nullable_int64_type, "expr"});
        block.insert({int64_type->create_column(), int64_type, "min"});
        block.insert({int64_type->create_column(), int64_type, "max"});
        block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeInt64>({5}), 0),
                      int64_type, "buckets"});

        Status st = run_wb(block, nullable_int64_type);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(block.get_by_position(4).column->size(), 0);
        EXPECT_TRUE(is_column_nullable(*block.get_by_position(4).column));
    }
}

} // namespace doris
