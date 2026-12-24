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

#include "exec/operator/groupjoin_operator_utils.h"

#include <gtest/gtest.h>

#include "core/column/column_nullable.h"
#include "core/data_type/data_type_number.h"
#include "testutil/column_helper.h"

namespace doris {
namespace {

TPlanNode make_group_join_plan_node() {
    TGroupJoinAggFunction aggregate;
    aggregate.__set_aggregate_function(TExpr {});
    aggregate.__set_input_side(TGroupJoinAggSide::PROBE);
    TGroupJoinNode group_join;
    group_join.__set_join_op(TJoinOp::INNER_JOIN);
    group_join.__set_eq_join_conjuncts({TEqJoinCondition {}});
    group_join.__set_grouping_exprs({TExpr {}});
    group_join.__set_aggregate_functions({aggregate});
    group_join.__set_agg_output_mode(TGroupJoinAggOutputMode::FINAL_RESULT);
    group_join.__set_output_tuple_id(0);
    TPlanNode node;
    node.__set_group_join_node(group_join);
    return node;
}

} // namespace

TEST(GroupJoinOperatorUtilsTest, RejectsNodeWithoutOutputTupleId) {
    auto node = make_group_join_plan_node();
    ASSERT_TRUE(groupjoin::validate_group_join_node(node).ok());
    node.group_join_node.__isset.output_tuple_id = false;

    const auto status = groupjoin::validate_group_join_node(node);

    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("output_tuple_id"), std::string::npos) << status;
}

TEST(GroupJoinOperatorUtilsTest, RejectsNodeWithoutAggregateFunctions) {
    auto node = make_group_join_plan_node();
    node.group_join_node.__set_aggregate_functions({});

    const auto status = groupjoin::validate_group_join_node(node);

    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("at least one aggregate function"), std::string::npos)
            << status;
}

TEST(GroupJoinOperatorUtilsTest, ExtractKeyColumnsBuildsCombinedNullMap) {
    auto key0 = ColumnHelper::create_nullable_column<DataTypeInt32>({1, 2, 3, 4}, {0, 1, 0, 0});
    auto key1 = ColumnHelper::create_nullable_column<DataTypeInt32>({10, 20, 30, 40}, {0, 0, 1, 0});
    std::vector<ColumnPtr> key_columns_holder {key0, key1};

    ColumnRawPtrs key_not_nullable_columns;
    ColumnUInt8::MutablePtr null_map_column;
    ASSERT_TRUE(groupjoin::extract_key_columns(4, key_columns_holder, key_not_nullable_columns,
                                               null_map_column)
                        .ok());

    ASSERT_TRUE(null_map_column.get() != nullptr);
    ASSERT_EQ(key_not_nullable_columns.size(), 2);
    EXPECT_EQ(key_not_nullable_columns[0],
              &assert_cast<const ColumnNullable&>(*key0).get_nested_column());
    EXPECT_EQ(key_not_nullable_columns[1],
              &assert_cast<const ColumnNullable&>(*key1).get_nested_column());

    const auto& null_map = null_map_column->get_data();
    ASSERT_EQ(null_map.size(), 4);
    EXPECT_EQ(null_map[0], 0);
    EXPECT_EQ(null_map[1], 1);
    EXPECT_EQ(null_map[2], 1);
    EXPECT_EQ(null_map[3], 0);
}

TEST(GroupJoinOperatorUtilsTest, RejectsUnknownAggregateInputSide) {
    auto node = make_group_join_plan_node();
    node.group_join_node.aggregate_functions.front().__set_input_side(
            static_cast<TGroupJoinAggSide::type>(3));
    const auto status = groupjoin::validate_group_join_node(node);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("aggregate input side"), std::string::npos) << status;
}

TEST(GroupJoinOperatorUtilsTest, RejectsAggregateWithoutInputSide) {
    auto node = make_group_join_plan_node();
    node.group_join_node.aggregate_functions.front().__isset.input_side = false;

    const auto status = groupjoin::validate_group_join_node(node);

    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("input_side"), std::string::npos) << status;
}

} // namespace doris
