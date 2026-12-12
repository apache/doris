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

#include "format_v2/expr/iceberg_residual_predicate.h"

#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_varbinary.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"

namespace doris::format {
namespace {

ColumnWithTypeAndName make_nullable_int32_col(const std::string& name,
                                              const std::vector<std::optional<int32_t>>& values) {
    auto data = ColumnInt32::create();
    auto null_map = ColumnUInt8::create();
    for (const auto& v : values) {
        if (v.has_value()) {
            data->insert_value(*v);
            null_map->insert_value(0);
        } else {
            data->insert_value(0);
            null_map->insert_value(1);
        }
    }
    return {ColumnNullable::create(std::move(data), std::move(null_map)),
            make_nullable(std::make_shared<DataTypeInt32>()), name};
}

ColumnPtr make_int32_lit_col(const std::vector<int32_t>& values) {
    auto col = ColumnInt32::create();
    for (int32_t v : values) {
        col->insert_value(v);
    }
    return col;
}

std::vector<uint8_t> run_predicate(IcebergResidualPredicate::CompiledNode root,
                                   std::vector<IcebergResidualPredicate::CompiledNode> extra_nodes,
                                   std::vector<VExprSPtr> children, Block* block) {
    std::vector<IcebergResidualPredicate::CompiledNode> nodes;
    nodes.push_back(std::move(root));
    for (auto& n : extra_nodes) {
        nodes.push_back(std::move(n));
    }
    auto expr = IcebergResidualPredicate::create_shared(std::move(nodes));
    for (auto& c : children) {
        expr->add_child(std::move(c));
    }
    auto ctx = VExprContext::create_shared(std::move(expr));
    RuntimeState state;
    RowDescriptor row_desc;
    EXPECT_TRUE(ctx->prepare(&state, row_desc).ok());
    EXPECT_TRUE(ctx->open(&state).ok());
    int result_id = -1;
    EXPECT_TRUE(ctx->root()->execute(ctx.get(), block, &result_id).ok());
    const auto& col = assert_cast<const ColumnUInt8&>(*block->get_by_position(result_id).column);
    std::vector<uint8_t> out(col.get_data().begin(), col.get_data().end());
    block->erase(result_id);
    return out;
}

TEST(IcebergResidualPredicateTest, IcebergEvaluatorNullOrdering) {
    Block block;
    block.insert(make_nullable_int32_col("id", {1, 2, 3, std::nullopt}));
    auto slot = VSlotRef::create_shared(0, 0, -1, block.get_by_position(0).type, "id");

    // Iceberg Evaluator orders NULL before literals. Only row 3 fails id <= 2.
    IcebergResidualPredicate::CompiledNode le;
    le.op = TIcebergResidualOp::LT_EQ;
    le.column_expr_index = 0;
    le.literal_column = make_int32_lit_col({2});
    EXPECT_EQ(run_predicate(le, {}, {slot}, &block), (std::vector<uint8_t> {0, 0, 1, 0}));

    // NOT(id <= 2): only row 3 survives.
    IcebergResidualPredicate::CompiledNode not_node;
    not_node.op = TIcebergResidualOp::NOT;
    not_node.children = {1};
    EXPECT_EQ(run_predicate(not_node, {le}, {slot}, &block), (std::vector<uint8_t> {1, 1, 0, 1}));

    // OR(id <= 2, IS_NULL(id)): rows 1, 2, NULL survive; row 3 filtered out.
    IcebergResidualPredicate::CompiledNode is_null;
    is_null.op = TIcebergResidualOp::IS_NULL;
    is_null.column_expr_index = 0;
    IcebergResidualPredicate::CompiledNode or_node;
    or_node.op = TIcebergResidualOp::OR;
    or_node.children = {1, 2};
    EXPECT_EQ(run_predicate(or_node, {le, is_null}, {slot}, &block),
              (std::vector<uint8_t> {0, 0, 1, 0}));
}

TEST(IcebergResidualPredicateTest, InNotInAndFloatNan) {
    Block block;
    block.insert(make_nullable_int32_col("id", {1, 2, 3, std::nullopt}));
    auto slot = VSlotRef::create_shared(0, 0, -1, block.get_by_position(0).type, "id");

    IcebergResidualPredicate::CompiledNode in_node;
    in_node.op = TIcebergResidualOp::IN;
    in_node.column_expr_index = 0;
    in_node.literal_column = make_int32_lit_col({2, 3});
    EXPECT_EQ(run_predicate(in_node, {}, {slot}, &block), (std::vector<uint8_t> {1, 0, 0, 1}));

    IcebergResidualPredicate::CompiledNode not_in;
    not_in.op = TIcebergResidualOp::NOT_IN;
    not_in.column_expr_index = 0;
    not_in.literal_column = make_int32_lit_col({2, 3});
    EXPECT_EQ(run_predicate(not_in, {}, {slot}, &block), (std::vector<uint8_t> {0, 1, 1, 0}));

    // Float NaN: NaN != 1.0 is TRUE (survives), NaN <= 1.0 is FALSE (filtered).
    auto fcol = ColumnFloat64::create();
    fcol->insert_value(1.0);
    fcol->insert_value(std::numeric_limits<double>::quiet_NaN());
    fcol->insert_value(2.0);
    Block fblock;
    fblock.insert({std::move(fcol), std::make_shared<DataTypeFloat64>(), "f"});
    auto fslot = VSlotRef::create_shared(0, 0, -1, fblock.get_by_position(0).type, "f");
    auto flit = ColumnFloat64::create();
    flit->insert_value(1.0);
    ColumnPtr flit_col = std::move(flit);

    IcebergResidualPredicate::CompiledNode fle;
    fle.op = TIcebergResidualOp::LT_EQ;
    fle.column_expr_index = 0;
    fle.literal_column = flit_col;
    EXPECT_EQ(run_predicate(fle, {}, {fslot}, &fblock), (std::vector<uint8_t> {0, 1, 1}));

    fle.op = TIcebergResidualOp::GT;
    EXPECT_EQ(run_predicate(fle, {}, {fslot}, &fblock), (std::vector<uint8_t> {1, 0, 0}));

    IcebergResidualPredicate::CompiledNode fne;
    fne.op = TIcebergResidualOp::NOT_EQ;
    fne.column_expr_index = 0;
    fne.literal_column = flit_col;
    EXPECT_EQ(run_predicate(fne, {}, {fslot}, &fblock), (std::vector<uint8_t> {1, 0, 0}));
}

TEST(IcebergResidualPredicateTest, SignedZerosAreDistinct) {
    auto values = ColumnFloat64::create();
    values->insert_value(-0.0);
    values->insert_value(0.0);
    Block block;
    block.insert({std::move(values), std::make_shared<DataTypeFloat64>(), "f"});
    auto slot = VSlotRef::create_shared(0, 0, -1, block.get_by_position(0).type, "f");
    auto literal = ColumnFloat64::create();
    literal->insert_value(0.0);
    IcebergResidualPredicate::CompiledNode eq;
    eq.op = TIcebergResidualOp::EQ;
    eq.column_expr_index = 0;
    eq.literal_column = std::move(literal);
    EXPECT_EQ(run_predicate(eq, {}, {slot}, &block), (std::vector<uint8_t> {1, 0}));
}

TEST(IcebergResidualPredicateTest, CrossBinaryStorageClassComparison) {
    auto vcol = ColumnVarbinary::create();
    std::string a = "abc";
    std::string b = "abd";
    vcol->insert_data(a.data(), a.size());
    vcol->insert_data(b.data(), b.size());
    Block block;
    block.insert({std::move(vcol), std::make_shared<DataTypeVarbinary>(), "bin"});
    auto slot = VSlotRef::create_shared(0, 0, -1, block.get_by_position(0).type, "bin");

    auto slit = ColumnString::create();
    slit->insert_data(a.data(), a.size());

    IcebergResidualPredicate::CompiledNode eq;
    eq.op = TIcebergResidualOp::EQ;
    eq.column_expr_index = 0;
    eq.literal_column = std::move(slit);
    EXPECT_EQ(run_predicate(eq, {}, {slot}, &block), (std::vector<uint8_t> {0, 1}));
}

} // namespace
} // namespace doris::format
