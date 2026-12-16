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

#pragma once

#include <cstddef>
#include <string>
#include <vector>

#include "common/status.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "exprs/function_context.h"
#include "exprs/vexpr.h"
#include "gen_cpp/PlanNodes_types.h"

namespace doris {
class Block;
class RowDescriptor;
class RuntimeState;
class VExprContext;
} // namespace doris

namespace doris::format {

// Evaluates a per-file Iceberg REST server-side scan planning residual expression tree inside
// FileScanRequest::delete_conjuncts. Returns a non-nullable Bool column where TRUE (1) means the
// row fails the residual. Server filters follow the Iceberg Java Evaluator; SQL predicates
// retain their own NULL semantics in the ordinary conjuncts.
class IcebergResidualPredicate final : public VExpr {
    ENABLE_FACTORY_CREATOR(IcebergResidualPredicate);

public:
    struct CompiledNode {
        TIcebergResidualOp::type op = TIcebergResidualOp::ALWAYS_TRUE;
        std::vector<size_t> children;
        size_t column_expr_index = 0;
        DataTypePtr comparison_type;
        ColumnPtr literal_column;
    };

    explicit IcebergResidualPredicate(std::vector<CompiledNode> nodes);
    ~IcebergResidualPredicate() override = default;

    Status execute(VExprContext* context, Block* block, int* result_column_id) const override;
    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override;
    Status prepare(RuntimeState* state, const RowDescriptor& desc, VExprContext* context) override;
    Status open(RuntimeState* state, VExprContext* context,
                FunctionContext::FunctionStateScope scope) override;
    void close(VExprContext* context, FunctionContext::FunctionStateScope scope) override;
    std::string debug_string() const override;
    uint64_t get_digest(uint64_t seed) const override { return 0; }
    const std::string& expr_name() const override { return _expr_name; }

private:
    Status _eval_node(size_t node_idx, const std::vector<ColumnPtr>& evaluated_columns,
                      size_t count, std::vector<uint8_t>* out_states) const;

    std::string _expr_name;
    std::vector<CompiledNode> _nodes;
};

} // namespace doris::format
