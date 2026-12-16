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

#include <gen_cpp/Exprs_types.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <sstream>
#include <utility>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"

namespace doris::format {
namespace iceberg_residual_detail {

constexpr uint8_t kFalse = 0;
constexpr uint8_t kTrue = 1;
// Iceberg Evaluator uses the Java Float/Double total order, including NaN and signed zero.
template <typename T>
int compare_floating(T a, T b) {
    if (std::isnan(a) || std::isnan(b)) {
        return static_cast<int>(std::isnan(a)) - static_cast<int>(std::isnan(b));
    }
    if (a == b) {
        return static_cast<int>(std::signbit(b)) - static_cast<int>(std::signbit(a));
    }
    return a < b ? -1 : 1;
}

int compare_non_null_values(const IColumn& lhs, size_t lhs_row, const IColumn& rhs,
                            size_t rhs_row) {
    if (const auto* f32 = check_and_get_column<ColumnFloat32>(lhs)) {
        return compare_floating(f32->get_data()[lhs_row],
                                assert_cast<const ColumnFloat32&>(rhs).get_data()[rhs_row]);
    }
    if (const auto* f64 = check_and_get_column<ColumnFloat64>(lhs)) {
        return compare_floating(f64->get_data()[lhs_row],
                                assert_cast<const ColumnFloat64&>(rhs).get_data()[rhs_row]);
    }
    if (const auto* uuid = check_and_get_column<ColumnUUID>(lhs)) {
        // java.util.UUID compares two signed longs, high half first. Flip both sign
        // bits to obtain the same order with the native unsigned 128-bit carrier.
        constexpr UUIDValueType sign_bits = (UUIDValueType {1} << 127) | (UUIDValueType {1} << 63);
        const auto a = uuid->get_data()[lhs_row] ^ sign_bits;
        const auto b = assert_cast<const ColumnUUID&>(rhs).get_data()[rhs_row] ^ sign_bits;
        return (a > b) - (a < b);
    }
    const bool lhs_binary = check_and_get_column<ColumnString>(lhs) != nullptr ||
                            check_and_get_column<ColumnVarbinary>(lhs) != nullptr;
    const bool rhs_binary = check_and_get_column<ColumnString>(rhs) != nullptr ||
                            check_and_get_column<ColumnVarbinary>(rhs) != nullptr;
    if (lhs_binary && rhs_binary) {
        return lhs.get_data_at(lhs_row).compare(rhs.get_data_at(rhs_row));
    }
    return lhs.compare_at(lhs_row, rhs_row, rhs, -1);
}

bool eval_comparison_op(TIcebergResidualOp::type op, int cmp) {
    switch (op) {
    case TIcebergResidualOp::EQ:
        return cmp == 0;
    case TIcebergResidualOp::NOT_EQ:
        return cmp != 0;
    case TIcebergResidualOp::LT:
        return cmp < 0;
    case TIcebergResidualOp::LT_EQ:
        return cmp <= 0;
    case TIcebergResidualOp::GT:
        return cmp > 0;
    case TIcebergResidualOp::GT_EQ:
        return cmp >= 0;
    default:
        return false;
    }
}

void unwrap_column(const ColumnPtr& col, const IColumn** data_col, const NullMap** null_map) {
    if (col->is_nullable()) {
        const auto& nullable = assert_cast<const ColumnNullable&>(*col);
        *data_col = &nullable.get_nested_column();
        *null_map = &nullable.get_null_map_data();
    } else {
        *data_col = col.get();
        *null_map = nullptr;
    }
}

} // namespace iceberg_residual_detail

IcebergResidualPredicate::IcebergResidualPredicate(std::vector<CompiledNode> nodes)
        : _expr_name("IcebergResidualPredicate"), _nodes(std::move(nodes)) {
    _node_type = TExprNodeType::PREDICATE;
    _opcode = TExprOpcode::DELETE;
    _data_type = std::make_shared<DataTypeBool>();
}

Status IcebergResidualPredicate::prepare(RuntimeState* state, const RowDescriptor& desc,
                                         VExprContext* context) {
    RETURN_IF_ERROR_OR_PREPARED(VExpr::prepare(state, desc, context));
    _expr_name = "IcebergResidualPredicate";
    _prepare_finished = true;
    return Status::OK();
}

Status IcebergResidualPredicate::open(RuntimeState* state, VExprContext* context,
                                      FunctionContext::FunctionStateScope scope) {
    DCHECK(_prepare_finished);
    for (auto& child : _children) {
        RETURN_IF_ERROR(child->open(state, context, scope));
    }
    if (scope == FunctionContext::FunctionStateScope::FRAGMENT_LOCAL) {
        RETURN_IF_ERROR(VExpr::get_const_col(context, nullptr));
    }
    _open_finished = true;
    return Status::OK();
}

void IcebergResidualPredicate::close(VExprContext* context,
                                     FunctionContext::FunctionStateScope scope) {
    VExpr::close(context, scope);
}

Status IcebergResidualPredicate::execute(VExprContext* context, Block* block,
                                         int* result_column_id) const {
    size_t rows = 0;
    for (const auto& column : block->get_columns()) {
        rows = std::max(rows, column->size());
    }
    ColumnPtr result_column;
    RETURN_IF_ERROR(execute_column(context, block, nullptr, rows, result_column));
    block->insert({std::move(result_column), std::make_shared<DataTypeBool>(), expr_name()});
    *result_column_id = static_cast<int>(block->columns() - 1);
    return Status::OK();
}

Status IcebergResidualPredicate::execute_column_impl(VExprContext* context, const Block* block,
                                                     const Selector* selector, size_t count,
                                                     ColumnPtr& result_column) const {
    if (_nodes.empty()) {
        return Status::InternalError("IcebergResidualPredicate has no compiled nodes");
    }
    std::vector<ColumnPtr> evaluated_columns;
    evaluated_columns.reserve(_children.size());
    for (const auto& child : _children) {
        ColumnPtr col;
        RETURN_IF_ERROR(child->execute_column(context, block, selector, count, col));
        evaluated_columns.push_back(col->convert_to_full_column_if_const());
    }

    std::vector<uint8_t> root_states;
    RETURN_IF_ERROR(_eval_node(0, evaluated_columns, count, &root_states));

    auto delete_col = ColumnUInt8::create(count);
    auto& delete_flags = delete_col->get_data();
    for (size_t row = 0; row < count; ++row) {
        // Delete conjunct polarity: 1 marks the row filtered out; only TRUE survives.
        delete_flags[row] = (root_states[row] == iceberg_residual_detail::kTrue) ? 0 : 1;
    }
    result_column = std::move(delete_col);
    return Status::OK();
}

Status IcebergResidualPredicate::_eval_node(size_t node_idx,
                                            const std::vector<ColumnPtr>& evaluated_columns,
                                            size_t count, std::vector<uint8_t>* out_states) const {
    using namespace iceberg_residual_detail;
    if (node_idx >= _nodes.size()) {
        return Status::InternalError("IcebergResidualPredicate node index {} out of range",
                                     node_idx);
    }
    const CompiledNode& node = _nodes[node_idx];
    out_states->resize(count);

    switch (node.op) {
    case TIcebergResidualOp::ALWAYS_TRUE:
        std::fill(out_states->begin(), out_states->end(), kTrue);
        return Status::OK();
    case TIcebergResidualOp::ALWAYS_FALSE:
        std::fill(out_states->begin(), out_states->end(), kFalse);
        return Status::OK();
    case TIcebergResidualOp::NOT: {
        if (node.children.size() != 1) {
            return Status::InvalidArgument("Iceberg residual NOT expects 1 child, got {}",
                                           node.children.size());
        }
        RETURN_IF_ERROR(_eval_node(node.children[0], evaluated_columns, count, out_states));
        for (size_t row = 0; row < count; ++row) {
            (*out_states)[row] = !(*out_states)[row];
        }
        return Status::OK();
    }
    case TIcebergResidualOp::AND: {
        if (node.children.empty()) {
            return Status::InvalidArgument("Iceberg residual AND expects at least 1 child");
        }
        RETURN_IF_ERROR(_eval_node(node.children[0], evaluated_columns, count, out_states));
        std::vector<uint8_t> child_states;
        for (size_t i = 1; i < node.children.size(); ++i) {
            RETURN_IF_ERROR(_eval_node(node.children[i], evaluated_columns, count, &child_states));
            for (size_t row = 0; row < count; ++row) {
                (*out_states)[row] = (*out_states)[row] && child_states[row];
            }
        }
        return Status::OK();
    }
    case TIcebergResidualOp::OR: {
        if (node.children.empty()) {
            return Status::InvalidArgument("Iceberg residual OR expects at least 1 child");
        }
        RETURN_IF_ERROR(_eval_node(node.children[0], evaluated_columns, count, out_states));
        std::vector<uint8_t> child_states;
        for (size_t i = 1; i < node.children.size(); ++i) {
            RETURN_IF_ERROR(_eval_node(node.children[i], evaluated_columns, count, &child_states));
            for (size_t row = 0; row < count; ++row) {
                (*out_states)[row] = (*out_states)[row] || child_states[row];
            }
        }
        return Status::OK();
    }
    case TIcebergResidualOp::IS_NULL:
    case TIcebergResidualOp::NOT_NULL: {
        if (node.column_expr_index >= evaluated_columns.size()) {
            return Status::InternalError("IcebergResidualPredicate column index {} out of range",
                                         node.column_expr_index);
        }
        const IColumn* data_col = nullptr;
        const NullMap* null_map = nullptr;
        unwrap_column(evaluated_columns[node.column_expr_index], &data_col, &null_map);
        const bool want_null = (node.op == TIcebergResidualOp::IS_NULL);
        if (null_map == nullptr) {
            std::fill(out_states->begin(), out_states->end(), want_null ? kFalse : kTrue);
        } else {
            for (size_t row = 0; row < count; ++row) {
                const bool is_null = (*null_map)[row] != 0;
                (*out_states)[row] = (is_null == want_null) ? kTrue : kFalse;
            }
        }
        return Status::OK();
    }
    case TIcebergResidualOp::EQ:
    case TIcebergResidualOp::NOT_EQ:
    case TIcebergResidualOp::LT:
    case TIcebergResidualOp::LT_EQ:
    case TIcebergResidualOp::GT:
    case TIcebergResidualOp::GT_EQ: {
        if (node.column_expr_index >= evaluated_columns.size() || !node.literal_column ||
            node.literal_column->size() != 1) {
            return Status::InternalError(
                    "IcebergResidualPredicate comparison node is missing column or literal");
        }
        const IColumn* data_col = nullptr;
        const NullMap* null_map = nullptr;
        unwrap_column(evaluated_columns[node.column_expr_index], &data_col, &null_map);
        const IColumn& lit_col = *node.literal_column;
        for (size_t row = 0; row < count; ++row) {
            // Iceberg literals use nullsFirst. For example, NULL < 3 passes this server
            // predicate. The SQL predicate, if present, is still evaluated independently.
            const int cmp = null_map && (*null_map)[row]
                                    ? -1
                                    : compare_non_null_values(*data_col, row, lit_col, 0);
            (*out_states)[row] = eval_comparison_op(node.op, cmp) ? kTrue : kFalse;
        }
        return Status::OK();
    }
    case TIcebergResidualOp::IN:
    case TIcebergResidualOp::NOT_IN: {
        if (node.column_expr_index >= evaluated_columns.size() || !node.literal_column) {
            return Status::InternalError(
                    "IcebergResidualPredicate IN node is missing column or literal set");
        }
        const bool is_not_in = (node.op == TIcebergResidualOp::NOT_IN);
        const size_t lit_count = node.literal_column->size();
        if (lit_count == 0) {
            std::fill(out_states->begin(), out_states->end(), is_not_in ? kTrue : kFalse);
            return Status::OK();
        }
        const IColumn* data_col = nullptr;
        const NullMap* null_map = nullptr;
        unwrap_column(evaluated_columns[node.column_expr_index], &data_col, &null_map);
        const IColumn& lit_col = *node.literal_column;
        for (size_t row = 0; row < count; ++row) {
            if (null_map != nullptr && (*null_map)[row] != 0) {
                (*out_states)[row] = is_not_in ? kTrue : kFalse;
                continue;
            }
            bool matched = false;
            for (size_t lit_idx = 0; lit_idx < lit_count; ++lit_idx) {
                if (compare_non_null_values(*data_col, row, lit_col, lit_idx) == 0) {
                    matched = true;
                    break;
                }
            }
            (*out_states)[row] = (matched != is_not_in) ? kTrue : kFalse;
        }
        return Status::OK();
    }
    default:
        return Status::NotSupported("Unsupported Iceberg residual operator {}",
                                    static_cast<int>(node.op));
    }
}

std::string IcebergResidualPredicate::debug_string() const {
    std::ostringstream out;
    out << "IcebergResidualPredicate{nodes=" << _nodes.size()
        << ", column_exprs=" << _children.size() << "}";
    return out.str();
}

} // namespace doris::format
