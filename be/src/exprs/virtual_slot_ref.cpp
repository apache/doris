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

#include "exprs/virtual_slot_ref.h"

#include <gen_cpp/Exprs_types.h>
#include <glog/logging.h>
#include <thrift/protocol/TDebugProtocol.h>

#include <algorithm>
#include <ostream>
#include <vector>

#include "common/exception.h"
#include "common/logging.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_nothing.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr_context.h"
#include "exprs/vexpr_fwd.h"
#include "exprs/virtual_column_cache.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
namespace doris {
namespace {
// Check whether an existing virtual slot's definition can share a result within a scan batch.
// VirtualSlotRef::_init_column_reuse first requires a deterministic, non-blocking definition.
// This helper then applies the following rules to the entire expression tree.
//
// - A nested virtual slot stores its definition outside children(). Use its prepared
//   can_reuse_column() flag so an ineligible inner slot also disqualifies the outer slot.
// - Reject MATCH and SEARCH. They can consume inverted-index results prepared for the
//   current evaluation context.
// - Each VectorizedFnCall must be a built-in that allows skipping repeated calls.
//   For example, a + b handles constant columns itself but can share its result.
//   Reusing sleep(seconds) would skip an observable delay even for a column argument.
// - All children must pass. Two REGEXP predicates that reference the same slot for
//   trim(lower(name)) can share the conversion. In trim(my_udf(name)), the UDF makes
//   the entire definition ineligible even though trim itself passes.
//
// Within predicates, reuse requires the same rows in the same order. A branch
// may need a constant argument that a gathered vector cannot supply. Once all
// predicates finish, the scan can filter a full result for the output slot.
bool supports_virtual_column_reuse(const VExpr& expr) {
    if (expr.is_virtual_slot_ref()) {
        return assert_cast<const VirtualSlotRef&>(expr).can_reuse_column();
    }
    if (expr.node_type() == TExprNodeType::MATCH_PRED ||
        expr.node_type() == TExprNodeType::SEARCH_EXPR) {
        return false;
    }
    if (const auto* call = dynamic_cast<const VectorizedFnCall*>(&expr)) {
        if (call->fn().binary_type != TFunctionBinaryType::BUILTIN || !call->can_reuse_result()) {
            return false;
        }
    }
    return std::ranges::all_of(expr.children(), [](const auto& child) {
        return supports_virtual_column_reuse(*child);
    });
}
} // namespace

VirtualSlotRef::VirtualSlotRef(const doris::TExprNode& node)
        : VExpr(node),
          _column_id(-1),
          _slot_id(node.slot_ref.slot_id),
          _column_name(nullptr),
          _column_label(node.label) {}

VirtualSlotRef::VirtualSlotRef(const SlotDescriptor* desc)
        : VExpr(desc->type(), TExprNodeType::VIRTUAL_SLOT_REF),
          _column_id(-1),
          _slot_id(desc->id()),
          _column_name(nullptr) {}

void VirtualSlotRef::_init_column_reuse() {
    _can_reuse_column = _virtual_column_expr->is_deterministic() &&
                        !_virtual_column_expr->is_blockable() &&
                        supports_virtual_column_reuse(*_virtual_column_expr);
}

Status VirtualSlotRef::prepare(doris::RuntimeState* state, const doris::RowDescriptor& desc,
                               VExprContext* context) {
    RETURN_IF_ERROR_OR_PREPARED(VExpr::prepare(state, desc, context));
    DCHECK_EQ(_children.size(), 0);
    if (_slot_id == -1) {
        _prepare_finished = true;
        return Status::OK();
    }

    const SlotDescriptor* slot_desc = state->desc_tbl().get_slot_descriptor(_slot_id);
    if (slot_desc == nullptr) {
        return Status::Error<ErrorCode::INTERNAL_ERROR>(
                "couldn't resolve slot descriptor {}, desc: {}", _slot_id,
                state->desc_tbl().debug_string());
    }

    if (slot_desc->get_virtual_column_expr() == nullptr) {
        return Status::InternalError(
                "VirtualSlotRef {} has no virtual column expr, slot_id: {}, desc: {}, "
                "slot_desc: {}, desc_tbl: {}",
                *_column_name, _slot_id, desc.debug_string(), slot_desc->debug_string(),
                state->desc_tbl().debug_string());
    }

    _column_name = &slot_desc->col_name();
    _column_data_type = slot_desc->type();
    DCHECK(_column_data_type != nullptr);
    _column_id = desc.get_column_id(_slot_id);
    if (_column_id < 0) {
        return Status::Error<ErrorCode::INTERNAL_ERROR>(
                "VirtualSlotRef {} has invalid slot id: "
                "{}.\nslot_desc:\n{},\ndesc:\n{},\ndesc_tbl:\n{}",
                *_column_name, _slot_id, slot_desc->debug_string(), desc.debug_string(),
                state->desc_tbl().debug_string());
    }
    const TExpr& expr = *slot_desc->get_virtual_column_expr();
    // Create a temp_ctx only for create_expr_tree.
    VExprContextSPtr temp_ctx;
    RETURN_IF_ERROR(VExpr::create_expr_tree(expr, temp_ctx));
    _virtual_column_expr = temp_ctx->root();
    // Virtual column expr should do prepare with original context.
    RETURN_IF_ERROR(_virtual_column_expr->prepare(state, desc, context));
    _init_column_reuse();
    _prepare_finished = true;
    return Status::OK();
}

Status VirtualSlotRef::open(RuntimeState* state, VExprContext* context,
                            FunctionContext::FunctionStateScope scope) {
    DCHECK(_prepare_finished);
    RETURN_IF_ERROR(_virtual_column_expr->open(state, context, scope));
    return VExpr::open(state, context, scope);
}

Status VirtualSlotRef::execute_column_impl(VExprContext* context, const Block* block,
                                           const Selector* selector, size_t count,
                                           ColumnPtr& result_column) const {
    if (_column_id >= 0 && _column_id >= block->columns()) {
        return Status::Error<ErrorCode::INTERNAL_ERROR>(
                "input block not contain slot column {}, column_id={}, block={}", *_column_name,
                _column_id, block->dump_structure());
    }

    ColumnWithTypeAndName col_type_name = block->get_by_position(_column_id);

    if (!col_type_name.column) {
        // Maybe we need to create a column in this situation.
        return Status::InternalError(
                "VirtualSlotRef column is null, column_id: {}, column_name: {}", _column_id,
                *_column_name);
    }

    const auto* col_nothing = check_and_get_column<ColumnNothing>(col_type_name.column.get());
    bool column_from_virtual_column_expr = false;
    if (this->_virtual_column_expr != nullptr) {
        if (col_nothing != nullptr) {
            auto* cache = context ? context->virtual_column_cache() : nullptr;
            const bool reuse = _can_reuse_column && cache && cache->matches(block, selector, count);
            if (reuse && cache->lookup(_column_id, selector, count, result_column)) {
                DCHECK_EQ(result_column->size(), count);
                return Status::OK();
            }
            // Virtual column is not materialized, so we need to materialize it.
            // Note: After executing 'execute', we cannot use the column from line 120 in subsequent code,
            // because the vector might be resized during execution, causing previous references to become invalid.
            ColumnPtr tmp_column;
            RETURN_IF_ERROR(_virtual_column_expr->execute_column(context, block, selector, count,
                                                                 tmp_column));
            result_column = std::move(tmp_column);
            if (reuse) {
                cache->store(_column_id, selector, result_column);
            }
            column_from_virtual_column_expr = true;

            VLOG_DEBUG << fmt::format(
                    "Materialization of virtual column, slot_id {}, column_id {}, "
                    "column_name {}, column size {}",
                    _slot_id, _column_id, *_column_name,
                    block->get_by_position(_column_id).column->size());
        }

#ifndef NDEBUG
        // get_by_position again since vector in block may be resized
        col_type_name = block->get_by_position(_column_id);
        DCHECK(col_type_name.type != nullptr);
        if (!_column_data_type->equals(*col_type_name.type)) {
            throw doris::Exception(doris::ErrorCode::FATAL_ERROR,
                                   "Virtual column type not match, column_id: {}, "
                                   "column_name: {}, column_type: {}, virtual_column_type: {}",
                                   _column_id, *_column_name, col_type_name.type->get_name(),
                                   _column_data_type->get_name());
        }
#endif
    } else {
        // This is a virtual slot ref that not pushed to segment_iterator
        if (col_nothing == nullptr) {
            return Status::InternalError("Logical error, virtual column can not be materialized");
        } else {
            return Status::OK();
        }
    }

    if (!column_from_virtual_column_expr) {
        // if the column is from virtual column expr, result_column has been filter already
        result_column = filter_column_with_selector(col_type_name.column, selector, count);
    }

    DCHECK_EQ(result_column->size(), count);
    return Status::OK();
}

const std::string& VirtualSlotRef::expr_name() const {
    return *_column_name;
}
std::string VirtualSlotRef::expr_label() {
    return _column_label;
}

std::string VirtualSlotRef::debug_string() const {
    std::stringstream out;
    out << "VirtualSlotRef(slot_id=" << _slot_id << VExpr::debug_string() << ")";
    return out.str();
}

bool VirtualSlotRef::equals(const VExpr& other) {
    const auto* other_ptr = dynamic_cast<const VirtualSlotRef*>(&other);
    if (!other_ptr) {
        return false;
    }

    // Compare slot_id and column_id
    if (this->_slot_id != other_ptr->_slot_id || this->_column_id != other_ptr->_column_id) {
        return false;
    }

    // Compare column_name pointers properly
    if (this->_column_name == nullptr && other_ptr->_column_name == nullptr) {
        // Both are null, they are equal
    } else if (this->_column_name == nullptr || other_ptr->_column_name == nullptr) {
        // One is null, the other is not, they are not equal
        return false;
    } else if (*this->_column_name != *other_ptr->_column_name) {
        // Both are not null, compare the string contents
        return false;
    }

    // Compare column_label
    if (this->_column_label != other_ptr->_column_label) {
        return false;
    }

    return true;
}

/**
 * @brief Implements ANN range search evaluation for virtual slot references.
 * 
 * This method handles the case where a virtual slot reference wraps a distance
 * function call that can be optimized using ANN index range search. Instead of
 * computing distances for all rows, it delegates to the underlying virtual
 * expression to perform the optimized search.
 * 
 * @param range_search_runtime Runtime parameters for the range search
 * @param index_iterators Index iterators in read-schema order
 * @param column_iterators Data column iterators
 * @param row_bitmap Result bitmap to be updated with matching rows
 * @param ann_index_stats Performance statistics collector
 * @return Status::OK() if successful, error status otherwise
 */
Status VirtualSlotRef::evaluate_ann_range_search(
        const segment_v2::AnnRangeSearchRuntime& range_search_runtime,
        const std::vector<std::unique_ptr<segment_v2::IndexIterator>>& index_iterators,
        const std::vector<std::unique_ptr<segment_v2::ColumnIterator>>& column_iterators,
        size_t rows_of_segment, roaring::Roaring& row_bitmap,
        segment_v2::AnnIndexStats& ann_index_stats, bool enable_result_cache,
        AnnRangeSearchEvaluationResult& result) {
    return _virtual_column_expr->evaluate_ann_range_search(
            range_search_runtime, index_iterators, column_iterators, rows_of_segment, row_bitmap,
            ann_index_stats, enable_result_cache, result);
}
} // namespace doris
