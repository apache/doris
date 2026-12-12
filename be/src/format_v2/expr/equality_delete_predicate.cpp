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

#include "format_v2/expr/equality_delete_predicate.h"

#include <gen_cpp/Exprs_types.h>

#include <algorithm>
#include <numeric>
#include <utility>
#include <vector>

#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "util/hash_util.hpp"

namespace doris::format {
namespace {

bool column_value_equal(const ColumnPtr& lhs, size_t lhs_row, const ColumnPtr& rhs,
                        size_t rhs_row) {
    const IColumn* lhs_data = lhs.get();
    const IColumn* rhs_data = rhs.get();
    if (lhs->is_nullable()) {
        const auto& nullable_lhs = assert_cast<const ColumnNullable&>(*lhs);
        if (nullable_lhs.is_null_at(lhs_row)) {
            return rhs->is_nullable() &&
                   assert_cast<const ColumnNullable&>(*rhs).is_null_at(rhs_row);
        }
        lhs_data = &nullable_lhs.get_nested_column();
    }
    if (rhs->is_nullable()) {
        const auto& nullable_rhs = assert_cast<const ColumnNullable&>(*rhs);
        if (nullable_rhs.is_null_at(rhs_row)) {
            return false;
        }
        rhs_data = &nullable_rhs.get_nested_column();
    }
    const bool lhs_binary = check_and_get_column<ColumnString>(*lhs_data) != nullptr ||
                            check_and_get_column<ColumnVarbinary>(*lhs_data) != nullptr;
    const bool rhs_binary = check_and_get_column<ColumnString>(*rhs_data) != nullptr ||
                            check_and_get_column<ColumnVarbinary>(*rhs_data) != nullptr;
    if (lhs_binary && rhs_binary) {
        // Iceberg schema evolution may represent the same byte key as STRING in one file and
        // VARBINARY in another. Equality-delete semantics compare bytes, not column storage classes.
        return lhs_data->get_data_at(lhs_row) == rhs_data->get_data_at(rhs_row);
    }
    return lhs_data->compare_at(lhs_row, rhs_row, *rhs_data, -1) == 0;
}

bool key_is_null(const IColumn& column, size_t row) {
    const auto* nullable = check_and_get_column<ColumnNullable>(column);
    return nullable != nullptr && nullable->is_null_at(row);
}

void update_nullness_hashes(const IColumn& column, uint64_t* hashes) {
    const auto* nullable = check_and_get_column<ColumnNullable>(column);
    for (size_t row = 0; row < column.size(); ++row) {
        const char is_null = nullable != nullptr && nullable->is_null_at(row);
        hashes[row] = HashUtil::xxHash64WithSeed(&is_null, sizeof(is_null), hashes[row]);
    }
}

void update_varbinary_hashes(const ColumnWithTypeAndName& entry, uint64_t* hashes) {
    const IColumn* data = entry.column.get();
    const uint8_t* null_map = nullptr;
    if (entry.column->is_nullable()) {
        const auto& nullable = assert_cast<const ColumnNullable&>(*entry.column);
        data = &nullable.get_nested_column();
        null_map = nullable.get_null_map_data().data();
    }
    for (size_t row = 0; row < entry.column->size(); ++row) {
        if (null_map != nullptr && null_map[row] != 0) {
            hashes[row] = HashUtil::xxHash64NullWithSeed(hashes[row]);
            continue;
        }
        const auto bytes = data->get_data_at(row);
        hashes[row] = HashUtil::xxHash64WithSeed(bytes.data, bytes.size, hashes[row]);
    }
}

} // namespace

EqualityDeletePredicate::EqualityDeletePredicate(
        Block delete_block, std::vector<int> field_ids,
        std::shared_ptr<const EqualityDeleteHashIndex> delete_hash_index,
        std::vector<EqualityDeleteKeyGuard> key_guards)
        : _delete_block(std::move(delete_block)),
          _field_ids(std::move(field_ids)),
          _delete_hash_index(std::move(delete_hash_index)),
          _key_guards(std::move(key_guards)) {
    _node_type = TExprNodeType::PREDICATE;
    _opcode = TExprOpcode::DELETE;
    _data_type = std::make_shared<DataTypeBool>();
    _expr_name = "EqualityDeletePredicate";
    DCHECK_EQ(_delete_block.columns(), _field_ids.size());
    DCHECK(_key_guards.empty() || _key_guards.size() == _field_ids.size());
    if (_delete_hash_index == nullptr) {
        _delete_hash_index = build_hash_index(_delete_block, _key_guards);
    }
}

std::shared_ptr<const EqualityDeleteHashIndex> EqualityDeletePredicate::build_hash_index(
        const Block& delete_block, const std::vector<EqualityDeleteKeyGuard>& key_guards) {
    return std::make_shared<const EqualityDeleteHashIndex>(_build_hashes(delete_block, key_guards));
}

Status EqualityDeletePredicate::prepare(RuntimeState* state, const RowDescriptor& desc,
                                        VExprContext* context) {
    RETURN_IF_ERROR_OR_PREPARED(VExpr::prepare(state, desc, context));
    _expr_name = "EqualityDeletePredicate";
    _prepare_finished = true;
    return Status::OK();
}

Status EqualityDeletePredicate::open(RuntimeState* state, VExprContext* context,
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

void EqualityDeletePredicate::close(VExprContext* context,
                                    FunctionContext::FunctionStateScope scope) {
    VExpr::close(context, scope);
}

Status EqualityDeletePredicate::execute(VExprContext* context, Block* block,
                                        int* result_column_id) const {
    size_t rows = 0;
    for (const auto& column : block->get_columns()) {
        rows = std::max(rows, column->size());
    }
    // Lazy readers may leave an unread projected column at block position zero while predicate
    // columns (or the all-missing-key row-count carrier) are populated later. Block::rows() only
    // inspects the first column, so derive the explicit expression count from all materialized
    // columns and let execute_column() enforce that every result has exactly this batch size.
    ColumnPtr result_column;
    RETURN_IF_ERROR(execute_column(context, block, nullptr, rows, result_column));
    block->insert({std::move(result_column), std::make_shared<DataTypeBool>(), expr_name()});
    *result_column_id = static_cast<int>(block->columns() - 1);
    return Status::OK();
}

Status EqualityDeletePredicate::execute_column_impl(VExprContext* context, const Block* block,
                                                    const Selector* selector, size_t count,
                                                    ColumnPtr& result_column) const {
    Block data_key_block;
    RETURN_IF_ERROR(_build_data_key_block(context, block, selector, count, &data_key_block));
    if (_key_guards.empty()) {
        return _evaluate_key_block<false>(data_key_block, result_column);
    }
    return _evaluate_key_block<true>(data_key_block, result_column);
}

Status EqualityDeletePredicate::evaluate_guarded_matches(VExprContext* context, const Block* block,
                                                         const IColumn::Filter& keep_filter,
                                                         std::span<const Status*> precision_errors,
                                                         ColumnPtr& deleted) const {
    DCHECK(has_precision_guards());
    DCHECK_EQ(keep_filter.size(), precision_errors.size());
    Block data_key_block;
    RETURN_IF_ERROR(
            _build_data_key_block(context, block, nullptr, keep_filter.size(), &data_key_block));
    return _evaluate_key_block<true>(data_key_block, deleted, &keep_filter, precision_errors);
}

Status EqualityDeletePredicate::_build_data_key_block(VExprContext* context, const Block* block,
                                                      const Selector* selector, size_t count,
                                                      Block* data_key_block) const {
    if (_children.size() != _field_ids.size()) {
        return Status::InternalError(
                "EqualityDeletePredicate should have {} child exprs, but got {}", _field_ids.size(),
                _children.size());
    }

    // This path is required when every equality key is a literal, notably when all key columns are
    // absent from an older Iceberg data file and are represented by typed NULL literals. Preserve
    // `count` so the constant result can be expanded to the caller's batch size when necessary.
    for (const auto& child : _children) {
        ColumnPtr key_column;
        RETURN_IF_ERROR(child->execute_column(context, block, selector, count, key_column));
        // Equality comparison operates on row-addressable columns. Materialize literal constants
        // so nullable NULL keys and regular slot columns share the same compare_at contract.
        data_key_block->insert({key_column->convert_to_full_column_if_const(),
                                child->execute_type(block), child->expr_name()});
    }
    return Status::OK();
}

template <bool GuardPrecision>
Status EqualityDeletePredicate::_evaluate_key_block(
        const Block& data_key_block, ColumnPtr& result_column, const IColumn::Filter* keep_filter,
        std::span<const Status*> precision_errors) const {
    const auto rows = data_key_block.rows();
    auto res_col = ColumnBool::create(rows, 0);
    if (!_delete_hash_index->empty() && rows != 0) {
        const auto data_hashes = _build_hashes(data_key_block, _key_guards);
        auto& result_data = res_col->get_data();
        for (size_t row = 0; row < rows; ++row) {
            if constexpr (GuardPrecision) {
                // A deletion vector or an earlier exact match can already settle this row.
                if (keep_filter != nullptr && !(*keep_filter)[row]) {
                    continue;
                }
            }
            const auto range = _delete_hash_index->equal_range(data_hashes[row]);
            for (auto it = range.first; it != range.second; ++it) {
                const Status* precision_error = nullptr;
                if (!_equal<GuardPrecision>(data_key_block, row, it->row_index, &precision_error)) {
                    continue;
                }
                if constexpr (GuardPrecision) {
                    // Exact keys, NULL states and any comparable carriers match. A matching
                    // non-NULL carrier can still contain distinct original nanoseconds.
                    if (precision_error != nullptr) {
                        if (precision_errors.empty()) {
                            return *precision_error;
                        }
                        // Another delete predicate can still prove the row should be deleted.
                        if (precision_errors[row] == nullptr) {
                            precision_errors[row] = precision_error;
                        }
                        break;
                    }
                }
                result_data[row] = true;
                break;
            }
        }
    }
    result_column = std::move(res_col);
    return Status::OK();
}

std::vector<uint64_t> EqualityDeletePredicate::_build_hashes(
        const Block& block, const std::vector<EqualityDeleteKeyGuard>& key_guards) {
    DCHECK(key_guards.empty() || key_guards.size() == block.columns());
    std::vector<uint64_t> hashes(block.rows(), 0);
    for (size_t index = 0; index < block.columns(); ++index) {
        const auto& entry = block.get_by_position(index);
        if (!key_guards.empty() && key_guards[index].hash_by_nullness()) {
            // The same instant can have incompatible carriers, e.g. ORC rounds 600ns to 1us
            // and Parquet floors 600ns to 0us. Retain those pairs as candidates.
            update_nullness_hashes(*entry.column, hashes.data());
        } else if (remove_nullable(entry.type)->get_primitive_type() == TYPE_VARBINARY) {
            // ColumnVarbinary intentionally lacks the generic column hash hook. Keep the V2 delete
            // hash byte-identical to ColumnString so schema-mapped binary keys share hash buckets.
            update_varbinary_hashes(entry, hashes.data());
        } else {
            entry.column->update_hashes_with_value(hashes.data(), nullptr);
        }
    }
    return hashes;
}

template <bool GuardPrecision>
bool EqualityDeletePredicate::_equal(const Block& data_block, size_t data_row, size_t delete_row,
                                     const Status** precision_error) const {
    for (size_t column_idx = 0; column_idx < _delete_block.columns(); ++column_idx) {
        const auto& data_column = data_block.get_by_position(column_idx).column;
        const auto& delete_column = _delete_block.get_by_position(column_idx).column;
        if constexpr (GuardPrecision) {
            const auto& guard = _key_guards[column_idx];
            if (!guard.error.ok()) {
                const auto data_is_null = key_is_null(*data_column, data_row);
                if (data_is_null != key_is_null(*delete_column, delete_row)) {
                    return false;
                }
                if (!data_is_null && *precision_error == nullptr) {
                    *precision_error = &guard.error;
                }
                // Two NULLs compare exactly. For comparable non-NULL carriers, check the
                // value as well, since a hash collision can still pair different buckets.
                if (data_is_null || !guard.compare_carrier) {
                    continue;
                }
            }
        }
        if (!column_value_equal(data_column, data_row, delete_column, delete_row)) {
            return false;
        }
    }
    return true;
}

Block EqualityDeletePredicate::distinct_rows(const Block& keys) {
    const size_t rows = keys.rows();
    if (rows <= 1) {
        return keys;
    }
    const auto hashes = _build_hashes(keys);
    // Grouped by the same hash the matching uses, then settled by the same comparison: a hash collision
    // must not be allowed to drop a key that is merely similar to one already kept.
    // Keep the temporary index flat. A node map plus one vector for every distinct hash is especially
    // expensive for the common all-distinct tail, while sorting row indexes gives the same hash groups
    // with two contiguous allocations.
    std::vector<size_t> rows_by_hash(rows);
    std::iota(rows_by_hash.begin(), rows_by_hash.end(), 0);
    std::sort(rows_by_hash.begin(), rows_by_hash.end(), [&](size_t lhs, size_t rhs) {
        return hashes[lhs] < hashes[rhs] || (hashes[lhs] == hashes[rhs] && lhs < rhs);
    });
    IColumn::Filter keep(rows, 0);
    size_t distinct = 0;
    for (size_t group_begin = 0; group_begin < rows;) {
        size_t group_end = group_begin + 1;
        while (group_end < rows &&
               hashes[rows_by_hash[group_end]] == hashes[rows_by_hash[group_begin]]) {
            ++group_end;
        }
        for (size_t position = group_begin; position < group_end; ++position) {
            const size_t row = rows_by_hash[position];
            const bool duplicate = std::ranges::any_of(
                    rows_by_hash.begin() + group_begin, rows_by_hash.begin() + position,
                    [&](size_t candidate) {
                        if (keep[candidate] == 0) {
                            return false;
                        }
                        for (size_t column_idx = 0; column_idx < keys.columns(); ++column_idx) {
                            const auto& column = keys.get_by_position(column_idx).column;
                            if (!column_value_equal(column, row, column, candidate)) {
                                return false;
                            }
                        }
                        return true;
                    });
            if (!duplicate) {
                keep[row] = 1;
                ++distinct;
            }
        }
        group_begin = group_end;
    }
    if (distinct == rows) {
        // Nothing to drop, and filtering would copy every column to say so.
        return keys;
    }
    Block distinct_block = keys;
    Block::filter_block_internal(&distinct_block, keep);
    return distinct_block;
}

std::string EqualityDeletePredicate::debug_string() const {
    return _expr_name;
}

} // namespace doris::format
