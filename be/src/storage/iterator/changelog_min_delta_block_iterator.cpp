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

#include "storage/iterator/changelog_min_delta_block_iterator.h"

#include <glog/logging.h>

#include <utility>

#include "common/exception.h"
#include "core/column/column_nullable.h"
#include "storage/changelog_types.h"
#include "storage/iterator/block_key_utils.h"
#include "storage/iterator/changelog_block_reader_utils.h"
#include "util/simd/bits.h"

namespace doris {

ChangelogMinDeltaBlockIterator::ChangelogMinDeltaBlockIterator(std::unique_ptr<BlockIterator> input,
                                                               BlockBatchLimit batch_limit,
                                                               ReadSchemaSPtr read_schema,
                                                               bool projected_min_delta)
        : _cursor(std::move(input), *read_schema, batch_limit),
          _read_schema(std::move(read_schema)),
          _num_key_columns(_read_schema->num_key_columns()),
          _op_col_idx(_read_schema->op_ordinal()),
          _tso_col_idx(_read_schema->tso_ordinal()),
          _lsn_col_idx(_read_schema->lsn_ordinal()),
          _projected_min_delta(projected_min_delta),
          _projected_compare_modes(
                  projected_min_delta
                          ? changelog::resolve_projected_min_delta_compare_modes(*_read_schema)
                          : std::vector<changelog::ProjectedMinDeltaCompareMode> {}) {
    DORIS_CHECK_GE(_op_col_idx, 0);
}

void ChangelogMinDeltaBlockIterator::_mark_block_same_keys() {
    mark_same_keys_in_block(_cursor.block(), _num_key_columns, &_same_key);
    _same_key[0] = !_group_columns[0]->empty() &&
                   row_matches_first_key(_group_columns, 0, _cursor.block(), _num_key_columns);
}

void ChangelogMinDeltaBlockIterator::_set_group_row(size_t row_pos, bool replace_last) {
    const Block& block = _cursor.block();
    for (size_t col_idx = 0; col_idx < _group_columns.size(); ++col_idx) {
        if (replace_last) {
            _group_columns[col_idx]->pop_back(1);
        }
        _group_columns[col_idx]->insert_from(*block.get_by_position(col_idx).column, row_pos);
    }
}

Status ChangelogMinDeltaBlockIterator::_collect_group() {
    if (_same_key.empty()) {
        _mark_block_same_keys();
    }
    const size_t first_pos = _cursor.row_pos();
    _set_group_row(first_pos, /*replace_last=*/false);

    size_t search_from = first_pos + 1;
    while (true) {
        const size_t block_rows = _cursor.block().rows();
        const size_t next_diff = simd::find_zero(_same_key, search_from);
        if (next_diff > search_from) {
            _set_group_row(next_diff - 1, /*replace_last=*/_group_columns[0]->size() > 1);
        }
        RETURN_IF_ERROR(_cursor.advance_to(next_diff));
        if (next_diff < block_rows || _cursor.eof()) {
            return Status::OK();
        }
        _mark_block_same_keys();
        search_from = 0;
    }
}

bool ChangelogMinDeltaBlockIterator::_group_values_unchanged(ChangelogOp first_op) {
    const auto& value_column_pairs = _read_schema->changelog_value_column_pairs();
    if (!_read_schema->changelog_value_pairs_complete() || _value_compare_unsupported) {
        return false;
    }
    if (value_column_pairs.empty()) {
        // Key-only projected MIN_DELTA (e.g. SELECT COUNT(*) FROM t): an UPDATE guarantees the
        // key existed before and still exists after with no projected value changes. Retain
        // DELETE -> APPEND/UPDATE conservatively in case the DELETE had no BEFORE image.
        return _projected_min_delta && first_op == ChangelogOp::UPDATE;
    }
    const size_t last_row = _last_group_row();
    bool before_image_available = false;
    DCHECK(!_projected_min_delta || _projected_compare_modes.size() == value_column_pairs.size());
    for (size_t i = 0; i < value_column_pairs.size(); ++i) {
        const auto& [after_col_idx, before_col_idx] = value_column_pairs[i];
        const auto* before_column = _group_columns[before_col_idx].get();
        if (const auto* nullable = check_and_get_column<ColumnNullable>(*before_column)) {
            before_image_available |= !nullable->is_null_at(0);
        } else {
            before_image_available = true;
        }
        if (_projected_min_delta &&
            _projected_compare_modes[i] != changelog::ProjectedMinDeltaCompareMode::DEFAULT) {
            if (!changelog::projected_min_delta_special_equal(
                        *before_column, *_group_columns[after_col_idx], last_row,
                        _projected_compare_modes[i], _read_schema->data_type(after_col_idx))) {
                return false;
            }
            continue;
        }
        try {
            if (before_column->compare_at(0, last_row, *_group_columns[after_col_idx], -1) != 0) {
                return false;
            }
        } catch (const Exception& e) {
            if (e.code() != ErrorCode::NOT_IMPLEMENTED_ERROR) {
                throw;
            }
            _value_compare_unsupported = true;
            return false;
        }
    }
    // An all-NULL BEFORE image can mean the before image was unavailable (historical lookup or
    // compatibility writer), so retain the UPDATE rather than risking hiding DELETE + NULL INSERT.
    return before_image_available;
}

Status ChangelogMinDeltaBlockIterator::_append_after_row(MutableColumns* columns,
                                                         changelog::StreamChangeOp op) const {
    const size_t last_row = _last_group_row();
    for (size_t col_idx = 0; col_idx < columns->size(); ++col_idx) {
        if (std::cmp_equal(col_idx, _op_col_idx)) {
            RETURN_IF_ERROR(changelog::write_changelog_op((*columns)[col_idx].get(), op));
        } else {
            (*columns)[col_idx]->insert_from(*_group_columns[col_idx], last_row);
        }
    }
    return Status::OK();
}

Status ChangelogMinDeltaBlockIterator::_append_delete_row(MutableColumns* columns) const {
    const size_t last_row = _last_group_row();
    for (size_t col_idx = 0; col_idx < columns->size(); ++col_idx) {
        if (std::cmp_equal(col_idx, _op_col_idx)) {
            RETURN_IF_ERROR(changelog::write_changelog_op((*columns)[col_idx].get(),
                                                          changelog::StreamChangeOp::DELETE));
        } else if (std::cmp_equal(col_idx, _lsn_col_idx) || std::cmp_equal(col_idx, _tso_col_idx)) {
            (*columns)[col_idx]->insert_from(*_group_columns[col_idx], last_row);
        } else {
            const uint32_t before_col_idx =
                    _read_schema->before_column_ordinal(static_cast<uint32_t>(col_idx));
            (*columns)[col_idx]->insert_from(*_group_columns[before_col_idx], 0);
        }
    }
    return Status::OK();
}

Status ChangelogMinDeltaBlockIterator::_append_update_before_row(MutableColumns* columns) const {
    for (size_t col_idx = 0; col_idx < columns->size(); ++col_idx) {
        if (std::cmp_equal(col_idx, _op_col_idx)) {
            RETURN_IF_ERROR(changelog::write_changelog_op(
                    (*columns)[col_idx].get(), changelog::StreamChangeOp::UPDATE_BEFORE));
        } else {
            const uint32_t before_col_idx =
                    _read_schema->before_column_ordinal(static_cast<uint32_t>(col_idx));
            (*columns)[col_idx]->insert_from(*_group_columns[before_col_idx], 0);
        }
    }
    return Status::OK();
}

Status ChangelogMinDeltaBlockIterator::_emit_group(MutableColumns* target_columns,
                                                   size_t* output_rows) {
    const auto& op_column = *_group_columns[static_cast<size_t>(_op_col_idx)];
    const ChangelogOp first_op = changelog::read_changelog_op(op_column, 0);
    const ChangelogOp last_op = changelog::read_changelog_op(op_column, _last_group_row());

    switch (changelog::AggregateFunctionMinDelta::calculate_result(first_op, last_op)) {
    case changelog::AggregateFunctionMinDelta::ResultType::SKIP:
        break;
    case changelog::AggregateFunctionMinDelta::ResultType::INSERT:
        RETURN_IF_ERROR(_append_after_row(target_columns, changelog::StreamChangeOp::INSERT));
        ++(*output_rows);
        return Status::OK();
    case changelog::AggregateFunctionMinDelta::ResultType::DELETE:
        RETURN_IF_ERROR(_append_delete_row(target_columns));
        ++(*output_rows);
        return Status::OK();
    case changelog::AggregateFunctionMinDelta::ResultType::UPDATE_BEFORE_AFTER:
        if (changelog::is_valid_changelog_op(first_op) &&
            changelog::is_valid_changelog_op(last_op) && _group_values_unchanged(first_op)) {
            return Status::OK();
        }
        RETURN_IF_ERROR(_append_update_before_row(target_columns));
        RETURN_IF_ERROR(_append_after_row(target_columns, changelog::StreamChangeOp::UPDATE_AFTER));
        *output_rows += 2;
        return Status::OK();
    }
    return Status::OK();
}

Status ChangelogMinDeltaBlockIterator::next_block(Block* block, bool* eof) {
    DCHECK_EQ(block->rows(), 0);
    RETURN_IF_ERROR(_cursor.ensure_started());
    if (_cursor.eof()) {
        *eof = true;
        return Status::OK();
    }
    if (_group_columns.empty()) {
        // Clone from the first materialized input Block rather than `ReadSchema::create_read_block()`
        // in the constructor, because the input stream may replace placeholder columns (e.g.
        // `ColumnNothing` virtual columns) on its first batch.
        _group_columns = _cursor.block().clone_empty_columns();
    }

    auto target_columns_guard = block->mutate_columns_scoped();
    auto& target_columns = target_columns_guard.mutable_columns();
    size_t output_rows = 0;
    RETURN_IF_ERROR_OR_CATCH_EXCEPTION(_fill_block(&target_columns, &output_rows));
    *eof = output_rows == 0;
    DCHECK(!(*eof) || _cursor.eof());
    return Status::OK();
}

Status ChangelogMinDeltaBlockIterator::_fill_block(MutableColumns* target_columns,
                                                   size_t* output_rows) {
    while (*output_rows < _cursor.row_limit() && !_cursor.eof()) {
        RETURN_IF_ERROR(_collect_group());
        RETURN_IF_ERROR(_emit_group(target_columns, output_rows));
        for (auto& column : _group_columns) {
            column->clear();
        }
    }
    return Status::OK();
}

} // namespace doris
