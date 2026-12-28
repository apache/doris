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

#include "storage/index/inverted/reader/scoring_delete_predicates.h"

#include <algorithm>
#include <array>
#include <iterator>
#include <numeric>
#include <unordered_map>
#include <utility>

#include "common/cast_set.h"
#include "core/block/adaptive_block_size_predictor.h"
#include "core/field.h"
#include "runtime/runtime_state.h"
#include "storage/iterators.h"
#include "storage/predicate/column_predicate.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/row_ranges.h"
#include "storage/segment/segment.h"
#include "storage/utils.h"

namespace doris {
namespace {

constexpr int kMaxBatchRows = 4096;

// Finds the rows of one segment that DELETEs remove. It walks through the segment once, page by
// page, and asks the zone maps of the pages at hand which DELETEs can remove rows there. Only the
// columns of those DELETEs are read, a batch at a time.
class SegmentDeletes {
public:
    SegmentDeletes(const std::shared_ptr<segment_v2::Segment>& segment, const ReadSchema& schema,
                   const StorageReadOptions& read_options)
            : _segment(segment),
              _schema(schema),
              _read_options(read_options),
              _column_options {.use_page_cache = read_options.use_page_cache,
                               .file_reader = segment->file_reader().get(),
                               .stats = read_options.stats,
                               .io_ctx = read_options.io_ctx} {}

    // Registers a DELETE, unless the segment as a whole shows that it removes nothing.
    Status add(const DeleteConditions& conditions);
    // Adds the rows that the registered DELETEs remove to the ascending list `hidden`.
    Status collect(RuntimeState* state, DorisVector<uint32_t>* hidden);

private:
    struct Column {
        std::shared_ptr<segment_v2::ColumnReader> reader;
        // Whether the column was added after the segment was written, so that it has one value and
        // no pages.
        bool is_constant = false;
        // The conditions of registered DELETEs on this column, by their place in _conditions.
        std::vector<size_t> conditions;
        bool has_range_condition = false;

        // Describes the whole segment before the first page, then the current page.
        segment_v2::ZoneMap zone_map;
        // Null without zone maps per page.
        const std::vector<ZoneMapPB>* page_zone_maps = nullptr;
        uint32_t next_page = 0;
        // The end of the current page.
        int64_t page_end = 0;

        std::unique_ptr<segment_v2::ColumnIterator> iterator;
        // The values of the batch that starts at row `values_begin`.
        MutableColumnPtr values;
        int64_t values_begin = -1;
    };

    struct Condition {
        std::shared_ptr<ColumnPredicate> predicate;
        Column* column = nullptr;
        // What is known about all rows of the segment, then about those of the current page.
        bool may_match = true;
        bool matches_all = false;

        // Returns whether `may_match` changed.
        bool check_zone_map() {
            const auto& zone_map = column->zone_map;
            const bool could_match = may_match;
            may_match = zone_map.pass_all || predicate->evaluate_and(zone_map);
            matches_all = may_match && !zone_map.pass_all && is_met_by_all(zone_map);
            return may_match != could_match;
        }

        // Whether all values under a zone map meet the condition, given that some can.
        bool is_met_by_all(const segment_v2::ZoneMap& zone_map) const {
            const auto type = predicate->type();
            if (type == PredicateType::IS_NULL || type == PredicateType::IS_NOT_NULL) {
                return !zone_map.has_null || !zone_map.has_not_null;
            }
            // Scans ask the same to skip the pages whose rows a DELETE removes.
            return predicate->evaluate_del(zone_map);
        }
    };

    // A DELETE removes the rows that meet all of its conditions: _conditions[begin, end).
    struct Delete {
        size_t begin;
        size_t end;
    };

    Status _get_column(ColumnId ordinal, Column** out);
    // Sets `is_changed` if a condition on the column begins or ceases to be able to match.
    Status _enter_next_page(ColumnId ordinal, Column* column, bool* is_changed);
    void _find_active_deletes();
    // Limits what the values of a batch take, as a scan does for its first batch. A page of
    // dictionary codes can stand for far more.
    int64_t _get_batch_rows(const RuntimeState& state) const;
    Status _read_values(ColumnId ordinal, int64_t begin, int64_t end, Column* column);
    // Adds the rows of [begin, end) that DELETEs remove and `hidden` does not list to `found`.
    Status _collect_batch(int64_t begin, int64_t end, const DorisVector<uint32_t>& hidden,
                          DorisVector<uint32_t>* found);

    const std::shared_ptr<segment_v2::Segment>& _segment;
    const ReadSchema& _schema;
    const StorageReadOptions& _read_options;
    const segment_v2::ColumnIteratorOptions _column_options;

    // Conditions point to the columns, whose addresses an unordered_map keeps.
    std::unordered_map<ColumnId, Column> _columns;
    std::vector<Condition> _conditions;
    std::vector<Delete> _deletes;
    bool _removes_all_rows = false;
    // The DELETEs that can remove rows of the current pages.
    std::vector<Delete> _active_deletes;
};

Status SegmentDeletes::add(const DeleteConditions& conditions) {
    // The scan ignores a DELETE without conditions, too.
    if (_removes_all_rows || conditions.column_predicate_vec.empty()) {
        return Status::OK();
    }
    const size_t begin = _conditions.size();
    for (const auto& predicate : conditions.column_predicate_vec) {
        // Predicates remember what they look up in the dictionary of a segment, so use a copy.
        Condition condition {.predicate = predicate->clone(predicate->column_id())};
        RETURN_IF_ERROR(_get_column(predicate->column_id(), &condition.column));
        if (condition.column->is_constant) {
            uint16_t row = 0;
            condition.may_match =
                    condition.predicate->evaluate(*condition.column->values, &row, 1) > 0;
            condition.matches_all = condition.may_match;
        } else {
            condition.check_zone_map();
        }
        if (!condition.may_match) {
            _conditions.resize(begin);
            return Status::OK();
        }
        if (!condition.matches_all) {
            _conditions.push_back(std::move(condition));
        }
    }
    if (_conditions.size() > begin) {
        _deletes.push_back({.begin = begin, .end = _conditions.size()});
    } else {
        _removes_all_rows = true;
    }
    return Status::OK();
}

Status SegmentDeletes::collect(RuntimeState* state, DorisVector<uint32_t>* hidden) {
    const int64_t num_rows = _segment->num_rows();
    if (_removes_all_rows) {
        hidden->resize(num_rows);
        std::iota(hidden->begin(), hidden->end(), 0);
        return Status::OK();
    }
    if (_deletes.empty() || num_rows == 0) {
        return Status::OK();
    }
    for (size_t i = 0; i < _conditions.size(); ++i) {
        const auto& condition = _conditions[i];
        condition.column->conditions.push_back(i);
        condition.column->has_range_condition |=
                PredicateTypeTraits::is_range(condition.predicate->type());
    }
    _find_active_deletes();

    const int64_t batch_rows = _get_batch_rows(*state);
    DorisVector<uint32_t> found;
    int64_t end = 0;
    for (int64_t begin = 0; begin < num_rows; begin = end) {
        RETURN_IF_CANCELLED(state);
        // Stop where a column enters a new page, so that zone maps describe all rows of a batch and
        // a batch reads at most one page of each column.
        end = num_rows;
        bool is_changed = false;
        for (auto& [ordinal, column] : _columns) {
            if (column.conditions.empty()) {
                continue;
            }
            if (column.page_end == begin) {
                RETURN_IF_ERROR(_enter_next_page(ordinal, &column, &is_changed));
            }
            end = std::min(end, column.page_end);
        }
        if (is_changed) {
            _find_active_deletes();
        }
        if (!_active_deletes.empty()) {
            end = std::min(end, begin + batch_rows);
            RETURN_IF_ERROR(_collect_batch(begin, end, *hidden, &found));
        }
    }

    if (hidden->empty()) {
        hidden->swap(found);
    } else if (!found.empty()) {
        DorisVector<uint32_t> merged;
        merged.reserve(hidden->size() + found.size());
        std::ranges::merge(*hidden, found, std::back_inserter(merged));
        hidden->swap(merged);
    }
    return Status::OK();
}

Status SegmentDeletes::_get_column(ColumnId ordinal, Column** out) {
    auto [it, is_new] = _columns.try_emplace(ordinal);
    auto& column = it->second;
    if (is_new) {
        RETURN_IF_ERROR(_segment->get_column_reader_for_pruning(*_schema.column(ordinal),
                                                                _read_options, &column.reader));
        column.is_constant =
                dynamic_cast<segment_v2::ConstantColumnReader*>(column.reader.get()) != nullptr;
        if (column.is_constant) {
            RETURN_IF_ERROR(_read_values(ordinal, 0, 1, &column));
        } else if (column.reader->has_zone_map()) {
            RETURN_IF_ERROR(column.reader->get_segment_zone_map(&column.zone_map));
        } else {
            column.zone_map.pass_all = true;
        }
    }
    *out = &column;
    return Status::OK();
}

Status SegmentDeletes::_enter_next_page(ColumnId ordinal, Column* column, bool* is_changed) {
    if (column->next_page == 0) {
        RETURN_IF_ERROR(
                column->reader->get_page_zone_maps(_column_options, &column->page_zone_maps));
    }
    segment_v2::RowRange rows;
    RETURN_IF_ERROR(
            column->reader->get_row_range_for_page(column->next_page, _column_options, &rows));
    const auto* zone_maps = column->page_zone_maps;
    const bool is_last = rows.to() == _segment->num_rows();
    if (rows.from() != column->page_end || rows.to() <= rows.from() ||
        rows.to() > _segment->num_rows() ||
        (zone_maps != nullptr && (column->next_page >= zone_maps->size() ||
                                  is_last != (column->next_page + 1 == zone_maps->size())))) {
        return Status::Corruption("segment {} column {} has a broken index for page {}",
                                  _segment->id(), ordinal, column->next_page);
    }
    if (zone_maps != nullptr) {
        column->zone_map = {};
        RETURN_IF_ERROR(segment_v2::ZoneMap::from_proto((*zone_maps)[column->next_page],
                                                        column->reader->get_vec_data_type(),
                                                        column->zone_map));
        for (const size_t i : column->conditions) {
            *is_changed |= _conditions[i].check_zone_map();
        }
    }
    column->page_end = rows.to();
    ++column->next_page;
    return Status::OK();
}

void SegmentDeletes::_find_active_deletes() {
    _active_deletes.clear();
    for (const auto& del : _deletes) {
        if (std::all_of(_conditions.begin() + del.begin, _conditions.begin() + del.end,
                        [](const Condition& condition) { return condition.may_match; })) {
            _active_deletes.push_back(del);
        }
    }
}

int64_t SegmentDeletes::_get_batch_rows(const RuntimeState& state) const {
    double segment_bytes = 0;
    for (const auto& [_, column] : _columns) {
        if (!column.conditions.empty()) {
            segment_bytes += static_cast<double>(column.reader->raw_data_bytes());
        }
    }
    const int max_rows = std::min(kMaxBatchRows, state.batch_size());
    const AdaptiveBlockSizePredictor predictor(state.preferred_block_size_bytes(),
                                               segment_bytes / _segment->num_rows(), max_rows,
                                               max_rows);
    return cast_set<int64_t>(predictor.predict_next_rows());
}

Status SegmentDeletes::_read_values(ColumnId ordinal, int64_t begin, int64_t end, Column* column) {
    if (column->values_begin == begin) {
        return Status::OK();
    }
    if (column->iterator == nullptr) {
        RETURN_IF_ERROR(_segment->new_column_iterator(*_schema.column(ordinal), &column->iterator,
                                                      &_read_options));
        RETURN_IF_ERROR(column->iterator->init(_column_options));
        // As in the scan, strings stay dictionary codes, which predicates look up per segment.
        column->values = ReadSchema::get_predicate_column_ptr(_schema.data_type(ordinal),
                                                              _read_options.io_ctx.reader_type);
        column->values->set_rowset_segment_id({_segment->rowset_id(), _segment->id()});
    }
    column->values->clear();
    column->values_begin = begin;
    const auto rows = cast_set<size_t>(end - begin);
    size_t rows_read = rows;
    RETURN_IF_ERROR(column->iterator->seek_to_ordinal(begin));
    RETURN_IF_ERROR(column->iterator->next_batch(&rows_read, column->values));
    if (rows_read != rows) {
        return Status::Corruption("segment {} column {} ended after {} of {} rows", _segment->id(),
                                  ordinal, begin + rows_read, _segment->num_rows());
    }
    // Range conditions need codes in the order of the values, and other conditions on the column
    // then have to see the same codes.
    if (column->has_range_condition) {
        column->values->convert_dict_codes_if_necessary();
    }
    return Status::OK();
}

Status SegmentDeletes::_collect_batch(int64_t begin, int64_t end,
                                      const DorisVector<uint32_t>& hidden,
                                      DorisVector<uint32_t>* found) {
    // Rows are offsets from `begin`.
    std::array<uint16_t, kMaxBatchRows> visible;
    uint16_t num_visible = 0;
    const auto rows = cast_set<uint16_t>(end - begin);
    auto next_hidden = std::ranges::lower_bound(hidden, begin);
    for (uint16_t row = 0; row < rows; ++row) {
        if (next_hidden != hidden.end() && *next_hidden == begin + row) {
            ++next_hidden;
        } else {
            visible[num_visible++] = row;
        }
    }

    std::array<bool, kMaxBatchRows> is_found {};
    std::array<uint16_t, kMaxBatchRows> matched;
    for (const auto& del : _active_deletes) {
        // A row needs to match only one DELETE.
        if (num_visible == 0) {
            break;
        }
        std::copy_n(visible.begin(), num_visible, matched.begin());
        uint16_t num_matched = num_visible;
        for (size_t i = del.begin; i < del.end && num_matched > 0; ++i) {
            const auto& condition = _conditions[i];
            if (condition.matches_all) {
                continue;
            }
            RETURN_IF_ERROR(
                    _read_values(condition.predicate->column_id(), begin, end, condition.column));
            num_matched = condition.predicate->evaluate(*condition.column->values, matched.data(),
                                                        num_matched);
        }
        if (num_matched > 0) {
            std::for_each_n(matched.begin(), num_matched,
                            [&](uint16_t row) { is_found[row] = true; });
            num_visible = cast_set<uint16_t>(
                    std::remove_if(visible.begin(), visible.begin() + num_visible,
                                   [&](uint16_t row) { return is_found[row]; }) -
                    visible.begin());
        }
    }
    for (uint16_t row = 0; row < rows; ++row) {
        if (is_found[row]) {
            found->push_back(cast_set<uint32_t>(begin + row));
        }
    }
    return Status::OK();
}

} // namespace

Status ScoringDeletePredicates::init(const std::vector<RowsetMetaSharedPtr>& predicates,
                                     int64_t read_version, const TabletSchemaSPtr& tablet_schema) {
    // Match a scan's current types for existing UIDs (including widened columns), then let
    // DeleteHandler recover dropped UIDs from the schema that recorded each DELETE. A same-name
    // replacement must not reinterpret a predicate on the dropped column.
    std::vector<TabletColumnPtr> columns;
    if (!predicates.empty()) {
        columns = tablet_schema->columns();
    } else if (tablet_schema->delete_sign_idx() >= 0) {
        columns.push_back(tablet_schema->columns()[tablet_schema->delete_sign_idx()]);
    }
    _schema = std::make_shared<ReadSchema>(std::move(columns));
    std::vector<TabletColumn> dropped_columns;
    RETURN_IF_ERROR(_handler.init(predicates, read_version, _schema, &dropped_columns,
                                  /*negated=*/false));

    if (const auto ordinal = _schema->delete_sign_ordinal(); ordinal >= 0) {
        // Any sign other than 0 deletes the row.
        _delete_sign.column_predicate_vec.push_back(create_comparison_predicate<PredicateType::NE>(
                ordinal, DELETE_SIGN, _schema->data_type(ordinal),
                Field::create_field<TYPE_TINYINT>(0), /*opposite=*/false));
    }
    _schema->append_dropped_columns(std::move(dropped_columns));
    return Status::OK();
}

Status ScoringDeletePredicates::collect(const std::shared_ptr<segment_v2::Segment>& segment,
                                        int64_t rowset_version,
                                        const StorageReadOptions& read_options, RuntimeState* state,
                                        DorisVector<uint32_t>* hidden) const {
    SegmentDeletes deletes(segment, *_schema, read_options);
    RETURN_IF_ERROR(deletes.add(_delete_sign));
    for (const auto& conditions : _handler.conditions()) {
        RETURN_IF_CANCELLED(state);
        // A DELETE at version 5 affects a rowset ending at 4, never one inserted at version 6.
        if (conditions.filter_version > rowset_version) {
            RETURN_IF_ERROR(deletes.add(conditions));
        }
    }
    return deletes.collect(state, hidden);
}
} // namespace doris
