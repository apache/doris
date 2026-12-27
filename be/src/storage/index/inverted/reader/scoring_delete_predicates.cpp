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
#include <numeric>
#include <roaring/roaring.hh>
#include <unordered_map>
#include <utility>

#include "common/cast_set.h"
#include "runtime/runtime_state.h"
#include "storage/iterators.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/row_ranges.h"
#include "storage/segment/segment.h"

namespace doris {
namespace {

constexpr int64_t kBatchRows = 4096;

// Evaluates DELETEs on one segment. Each condition column is read at most once per batch, however
// many DELETEs use it.
class SegmentDeletes {
public:
    SegmentDeletes(const std::shared_ptr<segment_v2::Segment>& segment, const ReadSchema& schema,
                   const StorageReadOptions& read_options)
            : _segment(segment), _schema(schema), _read_options(read_options) {}

    // Registers a DELETE, unless zone maps show that it removes nothing from the segment.
    Status add(const DeleteConditions& conditions);
    // Adds the rows that the registered DELETEs remove.
    Status collect(RuntimeState* state, roaring::Roaring* hidden);

private:
    struct Column {
        std::unique_ptr<segment_v2::ColumnIterator> iterator;
        // The values of the current batch, or nullptr while no condition needed them.
        MutableColumnPtr values;
    };

    struct Delete {
        const DeleteConditions* conditions;
        // The rows that zone maps cannot rule out, as ascending ranges.
        segment_v2::RowRanges rows;
        size_t next_range = 0;

        // Batches come in ascending order, so a range that ends before a batch is done.
        bool overlaps(int64_t begin, int64_t end) {
            while (next_range < rows.range_size() && rows.get_range_to(next_range) <= begin) {
                ++next_range;
            }
            return next_range < rows.range_size() && rows.get_range_from(next_range) < end;
        }
    };

    // Removes the pages that cannot meet the condition from `rows`.
    Status _prune(const std::shared_ptr<const ColumnPredicate>& condition,
                  segment_v2::RowRanges* rows);
    Status _get_iterator(ColumnId ordinal, segment_v2::ColumnIterator** iterator);
    Status _get_values(ColumnId ordinal, const IColumn** values);
    Status _collect_batch(const DeleteConditions& conditions, roaring::Roaring* hidden);

    const std::shared_ptr<segment_v2::Segment>& _segment;
    const ReadSchema& _schema;
    const StorageReadOptions& _read_options;
    std::unordered_map<ColumnId, Column> _columns;
    std::vector<Delete> _deletes;
    segment_v2::RowRanges _rows_to_read;
    uint32_t _batch_begin = 0;
    uint16_t _batch_rows = 0;
};

Status SegmentDeletes::add(const DeleteConditions& conditions) {
    if (conditions.column_predicate_vec.empty()) {
        return Status::OK();
    }
    auto rows = segment_v2::RowRanges::create_single(_segment->num_rows());
    for (const auto& condition : conditions.column_predicate_vec) {
        RETURN_IF_ERROR(_prune(condition, &rows));
        if (rows.is_empty()) {
            return Status::OK();
        }
    }
    segment_v2::RowRanges::ranges_union(_rows_to_read, rows, &_rows_to_read);
    _deletes.push_back({.conditions = &conditions, .rows = std::move(rows)});
    return Status::OK();
}

Status SegmentDeletes::collect(RuntimeState* state, roaring::Roaring* hidden) {
    for (size_t i = 0; i < _rows_to_read.range_size(); ++i) {
        const int64_t range_end = _rows_to_read.get_range_to(i);
        for (int64_t begin = _rows_to_read.get_range_from(i); begin < range_end;
             begin += kBatchRows) {
            if (state != nullptr) {
                RETURN_IF_CANCELLED(state);
            }
            const int64_t end = std::min(begin + kBatchRows, range_end);
            _batch_begin = cast_set<uint32_t>(begin);
            _batch_rows = cast_set<uint16_t>(end - begin);
            for (auto& [_, column] : _columns) {
                column.values = nullptr;
            }
            for (auto& del : _deletes) {
                if (del.overlaps(begin, end)) {
                    RETURN_IF_ERROR(_collect_batch(*del.conditions, hidden));
                }
            }
        }
    }
    return Status::OK();
}

Status SegmentDeletes::_prune(const std::shared_ptr<const ColumnPredicate>& condition,
                              segment_v2::RowRanges* rows) {
    AndBlockColumnPredicate filter;
    filter.add_column_predicate(SingleColumnBlockPredicate::create_unique(condition));
    const auto ordinal = condition->column_id();

    // The zone map of the whole segment is in its footer, so check it before page zone maps.
    std::shared_ptr<segment_v2::ColumnReader> reader;
    RETURN_IF_ERROR(_segment->get_column_reader_for_pruning(*_schema.column(ordinal), _read_options,
                                                            &reader));
    bool may_match = true;
    RETURN_IF_ERROR(reader->match_condition(&filter, &may_match));
    if (!may_match) {
        rows->clear();
        return Status::OK();
    }

    segment_v2::ColumnIterator* iterator = nullptr;
    RETURN_IF_ERROR(_get_iterator(ordinal, &iterator));
    auto pages = segment_v2::RowRanges::create_single(_segment->num_rows());
    RETURN_IF_ERROR(iterator->get_row_ranges_by_zone_map(&filter, nullptr, &pages));
    segment_v2::RowRanges::ranges_intersection(*rows, pages, rows);
    return Status::OK();
}

Status SegmentDeletes::_get_iterator(ColumnId ordinal, segment_v2::ColumnIterator** iterator) {
    auto& column_iterator = _columns[ordinal].iterator;
    if (column_iterator == nullptr) {
        RETURN_IF_ERROR(_segment->new_column_iterator(*_schema.column(ordinal), &column_iterator,
                                                      &_read_options));
        RETURN_IF_ERROR(column_iterator->init(segment_v2::ColumnIteratorOptions {
                .use_page_cache = _read_options.use_page_cache,
                .file_reader = _segment->file_reader().get(),
                .stats = _read_options.stats,
                .io_ctx = _read_options.io_ctx,
        }));
    }
    *iterator = column_iterator.get();
    return Status::OK();
}

Status SegmentDeletes::_get_values(ColumnId ordinal, const IColumn** values) {
    auto& batch = _columns[ordinal].values;
    if (!batch) {
        segment_v2::ColumnIterator* iterator = nullptr;
        RETURN_IF_ERROR(_get_iterator(ordinal, &iterator));
        RETURN_IF_ERROR(iterator->seek_to_ordinal(_batch_begin));
        // A plain column decodes dictionary values, so conditions compare values and not codes.
        batch = _schema.data_type(ordinal)->create_column();
        size_t rows = _batch_rows;
        RETURN_IF_ERROR(iterator->next_batch(&rows, batch));
        if (rows != _batch_rows) {
            return Status::Corruption("segment {} predicate column {} ended after {} of {} rows",
                                      _segment->id(), ordinal, _batch_begin + rows,
                                      _segment->num_rows());
        }
    }
    *values = batch.get();
    return Status::OK();
}

Status SegmentDeletes::_collect_batch(const DeleteConditions& conditions,
                                      roaring::Roaring* hidden) {
    std::array<uint16_t, kBatchRows> selected;
    std::iota(selected.begin(), selected.begin() + _batch_rows, uint16_t {0});
    uint16_t matched = _batch_rows;
    for (const auto& condition : conditions.column_predicate_vec) {
        const IColumn* values = nullptr;
        RETURN_IF_ERROR(_get_values(condition->column_id(), &values));
        matched = condition->evaluate(*values, selected.data(), matched);
        if (matched == 0) {
            return Status::OK();
        }
    }
    std::array<uint32_t, kBatchRows> row_ids;
    std::transform(selected.begin(), selected.begin() + matched, row_ids.begin(),
                   [this](uint16_t row) { return _batch_begin + row; });
    hidden->addMany(matched, row_ids.data());
    return Status::OK();
}

} // namespace

Status ScoringDeletePredicates::init(const std::vector<RowsetMetaSharedPtr>& predicates,
                                     int64_t read_version, const TabletSchemaSPtr& tablet_schema) {
    // Match a scan's current types for existing UIDs (including widened columns), then let
    // DeleteHandler recover dropped UIDs from the schema that recorded each DELETE. A same-name
    // replacement must not reinterpret a predicate on the dropped column.
    _schema = std::make_shared<ReadSchema>(tablet_schema->columns());
    std::vector<TabletColumn> columns;
    RETURN_IF_ERROR(_handler.init(predicates, read_version, _schema, &columns, /*negated=*/false));
    _schema->append_dropped_columns(std::move(columns));
    return Status::OK();
}

Status ScoringDeletePredicates::collect(const std::shared_ptr<segment_v2::Segment>& segment,
                                        int64_t rowset_version,
                                        const StorageReadOptions& read_options, RuntimeState* state,
                                        roaring::Roaring* hidden) const {
    SegmentDeletes deletes(segment, *_schema, read_options);
    for (const auto& conditions : _handler.conditions()) {
        if (state != nullptr) {
            RETURN_IF_CANCELLED(state);
        }
        // A DELETE at version 5 affects a rowset ending at 4, never one inserted at version 6.
        if (conditions.filter_version > rowset_version) {
            RETURN_IF_ERROR(deletes.add(conditions));
        }
    }
    return deletes.collect(state, hidden);
}
} // namespace doris
