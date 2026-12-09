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

#include "storage/rowset/beta_rowset_reader.h"

#include <stddef.h>

#include <algorithm>
#include <memory>
#include <optional>
#include <ostream>
#include <roaring/roaring.hh>
#include <set>
#include <string>
#include <utility>

#include "common/logging.h"
#include "common/status.h"
#include "core/block/block.h"
#include "io/io_common.h"
#include "runtime/descriptors.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "storage/changelog.h"
#include "storage/delete/delete_handler.h"
#include "storage/iterator/vgeneric_iterators.h"
#include "storage/key/row_key_encoder.h"
#include "storage/olap_define.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/column_predicate.h"
#include "storage/row_cursor.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/schema.h"
#include "storage/segment/lazy_init_segment_iterator.h"
#include "storage/segment/segment.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "util/debug_points.h"

namespace doris {
using namespace ErrorCode;

namespace {

struct EncodedBoundsRange {
    std::optional<std::string> lower;
    std::optional<std::string> upper;
};

std::vector<EncodedBoundsRange> encode_bounds_ranges(
        const std::vector<StorageReadOptions::KeyRange>& ranges, const TabletSchema& schema) {
    std::vector<EncodedBoundsRange> result;
    const auto key_count = schema.num_key_columns();
    for (const auto& range : ranges) {
        // A partial logical endpoint does not have the full-key encoding stored in
        // bounds. Leave that interval to the short-key/PK index instead of padding
        // variable-length fields with bytes that need not bound the logical range.
        if ((range.lower_key != nullptr && range.lower_key->field_count() != key_count) ||
            (range.upper_key != nullptr && range.upper_key->field_count() != key_count)) {
            return {};
        }
        bool equality = range.lower_key != nullptr && range.upper_key != nullptr &&
                        range.include_lower && range.include_upper;
        for (size_t cid = 0; equality && cid < key_count; ++cid) {
            const auto column = cast_set<uint32_t>(cid);
            equality = range.lower_key->field(column) == range.upper_key->field(column);
        }
        // Encoded equality can prove absence even for (VARCHAR, INT). A logical
        // range cannot: ("a", 0) and ("a\x01z", 0) have reversed byte order.
        if (!equality && !RowKeyEncoder::full_key_is_order_preserving(schema)) {
            return {};
        }
        EncodedBoundsRange encoded;
        if (range.lower_key != nullptr) {
            encoded.lower.emplace();
            range.lower_key->encode_key<true>(&*encoded.lower, key_count);
        }
        if (range.upper_key != nullptr) {
            encoded.upper.emplace();
            range.upper_key->encode_key<true>(&*encoded.upper, key_count);
        }
        result.push_back(std::move(encoded));
    }
    return result;
}

bool bounds_exclude_ranges(const KeyBoundsPB& bounds, bool truncated,
                           const std::vector<EncodedBoundsRange>& ranges) {
    // Ranges form a union. One interval that may intersect is sufficient to keep
    // the segment. Treat exclusive endpoints as inclusive supersets here.
    return std::all_of(ranges.begin(), ranges.end(), [&](const auto& range) {
        return (range.lower.has_value() &&
                Slice::lhs_is_strictly_less_than_rhs(Slice(bounds.max_key()), truncated,
                                                     Slice(*range.lower), false)) ||
               (range.upper.has_value() &&
                Slice::lhs_is_strictly_less_than_rhs(Slice(*range.upper), false,
                                                     Slice(bounds.min_key()), truncated));
    });
}

} // namespace

BetaRowsetReader::BetaRowsetReader(BetaRowsetSharedPtr rowset)
        : _read_context(nullptr),
          _rowset(std::move(rowset)),
          _stats(&_owned_stats),
          _read_options(_owned_stats) {
    _rowset->acquire();
}

void BetaRowsetReader::reset_read_options() {
    _read_options.delete_condition_predicates = AndBlockColumnPredicate::create_shared();
    _read_options.column_predicates.clear();
    _read_options.col_id_to_predicates.clear();
    _read_options.del_predicates_for_zone_map.clear();
    _read_options.key_ranges.clear();
}

RowsetReaderSharedPtr BetaRowsetReader::clone() {
    return RowsetReaderSharedPtr(new BetaRowsetReader(_rowset));
}

bool BetaRowsetReader::is_merge_iterator() const {
    if (!_read_context->need_ordered_result || _get_segment_num() <= 1) {
        return false;
    }
    // MOW's segment ordering uses its existing overlap/cluster-key contract, not
    // logical primary-key bounds. Keep that decision separate from PK pruning.
    if (_read_context->enable_unique_key_merge_on_write) {
        return _rowset->rowset_meta()->is_segments_overlapping();
    }
    // An old ordered compactor may have linked byte-disjoint (VARCHAR, INT)
    // segments in the wrong logical order and declared NONOVERLAPPING. A range
    // rowset also bypasses is_segments_overlapping(), so it needs this check too.
    const auto* schema = _read_context->key_bounds_schema;
    return schema == nullptr || !RowKeyEncoder::full_key_is_order_preserving(*schema) ||
           _key_bounds_meta == nullptr || _key_bounds_meta->segments_overlap() == OVERLAPPING;
}

void BetaRowsetReader::update_profile(RuntimeProfile* profile) {
    if (_iterator != nullptr) {
        _iterator->update_profile(profile);
    }
}

Status BetaRowsetReader::get_segment_iterators(RowsetReaderContext* read_context,
                                               std::vector<RowwiseIteratorUPtr>* out_iters,
                                               bool use_cache) {
    _read_context = read_context;
    // The segment iterator is created with its own statistics,
    // and the member variable '_stats'  is initialized by '_stats(&owned_stats)'.
    // The choice of statistics used depends on the workload of the rowset reader.
    // For instance, if it's for query, the get_segment_iterators function
    // will receive one valid read_context with corresponding valid statistics,
    // and we will use those statistics.
    // However, for compaction or schema change workloads,
    // the read_context passed to the function will have null statistics,
    // and in such cases we will try to use the beta rowset reader's own statistics.
    if (_read_context->stats != nullptr) {
        _stats = _read_context->stats;
    }
    SCOPED_RAW_TIMER(&_stats->rowset_reader_get_segment_iterators_timer_ns);

    RETURN_IF_ERROR(_rowset->load());

    // convert RowsetReaderContext to StorageReadOptions
    _read_options.block_row_max = read_context->batch_size;
    _read_options.preferred_block_size_bytes = read_context->preferred_block_size_bytes;
    _read_options.stats = _stats;
    _read_options.push_down_agg_type_opt = _read_context->push_down_agg_type_opt;
    _read_options.common_expr_ctxs_push_down = _read_context->common_expr_ctxs_push_down;
    _read_options.virtual_column_exprs = _read_context->virtual_column_exprs;

    _read_options.all_access_paths = _read_context->all_access_paths;
    _read_options.predicate_access_paths = _read_context->predicate_access_paths;

    _read_options.ann_topn_runtime = _read_context->ann_topn_runtime;
    _read_options.score_runtime = _read_context->score_runtime;
    _read_options.collection_statistics = _read_context->collection_statistics;
    _read_options.rowset_id = _rowset->rowset_id();
    _read_options.version = _rowset->version();
    _read_options.commit_tso = _rowset->rowset_meta()->commit_tso();
    _read_options.tablet_id = _rowset->rowset_meta()->tablet_id();
    _read_options.read_limit = _topn_limit;
    if (_read_context->lower_bound_keys != nullptr) {
        DORIS_CHECK(_read_context->upper_bound_keys != nullptr);
        DORIS_CHECK_EQ(_read_context->lower_bound_keys->size(),
                       _read_context->upper_bound_keys->size());
        for (int i = 0; i < _read_context->lower_bound_keys->size(); ++i) {
            const auto& lower_bound = _read_context->lower_bound_keys->at(i);
            const auto& upper_bound = _read_context->upper_bound_keys->at(i);
            const auto* lower_key = lower_bound.has_value() ? &*lower_bound : nullptr;
            const auto* upper_key = upper_bound.has_value() ? &*upper_bound : nullptr;
            _read_options.key_ranges.emplace_back(
                    lower_key, _read_context->is_lower_keys_included->at(i), upper_key,
                    _read_context->is_upper_keys_included->at(i));
        }
    }

    const auto& read_schema = _read_context->read_schema;
    std::set<ColumnId> delete_columns;
    if (_read_context->delete_handler != nullptr) {
        _read_context->delete_handler->get_delete_conditions_after_version(
                _rowset->end_version(), _read_options.delete_condition_predicates.get(),
                &_read_options.del_predicates_for_zone_map);
        _read_options.delete_condition_predicates->get_all_column_ids(delete_columns);
    }
    // Disable condition cache if you have delete condition.
    _read_context->condition_cache_digest =
            delete_columns.empty() ? _read_context->condition_cache_digest : 0;
    // create segment iterators
    VLOG_NOTICE << "read columns size: " << read_schema->num_read_columns();
    _read_options.extra_columns = _read_context->extra_columns;
    if (_read_context->predicates != nullptr) {
        _read_options.column_predicates.insert(_read_options.column_predicates.end(),
                                               _read_context->predicates->begin(),
                                               _read_context->predicates->end());
        for (auto pred : *(_read_context->predicates)) {
            if (_read_options.col_id_to_predicates.count(pred->column_id()) < 1) {
                _read_options.col_id_to_predicates.insert(
                        {pred->column_id(), AndBlockColumnPredicate::create_shared()});
            }
            _read_options.col_id_to_predicates[pred->column_id()]->add_column_predicate(
                    SingleColumnBlockPredicate::create_unique(pred));
        }
    }

    // Take a delete-bitmap for each segment, the bitmap contains all deletes
    // until the max read version, which is read_context->version.second
    if (_read_context->delete_bitmap != nullptr) {
        {
            SCOPED_RAW_TIMER(&_stats->delete_bitmap_get_agg_ns);
            RowsetId rowset_id = rowset()->rowset_id();
            for (auto seg : rowset()->segments()) {
                uint32_t seg_id = cast_set<uint32_t>(seg.id());
                auto d = _read_context->delete_bitmap->get_agg(
                        {rowset_id, seg_id, _read_context->version.second});
                if (d->isEmpty()) {
                    continue; // Empty delete bitmap for the segment
                }
                VLOG_TRACE << "Get the delete bitmap for rowset: " << rowset_id.to_string()
                           << ", segment id:" << seg_id << ", size:" << d->cardinality();
                _read_options.delete_bitmap.emplace(seg_id, std::move(d));
            }
        }
    }

    if (_should_push_down_value_predicates()) {
        // sequence mapping currently only support merge on read, so can not push down value predicates
        if (_read_context->value_predicates != nullptr &&
            !_read_context->read_schema->tablet_has_sequence_map()) {
            _read_options.column_predicates.insert(_read_options.column_predicates.end(),
                                                   _read_context->value_predicates->begin(),
                                                   _read_context->value_predicates->end());
            for (auto pred : *(_read_context->value_predicates)) {
                if (_read_options.col_id_to_predicates.count(pred->column_id()) < 1) {
                    _read_options.col_id_to_predicates.insert(
                            {pred->column_id(), AndBlockColumnPredicate::create_shared()});
                }
                _read_options.col_id_to_predicates[pred->column_id()]->add_column_predicate(
                        SingleColumnBlockPredicate::create_unique(pred));
            }
        }
    }
    _read_options.use_page_cache = _read_context->use_page_cache;
    _read_options.tablet_has_extracted_variant_columns =
            _read_context->read_schema->tablet_has_extracted_variant_columns();
    _read_options.variant_compaction_paths = _read_context->variant_compaction_paths;
    _read_options.enable_unique_key_merge_on_write =
            _read_context->enable_unique_key_merge_on_write;
    _read_options.topn_filter_source_node_ids = _read_context->topn_filter_source_node_ids;
    _read_options.read_orderby_key_reverse = _read_context->read_orderby_key_reverse;
    _read_options.use_insert_order_when_same = _read_context->use_insert_order_when_same;
    _read_options.read_changelog = _read_context->read_changelog;
    // Changelog TSO drives the merge tie-break and is therefore part of the exact
    // read schema shared by the rowset merge.
    if (int32_t tso_ordinal = read_schema->tso_ordinal(); tso_ordinal >= 0) {
        _read_options.changelog_tso_idx = tso_ordinal;
    }
    _read_options.read_orderby_key_columns = _read_context->read_orderby_key_columns;
    _read_options.io_ctx = _read_context->io_ctx;
    _read_options.io_ctx.reader_type = _read_context->reader_type;
    _read_options.io_ctx.file_cache_stats = &_stats->file_cache_stats;
    // Background readers keep disposable cache semantics and never inherit query read-ahead.
    if (_read_context->reader_type != ReaderType::READER_QUERY) {
        _read_options.io_ctx.is_disposable = true;
        _read_options.io_ctx.query_read_ahead.reset();
    }
    _read_options.runtime_state = _read_context->runtime_state;
    _read_options.output_columns = _read_context->output_columns;
    _read_options.target_cast_type_for_variants = _read_context->target_cast_type_for_variants;

    if (_read_context->condition_cache_digest) {
        for (const auto& key_range : _read_options.key_ranges) {
            _read_context->condition_cache_digest =
                    key_range.get_digest(_read_context->condition_cache_digest);
        }
        _read_options.condition_cache_digest = _read_context->condition_cache_digest;
    }

    _read_options.io_ctx.expiration_time = read_context->file_cache_expiration_time;

    bool enable_segment_cache = true;
    auto* state = read_context->runtime_state;
    if (state != nullptr) {
        enable_segment_cache = state->query_options().__isset.enable_segment_cache
                                       ? state->query_options().enable_segment_cache
                                       : true;
    }
    // When reader type is for query, session variable `enable_segment_cache` should be respected.
    bool should_use_cache = use_cache || (_read_context->reader_type == ReaderType::READER_QUERY &&
                                          enable_segment_cache);

    auto segment_count = _rowset->num_segments();
    auto [seg_start, seg_end] = _segment_offsets;
    // If seg_start == seg_end, it means that the segments of a rowset is not
    // split scanned by multiple scanners, and the rowset reader is used to read the whole rowset.
    if (seg_start == seg_end) {
        seg_start = 0;
        seg_end = segment_count;
    }
    if (_read_context->rowid_conversion != nullptr) {
        DORIS_CHECK_GE(read_schema->rowid_ordinal(), 0);
        // init segment rowid map for rowid conversion
        std::vector<uint32_t> segment_rows;
        RETURN_IF_ERROR(_rowset->get_segment_num_rows(&segment_rows, should_use_cache, _stats));
        std::vector<uint32_t> segment_ids;
        segment_ids.reserve(segment_rows.size());
        for (auto seg : rowset()->segments()) {
            segment_ids.push_back(cast_set<uint32_t>(seg.id()));
        }
        RETURN_IF_ERROR(_read_context->rowid_conversion->init_segment_map(
                rowset()->rowset_id(), segment_ids, segment_rows));
    }

    std::vector<EncodedBoundsRange> bounds_ranges;
    const auto* bounds_schema = _read_context->key_bounds_schema;
    _key_bounds_meta = _rowset->rowset_meta();
    if (bounds_schema != nullptr && _read_context->need_ordered_result &&
        !_read_context->enable_unique_key_merge_on_write) {
        // Unknown fixed-integer metadata can recover its ordering shortcut after
        // one bounded endpoint verification; unsafe physical layouts stay unknown.
        const auto layout = RowsetMeta::key_bounds_layout_digest(*bounds_schema, false);
        _key_bounds_meta = DORIS_TRY(
                _rowset->verified_key_bounds(layout, false, _stats, &_read_options.io_ctx));
        if (!_key_bounds_meta->has_trusted_segments_key_bounds(layout)) {
            _key_bounds_meta.reset();
        }
    }
    const auto& meta = *(_key_bounds_meta != nullptr ? _key_bounds_meta : _rowset->rowset_meta());
    // Provenance must match the query's layout. Testing that both layouts preserve
    // order does not detect a historical (INT) bound used to read (INT, INT DEFAULT 0).
    if (_read_context->reader_type == ReaderType::READER_QUERY && bounds_schema != nullptr &&
        !_read_options.key_ranges.empty() &&
        meta.has_trusted_segments_key_bounds(*bounds_schema,
                                             _read_context->enable_unique_key_merge_on_write)) {
        bounds_ranges = encode_bounds_ranges(_read_options.key_ranges, *bounds_schema);
    }
    const bool truncated = meta.is_segments_key_bounds_truncated();
    if (!bounds_ranges.empty() && meta.is_segments_key_bounds_aggregated()) {
        // An aggregate is a rowset-wide proof, never the bound of segment 0.
        if (bounds_exclude_ranges(meta.get_segments_key_bounds().Get(0), truncated,
                                  bounds_ranges)) {
            // Distinguish pre-open bounds pruning from later zonemap filtering in SQL tests.
            DBUG_EXECUTE_IF("BetaRowsetReader::key_bounds_pruned", {
                return Status::InternalError("segment key bounds pruning reached");
            });
            _stats->total_segment_number += seg_end - seg_start;
            _stats->filtered_segment_number += seg_end - seg_start;
            return Status::OK();
        }
        bounds_ranges.clear();
    }
    for (int64_t i = seg_start; i < seg_end; i++) {
        const auto pos = cast_set<size_t>(i);
        // Position, not physical segment id, indexes the bounds (including split
        // scans and cloud segment-list rowsets with non-contiguous physical ids).
        if (!bounds_ranges.empty() &&
            bounds_exclude_ranges(meta.segment(pos).key_bounds(), truncated, bounds_ranges)) {
            DBUG_EXECUTE_IF("BetaRowsetReader::key_bounds_pruned", {
                return Status::InternalError("segment key bounds pruning reached");
            });
            ++_stats->total_segment_number;
            ++_stats->filtered_segment_number;
            continue;
        }
        const auto seg = _rowset->segment(pos).ref();
        SCOPED_RAW_TIMER(&_stats->rowset_reader_create_iterators_timer_ns);
        std::unique_ptr<RowwiseIterator> iter;

        /// For iterators, we don't need to initialize them all at once when creating them.
        /// Instead, we should initialize each iterator separately when really using them.
        /// This optimization minimizes the lifecycle of resources like column readers
        /// and prevents excessive memory consumption, especially for wide tables.
        if (_segment_row_ranges.empty()) {
            _read_options.row_ranges.clear();
            iter = std::make_unique<LazyInitSegmentIterator>(_rowset, seg, should_use_cache,
                                                             read_schema, _read_options);
        } else {
            DCHECK_EQ(seg_end - seg_start, _segment_row_ranges.size());
            auto local_options = _read_options;
            local_options.row_ranges = _segment_row_ranges[i - seg_start];
            if (local_options.condition_cache_digest) {
                local_options.condition_cache_digest =
                        local_options.row_ranges.get_digest(local_options.condition_cache_digest);
            }
            iter = std::make_unique<LazyInitSegmentIterator>(_rowset, seg, should_use_cache,
                                                             read_schema, local_options);
        }

        if (iter->empty()) {
            continue;
        }
        out_iters->push_back(std::move(iter));
    }

    return Status::OK();
}

Status BetaRowsetReader::init(RowsetReaderContext* read_context, const RowSetSplits& rs_splits) {
    _read_context = read_context;
    _read_context->rowset_id = _rowset->rowset_id();
    _segment_offsets = rs_splits.segment_offsets;
    _segment_row_ranges = rs_splits.segment_row_ranges;
    return Status::OK();
}

Status BetaRowsetReader::_init_iterator_once() {
    return _init_iter_once.call([this] { return _init_iterator(); });
}

Status BetaRowsetReader::_init_iterator() {
    std::vector<RowwiseIteratorUPtr> iterators;
    RETURN_IF_ERROR(get_segment_iterators(_read_context, &iterators));

    SCOPED_RAW_TIMER(&_stats->rowset_reader_init_iterators_timer_ns);

    if (_read_context->merged_rows == nullptr) {
        _read_context->merged_rows = &_merged_rows;
    }
    // merge or union segment iterator
    if (is_merge_iterator()) {
        int32_t sequence_loc = _read_context->use_sequence_column_for_merge_order
                                       ? _read_context->read_schema->sequence_ordinal()
                                       : -1;
        if (_read_options.changelog_tso_idx != -1) {
            sequence_loc = _read_options.changelog_tso_idx;
        }
        // Only a merge by the whole key may drop the older versions of a key. A storage TopN merges
        // by its ORDER BY key prefix, on which rows of different keys compare equal, and it only
        // reads merge-on-write tables, whose delete bitmap already filters the older versions.
        const bool drop_older_versions =
                _read_context->is_unique && _read_context->read_orderby_key_columns == nullptr;
        _iterator = new_merge_iterator(std::move(iterators), sequence_loc, drop_older_versions,
                                       _read_context->read_orderby_key_reverse,
                                       _read_context->merged_rows, _read_context->read_schema,
                                       _read_options.changelog_tso_idx != -1);
    } else {
        if (_read_context->read_orderby_key_reverse) {
            // reverse iterators to read backward for ORDER BY key DESC
            std::reverse(iterators.begin(), iterators.end());
        }
        _iterator = new_union_iterator(std::move(iterators), _read_context->read_schema);
    }

    auto s = _iterator->init(_read_options);
    if (!s.ok()) {
        LOG(WARNING) << "failed to init iterator: " << s.to_string();
        _iterator.reset();
        return Status::Error<ROWSET_READER_INIT>(s.to_string());
    }
    return Status::OK();
}

bool BetaRowsetReader::_should_push_down_value_predicates() const {
    // if unique table with rowset [0-x] or [0-1] [2-y] [...],
    // value column predicates can be pushdown on rowset [0-x] or [2-y], [2-y]
    // must be compaction, not overlapping and don't have sequence column
    return _rowset->keys_type() == UNIQUE_KEYS &&
           (((_rowset->start_version() == 0 || _rowset->start_version() == 2) &&
             !_rowset->_rowset_meta->is_segments_overlapping() &&
             _read_context->read_schema->sequence_ordinal() == -1) ||
            _read_context->enable_unique_key_merge_on_write ||
            _read_context->enable_mor_value_predicate_pushdown);
}
} // namespace doris
