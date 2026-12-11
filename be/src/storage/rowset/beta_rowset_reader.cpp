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

#include <gen_cpp/olap_file.pb.h>
#include <stddef.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <ostream>
#include <roaring/roaring.hh>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/consts.h"
#include "common/logging.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/custom_allocator.h"
#include "io/io_common.h"
#include "runtime/descriptors.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "storage/changelog.h"
#include "storage/delete/delete_handler.h"
#include "storage/field_type.h"
#include "storage/iterator/vgeneric_iterators.h"
#include "storage/iterators.h"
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
#include "storage/types.h"

namespace doris {
using namespace ErrorCode;

namespace {

// Bound the cost for a large IN list, for which we would compare every segment with every range.
constexpr size_t MAX_FIRST_KEY_RANGES = 64;

struct FirstKeyRange {
    std::string lower;
    std::string upper;
    bool include_lower = false;
    bool include_upper = false;
};

size_t first_key_width(const TabletColumn& column) {
    switch (column.type()) {
    case FieldType::OLAP_FIELD_TYPE_BOOL:
    case FieldType::OLAP_FIELD_TYPE_TINYINT:
    case FieldType::OLAP_FIELD_TYPE_SMALLINT:
    case FieldType::OLAP_FIELD_TYPE_INT:
    case FieldType::OLAP_FIELD_TYPE_BIGINT:
    case FieldType::OLAP_FIELD_TYPE_LARGEINT:
    case FieldType::OLAP_FIELD_TYPE_DATE:
    case FieldType::OLAP_FIELD_TYPE_DATEV2:
    case FieldType::OLAP_FIELD_TYPE_DATETIME:
    case FieldType::OLAP_FIELD_TYPE_DATETIMEV2:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL32:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL64:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL128I:
    case FieldType::OLAP_FIELD_TYPE_DECIMAL256:
        return field_type_size(column.type());
    case FieldType::OLAP_FIELD_TYPE_CHAR:
        return std::max(column.length(), 0);
    default:
        return 0;
    }
}

// A CHAR page can strip everything from the first NUL. This projection preserves order
// but can merge values, e.g. "a\0b" and "a". The first byte is the key's marker, not payload.
std::string_view char_key_prefix(std::string_view key) {
    return key.substr(0, key.find('\0', 1));
}

const TabletColumn* pruning_column(const RowsetMeta& meta, const RowsetReaderContext& context) {
    const auto& schema = meta.tablet_schema();
    const auto bounds_count = meta.get_segments_key_bounds().size();
    if (context.reader_type != ReaderType::READER_QUERY || context.read_changelog ||
        context.ann_topn_runtime || context.score_runtime || !schema ||
        schema->sort_type() != SortType::LEXICAL || !schema->cluster_key_uids().empty() ||
        schema->num_short_key_columns() == 0 || bounds_count == 0 ||
        bounds_count != (meta.is_segments_key_bounds_aggregated() ? 1 : meta.num_segments())) {
        return nullptr;
    }
    // Linked schema change preserves the first short key: an added leading short key forces
    // a rewrite, and a moved/replaced leading key requires conversion or sorting. Suffix
    // changes may keep old bounds, but do not change the encoded first key (e.g. (k, b) -> k).
    const auto& first = schema->column(0);
    const size_t width = first_key_width(first);
    // A width larger than the actual encoding would consume suffix bytes even for equal keys.
    return first.is_key() && first.unique_id() >= 0 && width != 0 && width == first.length()
                   ? &first
                   : nullptr;
}

DorisVector<FirstKeyRange> project_first_key_ranges(
        const TabletColumn& first, const std::vector<StorageReadOptions::KeyRange>& key_ranges) {
    if (key_ranges.size() > MAX_FIRST_KEY_RANGES) {
        return {};
    }
    const auto type = first.type();
    const bool is_char = type == FieldType::OLAP_FIELD_TYPE_CHAR;
    const bool is_decimal_v3 =
            field_is_decimal_type(type) && type != FieldType::OLAP_FIELD_TYPE_DECIMAL;
    auto project = [&](const RowCursor* key, std::string& bytes, bool& inclusive) {
        if (key == nullptr) {
            return true;
        }
        const auto width = key->schema()->num_read_columns();
        if (width == 0) {
            return false;
        }
        const auto& column = *key->column(0);
        // DECIMALV3 uses scaled integers: 1.23 encodes 123 at scale 2 and 1230 at scale 3.
        // DECIMALV2 always has a nine-digit encoded fraction.
        if (!column.is_key() || column.unique_id() != first.unique_id() || column.type() != type ||
            (is_char && column.length() != first.length()) ||
            (is_decimal_v3 && column.frac() != first.frac())) {
            return false;
        }
        // (k, b) > (10, 5) can still match k = 10, and likewise for an exclusive upper bound.
        inclusive |= width > 1;
        key->encode_key<true>(&bytes, 1);
        if (is_char) {
            bytes.resize(char_key_prefix(bytes).size());
            // A strict bound cannot exclude a tie after the lossy CHAR projection.
            inclusive = true;
        }
        return true;
    };

    DorisVector<FirstKeyRange> ranges;
    ranges.reserve(key_ranges.size());
    for (const auto& range : key_ranges) {
        auto& projected_range = ranges.emplace_back();
        projected_range.include_lower = range.include_lower;
        projected_range.include_upper = range.include_upper;
        // Ranges form a union; an unprojectable range must not be dropped from the union.
        if (!project(range.lower_key, projected_range.lower, projected_range.include_lower) ||
            !project(range.upper_key, projected_range.upper, projected_range.include_upper)) {
            return {};
        }
    }
    return ranges;
}

std::optional<std::string_view> first_key_prefix(std::string_view key, const TabletColumn& first) {
    if (key.empty()) {
        return std::nullopt;
    }
    if (key.front() == KeyConsts::KEY_NULL_FIRST_MARKER && first.is_nullable()) {
        return key.substr(0, 1);
    }
    const size_t length = 1 + static_cast<size_t>(first.length());
    // A truncated suffix does not matter when the marker and all first-key bytes are present.
    if (key.front() != KeyConsts::KEY_NORMAL_MARKER || key.size() < length) {
        return std::nullopt;
    }
    const auto prefix = key.substr(0, length);
    return first.type() == FieldType::OLAP_FIELD_TYPE_CHAR ? char_key_prefix(prefix) : prefix;
}

bool first_key_disjoint(const KeyBoundsPB& bounds, const TabletColumn& first,
                        const DorisVector<FirstKeyRange>& ranges, bool use_max = true) {
    const auto min = first_key_prefix(bounds.min_key(), first);
    const auto max = use_max ? first_key_prefix(bounds.max_key(), first) : std::nullopt;
    if (!min || (use_max && (!max || *min > *max))) {
        return false;
    }
    return std::ranges::all_of(ranges, [&](const FirstKeyRange& range) {
        const std::string_view lower = range.lower;
        const std::string_view upper = range.upper;
        return (max && !lower.empty() && (range.include_lower ? *max < lower : *max <= lower)) ||
               (!upper.empty() && (range.include_upper ? *min > upper : *min >= upper));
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

    const auto& meta = *_rowset->rowset_meta();
    const auto* first =
            _read_options.key_ranges.empty() ? nullptr : pruning_column(meta, *read_context);
    const auto ranges = first ? project_first_key_ranges(*first, _read_options.key_ranges)
                              : DorisVector<FirstKeyRange> {};
    const bool aggregated = meta.is_segments_key_bounds_aggregated();
    if (aggregated && !ranges.empty()) {
        // An input max truncated before aggregation can sort below a smaller complete max.
        // A single segment has no competing max, and truncation can only lower the overall min.
        const bool use_max = !meta.is_segments_key_bounds_truncated() || segment_count == 1;
        if (first_key_disjoint(meta.get_segments_key_bounds().Get(0), *first, ranges, use_max)) {
            _stats->segments_pruned_by_key_bounds += seg_end - seg_start;
            return Status::OK();
        }
    }

    for (int64_t i = seg_start; i < seg_end; i++) {
        const auto pos = cast_set<size_t>(i);
        const auto segment = _rowset->segment(pos);
        if (!aggregated && !ranges.empty() &&
            first_key_disjoint(segment.key_bounds(), *first, ranges)) {
            ++_stats->segments_pruned_by_key_bounds;
            continue;
        }
        const auto seg = segment.ref();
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

Status BetaRowsetReader::get_key_ordered_iterators(RowsetReaderContext* read_context,
                                                   std::vector<RowwiseIteratorUPtr>* iterators) {
    std::vector<RowwiseIteratorUPtr> segments;
    RETURN_IF_ERROR(get_segment_iterators(read_context, &segments));
    // Segments that overlap on keys are returned each on its own, to be merged.
    if (segments.size() <= 1 || _rowset->rowset_meta()->is_segments_overlapping()) {
        for (auto& segment : segments) {
            iterators->push_back(std::move(segment));
        }
        return Status::OK();
    }
    // Segments whose keys ascend from one to the next are read one after another, as one
    // iterator, with the read options the segment iterators were built with; from the last one
    // for a descending read, whose segments read backward.
    if (read_context->read_orderby_key_reverse) {
        std::reverse(segments.begin(), segments.end());
    }
    auto rowset_iter = new_union_iterator(std::move(segments), read_context->read_schema);
    RETURN_IF_ERROR(rowset_iter->init(_read_options));
    iterators->push_back(std::move(rowset_iter));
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
