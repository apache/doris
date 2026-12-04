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
#include <cstring>
#include <memory>
#include <optional>
#include <ostream>
#include <roaring/roaring.hh>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/consts.h"
#include "common/logging.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/custom_allocator.h"
#include "core/data_type/primitive_type.h"
#include "core/data_type/storage_field_type.h"
#include "core/field.h"
#include "io/io_common.h"
#include "runtime/descriptors.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "storage/changelog.h"
#include "storage/delete/delete_handler.h"
#include "storage/field_type.h"
#include "storage/iterator/vgeneric_iterators.h"
#include "storage/iterators.h"
#include "storage/key_coder.h"
#include "storage/olap_define.h"
#include "storage/predicate/block_column_predicate.h"
#include "storage/predicate/column_predicate.h"
#include "storage/row_cursor.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/schema.h"
#include "storage/segment/lazy_init_segment_iterator.h"
#include "storage/segment/segment.h"
#include "storage/storage_layout.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"

namespace doris {
using namespace ErrorCode;

namespace {

// Bound work for large IN lists: at most 64 range comparisons per candidate segment.
constexpr size_t MAX_SEGMENT_PRUNING_KEY_RANGES = 64;

using SegmentKeyBuffer = std::basic_string<char, std::char_traits<char>, CustomStdAllocator<char>>;

struct EncodedSegmentKeyRange {
    std::optional<SegmentKeyBuffer> lower;
    std::optional<SegmentKeyBuffer> upper;
    bool include_lower;
    bool include_upper;
    bool full_varchar_key;
};

// Called only after comparable_key has checked the supported types. Unlike std::string,
// these buffers check and charge the query's limiter, including long VARCHAR IN endpoints.
void encode_segment_key(const RowCursor& key, SegmentKeyBuffer* bytes) {
    const auto width = key.schema()->num_read_columns();
    size_t size = width; // One NULL/normal marker per column.
    for (uint32_t i = 0; i < width; ++i) {
        if (!key.field(i).is_null()) {
            size += key.column(i)->type() == FieldType::OLAP_FIELD_TYPE_VARCHAR
                            ? key.field(i).get<TYPE_STRING>().size()
                            : key.column(i)->length();
        }
    }
    bytes->reserve(size);
    for (uint32_t i = 0; i < width; ++i) {
        const auto& field = key.field(i);
        if (field.is_null()) {
            bytes->push_back(KeyConsts::KEY_NULL_FIRST_MARKER);
            continue;
        }
        bytes->push_back(KeyConsts::KEY_NORMAL_MARKER);
        switch (key.column(i)->type()) {
#define ENCODE_INTEGER(FT)                                                         \
    case FieldType::FT: {                                                          \
        const auto value = StorageLayout<FieldType::FT>::to_storage(               \
                field.get<storage_field_type_to_primitive_type(FieldType::FT)>()); \
        KeyCoderTraits<FieldType::FT>::full_encode_ascending_to(&value, bytes);    \
        break;                                                                     \
    }
            ENCODE_INTEGER(OLAP_FIELD_TYPE_TINYINT)
            ENCODE_INTEGER(OLAP_FIELD_TYPE_SMALLINT)
            ENCODE_INTEGER(OLAP_FIELD_TYPE_INT)
            ENCODE_INTEGER(OLAP_FIELD_TYPE_BIGINT)
            ENCODE_INTEGER(OLAP_FIELD_TYPE_LARGEINT)
#undef ENCODE_INTEGER
        case FieldType::OLAP_FIELD_TYPE_VARCHAR: {
            const auto& value = field.get<TYPE_STRING>();
            bytes->append(value.data(), value.size());
            break;
        }
        default:
            DORIS_CHECK(false) << "Unsupported segment pruning key";
        }
    }
}

// VARCHAR full encoding has no terminator. Only a final physical key column can be
// compared by length; e.g. ("a", 1) cannot be distinguished from ("a\\x01...", ...).
std::optional<bool> comparable_key(const RowCursor& key, const TabletSchema& written_schema) {
    const size_t width = key.schema()->num_read_columns();
    if (width == 0 || width > written_schema.num_key_columns()) {
        return std::nullopt;
    }
    bool full_varchar_key = false;
    for (size_t i = 0; i < width; ++i) {
        const auto& written = written_schema.column(i);
        const auto* query = key.column(cast_set<uint32_t>(i));
        // Schema changes may replace a column at the same ordinal or change its encoding.
        if (!written.is_key() || !query->is_key() || written.unique_id() < 0 ||
            written.unique_id() != query->unique_id() || written.type() != query->type() ||
            written.length() != query->length() || written.is_nullable() != query->is_nullable()) {
            return std::nullopt;
        }
        switch (written.type()) {
        case FieldType::OLAP_FIELD_TYPE_TINYINT:
        case FieldType::OLAP_FIELD_TYPE_SMALLINT:
        case FieldType::OLAP_FIELD_TYPE_INT:
        case FieldType::OLAP_FIELD_TYPE_BIGINT:
        case FieldType::OLAP_FIELD_TYPE_LARGEINT:
            break;
        case FieldType::OLAP_FIELD_TYPE_VARCHAR:
            // PK extrema selected with a sequence suffix need not be logical VARCHAR extrema
            // after stripping that suffix. Fixed-width prefixes do not have this ambiguity.
            if (i + 1 != written_schema.num_key_columns() || written_schema.has_sequence_col()) {
                return std::nullopt;
            }
            full_varchar_key = true;
            break;
        default:
            return std::nullopt;
        }
    }
    return full_varchar_key;
}

DorisVector<EncodedSegmentKeyRange> prepare_segment_key_ranges(const RowsetMeta& meta,
                                                               const RowsetReaderContext& context,
                                                               const StorageReadOptions& options) {
    const auto& written_schema = meta.tablet_schema();
    // Non-MoW linked schema changes keep bounds with the old key layout but save the new
    // schema: dropping b from (a VARCHAR, b INT) leaves b's bytes in a's apparent bounds.
    // MoW forbids dropping keys and rewrites rowsets when adding/reordering keys.
    // Z-order first/last keys are not lexicographic extrema, just as its prefix seek is disabled.
    if (!context.enable_unique_key_merge_on_write || !config::enable_segment_key_range_pruning ||
        context.reader_type != ReaderType::READER_QUERY || context.read_changelog ||
        context.rowid_conversion != nullptr || context.ann_topn_runtime || context.score_runtime ||
        context.collection_statistics || !written_schema ||
        written_schema->sort_type() != SortType::LEXICAL ||
        !written_schema->cluster_key_uids().empty() || meta.is_segments_key_bounds_aggregated() ||
        meta.get_segments_key_bounds().size() != meta.num_segments() ||
        options.key_ranges.empty() || options.key_ranges.size() > MAX_SEGMENT_PRUNING_KEY_RANGES) {
        return {};
    }
    // Keep the existing SegmentIterator eligibility for value-only projections.
    const auto& columns = context.read_schema->columns();
    if (std::none_of(columns.begin(), columns.end(),
                     [](const TabletColumnPtr& col) { return col && col->is_key(); })) {
        return {};
    }
    DorisVector<EncodedSegmentKeyRange> ranges;
    ranges.reserve(options.key_ranges.size());
    for (const auto& range : options.key_ranges) {
        if ((range.lower_key == nullptr && range.upper_key == nullptr) ||
            (range.lower_key != nullptr && range.upper_key != nullptr &&
             range.lower_key->schema()->num_read_columns() !=
                     range.upper_key->schema()->num_read_columns())) {
            return {};
        }
        EncodedSegmentKeyRange encoded {.lower = std::nullopt,
                                        .upper = std::nullopt,
                                        .include_lower = range.include_lower,
                                        .include_upper = range.include_upper,
                                        .full_varchar_key = false};
        auto encode = [&](const RowCursor* key, std::optional<SegmentKeyBuffer>& bytes) {
            if (key == nullptr) {
                return true;
            }
            auto mode = comparable_key(*key, *written_schema);
            if (!mode.has_value()) {
                return false;
            }
            encoded.full_varchar_key = *mode;
            bytes.emplace();
            encode_segment_key(*key, &*bytes);
            return true;
        };
        // Ranges are ORed: an unsupported endpoint must keep the entire candidate set.
        if (!encode(range.lower_key, encoded.lower) || !encode(range.upper_key, encoded.upper)) {
            return {};
        }
        ranges.push_back(std::move(encoded));
    }
    return ranges;
}

std::optional<int> compare_segment_key(std::string_view segment, std::string_view query,
                                       bool full_varchar_key, bool truncated) {
    const int cmp =
            std::memcmp(segment.data(), query.data(), std::min(segment.size(), query.size()));
    if (cmp != 0) {
        return cmp;
    }
    if (!full_varchar_key) {
        // The first N integer columns match, regardless of later keys or PK suffixes.
        // A shorter shared prefix may be truncated within a column, so its order is unknown.
        return segment.size() >= query.size() ? std::optional<int>(0) : std::nullopt;
    }
    if (segment.size() > query.size()) {
        return 1;
    }
    // A truncated "ab" might be "abc": do not treat it as an exact maximum for >= "abc".
    if (truncated) {
        return std::nullopt;
    }
    return segment.size() < query.size() ? -1 : 0;
}

bool segment_key_ranges_disjoint(const KeyBoundsPB& bounds,
                                 const DorisVector<EncodedSegmentKeyRange>& ranges,
                                 bool truncated) {
    // Old or incomplete metadata cannot prove disjointness.
    if (bounds.min_key().empty() || bounds.max_key().empty() ||
        bounds.min_key() > bounds.max_key()) {
        return false;
    }
    for (const auto& range : ranges) {
        if (range.lower) {
            auto cmp = compare_segment_key(bounds.max_key(), *range.lower, range.full_varchar_key,
                                           truncated);
            if (cmp && (*cmp < 0 || (*cmp == 0 && !range.include_lower))) {
                continue;
            }
        }
        if (range.upper) {
            auto cmp = compare_segment_key(bounds.min_key(), *range.upper, range.full_varchar_key,
                                           truncated);
            if (cmp && (*cmp > 0 || (*cmp == 0 && !range.include_upper))) {
                continue;
            }
        }
        return false;
    }
    return true;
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

    const auto pruning_ranges =
            prepare_segment_key_ranges(*_rowset->rowset_meta(), *_read_context, _read_options);
    for (int64_t i = seg_start; i < seg_end; i++) {
        const auto pos = cast_set<size_t>(i);
        const auto segment = _rowset->segment(pos);
        if (!pruning_ranges.empty() && segment.has_position_key_bounds() &&
            segment_key_ranges_disjoint(
                    segment.key_bounds(), pruning_ranges,
                    _rowset->rowset_meta()->is_segments_key_bounds_truncated())) {
            ++_stats->segment_key_bounds_pruned;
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
