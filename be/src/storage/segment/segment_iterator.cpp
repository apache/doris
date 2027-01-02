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

#include "storage/segment/segment_iterator.h"

#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/Opcodes_types.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/olap_file.pb.h>
#include <glog/logging.h>

#include <algorithm>
#include <boost/iterator/iterator_facade.hpp>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <memory>
#include <optional>
#include <ranges>
#include <set>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cloud/config.h"
#include "common/compiler_util.h" // IWYU pragma: keep
#include "common/config.h"
#include "common/consts.h"
#include "common/exception.h"
#include "common/logging.h"
#include "common/metrics/doris_metrics.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_const.h"
#include "core/column/column_nothing.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_number.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "core/string_ref.h"
#include "core/typeid_cast.h"
#include "core/types.h"
#include "cpp/sync_point.h"
#include "exprs/expr_zonemap_filter.h"
#include "exprs/function/array/function_array_index.h"
#include "exprs/scan_batch_virtual_columns.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/virtual_slot_ref.h"
#include "exprs/vliteral.h"
#include "exprs/vmatch_predicate.h"
#include "exprs/vslot_ref.h"
#include "io/fs/file_reader.h"
#include "io/fs/read_ahead_io_resources.h"
#include "io/fs/read_ahead_metrics.h"
#include "io/io_common.h"
#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "runtime/runtime_predicate.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "service/backend_options.h"
#include "storage/changelog.h"
#include "storage/id_manager.h"
#include "storage/index/ann/ann_index.h"
#include "storage/index/ann/ann_index_iterator.h"
#include "storage/index/ann/ann_index_reader.h"
#include "storage/index/ann/ann_topn_runtime.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_iterator.h"
#include "storage/index/index_query_context.h"
#include "storage/index/index_reader_helper.h"
#include "storage/index/indexed_column_reader.h"
#include "storage/index/inverted/inverted_index_reader.h"
#include "storage/index/inverted/query/scoring/collection_similarity.h"
#include "storage/index/ordinal_page_index.h"
#include "storage/index/primary_key_index.h"
#include "storage/index/short_key_index.h"
#include "storage/index/zone_map/zone_map_index.h"
#include "storage/index/zone_map/zonemap_eval_context.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/predicate/bloom_filter_predicate.h"
#include "storage/predicate/column_predicate.h"
#include "storage/predicate/shared_predicate.h"
#include "storage/schema.h"
#include "storage/segment/column_read_ahead.h"
#include "storage/segment/column_read_ahead_controller.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/column_reader_cache.h"
#include "storage/segment/condition_cache.h"
#include "storage/segment/count_on_index_fastpath.h"
#include "storage/segment/row_ranges.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_prefetcher.h"
#include "storage/segment/variant/variant_column_reader.h"
#include "storage/segment/virtual_column_iterator.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/types.h"
#include "storage/utils.h"
#include "util/concurrency_stats.h"
#include "util/defer_op.h"
#include "util/simd/bits.h"
#include "util/simd/selection.h"

namespace doris {
using namespace ErrorCode;
namespace segment_v2 {

class ScopedColumnIteratorReadPhase {
public:
    ScopedColumnIteratorReadPhase(ColumnIterator* column_iter, ColumnIterator::ReadPhase mode)
            : _column_iter(column_iter) {
        DORIS_CHECK(_column_iter != nullptr);
        _column_iter->set_read_phase(mode);
    }

    ScopedColumnIteratorReadPhase(const ScopedColumnIteratorReadPhase&) = delete;
    ScopedColumnIteratorReadPhase& operator=(const ScopedColumnIteratorReadPhase&) = delete;

    ~ScopedColumnIteratorReadPhase() {
        // ReadPhase is a per-read phase knob. SegmentIterator only needs a
        // temporary PREDICATE/LAZY mode while reading one column in one phase; it
        // must be restored before the next column or later normal reads reuse the
        // same ColumnIterator. Keep the restoration in one scoped helper instead
        // of open-coding the same Defer block at every call site.
        _column_iter->set_read_phase(ColumnIterator::ReadPhase::NORMAL);
    }

private:
    ColumnIterator* _column_iter = nullptr;
};

SegmentIterator::~SegmentIterator() = default;

void SegmentIterator::_init_row_bitmap_by_condition_cache() {
    // Ranked SEARCH can filter deleted matches inside the index, before
    // _apply_scan_restrictions() can observe which candidates were removed.
    if (_score_runtime && _opts.delete_bitmap.contains(segment_id())) {
        _opts.condition_cache_digest = 0;
        return;
    }

    // Only dispose need column predicate and expr cal in condition cache
    if (!_col_predicates.empty() || !_common_expr_ctxs_push_down.empty()) {
        if (_opts.condition_cache_digest) {
            auto* condition_cache = ConditionCache::instance();
            ConditionCache::CacheKey cache_key(_opts.rowset_id, _segment->id(),
                                               _opts.condition_cache_digest);

            // Increment search count when digest != 0
            DorisMetrics::instance()->condition_cache_search_count->increment(1);
            _opts.stats->condition_cache_lookup_count++;

            ConditionCacheHandle handle;
            _find_condition_cache = condition_cache->lookup(cache_key, &handle);

            // Increment hit count if cache lookup is successful
            if (_find_condition_cache) {
                DorisMetrics::instance()->condition_cache_hit_count->increment(1);
                if (_opts.runtime_state) {
                    VLOG_DEBUG << "Condition cache hit, query id: "
                               << print_id(_opts.runtime_state->query_id())
                               << ", segment id: " << _segment->id()
                               << ", cache digest: " << _opts.condition_cache_digest
                               << ", rowset id: " << _opts.rowset_id.to_string();
                }
            }

            auto num_rows = _segment->num_rows();
            if (_find_condition_cache) {
                const auto& filter_result = *(handle.get_filter_result());
                int64_t filtered_blocks = 0;
                for (int i = 0; i < filter_result.size(); i++) {
                    if (!filter_result[i]) {
                        _row_bitmap.removeRange(
                                i * CONDITION_CACHE_OFFSET,
                                i * CONDITION_CACHE_OFFSET + CONDITION_CACHE_OFFSET);
                        filtered_blocks++;
                    }
                }
                // Record condition_cache hit segment number
                _opts.stats->condition_cache_hit_seg_nums++;
                // Record rows filtered by condition cache hit
                _opts.stats->condition_cache_filtered_rows +=
                        filtered_blocks * SegmentIterator::CONDITION_CACHE_OFFSET;
            } else {
                _condition_cache = std::make_shared<std::vector<bool>>(
                        num_rows / CONDITION_CACHE_OFFSET + 1, false);
            }
        }
    } else {
        _opts.condition_cache_digest = 0;
    }
}

// A fast range iterator for roaring bitmap. Output ranges use closed-open form, like [from, to).
// Example:
//   input bitmap:  [0 1 4 5 6 7 10 15 16 17 18 19]
//   output ranges: [0,2), [4,8), [10,11), [15,20) (when max_range_size=10)
//   output ranges: [0,2), [4,7), [7,8), [10,11), [15,18), [18,20) (when max_range_size=3)
class SegmentIterator::BitmapRangeIterator {
public:
    BitmapRangeIterator() = default;
    virtual ~BitmapRangeIterator() = default;

    explicit BitmapRangeIterator(const roaring::Roaring& bitmap) {
        roaring_init_iterator(&bitmap.roaring, &_iter);
    }

    bool has_more_range() const { return !_eof; }

    [[nodiscard]] static uint32_t get_batch_size() { return kBatchSize; }

    // read next range into [*from, *to) whose size <= max_range_size.
    // return false when there is no more range.
    virtual bool next_range(const uint32_t max_range_size, uint32_t* from, uint32_t* to) {
        if (_eof) {
            return false;
        }

        *from = _buf[_buf_pos];
        uint32_t range_size = 0;
        uint32_t expect_val = _buf[_buf_pos]; // this initial value just make first batch valid

        // if array is contiguous sequence then the following conditions need to be met :
        // a_0: x
        // a_1: x+1
        // a_2: x+2
        // ...
        // a_p: x+p
        // so we can just use (a_p-a_0)-p to check conditions
        // and should notice the previous batch needs to be continuous with the current batch
        while (!_eof && range_size + _buf_size - _buf_pos <= max_range_size &&
               expect_val == _buf[_buf_pos] &&
               _buf[_buf_size - 1] - _buf[_buf_pos] == _buf_size - 1 - _buf_pos) {
            range_size += _buf_size - _buf_pos;
            expect_val = _buf[_buf_size - 1] + 1;
            _read_next_batch();
        }

        // promise remain range not will reach next batch
        if (!_eof && range_size < max_range_size && expect_val == _buf[_buf_pos]) {
            do {
                _buf_pos++;
                range_size++;
            } while (range_size < max_range_size && _buf[_buf_pos] == _buf[_buf_pos - 1] + 1);
        }
        *to = *from + range_size;
        return true;
    }

    // read batch_size of rowids from roaring bitmap into buf array
    virtual uint32_t read_batch_rowids(rowid_t* buf, uint32_t batch_size) {
        return roaring::api::roaring_read_uint32_iterator(&_iter, buf, batch_size);
    }

private:
    void _read_next_batch() {
        _buf_pos = 0;
        _buf_size = roaring::api::roaring_read_uint32_iterator(&_iter, _buf, kBatchSize);
        _eof = (_buf_size == 0);
    }

    static const uint32_t kBatchSize = 256;
    roaring::api::roaring_uint32_iterator_t _iter;
    uint32_t _buf[kBatchSize];
    uint32_t _buf_pos = 0;
    uint32_t _buf_size = 0;
    bool _eof = false;
};

// A backward range iterator for roaring bitmap. Output ranges use closed-open form, like [from, to).
// Example:
//   input bitmap:  [0 1 4 5 6 7 10 15 16 17 18 19]
//   output ranges: , [15,20), [10,11), [4,8), [0,2) (when max_range_size=10)
//   output ranges: [17,20), [15,17), [10,11), [5,8), [4, 5), [0,2) (when max_range_size=3)
class SegmentIterator::BackwardBitmapRangeIterator : public SegmentIterator::BitmapRangeIterator {
public:
    explicit BackwardBitmapRangeIterator(const roaring::Roaring& bitmap) {
        roaring_init_iterator_last(&bitmap.roaring, &_riter);
        _rowid_count = cast_set<uint32_t>(roaring_bitmap_get_cardinality(&bitmap.roaring));
        _rowid_left = _rowid_count;
    }

    bool has_more_range() const { return !_riter.has_value; }

    // read next range into [*from, *to) whose size <= max_range_size.
    // return false when there is no more range.
    bool next_range(const uint32_t max_range_size, uint32_t* from, uint32_t* to) override {
        if (!_riter.has_value) {
            return false;
        }

        uint32_t range_size = 0;
        *to = _riter.current_value + 1;

        do {
            *from = _riter.current_value;
            range_size++;
            roaring_previous_uint32_iterator(&_riter);
        } while (range_size < max_range_size && _riter.has_value &&
                 _riter.current_value + 1 == *from);

        return true;
    }
    /**
     * Reads a batch of row IDs from a roaring bitmap, starting from the end and moving backwards.
     * This function retrieves the last `batch_size` row IDs from the bitmap and stores them in the provided buffer.
     * It updates the internal state to track how many row IDs are left to read in subsequent calls.
     *
     * The row IDs are read in reverse order, but stored in the buffer maintaining their original order in the bitmap.
     *
     * Example:
     *   input bitmap: [0 1 4 5 6 7 10 15 16 17 18 19]
     *   If the bitmap has 12 elements and batch_size is set to 5, the function will first read [15, 16, 17, 18, 19]
     *   into the buffer, leaving 7 elements left. In the next call with batch_size 5, it will read [4, 5, 6, 7, 10].
     *
     */
    uint32_t read_batch_rowids(rowid_t* buf, uint32_t batch_size) override {
        if (!_riter.has_value || _rowid_left == 0) {
            return 0;
        }

        if (_rowid_count <= batch_size) {
            roaring_bitmap_to_uint32_array(_riter.parent,
                                           buf); // Fill 'buf' with '_rowid_count' elements.
            uint32_t num_read = _rowid_left;     // Save the number of row IDs read.
            _rowid_left = 0;                     // No row IDs left after this operation.
            return num_read;                     // Return the number of row IDs read.
        }

        uint32_t read_size = std::min(batch_size, _rowid_left);
        uint32_t num_read = 0; // Counter for the number of row IDs read.

        // Read row IDs into the buffer in reverse order.
        while (num_read < read_size && _riter.has_value) {
            buf[read_size - num_read - 1] = _riter.current_value;
            num_read++;
            _rowid_left--; // Decrement the count of remaining row IDs.
            roaring_previous_uint32_iterator(&_riter);
        }

        // Return the actual number of row IDs read.
        return num_read;
    }

private:
    roaring::api::roaring_uint32_iterator_t _riter;
    uint32_t _rowid_count;
    uint32_t _rowid_left;
};

SegmentIterator::SegmentIterator(std::shared_ptr<Segment> segment, ReadSchemaSPtr schema,
                                 const StorageReadOptions& opts)
        : _segment(std::move(segment)),
          _schema(schema),
          _column_iterators(_schema->num_read_columns()),
          _index_iterators(_schema->num_read_columns()),
          _cur_rowid(0),
          _column_states(_schema->num_read_columns()),
          _lazy_inited(false),
          _inited(false),
          _opts(opts) {}

Status SegmentIterator::init(const StorageReadOptions& opts) {
    auto status = _init_impl(opts);
    if (!status.ok()) {
        _segment->update_healthy_status(status);
    }
    return status;
}

Status SegmentIterator::_init_impl(const StorageReadOptions& opts) {
    // get file handle from file descriptor of segment
    if (_inited) {
        return Status::OK();
    }
    _opts = opts;
    SCOPED_RAW_TIMER(&_opts.stats->segment_iterator_init_timer_ns);
    _inited = true;
    _file_reader = _segment->_file_reader;
    if (_opts.io_ctx.query_read_ahead != nullptr &&
        _opts.io_ctx.reader_type == ReaderType::READER_QUERY) {
        if (_opts.stats->read_ahead_stats == nullptr) {
            _opts.stats->read_ahead_stats = std::make_shared<io::ReadAheadStatistics>();
        }
        auto probe = _opts.use_page_cache ? make_storage_page_cache_probe(_file_reader)
                                          : io::ReadAheadPageCacheProbe {};
        _opts.file_read_ahead = io::FileReadAheadResources::create(
                _file_reader, _opts.io_ctx, _opts.stats->read_ahead_stats, std::move(probe));
    }
    _col_predicates.clear();

    for (const auto& predicate : opts.column_predicates) {
        if (!_segment->can_apply_predicate_safely(predicate->column_id(), *_schema,
                                                  _opts.target_cast_type_for_variants, _opts)) {
            continue;
        }
        _col_predicates.emplace_back(predicate);
        if (auto shared = std::dynamic_pointer_cast<SharedPredicate>(predicate)) {
            const auto version = shared->version();
            _topn_runtime_filters.push_back(
                    {.predicate = std::move(shared), .applied_version = version});
        }
    }
    _init_column_states();
    _tablet_id = opts.tablet_id;
    // Read options will not change, so that just resize here
    _block_rowids.resize(_opts.block_row_max);

    // Snapshot the row limit before the predictor adjusts it on the first batch.
    _initial_block_row_max = _opts.block_row_max;

    _virtual_column_exprs = _opts.virtual_column_exprs;
    _score_runtime = _opts.score_runtime;
    _ann_topn_runtime = _opts.ann_topn_runtime;

    _enable_prune_nested_column = _opts.io_ctx.reader_type == ReaderType::READER_QUERY &&
                                  _opts.runtime_state &&
                                  _opts.runtime_state->enable_prune_nested_column();

    if (opts.output_columns != nullptr) {
        _output_column_uids = *(opts.output_columns);
    }

    _storage_name_and_type.resize(_schema->num_read_columns());
    // The field names built below must match the ones this segment's index files were written
    // with, so take the format from the schema IndexFileReader was opened with.
    auto storage_format = _segment->_tablet_schema->get_inverted_index_storage_format();
    for (size_t i = 0; i < _schema->num_read_columns(); ++i) {
        const TabletColumn* col = _schema->column(i);
        auto storage_type = _segment->get_data_type_of(*col, _schema->data_type(i), _opts);
        // Currently, when writing a lucene index, the field of the document is column_name, and the column name is
        // bound to the index field. Since version 1.2, the data file storage has been changed from column_name to
        // column_unique_id, allowing the column name to be changed. Due to current limitations, previous inverted
        // index data cannot be used after Doris changes the column name. Column names also support Unicode
        // characters, which may cause other problems with indexing in non-ASCII characters.
        // After consideration, it was decided to change the field name from column_name to column_unique_id in
        // format V2, while format V1 continues to use column_name.
        std::string field_name;
        if (storage_format == InvertedIndexStorageFormatPB::V1) {
            field_name = col->name();
        } else {
            if (col->is_extracted_column()) {
                // variant sub col
                // field_name format: parent_unique_id.sub_col_name
                field_name = std::to_string(col->parent_unique_id()) + "." + col->name();
            } else {
                field_name = std::to_string(col->unique_id());
            }
        }
        _storage_name_and_type[i] = std::make_pair(field_name, storage_type);
        if (int32_t uid = col->is_extracted_column() ? col->parent_unique_id() : col->unique_id();
            !_variant_sparse_column_cache.contains(uid)) {
            DCHECK(uid >= 0);
            _variant_sparse_column_cache.emplace(uid, std::make_unique<PathToBinaryColumnCache>());
        }
    }

    RETURN_IF_ERROR(init_iterators());

    RETURN_IF_ERROR(_construct_compound_expr_context());
    VLOG_DEBUG << fmt::format(
            "Segment iterator init, virtual_column_exprs size: {}, common_expr_pushdown size: {}",
            _opts.virtual_column_exprs.size(), _common_expr_ctxs_push_down.size());
    _initialize_predicate_results();
    return Status::OK();
}

void SegmentIterator::_init_column_states() {
    std::set<std::shared_ptr<const ColumnPredicate>> delete_predicates;
    _opts.delete_condition_predicates->get_all_column_predicate(delete_predicates);
    for (const auto& predicate : delete_predicates) {
        auto cid = predicate->column_id();
        _column_states[cid].has_delete_pred = true;
    }

    _rebuild_scan_predicate_states();
}

void SegmentIterator::_rebuild_scan_predicate_states() {
    for (auto& state : _column_states) {
        state.has_scan_pred = false;
    }
    for (const auto& predicate : _col_predicates) {
        _column_states[predicate->column_id()].has_scan_pred = true;
    }
}

void SegmentIterator::_mark_common_expr_states(const VExprSPtr& expr, bool runtime_generated) {
    if (expr->is_slot_ref()) {
        _mark_common_expr_column(
                cast_set<ColumnId>(assert_cast<const VSlotRef*>(expr.get())->column_id()),
                runtime_generated);
        return;
    }
    if (expr->is_virtual_slot_ref()) {
        const auto* virtual_slot = assert_cast<const VirtualSlotRef*>(expr.get());
        // The score of every row is prepared before the first batch is read, and Score() itself has
        // no value, so an expression on the score reads the score column like a stored column.
        if (_score_runtime != nullptr &&
            cast_set<size_t>(virtual_slot->column_id()) == _score_runtime->get_dest_column_idx()) {
            _mark_common_expr_column(cast_set<ColumnId>(virtual_slot->column_id()),
                                     runtime_generated);
            return;
        }
        const auto& virtual_expr = virtual_slot->get_virtual_column_expr();
        DORIS_CHECK(virtual_expr != nullptr);
        _mark_common_expr_states(virtual_expr, runtime_generated);
        return;
    }
    for (const auto& child : expr->children()) {
        _mark_common_expr_states(child, runtime_generated);
    }
}

void SegmentIterator::_mark_common_expr_column(ColumnId ordinal, bool runtime_generated) {
    DORIS_CHECK_LT(ordinal, _schema->num_block_columns());
    _column_states[ordinal].has_common_expr = true;
    _column_states[ordinal].has_runtime_common_expr |= runtime_generated;
    _is_need_expr_eval = true;
}

void SegmentIterator::_initialize_predicate_results() {
    // Initialize from _col_predicates
    for (auto pred : _col_predicates) {
        int cid = pred->column_id();
        _column_predicate_index_exec_status[cid][pred] = false;
    }

    _calculate_common_expr_index_exec_status();
}

Status SegmentIterator::init_iterators() {
    const bool collect_hint =
            config::enable_adaptive_batch_size && _opts.preferred_block_size_bytes != 0;
    uint64_t total_raw_bytes = 0;
    RETURN_IF_ERROR(_init_column_iterators(collect_hint ? &total_raw_bytes : nullptr));
    // BUILD INDEX reads column values while the new index container is still being written.
    if (!_opts.skip_index_iterators) {
        RETURN_IF_ERROR(_init_index_iterators());
    }
    // Build the predictor after the required readers exist, but before next_batch predicts
    // its first row limit. A zero-row segment has no per-row metadata hint.
    if (collect_hint) {
        const auto rows = _segment->num_rows();
        const double hint = rows > 0 ? total_raw_bytes / static_cast<double>(rows) : 0.0;
        _block_size_predictor = std::make_unique<AdaptiveBlockSizePredictor>(
                _opts.preferred_block_size_bytes, hint,
                AdaptiveBlockSizePredictor::kDefaultProbeRows, _initial_block_row_max);
    }
    return Status::OK();
}

Status SegmentIterator::_lazy_init(Block* block) {
    if (_lazy_inited) {
        return Status::OK();
    }
    SCOPED_RAW_TIMER(&_opts.stats->block_init_ns);
    DorisMetrics::instance()->segment_read_total->increment(1);
    _row_bitmap.addRange(0, _segment->num_rows());
    _init_row_bitmap_by_condition_cache();

    // z-order can not use prefix index
    if (_segment->_tablet_schema->sort_type() != SortType::ZORDER &&
        _segment->_tablet_schema->cluster_key_uids().empty()) {
        RETURN_IF_ERROR(_get_row_ranges_by_keys());
    }
    RETURN_IF_ERROR(_get_row_ranges_by_column_conditions());

    _prepare_score_column_materialization();
    RETURN_IF_ERROR(_apply_ann_topn_predicate());

    // Scoring can empty the bitmap. Only initialize legacy prefetch, which can load
    // ordinal indexes, after scoring and before grouping first-read predicates.
    const bool legacy_prefetch_initialized = _init_segment_prefetchers();
    RETURN_IF_ERROR(_vec_init_lazy_materialization());

    _reset_range_iterator();
    _topn_read_position = _opts.read_orderby_key_reverse ? num_rows() : 0;

    // Reserve columns for _initial_block_row_max (the original max before any adaptive
    // prediction) because the predictor may increase block_row_max on subsequent batches
    // up to this ceiling. Using the current (possibly reduced) _opts.block_row_max would
    // cause heap-buffer-overflow if a later prediction is larger.
    auto nrows_reserve_limit = std::min(_row_bitmap_cardinality, uint64_t(_initial_block_row_max));
    _current_columns.resize(_schema->num_read_columns());

    for (size_t i = 0; i < _schema->num_read_columns(); i++) {
        if (_column_states[i].has_predicate()) {
            RETURN_IF_CATCH_EXCEPTION(
                    _current_columns[i] = ReadSchema::get_predicate_column_ptr(
                            _storage_name_and_type[i].second, _opts.io_ctx.reader_type));
            _current_columns[i]->set_rowset_segment_id({_segment->rowset_id(), _segment->id()});
            _current_columns[i]->reserve(nrows_reserve_limit);
        }
    }

    _lazy_inited = true;

    if (legacy_prefetch_initialized) {
        _build_segment_prefetch_blocks();
    }

    // G03: engage the count-emission shortcut. All inputs are final here (the
    // index apply ran, _row_bitmap saw every subtraction/intersection above,
    // _vec_init_lazy_materialization fixed the eval flags), so the post-apply
    // cardinality IS the exact row count today's batch loop would emit; the
    // shortcut only changes how fast those default rows are produced.
    _count_emit_shortcut = _should_engage_count_emit_shortcut(block);
    if (_count_emit_shortcut) {
        _count_emit_rows_remaining = _row_bitmap_cardinality;
    } else {
        _prepare_scan_read_ahead();
    }

    return Status::OK();
}

bool SegmentIterator::_init_segment_prefetchers() {
    SCOPED_RAW_TIMER(&_opts.stats->segment_iterator_init_segment_prefetchers_timer_ns);
    if (!config::is_cloud_mode()) {
        return false;
    }
    static std::vector<ReaderType> supported_reader_types {
            ReaderType::READER_QUERY, ReaderType::READER_BASE_COMPACTION,
            ReaderType::READER_CUMULATIVE_COMPACTION, ReaderType::READER_FULL_COMPACTION};
    if (std::ranges::none_of(supported_reader_types,
                             [&](ReaderType t) { return _opts.io_ctx.reader_type == t; })) {
        return false;
    }
    // Initialize segment prefetcher for predicate and non-predicate columns
    bool is_query = (_opts.io_ctx.reader_type == ReaderType::READER_QUERY);
    bool enable_prefetch = is_query ? config::enable_query_segment_file_cache_prefetch
                                    : config::enable_compaction_segment_file_cache_prefetch;
    LOG_IF(INFO, config::enable_segment_prefetch_verbose_log) << fmt::format(
            "[verbose] SegmentIterator _init_segment_prefetchers, is_query={}, "
            "enable_prefetch={}, "
            "_row_bitmap.isEmpty()={}, row_bitmap.cardinality()={}, tablet={}, rowset={}, "
            "segment={}",
            is_query, enable_prefetch, _row_bitmap.isEmpty(), _row_bitmap.cardinality(),
            _opts.tablet_id, _opts.rowset_id.to_string(), segment_id());
    if (enable_prefetch && !_row_bitmap.isEmpty()) {
        int window_size =
                1 + (is_query ? config::query_segment_file_cache_prefetch_block_size
                              : config::compaction_segment_file_cache_prefetch_block_size);
        LOG_IF(INFO, config::enable_segment_prefetch_verbose_log) << fmt::format(
                "[verbose] SegmentIterator prefetch config: window_size={}", window_size);
        if (window_size > 0 &&
            !_column_iterators.empty()) { // ensure init_iterators has been called
            SegmentPrefetcherConfig prefetch_config(window_size,
                                                    config::file_cache_each_block_size);
            for (uint32_t cid = 0; cid < _schema->num_read_columns(); ++cid) {
                auto& column_iter = _column_iterators[cid];
                if (column_iter == nullptr) {
                    continue;
                }
                const auto* tablet_column = _schema->column(cid);
                SegmentPrefetchParams params {
                        .config = prefetch_config,
                        .read_options = _opts,
                };
                LOG_IF(INFO, config::enable_segment_prefetch_verbose_log) << fmt::format(
                        "[verbose] SegmentIterator init_segment_prefetchers, "
                        "tablet={}, rowset={}, segment={}, column_id={}, col_name={}, type={}",
                        _opts.tablet_id, _opts.rowset_id.to_string(), segment_id(), cid,
                        tablet_column->name(), tablet_column->type());
                Status st = column_iter->init_prefetcher(params);
                if (!st.ok()) {
                    LOG_IF(WARNING, config::enable_segment_prefetch_verbose_log) << fmt::format(
                            "[verbose] failed to init prefetcher for column_id={}, "
                            "tablet={}, rowset={}, segment={}, error={}",
                            cid, _opts.tablet_id, _opts.rowset_id.to_string(), segment_id(),
                            st.to_string());
                }
            }

            return true;
        }
    }
    return false;
}

void SegmentIterator::_build_segment_prefetch_blocks() {
    SCOPED_RAW_TIMER(&_opts.stats->segment_iterator_init_segment_prefetchers_timer_ns);
    // Compaction reads all data blocks. Queries can plan from the final candidate bitmap.
    const bool use_rowids = _opts.io_ctx.reader_type == ReaderType::READER_QUERY &&
                            _row_bitmap_cardinality < num_rows();
    const auto init_method =
            use_rowids ? PrefetcherInitMethod::FROM_ROWIDS : PrefetcherInitMethod::ALL_DATA_BLOCKS;
    std::map<PrefetcherInitMethod, std::vector<SegmentPrefetcher*>> prefetchers;
    for (size_t idx = 0; idx < _column_iterators.size(); ++idx) {
        auto* column_iter = _column_iterators[idx].get();
        if (column_iter != nullptr) {
            ScopedColumnIteratorReadPhase scoped_read_phase {
                    column_iter, _has_lazy_pruned_children(cast_set<ColumnId>(idx))
                                         ? ColumnIterator::ReadPhase::PREDICATE
                                         : ColumnIterator::ReadPhase::NORMAL};
            column_iter->collect_prefetchers(prefetchers, init_method);
        }
    }
    for (auto& [method, prefetcher_vec] : prefetchers) {
        if (method == PrefetcherInitMethod::ALL_DATA_BLOCKS) {
            for (auto* prefetcher : prefetcher_vec) {
                prefetcher->build_all_data_blocks();
            }
        } else if (!prefetcher_vec.empty()) {
            SegmentPrefetcher::build_blocks_by_rowids(_row_bitmap, prefetcher_vec);
        }
    }
}

void SegmentIterator::_prepare_scan_read_ahead() {
    if (_opts.file_read_ahead == nullptr || _row_bitmap.isEmpty()) {
        return;
    }
    const auto prepare_columns = [&](const std::vector<ColumnId>& ordinals,
                                     ColumnReadAheadRole role) {
        for (ColumnId cid : ordinals) {
            DORIS_CHECK_LT(cid, _column_iterators.size());
            if (_no_need_read_key_data_eligible(cid) || !_need_read_data(cid)) {
                continue;
            }
            auto* column_iterator = _column_iterators[cid].get();
            DORIS_CHECK(column_iterator != nullptr);
            const ScanReadAheadHint request {
                    .candidate_rows = &_row_bitmap,
                    .role = role,
                    .reverse = _opts.read_orderby_key_reverse,
            };
            const auto status = column_iterator->prepare_read_ahead(request);
            if (!status.ok()) {
                LOG_EVERY_N(WARNING, 100)
                        << "failed to prepare column read-ahead; use the original read path: "
                        << status;
            }
        }
    };

    const bool need_predicate_eval = _is_need_vec_eval || _is_need_short_eval;
    if (need_predicate_eval) {
        prepare_columns(_predicate_ordinals, ColumnReadAheadRole::EAGER);
        // Deferred short-circuit columns are fetched after vectorized filtering, so prefetch
        // them lazily like the expression and output columns.
        prepare_columns(_short_circuit_ordinals, ColumnReadAheadRole::LAZY);
        prepare_columns(_common_expr_ordinals, ColumnReadAheadRole::LAZY);
    } else if (_is_need_expr_eval) {
        prepare_columns(_common_expr_ordinals, ColumnReadAheadRole::EAGER);
    }

    if (need_predicate_eval || _is_need_expr_eval) {
        prepare_columns(_output_ordinals, ColumnReadAheadRole::LAZY);
    } else {
        prepare_columns(_output_ordinals, ColumnReadAheadRole::EAGER);
    }
}

namespace {
// Out-of-order hits can bridge earlier fragments (e.g. [0, 2), [4, 6), [2, 4)).
// Sort once and compact in place rather than copying into a second interval container.
void compact_unordered_row_ranges(DorisVector<RowRange>& seek_ranges) {
    std::ranges::sort(seek_ranges, {}, &RowRange::from);
    size_t last = 0;
    for (size_t i = 1; i < seek_ranges.size(); ++i) {
        RowRange merged;
        if (RowRange::range_union(seek_ranges[last], seek_ranges[i], &merged)) {
            seek_ranges[last] = merged;
        } else {
            seek_ranges[++last] = seek_ranges[i];
        }
    }
    seek_ranges.resize(last + 1);
}
} // namespace

Status SegmentIterator::_get_row_ranges_by_keys() {
    SCOPED_RAW_TIMER(&_opts.stats->generate_row_ranges_by_keys_ns);
    DorisMetrics::instance()->segment_row_total->increment(num_rows());

    // fast path for empty segment or empty key ranges
    if (_row_bitmap.isEmpty() || _opts.key_ranges.empty()) {
        return Status::OK();
    }

    // Read & seek key columns is a waste of time when no key column in _schema.
    // However, parallel base compaction uses key ranges to split tasks, so value-only vertical
    // groups must still apply the key range to read the same physical rows as the key group.
    if (_opts.io_ctx.reader_type != ReaderType::READER_BASE_COMPACTION &&
        std::none_of(_schema->columns().begin(), _schema->columns().end(),
                     [](const TabletColumnPtr& col) { return col && col->is_key(); })) {
        return Status::OK();
    }

    DorisVector<RowRange> seek_ranges;
    bool ordered = true;
    for (const auto& key_range : _opts.key_ranges) {
        rowid_t lower_rowid = 0;
        rowid_t upper_rowid = num_rows();
        RETURN_IF_ERROR(_prepare_seek(key_range));
        if (key_range.upper_key != nullptr) {
            // If client want to read upper_bound, the include_upper is true. So we
            // should get the first ordinal at which key is larger than upper_bound.
            // So we call _lookup_ordinal with include_upper's negate
            RETURN_IF_ERROR(_lookup_ordinal(*key_range.upper_key, !key_range.include_upper,
                                            num_rows(), &upper_rowid));
        }
        if (upper_rowid > 0 && key_range.lower_key != nullptr) {
            RETURN_IF_ERROR(_lookup_ordinal(*key_range.lower_key, key_range.include_lower,
                                            upper_rowid, &lower_rowid));
        }
        DCHECK_LE(lower_rowid, upper_rowid);
        // A seek that lands between existing keys contributes no rows.
        if (lower_rowid >= upper_rowid) {
            continue;
        }
        const RowRange range(lower_rowid, upper_rowid);
        if (!seek_ranges.empty()) {
            auto& last = seek_ranges.back();
            // Coalesce adjacent/overlapping hits inline (e.g. [0, 1), [1, 2), ... -> [0, 2))
            // so ordered contiguous seeks retain O(1) intervals instead of buffering every hit.
            // A hit starting before the tail may overlap earlier fragments, so defer sorting below.
            ordered &= last.from() <= range.from();
            RowRange merged;
            if (RowRange::range_union(last, range, &merged)) {
                last = merged;
                continue;
            }
        }
        seek_ranges.push_back(range);
    }
    TEST_SYNC_POINT_CALLBACK("SegmentIterator::key_seek_ranges", seek_ranges.size(),
                             seek_ranges.capacity());
    if (!ordered) {
        compact_unordered_row_ranges(seek_ranges);
    }
    roaring::Roaring seek_bitmap;
    for (const auto& range : seek_ranges) {
        seek_bitmap.addRange(range.from(), range.to());
    }
    size_t pre_size = _row_bitmap.cardinality();
    _row_bitmap &= seek_bitmap;
    _opts.stats->rows_key_range_filtered += (pre_size - _row_bitmap.cardinality());

    return Status::OK();
}

// Set up environment for the following seek.
Status SegmentIterator::_prepare_seek(const StorageReadOptions::KeyRange& key_range) {
    // TabletReader builds every bound from the same TabletSchema and scan-key width. The seek
    // block and iterators are initialized once and reused by all ranges, so their schemas must be
    // identical.
    auto check_same_key_schema = [](const ReadSchema& lhs, const ReadSchema& rhs) {
        DORIS_CHECK_EQ(lhs.num_read_columns(), rhs.num_read_columns());
        for (size_t ordinal = 0; ordinal < lhs.num_read_columns(); ++ordinal) {
            DORIS_CHECK(*lhs.column(ordinal) == *rhs.column(ordinal));
        }
    };

    const auto* lower_schema =
            key_range.lower_key != nullptr ? key_range.lower_key->schema() : nullptr;
    const auto* upper_schema =
            key_range.upper_key != nullptr ? key_range.upper_key->schema() : nullptr;
    if (lower_schema != nullptr && upper_schema != nullptr) {
        check_same_key_schema(*lower_schema, *upper_schema);
    }
    const auto* key_schema = lower_schema != nullptr ? lower_schema : upper_schema;
    if (key_schema == nullptr) {
        return Status::OK();
    }
    if (!_seek_schema) {
        _seek_schema = std::make_unique<ReadSchema>(*key_schema);
    } else {
        check_same_key_schema(*_seek_schema, *key_schema);
    }
    // todo(wb) need refactor here, when using pk to search, _seek_block is useless
    if (_seek_block.empty()) {
        auto seek_block = _seek_schema->create_read_block();
        _seek_block = std::move(seek_block).mutate_columns();
    }

    // The seek key schema covers the leading key columns of the TABLET schema;
    // a key column may not be part of the read schema at all. Reuse the shared
    // iterator when it is, otherwise the seek path owns a dedicated one.
    if (_seek_column_iterators.empty()) {
        _seek_column_iterators.resize(_seek_schema->num_read_columns(), nullptr);
    }
    for (size_t i = 0; i < _seek_schema->num_read_columns(); ++i) {
        if (_seek_column_iterators[i] != nullptr) {
            continue;
        }
        const TabletColumn* col = _seek_schema->column(i);
        int32_t read_ordinal = _schema->ordinal_by_uid(col->unique_id());
        if (read_ordinal >= 0 && _column_iterators[read_ordinal] != nullptr) {
            _seek_column_iterators[i] = _column_iterators[read_ordinal].get();
            continue;
        }
        std::unique_ptr<ColumnIterator> iter;
        RETURN_IF_ERROR(
                _segment->new_column_iterator(*col, &iter, &_opts, &_variant_sparse_column_cache));
        ColumnIteratorOptions iter_opts {
                .use_page_cache = _opts.use_page_cache,
                .file_reader = _file_reader.get(),
                .stats = _opts.stats,
                .io_ctx = _opts.io_ctx,
                .file_read_ahead = _opts.file_read_ahead,
        };
        RETURN_IF_ERROR(iter->init(iter_opts));
        _seek_column_iterators[i] = iter.get();
        _owned_seek_column_iterators.emplace_back(std::move(iter));
    }

    return Status::OK();
}

static bool can_consume_candidate_rows(const VExprContextSPtr& expr_ctx) {
    const auto& root = expr_ctx->root();
    DORIS_CHECK(root != nullptr);
    const VExpr* effective_root = root.get();
    if (root->is_virtual_slot_ref()) {
        const auto& virtual_expr =
                assert_cast<const VirtualSlotRef*>(root.get())->get_virtual_column_expr();
        DORIS_CHECK(virtual_expr != nullptr);
        effective_root = virtual_expr.get();
    }
    // A filtering SEARCH starts from the candidate rows at its root.
    if (!root->is_virtual_slot_ref() && root->node_type() == TExprNodeType::SEARCH_EXPR) {
        return true;
    }
    if (effective_root->node_type() != TExprNodeType::MATCH_PRED) {
        return false;
    }
    const auto* match = dynamic_cast<const VMatchPredicate*>(effective_root);
    return match == nullptr || match->function_name() == "match_phrase" ||
           match->function_name() == "match_phrase_prefix";
}

Status SegmentIterator::_apply_scan_restrictions() {
    if (_row_bitmap.isEmpty()) {
        return Status::OK();
    }
    // The digest includes this scanner's range, but the delete bitmap covers the
    // entire segment. Only deletions inside the range can affect this cache entry.
    if (!_opts.row_ranges.is_empty()) {
        _row_bitmap &= RowRanges::ranges_to_roaring(_opts.row_ranges);
    }

    auto delete_bitmap_it = _opts.delete_bitmap.find(segment_id());
    if (delete_bitmap_it != _opts.delete_bitmap.end() && delete_bitmap_it->second != nullptr) {
        const auto pre_size = _row_bitmap.cardinality();
        _row_bitmap -= *delete_bitmap_it->second;
        const auto deleted_rows = pre_size - _row_bitmap.cardinality();
        _opts.stats->rows_del_by_bitmap += deleted_rows;
        // A delete can remove the last match in a granule. Since the key omits the
        // read version, publishing that negative result would hide it from older readers.
        if (deleted_rows > 0) {
            _opts.condition_cache_digest = 0;
        }
        VLOG_DEBUG << "read on segment: " << segment_id()
                   << ", delete bitmap cardinality: " << delete_bitmap_it->second->cardinality()
                   << ", " << _opts.stats->rows_del_by_bitmap << " rows deleted by bitmap";
    }

    if (!_row_bitmap.isEmpty() &&
        (!_opts.topn_filter_source_node_ids.empty() || !_opts.col_id_to_predicates.empty() ||
         _opts.delete_condition_predicates->num_of_column_predicate() > 0 ||
         !_common_expr_ctxs_push_down.empty())) {
        RowRanges condition_row_ranges = RowRanges::create_single(_segment->num_rows());
        RETURN_IF_ERROR(_get_row_ranges_from_conditions(&condition_row_ranges));
        size_t pre_size = _row_bitmap.cardinality();
        _row_bitmap &= RowRanges::ranges_to_roaring(condition_row_ranges);
        _opts.stats->rows_conditions_filtered += (pre_size - _row_bitmap.cardinality());
    }
    return Status::OK();
}

Status SegmentIterator::_get_row_ranges_by_column_conditions() {
    SCOPED_RAW_TIMER(&_opts.stats->generate_row_ranges_by_column_conditions_ns);
    if (_row_bitmap.isEmpty()) {
        return Status::OK();
    }

    const double candidate_ratio = config::get_inverted_index_candidate_pushdown_ratio();
    const bool prune_before_index =
            _index_query_context != nullptr && _opts.runtime_state != nullptr &&
            _opts.runtime_state->query_options().enable_inverted_index_query &&
            std::isfinite(candidate_ratio) && candidate_ratio > 0 && candidate_ratio <= 1 &&
            (std::ranges::any_of(_common_expr_ctxs_push_down, can_consume_candidate_rows) ||
             std::ranges::any_of(_virtual_column_exprs, [](const auto& entry) {
                 return can_consume_candidate_rows(entry.second);
             }));

    // Prune early only when an index expression can use the candidate bitmap.
    if (prune_before_index) {
        RETURN_IF_ERROR(_apply_scan_restrictions());
        if (_row_bitmap.isEmpty()) {
            return Status::OK();
        }
    }

    {
        if (_opts.runtime_state &&
            _opts.runtime_state->query_options().enable_inverted_index_query &&
            (has_index_in_iterators() || !_common_expr_ctxs_push_down.empty())) {
            SCOPED_RAW_TIMER(&_opts.stats->inverted_index_filter_timer);
            size_t input_rows = _row_bitmap.cardinality();
            // G02 count-only fast path handshake: only while the single
            // pushed-down MATCH predicate of a provably filter-free
            // COUNT_ON_INDEX scan is evaluated may a reader answer with a
            // count-shaped bitmap (see count_on_index_fastpath.h). The reply
            // direction (did the reader actually fabricate one?) is captured
            // into _count_fastpath_hit and both flags are reset on every exit
            // path so no later read_from_index call can observe or forge them.
            if (_index_query_context != nullptr) {
                _index_query_context->count_on_index_fastpath = _count_on_index_fastpath_safe();
                _index_query_context->count_on_index_fastpath_hit = false;
                // Candidate-pushdown handshake: while index conditions are
                // evaluated, expose the current candidate bitmap so index
                // queries can restrict themselves to it (two-phase
                // evaluation). _row_bitmap only shrinks during the applies
                // below, so restricting to its current state stays correct
                // for every later conjunct.
                _refresh_candidate_pushdown();
            }
            DEFER({
                _capture_count_fastpath_hit();
                if (_index_query_context != nullptr) {
                    _index_query_context->candidate_rows = nullptr;
                }
            });
            // Only apply column-level inverted index if we have iterators
            if (has_index_in_iterators()) {
                RETURN_IF_ERROR(_apply_inverted_index());
            }
            // The column predicates above may have shrunk the bitmap across
            // the engage threshold; refresh the handshake at this conjunct
            // boundary so the expression conjuncts below still benefit.
            _refresh_candidate_pushdown();
            // Always apply expr-level index (e.g., search expressions) if we have common_expr_pushdown
            // This allows search expressions with variant subcolumns to be evaluated even when
            // the segment doesn't have all subcolumns
            RETURN_IF_ERROR(_apply_index_expr());
            for (auto it = _common_expr_ctxs_push_down.begin();
                 it != _common_expr_ctxs_push_down.end();) {
                if ((*it)->all_expr_inverted_index_evaluated()) {
                    const auto* result = (*it)->get_index_context()->get_index_result_for_expr(
                            (*it)->root().get());
                    if (result != nullptr) {
                        _row_bitmap &= *result->get_data_bitmap();
                        it = _common_expr_ctxs_push_down.erase(it);
                    }
                } else {
                    ++it;
                }
            }
            _opts.condition_cache_digest =
                    _common_expr_ctxs_push_down.empty() && !_index_conjuncts_proved_empty
                            ? 0
                            : _opts.condition_cache_digest;
            _opts.stats->rows_inverted_index_filtered += (input_rows - _row_bitmap.cardinality());
            for (uint32_t cid = 0; cid < _schema->num_read_columns(); ++cid) {
                bool result_true = _check_all_conditions_passed_inverted_index_for_column(cid);
                if (result_true) {
                    _column_states[cid].need_read_data = false;
                }
            }
        }
    }

    if (!prune_before_index) {
        RETURN_IF_ERROR(_apply_scan_restrictions());
    }

    DBUG_EXECUTE_IF("segment_iterator.inverted_index.filtered_rows", {
        LOG(INFO) << "Debug Point: segment_iterator.inverted_index.filtered_rows: "
                  << _opts.stats->rows_inverted_index_filtered;
        auto filtered_rows = DebugPoints::instance()->get_debug_param_or_default<int32_t>(
                "segment_iterator.inverted_index.filtered_rows", "filtered_rows", -1);
        if (filtered_rows != _opts.stats->rows_inverted_index_filtered) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>(
                    "filtered_rows: {} not equal to expected: {}",
                    _opts.stats->rows_inverted_index_filtered, filtered_rows);
        }
    })

    DBUG_EXECUTE_IF("segment_iterator.apply_inverted_index", {
        LOG(INFO) << "Debug Point: segment_iterator.apply_inverted_index";
        if (!_common_expr_ctxs_push_down.empty() || !_col_predicates.empty()) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>(
                    "it is failed to apply inverted index, common_expr_ctxs_push_down: {}, "
                    "col_predicates: {}",
                    _common_expr_ctxs_push_down.size(), _col_predicates.size());
        }
    })

    DBUG_EXECUTE_IF("bloom_filter_must_filter_data", {
        if (_opts.stats->rows_bf_filtered == 0) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>(
                    "Bloom filter did not filter the data.");
        }
    })

    // TODO(hkp): calculate filter rate to decide whether to
    // use zone map/bloom filter/secondary index or not.
    return Status::OK();
}

bool SegmentIterator::_column_has_ann_index(int32_t cid) {
    bool has_ann_index = _index_iterators[cid] != nullptr &&
                         _index_iterators[cid]->get_reader(AnnIndexReaderType::ANN);

    return has_ann_index;
}

Status SegmentIterator::_apply_ann_topn_predicate() {
    if (_ann_topn_runtime == nullptr) {
        return Status::OK();
    }
    if (_row_bitmap.isEmpty()) {
        // Zero candidates: nothing for TopN to select, and the residual
        // conjuncts that used to veto this path may have been consumed by the
        // proved-empty short circuit. Fall back before touching the ANN index
        // (the distance budget may be disabled).
        return Status::OK();
    }

    VLOG_DEBUG << fmt::format("Try apply ann topn: {}", _ann_topn_runtime->debug_string());
    // AnnTopNRuntime keeps VSlotRef::column_id(), which is the read-schema ordinal.
    ColumnId src_cid = cast_set<ColumnId>(_ann_topn_runtime->get_src_column_idx());
    // FAISS requires a non-empty query vector. NULL/[] query arguments still use
    // scalar evaluation, which returns NULL distances.
    if (_ann_topn_runtime->has_missing_query_vector()) {
        _column_states[src_cid].need_read_data = true;
        _opts.stats->ann_fall_back_brute_force_cnt += 1;
        return Status::OK();
    }
    IndexIterator* ann_index_iterator = _index_iterators[src_cid].get();
    bool has_ann_index = _column_has_ann_index(src_cid);
    if (has_ann_index) {
        // Validate against index metadata before any scalar fallback. An all-empty
        // segment has no non-empty data vector from which to infer the dimension.
        auto reader = ann_index_iterator->get_reader(AnnIndexReaderType::ANN);
        auto* ann_reader = dynamic_cast<AnnIndexReader*>(reader.get());
        // A missing or mismatched reader cannot provide the required index dimension.
        if (ann_reader == nullptr) {
            return Status::InternalError(
                    "Expected ANN index reader when validating query dimension, column id={}",
                    src_cid);
        }
        RETURN_IF_ERROR(_ann_topn_runtime->validate_query_dimension(ann_reader->get_dimension()));
    }
    bool has_common_expr_push_down = !_common_expr_ctxs_push_down.empty();
    // Index evaluation may have consumed scan predicates. Use the residual list directly
    // because materialization has not rebuilt the per-column scan flags yet.
    bool has_predicate_column = !_col_predicates.empty() ||
                                _opts.delete_condition_predicates->num_of_column_predicate() > 0;
    if (!has_ann_index || has_common_expr_push_down || has_predicate_column) {
        VLOG_DEBUG << fmt::format(
                "Ann topn can not be evaluated by ann index, has_ann_index: {}, "
                "has_common_expr_push_down: {}, has_predicate_column: {}",
                has_ann_index, has_common_expr_push_down, has_predicate_column);
        // Disable index-only scan on ann indexed column.
        _column_states[src_cid].need_read_data = true;
        _opts.stats->ann_fall_back_brute_force_cnt += 1;
        return Status::OK();
    }

    // Process asc & desc according to the type of metric
    auto index_reader = ann_index_iterator->get_reader(AnnIndexReaderType::ANN);
    auto ann_index_reader = dynamic_cast<AnnIndexReader*>(index_reader.get());
    DCHECK(ann_index_reader != nullptr);
    if (ann_index_reader->get_metric_type() == AnnIndexMetric::IP) {
        if (_ann_topn_runtime->is_asc()) {
            VLOG_DEBUG << fmt::format(
                    "Asc topn for inner product can not be evaluated by ann index");
            // Disable index-only scan on ann indexed column.
            _column_states[src_cid].need_read_data = true;
            _opts.stats->ann_fall_back_brute_force_cnt += 1;
            return Status::OK();
        }
    } else {
        if (!_ann_topn_runtime->is_asc()) {
            VLOG_DEBUG << fmt::format("Desc topn for l2/cosine can not be evaluated by ann index");
            // Disable index-only scan on ann indexed column.
            _column_states[src_cid].need_read_data = true;
            _opts.stats->ann_fall_back_brute_force_cnt += 1;
            return Status::OK();
        }
    }

    if (ann_index_reader->get_metric_type() != _ann_topn_runtime->get_metric_type()) {
        VLOG_DEBUG << fmt::format(
                "Ann topn metric type {} not match index metric type {}, can not be evaluated "
                "by "
                "ann index",
                metric_to_string(_ann_topn_runtime->get_metric_type()),
                metric_to_string(ann_index_reader->get_metric_type()));
        // Disable index-only scan on ann indexed column.
        _column_states[src_cid].need_read_data = true;
        _opts.stats->ann_fall_back_brute_force_cnt += 1;
        return Status::OK();
    }

    size_t pre_size = _row_bitmap.cardinality();
    size_t rows_of_segment = _segment->num_rows();
    // TopN cannot prune any candidates when k covers them all. Evaluate distances normally
    // instead of passing a potentially huge k to the index (e.g. LIMIT 4294967297 over 3 rows).
    if (_ann_topn_runtime->get_limit() >= pre_size) {
        _column_states[src_cid].need_read_data = true;
        _opts.stats->ann_fall_back_brute_force_cnt += 1;
        return Status::OK();
    }
    const auto& user_params = _ann_topn_runtime->user_params();
    const size_t dimension = ann_index_reader->get_dimension();
    if (user_params.should_fallback_by_distance_budget(pre_size, dimension)) {
        VLOG_DEBUG << fmt::format(
                "Skipping ANN TopN for {} candidates of dimension {} within distance budget {}",
                pre_size, dimension, user_params.ann_index_max_distance_computations);
        // Disable index-only scan on ann indexed column.
        _column_states[src_cid].need_read_data = true;
        _opts.stats->ann_fall_back_brute_force_cnt += 1;
        _opts.stats->ann_topn_fallback_by_small_candidate_cnt += 1;
        _opts.stats->ann_topn_fallback_small_candidate_rows += pre_size;
        return Status::OK();
    }
    IColumn::MutablePtr result_column;
    std::shared_ptr<std::vector<uint64_t>> result_row_ids;
    segment_v2::AnnIndexStats ann_index_stats;

    // Load ANN index before search
    auto ann_index_iterator_casted =
            dynamic_cast<segment_v2::AnnIndexIterator*>(ann_index_iterator);
    if (ann_index_iterator_casted == nullptr) {
        VLOG_DEBUG << "Failed to cast index iterator to AnnIndexIterator, fallback to brute force";
        _column_states[src_cid].need_read_data = true;
        _opts.stats->ann_fall_back_brute_force_cnt += 1;
        return Status::OK();
    }

    // Track load index timing
    {
        SCOPED_TIMER(&(ann_index_stats.load_index_costs_ns));
        Status load_status = ann_index_iterator_casted->load_index();
        // Old segments may not have a newly added ANN index yet. Only absence permits a scan;
        // IO, memory and invalid-index failures must reach the caller.
        if (load_status.is<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>()) {
            VLOG_DEBUG << "ANN index is missing, fallback to brute force search: " << load_status;
            _column_states[src_cid].need_read_data = true;
            _opts.stats->ann_fall_back_brute_force_cnt += 1;
            return Status::OK();
        }
        RETURN_IF_ERROR(load_status);
        double load_costs_ms =
                static_cast<double>(ann_index_stats.load_index_costs_ns.value()) / 1000000.0;
        DorisMetrics::instance()->ann_index_load_costs_ms->increment(
                static_cast<int64_t>(load_costs_ms));
    }

    // The remaining ANN path ranks indexed nonempty vectors only. The fallback above
    // evaluates all candidates, including empty vectors whose distances are NULL.
    bool enable_ann_index_result_cache =
            !_opts.runtime_state ||
            !_opts.runtime_state->query_options().__isset.enable_ann_index_result_cache ||
            _opts.runtime_state->query_options().enable_ann_index_result_cache;
    RETURN_IF_ERROR(_ann_topn_runtime->evaluate_vector_ann_search(
            ann_index_iterator_casted, &_row_bitmap, rows_of_segment, enable_ann_index_result_cache,
            result_column, result_row_ids, ann_index_stats));

    VLOG_DEBUG << fmt::format("Ann topn filtered {} - {} = {} rows", pre_size,
                              _row_bitmap.cardinality(), pre_size - _row_bitmap.cardinality());

    int64_t rows_filterd = pre_size - _row_bitmap.cardinality();
    _opts.stats->rows_ann_index_topn_filtered += rows_filterd;
    _opts.stats->ann_index_load_ns += ann_index_stats.load_index_costs_ns.value();
    _opts.stats->ann_topn_search_ns += ann_index_stats.search_costs_ns.value();
    _opts.stats->ann_ivf_on_disk_load_ns += ann_index_stats.ivf_on_disk_load_costs_ns.value();
    _opts.stats->ann_ivf_on_disk_cache_hit_cnt += ann_index_stats.ivf_on_disk_cache_hit_cnt.value();
    _opts.stats->ann_ivf_on_disk_cache_miss_cnt +=
            ann_index_stats.ivf_on_disk_cache_miss_cnt.value();
    _opts.stats->ann_index_topn_engine_search_ns += ann_index_stats.engine_search_ns.value();
    _opts.stats->ann_index_topn_result_process_ns +=
            ann_index_stats.result_process_costs_ns.value();
    _opts.stats->ann_index_topn_engine_convert_ns += ann_index_stats.engine_convert_ns.value();
    _opts.stats->ann_index_topn_engine_prepare_ns += ann_index_stats.engine_prepare_ns.value();
    _opts.stats->ann_index_topn_search_cnt += 1;
    _opts.stats->ann_index_cache_hits += ann_index_stats.topn_cache_hits.value();
    const size_t dst_col_idx = _ann_topn_runtime->get_dest_column_idx();
    ColumnIterator* column_iter = _column_iterators[dst_col_idx].get();
    DCHECK(column_iter != nullptr);
    VirtualColumnIterator* virtual_column_iter = dynamic_cast<VirtualColumnIterator*>(column_iter);
    DCHECK(virtual_column_iter != nullptr);
    VLOG_DEBUG << fmt::format(
            "Virtual column iterator, column_idx {}, is materialized with {} rows", dst_col_idx,
            result_row_ids->size());
    // reference count of result_column should be 1, so move will not issue any data copy.
    virtual_column_iter->prepare_materialization(std::move(result_column), result_row_ids);

    _column_states[src_cid].need_read_data = false;
    VLOG_DEBUG << fmt::format(
            "Enable ANN index-only scan for src column cid {} (skip reading data pages)", src_cid);

    return Status::OK();
}

void SegmentIterator::_reset_range_iterator() {
    // TopN pruning can replace the bitmap between batches. Refresh the cached cardinality with
    // the cursor so batch sizing does not use the larger range from before the bound arrived.
    _row_bitmap_cardinality = _row_bitmap.cardinality();
    if (_opts.read_orderby_key_reverse) {
        _range_iter.reset(new BackwardBitmapRangeIterator(_row_bitmap));
    } else {
        _range_iter.reset(new BitmapRangeIterator(_row_bitmap));
    }
}

Status SegmentIterator::_update_topn_runtime_filter_ranges() {
    // Apply the first bound immediately and throttle later changes by raw rows read.
    // A 40960-row delta is not enough; it must exceed the limit.
    constexpr uint64_t update_threshold = 4096 * 10;
    auto needs_update = [&](const TopNRuntimeFilter& filter) {
        return filter.predicate->version() > filter.applied_version &&
               (filter.applied_version == 0 ||
                _topn_rows_read - filter.last_update_rows > update_threshold);
    };
    if (std::ranges::none_of(_topn_runtime_filters, needs_update)) {
        return Status::OK();
    }

    SCOPED_RAW_TIMER(&_opts.stats->generate_row_ranges_by_zonemap_ns);
    roaring::Roaring remaining = _row_bitmap;
    // Exclude already consumed rows BEFORE intersecting page ranges. For example, after reading
    // [0,100), a surviving page [50,150) may only add [100,150) to the rebuilt forward iterator.
    if (_opts.read_orderby_key_reverse) {
        remaining.removeRange(_topn_read_position, num_rows());
    } else {
        remaining.removeRange(0, _topn_read_position);
    }
    const auto before = remaining.cardinality();
    // The last returned batch may have exhausted the cursor before the producer publishes a
    // tighter bound. There are no unread rows to test against page metadata in that case.
    if (before == 0) {
        return Status::OK();
    }
    for (auto& filter : _topn_runtime_filters) {
        if (!needs_update(filter)) {
            continue;
        }
        const auto snapshot = filter.predicate->snapshot();
        DCHECK(snapshot.predicate != nullptr);
        AndBlockColumnPredicate predicate;
        predicate.add_column_predicate(
                SingleColumnBlockPredicate::create_unique(snapshot.predicate));
        RowRanges ranges = RowRanges::create_single(num_rows());
        RETURN_IF_ERROR(
                _column_iterators[filter.predicate->column_id()]->get_row_ranges_by_zone_map(
                        &predicate, nullptr, &ranges));
        remaining &= RowRanges::ranges_to_roaring(ranges);
        filter.applied_version = snapshot.version;
        filter.last_update_rows = _topn_rows_read;
    }
    const auto filtered = before - remaining.cardinality();
    if (filtered != 0) {
        // Roaring iterators borrow bitmap containers. Destroy the old cursor before replacing
        // its bitmap, then bind a new cursor to the remaining rows in the same read direction.
        _range_iter.reset();
        _row_bitmap = std::move(remaining);
        _reset_range_iterator();
        _opts.stats->rows_stats_filtered += filtered;
        _opts.stats->rows_stats_rp_filtered += filtered;
    }
    return Status::OK();
}

Status SegmentIterator::_get_row_ranges_from_conditions(RowRanges* condition_row_ranges) {
    std::set<int32_t> cids;
    for (auto& entry : _opts.col_id_to_predicates) {
        cids.insert(entry.first);
    }

    {
        SCOPED_RAW_TIMER(&_opts.stats->generate_row_ranges_by_dict_ns);
        /// Low cardinality optimization is currently not very stable, so to prevent data corruption,
        /// we are temporarily disabling its use in data compaction.
        // TODO: enable it in not only ReaderTyper::READER_QUERY but also other reader types.
        if (_opts.io_ctx.reader_type == ReaderType::READER_QUERY) {
            RowRanges dict_row_ranges = RowRanges::create_single(num_rows());
            for (auto cid : cids) {
                if (!_segment->can_apply_predicate_safely(
                            cid, *_schema, _opts.target_cast_type_for_variants, _opts)) {
                    continue;
                }
                DCHECK(_opts.col_id_to_predicates.count(cid) > 0);
                RETURN_IF_ERROR(_column_iterators[cid]->get_row_ranges_by_dict(
                        _opts.col_id_to_predicates.at(cid).get(), &dict_row_ranges));

                if (dict_row_ranges.is_empty()) {
                    break;
                }
            }

            if (dict_row_ranges.is_empty()) {
                RowRanges::ranges_intersection(*condition_row_ranges, dict_row_ranges,
                                               condition_row_ranges);
                _opts.stats->segment_dict_filtered++;
                _opts.stats->filtered_segment_number++;
                return Status::OK();
            }
        }
    }

    size_t pre_size = 0;
    {
        SCOPED_RAW_TIMER(&_opts.stats->generate_row_ranges_by_bf_ns);
        // first filter data by bloom filter index
        // bloom filter index only use CondColumn
        RowRanges bf_row_ranges = RowRanges::create_single(num_rows());
        for (auto& cid : cids) {
            DCHECK(_opts.col_id_to_predicates.count(cid) > 0);
            if (!_segment->can_apply_predicate_safely(cid, *_schema,
                                                      _opts.target_cast_type_for_variants, _opts)) {
                continue;
            }
            // get row ranges by bf index of this column,
            RowRanges column_bf_row_ranges = RowRanges::create_single(num_rows());
            RETURN_IF_ERROR(_column_iterators[cid]->get_row_ranges_by_bloom_filter(
                    _opts.col_id_to_predicates.at(cid).get(), &column_bf_row_ranges));
            RowRanges::ranges_intersection(bf_row_ranges, column_bf_row_ranges, &bf_row_ranges);
        }

        pre_size = condition_row_ranges->count();
        RowRanges::ranges_intersection(*condition_row_ranges, bf_row_ranges, condition_row_ranges);
        _opts.stats->rows_bf_filtered += (pre_size - condition_row_ranges->count());
    }

    {
        SCOPED_RAW_TIMER(&_opts.stats->generate_row_ranges_by_zonemap_ns);
        RowRanges zone_map_row_ranges = RowRanges::create_single(num_rows());
        // second filter data by zone map
        for (const auto& cid : cids) {
            DCHECK(_opts.col_id_to_predicates.count(cid) > 0);
            if (!_segment->can_apply_predicate_safely(cid, *_schema,
                                                      _opts.target_cast_type_for_variants, _opts)) {
                continue;
            }
            const auto delete_it = _opts.del_predicates_for_zone_map.find(cid);
            const auto* delete_predicates = delete_it == _opts.del_predicates_for_zone_map.end()
                                                    ? nullptr
                                                    : &delete_it->second;
            // Once the inverted index has resolved every predicate on this column, its
            // page zone map can only prune more rows for a separate delete predicate.
            if (!_column_states[cid].need_read_data && delete_predicates == nullptr) {
                continue;
            }
            // do not check zonemap if predicate does not support zonemap
            if (!_opts.col_id_to_predicates.at(cid)->support_zonemap()) {
                VLOG_DEBUG << "skip zonemap for column " << cid;
                continue;
            }
            // get row ranges by zone map of this column,
            RowRanges column_row_ranges = RowRanges::create_single(num_rows());
            RETURN_IF_ERROR(_column_iterators[cid]->get_row_ranges_by_zone_map(
                    _opts.col_id_to_predicates.at(cid).get(), delete_predicates,
                    &column_row_ranges));
            // intersect different columns's row ranges to get final row ranges by zone map
            RowRanges::ranges_intersection(zone_map_row_ranges, column_row_ranges,
                                           &zone_map_row_ranges);
        }

        pre_size = condition_row_ranges->count();
        RowRanges::ranges_intersection(*condition_row_ranges, zone_map_row_ranges,
                                       condition_row_ranges);

        size_t pre_size2 = condition_row_ranges->count();
        RowRanges::ranges_intersection(*condition_row_ranges, zone_map_row_ranges,
                                       condition_row_ranges);
        _opts.stats->rows_stats_rp_filtered += (pre_size2 - condition_row_ranges->count());
        _opts.stats->rows_stats_filtered += (pre_size - condition_row_ranges->count());
    }

    {
        if (!_common_expr_ctxs_push_down.empty()) {
            SCOPED_RAW_TIMER(&_opts.stats->generate_row_ranges_by_zonemap_ns);
            const auto pre_expr_zonemap_size = condition_row_ranges->count();
            RETURN_IF_ERROR(_apply_expr_zonemap_to_row_ranges(_common_expr_ctxs_push_down, 0,
                                                              condition_row_ranges));
            _opts.stats->rows_stats_filtered +=
                    (pre_expr_zonemap_size - condition_row_ranges->count());
        }
    }

    return Status::OK();
}

bool SegmentIterator::_check_apply_by_inverted_index(std::shared_ptr<ColumnPredicate> pred) {
    if (_opts.runtime_state && !_opts.runtime_state->query_options().enable_inverted_index_query) {
        return false;
    }
    auto pred_column_id = pred->column_id();
    if (_index_iterators[pred_column_id] == nullptr) {
        //this column without inverted index
        return false;
    }

    if (_inverted_index_not_support_pred_type(pred->type())) {
        return false;
    }

    if (pred->type() == PredicateType::IN_LIST || pred->type() == PredicateType::NOT_IN_LIST) {
        // in_list or not_in_list predicate produced by runtime filter
        if (pred->is_runtime_filter()) {
            return false;
        }
    }

    // UNTOKENIZED strings exceed ignore_above, they are written as null, causing range query errors
    if (PredicateTypeTraits::is_range(pred->type()) &&
        !IndexReaderHelper::has_bkd_index(_index_iterators[pred_column_id].get())) {
        return false;
    }

    bool handle_by_fulltext = _column_has_fulltext_index(pred_column_id);
    if (handle_by_fulltext) {
        // when predicate is leafNode of andNode,
        // can apply 'match query' and 'equal query' and 'list query' for fulltext index.
        return pred->type() == PredicateType::MATCH || pred->type() == PredicateType::IS_NULL ||
               pred->type() == PredicateType::IS_NOT_NULL ||
               PredicateTypeTraits::is_equal_or_list(pred->type());
    }

    return true;
}

// Compound predicates and SEARCH combine their children's index results into
// whole-segment three-valued answers, so they need unrestricted leaf results.
static bool combines_index_results(const VExpr& expr) {
    if (expr.node_type() == TExprNodeType::COMPOUND_PRED ||
        expr.node_type() == TExprNodeType::SEARCH_EXPR) {
        return true;
    }
    return std::ranges::any_of(
            expr.children(), [](const VExprSPtr& child) { return combines_index_results(*child); });
}

// TODO: optimization when all expr can not evaluate by inverted/ann index,
void SegmentIterator::_refresh_candidate_pushdown() {
    if (_index_query_context == nullptr || _index_query_context->candidate_rows != nullptr) {
        return;
    }
    // Validate the snapshot before converting the row threshold to an integer.
    double candidate_ratio = config::get_inverted_index_candidate_pushdown_ratio();
    if (!std::isfinite(candidate_ratio) || candidate_ratio <= 0 || candidate_ratio > 1) {
        return;
    }
    if (_row_bitmap.cardinality() <
        static_cast<uint64_t>(static_cast<double>(num_rows()) * candidate_ratio)) {
        _index_query_context->candidate_rows = &_row_bitmap;
    }
}

Status SegmentIterator::_apply_index_expr() {
    bool enable_ann_index_result_cache =
            !_opts.runtime_state ||
            !_opts.runtime_state->query_options().__isset.enable_ann_index_result_cache ||
            _opts.runtime_state->query_options().enable_ann_index_result_cache;

    // Three-valued compound shortcuts (VCompoundPred) treat an empty TRUE
    // bitmap as a whole-segment fact; a candidate-restricted TRUE bitmap can
    // spuriously trigger them and mis-type candidate rows (NOT(A AND B) with
    // nullable A: FALSE becomes NULL and the row is dropped). Roots containing
    // a compound predicate or a SEARCH, which combines its own leaf bitmaps the
    // same way, are therefore evaluated without the candidate; the top-level
    // single-predicate consumption stays exact within the candidate.
    // A filtering conjunct that is a SEARCH by itself still gets the candidate, at its root
    // only: SEARCH answers two-valued, and the conjunct reads its result only within the
    // candidate.
    auto evaluate_with_candidate_policy = [&](const VExprContextSPtr& expr_ctx, bool filters) {
        // Earlier expression conjuncts may have crossed the engage threshold.
        // Refresh for both subsequent conjuncts and virtual-column projections.
        _refresh_candidate_pushdown();
        const auto& root = expr_ctx->root();
        DORIS_CHECK(root != nullptr);
        const VExpr* effective_root = root.get();
        if (root->is_virtual_slot_ref()) {
            const auto& virtual_expr =
                    assert_cast<const VirtualSlotRef*>(root.get())->get_virtual_column_expr();
            DORIS_CHECK(virtual_expr != nullptr);
            effective_root = virtual_expr.get();
        }
        const bool suppress = _index_query_context != nullptr &&
                              _index_query_context->candidate_rows != nullptr &&
                              combines_index_results(*effective_root);
        const roaring::Roaring* saved = suppress ? _index_query_context->candidate_rows : nullptr;
        const bool search_root = suppress && filters && !root->is_virtual_slot_ref() &&
                                 root->node_type() == TExprNodeType::SEARCH_EXPR;
        if (suppress) {
            _index_query_context->candidate_rows = nullptr;
        }
        if (search_root) {
            _index_query_context->search_root_candidates = saved;
        }
        Status st = expr_ctx->evaluate_inverted_index(num_rows());
        if (suppress) {
            _index_query_context->candidate_rows = saved;
        }
        if (search_root) {
            _index_query_context->search_root_candidates = nullptr;
        }
        return st;
    };

    // Intersect each consumed index result into _row_bitmap right away so a
    // selective conjunct short-circuits the remaining (potentially expensive,
    // e.g. MATCH_PHRASE_PREFIX) ones. A skipped conjunct stays pushed down and
    // keeps its semantics on the row-level path, which then sees zero rows.
    // Consumed conjuncts are erased only after the ANN pass below, which
    // iterates the same list.
    std::vector<const VExprContext*> consumed_by_index;
    bool bitmap_exhausted = false;
    bool applied_approx_index = false;
    size_t considered_conjuncts = 0;
    for (const auto& expr_ctx : _common_expr_ctxs_push_down) {
        if (_row_bitmap.isEmpty()) {
            _opts.stats->inverted_index_conjuncts_short_circuited +=
                    _common_expr_ctxs_push_down.size() - considered_conjuncts;
            bitmap_exhausted = true;
            break;
        }
        ++considered_conjuncts;
        // _apply_approx_index_result below reads an approximate (superset) result back by this
        // context's root pointer, so name that root as the consumer: a push-down that can only
        // answer approximately then knows its work will be used. The virtual column loop
        // further down consumes none, and deliberately names none.
        expr_ctx->set_approx_index_result_consumer(expr_ctx->root().get());
        if (Status st = evaluate_with_candidate_policy(expr_ctx, /*filters=*/true); !st.ok()) {
            if (_downgrade_without_index(st) || st.code() == ErrorCode::NOT_IMPLEMENTED_ERROR) {
                continue;
            } else {
                // other code is not to be handled, we should just break
                LOG(WARNING) << "failed to evaluate inverted index for expr_ctx: "
                             << expr_ctx->root()->debug_string()
                             << ", error msg: " << st.to_string();
                return st;
            }
        }
        if (expr_ctx->all_expr_inverted_index_evaluated()) {
            const auto* result = expr_ctx->get_index_context()->get_index_result_for_expr(
                    expr_ctx->root().get());
            if (result != nullptr) {
                _row_bitmap &= *result->get_data_bitmap();
                consumed_by_index.push_back(expr_ctx.get());
            }
        } else {
            // Approximate results come here: prune the candidates only, never consume the
            // expression.
            if (_apply_approx_index_result(expr_ctx.get())) {
                applied_approx_index = true;
            }
        }
    }

    // Evaluate inverted index for virtual column MATCH expressions (projections).
    // Unlike common exprs which filter rows, these only compute index result bitmaps
    // for later materialization via fast_execute(). They must not add BM25 scores
    // either: score() and its range filter only reflect the filtering conjuncts.
    {
        CollectionSimilarityPtr filter_similarity =
                _index_query_context != nullptr
                        ? std::exchange(_index_query_context->collection_similarity, nullptr)
                        : nullptr;
        DEFER({
            if (_index_query_context != nullptr) {
                _index_query_context->collection_similarity = filter_similarity;
            }
        });
        for (auto& [cid, expr_ctx] : _virtual_column_exprs) {
            if (_row_bitmap.isEmpty()) {
                // Zero surviving rows: the projection column is never materialized,
                // so its whole-segment index evaluation would be pure waste.
                break;
            }
            if (expr_ctx->get_index_context() == nullptr) {
                continue;
            }
            if (Status st = evaluate_with_candidate_policy(expr_ctx, /*filters=*/false); !st.ok()) {
                if (_downgrade_without_index(st) || st.code() == ErrorCode::NOT_IMPLEMENTED_ERROR) {
                    continue;
                } else {
                    LOG(WARNING) << "failed to evaluate inverted index for virtual column expr: "
                                 << expr_ctx->root()->debug_string()
                                 << ", error msg: " << st.to_string();
                    return st;
                }
            }
        }
    }

    // Apply ann range search
    for (const auto& expr_ctx : _common_expr_ctxs_push_down) {
        if (_row_bitmap.isEmpty()) {
            // A range search intersects into the bitmap; with zero candidates
            // it cannot add rows, even when the distance budget is disabled.
            break;
        }
        segment_v2::AnnIndexStats ann_index_stats;
        size_t origin_rows = _row_bitmap.cardinality();
        bool ann_range_search_executed = false;
        RETURN_IF_ERROR(expr_ctx->evaluate_ann_range_search(
                _index_iterators, _column_iterators, _common_expr_to_slotref_map, num_rows(),
                _row_bitmap, ann_index_stats, enable_ann_index_result_cache,
                &ann_range_search_executed));
        if (ann_range_search_executed) {
            _opts.stats->ann_index_range_search_cnt++;
        }
        _opts.stats->rows_ann_index_range_filtered += (origin_rows - _row_bitmap.cardinality());
        _opts.stats->ann_index_load_ns += ann_index_stats.load_index_costs_ns.value();
        _opts.stats->ann_index_range_search_ns += ann_index_stats.search_costs_ns.value();
        _opts.stats->ann_ivf_on_disk_load_ns += ann_index_stats.ivf_on_disk_load_costs_ns.value();
        _opts.stats->ann_ivf_on_disk_cache_hit_cnt +=
                ann_index_stats.ivf_on_disk_cache_hit_cnt.value();
        _opts.stats->ann_ivf_on_disk_cache_miss_cnt +=
                ann_index_stats.ivf_on_disk_cache_miss_cnt.value();
        _opts.stats->ann_range_engine_search_ns += ann_index_stats.engine_search_ns.value();
        _opts.stats->ann_range_result_convert_ns += ann_index_stats.result_process_costs_ns.value();
        _opts.stats->ann_range_engine_convert_ns += ann_index_stats.engine_convert_ns.value();
        _opts.stats->ann_range_pre_process_ns += ann_index_stats.engine_prepare_ns.value();
        _opts.stats->ann_fall_back_brute_force_cnt += ann_index_stats.fall_back_brute_force_cnt;
        _opts.stats->ann_range_fallback_by_small_candidate_cnt +=
                ann_index_stats.range_fallback_by_small_candidate_cnt;
        _opts.stats->ann_range_fallback_small_candidate_rows +=
                ann_index_stats.range_fallback_small_candidate_rows;
        _opts.stats->ann_index_range_cache_hits += ann_index_stats.range_cache_hits.value();
    }

    if (applied_approx_index) {
        _opts.stats->gram_index_candidate_rows += static_cast<int64_t>(_row_bitmap.cardinality());
    }

    if (bitmap_exhausted) {
        // Zero surviving rows satisfy every remaining conjunct, so the whole
        // list is consumed -- mirroring the column-predicate short circuit.
        // This keeps the "all conditions consumed by the index" contract, and
        // _index_conjuncts_proved_empty keeps the condition-cache digest
        // alive: the all-false result is correct for the full conjunction, so
        // clearing the list must not degrade it to "nothing left to cache".
        _index_conjuncts_proved_empty = true;
        _common_expr_ctxs_push_down.clear();
    } else if (!consumed_by_index.empty()) {
        std::erase_if(_common_expr_ctxs_push_down, [&](const VExprContextSPtr& ctx) {
            return std::find(consumed_by_index.begin(), consumed_by_index.end(), ctx.get()) !=
                   consumed_by_index.end();
        });
    }

    return Status::OK();
}

bool SegmentIterator::_apply_approx_index_result(VExprContext* expr_ctx) {
    // Approximate results prune candidates while their expressions remain for row evaluation.
    const auto* approx =
            expr_ctx->get_index_context()->get_approx_index_result_for_expr(expr_ctx->root().get());
    if (approx == nullptr || approx->get_data_bitmap() == nullptr) {
        return false;
    }
    const uint64_t before = _row_bitmap.cardinality();
    _row_bitmap &= *approx->get_data_bitmap();
    const uint64_t after = _row_bitmap.cardinality();
    _opts.stats->rows_gram_index_filtered += static_cast<int64_t>(before - after);
    return true;
}

bool SegmentIterator::_count_on_index_fastpath_safe() const {
    CountOnIndexFastpathFacts facts;
    facts.is_count_on_index_agg = _opts.push_down_agg_type_opt == TPushAggOp::COUNT_ON_INDEX;
    facts.has_column_predicates = !_col_predicates.empty();
    facts.common_expr_count = _common_expr_ctxs_push_down.size();
    facts.single_expr_is_match_pred =
            _common_expr_ctxs_push_down.size() == 1 &&
            _common_expr_ctxs_push_down.front()->root() != nullptr &&
            _common_expr_ctxs_push_down.front()->root()->node_type() == TExprNodeType::MATCH_PRED;
    facts.has_virtual_column_exprs = !_virtual_column_exprs.empty();
    facts.has_delete_predicates = _opts.delete_condition_predicates != nullptr &&
                                  _opts.delete_condition_predicates->num_of_column_predicate() > 0;
    // A count answer cannot skip versioned deletes for this segment.
    const auto delete_bitmap_it = _opts.delete_bitmap.find(segment_id());
    facts.segment_delete_bitmap_empty = delete_bitmap_it == _opts.delete_bitmap.end() ||
                                        delete_bitmap_it->second == nullptr ||
                                        delete_bitmap_it->second->isEmpty();
    facts.has_col_id_predicates = !_opts.col_id_to_predicates.empty();
    facts.has_topn_filters = !_opts.topn_filter_source_node_ids.empty();
    facts.has_external_row_ranges = !_opts.row_ranges.is_empty();
    // Catches every earlier pruning source in one check (condition cache, key
    // ranges): the fabricated [0, df) range only counts correctly against a
    // full [0, num_rows) bitmap.
    facts.row_bitmap_is_full = _row_bitmap.cardinality() == uint64_t(num_rows());
    facts.has_ann_topn = _opts.ann_topn_runtime != nullptr;
    facts.has_score_runtime = _score_runtime != nullptr;
    // Mirror of the _need_read_data preamble: rows must be emitted as defaults,
    // never materialized from the fabricated row ids.
    facts.no_need_read_data_opt_enabled =
            _opts.runtime_state == nullptr ||
            _opts.runtime_state->query_options().enable_no_need_read_data_opt;
    facts.keys_type_supported = _keys_type_allows_skipping_data();
    return count_on_index_fastpath_safe(facts);
}

void SegmentIterator::_capture_count_fastpath_hit() {
    if (_index_query_context == nullptr) {
        return;
    }
    _count_fastpath_hit = _index_query_context->count_on_index_fastpath_hit;
    _index_query_context->count_on_index_fastpath = false;
    _index_query_context->count_on_index_fastpath_hit = false;
}

bool SegmentIterator::_column_emits_defaults_for_count(ColumnId cid) {
    // Mirror of the per-batch fill in _read_columns_by_index: a column's batch
    // content is reproducible by the emission shortcut iff the column takes
    // the _no_need_read_key_data defaults fill or the _prune_column defaults
    // fill. Anything else -- a real column read, a storage->schema cast in
    // _init_current_block/_convert_to_expected_type (whose CAST(default) need
    // not equal the schema-type default), or a version/lsn/tso rewrite source
    // (those columns are never no-read, so the type/read checks below already
    // veto them) -- must keep today's path.
    if (_column_states[cid].has_predicate()) {
        return false;
    }
    const auto* column_desc = _schema->column(cid);
    if (column_desc == nullptr) {
        return false;
    }
    const auto& file_column_type = _storage_name_and_type[cid].second;
    const auto& expected_type = _schema->data_type(cid);
    if (file_column_type == nullptr || expected_type == nullptr ||
        !file_column_type->equals(*expected_type)) {
        return false;
    }
    return _no_need_read_key_data_eligible(cid) || !_need_read_data(cid);
}

bool SegmentIterator::_should_engage_count_emit_shortcut(const Block* block) {
    if (!_count_fastpath_hit) {
        return false;
    }
    CountEmitShortcutFacts facts;
    facts.count_fastpath_hit = _count_fastpath_hit;
    facts.needs_vec_eval = _is_need_vec_eval;
    facts.needs_short_eval = _is_need_short_eval;
    facts.needs_expr_eval = _is_need_expr_eval;
    facts.has_remaining_col_predicates = !_col_predicates.empty();
    facts.has_remaining_common_exprs = !_common_expr_ctxs_push_down.empty();
    facts.has_delete_predicates = _opts.delete_condition_predicates != nullptr &&
                                  _opts.delete_condition_predicates->num_of_column_predicate() > 0;
    facts.has_virtual_columns = !_virtual_column_exprs.empty();
    facts.has_read_limit = _opts.read_limit > 0;
    facts.read_orderby_key_reverse = _opts.read_orderby_key_reverse;
    facts.has_condition_cache_digest = _opts.condition_cache_digest != 0;
    facts.block_shape_matches_schema = block->columns() == _schema->num_block_columns();
    facts.all_columns_emit_defaults = true;
    for (ColumnId i = 0; i < _schema->num_block_columns() && facts.all_columns_emit_defaults; ++i) {
        facts.all_columns_emit_defaults = _column_emits_defaults_for_count(i);
    }
    const bool engage = count_emit_shortcut_safe(facts);
    if (engage) {
        SNII_COUNT_EMIT_COUNT(count_emit_shortcut_hits);
    }
    return engage;
}

Status SegmentIterator::_emit_count_shortcut_batch(Block* block) {
    if (_count_emit_rows_remaining == 0) {
        // EOF twin of _process_eof: shortcut batches never move the block's
        // columns into _current_return_columns, so there is nothing to
        // restore; deliver the empty block and release iterator memory the
        // same way.
        block->clear_column_data();
        _column_iterators.clear();
        _index_iterators.clear();
        return Status::EndOfFile("no more data in segment");
    }
    const auto rows = static_cast<size_t>(
            std::min<uint64_t>(_count_emit_rows_remaining, kCountEmitBatchRows));
    block->clear_column_data(cast_set<int64_t>(_schema->num_block_columns()));
    for (size_t i = 0; i < _schema->num_block_columns(); ++i) {
        MutableColumnPtr column = std::move(*block->get_by_position(i).column).mutate();
        // Same fill as the defaults branches of _read_columns_by_index
        // (_no_need_read_key_data / _prune_column): NOT-NULL defaults.
        // ColumnNullable::insert_many_defaults would insert NULLs and break
        // count(col) parity.
        if (is_column_nullable(*column)) {
            auto* nullable_col_ptr = reinterpret_cast<ColumnNullable*>(column.get());
            nullable_col_ptr->get_null_map_column().insert_many_defaults(rows);
            nullable_col_ptr->get_nested_column_ptr()->insert_many_defaults(rows);
        } else {
            column->insert_many_defaults(rows);
        }
        block->replace_by_position(i, std::move(column));
    }
    _count_emit_rows_remaining -= rows;
    _opts.stats->blocks_load += 1;
    _opts.stats->raw_rows_read += rows;
    SNII_COUNT_EMIT_COUNT(count_emit_shortcut_batches);
    return Status::OK();
}

bool SegmentIterator::_downgrade_without_index(Status res, bool need_remaining) {
    bool is_fallback =
            _opts.runtime_state->query_options().enable_fallback_on_missing_inverted_index;
    if ((res.code() == ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND && is_fallback) ||
        res.code() == ErrorCode::INVERTED_INDEX_BYPASS ||
        res.code() == ErrorCode::INVERTED_INDEX_EVALUATE_SKIPPED ||
        (res.code() == ErrorCode::INVERTED_INDEX_NO_TERMS && need_remaining) ||
        res.code() == ErrorCode::INVERTED_INDEX_FILE_CORRUPTED) {
        // 1. INVERTED_INDEX_FILE_NOT_FOUND means index file has not been built,
        //    usually occurs when creating a new index, queries can be downgraded
        //    without index.
        // 2. INVERTED_INDEX_BYPASS means the hit of condition by index
        //    has reached the optimal limit, downgrade without index query can
        //    improve query performance.
        // 3. INVERTED_INDEX_EVALUATE_SKIPPED means the inverted index is not
        //    suitable for executing this predicate, skipped it and filter data
        //    by function later.
        // 4. INVERTED_INDEX_NO_TERMS means the column has fulltext index,
        //    but the column condition value no terms in specified parser,
        //    such as: where A = '' and B = ','
        //    the predicate of A and B need downgrade without index query.
        // 5. INVERTED_INDEX_FILE_CORRUPTED means the index file is corrupted,
        //    such as when index segment files are not generated
        // above case can downgrade without index query
        _opts.stats->inverted_index_downgrade_count++;
        if (!res.is<ErrorCode::INVERTED_INDEX_BYPASS>()) {
            LOG(INFO) << "will downgrade without index to evaluate predicate, because of res: "
                      << res;
        } else {
            VLOG_DEBUG << "will downgrade without index to evaluate predicate, because of res: "
                       << res;
        }
        return true;
    }
    return false;
}

bool SegmentIterator::_column_has_fulltext_index(int32_t cid) {
    bool has_fulltext_index =
            _index_iterators[cid] != nullptr &&
            _index_iterators[cid]->get_reader(InvertedIndexReaderType::FULLTEXT) &&
            _index_iterators[cid]->get_reader(InvertedIndexReaderType::STRING_TYPE) == nullptr;

    return has_fulltext_index;
}

inline bool SegmentIterator::_inverted_index_not_support_pred_type(const PredicateType& type) {
    return type == PredicateType::BF || type == PredicateType::LIKE;
}

Status SegmentIterator::_apply_inverted_index_on_column_predicate(
        std::shared_ptr<ColumnPredicate> pred,
        std::vector<std::shared_ptr<ColumnPredicate>>& remaining_predicates, bool* continue_apply) {
    if (!_check_apply_by_inverted_index(pred)) {
        remaining_predicates.emplace_back(pred);
    } else {
        bool need_remaining_after_evaluate = _column_has_fulltext_index(pred->column_id()) &&
                                             PredicateTypeTraits::is_equal_or_list(pred->type());
        Status res =
                pred->evaluate(_storage_name_and_type[pred->column_id()],
                               _index_iterators[pred->column_id()].get(), num_rows(), &_row_bitmap);
        if (!res.ok()) {
            if (_downgrade_without_index(res, need_remaining_after_evaluate)) {
                remaining_predicates.emplace_back(pred);
                return Status::OK();
            }
            LOG(WARNING) << "failed to evaluate index"
                         << ", column predicate type: " << pred->pred_type_string(pred->type())
                         << ", error msg: " << res;
            return res;
        }

        if (_row_bitmap.isEmpty()) {
            // all rows have been pruned, no need to process further predicates
            *continue_apply = false;
        }

        if (need_remaining_after_evaluate) {
            remaining_predicates.emplace_back(pred);
            return Status::OK();
        }
        if (!pred->is_runtime_filter()) {
            _column_predicate_index_exec_status[pred->column_id()][pred] = true;
        }
    }
    return Status::OK();
}

bool SegmentIterator::_keys_type_allows_skipping_data() const {
    const KeysType keys_type = _segment->_tablet_schema->keys_type();
    return keys_type == KeysType::DUP_KEYS ||
           (keys_type == KeysType::UNIQUE_KEYS && _opts.enable_unique_key_merge_on_write);
}

bool SegmentIterator::_need_read_data(ColumnId cid) {
    if (_opts.runtime_state && !_opts.runtime_state->query_options().enable_no_need_read_data_opt) {
        return true;
    }
    if (_can_skip_reading_extra_column(cid)) {
        return false;
    }
    if (!_keys_type_allows_skipping_data()) {
        return true;
    }
    // this is a virtual column, we always need to read data
    if (_virtual_column_exprs.contains(cid)) {
        return true;
    }

    // if there is a delete predicate, we always need to read data
    if (_has_delete_pred(cid)) {
        return true;
    }
    if (_output_column_uids.count(-1)) {
        // if _output_column_uids contains -1, it means that the light
        // weight schema change may not be enabled or other reasons
        // caused the column unique_id not be set, to prevent errors
        // occurring, return true here that column data needs to be read
        return true;
    }
    // Changelog incremental reads force-push the TSO range predicate (see
    // OlapScanner::_init_tso_predicate), and the merge iterator uses the TSO column as its
    // sequence sort key (BetaRowsetReader sets changelog_tso_idx). On a cross-version rowset
    // (e.g. produced by changelog LMax quick-merge) the TSO zonemap can be always-true, so the
    // pruning below would skip reading it and fill placeholder zeros, breaking the merge
    // ordering. The TSO column carries real values on disk, so force it to be read.
    if (_opts.read_changelog && cid == _schema->tso_ordinal()) {
        return true;
    }
    const auto& column = *_schema->column(cid);
    // The subcolumns of a variant share its unique id, so the output set cannot tell an output
    // subcolumn from a filter-only one. Read every subcolumn of a variant that has any output
    // column; one whose variant has none (e.g. read only by SEARCH) is decided below like any
    // other column. A reader that passes no output set cannot say which variants are output, and
    // virtual columns read their inputs outside the output set, so both keep reading every
    // subcolumn.
    if (column.is_extracted_column() &&
        _opts.push_down_agg_type_opt != TPushAggOp::COUNT_ON_INDEX &&
        (_opts.output_columns == nullptr || !_virtual_column_exprs.empty() ||
         _output_column_uids.contains(column.parent_unique_id()))) {
        return true;
    }
    int32_t unique_id = column.unique_id();
    if (unique_id < 0) {
        unique_id = column.parent_unique_id();
    }
    // A column can skip data reads when its predicates have already been fully resolved.
    // zonemap_always_true_pred_cols is produced only for non-key columns because key columns
    // must remain readable for short-key range seeks.
    const bool used_by_common_expr = _column_states[cid].has_common_expr;
    const bool zonemap_always_true_filter_column =
            _opts.zonemap_always_true_pred_cols.contains(cid);
    DCHECK(!zonemap_always_true_filter_column || !column.is_key());
    const bool no_need_read_filter_column =
            !_column_states[cid].need_read_data ||
            (zonemap_always_true_filter_column && !used_by_common_expr);
    if ((no_need_read_filter_column && !_output_column_uids.contains(unique_id)) ||
        (no_need_read_filter_column && _output_column_uids.count(unique_id) == 1 &&
         _opts.push_down_agg_type_opt == TPushAggOp::COUNT_ON_INDEX)) {
        VLOG_DEBUG << "SegmentIterator no need read data for column: " << column.name();
        return false;
    }
    return true;
}

Status SegmentIterator::_apply_inverted_index() {
    std::vector<std::shared_ptr<ColumnPredicate>> remaining_predicates;

    for (auto pred : _col_predicates) {
        bool continue_apply = true;
        RETURN_IF_ERROR(_apply_inverted_index_on_column_predicate(pred, remaining_predicates,
                                                                  &continue_apply));
        if (!continue_apply) {
            break;
        }
    }

    _col_predicates = std::move(remaining_predicates);
    return Status::OK();
}

/**
 * @brief Checks if all conditions related to a specific column have passed in both
 * `_column_predicate_inverted_index_status` and `_common_expr_inverted_index_status`.
 *
 * This function first checks the conditions in `_column_predicate_inverted_index_status`
 * for the given `ColumnId`. If all conditions pass, it sets `default_return` to `true`.
 * It then checks the conditions in `_common_expr_inverted_index_status` for the same column.
 *
 * The function returns `true` if all conditions in both maps pass. If any condition fails
 * in either map, the function immediately returns `false`. If the column does not exist
 * in one of the maps, the function returns `default_return`.
 *
 * @param cid The ColumnId of the column to check.
 * @param default_return The default value to return if the column is not found in the status maps.
 * @return true if all conditions in both status maps pass, or if the column is not found
 *         and `default_return` is true.
 * @return false if any condition in either status map fails, or if the column is not found
 *         and `default_return` is false.
 */
bool SegmentIterator::_check_all_conditions_passed_inverted_index_for_column(ColumnId cid,
                                                                             bool default_return) {
    auto pred_it = _column_predicate_index_exec_status.find(cid);
    if (pred_it != _column_predicate_index_exec_status.end()) {
        const auto& pred_map = pred_it->second;
        bool pred_passed = std::all_of(pred_map.begin(), pred_map.end(),
                                       [](const auto& pred_entry) { return pred_entry.second; });
        if (!pred_passed) {
            return false;
        } else {
            default_return = true;
        }
    }

    auto expr_it = _common_expr_index_exec_status.find(cid);
    if (expr_it != _common_expr_index_exec_status.end()) {
        const auto& expr_map = expr_it->second;
        return std::all_of(expr_map.begin(), expr_map.end(),
                           [](const auto& expr_entry) { return expr_entry.second; });
    }
    return default_return;
}

Status SegmentIterator::_init_column_iterators(uint64_t* total_raw_bytes) {
    SCOPED_RAW_TIMER(&_opts.stats->segment_iterator_init_column_iterators_timer_ns);
    if (_cur_rowid >= num_rows()) {
        return Status::OK();
    }

    for (uint32_t cid = 0; cid < _schema->num_read_columns(); ++cid) {
        if (cid >= _schema->num_block_columns() && !_column_states[cid].has_delete_pred) {
            continue;
        }
        if (_schema->column(cid)->name() == BeConsts::COMPACTION_ROWID_COL) {
            // Compaction reads synthesize source locations rather than reading a stored column.
            _column_iterators[cid].reset(
                    new CompactionRowIdColumnIterator(_opts.rowset_id, _segment->id()));
            continue;
        }

        if (_schema->column(cid)->name().starts_with(BeConsts::GLOBAL_ROWID_COL)) {
            auto& id_file_map = _opts.runtime_state->get_id_file_map();
            uint32_t file_id = id_file_map->get_file_mapping_id(std::make_shared<FileMapping>(
                    _opts.tablet_id, _opts.rowset_id, _segment->id()));
            _column_iterators[cid].reset(new RowIdColumnIteratorV2(
                    IdManager::ID_VERSION, BackendOptions::get_backend_id(), file_id));
            continue;
        }

        if (_schema->column(cid)->name().starts_with(BeConsts::VIRTUAL_COLUMN_PREFIX)) {
            _column_iterators[cid] = std::make_unique<VirtualColumnIterator>();
            continue;
        }

        if (_column_iterators[cid] == nullptr) {
            uint64_t raw_bytes = 0;
            // Delete-predicate suffix columns are read, but are not part of the Block byte budget.
            uint64_t* hint = total_raw_bytes != nullptr && cid < _schema->num_block_columns()
                                     ? &raw_bytes
                                     : nullptr;
            RETURN_IF_ERROR(_segment->new_column_iterator(*_schema->column(cid),
                                                          &_column_iterators[cid], &_opts,
                                                          &_variant_sparse_column_cache, hint));
            ColumnIteratorOptions iter_opts {
                    .use_page_cache = _opts.use_page_cache,
                    // If the col is predicate column, then should read the last page to check
                    // if the column is full dict encoding
                    .is_predicate_column = _column_states[cid].has_predicate(),
                    .file_reader = _file_reader.get(),
                    .stats = _opts.stats,
                    .io_ctx = _opts.io_ctx,
                    .file_read_ahead = _opts.file_read_ahead,
            };
            RETURN_IF_ERROR(_column_iterators[cid]->init(iter_opts));
            if (hint != nullptr) {
                *total_raw_bytes += raw_bytes;
            }
        }
    }

#ifndef NDEBUG
    for (const auto& entry : _virtual_column_exprs) {
        ColumnId vir_col_cid = entry.first;
        DCHECK(_column_iterators[vir_col_cid] != nullptr)
                << "Virtual column iterator for " << vir_col_cid << " should not be null";
        ColumnIterator* column_iter = _column_iterators[vir_col_cid].get();
        DCHECK(dynamic_cast<VirtualColumnIterator*>(column_iter) != nullptr)
                << "Virtual column iterator for " << vir_col_cid
                << " should be VirtualColumnIterator";
    }
#endif
    return Status::OK();
}

Status SegmentIterator::_init_index_iterators() {
    SCOPED_RAW_TIMER(&_opts.stats->segment_iterator_init_index_iterators_timer_ns);
    if (_cur_rowid >= num_rows()) {
        return Status::OK();
    }

    _index_query_context = std::make_shared<IndexQueryContext>();
    _index_query_context->io_ctx = &_opts.io_ctx;
    _index_query_context->stats = _opts.stats;
    _index_query_context->runtime_state = _opts.runtime_state;
    if (auto it = _opts.delete_bitmap.find(segment_id()); it != _opts.delete_bitmap.end()) {
        _index_query_context->delete_bitmap = it->second;
    }

    if (_score_runtime) {
        _index_query_context->collection_statistics = _opts.collection_statistics;
        _index_query_context->collection_similarity = std::make_shared<CollectionSimilarity>();
        _index_query_context->query_limit =
                _opts.delete_condition_predicates->num_of_column_predicate() == 0
                        ? _score_runtime->get_limit()
                        : 0;
        _index_query_context->is_asc = _score_runtime->is_asc();
    }

    // Inverted index iterators
    for (ColumnId cid = 0; cid < _schema->num_read_columns(); ++cid) {
        // Use segment’s own index_meta, for compatibility with future indexing needs to default to lowercase.
        if (_index_iterators[cid] == nullptr) {
            // Scan-time Variant path placeholders in the read schema retain the Variant storage
            // type. Use their parent unique id and path to locate the extracted column's
            // inverted-index metadata.
            const auto& column = *_schema->column(cid);
            std::vector<const TabletIndex*> inverted_indexs;
            // Keep shared_ptr alive to prevent use-after-free when accessing raw pointers
            TabletIndexes inverted_indexs_holder;
            // If the column is an extracted column, we need to find the sub-column in the parent column reader.
            std::shared_ptr<ColumnReader> column_reader;
            if (column.is_extracted_column()) {
                if (!_segment->_column_reader_cache->get_column_reader(
                            column.parent_unique_id(), &column_reader, _opts.stats) ||
                    column_reader == nullptr) {
                    continue;
                }
                auto* variant_reader = assert_cast<VariantColumnReader*>(column_reader.get());
                DataTypePtr data_type = _storage_name_and_type[cid].second;
                if (data_type != nullptr &&
                    data_type->get_primitive_type() == PrimitiveType::TYPE_VARIANT) {
                    DataTypePtr inferred_type;
                    Status st = variant_reader->infer_data_type_for_path(
                            &inferred_type, column, _opts, _segment->_column_reader_cache.get());
                    if (st.ok() && inferred_type != nullptr) {
                        data_type = inferred_type;
                    }
                }
                inverted_indexs_holder = variant_reader->find_subcolumn_tablet_indexes(
                        column, data_type, _opts.stats);
                // Extract raw pointers from shared_ptr for iteration
                for (const auto& index_ptr : inverted_indexs_holder) {
                    inverted_indexs.push_back(index_ptr.get());
                }
            }
            // If the column is not an extracted column, we can directly get the inverted index metadata from the tablet schema.
            else {
                inverted_indexs = _segment->_tablet_schema->inverted_indexs(column);
            }
            if (column.is_extracted_column() && inverted_indexs.empty() && _opts.stats != nullptr) {
                const auto relative_path = column.path_info_ptr()->copy_pop_front().get_path();
                const auto diagnostic = fmt::format(
                        "[VariantSearchBinding] phase=init_index_iterators "
                        "result=no_candidate tablet_id={} rowset_id={} segment_id={} cid={} "
                        "logical_path={} relative_path={} materialized_column={}",
                        _tablet_id, _segment->rowset_id().to_string(), _segment->id(), cid,
                        column.path_info_ptr()->get_path(), relative_path, column.name());
                VLOG_DEBUG << diagnostic;
                _opts.stats->inverted_index_stats.add_binding_diagnostic(diagnostic);
            }
            for (const auto& inverted_index : inverted_indexs) {
                const bool had_iterator = _index_iterators[cid] != nullptr;
                RETURN_IF_ERROR(_segment->new_index_iterator(column, inverted_index, _opts,
                                                             &_index_iterators[cid]));
                if ((column.is_extracted_column() || column.is_variant_type()) &&
                    _opts.stats != nullptr) {
                    const auto diagnostic = fmt::format(
                            "[VariantSearchBinding] phase=init_index_iterators "
                            "result={} tablet_id={} rowset_id={} segment_id={} cid={} "
                            "logical_path={} materialized_column={} index_id={} suffix={} "
                            "field_pattern={} iterator_state={}",
                            _index_iterators[cid] == nullptr ? "no_iterator" : "accepted",
                            _tablet_id, _segment->rowset_id().to_string(), _segment->id(), cid,
                            column.has_path_info() ? column.path_info_ptr()->get_path()
                                                   : column.name(),
                            column.name(), inverted_index->index_id(),
                            inverted_index->get_index_suffix(), inverted_index->field_pattern(),
                            had_iterator ? "preserved" : "created");
                    VLOG_DEBUG << diagnostic;
                    _opts.stats->inverted_index_stats.add_binding_diagnostic(diagnostic);
                }
            }
            if (_index_iterators[cid] != nullptr) {
                _index_iterators[cid]->set_context(_index_query_context);
            }
        }
    }

    // Ann index iterators
    for (ColumnId cid = 0; cid < _schema->num_read_columns(); ++cid) {
        if (_index_iterators[cid] == nullptr) {
            const auto& column = *_schema->column(cid);
            const auto* index_meta = _segment->_tablet_schema->ann_index(column);
            if (index_meta) {
                RETURN_IF_ERROR(_segment->new_index_iterator(column, index_meta, _opts,
                                                             &_index_iterators[cid]));

                if (_index_iterators[cid] != nullptr) {
                    _index_iterators[cid]->set_context(_index_query_context);
                }
            }
        }
    }

    return Status::OK();
}

Status SegmentIterator::_lookup_ordinal(const RowCursor& key, bool is_include, rowid_t upper_bound,
                                        rowid_t* rowid) {
    if (_segment->_tablet_schema->keys_type() == UNIQUE_KEYS &&
        _segment->get_primary_key_index() != nullptr) {
        return _lookup_ordinal_from_pk_index(key, is_include, rowid);
    }
    return _lookup_ordinal_from_sk_index(key, is_include, upper_bound, rowid);
}

// look up one key to get its ordinal at which can get data by using short key index.
// 'upper_bound' is defined the max ordinal the function will search.
// We use upper_bound to reduce search times.
// If we find a valid ordinal, it will be set in rowid and with Status::OK()
// If we can not find a valid key in this segment, we will set rowid to upper_bound
// Otherwise return error.
// 1. get [start, end) ordinal through short key index
// 2. binary search to find exact ordinal that match the input condition
// Make is_include template to reduce branch
Status SegmentIterator::_lookup_ordinal_from_sk_index(const RowCursor& key, bool is_include,
                                                      rowid_t upper_bound, rowid_t* rowid) {
    const ShortKeyIndexDecoder* sk_index_decoder = _segment->get_short_key_index();
    DCHECK(sk_index_decoder != nullptr);

    std::string index_key;
    key.encode_key_with_padding(&index_key, _segment->_tablet_schema->num_short_key_columns(),
                                is_include);

    const size_t num_key_cols = key.schema()->num_read_columns();

    ssize_t start_block_id = 0;
    auto start_iter = sk_index_decoder->lower_bound(index_key);
    if (start_iter.valid()) {
        // Because previous block may contain this key, so we should set rowid to
        // last block's first row.
        start_block_id = start_iter.ordinal();
        if (start_block_id > 0) {
            start_block_id--;
        }
    } else {
        // When we don't find a valid index item, which means all short key is
        // smaller than input key, this means that this key may exist in the last
        // row block. so we set the rowid to first row of last row block.
        start_block_id = sk_index_decoder->num_items() - 1;
    }
    rowid_t start = cast_set<rowid_t>(start_block_id) * sk_index_decoder->num_rows_per_block();

    rowid_t end = upper_bound;
    auto end_iter = sk_index_decoder->upper_bound(index_key);
    if (end_iter.valid()) {
        end = cast_set<rowid_t>(end_iter.ordinal()) * sk_index_decoder->num_rows_per_block();
    }

    // binary search to find the exact key
    while (start < end) {
        rowid_t mid = (start + end) / 2;
        RETURN_IF_ERROR(_seek_and_peek(mid));
        int cmp = _compare_short_key_with_seek_block(key, num_key_cols);
        if (cmp > 0) {
            start = mid + 1;
        } else if (cmp == 0) {
            if (is_include) {
                // lower bound
                end = mid;
            } else {
                // upper bound
                start = mid + 1;
            }
        } else {
            end = mid;
        }
    }

    *rowid = start;
    return Status::OK();
}

Status SegmentIterator::_lookup_ordinal_from_pk_index(const RowCursor& key, bool is_include,
                                                      rowid_t* rowid) {
    DCHECK(_segment->_tablet_schema->keys_type() == UNIQUE_KEYS);
    const PrimaryKeyIndexReader* pk_index_reader = _segment->get_primary_key_index();
    DCHECK(pk_index_reader != nullptr);

    std::string index_key;
    key.encode_key_with_padding<true>(&index_key, _segment->_tablet_schema->num_key_columns(),
                                      is_include);
    if (index_key < _segment->min_key()) {
        *rowid = 0;
        return Status::OK();
    } else if (index_key > _segment->max_key()) {
        *rowid = num_rows();
        return Status::OK();
    }
    bool exact_match = false;

    std::unique_ptr<segment_v2::IndexedColumnIterator> index_iterator;
    RETURN_IF_ERROR(pk_index_reader->new_iterator(&index_iterator, _opts.stats, &_opts.io_ctx));

    Status status = index_iterator->seek_at_or_after(&index_key, &exact_match);
    if (UNLIKELY(!status.ok())) {
        *rowid = num_rows();
        if (status.is<ENTRY_NOT_FOUND>()) {
            return Status::OK();
        }
        return status;
    }
    *rowid = cast_set<rowid_t>(index_iterator->get_current_ordinal());

    // The sequence column needs to be removed from primary key index when comparing key
    bool has_seq_col = _segment->_tablet_schema->has_sequence_col();
    // Used to get key range from primary key index,
    // for mow with cluster key table, we should get key range from short key index.
    DCHECK(_segment->_tablet_schema->cluster_key_uids().empty());

    // if full key is exact_match, the primary key without sequence column should also the same
    if (has_seq_col && !exact_match) {
        size_t seq_col_length =
                _segment->_tablet_schema->column(_segment->_tablet_schema->sequence_col_idx())
                        .length() +
                1;
        auto index_type = DataTypeFactory::instance().create_data_type(
                _segment->_pk_index_reader->type(), 1, 0);
        auto index_column = index_type->create_column();
        size_t num_to_read = 1;
        size_t num_read = num_to_read;
        RETURN_IF_ERROR(index_iterator->next_batch(&num_read, index_column));
        DCHECK(num_to_read == num_read);

        Slice sought_key =
                Slice(index_column->get_data_at(0).data, index_column->get_data_at(0).size);
        Slice sought_key_without_seq =
                Slice(sought_key.get_data(), sought_key.get_size() - seq_col_length);

        // compare key
        if (Slice(index_key).compare(sought_key_without_seq) == 0) {
            exact_match = true;
        }
    }

    // find the key in primary key index, and the is_include is false, so move
    // to the next row.
    if (exact_match && !is_include) {
        *rowid += 1;
    }
    return Status::OK();
}

// seek to the row and load that row to _seek_block
Status SegmentIterator::_seek_and_peek(rowid_t rowid) {
    {
        _opts.stats->block_init_seek_num += 1;
        SCOPED_RAW_TIMER(&_opts.stats->block_init_seek_ns);
        for (size_t i = 0; i < _seek_schema->num_read_columns(); ++i) {
            RETURN_IF_ERROR(_seek_column_iterators[i]->seek_to_ordinal(rowid));
        }
    }

    //note(wb) reset _seek_block for memory reuse
    // it is easier to use row based memory layout for clear memory
    for (size_t i = 0; i < _seek_schema->num_read_columns(); ++i) {
        _seek_block[i]->clear();
        size_t num_rows = 1;
        RETURN_IF_ERROR(_seek_column_iterators[i]->next_batch(&num_rows, _seek_block[i]));
        if (num_rows != 1) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>("nrows(1) != rows_read({})", num_rows);
        }
    }
    return Status::OK();
}

/* ---------------------- for vectorization implementation  ---------------------- */

/**
 *  For storage layer data type, can be measured from two perspectives:
 *  1 Whether the type can be read in a fast way(batch read using SIMD)
 *    Such as integer type and float type, this type can be read in SIMD way.
 *    For the type string/bitmap/hll, they can not be read in batch way, so read this type data is slow.
 *   If a type can be read fast, we can try to eliminate Lazy Materialization, because we think for this type, seek cost > read cost.
 *   This is an estimate, if we want more precise cost, statistics collection is necessary(this is a todo).
 *   In short, when returned non-pred columns contains string/hll/bitmap, we using Lazy Materialization.
 *   Otherwise, we disable it.
 *
 *   When Lazy Materialization enable, we need to read column at least two times.
 *   First time to read Pred col, second time to read non-pred.
 *   Here's an interesting question to research, whether read Pred col once is the best plan.
 *   (why not read Pred col twice or more?)
 *
 *   When Lazy Materialization disable, we just need to read once.
 *
 *
 *  2 Whether the predicate type can be evaluate in a fast way(using SIMD to eval pred)
 *    Such as integer type and float type, they can be eval fast.
 *    But for BloomFilter/string/date, they eval slow.
 *    If a type can be eval fast, we use vectorization to eval it.
 *    Otherwise, we use short-circuit to eval it.
 *
 *
 */

void SegmentIterator::_split_short_circuit_predicates(const std::vector<bool>& vec_pred_columns) {
    // Preserve the short-circuit order by deferring only a suffix. For example, an IS NOT
    // NULL preceding a LIKE on a DELETE column must reduce the selector before LIKE runs.
    size_t first_read_count = 0;
    std::vector<size_t> last_predicate_end(_schema->num_read_columns());
    for (size_t i = 0; i < _short_cir_eval_predicate.size(); ++i) {
        const auto& predicate = _short_cir_eval_predicate[i];
        auto cid = predicate->column_id();
        last_predicate_end[cid] = i + 1;
        // Preserve the first-read timing for both prefetch implementations. In particular, a
        // page-driven range holds shared budget until its slices are consumed. If a deferred A is
        // still unread when another column extends into its next window, A's range can make that
        // window fail admission; rejected pages are completed without buffers and later read
        // synchronously. An empty segment has no column iterators.
        const auto& column_iter = _column_iterators[cid];
        if (vec_pred_columns[cid] || _column_states[cid].has_delete_pred ||
            predicate->is_runtime_filter() ||
            (column_iter &&
             (column_iter->uses_legacy_prefetch() || column_iter->uses_page_read_ahead()))) {
            first_read_count = i + 1;
        }
    }

    // A column must use the same row coordinates for all its predicates. Extending through
    // a column's last predicate can bring more columns into the prefix, so scan its full
    // growing length. In [a, DELETE b, c, a, c, d], only d can be deferred.
    for (size_t i = 0; i < first_read_count; ++i) {
        auto cid = _short_cir_eval_predicate[i]->column_id();
        first_read_count = std::max(first_read_count, last_predicate_end[cid]);
    }

    auto deferred = _short_cir_eval_predicate.begin() + first_read_count;
    _dense_short_circuit_predicates.reserve(_short_cir_eval_predicate.size() - first_read_count);
    for (auto it = deferred; it != _short_cir_eval_predicate.end(); ++it) {
        _dense_short_circuit_predicates.push_back(std::move(*it));
    }
    _short_cir_eval_predicate.erase(deferred, _short_cir_eval_predicate.end());
}

Status SegmentIterator::_vec_init_lazy_materialization() {
    // Inverted-index evaluation may have removed fully evaluated predicates
    // from _col_predicates. Rebuild only the scan-predicate state; delete
    // predicate membership is stable for the lifetime of this iterator.
    _rebuild_scan_predicate_states();

    // Step1: extract columns that can be lazy materialization
    for (const auto& predicate : _col_predicates) {
        // check pred using short eval or vec eval
        if (_can_evaluated_by_vectorized(predicate)) {
            _pre_eval_block_predicate.push_back(predicate);
        } else {
            _short_cir_eval_predicate.push_back(predicate);
        }
    }

    const bool has_vec_pred = !_pre_eval_block_predicate.empty();
    std::vector<bool> vec_pred_columns(_schema->num_read_columns(), false);
    for (const auto& predicate : _pre_eval_block_predicate) {
        vec_pred_columns[predicate->column_id()] = true;
    }

    if (has_vec_pred && !_short_cir_eval_predicate.empty()) {
        _split_short_circuit_predicates(vec_pred_columns);
    }

    std::vector<bool> short_pred_columns(_schema->num_read_columns(), false);
    std::vector<bool> dense_short_pred_columns(_schema->num_read_columns(), false);
    for (const auto& predicate : _short_cir_eval_predicate) {
        short_pred_columns[predicate->column_id()] = true;
    }
    for (const auto& predicate : _dense_short_circuit_predicates) {
        dense_short_pred_columns[predicate->column_id()] = true;
    }

    _is_need_vec_eval = has_vec_pred;
    _is_need_short_eval = !_short_cir_eval_predicate.empty() ||
                          !_dense_short_circuit_predicates.empty() ||
                          _opts.delete_condition_predicates->num_of_column_predicate() > 0;

    // Step2: extract columns that can execute expr context
    if (!_common_expr_ctxs_push_down.empty()) {
        for (const auto& expr_ctx : _common_expr_ctxs_push_down) {
            const auto& root = expr_ctx->root();
            // TopN filters and runtime filters are attached to the scan on BE after the FE
            // planner computed nested predicate access paths.
            _mark_common_expr_states(root, root->is_topn_filter() || root->is_rf_wrapper());
        }
        if (_is_need_expr_eval) {
            for (uint32_t cid = 0; cid < _schema->num_block_columns(); ++cid) {
                const auto field_type = _schema->column(cid)->type();
                // A runtime-generated common expression may read nested fields outside the
                // FE predicate access paths, e.g. ORDER BY s.a with WHERE on s.b. Keep such
                // a column in the NORMAL read phase so every access path is materialized
                // before the expression is evaluated.
                if (_column_states[cid].has_common_expr &&
                    !_column_states[cid].has_runtime_common_expr && _enable_prune_nested_column &&
                    (field_type == FieldType::OLAP_FIELD_TYPE_STRUCT ||
                     field_type == FieldType::OLAP_FIELD_TYPE_ARRAY ||
                     field_type == FieldType::OLAP_FIELD_TYPE_MAP)) {
                    DCHECK(_column_iterators[cid]);
                    if (_column_iterators[cid]->read_requirement() ==
                                ColumnIterator::ReadRequirement::PREDICATE &&
                        _column_iterators[cid]->has_lazy_read_target()) {
                        // Only split lazy recovery for complex common expr columns that have
                        // both predicate-only and non-predicate nested targets. The two requirement
                        // checks already imply that nested-column pruning happened: without an
                        // explicit predicate sub-path the parent would not be
                        // PREDICATE, and without a pruned non-predicate child there
                        // would be no lazy target to recover after filtering.
                        _lazy_pruned_ordinals.push_back(cid);
                    }
                }
            }
        }
    }

    // Step 3: assign every Block column to its earliest materialization role.
    for (uint32_t cid = 0; cid < _schema->num_block_columns(); ++cid) {
        if (vec_pred_columns[cid] || _column_states[cid].has_delete_pred ||
            short_pred_columns[cid]) {
            _predicate_ordinals.push_back(cid);
        } else if (dense_short_pred_columns[cid]) {
            // Short-circuit-only column behind a vectorized predicate: skipped in the first
            // read and fetched later by surviving rowids, so its predicate evaluates on dense
            // batch-local positions.
            _short_circuit_ordinals.push_back(cid);
        } else if (_column_states[cid].has_common_expr) {
            _common_expr_ordinals.push_back(cid);
        } else {
            _output_ordinals.push_back(cid);
        }
    }
    // The ReadSchema suffix only contains storage columns appended for historical delete
    // predicates. It is never part of common-expression evaluation or caller output.
    for (ColumnId cid = cast_set<ColumnId>(_schema->num_block_columns());
         cid < _schema->num_read_columns(); ++cid) {
        if (_column_states[cid].has_delete_pred) {
            _predicate_ordinals.push_back(cid);
        }
    }

    VLOG_DEBUG << fmt::format(
            "Laze materialization init end. "
            "_col_predicates size: {}, "
            "_predicate_ordinals: [{}], "
            "_common_expr_ordinals: [{}], "
            "_output_ordinals: [{}]",
            _col_predicates.size(), fmt::join(_predicate_ordinals, ","),
            fmt::join(_common_expr_ordinals, ","), fmt::join(_output_ordinals, ","));
    return Status::OK();
}

bool SegmentIterator::_can_evaluated_by_vectorized(std::shared_ptr<ColumnPredicate> predicate) {
    auto cid = predicate->column_id();
    FieldType field_type = _schema->column(cid)->type();
    if (field_type == FieldType::OLAP_FIELD_TYPE_VARIANT) {
        // Use variant cast dst type
        field_type = _opts.target_cast_type_for_variants[_schema->column(cid)->name()]
                             ->get_storage_field_type();
    }
    switch (predicate->type()) {
    case PredicateType::EQ:
    case PredicateType::NE:
    case PredicateType::LE:
    case PredicateType::LT:
    case PredicateType::GE:
    case PredicateType::GT:
    case PredicateType::LIKE: {
        if (field_type == FieldType::OLAP_FIELD_TYPE_VARCHAR ||
            field_type == FieldType::OLAP_FIELD_TYPE_CHAR ||
            field_type == FieldType::OLAP_FIELD_TYPE_STRING) {
            return config::enable_low_cardinality_optimize &&
                   _opts.io_ctx.reader_type == ReaderType::READER_QUERY &&
                   _column_iterators[cid]->is_all_dict_encoding();
        } else if (field_type == FieldType::OLAP_FIELD_TYPE_DECIMAL) {
            return false;
        }
        return true;
    }
    default:
        return false;
    }
}

// These placeholders are used only when the real column data is skipped after
// index/count pushdown has already identified the matching rows. The value is
// irrelevant, but nullable columns must stay non-NULL so COUNT(col) can count
// the matched rows instead of treating every placeholder as NULL.
static void insert_many_not_null_defaults(MutableColumnPtr& column, size_t num) {
    if (auto* nullable_column = check_and_get_column<ColumnNullable>(column.get())) {
        nullable_column->insert_not_null_elements(num);
        return;
    }
    column->insert_many_defaults(num);
}

bool SegmentIterator::_prune_column(ColumnId cid, MutableColumnPtr& column,
                                    size_t num_of_defaults) {
    if (_need_read_data(cid)) {
        return false;
    }
    insert_many_not_null_defaults(column, num_of_defaults);
    return true;
}

bool SegmentIterator::_can_skip_reading_extra_column(ColumnId cid) {
    if (!_opts.extra_columns.contains(cid)) {
        return false;
    }

    // extra_columns is only an optimization hint. The real value is still
    // required when the column participates in expression materialization or
    // any predicate path.
    return !_virtual_column_exprs.contains(cid) && !_column_states[cid].has_predicate() &&
           !_column_states[cid].has_common_expr;
}

Status SegmentIterator::_init_current_block(Block* block,
                                            std::vector<MutableColumnPtr>& current_columns,
                                            uint32_t nrows_read_limit) {
    block->clear_column_data(cast_set<int64_t>(_schema->num_block_columns()));

    for (ColumnId i = 0; i < _schema->num_read_columns(); i++) {
        const auto* column_desc = _schema->column(i);
        if (i >= _schema->num_block_columns()) {
            if (!_column_states[i].has_delete_pred) {
                continue;
            }
            if (current_columns[i].get() == nullptr) {
                return Status::InternalError("SegmentIterator meet invalid column, id={}, name={}",
                                             i, column_desc->name());
            }
            current_columns[i]->clear();
            continue;
        }

        const auto& file_column_type = _storage_name_and_type[i].second;
        const auto& expected_type = _schema->data_type(i);
        if (_column_states[i].has_predicate()) {
            if (current_columns[i].get() == nullptr) {
                return Status::InternalError("SegmentIterator meet invalid column, id={}, name={}",
                                             i, column_desc->name());
            }
            current_columns[i]->clear();
            continue;
        }

        if (!file_column_type->equals(*expected_type)) {
            // The column iterator writes a different type from the read-schema type, so
            // materialize into an intermediate column and convert it after reading.
            VLOG_DEBUG << fmt::format(
                    "Recreate column with expected type {}, materialization type {}, col_name {}, "
                    "col_path {}",
                    block->get_by_position(i).type->get_name(), file_column_type->get_name(),
                    column_desc->name(),
                    column_desc->path_info_ptr() == nullptr
                            ? ""
                            : column_desc->path_info_ptr()->get_path());
            // TODO reuse
            current_columns[i] = file_column_type->create_column();
            current_columns[i]->reserve(nrows_read_limit);
        } else {
            current_columns[i] = std::move(*block->get_by_position(i).column).mutate();
            current_columns[i]->reserve(nrows_read_limit);
        }
    }

    for (const auto& entry : _virtual_column_exprs) {
        auto cid = entry.first;
        current_columns[cid] = ColumnNothing::create(0);
        current_columns[cid]->reserve(nrows_read_limit);
    }

    return Status::OK();
}

Status SegmentIterator::_output_columns_to_block(Block* block) {
    SCOPED_RAW_TIMER(&_opts.stats->output_col_ns);
    VLOG_DEBUG << fmt::format("Output columns, ordinals: [{}]", fmt::join(_output_ordinals, ","));
    RETURN_IF_ERROR(_convert_to_expected_type(_output_ordinals));
    for (auto cid : _output_ordinals) {
        DCHECK_LT(cid, _schema->num_block_columns());
        bool column_in_block_is_nothing =
                check_and_get_column<const ColumnNothing>(block->get_by_position(cid).column.get());
        bool column_is_normal = !_virtual_column_exprs.contains(cid);
        bool current_column_is_nothing =
                check_and_get_column<const ColumnNothing>(_current_columns[cid].get());
        VLOG_DEBUG << fmt::format(
                "Cid {}, column_in_block_is_nothing {}, column_is_normal {}, "
                "current_column_is_nothing {}",
                cid, column_in_block_is_nothing, column_is_normal, current_column_is_nothing);

        if (column_in_block_is_nothing || column_is_normal) {
            block->replace_by_position(cid, std::move(_current_columns[cid]));
            VLOG_DEBUG << fmt::format("Output non-predicate column, cid: {}, col_name: {}, rows {}",
                                      cid, _schema->column(cid)->name(),
                                      block->get_by_position(cid).column->size());
        }
        // Means virtual column in block has been materialized(maybe by common expr).
        // so do nothing here.
    }
    return Status::OK();
}

/**
 * Reads columns by their index, handling both continuous and discontinuous rowid scenarios.
 *
 * This function is designed to read a specified number of rows (up to nrows_read_limit)
 * from the segment iterator, dealing with both continuous and discontinuous rowid arrays.
 * It operates as follows:
 *
 * 1. Reads a batch of rowids (up to the specified limit), and checks if they are continuous.
 *    Continuous here means that the rowids form an unbroken sequence (e.g., 1, 2, 3, 4...).
 *
 * 2. For each column in read_ordinals:
 *    - If the rowids are continuous, the function uses seek_to_ordinal and next_batch
 *      for efficient reading.
 *    - If the rowids are not continuous, the function processes them in smaller batches
 *      (each of size up to 256). Each batch is checked for internal continuity:
 *        a. If a batch is continuous, uses seek_to_ordinal and next_batch for that batch.
 *        b. If a batch is not continuous, uses read_by_rowids for individual rowids in the batch.
 *
 * This approach optimizes reading performance by leveraging batch processing for continuous
 * rowid sequences and handling discontinuities gracefully in smaller chunks.
 */
Status SegmentIterator::_read_columns_by_index(const std::vector<ColumnId>& read_ordinals,
                                               uint32_t nrows_read_limit, uint16_t& nrows_read) {
    SCOPED_RAW_TIMER(&_opts.stats->predicate_column_read_ns);

    nrows_read = (uint16_t)_range_iter->read_batch_rowids(_block_rowids.data(), nrows_read_limit);
    if (nrows_read > 0) {
        _topn_read_position = _opts.read_orderby_key_reverse
                                      ? _block_rowids[0]
                                      : uint64_t(_block_rowids[nrows_read - 1]) + 1;
    }
    bool is_continuous = (nrows_read > 1) &&
                         (_block_rowids[nrows_read - 1] - _block_rowids[0] == nrows_read - 1);
    VLOG_DEBUG << fmt::format(
            "nrows_read from range iterator: {}, is_continus {}, "
            "read_ordinals: [{}]",
            nrows_read, is_continuous, fmt::join(read_ordinals, ","));

    LOG_IF(INFO, config::enable_segment_prefetch_verbose_log) << fmt::format(
            "[verbose] SegmentIterator::_read_columns_by_index read {} rowids, continuous: {}, "
            "rowids: [{}...{}]",
            nrows_read, is_continuous, nrows_read > 0 ? _block_rowids[0] : 0,
            nrows_read > 0 ? _block_rowids[nrows_read - 1] : 0);
    for (auto cid : read_ordinals) {
        auto& column = _current_columns[cid];
        VLOG_DEBUG << fmt::format("Reading column {}, col_name {}", cid,
                                  _schema->column(cid)->name());
        if (!_virtual_column_exprs.contains(cid)) {
            if (_no_need_read_key_data(cid, column, nrows_read)) {
                VLOG_DEBUG << fmt::format("Column {} no need to read.", cid);
                continue;
            }
            if (_prune_column(cid, column, nrows_read)) {
                VLOG_DEBUG << fmt::format("Column {} is pruned. No need to read data.", cid);
                continue;
            }
            DBUG_EXECUTE_IF("segment_iterator._read_columns_by_index", {
                auto col_name = _schema->column(cid)->name();
                auto debug_col_name =
                        DebugPoints::instance()->get_debug_param_or_default<std::string>(
                                "segment_iterator._read_columns_by_index", "column_name", "");
                if (debug_col_name.empty() && col_name != "__DORIS_DELETE_SIGN__") {
                    return Status::Error<ErrorCode::INTERNAL_ERROR>(
                            "does not need to read data, {}", col_name);
                }
                if (debug_col_name.find(col_name) != std::string::npos) {
                    return Status::Error<ErrorCode::INTERNAL_ERROR>(
                            "does not need to read data, {}", col_name);
                }
            })
        }

        auto* column_iter = _column_iterators[cid].get();
        ScopedColumnIteratorReadPhase scoped_read_phase {
                column_iter, _has_lazy_pruned_children(cid) ? ColumnIterator::ReadPhase::PREDICATE
                                                            : ColumnIterator::ReadPhase::NORMAL};

        if (is_continuous) {
            size_t rows_read = nrows_read;
            _opts.stats->predicate_column_read_seek_num += 1;
            if (_opts.runtime_state && _opts.runtime_state->enable_profile()) {
                SCOPED_RAW_TIMER(&_opts.stats->predicate_column_read_seek_ns);
                RETURN_IF_ERROR(column_iter->seek_to_ordinal(_block_rowids[0]));
            } else {
                RETURN_IF_ERROR(column_iter->seek_to_ordinal(_block_rowids[0]));
            }
            RETURN_IF_ERROR(column_iter->next_batch(&rows_read, column));
            if (rows_read != nrows_read) {
                return Status::Error<ErrorCode::INTERNAL_ERROR>("nrows({}) != rows_read({})",
                                                                nrows_read, rows_read);
            }
        } else {
            const uint32_t batch_size = _range_iter->get_batch_size();
            uint32_t processed = 0;
            while (processed < nrows_read) {
                uint32_t current_batch_size = std::min(batch_size, nrows_read - processed);
                bool batch_continuous = (current_batch_size > 1) &&
                                        (_block_rowids[processed + current_batch_size - 1] -
                                                 _block_rowids[processed] ==
                                         current_batch_size - 1);

                if (batch_continuous) {
                    size_t rows_read = current_batch_size;
                    _opts.stats->predicate_column_read_seek_num += 1;
                    if (_opts.runtime_state && _opts.runtime_state->enable_profile()) {
                        SCOPED_RAW_TIMER(&_opts.stats->predicate_column_read_seek_ns);
                        RETURN_IF_ERROR(column_iter->seek_to_ordinal(_block_rowids[processed]));
                    } else {
                        RETURN_IF_ERROR(column_iter->seek_to_ordinal(_block_rowids[processed]));
                    }
                    RETURN_IF_ERROR(column_iter->next_batch(&rows_read, column));
                    if (rows_read != current_batch_size) {
                        return Status::Error<ErrorCode::INTERNAL_ERROR>(
                                "batch nrows({}) != rows_read({})", current_batch_size, rows_read);
                    }
                } else {
                    RETURN_IF_ERROR(column_iter->read_by_rowids(&_block_rowids[processed],
                                                                current_batch_size, column));
                }
                processed += current_batch_size;
            }
        }
    }

    return Status::OK();
}

uint16_t SegmentIterator::_evaluate_vectorization_predicate(uint16_t* sel_rowid_idx,
                                                            uint16_t selected_size) {
    SCOPED_RAW_TIMER(&_opts.stats->vec_cond_ns);
    bool all_pred_always_true = true;
    for (const auto& pred : _pre_eval_block_predicate) {
        if (!pred->always_true()) {
            all_pred_always_true = false;
        } else {
            pred->update_filter_info(0, 0, selected_size);
        }
    }

    const uint16_t original_size = selected_size;
    //If all predicates are always_true, then return directly.
    if (all_pred_always_true || !_is_need_vec_eval) {
        for (uint16_t i = 0; i < original_size; ++i) {
            sel_rowid_idx[i] = i;
        }
        // All preds are always_true, so return immediately and update the profile statistics here.
        _opts.stats->vec_cond_input_rows += original_size;
        return original_size;
    }

    _ret_flags.resize(original_size);
    DCHECK(!_pre_eval_block_predicate.empty());
    bool is_first = true;
    for (auto& pred : _pre_eval_block_predicate) {
        if (pred->always_true()) {
            continue;
        }
        auto column_id = pred->column_id();
        auto& column = _current_columns[column_id];
        if (is_first) {
            pred->evaluate_vec(*column, original_size, (bool*)_ret_flags.data());
            is_first = false;
        } else {
            pred->evaluate_and_vec(*column, original_size, (bool*)_ret_flags.data());
        }
    }

    uint16_t new_size = 0;

    uint16_t sel_pos = 0;
    const uint16_t sel_end = sel_pos + selected_size;
    static constexpr size_t SIMD_BYTES = simd::bits_mask_length();
    const uint16_t sel_end_simd = sel_pos + selected_size / SIMD_BYTES * SIMD_BYTES;

    while (sel_pos < sel_end_simd) {
        auto mask = simd::bytes_mask_to_bits_mask(_ret_flags.data() + sel_pos);
        if (0 == mask) {
            //pass
        } else if (simd::bits_mask_all() == mask) {
            for (uint16_t i = 0; i < SIMD_BYTES; i++) {
                sel_rowid_idx[new_size++] = sel_pos + i;
            }
        } else {
#if defined(__x86_64__)
            // Sparse masks need fewer stores with the original bit iteration.
            if (__builtin_popcount(mask) > 2) {
                // Fixed-width stores fit: new_size <= sel_pos and a complete SIMD block remains.
                new_size += simd::append_selected_indices(mask, sel_pos, sel_rowid_idx + new_size);
            } else
#endif
            {
                simd::iterate_through_bits_mask(
                        [&](const int bit_pos) {
                            sel_rowid_idx[new_size++] = sel_pos + static_cast<uint16_t>(bit_pos);
                        },
                        mask);
            }
        }
        sel_pos += SIMD_BYTES;
    }

    for (; sel_pos < sel_end; sel_pos++) {
        if (_ret_flags[sel_pos]) {
            sel_rowid_idx[new_size++] = sel_pos;
        }
    }

    _opts.stats->vec_cond_input_rows += original_size;
    _opts.stats->rows_vec_cond_filtered += original_size - new_size;
    return new_size;
}

uint16_t SegmentIterator::_evaluate_short_circuit_predicate(uint16_t* vec_sel_rowid_idx,
                                                            uint16_t selected_size) {
    SCOPED_RAW_TIMER(&_opts.stats->short_cond_ns);
    if (!_is_need_short_eval) {
        return selected_size;
    }

    uint16_t original_size = selected_size;
    for (auto predicate : _short_cir_eval_predicate) {
        auto column_id = predicate->column_id();
        auto& short_cir_column = _current_columns[column_id];
        selected_size = predicate->evaluate(*short_cir_column, vec_sel_rowid_idx, selected_size);
    }

    _opts.stats->short_circuit_cond_input_rows += original_size;
    _opts.stats->rows_short_circuit_cond_filtered += original_size - selected_size;
    return selected_size;
}

uint16_t SegmentIterator::_evaluate_delete_condition(uint16_t* sel_rowid_idx,
                                                     uint16_t selected_size) {
    SCOPED_RAW_TIMER(&_opts.stats->short_cond_ns);
    uint16_t original_size = selected_size;
    selected_size = _opts.delete_condition_predicates->evaluate(_current_columns, sel_rowid_idx,
                                                                selected_size);
    _opts.stats->rows_vec_del_cond_filtered += original_size - selected_size;
    return selected_size;
}

// Evaluate the deferred short-circuit predicates against the dense, batch-local columns
// produced by the second rowid-based read. Unlike the sparse path, which indexes columns
// by the original row positions, these columns use local positions, so the caller passes
// an identity selector and maps the survivors back afterwards.
uint16_t SegmentIterator::_evaluate_dense_short_circuit_predicate(uint16_t* sel_rowid_idx,
                                                                  uint16_t selected_size) {
    SCOPED_RAW_TIMER(&_opts.stats->short_cond_ns);
    uint16_t original_size = selected_size;
    // Runtime-filter sampling is handled by the first-read predicates.
    for (const auto& predicate : _dense_short_circuit_predicates) {
        if (selected_size == 0) {
            break;
        }
        auto column_id = predicate->column_id();
        auto& short_cir_column = _current_columns[column_id];
        selected_size = predicate->evaluate(*short_cir_column, sel_rowid_idx, selected_size);
    }
    _opts.stats->rows_short_circuit_cond_filtered += original_size - selected_size;
    return selected_size;
}

static void shrink_materialized_block_columns(Block* block, size_t rows) {
    for (auto& entry : *block) {
        if (entry.column && entry.column->size() > rows) {
            entry.column = entry.column->shrink(rows);
        }
    }
}

static void slice_materialized_block_columns(Block* block, size_t offset, size_t rows,
                                             size_t original_rows) {
    for (auto& entry : *block) {
        if (!entry.column || entry.column->size() == 0) {
            continue;
        }
        DORIS_CHECK(entry.column->size() == original_rows);
        entry.column = entry.column->cut(offset, rows);
    }
}

Status SegmentIterator::_apply_read_limit_to_selected_rows(Block* block, uint16_t& selected_size) {
    if (_opts.read_limit == 0) {
        return Status::OK();
    }
    DORIS_CHECK(_rows_returned <= _opts.read_limit);
    size_t remaining = _opts.read_limit - _rows_returned;
    if (remaining == 0) {
        selected_size = 0;
        shrink_materialized_block_columns(block, 0);
        return Status::OK();
    }
    if (selected_size > remaining) {
        if (_opts.read_orderby_key_reverse) {
            const auto original_size = selected_size;
            const auto offset = original_size - remaining;
            for (size_t i = 0; i < remaining; ++i) {
                _sel_rowid_idx[i] = _sel_rowid_idx[offset + i];
            }
            selected_size = cast_set<uint16_t>(remaining);
            slice_materialized_block_columns(block, offset, remaining, original_size);
            return Status::OK();
        }
        selected_size = cast_set<uint16_t>(remaining);
        shrink_materialized_block_columns(block, selected_size);
    }
    return Status::OK();
}

Status SegmentIterator::_read_columns_by_rowids(const std::vector<ColumnId>& read_ordinals,
                                                std::vector<rowid_t>& rowid_vector,
                                                uint16_t* sel_rowid_idx, size_t select_size,
                                                MutableColumns* mutable_columns,
                                                bool init_condition_cache, bool read_for_predicate,
                                                bool track_deferred_predicate_seeks) {
    SCOPED_RAW_TIMER(&_opts.stats->lazy_read_ns);
    std::vector<rowid_t> rowids(select_size);

    if (init_condition_cache) {
        DCHECK(_condition_cache);
        auto& condition_cache = *_condition_cache;
        for (size_t i = 0; i < select_size; ++i) {
            rowids[i] = rowid_vector[sel_rowid_idx[i]];
            condition_cache[rowids[i] / SegmentIterator::CONDITION_CACHE_OFFSET] = true;
        }
    } else {
        for (size_t i = 0; i < select_size; ++i) {
            rowids[i] = rowid_vector[sel_rowid_idx[i]];
        }
    }

    // A contiguous run can use seek + next_batch on readers that support it.
    // This avoids the per-page seeks of scalar read_by_rowids.
    const bool rowids_continuous =
            (select_size > 1) && (rowids[select_size - 1] - rowids[0] == select_size - 1);

    for (auto cid : read_ordinals) {
        auto& colunm = (*mutable_columns)[cid];
        if (_no_need_read_key_data(cid, colunm, select_size)) {
            continue;
        }
        if (_prune_column(cid, colunm, select_size)) {
            continue;
        }

        DBUG_EXECUTE_IF("segment_iterator._read_columns_by_index", {
            auto debug_col_name = DebugPoints::instance()->get_debug_param_or_default<std::string>(
                    "segment_iterator._read_columns_by_index", "column_name", "");
            if (debug_col_name.empty()) {
                return Status::Error<ErrorCode::INTERNAL_ERROR>("does not need to read data");
            }
            auto col_name = _schema->column(cid)->name();
            if (debug_col_name.find(col_name) != std::string::npos) {
                return Status::Error<ErrorCode::INTERNAL_ERROR>("does not need to read data, {}",
                                                                debug_col_name);
            }
        })

        if (_current_columns[cid].get() == nullptr) {
            return Status::InternalError(
                    "SegmentIterator met invalid current column, schema size {}, ordinal {}",
                    _current_columns.size(), cid);
        }

        auto* column_iter = _column_iterators[cid].get();
        ScopedColumnIteratorReadPhase scoped_read_phase {
                column_iter, read_for_predicate && _has_lazy_pruned_children(cid)
                                     ? ColumnIterator::ReadPhase::PREDICATE
                                     : ColumnIterator::ReadPhase::NORMAL};

        // Collection readers and their Variant wrappers can skip empty child ranges in
        // read_by_rowids. Let the physical reader opt in to replacing that read.
        if (rowids_continuous && !_has_lazy_pruned_children(cid) &&
            column_iter->supports_sequential_read_for_rowids()) {
            size_t rows_read = select_size;
            _opts.stats->block_lazy_read_seek_num += 1;
            if (_opts.runtime_state && _opts.runtime_state->enable_profile()) {
                SCOPED_RAW_TIMER(&_opts.stats->block_lazy_read_seek_ns);
                RETURN_IF_ERROR(column_iter->seek_to_ordinal(rowids[0]));
            } else {
                RETURN_IF_ERROR(column_iter->seek_to_ordinal(rowids[0]));
            }
            RETURN_IF_ERROR(column_iter->next_batch(&rows_read, _current_columns[cid]));
            if (rows_read != select_size) {
                return Status::Error<ErrorCode::INTERNAL_ERROR>("nrows({}) != rows_read({})",
                                                                select_size, rows_read);
            }
        } else if (track_deferred_predicate_seeks) {
            const auto seek_stats = _opts.runtime_state && _opts.runtime_state->enable_profile()
                                            ? ColumnIterator::RowidSeekStats::COUNT_AND_TIME
                                            : ColumnIterator::RowidSeekStats::COUNT;
            RETURN_IF_ERROR(column_iter->read_by_rowids_with_seek_stats(
                    rowids.data(), select_size, _current_columns[cid], seek_stats));
        } else {
            RETURN_IF_ERROR(
                    column_iter->read_by_rowids(rowids.data(), select_size, _current_columns[cid]));
        }
    }

    return Status::OK();
}

Status SegmentIterator::_read_lazy_pruned_columns(Block* block) {
    if (_lazy_pruned_ordinals.empty()) {
        return Status::OK();
    }

    SCOPED_RAW_TIMER(&_opts.stats->lazy_read_pruned_ns);
    DorisVector<rowid_t> rowids(_selected_size);
    for (size_t i = 0; i < _selected_size; ++i) {
        rowids[i] = _block_rowids[_sel_rowid_idx[i]];
    }

    for (auto cid : _lazy_pruned_ordinals) {
        DCHECK_LT(cid, _schema->num_block_columns());
        auto column = IColumn::mutate(std::move(block->get_by_position(cid).column));
        auto* column_iter = _column_iterators[cid].get();
        ScopedColumnIteratorReadPhase scoped_read_phase {column_iter,
                                                         ColumnIterator::ReadPhase::LAZY};
        if (_selected_size > 0) {
            RETURN_IF_ERROR(column_iter->read_by_rowids(rowids.data(), _selected_size, column));
        }
        column_iter->finalize_lazy_phase(column);
        block->get_by_position(cid).column = std::move(column);
    }
    return Status::OK();
}

Status SegmentIterator::next_batch(Block* block) {
    // Replace virtual columns with ColumnNothing at the begining of each next_batch call.
    _init_virtual_columns(block);
    auto status = [&]() {
        RETURN_IF_CATCH_EXCEPTION({
            // Adaptive batch size: predict how many rows this batch should read.
            if (_block_size_predictor) {
                auto predicted = static_cast<uint32_t>(_block_size_predictor->predict_next_rows());
                _opts.block_row_max = std::min(predicted, _initial_block_row_max);
                _opts.stats->adaptive_batch_size_predict_min_rows =
                        std::min(_opts.stats->adaptive_batch_size_predict_min_rows,
                                 static_cast<int64_t>(predicted));
                _opts.stats->adaptive_batch_size_predict_max_rows =
                        std::max(_opts.stats->adaptive_batch_size_predict_max_rows,
                                 static_cast<int64_t>(predicted));
            } else {
                // No predictor — record the fixed batch size using min/max so we don't
                // clobber values already accumulated by other segment iterators that
                // share the same OlapReaderStatistics.
                _opts.stats->adaptive_batch_size_predict_min_rows =
                        std::min(_opts.stats->adaptive_batch_size_predict_min_rows,
                                 static_cast<int64_t>(_opts.block_row_max));
                _opts.stats->adaptive_batch_size_predict_max_rows =
                        std::max(_opts.stats->adaptive_batch_size_predict_max_rows,
                                 static_cast<int64_t>(_opts.block_row_max));
            }

            auto res = _next_batch_internal(block);

            if (res.is<END_OF_FILE>()) {
                // Since we have a type check at the caller.
                // So a replacement of nothing column with real column is needed.
                for (const auto& [cid, expr_ctx] : _virtual_column_exprs) {
                    DCHECK_LT(cid, _schema->num_block_columns());
                    auto type = expr_ctx->root()->data_type();
                    block->replace_by_position(cid, type->create_column());
                }

                if (_opts.condition_cache_digest && !_find_condition_cache &&
                    !(_opts.read_limit > 0 && _rows_returned >= _opts.read_limit)) {
                    auto* condition_cache = ConditionCache::instance();
                    ConditionCache::CacheKey cache_key(_opts.rowset_id, _segment->id(),
                                                       _opts.condition_cache_digest);
                    VLOG_DEBUG << "Condition cache insert, query id: "
                               << print_id(_opts.runtime_state->query_id())
                               << ", rowset id: " << _opts.rowset_id.to_string()
                               << ", segment id: " << _segment->id()
                               << ", cache digest: " << _opts.condition_cache_digest;
                    condition_cache->insert(cache_key, std::move(_condition_cache));
                }
                return res;
            }

            RETURN_IF_ERROR(res);
            // reverse block row order if read_orderby_key_reverse is true for key topn
            // it should be processed for all success _next_batch_internal
            if (_opts.read_orderby_key_reverse) {
                size_t num_rows = block->rows();
                if (num_rows == 0) {
                    return Status::OK();
                }
                size_t num_columns = block->columns();
                IColumn::Permutation permutation;
                for (size_t i = 0; i < num_rows; ++i) permutation.emplace_back(num_rows - 1 - i);

                for (size_t i = 0; i < num_columns; ++i)
                    block->get_by_position(i).column =
                            block->get_by_position(i).column->permute(permutation, num_rows);
            }

            RETURN_IF_ERROR(block->check_type_and_column());

            // Adaptive batch size: update EWMA estimate from the completed batch.
            // block->bytes() is accurate here: predicates have been applied and non-predicate
            // columns have been filled for surviving rows by _next_batch_internal.
            if (_block_size_predictor && block->rows() > 0) {
                _block_size_predictor->update(*block);
            }

            return Status::OK();
        });
    }();

    // if rows read by batch is 0, will return end of file, we should not remove segment cache in this situation.
    if (!status.ok() && !status.is<END_OF_FILE>()) {
        _segment->update_healthy_status(status);
    }
    return status;
}

Status SegmentIterator::_convert_column_to_expected_type(ColumnId column_id) {
    if (!_current_columns[column_id] || _column_states[column_id].has_predicate()) {
        return Status::OK();
    }
    const TabletColumn* column_desc = _schema->column(column_id);
    const auto& expected_type = _schema->data_type(column_id);
    const auto& file_column_type = _storage_name_and_type[column_id].second;
    if (!file_column_type->equals(*expected_type)) {
        ColumnPtr expected;
        // Casting a typed VARIANT to its scalar type can return the input's nullable leaf.
        // Release the input before mutate() so only leaves still shared elsewhere are copied.
        RETURN_IF_ERROR(variant_util::cast_column(
                {std::move(_current_columns[column_id]), file_column_type, ""}, expected_type,
                &expected));
        _current_columns[column_id] = IColumn::mutate(std::move(expected));
        VLOG_DEBUG << fmt::format("Convert {} from materialization type {} to {}, num_rows {}",
                                  column_desc->path_info_ptr() == nullptr
                                          ? ""
                                          : column_desc->path_info_ptr()->get_path(),
                                  file_column_type->get_name(), expected_type->get_name(),
                                  _current_columns[column_id]->size());
    }
    return Status::OK();
}

Status SegmentIterator::_convert_to_expected_type(const std::vector<ColumnId>& ordinals) {
    for (ColumnId ordinal : ordinals) {
        RETURN_IF_ERROR(_convert_column_to_expected_type(ordinal));
    }
    return Status::OK();
}

Status SegmentIterator::copy_column_data_by_selector(IColumn* input_col_ptr,
                                                     MutableColumnPtr& output_col,
                                                     uint16_t* sel_rowid_idx, uint16_t select_size,
                                                     size_t batch_size) {
    if (is_column_nullable(*output_col) != is_column_nullable(*input_col_ptr)) {
        LOG(WARNING) << "nullable mismatch for output_column: " << output_col->dump_structure()
                     << " input_column: " << input_col_ptr->dump_structure()
                     << " select_size: " << select_size;
        return Status::RuntimeError("copy_column_data_by_selector nullable mismatch");
    }
    output_col->reserve(select_size);
    return input_col_ptr->filter_by_selector(sel_rowid_idx, select_size, output_col.get());
}

Status SegmentIterator::_next_batch_internal(Block* block) {
    SCOPED_CONCURRENCY_COUNT(ConcurrencyStatsManager::instance().segment_iterator_next_batch);

    bool is_mem_reuse = block->mem_reuse();
    DCHECK(is_mem_reuse);

    RETURN_IF_ERROR(_lazy_init(block));
    RETURN_IF_ERROR(_update_topn_runtime_filter_ranges());

    SCOPED_RAW_TIMER(&_opts.stats->block_load_ns);

    // G03: a count-fastpath scan emits the remaining count as default rows in
    // statistics-sized batches; the row-bitmap iterator and the per-rowid
    // machinery below are never touched. Engaged only when read_limit == 0,
    // so the limit check below stays unreachable for shortcut scans.
    if (_count_emit_shortcut) {
        return _emit_count_shortcut_batch(block);
    }

    if (_opts.read_limit > 0 && _rows_returned >= _opts.read_limit) {
        return _process_eof(block);
    }

    // If the row bitmap size is smaller than nrows_read_limit, there's no need to reserve that many column rows.
    uint32_t nrows_read_limit =
            std::min(cast_set<uint32_t>(_row_bitmap_cardinality), _opts.block_row_max);
    if (_can_opt_limit_reads()) {
        // No SegmentIterator-side conjunct remains to be evaluated, so LIMIT is equivalent before
        // and after filtering. Cap the first read directly; this is the no-conjunct fast path that
        // avoids reading rows past the pushed-down local LIMIT.
        size_t cap = (_opts.read_limit > _rows_returned) ? (_opts.read_limit - _rows_returned) : 0;
        if (cap < nrows_read_limit) {
            nrows_read_limit = static_cast<uint32_t>(cap);
        }
    }
    DBUG_EXECUTE_IF("segment_iterator.topn_opt_1", {
        if (nrows_read_limit != 1) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>(
                    "topn opt 1 execute failed: nrows_read_limit={}, "
                    "_opts.read_limit={}",
                    nrows_read_limit, _opts.read_limit);
        }
    })

    RETURN_IF_ERROR(_init_current_block(block, _current_columns, nrows_read_limit));

    const bool need_predicate_eval = _is_need_vec_eval || _is_need_short_eval;
    const auto& initial_read_ordinals =
            need_predicate_eval ? _predicate_ordinals
                                : (_is_need_expr_eval ? _common_expr_ordinals : _output_ordinals);

    _selected_size = 0;
    RETURN_IF_ERROR(
            _read_columns_by_index(initial_read_ordinals, nrows_read_limit, _selected_size));

    _opts.stats->blocks_load += 1;
    _opts.stats->raw_rows_read += _selected_size;
    _topn_rows_read += _selected_size;

    if (_selected_size == 0) {
        return _process_eof(block);
    }

    if (_is_need_vec_eval || _is_need_short_eval || _is_need_expr_eval) {
        _sel_rowid_idx.resize(_selected_size);

        if (need_predicate_eval) {
            _convert_dict_code_for_predicate_if_necessary(_pre_eval_block_predicate);
            _convert_dict_code_for_predicate_if_necessary(_short_cir_eval_predicate);
            {
                std::set<std::shared_ptr<const ColumnPredicate>> delete_predicates;
                _opts.delete_condition_predicates->get_all_column_predicate(delete_predicates);
                for (const auto& predicate : delete_predicates) {
                    _convert_dict_code_for_predicate_if_necessary_impl(*predicate);
                }
            }

            // step 1: evaluate vectorization predicate
            _selected_size =
                    _evaluate_vectorization_predicate(_sel_rowid_idx.data(), _selected_size);

            _selected_size =
                    _evaluate_short_circuit_predicate(_sel_rowid_idx.data(), _selected_size);

            if (_selected_size > 0 && !_short_circuit_ordinals.empty()) {
                // Read the deferred short-circuit-only columns for the surviving rowids.
                // These columns were skipped in the first read, so the predicates below run
                // on dense, batch-local columns instead of the batch-indexed first read.
                RETURN_IF_ERROR(_read_columns_by_rowids(_short_circuit_ordinals, _block_rowids,
                                                        _sel_rowid_idx.data(), _selected_size,
                                                        &_current_columns, false, true,
                                                        /*track_deferred_predicate_seeks=*/true));
            }

            if (_selected_size > 0 && !_dense_short_circuit_predicates.empty()) {
                _convert_dict_code_for_predicate_if_necessary(_dense_short_circuit_predicates);
                // Evaluate with an identity selector over the dense columns. Map survivors
                // back to the original batch positions for expressions, output and LIMIT.
                _short_circuit_sel_idx.resize(_selected_size);
                for (uint16_t i = 0; i < _selected_size; ++i) {
                    _short_circuit_sel_idx[i] = i;
                }
                const uint16_t dense_selected = _evaluate_dense_short_circuit_predicate(
                        _short_circuit_sel_idx.data(), _selected_size);
                for (uint16_t i = 0; i < dense_selected; ++i) {
                    _sel_rowid_idx[i] = _sel_rowid_idx[_short_circuit_sel_idx[i]];
                }
                _selected_size = dense_selected;
            }

            // step 3: evaluate delete condition after every short-circuit predicate has
            // shrunken the selector, so a highly selective deferred predicate reduces the
            // rows the delete condition has to inspect.
            const uint16_t size_before_delete = _selected_size;
            const bool preserve_positions =
                    size_before_delete > 0 && !_short_circuit_ordinals.empty() &&
                    _opts.delete_condition_predicates->num_of_column_predicate() > 0;
            if (preserve_positions) {
                _pre_delete_sel_rowid_idx.assign(_sel_rowid_idx.begin(),
                                                 _sel_rowid_idx.begin() + size_before_delete);
            }
            _selected_size = _evaluate_delete_condition(_sel_rowid_idx.data(), _selected_size);
            // DELETE keeps a stable subsequence of the original selector. If every row survives,
            // the two selectors are still aligned. Otherwise compact the dense selector too.
            if (preserve_positions && _selected_size < size_before_delete) {
                size_t snapshot_pos = 0;
                for (uint16_t i = 0; i < _selected_size; ++i) {
                    while (_pre_delete_sel_rowid_idx[snapshot_pos] != _sel_rowid_idx[i]) {
                        ++snapshot_pos;
                    }
                    _short_circuit_sel_idx[i] = _short_circuit_sel_idx[snapshot_pos];
                    ++snapshot_pos;
                }
            }

            VLOG_DEBUG << fmt::format("After evaluate predicates, selected size: {} ",
                                      _selected_size);
            if (_selected_size > 0) {
                // step 3.1: output short circuit and predicate column
                RETURN_IF_ERROR(_output_column_by_sel_idx(block, _predicate_ordinals,
                                                          _sel_rowid_idx.data(), _selected_size));
                RETURN_IF_ERROR(_output_column_by_sel_idx(block, _short_circuit_ordinals,
                                                          _short_circuit_sel_idx.data(),
                                                          _selected_size));

                // step 3.2: read remaining expr column and evaluate it.
                if (_is_need_expr_eval) {
                    // The predicate column contains the remaining expr column, no need second read.
                    if (!_common_expr_ordinals.empty()) {
                        SCOPED_RAW_TIMER(&_opts.stats->non_predicate_read_ns);
                        RETURN_IF_ERROR(_read_columns_by_rowids(
                                _common_expr_ordinals, _block_rowids, _sel_rowid_idx.data(),
                                _selected_size, &_current_columns, false, true));
                        RETURN_IF_ERROR(_process_columns(_common_expr_ordinals, block));
                    }

                    RETURN_IF_ERROR(
                            _process_common_expr(_sel_rowid_idx.data(), _selected_size, block));
                }
            } else {
                _fill_column_nothing();
                if (_is_need_expr_eval) {
                    RETURN_IF_ERROR(_process_columns(_common_expr_ordinals, block));
                }
            }
        } else if (_is_need_expr_eval) {
            RETURN_IF_ERROR(_process_columns(_common_expr_ordinals, block));
            // first read all rows are insert block, initialize sel_rowid_idx to all rows.
            for (uint16_t i = 0; i < _selected_size; ++i) {
                _sel_rowid_idx[i] = i;
            }
            RETURN_IF_ERROR(_process_common_expr(_sel_rowid_idx.data(), _selected_size, block));
        }

        RETURN_IF_ERROR(_apply_read_limit_to_selected_rows(block, _selected_size));

        // step4: read deferred output columns
        if (_selected_size > 0) {
            if (!_output_ordinals.empty()) {
                RETURN_IF_ERROR(_read_columns_by_rowids(
                        _output_ordinals, _block_rowids, _sel_rowid_idx.data(), _selected_size,
                        &_current_columns, _opts.condition_cache_digest && !_find_condition_cache,
                        false));
            } else {
                if (_opts.condition_cache_digest && !_find_condition_cache) {
                    auto& condition_cache = *_condition_cache;
                    for (size_t i = 0; i < _selected_size; ++i) {
                        auto rowid = _block_rowids[_sel_rowid_idx[i]];
                        condition_cache[rowid / SegmentIterator::CONDITION_CACHE_OFFSET] = true;
                    }
                }
            }
        }

        RETURN_IF_ERROR(_read_lazy_pruned_columns(block));
    }

    // step5: output columns
    RETURN_IF_ERROR(_output_columns_to_block(block));
    // Convert inverted index bitmaps to result columns for virtual column exprs
    // (e.g., MATCH projections). This must run before _materialization_of_virtual_column
    // so that fast_execute() can find the pre-computed result columns.
    if (!_virtual_column_exprs.empty()) {
        bool use_sel = _is_need_vec_eval || _is_need_short_eval || _is_need_expr_eval;
        uint16_t* sel_rowid_idx = use_sel ? _sel_rowid_idx.data() : nullptr;
        VExprContextSPtrs vir_ctxs;
        vir_ctxs.reserve(_virtual_column_exprs.size());
        for (auto& [cid, ctx] : _virtual_column_exprs) {
            vir_ctxs.push_back(ctx);
        }
        _output_index_result_column(vir_ctxs, sel_rowid_idx, _selected_size);
    }
    RETURN_IF_ERROR(_materialization_of_virtual_column(block));
    if (_opts.read_limit > 0) {
        _rows_returned += block->rows();
    }
    return _check_output_block(block);
}

Status SegmentIterator::_process_columns(const std::vector<ColumnId>& ordinals, Block* block) {
    RETURN_IF_ERROR(_convert_to_expected_type(ordinals));
    for (auto cid : ordinals) {
        DCHECK_LT(cid, _schema->num_block_columns());
        block->replace_by_position(cid, std::move(_current_columns[cid]));
    }
    return Status::OK();
}

void SegmentIterator::_fill_column_nothing() {
    // If column predicates filter out all rows, each virtual column in
    // _current_columns remains a ColumnNothing because its iterator is not read.
    // _init_current_block initializes virtual columns as ColumnNothing. When
    // select_size == 0, VirtualColumnIterator is not called, so they stay so.
    for (const auto& [cid, expr_ctx] : _virtual_column_exprs) {
        [[maybe_unused]] const auto* nothing_col =
                assert_cast<const ColumnNothing*>(_current_columns[cid].get());
        _current_columns[cid] = expr_ctx->root()->data_type()->create_column();
    }
}

Status SegmentIterator::_check_output_block(Block* block) {
#ifndef NDEBUG
    size_t rows = block->rows();
    size_t idx = 0;
    for (const auto& entry : *block) {
        if (!entry.column) {
            return Status::InternalError(
                    "Column in idx {} is null, block columns {}, normal_columns {}, "
                    "virtual_columns {}",
                    idx, block->columns(), _schema->num_block_columns(),
                    _virtual_column_exprs.size());
        } else if (check_and_get_column<ColumnNothing>(entry.column.get())) {
            if (rows > 0) {
                std::vector<ColumnId> virtual_column_ordinals;
                for (const auto& pair : _virtual_column_exprs) {
                    virtual_column_ordinals.push_back(pair.first);
                }
                return Status::InternalError(
                        "Column in idx {} is nothing, block columns {}, normal_columns {}, "
                        "virtual_column_ordinals [{}]",
                        idx, block->columns(), _schema->num_block_columns(),
                        fmt::join(virtual_column_ordinals, ","));
            }
        } else if (entry.column->size() != rows) {
            return Status::InternalError(
                    "Unmatched size {}, expected {}, column: {}, type: {}, idx_in_block: {}, "
                    "block: {}",
                    entry.column->size(), rows, entry.column->get_name(), entry.type->get_name(),
                    idx, block->dump_structure());
        }
        idx++;
    }
#endif
    return Status::OK();
}

Status SegmentIterator::_process_eof(Block* block) {
    DCHECK_EQ(block->columns(), _schema->num_block_columns());
    // Convert all current Block columns to the exact read-schema types.
    for (ColumnId column_id = 0; column_id < _schema->num_block_columns(); ++column_id) {
        RETURN_IF_ERROR(_convert_column_to_expected_type(column_id));
    }
    for (size_t i = 0; i < block->columns(); i++) {
        if (!_column_states[i].has_predicate()) {
            block->replace_by_position(i, std::move(_current_columns[i]));
        }
    }
    block->clear_column_data();
    // clear and release iterators memory footprint in advance
    _column_iterators.clear();
    _index_iterators.clear();
    return Status::EndOfFile("no more data in segment");
}

Status SegmentIterator::_process_common_expr(uint16_t* sel_rowid_idx, uint16_t& selected_size,
                                             Block* block) {
    VLOG_DEBUG << fmt::format("Execute common expr. block rows {}, selected size {}", block->rows(),
                              _selected_size);

    RETURN_IF_ERROR(_execute_common_expr(sel_rowid_idx, selected_size, block));

    VLOG_DEBUG << fmt::format("Execute common expr end. block rows {}, selected size {}",
                              block->rows(), _selected_size);
    return Status::OK();
}

Status SegmentIterator::_execute_common_expr(uint16_t* sel_rowid_idx, uint16_t& selected_size,
                                             Block* block) {
    SCOPED_RAW_TIMER(&_opts.stats->expr_filter_ns);
    DCHECK(!_common_expr_ctxs_push_down.empty());
    _output_index_result_column(_common_expr_ctxs_push_down, sel_rowid_idx, selected_size);

    uint16_t original_size = selected_size;
    _opts.stats->expr_cond_input_rows += original_size;

    // Some output columns may stay empty until after common expr filtering. Use the
    // selected row count instead of Block::rows(), which is derived from the first column.
    IColumn::Filter filter(selected_size, 1);
    bool can_filter_all = false;
    auto* __restrict filter_data = filter.data();
    std::optional<ScanBatchVirtualColumns> virtual_columns;
    if (!_virtual_column_exprs.empty() && !_score_runtime && !_ann_topn_runtime) {
        virtual_columns.emplace(block, selected_size);
    }
    for (const auto& expr_ctx : _common_expr_ctxs_push_down) {
        std::optional<ScanBatchVirtualColumns::Scope> scope;
        if (virtual_columns) {
            scope.emplace(*expr_ctx, *virtual_columns);
        }
        RETURN_IF_ERROR(expr_ctx->execute_filter(block, filter_data, selected_size, false,
                                                 &can_filter_all));
        if (can_filter_all) {
            break;
        }
    }

    // The block already holds the predicate, short-circuit and common-expr columns, so an
    // expression filter must shrink all of them, not just the common-expr ones.
    std::vector<uint32_t> materialized_block_ordinals;
    materialized_block_ordinals.reserve(
            _predicate_ordinals.size() + _short_circuit_ordinals.size() +
            _common_expr_ordinals.size() + _virtual_column_exprs.size());
    for (auto ordinal : _predicate_ordinals) {
        if (ordinal < _schema->num_block_columns()) {
            materialized_block_ordinals.push_back(ordinal);
        }
    }
    materialized_block_ordinals.insert(materialized_block_ordinals.end(),
                                       _short_circuit_ordinals.begin(),
                                       _short_circuit_ordinals.end());
    materialized_block_ordinals.insert(materialized_block_ordinals.end(),
                                       _common_expr_ordinals.begin(), _common_expr_ordinals.end());
    selected_size = _evaluate_common_expr_filter(sel_rowid_idx, selected_size, filter);
    // Lazy reads can replace placeholder MAP keys or copy shared STRUCT fields.
    // A later read limit can also truncate the selected rows.
    if (!_lazy_pruned_ordinals.empty() ||
        (_opts.read_limit != 0 && _rows_returned + selected_size > _opts.read_limit)) {
        virtual_columns.reset();
    }
    if (virtual_columns) {
        // Apply the same mask to cached results and their inputs before projection.
        virtual_columns->publish_columns(*block, materialized_block_ordinals);
    }
    RETURN_IF_CATCH_EXCEPTION(
            Block::filter_block_internal(block, materialized_block_ordinals, filter));
    _opts.stats->rows_expr_cond_filtered += original_size - selected_size;
    return Status::OK();
}

uint16_t SegmentIterator::_evaluate_common_expr_filter(uint16_t* sel_rowid_idx,
                                                       uint16_t selected_size,
                                                       const IColumn::Filter& filter) {
    size_t count = filter.size() - simd::count_zero_num((int8_t*)filter.data(), filter.size());
    if (count == 0) {
        return 0;
    } else {
        const UInt8* filt_pos = filter.data();

        uint16_t new_size = 0;
        uint32_t sel_pos = 0;
        const uint32_t sel_end = selected_size;
        static constexpr size_t SIMD_BYTES = simd::bits_mask_length();
        const uint32_t sel_end_simd = sel_pos + selected_size / SIMD_BYTES * SIMD_BYTES;

        while (sel_pos < sel_end_simd) {
            auto mask = simd::bytes_mask_to_bits_mask(filt_pos + sel_pos);
            if (0 == mask) {
                //pass
            } else if (simd::bits_mask_all() == mask) {
                for (uint32_t i = 0; i < SIMD_BYTES; i++) {
                    sel_rowid_idx[new_size++] = sel_rowid_idx[sel_pos + i];
                }
            } else {
                simd::iterate_through_bits_mask(
                        [&](const size_t bit_pos) {
                            sel_rowid_idx[new_size++] = sel_rowid_idx[sel_pos + bit_pos];
                        },
                        mask);
            }
            sel_pos += SIMD_BYTES;
        }

        for (; sel_pos < sel_end; sel_pos++) {
            if (filt_pos[sel_pos]) {
                sel_rowid_idx[new_size++] = sel_rowid_idx[sel_pos];
            }
        }
        return new_size;
    }
}

void SegmentIterator::_output_index_result_column(const VExprContextSPtrs& expr_ctxs,
                                                  uint16_t* sel_rowid_idx, uint16_t select_size) {
    SCOPED_RAW_TIMER(&_opts.stats->output_index_result_column_timer);
    if (select_size == 0) {
        return;
    }
    for (const auto& expr_ctx : expr_ctxs) {
        auto index_ctx = expr_ctx->get_index_context();
        if (index_ctx == nullptr) {
            continue;
        }
        for (auto& inverted_index_result_bitmap_for_expr : index_ctx->get_index_result_bitmap()) {
            const auto* expr = inverted_index_result_bitmap_for_expr.first;
            const auto& result_bitmap = inverted_index_result_bitmap_for_expr.second;
            const auto& index_result_bitmap = result_bitmap.get_data_bitmap();
            auto index_result_column = ColumnUInt8::create();
            ColumnUInt8::Container& vec_match_pred = index_result_column->get_data();
            vec_match_pred.resize(select_size);
            std::fill(vec_match_pred.begin(), vec_match_pred.end(), 0);

            const auto& null_bitmap = result_bitmap.get_null_bitmap();
            bool has_null_bitmap = null_bitmap != nullptr && !null_bitmap->isEmpty();
            bool expr_returns_nullable = expr->data_type()->is_nullable();

            ColumnUInt8::MutablePtr null_map_column = nullptr;
            ColumnUInt8::Container* null_map_data = nullptr;
            if (has_null_bitmap && expr_returns_nullable) {
                null_map_column = ColumnUInt8::create();
                auto& null_map_vec = null_map_column->get_data();
                null_map_vec.resize(select_size);
                std::fill(null_map_vec.begin(), null_map_vec.end(), 0);
                null_map_data = &null_map_column->get_data();
            }

            roaring::BulkContext bulk_context;
            for (uint32_t i = 0; i < select_size; i++) {
                auto rowid = sel_rowid_idx ? _block_rowids[sel_rowid_idx[i]] : _block_rowids[i];
                if (index_result_bitmap) {
                    vec_match_pred[i] = index_result_bitmap->containsBulk(bulk_context, rowid);
                }
                if (null_map_data != nullptr && null_bitmap->contains(rowid)) {
                    (*null_map_data)[i] = 1;
                    vec_match_pred[i] = 0;
                }
            }

            DCHECK(select_size == vec_match_pred.size());

            if (null_map_column) {
                index_ctx->set_index_result_column_for_expr(
                        expr, ColumnNullable::create(std::move(index_result_column),
                                                     std::move(null_map_column)));
            } else {
                index_ctx->set_index_result_column_for_expr(expr, std::move(index_result_column));
            }
        }
    }
}

// Dictionary codes are initially assigned in dictionary insertion order, so their numeric order
// does not necessarily match the order of the encoded values. For example, an initial dictionary
// {0: "zebra", 1: "apple", 2: "mango"} is sorted into {0: "apple", 1: "mango", 2: "zebra"},
// and row codes are remapped from {0, 2, 1} to {2, 1, 0}. Range predicates compare codes with <,
// <=, >, or >= and therefore require this conversion. IN/NOT IN predicates do not: they build a
// membership bitmap indexed by the existing dictionary codes. Bloom-filter predicates instead need
// hash values initialized for dictionary entries.
void SegmentIterator::_convert_dict_code_for_predicate_if_necessary(
        const std::vector<std::shared_ptr<ColumnPredicate>>& predicates) {
    for (const auto& predicate : predicates) {
        _convert_dict_code_for_predicate_if_necessary_impl(*predicate);
    }
}

void SegmentIterator::_convert_dict_code_for_predicate_if_necessary_impl(
        const ColumnPredicate& predicate) {
    auto& column = _current_columns[predicate.column_id()];
    auto* col_ptr = column.get();

    if (PredicateTypeTraits::is_range(predicate.type())) {
        col_ptr->convert_dict_codes_if_necessary();
    } else if (PredicateTypeTraits::is_bloom_filter(predicate.type())) {
        col_ptr->initialize_hash_values_for_runtime_filter();
    }
}

Status SegmentIterator::_construct_compound_expr_context() {
    ColumnIteratorOptions iter_opts {
            .use_page_cache = _opts.use_page_cache,
            .file_reader = _file_reader.get(),
            .stats = _opts.stats,
            .io_ctx = _opts.io_ctx,
            .file_read_ahead = _opts.file_read_ahead,
    };
    auto inverted_index_context = std::make_shared<IndexExecContext>(
            _index_iterators, _storage_name_and_type, _common_expr_index_exec_status,
            _score_runtime, _segment.get(), iter_opts, _schema);
    inverted_index_context->set_index_query_context(_index_query_context);
    for (const auto& expr_ctx : _opts.common_expr_ctxs_push_down) {
        VExprContextSPtr context;
        // _ann_range_search_runtime will do deep copy.
        RETURN_IF_ERROR(expr_ctx->clone(_opts.runtime_state, context));
        context->set_index_context(inverted_index_context);
        _common_expr_ctxs_push_down.emplace_back(context);
    }
    // Clone virtual column exprs before setting IndexExecContext, because
    // IndexExecContext holds segment-specific index iterator references.
    // Without cloning, shared VExprContext would be overwritten per-segment
    // and could point to the wrong segment's context.
    for (auto& [cid, expr_ctx] : _virtual_column_exprs) {
        VExprContextSPtr context;
        RETURN_IF_ERROR(expr_ctx->clone(_opts.runtime_state, context));
        context->set_index_context(inverted_index_context);
        expr_ctx = context;
    }
    return Status::OK();
}

Status SegmentIterator::_apply_expr_zonemap_to_row_ranges(const VExprContextSPtrs& conjuncts,
                                                          rowid_t min_rowid,
                                                          RowRanges* row_ranges) {
    DORIS_CHECK(row_ranges != nullptr);
    if (!expr_zonemap::is_expr_zonemap_filter_enabled(_opts.runtime_state) || conjuncts.empty() ||
        row_ranges->is_empty()) {
        return Status::OK();
    }

    std::unordered_map<int, VExprContextSPtrs> ctxs_by_slot;
    for (const auto& conjunct : conjuncts) {
        auto slot_index = expr_zonemap::single_slot_zonemap_index(conjunct);
        if (slot_index >= 0) {
            ctxs_by_slot[slot_index].emplace_back(conjunct);
        }
    }
    // Page zone maps are stored per column. Multi-slot expressions need page alignment across
    // multiple column readers and are therefore left to segment-level pruning for now.
    if (ctxs_by_slot.empty()) {
        return Status::OK();
    }

    ColumnIteratorOptions iter_opts {
            .use_page_cache = _opts.use_page_cache,
            .file_reader = _file_reader.get(),
            .stats = _opts.stats,
            .io_ctx = _opts.io_ctx,
            .file_read_ahead = _opts.file_read_ahead,
    };
    for (const auto& [slot_index, slot_conjuncts] : ctxs_by_slot) {
        DORIS_CHECK_LT(cast_set<size_t>(slot_index), _schema->num_block_columns());
        const auto cid = cast_set<ColumnId>(slot_index);
        if (!_segment->can_apply_predicate_safely(cid, *_schema,
                                                  _opts.target_cast_type_for_variants, _opts)) {
            continue;
        }
        const auto* tablet_column = _schema->column(cid);
        std::shared_ptr<ColumnReader> reader;
        Status st = _segment->get_column_reader_for_pruning(*tablet_column, _opts, &reader);
        if (st.is<ErrorCode::NOT_FOUND>()) {
            // Sparse-only VARIANT paths have no physical page zonemap. Keep every page and let
            // row-level extraction evaluate the predicate.
            continue;
        }
        RETURN_IF_ERROR(st);
        DORIS_CHECK(reader != nullptr);
        if (!reader->has_zone_map()) {
            continue;
        }
        const std::vector<ZoneMapPB>* page_zone_maps = nullptr;
        RETURN_IF_ERROR(reader->get_page_zone_maps(iter_opts, &page_zone_maps));
        if (page_zone_maps == nullptr || page_zone_maps->empty()) {
            continue;
        }
        auto data_type = _segment->get_data_type_of(*tablet_column, _schema->data_type(cid), _opts);

        RowRanges column_ranges;
        ZoneMapEvalStats page_stats;
        for (uint32_t page_index = 0; page_index < page_zone_maps->size(); ++page_index) {
            RowRange page_range;
            RETURN_IF_ERROR(reader->get_row_range_for_page(page_index, iter_opts, &page_range));
            if (!page_range.is_valid() || page_range.to() <= min_rowid) {
                continue;
            }
            ZoneMapEvalContext ctx;
            ZoneMapEvalContext::SlotZoneMap slot_zone_map;
            slot_zone_map.data_type = data_type;
            ZoneMap zone_map;
            RETURN_IF_ERROR(
                    ZoneMap::from_proto((*page_zone_maps)[page_index], data_type, zone_map));
            slot_zone_map.zone_map = std::make_shared<ZoneMap>(std::move(zone_map));
            ctx.slots.emplace(slot_index, std::move(slot_zone_map));
            const auto result = VExprContext::evaluate_zonemap_filter(slot_conjuncts, ctx);
            page_stats.merge_page_eval_stats(ctx.stats);
            if (result != ZoneMapFilterResult::kNoMatch) {
                column_ranges.add(
                        RowRange(std::max<int64_t>(page_range.from(), min_rowid), page_range.to()));
            } else {
                ++_opts.stats->expr_zonemap_filtered_pages;
            }
        }
        page_stats.accumulate_to(_opts.stats);
        RowRanges::ranges_intersection(*row_ranges, column_ranges, row_ranges);
        if (row_ranges->is_empty()) {
            return Status::OK();
        }
    }
    return Status::OK();
}

void SegmentIterator::_calculate_common_expr_index_exec_status() {
    for (const auto& root_expr_ctx : _common_expr_ctxs_push_down) {
        const auto& root_expr = root_expr_ctx->root();
        if (root_expr == nullptr) {
            continue;
        }
        _common_expr_to_slotref_map[root_expr_ctx.get()] = std::unordered_map<ColumnId, VExpr*>();

        // A conjunct that is a column, or a cast of one, reads the column itself and no index
        // answers it, so the column keeps its data even when the index answers every other
        // conjunct on it. The walk below records slots by the parent they sit under, which a
        // root has none of.
        if (const auto root_column = VExpr::expr_without_cast(root_expr);
            root_column->is_slot_ref()) {
            const auto* slot_ref = assert_cast<const VSlotRef*>(root_column.get());
            _common_expr_index_exec_status[cast_set<ColumnId>(slot_ref->column_id())]
                                          [root_expr.get()] = false;
        }

        std::stack<VExprSPtr> stack;
        stack.emplace(root_expr);

        while (!stack.empty()) {
            auto expr = std::move(stack.top());
            stack.pop();

            for (const auto& child : expr->children()) {
                if (child->is_virtual_slot_ref()) {
                    // Expand virtual slot ref to its underlying expression tree and
                    // collect real slot refs used inside. We still associate those
                    // slot refs with the current parent expr node for inverted index
                    // tracking, just like normal slot refs.
                    auto* vir_slot_ref = assert_cast<VirtualSlotRef*>(child.get());
                    auto vir_expr = vir_slot_ref->get_virtual_column_expr();
                    if (vir_expr) {
                        std::stack<VExprSPtr> vir_stack;
                        vir_stack.emplace(vir_expr);

                        while (!vir_stack.empty()) {
                            auto vir_node = std::move(vir_stack.top());
                            vir_stack.pop();

                            for (const auto& vir_child : vir_node->children()) {
                                if (vir_child->is_slot_ref()) {
                                    auto* inner_slot_ref = assert_cast<VSlotRef*>(vir_child.get());
                                    auto cid = cast_set<ColumnId>(inner_slot_ref->column_id());
                                    _common_expr_index_exec_status[cid][expr.get()] = false;
                                    _common_expr_to_slotref_map[root_expr_ctx.get()]
                                                               [inner_slot_ref->column_id()] =
                                                                       expr.get();
                                }

                                if (!vir_child->children().empty()) {
                                    vir_stack.emplace(vir_child);
                                }
                            }
                        }
                    }
                }
                // Example: CAST(v['a'] AS VARCHAR) MATCH 'hello', do not add CAST expr to index tracking.
                auto expr_without_cast = VExpr::expr_without_cast(child);
                if (expr_without_cast->is_slot_ref() && expr->op() != TExprOpcode::CAST) {
                    auto* column_slot_ref = assert_cast<VSlotRef*>(expr_without_cast.get());
                    auto cid = cast_set<ColumnId>(column_slot_ref->column_id());
                    _common_expr_index_exec_status[cid][expr.get()] = false;
                    _common_expr_to_slotref_map[root_expr_ctx.get()][column_slot_ref->column_id()] =
                            expr.get();
                }
            }

            const auto& children = expr->children();
            for (int i = cast_set<int>(children.size()) - 1; i >= 0; --i) {
                if (!children[i]->children().empty()) {
                    stack.emplace(children[i]);
                }
            }
        }
    }
}

bool SegmentIterator::_no_need_read_key_data_eligible(ColumnId cid) {
    if (_opts.runtime_state && !_opts.runtime_state->query_options().enable_no_need_read_data_opt) {
        return false;
    }

    if (!_keys_type_allows_skipping_data()) {
        return false;
    }

    if (_opts.push_down_agg_type_opt != TPushAggOp::COUNT_ON_INDEX) {
        return false;
    }

    if (!_schema->column(cid)->is_key()) {
        return false;
    }

    if (_has_delete_pred(cid)) {
        return false;
    }

    if (!_check_all_conditions_passed_inverted_index_for_column(cid)) {
        return false;
    }

    return true;
}

bool SegmentIterator::_no_need_read_key_data(ColumnId cid, MutableColumnPtr& column,
                                             size_t nrows_read) {
    if (!_no_need_read_key_data_eligible(cid)) {
        return false;
    }
    insert_many_not_null_defaults(column, nrows_read);
    return true;
}

bool SegmentIterator::_has_delete_pred(ColumnId cid) const {
    return _column_states[cid].has_delete_pred;
}

bool SegmentIterator::_has_lazy_pruned_children(ColumnId cid) const {
    return std::ranges::binary_search(_lazy_pruned_ordinals, cid);
}

bool SegmentIterator::_can_opt_limit_reads() {
    if (_opts.read_limit == 0) {
        return false;
    }

    // If SegmentIterator still needs to evaluate predicates/common exprs, LIMIT must be applied to
    // post-filter rows by _apply_read_limit_to_selected_rows(); capping the raw read here could
    // return fewer rows than the query LIMIT.
    if (_is_need_vec_eval || _is_need_short_eval || _is_need_expr_eval) {
        return false;
    }

    if (_opts.delete_condition_predicates->num_of_column_predicate() > 0) {
        return false;
    }

    bool all_true = std::ranges::all_of(
            std::views::iota(uint32_t {0}, static_cast<uint32_t>(_schema->num_read_columns())),
            [this](uint32_t cid) {
                if (cast_set<int32_t>(cid) == _schema->delete_sign_ordinal()) {
                    return true;
                }
                if (_check_all_conditions_passed_inverted_index_for_column(cid, true)) {
                    return true;
                }
                return false;
            });

    DBUG_EXECUTE_IF("segment_iterator.topn_opt_1", {
        LOG(INFO) << "col_predicates: " << _col_predicates.size() << ", all_true: " << all_true;
    })

    DBUG_EXECUTE_IF("segment_iterator.topn_opt_2", {
        if (all_true) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>("topn opt 2 execute failed");
        }
    })

    return all_true;
}

// Before get next batch. make sure all virtual columns in block has type ColumnNothing.
void SegmentIterator::_init_virtual_columns(Block* block) {
    for (const auto& [cid, expr_ctx] : _virtual_column_exprs) {
        DCHECK_LT(cid, _schema->num_block_columns());
        auto& col_with_type_and_name = block->get_by_position(cid);
        col_with_type_and_name.column = ColumnNothing::create(0);
        col_with_type_and_name.type = expr_ctx->root()->data_type();
    }
}

Status SegmentIterator::_materialization_of_virtual_column(Block* block) {
    // Some expr can not process empty block, such as function `element_at`.
    // So materialize virtual column in advance to avoid errors.
    if (_selected_size == 0) {
        for (const auto& [cid, expr_ctx] : _virtual_column_exprs) {
            DCHECK_LT(cid, _schema->num_block_columns());
            auto& col_with_type_and_name = block->get_by_position(cid);
            col_with_type_and_name.column = expr_ctx->root()->data_type()->create_column();
            col_with_type_and_name.type = expr_ctx->root()->data_type();
        }
        return Status::OK();
    }
    if (_virtual_column_exprs.empty()) {
        return Status::OK();
    }

    for (const auto& cid_and_expr : _virtual_column_exprs) {
        auto cid = cid_and_expr.first;
        DCHECK_LT(cid, _schema->num_block_columns());
        auto column_expr = cid_and_expr.second;
        auto materialized_pos = cid;
        auto& column = block->get_by_position(materialized_pos).column;
        if (check_and_get_column<const ColumnNothing>(column.get())) {
            VLOG_DEBUG << fmt::format("Virtual column is doing materialization, cid {}, col idx {}",
                                      cid, materialized_pos);
            ColumnPtr result_column;
            // The first block column may still be ColumnNothing(0) for a virtual column, while
            // predicates have already reduced _selected_size. Evaluate the expression over the
            // selected row count instead of Block::rows().
            RETURN_IF_ERROR(column_expr->root()->execute_column(column_expr.get(), block, nullptr,
                                                                _selected_size, result_column));

            block->replace_by_position(materialized_pos, std::move(result_column));
        }
        // Both the scan filter and the expression can supply a constant. Expand it only
        // after the filter and the read limit have determined the final number of rows.
        // The output slot requires a concrete column.
        block->replace_by_position_if_const(materialized_pos);
    }
    return Status::OK();
}

void SegmentIterator::_prepare_score_column_materialization() {
    if (_score_runtime == nullptr) {
        return;
    }

    ScoreRangeFilterPtr filter;
    if (_score_runtime->has_score_range_filter()) {
        const auto& range_info = _score_runtime->get_score_range_info();
        filter = std::make_shared<ScoreRangeFilter>(range_info->op, range_info->threshold);
    }

    IColumn::MutablePtr result_column;
    auto result_row_ids = std::make_unique<std::vector<uint64_t>>();
    if (_opts.delete_condition_predicates->num_of_column_predicate() == 0 &&
        _score_runtime->get_limit() > 0 && _col_predicates.empty() &&
        _common_expr_ctxs_push_down.empty()) {
        OrderType order_type = _score_runtime->is_asc() ? OrderType::ASC : OrderType::DESC;
        _index_query_context->collection_similarity->get_topn_bm25_scores(
                &_row_bitmap, result_column, result_row_ids, order_type,
                _score_runtime->get_limit(), filter);
    } else {
        _index_query_context->collection_similarity->get_bm25_scores(&_row_bitmap, result_column,
                                                                     result_row_ids, filter);
    }
    const size_t dst_col_idx = _score_runtime->get_dest_column_idx();
    auto* column_iter = _column_iterators[dst_col_idx].get();
    auto* virtual_column_iter = dynamic_cast<VirtualColumnIterator*>(column_iter);
    virtual_column_iter->prepare_materialization(
            std::move(result_column),
            std::shared_ptr<std::vector<uint64_t>>(std::move(result_row_ids)));
}

} // namespace segment_v2
} // namespace doris
