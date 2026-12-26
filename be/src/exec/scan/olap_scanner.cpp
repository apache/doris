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

#include "exec/scan/olap_scanner.h"

#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gen_cpp/Types_types.h>
#include <glog/logging.h>
#include <stdlib.h>
#include <thrift/protocol/TDebugProtocol.h>

#include <algorithm>
#include <atomic>
#include <ostream>
#include <set>
#include <unordered_map>

#include "cloud/cloud_storage_engine.h"
#include "cloud/cloud_tablet_hotspot.h"
#include "cloud/config.h"
#include "common/config.h"
#include "common/consts.h"
#include "common/logging.h"
#include "common/metrics/doris_metrics.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "exec/common/uniform_string_key.h"
#include "exec/common/variant_util.h"
#include "exec/operator/olap_scan_operator.h"
#include "exec/scan/scan_node.h"
#include "exprs/function/search/search_predicate_collector.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "io/cache/block_file_cache_profile.h"
#include "io/fs/read_ahead_metrics.h"
#include "io/io_common.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "service/backend_options.h"
#include "storage/changelog.h"
#include "storage/id_manager.h"
#include "storage/index/inverted/common/inverted_index_profile.h"
#include "storage/index/inverted/reader/collection_statistics.h"
#include "storage/iterator/block_reader.h"
#include "storage/olap_common.h"
#include "storage/olap_tuple.h"
#include "storage/olap_utils.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/schema.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet_schema.h"
#ifndef NDEBUG
#include "util/debug_points.h"
#endif
#include "util/json/path_in_data.h"
#include "util/time.h"

namespace doris {
#include "common/compile_check_avoid_begin.h"

using ReadSource = TabletReadSource;

OlapScanner::OlapScanner(ScanLocalStateBase* parent, OlapScanner::Params&& params)
        : Scanner(params.state, parent, params.limit, params.profile),
          _key_ranges(std::move(params.key_ranges)),
          _tablet_reader_params({.tablet = std::move(params.tablet),
                                 .tablet_schema {},
                                 .reader_type = ReaderType::READER_QUERY,
                                 .io_ctx {},
                                 .read_changelog = params.read_changelog,
                                 .aggregation = params.aggregation,
                                 .version = {0, params.version},
                                 .start_key {},
                                 .end_key {},
                                 .predicates {},
                                 .delete_predicates {},
                                 .target_cast_type_for_variants {},
                                 .all_access_paths {},
                                 .predicate_access_paths {},
                                 .rs_splits {},
                                 .read_schema {},
                                 .output_columns {},
                                 .extra_columns {},
                                 .common_expr_ctxs_push_down {},
                                 .topn_filter_source_node_ids {},
                                 .key_group_cluster_key_idxes {},
                                 .virtual_column_exprs {},
                                 .score_runtime {},
                                 .collection_statistics {},
                                 .ann_topn_runtime {},
                                 .condition_cache_digest = parent->get_condition_cache_digest(),
                                 .changelog_scan_type = params.changelog_scan_type}),
          _start_tso(params.start_tso),
          _end_tso(params.end_tso),
          _bucket_seq(params.bucket_seq),
          _bucket_num(params.bucket_num),
          _tablet_collection_statistics(std::move(params.tablet_collection_statistics)),
          _initial_file_cache_stats(std::move(params.initial_file_cache_stats)) {
    _tablet_reader_params.set_read_source(std::move(params.read_source),
                                          _state->skip_delete_bitmap());
    _has_prepared = false;
    _vector_search_params = params.state->get_vector_search_params();
}

static bool has_file_cache_statistics(const io::FileCacheStatistics& stats) {
    return stats.num_local_io_total != 0 || stats.num_remote_io_total != 0 ||
           stats.num_peer_io_total != 0 || stats.local_io_timer != 0 ||
           stats.bytes_read_from_local != 0 || stats.bytes_read_from_remote != 0 ||
           stats.bytes_read_from_peer != 0 || stats.remote_io_timer != 0 ||
           stats.peer_io_timer != 0 || stats.remote_wait_timer != 0 ||
           stats.write_cache_io_timer != 0 || stats.bytes_write_into_cache != 0 ||
           stats.num_skip_cache_io_total != 0 || stats.read_cache_file_directly_timer != 0 ||
           stats.cache_get_or_set_timer != 0 || stats.lock_wait_timer != 0 ||
           stats.get_timer != 0 || stats.set_timer != 0 || stats.async_cache_write_submitted != 0 ||
           stats.async_cache_write_rejected != 0 ||
           stats.async_cache_write_buffer_alloc_fail != 0 ||
           stats.async_cache_write_drop_stale_epoch != 0 || stats.async_copy_to_user_timer != 0 ||
           stats.async_submit_write_timer != 0 || stats.inflight_write_buffer_index_hit != 0 ||
           stats.inflight_write_buffer_index_miss != 0 || stats.probe_downloaded_hit != 0 ||
           stats.probe_downloading_hit != 0 || stats.probe_miss != 0 ||
           stats.block_wait_success != 0 || stats.block_wait_timeout != 0 ||
           stats.inverted_index_num_local_io_total != 0 ||
           stats.inverted_index_num_remote_io_total != 0 ||
           stats.inverted_index_num_peer_io_total != 0 ||
           stats.inverted_index_bytes_read_from_local != 0 ||
           stats.inverted_index_bytes_read_from_remote != 0 ||
           stats.inverted_index_bytes_read_from_peer != 0 ||
           stats.inverted_index_local_io_timer != 0 || stats.inverted_index_remote_io_timer != 0 ||
           stats.inverted_index_peer_io_timer != 0 || stats.inverted_index_io_timer != 0 ||
           stats.inverted_index_request_bytes != 0 || stats.inverted_index_read_bytes != 0 ||
           stats.inverted_index_range_read_count != 0 ||
           stats.inverted_index_serial_read_rounds != 0;
}

io::IOContext build_score_runtime_collection_io_context(RuntimeState* state, ReaderType reader_type,
                                                        int64_t expiration_time,
                                                        io::FileCacheStatistics* file_cache_stats) {
    io::IOContext io_ctx;
    if (auto* query_ctx = state->get_query_ctx(); query_ctx != nullptr) {
        io_ctx = query_ctx->io_context();
    }
    io_ctx.reader_type = reader_type;
    io_ctx.expiration_time = expiration_time;
    io_ctx.query_id = &state->query_id();
    io_ctx.file_cache_stats = file_cache_stats;
    io_ctx.is_inverted_index = true;
    // The statistics read the index before the scan does, so they follow the query's file cache
    // choices as the scan's reads do.
    if (reader_type == ReaderType::READER_QUERY) {
        const auto& query_options = state->query_options();
        io_ctx.is_disposable = query_options.disable_file_cache;
        io_ctx.inverted_index_snii_read_no_write_file_cache =
                query_options.inverted_index_snii_read_no_write_file_cache;
    }
    return io_ctx;
}

Status OlapScanner::_prepare_impl() {
    auto* local_state = static_cast<OlapScanLocalState*>(_local_state);
    auto& tablet = _tablet_reader_params.tablet;
    auto& tablet_schema = _tablet_reader_params.tablet_schema;
    DBUG_EXECUTE_IF("CloudTablet.capture_rs_readers.return.e-230", {
        LOG_WARNING("CloudTablet.capture_rs_readers.return e-230 init")
                .tag("tablet_id", tablet->tablet_id());
        return Status::Error<false>(-230, "injected error");
    });

    for (auto& ctx : local_state->_common_expr_ctxs_push_down) {
        VExprContextSPtr context;
        RETURN_IF_ERROR(ctx->clone(_state, context));
        _common_expr_ctxs_push_down.emplace_back(context);
        context->prepare_ann_range_search(_vector_search_params);
    }

    for (auto* slot : _output_tuple_desc->slots()) {
        if (slot->get_virtual_column_expr()) {
            auto expr_it = local_state->_slot_id_to_virtual_column_expr.find(slot->id());
            DORIS_CHECK(expr_it != local_state->_slot_id_to_virtual_column_expr.end());
            // Scanner will be executed in a different thread, so we need to clone the context.
            VExprContextSPtr context;
            RETURN_IF_ERROR(expr_it->second->clone(_state, context));
            _virtual_column_exprs[_output_tuple_desc->get_column_id(slot->id())] =
                    std::move(context);
        }
    }

    _score_runtime = local_state->_score_runtime;
    // All scanners share the same ann_topn_runtime.
    _ann_topn_runtime = local_state->_ann_topn_runtime;

    // set limit to reduce end of rowset and segment mem use
    _tablet_reader = std::make_unique<BlockReader>();
    // batch size is passed down to segment iterator, use _state->batch_size()
    // instead of _parent->limit(), because if _parent->limit() is a very small
    // value (e.g. select a from t where a .. and b ... limit 1),
    // it will be very slow when reading data in segment iterator
    _tablet_reader->set_batch_size(_state->batch_size());
    // Adaptive batch size: pass byte-budget settings to the storage reader.
    // The reader still uses batch_size() as the row ceiling.
    _tablet_reader->set_preferred_block_size_bytes(_state->preferred_block_size_bytes());
    {
        TOlapScanNode& olap_scan_node = local_state->olap_scan_node();
        TabletSchemaSPtr source_tablet_schema = tablet->tablet_schema();

        tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->copy_from(*source_tablet_schema);
        if (olap_scan_node.__isset.columns_desc && !olap_scan_node.columns_desc.empty() &&
            olap_scan_node.columns_desc[0].col_unique_id >= 0) {
            tablet_schema->clear_columns();
            for (const auto& column_desc : olap_scan_node.columns_desc) {
                tablet_schema->append_column(TabletColumn(column_desc));
            }
            if (olap_scan_node.__isset.schema_version) {
                tablet_schema->set_schema_version(olap_scan_node.schema_version);
            }
        }
        if (olap_scan_node.__isset.indexes_desc) {
            tablet_schema->update_indexes_from_thrift(olap_scan_node.indexes_desc);
        }

        if (_tablet_reader_params.rs_splits.empty()) {
            // Non-pipeline mode, Tablet : Scanner = 1 : 1
            // acquire tablet rowset readers at the beginning of the scan node
            // to prevent this case: when there are lots of olap scanners to run for example 10000
            // the rowsets maybe compacted when the last olap scanner starts
            ReadSource read_source;

            if (config::is_cloud_mode()) {
                // FIXME(plat1ko): Avoid pointer cast
                ExecEnv::GetInstance()->storage_engine().to_cloud().tablet_hotspot().count(*tablet);
            }

            auto maybe_read_source = tablet->capture_read_source(
                    _tablet_reader_params.version,
                    {
                            .skip_missing_versions = _state->skip_missing_version(),
                            .enable_fetch_rowsets_from_peers =
                                    config::enable_fetch_rowsets_from_peer_replicas,
                            .enable_prefer_cached_rowset =
                                    config::is_cloud_mode() ? _state->enable_prefer_cached_rowset()
                                                            : false,
                            .query_freshness_tolerance_ms =
                                    config::is_cloud_mode() ? _state->query_freshness_tolerance_ms()
                                                            : -1,
                    });
            if (!maybe_read_source) {
                LOG(WARNING) << "fail to init reader. res=" << maybe_read_source.error();
                return maybe_read_source.error();
            }
            read_source = std::move(maybe_read_source.value());

            if (config::enable_mow_verbose_log && tablet->enable_unique_key_merge_on_write()) {
                LOG_INFO("finish capture_rs_readers for tablet={}, query_id={}",
                         tablet->tablet_id(), print_id(_state->query_id()));
            }

            if (!_state->skip_delete_predicate()) {
                read_source.fill_delete_predicates();
            }
            _tablet_reader_params.set_read_source(std::move(read_source));
        }

        // Initialize tablet_reader_params
        RETURN_IF_ERROR(
                _init_tablet_reader_params(_key_ranges, local_state->_slot_id_to_predicates));
    }

    // Add the read schema in profile.
    if (_state->enable_profile()) {
        _profile->add_info_string("ReadColumns",
                                  _tablet_reader_params.read_schema->read_columns_to_string());
    }

    if (_tablet_reader_params.score_runtime) {
        SCOPED_TIMER(local_state->_statistics_collect_timer);
        _tablet_reader_params.collection_statistics = std::make_shared<CollectionStatistics>(
                std::make_unique<SearchPredicateCollector>());

        auto io_ctx = build_score_runtime_collection_io_context(
                _state, _tablet_reader_params.reader_type, tablet->file_cache_ttl_expiration_time(),
                &_tablet_reader->mutable_stats()->file_cache_stats);

        // A merge-on-write scan leaves out rows its segments still hold, which replicas drop
        // at different times, so the statistics count only the rows the scan returns.
        std::optional<MowHiddenRows> hidden_rows;
        if (_tablet_reader_params.delete_bitmap != nullptr) {
            const auto& query_options = _state->query_options();
            hidden_rows = MowHiddenRows {
                    .delete_bitmap = _tablet_reader_params.delete_bitmap,
                    .version = _tablet_reader_params.version.second,
                    .use_segment_cache = !query_options.__isset.enable_segment_cache ||
                                         query_options.enable_segment_cache,
                    .use_page_cache = _state->enable_page_cache()};
        }
        const MowHiddenRows* hidden_rows_ptr = hidden_rows ? &*hidden_rows : nullptr;
        if (_tablet_collection_statistics != nullptr) {
            RETURN_IF_ERROR(_tablet_collection_statistics->copy_to(
                    _state, _tablet_reader_params.tablet_schema,
                    _tablet_reader_params.common_expr_ctxs_push_down, &io_ctx, hidden_rows_ptr,
                    _tablet_reader_params.collection_statistics.get()));
        } else {
            RETURN_IF_ERROR(_tablet_reader_params.collection_statistics->collect(
                    _state, _tablet_reader_params.rs_splits, _tablet_reader_params.tablet_schema,
                    _tablet_reader_params.common_expr_ctxs_push_down, &io_ctx, hidden_rows_ptr));
        }
    }

    _has_prepared = true;
    return Status::OK();
}

Status OlapScanner::_open_impl(RuntimeState* state) {
    RETURN_IF_ERROR(Scanner::_open_impl(state));
    SCOPED_TIMER(_local_state->cast<OlapScanLocalState>()._reader_init_timer);

    auto& params = _tablet_reader_params;
    if (_local_state->cast<OlapScanLocalState>().coalesce_string_runs() && _limit < 0 &&
        _shared_scan_limit == nullptr && _total_rf_num == 0 && _conjuncts.empty() &&
        params.tablet_schema->keys_type() == DUP_KEYS && !params.read_orderby_key &&
        !params.read_changelog && params.read_schema->num_read_columns() == 1 &&
        _virtual_column_exprs.empty() && _intermediate_projections.empty() &&
        (!_has_projection ||
         (_projections.size() == 1 && _projections[0]->root()->is_slot_ref()))) {
        const auto type = params.read_schema->column(0)->type();
        params.allow_constant_string_blocks = type == FieldType::OLAP_FIELD_TYPE_VARCHAR ||
                                              type == FieldType::OLAP_FIELD_TYPE_STRING;
    }
    auto res = _tablet_reader->init(_tablet_reader_params);
    if (!res.ok()) {
        // init() also runs the eager first-row read that evaluates pushed-down expressions,
        // so res may be a data/expression error rather than a storage failure. Keep its own
        // message and only append the tablet/backend, without a misleading storage wording.
        res.append(". tablet=" + std::to_string(_tablet_reader_params.tablet->tablet_id()) +
                   ", backend=" + BackendOptions::get_localhost());
        return res;
    }
    _tablet_reader->mutable_stats()->file_cache_stats.merge_from(_initial_file_cache_stats);

    // Do not hold rs_splits any more to release memory.
    _tablet_reader_params.rs_splits.clear();

    return Status::OK();
}

Status OlapScanner::_init_tso_predicates() {
    if (!_start_tso.has_value() && !_end_tso.has_value()) {
        return Status::OK();
    }

    const auto& read_schema = _tablet_reader_params.read_schema;
    int32_t tso_ordinal = _tablet_reader_params.read_changelog ? read_schema->tso_ordinal()
                                                               : read_schema->commit_tso_ordinal();
    const std::string& column_name =
            _tablet_reader_params.read_changelog ? CHANGELOG_TSO_COL : COMMIT_TSO_COL;
    if (tso_ordinal < 0) {
        return Status::InvalidArgument(
                "Column {} must be present in the FE scan schema for incremental read",
                column_name);
    }

    const auto* tso_column = read_schema->column(tso_ordinal);
    const auto& tso_data_type = read_schema->data_type(tso_ordinal);
    // The TSO scan range is left-closed right-open [start_tso, end_tso).
    if (_start_tso.has_value()) {
        _tablet_reader_params.predicates.push_back(create_comparison_predicate<PredicateType::GE>(
                tso_ordinal, tso_column->name(), tso_data_type,
                Field::create_field<TYPE_BIGINT>(*_start_tso), false));
    }
    if (_end_tso.has_value()) {
        _tablet_reader_params.predicates.push_back(create_comparison_predicate<PredicateType::LT>(
                tso_ordinal, tso_column->name(), tso_data_type,
                Field::create_field<TYPE_BIGINT>(*_end_tso), false));
    }

    // The storage-layer statistics fast path (VStatisticsIterator, picked when
    // push_down_agg_type is COUNT/MINMAX) bypasses SegmentIterator and returns raw
    // segment row counts without applying any column predicate. The commit-tso
    // predicate injected above is row-level, so the fast path would both miscount
    // (ignoring commit_tso <= snapshot_tso). Disable it here, matching the
    // changelog DETAIL/MIN_DELTA handling.
    _tablet_reader_params.push_down_agg_type_opt = TPushAggOp::NONE;
    // The scan-node digest does not contain the per-range TSO bounds.
    _tablet_reader_params.condition_cache_digest = 0;
    return Status::OK();
}

// it will be called under tablet read lock because capture rs readers need
Status OlapScanner::_init_tablet_reader_params(
        const std::vector<OlapScanRange*>& key_ranges,
        const phmap::flat_hash_map<int, std::vector<std::shared_ptr<ColumnPredicate>>>&
                slot_to_predicates) {
    // if the table with rowset [0-x] or [0-1] [2-y], and [0-1] is empty
    const bool single_version = _tablet_reader_params.has_single_version();

    auto* olap_local_state = static_cast<OlapScanLocalState*>(_local_state);
    bool read_mor_as_dup = olap_local_state->olap_scan_node().__isset.read_mor_as_dup &&
                           olap_local_state->olap_scan_node().read_mor_as_dup;
    if (_state->skip_storage_engine_merge() || read_mor_as_dup) {
        _tablet_reader_params.direct_mode = true;
        _tablet_reader_params.aggregation = true;
    } else {
        auto push_down_agg_type = _local_state->get_push_down_agg_type();
        _tablet_reader_params.direct_mode = _tablet_reader_params.aggregation || single_version ||
                                            (push_down_agg_type != TPushAggOp::NONE &&
                                             push_down_agg_type != TPushAggOp::COUNT_ON_INDEX);
    }

    RETURN_IF_ERROR(_init_variant_columns());
    RETURN_IF_ERROR(_init_read_schema());

    _tablet_reader_params.push_down_agg_type_opt = _local_state->get_push_down_agg_type();

    // Changelog DETAIL/MIN_DELTA scan schemas contain key/tso/op/before columns
    // needed by the row-level merge in BlockReader. The storage-layer
    // statistics fast path (VStatisticsIterator, picked when push_down_agg_type
    // is COUNT/MINMAX) bypasses SegmentIterator entirely, returning raw segment
    // row counts without changelog op filtering and with a schema that does not
    // match the widened read schema. The result is both wrong (raw segment
    // count != changelog row count) and unsafe (column-count DCHECK fires inside
    // VStatisticsIterator::next_batch). Disable the fast path for these scans.
    if (_tablet_reader_params.changelog_scan_type == TChangelogScanType::DETAIL ||
        _tablet_reader_params.changelog_scan_type == TChangelogScanType::MIN_DELTA) {
        _tablet_reader_params.push_down_agg_type_opt = TPushAggOp::NONE;
    }

    _tablet_reader_params.common_expr_ctxs_push_down = _common_expr_ctxs_push_down;
    _tablet_reader_params.virtual_column_exprs = _virtual_column_exprs;
    _tablet_reader_params.score_runtime = _score_runtime;
    _tablet_reader_params.output_columns = ((OlapScanLocalState*)_local_state)->_output_column_ids;
    _tablet_reader_params.ann_topn_runtime = _ann_topn_runtime;
    for (const auto& ele : ((OlapScanLocalState*)_local_state)->_cast_types_for_variants) {
        _tablet_reader_params.target_cast_type_for_variants[ele.first] = ele.second;
    };
    for (const auto& predicates : slot_to_predicates) {
        for (const auto& predicate : predicates.second) {
            _tablet_reader_params.predicates.push_back(predicate->clone(predicate->column_id()));
        }
    }
    // Push key ranges to the tablet reader.
    // Skip the "full scan" placeholder (has_lower_bound == false) — when no key
    // predicates exist, start_key/end_key remain empty and the reader does a full scan.
    for (auto* key_range : key_ranges) {
        if (!key_range->has_lower_bound) {
            continue;
        }

        _tablet_reader_params.start_key_include = key_range->begin_include;
        _tablet_reader_params.end_key_include = key_range->end_include;

        _tablet_reader_params.start_key.push_back(key_range->begin_scan_range);
        _tablet_reader_params.end_key.push_back(key_range->end_scan_range);
    }

    _tablet_reader_params.profile = _local_state->custom_profile();
    _tablet_reader_params.runtime_state = _state;
    auto& io_ctx = _tablet_reader_params.io_ctx;
    if (auto* query_ctx = _state->get_query_ctx(); query_ctx != nullptr) {
        io_ctx = query_ctx->io_context();
    }
    // Standalone scanner callers can supply RuntimeState without a QueryContext.
    io_ctx.query_id = &_state->query_id();
    io_ctx.read_file_cache = _state->query_options().enable_file_cache;
    io_ctx.is_disposable = _state->query_options().disable_file_cache;
    io_ctx.inverted_index_snii_read_no_write_file_cache =
            _state->query_options().inverted_index_snii_read_no_write_file_cache;

    const bool is_changelog_merge_scan =
            _tablet_reader_params.changelog_scan_type == TChangelogScanType::MIN_DELTA ||
            _tablet_reader_params.changelog_scan_type == TChangelogScanType::DETAIL;
    RETURN_IF_ERROR(_init_tso_predicates());

    // Changelog scans must not be re-ordered or truncated by ORDER BY / TopN pushdowns,
    // so reset every reorder-related param for all changelog scan types.
    //
    // Only MIN_DELTA / DETAIL additionally force the storage layer to deliver rows strictly
    // in primary-key order, so the BlockReader can group consecutive same-key changes
    // (MIN_DELTA) or emit BEFORE/AFTER pairs in deterministic order (DETAIL). Their FE scan
    // tuples include the storage columns needed by the key-ordered merge.
    //
    // APPEND_ONLY does no key grouping and keeps the raw SQL projection, which may omit
    // some or even all key columns. Forcing a key-ordered merge would make the fallback
    // comparator read key positions that do not exist in the projected blocks and crash
    // the BE (issue #66390), so it reads unordered like a plain scan.
    if (_tablet_reader_params.changelog_scan_type != TChangelogScanType::NONE) {
        _tablet_reader_params.read_orderby_key = is_changelog_merge_scan;
        _tablet_reader_params.force_key_ordered_read = is_changelog_merge_scan;
        _tablet_reader_params.read_orderby_key_reverse = false;
        _tablet_reader_params.read_orderby_key_num_prefix_columns = 0;
        _tablet_reader_params.read_orderby_key_limit = 0;
        _tablet_reader_params.topn_filter_source_node_ids.clear();
    }

    _tablet_reader_params.use_page_cache = _state->enable_page_cache();

    DBUG_EXECUTE_IF("NewOlapScanner::_init_tablet_reader_params.block", DBUG_BLOCK);

    if (!_state->skip_storage_engine_merge()) {
        auto* olap_scan_local_state = (OlapScanLocalState*)_local_state;
        TOlapScanNode& olap_scan_node = olap_scan_local_state->olap_scan_node();

        // Set MOR value predicate pushdown flag
        if (olap_scan_node.__isset.enable_mor_value_predicate_pushdown &&
            olap_scan_node.enable_mor_value_predicate_pushdown) {
            _tablet_reader_params.enable_mor_value_predicate_pushdown = true;
        }

        const bool has_key_topn =
                olap_scan_node.__isset.sort_info && !olap_scan_node.sort_info.is_asc_order.empty();
        if (has_key_topn) {
            _limit = _local_state->limit_per_scanner();
        }

        const bool no_runtime_filters = _total_rf_num == 0;
        const bool segment_limit_enabled = _state->enable_segment_limit_pushdown();
        const bool storage_no_merge = olap_scan_local_state->_storage_no_merge();
        // Storage TopN compares key columns that TabletReader prepares only for DUP and
        // merge-on-write tablets, so a MOR table read as DUP cannot use it.
        const bool storage_topn_supported = storage_no_merge && !read_mor_as_dup;

        if (_limit > 0 && no_runtime_filters && segment_limit_enabled && storage_no_merge) {
            for (const auto& conjunct : _conjuncts) {
                DORIS_CHECK(!olap_scan_local_state->_check_expr_storage_filter(
                        conjunct->root(), OlapScanLocalState::ExprStorageFilterCheckMode::
                                                  HAS_SEGMENT_EVALUABLE_EXPR));
            }
        }

        // Segment LIMIT has only two legal states: completely disabled, or enabled after every
        // row-filtering conjunct has become a storage predicate or SegmentIterator common expr.
        // A key TopN also needs storage TopN support, otherwise nothing is pushed.
        const bool can_push_down_segment_limit =
                _limit > 0 && no_runtime_filters && _conjuncts.empty() && segment_limit_enabled &&
                storage_no_merge && (!has_key_topn || storage_topn_supported);
        if (can_push_down_segment_limit) {
            if (has_key_topn) {
                _tablet_reader_params.read_orderby_key = true;
                if (!olap_scan_node.sort_info.is_asc_order[0]) {
                    _tablet_reader_params.read_orderby_key_reverse = true;
                }
                _tablet_reader_params.read_orderby_key_num_prefix_columns =
                        olap_scan_node.sort_info.is_asc_order.size();
                _tablet_reader_params.read_orderby_key_limit = _limit;
            } else {
                _tablet_reader_params.general_read_limit = _limit;
            }
        }

        if (_tablet_reader_params.read_orderby_key_limit > 0 ||
            _tablet_reader_params.general_read_limit > 0) {
            DORIS_CHECK(can_push_down_segment_limit);
            DORIS_CHECK(_conjuncts.empty());
        }

        // A key TopN scan cannot share the plain LIMIT early-stop counter. If
        // storage TopN is pushed down, each scanner must produce its full local
        // candidates. If it is not pushed down for any reason, the upper TopN
        // still needs all rows from the scan.
        if (has_key_topn) {
            _shared_scan_limit = nullptr;
            if (_tablet_reader_params.read_orderby_key_limit == 0) {
                _limit = -1;
            }
        }
        // Note: _shared_scan_limit is intentionally not pushed into the
        // storage layer. SegmentIterator's _process_eof() is irreversible,
        // so a concurrently-decremented atomic could reach 0 while a segment
        // still has data needed by other scanners.

        // set push down topn filter
        _tablet_reader_params.topn_filter_source_node_ids =
                olap_scan_local_state->get_topn_filter_source_node_ids(_state, true);
    }

    if (_tablet_reader_params.tablet_schema->has_global_row_id()) {
        auto& id_file_map = _state->get_id_file_map();
        for (auto rs_reader : _tablet_reader_params.rs_splits) {
            id_file_map->add_temp_rowset(rs_reader.rs_reader->rowset());
        }
    }

    return Status::OK();
}

Status OlapScanner::_init_variant_columns() {
    auto& tablet_schema = _tablet_reader_params.tablet_schema;
    if (tablet_schema->num_variant_columns() == 0) {
        return Status::OK();
    }
    // A Variant read column is identified by its parent uid and PathInData. Root and already
    // materialized paths may already exist in the copied tablet schema; missing paths are added
    // below as transient read-schema columns.
    for (auto* slot : _output_tuple_desc->slots()) {
        if (slot->type()->get_primitive_type() != PrimitiveType::TYPE_VARIANT) {
            continue;
        }
        // Materialized paths are absent from the persisted frontend schema. Build their transient
        // read-schema entries from the slot type.
        const PathInData path(tablet_schema->column_by_uid(slot->col_unique_id()).name_lower_case(),
                              slot->column_paths());
        // Keep transient paths nullable so an absent path preserves the existing NULL result.
        TabletColumn subcol = variant_util::get_column_by_type(
                make_nullable(slot->type()), path.get_path(),
                variant_util::ExtraInfo {.parent_unique_id = slot->col_unique_id(),
                                         .path_info = path});
        const int32_t column_index = tablet_schema->field_index(path);
        if (column_index < 0) {
            tablet_schema->append_column(subcol, TabletSchema::ColumnType::VARIANT);
        }
    }
    variant_util::inherit_column_attributes(tablet_schema);
    return Status::OK();
}

Status OlapScanner::_init_read_schema() {
    // For OLAP scan, _output_tuple_desc is the storage-aligned scan tuple
    // descriptor. extra_key_column_slot_ids marks extra key slots that are
    // present only for scan-schema alignment. For example, on an AGG table with
    // keys (k1, k2), a query returning only k2 may still scan (k1, k2); k1 is
    // an extra column and can be removed by the projection output tuple.
    std::vector<TabletColumnPtr> read_columns;
    std::vector<DataTypePtr> expected_types;
    read_columns.reserve(_output_tuple_desc->slots().size());
    expected_types.reserve(_output_tuple_desc->slots().size());
    for (uint32_t ordinal = 0; auto* slot : _output_tuple_desc->slots()) {
        // variant column using path to index a column
        int32_t index = 0;
        auto& tablet_schema = _tablet_reader_params.tablet_schema;
        if (slot->type()->get_primitive_type() == PrimitiveType::TYPE_VARIANT) {
            index = tablet_schema->field_index(PathInData(
                    tablet_schema->column_by_uid(slot->col_unique_id()).name_lower_case(),
                    slot->column_paths()));
        } else {
            index = slot->col_unique_id() >= 0 ? tablet_schema->field_index(slot->col_unique_id())
                                               : tablet_schema->field_index(slot->col_name());
        }

        if (index < 0) {
            return Status::InternalError(
                    "field name is invalid. field={}, field_name_to_index={}, col_unique_id={}",
                    slot->col_name(), tablet_schema->get_all_field_names(), slot->col_unique_id());
        }

        const auto& column = tablet_schema->column(index);
        auto* olap_local_state = static_cast<OlapScanLocalState*>(_local_state);
        const auto& olap_scan_node = olap_local_state->olap_scan_node();
        if (olap_scan_node.__isset.extra_key_column_slot_ids &&
            olap_scan_node.extra_key_column_slot_ids.contains(slot->id())) {
            DORIS_CHECK(column.is_key());
            if (_tablet_reader_params.direct_mode) {
                // Direct readers can synthesize extra storage keys because they are only
                // placeholders before the scan projection removes them. Merge/aggregation
                // readers must still read real key values to preserve storage semantics.
                _tablet_reader_params.extra_columns.insert(ordinal);
            }
        }
        int32_t unique_id =
                column.unique_id() >= 0 ? column.unique_id() : column.parent_unique_id();
        if (!slot->all_access_paths().empty()) {
            _tablet_reader_params.all_access_paths.insert({unique_id, slot->all_access_paths()});
        }

        if (!slot->predicate_access_paths().empty()) {
            _tablet_reader_params.predicate_access_paths.insert(
                    {unique_id, slot->predicate_access_paths()});
        }

        read_columns.push_back(tablet_schema->columns()[index]);
        expected_types.push_back(slot->type());
        if (!slot->is_nullable() && tablet_schema->column(index).is_nullable()) {
            return Status::Error<ErrorCode::INVALID_SCHEMA>(
                    "slot(id: {}, name: {})'s nullable does not match "
                    "column(tablet id: {}, index: {}, name: {}) ",
                    slot->id(), slot->col_name(), tablet_schema->table_id(), index,
                    tablet_schema->column(index).name());
        }
        ++ordinal;
    }

    if (read_columns.empty()) {
        return Status::InternalError("failed to build storage scanner, no materialized slot!");
    }

    // The FE physical scan tuple is the read-path schema. It already includes
    // every storage key, sequence, TSO and changelog column required below.
    _tablet_reader_params.read_schema =
            std::make_shared<ReadSchema>(std::move(read_columns), std::move(expected_types));
    const auto& scan_node = assert_cast<OlapScanLocalState*>(_local_state)->olap_scan_node();
    return _init_changelog_read_mappings(
            scan_node, _output_tuple_desc->slots(), *_tablet_reader_params.tablet_schema,
            _tablet_reader_params.changelog_scan_type, *_tablet_reader_params.read_schema);
}

Status OlapScanner::_init_changelog_read_mappings(const TOlapScanNode& scan_node,
                                                  const std::vector<SlotDescriptor*>& slots,
                                                  const TabletSchema& tablet_schema,
                                                  TChangelogScanType::type scan_type,
                                                  ReadSchema& read_schema) {
    const bool merge_scan =
            scan_type == TChangelogScanType::DETAIL || scan_type == TChangelogScanType::MIN_DELTA;
    // Missing mappings are a malformed merge plan. Explicit empty pairs are valid for
    // key-only reads and DETAIL on a table that does not record historical values.
    if (merge_scan && (!scan_node.__isset.changelog_column_mappings ||
                       !scan_node.changelog_column_mappings.__isset.pairs)) {
        return Status::InvalidArgument("Changelog merge scan requires explicit read mappings");
    }
    DORIS_CHECK_EQ(slots.size(), read_schema.num_block_columns());
    ReadSchema::ChangelogValueColumnPairs pairs;
    // Ordinary scans and key-only changelog reads have no pairs to resolve.
    if (scan_node.__isset.changelog_column_mappings &&
        !scan_node.changelog_column_mappings.pairs.empty()) {
        std::unordered_map<int32_t, ColumnId> slot_ordinals;
        slot_ordinals.reserve(slots.size());
        for (ColumnId ordinal = 0; ordinal < slots.size(); ++ordinal) {
            if (!slot_ordinals.emplace(slots[ordinal]->id(), ordinal).second) {
                return Status::InvalidArgument("Duplicate changelog scan slot {}",
                                               slots[ordinal]->id());
            }
        }
        for (const auto& pair : scan_node.changelog_column_mappings.pairs) {
            if (!pair.__isset.current_slot_id || !pair.__isset.before_slot_id) {
                return Status::InvalidArgument("Changelog read pair requires both slot IDs");
            }
            const auto current = slot_ordinals.find(pair.current_slot_id);
            const auto before = slot_ordinals.find(pair.before_slot_id);
            if (current == slot_ordinals.end() || before == slot_ordinals.end()) {
                return Status::InvalidArgument("Unknown changelog read slot pair ({}, {})",
                                               pair.current_slot_id, pair.before_slot_id);
            }
            pairs.emplace_back(current->second, before->second);
        }
    }
    RETURN_IF_ERROR(read_schema.init_changelog_column_mappings(tablet_schema, pairs));
    if (scan_type != TChangelogScanType::NONE &&
        (read_schema.tso_ordinal() < 0 || read_schema.op_ordinal() < 0)) {
        return Status::InvalidArgument("Changelog scan requires TSO and OP columns");
    }
    if (scan_type == TChangelogScanType::MIN_DELTA) {
        // ReadSchema already computed pair coverage for the scan tuple.
        if (!read_schema.changelog_value_pairs_complete()) {
            return Status::InvalidArgument("MIN_DELTA requires complete current and before values");
        }
        for (ColumnId cid = 0; cid < tablet_schema.num_columns(); ++cid) {
            if (static_cast<int32_t>(cid) == tablet_schema.changelog_tso_col_idx() ||
                static_cast<int32_t>(cid) == tablet_schema.changelog_lsn_col_idx() ||
                static_cast<int32_t>(cid) == tablet_schema.changelog_op_col_idx()) {
                continue;
            }
            const auto& column = tablet_schema.column(cid);
            const int32_t ordinal = read_schema.ordinal_by_uid(column.unique_id());
            // Even an unprojected value may change: comparing only v1 would incorrectly
            // suppress an UPDATE that changed v2. Require the entire original value shape.
            const auto storage_type = remove_nullable(column.get_vec_type());
            if (ordinal < 0 || static_cast<size_t>(ordinal) >= read_schema.num_block_columns() ||
                !remove_nullable(read_schema.data_type(ordinal))->equals(*storage_type) ||
                remove_nullable(read_schema.data_type(ordinal))->get_name() !=
                        storage_type->get_name()) {
                return Status::InvalidArgument(
                        "MIN_DELTA requires complete current and before values: column uid {}",
                        column.unique_id());
            }
        }
    }
    return Status::OK();
}

bool OlapScanner::is_pruned_by_runtime_filter() const {
    DCHECK(_local_state != nullptr);
    auto* olap_local_state = assert_cast<OlapScanLocalState*>(_local_state);
    return olap_local_state->_is_tablet_pruned_by_runtime_filter(
            _tablet_reader_params.tablet->partition_id(), _bucket_seq, _bucket_num);
}

void OlapScanner::release_unopened_resources() {
    DORIS_CHECK(!_is_open);

    _tablet_reader.reset();
    _tablet_reader_params = TabletReader::ReaderParams {};
    _common_expr_ctxs_push_down.clear();
    _virtual_column_exprs.clear();
    _score_runtime.reset();
    _ann_topn_runtime.reset();

    Scanner::release_unopened_resources();
}

doris::TabletStorageType OlapScanner::get_storage_type() {
    if (config::is_cloud_mode()) {
        // we don't have cold storage in cloud mode, all storage is treated as local
        return doris::TabletStorageType::STORAGE_TYPE_LOCAL;
    }
    int local_reader = 0;
    for (const auto& reader : _tablet_reader_params.rs_splits) {
        local_reader += reader.rs_reader->rowset()->is_local();
    }
    int total_reader = _tablet_reader_params.rs_splits.size();

    if (local_reader == total_reader) {
        return doris::TabletStorageType::STORAGE_TYPE_LOCAL;
    } else if (local_reader == 0) {
        return doris::TabletStorageType::STORAGE_TYPE_REMOTE;
    }
    return doris::TabletStorageType::STORAGE_TYPE_REMOTE_AND_LOCAL;
}

Status OlapScanner::get_block_after_projects(RuntimeState* state, Block* block, bool* eos) {
    if (!static_cast<OlapScanLocalState*>(_local_state)->coalesce_string_runs() ||
        _shared_scan_limit != nullptr || _limit >= 0 || _total_rf_num != 0) {
        return Scanner::get_block_after_projects(state, block, eos);
    }

    // A direct scan with an identity slot projection can forward storage
    // constants. Never reuse a constant as a writable destination.
    auto read = [&](Block* out) {
        if (out->columns() == 1 && is_column_const(*out->get_by_position(0).column)) {
            out->clear();
        }
        return _tablet_reader_params.allow_constant_string_blocks
                       ? get_block(state, out, eos)
                       : Scanner::get_block_after_projects(state, out, eos);
    };
    if (_pending_run_block.rows() != 0) {
        block->swap(_pending_run_block);
    } else {
        RETURN_IF_ERROR(read(block));
    }
    StringRef key;
    if (*eos || block->columns() != 1 || block->rows() < 2 ||
        !uniform_string_key(block->get_by_position(0).column.get(), key)) {
        return Status::OK();
    }

    // Bound work per scheduler invocation. Retain the first different block
    // for the next call, preserving the order and multiplicity of all rows.
    size_t rows = block->rows();
    for (int i = 1; i < 16 && !*eos && !_should_stop; ++i) {
        RETURN_IF_ERROR(read(&_pending_run_block));
        if (_pending_run_block.rows() == 0) {
            break;
        }
        StringRef next;
        if (!uniform_string_key(_pending_run_block.get_by_position(0).column.get(), next) ||
            key != next) {
            *eos = false;
            break;
        }
        rows += _pending_run_block.rows();
        _pending_run_block.clear_column_data();
    }
    auto& column = block->get_by_position(0).column;
    if (const auto* constant = check_and_get_column<ColumnConst>(column.get())) {
        column = ColumnConst::create(constant->get_data_column_ptr(), rows);
    } else {
        column = ColumnConst::create(column->cut(0, 1), rows);
    }
    return Status::OK();
}

Status OlapScanner::_get_block_impl(RuntimeState* state, Block* block, bool* eof) {
    // Read one block from block reader
    // ATTN: Here we need to let the _get_block_impl method guarantee the semantics of the interface,
    // that is, eof can be set to true only when the returned block is empty.
    RETURN_IF_ERROR(_tablet_reader->next_block_with_aggregation(block, eof));
    if (block->rows() > 0) {
        _tablet_reader_params.tablet->read_block_count.fetch_add(1, std::memory_order_relaxed);
        *eof = false;
    }
#ifndef NDEBUG
    RETURN_IF_ERROR(_check_ann_cache_hit_debug_points(_tablet_reader->stats()));
#endif
    return Status::OK();
}

Status OlapScanner::close(RuntimeState* state) {
    if (!_try_close()) {
        return Status::OK();
    }
    RETURN_IF_ERROR(Scanner::close(state));
    return Status::OK();
}

void OlapScanner::update_realtime_counters() {
    if (!_has_prepared) {
        // Counter update need prepare successfully, or it maybe core. For example, olap scanner
        // will open tablet reader during prepare, if not prepare successfully, tablet reader == nullptr.
        return;
    }
    OlapScanLocalState* local_state = static_cast<OlapScanLocalState*>(_local_state);
    const OlapReaderStatistics& stats = _tablet_reader->stats();
    if (stats.read_ahead_stats != nullptr) {
        stats.read_ahead_stats->update_profile(local_state->_segment_profile.get());
    }
    COUNTER_UPDATE(local_state->_read_compressed_counter, stats.compressed_bytes_read);
    COUNTER_UPDATE(local_state->_read_uncompressed_counter, stats.uncompressed_bytes_read);
    COUNTER_UPDATE(local_state->_scan_bytes, stats.uncompressed_bytes_read);
    COUNTER_UPDATE(local_state->_scan_rows, stats.raw_rows_read);

    // Make sure the scan bytes and scan rows counter in audit log is the same as the counter in
    // doris metrics.
    // ScanBytes is the uncompressed bytes read from local + remote
    // bytes_read_from_local is the compressed bytes read from local
    // bytes_read_from_remote is the compressed bytes read from remote
    // scan bytes > bytes_read_from_local + bytes_read_from_remote
    _state->get_query_ctx()->resource_ctx()->io_context()->update_scan_rows(stats.raw_rows_read);
    _state->get_query_ctx()->resource_ctx()->io_context()->update_scan_bytes(
            stats.uncompressed_bytes_read);

    const auto bytes_read_from_local_delta =
            stats.file_cache_stats.bytes_read_from_local - _last_updated_bytes_read_from_local;
    const auto bytes_read_from_remote_delta =
            stats.file_cache_stats.bytes_read_from_remote - _last_updated_bytes_read_from_remote;
    const auto bytes_write_into_cache_delta =
            stats.file_cache_stats.bytes_write_into_cache - _last_updated_bytes_write_into_cache;

    // A page-cache-only batch has no new FileCache reads even after earlier cache I/O.
    // Use its compressed bytes for local accounting, not the reader's cumulative cache bytes.
    if (bytes_read_from_local_delta == 0 && bytes_read_from_remote_delta == 0) {
        _state->get_query_ctx()->resource_ctx()->io_context()->update_scan_bytes_from_local_storage(
                stats.compressed_bytes_read);
        DorisMetrics::instance()->query_scan_bytes_from_local->increment(
                stats.compressed_bytes_read);
    } else {
        _state->get_query_ctx()->resource_ctx()->io_context()->update_scan_bytes_from_local_storage(
                bytes_read_from_local_delta);
        _state->get_query_ctx()
                ->resource_ctx()
                ->io_context()
                ->update_scan_bytes_from_remote_storage(bytes_read_from_remote_delta);

        DorisMetrics::instance()->query_scan_bytes_from_local->increment(
                bytes_read_from_local_delta);
        DorisMetrics::instance()->query_scan_bytes_from_remote->increment(
                bytes_read_from_remote_delta);
    }

    COUNTER_UPDATE(local_state->_bytes_scanned_from_cache, bytes_read_from_local_delta);
    COUNTER_UPDATE(local_state->_bytes_scanned_from_remote, bytes_read_from_remote_delta);
    COUNTER_UPDATE(local_state->_bytes_write_into_cache, bytes_write_into_cache_delta);
    _state->get_query_ctx()->resource_ctx()->io_context()->update_bytes_write_into_cache(
            bytes_write_into_cache_delta);

    _tablet_reader->mutable_stats()->compressed_bytes_read = 0;
    _tablet_reader->mutable_stats()->uncompressed_bytes_read = 0;
    _tablet_reader->mutable_stats()->raw_rows_read = 0;
    _last_updated_bytes_read_from_local = stats.file_cache_stats.bytes_read_from_local;
    _last_updated_bytes_read_from_remote = stats.file_cache_stats.bytes_read_from_remote;
    _last_updated_bytes_write_into_cache = stats.file_cache_stats.bytes_write_into_cache;
}

void OlapScanner::_collect_profile_before_close() {
    //  Please don't directly enable the profile here, we need to set QueryStatistics using the counter inside.
    if (_has_updated_counter) {
        return;
    }
    _has_updated_counter = true;
    _tablet_reader->update_profile(_profile);

    Scanner::_collect_profile_before_close();

    // Update counters for OlapScanner
    // Update counters from tablet reader's stats
    auto& stats = _tablet_reader->stats();
    auto* local_state = (OlapScanLocalState*)_local_state;
    COUNTER_UPDATE(local_state->_io_timer, stats.io_ns);
    COUNTER_UPDATE(local_state->_read_compressed_counter, stats.compressed_bytes_read);
    COUNTER_UPDATE(local_state->_scan_bytes, stats.uncompressed_bytes_read);
    COUNTER_UPDATE(local_state->_decompressor_timer, stats.decompress_ns);
    COUNTER_UPDATE(local_state->_read_uncompressed_counter, stats.uncompressed_bytes_read);
    COUNTER_UPDATE(local_state->_block_load_timer, stats.block_load_ns);
    COUNTER_UPDATE(local_state->_block_load_counter, stats.blocks_load);
    COUNTER_UPDATE(local_state->_block_fetch_timer, stats.block_fetch_ns);
    COUNTER_UPDATE(local_state->_delete_bitmap_get_agg_timer, stats.delete_bitmap_get_agg_ns);
    COUNTER_UPDATE(local_state->_scan_rows, stats.raw_rows_read);
    COUNTER_UPDATE(local_state->_vec_cond_timer, stats.vec_cond_ns);
    COUNTER_UPDATE(local_state->_short_cond_timer, stats.short_cond_ns);
    COUNTER_UPDATE(local_state->_expr_filter_timer, stats.expr_filter_ns);
    COUNTER_UPDATE(local_state->_block_init_timer, stats.block_init_ns);
    COUNTER_UPDATE(local_state->_block_init_seek_timer, stats.block_init_seek_ns);
    COUNTER_UPDATE(local_state->_block_init_seek_counter, stats.block_init_seek_num);
    COUNTER_UPDATE(local_state->_segment_generate_row_range_by_keys_timer,
                   stats.generate_row_ranges_by_keys_ns);
    COUNTER_UPDATE(local_state->_segment_generate_row_range_by_column_conditions_timer,
                   stats.generate_row_ranges_by_column_conditions_ns);
    COUNTER_UPDATE(local_state->_segment_generate_row_range_by_bf_timer,
                   stats.generate_row_ranges_by_bf_ns);
    COUNTER_UPDATE(local_state->_collect_iterator_merge_next_timer,
                   stats.collect_iterator_merge_next_timer);
    COUNTER_UPDATE(local_state->_segment_generate_row_range_by_zonemap_timer,
                   stats.generate_row_ranges_by_zonemap_ns);
    COUNTER_UPDATE(local_state->_segment_generate_row_range_by_dict_timer,
                   stats.generate_row_ranges_by_dict_ns);
    COUNTER_UPDATE(local_state->_predicate_column_read_timer, stats.predicate_column_read_ns);
    COUNTER_UPDATE(local_state->_non_predicate_column_read_timer, stats.non_predicate_read_ns);
    COUNTER_UPDATE(local_state->_predicate_column_read_seek_timer,
                   stats.predicate_column_read_seek_ns);
    COUNTER_UPDATE(local_state->_predicate_column_read_seek_counter,
                   stats.predicate_column_read_seek_num);
    COUNTER_UPDATE(local_state->_lazy_read_timer, stats.lazy_read_ns);
    COUNTER_UPDATE(local_state->_lazy_read_pruned_timer, stats.lazy_read_pruned_ns);
    COUNTER_UPDATE(local_state->_lazy_read_seek_timer, stats.block_lazy_read_seek_ns);
    COUNTER_UPDATE(local_state->_lazy_read_seek_counter, stats.block_lazy_read_seek_num);
    COUNTER_UPDATE(local_state->_output_col_timer, stats.output_col_ns);
    COUNTER_UPDATE(local_state->_rows_vec_cond_filtered_counter, stats.rows_vec_cond_filtered);
    COUNTER_UPDATE(local_state->_rows_short_circuit_cond_filtered_counter,
                   stats.rows_short_circuit_cond_filtered);
    COUNTER_UPDATE(local_state->_rows_expr_cond_filtered_counter, stats.rows_expr_cond_filtered);
    COUNTER_UPDATE(local_state->_rows_vec_cond_input_counter, stats.vec_cond_input_rows);
    COUNTER_UPDATE(local_state->_rows_short_circuit_cond_input_counter,
                   stats.short_circuit_cond_input_rows);
    COUNTER_UPDATE(local_state->_rows_expr_cond_input_counter, stats.expr_cond_input_rows);
    COUNTER_UPDATE(local_state->_stats_filtered_counter, stats.rows_stats_filtered);
    COUNTER_UPDATE(local_state->_stats_rp_filtered_counter, stats.rows_stats_rp_filtered);
    COUNTER_UPDATE(local_state->_expr_zonemap_filtered_segment_counter,
                   stats.expr_zonemap_filtered_segments);
    COUNTER_UPDATE(local_state->_expr_zonemap_filtered_page_counter,
                   stats.expr_zonemap_filtered_pages);
    COUNTER_UPDATE(local_state->_expr_zonemap_unusable_counter, stats.expr_zonemap_unusable_evals);
    COUNTER_UPDATE(local_state->_in_zonemap_point_check_counter,
                   stats.in_zonemap_point_check_count);
    COUNTER_UPDATE(local_state->_in_zonemap_range_only_counter, stats.in_zonemap_range_only_count);
    COUNTER_UPDATE(local_state->_dict_filtered_counter, stats.segment_dict_filtered);
    COUNTER_UPDATE(local_state->_bf_filtered_counter, stats.rows_bf_filtered);
    COUNTER_UPDATE(local_state->_del_filtered_counter, stats.rows_del_filtered);
    COUNTER_UPDATE(local_state->_del_filtered_counter, stats.rows_del_by_bitmap);
    COUNTER_UPDATE(local_state->_del_filtered_counter, stats.rows_vec_del_cond_filtered);
    COUNTER_UPDATE(local_state->_conditions_filtered_counter, stats.rows_conditions_filtered);
    COUNTER_UPDATE(local_state->_key_range_filtered_counter, stats.rows_key_range_filtered);
    COUNTER_UPDATE(local_state->_total_pages_num_counter, stats.total_pages_num);
    COUNTER_UPDATE(local_state->_cached_pages_num_counter, stats.cached_pages_num);
    COUNTER_UPDATE(local_state->_inverted_index_filter_counter, stats.rows_inverted_index_filtered);
    COUNTER_UPDATE(local_state->_inverted_index_filter_timer, stats.inverted_index_filter_timer);
    COUNTER_UPDATE(local_state->_inverted_index_query_cache_hit_counter,
                   stats.inverted_index_query_cache_hit);
    COUNTER_UPDATE(local_state->_inverted_index_query_cache_miss_counter,
                   stats.inverted_index_query_cache_miss);
    COUNTER_UPDATE(local_state->_inverted_index_query_cache_lookup_counter,
                   stats.inverted_index_query_cache_lookup);
    COUNTER_UPDATE(local_state->_inverted_index_query_cache_insert_counter,
                   stats.inverted_index_query_cache_insert);
    COUNTER_UPDATE(local_state->_inverted_index_query_timer, stats.inverted_index_query_timer);
    COUNTER_UPDATE(local_state->_inverted_index_query_null_bitmap_timer,
                   stats.inverted_index_query_null_bitmap_timer);
    COUNTER_UPDATE(local_state->_inverted_index_query_bitmap_copy_timer,
                   stats.inverted_index_query_bitmap_copy_timer);
    COUNTER_UPDATE(local_state->_inverted_index_searcher_open_timer,
                   stats.inverted_index_searcher_open_timer);
    COUNTER_UPDATE(local_state->_inverted_index_searcher_search_timer,
                   stats.inverted_index_searcher_search_timer);
    COUNTER_UPDATE(local_state->_inverted_index_searcher_search_init_timer,
                   stats.inverted_index_searcher_search_init_timer);
    COUNTER_UPDATE(local_state->_inverted_index_searcher_search_exec_timer,
                   stats.inverted_index_searcher_search_exec_timer);
    COUNTER_UPDATE(local_state->_inverted_index_searcher_cache_hit_counter,
                   stats.inverted_index_searcher_cache_hit);
    COUNTER_UPDATE(local_state->_inverted_index_searcher_cache_miss_counter,
                   stats.inverted_index_searcher_cache_miss);
    COUNTER_UPDATE(local_state->_inverted_index_downgrade_count_counter,
                   stats.inverted_index_downgrade_count);
    COUNTER_UPDATE(local_state->_inverted_index_conjuncts_short_circuited_counter,
                   stats.inverted_index_conjuncts_short_circuited);
    COUNTER_UPDATE(local_state->_gram_index_filter_counter, stats.rows_gram_index_filtered);
    COUNTER_UPDATE(local_state->_gram_index_candidate_counter, stats.gram_index_candidate_rows);
    COUNTER_UPDATE(local_state->_gram_index_gate_gave_up_counter, stats.gram_index_gate_gave_up);
    COUNTER_UPDATE(local_state->_inverted_index_analyzer_timer,
                   stats.inverted_index_analyzer_timer);
    COUNTER_UPDATE(local_state->_inverted_index_lookup_timer, stats.inverted_index_lookup_timer);
    local_state->_snii_prx_profile_counters.update(stats);
    COUNTER_UPDATE(local_state->_variant_scan_sparse_column_timer,
                   stats.variant_scan_sparse_column_timer_ns);
    COUNTER_UPDATE(local_state->_variant_scan_sparse_column_bytes,
                   stats.variant_scan_sparse_column_bytes);
    COUNTER_UPDATE(local_state->_variant_fill_path_from_sparse_column_timer,
                   stats.variant_fill_path_from_sparse_column_timer_ns);
    COUNTER_UPDATE(local_state->_variant_subtree_default_iter_count,
                   stats.variant_subtree_default_iter_count);
    COUNTER_UPDATE(local_state->_variant_subtree_leaf_iter_count,
                   stats.variant_subtree_leaf_iter_count);
    COUNTER_UPDATE(local_state->_variant_subtree_hierarchical_iter_count,
                   stats.variant_subtree_hierarchical_iter_count);
    COUNTER_UPDATE(local_state->_variant_subtree_sparse_iter_count,
                   stats.variant_subtree_sparse_iter_count);
    COUNTER_UPDATE(local_state->_variant_doc_value_column_iter_count,
                   stats.variant_doc_value_column_iter_count);

    if (stats.adaptive_batch_size_predict_max_rows > 0) {
        local_state->_adaptive_batch_predict_min_rows_counter->set(
                stats.adaptive_batch_size_predict_min_rows);
        local_state->_adaptive_batch_predict_max_rows_counter->set(
                stats.adaptive_batch_size_predict_max_rows);
    }

    InvertedIndexProfileReporter inverted_index_profile;
    inverted_index_profile.update(local_state->_index_filter_profile.get(),
                                  &stats.inverted_index_stats);

    if (stats.read_ahead_stats != nullptr) {
        stats.read_ahead_stats->update_profile(local_state->_segment_profile.get());
    }

    // Keep the reader totals intact and exclude bytes already reported in realtime.
    // For example, a total of 15 after publishing 10 must add only 5 at close.
    auto file_cache_stats = stats.file_cache_stats;
    file_cache_stats.bytes_read_from_local -= _last_updated_bytes_read_from_local;
    file_cache_stats.bytes_read_from_remote -= _last_updated_bytes_read_from_remote;
    file_cache_stats.bytes_write_into_cache -= _last_updated_bytes_write_into_cache;
    if (has_file_cache_statistics(file_cache_stats)) {
        io::FileCacheProfileReporter cache_profile(local_state->_segment_profile.get());
        cache_profile.update(&file_cache_stats);
        _state->get_query_ctx()->resource_ctx()->io_context()->update_bytes_write_into_cache(
                file_cache_stats.bytes_write_into_cache);
    }
    COUNTER_UPDATE(local_state->_output_index_result_column_timer,
                   stats.output_index_result_column_timer);
    COUNTER_UPDATE(local_state->_filtered_segment_counter, stats.filtered_segment_number);
    COUNTER_UPDATE(local_state->_total_segment_counter, stats.total_segment_number);
    COUNTER_UPDATE(local_state->_condition_cache_lookup_counter,
                   stats.condition_cache_lookup_count);
    COUNTER_UPDATE(local_state->_condition_cache_hit_counter, stats.condition_cache_hit_seg_nums);
    COUNTER_UPDATE(local_state->_condition_cache_filtered_rows_counter,
                   stats.condition_cache_filtered_rows);

    COUNTER_UPDATE(local_state->_tablet_reader_init_timer, stats.tablet_reader_init_timer_ns);
    COUNTER_UPDATE(local_state->_tablet_reader_capture_rs_readers_timer,
                   stats.tablet_reader_capture_rs_readers_timer_ns);
    COUNTER_UPDATE(local_state->_tablet_reader_init_keys_param_timer,
                   stats.tablet_reader_init_keys_param_timer_ns);
    COUNTER_UPDATE(local_state->_tablet_reader_init_orderby_keys_param_timer,
                   stats.tablet_reader_init_orderby_keys_param_timer_ns);
    COUNTER_UPDATE(local_state->_tablet_reader_init_conditions_param_timer,
                   stats.tablet_reader_init_conditions_param_timer_ns);
    COUNTER_UPDATE(local_state->_tablet_reader_init_delete_condition_param_timer,
                   stats.tablet_reader_init_delete_condition_param_timer_ns);
    COUNTER_UPDATE(local_state->_block_reader_vcollect_iter_init_timer,
                   stats.block_reader_vcollect_iter_init_timer_ns);
    COUNTER_UPDATE(local_state->_block_reader_rs_readers_init_timer,
                   stats.block_reader_rs_readers_init_timer_ns);
    COUNTER_UPDATE(local_state->_block_reader_build_heap_init_timer,
                   stats.block_reader_build_heap_init_timer_ns);

    COUNTER_UPDATE(local_state->_rowset_reader_get_segment_iterators_timer,
                   stats.rowset_reader_get_segment_iterators_timer_ns);
    COUNTER_UPDATE(local_state->_rowset_reader_create_iterators_timer,
                   stats.rowset_reader_create_iterators_timer_ns);
    COUNTER_UPDATE(local_state->_rowset_reader_init_iterators_timer,
                   stats.rowset_reader_init_iterators_timer_ns);
    COUNTER_UPDATE(local_state->_rowset_reader_load_segments_timer,
                   stats.rowset_reader_load_segments_timer_ns);

    COUNTER_UPDATE(local_state->_segment_iterator_init_timer, stats.segment_iterator_init_timer_ns);
    COUNTER_UPDATE(local_state->_segment_iterator_init_column_iterators_timer,
                   stats.segment_iterator_init_column_iterators_timer_ns);
    COUNTER_UPDATE(local_state->_segment_iterator_init_index_iterators_timer,
                   stats.segment_iterator_init_index_iterators_timer_ns);
    COUNTER_UPDATE(local_state->_segment_iterator_init_segment_prefetchers_timer,
                   stats.segment_iterator_init_segment_prefetchers_timer_ns);

    COUNTER_UPDATE(local_state->_segment_create_column_readers_timer,
                   stats.segment_create_column_readers_timer_ns);
    COUNTER_UPDATE(local_state->_segment_load_index_timer, stats.segment_load_index_timer_ns);

    // Update metrics
    DorisMetrics::instance()->query_scan_bytes->increment(
            local_state->_read_uncompressed_counter->value());
    DorisMetrics::instance()->query_scan_rows->increment(local_state->_scan_rows->value());
    auto& tablet = _tablet_reader_params.tablet;
    tablet->query_scan_bytes->increment(local_state->_read_uncompressed_counter->value());
    tablet->query_scan_rows->increment(local_state->_scan_rows->value());
    // Timestamp first: the report walk reads the counter and the timestamp without a
    // lock, so the reverse order lets it see a fresh delta paired with a stale timestamp
    // and drop the tablet as inactive.
    tablet->last_query_scan_time_ms.store(UnixMillis(), std::memory_order_relaxed);
    tablet->query_scan_count->increment(1);

    COUNTER_UPDATE(local_state->_ann_range_search_filter_counter,
                   stats.rows_ann_index_range_filtered);
    COUNTER_UPDATE(local_state->_ann_topn_filter_counter, stats.rows_ann_index_topn_filtered);
    COUNTER_UPDATE(local_state->_ann_index_load_costs, stats.ann_index_load_ns);
    COUNTER_UPDATE(local_state->_ann_ivf_on_disk_load_costs, stats.ann_ivf_on_disk_load_ns);
    COUNTER_UPDATE(local_state->_ann_ivf_on_disk_cache_hit_cnt,
                   stats.ann_ivf_on_disk_cache_hit_cnt);
    COUNTER_UPDATE(local_state->_ann_ivf_on_disk_cache_miss_cnt,
                   stats.ann_ivf_on_disk_cache_miss_cnt);
    COUNTER_UPDATE(local_state->_ann_range_search_costs, stats.ann_index_range_search_ns);
    COUNTER_UPDATE(local_state->_ann_range_search_cnt, stats.ann_index_range_search_cnt);
    COUNTER_UPDATE(local_state->_ann_range_engine_search_costs, stats.ann_range_engine_search_ns);
    // Engine prepare before search
    COUNTER_UPDATE(local_state->_ann_range_pre_process_costs, stats.ann_range_pre_process_ns);
    // Post process parent: Doris result process + engine convert
    COUNTER_UPDATE(local_state->_ann_range_post_process_costs,
                   stats.ann_range_result_convert_ns + stats.ann_range_engine_convert_ns);
    // Engine convert (child under post-process)
    COUNTER_UPDATE(local_state->_ann_range_engine_convert_costs, stats.ann_range_engine_convert_ns);
    // Doris-side result convert (child under post-process)
    COUNTER_UPDATE(local_state->_ann_range_result_convert_costs, stats.ann_range_result_convert_ns);

    COUNTER_UPDATE(local_state->_ann_topn_search_costs, stats.ann_topn_search_ns);
    COUNTER_UPDATE(local_state->_ann_topn_search_cnt, stats.ann_index_topn_search_cnt);
    COUNTER_UPDATE(local_state->_ann_cache_hit_cnt, stats.ann_index_cache_hits);
    COUNTER_UPDATE(local_state->_ann_range_cache_hit_cnt, stats.ann_index_range_cache_hits);

    // Detailed ANN timers
    // ANN TopN timers with hierarchy
    // Engine search time (FAISS)
    COUNTER_UPDATE(local_state->_ann_topn_engine_search_costs,
                   stats.ann_index_topn_engine_search_ns);
    // Engine prepare time (allocations/buffer setup before search)
    COUNTER_UPDATE(local_state->_ann_topn_pre_process_costs,
                   stats.ann_index_topn_engine_prepare_ns);
    // Post process parent includes Doris result processing + engine convert
    COUNTER_UPDATE(local_state->_ann_topn_post_process_costs,
                   stats.ann_index_topn_result_process_ns + stats.ann_index_topn_engine_convert_ns);
    // Engine-side conversion time inside FAISS wrappers (child under post-process)
    COUNTER_UPDATE(local_state->_ann_topn_engine_convert_costs,
                   stats.ann_index_topn_engine_convert_ns);

    // Doris-side result convert costs (show separately as another child counter); use pure process time
    COUNTER_UPDATE(local_state->_ann_topn_result_convert_costs,
                   stats.ann_index_topn_result_process_ns);

    COUNTER_UPDATE(local_state->_ann_fallback_brute_force_cnt, stats.ann_fall_back_brute_force_cnt);
    COUNTER_UPDATE(local_state->_ann_topn_fallback_by_small_candidate_cnt,
                   stats.ann_topn_fallback_by_small_candidate_cnt);
    COUNTER_UPDATE(local_state->_ann_topn_fallback_small_candidate_rows,
                   stats.ann_topn_fallback_small_candidate_rows);
    COUNTER_UPDATE(local_state->_ann_range_fallback_by_small_candidate_cnt,
                   stats.ann_range_fallback_by_small_candidate_cnt);
    COUNTER_UPDATE(local_state->_ann_range_fallback_small_candidate_rows,
                   stats.ann_range_fallback_small_candidate_rows);

    // Overhead counter removed; precise instrumentation is reported via engine_prepare above.
}

#ifndef NDEBUG
Status OlapScanner::_check_ann_cache_hit_debug_points(const OlapReaderStatistics& stats) {
    DBUG_EXECUTE_IF("olap_scanner.ann_topn_cache_hits", {
        auto expected_hits = dp->param<int32_t>("expected_hits", -1);
        auto min_hits = dp->param<int32_t>("min_hits", -1);
        if (expected_hits >= 0 && stats.ann_index_cache_hits != expected_hits) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>(
                    "ann_index_cache_hits: {} not equal to expected: {}",
                    stats.ann_index_cache_hits, expected_hits);
        }
        if (min_hits >= 0 && stats.ann_index_cache_hits < min_hits) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>(
                    "ann_index_cache_hits: {} less than expected min: {}",
                    stats.ann_index_cache_hits, min_hits);
        }
    })
    DBUG_EXECUTE_IF("olap_scanner.ann_range_cache_hits", {
        auto expected_hits = dp->param<int32_t>("expected_hits", -1);
        auto min_hits = dp->param<int32_t>("min_hits", -1);
        if (expected_hits >= 0 && stats.ann_index_range_cache_hits != expected_hits) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>(
                    "ann_index_range_cache_hits: {} not equal to expected: {}",
                    stats.ann_index_range_cache_hits, expected_hits);
        }
        if (min_hits >= 0 && stats.ann_index_range_cache_hits < min_hits) {
            return Status::Error<ErrorCode::INTERNAL_ERROR>(
                    "ann_index_range_cache_hits: {} less than expected min: {}",
                    stats.ann_index_range_cache_hits, min_hits);
        }
    })
    return Status::OK();
}
#endif

#include "common/compile_check_avoid_end.h"
} // namespace doris
