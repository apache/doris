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

#pragma once

#include <stdint.h>

#include <shared_mutex>
#include <string>
#include <unordered_set>
#include <utility>

#include "cloud/cloud_tablet.h"
#include "common/status.h"
#include "exec/operator/operator.h"
#include "exec/operator/scan_operator.h"
#include "exec/runtime_filter/runtime_filter_bucket_pruner.h"
#include "runtime/runtime_profile.h"
#include "storage/index/inverted/snii/snii_prx_profile.h"
#include "storage/olap_scan_common.h"
#include "storage/tablet/tablet_reader.h"

namespace doris {
class OlapScanner;
class QueryCacheRuntime;
struct QueryCacheInstanceDecision;
} // namespace doris

namespace doris {

class OlapScanOperatorX;
class OlapScanLocalState final : public ScanLocalState<OlapScanLocalState> {
public:
    using Parent = OlapScanOperatorX;
    using Base = ScanLocalState<OlapScanLocalState>;
    ENABLE_FACTORY_CREATOR(OlapScanLocalState);
    OlapScanLocalState(RuntimeState* state, OperatorXBase* parent) : Base(state, parent) {}
    Status init(RuntimeState* state, LocalStateInfo& info) override;
    Status prepare(RuntimeState* state) override;
    TOlapScanNode& olap_scan_node() const;

    std::string name_suffix() const override {
        if (_parent->nereids_id() == -1) {
            return fmt::format("(id={}, table_name={})", _parent->node_id(),
                               olap_scan_node().table_name);
        }
        return fmt::format("(nereids_id={}, id={}, table_name={})", _parent->nereids_id(),
                           _parent->node_id(), olap_scan_node().table_name);
    }
    std::vector<Dependency*> execution_dependencies() override {
        if (!_cloud_tablet_dependency) {
            return Base::execution_dependencies();
        }
        std::vector<Dependency*> res = Base::execution_dependencies();
        res.push_back(_cloud_tablet_dependency.get());
        return res;
    }

    Status open(RuntimeState* state) override;

private:
    friend class OlapScanner;

    Status _sync_cloud_tablets(RuntimeState* state);
    void set_scan_ranges(RuntimeState* state,
                         const std::vector<TScanRangeParams>& scan_ranges) override;
    Status _init_profile() override;
    Status _process_conjuncts(RuntimeState* state) override;
    Status _on_runtime_filter_update(const VExprContextSPtrs& new_conjuncts) override;
    bool _is_key_column(const std::string& col_name) override;

    bool can_push_down_column_predicate(const SlotDescriptor* slot) override;

    Status _should_push_down_function_filter(VectorizedFnCall* fn_call, VExprContext* expr_ctx,
                                             StringRef* constant_str,
                                             doris::FunctionContext** fn_ctx,
                                             PushDownType& pdt) override;

    PushDownType _should_push_down_bloom_filter() const override {
        return PushDownType::ACCEPTABLE;
    }

    PushDownType _should_push_down_topn_filter() const override { return PushDownType::ACCEPTABLE; }

    PushDownType _should_push_down_is_null_predicate(VectorizedFnCall* fn_call) const override {
        return fn_call->fn().name.function_name == "is_null_pred" ||
                               fn_call->fn().name.function_name == "is_not_null_pred"
                       ? PushDownType::ACCEPTABLE
                       : PushDownType::UNACCEPTABLE;
    }

    PushDownType _should_push_down_in_predicate() const override {
        return PushDownType::ACCEPTABLE;
    }
    PushDownType _should_push_down_binary_predicate(
            VectorizedFnCall* fn_call, VExprContext* expr_ctx, Field& constant_val,
            const std::set<std::string> fn_name) const override;

    bool _should_push_down_common_expr(const VExprSPtr& expr) override;

    enum class ExprStorageFilterCheckMode { HAS_SEGMENT_EVALUABLE_EXPR, HAS_NON_KEY_SLOT };
    bool _check_expr_storage_filter(const VExprSPtr& expr, ExprStorageFilterCheckMode mode);

    bool _storage_no_merge() override;

    bool _read_mor_as_dup();
    // True for MIN_DELTA / DETAIL changelog scans, which read through BlockReader's merge (op
    // synthesis + BEFORE/AFTER split) and thus must keep predicates above the reader. Returns bool
    // to avoid leaking the thrift changelog-scan-type enum into this header.
    bool _is_changelog_merge_scan() const;
    bool _push_down_topn(const RuntimePredicate& predicate) override {
        if (!predicate.target_is_slot(_parent->node_id())) {
            return false;
        }
        if (!olap_scan_node().__isset.columns_desc || olap_scan_node().columns_desc.empty() ||
            olap_scan_node().columns_desc[0].col_unique_id < 0) {
            // Disable topN filter if there is no schema info
            return false;
        }
        return _is_key_column(predicate.get_col_name(_parent->node_id()));
    }

    Status _init_scanners(std::list<ScannerSPtr>* scanners) override;

    void _prune_rowsets_by_tso(const TPaloScanRange& scan_range, TabletReadSource& read_source);

    // Whether each segment should be scanned by a scanner of its own.
    bool _use_scan_parallelism_by_per_segment();

    struct StringPrefixRange {
        std::string lower;
        std::string upper;
        // Exact VARCHAR prefix conjuncts parked out of _conjuncts before normal predicate
        // dispatch. Cleared when _build_key_ranges_and_filters proves scan keys capture
        // [lower, upper) exactly; otherwise dispatched through the normal pushdown path.
        VExprContextSPtrs deferred_exact_conjuncts;
    };
    using StringPrefixRanges = phmap::flat_hash_map<int, StringPrefixRange>;

    Status _try_extract_string_prefix(VExprContext* conjunct, int* slot_id, std::string* lower,
                                      std::string* upper, bool* is_exact, bool* extracted);

    Status _collect_string_prefix_ranges(StringPrefixRanges* prefix_ranges);

    Status _build_key_ranges_and_filters(StringPrefixRanges* prefix_ranges = nullptr);

    Status _dispatch_deferred_conjuncts(RuntimeState* state, StringPrefixRanges* prefix_ranges);

    bool _is_tablet_pruned_by_runtime_filter(int64_t partition_id, int32_t bucket_seq,
                                             int32_t bucket_num) const;

    std::vector<std::unique_ptr<TPaloScanRange>> _scan_ranges;
    bool _has_rf_bucket_prune_metadata = false;
    RuntimeFilterBucketPruner _rf_bucket_pruner;
    std::vector<SyncRowsetStats> _sync_statistics;
    MonotonicStopWatch _sync_cloud_tablets_watcher;
    std::shared_ptr<Dependency> _cloud_tablet_dependency;
    std::atomic<size_t> _pending_tablets_num = 0;
    bool _prepared = false;
    std::future<Status> _cloud_tablet_future;
    std::atomic_bool _sync_tablet = false;
    std::vector<std::unique_ptr<doris::OlapScanRange>> _cond_ranges;
    OlapScanKeys _scan_keys;
    // If column id in this set, indicate that we need to read data after index filtering
    std::set<int32_t> _output_column_ids;

    std::unique_ptr<RuntimeProfile> _segment_profile;
    RuntimeProfile::Counter* _bytes_scanned_from_cache = nullptr;
    RuntimeProfile::Counter* _bytes_scanned_from_remote = nullptr;
    RuntimeProfile::Counter* _bytes_write_into_cache = nullptr;
    std::unique_ptr<RuntimeProfile> _index_filter_profile;
    snii::SniiPrxRuntimeProfileCounters _snii_prx_profile_counters;

    RuntimeProfile::Counter* _condition_cache_lookup_counter = nullptr;
    RuntimeProfile::Counter* _tablet_counter = nullptr;
    RuntimeProfile::Counter* _buckets_pruned_by_rf_counter = nullptr;
    RuntimeProfile::Counter* _key_range_counter = nullptr;
    RuntimeProfile::Counter* _reader_init_timer = nullptr;
    RuntimeProfile::Counter* _scanner_init_timer = nullptr;
    RuntimeProfile::Counter* _rowset_tso_prune_timer = nullptr;
    RuntimeProfile::Counter* _rowsets_pruned_by_tso_counter = nullptr;
    RuntimeProfile::Counter* _segments_pruned_by_tso_counter = nullptr;
    RuntimeProfile::Counter* _tablets_pruned_by_tso_counter = nullptr;
    RuntimeProfile::Counter* _process_conjunct_timer = nullptr;

    RuntimeProfile::Counter* _io_timer = nullptr;
    RuntimeProfile::Counter* _read_compressed_counter = nullptr;
    RuntimeProfile::Counter* _decompressor_timer = nullptr;
    RuntimeProfile::Counter* _read_uncompressed_counter = nullptr;

    RuntimeProfile::Counter* _rows_vec_cond_filtered_counter = nullptr;
    RuntimeProfile::Counter* _rows_short_circuit_cond_filtered_counter = nullptr;
    RuntimeProfile::Counter* _rows_expr_cond_filtered_counter = nullptr;
    RuntimeProfile::Counter* _rows_vec_cond_input_counter = nullptr;
    RuntimeProfile::Counter* _rows_short_circuit_cond_input_counter = nullptr;
    RuntimeProfile::Counter* _rows_expr_cond_input_counter = nullptr;
    RuntimeProfile::Counter* _vec_cond_timer = nullptr;
    RuntimeProfile::Counter* _short_cond_timer = nullptr;
    RuntimeProfile::Counter* _expr_filter_timer = nullptr;
    RuntimeProfile::Counter* _output_col_timer = nullptr;

    RuntimeProfile::Counter* _stats_filtered_counter = nullptr;
    RuntimeProfile::Counter* _stats_rp_filtered_counter = nullptr;
    // Number of whole segments skipped by expression ZoneMap evaluation.
    RuntimeProfile::Counter* _expr_zonemap_filtered_segment_counter = nullptr;
    // Number of pages skipped by expression ZoneMap evaluation after page index ranges are built.
    RuntimeProfile::Counter* _expr_zonemap_filtered_page_counter = nullptr;
    // Number of expression ZoneMap evaluations that reached the evaluator but could not use the
    // current ZoneMap context, such as missing slot/page ZoneMap or unusable range statistics.
    RuntimeProfile::Counter* _expr_zonemap_unusable_counter = nullptr;
    // Number of IN-predicate ZoneMap evaluations that used per-value point checks.
    RuntimeProfile::Counter* _in_zonemap_point_check_counter = nullptr;
    // Number of IN-predicate ZoneMap evaluations that fell back to min/max range overlap only.
    RuntimeProfile::Counter* _in_zonemap_range_only_counter = nullptr;
    RuntimeProfile::Counter* _bf_filtered_counter = nullptr;
    RuntimeProfile::Counter* _dict_filtered_counter = nullptr;
    RuntimeProfile::Counter* _del_filtered_counter = nullptr;
    RuntimeProfile::Counter* _conditions_filtered_counter = nullptr;
    RuntimeProfile::Counter* _key_range_filtered_counter = nullptr;

    RuntimeProfile::Counter* _block_fetch_timer = nullptr;
    RuntimeProfile::Counter* _delete_bitmap_get_agg_timer = nullptr;
    RuntimeProfile::Counter* _sync_rowset_timer = nullptr;
    RuntimeProfile::Counter* _sync_rowset_get_remote_tablet_meta_rpc_timer = nullptr;
    RuntimeProfile::Counter* _sync_rowset_tablet_meta_cache_hit = nullptr;
    RuntimeProfile::Counter* _sync_rowset_tablet_meta_cache_miss = nullptr;
    RuntimeProfile::Counter* _sync_rowset_tablets_rowsets_total_num = nullptr;
    RuntimeProfile::Counter* _sync_rowset_get_remote_rowsets_num = nullptr;
    RuntimeProfile::Counter* _sync_rowset_get_remote_rowsets_rpc_timer = nullptr;
    RuntimeProfile::Counter* _sync_rowset_get_local_delete_bitmap_rowsets_num = nullptr;
    RuntimeProfile::Counter* _sync_rowset_get_remote_delete_bitmap_rowsets_num = nullptr;
    RuntimeProfile::Counter* _sync_rowset_get_remote_delete_bitmap_key_count = nullptr;
    RuntimeProfile::Counter* _sync_rowset_get_remote_delete_bitmap_bytes = nullptr;
    RuntimeProfile::Counter* _sync_rowset_get_remote_delete_bitmap_rpc_timer = nullptr;
    RuntimeProfile::Counter* _sync_rowset_bthread_schedule_wait_timer = nullptr;
    RuntimeProfile::Counter* _sync_rowset_meta_lock_wait_timer = nullptr;
    RuntimeProfile::Counter* _sync_rowset_sync_meta_lock_wait_timer = nullptr;
    RuntimeProfile::Counter* _block_load_timer = nullptr;
    RuntimeProfile::Counter* _block_load_counter = nullptr;
    // Add more detail seek timer and counter profile
    // Read process is split into 3 stages: init, first read, lazy read
    RuntimeProfile::Counter* _block_init_timer = nullptr;
    RuntimeProfile::Counter* _block_init_seek_timer = nullptr;
    RuntimeProfile::Counter* _block_init_seek_counter = nullptr;
    RuntimeProfile::Counter* _segment_generate_row_range_by_keys_timer = nullptr;
    RuntimeProfile::Counter* _segment_generate_row_range_by_column_conditions_timer = nullptr;
    RuntimeProfile::Counter* _segment_generate_row_range_by_bf_timer = nullptr;
    RuntimeProfile::Counter* _collect_iterator_merge_next_timer = nullptr;
    RuntimeProfile::Counter* _segment_generate_row_range_by_zonemap_timer = nullptr;
    RuntimeProfile::Counter* _segment_generate_row_range_by_dict_timer = nullptr;
    RuntimeProfile::Counter* _predicate_column_read_timer = nullptr;
    RuntimeProfile::Counter* _non_predicate_column_read_timer = nullptr;
    RuntimeProfile::Counter* _predicate_column_read_seek_timer = nullptr;
    RuntimeProfile::Counter* _predicate_column_read_seek_counter = nullptr;
    RuntimeProfile::Counter* _lazy_read_timer = nullptr;
    RuntimeProfile::Counter* _lazy_read_seek_timer = nullptr;
    RuntimeProfile::Counter* _lazy_read_seek_counter = nullptr;
    RuntimeProfile::Counter* _lazy_read_pruned_timer = nullptr;

    // total pages read
    // used by segment v2
    RuntimeProfile::Counter* _total_pages_num_counter = nullptr;
    // page read from cache
    // used by segment v2
    RuntimeProfile::Counter* _cached_pages_num_counter = nullptr;

    RuntimeProfile::Counter* _statistics_collect_timer = nullptr;
    RuntimeProfile::Counter* _inverted_index_filter_counter = nullptr;
    RuntimeProfile::Counter* _inverted_index_filter_timer = nullptr;
    RuntimeProfile::Counter* _inverted_index_query_null_bitmap_timer = nullptr;
    RuntimeProfile::Counter* _inverted_index_query_cache_hit_counter = nullptr;
    RuntimeProfile::Counter* _inverted_index_query_cache_miss_counter = nullptr;
    RuntimeProfile::Counter* _inverted_index_query_cache_lookup_counter = nullptr;
    RuntimeProfile::Counter* _inverted_index_query_cache_insert_counter = nullptr;
    RuntimeProfile::Counter* _inverted_index_query_timer = nullptr;
    RuntimeProfile::Counter* _inverted_index_query_bitmap_copy_timer = nullptr;
    RuntimeProfile::Counter* _inverted_index_searcher_open_timer = nullptr;
    RuntimeProfile::Counter* _inverted_index_searcher_search_timer = nullptr;
    RuntimeProfile::Counter* _inverted_index_searcher_search_init_timer = nullptr;
    RuntimeProfile::Counter* _inverted_index_searcher_search_exec_timer = nullptr;
    RuntimeProfile::Counter* _inverted_index_searcher_cache_hit_counter = nullptr;
    RuntimeProfile::Counter* _inverted_index_searcher_cache_miss_counter = nullptr;
    RuntimeProfile::Counter* _inverted_index_downgrade_count_counter = nullptr;
    RuntimeProfile::Counter* _inverted_index_conjuncts_short_circuited_counter = nullptr;
    // Approximate (gram) index: rows pruned / candidate rows left for expression re-verification.
    RuntimeProfile::Counter* _gram_index_filter_counter = nullptr;
    RuntimeProfile::Counter* _gram_index_candidate_counter = nullptr;
    RuntimeProfile::Counter* _gram_index_gate_gave_up_counter = nullptr;
    RuntimeProfile::Counter* _inverted_index_analyzer_timer = nullptr;
    RuntimeProfile::Counter* _inverted_index_lookup_timer = nullptr;

    RuntimeProfile::Counter* _ann_topn_filter_counter = nullptr;
    // topn_search_costs = index_load_costs + engine_search_costs + pre_process_costs + post_process_costs
    RuntimeProfile::Counter* _ann_topn_search_costs = nullptr;
    RuntimeProfile::Counter* _ann_topn_search_cnt = nullptr;
    RuntimeProfile::Counter* _ann_cache_hit_cnt = nullptr;
    RuntimeProfile::Counter* _ann_range_cache_hit_cnt = nullptr;

    RuntimeProfile::Counter* _ann_index_load_costs = nullptr;
    RuntimeProfile::Counter* _ann_ivf_on_disk_load_costs = nullptr;
    RuntimeProfile::Counter* _ann_ivf_on_disk_cache_hit_cnt = nullptr;
    RuntimeProfile::Counter* _ann_ivf_on_disk_cache_miss_cnt = nullptr;
    RuntimeProfile::Counter* _ann_topn_pre_process_costs = nullptr;
    RuntimeProfile::Counter* _ann_topn_engine_search_costs = nullptr;
    RuntimeProfile::Counter* _ann_topn_post_process_costs = nullptr;
    // post_process_costs = engine_convert_costs + result_convert_costs
    RuntimeProfile::Counter* _ann_topn_engine_convert_costs = nullptr;
    RuntimeProfile::Counter* _ann_topn_result_convert_costs = nullptr;

    RuntimeProfile::Counter* _ann_range_search_filter_counter = nullptr;
    // range_Search_costs = index_load_costs + engine_search_costs + pre_process_costs + post_process_costs
    RuntimeProfile::Counter* _ann_range_search_costs = nullptr;
    RuntimeProfile::Counter* _ann_range_search_cnt = nullptr;

    RuntimeProfile::Counter* _ann_range_pre_process_costs = nullptr;
    RuntimeProfile::Counter* _ann_range_engine_search_costs = nullptr;
    RuntimeProfile::Counter* _ann_range_post_process_costs = nullptr;

    RuntimeProfile::Counter* _ann_range_engine_convert_costs = nullptr;
    RuntimeProfile::Counter* _ann_range_result_convert_costs = nullptr;

    RuntimeProfile::Counter* _ann_fallback_brute_force_cnt = nullptr;
    RuntimeProfile::Counter* _ann_topn_fallback_by_small_candidate_cnt = nullptr;
    RuntimeProfile::Counter* _ann_topn_fallback_small_candidate_rows = nullptr;
    RuntimeProfile::Counter* _ann_range_fallback_by_small_candidate_cnt = nullptr;
    RuntimeProfile::Counter* _ann_range_fallback_small_candidate_rows = nullptr;

    RuntimeProfile::Counter* _output_index_result_column_timer = nullptr;

    // number of segment filtered by column stat when creating seg iterator
    RuntimeProfile::Counter* _filtered_segment_counter = nullptr;
    // total number of segment related to this scan node
    RuntimeProfile::Counter* _total_segment_counter = nullptr;

    // timer about tablet reader
    RuntimeProfile::Counter* _tablet_reader_init_timer = nullptr;
    RuntimeProfile::Counter* _tablet_reader_capture_rs_readers_timer = nullptr;
    RuntimeProfile::Counter* _tablet_reader_init_keys_param_timer = nullptr;
    RuntimeProfile::Counter* _tablet_reader_init_orderby_keys_param_timer = nullptr;
    RuntimeProfile::Counter* _tablet_reader_init_conditions_param_timer = nullptr;
    RuntimeProfile::Counter* _tablet_reader_init_delete_condition_param_timer = nullptr;

    // timer about block reader
    RuntimeProfile::Counter* _block_reader_vcollect_iter_init_timer = nullptr;
    RuntimeProfile::Counter* _block_reader_rs_readers_init_timer = nullptr;
    RuntimeProfile::Counter* _block_reader_build_heap_init_timer = nullptr;

    RuntimeProfile::Counter* _rowset_reader_get_segment_iterators_timer = nullptr;
    RuntimeProfile::Counter* _rowset_reader_create_iterators_timer = nullptr;
    RuntimeProfile::Counter* _rowset_reader_init_iterators_timer = nullptr;
    RuntimeProfile::Counter* _rowset_reader_load_segments_timer = nullptr;

    RuntimeProfile::Counter* _segment_iterator_init_timer = nullptr;
    RuntimeProfile::Counter* _segment_iterator_init_column_iterators_timer = nullptr;
    RuntimeProfile::Counter* _segment_iterator_init_index_iterators_timer = nullptr;
    RuntimeProfile::Counter* _segment_iterator_init_segment_prefetchers_timer = nullptr;

    RuntimeProfile::Counter* _segment_create_column_readers_timer = nullptr;
    RuntimeProfile::Counter* _segment_load_index_timer = nullptr;

    // total uncompressed bytes read when scanning sparse columns in variant
    RuntimeProfile::Counter* _variant_scan_sparse_column_bytes = nullptr;

    // total time spent scanning sparse subcolumns
    RuntimeProfile::Counter* _variant_scan_sparse_column_timer = nullptr;
    // time to build/resolve subcolumn paths from the sparse column
    RuntimeProfile::Counter* _variant_fill_path_from_sparse_column_timer = nullptr;
    // Variant subtree: times falling back to default iterator due to missing path
    RuntimeProfile::Counter* _variant_subtree_default_iter_count = nullptr;
    // Variant subtree: times selecting leaf iterator (target subcolumn is a leaf)
    RuntimeProfile::Counter* _variant_subtree_leaf_iter_count = nullptr;
    // Variant subtree: times selecting hierarchical iterator (node has children and sparse columns)
    RuntimeProfile::Counter* _variant_subtree_hierarchical_iter_count = nullptr;
    // Variant subtree: times selecting sparse iterator (iterate over sparse subcolumn)
    RuntimeProfile::Counter* _variant_subtree_sparse_iter_count = nullptr;
    // Variant subtree: times selecting doc snapshot all iterator (merge doc snapshot into root)
    RuntimeProfile::Counter* _variant_doc_value_column_iter_count = nullptr;

    RuntimeProfile::Counter* _adaptive_batch_predict_min_rows_counter = nullptr;
    RuntimeProfile::Counter* _adaptive_batch_predict_max_rows_counter = nullptr;

    std::vector<TabletWithVersion> _tablets;
    std::vector<TabletReadSource> _read_sources;

    // The per-instance query cache decision shared with the cache source
    // operator of the same fragment. Null when the query cache is disabled.
    // HIT: leave _scan_ranges empty so nothing is scanned; INCREMENTAL: scan
    // only the pre-captured delta read sources in (cached, current] version.
    std::shared_ptr<QueryCacheInstanceDecision> _query_cache_decision;

    std::map<SlotId, VExprContextSPtr> _slot_id_to_virtual_column_expr;

    // ---- Runtime-filter partition pruning ----
    // Attaches this per-instance pruner to the shared parse result owned by
    // OlapScanOperatorX (parsed once in OperatorX::prepare()). Cheap: pointer
    // assignment plus a counter set, no parsing work.
    void _attach_partition_boundaries();

    RuntimeProfile::Counter* _tablets_pruned_by_rf_counter = nullptr;
};

class OlapScanOperatorX final : public ScanOperatorX<OlapScanLocalState> {
public:
    OlapScanOperatorX(ObjectPool* pool, const TPlanNode& tnode, int operator_id,
                      const DescriptorTbl& descs, int parallel_tasks,
                      const TQueryCacheParam& cache_param,
                      std::shared_ptr<QueryCacheRuntime> query_cache_runtime = nullptr);

    Status prepare(RuntimeState* state) override;

private:
    friend class OlapScanLocalState;
    TOlapScanNode _olap_scan_node;
    TQueryCacheParam _cache_param;
    // Shared with the cache source operator of the same fragment so both
    // consume the same per-instance cache decision (see QueryCacheRuntime).
    // Null when the query cache is disabled.
    std::shared_ptr<QueryCacheRuntime> _query_cache_runtime;
    TabletSchemaSPtr _tablet_schema;
};

/// Instantiated once in scan_operator.cpp; suppresses per-TU implicit instantiation.
extern template class ScanOperatorX<OlapScanLocalState>;
extern template class ScanLocalState<OlapScanLocalState>;

} // namespace doris
