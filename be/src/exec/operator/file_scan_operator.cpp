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

#include "exec/operator/file_scan_operator.h"

#include <fmt/format.h>

#include <algorithm>
#include <memory>
#include <string_view>
#include <utility>

#include "common/cast_set.h"
#include "exec/operator/olap_scan_operator.h"
#include "exec/operator/scan_operator.h"
#include "exec/scan/file_scan_range_utils.h"
#include "exec/scan/file_scanner_v2.h"
#include "exec/scan/scanner_context.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "format/format_common.h"
#include "format_v2/parquet/parquet_profile.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/id_manager.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet_manager.h"

namespace doris {
namespace {

// The most file scanners one instance of a file scan node runs: the max_file_scanners_concurrency
// session variable, 16 when it is not set.
int file_scanners_per_instance(RuntimeState* state) {
    return state->max_file_scanners_concurrency() > 0 ? state->max_file_scanners_concurrency() : 16;
}

// Only handle array_contains(array_map(e -> e.field, array_slot), literal).
// In particular, a UDF with a built-in name must not qualify.
bool is_array_field_filter(const VExpr& root) {
    const auto builtin = [](const VExpr& expr, std::string_view name) {
        return expr.fn().binary_type == TFunctionBinaryType::BUILTIN &&
               expr.fn().name.function_name == name && expr.get_num_children() == 2;
    };
    if (!builtin(root, "array_contains") || !root.get_child(1)->is_literal()) {
        return false;
    }
    const auto& map = *root.get_child(0);
    if (map.node_type() != TExprNodeType::LAMBDA_FUNCTION_CALL_EXPR || !builtin(map, "array_map") ||
        map.get_child(1)->node_type() != TExprNodeType::SLOT_REF) {
        return false;
    }
    const auto& lambda = *map.get_child(0);
    if (lambda.node_type() != TExprNodeType::LAMBDA_FUNCTION_EXPR ||
        lambda.get_num_children() != 1) {
        return false;
    }
    const auto& field = *lambda.get_child(0);
    return builtin(field, "element_at") &&
           field.get_child(0)->node_type() == TExprNodeType::COLUMN_REF &&
           field.get_child(0)->result_type() == TYPE_STRUCT && field.get_child(1)->is_literal();
}

} // namespace

FileScanLocalState::FileScanLocalState(RuntimeState* state, OperatorXBase* parent)
        : ScanLocalState<FileScanLocalState>(state, parent) {}

FileScanLocalState::~FileScanLocalState() = default;

PushDownType FileScanLocalState::_should_push_down_binary_predicate(
        VectorizedFnCall* fn_call, VExprContext* expr_ctx, Field& constant_val,
        const std::set<std::string> fn_name) const {
    if (!fn_name.contains(fn_call->fn().name.function_name)) {
        return PushDownType::UNACCEPTABLE;
    }
    const auto& children = fn_call->children();
    DCHECK(children.size() == 2);
    DCHECK_EQ(children[0]->node_type(), TExprNodeType::SLOT_REF);
    if (children[1]->is_constant()) {
        std::shared_ptr<ConstantExprResult> const_col_wrapper;
        THROW_IF_ERROR(children[1]->get_const_col(expr_ctx, &const_col_wrapper));
        constant_val = const_col_wrapper->column()[0];
        return PushDownType::PARTIAL_ACCEPTABLE;
    } else {
        // only handle constant value
        return PushDownType::UNACCEPTABLE;
    }
}

bool FileScanLocalState::_push_down_topn(const RuntimePredicate& predicate) {
    if (!predicate.target_is_slot(_parent->node_id())) {
        return false;
    }
    auto& p = _parent->cast<FileScanOperatorX>();
    const auto slot_id = predicate.get_texpr(_parent->node_id()).nodes[0].slot_ref.slot_id;
    auto* slot = p._slot_id_to_slot_desc[slot_id];
    DCHECK(slot != nullptr);
    return p.can_push_down_column_predicate(slot);
}

int FileScanLocalState::max_scanners_concurrency(RuntimeState* state) const {
    // For select * from table limit 10; should just use one thread.
    if (should_run_serial()) {
        return 1;
    }
    /*
     * The max concurrency of file scanners for each FileScanLocalState is determined by:
     * 1. User specified max_file_scanners_concurrency which is set through session variable.
     * 2. Default: 16
     *
     * If this is a serial operator, the max concurrency should multiply by the number of parallel instances of the operator.
     */
    return file_scanners_per_instance(state) *
           (state->query_parallel_instance_num() / _parent->parallelism(state));
}

int FileScanLocalState::min_scanners_concurrency(RuntimeState* state) const {
    if (should_run_serial()) {
        return 1;
    }
    /*
     * The min concurrency of scanners for each FileScanLocalState is determined by:
     * 1. User specified min_file_scanners_concurrency which is set through session variable.
     * 2. Default: 1
     *
     * If this is a serial operator, the max concurrency should multiply by the number of parallel instances of the operator.
     */
    return (state->min_file_scanners_concurrency() > 0 ? state->min_file_scanners_concurrency()
                                                       : 1) *
           (state->query_parallel_instance_num() / _parent->parallelism(state));
}

ScannerScheduler* FileScanLocalState::scan_scheduler(RuntimeState* state) const {
    return state->get_query_ctx()->get_remote_scan_scheduler();
}

bool FileScanLocalState::_can_generate_physical_splits(bool is_load,
                                                       const TFileScanRangeParams& scan_params,
                                                       const TFileRangeDesc& range) {
    if (is_load || (scan_params.__isset.table_format_params &&
                    scan_params.table_format_params.table_format_type == "transactional_hive")) {
        return false;
    }
    const auto format = range.__isset.format_type ? range.format_type : scan_params.format_type;
    // Avro AGS1 keeps OCF ranges and cannot refine columnar row groups.
    // PME retains Parquet row groups: one coarse encrypted range must not cap the scan to one
    // scanner before refinement can publish its row-group children.
    if (format == TFileFormatType::FORMAT_PARQUET ||
        format == TFileFormatType::FORMAT_PARQUET_PME ||
        format == TFileFormatType::FORMAT_ORC_ENCRYPTED_DELETES ||
        format == TFileFormatType::FORMAT_ORC) {
        // Keep scanner creation aligned with the downstream refinement guard. Otherwise an
        // Iceberg delete split creates idle scanners even though it can never publish children.
        return FileScannerV2::can_refine_source_split(range);
    }
    if (format != TFileFormatType::FORMAT_JNI || !range.__isset.table_format_params ||
        range.table_format_params.table_format_type != "paimon" ||
        !range.table_format_params.__isset.paimon_params) {
        return false;
    }
    const auto& paimon = range.table_format_params.paimon_params;
    return paimon.__isset.file_format &&
           (paimon.file_format == "parquet" || paimon.file_format == "orc") &&
           !paimon.__isset.paimon_split;
}

int FileScanLocalState::_adjust_scanner_count(int requested, int initial_ranges,
                                              bool can_generate_physical_splits) {
    return can_generate_physical_splits ? requested : std::min(requested, initial_ranges);
}

Status FileScanLocalState::_init_scanners(std::list<ScannerSPtr>* scanners) {
    if (_split_source->num_scan_ranges() == 0) {
        _eos = true;
        return Status::OK();
    }

    auto& id_file_map = state()->get_id_file_map();
    if (id_file_map != nullptr) {
        id_file_map->set_external_scan_params(state()->get_query_ctx(), _max_scanners);
    }

    auto& p = _parent->cast<FileScanOperatorX>();
    DORIS_CHECK(p._kv_cache != nullptr);
    const TFileScanRangeParams* scan_params = nullptr;
    if (state()->get_query_ctx() != nullptr &&
        state()->get_query_ctx()->file_scan_range_params_map.count(parent_id()) > 0) {
        scan_params = &state()->get_query_ctx()->file_scan_range_params_map[parent_id()];
    } else {
        scan_params = _split_source->get_params();
    }
    RETURN_IF_ERROR(validate_file_scan_support(*scan_params));
    if (p._scanner_only_filter &&
        state()->desc_tbl().get_tuple_descriptor(scan_params->src_tuple_id) == nullptr) {
        // Context clones share the root. Build a private tree before starting this task's
        // scanners so another task opening its contexts cannot modify the tree we execute.
        DORIS_CHECK(_conjuncts.size() == 1);
        VExprContextSPtr filter;
        RETURN_IF_ERROR(VExpr::create_expr_tree(*p._scanner_only_filter, filter));
        RETURN_IF_ERROR(filter->prepare(state(), p.operator_row_desc_before_projection()));
        RETURN_IF_ERROR(filter->open(state()));
        _conjuncts.front() = std::move(filter);
        _filter_in_scanner_only = true;
    }
    _parquet_profile_cache =
            std::make_unique<format::parquet::ParquetProfileCache>(_scanner_profile.get());
    for (int i = 0; i < _max_scanners; ++i) {
        auto scanner = FileScannerV2::create_shared(state(), this, p._limit, _split_source,
                                                    _scanner_profile.get(), p._kv_cache.get(),
                                                    &p._colname_to_slot_id);
        RETURN_IF_ERROR(scanner->init(state()));
        scanners->push_back(std::move(scanner));
    }
    return Status::OK();
}

std::string FileScanLocalState::name_suffix() const {
    if (_parent->nereids_id() == -1) {
        return fmt::format("(id={}, table_name={})", _parent->node_id(),
                           _parent->cast<FileScanOperatorX>()._table_name);
    }
    return fmt::format("(nereids_id={}, id={}, table_name={})", _parent->nereids_id(),
                       _parent->node_id(), _parent->cast<FileScanOperatorX>()._table_name);
}

void FileScanLocalState::set_scan_ranges(RuntimeState* state,
                                         const std::vector<TScanRangeParams>& scan_ranges) {
    auto& p = _parent->cast<FileScanOperatorX>();

    auto calc_max_scanners = [&](int parallel_instance_num) -> int {
        int max_scanners =
                ScannerScheduler::default_remote_scan_thread_num() / parallel_instance_num;
        // For external tables, each scanner is not bound to specific splits.
        // Instead, when a scanner is scheduled, it dynamically fetches the next scan range
        // from a unified split source for scanning.
        // Therefore, the number of scanners only needs to match "max_scanners_concurrency"
        // to ensure full-speed execution.
        // For 32 core node, the default "max_scanners_concurrency" should be 16
        max_scanners = std::min(max_scanners, max_scanners_concurrency(state));
        return max_scanners;
    };

    if (scan_ranges.size() == 1) {
        auto scan_range = scan_ranges[0].scan_range.ext_scan_range.file_scan_range;
        if (scan_range.__isset.split_source) {
            p._batch_split_mode = true;
            custom_profile()->add_info_string("BatchSplitMode", "true");
            auto split_source = scan_range.split_source;
            RuntimeProfile::Counter* get_split_timer = ADD_TIMER(custom_profile(), "GetSplitTime");

            _max_scanners = calc_max_scanners(p.parallelism(state));
            _split_source = std::make_shared<RemoteSplitSourceConnector>(
                    state, get_split_timer, split_source.split_source_id, split_source.num_splits,
                    _max_scanners);
        }
    }

    if (!p._batch_split_mode) {
        _max_scanners = calc_max_scanners(p.parallelism(state));
        if (_split_source == nullptr) {
            _split_source = std::make_shared<LocalSplitSourceConnector>(scan_ranges, _max_scanners);
        }
        // One FE columnar split can publish many format-local children after metadata planning.
        // Keep the requested scanner concurrency so those children do not run serially.
        bool can_generate_physical_splits = false;
        const TFileScanRangeParams* common_params = nullptr;
        if (state->get_query_ctx() != nullptr &&
            state->get_query_ctx()->file_scan_range_params_map.contains(parent_id())) {
            common_params = &state->get_query_ctx()->file_scan_range_params_map[parent_id()];
        }
        for (const auto& scan_range_params : scan_ranges) {
            const auto& file_scan_range =
                    scan_range_params.scan_range.ext_scan_range.file_scan_range;
            const auto* params =
                    file_scan_range.__isset.params ? &file_scan_range.params : common_params;
            if (params == nullptr) {
                continue;
            }
            const bool is_load =
                    state->desc_tbl().get_tuple_descriptor(params->src_tuple_id) != nullptr;
            can_generate_physical_splits =
                    std::ranges::any_of(file_scan_range.ranges, [&](const auto& range) {
                        return _can_generate_physical_splits(is_load, *params, range);
                    });
            if (can_generate_physical_splits) {
                break;
            }
        }
        // Currently the total number of remote splits cannot be accurately obtained, so batch
        // mode already skips this cap.
        _max_scanners = _adjust_scanner_count(_max_scanners, _split_source->num_scan_ranges(),
                                              can_generate_physical_splits);
    }

    if (!scan_ranges.empty() &&
        scan_ranges[0].scan_range.ext_scan_range.file_scan_range.__isset.params) {
        // for compatibility.
        // in new implement, the tuple id is set in prepare phase
        _output_tuple_id =
                scan_ranges[0].scan_range.ext_scan_range.file_scan_range.params.dest_tuple_id;
    }
}

Status FileScanLocalState::init(RuntimeState* state, LocalStateInfo& info) {
    RETURN_IF_ERROR(ScanLocalState<FileScanLocalState>::init(state, info));
    SCOPED_TIMER(_init_timer);
    auto& p = _parent->cast<FileScanOperatorX>();
    _output_tuple_id = p._output_tuple_id;
    return Status::OK();
}

Status FileScanLocalState::_process_conjuncts(RuntimeState* state) {
    RETURN_IF_ERROR(ScanLocalState<FileScanLocalState>::_process_conjuncts(state));
    if (Base::_eos) {
        return Status::OK();
    }
    // TODO: Push conjuncts down to reader.
    return Status::OK();
}

Status FileScanOperatorX::init(const TPlanNode& tnode, RuntimeState* state) {
    RETURN_IF_ERROR(ScanOperatorX<FileScanLocalState>::init(tnode, state));
    // A late filter can replace the scanner's conjuncts. Keep the usual path for any
    // scan that can acquire additional predicates, even if none have arrived yet.
    if (conjuncts().size() == 1 && _runtime_filter_descs.empty() &&
        _topn_filter_source_node_ids.empty() && _push_down_agg_type == TPushAggOp::NONE &&
        is_array_field_filter(*conjuncts().front()->root())) {
        _scanner_only_filter = std::make_unique<TExpr>(tnode.conjuncts.front());
    }
    return Status::OK();
}

Status FileScanOperatorX::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(ScanOperatorX<FileScanLocalState>::prepare(state));
    // Sharded for the scanners that can reach the cache at once, which are now every instance's:
    // as many as the per-instance caches it replaces had between them. That is the fragment's
    // instances, not this operator's parallelism: a serial operator has one instance, and it runs
    // the scanners of all of them (max_scanners_concurrency). Counted in 64 bits: the scanners per
    // instance are a session variable with no upper bound, and in an int the product overflows
    // before std::min can cap it, leaving the whole node one shard to load under.
    const int64_t shard_num =
            std::min<int64_t>(ScannerScheduler::default_remote_scan_thread_num(),
                              static_cast<int64_t>(state->query_parallel_instance_num()) *
                                      file_scanners_per_instance(state));
    _kv_cache =
            std::make_unique<ShardedKVCache>(cast_set<uint32_t>(std::max<int64_t>(shard_num, 1)));
    if (state->get_query_ctx() != nullptr &&
        state->get_query_ctx()->file_scan_range_params_map.contains(node_id())) {
        TFileScanRangeParams& params =
                state->get_query_ctx()->file_scan_range_params_map[node_id()];
        _output_tuple_id = params.dest_tuple_id;
    }
    return Status::OK();
}

bool FileScanOperatorX::can_push_down_column_predicate(const SlotDescriptor* slot) const {
    // External readers do not fully support VARBINARY column predicates yet.
    return slot->type()->get_primitive_type() != TYPE_VARBINARY;
}

} // namespace doris
