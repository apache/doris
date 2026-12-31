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

#include <atomic>
#include <mutex>
#include <set>

#include "core/column/column_string.h"
#include "core/custom_allocator.h"
#include "exec/common/hash_table/bucketed_string_key.h"
#include "exec/operator/count_topk_histogram.h"
#include "exec/operator/olap_scan_operator.h"
#include "exec/scan/scanner_context.h"
#include "gen_cpp/PaloInternalService_types.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "storage/tablet/tablet.h"

namespace doris {

namespace {

constexpr int64_t COUNT_TOPK_TASK_BYTES = 3LL << 20;
using LocalHistogram = CountTopKHistogram<CustomStdAllocator>;

bool is_direct_count_slot(const TExpr& expr) {
    return expr.nodes.size() == 1 && expr.nodes.front().node_type == TExprNodeType::SLOT_REF &&
           !expr.nodes.front().slot_ref.is_virtual_slot;
}

bool is_count_topk_scan(const TBucketedAggregationNode& agg, const TPlanNode& scan,
                        const DescriptorTbl& descs) {
    if (!agg.need_finalize || agg.grouping_exprs.size() != 1 ||
        !is_direct_count_slot(agg.grouping_exprs.front()) || agg.aggregate_functions.size() != 1) {
        return false;
    }
    const auto& fn = agg.aggregate_functions.front().nodes;
    if (fn.size() != 1 || fn.front().num_children != 0 ||
        fn.front().fn.name.function_name != "count" ||
        fn.front().fn.binary_type != TFunctionBinaryType::BUILTIN ||
        fn.front().agg_expr.is_merge_agg) {
        return false;
    }

    const auto& olap = scan.olap_scan_node;
    if (scan.limit >= 0 || !scan.conjuncts.empty() || !scan.vconjunct.nodes.empty() ||
        !scan.runtime_filters.empty() || !scan.topn_filter_source_node_ids.empty() ||
        !scan.intermediate_projections_list.empty() || scan.is_serial_operator ||
        !olap.is_preaggregation || olap.keyType != TKeysType::DUP_KEYS || olap.read_changelog ||
        olap.__isset.sort_info || olap.__isset.score_sort_info || olap.__isset.ann_sort_info ||
        (scan.__isset.push_down_agg_type_opt && scan.push_down_agg_type_opt != TPushAggOp::NONE)) {
        return false;
    }
    const auto* tuple = descs.get_tuple_descriptor(olap.tuple_id);
    if (!tuple || tuple->slots().size() != 1) {
        return false;
    }
    const auto* col = tuple->slots().front();
    if (col->is_nullable() || col->get_virtual_column_expr() ||
        (col->col_type() != TYPE_STRING && col->col_type() != TYPE_VARCHAR)) {
        return false;
    }
    const auto group = agg.grouping_exprs.front().nodes.front().slot_ref.slot_id;
    if (scan.projections.empty()) {
        return group == col->id();
    }
    const auto* projected = descs.get_tuple_descriptor(scan.output_tuple_id);
    return scan.projections.size() == 1 && is_direct_count_slot(scan.projections.front()) &&
           scan.projections.front().nodes.front().slot_ref.slot_id == col->id() && projected &&
           projected->slots().size() == 1 && projected->slots().front()->id() == group;
}

BucketedStringKey count_topk_key(const ColumnString& column, size_t row) {
    const auto& ends = column.get_offsets();
    const auto start = ends[static_cast<ssize_t>(row) - 1];
    return {column.get_chars().data() + start, ends[row] - start};
}

} // namespace

// One instance per eligible scan operator. Make the sample decision once,
// before any task can send rows to the aggregate. Only the last arriving task
// publishes the immutable mask. Waiting tasks yield to the pipeline scheduler.
class CountTopKPrefilter {
public:
    CountTopKPrefilter(size_t tasks, size_t k, uint64_t rows) : _tasks(tasks), _k(k), _rows(rows) {}

    bool admit(const ColumnString* column) {
        std::call_once(_sample, [&] {
            _enabled = column &&
                       LocalHistogram::worth_probing(
                               column->size(), _rows, _tasks, _k, [&](size_t row) {
                                   return static_cast<uint16_t>(count_topk_key(*column, row).hash);
                               });
        });
        return _enabled;
    }

    void arrive(LocalHistogram&& histogram, const DependencySPtr& replay) {
        std::unique_lock lock(_mutex);
        replay->block();
        _waiting.push_back(replay);
        _bounds.merge(std::move(histogram));
        if (_waiting.size() == _tasks) {
            _cutoff = _bounds.finish(_k);
            _ready.store(true, std::memory_order_release);
            lock.unlock();
            for (const auto& dependency : _waiting) {
                dependency->set_ready();
            }
        }
    }

    bool ready() const { return _ready.load(std::memory_order_acquire); }
    uint64_t cutoff() const { return _cutoff; }

    void filter(Block* block, const ColumnString& column) const {
        if (_cutoff == 0) {
            return;
        }
        IColumn::Filter pass(column.size());
        for (size_t i = 0; i < column.size(); ++i) {
            pass[i] = _bounds.keep(static_cast<uint16_t>(count_topk_key(column, i).hash));
        }
        Block::filter_block_internal(block, pass);
    }

private:
    const size_t _tasks;
    const size_t _k;
    const uint64_t _rows;
    std::once_flag _sample;
    bool _enabled = false;
    std::mutex _mutex;
    DorisVector<DependencySPtr> _waiting;
    CountTopKBounds<CustomStdAllocator> _bounds;
    uint64_t _cutoff = 0;
    std::atomic<bool> _ready {false};
};

void OlapScanOperatorX::try_enable_count_topk_prefilter(const TPipelineFragmentParams& params,
                                                        const DescriptorTbl& descs,
                                                        RuntimeState& state, uint32_t bound) {
    const auto& nodes = params.fragment.plan.nodes;
    const auto& scan = nodes.back();
    const auto tasks = params.local_params.size();
    // Budget the local counters, bounded witness keys, merge table and mask.
    if (!state.enable_parallel_scan() || _should_run_serial ||
        _push_down_agg_type != TPushAggOp::NONE || params.fragment.__isset.query_cache_param ||
        state.query_options().mem_limit / 8 < static_cast<int64_t>(tasks) * COUNT_TOPK_TASK_BYTES ||
        !is_count_topk_scan(nodes[nodes.size() - 2].bucketed_agg_node, scan, descs)) {
        return;
    }

    // Estimates are cost hints only. The parallel scanner builder clones the
    // captured readers, so both scans read the same DUP rowsets even across a
    // concurrent publish. Exclude changelog and time-travel range reads.
    uint64_t rows = 0;
    std::set<int64_t> tablets;
    for (const auto& instance : params.local_params) {
        auto it = instance.per_node_scan_ranges.find(scan.node_id);
        if (it == instance.per_node_scan_ranges.end() || it->second.empty()) {
            return;
        }
        for (const auto& r : it->second) {
            const auto& range = r.scan_range.palo_scan_range;
            if (!r.scan_range.__isset.palo_scan_range || range.__isset.start_tso ||
                range.__isset.end_tso || range.__isset.changelog_scan_type ||
                !tablets.insert(range.tablet_id).second) {
                return;
            }
            auto tablet = ExecEnv::get_tablet(range.tablet_id);
            if (!tablet.has_value()) {
                return;
            }
            auto* local = dynamic_cast<Tablet*>(tablet.value().get());
            if (!local) {
                return;
            }
            rows += local->num_rows();
        }
    }
    if (rows >= std::max<uint64_t>(4ULL << 20, tasks * (1ULL << 18))) {
        _count_topk = std::make_shared<CountTopKPrefilter>(tasks, bound, rows);
    }
}

// The original ScannerContext makes its dependency permanently ready at EOS.
// Register the second dependency before scheduling, and reuse it for the
// inter-task barrier and the fresh replay context, never resetting a live one.
struct CountTopKScan {
    enum class Phase { SAMPLE, BYPASS, COUNT, WAIT, REPLAY };
    Phase phase = Phase::SAMPLE;
    DependencySPtr replay;
    std::unique_ptr<LocalHistogram> histogram;
    RuntimeProfile::Counter* counted = nullptr;
    RuntimeProfile::Counter* pruned = nullptr;
    RuntimeProfile::Counter* replayed = nullptr;
    RuntimeProfile::Counter* histogram_time = nullptr;
    RuntimeProfile::Counter* filter_time = nullptr;
};

void OlapScanLocalState::_init_count_topk_prefilter() {
    _count_topk = std::make_shared<CountTopKScan>();
    auto& local = *_count_topk;
    local.replay = Dependency::create_shared(_parent->operator_id(), _parent->node_id(),
                                             "CountTopKReplay", true);
    local.counted = ADD_COUNTER(custom_profile(), "CountTopKHistogramRows", TUnit::UNIT);
    local.pruned = ADD_COUNTER(custom_profile(), "CountTopKPrunedRows", TUnit::UNIT);
    local.replayed = ADD_COUNTER(custom_profile(), "CountTopKReplayRows", TUnit::UNIT);
    local.histogram_time = ADD_TIMER(custom_profile(), "CountTopKHistogramTime");
    local.filter_time = ADD_TIMER(custom_profile(), "CountTopKFilterTime");
}

std::vector<Dependency*> OlapScanLocalState::dependencies() const {
    auto deps = Base::dependencies();
    if (_count_topk) {
        deps.push_back(_count_topk->replay.get());
    }
    return deps;
}

size_t OlapScanOperatorX::get_reserve_mem_size(RuntimeState* state) {
    size_t bytes = ScanOperatorX::get_reserve_mem_size(state);
    if (_count_topk && get_local_state(state)._count_topk->phase == CountTopKScan::Phase::SAMPLE) {
        bytes += COUNT_TOPK_TASK_BYTES;
    }
    return bytes;
}

Status OlapScanOperatorX::get_block_impl(RuntimeState* state, Block* block, bool* eos) {
    if (!_count_topk || state->is_cancelled()) {
        return ScanOperatorX::get_block_impl(state, block, eos);
    }
    return get_local_state(state)._get_count_topk_block(block, eos);
}

Status OlapScanLocalState::_get_count_topk_block(Block* block, bool* eos) {
    using Phase = CountTopKScan::Phase;
    auto& parent = _parent->cast<OlapScanOperatorX>();
    auto& filter = *parent._count_topk;
    auto& local = *_count_topk;
    if (local.phase == Phase::WAIT) {
        if (!filter.ready()) {
            *eos = false;
            return Status::OK();
        }
        local.phase = Phase::REPLAY;
        custom_profile()->add_info_string("CountTopKCutoff", std::to_string(filter.cutoff()));
        // Rebuild from the pinned parallel scan sources, without recapturing
        // a version or depending on the order or boundaries of returned blocks.
        RETURN_IF_ERROR(_prepare_scanners(local.replay));
        auto ctx = _scanner_ctx.load();
        if (!ctx || _eos) {
            return Status::InternalError("Missing scanner for COUNT Top-K replay");
        }
        RETURN_IF_ERROR(ctx->init());
    }

    RETURN_IF_ERROR(parent.ScanOperatorX<OlapScanLocalState>::get_block_impl(state(), block, eos));
    const size_t rows = block->rows();
    if (local.phase == Phase::BYPASS || (!rows && !*eos)) {
        return Status::OK();
    }
    const auto* column =
            rows && block->columns() == 1
                    ? check_and_get_column<ColumnString>(*block->get_by_position(0).column)
                    : nullptr;
    if (local.phase == Phase::SAMPLE) {
        if (!filter.admit(column)) {
            custom_profile()->add_info_string("CountTopKDecision", "Bypass");
            local.phase = Phase::BYPASS;
            return Status::OK();
        }
        custom_profile()->add_info_string("CountTopKDecision", "Probe");
        local.phase = Phase::COUNT;
        local.histogram = std::make_unique<LocalHistogram>();
    }
    if (rows && !column) {
        return Status::InternalError("Expected one string column for COUNT Top-K");
    }
    if (local.phase == Phase::REPLAY) {
        if (column) {
            SCOPED_TIMER(local.filter_time);
            filter.filter(block, *column);
            COUNTER_UPDATE(local.replayed, rows);
            COUNTER_UPDATE(local.pruned, rows - block->rows());
        }
        return Status::OK();
    }

    SCOPED_TIMER(local.histogram_time);
    if (column) {
        for (size_t i = 0; i < rows; ++i) {
            const auto key = count_topk_key(*column, i);
            local.histogram->add(static_cast<uint16_t>(key.hash), {key.data, key.size});
        }
        COUNTER_UPDATE(local.counted, rows);
        block->clear_column_data();
    }
    if (*eos) {
        _scanner_ctx.store(nullptr);
        _scanners.clear();
        filter.arrive(std::move(*local.histogram), local.replay);
        local.histogram.reset();
        // An empty scan still participates in the global bound.
        if (!_eos) {
            local.phase = Phase::WAIT;
            *eos = false;
        }
    }
    return Status::OK();
}

} // namespace doris
