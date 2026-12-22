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

#include "exprs/runtime_filter_expr.h"

#include <fmt/format.h>

#include <cstddef>

#include "common/logging.h"
#include "core/block/block.h"
#include "core/block/column_numbers.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_const.h"
#include "core/data_type/data_type.h"
#include "core/types.h"
#include "exec/common/util.hpp"
#include "exec/runtime_filter/runtime_filter_wrapper.h"
#include "exprs/vslot_ref.h"
#include "runtime/runtime_profile.h"
#include "storage/index/zone_map/zonemap_eval_context.h"
#include "util/simd/bits.h"

namespace doris {

class RowDescriptor;
class RuntimeState;
class TExprNode;

double get_in_list_ignore_thredhold(size_t list_size) {
    return std::log2(list_size + 1) / 64;
}

double get_comparison_ignore_thredhold() {
    return 0.1;
}

double get_bloom_filter_ignore_thredhold() {
    return 0.4;
}
} // namespace doris

namespace doris {

class VExprContext;

RuntimeFilterExpr::RuntimeFilterExpr(const TExprNode& node, VExprSPtr impl, double ignore_thredhold,
                                     bool null_aware, int filter_id, int sampling_frequency,
                                     std::shared_ptr<RuntimeFilterWrapper> runtime_filter_wrapper)
        : VExpr(node),
          _impl(std::move(impl)),
          _ignore_thredhold(ignore_thredhold),
          _null_aware(null_aware),
          _filter_id(filter_id),
          _sampling_frequency(sampling_frequency),
          _runtime_filter_wrapper(std::move(runtime_filter_wrapper)) {
    DORIS_CHECK(_impl != nullptr);
}

Status RuntimeFilterExpr::clone_node(VExprSPtr* cloned_expr) const {
    DORIS_CHECK(cloned_expr != nullptr);
    DORIS_CHECK(_impl != nullptr);
    VExprSPtr cloned_impl;
    RETURN_IF_ERROR(_impl->deep_clone(&cloned_impl));
    auto cloned_runtime_filter = RuntimeFilterExpr::create_shared(
            clone_texpr_node(), std::move(cloned_impl), _ignore_thredhold, _null_aware, _filter_id,
            _sampling_frequency, _runtime_filter_wrapper);
    cloned_runtime_filter->attach_profile_counter(_rf_input_rows, _rf_filter_rows,
                                                  _always_true_filter_rows);
    cloned_runtime_filter->track_block_evaluation(_dedup_component, _dedup_skipped_rows);
    *cloned_expr = std::move(cloned_runtime_filter);
    return Status::OK();
}

std::shared_ptr<const std::vector<uint32_t>> RuntimeFilterExpr::get_bucket_prune_hashes(
        const DataTypePtr& target_type) const {
    DORIS_CHECK(_runtime_filter_wrapper != nullptr);
    return _runtime_filter_wrapper->get_or_compute_bucket_prune_hashes(target_type);
}

Status RuntimeFilterExpr::prepare(RuntimeState* state, const RowDescriptor& desc,
                                  VExprContext* context) {
    RETURN_IF_ERROR_OR_PREPARED(_impl->prepare(state, desc, context));
    _expr_name = fmt::format("RuntimeFilterExpr({})", _impl->expr_name());
    _prepare_finished = true;
    return Status::OK();
}

Status RuntimeFilterExpr::open(RuntimeState* state, VExprContext* context,
                               FunctionContext::FunctionStateScope scope) {
    DCHECK(_prepare_finished);
    RETURN_IF_ERROR(_impl->open(state, context, scope));
    context->get_runtime_filter_selectivity().set_sampling_frequency(_sampling_frequency);
    _mark_open_finished(scope);
    return Status::OK();
}

void RuntimeFilterExpr::close(VExprContext* context, FunctionContext::FunctionStateScope scope) {
    _impl->close(context, scope);
}

Status RuntimeFilterExpr::execute_column_impl(VExprContext* context, const Block* block,
                                              const Selector* selector, size_t count,
                                              ColumnPtr& result_column) const {
    return _impl->execute_column(context, block, selector, count, result_column);
}

const std::string& RuntimeFilterExpr::expr_name() const {
    return _expr_name;
}

bool RuntimeFilterExpr::is_already_applied(const Block& block) const {
    return _dedup_skipped_rows != nullptr && block.applied_runtime_filters().test(_filter_id);
}

void RuntimeFilterExpr::update_already_applied_rows(size_t rows) const {
    // Both MIN_MAX expressions skip, but a row is counted once per RF.
    if (_dedup_component != DedupComponent::MIN) {
        COUNTER_UPDATE(_dedup_skipped_rows, rows);
    }
}

Status RuntimeFilterExpr::execute_filter(VExprContext* context, const Block* block,
                                         uint8_t* __restrict result_filter_data, size_t rows,
                                         bool accept_null, bool* can_filter_all,
                                         RuntimeFilterEvaluation* applied) const {
    DCHECK(_open_finished);
    if (accept_null) {
        return Status::InternalError(
                "Runtime filter does not support accept_null in execute_filter");
    }

    if (applied != nullptr && is_already_applied(*block)) {
        update_already_applied_rows(rows);
        return Status::OK();
    }

    auto& rf_selectivity = context->get_runtime_filter_selectivity();
    Defer auto_update_judge_counter = [&]() { rf_selectivity.update_judge_counter(); };

    // if always true, skip evaluate runtime filter
    if (rf_selectivity.maybe_always_true_can_ignore()) {
        COUNTER_UPDATE(_always_true_filter_rows, rows);
        return Status::OK();
    }

    ColumnPtr filter_column;
    ColumnPtr arg_column = nullptr;

    RETURN_IF_ERROR(_impl->execute_runtime_filter(context, block, result_filter_data, rows,
                                                  filter_column, &arg_column));

    // bloom filter will handle null aware inside itself
    if (_null_aware && TExprNodeType::BLOOM_PRED != node_type()) {
        DCHECK(arg_column);
        filter_column = change_null_to_true(std::move(filter_column), arg_column);
    }

    if (applied != nullptr) {
        switch (_dedup_component) {
        case DedupComponent::NONE:
            break;
        case DedupComponent::SINGLE:
            applied->single.set(_filter_id);
            break;
        case DedupComponent::MIN:
            applied->min.set(_filter_id);
            break;
        case DedupComponent::MAX:
            applied->max.set(_filter_id);
            break;
        }
    }

    if (const auto* const_column = check_and_get_column<ColumnConst>(*filter_column)) {
        // const(nullable) or const(bool)
        if (!const_column->get_bool(0)) {
            // filter all
            COUNTER_UPDATE(_rf_filter_rows, rows);
            COUNTER_UPDATE(_rf_input_rows, rows);
            rf_selectivity.update_judge_selectivity(_filter_id, rows, rows, _ignore_thredhold);
            *can_filter_all = true;
            memset(result_filter_data, 0, rows);
            return Status::OK();
        } else {
            // filter none
            COUNTER_UPDATE(_rf_input_rows, rows);
            rf_selectivity.update_judge_selectivity(_filter_id, 0, rows, _ignore_thredhold);
            return Status::OK();
        }
    }

    simd::FilterCounts counts;
    if (const auto* nullable_column = check_and_get_column<ColumnNullable>(*filter_column)) {
        // nullable(bool)
        const ColumnPtr& nested_column = nullable_column->get_nested_column_ptr();
        const IColumn::Filter& filter = assert_cast<const ColumnUInt8&>(*nested_column).get_data();
        const auto* __restrict filter_data = filter.data();
        const auto* __restrict null_map_data = nullable_column->get_null_map_data().data();

        counts = simd::filter_and_count<true>(result_filter_data, filter_data, rows, null_map_data);
    } else {
        // bool
        const IColumn::Filter& filter = assert_cast<const ColumnUInt8&>(*filter_column).get_data();
        const auto* __restrict filter_data = filter.data();

        counts = simd::filter_and_count(result_filter_data, filter_data, rows);
    }
    const auto [input_rows, output_rows] = counts;
    COUNTER_UPDATE(_rf_filter_rows, input_rows - output_rows);
    COUNTER_UPDATE(_rf_input_rows, input_rows);
    rf_selectivity.update_judge_selectivity(_filter_id, input_rows - output_rows, input_rows,
                                            _ignore_thredhold);
    if (output_rows == 0) {
        *can_filter_all = true;
    }
    return Status::OK();
}

ZoneMapFilterResult RuntimeFilterExpr::evaluate_zonemap_filter(
        const ZoneMapEvalContext& ctx) const {
    if (_null_aware) {
        const auto child = _impl->get_child(0);
        if (auto slot_ref = std::dynamic_pointer_cast<VSlotRef>(child); slot_ref != nullptr) {
            auto zone_map = ctx.zone_map(slot_ref->column_id());
            if (zone_map == nullptr) {
                return unsupported_zonemap_filter(ctx);
            }

            if (zone_map->has_null) {
                return ZoneMapFilterResult::kMayMatch;
            }
        } else {
            // RuntimeFilterExpr implementations generated by RuntimeFilterConsumer put the probe
            // slot as child 0. If a custom RF expression violates this shape, keep the null-aware
            // evaluation conservative because we cannot decide whether the target zone has NULLs.
            return unsupported_zonemap_filter(ctx);
        }
    }
    return _impl->evaluate_zonemap_filter(ctx);
}

bool RuntimeFilterExpr::can_evaluate_zonemap_filter() const {
    return _impl->can_evaluate_zonemap_filter();
}

bool RuntimeFilterExpr::can_execute_on_raw_fixed_values(const DataTypePtr& data_type,
                                                        int column_id) const {
    // Raw and dictionary streams omit NULL payloads and currently map NULL rows to false. A
    // null-aware RF must therefore stay on execute_filter(), which restores its NULL semantics.
    return !_null_aware && _impl->can_execute_on_raw_fixed_values(data_type, column_id);
}

Status RuntimeFilterExpr::execute_on_raw_fixed_values(const uint8_t* values, size_t num_values,
                                                      size_t value_width,
                                                      const DataTypePtr& data_type, int column_id,
                                                      uint8_t* matches) const {
    if (!can_execute_on_raw_fixed_values(data_type, column_id)) {
        return Status::NotSupported("Runtime filter {} cannot evaluate raw fixed-width values",
                                    _filter_id);
    }
    return _impl->execute_on_raw_fixed_values(values, num_values, value_width, data_type, column_id,
                                              matches);
}

bool RuntimeFilterExpr::can_execute_on_raw_binary_values(const DataTypePtr& data_type,
                                                         int column_id) const {
    // Definition levels do not carry a payload for NULL. Preserve null-aware semantics on the
    // ordinary wrapper path instead of treating an absent byte slice as a non-match.
    return !_null_aware && _impl->can_execute_on_raw_binary_values(data_type, column_id);
}

Status RuntimeFilterExpr::execute_on_raw_binary_values(const StringRef* values, size_t num_values,
                                                       const DataTypePtr& data_type, int column_id,
                                                       uint8_t* matches) const {
    if (!can_execute_on_raw_binary_values(data_type, column_id)) {
        return Status::NotSupported("Runtime filter {} cannot evaluate raw binary values",
                                    _filter_id);
    }
    return _impl->execute_on_raw_binary_values(values, num_values, data_type, column_id, matches);
}

bool RuntimeFilterExpr::can_execute_on_reader_values(const DataTypePtr& data_type,
                                                     int column_id) const {
    if (_null_aware || _impl == nullptr || data_type == nullptr || _impl->get_num_children() == 0) {
        return false;
    }
    const auto slot = std::dynamic_pointer_cast<VSlotRef>(_impl->get_child(0));
    if (slot == nullptr || slot->column_id() != column_id || slot->data_type() == nullptr) {
        return false;
    }
    const auto reader_type = remove_nullable(data_type);
    const auto probe_type = remove_nullable(slot->data_type());
    // CHAR/VARCHAR/STRING share the same runtime-filter representation; every other logical type
    // must match exactly so Parquet conversions cannot be interpreted with the wrong RF template.
    return reader_type->equals(*probe_type) || (is_string_type(reader_type->get_primitive_type()) &&
                                                is_string_type(probe_type->get_primitive_type()));
}

ZoneMapFilterResult RuntimeFilterExpr::evaluate_dictionary_filter(
        const DictionaryEvalContext& ctx) const {
    if (!can_evaluate_dictionary_filter()) {
        return ZoneMapFilterResult::kUnsupported;
    }
    return _impl->evaluate_dictionary_filter(ctx);
}

bool RuntimeFilterExpr::can_evaluate_dictionary_filter() const {
    return !_null_aware && _impl->can_evaluate_dictionary_filter();
}

void RuntimeFilterExpr::collect_slot_column_ids(std::set<int>& column_ids) const {
    _impl->collect_slot_column_ids(column_ids);
}

} // namespace doris
