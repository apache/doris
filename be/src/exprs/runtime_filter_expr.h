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

#include <gen_cpp/Metrics_types.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <utility>

#include "common/config.h"
#include "common/status.h"
#include "exec/runtime_filter/runtime_filter_selectivity.h"
#include "exprs/function_context.h"
#include "exprs/vexpr.h"
#include "runtime/runtime_profile.h"

namespace doris {
class RowDescriptor;
class RuntimeState;
class TExprNode;

double get_in_list_ignore_thredhold(size_t list_size);
double get_comparison_ignore_thredhold();
double get_bloom_filter_ignore_thredhold();
} // namespace doris

namespace doris {

class Block;
class RuntimeFilterWrapper;
class VExprContext;

class RuntimeFilterExpr final : public VExpr {
    ENABLE_FACTORY_CREATOR(RuntimeFilterExpr);

public:
    RuntimeFilterExpr(const TExprNode& node, VExprSPtr impl, double ignore_thredhold,
                      bool null_aware, int filter_id,
                      int sampling_frequency = RuntimeFilterSelectivity::DISABLE_SAMPLING,
                      std::shared_ptr<RuntimeFilterWrapper> runtime_filter_wrapper = nullptr);
    ~RuntimeFilterExpr() override = default;
    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override;
    Status prepare(RuntimeState* state, const RowDescriptor& desc, VExprContext* context) override;
    Status open(RuntimeState* state, VExprContext* context,
                FunctionContext::FunctionStateScope scope) override;
    std::string debug_string() const override { return _impl->debug_string(); }
    void close(VExprContext* context, FunctionContext::FunctionStateScope scope) override;
    const std::string& expr_name() const override;
    const VExprSPtrs& children() const override { return _impl->children(); }
    TExprNodeType::type node_type() const override { return _impl->node_type(); }

    double execute_cost() const override { return _impl->execute_cost(); }

    Status execute_filter(VExprContext* context, const Block* block,
                          uint8_t* __restrict result_filter_data, size_t rows, bool accept_null,
                          bool* can_filter_all,
                          RuntimeFilterEvaluation* applied = nullptr) const override;

    uint64_t get_digest(uint64_t seed) const override {
        seed = _impl->get_digest(seed);
        if (seed) {
            return HashUtil::crc_hash64(&_null_aware, sizeof(_null_aware), seed);
        }
        return seed;
    }

    VExprSPtr get_impl() const override { return _impl; }
    void set_impl(VExprSPtr impl) { _impl = std::move(impl); }
    Status clone_node(VExprSPtr* cloned_expr) const override;

    void attach_profile_counter(std::shared_ptr<RuntimeProfile::Counter> rf_input_rows,
                                std::shared_ptr<RuntimeProfile::Counter> rf_filter_rows,
                                std::shared_ptr<RuntimeProfile::Counter> always_true_filter_rows) {
        DCHECK(rf_input_rows != nullptr);
        DCHECK(rf_filter_rows != nullptr);
        DCHECK(always_true_filter_rows != nullptr);

        if (rf_input_rows != nullptr) {
            _rf_input_rows = rf_input_rows;
        }
        if (rf_filter_rows != nullptr) {
            _rf_filter_rows = rf_filter_rows;
        }
        if (always_true_filter_rows != nullptr) {
            _always_true_filter_rows = always_true_filter_rows;
        }
    }

    enum class DedupComponent { NONE, SINGLE, MIN, MAX };

    // Both expressions of a MIN_MAX filter share the skipped-rows counter.
    void track_block_evaluation(DedupComponent component,
                                std::shared_ptr<RuntimeProfile::Counter> skipped_rows) {
        _dedup_skipped_rows = std::move(skipped_rows);
        _dedup_component = component;
    }

    bool is_already_applied(const Block& block) const;
    void update_already_applied_rows(size_t rows) const;

    bool is_rf_wrapper() const override { return true; }

    ZoneMapFilterResult evaluate_zonemap_filter(const ZoneMapEvalContext& ctx) const override;
    bool can_evaluate_zonemap_filter() const override;
    bool can_execute_on_raw_fixed_values(const DataTypePtr& data_type,
                                         int column_id) const override;
    Status execute_on_raw_fixed_values(const uint8_t* values, size_t num_values, size_t value_width,
                                       const DataTypePtr& data_type, int column_id,
                                       uint8_t* matches) const override;
    bool can_execute_on_raw_binary_values(const DataTypePtr& data_type,
                                          int column_id) const override;
    Status execute_on_raw_binary_values(const StringRef* values, size_t num_values,
                                        const DataTypePtr& data_type, int column_id,
                                        uint8_t* matches) const override;
    bool can_execute_on_reader_values(const DataTypePtr& data_type, int column_id) const override;
    ZoneMapFilterResult evaluate_dictionary_filter(const DictionaryEvalContext& ctx) const override;
    bool can_evaluate_dictionary_filter() const override;
    void collect_slot_column_ids(std::set<int>& column_ids) const override;

    int filter_id() const { return _filter_id; }
    bool is_null_aware() const { return _null_aware; }

    std::shared_ptr<const std::vector<uint32_t>> get_bucket_prune_hashes(
            const DataTypePtr& target_type) const;

    std::shared_ptr<RuntimeProfile::Counter> predicate_filtered_rows_counter() const {
        return _rf_filter_rows;
    }
    std::shared_ptr<RuntimeProfile::Counter> predicate_input_rows_counter() const {
        return _rf_input_rows;
    }
    std::shared_ptr<RuntimeProfile::Counter> predicate_always_true_rows_counter() const {
        return _always_true_filter_rows;
    }
    bool is_slot_ref() const override { return false; }
    bool is_virtual_slot_ref() const override { return false; }
    bool is_column_ref() const override { return false; }

private:
    VExprSPtr _impl;

    std::shared_ptr<RuntimeProfile::Counter> _dedup_skipped_rows;
    DedupComponent _dedup_component = DedupComponent::NONE;
    std::shared_ptr<RuntimeProfile::Counter> _rf_input_rows =
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0);
    std::shared_ptr<RuntimeProfile::Counter> _rf_filter_rows =
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0);
    std::shared_ptr<RuntimeProfile::Counter> _always_true_filter_rows =
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0);

    std::string _expr_name;
    double _ignore_thredhold;
    bool _null_aware;
    int _filter_id;
    int _sampling_frequency;
    std::shared_ptr<RuntimeFilterWrapper> _runtime_filter_wrapper;
};

using RuntimeFilterExprPtr = std::shared_ptr<RuntimeFilterExpr>;

} // namespace doris
