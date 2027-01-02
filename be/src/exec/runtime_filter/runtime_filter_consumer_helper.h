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

#include <atomic>
#include <mutex>
#include <optional>

#include "exec/pipeline/dependency.h"
#include "exprs/runtime_filter_expr.h"
#include "runtime/runtime_profile.h"

namespace doris {
/**
 * init (with RF wait dependencies) or register_consumers (without RF waiting)
 * -> acquire_runtime_filter -> try_append_late_arrival_runtime_filter
 */
class RuntimeFilterConsumerHelper {
public:
    RuntimeFilterConsumerHelper(const std::vector<TRuntimeFilterDesc>& runtime_filters);
    ~RuntimeFilterConsumerHelper() = default;

    Status init(RuntimeState* state, bool need_local_merge, int32_t node_id, int32_t operator_id,
                std::vector<std::shared_ptr<Dependency>>& dependencies, const std::string& name,
                const std::vector<std::weak_ptr<Dependency>>& prerequisites = {},
                std::optional<int32_t> max_wait_time_ms = std::nullopt);
    // Register consumers without creating RF wait dependencies or timers. For example, an
    // exchange receiver can process blocks immediately and apply filters that arrive later.
    // Call once during local-state initialization, instead of init(). Both paths require
    // acquire_runtime_filter() before try_append_late_arrival_runtime_filter().
    Status register_consumers(RuntimeState* state, bool need_local_merge, int32_t node_id);
    // Get all arrived runtime filters at Open phase which will be push down to storage.
    // Called by Operator.
    Status acquire_runtime_filter(RuntimeState* state, VExprContextSPtrs& conjuncts,
                                  const RowDescriptor& row_descriptor);
    // The un-arrival filters will be checked every time the scanner is scheduled.
    // And once new runtime filters arrived, we will use it to do operator's filtering.
    // Called by Scanner.
    Status try_append_late_arrival_runtime_filter(RuntimeState* state,
                                                  const RowDescriptor& row_descriptor,
                                                  int& arrived_rf_num,
                                                  VExprContextSPtrs& arrived_conjuncts);

    // Called by XXXLocalState::close()
    // parent_operator_profile is owned by LocalState so update it is safe at here.
    void collect_realtime_profile(RuntimeProfile* parent_operator_profile);

    size_t runtime_filter_nums() const { return _runtime_filter_descs.size(); }
    int applied_rf_num() const { return _applied_rf_num.load(std::memory_order_acquire); }

private:
    // Append late-arrival runtime filters to the vconjunct_ctx.
    Status _append_rf_into_conjuncts(RuntimeState* state,
                                     const std::vector<RuntimeFilterExprPtr>& vexprs,
                                     VExprContextSPtrs& conjuncts,
                                     const RowDescriptor& row_descriptor);

    std::vector<std::shared_ptr<RuntimeFilterConsumer>> _consumers;
    std::mutex _rf_locks;

    std::vector<TRuntimeFilterDesc> _runtime_filter_descs;

    // Count filters, not expressions: e.g. a disabled filter contributes no conjunct.
    std::atomic<int> _applied_rf_num {0};

    std::unique_ptr<RuntimeProfile::Counter> _acquire_runtime_filter_timer =
            std::make_unique<RuntimeProfile::Counter>(TUnit::TIME_NS, 0);
};
} // namespace doris
