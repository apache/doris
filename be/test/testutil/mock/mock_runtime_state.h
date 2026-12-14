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

#include <memory>

#include "runtime/runtime_state.h"

namespace doris {

class MockContext;
class MockDescriptorTbl1;
struct MockQueryContext;

class MockRuntimeState : public RuntimeState {
public:
    MockRuntimeState();
    MockRuntimeState(const TQueryGlobals& query_globals);
    MockRuntimeState(const TUniqueId& query_id, int32_t fragment_id,
                     const TQueryOptions& query_options, const TQueryGlobals& query_globals,
                     ExecEnv* exec_env, QueryContext* ctx);
    ~MockRuntimeState() override;

    int batch_size() const override { return _batch_size; }

    bool enable_shared_exchange_sink_buffer() const override {
        return _enable_shared_exchange_sink_buffer;
    }

    bool enable_share_hash_table_for_broadcast_join() const override {
        return _enable_share_hash_table_for_broadcast_join;
    }

    void set_enable_spill(bool enable) { _query_options.__set_enable_spill(enable); }

    void set_enable_strict_cast(bool enable) { _query_options.__set_enable_strict_cast(enable); }

    bool enable_local_exchange() const override { return true; }
    WorkloadGroupPtr workload_group() override { return _workload_group; }

    bool enable_use_hybrid_sort() const override { return false; }

    // Bypass the [1MB, 512MB] clamping in RuntimeState so tests can use tiny
    // byte budgets (e.g. 1 or 50) to exercise block-splitting logic.
    // When adaptive is disabled, fall back to RuntimeState's behavior (kMax)
    // so the value is always a legal byte budget; tests should gate on
    // config::enable_adaptive_batch_size directly to detect the disabled state.
    size_t preferred_block_size_bytes() const override;

    // default batch size
    int _batch_size = 4096;
    bool _enable_shared_exchange_sink_buffer = true;
    bool _enable_share_hash_table_for_broadcast_join = true;
    std::shared_ptr<MockContext> _mock_context;
    std::shared_ptr<MockQueryContext> _query_ctx_uptr;
    WorkloadGroupPtr _workload_group = nullptr;
    std::unique_ptr<MockDescriptorTbl1> _mock_desc_tbl;
};

} // namespace doris
