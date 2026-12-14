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

#include "testutil/mock/mock_runtime_state.h"

#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_query_context.h"

namespace doris {

class MockContext : public TaskExecutionContext {};

MockRuntimeState::MockRuntimeState()
        : _mock_context(std::make_shared<MockContext>()),
          _query_ctx_uptr(MockQueryContext::create()) {
    set_task_execution_context(_mock_context);
    _query_ctx_uptr->set_mock_ai_resource();
    _query_ctx = _query_ctx_uptr.get();

    _mock_desc_tbl = std::make_unique<MockDescriptorTbl1>();
    set_desc_tbl(_mock_desc_tbl.get());
}

MockRuntimeState::MockRuntimeState(const TQueryGlobals& query_globals)
        : RuntimeState(TQueryOptions(), query_globals),
          _mock_context(std::make_shared<MockContext>()),
          _query_ctx_uptr(MockQueryContext::create()) {
    _mock_desc_tbl = std::make_unique<MockDescriptorTbl1>();
    set_desc_tbl(_mock_desc_tbl.get());
}

MockRuntimeState::MockRuntimeState(const TUniqueId& query_id, int32_t fragment_id,
                                   const TQueryOptions& query_options,
                                   const TQueryGlobals& query_globals, ExecEnv* exec_env,
                                   QueryContext* ctx)
        : RuntimeState(query_id, fragment_id, query_options, query_globals, exec_env, ctx),
          _mock_context(std::make_shared<MockContext>()),
          _query_ctx_uptr(MockQueryContext::create()) {}

MockRuntimeState::~MockRuntimeState() = default;

size_t MockRuntimeState::preferred_block_size_bytes() const {
    if (config::enable_adaptive_batch_size && _query_options.__isset.preferred_block_size_bytes) {
        return _query_options.preferred_block_size_bytes;
    }
    return RuntimeState::preferred_block_size_bytes();
}

} // namespace doris
