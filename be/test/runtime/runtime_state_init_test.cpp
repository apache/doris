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

#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <ios>
#include <new>
#include <string>
#include <utility>
#include <vector>

#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_state.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {
namespace runtime_state_init_test {

// Constructs T in aligned raw storage pre-filled with a non-zero byte pattern so uninitialized
// scalar or atomic members fail deterministically even without MemorySanitizer.
template <typename T>
class PoisonedStorage {
public:
    template <typename... Args>
    explicit PoisonedStorage(uint8_t pattern, Args&&... args) {
        std::memset(_storage, pattern, sizeof(_storage));
        _ptr = ::new (static_cast<void*>(_storage)) T(std::forward<Args>(args)...);
    }

    ~PoisonedStorage() { _ptr->~T(); }

    PoisonedStorage(const PoisonedStorage&) = delete;
    PoisonedStorage& operator=(const PoisonedStorage&) = delete;

    T* get() { return _ptr; }
    T& operator*() { return *_ptr; }
    T* operator->() { return _ptr; }

private:
    alignas(T) unsigned char _storage[sizeof(T)];
    T* _ptr = nullptr;
};

void expect_default_scalar_members(RuntimeState& state, int32_t expected_fragment_id) {
    EXPECT_EQ(state._unreported_error_idx, 0);
    EXPECT_EQ(state.timestamp_ms(), 0);
    EXPECT_EQ(state.nano_seconds(), 0);
    EXPECT_EQ(state.fragment_id(), expected_fragment_id);
    EXPECT_EQ(state.per_fragment_instance_idx(), 0);
    EXPECT_EQ(state.be_number(), 0);
    EXPECT_EQ(state.load_job_id(), -1);
    EXPECT_EQ("VTabletWriterV2:" + std::to_string(state.load_job_id()), "VTabletWriterV2:-1");

    std::vector<std::string> new_errors;
    state.get_unreported_errors(&new_errors);
    EXPECT_TRUE(new_errors.empty());
}

void expect_zero_load_counters(RuntimeState& state) {
    EXPECT_EQ(state.num_rows_load_total(), 0);
    EXPECT_EQ(state.num_rows_load_filtered(), 0);
    EXPECT_EQ(state.num_rows_load_unselected(), 0);
    EXPECT_EQ(state.num_rows_filtered_in_strict_mode_partial_update(), 0);
    EXPECT_EQ(state._num_print_error_rows.load(), 0);
    EXPECT_EQ(state.num_bytes_load_total(), 0);
    EXPECT_EQ(state.num_finished_range(), 0);
    EXPECT_EQ(state.num_rows_load_success(), 0);
}

void expect_load_counter_updates(RuntimeState& state) {
    state.update_num_rows_load_total(10);
    state.update_num_rows_load_filtered(2);
    state.update_num_rows_load_unselected(3);
    state.set_num_rows_filtered_in_strict_mode_partial_update(1);
    state.update_num_bytes_load_total(256);
    state.update_num_finished_scan_range(4);

    EXPECT_EQ(state.num_rows_load_total(), 10);
    EXPECT_EQ(state.num_rows_load_filtered(), 2);
    EXPECT_EQ(state.num_rows_load_unselected(), 3);
    EXPECT_EQ(state.num_rows_filtered_in_strict_mode_partial_update(), 1);
    EXPECT_EQ(state.num_rows_load_success(), 5);
    EXPECT_EQ(state.num_bytes_load_total(), 256);
    EXPECT_EQ(state.num_finished_range(), 4);
}

void expect_default_scalar_and_counter_invariants(RuntimeState& state,
                                                  int32_t expected_fragment_id) {
    expect_default_scalar_members(state, expected_fragment_id);
    expect_zero_load_counters(state);
    expect_load_counter_updates(state);
}

} // namespace runtime_state_init_test

TEST(RuntimeStateInitTest, AllConstructorsInitializeScalarAndLoadCounterMembers) {
    using runtime_state_init_test::expect_default_scalar_and_counter_invariants;
    using runtime_state_init_test::PoisonedStorage;

    TUniqueId query_id;
    query_id.hi = 11;
    query_id.lo = 22;
    TUniqueId instance_id;
    instance_id.hi = 33;
    instance_id.lo = 44;

    TPlanFragmentExecParams exec_params;
    exec_params.query_id = query_id;
    exec_params.fragment_instance_id = instance_id;

    TQueryOptions query_options;
    TQueryGlobals query_globals;
    auto query_ctx =
            MockQueryContext::create(query_id, ExecEnv::GetInstance(), create_fake_query_options());
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER,
                                                    "RuntimeStateInitTest");

    for (uint8_t pattern : {uint8_t {0x5A}, uint8_t {0xA5}}) {
        SCOPED_TRACE(testing::Message() << "poison pattern=0x" << std::hex << int {pattern});

        {
            SCOPED_TRACE("RuntimeState()");
            PoisonedStorage<RuntimeState> state(pattern);
            expect_default_scalar_and_counter_invariants(*state, -1);
        }
        {
            SCOPED_TRACE("RuntimeState(query_globals)");
            PoisonedStorage<RuntimeState> state(pattern, query_globals);
            expect_default_scalar_and_counter_invariants(*state, -1);
        }
        {
            SCOPED_TRACE("RuntimeState(query_options, query_globals)");
            PoisonedStorage<RuntimeState> state(pattern, query_options, query_globals);
            expect_default_scalar_and_counter_invariants(*state, -1);
        }
        {
            SCOPED_TRACE("RuntimeState(fragment_exec_params, ...)");
            PoisonedStorage<RuntimeState> state(pattern, exec_params, query_options, query_globals,
                                                ExecEnv::GetInstance(), nullptr, tracker);
            expect_default_scalar_and_counter_invariants(*state, -1);
        }
        {
            SCOPED_TRACE("RuntimeState(instance_id, query_id, fragment_id, ..., query_ctx)");
            PoisonedStorage<RuntimeState> state(pattern, instance_id, query_id, 7, query_options,
                                                query_globals, ExecEnv::GetInstance(),
                                                query_ctx.get());
            expect_default_scalar_and_counter_invariants(*state, 7);
        }
        {
            SCOPED_TRACE("RuntimeState(query_id, fragment_id, ..., query_ctx)");
            PoisonedStorage<RuntimeState> state(pattern, query_id, 8, query_options, query_globals,
                                                ExecEnv::GetInstance(), query_ctx.get());
            expect_default_scalar_and_counter_invariants(*state, 8);
        }
        {
            SCOPED_TRACE("RuntimeState(query_id, fragment_id, ..., query_mem_tracker)");
            PoisonedStorage<RuntimeState> state(pattern, query_id, 9, query_options, query_globals,
                                                ExecEnv::GetInstance(), tracker);
            expect_default_scalar_and_counter_invariants(*state, 9);
        }
        {
            SCOPED_TRACE("MockRuntimeState()");
            PoisonedStorage<MockRuntimeState> state(pattern);
            expect_default_scalar_and_counter_invariants(*state, -1);
        }
        {
            SCOPED_TRACE("MockRuntimeState(query_globals)");
            PoisonedStorage<MockRuntimeState> state(pattern, query_globals);
            expect_default_scalar_and_counter_invariants(*state, -1);
        }
    }
}

} // namespace doris
