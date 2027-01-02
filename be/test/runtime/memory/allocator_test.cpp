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

#include "core/allocator.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>

#include <memory>

#include "common/exception.h"
#include "core/allocator_fwd.h"
#include "gtest/gtest_pred_impl.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"

namespace doris {

template <typename T>
void test_allocator(T allocator) {
    auto ptr = allocator.alloc(4096);
    EXPECT_NE(nullptr, ptr);
    ptr = allocator.realloc(ptr, 4096, 4096 * 1024);
    EXPECT_NE(nullptr, ptr);
    allocator.free(ptr, 4096 * 1024);

    ptr = allocator.alloc(100);
    EXPECT_NE(nullptr, ptr);
    ptr = allocator.realloc(ptr, 100, 100 * 1024);
    EXPECT_NE(nullptr, ptr);
    allocator.free(ptr, 100 * 1024);
}

void test_normal() {
    {
        test_allocator(Allocator<false, false, false>());
        test_allocator(Allocator<false, false, true>());
        test_allocator(Allocator<false, true, false>());
        test_allocator(Allocator<false, true, true>());
        test_allocator(Allocator<true, false, false>());
        test_allocator(Allocator<true, false, true>());
        test_allocator(Allocator<true, true, false>());
        test_allocator(Allocator<true, true, true>());
    }
}

TEST(AllocatorTest, RejectRequestInInnermostOperator) {
    RuntimeState state;
    TUniqueId instance_id;
    instance_id.hi = 0xabc;
    instance_id.lo = 0x123;
    ASSERT_TRUE(state.init(instance_id, TQueryOptions {}, TQueryGlobals {}, state.exec_env()).ok());
    state.set_pipeline_id(3);
    state.set_task_id(7);
    const std::string parent = "SELECT_OPERATOR";
    const std::string child = "HASH_JOIN_OPERATOR";
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "AllocatorTest", 4096);
    SCOPED_ATTACH_TASK(tracker);
    Allocator<false, false, false> allocator;
    Status status;
    {
        ScopedOperatorContext outer(&state, parent, 1, 4);
        void* data = allocator.alloc(32);
        auto grow = [&] {
            ScopedOperatorContext inner(&state, child, 2, 5);
            data = allocator.realloc(data, 32, 12345);
        };
        ASSIGN_STATUS_IF_CATCH_EXCEPTION(grow(), status);
        allocator.free(data, 32);
        ASSERT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
        const auto message = status.to_string();
        EXPECT_NE(message.find("requested_bytes=12345, previous_bytes=32"), std::string::npos);
        EXPECT_NE(message.find("operator=HASH_JOIN_OPERATOR, node_id=2, instance_id=abc-123, "
                               "operator_id=5"),
                  std::string::npos);
        EXPECT_NE(message.find("pipeline_id=3, task_id=7"), std::string::npos);

        ASSIGN_STATUS_IF_CATCH_EXCEPTION(allocator.alloc(6789), status);
        EXPECT_NE(status.to_string().find("requested_bytes=6789, operator=SELECT_OPERATOR"),
                  std::string::npos);
    }
    EXPECT_EQ(thread_context()->current_operator, nullptr);
}

TEST(AllocatorTest, TestNormal) {
    test_normal();
}

} // namespace doris
