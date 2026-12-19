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

#include <gtest/gtest.h>

#include <limits>
#include <memory>

#include "common/config.h"
#include "common/thread_safety_annotations.h"
#include "exec/pipeline/thrift_builder.h"
#include "exec/runtime_filter/runtime_filter_merger.h"
#include "exec/runtime_filter/runtime_filter_mgr.h"
#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "service/backend_options.h"

namespace doris {

class RecursiveRoundControlTest : public testing::Test {
protected:
    void SetUp() override {
        auto options = TQueryOptionsBuilder().build();
        TNetworkAddress address;
        address.hostname = BackendOptions::get_localhost();
        address.port = config::brpc_port;
        _query_ctx = QueryContext::create(TUniqueId(), ExecEnv::GetInstance(), options, address,
                                          true, address, QuerySource::INTERNAL_FRONTEND);
        auto params =
                TRuntimeFilterParamsBuilder()
                        .add_rid_to_runtime_filter(
                                0, TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build())
                        .add_rid_to_runtime_filter(
                                1,
                                TRuntimeFilterDescBuilder(1).add_planId_to_target_expr(0).build())
                        .add_runtime_filter_builder_num(1, 2)
                        .add_rid_to_target_paramv2(1, {TRuntimeFilterTargetParamsV2()})
                        .add_runtime_filter_builder_num(0, 2)
                        .add_rid_to_target_paramv2(0, {TRuntimeFilterTargetParamsV2()})
                        .build();
        ASSERT_TRUE(_entity.init(_query_ctx, params).ok());
        _filter_ids.Add(0);
    }

    GlobalMergeContext& merge_context() {
        SharedLockGuard lock(_entity._filter_map_mutex);
        return _entity._filter_map.at(0);
    }

    std::shared_ptr<QueryContext> _query_ctx;
    RuntimeFilterMergeControllerEntity _entity;
    google::protobuf::RepeatedField<int32_t> _filter_ids;
};

TEST_F(RecursiveRoundControlTest, DuplicateResetMustPreserveCurrentRound) {
    ASSERT_TRUE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {0, 1}).ok());
    auto& context = merge_context();
    ASSERT_EQ(context.stage, 1);
    auto first_merger = context.merger;

    PSendFilterSizeRequest size_request;
    size_request.set_filter_id(0);
    size_request.set_stage(1);
    size_request.set_filter_size(7);
    ASSERT_TRUE(_entity.send_filter_size(_query_ctx, &size_request).ok());
    ASSERT_EQ(first_merger->get_received_sum_size(), 7);

    // Replay the same logical reset, not a transition to another recursive round.
    ASSERT_TRUE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {0, 1}).ok());
    EXPECT_EQ(context.stage, 1);
    EXPECT_EQ(context.merger, first_merger);
    EXPECT_EQ(context.source_addrs.size(), 1);
    EXPECT_EQ(context.merger->get_received_sum_size(), 7);
}

TEST_F(RecursiveRoundControlTest, DuplicateFilterIdMustNotAdvanceTwice) {
    _filter_ids.Add(0);
    ASSERT_TRUE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {0, 1}).ok());
    EXPECT_EQ(merge_context().stage, 1);

    // A producer rebuilt once sends stage 1; a double reset must not discard it.
    PSendFilterSizeRequest size_request;
    size_request.set_filter_id(0);
    size_request.set_stage(1);
    size_request.set_filter_size(7);
    ASSERT_TRUE(_entity.send_filter_size(_query_ctx, &size_request).ok());
    EXPECT_EQ(merge_context().merger->get_received_sum_size(), 7);
}

TEST_F(RecursiveRoundControlTest, InvalidBatchPreservesEveryFilter) {
    auto merger = merge_context().merger;
    _filter_ids.Add(999);
    EXPECT_FALSE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {0, 1}).ok());
    EXPECT_EQ(merge_context().stage, 0);
    EXPECT_EQ(merge_context().merger, merger);
    _filter_ids.RemoveLast();
    EXPECT_FALSE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {0, 0}).ok());
    EXPECT_FALSE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {-1, 1}).ok());
    EXPECT_FALSE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {0, 2}).ok());
    EXPECT_EQ(merge_context().stage, 0);
    EXPECT_EQ(merge_context().merger, merger);
}

TEST_F(RecursiveRoundControlTest, OverlappingControllersAndStaleRequests) {
    for (auto target :
         {RecursiveCteRound {10, 1}, RecursiveCteRound {20, 1}, RecursiveCteRound {10, 2}}) {
        ASSERT_TRUE(_entity.reset_global_rf(_query_ctx.get(), _filter_ids, target).ok());
    }
    auto& context = merge_context();
    ASSERT_EQ(context.stage, 3);
    auto merger = context.merger;
    context.arrive_id.insert(UniqueId(1, 1));
    context.sync_size_callbacks.resize(1);
    context.publish_callbacks.resize(2);
    context.done = true;
    for (auto target :
         {RecursiveCteRound {10, 1}, RecursiveCteRound {20, 1}, RecursiveCteRound {10, 2}}) {
        ASSERT_TRUE(_entity.reset_global_rf(_query_ctx.get(), _filter_ids, target).ok());
    }
    EXPECT_EQ(context.stage, 3);
    EXPECT_EQ(context.merger, merger);
    EXPECT_EQ(context.arrive_id.size(), 1);
    EXPECT_EQ(context.sync_size_callbacks.size(), 1);
    EXPECT_EQ(context.publish_callbacks.size(), 2);
    EXPECT_TRUE(context.done);
    ASSERT_TRUE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {10, 3}).ok());
    EXPECT_EQ(context.stage, 4);
    EXPECT_NE(context.merger, merger);
    EXPECT_TRUE(context.arrive_id.empty());
    EXPECT_TRUE(context.sync_size_callbacks.empty());
    EXPECT_TRUE(context.publish_callbacks.empty());
    EXPECT_FALSE(context.done);
    PSendFilterSizeRequest size;
    size.set_filter_id(0);
    size.set_filter_size(7);
    size.set_stage(3);
    ASSERT_TRUE(_entity.send_filter_size(_query_ctx, &size).ok());
    EXPECT_EQ(context.merger->get_received_sum_size(), 0);
    size.set_stage(4);
    ASSERT_TRUE(_entity.send_filter_size(_query_ctx, &size).ok());
    EXPECT_EQ(context.merger->get_received_sum_size(), 7);
}

TEST_F(RecursiveRoundControlTest, MultiFilterPreflightAndLegacy) {
    _filter_ids.Add(1);
    _filter_ids.Add(0);
    ASSERT_TRUE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {0, 1}).ok());
    auto merger = merge_context().merger;
    ASSERT_TRUE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {0, 1}).ok());
    EXPECT_EQ(merge_context().merger, merger);
    EXPECT_EQ(merge_context().stage, 1);
    {
        SharedLockGuard lock(_entity._filter_map_mutex);
        // The second filter rejects the batch after the first passed preflight.
        _entity._filter_map.at(1).stage = std::numeric_limits<uint32_t>::max();
    }
    EXPECT_FALSE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {0, 2}).ok());
    EXPECT_EQ(merge_context().stage, 1);
    EXPECT_EQ(merge_context().merger, merger);
    _filter_ids.Clear();
    _filter_ids.Add(0);
    ASSERT_TRUE(_entity.reset_global_rf(_query_ctx.get(), _filter_ids).ok());
    EXPECT_EQ(merge_context().stage, 2);
    ASSERT_TRUE(_entity.reset_global_rf(_query_ctx.get(), _filter_ids).ok());
    EXPECT_EQ(merge_context().stage, 3);
}

TEST_F(RecursiveRoundControlTest, MergerPreparationFailureCannotPartiallyResetBatch) {
    auto first = merge_context().merger;
    {
        SharedLockGuard lock(_entity._filter_map_mutex);
        auto& expr = _entity._filter_map.at(1).runtime_filter_desc.src_expr;
        // A second unconsumed node makes expression reconstruction fail after
        // create() has assigned its output, rather than injecting allocation failure.
        expr.nodes.push_back(expr.nodes.front());
    }
    _filter_ids.Add(1);
    EXPECT_FALSE(
            _entity.reset_global_rf(_query_ctx.get(), _filter_ids, RecursiveCteRound {0, 1}).ok());
    EXPECT_EQ(merge_context().merger, first);
    EXPECT_EQ(merge_context().stage, 0);
    EXPECT_EQ(merge_context().completed_rounds.at(0), 0);
}

TEST_F(RecursiveRoundControlTest, QueryWatermarkSurvivesSourceReconstructionAndOverflow) {
    RecursiveCteRound target;
    ASSERT_TRUE(_query_ctx->next_recursive_cte_round(0, &target).ok());
    EXPECT_EQ(target.round, 1);
    RecursiveCteRound retry;
    ASSERT_TRUE(_query_ctx->next_recursive_cte_round(0, &retry).ok());
    EXPECT_EQ(retry.round, 1);
    _query_ctx->complete_recursive_cte_round(target);
    ASSERT_TRUE(_query_ctx->next_recursive_cte_round(0, &target).ok());
    EXPECT_EQ(target.round, 2);
    ASSERT_TRUE(_query_ctx->next_recursive_cte_round(1, &retry).ok());
    EXPECT_EQ(retry.round, 1);
    _query_ctx->_recursive_cte_completed_rounds[0] = std::numeric_limits<uint32_t>::max();
    EXPECT_FALSE(_query_ctx->next_recursive_cte_round(0, &target).ok());
    EXPECT_TRUE((RecursiveCteRound {0, std::numeric_limits<uint32_t>::max()})
                        .check_after(std::numeric_limits<uint32_t>::max())
                        .ok());
}

} // namespace doris
