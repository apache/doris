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

#include <brpc/closure_guard.h>
#include <brpc/controller.h>
#include <brpc/server.h>
#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <vector>

#include "exec/operator/rec_cte_source_operator.h"
#include "exec/pipeline/thrift_builder.h"
#include "exec/runtime_filter/runtime_filter_merger.h"
#include "runtime/descriptor_helper.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "util/debug/leakcheck_disabler.h"
#include "util/defer_op.h"

namespace doris {

class RecursiveRoundService : public PBackendService {
public:
    enum class ResetMode { OK, APPLICATION_ERROR, TRANSPORT_ERROR, MISSING_STATUS, LOST_ACK };
    ResetMode mode = ResetMode::OK;
    std::atomic<int> rebuilds {0}, submits {0}, data {0};
    std::mutex mutex;
    std::vector<PRerunFragmentParams> reruns;
    std::vector<PResetGlobalRfParams> resets;
    std::shared_ptr<QueryContext> query;
    RuntimeFilterMergeControllerEntity merger;

    void reset_global_rf(google::protobuf::RpcController* controller,
                         const PResetGlobalRfParams* request, PResetGlobalRfResult* result,
                         google::protobuf::Closure* done) override {
        SCOPED_INIT_THREAD_CONTEXT();
        brpc::ClosureGuard guard(done);
        std::lock_guard lock(mutex);
        resets.push_back(*request);
        if (mode == ResetMode::LOST_ACK) {
            EXPECT_TRUE(merger.reset_global_rf(query.get(), request->filter_ids(),
                                               RecursiveCteRound {
                                                       request->target_round().controller_node_id(),
                                                       request->target_round().round()})
                                .ok());
        }
        if (mode == ResetMode::TRANSPORT_ERROR || mode == ResetMode::LOST_ACK) {
            controller->SetFailed("injected reset transport failure");
        } else if (mode == ResetMode::APPLICATION_ERROR) {
            Status::InvalidArgument("injected reset application failure")
                    .to_protobuf(result->mutable_status());
        } else if (mode == ResetMode::OK) {
            Status::OK().to_protobuf(result->mutable_status());
        }
    }

    void rerun_fragment(google::protobuf::RpcController*, const PRerunFragmentParams* request,
                        PRerunFragmentResult* result, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        std::lock_guard lock(mutex);
        reruns.push_back(*request);
        if (request->stage() == PRerunFragmentParams::REBUILD) ++rebuilds;
        if (request->stage() == PRerunFragmentParams::SUBMIT) ++submits;
        Status::OK().to_protobuf(result->mutable_status());
    }

    void transmit_rec_cte_block(google::protobuf::RpcController*, const PTransmitRecCTEBlockParams*,
                                PTransmitRecCTEBlockResult* result,
                                google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        ++data;
        Status::OK().to_protobuf(result->mutable_status());
    }
};

class RecursiveCteRoundRpcTest : public testing::Test {
protected:
    void SetUp() override {
        ASSERT_EQ(server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
        {
            debug::ScopedLeakCheckDisabler disable_lsan;
            ASSERT_EQ(server.Start("127.0.0.1:0", nullptr), 0);
        }
        address.hostname = "127.0.0.1";
        address.port = server.listen_address().port;
        cache = std::make_unique<BrpcClientCache<PBackendService_Stub>>();
        env._internal_client_cache = cache.get();
        options = TQueryOptionsBuilder().build();
        query = QueryContext::create(TUniqueId(), &env, options, address, true, address,
                                     QuerySource::INTERNAL_FRONTEND);
        auto params =
                TRuntimeFilterParamsBuilder()
                        .add_rid_to_runtime_filter(
                                0, TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build())
                        .add_runtime_filter_builder_num(0, 2)
                        .add_rid_to_target_paramv2(0, {TRuntimeFilterTargetParamsV2()})
                        .build();
        params.__set_runtime_filter_merge_addr(address);
        query->runtime_filter_mgr()->set_runtime_filter_params(params);
        service.query = query;
        ASSERT_TRUE(service.merger.init(query, params).ok());
    }
    void TearDown() override {
        server.Stop(0);
        server.Join();
        service.query.reset();
        query.reset();
        env._internal_client_cache = nullptr;
    }

    // Recreate the entire source and local state each time. Only QueryContext keeps
    // the controller watermark; local recursion depth starts at zero again.
    Status run_source() {
        auto state = RuntimeState::create_unique(TUniqueId(), 0, options, query->query_globals,
                                                 ExecEnv::GetInstance(), query.get());
        state->resize_op_id_to_local_state(-1);
        ObjectPool pool;
        TDescriptorTableBuilder table_builder;
        TTupleDescriptorBuilder().build(&table_builder);
        DescriptorTbl* descs = nullptr;
        RETURN_IF_ERROR(DescriptorTbl::create(&pool, table_builder.desc_tbl(), &descs));
        TRecCTEResetInfo reset_info;
        reset_info.__set_fragment_id(2);
        reset_info.__set_addr(address);
        TRecCTETarget target;
        target.__set_addr(address);
        TRecCTENode rec;
        rec.__set_is_union_all(true);
        rec.__set_fragments_to_reset({reset_info});
        rec.__set_rec_side_runtime_filter_ids({0});
        TPlanNode node;
        node.__set_node_id(0);
        node.__set_row_tuples({0});
        node.__set_node_type(TPlanNodeType::REC_CTE_NODE);
        node.__set_rec_cte_node(rec);
        RecCTESourceOperatorX op(&pool, node, 0, *descs);
        RecCTESharedState shared;
        shared.targets = {target};
        auto local = RecCTESourceLocalState::create_unique(state.get(), &op);
        local->_shared_state = &shared;
        state->emplace_local_state(0, std::move(local));
        auto status = op._recursive_process(state.get(), 0);
        EXPECT_EQ(shared.current_round, 0);
        state.reset();
        return status;
    }

    ExecEnv env;
    std::unique_ptr<BrpcClientCache<PBackendService_Stub>> cache;
    RecursiveRoundService service;
    brpc::Server server;
    TNetworkAddress address;
    TQueryOptions options;
    std::shared_ptr<QueryContext> query;
};

TEST_F(RecursiveCteRoundRpcTest, SameIdentityForResetAndRebuildAcrossSourceReconstruction) {
    ASSERT_TRUE(run_source().ok());
    ASSERT_TRUE(run_source().ok());
    EXPECT_EQ(service.rebuilds, 2);
    EXPECT_EQ(service.submits, 2);
    EXPECT_EQ(service.data, 2);
    std::lock_guard lock(service.mutex);
    ASSERT_EQ(service.resets.size(), 2);
    ASSERT_EQ(service.reruns.size(), 6);
    for (uint32_t i = 0; i < 2; ++i) {
        EXPECT_EQ(service.resets[i].target_round().controller_node_id(), 0);
        EXPECT_EQ(service.resets[i].target_round().round(), i + 1);
        EXPECT_EQ(service.reruns[i * 3].stage(), PRerunFragmentParams::WAIT_FOR_DESTROY);
        EXPECT_FALSE(service.reruns[i * 3].has_target_round());
        EXPECT_EQ(service.reruns[i * 3 + 1].stage(), PRerunFragmentParams::REBUILD);
        EXPECT_TRUE(service.reruns[i * 3 + 1].has_target_round());
        EXPECT_EQ(service.reruns[i * 3 + 1].target_round().controller_node_id(), 0);
        EXPECT_EQ(service.reruns[i * 3 + 1].target_round().round(), i + 1);
        EXPECT_EQ(service.reruns[i * 3 + 2].stage(), PRerunFragmentParams::SUBMIT);
        EXPECT_FALSE(service.reruns[i * 3 + 2].has_target_round());
    }
}

TEST_F(RecursiveCteRoundRpcTest, ResetErrorsStopBeforeRebuildSubmitAndData) {
    for (auto mode : {RecursiveRoundService::ResetMode::APPLICATION_ERROR,
                      RecursiveRoundService::ResetMode::TRANSPORT_ERROR,
                      RecursiveRoundService::ResetMode::MISSING_STATUS}) {
        service.mode = mode;
        auto status = run_source();
        EXPECT_FALSE(status.ok());
        if (mode == RecursiveRoundService::ResetMode::APPLICATION_ERROR) {
            EXPECT_NE(status.to_string().find("injected reset application failure"),
                      std::string::npos);
        } else if (mode == RecursiveRoundService::ResetMode::TRANSPORT_ERROR) {
            EXPECT_TRUE(status.is<ErrorCode::NETWORK_ERROR>());
        } else {
            EXPECT_NE(status.to_string().find("response has no status"), std::string::npos);
        }
        EXPECT_EQ(service.rebuilds, 0);
        EXPECT_EQ(service.submits, 0);
        EXPECT_EQ(service.data, 0);
        RecursiveCteRound next;
        ASSERT_TRUE(query->next_recursive_cte_round(0, &next).ok());
        EXPECT_EQ(next.round, 1);
    }
}

TEST_F(RecursiveCteRoundRpcTest, LostAckDoesNotAdvanceSourceOrResetMergerAgain) {
    service.mode = RecursiveRoundService::ResetMode::LOST_ACK;
    EXPECT_FALSE(run_source().ok());
    EXPECT_EQ(service.rebuilds, 0);
    EXPECT_EQ(service.submits, 0);
    EXPECT_EQ(service.data, 0);
    GlobalMergeContext* context;
    {
        SharedLockGuard lock(service.merger._filter_map_mutex);
        context = &service.merger._filter_map.at(0);
    }
    ASSERT_EQ(context->stage, 1);
    auto merger = context->merger;
    PSendFilterSizeRequest size;
    size.set_filter_id(0);
    size.set_stage(1);
    size.set_filter_size(7);
    ASSERT_TRUE(service.merger.send_filter_size(query, &size).ok());
    google::protobuf::RepeatedField<int32_t> ids;
    ids.Add(0);
    ASSERT_TRUE(service.merger.reset_global_rf(query.get(), ids, RecursiveCteRound {0, 1}).ok());
    EXPECT_EQ(context->merger, merger);
    EXPECT_EQ(merger->get_received_sum_size(), 7);
    EXPECT_EQ(context->stage, 1);
    RecursiveCteRound next;
    ASSERT_TRUE(query->next_recursive_cte_round(0, &next).ok());
    EXPECT_EQ(next.round, 1);
}

TEST_F(RecursiveCteRoundRpcTest, OptionalWirePresencePreservesLegacyAndNodeZero) {
    PResetGlobalRfParams request, parsed;
    ASSERT_TRUE(parsed.ParseFromString(request.SerializeAsString()));
    EXPECT_FALSE(parsed.has_target_round());
    request.mutable_target_round()->set_controller_node_id(0);
    ASSERT_TRUE(parsed.ParseFromString(request.SerializeAsString()));
    EXPECT_TRUE(parsed.target_round().has_controller_node_id());
    EXPECT_FALSE(parsed.target_round().has_round());
    request.mutable_target_round()->set_round(1);
    ASSERT_TRUE(parsed.ParseFromString(request.SerializeAsString()));
    EXPECT_EQ(parsed.target_round().round(), 1);
}

} // namespace doris
