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

#include <gen_cpp/DorisExternalService_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gtest/gtest.h>

#include <barrier>
#include <cstdint>
#include <memory>
#include <regex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/thread_safety_annotations.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exec/pipeline/thrift_builder.h"
#include "exec/runtime_filter/runtime_filter_consumer.h"
#include "exec/runtime_filter/runtime_filter_merger.h"
#include "exec/runtime_filter/runtime_filter_mgr.h"
#include "exec/runtime_filter/runtime_filter_producer.h"
#include "runtime/descriptor_helper.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/frontend_info.h"
#include "runtime/index_policy/index_policy_mgr.h"
#include "runtime/query_context.h"
#include "runtime/runtime_query_statistics_mgr.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_group/workload_group_manager.h"
#include "storage/id_manager.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/uid_util.h"

namespace doris {

class FragmentMgrCrossClusterCancelTest : public testing::Test {
public:
    void SetUp() override {
        // Make frontends list deterministic for this ExecEnv instance.
        _exec_env.update_frontends({});

        _exec_env._workload_group_manager = new WorkloadGroupMgr();
        // Ensure there is a "normal" workload group, otherwise WorkloadGroupMgr::get_group() will throw.
        WorkloadGroupInfo normal_wg_info {.id = 1, .name = "normal"};
        _exec_env._workload_group_manager->get_or_create_workload_group(normal_wg_info);

        _exec_env._runtime_query_statistics_mgr = &_statistics_mgr;
        _exec_env._fragment_mgr = new FragmentMgr(&_exec_env);
    }

    void TearDown() override {
        if (_exec_env._fragment_mgr != nullptr) {
            _exec_env._fragment_mgr->stop();
        }
        delete _exec_env._fragment_mgr;
        _exec_env._fragment_mgr = nullptr;
        _exec_env._runtime_query_statistics_mgr = nullptr;
        delete _exec_env._workload_group_manager;
        _exec_env._workload_group_manager = nullptr;
        _exec_env.update_frontends({});
    }

protected:
    static TDescriptorTable _make_min_desc_tbl() {
        TDescriptorTableBuilder dtb;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(TYPE_INT)
                                       .nullable(true)
                                       .column_name("c1")
                                       .column_pos(1)
                                       .build());
        tuple_builder.build(&dtb);
        return dtb.desc_tbl();
    }

    static TQueryOptions _make_min_query_options(int64_t fe_process_uuid) {
        TQueryOptions query_options;
        query_options.__set_query_type(TQueryType::SELECT);
        query_options.__set_execution_timeout(60);
        query_options.__set_query_timeout(60);
        query_options.__set_mem_limit(64L * 1024 * 1024);
        query_options.__set_fe_process_uuid(fe_process_uuid);
        return query_options;
    }

    RuntimeQueryStatisticsMgr _statistics_mgr;
    ExecEnv _exec_env;
};

TEST_F(FragmentMgrCrossClusterCancelTest, RegisterOnlyAfterQueryInitializationSucceeds) {
    TNetworkAddress fe;
    fe.hostname = "fe-a";
    fe.port = 9030;
    TPipelineFragmentParams params;
    params.query_id.__set_lo(1);
    params.__set_coord(fe);
    params.__set_current_connect_fe(fe);
    params.__set_query_options(_make_min_query_options(123));
    params.__set_desc_tbl(_make_min_desc_tbl());

    // Missing builder information makes runtime filter initialization fail after WG assignment.
    TRuntimeFilterParams filters;
    filters.__set_rid_to_runtime_filter({{1, TRuntimeFilterDesc {}}});
    TRuntimeFilterInfo info;
    info.__set_runtime_filter_params(filters);
    TPipelineFragmentParamsList parent;
    parent.__set_runtime_filter_info(info);
    std::shared_ptr<QueryContext> query_ctx;
    auto* mgr = _exec_env.fragment_mgr();
    auto status = mgr->_get_or_create_query_ctx(params, parent, QuerySource::INTERNAL_FRONTEND,
                                                query_ctx);
    ASSERT_FALSE(status.ok());
    ASSERT_NE(query_ctx, nullptr);
    ASSERT_NE(query_ctx->workload_group(), nullptr);
    std::vector<std::shared_ptr<ResourceContext>> registered;
    _statistics_mgr.get_tasks_resource_context(registered);
    ASSERT_TRUE(registered.empty());

    params.query_id.__set_lo(2);
    status = mgr->_get_or_create_query_ctx(params, {}, QuerySource::INTERNAL_FRONTEND, query_ctx);
    ASSERT_TRUE(status.ok()) << status.to_string();
    _statistics_mgr.get_tasks_resource_context(registered);
    ASSERT_EQ(registered.size(), 1);
    EXPECT_EQ(registered.front(), query_ctx->resource_ctx());
    auto* controller = registered.front()->task_controller();
    EXPECT_EQ(controller->task_id(), params.query_id);
    EXPECT_EQ(controller->fe_addr(), fe);
    EXPECT_EQ(controller->query_type(), TQueryType::SELECT);
    ASSERT_NE(registered.front()->workload_group(), nullptr);
    EXPECT_EQ(registered.front()->workload_group()->id(), 1);
}

TEST_F(FragmentMgrCrossClusterCancelTest,
       MarkQuerySourceAsExternalFrontendWhenCoordinatorNotLocal) {
    auto* fragment_mgr = _exec_env.fragment_mgr();
    ASSERT_NE(fragment_mgr, nullptr);

    TUniqueId query_id;
    query_id.__set_hi(1);
    query_id.__set_lo(2);

    TNetworkAddress coord;
    coord.hostname = "fe-a";
    coord.port = 9030;

    TPipelineFragmentParams params;
    params.__set_query_id(query_id);
    params.__set_is_simplified_param(false);
    params.__set_coord(coord);
    params.__set_is_nereids(false);
    params.__set_current_connect_fe(coord);
    params.__set_fragment_num_on_host(1);
    params.__set_query_options(_make_min_query_options(/*fe_process_uuid*/ 123));
    params.__set_desc_tbl(_make_min_desc_tbl());

    std::shared_ptr<QueryContext> query_ctx;
    TPipelineFragmentParamsList parent;
    auto st = fragment_mgr->_get_or_create_query_ctx(params, parent, QuerySource::INTERNAL_FRONTEND,
                                                     query_ctx);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_NE(query_ctx, nullptr);
    EXPECT_EQ(query_ctx->get_query_source(), QuerySource::EXTERNAL_FRONTEND);
}

TEST_F(FragmentMgrCrossClusterCancelTest, CancelWorkerInvalidQueryDetectionSkipsExternalFrontend) {
    auto* fragment_mgr = _exec_env.fragment_mgr();
    ASSERT_NE(fragment_mgr, nullptr);

    TUniqueId query_id;
    query_id.__set_hi(3);
    query_id.__set_lo(4);

    TNetworkAddress coord;
    coord.hostname = "fe-b";
    coord.port = 9030;

    TPipelineFragmentParams params;
    params.__set_query_id(query_id);
    params.__set_is_simplified_param(false);
    params.__set_coord(coord);
    params.__set_is_nereids(false);
    params.__set_current_connect_fe(coord);
    params.__set_fragment_num_on_host(1);
    params.__set_query_options(_make_min_query_options(/*fe_process_uuid*/ 456));
    params.__set_desc_tbl(_make_min_desc_tbl());

    std::shared_ptr<QueryContext> query_ctx;
    TPipelineFragmentParamsList parent;
    auto st = fragment_mgr->_get_or_create_query_ctx(params, parent, QuerySource::INTERNAL_FRONTEND,
                                                     query_ctx);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_NE(query_ctx, nullptr);
    ASSERT_EQ(query_ctx->get_query_source(), QuerySource::EXTERNAL_FRONTEND);

    std::vector<TUniqueId> queries_lost_coordinator;
    std::vector<TUniqueId> queries_pipeline_task_leak;
    std::map<int64_t, std::unordered_set<TUniqueId>> running_queries_on_all_fes;
    std::map<TNetworkAddress, FrontendInfo> running_fes;
    timespec ts;
    ts.tv_sec = 0;
    ts.tv_nsec = 0;

    fragment_mgr->_collect_invalid_queries(queries_lost_coordinator, queries_pipeline_task_leak,
                                           running_queries_on_all_fes, running_fes, ts);
    EXPECT_TRUE(queries_lost_coordinator.empty());
    EXPECT_TRUE(queries_pipeline_task_leak.empty());
}

TEST(FragmentMgrDelayDeleteMapTest, ClearShouldNotAbortWhenReleasingLastQueryContextRef) {
    auto* exec_env = ExecEnv::GetInstance();
    auto* previous_fragment_mgr = exec_env->_fragment_mgr;
    exec_env->_fragment_mgr = new FragmentMgr(exec_env);

    TUniqueId query_id;
    query_id.__set_hi(101);
    query_id.__set_lo(202);

    TQueryOptions query_options;
    query_options.__set_query_type(TQueryType::SELECT);
    query_options.__set_execution_timeout(60);
    query_options.__set_mem_limit(64L * 1024 * 1024);

    TNetworkAddress fe_addr;
    fe_addr.hostname = "127.0.0.1";
    fe_addr.port = 9030;

    auto query_ctx =
            QueryContext::create(query_id, exec_env, query_options, fe_addr,
                                 /*is_nereids*/ true, fe_addr, QuerySource::INTERNAL_FRONTEND);
    exec_env->_fragment_mgr->_query_ctx_map_delay_delete.insert(query_id, query_ctx);
    query_ctx.reset();

    exec_env->_fragment_mgr->_query_ctx_map_delay_delete.clear();
    exec_env->_fragment_mgr->stop();
    delete exec_env->_fragment_mgr;
    exec_env->_fragment_mgr = previous_fragment_mgr;
}

TEST(FragmentMgrRerunnableParamsTest, StopReleasesLastQueryContextRefOutsideLock) {
    auto* exec_env = ExecEnv::GetInstance();
    auto* previous_fragment_mgr = exec_env->_fragment_mgr;
    auto* fragment_mgr = new FragmentMgr(exec_env);
    exec_env->_fragment_mgr = fragment_mgr;

    TUniqueId query_id;
    query_id.__set_hi(303);
    query_id.__set_lo(404);

    TQueryOptions query_options;
    query_options.__set_query_type(TQueryType::SELECT);
    query_options.__set_execution_timeout(60);
    query_options.__set_mem_limit(64L * 1024 * 1024);

    TNetworkAddress fe_addr;
    fe_addr.hostname = "127.0.0.1";
    fe_addr.port = 9030;

    auto query_ctx =
            QueryContext::create(query_id, exec_env, query_options, fe_addr,
                                 /*is_nereids*/ true, fe_addr, QuerySource::INTERNAL_FRONTEND);
    std::weak_ptr<QueryContext> weak_query_ctx = query_ctx;
    {
        std::lock_guard<std::mutex> lock(fragment_mgr->_rerunnable_params_lock);
        fragment_mgr->_rerunnable_params_map[{query_id, 1}].query_ctx = query_ctx;
    }
    query_ctx.reset();

    EXPECT_FALSE(weak_query_ctx.expired());
    fragment_mgr->stop();
    EXPECT_TRUE(weak_query_ctx.expired());

    exec_env->_fragment_mgr = previous_fragment_mgr;
    delete fragment_mgr;
}

TEST_F(FragmentMgrCrossClusterCancelTest, RebuildRestoresFragmentExecutingCount) {
    auto* fragment_mgr = _exec_env.fragment_mgr();
    constexpr auto debug_point_name = "fault_inject::PipelineFragmentContext::prepare.skip";
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add(debug_point_name);

    TUniqueId query_id;
    query_id.__set_hi(505);
    query_id.__set_lo(606);
    constexpr int fragment_id = 1;
    Defer cleanup([&] {
        DebugPoints::instance()->remove(debug_point_name);
        fragment_mgr->remove_pipeline_context({query_id, fragment_id});
        fragment_mgr->remove_query_context(query_id);
    });

    TPipelineFragmentParams params;
    params.__set_query_id(query_id);
    params.__set_fragment_id(fragment_id);
    params.__set_need_notify_close(true);
    params.__set_is_simplified_param(false);
    TNetworkAddress coord;
    coord.hostname = "fe-rebuild";
    coord.port = 9030;
    params.__set_coord(coord);
    params.__set_is_nereids(true);
    params.__set_current_connect_fe(coord);
    params.__set_fragment_num_on_host(1);
    params.__set_query_options(_make_min_query_options(/*fe_process_uuid*/ 789));
    params.__set_desc_tbl(_make_min_desc_tbl());

    std::shared_ptr<QueryContext> query_ctx;
    TPipelineFragmentParamsList parent;
    ASSERT_TRUE(fragment_mgr
                        ->_get_or_create_query_ctx(params, parent, QuerySource::INTERNAL_FRONTEND,
                                                   query_ctx)
                        .ok());
    ASSERT_NE(query_ctx, nullptr);
    {
        std::lock_guard lock(fragment_mgr->_rerunnable_params_lock);
        auto& info = fragment_mgr->_rerunnable_params_map[{query_id, fragment_id}];
        info.params = params;
        info.query_ctx = query_ctx;
    }

    const auto count_before_rebuild = get_fragment_executing_count();
    auto st =
            fragment_mgr->rerun_fragment({}, query_id, fragment_id, PRerunFragmentParams::REBUILD);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(fragment_mgr->_pipeline_map.num_items(), 1);
    EXPECT_EQ(get_fragment_executing_count(), count_before_rebuild + 1);

    fragment_mgr->remove_pipeline_context({query_id, fragment_id});
    EXPECT_EQ(get_fragment_executing_count(), count_before_rebuild);
}

TEST_F(FragmentMgrCrossClusterCancelTest, DumpPipelineTasksWithGlobalRfReset) {
    auto* fragment_mgr = _exec_env.fragment_mgr();
    EXPECT_EQ(fragment_mgr->dump_pipeline_tasks(0),
              "0 pipeline fragment contexts are still running! duration_limit=0\n");

    TUniqueId query_id;
    query_id.__set_hi(707);
    query_id.__set_lo(808);
    constexpr int fragment_id = 1;
    constexpr int filter_id = 7;
    TNetworkAddress coord;
    coord.hostname = "127.0.0.1";
    coord.port = 9030;
    auto query_ctx = QueryContext::create(query_id, &_exec_env, _make_min_query_options(789), coord,
                                          true, coord, QuerySource::INTERNAL_FRONTEND);
    SCOPED_ATTACH_TASK(query_ctx->resource_ctx());
    auto handler = std::make_shared<RuntimeFilterMergeControllerEntity>();
    auto rf_params =
            TRuntimeFilterParamsBuilder()
                    .add_rid_to_runtime_filter(
                            filter_id, TRuntimeFilterDescBuilder(filter_id).set_mode(false).build())
                    .add_runtime_filter_builder_num(filter_id, 3)
                    .add_rid_to_target_paramv2(filter_id)
                    .build();
    ASSERT_TRUE(handler->init(query_ctx, rf_params).ok());
    query_ctx->set_merge_controller_handler(handler);
    TPipelineFragmentParams params;
    params.__set_fragment_id(fragment_id);
    params.__set_need_notify_close(false);
    auto pfc = std::make_shared<PipelineFragmentContext>(query_id, params, query_ctx, &_exec_env,
                                                         FragmentMgr::FinishCallback());
    const auto key = std::make_pair(query_id, fragment_id);
    // This diagnostic-only PFC has no tasks or execution-count increment. Erase directly
    // rather than calling remove_pipeline_context(), which decrements that count.
    fragment_mgr->_pipeline_map.insert(key, pfc);
    Defer cleanup([&] { fragment_mgr->_pipeline_map.erase(key); });

    const std::string query_heading = "QueryId: " + print_id(query_id);
    auto initial_dump = fragment_mgr->dump_pipeline_tasks(0);
    EXPECT_NE(initial_dump.find(query_heading), std::string::npos);
    EXPECT_NE(initial_dump.find("global_runtime_filter_mgr:"), std::string::npos);
    EXPECT_NE(initial_dump.find("RuntimeFilterMergeControllerEntity Info:"), std::string::npos);
    EXPECT_NE(initial_dump.find("filter_id: 7, stage: 0, Merger:"), std::string::npos);
    EXPECT_NE(initial_dump.find("No.0 (elapse_second="), std::string::npos);
    EXPECT_NE(initial_dump.find("PipelineFragmentContext Info:"), std::string::npos);
    auto filtered_dump = fragment_mgr->dump_pipeline_tasks(3600);
    EXPECT_EQ(filtered_dump.find(query_heading), std::string::npos);
    EXPECT_EQ(filtered_dump.find("PipelineFragmentContext Info:"), std::string::npos);

    google::protobuf::RepeatedField<int32_t> filter_ids;
    filter_ids.Add(filter_id);
    constexpr int rounds = 32;
    std::barrier rendezvous(2);
    std::vector<Status> reset_results(rounds);
    std::vector<std::string> dumps(rounds);
    std::thread resetter([&] {
        SCOPED_ATTACH_TASK(query_ctx->resource_ctx());
        for (int round = 0; round < rounds; ++round) {
            rendezvous.arrive_and_wait();
            reset_results[round] = query_ctx->reset_global_rf(filter_ids);
            rendezvous.arrive_and_wait();
        }
    });
    std::thread dumper([&] {
        for (int round = 0; round < rounds; ++round) {
            rendezvous.arrive_and_wait();
            dumps[round] = fragment_mgr->dump_pipeline_tasks(0);
            rendezvous.arrive_and_wait();
        }
    });
    resetter.join();
    dumper.join();

    const std::regex rf_line(
            "filter_id: 7, stage: ([0-9]+), Merger: \\([^\\n]*mode: GLOBAL, stage: ([0-9]+)");
    for (int round = 0; round < rounds; ++round) {
        ASSERT_TRUE(reset_results[round].ok()) << reset_results[round].to_string();
        std::smatch match;
        ASSERT_TRUE(std::regex_search(dumps[round], match, rf_line)) << dumps[round];
        int stage = std::stoi(match[1]);
        EXPECT_EQ(stage, std::stoi(match[2]));
        EXPECT_GE(stage, round);
        EXPECT_LE(stage, round + 1);
    }
    auto final_dump = fragment_mgr->dump_pipeline_tasks(0);
    EXPECT_NE(final_dump.find("filter_id: 7, stage: 32, Merger:"), std::string::npos);
    EXPECT_NE(final_dump.find("mode: GLOBAL, stage: 32"), std::string::npos);
    EXPECT_TRUE(fragment_mgr->_pipeline_map.erase(key));
    EXPECT_EQ(fragment_mgr->dump_pipeline_tasks(0).find(query_heading), std::string::npos);
}

TEST_F(FragmentMgrCrossClusterCancelTest, LocalRuntimeFiltersKeepTheirRecursiveStage) {
    TUniqueId query_id;
    query_id.__set_hi(1111);
    query_id.__set_lo(1212);
    TNetworkAddress coord;
    coord.hostname = "127.0.0.1";
    coord.port = 9030;
    auto options = _make_min_query_options(789);
    auto query_ctx = QueryContext::create(query_id, &_exec_env, options, coord, true, coord,
                                          QuerySource::INTERNAL_FRONTEND);
    auto* mgr = query_ctx->runtime_filter_mgr();
    constexpr int filter_id = 7;
    auto desc = TRuntimeFilterDescBuilder(filter_id)
                        .set_mode(true)
                        .add_planId_to_target_expr(0)
                        .build();
    std::shared_ptr<LocalMergeContext> previous_context;
    for (uint32_t stage : {0U, 7U, 8U}) {
        SCOPED_TRACE(stage);
        TPipelineFragmentParams params;
        params.__set_fragment_id(1);
        params.__set_need_notify_close(false);
        auto pfc = std::make_shared<PipelineFragmentContext>(
                query_id, params, query_ctx, &_exec_env, FragmentMgr::FinishCallback());
        pfc->set_rec_cte_stage(stage);
        std::shared_ptr<LocalMergeContext> context;
        for (int instance = 0; instance < 2; ++instance) {
            RuntimeFilterMgr local_mgr(false);
            auto state = RuntimeState::create_unique(query_id, 1, options, query_ctx->query_globals,
                                                     &_exec_env, query_ctx.get());
            state->set_runtime_filter_mgr(&local_mgr);
            state->set_task_execution_context(pfc);
            std::shared_ptr<RuntimeFilterProducer> producer;
            ASSERT_TRUE(state->register_producer_runtime_filter(desc, &producer).ok());
            EXPECT_EQ(producer->stage(), stage);
            std::shared_ptr<LocalMergeContext> published;
            ASSERT_TRUE(mgr->get_local_merge_context(filter_id, stage, &published).ok());
            ASSERT_NE(published, nullptr);
            EXPECT_EQ(published->stage, stage);
            EXPECT_EQ(published->merger->stage(), stage);
            EXPECT_EQ(published->merger->get_expected_producer_num(), instance + 1);
            if (instance == 0) {
                EXPECT_NE(published, previous_context);
                context = published;
            } else {
                EXPECT_EQ(published, context);
            }
            for (bool need_local_merge : {false, true}) {
                std::shared_ptr<RuntimeFilterConsumer> consumer;
                ASSERT_TRUE(state->register_consumer_runtime_filter(desc, need_local_merge, 0,
                                                                    &consumer)
                                    .ok());
                auto* consumer_mgr = need_local_merge ? mgr : &local_mgr;
                auto consumers = consumer_mgr->get_consume_filters(filter_id);
                ASSERT_FALSE(consumers.empty());
                EXPECT_EQ(consumers.back(), consumer);
                EXPECT_EQ(consumers.back()->stage(), stage);
                EXPECT_NE(consumer->debug_string().find("stage: " + std::to_string(stage)),
                          std::string::npos);
            }
        }
        EXPECT_NE(context->merger->debug_string().find("stage: " + std::to_string(stage)),
                  std::string::npos);
        previous_context = context;
    }
}

TEST_F(FragmentMgrCrossClusterCancelTest, DumpPipelineTasksReleasesLocalMergerUnderQueryTracker) {
    class TrackerCheckingMerger final : public RuntimeFilterMerger {
    public:
        TrackerCheckingMerger(const TRuntimeFilterDesc* desc, RuntimeFilterMgr* mgr,
                              MemTrackerLimiter* tracker, bool* destroyed)
                : RuntimeFilterMerger(nullptr, desc),
                  _mgr(mgr),
                  _tracker(tracker),
                  _destroyed(destroyed) {}

        ~TrackerCheckingMerger() override {
            EXPECT_EQ(thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker(), _tracker);
            EXPECT_FALSE(thread_context()->is_attach_task());
            *_destroyed = true;
        }

        std::string debug_string() override {
            EXPECT_EQ(thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker(), _tracker);
            EXPECT_FALSE(thread_context()->is_attach_task());
            // Drop the manager's ownership while debug_string's snapshot still owns this
            // test merger. No Bloom buffer or concurrent recursive round is needed.
            LockGuard lock(_mgr->_lock);
            _mgr->_local_merge_map.clear();
            return "tracked local merger";
        }

    private:
        RuntimeFilterMgr* _mgr;
        MemTrackerLimiter* _tracker;
        bool* _destroyed;
    };

    TUniqueId query_id;
    query_id.__set_hi(909);
    query_id.__set_lo(1010);
    TNetworkAddress coord;
    coord.hostname = "127.0.0.1";
    coord.port = 9030;
    bool destroyed = false;
    auto query_ctx = QueryContext::create(query_id, &_exec_env, _make_min_query_options(789), coord,
                                          true, coord, QuerySource::INTERNAL_FRONTEND);
    constexpr int filter_id = 7;
    auto desc = TRuntimeFilterDescBuilder(filter_id).build();
    auto* mgr = query_ctx->runtime_filter_mgr();
    auto context = std::make_shared<LocalMergeContext>();
    context->merger = std::make_shared<TrackerCheckingMerger>(
            &desc, mgr, query_ctx->query_mem_tracker().get(), &destroyed);
    std::weak_ptr<RuntimeFilterMerger> merger = context->merger;
    {
        LockGuard lock(mgr->_lock);
        mgr->_local_merge_map.emplace(filter_id, std::move(context));
    }

    TPipelineFragmentParams params;
    params.__set_fragment_id(1);
    params.__set_need_notify_close(false);
    auto pfc = std::make_shared<PipelineFragmentContext>(query_id, params, query_ctx, &_exec_env,
                                                         FragmentMgr::FinishCallback());
    auto* fragment_mgr = _exec_env.fragment_mgr();
    const auto key = std::make_pair(query_id, 1);
    fragment_mgr->_pipeline_map.insert(key, pfc);
    Defer cleanup([&] { fragment_mgr->_pipeline_map.erase(key); });

    std::string dump;
    std::thread dumper([&] {
        SCOPED_INIT_THREAD_CONTEXT();
        auto* caller_tracker = thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker();
        EXPECT_NE(caller_tracker, query_ctx->query_mem_tracker().get());
        dump = fragment_mgr->dump_pipeline_tasks(0);
        EXPECT_EQ(thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker(), caller_tracker);
        EXPECT_FALSE(thread_context()->is_attach_task());
        EXPECT_TRUE(destroyed);
        EXPECT_TRUE(merger.expired());
    });
    dumper.join();
    EXPECT_NE(dump.find("global_runtime_filter_mgr: Local Merger Info:\ntracked local merger\n"
                        "Consumer Info:\n\n"),
              std::string::npos);
}

TEST(FragmentMgrExternalScanTest, SelectedColumnsFollowOutputExpressionOrder) {
    TDescriptorTableBuilder desc_tbl_builder;
    TTupleDescriptorBuilder tuple_builder;
    tuple_builder
            .add_slot(TSlotDescriptorBuilder()
                              .type(TYPE_INT)
                              .nullable(true)
                              .column_name("k1")
                              .column_pos(0)
                              .build())
            .add_slot(TSlotDescriptorBuilder()
                              .type(TYPE_BIGINT)
                              .nullable(true)
                              .column_name("v2")
                              .column_pos(1)
                              .build());
    tuple_builder.build(&desc_tbl_builder);

    ObjectPool pool;
    DescriptorTbl* desc_tbl = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&pool, desc_tbl_builder.desc_tbl(), &desc_tbl).ok());

    auto make_slot_ref_expr = [](TSlotId slot_id, TPrimitiveType::type type) {
        TSlotRef slot_ref;
        slot_ref.__set_slot_id(slot_id);
        slot_ref.__set_tuple_id(0);

        TExprNode node;
        node.__set_node_type(TExprNodeType::SLOT_REF);
        node.__set_type(TSlotDescriptorBuilder().get_common_type(type));
        node.__set_num_children(0);
        node.__set_slot_ref(slot_ref);

        TExpr expr;
        expr.nodes.emplace_back(std::move(node));
        return expr;
    };

    TPlanFragment plan_fragment;
    plan_fragment.__set_output_exprs({make_slot_ref_expr(1, TPrimitiveType::BIGINT),
                                      make_slot_ref_expr(0, TPrimitiveType::INT)});

    std::vector<TScanColumnDesc> selected_columns;
    ASSERT_TRUE(FragmentMgr::_build_external_scan_selected_columns(plan_fragment, *desc_tbl,
                                                                   &selected_columns)
                        .ok());
    ASSERT_EQ(selected_columns.size(), 2);
    EXPECT_EQ(selected_columns[0].name, "v2");
    EXPECT_EQ(selected_columns[0].type, TPrimitiveType::BIGINT);
    EXPECT_EQ(selected_columns[1].name, "k1");
    EXPECT_EQ(selected_columns[1].type, TPrimitiveType::INT);
}

} // namespace doris
