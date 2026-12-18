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

#include <butil/iobuf.h>
#include <gen_cpp/DorisExternalService_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gtest/gtest.h>

#include <chrono>
#include <functional>
#include <future>
#include <limits>

#include "common/config.h"
#include "core/data_type/data_type_number.h"
#include "cpp/sync_point.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exec/pipeline/thrift_builder.h"
#include "exec/runtime_filter/runtime_filter_consumer.h"
#include "exec/runtime_filter/runtime_filter_merger.h"
#include "exec/runtime_filter/runtime_filter_producer.h"
#include "load/channel/load_stream_mgr.h"
#include "runtime/descriptor_helper.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/frontend_info.h"
#include "runtime/index_policy/index_policy_mgr.h"
#include "runtime/thread_context.h"
#include "runtime/runtime_query_statistics_mgr.h"
#include "runtime/runtime_state.h"
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_group/workload_group_manager.h"
#include "service/internal_service.h"
#include "storage/id_manager.h"
#include "testutil/column_helper.h"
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

class RecursiveRebuildTest : public FragmentMgrCrossClusterCancelTest {
protected:
    void with_fragment(const std::function<void(FragmentMgr*, const TUniqueId&, int,
                                                std::shared_ptr<QueryContext>)>& test) {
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
                            ->_get_or_create_query_ctx(params, parent,
                                                       QuerySource::INTERNAL_FRONTEND, query_ctx)
                            .ok());
        ASSERT_NE(query_ctx, nullptr);
        {
            std::lock_guard lock(fragment_mgr->_rerunnable_params_lock);
            auto& info = fragment_mgr->_rerunnable_params_map[{query_id, fragment_id}];
            info.params = params;
            info.query_ctx = query_ctx;
        }

        test(fragment_mgr, query_id, fragment_id, query_ctx);
    }
};

TEST_F(RecursiveRebuildTest, DuplicateRebuildMustPreserveCurrentRound) {
    with_fragment([&](auto* mgr, const auto& query_id, int fragment_id, auto qctx) {
        const auto count = get_fragment_executing_count();
        auto rebuild = [&](RecursiveCteRound target) {
            return mgr->rerun_fragment({}, query_id, fragment_id, PRerunFragmentParams::REBUILD,
                                       target);
        };
        ASSERT_TRUE(rebuild({0, 1}).ok());
        auto first = mgr->_pipeline_map.find({query_id, fragment_id});
        ASSERT_NE(first, nullptr);
        EXPECT_EQ(first->rec_cte_stage(), 1);
        ASSERT_TRUE(rebuild({0, 1}).ok());
        EXPECT_EQ(mgr->_pipeline_map.find({query_id, fragment_id}), first);
        EXPECT_EQ(qctx->_fragment_id_to_pipeline_ctx.at(fragment_id).lock(), first);
        EXPECT_EQ(get_fragment_executing_count(), count + 1);
        EXPECT_EQ(mgr->_rerunnable_params_map.at({query_id, fragment_id}).stage, 1);
        EXPECT_FALSE(rebuild({0, 2}).ok()); // WAIT has not removed the current PFC.
        EXPECT_FALSE(rebuild({0, 3}).ok());
        EXPECT_FALSE(rebuild({0, 0}).ok());
        mgr->remove_pipeline_context({query_id, fragment_id});
        ASSERT_TRUE(rebuild({0, 1}).ok()); // Late A1 after the next WAIT is also a no-op.
        EXPECT_EQ(mgr->_pipeline_map.num_items(), 0);
        EXPECT_EQ(get_fragment_executing_count(), count);
        ASSERT_TRUE(rebuild({0, 2}).ok());
        auto second = mgr->_pipeline_map.find({query_id, fragment_id});
        EXPECT_NE(second, first);
        EXPECT_EQ(second->rec_cte_stage(), 2);
        ASSERT_TRUE(rebuild({0, 1}).ok());
        EXPECT_EQ(mgr->_pipeline_map.find({query_id, fragment_id}), second);
        EXPECT_EQ(get_fragment_executing_count(), count + 1);
        mgr->remove_pipeline_context({query_id, fragment_id});
        ASSERT_TRUE(rebuild({1, 1}).ok());
        EXPECT_EQ(mgr->_pipeline_map.find({query_id, fragment_id})->rec_cte_stage(), 3);
    });
}

TEST_F(RecursiveRebuildTest, StageOverflowAndSkippedRoundHaveNoEffects) {
    with_fragment([&](auto* mgr, const auto& query_id, int fragment_id, auto qctx) {
        auto count = get_fragment_executing_count();
        auto& info = mgr->_rerunnable_params_map.at({query_id, fragment_id});
        info.stage = std::numeric_limits<uint32_t>::max();
        EXPECT_FALSE(mgr->rerun_fragment({}, query_id, fragment_id, PRerunFragmentParams::REBUILD,
                                         RecursiveCteRound {0, 1})
                             .ok());
        EXPECT_FALSE(
                mgr->rerun_fragment({}, query_id, fragment_id, PRerunFragmentParams::REBUILD,
                                    RecursiveCteRound {0, std::numeric_limits<uint32_t>::max()})
                        .ok());
        EXPECT_EQ(info.stage, std::numeric_limits<uint32_t>::max());
        EXPECT_EQ(info.completed_rounds.at(0), 0);
        EXPECT_FALSE(info.rebuild_in_progress);
        EXPECT_EQ(mgr->_pipeline_map.num_items(), 0);
        EXPECT_EQ(get_fragment_executing_count(), count);
        info.completed_rounds.at(0) = 1;
        EXPECT_TRUE(mgr->rerun_fragment({}, query_id, fragment_id, PRerunFragmentParams::REBUILD,
                                        RecursiveCteRound {0, 1})
                            .ok());
        EXPECT_EQ(mgr->_pipeline_map.num_items(), 0);
    });
}

TEST_F(RecursiveRebuildTest, InProgressRequestCannotAckOrPrepareAgain) {
    with_fragment([&](auto* mgr, const auto& query_id, int fragment_id, auto qctx) {
        auto* sp = SyncPoint::get_instance();
        sp->enable_processing();
        Defer disable([&] { sp->disable_processing(); });
        std::promise<void> entered, release;
        auto released = release.get_future().share();
        int prepares = 0;
        SyncPoint::CallbackGuard guard;
        sp->set_call_back(
                "FragmentMgr::rebuild:prepare",
                [&](auto&&) {
                    ++prepares;
                    entered.set_value();
                    EXPECT_EQ(released.wait_for(std::chrono::seconds(10)),
                              std::future_status::ready);
                },
                &guard);
        auto first = std::async(std::launch::async, [&] {
            SCOPED_INIT_THREAD_CONTEXT();
            return mgr->rerun_fragment({}, query_id, fragment_id, PRerunFragmentParams::REBUILD,
                                       RecursiveCteRound {0, 1});
        });
        bool released_once = false;
        Defer unblock([&] {
            if (!released_once) release.set_value();
        });
        ASSERT_EQ(entered.get_future().wait_for(std::chrono::seconds(10)),
                  std::future_status::ready);
        EXPECT_FALSE(mgr->rerun_fragment({}, query_id, fragment_id, PRerunFragmentParams::REBUILD,
                                         RecursiveCteRound {0, 1})
                             .ok());
        EXPECT_FALSE(
                mgr->rerun_fragment({}, query_id, fragment_id, PRerunFragmentParams::REBUILD).ok());
        EXPECT_EQ(mgr->_pipeline_map.num_items(), 0);
        // Release before get; Defer only handles early assertion returns.
        release.set_value();
        released_once = true;
        ASSERT_TRUE(first.get().ok());
        EXPECT_EQ(prepares, 1);
        ASSERT_TRUE(mgr->rerun_fragment({}, query_id, fragment_id, PRerunFragmentParams::REBUILD,
                                        RecursiveCteRound {0, 1})
                            .ok());
        EXPECT_EQ(prepares, 1);
    });
}

TEST_F(RecursiveRebuildTest, FailedPrepareDoesNotCommit) {
    with_fragment([&](auto* mgr, const auto& query_id, int fragment_id, auto qctx) {
        auto* sp = SyncPoint::get_instance();
        sp->enable_processing();
        Defer disable([&] { sp->disable_processing(); });
        SyncPoint::CallbackGuard guard;
        sp->set_call_back(
                "FragmentMgr::rebuild:prepare",
                [&](auto&& args) {
                    auto* result = try_any_cast_ret<Status>(args);
                    result->first = Status::InternalError("injected rebuild prepare failure");
                    result->second = true;
                },
                &guard);
        auto count = get_fragment_executing_count();
        auto st = mgr->rerun_fragment({}, query_id, fragment_id, PRerunFragmentParams::REBUILD,
                                      RecursiveCteRound {0, 1});
        EXPECT_FALSE(st.ok());
        EXPECT_NE(st.to_string().find("injected rebuild prepare failure"), std::string::npos);
        EXPECT_TRUE(qctx->is_cancelled());
        EXPECT_EQ(mgr->_pipeline_map.num_items(), 0);
        EXPECT_EQ(get_fragment_executing_count(), count);
        auto& info = mgr->_rerunnable_params_map.at({query_id, fragment_id});
        EXPECT_EQ(info.stage, 0);
        EXPECT_EQ(info.completed_rounds.at(0), 0);
        EXPECT_FALSE(info.rebuild_in_progress);
    });
}

TEST_F(RecursiveRebuildTest, CancellationOrRemovalDuringPrepareCannotPublish) {
    for (bool remove : {false, true}) {
        with_fragment([&](auto* mgr, const auto& query_id, int fragment_id, auto qctx) {
            auto* sp = SyncPoint::get_instance();
            sp->enable_processing();
            Defer disable([&] { sp->disable_processing(); });
            SyncPoint::CallbackGuard guard;
            sp->set_call_back(
                    "FragmentMgr::rebuild:prepare",
                    [&](auto&&) {
                        if (remove) {
                            mgr->remove_query_context(query_id);
                        } else {
                            qctx->cancel(Status::Cancelled("injected cancellation during prepare"));
                        }
                    },
                    &guard);
            auto count = get_fragment_executing_count();
            EXPECT_FALSE(mgr->rerun_fragment({}, query_id, fragment_id,
                                             PRerunFragmentParams::REBUILD,
                                             RecursiveCteRound {0, 1})
                                 .ok());
            EXPECT_EQ(mgr->_pipeline_map.num_items(), 0);
            EXPECT_EQ(get_fragment_executing_count(), count);
            EXPECT_TRUE(qctx->_fragment_id_to_pipeline_ctx.empty());
            if (!remove) {
                auto& info = mgr->_rerunnable_params_map.at({query_id, fragment_id});
                EXPECT_EQ(info.stage, 0);
                EXPECT_EQ(info.completed_rounds.at(0), 0);
                EXPECT_FALSE(info.rebuild_in_progress);
            }
        });
    }
}

TEST_F(RecursiveRebuildTest, RebuiltProducerConsumerAndGlobalMergerKeepSameStage) {
    with_fragment([&](auto* mgr, const auto& query_id, int fragment_id, auto qctx) {
        auto desc = TRuntimeFilterDescBuilder()
                            .set_type(TRuntimeFilterType::IN)
                            .add_planId_to_target_expr(0)
                            .build();
        auto params = TRuntimeFilterParamsBuilder()
                              .add_rid_to_runtime_filter(0, desc)
                              .add_runtime_filter_builder_num(0, 2)
                              .add_rid_to_target_paramv2(0, {TRuntimeFilterTargetParamsV2()})
                              .build();
        RuntimeFilterMergeControllerEntity entity;
        ASSERT_TRUE(entity.init(qctx, params).ok());
        google::protobuf::RepeatedField<int32_t> ids;
        ids.Add(0);
        for (uint32_t round : {1, 2}) {
            ASSERT_TRUE(entity.reset_global_rf(qctx.get(), ids, RecursiveCteRound {0, round}).ok());
            ASSERT_TRUE(mgr->rerun_fragment({}, query_id, fragment_id,
                                            PRerunFragmentParams::REBUILD,
                                            RecursiveCteRound {0, round})
                                .ok());
            auto pfc = mgr->_pipeline_map.find({query_id, fragment_id});
            auto state = RuntimeState::create_unique(query_id, fragment_id, qctx->query_options(),
                                                     qctx->query_globals, &_exec_env, qctx.get());
            RuntimeFilterMgr local(false);
            state->set_runtime_filter_mgr(&local);
            DescriptorTbl tbl;
            tbl._row_tuples.push_back({});
            state->set_desc_tbl(&tbl);
            state->set_task_execution_context(pfc);
            std::shared_ptr<RuntimeFilterProducer> producer;
            std::shared_ptr<RuntimeFilterConsumer> consumer;
            ASSERT_TRUE(state->register_producer_runtime_filter(desc, &producer).ok());
            ASSERT_TRUE(state->register_consumer_runtime_filter(desc, true, 0, &consumer).ok());
            EXPECT_EQ(producer->stage(), round);
            EXPECT_EQ(consumer->stage(), round);
            GlobalMergeContext* context;
            {
                SharedLockGuard lock(entity._filter_map_mutex);
                context = &entity._filter_map.at(0);
            }
            EXPECT_EQ(context->stage, round);
            EXPECT_EQ(context->merger->stage(), round);
            ASSERT_TRUE(producer->init(1).ok());
            ASSERT_TRUE(producer->insert(ColumnHelper::create_column<DataTypeInt32>({7}), 0).ok());
            producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
            PMergeFilterRequest request;
            void* data = nullptr;
            int len = 0;
            ASSERT_TRUE(producer->serialize(&request, &data, &len).ok());
            request.mutable_fragment_instance_id()->set_lo(round);
            butil::IOBuf buf;
            buf.append(data, len);
            // An old stage is rejected before assigning/merging its payload.
            request.set_stage(round - 1);
            butil::IOBufAsZeroCopyInputStream old_stream(buf);
            ASSERT_TRUE(entity.merge(qctx, &request, &old_stream).ok());
            EXPECT_TRUE(context->arrive_id.empty());
            request.set_stage(round);
            butil::IOBufAsZeroCopyInputStream stream(buf);
            ASSERT_TRUE(entity.merge(qctx, &request, &stream).ok());
            EXPECT_EQ(context->arrive_id.size(), 1);
            auto merger = context->merger;
            ASSERT_TRUE(entity.reset_global_rf(qctx.get(), ids, RecursiveCteRound {0, round}).ok());
            ASSERT_TRUE(mgr->rerun_fragment({}, query_id, fragment_id,
                                            PRerunFragmentParams::REBUILD,
                                            RecursiveCteRound {0, round})
                                .ok());
            EXPECT_EQ(mgr->_pipeline_map.find({query_id, fragment_id}), pfc);
            EXPECT_EQ(context->merger, merger);
            EXPECT_EQ(context->arrive_id.size(), 1);
            ASSERT_FALSE(qctx->runtime_filter_mgr()->get_consume_filters(0).empty());
            EXPECT_EQ(qctx->runtime_filter_mgr()->get_consume_filters(0).front(), consumer);
            PSendFilterSizeRequest size;
            size.set_filter_id(0);
            size.set_filter_size(7);
            size.set_stage(round);
            ASSERT_TRUE(entity.send_filter_size(qctx, &size).ok());
            EXPECT_EQ(context->merger->get_received_sum_size(), 7);
            mgr->remove_pipeline_context({query_id, fragment_id});
            qctx->runtime_filter_mgr()->remove_filter(0);
        }
    });
}

TEST_F(RecursiveRebuildTest, WireValidationAndLegacyServiceDispatch) {
    const auto heavy = config::brpc_heavy_work_pool_threads;
    const auto light = config::brpc_light_work_pool_threads;
    const auto load_light = config::brpc_load_light_work_pool_threads;
    const auto peer = config::brpc_peer_fetch_pool_threads;
    const auto arrow = config::brpc_arrow_flight_work_pool_threads;
    config::brpc_heavy_work_pool_threads = config::brpc_light_work_pool_threads =
            config::brpc_load_light_work_pool_threads = config::brpc_peer_fetch_pool_threads =
                    config::brpc_arrow_flight_work_pool_threads = 1;
    Defer restore([&] {
        config::brpc_heavy_work_pool_threads = heavy;
        config::brpc_light_work_pool_threads = light;
        config::brpc_load_light_work_pool_threads = load_light;
        config::brpc_peer_fetch_pool_threads = peer;
        config::brpc_arrow_flight_work_pool_threads = arrow;
    });
    _exec_env._load_stream_mgr = std::make_unique<LoadStreamMgr>(1);
    PInternalService service(&_exec_env);
    Defer clear_pool([&] { _exec_env.load_stream_mgr()->set_heavy_work_pool(nullptr); });
    with_fragment([&](auto* mgr, const auto& query_id, int fragment_id, auto qctx) {
        class Done : public google::protobuf::Closure {
        public:
            std::promise<void> promise;
            void Run() override { promise.set_value(); }
        };
        PRerunFragmentParams request;
        request.mutable_query_id()->CopyFrom(UniqueId(query_id).to_proto());
        request.set_fragment_id(fragment_id);
        request.set_stage(PRerunFragmentParams::REBUILD);
        auto rerun = [&] {
            PRerunFragmentResult response;
            Done done;
            service.rerun_fragment(nullptr, &request, &response, &done);
            EXPECT_EQ(done.promise.get_future().wait_for(std::chrono::seconds(10)),
                      std::future_status::ready);
            return Status::create(response.status());
        };
        request.mutable_target_round()->set_controller_node_id(0);
        EXPECT_FALSE(rerun().ok());
        request.mutable_target_round()->set_round(0);
        EXPECT_FALSE(rerun().ok());
        request.mutable_target_round()->set_round(1);
        request.set_stage(PRerunFragmentParams::SUBMIT);
        EXPECT_FALSE(rerun().ok());
        request.set_stage(PRerunFragmentParams::REBUILD);
        EXPECT_EQ(mgr->_pipeline_map.num_items(), 0);
        request.clear_target_round();
        ASSERT_TRUE(rerun().ok()); // Old sender retains its ordinary next-stage behavior.
        EXPECT_EQ(mgr->_pipeline_map.find({query_id, fragment_id})->rec_cte_stage(), 1);
        EXPECT_FALSE(rerun().ok()); // Legacy duplicate cannot overwrite the live PFC.
        mgr->remove_pipeline_context({query_id, fragment_id});
        request.mutable_target_round()->set_controller_node_id(0);
        request.mutable_target_round()->set_round(1);
        ASSERT_TRUE(rerun().ok());
        auto pfc = mgr->_pipeline_map.find({query_id, fragment_id});
        EXPECT_EQ(pfc->rec_cte_stage(), 2);
        ASSERT_TRUE(rerun().ok());
        EXPECT_EQ(mgr->_pipeline_map.find({query_id, fragment_id}), pfc);
        PResetGlobalRfParams reset;
        reset.mutable_query_id()->CopyFrom(UniqueId(query_id).to_proto());
        auto reset_rpc = [&] {
            PResetGlobalRfResult response;
            Done done;
            service.reset_global_rf(nullptr, &reset, &response, &done);
            EXPECT_EQ(done.promise.get_future().wait_for(std::chrono::seconds(10)),
                      std::future_status::ready);
            return Status::create(response.status());
        };
        ASSERT_TRUE(reset_rpc().ok()); // Legacy empty batch.
        reset.mutable_target_round()->set_controller_node_id(0);
        EXPECT_FALSE(reset_rpc().ok());
        reset.mutable_target_round()->set_round(1);
        ASSERT_TRUE(reset_rpc().ok()); // Identified empty batch (RF disabled).
        reset.add_filter_ids(0);
        EXPECT_FALSE(reset_rpc().ok()); // No merge handler for this fixture.
    });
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
