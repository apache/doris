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

#include "common/config.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "runtime/descriptor_helper.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/frontend_info.h"
#include "runtime/index_policy/index_policy_mgr.h"
#include "runtime/runtime_query_statistics_mgr.h"
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_group/workload_group_manager.h"
#include "storage/id_manager.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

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

    static TPipelineFragmentParams _make_fragment_params(int64_t id) {
        TNetworkAddress fe;
        fe.hostname = "fe-a";
        fe.port = 9030;
        TPipelineFragmentParams params;
        params.query_id.__set_lo(id);
        params.__set_coord(fe);
        params.__set_current_connect_fe(fe);
        params.__set_query_options(_make_min_query_options(123));
        params.__set_desc_tbl(_make_min_desc_tbl());
        return params;
    }

    RuntimeQueryStatisticsMgr _statistics_mgr;
    ExecEnv _exec_env;
};

TEST_F(FragmentMgrCrossClusterCancelTest, RequireLocalMatchForRequestedWorkloadGroups) {
    auto params = _make_fragment_params(42);
    TPipelineWorkloadGroup requested;
    requested.__set_id(10001);
    params.__set_workload_groups({requested});

    auto* mgr = _exec_env.fragment_mgr();
    std::shared_ptr<QueryContext> query_ctx;
    auto create = [&] {
        return mgr->_get_or_create_query_ctx(params, {}, QuerySource::INTERNAL_FRONTEND, query_ctx);
    };
    auto status = create();
    ASSERT_TRUE(status.is<ErrorCode::NOT_FOUND>()) << status.to_string();
    EXPECT_NE(status.to_string().find("10001"), std::string::npos);
    EXPECT_EQ(nullptr, query_ctx);
    EXPECT_EQ(nullptr, mgr->get_query_ctx(params.query_id));
    std::vector<std::shared_ptr<ResourceContext>> registered;
    _statistics_mgr.get_tasks_resource_context(registered);
    EXPECT_TRUE(registered.empty());

    // A query spanning compute groups sends one candidate per group. Only one is local.
    requested.__set_name("wg_a");
    TPipelineWorkloadGroup other;
    other.__set_id(10002);
    other.__set_name("wg_a");
    params.__set_workload_groups({other, requested});
    ASSERT_TRUE(create().is<ErrorCode::NOT_FOUND>());
    auto local = _exec_env.workload_group_mgr()->get_or_create_workload_group(
            {.id = 10001, .name = "wg_a"});
    // A stale ID must not pick up a different group with the same name.
    params.__set_workload_groups({other});
    ASSERT_TRUE(create().is<ErrorCode::NOT_FOUND>());
    params.__set_workload_groups({other, requested});
    status = create();
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(nullptr, query_ctx);
    EXPECT_EQ(local, query_ctx->workload_group());
}

TEST_F(FragmentMgrCrossClusterCancelTest, UseLocalNormalBeforeFirstPublication) {
    auto params = _make_fragment_params(43);
    auto check_normal = [&] {
        std::shared_ptr<QueryContext> query_ctx;
        auto status = _exec_env.fragment_mgr()->_get_or_create_query_ctx(
                params, {}, QuerySource::INTERNAL_FRONTEND, query_ctx);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_NE(nullptr, query_ctx);
        ASSERT_NE(nullptr, query_ctx->workload_group());
        EXPECT_EQ(1, query_ctx->workload_group()->id());
    };
    params.__set_workload_groups({});
    check_normal();

    // FE has already allocated an ID for normal, but BE still has its bootstrap ID.
    TPipelineWorkloadGroup normal;
    normal.__set_id(10000);
    normal.__set_name("normal");
    params.query_id.__set_lo(44);
    params.__set_workload_groups({normal});
    check_normal();
}

TEST_F(FragmentMgrCrossClusterCancelTest, RegisterOnlyAfterQueryInitializationSucceeds) {
    auto params = _make_fragment_params(1);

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
    EXPECT_EQ(controller->fe_addr(), params.current_connect_fe);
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
