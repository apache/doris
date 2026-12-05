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

#include <memory>
#include <vector>

#include "common/object_pool.h"
#include "exec/operator/hashjoin_build_sink.h"
#include "exec/operator/olap_scan_operator.h"
#include "exec/pipeline/pipeline.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exec/runtime_filter/runtime_filter_test_utils.h"
#include "runtime/descriptors.h"

namespace doris {

class LocalBroadcastRuntimeFilterRoutingTest : public RuntimeFilterTest {
protected:
    void SetUp() override {
        RuntimeFilterTest::SetUp();
        TTupleDescriptor tuple;
        tuple.__set_id(0);
        TDescriptorTable descriptors;
        descriptors.__set_tupleDescriptors({tuple});
        ASSERT_TRUE(DescriptorTbl::create(&_pool, descriptors, &_descriptors).ok());
        TPipelineFragmentParams params;
        params.local_params.resize(4);
        _context = PipelineFragmentContext::create_shared(TUniqueId(), params, _query_ctx,
                                                          ExecEnv::GetInstance(),
                                                          [](RuntimeState*, Status*) {});
    }

    TRuntimeFilterDesc descriptor() {
        return TRuntimeFilterDescBuilder()
                .set_is_broadcast_join(true)
                .add_planId_to_target_expr(10)
                .build();
    }

    PipelinePtr build(const TRuntimeFilterDesc& desc, int tasks = 4, bool broadcast = true) {
        TPlanNode node;
        node.__set_node_id(20);
        node.__set_limit(-1);
        node.__set_row_tuples({0});
        node.__set_runtime_filters({desc});
        node.__set_node_type(TPlanNodeType::HASH_JOIN_NODE);
        THashJoinNode join;
        join.__set_join_op(TJoinOp::INNER_JOIN);
        join.__set_is_broadcast_join(broadcast);
        node.__set_hash_join_node(join);
        auto pipeline = std::make_shared<Pipeline>(_context->_pipelines.size(), tasks, tasks);
        pipeline->_sink =
                std::make_shared<HashJoinBuildSinkOperatorX>(&_pool, -20, 20, node, *_descriptors);
        _context->_pipelines.push_back(pipeline);
        return pipeline;
    }

    PipelinePtr scan(const TRuntimeFilterDesc& desc, int tasks = 1, int node_id = 10,
                     bool serial = true) {
        TPlanNode node;
        node.__set_node_id(node_id);
        node.__set_limit(-1);
        node.__set_row_tuples({0});
        node.__set_runtime_filters({desc});
        node.__set_is_serial_operator(serial);
        node.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
        auto pipeline = std::make_shared<Pipeline>(_context->_pipelines.size(), tasks, tasks);
        pipeline->operators().push_back(std::make_shared<OlapScanOperatorX>(
                &_pool, node, -node_id, *_descriptors, tasks, TQueryCacheParam()));
        _context->_pipelines.push_back(pipeline);
        return pipeline;
    }

    bool bypasses(int id = 0) {
        _context->_plan_local_broadcast_rf_routes();
        return _context->bypasses_local_broadcast_rf_merge(id);
    }

    ObjectPool _pool;
    DescriptorTbl* _descriptors = nullptr;
    std::shared_ptr<PipelineFragmentContext> _context;
};

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, serial_scan_is_covered) {
    auto desc = descriptor();
    build(desc);
    scan(desc);
    EXPECT_TRUE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, actual_task_instances_not_nominal_parallelism) {
    auto desc = descriptor();
    auto producer = build(desc, 2);
    auto target = scan(desc, 4, 10, false);
    desc.__set_force_local_merge(true);
    target->operators()[0]->cast<OlapScanOperatorX>()._runtime_filter_descs = {desc};
    EXPECT_EQ(_context->_task_instance_count(*producer), 4);
    EXPECT_EQ(_context->_task_instance_count(*target), 4);
    EXPECT_TRUE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, all_targets_must_be_covered) {
    auto desc = descriptor();
    desc.planId_to_target_expr[11] = TRuntimeFilterDescBuilder::get_default_expr();
    build(desc, 1);
    scan(desc);
    scan(desc, 4, 11, false);
    EXPECT_FALSE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, serial_and_force_only_targets) {
    auto desc = descriptor();
    desc.planId_to_target_expr[11] = TRuntimeFilterDescBuilder::get_default_expr();
    build(desc);
    scan(desc);
    desc.__set_force_local_merge(true);
    scan(desc, 4, 11, false);
    EXPECT_TRUE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, missing_target_operator) {
    auto desc = descriptor();
    desc.planId_to_target_expr[11] = TRuntimeFilterDescBuilder::get_default_expr();
    build(desc);
    scan(desc);
    EXPECT_FALSE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, missing_or_mismatched_scan_descriptor) {
    auto desc = descriptor();
    build(desc);
    auto target = scan(desc);
    auto& descriptors = target->operators()[0]->cast<OlapScanOperatorX>()._runtime_filter_descs;
    descriptors.clear();
    EXPECT_FALSE(bypasses());
    desc.__set_filter_id(1);
    descriptors = {desc};
    EXPECT_FALSE(bypasses());
    desc.__set_filter_id(0);
    desc.planId_to_target_expr.clear();
    descriptors = {desc};
    EXPECT_FALSE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, unexpected_or_duplicate_scan_target) {
    auto desc = descriptor();
    build(desc);
    scan(desc);
    scan(desc, 1, 11);
    EXPECT_FALSE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, duplicate_producer_definition) {
    auto desc = descriptor();
    build(desc);
    build(desc);
    scan(desc);
    EXPECT_FALSE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, only_complete_local_broadcast_hash_join) {
    auto desc = descriptor();
    build(desc, 4, false);
    scan(desc);
    EXPECT_FALSE(bypasses());
    _context->_pipelines.erase(_context->_pipelines.begin());
    EXPECT_FALSE(bypasses());

    desc.__set_has_remote_targets(true);
    build(desc);
    EXPECT_FALSE(bypasses());
    desc.__set_has_remote_targets(false);
    desc.__set_is_broadcast_join(false);
    _context->_pipelines.pop_back();
    build(desc);
    EXPECT_FALSE(bypasses());
    desc.__set_is_broadcast_join(true);
    desc.__set_has_local_targets(false);
    _context->_pipelines.pop_back();
    build(desc);
    EXPECT_FALSE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, empty_targets_or_instances) {
    auto desc = descriptor();
    scan(desc);
    desc.planId_to_target_expr.clear();
    build(desc);
    EXPECT_FALSE(bypasses());
    _context->_params.local_params.clear();
    EXPECT_FALSE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, recursive_fragment_keeps_original_route) {
    auto desc = descriptor();
    build(desc);
    scan(desc);
    _context->_params.__set_need_notify_close(true);
    EXPECT_FALSE(bypasses());
    _context->_need_notify_close = false;
    EXPECT_FALSE(bypasses());
}

TEST_F(LocalBroadcastRuntimeFilterRoutingTest, already_direct_does_not_change_left_semi_boundary) {
    auto desc = descriptor();
    build(desc);
    scan(desc, 4, 10, false);
    EXPECT_FALSE(bypasses());
}

} // namespace doris
