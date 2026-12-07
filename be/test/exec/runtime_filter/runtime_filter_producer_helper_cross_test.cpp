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

#include "exec/runtime_filter/runtime_filter_producer_helper_cross.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include "common/object_pool.h"
#include "core/data_type/data_type_number.h"
#include "exec/operator/hashjoin_build_sink.h"
#include "exec/operator/mock_operator.h"
#include "exec/operator/operator.h"
#include "exec/pipeline/pipeline_task.h"
#include "exec/runtime_filter/runtime_filter_consumer.h"
#include "exec/runtime_filter/runtime_filter_merger.h"
#include "exec/runtime_filter/runtime_filter_producer.h"
#include "exec/runtime_filter/runtime_filter_test_utils.h"
#include "exprs/vslot_ref.h"
#include "testutil/column_helper.h"

namespace doris {

class RuntimeFilterProducerHelperCrossTest : public RuntimeFilterTest {
    void SetUp() override {
        RuntimeFilterTest::SetUp();
        _pipeline = std::make_shared<Pipeline>(0, INSTANCE_NUM, INSTANCE_NUM);
        _op.reset(new MockOperatorX());
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(_pipeline->add_operator(_op, 2));

        _sink.reset(new HashJoinBuildSinkOperatorX(
                &_pool, 0, _op->operator_id(),
                TPlanNodeBuilder(0, TPlanNodeType::HASH_JOIN_NODE).build(), _tbl));
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(_pipeline->set_sink(_sink));

        _task.reset(new PipelineTask(_pipeline, 0, _runtime_states[0].get(), nullptr, &_profile, {},
                                     0));
    }

    OperatorPtr _op;
    DataSinkOperatorPtr _sink;
    PipelinePtr _pipeline;
    std::shared_ptr<PipelineTask> _task;
    ObjectPool _pool;
};

TEST_F(RuntimeFilterProducerHelperCrossTest, basic) {
    auto helper = RuntimeFilterProducerHelperCross();

    VExprContextSPtr ctx;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            VExpr::create_expr_tree(TRuntimeFilterDescBuilder::get_default_expr(), ctx));
    ctx->_last_result_column_id = 0;

    assert_cast<VSlotRef*>(ctx->root().get())->_column_id = 0;

    VExprContextSPtrs build_expr_ctxs = {ctx};
    std::vector<TRuntimeFilterDesc> runtime_filter_descs = {TRuntimeFilterDescBuilder().build()};
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.init(_runtime_states[0].get(), build_expr_ctxs, runtime_filter_descs));

    Block block;
    auto column = ColumnInt32::create();
    column->insert(Field::create_field<TYPE_INT>(1));
    column->insert(Field::create_field<TYPE_INT>(2));
    block.insert({std::move(column), std::make_shared<DataTypeInt32>(), "col1"});

    Blocks blocks = {block};
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(helper.process(_runtime_states[0].get(), blocks));
}

TEST_F(RuntimeFilterProducerHelperCrossTest,
       local_broadcast_min_max_publishes_without_other_instance) {
    int id = 0;
    for (auto type : {TMinMaxRuntimeFilterType::MIN, TMinMaxRuntimeFilterType::MAX}) {
        auto desc = TRuntimeFilterDescBuilder(id)
                            .set_type(TRuntimeFilterType::MIN_MAX)
                            .set_is_broadcast_join(true)
                            .add_planId_to_target_expr(0)
                            .build();
        desc.__set_min_max_type(type);
        VExprContextSPtr ctx;
        ASSERT_TRUE(
                VExpr::create_expr_tree(TRuntimeFilterDescBuilder::get_default_expr(), ctx).ok());
        assert_cast<VSlotRef*>(ctx->root().get())->_column_id = 0;
        RuntimeFilterProducerHelperCross helper0, helper1;
        ASSERT_TRUE(helper0.init(_runtime_states[0].get(), {ctx}, {desc}).ok());
        ASSERT_TRUE(helper1.init(_runtime_states[1].get(), {ctx}, {desc}).ok());
        std::shared_ptr<RuntimeFilterConsumer> c0, c1;
        ASSERT_TRUE(_runtime_states[0]->register_consumer_runtime_filter(desc, true, 0, &c0).ok());
        ASSERT_TRUE(_runtime_states[1]->register_consumer_runtime_filter(desc, false, 0, &c1).ok());
        auto wrapper = helper1._producers[0]->wrapper();
        Blocks blocks = {Block({{ColumnHelper::create_column<DataTypeInt32>({5, 6}),
                                 std::make_shared<DataTypeInt32>(), "k"}})};
        ASSERT_TRUE(helper1.process(_runtime_states[1].get(), blocks).ok());
        EXPECT_EQ(c0->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
        ASSERT_EQ(c1->_rf_state, RuntimeFilterConsumer::State::READY);
        EXPECT_EQ(c1->_wrapper, wrapper);
        PMinMaxFilter bounds;
        ASSERT_TRUE(wrapper->to_protobuf(&bounds).ok());
        if (type == TMinMaxRuntimeFilterType::MIN) {
            EXPECT_EQ(bounds.min_val().intval(), 5);
        } else {
            EXPECT_EQ(bounds.max_val().intval(), 6);
        }
        EXPECT_TRUE(_query_ctx->runtime_filter_mgr()->get_consume_filters(id).empty());
        std::shared_ptr<LocalMergeContext> context;
        ASSERT_TRUE(
                _query_ctx->runtime_filter_mgr()->get_local_merge_context(id, 0, &context).ok());
        EXPECT_EQ(context, nullptr);
        ++id;
    }
}

TEST_F(RuntimeFilterProducerHelperCrossTest, force_local_merge_preserves_query_registration) {
    auto desc = TRuntimeFilterDescBuilder()
                        .set_type(TRuntimeFilterType::MIN_MAX)
                        .set_is_broadcast_join(true)
                        .add_planId_to_target_expr(0)
                        .build();
    desc.__set_force_local_merge(true);
    VExprContextSPtr ctx;
    ASSERT_TRUE(VExpr::create_expr_tree(TRuntimeFilterDescBuilder::get_default_expr(), ctx).ok());
    assert_cast<VSlotRef*>(ctx->root().get())->_column_id = 0;
    RuntimeFilterProducerHelperCross builder, follower;
    ASSERT_TRUE(builder.init(_runtime_states[0].get(), {ctx}, {desc}).ok());
    ASSERT_TRUE(follower.init(_runtime_states[1].get(), {ctx}, {desc}).ok());
    std::shared_ptr<RuntimeFilterConsumer> c0, c1;
    ASSERT_TRUE(_runtime_states[0]->register_consumer_runtime_filter(desc, false, 0, &c0).ok());
    ASSERT_TRUE(_runtime_states[1]->register_consumer_runtime_filter(desc, false, 0, &c1).ok());
    EXPECT_EQ(_query_ctx->runtime_filter_mgr()->get_consume_filters(0).size(), 2);
    EXPECT_TRUE(_local_mgrs[0]->get_consume_filters(0).empty());
    EXPECT_TRUE(_local_mgrs[1]->get_consume_filters(0).empty());
    std::shared_ptr<LocalMergeContext> context;
    ASSERT_TRUE(_query_ctx->runtime_filter_mgr()->get_local_merge_context(0, 0, &context).ok());
    ASSERT_NE(context, nullptr);
    EXPECT_EQ(context->merger->get_expected_producer_num(), 2);
    Blocks blocks = {Block({{ColumnHelper::create_column<DataTypeInt32>({2, 3}),
                             std::make_shared<DataTypeInt32>(), "k"}})};
    ASSERT_TRUE(builder.process(_runtime_states[0].get(), blocks).ok());
    EXPECT_EQ(c0->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
    EXPECT_EQ(c1->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
    ASSERT_TRUE(follower.process(_runtime_states[1].get(), blocks).ok());
    EXPECT_EQ(c0->_rf_state, RuntimeFilterConsumer::State::READY);
    EXPECT_EQ(c1->_rf_state, RuntimeFilterConsumer::State::READY);
}

} // namespace doris
