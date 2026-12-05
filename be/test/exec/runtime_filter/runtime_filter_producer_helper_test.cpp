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

#include "exec/runtime_filter/runtime_filter_producer_helper.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include "common/object_pool.h"
#include "core/data_type/data_type_number.h"
#include "exec/operator/hashjoin_build_sink.h"
#include "exec/operator/mock_operator.h"
#include "exec/operator/operator.h"
#include "exec/pipeline/pipeline_task.h"
#include "exec/runtime_filter/runtime_filter_test_utils.h"

namespace doris {

class RuntimeFilterProducerHelperTest : public RuntimeFilterTest {
    void SetUp() override {
        RuntimeFilterTest::SetUp();
        _pipeline = std::make_shared<Pipeline>(0, INSTANCE_NUM, INSTANCE_NUM);
        _op.reset(new MockOperatorX());
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(_pipeline->add_operator(_op, 2));

        _sink.reset(new HashJoinBuildSinkOperatorX(
                &_pool, 0, _op->operator_id(),
                TPlanNodeBuilder(0, TPlanNodeType::HASH_JOIN_NODE).build(), _tbl));
        FAIL_IF_ERROR_OR_CATCH_EXCEPTION(_pipeline->set_sink(_sink));

        for (int i = 0; i < INSTANCE_NUM; i++) {
            _tasks.emplace_back(new PipelineTask(_pipeline, 0, _runtime_states[i].get(), nullptr,
                                                 &_profile, {}, 0));
        }
    }

    OperatorPtr _op;
    DataSinkOperatorPtr _sink;
    PipelinePtr _pipeline;
    std::vector<std::shared_ptr<PipelineTask>> _tasks;
    ObjectPool _pool;
};

class RuntimeFilterProducerHelperForTest : public RuntimeFilterProducerHelper {
public:
    RuntimeFilterProducerHelperForTest() : RuntimeFilterProducerHelper(true, false) {}

    Status init_expr_for_test(const std::vector<TRuntimeFilterDesc>& runtime_filter_descs) {
        return _init_expr({}, runtime_filter_descs);
    }
};

TEST_F(RuntimeFilterProducerHelperTest, complete_broadcast_requires_hash_join_plan) {
    VExprContextSPtr ctx;
    ASSERT_TRUE(VExpr::create_expr_tree(TRuntimeFilterDescBuilder::get_default_expr(), ctx).ok());
    RowDescriptor row_desc;
    for (int hash_broadcast : {0, 1}) {
        auto desc = TRuntimeFilterDescBuilder(hash_broadcast).set_is_broadcast_join(true).build();
        RuntimeFilterProducerHelper helper(true, true);
        ASSERT_TRUE(
                helper.init(_runtime_states[0].get(), {ctx}, {desc}, row_desc, hash_broadcast != 0)
                        .ok());
        ASSERT_EQ(helper._producers.size(), 1);
        EXPECT_EQ(helper._producers[0]->_is_broadcast_hash_join, hash_broadcast != 0);
    }
    auto desc = TRuntimeFilterDescBuilder(2).set_is_broadcast_join(true).build();
    RuntimeFilterProducerHelper generic(true, true);
    ASSERT_TRUE(generic.init(_runtime_states[0].get(), {ctx}, {desc}).ok());
    EXPECT_FALSE(generic._producers[0]->_is_broadcast_hash_join);
}

TEST_F(RuntimeFilterProducerHelperTest, basic) {
    auto helper = RuntimeFilterProducerHelper(true, false);

    VExprContextSPtr ctx;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            VExpr::create_expr_tree(TRuntimeFilterDescBuilder::get_default_expr(), ctx));
    ctx->_last_result_column_id = 0;

    VExprContextSPtrs build_expr_ctxs = {ctx};
    std::vector<TRuntimeFilterDesc> runtime_filter_descs = {TRuntimeFilterDescBuilder().build()};
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.init(_runtime_states[0].get(), build_expr_ctxs, runtime_filter_descs));

    Block block;
    auto column = ColumnInt32::create();
    column->insert(Field::create_field<TYPE_INT>(1));
    column->insert(Field::create_field<TYPE_INT>(2));
    block.insert({std::move(column), std::make_shared<DataTypeInt32>(), "col1"});

    std::map<int, std::shared_ptr<RuntimeFilterWrapper>> runtime_filters;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.build(_runtime_states[0].get(), &block, false, runtime_filters));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(helper.publish(_runtime_states[0].get()));
}

TEST_F(RuntimeFilterProducerHelperTest, decoupled_filter_init) {
    auto helper = RuntimeFilterProducerHelper(true, false);

    std::vector<TRuntimeFilterDesc> runtime_filter_descs = {
            TRuntimeFilterDescBuilder(0, TRuntimeFilterDescBuilder::get_default_expr(), -1,
                                      {{0, TRuntimeFilterDescBuilder::get_default_expr()}})
                    .build()};

    SlotDescriptor slot_desc;
    slot_desc._type = DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_INT, false);
    TupleDescriptor tuple_desc;
    tuple_desc.add_slot(&slot_desc);
    RowDescriptor row_desc;
    _tbl._slot_desc_map[0] = &slot_desc;
    const_cast<std::vector<TupleDescriptor*>&>(row_desc._tuple_desc_map).push_back(&tuple_desc);

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.init(_runtime_states[0].get(), {}, runtime_filter_descs, row_desc));

    Block block;
    auto column = ColumnInt32::create();
    column->insert(Field::create_field<TYPE_INT>(1));
    column->insert(Field::create_field<TYPE_INT>(2));
    block.insert({std::move(column), std::make_shared<DataTypeInt32>(), "col1"});

    std::map<int, std::shared_ptr<RuntimeFilterWrapper>> runtime_filters;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.build(_runtime_states[0].get(), &block, false, runtime_filters));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(helper.publish(_runtime_states[0].get()));
}

TEST_F(RuntimeFilterProducerHelperTest, decoupled_filter_init_with_empty_expr) {
    auto helper = RuntimeFilterProducerHelper(true, false);

    std::vector<TRuntimeFilterDesc> runtime_filter_descs = {
            TRuntimeFilterDescBuilder(0, TExpr(), -1,
                                      {{0, TRuntimeFilterDescBuilder::get_default_expr()}})
                    .build()};

    SlotDescriptor slot_desc;
    slot_desc._type = DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_INT, false);
    TupleDescriptor tuple_desc;
    tuple_desc.add_slot(&slot_desc);
    RowDescriptor row_desc;
    _tbl._slot_desc_map[0] = &slot_desc;
    const_cast<std::vector<TupleDescriptor*>&>(row_desc._tuple_desc_map).push_back(&tuple_desc);

    auto st = helper.init(_runtime_states[0].get(), {}, runtime_filter_descs, row_desc);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.to_string().find("empty src_expr") != std::string::npos);
}

TEST_F(RuntimeFilterProducerHelperTest, decoupled_expr_init_with_empty_expr) {
    RuntimeFilterProducerHelperForTest helper;

    std::vector<TRuntimeFilterDesc> runtime_filter_descs = {
            TRuntimeFilterDescBuilder(0, TExpr(), -1,
                                      {{0, TRuntimeFilterDescBuilder::get_default_expr()}})
                    .build()};

    auto st = helper.init_expr_for_test(runtime_filter_descs);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.to_string().find("empty src_expr") != std::string::npos);
}

TEST_F(RuntimeFilterProducerHelperTest, wake_up_eraly) {
    auto helper = RuntimeFilterProducerHelper(true, false);

    VExprContextSPtr ctx;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            VExpr::create_expr_tree(TRuntimeFilterDescBuilder::get_default_expr(), ctx));
    ctx->_last_result_column_id = 0;

    VExprContextSPtrs build_expr_ctxs = {ctx};
    std::vector<TRuntimeFilterDesc> runtime_filter_descs = {
            TRuntimeFilterDescBuilder().set_build_bf_by_runtime_size(true).build()};
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.init(_runtime_states[0].get(), build_expr_ctxs, runtime_filter_descs));

    Block block;
    auto column = ColumnInt32::create();
    column->insert(Field::create_field<TYPE_INT>(1));
    column->insert(Field::create_field<TYPE_INT>(2));
    block.insert({std::move(column), std::make_shared<DataTypeInt32>(), "col1"});

    _tasks[0]->set_wake_up_early();
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(helper.skip_process(_runtime_states[0].get()));
}

TEST_F(RuntimeFilterProducerHelperTest, skip_process) {
    auto helper = RuntimeFilterProducerHelper(true, false);

    VExprContextSPtr ctx;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            VExpr::create_expr_tree(TRuntimeFilterDescBuilder::get_default_expr(), ctx));
    ctx->_last_result_column_id = 0;

    VExprContextSPtrs build_expr_ctxs = {ctx};
    std::vector<TRuntimeFilterDesc> runtime_filter_descs = {
            TRuntimeFilterDescBuilder().set_build_bf_by_runtime_size(true).build()};
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.init(_runtime_states[0].get(), build_expr_ctxs, runtime_filter_descs));

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(helper.skip_process(_runtime_states[0].get()));

    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.send_filter_size(_runtime_states[0].get(), 123, nullptr));

    Block block;
    auto column = ColumnInt32::create();
    column->insert(Field::create_field<TYPE_INT>(1));
    column->insert(Field::create_field<TYPE_INT>(2));
    block.insert({std::move(column), std::make_shared<DataTypeInt32>(), "col1"});

    std::map<int, std::shared_ptr<RuntimeFilterWrapper>> runtime_filters;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.build(_runtime_states[0].get(), &block, false, runtime_filters));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(helper.publish(_runtime_states[0].get()));
}

TEST_F(RuntimeFilterProducerHelperTest, broadcast) {
    auto helper = RuntimeFilterProducerHelper(true, true);

    VExprContextSPtr ctx;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            VExpr::create_expr_tree(TRuntimeFilterDescBuilder::get_default_expr(), ctx));
    ctx->_last_result_column_id = 0;

    VExprContextSPtrs build_expr_ctxs = {ctx};
    std::vector<TRuntimeFilterDesc> runtime_filter_descs = {TRuntimeFilterDescBuilder().build()};
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.init(_runtime_states[0].get(), build_expr_ctxs, runtime_filter_descs));

    Block block;
    auto column = ColumnInt32::create();
    column->insert(Field::create_field<TYPE_INT>(1));
    column->insert(Field::create_field<TYPE_INT>(2));
    block.insert({std::move(column), std::make_shared<DataTypeInt32>(), "col1"});

    std::map<int, std::shared_ptr<RuntimeFilterWrapper>> runtime_filters;
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper.build(_runtime_states[0].get(), &block, true, runtime_filters));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(helper.publish(_runtime_states[0].get()));

    auto helper2 = RuntimeFilterProducerHelper(false, true);
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper2.init(_runtime_states[1].get(), build_expr_ctxs, runtime_filter_descs));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(
            helper2.build(_runtime_states[1].get(), &block, true, runtime_filters));
    FAIL_IF_ERROR_OR_CATCH_EXCEPTION(helper2.publish(_runtime_states[1].get()));
}

} // namespace doris
