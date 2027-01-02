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

#include "exec/operator/exchange_source_operator.h"

#include <gen_cpp/data.pb.h>
#include <gen_cpp/segment_v2.pb.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "exec/common/partition_sort_utils.h"
#include "exec/exchange/vdata_stream_mgr.h"
#include "exec/operator/mock_operator.h"
#include "exec/operator/multi_cast_data_stream_source.h"
#include "exec/operator/multi_cast_data_streamer.h"
#include "exec/operator/operator_helper.h"
#include "exec/operator/spill_sort_test_helper.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exec/runtime_filter/runtime_filter_consumer.h"
#include "exec/runtime_filter/runtime_filter_consumer_helper.h"
#include "exec/runtime_filter/runtime_filter_producer.h"
#include "exec/runtime_filter/runtime_filter_test_utils.h"
#include "exec/sort/heap_sorter.h"
#include "exec/sort/sorter.h"
#include "exec/spill/spill_file_reader.h"
#include "exec/spill/spill_file_writer.h"
#include "exprs/runtime_filter_expr.h"
#include "testutil/column_helper.h"
#include "testutil/creators.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/defer_op.h"
namespace doris {

struct MOCKVDataStreamRecvr : public VDataStreamRecvr {
    MOCKVDataStreamRecvr(RuntimeState* state, RuntimeProfile::HighWaterMarkCounter* counter,
                         RuntimeProfile* profile, int num_senders, bool is_merging)
            : VDataStreamRecvr(nullptr, counter, state, TUniqueId(), 0, num_senders, is_merging,
                               profile, 1) {};
    Status get_next(Block* block, bool* eos) override {
        block->swap(_block);
        *eos = _eos;
        return Status::OK();
    }

    Status create_merger(const VExprContextSPtrs& ordering_expr,
                         const std::vector<bool>& is_asc_order,
                         const std::vector<bool>& nulls_first, size_t batch_size, int64_t limit,
                         size_t offset) override {
        return Status::OK();
    }
    void set_block(std::vector<int64_t> dates) {
        Block new_block = ColumnHelper::create_block<DataTypeInt64>(dates);
        _block.swap(new_block);
    }
    void set_eos(bool eos) { _eos = eos; }
    void close() override {}

    Block _block;

    bool _eos = false;
};

struct MockExchangeSourceLocalState : public ExchangeLocalState {
    MockExchangeSourceLocalState(RuntimeState* state, OperatorXBase* parent)
            : ExchangeLocalState(state, parent) {}
    void create_stream_recvr(RuntimeState* state) override {}
};

static Status publish_exchange_filter(RuntimeState* state, TRuntimeFilterDesc& desc,
                                      const std::vector<int64_t>& keys,
                                      RuntimeFilterWrapper::State filter_state) {
    std::shared_ptr<RuntimeFilterProducer> producer;
    RETURN_IF_ERROR(RuntimeFilterProducer::create(state->get_query_ctx(), &desc, &producer));
    RETURN_IF_ERROR(producer->init(keys.size()));
    RETURN_IF_ERROR(producer->insert(ColumnHelper::create_column<DataTypeInt64>(keys), 0));
    producer->set_wrapper_state_and_ready_to_publish(filter_state);
    return producer->_send_to_local_targets(state, producer.get(), desc.has_remote_targets);
}

static void check_already_applied_rows(ExchangeLocalState& receiver, int64_t expected) {
    auto* skipped = receiver.custom_profile()->get_counter("RF0 AlreadyAppliedRows");
    ASSERT_NE(skipped, nullptr);
    EXPECT_EQ(skipped->value(), expected);
}

void OperatorHelper::check_exchange_filter(const Block& input, size_t key_index,
                                           const std::vector<int64_t>& accepted_keys,
                                           size_t expected_rows, int64_t expected_skipped,
                                           Block* result) {
    // Project the preserved key to a uniform BIGINT slot, retaining the operator's actual mask.
    std::vector<int64_t> keys;
    const auto& key = input.get_by_position(key_index).column;
    const auto values = remove_nullable(key);
    for (size_t i = 0; i < input.rows(); ++i) {
        ASSERT_FALSE(key->is_null_at(i));
        keys.push_back(values->get_int(i));
    }
    ObjectPool pool;
    DescriptorTbl* tbl = nullptr;
    auto desc = testutil::create_descriptor_table({{.type = TYPE_BIGINT, .column_name = "k"}});
    ASSERT_TRUE(DescriptorTbl::create(&pool, desc, &tbl).ok());
    auto options = TQueryOptionsBuilder().build();
    options.__set_runtime_filter_wait_time_ms(0);
    auto query = generate_one_query(options);
    query->runtime_filter_mgr()->set_runtime_filter_params(TRuntimeFilterParamsBuilder().build());
    auto context = std::make_shared<PipelineFragmentContext>(
            TUniqueId(), TPipelineFragmentParams(), query, ExecEnv::GetInstance(), nullptr);
    RuntimeProfile profile("receiver");
    RuntimeProfile::HighWaterMarkCounter counter(TUnit::UNIT, 0, "test");
    auto expr = TRuntimeFilterDescBuilder::get_default_expr();
    expr.nodes[0].type.types[0].scalar_type.__set_type(TPrimitiveType::BIGINT);
    expr.nodes[0].__set_is_nullable(false);
    auto rf = TRuntimeFilterDescBuilder(0, expr)
                      .set_type(TRuntimeFilterType::IN)
                      .set_mode(false)
                      .add_planId_to_target_expr(17, expr)
                      .build();
    TExchangeNode exchange;
    auto node = TPlanNodeBuilder(17, TPlanNodeType::EXCHANGE_NODE, 0, -1)
                        .append_row_tuples(0, false)
                        .set_exchange_node(exchange)
                        .append_runtime_filters(rf)
                        .build();
    ExchangeSourceOperatorX op(&pool, node, -1, *tbl, 1);
    RuntimeFilterMgr mgr(false);
    RuntimeState state(query->query_id(), 0, options, TQueryGlobals {}, ExecEnv::GetInstance(),
                       query.get());
    state.set_task_execution_context(context);
    state.set_runtime_filter_mgr(&mgr);
    state.set_desc_tbl(tbl);
    state.resize_op_id_to_local_state(-2);
    ASSERT_TRUE(op.init(node, &state).ok());
    ASSERT_TRUE(op.prepare(&state).ok());
    auto recvr = std::make_shared<MOCKVDataStreamRecvr>(&state, &counter, &profile, 1, false);
    auto local = std::make_unique<MockExchangeSourceLocalState>(&state, &op);
    local->stream_recvr = recvr;
    LocalStateInfo info {.parent_profile = &profile,
                         .scan_ranges = {},
                         .shared_state = nullptr,
                         .shared_state_map = {},
                         .task_idx = 0};
    ASSERT_TRUE(local->init(&state, info).ok());
    state.emplace_local_state(-1, std::move(local));
    auto& receiver = op.get_local_state(&state);
    ASSERT_TRUE(receiver.open(&state).ok());
    ASSERT_TRUE(
            publish_exchange_filter(&state, rf, accepted_keys, RuntimeFilterWrapper::State::READY)
                    .ok());
    recvr->set_block(keys);
    recvr->_block.set_applied_runtime_filters(input.applied_runtime_filters());
    Block output;
    bool eos = false;
    ASSERT_TRUE(op.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_EQ(output.rows(), expected_rows);
    ASSERT_TRUE(receiver.close(&state).ok());
    check_already_applied_rows(receiver, expected_skipped);
    if (result != nullptr) {
        result->swap(output);
    }
}

struct ExchangeSourceOperatorXTest : public ::testing::Test {
    void SetUp() override {
        state = std::make_shared<MockRuntimeState>();
        state->_batch_size = 10;
    }

    void create_op(int num_senders, bool is_merging, int offset, int limit) {
        op = std::make_unique<ExchangeSourceOperatorX>(num_senders, is_merging, offset);
        op->_limit = limit;
        create_local_state();
    }

    void create_local_state() {
        local_state_uptr = std::make_unique<MockExchangeSourceLocalState>(state.get(), op.get());
        local_state = local_state_uptr.get();
        stream_recvr = std::make_shared<MOCKVDataStreamRecvr>(
                state.get(), _mock_counter.get(), &profile, op->num_senders(), op->is_merging());
        local_state->stream_recvr = stream_recvr;
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        auto st = local_state->init(state.get(), info);
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state_uptr));
        EXPECT_TRUE(local_state->open(state.get()));
    }

    RuntimeProfile profile {"test"};
    std::unique_ptr<ExchangeSourceOperatorX> op;

    std::unique_ptr<ExchangeLocalState> local_state_uptr;
    ExchangeLocalState* local_state;
    std::shared_ptr<MOCKVDataStreamRecvr> stream_recvr;
    std::shared_ptr<MockRuntimeState> state;
    std::unique_ptr<RuntimeProfile::HighWaterMarkCounter> _mock_counter =
            std::make_unique<RuntimeProfile::HighWaterMarkCounter>(TUnit::UNIT, 0, "test");
    ObjectPool pool;
};

TEST_F(ExchangeSourceOperatorXTest, test_merge) {
    create_op(3, true, 0, 10);
    {
        bool eos = false;
        Block block;
        // The first get block will create a merger
        EXPECT_TRUE(op->get_block(state.get(), &block, &eos));
        EXPECT_FALSE(eos);
        EXPECT_EQ(0, block.rows());
    }

    {
        stream_recvr->set_block({1, 2, 3});
        stream_recvr->set_eos(false);
        bool eos = false;
        Block block;
        EXPECT_TRUE(op->get_block(state.get(), &block, &eos));
        EXPECT_FALSE(eos);
        EXPECT_EQ(3, block.rows());
    }
    {
        stream_recvr->set_block({4, 5, 6, 7, 8, 9, 10, 11, 12, 13});
        stream_recvr->set_eos(true);
        bool eos = false;
        Block block;
        EXPECT_TRUE(op->get_block(state.get(), &block, &eos));
        EXPECT_TRUE(eos);
        EXPECT_EQ(7, block.rows());
    }

    {
        EXPECT_TRUE(op->close(state.get()));
        EXPECT_TRUE(local_state->close(state.get()));
    }
}

TEST_F(ExchangeSourceOperatorXTest, test_no_merge) {
    create_op(3, false, 3, 5);

    {
        stream_recvr->set_block({1, 2});
        stream_recvr->set_eos(false);
        bool eos = false;
        Block block;
        EXPECT_TRUE(op->get_block(state.get(), &block, &eos));
        EXPECT_FALSE(eos);
        EXPECT_EQ(0, block.rows());
    }

    {
        stream_recvr->set_block({1, 2});
        stream_recvr->set_eos(false);
        bool eos = false;
        Block block;
        EXPECT_TRUE(op->get_block(state.get(), &block, &eos));
        EXPECT_FALSE(eos);
        EXPECT_EQ(1, block.rows());
    }

    {
        stream_recvr->set_block({1, 2, 3, 4, 5, 6, 7, 8, 9, 10});
        stream_recvr->set_eos(false);
        bool eos = false;
        Block block;
        // No eos, but limit has been reached
        EXPECT_TRUE(op->get_block(state.get(), &block, &eos));
        EXPECT_TRUE(eos);
        EXPECT_EQ(4, block.rows());
    }

    {
        EXPECT_TRUE(op->close(state.get()));
        EXPECT_TRUE(local_state->close(state.get()));
    }
}
class ExchangeRuntimeFilterTest : public RuntimeFilterTest {
protected:
    void SetUp() override {
        RuntimeFilterTest::SetUp();
        _context = std::make_shared<PipelineFragmentContext>(TUniqueId(), TPipelineFragmentParams(),
                                                             _query_ctx, ExecEnv::GetInstance(),
                                                             nullptr);
        _runtime_states[0]->set_task_execution_context(_context);
        _runtime_states[0]->_query_options.__set_runtime_filter_wait_time_ms(0);
        auto* input_tuple = _pool.add(new TupleDescriptor());
        add_slot(input_tuple, 7);
        add_slot(input_tuple, 9);
        _tbl._tuple_desc_map[0] = input_tuple;
        auto* output_tuple = _pool.add(new TupleDescriptor());
        add_slot(output_tuple, 23);
        _tbl._tuple_desc_map[1] = output_tuple;
    }

    void TearDown() override {
        // Destroy local states while their operator and slot descriptors are still alive.
        _recvr.reset();
        _runtime_states[0]->_op_id_to_local_state.clear();
        RuntimeFilterTest::TearDown();
    }

    void add_slot(TupleDescriptor* tuple, int id) {
        auto* slot = _pool.add(new SlotDescriptor());
        slot->_id = id;
        slot->_type = std::make_shared<DataTypeInt64>();
        tuple->add_slot(slot);
        _tbl._slot_desc_map[id] = slot;
    }

    static TExpr slot_expr(int slot_id) {
        auto expr = TRuntimeFilterDescBuilder::get_default_expr();
        expr.nodes[0].type.types[0].scalar_type.__set_type(TPrimitiveType::BIGINT);
        expr.nodes[0].slot_ref.__set_slot_id(slot_id);
        return expr;
    }

    void prepare_op(int num_senders, bool merging, bool remote,
                    TPartitionType::type partition_type = TPartitionType::UNPARTITIONED,
                    int offset = 0, int limit = -1, bool projection = false,
                    TRuntimeFilterType::type filter_type = TRuntimeFilterType::IN,
                    int filter_id = 0,
                    TMinMaxRuntimeFilterType::type bounds = TMinMaxRuntimeFilterType::MIN_MAX) {
        auto key_expr = slot_expr(9);
        key_expr.nodes[0].__set_is_nullable(_tbl._slot_desc_map[9]->type()->is_nullable());
        _desc = TRuntimeFilterDescBuilder(filter_id, key_expr)
                        .set_type(filter_type)
                        .set_mode(!remote)
                        .set_bloom_filter_size_bytes(65536)
                        .add_planId_to_target_expr(17, key_expr)
                        // An unrelated target must not be used for this receiver.
                        .add_planId_to_target_expr(99, slot_expr(777))
                        .build();
        if (filter_type == TRuntimeFilterType::MIN_MAX) {
            _desc.__set_min_max_type(bounds);
        }
        TExchangeNode exchange;
        exchange.__set_partition_type(partition_type);
        exchange.__set_offset(offset);
        if (merging) {
            TSortInfo sort_info;
            sort_info.__set_ordering_exprs({slot_expr(9)});
            sort_info.__set_is_asc_order({true});
            sort_info.__set_nulls_first({false});
            exchange.__set_sort_info(sort_info);
        }
        auto tnode = TPlanNodeBuilder(17, TPlanNodeType::EXCHANGE_NODE, 0, limit)
                             .append_row_tuples(0, false)
                             .set_exchange_node(exchange)
                             .append_runtime_filters(_desc)
                             .build();
        if (projection) {
            tnode.__set_output_tuple_id(1);
            tnode.__set_projections({slot_expr(7)});
        }
        auto* state = _runtime_states[0].get();
        _op = std::make_unique<ExchangeSourceOperatorX>(&_pool, tnode, -1, _tbl, num_senders);
        ASSERT_TRUE(_op->init(tnode, state).ok());
        ASSERT_TRUE(_op->prepare(state).ok());
    }

    void init_stream_receiver(int task_idx) {
        auto* state = _runtime_states[0].get();
        auto* env = state->exec_env();
        auto* previous = env->vstream_mgr();
        env->set_stream_mgr(&_stream_mgr);
        Defer restore_mgr([&] { env->set_stream_mgr(previous); });
        LocalStateInfo info {.parent_profile = &_profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = task_idx};
        state->resize_op_id_to_local_state(-2);
        ASSERT_TRUE(_op->setup_local_state(state, info).ok());
        _local_state = &_op->get_local_state(state);
    }

    void init_op(bool merging = false, int offset = 0, int limit = -1, bool projection = false,
                 bool remote = false, TRuntimeFilterType::type filter_type = TRuntimeFilterType::IN,
                 int filter_id = 0) {
        ASSERT_NO_FATAL_FAILURE(prepare_op(1, merging, remote, TPartitionType::UNPARTITIONED,
                                           offset, limit, projection, filter_type, filter_id));
        init_mock_receiver(merging);
    }

    void init_mock_receiver(bool merging) {
        auto* state = _runtime_states[0].get();
        auto local_state = std::make_unique<MockExchangeSourceLocalState>(state, _op.get());
        _local_state = local_state.get();
        _recvr = std::make_shared<MOCKVDataStreamRecvr>(state, _counter.get(), &_profile, 1,
                                                        merging);
        local_state->stream_recvr = _recvr;
        LocalStateInfo info {.parent_profile = &_profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        ASSERT_TRUE(local_state->init(state, info).ok());
        state->resize_op_id_to_local_state(-2);
        state->emplace_local_state(-1, std::move(local_state));
    }

    void init_bucket_receiver(int task_idx) {
        _runtime_states[0]->_query_options.__set_runtime_filter_wait_time_ms(1000);
        ASSERT_NO_FATAL_FAILURE(
                prepare_op(1, false, true, TPartitionType::BUCKET_SHFFULE_HASH_PARTITIONED));
        _op->set_bucket_dest_instances({{0, 0}});
        ASSERT_NO_FATAL_FAILURE(init_stream_receiver(task_idx));
    }

    void publish_filter(
            const std::vector<int64_t>& keys,
            RuntimeFilterWrapper::State filter_state = RuntimeFilterWrapper::State::READY) {
        ASSERT_TRUE(
                publish_exchange_filter(_runtime_states[0].get(), _desc, keys, filter_state).ok());
    }

    void feed(const std::vector<int64_t>& keys, bool eos = false) {
        std::vector<int64_t> payload;
        for (auto key : keys) {
            payload.push_back(key * 10);
        }
        _recvr->_block = ColumnHelper::create_block<DataTypeInt64>(payload, keys);
        _recvr->set_eos(eos);
    }

    void check_single_predicate(RuntimeFilterType type, const std::vector<int64_t>& expected) {
        auto* state = _runtime_states[0].get();
        auto consumers = state->global_runtime_filter_mgr()->get_consume_filters(0);
        ASSERT_EQ(consumers.size(), 1);
        ASSERT_EQ(consumers.front()->_wrapper->get_real_type(), type);
        ASSERT_TRUE(_local_state->open(state).ok());
        Block block;
        bool eos = false;
        feed({1, 2, 3, 4, 5});
        ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
        ASSERT_EQ(_local_state->_runtime_filter_conjuncts.size(), 1);
        ASSERT_EQ(block.rows(), expected.size());
        for (size_t row = 0; row < expected.size(); ++row) {
            EXPECT_EQ(block.get_by_position(1).column->get_int(row), expected[row]);
        }
        ASSERT_TRUE(block.applied_runtime_filters().test(0));

        feed({1, 5});
        _recvr->_block.set_applied_runtime_filters(block.applied_runtime_filters());
        block.clear_column_data();
        ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
        EXPECT_EQ(block.rows(), 2);
        ASSERT_TRUE(_local_state->close(state).ok());
        check_already_applied_rows(*_local_state, 2);
    }

    VDataStreamMgr _stream_mgr;
    ObjectPool _pool;
    std::shared_ptr<PipelineFragmentContext> _context;
    TRuntimeFilterDesc _desc;
    std::unique_ptr<ExchangeSourceOperatorX> _op;
    ExchangeLocalState* _local_state = nullptr;
    std::shared_ptr<MOCKVDataStreamRecvr> _recvr;
    std::unique_ptr<RuntimeProfile::HighWaterMarkCounter> _counter =
            std::make_unique<RuntimeProfile::HighWaterMarkCounter>(TUnit::UNIT, 0, "test");
};

TEST_F(ExchangeRuntimeFilterTest, MultiCastProjectionKeepsAppliedFilters) {
    auto* state = _runtime_states[0].get();
    TDataStreamSink sink;
    sink.__set_output_exprs({slot_expr(9)});
    RowDescriptor input(_tbl, {0});
    MultiCastSharedState shared(&_pool, 1, 17);
    MultiCastDataStreamerSourceOperatorX source(17, 0, &_pool, sink, input, -1);
    ASSERT_TRUE(source.prepare(state).ok());
    state->resize_op_id_to_local_state(-2);
    LocalStateInfo info {.parent_profile = &_profile,
                         .scan_ranges = {},
                         .shared_state = &shared,
                         .shared_state_map = {},
                         .task_idx = 0};
    ASSERT_TRUE(source.setup_local_state(state, info).ok());
    auto& local = source.get_local_state(state);
    ASSERT_TRUE(local.open(state).ok());
    Block marked = ColumnHelper::create_block<DataTypeInt64>({10, 20}, {1, 2});
    marked.set_applied_runtime_filters({5});
    auto writer = Dependency::create_shared(1, 17, "writer", true);
    shared.multi_cast_data_streamer->set_write_dependency(writer.get());
    ASSERT_TRUE(shared.multi_cast_data_streamer->push(state, &marked, false).ok());
    Block unmarked = ColumnHelper::create_block<DataTypeInt64>({30}, {3});
    ASSERT_TRUE(shared.multi_cast_data_streamer->push(state, &unmarked, true).ok());
    Block output;
    bool eos = false;
    ASSERT_TRUE(source.get_block_impl(state, &output, &eos).ok());
    ASSERT_EQ(output.columns(), 1);
    EXPECT_EQ(output.get_by_position(0).column->get_int(0), 1);
    EXPECT_EQ(output.applied_runtime_filters().bits, 5);
    EXPECT_FALSE(eos);
    output.clear_column_data();
    ASSERT_TRUE(source.get_block_impl(state, &output, &eos).ok());
    ASSERT_EQ(output.rows(), 1);
    EXPECT_EQ(output.get_by_position(0).column->get_int(0), 3);
    EXPECT_EQ(output.applied_runtime_filters().bits, 0);
    EXPECT_TRUE(eos);
    ASSERT_TRUE(local.close(state).ok());
    state->_op_id_to_local_state.clear();
}

TEST_F(ExchangeRuntimeFilterTest, DoesNotWaitWithZeroBudget) {
    _context->set_rec_cte_stage(3);
    ASSERT_NO_FATAL_FAILURE(init_op());
    auto* state = _runtime_states[0].get();
    EXPECT_FALSE(_local_state->waits_for_runtime_filters());
    EXPECT_TRUE(_local_state->runtime_filter_dependencies().empty());
    auto consumers = state->local_runtime_filter_mgr()->get_consume_filters(0);
    ASSERT_EQ(consumers.size(), 1);
    EXPECT_TRUE(consumers[0]->_filter_timer.empty());
    EXPECT_EQ(consumers[0]->stage(), 3);
    EXPECT_TRUE(_local_state->execution_dependencies().empty());
    ASSERT_TRUE(_local_state->open(state).ok());
    EXPECT_EQ(consumers.front()->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
    EXPECT_FALSE(consumers.front()->_reached_timeout);
    feed({1, 2, 3});
    bool eos = false;
    Block block;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    EXPECT_EQ(block.rows(), 3);
    EXPECT_FALSE(eos);
}

TEST_F(ExchangeRuntimeFilterTest, BucketReceiverWithoutSendersSkipsPendingFilter) {
    ASSERT_NO_FATAL_FAILURE(init_bucket_receiver(1));
    auto* state = _runtime_states[0].get();
    ASSERT_EQ(_local_state->dependencies().size(), 1);
    EXPECT_TRUE(_local_state->dependencies().front()->ready());
    ASSERT_FALSE(_local_state->waits_for_runtime_filters());
    auto consumers = state->global_runtime_filter_mgr()->get_consume_filters(0);
    ASSERT_EQ(consumers.size(), 1);
    EXPECT_TRUE(consumers.front()->_filter_timer.empty());

    // The unassigned instance must finish before the remote build publishes its filter.
    ASSERT_TRUE(_local_state->open(state).ok());
    Block block;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_TRUE(block.empty());
    EXPECT_EQ(consumers.front()->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
    EXPECT_FALSE(consumers.front()->_reached_timeout);
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
}

TEST_F(ExchangeRuntimeFilterTest, BucketOwnerWaitsForPendingFilter) {
    ASSERT_NO_FATAL_FAILURE(init_bucket_receiver(0));
    ASSERT_EQ(_local_state->dependencies().size(), 1);
    EXPECT_FALSE(_local_state->dependencies().front()->ready());
    EXPECT_TRUE(_local_state->waits_for_runtime_filters());
}

TEST_F(ExchangeRuntimeFilterTest, NoWaitForAllZeroDescriptorBudgets) {
    auto* state = _runtime_states[0].get();
    state->_query_options.__set_runtime_filter_wait_time_ms(1000);
    ASSERT_NO_FATAL_FAILURE(prepare_op(1, false, true));
    _desc.__set_wait_time_ms(0);
    auto second = _desc;
    second.__set_filter_id(1);
    _op->_runtime_filter_descs = {_desc, second};
    ASSERT_NO_FATAL_FAILURE(init_stream_receiver(0));
    EXPECT_FALSE(_local_state->waits_for_runtime_filters());
    EXPECT_EQ(_local_state->custom_profile()->get_info_string("RuntimeFilterWaitEnabled"), nullptr);
    EXPECT_EQ(state->global_runtime_filter_mgr()->get_consume_filters(0).size(), 1);
    EXPECT_EQ(state->global_runtime_filter_mgr()->get_consume_filters(1).size(), 1);
}

static auto scoped_filter_timer_queue(ExecEnv* exec_env) {
    auto* previous_queue = exec_env->runtime_filter_timer_queue();
    exec_env->_init_runtime_filter_timer_queue();
    return Defer([exec_env, previous_queue] {
        exec_env->runtime_filter_timer_queue()->stop();
        delete exec_env->runtime_filter_timer_queue();
        exec_env->_runtime_filter_timer_queue = previous_queue;
    });
}

static bool wait_for_exchange_dependency(const DependencySPtr& dependency) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!dependency->ready() && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return dependency->ready();
}

TEST_F(ExchangeRuntimeFilterTest, WaitsWhenOnlyOneDescriptorHasABudget) {
    auto* state = _runtime_states[0].get();
    state->_query_options.__set_runtime_filter_wait_time_ms(1000);
    ASSERT_NO_FATAL_FAILURE(prepare_op(1, false, true));
    _desc.__set_wait_time_ms(0);
    auto second = _desc;
    second.__set_filter_id(1);
    second.__set_wait_time_ms(10);
    _op->_runtime_filter_descs = {_desc, second};
    ASSERT_NO_FATAL_FAILURE(init_stream_receiver(0));
    ASSERT_TRUE(_local_state->waits_for_runtime_filters());

    auto* exec_env = state->exec_env();
    auto restore_queue = scoped_filter_timer_queue(exec_env);
    std::unique_lock<std::mutex> worker_lock(exec_env->runtime_filter_timer_queue()->cv_m);
    ASSERT_TRUE(_local_state->init_runtime_filters(state, {}).ok());
    const auto& deps = _local_state->runtime_filter_dependencies();
    ASSERT_EQ(deps.size(), 2);
    EXPECT_TRUE(deps[0]->ready());
    EXPECT_FALSE(deps[1]->ready());
    worker_lock.unlock();
    ASSERT_TRUE(wait_for_exchange_dependency(deps[1]));
    ASSERT_TRUE(_local_state->open(state).ok());

    auto* mgr = state->global_runtime_filter_mgr();
    auto nonblocking = mgr->get_consume_filters(0);
    auto blocking = mgr->get_consume_filters(1);
    ASSERT_EQ(nonblocking.size(), 1);
    ASSERT_EQ(blocking.size(), 1);
    EXPECT_EQ(nonblocking.front()->_rf_state, RuntimeFilterConsumer::State::NOT_READY);
    EXPECT_FALSE(nonblocking.front()->_reached_timeout);
    EXPECT_TRUE(blocking.front()->_reached_timeout);
}

TEST_F(ExchangeRuntimeFilterTest, ProfilesDependencyWaitWithoutPublication) {
    auto* state = _runtime_states[0].get();
    state->_query_options.__set_runtime_filter_wait_time_ms(20);
    ASSERT_NO_FATAL_FAILURE(init_op());
    auto* exec_env = state->exec_env();
    auto restore_queue = scoped_filter_timer_queue(exec_env);
    std::unique_lock<std::mutex> worker_lock(exec_env->runtime_filter_timer_queue()->cv_m);
    ASSERT_TRUE(_local_state->init_runtime_filters(state, {}).ok());
    const auto& deps = _local_state->runtime_filter_dependencies();
    ASSERT_EQ(deps.size(), 1);
    // Start the watcher as the scheduler would before letting the queue expire the RF.
    ASSERT_TRUE(deps.front()->is_blocked([] {}));
    worker_lock.unlock();
    ASSERT_TRUE(wait_for_exchange_dependency(deps.front()));
    const auto elapsed = deps.front()->watcher_elapse_time();
    ASSERT_GT(elapsed, 0);
    ASSERT_TRUE(_local_state->open(state).ok());
    ASSERT_TRUE(_local_state->close(state).ok());
    auto* wait = _local_state->common_profile()->get_counter("WaitForRuntimeFilter");
    ASSERT_NE(wait, nullptr);
    EXPECT_EQ(wait->value(), elapsed);
    auto* publication = _local_state->custom_profile()->get_counter("RF0 WaitTime");
    ASSERT_NE(publication, nullptr);
    EXPECT_EQ(publication->value(), 0);
}

TEST_F(ExchangeRuntimeFilterTest, WaitsAfterPipelinePrerequisitesWithBoundedTimeout) {
    auto* state = _runtime_states[0].get();
    state->_query_options.__set_runtime_filter_wait_time_ms(20);
    ASSERT_NO_FATAL_FAILURE(init_op());
    ASSERT_TRUE(_local_state->waits_for_runtime_filters());

    auto* exec_env = state->exec_env();
    auto restore_queue = scoped_filter_timer_queue(exec_env);

    // Hold the worker at its condition mutex while checking prerequisites explicitly.
    // Enqueue under this mutex too, so its first notification cannot be missed.
    std::unique_lock<std::mutex> worker_lock(exec_env->runtime_filter_timer_queue()->cv_m);

    auto start = Dependency::create_shared(1, 1, "execution");
    auto build = Dependency::create_shared(2, 2, "build");
    ASSERT_TRUE(_local_state->init_runtime_filters(state, {start, build}).ok());
    const auto* enabled =
            _local_state->custom_profile()->get_info_string("RuntimeFilterWaitEnabled");
    ASSERT_NE(enabled, nullptr);
    EXPECT_EQ(*enabled, "true");
    const auto& dependencies = _local_state->runtime_filter_dependencies();
    ASSERT_EQ(dependencies.size(), 1);
    const auto& filter_dependency = dependencies.front();
    auto consumers = state->local_runtime_filter_mgr()->get_consume_filters(0);
    ASSERT_EQ(consumers.size(), 1);
    ASSERT_EQ(consumers[0]->_filter_timer.size(), 1);
    const auto& timer = consumers[0]->_filter_timer[0];
    EXPECT_EQ(timer->wait_time_ms(), 20);

    // An old registration time must not expire the RF while either prerequisite is blocked.
    timer->_wait_start_time = MonotonicMillis() - timer->wait_time_ms() - 1;
    EXPECT_FALSE(timer->ready_to_check_timeout());
    start->set_ready();
    EXPECT_FALSE(timer->ready_to_check_timeout());

    // This already-expired timer follows the RF in the queue. Its release proves the worker
    // checked the RF while the build prerequisite was still blocked.
    auto poll_dependency = Dependency::create_shared(3, 3, "timer_poll");
    auto poll_timer =
            std::make_shared<RuntimeFilterTimer>(MonotonicMillis() - 1, 0, poll_dependency);
    exec_env->runtime_filter_timer_queue()->push_filter_timer({poll_timer});
    worker_lock.unlock();
    ASSERT_TRUE(wait_for_exchange_dependency(poll_dependency));
    worker_lock.lock();
    EXPECT_FALSE(filter_dependency->ready());
    const auto ready_at = MonotonicMillis();
    build->set_ready();
    ASSERT_TRUE(timer->ready_to_check_timeout());
    EXPECT_GE(timer->wait_start_time(), ready_at);
    EXPECT_FALSE(filter_dependency->ready());

    // Advance the timer past its budget, then let the real queue release the dependency.
    timer->_wait_start_time = MonotonicMillis() - timer->wait_time_ms() - 1;
    worker_lock.unlock();
    ASSERT_TRUE(wait_for_exchange_dependency(filter_dependency));

    ASSERT_TRUE(_local_state->open(state).ok());
    feed({1, 2, 3});
    bool eos = false;
    Block block;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    EXPECT_EQ(block.rows(), 3);
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    feed({1, 2, 3});
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(1).column->get_int(0), 2);
}

TEST_F(ExchangeRuntimeFilterTest, QueuedProbeBlockIsFilteredAfterPublicationAndProfile) {
    ASSERT_NO_FATAL_FAILURE(init_op());
    // The probe has already queued an unfiltered block before the build publishes its RF.
    // This controls the ordering that the SQL regression cannot guarantee with sleep().
    feed({1, 2, 3});
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    bool eos = false;
    Block block;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(1).column->get_int(0), 2);
    ASSERT_TRUE(_local_state->close(state).ok());
    auto* input_rows = _local_state->custom_profile()->get_counter("RF0 InputRows");
    auto* filter_rows = _local_state->custom_profile()->get_counter("RF0 FilterRows");
    ASSERT_NE(input_rows, nullptr);
    ASSERT_NE(filter_rows, nullptr);
    EXPECT_EQ(input_rows->value(), 3);
    EXPECT_EQ(filter_rows->value(), 2);
}

TEST_F(ExchangeRuntimeFilterTest, LateArrivalFiltersSubsequentBlocks) {
    ASSERT_NO_FATAL_FAILURE(init_op());
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    feed({1, 2, 3});
    bool eos = false;
    Block first;
    ASSERT_TRUE(_op->get_block_after_projects(state, &first, &eos).ok());
    EXPECT_EQ(first.rows(), 3);
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    for (int i = 0; i < 2; ++i) {
        feed({1, 2, 3});
        Block block;
        ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
        ASSERT_EQ(block.rows(), 1);
        EXPECT_EQ(block.get_by_position(1).column->get_int(0), 2);
        EXPECT_FALSE(eos);
        EXPECT_EQ(_local_state->_runtime_filter_conjuncts.size(), 1);
    }
}

TEST_F(ExchangeRuntimeFilterTest, EmptyAndFullyFilteredBlocksDoNotEndStream) {
    ASSERT_NO_FATAL_FAILURE(init_op());
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    for (const auto& keys : {std::vector<int64_t> {}, std::vector<int64_t> {1, 3}}) {
        feed(keys);
        Block block;
        bool eos = false;
        ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
        EXPECT_EQ(block.rows(), 0);
        EXPECT_FALSE(eos);
    }
    feed({1, 2, 3}, true);
    Block last;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &last, &eos).ok());
    ASSERT_EQ(last.rows(), 1);
    EXPECT_EQ(last.get_by_position(1).column->get_int(0), 2);
    EXPECT_TRUE(eos);
}

TEST_F(ExchangeRuntimeFilterTest, MergeReceiverFiltersFinalNonemptyBlock) {
    ASSERT_NO_FATAL_FAILURE(init_op(true));
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    Block first;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &first, &eos).ok());
    EXPECT_EQ(first.rows(), 0);
    EXPECT_FALSE(eos);
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    feed({1, 2, 3}, true);
    Block last;
    ASSERT_TRUE(_op->get_block_after_projects(state, &last, &eos).ok());
    ASSERT_EQ(last.rows(), 1);
    EXPECT_EQ(last.get_by_position(1).column->get_int(0), 2);
    EXPECT_TRUE(eos);
}

TEST_F(ExchangeRuntimeFilterTest, PreservesLimitAndOffsetBeforeFiltering) {
    ASSERT_NO_FATAL_FAILURE(init_op(false, 1, 2));
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    ASSERT_NO_FATAL_FAILURE(publish_filter({1, 4}));
    // OFFSET 1 LIMIT 2 selects [2, 3]. Filtering first would instead return 4.
    feed({1, 2, 3, 4});
    Block block;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    EXPECT_EQ(block.rows(), 0);
    EXPECT_TRUE(eos);
    EXPECT_EQ(_local_state->num_rows_returned(), 2);
}

TEST_F(ExchangeRuntimeFilterTest, BindsLateFilterBeforeProjection) {
    ASSERT_NO_FATAL_FAILURE(init_op(false, 0, -1, true));
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    feed({1, 2, 3});
    Block block;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.columns(), 1);
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(0).column->get_int(0), 20);
}

TEST_F(ExchangeRuntimeFilterTest, DisabledFilterDoesNotPruneRows) {
    ASSERT_NO_FATAL_FAILURE(init_op());
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    ASSERT_NO_FATAL_FAILURE(publish_filter({}, RuntimeFilterWrapper::State::DISABLED));
    feed({1, 2, 3}, true);
    Block block;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    EXPECT_EQ(block.rows(), 3);
    EXPECT_TRUE(eos);
    EXPECT_TRUE(_local_state->_runtime_filter_conjuncts.empty());
}

TEST_F(ExchangeRuntimeFilterTest, NullSafeInFilterKeepsNullMatchAndPrunesOtherKeys) {
    _tbl._slot_desc_map[9]->_type = make_nullable(std::make_shared<DataTypeInt64>());
    ASSERT_NO_FATAL_FAILURE(prepare_op(1, false, true));
    _desc.__set_null_aware(true);
    _op->_runtime_filter_descs = {_desc};
    ASSERT_NO_FATAL_FAILURE(init_mock_receiver(false));

    // The standard RF for B.k <=> u.k is built from the UNION ALL output (7, NULL).
    auto* state = _runtime_states[0].get();
    std::shared_ptr<RuntimeFilterProducer> producer;
    ASSERT_TRUE(RuntimeFilterProducer::create(state->get_query_ctx(), &_desc, &producer).ok());
    ASSERT_TRUE(producer->init(2).ok());
    auto keys = ColumnHelper::create_nullable_column<DataTypeInt64>({7, 0}, {0, 1});
    ASSERT_TRUE(producer->insert(std::move(keys), 0).ok());
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    ASSERT_TRUE(producer->_send_to_local_targets(state, producer.get(), true).ok());
    ASSERT_TRUE(_local_state->open(state).ok());

    feed({0, 7, 8});
    _recvr->_block.get_by_position(1) = {
            ColumnHelper::create_nullable_column<DataTypeInt64>({0, 7, 8}, {1, 0, 0}),
            make_nullable(std::make_shared<DataTypeInt64>()), "key"};
    Block block;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 2);
    EXPECT_TRUE(block.get_by_position(1).column->is_null_at(0));
    EXPECT_EQ(block.get_by_position(0).column->get_int(1), 70);
}

TEST_F(ExchangeRuntimeFilterTest, NullableProbeKeys) {
    _tbl._slot_desc_map[9]->_type = make_nullable(std::make_shared<DataTypeInt64>());
    ASSERT_NO_FATAL_FAILURE(init_op());
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    feed({0, 2, 3});
    _recvr->_block.get_by_position(1) = {
            ColumnHelper::create_nullable_column<DataTypeInt64>({0, 2, 3}, {1, 0, 0}),
            make_nullable(std::make_shared<DataTypeInt64>()), "key"};
    Block block;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(0).column->get_int(0), 20);
    EXPECT_FALSE(block.get_by_position(1).column->is_null_at(0));
}

class ExchangeRuntimeFilterTypeTest : public ExchangeRuntimeFilterTest,
                                      public testing::WithParamInterface<TRuntimeFilterType::type> {
};

TEST_P(ExchangeRuntimeFilterTypeTest, RemoteFilterPrunesReceivedRows) {
    ASSERT_NO_FATAL_FAILURE(init_op(false, 0, -1, false, true, GetParam()));
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    auto consumers = state->global_runtime_filter_mgr()->get_consume_filters(0);
    ASSERT_EQ(consumers.size(), 1);
    EXPECT_TRUE(consumers[0]->_filter_timer.empty());
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    feed({1, 2, 3});
    Block block;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(1).column->get_int(0), 2);
}

TEST_P(ExchangeRuntimeFilterTypeTest, SkipsBlocksWithMatchingBitByDefault) {
    ASSERT_NO_FATAL_FAILURE(init_op(false, 0, -1, false, true, GetParam()));
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());

    // A block from before the RF arrived cannot have a proof.
    Block block;
    bool eos = false;
    feed({1, 2, 3});
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 3);
    EXPECT_FALSE(block.applied_runtime_filters().test(0));
    block.clear_column_data();

    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    feed({1, 2, 3});
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(1).column->get_int(0), 2);
    ASSERT_TRUE(block.applied_runtime_filters().test(0));
    EXPECT_GT(VExprContext::get_memory_usage(_local_state->_runtime_filter_conjuncts), 0);

    // Another node can bind this filter ID to a different probe. Exchange can skip once
    // the upstream target has evaluated it, even if the receiver would reject a row.
    feed({1, 2, 3});
    _recvr->_block.set_applied_runtime_filters(block.applied_runtime_filters());
    block.clear_column_data();
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 3);
    EXPECT_EQ(block.get_by_position(1).column->get_int(0), 1);
    EXPECT_EQ(block.get_by_position(1).column->get_int(2), 3);
    EXPECT_EQ(VExprContext::get_memory_usage(_local_state->_runtime_filter_conjuncts), 0);

    ASSERT_TRUE(_local_state->close(state).ok());
    auto* skipped = _local_state->custom_profile()->get_counter("RF0 AlreadyAppliedRows");
    ASSERT_NE(skipped, nullptr);
    EXPECT_EQ(skipped->value(), 3);
}

static void spill_and_restore_sorted_block(Block& sorted, Block& restored) {
    SpillSortTestHelper spill;
    spill.SetUp();
    Defer teardown([&] { spill.TearDown(); });
    auto* mgr = ExecEnv::GetInstance()->spill_file_mgr();
    SpillFileSPtr file;
    ASSERT_TRUE(mgr->create_spill_file("test_query/rf_full_sort", file).ok());
    Defer cleanup([&] { mgr->delete_spill_file(file); });
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(file->create_writer(spill.runtime_state.get(), spill.operator_profile.get(), writer)
                        .ok());
    ASSERT_TRUE(writer->write_block(spill.runtime_state.get(), sorted).ok());
    ASSERT_TRUE(writer->close().ok());
    auto reader = file->create_reader(spill.runtime_state.get(), spill.operator_profile.get());
    ASSERT_TRUE(reader->open().ok());
    bool eos = false;
    ASSERT_TRUE(reader->read(&restored, &eos).ok());
    EXPECT_FALSE(eos);
}

TEST_F(ExchangeRuntimeFilterTest, HeapSortPreservesAppliedFiltersAtMergingReceiver) {
    auto* state = _runtime_states[0].get();
    ASSERT_NO_FATAL_FAILURE(prepare_op(1, true, true));
    ASSERT_NO_FATAL_FAILURE(init_stream_receiver(0));
    ASSERT_NO_FATAL_FAILURE(publish_filter({1, 2, 3}));
    ASSERT_TRUE(_local_state->open(state).ok());
    auto sorter = HeapSorter::create_unique(_local_state->ordering_expr_ctxs, state, -1, 0, &_pool,
                                            _op->_is_asc_order, _op->_nulls_first,
                                            _op->operator_row_desc_before_projection());
    sorter->init_profile(&_profile);
    auto input = ColumnHelper::create_block<DataTypeInt64>({30, 10, 20}, {3, 1, 2});
    input.set_applied_runtime_filters({5});
    ASSERT_TRUE(sorter->append_block(&input).ok());
    ASSERT_TRUE(sorter->prepare_for_read(false).ok());
    Block sorted;
    bool eos = false;
    ASSERT_TRUE(sorter->get_next(state, &sorted, &eos).ok());
    EXPECT_EQ(sorted.applied_runtime_filters().bits, 5);
    _local_state->stream_recvr->add_block(&sorted, 0, true);
    _local_state->stream_recvr->remove_sender(0, 0, Status::OK());
    Block output;
    ASSERT_TRUE(_op->get_block_after_projects(state, &output, &eos).ok());
    ASSERT_TRUE(_op->get_block_after_projects(state, &output, &eos).ok());
    EXPECT_TRUE(ColumnHelper::block_equal(
            output, ColumnHelper::create_block<DataTypeInt64>({10, 20, 30}, {1, 2, 3})));
    ASSERT_TRUE(_local_state->close(state).ok());
    check_already_applied_rows(*_local_state, 3);
}

TEST_F(ExchangeRuntimeFilterTest, SpilledFullSortKeepsAppliedFilters) {
    auto* state = _runtime_states[0].get();
    ASSERT_NO_FATAL_FAILURE(prepare_op(1, true, true));
    ASSERT_NO_FATAL_FAILURE(init_stream_receiver(0));
    ASSERT_NO_FATAL_FAILURE(publish_filter({1, 2}));
    ASSERT_TRUE(_local_state->open(state).ok());
    auto sorter = FullSorter::create_unique(
            _local_state->ordering_expr_ctxs, -1, 0, &_pool, _op->_is_asc_order, _op->_nulls_first,
            _op->operator_row_desc_before_projection(), state, nullptr);
    sorter->init_profile(&_profile);
    auto input = ColumnHelper::create_block<DataTypeInt64>({20, 10}, {2, 1});
    input.set_applied_runtime_filters({1});
    ASSERT_TRUE(sorter->append_block(&input).ok());
    ASSERT_TRUE(sorter->prepare_for_read(true).ok());
    Block sorted;
    bool eos = false;
    ASSERT_TRUE(sorter->merge_sort_read_for_spill(state, &sorted, state->batch_size(), &eos).ok());
    ASSERT_EQ(sorted.rows(), 2);
    Block restored;
    ASSERT_NO_FATAL_FAILURE(spill_and_restore_sorted_block(sorted, restored));
    ASSERT_EQ(restored.applied_runtime_filters().bits, 1);
    _local_state->stream_recvr->add_block(&restored, 0, true);
    _local_state->stream_recvr->remove_sender(0, 0, Status::OK());
    Block output;
    ASSERT_TRUE(_op->get_block_after_projects(state, &output, &eos).ok());
    ASSERT_TRUE(_op->get_block_after_projects(state, &output, &eos).ok());
    EXPECT_EQ(output.rows(), 2);
    ASSERT_TRUE(_local_state->close(state).ok());
    auto* skipped = _local_state->custom_profile()->get_counter("RF0 AlreadyAppliedRows");
    ASSERT_NE(skipped, nullptr);
    EXPECT_EQ(skipped->value(), 2);
}

TEST_F(ExchangeRuntimeFilterTest, FullSortAndMergingExchangeKeepCommonFilters) {
    auto* state = _runtime_states[0].get();
    state->_query_options.__set_batch_size(6);
    ASSERT_NO_FATAL_FAILURE(prepare_op(2, true, true));
    ASSERT_NO_FATAL_FAILURE(init_stream_receiver(0));
    ASSERT_NO_FATAL_FAILURE(publish_filter({1, 2, 3, 4, 5, 6, 7}));
    ASSERT_TRUE(_local_state->open(state).ok());

    auto sorter = FullSorter::create_unique(
            _local_state->ordering_expr_ctxs, -1, 0, &_pool, _op->_is_asc_order, _op->_nulls_first,
            _op->operator_row_desc_before_projection(), state, nullptr);
    sorter->init_profile(&_profile);
    // Two inputs form one run. A second, overlapping run forces a local merge.
    auto first = ColumnHelper::create_block<DataTypeInt64>({50, 10}, {5, 1});
    first.set_applied_runtime_filters({0b1111});
    auto second = ColumnHelper::create_block<DataTypeInt64>({30}, {3});
    second.set_applied_runtime_filters({0b11101});
    ASSERT_TRUE(sorter->append_block(&first).ok());
    ASSERT_TRUE(sorter->append_block(&second).ok());
    ASSERT_TRUE(sorter->do_sort().ok());
    auto third = ColumnHelper::create_block<DataTypeInt64>({40, 20}, {4, 2});
    third.set_applied_runtime_filters({0b1011});
    ASSERT_TRUE(sorter->append_block(&third).ok());
    ASSERT_TRUE(sorter->prepare_for_read(false).ok());
    Block sorted;
    bool eos = false;
    ASSERT_TRUE(sorter->get_next(state, &sorted, &eos).ok());
    ASSERT_EQ(sorted.rows(), 5);
    EXPECT_EQ(sorted.applied_runtime_filters().bits, 0b1001);

    auto& receiver = _local_state->stream_recvr;
    auto other = ColumnHelper::create_block<DataTypeInt64>({60}, {6});
    other.set_applied_runtime_filters({0b0101});
    receiver->add_block(&sorted, 0, true);
    receiver->add_block(&other, 1, true);
    // The next batch also includes a row sent before RF0 arrived.
    auto marked = ColumnHelper::create_block<DataTypeInt64>({70}, {7});
    marked.set_applied_runtime_filters({1});
    auto unmarked = ColumnHelper::create_block<DataTypeInt64>({80}, {8});
    receiver->add_block(&marked, 0, true);
    receiver->add_block(&unmarked, 1, true);
    receiver->remove_sender(0, 0, Status::OK());
    receiver->remove_sender(1, 1, Status::OK());

    Block output;
    // The first call creates the receiver's merger.
    ASSERT_TRUE(_op->get_block_after_projects(state, &output, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_TRUE(_op->get_block_after_projects(state, &output, &eos).ok());
    ASSERT_EQ(output.rows(), 6);
    for (int i = 0; i < 6; ++i) {
        EXPECT_EQ(output.get_by_position(1).column->get_int(i), i + 1);
    }
    EXPECT_EQ(output.applied_runtime_filters().bits, 1);
    output.clear_column_data();
    ASSERT_TRUE(_op->get_block_after_projects(state, &output, &eos).ok());
    ASSERT_EQ(output.rows(), 1);
    EXPECT_EQ(output.get_by_position(1).column->get_int(0), 7);
    ASSERT_TRUE(_local_state->close(state).ok());
    auto* skipped = _local_state->custom_profile()->get_counter("RF0 AlreadyAppliedRows");
    ASSERT_NE(skipped, nullptr);
    EXPECT_EQ(skipped->value(), 6);
}

TEST_F(ExchangeRuntimeFilterTest, PartitionTopNKeepsOnlyCommonFilters) {
    auto* state = _runtime_states[0].get();
    state->_query_options.__set_batch_size(2);
    ASSERT_NO_FATAL_FAILURE(init_op(false, 0, -1, false, true));
    ASSERT_NO_FATAL_FAILURE(publish_filter({1, 2}));
    ASSERT_TRUE(_local_state->open(state).ok());
    auto ordering = MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    for (auto algorithm :
         {TopNAlgorithm::ROW_NUMBER, TopNAlgorithm::RANK, TopNAlgorithm::DENSE_RANK}) {
        for (bool mixed : {false, true}) {
            auto info = std::make_shared<PartitionSortInfo>(
                    &ordering, -1, 0, &_pool, std::vector<bool> {true}, std::vector<bool> {false},
                    _op->operator_row_desc_before_projection(), state, &_profile, false, 2,
                    algorithm, TPartTopNPhase::TWO_PHASE_LOCAL);
            PartitionBlocks partition(info, true);
            // Fill one buffered block from two selectors, then interleave a second run.
            auto first = ColumnHelper::create_block<DataTypeInt64>({10, 99}, {1, 9});
            first.set_applied_runtime_filters({0b111});
            partition.add_row_idx(0);
            ASSERT_TRUE(partition.append_block_by_selector(&first, false).ok());
            auto second = ColumnHelper::create_block<DataTypeInt64>({30}, {1});
            second.set_applied_runtime_filters({0b101});
            partition.add_row_idx(0);
            ASSERT_TRUE(partition.append_block_by_selector(&second, false).ok());
            ASSERT_EQ(partition._blocks.front()->applied_runtime_filters().bits, 0b101);
            auto third = ColumnHelper::create_block<DataTypeInt64>({20, 40}, {mixed ? 9 : 2, 2});
            third.set_applied_runtime_filters({mixed ? 0U : 0b011U});
            partition.add_row_idx(0);
            partition.add_row_idx(1);
            ASSERT_TRUE(partition.append_block_by_selector(&third, true).ok());
            partition.create_sorter_if_needed();
            ASSERT_TRUE(partition.do_partition_topn_sort().ok());
            ASSERT_EQ(partition._blocks.size(), 1);
            auto& result = *partition._blocks.front();
            ASSERT_EQ(result.rows(), 2);
            EXPECT_EQ(result.applied_runtime_filters().bits, mixed ? 0 : 1);
            _recvr->_block.swap(result);
            bool eos = false;
            Block output;
            ASSERT_TRUE(_op->get_block_after_projects(state, &output, &eos).ok());
            EXPECT_EQ(output.rows(), mixed ? 1 : 2);
        }
    }
    ASSERT_TRUE(_local_state->close(state).ok());
    auto* skipped = _local_state->custom_profile()->get_counter("RF0 AlreadyAppliedRows");
    ASSERT_NE(skipped, nullptr);
    EXPECT_EQ(skipped->value(), 6);
}

TEST_F(ExchangeRuntimeFilterTest, OnlyFullyCoveredFiltersSkipRowMask) {
    ASSERT_NO_FATAL_FAILURE(prepare_op(1, false, true));
    auto second = _desc;
    second.__set_filter_id(1);
    second.__set_type(TRuntimeFilterType::MIN_MAX);
    _op->_runtime_filter_descs.push_back(second);
    ASSERT_NO_FATAL_FAILURE(init_mock_receiver(false));
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    ASSERT_NO_FATAL_FAILURE(publish_filter({1}));
    ASSERT_TRUE(
            publish_exchange_filter(state, second, {2}, RuntimeFilterWrapper::State::READY).ok());

    Block block;
    bool eos = false;
    feed({1, 2, 3});
    _recvr->_block.set_applied_runtime_filters({3});
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    EXPECT_EQ(block.rows(), 3);
    const auto& filters = _local_state->_runtime_filter_conjuncts;
    ASSERT_EQ(filters.size(), 3); // IN, MAX and MIN
    // The normal filter pass charges the row mask to the first context.
    EXPECT_EQ(VExprContext::get_memory_usage(filters), 0);

    block.clear_column_data();
    feed({1, 2, 3});
    _recvr->_block.set_applied_runtime_filters({1});
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(1).column->get_int(0), 2);
    EXPECT_EQ(block.applied_runtime_filters().bits, 3);
    EXPECT_GT(VExprContext::get_memory_usage(filters), 0);

    ASSERT_TRUE(_local_state->close(state).ok());
    check_already_applied_rows(*_local_state, 6);
    auto* skipped = _local_state->custom_profile()->get_counter("RF1 AlreadyAppliedRows");
    ASSERT_NE(skipped, nullptr);
    EXPECT_EQ(skipped->value(), 3);
}

TEST_F(ExchangeRuntimeFilterTest, MatchingBitDoesNotBypassUntrackedLocalFilter) {
    ASSERT_NO_FATAL_FAILURE(init_op());
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    feed({1, 2, 3});
    _recvr->_block.set_applied_runtime_filters({1});
    Block block;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(1).column->get_int(0), 2);
}

TEST_F(ExchangeRuntimeFilterTest, RemoteQueueOnlySkipsFramesWithAppliedFilter) {
    ASSERT_NO_FATAL_FAILURE(prepare_op(1, false, true));
    ASSERT_NO_FATAL_FAILURE(init_stream_receiver(0));
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    auto input = ColumnHelper::create_block<DataTypeInt64>({10, 20}, {1, 2});
    auto unmarked = std::make_unique<PBlock>();
    size_t raw_bytes = 0;
    size_t compressed_bytes = 0;
    int64_t compress_time = 0;
    ASSERT_TRUE(input.serialize(BeExecVersionManager::get_newest_version(), unmarked.get(),
                                &raw_bytes, &compressed_bytes, &compress_time,
                                segment_v2::CompressionTypePB::NO_COMPRESSION)
                        .ok());
    ASSERT_FALSE(unmarked->has_applied_runtime_filters());
    auto marked = std::make_unique<PBlock>(*unmarked);
    marked->set_applied_runtime_filters(1);
    auto& receiver = _local_state->stream_recvr;
    ASSERT_TRUE(receiver->add_block(std::move(marked), 0, 0, 0, nullptr, 0, 0).ok());
    ASSERT_TRUE(receiver->add_block(std::move(unmarked), 0, 0, 1, nullptr, 0, 0).ok());
    receiver->remove_sender(0, 0, Status::OK());

    Block output;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &output, &eos).ok());
    EXPECT_TRUE(ColumnHelper::block_equal(output, input));
    ASSERT_TRUE(_op->get_block_after_projects(state, &output, &eos).ok());
    ASSERT_EQ(output.rows(), 1);
    EXPECT_EQ(output.get_by_position(1).column->get_int(0), 2);
    ASSERT_TRUE(_local_state->close(state).ok());
    check_already_applied_rows(*_local_state, 2);
}

TEST_F(ExchangeRuntimeFilterTest, MinAloneCompletesFilter) {
    ASSERT_NO_FATAL_FAILURE(prepare_op(1, false, true, TPartitionType::UNPARTITIONED, 0, -1, false,
                                       TRuntimeFilterType::MIN_MAX, 0,
                                       TMinMaxRuntimeFilterType::MIN));
    ASSERT_NO_FATAL_FAILURE(init_mock_receiver(false));
    ASSERT_NO_FATAL_FAILURE(publish_filter({2, 4}));
    ASSERT_NO_FATAL_FAILURE(check_single_predicate(RuntimeFilterType::MIN_FILTER, {2, 3, 4, 5}));
}

TEST_F(ExchangeRuntimeFilterTest, MaxAloneCompletesFilter) {
    ASSERT_NO_FATAL_FAILURE(prepare_op(1, false, true, TPartitionType::UNPARTITIONED, 0, -1, false,
                                       TRuntimeFilterType::MIN_MAX, 0,
                                       TMinMaxRuntimeFilterType::MAX));
    ASSERT_NO_FATAL_FAILURE(init_mock_receiver(false));
    ASSERT_NO_FATAL_FAILURE(publish_filter({2, 4}));
    ASSERT_NO_FATAL_FAILURE(check_single_predicate(RuntimeFilterType::MAX_FILTER, {1, 2, 3, 4}));
}

TEST_F(ExchangeRuntimeFilterTest, AdaptiveFilterCompletesAfterSwitchToBloom) {
    ASSERT_NO_FATAL_FAILURE(init_op(false, 0, -1, false, true, TRuntimeFilterType::IN_OR_BLOOM));
    auto options = TQueryOptionsBuilder().set_runtime_filter_max_in_num(1).build();
    auto build_query = generate_one_query(options);
    std::shared_ptr<RuntimeFilterProducer> producer;
    ASSERT_TRUE(RuntimeFilterProducer::create(build_query.get(), &_desc, &producer).ok());
    ASSERT_EQ(producer->wrapper()->get_real_type(), RuntimeFilterType::IN_FILTER);
    ASSERT_TRUE(producer->init(2).ok());
    ASSERT_TRUE(producer->insert(ColumnHelper::create_column<DataTypeInt64>({2, 4}), 0).ok());
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    ASSERT_TRUE(
            producer->_send_to_local_targets(_runtime_states[0].get(), producer.get(), true).ok());
    ASSERT_NO_FATAL_FAILURE(check_single_predicate(RuntimeFilterType::BLOOM_FILTER, {2, 4}));
}

TEST_F(ExchangeRuntimeFilterTest, SkippedMaxBoundDoesNotMarkMinMaxComplete) {
    ASSERT_NO_FATAL_FAILURE(init_op(false, 0, -1, false, true, TRuntimeFilterType::MIN_MAX));
    auto* state = _runtime_states[0].get();
    RuntimeFilterConsumerHelper downstream({_desc});
    ASSERT_TRUE(downstream.register_consumers(state, false, 17).ok());
    ASSERT_NO_FATAL_FAILURE(publish_filter({100, 200}));
    ASSERT_TRUE(_local_state->open(state).ok());
    const auto& filters = _local_state->_runtime_filter_conjuncts;
    ASSERT_EQ(filters.size(), 2);
    // The MAX (<= 200) predicate has been unselective. MIN (>= 100) is still active.
    auto& max_selectivity = filters[0]->get_runtime_filter_selectivity();
    max_selectivity.set_sampling_frequency(10);
    max_selectivity.update_judge_selectivity(0, 0, 50000, get_comparison_ignore_thredhold());
    ASSERT_TRUE(max_selectivity.maybe_always_true_can_ignore());
    ASSERT_FALSE(filters[1]->get_runtime_filter_selectivity().maybe_always_true_can_ignore());
    feed({50, 150, 250});
    Block block;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    EXPECT_TRUE(ColumnHelper::block_equal(
            block, ColumnHelper::create_block<DataTypeInt64>({1500, 2500}, {150, 250})));
    EXPECT_FALSE(block.applied_runtime_filters().test(0));

    VExprContextSPtrs fresh;
    ASSERT_TRUE(downstream
                        .acquire_runtime_filter(state, fresh,
                                                _op->operator_row_desc_before_projection())
                        .ok());
    ASSERT_EQ(fresh.size(), 2);
    ASSERT_TRUE(VExprContext::filter_block_by_runtime_filters(fresh, &block).ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(1).column->get_int(0), 150);
    EXPECT_TRUE(block.applied_runtime_filters().test(0));
}

TEST_F(ExchangeRuntimeFilterTest, BitForFilterZeroDoesNotSkipFilterOne) {
    ASSERT_NO_FATAL_FAILURE(init_op(false, 0, -1, false, true, TRuntimeFilterType::IN, 1));
    auto* state = _runtime_states[0].get();
    ASSERT_TRUE(_local_state->open(state).ok());
    ASSERT_NO_FATAL_FAILURE(publish_filter({2}));
    feed({1, 2, 3});
    RuntimeFilterBitmap bitmap;
    bitmap.set(0);
    _recvr->_block.set_applied_runtime_filters(bitmap);
    Block block;
    bool eos = false;
    ASSERT_TRUE(_op->get_block_after_projects(state, &block, &eos).ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(1).column->get_int(0), 2);
    EXPECT_TRUE(block.applied_runtime_filters().test(1));
}

INSTANTIATE_TEST_SUITE_P(FilterTypes, ExchangeRuntimeFilterTypeTest,
                         testing::Values(TRuntimeFilterType::IN, TRuntimeFilterType::BLOOM,
                                         TRuntimeFilterType::MIN_MAX,
                                         TRuntimeFilterType::IN_OR_BLOOM));

} // namespace doris
