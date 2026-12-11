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

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <latch>
#include <list>
#include <new>
#include <semaphore>
#include <span>
#include <thread>
#include <utility>

#include "common/object_pool.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_number.h"
#include "exec/operator/meta_scan_operator.h"
#include "exec/operator/mock_scan_operator.h"
#include "exec/operator/olap_scan_operator.h"
#include "exec/runtime_filter/runtime_filter_consumer.h"
#include "exec/runtime_filter/runtime_filter_consumer_helper.h"
#include "exec/runtime_filter/runtime_filter_producer.h"
#include "exec/runtime_filter/runtime_filter_test_utils.h"
#include "exec/scan/mock_simplified_scan_scheduler.h"
#include "exec/scan/parallel_scanner_builder.h"
#include "exec/scan/scan_node.h"
#include "exec/scan/scanner.h"
#include "exec/scan/scanner_context.h"
#include "exec/scan/scanner_scheduler.h"
#include "exprs/function_context.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile_counter_names.h"
#include "storage/iterator/block_reader.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/tablet/tablet_meta.h"
#include "testutil/column_helper.h"
#include "testutil/desc_tbl_builder.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/defer_op.h"
#include "util/raw_value.h"

namespace doris {

// Feed source blocks through the real Scanner filtering and projection paths.
class TestScanner final : public Scanner {
public:
    TestScanner(RuntimeState* state, ScanLocalStateBase* local_state, int64_t limit,
                RuntimeProfile* profile, bool allow_padding = true)
            : Scanner(state, local_state, limit, profile), _allow_padding(allow_padding) {
        local_state->_projection_init_timer = ADD_TIMER(profile, profile::PROJECTION_INIT_TIME);
        local_state->_projection_init_scanner_count =
                ADD_COUNTER(profile, profile::PROJECTION_INIT_SCANNER_COUNT, TUnit::UNIT);
    }

    void add_block(Block block) { _blocks.push_back(std::move(block)); }
    size_t unread_blocks() const { return _blocks.size(); }
    // Runs after each source block is handed out, to model a peer scanner acting mid-read.
    void set_after_read_hook(std::function<void()> hook) { _after_read_hook = std::move(hook); }

protected:
    Status _prepare_impl() override {
        // OLAP makes its segment LIMIT decision at this point.
        EXPECT_EQ(_conjuncts.size(), _local_state->_conjuncts.size());
        return Scanner::_prepare_impl();
    }

    bool _can_merge_padding_blocks(const Block& /*left*/, const Block& /*right*/) const override {
        return _allow_padding;
    }

    Status _get_block_impl(RuntimeState* /*state*/, Block* block, bool* eof) override {
        if (_blocks.empty()) {
            *eof = true;
            return Status::OK();
        }
        *eof = false;
        block->swap(_blocks.front());
        _blocks.pop_front();
        if (_after_read_hook) {
            _after_read_hook();
        }
        return Status::OK();
    }

private:
    bool _allow_padding = true;
    std::list<Block> _blocks;
    std::function<void()> _after_read_hook;
};

class FakeTablet final : public BaseTablet {
public:
    FakeTablet(int64_t partition_id, int64_t tablet_id)
            : BaseTablet(create_meta(partition_id, tablet_id)) {}

    std::string tablet_path() const override { return ""; }

    bool exceed_version_limit(int32_t /*limit*/) override { return false; }

    Result<std::unique_ptr<RowsetWriter>> create_rowset_writer(RowsetWriterContext& /*context*/,
                                                               bool /*vertical*/) override {
        return ResultError(Status::NotSupported("fake tablet"));
    }

    Result<std::unique_ptr<RowsetWriter>> create_transient_rowset_writer(
            const Rowset& /*rowset*/, std::shared_ptr<PartialUpdateInfo> /*partial_update_info*/,
            int64_t /*txn_expiration*/ = 0) override {
        return ResultError(Status::NotSupported("fake tablet"));
    }

    Status capture_rs_readers(const Version& /*spec_version*/,
                              std::vector<RowSetSplits>* /*rs_splits*/,
                              const CaptureRowsetOps& /*opts*/) override {
        return Status::NotSupported("fake tablet");
    }

    Status save_delete_bitmap(const TabletTxnInfo* /*txn_info*/, int64_t /*txn_id*/,
                              DeleteBitmapPtr /*delete_bitmap*/, RowsetWriter* /*rowset_writer*/,
                              const RowsetIdUnorderedSet& /*cur_rowset_ids*/,
                              int64_t /*lock_id*/ = -1,
                              int64_t /*next_visible_version*/ = -1) override {
        return Status::NotSupported("fake tablet");
    }

    CalcDeleteBitmapExecutor* calc_delete_bitmap_executor() override { return nullptr; }

    void clear_cache() override {}

    Versions calc_missed_versions(int64_t /*spec_version*/,
                                  Versions /*existing_versions*/) const override {
        return {};
    }

    size_t tablet_footprint() override { return 0; }

private:
    static TabletMetaSharedPtr create_meta(int64_t partition_id, int64_t tablet_id) {
        auto meta = std::make_shared<TabletMeta>(std::make_shared<TabletSchema>());
        meta->_partition_id = partition_id;
        meta->_tablet_id = tablet_id;
        return meta;
    }
};

class LateBucketScanner final : public Scanner {
public:
    LateBucketScanner(RuntimeState* state, OlapScanLocalState* local_state, int32_t bucket_seq,
                      int32_t bucket_num, bool has_matching_row, RuntimeProfile* profile,
                      std::latch* prepare_started, std::latch* filter_published)
            : Scanner(state, local_state, -1, profile),
              _olap_local_state(local_state),
              _bucket_seq(bucket_seq),
              _bucket_num(bucket_num),
              _has_matching_row(has_matching_row),
              _prepare_started(prepare_started),
              _filter_published(filter_published) {}

    bool is_pruned_by_runtime_filter() const override {
        return _olap_local_state->_is_tablet_pruned_by_runtime_filter(1, _bucket_seq, _bucket_num);
    }

    int read_calls() const { return _read_calls.load(); }
    int open_calls() const { return _open_calls.load(); }
    int prepare_calls() const { return _prepare_calls.load(); }
    int release_calls() const { return _release_calls.load(); }

    void release_unopened_resources() override {
        ++_release_calls;
        Scanner::release_unopened_resources();
    }

protected:
    Status _prepare_impl() override {
        ++_prepare_calls;
        _prepare_started->count_down();
        _filter_published->wait();
        return Scanner::_prepare_impl();
    }

    Status _open_impl(RuntimeState* state) override {
        ++_open_calls;
        return Scanner::_open_impl(state);
    }

    Status _get_block_impl(RuntimeState* /*state*/, Block* block, bool* eof) override {
        ++_read_calls;
        if (_returned) {
            *eof = true;
            return Status::OK();
        }
        _returned = true;
        *eof = false;
        if (_has_matching_row) {
            *block = ColumnHelper::create_block<DataTypeInt32>({7});
        } else {
            *block = ColumnHelper::create_block<DataTypeInt32>(std::vector<int32_t> {});
        }
        return Status::OK();
    }

private:
    OlapScanLocalState* _olap_local_state;
    int32_t _bucket_seq;
    int32_t _bucket_num;
    bool _has_matching_row;
    std::latch* _prepare_started;
    std::latch* _filter_published;
    std::atomic<int> _read_calls {0};
    std::atomic<int> _open_calls {0};
    std::atomic<int> _prepare_calls {0};
    std::atomic<int> _release_calls {0};
    bool _returned = false;
};

class ScannerLateArrivalRfTest : public RuntimeFilterTest {
public:
    void SetUp() override {
        RuntimeFilterTest::SetUp();
        // The runtime filter helper schedules a timer on the global queue when
        // it initialises, so the queue must exist before init() is called.
        _previous_timer_queue = ExecEnv::GetInstance()->runtime_filter_timer_queue();
        ExecEnv::GetInstance()->_init_runtime_filter_timer_queue();
    }

    void TearDown() override {
        auto* exec_env = ExecEnv::GetInstance();
        exec_env->runtime_filter_timer_queue()->stop();
        delete exec_env->runtime_filter_timer_queue();
        exec_env->_runtime_filter_timer_queue = _previous_timer_queue;
        RuntimeFilterTest::TearDown();
    }

private:
    RuntimeFilterTimerQueue* _previous_timer_queue = nullptr;
};

namespace {

// The root is shared. Each scanner must open its own row counter in its FunctionContext.
class ScannerCloneExpr final : public VExpr {
public:
    using Scope = FunctionContext::FunctionStateScope;
    using Eval = std::function<uint8_t(int64_t, int)>;

    explicit ScannerCloneExpr(Eval eval)
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::FUNCTION_CALL),
              _eval(std::move(eval)) {}

    const std::string& expr_name() const override {
        static const std::string name = "scanner_clone_expr";
        return name;
    }

    bool is_constant() const override { return false; }

    Status prepare(RuntimeState* state, const RowDescriptor& desc, VExprContext* ctx) override {
        RETURN_IF_ERROR(VExpr::prepare(state, desc, ctx));
        register_function_context(state, ctx);
        _prepare_finished = true;
        return Status::OK();
    }

    Status open(RuntimeState* state, VExprContext* ctx, Scope scope) override {
        if (scope == Scope::THREAD_LOCAL && on_clone) {
            RETURN_IF_ERROR(on_clone());
        }
        ctx->fn_context(_fn_context_index)
                ->set_function_state(Scope::THREAD_LOCAL, std::make_shared<int>(0));
        return VExpr::open(state, ctx, scope);
    }

    Status execute_column_impl(VExprContext* ctx, const Block* block, const Selector*, size_t count,
                               ColumnPtr& result) const override {
        auto* row = static_cast<int*>(
                ctx->fn_context(_fn_context_index)->get_function_state(Scope::THREAD_LOCAL));
        auto values = ColumnUInt8::create();
        const auto& input = block->get_by_position(0).column;
        for (size_t i = 0; i < count; ++i) {
            values->insert_value(_eval(input->get_int(i), ++*row));
        }
        result = std::move(values);
        return Status::OK();
    }

    std::function<Status()> on_clone;

private:
    Eval _eval;
};

// Hold the first open until a peer finishes its work. A regression must fail, not deadlock.
void with_paused_scanner_clone(ScannerCloneExpr& expr, std::function<void()> clone,
                               const std::function<void()>& peer) {
    std::atomic<bool> first {true};
    std::binary_semaphore entered {0};
    std::binary_semaphore resume {0};
    expr.on_clone = [&] {
        if (first.exchange(false)) {
            entered.release();
            if (!resume.try_acquire_for(std::chrono::seconds(5))) {
                return Status::InternalError("timed out waiting for the peer scanner");
            }
        }
        return Status::OK();
    };
    std::thread worker(std::move(clone));
    Defer release([&] {
        resume.release();
        worker.join();
        expr.on_clone = {};
    });
    ASSERT_TRUE(entered.try_acquire_for(std::chrono::seconds(5)));
    peer();
}

class CountingScanConjunct final : public VExpr {
public:
    CountingScanConjunct(double cost, size_t& cost_calls)
            : VExpr(std::make_shared<DataTypeBool>(), TExprNodeType::PREDICATE),
              _cost(cost),
              _cost_calls(cost_calls) {}

    const std::string& expr_name() const override {
        static const std::string name = "counting_scan_conjunct";
        return name;
    }

    bool is_constant() const override { return false; }

    double execute_cost() const override {
        ++_cost_calls;
        return _cost;
    }

    Status execute_column_impl(VExprContext*, const Block*, const Selector*, size_t count,
                               ColumnPtr& result) const override {
        result = ColumnUInt8::create(count, 1);
        return Status::OK();
    }

private:
    double _cost;
    size_t& _cost_calls;
};

} // namespace

class ScannerConjunctSortTest : public ScannerLateArrivalRfTest {
protected:
    void init_scan(bool enable_sort, int num_filters) {
        DescriptorTblBuilder desc_builder(&_pool);
        desc_builder.declare_tuple()
                << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(), "key"};
        auto* descs = desc_builder.build();
        ASSERT_NE(descs, nullptr);

        _state = _runtime_states[0].get();
        _state->set_desc_tbl(descs);
        auto options = _state->query_options();
        options.__set_enable_adjust_conjunct_order_by_cost(enable_sort);
        _state->set_query_options(options);
        TMetaScanNode meta_node;
        meta_node.__set_tuple_id(0);
        TPlanNode plan;
        plan.__set_node_id(0);
        plan.__set_node_type(TPlanNodeType::META_SCAN_NODE);
        plan.__set_limit(-1);
        plan.__set_row_tuples({0});
        plan.__set_meta_scan_node(meta_node);
        std::vector<TRuntimeFilterDesc> filters;
        for (int id = 0; id < num_filters; ++id) {
            filters.push_back(TRuntimeFilterDescBuilder(id)
                                      .add_planId_to_target_expr(0)
                                      .set_type(TRuntimeFilterType::IN)
                                      .build());
        }
        plan.__set_runtime_filters(filters);
        _op = std::make_unique<MetaScanOperatorX>(&_pool, plan, 0, *descs);
        ASSERT_TRUE(_op->init(plan, _state).ok());
        ASSERT_TRUE(_op->prepare(_state).ok());
        _scan = MetaScanLocalState::create_shared(_state, _op.get());
        const std::vector<TScanRangeParams> scan_ranges(2);
        LocalStateInfo info {.parent_profile = &_profile,
                             .scan_ranges = scan_ranges,
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        ASSERT_TRUE(_scan->init(_state, info).ok());
        // Direct local-state callers also perform the RF initialization normally done by
        // PipelineTask::prepare(), before either early publication or open().
        ASSERT_TRUE(_scan->init_runtime_filters(_state, {}).ok());
    }

    void open_scan() {
        // Let the real scan initialize its scanners without sending either one to a worker.
        auto* previous_scheduler = _query_ctx->_scan_task_scheduler;
        _query_ctx->_scan_task_scheduler = &_scheduler;
        Defer restore_scheduler([&] { _query_ctx->_scan_task_scheduler = previous_scheduler; });
        EXPECT_CALL(_scheduler, schedule_scan_task(testing::_, testing::_, testing::_))
                .WillOnce(testing::Return(Status::OK()));
        _state->set_task_execution_context(_task_context);
        ASSERT_TRUE(_scan->open(_state).ok());
        ASSERT_EQ(_scan->_scanners.size(), 2);
        // The mock scheduler never runs these scanners. Take the same initial
        // predicate snapshot as the real scheduler before checking filter order.
        for (const auto& delegate : _scan->_scanners) {
            ASSERT_TRUE(delegate->_scanner->_conjuncts.empty());
            ASSERT_TRUE(delegate->_scanner->prepare().ok());
        }
    }

    void add_conjuncts(std::span<const VExprSPtr> exprs) {
        for (const auto& expr : exprs) {
            auto ctx = VExprContext::create_shared(expr);
            ASSERT_TRUE(ctx->prepare(_state, _op->operator_row_desc_before_projection()).ok());
            ASSERT_TRUE(ctx->open(_state).ok());
            _op->_conjuncts.push_back(std::move(ctx));
        }
    }

    void publish_filter(int index, RuntimeFilterWrapper::State filter_state) {
        const auto& desc = _op->runtime_filter_descs()[index];
        std::shared_ptr<RuntimeFilterProducer> producer;
        ASSERT_TRUE(RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer).ok());
        ASSERT_TRUE(producer->init(1).ok());
        auto keys = ColumnInt32::create();
        keys->insert_value(7);
        ASSERT_TRUE(producer->insert(std::move(keys), 0).ok());
        producer->set_wrapper_state_and_ready_to_publish(filter_state);
        _scan->_helper._consumers[index]->signal(producer.get());
    }

    ObjectPool _pool;
    size_t _cost_calls = 0;
    RuntimeState* _state = nullptr;
    MockSimplifiedScanScheduler _scheduler {nullptr};
    std::shared_ptr<TaskExecutionContext> _task_context = std::make_shared<TaskExecutionContext>();
    std::unique_ptr<MetaScanOperatorX> _op;
    std::shared_ptr<MetaScanLocalState> _scan;
};

TEST_F(ScannerConjunctSortTest, sorts_only_when_conjuncts_change) {
    ASSERT_NO_FATAL_FAILURE(init_scan(true, 2));
    const VExprSPtr expensive = std::make_shared<CountingScanConjunct>(3.0, _cost_calls);
    const VExprSPtr cheap = std::make_shared<CountingScanConjunct>(1.0, _cost_calls);
    const VExprSPtr equally_cheap = std::make_shared<CountingScanConjunct>(1.0, _cost_calls);
    const VExprSPtr initial[] {expensive, cheap, equally_cheap};
    ASSERT_NO_FATAL_FAILURE(add_conjuncts(initial));
    ASSERT_NO_FATAL_FAILURE(open_scan());
    EXPECT_GT(_cost_calls, 0);
    const auto costs_after_open = _cost_calls;

    auto& first = *_scan->_scanners.front()->_scanner;
    auto& second = *_scan->_scanners.back()->_scanner;
    for (auto* scanner : {&first, &second}) {
        ASSERT_EQ(scanner->_conjuncts.size(), 3);
        EXPECT_EQ(scanner->_conjuncts[0]->root(), cheap);
        EXPECT_EQ(scanner->_conjuncts[1]->root(), equally_cheap);
        EXPECT_EQ(scanner->_conjuncts[2]->root(), expensive);
        const auto initial_contexts = scanner->_conjuncts;
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(scanner->try_append_late_arrival_runtime_filter().ok());
        }
        EXPECT_EQ(scanner->_conjuncts, initial_contexts);
    }
    EXPECT_EQ(_cost_calls, costs_after_open);

    ASSERT_NO_FATAL_FAILURE(publish_filter(0, RuntimeFilterWrapper::State::DISABLED));
    ASSERT_TRUE(first.try_append_late_arrival_runtime_filter().ok());
    EXPECT_EQ(first._applied_rf_num, 1);
    EXPECT_EQ(first._conjuncts.size(), 3);
    EXPECT_EQ(_cost_calls, costs_after_open);

    ASSERT_NO_FATAL_FAILURE(publish_filter(1, RuntimeFilterWrapper::State::READY));
    ASSERT_TRUE(first.try_append_late_arrival_runtime_filter().ok());
    EXPECT_GT(_cost_calls, costs_after_open);
    const auto costs_after_arrival = _cost_calls;
    ASSERT_TRUE(second.try_append_late_arrival_runtime_filter().ok());
    for (auto* scanner : {&first, &second}) {
        EXPECT_EQ(scanner->_applied_rf_num, 2);
        ASSERT_EQ(scanner->_conjuncts.size(), 4);
        EXPECT_EQ(scanner->_conjuncts[0]->root(), cheap);
        EXPECT_EQ(scanner->_conjuncts[1]->root(), equally_cheap);
        EXPECT_EQ(scanner->_conjuncts[2]->root(), _scan->_conjuncts[2]->root());
        EXPECT_TRUE(scanner->_conjuncts[2]->root()->is_rf_wrapper());
        EXPECT_EQ(scanner->_conjuncts[3]->root(), expensive);
        auto block = ColumnHelper::create_block<DataTypeInt32>({5, 7, 9});
        ASSERT_TRUE(VExprContext::filter_block(scanner->_conjuncts, &block, 1).ok());
        ASSERT_EQ(block.rows(), 1);
        EXPECT_EQ(block.get_by_position(0).column->get_int(0), 7);
    }
    EXPECT_NE(first._conjuncts[2], second._conjuncts[2]);
    EXPECT_EQ(_cost_calls, costs_after_arrival);
}

TEST_F(ScannerConjunctSortTest, late_filter_can_arrive_during_initial_clone) {
    ASSERT_NO_FATAL_FAILURE(init_scan(false, 1));
    auto residual = std::make_shared<ScannerCloneExpr>([](int64_t key, int) { return key > 5; });
    const VExprSPtr predicates[] {residual};
    ASSERT_NO_FATAL_FAILURE(add_conjuncts(predicates));
    ASSERT_NO_FATAL_FAILURE(open_scan());

    VExprContextSPtrs snapshot;
    int applied = -1;
    Status clone_status;
    auto clone = [&] { clone_status = _scan->clone_conjunct_ctxs(snapshot, applied); };
    auto refresh = [&] {
        ASSERT_NO_FATAL_FAILURE(publish_filter(0, RuntimeFilterWrapper::State::READY));
        auto& peer = *_scan->_scanners.front()->_scanner;
        ASSERT_TRUE(peer.try_append_late_arrival_runtime_filter().ok());
        EXPECT_EQ(peer._applied_rf_num, 1);
        EXPECT_EQ(peer._conjuncts.size(), 2);
    };
    ASSERT_NO_FATAL_FAILURE(with_paused_scanner_clone(*residual, clone, refresh));
    ASSERT_TRUE(clone_status.ok()) << clone_status;
    EXPECT_EQ(applied, 0);
    ASSERT_EQ(snapshot.size(), 1);
    EXPECT_EQ(snapshot[0]->root(), residual);
}

TEST_F(ScannerConjunctSortTest, failed_refresh_preserves_residual_until_retry) {
    ASSERT_NO_FATAL_FAILURE(init_scan(false, 1));
    auto residual = std::make_shared<ScannerCloneExpr>([](int64_t key, int) { return key > 5; });
    const VExprSPtr predicates[] {residual};
    ASSERT_NO_FATAL_FAILURE(add_conjuncts(predicates));
    ASSERT_NO_FATAL_FAILURE(open_scan());
    auto& scanner = *_scan->_scanners.front()->_scanner;
    const auto original = scanner._conjuncts;
    ASSERT_EQ(original.size(), 1);

    ASSERT_NO_FATAL_FAILURE(publish_filter(0, RuntimeFilterWrapper::State::READY));
    residual->on_clone = [fail = true]() mutable {
        return std::exchange(fail, false) ? Status::InternalError("injected refresh failure")
                                          : Status::OK();
    };
    auto st = scanner.try_append_late_arrival_runtime_filter();
    ASSERT_NE(st.to_string().find("injected refresh failure"), std::string::npos);
    EXPECT_EQ(scanner._applied_rf_num, 0);
    EXPECT_EQ(scanner._conjuncts, original);
    auto before = ColumnHelper::create_block<DataTypeInt32>({5, 7, 9});
    ASSERT_TRUE(scanner._filter_output_block(&before).ok());
    ASSERT_EQ(before.rows(), 2);
    EXPECT_EQ(before.get_by_position(0).column->get_int(0), 7);
    EXPECT_EQ(before.get_by_position(0).column->get_int(1), 9);

    ASSERT_TRUE(scanner.try_append_late_arrival_runtime_filter().ok());
    EXPECT_EQ(scanner._applied_rf_num, 1);
    ASSERT_EQ(scanner._conjuncts.size(), 2);
    EXPECT_NE(scanner._conjuncts[0], original[0]);
    auto after = ColumnHelper::create_block<DataTypeInt32>({5, 7, 9});
    ASSERT_TRUE(scanner._filter_output_block(&after).ok());
    ASSERT_EQ(after.rows(), 1);
    EXPECT_EQ(after.get_by_position(0).column->get_int(0), 7);
}

TEST_F(ScannerConjunctSortTest, sorts_early_filter_before_scanner_init) {
    ASSERT_NO_FATAL_FAILURE(init_scan(true, 1));
    const VExprSPtr expensive = std::make_shared<CountingScanConjunct>(3.0, _cost_calls);
    const VExprSPtr initial[] {expensive};
    ASSERT_NO_FATAL_FAILURE(add_conjuncts(initial));
    ASSERT_NO_FATAL_FAILURE(publish_filter(0, RuntimeFilterWrapper::State::READY));
    ASSERT_NO_FATAL_FAILURE(open_scan());

    const auto& scanner = *_scan->_scanners.front()->_scanner;
    ASSERT_EQ(scanner._conjuncts.size(), 2);
    EXPECT_TRUE(scanner._conjuncts[0]->root()->is_rf_wrapper());
    EXPECT_EQ(scanner._conjuncts[1]->root(), expensive);
}

TEST_F(ScannerConjunctSortTest, skips_sort_when_disabled) {
    ASSERT_NO_FATAL_FAILURE(init_scan(false, 1));
    const VExprSPtr expensive = std::make_shared<CountingScanConjunct>(3.0, _cost_calls);
    const VExprSPtr cheap = std::make_shared<CountingScanConjunct>(1.0, _cost_calls);
    const VExprSPtr initial[] {expensive, cheap};
    ASSERT_NO_FATAL_FAILURE(add_conjuncts(initial));
    ASSERT_NO_FATAL_FAILURE(open_scan());

    auto& scanner = *_scan->_scanners.front()->_scanner;
    ASSERT_NO_FATAL_FAILURE(publish_filter(0, RuntimeFilterWrapper::State::READY));
    ASSERT_TRUE(scanner.try_append_late_arrival_runtime_filter().ok());
    ASSERT_EQ(scanner._conjuncts.size(), 3);
    EXPECT_EQ(scanner._conjuncts[0]->root(), expensive);
    EXPECT_EQ(scanner._conjuncts[1]->root(), cheap);
    EXPECT_TRUE(scanner._conjuncts[2]->root()->is_rf_wrapper());
    EXPECT_EQ(_cost_calls, 0);
}

TEST_F(ScannerConjunctSortTest, skips_initial_sort_without_runtime_filters) {
    ASSERT_NO_FATAL_FAILURE(init_scan(true, 0));
    const VExprSPtr expensive = std::make_shared<CountingScanConjunct>(3.0, _cost_calls);
    const VExprSPtr cheap = std::make_shared<CountingScanConjunct>(1.0, _cost_calls);
    const VExprSPtr initial[] {expensive, cheap};
    ASSERT_NO_FATAL_FAILURE(add_conjuncts(initial));
    ASSERT_NO_FATAL_FAILURE(open_scan());

    auto& scanner = *_scan->_scanners.front()->_scanner;
    ASSERT_TRUE(scanner.try_append_late_arrival_runtime_filter().ok());
    ASSERT_EQ(scanner._conjuncts.size(), 2);
    EXPECT_EQ(scanner._conjuncts[0]->root(), expensive);
    EXPECT_EQ(scanner._conjuncts[1]->root(), cheap);
    EXPECT_EQ(_cost_calls, 0);
}

// Regression: PR #59786 accidentally removed `_applied_rf_num = arrived_rf_num`
// from `Scanner::try_append_late_arrival_runtime_filter`, leaving the counter
// at 0 forever. Subsequent calls then re-clone conjunct ctxs every time, the
// `ApplyAllRuntimeFilters=True` info-string is never emitted, and the
// `_applied_rf_num <= _total_rf_num` DCHECK becomes dead. This test asserts
// the counter advances after RFs arrive and that the second call short-circuits
// via the fast path at the top of the function.
TEST_F(ScannerLateArrivalRfTest, applied_rf_num_advances_after_late_arrival) {
    std::vector<TRuntimeFilterDesc> rf_descs = {
            TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build(),
            TRuntimeFilterDescBuilder().add_planId_to_target_expr(0).build()};

    SlotDescriptor slot_desc;
    slot_desc._type = DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_INT, false);
    TupleDescriptor tuple_desc;
    tuple_desc.add_slot(&slot_desc);
    RowDescriptor row_desc;
    _tbl._slot_desc_map[0] = &slot_desc;
    const_cast<std::vector<TupleDescriptor*>&>(row_desc._tuple_desc_map).push_back(&tuple_desc);

    // MockScanOperatorX feeds `_runtime_filter_descs` and `_row_descriptor`
    // into the local state's helper. Access to the protected members is
    // permitted by the build-wide `-fno-access-control` flag.
    auto op = std::make_shared<MockScanOperatorX>();
    op->_runtime_filter_descs = rf_descs;
    op->_row_descriptor = row_desc;

    auto local_state = std::make_shared<MockScanLocalState>(_runtime_states[0].get(), op.get());

    std::vector<std::shared_ptr<Dependency>> rf_dependencies;
    ASSERT_TRUE(local_state->_helper.init(_runtime_states[0].get(), true, 0, 0, rf_dependencies, "")
                        .ok());

    ASSERT_TRUE(local_state->_helper
                        .acquire_runtime_filter(_runtime_states[0].get(), local_state->_conjuncts,
                                                row_desc)
                        .ok());
    auto scanner = std::make_unique<TestScanner>(_runtime_states[0].get(), local_state.get(),
                                                 -1 /*limit*/, &_profile);
    ASSERT_TRUE(scanner->prepare().ok());
    ASSERT_EQ(scanner->_total_rf_num, 2);
    ASSERT_EQ(scanner->_applied_rf_num, 0);

    std::shared_ptr<RuntimeFilterProducer> producer;
    ASSERT_TRUE(RuntimeFilterProducer::create(_query_ctx.get(), rf_descs.data(), &producer).ok());
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
    local_state->_helper._consumers[0]->signal(producer.get());
    local_state->_helper._consumers[1]->signal(producer.get());

    // First call after both RFs arrived: counter must advance to total. Before
    // the fix this stayed at 0 because the assignment was missing.
    ASSERT_TRUE(scanner->try_append_late_arrival_runtime_filter().ok());
    ASSERT_EQ(scanner->_applied_rf_num, 2);
    ASSERT_EQ(scanner->_conjuncts.size(), 2);
    auto first = scanner->_conjuncts[0];
    ASSERT_TRUE(scanner->try_append_late_arrival_runtime_filter().ok());
    EXPECT_EQ(scanner->_conjuncts[0], first);

    // A scanner scheduled later sees those same filters during prepare. The
    // pre-open check must not immediately replace the newly cloned contexts.
    TestScanner later(_runtime_states[0].get(), local_state.get(), -1, &_profile);
    EXPECT_TRUE(later._conjuncts.empty());
    ASSERT_TRUE(later.prepare().ok());
    ASSERT_EQ(later._applied_rf_num, 2);
    ASSERT_EQ(later._conjuncts.size(), 2);
    auto snapshot = later._conjuncts[0];
    EXPECT_NE(snapshot, first);
    ASSERT_TRUE(later.try_append_late_arrival_runtime_filter().ok());
    EXPECT_EQ(later._conjuncts[0], snapshot);
}

TEST_F(ScannerLateArrivalRfTest, bucket_pruning_after_probe_tasks_start) {
    constexpr int scan_node_id = 0;
    constexpr int bucket_num = 4;
    constexpr int filter_value = 7;

    auto desc = TRuntimeFilterDescBuilder().add_planId_to_target_expr(scan_node_id).build();
    desc.__set_bucket_pruning_target_ids({scan_node_id});

    ObjectPool pool;
    DescriptorTblBuilder desc_builder(&pool);
    desc_builder.declare_tuple() << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(),
                                                                "dist_col"};
    DescriptorTbl* desc_tbl = desc_builder.build();
    ASSERT_NE(desc_tbl, nullptr);

    TOlapScanNode olap_scan_node;
    olap_scan_node.__set_tuple_id(0);
    olap_scan_node.__set_keyType(TKeysType::DUP_KEYS);
    olap_scan_node.__set_key_column_name({"dist_col"});
    olap_scan_node.__set_key_column_type({TPrimitiveType::INT});

    TPlanNode plan_node;
    plan_node.__set_node_id(scan_node_id);
    plan_node.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
    plan_node.__set_num_children(0);
    plan_node.__set_limit(-1);
    plan_node.__set_row_tuples({0});
    plan_node.__set_runtime_filters({desc});
    plan_node.__set_olap_scan_node(olap_scan_node);

    auto op = std::make_shared<OlapScanOperatorX>(&pool, plan_node, 0, *desc_tbl, bucket_num,
                                                  TQueryCacheParam {});
    auto* state = _runtime_states[0].get();
    state->set_desc_tbl(desc_tbl);
    TQueryOptions query_options =
            TQueryOptionsBuilder().set_runtime_filter_max_in_num(1024).build();
    query_options.__set_enable_runtime_filter_bucket_prune(true);
    state->set_query_options(query_options);

    auto local_state = OlapScanLocalState::create_shared(state, op.get());
    std::vector<std::shared_ptr<Dependency>> rf_dependencies;
    ASSERT_TRUE(local_state->_helper.init(state, true, 0, 0, rf_dependencies, "").ok());
    ASSERT_TRUE(local_state->_helper
                        .acquire_runtime_filter(state, local_state->_conjuncts,
                                                op->operator_row_desc_before_projection())
                        .ok());
    ASSERT_TRUE(local_state->_conjuncts.empty());
    auto task_exec_ctx = std::make_shared<TaskExecutionContext>();
    state->set_task_execution_context(task_exec_ctx);
    for (int bucket_seq = 0; bucket_seq < bucket_num; ++bucket_seq) {
        auto scan_range = std::make_unique<TPaloScanRange>();
        scan_range->__set_tablet_id(100 + bucket_seq);
        scan_range->__set_bucket_seq(bucket_seq);
        scan_range->__set_bucket_num(bucket_num);
        local_state->_scan_ranges.push_back(std::move(scan_range));
    }
    local_state->_has_rf_bucket_prune_metadata = true;
    RuntimeProfile scan_profile("late bucket scan");
    local_state->_buckets_pruned_by_rf_counter =
            ADD_COUNTER(&scan_profile, "BucketsPrunedByRuntimeFilter", TUnit::UNIT);
    local_state->_scan_timer = ADD_TIMER(&scan_profile, "ScannerGetBlockTime");
    local_state->_scan_cpu_timer = ADD_TIMER(&scan_profile, "ScannerCpuTime");
    local_state->_filter_timer = ADD_TIMER(&scan_profile, "ScannerFilterTime");
    local_state->_rows_read_counter = ADD_COUNTER(&scan_profile, "RowsRead", TUnit::UNIT);

    uint32_t hash = RawValue::zlib_crc32(&filter_value, sizeof(filter_value), TYPE_INT, 0);
    int selected_bucket = static_cast<int>(hash % bucket_num);
    std::latch prepare_started(bucket_num);
    std::latch filter_published(1);
    std::list<std::shared_ptr<ScannerDelegate>> scanner_delegates;
    std::vector<std::shared_ptr<LateBucketScanner>> scanners;
    for (int bucket_seq = 0; bucket_seq < bucket_num; ++bucket_seq) {
        auto scanner = std::make_shared<LateBucketScanner>(
                state, local_state.get(), bucket_seq, bucket_num, bucket_seq == selected_bucket,
                &scan_profile, &prepare_started, &filter_published);
        scanners.push_back(scanner);
        ScannerSPtr scanner_base = scanner;
        scanner_delegates.push_back(std::make_shared<ScannerDelegate>(scanner_base));
    }

    auto dependency = Dependency::create_shared(0, 0, "late bucket scan dependency");
    std::atomic<int64_t> shared_limit {-1};
    auto scanner_context = ScannerContext::create_shared(
            state, local_state.get(), desc_tbl->get_tuple_descriptor(0), false, scanner_delegates,
            -1, dependency, &shared_limit, nullptr, nullptr, 0, false, bucket_num);
    scanner_context->_newly_create_free_blocks_num =
            ADD_COUNTER(&scan_profile, "NewlyCreatedFreeBlocks", TUnit::UNIT);
    scanner_context->_scanner_memory_used_counter =
            ADD_COUNTER(&scan_profile, "ScannerMemoryUsed", TUnit::BYTES);
    scanner_context->_max_bytes_in_queue = 10 * 1024 * 1024;
    std::vector<std::shared_ptr<ScanTask>> tasks;
    for (const auto& scanner_delegate : scanner_delegates) {
        auto task = std::make_shared<ScanTask>(scanner_delegate);
        task->set_state(ScanTask::State::IN_FLIGHT);
        tasks.push_back(std::move(task));
    }
    scanner_context->_in_flight_tasks_num = bucket_num;

    std::shared_ptr<RuntimeFilterProducer> producer;
    ASSERT_TRUE(RuntimeFilterProducer::create(_query_ctx.get(), &desc, &producer).ok());
    ASSERT_TRUE(producer->init(1).ok());
    auto filter_column = ColumnInt32::create();
    filter_column->insert_value(filter_value);
    ASSERT_TRUE(producer->insert(std::move(filter_column), 0).ok());
    producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);

    std::vector<std::thread> probe_threads;
    bool filter_released = false;
    Defer probe_thread_guard {[&] {
        if (!filter_released) {
            filter_published.count_down();
        }
        for (auto& thread : probe_threads) {
            if (thread.joinable()) {
                thread.join();
            }
        }
    }};
    for (const auto& task : tasks) {
        probe_threads.emplace_back([scanner_context, task] {
            ScannerScheduler::_scanner_scan(scanner_context, task);
        });
    }

    // Every task has passed the scheduler's pre-prepare pruning check while the RF is not ready.
    prepare_started.wait();
    EXPECT_EQ(local_state->_rf_bucket_pruner.pruned_tablet_count(), 0);

    local_state->_helper._consumers[0]->signal(producer.get());
    filter_published.count_down();
    filter_released = true;

    for (auto& thread : probe_threads) {
        if (thread.joinable()) {
            thread.join();
        }
    }

    for (int bucket_seq = 0; bucket_seq < bucket_num; ++bucket_seq) {
        if (bucket_seq == selected_bucket) {
            EXPECT_GT(scanners[bucket_seq]->open_calls(), 0);
            EXPECT_GT(scanners[bucket_seq]->read_calls(), 0);
            EXPECT_EQ(scanners[bucket_seq]->release_calls(), 0);
            EXPECT_NE(tasks[bucket_seq]->cached_block, nullptr);
        } else {
            EXPECT_EQ(scanners[bucket_seq]->open_calls(), 0);
            EXPECT_EQ(scanners[bucket_seq]->read_calls(), 0);
            EXPECT_EQ(scanners[bucket_seq]->release_calls(), 1);
        }
    }
    int64_t result_rows = 0;
    for (const auto& task : tasks) {
        if (task->cached_block != nullptr) {
            result_rows += task->cached_block->rows();
        }
    }
    ASSERT_EQ(result_rows, 1);
    ASSERT_GT(local_state->_buckets_pruned_by_rf_counter->value(), 0);
    ASSERT_GT(local_state->_rf_bucket_pruner.pruned_tablet_count(), 0);
    ASSERT_LT(local_state->_rf_bucket_pruner.pruned_tablet_count(), bucket_num);
}

TEST_F(ScannerLateArrivalRfTest, bounded_concurrency_prunes_scanner_before_first_schedule) {
    constexpr int scan_node_id = 0;
    constexpr int32_t bucket_num = 2;
    constexpr int32_t active_bucket = 0;
    constexpr int32_t pending_bucket = 1;

    ObjectPool pool;
    DescriptorTblBuilder desc_builder(&pool);
    desc_builder.declare_tuple() << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(),
                                                                "dist_col"};
    DescriptorTbl* desc_tbl = desc_builder.build();
    ASSERT_NE(desc_tbl, nullptr);

    TOlapScanNode olap_scan_node;
    olap_scan_node.__set_tuple_id(0);
    olap_scan_node.__set_keyType(TKeysType::DUP_KEYS);
    TPlanNode plan_node;
    plan_node.__set_node_id(scan_node_id);
    plan_node.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
    plan_node.__set_num_children(0);
    plan_node.__set_limit(-1);
    plan_node.__set_row_tuples({0});
    plan_node.__set_olap_scan_node(olap_scan_node);

    auto op = std::make_shared<OlapScanOperatorX>(&pool, plan_node, 0, *desc_tbl, bucket_num,
                                                  TQueryCacheParam {});
    auto* state = _runtime_states[0].get();
    state->set_desc_tbl(desc_tbl);
    auto task_exec_ctx = std::make_shared<TaskExecutionContext>();
    state->set_task_execution_context(task_exec_ctx);
    auto local_state = OlapScanLocalState::create_shared(state, op.get());
    local_state->_has_rf_bucket_prune_metadata = true;

    RuntimeProfile scan_profile("bounded late bucket scan");
    local_state->_scan_timer = ADD_TIMER(&scan_profile, "ScannerGetBlockTime");
    local_state->_scan_cpu_timer = ADD_TIMER(&scan_profile, "ScannerCpuTime");
    local_state->_filter_timer = ADD_TIMER(&scan_profile, "ScannerFilterTime");
    local_state->_rows_read_counter = ADD_COUNTER(&scan_profile, "RowsRead", TUnit::UNIT);

    std::latch prepare_started(2);
    std::latch filter_published(0);
    auto active_scanner = std::make_shared<LateBucketScanner>(
            state, local_state.get(), active_bucket, bucket_num, true, &scan_profile,
            &prepare_started, &filter_published);
    auto pending_scanner = std::make_shared<LateBucketScanner>(
            state, local_state.get(), pending_bucket, bucket_num, false, &scan_profile,
            &prepare_started, &filter_published);

    ScannerSPtr pending_scanner_base = pending_scanner;
    ScannerSPtr active_scanner_base = active_scanner;
    std::list<std::shared_ptr<ScannerDelegate>> scanner_delegates;
    scanner_delegates.push_back(std::make_shared<ScannerDelegate>(pending_scanner_base));
    scanner_delegates.push_back(std::make_shared<ScannerDelegate>(active_scanner_base));

    auto dependency = Dependency::create_shared(0, 0, "bounded late bucket scan dependency");
    std::atomic<int64_t> shared_limit {-1};
    auto scanner_context = ScannerContext::create_shared(
            state, local_state.get(), desc_tbl->get_tuple_descriptor(0), false, scanner_delegates,
            -1, dependency, &shared_limit, nullptr, nullptr, 0, false, 1);
    scanner_context->_newly_create_free_blocks_num =
            ADD_COUNTER(&scan_profile, "NewlyCreatedFreeBlocks", TUnit::UNIT);
    scanner_context->_scanner_memory_used_counter =
            ADD_COUNTER(&scan_profile, "ScannerMemoryUsed", TUnit::BYTES);
    scanner_context->_max_bytes_in_queue = 10 * 1024 * 1024;

    auto active_task = scanner_context->_pull_next_scan_task(nullptr, 0);
    ASSERT_NE(active_task, nullptr);
    ASSERT_EQ(active_task->scanner.lock()->_scanner, active_scanner);
    EXPECT_EQ(scanner_context->_pull_next_scan_task(nullptr, 1), nullptr);

    active_task->set_state(ScanTask::State::IN_FLIGHT);
    scanner_context->_in_flight_tasks_num = 1;
    ScannerScheduler::_scanner_scan(scanner_context, active_task);
    ASSERT_EQ(active_scanner->prepare_calls(), 1);
    ASSERT_EQ(active_scanner->open_calls(), 1);
    ASSERT_EQ(scanner_context->_in_flight_tasks_num, 0);
    ASSERT_EQ(scanner_context->_completed_tasks.size(), 1);
    scanner_context->_completed_tasks.clear();

    // Model the active scanner applying a newly published filter before the pending scanner gets
    // its sole concurrency slot, so the shared pruner already excludes the pending bucket.
    local_state->_rf_bucket_pruner._selected_buckets_by_num[bucket_num] = {active_bucket};

    auto pending_task = scanner_context->_pull_next_scan_task(nullptr, 0);
    ASSERT_NE(pending_task, nullptr);
    ASSERT_EQ(pending_task->scanner.lock()->_scanner, pending_scanner);
    pending_task->set_state(ScanTask::State::IN_FLIGHT);
    scanner_context->_in_flight_tasks_num = 1;
    ScannerScheduler::_scanner_scan(scanner_context, pending_task);

    EXPECT_EQ(pending_scanner->prepare_calls(), 0);
    EXPECT_EQ(pending_scanner->open_calls(), 0);
    EXPECT_EQ(pending_scanner->read_calls(), 0);
    EXPECT_EQ(pending_scanner->release_calls(), 1);
    EXPECT_TRUE(pending_task->is_eos());
}

TEST_F(ScannerLateArrivalRfTest, parallel_scanner_factory_preserves_bucket_identity) {
    constexpr int scan_node_id = 0;
    constexpr int32_t bucket_seq = 3;
    constexpr int32_t bucket_num = 8;
    constexpr int64_t partition_id = 10;
    constexpr int64_t tablet_id = 20;

    ObjectPool pool;
    DescriptorTblBuilder desc_builder(&pool);
    desc_builder.declare_tuple() << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(),
                                                                "dist_col"};
    DescriptorTbl* desc_tbl = desc_builder.build();
    ASSERT_NE(desc_tbl, nullptr);

    TOlapScanNode olap_scan_node;
    olap_scan_node.__set_tuple_id(0);
    olap_scan_node.__set_keyType(TKeysType::DUP_KEYS);
    TPlanNode plan_node;
    plan_node.__set_node_id(scan_node_id);
    plan_node.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
    plan_node.__set_num_children(0);
    plan_node.__set_limit(-1);
    plan_node.__set_row_tuples({0});
    plan_node.__set_olap_scan_node(olap_scan_node);

    auto op = std::make_shared<OlapScanOperatorX>(&pool, plan_node, 0, *desc_tbl, bucket_num,
                                                  TQueryCacheParam {});
    auto* state = _runtime_states[0].get();
    state->set_desc_tbl(desc_tbl);
    auto local_state = OlapScanLocalState::create_shared(state, op.get());
    local_state->_has_rf_bucket_prune_metadata = true;
    local_state->_rf_bucket_pruner._selected_buckets_by_num[bucket_num] = {bucket_seq - 1};

    auto tablet = std::make_shared<FakeTablet>(partition_id, tablet_id);
    std::vector<TabletWithVersion> tablets {{tablet, 1}};
    std::vector<TabletReadSource> read_sources(1);
    std::vector<std::unique_ptr<TPaloScanRange>> scan_ranges;
    auto scan_range = std::make_unique<TPaloScanRange>();
    scan_range->__set_tablet_id(tablet_id);
    scan_range->__set_bucket_seq(bucket_seq);
    scan_range->__set_bucket_num(bucket_num);
    scan_ranges.push_back(std::move(scan_range));
    auto profile = std::make_shared<RuntimeProfile>("parallel scanner bucket identity");
    const std::vector<OlapScanRange*> key_ranges;
    const std::vector<const std::vector<OlapScanRange*>*> tablet_key_ranges(1, &key_ranges);
    ParallelScannerBuilder builder(local_state.get(), tablets, read_sources, scan_ranges, profile,
                                   tablet_key_ranges, state, -1, true, true);

    auto scanner = builder._build_scanner(tablet, 1, {}, *scan_ranges.front(), TabletReadSource {},
                                          io::FileCacheStatistics {}, nullptr);
    EXPECT_EQ(scanner->_bucket_seq, bucket_seq);
    EXPECT_EQ(scanner->_bucket_num, bucket_num);
    EXPECT_TRUE(scanner->is_pruned_by_runtime_filter());
}

TEST_F(ScannerLateArrivalRfTest, empty_bucket_keys_skip_loading_and_both_scanner_split_paths) {
    auto tablet = std::make_shared<FakeTablet>(1, 20);
    std::vector<TabletWithVersion> tablets {{tablet, 1}};
    std::vector<TabletReadSource> read_sources(1);
    std::vector<std::unique_ptr<TPaloScanRange>> scan_ranges;
    auto scan_range = std::make_unique<TPaloScanRange>();
    scan_range->__set_tablet_id(20);
    scan_ranges.push_back(std::move(scan_range));
    const std::vector<OlapScanRange*> empty_keys;
    const std::vector<const std::vector<OlapScanRange*>*> tablet_key_ranges(1, &empty_keys);
    auto profile = std::make_shared<RuntimeProfile>("empty bucket");
    for (bool per_segment : {false, true}) {
        ParallelScannerBuilder builder(nullptr, tablets, read_sources, scan_ranges, profile,
                                       tablet_key_ranges, _runtime_states[0].get(), -1, true, true);
        builder.set_scan_parallelism_by_per_segment(per_segment);
        std::list<ScannerSPtr> scanners;
        ASSERT_TRUE(builder.build_scanners(scanners).ok());
        EXPECT_TRUE(scanners.empty());
        EXPECT_TRUE(builder._all_read_sources.empty());
    }
}

TEST_F(ScannerLateArrivalRfTest, high_cardinality_ineligible_parallel_builder_reuses_scan_ranges) {
    constexpr size_t scan_range_count = 20'000;
    constexpr int64_t first_tablet_id = 100;

    std::vector<TabletWithVersion> tablets;
    std::vector<TabletReadSource> read_sources(scan_range_count);
    std::vector<std::unique_ptr<TPaloScanRange>> scan_ranges;
    tablets.reserve(scan_range_count);
    scan_ranges.reserve(scan_range_count);
    for (size_t i = 0; i < scan_range_count; ++i) {
        int64_t tablet_id = first_tablet_id + static_cast<int64_t>(i);
        tablets.push_back({std::make_shared<FakeTablet>(1, tablet_id), 1});
        auto scan_range = std::make_unique<TPaloScanRange>();
        scan_range->__set_tablet_id(tablet_id);
        scan_ranges.push_back(std::move(scan_range));
    }
    std::vector<OlapScanRange*> key_ranges;
    std::shared_ptr<RuntimeProfile> profile;

    const std::vector<const std::vector<OlapScanRange*>*> tablet_key_ranges(scan_range_count,
                                                                            &key_ranges);
    ParallelScannerBuilder builder(nullptr, tablets, read_sources, scan_ranges, profile,
                                   tablet_key_ranges, nullptr, -1, true, true);

    EXPECT_EQ(&builder._scan_ranges, &scan_ranges);
    EXPECT_EQ(builder._scan_ranges.size(), scan_range_count);
    EXPECT_FALSE(builder._scan_ranges.front()->__isset.bucket_seq);
    EXPECT_FALSE(builder._scan_ranges.front()->__isset.bucket_num);
}

TEST_F(ScannerLateArrivalRfTest, olap_scanner_releases_resources_before_open) {
    constexpr int scan_node_id = 0;
    constexpr int64_t partition_id = 10;
    constexpr int64_t tablet_id = 20;

    ObjectPool pool;
    DescriptorTblBuilder desc_builder(&pool);
    desc_builder.declare_tuple() << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(),
                                                                "dist_col"};
    DescriptorTbl* desc_tbl = desc_builder.build();
    ASSERT_NE(desc_tbl, nullptr);

    TOlapScanNode olap_scan_node;
    olap_scan_node.__set_tuple_id(0);
    olap_scan_node.__set_keyType(TKeysType::DUP_KEYS);
    TPlanNode plan_node;
    plan_node.__set_node_id(scan_node_id);
    plan_node.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
    plan_node.__set_num_children(0);
    plan_node.__set_limit(-1);
    plan_node.__set_row_tuples({0});
    plan_node.__set_olap_scan_node(olap_scan_node);

    auto op = std::make_shared<OlapScanOperatorX>(&pool, plan_node, 0, *desc_tbl, 1,
                                                  TQueryCacheParam {});
    auto* state = _runtime_states[0].get();
    state->set_desc_tbl(desc_tbl);
    auto local_state = OlapScanLocalState::create_shared(state, op.get());
    auto unprepared_tablet = std::make_shared<FakeTablet>(partition_id, tablet_id);
    auto delete_predicate = std::make_shared<RowsetMeta>();
    std::weak_ptr<BaseTablet> unprepared_tablet_ref = unprepared_tablet;
    std::weak_ptr<RowsetMeta> delete_predicate_ref = delete_predicate;
    RuntimeProfile profile("unopened scanner cleanup");
    OlapScanner::Params params;
    params.state = state;
    params.profile = &profile;
    params.tablet = unprepared_tablet;
    params.version = 1;
    params.read_source.rs_splits.emplace_back();
    params.read_source.delete_predicates.push_back(delete_predicate);
    params.limit = -1;
    params.aggregation = true;
    auto unprepared_scanner = OlapScanner::create_shared(local_state.get(), std::move(params));
    unprepared_tablet.reset();
    delete_predicate.reset();

    ASSERT_FALSE(unprepared_scanner->has_prepared());
    ASSERT_FALSE(unprepared_scanner->is_open());
    ASSERT_FALSE(unprepared_tablet_ref.expired());
    ASSERT_FALSE(delete_predicate_ref.expired());
    ASSERT_FALSE(unprepared_scanner->_tablet_reader_params.rs_splits.empty());
    ASSERT_FALSE(unprepared_scanner->_tablet_reader_params.delete_predicates.empty());

    unprepared_scanner->release_unopened_resources();

    EXPECT_FALSE(unprepared_scanner->has_prepared());
    EXPECT_FALSE(unprepared_scanner->is_open());
    EXPECT_TRUE(unprepared_tablet_ref.expired());
    EXPECT_TRUE(delete_predicate_ref.expired());
    EXPECT_EQ(unprepared_scanner->_tablet_reader_params.tablet, nullptr);
    EXPECT_TRUE(unprepared_scanner->_tablet_reader_params.rs_splits.empty());
    EXPECT_TRUE(unprepared_scanner->_tablet_reader_params.delete_predicates.empty());

    auto prepared_tablet = std::make_shared<FakeTablet>(partition_id, tablet_id + 1);
    OlapScanner::Params prepared_params;
    prepared_params.state = state;
    prepared_params.profile = &profile;
    prepared_params.tablet = prepared_tablet;
    prepared_params.version = 1;
    prepared_params.limit = -1;
    prepared_params.aggregation = true;
    auto prepared_scanner =
            OlapScanner::create_shared(local_state.get(), std::move(prepared_params));
    ASSERT_TRUE(prepared_scanner->Scanner::_prepare_impl().ok());
    prepared_scanner->_tablet_reader = std::make_unique<BlockReader>();
    prepared_scanner->_tablet_reader_params.rs_splits.emplace_back();

    ASSERT_TRUE(prepared_scanner->has_prepared());
    ASSERT_FALSE(prepared_scanner->is_open());
    ASSERT_NE(prepared_scanner->_tablet_reader, nullptr);
    ASSERT_FALSE(prepared_scanner->_tablet_reader_params.rs_splits.empty());

    prepared_scanner->release_unopened_resources();

    EXPECT_FALSE(prepared_scanner->has_prepared());
    EXPECT_FALSE(prepared_scanner->is_open());
    EXPECT_EQ(prepared_scanner->_tablet_reader, nullptr);
    EXPECT_TRUE(prepared_scanner->_tablet_reader_params.rs_splits.empty());
    EXPECT_EQ(prepared_scanner->_tablet_reader_params.tablet, nullptr);
    prepared_scanner->update_realtime_counters();
}

class ScannerProjectionInitTest : public testing::Test {
protected:
    void SetUp() override {
        auto type = std::make_shared<DataTypeUInt8>();
        _state._batch_size = 8;
        _op._row_descriptor = MockRowDescriptor({type}, &_pool);
        auto& projection = _op.set_projection_for_test(MockRowDescriptor({type}, &_pool));
        _op._output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
        auto slot = VExprContext::create_shared(VSlotRef::create_shared(0, 0, 0, type, "flag"));
        ASSERT_TRUE(slot->prepare(&_state, _op._row_descriptor).ok());
        ASSERT_TRUE(slot->open(&_state).ok());
        _local._conjuncts = {slot};
        _local._intermediate_projections = {{slot}, {slot}};
        _local._projections = {slot};
    }

    void read_filtered_tail(TestScanner& scanner) {
        ASSERT_TRUE(scanner.prepare().ok());
        ASSERT_EQ(scanner._conjuncts.size(), 1);
        EXPECT_TRUE(scanner._projections.empty());
        EXPECT_TRUE(scanner._intermediate_projections.empty());
        scanner.add_block(ColumnHelper::create_block<DataTypeUInt8>({0, 1, 1}));
        Block output;
        bool done = false;
        auto st = scanner.get_block_after_projects(&_state, &output, &done);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_TRUE(done);
        ASSERT_EQ(output.rows(), 2);
        // Three applications of 2 * input + row_number: 1 -> 3 -> 7 -> 15,
        // then 1 -> 4 -> 10 -> 22. Every layer starts its own counter at zero.
        EXPECT_EQ(output.get_by_position(0).column->get_int(0), 15);
        EXPECT_EQ(output.get_by_position(0).column->get_int(1), 22);
        ASSERT_EQ(scanner._intermediate_projections.size(), 2);
    }

    static void check_independent_state(const VExprContextSPtrs& left,
                                        const VExprContextSPtrs& right) {
        ASSERT_EQ(left.size(), 1);
        ASSERT_EQ(right.size(), 1);
        EXPECT_NE(left[0], right[0]);
        constexpr auto scope = ScannerCloneExpr::Scope::THREAD_LOCAL;
        EXPECT_NE(left[0]->fn_context(0)->get_function_state(scope),
                  right[0]->fn_context(0)->get_function_state(scope));
    }

    static void check_scanner_clones(const TestScanner& left, const TestScanner& right) {
        EXPECT_NE(left._conjuncts[0], right._conjuncts[0]);
        ASSERT_NO_FATAL_FAILURE(check_independent_state(left._projections, right._projections));
        for (size_t i = 0; i < left._intermediate_projections.size(); ++i) {
            ASSERT_NO_FATAL_FAILURE(check_independent_state(left._intermediate_projections[i],
                                                            right._intermediate_projections[i]));
        }
    }

    void check_clone_failure(VExprContextSPtr& target) {
        _op._should_run_serial = true;
        _local._custom_profile = std::make_unique<RuntimeProfile>("scan");
        ASSERT_TRUE(_local._init_profile().ok());
        auto expr = std::make_shared<ScannerCloneExpr>([](int64_t key, int) { return key; });
        expr->on_clone = [fail = true]() mutable -> Status {
            if (std::exchange(fail, false)) {
                throw std::bad_alloc();
            }
            return Status::OK();
        };
        target = VExprContext::create_shared(expr);
        ASSERT_TRUE(target->prepare(&_state, _op._row_descriptor).ok());
        ASSERT_TRUE(target->open(&_state).ok());

        auto scanner = std::make_shared<TestScanner>(&_state, &_local, -1, &_profile);
        scanner->add_block(ColumnHelper::create_block<DataTypeUInt8>({1}));
        ScannerSPtr base = scanner;
        std::list<std::shared_ptr<ScannerDelegate>> delegates {
                std::make_shared<ScannerDelegate>(base)};
        auto dependency = Dependency::create_shared(0, 0, "scanner clone");
        auto ctx = ScannerContext::create_shared(&_state, &_local, _op._output_tuple_desc, true,
                                                 delegates, -1, dependency, nullptr, nullptr,
                                                 nullptr, 0, false, 1);
        ctx->_newly_create_free_blocks_num = _local._newly_create_free_blocks_num;
        auto task = ctx->_pull_next_scan_task(nullptr, 0);
        ASSERT_NE(task, nullptr);
        task->set_state(ScanTask::State::IN_FLIGHT);
        ctx->_in_flight_tasks_num = 1;

        ASSERT_TRUE(ScannerScheduler::execute_scan_task(ctx, task));
        ASSERT_NO_FATAL_FAILURE(check_failed_completion(ctx, task, scanner));
    }

    void check_failed_completion(const std::shared_ptr<ScannerContext>& ctx,
                                 const std::shared_ptr<ScanTask>& task,
                                 const ScannerSPtr& scanner) {
        EXPECT_TRUE(task->is_eos());
        EXPECT_TRUE(scanner->need_to_close());
        EXPECT_TRUE(task->get_status().is<ErrorCode::INTERNAL_ERROR>());
        EXPECT_NE(task->get_status().to_string().find(std::bad_alloc().what()), std::string::npos);
        EXPECT_EQ(task->cached_block, nullptr);
        EXPECT_EQ(ctx->_in_flight_tasks_num, 0);
        ASSERT_EQ(ctx->_completed_tasks.size(), 1);
        EXPECT_EQ(ctx->_completed_tasks.front(), task);
        EXPECT_FALSE(ctx->_process_status.ok());
        EXPECT_EQ(_local._projection_init_scanner_count->value(), 0);
    }

    ObjectPool _pool;
    MockRuntimeState _state;
    MockScanOperatorX _op;
    RuntimeProfile _profile {"scanner"};
    MockScanLocalState _local {&_state, &_op};
};

TEST_F(ScannerProjectionInitTest, pruned_before_prepare_skips_all_contexts) {
    TestScanner pending(&_state, &_local, -1, &_profile);
    EXPECT_TRUE(pending._conjuncts.empty());
    EXPECT_TRUE(pending._projections.empty());
    EXPECT_TRUE(pending._intermediate_projections.empty());
    pending.release_unopened_resources();
    EXPECT_EQ(_local._projection_init_scanner_count->value(), 0);
}

TEST_F(ScannerProjectionInitTest, fully_filtered_scanner_only_clones_conjuncts) {
    TestScanner filtered(&_state, &_local, -1, &_profile);
    ASSERT_TRUE(filtered.prepare().ok());
    ASSERT_EQ(filtered._conjuncts.size(), 1);
    EXPECT_NE(filtered._conjuncts[0], _local._conjuncts[0]);
    filtered.add_block(ColumnHelper::create_block<DataTypeUInt8>({0, 0}));
    Block empty;
    bool eos = false;
    ASSERT_TRUE(filtered.get_block_after_projects(&_state, &empty, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(empty.rows(), 0);
    EXPECT_TRUE(filtered._projections.empty());
    EXPECT_TRUE(filtered._intermediate_projections.empty());
    EXPECT_EQ(_local._projection_init_scanner_count->value(), 0);
}

TEST_F(ScannerProjectionInitTest, concurrent_scanners_clone_independent_contexts_on_padded_eos) {
    auto expr = std::make_shared<ScannerCloneExpr>(
            [](int64_t value, int row) { return 2 * value + row; });
    auto ctx = VExprContext::create_shared(expr);
    ASSERT_TRUE(ctx->prepare(&_state, _op._row_descriptor).ok());
    ASSERT_TRUE(ctx->open(&_state).ok());
    _local._intermediate_projections = {{ctx}, {ctx}};
    _local._projections = {ctx};
    TestScanner left(&_state, &_local, -1, &_profile);
    TestScanner right(&_state, &_local, -1, &_profile);
    ASSERT_NO_FATAL_FAILURE(with_paused_scanner_clone(
            *expr, [&] { read_filtered_tail(left); }, [&] { read_filtered_tail(right); }));
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_NO_FATAL_FAILURE(check_scanner_clones(left, right));
    EXPECT_EQ(_local._projection_init_scanner_count->value(), 2);
}

TEST_F(ScannerProjectionInitTest, cancelled_before_prepare_skips_residual_clone) {
    TestScanner scanner(&_state, &_local, -1, &_profile);
    _state.cancel(Status::Cancelled("cancel before prepare"));
    auto st = scanner.prepare();
    EXPECT_TRUE(st.is<ErrorCode::CANCELLED>());
    EXPECT_FALSE(scanner.has_prepared());
    EXPECT_TRUE(scanner._conjuncts.empty());
}

TEST_F(ScannerProjectionInitTest, conjunct_bad_alloc_completes_once_without_output) {
    ASSERT_NO_FATAL_FAILURE(check_clone_failure(_local._conjuncts.front()));
}

TEST_F(ScannerProjectionInitTest, projection_bad_alloc_completes_once_without_output) {
    ASSERT_NO_FATAL_FAILURE(check_clone_failure(_local._projections.front()));
}

TEST(ScannerProjectionTest, intermediate_clone_failure_is_not_published) {
    class FailingSlot final : public VSlotRef {
    public:
        using VSlotRef::VSlotRef;
        Status open(RuntimeState* state, VExprContext* context,
                    FunctionContext::FunctionStateScope scope) override {
            if (scope == FunctionContext::FunctionStateScope::THREAD_LOCAL) {
                return Status::InternalError("injected projection clone failure");
            }
            return VSlotRef::open(state, context, scope);
        }
    };

    ObjectPool pool;
    auto type = std::make_shared<DataTypeInt32>();
    MockRuntimeState state;
    MockScanOperatorX op;
    op._row_descriptor = MockRowDescriptor({type}, &pool);
    auto& projection = op.set_projection_for_test(MockRowDescriptor({type}, &pool));
    op._output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    MockScanLocalState local(&state, &op);
    auto failing = VExprContext::create_shared(std::make_shared<FailingSlot>(0, 0, 0, type, "id"));
    ASSERT_TRUE(failing->prepare(&state, op._row_descriptor).ok());
    ASSERT_TRUE(failing->open(&state).ok());
    local._projections = MockSlotRef::create_mock_contexts(0, type);
    local._intermediate_projections = {{failing}};

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, &local, -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({1}));
    Block output;
    bool eos = false;
    auto st = scanner.get_block_after_projects(&state, &output, &eos);
    EXPECT_NE(st.to_string().find("injected projection clone failure"), std::string::npos);
    EXPECT_FALSE(scanner._projections_initialized);
    EXPECT_TRUE(scanner._projections.empty());
    EXPECT_TRUE(scanner._intermediate_projections.empty());
    EXPECT_EQ(local._projection_init_scanner_count->value(), 0);
    EXPECT_EQ(output.rows(), 0);
}

// Admission does not look at the shared LIMIT, so a pending scanner is still scheduled after its
// peers have exhausted it. The scanner returns an empty block on that call instead of reading its
// range, and does not report EOS: the scan operator decides that from the LIMIT.
TEST(ScannerProjectionTest, shared_limit_exhausted_before_call_returns_empty_block_without_eos) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(4);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0, 1}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({2, 3, 4}));

    // Peer scanners returned the whole LIMIT before this scanner ran.
    op->_shared_scan_limit.fetch_sub(4);

    Block output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(output.rows(), 0);
    EXPECT_EQ(scanner.unread_blocks(), 2);
    EXPECT_EQ(op->_shared_scan_limit.load(), 0);
    EXPECT_TRUE(scanner._projections.empty());
    EXPECT_EQ(local_state->_projection_init_scanner_count->value(), 0);
}

TEST(ScannerProjectionTest, merges_padding_block_when_limit_eos_without_extra_flag) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 6;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), 7, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0, 1}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({2, 3, 4, 5, 6}));

    Block first_output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &first_output, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(first_output.rows(), 7);
}

TEST(ScannerProjectionTest, publishes_shared_column_and_reuses_output_block) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 4;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());

    Block first_input = ColumnHelper::create_block<DataTypeInt32>({1, 2});
    const auto* first_column = first_input.get_by_position(0).column.get();
    scanner.add_block(std::move(first_input));

    Block second_input = ColumnHelper::create_block<DataTypeInt32>({3, 4});
    const auto* second_column = second_input.get_by_position(0).column.get();
    scanner.add_block(std::move(second_input));

    Block output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    ASSERT_EQ(scanner._projections.size(), 1);
    auto first_ctx = scanner._projections[0];
    EXPECT_EQ(output.get_by_position(0).column.get(), first_column);
    EXPECT_EQ(output.get_by_position(0).column->get_int(0), 1);
    EXPECT_EQ(output.get_by_position(0).column->get_int(1), 2);

    output.clear_column_data();
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(scanner._projections[0], first_ctx);
    EXPECT_EQ(local_state->_projection_init_scanner_count->value(), 1);
    EXPECT_EQ(output.get_by_position(0).column.get(), second_column);
    EXPECT_EQ(output.get_by_position(0).column->get_int(0), 3);
    EXPECT_EQ(output.get_by_position(0).column->get_int(1), 4);
}

TEST(ScannerProjectionTest, projects_incompatible_blocks_before_reading_the_next_block) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile, false);
    ASSERT_TRUE(scanner.prepare().ok());
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0, 1}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({2, 3, 4}));

    Block first_output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &first_output, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(first_output.rows(), 2);

    Block second_output;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &second_output, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(second_output.rows(), 3);

    Block final_output;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &final_output, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(final_output.rows(), 0);
}

// With parallel scanners, the scan context may finish as soon as the shared LIMIT counter is
// exhausted. Count only the rows actually produced: after the first call, one row is still held
// in padding, so a peer returning four rows leaves one row for this scanner to produce.
TEST(ScannerProjectionTest, shared_limit_counts_only_emitted_rows) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(10);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    // The first block is below the padding threshold and is held while the second block, which
    // reaches the threshold on its own, is emitted.
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5}));

    Block first_output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &first_output, &eos).ok());
    EXPECT_FALSE(eos);
    ASSERT_EQ(first_output.rows(), 5);
    EXPECT_EQ(first_output.get_by_position(0).column->get_int(0), 1);
    // Only the five returned rows consume the shared LIMIT; the held row does not.
    EXPECT_EQ(op->_shared_scan_limit.load(), 5);

    // A peer returns four more rows. Counting the held row before it is produced would let the
    // context finish at nine output rows instead of scheduling this scanner again.
    TestScanner peer(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(peer.prepare().ok());
    peer.add_block(ColumnHelper::create_block<DataTypeInt32>({6, 7, 8, 9}));
    Block peer_output;
    bool peer_eos = false;
    ASSERT_TRUE(peer.get_block_after_projects(&state, &peer_output, &peer_eos).ok());
    EXPECT_EQ(peer_output.rows(), 4);
    EXPECT_EQ(op->_shared_scan_limit.load(), 1);

    // The held row already satisfies the one remaining row, so flush it without reading on. The
    // reader still has no EOS to report; the operator stops the scanner after cutting the LIMIT.
    Block final_output;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &final_output, &eos).ok());
    EXPECT_FALSE(eos);
    ASSERT_EQ(final_output.rows(), 1);
    EXPECT_EQ(final_output.get_by_position(0).column->get_int(0), 0);
    EXPECT_EQ(op->_shared_scan_limit.load(), 0);
}

// Padding stays unreturned when a peer has already produced the whole LIMIT. It never consumed
// shared credit, so skipping it cannot leave the operator short of rows, and the scanner leaves
// EOS to the operator's LIMIT cut.
TEST(ScannerProjectionTest, shared_limit_drops_padding_after_peer_satisfies_limit) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(10);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5}));
    Block first_output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &first_output, &eos).ok());
    ASSERT_EQ(first_output.rows(), 5);
    ASSERT_EQ(op->_shared_scan_limit.load(), 5);

    TestScanner peer(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(peer.prepare().ok());
    peer.add_block(ColumnHelper::create_block<DataTypeInt32>({6, 7, 8, 9, 10}));
    Block peer_output;
    bool peer_eos = false;
    ASSERT_TRUE(peer.get_block_after_projects(&state, &peer_output, &peer_eos).ok());
    ASSERT_EQ(peer_output.rows(), 5);
    ASSERT_EQ(op->_shared_scan_limit.load(), 0);

    Block skipped_output;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &skipped_output, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(skipped_output.rows(), 0);
    EXPECT_EQ(op->_shared_scan_limit.load(), 0);
}

// LIMIT 1 must not turn padding into a long scan through a selective tail just to reach half a
// batch. The first surviving row is returned and charged before the next source block is read.
TEST(ScannerProjectionTest, shared_limit_flushes_padding_before_reading_more) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(1);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({1, 2, 3, 4, 5}));

    Block output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    ASSERT_EQ(output.rows(), 1);
    EXPECT_EQ(output.get_by_position(0).column->get_int(0), 0);
    EXPECT_EQ(scanner.unread_blocks(), 1);
    EXPECT_EQ(op->_shared_scan_limit.load(), 0);
}

// Several small source blocks can satisfy the LIMIT together without giving up the normal
// small-block merge or scanning one more source block to reach the half-batch target.
TEST(ScannerProjectionTest, shared_limit_flushes_merged_padding_at_limit) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(2);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({1}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({2, 3, 4, 5}));

    Block output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    ASSERT_EQ(output.rows(), 2);
    EXPECT_EQ(output.get_by_position(0).column->get_int(0), 0);
    EXPECT_EQ(output.get_by_position(0).column->get_int(1), 1);
    EXPECT_EQ(scanner.unread_blocks(), 1);
    EXPECT_EQ(op->_shared_scan_limit.load(), 0);
}

// The no-projection path must charge the returned block once as well; it does not use padding.
TEST(ScannerProjectionTest, shared_limit_counts_returned_rows_without_projection) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    op->_output_tuple_desc = row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(2);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0, 1, 2}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({3}));

    Block output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(output.rows(), 3);
    EXPECT_EQ(scanner.unread_blocks(), 1);
    EXPECT_EQ(op->_shared_scan_limit.load(), -1);
}

// File-local projections that cannot pad still use the same output-only shared accounting.
TEST(ScannerProjectionTest, shared_limit_counts_returned_rows_without_padding) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(2);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile, false);
    ASSERT_TRUE(scanner.prepare().ok());
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0, 1, 2}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({3}));

    Block output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(output.rows(), 3);
    EXPECT_EQ(scanner.unread_blocks(), 1);
    EXPECT_EQ(op->_shared_scan_limit.load(), -1);
}

// A selective scan under a large shared LIMIT still coalesces small blocks: one call reads several
// source blocks and returns them as one block, instead of handing every surviving row to the
// operator alone.
TEST(ScannerProjectionTest, shared_limit_keeps_padding_small_blocks) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(100);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    for (int i = 0; i < 6; ++i) {
        scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({i}));
    }

    // Four single-row blocks fill half a batch and are returned together.
    Block output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    ASSERT_EQ(output.rows(), 4);
    for (int i = 0; i < 4; ++i) {
        EXPECT_EQ(output.get_by_position(0).column->get_int(i), i);
    }
    EXPECT_EQ(op->_shared_scan_limit.load(), 96);

    // The tail is returned with eos; nothing is held across the calls.
    Block tail;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &tail, &eos).ok());
    EXPECT_TRUE(eos);
    ASSERT_EQ(tail.rows(), 2);
    EXPECT_EQ(op->_shared_scan_limit.load(), 94);
}

// Concurrent scanners may produce more than the shared LIMIT before the operator cuts their
// output. A scanner initialized after that must still retain the pointer and stop without reading.
TEST(ScannerProjectionTest, shared_limit_observed_by_scanner_initialized_under_negative_counter) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(8);
    // Peers produced nine rows for LIMIT 8 before the operator made its final cut.
    op->_shared_scan_limit.store(-1);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    ASSERT_EQ(scanner._shared_scan_limit, &op->_shared_scan_limit);

    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0, 1, 2}));

    Block output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(output.rows(), 0);
    EXPECT_EQ(op->_shared_scan_limit.load(), -1);
    EXPECT_EQ(scanner.unread_blocks(), 1);
}

// Without a SQL LIMIT the scanner gets no counter, whatever the counter holds.
TEST(ScannerProjectionTest, no_shared_limit_without_sql_limit) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    ASSERT_EQ(op->limit(), -1);
    op->_shared_scan_limit.store(5);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    EXPECT_EQ(scanner._shared_scan_limit, nullptr);
}

// Once its own rows exhaust the shared LIMIT the scanner stops reading, even though its reader
// still has data. It does not report EOS for that: the next call returns an empty block and the
// scan operator stops the scanner after cutting the LIMIT.
TEST(ScannerProjectionTest, shared_limit_exhausted_by_own_rows_stops_reading_without_eos) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(3);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({0, 1, 2, 3, 4}));
    scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({5, 6, 7, 8, 9}));

    Block output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(output.rows(), 5);
    EXPECT_EQ(scanner.unread_blocks(), 1);
    EXPECT_EQ(op->_shared_scan_limit.load(), -2);

    Block next_output;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &next_output, &eos).ok());
    EXPECT_FALSE(eos);
    EXPECT_EQ(next_output.rows(), 0);
    EXPECT_EQ(scanner.unread_blocks(), 1);
    EXPECT_EQ(op->_shared_scan_limit.load(), -2);
}

// A peer may exhaust the shared LIMIT while this scanner is still padding small blocks. The read
// loop stops at once, the rows already held are returned, and EOS is again left to the operator.
TEST(ScannerProjectionTest, shared_limit_exhausted_by_peer_mid_read_returns_held_rows_without_eos) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    auto& projection = op->set_projection_for_test(
            MockRowDescriptor(std::vector<DataTypePtr> {data_type}, &pool));
    op->_output_tuple_desc = projection.output_row_descriptor.tuple_descriptors()[0];
    op->set_limit_for_test(10);

    auto local_state = std::make_shared<MockScanLocalState>(&state, op.get());
    local_state->_projections = MockSlotRef::create_mock_contexts(0, data_type);

    RuntimeProfile profile("scanner");
    TestScanner scanner(&state, local_state.get(), -1, &profile);
    ASSERT_TRUE(scanner.prepare().ok());
    for (int i = 0; i < 5; ++i) {
        scanner.add_block(ColumnHelper::create_block<DataTypeInt32>({i}));
    }
    // A peer produces the whole LIMIT right after this scanner reads its first block.
    bool peer_done = false;
    scanner.set_after_read_hook([&] {
        if (!peer_done) {
            peer_done = true;
            op->_shared_scan_limit.fetch_sub(10);
        }
    });

    Block output;
    bool eos = false;
    ASSERT_TRUE(scanner.get_block_after_projects(&state, &output, &eos).ok());
    EXPECT_FALSE(eos);
    ASSERT_EQ(output.rows(), 1);
    EXPECT_EQ(output.get_by_position(0).column->get_int(0), 0);
    EXPECT_EQ(scanner.unread_blocks(), 4);
    EXPECT_EQ(op->_shared_scan_limit.load(), -1);
}

} // namespace doris
