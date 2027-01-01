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
#include <list>
#include <new>
#include <semaphore>
#include <thread>
#include <utility>

#include "common/object_pool.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_number.h"
#include "exec/operator/mock_scan_operator.h"
#include "exec/pipeline/dependency.h"
#include "exec/runtime_filter/runtime_filter_consumer.h"
#include "exec/runtime_filter/runtime_filter_consumer_helper.h"
#include "exec/runtime_filter/runtime_filter_producer.h"
#include "exec/runtime_filter/runtime_filter_test_utils.h"
#include "exec/scan/scanner.h"
#include "exec/scan/scanner_context.h"
#include "exec/scan/scanner_scheduler.h"
#include "exprs/function_context.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/defer_op.h"

namespace doris {

// Feed source blocks through the real Scanner filtering and projection paths.
class TestScanner final : public Scanner {
public:
    TestScanner(RuntimeState* state, ScanLocalStateBase* local_state, int64_t limit,
                RuntimeProfile* profile, bool allow_padding = true)
            : Scanner(state, local_state, limit, profile), _allow_padding(allow_padding) {
        local_state->_projection_init_timer = ADD_TIMER(profile, "ProjectionInitTime");
        local_state->_projection_init_scanner_count =
                ADD_COUNTER(profile, "ProjectionInitScannerCount", TUnit::UNIT);
    }

    void add_block(Block block) { _blocks.push_back(std::move(block)); }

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
        return Status::OK();
    }

private:
    bool _allow_padding = true;
    std::list<Block> _blocks;
};

class ScannerLateArrivalRfTest : public RuntimeFilterTest {
public:
    void SetUp() override {
        RuntimeFilterTest::SetUp();
        // The runtime filter helper schedules a timer on the global queue when
        // it initialises, so the queue must exist before init() is called.
        ExecEnv::GetInstance()->_init_runtime_filter_timer_queue();
    }
};

namespace {

// The root is shared. Each scanner must open its own row counter in its FunctionContext.
class ScannerCloneExpr final : public VExpr {
public:
    using Scope = FunctionContext::FunctionStateScope;
    using Eval = std::function<uint8_t(int64_t, int)>;

    explicit ScannerCloneExpr(Eval eval)
            : VExpr(std::make_shared<DataTypeUInt8>(), false), _eval(std::move(eval)) {
        _node_type = TExprNodeType::FUNCTION_CALL;
    }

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

} // namespace

class ScannerRefreshTest : public ScannerLateArrivalRfTest {
protected:
    void SetUp() override {
        ScannerLateArrivalRfTest::SetUp();
        _state = _runtime_states[0].get();
        _slot._type = std::make_shared<DataTypeInt32>();
        _tuple.add_slot(&_slot);
        _tbl._slot_desc_map[0] = &_slot;
        _op._row_descriptor._tuple_desc_map.push_back(&_tuple);
        _op._runtime_filter_descs = {TRuntimeFilterDescBuilder()
                                             .add_planId_to_target_expr(0)
                                             .set_type(TRuntimeFilterType::IN)
                                             .build()};
        _scan = std::make_unique<MockScanLocalState>(_state, &_op);
        std::vector<std::shared_ptr<Dependency>> dependencies;
        ASSERT_TRUE(_scan->_helper.init(_state, true, 0, 0, dependencies, "").ok());
        _residual = std::make_shared<ScannerCloneExpr>([](int64_t key, int) { return key > 5; });
        auto ctx = VExprContext::create_shared(_residual);
        ASSERT_TRUE(ctx->prepare(_state, _op._row_descriptor).ok());
        ASSERT_TRUE(ctx->open(_state).ok());
        _scan->_conjuncts = {ctx};
        ASSERT_TRUE(_scan->_helper
                            .acquire_runtime_filter(_state, _scan->_conjuncts, _op._row_descriptor)
                            .ok());
    }

    void publish_filter() {
        std::shared_ptr<RuntimeFilterProducer> producer;
        ASSERT_TRUE(RuntimeFilterProducer::create(_query_ctx.get(), &_op._runtime_filter_descs[0],
                                                  &producer)
                            .ok());
        ASSERT_TRUE(producer->init(1).ok());
        auto keys = ColumnInt32::create();
        keys->insert_value(7);
        ASSERT_TRUE(producer->insert(std::move(keys), 0).ok());
        producer->set_wrapper_state_and_ready_to_publish(RuntimeFilterWrapper::State::READY);
        _scan->_helper._consumers[0]->signal(producer.get());
    }

    RuntimeState* _state = nullptr;
    SlotDescriptor _slot;
    TupleDescriptor _tuple;
    MockScanOperatorX _op;
    std::shared_ptr<ScannerCloneExpr> _residual;
    std::unique_ptr<MockScanLocalState> _scan;
};

TEST_F(ScannerRefreshTest, late_filter_can_arrive_during_initial_clone) {
    TestScanner scanner(_state, _scan.get(), -1, &_profile);
    ASSERT_TRUE(scanner.prepare().ok());

    VExprContextSPtrs snapshot;
    int applied = -1;
    Status clone_status;
    auto clone = [&] { clone_status = _scan->clone_conjunct_ctxs(snapshot, applied); };
    auto refresh = [&] {
        ASSERT_NO_FATAL_FAILURE(publish_filter());
        ASSERT_TRUE(scanner.try_append_late_arrival_runtime_filter().ok());
        EXPECT_EQ(scanner._applied_rf_num, 1);
        EXPECT_EQ(scanner._conjuncts.size(), 2);
    };
    ASSERT_NO_FATAL_FAILURE(with_paused_scanner_clone(*_residual, clone, refresh));
    ASSERT_TRUE(clone_status.ok()) << clone_status;
    EXPECT_EQ(applied, 0);
    ASSERT_EQ(snapshot.size(), 1);
    EXPECT_EQ(snapshot[0]->root(), _residual);
}

TEST_F(ScannerRefreshTest, failed_refresh_preserves_residual_until_retry) {
    TestScanner scanner(_state, _scan.get(), -1, &_profile);
    ASSERT_TRUE(scanner.prepare().ok());
    const auto original = scanner._conjuncts;
    ASSERT_EQ(original.size(), 1);

    ASSERT_NO_FATAL_FAILURE(publish_filter());
    _residual->on_clone = [fail = true]() mutable {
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

class ScannerProjectionInitTest : public testing::Test {
protected:
    void SetUp() override {
        auto type = std::make_shared<DataTypeUInt8>();
        _state._batch_size = 8;
        _op._row_descriptor = MockRowDescriptor({type}, &_pool);
        _op._output_row_descriptor =
                std::make_unique<MockRowDescriptor>(std::vector<DataTypePtr> {type}, &_pool);
        _op._output_tuple_desc = _op._output_row_descriptor->tuple_descriptors()[0];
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
        auto ctx = ScannerContext::create_shared(&_state, &_local, _op._output_tuple_desc,
                                                 _op._output_row_descriptor.get(), delegates, -1,
                                                 dependency, 1);
        ctx->_newly_create_free_blocks_num = _local._newly_create_free_blocks_num;
        auto task = ctx->_pull_next_scan_task(nullptr, 0);
        ASSERT_NE(task, nullptr);
        ctx->_num_scheduled_scanners = 1;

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
        EXPECT_TRUE(task->cached_blocks.empty());
        EXPECT_EQ(ctx->_num_scheduled_scanners, 0);
        ASSERT_EQ(ctx->_tasks_queue.size(), 1);
        EXPECT_EQ(ctx->_tasks_queue.front(), task);
        EXPECT_FALSE(ctx->_process_status.ok());
        EXPECT_EQ(_local._projection_init_scanner_count->value(), 0);
    }

    ObjectPool _pool;
    MockRuntimeState _state;
    MockScanOperatorX _op;
    RuntimeProfile _profile {"scanner"};
    MockScanLocalState _local {&_state, &_op};
};

TEST_F(ScannerProjectionInitTest, unscheduled_scanner_skips_all_contexts) {
    TestScanner pending(&_state, &_local, -1, &_profile);
    EXPECT_TRUE(pending._conjuncts.empty());
    EXPECT_TRUE(pending._projections.empty());
    EXPECT_TRUE(pending._intermediate_projections.empty());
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
    op._output_row_descriptor =
            std::make_unique<MockRowDescriptor>(std::vector<DataTypePtr> {type}, &pool);
    op._output_tuple_desc = op._output_row_descriptor->tuple_descriptors()[0];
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

TEST(ScannerProjectionTest, merges_padding_block_when_limit_eos_without_extra_flag) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 6;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    op->_output_row_descriptor =
            std::make_unique<MockRowDescriptor>(std::vector<DataTypePtr> {data_type}, &pool);
    op->_output_tuple_desc = op->_output_row_descriptor->tuple_descriptors()[0];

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

TEST(ScannerProjectionTest, projects_incompatible_blocks_before_reading_the_next_block) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 8;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    op->_output_row_descriptor =
            std::make_unique<MockRowDescriptor>(std::vector<DataTypePtr> {data_type}, &pool);
    op->_output_tuple_desc = op->_output_row_descriptor->tuple_descriptors()[0];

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

TEST(ScannerProjectionTest, publishes_shared_column_and_reuses_output_block) {
    ObjectPool pool;
    auto data_type = std::make_shared<DataTypeInt32>();
    auto row_descriptor = MockRowDescriptor({data_type}, &pool);

    MockRuntimeState state;
    state._batch_size = 4;

    auto op = std::make_shared<MockScanOperatorX>();
    op->_row_descriptor = row_descriptor;
    op->_output_row_descriptor =
            std::make_unique<MockRowDescriptor>(std::vector<DataTypePtr> {data_type}, &pool);
    op->_output_tuple_desc = op->_output_row_descriptor->tuple_descriptors()[0];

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

} // namespace doris
