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

#include "exec/operator/analytic_sink_operator.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <memory>
#include <numeric>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_dummy.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/cow.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_spatial.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/value/variant/variant_batch_builder.h"
#include "exec/operator/analytic_source_operator.h"
#include "exec/operator/repeat_operator.h"
#include "exec/operator/sort_source_operator.h"
#include "exec/spill/local_spill_data_dir.h"
#include "exec/spill/spill_data_dir.h"
#include "exec/spill/spill_file_manager.h"
#include "exprs/aggregate/aggregate_function_state_union.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_agg_fn_evaluator.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_literal_expr.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
namespace doris {

class MockAnalyticSinkOperator : public OperatorXBase {
public:
    Status get_block_after_projects(RuntimeState* state, Block* block, bool* eos) override {
        return Status::OK();
    }

    Status get_block_impl(RuntimeState* state, Block* block, bool* eos) override {
        return Status::OK();
    }
    Status setup_local_state(RuntimeState* state, LocalStateInfo& info) override {
        return Status::OK();
    }

    void set_mock_row_desc(std::unique_ptr<MockRowDescriptor> row_desc) {
        _mock_row_desc = std::move(row_desc);
        _row_descriptor = *_mock_row_desc;
    }

private:
    std::unique_ptr<MockRowDescriptor> _mock_row_desc;
};

namespace {

constexpr auto CANCEL_REASON = "analytic sink cancelled";

// Count actual key comparisons without adding test hooks or counters to the production hot path.
class AnalyticCompareCountingColumn final
        : public COWHelper<IColumnDummy, AnalyticCompareCountingColumn> {
private:
    friend class COWHelper<IColumnDummy, AnalyticCompareCountingColumn>;
    explicit AnalyticCompareCountingColumn(ColumnPtr values) : _values(std::move(values)) {
        s = _values->size();
    }
    ColumnPtr _values;

public:
    std::string get_name() const override { return "AnalyticCompareCounting"; }
    MutableColumnPtr clone_dummy(size_t rows) const override {
        return AnalyticCompareCountingColumn::create(_values->clone_resized(rows));
    }
    int compare_at(size_t lhs_row, size_t rhs_row, const IColumn& rhs,
                   int nan_direction_hint) const override {
        ++comparisons;
        return _values->compare_at(lhs_row, rhs_row,
                                   *assert_cast<const AnalyticCompareCountingColumn&>(rhs)._values,
                                   nan_direction_hint);
    }
    mutable size_t comparisons = 0;
};

void expect_cancelled(const Status& status) {
    EXPECT_TRUE(status.is<ErrorCode::CANCELLED>()) << status.to_string();
    EXPECT_NE(status.to_string().find(CANCEL_REASON), std::string::npos) << status.to_string();
}

class CancelAfterChecksRuntimeState : public MockRuntimeState {
public:
    void reset_cancel_after(int64_t check_count) {
        _check_count = 0;
        _cancel_after = check_count;
    }

    bool is_cancelled() const override {
        return _cancel_after >= 0 && ++_check_count > _cancel_after;
    }

    Status cancel_reason() const override { return Status::Cancelled(CANCEL_REASON); }

private:
    mutable int64_t _check_count = 0;
    int64_t _cancel_after = -1;
};

class ScopedSpillFileManager {
public:
    Status init() {
        auto spill_data_dir = std::make_unique<LocalSpillDataDir>("./ut_dir/analytic_spill_test",
                                                                  4 * 1024 * 1024);
        RETURN_IF_ERROR(
                io::global_local_filesystem()->create_directory(spill_data_dir->path(), false));
        std::unordered_map<std::string, std::unique_ptr<SpillDataDir>> data_map;
        data_map.emplace("test", std::move(spill_data_dir));
        ExecEnv::GetInstance()->_spill_file_mgr = new SpillFileManager(std::move(data_map));
        _initialized = true;
        return ExecEnv::GetInstance()->spill_file_mgr()->init();
    }

    ~ScopedSpillFileManager() {
        if (_initialized && ExecEnv::GetInstance()->spill_file_mgr()) {
            ExecEnv::GetInstance()->spill_file_mgr()->stop();
            SAFE_DELETE(ExecEnv::GetInstance()->_spill_file_mgr);
        }
    }

private:
    bool _initialized = false;
};

} // namespace

TEST(BoundaryPoseTest, RemoveUnusedRowsKeepsPhysicalCoordinatesNonNegative) {
    BoundaryPose pose {.start = 1, .end = 5};

    pose.remove_unused_rows(2);

    EXPECT_EQ(pose.start, 0);
    EXPECT_EQ(pose.end, 3);
}

struct AnalyticSinkOperatorTest : public ::testing::Test {
    void Initialize(int batch_size) {
        sink = std::make_unique<AnalyticSinkOperatorX>(&pool);
        source = std::make_unique<AnalyticSourceOperatorX>();
        state = std::make_shared<MockRuntimeState>();
        state->_batch_size = batch_size;
        std::cout << "AnalyticSinkOperatorTest::SetUp() batch_size: " << batch_size << std::endl;
        _child_op = std::make_unique<MockAnalyticSinkOperator>();
        for (int i = 0; i < batch_size; i++) {
            _data_vals.push_back(i);
        }
    }

    void create_operator(bool has_window, size_t agg_functions_size, std::string function_name,
                         DataTypes args_types, DataTypePtr result_type,
                         bool result_nullable = false) {
        sink->_agg_functions_size = agg_functions_size;
        sink->_has_window = has_window;
        if (agg_functions_size == 1) {
            create_agg_function(agg_functions_size, function_name, args_types, result_type,
                                result_nullable);
        }
        EXPECT_TRUE(sink->set_child(_child_op));
    }

    void create_window_type(bool has_window_start, bool has_window_end,
                            TAnalyticWindow temp_window) {
        sink->_window = temp_window;
        sink->_has_window_start = has_window_start;
        sink->_has_window_end = has_window_end;
    }

    void create_agg_function(size_t agg_functions_size, std::string function_name,
                             DataTypes args_types, DataTypePtr result_type, bool result_nullable) {
        sink->_agg_functions.resize(agg_functions_size);
        sink->_num_agg_input.resize(agg_functions_size);
        sink->_offsets_of_aggregate_states.resize(agg_functions_size);
        sink->_change_to_nullable_flags.resize(agg_functions_size);
        sink->_agg_functions[0] =
                create_agg_fn(pool, function_name, args_types, result_type, result_nullable, true);
        sink->_num_agg_input[0] = 1;
        sink->_offsets_of_aggregate_states[0] = 0;
        sink->_total_size_of_aggregate_states = 100;
    }

    void create_local_state() {
        shared_state = sink->create_shared_state();
        {
            sink_local_state_uptr = AnalyticSinkLocalState ::create_unique(sink.get(), state.get());
            sink_local_state = sink_local_state_uptr.get();
            LocalSinkStateInfo info {.task_idx = 0,
                                     .parent_profile = &profile,
                                     .sender_id = 0,
                                     .shared_state = shared_state.get(),
                                     .shared_state_map = {},
                                     .tsink = TDataSink {}};
            sink_local_state_uptr->_fn_place_ptr = buffer;
            sink_local_state_uptr->_agg_input_columns.resize(1);
            sink_local_state_uptr->_agg_input_columns[0].resize(1);
            EXPECT_TRUE(sink_local_state_uptr->init(state.get(), info).ok());
            state->emplace_sink_local_state(0, std::move(sink_local_state_uptr));
        }

        {
            source_local_state_uptr = AnalyticLocalState::create_unique(state.get(), source.get());
            source_local_state = source_local_state_uptr.get();
            LocalStateInfo info {.parent_profile = &profile,
                                 .scan_ranges = {},
                                 .shared_state = shared_state.get(),
                                 .shared_state_map = {},
                                 .task_idx = 0};

            EXPECT_TRUE(source_local_state_uptr->init(state.get(), info).ok());
            state->resize_op_id_to_local_state(-100);
            state->emplace_local_state(source->operator_id(), std::move(source_local_state_uptr));
        }

        { EXPECT_TRUE(sink_local_state->open(state.get()).ok()); }

        { EXPECT_TRUE(source_local_state->open(state.get()).ok()); }
    }

    bool is_block(std::vector<Dependency*> deps) {
        for (auto* dep : deps) {
            if (!dep->ready()) {
                return true;
            }
        }
        return false;
    }

    bool is_ready(std::vector<Dependency*> deps) {
        for (auto* dep : deps) {
            if (!dep->ready()) {
                return false;
            }
        }
        return true;
    }

    RuntimeProfile profile {"test"};
    // Destroy fixture-owned batches and files before their SpillDataDir.
    ScopedSpillFileManager spill_file_manager;
    std::unique_ptr<AnalyticSinkOperatorX> sink;
    std::unique_ptr<AnalyticSourceOperatorX> source;

    std::unique_ptr<AnalyticSinkLocalState> sink_local_state_uptr;
    AnalyticSinkLocalState* sink_local_state;
    std::unique_ptr<AnalyticLocalState> source_local_state_uptr;
    AnalyticLocalState* source_local_state;

    std::shared_ptr<MockRuntimeState> state;
    std::shared_ptr<MockAnalyticSinkOperator> _child_op;
    std::shared_ptr<BasicSharedState> shared_state;

    ObjectPool pool;
    char buffer[100];
    void check_cume_dist_peer_groups_inside_batch(bool force_spill);
    void prepare_ntile_spill(const std::vector<int64_t>& bucket_counts, bool force_spill);
    void check_ntile_bucket_counts_across_batches(bool force_spill);
    void prepare_spilled_full_partition_sum();
    void prepare_cume_dist_without_partition();
    void prepare_collect_set_window(bool range);

    std::vector<int64_t> _data_vals;
};

class SpatialWindowTest
        : public AnalyticSinkOperatorTest,
          public ::testing::WithParamInterface<std::tuple<PrimitiveType, bool, const char*>> {
public:
    void configure() {
        Initialize(1);
        const auto [primitive, nullable, function] = GetParam();
        const auto spatial = std::make_shared<DataTypeSpatial>(primitive);
        type = nullable ? make_nullable(spatial) : spatial;
        create_operator(true, 1, function, {type}, type, nullable);
        sink->_agg_expr_ctxs = {MockSlotRef::create_mock_contexts(0, type)};
        sink->_order_by_eq_expr_ctxs =
                MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
        TAnalyticWindow window;
        window.type = TAnalyticWindowType::ROWS;
        TAnalyticWindowBoundary start;
        start.type = TAnalyticWindowBoundaryType::PRECEDING;
        start.__set_rows_offset_value(1);
        window.__set_window_start(start);
        TAnalyticWindowBoundary end;
        end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
        window.__set_window_end(end);
        create_window_type(true, true, window);
        create_local_state();
    }

    static std::string payload(size_t row) {
        std::string wkb(
                "\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@",
                21);
        const auto x = std::bit_cast<uint64_t>(1.0 + static_cast<double>(row) / 1024);
        for (size_t byte = 0; byte < sizeof(double); ++byte) {
            wkb[5 + byte] = static_cast<char>((x >> (8 * byte)) & 0xff);
        }
        return wkb;
    }

    void consume(size_t row, bool eos) {
        auto column = type->create_column();
        if (std::get<1>(GetParam()) && row % 7 == 0) {
            column->insert_default();
        } else {
            const auto wkb = payload(row);
            column->insert_data(wkb.data(), wkb.size());
        }
        Block input {
                {std::move(column), type, "shape"},
                ColumnHelper::create_column_with_name<DataTypeInt64>({static_cast<int64_t>(row)})};
        ASSERT_TRUE(sink->sink(state.get(), &input, eos).ok());
    }

    void verify_output(const Block& result) {
        ASSERT_EQ(result.columns(), 3);
        const auto& values = *result.get_by_position(2).column;
        for (size_t row = 0; row < result.rows(); ++row, ++seen) {
            const size_t selected =
                    std::string(std::get<2>(GetParam())) == "first_value" && seen > 0 ? seen - 1
                                                                                      : seen;
            const bool is_null = std::get<1>(GetParam()) && selected % 7 == 0;
            EXPECT_EQ(values.is_null_at(row), is_null) << seen;
            if (!is_null) {
                EXPECT_EQ(values.get_data_at(row).to_string(), payload(selected)) << seen;
            }
        }
    }

    bool has_buffered_output() {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        return !sink_local_state->_shared_state->blocks_buffer.empty();
    }

    void drain() {
        while (has_buffered_output()) {
            Block result;
            bool eos = false;
            ASSERT_TRUE(source->get_block(state.get(), &result, &eos).ok());
            verify_output(result);
        }
    }

    DataTypePtr type;
    size_t seen = 0;
};

TEST_P(SpatialWindowTest, FirstAndLastValuesSurviveRowTrimming) {
    configure();
    // The second NULL is at row 7. first_value returns it at row 8 and a non-NULL at row 9.
    constexpr size_t row_count = 10;
    for (size_t row = 0; row < row_count; ++row) {
        consume(row, row + 1 == row_count);
        drain();
    }
    EXPECT_EQ(seen, row_count);
    EXPECT_GT(sink_local_state->_have_removed_rows, 0);
    EXPECT_GT(sink_local_state->_removed_block_index, 1);
    EXPECT_TRUE(sink_local_state->close(state.get(), Status::OK()).ok());
    EXPECT_TRUE(source_local_state->close(state.get()).ok());
}

INSTANTIATE_TEST_SUITE_P(SpatialKinds, SpatialWindowTest,
                         ::testing::Combine(::testing::Values(TYPE_GEOMETRY, TYPE_GEOGRAPHY),
                                            ::testing::Bool(),
                                            ::testing::Values("first_value", "last_value")));

TEST_F(AnalyticSinkOperatorTest, SinkReturnsCancelBeforeOutputBlock) {
    Initialize(10);
    create_operator(false, 0, "", {}, nullptr);
    create_local_state();

    state->cancel(Status::Cancelled(CANCEL_REASON));
    Block block = ColumnHelper::create_block<DataTypeInt64>({2, 3, 1});
    expect_cancelled(sink->sink(state.get(), &block, true));
}

TEST_F(AnalyticSinkOperatorTest, SinkStopsBeforeNextBufferedBlockWhenCancelled) {
    const int batch_size = 2;
    Initialize(batch_size);
    auto cancel_state = std::make_shared<CancelAfterChecksRuntimeState>();
    cancel_state->_batch_size = batch_size;
    state = cancel_state;
    create_operator(false, 0, "", {}, nullptr);
    create_local_state();

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({0, 1});
        auto status = sink->sink(state.get(), &block, false);
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    cancel_state->reset_cancel_after(1);
    Block block = ColumnHelper::create_block<DataTypeInt64>({2, 3});
    expect_cancelled(sink->sink(state.get(), &block, true));
}

TEST_F(AnalyticSinkOperatorTest, withoutAggFunction) {
    Initialize(10);
    create_operator(false, 0, "", {}, nullptr);
    create_local_state();
    // test without agg function and no window: _get_next_for_partition
    // do nothing only input and output block
    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({2, 3, 1});
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_EQ(block.rows(), 3);
        std::cout << "source get block: \n" << block.dump_data() << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>({2, 3, 1})));

        Block block2 = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos2 = false;
        auto st2 = source->get_block(state.get(), &block2, &eos2);
        EXPECT_TRUE(st2.ok()) << st2.msg();
        EXPECT_TRUE(eos2);
        EXPECT_EQ(block2.rows(), 0);
    }
    std::cout << "######### withoutAggFunction test end #########" << std::endl;
}

TEST_F(AnalyticSinkOperatorTest, AggFunction) {
    Initialize(10);
    create_operator(false, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    create_local_state();
    // test with sum agg function and no window: _get_next_for_partition
    // do sum of _data_vals, return all sum is 45
    {
        Block block = ColumnHelper::create_block<DataTypeInt64>(_data_vals);
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        std::cout << "source get block: \n" << block.dump_data() << std::endl;
        std::vector<int64_t> expect_vals(10, 45);
        EXPECT_EQ(block.rows(), expect_vals.size());
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>(_data_vals, expect_vals)));

        Block block2 = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos2 = false;
        auto st2 = source->get_block(state.get(), &block2, &eos2);
        EXPECT_TRUE(st2.ok()) << st2.msg();
        EXPECT_TRUE(eos2);
        EXPECT_EQ(block2.rows(), 0);
    }
    std::cout << "######### AggFunction with sum test end #########" << std::endl;
}

TEST_F(AnalyticSinkOperatorTest, SpillEligibilityKeepsStreamingAggregateOnExistingPath) {
    Initialize(1);
    state->_query_options.__set_enable_spill(true);
    create_operator(true, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    TAnalyticWindow window;
    window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    window.__set_window_end(window_end);
    create_window_type(false, true, window);

    sink->_prepare_spill(state.get());

    EXPECT_FALSE(sink->_enable_spill_analytic);
    EXPECT_FALSE(sink->_spillable);
    EXPECT_EQ(sink->_window_spill_unsupported_reason, "Streaming");
}

TEST_F(AnalyticSinkOperatorTest, SpillEligibilityAllowsNtileFunction) {
    Initialize(1);
    state->_query_options.__set_enable_spill(true);
    create_operator(true, 1, "ntile", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    TAnalyticWindow window;
    window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    window.__set_window_end(window_end);
    create_window_type(false, true, window);

    sink->_prepare_spill(state.get());

    EXPECT_TRUE(sink->_enable_spill_analytic);
    EXPECT_TRUE(sink->_spillable);
    ASSERT_EQ(sink->_window_spill_strategies.size(), 1);
    EXPECT_EQ(sink->_window_spill_strategies[0], WindowSpillStrategy::NTILE);
}

TEST_F(AnalyticSinkOperatorTest, SpillEligibilityTreatsRangeToCurrentRowWithoutOrderAsFullFrame) {
    Initialize(1);
    state->_query_options.__set_enable_spill(true);
    create_operator(true, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    // `sum(v) OVER (PARTITION BY k)` reaches BE as RANGE UNBOUNDED PRECEDING .. CURRENT ROW
    // without ORDER BY expressions.
    TAnalyticWindow window;
    window.type = TAnalyticWindowType::RANGE;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    window.__set_window_end(window_end);
    create_window_type(false, true, window);
    sink->_has_range_window = true;

    sink->_prepare_spill(state.get());

    EXPECT_TRUE(sink->_enable_spill_analytic);
    ASSERT_EQ(sink->_window_spill_strategies.size(), 1);
    EXPECT_EQ(sink->_window_spill_strategies[0], WindowSpillStrategy::PARTITION_REDUCE);
}

TEST_F(AnalyticSinkOperatorTest, SpillEligibilityKeepsRangeToCurrentRowWithOrderStreaming) {
    Initialize(1);
    state->_query_options.__set_enable_spill(true);
    create_operator(true, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    TAnalyticWindow window;
    window.type = TAnalyticWindowType::RANGE;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    window.__set_window_end(window_end);
    create_window_type(false, true, window);
    sink->_has_range_window = true;
    sink->_order_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());

    sink->_prepare_spill(state.get());

    EXPECT_FALSE(sink->_enable_spill_analytic);
    EXPECT_EQ(sink->_window_spill_unsupported_reason, "Streaming");
}

TEST_F(AnalyticSinkOperatorTest, SpillEligibilityPreservesLegacyNullablePartitionReduction) {
    // Eligibility needs no input rows. A nullable full-partition aggregate at version 19
    // uses the String codec, but still has the same spill strategy as its V2 function.
    auto type = make_nullable(std::make_shared<DataTypeFloat64>());
    for (const auto* name : {"sum", "avg", "min", "max"}) {
        SCOPED_TRACE(name);
        Initialize(1);
        state->_query_options.__set_enable_spill(true);
        create_operator(false, 1, name, {type}, type);
        auto& function = sink->_agg_functions[0]->_function;
        function->set_version(19);
        function = make_nullable_wire_compatible_function(std::move(function), 19, false);
        ASSERT_EQ(function->get_serialized_type()->get_primitive_type(), TYPE_STRING);

        sink->_prepare_spill(state.get());

        EXPECT_TRUE(sink->_enable_spill_analytic);
        EXPECT_TRUE(sink->_spillable);
        ASSERT_EQ(sink->_window_spill_strategies.size(), 1);
        EXPECT_EQ(sink->_window_spill_strategies[0], WindowSpillStrategy::PARTITION_REDUCE);
        EXPECT_EQ(sink->_window_spill_peer_functions[0], WindowSpillPeerFunction::NONE);
    }
}

TEST_F(AnalyticSinkOperatorTest, SpillPathFullPartitionSumInMemory) {
    Initialize(10);
    create_operator(false, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PARTITION_REDUCE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();

    Block input = ColumnHelper::create_block<DataTypeInt64>(_data_vals);
    auto status = sink->sink(state.get(), &input, true);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(input.empty());

    Block output = ColumnHelper::create_block<DataTypeInt64>({});
    bool eos = false;
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_FALSE(eos);
    EXPECT_TRUE(ColumnHelper::block_equal(
            output,
            ColumnHelper::create_block<DataTypeInt64>(_data_vals, std::vector<int64_t>(10, 45))))
            << output.dump_data();

    output.clear();
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(eos);
    EXPECT_TRUE(output.empty());
}

TEST_F(AnalyticSinkOperatorTest, SpillSchedulingBeforeFirstWrite) {
    Initialize(10);
    // Scheduler submission can precede local-state open(), where _spill_enabled is set.
    sink->_enable_spill_analytic = true;
    EXPECT_TRUE(sink->is_blockable(state.get()));
    prepare_spilled_full_partition_sum();

    // Even an ordinary first input can cross the proactive limit or flush a peer sidecar.
    // Waiting for is_spilled() would dispatch that synchronous write to the simple pool.
    ASSERT_EQ(sink_local_state->_batch_store, nullptr);
    EXPECT_TRUE(sink->is_blockable(state.get()));
    state->_query_options.__set_enable_force_spill(true);
    EXPECT_TRUE(sink->is_blockable(state.get()));

    sink_local_state->_spill_enabled = false;
    EXPECT_TRUE(sink->is_blockable(state.get()));
    sink->_enable_spill_analytic = false;
    EXPECT_FALSE(sink->is_blockable(state.get()));
}

TEST_F(AnalyticSinkOperatorTest, SpillSchedulingReplayUsesOwnSharedState) {
    Initialize(10);
    prepare_spilled_full_partition_sum();

    // The fixture puts source and sink in one RuntimeState. Disable only its sink's spill
    // flag to model replay feeding an ordinary sink; the source's shared flag stays enabled.
    sink_local_state->_spill_enabled = false;
    sink->_enable_spill_analytic = false;
    EXPECT_FALSE(sink->is_blockable(state.get()));
    {
        LockGuard lock(source_local_state->_shared_state->buffer_mutex);
        EXPECT_TRUE(source_local_state->_shared_state->spill_batches.empty());
    }
    EXPECT_TRUE(source->is_blockable(state.get()));

    source_local_state->_shared_state->spill_enabled.store(false);
    EXPECT_FALSE(source->is_blockable(state.get()));
    // Unsupported/streaming windows must still preserve blocking expression classification.
    source->_blockable = true;
    EXPECT_TRUE(source->is_blockable(state.get()));
}

TEST_F(AnalyticSinkOperatorTest, SpillAdmissionDefersBatchPublishedAfterEmptySnapshot) {
    Initialize(10);
    prepare_spilled_full_partition_sum();

    // Admission observes an empty queue, then the sink publishes before get_block runs.
    EXPECT_EQ(source->get_reserve_mem_size(state.get()),
              state->minimum_operator_memory_required_bytes());
    Block input = ColumnHelper::create_block<DataTypeInt64>(_data_vals);
    auto status = sink->sink(state.get(), &input, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    Block output;
    bool eos = false;
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_FALSE(eos);
    EXPECT_TRUE(output.empty());
    EXPECT_GT(source->get_reserve_mem_size(state.get()),
              state->minimum_operator_memory_required_bytes());
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(output.rows(), 10);
}

TEST_F(AnalyticSinkOperatorTest, SpillAdmissionIncludesFirstInMemoryResultColumns) {
    Initialize(65535);
    prepare_spilled_full_partition_sum();
    auto batch = std::make_shared<AnalyticSpillBatch>();
    batch->rows = state->batch_size();
    batch->blocks.push_back(ColumnHelper::create_block<DataTypeInt64>(_data_vals));
    batch->result_types.assign(32, std::make_shared<DataTypeInt64>());
    batch->partition_results.resize(32);
    batch->change_to_nullable_flags.assign(32, false);
    {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        sink_local_state->_shared_state->spill_batches.push(batch);
    }
    // Result columns reserve padded, power-of-two storage before filling any rows.
    auto result = ColumnInt64::create();
    result->reserve(state->batch_size());
    EXPECT_EQ(source->get_reserve_mem_size(state.get()),
              state->minimum_operator_memory_required_bytes() + 32 * result->allocated_bytes());
}

TEST_F(AnalyticSinkOperatorTest, SpillAdmissionIncludesFirstAndNextInMemoryCuts) {
    Initialize(1024);
    prepare_spilled_full_partition_sum();
    auto batch = std::make_shared<AnalyticSpillBatch>();
    batch->rows = 4096;
    batch->partition_ends = {4096};
    const std::vector<std::string> values(2048, std::string(8 * 1024, 'x'));
    batch->blocks.push_back(ColumnHelper::create_block<DataTypeString>(values));
    batch->blocks.push_back(ColumnHelper::create_block<DataTypeString>(values));
    {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        sink_local_state->_shared_state->spill_batches.push(batch);
    }
    const auto first_cut = source->get_reserve_mem_size(state.get());
    EXPECT_GT(first_cut, state->minimum_operator_memory_required_bytes() + 8 * 1024 * 1024);

    Block output;
    bool eos = false;
    auto status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(output.rows(), 1024);
    output.clear();
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(output.rows(), 1024);
    EXPECT_EQ(source_local_state->_replay_block_position, 2048);
    EXPECT_EQ(source->get_reserve_mem_size(state.get()), first_cut);
}

TEST_F(AnalyticSinkOperatorTest, SpillAdmissionCountsNullableFixedWidthCutStorage) {
    Initialize(65535);
    prepare_spilled_full_partition_sum();
    constexpr size_t block_rows = 65536;
    constexpr size_t columns = 32;
    const auto nullable_type = make_nullable(std::make_shared<DataTypeInt64>());
    const std::vector<int64_t> values(block_rows, 7);

    for (bool mixed_nulls : {false, true}) {
        std::vector<UInt8> null_map(block_rows, 1);
        if (mixed_nulls) {
            for (size_t row = 0; row < block_rows; row += 2) {
                null_map[row] = 0;
            }
        }
        const auto column = ColumnHelper::create_nullable_column<DataTypeInt64>(values, null_map);
        Block block;
        for (size_t i = 0; i < columns; ++i) {
            block.insert({column, nullable_type, "nullable_input"});
        }
        auto batch = std::make_shared<AnalyticSpillBatch>();
        batch->rows = block_rows;
        batch->blocks.push_back(std::move(block));
        source_local_state->_current_batch = batch;

        for (size_t rows : {1, 15, 16, 17, 31, 32, 33, 4095, 4096, 4097, 65535}) {
            state->_batch_size = static_cast<int>(rows);
            const size_t budget = source_local_state->_next_output_reserve_bytes(state.get());
            size_t cut_bytes = 0;
            for (const auto& input : batch->blocks.front()) {
                cut_bytes += input.column->cut(0, rows)->allocated_bytes();
            }
            EXPECT_GE(budget, cut_bytes) << "rows=" << rows << ", mixed_nulls=" << mixed_nulls;
        }
    }

    // A constant NULL remains one stored value after cut, not 65,535 nested Int64 values.
    auto null_column = nullable_type->create_column();
    null_column->insert_default();
    ColumnPtr const_column = ColumnConst::create(std::move(null_column), block_rows);
    Block const_block;
    const_block.insert({const_column, nullable_type, "constant_null"});
    auto batch = std::make_shared<AnalyticSpillBatch>();
    batch->rows = block_rows;
    batch->blocks.push_back(std::move(const_block));
    source_local_state->_current_batch = batch;
    const size_t budget = source_local_state->_next_output_reserve_bytes(state.get());
    EXPECT_EQ(budget, 2 * static_cast<size_t>(state->batch_size()));
    EXPECT_GE(budget, const_column->cut(0, state->batch_size())->allocated_bytes());
}

TEST_F(AnalyticSinkOperatorTest, SpillNtileKeepsConstantArgumentsCompact) {
    Initialize(65535);
    auto local_state = AnalyticSinkLocalState::create_unique(sink.get(), state.get());
    local_state->_agg_functions_size = 32;
    local_state->_spill_strategies.assign(32, WindowSpillStrategy::NTILE);
    local_state->_agg_expr_ctxs.resize(32);
    for (size_t i = 0; i < 32; ++i) {
        local_state->_agg_expr_ctxs[i].push_back(
                MockLiteral::create_const<DataTypeInt64>(2147483648LL + i, 65535));
    }
    Block input = ColumnHelper::create_block<DataTypeInt64>(_data_vals);
    std::vector<std::vector<ColumnPtr>> agg_columns;
    std::vector<ColumnPtr> partition_columns;
    std::vector<ColumnPtr> order_columns;
    auto status = local_state->_materialize_spill_columns(&input, &agg_columns, &partition_columns,
                                                          &order_columns);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(local_state->_spill_ntile_bucket_counts.size(), 32);
    for (size_t i = 0; i < 32; ++i) {
        EXPECT_TRUE(agg_columns[i].empty());
        EXPECT_EQ(local_state->_spill_ntile_bucket_counts[i], 2147483648LL + i);
    }
    EXPECT_EQ(local_state->_spill_ntile_bucket_counts.size() * sizeof(int64_t), 256);
    EXPECT_EQ(input.columns(), 1);
}

TEST_F(AnalyticSinkOperatorTest, SpillPathFullPartitionSumFromDisk) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(10);
    state->_query_options.__set_enable_force_spill(true);
    create_operator(false, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PARTITION_REDUCE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();

    Block first = ColumnHelper::create_block<DataTypeInt64>({0, 1, 2, 3, 4});
    auto status = sink->sink(state.get(), &first, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    Block second = ColumnHelper::create_block<DataTypeInt64>({5, 6, 7, 8, 9});
    status = sink->sink(state.get(), &second, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    Block output = ColumnHelper::create_block<DataTypeInt64>({});
    bool eos = false;
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_FALSE(eos);
    EXPECT_TRUE(ColumnHelper::block_equal(
            output, ColumnHelper::create_block<DataTypeInt64>({0, 1, 2, 3, 4},
                                                              std::vector<int64_t>(5, 45))))
            << output.dump_data();

    output.clear();
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_FALSE(eos);
    EXPECT_TRUE(ColumnHelper::block_equal(
            output, ColumnHelper::create_block<DataTypeInt64>({5, 6, 7, 8, 9},
                                                              std::vector<int64_t>(5, 45))))
            << output.dump_data();

    output.clear();
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(eos);
}

TEST_F(AnalyticSinkOperatorTest, SpillPathNtileUsesSealedPartitionCardinality) {
    const std::vector<int64_t> bucket_arguments(10, 3);
    Initialize(bucket_arguments.size());
    create_operator(true, 1, "ntile", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::NTILE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();

    Block input = ColumnHelper::create_block<DataTypeInt64>(bucket_arguments);
    auto status = sink->sink(state.get(), &input, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    Block output = ColumnHelper::create_block<DataTypeInt64>({});
    bool eos = false;
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const std::vector<int64_t> expected {1, 1, 1, 1, 2, 2, 2, 3, 3, 3};
    EXPECT_TRUE(ColumnHelper::block_equal(
            output, ColumnHelper::create_block<DataTypeInt64>(bucket_arguments, expected)))
            << output.dump_data();
}

TEST_F(AnalyticSinkOperatorTest, SpillPathSplitsPartitionAcrossInputBlocks) {
    Initialize(3);
    create_operator(false, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PARTITION_REDUCE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();

    Block first = ColumnHelper::create_block<DataTypeInt64>({1, 1}, {1, 2});
    auto status = sink->sink(state.get(), &first, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    Block second = ColumnHelper::create_block<DataTypeInt64>({2, 2, 2}, {10, 20, 30});
    status = sink->sink(state.get(), &second, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    auto check_partition = [&](const std::vector<int64_t>& keys, const std::vector<int64_t>& values,
                               int64_t sum) {
        Block output = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto get_status = source->get_block(state.get(), &output, &eos);
        ASSERT_TRUE(get_status.ok()) << get_status.to_string();
        EXPECT_FALSE(eos);
        auto expected = ColumnHelper::create_block<DataTypeInt64>(keys, values);
        expected.insert(
                {ColumnHelper::create_column<DataTypeInt64>(std::vector<int64_t>(keys.size(), sum)),
                 std::make_shared<DataTypeInt64>(), "sum"});
        EXPECT_TRUE(ColumnHelper::block_equal(output, expected)) << output.dump_data();
    };
    check_partition({1, 1}, {1, 2}, 3);
    check_partition({2, 2, 2}, {10, 20, 30}, 60);
}

TEST_F(AnalyticSinkOperatorTest, SpillPathCumeDistUsesPeerGroupEnds) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(3);
    state->_query_options.__set_enable_force_spill(true);
    create_operator(true, 1, "cume_dist", {}, std::make_shared<DataTypeFloat64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_order_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PEER_GROUP};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::CUME_DIST};
    create_local_state();

    Block first = ColumnHelper::create_block<DataTypeInt64>({1, 1, 2});
    auto status = sink->sink(state.get(), &first, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    Block second = ColumnHelper::create_block<DataTypeInt64>({2, 4});
    status = sink->sink(state.get(), &second, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    auto check_block = [&](const std::vector<int64_t>& order_values,
                           const std::vector<double>& expected) {
        Block output = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto get_status = source->get_block(state.get(), &output, &eos);
        ASSERT_TRUE(get_status.ok()) << get_status.to_string();
        auto expected_block = ColumnHelper::create_block<DataTypeInt64>(order_values);
        expected_block.insert({ColumnHelper::create_column<DataTypeFloat64>(expected),
                               std::make_shared<DataTypeFloat64>(), "cume_dist"});
        EXPECT_TRUE(ColumnHelper::block_equal(output, expected_block)) << output.dump_data();
    };
    check_block({1, 1, 2}, {0.4, 0.4, 0.8});
    check_block({2, 4}, {0.8, 1.0});

    Block output = ColumnHelper::create_block<DataTypeInt64>({});
    bool eos = false;
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(eos);
}

TEST_F(AnalyticSinkOperatorTest, SpillPathPercentRankUsesPeerGroupStarts) {
    Initialize(5);
    create_operator(true, 1, "percent_rank", {}, std::make_shared<DataTypeFloat64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_order_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PEER_GROUP};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::PERCENT_RANK};
    create_local_state();

    Block input = ColumnHelper::create_block<DataTypeInt64>({1, 1, 2, 2, 4});
    auto status = sink->sink(state.get(), &input, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    Block output = ColumnHelper::create_block<DataTypeInt64>({});
    bool eos = false;
    status = source->get_block(state.get(), &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    auto expected = ColumnHelper::create_block<DataTypeInt64>({1, 1, 2, 2, 4});
    expected.insert({ColumnHelper::create_column<DataTypeFloat64>({0.0, 0.0, 0.5, 0.5, 1.0}),
                     std::make_shared<DataTypeFloat64>(), "percent_rank"});
    EXPECT_TRUE(ColumnHelper::block_equal(output, expected)) << output.dump_data();
}

TEST_F(AnalyticSinkOperatorTest, SpillBoundarySearchSkipsLargeStringGroups) {
    Initialize(1);
    create_operator(false, 0, "", {}, nullptr);
    create_local_state();
    constexpr size_t rows = 65536;
    constexpr size_t group_boundary = 60000;
    const std::string prefix(256, 'x');
    std::vector<std::string> values(rows, prefix + "b");
    std::fill_n(values.begin(), group_boundary, prefix + "a");
    auto counting = AnalyticCompareCountingColumn::create(
            ColumnHelper::create_column<DataTypeString>(values));
    auto* counter = counting.get();
    const std::vector<ColumnPtr> columns {std::move(counting)};
    PartitionStatistics statistics;
    size_t boundary = 0;
    ASSERT_TRUE(sink_local_state
                        ->_find_spill_boundary(state.get(), columns, 0, rows, statistics, &boundary)
                        .ok());
    EXPECT_EQ(boundary, group_boundary);
    EXPECT_LE(counter->comparisons, 20);

    counter->comparisons = 0;
    ASSERT_TRUE(sink_local_state
                        ->_find_spill_boundary(state.get(), columns, group_boundary, rows,
                                               statistics, &boundary)
                        .ok());
    EXPECT_EQ(boundary, rows);
    EXPECT_EQ(counter->comparisons, 1);
}

TEST_F(AnalyticSinkOperatorTest, SpillBoundarySearchAdaptsToSingletonGroups) {
    Initialize(1);
    create_operator(false, 0, "", {}, nullptr);
    create_local_state();
    constexpr size_t rows = 4096;
    std::vector<int64_t> values(rows);
    std::iota(values.begin(), values.end(), 0);
    auto counting = AnalyticCompareCountingColumn::create(
            ColumnHelper::create_column<DataTypeInt64>(values));
    auto* counter = counting.get();
    const std::vector<ColumnPtr> columns {std::move(counting)};
    PartitionStatistics statistics;
    for (size_t row = 0; row < rows; ++row) {
        size_t boundary = rows;
        ASSERT_TRUE(sink_local_state
                            ->_find_spill_boundary(state.get(), columns, row, rows, statistics,
                                                   &boundary)
                            .ok());
        ASSERT_EQ(boundary, row + 1);
        statistics.update(boundary - row);
        EXPECT_EQ(statistics.is_high_cardinality(), row >= 16);
    }
    // The initial binary searches are bounded; the remaining singleton groups cost one each.
    EXPECT_LT(counter->comparisons, rows * 2);

    counter->comparisons = 0;
    std::vector<size_t> partition_starts;
    ASSERT_TRUE(
            sink_local_state
                    ->_find_spill_partition_starts(state.get(), columns, rows, &partition_starts)
                    .ok());
    ASSERT_EQ(partition_starts.size(), rows - 1);
    EXPECT_TRUE(sink_local_state->_partition_column_statistics.is_high_cardinality());
    EXPECT_LT(counter->comparisons, rows * 2);
}

TEST_F(AnalyticSinkOperatorTest, SpillBoundarySearchHandlesCompositeNullableDescendingKeys) {
    Initialize(1);
    create_operator(false, 0, "", {}, nullptr);
    create_local_state();
    const std::string prefix(256, 'x');
    const std::vector<ColumnPtr> columns {
            ColumnHelper::create_nullable_column<DataTypeString>(
                    {"ignored1", "ignored2", "ignored3", prefix + "z", prefix + "z", prefix + "z",
                     prefix + "a", prefix + "a"},
                    {1, 1, 1, 0, 0, 0, 0, 0}),
            ColumnHelper::create_column<DataTypeInt64>({1, 1, 2, 1, 1, 2, 1, 1})};
    for (bool high_cardinality : {false, true}) {
        PartitionStatistics statistics;
        if (high_cardinality) {
            for (int i = 0; i < 17; ++i) {
                statistics.update(1);
            }
        }
        // Exercise nonzero starts, singleton ranges, and boundaries exactly at the range end.
        for (size_t start = 0; start < 8; ++start) {
            for (size_t end = start + 1; end <= 8; ++end) {
                size_t expected = start + 1;
                while (expected < end &&
                       sink_local_state->_keys_equal(columns, start, columns, expected)) {
                    ++expected;
                }
                size_t boundary = 0;
                ASSERT_TRUE(sink_local_state
                                    ->_find_spill_boundary(state.get(), columns, start, end,
                                                           statistics, &boundary)
                                    .ok());
                EXPECT_EQ(boundary, expected)
                        << "range: " << start << ", " << end << ", linear: " << high_cardinality;
            }
        }
    }
}

TEST_F(AnalyticSinkOperatorTest, SpillBoundarySearchCancelsInsideLinearRun) {
    Initialize(1);
    create_operator(false, 0, "", {}, nullptr);
    create_local_state();
    const std::vector<ColumnPtr> columns {
            ColumnHelper::create_column<DataTypeInt64>(std::vector<int64_t>(20000, 1))};
    PartitionStatistics statistics;
    for (int i = 0; i < 17; ++i) {
        statistics.update(1);
    }
    CancelAfterChecksRuntimeState cancelled_state;
    cancelled_state.reset_cancel_after(0);
    size_t boundary = 0;
    expect_cancelled(sink_local_state->_find_spill_boundary(
            &cancelled_state, columns, 0, columns[0]->size(), statistics, &boundary));
}

TEST_F(AnalyticSinkOperatorTest, SpillPathPeerStatisticsCountCompleteGroupsAcrossBlocks) {
    Initialize(8);
    prepare_cume_dist_without_partition();
    for (int i = 0; i < 20; ++i) {
        Block input = ColumnHelper::create_block<DataTypeInt64>({7});
        ASSERT_TRUE(sink->sink(state.get(), &input, false).ok());
        EXPECT_EQ(sink_local_state->_order_by_column_statistics._count, 0);
    }
    Block input = ColumnHelper::create_block<DataTypeInt64>({7, 8});
    ASSERT_TRUE(sink->sink(state.get(), &input, true).ok());
    EXPECT_EQ(sink_local_state->_order_by_column_statistics._count, 1);
    EXPECT_EQ(sink_local_state->_order_by_column_statistics._average_size, 21);
    LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
    const auto& batch = sink_local_state->_shared_state->spill_batches.front();
    ASSERT_EQ(batch->peer_group_ends.size(), 2);
    EXPECT_EQ(batch->peer_group_ends[0], 21);
    EXPECT_EQ(batch->peer_group_ends[1], 22);
}

TEST_F(AnalyticSinkOperatorTest, SpillPathPartitionStatisticsAdaptWithinBlock) {
    Initialize(64);
    create_operator(false, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PARTITION_REDUCE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();
    for (int i = 0; i < 20; ++i) {
        Block input = ColumnHelper::create_block<DataTypeInt64>({0}, {1});
        ASSERT_TRUE(sink->sink(state.get(), &input, false).ok());
        EXPECT_EQ(sink_local_state->_partition_column_statistics._count, 0);
    }
    std::vector<int64_t> keys(41);
    std::iota(keys.begin(), keys.end(), 0);
    Block input = ColumnHelper::create_block<DataTypeInt64>(keys, std::vector<int64_t>(41, 1));
    ASSERT_TRUE(sink->sink(state.get(), &input, true).ok());
    EXPECT_EQ(sink_local_state->_partition_column_statistics._count, 40);
    EXPECT_EQ(sink_local_state->_partition_column_statistics._cumulative_size, 60);
    EXPECT_TRUE(sink_local_state->_partition_column_statistics.is_high_cardinality());
    LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
    const auto& batch = sink_local_state->_shared_state->spill_batches.front();
    ASSERT_EQ(batch->partition_ends.size(), 40);
    for (size_t i = 0; i < batch->partition_ends.size(); ++i) {
        EXPECT_EQ(batch->partition_ends[i], 21 + i);
        EXPECT_EQ(batch->partition_results[0]->get_int(i), i == 0 ? 21 : 1);
    }
}

TEST_F(AnalyticSinkOperatorTest, SpillPathPeerStatisticsResetAtPartitionBoundary) {
    Initialize(32);
    create_operator(true, 1, "cume_dist", {}, std::make_shared<DataTypeFloat64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_order_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PEER_GROUP};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::CUME_DIST};
    create_local_state();

    std::vector<int64_t> keys(21, 1);
    keys.back() = 2;
    std::vector<int64_t> orders(21);
    std::iota(orders.begin(), orders.end(), 0);
    orders.back() = 19;
    Block first = ColumnHelper::create_block<DataTypeInt64>(keys, orders);
    ASSERT_TRUE(sink->sink(state.get(), &first, false).ok());
    EXPECT_EQ(sink_local_state->_order_by_column_statistics._count, 0);
    Block second = ColumnHelper::create_block<DataTypeInt64>({2, 2, 2}, {19, 19, 20});
    ASSERT_TRUE(sink->sink(state.get(), &second, true).ok());
    EXPECT_EQ(sink_local_state->_order_by_column_statistics._count, 1);
    EXPECT_EQ(sink_local_state->_order_by_column_statistics._average_size, 3);
    LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
    auto& batches = sink_local_state->_shared_state->spill_batches;
    ASSERT_EQ(batches.size(), 2);
    EXPECT_EQ(batches.front()->peer_group_ends.size(), 20);
    EXPECT_EQ(batches.front()->peer_group_ends.back(), 20);
    const auto& second_batch = batches.back();
    ASSERT_EQ(second_batch->peer_group_ends.size(), 2);
    EXPECT_EQ(second_batch->peer_group_ends[0], 3);
    EXPECT_EQ(second_batch->peer_group_ends[1], 4);
}

namespace {

void expect_next_spill_block(AnalyticSourceOperatorX* source, RuntimeState* state,
                             const Block& expected) {
    Block output;
    bool eos = false;
    auto status = source->get_block(state, &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_FALSE(eos);
    EXPECT_TRUE(ColumnHelper::block_equal(output, expected))
            << "output: " << output.dump_data() << "expected: " << expected.dump_data();
}

void expect_spill_source_eos(AnalyticSourceOperatorX* source, RuntimeState* state) {
    Block output;
    bool eos = false;
    auto status = source->get_block(state, &output, &eos);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(eos);
    EXPECT_TRUE(output.empty()) << output.dump_data();
}

Block int64_block_with_result(const std::vector<int64_t>& keys, const std::vector<int64_t>& values,
                              const std::vector<int64_t>& results) {
    auto block = ColumnHelper::create_block<DataTypeInt64>(keys, values);
    block.insert({ColumnHelper::create_column<DataTypeInt64>(results),
                  std::make_shared<DataTypeInt64>(), "result"});
    return block;
}

Block int64_block_with_double_result(const std::vector<int64_t>& keys,
                                     const std::vector<int64_t>& values,
                                     const std::vector<double>& results) {
    auto block = ColumnHelper::create_block<DataTypeInt64>(keys, values);
    block.insert({ColumnHelper::create_column<DataTypeFloat64>(results),
                  std::make_shared<DataTypeFloat64>(), "result"});
    return block;
}

Block order_block_with_double_result(const std::vector<int64_t>& order_values,
                                     const std::vector<double>& results) {
    auto block = ColumnHelper::create_block<DataTypeInt64>(order_values);
    block.insert({ColumnHelper::create_column<DataTypeFloat64>(results),
                  std::make_shared<DataTypeFloat64>(), "result"});
    return block;
}

} // namespace

TEST_F(AnalyticSinkOperatorTest, SpillPathBatchesSmallPartitionsIntoOneOutputBlock) {
    Initialize(8);
    create_operator(false, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PARTITION_REDUCE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();

    Block first = ColumnHelper::create_block<DataTypeInt64>({1, 2, 2, 3, 4, 4, 4, 5},
                                                            {1, 2, 3, 4, 5, 6, 7, 8});
    auto status = sink->sink(state.get(), &first, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    // Four partitions finished inside one input Block and are published as a single batch.
    {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        ASSERT_EQ(sink_local_state->_shared_state->spill_batches.size(), 1);
        EXPECT_EQ(sink_local_state->_shared_state->spill_batches.front()->partition_ends,
                  (std::vector<int64_t> {1, 3, 4, 7}));
    }
    EXPECT_EQ(sink_local_state->_open_partition_rows, 1);

    Block second = ColumnHelper::create_block<DataTypeInt64>({5, 6}, {10, 20});
    status = sink->sink(state.get(), &second, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    expect_next_spill_block(source.get(), state.get(),
                            int64_block_with_result({1, 2, 2, 3, 4, 4, 4}, {1, 2, 3, 4, 5, 6, 7},
                                                    {1, 5, 5, 4, 18, 18, 18}));
    expect_next_spill_block(source.get(), state.get(), int64_block_with_result({5}, {8}, {18}));
    expect_next_spill_block(source.get(), state.get(), int64_block_with_result({5}, {10}, {18}));
    expect_next_spill_block(source.get(), state.get(), int64_block_with_result({6}, {20}, {20}));
    expect_spill_source_eos(source.get(), state.get());
}

TEST_F(AnalyticSinkOperatorTest, SpillPathNullableSumKeepsAllNullPartitionNull) {
    Initialize(4);
    create_operator(false, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    const auto nullable_int64 = make_nullable(std::make_shared<DataTypeInt64>());
    sink->_agg_functions[0] =
            create_agg_fn(pool, "sum", {nullable_int64}, nullable_int64, true, true);
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] = MockSlotRef::create_mock_contexts(1, nullable_int64);
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PARTITION_REDUCE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();

    Block input;
    input.insert({ColumnHelper::create_column<DataTypeInt64>({1, 1, 2, 2, 3}),
                  std::make_shared<DataTypeInt64>(), "key"});
    input.insert(
            {ColumnHelper::create_nullable_column<DataTypeInt64>({0, 0, 1, 0, 7}, {1, 1, 0, 1, 0}),
             nullable_int64, "value"});
    auto status = sink->sink(state.get(), &input, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    Block expected;
    expected.insert({ColumnHelper::create_column<DataTypeInt64>({1, 1, 2, 2}),
                     std::make_shared<DataTypeInt64>(), "key"});
    expected.insert(
            {ColumnHelper::create_nullable_column<DataTypeInt64>({0, 0, 1, 0}, {1, 1, 0, 1}),
             nullable_int64, "value"});
    expected.insert(
            {ColumnHelper::create_nullable_column<DataTypeInt64>({0, 0, 1, 1}, {1, 1, 0, 0}),
             nullable_int64, "result"});
    expect_next_spill_block(source.get(), state.get(), expected);

    Block expected_tail;
    expected_tail.insert({ColumnHelper::create_column<DataTypeInt64>({3}),
                          std::make_shared<DataTypeInt64>(), "key"});
    expected_tail.insert({ColumnHelper::create_nullable_column<DataTypeInt64>({7}, {0}),
                          nullable_int64, "value"});
    expected_tail.insert({ColumnHelper::create_nullable_column<DataTypeInt64>({7}, {0}),
                          nullable_int64, "result"});
    expect_next_spill_block(source.get(), state.get(), expected_tail);
    expect_spill_source_eos(source.get(), state.get());
}

TEST_F(AnalyticSinkOperatorTest, SpillPathNtileUsesPartitionCardinalityInsideBatch) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(4);
    state->_query_options.__set_enable_force_spill(true);
    create_operator(true, 1, "ntile", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::NTILE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();

    Block first = ColumnHelper::create_block<DataTypeInt64>({1, 1, 1}, {2, 2, 2});
    auto status = sink->sink(state.get(), &first, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(sink_local_state->_batch_store->is_spilled());
    Block second = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 3, 3}, {2, 2, 2, 2, 2});
    status = sink->sink(state.get(), &second, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    // The spilled partition 1 and the small partition 2 are replayed from one spilled batch.
    expect_next_spill_block(source.get(), state.get(),
                            int64_block_with_result({1, 1, 1}, {2, 2, 2}, {1, 1, 2}));
    expect_next_spill_block(source.get(), state.get(),
                            int64_block_with_result({1, 2}, {2, 2}, {2, 1}));
    expect_next_spill_block(source.get(), state.get(),
                            int64_block_with_result({3, 3, 3}, {2, 2, 2}, {1, 1, 2}));
    expect_spill_source_eos(source.get(), state.get());
}

void AnalyticSinkOperatorTest::prepare_ntile_spill(const std::vector<int64_t>& bucket_counts,
                                                   bool force_spill) {
    state->_query_options.__set_enable_force_spill(force_spill);
    const auto type = std::make_shared<DataTypeInt64>();
    const size_t functions = bucket_counts.size();
    create_operator(true, functions, "ntile", {type}, type);
    sink->_agg_functions.resize(functions);
    sink->_num_agg_input.assign(functions, 1);
    sink->_offsets_of_aggregate_states.resize(functions);
    sink->_change_to_nullable_flags.resize(functions, false);
    sink->_agg_expr_ctxs.resize(functions);
    for (size_t i = 0; i < functions; ++i) {
        auto* fn = create_agg_fn(pool, "ntile", {type}, type, false, true);
        sink->_agg_functions[i] = fn;
        sink->_offsets_of_aggregate_states[i] = i * fn->size_of_data();
        sink->_total_size_of_aggregate_states = functions * fn->size_of_data();
        sink->_align_aggregate_states = fn->align_of_data();
        sink->_agg_expr_ctxs[i] = {MockLiteral::create_const<DataTypeInt64>(bucket_counts[i], 1)};
    }
    sink->_partition_by_eq_expr_ctxs = MockSlotRef::create_mock_contexts(0, type);
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies.assign(functions, WindowSpillStrategy::NTILE);
    sink->_window_spill_peer_functions.assign(functions, WindowSpillPeerFunction::NONE);
    create_local_state();
}

void AnalyticSinkOperatorTest::check_ntile_bucket_counts_across_batches(bool force_spill) {
    ASSERT_TRUE(spill_file_manager.init().ok());
    Initialize(4);
    const std::vector<int64_t> bucket_counts {2, 3, 2147483648LL};
    prepare_ntile_spill(bucket_counts, force_spill);
    Block empty;
    ASSERT_TRUE(sink->sink(state.get(), &empty, false).ok());
    EXPECT_TRUE(sink_local_state->_spill_ntile_bucket_counts.empty());

    // Partitions 1 and 3 cross input Blocks; partition 2 shares a batch with partition 1.
    // The third input seals another batch, and empty EOS seals the final partition.
    for (const auto& keys :
         std::vector<std::vector<int64_t>> {{1, 1, 1}, {1, 2, 3, 3, 3}, {3, 4, 4}}) {
        Block input = ColumnHelper::create_block<DataTypeInt64>(keys);
        const auto status = sink->sink(state.get(), &input, false);
        ASSERT_TRUE(status.ok()) << status.to_string();
    }
    ASSERT_TRUE(sink->sink(state.get(), &empty, true).ok());
    {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        auto batches = sink_local_state->_shared_state->spill_batches;
        ASSERT_EQ(batches.size(), 3);
        EXPECT_EQ(batches.front()->partition_ends, (std::vector<int64_t> {4, 5}));
        while (!batches.empty()) {
            const auto& batch = batches.front();
            EXPECT_EQ(batch->data_file != nullptr, force_spill);
            ASSERT_EQ(batch->ntile_bucket_counts.size(), bucket_counts.size());
            for (size_t i = 0; i < bucket_counts.size(); ++i) {
                EXPECT_EQ(batch->ntile_bucket_counts[i], bucket_counts[i]);
            }
            batches.pop();
        }
    }

    MutableBlock actual;
    Block output;
    bool eos = false;
    while (!eos) {
        const auto status = source->get_block(state.get(), &output, &eos);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_TRUE(actual.merge(output).ok());
    }
    auto expected = ColumnHelper::create_block<DataTypeInt64>({1, 1, 1, 1, 2, 3, 3, 3, 3, 4, 4},
                                                              {1, 1, 2, 2, 1, 1, 1, 2, 2, 1, 2});
    expected.insert({ColumnHelper::create_column<DataTypeInt64>({1, 1, 2, 3, 1, 1, 1, 2, 3, 1, 2}),
                     std::make_shared<DataTypeInt64>(), "three_bucket_result"});
    expected.insert({ColumnHelper::create_column<DataTypeInt64>({1, 2, 3, 4, 1, 1, 2, 3, 4, 1, 2}),
                     std::make_shared<DataTypeInt64>(), "large_bucket_result"});
    EXPECT_TRUE(ColumnHelper::block_equal(actual.to_block(), expected));
}

TEST_F(AnalyticSinkOperatorTest, SpillPathNtileBucketCountsAcrossInMemoryBatches) {
    check_ntile_bucket_counts_across_batches(false);
}

TEST_F(AnalyticSinkOperatorTest, SpillPathNtileBucketCountsAcrossSpilledBatches) {
    check_ntile_bucket_counts_across_batches(true);
}

// The multiple Block/partition assertions form one scenario; gtest macros inflate complexity.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(AnalyticSinkOperatorTest, NonSpillNtileKeepsOneBucketPerFunctionAcrossBlocksAndPruning) {
    Initialize(3);
    state->_query_options.__set_enable_spill(false);
    const auto type = std::make_shared<DataTypeInt64>();
    create_operator(true, 2, "ntile", {type}, type);
    sink->_agg_functions.resize(2);
    sink->_num_agg_input = {1, 1};
    sink->_offsets_of_aggregate_states.resize(2);
    sink->_change_to_nullable_flags.resize(2, false);
    sink->_agg_expr_ctxs.resize(2);
    for (size_t i = 0; i < 2; ++i) {
        auto* fn = create_agg_fn(pool, "ntile", {type}, type, false, true);
        sink->_agg_functions[i] = fn;
        sink->_offsets_of_aggregate_states[i] = i * fn->size_of_data();
        sink->_total_size_of_aggregate_states = 2 * fn->size_of_data();
        sink->_align_aggregate_states = fn->align_of_data();
        sink->_agg_expr_ctxs[i] = {MockLiteral::create_const<DataTypeInt64>(i + 2, 1)};
    }
    sink->_partition_by_eq_expr_ctxs = MockSlotRef::create_mock_contexts(0, type);
    TAnalyticWindow window;
    window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    window.__set_window_end(window_end);
    create_window_type(false, true, window);
    sink->_enable_spill_analytic = false;
    create_local_state();

    Block empty;
    ASSERT_TRUE(sink->sink(state.get(), &empty, false).ok());
    for (size_t i = 0; i < 2; ++i) {
        EXPECT_EQ(sink_local_state->_agg_input_columns[i][0]->size(), 0);
    }

    // The first partition spans Blocks; later partitions allow the old rows to be pruned.
    const std::vector<std::vector<int64_t>> keys_by_block {
            {1, 1, 1}, {1, 2, 2}, {3, 3, 3}, {4, 4, 4}, {5, 5, 5}};
    for (size_t block_index = 0; block_index < keys_by_block.size(); ++block_index) {
        Block input = ColumnHelper::create_block<DataTypeInt64>(keys_by_block[block_index]);
        const auto status =
                sink->sink(state.get(), &input, block_index + 1 == keys_by_block.size());
        ASSERT_TRUE(status.ok()) << status.to_string();
        for (size_t i = 0; i < 2; ++i) {
            ASSERT_EQ(sink_local_state->_agg_input_columns[i][0]->size(), 1);
            EXPECT_EQ(sink_local_state->_agg_input_columns[i][0]->get_int(0), i + 2);
        }
    }
    EXPECT_GT(sink_local_state->_have_removed_rows, 0);

    MutableBlock actual;
    Block output;
    bool eos = false;
    while (!eos) {
        const auto status = source->get_block(state.get(), &output, &eos);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_TRUE(actual.merge(output).ok());
    }
    auto expected = ColumnHelper::create_block<DataTypeInt64>(
            {1, 1, 1, 1, 2, 2, 3, 3, 3, 4, 4, 4, 5, 5, 5},
            {1, 1, 2, 2, 1, 2, 1, 1, 2, 1, 1, 2, 1, 1, 2});
    expected.insert({ColumnHelper::create_column<DataTypeInt64>(
                             {1, 1, 2, 3, 1, 2, 1, 2, 3, 1, 2, 3, 1, 2, 3}),
                     type, "three_bucket_result"});
    EXPECT_TRUE(ColumnHelper::block_equal(actual.to_block(), expected));
}

TEST_F(AnalyticSinkOperatorTest, SpillNtileBucketCountStorageDoesNotGrowWithPartitions) {
    Initialize(65535);
    std::vector<int64_t> bucket_counts(32);
    std::iota(bucket_counts.begin(), bucket_counts.end(), 1);
    prepare_ntile_spill(bucket_counts, false);

    Block input = ColumnHelper::create_block<DataTypeInt64>(_data_vals);
    const size_t boundary_bytes = input.rows() * (sizeof(size_t) + sizeof(int64_t));
    EXPECT_EQ(sink->get_reserve_mem_size(state.get(), true, &input),
              2 * input.allocated_bytes() + boundary_bytes +
                      3 * bucket_counts.size() * sizeof(int64_t));
    const auto status = sink->sink(state.get(), &input, true);
    ASSERT_TRUE(status.ok()) << status.to_string();
    LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
    ASSERT_EQ(sink_local_state->_shared_state->spill_batches.size(), 2);
    const auto batch = sink_local_state->_shared_state->spill_batches.front();
    EXPECT_EQ(batch->partition_ends.size(), 65534);
    EXPECT_EQ(batch->ntile_bucket_counts.size(), 32);
    EXPECT_EQ(batch->ntile_bucket_counts.size() * sizeof(int64_t), 256);
    EXPECT_LE(batch->ntile_bucket_counts.capacity(), 64);
}

void AnalyticSinkOperatorTest::check_cume_dist_peer_groups_inside_batch(bool force_spill) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(6);
    state->_query_options.__set_enable_force_spill(force_spill);
    create_operator(true, 1, "cume_dist", {}, std::make_shared<DataTypeFloat64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_order_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PEER_GROUP};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::CUME_DIST};
    create_local_state();

    Block input = ColumnHelper::create_block<DataTypeInt64>({1, 1, 1, 2, 2, 3}, {1, 1, 2, 2, 4, 4});
    auto status = sink->sink(state.get(), &input, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    // Equal order keys in adjacent partitions must not be merged into one peer group.
    expect_next_spill_block(source.get(), state.get(),
                            int64_block_with_double_result({1, 1, 1, 2, 2}, {1, 1, 2, 2, 4},
                                                           {2.0 / 3.0, 2.0 / 3.0, 1.0, 0.5, 1.0}));
    expect_next_spill_block(source.get(), state.get(),
                            int64_block_with_double_result({3}, {4}, {1.0}));
    expect_spill_source_eos(source.get(), state.get());
}

TEST_F(AnalyticSinkOperatorTest, SpillPathPeerGroupsStayInsidePartitionOfInMemoryBatch) {
    check_cume_dist_peer_groups_inside_batch(false);
}

TEST_F(AnalyticSinkOperatorTest, SpillPathPeerGroupsStayInsidePartitionOfSpilledBatch) {
    check_cume_dist_peer_groups_inside_batch(true);
}

TEST_F(AnalyticSinkOperatorTest, SpillPathPercentRankAcrossPartitionsInBatch) {
    Initialize(6);
    create_operator(true, 1, "percent_rank", {}, std::make_shared<DataTypeFloat64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_order_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PEER_GROUP};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::PERCENT_RANK};
    create_local_state();

    Block first = ColumnHelper::create_block<DataTypeInt64>({1, 1, 1, 2}, {1, 1, 2, 3});
    auto status = sink->sink(state.get(), &first, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    Block second = ColumnHelper::create_block<DataTypeInt64>({2, 2, 3}, {3, 4, 5});
    status = sink->sink(state.get(), &second, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    expect_next_spill_block(source.get(), state.get(),
                            int64_block_with_double_result({1, 1, 1}, {1, 1, 2}, {0.0, 0.0, 1.0}));
    // Partition 2 continues from the first input Block into the second one.
    expect_next_spill_block(source.get(), state.get(),
                            int64_block_with_double_result({2}, {3}, {0.0}));
    expect_next_spill_block(source.get(), state.get(),
                            int64_block_with_double_result({2, 2}, {3, 4}, {0.0, 1.0}));
    expect_next_spill_block(source.get(), state.get(),
                            int64_block_with_double_result({3}, {5}, {0.0}));
    expect_spill_source_eos(source.get(), state.get());
}

TEST_F(AnalyticSinkOperatorTest, SpillPathRevokeMemorySpillsOpenPartition) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(5);
    create_operator(false, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PARTITION_REDUCE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();

    Block first = ColumnHelper::create_block<DataTypeInt64>({1, 2});
    auto status = sink->sink(state.get(), &first, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_FALSE(sink_local_state->_batch_store->is_spilled());
    EXPECT_GT(sink_local_state->_batch_store->revocable_mem_size(), 0);

    status = sink->revoke_memory(state.get());
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(sink_local_state->_batch_store->is_spilled());
    EXPECT_EQ(sink_local_state->_batch_store->revocable_mem_size(), 0);

    Block second = ColumnHelper::create_block<DataTypeInt64>({3, 4, 5});
    status = sink->sink(state.get(), &second, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    auto expected_block = [](const std::vector<int64_t>& values) {
        auto block = ColumnHelper::create_block<DataTypeInt64>(values);
        block.insert({ColumnHelper::create_column<DataTypeInt64>(
                              std::vector<int64_t>(values.size(), 15)),
                      std::make_shared<DataTypeInt64>(), "sum"});
        return block;
    };
    expect_next_spill_block(source.get(), state.get(), expected_block({1, 2}));
    expect_next_spill_block(source.get(), state.get(), expected_block({3, 4, 5}));
    expect_spill_source_eos(source.get(), state.get());
}

void AnalyticSinkOperatorTest::prepare_spilled_full_partition_sum() {
    create_operator(false, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PARTITION_REDUCE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();
}

namespace {

void sink_small_blocks(AnalyticSinkOperatorX* sink, RuntimeState* state, int64_t first_value,
                       size_t block_count) {
    for (size_t i = 0; i < block_count; ++i) {
        const auto base = first_value + static_cast<int64_t>(i * 3);
        Block block = ColumnHelper::create_block<DataTypeInt64>({base, base + 1, base + 2});
        auto status = sink->sink(state, &block, false);
        ASSERT_TRUE(status.ok()) << status.to_string();
    }
}

Block values_with_sum(int64_t first_value, size_t rows, int64_t sum) {
    std::vector<int64_t> values(rows);
    for (size_t i = 0; i < rows; ++i) {
        values[i] = first_value + static_cast<int64_t>(i);
    }
    auto block = ColumnHelper::create_block<DataTypeInt64>(values);
    block.insert({ColumnHelper::create_column<DataTypeInt64>(std::vector<int64_t>(rows, sum)),
                  std::make_shared<DataTypeInt64>(), "sum"});
    return block;
}

int64_t spill_write_block_count(AnalyticSinkLocalState* local_state) {
    return local_state->custom_profile()->get_counter("SpillWriteBlockCount")->value();
}

size_t replay_read_reserve(const AnalyticSpillBatch::RecordMemory& memory) {
    return std::max(memory.serialized_bytes, memory.footer_bytes) + memory.footer_bytes +
           memory.serialized_bytes + 2 * memory.decoded_bytes;
}

void expect_large_cume_dist_block(const Block& output, size_t* seen) {
    constexpr size_t total_rows = 8002;
    ASSERT_LE(output.rows(), 1024);
    const auto& order = assert_cast<const ColumnInt64&>(*output.get_by_position(0).column);
    const auto& result = assert_cast<const ColumnFloat64&>(*output.get_by_position(1).column);
    for (size_t row = 0; row < output.rows(); ++row, ++(*seen)) {
        int64_t expected_order = *seen < 5000 ? 1 : 2;
        double expected_result = *seen < 5000 ? 5000.0 / total_rows : 8001.0 / total_rows;
        if (*seen == 8001) {
            expected_order = 3;
            expected_result = 1.0;
        }
        EXPECT_EQ(order.get_data()[row], expected_order);
        EXPECT_EQ(result.get_data()[row], expected_result);
    }
}

void expect_large_cume_dist_peer_output(AnalyticSourceOperatorX* source, RuntimeState* state) {
    size_t seen = 0;
    bool eos = false;
    while (!eos) {
        Block output;
        const auto status = source->get_block(state, &output, &eos);
        ASSERT_TRUE(status.ok()) << status.to_string();
        if (eos) {
            break;
        }
        expect_large_cume_dist_block(output, &seen);
    }
    EXPECT_EQ(seen, 8002);
}

} // namespace

TEST_F(AnalyticSinkOperatorTest, SpillPathCoalescesSmallBlocksAndSlicesReplay) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(8);
    state->_query_options.__set_enable_force_spill(true);
    prepare_spilled_full_partition_sum();

    // The first Block triggers the spill and is written on its own. The next nine small Blocks
    // are coalesced and written as one Block when the batch is sealed.
    sink_small_blocks(sink.get(), state.get(), 0, 10);
    ASSERT_TRUE(sink_local_state->_batch_store->is_spilled());
    EXPECT_EQ(spill_write_block_count(sink_local_state), 1);
    EXPECT_GT(sink_local_state->_batch_store->revocable_mem_size(), 0);
    Block eos_block = ColumnHelper::create_block<DataTypeInt64>({});
    auto status = sink->sink(state.get(), &eos_block, true);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(spill_write_block_count(sink_local_state), 2);

    // Opening the batch reserves the data reader and its first record, reading the second record
    // one more Block, and slicing a retained Block nothing.
    AnalyticSpillBatch::RecordMemory record_memory;
    {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        record_memory = sink_local_state->_shared_state->spill_batches.front()->data_record_memory;
    }
    EXPECT_GT(record_memory.serialized_bytes, 0);
    EXPECT_EQ(source_local_state->_spill_replay_reserve_bytes(state.get()),
              replay_read_reserve(record_memory));
    // The 27-row coalesced Block is replayed in batch-size slices.
    expect_next_spill_block(source.get(), state.get(), values_with_sum(0, 3, 435));
    EXPECT_EQ(source_local_state->_spill_replay_reserve_bytes(state.get()),
              replay_read_reserve(record_memory));
    expect_next_spill_block(source.get(), state.get(), values_with_sum(3, 8, 435));
    EXPECT_EQ(source_local_state->_spill_replay_reserve_bytes(state.get()), 0);
    source_local_state->estimate_memory_usage() = 100 * 1024 * 1024;
    EXPECT_LT(source->get_reserve_mem_size(state.get()), 100 * 1024 * 1024);
    expect_next_spill_block(source.get(), state.get(), values_with_sum(11, 8, 435));
    expect_next_spill_block(source.get(), state.get(), values_with_sum(19, 8, 435));
    expect_next_spill_block(source.get(), state.get(), values_with_sum(27, 3, 435));
    expect_spill_source_eos(source.get(), state.get());
}

TEST_F(AnalyticSinkOperatorTest, SpillPathRevokeMemoryFlushesCoalescedBlocks) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(8);
    state->_query_options.__set_enable_force_spill(true);
    prepare_spilled_full_partition_sum();

    sink_small_blocks(sink.get(), state.get(), 0, 5);
    EXPECT_EQ(spill_write_block_count(sink_local_state), 1);
    ASSERT_GT(sink_local_state->_batch_store->revocable_mem_size(), 0);

    auto status = sink->revoke_memory(state.get());
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(sink_local_state->_batch_store->revocable_mem_size(), 0);
    EXPECT_EQ(spill_write_block_count(sink_local_state), 2);

    sink_small_blocks(sink.get(), state.get(), 15, 5);
    Block eos_block = ColumnHelper::create_block<DataTypeInt64>({});
    status = sink->sink(state.get(), &eos_block, true);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(spill_write_block_count(sink_local_state), 3);

    expect_next_spill_block(source.get(), state.get(), values_with_sum(0, 3, 435));
    expect_next_spill_block(source.get(), state.get(), values_with_sum(3, 8, 435));
    expect_next_spill_block(source.get(), state.get(), values_with_sum(11, 4, 435));
    expect_next_spill_block(source.get(), state.get(), values_with_sum(15, 8, 435));
    expect_next_spill_block(source.get(), state.get(), values_with_sum(23, 7, 435));
    expect_spill_source_eos(source.get(), state.get());
}

TEST_F(AnalyticSinkOperatorTest, SpillAdmissionIncludesPerPartitionResults) {
    Initialize(60000);
    prepare_spilled_full_partition_sum();

    Block input = ColumnHelper::create_block<DataTypeInt64>(_data_vals);
    const size_t input_bytes = input.allocated_bytes();
    const size_t per_row = sizeof(size_t) + sizeof(int64_t) + sizeof(int64_t);
    EXPECT_GE(sink->get_reserve_mem_size(state.get(), false, &input),
              2 * input_bytes + input.rows() * per_row);
}

TEST_F(AnalyticSinkOperatorTest, SpillAdmissionReservesFirstWriteAndDropsEmptyEosPeak) {
    ASSERT_TRUE(spill_file_manager.init().ok());
    Initialize(4096);
    state->_query_options.__set_enable_force_spill(true);
    state->_query_options.__set_spill_buffer_size_bytes(1024 * 1024);
    prepare_spilled_full_partition_sum();

    std::vector<int64_t> values(100000, 1);
    Block first = ColumnHelper::create_block<DataTypeInt64>(values);
    EXPECT_GE(sink->get_reserve_mem_size(state.get(), false, &first), 3 * first.allocated_bytes());
    auto status = sink->sink(state.get(), &first, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(sink_local_state->_batch_store->is_spilled());

    // 100000 Int64 values round up to 1 MiB and are written directly. Use 50000 values so the
    // second Block stays below the write buffer limit but reaches PipelineTask's 512 KiB floor.
    Block second = ColumnHelper::create_block<DataTypeInt64>(std::vector<int64_t>(50000, 1));
    ASSERT_GE(second.allocated_bytes(), SpillFile::MIN_SPILL_WRITE_BATCH_MEM);
    ASSERT_LT(second.allocated_bytes(), state->spill_buffer_size_bytes());
    status = sink->sink(state.get(), &second, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_GE(sink->revocable_mem_size(state.get()), SpillFile::MIN_SPILL_WRITE_BATCH_MEM);
    EXPECT_LT(sink->revocable_mem_size(state.get()),
              static_cast<size_t>(state->spill_min_revocable_mem()));
    status = sink->revoke_memory(state.get());
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(sink->revocable_mem_size(state.get()), 0);

    Block eos_block = ColumnHelper::create_block<DataTypeInt64>({});
    EXPECT_EQ(sink->get_reserve_mem_size(state.get(), true, &eos_block), 0);
    status = sink->sink(state.get(), &eos_block, true);
    ASSERT_TRUE(status.ok()) << status.to_string();
}

TEST_F(AnalyticSinkOperatorTest, SpillAdmissionUsesActualOversizeRecord) {
    ASSERT_TRUE(spill_file_manager.init().ok());
    Initialize(256);
    state->_query_options.__set_enable_force_spill(true);
    state->_query_options.__set_spill_buffer_size_bytes(1024 * 1024);
    prepare_spilled_full_partition_sum();

    // A single wide row cannot be split at the effective 1 MiB spill-buffer boundary.
    std::string payload(2 * 1024 * 1024, '\0');
    uint32_t random = 0x12345678;
    for (char& byte : payload) {
        random ^= random << 13;
        random ^= random >> 17;
        random ^= random << 5;
        byte = static_cast<char>(random);
    }
    Block input = ColumnHelper::create_block<DataTypeInt64>({1});
    input.insert({ColumnHelper::create_column<DataTypeString>({payload}),
                  std::make_shared<DataTypeString>(), "payload"});
    auto status = sink->sink(state.get(), &input, true);
    ASSERT_TRUE(status.ok()) << status.to_string();
    AnalyticSpillBatch::RecordMemory memory;
    {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        memory = sink_local_state->_shared_state->spill_batches.front()->data_record_memory;
    }
    EXPECT_GT(memory.serialized_bytes, state->spill_buffer_size_bytes());
    EXPECT_GT(
            source->get_reserve_mem_size(state.get()),
            state->minimum_operator_memory_required_bytes() + 2 * state->spill_buffer_size_bytes());
}

TEST_F(AnalyticSinkOperatorTest, SpillAdmissionLocalReaderIgnoresLargeBufferSetting) {
    ASSERT_TRUE(spill_file_manager.init().ok());
    Initialize(4096);
    state->_query_options.__set_spill_buffer_size_bytes(256 * 1024 * 1024);
    state->_query_options.__set_spill_analytic_sink_mem_limit_bytes(1024 * 1024);
    prepare_spilled_full_partition_sum();

    std::vector<int64_t> values(200000);
    std::iota(values.begin(), values.end(), 0);
    Block input = ColumnHelper::create_block<DataTypeInt64>(values);
    auto status = sink->sink(state.get(), &input, true);
    ASSERT_TRUE(status.ok()) << status.to_string();
    AnalyticSpillBatch::RecordMemory memory;
    {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        const auto& batch = sink_local_state->_shared_state->spill_batches.front();
        ASSERT_NE(batch->data_file, nullptr);
        EXPECT_FALSE(batch->data_file->is_remote());
        memory = batch->data_record_memory;
    }
    EXPECT_GT(memory.footer_bytes, 0);
    EXPECT_LT(source->get_reserve_mem_size(state.get()), 16 * 1024 * 1024);
}

void AnalyticSinkOperatorTest::prepare_cume_dist_without_partition() {
    create_operator(true, 1, "cume_dist", {}, std::make_shared<DataTypeFloat64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_order_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PEER_GROUP};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::CUME_DIST};
    create_local_state();
}

TEST_F(AnalyticSinkOperatorTest, SpillAdmissionReservesFinalPeerAfterRevoke) {
    ASSERT_TRUE(spill_file_manager.init().ok());
    Initialize(8);
    prepare_cume_dist_without_partition();

    Block input = ColumnHelper::create_block<DataTypeInt64>({1, 1, 2});
    auto status = sink->sink(state.get(), &input, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    status = sink->revoke_memory(state.get());
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(sink_local_state->_batch_store->has_spilled_peer_groups());
    EXPECT_EQ(sink_local_state->_batch_store->pending_data_bytes(), 0);
    EXPECT_EQ(sink_local_state->_batch_store->pending_peer_bytes(), 0);

    // Revocation wrote the end of peer {1, 1}; empty EOS must still write peer {2}.
    Block eos_block = ColumnHelper::create_block<DataTypeInt64>({});
    EXPECT_GE(sink->get_reserve_mem_size(state.get(), true, &eos_block), 3 * 64 * 1024);
    status = sink->sink(state.get(), &eos_block, true);
    ASSERT_TRUE(status.ok()) << status.to_string();
    expect_next_spill_block(source.get(), state.get(),
                            order_block_with_double_result({1, 1, 2}, {2.0 / 3, 2.0 / 3, 1.0}));
    expect_spill_source_eos(source.get(), state.get());
}

TEST_F(AnalyticSinkOperatorTest, SpillPathReplaysPeerGroupsFromSidecarFile) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(8);
    prepare_cume_dist_without_partition();

    // Peer group ends collected before the revoke go to the sidecar file, the rest at seal.
    Block first = ColumnHelper::create_block<DataTypeInt64>({1, 1, 2});
    auto status = sink->sink(state.get(), &first, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    status = sink->revoke_memory(state.get());
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(sink_local_state->_batch_store->has_spilled_peer_groups());
    Block second = ColumnHelper::create_block<DataTypeInt64>({2, 4});
    status = sink->sink(state.get(), &second, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    // Opening the batch reserves the reader buffer and one deserialized record for the data file
    // and for the peer group sidecar file.
    std::shared_ptr<AnalyticSpillBatch> batch;
    {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        batch = sink_local_state->_shared_state->spill_batches.front();
    }
    const auto data_open = replay_read_reserve(batch->data_record_memory);
    const auto peer_open = replay_read_reserve(batch->peer_record_memory);
    EXPECT_EQ(source_local_state->_spill_replay_reserve_bytes(state.get()), data_open + peer_open);
    EXPECT_GE(source->get_reserve_mem_size(state.get()),
              data_open + peer_open + state->minimum_operator_memory_required_bytes());
    expect_next_spill_block(source.get(), state.get(),
                            order_block_with_double_result({1, 1, 2}, {0.4, 0.4, 0.8}));
    ASSERT_NE(source_local_state->_peer_group_reader, nullptr);
    // The second sidecar record ([4, 5]) was read while replaying row 2 and covers the rest of
    // the batch, so only the next data record is reserved.
    EXPECT_EQ(source_local_state->_spill_replay_reserve_bytes(state.get()),
              replay_read_reserve(batch->data_record_memory));
    expect_next_spill_block(source.get(), state.get(),
                            order_block_with_double_result({2, 4}, {0.8, 1.0}));
    // Nothing is queued behind the batch, so finishing it reserves nothing.
    EXPECT_EQ(source_local_state->_spill_replay_reserve_bytes(state.get()), 0);
    expect_spill_source_eos(source.get(), state.get());
}

TEST_F(AnalyticSinkOperatorTest, SpillPathFillsPeerRangesAcrossOutputBlocksAndSidecar) {
    ASSERT_TRUE(spill_file_manager.init().ok());
    Initialize(1024);
    prepare_cume_dist_without_partition();

    // The first large peer crosses output Blocks. Revocation writes its end to the sidecar;
    // the next peer crosses both the data-record and sidecar-record boundaries.
    std::vector<int64_t> first_values(5000, 1);
    first_values.push_back(2);
    Block first = ColumnHelper::create_block<DataTypeInt64>(first_values);
    auto status = sink->sink(state.get(), &first, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    status = sink->revoke_memory(state.get());
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(sink_local_state->_batch_store->has_spilled_peer_groups());

    std::vector<int64_t> second_values(3000, 2);
    second_values.push_back(3);
    Block second = ColumnHelper::create_block<DataTypeInt64>(second_values);
    status = sink->sink(state.get(), &second, true);
    ASSERT_TRUE(status.ok()) << status.to_string();
    expect_large_cume_dist_peer_output(source.get(), state.get());
}

TEST_F(AnalyticSinkOperatorTest, SpillPeerRangeChecksCancellationBeforeFillingLargePeer) {
    Initialize(8192);
    prepare_cume_dist_without_partition();
    auto batch = std::make_shared<AnalyticSpillBatch>();
    batch->rows = state->batch_size();
    batch->strategies = {WindowSpillStrategy::PEER_GROUP};
    batch->peer_functions = {WindowSpillPeerFunction::CUME_DIST};
    source_local_state->_current_batch = batch;
    source_local_state->_partition_end = state->batch_size();
    source_local_state->_peer_group_end = state->batch_size();
    auto result = ColumnFloat64::create();
    const std::vector<IColumn*> result_columns {result.get()};

    CancelAfterChecksRuntimeState cancelled_state;
    cancelled_state.reset_cancel_after(0);
    expect_cancelled(source_local_state->_append_peer_group_results(
            &cancelled_state, state->batch_size(), result_columns));
    EXPECT_TRUE(result->empty());

    // One peer/output intersection is filled in one iteration, without artificial row splits.
    cancelled_state.reset_cancel_after(1);
    const auto status = source_local_state->_append_peer_group_results(
            &cancelled_state, state->batch_size(), result_columns);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(result->size(), state->batch_size());
    for (const auto value : result->get_data()) {
        EXPECT_DOUBLE_EQ(value, 1.0);
    }
}

TEST_F(AnalyticSinkOperatorTest, SpillPeerRangeChecksCancellationBetweenUnevenPeers) {
    Initialize(16);
    prepare_cume_dist_without_partition();
    auto batch = std::make_shared<AnalyticSpillBatch>();
    batch->rows = state->batch_size();
    batch->strategies = {WindowSpillStrategy::PEER_GROUP};
    batch->peer_functions = {WindowSpillPeerFunction::CUME_DIST};
    batch->peer_group_ends = {3, 10, 16};
    source_local_state->_current_batch = batch;
    source_local_state->_partition_end = batch->rows;
    ASSERT_TRUE(source_local_state->_next_peer_group_end(state.get()).ok());
    auto result = ColumnFloat64::create();
    const std::vector<IColumn*> result_columns {result.get()};

    CancelAfterChecksRuntimeState cancelled_state;
    cancelled_state.reset_cancel_after(1);
    expect_cancelled(source_local_state->_append_peer_group_results(
            &cancelled_state, state->batch_size(), result_columns));
    ASSERT_EQ(result->size(), 3);
    for (const auto value : result->get_data()) {
        EXPECT_DOUBLE_EQ(value, 3.0 / 16);
    }
    EXPECT_EQ(source_local_state->_peer_group_end, 3);
    EXPECT_EQ(source_local_state->_in_memory_peer_group_index, 1);
}

TEST_F(AnalyticSinkOperatorTest, SpillPathFlushesPeerGroupsAtSpillBufferSize) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(4096);
    state->_query_options.__set_spill_buffer_size_bytes(1024 * 1024);
    prepare_cume_dist_without_partition();

    // Every row starts a peer group, so the peer group ends exceed the 1MB buffer
    // (131072 entries) and are flushed to the sidecar file before the batch is sealed.
    constexpr int64_t rows = 200000;
    std::vector<int64_t> order_values(rows);
    std::iota(order_values.begin(), order_values.end(), 0);
    Block input = ColumnHelper::create_block<DataTypeInt64>(order_values);
    auto status = sink->sink(state.get(), &input, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(sink_local_state->_batch_store->has_spilled_peer_groups());
    EXPECT_FALSE(sink_local_state->_batch_store->is_spilled());
    Block eos_block = ColumnHelper::create_block<DataTypeInt64>({});
    status = sink->sink(state.get(), &eos_block, true);
    ASSERT_TRUE(status.ok()) << status.to_string();

    // Opening the batch reserves the sidecar reader and its first record; the rows are in
    // memory and reserve nothing. Afterwards only the slice that starts at the first row not
    // covered by the first sidecar record reads the second record.
    AnalyticSpillBatch::RecordMemory peer_record_memory;
    {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        peer_record_memory =
                sink_local_state->_shared_state->spill_batches.front()->peer_record_memory;
    }
    constexpr int64_t first_record_peer_groups = 1024 * 1024 / sizeof(int64_t);
    int64_t output_rows = 0;
    bool eos = false;
    while (!eos) {
        size_t expected_reserve_bytes = 0;
        if (output_rows == 0) {
            expected_reserve_bytes = replay_read_reserve(peer_record_memory);
        } else if (output_rows == first_record_peer_groups) {
            expected_reserve_bytes = replay_read_reserve(peer_record_memory);
        }
        EXPECT_EQ(source_local_state->_spill_replay_reserve_bytes(state.get()),
                  expected_reserve_bytes)
                << "output_rows=" << output_rows;
        Block output;
        status = source->get_block(state.get(), &output, &eos);
        ASSERT_TRUE(status.ok()) << status.to_string();
        if (eos) {
            break;
        }
        ASSERT_NE(source_local_state->_peer_group_reader, nullptr);
        ASSERT_LE(output.rows(), 4096);
        const auto& order = assert_cast<const ColumnInt64&>(*output.get_by_position(0).column);
        const auto& cume_dist =
                assert_cast<const ColumnFloat64&>(*output.get_by_position(1).column);
        for (size_t i = 0; i < output.rows(); ++i) {
            ASSERT_EQ(order.get_data()[i], output_rows);
            ASSERT_EQ(cume_dist.get_data()[i],
                      static_cast<double>(output_rows + 1) / static_cast<double>(rows));
            ++output_rows;
        }
        if (output_rows == 4096) {
            // A data Block ending exactly at the last loaded peer end needs no sidecar read,
            // even though batch_size would extend into the following data Block.
            Block two_rows = ColumnHelper::create_block<DataTypeInt64>({1, 2});
            source_local_state->_replay_block.swap(two_rows);
            const auto saved_replay_pos = source_local_state->_replay_block_position;
            const auto saved_output_pos = source_local_state->_batch_output_position;
            source_local_state->_replay_block_position = 0;
            source_local_state->_batch_output_position = first_record_peer_groups - 2;
            EXPECT_FALSE(source_local_state->_next_slice_reads_peer_group_record(state.get()));
            source_local_state->_replay_block.swap(two_rows);
            source_local_state->_replay_block_position = saved_replay_pos;
            source_local_state->_batch_output_position = saved_output_pos;
        }
    }
    EXPECT_EQ(output_rows, rows);
}

TEST_F(AnalyticSinkOperatorTest, SpillPathKeepsSealedBatchBelowSinkLimitInMemory) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(4096);
    // A sealed batch is only spilled when it reaches spill_analytic_sink_mem_limit_bytes
    // (64MB by default), not when it exceeds the much smaller min_revocable_mem.
    state->_query_options.__set_min_revocable_mem(1024 * 1024);
    create_operator(false, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_enable_spill_analytic = true;
    sink->_window_spill_strategies = {WindowSpillStrategy::PARTITION_REDUCE};
    sink->_window_spill_peer_functions = {WindowSpillPeerFunction::NONE};
    create_local_state();

    constexpr size_t rows = 200000;
    std::vector<int64_t> keys(rows, 1);
    keys.back() = 2;
    std::vector<int64_t> values(rows, 1);
    Block input = ColumnHelper::create_block<DataTypeInt64>(keys, values);
    auto status = sink->sink(state.get(), &input, false);
    ASSERT_TRUE(status.ok()) << status.to_string();

    {
        LockGuard lock(sink_local_state->_shared_state->buffer_mutex);
        ASSERT_EQ(sink_local_state->_shared_state->spill_batches.size(), 1);
        const auto& batch = sink_local_state->_shared_state->spill_batches.front();
        EXPECT_EQ(batch->rows, rows - 1);
        EXPECT_EQ(batch->data_file, nullptr);
        size_t batch_bytes = 0;
        for (const auto& block : batch->blocks) {
            batch_bytes += block.allocated_bytes();
        }
        EXPECT_GT(batch_bytes, state->spill_min_revocable_mem());
    }
    EXPECT_EQ(spill_write_block_count(sink_local_state), 0);
    // Replaying opens no spill file, but cuts both input columns and allocates a result column.
    EXPECT_EQ(source_local_state->_spill_replay_reserve_bytes(state.get()), 0);
    auto output_column = ColumnInt64::create();
    output_column->reserve(state->batch_size());
    EXPECT_EQ(
            source->get_reserve_mem_size(state.get()),
            state->minimum_operator_memory_required_bytes() + 3 * output_column->allocated_bytes());
}

TEST_F(AnalyticSinkOperatorTest, SpillPathSpillsAtAnalyticSinkMemLimit) {
    ASSERT_TRUE(spill_file_manager.init().ok());

    Initialize(4096);
    state->_query_options.__set_spill_analytic_sink_mem_limit_bytes(1024 * 1024);
    prepare_spilled_full_partition_sum();

    // About 1.6MB of rows in the open partition reach the 1MB proactive limit without any
    // forced spill or revoke.
    constexpr int64_t rows = 200000;
    std::vector<int64_t> values(rows);
    std::iota(values.begin(), values.end(), 0);
    Block input = ColumnHelper::create_block<DataTypeInt64>(values);
    auto status = sink->sink(state.get(), &input, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(sink_local_state->_batch_store->is_spilled());
    EXPECT_GT(spill_write_block_count(sink_local_state), 0);
    const auto* spill_mode = sink_local_state->custom_profile()->get_info_string("WindowSpillMode");
    ASSERT_NE(spill_mode, nullptr);
    EXPECT_EQ(*spill_mode, "Spilled");

    Block eos_block = ColumnHelper::create_block<DataTypeInt64>({});
    status = sink->sink(state.get(), &eos_block, true);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const int64_t expected_sum = rows * (rows - 1) / 2;
    int64_t output_rows = 0;
    bool eos = false;
    while (!eos) {
        Block output;
        status = source->get_block(state.get(), &output, &eos);
        ASSERT_TRUE(status.ok()) << status.to_string();
        if (eos) {
            break;
        }
        const auto& sum = assert_cast<const ColumnInt64&>(*output.get_by_position(1).column);
        for (size_t i = 0; i < output.rows(); ++i) {
            ASSERT_EQ(sum.get_data()[i], expected_sum);
        }
        output_rows += output.rows();
    }
    EXPECT_EQ(output_rows, rows);
}

TEST_F(AnalyticSinkOperatorTest, AggFunction2) {
    int batch_size = 2;
    Initialize(batch_size);
    create_operator(true, 1, "row_number", {}, std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    TAnalyticWindow temp_window;
    temp_window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    temp_window.__set_window_end(window_end);
    create_window_type(false, true, temp_window);
    create_local_state();
    // test with row_number agg function and has window: _get_next_for_unbounded_rows

    auto sink_data = [&](int row_count, bool eos) {
        std::vector<int64_t> data_vals;
        for (int i = 0; i < batch_size; i++) {
            data_vals.push_back(row_count + i);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>(data_vals);
        auto st = sink->sink(state.get(), &block, eos);
        EXPECT_TRUE(st.ok()) << st.msg();
    };

    {
        int row_count = 0;
        for (int i = 0; i < 5; i++) {
            sink_data(row_count, i == 4);
            row_count += batch_size;
        }
    }

    auto compare_block_result = [&](int row_count) {
        std::vector<int64_t> expect_vals;
        std::vector<int64_t> data_vals;
        for (int i = 0; i < batch_size; i++) {
            data_vals.push_back(row_count + i);
            expect_vals.push_back(row_count + i + 1);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        std::cout << "source get from block is: \n" << block.dump_data() << std::endl;
        std::cout << "block for real result is: \n "
                  << ColumnHelper::create_block<DataTypeInt64>(data_vals, expect_vals).dump_data()
                  << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>(data_vals, expect_vals)));
    };

    {
        int row_count = 0;
        for (int i = 0; i < 5; i++) {
            compare_block_result(row_count);
            row_count += batch_size;
        }
        Block block2 = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos2 = false;
        auto st2 = source->get_block(state.get(), &block2, &eos2);
        EXPECT_TRUE(st2.ok()) << st2.msg();
        EXPECT_EQ(block2.rows(), 0);
        EXPECT_TRUE(eos2);
    }
    std::cout << "######### AggFunction with row_number test end #########" << std::endl;
}

TEST_F(AnalyticSinkOperatorTest, AggFunction3) {
    int batch_size = 2;
    Initialize(batch_size);
    create_operator(true, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    TAnalyticWindow temp_window;
    temp_window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    temp_window.__set_window_end(window_end);
    create_window_type(false, true, temp_window);
    create_local_state();
    // test with row_number agg function and has window: _get_next_for_unbounded_rows

    auto sink_data = [&](int row_count, bool eos) {
        std::vector<int64_t> data_vals;
        for (int i = 0; i < batch_size; i++) {
            data_vals.push_back(row_count + i);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>(data_vals);
        auto st = sink->sink(state.get(), &block, eos);
        EXPECT_TRUE(st.ok()) << st.msg();
    };

    {
        int row_count = 0;
        for (int i = 0; i < 5; i++) {
            sink_data(row_count, i == 4);
            row_count += batch_size;
        }
    }

    auto compare_block_result = [&](int row_count, std::vector<int64_t> data_vals,
                                    std::vector<int64_t> expect_vals) {
        std::vector<int64_t> expect_vals_tmp;
        std::vector<int64_t> data_vals_tmp;
        for (int i = 0; i < batch_size; i++) {
            data_vals_tmp.push_back(data_vals[i + row_count]);
            expect_vals_tmp.push_back(expect_vals[i + row_count]);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        std::cout << "source get from block is: \n" << block.dump_data() << std::endl;
        std::cout << "block for real result is: \n "
                  << ColumnHelper::create_block<DataTypeInt64>(data_vals_tmp, expect_vals_tmp)
                             .dump_data()
                  << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>(data_vals_tmp, expect_vals_tmp)));
    };

    {
        int row_count = 0;
        std::vector<int64_t> data_vals {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
        std::vector<int64_t> expect_vals {0, 1, 3, 6, 10, 15, 21, 28, 36, 45}; //sum
        for (int i = 0; i < 5; i++) {
            compare_block_result(row_count, data_vals, expect_vals);
            row_count += batch_size;
        }
        Block block2 = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos2 = false;
        auto st2 = source->get_block(state.get(), &block2, &eos2);
        EXPECT_TRUE(st2.ok()) << st2.msg();
        EXPECT_EQ(block2.rows(), 0);
        EXPECT_TRUE(eos2);
    }
    std::cout << "######### AggFunction with row_number test end #########" << std::endl;
}

TEST_F(AnalyticSinkOperatorTest, UnboundedRowsRetainsNextUnreadRowDuringEviction) {
    constexpr int batch_size = 2;
    Initialize(batch_size);
    create_operator(true, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    TAnalyticWindow window;
    window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::PRECEDING;
    window_end.__set_rows_offset_value(5);
    window.__set_window_end(window_end);
    create_window_type(false, true, window);
    create_local_state();

    for (int row = 1; row <= 8; row += batch_size) {
        Block block = ColumnHelper::create_block<DataTypeInt64>({row, row + 1});
        auto status = sink->sink(state.get(), &block, row + batch_size > 8);
        EXPECT_TRUE(status.ok()) << status.msg();
    }

    const std::vector<int64_t> expected_sums {0, 0, 0, 0, 0, 1, 3, 6};
    for (int row = 1; row <= 8; row += batch_size) {
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto status = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(status.ok()) << status.msg();
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>(
                               {row, row + 1}, {expected_sums[row - 1], expected_sums[row]})));
    }

    Block block = ColumnHelper::create_block<DataTypeInt64>({});
    bool eos = false;
    auto status = source->get_block(state.get(), &block, &eos);
    EXPECT_TRUE(status.ok()) << status.msg();
    EXPECT_TRUE(eos);
}

TEST_F(AnalyticSinkOperatorTest, LeadBeyondPartitionUsesDefaultFromCurrentRow) {
    Initialize(3);
    const auto string_type = std::make_shared<DataTypeString>();
    const DataTypes argument_types {string_type, std::make_shared<DataTypeInt64>(), string_type};
    create_operator(true, 1, "lead", argument_types, string_type);
    sink->_num_agg_input[0] = argument_types.size();
    sink->_agg_expr_ctxs = {MockSlotRef::create_mock_contexts(argument_types)};

    TAnalyticWindow window;
    window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::FOLLOWING;
    window_end.__set_rows_offset_value(100);
    window.__set_window_end(window_end);
    create_window_type(false, true, window);
    create_local_state();

    const auto defaults = ColumnHelper::create_column<DataTypeString>({"first", "second", "third"});
    Block input {{ColumnHelper::create_column<DataTypeString>({"a", "b", "c"}), string_type, "v"},
                 {ColumnHelper::create_column<DataTypeInt64>({100, 100, 100}), argument_types[1],
                  "offset"},
                 {defaults, string_type, "default"}};
    ASSERT_TRUE(sink->sink(state.get(), &input, true).ok());

    Block result;
    bool eos = false;
    ASSERT_TRUE(source->get_block(state.get(), &result, &eos).ok());
    ASSERT_EQ(result.columns(), 4);
    EXPECT_TRUE(ColumnHelper::column_equal(result.get_by_position(3).column, defaults));
}

TEST_F(AnalyticSinkOperatorTest, FirstFollowingFrameIncludesPrefixAcrossBlocks) {
    Initialize(2);
    const auto type = std::make_shared<DataTypeInt64>();
    create_operator(true, 1, "sum", {type}, type);
    sink->_agg_expr_ctxs = {MockSlotRef::create_mock_contexts(type)};

    TAnalyticWindow window;
    window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::FOLLOWING;
    window_end.__set_rows_offset_value(1);
    window.__set_window_end(window_end);
    create_window_type(false, true, window);
    create_local_state();

    Block first = ColumnHelper::create_block<DataTypeInt64>({1, 2});
    ASSERT_TRUE(sink->sink(state.get(), &first, false).ok());
    Block second = ColumnHelper::create_block<DataTypeInt64>({3, 4});
    ASSERT_TRUE(sink->sink(state.get(), &second, true).ok());

    Block result;
    bool eos = false;
    ASSERT_TRUE(source->get_block(state.get(), &result, &eos).ok());
    EXPECT_TRUE(ColumnHelper::block_equal(
            result, ColumnHelper::create_block<DataTypeInt64>({1, 2}, {3, 6})));
    result.clear();
    ASSERT_TRUE(source->get_block(state.get(), &result, &eos).ok());
    EXPECT_TRUE(ColumnHelper::block_equal(
            result, ColumnHelper::create_block<DataTypeInt64>({3, 4}, {10, 10})));
}

void AnalyticSinkOperatorTest::prepare_collect_set_window(bool range) {
    Initialize(3);
    const auto type = std::make_shared<DataTypeString>();
    const auto result = std::make_shared<DataTypeArray>(make_nullable(type));
    create_operator(true, 2, "collect_set", {type}, result);
    for (int i = 0; i < 2; ++i) {
        auto* fn = create_agg_fn(pool, "collect_set", {type}, result, false, true);
        sink->_agg_functions.push_back(fn);
        sink->_num_agg_input.push_back(1);
        sink->_agg_expr_ctxs.push_back(MockSlotRef::create_mock_contexts(i, type));
        sink->_change_to_nullable_flags.push_back(false);
        sink->_offsets_of_aggregate_states.push_back(i * fn->size_of_data());
        sink->_total_size_of_aggregate_states = 2 * fn->size_of_data();
        sink->_align_aggregate_states = fn->align_of_data();
    }

    TAnalyticWindow window;
    window.type = range ? TAnalyticWindowType::RANGE : TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary current;
    current.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    window.__set_window_start(current);
    window.__set_window_end(current);
    create_window_type(true, true, window);
    if (range) {
        const auto key = std::make_shared<DataTypeInt64>();
        sink->_has_range_window = true;
        sink->_order_by_eq_expr_ctxs = MockSlotRef::create_mock_contexts(3, key);
        sink->_range_between_expr_ctxs = {MockSlotRef::create_mock_context(2, key),
                                          MockSlotRef::create_mock_context(3, key)};
    }
    create_local_state();
}

TEST_F(AnalyticSinkOperatorTest, SlidingVariantDistinctAvoidsOversizedTailGrowth) {
    Initialize(3);
    const auto type = std::make_shared<DataTypeVariantV2>();
    create_operator(true, 1, "multi_distinct_count", {type}, std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.push_back(MockSlotRef::create_mock_contexts(0, type));
    sink->_total_size_of_aggregate_states = sink->_agg_functions[0]->size_of_data();
    sink->_align_aggregate_states = sink->_agg_functions[0]->align_of_data();
    TAnalyticWindow window;
    window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary start, end;
    start.type = TAnalyticWindowBoundaryType::PRECEDING;
    start.__set_rows_offset_value(2);
    end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    window.__set_window_start(start);
    window.__set_window_end(end);
    create_window_type(true, true, window);
    create_local_state();

    // Reusing the 48 KiB tail of frame AB would grow frame ABC to 48 + 96 + 192 KiB.
    auto& frames = sink_local_state->_frame_arena;
    size_t used = 0;
    auto consume = [&](size_t width_kib, int64_t expected) {
        VariantBatchBuilder builder(VariantBatchBuilder::ReserveHint {.rows = 1});
        auto row = builder.begin_row();
        const std::string value(width_kib * 1024 - 76, 'x');
        row.add_string(StringRef(value));
        row.finish();
        auto batch = builder.finish_batch();
        auto column = ColumnVariantV2::create();
        column->insert_encoded_batch(batch);
        Block input {{std::move(column), type, "v"}};
        ASSERT_TRUE(sink->sink(state.get(), &input, false).ok());
        used += value.size() + 12;
        EXPECT_EQ(frames.used_size(), used);
        Block result;
        bool eos = false;
        ASSERT_TRUE(source->get_block(state.get(), &result, &eos).ok());
        ASSERT_EQ(result.rows(), 1);
        EXPECT_EQ(result.get_by_position(1).column->get_int(0), expected);
    };
    ASSERT_NO_FATAL_FAILURE(consume(16, 1));
    ASSERT_NO_FATAL_FAILURE(consume(48, 2));
    ASSERT_NO_FATAL_FAILURE(consume(64, 3));
    EXPECT_LE(frames.size(), 164 * 1024);
    ASSERT_TRUE(sink_local_state->close(state.get(), Status::OK()).ok());
    ASSERT_TRUE(source_local_state->close(state.get()).ok());
}

TEST_F(AnalyticSinkOperatorTest, SlidingRowsReusesSmallFramesAndDropsOversizedChunks) {
    ASSERT_NO_FATAL_FAILURE(prepare_collect_set_window(false));
    auto& local = *sink_local_state;
    auto& frames = local._frame_arena;
    auto& states = local._shared_state->agg_arena_pool;
    const auto state_bytes = states.used_size();
    auto consume = [&](const std::string& value) {
        Block input {ColumnHelper::create_column_with_name<DataTypeString>({"x"}),
                     ColumnHelper::create_column_with_name<DataTypeString>({value})};
        ASSERT_TRUE(sink->sink(state.get(), &input, false).ok());
        EXPECT_EQ(frames.used_size(), 1 + value.size());
        EXPECT_EQ(states.used_size(), state_bytes);
        EXPECT_TRUE(states.contains(local._fn_place_ptr, sink->_total_size_of_aggregate_states));
    };

    // With one byte in the first column and 15 bytes of Arena padding, the next
    // byte after 4080 forces a second chunk.
    ASSERT_NO_FATAL_FAILURE(consume(std::string(4080, 'a')));
    EXPECT_EQ(frames.size(), 4096);
    local._reset_agg_status();
    EXPECT_EQ(frames.used_size(), 0);
    EXPECT_EQ(frames.size(), 4096);
    ASSERT_NO_FATAL_FAILURE(consume(std::string(4081, 'b')));
    EXPECT_GT(frames.size(), 4096);
    local._reset_agg_status();
    EXPECT_EQ(frames.size(), 0);
    EXPECT_EQ(frames.used_size(), 0);
    ASSERT_NO_FATAL_FAILURE(consume("last"));
    EXPECT_EQ(frames.size(), 4096);
    ASSERT_TRUE(local.close(state.get(), Status::OK()).ok());
    EXPECT_EQ(frames.size(), 0);
    EXPECT_EQ(frames.used_size(), 0);
    ASSERT_TRUE(source_local_state->close(state.get()).ok());
}

TEST_F(AnalyticSinkOperatorTest, RangeRecomputationPreservesMaterializedCollectSets) {
    ASSERT_NO_FATAL_FAILURE(prepare_collect_set_window(true));
    auto& local = *sink_local_state;
    const auto state_bytes = local._shared_state->agg_arena_pool.used_size();
    // FE does not emit bounded RANGE. Supply lower and upper keys for three singleton frames.
    Block input {ColumnHelper::create_column_with_name<DataTypeString>({"a", "b", "c"}),
                 ColumnHelper::create_column_with_name<DataTypeString>({"x", "y", "z"}),
                 ColumnHelper::create_column_with_name<DataTypeInt64>({0, 1, 2}),
                 ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3})};
    ASSERT_TRUE(sink->sink(state.get(), &input, true).ok());
    EXPECT_EQ(local._shared_state->agg_arena_pool.used_size(), state_bytes);
    EXPECT_GT(local._frame_arena.size(), 0);
    EXPECT_EQ(local._frame_arena.used_size(), 0);
    Block result;
    bool eos = false;
    ASSERT_TRUE(source->get_block(state.get(), &result, &eos).ok());
    ASSERT_TRUE(local.close(state.get(), Status::OK()).ok());
    EXPECT_EQ(local._frame_arena.size(), 0);
    ASSERT_EQ(result.rows(), 3);
    ASSERT_EQ(result.columns(), 6);
    for (size_t i = 0; i < 2; ++i) {
        const auto& arrays = assert_cast<const ColumnArray&>(*result.get_by_position(4 + i).column);
        for (size_t row = 0; row < 3; ++row) {
            ASSERT_EQ(arrays.size_at(row), 1);
            EXPECT_EQ(arrays.get_data().get_data_at(row).to_string(),
                      result.get_by_position(i).column->get_data_at(row).to_string());
        }
    }
    ASSERT_TRUE(source_local_state->close(state.get()).ok());
}

TEST_F(AnalyticSinkOperatorTest, FailedSecondResetKeepsFrameAliveUntilDestroy) {
    ASSERT_NO_FATAL_FAILURE(prepare_collect_set_window(false));
    auto& local = *sink_local_state;
    Block input {ColumnHelper::create_column_with_name<DataTypeString>({"first"}),
                 ColumnHelper::create_column_with_name<DataTypeString>({"second"})};
    ASSERT_TRUE(sink->sink(state.get(), &input, false).ok());
    ASSERT_EQ(local._frame_arena.used_size(), 11);

    // Wrap only the final reset and destroy. Both states still refer to the shared frame.
    struct FailReset final : AggregateStateUnion {
        FailReset(AggregateFunctionPtr fn, const Arena& arena)
                : AggregateStateUnion(fn, fn->get_argument_types(), fn->get_return_type()),
                  frames(arena) {}
        void reset(AggregateDataPtr) const override {
            EXPECT_EQ(frames.used_size(), 11);
            throw Exception(ErrorCode::INTERNAL_ERROR, "injected second reset failure");
        }
        void destroy(AggregateDataPtr place) const noexcept override {
            EXPECT_EQ(frames.used_size(), 11);
            AggregateStateUnion::destroy(place);
            ++destroys;
        }
        const Arena& frames;
        mutable int destroys = 0;
    };
    auto& second = local._agg_functions[1]->_function;
    auto probe = std::make_shared<FailReset>(second, local._frame_arena);
    second = probe;
    EXPECT_THROW(local._reset_agg_status(), Exception);
    EXPECT_EQ(local._frame_arena.used_size(), 11);
    const auto failed = Status::InternalError("injected second reset failure");
    ASSERT_TRUE(local.close(state.get(), failed).ok());
    ASSERT_TRUE(local.close(state.get(), failed).ok());
    EXPECT_EQ(probe->destroys, 1);
    EXPECT_EQ(local._frame_arena.size(), 0);
    EXPECT_EQ(local._frame_arena.used_size(), 0);
    EXPECT_EQ(local._fn_place_ptr, nullptr);
    ASSERT_TRUE(source_local_state->close(state.get()).ok());
}

TEST_F(AnalyticSinkOperatorTest, SlidingRowsSumRetainsOutgoingRowDuringEviction) {
    int batch_size = 2;
    Initialize(batch_size);
    create_operator(true, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    TAnalyticWindow temp_window;
    temp_window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_start;
    window_start.type = TAnalyticWindowBoundaryType::PRECEDING;
    window_start.__set_rows_offset_value(4);
    temp_window.__set_window_start(window_start);
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    temp_window.__set_window_end(window_end);
    create_window_type(true, true, temp_window);
    create_local_state();
    // The frame is wider than one buffered block, so eviction must retain its outgoing row.

    auto sink_data = [&](int row_count, bool eos) {
        std::vector<int64_t> data_vals;
        for (int i = 0; i < batch_size; i++) {
            data_vals.push_back(row_count + i);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>(data_vals);
        auto st = sink->sink(state.get(), &block, eos);
        EXPECT_TRUE(st.ok()) << st.msg();
    };

    {
        int row_count = 0;
        for (int i = 0; i < 5; i++) {
            sink_data(row_count, i == 4);
            row_count += batch_size;
        }
    }

    auto compare_block_result = [&](int row_count, std::vector<int64_t> data_vals,
                                    std::vector<int64_t> expect_vals) {
        std::vector<int64_t> expect_vals_tmp;
        std::vector<int64_t> data_vals_tmp;
        for (int i = 0; i < batch_size; i++) {
            data_vals_tmp.push_back(data_vals[i + row_count]);
            expect_vals_tmp.push_back(expect_vals[i + row_count]);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        std::cout << "source get from block is: \n" << block.dump_data() << std::endl;
        std::cout << "block for real result is: \n "
                  << ColumnHelper::create_block<DataTypeInt64>(data_vals_tmp, expect_vals_tmp)
                             .dump_data()
                  << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>(data_vals_tmp, expect_vals_tmp)));
    };

    {
        int row_count = 0;
        std::vector<int64_t> data_vals {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
        std::vector<int64_t> expect_vals {0, 1, 3, 6, 10, 15, 20, 25, 30, 35}; //sum
        for (int i = 0; i < 5; i++) {
            compare_block_result(row_count, data_vals, expect_vals);
            row_count += batch_size;
        }
        Block block2 = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos2 = false;
        auto st2 = source->get_block(state.get(), &block2, &eos2);
        EXPECT_TRUE(st2.ok()) << st2.msg();
        EXPECT_EQ(block2.rows(), 0);
        EXPECT_TRUE(eos2);
    }
    std::cout << "######### sliding rows sum eviction test end #########" << std::endl;
}

// Floating-point sum/avg cannot be rolled back exactly: once 2^54 + 1 rounds to 2^54,
// removing 2^54 leaves 0 instead of 1. Sliding frames must be recomputed so that a value
// which already left the frame cannot distort the current result.
TEST_F(AnalyticSinkOperatorTest, SlidingRowsDoubleAvgIgnoresRoundingOfOutgoingRow) {
    const std::vector<double> data_vals {18014398509481984.0, 1.0, 1.0};
    const std::vector<double> expect_vals {18014398509481984.0, 9007199254740992.0, 1.0};
    Initialize(data_vals.size());
    create_operator(true, 1, "avg", {std::make_shared<DataTypeFloat64>()},
                    std::make_shared<DataTypeFloat64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeFloat64>());
    TAnalyticWindow temp_window;
    temp_window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_start;
    window_start.type = TAnalyticWindowBoundaryType::PRECEDING;
    window_start.__set_rows_offset_value(1);
    temp_window.__set_window_start(window_start);
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    temp_window.__set_window_end(window_end);
    create_window_type(true, true, temp_window);
    create_local_state();
    EXPECT_FALSE(sink_local_state->_support_incremental_calculate);

    {
        Block block = ColumnHelper::create_block<DataTypeFloat64>(data_vals);
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
    {
        Block block = ColumnHelper::create_block<DataTypeFloat64>({});
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeFloat64>(data_vals, expect_vals)))
                << block.dump_data();
    }
}

TEST_F(AnalyticSinkOperatorTest, SlidingRowsDoubleSumIgnoresRoundingOfOutgoingRow) {
    const std::vector<double> data_vals {18014398509481984.0, 1.0, 1.0};
    const std::vector<double> expect_vals {18014398509481984.0, 18014398509481984.0, 2.0};
    Initialize(data_vals.size());
    create_operator(true, 1, "sum", {std::make_shared<DataTypeFloat64>()},
                    std::make_shared<DataTypeFloat64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeFloat64>());
    TAnalyticWindow temp_window;
    temp_window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_start;
    window_start.type = TAnalyticWindowBoundaryType::PRECEDING;
    window_start.__set_rows_offset_value(1);
    temp_window.__set_window_start(window_start);
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    temp_window.__set_window_end(window_end);
    create_window_type(true, true, temp_window);
    create_local_state();
    EXPECT_FALSE(sink_local_state->_support_incremental_calculate);

    {
        Block block = ColumnHelper::create_block<DataTypeFloat64>(data_vals);
        auto st = sink->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.msg();
    }
    {
        Block block = ColumnHelper::create_block<DataTypeFloat64>({});
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeFloat64>(data_vals, expect_vals)))
                << block.dump_data();
    }
}

TEST_F(AnalyticSinkOperatorTest, AggFunction5) {
    int batch_size = 2;
    Initialize(batch_size);
    create_operator(true, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    TAnalyticWindow temp_window;
    temp_window.type = TAnalyticWindowType::RANGE;
    TAnalyticWindowBoundary window_start;
    window_start.type = TAnalyticWindowBoundaryType::PRECEDING;
    window_start.__set_rows_offset_value(1);
    temp_window.__set_window_start(window_start);
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    temp_window.__set_window_end(window_end);
    create_window_type(true, true, temp_window);
    create_local_state();
    // test with row_number agg function and has window: _get_next_for_unbounded_rows

    auto sink_data = [&](int row_count, bool eos) {
        std::vector<int64_t> data_vals;
        for (int i = 0; i < batch_size; i++) {
            data_vals.push_back(row_count + i);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>(data_vals);
        auto st = sink->sink(state.get(), &block, eos);
        EXPECT_TRUE(st.ok()) << st.msg();
    };

    {
        int row_count = 0;
        for (int i = 0; i < 5; i++) {
            sink_data(row_count, i == 4);
            row_count += batch_size;
        }
    }

    auto compare_block_result = [&](int row_count, std::vector<int64_t> data_vals,
                                    std::vector<int64_t> expect_vals) {
        std::vector<int64_t> expect_vals_tmp;
        std::vector<int64_t> data_vals_tmp;
        for (int i = 0; i < batch_size; i++) {
            data_vals_tmp.push_back(data_vals[i + row_count]);
            expect_vals_tmp.push_back(expect_vals[i + row_count]);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        std::cout << "source get from block is: \n" << block.dump_data() << std::endl;
        std::cout << "block for real result is: \n "
                  << ColumnHelper::create_block<DataTypeInt64>(data_vals_tmp, expect_vals_tmp)
                             .dump_data()
                  << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>(data_vals_tmp, expect_vals_tmp)));
    };

    {
        int row_count = 0;
        std::vector<int64_t> data_vals {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
        std::vector<int64_t> expect_vals {0, 1, 3, 5, 7, 9, 11, 13, 15, 17}; //sum
        for (int i = 0; i < 5; i++) {
            compare_block_result(row_count, data_vals, expect_vals);
            row_count += batch_size;
        }
        Block block2 = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos2 = false;
        auto st2 = source->get_block(state.get(), &block2, &eos2);
        EXPECT_TRUE(st2.ok()) << st2.msg();
        EXPECT_EQ(block2.rows(), 0);
        EXPECT_TRUE(eos2);
    }
    std::cout << "######### AggFunction with row_number test end #########" << std::endl;
}

TEST_F(AnalyticSinkOperatorTest, AggFunction6) {
    int batch_size = 1;
    Initialize(batch_size);
    create_operator(true, 1, "first_value", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(2, std::make_shared<DataTypeInt64>());
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_order_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
    TAnalyticWindow temp_window;
    temp_window.type = TAnalyticWindowType::ROWS;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    temp_window.__set_window_end(window_end);
    create_window_type(false, true, temp_window);
    create_local_state();
    // test with row_number agg function and has window: _get_next_for_unbounded_rows
    std::vector<int64_t> suppkey = {5,  5,  17, 17, 26, 26, 32, 32, 36, 36,
                                    40, 40, 41, 41, 51, 51, 87, 87, 93, 93};
    std::vector<int64_t> orderkey = {5, 5, 7, 7, 7, 7, 7, 7, 6, 6, 7, 7, 5, 5, 7, 7, 5, 5, 7, 7};
    std::vector<int64_t> quantity = {50, 50, 46, 46, 35, 35, 28, 28, 37, 37,
                                     38, 38, 26, 26, 12, 12, 15, 15, 9,  9};
    std::vector<int64_t> first_value_quantity_A = {50, 50, 46, 46, 35, 35, 28, 28, 37, 37,
                                                   38, 38, 26, 26, 12, 12, 15, 15, 9,  9};

    auto sink_data = [&](int row_count, bool eos) {
        std::vector<int64_t> col1, col2, col3;
        for (int i = 0; i < batch_size; i++) {
            col1.push_back(suppkey[row_count + i]);
            col2.push_back(orderkey[row_count + i]);
            col3.push_back(quantity[row_count + i]);
        }
        Block block;

        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col1));
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col2));
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col3));
        auto st = sink->sink(state.get(), &block, eos);
        EXPECT_TRUE(st.ok()) << st.msg();
    };

    {
        int row_count = 0;
        for (int i = 0; i < 5; i++) {
            sink_data(row_count, i == 4);
            row_count += batch_size;
        }
    }

    auto compare_block_result = [&](int row_count) {
        std::vector<int64_t> col1, col2, col3, expect_vals;
        for (int i = 0; i < batch_size; i++) {
            col1.push_back(suppkey[row_count + i]);
            col2.push_back(orderkey[row_count + i]);
            col3.push_back(quantity[row_count + i]);
            expect_vals.push_back(first_value_quantity_A[row_count + i]);
        }

        Block block;
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({}));
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({}));
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({}));
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({}));
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        std::cout << "source get from block is: \n" << block.dump_data() << std::endl;

        Block result_block;
        result_block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col1));
        result_block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col2));
        result_block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col3));
        result_block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(expect_vals));
        std::cout << "block for real result is: \n " << result_block.dump_data() << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(block, result_block));
    };

    {
        int row_count = 0;
        std::vector<int64_t> data_vals {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
        std::vector<int64_t> expect_vals {0, 0, 1, 2, 3, 4, 5, 6, 7, 8}; //sum
        for (int i = 0; i < 5; i++) {
            compare_block_result(row_count);
            row_count += batch_size;
        }
        Block block2 = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos2 = false;
        auto st2 = source->get_block(state.get(), &block2, &eos2);
        EXPECT_TRUE(st2.ok()) << st2.msg();
        EXPECT_EQ(block2.rows(), 0);
        EXPECT_TRUE(eos2);
    }
    std::cout << "######### AggFunction with row_number test end #########" << std::endl;
}

TEST_F(AnalyticSinkOperatorTest, AggFunction7) {
    int batch_size = 2;
    Initialize(batch_size);
    create_operator(true, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_order_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    TAnalyticWindow temp_window;
    temp_window.type = TAnalyticWindowType::RANGE;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    temp_window.__set_window_end(window_end);
    create_window_type(false, true, temp_window);
    sink->_has_range_window = true;

    create_local_state();

    auto sink_data = [&](int row_count, bool eos) {
        std::vector<int64_t> data_vals;
        for (int i = 0; i < batch_size; i++) {
            data_vals.push_back(row_count + i);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>(data_vals);
        auto st = sink->sink(state.get(), &block, eos);
        EXPECT_TRUE(st.ok()) << st.msg();
    };

    {
        int row_count = 0;
        for (int i = 0; i < 5; i++) {
            sink_data(row_count, i == 4);
            row_count += batch_size;
        }
    }

    auto compare_block_result = [&](int row_count, std::vector<int64_t> data_vals,
                                    std::vector<int64_t> expect_vals) {
        std::vector<int64_t> expect_vals_tmp;
        std::vector<int64_t> data_vals_tmp;
        for (int i = 0; i < batch_size; i++) {
            data_vals_tmp.push_back(data_vals[i + row_count]);
            expect_vals_tmp.push_back(expect_vals[i + row_count]);
        }
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        std::cout << "source get from block is: \n" << block.dump_data() << std::endl;
        std::cout << "block for real result is: \n "
                  << ColumnHelper::create_block<DataTypeInt64>(data_vals_tmp, expect_vals_tmp)
                             .dump_data()
                  << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt64>(data_vals_tmp, expect_vals_tmp)));
    };

    {
        int row_count = 0;
        std::vector<int64_t> data_vals {0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
        std::vector<int64_t> expect_vals {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}; //sum
        for (int i = 0; i < 5; i++) {
            compare_block_result(row_count, data_vals, expect_vals);
            row_count += batch_size;
        }
        Block block2 = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos2 = false;
        auto st2 = source->get_block(state.get(), &block2, &eos2);
        EXPECT_TRUE(st2.ok()) << st2.msg();
        EXPECT_EQ(block2.rows(), 0);
        EXPECT_TRUE(eos2);
    }
    Status exec_status = Status::OK();
    auto st = sink_local_state->close(state.get(), exec_status);
    EXPECT_TRUE(st.ok());
    st = source_local_state->close(state.get());
    EXPECT_TRUE(st.ok());
    std::cout << "######### AggFunction with row_number test end #########" << std::endl;
}

// range between is not support by FE, shouldn't consider this test
TEST_F(AnalyticSinkOperatorTest, AggFunction8) {
    int batch_size = 1;
    Initialize(batch_size);
    create_operator(true, 1, "sum", {std::make_shared<DataTypeInt64>()},
                    std::make_shared<DataTypeInt64>());
    sink->_agg_expr_ctxs.resize(1);
    sink->_agg_expr_ctxs[0] =
            MockSlotRef::create_mock_contexts(2, std::make_shared<DataTypeInt64>());
    sink->_partition_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    sink->_order_by_eq_expr_ctxs =
            MockSlotRef::create_mock_contexts(1, std::make_shared<DataTypeInt64>());
    sink->_range_between_expr_ctxs = MockSlotRef::create_mock_contexts(
            {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()});
    TAnalyticWindow temp_window;
    temp_window.type = TAnalyticWindowType::RANGE;
    TAnalyticWindowBoundary window_end;
    window_end.type = TAnalyticWindowBoundaryType::CURRENT_ROW;
    temp_window.__set_window_end(window_end);
    create_window_type(true, true, temp_window);
    sink->_has_range_window = true;
    create_local_state();
    // test with row_number agg function and has window: _get_next_for_unbounded_rows
    std::vector<int64_t> suppkey = {5,  5,  17, 17, 26, 26, 32, 32, 36, 36,
                                    40, 40, 41, 41, 51, 51, 87, 87, 93, 93};
    std::vector<int64_t> orderkey = {5, 5, 7, 7, 7, 7, 7, 7, 6, 6, 7, 7, 5, 5, 7, 7, 5, 5, 7, 7};
    std::vector<int64_t> quantity = {50, 50, 46, 46, 35, 35, 28, 28, 37, 37,
                                     38, 38, 26, 26, 12, 12, 15, 15, 9,  9};
    std::vector<int64_t> first_value_quantity_A = {100, 100, 0,  92, 35, 35, 28, 28, 37, 37,
                                                   38,  38,  26, 26, 12, 12, 15, 15, 9,  9};

    auto sink_data = [&](int row_count, bool eos) {
        std::vector<int64_t> col1, col2, col3;
        for (int i = 0; i < batch_size; i++) {
            col1.push_back(suppkey[row_count + i]);
            col2.push_back(orderkey[row_count + i]);
            col3.push_back(quantity[row_count + i]);
        }
        Block block;

        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col1));
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col2));
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col3));
        auto st = sink->sink(state.get(), &block, eos);
        EXPECT_TRUE(st.ok()) << st.msg();
    };

    {
        int row_count = 0;
        for (int i = 0; i < 5; i++) {
            sink_data(row_count, i == 4);
            row_count += batch_size;
        }
    }

    auto compare_block_result = [&](int row_count) {
        std::vector<int64_t> col1, col2, col3, expect_vals;
        for (int i = 0; i < batch_size; i++) {
            col1.push_back(suppkey[row_count + i]);
            col2.push_back(orderkey[row_count + i]);
            col3.push_back(quantity[row_count + i]);
            expect_vals.push_back(first_value_quantity_A[row_count + i]);
        }

        Block block;
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({}));
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({}));
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({}));
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>({}));
        bool eos = false;
        auto st = source->get_block(state.get(), &block, &eos);
        EXPECT_TRUE(st.ok()) << st.msg();
        std::cout << "source get from block is: \n" << block.dump_data() << std::endl;

        Block result_block;
        result_block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col1));
        result_block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col2));
        result_block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col3));
        result_block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(expect_vals));
        std::cout << "block for real result is: \n " << result_block.dump_data() << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(block, result_block));
    };

    {
        int row_count = 0;
        for (int i = 0; i < 5; i++) {
            compare_block_result(row_count);
            row_count += batch_size;
        }
        Block block2 = ColumnHelper::create_block<DataTypeInt64>({});
        bool eos2 = false;
        auto st2 = source->get_block(state.get(), &block2, &eos2);
        EXPECT_TRUE(st2.ok()) << st2.msg();
        EXPECT_EQ(block2.rows(), 0);
        EXPECT_TRUE(eos2);
    }
    std::cout << "######### AggFunction with row_number test end #########" << std::endl;
}

} // namespace doris
