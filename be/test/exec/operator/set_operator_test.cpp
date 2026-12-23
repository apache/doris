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

#include <algorithm>
#include <cmath>
#include <limits>
#include <memory>
#include <vector>

#include "core/block/block.h"
#include "core/data_type/data_type_number.h"
#include "exec/operator/operator_helper.h"
#include "exec/operator/set_probe_sink_operator.h"
#include "exec/operator/set_sink_operator.h"
#include "exec/operator/set_source_operator.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_literal_expr.h"
#include "testutil/mock/mock_slot_ref.h"
namespace doris {

template <bool is_intersect>
struct MockSetSourceOperatorX : public SetSourceOperatorX<is_intersect> {
    MockSetSourceOperatorX(int child_size, DataTypes types, ObjectPool* pool)
            : SetSourceOperatorX<is_intersect>(child_size), _mock_row_descriptor(types, pool) {
        this->_row_descriptor = _mock_row_descriptor;
    }
    MockRowDescriptor _mock_row_descriptor;
};

template <bool is_intersect>
struct SetOperatorTest : public ::testing::Test {
    void SetUp() override {
        state = std::make_shared<MockRuntimeState>();
        state->_batch_size = 5;
    }

    void init_op(int child_size, DataTypes output_type) {
        source_op.reset(new MockSetSourceOperatorX<is_intersect>(child_size, output_type, &pool));

        for (int i = 0; i < child_size; i++) {
            if (i == 0) {
                sink_op.reset(new SetSinkOperatorX<is_intersect>(child_size));
            } else {
                probe_sink_ops.push_back(std::make_shared<SetProbeSinkOperatorX<is_intersect>>(i));
                states.push_back(std::make_shared<MockRuntimeState>());
            }
        }
    }

    void init_nullable_int64(int children) {
        DataTypes types {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())};
        init_op(children, types);
        sink_op->_child_exprs = MockSlotRef::create_mock_contexts(types);
        for (auto& probe : probe_sink_ops) {
            probe->_child_exprs = MockSlotRef::create_mock_contexts(types);
        }
        init_local_state();
    }

    void init_local_state() {
        auto source_local_state_uptr =
                std::make_unique<SetSourceLocalState<is_intersect>>(state.get(), source_op.get());
        source_local_state = source_local_state_uptr.get();

        auto sink_local_state_uptr =
                std::make_unique<SetSinkLocalState<is_intersect>>(sink_op.get(), state.get());
        sink_local_state = sink_local_state_uptr.get();

        shared_state_sptr = sink_op->create_shared_state();

        EXPECT_TRUE(shared_state_sptr);

        {
            LocalStateInfo info {.parent_profile = &profile,
                                 .scan_ranges = {},
                                 .shared_state = shared_state_sptr.get(),
                                 .shared_state_map = {},
                                 .task_idx = 0};
            EXPECT_TRUE(source_local_state->init(state.get(), info));
            state->resize_op_id_to_local_state(-100);
            state->emplace_local_state(source_op->operator_id(),
                                       std::move(source_local_state_uptr));
        }

        {
            LocalSinkStateInfo info {.task_idx = 0,
                                     .parent_profile = &profile,
                                     .sender_id = 0,
                                     .shared_state = shared_state_sptr.get(),
                                     .shared_state_map = {},
                                     .tsink = TDataSink {}};
            EXPECT_TRUE(sink_local_state->init(state.get(), info));
            state->emplace_sink_local_state(sink_op->operator_id(),
                                            std::move(sink_local_state_uptr));
            EXPECT_TRUE(sink_local_state->open(state.get()));
        }

        for (int i = 0; i < probe_sink_ops.size(); i++) {
            auto fake_shared_state = probe_sink_ops[i]->create_shared_state();

            EXPECT_FALSE(fake_shared_state);

            auto probe_sink_local_state_uptr =
                    std::make_unique<SetProbeSinkLocalState<is_intersect>>(probe_sink_ops[i].get(),
                                                                           states[i].get());
            probe_sink_local_state.push_back(probe_sink_local_state_uptr.get());
            LocalSinkStateInfo info {.task_idx = 0,
                                     .parent_profile = &profile,
                                     .sender_id = 0,
                                     .shared_state = shared_state_sptr.get(),
                                     .shared_state_map = {},
                                     .tsink = TDataSink {}};
            EXPECT_TRUE(probe_sink_local_state[i]->init(states[i].get(), info));
            states[i]->emplace_sink_local_state(probe_sink_ops[i]->operator_id(),
                                                std::move(probe_sink_local_state_uptr));
            EXPECT_TRUE(probe_sink_local_state[i]->open(states[i].get()));
        }

        { EXPECT_TRUE(source_local_state->open(state.get())); }

        shared_state = source_local_state->_shared_state;
    }

    std::shared_ptr<MockSetSourceOperatorX<is_intersect>> source_op;
    SetSourceLocalState<is_intersect>* source_local_state;

    std::shared_ptr<MockRuntimeState> state;

    RuntimeProfile profile {""};

    ObjectPool pool;

    std::shared_ptr<SetSinkOperatorX<is_intersect>> sink_op;
    SetSinkLocalState<is_intersect>* sink_local_state;

    std::vector<std::shared_ptr<SetProbeSinkOperatorX<is_intersect>>> probe_sink_ops;
    std::vector<SetProbeSinkLocalState<is_intersect>*> probe_sink_local_state;
    std::vector<std::shared_ptr<MockRuntimeState>> states;

    std::shared_ptr<BasicSharedState> shared_state_sptr;

    SetSharedState* shared_state;
};

struct IntersectOperatorTest : public SetOperatorTest<true> {};
struct ExceptOperatorTest : public SetOperatorTest<false> {};
TEST_F(IntersectOperatorTest, test_all_const_expr) {
    init_op(2, {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>(),
                std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()});
    auto const_exprs = MockLiteral::create_const<DataTypeInt64>({1, 10, 100, 1000}, 3);
    sink_op->_child_exprs = const_exprs;
    probe_sink_ops[0]->_child_exprs = const_exprs;

    init_local_state();

    EXPECT_EQ(shared_state->probe_finished_children_dependency.size(), 2);
    EXPECT_EQ(probe_sink_local_state[0]->dependencies().size(), 1);
    EXPECT_TRUE(OperatorHelper::is_ready(sink_local_state->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[0]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(source_local_state->dependencies()));

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({114514, 2, 3});
        EXPECT_TRUE(sink_op->sink(state.get(), &block, true));
    }

    EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[0]->dependencies()));

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({114514, 2, 3});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    {
        Block block;
        bool eos = false;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));

        EXPECT_TRUE(ColumnHelper::block_equal(
                block, Block {ColumnHelper::create_column_with_name<DataTypeInt64>({1}),
                              ColumnHelper::create_column_with_name<DataTypeInt64>({10}),
                              ColumnHelper::create_column_with_name<DataTypeInt64>({100}),
                              ColumnHelper::create_column_with_name<DataTypeInt64>({1000})}));
    }
}

TEST_F(ExceptOperatorTest, test_all_const_expr) {
    init_op(2, {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>(),
                std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()});
    auto const_exprs = MockLiteral::create_const<DataTypeInt64>({1, 10, 100, 1000}, 3);
    sink_op->_child_exprs = const_exprs;
    probe_sink_ops[0]->_child_exprs = const_exprs;

    init_local_state();

    EXPECT_EQ(shared_state->probe_finished_children_dependency.size(), 2);
    EXPECT_EQ(probe_sink_local_state[0]->dependencies().size(), 1);
    EXPECT_TRUE(OperatorHelper::is_ready(sink_local_state->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[0]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(source_local_state->dependencies()));

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({114514, 2, 3});
        EXPECT_TRUE(sink_op->sink(state.get(), &block, true));
    }

    EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[0]->dependencies()));

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({114514, 2, 3});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    {
        Block block;
        bool eos = false;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));
        EXPECT_TRUE(block.empty());
    }
}

TEST_F(IntersectOperatorTest, test_build_not_ignore_null) {
    init_op(2, {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});

    sink_op->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});
    probe_sink_ops[0]->_child_exprs = MockSlotRef::create_mock_contexts(
            DataTypes {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});

    init_local_state();

    EXPECT_EQ(shared_state->probe_finished_children_dependency.size(), 2);
    EXPECT_EQ(probe_sink_local_state[0]->dependencies().size(), 1);
    EXPECT_TRUE(OperatorHelper::is_ready(sink_local_state->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[0]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(source_local_state->dependencies()));

    EXPECT_EQ(shared_state->build_not_ignore_null.size(), 1);
    EXPECT_EQ(shared_state->build_not_ignore_null[0], true);

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        EXPECT_TRUE(sink_op->sink(state.get(), &block, true));
    }

    EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[0]->dependencies()));

    {
        Block block = ColumnHelper::create_nullable_block<DataTypeInt64>(
                {0, 0, 0, 2, 4}, {true, true, true, false, false});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    {
        Block block;
        bool eos = false;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));

        std::cout << block.dump_data() << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal_with_sort(
                block, ColumnHelper::create_nullable_block<DataTypeInt64>({2, 4}, {false, false})));
    }
}

TEST_F(IntersectOperatorTest, test_output_null) {
    init_op(2, {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});

    sink_op->_child_exprs = MockSlotRef::create_mock_contexts(
            DataTypes {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});
    probe_sink_ops[0]->_child_exprs = MockSlotRef::create_mock_contexts(
            DataTypes {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});

    init_local_state();

    EXPECT_EQ(shared_state->probe_finished_children_dependency.size(), 2);
    EXPECT_EQ(probe_sink_local_state[0]->dependencies().size(), 1);
    EXPECT_TRUE(OperatorHelper::is_ready(sink_local_state->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[0]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(source_local_state->dependencies()));

    {
        Block block = ColumnHelper::create_nullable_block<DataTypeInt64>(
                {1, 2, 3, 2, 4}, {true, false, false, false, false});
        EXPECT_TRUE(sink_op->sink(state.get(), &block, true));
    }

    EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[0]->dependencies()));

    {
        Block block = ColumnHelper::create_nullable_block<DataTypeInt64>(
                {10000, 0, 0, 2, 4}, {true, true, true, false, false});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    {
        Block block;
        bool eos = false;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));

        std::cout << block.dump_data() << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal_with_sort(
                block, ColumnHelper::create_nullable_block<DataTypeInt64>({2, 4, 0},
                                                                          {false, false, true})));
    }
}

TEST_F(ExceptOperatorTest, test_build_not_ignore_null) {
    init_op(2, {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});

    sink_op->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});
    probe_sink_ops[0]->_child_exprs = MockSlotRef::create_mock_contexts(
            DataTypes {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});

    init_local_state();

    EXPECT_EQ(shared_state->probe_finished_children_dependency.size(), 2);
    EXPECT_EQ(probe_sink_local_state[0]->dependencies().size(), 1);
    EXPECT_TRUE(OperatorHelper::is_ready(sink_local_state->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[0]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(source_local_state->dependencies()));

    EXPECT_EQ(shared_state->build_not_ignore_null.size(), 1);
    EXPECT_EQ(shared_state->build_not_ignore_null[0], true);

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        EXPECT_TRUE(sink_op->sink(state.get(), &block, true));
    }

    EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[0]->dependencies()));

    {
        Block block = ColumnHelper::create_nullable_block<DataTypeInt64>(
                {0, 0, 0, 2, 4}, {true, true, true, false, false});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    {
        Block block;
        bool eos = false;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));

        std::cout << block.dump_data() << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal_with_sort(
                block, ColumnHelper::create_nullable_block<DataTypeInt64>({1, 3, 5},
                                                                          {false, false, false})));
    }
}

TEST_F(ExceptOperatorTest, test_output_null_batsh_size) {
    init_op(2, {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});

    state->_batch_size = 3; // set batch size to 3
    sink_op->_child_exprs = MockSlotRef::create_mock_contexts(
            DataTypes {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});
    probe_sink_ops[0]->_child_exprs = MockSlotRef::create_mock_contexts(
            DataTypes {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});

    init_local_state();

    {
        Block block = ColumnHelper::create_nullable_block<DataTypeInt64>(
                {1, 2, 3, 4}, {false, false, false, true});
        EXPECT_TRUE(sink_op->sink(state.get(), &block, true));
    }

    {
        Block block = ColumnHelper::create_nullable_block<DataTypeInt64>({}, {});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    {
        bool eos = false;
        Block block;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));
        DCHECK_EQ(eos, false);
        EXPECT_EQ(block.rows(), 3);
        block.clear();
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));
        DCHECK_EQ(eos, true);
        EXPECT_EQ(block.rows(), 1);
    }
}

TEST_F(ExceptOperatorTest, test_mem_reuse_with_shared_output_column) {
    state->_batch_size = 2;
    init_op(2, {std::make_shared<DataTypeInt64>()});

    sink_op->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});
    probe_sink_ops[0]->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});

    init_local_state();

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3});
        auto st = sink_op->sink(state.get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.to_string();
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({});
        auto st = probe_sink_ops[0]->sink(states[0].get(), &block, true);
        EXPECT_TRUE(st.ok()) << st.to_string();
    }

    Block output {ColumnHelper::create_column_with_name<DataTypeInt64>({})};
    auto old_output_column = output.get_by_position(0).column;

    bool eos = false;
    std::vector<int64_t> values;
    while (!eos) {
        auto st = source_op->get_block(state.get(), &output, &eos);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_GT(output.rows(), 0);

        const auto& column = output.get_by_position(0).column;
        for (size_t i = 0; i < column->size(); ++i) {
            values.push_back(column->get_int(i));
        }
        if (!eos) {
            output.clear_column_data();
        }
    }

    EXPECT_EQ(old_output_column->size(), 0);
    std::sort(values.begin(), values.end());
    EXPECT_EQ(values, std::vector<int64_t>({1, 2, 3}));
}

TEST_F(IntersectOperatorTest, test_sink_large_string_data_over_4g) {
    // Test that SetSinkOperatorX can handle string data exceeding 4GB total size.
    // This exercises the convert_column_if_overflow path in _process_build_block.
    init_op(2, {std::make_shared<DataTypeString>()});

    sink_op->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeString>()});
    probe_sink_ops[0]->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeString>()});

    init_local_state();

    // Create a large string (~1MB each) and insert enough rows to exceed 4GB total.
    // We need total string data > 4GB to trigger ColumnString offset overflow
    // and exercise the convert_column_if_overflow path in _process_build_block.
    const size_t large_str_size = 1 * 1024 * 1024; // 1MB per string
    const size_t num_rows = 4200;                  // ~4.1GB total
    std::string large_str(large_str_size, 'x');

    auto string_type = std::make_shared<DataTypeString>();

    // Build a block with large strings and sink in batches (non-eos), then send eos.
    const size_t rows_per_batch = 500;
    for (size_t batch_start = 0; batch_start < num_rows; batch_start += rows_per_batch) {
        size_t current_batch_size = std::min(rows_per_batch, num_rows - batch_start);

        auto col = string_type->create_column();
        for (size_t i = 0; i < current_batch_size; i++) {
            // Make each string slightly different to avoid dedup in hash table.
            // Modify large_str in-place, insert, then restore to avoid copying 1MB per row.
            auto suffix = std::to_string(batch_start + i);
            // Save original bytes
            char saved[32];
            std::memcpy(saved, large_str.data(), suffix.size());
            // Stamp the suffix
            std::memcpy(large_str.data(), suffix.data(), suffix.size());
            col->insert_data(large_str.data(), large_str.size());
            // Restore original bytes
            std::memcpy(large_str.data(), saved, suffix.size());
        }

        Block block;
        block.insert({std::move(col), string_type, "col0"});

        bool is_last = (batch_start + rows_per_batch >= num_rows);
        auto st = sink_op->sink(state.get(), &block, is_last);
        EXPECT_TRUE(st.ok()) << st.to_string();
    }

    // Verify hash table was built successfully
    EXPECT_EQ(shared_state->get_hash_table_size(), num_rows);

    // Now probe with a small subset to verify correctness
    {
        auto col = string_type->create_column();
        // Insert string matching row 0
        auto suffix = std::to_string(0);
        char saved[32];
        std::memcpy(saved, large_str.data(), suffix.size());
        std::memcpy(large_str.data(), suffix.data(), suffix.size());
        col->insert_data(large_str.data(), large_str.size());
        std::memcpy(large_str.data(), saved, suffix.size());

        Block block;
        block.insert({std::move(col), string_type, "col0"});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    // Read from source - for INTERSECT, should get the one matching row
    {
        Block block;
        bool eos = false;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));
        EXPECT_EQ(block.rows(), 1);
    }
}

TEST_F(ExceptOperatorTest, test_sink_large_string_data_over_4g) {
    // Test that SetSinkOperatorX (EXCEPT) can handle string data exceeding 4GB total size.
    init_op(2, {std::make_shared<DataTypeString>()});

    sink_op->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeString>()});
    probe_sink_ops[0]->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeString>()});

    init_local_state();

    auto string_type = std::make_shared<DataTypeString>();
    const size_t large_str_size = 1 * 1024 * 1024; // 1MB per string
    const size_t num_rows = 4200;                  // ~4.1GB total
    std::string large_str(large_str_size, 'y');

    const size_t rows_per_batch = 100;
    for (size_t batch_start = 0; batch_start < num_rows; batch_start += rows_per_batch) {
        size_t current_batch_size = std::min(rows_per_batch, num_rows - batch_start);

        auto col = string_type->create_column();
        for (size_t i = 0; i < current_batch_size; i++) {
            auto suffix = std::to_string(batch_start + i);
            char saved[32];
            std::memcpy(saved, large_str.data(), suffix.size());
            std::memcpy(large_str.data(), suffix.data(), suffix.size());
            col->insert_data(large_str.data(), large_str.size());
            std::memcpy(large_str.data(), saved, suffix.size());
        }

        Block block;
        block.insert({std::move(col), string_type, "col0"});

        bool is_last = (batch_start + rows_per_batch >= num_rows);
        auto st = sink_op->sink(state.get(), &block, is_last);
        EXPECT_TRUE(st.ok()) << st.to_string();
    }

    EXPECT_EQ(shared_state->get_hash_table_size(), num_rows);

    // Probe with empty block - EXCEPT should return all rows
    {
        Block block;
        block.insert({string_type->create_column(), string_type, "col0"});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    // Read from source - for EXCEPT with empty probe, should get all build rows
    {
        size_t total_rows = 0;
        bool eos = false;
        while (!eos) {
            Block block;
            EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));
            total_rows += block.rows();
        }
        EXPECT_EQ(total_rows, num_rows);
    }
}

TEST_F(IntersectOperatorTest, test_extract_probe_column) {
    init_op(2, {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()),
                std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});

    sink_op->_child_exprs = MockSlotRef::create_mock_contexts(
            DataTypes {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()),
                       std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>())});
    probe_sink_ops[0]->_child_exprs = MockSlotRef::create_mock_contexts(
            DataTypes {std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt64>()),
                       std::make_shared<DataTypeInt64>()});

    init_local_state();

    {
        Block block {ColumnHelper::create_nullable_column_with_name<DataTypeInt64>({1}, {false}),
                     ColumnHelper::create_nullable_column_with_name<DataTypeInt64>({1}, {false})};
        EXPECT_TRUE(sink_op->sink(state.get(), &block, true));
    }

    {
        Block block {ColumnHelper::create_column_with_name<DataTypeInt64>({1}),
                     ColumnHelper::create_nullable_column_with_name<DataTypeInt64>({1}, {false})};
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    {
        Block block;
        bool eos = false;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));
        std::cout << block.dump_data() << std::endl;
        EXPECT_EQ(block.rows(), 1);
    }
}

TEST_F(IntersectOperatorTest, FloatingKeysMatchWithoutRewritingBuildRows) {
    DataTypes types {std::make_shared<DataTypeFloat64>()};
    init_op(3, types);
    sink_op->_child_exprs = MockSlotRef::create_mock_contexts(types);
    for (auto& probe : probe_sink_ops) {
        probe->_child_exprs = MockSlotRef::create_mock_contexts(types);
    }
    init_local_state();

    const double nan = std::numeric_limits<double>::quiet_NaN();
    auto build = ColumnHelper::create_block<DataTypeFloat64>({-0.0, -nan, 0.0, nan, 1.0});
    ASSERT_TRUE(sink_op->sink(state.get(), &build, true));
    EXPECT_EQ(shared_state->get_hash_table_size(), 3);
    for (size_t i = 0; i < probe_sink_ops.size(); ++i) {
        auto probe = ColumnHelper::create_block<DataTypeFloat64>({nan, 0.0, nan});
        ASSERT_TRUE(probe_sink_ops[i]->sink(states[i].get(), &probe, true));
    }

    Block result;
    bool eos = false;
    ASSERT_TRUE(source_op->get_block(state.get(), &result, &eos));
    ASSERT_EQ(result.rows(), 2);
    const auto& column = *result.get_by_position(0).column;
    const auto first = column[0].get<TYPE_DOUBLE>();
    const auto second = column[1].get<TYPE_DOUBLE>();
    EXPECT_TRUE(std::signbit(first));
    EXPECT_TRUE(std::signbit(second));
    EXPECT_NE(std::isnan(first), std::isnan(second));
}

TEST_F(IntersectOperatorTest, RefreshClearsMatchesAfterShrinkingAndReusingTable) {
    ASSERT_NO_FATAL_FAILURE(init_nullable_int64(4));
    auto build = ColumnHelper::create_nullable_block<DataTypeInt64>({0, 1, 2, 3},
                                                                    {true, false, false, false});
    ASSERT_TRUE(sink_op->sink(state.get(), &build, true));

    // Drop 1 on the first probe. The second matches every surviving key, so
    // it keeps the table. Both refreshes must reset the NULL and ordinary slots.
    for (size_t i = 0; i < 2; ++i) {
        auto probe =
                ColumnHelper::create_nullable_block<DataTypeInt64>({9, 2, 3}, {true, false, false});
        ASSERT_TRUE(probe_sink_ops[i]->sink(states[i].get(), &probe, true));
        ASSERT_EQ(3, shared_state->get_hash_table_size());
        EXPECT_EQ(3, probe_sink_local_state[i]->_valid_element_in_hash_table->value());
        EXPECT_EQ(0, shared_state->valid_element_in_hash_tbl);
    }
    auto last = ColumnHelper::create_nullable_block<DataTypeInt64>({2}, {false});
    ASSERT_TRUE(probe_sink_ops[2]->sink(states[2].get(), &last, true));

    Block result;
    bool eos = false;
    ASSERT_TRUE(source_op->get_block(state.get(), &result, &eos));
    EXPECT_TRUE(eos);
    EXPECT_TRUE(ColumnHelper::block_equal_with_sort(
            result, ColumnHelper::create_nullable_block<DataTypeInt64>({2}, {false})));
}

TEST_F(ExceptOperatorTest, ShrinkKeepsUnmatchedNullForNextChild) {
    ASSERT_NO_FATAL_FAILURE(init_nullable_int64(4));
    auto build = ColumnHelper::create_nullable_block<DataTypeInt64>(
            {0, 1, 2, 3, 4, 5, 6, 7, 8},
            {true, false, false, false, false, false, false, false, false});
    ASSERT_TRUE(sink_op->sink(state.get(), &build, true));

    // Keep the first table and its marks. The next child repeats 4 and removes
    // three more keys, leaving two of nine below the one-quarter threshold.
    auto first = ColumnHelper::create_nullable_block<DataTypeInt64>({1, 2, 3, 4},
                                                                    {false, false, false, false});
    ASSERT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &first, true));
    EXPECT_EQ(9, shared_state->get_hash_table_size());
    EXPECT_EQ(5, probe_sink_local_state[0]->_valid_element_in_hash_table->value());
    auto second = ColumnHelper::create_nullable_block<DataTypeInt64>({4, 5, 6, 7},
                                                                     {false, false, false, false});
    ASSERT_TRUE(probe_sink_ops[1]->sink(states[1].get(), &second, true));
    EXPECT_EQ(2, probe_sink_local_state[1]->_valid_element_in_hash_table->value());
    ASSERT_EQ(2, shared_state->get_hash_table_size());
    auto last = ColumnHelper::create_nullable_block<DataTypeInt64>({8}, {false});
    ASSERT_TRUE(probe_sink_ops[2]->sink(states[2].get(), &last, true));

    Block result;
    bool eos = false;
    ASSERT_TRUE(source_op->get_block(state.get(), &result, &eos));
    EXPECT_TRUE(eos);
    EXPECT_TRUE(ColumnHelper::block_equal_with_sort(
            result, ColumnHelper::create_nullable_block<DataTypeInt64>({0}, {true})));
}

TEST_F(IntersectOperatorTest, test_refresh_hash_table) {
    init_op(3, {std::make_shared<DataTypeInt64>()});

    sink_op->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});
    probe_sink_ops[0]->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});

    probe_sink_ops[1]->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});

    init_local_state();

    EXPECT_TRUE(OperatorHelper::is_ready(sink_local_state->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[0]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[1]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(source_local_state->dependencies()));

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        EXPECT_TRUE(sink_op->sink(state.get(), &block, true));
    }

    {
        EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[0]->dependencies()));
        Block block = ColumnHelper::create_block<DataTypeInt64>({3, 4, 5});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    {
        EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[1]->dependencies()));
        Block block = ColumnHelper::create_block<DataTypeInt64>({4, 5});
        EXPECT_TRUE(probe_sink_ops[1]->sink(states[1].get(), &block, true));
    }

    {
        EXPECT_TRUE(OperatorHelper::is_ready(source_local_state->dependencies()));
        Block block;
        bool eos = false;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));
        EXPECT_TRUE(ColumnHelper::block_equal_with_sort(
                block, ColumnHelper::create_block<DataTypeInt64>({4, 5})));
    }
}

TEST_F(IntersectOperatorTest, test_refresh_hash_table_is_need_shrink) {
    init_op(3, {std::make_shared<DataTypeInt64>()});

    sink_op->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});
    probe_sink_ops[0]->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});

    probe_sink_ops[1]->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});

    init_local_state();

    EXPECT_TRUE(OperatorHelper::is_ready(sink_local_state->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[0]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[1]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(source_local_state->dependencies()));

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        EXPECT_TRUE(sink_op->sink(state.get(), &block, true));
    }

    {
        EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[0]->dependencies()));
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    {
        EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[1]->dependencies()));
        Block block = ColumnHelper::create_block<DataTypeInt64>({4, 5});
        EXPECT_TRUE(probe_sink_ops[1]->sink(states[1].get(), &block, true));
    }

    {
        EXPECT_TRUE(OperatorHelper::is_ready(source_local_state->dependencies()));
        Block block;
        bool eos = false;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));
        EXPECT_TRUE(ColumnHelper::block_equal_with_sort(
                block, ColumnHelper::create_block<DataTypeInt64>({4, 5})));
    }
}

TEST_F(ExceptOperatorTest, test_refresh_hash_table) {
    init_op(3, {std::make_shared<DataTypeInt64>()});

    sink_op->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});
    probe_sink_ops[0]->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});

    probe_sink_ops[1]->_child_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt64>()});

    init_local_state();

    EXPECT_TRUE(OperatorHelper::is_ready(sink_local_state->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[0]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(probe_sink_local_state[1]->dependencies()));
    EXPECT_TRUE(OperatorHelper::is_block(source_local_state->dependencies()));

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5, 6, 7, 8, 9, 10});
        EXPECT_TRUE(sink_op->sink(state.get(), &block, true));
    }

    {
        EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[0]->dependencies()));
        Block block = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4, 5, 6, 7, 8, 9});
        EXPECT_TRUE(probe_sink_ops[0]->sink(states[0].get(), &block, true));
    }

    {
        EXPECT_TRUE(OperatorHelper::is_ready(probe_sink_local_state[1]->dependencies()));
        Block block = ColumnHelper::create_block<DataTypeInt64>({10});
        EXPECT_TRUE(probe_sink_ops[1]->sink(states[1].get(), &block, true));
    }

    {
        EXPECT_TRUE(OperatorHelper::is_ready(source_local_state->dependencies()));
        Block block;
        bool eos = false;
        EXPECT_TRUE(source_op->get_block(state.get(), &block, &eos));
        EXPECT_TRUE(block.empty());
    }
}
} // namespace doris
