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

#include "exec/operator/table_function_operator.h"

#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>

#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/exception.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "exec/operator/aggregation_sink_operator.h"
#include "exec/operator/operator_helper.h"
#include "exec/pipeline/pipeline.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exec/pipeline/pipeline_task.h"
#include "exprs/aggregate/aggregate_function_count.h"
#include "exprs/function/array/function_array_utils.h"
#include "exprs/vectorized_agg_fn.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "testutil/column_helper.h"
#include "testutil/creators.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_literal_expr.h"
#include "testutil/mock/mock_operators.h"
#include "testutil/mock/mock_slot_ref.h"

namespace doris {

static MutableColumnPtr create_nullable_nested_array_column(MutableColumnPtr nested,
                                                            MutableColumnPtr offsets) {
    return ColumnArray::create(make_nullable(std::move(nested)), std::move(offsets));
}

class MockTableFunctionChildOperator : public OperatorXBase {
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

struct MockTableFunctionOperatorX : public TableFunctionOperatorX {
    MockTableFunctionOperatorX() = default;
    void set_mock_row_desc(std::unique_ptr<MockRowDescriptor> row_desc) {
        _mock_row_descriptor = std::move(row_desc);
        _row_descriptor = *_mock_row_descriptor;
    }
    std::unique_ptr<MockRowDescriptor> _mock_row_descriptor;
};

class MockTableFunction : public TableFunction {
public:
    MockTableFunction() = default;
    ~MockTableFunction() override = default;

    Status process_init(Block* block, RuntimeState* state) override {
        std::cout << "process_init" << std::endl;
        return Status::OK();
    }
    void process_row(size_t row_idx) override {
        std::cout << "process_row" << std::endl;

        _cur_size = 5;
    }
    void process_close() override {}
    void get_same_many_values(MutableColumnPtr& column, int length) override {
        std::cout << "get_same_many_values" << std::endl;
        column->insert_many_defaults(length);
    }
    int get_value(MutableColumnPtr& column, int max_step) override {
        std::cout << "get_value" << std::endl;
        max_step = std::min(max_step, (int)(_cur_size - _cur_offset));
        column->insert_many_defaults(max_step);
        forward(max_step);
        return max_step;
    }
};

class MockFastExplodeTableFunction : public TableFunction {
public:
    explicit MockFastExplodeTableFunction(bool* get_value_called)
            : _get_value_called(get_value_called) {}

    Status process_init(Block* block, RuntimeState* /*state*/) override {
        // Expose array offsets / nested column for TableFunctionLocalState block fast path.
        ColumnArrayExecutionData data;
        auto array_col = block->get_by_position(1).column->convert_to_full_column_if_const();
        if (!extract_column_array_info(*array_col, data)) {
            return Status::InternalError("invalid array column");
        }
        _detail = data;
        return Status::OK();
    }

    void process_row(size_t row_idx) override {
        TableFunction::process_row(row_idx);
        if (!_detail.array_nullmap_data || !_detail.array_nullmap_data[row_idx]) {
            _array_offset = row_idx == 0 ? 0 : (*_detail.offsets_ptr)[row_idx - 1];
            _cur_size = (*_detail.offsets_ptr)[row_idx] - _array_offset;
        }
    }

    void process_close() override {
        _detail.reset();
        _array_offset = 0;
    }

    void get_same_many_values(MutableColumnPtr& column, int length) override {
        column->insert_many_defaults(length);
    }

    int get_value(MutableColumnPtr& column, int max_step) override {
        if (_get_value_called) {
            // Slow path indicator: fast path tests expect this to remain false.
            *_get_value_called = true;
        }
        max_step = std::min(max_step, cast_set<int>(_cur_size - _cur_offset));
        const size_t pos = _array_offset + _cur_offset;
        if (current_empty()) {
            column->insert_default();
            max_step = 1;
        } else if (column->is_nullable()) {
            auto* nullable_column = assert_cast<ColumnNullable*>(column.get());
            nullable_column->get_nested_column_ptr()->insert_range_from(*_detail.nested_col, pos,
                                                                        max_step);
            auto* nullmap_column = nullable_column->get_null_map_column_ptr().get();
            const size_t old_size = nullmap_column->size();
            nullmap_column->resize(old_size + max_step);
            if (_detail.nested_nullmap_data != nullptr) {
                memcpy(nullmap_column->get_data().data() + old_size,
                       _detail.nested_nullmap_data + pos, max_step * sizeof(UInt8));
            } else {
                memset(nullmap_column->get_data().data() + old_size, 0, max_step * sizeof(UInt8));
            }
        } else {
            column->insert_range_from(*_detail.nested_col, pos, max_step);
        }
        forward(max_step);
        return max_step;
    }

    bool support_block_fast_path() const override { return true; }

    Status prepare_block_fast_path(Block* /*block*/, RuntimeState* /*state*/,
                                   BlockFastPathContext* ctx) override {
        // NOTE: process_init() must be called before this to fill `_detail`.
        ctx->array_nullmap_data = _detail.array_nullmap_data;
        ctx->array_col = _detail.array_col;
        ctx->nested_col = _detail.nested_col;
        ctx->nested_nullmap_data = _detail.nested_nullmap_data;
        return Status::OK();
    }

private:
    bool* _get_value_called = nullptr;
    ColumnArrayExecutionData _detail;
    size_t _array_offset = 0;
};

struct MockTableFunctionLocalState : TableFunctionLocalState {
    MockTableFunctionLocalState(RuntimeState* state, OperatorXBase* parent)
            : TableFunctionLocalState(state, parent) {}

    Status _clone_table_function(RuntimeState* state) override {
        auto& p = _parent->cast<TableFunctionOperatorX>();
        _vfn_ctxs.resize(p._vfn_ctxs.size());
        for (size_t i = 0; i < _vfn_ctxs.size(); i++) {
            RETURN_IF_ERROR(p._vfn_ctxs[i]->clone(state, _vfn_ctxs[i]));
            TableFunction* fn = p._fns[i];
            fn->set_expr_context(_vfn_ctxs[i]);
            _fns.push_back(fn);
        }
        return Status::OK();
    }
};

struct TableFunctionOperatorTest : public ::testing::Test {
    void SetUp() override {
        state = std::make_shared<MockRuntimeState>();
        op = std::make_shared<MockTableFunctionOperatorX>();
        child_op = std::make_shared<MockTableFunctionChildOperator>();
        op->_child = child_op;
        fns.clear();
    }

    void prepare_fast_explode_operator(const DataTypePtr& child_array_type,
                                       const DataTypePtr& output_type, bool* get_value_called,
                                       std::vector<bool> output_slot_ids = {true, true, true}) {
        auto int_type = std::make_shared<DataTypeInt32>();
        op->_vfn_ctxs = MockSlotRef::create_mock_contexts(DataTypes {int_type});
        auto fn = std::make_shared<MockFastExplodeTableFunction>(get_value_called);
        fns.push_back(fn);
        op->_fns.push_back(fn.get());
        op->_output_slot_ids = std::move(output_slot_ids);

        child_op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(
                std::vector<DataTypePtr> {int_type, child_array_type}, &pool));
        op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(
                std::vector<DataTypePtr> {int_type, child_array_type, output_type}, &pool));

        op->_fn_num = 1;
        EXPECT_TRUE(op->prepare(state.get()));

        local_state_uptr = std::make_unique<MockTableFunctionLocalState>(state.get(), op.get());
        local_state = local_state_uptr.get();
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        EXPECT_TRUE(local_state->init(state.get(), info));
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state_uptr));
        EXPECT_TRUE(local_state->open(state.get()));
    }

    void push_child_block(Block block) {
        *local_state->_child_block = std::move(block);
        auto st = op->push(state.get(), local_state->_child_block.get(), true);
        EXPECT_TRUE(st) << st.msg();
    }

    Block pull_child_block(bool* eos = nullptr) {
        Block block;
        bool local_eos = false;
        auto st = op->pull(state.get(), &block, &local_eos);
        EXPECT_TRUE(st) << st.msg();
        if (eos != nullptr) {
            *eos = local_eos;
        }
        return block;
    }

    std::shared_ptr<MockTableFunctionOperatorX> op;
    std::shared_ptr<MockTableFunctionChildOperator> child_op;

    std::shared_ptr<MockRuntimeState> state;

    RuntimeProfile profile {""};

    std::unique_ptr<MockTableFunctionLocalState> local_state_uptr;

    MockTableFunctionLocalState* local_state;

    std::vector<std::shared_ptr<TableFunction>> fns;

    ObjectPool pool;
};

TEST_F(TableFunctionOperatorTest, single_fn_test) {
    {
        op->_vfn_ctxs =
                MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt32>()});
        auto fn = std::make_shared<MockTableFunction>();
        fns.push_back(fn);
        op->_fns.push_back(fn.get());
        op->_output_slot_ids.push_back(true);
        child_op->set_mock_row_desc(
                std::make_unique<MockRowDescriptor>(std::vector<DataTypePtr> {}, &pool));
        op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(
                std::vector<DataTypePtr> {std::make_shared<DataTypeInt32>()}, &pool));
        op->_fn_num = 1;
        EXPECT_TRUE(op->prepare(state.get()));

        local_state_uptr = std::make_unique<MockTableFunctionLocalState>(state.get(), op.get());
        local_state = local_state_uptr.get();
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        EXPECT_TRUE(local_state->init(state.get(), info));
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state_uptr));
        EXPECT_TRUE(local_state->open(state.get()));
    }

    {
        *local_state->_child_block = ColumnHelper::create_block<DataTypeInt32>({1});
        auto st = op->push(state.get(), local_state->_child_block.get(), true);
        EXPECT_TRUE(st) << st.msg();
    }
    {
        Block block;
        bool eos = false;
        auto st = op->pull(state.get(), &block, &eos);
        EXPECT_TRUE(st) << st.msg();
        std::cout << block.dump_data() << std::endl;
        std::cout << eos << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(
                block, ColumnHelper::create_block<DataTypeInt32>({0, 0, 0, 0, 0})));
    }
}

TEST_F(TableFunctionOperatorTest, single_fn_test2) {
    {
        op->_vfn_ctxs =
                MockSlotRef::create_mock_contexts(DataTypes {std::make_shared<DataTypeInt32>()});
        auto fn = std::make_shared<MockTableFunction>();
        fns.push_back(fn);
        op->_fns.push_back(fn.get());
        op->_output_slot_ids.push_back(true);
        child_op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(
                std::vector<DataTypePtr> {std::make_shared<DataTypeInt32>()}, &pool));
        op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(
                std::vector<DataTypePtr> {std::make_shared<DataTypeInt32>(),
                                          std::make_shared<DataTypeInt32>()},
                &pool));
        op->_fn_num = 1;
        EXPECT_TRUE(op->prepare(state.get()));

        local_state_uptr = std::make_unique<MockTableFunctionLocalState>(state.get(), op.get());
        local_state = local_state_uptr.get();
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        EXPECT_TRUE(local_state->init(state.get(), info));
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state_uptr));
        EXPECT_TRUE(local_state->open(state.get()));
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt32>({1});
        *local_state->_child_block = ColumnHelper::create_block<DataTypeInt32>({1});
        auto st = op->push(state.get(), local_state->_child_block.get(), true);
        EXPECT_TRUE(st) << st.msg();
    }
    {
        Block block;
        bool eos = false;
        auto st = op->pull(state.get(), &block, &eos);
        EXPECT_TRUE(st) << st.msg();
        std::cout << block.dump_data() << std::endl;
        std::cout << eos << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(block, ColumnHelper::create_block<DataTypeInt32>(
                                                             {1, 1, 1, 1, 1}, {0, 0, 0, 0, 0})));
    }
}

TEST_F(TableFunctionOperatorTest, block_fast_path_explode) {
    bool get_value_called = false;
    auto int_type = std::make_shared<DataTypeInt32>();
    auto arr_type = std::make_shared<DataTypeArray>(int_type);
    prepare_fast_explode_operator(arr_type, int_type, &get_value_called, {true, false, true});

    {
        auto id_col = ColumnHelper::create_column<DataTypeInt32>({10, 20, 30, 40});
        auto nested = ColumnInt32::create();
        nested->insert_value(1);
        nested->insert_value(2);
        nested->insert_value(3);
        nested->insert_value(4);
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(1);
        offsets->insert_value(3);
        offsets->insert_value(3);
        offsets->insert_value(4);
        auto arr_col = create_nullable_nested_array_column(std::move(nested), std::move(offsets));

        push_child_block(
                Block({ColumnWithTypeAndName(id_col, int_type, "id"),
                       ColumnWithTypeAndName(ColumnPtr(std::move(arr_col)), arr_type, "arr")}));
    }

    {
        bool eos = false;
        auto block = pull_child_block(&eos);
        EXPECT_FALSE(get_value_called);

        auto expected_id = ColumnHelper::create_column<DataTypeInt32>({10, 20, 20, 40});

        auto expected_nested = ColumnInt32::create();
        expected_nested->insert_value(1);
        expected_nested->insert_value(2);
        expected_nested->insert_value(3);
        expected_nested->insert_value(2);
        expected_nested->insert_value(3);
        expected_nested->insert_value(4);
        auto expected_offsets = ColumnArray::ColumnOffsets::create();
        expected_offsets->insert_value(1);
        expected_offsets->insert_value(3);
        expected_offsets->insert_value(5);
        expected_offsets->insert_value(6);
        auto expected_arr = create_nullable_nested_array_column(std::move(expected_nested),
                                                                std::move(expected_offsets));

        auto expected_out = ColumnHelper::create_column<DataTypeInt32>({1, 2, 3, 4});

        auto int_type = std::make_shared<DataTypeInt32>();
        auto arr_type = std::make_shared<DataTypeArray>(int_type);
        Block expected({ColumnWithTypeAndName(expected_id, int_type, "id"),
                        ColumnWithTypeAndName(ColumnPtr(std::move(expected_arr)), arr_type, "arr"),
                        ColumnWithTypeAndName(expected_out, int_type, "x")});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected));
    }
}

TEST_F(TableFunctionOperatorTest, block_fast_path_explode_batch_truncate) {
    state->_batch_size = 2;
    bool get_value_called = false;
    auto int_type = std::make_shared<DataTypeInt32>();
    auto arr_type = std::make_shared<DataTypeArray>(int_type);
    prepare_fast_explode_operator(arr_type, int_type, &get_value_called);

    {
        auto id_col = ColumnHelper::create_column<DataTypeInt32>({10, 20, 30, 40});
        auto nested = ColumnInt32::create();
        nested->insert_value(1);
        nested->insert_value(2);
        nested->insert_value(3);
        nested->insert_value(4);
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(1);
        offsets->insert_value(3);
        offsets->insert_value(3);
        offsets->insert_value(4);
        auto arr_col = create_nullable_nested_array_column(std::move(nested), std::move(offsets));

        push_child_block(
                Block({ColumnWithTypeAndName(id_col, int_type, "id"),
                       ColumnWithTypeAndName(ColumnPtr(std::move(arr_col)), arr_type, "arr")}));
    }

    {
        bool eos = false;
        auto block = pull_child_block(&eos);
        EXPECT_FALSE(get_value_called);

        auto expected_id = ColumnHelper::create_column<DataTypeInt32>({10, 20});
        auto expected_nested = ColumnInt32::create();
        expected_nested->insert_value(1);
        expected_nested->insert_value(2);
        expected_nested->insert_value(3);
        auto expected_offsets = ColumnArray::ColumnOffsets::create();
        expected_offsets->insert_value(1);
        expected_offsets->insert_value(3);
        auto expected_arr = create_nullable_nested_array_column(std::move(expected_nested),
                                                                std::move(expected_offsets));
        auto expected_out = ColumnHelper::create_column<DataTypeInt32>({1, 2});

        auto int_type = std::make_shared<DataTypeInt32>();
        auto arr_type = std::make_shared<DataTypeArray>(int_type);
        Block expected({ColumnWithTypeAndName(expected_id, int_type, "id"),
                        ColumnWithTypeAndName(ColumnPtr(std::move(expected_arr)), arr_type, "arr"),
                        ColumnWithTypeAndName(expected_out, int_type, "x")});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected));
    }

    {
        bool eos = false;
        auto block = pull_child_block(&eos);

        auto expected_id = ColumnHelper::create_column<DataTypeInt32>({20, 40});
        auto expected_nested = ColumnInt32::create();
        expected_nested->insert_value(2);
        expected_nested->insert_value(3);
        expected_nested->insert_value(4);
        auto expected_offsets = ColumnArray::ColumnOffsets::create();
        expected_offsets->insert_value(2);
        expected_offsets->insert_value(3);
        auto expected_arr = create_nullable_nested_array_column(std::move(expected_nested),
                                                                std::move(expected_offsets));
        auto expected_out = ColumnHelper::create_column<DataTypeInt32>({3, 4});

        auto int_type = std::make_shared<DataTypeInt32>();
        auto arr_type = std::make_shared<DataTypeArray>(int_type);
        Block expected({ColumnWithTypeAndName(expected_id, int_type, "id"),
                        ColumnWithTypeAndName(ColumnPtr(std::move(expected_arr)), arr_type, "arr"),
                        ColumnWithTypeAndName(expected_out, int_type, "x")});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected));
    }
}

TEST_F(TableFunctionOperatorTest, block_fast_path_explode_nullable_array_skip) {
    bool get_value_called = false;
    auto int_type = std::make_shared<DataTypeInt32>();
    auto arr_type = std::make_shared<DataTypeArray>(int_type);
    prepare_fast_explode_operator(arr_type, int_type, &get_value_called);

    {
        auto id_col = ColumnHelper::create_column<DataTypeInt32>({10, 20, 30});
        auto nested = ColumnInt32::create();
        nested->insert_value(1);
        nested->insert_value(2);
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(1);
        offsets->insert_value(1);
        offsets->insert_value(2);
        auto arr_col = create_nullable_nested_array_column(std::move(nested), std::move(offsets));

        push_child_block(
                Block({ColumnWithTypeAndName(id_col, int_type, "id"),
                       ColumnWithTypeAndName(ColumnPtr(std::move(arr_col)), arr_type, "arr")}));
    }

    {
        bool eos = false;
        auto block = pull_child_block(&eos);
        EXPECT_FALSE(get_value_called);

        auto expected_id = ColumnHelper::create_column<DataTypeInt32>({10, 30});

        auto expected_nested = ColumnInt32::create();
        expected_nested->insert_value(1);
        expected_nested->insert_value(2);
        auto expected_offsets = ColumnArray::ColumnOffsets::create();
        expected_offsets->insert_value(1);
        expected_offsets->insert_value(2);
        auto expected_arr = create_nullable_nested_array_column(std::move(expected_nested),
                                                                std::move(expected_offsets));

        auto expected_out = ColumnHelper::create_column<DataTypeInt32>({1, 2});

        auto int_type = std::make_shared<DataTypeInt32>();
        auto arr_type = std::make_shared<DataTypeArray>(int_type);
        Block expected({ColumnWithTypeAndName(expected_id, int_type, "id"),
                        ColumnWithTypeAndName(ColumnPtr(std::move(expected_arr)), arr_type, "arr"),
                        ColumnWithTypeAndName(expected_out, int_type, "x")});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected));
    }
}

TEST_F(TableFunctionOperatorTest, block_fast_path_explode_nullable_array_null_row) {
    bool get_value_called = false;
    auto int_type = std::make_shared<DataTypeInt32>();
    auto arr_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeArray>(int_type));
    prepare_fast_explode_operator(arr_type, int_type, &get_value_called);

    {
        auto id_col = ColumnHelper::create_column<DataTypeInt32>({10, 20, 30});
        auto nested = ColumnInt32::create();
        nested->insert_value(1);
        nested->insert_value(2);
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(1);
        offsets->insert_value(1);
        offsets->insert_value(2);
        auto arr_data = create_nullable_nested_array_column(std::move(nested), std::move(offsets));
        auto null_map = ColumnUInt8::create();
        null_map->insert_value(0);
        null_map->insert_value(1);
        null_map->insert_value(0);
        auto arr_col = ColumnNullable::create(std::move(arr_data), std::move(null_map));

        push_child_block(
                Block({ColumnWithTypeAndName(id_col, int_type, "id"),
                       ColumnWithTypeAndName(ColumnPtr(std::move(arr_col)), arr_type, "arr")}));
    }

    {
        bool eos = false;
        auto block = pull_child_block(&eos);
        EXPECT_FALSE(get_value_called);

        auto expected_id = ColumnHelper::create_column<DataTypeInt32>({10, 30});
        auto expected_nested = ColumnInt32::create();
        expected_nested->insert_value(1);
        expected_nested->insert_value(2);
        auto expected_offsets = ColumnArray::ColumnOffsets::create();
        expected_offsets->insert_value(1);
        expected_offsets->insert_value(2);
        auto expected_arr_data = create_nullable_nested_array_column(std::move(expected_nested),
                                                                     std::move(expected_offsets));
        auto expected_arr_null = ColumnUInt8::create();
        expected_arr_null->insert_value(0);
        expected_arr_null->insert_value(0);
        auto expected_arr =
                ColumnNullable::create(std::move(expected_arr_data), std::move(expected_arr_null));
        auto expected_out = ColumnHelper::create_column<DataTypeInt32>({1, 2});

        auto int_type = std::make_shared<DataTypeInt32>();
        auto arr_type =
                std::make_shared<DataTypeNullable>(std::make_shared<DataTypeArray>(int_type));
        Block expected({ColumnWithTypeAndName(expected_id, int_type, "id"),
                        ColumnWithTypeAndName(ColumnPtr(std::move(expected_arr)), arr_type, "arr"),
                        ColumnWithTypeAndName(expected_out, int_type, "x")});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected));
    }
}

TEST_F(TableFunctionOperatorTest, block_fast_path_explode_nullable_array_misaligned_fallback) {
    bool get_value_called = false;
    auto int_type = std::make_shared<DataTypeInt32>();
    auto arr_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeArray>(int_type));
    prepare_fast_explode_operator(arr_type, int_type, &get_value_called);

    {
        auto id_col = ColumnHelper::create_column<DataTypeInt32>({10, 20, 30});
        auto nested = ColumnInt32::create();
        nested->insert_value(1);
        nested->insert_value(9);
        nested->insert_value(2);
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(1);
        offsets->insert_value(2);
        offsets->insert_value(3);
        auto arr_data = create_nullable_nested_array_column(std::move(nested), std::move(offsets));
        auto null_map = ColumnUInt8::create();
        null_map->insert_value(0);
        null_map->insert_value(1);
        null_map->insert_value(0);
        auto arr_col = ColumnNullable::create(std::move(arr_data), std::move(null_map));

        push_child_block(
                Block({ColumnWithTypeAndName(id_col, int_type, "id"),
                       ColumnWithTypeAndName(ColumnPtr(std::move(arr_col)), arr_type, "arr")}));
    }

    {
        bool eos = false;
        auto block = pull_child_block(&eos);
        EXPECT_TRUE(get_value_called);

        auto expected_id = ColumnHelper::create_column<DataTypeInt32>({10, 30});
        auto expected_nested = ColumnInt32::create();
        expected_nested->insert_value(1);
        expected_nested->insert_value(2);
        auto expected_offsets = ColumnArray::ColumnOffsets::create();
        expected_offsets->insert_value(1);
        expected_offsets->insert_value(2);
        auto expected_arr_data = create_nullable_nested_array_column(std::move(expected_nested),
                                                                     std::move(expected_offsets));
        auto expected_arr_null = ColumnUInt8::create();
        expected_arr_null->insert_value(0);
        expected_arr_null->insert_value(0);
        auto expected_arr =
                ColumnNullable::create(std::move(expected_arr_data), std::move(expected_arr_null));
        auto expected_out = ColumnHelper::create_column<DataTypeInt32>({1, 2});

        auto int_type = std::make_shared<DataTypeInt32>();
        auto arr_type =
                std::make_shared<DataTypeNullable>(std::make_shared<DataTypeArray>(int_type));
        Block expected({ColumnWithTypeAndName(expected_id, int_type, "id"),
                        ColumnWithTypeAndName(ColumnPtr(std::move(expected_arr)), arr_type, "arr"),
                        ColumnWithTypeAndName(expected_out, int_type, "x")});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected));
    }
}

TEST_F(TableFunctionOperatorTest,
       block_fast_path_explode_nullable_array_partial_gap_uses_slow_path) {
    state->_batch_size = 2;
    bool get_value_called = false;
    auto int_type = std::make_shared<DataTypeInt32>();
    auto arr_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeArray>(int_type));
    prepare_fast_explode_operator(arr_type, int_type, &get_value_called);

    {
        auto id_col = ColumnHelper::create_column<DataTypeInt32>({10, 20, 30});
        auto nested = ColumnInt32::create();
        nested->insert_value(1);
        nested->insert_value(2);
        nested->insert_value(3);
        nested->insert_value(9);
        nested->insert_value(4);
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(3);
        offsets->insert_value(4);
        offsets->insert_value(5);
        auto arr_data = create_nullable_nested_array_column(std::move(nested), std::move(offsets));
        auto null_map = ColumnUInt8::create();
        null_map->insert_value(0);
        null_map->insert_value(1);
        null_map->insert_value(0);
        auto arr_col = ColumnNullable::create(std::move(arr_data), std::move(null_map));

        push_child_block(
                Block({ColumnWithTypeAndName(id_col, int_type, "id"),
                       ColumnWithTypeAndName(ColumnPtr(std::move(arr_col)), arr_type, "arr")}));
    }

    {
        bool eos = false;
        auto block = pull_child_block(&eos);
        EXPECT_TRUE(get_value_called);

        auto expected_id = ColumnHelper::create_column<DataTypeInt32>({10, 10});
        auto expected_nested = ColumnInt32::create();
        expected_nested->insert_value(1);
        expected_nested->insert_value(2);
        expected_nested->insert_value(3);
        expected_nested->insert_value(1);
        expected_nested->insert_value(2);
        expected_nested->insert_value(3);
        auto expected_offsets = ColumnArray::ColumnOffsets::create();
        expected_offsets->insert_value(3);
        expected_offsets->insert_value(6);
        auto expected_arr_data = create_nullable_nested_array_column(std::move(expected_nested),
                                                                     std::move(expected_offsets));
        auto expected_arr_null = ColumnUInt8::create();
        expected_arr_null->insert_value(0);
        expected_arr_null->insert_value(0);
        auto expected_arr =
                ColumnNullable::create(std::move(expected_arr_data), std::move(expected_arr_null));
        auto expected_out = ColumnHelper::create_column<DataTypeInt32>({1, 2});

        Block expected({ColumnWithTypeAndName(expected_id, int_type, "id"),
                        ColumnWithTypeAndName(ColumnPtr(std::move(expected_arr)), arr_type, "arr"),
                        ColumnWithTypeAndName(expected_out, int_type, "x")});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected));
    }

    {
        bool eos = false;
        auto block = pull_child_block(&eos);

        auto expected_id = ColumnHelper::create_column<DataTypeInt32>({10, 30});
        auto expected_nested = ColumnInt32::create();
        expected_nested->insert_value(1);
        expected_nested->insert_value(2);
        expected_nested->insert_value(3);
        expected_nested->insert_value(4);
        auto expected_offsets = ColumnArray::ColumnOffsets::create();
        expected_offsets->insert_value(3);
        expected_offsets->insert_value(4);
        auto expected_arr_data = create_nullable_nested_array_column(std::move(expected_nested),
                                                                     std::move(expected_offsets));
        auto expected_arr_null = ColumnUInt8::create();
        expected_arr_null->insert_value(0);
        expected_arr_null->insert_value(0);
        auto expected_arr =
                ColumnNullable::create(std::move(expected_arr_data), std::move(expected_arr_null));
        auto expected_out = ColumnHelper::create_column<DataTypeInt32>({3, 4});

        Block expected({ColumnWithTypeAndName(expected_id, int_type, "id"),
                        ColumnWithTypeAndName(ColumnPtr(std::move(expected_arr)), arr_type, "arr"),
                        ColumnWithTypeAndName(expected_out, int_type, "x")});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected));
    }
}

TEST_F(TableFunctionOperatorTest, block_fast_path_explode_nullable_elements) {
    bool get_value_called = false;
    auto int_type = std::make_shared<DataTypeInt32>();
    auto nested_type = std::make_shared<DataTypeNullable>(int_type);
    auto arr_type = std::make_shared<DataTypeArray>(nested_type);
    prepare_fast_explode_operator(arr_type, nested_type, &get_value_called);

    {
        auto id_col = ColumnHelper::create_column<DataTypeInt32>({10});

        auto nested_data = ColumnInt32::create();
        nested_data->insert_value(1);
        nested_data->insert_value(0);
        nested_data->insert_value(2);
        auto nested_null = ColumnUInt8::create();
        nested_null->insert_value(0);
        nested_null->insert_value(1);
        nested_null->insert_value(0);
        auto nested = ColumnNullable::create(std::move(nested_data), std::move(nested_null));

        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(3);
        auto arr_col = create_nullable_nested_array_column(std::move(nested), std::move(offsets));

        push_child_block(
                Block({ColumnWithTypeAndName(id_col, int_type, "id"),
                       ColumnWithTypeAndName(ColumnPtr(std::move(arr_col)), arr_type, "arr")}));
    }

    {
        bool eos = false;
        auto block = pull_child_block(&eos);
        EXPECT_FALSE(get_value_called);

        auto expected_id = ColumnHelper::create_column<DataTypeInt32>({10, 10, 10});

        auto expected_nested_data = ColumnInt32::create();
        expected_nested_data->insert_value(1);
        expected_nested_data->insert_value(0);
        expected_nested_data->insert_value(2);
        expected_nested_data->insert_value(1);
        expected_nested_data->insert_value(0);
        expected_nested_data->insert_value(2);
        expected_nested_data->insert_value(1);
        expected_nested_data->insert_value(0);
        expected_nested_data->insert_value(2);
        auto expected_nested_null = ColumnUInt8::create();
        expected_nested_null->insert_value(0);
        expected_nested_null->insert_value(1);
        expected_nested_null->insert_value(0);
        expected_nested_null->insert_value(0);
        expected_nested_null->insert_value(1);
        expected_nested_null->insert_value(0);
        expected_nested_null->insert_value(0);
        expected_nested_null->insert_value(1);
        expected_nested_null->insert_value(0);
        auto expected_nested = ColumnNullable::create(std::move(expected_nested_data),
                                                      std::move(expected_nested_null));
        auto expected_offsets = ColumnArray::ColumnOffsets::create();
        expected_offsets->insert_value(3);
        expected_offsets->insert_value(6);
        expected_offsets->insert_value(9);
        auto expected_arr = create_nullable_nested_array_column(std::move(expected_nested),
                                                                std::move(expected_offsets));

        auto expected_out_data = ColumnInt32::create();
        expected_out_data->insert_value(1);
        expected_out_data->insert_value(0);
        expected_out_data->insert_value(2);
        auto expected_out_null = ColumnUInt8::create();
        expected_out_null->insert_value(0);
        expected_out_null->insert_value(1);
        expected_out_null->insert_value(0);
        auto expected_out =
                ColumnNullable::create(std::move(expected_out_data), std::move(expected_out_null));

        Block expected(
                {ColumnWithTypeAndName(expected_id, int_type, "id"),
                 ColumnWithTypeAndName(ColumnPtr(std::move(expected_arr)), arr_type, "arr"),
                 ColumnWithTypeAndName(ColumnPtr(std::move(expected_out)), nested_type, "x")});
        EXPECT_TRUE(ColumnHelper::block_equal(block, expected));
    }
}

TEST_F(TableFunctionOperatorTest, single_two_test) {
    {
        op->_vfn_ctxs = MockSlotRef::create_mock_contexts(
                DataTypes {std::make_shared<DataTypeInt32>(), std::make_shared<DataTypeInt32>()});
        {
            auto fn = std::make_shared<MockTableFunction>();
            fns.push_back(fn);
            op->_fns.push_back(fn.get());
            op->_output_slot_ids.push_back(true);
        }
        {
            auto fn = std::make_shared<MockTableFunction>();
            fns.push_back(fn);
            op->_fns.push_back(fn.get());
            op->_output_slot_ids.push_back(true);
        }

        child_op->set_mock_row_desc(
                std::make_unique<MockRowDescriptor>(std::vector<DataTypePtr> {}, &pool));
        op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(
                std::vector<DataTypePtr> {std::make_shared<DataTypeInt32>(),
                                          std::make_shared<DataTypeInt32>()},
                &pool));
        op->_fn_num = 2;
        EXPECT_TRUE(op->prepare(state.get()));

        local_state_uptr = std::make_unique<MockTableFunctionLocalState>(state.get(), op.get());
        local_state = local_state_uptr.get();
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        EXPECT_TRUE(local_state->init(state.get(), info));
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state_uptr));
        EXPECT_TRUE(local_state->open(state.get()));
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt32>({1});
        *local_state->_child_block = ColumnHelper::create_block<DataTypeInt32>({1});
        auto st = op->push(state.get(), local_state->_child_block.get(), true);
        EXPECT_TRUE(st) << st.msg();
    }
    {
        Block block;
        bool eos = false;
        auto st = op->pull(state.get(), &block, &eos);
        EXPECT_TRUE(st) << st.msg();
        std::cout << block.dump_data() << std::endl;
        std::cout << eos << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(
                block,
                ColumnHelper::create_block<DataTypeInt32>(
                        {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
                        {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                         0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})));
    }
}

TEST_F(TableFunctionOperatorTest, single_two_eos_test) {
    {
        op->_vfn_ctxs = MockSlotRef::create_mock_contexts(
                DataTypes {std::make_shared<DataTypeInt32>(), std::make_shared<DataTypeInt32>()});
        {
            auto fn = std::make_shared<MockTableFunction>();
            fns.push_back(fn);
            op->_fns.push_back(fn.get());
            op->_output_slot_ids.push_back(true);
        }
        {
            auto fn = std::make_shared<MockTableFunction>();
            fns.push_back(fn);
            op->_fns.push_back(fn.get());
            op->_output_slot_ids.push_back(true);
        }

        child_op->set_mock_row_desc(
                std::make_unique<MockRowDescriptor>(std::vector<DataTypePtr> {}, &pool));
        op->set_mock_row_desc(std::make_unique<MockRowDescriptor>(
                std::vector<DataTypePtr> {std::make_shared<DataTypeInt32>(),
                                          std::make_shared<DataTypeInt32>()},
                &pool));
        op->_fn_num = 2;
        EXPECT_TRUE(op->prepare(state.get()));

        local_state_uptr = std::make_unique<MockTableFunctionLocalState>(state.get(), op.get());
        local_state = local_state_uptr.get();
        LocalStateInfo info {.parent_profile = &profile,
                             .scan_ranges = {},
                             .shared_state = nullptr,
                             .shared_state_map = {},
                             .task_idx = 0};
        EXPECT_TRUE(local_state->init(state.get(), info));
        state->resize_op_id_to_local_state(-100);
        state->emplace_local_state(op->operator_id(), std::move(local_state_uptr));
        EXPECT_TRUE(local_state->open(state.get()));
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt32>({1});
        *local_state->_child_block = ColumnHelper::create_block<DataTypeInt32>({1});
        auto st = op->push(state.get(), local_state->_child_block.get(), false);
        EXPECT_TRUE(st) << st.msg();
    }
    {
        Block block;
        bool eos = false;
        auto st = op->pull(state.get(), &block, &eos);
        EXPECT_TRUE(st) << st.msg();
        std::cout << block.dump_data() << std::endl;
        std::cout << eos << std::endl;
        EXPECT_TRUE(ColumnHelper::block_equal(
                block,
                ColumnHelper::create_block<DataTypeInt32>(
                        {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
                        {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                         0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})));
    }

    {
        Block block = ColumnHelper::create_block<DataTypeInt32>({1});
        *local_state->_child_block = ColumnHelper::create_block<DataTypeInt32>({1});
        local_state->_child_eos = true;
        auto st = op->push(state.get(), local_state->_child_block.get(), true);
        EXPECT_TRUE(st) << st.msg();
    }
    {
        Block block;
        bool eos = false;
        auto st = op->pull(state.get(), &block, &eos);
        EXPECT_TRUE(st) << st.msg();
        EXPECT_TRUE(eos);
    }
}

struct UnnestTest : public ::testing::Test {
    void SetUp() override {
        type_node_bool.type = TTypeNodeType::SCALAR;
        type_node_bool.scalar_type.type = TPrimitiveType::BOOLEAN;
        type_node_bool.__isset.scalar_type = true;

        type_node_int.type = TTypeNodeType::SCALAR;
        type_node_int.scalar_type.type = TPrimitiveType::INT;
        type_node_int.__isset.scalar_type = true;

        type_node_arr.type = TTypeNodeType::ARRAY;
        type_node_arr.contains_null = true;
        type_node_arr.__isset.contains_nulls = true;
        type_node_arr.contains_nulls.emplace_back(true);

        type_desc_int.types.emplace_back(type_node_int);
        type_desc_int.byte_size = -1;

        type_desc_array_int.types.emplace_back(type_node_arr);
        type_desc_array_int.types.emplace_back(type_node_int);
        type_desc_array_int.byte_size = -1;

        type_desc_boolean.types.emplace_back(type_node_bool);
        type_desc_boolean.byte_size = -1;

        // input block tuple
        tuple0.id = tuple_id++;
        tuple0.byteSize = 0;
        tuple0.numNullBytes = 0;
        tuple0.tableId = 0;

        // unnested output tuple
        tuple1.id = tuple_id++;
        tuple1.byteSize = 0;
        tuple1.numNullBytes = 0;

        // projection tuple for unnest
        tuple2.id = tuple_id++;
        tuple2.byteSize = 0;
        tuple2.numNullBytes = 0;

        // SlotRefs for input slots
        // `id` column, type int
        slot_ref_id.slot_id = slot_id++;
        slot_ref_id.tuple_id = tuple0.id;
        slot_ref_id.col_unique_id = col_unique_id++;
        slot_ref_id.is_virtual_slot = false;

        // `tags` column, type array<int>
        slot_ref_tags.slot_id = slot_id++;
        slot_ref_tags.tuple_id = tuple0.id;
        slot_ref_tags.col_unique_id = col_unique_id++;
        slot_ref_tags.is_virtual_slot = false;

        // unnested output slot, tag
        slot_ref_unnest_tag.slot_id = slot_id++;
        slot_ref_unnest_tag.tuple_id = tuple1.id;
        slot_ref_unnest_tag.col_unique_id = -1;
        slot_ref_unnest_tag.is_virtual_slot = false;

        slot_desc_id.id = slot_ref_id.slot_id;
        slot_desc_id.parent = tuple0.id;
        slot_desc_id.slotType = type_desc_int;
        slot_desc_id.columnPos = -1;
        slot_desc_id.byteOffset = 0;
        slot_desc_id.nullIndicatorByte = 0;
        slot_desc_id.nullIndicatorBit = 0;
        slot_desc_id.colName = "id";
        slot_desc_id.slotIdx = -1;
        slot_desc_id.isMaterialized = true;
        slot_desc_id.col_unique_id = slot_ref_id.col_unique_id;
        slot_desc_id.is_key = true;
        slot_desc_id.need_materialize = true;
        slot_desc_id.is_auto_increment = false;
        slot_desc_id.primitive_type = TPrimitiveType::INT;

        slot_desc_tags.id = slot_ref_tags.slot_id;
        slot_desc_tags.parent = tuple0.id;
        slot_desc_tags.slotType = type_desc_array_int;
        slot_desc_tags.columnPos = -1;
        slot_desc_tags.byteOffset = 0;
        slot_desc_tags.nullIndicatorByte = 0;
        slot_desc_tags.nullIndicatorBit = 0;
        slot_desc_tags.colName = "tags";
        slot_desc_tags.slotIdx = -1;
        slot_desc_tags.isMaterialized = true;
        slot_desc_tags.col_unique_id = slot_ref_tags.col_unique_id;
        slot_desc_tags.is_key = false;
        slot_desc_tags.need_materialize = true;
        slot_desc_tags.is_auto_increment = false;
        slot_desc_tags.primitive_type = TPrimitiveType::ARRAY;

        slot_desc_unnest_tag.id = slot_ref_unnest_tag.slot_id;
        slot_desc_unnest_tag.parent = tuple1.id;
        slot_desc_unnest_tag.slotType = type_desc_int;
        slot_desc_unnest_tag.columnPos = -1;
        slot_desc_unnest_tag.byteOffset = 0;
        slot_desc_unnest_tag.nullIndicatorByte = 0;
        slot_desc_unnest_tag.nullIndicatorBit = 0;
        slot_desc_unnest_tag.colName = "tag#3";
        slot_desc_unnest_tag.slotIdx = -1;
        slot_desc_unnest_tag.isMaterialized = true;
        slot_desc_unnest_tag.col_unique_id = -1;
        slot_desc_unnest_tag.is_key = false;
        slot_desc_unnest_tag.need_materialize = true;
        slot_desc_unnest_tag.is_auto_increment = false;
        slot_desc_unnest_tag.primitive_type = TPrimitiveType::INT;

        slot_desc_id_2 = slot_desc_id;
        slot_desc_id_2.id = slot_id++;
        slot_desc_id_2.parent = tuple2.id;

        slot_desc_unnest_tag2 = slot_desc_unnest_tag;
        slot_desc_unnest_tag2.id = slot_id++;
        slot_desc_unnest_tag2.parent = tuple2.id;
    }
    void setup_exec_env() {
        runtime_state = std::make_unique<MockRuntimeState>();
        obj_pool = std::make_unique<ObjectPool>();
        query_ctx = generate_one_query();
        runtime_profile = std::make_shared<RuntimeProfile>("test");
        runtime_state->_batch_size = 5;
        runtime_state->_query_ctx = query_ctx.get();
        runtime_state->_query_id = query_ctx->query_id();
        runtime_state->resize_op_id_to_local_state(-100);
        runtime_state->set_max_operator_id(-100);
    }

    void setup_plan_node(TPlanNode& tplan_node_table_function_node, bool outer) {
        // Set main TPlanNode properties
        tplan_node_table_function_node.node_id = 0;
        tplan_node_table_function_node.node_type = TPlanNodeType::TABLE_FUNCTION_NODE;
        tplan_node_table_function_node.num_children = 1;
        tplan_node_table_function_node.limit = -1;

        tplan_node_table_function_node.row_tuples.push_back(tuple0.id);
        tplan_node_table_function_node.row_tuples.push_back(tuple1.id);
        tplan_node_table_function_node.nullable_tuples.push_back(false);
        tplan_node_table_function_node.nullable_tuples.push_back(false);
        tplan_node_table_function_node.compact_data = false;
        tplan_node_table_function_node.is_serial_operator = false;

        // setup table function node
        tplan_node_table_function_node.__set_table_function_node(TTableFunctionNode());

        // setup fnCallExprList of table function node
        TExpr fn_expr;

        fn_expr.nodes.emplace_back();
        fn_expr.nodes[0].node_type = TExprNodeType::FUNCTION_CALL;
        fn_expr.nodes[0].type.types.emplace_back(type_node_int);
        fn_expr.nodes[0].num_children = 1;

        // setup TFunction of table function node
        fn_expr.nodes[0].__set_fn(TFunction());
        fn_expr.nodes[0].fn.__set_name(TFunctionName());
        fn_expr.nodes[0].fn.name.function_name = outer ? "explode_outer" : "explode";

        fn_expr.nodes[0].fn.arg_types.emplace_back(type_desc_array_int);
        fn_expr.nodes[0].fn.ret_type.types.emplace_back(type_node_int);

        fn_expr.nodes[0].fn.has_var_args = false;
        fn_expr.nodes[0].fn.signature = outer ? "explode_outer(array<int>)" : "explode(array<int>)";
        fn_expr.nodes[0].fn.__set_scalar_fn(TScalarFunction());
        fn_expr.nodes[0].fn.scalar_fn.symbol = "";
        fn_expr.nodes[0].fn.id = 0;
        fn_expr.nodes[0].fn.vectorized = true;
        fn_expr.nodes[0].fn.is_udtf_function = false;
        fn_expr.nodes[0].fn.is_static_load = false;
        fn_expr.nodes[0].fn.expiration_time = 360;
        fn_expr.nodes[0].is_nullable = true;

        // explode input slot ref: array<int>
        fn_expr.nodes.emplace_back();
        fn_expr.nodes[1].node_type = TExprNodeType::SLOT_REF;
        fn_expr.nodes[1].type = type_desc_array_int;
        fn_expr.nodes[1].num_children = 0;
        fn_expr.nodes[1].__set_slot_ref(TSlotRef());
        fn_expr.nodes[1].slot_ref = slot_ref_tags;
        fn_expr.nodes[1].output_scale = -1;
        fn_expr.nodes[1].is_nullable = true;
        fn_expr.nodes[1].label = "tags";

        tplan_node_table_function_node.table_function_node.fnCallExprList.push_back(fn_expr);

        // Set output slot IDs
        tplan_node_table_function_node.table_function_node.outputSlotIds.push_back(slot_desc_id.id);
        tplan_node_table_function_node.table_function_node.outputSlotIds.push_back(
                slot_desc_unnest_tag.id);

        // Set expand conjuncts: tag = id
        TExpr expand_expr;
        {
            TExprNode expr_node;
            expr_node.node_type = TExprNodeType::BINARY_PRED;
            expr_node.type = type_desc_boolean;

            expr_node.opcode = TExprOpcode::EQ;
            expr_node.num_children = 2;
            expr_node.output_scale = -1;

            expr_node.__set_fn(TFunction());
            expr_node.fn.__set_name(TFunctionName());
            expr_node.fn.name.function_name = "eq";
            expr_node.fn.binary_type = TFunctionBinaryType::BUILTIN;
            expr_node.fn.arg_types.push_back(type_desc_int);
            expr_node.fn.arg_types.push_back(type_desc_int);
            expr_node.fn.ret_type = type_desc_boolean;
            expr_node.fn.has_var_args = false;
            expr_node.fn.signature = "eq(int, int)";
            expr_node.fn.id = 0;
            expr_node.fn.is_udtf_function = false;

            expr_node.child_type = TPrimitiveType::INT;
            expr_node.is_nullable = true;

            expand_expr.nodes.emplace_back(expr_node);
        }
        {
            TExprNode expr_node;
            expr_node.node_type = TExprNodeType::SLOT_REF;
            expr_node.type = type_desc_int;
            expr_node.num_children = 0;

            expr_node.slot_ref = slot_ref_unnest_tag;
            expr_node.output_scale = -1;
            expr_node.is_nullable = true;
            expr_node.label = "tag";

            expand_expr.nodes.emplace_back(expr_node);
        }
        {
            TExprNode expr_node;
            expr_node.node_type = TExprNodeType::SLOT_REF;
            expr_node.type = type_desc_int;
            expr_node.num_children = 0;

            expr_node.slot_ref = slot_ref_id;
            expr_node.output_scale = -1;
            expr_node.is_nullable = true;
            expr_node.label = "id";

            expand_expr.nodes.emplace_back(expr_node);
        }
        tplan_node_table_function_node.table_function_node.expand_conjuncts.push_back(expand_expr);
        // end of TTableFunctionNode setup

        // Set projections
        TExpr texpr_proj0;
        texpr_proj0.nodes.emplace_back();
        texpr_proj0.nodes[0].node_type = TExprNodeType::SLOT_REF;
        texpr_proj0.nodes[0].type = type_desc_int;
        texpr_proj0.nodes[0].num_children = 0;
        texpr_proj0.nodes[0].__set_slot_ref(TSlotRef());
        texpr_proj0.nodes[0].slot_ref = slot_ref_id;
        texpr_proj0.nodes[0].output_scale = -1;
        texpr_proj0.nodes[0].is_nullable = true;
        texpr_proj0.nodes[0].label = "id";

        TExpr texpr_proj1;
        texpr_proj1.nodes.emplace_back();
        texpr_proj1.nodes[0].node_type = TExprNodeType::SLOT_REF;
        texpr_proj1.nodes[0].type = type_desc_int;
        texpr_proj1.nodes[0].num_children = 0;
        texpr_proj1.nodes[0].__set_slot_ref(TSlotRef());
        texpr_proj1.nodes[0].slot_ref = slot_ref_unnest_tag;
        texpr_proj1.nodes[0].output_scale = -1;
        texpr_proj1.nodes[0].is_nullable = true;
        texpr_proj1.nodes[0].label = "tag";

        tplan_node_table_function_node.projections.push_back(texpr_proj0);
        tplan_node_table_function_node.projections.push_back(texpr_proj1);
        tplan_node_table_function_node.output_tuple_id = tuple2.id;
        tplan_node_table_function_node.nereids_id = 144;
        // end of tplan_node_table_function_node
    }

    void setup_explode_plan_node(TPlanNode& tplan_node_table_function_node, bool outer) {
        // Set main TPlanNode properties
        tplan_node_table_function_node.node_id = 0;
        tplan_node_table_function_node.node_type = TPlanNodeType::TABLE_FUNCTION_NODE;
        tplan_node_table_function_node.num_children = 1;
        tplan_node_table_function_node.limit = -1;

        tplan_node_table_function_node.row_tuples.push_back(tuple0.id);
        tplan_node_table_function_node.row_tuples.push_back(tuple1.id);
        tplan_node_table_function_node.nullable_tuples.push_back(false);
        tplan_node_table_function_node.nullable_tuples.push_back(false);
        tplan_node_table_function_node.compact_data = false;
        tplan_node_table_function_node.is_serial_operator = false;

        // setup table function node
        tplan_node_table_function_node.__set_table_function_node(TTableFunctionNode());

        // setup fnCallExprList of table function node
        TExpr fn_expr;

        fn_expr.nodes.emplace_back();
        fn_expr.nodes[0].node_type = TExprNodeType::FUNCTION_CALL;
        fn_expr.nodes[0].type = slot_desc_unnest_tag.slotType;
        fn_expr.nodes[0].num_children = 1;

        // setup TFunction of table function node
        fn_expr.nodes[0].__set_fn(TFunction());
        fn_expr.nodes[0].fn.__set_name(TFunctionName());
        fn_expr.nodes[0].fn.name.function_name = outer ? "explode_outer" : "explode";

        fn_expr.nodes[0].fn.arg_types.emplace_back(slot_desc_tags.slotType);
        fn_expr.nodes[0].fn.ret_type = slot_desc_unnest_tag.slotType;

        fn_expr.nodes[0].fn.has_var_args = false;
        fn_expr.nodes[0].fn.signature =
                fn_expr.nodes[0].fn.name.function_name +
                (slot_desc_unnest_tag.primitive_type == TPrimitiveType::STRING ? "(array<string>)"
                                                                               : "(array<int>)");
        fn_expr.nodes[0].fn.__set_scalar_fn(TScalarFunction());
        fn_expr.nodes[0].fn.scalar_fn.symbol = "";
        fn_expr.nodes[0].fn.id = 0;
        fn_expr.nodes[0].fn.vectorized = true;
        fn_expr.nodes[0].fn.is_udtf_function = false;
        fn_expr.nodes[0].fn.is_static_load = false;
        fn_expr.nodes[0].fn.expiration_time = 360;
        fn_expr.nodes[0].is_nullable = true;

        // Input array slot.
        fn_expr.nodes.emplace_back();
        fn_expr.nodes[1].node_type = TExprNodeType::SLOT_REF;
        fn_expr.nodes[1].type = slot_desc_tags.slotType;
        fn_expr.nodes[1].num_children = 0;
        fn_expr.nodes[1].__set_slot_ref(TSlotRef());
        fn_expr.nodes[1].slot_ref = slot_ref_tags;
        fn_expr.nodes[1].output_scale = -1;
        fn_expr.nodes[1].is_nullable = true;
        fn_expr.nodes[1].label = "tags";

        tplan_node_table_function_node.table_function_node.fnCallExprList.push_back(fn_expr);

        // Set output slot IDs
        tplan_node_table_function_node.table_function_node.outputSlotIds.push_back(slot_desc_id.id);
        tplan_node_table_function_node.table_function_node.outputSlotIds.push_back(
                slot_desc_unnest_tag.id);

        // Set projections
        TExpr texpr_proj0;
        texpr_proj0.nodes.emplace_back();
        texpr_proj0.nodes[0].node_type = TExprNodeType::SLOT_REF;
        texpr_proj0.nodes[0].type = type_desc_int;
        texpr_proj0.nodes[0].num_children = 0;
        texpr_proj0.nodes[0].__set_slot_ref(TSlotRef());
        texpr_proj0.nodes[0].slot_ref = slot_ref_id;
        texpr_proj0.nodes[0].output_scale = -1;
        texpr_proj0.nodes[0].is_nullable = true;
        texpr_proj0.nodes[0].label = "id";

        TExpr texpr_proj1;
        texpr_proj1.nodes.emplace_back();
        texpr_proj1.nodes[0].node_type = TExprNodeType::SLOT_REF;
        texpr_proj1.nodes[0].type = type_desc_int;
        texpr_proj1.nodes[0].num_children = 0;
        texpr_proj1.nodes[0].__set_slot_ref(TSlotRef());
        texpr_proj1.nodes[0].slot_ref = slot_ref_unnest_tag;
        texpr_proj1.nodes[0].output_scale = -1;
        texpr_proj1.nodes[0].is_nullable = true;
        texpr_proj1.nodes[0].label = "tag";

        tplan_node_table_function_node.projections.push_back(texpr_proj0);
        tplan_node_table_function_node.projections.push_back(texpr_proj1);
        tplan_node_table_function_node.output_tuple_id = tuple2.id;
        tplan_node_table_function_node.nereids_id = 144;
        // end of tplan_node_table_function_node
    }

    std::shared_ptr<TableFunctionOperatorX> init_test_operator(
            DescriptorTbl* desc_tbl, const TPlanNode& node,
            OperatorPtr child = std::make_shared<MockSourceOperator>()) {
        runtime_state->set_desc_tbl(desc_tbl);
        auto op = std::make_shared<TableFunctionOperatorX>(obj_pool.get(), node, 0, *desc_tbl);
        child->_row_descriptor = RowDescriptor(*desc_tbl, {tuple0.id});
        EXPECT_TRUE(op->set_child(child));
        EXPECT_TRUE(op->init(node, runtime_state.get()).ok());
        return op;
    }

    std::shared_ptr<TableFunctionOperatorX> create_test_operators(
            DescriptorTbl* desc_tbl, const TPlanNode& tplan_node_table_function_node) {
        LocalStateInfo local_state_info {.parent_profile = runtime_profile.get(),
                                         .scan_ranges = {},
                                         .shared_state = nullptr,
                                         .shared_state_map = {},
                                         .task_idx = 0};
        PipelineXLocalStateBase* local_state = nullptr;
        auto table_func_op = init_test_operator(desc_tbl, tplan_node_table_function_node);
        auto st = table_func_op->prepare(runtime_state.get());
        EXPECT_TRUE(st.ok());

        st = table_func_op->setup_local_state(runtime_state.get(), local_state_info);
        EXPECT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        local_state = runtime_state->get_local_state(table_func_op->operator_id());
        EXPECT_TRUE(local_state);

        st = local_state->open(runtime_state.get());
        EXPECT_TRUE(st.ok()) << "open failed: " << st.to_string();

        return table_func_op;
    }

    void prepare_explode(const TPlanNode& node, std::shared_ptr<TableFunctionOperatorX>* op) {
        TDescriptorTable descriptors;
        descriptors.tupleDescriptors = {tuple0, tuple1, tuple2};
        descriptors.slotDescriptors = {slot_desc_tags, slot_desc_id, slot_desc_unnest_tag,
                                       slot_desc_id_2};
        setup_exec_env();
        DescriptorTbl* desc;
        ASSERT_TRUE(DescriptorTbl::create(obj_pool.get(), descriptors, &desc).ok());
        *op = create_test_operators(desc, node);
    }

    void prepare_compact_explode(std::shared_ptr<TableFunctionOperatorX>* op, int64_t limit = -1) {
        TPlanNode node;
        setup_explode_plan_node(node, false);
        node.row_tuples = {tuple1.id};
        node.table_function_node.__set_child_slot_ids({});
        node.limit = limit;
        ASSERT_NO_FATAL_FAILURE(prepare_explode(node, op));
    }

    // Build the actual final projection from the compact COUNT(*) plan.
    // Exercise expression preparation, the output descriptor and block reuse.
    void prepare_count_projection(std::shared_ptr<TableFunctionOperatorX>* op) {
        TPlanNode node;
        setup_explode_plan_node(node, false);
        node.row_tuples = {tuple1.id};
        node.table_function_node.__set_child_slot_ids({});
        node.table_function_node.outputSlotIds.clear();
        slot_desc_id_2.primitive_type = TPrimitiveType::TINYINT;
        slot_desc_id_2.slotType.types[0].scalar_type.type = TPrimitiveType::TINYINT;
        slot_desc_id_2.nullIndicatorBit = -1;
        TExpr literal;
        auto& expr = literal.nodes.emplace_back();
        expr.node_type = TExprNodeType::INT_LITERAL;
        expr.type = slot_desc_id_2.slotType;
        expr.num_children = 0;
        expr.__set_is_nullable(false);
        expr.__set_int_literal(TIntLiteral());
        expr.int_literal.value = 1;
        node.__set_projections({literal});
        node.__set_output_tuple_id(tuple2.id);

        ASSERT_NO_FATAL_FAILURE(prepare_explode(node, op));
    }

    void push_arrays(TableFunctionOperatorX& op, const ColumnPtr& elements,
                     const std::vector<UInt64>& ends, const std::vector<UInt8>& nulls,
                     bool eos) const {
        auto& state = op.get_local_state(runtime_state.get());
        auto offsets = ColumnOffset64::create();
        auto parent_nulls = ColumnUInt8::create();
        for (auto end : ends) {
            offsets->insert_value(end);
        }
        for (auto is_null : nulls) {
            parent_nulls->insert_value(is_null);
        }
        auto arrays = ColumnArray::create(elements, offsets->get_ptr());
        auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
        auto array_type =
                make_nullable(std::make_shared<DataTypeArray>(op._output_slots.front()->type()));
        Block input;
        input.insert({ColumnNullable::create(std::move(arrays), std::move(parent_nulls)),
                      array_type, "tags"});
        input.insert({int_type->create_column_const_with_default_value(ends.size())
                              ->convert_to_full_column_if_const(),
                      int_type, "id"});
        state._child_block->swap(input);
        state._child_eos = eos;
        ASSERT_TRUE(op.push(runtime_state.get(), state._child_block.get(), eos).ok());
    }

    enum class FirstArray { TWO_VALUES, DEDUPLICATED };

    // Produce one computed ARRAY per pull. With batch_size = 1, [1, 2] is the
    // smallest oversized result and [3] is the smallest nonempty next input.
    // Construct each column here so no fixture reference masks exclusive ownership.
    struct ArraySource final : OperatorX<DummyOperatorLocalState> {
        explicit ArraySource(FirstArray first)
                : OperatorX<DummyOperatorLocalState>(nullptr, 1, -1), first_array(first) {}

        bool is_source() const override { return true; }

        Status get_block_impl(RuntimeState*, Block* block, bool* eos) override {
            *eos = pulls++ == 1;
            if (*eos) {
                before_second_array(*block);
            }
            auto values = ColumnInt32::create();
            if (*eos) {
                values->insert_value(3);
            } else {
                values->insert_value(1);
                if (first_array == FirstArray::TWO_VALUES) {
                    values->insert_value(2);
                }
            }
            auto offsets = ColumnOffset64::create();
            offsets->insert_value(values->size());
            auto array = create_nullable_nested_array_column(std::move(values), std::move(offsets));
            if (!*eos && first_array == FirstArray::DEDUPLICATED) {
                // Model ARRAY_DISTINCT after deduplicating 2,041 equal INTs to [1].
                // Reserve only the backing storage, without building duplicate values.
                // With 32 bytes of padding, 2,040 INTs fit in 8 KiB. One more
                // needs 16 KiB, plus 4 KiB for the nullable elements' null map.
                auto& elements = assert_cast<ColumnArray&>(*array).get_data();
                elements.reserve(2041);
                EXPECT_GT(elements.allocated_bytes(), 16 * 1024);
            }
            block->clear();
            block->insert({make_nullable(std::move(array)),
                           _row_descriptor.tuple_descriptors()[0]->slots()[0]->type(), "tags"});
            return Status::OK();
        }

        const FirstArray first_array;
        int pulls = 0;
        std::function<void(const Block&)> before_second_array;
    };

    // Reproduce the sink's ownership contract. Record batch sizes without
    // retaining a ColumnPtr, just as a direct COUNT(x) consumes its input.
    struct ArraySink final : DataSinkOperatorX<DummySinkLocalState> {
        explicit ArraySink(LargeBlockInput input)
                : DataSinkOperatorX<DummySinkLocalState>(1, 2, 3), _input(input) {}

        LargeBlockInput large_block_input() const override { return _input; }

        Status sink_impl(RuntimeState*, Block* block, bool) override {
            EXPECT_GT(block->allocated_bytes(), 0);
            batches.push_back(block->rows());
            return Status::OK();
        }

        void check_consumed_input(const Block& child_block, const Block& task_block,
                                  FirstArray first) const {
            // Observe both owners before the second allocation. Looking only
            // after execute() returns would miss the peak between pulls.
            EXPECT_EQ(0, child_block.allocated_bytes());
            if (first == FirstArray::DEDUPLICATED) {
                // SUM consumed [1] in one batch. Reusing a small output buffer is
                // fine, but the previous ARRAY_DISTINCT allocation must be gone.
                EXPECT_EQ((std::vector<size_t> {1}), batches);
                EXPECT_LE(task_block.allocated_bytes(), 16 * 1024);
            } else if (_input == LargeBlockInput::DIRECT_COLUMN) {
                EXPECT_EQ((std::vector<size_t> {2}), batches);
                EXPECT_EQ(0, task_block.allocated_bytes());
            } else {
                // SUM(x) must copy [1] then [2]. Only the single-row output
                // buffer can be reused, never the previous input ARRAY.
                EXPECT_EQ((std::vector<size_t> {1, 1}), batches);
            }
        }

        LargeBlockInput _input;
        std::vector<size_t> batches;
    };

    Status prepare_array_pipeline(const PipelinePtr& pipeline, OperatorPtr source,
                                  DataSinkOperatorPtr sink, bool project_slot) {
        setup_exec_env();
        runtime_state->_batch_size = 1;
        TDescriptorTable descriptors;
        descriptors.tupleDescriptors = {tuple0, tuple1, tuple2};
        // Keep only the ARRAY in the child so its retained bytes are unambiguous.
        descriptors.slotDescriptors = {slot_desc_tags, slot_desc_unnest_tag, slot_desc_id_2};
        DescriptorTbl* desc;
        RETURN_IF_ERROR(DescriptorTbl::create(obj_pool.get(), descriptors, &desc));
        TPlanNode node;
        setup_explode_plan_node(node, false);
        node.row_tuples = {tuple1.id};
        node.table_function_node.__set_child_slot_ids({});
        node.table_function_node.outputSlotIds = {slot_desc_unnest_tag.id};
        if (project_slot) {
            // The last owner moves from the projection input to the task output.
            node.__set_projections({node.projections.back()});
            node.__set_output_tuple_id(tuple2.id);
        }
        OperatorPtr root = init_test_operator(desc, node, source);
        RETURN_IF_ERROR(pipeline->add_operator(root, 1));
        RETURN_IF_ERROR(pipeline->add_operator(source, 1));
        RETURN_IF_ERROR(pipeline->set_sink(sink));
        return pipeline->prepare(runtime_state.get());
    }

    void run_array_pipeline(LargeBlockInput input, bool project_slot = false,
                            FirstArray first = FirstArray::TWO_VALUES) {
        auto source = std::make_shared<ArraySource>(first);
        auto sink = std::make_shared<ArraySink>(input);
        auto pipeline = std::make_shared<Pipeline>(0, 1, 1);
        ASSERT_TRUE(prepare_array_pipeline(pipeline, source, sink, project_slot).ok());
        auto fragment = std::make_shared<PipelineFragmentContext>(
                query_ctx->query_id(), TPipelineFragmentParams(), query_ctx, ExecEnv::GetInstance(),
                [](RuntimeState*, Status*) {});
        runtime_state->set_task_execution_context(fragment);
        auto task = std::make_shared<PipelineTask>(pipeline, 0, runtime_state.get(), fragment,
                                                   runtime_profile.get(),
                                                   decltype(PipelineTask::_shared_state_map) {}, 0);
        ASSERT_TRUE(task->prepare({}, 0, TDataSink()).ok());
        query_ctx->get_execution_dependency()->set_ready();
        // Run both pulls in one time slice, as in PipelineTaskTest.TEST_EXECUTE.
        task->_exec_time_slice = 10'000'000'000ULL;
        source->before_second_array = [&](const Block& child_block) {
            sink->check_consumed_input(child_block, *task->_block, first);
        };
        bool done = false;
        ASSERT_TRUE(task->execute(&done).ok());
        EXPECT_TRUE(done);
        EXPECT_EQ(2, source->pulls);
        if (first == FirstArray::DEDUPLICATED) {
            EXPECT_EQ((std::vector<size_t> {1, 1}), sink->batches);
        } else if (input == LargeBlockInput::DIRECT_COLUMN) {
            EXPECT_EQ((std::vector<size_t> {2, 1}), sink->batches);
        } else {
            EXPECT_EQ((std::vector<size_t> {1, 1, 1}), sink->batches);
        }
        ASSERT_TRUE(task->close(Status::OK()).ok());
        ASSERT_TRUE(task->finalize().ok());
    }

    // The child rows are ([1, 2], 2) and ([3], 4). Keeping only id moves it from
    // column 1 to column 0 and exposes any copy that assumes identical positions.
    void expand_with_layout(TPlanNode& node, Block* result) {
        std::shared_ptr<TableFunctionOperatorX> op;
        ASSERT_NO_FATAL_FAILURE(prepare_explode(node, &op));
        auto& state = op->get_local_state(runtime_state.get());
        auto nested = ColumnInt32::create();
        nested->insert_value(1);
        nested->insert_value(2);
        nested->insert_value(3);
        auto offsets = ColumnOffset64::create();
        offsets->insert_value(2);
        offsets->insert_value(3);
        auto array = create_nullable_nested_array_column(std::move(nested), std::move(offsets));
        auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
        auto array_type = make_nullable(std::make_shared<DataTypeArray>(int_type));
        state._child_block->insert({make_nullable(std::move(array)), array_type, "tags"});
        state._child_block->insert(
                {ColumnHelper::create_nullable_column<DataTypeInt32>({2, 4}, {0, 0}), int_type,
                 "id"});
        state._child_eos = true;
        ASSERT_TRUE(op->push(runtime_state.get(), state._child_block.get(), true).ok());
        bool eos = false;
        ASSERT_TRUE(op->pull(runtime_state.get(), result, &eos).ok());
        EXPECT_TRUE(eos);
        if (!node.table_function_node.__isset.child_slot_ids) {
            EXPECT_EQ(0, state._zero_copy_blocks->value());
        }
    }

    TTypeNode type_node_bool;
    TTypeNode type_node_int;
    TTypeNode type_node_arr;
    TTypeDesc type_desc_int;
    TTypeDesc type_desc_array_int;
    TTypeDesc type_desc_boolean;

    ::doris::TSlotId slot_id = 0;
    ::doris::TTupleId tuple_id = 0;
    int32_t col_unique_id = 0;

    TTupleDescriptor tuple0;
    TTupleDescriptor tuple1;
    TTupleDescriptor tuple2;

    TSlotRef slot_ref_id;
    TSlotRef slot_ref_tags;
    TSlotRef slot_ref_unnest_tag;

    TSlotDescriptor slot_desc_id;
    TSlotDescriptor slot_desc_tags;
    TSlotDescriptor slot_desc_unnest_tag;
    TSlotDescriptor slot_desc_id_2;
    TSlotDescriptor slot_desc_unnest_tag2;

    std::unique_ptr<MockRuntimeState> runtime_state;
    std::unique_ptr<ObjectPool> obj_pool;
    std::shared_ptr<QueryContext> query_ctx;
    std::shared_ptr<RuntimeProfile> runtime_profile;
};

TEST_F(UnnestTest, legacy_empty_output_slots_keep_placeholders) {
    TPlanNode node;
    setup_explode_plan_node(node, false);
    node.table_function_node.outputSlotIds.clear();
    Block block;
    ASSERT_NO_FATAL_FAILURE(expand_with_layout(node, &block));
    ASSERT_EQ(3, block.columns());
    ASSERT_EQ(3, block.rows());
    EXPECT_TRUE(block.get_by_position(0).column->is_null_at(0));
    EXPECT_TRUE(block.get_by_position(1).column->is_null_at(0));
    EXPECT_TRUE(ColumnHelper::column_equal(
            block.get_by_position(2).column,
            ColumnHelper::create_nullable_column<DataTypeInt32>({1, 2, 3}, {0, 0, 0})));
}

TEST_F(UnnestTest, empty_child_slot_ids_keep_only_generator) {
    TPlanNode node;
    setup_explode_plan_node(node, false);
    node.row_tuples = {tuple1.id};
    node.table_function_node.outputSlotIds.clear();
    node.table_function_node.__set_child_slot_ids({});
    Block block;
    ASSERT_NO_FATAL_FAILURE(expand_with_layout(node, &block));
    ASSERT_EQ(1, block.columns());
    EXPECT_TRUE(ColumnHelper::column_equal(
            block.get_by_position(0).column,
            ColumnHelper::create_nullable_column<DataTypeInt32>({1, 2, 3}, {0, 0, 0})));
}

TEST_F(UnnestTest, share_whole_element_column_and_reuse_output) {
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_compact_explode(&op));
    runtime_state->_batch_size = 3;
    auto& state = op->get_local_state(runtime_state.get());
    Block result;
    bool eos = false;
    // Exactly one batch. Neither [] nor a NULL array contributes an element.
    // Drop the test's reference before pull so only the operator keeps the data alive.
    auto values = ColumnHelper::create_nullable_column<DataTypeInt32>({10, 0, 20}, {0, 1, 0});
    const auto* original = values.get();
    ASSERT_NO_FATAL_FAILURE(push_arrays(*op, values, {2, 2, 2, 3}, {0, 0, 1, 0}, false));
    values.reset();
    ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_TRUE(op->need_more_input_data(runtime_state.get()));
    ASSERT_EQ(1, result.columns());
    auto first = result.get_by_position(0).column;
    EXPECT_EQ(original, first.get());
    ASSERT_EQ(3, first->size());
    EXPECT_TRUE(first->is_null_at(1));

    // A downstream consumer holds the first output while the same block is refilled.
    result.clear_column_data();
    auto next = ColumnHelper::create_nullable_column<DataTypeInt32>({30}, {0});
    ASSERT_NO_FATAL_FAILURE(push_arrays(*op, next, {1}, {0}, true));
    ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(next.get(), result.get_by_position(0).column.get());
    EXPECT_TRUE(ColumnHelper::column_equal(
            first, ColumnHelper::create_nullable_column<DataTypeInt32>({10, 0, 20}, {0, 1, 0})));
    EXPECT_EQ(2, state._zero_copy_blocks->value());
    EXPECT_EQ(4, state._zero_copy_rows->value());
}

TEST_F(UnnestTest, limit_detaches_shared_elements) {
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_compact_explode(&op, 2));
    auto values = ColumnHelper::create_nullable_column<DataTypeInt32>({1, 0, 3}, {0, 1, 0});
    ASSERT_NO_FATAL_FAILURE(push_arrays(*op, values, {3}, {0}, false));
    Block result;
    bool eos = false;
    ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(1, op->get_local_state(runtime_state.get())._zero_copy_blocks->value());
    EXPECT_TRUE(ColumnHelper::column_equal(
            result.get_by_position(0).column,
            ColumnHelper::create_nullable_column<DataTypeInt32>({1, 0}, {0, 1})));
    // reached_limit() must not truncate another consumer's reference.
    EXPECT_EQ(3, values->size());
}

TEST_F(UnnestTest, skip_hidden_elements_of_null_arrays) {
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_compact_explode(&op));
    auto values = ColumnHelper::create_nullable_column<DataTypeInt32>({1, 2, 3}, {0, 0, 0});
    // Hiding a prefix or suffix leaves a contiguous range. Hiding the middle
    // element makes a gap. None may expose the complete physical element column.
    for (int hidden = 0; hidden < 3; ++hidden) {
        std::vector<UInt8> nulls(3, 0);
        nulls[hidden] = 1;
        ASSERT_NO_FATAL_FAILURE(push_arrays(*op, values, {1, 2, 3}, nulls, false));
        Block result;
        bool eos = false;
        ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
        std::vector<Int32> expected {1, 2, 3};
        expected.erase(expected.begin() + hidden);
        EXPECT_TRUE(ColumnHelper::column_equal(
                result.get_by_position(0).column,
                ColumnHelper::create_nullable_column<DataTypeInt32>(expected, {0, 0})));
    }
    ASSERT_NO_FATAL_FAILURE(push_arrays(*op, values, {1, 2, 3}, {1, 1, 1}, true));
    Block result;
    bool eos = false;
    ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(0, result.rows());
    EXPECT_EQ(0, op->get_local_state(runtime_state.get())._zero_copy_blocks->value());
}

TEST_F(UnnestTest, only_direct_update_count_accepts_large_input) {
    AggFnEvaluator count(false, true, false);
    count._function = std::make_shared<AggregateFunctionCount>(DataTypes {});
    auto sink = std::make_shared<AggSinkOperatorX>();
    sink->_is_merge = false;
    sink->_aggregate_evaluators = {&count};
    EXPECT_EQ(LargeBlockInput::ROW_COUNT_ONLY, sink->large_block_input());

    const auto type = make_nullable(std::make_shared<DataTypeInt32>());
    count._function = std::make_shared<AggregateFunctionCountNotNullUnary>(DataTypes {type});
    count._input_exprs_ctxs = MockSlotRef::create_mock_contexts(0, type);
    EXPECT_EQ(LargeBlockInput::DIRECT_COLUMN, sink->large_block_input());
    sink->_probe_expr_ctxs = count._input_exprs_ctxs;
    EXPECT_EQ(LargeBlockInput::DISABLED, sink->large_block_input());
    sink->_probe_expr_ctxs.clear();
    sink->_is_merge = true;
    EXPECT_EQ(LargeBlockInput::DISABLED, sink->large_block_input());
    sink->_is_merge = false;
    sink->_aggregate_evaluators.push_back(&count);
    EXPECT_EQ(LargeBlockInput::DISABLED, sink->large_block_input());
    sink->_aggregate_evaluators.pop_back();
    count._input_exprs_ctxs = {MockLiteral::create<DataTypeInt32>(1)};
    EXPECT_EQ(LargeBlockInput::DISABLED, sink->large_block_input());
}

TEST_F(UnnestTest, large_column_is_shared_only_with_a_capable_sink) {
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_compact_explode(&op));
    op->configure_large_block_output(LargeBlockInput::DIRECT_COLUMN);
    runtime_state->_batch_size = 2;
    auto& state = op->get_local_state(runtime_state.get());
    Block result;
    bool eos = false;
    auto values = ColumnHelper::create_nullable_column<DataTypeInt32>({1, 2, 0, 4}, {0, 0, 1, 0});
    ASSERT_NO_FATAL_FAILURE(push_arrays(*op, values, {2, 4}, {0, 0}, false));
    ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
    EXPECT_FALSE(eos);
    ASSERT_EQ(4, result.rows());
    EXPECT_EQ(values.get(), result.get_by_position(0).column.get());
    EXPECT_TRUE(result.get_by_position(0).column->is_null_at(2));
    EXPECT_TRUE(op->need_more_input_data(runtime_state.get()));

    // Reusing the block must neither mutate the borrowed column nor count a
    // batch-sized column as another large block.
    result.clear_column_data();
    auto next = ColumnHelper::create_nullable_column<DataTypeInt32>({5, 6}, {0, 0});
    ASSERT_NO_FATAL_FAILURE(push_arrays(*op, next, {2}, {0}, true));
    ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_EQ(next.get(), result.get_by_position(0).column.get());
    EXPECT_EQ(4, values->size());
    EXPECT_EQ(2, state._zero_copy_blocks->value());
    EXPECT_EQ(1, state._large_zero_copy_blocks->value());
    EXPECT_EQ(4, state._large_zero_copy_rows->value());
}

TEST_F(UnnestTest, large_column_capacity_ratio) {
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_compact_explode(&op));
    op->configure_large_block_output(LargeBlockInput::DIRECT_COLUMN);
    runtime_state->_batch_size = 1023;

    // Both arrays exceed one batch and fit the direct COUNT budgets. Reserve
    // the same 20 KiB as in the one-element SUM case. Exactly 1,024 nullable
    // INTs use a quarter of that storage. One more should enable sharing.
    for (size_t rows : {1024, 1025}) {
        auto values =
                ColumnNullable::create(ColumnInt32::create(rows, 1), ColumnUInt8::create(rows, 0));
        values->reserve(2041);
        ASSERT_EQ(20 * 1024, values->allocated_bytes());
        ColumnPtr elements = std::move(values);
        ASSERT_NO_FATAL_FAILURE(push_arrays(*op, elements, {rows}, {0}, rows == 1025));
        Block result;
        bool eos = false;
        ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
        if (rows == 1024) {
            // A range copy must drain the last row before the next array arrives.
            ASSERT_EQ(1023, result.rows());
            result.clear_column_data();
            ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
            EXPECT_EQ(1, result.rows());
            EXPECT_FALSE(eos);
        } else {
            EXPECT_EQ(elements.get(), result.get_by_position(0).column.get());
            EXPECT_EQ(rows, result.rows());
            EXPECT_TRUE(eos);
        }
    }
}

TEST_F(UnnestTest, large_column_row_budget) {
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_compact_explode(&op));
    op->configure_large_block_output(LargeBlockInput::ROW_COUNT_ONLY);
    runtime_state->_batch_size = 8192;
    constexpr size_t max_rows = 2 * 1024 * 1024;
    for (size_t rows : {max_rows, max_rows + 1}) {
        ColumnPtr values =
                ColumnNullable::create(ColumnInt32::create(rows, 42), ColumnUInt8::create(rows, 0));
        ASSERT_NO_FATAL_FAILURE(push_arrays(*op, values, {rows}, {0}, false));
        Block result;
        bool eos = false;
        ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
        EXPECT_FALSE(eos);
        if (rows == max_rows) {
            EXPECT_EQ(values.get(), result.get_by_position(0).column.get());
            EXPECT_EQ(rows, result.rows());
        } else {
            EXPECT_EQ(8192, result.rows());
            EXPECT_FALSE(op->need_more_input_data(runtime_state.get()));
        }
    }
    EXPECT_EQ(1, op->get_local_state(runtime_state.get())._large_zero_copy_blocks->value());
}

TEST_F(UnnestTest, large_string_column_byte_budget) {
    slot_desc_tags.slotType.types[1].scalar_type.type = TPrimitiveType::STRING;
    slot_desc_unnest_tag.slotType.types[0].scalar_type.type = TPrimitiveType::STRING;
    slot_desc_unnest_tag.primitive_type = TPrimitiveType::STRING;
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_compact_explode(&op));
    op->configure_large_block_output(LargeBlockInput::DIRECT_COLUMN);
    runtime_state->_batch_size = 16;

    // At 32 elements only the byte limit can force a split. Include each string's
    // offset and NULL flag in the 16 MiB, then lengthen the last value by one byte.
    constexpr size_t rows = 32;
    constexpr size_t max_bytes = 16 * 1024 * 1024;
    constexpr size_t length = max_bytes / rows - sizeof(UInt32) - sizeof(UInt8);
    const std::string value(length + 1, 'a');
    for (size_t extra : {0, 1}) {
        auto strings = ColumnString::create();
        for (size_t i = 0; i < rows; ++i) {
            strings->insert_data(value.data(), length + (i == rows - 1 ? extra : 0));
        }
        ColumnPtr elements =
                ColumnNullable::create(std::move(strings), ColumnUInt8::create(rows, 0));
        ASSERT_EQ(max_bytes + extra, elements->byte_size());
        ASSERT_NO_FATAL_FAILURE(push_arrays(*op, elements, {rows}, {0}, extra == 1));
        Block result;
        bool eos = false;
        ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
        ASSERT_FALSE(eos);
        if (extra == 0) {
            EXPECT_EQ(rows, result.rows());
            EXPECT_EQ(elements.get(), result.get_by_position(0).column.get());
        } else {
            ASSERT_EQ(16, result.rows());
            result.clear_column_data();
            ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
            ASSERT_TRUE(eos);
            ASSERT_EQ(16, result.rows());
            EXPECT_EQ(length + 1, result.get_by_position(0).column->get_data_at(15).size);
        }
    }
    EXPECT_EQ(1, op->get_local_state(runtime_state.get())._large_zero_copy_blocks->value());
}

TEST_F(UnnestTest, large_column_requires_safe_projection_and_no_limit) {
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_compact_explode(&op, 2));
    op->configure_large_block_output(LargeBlockInput::ROW_COUNT_ONLY);
    EXPECT_EQ(LargeBlockInput::DISABLED, op->_large_block_output);
    op->_limit = -1;
    auto& projection = op->set_projection_for_test(RowDescriptor {});
    projection.projections = {MockLiteral::create<DataTypeInt32>(1)};
    op->configure_large_block_output(LargeBlockInput::ROW_COUNT_ONLY);
    EXPECT_EQ(LargeBlockInput::DISABLED, op->_large_block_output);
    projection.projections = {MockLiteral::create<DataTypeInt8>(1)};
    op->configure_large_block_output(LargeBlockInput::DIRECT_COLUMN);
    EXPECT_EQ(LargeBlockInput::DISABLED, op->_large_block_output);
    projection.intermediate_projections = {projection.projections};
    op->configure_large_block_output(LargeBlockInput::ROW_COUNT_ONLY);
    EXPECT_EQ(LargeBlockInput::DISABLED, op->_large_block_output);
    projection.intermediate_projections.clear();
    op->configure_large_block_output(LargeBlockInput::ROW_COUNT_ONLY);
    EXPECT_EQ(LargeBlockInput::ROW_COUNT_ONLY, op->_large_block_output);
}

TEST_F(UnnestTest, release_copied_array_before_next_input) {
    run_array_pipeline(LargeBlockInput::DISABLED);
}

TEST_F(UnnestTest, release_deduplicated_elements_before_next_input) {
    // One visible element fits exactly in a batch, so the oversized COUNT
    // cleanup cannot help. The second pull observes the previous task block.
    run_array_pipeline(LargeBlockInput::DISABLED, false, FirstArray::DEDUPLICATED);
}

TEST_F(UnnestTest, release_consumed_elements_before_next_input) {
    run_array_pipeline(LargeBlockInput::DIRECT_COLUMN);
}

TEST_F(UnnestTest, release_projected_elements_before_next_input) {
    run_array_pipeline(LargeBlockInput::DIRECT_COLUMN, true);
}

TEST_F(UnnestTest, count_star_keeps_literal_across_large_and_small_blocks) {
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_count_projection(&op));
    op->configure_large_block_output(LargeBlockInput::ROW_COUNT_ONLY);
    // Two rows cross the smallest batch limit. One more row exercises reuse
    // on a short final block without allocating a large test fixture.
    runtime_state->_batch_size = 1;
    Block result;
    bool eos = false;
    for (size_t rows : {2, 1}) {
        result.clear_column_data();
        // NULL elements still contribute to COUNT(*).
        ColumnPtr values =
                ColumnNullable::create(ColumnInt32::create(rows, 0), ColumnUInt8::create(rows, 1));
        ASSERT_NO_FATAL_FAILURE(push_arrays(*op, values, {rows}, {0}, rows == 1));
        values.reset();
        ASSERT_TRUE(op->get_block_after_projects(runtime_state.get(), &result, &eos).ok());
        EXPECT_EQ(rows == 1, eos);
        if (rows > 1) {
            EXPECT_EQ(0, op->get_local_state(runtime_state.get())._origin_block.allocated_bytes());
        }
        ASSERT_EQ(1, result.columns());
        ASSERT_EQ(rows, result.rows());
        const auto& column = result.get_by_position(0).column;
        const auto* literal = check_and_get_column<ColumnConst>(column.get());
        ASSERT_NE(nullptr, literal);
        EXPECT_EQ(1, literal->get_data_column().size());
        EXPECT_EQ(1, literal->get_data_column().get_int(0));
    }
}

TEST_F(UnnestTest, ordinary_consumer_receives_materialized_literal) {
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_count_projection(&op));
    runtime_state->_batch_size = 2;
    auto values = ColumnHelper::create_nullable_column<DataTypeInt32>({1, 2, 3}, {0, 0, 0});
    ASSERT_NO_FATAL_FAILURE(push_arrays(*op, values, {3}, {0}, true));
    Block result;
    bool eos = false;
    ASSERT_TRUE(op->get_block_after_projects(runtime_state.get(), &result, &eos).ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(2, result.rows());
    const auto& column = result.get_by_position(0).column;
    EXPECT_TRUE(is_column<ColumnInt8>(*column));
    EXPECT_EQ(1, column->get_int(1));
}

TEST_F(UnnestTest, oversized_array_keeps_copying_until_last_batch) {
    std::shared_ptr<TableFunctionOperatorX> op;
    ASSERT_NO_FATAL_FAILURE(prepare_compact_explode(&op));
    runtime_state->_batch_size = 2;
    auto values = ColumnHelper::create_nullable_column<DataTypeInt32>({1, 2, 3}, {0, 0, 0});
    ASSERT_NO_FATAL_FAILURE(push_arrays(*op, values, {3}, {0}, true));
    Block result;
    bool eos = false;
    ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
    ASSERT_FALSE(eos);
    EXPECT_TRUE(ColumnHelper::column_equal(
            result.get_by_position(0).column,
            ColumnHelper::create_nullable_column<DataTypeInt32>({1, 2}, {0, 0})));
    result.clear_column_data();
    ASSERT_TRUE(op->pull(runtime_state.get(), &result, &eos).ok());
    EXPECT_TRUE(eos);
    EXPECT_TRUE(ColumnHelper::column_equal(
            result.get_by_position(0).column,
            ColumnHelper::create_nullable_column<DataTypeInt32>({3}, {0})));
    EXPECT_EQ(0, op->get_local_state(runtime_state.get())._zero_copy_blocks->value());
}

TEST_F(UnnestTest, compact_mapping_follows_source_list_order) {
    // The child has [id, tags, k]. Request [k, id, tag] to distinguish the wire
    // order from both descriptor order and ascending slot IDs.
    auto k = slot_desc_id;
    k.id = slot_id++;
    k.colName = "k";
    k.col_unique_id = col_unique_id++;
    auto output_k = k;
    output_k.id = slot_id++;
    output_k.parent = tuple2.id;
    TDescriptorTable descriptors;
    descriptors.tupleDescriptors = {tuple0, tuple1, tuple2};
    descriptors.slotDescriptors = {slot_desc_id,         slot_desc_tags, k,
                                   slot_desc_unnest_tag, output_k,       slot_desc_id_2};
    setup_exec_env();
    DescriptorTbl* desc;
    ASSERT_TRUE(DescriptorTbl::create(obj_pool.get(), descriptors, &desc).ok());
    TPlanNode node;
    setup_explode_plan_node(node, false);
    node.projections.clear();
    node.row_tuples = {tuple2.id, tuple1.id};
    node.table_function_node.__set_child_slot_ids({k.id, slot_desc_id.id});
    node.table_function_node.outputSlotIds = {output_k.id, slot_desc_id_2.id,
                                              slot_desc_unnest_tag.id};
    auto op = create_test_operators(desc, node);
    ASSERT_EQ(2, op->_child_columns.size());
    EXPECT_EQ(2, op->_child_columns[0].input);
    EXPECT_EQ(0, op->_child_columns[0].output);
    EXPECT_EQ(0, op->_child_columns[1].input);
    EXPECT_EQ(1, op->_child_columns[1].output);
}

TEST_F(UnnestTest, compact_index_respects_memory_limit) {
    // Keep 1,000 scalar columns and drop only the array used by explode. The final
    // 1,000 (input, output) pairs fit in 12 KiB, but the temporary hash index does not.
    TPlanNode node;
    setup_explode_plan_node(node, false);
    node.projections.clear();
    node.row_tuples = {tuple2.id, tuple1.id};
    auto& fn = node.table_function_node;
    fn.__set_child_slot_ids({});
    fn.outputSlotIds.clear();
    TDescriptorTable descriptors;
    descriptors.tupleDescriptors = {tuple0, tuple1, tuple2};
    descriptors.slotDescriptors = {slot_desc_tags, slot_desc_unnest_tag};
    for (int i = 0; i < 1000; ++i) {
        auto column = slot_desc_id;
        column.id = slot_id++;
        column.col_unique_id = col_unique_id++;
        descriptors.slotDescriptors.push_back(column);
        fn.child_slot_ids.push_back(column.id);
        column.id = slot_id++;
        column.parent = tuple2.id;
        descriptors.slotDescriptors.push_back(column);
        fn.outputSlotIds.push_back(column.id);
    }
    fn.outputSlotIds.push_back(slot_desc_unnest_tag.id);
    setup_exec_env();
    DescriptorTbl* desc;
    ASSERT_TRUE(DescriptorTbl::create(obj_pool.get(), descriptors, &desc).ok());
    auto op = init_test_operator(desc, node);

    // Apply the limit only to prepare(), using the same exception boundary as FragmentMgr.
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "table-function-index", 12 * 1024);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    Status status;
    ASSIGN_STATUS_IF_CATCH_EXCEPTION(status = op->prepare(runtime_state.get()), status);
    EXPECT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
}

TEST_F(UnnestTest, reject_invalid_compact_layout) {
    TDescriptorTable descriptors;
    descriptors.tupleDescriptors = {tuple0, tuple1, tuple2};
    descriptors.slotDescriptors = {slot_desc_id, slot_desc_tags, slot_desc_unnest_tag,
                                   slot_desc_id_2};
    setup_exec_env();
    DescriptorTbl* desc;
    ASSERT_TRUE(DescriptorTbl::create(obj_pool.get(), descriptors, &desc).ok());
    TPlanNode node;
    setup_explode_plan_node(node, false);
    node.projections.clear();
    node.row_tuples = {tuple2.id, tuple1.id};

    // The expanded row has a child column, so an empty source list cannot fill it.
    node.table_function_node.__set_child_slot_ids({});
    auto wrong_width = init_test_operator(desc, node)->prepare(runtime_state.get());
    ASSERT_FALSE(wrong_width.ok());
    EXPECT_NE(std::string_view::npos, wrong_width.msg().find("2 output slots for 0 child columns"));

    // The destination ID exists in the descriptor table but not in the child's row.
    node.table_function_node.__set_child_slot_ids({slot_desc_id_2.id});
    auto missing_source = init_test_operator(desc, node)->prepare(runtime_state.get());
    ASSERT_FALSE(missing_source.ok());
    EXPECT_NE(std::string_view::npos, missing_source.msg().find("cannot find child slot"));
}

TEST_F(UnnestTest, pruned_outer_predicate_and_unmatched_row) {
    TPlanNode node;
    setup_plan_node(node, true);
    node.row_tuples = {tuple2.id, tuple1.id};
    node.table_function_node.__set_child_slot_ids({slot_desc_id.id});
    node.table_function_node.outputSlotIds = {slot_desc_id_2.id, slot_desc_unnest_tag.id};
    // Evaluate tag = id on the compact row. The first child matches tag 2.
    // The second has only tag 3, so the left join must emit (4, NULL) exactly once.
    auto& id = node.table_function_node.expand_conjuncts[0].nodes[2].slot_ref;
    id.slot_id = slot_desc_id_2.id;
    id.tuple_id = tuple2.id;
    Block block;
    ASSERT_NO_FATAL_FAILURE(expand_with_layout(node, &block));
    ASSERT_EQ(2, block.columns());
    EXPECT_TRUE(ColumnHelper::column_equal(
            block.get_by_position(0).column,
            ColumnHelper::create_nullable_column<DataTypeInt32>({2, 4}, {0, 0})));
    EXPECT_TRUE(ColumnHelper::column_equal(
            block.get_by_position(1).column,
            ColumnHelper::create_nullable_column<DataTypeInt32>({2, 0}, {0, 1})));
}

TEST_F(UnnestTest, inner) {
    TDescriptorTable desc_table;
    desc_table.tupleDescriptors.push_back(tuple0);
    desc_table.tupleDescriptors.push_back(tuple1);
    desc_table.tupleDescriptors.push_back(tuple2);

    desc_table.slotDescriptors.push_back(slot_desc_id);
    desc_table.slotDescriptors.push_back(slot_desc_tags);
    desc_table.slotDescriptors.push_back(slot_desc_unnest_tag);
    desc_table.slotDescriptors.push_back(slot_desc_id_2);
    desc_table.slotDescriptors.push_back(slot_desc_unnest_tag2);

    setup_exec_env();

    // Set main TPlanNode properties
    TPlanNode tplan_node_table_function_node;
    setup_plan_node(tplan_node_table_function_node, false);

    DescriptorTbl* desc_tbl;
    auto st = DescriptorTbl::create(obj_pool.get(), desc_table, &desc_tbl);
    EXPECT_TRUE(st.ok());

    DataTypePtr data_type_int(std::make_shared<DataTypeInt32>());
    auto data_type_int_nullable = make_nullable(data_type_int);
    DataTypePtr data_type_array_type(std::make_shared<DataTypeArray>(data_type_int_nullable));
    auto data_type_array_type_nullable = make_nullable(data_type_array_type);

    auto build_input_block = [&](const std::vector<int32_t>& ids,
                                 const std::vector<std::vector<int32_t>>& array_rows) {
        auto result_block = std::make_unique<Block>();
        auto id_column = ColumnInt32::create();
        for (const auto& id : ids) {
            id_column->insert_data((const char*)(&id), 0);
        }
        result_block->insert(ColumnWithTypeAndName(make_nullable(std::move(id_column)),
                                                   data_type_int_nullable, "id"));

        auto arr_data_column = ColumnInt32::create();
        auto arr_offsets_column = ColumnOffset64::create();
        std::vector<ColumnArray::Offset64> offsets;
        offsets.push_back(0);

        for (const auto& array_row : array_rows) {
            for (const auto& v : array_row) {
                arr_data_column->insert_data((const char*)(&v), 0);
            }
            offsets.push_back(arr_data_column->size());
        }
        for (size_t i = 1; i < offsets.size(); i++) {
            arr_offsets_column->insert_data((const char*)(&offsets[i]), 0);
        }
        auto array_column = ColumnArray::create(make_nullable(std::move(arr_data_column)),
                                                std::move(arr_offsets_column));
        result_block->insert(ColumnWithTypeAndName(make_nullable(std::move(array_column)),
                                                   data_type_array_type_nullable, "tags"));
        return result_block;
    };

    {
        std::shared_ptr<TableFunctionOperatorX> table_func_op =
                create_test_operators(desc_tbl, tplan_node_table_function_node);
        auto* local_state = runtime_state->get_local_state(table_func_op->operator_id());
        auto* table_func_local_state = dynamic_cast<TableFunctionLocalState*>(local_state);
        std::vector<int32_t> ids = {1, 2};
        auto input_block = build_input_block(ids, {{1, 2, 1, 4, 5}, {1, 3, 3, 4, 5}});

        table_func_local_state->_child_block = std::move(input_block);
        table_func_local_state->_child_eos = true;

        auto expected_output_block = table_func_local_state->_child_block->clone_empty();
        auto unnested_tag_column = ColumnInt32::create();
        unnested_tag_column->insert_data((const char*)(ids.data()), 0);
        unnested_tag_column->insert_data((const char*)(ids.data()), 0);
        expected_output_block.insert(ColumnWithTypeAndName(
                make_nullable(std::move(unnested_tag_column)), data_type_int_nullable, "tag"));
        auto mutable_columns = std::move(expected_output_block).mutate_columns();
        mutable_columns[0]->insert_from(
                *table_func_local_state->_child_block->get_by_position(0).column, 0);
        mutable_columns[0]->insert_from(
                *table_func_local_state->_child_block->get_by_position(0).column, 0);
        mutable_columns[1]->insert_default();
        mutable_columns[1]->insert_default();
        expected_output_block.set_columns(std::move(mutable_columns));

        // std::cout << "input block: \n"
        //           << table_func_local_state->_child_block->dump_data() << std::endl;
        st = table_func_op->push(runtime_state.get(), table_func_local_state->_child_block.get(),
                                 table_func_local_state->_child_eos);
        ASSERT_TRUE(st.ok()) << "push failed: " << st.to_string();

        bool eos = false;
        Block output_block;
        st = table_func_op->pull(runtime_state.get(), &output_block, &eos);
        ASSERT_TRUE(st.ok()) << "pull failed: " << st.to_string();
        // std::cout << "output block: \n" << output_block.dump_data() << std::endl;
        // std::cout << "expected output block: \n" << expected_output_block.dump_data() << std::endl;
        EXPECT_FALSE(eos);
        EXPECT_TRUE(ColumnHelper::block_equal(output_block, expected_output_block));

        output_block.clear();
        st = table_func_op->pull(runtime_state.get(), &output_block, &eos);
        ASSERT_TRUE(st.ok()) << "pull failed: " << st.to_string();
        // std::cout << "output block: \n" << output_block.dump_data() << std::endl;
        EXPECT_TRUE(output_block.rows() == 0);
        // EXPECT_TRUE(eos);
    }
}

TEST_F(UnnestTest, outer) {
    TDescriptorTable desc_table;
    desc_table.tupleDescriptors.push_back(tuple0);
    desc_table.tupleDescriptors.push_back(tuple1);
    desc_table.tupleDescriptors.push_back(tuple2);

    desc_table.slotDescriptors.push_back(slot_desc_id);
    desc_table.slotDescriptors.push_back(slot_desc_tags);
    desc_table.slotDescriptors.push_back(slot_desc_unnest_tag);
    desc_table.slotDescriptors.push_back(slot_desc_id_2);
    desc_table.slotDescriptors.push_back(slot_desc_unnest_tag2);

    setup_exec_env();

    // Set main TPlanNode properties
    TPlanNode tplan_node_table_function_node;
    setup_plan_node(tplan_node_table_function_node, true);

    DescriptorTbl* desc_tbl;
    auto st = DescriptorTbl::create(obj_pool.get(), desc_table, &desc_tbl);
    EXPECT_TRUE(st.ok());

    DataTypePtr data_type_int(std::make_shared<DataTypeInt32>());
    auto data_type_int_nullable = make_nullable(data_type_int);
    DataTypePtr data_type_array_type(std::make_shared<DataTypeArray>(data_type_int_nullable));
    auto data_type_array_type_nullable = make_nullable(data_type_array_type);

    auto build_input_block = [&](const std::vector<int32_t>& ids,
                                 const std::vector<std::vector<int32_t>>& array_rows) {
        auto result_block = std::make_unique<Block>();
        auto id_column = ColumnInt32::create();
        for (const auto& id : ids) {
            id_column->insert_data((const char*)(&id), 0);
        }
        result_block->insert(ColumnWithTypeAndName(make_nullable(std::move(id_column)),
                                                   data_type_int_nullable, "id"));

        auto arr_data_column = ColumnInt32::create();
        auto arr_offsets_column = ColumnOffset64::create();
        std::vector<ColumnArray::Offset64> offsets;
        offsets.push_back(0);

        for (const auto& array_row : array_rows) {
            for (const auto& v : array_row) {
                arr_data_column->insert_data((const char*)(&v), 0);
            }
            offsets.push_back(arr_data_column->size());
        }
        for (size_t i = 1; i < offsets.size(); i++) {
            arr_offsets_column->insert_data((const char*)(&offsets[i]), 0);
        }
        auto array_column = ColumnArray::create(make_nullable(std::move(arr_data_column)),
                                                std::move(arr_offsets_column));
        result_block->insert(ColumnWithTypeAndName(make_nullable(std::move(array_column)),
                                                   data_type_array_type_nullable, "tags"));
        return result_block;
    };

    {
        std::shared_ptr<TableFunctionOperatorX> table_func_op =
                create_test_operators(desc_tbl, tplan_node_table_function_node);
        auto* local_state = runtime_state->get_local_state(table_func_op->operator_id());
        auto* table_func_local_state = dynamic_cast<TableFunctionLocalState*>(local_state);

        std::vector<int32_t> ids = {1, 2};
        auto input_block = build_input_block(ids, {{1, 2, 1, 4, 5}, {1, 3, 3, 4, 5}});

        table_func_local_state->_child_block = std::move(input_block);
        table_func_local_state->_child_eos = true;

        auto expected_output_block = table_func_local_state->_child_block->clone_empty();
        auto unnested_tag_column = ColumnInt32::create();
        unnested_tag_column->insert_data((const char*)(ids.data()), 0);
        unnested_tag_column->insert_data((const char*)(ids.data()), 0);
        expected_output_block.insert(ColumnWithTypeAndName(
                make_nullable(std::move(unnested_tag_column)), data_type_int_nullable, "tag"));
        auto mutable_columns = std::move(expected_output_block).mutate_columns();
        mutable_columns[0]->insert_from(
                *table_func_local_state->_child_block->get_by_position(0).column, 0);
        mutable_columns[0]->insert_from(
                *table_func_local_state->_child_block->get_by_position(0).column, 0);
        mutable_columns[1]->insert_default();
        mutable_columns[1]->insert_default();
        expected_output_block.set_columns(std::move(mutable_columns));

        // std::cout << "input block: \n"
        //           << table_func_local_state->_child_block->dump_data() << std::endl;
        st = table_func_op->push(runtime_state.get(), table_func_local_state->_child_block.get(),
                                 table_func_local_state->_child_eos);
        ASSERT_TRUE(st.ok()) << "push failed: " << st.to_string();

        bool eos = false;
        Block output_block;
        st = table_func_op->pull(runtime_state.get(), &output_block, &eos);
        ASSERT_TRUE(st.ok()) << "pull failed: " << st.to_string();
        // std::cout << "output block: \n" << output_block.dump_data() << std::endl;
        // std::cout << "expected output block: \n" << expected_output_block.dump_data() << std::endl;
        EXPECT_FALSE(eos);
        EXPECT_TRUE(ColumnHelper::block_equal(output_block, expected_output_block));

        output_block.clear();
        expected_output_block.clear_column_data();
        mutable_columns = std::move(expected_output_block).mutate_columns();
        mutable_columns[0]->insert_from(
                *table_func_local_state->_child_block->get_by_position(0).column, 1);
        mutable_columns[1]->insert_default();
        mutable_columns[2]->insert_default();
        expected_output_block.set_columns(std::move(mutable_columns));
        st = table_func_op->pull(runtime_state.get(), &output_block, &eos);
        ASSERT_TRUE(st.ok()) << "pull failed: " << st.to_string();
        // std::cout << "output block: \n" << output_block.dump_data() << std::endl;
        // std::cout << "expected output block: \n" << expected_output_block.dump_data() << std::endl;
        EXPECT_TRUE(eos);
        EXPECT_TRUE(ColumnHelper::block_equal(output_block, expected_output_block));
    }
}

// Test inner mode fast path with NULL and empty arrays (they should be skipped)
TEST_F(UnnestTest, inner_with_nulls_fast_path) {
    TDescriptorTable desc_table;
    desc_table.tupleDescriptors.push_back(tuple0);
    desc_table.tupleDescriptors.push_back(tuple1);
    desc_table.tupleDescriptors.push_back(tuple2);
    desc_table.slotDescriptors.push_back(slot_desc_id);
    desc_table.slotDescriptors.push_back(slot_desc_tags);
    desc_table.slotDescriptors.push_back(slot_desc_unnest_tag);
    desc_table.slotDescriptors.push_back(slot_desc_id_2);
    desc_table.slotDescriptors.push_back(slot_desc_unnest_tag2);

    setup_exec_env();
    runtime_state->_batch_size = 4096;

    TPlanNode tplan_node;
    setup_explode_plan_node(tplan_node, false); // inner, no conjuncts → fast path

    DescriptorTbl* desc_tbl;
    auto st = DescriptorTbl::create(obj_pool.get(), desc_table, &desc_tbl);
    EXPECT_TRUE(st.ok());

    DataTypePtr data_type_int(std::make_shared<DataTypeInt32>());
    auto data_type_int_nullable = make_nullable(data_type_int);
    DataTypePtr data_type_array_type(std::make_shared<DataTypeArray>(data_type_int_nullable));
    auto data_type_array_type_nullable = make_nullable(data_type_array_type);

    // Build input: ids=[1,2,3,4,5], arrays=[[10,20,30], NULL, [40,50], [], [60]]
    auto build_input = [&]() {
        auto result_block = std::make_unique<Block>();

        auto id_column = ColumnInt32::create();
        for (int32_t id : {1, 2, 3, 4, 5}) {
            id_column->insert_data((const char*)(&id), 0);
        }
        result_block->insert(ColumnWithTypeAndName(make_nullable(std::move(id_column)),
                                                   data_type_int_nullable, "id"));

        auto arr_data = ColumnInt32::create();
        auto arr_offsets = ColumnOffset64::create();
        auto arr_nullmap = ColumnUInt8::create();

        // Row 0: [10, 20, 30]
        for (int32_t v : {10, 20, 30}) {
            arr_data->insert_data((const char*)(&v), 0);
        }
        ColumnArray::Offset64 off = 3;
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(0);

        // Row 1: NULL
        arr_offsets->insert_data((const char*)(&off), 0); // same offset
        arr_nullmap->get_data().push_back(1);

        // Row 2: [40, 50]
        for (int32_t v : {40, 50}) {
            arr_data->insert_data((const char*)(&v), 0);
        }
        off = 5;
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(0);

        // Row 3: []
        arr_offsets->insert_data((const char*)(&off), 0); // same offset
        arr_nullmap->get_data().push_back(0);

        // Row 4: [60]
        int32_t v60 = 60;
        arr_data->insert_data((const char*)(&v60), 0);
        off = 6;
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(0);

        auto array_column =
                ColumnArray::create(make_nullable(std::move(arr_data)), std::move(arr_offsets));
        auto nullable_array =
                ColumnNullable::create(std::move(array_column), std::move(arr_nullmap));
        result_block->insert(ColumnWithTypeAndName(std::move(nullable_array),
                                                   data_type_array_type_nullable, "tags"));
        return result_block;
    };

    {
        auto table_func_op = create_test_operators(desc_tbl, tplan_node);
        auto* local_state = runtime_state->get_local_state(table_func_op->operator_id());
        auto* tfl = dynamic_cast<TableFunctionLocalState*>(local_state);

        tfl->_child_block = build_input();
        tfl->_child_eos = true;

        st = table_func_op->push(runtime_state.get(), tfl->_child_block.get(), tfl->_child_eos);
        ASSERT_TRUE(st.ok()) << "push failed: " << st.to_string();

        bool eos = false;
        Block output_block;
        st = table_func_op->pull(runtime_state.get(), &output_block, &eos);
        ASSERT_TRUE(st.ok()) << "pull failed: " << st.to_string();

        // Expected: 6 rows — NULL row (id=2) and empty row (id=4) are skipped
        EXPECT_EQ(output_block.rows(), 6);

        // Verify ids: [1,1,1,3,3,5]
        auto id_col = output_block.get_by_position(0).column;
        auto check_id = [&](size_t row, int32_t expected) {
            auto field = (*id_col)[row];
            EXPECT_EQ(field.get<TYPE_INT>(), expected) << "row " << row;
        };
        check_id(0, 1);
        check_id(1, 1);
        check_id(2, 1);
        check_id(3, 3);
        check_id(4, 3);
        check_id(5, 5);

        // Verify tags: [10,20,30,40,50,60]
        auto tag_col = output_block.get_by_position(2).column;
        auto check_tag = [&](size_t row, int32_t expected) {
            auto field = (*tag_col)[row];
            EXPECT_EQ(field.get<TYPE_INT>(), expected) << "row " << row;
        };
        check_tag(0, 10);
        check_tag(1, 20);
        check_tag(2, 30);
        check_tag(3, 40);
        check_tag(4, 50);
        check_tag(5, 60);
    }
}

// Test outer mode fast path with NULL and empty arrays (should emit NULL rows)
TEST_F(UnnestTest, outer_with_nulls_fast_path) {
    TDescriptorTable desc_table;
    desc_table.tupleDescriptors.push_back(tuple0);
    desc_table.tupleDescriptors.push_back(tuple1);
    desc_table.tupleDescriptors.push_back(tuple2);
    desc_table.slotDescriptors.push_back(slot_desc_id);
    desc_table.slotDescriptors.push_back(slot_desc_tags);
    desc_table.slotDescriptors.push_back(slot_desc_unnest_tag);
    desc_table.slotDescriptors.push_back(slot_desc_id_2);
    desc_table.slotDescriptors.push_back(slot_desc_unnest_tag2);

    setup_exec_env();
    runtime_state->_batch_size = 4096;

    TPlanNode tplan_node;
    setup_explode_plan_node(tplan_node, true); // outer, no conjuncts → fast path

    DescriptorTbl* desc_tbl;
    auto st = DescriptorTbl::create(obj_pool.get(), desc_table, &desc_tbl);
    EXPECT_TRUE(st.ok());

    DataTypePtr data_type_int(std::make_shared<DataTypeInt32>());
    auto data_type_int_nullable = make_nullable(data_type_int);
    DataTypePtr data_type_array_type(std::make_shared<DataTypeArray>(data_type_int_nullable));
    auto data_type_array_type_nullable = make_nullable(data_type_array_type);

    // Build input: ids=[1,2,3,4,5], arrays=[[10,20], NULL, [30], [], [40,50]]
    auto build_input = [&]() {
        auto result_block = std::make_unique<Block>();

        auto id_column = ColumnInt32::create();
        for (int32_t id : {1, 2, 3, 4, 5}) {
            id_column->insert_data((const char*)(&id), 0);
        }
        result_block->insert(ColumnWithTypeAndName(make_nullable(std::move(id_column)),
                                                   data_type_int_nullable, "id"));

        auto arr_data = ColumnInt32::create();
        auto arr_offsets = ColumnOffset64::create();
        auto arr_nullmap = ColumnUInt8::create();

        // Row 0: [10, 20]
        for (int32_t v : {10, 20}) {
            arr_data->insert_data((const char*)(&v), 0);
        }
        ColumnArray::Offset64 off = 2;
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(0);

        // Row 1: NULL
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(1);

        // Row 2: [30]
        int32_t v30 = 30;
        arr_data->insert_data((const char*)(&v30), 0);
        off = 3;
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(0);

        // Row 3: []
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(0);

        // Row 4: [40, 50]
        for (int32_t v : {40, 50}) {
            arr_data->insert_data((const char*)(&v), 0);
        }
        off = 5;
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(0);

        auto array_column =
                ColumnArray::create(make_nullable(std::move(arr_data)), std::move(arr_offsets));
        auto nullable_array =
                ColumnNullable::create(std::move(array_column), std::move(arr_nullmap));
        result_block->insert(ColumnWithTypeAndName(std::move(nullable_array),
                                                   data_type_array_type_nullable, "tags"));
        return result_block;
    };

    {
        auto table_func_op = create_test_operators(desc_tbl, tplan_node);
        auto* local_state = runtime_state->get_local_state(table_func_op->operator_id());
        auto* tfl = dynamic_cast<TableFunctionLocalState*>(local_state);

        tfl->_child_block = build_input();
        tfl->_child_eos = true;

        st = table_func_op->push(runtime_state.get(), tfl->_child_block.get(), tfl->_child_eos);
        ASSERT_TRUE(st.ok()) << "push failed: " << st.to_string();

        bool eos = false;
        Block output_block;
        st = table_func_op->pull(runtime_state.get(), &output_block, &eos);
        ASSERT_TRUE(st.ok()) << "pull failed: " << st.to_string();

        // Expected: 7 rows
        // (1,10), (1,20), (2,NULL), (3,30), (4,NULL), (5,40), (5,50)
        EXPECT_EQ(output_block.rows(), 7);

        // Verify ids: [1,1,2,3,4,5,5]
        auto id_col = output_block.get_by_position(0).column;
        auto check_id = [&](size_t row, int32_t expected) {
            auto field = (*id_col)[row];
            EXPECT_EQ(field.get<TYPE_INT>(), expected) << "row " << row;
        };
        check_id(0, 1);
        check_id(1, 1);
        check_id(2, 2);
        check_id(3, 3);
        check_id(4, 4);
        check_id(5, 5);
        check_id(6, 5);

        // Verify tags: [10, 20, NULL, 30, NULL, 40, 50]
        auto tag_col = output_block.get_by_position(2).column;
        auto check_tag = [&](size_t row, int32_t expected) {
            auto field = (*tag_col)[row];
            EXPECT_EQ(field.get<TYPE_INT>(), expected) << "row " << row;
        };
        auto check_null = [&](size_t row) {
            EXPECT_TRUE(tag_col->is_null_at(row)) << "row " << row << " should be null";
        };
        check_tag(0, 10);
        check_tag(1, 20);
        check_null(2);
        check_tag(3, 30);
        check_null(4);
        check_tag(5, 40);
        check_tag(6, 50);
    }
}
// Test posexplode inner mode fast path with NULL and empty arrays
TEST_F(UnnestTest, posexplode_with_nulls_fast_path) {
    // Build struct type descriptor for posexplode output:
    // STRUCT(pos: INT NOT NULL, val: NULLABLE<INT>)
    TTypeNode type_node_struct;
    type_node_struct.type = TTypeNodeType::STRUCT;
    {
        TStructField sf_pos;
        sf_pos.__set_name("pos");
        sf_pos.__set_contains_null(false);
        TStructField sf_val;
        sf_val.__set_name("val");
        sf_val.__set_contains_null(true);
        type_node_struct.__set_struct_fields({sf_pos, sf_val});
    }

    TTypeDesc type_desc_struct;
    type_desc_struct.types.emplace_back(type_node_struct);
    type_desc_struct.types.emplace_back(type_node_int); // pos sub-type
    type_desc_struct.types.emplace_back(type_node_int); // val sub-type
    type_desc_struct.byte_size = -1;

    // Create new tuple/slot descriptors for posexplode using continuing IDs
    // After constructor: slot_id=5, tuple_id=3, col_unique_id=3
    TTupleDescriptor pe_tuple_tf;
    pe_tuple_tf.id = tuple_id++;
    pe_tuple_tf.byteSize = 0;
    pe_tuple_tf.numNullBytes = 0;

    TTupleDescriptor pe_tuple_proj;
    pe_tuple_proj.id = tuple_id++;
    pe_tuple_proj.byteSize = 0;
    pe_tuple_proj.numNullBytes = 0;

    // TF output slot: struct type
    TSlotRef pe_slot_ref_out;
    pe_slot_ref_out.slot_id = slot_id++;
    pe_slot_ref_out.tuple_id = pe_tuple_tf.id;
    pe_slot_ref_out.col_unique_id = -1;
    pe_slot_ref_out.is_virtual_slot = false;

    TSlotDescriptor pe_slot_desc_out;
    pe_slot_desc_out.id = pe_slot_ref_out.slot_id;
    pe_slot_desc_out.parent = pe_tuple_tf.id;
    pe_slot_desc_out.slotType = type_desc_struct;
    pe_slot_desc_out.columnPos = -1;
    pe_slot_desc_out.byteOffset = 0;
    pe_slot_desc_out.nullIndicatorByte = 0;
    pe_slot_desc_out.nullIndicatorBit = 0;
    pe_slot_desc_out.colName = "posexplode#3";
    pe_slot_desc_out.slotIdx = -1;
    pe_slot_desc_out.isMaterialized = true;
    pe_slot_desc_out.col_unique_id = -1;
    pe_slot_desc_out.is_key = false;
    pe_slot_desc_out.need_materialize = true;
    pe_slot_desc_out.is_auto_increment = false;
    pe_slot_desc_out.primitive_type = TPrimitiveType::STRUCT;

    // Projection slots
    TSlotDescriptor pe_slot_desc_id_proj = slot_desc_id;
    pe_slot_desc_id_proj.id = slot_id++;
    pe_slot_desc_id_proj.parent = pe_tuple_proj.id;

    TSlotDescriptor pe_slot_desc_out_proj = pe_slot_desc_out;
    pe_slot_desc_out_proj.id = slot_id++;
    pe_slot_desc_out_proj.parent = pe_tuple_proj.id;

    TDescriptorTable desc_table;
    desc_table.tupleDescriptors.push_back(tuple0);
    desc_table.tupleDescriptors.push_back(pe_tuple_tf);
    desc_table.tupleDescriptors.push_back(pe_tuple_proj);
    desc_table.slotDescriptors.push_back(slot_desc_id);
    desc_table.slotDescriptors.push_back(slot_desc_tags);
    desc_table.slotDescriptors.push_back(pe_slot_desc_out);
    desc_table.slotDescriptors.push_back(pe_slot_desc_id_proj);
    desc_table.slotDescriptors.push_back(pe_slot_desc_out_proj);

    setup_exec_env();
    runtime_state->_batch_size = 4096;

    // Build plan node for posexplode (inner mode, no conjuncts → fast path)
    TPlanNode tplan_node;
    {
        tplan_node.node_id = 0;
        tplan_node.node_type = TPlanNodeType::TABLE_FUNCTION_NODE;
        tplan_node.num_children = 1;
        tplan_node.limit = -1;

        tplan_node.row_tuples.push_back(tuple0.id);
        tplan_node.row_tuples.push_back(pe_tuple_tf.id);
        tplan_node.nullable_tuples.push_back(false);
        tplan_node.nullable_tuples.push_back(false);
        tplan_node.compact_data = false;
        tplan_node.is_serial_operator = false;

        tplan_node.__set_table_function_node(TTableFunctionNode());

        TExpr fn_expr;
        fn_expr.nodes.emplace_back();
        fn_expr.nodes[0].node_type = TExprNodeType::FUNCTION_CALL;
        fn_expr.nodes[0].type.types.emplace_back(type_node_struct);
        fn_expr.nodes[0].type.types.emplace_back(type_node_int);
        fn_expr.nodes[0].type.types.emplace_back(type_node_int);
        fn_expr.nodes[0].num_children = 1;

        fn_expr.nodes[0].__set_fn(TFunction());
        fn_expr.nodes[0].fn.__set_name(TFunctionName());
        fn_expr.nodes[0].fn.name.function_name = "posexplode";
        fn_expr.nodes[0].fn.arg_types.emplace_back(type_desc_array_int);
        fn_expr.nodes[0].fn.ret_type = type_desc_struct;
        fn_expr.nodes[0].fn.has_var_args = false;
        fn_expr.nodes[0].fn.signature = "posexplode(array<int>)";
        fn_expr.nodes[0].fn.__set_scalar_fn(TScalarFunction());
        fn_expr.nodes[0].fn.scalar_fn.symbol = "";
        fn_expr.nodes[0].fn.id = 0;
        fn_expr.nodes[0].fn.vectorized = true;
        fn_expr.nodes[0].fn.is_udtf_function = false;
        fn_expr.nodes[0].fn.is_static_load = false;
        fn_expr.nodes[0].fn.expiration_time = 360;
        fn_expr.nodes[0].is_nullable = true;

        fn_expr.nodes.emplace_back();
        fn_expr.nodes[1].node_type = TExprNodeType::SLOT_REF;
        fn_expr.nodes[1].type = type_desc_array_int;
        fn_expr.nodes[1].num_children = 0;
        fn_expr.nodes[1].__set_slot_ref(TSlotRef());
        fn_expr.nodes[1].slot_ref = slot_ref_tags;
        fn_expr.nodes[1].output_scale = -1;
        fn_expr.nodes[1].is_nullable = true;
        fn_expr.nodes[1].label = "tags";

        tplan_node.table_function_node.fnCallExprList.push_back(fn_expr);

        tplan_node.table_function_node.outputSlotIds.push_back(slot_desc_id.id);
        tplan_node.table_function_node.outputSlotIds.push_back(pe_slot_desc_out.id);

        // Projections
        TExpr texpr_proj0;
        texpr_proj0.nodes.emplace_back();
        texpr_proj0.nodes[0].node_type = TExprNodeType::SLOT_REF;
        texpr_proj0.nodes[0].type = type_desc_int;
        texpr_proj0.nodes[0].num_children = 0;
        texpr_proj0.nodes[0].__set_slot_ref(TSlotRef());
        texpr_proj0.nodes[0].slot_ref = slot_ref_id;
        texpr_proj0.nodes[0].output_scale = -1;
        texpr_proj0.nodes[0].is_nullable = true;
        texpr_proj0.nodes[0].label = "id";

        TExpr texpr_proj1;
        texpr_proj1.nodes.emplace_back();
        texpr_proj1.nodes[0].node_type = TExprNodeType::SLOT_REF;
        texpr_proj1.nodes[0].type = type_desc_struct;
        texpr_proj1.nodes[0].num_children = 0;
        texpr_proj1.nodes[0].__set_slot_ref(TSlotRef());
        texpr_proj1.nodes[0].slot_ref = pe_slot_ref_out;
        texpr_proj1.nodes[0].output_scale = -1;
        texpr_proj1.nodes[0].is_nullable = true;
        texpr_proj1.nodes[0].label = "posexplode";

        tplan_node.projections.push_back(texpr_proj0);
        tplan_node.projections.push_back(texpr_proj1);
        tplan_node.output_tuple_id = pe_tuple_proj.id;
        tplan_node.nereids_id = 144;
    }

    DescriptorTbl* desc_tbl;
    auto st = DescriptorTbl::create(obj_pool.get(), desc_table, &desc_tbl);
    EXPECT_TRUE(st.ok());

    DataTypePtr data_type_int(std::make_shared<DataTypeInt32>());
    auto data_type_int_nullable = make_nullable(data_type_int);
    DataTypePtr data_type_array_type(std::make_shared<DataTypeArray>(data_type_int_nullable));
    auto data_type_array_type_nullable = make_nullable(data_type_array_type);

    // Build input: ids=[1,2,3,4], arrays=[[10,20], NULL, [30], []]
    auto build_input = [&]() {
        auto result_block = std::make_unique<Block>();

        auto id_column = ColumnInt32::create();
        for (int32_t id : {1, 2, 3, 4}) {
            id_column->insert_data((const char*)(&id), 0);
        }
        result_block->insert(ColumnWithTypeAndName(make_nullable(std::move(id_column)),
                                                   data_type_int_nullable, "id"));

        auto arr_data = ColumnInt32::create();
        auto arr_offsets = ColumnOffset64::create();
        auto arr_nullmap = ColumnUInt8::create();

        // Row 0: [10, 20]
        for (int32_t v : {10, 20}) {
            arr_data->insert_data((const char*)(&v), 0);
        }
        ColumnArray::Offset64 off = 2;
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(0);

        // Row 1: NULL
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(1);

        // Row 2: [30]
        int32_t v30 = 30;
        arr_data->insert_data((const char*)(&v30), 0);
        off = 3;
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(0);

        // Row 3: []
        arr_offsets->insert_data((const char*)(&off), 0);
        arr_nullmap->get_data().push_back(0);

        auto array_column =
                ColumnArray::create(make_nullable(std::move(arr_data)), std::move(arr_offsets));
        auto nullable_array =
                ColumnNullable::create(std::move(array_column), std::move(arr_nullmap));
        result_block->insert(ColumnWithTypeAndName(std::move(nullable_array),
                                                   data_type_array_type_nullable, "tags"));
        return result_block;
    };

    {
        auto table_func_op = create_test_operators(desc_tbl, tplan_node);
        auto* local_state = runtime_state->get_local_state(table_func_op->operator_id());
        auto* tfl = dynamic_cast<TableFunctionLocalState*>(local_state);

        tfl->_child_block = build_input();
        tfl->_child_eos = true;

        st = table_func_op->push(runtime_state.get(), tfl->_child_block.get(), tfl->_child_eos);
        ASSERT_TRUE(st.ok()) << "push failed: " << st.to_string();

        bool eos = false;
        Block output_block;
        st = table_func_op->pull(runtime_state.get(), &output_block, &eos);
        ASSERT_TRUE(st.ok()) << "pull failed: " << st.to_string();

        // Expected: 3 rows (NULL and empty arrays are skipped in inner mode)
        // Row 0: id=1, struct=(pos=0, val=10)
        // Row 1: id=1, struct=(pos=1, val=20)
        // Row 2: id=3, struct=(pos=0, val=30)
        EXPECT_EQ(output_block.rows(), 3);

        // Verify ids: [1, 1, 3]
        auto id_col = output_block.get_by_position(0).column;
        auto check_id = [&](size_t row, int32_t expected) {
            auto field = (*id_col)[row];
            EXPECT_EQ(field.get<TYPE_INT>(), expected) << "row " << row;
        };
        check_id(0, 1);
        check_id(1, 1);
        check_id(2, 3);

        // Verify struct output column at position 2
        auto out_col = output_block.get_by_position(2).column;
        auto* nullable_out = assert_cast<const ColumnNullable*>(out_col.get());
        for (size_t i = 0; i < 3; ++i) {
            EXPECT_FALSE(nullable_out->is_null_at(i))
                    << "struct row " << i << " should not be null";
        }
        auto* struct_col = assert_cast<const ColumnStruct*>(&nullable_out->get_nested_column());
        auto* pos_col = assert_cast<const ColumnInt32*>(&struct_col->get_column(0));
        auto* val_nullable = assert_cast<const ColumnNullable*>(&struct_col->get_column(1));
        auto* val_col = assert_cast<const ColumnInt32*>(&val_nullable->get_nested_column());

        // Verify positions: [0, 1, 0]
        EXPECT_EQ(pos_col->get_element(0), 0);
        EXPECT_EQ(pos_col->get_element(1), 1);
        EXPECT_EQ(pos_col->get_element(2), 0);

        // Verify values: [10, 20, 30]
        EXPECT_EQ(val_col->get_element(0), 10);
        EXPECT_EQ(val_col->get_element(1), 20);
        EXPECT_EQ(val_col->get_element(2), 30);
    }
}
} // namespace doris
