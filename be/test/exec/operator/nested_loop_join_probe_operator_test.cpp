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

#include "exec/operator/nested_loop_join_probe_operator.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "common/object_pool.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/string_ref.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "testutil/creators.h"

namespace doris {

// NOLINTNEXTLINE(readability-function-cognitive-complexity) -- GTest assertions inflate it.
TEST(NestedLoopJoinProbeTest, ScalarCrossJoinDrainsFullBatchesBeforeEos) {
    constexpr int operator_id = -1;
    constexpr int batch_size = 8;
    const DataTypePtr int_type = std::make_shared<DataTypeInt32>();
    ObjectPool pool;
    TDescriptorTableBuilder builder;
    TTupleDescriptorBuilder()
            .add_slot(TSlotDescriptorBuilder()
                              .type(TYPE_INT)
                              .nullable(false)
                              .column_name("probe")
                              .column_pos(0)
                              .build())
            .add_slot(TSlotDescriptorBuilder()
                              .type(TYPE_INT)
                              .nullable(false)
                              .column_name("build")
                              .column_pos(1)
                              .build())
            .build(&builder);
    DescriptorTbl* descriptors = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&pool, builder.desc_tbl(), &descriptors).ok());
    TPlanNode node;
    node.node_id = 0;
    node.node_type = TPlanNodeType::CROSS_JOIN_NODE;
    node.limit = -1;
    node.row_tuples = {0};
    node.nullable_tuples = {false};
    node.__set_output_tuple_id(0);
    TNestedLoopJoinNode join;
    join.__set_join_op(TJoinOp::CROSS_JOIN);
    join.__set_vintermediate_tuple_id_list({0});
    node.__set_nested_loop_join_node(join);
    NestedLoopJoinProbeOperatorX op(&pool, node, operator_id, *descriptors);
    op._num_probe_side_columns = 1;
    op._num_build_side_columns = 1;

    RuntimeProfile profile("ScalarCrossJoinTest");
    NestedLoopJoinSharedState shared;
    shared.build_blocks.emplace_back(Block {{ColumnInt32::create(1, 29), int_type, "build"}});
    TQueryOptions options;
    options.__set_batch_size(batch_size);
    options.__set_query_type(TQueryType::SELECT);
    auto query_context = generate_one_query(options);
    RuntimeState state(query_context->query_id(), 0, options, TQueryGlobals {},
                       ExecEnv::GetInstance(), query_context.get());
    state.resize_op_id_to_local_state(-2);
    ASSERT_TRUE(op.init(node, &state).ok());
    LocalStateInfo info {.parent_profile = &profile,
                         .scan_ranges = {},
                         .shared_state = &shared,
                         .shared_state_map = {},
                         .task_idx = 0};
    ASSERT_TRUE(op.setup_local_state(&state, info).ok());
    auto& local_state = op.get_local_state(&state);
    ASSERT_TRUE(local_state.open(&state).ok());

    Block output;
    for (int batch = 0; batch < 3; ++batch) {
        SCOPED_TRACE(batch);
        const bool final_batch = batch == 2;
        const size_t rows = final_batch ? 3 : batch_size;
        auto& probe = *local_state._child_block;
        probe = Block {{ColumnInt32::create(rows, batch + 1), int_type, "probe"}};
        ASSERT_TRUE(op.need_more_input_data(&state));
        ASSERT_TRUE(op.push(&state, &probe, final_batch).ok());
        ASSERT_FALSE(op.need_more_input_data(&state));
        bool eos = false;
        ASSERT_TRUE(op.pull(&state, &output, &eos).ok());
        EXPECT_EQ(eos, final_batch);
        ASSERT_EQ(output.rows(), rows);
        EXPECT_EQ(output.get_by_position(0).column.get(), probe.get_by_position(0).column.get());
        for (size_t row = 0; row < rows; ++row) {
            EXPECT_EQ(output.get_by_position(0).column->get_int(row), batch + 1);
            EXPECT_EQ(output.get_by_position(1).column->get_int(row), 29);
        }
        output.clear_column_data();
    }
    EXPECT_FALSE(op.need_more_input_data(&state));
    ASSERT_TRUE(local_state.close(&state).ok());
}

TEST(NestedLoopJoinProbeTest, ScalarCrossJoinReferencesProbeColumnsAndBroadcastsBuildRow) {
    const DataTypePtr int_type = std::make_shared<DataTypeInt32>();
    Block probe {{ColumnInt32::create(4, 11), int_type, "probe"}};
    Block build {{ColumnInt32::create(1, 29), int_type, "build"}};
    Block output {{int_type->create_column(), int_type, "probe"},
                  {int_type->create_column(), int_type, "build"}};

    NestedLoopJoinProbeLocalState::_materialize_scalar_cross_join(output, probe, build);

    ASSERT_EQ(output.rows(), 4);
    EXPECT_EQ(output.get_by_position(0).column.get(), probe.get_by_position(0).column.get());
    for (size_t row = 0; row < output.rows(); ++row) {
        EXPECT_EQ(output.get_by_position(1).column->get_int(row), 29);
    }

    auto writable = IColumn::mutate(std::move(output.get_by_position(0).column));
    assert_cast<ColumnInt32&>(*writable).get_data()[0] = 7;
    EXPECT_EQ(probe.get_by_position(0).column->get_int(0), 11);
}

TEST(NestedLoopJoinProbeTest, ScalarCrossJoinReusesBuildStringBuffer) {
    const DataTypePtr int_type = std::make_shared<DataTypeInt32>();
    const DataTypePtr string_type = std::make_shared<DataTypeString>();
    const std::string payload(4096, 'x');
    auto scalar = ColumnString::create();
    scalar->insert_data(payload.data(), payload.size());
    Block probe {{ColumnInt32::create(8, 11), int_type, "probe"}};
    Block build {{std::move(scalar), string_type, "build"}};
    Block output {{int_type->create_column(), int_type, "probe"},
                  {string_type->create_column(), string_type, "build"}};

    NestedLoopJoinProbeLocalState::_materialize_scalar_cross_join(output, probe, build);
    const auto buffer_address = [&] {
        const auto& repeated = assert_cast<const ColumnString&>(*output.get_by_position(1).column);
        return reinterpret_cast<uintptr_t>(repeated.get_chars().data());
    };
    auto initial_buffer = buffer_address();
    output.clear_column_data();
    ASSERT_EQ(buffer_address(), initial_buffer);

    NestedLoopJoinProbeLocalState::_materialize_scalar_cross_join(output, probe, build);

    EXPECT_EQ(buffer_address(), initial_buffer);
    ASSERT_EQ(output.rows(), 8);
    EXPECT_EQ(output.get_by_position(1).column->get_data_at(7), StringRef(payload));
}

TEST(NestedLoopJoinProbeTest, ScalarCrossJoinPreservesNullScalar) {
    const DataTypePtr int_type = std::make_shared<DataTypeInt32>();
    const DataTypePtr nullable_type = make_nullable(int_type);
    auto scalar = nullable_type->create_column();
    scalar->insert_default();
    Block probe {{ColumnInt32::create(3, 11), int_type, "probe"},
                 {ColumnInt32::create(3, 42), int_type, "unused"}};
    Block build {{std::move(scalar), nullable_type, "build"}};
    Block output {{int_type->create_column(), int_type, "probe"},
                  {int_type->create_column(), int_type, "unused"},
                  {nullable_type->create_column(), nullable_type, "build"}};

    NestedLoopJoinProbeLocalState::_materialize_scalar_cross_join(output, probe, build);

    ASSERT_EQ(output.rows(), 3);
    EXPECT_EQ(output.get_by_position(0).column.get(), probe.get_by_position(0).column.get());
    EXPECT_EQ(output.get_by_position(1).column.get(), probe.get_by_position(1).column.get());
    EXPECT_EQ(output.get_by_position(1).column->size(), 3);
    for (size_t row = 0; row < output.rows(); ++row) {
        EXPECT_TRUE(output.get_by_position(2).column->is_null_at(row));
    }
}

} // namespace doris
