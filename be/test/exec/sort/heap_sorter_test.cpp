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

#include "exec/sort/heap_sorter.h"

#include <gen_cpp/olap_file.pb.h>
#include <gen_cpp/types.pb.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <random>
#include <utility>

#include "common/object_pool.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "exec/sort/sorter.h"
#include "exec/sort/topn_sorter.h"
#include "exprs/vexpr_fwd.h"
#include "runtime/runtime_state.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"

namespace doris {

struct HeapSorterTest : public testing::Test {
    void SetUp() override {
        row_desc.reset(new MockRowDescriptor({std::make_shared<DataTypeInt64>()}, &pool));

        ordering_expr_ctxs =
                MockSlotRef::create_mock_contexts(0, std::make_shared<DataTypeInt64>());
    }
    MockRuntimeState _state;
    RuntimeProfile _profile {"test"};

    std::unique_ptr<HeapSorter> sorter;

    std::unique_ptr<MockRowDescriptor> row_desc;

    ObjectPool pool;

    VExprContextSPtrs ordering_expr_ctxs;

    std::vector<bool> is_asc_order {true, true};
    std::vector<bool> nulls_first {false, false};
};

TEST_F(HeapSorterTest, test_topn_sorter1) {
    DataTypes data_types {std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeInt64>()};
    row_desc.reset(new MockRowDescriptor(data_types, &pool));

    ordering_expr_ctxs = MockSlotRef::create_mock_contexts(data_types);

    sorter = HeapSorter::create_unique(ordering_expr_ctxs, &_state, 6, 0, &pool, is_asc_order,
                                       nulls_first, *row_desc);

    sorter->init_profile(&_profile);

    {
        Block block =
                ColumnHelper::create_block<DataTypeInt64>({7, 5, 4, 3, 2, 1}, {7, 5, 4, 3, 2, 1});
        auto st = sorter->append_block(&block);
        EXPECT_TRUE(st.ok());
    }

    EXPECT_EQ(sorter->_queue_row_num, 6);

    {
        Block block = ColumnHelper::create_block<DataTypeInt64>({6}, {6});
        auto st = sorter->append_block(&block);
        EXPECT_TRUE(st.ok());

        EXPECT_EQ(sorter->_queue_row_num, 6);

        auto value = sorter->get_top_value();
        Field real;
        block.get_by_position(0).column->get(0, real);
        EXPECT_EQ(value, real);
    }

    EXPECT_TRUE(sorter->prepare_for_read(false));

    {
        MutableBlock merged_block = ColumnHelper::create_block<DataTypeInt64>({}, {});
        bool eos = false;
        while (!eos) {
            Block block;
            EXPECT_TRUE(sorter->get_next(&_state, &block, &eos));
            EXPECT_TRUE(merged_block.merge(block));
        }

        auto block = merged_block.to_block();
        EXPECT_EQ(block.rows(), 6);
        EXPECT_TRUE(ColumnHelper::block_equal(
                block,
                Block {ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3, 4, 5, 6}),
                       ColumnHelper::create_column_with_name<DataTypeInt64>({1, 2, 3, 4, 5, 6})}));
    }
}

TEST_F(HeapSorterTest, RuntimeFilterBoundWaitsForLimitPlusOffset) {
    sorter = HeapSorter::create_unique(ordering_expr_ctxs, &_state, 3, 2, &pool, is_asc_order,
                                       nulls_first, *row_desc);
    sorter->init_profile(&_profile);

    auto first = ColumnHelper::create_block<DataTypeInt64>({1, 2, 3, 4});
    ASSERT_TRUE(sorter->append_block(&first).ok());
    EXPECT_TRUE(sorter->get_top_value().is_null());

    auto second = ColumnHelper::create_block<DataTypeInt64>({5, 5});
    ASSERT_TRUE(sorter->append_block(&second).ok());
    EXPECT_EQ(sorter->get_top_value(), Field::create_field<TYPE_BIGINT>(5));
    ASSERT_TRUE(sorter->prepare_for_read(false).ok());

    Block output;
    bool eos = false;
    ASSERT_TRUE(sorter->get_next(&_state, &output, &eos).ok());
    EXPECT_TRUE(ColumnHelper::block_equal(output,
                                          ColumnHelper::create_block<DataTypeInt64>({3, 4, 5})));
}

TEST_F(HeapSorterTest, PrefilteredRunsKeepCommonFilters) {
    DataTypes types {std::make_shared<DataTypeInt64>()};
    MockRowDescriptor desc(types, &pool);
    ordering_expr_ctxs = MockSlotRef::create_mock_contexts(types);
    sorter = HeapSorter::create_unique(ordering_expr_ctxs, &_state, 3, 0, &pool, is_asc_order,
                                       nulls_first, desc, false);
    sorter->init_profile(&_profile);
    auto first = ColumnHelper::create_block<DataTypeInt64>({4, 1, 3});
    first.set_applied_runtime_filters({5});
    auto second = ColumnHelper::create_block<DataTypeInt64>({2, 5});
    second.set_applied_runtime_filters({3});
    ASSERT_TRUE(sorter->append_block(&first).ok());
    ASSERT_TRUE(sorter->append_block(&second).ok());
    ASSERT_TRUE(sorter->prepare_for_read(false).ok());
    Block output;
    bool eos = false;
    ASSERT_TRUE(sorter->get_next(&_state, &output, &eos).ok());
    EXPECT_TRUE(ColumnHelper::block_equal(output,
                                          ColumnHelper::create_block<DataTypeInt64>({1, 2, 3})));
    EXPECT_EQ(output.applied_runtime_filters().bits, 1);
}

} // namespace doris