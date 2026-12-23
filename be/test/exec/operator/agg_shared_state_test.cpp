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

#include <functional>
#include <new>

#include "common/config.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "exec/common/agg_utils.h"
#include "exec/common/equality_key_columns.h"
#include "exec/common/grouping_keys.h"
#include "exec/pipeline/shared_state.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris {

TEST(AggSharedStateTest, TestRefreshTopLimit) {
    GroupingLimit limit(3, {1}, {1});
    auto input = ColumnInt32::create();
    for (int value : {5, 3, 1, -1, 0, 2}) {
        input->insert_value(value);
    }
    MutableColumns columns;
    columns.emplace_back(input->clone_resized(4));
    limit._build_heap(std::move(columns));
    EXPECT_EQ(limit._heap.front(), 1);
    const EqualityKeyColumns keys({input.get()});
    limit.add_group(4, keys);
    EXPECT_EQ(limit._heap.front(), 2);
    limit.add_group(5, keys);
    EXPECT_EQ(limit._heap.front(), 2);

    // Keep exactly the three best keys: -1, 0, 1. Ties at the boundary
    // still contribute to the count. Keep another reference to force COW.
    ASSERT_EQ(limit._heap.size(), 3);
    Block block;
    block.insert({input->get_ptr(), std::make_shared<DataTypeInt32>(), "key"});
    ASSERT_TRUE(limit.filter(block));
    ASSERT_EQ(block.rows(), 3);
    const auto& retained = *block.get_by_position(0).column;
    EXPECT_EQ(retained.get_int(0), 1);
    EXPECT_EQ(retained.get_int(1), -1);
    EXPECT_EQ(retained.get_int(2), 0);
    EXPECT_EQ(input->size(), 6);
}

DORIS_TEST_CONFIG(AggSharedStateTest, FailedResetRevokesNullableStateBeforeAllocation) {
    config::enable_debug_points = true;
}

TEST(AggSharedStateTest, FailedResetRevokesNullableStateBeforeAllocation) {
    auto shared_state = std::make_shared<AggSharedState>();
    using Context = SingleFixedKeyContext<AggDataNullable<UInt32>>;
    auto& context = shared_state->agg_data->context.emplace<Context>();
    auto& table = context.table();
    char state[sizeof(uint64_t)] {};
    table.get_null_key_data<AggregateDataPtr>() = state;
    table.has_null_key_data() = true;

    Defer restore {[&]() {
        DebugPoints::instance()->remove("AggSharedState.reset_hash_table.after_destroy");
    }};
    DebugPoints::instance()->add_with_callback(
            "AggSharedState.reset_hash_table.after_destroy",
            std::function<void()>([]() { throw std::bad_alloc(); }));
    EXPECT_THROW(static_cast<void>(shared_state->reset_hash_table()), std::bad_alloc);
    EXPECT_FALSE(table.has_null_key_data());
    EXPECT_EQ(table.get_null_key_data<AggregateDataPtr>(), nullptr);
}

} // namespace doris
