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

#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_variant.h"
#include "core/data_type/data_type_variant_v2.h"
#include "exec/pipeline/dependency.h"
#include "load/group_commit/group_commit_mgr.h"
#include "runtime/runtime_state.h"

namespace doris {

class GroupCommitVariantQueueTest : public testing::Test {
protected:
    std::shared_ptr<std::atomic_size_t> bytes = std::make_shared<std::atomic_size_t>(0);
    DataTypes v1_types {make_nullable(std::make_shared<DataTypeVariant>(0, false))};
    DataTypes v2_types {make_nullable(std::make_shared<DataTypeVariantV2>(0, false))};

    std::shared_ptr<LoadBlockQueue> queue(int64_t id, DataTypes types) {
        auto label = "variant_queue_" + std::to_string(id);
        return std::make_shared<LoadBlockQueue>(UniqueId(0, id), label, id, 1, 1, bytes, false,
                                                10000, 67108864, std::move(types));
    }

    void check_column_mismatch(const DataTypes& types, const DataTypes& wrong_types) {
        RuntimeState state;
        auto load_id = UniqueId(0, 3);
        auto destination = queue(1, types);
        auto wrong_column = wrong_types[0]->create_column();
        wrong_column->insert_default();
        // Even correctly labelled metadata must not hide the wrong physical column.
        auto wrong = Block::create_shared(
                ColumnsWithTypeAndName {{std::move(wrong_column), types[0], "v"}});
        EXPECT_FALSE(destination->add_block(&state, wrong, false, load_id).ok());
        EXPECT_TRUE(destination->_block_queue.empty());
        EXPECT_EQ(bytes->load(), 0);
        EXPECT_TRUE(destination->status.ok());

        auto right_column = types[0]->create_column();
        right_column->insert_default();
        auto right = Block::create_shared(
                ColumnsWithTypeAndName {{std::move(right_column), types[0], "v"}});
        ASSERT_TRUE(destination->add_block(&state, right, false, load_id).ok());
        EXPECT_EQ(destination->_block_queue.size(), 1);
        const auto accepted_bytes = bytes->load();
        EXPECT_FALSE(destination->add_block(&state, wrong, false, load_id).ok());
        EXPECT_EQ(destination->_block_queue.size(), 1);
        EXPECT_EQ(bytes->load(), accepted_bytes);
        EXPECT_TRUE(destination->status.ok());
        destination->cancel(Status::Cancelled("test finished"));
        EXPECT_EQ(bytes->load(), 0);
    }
};

TEST_F(GroupCommitVariantQueueTest, ReuseOnlyMatchingExecutionTypes) {
    GroupCommitTable table(nullptr, nullptr, 1, 2, bytes, nullptr);
    auto v1 = queue(1, v1_types);
    auto v2 = queue(2, v2_types);
    table._load_block_queues.emplace(v1->load_instance_id, v1);
    table._load_block_queues.emplace(v2->load_instance_id, v2);
    auto create_dep = Dependency::create_shared(0, 0, "create", true);
    auto put_dep = Dependency::create_shared(0, 0, "put", true);
    std::shared_ptr<LoadBlockQueue> result;
    ASSERT_TRUE(table.get_first_block_load_queue(2, 1, 1, UniqueId(0, 3), result, 8,
                                                 TGroupCommitMode::SYNC_MODE, create_dep, put_dep,
                                                 v2_types)
                        .ok());
    EXPECT_EQ(result, v2);
    ASSERT_TRUE(table.get_first_block_load_queue(2, 1, 1, UniqueId(0, 4), result, 8,
                                                 TGroupCommitMode::SYNC_MODE, create_dep, put_dep,
                                                 v1_types)
                        .ok());
    EXPECT_EQ(result, v1);
    // TVF nullability must not force a new queue for a NOT NULL input column.
    EXPECT_TRUE(v1->matches_data_types({remove_nullable(v1_types[0])}));
    EXPECT_TRUE(v2->matches_data_types({remove_nullable(v2_types[0])}));
    EXPECT_EQ(v1->group_commit_load_count.load(), 1);
    EXPECT_EQ(v2->group_commit_load_count.load(), 1);
}

TEST_F(GroupCommitVariantQueueTest, RejectActualColumnMismatchBeforeEnqueue) {
    check_column_mismatch(v1_types, v2_types);
    check_column_mismatch(v2_types, v1_types);
}

TEST_F(GroupCommitVariantQueueTest, PlanSwitchFailureIsReportedAndCleanedUp) {
    GroupCommitTable table(nullptr, nullptr, 1, 2, bytes, nullptr);
    auto load_id = UniqueId(0, 3);
    table._incompatible_load_ids.emplace(load_id);
    auto create_dep = Dependency::create_shared(0, 0, "create", true);
    auto put_dep = Dependency::create_shared(0, 0, "put", true);
    std::shared_ptr<LoadBlockQueue> result;
    auto status = table.get_first_block_load_queue(2, 1, 1, load_id, result, 8,
                                                   TGroupCommitMode::SYNC_MODE, create_dep, put_dep,
                                                   v1_types);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(result, nullptr);
    EXPECT_TRUE(table._create_plan_deps.empty());
    table.remove_load_id(load_id);
    EXPECT_TRUE(table._incompatible_load_ids.empty());
}

} // namespace doris
