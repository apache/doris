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

#include "exec/operator/group_commit_block_sink_operator.h"

#include <gtest/gtest.h>

#include "common/config.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_variant.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_variant.h"
#include "core/data_type/data_type_variant_v2.h"
#include "exec/sink/vtablet_block_convertor.h"
#include "load/group_commit/group_commit_mgr.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/mock/mock_descriptors.h"
#include "util/defer_op.h"

namespace doris {

TEST(GroupCommitBlockSinkTest, AsyncEosAfterInternalCancellation) {
    const bool origin_sync_before_ack = config::group_commit_wal_sync_before_ack;
    config::group_commit_wal_sync_before_ack = false;
    Defer restore_config([origin_sync_before_ack]() {
        config::group_commit_wal_sync_before_ack = origin_sync_before_ack;
    });
    RowDescriptor row_desc;
    std::vector<TExpr> expressions;
    GroupCommitBlockSinkOperatorX sink(0, row_desc, expressions);
    RuntimeState state;
    GroupCommitBlockSinkLocalState local(&sink, &state);
    std::string label = "async_eos";
    auto queue = std::make_shared<LoadBlockQueue>(UniqueId(), label, 1, 0, 1,
                                                  std::make_shared<std::atomic_size_t>(0), false,
                                                  60000, 1, DataTypes {});
    local._load_block_queue = queue;
    local._group_commit_mode = TGroupCommitMode::ASYNC_MODE;
    const UniqueId id(0, 1);
    ASSERT_TRUE(queue->add_load_id(id, std::make_shared<Dependency>(0, 0, label)).ok());
    queue->cancel(Status::Cancelled("internal load cancelled after append"));
    EXPECT_TRUE(local._finish_load(id).ok());
    EXPECT_FALSE(queue->contain_load_id(id));
}

class GroupCommitAnnValidationTest : public testing::Test {
protected:
    RowDescriptor row_desc;
    std::vector<TExpr> expressions;
    GroupCommitBlockSinkOperatorX sink {0, row_desc, expressions};

    static ColumnWithTypeAndName array_column(const std::vector<size_t>& dimensions,
                                              const std::string& name,
                                              const std::vector<size_t>& null_positions = {}) {
        auto values = ColumnFloat32::create();
        auto offsets = ColumnArray::ColumnOffsets::create();
        size_t total = 0;
        for (auto dimension : dimensions) {
            values->insert_many_defaults(dimension);
            total += dimension;
            offsets->insert_value(total);
        }
        auto nulls = ColumnUInt8::create(total, 0);
        for (auto position : null_positions) {
            nulls->get_data()[position] = 1;
        }
        return {ColumnArray::create(ColumnNullable::create(std::move(values), std::move(nulls)),
                                    std::move(offsets)),
                std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat32>()), name};
    }
};

TEST_F(GroupCommitAnnValidationTest, ValidateEveryRowAndEveryBlock) {
    sink._ann_columns = {{0, 3, "vec"}};
    Block valid {array_column({3, 3}, "vec")};
    ASSERT_TRUE(sink._validate_ann_vectors(valid).ok());
    for (size_t dimension : {2, 4}) {
        Block invalid {array_column({3, dimension}, "vec")};
        auto status = sink._validate_ann_vectors(invalid);
        ASSERT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("row: 1"), std::string::npos);
    }
    Block sparse {array_column({0, 3, 0, 3, 0}, "vec")};
    const bool previous = config::enable_ann_index_empty_array;
    Defer restore([&] { config::enable_ann_index_empty_array = previous; });
    config::enable_ann_index_empty_array = false;
    auto status = sink._validate_ann_vectors(sparse);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("enable_ann_index_empty_array=true"), std::string::npos);
    config::enable_ann_index_empty_array = true;
    EXPECT_TRUE(sink._validate_ann_vectors(sparse).ok());
    config::enable_ann_index_empty_array = false;
    EXPECT_FALSE(sink._validate_ann_vectors(sparse).ok());
    // An empty retained batch can occur after ordinary load filtering.
    Block empty {array_column({}, "vec")};
    EXPECT_TRUE(sink._validate_ann_vectors(empty).ok());
}

TEST_F(GroupCommitAnnValidationTest, OnlyIndexedColumnsHaveFixedDimensions) {
    Block block {array_column({0, 1}, "ordinary_array"), array_column({3, 3}, "vec"),
                 array_column({2, 1}, "vec2")};
    EXPECT_TRUE(sink._validate_ann_vectors(block).ok());
    sink._ann_columns = {{1, 3, "vec"}};
    EXPECT_TRUE(sink._validate_ann_vectors(block).ok());
    sink._ann_columns.push_back({2, 2, "vec2"});
    auto status = sink._validate_ann_vectors(block);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Column: vec2"), std::string::npos);
}

TEST_F(GroupCommitAnnValidationTest, ConstantAndNullableWrappers) {
    sink._ann_columns = {{0, 3, "vec"}};
    auto column = array_column({3}, "vec");
    column.column = ColumnConst::create(column.column, 2);
    Block constant {column};
    EXPECT_TRUE(sink._validate_ann_vectors(constant).ok());

    column = array_column({3, 2}, "vec");
    column.column = make_nullable(column.column);
    column.type = make_nullable(column.type);
    Block nullable {column};
    EXPECT_FALSE(sink._validate_ann_vectors(nullable).ok());

    column = array_column({3}, "vec", {1});
    column.column = ColumnConst::create(column.column, 2);
    Block constant_null_element {column};
    auto status = sink._validate_ann_vectors(constant_null_element);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("NULL elements"), std::string::npos);
}

TEST_F(GroupCommitAnnValidationTest, RejectNullElementsOnlyInIndexedColumns) {
    const bool previous = config::enable_ann_index_empty_array;
    Defer restore([&] { config::enable_ann_index_empty_array = previous; });
    for (bool allow_empty : {false, true}) {
        config::enable_ann_index_empty_array = allow_empty;
        sink._ann_columns = {{1, 3, "vec"}, {2, 2, "vec2"}};
        Block valid {array_column({3, 3}, "ordinary_array", {1, 4}), array_column({3, 3}, "vec"),
                     array_column({2, 2}, "vec2")};
        EXPECT_TRUE(sink._validate_ann_vectors(valid).ok());
        // Check the first/last coordinate of both rows, including the second ANN index.
        for (size_t position : {0, 1, 2, 3, 4, 5}) {
            Block invalid {array_column({3, 3}, "ordinary_array"),
                           array_column({3, 3}, "vec", {position}), array_column({2, 2}, "vec2")};
            auto status = sink._validate_ann_vectors(invalid);
            ASSERT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("NULL elements. Column: vec, row: " +
                                              std::to_string(position / 3)),
                      std::string::npos);
        }
        Block invalid_second {array_column({3, 3}, "ordinary_array"), array_column({3, 3}, "vec"),
                              array_column({2, 2}, "vec2", {3})};
        auto status = sink._validate_ann_vectors(invalid_second);
        ASSERT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("Column: vec2, row: 1"), std::string::npos);
    }
    config::enable_ann_index_empty_array = true;
    sink._ann_columns = {{0, 3, "vec"}};
    Block sparse {array_column({0, 3, 0, 3, 0}, "vec", {4})};
    auto status = sink._validate_ann_vectors(sparse);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("NULL elements. Column: vec, row: 3"), std::string::npos);
}

TEST_F(GroupCommitAnnValidationTest, ResolveIndexMetadataByName) {
    TSlotDescriptor slot_desc;
    slot_desc.colName = "vec";
    slot_desc.nullIndicatorBit = -1;
    TTypeNode array_type;
    array_type.type = TTypeNodeType::ARRAY;
    array_type.__set_contains_nulls({true});
    TTypeNode float_type;
    float_type.type = TTypeNodeType::SCALAR;
    float_type.__isset.scalar_type = true;
    float_type.scalar_type.type = TPrimitiveType::FLOAT;
    slot_desc.slotType.types = {array_type, float_type};
    SlotDescriptor slot(slot_desc);
    MockTupleDescriptor tuple;
    tuple.Slots = {&slot};
    sink._output_tuple_desc = &tuple;

    TabletColumn column;
    column.set_name("VeC");
    column.set_unique_id(17);
    TOlapTableIndex thrift_index;
    thrift_index.__set_index_type(TIndexType::ANN);
    thrift_index.__set_index_name("ann_vec");
    thrift_index.__set_properties({{"dim", "3"}});
    TabletIndex index;
    index.init_from_thrift(thrift_index, std::vector<int32_t> {17});
    OlapTableIndexSchema schema {};
    schema.columns = {&column};
    schema.indexes = {&index};
    sink._schema = std::make_shared<OlapTableSchemaParam>();
    sink._schema->_indexes = {&schema};

    ASSERT_TRUE(sink._init_ann_validation().ok());
    ASSERT_EQ(sink._ann_columns.size(), 1);
    EXPECT_EQ(sink._ann_columns[0].position, 0);
    EXPECT_EQ(sink._ann_columns[0].dimension, 3);

    // Match the writer's std::stoi parsing, including leading signs and numeric prefixes.
    for (const auto* dimension : {"+3", "3bad"}) {
        thrift_index.__set_properties({{"dim", dimension}});
        index.init_from_thrift(thrift_index, std::vector<int32_t> {17});
        ASSERT_TRUE(sink._init_ann_validation().ok());
        ASSERT_EQ(sink._ann_columns.size(), 1);
        EXPECT_EQ(sink._ann_columns[0].dimension, 3);
    }
    thrift_index.__set_properties({});
    TabletIndex missing_dimension_index;
    missing_dimension_index.init_from_thrift(thrift_index, std::vector<int32_t> {17});
    schema.indexes = {&missing_dimension_index};
    auto status = sink._init_ann_validation();
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Missing dim property for ANN index: ann_vec"),
              std::string::npos);
    EXPECT_TRUE(sink._ann_columns.empty());

    schema.indexes = {&index};
    column.set_unique_id(18);
    EXPECT_FALSE(sink._init_ann_validation().ok());
}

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
