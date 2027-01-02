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

#include <gen_cpp/data.pb.h>
#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/config.h"
#include "core/column/column_array.h"
#include "core/column/column_complex.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_quantilestate.h"
#include "core/value/quantile_state.h"
#include "exec/sink/vtablet_block_convertor.h"
#include "exec/sink/writer/vwal_writer.h"
#include "io/fs/local_file_system.h"
#include "load/group_commit/wal/wal_file_reader.h"
#include "load/group_commit/wal/wal_writer.h"
#include "runtime/thread_context.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/tdigest.h"

namespace doris {

DORIS_TEST_SUITE_CONFIG(GroupCommitDigestTest) {
    config::group_commit_queue_mem_limit = 1;
}

class GroupCommitDigestTest : public testing::Test {
protected:
    void enqueue(bool write_wal) {
        ASSERT_TRUE(queue.add_load_id(id, dep).ok());
        QuantileState value;
        for (int i = 0; i < 4096; ++i) {
            value.add_value(i);
        }
        source = value._tdigest_ptr;
        auto column = ColumnQuantileState::create();
        // Materializing a constant produces several rows sharing one digest.
        column->insert_value(value);
        column->insert_value(std::move(value));
        auto input = Block::create_shared();
        input->insert({std::move(column), std::make_shared<DataTypeQuantileState>(), "q"});
        const auto native_bytes = input->bytes();
        ASSERT_TRUE(queue.add_block(&state, std::move(input), write_wal, id).ok());
        EXPECT_EQ(native_bytes, bytes->load());
        EXPECT_FALSE(dep->ready());
        EXPECT_FALSE(source.expired());
    }

    void dequeue(Block& output) {
        bool found = false;
        bool eos = false;
        ASSERT_TRUE(queue.get_block(&state, &output, &found, &eos, dep).ok());
        ASSERT_TRUE(found);
        EXPECT_FALSE(eos);
        EXPECT_TRUE(dep->ready());
        EXPECT_EQ(0, bytes->load());
        ASSERT_EQ(2, output.rows());
        const auto& result =
                assert_cast<const ColumnQuantileState&>(*output.get_by_position(0).column);
        EXPECT_EQ(source.lock(), result.get_element(0)._tdigest_ptr);
        EXPECT_EQ(result.get_element(0)._tdigest_ptr, result.get_element(1)._tdigest_ptr);
    }

    ScopedInitThreadContext context;
    RuntimeState state;
    std::string label = "quantile";
    UniqueId id {0, 1};
    std::shared_ptr<std::atomic_size_t> bytes = std::make_shared<std::atomic_size_t>(0);
    std::vector<TSlotDescriptor> slots;
    LoadBlockQueue queue {UniqueId(), label, 1, 0, 1, bytes, false, 60000, 1};
    std::shared_ptr<Dependency> dep = std::make_shared<Dependency>(0, 0, label, true);
    std::weak_ptr<void> source;
};

TEST_F(GroupCommitDigestTest, NativeQueuePreservesSharedPendingDigest) {
    ASSERT_NO_FATAL_FAILURE(enqueue(false));
    Block output;
    ASSERT_NO_FATAL_FAILURE(dequeue(output));
    const auto& result = assert_cast<const ColumnQuantileState&>(*output.get_by_position(0).column);
    // A synchronous load can merge the pending run with another tablet input.
    // For 0..4095 and the even numbers 0..8190, early compression changes P75.
    QuantileState actual = result.get_element(0);
    EXPECT_EQ(4096, actual._mutable_tdigest().unprocessed().size());
    QuantileState expected;
    QuantileState tail;
    for (int i = 0; i < 4096; ++i) {
        expected.add_value(i);
        tail.add_value(2 * i);
    }
    actual.merge(tail);
    expected.merge(tail);
    for (float q : {0.1F, 0.5F, 0.75F, 0.9F, 1.0F}) {
        EXPECT_DOUBLE_EQ(expected.get_value_by_percentile(q), actual.get_value_by_percentile(q));
    }
    EXPECT_DOUBLE_EQ(4095, result.get_element(0).get_value_by_percentile(1));
}

TEST_F(GroupCommitDigestTest, CancelReleasesQueuedDigest) {
    ASSERT_NO_FATAL_FAILURE(enqueue(false));
    queue.cancel(Status::Cancelled("end"));
    EXPECT_TRUE(source.expired());
    EXPECT_TRUE(dep->ready());
    EXPECT_EQ(0, bytes->load());
}

TEST_F(GroupCommitDigestTest, NativeQueueMatchesWalRecord) {
    test::ScopedTempDirectory dir("group_commit_digest");
    // WalFileReader extracts the database and table IDs from the last two directories.
    const auto table_dir = dir.path() / "1" / "1";
    std::filesystem::create_directories(table_dir);
    const auto path = (table_dir / "digest.wal").string();
    auto writer = std::make_shared<WalWriter>(path);
    ASSERT_TRUE(writer->init(io::global_local_filesystem()).ok());
    ASSERT_TRUE(writer->append_header("0").ok());
    queue._v_wal_writer = std::make_shared<VWalWriter>(1, 1, 1, label, nullptr, slots,
                                                       BeExecVersionManager::get_newest_version());
    queue._v_wal_writer->_wal_writer = writer;
    ASSERT_NO_FATAL_FAILURE(enqueue(true));
    Block output;
    ASSERT_NO_FATAL_FAILURE(dequeue(output));
    ASSERT_TRUE(queue.close_wal().ok());

    WalFileReader reader(path);
    ASSERT_TRUE(reader.init().ok());
    uint32_t version = 0;
    std::string column_ids;
    ASSERT_TRUE(reader.read_header(version, column_ids).ok());
    PBlock record;
    ASSERT_TRUE(reader.read_block(record).ok());
    ASSERT_TRUE(reader.finalize().ok());
    Block replay;
    size_t uncompressed_bytes = 0;
    int64_t decompress_time = 0;
    ASSERT_TRUE(replay.deserialize(record, &uncompressed_bytes, &decompress_time).ok());
    ASSERT_EQ(output.rows(), replay.rows());
    const auto& local = assert_cast<const ColumnQuantileState&>(*output.get_by_position(0).column);
    const auto& restored =
            assert_cast<const ColumnQuantileState&>(*replay.get_by_position(0).column);
    // Check before any percentile read or serialization can compress the local digest.
    QuantileState probe = local.get_element(0);
    EXPECT_TRUE(probe._mutable_tdigest().unprocessed().empty());
    for (size_t i = 0; i < output.rows(); ++i) {
        EXPECT_DOUBLE_EQ(local.get_element(i).get_value_by_percentile(0.75F),
                         restored.get_element(i).get_value_by_percentile(0.75F));
    }
}

DORIS_TEST_CONFIG(GroupCommitBlockSinkTest, AsyncEosAfterInternalCancellation) {
    config::group_commit_wal_sync_before_ack = false;
}

TEST(GroupCommitBlockSinkTest, AsyncEosAfterInternalCancellation) {
    RowDescriptor row_desc;
    std::vector<TExpr> expressions;
    GroupCommitBlockSinkOperatorX sink(0, row_desc, expressions);
    RuntimeState state;
    GroupCommitBlockSinkLocalState local(&sink, &state);
    std::string label = "async_eos";
    auto queue = std::make_shared<LoadBlockQueue>(
            UniqueId(), label, 1, 0, 1, std::make_shared<std::atomic_size_t>(0), false, 60000, 1);
    local._load_block_queue = queue;
    local._group_commit_mode = TGroupCommitMode::ASYNC_MODE;
    const UniqueId id(0, 1);
    // The task can collect both write dependencies before open() registers the load ID.
    const auto deps = local.dependencies();
    ASSERT_EQ(deps.size(), 2);
    ASSERT_NE(deps[0], nullptr);
    ASSERT_NE(deps[1], nullptr);
    EXPECT_NE(deps[0], deps[1]);
    EXPECT_TRUE(deps[0]->ready());
    EXPECT_TRUE(deps[1]->ready());
    local._put_block_dependency->block();
    ASSERT_TRUE(queue->add_load_id(id, local._put_block_dependency).ok());
    queue->cancel(Status::Cancelled("internal load cancelled after append"));
    EXPECT_TRUE(deps[1]->ready());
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
    test::set_config(config::enable_ann_index_empty_array, false);
    auto status = sink._validate_ann_vectors(sparse);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("enable_ann_index_empty_array=true"), std::string::npos);
    test::set_config(config::enable_ann_index_empty_array, true);
    EXPECT_TRUE(sink._validate_ann_vectors(sparse).ok());
    test::set_config(config::enable_ann_index_empty_array, false);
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
    for (bool allow_empty : {false, true}) {
        test::set_config(config::enable_ann_index_empty_array, allow_empty);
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
    test::set_config(config::enable_ann_index_empty_array, true);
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

} // namespace doris
