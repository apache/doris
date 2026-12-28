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

#include "exec/partitioner/external/external_table_sink_hash_partitioner.h"

#include <gen_cpp/Exprs_types.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <initializer_list>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/object_pool.h"
#include "core/block/block.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_varbinary.h"
#include "exec/partitioner/external/paimon_fixed_bucket_partition_function.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {

class ExternalTableSinkHashPartitionerTest : public testing::Test {
protected:
    virtual PrimitiveType key_type() const { return TYPE_INT; }

    void SetUp() override {
        TDescriptorTableBuilder table_builder;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(key_type())
                                       .nullable(false)
                                       .column_name("key")
                                       .column_pos(1)
                                       .build());
        tuple_builder.build(&table_builder);
        TDescriptorTable thrift_table = table_builder.desc_tbl();

        DescriptorTbl* descriptor_table = nullptr;
        ASSERT_TRUE(DescriptorTbl::create(&_pool, thrift_table, &descriptor_table).ok());
        _state.set_desc_tbl(descriptor_table);
        _tuple_id = thrift_table.tupleDescriptors[0].id;
        _slot_id = thrift_table.slotDescriptors[0].id;
        _row_descriptor = std::make_unique<RowDescriptor>(*descriptor_table,
                                                          std::vector<TTupleId> {_tuple_id});
    }

    TExpr slot_ref() const {
        TExprNode node;
        node.__set_node_type(TExprNodeType::SLOT_REF);
        node.__set_num_children(0);
        node.__set_type(create_type_desc(key_type()));
        node.__set_is_nullable(false);

        TSlotRef slot_ref;
        slot_ref.__set_slot_id(_slot_id);
        slot_ref.__set_tuple_id(_tuple_id);
        node.__set_slot_ref(slot_ref);

        TExpr expression;
        expression.nodes.emplace_back(std::move(node));
        return expression;
    }

    Block block(std::initializer_list<int32_t> values) const {
        auto column = ColumnInt32::create();
        for (int32_t value : values) {
            column->insert_value(value);
        }
        Block block;
        block.insert(
                ColumnWithTypeAndName(std::move(column), std::make_shared<DataTypeInt32>(), "key"));
        return block;
    }

    ObjectPool _pool;
    MockRuntimeState _state;
    std::unique_ptr<RowDescriptor> _row_descriptor;
    TTupleId _tuple_id = -1;
    TSlotId _slot_id = -1;
};

TEST_F(ExternalTableSinkHashPartitionerTest, DirectHashKeepsOneKeyOnOneWriter) {
    TExternalTableSinkHashPartitionInfo info;
    info.__set_partition_function("direct_hash");
    info.__set_writer_assignment(TExternalTableSinkWriterAssignment::IDENTITY);
    ExternalTableSinkHashPartitioner partitioner(8, ShuffleHashMethod::CRC32, info);
    ASSERT_TRUE(partitioner.init({slot_ref()}).ok());
    ASSERT_TRUE(partitioner.prepare(&_state, *_row_descriptor).ok());
    ASSERT_TRUE(partitioner.open(&_state).ok());

    Block input = block({7, 3, 7, 9, 3});
    ASSERT_TRUE(partitioner.do_partitioning(&_state, &input).ok());
    const auto& channels = partitioner.get_channel_ids();
    ASSERT_EQ(5, channels.size());
    EXPECT_EQ(channels[0], channels[2]);
    EXPECT_EQ(channels[1], channels[4]);
    EXPECT_EQ(1, input.columns());

    ASSERT_TRUE(partitioner.close(&_state).ok());
}

TEST_F(ExternalTableSinkHashPartitionerTest, UnknownPartitionFunctionFailsClosed) {
    TExternalTableSinkHashPartitionInfo info;
    info.__set_partition_function("unknown");
    info.__set_writer_assignment(TExternalTableSinkWriterAssignment::IDENTITY);
    ExternalTableSinkHashPartitioner partitioner(8, ShuffleHashMethod::CRC32, info);

    Status status = partitioner.init({slot_ref()});
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Unsupported external sink partition function 'unknown'"),
              std::string::npos);
}

TEST_F(ExternalTableSinkHashPartitionerTest, DirectHashSupportsSkewedWriterAssignment) {
    TExternalTableSinkHashPartitionInfo info;
    info.__set_partition_function("direct_hash");
    info.__set_writer_assignment(TExternalTableSinkWriterAssignment::SKEWED);
    ExternalTableSinkHashPartitioner partitioner(4, ShuffleHashMethod::CRC32C, info);
    ASSERT_TRUE(partitioner.init({slot_ref()}).ok());
    ASSERT_TRUE(partitioner.prepare(&_state, *_row_descriptor).ok());
    ASSERT_TRUE(partitioner.open(&_state).ok());

    Block input = block({7, 3, 7, 9, 3});
    ASSERT_TRUE(partitioner.do_partitioning(&_state, &input).ok());
    const auto& channels = partitioner.get_channel_ids();
    ASSERT_EQ(5, channels.size());
    EXPECT_EQ(channels[0], channels[2]);
    EXPECT_EQ(channels[1], channels[4]);
    for (uint32_t channel : channels) {
        EXPECT_LT(channel, 4);
    }

    ASSERT_TRUE(partitioner.close(&_state).ok());
}

TEST_F(ExternalTableSinkHashPartitionerTest, PaimonFixedBucketUsesSdkCompatibleChannel) {
    TExternalTableSinkHashPartitionInfo info;
    info.__set_partition_function("paimon_fixed_bucket");
    info.__set_partition_function_options(
            {{"num_buckets", "4"}, {"partition_field_indexes", ""}, {"bucket_field_indexes", "0"}});
    info.__set_writer_assignment(TExternalTableSinkWriterAssignment::IDENTITY);
    ExternalTableSinkHashPartitioner partitioner(8, ShuffleHashMethod::CRC32, info);
    ASSERT_TRUE(partitioner.init({slot_ref()}).ok());
    ASSERT_TRUE(partitioner.prepare(&_state, *_row_descriptor).ok());
    ASSERT_TRUE(partitioner.open(&_state).ok());

    Block input = block({1, 7, 1});
    ASSERT_TRUE(partitioner.do_partitioning(&_state, &input).ok());
    const auto& channels = partitioner.get_channel_ids();
    ASSERT_EQ(3, channels.size());
    EXPECT_EQ(5, channels[0]);
    EXPECT_EQ(channels[0], channels[2]);

    ASSERT_TRUE(partitioner.close(&_state).ok());
}

TEST_F(ExternalTableSinkHashPartitionerTest, PaimonCloneRetainsRouterAndHandlesEmptyBlocks) {
    std::unique_ptr<PartitionFunction> clone;
    {
        PaimonFixedBucketPartitionFunction function(8, 4, {0}, {0});
        ASSERT_TRUE(function.init({slot_ref()}).ok());
        ASSERT_TRUE(function.prepare(&_state, *_row_descriptor).ok());
        ASSERT_TRUE(function.open(&_state).ok());
        ASSERT_TRUE(function.clone(&_state, clone).ok());
        ASSERT_TRUE(function.close(&_state).ok());
    }
    Block input = block({1});
    std::vector<uint32_t> channels;
    ASSERT_TRUE(clone->get_partitions(&_state, &input, 8, channels).ok());
    EXPECT_EQ(channels, std::vector<uint32_t> {0});
    Block empty = block({});
    ASSERT_TRUE(clone->get_partitions(&_state, &empty, 8, channels).ok());
    EXPECT_TRUE(channels.empty());
    EXPECT_FALSE(clone->get_partitions(&_state, &input, 4, channels).ok());
    ASSERT_TRUE(clone->close(&_state).ok());
}

TEST_F(ExternalTableSinkHashPartitionerTest, PaimonFunctionReportsLogicalPartitionCount) {
    PaimonFixedBucketPartitionFunction function(8, 4, {}, {0});

    EXPECT_EQ(8, function.partition_count());
}

TEST_F(ExternalTableSinkHashPartitionerTest, PaimonFixedBucketIncludesPartitionHash) {
    TExternalTableSinkHashPartitionInfo info;
    info.__set_partition_function("paimon_fixed_bucket");
    info.__set_partition_function_options({{"num_buckets", "4"},
                                           {"partition_field_indexes", "0"},
                                           {"bucket_field_indexes", "0"}});
    info.__set_writer_assignment(TExternalTableSinkWriterAssignment::IDENTITY);
    ExternalTableSinkHashPartitioner partitioner(8, ShuffleHashMethod::CRC32, info);
    ASSERT_TRUE(partitioner.init({slot_ref()}).ok());
    ASSERT_TRUE(partitioner.prepare(&_state, *_row_descriptor).ok());
    ASSERT_TRUE(partitioner.open(&_state).ok());

    Block input = block({1, 1});
    ASSERT_TRUE(partitioner.do_partitioning(&_state, &input).ok());
    const auto& channels = partitioner.get_channel_ids();
    ASSERT_EQ(2, channels.size());
    EXPECT_EQ(0, channels[0]);
    EXPECT_EQ(channels[0], channels[1]);

    ASSERT_TRUE(partitioner.close(&_state).ok());
}

TEST_F(ExternalTableSinkHashPartitionerTest, IcebergTransformHashesTransformedValue) {
    TExternalTableSinkHashPartitionInfo info;
    info.__set_partition_function("iceberg_transform");
    info.__set_partition_function_options({{"transforms", "truncate[10]"}});
    info.__set_writer_assignment(TExternalTableSinkWriterAssignment::SKEWED);
    ExternalTableSinkHashPartitioner partitioner(64, ShuffleHashMethod::CRC32, info);
    ASSERT_TRUE(partitioner.init({slot_ref()}).ok());
    ASSERT_TRUE(partitioner.prepare(&_state, *_row_descriptor).ok());
    ASSERT_TRUE(partitioner.open(&_state).ok());

    // truncate[10] maps 11 and 19 to partition 10, and 20 and 29 to partition 20.
    Block input = block({11, 19, 20, 29});
    ASSERT_TRUE(partitioner.do_partitioning(&_state, &input).ok());
    const auto& channels = partitioner.get_channel_ids();
    ASSERT_EQ(4, channels.size());
    EXPECT_EQ(channels[0], channels[1]);
    EXPECT_EQ(channels[2], channels[3]);
    EXPECT_EQ(1, input.columns());

    ASSERT_TRUE(partitioner.close(&_state).ok());
}

TEST_F(ExternalTableSinkHashPartitionerTest, IcebergUnsupportedTransformFailsClosed) {
    TExternalTableSinkHashPartitionInfo info;
    info.__set_partition_function("iceberg_transform");
    info.__set_partition_function_options({{"transforms", "unsupported"}});
    info.__set_writer_assignment(TExternalTableSinkWriterAssignment::IDENTITY);
    ExternalTableSinkHashPartitioner partitioner(4, ShuffleHashMethod::CRC32, info);
    ASSERT_TRUE(partitioner.init({slot_ref()}).ok());
    ASSERT_TRUE(partitioner.prepare(&_state, *_row_descriptor).ok());

    Status status = partitioner.open(&_state);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Unsupported Iceberg partition transform"),
              std::string::npos);
}

class ExternalTableSinkBinaryHashPartitionerTest : public ExternalTableSinkHashPartitionerTest {
protected:
    PrimitiveType key_type() const override { return TYPE_VARBINARY; }

    Block binary_block(const std::vector<std::string>& values) const {
        auto column = ColumnVarbinary::create();
        for (const auto& value : values) {
            column->insert_data(value.data(), value.size());
        }
        Block block;
        block.insert(ColumnWithTypeAndName(std::move(column), std::make_shared<DataTypeVarbinary>(),
                                           "key"));
        return block;
    }

    std::vector<PartitionerBase::HashValType> channels(const std::string& transform,
                                                       ShuffleHashMethod method,
                                                       const std::vector<std::string>& values) {
        TExternalTableSinkHashPartitionInfo info;
        info.__set_partition_function("iceberg_transform");
        info.__set_partition_function_options({{"transforms", transform}});
        info.__set_writer_assignment(TExternalTableSinkWriterAssignment::IDENTITY);
        ExternalTableSinkHashPartitioner partitioner(64, method, info);
        EXPECT_TRUE(partitioner.init({slot_ref()}).ok());
        EXPECT_TRUE(partitioner.prepare(&_state, *_row_descriptor).ok());
        EXPECT_TRUE(partitioner.open(&_state).ok());
        Block input = binary_block(values);
        Status status = partitioner.do_partitioning(&_state, &input);
        EXPECT_TRUE(status.ok()) << status.to_string();
        std::vector<PartitionerBase::HashValType> result(partitioner.get_channel_ids().begin(),
                                                         partitioner.get_channel_ids().end());
        EXPECT_TRUE(partitioner.close(&_state).ok());
        return result;
    }
};

TEST_F(ExternalTableSinkBinaryHashPartitionerTest, IcebergTransformHashesBinaryPartitionValues) {
    // identity(binary_key) and truncate(1, binary_key) route each row by a VARBINARY partition
    // value, which the exchange hashes by its bytes. A backend without VARBINARY shuffle hashes
    // failed the write with "update_crcs_with_value is not supported for ColumnVarbinary".
    const std::string long_value(20, '\x7f');
    for (ShuffleHashMethod method : {ShuffleHashMethod::CRC32, ShuffleHashMethod::CRC32C}) {
        SCOPED_TRACE(method == ShuffleHashMethod::CRC32 ? "CRC32" : "CRC32C");
        // identity: equal bytes share a channel, including the empty value and a value past the
        // inline size.
        auto identity = channels("identity", method,
                                 {std::string("\x00\xff", 2), "", long_value,
                                  std::string("\x00\xff", 2), "", long_value});
        ASSERT_EQ(6, identity.size());
        EXPECT_EQ(identity[0], identity[3]);
        EXPECT_EQ(identity[1], identity[4]);
        EXPECT_EQ(identity[2], identity[5]);

        // truncate[1]: X'00FF' and X'0001' share the partition X'00', 'a' and 'ab' the
        // partition 'a'.
        auto truncated =
                channels("truncate[1]", method,
                         {std::string("\x00\xff", 2), std::string("\x00\x01", 2), "a", "ab"});
        ASSERT_EQ(4, truncated.size());
        EXPECT_EQ(truncated[0], truncated[1]);
        EXPECT_EQ(truncated[2], truncated[3]);
    }
}

TEST_F(ExternalTableSinkHashPartitionerTest, PaimonFixedBucketRejectsMissingMetadata) {
    TExternalTableSinkHashPartitionInfo info;
    info.__set_partition_function("paimon_fixed_bucket");
    info.__set_writer_assignment(TExternalTableSinkWriterAssignment::IDENTITY);
    ExternalTableSinkHashPartitioner partitioner(8, ShuffleHashMethod::CRC32, info);

    Status status = partitioner.init({slot_ref()});
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("requires options"), std::string::npos);
}

} // namespace doris
