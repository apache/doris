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

#include "exec/sink/writer/iceberg/viceberg_table_writer.h"

#include <arrow/memory_pool.h>
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <thrift/protocol/TBinaryProtocol.h>
#include <thrift/transport/TBufferTransports.h>

#include <array>
#include <bit>
#include <filesystem>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include "common/config.h"
#include "common/exception.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_varbinary.h"
#include "exec/sink/writer/iceberg/iceberg_partition_route.h"
#include "exec/sink/writer/iceberg/partition_transformers.h"
#include "exec/sink/writer/iceberg/viceberg_partition_writer.h"
#include "exec/sink/writer/iceberg/vpartition_writer_base.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "format/table/iceberg/partition_spec_parser.h"
#include "format/table/iceberg/schema.h"
#include "format/table/iceberg/types.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/memory/thread_mem_tracker_mgr.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "testutil/scoped_temp_dir.h"
#include "util/defer_op.h"

namespace doris {

namespace {
class RecordingPartitionWriter : public IPartitionWriterBase {
public:
    Status open(RuntimeState*, RuntimeProfile*, const RowDescriptor*) override {
        return Status::OK();
    }
    Status write(Block& block) override {
        rows += block.rows();
        for (size_t i = 0; i < block.rows(); ++i) {
            EXPECT_TRUE(block.get_by_position(0).column->is_null_at(i));
        }
        return Status::OK();
    }
    Status close(const Status& status) override { return status; }
    const std::string& file_name() const override { return name; }
    int file_name_index() const override { return 0; }
    size_t written_len() const override {
        ++checks;
        return 0;
    }
    mutable size_t checks = 0;
    size_t rows = 0;
    const std::string name = "part";
};

class CountingRouteWriter : public RecordingPartitionWriter {
public:
    Status write(Block& block) override {
        const auto& column = *block.get_by_position(0).column;
        for (size_t i = 0; i < block.rows(); ++i) {
            ids.push_back(column.get_int(i));
        }
        return Status::OK();
    }
    std::vector<Int64> ids;
};
} // namespace

TEST(VIcebergTableWriterTest, RejectsRequiredNullBeforeWriterCreation) {
    std::vector<iceberg::NestedField> fields;
    fields.emplace_back(false, 1, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    auto schema = std::make_shared<iceberg::Schema>(std::move(fields));
    TIcebergTableSink sink;
    TDataSink data_sink;
    data_sink.__set_iceberg_table_sink(sink);
    VExprContextSPtrs output_exprs;
    VIcebergTableWriter writer(data_sink, output_exprs);
    writer._schema = schema;

    auto type = make_nullable(std::make_shared<DataTypeInt32>());
    auto data = ColumnInt32::create();
    data->insert_value(1);
    auto null_map = ColumnUInt8::create();
    null_map->get_data().push_back(1);
    Block block({ColumnWithTypeAndName(ColumnNullable::create(std::move(data), std::move(null_map)),
                                       type, "id")});

    Status status = writer._write_prepared_block(block);

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("required field 'id'"), std::string::npos);
    EXPECT_TRUE(writer._partitions_to_writers.empty());
    EXPECT_EQ(0, writer._row_count);
}

TEST(VIcebergTableWriterTest, RejectsNestedRequiredNullBeforeWriterCreation) {
    std::vector<iceberg::NestedField> child_fields;
    child_fields.emplace_back(false, 2, "required_metric", std::make_unique<iceberg::IntegerType>(),
                              std::nullopt);
    std::vector<iceberg::NestedField> fields;
    fields.emplace_back(true, 1, "info",
                        std::make_unique<iceberg::StructType>(std::move(child_fields)),
                        std::nullopt);
    auto schema = std::make_shared<iceberg::Schema>(std::move(fields));
    TIcebergTableSink sink;
    TDataSink data_sink;
    data_sink.__set_iceberg_table_sink(sink);
    VExprContextSPtrs output_exprs;
    VIcebergTableWriter writer(data_sink, output_exprs);
    writer._schema = schema;

    auto child_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto child_data = ColumnInt32::create();
    child_data->insert_value(7);
    auto child_nulls = ColumnUInt8::create();
    child_nulls->get_data().push_back(1);
    Columns children {
            ColumnNullable::create(std::move(child_data), std::move(child_nulls)),
    };
    auto struct_type =
            std::make_shared<DataTypeStruct>(DataTypes {child_type}, Strings {"required_metric"});
    auto parent_nulls = ColumnUInt8::create();
    parent_nulls->get_data().push_back(0);
    Block block({
            ColumnWithTypeAndName(ColumnNullable::create(ColumnStruct::create(std::move(children)),
                                                         std::move(parent_nulls)),
                                  make_nullable(struct_type), "info"),
    });

    Status status = writer._write_prepared_block(block);

    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("required field 'info.required_metric'"), std::string::npos);
    EXPECT_TRUE(writer._partitions_to_writers.empty());
    EXPECT_EQ(0, writer._row_count);
}

TEST(VIcebergTableWriterTest, TimestampIdentityPreservesUtcCommitAndNull) {
    std::vector<iceberg::NestedField> fields;
    fields.emplace_back(false, 1, "event_time", std::make_unique<iceberg::TimestampTzType>(),
                        std::nullopt);
    auto schema = std::make_shared<iceberg::Schema>(std::move(fields));
    auto spec = iceberg::PartitionSpecParser::from_json(
            schema,
            R"({"spec-id":0,"fields":[{"name":"event_time","transform":"identity","source-id":1,"field-id":1000}]})");
    auto type = std::make_shared<DataTypeTimeStampTz>(6);
    TIcebergTableSink sink;
    TDataSink data_sink;
    data_sink.__set_iceberg_table_sink(sink);
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(data_sink, exprs);
    RuntimeState state;
    state.set_timezone("America/New_York");
    writer._state = &state;
    writer._schema = schema;
    writer._partition_spec = std::move(spec);
    // Retain the real spec for static validation; top-level sources have no nested child path.
    writer._iceberg_partition_columns.emplace_back(
            writer._partition_spec->fields()[0], TYPE_TIMESTAMPTZ, 0, std::vector<size_t> {},
            std::make_unique<IdentityPartitionColumnTransform>(type));
    auto column = ColumnTimeStampTz::create();
    TimestampTzValue first;
    first.unchecked_set_time(2021, 11, 7, 5, 30, 0, 123456);
    TimestampTzValue second;
    second.unchecked_set_time(2021, 11, 7, 6, 30, 0, 123456);
    column->get_data().assign({first, second, TimestampTzValue()});
    auto null_map = ColumnUInt8::create();
    null_map->get_data().assign({0, 0, 1});
    ColumnWithTypeAndName partition(ColumnNullable::create(std::move(column), std::move(null_map)),
                                    make_nullable(type), "event_time");
    std::vector<std::string> paths;
    for (int row = 0; row < 3; ++row) {
        auto value = writer._get_iceberg_partition_value(TYPE_TIMESTAMPTZ, partition, row);
        IcebergPartitionData data({value});
        paths.push_back(writer._partition_to_path(data));
        const std::vector<std::string> expected = {"2021-11-07 05:30:00.123456+00:00",
                                                   "2021-11-07 06:30:00.123456+00:00", "null"};
        EXPECT_EQ(std::vector<std::string>({expected[row]}), writer._partition_values(data));
    }
    EXPECT_NE(paths[0], paths[1]);
    EXPECT_EQ("event_time=null", paths[2]);
    // Static literals with an offset must route to exactly the same partition as dynamic rows.
    writer._t_sink.iceberg_table_sink.__set_static_partition_values(
            {{"event_time", "2021-11-07 01:30:00.123456-05:00"}});
    writer._init_static_partition_values();
    EXPECT_EQ(paths[1], writer._static_partition_path);
    EXPECT_EQ(std::vector<std::string>({"2021-11-07 06:30:00.123456+00:00"}),
              writer._static_partition_value_list);
}

TEST(VIcebergTableWriterTest, StaticNullBinaryPartitionsKeepNullPathsAndCommitValues) {
    for (int kind = 0; kind < 3; ++kind) {
        SCOPED_TRACE(kind);
        std::unique_ptr<iceberg::Type> source_type;
        if (kind == 0) {
            source_type = std::make_unique<iceberg::BinaryType>();
        } else if (kind == 1) {
            source_type = std::make_unique<iceberg::FixedType>(16);
        } else {
            source_type = std::make_unique<iceberg::UUIDType>();
        }
        std::vector<iceberg::NestedField> fields;
        fields.emplace_back(true, 1, "key", std::move(source_type), std::nullopt);
        fields.emplace_back(true, 2, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
        auto schema = std::make_shared<iceberg::Schema>(std::move(fields));
        auto spec = iceberg::PartitionSpecParser::from_json(
                schema,
                R"({"spec-id":0,"fields":[{"name":"key","transform":"identity","source-id":1,"field-id":1000}]})");
        // Encode the nullable wire contract independently of the generated reader's schema.
        using namespace apache::thrift::protocol;
        auto buffer = std::make_shared<apache::thrift::transport::TMemoryBuffer>();
        TBinaryProtocol protocol(buffer);
        protocol.writeStructBegin("TIcebergTableSink");
        protocol.writeFieldBegin("static_partition_values", T_MAP, 15);
        protocol.writeMapBegin(T_STRING, T_STRING, 1);
        protocol.writeString(std::string("key"));
        protocol.writeString(std::string("null"));
        protocol.writeMapEnd();
        protocol.writeFieldEnd();
        protocol.writeFieldBegin("static_partition_null_keys", T_SET, 19);
        protocol.writeSetBegin(T_STRING, 1);
        protocol.writeString(std::string("key"));
        protocol.writeSetEnd();
        protocol.writeFieldEnd();
        protocol.writeFieldStop();
        protocol.writeStructEnd();
        TIcebergTableSink sink;
        sink.read(&protocol);
        TDataSink data_sink;
        data_sink.__set_iceberg_table_sink(sink);
        VExprContextSPtrs exprs;
        VIcebergTableWriter writer(data_sink, exprs);
        writer._schema = schema;
        writer._partition_spec = std::move(spec);
        auto type = make_nullable(std::make_shared<DataTypeVarbinary>());
        writer._iceberg_partition_columns.emplace_back(
                writer._partition_spec->fields()[0], TYPE_VARBINARY, 0, std::vector<size_t> {},
                std::make_unique<IdentityPartitionColumnTransform>(type));
        ASSERT_NO_THROW(writer._init_static_partition_values());
        EXPECT_TRUE(writer._is_full_static_partition);
        ASSERT_EQ("key=null", writer._static_partition_path);
        EXPECT_EQ(std::vector<std::string>({"null"}), writer._static_partition_value_list);
        auto recording_writer = std::make_shared<RecordingPartitionWriter>();
        writer._partitions_to_writers["key=null"] = recording_writer;
        auto null_column = type->create_column();
        null_column->insert_default();
        auto id_type = std::make_shared<DataTypeInt32>();
        auto id_column = id_type->create_column();
        id_column->insert(Field::create_field<TYPE_INT>(7));
        Block full_static({ColumnWithTypeAndName(null_column->get_ptr(), type, "key"),
                           ColumnWithTypeAndName(id_column->get_ptr(), id_type, "id")});
        ASSERT_TRUE(writer._write_prepared_block(full_static).ok());
        EXPECT_EQ(1, recording_writer->rows);
        // Partition columns retain a reference to their spec field throughout dispatch.
        iceberg::PartitionField dynamic_field(2, 1001, "id", "identity");
        writer._iceberg_partition_columns.emplace_back(
                dynamic_field, TYPE_INT, 1, std::vector<size_t> {},
                std::make_unique<IdentityPartitionColumnTransform>(
                        std::make_shared<DataTypeInt32>()));
        ASSERT_NO_THROW(writer._init_static_partition_values());
        EXPECT_FALSE(writer._is_full_static_partition);
        IcebergPartitionData hybrid({std::any(), Int32(7)});
        ASSERT_EQ("key=null/id=7", writer._partition_to_path(hybrid));
        EXPECT_EQ(std::vector<std::string>({"null", "7"}), writer._partition_values(hybrid));
        writer._partitions_to_writers[writer._partition_to_writer_key(hybrid)] = recording_writer;
        Block hybrid_block({ColumnWithTypeAndName(null_column->get_ptr(), type, "key"),
                            ColumnWithTypeAndName(id_column->get_ptr(), id_type, "id")});
        ASSERT_TRUE(writer._write_prepared_block(hybrid_block).ok());
        EXPECT_EQ(2, recording_writer->rows);

        // Empty bytes and malformed non-null bytes must not be silently converted to SQL NULL.
        if (kind == 0) {
            writer._t_sink.iceberg_table_sink.__set_static_partition_null_keys({});
            writer._t_sink.iceberg_table_sink.__set_static_partition_values({{"key", "0x"}});
            ASSERT_NO_THROW(writer._init_static_partition_values());
            EXPECT_EQ("key=/id=7", writer._partition_to_path(hybrid));
            EXPECT_EQ(std::vector<std::string>({"0x", "7"}), writer._partition_values(hybrid));
            writer._t_sink.iceberg_table_sink.__set_static_partition_values({{"key", "null"}});
            EXPECT_THROW(writer._init_static_partition_values(), Exception);
        }
    }
}

TEST(VIcebergTableWriterTest, BinaryIdentityStaticAndDynamicRouting) {
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(false, 1, "key", std::make_unique<iceberg::BinaryType>(), std::nullopt);
    auto schema = std::make_shared<iceberg::Schema>(std::move(columns));
    auto spec = iceberg::PartitionSpecParser::from_json(
            schema,
            R"({"spec-id":0,"fields":[{"name":"key","transform":"identity","source-id":1,"field-id":1000}]})");
    auto type = std::make_shared<DataTypeVarbinary>();
    TIcebergTableSink sink;
    sink.__set_static_partition_values({{"key", "0xdead"}});
    TDataSink data_sink;
    data_sink.__set_iceberg_table_sink(sink);
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(data_sink, exprs);
    writer._schema = schema;
    writer._partition_spec = std::move(spec);
    writer._iceberg_partition_columns.emplace_back(
            writer._partition_spec->fields()[0], TYPE_VARBINARY, 0, std::vector<size_t> {},
            std::make_unique<IdentityPartitionColumnTransform>(type));
    auto column = type->create_column();
    const std::string bytes("\xDE\xAD", 2);
    column->insert_data(bytes.data(), bytes.size());
    ColumnWithTypeAndName partition(column->get_ptr(), type, "key");
    auto value = writer._get_iceberg_partition_value(TYPE_VARBINARY, partition, 0);
    EXPECT_EQ(bytes, std::any_cast<std::string>(value));
    IcebergPartitionData data({value});
    EXPECT_EQ("key=3q0%3D", writer._partition_to_path(data));
    EXPECT_EQ(std::vector<std::string>({"0xdead"}), writer._partition_values(data));
    IcebergPartitionData null_value({std::any()});
    IcebergPartitionData null_text({std::string("\x9e\xe9\x65", 3)});
    // Distinct values can share the standard Iceberg directory, but must never share a writer.
    EXPECT_EQ(writer._partition_to_path(null_value), writer._partition_to_path(null_text));
    EXPECT_NE(writer._partition_to_writer_key(null_value),
              writer._partition_to_writer_key(null_text));
    writer._init_static_partition_values();
    EXPECT_TRUE(writer._is_full_static_partition);
    EXPECT_EQ("key=3q0%3D", writer._static_partition_path);
    EXPECT_EQ(std::vector<std::string>({"0xdead"}), writer._static_partition_value_list);
    // Add a dynamic field to exercise hybrid routing with the same static binary value.
    iceberg::PartitionField dynamic_field(2, 1001, "id", "identity");
    writer._iceberg_partition_columns.emplace_back(
            dynamic_field, TYPE_INT, 1, std::vector<size_t> {},
            std::make_unique<IdentityPartitionColumnTransform>(std::make_shared<DataTypeInt32>()));
    writer._init_static_partition_values();
    EXPECT_FALSE(writer._is_full_static_partition);
    IcebergPartitionData hybrid({std::any(), Int32(7)});
    EXPECT_EQ("key=3q0%3D/id=7", writer._partition_to_path(hybrid));
    EXPECT_EQ(std::vector<std::string>({"0xdead", "7"}), writer._partition_values(hybrid));
}

TEST(VIcebergTableWriterTest, RejectMissingPartitionSource) {
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(false, 3, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    auto schema = std::make_shared<iceberg::Schema>(std::move(columns));
    const std::string spec_json =
            R"({"spec-id":1,"fields":[{"name":"missing","transform":"identity",)"
            R"("source-id":1,"field-id":1000}]})";

    TIcebergTableSink iceberg_sink;
    TDataSink data_sink;
    data_sink.__set_iceberg_table_sink(iceberg_sink);
    VExprContextSPtrs output_exprs;
    VIcebergTableWriter writer(data_sink, output_exprs);
    writer._schema = schema;
    writer._partition_spec = iceberg::PartitionSpecParser::from_json(schema, spec_json);

    try {
        static_cast<void>(writer._to_iceberg_partition_columns());
        FAIL() << "missing partition source must fail writer initialization";
    } catch (const Exception& exception) {
        EXPECT_NE(exception.to_string().find("source field 1 outside writer schema"),
                  std::string::npos);
    }
}

TEST(VIcebergTableWriterTest, SelectPartitionRowsPreservesNullableStringsAndArrays) {
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(sink, exprs);

    auto strings = ColumnString::create();
    auto nulls = ColumnUInt8::create();
    for (std::string_view value : {"first", "unused", "", "last"}) {
        strings->insert_data(value.data(), value.size());
        nulls->insert_value(value == "unused");
    }
    auto values = ColumnInt32::create();
    auto offsets = ColumnArray::ColumnOffsets::create();
    for (int i : {10, 20, 30, 40, 50}) {
        values->insert_value(i);
    }
    for (int end : {2, 2, 3, 5}) {
        offsets->insert_value(end);
    }
    auto element_nulls = ColumnUInt8::create(values->size(), 0);
    element_nulls->get_data()[3] = 1;
    auto elements = ColumnNullable::create(std::move(values), std::move(element_nulls));
    Block input({{ColumnNullable::create(std::move(strings), std::move(nulls)),
                  make_nullable(std::make_shared<DataTypeString>()), "s"},
                 {ColumnArray::create(std::move(elements), std::move(offsets)),
                  std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>()), "a"}});

    // Reuse the input for disjoint partitions, including a singleton with an empty array.
    for (const auto& rows :
         {IColumn::Permutation {0, 2}, IColumn::Permutation {1}, IColumn::Permutation {3}}) {
        Block selected;
        ASSERT_TRUE(writer._select_block(input, rows, &selected).ok());
        ASSERT_EQ(rows.size(), selected.rows());
        ASSERT_EQ(input.columns(), selected.columns());
        for (size_t col = 0; col < input.columns(); ++col) {
            const auto& src = *input.get_by_position(col).column;
            const auto& dst = *selected.get_by_position(col).column;
            ASSERT_EQ(4, src.size());
            ASSERT_EQ(rows.size(), dst.size());
            for (size_t i = 0; i < rows.size(); ++i) {
                EXPECT_EQ(0, dst.compare_at(i, rows[i], src, 1));
            }
        }
    }
}

TEST(VIcebergTableWriterTest, ReuseIntegerRoutesOnlyWithinOneBlock) {
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(false, 1, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    columns.emplace_back(true, 2, "d", std::make_unique<iceberg::DateType>(), std::nullopt);
    auto schema = std::make_shared<iceberg::Schema>(std::move(columns));
    auto int_type = std::make_shared<DataTypeInt32>();
    auto date_type = make_nullable(std::make_shared<DataTypeDateV2>());
    VExprContextSPtrs exprs {
            VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, int_type, "id")),
            VExprContext::create_shared(VSlotRef::create_shared(1, 1, -1, date_type, "d"))};
    // Both transforms produce -1 and 0 on opposite sides of the epoch.
    for (const auto* transform : {"month", "year"}) {
        SCOPED_TRACE(transform);
        TDataSink sink;
        sink.__set_iceberg_table_sink(TIcebergTableSink());
        VIcebergTableWriter writer(sink, exprs);
        writer._schema = schema;
        writer._partition_spec = iceberg::PartitionSpecParser::from_json(
                schema,
                fmt::format(
                        R"({{"spec-id":0,"fields":[{{"name":"p","transform":"{}","source-id":2,"field-id":1000}}]}})",
                        transform));
        writer._iceberg_partition_columns = writer._to_iceberg_partition_columns();
        auto add_writer = [&](std::any value) {
            auto part = std::make_shared<CountingRouteWriter>();
            writer._partitions_to_writers[writer._partition_to_writer_key(
                    IcebergPartitionData({value}))] = part;
            return part;
        };
        auto december = add_writer(Int32(-1));
        auto january = add_writer(Int32(0));
        auto missing = add_writer(std::any());

        auto ids = ColumnInt32::create();
        auto dates = ColumnDateV2::create();
        auto nulls = ColumnUInt8::create();
        for (int i = 0; i < 6; ++i) {
            ids->insert_value(i);
            DateV2Value<DateV2ValueType> date;
            const bool dec = i % 3 == 0;
            date.unchecked_set_time(dec ? 1969 : 1970, dec ? 12 : 1, i < 3 ? 1 : 31, 0, 0, 0);
            dates->insert_value(date.to_date_int_val());
            nulls->insert_value(i % 3 == 1);
        }
        Block block({{std::move(ids), int_type, "id"},
                     {ColumnNullable::create(std::move(dates), std::move(nulls)), date_type, "d"}});
        ASSERT_TRUE(writer._write_prepared_block(block).ok());
        ASSERT_TRUE(writer._write_prepared_block(block).ok());
        EXPECT_EQ((std::vector<Int64> {0, 3, 0, 3}), december->ids);
        EXPECT_EQ((std::vector<Int64> {1, 4, 1, 4}), missing->ids);
        EXPECT_EQ((std::vector<Int64> {2, 5, 2, 5}), january->ids);
        EXPECT_EQ(2, december->checks);
        EXPECT_EQ(2, january->checks);
        EXPECT_EQ(2, missing->checks);
    }
}

TEST(VIcebergTableWriterTest, ReuseBigintStringAndCompositeRoutes) {
    std::vector<iceberg::NestedField> fields;
    fields.emplace_back(false, 1, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    fields.emplace_back(false, 2, "k", std::make_unique<iceberg::LongType>(), std::nullopt);
    fields.emplace_back(true, 3, "p", std::make_unique<iceberg::StringType>(), std::nullopt);
    fields.emplace_back(false, 4, "q", std::make_unique<iceberg::StringType>(), std::nullopt);
    auto schema = std::make_shared<iceberg::Schema>(std::move(fields));
    auto int_type = std::make_shared<DataTypeInt32>();
    auto long_type = std::make_shared<DataTypeInt64>();
    auto str_type = std::make_shared<DataTypeString>();
    auto nullable_str = make_nullable(str_type);
    VExprContextSPtrs exprs {
            VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, int_type, "id")),
            VExprContext::create_shared(VSlotRef::create_shared(1, 1, -1, long_type, "k")),
            VExprContext::create_shared(VSlotRef::create_shared(2, 2, -1, nullable_str, "p")),
            VExprContext::create_shared(VSlotRef::create_shared(3, 3, -1, str_type, "q"))};

    // Same low 32 bits, NULL vs empty vs "null", and ("a","bc") vs ("ab","c").
    const Int64 big = Int64 {1} << 32;
    const std::vector<std::string> p {"", "", "null", "a", "ab", "a"};
    const std::vector<std::string> q {"aaaaaaaa", "aaaaaaaaa", "aaaaaaaa", "bc", "c", "b"};
    auto ids = ColumnInt32::create();
    auto longs = ColumnInt64::create();
    auto first = ColumnString::create();
    auto second = ColumnString::create();
    auto nulls = ColumnUInt8::create();
    for (int i = 0; i < 12; ++i) {
        ids->insert_value(i);
        longs->insert_value(i % 2 == 0 ? big : 0);
        first->insert_data(p[i % 6].data(), p[i % 6].size());
        second->insert_data(q[i % 6].data(), q[i % 6].size());
        nulls->insert_value(i % 6 == 0);
    }
    Block block({{std::move(ids), int_type, "id"},
                 {std::move(longs), long_type, "k"},
                 {ColumnNullable::create(std::move(first), std::move(nulls)), nullable_str, "p"},
                 {std::move(second), str_type, "q"}});

    using RouteGroups = std::vector<std::vector<Int64>>;
    const std::vector<std::pair<std::string, RouteGroups>> cases {
            {R"({"spec-id":0,"fields":[{"name":"k","transform":"identity","source-id":2,"field-id":1000}]})",
             {{0, 2, 4, 6, 8, 10}, {1, 3, 5, 7, 9, 11}}},
            {R"({"spec-id":0,"fields":[{"name":"p","transform":"identity","source-id":3,"field-id":1000}]})",
             {{0, 6}, {1, 7}, {2, 8}, {3, 5, 9, 11}, {4, 10}}},
            {R"({"spec-id":0,"fields":[{"name":"q","transform":"identity","source-id":4,"field-id":1000}]})",
             {{0, 2, 6, 8}, {1, 7}, {3, 9}, {4, 10}, {5, 11}}},
            {R"({"spec-id":0,"fields":[{"name":"p","transform":"identity","source-id":3,"field-id":1000},{"name":"q","transform":"identity","source-id":4,"field-id":1001}]})",
             {{0, 6}, {1, 7}, {2, 8}, {3, 9}, {4, 10}, {5, 11}}},
    };
    for (const auto& [spec, groups] : cases) {
        SCOPED_TRACE(spec);
        TDataSink sink;
        sink.__set_iceberg_table_sink(TIcebergTableSink());
        VIcebergTableWriter writer(sink, exprs);
        writer._schema = schema;
        writer._partition_spec = iceberg::PartitionSpecParser::from_json(schema, spec);
        writer._iceberg_partition_columns = writer._to_iceberg_partition_columns();
        Block keys;
        for (const auto& field : writer._iceberg_partition_columns) {
            keys.insert(block.get_by_position(field.source_idx()));
        }
        std::vector<std::shared_ptr<CountingRouteWriter>> writers;
        for (const auto& group : groups) {
            const auto key = writer._partition_to_writer_key(
                    writer._get_partition_data(&keys, group.front()));
            writers.push_back(std::make_shared<CountingRouteWriter>());
            ASSERT_TRUE(writer._partitions_to_writers.emplace(key, writers.back()).second);
        }
        ASSERT_TRUE(writer._write_prepared_block(block).ok());
        for (size_t i = 0; i < groups.size(); ++i) {
            EXPECT_EQ(groups[i], writers[i]->ids);
            EXPECT_EQ(1, writers[i]->checks);
        }
    }
}

TEST(VIcebergTableWriterTest, CompareLaterRouteFieldsOnHashCollision) {
    auto prefix = ColumnString::create();
    auto suffix = ColumnString::create();
    for (int i = 0; i < 18; ++i) {
        prefix->insert_data("same", 4);
        const std::string value(8 + i % 9, 'a');
        suffix->insert_data(value.data(), value.size());
    }
    const std::array fields {
            iceberg::PartitionRouteField {.values = prefix.get(), .nulls = nullptr},
            iceberg::PartitionRouteField {.values = suffix.get(), .nulls = nullptr}};
    // Repeated bytes of lengths 8..16 share the same first and last eight bytes.
    const iceberg::PartitionRouteHash hash {fields};
    std::unordered_set<size_t> hashes;
    for (size_t i = 0; i < 9; ++i) {
        hashes.insert(hash(i));
        EXPECT_EQ(hash(i), hash(i + 9));
    }
    EXPECT_EQ(9, hashes.size());

    // Force every probe to compare keys, regardless of the platform's hash implementation.
    const auto collide = [](size_t) -> size_t { return 0; };
    std::unordered_map<size_t, std::vector<size_t>, decltype(collide), iceberg::PartitionRouteEqual>
            routes(0, collide, iceberg::PartitionRouteEqual {fields});
    for (size_t i = 0; i < 18; ++i) {
        routes[i].push_back(i);
    }
    ASSERT_EQ(9, routes.size());
    for (size_t i = 0; i < 9; ++i) {
        EXPECT_EQ((std::vector<size_t> {i, i + 9}), routes.at(i));
    }
}

static Status dispatch_with_budget(VIcebergTableWriter& writer, Block& block, int64_t limit,
                                   int64_t* peak = nullptr) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "iceberg-route-growth", limit);
    tracker->set_enable_check_limit(true);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    MemTracker probe;
    SCOPED_CONSUME_MEM_TRACKER(&probe);
    auto& memory = *thread_context()->thread_mem_tracker_mgr;
    const bool wait_gc = memory.wait_gc();
    ++enable_thread_catch_bad_alloc;
    Defer restore([&] {
        --enable_thread_catch_bad_alloc;
        if (wait_gc) {
            memory.enable_wait_gc();
        } else {
            memory.disable_wait_gc();
        }
    });
    Status result;
    EXPECT_NO_THROW(result = writer._write_prepared_block(block));
    if (peak) {
        *peak = probe.peak_consumption();
    }
    EXPECT_EQ(0, probe.consumption());
    return result;
}

static void check_single_route_budget(VIcebergTableWriter& writer, const DataTypePtr& type,
                                      CountingRouteWriter& first) {
    auto zeros = type->create_column();
    zeros->insert_many_defaults(128);
    Block one({{std::move(zeros), type, "p"}});
    // The fixed cache never allocates. Only the mandatory row list can fail.
    for (int64_t limit : {1, 128}) {
        SCOPED_TRACE(limit);
        auto status = dispatch_with_budget(writer, one, limit);
        EXPECT_EQ(ErrorCode::MEM_ALLOC_FAILED, status.code()) << status;
        EXPECT_EQ(1, first.checks);
        EXPECT_TRUE(first.ids.empty());
        first.checks = 0;
    }

    int64_t peak = 0;
    auto status = dispatch_with_budget(writer, one, 4096, &peak);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_GT(peak, 0);
    EXPECT_LE(peak, 4096);
    EXPECT_EQ(1, first.checks);
    EXPECT_EQ(128, first.ids.size());
    first.checks = 0;
    first.ids.clear();
}

static void check_route_growth(bool direct) {
    SCOPED_TRACE(direct ? "INT" : "BIGINT");
    const iceberg::PartitionField field(1, 1000, "p", "identity");
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(sink, exprs);
    std::vector<iceberg::NestedField> columns;
    DataTypePtr type;
    if (direct) {
        type = std::make_shared<DataTypeInt32>();
        columns.emplace_back(false, 1, "p", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    } else {
        type = std::make_shared<DataTypeInt64>();
        columns.emplace_back(false, 1, "p", std::make_unique<iceberg::LongType>(), std::nullopt);
    }
    writer._schema = std::make_shared<iceberg::Schema>(std::move(columns));
    writer._iceberg_partition_columns.emplace_back(
            field, type->get_primitive_type(), 0, std::vector<size_t> {},
            std::make_unique<IdentityPartitionColumnTransform>(type));
    auto distinct = type->create_column();
    for (int i = 0; i < 128; ++i) {
        if (direct) {
            distinct->insert(Field::create_field<TYPE_INT>(i));
        } else {
            distinct->insert(Field::create_field<TYPE_BIGINT>(i));
        }
    }
    Block many({{std::move(distinct), type, "p"}});
    std::vector<std::shared_ptr<CountingRouteWriter>> writers;
    for (int i = 0; i < 128; ++i) {
        const auto key = writer._partition_to_writer_key(writer._get_partition_data(&many, i));
        writers.push_back(std::make_shared<CountingRouteWriter>());
        writer._partitions_to_writers.emplace(key, writers.back());
    }
    ASSERT_NO_FATAL_FAILURE(check_single_route_budget(writer, type, *writers.front()));

    // Queue a row for key 1, then force key 0's list to grow beyond the budget.
    // Neither writer may receive a partial block.
    auto mixed = type->create_column();
    mixed->insert_from(*many.get_by_position(0).column, 1);
    mixed->insert_many_defaults(127);
    Block two({{std::move(mixed), type, "p"}});
    auto status = dispatch_with_budget(writer, two, 128);
    ASSERT_EQ(ErrorCode::MEM_ALLOC_FAILED, status.code()) << status;
    EXPECT_EQ(1, writers[1]->checks);
    EXPECT_EQ(1, writers[0]->checks);
    for (const auto& pending : writers) {
        EXPECT_TRUE(pending->ids.empty());
    }

    // Limiter headroom is not a bound on the combined size of 128 row lists.
    status = dispatch_with_budget(writer, many, 4096);
    ASSERT_TRUE(status.ok()) << status;
    for (int i = 0; i < 128; ++i) {
        EXPECT_EQ((std::vector<Int64> {i}), writers[i]->ids);
    }
}

TEST(VIcebergTableWriterTest, GrowRoutesOnlyForKeysInThisBlock) {
    const auto previous = config::mem_tracker_consume_min_size_bytes;
    Defer restore([&] { config::mem_tracker_consume_min_size_bytes = previous; });
    config::mem_tracker_consume_min_size_bytes = 1 << 20;
    ASSERT_NO_FATAL_FAILURE(check_route_growth(true));
    ASSERT_NO_FATAL_FAILURE(check_route_growth(false));
}

static void check_repeated_partition_routes(int width, const std::array<Int32, 18>& keys,
                                            int expected_lookups) {
    const std::vector<std::vector<Int64>> groups {
            {0, 1, 17}, {2}, {3}, {4}, {5}, {6}, {7}, {8}, {9, 11, 15, 16}, {10, 12}, {13, 14}};
    auto type = std::make_shared<DataTypeInt32>();
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VExprContextSPtrs exprs;
    std::vector<iceberg::PartitionField> fields;
    fields.reserve(width);
    VIcebergTableWriter writer(sink, exprs);
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(false, 1, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    auto ids = ColumnInt32::create();
    for (int i = 0; i < keys.size(); ++i) {
        ids->insert_value(i);
    }
    Block block({{std::move(ids), type, "id"}});
    Block transformed;
    for (int i = 0; i < width; ++i) {
        const auto name = fmt::format("p{}", i);
        columns.emplace_back(false, i + 2, name, std::make_unique<iceberg::IntegerType>(),
                             std::nullopt);
        fields.emplace_back(i + 2, 1000 + i, name, "identity");
        writer._iceberg_partition_columns.emplace_back(
                fields.back(), TYPE_INT, i + 1, std::vector<size_t> {},
                std::make_unique<IdentityPartitionColumnTransform>(type));
        auto data = ColumnInt32::create();
        for (auto key : keys) {
            // Only the last field differs. Truncating the key would merge all groups.
            data->insert_value(i == width - 1 ? key : 0);
        }
        block.insert({data->get_ptr(), type, name});
        transformed.insert({std::move(data), type, name});
    }
    writer._schema = std::make_shared<iceberg::Schema>(std::move(columns));
    iceberg::PartitionRouteCache routes(transformed);
    EXPECT_EQ(width == 1, routes._int_keys != nullptr);
    EXPECT_EQ(width == 9, routes.probe(0) == nullptr);

    std::vector<std::shared_ptr<CountingRouteWriter>> writers;
    for (const auto& group : groups) {
        const auto key = writer._partition_to_writer_key(
                writer._get_partition_data(&transformed, group.front()));
        writers.push_back(std::make_shared<CountingRouteWriter>());
        ASSERT_TRUE(writer._partitions_to_writers.emplace(key, writers.back()).second);
    }
    ASSERT_TRUE(writer._write_prepared_block(block).ok());
    for (size_t i = 0; i < groups.size(); ++i) {
        EXPECT_EQ(groups[i], writers[i]->ids);
    }
    EXPECT_EQ(width == 9 ? 3 : 1, writers.front()->checks);
    EXPECT_EQ(expected_lookups, writers[8]->checks);
    EXPECT_EQ(width == 9 ? 2 : 1, writers[9]->checks);
    EXPECT_EQ(width == 9 ? 2 : 1, writers[10]->checks);
}

TEST(VIcebergTableWriterTest, ReuseOverflowRoutesAndBypassWideKeysWithoutReplayingRows) {
    // All INT keys start at slot zero. After eight primary entries, 1337 and 1612
    // use different overflow slots. 2203 replaces 1337, which must then be resolved
    // again without losing its earlier rows or disturbing the primary entry for 0.
    const std::array<Int32, 18> keys {0,    0,    170,  422,  568,  577,  1221, 1256, 1282,
                                      1337, 1612, 1337, 1612, 2203, 2203, 1337, 1337, 0};
    ASSERT_NO_FATAL_FAILURE(check_repeated_partition_routes(1, keys, 2));
    ASSERT_NO_FATAL_FAILURE(check_repeated_partition_routes(8, keys, 1));
    ASSERT_NO_FATAL_FAILURE(check_repeated_partition_routes(9, keys, 4));
}

TEST(VIcebergTableWriterTest, ReuseAndReplaceTupleOverflowRoutes) {
    // For seven INT zeros followed by one of these keys, all tuples start at slot 39.
    // After eight primary entries, 320 and 439 use backup slots 1 and 2. 469 evicts
    // 320, so its four rows require exactly two lookups, with the same pending list.
    const std::array<Int32, 18> keys {19,  19,  21,  110, 142, 148, 199, 239, 264,
                                      320, 439, 320, 439, 469, 469, 320, 320, 19};
    ASSERT_NO_FATAL_FAILURE(check_repeated_partition_routes(8, keys, 2));
}

TEST(VIcebergTableWriterTest, DifferentNaNEncodingsKeepOnePendingWriter) {
    std::vector<iceberg::NestedField> fields;
    fields.emplace_back(false, 1, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    fields.emplace_back(false, 2, "p", std::make_unique<iceberg::DoubleType>(), std::nullopt);
    auto int_type = std::make_shared<DataTypeInt32>();
    auto double_type = std::make_shared<DataTypeFloat64>();
    VExprContextSPtrs exprs {
            VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, int_type, "id")),
            VExprContext::create_shared(VSlotRef::create_shared(1, 1, -1, double_type, "p"))};
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VIcebergTableWriter writer(sink, exprs);
    writer._schema = std::make_shared<iceberg::Schema>(std::move(fields));
    writer._partition_spec = iceberg::PartitionSpecParser::from_json(
            writer._schema,
            R"({"spec-id":0,"fields":[{"name":"p","transform":"identity","source-id":2,"field-id":1000}]})");
    writer._iceberg_partition_columns = writer._to_iceberg_partition_columns();

    // The second encoding misses the byte index, but resolves to the same "NaN" writer.
    // Its header now exceeds the target. The first route must remain valid for the last row.
    class PendingWriter : public CountingRouteWriter {
    public:
        size_t written_len() const override { return checks++ == 0 ? 0 : 4; }
    };
    writer._target_file_size_bytes = 1;
    auto pending = std::make_shared<PendingWriter>();
    const auto nan1 = std::bit_cast<Float64>(0x7ff8000000000001ULL);
    const auto nan2 = std::bit_cast<Float64>(0x7ff8000000000002ULL);
    writer._partitions_to_writers[writer._partition_to_writer_key(IcebergPartitionData({nan1}))] =
            pending;
    auto ids = ColumnInt32::create();
    auto values = ColumnFloat64::create();
    for (auto value : {nan1, nan2, nan1}) {
        ids->insert_value(static_cast<Int32>(ids->size()));
        values->insert_value(value);
    }
    Block block({{std::move(ids), int_type, "id"}, {std::move(values), double_type, "p"}});
    ASSERT_TRUE(writer._write_prepared_block(block).ok());
    EXPECT_EQ((std::vector<Int64> {0, 1, 2}), pending->ids);
    EXPECT_EQ(2, pending->checks);
    EXPECT_EQ(1, writer._partitions_to_writers.size());
}

TEST(VIcebergTableWriterTest, RowListAllocationFailureReturnsStatusAndCleansFile) {
    auto* env = ExecEnv::GetInstance();
    auto* previous = env->_arrow_memory_pool;
    env->_arrow_memory_pool = arrow::default_memory_pool();
    Defer restore_pool {[&] { env->_arrow_memory_pool = previous; }};
    test::ScopedTempDirectory dir {"iceberg_row_list"};
    const auto partition = dir.path() / "p=1";
    std::filesystem::create_directory(partition);
    RuntimeState state;
    state.set_timezone("UTC");
    RuntimeProfile profile {"row_list"};
    auto type = std::make_shared<DataTypeInt32>();
    VExprContextSPtrs exprs {
            VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, type, "d"))};
    TIcebergTableSink sink;
    sink.__set_file_type(TFileType::FILE_LOCAL);
    sink.__set_file_format(TFileFormatType::FORMAT_PARQUET);
    sink.__set_compression_type(TFileCompressType::SNAPPYBLOCK);
    sink.__set_output_path(dir.path().string());
    sink.__set_original_output_path(dir.path().string());
    sink.__set_schema_json(
            R"({"type":"struct","schema-id":0,"fields":[{"id":1,"name":"d","required":true,"type":"int"}]})");
    sink.__set_partition_spec_id(0);
    sink.__set_partition_specs_json(
            {{0,
              R"({"spec-id":0,"fields":[{"name":"p","transform":"identity","source-id":1,"field-id":1000}]})"}});
    TDataSink data_sink;
    data_sink.__set_iceberg_table_sink(sink);
    VIcebergTableWriter writer(data_sink, exprs);
    const auto open_status = writer.open(&state, &profile);
    ASSERT_TRUE(open_status.ok()) << open_status;

    // Identity reuses the input column. Limit only the write, after constructing the input.
    Block block({{ColumnInt32::create(3, 1), type, "d"}});
    Status status;
    {
        const auto limit = IColumn::Permutation::allocated_bytes_for_elements(1) - 1;
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER,
                                                        "iceberg-row-list-limit", limit);
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        const bool wait_gc = memory.wait_gc();
        ++enable_thread_catch_bad_alloc;
        Defer restore {[&] {
            --enable_thread_catch_bad_alloc;
            if (wait_gc) {
                memory.enable_wait_gc();
            } else {
                memory.disable_wait_gc();
            }
        }};
        ASSERT_NO_THROW(status = writer.write_prepared_block(block));
    }
    ASSERT_EQ(ErrorCode::MEM_ALLOC_FAILED, status.code()) << status;
    // The failure must follow open() but precede the first data write.
    ASSERT_EQ(1, writer._partitions_to_writers.size());
    const auto* part = dynamic_cast<const VIcebergPartitionWriter*>(
            writer._partitions_to_writers.begin()->second.get());
    ASSERT_NE(nullptr, part);
    EXPECT_EQ(4, part->written_len());
    EXPECT_EQ(0, part->_row_count);
    EXPECT_FALSE(std::filesystem::is_empty(partition));
    EXPECT_TRUE(writer.close(status).ok());
    EXPECT_TRUE(writer._partitions_to_writers.empty());
    EXPECT_TRUE(state.iceberg_commit_datas().empty());
    EXPECT_TRUE(std::filesystem::is_empty(partition));
}

TEST(VIcebergTableWriterTest, UuidStaticPartitionAcceptsCanonicalText) {
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(false, 1, "key", std::make_unique<iceberg::UUIDType>(), std::nullopt);
    auto schema = std::make_shared<iceberg::Schema>(std::move(columns));
    auto spec = iceberg::PartitionSpecParser::from_json(
            schema,
            R"({"spec-id":0,"fields":[{"name":"key","transform":"identity","source-id":1,"field-id":1000}]})");
    const std::string uuid = "00112233-4455-6677-8899-aabbccddeeff";
    TIcebergTableSink sink;
    sink.__set_static_partition_values({{"key", uuid}});
    TDataSink data_sink;
    data_sink.__set_iceberg_table_sink(sink);
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(data_sink, exprs);
    writer._schema = schema;
    writer._partition_spec = std::move(spec);
    writer._iceberg_partition_columns.emplace_back(
            writer._partition_spec->fields()[0], TYPE_VARBINARY, 0, std::vector<size_t> {},
            std::make_unique<IdentityPartitionColumnTransform>(
                    std::make_shared<DataTypeVarbinary>()));
    writer._init_static_partition_values();
    EXPECT_EQ("key=" + uuid, writer._static_partition_path);
    EXPECT_EQ(std::vector<std::string>({"0x00112233445566778899aabbccddeeff"}),
              writer._static_partition_value_list);
    writer._t_sink.iceberg_table_sink.static_partition_values["key"] = "invalid";
    EXPECT_THROW(writer._init_static_partition_values(), Exception);
}

TEST(VIcebergTableWriterTest, ResolvesNestedPartitionSource) {
    std::vector<iceberg::NestedField> children;
    children.emplace_back(true, 2, "part", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(true, 1, "payload",
                         std::make_unique<iceberg::StructType>(std::move(children)), std::nullopt);
    auto schema = std::make_shared<iceberg::Schema>(std::move(columns));
    const std::string spec_json = R"({"spec-id":1,"fields":[{"name":"part","transform":"identity",)"
                                  R"("source-id":2,"field-id":1000}]})";
    auto child_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto struct_type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {child_type}, Strings {"part"}));
    VExprContextSPtrs output_exprs {
            VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, struct_type, "payload"))};

    TIcebergTableSink iceberg_sink;
    TDataSink data_sink;
    data_sink.__set_iceberg_table_sink(iceberg_sink);
    VIcebergTableWriter writer(data_sink, output_exprs);
    writer._schema = schema;
    writer._partition_spec = iceberg::PartitionSpecParser::from_json(schema, spec_json);

    auto partition_columns = writer._to_iceberg_partition_columns();
    ASSERT_EQ(partition_columns.size(), 1);
    EXPECT_EQ(partition_columns[0].source_idx(), 0);
    EXPECT_EQ(partition_columns[0].child_indices(), std::vector<size_t>({0}));
    EXPECT_EQ(partition_columns[0].source_type(), TYPE_INT);

    auto child_data = ColumnInt32::create();
    child_data->insert_value(7);
    child_data->insert_value(8);
    auto child_nulls = ColumnUInt8::create(2, 0);
    auto child_column = ColumnNullable::create(std::move(child_data), std::move(child_nulls));
    Columns children_columns {std::move(child_column)};
    auto struct_column = ColumnStruct::create(std::move(children_columns));
    auto parent_nulls = ColumnUInt8::create(2, 0);
    parent_nulls->get_data()[1] = 1;
    auto parent_column = ColumnNullable::create(std::move(struct_column), std::move(parent_nulls));
    Block block;
    block.insert({std::move(parent_column), struct_type, "payload"});

    auto source = writer._nested_partition_source(block, partition_columns[0]);
    const auto* nullable_source = check_and_get_column<ColumnNullable>(source.column.get());
    ASSERT_NE(nullable_source, nullptr);
    ASSERT_EQ(nullable_source->size(), 2);
    EXPECT_EQ(nullable_source->get_null_map_data()[0], 0);
    EXPECT_EQ(nullable_source->get_null_map_data()[1], 1);
    const auto* source_data =
            check_and_get_column<ColumnInt32>(nullable_source->get_nested_column_ptr().get());
    ASSERT_NE(source_data, nullptr);
    EXPECT_EQ(source_data->get_data()[0], 7);
    EXPECT_EQ(source_data->get_data()[1], 8);

    // A static label must not override the nested leaf actually stored in the row.
    writer._t_sink.iceberg_table_sink.__set_static_partition_values({{"part", "9"}});
    EXPECT_THROW(writer._init_static_partition_values(), Exception);
}

} // namespace doris
