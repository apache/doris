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
#include <new>
#include <span>
#include <string_view>
#include <unordered_map>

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

enum class RouteFormatFailure { NONE, BAD_ALLOC, DORIS_MEM_ALLOC };

static constexpr char kRouteAllocationError[] = "injected Iceberg key allocation failure";

class CountingIdentity : public IdentityPartitionColumnTransform {
public:
    using IdentityPartitionColumnTransform::IdentityPartitionColumnTransform;
    std::string to_human_string(const DataTypePtr type, const std::any& value) const override {
        if (++formats == 2) {
            if (fault == RouteFormatFailure::BAD_ALLOC) {
                throw std::bad_alloc();
            }
            if (fault == RouteFormatFailure::DORIS_MEM_ALLOC) {
                throw Exception(ErrorCode::MEM_ALLOC_FAILED, kRouteAllocationError);
            }
        }
        return IdentityPartitionColumnTransform::to_human_string(type, value);
    }
    mutable size_t formats = 0;
    RouteFormatFailure fault = RouteFormatFailure::NONE;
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

using IntRouteWriters = std::unordered_map<Int32, std::shared_ptr<CountingRouteWriter>>;

static void check_failed_int_dispatch(const Status& status, RouteFormatFailure failure,
                                      size_t formats, const IntRouteWriters& writers,
                                      Int32 first_key) {
    ASSERT_EQ(ErrorCode::MEM_ALLOC_FAILED, status.code()) << status;
    if (failure == RouteFormatFailure::DORIS_MEM_ALLOC) {
        EXPECT_NE(std::string::npos, status.to_string().find(kRouteAllocationError));
    } else {
        EXPECT_NE(std::string::npos, status.to_string().find("Iceberg partition dispatch"));
    }
    EXPECT_EQ(2, formats);
    EXPECT_EQ(1, writers.at(first_key)->checks);
    for (const auto& [value, part] : writers) {
        EXPECT_TRUE(part->ids.empty()) << value;
    }
}

static void check_int_route_groups(const Status& status, size_t formats,
                                   const IntRouteWriters& writers,
                                   const std::unordered_map<Int32, std::vector<Int64>>& expected) {
    ASSERT_TRUE(status.ok()) << status;
    size_t expected_formats = 0;
    for (const auto& [value, rows] : expected) {
        EXPECT_EQ(rows, writers.at(value)->ids) << value;
        // Overflow fixtures fill all 128 slots with distinct keys in their first 128 rows.
        const size_t lookups = expected.size() <= 128 || rows.front() < 128 ? 1 : rows.size();
        EXPECT_EQ(lookups, writers.at(value)->checks) << value;
        expected_formats += lookups;
    }
    EXPECT_EQ(expected_formats, formats);
}

static void check_int_routes(const std::vector<Int32>& values,
                             RouteFormatFailure failure = RouteFormatFailure::NONE) {
    const iceberg::PartitionField field(2, 1000, "p", "identity");
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(sink, exprs);
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(false, 1, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    columns.emplace_back(false, 2, "p", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    writer._schema = std::make_shared<iceberg::Schema>(std::move(columns));
    auto type = std::make_shared<DataTypeInt32>();
    auto transform = std::make_unique<CountingIdentity>(type);
    auto* counter = transform.get();
    writer._iceberg_partition_columns.emplace_back(field, TYPE_INT, 1, std::vector<size_t> {},
                                                   std::move(transform));
    auto ids = ColumnInt32::create();
    auto keys = ColumnInt32::create();
    std::unordered_map<Int32, std::vector<Int64>> expected;
    IntRouteWriters writers;
    for (size_t i = 0; i < values.size(); ++i) {
        ids->insert_value(i);
        keys->insert_value(values[i]);
        expected[values[i]].push_back(i);
    }
    Block block({{std::move(ids), type, "id"}, {std::move(keys), type, "p"}});
    for (const auto& [value, rows] : expected) {
        auto key = writer._partition_to_writer_key(IcebergPartitionData({value}));
        auto part = std::make_shared<CountingRouteWriter>();
        ASSERT_TRUE(writer._partitions_to_writers.emplace(key, part).second);
        writers.emplace(value, part);
    }
    counter->formats = 0;
    counter->fault = failure;
    // Verify the writer returns a status without an exception wrapper.
    Status status;
    ASSERT_NO_THROW(status = writer._write_prepared_block(block));
    if (failure != RouteFormatFailure::NONE) {
        check_failed_int_dispatch(status, failure, counter->formats, writers, values.front());
        return;
    }
    check_int_route_groups(status, counter->formats, writers, expected);
}

TEST(VIcebergTableWriterTest, RouteCollidingIntKeysOncePerBlock) {
    // These keys share two roots. Alternate the final pair under the same root.
    constexpr std::array<Int32, 10> keys {0, 170, 422, 568, 577, 1221, 1256, 1282, 1337, 2203};
    std::vector<Int32> values(4096);
    for (size_t i = 0; i < values.size(); ++i) {
        values[i] = keys[i < 8 ? i : 8 + i % 2];
    }
    ASSERT_NO_FATAL_FAILURE(check_int_routes(values));
}

TEST(VIcebergTableWriterTest, RouteLateKeysAfterIndexFills) {
    // Revisit both ends of the index and two uncached keys after it fills.
    std::vector<Int32> values(4096);
    constexpr std::array<Int32, 4> tail {128, 0, 129, 127};
    for (size_t i = 0; i < values.size(); ++i) {
        values[i] = i < 128 ? static_cast<Int32>(i) : tail[i % tail.size()];
    }
    ASSERT_NO_FATAL_FAILURE(check_int_routes(values));
}

TEST(VIcebergTableWriterTest, KeepEarlyRoutesWhenWriterCountExceedsCapacity) {
    std::vector<Int32> values(1024);
    for (size_t i = 0; i < values.size(); ++i) {
        values[i] = i % 512;
    }
    ASSERT_NO_FATAL_FAILURE(check_int_routes(values));
}

TEST(VIcebergTableWriterTest, KeyAllocationFailureDoesNotFlushPendingRows) {
    ASSERT_NO_FATAL_FAILURE(check_int_routes({1, 1, 2}, RouteFormatFailure::BAD_ALLOC));
}

TEST(VIcebergTableWriterTest, DorisKeyAllocationFailureKeepsStatusBeforeFlush) {
    ASSERT_NO_FATAL_FAILURE(check_int_routes({1, 1, 2}, RouteFormatFailure::DORIS_MEM_ALLOC));
}

TEST(VIcebergTableWriterTest, ReadNullableConstantsAtNonzeroPositions) {
    const iceberg::PartitionField first(1, 1000, "p/", "identity");
    const iceberg::PartitionField second(2, 1001, "q", "identity");
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(sink, exprs);
    auto type = make_nullable(std::make_shared<DataTypeString>());
    writer._iceberg_partition_columns.emplace_back(
            first, TYPE_STRING, 0, std::vector<size_t> {},
            std::make_unique<IdentityPartitionColumnTransform>(type));
    writer._iceberg_partition_columns.emplace_back(
            second, TYPE_STRING, 1, std::vector<size_t> {},
            std::make_unique<IdentityPartitionColumnTransform>(type));
    const std::string bytes("a+ /=\0%", 7);
    Block transformed(
            {{type->create_column_const(5, Field::create_field<TYPE_STRING>(bytes)), type, "p/"},
             {type->create_column_const_with_default_value(5), type, "q"}});
    const auto data = writer._get_partition_data(&transformed, 4);
    const std::string path = "p%2F=a%2B+%2F%3D%00%25/q=null";
    EXPECT_EQ(path, writer._partition_to_path(data));
    EXPECT_EQ(path + std::string("\0"
                                 "10",
                                 3),
              writer._partition_to_writer_key(data));
    EXPECT_EQ(std::vector<std::string>({bytes, "null"}), writer._partition_values(data));
}

static void check_identity_route_groups(const std::string& spec,
                                        const std::vector<std::vector<Int64>>& groups) {
    SCOPED_TRACE(spec);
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
    const std::vector<std::string> p {"", "", "null", "a", "ab", "a", "same", "same"};
    const std::vector<std::string> q {"aaaaaaaa", "aaaaaaaaa", "aaaaaaaa", "bc",
                                      "c",        "b",         "001758",   "019943"};
    auto ids = ColumnInt32::create();
    auto longs = ColumnInt64::create();
    auto first = ColumnString::create();
    auto second = ColumnString::create();
    auto nulls = ColumnUInt8::create();
    for (int i = 0; i < 16; ++i) {
        ids->insert_value(i);
        longs->insert_value(i % 2 == 0 ? big : 0);
        first->insert_data(p[i % 8].data(), p[i % 8].size());
        second->insert_data(q[i % 8].data(), q[i % 8].size());
        nulls->insert_value(i % 8 == 0);
    }
    Block block({{std::move(ids), int_type, "id"},
                 {std::move(longs), long_type, "k"},
                 {ColumnNullable::create(std::move(first), std::move(nulls)), nullable_str, "p"},
                 {std::move(second), str_type, "q"}});

    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VIcebergTableWriter writer(sink, exprs);
    writer._schema = schema;
    writer._partition_spec = iceberg::PartitionSpecParser::from_json(schema, spec);
    Block keys;
    std::vector<CountingIdentity*> counters;
    for (const auto& field : writer._to_iceberg_partition_columns()) {
        keys.insert(block.get_by_position(field.source_idx()));
        auto transform = std::make_unique<CountingIdentity>(
                field.partition_column_transform().get_result_type());
        counters.push_back(transform.get());
        writer._iceberg_partition_columns.emplace_back(field.field(), field.source_type(),
                                                       field.source_idx(), field.child_indices(),
                                                       std::move(transform));
    }
    std::vector<std::shared_ptr<CountingRouteWriter>> writers;
    for (const auto& group : groups) {
        const auto key =
                writer._partition_to_writer_key(writer._get_partition_data(&keys, group.front()));
        writers.push_back(std::make_shared<CountingRouteWriter>());
        ASSERT_TRUE(writer._partitions_to_writers.emplace(key, writers.back()).second);
    }
    // Exclude key formatting used to seed the writers.
    for (auto* counter : counters) {
        counter->formats = 0;
    }
    ASSERT_TRUE(writer._write_prepared_block(block).ok());
    for (size_t i = 0; i < counters.size(); ++i) {
        EXPECT_EQ(groups.size(), counters[i]->formats) << "partition field " << i;
    }
    for (size_t i = 0; i < groups.size(); ++i) {
        EXPECT_EQ(groups[i], writers[i]->ids);
        EXPECT_EQ(1, writers[i]->checks);
    }
}

TEST(VIcebergTableWriterTest, ReuseBigintStringAndCompositeRoutes) {
    ASSERT_NO_FATAL_FAILURE(check_identity_route_groups(
            R"({"spec-id":0,"fields":[{"name":"k","transform":"identity","source-id":2,"field-id":1000}]})",
            {{0, 2, 4, 6, 8, 10, 12, 14}, {1, 3, 5, 7, 9, 11, 13, 15}}));
    ASSERT_NO_FATAL_FAILURE(check_identity_route_groups(
            R"({"spec-id":0,"fields":[{"name":"p","transform":"identity","source-id":3,"field-id":1000}]})",
            {{0, 8}, {1, 9}, {2, 10}, {3, 5, 11, 13}, {4, 12}, {6, 7, 14, 15}}));
    ASSERT_NO_FATAL_FAILURE(check_identity_route_groups(
            R"({"spec-id":0,"fields":[{"name":"q","transform":"identity","source-id":4,"field-id":1000}]})",
            {{0, 2, 8, 10}, {1, 9}, {3, 11}, {4, 12}, {5, 13}, {6, 14}, {7, 15}}));
    ASSERT_NO_FATAL_FAILURE(check_identity_route_groups(
            R"({"spec-id":0,"fields":[{"name":"p","transform":"identity","source-id":3,"field-id":1000},{"name":"q","transform":"identity","source-id":4,"field-id":1001}]})",
            {{0, 8}, {1, 9}, {2, 10}, {3, 11}, {4, 12}, {5, 13}, {6, 14}, {7, 15}}));
}

TEST(VIcebergTableWriterTest, CompareLaterRouteFieldsOnHashCollision) {
    auto type = std::make_shared<DataTypeString>();
    auto prefix = ColumnString::create();
    auto suffix = ColumnString::create();
    for (size_t i = 0; i <= 64; ++i) {
        prefix->insert_data("same", 4);
        auto value = std::to_string(i);
        suffix->insert_data(value.data(), value.size());
    }
    Block block({{std::move(prefix), type, "p"}, {std::move(suffix), type, "q"}});
    std::unordered_map<size_t, VIcebergTableWriter::PartitionRows> groups;
    VIcebergTableWriter::PartitionRouteIndex routes(block);
    // Force identical full hashes by attaching different representatives to row 0's
    // probe. Only the final field distinguishes them. Exhaustion must return a miss.
    size_t inserted = 0;
    for (size_t i = 1; i <= 64; ++i) {
        auto lookup = routes.find(0);
        ASSERT_EQ(nullptr, lookup.match);
        if (!lookup.vacant) {
            break;
        }
        routes.insert(lookup, groups.try_emplace(i, i).first->second);
        ++inserted;
    }
    ASSERT_GT(inserted, 1);
    auto miss = routes.find(0);
    EXPECT_EQ(nullptr, miss.match);
    ASSERT_EQ(nullptr, miss.vacant);
    // A canonical lookup can still create a writer when the probe has no free link.
    auto& uncached = groups.try_emplace(0, 0).first->second;
    routes.insert(miss, uncached);
    ASSERT_EQ(1, uncached.positions.size());
    EXPECT_EQ(0, uncached.positions[0]);
    EXPECT_EQ(nullptr, routes.find(0).match);
    // Even the deepest link must still compare its representative before bypassing.
    groups.at(inserted).positions[0] = 0;
    EXPECT_EQ(&groups.at(inserted), routes.find(0).match);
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
    Defer restore([&] {
        if (wait_gc) {
            memory.enable_wait_gc();
        } else {
            memory.disable_wait_gc();
        }
    });
    Status result;
    // Use the same exception boundary as the pipeline task scheduler.
    ASSIGN_STATUS_IF_CATCH_EXCEPTION(result = writer.write_prepared_block(block), result);
    if (peak) {
        *peak = probe.peak_consumption();
    }
    EXPECT_EQ(0, probe.consumption());
    return result;
}

TEST(VIcebergTableWriterTest, BucketTransformPreservesSchedulerMemoryLimitStatus) {
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(sink, exprs);
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(false, 1, "p", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    writer._schema = std::make_shared<iceberg::Schema>(std::move(columns));
    const iceberg::PartitionField field(1, 1000, "p_bucket", "bucket[16]");
    auto type = std::make_shared<DataTypeInt32>();
    writer._iceberg_partition_columns.emplace_back(
            field, TYPE_INT, 0, std::vector<size_t> {},
            std::make_unique<IntBucketPartitionColumnTransform>(type, 16));

    // Build the input first so the budget fails on the bucket output, before any writer opens.
    auto input = ColumnInt32::create();
    input->insert_many_defaults(128);
    Block block({{std::move(input), type, "p"}});
    const auto status = dispatch_with_budget(writer, block, 1);
    EXPECT_EQ(ErrorCode::MEM_LIMIT_EXCEEDED, status.code()) << status;
    EXPECT_NE(std::string::npos, status.to_string().find("PreCatch")) << status;
    EXPECT_TRUE(writer._partitions_to_writers.empty());
}

TEST(VIcebergTableWriterTest, TransformAllocationFailureWithoutSchedulerReturnsStatus) {
    class FailingTransform : public IdentityPartitionColumnTransform {
    public:
        using IdentityPartitionColumnTransform::IdentityPartitionColumnTransform;
        ColumnWithTypeAndName apply(const Block&, int) override {
            throw Exception(ErrorCode::MEM_ALLOC_FAILED, "injected transform allocation failure");
        }
    };
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(sink, exprs);
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(false, 1, "p", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    writer._schema = std::make_shared<iceberg::Schema>(std::move(columns));
    const iceberg::PartitionField field(1, 1000, "p", "identity");
    auto type = std::make_shared<DataTypeInt32>();
    writer._iceberg_partition_columns.emplace_back(field, TYPE_INT, 0, std::vector<size_t> {},
                                                   std::make_unique<FailingTransform>(type));
    auto input = ColumnInt32::create();
    input->insert_value(1);
    Block block({{std::move(input), type, "p"}});

    // The asynchronous MERGE worker calls this entry point without a scheduler catch.
    ASSERT_EQ(0, enable_thread_catch_bad_alloc);
    Status status;
    ASSERT_NO_THROW(status = writer.write_prepared_block(block));
    EXPECT_EQ(ErrorCode::MEM_ALLOC_FAILED, status.code()) << status;
    EXPECT_NE(std::string::npos, status.to_string().find("injected transform allocation failure"));
    EXPECT_TRUE(writer._partitions_to_writers.empty());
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
    // Guard the payload of the standard writer map independently of tracked allocations.
    static_assert(sizeof(VIcebergTableWriter::PartitionRows) == sizeof(IColumn::Permutation));
    const auto previous = config::mem_tracker_consume_min_size_bytes;
    Defer restore([&] { config::mem_tracker_consume_min_size_bytes = previous; });
    config::mem_tracker_consume_min_size_bytes = 1 << 20;
    ASSERT_NO_FATAL_FAILURE(check_route_growth(true));
    ASSERT_NO_FATAL_FAILURE(check_route_growth(false));
}

enum class ExtraRouteField { NONE, STATIC };

static void check_repeated_partition_routes(int width, std::span<const Int32> keys,
                                            ExtraRouteField extra = ExtraRouteField::NONE,
                                            int varying_field = -1) {
    if (varying_field == -1) {
        varying_field = width - 1;
    }
    std::unordered_map<Int32, std::vector<Int64>> groups;
    auto type = std::make_shared<DataTypeInt32>();
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VExprContextSPtrs exprs;
    std::vector<iceberg::PartitionField> fields;
    fields.reserve(width + 1);
    VIcebergTableWriter writer(sink, exprs);
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(false, 1, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    auto ids = ColumnInt32::create();
    for (size_t i = 0; i < keys.size(); ++i) {
        ids->insert_value(i);
        groups[keys[i]].push_back(i);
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
            data->insert_value(i == varying_field ? key : 0);
        }
        block.insert({data->get_ptr(), type, name});
        transformed.insert({std::move(data), type, name});
    }
    if (extra == ExtraRouteField::STATIC) {
        columns.emplace_back(false, width + 2, "fixed", std::make_unique<iceberg::IntegerType>(),
                             std::nullopt);
        fields.emplace_back(width + 2, 1000 + width, "fixed", "identity");
        writer._iceberg_partition_columns.emplace_back(
                fields.back(), TYPE_INT, width + 1, std::vector<size_t> {},
                std::make_unique<IdentityPartitionColumnTransform>(type));
        // Only the static partition transform should make this input constant.
        block.insert({ColumnInt32::create(keys.size(), 0), type, "fixed"});
        transformed.insert(
                {type->create_column_const_with_default_value(keys.size()), type, "fixed"});
    }
    writer._schema = std::make_shared<iceberg::Schema>(std::move(columns));
    if (extra == ExtraRouteField::STATIC) {
        writer._partition_spec = std::make_unique<iceberg::PartitionSpec>(writer._schema, 0, fields,
                                                                          fields.back().field_id());
        writer._t_sink.iceberg_table_sink.__set_static_partition_values({{"fixed", "0"}});
        writer._init_static_partition_values();
    }

    std::unordered_map<Int32, std::shared_ptr<CountingRouteWriter>> writers;
    for (const auto& [value, rows] : groups) {
        const auto key = writer._partition_to_writer_key(
                writer._get_partition_data(&transformed, rows.front()));
        auto part = std::make_shared<CountingRouteWriter>();
        ASSERT_TRUE(writer._partitions_to_writers.emplace(key, part).second);
        writers.emplace(value, part);
    }
    ASSERT_TRUE(writer._write_prepared_block(block).ok());
    for (const auto& [value, rows] : groups) {
        EXPECT_EQ(rows, writers.at(value)->ids) << value;
        EXPECT_EQ(1, writers.at(value)->checks) << value;
    }
}

TEST(VIcebergTableWriterTest, HashAndCompareNonFinalFieldsBeyondInlineStorage) {
    // A single full-hash collision chain fits only 57 groups. Ignoring field 17
    // in the hash would require a second canonical lookup for the remaining keys.
    std::vector<Int32> keys;
    for (Int32 i = 0; i < 64; ++i) {
        keys.push_back(i);
    }
    for (Int32 i = 63; i >= 0; --i) {
        keys.push_back(i);
    }
    ASSERT_NO_FATAL_FAILURE(check_repeated_partition_routes(18, keys, ExtraRouteField::NONE, 16));
}

TEST(VIcebergTableWriterTest, CompareNonFinalFieldBeyondInlineStorageOnHashCollision) {
    Block block;
    auto type = std::make_shared<DataTypeInt32>();
    for (int i = 0; i < 18; ++i) {
        auto values = ColumnInt32::create();
        values->insert_value(0);
        values->insert_value(i == 16 ? 1 : 0);
        values->insert_value(0);
        block.insert({std::move(values), type, fmt::format("p{}", i)});
    }

    VIcebergTableWriter::PartitionRows different(1);
    VIcebergTableWriter::PartitionRows same(0);
    VIcebergTableWriter::PartitionRouteIndex routes(block);
    // Give row 1 the full hash of row 0. Only field 17 distinguishes them.
    routes.insert(routes.find(0), different);
    auto miss = routes.find(0);
    ASSERT_EQ(nullptr, miss.match);
    routes.insert(miss, same);
    EXPECT_EQ(&same, routes.find(2).match);
}

TEST(VIcebergTableWriterTest, ReuseRoutesAcrossKeyWidths) {
    const std::array<Int32, 18> keys {0,    0,    170,  422,  568,  577,  1221, 1256, 1282,
                                      1337, 1612, 1337, 1612, 2203, 2203, 1337, 1337, 0};
    for (int width : {1, 8, 9, 16, 17, 32}) {
        SCOPED_TRACE(width);
        ASSERT_NO_FATAL_FAILURE(check_repeated_partition_routes(width, keys));
    }
}

TEST(VIcebergTableWriterTest, ReuseCollidingTupleRoutes) {
    // Vary only the last field and revisit tuples that share a root.
    const std::array<Int32, 18> keys {19,  19,  21,  110, 142, 148, 199, 239, 264,
                                      320, 439, 320, 439, 469, 469, 320, 320, 19};
    ASSERT_NO_FATAL_FAILURE(check_repeated_partition_routes(8, keys));
}

TEST(VIcebergTableWriterTest, IgnoreStaticFieldBeyondInlineFields) {
    const std::array<Int32, 18> keys {0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 8, 9, 10, 10, 8, 8, 0};
    ASSERT_NO_FATAL_FAILURE(check_repeated_partition_routes(16, keys, ExtraRouteField::STATIC));
}

template <PrimitiveType T, typename IcebergType>
static void check_signed_zero_routes() {
    using Value = ColumnVector<T>::value_type;
    const iceberg::PartitionField field(2, 1000, "p", "identity");
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(sink, exprs);
    std::vector<iceberg::NestedField> columns;
    columns.emplace_back(false, 1, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    columns.emplace_back(false, 2, "p", std::make_unique<IcebergType>(), std::nullopt);
    writer._schema = std::make_shared<iceberg::Schema>(std::move(columns));
    auto type = std::make_shared<DataTypeNumber<T>>();
    writer._iceberg_partition_columns.emplace_back(
            field, T, 1, std::vector<size_t> {},
            std::make_unique<IdentityPartitionColumnTransform>(type));
    const auto positive_key = writer._partition_to_writer_key(IcebergPartitionData({Value(0.0)}));
    const auto negative_key = writer._partition_to_writer_key(IcebergPartitionData({Value(-0.0)}));
    ASSERT_NE(positive_key, negative_key);
    auto positive = std::make_shared<CountingRouteWriter>();
    auto negative = std::make_shared<CountingRouteWriter>();
    writer._partitions_to_writers.emplace(positive_key, positive);
    writer._partitions_to_writers.emplace(negative_key, negative);
    auto ids = ColumnInt32::create();
    auto values = ColumnVector<T>::create();
    for (Value value : {Value(0.0), Value(-0.0), Value(0.0), Value(-0.0)}) {
        ids->insert_value(static_cast<Int32>(ids->size()));
        values->insert_value(value);
    }
    Block block({{std::move(ids), std::make_shared<DataTypeInt32>(), "id"},
                 {std::move(values), type, "p"}});
    ASSERT_TRUE(writer._write_prepared_block(block).ok());
    EXPECT_EQ((std::vector<Int64> {0, 2}), positive->ids);
    EXPECT_EQ((std::vector<Int64> {1, 3}), negative->ids);
    EXPECT_EQ(1, positive->checks);
    EXPECT_EQ(1, negative->checks);
}

TEST(VIcebergTableWriterTest, SignedZerosUseDistinctIdentityWriters) {
    ASSERT_NO_FATAL_FAILURE((check_signed_zero_routes<TYPE_FLOAT, iceberg::FloatType>()));
    ASSERT_NO_FATAL_FAILURE((check_signed_zero_routes<TYPE_DOUBLE, iceberg::DoubleType>()));
}

static void check_pending_writer_alias(bool use_nan) {
    // Force distinct bytes to share a path even on platforms with exact float formatting.
    class SamePathTransform : public IdentityPartitionColumnTransform {
    public:
        using IdentityPartitionColumnTransform::IdentityPartitionColumnTransform;
        std::string to_human_string(const DataTypePtr, const std::any&) const override {
            return "same";
        }
    };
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

    const iceberg::PartitionField field(2, 1000, "p", "identity");
    if (!use_nan) {
        writer._iceberg_partition_columns.clear();
        writer._iceberg_partition_columns.emplace_back(
                field, TYPE_DOUBLE, 1, std::vector<size_t> {},
                std::make_unique<SamePathTransform>(double_type));
    }
    // Even if the header exceeds the target, a miss cannot roll a pending writer.
    class PendingWriter : public CountingRouteWriter {
    public:
        size_t written_len() const override { return checks++ == 0 ? 0 : 4; }
    };
    writer._target_file_size_bytes = 1;
    auto pending = std::make_shared<PendingWriter>();
    const auto first = use_nan ? std::bit_cast<Float64>(0x7ff8000000000001ULL) : 1.0;
    const auto second = use_nan ? std::bit_cast<Float64>(0x7ff8000000000002ULL) : 2.0;
    writer._partitions_to_writers[writer._partition_to_writer_key(IcebergPartitionData({first}))] =
            pending;
    auto ids = ColumnInt32::create();
    auto values = ColumnFloat64::create();
    for (auto value : {first, second, first}) {
        ids->insert_value(static_cast<Int32>(ids->size()));
        values->insert_value(value);
    }
    Block block({{std::move(ids), int_type, "id"}, {std::move(values), double_type, "p"}});
    ASSERT_TRUE(writer._write_prepared_block(block).ok());
    EXPECT_EQ((std::vector<Int64> {0, 1, 2}), pending->ids);
    EXPECT_EQ(use_nan ? 1 : 2, pending->checks);
    EXPECT_EQ(1, writer._partitions_to_writers.size());
}

TEST(VIcebergTableWriterTest, DifferentNaNEncodingsKeepOnePendingWriter) {
    ASSERT_NO_FATAL_FAILURE(check_pending_writer_alias(true));
}

TEST(VIcebergTableWriterTest, CanonicalAliasDoesNotRelinkPendingWriter) {
    ASSERT_NO_FATAL_FAILURE(check_pending_writer_alias(false));
}

TEST(VIcebergTableWriterTest, CanonicalAliasesLeaveRoomForLaterRoutes) {
    class AliasingIdentity : public IdentityPartitionColumnTransform {
    public:
        using IdentityPartitionColumnTransform::IdentityPartitionColumnTransform;
        std::string to_human_string(const DataTypePtr, const std::any& value) const override {
            return std::any_cast<Float64>(value) < 0 ? "later" : "same";
        }
    };
    const iceberg::PartitionField field(2, 1000, "p", "identity");
    TDataSink sink;
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    VExprContextSPtrs exprs;
    VIcebergTableWriter writer(sink, exprs);
    std::vector<iceberg::NestedField> fields;
    fields.emplace_back(false, 1, "id", std::make_unique<iceberg::IntegerType>(), std::nullopt);
    fields.emplace_back(false, 2, "p", std::make_unique<iceberg::DoubleType>(), std::nullopt);
    writer._schema = std::make_shared<iceberg::Schema>(std::move(fields));
    auto type = std::make_shared<DataTypeFloat64>();
    writer._iceberg_partition_columns.emplace_back(field, TYPE_DOUBLE, 1, std::vector<size_t> {},
                                                   std::make_unique<AliasingIdentity>(type));
    auto first = std::make_shared<CountingRouteWriter>();
    auto later = std::make_shared<CountingRouteWriter>();
    writer._partitions_to_writers[writer._partition_to_writer_key(IcebergPartitionData({0.0}))] =
            first;
    writer._partitions_to_writers[writer._partition_to_writer_key(IcebergPartitionData({-1.0}))] =
            later;
    ASSERT_EQ(2, writer._partitions_to_writers.size());

    // Caching every encoding of the first writer would fill the 128-slot index.
    auto ids = ColumnInt32::create();
    auto values = ColumnFloat64::create();
    std::vector<Int64> expected;
    for (Int32 i = 0; i < 128; ++i) {
        ids->insert_value(i);
        values->insert_value(i);
        expected.push_back(i);
    }
    for (Int32 i : {128, 129}) {
        ids->insert_value(i);
        values->insert_value(-1.0);
    }
    Block block({{std::move(ids), std::make_shared<DataTypeInt32>(), "id"},
                 {std::move(values), type, "p"}});
    ASSERT_TRUE(writer._write_prepared_block(block).ok());
    EXPECT_EQ(expected, first->ids);
    EXPECT_EQ((std::vector<Int64> {128, 129}), later->ids);
    EXPECT_EQ(1, later->checks);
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
