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

#include "format/transformer/vorc_transformer.h"

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <orc/OrcFile.hh>
#include <thread>

#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_uuid.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/value/uuid_value.h"
#include "format/table/iceberg/schema_parser.h"
#include "format_v2/orc/orc_file_input_stream.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/slice.h"
#include "util/timezone_utils.h"
#include "util/uid_util.h"

namespace doris {

class VOrcTransformerTest : public testing::Test {
protected:
    void SetUp() override {
        // Writers use the startup timezone cache; each test must work without another suite initializing it.
        TimezoneUtils::load_timezones_to_cache();
        _file_path = "./vorc_transformer_" + UniqueId::gen_uid().to_string() + ".orc";
        _fs = io::global_local_filesystem();
    }

    void TearDown() override { static_cast<void>(_fs->delete_file(_file_path)); }

    std::string _file_path;
    std::shared_ptr<io::FileSystem> _fs;
};

TEST_F(VOrcTransformerTest, ZlibWorkspaceRespectsQueryMemoryLimit) {
    auto type = std::make_shared<DataTypeInt32>();
    auto expressions = MockSlotRef::create_mock_contexts(DataTypes {type});
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "orc-zlib-limit", 7 * 1024 * 1024);
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    VOrcTransformer writer(&state, file_writer.get(), expressions, "", {"field"}, false,
                           TFileCompressType::ZLIB);

    // The limit admits the ORC buffers, but not the extra workspaces for the zlib streams.
    const auto status = writer.open();
    EXPECT_EQ(status.code(), ErrorCode::MEM_LIMIT_EXCEEDED) << status;
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST_F(VOrcTransformerTest, ZlibWriterReturnsMemoryToTheOpeningTracker) {
    auto type = std::make_shared<DataTypeInt32>();
    auto expressions = MockSlotRef::create_mock_contexts(DataTypes {type});
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    auto opening_tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "orc-zlib-opening");
    auto cleanup_tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "orc-zlib-cleanup");
    auto writer = std::make_unique<VOrcTransformer>(&state, file_writer.get(), expressions, "",
                                                    std::vector<std::string> {"field"}, false,
                                                    TFileCompressType::ZLIB);
    {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(opening_tracker);
        const auto status = writer->open();
        ASSERT_TRUE(status.ok()) << status;
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        EXPECT_GT(opening_tracker->consumption(), 7 * 1024 * 1024);
    }

    // Cancellation can drop the writer without closing it on the opening thread.
    std::thread cleanup([&] {
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(cleanup_tracker);
        writer.reset();
    });
    cleanup.join();
    EXPECT_EQ(opening_tracker->consumption(), 0);
    EXPECT_EQ(cleanup_tracker->consumption(), 0);
}

TEST_F(VOrcTransformerTest, ZlibWorkspaceConsumesExistingQueryReservation) {
    auto type = std::make_shared<DataTypeInt32>();
    auto expressions = MockSlotRef::create_mock_contexts(DataTypes {type});
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "orc-zlib-reserved");
    SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
    auto& manager = *thread_context()->thread_mem_tracker_mgr;
    constexpr int64_t reservation = 16 * 1024 * 1024;
    ASSERT_TRUE(manager.try_reserve(reservation).ok());
    {
        VOrcTransformer writer(&state, file_writer.get(), expressions, "", {"field"}, false,
                               TFileCompressType::ZLIB);
        const auto status = writer.open();
        ASSERT_TRUE(status.ok()) << status;
        manager.flush_untracked_mem();
        // The workspace consumes the reservation without charging the query a second time.
        EXPECT_EQ(tracker->consumption(), reservation);
        EXPECT_LT(manager.reserved_mem(), reservation - 7 * 1024 * 1024);
    }
    manager.shrink_reserved();
    manager.flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST_F(VOrcTransformerTest, RejectsLossyPreEpochFractions) {
    for (const auto& type : DataTypes {std::make_shared<DataTypeDateTimeV2>(6),
                                       std::make_shared<DataTypeTimeStampTz>(6)}) {
        for (int microsecond : {0, 1, 999, 1000, 999999}) {
            auto column = type->create_column();
            DateV2Value<DateTimeV2ValueType> value;
            value.unchecked_set_time(1969, 12, 31, 23, 59, 59, microsecond);
            auto packed = value.to_date_int_val();
            column->insert_data(reinterpret_cast<const char*>(&packed), sizeof(packed));
            orc::TimestampVectorBatch batch(1, *orc::getDefaultPool());
            batch.notNull[0] = 1;
            Arena arena;
            auto status = type->get_serde()->write_column_to_orc("UTC", *column, nullptr, &batch, 0,
                                                                 1, arena, {});
            // ORC-645 makes this fractional interval alias positive timestamps on disk.
            EXPECT_EQ(microsecond < 1000, status.ok()) << microsecond << " " << status.to_string();
            batch.notNull[0] = 0;
            EXPECT_TRUE(
                    type->get_serde()
                            ->write_column_to_orc("UTC", *column, nullptr, &batch, 0, 1, arena, {})
                            .ok());
        }
    }
}

TEST_F(VOrcTransformerTest, NanosecondBoundsUseUtcWallClockCarrier) {
    auto type = std::make_shared<DataTypeTimeStampNs>();
    auto exprs = MockSlotRef::create_mock_contexts(DataTypes {type});
    const std::string json =
            R"({"type":"struct","fields":[{"id":1,"name":"ts","required":true,"type":"timestamp_ns"}]})";
    auto schema = iceberg::SchemaParser::from_json(json);
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("Asia/Shanghai");
    VOrcTransformer writer(&state, file_writer.get(), exprs, "", {"ts"}, false,
                           TFileCompressType::PLAIN, schema.get(), _fs);
    ASSERT_TRUE(writer.open().ok());
    const std::vector<int64_t> nanos = {
            std::numeric_limits<int64_t>::min(), -1000000001, 0, 1, 123456789,
            std::numeric_limits<int64_t>::max()};
    auto column = type->create_column();
    for (auto value : nanos) {
        column->insert(Field::create_field<TYPE_TIMESTAMP_NS>(TimeStampNsValue(value)));
    }
    const auto write_status = writer.write(Block({{std::move(column), type, "ts"}}));
    ASSERT_TRUE(write_status.ok()) << write_status;
    ASSERT_TRUE(writer.close().ok());
    TIcebergColumnStats stats;
    ASSERT_TRUE(writer.collect_file_statistics_after_close(&stats).ok());
    EXPECT_FALSE(stats.lower_bounds.contains(1));
    EXPECT_FALSE(stats.upper_bounds.contains(1));
    auto reader = orc::createReader(orc::readLocalFile(_file_path), orc::ReaderOptions());
    EXPECT_TRUE(orc_serde_utils::has_nanosecond_timestamp(reader->getType()));
    orc::RowReaderOptions options;
    options.setTimezoneName("GMT");
    auto rows = reader->createRowReader(options);
    auto batch = rows->createRowBatch(nanos.size());
    ASSERT_TRUE(rows->next(*batch));
    const auto& values = assert_cast<const orc::TimestampVectorBatch&>(
            *assert_cast<const orc::StructVectorBatch&>(*batch).fields[0]);
    ASSERT_EQ(nanos.size(), batch->numElements);
    for (size_t row = 0; row < nanos.size(); ++row) {
        const __int128 actual =
                static_cast<__int128>(values.data[row]) * 1000000000 + values.nanoseconds[row];
        EXPECT_EQ(static_cast<__int128>(nanos[row]), actual);
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): assertions cover the timezone/type matrix.
TEST_F(VOrcTransformerTest, TimestampBoundsRetainMicroseconds) {
    TimezoneUtils::load_timezones_to_cache();
    // UTC aliases must share ORC's UTC encoding, including names without a zoneinfo file.
    for (const std::string timezone :
         {"UTC", "Etc/UTC", "UTC+0", "+00:00", "Asia/Shanghai", "America/New_York"}) {
        SCOPED_TRACE(timezone);
        for (const auto& type : DataTypes {std::make_shared<DataTypeDateTimeV2>(6),
                                           std::make_shared<DataTypeTimeStampTz>(6)}) {
            SCOPED_TRACE(type->get_name());
            std::string schema_json =
                    R"({"type":"struct","fields":[{"id":1,"name":"event_time","required":true,"type":")";
            schema_json +=
                    type->get_primitive_type() == TYPE_TIMESTAMPTZ ? "timestamptz" : "timestamp";
            schema_json += R"("}]})";
            auto schema = iceberg::SchemaParser::from_json(schema_json);
            auto exprs = MockSlotRef::create_mock_contexts(DataTypes {type});
            io::FileWriterPtr file_writer;
            ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
            RuntimeState state;
            state.set_timezone(timezone);
            VOrcTransformer transformer(&state, file_writer.get(), exprs, "", {"event_time"}, false,
                                        TFileCompressType::PLAIN, schema.get(), _fs);
            ASSERT_TRUE(transformer.open().ok());
            auto column = type->create_column();
            for (const auto& fields : std::vector<std::array<int, 7>> {
                         {1969, 12, 31, 23, 59, 58, 999999}, {2021, 11, 7, 6, 30, 0, 123456}}) {
                DateV2Value<DateTimeV2ValueType> value;
                value.unchecked_set_time(fields[0], fields[1], fields[2], fields[3], fields[4],
                                         fields[5], fields[6]);
                auto packed = value.to_date_int_val();
                column->insert_data(reinterpret_cast<const char*>(&packed), sizeof(packed));
            }
            ASSERT_TRUE(transformer.write(Block({{std::move(column), type, "event_time"}})).ok());
            ASSERT_TRUE(transformer.close().ok());
            TIcebergColumnStats stats;
            ASSERT_TRUE(transformer.collect_file_statistics_after_close(&stats).ok());
            ASSERT_EQ(sizeof(int64_t), stats.lower_bounds.at(1).size());
            ASSERT_EQ(sizeof(int64_t), stats.upper_bounds.at(1).size());
            int64_t lower;
            int64_t upper;
            memcpy(&lower, stats.lower_bounds.at(1).data(), sizeof(lower));
            memcpy(&upper, stats.upper_bounds.at(1).data(), sizeof(upper));
            EXPECT_EQ(-1000001, lower);
            EXPECT_EQ(1636266600123456, upper);
        }
    }
}

TEST_F(VOrcTransformerTest, CollectsBoundsForTopLevelFieldAfterStruct) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"a"});
    auto string_type = std::make_shared<DataTypeString>();
    VExprContextSPtrs output_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {struct_type, string_type});

    const std::string schema_json = R"({
        "type": "struct",
        "fields": [
            {
                "id": 1,
                "name": "s",
                "required": true,
                "type": {
                    "type": "struct",
                    "fields": [
                        {"id": 2, "name": "a", "required": true, "type": "int"}
                    ]
                }
            },
            {"id": 3, "name": "b", "required": true, "type": "string"}
        ]
    })";
    std::unique_ptr<iceberg::Schema> schema = iceberg::SchemaParser::from_json(schema_json);

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    VOrcTransformer transformer(&state, file_writer.get(), output_exprs, "", {"s", "b"}, false,
                                TFileCompressType::PLAIN, schema.get(), _fs);
    ASSERT_TRUE(transformer.open().ok());

    auto nested_column = ColumnInt32::create();
    nested_column->insert_value(-1);
    Columns struct_columns;
    struct_columns.emplace_back(std::move(nested_column));
    auto struct_column = ColumnStruct::create(std::move(struct_columns));
    auto string_column = ColumnString::create();
    string_column->insert_data("hello", 5);

    Block block;
    block.insert(ColumnWithTypeAndName(std::move(struct_column), struct_type, "s"));
    block.insert(ColumnWithTypeAndName(std::move(string_column), string_type, "b"));
    ASSERT_TRUE(transformer.write(block).ok());
    ASSERT_TRUE(transformer.close().ok());

    TIcebergColumnStats stats;
    ASSERT_TRUE(transformer.collect_file_statistics_after_close(&stats).ok());
    ASSERT_TRUE(stats.__isset.lower_bounds);
    ASSERT_TRUE(stats.__isset.upper_bounds);
    ASSERT_EQ(1, stats.lower_bounds.count(3));
    ASSERT_EQ(1, stats.upper_bounds.count(3));
    EXPECT_EQ("hello", stats.lower_bounds.at(3));
    EXPECT_EQ("hello", stats.upper_bounds.at(3));
}

TEST_F(VOrcTransformerTest, DecimalBoundsUseMinimalTwosComplement) {
    struct TestCase {
        const char* value;
        int32_t footer_scale;
        int32_t column_scale;
        std::string expected;
    };
    const std::vector<TestCase> cases = {
            {"-99999999999999999999999999999999999999", 0, 0,
             std::string("\xb4\xc4\xb3\x57\xa5\x79\x3b\x85\xf6\x75\xdd\xc0\x00\x00\x00\x01", 16)},
            {"-18446744073709551616", 0, 0, std::string("\xff\x00\x00\x00\x00\x00\x00\x00\x00", 9)},
            {"-9223372036854775808", 0, 0, std::string("\x80\x00\x00\x00\x00\x00\x00\x00", 8)},
            {"-32769", 0, 0, std::string("\xff\x7f\xff", 3)},
            {"-32768", 0, 0, std::string("\x80\x00", 2)},
            {"-256", 0, 0, std::string("\xff\x00", 2)},
            {"-255", 0, 0, std::string("\xff\x01", 2)},
            {"-129", 0, 0, std::string("\xff\x7f", 2)},
            {"-128", 0, 0, std::string("\x80", 1)},
            {"-100", 0, 0, std::string("\x9c", 1)},
            {"-1", 0, 0, std::string("\xff", 1)},
            {"0", 0, 0, std::string("\x00", 1)},
            {"1", 0, 0, std::string("\x01", 1)},
            {"127", 0, 0, std::string("\x7f", 1)},
            {"128", 0, 0, std::string("\x00\x80", 2)},
            {"255", 0, 0, std::string("\x00\xff", 2)},
            {"256", 0, 0, std::string("\x01\x00", 2)},
            {"9223372036854775807", 0, 0, std::string("\x7f\xff\xff\xff\xff\xff\xff\xff", 8)},
            {"18446744073709551616", 0, 0, std::string("\x01\x00\x00\x00\x00\x00\x00\x00\x00", 9)},
            {"99999999999999999999999999999999999999", 0, 0,
             std::string("\x4b\x3b\x4c\xa8\x5a\x86\xc4\x7a\x09\x8a\x22\x3f\xff\xff\xff\xff", 16)},
            {"-1", 0, 1, std::string("\xf6", 1)},
            {"-1", 0, 2, std::string("\x9c", 1)},
            {"-10", 1, 2, std::string("\x9c", 1)},
            {"1", 0, 2, std::string("\x64", 1)},
            {"128", 0, 2, std::string("\x32\x00", 2)},
            {"0", 0, 38, std::string("\x00", 1)},
            {"-1", 1, 38,
             std::string("\xf8\x7a\x11\xef\x2a\x25\xb9\x26\xff\x0b\xc9\x60\x00\x00\x00\x00", 16)},
            {"1", 38, 38, std::string("\x01", 1)},
            {"-1", 38, 38, std::string("\xff", 1)},
    };
    for (const auto& test : cases) {
        SCOPED_TRACE(test.value);
        SCOPED_TRACE(test.footer_scale);
        SCOPED_TRACE(test.column_scale);
        const orc::Decimal decimal(orc::Int128(test.value), test.footer_scale);
        EXPECT_EQ(test.expected, VOrcTransformer::_decimal_to_bytes(decimal, test.column_scale));
    }
}

TEST_F(VOrcTransformerTest, CollectsDecimalBoundsAtColumnScale) {
    struct TestCase {
        int precision;
        int scale;
        std::vector<std::string> values;
        std::string lower;
        std::string upper;
    };
    const std::vector<TestCase> cases = {
            {1, 0, {"-9", "9"}, std::string("\xf7", 1), std::string("\x09", 1)},
            {9, 0, {"-100", "-1"}, std::string("\x9c", 1), std::string("\xff", 1)},
            {9, 0, {"-100", "128"}, std::string("\x9c", 1), std::string("\x00\x80", 2)},
            {9, 2, {"-100.00", "-1.00"}, std::string("\xd8\xf0", 2), std::string("\x9c", 1)},
            {18, 2, {"-100.00", "1.28"}, std::string("\xd8\xf0", 2), std::string("\x00\x80", 2)},
            {18, 2, {"1.00", "128.00"}, std::string("\x64", 1), std::string("\x32\x00", 2)},
            {38,
             0,
             {"-99999999999999999999999999999999999999", "99999999999999999999999999999999999999"},
             std::string("\xb4\xc4\xb3\x57\xa5\x79\x3b\x85\xf6\x75\xdd\xc0\x00\x00\x00\x01", 16),
             std::string("\x4b\x3b\x4c\xa8\x5a\x86\xc4\x7a\x09\x8a\x22\x3f\xff\xff\xff\xff", 16)},
            {38,
             38,
             {"-0.10000000000000000000000000000000000000",
              "0.00000000000000000000000000000000000001"},
             std::string("\xf8\x7a\x11\xef\x2a\x25\xb9\x26\xff\x0b\xc9\x60\x00\x00\x00\x00", 16),
             std::string("\x01", 1)},
            {38,
             38,
             {"0.00000000000000000000000000000000000000"},
             std::string("\x00", 1),
             std::string("\x00", 1)},
    };
    for (const auto& test : cases) {
        for (bool nullable : {false, true}) {
            SCOPED_TRACE(test.precision);
            SCOPED_TRACE(test.scale);
            SCOPED_TRACE(nullable);
            auto decimal_type = create_decimal(test.precision, test.scale, false);
            auto type = nullable ? make_nullable(decimal_type) : decimal_type;
            auto column = type->create_column();
            auto serde = type->get_serde();
            DataTypeSerDe::FormatOptions options;
            for (const auto& value : test.values) {
                Slice slice(value);
                ASSERT_TRUE(serde->deserialize_one_cell_from_json(*column, slice, options).ok());
            }
            // A null beside the extrema must not change either decimal bound.
            if (nullable) {
                column->insert_default();
            }
            auto exprs = MockSlotRef::create_mock_contexts(DataTypes {type});
            const auto json = fmt::format(
                    R"json({{"type":"struct","fields":[{{"id":1,"name":"d","required":false,"type":"decimal({},{})"}}]}})json",
                    test.precision, test.scale);
            auto schema = iceberg::SchemaParser::from_json(json);
            io::FileWriterPtr file_writer;
            ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
            RuntimeState state;
            VOrcTransformer transformer(&state, file_writer.get(), exprs, "", {"d"}, false,
                                        TFileCompressType::PLAIN, schema.get(), _fs);
            ASSERT_TRUE(transformer.open().ok());
            ASSERT_TRUE(transformer.write(Block({{std::move(column), type, "d"}})).ok());
            ASSERT_TRUE(transformer.close().ok());
            TIcebergColumnStats stats;
            ASSERT_TRUE(transformer.collect_file_statistics_after_close(&stats).ok());
            ASSERT_TRUE(stats.lower_bounds.contains(1));
            ASSERT_TRUE(stats.upper_bounds.contains(1));
            EXPECT_EQ(test.lower, stats.lower_bounds.at(1));
            EXPECT_EQ(test.upper, stats.upper_bounds.at(1));
        }
    }
}

TEST_F(VOrcTransformerTest, AllNullDecimalsHaveNoBounds) {
    auto type = make_nullable(create_decimal(38, 2, false));
    auto column = type->create_column();
    column->insert_default();
    column->insert_default();
    auto exprs = MockSlotRef::create_mock_contexts(DataTypes {type});
    const std::string json =
            R"json({"type":"struct","fields":[{"id":1,"name":"d","required":false,"type":"decimal(38,2)"}]})json";
    auto schema = iceberg::SchemaParser::from_json(json);
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    VOrcTransformer transformer(&state, file_writer.get(), exprs, "", {"d"}, false,
                                TFileCompressType::PLAIN, schema.get(), _fs);
    ASSERT_TRUE(transformer.open().ok());
    ASSERT_TRUE(transformer.write(Block({{std::move(column), type, "d"}})).ok());
    ASSERT_TRUE(transformer.close().ok());
    TIcebergColumnStats stats;
    ASSERT_TRUE(transformer.collect_file_statistics_after_close(&stats).ok());
    EXPECT_FALSE(stats.lower_bounds.contains(1));
    EXPECT_FALSE(stats.upper_bounds.contains(1));
    EXPECT_EQ(2, stats.null_value_counts.at(1));
}

TEST_F(VOrcTransformerTest, IcebergBinaryTypesOverrideLegacyStringCarrier) {
    const std::string schema_json = R"({
        "type": "struct",
        "fields": [
            {"id": 1, "name": "uuid_col", "required": false, "type": "uuid"},
            {"id": 2, "name": "fixed_col", "required": false, "type": "fixed[4]"},
            {"id": 3, "name": "binary_col", "required": false, "type": "binary"}
        ]
    })";
    std::unique_ptr<iceberg::Schema> schema = iceberg::SchemaParser::from_json(schema_json);
    const auto& fields = schema->root_struct().fields();

    RuntimeState state;
    VExprContextSPtrs output_exprs;
    VOrcTransformer transformer(&state, nullptr, output_exprs, "", {}, false,
                                TFileCompressType::PLAIN, schema.get(), _fs);
    auto string_type = std::make_shared<DataTypeString>();

    auto uuid_type = transformer._build_orc_type(string_type, fields.data());
    EXPECT_EQ(orc::BINARY, uuid_type->getKind());
    EXPECT_EQ("UUID", uuid_type->getAttributeValue("iceberg.binary-type"));

    auto fixed_type = transformer._build_orc_type(string_type, fields.data() + 1);
    EXPECT_EQ(orc::BINARY, fixed_type->getKind());
    EXPECT_EQ("FIXED", fixed_type->getAttributeValue("iceberg.binary-type"));
    EXPECT_EQ("4", fixed_type->getAttributeValue("iceberg.length"));

    auto binary_type = transformer._build_orc_type(string_type, fields.data() + 2);
    EXPECT_EQ(orc::BINARY, binary_type->getKind());
    EXPECT_EQ("BINARY", binary_type->getAttributeValue("iceberg.binary-type"));
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions expand to branches.
TEST_F(VOrcTransformerTest, NativeUuidBinaryFileRoundTrip) {
    for (const std::string& schema_text : {"", "struct<u:binary,a:array<binary>,text:string>"}) {
        auto uuid_type = make_nullable(std::make_shared<DataTypeUUID>());
        auto array_type = std::make_shared<DataTypeArray>(uuid_type);
        auto string_type = std::make_shared<DataTypeString>();
        DataTypes types {uuid_type, array_type, string_type};
        auto expressions = MockSlotRef::create_mock_contexts(types);
        Block block;
        const std::vector<std::string> inputs {
                "00112233-4455-6677-8899-aabbccddeeff",
                R"(["ffffffff-ffff-ffff-ffff-ffffffffffff",null,"00000000-0000-0000-0000-000000000000"])",
                "00112233-4455-6677-8899-aabbccddeeff"};
        for (size_t index = 0; index < types.size(); ++index) {
            auto column = types[index]->create_column();
            Slice input(inputs[index]);
            ASSERT_TRUE(types[index]
                                ->get_serde()
                                ->deserialize_one_cell_from_json(*column, input, {})
                                .ok());
            column->insert_default();
            block.insert({std::move(column), types[index], std::to_string(index)});
        }
        io::FileWriterPtr file_writer;
        ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
        RuntimeState state;
        state.set_timezone("UTC");
        VOrcTransformer transformer(&state, file_writer.get(), expressions, schema_text,
                                    {"u", "a", "text"}, false, TFileCompressType::PLAIN, nullptr,
                                    _fs);
        ASSERT_TRUE(transformer.open().ok());
        ASSERT_TRUE(transformer.write(block).ok());
        ASSERT_TRUE(transformer.close().ok());
        auto reader = orc::createReader(orc::readLocalFile(_file_path), orc::ReaderOptions());
        const auto& schema = reader->getType();
        EXPECT_EQ(schema.getSubtype(0)->getKind(), orc::BINARY);
        EXPECT_EQ(schema.getSubtype(0)->getAttributeValue("doris.logical_type"), "uuid");
        EXPECT_EQ(schema.getSubtype(1)->getSubtype(0)->getKind(), orc::BINARY);
        EXPECT_EQ(schema.getSubtype(1)->getSubtype(0)->getAttributeValue("doris.logical_type"),
                  "uuid");
        EXPECT_EQ(schema.getSubtype(2)->getKind(), orc::STRING);
        auto row_reader = reader->createRowReader();
        auto batch = row_reader->createRowBatch(10);
        ASSERT_TRUE(row_reader->next(*batch));
        const auto& root = assert_cast<const orc::StructVectorBatch&>(*batch);
        const auto& uuid_batch = assert_cast<const orc::StringVectorBatch&>(*root.fields[0]);
        EXPECT_EQ(uuid_batch.length[0], 16);
        const std::array<uint8_t, 16> expected {0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
                                                0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff};
        EXPECT_EQ(std::memcmp(uuid_batch.data[0], expected.data(), expected.size()), 0);
        for (size_t index = 0; index < types.size(); ++index) {
            OrcDecodedColumnView view;
            view.file_type = schema.getSubtype(index);
            view.selected_type = view.file_type;
            view.batch = root.fields[index];
            view.rows = batch->numElements;
            auto restored = types[index]->create_column();
            ASSERT_TRUE(types[index]->get_serde()->read_column_from_orc(*restored, view).ok());
            ASSERT_EQ(restored->size(), block.rows());
            for (size_t row = 0; row < block.rows(); ++row) {
                EXPECT_EQ((*restored)[row], (*block.get_by_position(index).column)[row]);
            }
        }
    }
}

TEST_F(VOrcTransformerTest, PreservesQuotedOrcNamesInFileSchema) {
    auto int_type = std::make_shared<DataTypeInt32>();
    auto nested = std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"x>y"});
    auto element = std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"unit:price"});
    auto value = std::make_shared<DataTypeStruct>(DataTypes {int_type}, Strings {"order:total"});
    auto array_type = std::make_shared<DataTypeArray>(element);
    auto map_type = std::make_shared<DataTypeMap>(std::make_shared<DataTypeString>(), value);
    auto expressions = MockSlotRef::create_mock_contexts(
            DataTypes {int_type, nested, array_type, map_type, int_type});
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    VOrcTransformer transformer(
            &state, file_writer.get(), expressions,
            "struct<`x<y`:int,s:struct<`x>y`:int>,a:array<struct<`unit:price`:int>>,"
            "m:map<string,struct<`order:total`:int>>,`item``id`:int>",
            {"x<y", "s", "a", "m", "item`id"}, false, TFileCompressType::PLAIN, nullptr, _fs);
    ASSERT_TRUE(transformer.open().ok());
    ASSERT_TRUE(transformer.close().ok());
    auto reader = orc::createReader(orc::readLocalFile(_file_path), orc::ReaderOptions());
    const auto& schema = reader->getType();
    EXPECT_EQ(schema.getFieldName(0), "x<y");
    EXPECT_EQ(schema.getFieldName(1), "s");
    EXPECT_EQ(schema.getSubtype(1)->getFieldName(0), "x>y");
    // Distinct names catch both a skipped container and a shift in the remaining field names.
    EXPECT_EQ(schema.getSubtype(2)->getSubtype(0)->getFieldName(0), "unit:price");
    EXPECT_EQ(schema.getSubtype(3)->getSubtype(1)->getFieldName(0), "order:total");
    EXPECT_EQ(schema.getFieldName(4), "item`id");
}

TEST_F(VOrcTransformerTest, RejectsTextSchemaForNativeUuid) {
    auto array_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeUUID>()));
    auto expressions = MockSlotRef::create_mock_contexts(DataTypes {array_type});
    RuntimeState state;
    state.set_timezone("UTC");
    VOrcTransformer transformer(&state, nullptr, expressions, "struct<a:array<string>>", {"a"},
                                false, TFileCompressType::PLAIN, nullptr, _fs);
    const auto status = transformer.open();
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("ORC UUID requires BINARY"), std::string::npos);
}

TEST_F(VOrcTransformerTest, ConvertsNestedLegacyUuidAndValidatesFixedBeforeOrcWrite) {
    const std::string schema_json = R"({
        "type": "struct",
        "fields": [
            {
                "id": 1,
                "name": "payload",
                "required": true,
                "type": {
                    "type": "struct",
                    "fields": [
                        {"id": 2, "name": "uuid_col", "required": true, "type": "uuid"},
                        {"id": 3, "name": "fixed_col", "required": true, "type": "fixed[4]"}
                    ]
                }
            }
        ]
    })";
    std::unique_ptr<iceberg::Schema> schema = iceberg::SchemaParser::from_json(schema_json);
    auto string_type = std::make_shared<DataTypeString>();
    auto struct_type = std::make_shared<DataTypeStruct>(DataTypes {string_type, string_type},
                                                        Strings {"uuid_col", "fixed_col"});
    VExprContextSPtrs output_exprs = MockSlotRef::create_mock_contexts(DataTypes {struct_type});

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    VOrcTransformer transformer(&state, file_writer.get(), output_exprs, "", {"payload"}, false,
                                TFileCompressType::PLAIN, schema.get(), _fs);
    ASSERT_TRUE(transformer.open().ok());

    auto uuid_column = ColumnString::create();
    uuid_column->insert_data("00112233-4455-6677-8899-aabbccddeeff", 36);
    auto fixed_column = ColumnString::create();
    fixed_column->insert_data("ABCD", 4);
    Columns children;
    children.emplace_back(std::move(uuid_column));
    children.emplace_back(std::move(fixed_column));
    Block block;
    block.insert({ColumnStruct::create(std::move(children)), struct_type, "payload"});

    ASSERT_TRUE(transformer.write(block).ok());
    ASSERT_TRUE(transformer.close().ok());

    io::FileReaderSPtr file_reader;
    ASSERT_TRUE(_fs->open_file(_file_path, &file_reader).ok());
    auto input_stream = std::make_unique<format::orc::OrcFileInputStream>(
            _file_path, file_reader, nullptr, nullptr, format::orc::OrcFileInputStreamOptions {});
    auto reader = orc::createReader(std::move(input_stream), orc::ReaderOptions());
    auto row_reader = reader->createRowReader();
    auto row_batch = row_reader->createRowBatch(1);
    ASSERT_TRUE(row_reader->next(*row_batch));
    const auto& root = assert_cast<const orc::StructVectorBatch&>(*row_batch);
    const auto& payload = assert_cast<const orc::StructVectorBatch&>(*root.fields[0]);
    const auto& uuid_batch = assert_cast<const orc::StringVectorBatch&>(*payload.fields[0]);
    const auto& fixed_batch = assert_cast<const orc::StringVectorBatch&>(*payload.fields[1]);
    const std::array<uint8_t, 16> expected_uuid = {0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
                                                   0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff};
    EXPECT_EQ(uuid_batch.length[0], expected_uuid.size());
    EXPECT_EQ(0, std::memcmp(uuid_batch.data[0], expected_uuid.data(), expected_uuid.size()));
    EXPECT_EQ(fixed_batch.length[0], 4);
    EXPECT_EQ(std::string_view(fixed_batch.data[0], fixed_batch.length[0]), "ABCD");
}

TEST_F(VOrcTransformerTest, PreservesVarbinaryUuidCarrierBeforeOrcWrite) {
    const std::string schema_json = R"({
        "type": "struct",
        "fields": [
            {"id": 1, "name": "uuid_col", "required": true, "type": "uuid"}
        ]
    })";
    std::unique_ptr<iceberg::Schema> schema = iceberg::SchemaParser::from_json(schema_json);
    auto varbinary_type = std::make_shared<DataTypeVarbinary>();
    VExprContextSPtrs output_exprs = MockSlotRef::create_mock_contexts(DataTypes {varbinary_type});

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    VOrcTransformer transformer(&state, file_writer.get(), output_exprs, "", {"uuid_col"}, false,
                                TFileCompressType::PLAIN, schema.get(), _fs);
    ASSERT_TRUE(transformer.open().ok());

    const std::array<uint8_t, 16> expected_uuid = {0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
                                                   0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff};
    auto uuid_column = ColumnVarbinary::create();
    uuid_column->insert_data(reinterpret_cast<const char*>(expected_uuid.data()),
                             expected_uuid.size());
    Block block;
    block.insert({std::move(uuid_column), varbinary_type, "uuid_col"});
    ASSERT_TRUE(transformer.write(block).ok());
    ASSERT_TRUE(transformer.close().ok());

    io::FileReaderSPtr file_reader;
    ASSERT_TRUE(_fs->open_file(_file_path, &file_reader).ok());
    auto input_stream = std::make_unique<format::orc::OrcFileInputStream>(
            _file_path, file_reader, nullptr, nullptr, format::orc::OrcFileInputStreamOptions {});
    auto reader = orc::createReader(std::move(input_stream), orc::ReaderOptions());
    auto row_reader = reader->createRowReader();
    auto row_batch = row_reader->createRowBatch(1);
    ASSERT_TRUE(row_reader->next(*row_batch));
    const auto& root = assert_cast<const orc::StructVectorBatch&>(*row_batch);
    const auto& uuid_batch = assert_cast<const orc::StringVectorBatch&>(*root.fields[0]);
    EXPECT_EQ(uuid_batch.length[0], expected_uuid.size());
    EXPECT_EQ(0, std::memcmp(uuid_batch.data[0], expected_uuid.data(), expected_uuid.size()));
}

TEST_F(VOrcTransformerTest, PreservesNativeUuidCarrierBeforeIcebergOrcWrite) {
    const std::string schema_json = R"({
        "type": "struct",
        "fields": [
            {"id": 1, "name": "uuid_col", "required": true, "type": "uuid"}
        ]
    })";
    std::unique_ptr<iceberg::Schema> schema = iceberg::SchemaParser::from_json(schema_json);
    auto uuid_type = std::make_shared<DataTypeUUID>();
    VExprContextSPtrs output_exprs = MockSlotRef::create_mock_contexts(DataTypes {uuid_type});

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    VOrcTransformer transformer(&state, file_writer.get(), output_exprs, "", {"uuid_col"}, false,
                                TFileCompressType::PLAIN, schema.get(), _fs);
    ASSERT_TRUE(transformer.open().ok());

    const std::array<uint8_t, 16> expected_uuid = {0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
                                                   0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff};
    auto uuid_column = ColumnUUID::create();
    uuid_column->get_data().push_back(UUIDValue::from_big_endian(expected_uuid.data()));
    Block block;
    block.insert({std::move(uuid_column), uuid_type, "uuid_col"});
    ASSERT_TRUE(transformer.write(block).ok());
    ASSERT_TRUE(transformer.close().ok());

    io::FileReaderSPtr file_reader;
    ASSERT_TRUE(_fs->open_file(_file_path, &file_reader).ok());
    auto input_stream = std::make_unique<format::orc::OrcFileInputStream>(
            _file_path, file_reader, nullptr, nullptr, format::orc::OrcFileInputStreamOptions {});
    auto reader = orc::createReader(std::move(input_stream), orc::ReaderOptions());
    auto row_reader = reader->createRowReader();
    auto row_batch = row_reader->createRowBatch(1);
    ASSERT_TRUE(row_reader->next(*row_batch));
    const auto& root = assert_cast<const orc::StructVectorBatch&>(*row_batch);
    const auto& uuid_batch = assert_cast<const orc::StringVectorBatch&>(*root.fields[0]);
    EXPECT_EQ(uuid_batch.length[0], expected_uuid.size());
    EXPECT_EQ(0, std::memcmp(uuid_batch.data[0], expected_uuid.data(), expected_uuid.size()));
}

TEST_F(VOrcTransformerTest, RejectsInvalidLegacyUuidAndFixedValues) {
    const std::string schema_json = R"({
        "type": "struct",
        "fields": [
            {"id": 1, "name": "uuid_col", "required": true, "type": "uuid"},
            {"id": 2, "name": "fixed_col", "required": true, "type": "fixed[4]"}
        ]
    })";
    std::unique_ptr<iceberg::Schema> schema = iceberg::SchemaParser::from_json(schema_json);
    auto string_type = std::make_shared<DataTypeString>();
    RuntimeState state;
    VExprContextSPtrs output_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {string_type, string_type});

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    VOrcTransformer transformer(&state, file_writer.get(), output_exprs, "",
                                {"uuid_col", "fixed_col"}, false, TFileCompressType::PLAIN,
                                schema.get(), _fs);
    ASSERT_TRUE(transformer.open().ok());
    auto uuid_column = ColumnString::create();
    uuid_column->insert_data("not-a-uuid", 10);
    auto fixed_column = ColumnString::create();
    fixed_column->insert_data("ABC", 3);
    Block block;
    block.insert({std::move(uuid_column), string_type, "uuid_col"});
    block.insert({std::move(fixed_column), string_type, "fixed_col"});

    const auto invalid_uuid = transformer.write(block);
    ASSERT_FALSE(invalid_uuid.ok());
    EXPECT_NE(invalid_uuid.to_string().find("Invalid UUID string length"), std::string::npos);

    auto valid_uuid_column = ColumnString::create();
    valid_uuid_column->insert_data("00112233-4455-6677-8899-aabbccddeeff", 36);
    block.replace_by_position(0, std::move(valid_uuid_column));
    const auto invalid_fixed = transformer.write(block);
    ASSERT_FALSE(invalid_fixed.ok());
    EXPECT_NE(invalid_fixed.to_string().find("FIXED[4]"), std::string::npos);
    ASSERT_TRUE(transformer.close().ok());
}

TEST_F(VOrcTransformerTest, SkipsInvalidBinaryChildrenHiddenByNullableCollections) {
    const std::string schema_json = R"({
        "type": "struct",
        "fields": [
            {
                "id": 1,
                "name": "uuid_array",
                "required": false,
                "type": {
                    "type": "list",
                    "element-id": 2,
                    "element-required": true,
                    "element": "uuid"
                }
            },
            {
                "id": 3,
                "name": "binary_map",
                "required": false,
                "type": {
                    "type": "map",
                    "key-id": 4,
                    "key": "uuid",
                    "value-id": 5,
                    "value-required": true,
                    "value": "fixed[4]"
                }
            }
        ]
    })";
    std::unique_ptr<iceberg::Schema> schema = iceberg::SchemaParser::from_json(schema_json);
    auto string_type = std::make_shared<DataTypeString>();
    auto array_type = std::make_shared<DataTypeArray>(string_type);
    auto map_type = std::make_shared<DataTypeMap>(string_type, string_type);
    auto nullable_array_type = make_nullable(array_type);
    auto nullable_map_type = make_nullable(map_type);
    VExprContextSPtrs output_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {nullable_array_type, nullable_map_type});

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    VOrcTransformer transformer(&state, file_writer.get(), output_exprs, "",
                                {"uuid_array", "binary_map"}, false, TFileCompressType::PLAIN,
                                schema.get(), _fs);
    ASSERT_TRUE(transformer.open().ok());

    auto array_elements = ColumnString::create();
    array_elements->insert_data("invalid-hidden-uuid", 19);
    array_elements->insert_data("00112233-4455-6677-8899-aabbccddeeff", 36);
    auto array_element_nulls = ColumnUInt8::create();
    array_element_nulls->insert_value(0);
    array_element_nulls->insert_value(0);
    auto array_offsets = ColumnArray::ColumnOffsets::create();
    array_offsets->get_data().push_back(1);
    array_offsets->get_data().push_back(2);
    auto array_nulls = ColumnUInt8::create();
    array_nulls->insert_value(1);
    array_nulls->insert_value(0);
    auto nullable_array = ColumnNullable::create(
            ColumnArray::create(ColumnNullable::create(std::move(array_elements),
                                                       std::move(array_element_nulls)),
                                std::move(array_offsets)),
            std::move(array_nulls));

    auto map_keys = ColumnString::create();
    map_keys->insert_data("invalid-hidden-uuid", 19);
    map_keys->insert_data("00112233-4455-6677-8899-aabbccddeeff", 36);
    auto map_values = ColumnString::create();
    map_values->insert_data("BAD", 3);
    map_values->insert_data("ABCD", 4);
    auto map_offsets = ColumnArray::ColumnOffsets::create();
    map_offsets->get_data().push_back(1);
    map_offsets->get_data().push_back(2);
    auto map_nulls = ColumnUInt8::create();
    map_nulls->insert_value(1);
    map_nulls->insert_value(0);
    auto nullable_map = ColumnNullable::create(
            ColumnMap::create(std::move(map_keys), std::move(map_values), std::move(map_offsets)),
            std::move(map_nulls));

    Block block;
    block.insert({std::move(nullable_array), nullable_array_type, "uuid_array"});
    block.insert({std::move(nullable_map), nullable_map_type, "binary_map"});
    ASSERT_TRUE(transformer.write(block).ok());

    auto make_visible_block = [&](const std::string& array_uuid, const std::string& map_uuid,
                                  const std::string& map_fixed) {
        auto visible_array_elements = ColumnString::create();
        visible_array_elements->insert_data(array_uuid.data(), array_uuid.size());
        auto visible_array_offsets = ColumnArray::ColumnOffsets::create();
        visible_array_offsets->get_data().push_back(1);
        auto visible_array = ColumnNullable::create(
                ColumnArray::create(ColumnNullable::create(std::move(visible_array_elements),
                                                           ColumnUInt8::create(1, 0)),
                                    std::move(visible_array_offsets)),
                ColumnUInt8::create(1, 0));

        auto visible_map_keys = ColumnString::create();
        visible_map_keys->insert_data(map_uuid.data(), map_uuid.size());
        auto visible_map_values = ColumnString::create();
        visible_map_values->insert_data(map_fixed.data(), map_fixed.size());
        auto visible_map_offsets = ColumnArray::ColumnOffsets::create();
        visible_map_offsets->get_data().push_back(1);
        auto visible_map = ColumnNullable::create(
                ColumnMap::create(std::move(visible_map_keys), std::move(visible_map_values),
                                  std::move(visible_map_offsets)),
                ColumnUInt8::create(1, 0));

        Block visible_block;
        visible_block.insert({std::move(visible_array), nullable_array_type, "uuid_array"});
        visible_block.insert({std::move(visible_map), nullable_map_type, "binary_map"});
        return visible_block;
    };

    const std::string valid_uuid = "00112233-4455-6677-8899-aabbccddeeff";
    Block invalid_uuid_block = make_visible_block("invalid-visible-uuid", valid_uuid, "ABCD");
    Status invalid_uuid = transformer.write(invalid_uuid_block);
    ASSERT_FALSE(invalid_uuid.ok());
    EXPECT_NE(invalid_uuid.to_string().find("Invalid UUID string length"), std::string::npos);

    Block invalid_fixed_block = make_visible_block(valid_uuid, valid_uuid, "BAD");
    Status invalid_fixed = transformer.write(invalid_fixed_block);
    ASSERT_FALSE(invalid_fixed.ok());
    EXPECT_NE(invalid_fixed.to_string().find("FIXED[4]"), std::string::npos);
    ASSERT_TRUE(transformer.close().ok());

    io::FileReaderSPtr file_reader;
    ASSERT_TRUE(_fs->open_file(_file_path, &file_reader).ok());
    auto input_stream = std::make_unique<format::orc::OrcFileInputStream>(
            _file_path, file_reader, nullptr, nullptr, format::orc::OrcFileInputStreamOptions {});
    auto reader = orc::createReader(std::move(input_stream), orc::ReaderOptions());
    auto row_reader = reader->createRowReader();
    auto row_batch = row_reader->createRowBatch(2);
    ASSERT_TRUE(row_reader->next(*row_batch));
    const auto& root = assert_cast<const orc::StructVectorBatch&>(*row_batch);
    ASSERT_EQ(root.numElements, 2);
    const auto& array_batch = assert_cast<const orc::ListVectorBatch&>(*root.fields[0]);
    const auto& array_values = assert_cast<const orc::StringVectorBatch&>(*array_batch.elements);
    const auto& map_batch = assert_cast<const orc::MapVectorBatch&>(*root.fields[1]);
    const auto& map_keys_batch = assert_cast<const orc::StringVectorBatch&>(*map_batch.keys);
    const auto& map_values_batch = assert_cast<const orc::StringVectorBatch&>(*map_batch.elements);
    ASSERT_TRUE(array_batch.hasNulls);
    EXPECT_FALSE(array_batch.notNull[0]);
    EXPECT_TRUE(array_batch.notNull[1]);
    EXPECT_EQ(array_batch.offsets[0], 0);
    EXPECT_EQ(array_batch.offsets[1], 0);
    EXPECT_EQ(array_batch.offsets[2], 1);
    ASSERT_TRUE(map_batch.hasNulls);
    EXPECT_FALSE(map_batch.notNull[0]);
    EXPECT_TRUE(map_batch.notNull[1]);
    EXPECT_EQ(map_batch.offsets[0], 0);
    EXPECT_EQ(map_batch.offsets[1], 0);
    EXPECT_EQ(map_batch.offsets[2], 1);

    const std::array<uint8_t, 16> expected_uuid = {0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
                                                   0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff};
    ASSERT_EQ(array_values.length[0], expected_uuid.size());
    EXPECT_EQ(0, std::memcmp(array_values.data[0], expected_uuid.data(), expected_uuid.size()));
    ASSERT_EQ(map_keys_batch.length[0], expected_uuid.size());
    EXPECT_EQ(0, std::memcmp(map_keys_batch.data[0], expected_uuid.data(), expected_uuid.size()));
    EXPECT_EQ(std::string_view(map_values_batch.data[0], map_values_batch.length[0]), "ABCD");
}

TEST_F(VOrcTransformerTest, DetectsOnlyFieldsThatNeedIcebergBinaryNormalization) {
    const std::string schema_json = R"({
        "type": "struct",
        "fields": [
            {"id": 1, "name": "plain", "required": false, "type": "string"},
            {"id": 2, "name": "binary", "required": false, "type": "binary"},
            {
                "id": 3,
                "name": "plain_struct",
                "required": false,
                "type": {"type": "struct", "fields": [
                    {"id": 4, "name": "value", "required": false, "type": "long"}
                ]}
            },
            {
                "id": 5,
                "name": "uuid_array",
                "required": false,
                "type": {"type": "list", "element-id": 6,
                         "element-required": false, "element": "uuid"}
            },
            {"id": 7, "name": "fixed", "required": false, "type": "fixed[4]"}
        ]
    })";
    std::unique_ptr<iceberg::Schema> schema = iceberg::SchemaParser::from_json(schema_json);
    const auto& fields = schema->columns();

    EXPECT_FALSE(iceberg_type_requires_binary_normalization(*fields[0].field_type()));
    EXPECT_FALSE(iceberg_type_requires_binary_normalization(*fields[1].field_type()));
    EXPECT_FALSE(iceberg_type_requires_binary_normalization(*fields[2].field_type()));
    EXPECT_TRUE(iceberg_type_requires_binary_normalization(*fields[3].field_type()));
    EXPECT_TRUE(iceberg_type_requires_binary_normalization(*fields[4].field_type()));
}

TEST(OrcSerdeUtilsTest, CopiesOnlyBorrowedStringData) {
    Arena arena;
    char* arena_owned = arena.alloc(5);
    std::memcpy(arena_owned, "owned", 5);
    std::string borrowed = "borrowed";

    orc::StringVectorBatch batch(2, *orc::getDefaultPool());
    batch.numElements = 2;
    batch.data[0] = arena_owned;
    batch.length[0] = 5;
    batch.data[1] = borrowed.data();
    batch.length[1] = borrowed.size();
    const size_t used_before_copy = arena.used_size();

    orc_serde_utils::copy_orc_string_data_to_arena(&batch, arena);

    EXPECT_EQ(arena_owned, batch.data[0]);
    EXPECT_NE(borrowed.data(), batch.data[1]);
    EXPECT_EQ("borrowed", std::string(batch.data[1], batch.length[1]));
    EXPECT_EQ(used_before_copy + borrowed.size(), arena.used_size());
}

TEST(OrcSerdeUtilsTest, PreservesEmptyStringAsPresentValue) {
    Arena arena;
    orc::StringVectorBatch batch(1, *orc::getDefaultPool());
    batch.numElements = 1;
    batch.data[0] = const_cast<char*>("");
    batch.length[0] = 0;

    orc_serde_utils::copy_orc_string_data_to_arena(&batch, arena);

    EXPECT_NE(batch.data[0], nullptr);
    EXPECT_EQ(batch.length[0], 0);
}

TEST(OrcSerdeUtilsTest, IgnoresBorrowedPayloadForNullString) {
    Arena arena;
    std::string hidden_payload(1UL << 20, 'x');

    orc::StringVectorBatch batch(2, *orc::getDefaultPool());
    batch.numElements = 2;
    batch.hasNulls = true;
    batch.notNull[0] = 0;
    batch.data[0] = hidden_payload.data();
    batch.length[0] = hidden_payload.size();
    batch.notNull[1] = 1;
    batch.data[1] = const_cast<char*>("");
    batch.length[1] = 0;
    const size_t used_before_copy = arena.used_size();

    orc_serde_utils::copy_orc_string_data_to_arena(&batch, arena);

    EXPECT_EQ(used_before_copy, arena.used_size());
    EXPECT_EQ(nullptr, batch.data[0]);
    EXPECT_EQ(0, batch.length[0]);
    EXPECT_NE(nullptr, batch.data[1]);
}

TEST(OrcSerdeUtilsTest, AppliesSelectedRowsWhenBuildingNullMap) {
    const std::vector<size_t> selected_rows {3, 1};
    EXPECT_EQ(2, orc_serde_utils::orc_decode_row_count(4, &selected_rows));
    EXPECT_EQ(3, orc_serde_utils::orc_source_row_at(0, &selected_rows));
    EXPECT_EQ(1, orc_serde_utils::orc_source_row_at(1, &selected_rows));

    orc::LongVectorBatch batch(4, *orc::getDefaultPool());
    batch.numElements = 4;
    batch.hasNulls = true;
    batch.notNull[0] = 1;
    batch.notNull[1] = 0;
    batch.notNull[2] = 1;
    batch.notNull[3] = 1;

    NullMap null_map;
    orc_serde_utils::fill_orc_decoded_null_map(batch, 4, &selected_rows, &null_map);
    ASSERT_EQ(2, null_map.size());
    EXPECT_EQ(0, null_map[0]);
    EXPECT_EQ(1, null_map[1]);
}

TEST_F(VOrcTransformerTest, PreservesNullableArrayStructChildPositions) {
    const auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {int_type, string_type}, Strings {"i_info", "s_info"}));
    const auto array_type = make_nullable(std::make_shared<DataTypeArray>(struct_type));
    VExprContextSPtrs output_exprs = MockSlotRef::create_mock_contexts(DataTypes {array_type});

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    VOrcTransformer transformer(&state, file_writer.get(), output_exprs, "", {"ss_info"}, false,
                                TFileCompressType::PLAIN, nullptr, _fs);
    ASSERT_TRUE(transformer.open().ok());

    auto ints = ColumnInt32::create();
    ints->get_data().assign({1, 2, 3, 4, 0, 0, 5, 6, 0, 0, 0, 0, 0, 8, 9, 10});
    auto strings = ColumnString::create();
    for (const auto& value : std::vector<std::string> {
                 "doris1", "nereids1", "doris-nereids-1", "doris-nereids-4", "", "",
                 "doris-nereids-5", "doris7", "", "", "", "", "", "doris8", "doris9", "doris10"}) {
        strings->insert_data(value.data(), value.size());
    }
    MutableColumns struct_children;
    struct_children.push_back(ColumnNullable::create(std::move(ints), ColumnUInt8::create(16, 0)));
    struct_children.push_back(
            ColumnNullable::create(std::move(strings), ColumnUInt8::create(16, 0)));
    auto element_null_map = ColumnUInt8::create();
    element_null_map->get_data().assign({0, 0, 0, 0, 1, 1, 0, 0, 1, 1, 1, 1, 1, 0, 0, 0});
    auto elements = ColumnNullable::create(ColumnStruct::create(std::move(struct_children)),
                                           std::move(element_null_map));
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().assign({3, 4, 4, 7, 10, 13, 13, 14, 16});
    auto array_null_map = ColumnUInt8::create();
    array_null_map->get_data().assign({0, 0, 0, 0, 0, 0, 1, 0, 0});
    auto array =
            ColumnNullable::create(ColumnArray::create(std::move(elements), std::move(offsets)),
                                   std::move(array_null_map));

    Block block;
    block.insert(ColumnWithTypeAndName(std::move(array), array_type, "ss_info"));
    ASSERT_TRUE(transformer.write(block).ok());
    ASSERT_TRUE(transformer.close().ok());

    ::orc::ReaderOptions reader_options;
    auto reader = ::orc::createReader(
            ::orc::readLocalFile(_file_path, reader_options.getReaderMetrics()), reader_options);
    auto row_reader = reader->createRowReader();
    auto batch = row_reader->createRowBatch(9);
    ASSERT_TRUE(row_reader->next(*batch));
    const auto& root = dynamic_cast<const ::orc::StructVectorBatch&>(*batch);
    const auto& list = dynamic_cast<const ::orc::ListVectorBatch&>(*root.fields[0]);
    const auto& element_struct = dynamic_cast<const ::orc::StructVectorBatch&>(*list.elements);
    const auto& element_ints =
            dynamic_cast<const ::orc::LongVectorBatch&>(*element_struct.fields[0]);
    const auto& element_strings =
            dynamic_cast<const ::orc::StringVectorBatch&>(*element_struct.fields[1]);
    ASSERT_EQ(element_struct.numElements, 16);
    EXPECT_FALSE(element_struct.notNull[4]);
    EXPECT_FALSE(element_struct.notNull[5]);
    EXPECT_TRUE(element_struct.notNull[6]);
    EXPECT_EQ(element_ints.data[6], 5);
    EXPECT_EQ(std::string(element_strings.data[6], element_strings.length[6]), "doris-nereids-5");
    EXPECT_EQ(element_ints.data[7], 6);
    EXPECT_EQ(element_ints.data[13], 8);
    EXPECT_EQ(element_ints.data[14], 9);
    EXPECT_EQ(element_ints.data[15], 10);
}

TEST_F(VOrcTransformerTest, CompactsCollectionsMaskedByNullableStruct) {
    const auto int_type = make_nullable(std::make_shared<DataTypeInt32>());
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    const auto array_type = std::make_shared<DataTypeArray>(int_type);
    const auto map_type = std::make_shared<DataTypeMap>(string_type, string_type);
    const auto struct_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {array_type, map_type}, Strings {"items", "properties"}));
    VExprContextSPtrs output_exprs = MockSlotRef::create_mock_contexts(DataTypes {struct_type});

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    VOrcTransformer transformer(&state, file_writer.get(), output_exprs, "", {"payload"}, false,
                                TFileCompressType::PLAIN, nullptr, _fs);
    ASSERT_TRUE(transformer.open().ok());

    auto array_values = ColumnInt32::create();
    array_values->get_data().assign({10, 11, 20});
    auto array_elements =
            ColumnNullable::create(std::move(array_values), ColumnUInt8::create(3, 0));
    auto array_offsets = ColumnArray::ColumnOffsets::create();
    array_offsets->get_data().assign({2, 3});
    auto array_column = ColumnArray::create(std::move(array_elements), std::move(array_offsets));

    auto map_keys = ColumnString::create();
    map_keys->insert_data("hidden-key-1", 12);
    map_keys->insert_data("hidden-key-2", 12);
    map_keys->insert_default();
    map_keys->insert_data("z", 1);
    auto map_values = ColumnString::create();
    map_values->insert_data("hidden-value-1", 14);
    map_values->insert_data("hidden-value-2", 14);
    map_values->insert_default();
    map_values->insert_data("z", 1);
    auto map_offsets = ColumnArray::ColumnOffsets::create();
    map_offsets->get_data().assign({2, 4});
    auto map_column = ColumnMap::create(
            ColumnNullable::create(std::move(map_keys), ColumnUInt8::create(4, 0)),
            ColumnNullable::create(std::move(map_values), ColumnUInt8::create(4, 0)),
            std::move(map_offsets));

    MutableColumns children;
    children.push_back(std::move(array_column));
    children.push_back(std::move(map_column));
    auto parent_null_map = ColumnUInt8::create();
    parent_null_map->get_data().assign({1, 0});
    auto payload = ColumnNullable::create(ColumnStruct::create(std::move(children)),
                                          std::move(parent_null_map));
    Block block;
    block.insert(ColumnWithTypeAndName(std::move(payload), struct_type, "payload"));
    ASSERT_TRUE(transformer.write(block).ok());
    ASSERT_TRUE(transformer.close().ok());

    ::orc::ReaderOptions options;
    auto reader = ::orc::createReader(::orc::readLocalFile(_file_path, options.getReaderMetrics()),
                                      options);
    auto row_reader = reader->createRowReader();
    auto batch = row_reader->createRowBatch(2);
    ASSERT_TRUE(row_reader->next(*batch));
    const auto& root = dynamic_cast<const ::orc::StructVectorBatch&>(*batch);
    const auto& payload_batch = dynamic_cast<const ::orc::StructVectorBatch&>(*root.fields[0]);
    const auto& list = dynamic_cast<const ::orc::ListVectorBatch&>(*payload_batch.fields[0]);
    const auto& list_values = dynamic_cast<const ::orc::LongVectorBatch&>(*list.elements);
    const auto& map = dynamic_cast<const ::orc::MapVectorBatch&>(*payload_batch.fields[1]);
    const auto& map_keys_batch = dynamic_cast<const ::orc::StringVectorBatch&>(*map.keys);
    const auto& map_values_batch = dynamic_cast<const ::orc::StringVectorBatch&>(*map.elements);

    EXPECT_EQ(list.offsets[0], 0);
    EXPECT_EQ(list.offsets[1], 0);
    EXPECT_EQ(list.offsets[2], 1);
    EXPECT_EQ(list_values.data[0], 20);
    EXPECT_EQ(map.offsets[0], 0);
    EXPECT_EQ(map.offsets[1], 0);
    EXPECT_EQ(map.offsets[2], 2);
    EXPECT_EQ(std::string(map_keys_batch.data[0], map_keys_batch.length[0]), "");
    EXPECT_EQ(std::string(map_keys_batch.data[1], map_keys_batch.length[1]), "z");
    EXPECT_EQ(std::string(map_values_batch.data[0], map_values_batch.length[0]), "");
    EXPECT_EQ(std::string(map_values_batch.data[1], map_values_batch.length[1]), "z");

    auto statistics = reader->getStatistics();
    const auto* payload_type = reader->getType().getSubtype(0);
    const auto* map_type_node = payload_type->getSubtype(1);
    const auto* key_statistics = dynamic_cast<const ::orc::StringColumnStatistics*>(
            statistics->getColumnStatistics(map_type_node->getSubtype(0)->getColumnId()));
    ASSERT_NE(key_statistics, nullptr);
    ASSERT_TRUE(key_statistics->hasMinimum());
    EXPECT_EQ(key_statistics->getMinimum(), "");
    EXPECT_EQ(key_statistics->getMaximum(), "z");
}
} // namespace doris
