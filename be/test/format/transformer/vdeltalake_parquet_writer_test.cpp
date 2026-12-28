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

#include "format/transformer/vdeltalake_parquet_writer.h"

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <gtest/gtest.h>
#include <parquet/api/reader.h>
#include <parquet/arrow/reader.h>

#include <filesystem>

#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/data_type/data_type_variant_v2.h"
#include "core/value/variant/variant_value.h"
#include "exec/sink/writer/deltalake/delta_test_schema.h"
#include "exprs/function/parse/variant_string_parse.h"
#include "format_v2/column_mapper.h"
#include "format_v2/parquet/parquet_reader.h"
#include "format_v2/table/parquet_variant_schema.h"
#include "io/fs/file_meta_cache.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/defer_op.h"
#include "util/timezone_utils.h"
#include "util/uid_util.h"

namespace doris {
namespace dt = deltalake::test;

class VDeltaLakeParquetWriterTest : public testing::Test {
protected:
    static void SetUpTestSuite() { TimezoneUtils::load_timezones_to_cache(); }

    void SetUp() override {
        path = "./delta_parquet_" + UniqueId::gen_uid().to_string() + ".parquet";
        previous_pool = ExecEnv::GetInstance()->_arrow_memory_pool;
        ExecEnv::GetInstance()->_arrow_memory_pool = arrow::default_memory_pool();
    }

    void TearDown() override {
        ExecEnv::GetInstance()->_arrow_memory_pool = previous_pool;
        static_cast<void>(io::global_local_filesystem()->delete_file(path));
    }

    void write_file(const TDeltaLakeTableSink& sink, const std::vector<Block>& blocks,
                    TDeltaLakeColumnStats* stats, int64_t* rows, std::string timezone = "UTC") {
        auto exprs = MockSlotRef::create_mock_contexts(blocks.front().get_data_types());
        io::FileWriterPtr output;
        ASSERT_TRUE(io::global_local_filesystem()->create_file(path, &output).ok());
        RuntimeState state;
        state.set_timezone(timezone);
        ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                    .parquet_version = TParquetVersion::PARQUET_2_LATEST};
        VDeltaLakeParquetWriter writer(&state, output.get(), exprs, options, sink.write_schema,
                                       sink);
        auto opened = writer.open();
        ASSERT_TRUE(opened.ok()) << opened;
        for (const auto& block : blocks) {
            auto result = writer.write(block);
            ASSERT_TRUE(result.ok()) << result.to_string();
        }
        ASSERT_TRUE(writer.close().ok());
        auto result = writer.collect_file_statistics_after_close(stats, rows);
        ASSERT_TRUE(result.ok()) << result.to_string();
    }

    std::shared_ptr<arrow::Table> read_table() {
        auto input = arrow::io::ReadableFile::Open(path).ValueOrDie();
        auto reader = ::parquet::arrow::OpenFile(input, arrow::default_memory_pool()).ValueOrDie();
        return reader->ReadTable().ValueOrDie();
    }

    std::string path;
    arrow::MemoryPool* previous_pool = nullptr;
};

TEST_F(VDeltaLakeParquetWriterTest, ScalarTypesRoundTripWithCanonicalBounds) {
    using P = TPrimitiveType;
    TDeltaLakeTableSink sink;
    sink.__set_collect_column_stats(true);
    sink.__set_column_mapping_mode(TDeltaLakeColumnMappingMode::ID);
    Block block;
    std::vector<schema::external::TFieldPtr> fields;
    std::vector<std::string> bounds;
    auto add = [&](std::string name, P::type primitive, DataTypePtr type, const Field& value) {
        auto column = type->create_column();
        column->insert(value);
        auto field = dt::field(name, primitive, false, cast_set<int>(fields.size() + 1));
        fields.push_back(field);
        bounds.push_back(name);
        block.insert({std::move(column), type, name});
        return field;
    };
    add("b", P::BOOLEAN, std::make_shared<DataTypeUInt8>(),
        Field::create_field<TYPE_BOOLEAN>(true));
    add("i8", P::TINYINT, std::make_shared<DataTypeInt8>(), Field::create_field<TYPE_TINYINT>(-8));
    add("i16", P::SMALLINT, std::make_shared<DataTypeInt16>(),
        Field::create_field<TYPE_SMALLINT>(-320));
    add("i32", P::INT, std::make_shared<DataTypeInt32>(), Field::create_field<TYPE_INT>(100000));
    add("i64", P::BIGINT, std::make_shared<DataTypeInt64>(),
        Field::create_field<TYPE_BIGINT>(9007199254740993LL));
    auto dec = add("dec", P::DECIMAL128I, create_decimal(38, 10, false),
                   Field::create_field<TYPE_DECIMAL128I>(Decimal128V3(-1234)));
    dec.field_ptr->type.__set_precision(38);
    dec.field_ptr->type.__set_scale(10);
    add("f", P::FLOAT, std::make_shared<DataTypeFloat32>(),
        Field::create_field<TYPE_FLOAT>(1.2345678F));
    add("d", P::DOUBLE, std::make_shared<DataTypeFloat64>(),
        Field::create_field<TYPE_DOUBLE>(1.2345678901234567));
    add("s", P::STRING, std::make_shared<DataTypeString>(),
        Field::create_field<TYPE_STRING>(String("Lake")));
    std::string bytes("\0\xff", 2);
    add("raw", P::VARBINARY, std::make_shared<DataTypeVarbinary>(),
        Field::create_field<TYPE_VARBINARY>(StringView(bytes)));
    DateV2Value<DateV2ValueType> date;
    date.unchecked_set_time(1969, 12, 31, 0, 0, 0, 0);
    add("day", P::DATEV2, std::make_shared<DataTypeDateV2>(),
        Field::create_field<TYPE_DATEV2>(date));
    DateV2Value<DateTimeV2ValueType> wall;
    wall.unchecked_set_time(1970, 1, 1, 8, 0, 0, 123456);
    for (bool utc : {true, false}) {
        auto ts = add(utc ? "instant" : "wall", P::DATETIMEV2,
                      std::make_shared<DataTypeDateTimeV2>(6),
                      Field::create_field<TYPE_DATETIMEV2>(wall));
        ts.field_ptr->__set_timestamp_is_adjusted_to_utc(utc);
    }
    auto tz = add("tz", P::TIMESTAMPTZ, std::make_shared<DataTypeTimeStampTz>(6),
                  Field::create_field<TYPE_TIMESTAMPTZ>(TimestampTzValue(wall)));
    tz.field_ptr->__set_timestamp_is_adjusted_to_utc(true);
    sink.__set_write_schema(dt::schema(fields));
    sink.__set_stats_min_max_paths(bounds);
    sink.__set_stats_null_count_paths({"raw"});
    TDeltaLakeColumnStats stats;
    int64_t rows = 0;
    ASSERT_NO_FATAL_FAILURE(write_file(sink, {block}, &stats, &rows, "Asia/Shanghai"));
    EXPECT_EQ(rows, 1);
    std::map<std::string, std::string> expected {{"b", "true"},
                                                 {"i8", "-8"},
                                                 {"i16", "-320"},
                                                 {"i32", "100000"},
                                                 {"i64", "9007199254740993"},
                                                 {"dec", "-0.0000001234"},
                                                 {"s", "Lake"},
                                                 {"day", "1969-12-31"},
                                                 {"instant", "1970-01-01T00:00:00.123456Z"},
                                                 {"wall", "1970-01-01T08:00:00.123456"},
                                                 {"tz", "1970-01-01T08:00:00.123456Z"}};
    for (const auto& [name, value] : expected) {
        EXPECT_EQ(stats.min_values.at(name), value) << name;
        EXPECT_EQ(stats.max_values.at(name), value) << name;
    }
    EXPECT_EQ(std::stof(stats.min_values.at("f")), 1.2345678F);
    EXPECT_EQ(std::stod(stats.min_values.at("d")), 1.2345678901234567);
    EXPECT_FALSE(stats.min_values.contains("raw"));
    EXPECT_FALSE(stats.max_values.contains("raw"));
    EXPECT_EQ(stats.null_counts.at("raw"), 0);
    auto table = read_table();
    auto column = [&](std::string name) { return table->GetColumnByName(name)->chunk(0); };
    EXPECT_TRUE(static_cast<const arrow::BooleanArray&>(*column("b")).Value(0));
    EXPECT_EQ(static_cast<const arrow::Int8Array&>(*column("i8")).Value(0), -8);
    EXPECT_EQ(static_cast<const arrow::Int16Array&>(*column("i16")).Value(0), -320);
    EXPECT_EQ(static_cast<const arrow::Int32Array&>(*column("i32")).Value(0), 100000);
    EXPECT_EQ(static_cast<const arrow::Int64Array&>(*column("i64")).Value(0), 9007199254740993LL);
    auto dec_value = column("dec")->GetScalar(0).ValueOrDie();
    EXPECT_EQ(static_cast<const arrow::Decimal128Scalar&>(*dec_value).value,
              arrow::Decimal128(-1234));
    EXPECT_EQ(static_cast<const arrow::Decimal128Type&>(*dec_value->type).scale(), 10);
    EXPECT_EQ(static_cast<const arrow::FloatArray&>(*column("f")).Value(0), 1.2345678F);
    EXPECT_EQ(static_cast<const arrow::DoubleArray&>(*column("d")).Value(0), 1.2345678901234567);
    EXPECT_EQ(static_cast<const arrow::StringArray&>(*column("s")).GetView(0), "Lake");
    EXPECT_EQ(static_cast<const arrow::BinaryArray&>(*column("raw")).GetView(0), bytes);
    EXPECT_EQ(static_cast<const arrow::Date32Array&>(*column("day")).Value(0), -1);
    EXPECT_EQ(static_cast<const arrow::TimestampArray&>(*column("instant")).Value(0), 123456);
    EXPECT_EQ(static_cast<const arrow::TimestampArray&>(*column("wall")).Value(0), 28800123456LL);
    EXPECT_EQ(static_cast<const arrow::TimestampArray&>(*column("tz")).Value(0), 28800123456LL);
    const auto parquet = ::parquet::ParquetFileReader::OpenFile(path, false);
    for (int i = 0; i < static_cast<int>(fields.size()); ++i) {
        EXPECT_EQ(parquet->metadata()->schema()->Column(i)->schema_node()->field_id(), i + 1);
    }
}

TEST_F(VDeltaLakeParquetWriterTest, MergesNullableRowGroupsAndOmitsIncompleteRanges) {
    auto original = config::min_row_group_size;
    config::min_row_group_size = 0;
    Defer restore([&] { config::min_row_group_size = original; });
    auto num = make_nullable(std::make_shared<DataTypeInt32>());
    auto str = std::make_shared<DataTypeString>();
    auto floating = make_nullable(std::make_shared<DataTypeFloat64>());
    auto group = [&](std::optional<int> number, std::string text, double nan_or_value) {
        Block block;
        auto n = num->create_column();
        if (number) {
            n->insert(Field::create_field<TYPE_INT>(*number));
        } else {
            n->insert_default();
        }
        auto s = str->create_column();
        s->insert_data(text.data(), text.size());
        auto f = floating->create_column();
        f->insert(Field::create_field<TYPE_DOUBLE>(nan_or_value));
        block.insert({std::move(n), num, "n"});
        block.insert({std::move(s), str, "s"});
        block.insert({std::move(f), floating, "f"});
        return block;
    };
    TDeltaLakeTableSink sink;
    sink.__set_write_schema(dt::schema({dt::field("n", TPrimitiveType::INT, true),
                                        dt::field("s", TPrimitiveType::STRING, false),
                                        dt::field("f", TPrimitiveType::DOUBLE, true)}));
    sink.__set_collect_column_stats(true);
    sink.__set_stats_null_count_paths({"n", "s"});
    sink.__set_stats_min_max_paths({"n", "s", "f"});
    TDeltaLakeColumnStats stats;
    int64_t rows = 0;
    std::vector<Block> blocks {
            group(8, "apple", 3.1),
            group(std::nullopt, std::string(10000, 'x'), std::numeric_limits<double>::quiet_NaN()),
            group(-4, "z", -0.0)};
    ASSERT_NO_FATAL_FAILURE(write_file(sink, blocks, &stats, &rows));
    EXPECT_EQ(::parquet::ParquetFileReader::OpenFile(path, false)->metadata()->num_row_groups(), 3);
    EXPECT_EQ(rows, 3);
    EXPECT_EQ(stats.min_values.at("n"), "-4");
    EXPECT_EQ(stats.max_values.at("n"), "8");
    EXPECT_EQ(stats.null_counts.at("n"), 1);
    // The middle group exceeds Parquet's max_statistics_size; the other groups' strings
    // cannot establish either file bound on their own.
    EXPECT_FALSE(stats.min_values.contains("s"));
    EXPECT_FALSE(stats.max_values.contains("s"));
    EXPECT_FALSE(stats.min_values.contains("f"));
    EXPECT_FALSE(stats.max_values.contains("f"));
    EXPECT_FALSE(stats.null_counts.contains("f"));

    sink.__set_collect_column_stats(false);
    ASSERT_NO_FATAL_FAILURE(write_file(sink, blocks, &stats, &rows));
    EXPECT_EQ(rows, 3);
    EXPECT_FALSE(stats.__isset.null_counts);
    EXPECT_FALSE(stats.__isset.min_values);
    EXPECT_FALSE(stats.__isset.max_values);
}

TEST_F(VDeltaLakeParquetWriterTest, UTF8PrefixBoundsRoundUpByUnicodeScalarValue) {
    auto str = std::make_shared<DataTypeString>();
    auto run = [&](std::string input, int limit, std::optional<std::string> min,
                   std::optional<std::string> max) {
        TDeltaLakeTableSink sink;
        sink.__set_write_schema(dt::schema({dt::field("s", TPrimitiveType::STRING, false)}));
        sink.__set_collect_column_stats(true);
        sink.__set_stats_min_max_paths({"s"});
        sink.__set_stats_string_prefix_length(limit);
        Block block;
        auto col = str->create_column();
        col->insert_data(input.data(), input.size());
        block.insert({std::move(col), str, "s"});
        TDeltaLakeColumnStats stats;
        int64_t rows = 0;
        ASSERT_NO_FATAL_FAILURE(write_file(sink, {block}, &stats, &rows));
        if (min) {
            ASSERT_EQ(stats.min_values.at("s"), *min);
        } else {
            EXPECT_FALSE(stats.min_values.contains("s"));
        }
        if (max) {
            EXPECT_EQ(stats.max_values.at("s"), *max);
        } else {
            EXPECT_FALSE(stats.max_values.contains("s"));
        }
    };
    run("", 0, "", "");
    run("abc", 0, std::nullopt, std::nullopt);
    run("中😀", 0, std::nullopt, std::nullopt);
    run("中😀文", 2, "中😀", "中😁");
    run("\uD7FFx", 1, "\uD7FF", "\uE000");
    run("A\U0010FFFFx", 2, "A\U0010FFFF", "B");
    run("\U0010FFFFx", 1, "\U0010FFFF", std::nullopt);
    run("中😀", 2, "中😀", "中😀");
}

TEST_F(VDeltaLakeParquetWriterTest, SignedZeroAndNaNInsideNullableConstStruct) {
    auto f = std::make_shared<DataTypeFloat32>();
    auto inner = std::make_shared<DataTypeStruct>(DataTypes {f}, Strings {"leaf"});
    auto t = make_nullable(inner);
    auto group = [&](float value, bool parent_null) {
        auto leaf = ColumnFloat32::create();
        leaf->insert_value(value);
        auto structure = ColumnStruct::create(Columns {std::move(leaf)});
        auto nulls = ColumnUInt8::create();
        nulls->insert_value(parent_null);
        auto parent = ColumnNullable::create(std::move(structure), std::move(nulls));
        return Block({{ColumnConst::create(std::move(parent), 2), t, "s"}});
    };
    auto schema = dt::schema({dt::structure(dt::field("s", TPrimitiveType::STRUCT, true),
                                            {dt::field("leaf", TPrimitiveType::FLOAT, false)})});
    TDeltaLakeTableSink sink;
    sink.__set_write_schema(schema);
    sink.__set_collect_column_stats(true);
    sink.__set_stats_min_max_paths({"s.leaf"});
    sink.__set_stats_null_count_paths({"s.leaf"});
    TDeltaLakeColumnStats stats;
    int64_t rows = 0;
    auto nan = std::numeric_limits<float>::quiet_NaN();
    ASSERT_NO_FATAL_FAILURE(
            write_file(sink, {group(nan, true), group(0.0F, false)}, &stats, &rows));
    EXPECT_EQ(stats.min_values.at("s.leaf"), "-0.0");
    EXPECT_EQ(stats.max_values.at("s.leaf"), "0.0");
    EXPECT_EQ(stats.null_counts.at("s.leaf"), 2);
    ASSERT_NO_FATAL_FAILURE(write_file(sink, {group(-0.0F, false)}, &stats, &rows));
    EXPECT_EQ(stats.min_values.at("s.leaf"), "-0.0");
    EXPECT_EQ(stats.max_values.at("s.leaf"), "0.0");
    ASSERT_NO_FATAL_FAILURE(
            write_file(sink, {group(1.0F, false), group(nan, false)}, &stats, &rows));
    EXPECT_FALSE(stats.min_values.contains("s.leaf"));
    EXPECT_FALSE(stats.max_values.contains("s.leaf"));
}

TEST_F(VDeltaLakeParquetWriterTest, UnshreddedVariantAndNestedFieldIdsSurviveParquetRoundTrip) {
    using P = TPrimitiveType;
    JsonStringToVariantEncoder encoder(
            {.max_json_key_length = 1024, .throw_on_invalid_json = true});
    for (std::string_view json :
         {std::string_view("42"), std::string_view("null"), std::string_view("false")}) {
        encoder.add_json({json.data(), json.size()});
    }
    auto payload = ColumnVariantV2::create();
    payload->insert_encoded_batch(encoder.finish_batch());
    // A JSON null is a present Variant value, distinct from the third row's SQL NULL.
    std::vector<std::string> expected_values;
    for (size_t i = 0; i < 2; ++i) {
        auto ref = payload->read_view().value_at(i);
        expected_values.emplace_back(ref.value.data, ref.value.size);
    }
    auto nulls = [](std::initializer_list<UInt8> values) {
        auto mask = ColumnUInt8::create();
        mask->get_data().assign(values);
        return mask;
    };
    Block block;
    block.insert({ColumnNullable::create(std::move(payload), nulls({0, 0, 1})),
                  make_nullable(std::make_shared<DataTypeVariantV2>()), "logical_payload"});

    auto integers = [](std::initializer_list<Int32> values) {
        auto result = ColumnInt32::create();
        result->get_data().assign(values);
        return result;
    };
    auto offsets = [](std::initializer_list<ColumnArray::Offset64> values) {
        auto result = ColumnArray::ColumnOffsets::create();
        result->get_data().assign(values);
        return result;
    };
    auto keys = ColumnString::create();
    keys->insert_data("x", 1);
    keys->insert_data("y", 1);
    auto i32 = make_nullable(std::make_shared<DataTypeInt32>());
    MutableColumns children;
    children.emplace_back(ColumnArray::create(
            ColumnNullable::create(integers({5, 99, 7}), nulls({0, 1, 0})), offsets({2, 2, 3})));
    children.emplace_back(ColumnMap::create(
            std::move(keys), ColumnNullable::create(integers({11, 22}), nulls({0, 1})),
            offsets({1, 2, 2})));
    block.insert({ColumnStruct::create(std::move(children)),
                  std::make_shared<DataTypeStruct>(
                          DataTypes {std::make_shared<DataTypeArray>(i32),
                                     std::make_shared<DataTypeMap>(
                                             std::make_shared<DataTypeString>(), i32)},
                          Strings {"logical_list", "logical_map"}),
                  "logical_struct"});

    TDeltaLakeTableSink sink;
    sink.__set_write_schema(
            dt::schema({dt::field("col-v", P::VARIANT, true, 9),
                        dt::structure(dt::field("col-s", P::STRUCT, false, 10),
                                      {dt::array(dt::field("col-a", P::ARRAY, false, 11),
                                                 dt::field("element", P::INT, true, 12)),
                                       dt::map(dt::field("col-m", P::MAP, false, 13),
                                               dt::field("key", P::STRING, false, 14),
                                               dt::field("value", P::INT, true, 15))})}));
    sink.__set_collect_column_stats(true);
    sink.__set_stats_null_count_paths({"col-v"});
    sink.__set_stats_min_max_paths({"col-v"});
    for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::ID}) {
        SCOPED_TRACE(mode);
        sink.__set_column_mapping_mode(mode);
        TDeltaLakeColumnStats stats;
        int64_t rows = 0;
        ASSERT_NO_FATAL_FAILURE(write_file(sink, {block}, &stats, &rows));
        ASSERT_EQ(rows, 3);
        EXPECT_EQ(stats.null_counts.at("col-v"), 1);
        EXPECT_FALSE(stats.min_values.contains("col-v"));
        EXPECT_FALSE(stats.max_values.contains("col-v"));
        auto reader = ::parquet::ParquetFileReader::OpenFile(path, false);
        auto schema = reader->metadata()->schema();
        ASSERT_EQ(schema->num_columns(), 5);
        const auto* variant = schema->Column(0)->schema_node()->parent();
        ASSERT_TRUE(variant->logical_type()->is_none());
        EXPECT_EQ(variant->name(), "col-v");
        EXPECT_EQ(schema->Column(0)->name(), "metadata");
        EXPECT_EQ(schema->Column(1)->name(), "value");
        auto field_id = [mode](int id) {
            return mode == TDeltaLakeColumnMappingMode::NONE ? -1 : id;
        };
        EXPECT_EQ(variant->field_id(), field_id(9));
        const auto* element = schema->Column(2)->schema_node().get();
        EXPECT_EQ(element->field_id(), field_id(12));
        EXPECT_TRUE(element->is_optional());
        const auto* list = element->parent()->parent();
        EXPECT_EQ(list->field_id(), field_id(11));
        EXPECT_EQ(list->parent()->field_id(), field_id(10));
        const auto* key = schema->Column(3)->schema_node().get();
        EXPECT_TRUE(key->is_required());
        EXPECT_EQ(key->field_id(), field_id(14));
        EXPECT_EQ(key->parent()->parent()->field_id(), field_id(13));
        EXPECT_EQ(schema->Column(4)->schema_node()->field_id(), field_id(15));

        auto table = read_table();
        auto variant_array = table->column(0)->chunk(0);
        if (variant_array->type_id() == arrow::Type::EXTENSION) {
            variant_array =
                    std::static_pointer_cast<arrow::ExtensionArray>(variant_array)->storage();
        }
        ASSERT_EQ(variant_array->type_id(), arrow::Type::STRUCT);
        auto storage = std::static_pointer_cast<arrow::StructArray>(variant_array);
        auto binaries = std::static_pointer_cast<arrow::BinaryArray>(storage->field(1));
        EXPECT_TRUE(storage->IsValid(1));
        EXPECT_TRUE(storage->IsNull(2));
        EXPECT_EQ(binaries->GetView(0), expected_values[0]);
        EXPECT_EQ(binaries->GetView(1), expected_values[1]);
        auto structure = std::static_pointer_cast<arrow::StructArray>(table->column(1)->chunk(0));
        auto array = std::static_pointer_cast<arrow::ListArray>(structure->field(0));
        EXPECT_EQ(array->value_length(1), 0);
        auto values = std::static_pointer_cast<arrow::Int32Array>(array->values());
        EXPECT_EQ(values->Value(0), 5);
        EXPECT_TRUE(values->IsNull(1));
        EXPECT_EQ(values->Value(2), 7);
        auto map = std::static_pointer_cast<arrow::MapArray>(structure->field(1));
        EXPECT_EQ(map->value_length(2), 0);
        EXPECT_EQ(std::static_pointer_cast<arrow::StringArray>(map->keys())->GetView(1), "y");
        auto items = std::static_pointer_cast<arrow::Int32Array>(map->items());
        EXPECT_EQ(items->Value(0), 11);
        EXPECT_TRUE(items->IsNull(1));
    }
}

TEST_F(VDeltaLakeParquetWriterTest, ShreddedFootersKeepPhysicalBoundsAndNativeReaderRoundTrips) {
    auto make_block = [](std::initializer_list<const char*> rows) {
        JsonStringToVariantEncoder encoder(
                {.max_json_key_length = 1024, .throw_on_invalid_json = true});
        auto nulls = ColumnUInt8::create();
        for (const char* json : rows) {
            encoder.add_json(StringRef(json == nullptr ? "null" : json));
            nulls->insert_value(json == nullptr);
        }
        auto payload = ColumnVariantV2::create();
        payload->insert_encoded_batch(encoder.finish_batch());
        auto type = make_nullable(std::make_shared<DataTypeVariantV2>());
        return Block({{ColumnNullable::create(std::move(payload), std::move(nulls)), type, "v"}});
    };
    auto first = make_block({R"({"k":65536})", R"({"k":100000})"});
    auto second = make_block({R"({"k":2,"z":{"r":1}})", R"({"k":null})", "null", nullptr, "{}",
                              R"({"k":"conflict"})"});
    TDeltaLakeTableSink sink;
    sink.__set_write_schema(dt::schema({dt::field("mapped-v", TPrimitiveType::VARIANT, true, 17)}));
    sink.__set_column_mapping_mode(TDeltaLakeColumnMappingMode::NAME);
    sink.__set_enable_variant_shredding(true);
    sink.__set_collect_column_stats(true);
    sink.__set_stats_null_count_paths({"mapped-v", "mapped-v.typed_value.k.typed_value"});
    sink.__set_stats_min_max_paths({"mapped-v", "mapped-v.typed_value.k.typed_value"});
    auto original_size = config::min_row_group_size;
    config::min_row_group_size = 0;
    Defer restore_size([&] { config::min_row_group_size = original_size; });

    TDeltaLakeColumnStats statistics;
    int64_t count = 0;
    ASSERT_NO_FATAL_FAILURE(write_file(sink, {make_block({}), first, second}, &statistics, &count));
    EXPECT_EQ(count, 8);
    EXPECT_EQ(statistics.null_counts, (std::map<std::string, int64_t> {{"mapped-v", 1}}));
    EXPECT_TRUE(statistics.min_values.empty());
    EXPECT_TRUE(statistics.max_values.empty());

    auto parquet = ::parquet::ParquetFileReader::OpenFile(path, false);
    const auto* schema = parquet->metadata()->schema();
    ASSERT_EQ(schema->num_columns(), 4);
    ASSERT_EQ(parquet->metadata()->num_row_groups(), 2);
    const auto* variant = schema->Column(0)->schema_node()->parent();
    EXPECT_TRUE(variant->logical_type()->is_none());
    EXPECT_EQ(variant->field_id(), 17);
    EXPECT_TRUE(schema->Column(0)->schema_node()->is_required());
    EXPECT_TRUE(schema->Column(3)->schema_node()->parent()->is_required());
    for (int i = 0; i < schema->num_columns(); ++i) {
        EXPECT_EQ(schema->Column(i)->schema_node()->field_id(), -1);
    }
    auto range = parquet->metadata()->RowGroup(0)->ColumnChunk(3)->statistics();
    ASSERT_TRUE(range && range->HasMinMax());
    EXPECT_EQ(static_cast<const ::parquet::Int32Statistics&>(*range).min(), 65536);
    EXPECT_EQ(static_cast<const ::parquet::Int32Statistics&>(*range).max(), 100000);

    // Read the physical metadata bytes independently of the reader that reconstructs VARIANT.
    using MetadataKeys = std::vector<std::string>;
    std::vector<std::optional<MetadataKeys>> actual_metadata;
    for (int i = 0; i < parquet->metadata()->num_row_groups(); ++i) {
        auto column = std::static_pointer_cast<::parquet::ByteArrayReader>(
                parquet->RowGroup(i)->Column(0));
        while (column->HasNext()) {
            ::parquet::ByteArray encoded;
            int16_t definition_level = 0;
            int64_t values_read = 0;
            ASSERT_EQ(column->ReadBatch(1, &definition_level, nullptr, &encoded, &values_read), 1);
            auto& row = actual_metadata.emplace_back();
            if (values_read == 0) {
                continue; // A SQL NULL VARIANT has no entry in the metadata leaf.
            }
            ASSERT_EQ(values_read, 1);
            const VariantMetadataRef metadata {reinterpret_cast<const char*>(encoded.ptr),
                                               encoded.len};
            EXPECT_TRUE(metadata.sorted_strings());
            auto& keys = row.emplace();
            for (uint32_t key = 0; key < metadata.dict_size(); ++key) {
                keys.push_back(metadata.key_at(key).to_string());
            }
        }
    }
    const std::vector<std::optional<MetadataKeys>> expected_metadata {
            MetadataKeys {"k"}, MetadataKeys {"k"}, MetadataKeys {"k", "r", "z"},
            MetadataKeys {"k"}, MetadataKeys {},    std::nullopt,
            MetadataKeys {},    MetadataKeys {"k"}};
    EXPECT_EQ(actual_metadata, expected_metadata);

    FileMetaCache cache(32);
    auto* env = ExecEnv::GetInstance();
    auto* previous_cache = env->_file_meta_cache;
    env->_file_meta_cache = &cache;
    Defer restore_cache([&] { env->_file_meta_cache = previous_cache; });
    auto properties = std::make_shared<io::FileSystemProperties>();
    properties->system_type = TFileType::FILE_LOCAL;
    auto file = std::make_unique<io::FileDescription>();
    file->path = path;
    file->file_size = cast_set<int64_t>(std::filesystem::file_size(path));
    file->range_size = -1;
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    format::parquet::ParquetReader reader(properties, file, nullptr, nullptr);
    ASSERT_TRUE(reader.init(&state).ok());
    std::vector<format::ColumnDefinition> fields;
    ASSERT_TRUE(reader.get_schema(&fields).ok());
    ASSERT_EQ(fields.size(), 1);
    auto request = std::make_shared<format::FileScanRequest>();
    // Spark-compatible groups carry no logical annotation. Apply the same table schema
    // override as DeltaReader before checking the native reader's reconstructed values.
    ASSERT_EQ(remove_nullable(fields.front().type)->get_primitive_type(), TYPE_STRUCT);
    format::ColumnDefinition projected;
    projected.name = "mapped-v";
    projected.type = first.get_by_position(0).type;
    ASSERT_TRUE(format::annotate_parquet_variants({projected}, &fields,
                                                  format::TableColumnMappingMode::BY_NAME,
                                                  &request->variant_schema_overrides)
                        .ok());
    ASSERT_EQ(request->variant_schema_overrides.size(), 1);
    auto id = format::LocalColumnId(0);
    request->non_predicate_columns = {format::LocalColumnIndex::top_level(id)};
    request->local_positions.emplace(id, format::LocalIndex(0));
    ASSERT_TRUE(reader.open(request).ok());
    std::vector<std::optional<std::string>> actual;
    bool eof = false;
    while (!eof) {
        auto type = fields.front().type;
        Block block({{type->create_column(), type, fields.front().name}});
        size_t rows = 0;
        ASSERT_TRUE(reader.get_block(&block, &rows, &eof).ok());
        const auto& col = *block.get_by_position(0).column;
        for (size_t row = 0; row < rows; ++row) {
            actual.emplace_back(col.is_null_at(row) ? std::nullopt
                                                    : std::optional {type->to_string(col, row)});
        }
    }
    EXPECT_TRUE(reader.close().ok());
    EXPECT_EQ(actual, (std::vector<std::optional<std::string>> {
                              R"({"k":65536})", R"({"k":100000})", R"({"k":2,"z":{"r":1}})",
                              R"({"k":null})", "null", std::nullopt, "{}", R"({"k":"conflict"})"}));

    // A writer closed without a sample still emits a valid unshredded zero-row file.
    ASSERT_NO_FATAL_FAILURE(write_file(sink, {make_block({})}, &statistics, &count));
    auto empty = ::parquet::ParquetFileReader::OpenFile(path, false)->metadata();
    EXPECT_EQ(empty->num_rows(), 0);
    EXPECT_EQ(empty->num_columns(), 2);
}

TEST_F(VDeltaLakeParquetWriterTest, ShredsStructChildrenButLeavesRepeatedVariantsUnshredded) {
    JsonStringToVariantEncoder encoder(
            {.max_json_key_length = 1024, .throw_on_invalid_json = true});
    encoder.add_json(StringRef(R"({"x":42})"));
    auto payload = ColumnVariantV2::create();
    payload->insert_encoded_batch(encoder.finish_batch());
    auto type = std::make_shared<DataTypeVariantV2>();
    auto offsets = [] {
        auto values = ColumnArray::ColumnOffsets::create();
        values->insert_value(1);
        return values;
    };
    MutableColumns children;
    children.emplace_back(payload->clone());
    auto ks = ColumnString::create();
    ks->insert_data("key", 3);
    auto nulls = ColumnUInt8::create();
    nulls->insert_value(0);
    auto element = ColumnNullable::create(payload->clone(), std::move(nulls));
    Block block({
            {ColumnStruct::create(std::move(children)),
             std::make_shared<DataTypeStruct>(DataTypes {type}, Strings {"item"}), "s"},
            {ColumnArray::create(std::move(element), offsets()),
             std::make_shared<DataTypeArray>(type), "a"},
            {ColumnMap::create(std::move(ks), std::move(payload), offsets()),
             std::make_shared<DataTypeMap>(std::make_shared<DataTypeString>(), type), "m"},
    });
    using P = TPrimitiveType;
    TDeltaLakeTableSink sink;
    sink.__set_enable_variant_shredding(true);
    sink.__set_variant_shredding_schemas({{"s.item", "struct<x:bigint>"}});
    sink.__set_write_schema(dt::schema({
            dt::structure(dt::field("s", P::STRUCT, false, 1),
                          {dt::field("item", P::VARIANT, false, 2)}),
            dt::array(dt::field("a", P::ARRAY, false, 3),
                      dt::field("element", P::VARIANT, true, 4)),
            dt::map(dt::field("m", P::MAP, false, 5), dt::field("key", P::STRING, false, 6),
                    dt::field("value", P::VARIANT, false, 7)),
    }));
    sink.__set_column_mapping_mode(TDeltaLakeColumnMappingMode::NAME);
    TDeltaLakeColumnStats stats;
    int64_t rows = 0;
    ASSERT_NO_FATAL_FAILURE(write_file(sink, {block}, &stats, &rows));
    EXPECT_EQ(rows, 1);
    auto reader = ::parquet::ParquetFileReader::OpenFile(path, false);
    const auto* footer = reader->metadata()->schema();
    ASSERT_EQ(footer->num_columns(), 9);
    for (const auto col : {0, 4, 7}) {
        const auto* group = footer->Column(col)->schema_node()->parent();
        EXPECT_TRUE(group->logical_type()->is_none());
        EXPECT_EQ(static_cast<const ::parquet::schema::GroupNode&>(*group).field_count(),
                  col == 0 ? 3 : 2);
    }
    EXPECT_EQ(footer->Column(3)->physical_type(), ::parquet::Type::INT64);
    EXPECT_EQ(footer->Column(3)->path()->ToDotString(), "s.item.typed_value.x.typed_value");
    EXPECT_EQ(footer->Column(0)->schema_node()->parent()->field_id(), 2);
}

} // namespace doris
