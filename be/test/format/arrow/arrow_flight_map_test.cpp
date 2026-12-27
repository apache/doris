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

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "core/assert_cast.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamptz.h"
#include "format/arrow/arrow_block_convertor.h"
#include "format/arrow/arrow_row_batch.h"
#include "testutil/datetime_ut_util.h"
#include "util/timezone_utils.h"

namespace doris {
namespace {

DataTypePtr map_type() {
    return std::make_shared<DataTypeMap>(make_nullable(std::make_shared<DataTypeString>()),
                                         make_nullable(std::make_shared<DataTypeInt32>()));
}

Field map_value(bool null_key) {
    return Field::create_field<TYPE_MAP>(Map {
            Field::create_field<TYPE_ARRAY>(
                    Array {null_key ? Field() : Field::create_field<TYPE_STRING>("a"),
                           Field::create_field<TYPE_STRING>("b")}),
            Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_INT>(100), Field()})});
}

std::shared_ptr<arrow::Schema> list_schema(const Block& block) {
    std::shared_ptr<arrow::Schema> schema;
    EXPECT_TRUE(ArrowFlightSchemaConvertor(block, "UTC", true).get_arrow_schema(&schema).ok());
    return schema;
}

void check_null_entry(const arrow::Array& array, int row) {
    const auto& list = assert_cast<const arrow::ListArray&>(array);
    ASSERT_FALSE(list.IsNull(row));
    ASSERT_EQ(list.value_length(row), 2);
    const auto& entries = assert_cast<const arrow::StructArray&>(*list.values());
    int64_t start = list.value_offset(row);
    EXPECT_FALSE(entries.IsNull(start));
    EXPECT_TRUE(entries.field(0)->IsNull(start));
    EXPECT_EQ(assert_cast<const arrow::Int32Array&>(*entries.field(1)).Value(start), 100);
    EXPECT_EQ(assert_cast<const arrow::StringArray&>(*entries.field(0)).GetString(start + 1), "b");
    EXPECT_TRUE(entries.field(1)->IsNull(start + 1));
}

TEST(ArrowFlightMapTest, NullableKeysSurviveBatchesSlicesAndIpc) {
    auto type = map_type();
    auto column = type->create_column();
    column->insert(map_value(false));
    column->insert(map_value(true));
    column->insert_default();        // Empty MAP, distinct from a NULL MAP.
    column->insert(map_value(true)); // Hidden children under SQL NULL must not leak.
    auto nulls = ColumnUInt8::create();
    nulls->get_data().assign({0, 0, 0, 1});
    Block block {{ColumnNullable::create(std::move(column), std::move(nulls)), make_nullable(type),
                  "m"}};
    auto schema = list_schema(block);
    ASSERT_EQ(schema->field(0)->type()->id(), arrow::Type::LIST);
    auto entries_field = schema->field(0)->type()->field(0);
    EXPECT_EQ(entries_field->name(), "entries");
    EXPECT_FALSE(entries_field->nullable());
    EXPECT_TRUE(entries_field->type()->field(0)->nullable());
    ArrowFlightArrowBlockConvertor converter(schema, cctz::utc_time_zone());
    std::shared_ptr<arrow::RecordBatch> batch;
    auto status = converter.convert_to_arrow(block, arrow::default_memory_pool(), &batch);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_TRUE(batch->ValidateFull().ok());
    check_null_entry(*batch->column(0), 1);
    const auto& list = assert_cast<const arrow::ListArray&>(*batch->column(0));
    EXPECT_EQ(list.value_length(2), 0);
    EXPECT_FALSE(list.IsNull(2));
    EXPECT_TRUE(list.IsNull(3));
    EXPECT_EQ(list.values()->length(), 4);

    auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto writer = arrow::ipc::MakeStreamWriter(output, schema).ValueOrDie();
    ASSERT_TRUE(writer->WriteRecordBatch(*batch).ok());
    ASSERT_TRUE(writer->Close().ok());
    auto input = std::make_shared<arrow::io::BufferReader>(output->Finish().ValueOrDie());
    auto reader = arrow::ipc::RecordBatchStreamReader::Open(input).ValueOrDie();
    auto restored = reader->Next().ValueOrDie();
    EXPECT_TRUE(batch->Equals(*restored));
    check_null_entry(*restored->column(0), 1);

    // The first batch has no NULL keys; the second must retain exactly the same schema.
    ASSERT_TRUE(converter.convert_to_arrow(block, arrow::default_memory_pool(), &batch, 0, 1).ok());
    EXPECT_TRUE(batch->schema()->Equals(schema));
    ASSERT_TRUE(converter.convert_to_arrow(block, arrow::default_memory_pool(), &batch, 1, 4).ok());
    ASSERT_TRUE(batch->ValidateFull().ok());
    EXPECT_TRUE(batch->schema()->Equals(schema));
    check_null_entry(*batch->column(0), 0);
    EXPECT_TRUE(batch->column(0)->IsNull(2));
}

TEST(ArrowFlightMapTest, ConstantsAndNestedMapsUseTheSamePolicy) {
    auto map = map_type();
    auto scalar = make_nullable(map)->create_column();
    scalar->insert(map_value(true));
    Block constant {{ColumnConst::create(std::move(scalar), 3), make_nullable(map), "m"}};
    ArrowFlightArrowBlockConvertor constant_converter(list_schema(constant), cctz::utc_time_zone());
    std::shared_ptr<arrow::RecordBatch> batch;
    ASSERT_TRUE(constant_converter.convert_to_arrow(constant, arrow::default_memory_pool(), &batch)
                        .ok());
    ASSERT_TRUE(batch->ValidateFull().ok());
    for (int row = 0; row < 3; ++row) {
        check_null_entry(*batch->column(0), row);
    }

    auto null_scalar = make_nullable(map)->create_column();
    null_scalar->insert_default();
    Block null_constant {{ColumnConst::create(std::move(null_scalar), 3), make_nullable(map), "m"}};
    ASSERT_TRUE(
            constant_converter.convert_to_arrow(null_constant, arrow::default_memory_pool(), &batch)
                    .ok());
    ASSERT_TRUE(batch->ValidateFull().ok());
    EXPECT_EQ(batch->column(0)->null_count(), 3);

    auto array = std::make_shared<DataTypeArray>(make_nullable(map));
    auto structure =
            std::make_shared<DataTypeStruct>(DataTypes {make_nullable(map)}, Strings {"m"});
    auto nested_map = std::make_shared<DataTypeMap>(
            make_nullable(std::make_shared<DataTypeString>()), make_nullable(map));
    auto array_column = array->create_column();
    array_column->insert(Field::create_field<TYPE_ARRAY>(Array {map_value(true), Field()}));
    auto struct_column = structure->create_column();
    struct_column->insert(Field::create_field<TYPE_STRUCT>(Struct {map_value(true)}));
    auto map_column = nested_map->create_column();
    map_column->insert(Field::create_field<TYPE_MAP>(
            Map {Field::create_field<TYPE_ARRAY>(Array {Field()}),
                 Field::create_field<TYPE_ARRAY>(Array {map_value(true)})}));
    Block nested {{std::move(array_column), array, "a"},
                  {std::move(struct_column), structure, "s"},
                  {std::move(map_column), nested_map, "m"}};
    ArrowFlightArrowBlockConvertor nested_converter(list_schema(nested), cctz::utc_time_zone());
    auto status = nested_converter.convert_to_arrow(nested, arrow::default_memory_pool(), &batch);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_TRUE(batch->ValidateFull().ok());
    const auto& outer_array = assert_cast<const arrow::ListArray&>(*batch->column(0));
    check_null_entry(*outer_array.values(), 0);
    EXPECT_TRUE(outer_array.values()->IsNull(1));
    check_null_entry(*assert_cast<const arrow::StructArray&>(*batch->column(1)).field(0), 0);
    const auto& outer_map = assert_cast<const arrow::ListArray&>(*batch->column(2));
    const auto& entries = assert_cast<const arrow::StructArray&>(*outer_map.values());
    EXPECT_TRUE(entries.field(0)->IsNull(0));
    check_null_entry(*entries.field(1), 0);
}

TEST(ArrowFlightMapTest, NullableTimestampKeysKeepTimezoneAliasesAndLogicalMetadata) {
    TimezoneUtils::load_timezones_to_cache();
    cctz::time_zone timezone;
    ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone("+05:45", timezone));
    auto type =
            std::make_shared<DataTypeMap>(make_nullable(std::make_shared<DataTypeTimeStampTz>(6)),
                                          make_nullable(std::make_shared<DataTypeInt128>()));
    auto column = type->create_column();
    column->insert(Field::create_field<TYPE_MAP>(
            Map {Field::create_field<TYPE_ARRAY>(
                         Array {Field(), Field::create_field<TYPE_TIMESTAMPTZ>(
                                                 make_timestamptz(1970, 1, 1, 0, 0, 0, 0))}),
                 Field::create_field<TYPE_ARRAY>(
                         Array {Field::create_field<TYPE_LARGEINT>(Int128(1) << 100), Field()})}));
    Block block {{std::move(column), type, "m"}};
    std::shared_ptr<arrow::Schema> schema;
    ASSERT_TRUE(ArrowFlightSchemaConvertor(block, "+05:45", true).get_arrow_schema(&schema).ok());
    auto entries_type = schema->field(0)->type()->field(0)->type();
    EXPECT_EQ(entries_type->field(1)->metadata()->Get("doris_type").ValueOrDie(), "LARGEINT");
    ArrowFlightArrowBlockConvertor converter(schema, timezone);
    std::shared_ptr<arrow::RecordBatch> batch;
    auto status = converter.convert_to_arrow(block, arrow::default_memory_pool(), &batch);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_TRUE(batch->ValidateFull().ok());
    const auto& entries = assert_cast<const arrow::StructArray&>(
            *assert_cast<const arrow::ListArray&>(*batch->column(0)).values());
    EXPECT_TRUE(entries.field(0)->IsNull(0));
    EXPECT_EQ(assert_cast<const arrow::TimestampArray&>(*entries.field(0)).Value(1), 0);
    EXPECT_EQ(assert_cast<const arrow::StringArray&>(*entries.field(1)).GetString(0),
              "1267650600228229401496703205376");
    EXPECT_TRUE(entries.field(1)->IsNull(1));
}

TEST(ArrowFlightMapTest, DefaultAndInvalidBindingsRemainStrict) {
    auto type = map_type();
    auto column = type->create_column();
    column->insert(map_value(true));
    Block block {{std::move(column), type, "m"}};
    std::shared_ptr<arrow::Schema> schema;
    ASSERT_TRUE(ArrowFlightSchemaConvertor(block, "UTC").get_arrow_schema(&schema).ok());
    EXPECT_EQ(schema->field(0)->type()->id(), arrow::Type::MAP);
    ArrowFlightArrowBlockConvertor strict(schema, cctz::utc_time_zone());
    std::shared_ptr<arrow::RecordBatch> batch;
    auto status = strict.convert_to_arrow(block, arrow::default_memory_pool(), &batch);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("null value of map key"), std::string::npos);

    auto malformed =
            arrow::list(arrow::field("entries",
                                     arrow::struct_({arrow::field("key", arrow::utf8(), false),
                                                     arrow::field("value", arrow::int32(), true)}),
                                     false));
    ArrowFlightArrowBlockConvertor invalid(arrow::schema({arrow::field("m", malformed, false)}),
                                           cctz::utc_time_zone());
    EXPECT_FALSE(invalid.convert_to_arrow(block, arrow::default_memory_pool(), &batch).ok());
    std::shared_ptr<arrow::DataType> plain;
    ASSERT_TRUE(DorisArrowSchemaConvertor("UTC").convert_to_arrow_type(type, &plain).ok());
    EXPECT_EQ(plain->id(), arrow::Type::MAP);
}

} // namespace
} // namespace doris
