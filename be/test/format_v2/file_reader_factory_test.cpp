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

#include "format_v2/file_reader_factory.h"

#include <gtest/gtest.h>

#include <type_traits>

#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_spatial.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/data_type_varbinary.h"
#include "format_v2/column_mapper.h"
#include "format_v2/jni/jni_table_reader.h"
#include "format_v2/native_table_reader.h"
#include "format_v2/parquet/parquet_column_schema.h"
#include "format_v2/table/hudi_reader.h"
#include "format_v2/table/paimon_reader.h"
#include "runtime/runtime_state.h"
namespace doris::format {
static_assert(std::is_base_of_v<ITableReader, NativeTableReader>);
static_assert(std::is_base_of_v<ITableReader, JniTableReader>);
static_assert(!std::is_base_of_v<NativeTableReader, JniTableReader>);
static_assert(!std::is_base_of_v<NativeTableReader, hudi::HudiHybridReader>);
static_assert(!std::is_base_of_v<NativeTableReader, paimon::PaimonHybridReader>);

TEST(FileReaderFactoryTest, BindTimestampHintsAccordingToEachFile) {
    const auto paimon = FileReadSemantics::paimon();
    const auto micros = make_nullable(std::make_shared<DataTypeDateTimeV2>(3));
    ColumnDefinition instant;
    instant.type = micros;
    instant.timestamp_is_adjusted_to_utc = true;
    ColumnDefinition wall;
    wall.type = micros;
    wall.timestamp_is_adjusted_to_utc = false;
    wall.timestamp_ns = true;
    ColumnDefinition unmarked;
    unmarked.type = micros;
    // Reuse one table reader's semantics across files. ORC owns its instant annotation,
    // whereas Parquet INT96 needs the split marker. Avro already has a logical type.
    for (const auto format :
         {FileFormat::ORC, FileFormat::PARQUET, FileFormat::AVRO, FileFormat::ORC}) {
        std::vector<ColumnDefinition> columns {instant, wall, unmarked};
        ASSERT_TRUE(paimon.bind_history_timestamps(format, columns).ok());
        EXPECT_EQ(columns[0].type->get_primitive_type(),
                  format == FileFormat::PARQUET ? TYPE_TIMESTAMPTZ : TYPE_DATETIMEV2);
        EXPECT_EQ(columns[0].type->get_scale(), 3);
        EXPECT_EQ(columns[1].type->get_primitive_type(),
                  format == FileFormat::AVRO ? TYPE_DATETIMEV2 : TYPE_TIMESTAMP_NS);
        EXPECT_TRUE(columns[1].type->is_nullable());
        EXPECT_EQ(columns[2].type, micros);
    }
    std::vector<ColumnDefinition> hudi {wall};
    ASSERT_TRUE(FileReadSemantics::hudi().bind_history_timestamps(FileFormat::PARQUET, hudi).ok());
    EXPECT_EQ(hudi.front().type, micros);
}

TEST(FileReaderFactoryTest, TimestampBindingRebuildsOnlyChangedBranches) {
    ColumnDefinition clock;
    clock.type = make_nullable(std::make_shared<DataTypeDateTimeV2>(6));
    clock.timestamp_is_adjusted_to_utc = false;
    ColumnDefinition times;
    times.type = make_nullable(std::make_shared<DataTypeArray>(clock.type));
    times.children = {clock};
    std::vector<ColumnDefinition> columns {times, times};
    columns[1].children.front().timestamp_ns = true;
    const auto semantics = FileReadSemantics::paimon();
    ASSERT_TRUE(semantics.bind_history_timestamps(FileFormat::ORC, columns).ok());
    EXPECT_EQ(columns.front().type, times.type);
    EXPECT_NE(columns.back().type, times.type);
    const auto result = columns.back().type;
    EXPECT_TRUE(result->is_nullable());
    EXPECT_EQ(assert_cast<const DataTypeArray&>(*remove_nullable(result))
                      .get_nested_type()
                      ->get_primitive_type(),
              TYPE_TIMESTAMP_NS);
    ASSERT_TRUE(semantics.bind_history_timestamps(FileFormat::ORC, columns).ok());
    EXPECT_EQ(columns.back().type, result);
}

TEST(FileReaderFactoryTest, DialectsAndResourceOwnershipStayIndependent) {
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    state.set_timezone("Asia/Shanghai");
    RuntimeProfile profile("factory_contract");
    FileReadResource resource;
    resource.properties = std::make_shared<io::FileSystemProperties>();
    resource.properties->system_type = TFileType::FILE_LOCAL;
    resource.file.path =
            "./be/test/format_v2/avro/test_data/iceberg_timestamps/iceberg_civil_micros.avro";
    resource.file.is_immutable = true;
    const auto original = resource.file.path;
    for (const auto semantics : {FileReadSemantics {}, FileReadSemantics::iceberg(),
                                 FileReadSemantics::hive(), FileReadSemantics {}}) {
        std::unique_ptr<FileReader> reader;
        ASSERT_TRUE(FileReaderFactory::create(
                            FileFormat::AVRO, resource, semantics,
                            {.io_ctx = std::make_shared<io::IOContext>(), .profile = &profile},
                            {.mapping_timestamp_tz = true}, {}, &reader)
                            .ok());
        EXPECT_EQ(resource.file.path, original);
        EXPECT_TRUE(resource.file.is_immutable);
        ASSERT_TRUE(reader->init(&state).ok());
        std::vector<ColumnDefinition> schema;
        ASSERT_TRUE(reader->get_schema(&schema).ok());
        ASSERT_EQ(schema.size(), 3);
        EXPECT_EQ(remove_nullable(schema[1].type)->get_primitive_type(),
                  semantics.schema == SchemaInterpretation::ICEBERG ? TYPE_DATETIMEV2
                  : semantics.schema == SchemaInterpretation::HIVE  ? TYPE_BIGINT
                                                                    : TYPE_TIMESTAMPTZ);
        ASSERT_TRUE(reader->close().ok());
    }
}

TEST(FileReaderFactoryTest, EncryptionAndUnsupportedFormatsFailBeforeIo) {
    FileReadResource resource;
    resource.file.path = "missing-file";
    resource.encryption.emplace();
    for (const auto format : {FileFormat::ORC, FileFormat::CSV}) {
        std::unique_ptr<FileReader> reader;
        const auto status = FileReaderFactory::create(format, resource, {}, {}, {}, {}, &reader);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("UNSUPPORTED_FILE_FORMAT"), std::string::npos);
        EXPECT_EQ(reader, nullptr);
    }
    resource.encryption.reset();
    std::unique_ptr<FileReader> reader;
    EXPECT_FALSE(
            FileReaderFactory::create(FileFormat::JNI, resource, {}, {}, {}, {}, &reader).ok());
    EXPECT_EQ(reader, nullptr);
}

TEST(FileReaderFactoryTest, OnlyParquetAndOrcSupportPhysicalSplits) {
    EXPECT_TRUE(FileReaderFactory::supports_physical_splits(FileFormat::PARQUET));
    EXPECT_TRUE(FileReaderFactory::supports_physical_splits(FileFormat::ORC));
    for (const auto format : {FileFormat::AVRO, FileFormat::CSV, FileFormat::JSON, FileFormat::TEXT,
                              FileFormat::JNI, FileFormat::ARROW, FileFormat::WAL,
                              FileFormat::ES_HTTP, FileFormat::MONGODB, FileFormat::LANCE}) {
        EXPECT_FALSE(FileReaderFactory::supports_physical_splits(format))
                << static_cast<int>(format);
    }
}

TEST(FileLocalReadBindingTest, MapperUsesFieldIdentityBeforePhysicalTypeBinding) {
    ColumnDefinition file;
    file.name = "old_payload";
    file.local_id = 0;
    file.identifier = Field::create_field<TYPE_INT>(10);
    ColumnDefinition shape;
    shape.name = "old_shape";
    shape.local_id = 0;
    shape.identifier = Field::create_field<TYPE_INT>(11);
    shape.type = make_nullable(std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY));
    ColumnDefinition clock;
    clock.name = "clock";
    clock.local_id = 1;
    clock.identifier = Field::create_field<TYPE_INT>(12);
    clock.type = make_nullable(std::make_shared<DataTypeTimeStampTz>(6));
    file.children = {shape, clock};
    file.type = make_nullable(std::make_shared<DataTypeStruct>(DataTypes {shape.type, clock.type},
                                                               Strings {shape.name, clock.name}));
    auto table = file;
    table.name = "new_payload";
    table.children[0].name = "renamed_shape";
    table.children[0].type = make_nullable(std::make_shared<DataTypeVarbinary>());
    table.type = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {table.children[0].type, clock.type},
                                             Strings {table.children[0].name, clock.name}));
    std::vector<ColumnDefinition> files {file};
    ASSERT_TRUE(TableColumnMapper::bind_output_types(FileValueRepresentation::BINARY, {table},
                                                     &files,
                                                     {.mode = TableColumnMappingMode::BY_FIELD_ID})
                        .ok());
    EXPECT_EQ(files[0].children[0].read_representation, FileValueRepresentation::BINARY);
    EXPECT_TRUE(files[0].children[1].type->equals(*clock.type));
    FileScanRequest request;
    TableColumnMapper::collect_output_bindings(files, &request);
    ASSERT_EQ(request.output_bindings.size(), 1);
    EXPECT_EQ(request.output_bindings[0].path,
              (std::vector<LocalColumnId> {LocalColumnId(0), LocalColumnId(0)}));
    EXPECT_EQ(file.children[0].read_representation, FileValueRepresentation::ANNOTATED);
    files = {file};
    ASSERT_TRUE(TableColumnMapper::bind_output_types(FileValueRepresentation::BINARY, {table},
                                                     &files,
                                                     {.mode = TableColumnMappingMode::BY_NAME})
                        .ok());
    TableColumnMapper::collect_output_bindings(files, &request);
    EXPECT_TRUE(request.output_bindings.empty());
}

TEST(FileLocalReadBindingTest, SynthesizedChildrenShareReorderAndRenameOwnership) {
    ColumnDefinition shape;
    shape.name = "shape";
    shape.local_id = 0;
    shape.identifier = Field::create_field<TYPE_INT>(11);
    shape.type = make_nullable(std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY));
    ColumnDefinition age;
    age.name = "age";
    age.local_id = 1;
    age.identifier = Field::create_field<TYPE_INT>(12);
    age.type = make_nullable(std::make_shared<DataTypeInt32>());
    ColumnDefinition file;
    file.local_id = 0;
    file.identifier = Field::create_field<TYPE_INT>(10);
    file.name = "payload";
    file.children = {shape, age};
    file.type = make_nullable(std::make_shared<DataTypeStruct>(DataTypes {shape.type, age.type},
                                                               Strings {shape.name, age.name}));
    auto table = file;
    table.children.clear();
    table.type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {age.type, make_nullable(std::make_shared<DataTypeVarbinary>())},
            Strings {"age", "renamed_shape"}));
    std::vector<ColumnDefinition> files {file};
    TableColumnMapperOptions options {.mode = TableColumnMappingMode::BY_FIELD_ID};
    ASSERT_TRUE(TableColumnMapper::bind_output_types(FileValueRepresentation::BINARY, {table},
                                                     &files, options)
                        .ok());
    EXPECT_EQ(files[0].children[0].read_representation, FileValueRepresentation::BINARY);
    TableColumnMapper mapper(options);
    ASSERT_TRUE(mapper.create_mapping({table}, {}, files).ok());
    ASSERT_EQ(mapper.mappings()[0].child_mappings.size(), 2);
    EXPECT_EQ(mapper.mappings()[0].child_mappings[0].file_local_id, 1);
    EXPECT_EQ(mapper.mappings()[0].child_mappings[1].file_local_id, 0);
    EXPECT_EQ(
            remove_nullable(mapper.mappings()[0].child_mappings[1].file_type)->get_primitive_type(),
            TYPE_VARBINARY);
}

static std::unique_ptr<parquet::ParquetColumnSchema> binding_physical_schema(
        const ColumnDefinition& field) {
    auto result = std::make_unique<parquet::ParquetColumnSchema>();
    result->local_id = field.local_id;
    result->name = field.name;
    result->type = field.type;
    switch (remove_nullable(field.type)->get_primitive_type()) {
    case TYPE_MAP:
        result->kind = parquet::ParquetColumnSchemaKind::MAP;
        break;
    case TYPE_ARRAY:
        result->kind = parquet::ParquetColumnSchemaKind::LIST;
        break;
    default:
        result->kind = parquet::ParquetColumnSchemaKind::PRIMITIVE;
        break;
    }
    for (const auto& child : field.children) {
        result->children.push_back(binding_physical_schema(child));
    }
    return result;
}

TEST(FileLocalReadBindingTest, ArraysAndBothMapLeavesBindBeforePhysicalDecoding) {
    for (const bool map : {false, true}) {
        ColumnDefinition key;
        key.local_id = 0;
        key.name = map ? "key" : "element";
        key.type = make_nullable(std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY));
        ColumnDefinition value = key;
        value.local_id = 1;
        value.name = "value";
        value.type = make_nullable(std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY));
        ColumnDefinition file;
        file.local_id = 0;
        file.name = "payload";
        file.type = map ? DataTypePtr(std::make_shared<DataTypeMap>(key.type, value.type))
                        : DataTypePtr(std::make_shared<DataTypeArray>(key.type));
        file.children = map ? std::vector<ColumnDefinition> {key, value}
                            : std::vector<ColumnDefinition> {key};
        auto table = file;
        table.children.clear();
        const auto binary = make_nullable(std::make_shared<DataTypeVarbinary>());
        table.type = map ? DataTypePtr(std::make_shared<DataTypeMap>(binary, binary))
                         : DataTypePtr(std::make_shared<DataTypeArray>(binary));
        std::vector<ColumnDefinition> files {file};
        ASSERT_TRUE(TableColumnMapper::bind_output_types(FileValueRepresentation::BINARY, {table},
                                                         &files,
                                                         {.mode = TableColumnMappingMode::BY_NAME})
                            .ok());
        FileScanRequest request;
        TableColumnMapper::collect_output_bindings(files, &request);
        EXPECT_EQ(request.output_bindings.size(), map ? 2 : 1);
        std::vector<std::unique_ptr<parquet::ParquetColumnSchema>> fields;
        fields.push_back(binding_physical_schema(file));
        ASSERT_TRUE(parquet::apply_output_bindings(request.output_bindings, &fields).ok());
        EXPECT_TRUE(fields[0]->type->equals(*files[0].type));
        for (const auto& child : fields[0]->children) {
            EXPECT_EQ(remove_nullable(child->type)->get_primitive_type(), TYPE_VARBINARY);
        }
    }
}

TEST(FileLocalReadBindingTest, RejectsEmptyInvalidAndNonBinaryCompatiblePaths) {
    std::vector<std::unique_ptr<parquet::ParquetColumnSchema>> fields;
    auto shape = std::make_unique<parquet::ParquetColumnSchema>();
    shape->local_id = 0;
    shape->kind = parquet::ParquetColumnSchemaKind::PRIMITIVE;
    shape->type = std::make_shared<DataTypeTimeStampTz>(6);
    fields.push_back(std::move(shape));
    EXPECT_FALSE(parquet::apply_output_bindings(
                         {{.path = {}, .representation = FileValueRepresentation::BINARY}}, &fields)
                         .ok());
    EXPECT_FALSE(
            parquet::apply_output_bindings({{.path = {LocalColumnId(9)},
                                             .representation = FileValueRepresentation::BINARY}},
                                           &fields)
                    .ok());
    EXPECT_FALSE(
            parquet::apply_output_bindings({{.path = {LocalColumnId(0)},
                                             .representation = FileValueRepresentation::BINARY}},
                                           &fields)
                    .ok());
    EXPECT_EQ(fields[0]->type->get_primitive_type(), TYPE_TIMESTAMPTZ);
}
} // namespace doris::format
