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

#include "format/transformer/vparquet_writer.h"

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <gtest/gtest.h>
#include <parquet/api/reader.h>
#include <parquet/arrow/reader.h>
#include <parquet/page_index.h>
#include <parquet/schema.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

#include <algorithm>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_decimal.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_file.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_spatial.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_variant_v2.h"
#include "exec/sink/writer/iceberg/viceberg_partition_writer.h"
#include "exec/sink/writer/vhive_partition_writer.h"
#include "exprs/function/geo/spatial_wkb_validation.h"
#include "exprs/function/parse/variant_string_parse.h"
#include "format/table/iceberg/schema_parser.h"
#include "format/transformer/viceberg_parquet_writer.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "testutil/test_config.h"
#include "util/timezone_utils.h"
#include "util/uid_util.h"

namespace doris {

class VParquetWriterTest : public testing::Test {
protected:
    static void SetUpTestSuite() { TimezoneUtils::load_timezones_to_cache(); }

    void SetUp() override {
        _file_path = "./vparquet_transformer_" + UniqueId::gen_uid().to_string() + ".parquet";
        _fs = io::global_local_filesystem();
        // The standalone writer fixture has no initialized execution environment.
        _previous_pool = ExecEnv::GetInstance()->_arrow_memory_pool;
        ExecEnv::GetInstance()->_arrow_memory_pool = arrow::default_memory_pool();
    }

    void TearDown() override {
        ExecEnv::GetInstance()->_arrow_memory_pool = _previous_pool;
        static_cast<void>(_fs->delete_file(_file_path));
    }

    void check_decimal_bounds(int64_t unscaled, const std::string& expected) {
        const int min_precision = unscaled > -10 && unscaled < 10 ? 1 : 3;
        DataTypes types;
        std::vector<std::string> names;
        std::string json = R"({"type":"struct","fields":[)";
        Block block;
        for (int precision = min_precision; precision <= 38; ++precision) {
            const auto name = "d" + std::to_string(precision);
            const int scale = std::min(precision, 2);
            auto type = make_nullable(create_decimal(precision, scale, false));
            auto column = type->create_column();
            if (precision <= 9) {
                column->insert(Field::create_field<TYPE_DECIMAL32>(Decimal32(unscaled)));
            } else if (precision <= 18) {
                column->insert(Field::create_field<TYPE_DECIMAL64>(Decimal64(unscaled)));
            } else {
                column->insert(Field::create_field<TYPE_DECIMAL128I>(Decimal128V3(unscaled)));
            }
            column->insert_default();
            block.insert({std::move(column), type, name});
            types.push_back(type);
            names.push_back(name);
            if (precision != min_precision) {
                json += ",";
            }
            json += "{\"id\":" + std::to_string(precision) + ",\"name\":\"" + name +
                    "\",\"required\":false,\"type\":\"decimal(" + std::to_string(precision) + "," +
                    std::to_string(scale) + ")\"}";
        }
        json += "]}";
        auto schema = iceberg::SchemaParser::from_json(json);
        auto output_exprs = MockSlotRef::create_mock_contexts(types);
        io::FileWriterPtr file_writer;
        ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
        RuntimeState state;
        state.set_timezone("UTC");
        ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                    .parquet_version = TParquetVersion::PARQUET_1_0,
                                    .parquet_disable_dictionary = false,
                                    .enable_int96_timestamps = false};
        VIcebergParquetWriter writer(&state, file_writer.get(), output_exprs, names, false, options,
                                     &json, *schema);
        ASSERT_TRUE(writer.open().ok());
        ASSERT_TRUE(writer.write(block).ok());
        ASSERT_TRUE(writer.close().ok());
        TIcebergColumnStats stats;
        ASSERT_TRUE(writer.collect_file_statistics_after_close(&stats).ok());
        for (int precision = min_precision; precision <= 38; ++precision) {
            SCOPED_TRACE("precision=" + std::to_string(precision));
            EXPECT_EQ(expected, stats.lower_bounds.at(precision));
            EXPECT_EQ(expected, stats.upper_bounds.at(precision));
            EXPECT_EQ(2, stats.value_counts.at(precision));
            EXPECT_EQ(1, stats.null_value_counts.at(precision));
        }
    }

    static void check_spatial_annotation(const DataTypeSpatial& identity,
                                         const ::parquet::ColumnDescriptor& field,
                                         int definition_level = 1) {
        const bool geography = identity.get_primitive_type() == TYPE_GEOGRAPHY;
        EXPECT_EQ(field.max_definition_level(), definition_level);
        const auto& logical = field.logical_type();
        if (geography) {
            ASSERT_TRUE(logical->is_geography());
            const auto& annotation = static_cast<const ::parquet::GeographyLogicalType&>(*logical);
            EXPECT_EQ(annotation.crs(), identity.crs());
            EXPECT_EQ(annotation.algorithm_name(), identity.algorithm());
        } else {
            ASSERT_TRUE(logical->is_geometry());
            EXPECT_EQ(static_cast<const ::parquet::GeometryLogicalType&>(*logical).crs(),
                      identity.crs());
        }
    }

    static void check_spatial_values(::parquet::ParquetFileReader& reader, const std::string& wkb) {
        EXPECT_EQ(reader.metadata()->num_rows(), 2);
        auto values =
                std::static_pointer_cast<::parquet::ByteArrayReader>(reader.RowGroup(0)->Column(0));
        int16_t levels[2];
        ::parquet::ByteArray binary;
        int64_t values_read;
        EXPECT_EQ(values->ReadBatch(2, levels, nullptr, &binary, &values_read), 2);
        ASSERT_EQ(values_read, 1);
        EXPECT_EQ(levels[0], 1);
        EXPECT_EQ(levels[1], 0);
        EXPECT_EQ(std::string(reinterpret_cast<const char*>(binary.ptr), binary.len), wkb);
    }

    void check_spatial_file(const DataTypePtr& spatial) {
        const std::string wkb(
                "\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@",
                21);
        const auto type = make_nullable(spatial);
        auto column = type->create_column();
        column->insert_data(wkb.data(), wkb.size());
        column->insert_default();
        Block block;
        block.insert({std::move(column), type, "shape"});
        const auto& identity = assert_cast<const DataTypeSpatial&>(*spatial);
        const bool geography = identity.get_primitive_type() == TYPE_GEOGRAPHY;
        const std::string schema_type =
                geography ? "geography(" + identity.crs() + ", " + identity.algorithm() + ")"
                          : "geometry(" + identity.crs() + ")";
        rapidjson::StringBuffer json_type;
        rapidjson::Writer<rapidjson::StringBuffer> json_writer(json_type);
        ASSERT_TRUE(json_writer.String(schema_type.data(),
                                       static_cast<rapidjson::SizeType>(schema_type.size())));
        const std::string json =
                "{\"type\":\"struct\",\"fields\":[{\"id\":1,\"name\":\"shape\","
                "\"required\":false,\"type\":" +
                std::string(json_type.GetString(), json_type.GetSize()) + "}]}";
        auto schema = iceberg::SchemaParser::from_json(json);
        EXPECT_EQ(schema->columns()[0].field_type()->to_string(), schema_type);
        auto expressions = MockSlotRef::create_mock_contexts(DataTypes {type});
        io::FileWriterPtr output;
        ASSERT_TRUE(_fs->create_file(_file_path, &output).ok());
        RuntimeState state;
        state.set_timezone("UTC");
        ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                    .parquet_version = TParquetVersion::PARQUET_2_LATEST};
        VIcebergParquetWriter writer(&state, output.get(), expressions, {"shape"}, false, options,
                                     &json, *schema);
        ASSERT_TRUE(writer.open().ok());
        ASSERT_TRUE(writer.write(block).ok());
        ASSERT_TRUE(writer.close().ok());
        TIcebergColumnStats stats;
        ASSERT_TRUE(writer.collect_file_statistics_after_close(&stats).ok());
        EXPECT_EQ(stats.lower_bounds.count(1), 0);
        EXPECT_EQ(stats.upper_bounds.count(1), 0);
        auto reader = ::parquet::ParquetFileReader::OpenFile(_file_path);
        check_spatial_annotation(assert_cast<const DataTypeSpatial&>(*spatial),
                                 *reader->metadata()->schema()->Column(0));
        check_spatial_values(*reader, wkb);
    }

    void check_spatial_crs_files(const std::string& crs) {
        check_spatial_file(std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY, crs));
        for (const std::string algorithm :
             {"spherical", "vincenty", "thomas", "andoyer", "karney"}) {
            SCOPED_TRACE(algorithm);
            check_spatial_file(std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY, crs, algorithm));
        }
    }

    void check_split_offsets(int row_groups, bool dictionary) {
        test::set_config(config::min_row_group_size, 0);
        auto type = std::make_shared<DataTypeInt32>();
        auto output_exprs = MockSlotRef::create_mock_contexts(DataTypes {type});
        const std::string json =
                R"({"type":"struct","fields":[{"id":1,"name":"value","required":true,"type":"int"}]})";
        auto schema = iceberg::SchemaParser::from_json(json);
        io::FileWriterPtr file_writer;
        ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
        RuntimeState state;
        state.set_timezone("UTC");
        ParquetFileOptions options {.compression_type = TParquetCompressionType::SNAPPY,
                                    .parquet_version = TParquetVersion::PARQUET_1_0,
                                    .parquet_disable_dictionary = !dictionary,
                                    .enable_int96_timestamps = false};
        VIcebergParquetWriter writer(&state, file_writer.get(), output_exprs, {"value"}, false,
                                     options, &json, *schema);
        ASSERT_TRUE(writer.open().ok());
        for (int group = 0; group < row_groups; ++group) {
            auto column = type->create_column();
            for (int row = 0; row < 100; ++row) {
                column->insert(Field::create_field<TYPE_INT>(row % 3));
            }
            Block block;
            block.insert({std::move(column), type, "value"});
            ASSERT_TRUE(writer.write(block).ok());
        }
        ASSERT_TRUE(writer.close().ok());
        std::vector<int64_t> offsets {999999};
        ASSERT_TRUE(writer.collect_split_offsets_after_close(&offsets).ok());
        ASSERT_EQ(row_groups, offsets.size());
        auto reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
        auto metadata = reader->metadata();
        for (int i = 0; i < row_groups; ++i) {
            auto row_group = metadata->RowGroup(i);
            auto column = row_group->ColumnChunk(0);
            ASSERT_EQ(dictionary, column->has_dictionary_page());
            EXPECT_EQ(dictionary ? column->dictionary_page_offset() : column->data_page_offset(),
                      offsets[i]);
            EXPECT_GT(offsets[i], i == 0 ? 0 : offsets[i - 1]);
        }
        std::vector<int64_t> repeated;
        ASSERT_TRUE(writer.collect_split_offsets_after_close(&repeated).ok());
        EXPECT_EQ(offsets, repeated);
    }

    void check_iceberg_string_bounds(
            const std::vector<std::optional<std::string>>& groups,
            const std::optional<std::pair<std::string, std::string>>& bounds) {
        test::set_config(config::min_row_group_size, 0);
        auto value_type = make_nullable(std::make_shared<DataTypeString>());
        auto control_type = std::make_shared<DataTypeInt32>();
        auto expressions = MockSlotRef::create_mock_contexts({value_type, control_type});
        const std::string json = R"({"type":"struct","fields":[
            {"id":7,"name":"value","required":false,"type":"string"},
            {"id":9,"name":"control","required":true,"type":"int"}]})";
        auto schema = iceberg::SchemaParser::from_json(json);
        io::FileWriterPtr output;
        ASSERT_TRUE(_fs->create_file(_file_path, &output).ok());
        RuntimeState state;
        state.set_timezone("UTC");
        ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                    .parquet_version = TParquetVersion::PARQUET_1_0,
                                    .parquet_disable_dictionary = false,
                                    .enable_int96_timestamps = false};
        VIcebergParquetWriter writer(&state, output.get(), expressions, {"value", "control"}, false,
                                     options, &json, *schema);
        ASSERT_TRUE(writer.open().ok());
        int64_t nulls = 0;
        for (const auto& value : groups) {
            auto values = value_type->create_column();
            if (value.has_value()) {
                values->insert_data(value->data(), value->size());
            } else {
                values->insert_default();
                ++nulls;
            }
            auto control = control_type->create_column();
            control->insert(Field::create_field<TYPE_INT>(1));
            Block block;
            block.insert({std::move(values), value_type, "value"});
            block.insert({std::move(control), control_type, "control"});
            ASSERT_TRUE(writer.write(block).ok());
        }
        ASSERT_TRUE(writer.close().ok());
        auto reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
        ASSERT_EQ(groups.size(), reader->metadata()->num_row_groups());
        TIcebergColumnStats stats;
        ASSERT_TRUE(writer.collect_file_statistics_after_close(&stats).ok());
        EXPECT_EQ(groups.size(), stats.value_counts.at(7));
        EXPECT_EQ(nulls, stats.null_value_counts.at(7));
        EXPECT_EQ(std::string("\x01\x00\x00\x00", 4), stats.lower_bounds.at(9));
        EXPECT_EQ(std::string("\x01\x00\x00\x00", 4), stats.upper_bounds.at(9));
        if (bounds.has_value()) {
            EXPECT_EQ(bounds->first, stats.lower_bounds.at(7));
            EXPECT_EQ(bounds->second, stats.upper_bounds.at(7));
        } else {
            EXPECT_EQ(0, stats.lower_bounds.count(7));
            EXPECT_EQ(0, stats.upper_bounds.count(7));
        }
    }

    Block page_index_block() {
        auto type = std::make_shared<DataTypeInt32>();
        auto nullable = make_nullable(type);
        auto ids = type->create_column();
        auto values = nullable->create_column();
        auto nulls = nullable->create_column();
        for (int32_t row = 0; row < 12000; ++row) {
            ids->insert(Field::create_field<TYPE_INT>(row));
            if (row % 7 == 0) {
                values->insert_default();
            } else {
                values->insert(Field::create_field<TYPE_INT>(row % 64));
            }
            nulls->insert_default();
        }
        return Block({{std::move(ids), type, "id"},
                      {std::move(values), nullable, "value"},
                      {std::move(nulls), nullable, "all_null"}});
    }

    void check_page_indexes(bool enabled) {
        auto reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
        ASSERT_EQ(reader->metadata()->num_row_groups(), 1);
        auto group = reader->metadata()->RowGroup(0);
        ASSERT_EQ(group->num_rows(), 12000);
        for (int column = 0; column < group->num_columns(); ++column) {
            auto chunk = group->ColumnChunk(column);
            EXPECT_EQ(chunk->GetColumnIndexLocation().has_value(), enabled);
            EXPECT_EQ(chunk->GetOffsetIndexLocation().has_value(), enabled);
            if (!enabled) {
                continue;
            }
            auto index_reader = reader->GetPageIndexReader();
            ASSERT_NE(index_reader, nullptr);
            auto indexes = index_reader->RowGroup(0);
            ASSERT_NE(indexes, nullptr);
            auto column_index = indexes->GetColumnIndex(column);
            auto offset_index = indexes->GetOffsetIndex(column);
            ASSERT_NE(column_index, nullptr);
            ASSERT_NE(offset_index, nullptr);
            const auto& pages = offset_index->page_locations();
            ASSERT_FALSE(pages.empty());
            EXPECT_EQ(pages.size(), column_index->null_pages().size());
            EXPECT_EQ(pages.front().offset, chunk->data_page_offset());
            EXPECT_EQ(pages.front().first_row_index, 0);
            const auto start = chunk->has_dictionary_page() ? chunk->dictionary_page_offset()
                                                            : chunk->data_page_offset();
            int64_t previous_row = -1;
            int64_t previous_end = start;
            for (const auto& page : pages) {
                EXPECT_GT(page.first_row_index, previous_row);
                EXPECT_LT(page.first_row_index, group->num_rows());
                EXPECT_GE(page.offset, previous_end);
                EXPECT_GT(page.compressed_page_size, 0);
                EXPECT_LE(page.offset + page.compressed_page_size,
                          start + chunk->total_compressed_size());
                previous_row = page.first_row_index;
                previous_end = page.offset + page.compressed_page_size;
            }
            if (column == 0) {
                EXPECT_GT(pages.size(), 1);
            } else if (column == 2) {
                EXPECT_TRUE(std::all_of(column_index->null_pages().begin(),
                                        column_index->null_pages().end(),
                                        [](bool value) { return value; }));
            }
        }
        auto input = arrow::io::ReadableFile::Open(_file_path);
        ASSERT_TRUE(input.ok()) << input.status();
        auto arrow_reader = ::parquet::arrow::OpenFile(*input, arrow::default_memory_pool());
        ASSERT_TRUE(arrow_reader.ok()) << arrow_reader.status();
        auto table = (*arrow_reader)->ReadTable();
        ASSERT_TRUE(table.ok()) << table.status();
        EXPECT_EQ((*table)->num_rows(), 12000);
        EXPECT_EQ((*table)->column(1)->null_count(), (12000 + 6) / 7);
        EXPECT_EQ((*table)->column(2)->null_count(), 12000);
        const auto& ids = assert_cast<const arrow::Int32Array&>(*(*table)->column(0)->chunk(0));
        EXPECT_EQ(ids.Value(0), 0);
        EXPECT_EQ(ids.Value(11999), 11999);
    }

    arrow::MemoryPool* _previous_pool = nullptr;
    std::string _file_path;
    std::shared_ptr<io::FileSystem> _fs;
};

TEST_F(VParquetWriterTest, ParquetPageIndexToggle) {
    for (const bool enabled : {false, true}) {
        for (const bool dictionary : {false, true}) {
            for (const auto version :
                 {TParquetVersion::PARQUET_1_0, TParquetVersion::PARQUET_2_LATEST}) {
                TQueryOptions query_options;
                query_options.__set_enable_parquet_write_page_index(enabled);
                query_options.__set_parquet_write_data_page_size(1024);
                RuntimeState state(query_options, TQueryGlobals());
                state.set_timezone("UTC");
                auto block = page_index_block();
                auto exprs = MockSlotRef::create_mock_contexts(block.get_data_types());
                io::FileWriterPtr file;
                ASSERT_TRUE(_fs->create_file(_file_path, &file).ok());
                ParquetFileOptions options {.compression_type = TParquetCompressionType::SNAPPY,
                                            .parquet_version = version,
                                            .parquet_disable_dictionary = !dictionary};
                VParquetWriter writer(&state, file.get(), exprs,
                                      std::vector<std::string> {"id", "value", "all_null"}, false,
                                      options);
                ASSERT_TRUE(writer.open().ok());
                ASSERT_TRUE(writer.write(block).ok());
                ASSERT_TRUE(writer.close().ok());
                check_page_indexes(enabled);
            }
        }
    }
}

TEST_F(VParquetWriterTest, ParquetPageIndexDataPageVersions) {
    for (const auto page_version :
         {::parquet::ParquetDataPageVersion::V1, ::parquet::ParquetDataPageVersion::V2}) {
        TQueryOptions query_options;
        query_options.__set_enable_parquet_write_page_index(true);
        query_options.__set_parquet_write_data_page_size(1024);
        RuntimeState state(query_options, TQueryGlobals());
        auto block = page_index_block();
        auto exprs = MockSlotRef::create_mock_contexts(block.get_data_types());
        io::FileWriterPtr file;
        ASSERT_TRUE(_fs->create_file(_file_path, &file).ok());
        const std::vector<std::string> names {"id", "value", "all_null"};
        ParquetFileOptions options {.compression_type = TParquetCompressionType::SNAPPY,
                                    .parquet_version = TParquetVersion::PARQUET_2_LATEST};
        VParquetWriter writer(&state, file.get(), exprs, names, false, options);
        ASSERT_TRUE(writer._parse_properties().ok());
        // Exercise both page layouts with the production writer properties; this does not add
        // a SQL option for changing the existing data-page version.
        auto properties = ::parquet::WriterProperties::Builder(*writer._parquet_writer_properties)
                                  .data_page_version(page_version)
                                  ->build();
        auto converter = writer._create_arrow_block_convertor(block.get_data_types(), names, "UTC",
                                                              cctz::utc_time_zone(), false);
        ASSERT_TRUE(converter->init().ok());
        std::shared_ptr<arrow::RecordBatch> batch;
        ASSERT_TRUE(converter->convert_to_arrow(block, arrow::default_memory_pool(), &batch).ok());
        auto result = ::parquet::arrow::FileWriter::Open(
                *batch->schema(), arrow::default_memory_pool(), writer._outstream, properties,
                writer._arrow_properties);
        ASSERT_TRUE(result.ok()) << result.status();
        auto arrow_writer = std::move(result).ValueOrDie();
        ASSERT_TRUE(arrow_writer->WriteRecordBatch(*batch).ok());
        ASSERT_TRUE(arrow_writer->Close().ok());
        ASSERT_TRUE(writer._outstream->Close().ok());
        check_page_indexes(true);
    }
}

TEST_F(VParquetWriterTest, ParquetPageSizePreservesHadoopLz4Limit) {
    for (const auto codec : {TParquetCompressionType::LZ4_HADOOP, TParquetCompressionType::LZ4}) {
        for (const int32_t requested_size : {65536, 262144}) {
            TQueryOptions query_options;
            query_options.__set_parquet_write_data_page_size(requested_size);
            RuntimeState state(query_options, TQueryGlobals());
            state.set_timezone("UTC");
            auto block = page_index_block();
            auto exprs = MockSlotRef::create_mock_contexts(block.get_data_types());
            io::FileWriterPtr file;
            ASSERT_TRUE(_fs->create_file(_file_path, &file).ok());
            ParquetFileOptions options {.compression_type = codec,
                                        .parquet_version = TParquetVersion::PARQUET_1_0};
            VParquetWriter writer(&state, file.get(), exprs,
                                  std::vector<std::string> {"id", "value", "all_null"}, false,
                                  options);
            ASSERT_TRUE(writer.open().ok());
            EXPECT_TRUE(writer._parquet_writer_properties->page_index_enabled());
            EXPECT_EQ(writer._parquet_writer_properties->data_pagesize(),
                      codec == TParquetCompressionType::LZ4_HADOOP
                              ? std::min(requested_size, 131072)
                              : requested_size);
            ASSERT_TRUE(writer.close().ok());
        }
    }
}

TEST_F(VParquetWriterTest, HiveAndIcebergParquetWriteOptions) {
    const std::string json =
            R"({"type":"struct","fields":[{"id":1,"name":"id","required":true,"type":"int"},{"id":2,"name":"value","required":false,"type":"int"},{"id":3,"name":"all_null","required":false,"type":"int"}]})";
    auto schema = iceberg::SchemaParser::from_json(json);
    const std::map<std::string, std::string> hadoop_conf;
    for (const bool iceberg_writer : {false, true}) {
        for (const bool enabled : {false, true}) {
            for (const bool bloom : {false, true}) {
                TQueryOptions query_options;
                query_options.__set_enable_parquet_write_page_index(enabled);
                query_options.__set_enable_parquet_write_bloom_filter(bloom);
                query_options.__set_parquet_write_data_page_size(1024);
                RuntimeState state(query_options, TQueryGlobals());
                state.set_timezone("UTC");
                auto block = page_index_block();
                auto exprs = MockSlotRef::create_mock_contexts(block.get_data_types());
                const auto name = "page_index_" + UniqueId::gen_uid().to_string();
                _file_path = "./" + name + "-0.parquet";
                TDataSink sink;
                if (iceberg_writer) {
                    VIcebergPartitionWriter writer(sink, {}, exprs, *schema, &json,
                                                   {"id", "value", "all_null"},
                                                   {.location = IcebergOutputLocation(".", "."),
                                                    .file_type = TFileType::FILE_LOCAL,
                                                    .broker_addresses = {}},
                                                   name, 0, TFileFormatType::FORMAT_PARQUET,
                                                   TFileCompressType::PLAIN, hadoop_conf);
                    ASSERT_TRUE(writer.open(&state, nullptr, nullptr).ok());
                    ASSERT_TRUE(writer.write(block).ok());
                    ASSERT_TRUE(writer.close(Status::OK()).ok());
                } else {
                    VHivePartitionWriter writer(sink, "", TUpdateMode::APPEND, exprs,
                                                {"id", "value", "all_null"},
                                                {.write_path = ".",
                                                 .original_write_path = ".",
                                                 .target_path = ".",
                                                 .file_type = TFileType::FILE_LOCAL,
                                                 .broker_addresses = {}},
                                                name, 0, TFileFormatType::FORMAT_PARQUET,
                                                TFileCompressType::PLAIN, nullptr, hadoop_conf);
                    ASSERT_TRUE(writer.open(&state, nullptr).ok());
                    ASSERT_TRUE(writer.write(block).ok());
                    ASSERT_TRUE(writer.close(Status::OK()).ok());
                }
                check_page_indexes(enabled);
                auto reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
                for (int group = 0; group < reader->metadata()->num_row_groups(); ++group) {
                    auto metadata = reader->metadata()->RowGroup(group);
                    for (int column = 0; column < metadata->num_columns(); ++column) {
                        EXPECT_EQ(bloom,
                                  metadata->ColumnChunk(column)->bloom_filter_offset().has_value());
                        EXPECT_EQ(bloom,
                                  metadata->ColumnChunk(column)->bloom_filter_length().has_value());
                    }
                }
                ASSERT_TRUE(_fs->delete_file(_file_path).ok());
            }
        }
    }
}

TEST_F(VParquetWriterTest, IcebergSplitOffsetsIncludeDictionaryPages) {
    check_split_offsets(3, true);
}

TEST_F(VParquetWriterTest, IcebergSplitOffsetsWithoutDictionary) {
    check_split_offsets(3, false);
}

TEST_F(VParquetWriterTest, IcebergSplitOffsetsSingleRowGroup) {
    check_split_offsets(1, true);
}

TEST_F(VParquetWriterTest, IcebergSplitOffsetsEmptyFile) {
    check_split_offsets(0, true);
}

TEST_F(VParquetWriterTest, RejectsFileOutputIncludingNestedTypes) {
    const auto file = std::make_shared<DataTypeFile>();
    const auto nullable_file = make_nullable(file);
    const auto string = make_nullable(std::make_shared<DataTypeString>());
    const auto array = make_nullable(std::make_shared<DataTypeArray>(nullable_file));
    const auto map = make_nullable(std::make_shared<DataTypeMap>(string, nullable_file));
    const DataTypes types {
            file,
            nullable_file,
            array,
            map,
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {file}, Strings {"file"})),
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {array, map},
                                                           Strings {"files", "by_name"})),
            make_nullable(std::make_shared<DataTypeArray>(map))};
    const std::string iceberg_json =
            R"({"type":"struct","schema-id":0,"fields":[{"id":1,"name":"f","required":false,"type":"string"}]})";
    const auto iceberg_schema = iceberg::SchemaParser::from_json(iceberg_json);
    RuntimeState state;
    state.set_timezone("UTC");
    for (const auto& type : types) {
        SCOPED_TRACE(type->get_name());
        // Check inferred names, explicit Parquet column names, and Iceberg schemas.
        for (int schema_mode = 0; schema_mode < 3; ++schema_mode) {
            SCOPED_TRACE(schema_mode);
            io::FileWriterPtr file_writer;
            ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
            const auto contexts = MockSlotRef::create_mock_contexts(DataTypes {type});
            std::unique_ptr<VParquetWriter> transformer;
            if (schema_mode == 1) {
                TParquetSchema schema;
                schema.__set_schema_column_name("f");
                transformer = std::make_unique<VParquetWriter>(&state, file_writer.get(), contexts,
                                                               std::vector<TParquetSchema> {schema},
                                                               false, ParquetFileOptions {});
            } else if (schema_mode == 2) {
                transformer = std::make_unique<VIcebergParquetWriter>(
                        &state, file_writer.get(), contexts, std::vector<std::string> {"f"}, false,
                        ParquetFileOptions {}, &iceberg_json, *iceberg_schema);
            } else {
                transformer = std::make_unique<VParquetWriter>(&state, file_writer.get(), contexts,
                                                               std::vector<std::string> {"f"},
                                                               false, ParquetFileOptions {});
            }
            const auto status = transformer->open();
            EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) << status;
            EXPECT_NE(status.to_string().find("Parquet output does not support type"),
                      std::string::npos);
            EXPECT_EQ(transformer->written_len(), 0);
            EXPECT_TRUE(transformer->close().ok());
        }
    }
}

TEST_F(VParquetWriterTest, OrdinaryScalarAndNestedOutputStillWrites) {
    const auto integer = make_nullable(std::make_shared<DataTypeInt32>());
    const auto nested = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {make_nullable(std::make_shared<DataTypeArray>(integer)),
                       make_nullable(std::make_shared<DataTypeMap>(
                               make_nullable(std::make_shared<DataTypeString>()), integer))},
            Strings {"items", "by_name"}));
    const DataTypes types {integer, nested};
    const auto contexts = MockSlotRef::create_mock_contexts(types);
    RuntimeState state;
    state.set_timezone("UTC");
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    VParquetWriter transformer(&state, file_writer.get(), contexts,
                               std::vector<std::string> {"i", "s"}, false, ParquetFileOptions {});
    ASSERT_TRUE(transformer.open().ok());
    Block block;
    for (size_t i = 0; i < types.size(); ++i) {
        auto column = types[i]->create_column();
        column->insert_default();
        block.insert({std::move(column), types[i], i == 0 ? "i" : "s"});
    }
    ASSERT_TRUE(transformer.write(block).ok());
    ASSERT_TRUE(transformer.close().ok());
    const auto reader = ::parquet::ParquetFileReader::OpenFile(_file_path);
    EXPECT_EQ(reader->metadata()->num_rows(), 1);
    EXPECT_EQ(reader->metadata()->schema()->group_node()->field_count(), 2);
}

TEST_F(VParquetWriterTest, WritesIcebergPrimitiveAndCollectsMetrics) {
    auto type = make_nullable(std::make_shared<DataTypeInt32>());
    auto output_exprs = MockSlotRef::create_mock_contexts(DataTypes {type});
    const std::string json =
            R"({"type":"struct","fields":[{"id":7,"name":"value","required":false,"type":"int"}]})";
    auto schema = iceberg::SchemaParser::from_json(json);
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                .parquet_version = TParquetVersion::PARQUET_1_0,
                                .parquet_disable_dictionary = false,
                                .enable_int96_timestamps = false};
    VIcebergParquetWriter writer(&state, file_writer.get(), output_exprs, {"value"}, false, options,
                                 &json, *schema);
    ASSERT_TRUE(writer.open().ok());
    auto column = type->create_column();
    column->insert(Field::create_field<TYPE_INT>(1));
    column->insert_default();
    column->insert(Field::create_field<TYPE_INT>(3));
    Block block;
    block.insert({std::move(column), type, "value"});
    ASSERT_TRUE(writer.write(block).ok());
    ASSERT_TRUE(writer.close().ok());
    TIcebergColumnStats stats;
    ASSERT_TRUE(writer.collect_file_statistics_after_close(&stats).ok());
    // Moving statistics into the Iceberg writer must preserve logical field IDs and null counts.
    ASSERT_EQ(1, stats.value_counts.size());
    EXPECT_EQ(3, stats.value_counts.at(7));
    EXPECT_EQ(1, stats.null_value_counts.at(7));
    EXPECT_GT(stats.column_sizes.at(7), 0);
    EXPECT_EQ(std::string("\x01\x00\x00\x00", 4), stats.lower_bounds.at(7));
    EXPECT_EQ(std::string("\x03\x00\x00\x00", 4), stats.upper_bounds.at(7));
}

TEST_F(VParquetWriterTest, IcebergOmitsBoundsWhenLaterRowGroupLacksBounds) {
    ASSERT_NO_FATAL_FAILURE(
            check_iceberg_string_bounds({"z", std::string(5000, 'a')}, std::nullopt));
}

TEST_F(VParquetWriterTest, IcebergOmitsBoundsWhenFirstRowGroupLacksBounds) {
    ASSERT_NO_FATAL_FAILURE(
            check_iceberg_string_bounds({std::string(5000, 'z'), "a"}, std::nullopt));
}

TEST_F(VParquetWriterTest, IcebergKeepsBoundsAcrossAllNullRowGroups) {
    ASSERT_NO_FATAL_FAILURE(check_iceberg_string_bounds(
            {std::nullopt, "z", std::nullopt}, std::make_pair(std::string("z"), std::string("z"))));
}

TEST_F(VParquetWriterTest, IcebergMergesCompleteRowGroupBounds) {
    ASSERT_NO_FATAL_FAILURE(check_iceberg_string_bounds(
            {"z", "a"}, std::make_pair(std::string("a"), std::string("z"))));
}

TEST_F(VParquetWriterTest, SpatialOptionalFilesPreserveAnnotationsBytesAndNullRows) {
    const DataTypes types {
            std::make_shared<DataTypeSpatial>(TYPE_GEOMETRY, "EPSG:3857"),
            std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY, "OGC:CRS84", "spherical"),
            std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY, "OGC:CRS84", "vincenty"),
            std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY, "OGC:CRS84", "thomas"),
            std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY, "OGC:CRS84", "andoyer"),
            std::make_shared<DataTypeSpatial>(TYPE_GEOGRAPHY, "OGC:CRS84", "karney")};
    for (const auto& spatial : types) {
        check_spatial_file(spatial);
    }
}

TEST_F(VParquetWriterTest, SpatialEmbeddedNullCrsSurvivesSchemaJsonAndParquetRoundTrip) {
    // Java 1.12 reload retains an internal NUL for either kind. Geography also admits custom)\0zone,
    // which previously became geography(custom) and wrote a different CRS into the footer.
    for (const auto& crs : {std::string("custom:\0zone", 12), std::string("custom)\0zone", 12)}) {
        SCOPED_TRACE(crs);
        check_spatial_crs_files(crs);
    }
}

TEST_F(VParquetWriterTest, SpatialSchemaObjectCrsBytesSurviveParquetRoundTrip) {
    // SDK-created schema objects preserve these identities. Java 1.12 metadata reload may trim
    // edge whitespace or reject delimiters; this test covers the supplied-schema/BE boundary.
    for (const std::string crs : {" custom:zone ", "\tcustom:zone\t", " \t",
                                  "Custom:Zone(Inner(A))", "Custom:Comma,Token"}) {
        SCOPED_TRACE(crs);
        check_spatial_crs_files(crs);
    }
}

TEST_F(VParquetWriterTest, RejectsReferencedSpatialCrsBeforeOpeningParquet) {
    for (const std::string crs : {"projjson:my_crs", "PrOjJsOn:my_crs"}) {
        for (const auto primitive : {TYPE_GEOMETRY, TYPE_GEOGRAPHY}) {
            auto type = make_nullable(std::make_shared<DataTypeSpatial>(primitive, crs));
            const std::string schema_type = primitive == TYPE_GEOMETRY
                                                    ? "geometry(" + crs + ")"
                                                    : "geography(" + crs + ",spherical)";
            const std::string json =
                    "{\"type\":\"struct\",\"fields\":[{\"id\":1,\"name\":\"shape\","
                    "\"required\":false,\"type\":\"" +
                    schema_type + "\"}]}";
            auto schema = iceberg::SchemaParser::from_json(json);
            auto expressions = MockSlotRef::create_mock_contexts(DataTypes {type});
            io::FileWriterPtr output;
            ASSERT_TRUE(_fs->create_file(_file_path, &output).ok());
            RuntimeState state;
            state.set_timezone("UTC");
            ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                        .parquet_version = TParquetVersion::PARQUET_2_LATEST};
            VIcebergParquetWriter writer(&state, output.get(), expressions, {"shape"}, false,
                                         options, &json, *schema);
            const auto status = writer.open();
            ASSERT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("Referenced spatial CRS"), std::string::npos);
        }
    }
}

TEST_F(VParquetWriterTest, NestedSpatialFilesKeepLogicalLeavesAndNullableValues) {
    const std::string wkb(
            "\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0?\x00\x00\x00\x00\x00\x00\x00@", 21);
    for (auto primitive : {TYPE_GEOMETRY, TYPE_GEOGRAPHY}) {
        auto spatial = std::make_shared<DataTypeSpatial>(primitive);
        const std::string geo = primitive == TYPE_GEOMETRY ? "geometry" : "geography";
        for (int layout = 0; layout < 4; ++layout) {
            DataTypePtr value_type = make_nullable(spatial);
            auto leaf = value_type->create_column();
            leaf->insert_data(wkb.data(), wkb.size());
            leaf->insert_default();
            // This visible child is hidden by a NULL container in every layout.
            leaf->insert_data("bad", 3);
            ColumnPtr values = std::move(leaf);
            std::string value_json = "\"" + geo + "\"";
            int leaf_id = layout == 2 ? 3 : layout == 3 ? 5 : 2;
            if (layout == 1 || layout == 3) {
                value_type = make_nullable(std::make_shared<DataTypeStruct>(DataTypes {value_type},
                                                                            Strings {"shape"}));
                auto nulls = ColumnUInt8::create();
                nulls->get_data().assign({0, 0, 1});
                values = ColumnNullable::create(ColumnStruct::create(Columns {values}),
                                                std::move(nulls));
                value_json = "{\"type\":\"struct\",\"fields\":[{\"id\":" + std::to_string(leaf_id) +
                             ",\"name\":\"shape\",\"required\":false,\"type\":" + value_json +
                             "}]}";
            }
            if (layout == 0 || layout == 3) {
                value_type = make_nullable(std::make_shared<DataTypeArray>(value_type));
                auto offsets = ColumnArray::ColumnOffsets::create();
                offsets->get_data().assign({2, 3});
                auto nulls = ColumnUInt8::create();
                nulls->get_data().assign({0, 1});
                values = ColumnNullable::create(ColumnArray::create(values, std::move(offsets)),
                                                std::move(nulls));
                value_json =
                        "{\"type\":\"list\",\"element-id\":" + std::to_string(layout == 0 ? 2 : 4) +
                        ",\"element-required\":false,\"element\":" + value_json + "}";
            }
            if (layout == 2 || layout == 3) {
                value_type = make_nullable(std::make_shared<DataTypeMap>(
                        make_nullable(std::make_shared<DataTypeString>()), value_type));
                auto keys = ColumnString::create();
                auto offsets = ColumnArray::ColumnOffsets::create();
                if (layout == 2) {
                    for (const auto* key : {"a", "b", "c"}) {
                        keys->insert_data(key, 1);
                    }
                    offsets->get_data().assign({2, 3});
                } else {
                    keys->insert_data("a", 1);
                    keys->insert_data("b", 1);
                    offsets->get_data().assign({1, 2});
                }
                auto nulls = ColumnUInt8::create();
                nulls->get_data().assign({0, 1});
                values = ColumnNullable::create(ColumnMap::create(make_nullable(std::move(keys)),
                                                                  values, std::move(offsets)),
                                                std::move(nulls));
                value_json =
                        "{\"type\":\"map\",\"key-id\":2,\"key\":\"string\","
                        "\"value-id\":3,\"value-required\":false,\"value\":" +
                        value_json + "}";
            }
            const std::string json =
                    "{\"type\":\"struct\",\"fields\":[{\"id\":1,\"name\":\"payload\","
                    "\"required\":false,\"type\":" +
                    value_json + "}]}";
            auto schema = iceberg::SchemaParser::from_json(json);
            auto expressions = MockSlotRef::create_mock_contexts(DataTypes {value_type});
            io::FileWriterPtr file_writer;
            ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
            RuntimeState state;
            state.set_timezone("UTC");
            ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                        .parquet_version = TParquetVersion::PARQUET_2_LATEST};
            VIcebergParquetWriter writer(&state, file_writer.get(), expressions, {"payload"}, false,
                                         options, &json, *schema);
            ASSERT_TRUE(writer.open().ok());
            Block block({ColumnWithTypeAndName(values, value_type, "payload")});
            ASSERT_TRUE(writer.write(block).ok());
            ASSERT_TRUE(writer.close().ok());
            auto reader = ::parquet::ParquetFileReader::OpenFile(_file_path);
            const auto* file_schema = reader->metadata()->schema();
            int column_index = file_schema->num_columns() - 1;
            const auto* descriptor = file_schema->Column(column_index);
            EXPECT_EQ(descriptor->schema_node()->field_id(), leaf_id);
            const int definition_levels[] = {3, 2, 3, 6};
            check_spatial_annotation(*spatial, *descriptor, definition_levels[layout]);
            auto binary_reader = std::static_pointer_cast<::parquet::ByteArrayReader>(
                    reader->RowGroup(0)->Column(column_index));
            int16_t definitions[16];
            int16_t repetitions[16];
            ::parquet::ByteArray binaries[16];
            int64_t count = 0;
            EXPECT_GT(binary_reader->ReadBatch(16, definitions, repetitions, binaries, &count), 0);
            ASSERT_EQ(count, 1);
            EXPECT_EQ(std::string(reinterpret_cast<const char*>(binaries[0].ptr), binaries[0].len),
                      wkb);
        }
    }
}

TEST_F(VParquetWriterTest, NestedSpatialValidationRespectsNullParentsAndConstants) {
    for (auto primitive : {TYPE_GEOMETRY, TYPE_GEOGRAPHY}) {
        auto spatial = std::make_shared<DataTypeSpatial>(primitive);
        auto leaf = spatial->create_column();
        leaf->insert_data("bad", 3);
        auto keys = ColumnString::create();
        keys->insert_data("key", 3);
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(1);
        DataTypes types {std::make_shared<DataTypeArray>(spatial),
                         std::make_shared<DataTypeMap>(std::make_shared<DataTypeString>(), spatial),
                         std::make_shared<DataTypeStruct>(DataTypes {spatial}, Strings {"shape"})};
        Columns columns {ColumnArray::create(leaf->get_ptr(), offsets->get_ptr()),
                         ColumnMap::create(std::move(keys), leaf->get_ptr(), offsets->get_ptr()),
                         ColumnStruct::create(Columns {leaf->get_ptr()})};
        for (size_t i = 0; i < types.size(); ++i) {
            Block visible({ColumnWithTypeAndName(columns[i], types[i], "payload")});
            EXPECT_FALSE(validate_spatial_wkb_inputs(visible, {0}).ok());
            auto nulls = ColumnUInt8::create(1, 1);
            ColumnPtr hidden = ColumnNullable::create(columns[i], std::move(nulls));
            auto type = make_nullable(types[i]);
            Block absent({ColumnWithTypeAndName(hidden, type, "payload")});
            EXPECT_TRUE(validate_spatial_wkb_inputs(absent, {0}).ok());
            Block constant(
                    {ColumnWithTypeAndName(ColumnConst::create(hidden, 4), type, "payload")});
            EXPECT_TRUE(validate_spatial_wkb_inputs(constant, {0}).ok());
        }
    }
}

TEST_F(VParquetWriterTest, WritesIcebergVariantAndCollectsLogicalMetrics) {
    auto variant_type = std::make_shared<DataTypeVariantV2>();
    auto nullable_variant_type = make_nullable(variant_type);
    VExprContextSPtrs output_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {nullable_variant_type});

    const std::string schema_json = R"({
        "type": "struct",
        "fields": [
            {"id": 2, "name": "payload", "required": false, "type": "variant"}
        ]
    })";
    std::unique_ptr<iceberg::Schema> schema = iceberg::SchemaParser::from_json(schema_json);

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                .parquet_version = TParquetVersion::PARQUET_1_0,
                                .parquet_disable_dictionary = false,
                                .enable_int96_timestamps = false};
    VIcebergParquetWriter transformer(&state, file_writer.get(), output_exprs, {"payload"}, false,
                                      options, &schema_json, *schema);
    ASSERT_TRUE(transformer.open().ok());

    JsonStringToVariantEncoder encoder(
            {.max_json_key_length = 1024, .throw_on_invalid_json = true});
    for (std::string_view json : {std::string_view {R"({"name":"doris","n":1})"},
                                  std::string_view {"null"}, std::string_view {R"([1,2,3])"}}) {
        encoder.add_json({json.data(), json.size()});
    }
    auto variant_column = ColumnVariantV2::create();
    variant_column->insert_encoded_batch(encoder.finish_batch());
    auto null_map = ColumnUInt8::create();
    null_map->get_data().assign({0, 0, 1});
    auto nullable_column = ColumnNullable::create(std::move(variant_column), std::move(null_map));

    Block block;
    block.insert(
            ColumnWithTypeAndName(std::move(nullable_column), nullable_variant_type, "payload"));
    ASSERT_TRUE(transformer.write(block).ok());
    ASSERT_TRUE(transformer.close().ok());

    TIcebergColumnStats stats;
    ASSERT_TRUE(transformer.collect_file_statistics_after_close(&stats).ok());
    EXPECT_EQ(0, stats.column_sizes.count(-1));
    EXPECT_EQ(0, stats.value_counts.count(-1));
    EXPECT_EQ(0, stats.null_value_counts.count(-1));
    EXPECT_EQ(0, stats.column_sizes.count(2));
    ASSERT_EQ(1, stats.value_counts.count(2));
    EXPECT_EQ(3, stats.value_counts.at(2));
    ASSERT_TRUE(stats.__isset.null_value_counts);
    ASSERT_EQ(1, stats.null_value_counts.count(2));
    EXPECT_EQ(1, stats.null_value_counts.at(2));
    if (stats.__isset.lower_bounds) {
        EXPECT_EQ(0, stats.lower_bounds.count(2));
    }
    if (stats.__isset.upper_bounds) {
        EXPECT_EQ(0, stats.upper_bounds.count(2));
    }

    auto reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
    const auto* root = reader->metadata()->schema()->group_node();
    ASSERT_EQ(1, root->field_count());
    const auto& payload = root->field(0);
    ASSERT_NE(nullptr, payload->logical_type());
    EXPECT_TRUE(payload->logical_type()->is_variant());
    EXPECT_EQ(2, payload->field_id());
    const auto& payload_group = static_cast<const ::parquet::schema::GroupNode&>(*payload);
    ASSERT_EQ(2, payload_group.field_count());
    EXPECT_EQ(-1, payload_group.field(0)->field_id());
    EXPECT_EQ(-1, payload_group.field(1)->field_id());
}

TEST_F(VParquetWriterTest, WritesNestedIcebergVariant) {
    auto variant_type = std::make_shared<DataTypeVariantV2>();
    auto array_type = std::make_shared<DataTypeArray>(variant_type);
    auto nullable_array_type = make_nullable(array_type);
    VExprContextSPtrs output_exprs =
            MockSlotRef::create_mock_contexts(DataTypes {nullable_array_type});

    const std::string schema_json = R"({
        "type": "struct",
        "fields": [
            {
                "id": 2,
                "name": "events",
                "required": false,
                "type": {
                    "type": "list",
                    "element-id": 3,
                    "element": "variant",
                    "element-required": false
                }
            }
        ]
    })";
    std::unique_ptr<iceberg::Schema> schema = iceberg::SchemaParser::from_json(schema_json);

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("UTC");
    ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                .parquet_version = TParquetVersion::PARQUET_1_0,
                                .parquet_disable_dictionary = false,
                                .enable_int96_timestamps = false};
    VIcebergParquetWriter transformer(&state, file_writer.get(), output_exprs, {"events"}, false,
                                      options, &schema_json, *schema);
    ASSERT_TRUE(transformer.open().ok());

    JsonStringToVariantEncoder encoder(
            {.max_json_key_length = 1024, .throw_on_invalid_json = true});
    for (std::string_view json :
         {std::string_view {R"({"kind":"nested"})"}, std::string_view {"null"},
          std::string_view {"{}"}, std::string_view {"7"}}) {
        encoder.add_json({json.data(), json.size()});
    }
    auto variant_values = ColumnVariantV2::create();
    variant_values->insert_encoded_batch(encoder.finish_batch());
    auto element_nulls = ColumnUInt8::create();
    element_nulls->get_data().assign({0, 0, 1, 0});
    auto nullable_values =
            ColumnNullable::create(std::move(variant_values), std::move(element_nulls));
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->get_data().assign({3, 4});
    auto events = ColumnArray::create(std::move(nullable_values), std::move(offsets));
    auto outer_nulls = ColumnUInt8::create();
    outer_nulls->get_data().assign({0, 1});
    auto nullable_events = ColumnNullable::create(std::move(events), std::move(outer_nulls));

    Block block;
    block.insert(ColumnWithTypeAndName(std::move(nullable_events), nullable_array_type, "events"));
    ASSERT_TRUE(transformer.write(block).ok());
    ASSERT_TRUE(transformer.close().ok());

    TIcebergColumnStats stats;
    ASSERT_TRUE(transformer.collect_file_statistics_after_close(&stats).ok());
    EXPECT_EQ(0, stats.value_counts.count(-1));
    EXPECT_EQ(0, stats.null_value_counts.count(-1));
    ASSERT_EQ(1, stats.value_counts.count(3));
    EXPECT_EQ(0, stats.lower_bounds.count(3));
    EXPECT_EQ(0, stats.upper_bounds.count(3));

    auto reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
    const auto* root = reader->metadata()->schema()->group_node();
    const auto& events_group = static_cast<const ::parquet::schema::GroupNode&>(*root->field(0));
    const auto& list_group =
            static_cast<const ::parquet::schema::GroupNode&>(*events_group.field(0));
    const auto& element = list_group.field(0);
    ASSERT_NE(nullptr, element->logical_type());
    EXPECT_TRUE(element->logical_type()->is_variant());
    EXPECT_EQ(3, element->field_id());
}

TEST_F(VParquetWriterTest, IcebergDecimalBoundsUseMinimalSignedBytes) {
    for (const auto& [unscaled, expected] :
         std::vector<std::pair<int64_t, std::string>> {{0, std::string("\x00", 1)},
                                                       {1, std::string("\x01", 1)},
                                                       {127, std::string("\x7f", 1)},
                                                       {128, std::string("\x00\x80", 2)},
                                                       {255, std::string("\x00\xff", 2)},
                                                       {256, std::string("\x01\x00", 2)},
                                                       {-1, std::string("\xff", 1)},
                                                       {-128, std::string("\x80", 1)},
                                                       {-129, std::string("\xff\x7f", 2)},
                                                       {-256, std::string("\xff\x00", 2)}}) {
        SCOPED_TRACE("unscaled=" + std::to_string(unscaled));
        check_decimal_bounds(unscaled, expected);
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): keep schema and value assertions together.
TEST_F(VParquetWriterTest, WritesInt64TimestampSemantics) {
    DataTypes types {DataTypeFactory::instance().create_data_type(TYPE_DATETIMEV2, false, 0, 6),
                     DataTypeFactory::instance().create_data_type(TYPE_TIMESTAMPTZ, false, 0, 6)};
    VExprContextSPtrs output_exprs = MockSlotRef::create_mock_contexts(types);

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("Asia/Shanghai");
    ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                .parquet_version = TParquetVersion::PARQUET_1_0,
                                .parquet_disable_dictionary = false,
                                .enable_int96_timestamps = false};
    VParquetWriter transformer(&state, file_writer.get(), output_exprs,
                               std::vector<std::string> {"local_time", "instant"}, false, options);
    ASSERT_TRUE(transformer.open().ok());
    Block block;
    DateV2Value<DateTimeV2ValueType> value;
    value.unchecked_set_time(2023, 4, 20, 0, 0, 0, 123456);
    const auto packed = value.to_date_int_val();
    for (size_t index = 0; index < types.size(); ++index) {
        auto column = types[index]->create_column();
        column->insert_data(reinterpret_cast<const char*>(&packed), sizeof(packed));
        block.insert({std::move(column), types[index], index == 0 ? "local_time" : "instant"});
    }
    ASSERT_TRUE(transformer.write(block).ok());
    ASSERT_TRUE(transformer.close().ok());

    auto reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
    const auto* root = reader->metadata()->schema()->group_node();
    ASSERT_EQ(2, root->field_count());
    ASSERT_NE(nullptr, root->field(0)->logical_type());
    ASSERT_NE(nullptr, root->field(1)->logical_type());
    // Local DATETIMEV2 must not acquire instant semantics from the writer session timezone.
    EXPECT_NE(std::string::npos,
              root->field(0)->logical_type()->ToString().find("isAdjustedToUTC=false"));
    EXPECT_NE(std::string::npos,
              root->field(1)->logical_type()->ToString().find("isAdjustedToUTC=true"));
    auto input = arrow::io::ReadableFile::Open(_file_path);
    ASSERT_TRUE(input.ok());
    auto arrow_reader = ::parquet::arrow::OpenFile(*input, arrow::default_memory_pool());
    ASSERT_TRUE(arrow_reader.ok());
    auto table_result = (*arrow_reader)->ReadTable();
    ASSERT_TRUE(table_result.ok()) << table_result.status();
    const auto& table = *table_result;
    ASSERT_EQ(1, table->num_rows());
    for (int index = 0; index < 2; ++index) {
        const auto& timestamp =
                assert_cast<const arrow::TimestampArray&>(*table->column(index)->chunk(0));
        // Local time uses UTC coordinates without shifting; TIMESTAMPTZ is already stored in UTC.
        EXPECT_EQ(1681948800123456LL, timestamp.Value(0));
    }
}

TEST_F(VParquetWriterTest, WritesInt96DatetimeUsingWriterTimezone) {
    auto datetime_type = DataTypeFactory::instance().create_data_type(TYPE_DATETIMEV2, false, 0, 6);
    VExprContextSPtrs output_exprs = MockSlotRef::create_mock_contexts(DataTypes {datetime_type});

    io::FileWriterPtr file_writer;
    ASSERT_TRUE(_fs->create_file(_file_path, &file_writer).ok());
    RuntimeState state;
    state.set_timezone("Asia/Shanghai");
    ParquetFileOptions options {.compression_type = TParquetCompressionType::UNCOMPRESSED,
                                .parquet_version = TParquetVersion::PARQUET_1_0,
                                .parquet_disable_dictionary = false,
                                .enable_int96_timestamps = true};
    VParquetWriter transformer(&state, file_writer.get(), output_exprs, {"local_time"}, false,
                               options);
    ASSERT_TRUE(transformer.open().ok());

    DateV2Value<DateTimeV2ValueType> datetime;
    const std::string format = "%Y-%m-%d %H:%i:%s.%f";
    const std::string value = "2023-04-20 00:00:00.123456";
    ASSERT_TRUE(datetime.from_date_format_str(format.data(), format.size(), value.data(),
                                              value.size()));
    auto column = ColumnDateTimeV2::create();
    column->insert_value(datetime);
    Block block;
    block.insert(ColumnWithTypeAndName(std::move(column), datetime_type, "local_time"));
    const auto write_status = transformer.write(block);
    ASSERT_TRUE(write_status.ok()) << write_status.to_string();
    ASSERT_TRUE(transformer.close().ok());

    auto physical_reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
    const auto* root = physical_reader->metadata()->schema()->group_node();
    ASSERT_EQ(1, root->field_count());
    const auto& primitive = assert_cast<const ::parquet::schema::PrimitiveNode&>(*root->field(0));
    EXPECT_EQ(::parquet::Type::INT96, primitive.physical_type());

    auto input_result = arrow::io::ReadableFile::Open(_file_path);
    ASSERT_TRUE(input_result.ok()) << input_result.status();
    auto arrow_reader_result =
            ::parquet::arrow::OpenFile(*input_result, arrow::default_memory_pool());
    ASSERT_TRUE(arrow_reader_result.ok()) << arrow_reader_result.status();
    std::unique_ptr<::parquet::arrow::FileReader> arrow_reader = std::move(*arrow_reader_result);
    auto table_result = arrow_reader->ReadTable();
    ASSERT_TRUE(table_result.ok()) << table_result.status();
    const auto& table = *table_result;
    ASSERT_EQ(1, table->num_rows());
    const auto& timestamp = assert_cast<const arrow::TimestampArray&>(*table->column(0)->chunk(0));
    const auto& timestamp_type = assert_cast<const arrow::TimestampType&>(*timestamp.type());
    int64_t epoch_micros = timestamp.Value(0);
    if (timestamp_type.unit() == arrow::TimeUnit::NANO) {
        epoch_micros /= 1000;
    }
    // Hive-compatible INT96 encodes the UTC instant for the writer's local DATETIMEV2 value.
    EXPECT_EQ(1681920000123456LL, epoch_micros);
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity): assertions cover the catalog timezone matrix.
TEST_F(VParquetWriterTest, HiveInt96HonorsCatalogTimezoneContract) {
    auto datetime_type = DataTypeFactory::instance().create_data_type(TYPE_DATETIMEV2, false, 0, 6);
    VExprContextSPtrs output_exprs = MockSlotRef::create_mock_contexts(DataTypes {datetime_type});
    const std::map<std::string, std::string> hadoop_conf;
    // The insert session must not override either a named catalog zone or explicit wall-clock mode.
    for (const auto& [catalog_zone, expected_micros] :
         std::vector<std::pair<std::optional<std::string>, int64_t>> {
                 {std::nullopt, 1681920000123456LL},
                 {"", 1681948800123456LL},
                 {"UTC", 1681948800123456LL},
                 {"+05:45", 1681928100123456LL},
                 {"America/Los_Angeles", 1681974000123456LL}}) {
        SCOPED_TRACE(catalog_zone.value_or("legacy"));
        TDataSink sink;
        if (catalog_zone.has_value()) {
            sink.hive_table_sink.__set_hive_parquet_time_zone(*catalog_zone);
        }
        RuntimeState state;
        state.set_timezone("Asia/Shanghai");
        const std::string file_name = "hive_int96_" + UniqueId::gen_uid().to_string();
        VHivePartitionWriter writer(sink, "", TUpdateMode::APPEND, output_exprs, {"local_time"},
                                    {.write_path = ".",
                                     .original_write_path = ".",
                                     .target_path = ".",
                                     .file_type = TFileType::FILE_LOCAL,
                                     .broker_addresses = {}},
                                    file_name, 0, TFileFormatType::FORMAT_PARQUET,
                                    TFileCompressType::PLAIN, nullptr, hadoop_conf);
        _file_path = "./" + file_name + "-0.parquet";
        ASSERT_TRUE(writer.open(&state, nullptr).ok());
        DateV2Value<DateTimeV2ValueType> datetime;
        const std::string format = "%Y-%m-%d %H:%i:%s.%f";
        const std::string value = "2023-04-20 00:00:00.123456";
        ASSERT_TRUE(datetime.from_date_format_str(format.data(), format.size(), value.data(),
                                                  value.size()));
        auto column = ColumnDateTimeV2::create();
        column->insert_value(datetime);
        Block block;
        block.insert(ColumnWithTypeAndName(std::move(column), datetime_type, "local_time"));
        ASSERT_TRUE(writer.write(block).ok());
        ASSERT_TRUE(writer.close(Status::OK()).ok());
        auto physical_reader = ::parquet::ParquetFileReader::OpenFile(_file_path, false);
        EXPECT_EQ(::parquet::Type::INT96,
                  physical_reader->metadata()->schema()->Column(0)->physical_type());
        auto input = arrow::io::ReadableFile::Open(_file_path);
        ASSERT_TRUE(input.ok()) << input.status();
        auto reader = ::parquet::arrow::OpenFile(*input, arrow::default_memory_pool());
        ASSERT_TRUE(reader.ok()) << reader.status();
        auto table_result = (*reader)->ReadTable();
        ASSERT_TRUE(table_result.ok()) << table_result.status();
        const auto& table = *table_result;
        ASSERT_EQ(1, table->num_rows());
        const auto& timestamp =
                assert_cast<const arrow::TimestampArray&>(*table->column(0)->chunk(0));
        const auto& type = assert_cast<const arrow::TimestampType&>(*timestamp.type());
        EXPECT_EQ(expected_micros,
                  timestamp.Value(0) / (type.unit() == arrow::TimeUnit::NANO ? 1000 : 1));
        EXPECT_EQ("Asia/Shanghai", state.timezone());
        ASSERT_TRUE(_fs->delete_file(_file_path).ok());
    }
}

TEST_F(VParquetWriterTest, IcebergNanosecondsRoundTripWithoutCoercion) {
    const auto type = make_nullable(std::make_shared<DataTypeTimeStampNs>());
    auto exprs = MockSlotRef::create_mock_contexts(DataTypes {type});
    const std::string json =
            R"({"type":"struct","fields":[{"id":1,"name":"ts","required":false,"type":"timestamp_ns"}]})";
    auto schema = iceberg::SchemaParser::from_json(json);
    const std::map<std::string, std::string> hadoop_conf;
    TDataSink sink;
    RuntimeState state;
    state.set_timezone("Asia/Shanghai");
    const auto name = "iceberg_ns_" + UniqueId::gen_uid().to_string();
    _file_path = "./" + name + "-0.parquet";
    VIcebergPartitionWriter writer(sink, {}, exprs, *schema, &json, {"ts"},
                                   {.location = IcebergOutputLocation(".", "."),
                                    .file_type = TFileType::FILE_LOCAL,
                                    .broker_addresses = {}},
                                   name, 0, TFileFormatType::FORMAT_PARQUET,
                                   TFileCompressType::PLAIN, hadoop_conf);
    ASSERT_TRUE(writer.open(&state, nullptr, nullptr).ok());
    const std::vector<int64_t> nanos = {std::numeric_limits<int64_t>::min(), -1, 0, 1, 123456789,
                                        std::numeric_limits<int64_t>::max()};
    auto column = type->create_column();
    for (auto value : nanos) {
        column->insert(Field::create_field<TYPE_TIMESTAMP_NS>(TimeStampNsValue(value)));
    }
    column->insert_default();
    Block block({{std::move(column), type, "ts"}});
    auto status = writer.write(block);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto input = arrow::io::ReadableFile::Open(_file_path);
    ASSERT_TRUE(input.ok()) << input.status();
    auto reader = ::parquet::arrow::OpenFile(*input, arrow::default_memory_pool());
    ASSERT_TRUE(reader.ok()) << reader.status();
    auto table = (*reader)->ReadTable();
    ASSERT_TRUE(table.ok()) << table.status();
    const auto& values = assert_cast<const arrow::TimestampArray&>(*(*table)->column(0)->chunk(0));
    const auto& timestamp_type = assert_cast<const arrow::TimestampType&>(*values.type());
    EXPECT_EQ(arrow::TimeUnit::NANO, timestamp_type.unit());
    EXPECT_TRUE(timestamp_type.timezone().empty());
    ASSERT_EQ(nanos.size() + 1, values.length());
    for (size_t row = 0; row < nanos.size(); ++row) {
        EXPECT_EQ(nanos[row], values.Value(row));
    }
    EXPECT_TRUE(values.IsNull(nanos.size()));
}

} // namespace doris
