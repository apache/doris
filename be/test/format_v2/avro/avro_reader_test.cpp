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

#include "format_v2/avro/avro_reader.h"

#include <gtest/gtest.h>
#include <zstd.h>

#include <algorithm>
#include <array>
#include <avro/Compiler.hh>
#include <avro/DataFile.hh>
#include <avro/Generic.hh>
#include <chrono>
#include <cstring>
#include <fstream>
#include <iterator>
#include <tuple>

#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_varbinary.h"
#include "format_v2/avro/avro_container_reader.h"
#include "format_v2/column_mapper.h"
#include "format_v2/native_table_reader.h"
#include "format_v2/table/hive_reader.h"
#include "io/fs/file_reader.h"
#include "io/io_common.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "service/http/ev_http_server.h"
#include "service/http/http_channel.h"
#include "service/http/http_handler.h"
#include "storage/utils.h"
#include "testutil/scoped_temp_dir.h"
#include "util/defer_op.h"

namespace doris::format::avro {
namespace {

constexpr const char* ID_SCHEMA =
        R"({"type":"record","name":"r","fields":[{"name":"old_name","type":"long","field-id":11}]})";

class AvroProjectionTableReader final : public NativeTableReader {
public:
    explicit AvroProjectionTableReader(bool iceberg)
            : NativeTableReader(iceberg ? FileReadSemantics::iceberg() : FileReadSemantics {}) {}
};

class AvroReaderTest : public testing::Test {
protected:
    test::ScopedTempDirectory temp {"avro_reader"};
    RuntimeState state {TQueryOptions(), [] {
                            TQueryGlobals globals;
                            globals.__set_time_zone("UTC");
                            return globals;
                        }()};
    RuntimeProfile profile {"AvroReaderTest"};
    io::FileReaderStats io_stats;
    std::string path = (temp.path() / "data.avro").string();
    std::vector<ColumnDefinition> schema;
    std::shared_ptr<io::FileSystemProperties> properties =
            std::make_shared<io::FileSystemProperties>();
    std::optional<bool> hive_timestamp_skip_conversion;

    void write_ids(::avro::Codec codec, size_t rows = 8) {
        const auto avro_schema = ::avro::compileJsonSchemaFromString(ID_SCHEMA);
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32, codec);
        ::avro::GenericDatum datum(avro_schema);
        for (size_t i = 0; i < rows; ++i) {
            datum.value<::avro::GenericRecord>().fieldAt(0) = ::avro::GenericDatum(int64_t(i));
            writer.write(datum);
            // Force multiple blocks; split correctness must not depend on a single writer buffer.
            if (i % 2 == 1) {
                writer.flush();
            }
        }
        writer.close();
    }

    void write_raw_block(const ::avro::ValidSchema& avro_schema, ::avro::Codec codec,
                         const std::vector<uint8_t>& payload, int64_t count = 1) {
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                                codec);
            writer.close();
        }
        ::avro::DataFileReaderBase header(path.c_str());
        const auto header_size = header.previousSync();
        header.close();
        std::ifstream in(path, std::ios::binary);
        const std::string original((std::istreambuf_iterator<char>(in)), {});
        in.close();
        std::ofstream out(path, std::ios::binary);
        out.write(original.data(), header_size);
        auto write_long = [&](uint64_t value) {
            value *= 2;
            while (value >= 128) {
                out.put(static_cast<char>((value & 127) | 128));
                value >>= 7;
            }
            out.put(static_cast<char>(value));
        };
        write_long(count);
        write_long(payload.size());
        out.write(reinterpret_cast<const char*>(payload.data()), payload.size());
        out.write(original.data() + header_size - 16, 16);
    }

    void write_header_json(const std::string& json,
                           const std::optional<std::vector<uint8_t>>& payload = std::nullopt,
                           int64_t count = 1, size_t metadata_entries = 0,
                           const std::string& codec = {}) {
        std::ofstream out(path, std::ios::binary);
        out.write("Obj\x01", 4);
        auto write_long = [&](uint64_t value) {
            value *= 2;
            while (value >= 128) {
                out.put(static_cast<char>((value & 127) | 128));
                value >>= 7;
            }
            out.put(static_cast<char>(value));
        };
        write_long(1 + metadata_entries + !codec.empty());
        if (!codec.empty()) {
            write_long(10);
            out.write("avro.codec", 10);
            write_long(codec.size());
            out.write(codec.data(), codec.size());
        }
        const std::string key = "avro.schema";
        write_long(key.size());
        out.write(key.data(), key.size());
        write_long(json.size());
        out.write(json.data(), json.size());
        for (size_t i = 0; i < metadata_entries; ++i) {
            const auto metadata_key = "user-" + std::to_string(i);
            const std::string metadata_value = "metadata";
            write_long(metadata_key.size());
            out.write(metadata_key.data(), metadata_key.size());
            write_long(metadata_value.size());
            out.write(metadata_value.data(), metadata_value.size());
        }
        write_long(0);
        out.write("0123456789abcdef", 16);
        if (payload) {
            write_long(count);
            write_long(payload->size());
            out.write(reinterpret_cast<const char*>(payload->data()), payload->size());
            out.write("0123456789abcdef", 16);
        }
    }

    void check_compressed_frame(const std::string& codec, const std::vector<uint8_t>& bytes,
                                int delta) {
        const std::string json =
                R"({"type":"record","name":"r","fields":[{"name":"id","type":"int"}]})";
        auto payload = bytes;
        payload.resize(static_cast<size_t>(static_cast<int>(bytes.size()) + delta));
        // Use distinct file identities so a cached valid frame cannot mask a corrupt one.
        path = (temp.path() / (codec + "_" + std::to_string(delta) + ".avro")).string();
        write_header_json(json, payload, 1, 0, codec);
        auto input = reader();
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        auto status = input->open(request);
        if (delta == 0) {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(read_all(input.get(), block),
                      (std::vector<std::vector<std::string>> {{"42"}}));
        } else {
            size_t rows = 0;
            bool eof = false;
            if (status.ok()) {
                status = input->get_block(&block, &rows, &eof);
            }
            EXPECT_FALSE(status.ok());
            EXPECT_EQ(rows, 0);
        }
        EXPECT_TRUE(input->close().ok());
    }

    void check_immutable_metadata_count(size_t metadata_entries) {
        constexpr size_t count = 10000;
        const std::string json =
                R"({"type":"record","name":"r","fields":[{"name":"v","type":"int"}]})";
        write_header_json(json, std::vector<uint8_t>(count, 0), count, metadata_entries);
        auto input = reader();
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        ASSERT_TRUE(input->open(request).ok());
        const auto begin = std::chrono::steady_clock::now();
        const auto rows = read_all(input.get(), Block()).size();
        const auto nanos = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                   std::chrono::steady_clock::now() - begin)
                                   .count();
        EXPECT_EQ(rows, count);
        RecordProperty("metadata_" + std::to_string(metadata_entries) + "_count_ns",
                       std::to_string(nanos));
        {
            AvroContainerReader header(
                    input->_tracing_file_reader, nullptr, [](size_t) {},
                    [](const ::avro::GenericDatum&, bool) {},
                    [](size_t) { return std::shared_ptr<void> {}; }, nullptr);
            EXPECT_EQ(header.metadata("avro.schema"), json);
            // Cached accounting must retain every user header node, not omit immutable memory.
            EXPECT_GE(header.scratchBytes(), metadata_entries * 128);
        }
        EXPECT_TRUE(input->close().ok());
    }

    std::unique_ptr<AvroReader> reader(int64_t start = 0, int64_t size = -1,
                                       bool timestamp_tz = false, bool varbinary = false,
                                       std::optional<GlobalRowIdContext> context = std::nullopt,
                                       bool hive_compatible = false,
                                       bool iceberg_compatible = false) {
        auto dialect = SchemaInterpretation::STANDARD;
        if (hive_compatible) {
            dialect = SchemaInterpretation::HIVE;
        } else if (iceberg_compatible) {
            dialect = SchemaInterpretation::ICEBERG;
        }
        return dialect_reader(dialect, start, size, timestamp_tz, varbinary, context);
    }

    std::unique_ptr<AvroReader> dialect_reader(
            SchemaInterpretation dialect, int64_t start = 0, int64_t size = -1,
            bool timestamp_tz = false, bool varbinary = false,
            std::optional<GlobalRowIdContext> context = std::nullopt) {
        properties->system_type = TFileType::FILE_LOCAL;
        auto file = std::make_unique<io::FileDescription>();
        file->path = path;
        file->file_size = std::filesystem::file_size(path);
        file->range_start_offset = start;
        file->range_size = size;
        auto io_context = std::make_shared<io::IOContext>();
        io_context->file_reader_stats = &io_stats;
        return std::make_unique<AvroReader>(properties, file, io_context, &profile, timestamp_tz,
                                            varbinary, context, dialect);
    }

    Status scan_hive(DataTypePtr type, const std::string& literal, bool hdfs, Block* block,
                     const std::string& name = "v", TPushAggOp::type aggregate = TPushAggOp::NONE,
                     std::optional<std::vector<GlobalIndex>> count_columns = std::nullopt,
                     bool all_runtime_filters_applied = true, bool with_row_ids = false,
                     bool map_varbinary = false) {
        TFileScanRangeParams params;
        params.__set_file_type(TFileType::FILE_LOCAL);
        params.__set_format_type(TFileFormatType::FORMAT_AVRO);
        params.__set_enable_mapping_varbinary(map_varbinary);
        if (!literal.empty()) {
            if (hdfs) {
                THdfsConf conf;
                conf.__set_key("avro.schema.literal");
                conf.__set_value(literal);
                THdfsParams hdfs_params;
                hdfs_params.__set_hdfs_conf({conf});
                params.__set_hdfs_params(hdfs_params);
            } else {
                params.__set_properties({{"avro.schema.literal", literal}});
            }
        }
        if (hive_timestamp_skip_conversion.has_value()) {
            params.properties["hive.avro.timestamp.skip.conversion"] =
                    *hive_timestamp_skip_conversion ? "true" : "false";
            params.__isset.properties = true;
        }
        ColumnDefinition projected;
        projected.name = name;
        projected.identifier = Field::create_field<TYPE_STRING>(name);
        projected.type = make_nullable(type);
        hive::HiveReader table;
        auto status = table.init({.projected_columns = {projected},
                                  .conjuncts = {},
                                  .format = FileFormat::AVRO,
                                  .scan_params = &params,
                                  .io_ctx = std::make_shared<io::IOContext>(),
                                  .runtime_state = &state,
                                  .scanner_profile = &profile,
                                  .push_down_agg_type = aggregate,
                                  .push_down_count_columns = std::move(count_columns)});
        if (!status.ok()) {
            return status;
        }
        Defer close([&] { EXPECT_TRUE(table.close().ok()); });
        SplitReadOptions split;
        split.current_range.__set_path(path);
        split.current_range.__set_start_offset(0);
        split.current_range.__set_size(std::filesystem::file_size(path));
        split.current_range.__set_file_size(std::filesystem::file_size(path));
        split.current_split_format = FileFormat::AVRO;
        split.all_runtime_filters_applied = all_runtime_filters_applied;
        if (with_row_ids) {
            split.row_ids = std::vector<int64_t> {0};
        }
        RETURN_IF_ERROR(table.prepare_split(split));
        block->insert({projected.type->create_column(), projected.type, projected.name});
        bool eof = false;
        return table.get_block(block, &eof);
    }

    Status scan_projection(const std::vector<ColumnDefinition>& projected, Block* block,
                           bool iceberg_compatible = false) {
        TFileScanRangeParams params;
        params.__set_file_type(TFileType::FILE_LOCAL);
        params.__set_format_type(TFileFormatType::FORMAT_AVRO);
        AvroProjectionTableReader table(iceberg_compatible);
        RETURN_IF_ERROR(table.init({.projected_columns = projected,
                                    .conjuncts = {},
                                    .format = FileFormat::AVRO,
                                    .scan_params = &params,
                                    .io_ctx = std::make_shared<io::IOContext>(),
                                    .runtime_state = &state,
                                    .scanner_profile = &profile}));
        Defer close([&] { EXPECT_TRUE(table.close().ok()); });
        SplitReadOptions split;
        split.current_range.__set_path(path);
        split.current_range.__set_start_offset(0);
        split.current_range.__set_size(-1);
        split.current_range.__set_file_size(std::filesystem::file_size(path));
        split.current_split_format = FileFormat::AVRO;
        RETURN_IF_ERROR(table.prepare_split(split));
        for (const auto& column : projected) {
            block->insert({column.type->create_column(), column.type, column.name});
        }
        bool eof = false;
        return table.get_block(block, &eof);
    }

    void check_hive_char_count_values(const std::string& reader_schema,
                                      std::optional<std::vector<GlobalIndex>> count_columns,
                                      bool all_runtime_filters_applied = true,
                                      bool with_row_ids = false) {
        Block block;
        const auto status = scan_hive(std::make_shared<DataTypeString>(), reader_schema, false,
                                      &block, "v", TPushAggOp::COUNT, std::move(count_columns),
                                      all_runtime_filters_applied, with_row_ids);
        if (!reader_schema.empty()) {
            EXPECT_FALSE(status.ok());
            return;
        }
        // Only the reader annotation requests coercion; the writer preserves these values.
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(block.rows(), with_row_ids ? 1 : 3);
        if (with_row_ids) {
            // COUNT(*) selects positions without requiring the synthetic output carrier's value.
            return;
        }
        const std::vector<std::string> expected {"abcd", "efgh", "ijkl"};
        for (size_t row = 0; row < block.rows(); ++row) {
            EXPECT_EQ(block.get_by_position(0).column->get_data_at(row).to_string(), expected[row]);
        }
    }

    static ColumnDefinition projection_column(const std::string& name, DataTypePtr type) {
        ColumnDefinition column;
        column.name = name;
        column.identifier = Field::create_field<TYPE_STRING>(name);
        column.type = make_nullable(type);
        return column;
    }

    void write_projection_collections() {
        const auto avro_schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"items","type":["null",{"type":"array","items":{
        "type":"record","name":"item","fields":[{"name":"keep","type":"int"},
        {"name":"discard","type":"string"}]}}]},
      {"name":"values","type":["null",{"type":"map","values":{
        "type":"record","name":"value","fields":[{"name":"keep","type":"int"},
        {"name":"discard","type":"string"}]}}]}]})");
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
            for (int row = 0; row < 3; ++row) {
                ::avro::GenericDatum datum(avro_schema);
                auto& root = datum.value<::avro::GenericRecord>();
                root.fieldAt(0).selectBranch(row == 2 ? 0 : 1);
                root.fieldAt(1).selectBranch(row == 2 ? 0 : 1);
                if (row == 0) {
                    auto& array = root.fieldAt(0).value<::avro::GenericArray>();
                    auto& map = root.fieldAt(1).value<::avro::GenericMap>();
                    for (int i = 0; i < 2; ++i) {
                        ::avro::GenericDatum item(array.schema()->leafAt(0));
                        item.value<::avro::GenericRecord>().fieldAt(0).value<int32_t>() = 10 + i;
                        item.value<::avro::GenericRecord>().fieldAt(1).value<std::string>().assign(
                                256 * 1024, 'x');
                        array.value().push_back(std::move(item));
                        ::avro::GenericDatum value(map.schema()->leafAt(1));
                        value.value<::avro::GenericRecord>().fieldAt(0).value<int32_t>() = 20 + i;
                        value.value<::avro::GenericRecord>().fieldAt(1).value<std::string>().assign(
                                256 * 1024, 'x');
                        map.value().emplace_back(i == 0 ? "first" : "second", std::move(value));
                    }
                }
                writer.write(datum);
            }
            writer.close();
        }
    }

    static std::string hive_record_schema(const std::string& type, bool nullable) {
        return R"({"type":"record","name":"r","fields":[{"name":"v","type":)" +
               (nullable ? R"(["null",)" + type + "]" : type) +
               (nullable ? R"(,"default":null)" : "") + "}]}";
    }

    void check_hive_enum_carrier(bool hdfs) {
        const std::string enumeration = R"({"type":"enum","name":"e","symbols":["zero","one"]})";
        const std::string reordered = R"({"type":"enum","name":"e","symbols":["one","zero"]})";
        write_header_json(hive_record_schema(enumeration, false), std::vector<uint8_t> {2});
        Block symbols;
        ASSERT_TRUE(scan_hive(std::make_shared<DataTypeString>(),
                              hive_record_schema(reordered, true), hdfs, &symbols)
                            .ok());
        ASSERT_EQ(symbols.rows(), 1);
        EXPECT_EQ(symbols.get_by_position(0).type->to_string(*symbols.get_by_position(0).column, 0),
                  "one");
        for (const auto& type :
             {R"({"type":"enum","name":"other","symbols":["zero","one"]})",
              R"({"type":"enum","name":"e","symbols":["zero"]})", R"("string")"}) {
            Block rejected;
            EXPECT_FALSE(scan_hive(std::make_shared<DataTypeString>(),
                                   hive_record_schema(type, true), hdfs, &rejected)
                                 .ok());
        }
        Block binary_enum;
        EXPECT_FALSE(scan_hive(std::make_shared<DataTypeVarbinary>(),
                               hive_record_schema(reordered, true), hdfs, &binary_enum)
                             .ok());
    }

    void check_hive_fixed_binary_carrier(bool hdfs) {
        const std::string fixed = R"({"type":"fixed","name":"b","size":4})";
        write_header_json(hive_record_schema(fixed, false),
                          std::vector<uint8_t> {'a', 'b', 'c', 'd'});
        Block binary;
        ASSERT_TRUE(scan_hive(std::make_shared<DataTypeVarbinary>(),
                              hive_record_schema(fixed, true), hdfs, &binary)
                            .ok());
        ASSERT_EQ(binary.rows(), 1);
        EXPECT_EQ(binary.get_by_position(0).column->get_data_at(0).to_string(), "abcd");
    }

    void check_hive_fixed_decimal_carrier(bool hdfs) {
        const std::string decimal =
                R"({"type":"fixed","name":"d","size":4,"logicalType":"decimal","precision":9,"scale":2})";
        const auto decimal_type = std::make_shared<DataTypeDecimal<TYPE_DECIMAL32>>(9, 2);
        write_header_json(hive_record_schema(decimal, false),
                          std::vector<uint8_t> {0xff, 0xff, 0xcf, 0xc7});
        // Hive 3 exposes FIXED as BINARY even when the Avro node has a decimal annotation.
        Block binary;
        const auto binary_status = scan_hive(std::make_shared<DataTypeVarbinary>(),
                                             hive_record_schema(decimal, true), hdfs, &binary);
        ASSERT_TRUE(binary_status.ok()) << binary_status;
        ASSERT_EQ(binary.rows(), 1);
        EXPECT_EQ(binary.get_by_position(0).column->get_data_at(0).to_string(),
                  std::string("\xff\xff\xcf\xc7", 4));
        Block amount;
        const auto amount_status =
                scan_hive(decimal_type, hive_record_schema(decimal, true), hdfs, &amount);
        // Hive's FIXED carrier is binary; its decimal tag does not request decimal decoding.
        EXPECT_FALSE(amount_status.ok());
        for (const auto& type :
             {R"({"type":"fixed","name":"other","size":4,"logicalType":"decimal","precision":9,"scale":2})",
              R"({"type":"fixed","name":"d","size":8,"logicalType":"decimal","precision":9,"scale":2})",
              R"({"type":"bytes","logicalType":"decimal","precision":9,"scale":2})"}) {
            Block rejected;
            EXPECT_FALSE(scan_hive(std::make_shared<DataTypeVarbinary>(),
                                   hive_record_schema(type, true), hdfs, &rejected)
                                 .ok());
        }
        for (const auto& type :
             {R"({"type":"fixed","name":"d","size":4,"logicalType":"decimal","precision":8,"scale":2})",
              R"({"type":"fixed","name":"d","size":4,"logicalType":"decimal","precision":9,"scale":3})"}) {
            Block unchanged;
            ASSERT_TRUE(scan_hive(std::make_shared<DataTypeVarbinary>(),
                                  hive_record_schema(type, true), hdfs, &unchanged)
                                .ok());
            EXPECT_EQ(unchanged.get_by_position(0).column->get_data_at(0).to_string(),
                      std::string("\xff\xff\xcf\xc7", 4));
        }
        for (const auto& type : {std::make_shared<DataTypeDecimal<TYPE_DECIMAL32>>(8, 2),
                                 std::make_shared<DataTypeDecimal<TYPE_DECIMAL32>>(9, 3)}) {
            Block rejected;
            EXPECT_FALSE(scan_hive(type, hive_record_schema(decimal, true), hdfs, &rejected).ok());
        }
    }

    void check_hive_nested_fixed_carrier(const std::string& value_schema,
                                         const DataTypePtr& projected,
                                         const std::vector<uint8_t>& payload, int shape, bool hdfs,
                                         bool literal) {
        auto physical_schema = value_schema;
        if (shape == 0 && !literal) {
            // Hive's implicit reader uses exact HMS names. Only an explicit matching
            // literal may resolve Amount before mapping it to the Doris amount slot.
            physical_schema.replace(physical_schema.find("Amount"), 6, "amount");
        }
        write_header_json(hive_record_schema(physical_schema, false), payload, shape == 0 ? 2 : 1);
        Block block;
        const auto status = scan_hive(
                projected, literal ? hive_record_schema(value_schema, true) : "", hdfs, &block);
        if (!literal) {
            // An implicit Hive BINARY reader is BYTES; it cannot resolve a FIXED writer.
            // A matching explicit literal must first resolve the FIXED name and width.
            EXPECT_FALSE(status.ok()) << status;
            EXPECT_NE(status.to_string().find("physical type"), std::string::npos) << status;
            return;
        }
        ASSERT_TRUE(status.ok()) << status << " shape=" << shape;
        ASSERT_EQ(block.rows(), shape == 0 ? 2 : 1);
        const auto& root = assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                                   .get_nested_column();
        const IColumn* values = nullptr;
        if (shape == 0) {
            values = &assert_cast<const ColumnStruct&>(root).get_column(0);
        } else if (shape == 1) {
            values = &assert_cast<const ColumnArray&>(root).get_data();
        } else {
            values = &assert_cast<const ColumnMap&>(root).get_values();
        }
        const auto& nullable = assert_cast<const ColumnNullable&>(*values);
        ASSERT_EQ(nullable.size(), 2);
        EXPECT_EQ(nullable.get_null_map_data()[0], 0);
        EXPECT_EQ(nullable.get_null_map_data()[1], 1);
        EXPECT_EQ(nullable.get_nested_column().get_data_at(0).to_string(),
                  std::string("\xff\xff\xcf\xc7", 4));
    }

    void check_hive_nested_fixed_shape(int shape) {
        const std::string fixed =
                R"({"type":"fixed","name":"d","size":4,"logicalType":"decimal","precision":9,"scale":2})";
        const auto binary = make_nullable(std::make_shared<DataTypeVarbinary>());
        std::string value_schema;
        DataTypePtr projected;
        std::vector<uint8_t> payload;
        if (shape == 0) {
            value_schema =
                    R"({"type":"record","name":"item","fields":[{"name":"unused","type":"long"},{"name":"Amount","type":["null",)" +
                    fixed + R"(],"default":null}]})";
            projected = std::make_shared<DataTypeStruct>(DataTypes {binary}, Strings {"amount"});
            // Both records keep an unread sibling before the projected binary leaf.
            payload = {14, 2, 0xff, 0xff, 0xcf, 0xc7, 16, 0};
        } else if (shape == 1) {
            value_schema = R"({"type":"array","items":["null",)" + fixed + "]}";
            projected = std::make_shared<DataTypeArray>(binary);
            payload = {4, 2, 0xff, 0xff, 0xcf, 0xc7, 0, 0};
        } else {
            value_schema = R"({"type":"map","values":["null",)" + fixed + "]}";
            projected = std::make_shared<DataTypeMap>(
                    make_nullable(std::make_shared<DataTypeString>()), binary);
            payload = {4, 2, 'a', 2, 0xff, 0xff, 0xcf, 0xc7, 2, 'b', 0, 0};
        }
        for (const bool hdfs : {false, true}) {
            for (const bool literal : {false, true}) {
                ASSERT_NO_FATAL_FAILURE(check_hive_nested_fixed_carrier(
                        value_schema, projected, payload, shape, hdfs, literal));
            }
        }
    }

    void check_hive_explicit_utc_timestamp(int64_t millis) {
        const auto avro_schema = ::avro::compileJsonSchemaFromString(
                R"({"type":"record","name":"r","fields":[{"name":"clock",
                  "type":{"type":"long","logicalType":"timestamp-millis"}}]})");
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
            ::avro::GenericDatum datum(avro_schema);
            datum.value<::avro::GenericRecord>().fieldAt(0).value<int64_t>() = millis;
            writer.write(datum);
            writer.close();
        }
        auto input = reader(0, -1, false, false, std::nullopt, true);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        size_t rows = 0;
        bool eof = false;
        const auto status = input->get_block(&block, &rows, &eof);
        if (millis == -2240524800000LL) {
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(rows, 1);
            EXPECT_EQ(block.get_by_position(0).type->to_string(*block.get_by_position(0).column, 0),
                      "1899-01-01 00:00:00.000");
        } else {
            EXPECT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("calendar"), std::string::npos) << status;
        }
    }

    void write_hive_legacy_timestamp(bool null_timestamp) {
        const auto avro_schema = ::avro::compileJsonSchemaFromString(
                R"({"type":"record","name":"r","fields":[{"name":"id","type":"int"},
                  {"name":"clock","type":["null",{"type":"long","logicalType":"timestamp-millis"}]}]})");
        const ::avro::Metadata metadata {{"writer.zone.conversion.legacy", {'t', 'r', 'u', 'e'}},
                                         {"writer.time.zone", {'U', 'T', 'C'}}};
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                            ::avro::NULL_CODEC, metadata);
        ::avro::GenericDatum datum(avro_schema);
        auto& record = datum.value<::avro::GenericRecord>();
        record.fieldAt(0).value<int32_t>() = 42;
        record.fieldAt(1).selectBranch(null_timestamp ? 0 : 1);
        writer.write(datum);
        writer.close();
    }

    void check_hive_legacy_timestamp_projection(bool null_timestamp, int projection) {
        auto input = reader(0, -1, false, false, std::nullopt, true);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({projection == 0 ? 0 : 1}, request.get());
        if (projection == 2) {
            request->count_star_placeholder_columns.emplace_back(1);
        }
        ASSERT_TRUE(input->open(request).ok());
        size_t rows = 0;
        bool eof = false;
        const auto status = input->get_block(&block, &rows, &eof);
        if (projection == 1 && !null_timestamp) {
            EXPECT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("Legacy Hive"), std::string::npos) << status;
            return;
        }
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(rows, 1);
        if (projection == 0) {
            EXPECT_EQ((*block.get_by_position(0).column)[0].get<TYPE_INT>(), 42);
        } else if (projection == 1) {
            EXPECT_TRUE(block.get_by_position(0).column->is_null_at(0));
        }
    }

    static void expect_hive_unavailable_writer_zone(const Status& status, const Block& block,
                                                    size_t rows, bool null_timestamp,
                                                    int projection, const std::string& zone) {
        cctz::time_zone available;
        // Some systems ship Java's SystemV aliases too; only a missing native resource is refused.
        if (projection == 1 && !null_timestamp && !cctz::load_time_zone(zone, &available)) {
            EXPECT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("unavailable"), std::string::npos) << status;
        } else {
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(rows, 1);
            if (projection == 0) {
                EXPECT_EQ((*block.get_by_position(0).column)[0].get<TYPE_INT>(), 42);
            } else if (projection == 1 && null_timestamp) {
                EXPECT_TRUE(block.get_by_position(0).column->is_null_at(0));
            }
        }
    }

    void check_hive_unavailable_writer_zone(bool null_timestamp, int projection,
                                            const std::string& skip) {
        const auto avro_schema = ::avro::compileJsonSchemaFromString(
                R"({"type":"record","name":"r","fields":[{"name":"id","type":"int"},
                  {"name":"clock","type":["null",{"type":"long","logicalType":"timestamp-millis"}]}]})");
        const std::string zone = "SystemV/EST5";
        const ::avro::Metadata metadata {{"writer.time.zone", {zone.begin(), zone.end()}}};
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                                ::avro::NULL_CODEC, metadata);
            ::avro::GenericDatum datum(avro_schema);
            auto& record = datum.value<::avro::GenericRecord>();
            record.fieldAt(0).value<int32_t>() = 42;
            record.fieldAt(1).selectBranch(null_timestamp ? 0 : 1);
            writer.write(datum);
            writer.close();
        }
        const std::string policy_key = "hive.avro.timestamp.skip.conversion";
        properties->properties.erase(policy_key);
        if (!skip.empty()) {
            properties->properties[policy_key] = skip;
        }
        auto input = reader(0, -1, false, false, std::nullopt, true);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({projection == 0 ? 0 : 1}, request.get());
        if (projection == 2) {
            request->count_star_placeholder_columns.emplace_back(1);
        }
        ASSERT_TRUE(input->open(request).ok());
        size_t rows = 0;
        bool eof = false;
        const auto status = input->get_block(&block, &rows, &eof);
        ASSERT_NO_FATAL_FAILURE(expect_hive_unavailable_writer_zone(
                status, block, rows, null_timestamp, projection, zone));
        EXPECT_TRUE(input->close().ok());
    }

    void register_iceberg_logical_types() {
        write_ids(::avro::NULL_CODEC);
        auto iceberg = reader(0, -1, false, false, std::nullopt, false, true);
        ASSERT_TRUE(initialize(iceberg.get()).ok());
        ASSERT_TRUE(iceberg->close().ok());
    }

    static void expect_single_key_value_array(const Block& block) {
        const auto values = (*block.get_by_position(0).column)[0].get<TYPE_ARRAY>();
        ASSERT_EQ(values.size(), 1);
        const auto entry = values[0].get<TYPE_STRUCT>();
        ASSERT_EQ(entry.size(), 2);
        EXPECT_EQ(entry[0].get<TYPE_BIGINT>(), 42);
        EXPECT_EQ(entry[1].get<TYPE_STRING>(), "x");
    }

    void check_ordinary_key_value_array(bool iceberg_first, bool error_record = false) {
        if (iceberg_first) {
            ASSERT_NO_FATAL_FAILURE(register_iceberg_logical_types());
        }
        std::string json = R"({"type":"record","name":"r","fields":[{"name":"v",
          "type":{"type":"array","logicalType":"map","items":{"type":"record",
            "name":"entry","fields":[{"name":"key","type":"long"},
              {"name":"value","type":"string"}]}}}]})";
        if (error_record) {
            json.replace(json.find("record"), 6, "error");
        }
        write_header_json(json, std::vector<uint8_t> {2, 84, 2, 'x', 0});
        auto input = reader();
        ASSERT_TRUE(initialize(input.get()).ok());
        ASSERT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_ARRAY);
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(input->get_block(&block, &rows, &eof).ok());
        ASSERT_EQ(rows, 1);
        expect_single_key_value_array(block);
        EXPECT_TRUE(input->close().ok());
    }

    void check_hive_writer_only_annotation(bool text, const std::string& logical) {
        const auto* physical = text ? "string" : "long";
        const auto json = std::string(R"({"type":"record","name":"r","fields":[{"name":"v",
          "type":{"type":")") +
                          physical + R"(","logicalType":")" + logical + R"(","maxLength":2}}]})";
        write_header_json(json, text ? std::vector<uint8_t> {8, 'a', 'b', 'c', 'd'}
                                     : std::vector<uint8_t> {14});
        const DataTypePtr type = text ? DataTypePtr(std::make_shared<DataTypeString>())
                                      : DataTypePtr(std::make_shared<DataTypeInt64>());
        Block output;
        const auto status = scan_hive(type, "", false, &output);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 1);
        EXPECT_EQ(output.get_by_position(0).type->to_string(*output.get_by_position(0).column, 0),
                  text ? "abcd" : "7");
    }

    void check_hive_string_coercion_projection(const char* logical, bool explicit_reader) {
        const std::string type = std::string(R"({"type":"string","logicalType":")") + logical +
                                 R"(","maxLength":3})";
        const auto writer =
                std::string(
                        R"({"type":"record","name":"r","fields":[{"name":"id","type":"int"},{"name":"v","type":)") +
                type + "}]}";
        const auto literal =
                std::string(
                        R"({"type":"record","name":"r","fields":[{"name":"id","type":["null","int"],"default":null},{"name":"v","type":["null",)") +
                type + R"(],"default":null}]})";
        write_header_json(writer, std::vector<uint8_t> {2, 8, 'a', 'b', 'c', 'd'});
        const auto reader_schema = explicit_reader ? literal : std::string();
        Block id;
        ASSERT_TRUE(
                scan_hive(std::make_shared<DataTypeInt32>(), reader_schema, false, &id, "id").ok());
        ASSERT_EQ(id.rows(), 1);
        EXPECT_EQ(id.get_by_position(0).type->to_string(*id.get_by_position(0).column, 0), "1");
        Block required;
        const auto status =
                scan_hive(std::make_shared<DataTypeString>(), reader_schema, false, &required);
        if (reader_schema.empty()) {
            // The writer annotation does not impose coercion on an implicit HMS STRING.
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ((*required.get_by_position(0).column)[0].get<TYPE_STRING>(), "abcd");
        } else {
            EXPECT_FALSE(status.ok());
        }
    }

    void check_hive_timestamp_policy(const std::string& policy) {
        const std::string policy_key = "hive.avro.timestamp.skip.conversion";
        properties->properties.erase(policy_key);
        if (!policy.empty()) {
            properties->properties[policy_key] = policy;
        }
        auto input = reader(0, -1, false, false, std::nullopt, true);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({1}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        size_t rows = 0;
        bool eof = false;
        const auto status = input->get_block(&block, &rows, &eof);
        if (policy == "true") {
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(rows, 1);
            EXPECT_EQ(block.get_by_position(0).type->to_string(*block.get_by_position(0).column, 0),
                      "1970-01-01 00:00:00.000");
        } else {
            EXPECT_EQ(status.code(), ErrorCode::NOT_IMPLEMENTED_ERROR) << status;
            EXPECT_NE(status.to_string().find("timezone"), std::string::npos);
        }
        EXPECT_TRUE(input->close().ok());
    }

    Status initialize(AvroReader* input) {
        RETURN_IF_ERROR(input->init(&state));
        schema.clear();
        return input->get_schema(&schema);
    }

    Block block_for(const std::vector<int32_t>& ordinals, FileScanRequest* request) {
        Block block;
        for (size_t i = 0; i < ordinals.size(); ++i) {
            const auto id = ordinals[i];
            const auto field = id == ROW_POSITION_COLUMN_ID   ? row_position_column_definition()
                               : id == GLOBAL_ROWID_COLUMN_ID ? global_rowid_column_definition()
                                                              : schema.at(id);
            request->local_positions.emplace(LocalColumnId(id), LocalIndex(i));
            request->non_predicate_columns.push_back(LocalColumnIndex {.index = id});
            block.insert({field.type->create_column(), field.type, field.name});
        }
        return block;
    }

    std::vector<std::vector<std::string>> read_all(AvroReader* input, Block block) {
        std::vector<std::vector<std::string>> result;
        bool eof = false;
        while (!eof) {
            block.clear_column_data();
            size_t rows = 0;
            const auto status = input->get_block(&block, &rows, &eof);
            EXPECT_TRUE(status.ok()) << status;
            if (!status.ok()) {
                break;
            }
            for (size_t row = 0; row < rows; ++row) {
                std::vector<std::string> values;
                for (size_t i = 0; i < block.columns(); ++i) {
                    const auto& field = block.get_by_position(i);
                    values.push_back(field.type->to_string(*field.column, row));
                }
                result.push_back(std::move(values));
            }
        }
        return result;
    }
};

class VirtualAvroPrefixFileReader final : public io::FileReader {
public:
    static constexpr size_t kFileBytes = size_t {1} << 30;
    static constexpr size_t kBlockBytes = 64 * 1024;
    static constexpr size_t kPrefixBufferBytes = 1024 * 1024;

    VirtualAvroPrefixFileReader() {
        const std::string sync = "0123456789abcdef";
        // One count byte, three payload-length bytes and the sync marker make each
        // block exactly 64 KiB. A fixed datum has no additional payload length.
        constexpr size_t payload_bytes = kBlockBytes - 1 - 3 - 16;
        const std::string schema =
                R"({"type":"record","name":"r","fields":[{"name":"payload","type":)"
                R"({"type":"fixed","name":"payload_value","size":)" +
                std::to_string(payload_bytes) + "}}]}";

        _header.reserve(kBlockBytes);
        _header.append("Obj\x01", 4);
        append_long(&_header, 2);
        append_bytes(&_header, "avro.schema");
        append_bytes(&_header, schema);
        append_bytes(&_header, "padding");
        // An unknown metadata entry is legal. Its three-byte length encoding plus
        // the map terminator and sync marker align the first block at 64 KiB.
        const size_t padding_bytes = kBlockBytes - _header.size() - 3 - 1 - sync.size();
        append_long(&_header, padding_bytes);
        _header.append(padding_bytes, '\0');
        append_long(&_header, 0);
        _header.append(sync);

        _block.reserve(kBlockBytes);
        append_long(&_block, 1);
        append_long(&_block, payload_bytes);
        _block.append(payload_bytes, '\0');
        _block.append(sync);
    }

    Status close() override {
        _closed = true;
        return Status::OK();
    }
    const io::Path& path() const override { return _path; }
    size_t size() const override { return kFileBytes; }
    bool closed() const override { return _closed; }
    int64_t mtime() const override { return 0; }

    size_t header_bytes() const { return _header.size(); }
    size_t block_template_bytes() const { return _block.size(); }
    uint64_t bytes_read() const { return _bytes_read; }
    uint64_t read_calls() const { return _read_calls; }
    void reset_stats() {
        _bytes_read = 0;
        _read_calls = 0;
    }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext*) override {
        *bytes_read = 0;
        if (_closed) {
            return Status::IOError("Virtual Avro reader is closed");
        }
        if (offset > kFileBytes) {
            return Status::InvalidArgument("Virtual Avro read starts past EOF");
        }
        *bytes_read = std::min(result.size, kFileBytes - offset);
        ++_read_calls;
        _bytes_read += *bytes_read;
        size_t copied = 0;
        while (copied < *bytes_read) {
            const size_t position = offset + copied;
            const bool in_header = position < kBlockBytes;
            const auto& source = in_header ? _header : _block;
            const size_t local_offset =
                    in_header ? position : (position - kBlockBytes) % kBlockBytes;
            const size_t count = std::min(*bytes_read - copied, source.size() - local_offset);
            std::memcpy(result.data + copied, source.data() + local_offset, count);
            copied += count;
        }
        return Status::OK();
    }

private:
    static void append_long(std::string* output, uint64_t value) {
        // This fixture writes only bounded nonnegative Avro longs.
        value <<= 1;
        while (value >= 128) {
            output->push_back(static_cast<char>((value & 127) | 128));
            value >>= 7;
        }
        output->push_back(static_cast<char>(value));
    }

    static void append_bytes(std::string* output, const std::string& value) {
        append_long(output, value.size());
        output->append(value);
    }

    io::Path _path {"virtual-avro-prefix.avro"};
    std::string _header;
    std::string _block;
    uint64_t _bytes_read = 0;
    uint64_t _read_calls = 0;
    bool _closed = false;
};

TEST_F(AvroReaderTest, ChunkResponseDiscoversLengthBeforeHeaderValidation) {
    write_ids(::avro::NULL_CODEC, 2);
    class Handler final : public HttpHandler {
    public:
        void handle(HttpRequest* request) override { HttpChannel::send_reply(request, content); }
        std::string content;
    } handler;
    std::ifstream file(path, std::ios::binary);
    handler.content.assign(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>());
    EvHttpServer server(0);
    ASSERT_TRUE(server.register_handler(GET, "/data", &handler));
    server.start();
    ASSERT_NE(server.get_real_port(), 0);
    auto description = std::make_unique<io::FileDescription>();
    description->path = "http://127.0.0.1:" + std::to_string(server.get_real_port()) + "/data";
    description->file_size = -1;
    description->range_size = -1;
    properties->system_type = TFileType::FILE_HTTP;
    properties->properties = {{"http.enable.chunk.response", "true"}};
    AvroReader input(properties, description, std::make_shared<io::IOContext>(), &profile);
    auto status = initialize(&input);
    ASSERT_TRUE(status.ok()) << status;
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input.open(request).ok());
    EXPECT_EQ(read_all(&input, block), (std::vector<std::vector<std::string>> {{"0"}, {"1"}}));
    EXPECT_TRUE(input.close().ok());
}

TEST_F(AvroReaderTest, QueryCancellationRetainsItsErrorStatus) {
    write_ids(::avro::NULL_CODEC);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    state.cancel(Status::Cancelled("injected Avro query cancellation"));
    size_t rows = 0;
    bool eof = false;
    const auto status = input->get_block(&block, &rows, &eof);
    EXPECT_TRUE(status.is<ErrorCode::CANCELLED>()) << status;
    EXPECT_NE(status.to_string().find("injected Avro query cancellation"), std::string::npos);
    EXPECT_TRUE(input->close().ok());
}

TEST_F(AvroReaderTest, VirtualLargeFilePrefixReadsRespectRangeStartBudget) {
    constexpr size_t file_bytes = VirtualAvroPrefixFileReader::kFileBytes;
    constexpr size_t block_bytes = VirtualAvroPrefixFileReader::kBlockBytes;
    constexpr size_t buffer_bytes = VirtualAvroPrefixFileReader::kPrefixBufferBytes;
    // A larger requested split size can put the second range beyond the midpoint.
    // The FE cap limits the number of prefixes; it does not promise a half-file bound.
    for (const size_t start : std::array<size_t, 3> {0, file_bytes / 2, 3 * (file_bytes / 4)}) {
        SCOPED_TRACE(start);
        auto file = std::make_shared<VirtualAvroPrefixFileReader>();
        ASSERT_EQ(file->header_bytes(), block_bytes);
        ASSERT_EQ(file->block_template_bytes(), block_bytes);
        ASSERT_EQ(file->size(), file_bytes);

        // Exercise physical container seeking without a filesystem fixture or a 1-GiB
        // allocation. The two templates occupy 128 KiB; admission is not under test.
        AvroContainerReader input(
                file, std::make_shared<io::IOContext>(), [](size_t) {},
                [](const ::avro::GenericDatum&, bool) {},
                [](size_t) -> std::shared_ptr<void> { return {}; }, nullptr);
        file->reset_stats();
        int64_t skipped_rows = -1;
        ASSERT_NO_THROW(skipped_rows = input.seek_range(static_cast<int64_t>(start)));
        const size_t expected_position = std::max(start, block_bytes);
        EXPECT_EQ(input.position(), expected_position);
        EXPECT_EQ(skipped_rows,
                  static_cast<int64_t>((expected_position - block_bytes) / block_bytes));
        if (start == 0) {
            EXPECT_EQ(file->bytes_read(), 0);
            EXPECT_EQ(file->read_calls(), 0);
        } else {
            // Count bytes, not just requests: coalescing must not hide repeated-prefix
            // amplification. One refill may extend past the requested split boundary.
            EXPECT_LE(file->bytes_read(), static_cast<uint64_t>(start + buffer_bytes));
            EXPECT_LE(file->read_calls(), static_cast<uint64_t>(start / buffer_bytes + 2));
        }
    }
}

TEST_F(AvroReaderTest, ReadsAllSupportedCodecsAndAbsolutePositions) {
    for (const auto codec :
         {::avro::NULL_CODEC, ::avro::DEFLATE_CODEC, ::avro::SNAPPY_CODEC, ::avro::ZSTD_CODEC}) {
        write_ids(codec);
        auto input = reader(0, -1, false, false, std::nullopt, false, true);
        ASSERT_TRUE(initialize(input.get()).ok());
        ASSERT_EQ(schema.size(), 1);
        EXPECT_EQ(schema[0].get_identifier_field_id(), 11);
        EXPECT_TRUE(schema[0].type->is_nullable());
        EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_BIGINT);
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({ROW_POSITION_COLUMN_ID, 0}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        input->set_batch_size(3);
        const auto rows = read_all(input.get(), block);
        ASSERT_EQ(rows.size(), 8);
        for (size_t i = 0; i < rows.size(); ++i) {
            EXPECT_EQ(rows[i], (std::vector<std::string> {std::to_string(i), std::to_string(i)}));
        }
        EXPECT_TRUE(input->close().ok());
        EXPECT_TRUE(input->close().ok());
    }
}

TEST_F(AvroReaderTest, AdjacentByteRangesOwnEveryBlockExactlyOnce) {
    write_ids(::avro::DEFLATE_CODEC);
    const auto length = std::filesystem::file_size(path);
    // Include cuts in the header, count/size varints, payload and 16-byte sync marker.
    for (size_t cut = 1; cut < length; ++cut) {
        std::vector<std::vector<std::string>> all;
        for (const auto [start, size] :
             {std::pair<int64_t, int64_t> {0, cut}, {cut, length - cut}}) {
            auto input = reader(start, size);
            ASSERT_TRUE(initialize(input.get()).ok()) << cut;
            auto request = std::make_shared<FileScanRequest>();
            auto block = block_for({0, ROW_POSITION_COLUMN_ID}, request.get());
            const auto status = input->open(request);
            ASSERT_TRUE(status.ok()) << status << " cut=" << cut;
            auto rows = read_all(input.get(), block);
            all.insert(all.end(), rows.begin(), rows.end());
        }
        ASSERT_EQ(all.size(), 8) << cut;
        for (size_t i = 0; i < all.size(); ++i) {
            EXPECT_EQ(all[i][0], std::to_string(i)) << cut;
            EXPECT_EQ(all[i][1], std::to_string(i)) << cut;
        }
    }
}

TEST_F(AvroReaderTest, SplitAlignmentRejectsSyncMarkersInsidePayloads) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"id","type":"long"},
                {"name":"payload","type":"bytes"}]})");
    const std::string placeholder(16, '!');
    for (const auto& suffix : {std::string(24, '\x80'), std::string("\x01\x00", 2),
                               std::string("\x02\x04xx", 4) + std::string(16, '?'),
                               std::string("\x02\xfe\xff\xff\xff\xff\xff\xff\xff\xff\x01", 11),
                               std::string("\x02\x04\x54\x00", 4) + placeholder}) {
        SCOPED_TRACE(suffix);
        const std::string payload = "prefix" + placeholder + suffix;
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
            for (int64_t id = 0; id < 2; ++id) {
                ::avro::GenericDatum datum(avro_schema);
                auto& record = datum.value<::avro::GenericRecord>();
                record.fieldAt(0).value<int64_t>() = id;
                record.fieldAt(1).value<std::vector<uint8_t>>() =
                        id == 0 ? std::vector<uint8_t>(payload.begin(), payload.end())
                                : std::vector<uint8_t> {'e', 'n', 'd'};
                writer.write(datum);
                writer.flush();
            }
            writer.close();
        }
        ::avro::DataFileReaderBase header(path.c_str());
        const auto header_end = header.previousSync();
        header.close();
        std::ifstream in(path, std::ios::binary);
        std::string data((std::istreambuf_iterator<char>(in)), {});
        in.close();
        const auto embedded = data.find(placeholder, header_end);
        ASSERT_NE(embedded, std::string::npos);
        const auto sync = data.substr(header_end - 16, 16);
        // The last fixture contains a fully framed fake block, including its closing sync.
        for (size_t match = embedded; match != std::string::npos;
             match = data.find(placeholder, match + placeholder.size())) {
            data.replace(match, placeholder.size(), sync);
        }
        {
            std::ofstream out(path, std::ios::binary);
            out.write(data.data(), data.size());
        }
        // Cut before, within and after a payload marker; both ranges must still own only
        // complete OCF blocks, including when no absolute row-position column is requested.
        for (size_t cut = embedded; cut <= embedded + 17; ++cut) {
            for (const bool coordinates : {false, true}) {
                std::vector<std::vector<std::string>> all;
                for (const auto [start, size] :
                     {std::pair<int64_t, int64_t> {0, cut}, {cut, data.size() - cut}}) {
                    auto input = reader(start, size);
                    ASSERT_TRUE(initialize(input.get()).ok());
                    auto request = std::make_shared<FileScanRequest>();
                    auto block =
                            block_for(coordinates ? std::vector<int32_t> {0, ROW_POSITION_COLUMN_ID}
                                                  : std::vector<int32_t> {0},
                                      request.get());
                    const auto status = input->open(request);
                    ASSERT_TRUE(status.ok()) << status << " cut=" << cut;
                    auto rows = read_all(input.get(), block);
                    all.insert(all.end(), rows.begin(), rows.end());
                }
                EXPECT_EQ(all, coordinates ? (std::vector<std::vector<std::string>> {{"0", "0"},
                                                                                     {"1", "1"}})
                                           : (std::vector<std::vector<std::string>> {{"0"}, {"1"}}))
                        << "cut=" << cut;
            }
        }
    }
}

TEST_F(AvroReaderTest, RejectsCaseCollidingFieldsAtEveryRecordLevel) {
    const std::string record =
            R"({"type":"record","name":"collision","fields":[{"name":"Foo","type":"int"},
                {"name":"foo","type":"int"}]})";
    for (const auto& value : {record, std::string("{\"type\":\"array\",\"items\":") + record + "}",
                              std::string("{\"type\":\"map\",\"values\":") + record + "}",
                              std::string("[\"null\",") + record + "]"}) {
        for (const bool nested : {false, true}) {
            const auto json = nested ? "{\"type\":\"record\",\"name\":\"outer\",\"fields\":[{"
                                       "\"name\":\"value\",\"type\":" +
                                               value + "}]}"
                                     : record;
            const auto avro_schema = ::avro::compileJsonSchemaFromString(json);
            {
                ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
                writer.close();
            }
            auto input = reader();
            const auto status = initialize(input.get());
            EXPECT_FALSE(status.ok()) << json;
            EXPECT_NE(status.to_string().find("ambiguous"), std::string::npos) << status;
        }
    }
}

TEST_F(AvroReaderTest, GlobalLocationsAreVisibleThroughTheColumnMapper) {
    write_ids(::avro::NULL_CODEC);
    auto input = reader(
            0, -1, false, false,
            GlobalRowIdContext {
                    .version = GlobalRowLoacationV2::VERSION, .backend_id = 17, .file_id = 42});
    ASSERT_TRUE(initialize(input.get()).ok());
    ASSERT_EQ(schema.size(), 2);
    auto value = schema[0];
    value.name = "renamed";
    auto rowid = global_rowid_column_definition();
    rowid.name += "table_alias";
    auto mapper = input->create_column_mapper({.mode = TableColumnMappingMode::BY_FIELD_ID});
    ASSERT_TRUE(mapper->create_mapping({value, rowid}, {}, schema).ok());
    ASSERT_EQ(mapper->mappings().size(), 2);
    EXPECT_EQ(mapper->mappings()[1].file_local_id, GLOBAL_ROWID_COLUMN_ID);
    auto request = std::make_shared<FileScanRequest>();
    ASSERT_TRUE(mapper->create_scan_request({}, {value, rowid}, request.get(), &state).ok());
    EXPECT_TRUE(request->local_positions.contains(LocalColumnId(GLOBAL_ROWID_COLUMN_ID)));
}

TEST_F(AvroReaderTest, CountCarrierPromotedToPredicateRetainsItsValue) {
    write_ids(::avro::NULL_CODEC, 2);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    request->count_star_placeholder_columns.emplace_back(0);
    request->predicate_columns = request->non_predicate_columns;
    request->non_predicate_columns.clear();
    ASSERT_TRUE(input->open(request).ok());
    EXPECT_EQ(read_all(input.get(), block), (std::vector<std::vector<std::string>> {{"0"}, {"1"}}));
}

TEST_F(AvroReaderTest, WideRowsRespectTheBlockByteBudget) {
    const auto previous = config::enable_adaptive_batch_size;
    config::enable_adaptive_batch_size = true;
    Defer restore([previous] { config::enable_adaptive_batch_size = previous; });
    TQueryOptions options;
    options.__set_preferred_block_size_bytes(1024 * 1024);
    RuntimeState bounded_state {options, TQueryGlobals()};
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        ::avro::GenericDatum datum(avro_schema);
        datum.value<::avro::GenericRecord>().fieldAt(0).value<std::string>().assign(1024 * 1024 + 1,
                                                                                    'x');
        for (int i = 0; i < 4; ++i) {
            writer.write(datum);
        }
        writer.close();
    }
    auto input = reader();
    ASSERT_TRUE(input->init(&bounded_state).ok());
    ASSERT_TRUE(input->get_schema(&schema).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    input->set_batch_size(4096);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(input->get_block(&block, &rows, &eof).ok());
    EXPECT_EQ(rows, 1);
    EXPECT_FALSE(eof);
}

TEST_F(AvroReaderTest, NegativeCollectionContinuationBlocksAreDecoded) {
    const auto avro_schema =
            ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r","fields":[
      {"name":"items","type":{"type":"array","items":"long"}},
      {"name":"labels","type":{"type":"map","values":"long"}}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        writer.close();
    }
    std::ifstream header(path, std::ios::binary);
    const std::string data((std::istreambuf_iterator<char>(header)), {});
    header.close();
    // One record: [10,20] and {a:1,b:2}. Each collection has a positive block followed by
    // a negative-count block with an explicit byte size, as Java BlockingBinaryEncoder emits.
    const std::vector<uint8_t> payload {2, 20, 1, 2, 40, 0, 2, 2, 'a', 2, 1, 6, 2, 'b', 4, 0};
    {
        std::ofstream out(path, std::ios::binary | std::ios::app);
        out.put(2);
        out.put(payload.size() * 2);
        out.write(reinterpret_cast<const char*>(payload.data()), payload.size());
        out.write(data.data() + data.size() - 16, 16);
    }
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0, 1}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    const auto rows = read_all(input.get(), block);
    ASSERT_EQ(rows.size(), 1);
    EXPECT_EQ(rows[0][0], "[10, 20]");
    EXPECT_EQ(rows[0][1], "{\"a\":1, \"b\":2}");
}

TEST_F(AvroReaderTest, SelectedRowsRetainAbsoluteGlobalLocations) {
    write_ids(::avro::SNAPPY_CODEC);
    auto input = reader(
            0, -1, false, false,
            GlobalRowIdContext {
                    .version = GlobalRowLoacationV2::VERSION, .backend_id = 17, .file_id = 42});
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0, GLOBAL_ROWID_COLUMN_ID}, request.get());
    request->row_ids = std::vector<int64_t> {0, 3, 7};
    ASSERT_TRUE(input->supports_rowid_fetch());
    ASSERT_TRUE(input->open(request).ok());
    size_t rows = 0;
    bool eof = false;
    const auto status = input->get_block(&block, &rows, &eof);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(rows, 3);
    for (size_t row = 0; row < rows; ++row) {
        const auto value = block.get_by_position(1).column->get_data_at(row);
        ASSERT_EQ(value.size, sizeof(GlobalRowLoacationV2));
        GlobalRowLoacationV2 location(0, 0, 0, 0);
        std::memcpy(&location, value.data, sizeof(location));
        EXPECT_EQ(location.backend_id, 17);
        EXPECT_EQ(location.file_local.file_id, 42);
        EXPECT_EQ(location.file_local.row_id, (*request->row_ids)[row]);
        EXPECT_EQ(block.get_by_position(0).type->to_string(*block.get_by_position(0).column, row),
                  std::to_string((*request->row_ids)[row]));
    }
}

TEST_F(AvroReaderTest, RowIdFetchDiscardsWideCollectionsBeforeMaterializing) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"items","type":{"type":"array","items":"long"}}]})");
    for (const auto codec : {::avro::NULL_CODEC, ::avro::DEFLATE_CODEC}) {
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                                codec);
            for (size_t row = 0; row < 4; ++row) {
                ::avro::GenericDatum datum(avro_schema);
                auto& values = datum.value<::avro::GenericRecord>()
                                       .fieldAt(0)
                                       .value<::avro::GenericArray>()
                                       .value();
                // A discarded row fits on disk but its GenericDatum tree exceeds the scan budget.
                values.assign(row % 2 == 0 ? 200000 : 1,
                              ::avro::GenericDatum(static_cast<int64_t>(row)));
                writer.write(datum);
            }
            writer.close();
        }
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                        "avro_row_id_discard", 4 * 1024 * 1024);
        SCOPED_ATTACH_TASK(tracker);
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        const auto baseline = tracker->consumption();
        {
            auto input = reader();
            ASSERT_TRUE(initialize(input.get()).ok());
            auto request = std::make_shared<FileScanRequest>();
            auto block = block_for({0, ROW_POSITION_COLUMN_ID}, request.get());
            request->row_ids = std::vector<int64_t> {1, 3};
            ASSERT_TRUE(input->open(request).ok());
            EXPECT_EQ(read_all(input.get(), block),
                      (std::vector<std::vector<std::string>> {{"[1]", "1"}, {"[3]", "3"}}));
            EXPECT_TRUE(input->close().ok());
        }
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        EXPECT_EQ(tracker->consumption(), baseline);
    }
}

TEST_F(AvroReaderTest, SparseRowIdFetchAccountsRetainedCollectionsOnlyAtBlockBoundaries) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"items","type":{"type":"array","items":"long"}}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 1024 * 1024,
                                                            ::avro::NULL_CODEC);
        ::avro::GenericDatum datum(avro_schema);
        auto& values = datum.value<::avro::GenericRecord>()
                               .fieldAt(0)
                               .value<::avro::GenericArray>()
                               .value();
        values.assign(10000, ::avro::GenericDatum(int64_t(7)));
        writer.write(datum);
        values.clear();
        for (size_t row = 0; row < 1000; ++row) {
            writer.write(datum);
        }
        values.emplace_back(int64_t(42));
        writer.write(datum);
        writer.close();
    }
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0, ROW_POSITION_COLUMN_ID}, request.get());
    request->row_ids = std::vector<int64_t> {0, 1001};
    ASSERT_TRUE(input->open(request).ok());
    input->set_batch_size(1);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(input->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 1);
    const auto& first = assert_cast<const ColumnArray&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    EXPECT_EQ(first.get_offsets()[0], 10000);
    block.clear_column_data();
    ASSERT_TRUE(input->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 1);
    EXPECT_EQ(block.get_by_position(0).type->to_string(*block.get_by_position(0).column, 0),
              "[42]");
    EXPECT_EQ(block.get_by_position(1).type->to_string(*block.get_by_position(1).column, 0),
              "1001");
    // The 1,000 discarded rows share a block; none may rewalk the previous 10,000-item datum.
    const auto* passes = profile.get_counter("AvroScratchAccountingPasses");
    ASSERT_NE(passes, nullptr);
    EXPECT_LE(passes->value(), 8);
    EXPECT_TRUE(input->close().ok());
}

TEST_F(AvroReaderTest, NullCodecReusesOnePayloadBufferAcrossCountBatches) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                            ::avro::NULL_CODEC);
        ::avro::GenericDatum datum(avro_schema);
        datum.value<::avro::GenericRecord>().fieldAt(0).value<std::string>().assign(6 * 1024 * 1024,
                                                                                    'x');
        for (size_t row = 0; row < 3; ++row) {
            writer.write(datum);
            writer.flush();
        }
        writer.close();
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_null_count", 10 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const auto baseline = tracker->consumption();
    {
        auto input = reader();
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        ASSERT_TRUE(input->open(request).ok());
        input->set_batch_size(1);
        EXPECT_EQ(read_all(input.get(), Block()).size(), 3);
        EXPECT_TRUE(input->close().ok());
    }
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), baseline);
}

TEST_F(AvroReaderTest, CountWithoutProjectedColumnsAndEmptyContainer) {
    for (const auto codec :
         {::avro::NULL_CODEC, ::avro::DEFLATE_CODEC, ::avro::SNAPPY_CODEC, ::avro::ZSTD_CODEC}) {
        for (const size_t count : {0, 8}) {
            write_ids(codec, count);
            auto input = reader();
            ASSERT_TRUE(initialize(input.get()).ok());
            auto request = std::make_shared<FileScanRequest>();
            ASSERT_TRUE(input->open(request).ok());
            EXPECT_EQ(read_all(input.get(), Block()).size(), count);
        }
    }
}

TEST_F(AvroReaderTest, NegativeMetadataBlocksEnforceExactBounds) {
    const std::string json =
            R"({"type":"record","name":"r","fields":[{"name":"v","type":"long"}]})";
    write_header_json(json);
    std::ifstream input_file(path, std::ios::binary);
    const std::string original((std::istreambuf_iterator<char>(input_file)), {});
    input_file.close();
    const std::string entry = original.substr(5, original.size() - 5 - 17);
    const std::string tail = original.substr(original.size() - 17);
    auto encode = [](uint64_t value) {
        std::string bytes;
        value *= 2;
        while (value >= 128) {
            bytes.push_back(static_cast<char>((value & 127) | 128));
            value >>= 7;
        }
        bytes.push_back(static_cast<char>(value));
        return bytes;
    };
    for (const int delta : {-1, 0, 1}) {
        SCOPED_TRACE(delta);
        // A negative block can be followed by another positive metadata block.
        const std::string bytes = "Obj\x01" + std::string(1, '\x01') +
                                  encode(entry.size() + delta) + entry + encode(1) + encode(10) +
                                  "avro.codec" + encode(4) + "null" + tail;
        std::ofstream output(path, std::ios::binary);
        output.write(bytes.data(), bytes.size());
        output.close();
        auto input = reader();
        const auto status = initialize(input.get());
        EXPECT_EQ(status.ok(), delta == 0) << status;
        EXPECT_TRUE(input->close().ok());
    }
}

TEST_F(AvroReaderTest, EmptyRootRecordsKeepZeroByteRowsAndSplitPositions) {
    const auto empty = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"empty_root","fields":[]})");
    for (auto codec :
         {::avro::NULL_CODEC, ::avro::DEFLATE_CODEC, ::avro::SNAPPY_CODEC, ::avro::ZSTD_CODEC}) {
        for (size_t count : {size_t(0), size_t(7)}) {
            SCOPED_TRACE(std::to_string(codec) + " count=" + std::to_string(count));
            {
                ::avro::DataFileWriter<::avro::GenericDatum> output(path.c_str(), empty, 32, codec);
                ::avro::GenericDatum datum(empty);
                for (size_t i = 0; i < count; ++i) {
                    output.write(datum);
                    if (i % 2 == 1) {
                        output.flush();
                    }
                }
                output.close();
            }
            auto input = reader();
            ASSERT_TRUE(initialize(input.get()).ok());
            EXPECT_TRUE(schema.empty());
            input->set_batch_size(2);
            ASSERT_TRUE(input->open(std::make_shared<FileScanRequest>()).ok());
            EXPECT_EQ(read_all(input.get(), Block()).size(), count);
            EXPECT_TRUE(input->close().ok());
            const int64_t bytes = std::filesystem::file_size(path);
            for (int64_t cut : {int64_t(0), int64_t(4), bytes / 2, bytes - 1, bytes}) {
                std::vector<std::vector<std::string>> combined;
                for (auto [offset, size] :
                     {std::pair<int64_t, int64_t> {0, cut}, {cut, bytes - cut}}) {
                    auto split = reader(offset, size);
                    ASSERT_TRUE(initialize(split.get()).ok());
                    auto request = std::make_shared<FileScanRequest>();
                    auto block = block_for({ROW_POSITION_COLUMN_ID}, request.get());
                    split->set_batch_size(2);
                    ASSERT_TRUE(split->open(request).ok());
                    const auto rows = read_all(split.get(), block);
                    combined.insert(combined.end(), rows.begin(), rows.end());
                }
                ASSERT_EQ(combined.size(), count);
                for (size_t i = 0; i < count; ++i) {
                    EXPECT_EQ(combined[i][0], std::to_string(i));
                }
            }
        }
    }
}

TEST_F(AvroReaderTest, EmptyRootRecordsKeepTableCountRowsThroughANullableCarrier) {
    const auto empty = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"empty_root","fields":[]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> output(path.c_str(), empty);
        ::avro::GenericDatum datum(empty);
        for (int i = 0; i < 5; ++i) {
            output.write(datum);
        }
        output.close();
    }
    TFileScanRangeParams params;
    params.__set_file_type(TFileType::FILE_LOCAL);
    params.__set_format_type(TFileFormatType::FORMAT_AVRO);
    ColumnDefinition carrier;
    carrier.name = "__dummy_col";
    carrier.identifier = Field::create_field<TYPE_STRING>(carrier.name);
    carrier.type = make_nullable(std::make_shared<DataTypeString>());
    NativeTableReader table;
    ASSERT_TRUE(table.init({.projected_columns = {carrier},
                            .conjuncts = {},
                            .format = FileFormat::AVRO,
                            .scan_params = &params,
                            .io_ctx = std::make_shared<io::IOContext>(),
                            .runtime_state = &state,
                            .scanner_profile = &profile,
                            .push_down_agg_type = TPushAggOp::COUNT,
                            .push_down_count_columns = std::vector<GlobalIndex> {}})
                        .ok());
    SplitReadOptions split;
    split.current_range.__set_path(path);
    split.current_range.__set_start_offset(0);
    split.current_range.__set_size(std::filesystem::file_size(path));
    split.current_range.__set_file_size(std::filesystem::file_size(path));
    split.current_split_format = FileFormat::AVRO;
    ASSERT_TRUE(table.prepare_split(split).ok());
    Block block {{carrier.type->create_column(), carrier.type, carrier.name}};
    bool eof = false;
    size_t rows = 0;
    while (!eof) {
        block.clear_column_data();
        const auto status = table.get_block(&block, &eof);
        ASSERT_TRUE(status.ok()) << status;
        rows += block.rows();
        for (size_t row = 0; row < block.rows(); ++row) {
            EXPECT_TRUE(block.get_by_position(0).column->is_null_at(row));
        }
    }
    EXPECT_EQ(rows, 5);
    EXPECT_TRUE(table.close().ok());
}

TEST_F(AvroReaderTest, NullableNestedValuesAndFieldIdentifiers) {
    const auto avro_schema =
            ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"row","fields":[
      {"name":"number","type":["long","null"],"field-id":1},
      {"name":"nested","field-id":2,"type":["null",{"type":"record","name":"nested","fields":[
        {"name":"text","type":"string","field-id":3}]}]},
      {"name":"items","field-id":4,"type":{"type":"array","items":["null","int"],"element-id":5}},
      {"name":"labels","field-id":6,"type":{"type":"map","values":["null","string"],"key-id":7,"value-id":8}}
    ]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        ::avro::GenericDatum datum(avro_schema);
        auto& record = datum.value<::avro::GenericRecord>();
        record.fieldAt(0).selectBranch(0);
        record.fieldAt(0).value<int64_t>() = 42;
        record.fieldAt(1).selectBranch(1);
        record.fieldAt(1).value<::avro::GenericRecord>().fieldAt(0).value<std::string>() = "value";
        auto& items = record.fieldAt(2).value<::avro::GenericArray>().value();
        // The array's schema is a union; use its actual datum shape for encoded NULLs.
        auto item_schema = avro_schema.root()->leafAt(2)->leafAt(0);
        ::avro::GenericDatum item(item_schema);
        item.selectBranch(1);
        item.value<int32_t>() = 7;
        items.push_back(item);
        item.selectBranch(0);
        items.push_back(item);
        writer.write(datum);
        record.fieldAt(0).selectBranch(1);
        record.fieldAt(1).selectBranch(0);
        items.clear();
        writer.write(datum);
        writer.close();
    }
    auto input = reader(0, -1, false, false, std::nullopt, false, true);
    ASSERT_TRUE(initialize(input.get()).ok());
    EXPECT_EQ(schema[1].children[0].get_identifier_field_id(), 3);
    EXPECT_EQ(schema[2].children[0].get_identifier_field_id(), 5);
    EXPECT_EQ(schema[3].children[0].get_identifier_field_id(), 7);
    EXPECT_EQ(schema[3].children[1].get_identifier_field_id(), 8);
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({2, 0, 1, 3}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    const auto rows = read_all(input.get(), block);
    ASSERT_EQ(rows.size(), 2);
    EXPECT_EQ(rows[0][1], "42");
    EXPECT_EQ(rows[1][1], "NULL");
    EXPECT_EQ(rows[1][2], "NULL");
    EXPECT_EQ(rows[1][0], "[]");
}

TEST_F(AvroReaderTest, LogicalTypesPreserveNegativeEpochAndDecimalValues) {
    const auto avro_schema =
            ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"logical","fields":[
      {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":2}},
      {"name":"day","type":{"type":"int","logicalType":"date"}},
      {"name":"instant","type":{"type":"long","logicalType":"timestamp-micros"}},
      {"name":"clock","type":{"type":"long","logicalType":"local-timestamp-millis"}},
      {"name":"nanos","type":{"type":"long","logicalType":"local-timestamp-nanos"}},
      {"name":"raw","type":"bytes"}
    ]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        ::avro::GenericDatum datum(avro_schema);
        auto& record = datum.value<::avro::GenericRecord>();
        record.fieldAt(0).value<std::vector<uint8_t>>() = {0xcf, 0xc7};
        record.fieldAt(1).value<int32_t>() = -1;
        record.fieldAt(2).value<int64_t>() = -1;
        record.fieldAt(3).value<int64_t>() = -1;
        record.fieldAt(4).value<int64_t>() = -1;
        record.fieldAt(5).value<std::vector<uint8_t>>() = {0, 1, 255};
        writer.write(datum);
        writer.close();
    }
    auto input = reader(0, -1, true, true);
    ASSERT_TRUE(initialize(input.get()).ok());
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_DECIMAL64);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_precision(), 12);
    EXPECT_EQ(remove_nullable(schema[5].type)->get_primitive_type(), TYPE_VARBINARY);
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0, 1, 2, 3, 4}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    size_t size = 0;
    bool eof = false;
    ASSERT_TRUE(input->get_block(&block, &size, &eof).ok());
    std::vector<std::vector<std::string>> rows(1);
    for (size_t i = 0; i < block.columns(); ++i) {
        const auto& column = block.get_by_position(i);
        rows[0].push_back(column.type->to_string(*column.column, 0));
    }
    ASSERT_EQ(size, 1);
    ASSERT_EQ(rows.size(), 1);
    EXPECT_EQ(rows[0][0], "-123.45");
    EXPECT_EQ(rows[0][1], "1969-12-31");
    const auto& instant = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    const auto& values = assert_cast<const ColumnTimeStampTz&>(instant.get_nested_column());
    EXPECT_EQ(values.get_element(0).to_string(cctz::utc_time_zone(), 6),
              "1969-12-31 23:59:59.999999+00:00");
    EXPECT_EQ(rows[0][3], "1969-12-31 23:59:59.999");
    EXPECT_EQ(rows[0][4], "1969-12-31 23:59:59.999999999");
}

TEST_F(AvroReaderTest, MapperTimestampProjectionPreservesLoadColumnType) {
    for (const char* logical : {"timestamp-millis", "timestamp-micros"}) {
        const auto json = std::string(R"({"type":"record","name":"r","fields":[
          {"name":"instant","type":{"type":"long","logicalType":")") +
                          logical + R"("}}]})";
        const auto avro_schema = ::avro::compileJsonSchemaFromString(json);
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
            ::avro::GenericDatum datum(avro_schema);
            datum.value<::avro::GenericRecord>().fieldAt(0).value<int64_t>() = 0;
            writer.write(datum);
            writer.close();
        }
        auto input = reader();
        ASSERT_TRUE(initialize(input.get()).ok());
        auto mapper = input->create_column_mapper({.mode = TableColumnMappingMode::BY_NAME});
        ASSERT_TRUE(mapper->create_mapping(schema, {}, schema).ok());
        auto request = std::make_shared<FileScanRequest>();
        ASSERT_TRUE(mapper->create_scan_request({}, schema, request.get(), &state).ok());
        Block block;
        for (const auto& mapping : mapper->mappings()) {
            EXPECT_EQ(remove_nullable(mapping.file_type)->get_primitive_type(), TYPE_DATETIMEV2);
            block.insert({mapping.file_type->create_column(), mapping.file_type,
                          mapping.file_column_name});
        }
        ASSERT_TRUE(input->open(request).ok());
        EXPECT_EQ(
                read_all(input.get(), block),
                (std::vector<std::vector<std::string>> {{logical == std::string("timestamp-millis")
                                                                 ? "1970-01-01 00:00:00.000"
                                                                 : "1970-01-01 00:00:00.000000"}}));
    }
}

TEST_F(AvroReaderTest, RejectsInstantNanosecondsWithoutLosingTimezoneOrPrecision) {
    write_header_json(R"({"type":"record","name":"r","fields":[{"name":"instant",
                "type":{"type":"long","logicalType":"timestamp-nanos","adjust-to-utc":true}}]})");
    for (const bool timestamp_tz : {false, true}) {
        auto input = reader(0, -1, timestamp_tz);
        const auto status = initialize(input.get());
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("timestamp-nanos"), std::string::npos) << status;
        auto iceberg = reader(0, -1, timestamp_tz, false, std::nullopt, false, true);
        ASSERT_TRUE(initialize(iceberg.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        const auto opened = iceberg->open(request);
        EXPECT_FALSE(opened.ok());
        EXPECT_NE(opened.to_string().find("timestamp-nanos"), std::string::npos) << opened;
    }
}

TEST_F(AvroReaderTest, HiveUnmarkedTimestampsRequireAnExplicitReaderPolicy) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"id","type":"long"},{"name":"v","type":{"type":"long","logicalType":"timestamp-millis"}}]})");
    write_raw_block(avro_schema, ::avro::NULL_CODEC, std::vector<uint8_t> {84, 0});
    const std::string policy_key = "hive.avro.timestamp.skip.conversion";
    for (const auto* zone : {"UTC", "Asia/Shanghai"}) {
        state.set_timezone(zone);
        for (const std::string policy : {"", "false", "true"}) {
            ASSERT_NO_FATAL_FAILURE(check_hive_timestamp_policy(policy));
        }
    }
    properties->properties.erase(policy_key);
    auto input = reader(0, -1, false, false, std::nullopt, true);
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    EXPECT_EQ(read_all(input.get(), block), (std::vector<std::vector<std::string>> {{"42"}}));
}

TEST_F(AvroReaderTest, HiveWriterTimezoneAndCalendarStayInTheHivePath) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[
                {"name":"day","type":{"type":"int","logicalType":"date"}},
                {"name":"clock","type":{"type":"long","logicalType":"timestamp-millis"}}]})");
    ::avro::Metadata metadata;
    const std::string writer_zone = "America/Los_Angeles";
    metadata["writer.time.zone"] = {writer_zone.begin(), writer_zone.end()};
    metadata["writer.proleptic"] = {'f', 'a', 'l', 's', 'e'};
    properties->properties["hive.avro.timestamp.skip.conversion"] = "true";
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                            ::avro::NULL_CODEC, metadata);
        ::avro::GenericDatum datum(avro_schema);
        auto& record = datum.value<::avro::GenericRecord>();
        record.fieldAt(0).value<int32_t>() = -141428;
        record.fieldAt(1).value<int64_t>() = 1704182400000LL;
        writer.write(datum);
        writer.close();
    }
    for (const bool hive : {false, true}) {
        auto input = reader(0, -1, false, false, std::nullopt, hive);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0, 1}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        EXPECT_EQ(read_all(input.get(), block),
                  (std::vector<std::vector<std::string>> {
                          {hive ? "1582-10-04" : "1582-10-14",
                           hive ? "2024-01-02 00:00:00.000" : "2024-01-02 08:00:00.000"}}));
    }
}

TEST_F(AvroReaderTest, HiveUnmarkedHistoricalDatesRejectAmbiguousCalendars) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"v","type":{"type":"int","logicalType":"date"}}]})");
    for (const std::string calendar : {"", "true", "false"}) {
        ::avro::Metadata metadata;
        if (!calendar.empty()) {
            metadata["writer.proleptic"] = {calendar.begin(), calendar.end()};
        }
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                                ::avro::NULL_CODEC, metadata);
            ::avro::GenericDatum datum(avro_schema);
            datum.value<::avro::GenericRecord>().fieldAt(0).value<int32_t>() = -141428;
            writer.write(datum);
            writer.close();
        }
        Block block;
        const auto status = scan_hive(
                std::make_shared<DataTypeDateV2>(),
                hive_record_schema(R"({"type":"int","logicalType":"date"})", true), false, &block);
        if (calendar.empty()) {
            EXPECT_EQ(status.code(), ErrorCode::NOT_IMPLEMENTED_ERROR) << status;
            EXPECT_NE(status.to_string().find("calendar"), std::string::npos);
            Block count;
            EXPECT_TRUE(
                    scan_hive(std::make_shared<DataTypeDateV2>(),
                              hive_record_schema(R"({"type":"int","logicalType":"date"})", true),
                              false, &count, "v", TPushAggOp::COUNT, std::vector<GlobalIndex> {})
                            .ok());
            EXPECT_EQ(count.rows(), 1);
        } else {
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(block.rows(), 1);
            EXPECT_EQ(block.get_by_position(0).type->to_string(*block.get_by_position(0).column, 0),
                      calendar == "true" ? "1582-10-14" : "1582-10-04");
        }
    }
    write_header_json(hive_record_schema(R"({"type":"int","logicalType":"date"})", false),
                      std::vector<uint8_t> {0xe5, 0xa1, 0x11});
    Block cutover;
    const auto status = scan_hive(
            std::make_shared<DataTypeDateV2>(),
            hive_record_schema(R"({"type":"int","logicalType":"date"})", true), false, &cutover);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(cutover.rows(), 1);
    EXPECT_EQ(cutover.get_by_position(0).type->to_string(*cutover.get_by_position(0).column, 0),
              "1582-10-15");
}

TEST_F(AvroReaderTest, HiveCalendarsCoverOldWritersAndCenturyBoundaries) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[
                {"name":"day","type":{"type":"int","logicalType":"date"}}]})");
    for (const int writer_version : {2, 3, 4}) {
        ::avro::Metadata metadata;
        if (writer_version >= 3) {
            metadata["writer.time.zone"] = {'U', 'T', 'C'};
        }
        if (writer_version == 4) {
            metadata["writer.proleptic"] = {'f', 'a', 'l', 's', 'e'};
        }
        const std::vector<int32_t> days =
                writer_version == 3
                        ? std::vector<int32_t> {-141438, -141427, -171606, -171605, -171605}
                        : std::vector<int32_t> {-141428, -141427, -171597, -171596, -171595};
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                                ::avro::NULL_CODEC, metadata);
            for (const auto day : days) {
                ::avro::GenericDatum datum(avro_schema);
                datum.value<::avro::GenericRecord>().fieldAt(0).value<int32_t>() = day;
                writer.write(datum);
            }
            writer.close();
        }
        auto input = reader(0, -1, false, false, std::nullopt, true);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        if (writer_version == 2) {
            // An unmarked legacy writer is indistinguishable from a standard Avro DATE writer.
            size_t rows = 0;
            bool eof = false;
            EXPECT_EQ(input->get_block(&block, &rows, &eof).code(),
                      ErrorCode::NOT_IMPLEMENTED_ERROR);
            EXPECT_TRUE(input->close().ok());
            continue;
        }
        EXPECT_EQ(read_all(input.get(), block),
                  (std::vector<std::vector<std::string>> {{"1582-10-04"},
                                                          {"1582-10-15"},
                                                          {"1500-02-28"},
                                                          {"1500-03-01"},
                                                          {"1500-03-01"}}));
    }
}

TEST_F(AvroReaderTest, SchemaExpansionIsAdmittedBeforeBuildingColumnTrees) {
    std::string json = R"({"type":"record","name":"root","fields":[
        {"name":"n0","type":{"type":"record","name":"N0","fields":[{"name":"v","type":"long"}]}})";
    for (int i = 1; i <= 15; ++i) {
        const auto previous = "N" + std::to_string(i - 1);
        json += ",{\"name\":\"n" + std::to_string(i) +
                "\",\"type\":{\"type\":\"record\",\"name\":\"N" + std::to_string(i) +
                "\",\"fields\":[{\"name\":\"a\",\"type\":\"" + previous +
                "\"},{\"name\":\"b\",\"type\":\"" + previous + "\"}]}}";
    }
    json += "]}";
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(
                path.c_str(), ::avro::compileJsonSchemaFromString(json));
        writer.close();
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_schema_limit", 8 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    auto input = reader();
    EXPECT_FALSE(initialize(input.get()).ok());
    EXPECT_TRUE(input->close().ok());
}

TEST_F(AvroReaderTest, RepeatedRecordNamesAreAdmittedBeforeBuildingColumnTrees) {
    std::string json = R"({"type":"record","name":"root","fields":[
        {"name":"n0","type":{"type":"record","name":"Shared","fields":[{"name":")";
    json += std::string(64 * 1024, 'a');
    json += R"(","type":"long"}]}})";
    for (int i = 1; i < 128; ++i) {
        json += ",{\"name\":\"n" + std::to_string(i) + "\",\"type\":\"Shared\"}";
    }
    json += "]}";
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(
                path.c_str(), ::avro::compileJsonSchemaFromString(json));
        writer.close();
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_schema_name_limit", 8 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    auto input = reader();
    const auto status = initialize(input.get());
    EXPECT_FALSE(status.ok()) << status;
    EXPECT_TRUE(input->close().ok());
}

TEST_F(AvroReaderTest, UnprojectedNamesAreAdmittedForTheWholeMappingLifetime) {
    std::string json = R"({"type":"record","name":"root","fields":[
        {"name":"n0","type":{"type":"record","name":"Shared","fields":[{"name":")";
    json += std::string(64 * 1024, 'a');
    json += R"(","type":"long"}]}})";
    for (int i = 1; i < 128; ++i) {
        json += ",{\"name\":\"n" + std::to_string(i) + "\",\"type\":\"Shared\"}";
    }
    json += R"(,{"name":"id","type":"int"}]})";
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(
                path.c_str(), ::avro::compileJsonSchemaFromString(json));
        writer.close();
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_schema_name_limit", 54 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    TFileScanRangeParams params;
    params.__set_file_type(TFileType::FILE_LOCAL);
    params.__set_format_type(TFileFormatType::FORMAT_AVRO);
    ColumnDefinition projected;
    projected.name = "id";
    projected.identifier = Field::create_field<TYPE_STRING>("id");
    projected.type = make_nullable(std::make_shared<DataTypeInt32>());
    NativeTableReader table;
    ASSERT_TRUE(table.init({.projected_columns = {projected},
                            .conjuncts = {},
                            .format = FileFormat::AVRO,
                            .scan_params = &params,
                            .io_ctx = std::make_shared<io::IOContext>(),
                            .runtime_state = &state,
                            .scanner_profile = &profile})
                        .ok());
    SplitReadOptions split;
    split.current_range.__set_path(path);
    split.current_range.__set_start_offset(0);
    split.current_range.__set_size(std::filesystem::file_size(path));
    split.current_range.__set_file_size(std::filesystem::file_size(path));
    split.current_split_format = FileFormat::AVRO;
    ASSERT_TRUE(table.prepare_split(split).ok());
    Block block;
    block.insert({projected.type->create_column(), projected.type, projected.name});
    bool eof = false;
    // Unrequested writer fields still live in the reader, table schema and mapper schema.
    EXPECT_FALSE(table.get_block(&block, &eof).ok());
    EXPECT_TRUE(table.close().ok());
}

TEST_F(AvroReaderTest, HiveCommentedReaderSchemasReachTheTableReader) {
    const std::string literal =
            R"({"type":"record","name":"r","fields":[{"name":"v","type":["null","int"],"default":null}]})";
    write_header_json(R"({"type":"record","name":"r","fields":[{"name":"v","type":"int"}]})",
                      std::vector<uint8_t> {2});
    auto scan = [&](const std::string& reader_schema, bool hdfs, Block* block) {
        TFileScanRangeParams params;
        params.__set_file_type(TFileType::FILE_LOCAL);
        params.__set_format_type(TFileFormatType::FORMAT_AVRO);
        if (hdfs) {
            THdfsConf conf;
            conf.__set_key("avro.schema.literal");
            conf.__set_value(reader_schema);
            THdfsParams hdfs_params;
            hdfs_params.__set_hdfs_conf({conf});
            params.__set_hdfs_params(hdfs_params);
        } else {
            params.__set_properties({{"avro.schema.literal", reader_schema}});
        }
        ColumnDefinition projected;
        projected.name = "v";
        projected.identifier = Field::create_field<TYPE_STRING>("v");
        projected.type = make_nullable(std::make_shared<DataTypeInt32>());
        hive::HiveReader table;
        RETURN_IF_ERROR(table.init({.projected_columns = {projected},
                                    .conjuncts = {},
                                    .format = FileFormat::AVRO,
                                    .scan_params = &params,
                                    .io_ctx = std::make_shared<io::IOContext>(),
                                    .runtime_state = &state,
                                    .scanner_profile = &profile}));
        Defer close([&] { EXPECT_TRUE(table.close().ok()); });
        SplitReadOptions split;
        split.current_range.__set_path(path);
        split.current_range.__set_start_offset(0);
        split.current_range.__set_size(std::filesystem::file_size(path));
        split.current_range.__set_file_size(std::filesystem::file_size(path));
        split.current_split_format = FileFormat::AVRO;
        RETURN_IF_ERROR(table.prepare_split(split));
        block->insert({projected.type->create_column(), projected.type, projected.name});
        bool eof = false;
        return table.get_block(block, &eof);
    };
    const auto quoted =
            literal.substr(0, literal.size() - 1) + R"(,"doc":"/* quoted */ // ] } \""})";
    const std::vector<std::string> accepted {
            "/* reader */ " + literal,
            "/* \" " + std::string(256, '[') + " */" + literal,
            "// \" ] }\n" + literal + "// trailing",
            "// \" ] }\r" + literal,
            "// \" ] }\r\n" + literal,
            literal.substr(0, 1) + "/* ] \" */" + literal.substr(1),
            quoted};
    const std::vector<std::string> rejected {
            literal + "/* unterminated", "/* " + literal,
            literal.substr(0, literal.size() - 1) + R"(,"invalid":NULL})",
            literal.substr(0, literal.size() - 1) + ",\"deep\":" + std::string(129, '[') + "0" +
                    std::string(129, ']') + "}"};
    for (bool hdfs : {false, true}) {
        for (const auto& value : accepted) {
            SCOPED_TRACE(testing::Message() << "hdfs=" << hdfs << " schema=" << value);
            Block block;
            const auto status = scan(value, hdfs, &block);
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(block.rows(), 1);
            const auto& column = block.get_by_position(0);
            EXPECT_EQ(column.type->to_string(*column.column, 0), "1");
        }
        for (const auto& value : rejected) {
            SCOPED_TRACE(value);
            Block block;
            EXPECT_FALSE(scan(value, hdfs, &block).ok());
        }
    }
}

TEST_F(AvroReaderTest, HiveCommentSupportDoesNotRelaxWriterSchemaJson) {
    write_header_json("/* writer */ " + std::string(ID_SCHEMA));
    auto input = reader();
    EXPECT_FALSE(initialize(input.get()).ok());
    EXPECT_TRUE(input->close().ok());
}

TEST_F(AvroReaderTest, HiveCountStarDoesNotInterpretItsCharCarrier) {
    const std::string writer =
            R"({"type":"record","name":"r","fields":[{"name":"v","type":{"type":"string","logicalType":"varchar","maxLength":3}}]})";
    const std::string literal =
            R"({"type":"record","name":"r","fields":[{"name":"v","type":["null",{"type":"string","logicalType":"varchar","maxLength":3}],"default":null}]})";
    write_header_json(writer,
                      std::vector<uint8_t> {8, 'a', 'b', 'c', 'd', 8, 'e', 'f', 'g', 'h', 8, 'i',
                                            'j', 'k', 'l'},
                      3);
    for (const auto& reader_schema : {std::string(), literal}) {
        Block count;
        const auto status = scan_hive(std::make_shared<DataTypeString>(), reader_schema, false,
                                      &count, "v", TPushAggOp::COUNT, std::vector<GlobalIndex> {});
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(count.rows(), 3);
        for (const auto& args : {std::optional<std::vector<GlobalIndex>> {},
                                 std::optional<std::vector<GlobalIndex>> {
                                         std::vector<GlobalIndex> {GlobalIndex(0)}}}) {
            ASSERT_NO_FATAL_FAILURE(check_hive_char_count_values(reader_schema, args));
        }
        ASSERT_NO_FATAL_FAILURE(
                check_hive_char_count_values(reader_schema, std::vector<GlobalIndex> {}, false));
        ASSERT_NO_FATAL_FAILURE(check_hive_char_count_values(
                reader_schema, std::vector<GlobalIndex> {}, true, true));
    }
}

TEST_F(AvroReaderTest, HiveBinarySlotPreservesBytesUnderBothPhysicalMappingHints) {
    const auto writer = hive_record_schema(R"("bytes")", false);
    const auto literal = hive_record_schema(R"("bytes")", true);
    write_header_json(writer, std::vector<uint8_t> {6, 0xff, 0, 0xc3});
    for (const bool mapping : {false, true}) {
        for (const bool explicit_literal : {false, true}) {
            Block block;
            const auto status = scan_hive(std::make_shared<DataTypeVarbinary>(),
                                          explicit_literal ? literal : "", true, &block, "v",
                                          TPushAggOp::NONE, std::nullopt, true, false, mapping);
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(block.rows(), 1);
            EXPECT_EQ(block.get_by_position(0).column->get_data_at(0).to_string(),
                      std::string("\xff\x00\xc3", 3));
        }
    }
}

TEST_F(AvroReaderTest, IcebergInstantNanosecondsDoNotBlockIndependentColumns) {
    std::filesystem::copy_file(
            "./be/test/format_v2/avro/test_data/iceberg_timestamps/iceberg_instant_nanos.avro",
            path, std::filesystem::copy_options::overwrite_existing);
    for (const bool mapping : {false, true}) {
        auto input = reader(0, -1, mapping, false, std::nullopt, false, true);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        EXPECT_EQ(read_all(input.get(), block),
                  (std::vector<std::vector<std::string>> {
                          {"1"}, {"2"}, {"3"}, {"4"}, {"5"}, {"6"}, {"7"}, {"8"}}));
        EXPECT_TRUE(input->close().ok());
    }
}

TEST_F(AvroReaderTest, IcebergInstantNanosRejectsSelectedRoots) {
    std::filesystem::copy_file(
            "./be/test/format_v2/avro/test_data/iceberg_timestamps/iceberg_instant_nanos.avro",
            path, std::filesystem::copy_options::overwrite_existing);
    for (const int id : {1, 2}) {
        auto input = reader(0, -1, false, false, std::nullopt, false, true);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({id}, request.get());
        const auto status = input->open(request);
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("timestamp-nanos"), std::string::npos) << status;
    }
}

TEST_F(AvroReaderTest, IcebergInstantNanosCountCarriersStillRejectValuePredicates) {
    std::filesystem::copy_file(
            "./be/test/format_v2/avro/test_data/iceberg_timestamps/iceberg_instant_nanos.avro",
            path, std::filesystem::copy_options::overwrite_existing);
    for (const bool predicate : {false, true}) {
        auto input = reader(0, -1, false, false, std::nullopt, false, true);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({1}, request.get());
        request->count_star_placeholder_columns.emplace_back(1);
        if (predicate) {
            request->predicate_columns.push_back(LocalColumnIndex {.index = 1});
        }
        const auto status = input->open(request);
        if (predicate) {
            EXPECT_FALSE(status.ok());
            EXPECT_NE(status.to_string().find("timestamp-nanos"), std::string::npos) << status;
        } else {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(read_all(input.get(), block).size(), 8);
        }
        EXPECT_TRUE(input->close().ok());
    }
}

TEST_F(AvroReaderTest, HiveNormalizedNestedNamesDoNotRelaxAvroReaderResolution) {
    const std::string nested =
            R"({"type":"record","name":"item","fields":[{"name":"Name","type":["null","int"],"default":null}]})";
    const auto type = std::make_shared<DataTypeStruct>(
            DataTypes {make_nullable(std::make_shared<DataTypeInt32>())}, Strings {"name"});
    for (const bool hdfs : {false, true}) {
        const auto literal = hive_record_schema(nested, true);
        write_header_json(literal, std::vector<uint8_t> {2, 2, 2});
        Block block;
        const auto status = scan_hive(type, literal, hdfs, &block);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(block.rows(), 1);
        const auto& record = assert_cast<const ColumnStruct&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                        .get_nested_column());
        EXPECT_EQ(type->get_elements()[0]->to_string(record.get_column(0), 0), "1");
        auto changed_case = literal;
        changed_case.replace(changed_case.find("Name"), 4, "name");
        Block rejected;
        EXPECT_FALSE(scan_hive(type, changed_case, hdfs, &rejected).ok());
    }
}

TEST_F(AvroReaderTest, HiveReadsFixedAndEnumCarriersWithoutRelaxingReaderResolution) {
    for (bool hdfs : {false, true}) {
        check_hive_enum_carrier(hdfs);
        check_hive_fixed_binary_carrier(hdfs);
        check_hive_fixed_decimal_carrier(hdfs);
    }
}

TEST_F(AvroReaderTest, HiveNestedFixedDecimalsPreserveBinaryAndNullCarriers) {
    for (const int shape : {0, 1, 2}) {
        ASSERT_NO_FATAL_FAILURE(check_hive_nested_fixed_shape(shape));
    }
}

TEST_F(AvroReaderTest, HiveIgnoresStringCoercionsOnlyInUnprojectedFields) {
    for (const auto* logical : {"char", "varchar", "ChAr", "VaRcHaR"}) {
        for (const bool explicit_reader : {false, true}) {
            ASSERT_NO_FATAL_FAILURE(
                    check_hive_string_coercion_projection(logical, explicit_reader));
        }
    }
}

TEST_F(AvroReaderTest, HiveValidatesImplicitAndTransportedReaderSchemasBeforeMapping) {
    // This matrix checks schema resolution with a known UTC reader policy.
    // The independent timezone matrix verifies that an unknown policy rejects materialization.
    hive_timestamp_skip_conversion = true;
    auto record = [](const std::string& type) {
        return "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"v\",\"type\":" + type +
               "}]}";
    };
    auto scan = [&](DataTypePtr type, const std::string& literal, bool hdfs, Block* block) {
        return scan_hive(type, literal, hdfs, block);
    };
    const std::string date = R"({"type":"int","logicalType":"date"})";
    const std::string millis = R"({"type":"long","logicalType":"timestamp-millis"})";
    const std::string micros = R"({"type":"long","logicalType":"timestamp-micros"})";
    for (const auto& [writer_type, table_type, accepted] :
         std::vector<std::tuple<std::string, DataTypePtr, bool>> {
                 {date, std::make_shared<DataTypeInt32>(), false},
                 {R"("int")", std::make_shared<DataTypeDateV2>(), false},
                 {R"("long")", std::make_shared<DataTypeInt32>(), false},
                 {micros, std::make_shared<DataTypeDateTimeV2>(6), false},
                 {millis, std::make_shared<DataTypeDateTimeV2>(3), true},
                 {date, std::make_shared<DataTypeDateV2>(), true},
                 {R"("int")", std::make_shared<DataTypeInt64>(), true},
                 {R"("int")", std::make_shared<DataTypeInt8>(), true}}) {
        SCOPED_TRACE(writer_type + " -> " + table_type->get_name());
        write_raw_block(::avro::compileJsonSchemaFromString(record(writer_type)),
                        ::avro::NULL_CODEC, {2});
        Block block;
        const auto status = scan(table_type, "", false, &block);
        EXPECT_EQ(status.ok(), accepted) << status;
        if (accepted) {
            EXPECT_EQ(block.rows(), 1);
        }
    }
    write_raw_block(::avro::compileJsonSchemaFromString(record(R"("int")")), ::avro::NULL_CODEC,
                    {2});
    const std::string explicit_date =
            R"({"type":"record","name":"r","fields":[{"name":"v","type":["null",{"type":"int","logicalType":"date"}],"default":null}]})";
    const std::string explicit_int =
            R"({"type":"record","name":"r","fields":[{"name":"v","type":["null","int"],"default":null}]})";
    for (bool hdfs : {false, true}) {
        Block rejected, accepted;
        EXPECT_FALSE(scan(std::make_shared<DataTypeInt32>(), explicit_date, hdfs, &rejected).ok());
        EXPECT_TRUE(scan(std::make_shared<DataTypeInt32>(), explicit_int, hdfs, &accepted).ok());
        ASSERT_EQ(accepted.rows(), 1);
        EXPECT_EQ(
                accepted.get_by_position(0).type->to_string(*accepted.get_by_position(0).column, 0),
                "1");
    }
    // An explicit reader promotion must not be skipped on the way to the HMS output type.
    // 16777217 rounds to 16777216 as FLOAT but remains exact as DOUBLE.
    write_raw_block(::avro::compileJsonSchemaFromString(record(R"("int")")), ::avro::NULL_CODEC,
                    {0x82, 0x80, 0x80, 0x10});
    const std::string explicit_float =
            R"({"type":"record","name":"r","fields":[{"name":"v","type":["null","float"],"default":null}]})";
    const std::string explicit_long =
            R"({"type":"record","name":"r","fields":[{"name":"v","type":["null","long"],"default":null}]})";
    for (bool hdfs : {false, true}) {
        Block rounded, exact, widened, missing;
        EXPECT_FALSE(
                scan(std::make_shared<DataTypeFloat64>(), explicit_float, hdfs, &rounded).ok());
        EXPECT_TRUE(scan(std::make_shared<DataTypeFloat32>(), explicit_float, hdfs, &exact).ok());
        EXPECT_TRUE(scan(std::make_shared<DataTypeInt64>(), explicit_long, hdfs, &widened).ok());
        EXPECT_FALSE(scan(std::make_shared<DataTypeInt32>(),
                          R"({"type":"record","name":"r","fields":[]})", hdfs, &missing)
                             .ok());
    }
    for (const auto* logical : {"char", "varchar", "ChAr", "VaRcHaR"}) {
        const std::string value_type = std::string(R"({"type":"string","logicalType":")") +
                                       logical + R"(","maxLength":3})";
        // Preserve the Hive annotation: Avro C++ would erase it while writing a fixture.
        write_header_json(record(value_type), std::vector<uint8_t> {8, 'a', 'b', 'c', 'd'});
        const std::string literal =
                "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"v\",\"type\":["
                "\"null\"," +
                value_type + "],\"default\":null}]}";
        Block implicit_block, explicit_block;
        ASSERT_TRUE(scan(std::make_shared<DataTypeString>(), "", false, &implicit_block).ok());
        ASSERT_EQ(implicit_block.rows(), 1);
        EXPECT_EQ(implicit_block.get_by_position(0).column->get_data_at(0).to_string(), "abcd");
        EXPECT_FALSE(
                scan(std::make_shared<DataTypeString>(), literal, false, &explicit_block).ok());
    }
    write_raw_block(::avro::compileJsonSchemaFromString(record(R"("bytes")")), ::avro::NULL_CODEC,
                    {2, 0xff});
    const std::string explicit_string =
            R"({"type":"record","name":"r","fields":[{"name":"v","type":["null","string"],"default":null}]})";
    Block invalid_utf8;
    // Java's bytes-to-string resolution replaces FF with U+FFFD; raw insertion would retain FF.
    EXPECT_FALSE(
            scan(std::make_shared<DataTypeString>(), explicit_string, false, &invalid_utf8).ok());
}

TEST_F(AvroReaderTest, ValidatesPhysicalReaderSchemaBeforeSqlCasts) {
    auto record = [](const std::string& type, const std::string& name = "v",
                     const std::string& record_name = "r") {
        return "{\"type\":\"record\",\"name\":\"" + record_name + "\",\"fields\":[{\"name\":\"" +
               name + "\",\"type\":[\"null\"," + type + "],\"default\":null}]}";
    };
    const std::string date = R"({"type":"int","logicalType":"date"})";
    const std::string millis = R"({"type":"long","logicalType":"timestamp-millis"})";
    const std::string micros = R"({"type":"long","logicalType":"timestamp-micros"})";
    const std::string decimal =
            R"({"type":"bytes","logicalType":"decimal","precision":9,"scale":2})";
    const std::vector<std::pair<std::string, std::string>> incompatible = {
            {date, R"("int")"},
            {R"("int")", date},
            {millis, R"("long")"},
            {micros, millis},
            {R"({"type":"long","logicalType":"local-timestamp-millis"})", millis},
            {decimal, R"("bytes")"},
            {R"("bytes")", decimal},
            {R"({"type":"string","logicalType":"uuid"})", R"("string")"},
            {R"("long")", R"("int")"},
            {R"("double")", R"("long")"},
            {R"({"type":"array","items":"long"})", R"("long")"},
            {"{\"type\":\"array\",\"items\":" + date + "}", R"({"type":"array","items":"int"})"},
            {"{\"type\":\"map\",\"values\":" + micros + "}",
             "{\"type\":\"map\",\"values\":" + millis + "}"},
            {record(date, "child", "nested"), record(R"("int")", "child", "nested")}};
    for (const auto& [writer, read] : incompatible) {
        SCOPED_TRACE(writer + " -> " + read);
        write_header_json(record(writer));
        auto input = reader();
        ASSERT_TRUE(initialize(input.get()).ok());
        EXPECT_FALSE(input->validate_reader_schema(record(read)).ok());
    }
    for (const auto& [writer, read] :
         std::vector<std::pair<std::string, std::string>> {{date, date},
                                                           {millis, millis},
                                                           {decimal, decimal},
                                                           {R"("int")", R"("long")"},
                                                           {R"("float")", R"("double")"}}) {
        write_header_json(record(writer));
        auto input = reader();
        ASSERT_TRUE(initialize(input.get()).ok());
        EXPECT_TRUE(input->validate_reader_schema(record(read)).ok());
    }
    write_header_json(record(R"("long")", "Value"));
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    EXPECT_FALSE(input->validate_reader_schema(record(R"("long")", "value")).ok());
    EXPECT_TRUE(input->validate_reader_schema(record(R"("long")", "added")).ok());
    EXPECT_TRUE(input->validate_reader_schema(record(R"("long")", "Value", "other")).ok());
}

TEST_F(AvroReaderTest, RejectsHiveAnnotationCaseVariantsBeforeCompilerErasure) {
    for (const auto* logical : {"ChAr", "VaRcHaR", "DeCiMaL", "dec\u0131mal"}) {
        const bool decimal = std::string(logical) != "ChAr" && std::string(logical) != "VaRcHaR";
        const std::string physical = decimal ? R"("bytes")" : R"("string")";
        const std::string annotated =
                std::string("{\"type\":") + physical + ",\"logicalType\":\"" + logical +
                (decimal ? "\",\"precision\":9,\"scale\":2}" : "\",\"maxLength\":3}");
        for (int nesting = 0; nesting < 4; ++nesting) {
            auto schema = [&](const std::string& value) {
                const auto nested = nesting == 1   ? "{\"type\":\"array\",\"items\":" + value + "}"
                                    : nesting == 2 ? "{\"type\":\"map\",\"values\":" + value + "}"
                                    : nesting == 3 ? "{\"type\":\"record\",\"name\":\"n\","
                                                     "\"fields\":[{\"name\":\"child\",\"type\":" +
                                                             value + "}]}"
                                                   : value;
                return "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"v\",\"type\":" +
                       nested + "}]}";
            };
            SCOPED_TRACE(std::string(logical) + " nesting=" + std::to_string(nesting));
            write_header_json(schema(annotated));
            auto writer_annotation = reader();
            ASSERT_TRUE(initialize(writer_annotation.get()).ok());
            EXPECT_FALSE(writer_annotation->validate_reader_schema(schema(annotated)).ok());
            EXPECT_TRUE(writer_annotation->close().ok());
            write_header_json(schema(physical));
            auto reader_annotation = reader();
            ASSERT_TRUE(initialize(reader_annotation.get()).ok());
            EXPECT_FALSE(reader_annotation->validate_reader_schema(schema(annotated)).ok());
        }
    }
}

TEST_F(AvroReaderTest, RejectsDuplicateSchemaKeysBeforeDefaultConstruction) {
    for (const auto* json :
         {R"({"type":"record","name":"r","fields":[{"name":"v","type":["null","long"],"default":null,"default":null}]})",
          R"({"type":"record","name":"r","fields":[{"name":"v","type":{"type":"string","logicalType":"char","logicalType":"other","maxLength":3}}]})",
          R"({"type":"record","name":"r","fields":[{"name":"v","type":"long","type":"int"}]})"}) {
        SCOPED_TRACE(json);
        write_header_json(json);
        auto input = reader();
        const auto status = initialize(input.get());
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("Duplicate"), std::string::npos) << status;
    }
    write_header_json(R"({"type":"record","name":"r","fields":[{"name":"v","type":"long"}]})");
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    EXPECT_FALSE(
            input->validate_reader_schema(
                         R"({"type":"record","name":"r","fields":[{"name":"v","type":["null","long"],"default":null,"default":null}]})")
                    .ok());
}

TEST_F(AvroReaderTest, WriterNullDefaultsDoNotRequireTheFirstUnionBranch) {
    for (const auto* value : {R"("long")",
                              R"({"type":"record","name":"child","fields":[{"name":"v",
                                  "type":{"type":"fixed","name":"fixed_value","size":4096}}]})"}) {
        const std::string json =
                R"({"type":"record","name":"root","fields":[{"name":"value","type":[)" +
                std::string(value) + R"(,"null"],"default":null}]})";
        write_header_json(json);
        auto input = reader();
        const auto status = initialize(input.get());
        ASSERT_TRUE(status.ok()) << status;
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        EXPECT_TRUE(read_all(input.get(), block).empty());
    }
}

TEST_F(AvroReaderTest, LateRangesAvoidTinyPrefixReads) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"id","type":"long"},
                {"name":"payload","type":"string"}]})");
    size_t cut = 0;
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        for (int64_t i = 0; i < 1024; ++i) {
            ::avro::GenericDatum datum(avro_schema);
            auto& record = datum.value<::avro::GenericRecord>();
            record.fieldAt(0).value<int64_t>() = i;
            record.fieldAt(1).value<std::string>().assign(4096, 'x');
            writer.write(datum);
            writer.flush();
            if (i == 899) {
                cut = std::filesystem::file_size(path);
            }
        }
        writer.close();
    }
    for (const bool coordinates : {false, true}) {
        io_stats = {};
        auto input = reader(cut);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for(coordinates ? std::vector<int32_t> {ROW_POSITION_COLUMN_ID, 0}
                                           : std::vector<int32_t> {0},
                               request.get());
        const auto before = io_stats.read_calls;
        ASSERT_TRUE(input->open(request).ok());
        // Ordinary scans must prove boundaries through the same coalesced prefix as row-id scans.
        EXPECT_LE(io_stats.read_calls - before, 10);
        const auto rows = read_all(input.get(), block);
        ASSERT_EQ(rows.size(), 124);
        for (size_t i = 0; i < rows.size(); ++i) {
            EXPECT_EQ(rows[i].back(), std::to_string(i + 900));
            if (coordinates) {
                EXPECT_EQ(rows[i].front(), std::to_string(i + 900));
            }
        }
    }
}

TEST_F(AvroReaderTest, NullUnionsDoNotReserveUnselectedFixedStorage) {
    for (const bool null_first : {false, true}) {
        for (const bool nested : {false, true}) {
            const std::string large = R"({"type":"fixed","name":"large","size":134217728})";
            const auto members = null_first ? "\"null\"," + large : large + ",\"null\"";
            const std::string value_type = "[" + members + "]";
            const auto type = nested ? "[\"null\",{\"type\":\"record\",\"name\":\"inner\","
                                       "\"fields\":[{\"name\":\"v\",\"type\":" +
                                               value_type + "}]}]"
                                     : value_type;
            const auto avro_schema = ::avro::compileJsonSchemaFromString(
                    R"({"type":"record","name":"r","fields":[{"name":"value","type":)" + type +
                    "}]}");
            std::vector<uint8_t> payload;
            if (nested) {
                payload.push_back(2);
            }
            payload.push_back(null_first ? 0 : 2);
            write_raw_block(avro_schema, ::avro::NULL_CODEC, payload);
            auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                            "avro_null_union", 8 * 1024 * 1024);
            SCOPED_ATTACH_TASK(tracker);
            auto input = reader();
            ASSERT_TRUE(initialize(input.get()).ok());
            auto request = std::make_shared<FileScanRequest>();
            auto block = block_for({0}, request.get());
            const auto status = input->open(request);
            ASSERT_TRUE(status.ok()) << status;
            const auto rows = read_all(input.get(), block);
            ASSERT_EQ(rows.size(), 1);
            if (nested) {
                EXPECT_NE(rows[0][0], "NULL");
            } else {
                EXPECT_EQ(rows[0][0], "NULL");
            }
        }
    }
}

TEST_F(AvroReaderTest, EmptyContainersDoNotAdmitUnmaterializedFixedValues) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value",
                "type":{"type":"fixed","name":"large","size":134217728}}]})");
    for (const auto codec :
         {::avro::NULL_CODEC, ::avro::DEFLATE_CODEC, ::avro::SNAPPY_CODEC, ::avro::ZSTD_CODEC}) {
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                                codec);
            writer.close();
        }
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                        "avro_empty_fixed", 8 * 1024 * 1024);
        SCOPED_ATTACH_TASK(tracker);
        auto input = reader();
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        const auto status = input->open(request);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_TRUE(read_all(input.get(), block).empty());
    }
}

TEST_F(AvroReaderTest, RepeatedUnionBranchesReuseTheirAdmittedStorage) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value",
                "type":["null",{"type":"fixed","name":"large","size":1048576}]}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                            ::avro::SNAPPY_CODEC);
        for (int i = 0; i < 2; ++i) {
            ::avro::GenericDatum datum(avro_schema);
            auto& value = datum.value<::avro::GenericRecord>().fieldAt(0);
            value.selectBranch(1);
            value.value<::avro::GenericFixed>().value().assign(1048576, 'x');
            writer.write(datum);
            writer.flush();
        }
        writer.close();
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_reused_union", 5 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    input->set_batch_size(1);
    const auto rows = read_all(input.get(), block);
    ASSERT_EQ(rows.size(), 2);
    EXPECT_EQ(rows[0][0].size(), 1048576);
    EXPECT_EQ(rows[1][0], rows[0][0]);
}

TEST_F(AvroReaderTest, DeflateFinishesPendingOutputAfterConsumingItsInput) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value",
                "type":{"type":"fixed","name":"s","size":65538}}]})");
    std::vector<uint8_t> compressed;
    size_t bits = 0;
    auto bit = [&](unsigned value) {
        if (bits % 8 == 0) {
            compressed.push_back(0);
        }
        compressed.back() |= (value & 1) << (bits++ % 8);
    };
    auto symbol = [&](unsigned value) {
        const unsigned length = value <= 143 ? 8 : value <= 255 ? 9 : value <= 279 ? 7 : 8;
        const unsigned code = value <= 143   ? value + 48
                              : value <= 255 ? value - 144 + 400
                              : value <= 279 ? value - 256
                                             : value - 280 + 192;
        for (int i = length - 1; i >= 0; --i) {
            bit(code >> i);
        }
    };
    bit(1);
    bit(1);
    bit(0); // Final fixed-Huffman block.
    for (int i = 0; i < 1034; ++i) {
        symbol('x');
    }
    for (int i = 0; i < 250; ++i) {
        symbol(285); // Length 258, distance 1.
        for (int j = 0; j < 5; ++j) {
            bit(0);
        }
    }
    symbol(258); // The final length-4 match crosses the 64 KiB output boundary.
    for (int j = 0; j < 5; ++j) {
        bit(0);
    }
    symbol(256);
    write_raw_block(avro_schema, ::avro::DEFLATE_CODEC, compressed);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    const auto rows = read_all(input.get(), block);
    ASSERT_EQ(rows.size(), 1);
    EXPECT_EQ(rows[0][0], std::string(65538, 'x'));
}

TEST_F(AvroReaderTest, EmptyDeflateBlocksReleaseTheirCodecWorkspaces) {
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(
                path.c_str(), ::avro::compileJsonSchemaFromString(ID_SCHEMA), 32,
                ::avro::DEFLATE_CODEC);
        for (int i = 0; i < 40; ++i) {
            writer.flush();
        }
        writer.close();
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_empty_blocks", 8 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    size_t rows = 0;
    bool eof = false;
    const auto status = input->get_block(&block, &rows, &eof);
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_EQ(rows, 0);
    EXPECT_TRUE(eof);
}

TEST_F(AvroReaderTest, EmptyDeflatePayloadStillRejectsRecordsRequiringBytes) {
    for (const auto& json :
         {std::string(ID_SCHEMA), std::string(R"({"type":"record","name":"r","fields":[
                                {"name":"v","type":["null","int"]}]})"),
          std::string(R"({"type":"record","name":"r","fields":[
                                {"name":"v","type":{"type":"array","items":"null"}}]})")}) {
        const auto avro_schema = ::avro::compileJsonSchemaFromString(json);
        for (bool projected : {false, true}) {
            write_raw_block(avro_schema, ::avro::DEFLATE_CODEC, {});
            auto input = reader();
            ASSERT_TRUE(initialize(input.get()).ok());
            auto request = std::make_shared<FileScanRequest>();
            Block block = projected ? block_for({0}, request.get()) : Block();
            ASSERT_TRUE(input->open(request).ok());
            size_t rows = 0;
            bool eof = false;
            EXPECT_FALSE(input->get_block(&block, &rows, &eof).ok());
            EXPECT_EQ(rows, 0);
            EXPECT_TRUE(input->close().ok());
        }
    }
}

TEST_F(AvroReaderTest, DeflateZeroByteRecordsRetainNullColumns) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"v","type":"null"}]})");
    write_raw_block(avro_schema, ::avro::DEFLATE_CODEC, {}, 3);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    const auto rows = read_all(input.get(), block);
    ASSERT_EQ(rows.size(), 3);
    for (const auto& row : rows) {
        EXPECT_EQ(row[0], "NULL");
    }
}

TEST_F(AvroReaderTest, ZstandardRequiresAFrameEvenForNullValues) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value","type":"null"}]})");
    write_raw_block(avro_schema, ::avro::ZSTD_CODEC, {});
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    size_t rows = 0;
    bool eof = false;
    EXPECT_FALSE(input->get_block(&block, &rows, &eof).ok());
    EXPECT_EQ(rows, 0);
}

TEST_F(AvroReaderTest, HiveAcceptsJavaFixedOffsetWriterZones) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"clock",
                "type":{"type":"long","logicalType":"timestamp-millis"}}]})");
    const std::vector<std::pair<std::string, std::string>> cases {
            {"GMT+08:00", "1970-01-01 08:00:00.000"},
            {"GMT-13:00", "1969-12-31 11:00:00.000"},
            {"UTC+15:00", "1970-01-01 15:00:00.000"},
            {"UT+18:00", "1970-01-01 18:00:00.000"},
            {"-18:00", "1969-12-31 06:00:00.000"},
            {"+08:00:30", "1970-01-01 08:00:30.000"},
            {"Z", "1970-01-01 00:00:00.000"},
            {"GMT+18:00:01", ""},
            {"+19:00", ""},
            {"UTC-18:01", ""},
            {"GMT+08:60", ""}};
    for (const auto& [zone, expected] : cases) {
        ::avro::Metadata metadata {{"writer.time.zone", {zone.begin(), zone.end()}},
                                   {"writer.proleptic", {'t', 'r', 'u', 'e'}}};
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                                ::avro::NULL_CODEC, metadata);
            ::avro::GenericDatum datum(avro_schema);
            writer.write(datum);
            writer.close();
        }
        auto input = reader(0, -1, false, false, std::nullopt, true);
        const auto status = initialize(input.get());
        if (expected.empty()) {
            EXPECT_FALSE(status.ok()) << zone;
            continue;
        }
        ASSERT_TRUE(status.ok()) << zone << ": " << status;
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        EXPECT_EQ(read_all(input.get(), block),
                  (std::vector<std::vector<std::string>> {{expected}}));
    }
}

TEST_F(AvroReaderTest, OldHiveTimestampsRejectAmbiguousHistoricalTimezoneRules) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"clock",
                "type":{"type":"long","logicalType":"timestamp-millis"}}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        ::avro::GenericDatum datum(avro_schema);
        datum.value<::avro::GenericRecord>().fieldAt(0).value<int64_t>() = -5364644400000LL;
        writer.write(datum);
        writer.close();
    }
    TQueryGlobals globals;
    globals.__set_time_zone("America/New_York");
    RuntimeState historical_state {TQueryOptions(), globals};
    auto input = reader(0, -1, false, false, std::nullopt, true);
    ASSERT_TRUE(input->init(&historical_state).ok());
    ASSERT_TRUE(input->get_schema(&schema).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    size_t rows = 0;
    bool eof = false;
    const auto status = input->get_block(&block, &rows, &eof);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("1900"), std::string::npos) << status;
    EXPECT_EQ(rows, 0);
}

TEST_F(AvroReaderTest, LogicalUuidsAndWideFixedDecimals) {
    const auto avro_schema =
            ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r","fields":[
      {"name":"text","type":{"type":"string","logicalType":"uuid"}},
      {"name":"binary","type":{"type":"fixed","name":"u","size":16,"logicalType":"uuid"}},
      {"name":"amount","type":{"type":"fixed","name":"d","size":40,"logicalType":"decimal","precision":12,"scale":2}}
    ]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        ::avro::GenericDatum datum(avro_schema);
        auto& record = datum.value<::avro::GenericRecord>();
        record.fieldAt(0).value<std::string>() = "00112233-4455-6677-8899-aabbccddeeff";
        record.fieldAt(1).value<::avro::GenericFixed>().value() = {
                0,    0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
                0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff};
        auto& decimal = record.fieldAt(2).value<::avro::GenericFixed>().value();
        decimal.assign(40, 255);
        decimal[38] = 0xcf;
        decimal[39] = 0xc7;
        writer.write(datum);
        writer.close();
    }
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0, 1, 2}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    const auto rows = read_all(input.get(), block);
    ASSERT_EQ(rows.size(), 1);
    EXPECT_EQ(rows[0],
              (std::vector<std::string> {"00112233-4455-6677-8899-aabbccddeeff",
                                         "00112233-4455-6677-8899-aabbccddeeff", "-123.45"}));
}

TEST_F(AvroReaderTest, PaimonNullableRecordRootKeepsWriterBranchAndFieldOrdinals) {
    const std::string record = R"({"type":"record","name":"event","fields":[
        {"name":"ignored","type":"int"},{"name":"payload","type":["null","int"]},
        {"name":"revision","type":"long"}]})";
    for (bool null_first : {true, false}) {
        path = (temp.path() / (null_first ? "null_first.avro" : "null_last.avro")).string();
        const auto json = null_first ? R"(["null",)" + record + "]" : "[" + record + R"(,"null"])";
        const uint8_t branch = null_first ? 2 : 0;
        // Each row starts with its union tag. Project a field beyond both union ordinals.
        write_header_json(json, std::vector<uint8_t> {branch, 2, 2, 42, 8, branch, 4, 0, 10}, 2);
        auto input = dialect_reader(SchemaInterpretation::PAIMON);
        const auto status = initialize(input.get());
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(schema.size(), 3);
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({2, 1}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        EXPECT_EQ(read_all(input.get(), block),
                  (std::vector<std::vector<std::string>> {{"4", "21"}, {"5", "NULL"}}));
        ASSERT_TRUE(input->close().ok());
        auto plain = reader();
        EXPECT_FALSE(initialize(plain.get()).ok());
    }
}

TEST_F(AvroReaderTest, PaimonRowPositionsSkipUnrequestedNullableRootFields) {
    const std::string record = R"({"type":"record","name":"event","fields":[
        {"name":"ignored","type":{"type":"array","items":"null"}}]})";
    for (bool null_first : {true, false}) {
        path = (temp.path() / (null_first ? "null_first.avro" : "null_last.avro")).string();
        const auto json = null_first ? R"(["null",)" + record + "]" : "[" + record + R"(,"null"])";
        const uint8_t branch = null_first ? 2 : 0;
        // A block of 2^20 nulls costs four count bytes but exceeds the budget if materialized.
        write_header_json(json, std::vector<uint8_t> {branch, 0x80, 0x80, 0x80, 1, 0, branch, 0},
                          2);
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                        "avro_paimon_positions", 8 * 1024 * 1024);
        SCOPED_ATTACH_TASK(tracker);
        auto input = dialect_reader(SchemaInterpretation::PAIMON);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({ROW_POSITION_COLUMN_ID}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        EXPECT_EQ(read_all(input.get(), block),
                  (std::vector<std::vector<std::string>> {{"0"}, {"1"}}));
        EXPECT_TRUE(input->close().ok());
    }
}

TEST_F(AvroReaderTest, PaimonRejectsNullRootDatum) {
    write_header_json(
            R"(["null",{"type":"record","name":"event","fields":[{"name":"k","type":"int"}]}])",
            std::vector<uint8_t> {0});
    auto input = dialect_reader(SchemaInterpretation::PAIMON);
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    size_t rows = 0;
    bool eof = false;
    const auto status = input->get_block(&block, &rows, &eof);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("null root"), std::string::npos);
}

TEST_F(AvroReaderTest, PaimonLogicalTypesAreScopedToTheTableReader) {
    state.set_timezone("Asia/Shanghai");
    const std::string json = R"({"type":"record","name":"r","fields":[
        {"name":"civil","type":{"type":"long","logicalType":"timestamp-micros"}},
        {"name":"instant","type":{"type":"long","logicalType":"local-timestamp-millis"}},
        {"name":"m","type":{"type":"array","logicalType":"map","items":{"type":"record",
         "name":"pair","fields":[{"name":"key","type":["null","int"]},
         {"name":"value","type":["null","string"]}]}}}]})";
    // Two epoch zeros and one map entry with the non-null key 7 and a null value.
    write_header_json(json, std::vector<uint8_t> {0, 0, 2, 2, 14, 0, 0});
    auto input = dialect_reader(SchemaInterpretation::PAIMON);
    auto status = initialize(input.get());
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(schema.size(), 3);
    EXPECT_EQ(schema[0].timestamp_is_adjusted_to_utc, std::optional<bool>(false));
    EXPECT_EQ(schema[1].timestamp_is_adjusted_to_utc, std::optional<bool>(true));
    EXPECT_EQ(remove_nullable(schema[2].type)->get_primitive_type(), TYPE_MAP);
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0, 1, 2}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    EXPECT_EQ(read_all(input.get(), block),
              (std::vector<std::vector<std::string>> {
                      {"1970-01-01 00:00:00.000000", "1970-01-01 08:00:00.000", "{7:null}"}}));
    ASSERT_TRUE(input->close().ok());
    auto plain = reader();
    ASSERT_TRUE(initialize(plain.get()).ok());
    ASSERT_EQ(schema.size(), 3);
    EXPECT_EQ(schema[0].timestamp_is_adjusted_to_utc, std::optional<bool>(true));
    EXPECT_EQ(schema[1].timestamp_is_adjusted_to_utc, std::optional<bool>(false));
    EXPECT_EQ(remove_nullable(schema[2].type)->get_primitive_type(), TYPE_ARRAY);
}

TEST_F(AvroReaderTest, Bzip2AndXzBlocksRequireCompleteFrames) {
    // Independent BZip2 and XZ (preset 7) encoders compressed the zigzag encoding of INT 42.
    const std::vector<std::pair<std::string, std::vector<uint8_t>>> frames {
            {"bzip2",
             {66, 90, 104, 57, 49, 65, 89, 38,  83,  89, 218, 100, 157, 144, 0,  0,   0,   2, 0,
              4,  0,  32,  0,  33, 24, 70, 130, 238, 72, 167, 10,  18,  27,  76, 147, 178, 0}},
            {"xz", {253, 55,  122, 88,  90,  0,   0,   4,   230, 214, 180, 70, 2,  0,  33,
                    1,   24,  0,   0,   0,   71,  88,  58,  67,  1,   0,   0,  84, 0,  0,
                    0,   0,   130, 128, 24,  33,  5,   232, 80,  125, 0,   1,  25, 1,  165,
                    44,  129, 204, 31,  182, 243, 125, 1,   0,   0,   0,   0,  4,  89, 90}}};
    for (const auto& [codec, bytes] : frames) {
        SCOPED_TRACE(codec);
        for (int delta : {0, -1, 1}) {
            SCOPED_TRACE(delta);
            ASSERT_NO_FATAL_FAILURE(check_compressed_frame(codec, bytes, delta));
        }
    }
}

TEST_F(AvroReaderTest, IcebergLogicalMapPreservesNonStringKeysAndNullValues) {
    // Register logicalType=map through the production reader before compiling the writer schema.
    write_ids(::avro::NULL_CODEC);
    auto registration = reader(0, -1, false, false, std::nullopt, false, true);
    ASSERT_TRUE(initialize(registration.get()).ok());
    ASSERT_TRUE(registration->close().ok());
    const auto avro_schema =
            ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r","fields":[
      {"name":"entries","field-id":1,"type":{"type":"array","logicalType":"map","items":{
        "type":"record","name":"entry","fields":[{"name":"key","type":"long","field-id":2},
          {"name":"value","type":["null","string"],"field-id":3}]}}}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        ::avro::GenericDatum datum(avro_schema);
        auto& entries = datum.value<::avro::GenericRecord>()
                                .fieldAt(0)
                                .value<::avro::GenericArray>()
                                .value();
        ::avro::GenericDatum entry(avro_schema.root()->leafAt(0)->leafAt(0));
        auto& record = entry.value<::avro::GenericRecord>();
        record.fieldAt(0).value<int64_t>() = 42;
        record.fieldAt(1).selectBranch(1);
        record.fieldAt(1).value<std::string>() = "value";
        entries.push_back(entry);
        record.fieldAt(0).value<int64_t>() = 7;
        record.fieldAt(1).selectBranch(0);
        entries.push_back(entry);
        writer.write(datum);
        writer.close();
    }
    auto input = reader(0, -1, false, false, std::nullopt, false, true);
    ASSERT_TRUE(initialize(input.get()).ok());
    EXPECT_EQ(schema[0].children[0].get_identifier_field_id(), 2);
    EXPECT_EQ(schema[0].children[1].get_identifier_field_id(), 3);
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_MAP);
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    EXPECT_EQ(read_all(input.get(), block),
              (std::vector<std::vector<std::string>> {{"{42:\"value\", 7:null}"}}));
}

TEST_F(AvroReaderTest, RejectsNegativeBlockCountsAndLengths) {
    write_ids(::avro::NULL_CODEC);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    ASSERT_TRUE(input->close().ok());
    ::avro::DataFileReaderBase header(path.c_str());
    const auto offset = header.previousSync();
    header.close();
    std::ifstream file(path, std::ios::binary);
    const std::string data((std::istreambuf_iterator<char>(file)), {});
    file.close();
    // Both first-block headers are one-byte varints; zig-zag 1 represents -1.
    for (int byte = 0; byte < 2; ++byte) {
        auto corrupt = data;
        corrupt[offset + byte] = 1;
        {
            std::ofstream out(path, std::ios::binary);
            out.write(corrupt.data(), corrupt.size());
        }
        input = reader();
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        const auto status = input->open(request);
        EXPECT_FALSE(status.ok()) << status;
        EXPECT_TRUE(input->close().ok());
    }
}

TEST_F(AvroReaderTest, NamedTypesAreReusableWithoutBeingRecursive) {
    const auto avro_schema =
            ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"row","fields":[
      {"name":"a","type":{"type":"fixed","name":"id","size":4}},
      {"name":"b","type":"id"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        ::avro::GenericDatum datum(avro_schema);
        datum.value<::avro::GenericRecord>().fieldAt(0).value<::avro::GenericFixed>().value() = {
                'a', 'b', 'c', 'd'};
        datum.value<::avro::GenericRecord>().fieldAt(1).value<::avro::GenericFixed>().value() = {
                'e', 'f', 'g', 'h'};
        writer.write(datum);
        writer.close();
    }
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({1, 0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    const auto rows = read_all(input.get(), block);
    ASSERT_EQ(rows.size(), 1);
    EXPECT_EQ(rows[0], (std::vector<std::string> {"efgh", "abcd"}));
}

TEST_F(AvroReaderTest, RejectsUnsupportedSchemasWithoutConstructingRecursiveValues) {
    for (const char* json :
         {R"({"type":"record","name":"r","fields":[{"name":"v","type":["int","string"]}]})",
          R"({"type":"record","name":"r","fields":[{"name":"v","type":["null","r"]}]})"}) {
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(
                    path.c_str(), ::avro::compileJsonSchemaFromString(json));
            writer.close();
        }
        auto input = reader();
        const auto status = initialize(input.get());
        EXPECT_FALSE(status.ok());
        EXPECT_NE(status.to_string().find("unsupported"), std::string::npos) << status;
    }
}

TEST_F(AvroReaderTest, ZstandardFramesMayOmitTheContentSize) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(ID_SCHEMA);
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                            ::avro::ZSTD_CODEC);
        writer.close();
    }
    ::avro::DataFileReaderBase header(path.c_str());
    const auto header_size = header.previousSync();
    header.close();
    std::ifstream input_file(path, std::ios::binary);
    const std::string original((std::istreambuf_iterator<char>(input_file)), {});
    input_file.close();
    const char datum = 14;
    std::vector<char> compressed(ZSTD_compressBound(1));
    std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> context(ZSTD_createCCtx(), &ZSTD_freeCCtx);
    ASSERT_FALSE(ZSTD_isError(ZSTD_CCtx_setParameter(context.get(), ZSTD_c_contentSizeFlag, 0)));
    const auto length =
            ZSTD_compress2(context.get(), compressed.data(), compressed.size(), &datum, 1);
    ASSERT_FALSE(ZSTD_isError(length));
    ASSERT_EQ(ZSTD_getFrameContentSize(compressed.data(), length), ZSTD_CONTENTSIZE_UNKNOWN);
    ASSERT_LT(length, 64);
    {
        std::ofstream out(path, std::ios::binary);
        out.write(original.data(), header_size);
        out.put(2);
        out.put(static_cast<char>(length * 2));
        out.write(compressed.data(), length);
        out.write(original.data() + header_size - 16, 16);
    }
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    const auto status = input->open(request);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(read_all(input.get(), block), (std::vector<std::vector<std::string>> {{"7"}}));
}

TEST_F(AvroReaderTest, HugeMetadataMapCountsFailBeforeAllocatingNodes) {
    {
        std::ofstream out(path, std::ios::binary);
        const std::string header("Obj\1\x80\x80\x80\x80\x08", 9);
        out.write(header.data(), header.size());
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_metadata_limit", 8 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    auto input = reader();
    const auto status = initialize(input.get());
    EXPECT_EQ(status.code(), ErrorCode::QUERY_MEMORY_EXCEEDED) << status;
    EXPECT_TRUE(input->close().ok());
}

TEST_F(AvroReaderTest, HugeArrayCountsFailTheBudgetBeforeAllocatingElements) {
    const auto avro_schema =
            ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r","fields":[
      {"name":"items","type":{"type":"array","items":"long"}}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        writer.close();
    }
    std::ifstream header(path, std::ios::binary);
    const std::string data((std::istreambuf_iterator<char>(header)), {});
    header.close();
    // OCF framing is valid; the tiny payload advertises 2^30 array elements without storing them.
    const std::string payload("\x80\x80\x80\x80\x08\0", 6);
    {
        std::ofstream out(path, std::ios::binary | std::ios::app);
        out.put(2);
        out.put(12);
        out.write(payload.data(), payload.size());
        out.write(data.data() + data.size() - 16, 16);
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_huge_array", 8 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    size_t rows = 0;
    bool eof = false;
    const auto status = input->get_block(&block, &rows, &eof);
    EXPECT_EQ(status.code(), ErrorCode::QUERY_MEMORY_EXCEEDED) << status;
    EXPECT_TRUE(input->close().ok());
}

TEST_F(AvroReaderTest, ManyCollectionContinuationBlocksFitASmallMemoryBudget) {
    for (bool map : {false, true}) {
        for (bool negative : {false, true}) {
            SCOPED_TRACE(testing::Message() << "map=" << map << " negative=" << negative);
            const auto avro_schema = ::avro::compileJsonSchemaFromString(
                    map ? R"({"type":"record","name":"r","fields":[{"name":"value","type":{"type":"map","values":"int"}}]})"
                        : R"({"type":"record","name":"r","fields":[{"name":"value","type":{"type":"array","items":"int"}}]})");
            std::vector<uint8_t> payload;
            auto append_long = [](std::vector<uint8_t>& output, uint64_t value) {
                value *= 2;
                while (value >= 128) {
                    output.push_back((value & 127) | 128);
                    value >>= 7;
                }
                output.push_back(value);
            };
            std::vector<std::string> expected;
            for (size_t count : {size_t(2048), size_t(4096), size_t(1)}) {
                std::string value = map ? "{" : "[";
                for (size_t i = 0; i < count; ++i) {
                    std::vector<uint8_t> entry;
                    const auto key = "k" + std::to_string(i);
                    if (map) {
                        append_long(entry, key.size());
                        entry.insert(entry.end(), key.begin(), key.end());
                    }
                    append_long(entry, i % 32);
                    // A negative one-item block also carries its encoded byte length.
                    payload.push_back(negative ? 1 : 2);
                    if (negative) {
                        append_long(payload, entry.size());
                    }
                    payload.insert(payload.end(), entry.begin(), entry.end());
                    value += (i == 0 ? "" : ", ");
                    if (map) {
                        value += "\"" + key + "\":";
                    }
                    value += std::to_string(i % 32);
                }
                payload.push_back(0);
                expected.push_back(value + (map ? "}" : "]"));
            }
            write_raw_block(avro_schema, ::avro::NULL_CODEC, payload, expected.size());
            auto tracker = MemTrackerLimiter::create_shared(
                    MemTrackerLimiter::Type::QUERY, "avro_continuation_blocks", 8 * 1024 * 1024);
            SCOPED_ATTACH_TASK(tracker);
            thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
            const auto baseline = tracker->consumption();
            auto input = reader();
            ASSERT_TRUE(initialize(input.get()).ok());
            auto request = std::make_shared<FileScanRequest>();
            auto block = block_for({0}, request.get());
            ASSERT_TRUE(input->open(request).ok());
            input->set_batch_size(1);
            for (const auto& value : expected) {
                block.clear_column_data();
                size_t rows = 0;
                bool eof = false;
                const auto status = input->get_block(&block, &rows, &eof);
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_EQ(rows, 1);
                const auto& field = block.get_by_position(0);
                EXPECT_EQ(field.type->to_string(*field.column, 0), value);
            }
            block = Block();
            EXPECT_TRUE(input->close().ok());
            input.reset();
            thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
            EXPECT_EQ(tracker->consumption(), baseline);
        }
    }
}

TEST_F(AvroReaderTest, UnprojectedZeroWidthRecordArraysSkipManyContinuationBlocks) {
    std::string fields;
    for (size_t i = 0; i < 128; ++i) {
        fields += (i == 0 ? "" : ",");
        fields += "{\"name\":\"n" + std::to_string(i) + "\",\"type\":\"null\"}";
    }
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"ignored\",\"type\":{"
            "\"type\":\"array\",\"items\":{\"type\":\"record\",\"name\":\"item\",\"fields\":[" +
            fields + "]}}},{\"name\":\"id\",\"type\":\"long\"}]}");
    std::vector<uint8_t> payload;
    for (int64_t id : {7, 11}) {
        // Each positive one-item block occupies only its count byte: all 128 fields are null.
        // Skipping the array must leave the following scalar and the next row aligned.
        payload.insert(payload.end(), 1'000'000, 2);
        payload.push_back(0);
        payload.push_back(static_cast<uint8_t>(id * 2));
    }
    // Empty arrays and byte-sized negative blocks need no item-schema walk.
    payload.insert(payload.end(), {0, 26});
    for (size_t i = 0; i < 1'000'000; ++i) {
        payload.insert(payload.end(), {1, 0});
    }
    payload.insert(payload.end(), {0, 34});
    write_raw_block(avro_schema, ::avro::NULL_CODEC, payload, 4);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({1, ROW_POSITION_COLUMN_ID}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    input->set_batch_size(1);
    const std::vector<std::vector<std::string>> expected {
            {"7", "0"}, {"11", "1"}, {"13", "2"}, {"17", "3"}};
    EXPECT_EQ(read_all(input.get(), block), expected);
    EXPECT_TRUE(input->close().ok());
}

TEST_F(AvroReaderTest, CollectionGrowthFailureReleasesReservationsOnClose) {
    constexpr size_t count = 4096;
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value","type":{"type":"array","items":"int"}}]})");
    std::vector<uint8_t> payload;
    for (size_t size : {count, count + 1}) {
        for (size_t i = 0; i < size; ++i) {
            payload.insert(payload.end(), {2, 0});
        }
        payload.push_back(0);
    }
    write_raw_block(avro_schema, ::avro::NULL_CODEC, payload, 2);
    auto tracker = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::QUERY, "avro_collection_growth_failure", 8 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const auto baseline = tracker->consumption();
    const auto reserved_baseline = tracker->reserved_consumption();
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    input->set_batch_size(1);
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(input->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 1);
    block.clear_column_data();
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    // The second row fits the retained capacity until its last item. Admit the overlap lease,
    // then fail the capacity delta to verify lease unwinding and retained-admission cleanup.
    tracker->set_limit(tracker->consumption() + 2 * count * sizeof(::avro::GenericDatum) - 1);
    const auto status = input->get_block(&block, &rows, &eof);
    EXPECT_EQ(status.code(), ErrorCode::QUERY_MEMORY_EXCEEDED) << status;
    EXPECT_EQ(rows, 0);
    block = Block();
    EXPECT_TRUE(input->close().ok());
    EXPECT_TRUE(input->close().ok());
    input.reset();
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->reserved_consumption(), reserved_baseline);
    EXPECT_EQ(tracker->consumption(), baseline);
}

TEST_F(AvroReaderTest, CompressedCountAdmitsOnlyLiveBufferCapacityAndReleasesOnClose) {
    constexpr size_t length = 3 * 1024 * 1024;
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value","type":"string"}]})");
    for (auto codec : {::avro::DEFLATE_CODEC, ::avro::ZSTD_CODEC}) {
        if (codec == ::avro::DEFLATE_CODEC) {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                                codec);
            ::avro::GenericDatum datum(avro_schema);
            datum.value<::avro::GenericRecord>().fieldAt(0).value<std::string>().assign(length,
                                                                                        'x');
            writer.write(datum);
            writer.close();
        } else {
            std::vector<uint8_t> payload;
            uint64_t encoded = length * 2;
            while (encoded >= 128) {
                payload.push_back((encoded & 127) | 128);
                encoded >>= 7;
            }
            payload.push_back(encoded);
            payload.insert(payload.end(), length, 'x');
            std::vector<uint8_t> compressed(ZSTD_compressBound(payload.size()));
            std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> context(ZSTD_createCCtx(),
                                                                         &ZSTD_freeCCtx);
            ASSERT_NE(context, nullptr);
            // Bound the frame window so the 8 MiB test measures output-buffer admission,
            // rather than legitimately exhausting the budget on a large codec workspace.
            ASSERT_FALSE(ZSTD_isError(ZSTD_CCtx_setParameter(context.get(), ZSTD_c_windowLog, 16)));
            const auto size = ZSTD_compress2(context.get(), compressed.data(), compressed.size(),
                                             payload.data(), payload.size());
            ASSERT_FALSE(ZSTD_isError(size));
            compressed.resize(size);
            write_raw_block(avro_schema, codec, compressed);
        }
        for (int64_t budget : {8 * 1024 * 1024, 5 * 1024 * 1024}) {
            SCOPED_TRACE(testing::Message() << "codec=" << codec << " budget=" << budget);
            auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                            "avro_compressed_count", budget);
            SCOPED_ATTACH_TASK(tracker);
            thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
            const auto baseline = tracker->consumption();
            {
                RuntimeProfile scan_profile("avro_compressed_count");
                TFileScanRangeParams params;
                params.__set_file_type(TFileType::FILE_LOCAL);
                params.__set_format_type(TFileFormatType::FORMAT_AVRO);
                ColumnDefinition carrier;
                carrier.name = "__dummy_col";
                carrier.identifier = Field::create_field<TYPE_STRING>(carrier.name);
                carrier.type = make_nullable(std::make_shared<DataTypeString>());
                NativeTableReader table;
                ASSERT_TRUE(table.init({.projected_columns = {carrier},
                                        .conjuncts = {},
                                        .format = FileFormat::AVRO,
                                        .scan_params = &params,
                                        .io_ctx = std::make_shared<io::IOContext>(),
                                        .runtime_state = &state,
                                        .scanner_profile = &scan_profile,
                                        .push_down_agg_type = TPushAggOp::COUNT,
                                        .push_down_count_columns = std::vector<GlobalIndex> {}})
                                    .ok());
                SplitReadOptions split;
                split.current_range.__set_path(path);
                split.current_range.__set_start_offset(0);
                split.current_range.__set_size(std::filesystem::file_size(path));
                split.current_range.__set_file_size(std::filesystem::file_size(path));
                split.current_split_format = FileFormat::AVRO;
                ASSERT_TRUE(table.prepare_split(split).ok());
                Block block {{carrier.type->create_column(), carrier.type, carrier.name}};
                bool eof = false;
                const auto status = table.get_block(&block, &eof);
                if (budget == 8 * 1024 * 1024) {
                    ASSERT_TRUE(status.ok()) << status;
                    EXPECT_EQ(block.rows(), 1);
                } else {
                    EXPECT_EQ(status.code(), ErrorCode::QUERY_MEMORY_EXCEEDED) << status;
                    EXPECT_EQ(block.rows(), 0);
                }
                EXPECT_TRUE(table.close().ok());
            }
            thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
            EXPECT_EQ(tracker->consumption(), baseline);
        }
    }
}

TEST_F(AvroReaderTest, FixedAndCompressedBlocksReserveBeforeMaterializing) {
    for (bool compressed : {false, true}) {
        const auto avro_schema = ::avro::compileJsonSchemaFromString(
                compressed
                        ? R"({"type":"record","name":"r","fields":[{"name":"value","type":"string"}]})"
                        : R"({"type":"record","name":"r","fields":[{"name":"value","type":{"type":"fixed","name":"large","size":134217728}}]})");
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(
                    path.c_str(), avro_schema, 32,
                    compressed ? ::avro::ZSTD_CODEC : ::avro::NULL_CODEC);
            if (compressed) {
                ::avro::GenericDatum datum(avro_schema);
                datum.value<::avro::GenericRecord>().fieldAt(0).value<std::string>().assign(
                        16 * 1024 * 1024, 'x');
                writer.write(datum);
            }
            writer.close();
        }
        if (!compressed) {
            std::ifstream header(path, std::ios::binary);
            const std::string bytes((std::istreambuf_iterator<char>(header)), {});
            header.close();
            std::ofstream out(path, std::ios::binary | std::ios::app);
            out.put(2);
            out.put(2);
            out.put(0);
            out.write(bytes.data() + bytes.size() - 16, 16);
        }
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                        "avro_scratch_limit", 8 * 1024 * 1024);
        SCOPED_ATTACH_TASK(tracker);
        auto input = reader();
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({0}, request.get());
        auto status = input->open(request);
        size_t rows = 0;
        bool eof = false;
        // Container initialization leaves compressed blocks untouched until the first read.
        if (status.ok()) {
            status = input->get_block(&block, &rows, &eof);
        }
        EXPECT_EQ(status.code(), ErrorCode::QUERY_MEMORY_EXCEEDED) << status;
        EXPECT_EQ(rows, 0);
        EXPECT_TRUE(input->close().ok());
    }
}

TEST_F(AvroReaderTest, RangesNeverDecompressUnownedLargeBlocks) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                            ::avro::ZSTD_CODEC);
        ::avro::GenericDatum datum(avro_schema);
        auto& value = datum.value<::avro::GenericRecord>().fieldAt(0).value<std::string>();
        value = "x";
        writer.write(datum);
        writer.flush();
        value.assign(16 * 1024 * 1024, 'y');
        writer.write(datum);
        writer.flush();
        value = "z";
        writer.write(datum);
        writer.close();
    }
    int64_t second = 0, third = 0;
    {
        ::avro::DataFileReaderBase oracle(path.c_str());
        oracle.init();
        ::avro::GenericDatum datum(avro_schema);
        ::avro::GenericReader::read(oracle.decoder(), datum);
        oracle.decr();
        ASSERT_TRUE(oracle.hasMore());
        second = oracle.previousSync();
        ::avro::GenericReader::read(oracle.decoder(), datum);
        oracle.decr();
        ASSERT_TRUE(oracle.hasMore());
        third = oracle.previousSync();
        oracle.close();
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_range_scratch", 8 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    for (bool prefix : {true, false}) {
        auto input = prefix ? reader(0, second) : reader(third, -1);
        ASSERT_TRUE(initialize(input.get()).ok());
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({ROW_POSITION_COLUMN_ID, 0}, request.get());
        const auto status = input->open(request);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(
                read_all(input.get(), block),
                (std::vector<std::vector<std::string>> {{prefix ? "0" : "2", prefix ? "x" : "z"}}));
        EXPECT_TRUE(input->close().ok());
    }
}

TEST_F(AvroReaderTest, RetainedScratchRemainsChargedBetweenBatchesAndIsReleasedOnClose) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value","type":"string"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                            ::avro::SNAPPY_CODEC);
        ::avro::GenericDatum datum(avro_schema);
        datum.value<::avro::GenericRecord>().fieldAt(0).value<std::string>().assign(128 * 1024,
                                                                                    'x');
        writer.write(datum);
        writer.write(datum);
        writer.close();
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_retained_scratch", 8 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const auto baseline = tracker->consumption();
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    input->set_batch_size(1);
    for (int batch = 0; batch < 2; ++batch) {
        block.clear_column_data();
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(input->get_block(&block, &rows, &eof).ok());
        EXPECT_EQ(rows, 1);
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
        EXPECT_GT(tracker->consumption(), baseline + 256 * 1024);
    }
    block = Block();
    EXPECT_TRUE(input->close().ok());
    input.reset();
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    EXPECT_EQ(tracker->consumption(), baseline);
}

TEST_F(AvroReaderTest, NestedNullableArraysHaveLinearAccountingAndChargeUnionStorage) {
    constexpr size_t count = 4096;
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"value","type":{"type":"array","items":["null",{"type":"array","items":"long"}]}}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema);
        ::avro::GenericDatum datum(avro_schema);
        auto& values = datum.value<::avro::GenericRecord>()
                               .fieldAt(0)
                               .value<::avro::GenericArray>()
                               .value();
        const auto element = avro_schema.root()->leafAt(0)->leafAt(0);
        for (size_t i = 0; i < count; ++i) {
            ::avro::GenericDatum value(element);
            value.selectBranch(1);
            values.push_back(std::move(value));
        }
        writer.write(datum);
        writer.write(datum);
        writer.close();
    }
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "avro_nested_arrays", 16 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    input->set_batch_size(1);
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    const auto before = tracker->consumption();
    for (size_t i = 0; i < 2; ++i) {
        size_t rows = 0;
        bool eof = false;
        ASSERT_TRUE(input->get_block(&block, &rows, &eof).ok());
        EXPECT_EQ(rows, 1);
        EXPECT_EQ(block.get_by_position(0).column->size(), 1);
        block.clear_column_data();
    }
    block = Block();
    thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    // Each decoded element owns its union and array containers in addition to its vector slot.
    const auto minimum = count * (sizeof(::avro::GenericDatum) + sizeof(::avro::GenericUnion) +
                                  sizeof(::avro::GenericArray));
    EXPECT_GE(tracker->consumption() - before, minimum);
    const auto* passes = profile.get_counter("AvroScratchAccountingPasses");
    ASSERT_NE(passes, nullptr);
    EXPECT_LE(passes->value(), 6);
    EXPECT_TRUE(input->close().ok());
}

TEST_F(AvroReaderTest, RejectsTruncatedHeadersAndBlocks) {
    write_ids(::avro::SNAPPY_CODEC);
    std::ifstream input_file(path, std::ios::binary);
    const std::string data((std::istreambuf_iterator<char>(input_file)), {});
    for (const size_t size : {size_t(0), size_t(3), size_t(16), data.size() - 1}) {
        {
            std::ofstream out(path, std::ios::binary);
            out.write(data.data(), size);
        }
        auto input = reader();
        auto status = initialize(input.get());
        if (status.ok()) {
            auto request = std::make_shared<FileScanRequest>();
            auto block = block_for({0}, request.get());
            status = input->open(request);
            bool eof = false;
            while (status.ok() && !eof) {
                block.clear_column_data();
                size_t rows = 0;
                status = input->get_block(&block, &rows, &eof);
            }
        }
        EXPECT_FALSE(status.ok()) << size;
    }
}

TEST_F(AvroReaderTest, IcebergProducedInstantsKeepTheirTimezoneAndNanosRejection) {
    state.set_timezone("Asia/Shanghai");
    const std::string fixtures = "./be/test/format_v2/avro/test_data/iceberg_timestamps/iceberg_";
    for (const bool nanos : {false, true}) {
        std::filesystem::copy_file(
                fixtures + (nanos ? "instant_nanos.avro" : "instant_micros.avro"), path,
                std::filesystem::copy_options::overwrite_existing);
        for (const bool mapping : {false, true}) {
            auto input = reader(0, -1, mapping, false, std::nullopt, false, true);
            const auto status = initialize(input.get());
            ASSERT_TRUE(status.ok()) << status;
            if (nanos) {
                auto request = std::make_shared<FileScanRequest>();
                auto block = block_for({1}, request.get());
                const auto opened = input->open(request);
                EXPECT_FALSE(opened.ok());
                EXPECT_NE(opened.to_string().find("timestamp-nanos"), std::string::npos) << opened;
                continue;
            }
            EXPECT_EQ(schema[1].timestamp_is_adjusted_to_utc, std::optional<bool>(true));
            EXPECT_EQ(remove_nullable(schema[1].type)->get_primitive_type(),
                      mapping ? TYPE_TIMESTAMPTZ : TYPE_DATETIMEV2);
            auto request = std::make_shared<FileScanRequest>();
            auto block = block_for({1}, request.get());
            ASSERT_TRUE(input->open(request).ok());
            const auto rows = read_all(input.get(), block);
            ASSERT_EQ(rows.size(), 8);
            EXPECT_EQ(rows[0][0],
                      mapping ? "1970-01-01 00:00:00.000000+00:00" : "1970-01-01 08:00:00.000000");
            EXPECT_TRUE(input->close().ok());
        }
    }
}

TEST_F(AvroReaderTest, IcebergCivilTimestampsReachNamedRecordsArraysAndMaps) {
    write_header_json(R"({"type":"record","name":"root","fields":[
      {"name":"definition","type":{"type":"record","name":"clock_record","fields":[
        {"name":"civil","type":{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":false}},
        {"name":"instant","type":{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":true}}]}},
      {"name":"reference","type":["null","clock_record"]},
      {"name":"items","type":{"type":"array","items":{"type":"long","logicalType":"timestamp-nanos","adjust-to-utc":false}}},
      {"name":"values","type":{"type":"map","values":{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":false}}}]})");
    auto input = reader(0, -1, true, false, std::nullopt, false, true);
    const auto status = initialize(input.get());
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(schema.size(), 4);
    for (const auto index : {0, 1}) {
        ASSERT_EQ(schema[index].children.size(), 2);
        EXPECT_EQ(schema[index].children[0].timestamp_is_adjusted_to_utc,
                  std::optional<bool>(false));
        EXPECT_EQ(remove_nullable(schema[index].children[0].type)->get_primitive_type(),
                  TYPE_DATETIMEV2);
        EXPECT_EQ(schema[index].children[1].timestamp_is_adjusted_to_utc,
                  std::optional<bool>(true));
        EXPECT_EQ(remove_nullable(schema[index].children[1].type)->get_primitive_type(),
                  TYPE_TIMESTAMPTZ);
    }
    ASSERT_EQ(schema[2].children.size(), 1);
    EXPECT_EQ(remove_nullable(schema[2].children[0].type)->get_primitive_type(), TYPE_TIMESTAMP_NS);
    ASSERT_EQ(schema[3].children.size(), 2);
    EXPECT_EQ(schema[3].children[1].timestamp_is_adjusted_to_utc, std::optional<bool>(false));
    EXPECT_EQ(remove_nullable(schema[3].children[1].type)->get_primitive_type(), TYPE_DATETIMEV2);
}

TEST_F(AvroReaderTest, IcebergTimestampExtensionDefaultsToCivil) {
    state.set_timezone("Asia/Shanghai");
    for (const std::string property :
         {"", ",\"adjust-to-utc\":true", ",\"adjust-to-utc\":\"true\"",
          ",\"adjust-to-utc\":\"TrUe\"", ",\"adjust-to-utc\":\"false\"", ",\"adjust-to-utc\":null",
          ",\"adjust-to-utc\":0", ",\"adjust-to-utc\":false"}) {
        for (const std::string unit : {"millis", "micros", "nanos"}) {
            for (const bool mapping : {false, true}) {
                write_header_json(
                        "{\"type\":\"record\",\"name\":\"r\",\"fields\":[{\"name\":\"clock\","
                        "\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-" +
                                unit + "\"" + property + "}}]}",
                        std::vector<uint8_t> {0});
                auto input = reader(0, -1, mapping, false, std::nullopt, false, true);
                const auto status = initialize(input.get());
                // Iceberg's AvroSchemaUtil.isTimestamptz defaults missing/non-boolean values
                // to false and accepts Java Boolean.parseBoolean string compatibility.
                const bool instant = property == ",\"adjust-to-utc\":true" ||
                                     property == ",\"adjust-to-utc\":\"true\"" ||
                                     property == ",\"adjust-to-utc\":\"TrUe\"";
                ASSERT_TRUE(status.ok()) << status << property << unit;
                auto request = std::make_shared<FileScanRequest>();
                auto block = block_for({0}, request.get());
                if (unit == "nanos" && instant) {
                    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), INVALID_TYPE);
                    const auto opened = input->open(request);
                    EXPECT_FALSE(opened.ok());
                    EXPECT_NE(opened.to_string().find("timestamp-nanos"), std::string::npos);
                } else {
                    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(),
                              unit == "nanos"      ? TYPE_TIMESTAMP_NS
                              : instant && mapping ? TYPE_TIMESTAMPTZ
                                                   : TYPE_DATETIMEV2);
                    EXPECT_EQ(schema[0].timestamp_is_adjusted_to_utc, std::optional<bool>(instant));
                    ASSERT_TRUE(input->open(request).ok());
                    const auto rows = read_all(input.get(), block);
                    ASSERT_EQ(rows.size(), 1);
                    const std::string hour = instant && !mapping ? "08" : "00";
                    const auto scale = unit == "millis" ? 3 : unit == "micros" ? 6 : 9;
                    EXPECT_EQ(rows[0][0], "1970-01-01 " + hour + ":00:00." +
                                                  std::string(scale, '0') +
                                                  (instant && mapping ? "+00:00" : ""));
                }
                ASSERT_TRUE(input->close().ok());
            }
        }
    }
}

TEST_F(AvroReaderTest, OrdinaryAvroDoesNotAdoptIcebergsCivilTimestampConvention) {
    state.set_timezone("Asia/Shanghai");
    const std::string fixtures = "./be/test/format_v2/avro/test_data/iceberg_timestamps/iceberg_";
    std::filesystem::copy_file(fixtures + "civil_micros.avro", path,
                               std::filesystem::copy_options::overwrite_existing);
    for (const bool mapping : {false, true}) {
        auto input = reader(0, -1, mapping);
        ASSERT_TRUE(initialize(input.get()).ok());
        ASSERT_EQ(schema.size(), 3);
        EXPECT_EQ(schema[1].timestamp_is_adjusted_to_utc, std::optional<bool>(true));
        EXPECT_EQ(remove_nullable(schema[1].type)->get_primitive_type(),
                  mapping ? TYPE_TIMESTAMPTZ : TYPE_DATETIMEV2);
        auto request = std::make_shared<FileScanRequest>();
        auto block = block_for({1}, request.get());
        ASSERT_TRUE(input->open(request).ok());
        const auto rows = read_all(input.get(), block);
        ASSERT_EQ(rows.size(), 8);
        EXPECT_EQ(rows[0][0],
                  mapping ? "1970-01-01 00:00:00.000000+00:00" : "1970-01-01 08:00:00.000000");
        EXPECT_TRUE(input->close().ok());
    }
    std::filesystem::copy_file(fixtures + "civil_nanos.avro", path,
                               std::filesystem::copy_options::overwrite_existing);
    auto input = reader();
    const auto status = initialize(input.get());
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("timestamp-nanos"), std::string::npos) << status;
}

TEST_F(AvroReaderTest, HiveImplicitReaderDoesNotBindCaseOnlyWriterFields) {
    const std::string writer =
            R"({"type":"record","name":"r","fields":[{"name":"Foo","type":"int"}]})";
    write_header_json(writer, std::vector<uint8_t> {14});
    Block implicit;
    const auto status = scan_hive(std::make_shared<DataTypeInt32>(), "", false, &implicit, "foo");
    // Hive's implicit nullable foo has a NULL default; binding writer Foo would return 7.
    EXPECT_FALSE(status.ok()) << status;
    Block explicit_reader;
    ASSERT_TRUE(scan_hive(std::make_shared<DataTypeInt32>(), writer, false, &explicit_reader, "foo")
                        .ok());
    ASSERT_EQ(explicit_reader.rows(), 1);
    EXPECT_EQ(explicit_reader.get_by_position(0).type->to_string(
                      *explicit_reader.get_by_position(0).column, 0),
              "7");
}

TEST_F(AvroReaderTest, HiveImplicitNestedReaderDoesNotFoldAvroFieldNames) {
    const std::string writer = R"({"type":"record","name":"r","fields":[
      {"name":"payload","type":{"type":"record","name":"p","fields":[
        {"name":"Foo","type":"int"}]}}]})";
    write_header_json(writer, std::vector<uint8_t> {14});
    const auto type = std::make_shared<DataTypeStruct>(
            DataTypes {make_nullable(std::make_shared<DataTypeInt32>())}, Strings {"foo"});
    Block implicit;
    EXPECT_FALSE(scan_hive(type, "", false, &implicit, "payload").ok());
    Block explicit_reader;
    ASSERT_TRUE(scan_hive(type, writer, false, &explicit_reader, "payload").ok());
    ASSERT_EQ(explicit_reader.rows(), 1);
    const auto& root =
            assert_cast<const ColumnNullable&>(*explicit_reader.get_by_position(0).column);
    const auto& fields = assert_cast<const ColumnStruct&>(root.get_nested_column());
    EXPECT_EQ((*fields.get_column_ptr(0))[0].get<TYPE_INT>(), 7);
}

TEST_F(AvroReaderTest, HiveLiteralCoercionsUseResolvedNamesAfterHmsSchemaAlter) {
    for (const auto* logical : {"char", "varchar"}) {
        const auto writer = std::string(R"({"type":"record","name":"r","fields":[
          {"name":"Name","type":{"type":"string","logicalType":")") +
                            logical + R"(","maxLength":2}}]})";
        write_header_json(writer, std::vector<uint8_t> {8, 'a', 'b', 'c', 'd'});
        for (const bool hdfs : {false, true}) {
            SCOPED_TRACE(logical);
            Block block;
            // ALTER can leave HMS name STRING while the exact literal Name requires coercion.
            const auto status =
                    scan_hive(std::make_shared<DataTypeString>(), writer, hdfs, &block, "name");
            EXPECT_FALSE(status.ok()) << status;
            EXPECT_NE(status.to_string().find("coercion"), std::string::npos) << status;
        }
    }
}

TEST_F(AvroReaderTest, HiveLegacyTimestampMarkerDoesNotRejectAnIntegerFile) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"id","type":"int"}]})");
    ::avro::Metadata metadata {{"writer.zone.conversion.legacy", {'t', 'r', 'u', 'e'}}};
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                            ::avro::NULL_CODEC, metadata);
        ::avro::GenericDatum datum(avro_schema);
        datum.value<::avro::GenericRecord>().fieldAt(0).value<int32_t>() = 42;
        writer.write(datum);
        writer.close();
    }
    Block block;
    ASSERT_TRUE(scan_hive(std::make_shared<DataTypeInt32>(), "", false, &block, "id").ok());
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ(block.get_by_position(0).type->to_string(*block.get_by_position(0).column, 0), "42");
}

TEST_F(AvroReaderTest, HiveExplicitUtcAllowsPre1900ButRetainsCalendarAdmission) {
    properties->properties["hive.avro.timestamp.skip.conversion"] = "true";
    for (const int64_t millis : {-2240524800000LL, -12219379200000LL}) {
        ASSERT_NO_FATAL_FAILURE(check_hive_explicit_utc_timestamp(millis));
    }
}

TEST_F(AvroReaderTest, HiveLegacyConversionOnlyRejectsMaterializedNonNullTimestamps) {
    for (const bool null_timestamp : {false, true}) {
        write_hive_legacy_timestamp(null_timestamp);
        for (const int projection : {0, 1, 2}) {
            ASSERT_NO_FATAL_FAILURE(
                    check_hive_legacy_timestamp_projection(null_timestamp, projection));
        }
    }
}

TEST_F(AvroReaderTest, ReusedNamedRecordsRetainDistinctProjectedShapes) {
    const auto avro_schema = ::avro::compileJsonSchemaFromString(R"({"type":"record","name":"r",
      "fields":[{"name":"a","type":{"type":"record","name":"shared","fields":[
        {"name":"x","type":"int"},{"name":"y","type":"string"}]}},
        {"name":"b","type":"shared"}]})");
    for (const auto codec : {::avro::NULL_CODEC, ::avro::DEFLATE_CODEC}) {
        {
            ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), avro_schema, 32,
                                                                codec);
            ::avro::GenericDatum datum(avro_schema);
            auto& root = datum.value<::avro::GenericRecord>();
            for (size_t i = 0; i < 2; ++i) {
                auto& record = root.fieldAt(i).value<::avro::GenericRecord>();
                record.fieldAt(0).value<int32_t>() = i == 0 ? 11 : 22;
                record.fieldAt(1).value<std::string>() = i == 0 ? "discarded" : "retained";
            }
            writer.write(datum);
            writer.close();
        }
        const auto left = std::make_shared<DataTypeStruct>(
                DataTypes {make_nullable(std::make_shared<DataTypeInt32>())}, Strings {"x"});
        const auto right = std::make_shared<DataTypeStruct>(
                DataTypes {make_nullable(std::make_shared<DataTypeString>())}, Strings {"y"});
        Block block;
        const auto status = scan_projection(
                {projection_column("a", left), projection_column("b", right)}, &block);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(block.rows(), 1);
        EXPECT_EQ((*block.get_by_position(0).column)[0].get<TYPE_STRUCT>()[0].get<TYPE_INT>(), 11);
        EXPECT_EQ((*block.get_by_position(1).column)[0].get<TYPE_STRUCT>()[0].get<TYPE_STRING>(),
                  "retained");
    }
}

TEST_F(AvroReaderTest, NullableProjectedBranchesDoNotReserveUnusedFixedValues) {
    const auto json = std::string(R"({"type":"record","name":"r","fields":[{"name":"payload",
      "type":[{"type":"record","name":"p","fields":[{"name":"keep","type":"int"},
        {"name":"discard","type":{"type":"fixed","name":"big","size":)") +
                      std::to_string(3 * 1024 * 1024) + R"(}}]},"null"]}]})";
    std::vector<uint8_t> bytes(3 * 1024 * 1024 + 2, 'x');
    bytes[0] = 0;
    bytes[1] = 14;
    write_header_json(json, bytes);
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "projected_nullable_fixed", 4 * 1024 * 1024);
    SCOPED_ATTACH_TASK(tracker);
    const auto type = std::make_shared<DataTypeStruct>(
            DataTypes {make_nullable(std::make_shared<DataTypeInt32>())}, Strings {"keep"});
    Block block;
    const auto status = scan_projection({projection_column("payload", type)}, &block);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(block.rows(), 1);
    EXPECT_EQ((*block.get_by_position(0).column)[0].get<TYPE_STRUCT>()[0].get<TYPE_INT>(), 7);
}

TEST_F(AvroReaderTest, LogicalMapProjectionRetainsCompleteComplexKeys) {
    const std::string json = R"({"type":"record","name":"r","fields":[{"name":"entries",
      "type":{"type":"array","logicalType":"map","items":{"type":"record","name":"entry",
        "fields":[{"name":"key","type":{"type":"record","name":"k","fields":[
          {"name":"x","type":"int"},{"name":"y","type":"int"}]}},
        {"name":"value","type":{"type":"record","name":"v","fields":[
          {"name":"keep","type":"int"},{"name":"discard","type":"string"}]}}]}}}]})";
    write_header_json(json, std::vector<uint8_t> {4, 6, 8, 10, 8, 's', 'k', 'i', 'p', 12, 14, 16,
                                                  10, 'o', 't', 'h', 'e', 'r', 0});
    const auto integer = make_nullable(std::make_shared<DataTypeInt32>());
    const auto key = make_nullable(
            std::make_shared<DataTypeStruct>(DataTypes {integer, integer}, Strings {"x", "y"}));
    const auto value =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {integer}, Strings {"keep"}));
    Block block;
    const auto status = scan_projection(
            {projection_column("entries", std::make_shared<DataTypeMap>(key, value))}, &block,
            true);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(block.rows(), 1);
    const auto& map = assert_cast<const ColumnMap&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                    .get_nested_column());
    EXPECT_EQ(map.get_offsets()[0], 2);
    const auto& keys = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(map.get_keys()).get_nested_column());
    const auto& values = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(map.get_values()).get_nested_column());
    EXPECT_EQ(keys.tuple_size(), 2);
    EXPECT_EQ(values.tuple_size(), 1);
    EXPECT_EQ(keys.get_column(0)[0].get<TYPE_INT>(), 3);
    EXPECT_EQ(keys.get_column(1)[1].get<TYPE_INT>(), 7);
    EXPECT_EQ(values.get_column(0)[0].get<TYPE_INT>(), 5);
    EXPECT_EQ(values.get_column(0)[1].get<TYPE_INT>(), 8);
}

TEST_F(AvroReaderTest, ArrayAndMapValueProjectionSkipPayloadsAndRetainEmptyAndNullRows) {
    write_projection_collections();
    const auto value = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {make_nullable(std::make_shared<DataTypeInt32>())}, Strings {"keep"}));
    Block block;
    const auto status = scan_projection(
            {projection_column("items", std::make_shared<DataTypeArray>(value)),
             projection_column("values",
                               std::make_shared<DataTypeMap>(
                                       make_nullable(std::make_shared<DataTypeString>()), value))},
            &block);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(block.rows(), 3);
    const auto items = (*block.get_by_position(0).column)[0].get<TYPE_ARRAY>();
    ASSERT_EQ(items.size(), 2);
    EXPECT_EQ(items[0].get<TYPE_STRUCT>()[0].get<TYPE_INT>(), 10);
    EXPECT_EQ(items[1].get<TYPE_STRUCT>()[0].get<TYPE_INT>(), 11);
    EXPECT_TRUE((*block.get_by_position(0).column)[1].get<TYPE_ARRAY>().empty());
    EXPECT_TRUE(block.get_by_position(0).column->is_null_at(2));
    EXPECT_TRUE(block.get_by_position(1).column->is_null_at(2));
    const auto& map = assert_cast<const ColumnMap&>(
            assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                    .get_nested_column());
    EXPECT_EQ(map.get_offsets()[0], 2);
    EXPECT_EQ(map.get_offsets()[1], 2);
    const auto& values = assert_cast<const ColumnStruct&>(
            assert_cast<const ColumnNullable&>(map.get_values()).get_nested_column());
    EXPECT_EQ(values.get_column(0)[0].get<TYPE_INT>(), 20);
    EXPECT_EQ(values.get_column(0)[1].get<TYPE_INT>(), 21);
}

TEST_F(AvroReaderTest, HiveExplicitReaderResolvesFieldsAcrossRecordNames) {
    write_header_json(R"({"type":"record","name":"before","fields":[{"name":"id","type":"int"}]})",
                      std::vector<uint8_t> {14});
    const std::string literal =
            R"({"type":"record","name":"after","fields":[{"name":"id","type":["null","int"],"default":null}]})";
    Block output;
    const auto status = scan_hive(std::make_shared<DataTypeInt32>(), literal, false, &output, "id");
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    EXPECT_EQ((*output.get_by_position(0).column)[0].get<TYPE_INT>(), 7);
}

TEST_F(AvroReaderTest, OrdinaryLogicalMapStaysArrayAfterAnIcebergRead) {
    ASSERT_NO_FATAL_FAILURE(register_iceberg_logical_types());
    // Keep the unknown annotation in the OCF header even when the SDK registry changes.
    write_header_json(R"({"type":"record","name":"r","fields":[{"name":"v",
      "type":{"type":"array","items":"int","logicalType":"map"}}]})",
                      std::vector<uint8_t> {4, 2, 4, 0});
    auto input = reader();
    const auto status = initialize(input.get());
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(remove_nullable(schema[0].type)->get_primitive_type(), TYPE_ARRAY);
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    size_t rows = 0;
    bool eof = false;
    ASSERT_TRUE(input->get_block(&block, &rows, &eof).ok());
    ASSERT_EQ(rows, 1);
    const auto values = (*block.get_by_position(0).column)[0].get<TYPE_ARRAY>();
    ASSERT_EQ(values.size(), 2);
    EXPECT_EQ(values[0].get<TYPE_INT>(), 1);
    EXPECT_EQ(values[1].get<TYPE_INT>(), 2);
}

TEST_F(AvroReaderTest, HiveIgnoresUnknownLogicalMapOnPrimitiveValues) {
    ASSERT_NO_FATAL_FAILURE(register_iceberg_logical_types());
    write_header_json(R"({"type":"record","name":"r","fields":[{"name":"v",
      "type":{"type":"long","logicalType":"map"}}]})",
                      std::vector<uint8_t> {14});
    Block output;
    const auto status = scan_hive(std::make_shared<DataTypeInt64>(), "", false, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    EXPECT_EQ((*output.get_by_position(0).column)[0].get<TYPE_BIGINT>(), 7);
}

TEST_F(AvroReaderTest, OrdinaryAvroIgnoresIcebergFieldIdCustomProperties) {
    write_header_json(R"({"type":"record","name":"r","fields":[{"name":"v",
      "field-id":"application-label","type":"int"}]})",
                      std::vector<uint8_t> {14});
    auto input = reader();
    const auto status = initialize(input.get());
    ASSERT_TRUE(status.ok()) << status;
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    EXPECT_EQ(read_all(input.get(), block), (std::vector<std::vector<std::string>> {{"7"}}));
}

TEST_F(AvroReaderTest, HiveIgnoresSchemaShapedApplicationMetadata) {
    const std::string json = R"({"type":"record","name":"r","fields":[{"name":"v",
      "type":{"type":"long","items":{"type":"string","logicalType":"varchar",
        "maxLength":2}}}]})";
    const std::string literal = R"({"type":"record","name":"r","fields":[{"name":"v",
      "type":["null",{"type":"long","items":{"type":"string","logicalType":"varchar",
        "maxLength":2}}],"default":null}]})";
    write_header_json(json, std::vector<uint8_t> {14});
    for (const auto& reader_schema : {std::string(), literal}) {
        Block output;
        const auto status =
                scan_hive(std::make_shared<DataTypeInt64>(), reader_schema, false, &output);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(output.rows(), 1);
        EXPECT_EQ((*output.get_by_position(0).column)[0].get<TYPE_BIGINT>(), 7);
    }
}

TEST_F(AvroReaderTest, OrdinaryKeyValueArraysStayArraysInBothInitializationOrders) {
    for (const bool iceberg_first : {false, true}) {
        ASSERT_NO_FATAL_FAILURE(check_ordinary_key_value_array(iceberg_first));
    }
}

TEST_F(AvroReaderTest, HiveWriterAnnotationsDoNotRequestReaderCoercion) {
    for (const auto* logical : {"char", "varchar"}) {
        ASSERT_NO_FATAL_FAILURE(check_hive_writer_only_annotation(false, logical));
        ASSERT_NO_FATAL_FAILURE(check_hive_writer_only_annotation(true, logical));
    }
}

TEST_F(AvroReaderTest, ErrorRecordsUseTheSameLogicalTypeContext) {
    ASSERT_NO_FATAL_FAILURE(check_ordinary_key_value_array(true, true));
}

TEST_F(AvroReaderTest, ErrorRecordWriterDefaultsNeverConstructUnusedValues) {
    write_header_json(R"({"type":"error","name":"r","fields":[{"name":"v",
      "type":["long","null"],"default":null}]})",
                      std::vector<uint8_t> {0, 14});
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    auto request = std::make_shared<FileScanRequest>();
    auto block = block_for({0}, request.get());
    ASSERT_TRUE(input->open(request).ok());
    EXPECT_EQ(read_all(input.get(), block), (std::vector<std::vector<std::string>> {{"7"}}));
}

TEST_F(AvroReaderTest, ImmutableHeaderMetadataRemainsChargedAcrossPhysicalCountScans) {
    ASSERT_NO_FATAL_FAILURE(check_immutable_metadata_count(0));
    ASSERT_NO_FATAL_FAILURE(check_immutable_metadata_count(1000));
}

TEST_F(AvroReaderTest, HiveReaderAnnotationsRespectThePhysicalCarrier) {
    const std::vector<std::string> annotations {"char",
                                                "varchar",
                                                "DECIMAL",
                                                R"(application-\u00e9)",
                                                "time-micros",
                                                "timestamp-micros",
                                                "timestamp-nanos",
                                                "local-timestamp-millis",
                                                "local-timestamp-micros",
                                                "local-timestamp-nanos"};
    write_header_json(R"({"type":"record","name":"r","fields":[{"name":"v","type":"long"}]})",
                      std::vector<uint8_t> {14});
    for (const auto& logical : annotations) {
        const std::string literal =
                R"({"type":"record","name":"r","fields":[{"name":"v","type":["null",)"
                R"({"type":"long","logicalType":")" +
                logical + R"(","maxLength":2}],"default":null}]})";
        Block output;
        const auto status = scan_hive(std::make_shared<DataTypeInt64>(), literal, false, &output);
        ASSERT_TRUE(status.ok()) << logical << ": " << status;
        ASSERT_EQ(output.rows(), 1);
        EXPECT_EQ((*output.get_by_position(0).column)[0].get<TYPE_BIGINT>(), 7);
    }
}

TEST_F(AvroReaderTest, HiveUuidAnnotatedStringsKeepTheirStringValues) {
    const std::string json = R"({"type":"record","name":"r","fields":[{"name":"v",
      "type":["null",{"type":"string","logicalType":"uuid"}],"default":null}]})";
    for (const std::string value : {"123e4567-e89b-12d3-a456-426614174000", "not-a-uuid"}) {
        std::vector<uint8_t> encoded {2, static_cast<uint8_t>(value.size() * 2)};
        encoded.insert(encoded.end(), value.begin(), value.end());
        write_header_json(json, encoded);
        for (const std::string& literal : {json, std::string()}) {
            Block output;
            const auto status =
                    scan_hive(std::make_shared<DataTypeString>(), literal, false, &output);
            ASSERT_TRUE(status.ok()) << status;
            ASSERT_EQ(output.rows(), 1);
            EXPECT_EQ(output.get_by_position(0).column->get_data_at(0).to_string(), value);
        }
    }
}

TEST_F(AvroReaderTest, OrdinaryUuidReaderSchemaKeepsItsLogicalIdentity) {
    const std::string uuid = R"({"type":"record","name":"r","fields":[{"name":"v",
      "type":["null",{"type":"string","logicalType":"uuid"}],"default":null}]})";
    const std::string plain = R"({"type":"record","name":"r","fields":[{"name":"v",
      "type":["null","string"],"default":null}]})";
    const std::string value = "123e4567-e89b-12d3-a456-426614174000";
    std::vector<uint8_t> encoded {2, static_cast<uint8_t>(value.size() * 2)};
    encoded.insert(encoded.end(), value.begin(), value.end());
    write_header_json(uuid, encoded);
    auto input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    EXPECT_TRUE(input->validate_reader_schema(uuid, uuid).ok());
    EXPECT_FALSE(input->validate_reader_schema(plain, plain).ok());
    ASSERT_TRUE(input->close().ok());
    write_header_json(plain, encoded);
    input = reader();
    ASSERT_TRUE(initialize(input.get()).ok());
    EXPECT_FALSE(input->validate_reader_schema(uuid, uuid).ok());
    EXPECT_TRUE(input->close().ok());
}

TEST_F(AvroReaderTest, HiveFixedReaderIgnoresItsNoncanonicalDecimalAnnotation) {
    write_header_json(R"({"type":"record","name":"r","fields":[{"name":"v",
      "type":{"type":"fixed","name":"blob","size":2}}]})",
                      std::vector<uint8_t> {1, 2});
    const std::string literal = R"({"type":"record","name":"r","fields":[{"name":"v",
      "type":["null",{"type":"fixed","name":"blob","size":2,"logicalType":"DECIMAL",
        "precision":4,"scale":0}],"default":null}]})";
    Block output;
    const auto status = scan_hive(std::make_shared<DataTypeVarbinary>(), literal, false, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    EXPECT_EQ(output.get_by_position(0).column->get_data_at(0).to_string(), std::string("\1\2", 2));
}

TEST_F(AvroReaderTest, HiveIntReadsDoNotRequireTheWriterTimezoneDatabase) {
    const auto schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"v","type":"int"}]})");
    const std::string zone = "SystemV/EST5";
    const ::avro::Metadata metadata {{"writer.time.zone", {zone.begin(), zone.end()}}};
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(path.c_str(), schema, 32,
                                                            ::avro::NULL_CODEC, metadata);
        ::avro::GenericDatum datum(schema);
        datum.value<::avro::GenericRecord>().fieldAt(0).value<int32_t>() = 7;
        writer.write(datum);
        writer.close();
    }
    Block output;
    const auto status = scan_hive(std::make_shared<DataTypeInt32>(), "", false, &output);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(output.rows(), 1);
    EXPECT_EQ((*output.get_by_position(0).column)[0].get<TYPE_INT>(), 7);
}

TEST_F(AvroReaderTest, HiveUnavailableWriterZonesAreRequiredOnlyForMaterializedInstants) {
    for (const bool null_timestamp : {false, true}) {
        for (const int projection : {0, 1, 2}) {
            for (const std::string skip : {"", "true", "false"}) {
                SCOPED_TRACE(testing::Message() << "null=" << null_timestamp << " projection="
                                                << projection << " skip=" << skip);
                ASSERT_NO_FATAL_FAILURE(
                        check_hive_unavailable_writer_zone(null_timestamp, projection, skip));
            }
        }
    }
}

} // namespace
} // namespace doris::format::avro
