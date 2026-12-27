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

#include "format_v2/table/deltalake_reader.h"

#include <arrow/api.h>
#include <arrow/io/api.h>
#include <arrow/util/key_value_metadata.h>
#include <gtest/gtest.h>
#include <parquet/api/reader.h>
#include <parquet/arrow/writer.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <limits>
#include <numeric>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/consts.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_variant_v2.h"
#include "exec/common/endian.h"
#include "exec/scan/access_path_parser.h"
#include "format/format_common.h"
#include "format/table/deletion_vector_reader.h"
#include "format/table/iceberg_delete_file_reader_helper.h"
#include "format_v2/column_mapper.h"
#include "gen_cpp/ExternalTableSchema_types.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/timezone_utils.h"
#include "util/uid_util.h"

namespace doris::format {
namespace {

constexpr const char* DATA_FILE =
        "part-00000-90177277-75c2-48db-92a2-20dcba39fd06-c000.snappy.parquet";
constexpr const char* DV_FILES[] = {"deletion_vector_37d10da3-70a1-4730-bc58-3b44f9617505.bin",
                                    "deletion_vector_3d8a467a-2fbd-4d35-8e3a-775894a30576.bin",
                                    "deletion_vector_d12e7d16-e46d-48c9-8a71-b222c26dfc3b.bin"};

std::string fixture_path(const char* name) {
    return (std::filesystem::path(std::getenv("ROOT")) /
            "be/test/format_v2/table/test_data/deltalake" / name)
            .string();
}

std::string read_fixture(const char* name) {
    std::ifstream file(fixture_path(name), std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>());
}

TDeltaLakeDeletionVectorDesc disk_dv(size_t index) {
    TDeltaLakeDeletionVectorDesc dv;
    dv.__set_path(fixture_path(DV_FILES[index]));
    dv.__set_offset(1);
    dv.__set_size_in_bytes(34 + static_cast<int32_t>(index) * 2);
    dv.__set_cardinality(static_cast<int64_t>(index) + 1);
    return dv;
}

TDeltaLakeDeletionVectorDesc inline_dv(size_t index) {
    auto dv = disk_dv(index);
    dv.__isset.path = false;
    dv.__isset.offset = false;
    const auto file = read_fixture(DV_FILES[index]);
    dv.__set_inline_data(file.substr(5, dv.size_in_bytes));
    return dv;
}

TTableFormatFileDesc table_params(std::optional<TDeltaLakeDeletionVectorDesc> dv = std::nullopt,
                                  std::optional<int64_t> schema_id = std::nullopt) {
    TDeltaLakeFileDesc params;
    if (dv.has_value()) {
        params.__set_deletion_vector(*dv);
    }
    if (schema_id.has_value()) {
        params.__set_schema_id(*schema_id);
    }
    TTableFormatFileDesc result;
    result.__set_table_format_type("deltalake");
    result.__set_deltalake_params(params);
    return result;
}

ColumnDefinition table_column(int id, const std::string& name) {
    ColumnDefinition column;
    column.identifier = Field::create_field<TYPE_INT>(id);
    column.name = name;
    column.type = make_nullable(std::make_shared<DataTypeInt64>());
    return column;
}

ColumnDefinition typed_column(int id, const std::string& name, DataTypePtr type) {
    auto column = table_column(id, name);
    column.type = make_nullable(std::move(type));
    return column;
}

schema::external::TFieldPtr schema_field(const std::string& name, int id) {
    schema::external::TFieldPtr result;
    result.field_ptr = std::make_shared<schema::external::TField>();
    result.__isset.field_ptr = true;
    result.field_ptr->__set_name(name);
    result.field_ptr->__set_id(id);
    return result;
}

schema::external::TSchema schema(int64_t id, std::vector<schema::external::TFieldPtr> fields) {
    schema::external::TStructField root;
    root.__set_fields(std::move(fields));
    schema::external::TSchema result;
    result.__set_schema_id(id);
    result.__set_root_field(root);
    return result;
}

schema::external::TFieldPtr struct_field(const std::string& name, int id,
                                         std::vector<schema::external::TFieldPtr> fields) {
    auto result = schema_field(name, id);
    schema::external::TStructField nested;
    nested.__set_fields(fields);
    result.field_ptr->nestedField.__set_struct_field(nested);
    result.field_ptr->__isset.nestedField = true;
    return result;
}

class FailDeletionVectorIO {
public:
    FailDeletionVectorIO() : _previous(config::enable_debug_points) {
        config::enable_debug_points = true;
        DebugPoints::instance()->add("TableReader.parse_deletion_vector.io_error");
    }

    ~FailDeletionVectorIO() {
        DebugPoints::instance()->remove("TableReader.parse_deletion_vector.io_error");
        config::enable_debug_points = _previous;
    }

private:
    bool _previous;
};

class DeltaReaderTest : public testing::Test {
protected:
    static void SetUpTestSuite() { TimezoneUtils::load_timezones_to_cache(); }

    void SetUp() override {
        scan_params.__set_file_type(TFileType::FILE_LOCAL);
        scan_params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
        io_ctx = std::make_shared<io::IOContext>();
        io_ctx->file_reader_stats = &io_stats;
        io_ctx->file_cache_stats = &file_cache_stats;
    }

    Status init(deltalake::DeltaReader* reader) {
        return reader->init({.projected_columns = columns,
                             .conjuncts = {},
                             .format = FileFormat::PARQUET,
                             .scan_params = &scan_params,
                             .io_ctx = io_ctx,
                             .runtime_state = &state,
                             .scanner_profile = &profile});
    }

    SplitReadOptions split(const TTableFormatFileDesc& params, const char* file = DATA_FILE) {
        SplitReadOptions options;
        options.cache = &cache;
        options.current_range.__set_path(fixture_path(file));
        options.current_range.__set_file_size(
                static_cast<int64_t>(std::filesystem::file_size(fixture_path(file))));
        options.current_range.__set_start_offset(0);
        options.current_range.__set_size(options.current_range.file_size);
        options.current_range.__set_format_type(TFileFormatType::FORMAT_PARQUET);
        options.current_range.__set_table_format_params(params);
        return options;
    }

    void read_strings(deltalake::DeltaReader* reader, std::vector<std::vector<std::string>>* rows) {
        bool eos = false;
        while (!eos) {
            Block block;
            for (const auto& column : columns) {
                block.insert({column.type->create_column(), column.type, column.name});
            }
            auto status = reader->get_block(&block, &eos);
            ASSERT_TRUE(status.ok()) << status;
            for (size_t row = 0; row < block.rows(); ++row) {
                std::vector<std::string> values;
                for (const auto& column : block.get_columns_with_type_and_name()) {
                    values.push_back(column.type->to_string(*column.column, row));
                }
                rows->push_back(std::move(values));
            }
        }
    }

    void read(deltalake::DeltaReader* reader, std::vector<std::optional<int64_t>>* ids,
              std::optional<int64_t> partition = std::nullopt) {
        bool eos = false;
        while (!eos) {
            Block block;
            for (const auto& column : columns) {
                block.insert({column.type->create_column(), column.type, column.name});
            }
            auto status = reader->get_block(&block, &eos);
            ASSERT_TRUE(status.ok()) << status;
            const auto full_column =
                    block.get_by_position(0).column->convert_to_full_column_if_const();
            const auto& column = assert_cast<const ColumnNullable&>(*full_column);
            const auto& values = assert_cast<const ColumnInt64&>(column.get_nested_column());
            for (size_t row = 0; row < block.rows(); ++row) {
                ids->push_back(column.is_null_at(row)
                                       ? std::nullopt
                                       : std::make_optional(values.get_element(row)));
                if (partition.has_value()) {
                    const auto full_partition =
                            block.get_by_position(1).column->convert_to_full_column_if_const();
                    const auto& p = assert_cast<const ColumnNullable&>(*full_partition);
                    EXPECT_FALSE(p.is_null_at(row));
                    EXPECT_EQ(
                            assert_cast<const ColumnInt64&>(p.get_nested_column()).get_element(row),
                            *partition);
                }
            }
        }
    }

    // Exercise the exact file-column layouts at the rewrite boundary without relying on
    // Parquet's choice of nullability for a required BIGINT.
    Status finalize_tracking(Block* block, int64_t base_id, std::initializer_list<Int64> ids,
                             std::initializer_list<Int64> versions,
                             std::initializer_list<UInt8> id_nulls = {},
                             std::initializer_list<UInt8> version_nulls = {}) {
        deltalake::DeltaReader reader;
        columns.clear();
        RETURN_IF_ERROR(init(&reader));
        reader._data_reader.column_mapper = std::make_unique<ParquetColumnMapper>();
        reader._rewrite_tracking =
                deltalake::DeltaReader::RowTracking {"rid", "version", base_id, 7};
        auto& file = reader._data_reader.block_template;
        auto append = [&](const std::string& name, std::initializer_list<Int64> data,
                          std::initializer_list<UInt8> nulls) {
            auto values = ColumnInt64::create();
            values->get_data().assign(data);
            auto type = std::make_shared<DataTypeInt64>();
            if (nulls.size() == 0) {
                file.insert({std::move(values), type, name});
            } else {
                auto mask = ColumnUInt8::create();
                mask->get_data().assign(nulls);
                file.insert({ColumnNullable::create(std::move(values), std::move(mask)),
                             make_nullable(type), name});
            }
            return file.columns() - 1;
        };
        reader._position_in_file_block = append("position", {0, 3, 8}, {});
        reader._materialized_id = append("rid", ids, id_nulls);
        reader._materialized_version = append("version", versions, version_nulls);
        return reader.finalize_chunk(block, 3);
    }

    void project_position(bool tracked = false) {
        DataTypes types {std::make_shared<DataTypeString>(), std::make_shared<DataTypeInt64>()};
        Strings names {"file_path", "row_position"};
        if (tracked) {
            types.push_back(make_nullable(std::make_shared<DataTypeInt64>()));
            names.push_back("row_id");
        }
        auto column = typed_column(-1, BeConsts::ICEBERG_ROWID_COL,
                                   std::make_shared<DataTypeStruct>(types, names));
        column.is_synthesized = true;
        columns = {column};
    }

    void check_positions(deltalake::DeltaReader& reader, const std::string& log_path,
                         const std::vector<int64_t>& expected,
                         const std::vector<int64_t>& expected_ids = {}) {
        std::vector<int64_t> positions;
        std::vector<int64_t> ids;
        bool eos = false;
        while (!eos) {
            Block block;
            block.insert({columns[0].type->create_column(), columns[0].type, columns[0].name});
            auto status = reader.get_block(&block, &eos);
            ASSERT_TRUE(status.ok()) << status;
            const auto& output =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
            const auto& tuple = assert_cast<const ColumnStruct&>(output.get_nested_column());
            const auto offsets = remove_nullable(tuple.get_column_ptr(1));
            for (size_t i = 0; i < block.rows(); ++i) {
                ASSERT_FALSE(output.is_null_at(i));
                EXPECT_EQ(log_path, tuple.get_column(0).get_data_at(i).to_string());
                positions.push_back(offsets->get_int(i));
                if (tuple.tuple_size() == 3) {
                    ASSERT_FALSE(tuple.get_column(2).is_null_at(i));
                    ids.push_back(remove_nullable(tuple.get_column_ptr(2))->get_int(i));
                }
            }
        }
        EXPECT_EQ(expected, positions);
        EXPECT_EQ(expected_ids, ids);
    }

    RuntimeProfile profile {"delta_test"};
    RuntimeState state {TQueryOptions(), TQueryGlobals()};
    TFileScanRangeParams scan_params;
    io::FileReaderStats io_stats;
    io::FileCacheStatistics file_cache_stats;
    std::shared_ptr<io::IOContext> io_ctx;
    ShardedKVCache cache {1};
    std::vector<ColumnDefinition> columns {table_column(0, "id")};
};

TEST_F(DeltaReaderTest, LegacyDateBoundsMustCoverEveryGroupWithoutReadingPages) {
    // The first group is modern in every file. A historical value or absent lower
    // bound in the second group must prevent trusting the first group's minimum.
    for (const auto& [last_day, stats] :
         std::vector<std::pair<std::optional<int32_t>, bool>> {{19722, true},
                                                               {-141427, true},
                                                               {-141428, true},
                                                               {19722, false},
                                                               {std::nullopt, true}}) {
        const auto path = (std::filesystem::temp_directory_path() /
                           ("delta_bounds_" + UniqueId::gen_uid().to_string() + ".parquet"))
                                  .string();
        Defer cleanup([&] { std::filesystem::remove(path); });
        arrow::Date32Builder builder;
        ASSERT_TRUE(builder.Append(19723).ok());
        ASSERT_TRUE(builder.Append(19724).ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE((last_day ? builder.Append(*last_day) : builder.AppendNull()).ok());
        std::shared_ptr<arrow::Array> dates;
        ASSERT_TRUE(builder.Finish(&dates).ok());
        auto schema =
                arrow::schema({arrow::field("d", arrow::date32())},
                              arrow::key_value_metadata({"org.apache.spark.legacyDateTime"}, {""}));
        auto table = arrow::Table::Make(schema, {dates});
        auto output = arrow::io::FileOutputStream::Open(path);
        ASSERT_TRUE(output.ok()) << output.status();
        ::parquet::WriterProperties::Builder writer;
        if (!stats) {
            writer.disable_statistics();
        }
        auto props = ::parquet::ArrowWriterProperties::Builder().store_schema()->build();
        ASSERT_TRUE(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *output, 2,
                                                 writer.build(), props)
                            .ok());
        ASSERT_TRUE((*output)->Close().ok());

        columns = {typed_column(0, "d", std::make_shared<DataTypeDateV2>())};
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        ASSERT_TRUE(reader.prepare_split(split(table_params(), path.c_str())).ok());
        reader.set_batch_size(1);
        Block block;
        block.insert({columns[0].type->create_column(), columns[0].type, columns[0].name});
        bool eos = false;
        auto status = reader.get_block(&block, &eos);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(block.rows(), 1);
        const auto& file = reader._data_reader.reader;
        ASSERT_NE(file, nullptr);
        const auto calls = io_stats.read_calls;
        const auto bytes = io_stats.read_bytes;
        EXPECT_TRUE(file->file_metadata_value("org.apache.spark.legacyDateTime").has_value());
        EXPECT_EQ(file->date_lower_bound_days(LocalColumnId(0)), stats ? last_day : std::nullopt);
        EXPECT_EQ(io_stats.read_calls, calls);
        EXPECT_EQ(io_stats.read_bytes, bytes);
        EXPECT_EQ(reader._calendar_checks.empty(), stats && last_day && *last_day >= -141427);
        while (!eos && status.ok()) {
            block.clear_column_data(1);
            status = reader.get_block(&block, &eos);
        }
        if (last_day && *last_day < -141427) {
            EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
        } else {
            EXPECT_TRUE(status.ok()) << status;
        }
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, StrictSourceScanNeedsNoLocatorAndDoesNotChangeTheSession) {
    for (bool strict : {false, true}) {
        scan_params.__set_strict_mode(strict);
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        reader.set_batch_size(1);
        ASSERT_TRUE(reader.prepare_split(split(table_params())).ok());
        Block block;
        block.insert({columns[0].type->create_column(), columns[0].type, columns[0].name});
        bool eos = false;
        ASSERT_TRUE(reader.get_block(&block, &eos).ok());
        ASSERT_FALSE(eos);
        ASSERT_NE(nullptr, reader._file_scan_request);
        EXPECT_EQ(strict, reader._file_scan_request->require_strict_conversion);
        EXPECT_FALSE(reader._row_id_output.has_value());
        if (strict) {
            EXPECT_FALSE(reader._should_enable_condition_cache(*reader._file_scan_request));
        }
        EXPECT_FALSE(state.enable_strict_mode());
        EXPECT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, ChangeFeedKeepsBothDirectionsOfVectorDifferencesAndPreservesCachedBitmaps) {
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    for (const auto& [primary, base, expected] :
         std::vector<std::tuple<size_t, int, std::vector<std::optional<int64_t>>>> {
                 {1, -1, {0, 7}},
                 {2, 1, {14}},
                 {1, 2, {}},
                 {0, 0, {}},
                 {2, 0, {7, 14}},
                 {2, -1, {0, 7, 14}}}) {
        auto params = table_params(inline_dv(primary));
        TDeltaLakeCdfDesc cdf;
        cdf.__set_commit_version(15);
        cdf.__set_commit_timestamp_millis(0);
        cdf.__set_constant_change_type("delete");
        cdf.__set_row_filter_mode(TDeltaLakeCdfRowFilterMode::KEEP_DELETION_VECTOR_DIFF);
        if (base >= 0) {
            cdf.__set_base_deletion_vector(inline_dv(base));
        }
        params.deltalake_params.__set_cdf(cdf);
        auto options = split(params);
        options.all_runtime_filters_applied = true;
        if (expected.empty()) {
            options.current_range.__set_path("/missing-cdf-file-should-never-be-opened");
        }
        ASSERT_TRUE(reader.prepare_split(options).ok());
        EXPECT_EQ(reader.current_split_pruned(), expected.empty());
        EXPECT_FALSE(reader._supports_aggregate_pushdown(TPushAggOp::COUNT));
        EXPECT_FALSE(reader._supports_aggregate_pushdown(TPushAggOp::MINMAX));
        EXPECT_FALSE(reader._should_enable_condition_cache(FileScanRequest {}));
        if (!expected.empty()) {
            std::vector<std::optional<int64_t>> ids;
            read(&reader, &ids);
            EXPECT_EQ(ids, expected);
        }
    }
    ASSERT_TRUE(reader.prepare_split(split(table_params(inline_dv(2)))).ok());
    std::vector<std::optional<int64_t>> ordinary;
    read(&reader, &ordinary);
    EXPECT_EQ(ordinary.size(), 47);
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, PhysicalChangeTypeUsesItsLiteralNameInEveryMappingMode) {
    columns = {typed_column(-1, "_change_type", std::make_shared<DataTypeString>())};
    for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::NAME,
                      TDeltaLakeColumnMappingMode::ID}) {
        SCOPED_TRACE(mode);
        scan_params.__set_deltalake_column_mapping_mode(mode);
        scan_params.__set_current_schema_id(42);
        scan_params.__set_history_schema_info(
                {schema(42, {schema_field("some_physical_name", 1)})});
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        auto params = table_params(std::nullopt, 42);
        TDeltaLakeCdfDesc cdf;
        cdf.__set_commit_version(2);
        cdf.__set_commit_timestamp_millis(0);
        params.deltalake_params.__set_cdf(cdf);
        ASSERT_TRUE(reader.prepare_split(split(params, "spark-cdf-update.parquet")).ok());
        std::vector<std::vector<std::string>> rows;
        read_strings(&reader, &rows);
        std::ranges::sort(rows);
        EXPECT_EQ(rows, (std::vector<std::vector<std::string>> {{"update_postimage"},
                                                                {"update_preimage"}}));
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, ChangeFeedRejectsUnresolvedSplitSchema) {
    scan_params.__set_deltalake_column_mapping_mode(TDeltaLakeColumnMappingMode::NAME);
    scan_params.__set_history_schema_info(
            {schema(0, {schema_field("renamed", 7)}), schema(1, {schema_field("original", 7)})});
    auto params = table_params(std::nullopt, 1);
    TDeltaLakeCdfDesc cdf;
    cdf.__set_commit_version(2);
    cdf.__set_commit_timestamp_millis(0);
    params.deltalake_params.__set_cdf(cdf);
    const auto reject = [&] {
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        const auto status = reader.prepare_split(split(params, "spark-cdf-update.parquet"));
        EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
        EXPECT_NE(status.to_string().find("Delta file schema 1"), std::string::npos) << status;
        ASSERT_TRUE(reader.close().ok());
    };
    // An older FE can lose the presence bit of current_schema_id during asynchronous splitting.
    reject();
    scan_params.__set_current_schema_id(0);
    scan_params.history_schema_info.pop_back();
    reject();
}

TEST_F(DeltaReaderTest, ChangeFeedConstantsUseSessionZoneOnlyForWallClockTimestamps) {
    auto& factory = DataTypeFactory::instance();
    for (auto type : {TYPE_DATETIMEV2, TYPE_TIMESTAMPTZ}) {
        for (const auto* zone : {"UTC", "America/Los_Angeles"}) {
            state.set_timezone(zone);
            columns = {typed_column(-1, "_commit_timestamp",
                                    factory.create_data_type(type, false, 0, 6)),
                       typed_column(-1, "_commit_version", std::make_shared<DataTypeInt64>()),
                       typed_column(-1, "_change_type", std::make_shared<DataTypeString>())};
            deltalake::DeltaReader reader;
            ASSERT_TRUE(init(&reader).ok());
            auto params = table_params();
            TDeltaLakeCdfDesc cdf;
            cdf.__set_commit_version(19);
            cdf.__set_commit_timestamp_millis(-1);
            cdf.__set_constant_change_type("insert");
            params.deltalake_params.__set_cdf(cdf);
            ASSERT_TRUE(reader.prepare_split(split(params)).ok());
            std::vector<std::vector<std::string>> rows;
            read_strings(&reader, &rows);
            ASSERT_EQ(50, rows.size());
            bool local = type == TYPE_DATETIMEV2 && std::string_view(zone) == "America/Los_Angeles";
            EXPECT_EQ(rows[0][0].substr(0, 26),
                      local ? "1969-12-31 15:59:59.999000" : "1969-12-31 23:59:59.999000");
            EXPECT_EQ(rows[0][1], "19");
            EXPECT_EQ(rows[0][2], "insert");
            ASSERT_TRUE(reader.close().ok());
        }
    }
}

TEST_F(DeltaReaderTest, ReadsSparkDataWithPartitionAndNoDeletionVector) {
    columns.push_back(table_column(1, "partition"));
    columns.back().is_partition_key = true;
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    auto options = split(table_params());
    options.partition_values.emplace("partition", Field::create_field<TYPE_BIGINT>(42));
    ASSERT_TRUE(reader.prepare_split(options).ok());
    EXPECT_TRUE(reader.TEST_current_data_file_is_immutable());
    EXPECT_EQ(reader.mapping_mode(), TableColumnMappingMode::BY_NAME);
    std::vector<std::optional<int64_t>> ids;
    read(&reader, &ids, 42);
    ASSERT_EQ(ids.size(), 50);
    for (int64_t i = 0; i < 50; ++i) {
        EXPECT_EQ(ids[i], i);
    }
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, RewriteTrackingDefaultsUsePhysicalPositionsAfterDeletes) {
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    reader.set_batch_size(4);
    auto deleted = std::make_shared<DeletionVector>();
    deleted->add(uint64_t {1});
    deleted->add(uint64_t {7});
    auto status =
            reader.prepare_rewrite(split(table_params()), deleted, false,
                                   deltalake::DeltaReader::RowTracking {"rid", "version", 100, 7});
    ASSERT_TRUE(status.ok()) << status;
    std::vector<std::vector<std::string>> rows;
    read_strings(&reader, &rows);
    std::vector<std::vector<std::string>> expected;
    for (int id = 0; id < 50; ++id) {
        if (id != 1 && id != 7) {
            expected.push_back({std::to_string(id), std::to_string(100 + id), "7"});
        }
    }
    EXPECT_EQ(expected, rows);
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, RewriteTrackingUsesIndependentNullMapsAndOnlyChecksOverflowOnFallback) {
    Block stored;
    // Every physical position after the first would overflow if added to this base.
    auto status = finalize_tracking(&stored, std::numeric_limits<int64_t>::max(), {10, 11, 12},
                                    {20, 21, 22});
    ASSERT_TRUE(status.ok()) << status;
    Block mixed;
    status = finalize_tracking(&mixed, 100, {10, -1, -1}, {-1, 21, -1}, {0, 1, 1}, {1, 0, 1});
    ASSERT_TRUE(status.ok()) << status;
    auto check = [](const Block& block, size_t index, const std::string& name,
                    std::initializer_list<int64_t> expected) {
        ASSERT_LT(index, block.columns());
        const auto& entry = block.get_by_position(index);
        EXPECT_EQ(name, entry.name);
        const auto& column = entry.column;
        ASSERT_FALSE(column->is_nullable());
        ASSERT_EQ(expected.size(), column->size());
        size_t i = 0;
        for (int64_t value : expected) {
            EXPECT_EQ(value, column->get_int(i++));
        }
    };
    check(stored, 0, "rid", {10, 11, 12});
    check(stored, 1, "version", {20, 21, 22});
    check(mixed, 0, "rid", {10, 103, 108});
    check(mixed, 1, "version", {7, 21, 7});
}

TEST_F(DeltaReaderTest, RewriteTrackingRejectsNegativeMaterializedValuesAndOverflow) {
    Block bad_id;
    auto status = finalize_tracking(&bad_id, 100, {10, -1, 12}, {20, 21, 22});
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("Negative Delta tracking value for rid"));
    Block bad_version;
    status = finalize_tracking(&bad_version, 100, {10, 11, 12}, {20, -1, 22});
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos,
              status.to_string().find("Negative Delta tracking value for version"));
    Block overflow;
    status = finalize_tracking(&overflow, std::numeric_limits<int64_t>::max() - 7, {10, 11, 12},
                               {20, 21, 22}, {0, 0, 1});
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("Invalid Delta row ID at position 8"));
}

TEST_F(DeltaReaderTest, MixedRewritePositionsFollowFilteredRowsAndResetOnOrdinaryReads) {
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    reader.set_batch_size(2);
    auto hits = std::make_shared<DeletionVector>();
    for (uint64_t row : {1, 7, 13, 38, 49}) {
        hits->add(row);
    }
    auto options = split(table_params());
    ASSERT_TRUE(reader.prepare_rewrite(options, hits, true, std::nullopt, true).ok());
    std::vector<std::vector<std::string>> rows;
    read_strings(&reader, &rows);
    EXPECT_EQ((std::vector<std::vector<std::string>> {
                      {"1", "1"}, {"7", "7"}, {"13", "13"}, {"38", "38"}, {"49", "49"}}),
              rows);
    ASSERT_TRUE(reader.prepare_split(options).ok());
    rows.clear();
    read_strings(&reader, &rows);
    ASSERT_EQ(50, rows.size());
    EXPECT_EQ((std::vector<std::string> {"0"}), rows.front());
    EXPECT_EQ((std::vector<std::string> {"49"}), rows.back());
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, DiskAndInlineVectorsFilterIdenticallyAndResetBetweenSplits) {
    for (bool inlined : {false, true}) {
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        reader.set_batch_size(3);
        for (size_t version = 0; version < 3; ++version) {
            auto options = split(table_params(inlined ? inline_dv(version) : disk_dv(version)));
            ASSERT_TRUE(reader.prepare_split(options).ok());
            std::vector<std::optional<int64_t>> ids;
            read(&reader, &ids);
            std::vector<std::optional<int64_t>> expected;
            for (int64_t i = 0; i < 50; ++i) {
                if (i > static_cast<int64_t>(version) * 7 || i % 7 != 0) {
                    expected.emplace_back(i);
                }
            }
            EXPECT_EQ(ids, expected);
        }
        ASSERT_TRUE(reader.prepare_split(split(table_params())).ok());
        std::vector<std::optional<int64_t>> ids;
        read(&reader, &ids);
        EXPECT_EQ(ids.size(), 50);
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, InlineBypassesIOAndChecksCardinalityOnCacheHits) {
    FailDeletionVectorIO fail_io;
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    auto dv = inline_dv(2);
    auto options = split(table_params(dv));
    ASSERT_TRUE(reader._parse_delete_predicates(options).ok());
    EXPECT_EQ(io_stats.read_calls, 0);
    EXPECT_EQ(reader._deletion_vector->cardinality(), 3);
    const auto decoded = reader._deletion_vector;
    ASSERT_TRUE(reader._parse_delete_predicates(options).ok());
    EXPECT_EQ(decoded, reader._deletion_vector);
    EXPECT_EQ(profile.get_counter("DeletionVectorDecodedCacheMissCount")->value(), 1);
    EXPECT_EQ(profile.get_counter("DeletionVectorDecodedCacheHitCount")->value(), 1);
    dv.__set_cardinality(4);
    auto status = reader._parse_delete_predicates(split(table_params(dv)));
    EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
    EXPECT_EQ(io_stats.read_calls, 0);
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, WidensOldSparkFileAndReadsNewSchemaFile) {
    const auto int64_type = std::make_shared<DataTypeInt64>();
    const auto double_type = std::make_shared<DataTypeFloat64>();
    columns = {typed_column(0, "byte_long", int64_type),
               typed_column(1, "int_long", int64_type),
               typed_column(2, "float_double", double_type),
               typed_column(3, "byte_double", double_type),
               typed_column(4, "short_double", double_type),
               typed_column(5, "int_double", double_type),
               typed_column(6, "decimal_decimal_same_scale", create_decimal(20, 2, false)),
               typed_column(7, "decimal_decimal_greater_scale", create_decimal(20, 5, false)),
               typed_column(8, "byte_decimal", create_decimal(11, 1, false)),
               typed_column(9, "short_decimal", create_decimal(11, 1, false)),
               typed_column(10, "int_decimal", create_decimal(11, 1, false)),
               typed_column(11, "long_decimal", create_decimal(21, 1, false)),
               typed_column(12, "date_timestamp_ntz", std::make_shared<DataTypeDateTimeV2>(6))};
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    const char* files[] = {"part-00000-1045efe0-45bb-4b99-9f83-5ffa04a63ab2-c000.snappy.parquet",
                           "part-00000-cd317895-4ae0-4292-b918-62d4ca832bd7-c000.snappy.parquet"};
    std::vector<std::vector<std::string>> rows;
    for (const auto* file : files) {
        ASSERT_TRUE(reader.prepare_split(split(table_params(), file)).ok());
        read_strings(&reader, &rows);
    }
    const std::vector<std::vector<std::string>> expected {
            {"1", "2", "3.4000000953674316", "5", "6", "7", "123.45", "67.89000", "1.0", "2.0",
             "3.0", "4.0", "2024-09-09 00:00:00.000000"},
            {"9223372036854775807", "9223372036854775807", "1.234567890123", "1.234567890123",
             "1.234567890123", "1.234567890123", "12345678901234.56", "12345678901.23456", "123.4",
             "12345.6", "1234567890.1", "123456789012345678.9", "2024-09-09 12:34:56.123456"}};
    EXPECT_EQ(rows, expected);
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, WidensByteAndShortToLargerIntegers) {
    const char* file = "part-00000-1045efe0-45bb-4b99-9f83-5ffa04a63ab2-c000.snappy.parquet";
    const DataTypes targets {std::make_shared<DataTypeInt16>(), std::make_shared<DataTypeInt32>(),
                             std::make_shared<DataTypeInt64>()};
    for (size_t i = 0; i < targets.size(); ++i) {
        columns = {typed_column(0, "byte_long", targets[i])};
        if (i > 0) {
            columns.push_back(typed_column(1, "short_double", targets[i]));
        }
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        ASSERT_TRUE(reader.prepare_split(split(table_params(), file)).ok());
        std::vector<std::vector<std::string>> rows;
        read_strings(&reader, &rows);
        ASSERT_EQ(rows.size(), 1);
        EXPECT_EQ(rows[0][0], "1");
        if (i > 0) {
            EXPECT_EQ(rows[0][1], "6");
        }
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, WidensNestedStructArrayAndMapValues) {
    auto int64_type = make_nullable(std::make_shared<DataTypeInt64>());
    columns = {
            typed_column(0, "struct",
                         std::make_shared<DataTypeStruct>(DataTypes {int64_type}, Strings {"a"})),
            typed_column(1, "map", std::make_shared<DataTypeMap>(int64_type, int64_type)),
            typed_column(2, "array", std::make_shared<DataTypeArray>(int64_type))};
    const char* files[] = {"part-00000-138244f1-b939-40db-a4bd-d57cf3d214d2-c000.snappy.parquet",
                           "part-00000-1f777f86-350c-4181-b7ef-73df70847eac-c000.snappy.parquet"};
    const int64_t max = std::numeric_limits<int64_t>::max();
    const std::vector<std::vector<int64_t>> expected {
            {1, 2, 3, 4, 5}, {max, max, max, max, std::numeric_limits<int64_t>::min()}};
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    const auto value = [](const IColumn& column, size_t row) {
        const auto& nullable_column = assert_cast<const ColumnNullable&>(column);
        EXPECT_FALSE(nullable_column.is_null_at(row));
        return assert_cast<const ColumnInt64&>(nullable_column.get_nested_column())
                .get_element(row);
    };
    for (size_t i = 0; i < 2; ++i) {
        SCOPED_TRACE(files[i]);
        ASSERT_TRUE(reader.prepare_split(split(table_params(), files[i])).ok());
        Block block;
        for (const auto& column : columns) {
            block.insert({column.type->create_column(), column.type, column.name});
        }
        bool eos = false;
        auto status = reader.get_block(&block, &eos);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(block.rows(), 1);
        const auto& structure = assert_cast<const ColumnStruct&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column)
                        .get_nested_column());
        const auto& map = assert_cast<const ColumnMap&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(1).column)
                        .get_nested_column());
        const auto& array = assert_cast<const ColumnArray&>(
                assert_cast<const ColumnNullable&>(*block.get_by_position(2).column)
                        .get_nested_column());
        EXPECT_EQ(map.get_offsets()[0], 1);
        EXPECT_EQ(array.get_offsets()[0], 2);
        EXPECT_EQ(value(structure.get_column(0), 0), expected[i][0]);
        EXPECT_EQ(value(map.get_keys(), 0), expected[i][1]);
        EXPECT_EQ(value(map.get_values(), 0), expected[i][2]);
        EXPECT_EQ(value(array.get_data(), 0), expected[i][3]);
        EXPECT_EQ(value(array.get_data(), 1), expected[i][4]);
        // FileScannerV2 drains the current split to EOS before preparing the next one.
        while (!eos) {
            status = reader.get_block(&block, &eos);
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(block.rows(), 0);
        }
    }
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, TimestampUsesSessionZoneForInt96MicrosAndMillis) {
    columns = {typed_column(0, "time", std::make_shared<DataTypeDateTimeV2>(6))};
    const char* files[] = {"part-00000-bd889aef-417c-4493-b5f7-a9884ba4b247.c000.snappy.parquet",
                           "part-00000-3cac2575-d0b4-4647-a7a3-b4a9d910cb32.c000.snappy.parquet",
                           "part-00000-4b5188f5-4784-47ce-b4ad-1d3eae80710e.c000.snappy.parquet"};
    for (const auto* zone : {"UTC", "Asia/Shanghai"}) {
        state.set_timezone(zone);
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        const std::string expected = std::string(zone) == "UTC" ? "2020-02-01 08:09:10.000000"
                                                                : "2020-02-01 16:09:10.000000";
        for (const auto* file : files) {
            SCOPED_TRACE(file);
            ASSERT_TRUE(reader.prepare_split(split(table_params(), file)).ok());
            std::vector<std::vector<std::string>> rows;
            read_strings(&reader, &rows);
            ASSERT_EQ(rows.size(), 1);
            EXPECT_EQ(rows[0][0], expected);
        }
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, Int96InstantDoesNotPassThroughLocalWallTime) {
    scan_params.__set_enable_mapping_timestamp_tz(true);
    state.set_timezone("America/Los_Angeles");
    auto instant = DataTypeFactory::instance().create_data_type(TYPE_TIMESTAMPTZ, false, 0, 6);
    columns = {typed_column(0, "time", instant)};
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    const auto* file = "part-00000-bd889aef-417c-4493-b5f7-a9884ba4b247.c000.snappy.parquet";
    ASSERT_TRUE(reader.prepare_split(split(table_params(), file)).ok());
    bool eos = false;
    ASSERT_TRUE(reader.create_next_reader(&eos).ok());
    ASSERT_FALSE(eos);
    // A DATETIMEV2 intermediate loses the offset in the repeated hour of a DST transition.
    const auto& fields = reader._data_reader.file_schema;
    ASSERT_EQ(fields.size(), 2);
    ASSERT_EQ(fields[1].name, "time");
    EXPECT_TRUE(remove_nullable(fields[1].type)->equals(*instant)) << fields[1].type->get_name();
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, UnmappedUnicodeChildRetainsPhysicalNameAndMatchesLogicalProjection) {
    scan_params.__set_deltalake_column_mapping_mode(TDeltaLakeColumnMappingMode::NONE);
    auto child = table_column(1, "Étage");
    auto field = typed_column(
            0, "addr",
            std::make_shared<DataTypeStruct>(DataTypes {child.type}, Strings {child.name}));
    field.children = {child};
    std::vector<ColumnDefinition> fields {field};
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    ASSERT_TRUE(reader.annotate_file_schema(&fields).ok());
    const auto& children = fields.front().children;
    ASSERT_EQ(children.size(), 1);
    EXPECT_EQ(children[0].name, "Étage");
    EXPECT_EQ(find_column_by_name(table_column(1, "étage"), children), &children[0]);
    EXPECT_EQ(find_column_by_name(child, children), &children[0]);
    EXPECT_EQ(find_column_by_name(table_column(1, "etage"), children), nullptr);
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, RewriteRejectsOutOfRangeDatesWithoutChangingQueryMode) {
    const auto path = (std::filesystem::temp_directory_path() /
                       ("delta_date_" + UniqueId::gen_uid().to_string() + ".parquet"))
                              .string();
    Defer cleanup([&] { std::filesystem::remove(path); });
    arrow::Date32Builder builder;
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append(2932896).ok()); // 9999-12-31
    ASSERT_TRUE(builder.Append(2932897).ok()); // +10000-01-01
    std::shared_ptr<arrow::Array> dates;
    ASSERT_TRUE(builder.Finish(&dates).ok());
    auto table = arrow::Table::Make(arrow::schema({arrow::field("d", arrow::date32())}), {dates});
    auto output = arrow::io::FileOutputStream::Open(path);
    ASSERT_TRUE(output.ok()) << output.status();
    ASSERT_TRUE(
            ::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *output, 3).ok());
    ASSERT_TRUE((*output)->Close().ok());
    const auto metadata = ::parquet::ParquetFileReader::OpenFile(path)->metadata();
    ASSERT_TRUE(metadata->RowGroup(0)->ColumnChunk(0)->has_dictionary_page());
    auto options = split(table_params(), path.c_str());
    columns = {typed_column(0, "d", std::make_shared<DataTypeDateV2>())};
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    ASSERT_FALSE(state.enable_strict_mode());
    ASSERT_TRUE(reader.prepare_rewrite(options, nullptr, false, std::nullopt).ok());
    Block block;
    block.insert({columns[0].type->create_column(), columns[0].type, columns[0].name});
    bool eos = false;
    auto status = reader.get_block(&block, &eos);
    ASSERT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
    EXPECT_NE(status.to_string().find("Parquet dictionary entry"), std::string::npos) << status;
    ASSERT_TRUE(reader.close().ok());

    // A different reader sharing this RuntimeState must still honor permissive SELECT.
    EXPECT_FALSE(state.enable_strict_mode());
    deltalake::DeltaReader query;
    ASSERT_TRUE(init(&query).ok());
    ASSERT_TRUE(query.prepare_split(options).ok());
    std::vector<std::vector<std::string>> rows;
    read_strings(&query, &rows);
    EXPECT_EQ(rows, (std::vector<std::vector<std::string>> {{"NULL"}, {"9999-12-31"}, {"NULL"}}));
    ASSERT_TRUE(query.close().ok());
}

TEST_F(DeltaReaderTest, InstantProjectionMatchesRenamedFieldsWithoutReusingDroppedIds) {
    scan_params.__set_deltalake_column_mapping_mode(TDeltaLakeColumnMappingMode::ID);
    scan_params.__set_enable_mapping_timestamp_tz(true);
    auto instant = DataTypeFactory::instance().create_data_type(TYPE_TIMESTAMPTZ, false, 0, 6);
    auto ts = typed_column(7, "renamed", instant);
    auto root =
            typed_column(1, "new_root",
                         std::make_shared<DataTypeStruct>(DataTypes {ts.type}, Strings {ts.name}));
    root.children = {ts};
    columns = {root, typed_column(10, "reused", instant)};
    auto old = typed_column(3, "renamed", create_datetimev2(6));
    auto original = typed_column(7, "original", create_datetimev2(6));
    auto physical =
            typed_column(1, "old_root",
                         std::make_shared<DataTypeStruct>(DataTypes {old.type, original.type},
                                                          Strings {old.name, original.name}));
    physical.children = {old, original};
    std::vector<ColumnDefinition> fields {physical,
                                          typed_column(9, "reused", create_datetimev2(6))};
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    ASSERT_TRUE(reader.annotate_file_schema(&fields).ok());
    const auto& type = assert_cast<const DataTypeStruct&>(*remove_nullable(fields[0].type));
    EXPECT_TRUE(type.get_element(0)->equals(*old.type));
    EXPECT_TRUE(type.get_element(1)->equals(*ts.type));
    EXPECT_EQ(fields[0].children[1].timestamp_is_adjusted_to_utc, true);
    EXPECT_FALSE(fields[0].children[0].timestamp_is_adjusted_to_utc.has_value());
    EXPECT_FALSE(fields[1].timestamp_is_adjusted_to_utc.has_value());
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, InstantProjectionPreservesLocalAndVirtualTimestamps) {
    scan_params.__set_deltalake_column_mapping_mode(TDeltaLakeColumnMappingMode::NONE);
    scan_params.__set_enable_mapping_timestamp_tz(true);
    auto instant = DataTypeFactory::instance().create_data_type(TYPE_TIMESTAMPTZ, false, 0, 6);
    columns = {typed_column(1, "ts", instant), typed_column(2, "wall", create_datetimev2(6)),
               typed_column(3, "part", instant), typed_column(4, "_commit_timestamp", instant)};
    columns[2].is_partition_key = true;
    columns[3].is_synthesized = true;
    std::vector<ColumnDefinition> fields {
            typed_column(2, "TS", create_datetimev2(6)),
            typed_column(1, "wall", create_datetimev2(6)),
            typed_column(3, "part", create_datetimev2(6)),
            typed_column(4, "_commit_timestamp", create_datetimev2(6))};
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    ASSERT_TRUE(reader.annotate_file_schema(&fields).ok());
    EXPECT_TRUE(remove_nullable(fields[0].type)->equals(*instant));
    for (size_t i = 1; i < fields.size(); ++i) {
        EXPECT_FALSE(fields[i].timestamp_is_adjusted_to_utc.has_value());
        EXPECT_EQ(remove_nullable(fields[i].type)->get_primitive_type(), TYPE_DATETIMEV2);
    }
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, TimestampNtzPreservesWallClockAcrossSessionZones) {
    columns = {typed_column(0, "tsntz", std::make_shared<DataTypeDateTimeV2>(6))};
    for (const auto* zone : {"UTC", "Asia/Shanghai", "America/Los_Angeles"}) {
        state.set_timezone(zone);
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        ASSERT_TRUE(reader.prepare_split(split(table_params(),
                                               "part-00000-6240e68e-2304-449a-a1e6-0e24866d3508."
                                               "c000.snappy.parquet"))
                            .ok());
        std::vector<std::vector<std::string>> rows;
        read_strings(&reader, &rows);
        ASSERT_EQ(rows.size(), 1);
        EXPECT_EQ(rows[0][0], "2021-11-18 02:30:00.123456");
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, DiskVectorCacheAvoidsSecondRead) {
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    auto options = split(table_params(disk_dv(2)));
    ASSERT_TRUE(reader._parse_delete_predicates(options).ok());
    EXPECT_EQ(profile.get_counter("DeletionVectorDecodedCacheMissCount")->value(), 1);
    FailDeletionVectorIO fail_io;
    ASSERT_TRUE(reader._parse_delete_predicates(options).ok());
    EXPECT_EQ(profile.get_counter("DeletionVectorDecodedCacheHitCount")->value(), 1);
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, DeletionVectorsUseFileGlobalPositionsAcrossByteRanges) {
    const auto path = (std::filesystem::path(std::getenv("ROOT")) /
                       "be/ut_build_ASAN/deltalake_multiple_ranges.parquet")
                              .string();
    arrow::Int64Builder builder;
    for (int64_t id = 0; id < 30; ++id) {
        ASSERT_TRUE(builder.Append(id).ok());
    }
    std::shared_ptr<arrow::Array> ids;
    ASSERT_TRUE(builder.Finish(&ids).ok());
    auto table = arrow::Table::Make(arrow::schema({arrow::field("id", arrow::int64())}), {ids});
    auto output = arrow::io::FileOutputStream::Open(path);
    ASSERT_TRUE(output.ok()) << output.status();
    ::parquet::WriterProperties::Builder properties;
    properties.disable_dictionary();
    ASSERT_TRUE(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *output, 5,
                                             properties.build())
                        .ok());
    ASSERT_TRUE((*output)->Close().ok());
    const auto metadata = ::parquet::ParquetFileReader::OpenFile(path)->metadata();
    ASSERT_EQ(metadata->num_row_groups(), 6);

    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    for (const auto& dv : {disk_dv(2), inline_dv(2)}) {
        for (int group = 0; group < metadata->num_row_groups(); ++group) {
            SCOPED_TRACE(group);
            const auto chunk = metadata->RowGroup(group)->ColumnChunk(0);
            auto options = split(table_params(dv), path.c_str());
            options.current_range.__set_start_offset(chunk->data_page_offset());
            options.current_range.__set_size(chunk->total_compressed_size());
            ASSERT_TRUE(reader.prepare_split(options).ok());
            std::vector<std::optional<int64_t>> actual;
            read(&reader, &actual);
            std::vector<std::optional<int64_t>> expected;
            for (int64_t id = group * 5; id < (group + 1) * 5; ++id) {
                if (id != 0 && id != 7 && id != 14) {
                    expected.emplace_back(id);
                }
            }
            EXPECT_EQ(actual, expected);
        }
    }
    EXPECT_EQ(profile.get_counter("DeletionVectorDecodedCacheMissCount")->value(), 2);
    EXPECT_EQ(profile.get_counter("DeletionVectorDecodedCacheHitCount")->value(), 10);
    auto changes = table_params(inline_dv(2));
    TDeltaLakeCdfDesc cdf;
    cdf.__set_commit_version(3);
    cdf.__set_commit_timestamp_millis(1000);
    cdf.__set_constant_change_type("delete");
    cdf.__set_base_deletion_vector(inline_dv(0));
    cdf.__set_row_filter_mode(TDeltaLakeCdfRowFilterMode::KEEP_DELETION_VECTOR_DIFF);
    changes.deltalake_params.__set_cdf(cdf);
    std::vector<std::optional<int64_t>> changed_ids;
    for (int group = 0; group < metadata->num_row_groups(); ++group) {
        const auto chunk = metadata->RowGroup(group)->ColumnChunk(0);
        auto options = split(changes, path.c_str());
        options.current_range.__set_start_offset(chunk->data_page_offset());
        options.current_range.__set_size(chunk->total_compressed_size());
        ASSERT_TRUE(reader.prepare_split(options).ok());
        read(&reader, &changed_ids);
    }
    EXPECT_EQ(changed_ids, (std::vector<std::optional<int64_t>> {7, 14}));
    ASSERT_TRUE(reader.close().ok());

    // A position-only DELETE does not read a user column to carry row counts.
    project_position();
    deltalake::DeltaReader target;
    ASSERT_TRUE(init(&target).ok());
    target.set_batch_size(2);
    for (int group = metadata->num_row_groups() - 1; group >= 0; --group) {
        const auto chunk = metadata->RowGroup(group)->ColumnChunk(0);
        auto params = table_params(disk_dv(2));
        const std::string log_path = "p=a%2Fb/part%20one.parquet";
        params.deltalake_params.__set_original_file_path(log_path);
        auto options = split(params, path.c_str());
        options.current_range.__set_start_offset(chunk->data_page_offset());
        options.current_range.__set_size(chunk->total_compressed_size());
        ASSERT_TRUE(target.prepare_split(options).ok());
        std::vector<int64_t> expected;
        for (int64_t id = 5 * group; id < 5 * (group + 1); ++id) {
            if (id != 0 && id != 7 && id != 14) {
                expected.push_back(id);
            }
        }
        check_positions(target, log_path, expected);
    }
    ASSERT_TRUE(target.close().ok());
}

TEST_F(DeltaReaderTest, TrackedLocatorKeepsPhysicalOffsetsAndReadsMaterializedIdsAcrossSplits) {
    const auto path = (std::filesystem::path(std::getenv("ROOT")) /
                       "be/ut_build_ASAN/deltalake_tracked_locator.parquet")
                              .string();
    arrow::Int64Builder data;
    arrow::Int64Builder hidden;
    for (int64_t row = 0; row < 15; ++row) {
        ASSERT_TRUE(data.Append(1000 + row).ok());
        ASSERT_TRUE((row % 2 ? hidden.Append(200 + row) : hidden.AppendNull()).ok());
    }
    std::shared_ptr<arrow::Array> ids;
    std::shared_ptr<arrow::Array> stable;
    ASSERT_TRUE(data.Finish(&ids).ok());
    ASSERT_TRUE(hidden.Finish(&stable).ok());
    auto table = arrow::Table::Make(arrow::schema({arrow::field("id", arrow::int64()),
                                                   arrow::field("_stable", arrow::int64())}),
                                    {ids, stable});
    auto output = arrow::io::FileOutputStream::Open(path);
    ASSERT_TRUE(output.ok()) << output.status();
    ::parquet::WriterProperties::Builder properties;
    properties.disable_dictionary();
    ASSERT_TRUE(::parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *output, 5,
                                             properties.build())
                        .ok());
    ASSERT_TRUE((*output)->Close().ok());
    const auto metadata = ::parquet::ParquetFileReader::OpenFile(path)->metadata();
    ASSERT_EQ(metadata->num_row_groups(), 3);

    project_position(true);
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    reader.set_batch_size(2);
    auto params = table_params(inline_dv(2));
    params.__set_table_format_type("deltalake");
    auto& desc = params.deltalake_params;
    desc.__set_original_file_path("p=old/part%201.parquet");
    desc.__set_base_row_id(1LL << 40);
    desc.__set_materialized_row_id_column_name("_stable");
    for (int group : {2, 0, 1}) {
        auto options = split(params, path.c_str());
        const auto chunk = metadata->RowGroup(group)->ColumnChunk(0);
        options.current_range.__set_start_offset(chunk->data_page_offset());
        options.current_range.__set_size(chunk->total_compressed_size());
        ASSERT_TRUE(reader.prepare_split(options).ok());
        std::vector<int64_t> old;
        std::vector<int64_t> expected;
        for (int row = group * 5; row < (group + 1) * 5; ++row) {
            if (row != 0 && row != 7 && row != 14) {
                old.push_back(row);
                expected.push_back(row % 2 ? 200 + row : desc.base_row_id + row);
            }
        }
        check_positions(reader, desc.original_file_path, old, expected);
    }
    // The next file has no materialized column. Its ordinal must not leak across files.
    desc.__set_original_file_path("p=new/b.parquet");
    desc.__set_base_row_id(500);
    desc.__isset.deletion_vector = false;
    ASSERT_TRUE(reader.prepare_split(split(params)).ok());
    std::vector<int64_t> positions(50);
    std::vector<int64_t> expected(50);
    std::iota(positions.begin(), positions.end(), 0);
    std::iota(expected.begin(), expected.end(), 500);
    check_positions(reader, desc.original_file_path, positions, expected);
    ASSERT_TRUE(reader.close().ok());
    std::filesystem::remove(path);
}

TEST_F(DeltaReaderTest, RejectsIncompleteOrOverflowingTrackedLocator) {
    project_position(true);
    for (auto base : {int64_t(-1), int64_t(0), std::numeric_limits<int64_t>::max()}) {
        SCOPED_TRACE(base);
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        auto params = table_params();
        params.__set_table_format_type("deltalake");
        params.deltalake_params.__set_original_file_path("bad.parquet");
        params.deltalake_params.__set_base_row_id(base);
        if (base != 0) {
            params.deltalake_params.__set_materialized_row_id_column_name("_stable");
        }
        auto status = reader.prepare_split(split(params));
        if (status.ok()) {
            bool eos = false;
            Block block;
            block.insert({columns[0].type->create_column(), columns[0].type, columns[0].name});
            status = reader.get_block(&block, &eos);
        }
        const auto* error = base > 0 ? "Invalid Delta row ID" : "Missing Delta row tracking";
        EXPECT_NE(status.to_string().find(error), std::string::npos) << status;
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, DeleteLocatorRequiresLogPathAndResetsAcrossFiles) {
    project_position();
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    reader.set_batch_size(3);
    std::vector<int64_t> expected(50);
    std::iota(expected.begin(), expected.end(), 0);
    for (const auto* log_path : {"p=a%20b/one.parquet", "p=a%2520b/two.parquet"}) {
        auto params = table_params();
        params.deltalake_params.__set_original_file_path(log_path);
        ASSERT_TRUE(reader.prepare_split(split(params)).ok());
        check_positions(reader, log_path, expected);
    }
    auto bad = table_params();
    auto status = reader.prepare_split(split(bad));
    if (status.ok()) {
        bool eos = false;
        Block block;
        block.insert({columns[0].type->create_column(), columns[0].type, columns[0].name});
        status = reader.get_block(&block, &eos);
    }
    EXPECT_NE(status.to_string().find("Missing Delta DELETE log path"), std::string::npos)
            << status;
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, RejectsEmptyLogPathAndLogPathWithoutLocator) {
    for (bool locator : {false, true}) {
        if (locator) {
            project_position();
        }
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        auto params = table_params();
        params.deltalake_params.__set_original_file_path(locator ? "" : "part.parquet");
        ASSERT_TRUE(reader.prepare_split(split(params)).ok());
        Block block;
        block.insert({columns[0].type->create_column(), columns[0].type, columns[0].name});
        bool eos = false;
        auto status = reader.get_block(&block, &eos);
        EXPECT_NE(status.to_string().find("Invalid Delta DELETE row locator"), std::string::npos)
                << status;
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, MissingPhysicalColumnNamedLikeLocatorDoesNotRequireLogPath) {
    // An older file may predate a user column with the reserved name.
    columns = {table_column(1, BeConsts::ICEBERG_ROWID_COL)};
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    ASSERT_TRUE(reader.prepare_split(split(table_params())).ok());
    std::vector<std::optional<int64_t>> values;
    read(&reader, &values);
    EXPECT_EQ(values, std::vector<std::optional<int64_t>>(50, std::nullopt));
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, ReadsUnannotatedVariantsAcrossSplitsWithColumnMappingAndDeletes) {
    for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::NAME,
                      TDeltaLakeColumnMappingMode::ID}) {
        SCOPED_TRACE(mode);
        const bool mapped = mode != TDeltaLakeColumnMappingMode::NONE;
        const std::string logical_name = mapped ? "renamed" : "v";
        scan_params.__set_deltalake_column_mapping_mode(mode);
        if (mapped) {
            scan_params.__set_current_schema_id(0);
            scan_params.__set_history_schema_info({schema(0, {schema_field(logical_name, 7)}),
                                                   schema(1, {schema_field("v", 7)})});
        }
        columns = {typed_column(7, logical_name, std::make_shared<DataTypeVariantV2>())};
        deltalake::DeltaReader reader;
        ASSERT_TRUE(init(&reader).ok());
        const std::optional<int64_t> file_schema =
                mapped ? std::optional<int64_t>(1) : std::nullopt;
        // The Variant's file-local ordinal changes between these two files. The second split
        // also deletes its first row, so both the fresh override and the base delete filter are required.
        ASSERT_TRUE(reader.prepare_split(split(table_params(std::nullopt, file_schema),
                                               "variant-plain.parquet"))
                            .ok());
        std::vector<std::vector<std::string>> rows;
        read_strings(&reader, &rows);
        ASSERT_TRUE(reader.prepare_split(split(table_params(inline_dv(0), file_schema),
                                               "variant-shredded.parquet"))
                            .ok());
        read_strings(&reader, &rows);
        EXPECT_EQ(rows,
                  (std::vector<std::vector<std::string>> {
                          {R"({"a":1,"b":"one"})"}, {R"([1,"x"])"}, {R"({"a":3,"b":"three"})"}}));
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, ReadsVariantsInsideContainersWithoutReinterpretingOrdinaryStructs) {
    for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::NAME,
                      TDeltaLakeColumnMappingMode::ID}) {
        SCOPED_TRACE(mode);
        scan_params.__set_deltalake_column_mapping_mode(mode);
        const bool mapped = mode != TDeltaLakeColumnMappingMode::NONE;
        if (mapped) {
            scan_params.__set_current_schema_id(0);
            scan_params.__set_history_schema_info({schema(
                    0, {struct_field("box", 8, {schema_field("inner", 9)}), schema_field("arr", 10),
                        schema_field("m", 11),
                        struct_field("ordinary", 12,
                                     {schema_field("metadata", 13), schema_field("value", 14)})})});
        }
        const std::optional<int64_t> file_schema =
                mapped ? std::optional<int64_t>(0) : std::nullopt;
        auto variant = make_nullable(std::make_shared<DataTypeVariantV2>());
        auto string = make_nullable(std::make_shared<DataTypeString>());
        columns = {typed_column(8, "box",
                                std::make_shared<DataTypeStruct>(DataTypes {variant},
                                                                 Strings {"inner"})),
                   typed_column(10, "arr", std::make_shared<DataTypeArray>(variant)),
                   typed_column(11, "m", std::make_shared<DataTypeMap>(string, variant)),
                   typed_column(12, "ordinary",
                                std::make_shared<DataTypeStruct>(DataTypes {string, string},
                                                                 Strings {"metadata", "value"}))};
        deltalake::DeltaReader reader;
        for (auto& column : columns) {
            ProjectedColumnBuildContext context {.scan_params = &scan_params};
            ASSERT_TRUE(
                    reader.annotate_projected_column(TFileScanSlotInfo {}, &context, &column).ok());
            ASSERT_TRUE(AccessPathParser::build_nested_children(
                                &column, std::vector<TColumnAccessPath> {},
                                context.schema_column ? &*context.schema_column : nullptr, false,
                                reader.uses_field_id_access_paths())
                                .ok());
        }
        ASSERT_TRUE(init(&reader).ok());
        std::vector<std::string> actual;
        for (const char* file : {"variant-plain.parquet", "variant-shredded.parquet"}) {
            ASSERT_TRUE(reader.prepare_split(split(table_params(std::nullopt, file_schema), file))
                                .ok());
            bool eos = false;
            while (!eos) {
                Block block;
                for (const auto& column : columns) {
                    block.insert({column.type->create_column(), column.type, column.name});
                }
                auto status = reader.get_block(&block, &eos);
                ASSERT_TRUE(status.ok()) << status;
                auto nested = [&](size_t index) -> const IColumn& {
                    return assert_cast<const ColumnNullable&>(*block.get_by_position(index).column)
                            .get_nested_column();
                };
                for (size_t row = 0; row < block.rows(); ++row) {
                    const auto& inner = assert_cast<const ColumnStruct&>(nested(0)).get_column(0);
                    const auto& array = assert_cast<const ColumnArray&>(nested(1));
                    const auto& map = assert_cast<const ColumnMap&>(nested(2));
                    actual.push_back(variant->to_string(inner, row));
                    EXPECT_EQ(variant->to_string(array.get_data(), array.offset_at(row)),
                              actual.back());
                    EXPECT_EQ(variant->to_string(map.get_values(), map.offset_at(row)),
                              actual.back());
                    const auto& ordinary = assert_cast<const ColumnStruct&>(nested(3));
                    EXPECT_EQ(string->to_string(ordinary.get_column(0), row), "m");
                    EXPECT_EQ(string->to_string(ordinary.get_column(1), row), "v");
                }
            }
        }
        EXPECT_EQ(actual,
                  (std::vector<std::string> {R"({"a":1,"b":"one"})", R"([1,"x"])",
                                             R"({"a":2,"b":"typed"})", R"({"a":3,"b":"three"})"}));
        ASSERT_TRUE(reader.close().ok());
    }
}

TEST_F(DeltaReaderTest, NameMappingRestoresTheNestedFileTimestampType) {
    auto instant = schema_field("ts", 7);
    instant.field_ptr->__set_timestamp_is_adjusted_to_utc(true);
    scan_params.__set_deltalake_column_mapping_mode(TDeltaLakeColumnMappingMode::NAME);
    scan_params.__set_current_schema_id(0);
    scan_params.__set_history_schema_info({schema(0, {struct_field("s", 1, {instant})})});
    auto ts = typed_column(7, "ts", create_datetimev2(6));
    auto root = typed_column(1, "s",
                             std::make_shared<DataTypeStruct>(DataTypes {ts.type}, Strings {"ts"}));
    root.children = {ts};
    std::vector<ColumnDefinition> file_schema {root};
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    reader._split_schema_id = 0;
    ASSERT_TRUE(reader.annotate_file_schema(&file_schema).ok());
    const auto& type = assert_cast<const DataTypeStruct&>(*remove_nullable(file_schema[0].type));
    EXPECT_EQ(remove_nullable(type.get_element(0))->get_primitive_type(), TYPE_TIMESTAMPTZ);
    EXPECT_TRUE(type.get_element(0)->equals(*file_schema[0].children[0].type));
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, NamePathsKeepScalarSlotTypesWhenDictionaryCarriesOnlyIdentity) {
    auto& factory = DataTypeFactory::instance();
    Strings names {"n", "price", "instant", "wall", "bytes", "text"};
    DataTypes types {factory.create_data_type(TYPE_INT, true),
                     factory.create_data_type(TYPE_DECIMAL64, true, 15, 4),
                     factory.create_data_type(TYPE_TIMESTAMPTZ, true, 0, 6),
                     factory.create_data_type(TYPE_DATETIMEV2, true, 0, 6),
                     factory.create_data_type(TYPE_VARBINARY, true),
                     factory.create_data_type(TYPE_STRING, true)};
    std::vector<schema::external::TFieldPtr> fields;
    for (size_t i = 0; i < names.size(); ++i) {
        fields.push_back(schema_field(names[i], static_cast<int>(i) + 7));
    }
    scan_params.__set_current_schema_id(0);
    scan_params.__set_history_schema_info({schema(0, {struct_field("s", 1, fields)})});
    deltalake::DeltaReader reader;
    ASSERT_FALSE(reader.uses_field_id_access_paths());
    for (size_t i = 0; i < names.size(); ++i) {
        auto column = typed_column(1, "s", std::make_shared<DataTypeStruct>(types, names));
        ProjectedColumnBuildContext context {.scan_params = &scan_params};
        ASSERT_TRUE(reader.annotate_projected_column(TFileScanSlotInfo {}, &context, &column).ok());
        ASSERT_TRUE(context.schema_column.has_value());
        TDataAccessPath data;
        data.__set_path({"s", names[i]});
        TColumnAccessPath path;
        path.__set_type(TAccessPathType::DATA);
        path.__set_data_access_path(data);
        ASSERT_TRUE(AccessPathParser::build_nested_children(&column, {path},
                                                            &*context.schema_column, false,
                                                            reader.uses_field_id_access_paths())
                            .ok());
        ASSERT_EQ(column.children.size(), 1);
        EXPECT_TRUE(column.children[0].type->equals(*types[i])) << names[i];
        EXPECT_EQ(column.children[0].get_identifier_field_id(), static_cast<int>(i) + 7);
    }
}

TEST_F(DeltaReaderTest, MapsPhysicalNameToRenamedLogicalColumn) {
    columns = {table_column(7, "renamed")};
    scan_params.__set_deltalake_column_mapping_mode(TDeltaLakeColumnMappingMode::NAME);
    scan_params.__set_current_schema_id(42);
    scan_params.__set_history_schema_info({schema(42, {schema_field("id", 7)})});
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    ASSERT_TRUE(reader.prepare_split(split(table_params(std::nullopt, 42))).ok());
    EXPECT_EQ(reader.mapping_mode(), TableColumnMappingMode::BY_FIELD_ID);
    std::vector<std::optional<int64_t>> ids;
    read(&reader, &ids);
    ASSERT_EQ(ids.size(), 50);
    for (int64_t i = 0; i < 50; ++i) {
        EXPECT_EQ(ids[i], i);
    }
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, RejectsUntaggedParquetFileInIdMode) {
    columns = {table_column(7, "id")};
    scan_params.__set_deltalake_column_mapping_mode(TDeltaLakeColumnMappingMode::ID);
    scan_params.__set_current_schema_id(42);
    scan_params.__set_history_schema_info({schema(42, {schema_field("id", 7)})});
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    ASSERT_TRUE(reader.prepare_split(split(table_params(std::nullopt, 42))).ok());
    Block block;
    block.insert({columns[0].type->create_column(), columns[0].type, columns[0].name});
    bool eos = false;
    const auto status = reader.get_block(&block, &eos);
    EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
    EXPECT_NE(status.to_string().find(DATA_FILE), std::string::npos) << status;
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, ReadsSparkFieldIdsAfterRootAndNestedRenames) {
    scan_params.__set_deltalake_column_mapping_mode(TDeltaLakeColumnMappingMode::ID);
    auto leaf = typed_column(16, "renamed_leaf", std::make_shared<DataTypeInt32>());
    auto inner = typed_column(
            15, "renamed_inner",
            std::make_shared<DataTypeStruct>(DataTypes {leaf.type}, Strings {leaf.name}));
    inner.children = {leaf};
    auto outer = typed_column(
            13, "renamed_outer",
            std::make_shared<DataTypeStruct>(DataTypes {inner.type}, Strings {inner.name}));
    outer.children = {inner};
    columns = {table_column(4, "renamed_long"), outer};
    auto physical_inner = schema_field("col-94e598c8-0480-4710-a288-fc332ed449de", 15);
    schema::external::TStructField inner_fields;
    inner_fields.__set_fields({schema_field("col-75cd857b-0152-438b-a0b3-43db0d4daa55", 16)});
    physical_inner.field_ptr->nestedField.__set_struct_field(inner_fields);
    physical_inner.field_ptr->__isset.nestedField = true;
    auto physical_outer = schema_field("col-ee8dc621-b36b-4784-bdb5-26c5c364e254", 13);
    schema::external::TStructField outer_fields;
    outer_fields.__set_fields({physical_inner});
    physical_outer.field_ptr->nestedField.__set_struct_field(outer_fields);
    physical_outer.field_ptr->__isset.nestedField = true;
    scan_params.__set_current_schema_id(42);
    scan_params.__set_history_schema_info({schema(
            42, {schema_field("col-b55a2771-5f84-432a-9fe4-39e1ec1edfd7", 4), physical_outer})});
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    ASSERT_TRUE(
            reader
                    .prepare_split(split(
                            table_params(std::nullopt, 42),
                            "part-00000-37fc7686-b5a9-432d-8cdc-8caa8cf999e5-c000.snappy.parquet"))
                    .ok());
    std::vector<int64_t> values;
    bool eos = false;
    while (!eos) {
        Block block;
        for (const auto& column : columns) {
            block.insert({column.type->create_column(), column.type, column.name});
        }
        const auto status = reader.get_block(&block, &eos);
        ASSERT_TRUE(status.ok()) << status;
        const auto& outer_column =
                assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& inner_column = assert_cast<const ColumnNullable&>(
                assert_cast<const ColumnStruct&>(outer_column.get_nested_column()).get_column(0));
        const auto& leaf_column = assert_cast<const ColumnNullable&>(
                assert_cast<const ColumnStruct&>(inner_column.get_nested_column()).get_column(0));
        const auto& long_column =
                assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
        for (size_t row = 0; row < block.rows(); ++row) {
            EXPECT_FALSE(outer_column.is_null_at(row));
            EXPECT_FALSE(inner_column.is_null_at(row));
            EXPECT_FALSE(leaf_column.is_null_at(row));
            EXPECT_FALSE(long_column.is_null_at(row));
            const auto value = assert_cast<const ColumnInt64&>(long_column.get_nested_column())
                                       .get_element(row);
            EXPECT_EQ(assert_cast<const ColumnInt32&>(leaf_column.get_nested_column())
                              .get_element(row),
                      value);
            values.push_back(value);
        }
    }
    EXPECT_EQ(values, (std::vector<int64_t> {0, 4}));
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, ReaddedNameDoesNotReadDroppedColumn) {
    columns = {table_column(8, "id")};
    scan_params.__set_current_schema_id(42);
    scan_params.__set_history_schema_info({schema(42, {schema_field("id", 7)})});
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    ASSERT_TRUE(reader.prepare_split(split(table_params(std::nullopt, 42))).ok());
    std::vector<std::optional<int64_t>> ids;
    read(&reader, &ids);
    ASSERT_EQ(ids.size(), 50);
    for (const auto& id : ids) {
        EXPECT_FALSE(id.has_value());
    }
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, ResolvesConflictingNestedFieldIdsByTableMode) {
    auto parent = schema_field("physical_parent", 10);
    schema::external::TStructField children;
    children.__set_fields({schema_field("physical_child", 11)});
    parent.field_ptr->nestedField.__set_struct_field(children);
    parent.field_ptr->__isset.nestedField = true;
    scan_params.__set_current_schema_id(42);
    scan_params.__set_history_schema_info({schema(42, {parent})});
    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    reader._split_schema_id = 42;
    auto by_name = table_column(3, "physical_child");
    auto by_id = table_column(11, "old_child");
    auto file_parent =
            typed_column(10, "physical_parent",
                         std::make_shared<DataTypeStruct>(DataTypes {by_name.type, by_id.type},
                                                          Strings {by_name.name, by_id.name}));
    file_parent.children = {by_name, by_id};
    std::vector<ColumnDefinition> name_schema {file_parent};
    scan_params.__set_deltalake_column_mapping_mode(TDeltaLakeColumnMappingMode::NAME);
    ASSERT_TRUE(reader.annotate_file_schema(&name_schema).ok());
    EXPECT_EQ(name_schema[0].children[0].get_identifier_field_id(), 11);
    EXPECT_FALSE(name_schema[0].children[1].has_identifier_field_id());

    std::vector<ColumnDefinition> id_schema {file_parent};
    scan_params.__set_deltalake_column_mapping_mode(TDeltaLakeColumnMappingMode::ID);
    ASSERT_TRUE(reader.annotate_file_schema(&id_schema).ok());
    EXPECT_EQ(id_schema[0].children[0].get_identifier_field_id(), 3);
    EXPECT_EQ(id_schema[0].children[1].get_identifier_field_id(), 11);
    ASSERT_TRUE(reader.close().ok());
}

TEST_F(DeltaReaderTest, MaterializesDistributedOptimizeRowTrackingWithDeletionVectors) {
    auto row_id_col = table_column(-1, std::string(deltalake::DeltaReader::REWRITE_ROW_ID_COL));
    row_id_col.is_synthesized = true;
    auto row_ver_col =
            table_column(-1, std::string(deltalake::DeltaReader::REWRITE_ROW_VERSION_COL));
    row_ver_col.is_synthesized = true;
    columns = {table_column(0, "id"), row_id_col, row_ver_col};

    std::map<std::string, std::string> props;
    props[std::string(deltalake::DeltaReader::REWRITE_VERSION_COL_KEY)] = "_row-commit-version-col";
    props[std::string(deltalake::DeltaReader::REWRITE_DEFAULT_VERSION_PREFIX) + DATA_FILE] = "42";
    scan_params.__set_properties(props);

    auto format_desc = table_params(inline_dv(0));
    format_desc.deltalake_params.__set_original_file_path(DATA_FILE);
    format_desc.deltalake_params.__set_base_row_id(1000);
    format_desc.deltalake_params.__set_materialized_row_id_column_name("_row-id-col");

    deltalake::DeltaReader reader;
    ASSERT_TRUE(init(&reader).ok());
    ASSERT_TRUE(reader.prepare_split(split(format_desc)).ok());

    std::vector<std::vector<std::string>> rows;
    read_strings(&reader, &rows);
    // DV_FILES[0] deletes physical position 0, so 49 surviving rows start at physical position 1.
    ASSERT_EQ(rows.size(), 49);
    EXPECT_EQ(rows.front()[1], "1001");
    EXPECT_EQ(rows.front()[2], "42");
    EXPECT_EQ(rows.back()[1], "1049");
    EXPECT_EQ(rows.back()[2], "42");
    ASSERT_TRUE(reader.close().ok());
}

TEST(DeltaDeletionVectorTest, ReadsPortableSparkVectorsAndRejectsCorruption) {
    for (size_t i = 0; i < 3; ++i) {
        const auto file = read_fixture(DV_FILES[i]);
        ASSERT_EQ(file.size(), 43 + i * 2);
        const auto framed = file.substr(1);
        DeletionVector bitmap;
        ASSERT_TRUE(
                decode_iceberg_deletion_vector_buffer(framed.data(), framed.size(), &bitmap).ok());
        ASSERT_EQ(bitmap.cardinality(), i + 1);
        for (size_t n = 0; n <= i; ++n) {
            EXPECT_TRUE(bitmap.contains(static_cast<uint64_t>(n * 7)));
        }
        for (size_t offset : {size_t {0}, size_t {4}, framed.size() - 1}) {
            auto corrupt = framed;
            corrupt[offset] ^= 1;
            DeletionVector rejected;
            auto status = decode_iceberg_deletion_vector_buffer(corrupt.data(), corrupt.size(),
                                                                &rejected);
            EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
            EXPECT_TRUE(rejected.isEmpty());
        }
        DeletionVector inline_bitmap;
        const auto payload = framed.substr(4, framed.size() - 8);
        ASSERT_TRUE(decode_portable_deletion_vector_payload(payload.data(), payload.size(),
                                                            &inline_bitmap)
                            .ok());
        EXPECT_EQ(inline_bitmap, bitmap);
    }
}

TEST(DeltaDeletionVectorTest, RejectsInvalidInlineAndDiskDescriptors) {
    deltalake::DeltaReader reader;
    DeleteFileDesc desc;
    bool has_delete = false;
    auto dv = inline_dv(0);
    dv.__set_size_in_bytes(dv.size_in_bytes + 1);
    EXPECT_TRUE(reader._parse_deletion_vector_file(table_params(dv), &desc, &has_delete)
                        .is<ErrorCode::DATA_QUALITY_ERROR>());
    EXPECT_FALSE(has_delete);
    dv = disk_dv(0);
    dv.__set_cardinality(-1);
    EXPECT_TRUE(reader._parse_deletion_vector_file(table_params(dv), &desc, &has_delete)
                        .is<ErrorCode::DATA_QUALITY_ERROR>());
    size_t bytes = 0;
    EXPECT_TRUE(validate_delta_deletion_vector_read_range(-1, 34, bytes)
                        .is<ErrorCode::DATA_QUALITY_ERROR>());
    EXPECT_TRUE(validate_delta_deletion_vector_read_range(0, -1, bytes)
                        .is<ErrorCode::DATA_QUALITY_ERROR>());
    EXPECT_TRUE(validate_delta_deletion_vector_read_range(std::numeric_limits<int64_t>::max(), 34,
                                                          bytes)
                        .is<ErrorCode::DATA_QUALITY_ERROR>());
    EXPECT_TRUE(
            validate_delta_deletion_vector_read_range(0, std::numeric_limits<int32_t>::max(), bytes)
                    .is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
    ASSERT_TRUE(validate_delta_deletion_vector_read_range(1, 34, bytes).ok());
    EXPECT_EQ(bytes, 42);
}

TEST(DeltaDeletionVectorTest, CacheKeysDistinguishRangesAndInlinePayloads) {
    deltalake::DeltaReader reader;
    auto dv = disk_dv(0);
    DeleteFileDesc first;
    bool has_delete;
    ASSERT_TRUE(reader._parse_deletion_vector_file(table_params(dv), &first, &has_delete).ok());
    EXPECT_TRUE(has_delete);
    for (int field = 0; field < 2; ++field) {
        auto other = dv;
        if (field == 0) {
            other.__set_offset(2);
        } else {
            other.__set_size_in_bytes(36);
        }
        DeleteFileDesc changed;
        ASSERT_TRUE(reader._parse_deletion_vector_file(table_params(other), &changed, &has_delete)
                            .ok());
        EXPECT_NE(first.key, changed.key);
    }
    DeleteFileDesc inline_first;
    DeleteFileDesc inline_second;
    ASSERT_TRUE(reader._parse_deletion_vector_file(table_params(inline_dv(0)), &inline_first,
                                                   &has_delete)
                        .ok());
    ASSERT_TRUE(reader._parse_deletion_vector_file(table_params(inline_dv(1)), &inline_second,
                                                   &has_delete)
                        .ok());
    EXPECT_NE(first.key, inline_first.key);
    EXPECT_NE(inline_first.key, inline_second.key);
}

} // namespace
} // namespace doris::format
