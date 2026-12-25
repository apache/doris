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

#include "format_v2/table/hive_reader.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "format_v2/column_data.h"
#include "format_v2/column_mapper.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"

namespace doris::format::hive {
namespace {

#ifdef NDEBUG
template <typename Reader>
constexpr bool hive_has_projection_validation =
        requires(const Reader& reader, const ProjectedColumnBuildContext& context) {
            reader.validate_projected_columns(context);
        };

static_assert(!hive_has_projection_validation<TableReader>);
static_assert(!hive_has_projection_validation<HiveReader>);
#endif

ColumnDefinition table_column(const std::string& name, DataTypePtr type) {
    ColumnDefinition column;
    column.identifier = Field::create_field<TYPE_STRING>(name);
    column.name = name;
    column.type = std::move(type);
    return column;
}

ColumnDefinition file_column(const std::string& name, DataTypePtr type, int32_t local_id) {
    ColumnDefinition column;
    column.local_id = local_id;
    column.name = name;
    column.type = std::move(type);
    return column;
}

Status init_hive_reader(FileFormat format, TFileScanRangeParams* params, RuntimeState* state,
                        RuntimeProfile* profile, HiveReader* reader,
                        std::vector<ColumnDefinition> projected_columns) {
    return reader->init({
            .projected_columns = std::move(projected_columns),
            .conjuncts = {},
            .format = format,
            .scan_params = params,
            .io_ctx = nullptr,
            .runtime_state = state,
            .scanner_profile = profile,
    });
}

Status init_hive_reader(FileFormat format, TFileScanRangeParams* params, RuntimeState* state,
                        RuntimeProfile* profile, HiveReader* reader) {
    return init_hive_reader(format, params, state, profile, reader,
                            {table_column("id", std::make_shared<DataTypeInt32>()),
                             table_column("name", std::make_shared<DataTypeString>())});
}

bool has_name_mapping(const ColumnDefinition& column, const std::string& name) {
    return std::ranges::find(column.name_mapping, name) != column.name_mapping.end();
}

class HiveV2ReaderTest : public testing::Test {
public:
    HiveV2ReaderTest() : state(query_options, query_globals), profile("hive_v2_reader_test") {}

protected:
    TQueryOptions query_options;
    TQueryGlobals query_globals;
    RuntimeState state;
    RuntimeProfile profile;
};

// Scenario: Hive tables using OpenCSVSerde are planned as table_format=hive with CSV file format.
// HiveReader must allow that file format so TableReader can create the v2 CsvReader.
TEST_F(HiveV2ReaderTest, InitSupportsCsvFileFormat) {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_CSV_PLAIN);
    HiveReader reader;

    ASSERT_TRUE(init_hive_reader(FileFormat::CSV, &params, &state, &profile, &reader).ok());
    EXPECT_EQ(reader.mapping_mode(), TableColumnMappingMode::BY_NAME);
}

// Scenario: Hive text files also synthesize a file-local schema from FE slots, so they should use
// name mapping at the table-reader layer while TextReader consumes column_idxs for field ordinals.
TEST_F(HiveV2ReaderTest, InitSupportsTextFileFormat) {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_TEXT);
    HiveReader reader;

    ASSERT_TRUE(init_hive_reader(FileFormat::TEXT, &params, &state, &profile, &reader).ok());
    EXPECT_EQ(reader.mapping_mode(), TableColumnMappingMode::BY_NAME);
}

// Scenario: Hive JSON files also synthesize a file-local schema from FE slots, so they should use
// name mapping at the table-reader layer while JsonReader consumes JSON attributes.
TEST_F(HiveV2ReaderTest, InitSupportsJsonFileFormat) {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_JSON);
    HiveReader reader;

    ASSERT_TRUE(init_hive_reader(FileFormat::JSON, &params, &state, &profile, &reader).ok());
    EXPECT_EQ(reader.mapping_mode(), TableColumnMappingMode::BY_NAME);
}

TEST_F(HiveV2ReaderTest, MappingModeUsesInitializedFormat) {
    query_options.hive_parquet_use_column_names = false;
    query_options.hive_orc_use_column_names = true;
    state.set_query_options(query_options);

    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_PARQUET);
    HiveReader reader;

    ASSERT_TRUE(init_hive_reader(FileFormat::PARQUET, &params, &state, &profile, &reader).ok());
    EXPECT_EQ(reader.mapping_mode(), TableColumnMappingMode::BY_INDEX);

    SplitReadOptions parquet_split;
    parquet_split.current_range.__set_path("split.parquet");
    parquet_split.current_split_format = FileFormat::PARQUET;
    ASSERT_TRUE(reader.prepare_split(parquet_split).ok());
    EXPECT_EQ(reader.mapping_mode(), TableColumnMappingMode::BY_INDEX);

    SplitReadOptions orc_split;
    orc_split.current_range.__set_path("split.orc");
    orc_split.current_split_format = FileFormat::ORC;
    EXPECT_FALSE(reader.prepare_split(orc_split).ok());
}

TEST_F(HiveV2ReaderTest, OrcConsumesColumnIdxsAsPositionalSchemaMapping) {
    query_options.hive_orc_use_column_names = false;
    state.set_query_options(query_options);

    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_ORC);
    params.__set_column_idxs({3});
    ProjectedColumnBuildContext context {
            .scan_params = &params,
            .runtime_state = &state,
    };
    HiveReader reader;

    TFileScanSlotInfo slot;
    slot.__set_is_file_slot(true);
    auto column = table_column("value", std::make_shared<DataTypeInt32>());

    ASSERT_TRUE(reader.annotate_projected_column(slot, &context, &column).ok());
    ASSERT_TRUE(column.has_identifier_field_id());
    EXPECT_EQ(column.get_identifier_position(), 3);
    EXPECT_EQ(context.next_file_column_idx, 1);
}

#ifndef NDEBUG
class HiveV2ProjectionValidationDeathTest
        : public HiveV2ReaderTest,
          public testing::WithParamInterface<TFileFormatType::type> {};

TEST_P(HiveV2ProjectionValidationDeathTest, RejectsUnusedPositionIndexes) {
    // Re-exec the child so the test environment's worker threads cannot leave inherited locks.
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    query_options.hive_orc_use_column_names = false;
    query_options.hive_parquet_use_column_names = false;
    state.set_query_options(query_options);
    TFileScanRangeParams params;
    params.__set_format_type(GetParam());
    params.__set_column_idxs({1, 3});
    ProjectedColumnBuildContext context {.scan_params = &params, .runtime_state = &state};
    HiveReader reader;
    TFileScanSlotInfo slot;
    slot.__set_is_file_slot(true);
    auto column = table_column("name", std::make_shared<DataTypeString>());
    ASSERT_TRUE(reader.annotate_projected_column(slot, &context, &column).ok());

    // One projected file column cannot consume two FE position entries.
    EXPECT_DEATH(reader.validate_projected_columns(context), "unused file indexes");
}

INSTANTIATE_TEST_SUITE_P(OrcAndParquet, HiveV2ProjectionValidationDeathTest,
                         testing::Values(TFileFormatType::FORMAT_ORC,
                                         TFileFormatType::FORMAT_PARQUET),
                         [](const auto& info) {
                             return std::string(
                                     info.param == TFileFormatType::FORMAT_ORC ? "Orc" : "Parquet");
                         });

TEST_F(HiveV2ReaderTest, ProjectionValidationAcceptsCompletePositionalMapping) {
    query_options.hive_orc_use_column_names = false;
    query_options.hive_parquet_use_column_names = false;
    state.set_query_options(query_options);
    for (const auto format : {TFileFormatType::FORMAT_ORC, TFileFormatType::FORMAT_PARQUET}) {
        TFileScanRangeParams params;
        params.__set_format_type(format);
        params.__set_column_idxs({1, 3});
        ProjectedColumnBuildContext context {.scan_params = &params, .runtime_state = &state};
        HiveReader reader;
        TFileScanSlotInfo file_slot;
        file_slot.__set_is_file_slot(true);
        TFileScanSlotInfo partition_slot;
        partition_slot.__set_is_file_slot(false);
        auto name = table_column("name", std::make_shared<DataTypeString>());
        auto partition = table_column("dt", std::make_shared<DataTypeString>());
        auto age = table_column("age", std::make_shared<DataTypeInt32>());
        ASSERT_TRUE(reader.annotate_projected_column(file_slot, &context, &name).ok());
        ASSERT_TRUE(reader.annotate_projected_column(partition_slot, &context, &partition).ok());
        ASSERT_TRUE(reader.annotate_projected_column(file_slot, &context, &age).ok());
        EXPECT_EQ(name.get_identifier_position(), 1);
        EXPECT_EQ(age.get_identifier_position(), 3);
        EXPECT_EQ(context.next_file_column_idx, 2);
        static_cast<const TableReader&>(reader).validate_projected_columns(context);
    }
}

TEST_F(HiveV2ReaderTest, ProjectionValidationIgnoresNonPositionalMapping) {
    query_options.hive_orc_use_column_names = true;
    query_options.hive_parquet_use_column_names = true;
    state.set_query_options(query_options);
    for (const auto format : {TFileFormatType::FORMAT_ORC, TFileFormatType::FORMAT_PARQUET,
                              TFileFormatType::FORMAT_AVRO}) {
        TFileScanRangeParams params;
        params.__set_format_type(format);
        params.__set_column_idxs({1, 3});
        ProjectedColumnBuildContext context {.scan_params = &params, .runtime_state = &state};
        HiveReader reader;
        TFileScanSlotInfo slot;
        slot.__set_is_file_slot(true);
        auto column = table_column("name", std::make_shared<DataTypeString>());
        ASSERT_TRUE(reader.annotate_projected_column(slot, &context, &column).ok());
        EXPECT_EQ(context.next_file_column_idx, 0);
        reader.validate_projected_columns(context);
    }
}
#endif

// Scenario: positional mapping is only for Hive Parquet/ORC sessions that disable name mapping.
// CSV keeps the synthesized file-column names and leaves column_idxs for the CsvReader itself.
TEST_F(HiveV2ReaderTest, CsvDoesNotConsumeColumnIdxsAsPositionalSchemaMapping) {
    query_options.hive_parquet_use_column_names = false;
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_CSV_PLAIN);
    params.__set_column_idxs({3});
    ProjectedColumnBuildContext context {
            .scan_params = &params,
            .runtime_state = &state,
    };
    HiveReader reader;

    TFileScanSlotInfo slot;
    slot.__set_is_file_slot(true);
    auto column = table_column("value", std::make_shared<DataTypeInt32>());

    ASSERT_TRUE(reader.annotate_projected_column(slot, &context, &column).ok());
    ASSERT_TRUE(column.has_identifier_name());
    EXPECT_EQ(column.get_identifier_name(), "value");
    EXPECT_EQ(context.next_file_column_idx, 0);
}

TEST_F(HiveV2ReaderTest, Hive1PlaceholderCannotStealAnotherPosition) {
    auto type = std::make_shared<DataTypeInt32>();
    for (bool by_name : {false, true}) {
        query_options.hive_orc_use_column_names = by_name;
        state.set_query_options(query_options);
        for (bool both : {false, true}) {
            TFileScanRangeParams params;
            params.__set_format_type(TFileFormatType::FORMAT_ORC);
            std::vector<ColumnDefinition> projected;
            if (both) {
                params.__set_column_idxs({0, 1});
                projected.push_back(table_column("x", type));
            } else {
                params.__set_column_idxs({1});
            }
            projected.push_back(table_column("_col0", type));
            HiveReader reader;
            TFileScanSlotInfo slot;
            slot.__set_is_file_slot(true);
            ProjectedColumnBuildContext context {.scan_params = &params, .runtime_state = &state};
            for (auto& column : projected) {
                ASSERT_TRUE(reader.annotate_projected_column(slot, &context, &column).ok());
            }
            ASSERT_TRUE(
                    init_hive_reader(FileFormat::ORC, &params, &state, &profile, &reader, projected)
                            .ok());
            std::vector<ColumnDefinition> files {file_column("_col0", type, 0),
                                                 file_column("_col1", type, 1)};
            ASSERT_TRUE(reader.TEST_annotate_file_schema(&files).ok());
            TableColumnMapper mapper({.mode = reader.mapping_mode()});
            ASSERT_TRUE(mapper.create_mapping(projected, {}, files).ok());
            ASSERT_EQ(mapper.mappings().size(), projected.size());
            EXPECT_EQ(mapper.mappings().back().file_local_id, 1);
            if (both) {
                EXPECT_EQ(mapper.mappings().front().file_local_id, 0);
            }
        }
    }
}

TEST_F(HiveV2ReaderTest, OrcHive1ColumnNamesUsePositionAliasesWhenNameMappingEnabled) {
    query_options.hive_orc_use_column_names = true;
    state.set_query_options(query_options);

    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_ORC);
    params.__set_column_idxs({0, 1, 2});
    std::vector<ColumnDefinition> projected_columns {
            table_column("a", std::make_shared<DataTypeUInt8>()),
            table_column("b", std::make_shared<DataTypeInt32>()),
            table_column("c", std::make_shared<DataTypeString>())};
    HiveReader reader;
    ASSERT_TRUE(
            init_hive_reader(FileFormat::ORC, &params, &state, &profile, &reader, projected_columns)
                    .ok());

    std::vector<ColumnDefinition> file_schema {
            file_column("_col0", std::make_shared<DataTypeUInt8>(), 0),
            file_column("_col1", std::make_shared<DataTypeInt32>(), 1),
            file_column("_col2", std::make_shared<DataTypeString>(), 2)};
    ASSERT_TRUE(reader.TEST_annotate_file_schema(&file_schema).ok());

    EXPECT_TRUE(has_name_mapping(file_schema[0], "a"));
    EXPECT_TRUE(has_name_mapping(file_schema[1], "b"));
    EXPECT_TRUE(has_name_mapping(file_schema[2], "c"));

    TableColumnMapper mapper({.mode = reader.mapping_mode()});
    ASSERT_TRUE(mapper.create_mapping(projected_columns, {}, file_schema).ok());
    ASSERT_EQ(mapper.mappings().size(), 3);
    ASSERT_TRUE(mapper.mappings()[0].file_local_id.has_value());
    ASSERT_TRUE(mapper.mappings()[1].file_local_id.has_value());
    ASSERT_TRUE(mapper.mappings()[2].file_local_id.has_value());
    EXPECT_EQ(*mapper.mappings()[0].file_local_id, 0);
    EXPECT_EQ(*mapper.mappings()[1].file_local_id, 1);
    EXPECT_EQ(*mapper.mappings()[2].file_local_id, 2);
}

} // namespace
} // namespace doris::format::hive
