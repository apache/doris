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

#include "exec/sink/writer/deltalake/vdeltalake_table_writer.h"

#include <arrow/array/array_primitive.h>
#include <arrow/io/file.h>
#include <arrow/scalar.h>
#include <arrow/table.h>
#include <gen_cpp/FrontendService_types.h>
#include <gtest/gtest.h>
#include <parquet/api/reader.h>
#include <parquet/arrow/reader.h>

#include <cfloat>
#include <filesystem>
#include <regex>
#include <set>

#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/data_type/data_type_variant_v2.h"
#include "exec/sink/writer/deltalake/delta_test_schema.h"
#include "exprs/function/parse/variant_string_parse.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/defer_op.h"
#include "util/timezone_utils.h"
#include "util/uid_util.h"

namespace doris {
namespace fs = std::filesystem;

class VDeltaLakeTableWriterTest : public testing::Test {
protected:
    static void SetUpTestSuite() { TimezoneUtils::load_timezones_to_cache(); }
    void SetUp() override {
        root = fs::absolute("delta_sink_" + UniqueId::gen_uid().to_string());
        fs::create_directory(root);
        previous_pool = ExecEnv::GetInstance()->_arrow_memory_pool;
        ExecEnv::GetInstance()->_arrow_memory_pool = arrow::default_memory_pool();
        TQueryOptions options;
        options.__set_supports_external_file_report_ack(true);
        state.set_query_options(options);
        state.set_timezone("UTC");
    }
    void TearDown() override {
        ExecEnv::GetInstance()->_arrow_memory_pool = previous_pool;
        fs::remove_all(root);
    }

    TDataSink sink(bool partitioned = true, bool materialized = false,
                   TDeltaLakeColumnMappingMode::type mode = TDeltaLakeColumnMappingMode::NONE) {
        TDeltaLakeTableSink target;
        target.__set_column_mapping_mode(mode);
        target.__set_output_path(root.string());
        target.__set_original_output_path("s3a://example/table/");
        target.__set_compression_type(TFileCompressType::SNAPPYBLOCK);
        target.__set_file_type(TFileType::FILE_LOCAL);
        target.__set_collect_column_stats(true);
        target.__set_stats_null_count_paths({"k", "p"});
        target.__set_write_schema(deltalake::test::schema(
                {deltalake::test::field("k", TPrimitiveType::INT, false, 1),
                 deltalake::test::field("p", TPrimitiveType::STRING, true, 2)}));
        target.__set_materialize_partition_columns(materialized);
        if (partitioned) {
            target.__set_partition_column_indices({1});
            target.__set_partition_column_physical_names({"p"});
            target.__set_partition_column_logical_names(
                    {mode == TDeltaLakeColumnMappingMode::NONE ? "p" : "region"});
        }
        TDataSink result;
        result.__set_type(TDataSinkType::DELTALAKE_TABLE_SINK);
        result.__set_deltalake_table_sink(target);
        return result;
    }

    Block input(const std::vector<std::optional<std::string>>& partitions) {
        auto k = ColumnInt32::create();
        auto p = remove_nullable(types[1])->create_column();
        auto nulls = ColumnUInt8::create();
        int i = 0;
        for (const auto& partition : partitions) {
            k->insert_value(++i);
            auto text = partition.value_or("");
            p->insert_data(text.data(), text.size());
            nulls->insert_value(!partition.has_value());
        }
        return Block({{std::move(k), types[0], "k"},
                      {ColumnNullable::create(std::move(p), std::move(nulls)), types[1], "p"}});
    }

    std::vector<TDeltaLakeCommitData> commits() {
        TReportExecStatusParams params;
        state.append_external_file_commit_data(&params, true);
        EXPECT_EQ(!params.deltalake_commit_datas.empty(), params.__isset.deltalake_commit_datas);
        return params.deltalake_commit_datas;
    }

    fs::path physical(const TDeltaLakeCommitData& commit) {
        std::string prefix = "s3a://example/table/";
        EXPECT_TRUE(commit.file_path.starts_with(prefix));
        return root / commit.file_path.substr(prefix.size());
    }

    void check_file(const TDeltaLakeCommitData& file, int columns, int null_partition_rows) {
        const auto path = physical(file);
        EXPECT_EQ(fs::file_size(path), file.file_size);
        EXPECT_GT(file.modification_time, 0);
        auto source = arrow::io::ReadableFile::Open(path.string());
        ASSERT_TRUE(source.ok()) << source.status();
        auto reader = ::parquet::arrow::OpenFile(*source, arrow::default_memory_pool());
        ASSERT_TRUE(reader.ok()) << reader.status();
        auto data = (*reader)->ReadTable();
        ASSERT_TRUE(data.ok()) << data.status();
        EXPECT_EQ(file.row_count, (*data)->num_rows());
        ASSERT_EQ(columns, (*data)->num_columns());
        if (columns == 2) {
            EXPECT_EQ(null_partition_rows, (*data)->column(1)->null_count());
        }
    }

    fs::path root;
    DataTypes types {std::make_shared<DataTypeInt32>(),
                     make_nullable(std::make_shared<DataTypeString>())};
    VExprContextSPtrs exprs = MockSlotRef::create_mock_contexts(types);
    RuntimeState state;
    RuntimeProfile profile {"DeltaWriter"};
    arrow::MemoryPool* previous_pool = nullptr;
};

TEST_F(VDeltaLakeTableWriterTest, RejectsMalformedUtf8BeforeCreatingMappedFiles) {
    VDeltaLakeTableWriter writer(sink(true, false, TDeltaLakeColumnMappingMode::NAME), exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"valid", std::string("\xFF", 1)});
    const auto status = writer.write_prepared_block(block);
    EXPECT_EQ(ErrorCode::DATA_QUALITY_ERROR, status.code());
    EXPECT_NE(std::string::npos, status.to_string().find("string partition p"));
    EXPECT_TRUE(fs::is_empty(root));
}

TEST_F(VDeltaLakeTableWriterTest, RejectsMalformedUtf8PartitionValues) {
    const std::vector<std::string> invalid {"\xFF", "\x80", "\xE2\x82", "\xC0\xAF", "\xED\xA0\x80"};
    for (auto primitive : {TYPE_STRING, TYPE_VARCHAR, TYPE_CHAR, TYPE_VARBINARY}) {
        DataTypePtr type = primitive == TYPE_VARBINARY
                                   ? DataTypePtr(std::make_shared<DataTypeVarbinary>())
                                   : DataTypePtr(std::make_shared<DataTypeString>(32, primitive));
        types[1] = make_nullable(type);
        exprs = MockSlotRef::create_mock_contexts(types);
        for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::NAME,
                          TDeltaLakeColumnMappingMode::ID}) {
            for (bool materialized : {false, true}) {
                for (bool is_static : {false, true}) {
                    for (size_t i = 0; i < invalid.size(); ++i) {
                        SCOPED_TRACE(testing::Message()
                                     << primitive << ":" << mode << ":" << materialized << ":"
                                     << is_static << ":" << i);
                        auto target = sink(true, materialized, mode);
                        auto& spec = target.deltalake_table_sink;
                        if (primitive == TYPE_VARBINARY) {
                            spec.write_schema.root_field.fields[1].field_ptr->type.__set_type(
                                    TPrimitiveType::VARBINARY);
                        }
                        if (is_static) {
                            spec.__set_static_partition_values(
                                    {{spec.partition_column_logical_names[0], invalid[i]}});
                        }
                        VDeltaLakeTableWriter writer(target, exprs);
                        ASSERT_TRUE(writer.open(&state, &profile).ok());
                        auto block = input({is_static ? "ignored" : invalid[i]});
                        const auto status = writer.write_prepared_block(block);
                        ASSERT_EQ(ErrorCode::DATA_QUALITY_ERROR, status.code());
                        EXPECT_NE(std::string::npos,
                                  status.to_string().find(primitive == TYPE_VARBINARY
                                                                  ? "binary partition p"
                                                                  : "string partition p"));
                        EXPECT_NE(std::string::npos, status.to_string().find("UTF-8"));
                        EXPECT_EQ(std::string::npos, status.to_string().find(invalid[i]));
                        EXPECT_TRUE(fs::is_empty(root));
                    }
                }
            }
        }
    }
}

TEST_F(VDeltaLakeTableWriterTest, RejectsMalformedUtf8InMixedStaticAndDynamicPartitions) {
    types.push_back(types[1]);
    exprs = MockSlotRef::create_mock_contexts(types);
    for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::NAME,
                      TDeltaLakeColumnMappingMode::ID}) {
        for (bool materialized : {false, true}) {
            for (bool invalid_static : {false, true}) {
                SCOPED_TRACE(testing::Message()
                             << mode << ":" << materialized << ":" << invalid_static);
                auto target = sink(true, materialized, mode);
                auto& spec = target.deltalake_table_sink;
                spec.write_schema.root_field.fields.push_back(
                        deltalake::test::field("q", TPrimitiveType::STRING, true, 3));
                spec.partition_column_indices.push_back(2);
                spec.partition_column_physical_names.push_back("q");
                const std::string logical =
                        mode == TDeltaLakeColumnMappingMode::NONE ? "q" : "static_q";
                spec.partition_column_logical_names.push_back(logical);
                spec.__set_static_partition_values(
                        {{logical, invalid_static ? std::string("\xFF", 1) : "fixed"}});
                VDeltaLakeTableWriter writer(target, exprs);
                ASSERT_TRUE(writer.open(&state, &profile).ok());
                auto block = input({"valid", invalid_static ? "valid" : std::string("\xFF", 1)});
                block.insert({block.get_by_position(1).column, types[2], "q"});
                const auto status = writer.write_prepared_block(block);
                ASSERT_EQ(ErrorCode::DATA_QUALITY_ERROR, status.code());
                EXPECT_NE(std::string::npos,
                          status.to_string().find(invalid_static ? "partition q" : "partition p"));
                EXPECT_TRUE(fs::is_empty(root));
            }
        }
    }
}

TEST_F(VDeltaLakeTableWriterTest, PreservesValidUtf8PartitionBytesAndNormalizesEmptyStrings) {
    const std::vector<std::optional<std::string>> values {
            "中文", "😀",        "\xEF\xBF\xBD", std::string("a\0b", 3), std::string("\x01\t\n", 3),
            "",     std::nullopt};
    const std::set<std::optional<std::string>> expected {values[0], values[1], values[2],
                                                         values[3], values[4], std::nullopt};
    for (auto primitive : {TYPE_STRING, TYPE_VARCHAR, TYPE_CHAR}) {
        types[1] = make_nullable(std::make_shared<DataTypeString>(32, primitive));
        exprs = MockSlotRef::create_mock_contexts(types);
        for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::NAME,
                          TDeltaLakeColumnMappingMode::ID}) {
            for (bool materialized : {false, true}) {
                SCOPED_TRACE(testing::Message() << primitive << ":" << mode << ":" << materialized);
                const auto before = commits().size();
                VDeltaLakeTableWriter writer(sink(true, materialized, mode), exprs);
                ASSERT_TRUE(writer.open(&state, &profile).ok());
                auto block = input(values);
                ASSERT_TRUE(writer.write_prepared_block(block).ok());
                ASSERT_TRUE(writer.close(Status::OK()).ok());
                const auto files = commits();
                ASSERT_EQ(before + expected.size(), files.size());
                std::set<std::optional<std::string>> actual;
                for (size_t i = before; i < files.size(); ++i) {
                    const auto& file = files[i];
                    const bool is_null = file.partition_null_mask.at(0);
                    actual.insert(is_null ? std::nullopt
                                          : std::make_optional(file.partition_values.at(0)));
                    EXPECT_EQ(is_null ? 2 : 1, file.row_count);
                    if (mode == TDeltaLakeColumnMappingMode::NONE &&
                        file.partition_values.at(0) == values[3]) {
                        EXPECT_EQ("p=a%00b", physical(file).parent_path().filename().string());
                    }
                    check_file(file, materialized ? 2 : 1, materialized && is_null ? 2 : 0);
                }
                EXPECT_EQ(expected, actual);
            }
        }
    }
}

TEST_F(VDeltaLakeTableWriterTest, NormalizesEmptyBinaryBeforeRoutingAndMaterialization) {
    types[1] = make_nullable(std::make_shared<DataTypeVarbinary>());
    exprs = MockSlotRef::create_mock_contexts(types);
    for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::NAME,
                      TDeltaLakeColumnMappingMode::ID}) {
        for (bool materialized : {false, true}) {
            for (bool is_static : {false, true}) {
                SCOPED_TRACE(testing::Message() << mode << ":" << materialized << ":" << is_static);
                auto target = sink(true, materialized, mode);
                auto& spec = target.deltalake_table_sink;
                spec.write_schema.root_field.fields[1].field_ptr->type.__set_type(
                        TPrimitiveType::VARBINARY);
                if (is_static) {
                    spec.__set_static_partition_values(
                            {{spec.partition_column_logical_names[0], ""}});
                }
                const auto before = commits().size();
                VDeltaLakeTableWriter writer(target, exprs);
                ASSERT_TRUE(writer.open(&state, &profile).ok());
                auto block = input({"", std::nullopt, "中"});
                ASSERT_TRUE(writer.write_prepared_block(block).ok());
                ASSERT_TRUE(writer.close(Status::OK()).ok());
                const auto files = commits();
                ASSERT_EQ(before + (is_static ? 1 : 2), files.size());
                for (size_t i = before; i < files.size(); ++i) {
                    const auto& file = files[i];
                    const bool null = file.partition_null_mask[0];
                    EXPECT_EQ(null ? "" : "中", file.partition_values[0]);
                    EXPECT_EQ(null ? (is_static ? 3 : 2) : 1, file.row_count);
                    check_file(file, materialized ? 2 : 1,
                               materialized && null ? file.row_count : 0);
                }
            }
        }
    }
}

TEST_F(VDeltaLakeTableWriterTest, RejectsEmptyBinaryForRequiredPartitionsBeforeOpeningFiles) {
    types[1] = make_nullable(std::make_shared<DataTypeVarbinary>());
    exprs = MockSlotRef::create_mock_contexts(types);
    for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::NAME,
                      TDeltaLakeColumnMappingMode::ID}) {
        for (bool materialized : {false, true}) {
            for (bool is_static : {false, true}) {
                auto target = sink(true, materialized, mode);
                auto& spec = target.deltalake_table_sink;
                auto& field = *spec.write_schema.root_field.fields[1].field_ptr;
                field.type.__set_type(TPrimitiveType::VARBINARY);
                field.__set_is_optional(false);
                if (is_static) {
                    spec.__set_static_partition_values(
                            {{spec.partition_column_logical_names[0], ""}});
                }
                VDeltaLakeTableWriter writer(target, exprs);
                ASSERT_TRUE(writer.open(&state, &profile).ok());
                auto block = input({""});
                EXPECT_EQ(ErrorCode::DATA_QUALITY_ERROR, writer.write_prepared_block(block).code());
                EXPECT_TRUE(fs::is_empty(root));
            }
        }
    }
}

TEST_F(VDeltaLakeTableWriterTest, NormalizesBinaryInMixedStaticAndDynamicPartitions) {
    types[1] = make_nullable(std::make_shared<DataTypeVarbinary>());
    types.push_back(types[1]);
    exprs = MockSlotRef::create_mock_contexts(types);
    for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::NAME,
                      TDeltaLakeColumnMappingMode::ID}) {
        for (bool materialized : {false, true}) {
            auto target = sink(true, materialized, mode);
            auto& spec = target.deltalake_table_sink;
            spec.write_schema.root_field.fields[1].field_ptr->type.__set_type(
                    TPrimitiveType::VARBINARY);
            spec.write_schema.root_field.fields.push_back(
                    deltalake::test::field("q", TPrimitiveType::VARBINARY, true, 3));
            spec.partition_column_indices.push_back(2);
            spec.partition_column_physical_names.push_back("q");
            spec.partition_column_logical_names.push_back("q");
            spec.__set_static_partition_values({{"q", ""}});
            const auto before = commits().size();
            VDeltaLakeTableWriter writer(target, exprs);
            ASSERT_TRUE(writer.open(&state, &profile).ok());
            auto block = input({"", "中"});
            block.insert({block.get_by_position(1).column, types[2], "q"});
            ASSERT_TRUE(writer.write_prepared_block(block).ok());
            ASSERT_TRUE(writer.close(Status::OK()).ok());
            const auto files = commits();
            ASSERT_EQ(before + 2, files.size());
            for (size_t i = before; i < files.size(); ++i) {
                EXPECT_TRUE(files[i].partition_null_mask[1]);
                EXPECT_EQ("", files[i].partition_values[1]);
            }
        }
    }
}

TEST_F(VDeltaLakeTableWriterTest, StaticPartitionsReplaceUnusedMalformedInput) {
    auto target = sink();
    target.deltalake_table_sink.__set_static_partition_values({{"p", "😀"}});
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({std::string("\xFF", 1)});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    const auto files = commits();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ(std::vector<std::string>({"😀"}), files[0].partition_values);
}

TEST_F(VDeltaLakeTableWriterTest, MalformedUtf8RemovesRolledAndOpenPartitionFiles) {
    auto file_count = [&] {
        size_t count = 0;
        for (const auto& entry : fs::recursive_directory_iterator(root)) {
            count += entry.is_regular_file();
        }
        return count;
    };
    for (auto mode : {TDeltaLakeColumnMappingMode::NONE, TDeltaLakeColumnMappingMode::NAME,
                      TDeltaLakeColumnMappingMode::ID}) {
        SCOPED_TRACE(mode);
        auto target = sink(true, false, mode);
        target.deltalake_table_sink.__set_target_file_size_bytes(1);
        VDeltaLakeTableWriter writer(target, exprs);
        ASSERT_TRUE(writer.open(&state, &profile).ok());
        auto block = input({"valid"});
        const auto before = commits().size();
        ASSERT_TRUE(writer.write_prepared_block(block).ok());
        ASSERT_TRUE(writer.write_prepared_block(block).ok());
        ASSERT_EQ(before + 1, commits().size());
        ASSERT_EQ(2, file_count());
        auto invalid = input({"valid", std::string("\xFF", 1)});
        const auto status = writer.write_prepared_block(invalid);
        EXPECT_EQ(ErrorCode::DATA_QUALITY_ERROR, status.code());
        EXPECT_EQ(0, file_count());
    }
}

TEST_F(VDeltaLakeTableWriterTest, NormalizesNullAndEmptyAndEscapesHiveDirectory) {
    auto target = sink();
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"", std::nullopt, "a/b%"});
    ASSERT_TRUE(writer.write(&state, block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto files = commits();
    ASSERT_EQ(2, files.size());
    for (const auto& file : files) {
        bool is_null = file.partition_null_mask.at(0);
        EXPECT_EQ(is_null ? "" : "a/b%", file.partition_values.at(0));
        EXPECT_EQ(is_null ? 2 : 1, file.row_count);
        EXPECT_EQ(is_null ? "p=__HIVE_DEFAULT_PARTITION__" : "p=a%2Fb%25",
                  physical(file).parent_path().filename().string());
        EXPECT_TRUE(physical(file).filename().string().starts_with("part-00000-"));
        EXPECT_TRUE(file.file_path.ends_with(".c000.snappy.parquet"));
        check_file(file, 1, 0);
    }
}

TEST_F(VDeltaLakeTableWriterTest, MaterializesNormalizedValuesForMappedFiles) {
    auto target = sink(true, true, TDeltaLakeColumnMappingMode::NAME);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"", std::nullopt, "value"});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto files = commits();
    ASSERT_EQ(2, files.size());
    for (const auto& file : files) {
        EXPECT_TRUE(std::regex_match(physical(file).parent_path().filename().string(),
                                     std::regex("[0-9a-f]{2}")));
        bool null = file.partition_null_mask.at(0);
        EXPECT_EQ(null ? "" : "value", file.partition_values.at(0));
        check_file(file, 2, null ? 2 : 0);
    }
}

TEST_F(VDeltaLakeTableWriterTest, OptimizePreservesMaterializedEmptyAndNullPartitions) {
    auto target = sink(true, true, TDeltaLakeColumnMappingMode::NAME);
    target.deltalake_table_sink.__set_write_mode(TDeltaLakeWriteMode::APPEND);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"", std::nullopt, ""});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto files = commits();
    ASSERT_EQ(2, files.size());
    for (const auto& file : files) {
        bool is_null = file.partition_null_mask.at(0);
        EXPECT_EQ("", file.partition_values.at(0));
        EXPECT_EQ(is_null ? 1 : 2, file.row_count);
        check_file(file, 2, is_null ? 1 : 0);
    }
}

TEST_F(VDeltaLakeTableWriterTest, StaticPartitionMaterializationUsesLogicalNames) {
    auto target = sink(true, true, TDeltaLakeColumnMappingMode::ID);
    target.deltalake_table_sink.__set_static_partition_values({{"region", "static"}});
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({std::nullopt, "source"});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    const auto files = commits();
    ASSERT_EQ(1, files.size());
    const auto& file = files.front();
    EXPECT_EQ(std::vector<std::string>({"static"}), file.partition_values);
    EXPECT_EQ(std::vector<bool>({false}), file.partition_null_mask);
    EXPECT_TRUE(std::regex_match(physical(file).parent_path().filename().string(),
                                 std::regex("[0-9a-f]{2}")));
    auto source = arrow::io::ReadableFile::Open(physical(file).string()).ValueOrDie();
    auto reader = ::parquet::arrow::OpenFile(source, arrow::default_memory_pool()).ValueOrDie();
    auto data = reader->ReadTable().ValueOrDie();
    ASSERT_EQ(2, data->num_rows());
    for (int i = 0; i < 2; ++i) {
        EXPECT_EQ("static", data->column(1)->GetScalar(i).ValueOrDie()->ToString());
    }
}

TEST_F(VDeltaLakeTableWriterTest, StaticUtcPartitionRetainsRepeatedHourOffset) {
    state.set_timezone("America/New_York");
    auto target = sink(true, true);
    auto timestamp = deltalake::test::field("p", TPrimitiveType::DATETIMEV2, true);
    timestamp.field_ptr->__set_timestamp_is_adjusted_to_utc(true);
    target.deltalake_table_sink.write_schema.root_field.fields[1] = timestamp;
    target.deltalake_table_sink.__set_static_partition_values(
            {{"p", "2021-11-07T01:30:00.123456-05:00"}});
    types[1] = std::make_shared<DataTypeDateTimeV2>(6);
    exprs = MockSlotRef::create_mock_contexts(types);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto ids = ColumnInt32::create(1, 1);
    auto wall = ColumnDateTimeV2::create();
    wall->insert_default();
    Block block({{std::move(ids), types[0], "k"}, {std::move(wall), types[1], "p"}});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    const auto files = commits();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ(std::vector<std::string>({"2021-11-07T06:30:00.123456Z"}), files[0].partition_values);
    auto source = arrow::io::ReadableFile::Open(physical(files[0]).string()).ValueOrDie();
    auto reader = ::parquet::arrow::OpenFile(source, arrow::default_memory_pool()).ValueOrDie();
    auto table = reader->ReadTable().ValueOrDie();
    const auto& times = static_cast<const arrow::TimestampArray&>(*table->column(1)->chunk(0));
    ASSERT_EQ(1, times.length());
    EXPECT_EQ(1636266600123456LL, times.Value(0));
}

TEST_F(VDeltaLakeTableWriterTest, SerializesTypedPartitionValuesForKernel) {
    auto target = sink(false);
    auto& spec = target.deltalake_table_sink;
    const std::vector<std::string> names {"bool", "int", "decimal", "date", "ntz", "binary"};
    const std::vector<TPrimitiveType::type> thrift_types {
            TPrimitiveType::BOOLEAN, TPrimitiveType::BIGINT,     TPrimitiveType::DECIMAL32,
            TPrimitiveType::DATEV2,  TPrimitiveType::DATETIMEV2, TPrimitiveType::VARBINARY};
    types = {std::make_shared<DataTypeInt32>(),    std::make_shared<DataTypeUInt8>(),
             std::make_shared<DataTypeInt64>(),    std::make_shared<DataTypeDecimal32>(8, 2),
             std::make_shared<DataTypeDateV2>(),   std::make_shared<DataTypeDateTimeV2>(6),
             std::make_shared<DataTypeVarbinary>()};
    const std::vector<std::string> expected {
            "true", "-42", "-12.30", "2024-02-29", "2024-02-29 10:20:30.123456", "a/b"};
    spec.__set_partition_column_indices({1, 2, 3, 4, 5, 6});
    spec.__set_partition_column_physical_names(names);
    spec.__set_partition_column_logical_names(names);
    auto& fields = spec.write_schema.root_field.fields;
    fields.resize(1);
    std::map<std::string, std::string> literals;
    for (size_t i = 0; i < names.size(); ++i) {
        fields.push_back(deltalake::test::field(names[i], thrift_types[i], true));
        literals.emplace(names[i], expected[i]);
    }
    fields[3].field_ptr->type.__set_precision(8);
    fields[3].field_ptr->type.__set_scale(2);
    fields[5].field_ptr->__set_timestamp_is_adjusted_to_utc(false);
    spec.__set_static_partition_values(literals);
    exprs = MockSlotRef::create_mock_contexts(types);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    ColumnsWithTypeAndName columns;
    for (size_t i = 0; i < types.size(); ++i) {
        auto value = types[i]->create_column();
        value->insert_default();
        columns.emplace_back(std::move(value), types[i], fields[i].field_ptr->name);
    }
    Block block(std::move(columns));
    auto write = writer.write_prepared_block(block);
    ASSERT_TRUE(write.ok()) << write;
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    const auto files = commits();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ(expected, files[0].partition_values);
    EXPECT_EQ(std::vector<bool>(names.size(), false), files[0].partition_null_mask);
    check_file(files[0], 1, 0);
}

TEST_F(VDeltaLakeTableWriterTest, NumericPartitionTextUsesKernelExponentBoundaries) {
    auto target = sink(false);
    auto& spec = target.deltalake_table_sink;
    types = {std::make_shared<DataTypeInt32>(),         std::make_shared<DataTypeFloat32>(),
             std::make_shared<DataTypeFloat64>(),       std::make_shared<DataTypeFloat64>(),
             std::make_shared<DataTypeDecimal32>(9, 9), std::make_shared<DataTypeDecimal32>(9, 9)};
    const std::vector<std::string> names {"large", "small", "zero", "decimal", "decimal_zero"};
    const std::vector<TPrimitiveType::type> primitives {
            TPrimitiveType::FLOAT, TPrimitiveType::DOUBLE, TPrimitiveType::DOUBLE,
            TPrimitiveType::DECIMAL32, TPrimitiveType::DECIMAL32};
    auto& fields = spec.write_schema.root_field.fields;
    fields.resize(1);
    for (size_t i = 0; i < names.size(); ++i) {
        auto field = deltalake::test::field(names[i], primitives[i], false);
        if (primitives[i] == TPrimitiveType::DECIMAL32) {
            field.field_ptr->type.__set_precision(9);
            field.field_ptr->type.__set_scale(9);
        }
        fields.push_back(std::move(field));
    }
    spec.__set_partition_column_indices({1, 2, 3, 4, 5});
    spec.__set_partition_column_physical_names(names);
    spec.__set_partition_column_logical_names(names);
    spec.__set_static_partition_values({{"large", "10000000"},
                                        {"small", "0.0000001"},
                                        {"zero", "-0.0"},
                                        {"decimal", "-0.000000100"},
                                        {"decimal_zero", "0"}});
    exprs = MockSlotRef::create_mock_contexts(types);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    ColumnsWithTypeAndName columns;
    for (size_t i = 0; i < types.size(); ++i) {
        auto value = types[i]->create_column();
        value->insert_default();
        columns.emplace_back(std::move(value), types[i], fields[i].field_ptr->name);
    }
    Block block(std::move(columns));
    auto write = writer.write_prepared_block(block);
    ASSERT_TRUE(write.ok()) << write;
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    const auto files = commits();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ((std::vector<std::string> {"1.0E7", "1.0E-7", "-0.0", "-1.00E-7", "0E-9"}),
              files[0].partition_values);
}

TEST_F(VDeltaLakeTableWriterTest, StaticNullKeyOverridesValue) {
    auto target = sink(true, true);
    target.deltalake_table_sink.__set_static_partition_values({{"p", "not-the-value"}});
    target.deltalake_table_sink.__set_static_partition_null_keys({"p"});
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"anything"});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    const auto files = commits();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ(std::vector<std::string>({""}), files[0].partition_values);
    EXPECT_EQ(std::vector<bool>({true}), files[0].partition_null_mask);
    check_file(files[0], 2, 1);
}

TEST_F(VDeltaLakeTableWriterTest, RollsBufferedParquetBeforeGlobalRowGroupFlush) {
    auto target = sink(false);
    target.deltalake_table_sink.__set_compression_type(TFileCompressType::PLAIN);
    target.deltalake_table_sink.__set_target_file_size_bytes(4096);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({std::string(8192, 'x')});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto files = commits();
    ASSERT_EQ(2, files.size());
    for (const auto& file : files) {
        EXPECT_EQ(1, file.row_count);
        check_file(file, 2, 0);
    }
}

TEST_F(VDeltaLakeTableWriterTest, ShreddedVariantLayoutBelongsToEachRolledFile) {
    auto target = sink(false);
    auto& delta = target.deltalake_table_sink;
    delta.__set_enable_variant_shredding(true);
    delta.__set_target_file_size_bytes(32);
    delta.__set_write_schema(deltalake::test::schema(
            {deltalake::test::field("v", TPrimitiveType::VARIANT, false, 1)}));
    delta.__set_stats_null_count_paths({"v"});
    auto type = std::make_shared<DataTypeVariantV2>();
    auto contexts = MockSlotRef::create_mock_contexts(DataTypes {type});
    VDeltaLakeTableWriter writer(target, contexts);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    for (const auto* json : {R"({"first":7,"padding":")", R"({"second":9,"padding":")"}) {
        const std::string object = std::string(json) + std::string(256, 'x') + "\"}";
        JsonStringToVariantEncoder encoder(
                {.max_json_key_length = 1024, .throw_on_invalid_json = true});
        encoder.add_json(StringRef(object));
        auto column = ColumnVariantV2::create();
        column->insert_encoded_batch(encoder.finish_batch());
        Block block({{std::move(column), type, "v"}});
        ASSERT_TRUE(writer.write_prepared_block(block).ok());
    }
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto files = commits();
    ASSERT_EQ(files.size(), 2);
    std::set<std::string> keys;
    for (const auto& file : files) {
        EXPECT_EQ(file.column_stats.null_counts.at("v"), 0);
        EXPECT_TRUE(file.column_stats.min_values.empty());
        EXPECT_TRUE(file.column_stats.max_values.empty());
        auto reader = ::parquet::ParquetFileReader::OpenFile(physical(file).string(), false);
        const auto* schema = reader->metadata()->schema();
        ASSERT_EQ(schema->num_columns(), 6);
        const auto* node = schema->Column(0)->schema_node()->parent();
        EXPECT_TRUE(node->logical_type()->is_none());
        for (int index : {3, 5}) {
            const auto* member = schema->Column(index)->schema_node()->parent();
            EXPECT_TRUE(member->is_required());
            keys.insert(member->name());
        }
    }
    EXPECT_EQ(keys, (std::set<std::string> {"first", "padding", "second"}));
}

TEST_F(VDeltaLakeTableWriterTest, AllowsExactlyTheOpenPartitionLimitAndRepeatedRolls) {
    const auto previous = config::table_sink_partition_write_max_partition_nums_per_writer;
    Defer restore(
            [&] { config::table_sink_partition_write_max_partition_nums_per_writer = previous; });
    config::table_sink_partition_write_max_partition_nums_per_writer = 2;
    auto target = sink();
    target.deltalake_table_sink.__set_target_file_size_bytes(1);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"A", "B"});
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(writer.write_prepared_block(block).ok());
        ASSERT_EQ(2, writer._writers.size());
        for (const auto& [key, partition] : writer._writers) {
            EXPECT_NE(nullptr, partition);
        }
    }
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    EXPECT_EQ(6, commits().size());
}

TEST_F(VDeltaLakeTableWriterTest, ExcessPartitionAbortsRolledAndOpenFilesAcrossBlocks) {
    const auto previous = config::table_sink_partition_write_max_partition_nums_per_writer;
    Defer restore(
            [&] { config::table_sink_partition_write_max_partition_nums_per_writer = previous; });
    config::table_sink_partition_write_max_partition_nums_per_writer = 2;
    auto target = sink();
    target.deltalake_table_sink.__set_target_file_size_bytes(1);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto both = input({"A", "B"});
    ASSERT_TRUE(writer.write_prepared_block(both).ok());
    auto repeat = input({"A"});
    ASSERT_TRUE(writer.write_prepared_block(repeat).ok());
    ASSERT_EQ(1, commits().size());
    ASSERT_EQ(2, writer._writers.size());
    auto third = input({"C"});
    const auto status = writer.write_prepared_block(third);
    EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
    EXPECT_NE(std::string::npos,
              status.to_string().find("open partitions=2, attempted partitions=3, limit=2"));
    EXPECT_NE(std::string::npos,
              status.to_string().find("table_sink_partition_write_max_partition_nums_per_writer"));
    EXPECT_EQ(std::string::npos, status.to_string().find("Split the write"));
    EXPECT_TRUE(writer._writers.empty());
    for (const auto& entry : fs::recursive_directory_iterator(root)) {
        EXPECT_FALSE(entry.is_regular_file());
    }
}

TEST_F(VDeltaLakeTableWriterTest, AppendCannotConsumeRowLevelInput) {
    for (auto mode : {TDeltaLakeWriteMode::DELETE_DV, TDeltaLakeWriteMode::DELETE_COW,
                      TDeltaLakeWriteMode::MERGE_DV, TDeltaLakeWriteMode::MERGE_COW}) {
        auto target = sink(false);
        target.deltalake_table_sink.__set_write_mode(mode);
        VDeltaLakeTableWriter writer(target, exprs);
        EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, writer.open(&state, &profile).code());
    }
    EXPECT_TRUE(commits().empty());
    EXPECT_TRUE(fs::is_empty(root));
}

TEST_F(VDeltaLakeTableWriterTest, EmptyInputOpensNoFile) {
    auto target = sink(false);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    EXPECT_TRUE(commits().empty());
    EXPECT_TRUE(fs::is_empty(root));
}

TEST_F(VDeltaLakeTableWriterTest, UnreportableFooterDeletesTheCompletedFile) {
    auto options = state.query_options();
    options.__set_coordinator_thrift_max_message_size(1024 * 1024);
    state.set_query_options(options);
    auto target = sink(false);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"one"});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    const auto status = writer.close(Status::OK());
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Thrift report limit"), std::string::npos);
    EXPECT_TRUE(commits().empty());
    EXPECT_TRUE(fs::is_empty(root));
}

class VDeltaLakeReportingTest : public VDeltaLakeTableWriterTest,
                                public testing::WithParamInterface<ExternalFileReportOutcome> {};

TEST_P(VDeltaLakeReportingTest, RollsFilesAndAppliesFinalDisposition) {
    auto target = sink(false);
    target.deltalake_table_sink.__set_target_file_size_bytes(1);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"one"});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    const auto files = commits();
    ASSERT_EQ(2, files.size());
    EXPECT_NE(files[0].file_path, files[1].file_path);
    for (const auto& file : files) {
        EXPECT_TRUE(file.partition_values.empty());
        EXPECT_EQ(1, file.row_count);
        check_file(file, 2, 0);
    }
    state.finalize_external_file_report_cleanup(GetParam());
    for (const auto& file : files) {
        EXPECT_EQ(GetParam() != ExternalFileReportOutcome::REJECTED, fs::exists(physical(file)));
    }
}

INSTANTIATE_TEST_SUITE_P(DeltaFileOwnership, VDeltaLakeReportingTest,
                         testing::Values(ExternalFileReportOutcome::ACKNOWLEDGED,
                                         ExternalFileReportOutcome::REJECTED,
                                         ExternalFileReportOutcome::AMBIGUOUS));

TEST_F(VDeltaLakeTableWriterTest, WriteErrorRemovesRolledAndOpenFiles) {
    auto target = sink(false);
    target.deltalake_table_sink.__set_target_file_size_bytes(1);
    VDeltaLakeTableWriter writer(target, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"one"});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    auto bad = input({"two"});
    auto& column = bad.get_by_position(0);
    column.column = make_nullable(column.column, true);
    column.type = make_nullable(column.type);
    EXPECT_FALSE(writer.write_prepared_block(bad).ok());
    EXPECT_TRUE(fs::is_empty(root));
}

TEST_F(VDeltaLakeTableWriterTest, OuterCancellationAfterEosDeletesAllFiles) {
    auto target = sink(false);
    VDeltaLakeTableWriter writer(target, exprs);
    writer.defer_file_cleanup_until_outer_close();
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"one"});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    const auto files = commits();
    ASSERT_EQ(1, files.size());
    EXPECT_TRUE(fs::exists(physical(files[0])));
    writer.finish_deferred_file_cleanup(Status::Cancelled("outer cancelled"));
    EXPECT_FALSE(fs::exists(physical(files[0])));
}

TEST_F(VDeltaLakeTableWriterTest, IcebergV3PreservesRowLineageFieldIdsAndMaterializedPartitions) {
    auto target = sink(true, true, TDeltaLakeColumnMappingMode::ID);
    auto& delta = target.deltalake_table_sink;
    delta.__set_materialized_row_id_column_name("_rid");
    delta.__set_materialized_row_commit_version_column_name("_ver");
    auto& fields = delta.write_schema.root_field.fields;
    fields.push_back(deltalake::test::field("_rid", TPrimitiveType::BIGINT, true, 2147483540));
    fields.push_back(deltalake::test::field("_ver", TPrimitiveType::BIGINT, true, 2147483539));
    EXPECT_EQ(2, VDeltaLakeTableWriter::data_field_count(delta));

    DataTypes tracked_types = types;
    for (int i = 0; i < 2; ++i) {
        tracked_types.push_back(make_nullable(std::make_shared<DataTypeInt64>()));
    }
    auto tracked_exprs = MockSlotRef::create_mock_contexts(tracked_types);
    VDeltaLakeTableWriter writer(target, tracked_exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({"p1", "p1"});
    for (int i = 0; i < 2; ++i) {
        auto values = ColumnInt64::create();
        values->insert_value(i + 3);
        values->insert_value(i + 7);
        block.insert(
                {make_nullable(std::move(values)), tracked_types[2 + i], i == 0 ? "_rid" : "_ver"});
    }
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    const auto files = commits();
    ASSERT_EQ(1, files.size());
    auto reader = ::parquet::ParquetFileReader::OpenFile(physical(files.front()).string(), false);
    const auto* schema = reader->metadata()->schema();
    ASSERT_EQ(4, schema->num_columns());
    EXPECT_EQ(1, schema->Column(0)->schema_node()->field_id());
    EXPECT_EQ(2, schema->Column(1)->schema_node()->field_id());
    EXPECT_EQ(2147483540, schema->Column(2)->schema_node()->field_id());
    EXPECT_EQ(2147483539, schema->Column(3)->schema_node()->field_id());
}

TEST_F(VDeltaLakeTableWriterTest,
       OptimizeRewriteMaterializesHiddenRowTrackingColumnsAndExcludesStats) {
    auto target = sink(true, false);
    target.deltalake_table_sink.__set_materialized_row_id_column_name("_row-id-col-uuid");
    target.deltalake_table_sink.__set_materialized_row_commit_version_column_name(
            "_row-commit-version-col-uuid");

    DataTypes tracked_types = types;
    tracked_types.push_back(make_nullable(std::make_shared<DataTypeInt64>()));
    tracked_types.push_back(make_nullable(std::make_shared<DataTypeInt64>()));
    auto tracked_exprs = MockSlotRef::create_mock_contexts(tracked_types);

    VDeltaLakeTableWriter writer(target, tracked_exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());

    auto block = input({"p1", "p1"});
    auto row_ids = ColumnInt64::create();
    row_ids->insert_value(107);
    row_ids->insert_value(205);
    auto row_vers = ColumnInt64::create();
    row_vers->insert_value(3);
    row_vers->insert_value(9);
    block.insert({make_nullable(std::move(row_ids)), tracked_types[2], "__DORIS_DELTA_ROW_ID__"});
    block.insert({make_nullable(std::move(row_vers)), tracked_types[3],
                  "__DORIS_DELTA_ROW_COMMIT_VERSION__"});

    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());

    const auto files = commits();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ(2, files[0].row_count);
    EXPECT_EQ(0, files[0].column_stats.null_counts.count("_row-id-col-uuid"));
    EXPECT_EQ(0, files[0].column_stats.null_counts.count("_row-commit-version-col-uuid"));

    auto source = arrow::io::ReadableFile::Open(physical(files[0]).string());
    ASSERT_TRUE(source.ok()) << source.status();
    auto reader = ::parquet::arrow::OpenFile(*source, arrow::default_memory_pool());
    ASSERT_TRUE(reader.ok()) << reader.status();
    auto table_res = (*reader)->ReadTable();
    ASSERT_TRUE(table_res.ok()) << table_res.status();
    ASSERT_EQ(3, (*table_res)->num_columns());
    EXPECT_EQ("k", (*table_res)->schema()->field(0)->name());
    EXPECT_EQ("_row-id-col-uuid", (*table_res)->schema()->field(1)->name());
    EXPECT_EQ("_row-commit-version-col-uuid", (*table_res)->schema()->field(2)->name());
    const auto& ids_chunk =
            static_cast<const arrow::Int64Array&>(*(*table_res)->column(1)->chunk(0));
    const auto& vers_chunk =
            static_cast<const arrow::Int64Array&>(*(*table_res)->column(2)->chunk(0));
    EXPECT_EQ(107, ids_chunk.Value(0));
    EXPECT_EQ(205, ids_chunk.Value(1));
    EXPECT_EQ(3, vers_chunk.Value(0));
    EXPECT_EQ(9, vers_chunk.Value(1));
}

} // namespace doris
