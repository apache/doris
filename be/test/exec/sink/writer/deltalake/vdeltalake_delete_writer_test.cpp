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

#include "exec/sink/writer/deltalake/vdeltalake_delete_writer.h"

#include <arrow/array/array_binary.h>
#include <arrow/array/array_primitive.h>
#include <arrow/io/file.h>
#include <arrow/scalar.h>
#include <arrow/table.h>
#include <gen_cpp/DataSinks_types.h>
#include <gtest/gtest.h>
#include <parquet/arrow/reader.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <set>
#include <vector>

#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "exec/common/endian.h"
#include "exec/sink/sink_common.h"
#include "exec/sink/writer/deltalake/delta_test_schema.h"
#include "format/table/iceberg_delete_file_reader_helper.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/timezone_utils.h"
#include "util/uid_util.h"

namespace doris {

class VDeltaLakeDeleteWriterTest : public testing::Test {
protected:
    std::filesystem::path parquet;
    std::filesystem::path first;
    std::filesystem::path second;
    std::filesystem::path root;
    const std::string table = "s3a://example/table/";
    DataTypes types {std::make_shared<DataTypeInt8>(),
                     std::make_shared<DataTypeStruct>(
                             DataTypes {make_nullable(std::make_shared<DataTypeString>()),
                                        make_nullable(std::make_shared<DataTypeInt64>())},
                             Strings {"file_path", "row_position"})};
    VExprContextSPtrs exprs = MockSlotRef::create_mock_contexts(types);
    RuntimeState state;
    RuntimeProfile profile {"DeltaDelete"};
    std::shared_ptr<TDeltaLakeTableSink> sink = std::make_shared<TDeltaLakeTableSink>();

    void SetUp() override {
        const char* repo = std::getenv("ROOT");
        ASSERT_NE(nullptr, repo);
        ASSERT_NE('\0', *repo);
        const auto fixtures =
                std::filesystem::path(repo) / "be/test/format_v2/table/test_data/deltalake";
        parquet = fixtures / "part-00000-90177277-75c2-48db-92a2-20dcba39fd06-c000.snappy.parquet";
        first = fixtures / "deletion_vector_37d10da3-70a1-4730-bc58-3b44f9617505.bin";
        second = fixtures / "deletion_vector_3d8a467a-2fbd-4d35-8e3a-775894a30576.bin";
        const auto dir = std::filesystem::temp_directory_path() /
                         ("delta_dv_" + UniqueId::gen_uid().to_string());
        ASSERT_TRUE(std::filesystem::create_directory(dir));
        root = dir;
        TQueryOptions options;
        options.__set_supports_external_file_report_ack(true);
        state.set_query_options(options);
        sink->__set_output_path(root.string());
        sink->__set_original_output_path(table);
        sink->__set_file_type(TFileType::FILE_LOCAL);
        sink->__set_write_mode(TDeltaLakeWriteMode::DELETE_DV);
        sink->__set_dv_random_prefix_length(0);
        sink->__set_delete_target_files({});
    }

    void TearDown() override {
        if (!root.empty()) {
            std::filesystem::remove_all(root);
        }
    }

    static std::string read(const std::filesystem::path& path) {
        std::ifstream file(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>());
    }

    TDeltaLakeDeleteTargetFile& target(const std::string& name, int64_t count = 50) {
        auto& file = sink->delete_target_files[name];
        file.__set_original_file_path(name);
        file.__set_physical_file_path(parquet.string());
        file.__set_file_size(std::filesystem::file_size(parquet));
        file.__set_num_records(count);
        return file;
    }

    TDeltaLakeDeletionVectorDesc old(bool embedded = false) {
        TDeltaLakeDeletionVectorDesc dv;
        dv.__set_cardinality(1);
        dv.__set_size_in_bytes(34);
        if (embedded) {
            dv.__set_inline_data(read(first).substr(5, 34));
        } else {
            dv.__set_path(first.string());
            dv.__set_offset(1);
        }
        return dv;
    }

    Block input(const std::vector<std::pair<std::string, int64_t>>& rows, int8_t operation = 2,
                bool null_path = false, bool null_position = false) {
        auto paths = ColumnString::create();
        auto positions = ColumnInt64::create();
        for (const auto& [path, pos] : rows) {
            paths->insert_data(path.data(), path.size());
            positions->insert_value(pos);
        }
        Columns fields {make_nullable(std::move(paths), null_path),
                        make_nullable(std::move(positions), null_position)};
        auto op = ColumnInt8::create();
        op->insert_value(operation);
        return Block({{ColumnConst::create(std::move(op), rows.size()), types[0], "operation"},
                      {ColumnStruct::create(std::move(fields)), types[1], "row_id"}});
    }

    std::vector<TDeltaLakeCommitData> reports() {
        std::vector<TDeltaLakeCommitData> result;
        state.append_deltalake_commit_datas(&result);
        return result;
    }

    std::filesystem::path output(const TDeltaLakeCommitData& report) {
        EXPECT_TRUE(report.file_path.starts_with(table));
        return root / report.file_path.substr(table.size());
    }

    void verify(const TDeltaLakeCommitData& entry, const std::vector<uint64_t>& expected) {
        ASSERT_EQ(TDeltaLakeCommitEntryType::UPDATE_DELETION_VECTOR, entry.entry_type);
        auto file = read(output(entry));
        ASSERT_EQ(file.size(), entry.file_size);
        ASSERT_EQ('\x01', file[0]);
        ASSERT_GE(entry.dv_offset, 1);
        ASSERT_LE(entry.dv_offset + entry.dv_size_in_bytes + 8, entry.file_size);
        const char* frame = file.data() + entry.dv_offset;
        ASSERT_EQ(entry.dv_size_in_bytes, BigEndian::Load32(frame));
        EXPECT_EQ(std::string("\xD1\xD3\x39\x64", 4), std::string(frame + 4, 4));
        DeletionVector decoded;
        ASSERT_TRUE(
                decode_iceberg_deletion_vector_buffer(frame, entry.dv_size_in_bytes + 8, &decoded)
                        .ok());
        EXPECT_EQ(expected.size(), decoded.cardinality());
        EXPECT_EQ(entry.dv_cardinality, decoded.cardinality());
        for (auto pos : expected) {
            EXPECT_TRUE(decoded.contains(pos));
        }
    }
};

TEST_F(VDeltaLakeDeleteWriterTest, MatchesSparkBytesAfterDiskAndInlineMergesWithFooterCount) {
    target("p=a/f%20a").__set_existing_deletion_vector(old());
    target("p=b/f").__set_existing_deletion_vector(old(true));
    sink->delete_target_files.at("p=a/f%20a").__isset.num_records = false;
    sink->__set_dv_random_prefix_length(3);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto rows = input({{"p=a/f%20a", 7}, {"p=b/f", 7}, {"p=a/f%20a", 7}});
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    ASSERT_TRUE(reports().empty());
    auto status = writer.close(Status::OK());
    ASSERT_TRUE(status.ok()) << status;
    auto data = reports();
    ASSERT_EQ(2, data.size());
    EXPECT_EQ("p=a/f%20a", data[0].referenced_data_file_path);
    EXPECT_EQ("p=b/f", data[1].referenced_data_file_path);
    EXPECT_EQ(1, data[0].dv_offset);
    EXPECT_EQ(45, data[1].dv_offset);
    EXPECT_EQ(data[0].file_path, data[1].file_path);
    EXPECT_EQ(data[0].dv_uuid_encoded, data[1].dv_uuid_encoded);
    auto file = read(output(data[0]));
    ASSERT_EQ(89, file.size());
    for (const auto& entry : data) {
        EXPECT_EQ(1, entry.affected_rows);
        EXPECT_EQ(50, entry.source_num_records);
        EXPECT_EQ(23, entry.dv_uuid_encoded.size());
        EXPECT_TRUE(entry.file_path.starts_with(table + entry.dv_uuid_encoded.substr(0, 3) +
                                                "/deletion_vector_"));
        EXPECT_EQ(read(second).substr(1), file.substr(entry.dv_offset, 44));
        verify(entry, {0, 7});
    }
    EXPECT_EQ(1, state._external_file_report_state->rejected_report_cleanups.size());
    state.finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);
    EXPECT_FALSE(std::filesystem::exists(output(data[0])));
    EXPECT_TRUE(std::filesystem::exists(first));
    EXPECT_TRUE(std::filesystem::exists(parquet));
}

TEST_F(VDeltaLakeDeleteWriterTest, RejectsFalseFullRemovalWithPriorDeletes) {
    target("all", 3).__set_existing_deletion_vector(old());
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto rows = input({{"all", 2}, {"all", 1}});
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    auto status = writer.close(Status::OK());
    EXPECT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("numRecords"));
    EXPECT_TRUE(reports().empty());
    EXPECT_TRUE(std::filesystem::is_empty(root));
}

TEST_F(VDeltaLakeDeleteWriterTest, FullRemovalCountsOnlyNewHitsAndDoesNotAllocateADv) {
    target("all").__set_existing_deletion_vector(old());
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    std::vector<std::pair<std::string, int64_t>> hits {{"all", 2}};
    for (int i = 1; i < 50; ++i) {
        hits.emplace_back("all", i);
    }
    auto rows = input(hits);
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto data = reports();
    ASSERT_EQ(1, data.size());
    EXPECT_EQ(TDeltaLakeCommitEntryType::REMOVE_WHOLE_FILE, data[0].entry_type);
    EXPECT_EQ(49, data[0].affected_rows);
    EXPECT_EQ(50, data[0].source_num_records);
    EXPECT_FALSE(data[0].__isset.file_path);
    EXPECT_FALSE(data[0].__isset.dv_cardinality);
    EXPECT_TRUE(std::filesystem::is_empty(root));
}

TEST_F(VDeltaLakeDeleteWriterTest, CancellationBeforeEosDiscardsHitsWithoutOpeningAnOutput) {
    target("data");
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto rows = input({{"data", 3}, {"data", 3}, {"data", 4}});
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    ASSERT_EQ(2, writer._positions.at("data").hits.cardinality());
    EXPECT_FALSE(writer.close(Status::Cancelled("cancelled before EOS")).ok());
    EXPECT_TRUE(writer._positions.empty());
    EXPECT_TRUE(reports().empty());
    EXPECT_TRUE(std::filesystem::is_empty(root));
}

TEST_F(VDeltaLakeDeleteWriterTest, RollsBeforeCrossingTheFileTargetAndPreservesWidePositions) {
    constexpr int64_t high = (1LL << 32) + 8;
    target("a", high + 2);
    target("b");
    target("c");
    sink->__set_target_file_size_bytes(43);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    std::vector<std::pair<std::string, int64_t>> hits {{"a", high}, {"c", 1}, {"a", 1}};
    for (int i = 0; i < 50; ++i) {
        hits.emplace_back("b", i);
    }
    auto rows = input(hits);
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto data = reports();
    ASSERT_EQ(3, data.size());
    ASSERT_FALSE(data[1].__isset.file_path);
    ASSERT_FALSE(data[1].__isset.file_size);
    EXPECT_NE(data[0].file_path, data[2].file_path);
    EXPECT_EQ(1, data[0].dv_offset);
    EXPECT_EQ(1, data[2].dv_offset);
    EXPECT_EQ(20, data[0].dv_uuid_encoded.size());
    verify(data[0], {1, high});
    verify(data[2], {1});
    state.finalize_external_file_report_cleanup(ExternalFileReportOutcome::ACKNOWLEDGED);
    EXPECT_TRUE(std::filesystem::exists(output(data[0])));
    EXPECT_TRUE(std::filesystem::exists(output(data[2])));
}

TEST_F(VDeltaLakeDeleteWriterTest, ReusedInputKeepsIndependentPortableFramesAndChecksums) {
    constexpr int64_t high = (1LL << 32) + 7;
    target("a", high + 2);
    target("b");
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto rows = input({{"a", 12}, {"a", high}});
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    rows = input({{"b", 42}});
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());

    const auto data = reports();
    ASSERT_EQ(2, data.size());
    ASSERT_EQ(data[0].file_path, data[1].file_path);
    EXPECT_EQ(data[0].dv_offset + data[0].dv_size_in_bytes + 8, data[1].dv_offset);
    verify(data[0], {12, high});
    verify(data[1], {42});

    auto bytes = read(output(data[0]));
    const size_t size = data[0].dv_size_in_bytes + 8;
    ASSERT_LE(data[0].dv_offset + size, bytes.size());
    char* frame = bytes.data() + data[0].dv_offset;
    frame[size - 1] ^= 1;
    DeletionVector decoded;
    auto status = decode_iceberg_deletion_vector_buffer(frame, size, &decoded);
    EXPECT_NE(status.to_string().find("CRC32 mismatch"), std::string::npos) << status;
    state.finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);
}

TEST_F(VDeltaLakeDeleteWriterTest, MergesNonzeroSharedFrameOffsetAndRetainsFilesAfterLostAck) {
    std::string raw = read(first) + read(second).substr(1);
    auto existing = root / "existing.bin";
    std::ofstream(existing, std::ios::binary).write(raw.data(), raw.size());
    auto descriptor = old();
    descriptor.__set_offset(43);
    descriptor.__set_size_in_bytes(36);
    descriptor.__set_cardinality(2);
    descriptor.__set_path(existing.string());
    target("file").__set_existing_deletion_vector(descriptor);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto rows = input({{"file", 14}});
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto data = reports();
    ASSERT_EQ(1, data.size());
    verify(data[0], {0, 7, 14});
    state.finalize_external_file_report_cleanup(ExternalFileReportOutcome::AMBIGUOUS);
    state.finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);
    EXPECT_TRUE(std::filesystem::exists(output(data[0])));
    EXPECT_EQ(raw, read(existing));
}

TEST_F(VDeltaLakeDeleteWriterTest, RejectsBadOperationsUnknownPathsAndNullLocatorsBeforeWriting) {
    target("data");
    for (auto bad : {input({{"data", 1}}, 1), input({{"other", 1}}), input({{"data", -1}}),
                     input({{"data", 0}}, 2, true), input({{"data", 1}}, 2, false, true)}) {
        VDeltaLakeDeleteWriter writer(sink, exprs);
        ASSERT_TRUE(writer.open(&state, &profile).ok());
        EXPECT_FALSE(writer.write_prepared_block(bad).ok());
    }
    auto null_id = input({{"data", 1}});
    auto& column = null_id.get_by_position(1);
    column.column = make_nullable(column.column, true);
    column.type = make_nullable(column.type);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    EXPECT_FALSE(writer.write_prepared_block(null_id).ok());
    EXPECT_TRUE(reports().empty());
    EXPECT_TRUE(std::filesystem::is_empty(root));
}

TEST_F(VDeltaLakeDeleteWriterTest, RejectsMissingOrCorruptInputsAndReclaimsEarlierOutputs) {
    sink->__set_target_file_size_bytes(1);
    target("a");
    target("b");
    auto& source = target("z");
    std::string bytes = read(first);
    bytes.back() ^= 1;
    auto bad_crc = root / "corrupt.bin";
    std::ofstream(bad_crc, std::ios::binary).write(bytes.data(), bytes.size());
    for (int error = 0; error < 10; ++error) {
        SCOPED_TRACE(error);
        auto dv = old();
        int64_t pos = 5;
        source.__set_num_records(50);
        source.__set_file_size(std::filesystem::file_size(parquet));
        switch (error) {
        case 0:
            pos = 0;
            break;
        case 1:
            pos = 50;
            break;
        case 2:
            dv.__set_cardinality(2);
            break;
        case 3:
            dv.__set_path((root / "missing.bin").string());
            break;
        case 4:
            dv.__set_path(bad_crc.string());
            break;
        case 5:
            dv.__set_offset(2);
            break;
        case 6:
            dv.__isset.size_in_bytes = false;
            break;
        case 7:
            dv.__set_inline_data("bad");
            break;
        case 8:
            dv.__set_path(second.string());
            dv.__set_cardinality(2);
            dv.__set_size_in_bytes(36);
            source.__set_num_records(7);
            break;
        case 9:
            source.__isset.num_records = false;
            source.__set_file_size(100);
            break;
        }
        source.__set_existing_deletion_vector(dv);
        VDeltaLakeDeleteWriter writer(sink, exprs);
        ASSERT_TRUE(writer.open(&state, &profile).ok());
        auto rows = input({{"a", 1}, {"b", 2}, {"z", pos}});
        ASSERT_TRUE(writer.write_prepared_block(rows).ok());
        EXPECT_FALSE(writer.close(Status::OK()).ok());
        EXPECT_TRUE(reports().empty());
        ASSERT_EQ(1, std::distance(std::filesystem::directory_iterator(root),
                                   std::filesystem::directory_iterator {}));
        EXPECT_EQ(bytes, read(bad_crc));
    }
}

TEST_F(VDeltaLakeDeleteWriterTest, OutputOwnershipStaysLocalThroughOuterCloseAndReportLimit) {
    target("x");
    auto rows = input({{"x", 1}});
    VDeltaLakeDeleteWriter writer(sink, exprs);
    writer.defer_file_cleanup_until_outer_close();
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto data = reports();
    ASSERT_EQ(1, data.size());
    ASSERT_TRUE(std::filesystem::exists(output(data[0])));
    writer.finish_deferred_file_cleanup(Status::Cancelled("outer cancellation"));
    EXPECT_TRUE(std::filesystem::is_empty(root));
    auto options = state.query_options();
    options.__set_coordinator_thrift_max_message_size(1024 * 1024);
    state.set_query_options(options);
    VDeltaLakeDeleteWriter rejected(sink, exprs);
    ASSERT_TRUE(rejected.open(&state, &profile).ok());
    ASSERT_TRUE(rejected.write_prepared_block(rows).ok());
    EXPECT_FALSE(rejected.close(Status::OK()).ok());
    EXPECT_TRUE(std::filesystem::is_empty(root));
}

TEST_F(VDeltaLakeDeleteWriterTest,
       RejectsLegacyCoordinatorOrMalformedDeletePlanAndSkipsEmptyInput) {
    size_t bytes = 0;
    EXPECT_TRUE(calculate_delta_deletion_vector_frame_size((1ULL << 30) - 12, &bytes).ok());
    EXPECT_EQ(1ULL << 30, bytes);
    EXPECT_FALSE(calculate_delta_deletion_vector_frame_size((1ULL << 30) - 11, &bytes).ok());
    EXPECT_FALSE(
            calculate_delta_deletion_vector_frame_size(std::numeric_limits<size_t>::max(), &bytes)
                    .ok());
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    EXPECT_TRUE(reports().empty());
    sink->__isset.delete_target_files = false;
    EXPECT_FALSE(writer.open(&state, &profile).ok());
    sink->__isset.delete_target_files = true;
    sink->__set_dv_random_prefix_length(-1);
    EXPECT_FALSE(writer.open(&state, &profile).ok());
    sink->__set_dv_random_prefix_length(0);
    sink->__set_write_mode(TDeltaLakeWriteMode::APPEND);
    EXPECT_FALSE(writer.open(&state, &profile).ok());
    sink->__set_write_mode(TDeltaLakeWriteMode::DELETE_DV);
    state.set_query_options(TQueryOptions());
    EXPECT_FALSE(writer.open(&state, &profile).ok());
}
class VDeltaLakeCowWriterTest : public VDeltaLakeDeleteWriterTest {
protected:
    static void SetUpTestSuite() { TimezoneUtils::load_timezones_to_cache(); }

    void SetUp() override {
        VDeltaLakeDeleteWriterTest::SetUp();
        previous = ExecEnv::GetInstance()->_arrow_memory_pool;
        ExecEnv::GetInstance()->_arrow_memory_pool = arrow::default_memory_pool();
        state.set_timezone("UTC");
        auto options = state.query_options();
        options.__set_batch_size(8);
        state.set_query_options(options);
        sink->__set_write_mode(TDeltaLakeWriteMode::DELETE_COW);
        sink->__set_cow_scan_params(TFileScanRangeParams());
        sink->__set_cow_write_schema(deltalake::test::schema(
                {deltalake::test::field("id", TPrimitiveType::BIGINT, true)}));
        sink->__set_change_data_feed_enabled(false);
        sink->__set_target_file_size_bytes(1);
        sink->__set_collect_column_stats(true);
        sink->__set_stats_min_max_paths({"id"});
        sink->__set_stats_null_count_paths({"id"});
    }

    void TearDown() override {
        ExecEnv::GetInstance()->_arrow_memory_pool = previous;
        VDeltaLakeDeleteWriterTest::TearDown();
    }

    void check_ids(const TDeltaLakeCommitData& report, std::vector<int64_t>* ids) {
        auto path = output(report);
        ASSERT_EQ(report.file_size, std::filesystem::file_size(path));
        auto source = arrow::io::ReadableFile::Open(path.string());
        ASSERT_TRUE(source.ok()) << source.status();
        auto reader = ::parquet::arrow::OpenFile(*source, arrow::default_memory_pool());
        ASSERT_TRUE(reader.ok()) << reader.status();
        auto data = (*reader)->ReadTable();
        ASSERT_TRUE(data.ok()) << data.status();
        ASSERT_EQ(report.row_count, (*data)->num_rows());
        for (const auto& chunk : (*data)->column(0)->chunks()) {
            const auto& column = static_cast<const arrow::Int64Array&>(*chunk);
            ASSERT_EQ(0, column.null_count());
            for (int64_t i = 0; i < column.length(); ++i) {
                ids->push_back(column.Value(i));
            }
        }
    }

    arrow::MemoryPool* previous = nullptr;
};

TEST_F(VDeltaLakeCowWriterTest, ExplicitChangeFilesIncludeEveryNewDeleteEvenWhenNoSurvivorsRemain) {
    sink->__set_change_data_feed_enabled(true);
    const auto foreign = root / "_change_data" / "prior.parquet";
    std::filesystem::create_directories(foreign.parent_path());
    std::ofstream(foreign) << "prior";
    sink->__set_target_file_size_bytes(1024 * 1024);
    target("all").__set_existing_deletion_vector(old());
    target("some").__set_existing_deletion_vector(old(true));
    std::vector<std::pair<std::string, int64_t>> hits {{"some", 5}, {"some", 11}, {"some", 5}};
    for (int i = 1; i < 50; ++i) {
        hits.emplace_back("all", i);
    }
    auto block = input(hits);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    auto status = writer.close(Status::OK());
    ASSERT_TRUE(status.ok()) << status;
    // One partial source with a prior DV and one CDC-only source.
    auto* scan = profile.get_child("DeltaRewriteScan");
    ASSERT_NE(nullptr, scan);
    ASSERT_NE(nullptr, scan->get_counter("FileNum"));
    EXPECT_EQ(2, scan->get_counter("FileNum")->value());
    auto data = reports();
    ASSERT_EQ(5, data.size());
    int64_t deletes = 0;
    std::map<std::string, std::vector<int64_t>> changes;
    for (const auto& item : data) {
        if (item.entry_type == TDeltaLakeCommitEntryType::REMOVE_WHOLE_FILE) {
            deletes += item.affected_rows;
        } else if (item.entry_type == TDeltaLakeCommitEntryType::ADD_CDC_FILE) {
            EXPECT_TRUE(item.file_path.starts_with(table + "_change_data/cdc-"));
            EXPECT_FALSE(item.__isset.column_stats);
            check_ids(item, &changes[item.referenced_data_file_path]);
            auto raw = arrow::io::ReadableFile::Open(output(item).string());
            ASSERT_TRUE(raw.ok());
            auto reader = ::parquet::arrow::OpenFile(*raw, arrow::default_memory_pool());
            ASSERT_TRUE(reader.ok());
            auto content = (*reader)->ReadTable();
            ASSERT_TRUE(content.ok());
            ASSERT_EQ(2, (*content)->num_columns());
            EXPECT_EQ("_change_type", (*content)->field(1)->name());
            for (const auto& chunk : (*content)->column(1)->chunks()) {
                const auto& column = static_cast<const arrow::StringArray&>(*chunk);
                for (int64_t i = 0; i < column.length(); ++i) {
                    EXPECT_EQ("delete", column.GetString(i));
                }
            }
        } else {
            ASSERT_EQ(TDeltaLakeCommitEntryType::ADD_DATA_FILE, item.entry_type);
            EXPECT_EQ("some", item.referenced_data_file_path);
            EXPECT_EQ(47, item.row_count);
        }
    }
    EXPECT_EQ(51, deletes);
    ASSERT_EQ(49, changes.at("all").size());
    for (int i = 1; i < 50; ++i) {
        EXPECT_EQ(i, changes.at("all")[i - 1]);
    }
    EXPECT_EQ((std::vector<int64_t> {5, 11}), changes.at("some"));
    state.finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);
    for (const auto& item : data) {
        if (item.__isset.file_path) {
            EXPECT_FALSE(std::filesystem::exists(output(item)));
        }
    }
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
        EXPECT_TRUE(entry.is_directory() || entry.path() == foreign) << entry.path();
    }
    EXPECT_EQ("prior", read(foreign));
}

TEST_F(VDeltaLakeCowWriterTest, OneScanRollsBothStreamsAndSplitsTheFinalBatch) {
    sink->__set_change_data_feed_enabled(true);
    target("source");
    // Eight rows per batch. Delete the entire first batch, keep the second, then
    // alternate through the final two rows. The one-byte target forces both streams to roll.
    std::vector<std::pair<std::string, int64_t>> hits;
    std::vector<int64_t> kept;
    std::vector<int64_t> deleted;
    for (int64_t i = 0; i < 50; ++i) {
        if (i < 8 || (i >= 16 && i % 2 == 0)) {
            hits.emplace_back("source", i);
            deleted.push_back(i);
        } else {
            kept.push_back(i);
        }
    }
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input(hits);
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    auto status = writer.close(Status::OK());
    ASSERT_TRUE(status.ok()) << status;
    auto* scan = profile.get_child("DeltaRewriteScan");
    ASSERT_NE(nullptr, scan);
    ASSERT_NE(nullptr, scan->get_counter("FileNum"));
    EXPECT_EQ(1, scan->get_counter("FileNum")->value());
    int data_files = 0;
    int change_files = 0;
    std::vector<int64_t> actual_kept;
    std::vector<int64_t> actual_deleted;
    for (const auto& entry : reports()) {
        if (entry.entry_type == TDeltaLakeCommitEntryType::ADD_CDC_FILE) {
            ++change_files;
            check_ids(entry, &actual_deleted);
        } else if (entry.entry_type == TDeltaLakeCommitEntryType::ADD_DATA_FILE) {
            ++data_files;
            check_ids(entry, &actual_kept);
        } else {
            EXPECT_EQ(TDeltaLakeCommitEntryType::REMOVE_WHOLE_FILE, entry.entry_type);
            EXPECT_EQ(deleted.size(), entry.affected_rows);
        }
    }
    EXPECT_GT(data_files, 1);
    EXPECT_GT(change_files, 1);
    EXPECT_EQ(kept, actual_kept);
    EXPECT_EQ(deleted, actual_deleted);
}

TEST_F(VDeltaLakeCowWriterTest, RejectsChangeEventsOverlappingPreviousDeletes) {
    sink->__set_change_data_feed_enabled(true);
    target("source").__set_existing_deletion_vector(old());
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({{"source", 0}, {"source", 8}});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    const auto status = writer.close(Status::OK());
    EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
    EXPECT_NE(status.to_string().find("overlaps the existing vector"), std::string::npos);
    EXPECT_TRUE(reports().empty());
    EXPECT_TRUE(std::filesystem::is_empty(root));
}

TEST_F(VDeltaLakeCowWriterTest, CountMismatchDiscardsBothRolledStreams) {
    sink->__set_change_data_feed_enabled(true);
    // The file has 50 rows. The wrong count is only detected after closing both writers.
    target("source", 51).__set_existing_deletion_vector(old());
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({{"source", 1}, {"source", 17}, {"source", 49}});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    auto status = writer.close(Status::OK());
    EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
    EXPECT_TRUE(reports().empty());
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
        EXPECT_TRUE(entry.is_directory()) << entry.path();
    }
    EXPECT_TRUE(std::filesystem::exists(parquet));
}

TEST_F(VDeltaLakeCowWriterTest, RepeatedRewritesPreferOldMaterializedIdsToNewDefaultRanges) {
    sink->__set_target_file_size_bytes(1024 * 1024);
    sink->__set_materialized_row_id_column_name("_row-id-col-1");
    sink->__set_materialized_row_commit_version_column_name("_row-version-col-1");
    auto& original = target("old");
    original.__set_existing_deletion_vector(old());
    original.__set_base_row_id(100);
    original.__set_default_row_commit_version(7);
    for (int round = 0; round < 2; ++round) {
        const std::string name = round == 0 ? "old" : "next";
        RuntimeProfile stats("lineage " + name);
        VDeltaLakeDeleteWriter writer(sink, exprs);
        ASSERT_TRUE(writer.open(&state, &stats).ok());
        auto block = input({{name, 3}});
        ASSERT_TRUE(writer.write_prepared_block(block).ok());
        auto status = writer.close(Status::OK());
        ASSERT_TRUE(status.ok()) << status;
        auto all = reports();
        auto it = std::ranges::find_if(all, [&](const auto& entry) {
            return entry.entry_type == TDeltaLakeCommitEntryType::ADD_DATA_FILE &&
                   entry.referenced_data_file_path == name;
        });
        ASSERT_NE(all.end(), it);
        const auto path = output(*it);
        auto input_file = arrow::io::ReadableFile::Open(path.string());
        ASSERT_TRUE(input_file.ok());
        auto reader = ::parquet::arrow::OpenFile(*input_file, arrow::default_memory_pool());
        ASSERT_TRUE(reader.ok());
        auto content = (*reader)->ReadTable();
        ASSERT_TRUE(content.ok());
        auto data = *content;
        ASSERT_EQ(3, data->num_columns());
        EXPECT_EQ(48 - round, data->num_rows());
        EXPECT_EQ("_row-id-col-1", data->field(1)->name());
        EXPECT_EQ("_row-version-col-1", data->field(2)->name());
        for (int64_t i = 0; i < data->num_rows(); ++i) {
            auto id = data->column(0)->GetScalar(i);
            auto row_id = data->column(1)->GetScalar(i);
            auto version = data->column(2)->GetScalar(i);
            ASSERT_TRUE(id.ok() && row_id.ok() && version.ok());
            ASSERT_TRUE((*id)->is_valid && (*row_id)->is_valid && (*version)->is_valid);
            EXPECT_EQ(100 + static_cast<const arrow::Int64Scalar&>(**id).value,
                      static_cast<const arrow::Int64Scalar&>(**row_id).value);
            EXPECT_EQ(7, static_cast<const arrow::Int64Scalar&>(**version).value);
        }
        if (round == 0) {
            auto& rewritten = target("next", it->row_count);
            rewritten.__set_physical_file_path(path.string());
            rewritten.__set_file_size(it->file_size);
            rewritten.__set_base_row_id(150);
            rewritten.__set_default_row_commit_version(8);
        }
    }
}

TEST_F(VDeltaLakeCowWriterTest, TrackingRequiresBothNamesAndPhysicalDefaults) {
    auto& file = target("tracked");
    file.__set_default_row_commit_version(1);
    sink->__set_materialized_row_id_column_name("rid");
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_FALSE(writer.open(&state, &profile).ok());
    sink->__set_materialized_row_commit_version_column_name("version");
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({{"tracked", 1}});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    ASSERT_FALSE(writer.close(Status::OK()).ok());
    EXPECT_TRUE(reports().empty());
    EXPECT_TRUE(std::filesystem::is_empty(root));
}

TEST_F(VDeltaLakeCowWriterTest, RejectsFalseFullRemovalBeforeWritingChangeEvents) {
    sink->__set_change_data_feed_enabled(true);
    target("source", 2);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({{"source", 0}, {"source", 1}});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    auto status = writer.close(Status::OK());
    EXPECT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("numRecords"));
    EXPECT_TRUE(reports().empty());
    EXPECT_TRUE(std::filesystem::is_empty(root));
}

TEST_F(VDeltaLakeCowWriterTest, ReopensAllRowsWithoutRevivingPriorDeletesAndRollsSurvivors) {
    target("source").__set_existing_deletion_vector(old());
    target("unaffected");
    target("all");
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    std::vector<std::pair<std::string, int64_t>> hits {
            {"source", 7}, {"source", 49}, {"source", 7}};
    for (int i = 0; i < 50; ++i) {
        hits.emplace_back("all", i);
    }
    auto block = input(hits);
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    auto status = writer.close(Status::OK());
    ASSERT_TRUE(status.ok()) << status;
    // Without CDF, the fully deleted source needs no scan and the partial one needs one.
    auto* scan = profile.get_child("DeltaRewriteScan");
    ASSERT_NE(nullptr, scan);
    ASSERT_NE(nullptr, scan->get_counter("FileNum"));
    EXPECT_EQ(1, scan->get_counter("FileNum")->value());
    std::vector<int64_t> ids;
    std::map<std::string, int64_t> removed;
    int outputs = 0;
    for (const auto& entry : reports()) {
        if (entry.entry_type == TDeltaLakeCommitEntryType::REMOVE_WHOLE_FILE) {
            EXPECT_TRUE(
                    removed.emplace(entry.referenced_data_file_path, entry.affected_rows).second);
            EXPECT_FALSE(entry.__isset.file_path);
        } else {
            ASSERT_EQ(TDeltaLakeCommitEntryType::ADD_DATA_FILE, entry.entry_type);
            ASSERT_EQ("source", entry.referenced_data_file_path);
            EXPECT_FALSE(entry.__isset.dv_uuid_encoded);
            EXPECT_TRUE(entry.__isset.column_stats);
            check_ids(entry, &ids);
            ++outputs;
        }
    }
    EXPECT_GT(outputs, 1);
    ASSERT_EQ(2, removed.size());
    EXPECT_EQ(2, removed.at("source"));
    EXPECT_EQ(50, removed.at("all"));
    std::vector<int64_t> expected;
    for (int64_t i = 1; i < 49; ++i) {
        if (i != 7) {
            expected.push_back(i);
        }
    }
    EXPECT_EQ(expected, ids);
    state.finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);
    EXPECT_TRUE(std::filesystem::is_empty(root));
}

TEST_F(VDeltaLakeCowWriterTest, PartitionMaskAndLiteralEmptyStringSurviveTheRewrite) {
    sink->__set_target_file_size_bytes(1024 * 1024);
    sink->__set_partition_column_indices({1});
    sink->__set_partition_column_logical_names({"p"});
    sink->__set_partition_column_physical_names({"p"});
    sink->__set_materialize_partition_columns(true);
    sink->cow_write_schema.root_field.fields.push_back(
            deltalake::test::field("p", TPrimitiveType::STRING, true));
    for (bool is_null : {true, false}) {
        auto& file = target(is_null ? "null" : "empty");
        file.__set_partition_values({""});
        file.__set_partition_null_mask({is_null});
    }
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({{"null", 1}, {"empty", 2}});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    auto status = writer.close(Status::OK());
    ASSERT_TRUE(status.ok()) << status;
    auto data = reports();
    ASSERT_EQ(4, data.size());
    for (const auto& entry : data) {
        if (entry.entry_type != TDeltaLakeCommitEntryType::ADD_DATA_FILE) {
            continue;
        }
        bool is_null = entry.referenced_data_file_path == "null";
        ASSERT_EQ(std::vector<bool> {is_null}, entry.partition_null_mask);
        ASSERT_EQ(std::vector<std::string> {""}, entry.partition_values);
        auto file = arrow::io::ReadableFile::Open(output(entry).string());
        ASSERT_TRUE(file.ok());
        auto reader = ::parquet::arrow::OpenFile(*file, arrow::default_memory_pool());
        ASSERT_TRUE(reader.ok());
        auto table = (*reader)->ReadTable();
        ASSERT_TRUE(table.ok());
        ASSERT_EQ(2, (*table)->num_columns());
        EXPECT_EQ(is_null ? 49 : 0, (*table)->column(1)->null_count());
    }
}

TEST_F(VDeltaLakeCowWriterTest, CountMismatchCancelsEveryClosedOutputWithoutReportingAPrefix) {
    target("a");
    target("b", 51);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto block = input({{"a", 1}, {"b", 2}});
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    const auto status = writer.close(Status::OK());
    EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
    EXPECT_TRUE(reports().empty());
    EXPECT_TRUE(std::filesystem::is_empty(root));
    EXPECT_TRUE(std::filesystem::exists(parquet));
}

class VDeltaLakeMergeWriterTest : public VDeltaLakeCowWriterTest {
protected:
    struct Action {
        int8_t op;
        int64_t pos;
        int64_t value;
        std::string partition;
    };

    void prepare(bool vectors, bool cdf, bool tracking) {
        sink->__set_write_mode(vectors ? TDeltaLakeWriteMode::MERGE_DV
                                       : TDeltaLakeWriteMode::MERGE_COW);
        sink->__set_change_data_feed_enabled(cdf);
        sink->__set_target_file_size_bytes(1 << 20);
        sink->__set_cow_write_schema(deltalake::test::schema(
                {deltalake::test::field("id", TPrimitiveType::BIGINT, false),
                 deltalake::test::field("p", TPrimitiveType::STRING, true)}));
        sink->__set_partition_column_indices({1});
        sink->__set_partition_column_physical_names({"p"});
        sink->__set_partition_column_logical_names({"p"});
        auto& file = target("old");
        file.__set_existing_deletion_vector(old(true));
        file.__set_partition_values({"old"});
        file.__set_partition_null_mask({false});
        DataTypes fields {make_nullable(std::make_shared<DataTypeString>()),
                          make_nullable(std::make_shared<DataTypeInt64>())};
        Strings names {"file_path", "row_position"};
        if (tracking) {
            fields.push_back(make_nullable(std::make_shared<DataTypeInt64>()));
            names.push_back("row_id");
            sink->__set_materialized_row_id_column_name("_stable");
            sink->__set_materialized_row_commit_version_column_name("_version");
            file.__set_base_row_id(100);
            file.__set_default_row_commit_version(7);
        }
        types = {std::make_shared<DataTypeInt8>(),
                 make_nullable(std::make_shared<DataTypeStruct>(fields, names)),
                 std::make_shared<DataTypeInt64>(), std::make_shared<DataTypeString>()};
        exprs = MockSlotRef::create_mock_contexts(types);
    }

    Block changes(const std::vector<Action>& actions) {
        auto operations = ColumnInt8::create();
        auto paths = ColumnString::create();
        auto positions = ColumnInt64::create();
        auto nulls = ColumnUInt8::create();
        auto stable = ColumnInt64::create();
        auto data = ColumnInt64::create();
        auto partitions = ColumnString::create();
        for (const auto& action : actions) {
            operations->insert_value(action.op);
            paths->insert_data("old", 3);
            positions->insert_value(action.pos);
            stable->insert_value(100 + action.pos);
            nulls->insert_value(action.op == kInsertOperation);
            data->insert_value(action.value);
            partitions->insert_data(action.partition.data(), action.partition.size());
        }
        Columns fields {make_nullable(std::move(paths)), make_nullable(std::move(positions))};
        if (sink->__isset.materialized_row_id_column_name) {
            fields.push_back(make_nullable(std::move(stable)));
        }
        auto locator =
                ColumnNullable::create(ColumnStruct::create(std::move(fields)), std::move(nulls));
        return Block({{std::move(operations), types[0], "operation"},
                      {std::move(locator), types[1], "row_id"},
                      {std::move(data), types[2], "id"},
                      {std::move(partitions), types[3], "p"}});
    }

    void check_mixed(bool vectors) {
        prepare(vectors, true, true);
        auto block = changes({{kUpdateOperation, 7, 107, "new"},
                              {kInsertOperation, 0, 1000, "new"},
                              {kDeleteOperation, 11, 11, "old"},
                              {kUpdateOperation, 14, 114, ""}});
        VDeltaLakeDeleteWriter writer(sink, exprs);
        ASSERT_TRUE(writer.open(&state, &profile).ok());
        auto status = writer.write_prepared_block(block);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(reports().empty());
        status = writer.close(Status::OK());
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(2, profile.get_counter("UpdatedRows")->value());
        EXPECT_EQ(1, profile.get_counter("DeletedRows")->value());
        EXPECT_EQ(1, profile.get_counter("InsertedRows")->value());
        auto* scan = profile.get_child("DeltaRewriteScan");
        ASSERT_NE(nullptr, scan);
        ASSERT_NE(nullptr, scan->get_counter("FileNum"));
        EXPECT_EQ(1, scan->get_counter("FileNum")->value());
        auto* images = profile.get_child("DeltaNewRows");
        ASSERT_NE(nullptr, images);
        EXPECT_EQ(4, images->get_counter("WriteFileCount")->value());
        EXPECT_GT(images->get_counter("WrittenBytes")->value(), 0);
        std::map<std::string, std::set<int64_t>> events;
        std::set<int64_t> data;
        std::set<int64_t> survivors;
        int sources = 0;
        int before_files = 0;
        int64_t event_rows = 0;
        for (const auto& entry : reports()) {
            if (entry.entry_type == TDeltaLakeCommitEntryType::REMOVE_WHOLE_FILE ||
                entry.entry_type == TDeltaLakeCommitEntryType::UPDATE_DELETION_VECTOR) {
                ++sources;
                EXPECT_EQ(3, entry.affected_rows);
                EXPECT_EQ(2, entry.updated_rows);
                if (vectors) {
                    verify(entry, {0, 7, 11, 14});
                } else {
                    EXPECT_EQ(TDeltaLakeCommitEntryType::REMOVE_WHOLE_FILE, entry.entry_type);
                }
                continue;
            }
            auto source = arrow::io::ReadableFile::Open(output(entry).string());
            ASSERT_TRUE(source.ok());
            auto reader = ::parquet::arrow::OpenFile(*source, arrow::default_memory_pool());
            ASSERT_TRUE(reader.ok());
            auto rows = (*reader)->ReadTable();
            ASSERT_TRUE(rows.ok());
            ASSERT_EQ(entry.row_count, (*rows)->num_rows());
            ASSERT_EQ(1, entry.partition_values.size());
            ASSERT_EQ(1, entry.partition_null_mask.size());
            const bool old_file = entry.__isset.referenced_data_file_path;
            const bool event = entry.entry_type == TDeltaLakeCommitEntryType::ADD_CDC_FILE;
            before_files += old_file && event;
            ASSERT_EQ(!event, entry.__isset.column_stats);
            EXPECT_EQ(!old_file || event, entry.__isset.updated_rows);
            int64_t updates = 0;
            for (int i = 0; i < (*rows)->num_rows(); ++i) {
                auto value = (*rows)->column(0)->GetScalar(i);
                ASSERT_TRUE(value.ok() && (*value)->is_valid);
                auto id = static_cast<const arrow::Int64Scalar&>(**value).value;
                EXPECT_EQ(old_file ? "old" : id == 114 ? "" : "new", entry.partition_values[0]);
                EXPECT_EQ(id == 114, entry.partition_null_mask[0]);
                auto side = (*rows)->column(1)->GetScalar(i);
                ASSERT_TRUE(side.ok());
                if (event) {
                    ASSERT_EQ(2, (*rows)->num_columns());
                    EXPECT_EQ("_change_type", (*rows)->field(1)->name());
                    auto kind = (*side)->ToString();
                    events[kind].insert(id);
                    ++event_rows;
                    updates += kind.starts_with("update_");
                } else {
                    EXPECT_EQ("_stable", (*rows)->field(1)->name());
                    if (old_file) {
                        ASSERT_EQ(3, (*rows)->num_columns());
                        EXPECT_EQ("_version", (*rows)->field(2)->name());
                        auto version = (*rows)->column(2)->GetScalar(i);
                        ASSERT_TRUE(version.ok());
                        EXPECT_EQ("7", (*version)->ToString());
                        EXPECT_EQ(std::to_string(100 + id), (*side)->ToString());
                        ASSERT_TRUE(survivors.insert(id).second);
                    } else {
                        ASSERT_EQ(2, (*rows)->num_columns());
                        ASSERT_TRUE(data.insert(id).second);
                        EXPECT_EQ(id != 1000, (*side)->is_valid);
                        if (id != 1000) {
                            EXPECT_EQ(std::to_string(id), (*side)->ToString());
                            ++updates;
                        }
                    }
                }
            }
            if (entry.__isset.updated_rows) {
                EXPECT_EQ(updates, entry.updated_rows);
            }
        }
        EXPECT_EQ(1, sources);
        EXPECT_EQ(1, before_files);
        EXPECT_EQ(6, event_rows);
        EXPECT_EQ((std::set<int64_t> {107, 114, 1000}), data);
        EXPECT_EQ((std::set<int64_t> {7, 14}), events["update_preimage"]);
        EXPECT_EQ((std::set<int64_t> {107, 114}), events["update_postimage"]);
        EXPECT_EQ((std::set<int64_t> {11}), events["delete"]);
        EXPECT_EQ((std::set<int64_t> {1000}), events["insert"]);
        EXPECT_EQ(vectors ? 0 : 46, survivors.size());
        for (int i = 0; i < 50; ++i) {
            EXPECT_EQ(!vectors && i != 0 && i != 7 && i != 11 && i != 14, survivors.contains(i));
        }
    }

    void expect_no_output() {
        EXPECT_TRUE(reports().empty());
        for (auto& file : std::filesystem::recursive_directory_iterator(root)) {
            EXPECT_FALSE(file.is_regular_file()) << file.path();
        }
        EXPECT_TRUE(std::filesystem::is_regular_file(parquet));
    }
};

TEST_F(VDeltaLakeMergeWriterTest, MoveInsertAndDeleteOverAnExistingVector) {
    check_mixed(true);
}

TEST_F(VDeltaLakeMergeWriterTest, MoveInsertAndDeleteWithTrackedSurvivors) {
    check_mixed(false);
}

TEST_F(VDeltaLakeMergeWriterTest, MixedBeforeImagesRollWithPerFileUpdateCounts) {
    prepare(true, true, false);
    sink->__set_target_file_size_bytes(1);
    // File position zero is already deleted. Visit the other positions in reverse order
    // and leave holes so a batch index cannot stand in for the physical position.
    std::vector<Action> actions;
    std::set<int64_t> expected;
    for (int64_t pos = 49; pos > 0; pos -= 2) {
        actions.push_back(
                {pos % 3 == 0 ? kDeleteOperation : kUpdateDeleteOperation, pos, pos, "old"});
        expected.insert(pos);
    }
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto batch = changes(actions);
    ASSERT_TRUE(writer.write_prepared_block(batch).ok());
    auto status = writer.close(Status::OK());
    ASSERT_TRUE(status.ok()) << status;
    int files = 0;
    for (const auto& entry : reports()) {
        if (entry.entry_type != TDeltaLakeCommitEntryType::ADD_CDC_FILE) {
            continue;
        }
        ++files;
        ASSERT_EQ("old", entry.referenced_data_file_path);
        auto source = arrow::io::ReadableFile::Open(output(entry).string());
        ASSERT_TRUE(source.ok());
        auto reader = ::parquet::arrow::OpenFile(*source, arrow::default_memory_pool());
        ASSERT_TRUE(reader.ok());
        auto rows = (*reader)->ReadTable();
        ASSERT_TRUE(rows.ok());
        ASSERT_EQ(entry.row_count, (*rows)->num_rows());
        int64_t updates = 0;
        for (int64_t i = 0; i < entry.row_count; ++i) {
            auto value = (*rows)->column(0)->GetScalar(i);
            auto type = (*rows)->column(1)->GetScalar(i);
            ASSERT_TRUE(value.ok() && type.ok());
            const auto pos = static_cast<const arrow::Int64Scalar&>(**value).value;
            ASSERT_EQ(1, expected.erase(pos));
            EXPECT_EQ(pos % 3 == 0 ? "delete" : "update_preimage", (*type)->ToString());
            updates += pos % 3 != 0;
        }
        EXPECT_EQ(updates, entry.updated_rows);
    }
    EXPECT_GT(files, 1);
    EXPECT_TRUE(expected.empty());
}

TEST_F(VDeltaLakeMergeWriterTest, RewriteSplitsFullEmptyAndMixedBatchesAndCleansBothStreams) {
    prepare(false, true, true);
    target("old").__isset.existing_deletion_vector = false;
    sink->__set_target_file_size_bytes(1);
    // The reader returns eight rows per batch. Retire the first batch, keep the next,
    // then split batches across the data and CDC writers, including the final two rows.
    std::vector<Action> actions;
    std::set<int64_t> survivors;
    std::set<int64_t> changed;
    for (int64_t i = 0; i < 50; ++i) {
        if (i < 8 || (i >= 16 && i % 2 == 0)) {
            actions.push_back(
                    {i % 3 == 0 ? kDeleteOperation : kUpdateDeleteOperation, i, i, "old"});
            changed.insert(i);
        } else {
            survivors.insert(i);
        }
    }
    VDeltaLakeDeleteWriter writer(sink, exprs);
    writer.defer_file_cleanup_until_outer_close();
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto batch = changes(actions);
    ASSERT_TRUE(writer.write_prepared_block(batch).ok());
    auto status = writer.close(Status::OK());
    ASSERT_TRUE(status.ok()) << status;
    auto* scan = profile.get_child("DeltaRewriteScan");
    ASSERT_NE(nullptr, scan);
    ASSERT_NE(nullptr, scan->get_counter("FileNum"));
    EXPECT_EQ(1, scan->get_counter("FileNum")->value());
    int events = 0;
    int data = 0;
    for (const auto& report : reports()) {
        if (report.entry_type == TDeltaLakeCommitEntryType::REMOVE_WHOLE_FILE) {
            EXPECT_EQ(actions.size(), report.affected_rows);
            continue;
        }
        const bool cdc = report.entry_type == TDeltaLakeCommitEntryType::ADD_CDC_FILE;
        std::vector<int64_t> ids;
        check_ids(report, &ids);
        EXPECT_FALSE(ids.empty());
        int64_t updates = 0;
        for (auto id : ids) {
            EXPECT_EQ(1, (cdc ? changed : survivors).erase(id));
            updates += id % 3 != 0;
        }
        if (cdc) {
            ++events;
            EXPECT_EQ(updates, report.updated_rows);
        } else {
            ++data;
            EXPECT_FALSE(report.__isset.updated_rows);
        }
    }
    EXPECT_TRUE(changed.empty());
    EXPECT_TRUE(survivors.empty());
    EXPECT_GT(events, 1);
    EXPECT_GT(data, 1);
    writer.finish_deferred_file_cleanup(Status::Cancelled("after both streams closed"));
    EXPECT_TRUE(std::filesystem::is_regular_file(parquet));
    for (auto& file : std::filesystem::recursive_directory_iterator(root)) {
        EXPECT_FALSE(file.is_regular_file()) << file.path();
    }
}

TEST_F(VDeltaLakeMergeWriterTest, ReclaimsBothRolledOutputsOnSurvivorCountMismatch) {
    prepare(false, true, true);
    // The file has 50 physical rows. Position zero is already deleted. Both streams
    // roll before the final count check discovers the extra row in the source metadata.
    target("old", 51);
    sink->__set_target_file_size_bytes(1);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto batch = changes({{kUpdateDeleteOperation, 1, 1, "old"},
                          {kDeleteOperation, 17, 17, "old"},
                          {kUpdateDeleteOperation, 49, 49, "old"}});
    ASSERT_TRUE(writer.write_prepared_block(batch).ok());
    auto status = writer.close(Status::OK());
    EXPECT_TRUE(status.is<ErrorCode::DATA_QUALITY_ERROR>()) << status;
    EXPECT_NE(std::string::npos,
              status.to_string().find("46 survivors and 3 events, expected 47 and 3"))
            << status;
    expect_no_output();
}

TEST_F(VDeltaLakeMergeWriterTest, FirstVectorAndDeleteEventsUseTheSamePositions) {
    prepare(true, true, false);
    target("old").__isset.existing_deletion_vector = false;
    auto block = changes({{kDeleteOperation, 7, 7, "old"}, {kDeleteOperation, 18, 18, "old"}});
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    ASSERT_TRUE(writer.write_prepared_block(block).ok());
    auto status = writer.close(Status::OK());
    ASSERT_TRUE(status.ok()) << status;
    auto entries = reports();
    ASSERT_EQ(2, entries.size());
    auto event = std::ranges::find(entries, TDeltaLakeCommitEntryType::ADD_CDC_FILE,
                                   &TDeltaLakeCommitData::entry_type);
    ASSERT_NE(entries.end(), event);
    std::vector<int64_t> deleted;
    check_ids(*event, &deleted);
    EXPECT_EQ((std::vector<int64_t> {7, 18}), deleted);
    const auto& vector = event == entries.begin() ? entries.back() : entries.front();
    verify(vector, {7, 18});
    EXPECT_EQ(2, vector.affected_rows);
    EXPECT_EQ(0, vector.updated_rows);
}

TEST_F(VDeltaLakeMergeWriterTest, LargerExistingVectorDoesNotLeakOldDeletesIntoEvents) {
    prepare(true, true, false);
    // Spark's second frame already excludes 0 and 7. Only position 18 is new.
    auto dv = old(true);
    dv.__set_cardinality(2);
    dv.__set_size_in_bytes(36);
    dv.__set_inline_data(read(second).substr(5, 36));
    target("old").__set_existing_deletion_vector(dv);
    auto batch = changes({{kDeleteOperation, 18, 18, "old"}});
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    ASSERT_TRUE(writer.write_prepared_block(batch).ok());
    auto status = writer.close(Status::OK());
    ASSERT_TRUE(status.ok()) << status;
    auto entries = reports();
    ASSERT_EQ(2, entries.size());
    for (const auto& entry : entries) {
        if (entry.entry_type == TDeltaLakeCommitEntryType::ADD_CDC_FILE) {
            std::vector<int64_t> deleted;
            check_ids(entry, &deleted);
            EXPECT_EQ((std::vector<int64_t> {18}), deleted);
        } else {
            verify(entry, {0, 7, 18});
            EXPECT_EQ(1, entry.affected_rows);
        }
    }
}

TEST_F(VDeltaLakeMergeWriterTest, SplitUpdateHalvesCanBeOwnedByDifferentWorkers) {
    prepare(true, false, false);
    auto after = changes({{kUpdateInsertOperation, 7, 107, "moved"}});
    auto before = changes({{kUpdateDeleteOperation, 7, 107, "moved"}});
    VDeltaLakeDeleteWriter new_data(sink, exprs);
    ASSERT_TRUE(new_data.open(&state, &profile).ok());
    ASSERT_TRUE(new_data.write_prepared_block(after).ok());
    ASSERT_TRUE(new_data.close(Status::OK()).ok());
    auto files = reports();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ(TDeltaLakeCommitEntryType::ADD_DATA_FILE, files[0].entry_type);
    EXPECT_EQ(1, files[0].updated_rows);
    EXPECT_FALSE(files[0].__isset.referenced_data_file_path);
    EXPECT_EQ(std::vector<std::string> {"moved"}, files[0].partition_values);
    RuntimeProfile other("old");
    VDeltaLakeDeleteWriter old_data(sink, exprs);
    ASSERT_TRUE(old_data.open(&state, &other).ok());
    ASSERT_TRUE(old_data.write_prepared_block(before).ok());
    ASSERT_TRUE(old_data.close(Status::OK()).ok());
    auto all = reports();
    ASSERT_EQ(2, all.size());
    verify(all[1], {0, 7});
    EXPECT_EQ(1, all[1].updated_rows);
    EXPECT_EQ(1, all[1].affected_rows);
}

TEST_F(VDeltaLakeMergeWriterTest, CountMatchesWithoutWritingUnselectedRows) {
    prepare(false, true, true);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto batch = changes({{kMatchOnlyOperation, 1, 1, "old"}, {kMatchOnlyOperation, 8, 8, "old"}});
    ASSERT_TRUE(writer.write_prepared_block(batch).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    EXPECT_EQ(0, profile.get_counter("DeletedRows")->value());
    EXPECT_EQ(0, profile.get_counter("UpdatedRows")->value());
    EXPECT_EQ(0, profile.get_counter("InsertedRows")->value());
    expect_no_output();
}

TEST_F(VDeltaLakeMergeWriterTest, RejectsUnselectedAndSelectedMatchesInEitherOrder) {
    prepare(true, true, true);
    for (int8_t first : {kMatchOnlyOperation, kDeleteOperation, kUpdateOperation}) {
        for (int8_t second : {kMatchOnlyOperation, kDeleteOperation, kUpdateOperation}) {
            RuntimeProfile local("matches");
            VDeltaLakeDeleteWriter writer(sink, exprs);
            ASSERT_TRUE(writer.open(&state, &local).ok());
            auto batch = changes({{first, 7, 107, "new"}});
            ASSERT_TRUE(writer.write_prepared_block(batch).ok());
            auto duplicate = changes({{second, 7, 207, "other"}});
            auto status = writer.write_prepared_block(duplicate);
            EXPECT_NE(std::string::npos, status.to_string().find("Multiple source rows")) << status;
            EXPECT_FALSE(writer.close(status).ok());
            expect_no_output();
        }
    }
}

TEST_F(VDeltaLakeMergeWriterTest, UnconditionalDeleteCountsOneRowAcrossBatches) {
    prepare(true, false, false);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    for (int i = 0; i < 3; ++i) {
        auto batch = changes({{kDeleteOnceOperation, 7, 7, "old"}});
        ASSERT_TRUE(writer.write_prepared_block(batch).ok());
    }
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto all = reports();
    ASSERT_EQ(1, all.size());
    verify(all[0], {0, 7});
    EXPECT_EQ(1, all[0].affected_rows);
    EXPECT_EQ(0, all[0].updated_rows);
    EXPECT_EQ(1, profile.get_counter("DeletedRows")->value());
}

TEST_F(VDeltaLakeMergeWriterTest, RejectsDuplicatePositionsAcrossBatchesAndCleansRolledFiles) {
    prepare(true, true, false);
    sink->__set_target_file_size_bytes(1);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    for (int pos : {1, 2}) {
        auto batch = changes({{kUpdateOperation, pos, 100 + pos, "p"}});
        ASSERT_TRUE(writer.write_prepared_block(batch).ok());
    }
    ASSERT_EQ(2, writer._reports.size());
    ASSERT_TRUE(reports().empty());
    auto duplicate = changes({{kDeleteOperation, 1, 1, "old"}});
    auto status = writer.write_prepared_block(duplicate);
    EXPECT_NE(std::string::npos, status.to_string().find("Multiple source rows")) << status;
    EXPECT_FALSE(writer.close(status).ok());
    expect_no_output();
}

TEST_F(VDeltaLakeMergeWriterTest, OverlapWithOldVectorReclaimsBothClosedImages) {
    prepare(false, true, true);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto batch = changes({{kUpdateOperation, 0, 200, "p"}});
    ASSERT_TRUE(writer.write_prepared_block(batch).ok());
    auto status = writer.close(Status::OK());
    EXPECT_NE(std::string::npos, status.to_string().find("overlaps the existing vector")) << status;
    expect_no_output();
}

TEST_F(VDeltaLakeMergeWriterTest, InvalidOperationAndNegativeStableIdsFailBeforeWriting) {
    prepare(true, true, true);
    for (auto action :
         {Action {100, 5, 105, "bad"}, Action {kUpdateInsertOperation, -101, 6, "bad"}}) {
        RuntimeProfile local("bad_input");
        VDeltaLakeDeleteWriter writer(sink, exprs);
        ASSERT_TRUE(writer.open(&state, &local).ok());
        auto batch = changes({action});
        auto status = writer.write_prepared_block(batch);
        ASSERT_FALSE(status.ok());
        EXPECT_NE(std::string::npos,
                  status.to_string().find(action.op == 100 ? "merge operation" : "stable row ID"));
        EXPECT_FALSE(writer.close(status).ok());
        expect_no_output();
    }
}

TEST_F(VDeltaLakeMergeWriterTest, OuterCancellationReclaimsEveryFileWithoutDeletingTheSource) {
    prepare(true, true, true);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    writer.defer_file_cleanup_until_outer_close();
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto batch = changes({{kUpdateOperation, 5, 105, "new"}});
    ASSERT_TRUE(writer.write_prepared_block(batch).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto outputs = reports();
    ASSERT_EQ(4, outputs.size());
    for (const auto& entry : outputs) {
        ASSERT_TRUE(std::filesystem::is_regular_file(output(entry)));
    }
    writer.finish_deferred_file_cleanup(Status::Cancelled("after footer"));
    for (const auto& entry : outputs) {
        EXPECT_FALSE(std::filesystem::exists(output(entry)));
    }
    EXPECT_TRUE(std::filesystem::is_regular_file(parquet));
}

} // namespace doris
