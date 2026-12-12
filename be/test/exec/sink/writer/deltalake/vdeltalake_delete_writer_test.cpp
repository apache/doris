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

#include <gen_cpp/DataSinks_types.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <limits>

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
#include "format/table/iceberg_delete_file_reader_helper.h"
#include "runtime/runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/uid_util.h"

namespace doris {

class VDeltaLakeDeleteWriterTest : public testing::Test {
protected:
    const std::filesystem::path fixtures = std::filesystem::path(std::getenv("ROOT")) /
                                           "be/test/format_v2/table/test_data/deltalake";
    const std::filesystem::path parquet =
            fixtures / "part-00000-90177277-75c2-48db-92a2-20dcba39fd06-c000.snappy.parquet";
    const std::filesystem::path first =
            fixtures / "deletion_vector_37d10da3-70a1-4730-bc58-3b44f9617505.bin";
    const std::filesystem::path second =
            fixtures / "deletion_vector_3d8a467a-2fbd-4d35-8e3a-775894a30576.bin";
    const std::filesystem::path root =
            std::filesystem::absolute("delta_dv_" + UniqueId::gen_uid().to_string());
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
        std::filesystem::create_directory(root);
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

    void TearDown() override { std::filesystem::remove_all(root); }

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

TEST_F(VDeltaLakeDeleteWriterTest, FullRemovalCountsOnlyNewHitsAndDoesNotAllocateADv) {
    target("all", 3).__set_existing_deletion_vector(old());
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto rows = input({{"all", 2}, {"all", 1}, {"all", 2}});
    ASSERT_TRUE(writer.write_prepared_block(rows).ok());
    ASSERT_TRUE(writer.close(Status::OK()).ok());
    auto data = reports();
    ASSERT_EQ(1, data.size());
    EXPECT_EQ(TDeltaLakeCommitEntryType::REMOVE_WHOLE_FILE, data[0].entry_type);
    EXPECT_EQ(2, data[0].affected_rows);
    EXPECT_EQ(3, data[0].source_num_records);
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
    ASSERT_EQ(2, writer._positions.at("data").cardinality());
    EXPECT_FALSE(writer.close(Status::Cancelled("cancelled before EOS")).ok());
    EXPECT_TRUE(writer._positions.empty());
    EXPECT_TRUE(reports().empty());
    EXPECT_TRUE(std::filesystem::is_empty(root));
}

TEST_F(VDeltaLakeDeleteWriterTest, RollsBeforeCrossingTheFileTargetAndPreservesWidePositions) {
    constexpr int64_t high = (1LL << 32) + 8;
    target("a", high + 2);
    target("b", 1);
    target("c");
    sink->__set_target_file_size_bytes(43);
    VDeltaLakeDeleteWriter writer(sink, exprs);
    ASSERT_TRUE(writer.open(&state, &profile).ok());
    auto rows = input({{"a", high}, {"b", 0}, {"c", 1}, {"a", 1}});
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
    EXPECT_TRUE(VDeltaLakeDeleteWriter::_frame_size((1ULL << 30) - 12, &bytes).ok());
    EXPECT_EQ(1ULL << 30, bytes);
    EXPECT_FALSE(VDeltaLakeDeleteWriter::_frame_size((1ULL << 30) - 11, &bytes).ok());
    EXPECT_FALSE(
            VDeltaLakeDeleteWriter::_frame_size(std::numeric_limits<size_t>::max(), &bytes).ok());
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
} // namespace doris
