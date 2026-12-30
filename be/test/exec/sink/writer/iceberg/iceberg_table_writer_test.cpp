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

#include <arrow/memory_pool.h>
#include <gtest/gtest.h>
#include <parquet/api/reader.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <future>
#include <map>
#include <set>
#include <vector>

#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exec/operator/iceberg_sorter_reserve_memory.h"
#include "exec/operator/spill_sort_test_helper.h"
#include "exec/sink/writer/iceberg/viceberg_sort_writer.h"
#include "exec/sink/writer/iceberg/viceberg_table_writer.h"
#include "exec/sink/writer/iceberg/vpartition_writer_base.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_slot_ref.h"
#include "testutil/scoped_temp_dir.h"
#include "util/timezone_utils.h"

namespace doris {

namespace {

class FakePartitionWriter final : public IPartitionWriterBase {
public:
    explicit FakePartitionWriter(std::atomic<int>* destroyed = nullptr) : _destroyed(destroyed) {}
    ~FakePartitionWriter() override {
        if (_destroyed != nullptr) {
            ++(*_destroyed);
        }
    }
    Status open(RuntimeState*, RuntimeProfile*, const RowDescriptor*) override {
        return Status::OK();
    }
    Status write(Block&) override { return Status::OK(); }
    Status close(const Status&) override { return Status::OK(); }
    const std::string& file_name() const override { return _name; }
    int file_name_index() const override { return 0; }
    size_t written_len() const override { return 0; }

private:
    std::string _name = "fake";
    std::atomic<int>* _destroyed;
};

TDataSink make_sink() {
    TDataSink sink;
    sink.__set_type(TDataSinkType::ICEBERG_TABLE_SINK);
    sink.__set_iceberg_table_sink(TIcebergTableSink());
    return sink;
}

} // namespace

class VIcebergTableWriterLifecycleTest : public testing::Test {
protected:
    static Status select_block(VIcebergTableWriter* writer, Block& input,
                               const IColumn::Permutation& rows, Block* selected) {
        return writer->_select_block(input, rows, selected);
    }

    static void add_writer(VIcebergTableWriter* writer, std::string partition) {
        writer->_partitions_to_writers.emplace(std::move(partition),
                                               std::make_shared<FakePartitionWriter>());
    }

    static void add_writer(VIcebergTableWriter* writer, std::string partition,
                           std::shared_ptr<IPartitionWriterBase> partition_writer) {
        writer->_partitions_to_writers.emplace(std::move(partition), std::move(partition_writer));
    }

    static void clear_writers(VIcebergTableWriter* writer) {
        writer->_partitions_to_writers.clear();
    }

    static void publish_active_writers(VIcebergTableWriter* writer) {
        writer->_publish_active_writers();
    }
};

TEST_F(VIcebergTableWriterLifecycleTest, RejectsCoordinatorWithoutExternalFileReportAck) {
    VIcebergTableWriter writer(make_sink(), {});
    RuntimeState state;
    RuntimeProfile profile("test");

    Status status = writer.open(&state, &profile);

    EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
    EXPECT_NE(std::string::npos, status.to_string().find("acknowledges external-file reports"));
}

TEST_F(VIcebergTableWriterLifecycleTest, SelectBlockUsesRowPermutation) {
    VIcebergTableWriter writer(make_sink(), {});
    auto values = ColumnInt32::create();
    values->insert_value(10);
    values->insert_value(20);
    values->insert_value(30);
    Block input;
    input.insert({std::move(values), std::make_shared<DataTypeInt32>(), "value"});
    IColumn::Permutation rows {2, 0};
    Block selected;

    ASSERT_TRUE(select_block(&writer, input, rows, &selected).ok());

    const auto& result = assert_cast<const ColumnInt32&>(*selected.get_by_position(0).column);
    ASSERT_EQ(result.size(), 2);
    EXPECT_EQ(result.get_element(0), 30);
    EXPECT_EQ(result.get_element(1), 10);
}

TEST_F(VIcebergTableWriterLifecycleTest, ColdReserveCoversManyRealPartitionSelections) {
    VIcebergTableWriter writer(make_sink(), {});
    auto values = ColumnString::create();
    for (size_t i = 0; i < 128; ++i) {
        const std::string value(256 + i, static_cast<char>('a' + i % 26));
        values->insert_data(value.data(), value.size());
    }
    Block input;
    input.insert({std::move(values), std::make_shared<DataTypeString>(), "value"});
    size_t selected_bytes = 0;
    for (size_t row = 0; row < input.rows(); ++row) {
        Block selected;
        ASSERT_TRUE(select_block(&writer, input, {row}, &selected).ok());
        selected_bytes += selected.allocated_bytes();
    }

    const size_t reserve = iceberg_cold_writer_reserve_size(input, 0);
    EXPECT_GE(reserve,
              input.allocated_bytes() + 2 * selected_bytes + input.rows() * sizeof(size_t));
}

TEST_F(VIcebergTableWriterLifecycleTest, ActiveWriterSnapshotContainsEveryOpenPartition) {
    VIcebergTableWriter writer(make_sink(), {});
    add_writer(&writer, "p=1");
    add_writer(&writer, "p=2");

    publish_active_writers(&writer);

    ASSERT_NE(writer.active_writers(), nullptr);
    EXPECT_EQ(writer.active_writers()->size(), 2);
}

TEST_F(VIcebergTableWriterLifecycleTest, LoadedSnapshotRetainsWritersDuringConcurrentPublication) {
    VIcebergTableWriter writer(make_sink(), {});
    std::atomic<int> destroyed = 0;
    add_writer(&writer, "p=1", std::make_shared<FakePartitionWriter>(&destroyed));
    publish_active_writers(&writer);
    std::promise<void> snapshot_loaded;
    std::promise<void> replacement_published;

    auto reader = std::async(std::launch::async, [&]() {
        auto snapshot = writer.active_writers();
        snapshot_loaded.set_value();
        replacement_published.get_future().wait();
        EXPECT_EQ(1, snapshot->size());
        EXPECT_EQ("fake", snapshot->front()->file_name());
    });

    snapshot_loaded.get_future().wait();
    clear_writers(&writer);
    publish_active_writers(&writer);
    EXPECT_EQ(0, destroyed.load());
    replacement_published.set_value();
    reader.get();
    EXPECT_EQ(1, destroyed.load());
}

class IcebergParquetRolloverTest : public testing::Test {
protected:
    void SetUp() override {
        _helper.SetUp();
        TimezoneUtils::load_timezones_to_cache();
        _helper.runtime_state->set_timezone("UTC");
        _previous_pool = ExecEnv::GetInstance()->_arrow_memory_pool;
        ExecEnv::GetInstance()->_arrow_memory_pool = arrow::default_memory_pool();
    }

    void TearDown() override {
        ExecEnv::GetInstance()->_arrow_memory_pool = _previous_pool;
        _helper.TearDown();
    }

    static Block make_block(const std::vector<int32_t>& partitions,
                            const std::vector<int64_t>& ids) {
        Block block;
        block.insert({ColumnHelper::create_column<DataTypeInt32>(partitions),
                      std::make_shared<DataTypeInt32>(), "p"});
        block.insert({ColumnHelper::create_column<DataTypeInt64>(ids),
                      std::make_shared<DataTypeInt64>(), "id"});
        return block;
    }

    using PartitionRows = std::map<std::string, std::multiset<int64_t>>;

    void check_output(size_t expected_files,
                      const PartitionRows& expected = {{"1", {10, 11, 12, 13, 14}},
                                                       {"2", {20, 21, 22, 23}}}) {
        std::vector<TIcebergCommitData> files;
        _helper.runtime_state->append_iceberg_commit_datas(&files);
        ASSERT_EQ(expected_files, files.size());
        PartitionRows ids_by_partition;
        std::set<std::filesystem::path> reported_paths;
        for (const auto& file : files) {
            EXPECT_TRUE(reported_paths.emplace(file.file_path).second);
            ASSERT_EQ(1, file.partition_values.size());
            ASSERT_GT(file.row_count, 0);
            const auto reader = ::parquet::ParquetFileReader::OpenFile(file.file_path);
            ASSERT_EQ(file.row_count, reader->metadata()->num_rows());
            std::vector<int64_t> file_ids;
            for (int i = 0; i < reader->metadata()->num_row_groups(); ++i) {
                const auto group = reader->RowGroup(i);
                const auto column =
                        std::static_pointer_cast<::parquet::Int64Reader>(group->Column(1));
                const auto rows = group->metadata()->num_rows();
                std::vector<int64_t> ids(rows);
                int64_t read = 0;
                ASSERT_EQ(rows, column->ReadBatch(rows, nullptr, nullptr, ids.data(), &read));
                ASSERT_EQ(rows, read);
                file_ids.insert(file_ids.end(), ids.begin(), ids.end());
            }
            EXPECT_TRUE(std::is_sorted(file_ids.begin(), file_ids.end()));
            ids_by_partition[file.partition_values.front()].insert(file_ids.begin(),
                                                                   file_ids.end());
        }
        EXPECT_EQ(expected, ids_by_partition);

        std::set<std::filesystem::path> written_paths;
        for (const auto& entry : std::filesystem::recursive_directory_iterator(_temp.path())) {
            if (entry.is_regular_file()) {
                written_paths.insert(entry.path());
            }
        }
        // An unused successor must not exist on disk, even if it was omitted from the report.
        EXPECT_EQ(reported_paths, written_paths);
    }

    static std::vector<Block> standard_blocks() {
        return {make_block({1, 2, 1, 1, 2}, {13, 22, 10, 14, 21}),
                make_block({2, 1, 2, 1}, {23, 12, 20, 11})};
    }

    void write_blocks(int64_t target_file_size_bytes, size_t spill_runs,
                      TIcebergWriteType::type write_type,
                      std::vector<Block> blocks = standard_blocks()) {
        std::filesystem::create_directory(_temp.path() / "p=1");
        std::filesystem::create_directory(_temp.path() / "p=2");

        auto* state = _helper.runtime_state.get();
        // Force a first merge batch of three rows, leaving a tail in the spill tests.
        state->_batch_size = 3;
        auto options = state->query_options();
        options.__set_supports_external_file_report_ack(true);
        options.__set_iceberg_write_target_file_size_bytes(target_file_size_bytes);
        state->set_query_options(options);
        const auto sort_plan = _helper.create_test_plan_node();
        RowDescriptor row_desc(*_helper.desc_tbl, sort_plan.row_tuples);
        auto sink = make_sink();
        auto& iceberg = sink.iceberg_table_sink;
        iceberg.__set_schema_json(
                R"({"type":"struct","fields":[{"id":1,"name":"p","required":true,"type":"int"},)"
                R"({"id":2,"name":"id","required":true,"type":"long"}]})");
        iceberg.__set_partition_spec_id(0);
        iceberg.__set_partition_specs_json(
                {{0,
                  R"({"spec-id":0,"fields":[{"name":"p","transform":"identity","source-id":1,"field-id":1000}]})"}});
        iceberg.__set_file_type(TFileType::FILE_LOCAL);
        iceberg.__set_file_format(TFileFormatType::FORMAT_PARQUET);
        iceberg.__set_compression_type(TFileCompressType::SNAPPYBLOCK);
        iceberg.__set_output_path(_temp.path().string());
        iceberg.__set_original_output_path(_temp.path().string());
        iceberg.__set_write_type(write_type);
        iceberg.__set_sort_info(sort_plan.sort_node.sort_info);
        auto exprs = MockSlotRef::create_mock_contexts(
                DataTypes {std::make_shared<DataTypeInt32>(), std::make_shared<DataTypeInt64>()});
        VIcebergTableWriter writer(sink, exprs);
        ASSERT_TRUE(writer.init_properties(_helper.obj_pool.get(), row_desc).ok());
        ASSERT_TRUE(writer.open(state, _helper.operator_profile.get()).ok());

        for (size_t run = 0; run < blocks.size(); ++run) {
            ASSERT_TRUE(writer.write_prepared_block(blocks[run]).ok());
            if (run < spill_runs) {
                auto writers = writer.active_writers();
                ASSERT_EQ(2, writers->size());
                for (const auto& active : *writers) {
                    auto sort_writer = std::dynamic_pointer_cast<VIcebergSortWriter>(active);
                    ASSERT_NE(nullptr, sort_writer);
                    ASSERT_GT(sort_writer->data_size(), 0);
                    ASSERT_TRUE(sort_writer->trigger_spill().ok());
                }
            }
        }
        ASSERT_TRUE(writer.close(Status::OK()).ok());
    }

    test::ScopedTempDirectory _temp {"iceberg_parquet_rollover"};
    SpillSortTestHelper _helper;
    arrow::MemoryPool* _previous_pool = nullptr;
};

TEST_F(IcebergParquetRolloverTest, SortedRewriteDoesNotOpenAnEmptySuccessor) {
    ASSERT_NO_FATAL_FAILURE(write_blocks(1, 0, TIcebergWriteType::REWRITE));
    check_output(4);
}

TEST_F(IcebergParquetRolloverTest, FinalSpillMergeDoesNotOpenAnEmptySuccessor) {
    // The first block fits below 62 bytes per partition. After merging, p=1 has five
    // 12-byte rows and a four-byte Parquet header, exceeding the target on its last row.
    ASSERT_NO_FATAL_FAILURE(write_blocks(62, 1, TIcebergWriteType::REWRITE));
    check_output(2);
}

TEST_F(IcebergParquetRolloverTest, FinalSpillMergeRollsBeforeLaterRows) {
    // Each first batch has 36 bytes of rows plus a four-byte header, with rows still to merge.
    ASSERT_NO_FATAL_FAILURE(write_blocks(38, 1, TIcebergWriteType::REWRITE));
    check_output(4);
}

TEST_F(IcebergParquetRolloverTest, SpillSuccessorResetsSizeEstimate) {
    // Each 72-byte run fits in memory. After the header pushes the first merged file above
    // 74 bytes, multiple batches totaling 72 bytes must share one successor per partition.
    ASSERT_NO_FATAL_FAILURE(
            write_blocks(74, 2, TIcebergWriteType::REWRITE,
                         {make_block({1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2},
                                     {10, 12, 14, 16, 18, 20, 30, 32, 34, 36, 38, 40}),
                          make_block({1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2},
                                     {11, 13, 15, 17, 19, 21, 31, 33, 35, 37, 39, 41})}));
    check_output(4, {{"1", {10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21}},
                     {"2", {30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41}}});
}

TEST_F(IcebergParquetRolloverTest, FirstSpillMergeFileCountsTheHeaderAfterDirectFlush) {
    // Per partition, spill two 24-byte runs, then flush a 36-byte run directly. At close, the
    // first three merged rows land exactly at the target until the new file's header is counted.
    ASSERT_NO_FATAL_FAILURE(write_blocks(
            36, 2, TIcebergWriteType::INSERT,
            {make_block({1, 2, 1, 2}, {10, 20, 12, 22}), make_block({1, 2, 1, 2}, {11, 21, 13, 23}),
             make_block({1, 2, 1, 2, 1, 2}, {14, 24, 15, 25, 16, 26})}));
    check_output(6, {{"1", {10, 11, 12, 13, 14, 15, 16}}, {"2", {20, 21, 22, 23, 24, 25, 26}}});
}

} // namespace doris
