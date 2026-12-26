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

#include <cstdint>
#include <filesystem>
#include <initializer_list>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "core/block/block.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_string.h"
#include "exec/sink/writer/iceberg/viceberg_table_writer.h"
#include "exec/sink/writer/iceberg/vpartition_writer_base.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "testutil/scoped_temp_dir.h"

namespace doris {
namespace {

class RolloverCloseFailureWriter final : public IPartitionWriterBase {
public:
    explicit RolloverCloseFailureWriter(std::shared_ptr<IPartitionWriterBase> writer)
            : _writer(std::move(writer)) {}

    Status open(RuntimeState* state, RuntimeProfile* profile,
                const RowDescriptor* row_desc) override {
        return _writer->open(state, profile, row_desc);
    }

    Status write(Block& block) override { return _writer->write(block); }

    Status close(const Status& status) override {
        RETURN_IF_ERROR(_writer->close(status));
        return Status::IOError("injected rollover close failure");
    }

    const std::string& file_name() const override { return _writer->file_name(); }
    int file_name_index() const override { return _writer->file_name_index(); }
    size_t written_len() const override { return _writer->written_len(); }

private:
    std::shared_ptr<IPartitionWriterBase> _writer;
};

class IcebergBlockRolloverTest : public testing::Test {
protected:
    void SetUp() override {
        // The standalone test process has no initialized Arrow pool.
        previous_pool = ExecEnv::GetInstance()->_arrow_memory_pool;
        ExecEnv::GetInstance()->_arrow_memory_pool = arrow::default_memory_pool();
    }

    void TearDown() override {
        writer.reset();
        ExecEnv::GetInstance()->_arrow_memory_pool = previous_pool;
    }

    void init_writer(int64_t target) {
        // LocalFileSystem expects the partition directory to exist before create_file().
        std::filesystem::create_directory(dir.path() / "p=1970-01");
        open_writer(
                target,
                R"({"type":"struct","schema-id":0,"fields":[{"id":1,"name":"d","required":true,"type":"date"}]})",
                R"({"spec-id":0,"fields":[{"name":"p","transform":"month","source-id":1,"field-id":1000}]})");
    }

    void open_writer(int64_t target, const std::string& schema_json, const std::string& spec_json) {
        TQueryOptions options;
        options.__set_iceberg_write_target_file_size_bytes(target);
        state.set_query_options(options);
        state.set_timezone("UTC");
        TIcebergTableSink sink;
        sink.__set_file_type(TFileType::FILE_LOCAL);
        sink.__set_file_format(TFileFormatType::FORMAT_PARQUET);
        sink.__set_compression_type(TFileCompressType::SNAPPYBLOCK);
        sink.__set_output_path(dir.path().string());
        sink.__set_original_output_path(dir.path().string());
        sink.__set_schema_json(schema_json);
        sink.__set_partition_spec_id(0);
        sink.__set_partition_specs_json({{0, spec_json}});
        exprs.emplace_back(
                VExprContext::create_shared(VSlotRef::create_shared(0, 0, -1, type, "d")));
        TDataSink data_sink;
        data_sink.__set_iceberg_table_sink(sink);
        writer = std::make_unique<VIcebergTableWriter>(data_sink, exprs);
        const auto status = writer->open(&state, &profile);
        ASSERT_TRUE(status.ok()) << status;
    }

    Status write_dates() {
        auto dates = ColumnDateV2::create();
        for (uint8_t day = 1; day <= 3; ++day) {
            DateV2Value<DateV2ValueType> date;
            date.unchecked_set_time(1970, 1, day, 0, 0, 0);
            dates->insert_value(date.to_date_int_val());
        }
        Block block({{std::move(dates), type, "d"}});
        return writer->write_prepared_block(block);
    }

    arrow::MemoryPool* previous_pool = nullptr;
    test::ScopedTempDirectory dir {"iceberg_block_rollover"};
    RuntimeState state;
    RuntimeProfile profile {"rollover"};
    DataTypePtr type = std::make_shared<DataTypeDateV2>();
    VExprContextSPtrs exprs;
    std::unique_ptr<VIcebergTableWriter> writer;
};

TEST_F(IcebergBlockRolloverTest, RollsOnlyBetweenBlocks) {
    // The four-byte Parquet header alone exceeds the target before the first data write.
    ASSERT_NO_FATAL_FAILURE(init_writer(1));
    ASSERT_TRUE(write_dates().ok());
    EXPECT_EQ(1, writer->_write_file_count);
    ASSERT_TRUE(write_dates().ok());
    EXPECT_EQ(2, writer->_write_file_count);
    ASSERT_TRUE(writer->close(Status::OK()).ok());
    const auto files = state.iceberg_commit_datas();
    ASSERT_EQ(2, files.size());
    for (const auto& file : files) {
        EXPECT_EQ(3, file.row_count);
        EXPECT_TRUE(std::filesystem::exists(file.file_path));
    }
}

TEST_F(IcebergBlockRolloverTest, RollsStringPartitionsOnlyBetweenBlocks) {
    std::filesystem::create_directory(dir.path() / "p=even");
    std::filesystem::create_directory(dir.path() / "p=odd");
    type = std::make_shared<DataTypeString>();
    ASSERT_NO_FATAL_FAILURE(open_writer(
            1,
            R"({"type":"struct","schema-id":0,"fields":[{"id":1,"name":"d","required":true,"type":"string"}]})",
            R"({"spec-id":0,"fields":[{"name":"p","transform":"identity","source-id":1,"field-id":1000}]})"));
    auto write_strings = [&](std::initializer_list<std::string_view> values) {
        auto strings = ColumnString::create();
        for (auto value : values) {
            strings->insert_data(value.data(), value.size());
        }
        Block block({{std::move(strings), type, "d"}});
        return writer->write_prepared_block(block);
    };

    ASSERT_TRUE(write_strings({"even", "odd", "even", "odd", "even"}).ok());
    EXPECT_EQ(2, writer->_write_file_count);
    ASSERT_TRUE(write_strings({"odd", "even", "odd", "odd", "odd"}).ok());
    EXPECT_EQ(4, writer->_write_file_count);
    ASSERT_TRUE(writer->close(Status::OK()).ok());

    const auto files = state.iceberg_commit_datas();
    ASSERT_EQ(4, files.size());
    std::set<std::string> paths;
    std::multiset<std::pair<std::string, int64_t>> rows;
    for (const auto& file : files) {
        const std::filesystem::path path(file.file_path);
        EXPECT_TRUE(std::filesystem::exists(path));
        EXPECT_TRUE(paths.insert(file.file_path).second);
        rows.emplace(path.parent_path().filename().string(), file.row_count);
    }
    const decltype(rows) expected {{"p=even", 3}, {"p=odd", 2}, {"p=even", 1}, {"p=odd", 4}};
    EXPECT_EQ(expected, rows);
}

TEST_F(IcebergBlockRolloverTest, DoesNotRollAtExactTarget) {
    ASSERT_NO_FATAL_FAILURE(init_writer(4));
    ASSERT_TRUE(write_dates().ok());
    ASSERT_EQ(1, writer->_partitions_to_writers.size());
    ASSERT_EQ(4, writer->_partitions_to_writers.begin()->second->written_len());
    ASSERT_TRUE(write_dates().ok());
    ASSERT_TRUE(writer->close(Status::OK()).ok());
    const auto files = state.iceberg_commit_datas();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ(6, files.front().row_count);
}

TEST_F(IcebergBlockRolloverTest, FailedCloseDoesNotOpenReplacement) {
    ASSERT_NO_FATAL_FAILURE(init_writer(1));
    ASSERT_TRUE(write_dates().ok());
    ASSERT_EQ(1, writer->_partitions_to_writers.size());
    auto& partition_writer = writer->_partitions_to_writers.begin()->second;
    // Report a close failure after the real writer has closed and registered its file.
    partition_writer = std::make_shared<RolloverCloseFailureWriter>(partition_writer);
    auto status = write_dates();
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("injected rollover close failure"))
            << status;
    EXPECT_EQ(1, writer->_write_file_count);
    ASSERT_EQ(1, writer->_closed_files.size());
    auto path = writer->_closed_files.front().second;
    ASSERT_TRUE(std::filesystem::exists(path));
    EXPECT_FALSE(writer->close(status).ok());
    EXPECT_FALSE(std::filesystem::exists(path));
    EXPECT_TRUE(writer->_partitions_to_writers.empty());
}

TEST_F(IcebergBlockRolloverTest, FailedReopenCleansRolledFile) {
    ASSERT_NO_FATAL_FAILURE(init_writer(1));
    ASSERT_TRUE(write_dates().ok());
    // Only the replacement tries to create a file under the missing parent directory.
    const auto missing = (dir.path() / "missing").string();
    writer->_t_sink.iceberg_table_sink.output_path = missing;
    auto status = write_dates();
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("failed to create file")) << status;
    EXPECT_TRUE(writer->_partitions_to_writers.empty());
    const auto files = state.iceberg_commit_datas();
    ASSERT_EQ(1, files.size());
    EXPECT_EQ(3, files.front().row_count);
    ASSERT_TRUE(std::filesystem::exists(files.front().file_path));
    EXPECT_TRUE(writer->close(status).ok());
    EXPECT_FALSE(std::filesystem::exists(files.front().file_path));
}

} // namespace

} // namespace doris
