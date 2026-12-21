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

#include "exec/spill/spill_file.h"

#include <gtest/gtest.h>
#include <sys/statvfs.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <numeric>
#include <set>
#include <string>
#include <typeinfo>
#include <unordered_map>
#include <vector>

#include "common/config.h"
#include "common/metrics/doris_metrics.h"
#include "common/metrics/metrics.h"
#include "core/block/block.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exec/operator/spill_counters.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exec/spill/local_spill_data_dir.h"
#include "exec/spill/spill_file_manager.h"
#include "exec/spill/spill_file_reader.h"
#include "exec/spill/spill_file_writer.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/fragment_mgr.h"
#include "runtime/runtime_profile.h"
#include "runtime/workload_management/io_context.h"
#include "storage/olap_define.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/slice.h"
#include "util/uid_util.h"
#include "vec/spill/spill_log_sink.h"

namespace doris::vectorized {

namespace {
Status create_empty_spill_test_file(const std::string& path) {
    auto* fs = io::global_local_filesystem().get();
    RETURN_IF_ERROR(fs->create_directory(std::filesystem::path(path).parent_path(), false));
    io::FileWriterPtr writer;
    RETURN_IF_ERROR(fs->create_file(path, &writer));
    return writer->close();
}
} // namespace

class SpillFileTest : public testing::Test {
protected:
    void SetUp() override {
        _runtime_state = std::make_unique<MockRuntimeState>();

        _profile = std::make_unique<RuntimeProfile>("test");
        _custom_profile = std::make_unique<RuntimeProfile>("CustomCounters");
        _common_profile = std::make_unique<RuntimeProfile>("CommonCounters");

        _common_profile->AddHighWaterMarkCounter("MemoryUsage", TUnit::BYTES, "", 1);
        ADD_TIMER_WITH_LEVEL(_common_profile.get(), "ExecTime", 1);

        // Register exactly what PipelineXSpillLocalState registers in production, by
        // reusing the same initializers. Hand-copying the counter names here is what let
        // a misspelled lookup in SpillFileReader ("SpillReadDerializeBlockTime") go
        // unnoticed: the test registered the same misspelling, so the lookup "worked"
        // here while silently returning null in a real query.
        SpillWriteCounters write_counters;
        write_counters.init(_custom_profile.get());
        SpillReadCounters read_counters;
        read_counters.init(_custom_profile.get());

        // Source-only extras, see PipelineXSpillLocalState::init_spill_{write,read}_counters.
        ADD_TIMER_WITH_LEVEL(_custom_profile.get(), profile::SPILL_TOTAL_TIME, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), profile::SPILL_WRITE_FILE_BYTES, TUnit::BYTES,
                               1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), profile::SPILL_WRITE_FILE_TOTAL_COUNT,
                               TUnit::UNIT, 1);
        ADD_COUNTER_WITH_LEVEL(_custom_profile.get(), profile::SPILL_WRITE_FILE_CURRENT_BYTES,
                               TUnit::BYTES, 1);

        _profile->add_child(_custom_profile.get(), true);
        _profile->add_child(_common_profile.get(), true);

        _spill_dir = "./ut_dir/spill_file_test";
        _second_spill_dir = "./ut_dir/spill_file_test_second";
        auto spill_data_dir = std::make_unique<LocalSpillDataDir>(_spill_dir, 1024L * 1024 * 128,
                                                                  TStorageMedium::SSD);
        auto st = io::global_local_filesystem()->create_directory(spill_data_dir->path(), false);
        ASSERT_TRUE(st.ok()) << "create directory failed: " << st.to_string();
        auto second_spill_data_dir = std::make_unique<LocalSpillDataDir>(
                _second_spill_dir, 1024L * 1024 * 128, TStorageMedium::HDD);
        st = io::global_local_filesystem()->create_directory(second_spill_data_dir->path(), false);
        ASSERT_TRUE(st.ok()) << "create directory failed: " << st.to_string();

        std::unordered_map<std::string, std::unique_ptr<SpillDataDir>> data_map;
        _data_dir_ptr = spill_data_dir.get();
        _second_data_dir_ptr = second_spill_data_dir.get();
        data_map.emplace("test", std::move(spill_data_dir));
        data_map.emplace("test_second", std::move(second_spill_data_dir));
        auto* spill_file_manager = new SpillFileManager(std::move(data_map));
        ExecEnv::GetInstance()->_spill_file_mgr = spill_file_manager;
        st = spill_file_manager->init();
        ASSERT_TRUE(st.ok()) << "init spill file manager failed: " << st.to_string();
        spill_file_manager->stop();
    }

    void TearDown() override {
        ExecEnv::GetInstance()->spill_file_mgr()->stop();
        _runtime_state.reset();
        ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);
        SAFE_DELETE(ExecEnv::GetInstance()->_spill_file_mgr);
        // Clean up test directory
        auto st = io::global_local_filesystem()->delete_directory(_spill_dir);
        (void)st;
        st = io::global_local_filesystem()->delete_directory(_second_spill_dir);
        (void)st;
    }

    Block _create_int_block(const std::vector<int32_t>& data) {
        return ColumnHelper::create_block<DataTypeInt32>(data);
    }

    Block _create_two_column_block(const std::vector<int32_t>& col1,
                                   const std::vector<int64_t>& col2) {
        auto block = ColumnHelper::create_block<DataTypeInt32>(col1);
        block.insert(ColumnHelper::create_column_with_name<DataTypeInt64>(col2));
        return block;
    }

    void _write_and_release_spill_file(const TUniqueId& query_id, QueryContext* query_ctx,
                                       LocalSpillDataDir* data_dir,
                                       const std::string& relative_path) {
        TQueryGlobals query_globals;
        auto runtime_state = std::make_unique<MockRuntimeState>(
                query_id, 0, query_ctx->query_options(), query_globals, ExecEnv::GetInstance(),
                query_ctx);

        auto spill_file = std::make_shared<SpillFile>(
                data_dir, fmt::format("{}/{}", print_id(query_id), relative_path));

        SpillFileWriterSPtr writer;
        auto st = spill_file->create_writer(runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());
        auto block = _create_int_block({1, 2, 3});
        st = writer->write_block(runtime_state.get(), block);
        ASSERT_TRUE(st.ok());
        st = writer->close();
        ASSERT_TRUE(st.ok());
        writer.reset();
        spill_file.reset();
    }

    void _create_residual_file(const std::string& file_path) {
        auto status = create_empty_spill_test_file(file_path);
        ASSERT_TRUE(status.ok()) << status;
    }

    std::set<std::string> _gc_subdirectories(LocalSpillDataDir* data_dir) {
        std::set<std::string> subdirectories;
        for (const auto& entry :
             std::filesystem::directory_iterator(data_dir->get_spill_data_gc_path())) {
            if (entry.is_directory()) {
                subdirectories.emplace(entry.path().filename().string());
            }
        }
        return subdirectories;
    }

    std::unique_ptr<MockRuntimeState> _runtime_state;
    std::unique_ptr<RuntimeProfile> _profile;
    std::unique_ptr<RuntimeProfile> _custom_profile;
    std::unique_ptr<RuntimeProfile> _common_profile;
    std::string _spill_dir;
    std::string _second_spill_dir;
    LocalSpillDataDir* _data_dir_ptr = nullptr;
    LocalSpillDataDir* _second_data_dir_ptr = nullptr;
};

// ═══════════════════════════════════════════════════════════════════════
// SpillFile basic tests
// ═══════════════════════════════════════════════════════════════════════

TEST_F(SpillFileTest, CreateSpillFile) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/test_file",
                                                                          spill_file);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(spill_file != nullptr);
    ASSERT_FALSE(spill_file->ready_for_reading());
}

TEST_F(SpillFileTest, CreateWriterAndReader) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/create_wr",
                                                                          spill_file);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Create writer
    SpillFileWriterSPtr writer;
    st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(writer != nullptr);
    SpillFileWriter* raw_writer = writer.get();
    ASSERT_EQ(typeid(*raw_writer), typeid(SpillFileWriter));

    // Close writer with no data written
    st = writer->close();
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(spill_file->ready_for_reading());

    // Create reader on empty file (0 parts)
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    ASSERT_TRUE(reader != nullptr);
    SpillFileReader* raw_reader = reader.get();
    ASSERT_EQ(typeid(*raw_reader), typeid(SpillFileReader));

    st = reader->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    Block block;
    bool eos = false;
    st = reader->read(&block, &eos);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(eos);

    st = reader->close();
    ASSERT_TRUE(st.ok()) << st.to_string();
}

// ═══════════════════════════════════════════════════════════════════════
// SpillFileWriter tests
// ═══════════════════════════════════════════════════════════════════════

TEST_F(SpillFileTest, LocalLifecycleCountsWrittenAndUnwrittenFilesOnce) {
    ExecEnv::GetInstance()->spill_file_mgr()->stop();
    SpillLogSink logs;
    const int64_t created = _data_dir_ptr->spill_file_created_total->value();
    const int64_t deleted = _data_dir_ptr->spill_file_deleted_total->value();
    auto file = std::make_shared<SpillFile>(_data_dir_ptr, "query_local_lifecycle/sort-1");
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    ASSERT_TRUE(writer->write_block(_runtime_state.get(), _create_int_block({1, 2, 3})).ok());
    EXPECT_EQ(logs.count(google::INFO, "[spill][close] query_id=query_local_lifecycle,"), 0);
    ASSERT_TRUE(writer->close().ok());
    EXPECT_EQ(logs.count(google::INFO, "[spill][close] query_id=query_local_lifecycle,"), 1);
    file->gc();
    file->gc();
    file.reset();
    writer.reset();
    auto unwritten = std::make_shared<SpillFile>(_data_dir_ptr, "query_local_lifecycle/sort-2");
    unwritten->gc();
    unwritten.reset();
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);
    EXPECT_EQ(_data_dir_ptr->spill_file_created_total->value(), created + 2);
    EXPECT_EQ(_data_dir_ptr->spill_file_deleted_total->value(), deleted + 2);
    EXPECT_EQ(logs.count(google::INFO, "[spill][create] query_id=query_local_lifecycle,"), 2);
    EXPECT_EQ(logs.count(google::INFO, "[spill][delete] query_id=query_local_lifecycle,"), 2);
    EXPECT_NE(logs.text().find("storage=local,"), std::string::npos);
    EXPECT_NE(logs.text().find("path=" + _data_dir_ptr->get_spill_data_path() +
                               "/query_local_lifecycle/sort-1"),
              std::string::npos);
    EXPECT_NE(logs.text().find("cleanup=unwritten, status=OK"), std::string::npos);
}

TEST_F(SpillFileTest, LocalFailedDeletionCountsOnlySuccessfulRetry) {
    auto* manager = ExecEnv::GetInstance()->spill_file_mgr();
    manager->stop();
    SpillLogSink logs;
    const int64_t deleted = _data_dir_ptr->spill_file_deleted_total->value();
    auto file = std::make_shared<SpillFile>(_data_dir_ptr, "query_local_retry/sort-1");
    SpillFileWriterSPtr writer;
    ASSERT_TRUE(file->create_writer(_runtime_state.get(), _profile.get(), writer).ok());
    ASSERT_TRUE(writer->write_block(_runtime_state.get(), _create_int_block({1, 2, 3})).ok());
    ASSERT_TRUE(writer->close().ok());
    constexpr auto gc_error = "fault_inject::spill_file::gc";
    Defer restore {[&]() { DebugPoints::instance()->remove(gc_error); }};
    test::set_config(config::enable_debug_points, true);
    auto debug_point = std::make_shared<DebugPoint>();
    debug_point->execute_limit = 1;
    DebugPoints::instance()->add(gc_error, debug_point);
    file->gc();
    file->gc();
    manager->gc(1000);
    EXPECT_EQ(_data_dir_ptr->spill_file_deleted_total->value(), deleted);
    EXPECT_EQ(manager->pending_delete_dir_count(), 1);
    // Retry warnings share a process-wide rate limit; the retained path and counters prove
    // the failed deletion even when another store used this warning's log slot first.
    EXPECT_TRUE(std::filesystem::exists(_data_dir_ptr->get_spill_data_path() +
                                        "/query_local_retry/sort-1"));
    EXPECT_LE(logs.count(google::WARNING, "[spill][delete_retry] query_id=query_local_retry,"), 1);
    DebugPoints::instance()->remove(gc_error);
    manager->gc(1000);
    file.reset();
    writer.reset();
    EXPECT_EQ(_data_dir_ptr->spill_file_deleted_total->value(), deleted + 1);
    EXPECT_EQ(logs.count(google::INFO, "[spill][delete] query_id=query_local_retry,"), 1);
    EXPECT_EQ(manager->pending_delete_dir_count(), 0);
    EXPECT_NE(logs.text().find("cleanup=directory, retry_count=1, status=OK"), std::string::npos);
}

TEST_F(SpillFileTest, WriteSingleBlock) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/single_block",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    SpillFileWriterSPtr writer;
    st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
    ASSERT_TRUE(st.ok());

    auto block = _create_int_block({1, 2, 3, 4, 5});
    st = writer->write_block(_runtime_state.get(), block);
    ASSERT_TRUE(st.ok()) << st.to_string();

    st = writer->close();
    ASSERT_TRUE(st.ok()) << st.to_string();

    ASSERT_TRUE(spill_file->ready_for_reading());

    auto* write_rows_counter = _custom_profile->get_counter("SpillWriteRows");
    ASSERT_TRUE(write_rows_counter != nullptr);
    ASSERT_EQ(write_rows_counter->value(), 5);
}

TEST_F(SpillFileTest, WriteMultipleBlocks) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/multi_blocks",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    SpillFileWriterSPtr writer;
    st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
    ASSERT_TRUE(st.ok());

    for (int i = 0; i < 5; ++i) {
        auto block = _create_int_block({i * 10, i * 10 + 1, i * 10 + 2});
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok()) << "write block " << i << " failed: " << st.to_string();
    }

    st = writer->close();
    ASSERT_TRUE(st.ok()) << st.to_string();

    auto* write_rows_counter = _custom_profile->get_counter("SpillWriteRows");
    ASSERT_EQ(write_rows_counter->value(), 15);

    auto* write_block_counter = _custom_profile->get_counter("SpillWriteBlockCount");
    ASSERT_EQ(write_block_counter->value(), 5);
}

TEST_F(SpillFileTest, WriteTwoColumnBlock) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/two_col",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    SpillFileWriterSPtr writer;
    st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
    ASSERT_TRUE(st.ok());

    auto block = _create_two_column_block({1, 2, 3}, {100, 200, 300});
    st = writer->write_block(_runtime_state.get(), block);
    ASSERT_TRUE(st.ok()) << st.to_string();

    st = writer->close();
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(spill_file->ready_for_reading());
}

TEST_F(SpillFileTest, WriteEmptyBlock) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/empty_block",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    SpillFileWriterSPtr writer;
    st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
    ASSERT_TRUE(st.ok());

    Block empty_block;
    st = writer->write_block(_runtime_state.get(), empty_block);
    ASSERT_TRUE(st.ok()) << st.to_string();

    st = writer->close();
    ASSERT_TRUE(st.ok()) << st.to_string();
}

TEST_F(SpillFileTest, DoubleCloseWriter) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/double_close",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    SpillFileWriterSPtr writer;
    st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
    ASSERT_TRUE(st.ok());

    auto block = _create_int_block({1, 2, 3});
    st = writer->write_block(_runtime_state.get(), block);
    ASSERT_TRUE(st.ok());

    st = writer->close();
    ASSERT_TRUE(st.ok());

    // Double close should be a no-op
    st = writer->close();
    ASSERT_TRUE(st.ok());
}

// ═══════════════════════════════════════════════════════════════════════
// SpillFileReader tests
// ═══════════════════════════════════════════════════════════════════════

TEST_F(SpillFileTest, ReadSingleBlock) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/read_single",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    // Write
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        auto block = _create_int_block({10, 20, 30, 40, 50});
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok());

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Read
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    Block block;
    bool eos = false;
    st = reader->read(&block, &eos);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 5);

    // Verify data
    auto col = block.get_by_position(0).column;
    ASSERT_EQ(col->get_int(0), 10);
    ASSERT_EQ(col->get_int(1), 20);
    ASSERT_EQ(col->get_int(2), 30);
    ASSERT_EQ(col->get_int(3), 40);
    ASSERT_EQ(col->get_int(4), 50);

    // Next read should be EOS
    Block block2;
    st = reader->read(&block2, &eos);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(eos);

    st = reader->close();
    ASSERT_TRUE(st.ok());
}

TEST_F(SpillFileTest, NonemptyPartWithZeroBlockCountIsRejected) {
    auto spill_file = std::make_shared<SpillFile>(_data_dir_ptr, "test_query/zero_block_count");
    SpillFileWriterSPtr writer;
    auto st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
    ASSERT_TRUE(st.ok()) << st;
    for (int i = 0; i < 3; ++i) {
        std::vector<int32_t> values(100);
        std::iota(values.begin(), values.end(), i * 100);
        auto block = _create_int_block(values);
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok()) << st;
    }
    st = writer->close();
    ASSERT_TRUE(st.ok()) << st;
    writer.reset();

    auto baseline = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = baseline->open();
    ASSERT_TRUE(st.ok()) << st;
    size_t rows = 0;
    int64_t sum = 0;
    bool eos = false;
    while (!eos) {
        Block block;
        st = baseline->read(&block, &eos);
        ASSERT_TRUE(st.ok()) << st;
        rows += block.rows();
        for (size_t row = 0; row < block.rows(); ++row) {
            sum += block.get_by_position(0).column->get_int(row);
        }
    }
    ASSERT_EQ(rows, 300);
    ASSERT_EQ(sum, 44850);
    st = baseline->close();
    ASSERT_TRUE(st.ok()) << st;

    const auto part_path = std::filesystem::path(_data_dir_ptr->get_spill_data_path()) /
                           "test_query/zero_block_count/0";
    std::ifstream original_input(part_path, std::ios::binary);
    ASSERT_TRUE(original_input.is_open());
    const std::string original((std::istreambuf_iterator<char>(original_input)),
                               std::istreambuf_iterator<char>());
    original_input.close();
    ASSERT_GT(original.size(), 5 * sizeof(size_t));
    size_t original_count = 0;
    size_t original_max = 0;
    memcpy(&original_count, original.data() + original.size() - sizeof(size_t), sizeof(size_t));
    memcpy(&original_max, original.data() + original.size() - 2 * sizeof(size_t), sizeof(size_t));
    ASSERT_EQ(original_count, 3);
    ASSERT_GT(original_max, 0);

    // Change only the closed part's count: its data, offsets, maximum size and length stay intact.
    std::fstream part(part_path, std::ios::binary | std::ios::in | std::ios::out);
    ASSERT_TRUE(part.is_open());
    const size_t zero = 0;
    part.seekp(-static_cast<std::streamoff>(sizeof(size_t)), std::ios::end);
    part.write(reinterpret_cast<const char*>(&zero), sizeof(zero));
    part.flush();
    ASSERT_TRUE(part.good());
    part.close();
    ASSERT_EQ(std::filesystem::file_size(part_path), original.size());
    std::ifstream corrupted_input(part_path, std::ios::binary);
    const std::string corrupted((std::istreambuf_iterator<char>(corrupted_input)),
                                std::istreambuf_iterator<char>());
    ASSERT_EQ(corrupted.size(), original.size());
    ASSERT_EQ(corrupted.substr(0, corrupted.size() - sizeof(size_t)),
              original.substr(0, original.size() - sizeof(size_t)));

    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    const auto open_status = reader->open();
    EXPECT_TRUE(open_status.is<ErrorCode::INTERNAL_ERROR>()) << open_status;
    EXPECT_NE(open_status.to_string().find("corrupted zero-block footer"), std::string::npos);
    EXPECT_NE(open_status.to_string().find(part_path.native()), std::string::npos);
}

TEST_F(SpillFileTest, ZeroBlockFooterFieldConsistency) {
    struct Case {
        const char* name;
        size_t payload_bytes;
        size_t max_block_size;
        bool valid;
    };
    const Case cases[] = {
            {"empty", 0, 0, true}, {"nonzero_max", 0, 1, false}, {"extra_payload", 1, 0, false}};
    for (const auto& test : cases) {
        SCOPED_TRACE(test.name);
        const auto directory = std::filesystem::path(_spill_dir) / test.name;
        auto st = io::global_local_filesystem()->create_directory(directory, false);
        ASSERT_TRUE(st.ok()) << st;
        std::string bytes(test.payload_bytes, 'x');
        const size_t zero = 0;
        bytes.append(reinterpret_cast<const char*>(&test.max_block_size), sizeof(size_t));
        bytes.append(reinterpret_cast<const char*>(&zero), sizeof(size_t));
        io::FileWriterPtr writer;
        st = io::global_local_filesystem()->create_file(directory / "0", &writer);
        ASSERT_TRUE(st.ok()) << st;
        st = writer->append(Slice(bytes));
        ASSERT_TRUE(st.ok()) << st;
        st = writer->close();
        ASSERT_TRUE(st.ok()) << st;
        writer.reset();

        SpillFileReader reader(_runtime_state.get(), _profile.get(), _data_dir_ptr,
                               io::global_local_filesystem(), directory.string(),
                               {static_cast<int64_t>(bytes.size())});
        st = reader.open();
        if (test.valid) {
            ASSERT_TRUE(st.ok()) << st;
            Block block;
            bool eos = false;
            st = reader.read(&block, &eos);
            ASSERT_TRUE(st.ok()) << st;
            EXPECT_TRUE(eos);
            EXPECT_EQ(block.rows(), 0);
        } else {
            EXPECT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;
            EXPECT_NE(st.to_string().find("corrupted zero-block footer"), std::string::npos);
            EXPECT_NE(st.to_string().find((directory / "0").native()), std::string::npos);
        }
    }
}

TEST_F(SpillFileTest, OpenCanRetryAfterFailure) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/open_retry",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        auto block = _create_int_block({7, 8, 9});
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok());

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    const auto first_part_path =
            std::filesystem::path(_spill_dir) / "spill" / "test_query" / "open_retry" / "0";
    const auto second_part_path =
            std::filesystem::path(_second_spill_dir) / "spill" / "test_query" / "open_retry" / "0";
    const auto part_path =
            std::filesystem::exists(first_part_path) ? first_part_path : second_part_path;
    ASSERT_TRUE(std::filesystem::exists(part_path));
    auto backup_path = part_path;
    backup_path += ".bak";

    std::filesystem::rename(part_path, backup_path);

    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_FALSE(st.ok());

    std::filesystem::rename(backup_path, part_path);

    st = reader->open();
    ASSERT_TRUE(st.ok()) << st.to_string();

    Block block;
    bool eos = false;
    st = reader->read(&block, &eos);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 3);

    auto col = block.get_by_position(0).column;
    ASSERT_EQ(col->get_int(0), 7);
    ASSERT_EQ(col->get_int(1), 8);
    ASSERT_EQ(col->get_int(2), 9);
}

TEST_F(SpillFileTest, ReadMultipleBlocks) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/read_multi",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    const int num_blocks = 10;
    const int rows_per_block = 100;

    // Write
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        for (int b = 0; b < num_blocks; ++b) {
            std::vector<int32_t> data(rows_per_block);
            std::iota(data.begin(), data.end(), b * rows_per_block);
            auto block = _create_int_block(data);
            st = writer->write_block(_runtime_state.get(), block);
            ASSERT_TRUE(st.ok());
        }

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Read all blocks
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    size_t total_rows = 0;
    int block_count = 0;
    bool eos = false;
    while (!eos) {
        Block block;
        st = reader->read(&block, &eos);
        ASSERT_TRUE(st.ok()) << st.to_string();
        if (!eos) {
            total_rows += block.rows();
            ++block_count;
        }
    }

    ASSERT_EQ(total_rows, num_blocks * rows_per_block);
    ASSERT_EQ(block_count, num_blocks);

    st = reader->close();
    ASSERT_TRUE(st.ok());
}

TEST_F(SpillFileTest, ReadTwoColumnBlock) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/read_two_col",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    // Write
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        auto block = _create_two_column_block({1, 2, 3, 4}, {100, 200, 300, 400});
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok());

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Read
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    Block block;
    bool eos = false;
    st = reader->read(&block, &eos);
    ASSERT_TRUE(st.ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 4);
    ASSERT_EQ(block.columns(), 2);

    // Verify col1
    auto col1 = block.get_by_position(0).column;
    ASSERT_EQ(col1->get_int(0), 1);
    ASSERT_EQ(col1->get_int(3), 4);

    // Verify col2
    auto col2 = block.get_by_position(1).column;
    ASSERT_EQ(col2->get_int(0), 100);
    ASSERT_EQ(col2->get_int(3), 400);

    st = reader->close();
    ASSERT_TRUE(st.ok());
}

// ═══════════════════════════════════════════════════════════════════════
// Roundtrip tests (write -> read -> verify)
// ═══════════════════════════════════════════════════════════════════════

TEST_F(SpillFileTest, RoundtripSingleBlock) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file(
            "test_query/roundtrip_single", spill_file);
    ASSERT_TRUE(st.ok());

    std::vector<int32_t> original_data = {42, 7, 99, 1, 0, -5, 1000};

    // Write
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        auto block = _create_int_block(original_data);
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok());

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Read & verify
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    Block block;
    bool eos = false;
    st = reader->read(&block, &eos);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(block.rows(), original_data.size());

    auto col = block.get_by_position(0).column;
    for (size_t i = 0; i < original_data.size(); ++i) {
        ASSERT_EQ(col->get_int(i), original_data[i]) << "mismatch at index " << i;
    }

    st = reader->close();
    ASSERT_TRUE(st.ok());
}

TEST_F(SpillFileTest, RoundtripMultipleBlocks) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file(
            "test_query/roundtrip_multi", spill_file);
    ASSERT_TRUE(st.ok());

    std::vector<std::vector<int32_t>> all_data = {
            {1, 2, 3},
            {10, 20, 30, 40},
            {100, 200},
            {-1, -2, -3, -4, -5},
    };

    // Write
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        for (const auto& data : all_data) {
            auto block = _create_int_block(data);
            st = writer->write_block(_runtime_state.get(), block);
            ASSERT_TRUE(st.ok());
        }

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Read & verify
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    size_t block_idx = 0;
    bool eos = false;
    while (!eos && block_idx < all_data.size()) {
        Block block;
        st = reader->read(&block, &eos);
        ASSERT_TRUE(st.ok());
        if (eos) break;

        ASSERT_EQ(block.rows(), all_data[block_idx].size())
                << "block " << block_idx << " row count mismatch";

        auto col = block.get_by_position(0).column;
        for (size_t i = 0; i < all_data[block_idx].size(); ++i) {
            ASSERT_EQ(col->get_int(i), all_data[block_idx][i])
                    << "mismatch at block " << block_idx << " row " << i;
        }
        ++block_idx;
    }

    ASSERT_EQ(block_idx, all_data.size());

    st = reader->close();
    ASSERT_TRUE(st.ok());
}

TEST_F(SpillFileTest, RoundtripLargeData) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file(
            "test_query/roundtrip_large", spill_file);
    ASSERT_TRUE(st.ok());

    const size_t row_count = 100000;
    std::vector<int32_t> data(row_count);
    std::iota(data.begin(), data.end(), 0);

    // Write
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        auto block = _create_int_block(data);
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok());

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Read & verify
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    Block block;
    bool eos = false;
    st = reader->read(&block, &eos);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(block.rows(), row_count);

    auto col = block.get_by_position(0).column;
    for (size_t i = 0; i < row_count; i += 1000) {
        ASSERT_EQ(col->get_int(i), (int32_t)i) << "mismatch at index " << i;
    }

    st = reader->close();
    ASSERT_TRUE(st.ok());
}

// ═══════════════════════════════════════════════════════════════════════
// Part rotation tests
// ═══════════════════════════════════════════════════════════════════════

TEST_F(SpillFileTest, PartRotation) {
    // Set a very small part size to force rotation
    test::set_config(config::spill_file_part_size_bytes, 1024); // 1KB per part

    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/rotation",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    const int num_blocks = 20;

    // Write many blocks to trigger multiple part rotations
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        for (int i = 0; i < num_blocks; ++i) {
            std::vector<int32_t> data(100);
            std::iota(data.begin(), data.end(), i * 100);
            auto block = _create_int_block(data);
            st = writer->write_block(_runtime_state.get(), block);
            ASSERT_TRUE(st.ok());
        }

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Read back and verify all data across multiple parts
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    size_t total_rows = 0;
    int block_count = 0;
    bool eos = false;
    while (!eos) {
        Block block;
        st = reader->read(&block, &eos);
        ASSERT_TRUE(st.ok());
        if (!eos) {
            total_rows += block.rows();
            ++block_count;
        }
    }

    ASSERT_EQ(total_rows, num_blocks * 100);
    ASSERT_EQ(block_count, num_blocks);

    st = reader->close();
    ASSERT_TRUE(st.ok());
}

TEST_F(SpillFileTest, PartRotationDataIntegrity) {
    // Set a small part size to force rotation
    test::set_config(config::spill_file_part_size_bytes, 512);

    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file(
            "test_query/rotation_integrity", spill_file);
    ASSERT_TRUE(st.ok());

    std::vector<std::vector<int32_t>> all_data;
    const int num_blocks = 30;

    // Write
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        for (int i = 0; i < num_blocks; ++i) {
            std::vector<int32_t> data(50);
            std::iota(data.begin(), data.end(), i * 1000);
            all_data.push_back(data);
            auto block = _create_int_block(data);
            st = writer->write_block(_runtime_state.get(), block);
            ASSERT_TRUE(st.ok());
        }

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Read & verify data integrity across parts
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    size_t block_idx = 0;
    bool eos = false;
    while (!eos) {
        Block block;
        st = reader->read(&block, &eos);
        ASSERT_TRUE(st.ok());
        if (eos) break;

        ASSERT_LT(block_idx, all_data.size());
        ASSERT_EQ(block.rows(), all_data[block_idx].size());

        auto col = block.get_by_position(0).column;
        for (size_t i = 0; i < all_data[block_idx].size(); ++i) {
            ASSERT_EQ(col->get_int(i), all_data[block_idx][i])
                    << "data mismatch at block " << block_idx << " row " << i;
        }
        ++block_idx;
    }

    ASSERT_EQ(block_idx, all_data.size());

    st = reader->close();
    ASSERT_TRUE(st.ok());
}

// ═══════════════════════════════════════════════════════════════════════
// Seek tests
// ═══════════════════════════════════════════════════════════════════════

TEST_F(SpillFileTest, SeekToBlock) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/seek",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    const int num_blocks = 5;

    // Write
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        for (int i = 0; i < num_blocks; ++i) {
            auto block = _create_int_block({i * 10, i * 10 + 1, i * 10 + 2});
            st = writer->write_block(_runtime_state.get(), block);
            ASSERT_TRUE(st.ok());
        }

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Seek to block 2 (0-based) and read
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    st = reader->seek(2);
    ASSERT_TRUE(st.ok()) << st.to_string();

    Block block;
    bool eos = false;
    st = reader->read(&block, &eos);
    ASSERT_TRUE(st.ok());
    ASSERT_FALSE(eos);
    ASSERT_EQ(block.rows(), 3);

    auto col = block.get_by_position(0).column;
    ASSERT_EQ(col->get_int(0), 20);
    ASSERT_EQ(col->get_int(1), 21);
    ASSERT_EQ(col->get_int(2), 22);

    st = reader->close();
    ASSERT_TRUE(st.ok());
}

TEST_F(SpillFileTest, SeekBeyondEnd) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/seek_beyond",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    // Write 3 blocks
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        for (int i = 0; i < 3; ++i) {
            auto block = _create_int_block({i});
            st = writer->write_block(_runtime_state.get(), block);
            ASSERT_TRUE(st.ok());
        }

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    // Seek beyond the end
    st = reader->seek(100);
    ASSERT_TRUE(st.ok()) << st.to_string();

    Block block;
    bool eos = false;
    st = reader->read(&block, &eos);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(eos);

    st = reader->close();
    ASSERT_TRUE(st.ok());
}

// ═══════════════════════════════════════════════════════════════════════
// SpillFile GC/lifecycle tests
// ═══════════════════════════════════════════════════════════════════════

TEST_F(SpillFileTest, GCCleansUpFiles) {
    std::string spill_file_dir;

    {
        SpillFileSPtr spill_file;
        auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/gc_test",
                                                                              spill_file);
        ASSERT_TRUE(st.ok());

        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        auto block = _create_int_block({1, 2, 3});
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok());

        st = writer->close();
        ASSERT_TRUE(st.ok());

        // Remember the selected spill directory path.
        bool exists = false;
        for (auto* data_dir : {_data_dir_ptr, _second_data_dir_ptr}) {
            auto candidate = data_dir->get_spill_data_path() + "/test_query/gc_test";
            st = io::global_local_filesystem()->exists(candidate, &exists);
            ASSERT_TRUE(st.ok());
            if (exists) {
                spill_file_dir = std::move(candidate);
                break;
            }
        }
        ASSERT_TRUE(exists);

        // spill_file goes out of scope here, destructor calls gc()
    }

    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);
    // GC deletes the directory after the file has been released
    bool exists = false;
    auto st = io::global_local_filesystem()->exists(spill_file_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_FALSE(exists);
}

TEST_F(SpillFileTest, UpdateCapacityTracksInodeUsage) {
    auto entity = DorisMetrics::instance()->metric_registry()->get_entity(
            "spill_data_dir." + _spill_dir, {{"path", _spill_dir + "/" + SPILL_DIR_PREFIX}});
    ASSERT_NE(entity, nullptr);
    auto* inode_total = dynamic_cast<IntGauge*>(entity->get_metric("spill_disk_inode_total"));
    auto* inode_available =
            dynamic_cast<IntGauge*>(entity->get_metric("spill_disk_inode_available"));
    ASSERT_NE(inode_total, nullptr);
    ASSERT_NE(inode_available, nullptr);

    // The inode total is not a constant on every file system. APFS reports the free inodes as
    // 40 x the free blocks of the container, so f_files (used + free inodes) changes whenever any
    // process creates or deletes a file or allocates or frees space on any volume of that
    // container: while one other process creates and deletes small files, it changes about 150k
    // times a second, in both directions. A statvfs() taken after update_capacity() then often
    // sees a different total from the one update_capacity() recorded, so retry until they match.
    // The spill gc thread refreshes the same metrics every spill_gc_interval_ms, so check the
    // values read in the attempt that matched rather than reading the gauges again.
    struct statvfs vfs {};
    int64_t total = 0;
    int64_t available = 0;
    std::string debug_string;
    std::string expected_inodes;
    int attempts = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do {
        ++attempts;
        auto st = _data_dir_ptr->update_capacity();
        ASSERT_TRUE(st.ok()) << st.to_string();
        total = inode_total->value();
        available = inode_available->value();
        ASSERT_EQ(::statvfs(_data_dir_ptr->path().c_str(), &vfs), 0);
        debug_string = _data_dir_ptr->debug_string();
        expected_inodes = vfs.f_files == 0 ? std::string("inodes: unknown")
                                           : fmt::format("inodes: total: {}, used: ", vfs.f_files);
    } while ((total != static_cast<int64_t>(vfs.f_files) ||
              debug_string.find(expected_inodes) == std::string::npos) &&
             std::chrono::steady_clock::now() < deadline);

    // The free inode count changes concurrently, so only cross-check the total.
    EXPECT_EQ(total, static_cast<int64_t>(vfs.f_files)) << "attempts: " << attempts;
    EXPECT_LE(available, total);
    EXPECT_NE(debug_string.find(expected_inodes), std::string::npos) << debug_string;
    if (vfs.f_files != 0) {
        EXPECT_NE(debug_string.find("used pct: "), std::string::npos) << debug_string;
    }
}

// spill_storage_limit_bytes caps every local spill path on top of spill_storage_limit; the
// smaller limit wins and 0 leaves the percentage limit alone.
TEST_F(SpillFileTest, StorageLimitBytesCapsLocalPath) {
    test::set_config(config::spill_storage_limit, "20%");

    test::set_config(config::spill_storage_limit_bytes, 0);
    ASSERT_TRUE(_data_dir_ptr->update_capacity().ok());
    const int64_t percent_limit = _data_dir_ptr->get_spill_data_limit();
    ASSERT_GT(percent_limit, 1024);

    // A byte limit below the percentage limit takes effect.
    test::set_config(config::spill_storage_limit_bytes, 1024);
    ASSERT_TRUE(_data_dir_ptr->update_capacity().ok());
    EXPECT_EQ(_data_dir_ptr->get_spill_data_limit(), 1024);
    EXPECT_TRUE(_data_dir_ptr->reach_capacity_limit(1025));

    // A byte limit above the percentage limit does not raise it.
    test::set_config(config::spill_storage_limit_bytes, percent_limit + 1);
    ASSERT_TRUE(_data_dir_ptr->update_capacity().ok());
    EXPECT_EQ(_data_dir_ptr->get_spill_data_limit(), percent_limit);

    // The smaller of an absolute spill_storage_limit and the byte limit wins as well.
    test::set_config(config::spill_storage_limit, "4096");
    test::set_config(config::spill_storage_limit_bytes, 2048);
    ASSERT_TRUE(_data_dir_ptr->update_capacity().ok());
    EXPECT_EQ(_data_dir_ptr->get_spill_data_limit(), 2048);
    test::set_config(config::spill_storage_limit_bytes, 8192);
    ASSERT_TRUE(_data_dir_ptr->update_capacity().ok());
    EXPECT_EQ(_data_dir_ptr->get_spill_data_limit(), 4096);
}

TEST_F(SpillFileTest, GCCleansUpGcRootBacklog) {
    ExecEnv::GetInstance()->spill_file_mgr()->stop();

    // A query directory holding both an operator directory with a part file and a loose file,
    // plus an already empty query directory, mirror what init() and SpillFile::gc() leave behind.
    const auto gc_root = _data_dir_ptr->get_spill_data_gc_path();
    const auto pending_query_dir = _data_dir_ptr->get_spill_data_gc_path("pending-query");
    const auto empty_query_dir = _data_dir_ptr->get_spill_data_gc_path("empty-query");
    _create_residual_file(pending_query_dir + "/sort-1-2-3/0");
    _create_residual_file(pending_query_dir + "/loose-file");
    auto st = io::global_local_filesystem()->create_directory(empty_query_dir, false);
    ASSERT_TRUE(st.ok()) << st.to_string();

    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    bool exists = false;
    st = io::global_local_filesystem()->exists(pending_query_dir + "/sort-1-2-3", &exists);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_FALSE(exists);
    st = io::global_local_filesystem()->exists(pending_query_dir + "/loose-file", &exists);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_FALSE(exists);
    st = io::global_local_filesystem()->exists(empty_query_dir, &exists);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_FALSE(exists);

    // The emptied query directory is removed by the next round, the gc root itself stays.
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);
    st = io::global_local_filesystem()->exists(pending_query_dir, &exists);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_FALSE(exists);
    st = io::global_local_filesystem()->exists(gc_root, &exists);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_TRUE(exists);
}

TEST_F(SpillFileTest, QueryContextDeletesEmptySpillDirectory) {
    ExecEnv::GetInstance()->spill_file_mgr()->stop();

    TUniqueId query_id;
    query_id.hi = 1;
    query_id.lo = 2;
    auto query_id_str = print_id(query_id);
    auto query_ctx = MockQueryContext::create(query_id);

    auto query_dir = _data_dir_ptr->get_spill_data_path(query_id_str);
    const auto gc_subdirectories_before = _gc_subdirectories(_data_dir_ptr);
    _write_and_release_spill_file(query_id, query_ctx.get(), _data_dir_ptr, "query_context_gc");

    bool exists = false;
    auto st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(exists);

    query_ctx.reset();
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_FALSE(exists);
    st = io::global_local_filesystem()->exists(_data_dir_ptr->get_spill_data_path(), &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(exists);
    EXPECT_EQ(_gc_subdirectories(_data_dir_ptr), gc_subdirectories_before);
}

TEST_F(SpillFileTest, QueryContextCleansUpNestedSpillDirectory) {
    TUniqueId query_id;
    query_id.hi = 3;
    query_id.lo = 4;
    auto query_id_str = print_id(query_id);
    auto query_ctx = MockQueryContext::create(query_id);

    auto query_dir = _data_dir_ptr->get_spill_data_path(query_id_str);
    auto nested_dir = query_dir + "/nested";
    _write_and_release_spill_file(query_id, query_ctx.get(), _data_dir_ptr,
                                  "nested/query_context_gc");

    bool exists = false;
    auto st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(exists);
    st = io::global_local_filesystem()->exists(nested_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(exists);

    query_ctx.reset();
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_FALSE(exists);
}

TEST_F(SpillFileTest, QueryContextDeletesResidualSpillDirectory) {
    ExecEnv::GetInstance()->spill_file_mgr()->stop();

    TUniqueId query_id;
    query_id.hi = 5;
    query_id.lo = 6;
    auto query_id_str = print_id(query_id);
    auto query_ctx = MockQueryContext::create(query_id);

    auto query_dir = _data_dir_ptr->get_spill_data_path(query_id_str);
    const auto gc_subdirectories_before = _gc_subdirectories(_data_dir_ptr);
    _write_and_release_spill_file(query_id, query_ctx.get(), _data_dir_ptr, "query_context_gc");

    auto residual_file = query_dir + "/residual/temporary-data";
    _create_residual_file(residual_file);

    bool exists = false;
    auto st = io::global_local_filesystem()->exists(residual_file, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(exists);

    query_ctx.reset();
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_FALSE(exists);

    EXPECT_EQ(_gc_subdirectories(_data_dir_ptr), gc_subdirectories_before);
}

TEST_F(SpillFileTest, QueryContextCleansUpAllTouchedSpillDirectories) {
    TUniqueId query_id;
    query_id.hi = 9;
    query_id.lo = 10;
    auto query_id_str = print_id(query_id);
    auto query_ctx = MockQueryContext::create(query_id);

    auto first_query_dir = _data_dir_ptr->get_spill_data_path(query_id_str);
    auto second_query_dir = _second_data_dir_ptr->get_spill_data_path(query_id_str);
    const auto first_gc_subdirectories_before = _gc_subdirectories(_data_dir_ptr);
    const auto second_gc_subdirectories_before = _gc_subdirectories(_second_data_dir_ptr);
    _write_and_release_spill_file(query_id, query_ctx.get(), _data_dir_ptr, "first");
    _write_and_release_spill_file(query_id, query_ctx.get(), _second_data_dir_ptr, "second");

    bool first_exists = false;
    bool second_exists = false;
    auto st = io::global_local_filesystem()->exists(first_query_dir, &first_exists);
    ASSERT_TRUE(st.ok());
    st = io::global_local_filesystem()->exists(second_query_dir, &second_exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(first_exists);
    ASSERT_TRUE(second_exists);

    query_ctx.reset();
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    st = io::global_local_filesystem()->exists(first_query_dir, &first_exists);
    ASSERT_TRUE(st.ok());
    st = io::global_local_filesystem()->exists(second_query_dir, &second_exists);
    ASSERT_TRUE(st.ok());
    ASSERT_FALSE(first_exists);
    ASSERT_FALSE(second_exists);
    EXPECT_EQ(_gc_subdirectories(_data_dir_ptr), first_gc_subdirectories_before);
    EXPECT_EQ(_gc_subdirectories(_second_data_dir_ptr), second_gc_subdirectories_before);
}

TEST_F(SpillFileTest, QueryContextContinuesCleanupAfterRootFailure) {
    ExecEnv::GetInstance()->spill_file_mgr()->stop();

    TUniqueId query_id;
    query_id.hi = 11;
    query_id.lo = 12;
    auto query_id_str = print_id(query_id);
    auto query_ctx = MockQueryContext::create(query_id);

    auto first_query_dir = _data_dir_ptr->get_spill_data_path(query_id_str);
    auto second_query_dir = _second_data_dir_ptr->get_spill_data_path(query_id_str);
    const auto first_gc_subdirectories_before = _gc_subdirectories(_data_dir_ptr);
    const auto second_gc_subdirectories_before = _gc_subdirectories(_second_data_dir_ptr);
    _write_and_release_spill_file(query_id, query_ctx.get(), _data_dir_ptr, "first");
    _write_and_release_spill_file(query_id, query_ctx.get(), _second_data_dir_ptr, "second");
    _create_residual_file(first_query_dir + "/residual/temporary-data");
    _create_residual_file(second_query_dir + "/residual/temporary-data");

    const auto live_query_dir = _data_dir_ptr->get_spill_data_path("live-query");
    const auto live_query_file = live_query_dir + "/sentinel";
    _create_residual_file(live_query_file);

    bool first_exists = false;
    bool second_exists = false;
    auto st = io::global_local_filesystem()->exists(first_query_dir, &first_exists);
    ASSERT_TRUE(st.ok());
    st = io::global_local_filesystem()->exists(second_query_dir, &second_exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(first_exists);
    ASSERT_TRUE(second_exists);

    constexpr auto debug_point_name =
            "fault_inject::spill_file_manager::delete_query_spill_directory";
    Defer restore_debug_point([&] { DebugPoints::instance()->remove(debug_point_name); });
    auto debug_point = std::make_shared<DebugPoint>();
    debug_point->execute_limit = 1;
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add(debug_point_name, debug_point);

    query_ctx.reset();
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    st = io::global_local_filesystem()->exists(first_query_dir, &first_exists);
    ASSERT_TRUE(st.ok());
    st = io::global_local_filesystem()->exists(second_query_dir, &second_exists);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(first_exists, second_exists);
    ASSERT_EQ(debug_point->execute_num.load(), 2);

    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    st = io::global_local_filesystem()->exists(first_query_dir, &first_exists);
    ASSERT_TRUE(st.ok());
    st = io::global_local_filesystem()->exists(second_query_dir, &second_exists);
    ASSERT_TRUE(st.ok());
    EXPECT_FALSE(first_exists);
    EXPECT_FALSE(second_exists);

    bool live_query_exists = false;
    st = io::global_local_filesystem()->exists(live_query_file, &live_query_exists);
    ASSERT_TRUE(st.ok());
    EXPECT_TRUE(live_query_exists);

    EXPECT_EQ(_gc_subdirectories(_data_dir_ptr), first_gc_subdirectories_before);
    EXPECT_EQ(_gc_subdirectories(_second_data_dir_ptr), second_gc_subdirectories_before);
}

TEST_F(SpillFileTest, QueryContextRetriesSpillDirectoryDeletionUntilSuccess) {
    ExecEnv::GetInstance()->spill_file_mgr()->stop();

    TUniqueId query_id;
    query_id.hi = 15;
    query_id.lo = 16;
    auto query_id_str = print_id(query_id);
    auto query_ctx = MockQueryContext::create(query_id);

    auto query_dir = _data_dir_ptr->get_spill_data_path(query_id_str);
    const auto gc_subdirectories_before = _gc_subdirectories(_data_dir_ptr);
    _write_and_release_spill_file(query_id, query_ctx.get(), _data_dir_ptr, "retry_cleanup");
    _create_residual_file(query_dir + "/residual/temporary-data");

    constexpr auto debug_point_name =
            "fault_inject::spill_file_manager::delete_query_spill_directory";
    Defer restore_debug_point([&] { DebugPoints::instance()->remove(debug_point_name); });
    auto debug_point = std::make_shared<DebugPoint>();
    debug_point->execute_limit = 5;
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add(debug_point_name, debug_point);

    query_ctx.reset();

    bool exists = false;
    auto st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(exists);

    for (int i = 0; i < 5; ++i) {
        ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);
        st = io::global_local_filesystem()->exists(query_dir, &exists);
        ASSERT_TRUE(st.ok());
        ASSERT_TRUE(exists);
    }

    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);
    st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    EXPECT_FALSE(exists);
    EXPECT_EQ(debug_point->execute_num.load(), 6);
    EXPECT_EQ(_gc_subdirectories(_data_dir_ptr), gc_subdirectories_before);
}

TEST_F(SpillFileTest, RetryPreservesDirectoryQueuedAfterPendingDrain) {
    ExecEnv::GetInstance()->spill_file_mgr()->stop();

    TUniqueId first_query_id;
    first_query_id.hi = 17;
    first_query_id.lo = 18;
    auto first_query_ctx = MockQueryContext::create(first_query_id);
    auto first_query_dir = _data_dir_ptr->get_spill_data_path(print_id(first_query_id));
    _write_and_release_spill_file(first_query_id, first_query_ctx.get(), _data_dir_ptr,
                                  "first_retry_cleanup");
    _create_residual_file(first_query_dir + "/residual/temporary-data");

    TUniqueId second_query_id;
    second_query_id.hi = 19;
    second_query_id.lo = 20;
    auto second_query_ctx = MockQueryContext::create(second_query_id);
    auto second_query_dir = _data_dir_ptr->get_spill_data_path(print_id(second_query_id));
    _write_and_release_spill_file(second_query_id, second_query_ctx.get(), _data_dir_ptr,
                                  "second_retry_cleanup");
    _create_residual_file(second_query_dir + "/residual/temporary-data");

    constexpr auto delete_debug_point_name =
            "fault_inject::spill_file_manager::delete_query_spill_directory";
    constexpr auto after_drain_debug_point_name =
            "fault_inject::spill_file_manager::retry_pending_spill_directories_after_drain";
    Defer restore_debug_points([&] {
        DebugPoints::instance()->remove(after_drain_debug_point_name);
        DebugPoints::instance()->remove(delete_debug_point_name);
    });
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add(delete_debug_point_name);

    first_query_ctx.reset();

    auto after_drain_debug_point = std::make_shared<DebugPoint>();
    after_drain_debug_point->execute_limit = 1;
    after_drain_debug_point->callback = std::function<void()>([&]() { second_query_ctx.reset(); });
    DebugPoints::instance()->add(after_drain_debug_point_name, after_drain_debug_point);

    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    bool first_exists = false;
    auto st = io::global_local_filesystem()->exists(first_query_dir, &first_exists);
    ASSERT_TRUE(st.ok());
    bool second_exists = false;
    st = io::global_local_filesystem()->exists(second_query_dir, &second_exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(first_exists);
    ASSERT_TRUE(second_exists);
    ASSERT_EQ(after_drain_debug_point->execute_num.load(), 1);

    DebugPoints::instance()->remove(after_drain_debug_point_name);
    DebugPoints::instance()->remove(delete_debug_point_name);
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    st = io::global_local_filesystem()->exists(first_query_dir, &first_exists);
    ASSERT_TRUE(st.ok());
    st = io::global_local_filesystem()->exists(second_query_dir, &second_exists);
    ASSERT_TRUE(st.ok());
    EXPECT_FALSE(first_exists);
    EXPECT_FALSE(second_exists);
}

TEST_F(SpillFileTest, FinalCloseReleasesRerunnableQueryContextAndDeletesSpillDirectory) {
    ExecEnv::GetInstance()->spill_file_mgr()->stop();

    auto* exec_env = ExecEnv::GetInstance();
    auto* previous_fragment_mgr = exec_env->_fragment_mgr;
    auto* fragment_mgr = new FragmentMgr(exec_env);
    exec_env->_fragment_mgr = fragment_mgr;

    TUniqueId query_id;
    query_id.hi = 13;
    query_id.lo = 14;
    constexpr int first_fragment_id = 1;
    constexpr int second_fragment_id = 2;
    Defer restore_fragment_mgr([&] {
        fragment_mgr->remove_query_context(query_id);
        fragment_mgr->remove_pipeline_context({query_id, first_fragment_id});
        fragment_mgr->remove_pipeline_context({query_id, second_fragment_id});
        fragment_mgr->stop();
        delete fragment_mgr;
        exec_env->_fragment_mgr = previous_fragment_mgr;
    });

    auto query_ctx = MockQueryContext::create(query_id);
    std::weak_ptr<QueryContext> weak_query_ctx = query_ctx;
    const auto query_id_str = print_id(query_id);
    const auto query_dir = _data_dir_ptr->get_spill_data_path(query_id_str);
    const auto gc_subdirectories_before = _gc_subdirectories(_data_dir_ptr);
    _write_and_release_spill_file(query_id, query_ctx.get(), _data_dir_ptr, "recursive_cte");
    _create_residual_file(query_dir + "/residual/temporary-data");

    auto create_fragment_context = [&](int fragment_id) {
        TPipelineFragmentParams params;
        params.__set_query_id(query_id);
        params.__set_fragment_id(fragment_id);
        params.__set_need_notify_close(true);
        auto context = std::make_shared<PipelineFragmentContext>(
                query_id, params, query_ctx, exec_env, [](RuntimeState*, Status*) {});
        fragment_mgr->_pipeline_map.insert({query_id, fragment_id}, context);
        increment_fragment_executing_count();
        query_ctx->set_pipeline_context(fragment_id, context);
        {
            std::lock_guard lock(fragment_mgr->_rerunnable_params_lock);
            auto& info = fragment_mgr->_rerunnable_params_map[{query_id, fragment_id}];
            info.params = params;
            info.query_ctx = query_ctx;
        }
        return context;
    };

    auto first_fragment_ctx = create_fragment_context(first_fragment_id);
    auto second_fragment_ctx = create_fragment_context(second_fragment_id);
    query_ctx.reset();
    first_fragment_ctx.reset();
    second_fragment_ctx.reset();

    ASSERT_FALSE(weak_query_ctx.expired());
    auto st = fragment_mgr->rerun_fragment({}, query_id, first_fragment_id,
                                           PRerunFragmentParams::FINAL_CLOSE);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(fragment_mgr->_pipeline_map.num_items(), 1);
    {
        std::lock_guard lock(fragment_mgr->_rerunnable_params_lock);
        EXPECT_FALSE(fragment_mgr->_rerunnable_params_map.contains({query_id, first_fragment_id}));
        EXPECT_TRUE(fragment_mgr->_rerunnable_params_map.contains({query_id, second_fragment_id}));
    }
    EXPECT_FALSE(weak_query_ctx.expired());

    bool exists = false;
    st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    EXPECT_TRUE(exists);

    st = fragment_mgr->rerun_fragment({}, query_id, second_fragment_id,
                                      PRerunFragmentParams::FINAL_CLOSE);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(fragment_mgr->_pipeline_map.num_items(), 0);
    {
        std::lock_guard lock(fragment_mgr->_rerunnable_params_lock);
        EXPECT_TRUE(fragment_mgr->_rerunnable_params_map.empty());
    }
    EXPECT_TRUE(weak_query_ctx.expired());
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    EXPECT_FALSE(exists);

    EXPECT_EQ(_gc_subdirectories(_data_dir_ptr), gc_subdirectories_before);
}

TEST_F(SpillFileTest, QueryContextSkipsCleanupWithoutSpill) {
    TUniqueId query_id;
    query_id.hi = 7;
    query_id.lo = 8;
    auto query_id_str = print_id(query_id);
    auto query_ctx = MockQueryContext::create(query_id);
    auto query_dir = _data_dir_ptr->get_spill_data_path(query_id_str);

    // No spill root was recorded for this query, so teardown must leave this untracked directory.
    auto st = io::global_local_filesystem()->create_directory(query_dir, false);
    ASSERT_TRUE(st.ok());

    query_ctx.reset();

    bool exists = false;
    st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(exists);
}

TEST_F(SpillFileTest, DeleteSpillFileThroughManagerAsynchronously) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/mgr_delete",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    SpillFileWriterSPtr writer;
    st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
    ASSERT_TRUE(st.ok());

    auto block = _create_int_block({1, 2, 3});
    st = writer->write_block(_runtime_state.get(), block);
    ASSERT_TRUE(st.ok());

    st = writer->close();
    ASSERT_TRUE(st.ok());

    std::string spill_file_dir;
    bool exists = false;
    for (auto* data_dir : {_data_dir_ptr, _second_data_dir_ptr}) {
        auto candidate = data_dir->get_spill_data_path("test_query/mgr_delete");
        st = io::global_local_filesystem()->exists(candidate, &exists);
        ASSERT_TRUE(st.ok());
        if (exists) {
            spill_file_dir = std::move(candidate);
            break;
        }
    }
    ASSERT_TRUE(exists);

    ExecEnv::GetInstance()->spill_file_mgr()->delete_spill_file(spill_file);
    st = io::global_local_filesystem()->exists(spill_file_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(exists); // Query teardown only queues work; it does no filesystem I/O.
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);

    st = io::global_local_filesystem()->exists(spill_file_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_FALSE(exists);
}

// ═══════════════════════════════════════════════════════════════════════
// SpillFileManager tests
// ═══════════════════════════════════════════════════════════════════════

TEST_F(SpillFileTest, ManagerNextId) {
    auto id1 = ExecEnv::GetInstance()->spill_file_mgr()->next_id();
    auto id2 = ExecEnv::GetInstance()->spill_file_mgr()->next_id();
    auto id3 = ExecEnv::GetInstance()->spill_file_mgr()->next_id();

    ASSERT_EQ(id2, id1 + 1);
    ASSERT_EQ(id3, id2 + 1);
}

TEST_F(SpillFileTest, ManagerAllocatesExternalSpillSessionOnManagedRoot) {
    TUniqueId query_id;
    query_id.hi = 21;
    query_id.lo = 22;
    auto query_id_str = print_id(query_id);
    auto query_ctx = MockQueryContext::create(query_id);

    std::unique_ptr<ExternalSpillSession> spill_session;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_external_spill_session(
            "paimon", query_ctx.get(), &spill_session);

    ASSERT_TRUE(st.ok()) << st.to_string();
    std::vector<std::string> paths;
    st = spill_session->get_paths(&paths);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(paths.size(), 1);
    const std::string first_path = _data_dir_ptr->get_spill_data_path(query_id_str) + "/paimon";
    const std::string second_path =
            _second_data_dir_ptr->get_spill_data_path(query_id_str) + "/paimon";
    ASSERT_TRUE(paths.front() == first_path || paths.front() == second_path);
    bool exists = false;
    for (const auto& path : paths) {
        st = io::global_local_filesystem()->exists(path, &exists);
        ASSERT_TRUE(st.ok());
        ASSERT_FALSE(exists);
    }

    const std::string& selected_path = paths.front();
    const std::string channel = selected_path + "/paimon-io-test/channel";
    ASSERT_TRUE(spill_session->reserve(channel, 1024).ok());
    auto* selected_data_dir = selected_path == first_path ? _data_dir_ptr : _second_data_dir_ptr;
    auto* unselected_data_dir =
            selected_data_dir == _data_dir_ptr ? _second_data_dir_ptr : _data_dir_ptr;
    ASSERT_EQ(selected_data_dir->get_spill_data_bytes(), 1024);
    ASSERT_EQ(unselected_data_dir->get_spill_data_bytes(), 0);
    st = spill_session->reserve(channel, selected_data_dir->get_spill_data_limit());
    ASSERT_FALSE(st.ok());
    ASSERT_EQ(selected_data_dir->get_spill_data_bytes(), 1024);
    spill_session->update_accounting(channel, -256, 0, 0);
    ASSERT_EQ(selected_data_dir->get_spill_data_bytes(), 768);
    _create_residual_file(channel);

    // Query teardown must not remove a directory while an asynchronous external writer can still
    // use its native callback. The regular spill GC handles deferred cleanup after lease release.
    query_ctx.reset();
    auto query_dir = selected_data_dir->get_spill_data_path(query_id_str);
    st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(exists);

    spill_session.reset();
    // Match SpillFile::gc(): logical usage is released with the writer, while QueryContext owns
    // physical deletion and retries.
    ASSERT_EQ(selected_data_dir->get_spill_data_bytes(), 0);
    ASSERT_EQ(unselected_data_dir->get_spill_data_bytes(), 0);

    st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_TRUE(exists);
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);
    st = io::global_local_filesystem()->exists(query_dir, &exists);
    ASSERT_TRUE(st.ok());
    ASSERT_FALSE(exists);
    ASSERT_EQ(selected_data_dir->get_spill_data_bytes(), 0);
}

TEST_F(SpillFileTest, ExternalSpillSessionSkipsFullManagedRoot) {
    TUniqueId query_id;
    query_id.hi = 23;
    query_id.lo = 24;
    auto query_id_str = print_id(query_id);
    auto query_ctx = MockQueryContext::create(query_id);

    const int64_t unavailable_bytes = _data_dir_ptr->get_spill_data_limit() + 1;
    _data_dir_ptr->reserve(unavailable_bytes);
    Defer release_full_root([&]() { _data_dir_ptr->release(unavailable_bytes); });

    std::unique_ptr<ExternalSpillSession> spill_session;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_external_spill_session(
            "paimon", query_ctx.get(), &spill_session);
    ASSERT_TRUE(st.ok()) << st.to_string();

    std::vector<std::string> paths;
    st = spill_session->get_paths(&paths);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(paths.size(), 1);
    ASSERT_EQ(paths.front(), _second_data_dir_ptr->get_spill_data_path(query_id_str) + "/paimon");
}

TEST_F(SpillFileTest, ExternalSpillDirectoryCleanupRetriesAfterLeaseRelease) {
    ExecEnv::GetInstance()->spill_file_mgr()->stop();
    TUniqueId query_id;
    query_id.hi = 33;
    query_id.lo = 34;
    auto query_ctx = MockQueryContext::create(query_id);

    std::unique_ptr<ExternalSpillSession> spill_session;
    ASSERT_TRUE(ExecEnv::GetInstance()
                        ->spill_file_mgr()
                        ->create_external_spill_session("paimon", query_ctx.get(), &spill_session)
                        .ok());
    std::vector<std::string> paths;
    ASSERT_TRUE(spill_session->get_paths(&paths).ok());
    auto* selected_data_dir =
            paths.front().starts_with(_data_dir_ptr->get_spill_data_path(print_id(query_id)))
                    ? _data_dir_ptr
                    : _second_data_dir_ptr;
    ASSERT_TRUE(spill_session->reserve(paths.front() + "/paimon-io/channel", 1024).ok());
    _create_residual_file(paths.front() + "/paimon-io/channel");

    constexpr auto debug_point_name =
            "fault_inject::spill_file_manager::delete_query_spill_directory";
    Defer restore_debug_point([&] { DebugPoints::instance()->remove(debug_point_name); });
    auto debug_point = std::make_shared<DebugPoint>();
    debug_point->execute_limit = 1;
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add(debug_point_name, debug_point);

    query_ctx.reset();
    spill_session.reset();
    ASSERT_EQ(selected_data_dir->get_spill_data_bytes(), 0);

    const auto query_dir = selected_data_dir->get_spill_data_path(print_id(query_id));
    bool exists = false;
    ASSERT_TRUE(io::global_local_filesystem()->exists(query_dir, &exists).ok());
    ASSERT_TRUE(exists);

    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);
    ASSERT_TRUE(io::global_local_filesystem()->exists(query_dir, &exists).ok());
    ASSERT_TRUE(exists);
    ExecEnv::GetInstance()->spill_file_mgr()->gc(10000);
    ASSERT_TRUE(io::global_local_filesystem()->exists(query_dir, &exists).ok());
    ASSERT_FALSE(exists);
}

TEST_F(SpillFileTest, ExternalSpillSessionIsLazyWhenNoRootAvailable) {
    TUniqueId query_id;
    query_id.hi = 25;
    query_id.lo = 26;
    auto query_ctx = MockQueryContext::create(query_id);

    const int64_t first_unavailable_bytes = _data_dir_ptr->get_spill_data_limit() + 1;
    const int64_t second_unavailable_bytes = _second_data_dir_ptr->get_spill_data_limit() + 1;
    _data_dir_ptr->reserve(first_unavailable_bytes);
    _second_data_dir_ptr->reserve(second_unavailable_bytes);
    Defer release_full_roots([&]() {
        _data_dir_ptr->release(first_unavailable_bytes);
        _second_data_dir_ptr->release(second_unavailable_bytes);
    });

    std::unique_ptr<ExternalSpillSession> spill_session;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_external_spill_session(
            "paimon", query_ctx.get(), &spill_session);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_NE(spill_session, nullptr);

    std::vector<std::string> paths;
    st = spill_session->get_paths(&paths);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(paths.empty());
}

TEST_F(SpillFileTest, ManagerCreateMultipleFiles) {
    const int num_files = 5;
    std::vector<SpillFileSPtr> files;

    for (int i = 0; i < num_files; ++i) {
        SpillFileSPtr spill_file;
        auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file(
                fmt::format("test_query/multi_{}", i), spill_file);
        ASSERT_TRUE(st.ok()) << "create file " << i << " failed: " << st.to_string();
        files.push_back(spill_file);
    }

    // Write and close each file
    for (int i = 0; i < num_files; ++i) {
        SpillFileWriterSPtr writer;
        auto st = files[i]->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        auto block = _create_int_block({i * 100});
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok());

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Read each file and verify
    for (int i = 0; i < num_files; ++i) {
        auto reader = files[i]->create_reader(_runtime_state.get(), _profile.get());
        auto st = reader->open();
        ASSERT_TRUE(st.ok());

        Block block;
        bool eos = false;
        st = reader->read(&block, &eos);
        ASSERT_TRUE(st.ok());
        ASSERT_EQ(block.rows(), 1);

        auto col = block.get_by_position(0).column;
        ASSERT_EQ(col->get_int(0), i * 100);

        st = reader->close();
        ASSERT_TRUE(st.ok());
    }
}

// ═══════════════════════════════════════════════════════════════════════
// Profile counter tests
// ═══════════════════════════════════════════════════════════════════════

TEST_F(SpillFileTest, WriteCounters) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/counters",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    SpillFileWriterSPtr writer;
    st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
    ASSERT_TRUE(st.ok());

    auto block = _create_int_block({1, 2, 3, 4, 5});
    st = writer->write_block(_runtime_state.get(), block);
    ASSERT_TRUE(st.ok());

    auto block2 = _create_int_block({10, 20, 30});
    st = writer->write_block(_runtime_state.get(), block2);
    ASSERT_TRUE(st.ok());

    st = writer->close();
    ASSERT_TRUE(st.ok());

    auto* write_rows = _custom_profile->get_counter("SpillWriteRows");
    ASSERT_TRUE(write_rows != nullptr);
    ASSERT_EQ(write_rows->value(), 8);

    auto* write_blocks = _custom_profile->get_counter("SpillWriteBlockCount");
    ASSERT_TRUE(write_blocks != nullptr);
    ASSERT_EQ(write_blocks->value(), 2);

    auto* write_bytes = _custom_profile->get_counter("SpillWriteFileBytes");
    ASSERT_TRUE(write_bytes != nullptr);
    ASSERT_GT(write_bytes->value(), 0);
}

TEST_F(SpillFileTest, ReadCounters) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file(
            "test_query/read_counters", spill_file);
    ASSERT_TRUE(st.ok());

    // Write
    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        auto block = _create_int_block({1, 2, 3, 4, 5});
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok());

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // Read
    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    Block block;
    bool eos = false;
    st = reader->read(&block, &eos);
    ASSERT_TRUE(st.ok());

    st = reader->close();
    ASSERT_TRUE(st.ok());

    auto* read_blocks = _custom_profile->get_counter("SpillReadBlockCount");
    ASSERT_TRUE(read_blocks != nullptr);
    ASSERT_EQ(read_blocks->value(), 1);

    auto* read_rows = _custom_profile->get_counter("SpillReadRows");
    ASSERT_TRUE(read_rows != nullptr);
    ASSERT_EQ(read_rows->value(), 5);

    auto* read_file_size = _custom_profile->get_counter("SpillReadFileBytes");
    ASSERT_TRUE(read_file_size != nullptr);
    ASSERT_GT(read_file_size->value(), 0);
    auto* io_ctx = _runtime_state->get_query_ctx()->resource_ctx()->io_context();
    ASSERT_EQ(io_ctx->spill_read_bytes_from_local_storage(), read_file_size->value());
    ASSERT_EQ(io_ctx->spill_read_bytes_from_remote_storage(), 0);
    ASSERT_EQ(io_ctx->spill_remote_read_requests(), 0);
    ASSERT_EQ(_custom_profile->get_counter(profile::SPILL_REMOTE_READ_REQUESTS)->value(), 0);
}

// Regression test: SpillFileReader used to look up the deserialize timer under a
// misspelled name ("SpillReadDerializeBlockTime"), so get_counter() returned null and
// SCOPED_TIMER silently recorded nothing. The counter stayed at 0 in every profile.
TEST_F(SpillFileTest, ReadDeserializeTimerIsRecorded) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file(
            "test_query/read_deserialize_timer", spill_file);
    ASSERT_TRUE(st.ok());

    {
        SpillFileWriterSPtr writer;
        st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
        ASSERT_TRUE(st.ok());

        auto block = _create_int_block({1, 2, 3, 4, 5});
        st = writer->write_block(_runtime_state.get(), block);
        ASSERT_TRUE(st.ok());

        st = writer->close();
        ASSERT_TRUE(st.ok());
    }

    // The timer is registered by SpillReadCounters::init under the canonical name and
    // must still be untouched before any read happens.
    auto* deserialize_timer =
            _custom_profile->get_counter(profile::SPILL_READ_DESERIALIZE_BLOCK_TIME);
    ASSERT_TRUE(deserialize_timer != nullptr)
            << "counter name drifted from " << profile::SPILL_READ_DESERIALIZE_BLOCK_TIME;
    ASSERT_EQ(deserialize_timer->value(), 0);

    auto reader = spill_file->create_reader(_runtime_state.get(), _profile.get());
    st = reader->open();
    ASSERT_TRUE(st.ok());

    Block block;
    bool eos = false;
    st = reader->read(&block, &eos);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(block.rows(), 5);

    st = reader->close();
    ASSERT_TRUE(st.ok());

    // Deserializing a real block must land on the canonical counter. This is 0 whenever
    // the reader's lookup name does not match what the operator registered.
    ASSERT_GT(deserialize_timer->value(), 0);

    // The misspelled name must not exist: if it reappears, some caller registered it and
    // the two spellings will drift apart again.
    ASSERT_TRUE(_custom_profile->get_counter("SpillReadDerializeBlockTime") == nullptr);
}

// ═══════════════════════════════════════════════════════════════════════
// SpillDataDir tests
// ═══════════════════════════════════════════════════════════════════════

TEST_F(SpillFileTest, DataDirCapacityTracking) {
    SpillFileSPtr spill_file;
    auto st = ExecEnv::GetInstance()->spill_file_mgr()->create_spill_file("test_query/capacity",
                                                                          spill_file);
    ASSERT_TRUE(st.ok());

    auto initial_bytes =
            _data_dir_ptr->get_spill_data_bytes() + _second_data_dir_ptr->get_spill_data_bytes();

    SpillFileWriterSPtr writer;
    st = spill_file->create_writer(_runtime_state.get(), _profile.get(), writer);
    ASSERT_TRUE(st.ok());

    // Write a block to increase usage
    std::vector<int32_t> data(1000);
    std::iota(data.begin(), data.end(), 0);
    auto block = _create_int_block(data);
    st = writer->write_block(_runtime_state.get(), block);
    ASSERT_TRUE(st.ok());

    st = writer->close();
    ASSERT_TRUE(st.ok());

    auto after_write_bytes =
            _data_dir_ptr->get_spill_data_bytes() + _second_data_dir_ptr->get_spill_data_bytes();
    ASSERT_GT(after_write_bytes, initial_bytes);
}

TEST_F(SpillFileTest, QueryTeardownOnlyQueuesCleanup) {
    const TUniqueId query_id = UniqueId::gen_uid().to_thrift();
    auto query = MockQueryContext::create(query_id);
    std::weak_ptr<QueryContext> weak_query = query;
    const auto query_dir = _data_dir_ptr->get_spill_data_path(print_id(query_id));
    _write_and_release_spill_file(query_id, query.get(), _data_dir_ptr, "sort-1");
    _create_residual_file(query_dir + "/residual");
    const auto charged = _data_dir_ptr->get_spill_data_bytes();
    ASSERT_GT(charged, 0);
    query.reset();
    EXPECT_TRUE(weak_query.expired());
    EXPECT_TRUE(std::filesystem::exists(query_dir + "/sort-1"));
    EXPECT_TRUE(std::filesystem::exists(query_dir + "/residual"));
    EXPECT_EQ(_data_dir_ptr->get_spill_data_bytes(), charged);
    auto* manager = ExecEnv::GetInstance()->spill_file_mgr();
    manager->stop();
    EXPECT_TRUE(std::filesystem::exists(query_dir));
    manager->gc(10000);
    EXPECT_FALSE(std::filesystem::exists(query_dir));
    EXPECT_EQ(_data_dir_ptr->get_spill_data_bytes(), 0);
}

TEST(SpillFileManagerTest, ShutdownLeavesPendingLocalDirectoriesForStartupGc) {
    const std::string root = "./ut_dir/spill_shutdown_test";
    Defer cleanup {[&]() {
        WARN_IF_ERROR(io::global_local_filesystem()->delete_directory(root), "clean shutdown test");
    }};
    auto make_manager = [&]() {
        std::unordered_map<std::string, std::unique_ptr<SpillDataDir>> stores;
        stores.emplace(root, std::make_unique<LocalSpillDataDir>(root, 128L * 1024 * 1024));
        return std::make_unique<SpillFileManager>(std::move(stores));
    };
    ASSERT_TRUE(io::global_local_filesystem()->create_directory(root, false).ok());
    auto manager = make_manager();
    ASSERT_TRUE(manager->init().ok());
    manager->stop();
    auto* store = manager->_local_stores.front();
    const auto directory = store->get_spill_data_path("shutdown_query");
    ASSERT_TRUE(create_empty_spill_test_file(directory + "/data").ok());
    manager->delete_query_spill_directory("shutdown_query", store);
    manager->stop();
    EXPECT_TRUE(std::filesystem::exists(directory + "/data"));
    manager.reset();
    EXPECT_TRUE(std::filesystem::exists(directory + "/data"));
    manager = make_manager();
    ASSERT_TRUE(manager->init().ok());
    manager->stop();
    EXPECT_FALSE(std::filesystem::exists(directory));
    const auto gc_root = manager->_local_stores.front()->get_spill_data_gc_path();
    EXPECT_FALSE(std::filesystem::is_empty(gc_root));
    manager->gc(10000);
    // The first pass removes query directories; the next prunes their now-empty GC parent.
    manager->gc(10000);
    EXPECT_TRUE(std::filesystem::is_empty(gc_root));
}

TEST(SpillFileManagerTest, StartupDoesNotReuseRootWhenQuarantineFails) {
    const std::string root = "./ut_dir/spill_startup_rename_failure";
    auto* fs = io::global_local_filesystem().get();
    ASSERT_TRUE(fs->delete_directory(root).ok());
    ASSERT_TRUE(fs->create_directory(root + "/spill", false).ok());
    Defer cleanup {
            [&]() { WARN_IF_ERROR(fs->delete_directory(root), "clean rename failure test"); }};
    // spill_gc is a file, so renaming the active root underneath it must fail with ENOTDIR.
    ASSERT_TRUE(create_empty_spill_test_file(root + "/spill_gc").ok());
    std::unordered_map<std::string, std::unique_ptr<SpillDataDir>> stores;
    stores.emplace(root, std::make_unique<LocalSpillDataDir>(root, 128L * 1024 * 1024));
    auto manager = std::make_unique<SpillFileManager>(std::move(stores));
    auto status = manager->init();
    EXPECT_FALSE(status.ok())
            << "startup must not silently reuse a spill root it could not quarantine";
    EXPECT_TRUE(std::filesystem::exists(root + "/spill"));
}

} // namespace doris::vectorized
