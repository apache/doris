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

#include "exec/rowid_fetcher.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <any>
#include <array>
#include <atomic>
#include <chrono>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "agent/cgroup_cpu_ctl.h"
#include "common/exception.h"
#include "core/column/column_nullable.h"
#include "cpp/sync_point.h"
#include "exec/scan/file_scanner_v2.h"
#include "exec/scan/scanner_scheduler.h"
#include "format_v2/column_mapper.h"
#include "format_v2/table/hive_reader.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "storage/id_manager.h"
#include "storage/rowset_id.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"

namespace doris {

// source_column_key() decides which projected slots collapse onto a single scanned
// column. Two slots that name the same physical column must produce the same key, and
// any two slots that do not must produce different ones -- a false merge drops a column
// the result block still expects, which is the crash this keying was introduced to fix.
class RowIdStorageReaderTest : public testing::Test {
public:
    static std::string key_of(const SlotDescriptor& slot, uint32_t column_idx) {
        return RowIdStorageReader::source_column_key(slot, column_idx);
    }

protected:
    struct SlotSpec {
        std::string col_name = "c";
        int32_t slot_id = 0;
        PrimitiveType type = TYPE_INT;
        int32_t col_unique_id = 1;
        std::vector<std::string> column_paths = {};
        TColumnAccessPaths access_paths = {};
    };

    static SlotDescriptor make_slot(const SlotSpec& spec) {
        TSlotDescriptor tdesc = TSlotDescriptorBuilder()
                                        .type(spec.type)
                                        .nullable(true)
                                        .column_name(spec.col_name)
                                        .column_pos(0)
                                        .build();
        tdesc.__set_id(spec.slot_id);
        tdesc.__set_col_unique_id(spec.col_unique_id);
        tdesc.__set_column_paths(spec.column_paths);
        if (!spec.access_paths.empty()) {
            tdesc.__set_all_access_paths(spec.access_paths);
        }
        return SlotDescriptor(tdesc);
    }

    static TColumnAccessPath data_path(const std::vector<std::string>& path) {
        TColumnAccessPath access_path;
        access_path.type = TAccessPathType::DATA;
        TDataAccessPath data;
        data.__set_path(path);
        access_path.__set_data_access_path(data);
        return access_path;
    }

    static TColumnAccessPath bare_path() {
        TColumnAccessPath access_path;
        access_path.type = TAccessPathType::DATA;
        return access_path;
    }
};

TEST_F(RowIdStorageReaderTest, ExternalFetchPreservesIcebergFileMetadata) {
    TFileRangeDesc range;
    range.__set_path("normalized/data.parquet");
    TIcebergFileDesc iceberg;
    iceberg.__set_original_file_path("s3://bucket/data.parquet");
    iceberg.__set_format_version(3);
    iceberg.__set_first_row_id(128);
    iceberg.__set_last_updated_sequence_number(7);
    TIcebergDeleteFileDesc deletes;
    deletes.__set_path("s3://bucket/deletes.parquet");
    iceberg.__set_delete_files({deletes});
    range.table_format_params.__set_iceberg_params(iceberg);

    const auto fetch_range = RowIdStorageReader::build_external_fetch_range(range);
    const auto& fetch_iceberg = fetch_range.table_format_params.iceberg_params;
    EXPECT_TRUE(fetch_iceberg.__isset.original_file_path);
    EXPECT_EQ(fetch_iceberg.original_file_path, iceberg.original_file_path);
    EXPECT_EQ(fetch_iceberg.format_version, 3);
    EXPECT_EQ(fetch_iceberg.first_row_id, 128);
    EXPECT_EQ(fetch_iceberg.last_updated_sequence_number, 7);
    EXPECT_TRUE(fetch_iceberg.delete_files.empty());
    EXPECT_EQ(range.table_format_params.iceberg_params, iceberg);
}

TEST_F(RowIdStorageReaderTest, ExternalFetchPreservesPrunedMetadataCategories) {
    TFileScanRangeParams source_params;
    source_params.__set_column_name_to_category(
            {{"_file", TColumnCategory::SYNTHESIZED},
             {"_pos", TColumnCategory::SYNTHESIZED},
             {"generated_col", TColumnCategory::GENERATED},
             {"partition_col", TColumnCategory::PARTITION_KEY}});
    // Phase one projects only the sort key; none of these fetch slots survives in required_slots.
    TFileScanSlotInfo sort_slot;
    sort_slot.__set_slot_id(99);
    sort_slot.__set_category(TColumnCategory::REGULAR);
    source_params.__set_required_slots({sort_slot});
    source_params.__set_column_idxs({0});
    std::vector<SlotDescriptor> slots;
    for (const auto* name : {"_file", "_pos", "generated_col", "partition_col", "value"}) {
        slots.emplace_back(
                make_slot({.col_name = name,
                           .slot_id = static_cast<int32_t>(slots.size()),
                           .type = std::string_view(name) == "_file" ? TYPE_STRING : TYPE_BIGINT}));
    }
    const auto params = RowIdStorageReader::build_external_scan_params(
            source_params, TFileRangeDesc {}, slots, {3, 4, 1, 2, 0});
    EXPECT_EQ(params.column_idxs, (std::vector<int32_t> {1, 0}));
    const std::vector<TColumnCategory::type> categories {
            TColumnCategory::SYNTHESIZED, TColumnCategory::SYNTHESIZED, TColumnCategory::GENERATED,
            TColumnCategory::PARTITION_KEY, TColumnCategory::REGULAR};
    std::vector<format::ColumnDefinition> columns;
    for (size_t i = 0; i < slots.size(); ++i) {
        const auto& info = params.required_slots[i];
        EXPECT_TRUE(info.__isset.category);
        EXPECT_EQ(info.category, categories[i]);
        EXPECT_EQ(info.is_file_slot, i == 2 || i == 4);
        EXPECT_EQ(FileScannerV2::TEST_is_partition_slot(info, slots[i].col_name()), i == 3);
        auto column = FileScannerV2::_build_table_column(&slots[i]);
        column.is_synthesized =
                info.__isset.category && info.category == TColumnCategory::SYNTHESIZED;
        columns.emplace_back(std::move(column));
    }
    format::TableColumnMapper mapper({.mode = format::TableColumnMappingMode::BY_NAME,
                                      .enable_iceberg_metadata_virtual_columns = true});
    ASSERT_TRUE(mapper.create_mapping({columns[0], columns[1]}, {}, {}).ok());
    EXPECT_EQ(mapper.mappings()[0].virtual_column_type,
              format::TableVirtualColumnType::ICEBERG_FILE_PATH);
    EXPECT_EQ(mapper.mappings()[1].virtual_column_type,
              format::TableVirtualColumnType::ICEBERG_ROW_POSITION);

    // An authoritative empty map means ordinary physical columns, even for metadata spellings.
    source_params.__set_column_name_to_category({});
    const auto physical_params = RowIdStorageReader::build_external_scan_params(
            source_params, TFileRangeDesc {}, slots, {3, 4, 1, 2, 0});
    for (const auto& info : physical_params.required_slots) {
        EXPECT_EQ(info.category, TColumnCategory::REGULAR);
        EXPECT_TRUE(info.is_file_slot);
    }
}

// Row-id fetch rebuilds the projection after TopN. Hive's positional mapper must consume
// indexes only for physical columns, including when partition columns precede file columns.
TEST_F(RowIdStorageReaderTest, ExternalFetchPartitionSlotsPreserveHivePositionMapping) {
    for (const auto format : {TFileFormatType::FORMAT_ORC, TFileFormatType::FORMAT_PARQUET}) {
        TQueryOptions options;
        options.__set_hive_orc_use_column_names(false);
        options.__set_hive_parquet_use_column_names(false);
        RuntimeState state(options, TQueryGlobals {});
        TFileScanRangeParams source_params;
        source_params.__set_format_type(format);
        source_params.__set_column_idxs({0, 1, 2});
        TFileScanSlotInfo old_slot;
        old_slot.__set_slot_id(99);
        source_params.__set_required_slots({old_slot});
        source_params.__set_slot_name_to_schema_pos({{"old_column", 0}});
        TFileRangeDesc range;
        range.__set_columns_from_path_keys({"partition_col"});

        for (const auto& names : {std::vector<std::string> {"value", "partition_col"},
                                  std::vector<std::string> {"partition_col", "value", "id"},
                                  std::vector<std::string> {"partition_col"},
                                  std::vector<std::string> {"value", "id"}}) {
            SCOPED_TRACE(fmt::format("format={}, columns={}", static_cast<int>(format),
                                     fmt::join(names, ",")));
            std::vector<SlotDescriptor> slots;
            std::vector<uint32_t> indices;
            std::vector<int32_t> file_indices;
            for (const auto& name : names) {
                slots.emplace_back(make_slot(
                        {.col_name = name, .slot_id = static_cast<int32_t>(slots.size())}));
                const uint32_t index = name == "partition_col" ? 3 : name == "value" ? 2 : 0;
                indices.emplace_back(index);
                if (name != "partition_col") {
                    file_indices.emplace_back(index);
                }
            }
            const auto params = RowIdStorageReader::build_external_scan_params(source_params, range,
                                                                               slots, indices);
            ASSERT_EQ(params.required_slots.size(), slots.size());
            EXPECT_EQ(params.column_idxs, file_indices);
            EXPECT_FALSE(params.slot_name_to_schema_pos.contains("old_column"));
            format::ProjectedColumnBuildContext context {
                    .scan_params = &params, .range = &range, .runtime_state = &state};
            format::hive::HiveReader reader;
            for (size_t i = 0; i < slots.size(); ++i) {
                const auto& slot_info = params.required_slots[i];
                const auto& name = names[i];
                const bool is_partition = name == "partition_col";
                EXPECT_TRUE(slot_info.__isset.slot_id);
                EXPECT_EQ(slot_info.slot_id, slots[i].id());
                EXPECT_TRUE(slot_info.__isset.is_file_slot);
                EXPECT_EQ(FileScannerV2::TEST_is_partition_slot(slot_info, name), is_partition);
                format::ColumnDefinition column;
                column.name = name;
                column.type = slots[i].type();
                const auto status = reader.annotate_projected_column(slot_info, &context, &column);
                ASSERT_TRUE(status.ok()) << status;
                if (!is_partition) {
                    EXPECT_EQ(column.get_identifier_position(), indices[i]);
                }
            }
            EXPECT_EQ(context.next_file_column_idx, file_indices.size());
#ifndef NDEBUG
            reader.validate_projected_columns(context);
#endif
        }
    }
}

// A request block reads each of its scan ranges with a separate reader, and its profile reports the
// mean reader-init and block-read time over those ranges. When an RPC fetches two lazily
// materialized tables, the second request block starts with the first block's averages in the
// caller's variables; they must not leak into its own.
TEST_F(RowIdStorageReaderTest, ExternalFetchProfileAveragesInitAndGetBlockTimes) {
    std::vector<RowIdStorageReader::ExternalFetchStatistics> fetch_statistics(3);
    fetch_statistics[0].init_reader_ms = 10;
    fetch_statistics[0].get_block_ms = 100;
    fetch_statistics[1].init_reader_ms = 20;
    fetch_statistics[1].get_block_ms = 200;
    fetch_statistics[2].init_reader_ms = 60;
    fetch_statistics[2].get_block_ms = 600;
    // The averages a previous request block of the same RPC left behind.
    int64_t init_reader_avg_ms = 50;
    int64_t get_block_avg_ms = 500;
    RuntimeProfile profile("ExternalRowIDFetcher");

    RowIdStorageReader::add_external_fetch_avg_time_profile(fetch_statistics, &profile,
                                                            &init_reader_avg_ms, &get_block_avg_ms);

    EXPECT_EQ(init_reader_avg_ms, 30);
    EXPECT_EQ(get_block_avg_ms, 300);
    const auto* init_reader_avg =
            profile.get_info_string(RowIdStorageReader::InitReaderAvgTimeProfile);
    ASSERT_NE(init_reader_avg, nullptr);
    EXPECT_EQ(*init_reader_avg, "30ms");
    const auto* get_block_avg = profile.get_info_string(RowIdStorageReader::GetBlockAvgTimeProfile);
    ASSERT_NE(get_block_avg, nullptr);
    EXPECT_EQ(*get_block_avg, "300ms");
}

TEST_F(RowIdStorageReaderTest, SameSourceColumnSharesKey) {
    // The bug case: one physical column projected twice must dedup onto one scan column.
    const SlotDescriptor first = make_slot({});
    const SlotDescriptor second = make_slot({});
    EXPECT_EQ(key_of(first, 3), key_of(second, 3));
}

TEST_F(RowIdStorageReaderTest, ColumnIndexSeparatesKeys) {
    const SlotDescriptor slot = make_slot({});
    EXPECT_NE(key_of(slot, 3), key_of(slot, 4));
}

TEST_F(RowIdStorageReaderTest, ColumnNameSeparatesKeys) {
    EXPECT_NE(key_of(make_slot({.col_name = "a"}), 0), key_of(make_slot({.col_name = "b"}), 0));
}

TEST_F(RowIdStorageReaderTest, UniqueIdSeparatesKeys) {
    EXPECT_NE(key_of(make_slot({.col_unique_id = 1}), 0),
              key_of(make_slot({.col_unique_id = 2}), 0));
}

TEST_F(RowIdStorageReaderTest, NameAndIndexBoundaryIsNotAmbiguous) {
    // Without length prefixes, "a" + idx 12 and "a1" + idx 2 both flatten to "a12".
    EXPECT_NE(key_of(make_slot({.col_name = "a"}), 12), key_of(make_slot({.col_name = "a1"}), 2));
}

TEST_F(RowIdStorageReaderTest, PathComponentBoundaryIsNotAmbiguous) {
    // The concatenation hazard the length prefix exists for: ["a", "b"] and ["a:b"] are
    // different nested columns but share the naive ':'-joined spelling.
    EXPECT_NE(key_of(make_slot({.column_paths = {"a", "b"}}), 0),
              key_of(make_slot({.column_paths = {"a:b"}}), 0));
}

TEST_F(RowIdStorageReaderTest, EmptyPathIsNotTheSameAsNoPath) {
    EXPECT_NE(key_of(make_slot({.column_paths = {}}), 0),
              key_of(make_slot({.column_paths = {""}}), 0));
}

TEST_F(RowIdStorageReaderTest, PathOrderMatters) {
    EXPECT_NE(key_of(make_slot({.column_paths = {"a", "b"}}), 0),
              key_of(make_slot({.column_paths = {"b", "a"}}), 0));
}

TEST_F(RowIdStorageReaderTest, EqualPathsShareKey) {
    EXPECT_EQ(key_of(make_slot({.column_paths = {"a", "b"}}), 0),
              key_of(make_slot({.column_paths = {"a", "b"}}), 0));
}

TEST_F(RowIdStorageReaderTest, AccessPathSeparatesKeys) {
    EXPECT_NE(key_of(make_slot({.access_paths = {data_path({"a"})}}), 0),
              key_of(make_slot({.access_paths = {data_path({"b"})}}), 0));
}

TEST_F(RowIdStorageReaderTest, AbsentAccessPathIsNotAnEmptyOne) {
    // The presence bit: an unset data_access_path must not collide with one that is set
    // but carries no components.
    EXPECT_NE(key_of(make_slot({.access_paths = {bare_path()}}), 0),
              key_of(make_slot({.access_paths = {data_path({})}}), 0));
}

TEST_F(RowIdStorageReaderTest, AccessPathCountSeparatesKeys) {
    EXPECT_NE(key_of(make_slot({.access_paths = {data_path({"a"})}}), 0),
              key_of(make_slot({.access_paths = {data_path({"a"}), data_path({"b"})}}), 0));
}

// Runs every submitted task on the submitting thread. The point of these cases is which
// status reaches the caller, not the threading, and inline execution keeps them
// deterministic.
class InlineScanScheduler : public ScannerScheduler {
public:
    Status start(int, int, int, int) override { return Status::OK(); }
    void stop() override {}
    Status submit_scan_task(SimplifiedScanTask scan_task) override {
        scan_task.scan_func();
        return Status::OK();
    }
    Status submit_scan_task(SimplifiedScanTask scan_task, const std::string&) override {
        scan_task.scan_func();
        return Status::OK();
    }
    Status submit_resumable_scan(std::shared_ptr<ResumableTask> task, const std::string&,
                                 bool*) override {
        task->admit();
        while (task->run_step()) {
        }
        return Status::OK();
    }
    void reset_thread_num(int, int, int) override {}
    int get_queue_size() override { return 0; }
    int get_active_threads() override { return 0; }
    std::vector<int> thread_debug_info() override { return {}; }
    Status schedule_scan_task(std::shared_ptr<ScannerContext>, std::shared_ptr<ScanTask>,
                              std::unique_lock<std::mutex>&) override {
        return Status::OK();
    }
};

class SubmitExternalScanTasksTest : public RowIdStorageReaderTest {
protected:
    static constexpr int kRangeCount = 3;

    static void run_tasks(ScannerScheduler& scheduler, std::function<Status(size_t)> read_range,
                          std::function<void(Status)> done, int max_workers = kRangeCount) {
        RowIdStorageReader::run_external_scan_tasks(scheduler, max_workers, kRangeCount, "rowid-ut",
                                                    std::move(read_range), std::move(done));
    }

    static Status run_tasks(std::function<Status(size_t)> read_range) {
        InlineScanScheduler scheduler;
        Status result = Status::InternalError("completion did not run");
        run_tasks(scheduler, std::move(read_range),
                  [&](Status status) { result = std::move(status); });
        return result;
    }

    static std::unique_ptr<ScannerScheduler> make_scheduler(bool time_sharing) {
        const std::string name = testing::UnitTest::GetInstance()->current_test_info()->name();
        if (time_sharing) {
            return std::make_unique<TaskExecutorSimplifiedScanScheduler>(name, nullptr);
        }
        return std::make_unique<ThreadPoolSimplifiedScanScheduler>(name, nullptr);
    }

    static void check_requests_on_pool(bool time_sharing, int initial_limit, int final_limit,
                                       int request_count, int queue_size) {
        using namespace std::chrono_literals;
        CountDownLatch started(request_count);
        CountDownLatch reading(request_count);
        CountDownLatch finished(request_count);
        std::vector<std::thread::id> wg_threads(request_count);
        std::vector<std::array<std::atomic<int>, kRangeCount>> reads(request_count);
        std::atomic<int> active_reads {0};

        auto scheduler = make_scheduler(time_sharing);
        ASSERT_TRUE(scheduler->start(initial_limit, initial_limit, queue_size, 1).ok());
        Defer stop([&] { scheduler->stop(); });
        scheduler->reset_thread_num(final_limit, final_limit, 1);
        ASSERT_EQ(scheduler->thread_debug_info().back(), final_limit);

        for (int request = 0; request < request_count; ++request) {
            scheduler->submit_scan_task_with_completion(
                    [&, request] {
                        wg_threads[request] = std::this_thread::get_id();
                        started.count_down();
                        // All remote workers are occupied by coordinators before any can
                        // submit a file read.
                        if (!started.wait_for(5s)) {
                            return Status::InternalError("requests did not fill the scan pool");
                        }
                        run_tasks(
                                *scheduler,
                                [&, request](size_t idx) {
                                    EXPECT_NE(std::find(wg_threads.begin(), wg_threads.end(),
                                                        std::this_thread::get_id()),
                                              wg_threads.end());
                                    EXPECT_LT(active_reads.fetch_add(1), final_limit);
                                    ++reads[request][idx];
                                    if (idx == 0) {
                                        reading.count_down();
                                        EXPECT_TRUE(reading.wait_for(5s));
                                    }
                                    --active_reads;
                                    return Status::OK();
                                },
                                [&](Status status) {
                                    EXPECT_TRUE(status.ok()) << status;
                                    finished.count_down();
                                },
                                request_count > 1 ? 1 : kRangeCount);
                        return Status::OK();
                    },
                    [&](Status status) {
                        if (!status.ok()) {
                            ADD_FAILURE() << status;
                            finished.count_down();
                        }
                    },
                    "rowid-coordinator");
        }

        ASSERT_TRUE(finished.wait_for(5s));
        EXPECT_EQ(0, scheduler->get_queue_size());
        for (const auto& request_reads : reads) {
            for (const auto& read_count : request_reads) {
                EXPECT_EQ(1, read_count.load());
            }
        }
    }

    static void check_requests_bounded(int initial_limit, int final_limit, int request_count,
                                       int queue_size = 16) {
        GTEST_FLAG_SET(death_test_style, "threadsafe");
        ASSERT_EXIT(
                {
                    // If a coordinator ever waits for the occupied pool again, joining
                    // its workers cannot hang the parent test process.
                    alarm(25);
                    check_requests_on_pool(false, initial_limit, final_limit, request_count,
                                           queue_size);
                    check_requests_on_pool(true, initial_limit, final_limit, request_count,
                                           queue_size);
                    _exit(HasFailure() ? 1 : 0);
                },
                testing::ExitedWithCode(0), "");
    }

    static void check_running_resize(bool time_sharing, int running) {
        using namespace std::chrono_literals;
        CountDownLatch reading(running);
        CountDownLatch release_first(1);
        CountDownLatch release_remaining(1);
        CountDownLatch next_read(1);
        CountDownLatch finished(1);
        auto scheduler = make_scheduler(time_sharing);
        ASSERT_TRUE(scheduler->start(running + (running > 2), running, 1, 1).ok());
        Defer stop([&] {
            release_first.count_down();
            release_remaining.count_down();
            scheduler->stop();
        });
        RowIdStorageReader::run_external_scan_tasks(
                *scheduler, running, running + 1, "rowid-resize",
                [&](size_t idx) {
                    if (idx < static_cast<size_t>(running)) {
                        reading.count_down();
                        auto& release = idx == 0 ? release_first : release_remaining;
                        EXPECT_TRUE(release.wait_for(5s));
                    } else {
                        next_read.count_down();
                    }
                    return Status::OK();
                },
                [&](Status status) {
                    EXPECT_TRUE(status.ok()) << status;
                    finished.count_down();
                });

        ASSERT_TRUE(reading.wait_for(5s));
        const int new_limit = running - 1;
        scheduler->reset_thread_num(new_limit, new_limit, 1);
        release_first.count_down();
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        while ((scheduler->thread_debug_info().front() != new_limit ||
                scheduler->get_active_threads() != new_limit) &&
               next_read.count() != 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(1ms);
        }
        EXPECT_EQ(new_limit, scheduler->thread_debug_info().front());
        EXPECT_EQ(new_limit, scheduler->get_active_threads());
        EXPECT_EQ(1, next_read.count());
        release_remaining.count_down();
        ASSERT_TRUE(finished.wait_for(5s));
        EXPECT_EQ(0, next_read.count());
    }
};

TEST_F(SubmitExternalScanTasksTest, FixedSingleRemoteWorker) {
    check_requests_bounded(1, 1, 1, 1);
}

TEST_F(SubmitExternalScanTasksTest, RemotePoolShrunkToOneWorker) {
    check_requests_bounded(2, 1, 1);
}

TEST_F(SubmitExternalScanTasksTest, RunningReadsYieldToShrink) {
    for (bool time_sharing : {false, true}) {
        for (int running : {2, 3}) {
            SCOPED_TRACE(fmt::format("time_sharing={}, running={}", time_sharing, running));
            ASSERT_NO_FATAL_FAILURE(check_running_resize(time_sharing, running));
        }
    }
}

TEST_F(SubmitExternalScanTasksTest, ConcurrentRequestsFillRemotePool) {
    check_requests_bounded(2, 2, 2);
}

TEST_F(SubmitExternalScanTasksTest, SingleSlotDrainsAllAcceptedRanges) {
    using namespace std::chrono_literals;
    for (bool time_sharing : {false, true}) {
        SCOPED_TRACE(time_sharing);
        CountDownLatch occupied(1);
        CountDownLatch release(1);
        CountDownLatch finished(1);
        std::atomic<int> reads {0};
        auto scheduler = make_scheduler(time_sharing);
        ASSERT_TRUE(scheduler->start(1, 1, 1, 1).ok());
        Defer stop([&] {
            release.count_down();
            scheduler->stop();
        });

        scheduler->submit_scan_task_with_completion(
                [&] {
                    occupied.count_down();
                    EXPECT_TRUE(release.wait_for(5s));
                    return Status::OK();
                },
                [](Status status) { EXPECT_TRUE(status.ok()) << status; }, "rowid-blocker");
        ASSERT_TRUE(occupied.wait_for(5s));
        run_tasks(
                *scheduler,
                [&](size_t) {
                    ++reads;
                    return Status::OK();
                },
                [&](Status status) {
                    EXPECT_TRUE(status.ok()) << status;
                    finished.count_down();
                });
        EXPECT_EQ(1, scheduler->get_queue_size());
        int rejected = 0;
        run_tasks(
                *scheduler,
                [](size_t) {
                    ADD_FAILURE() << "A request submitted to a full pool must not run";
                    return Status::OK();
                },
                [&](Status status) {
                    EXPECT_NE(status.to_string().find("is at capacity"), std::string::npos);
                    ++rejected;
                });
        EXPECT_EQ(1, rejected);
        EXPECT_EQ(1, finished.count());
        release.count_down();
        ASSERT_TRUE(finished.wait_for(5s));
        EXPECT_EQ(kRangeCount, reads.load());
        EXPECT_EQ(0, scheduler->get_queue_size());
        if (time_sharing) {
            auto& adapter = static_cast<TaskExecutorSimplifiedScanScheduler&>(*scheduler);
            auto executor =
                    std::static_pointer_cast<TimeSharingTaskExecutor>(adapter.task_executor());
            EXPECT_EQ(0, executor->waiting_splits_size());
            EXPECT_EQ(0, executor->total_splits_size());
            EXPECT_EQ(0, executor->tasks_size());
        }
    }
}

TEST_F(SubmitExternalScanTasksTest, ShutdownCompletesQueuedRead) {
    using namespace std::chrono_literals;
    for (bool time_sharing : {false, true}) {
        SCOPED_TRACE(time_sharing);
        CountDownLatch occupied(1);
        CountDownLatch release(1);
        CountDownLatch finished(1);
        auto scheduler = make_scheduler(time_sharing);
        ASSERT_TRUE(scheduler->start(1, 1, 4, 1).ok());
        Defer stop([&] {
            release.count_down();
            scheduler->stop();
        });
        scheduler->submit_scan_task_with_completion(
                [&] {
                    occupied.count_down();
                    EXPECT_TRUE(release.wait_for(5s));
                    return Status::OK();
                },
                [](Status status) { EXPECT_TRUE(status.ok()) << status; }, "rowid-blocker");
        ASSERT_TRUE(occupied.wait_for(5s));
        run_tasks(
                *scheduler,
                [](size_t) {
                    ADD_FAILURE() << "A dropped range must not run";
                    return Status::OK();
                },
                [&](Status status) {
                    EXPECT_FALSE(status.ok());
                    EXPECT_NE(status.to_string().find("Scan task was discarded"), std::string::npos)
                            << status;
                    finished.count_down();
                });
        std::thread stopper([&] { scheduler->stop(); });
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        while (scheduler->get_queue_size() != 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(1ms);
        }
        EXPECT_EQ(0, scheduler->get_queue_size());
        release.count_down();
        stopper.join();
        EXPECT_TRUE(finished.wait_for(5s));
    }
}

TEST_F(SubmitExternalScanTasksTest, CompletedBlockLeavesRoomForOrdinaryScan) {
    using namespace std::chrono_literals;
    CountDownLatch finished(2);
    auto scheduler = make_scheduler(false);
    ASSERT_TRUE(scheduler->start(1, 1, 2, 1).ok());
    Defer stop([&] { scheduler->stop(); });
    auto read = [](size_t) { return Status::OK(); };
    run_tasks(
            *scheduler, read,
            [&](Status status) {
                EXPECT_TRUE(status.ok()) << status;
                EXPECT_EQ(0, scheduler->get_queue_size());
                scheduler->submit_scan_task_with_completion([] { return Status::OK(); },
                                                            [&](Status scan_status) {
                                                                EXPECT_TRUE(scan_status.ok())
                                                                        << scan_status;
                                                                finished.count_down();
                                                            },
                                                            "ordinary-file-scan");
                run_tasks(
                        *scheduler, read,
                        [&](Status next_status) {
                            EXPECT_TRUE(next_status.ok()) << next_status;
                            finished.count_down();
                        },
                        1);
            },
            1);
    EXPECT_TRUE(finished.wait_for(5s));
}

TEST_F(SubmitExternalScanTasksTest, AsynchronousReadErrorReachesCompletion) {
    using namespace std::chrono_literals;
    CountDownLatch finished(1);
    auto scheduler = make_scheduler(false);
    ASSERT_TRUE(scheduler->start(1, 1, 4, 1).ok());
    Defer stop([&] { scheduler->stop(); });
    run_tasks(
            *scheduler,
            [](size_t idx) {
                return idx == kRangeCount - 1 ? Status::InternalError("final range failed")
                                              : Status::OK();
            },
            [&](Status status) {
                EXPECT_FALSE(status.ok());
                EXPECT_NE(status.to_string().find("final range failed"), std::string::npos);
                finished.count_down();
            });
    EXPECT_TRUE(finished.wait_for(5s));
}

TEST_F(SubmitExternalScanTasksTest, AllTasksSucceedingReturnsOk) {
    size_t ran = 0;
    EXPECT_TRUE(run_tasks([&](size_t) -> Status {
                    ++ran;
                    return Status::OK();
                }).ok());
    EXPECT_EQ(ran, kRangeCount);
}

TEST_F(SubmitExternalScanTasksTest, ReturnedErrorReachesTheCaller) {
    const Status result = run_tasks([](size_t idx) -> Status {
        return idx == kRangeCount - 1 ? Status::InternalError("scanner returned an error")
                                      : Status::OK();
    });
    EXPECT_FALSE(result.ok());
    EXPECT_NE(result.to_string().find("scanner returned an error"), std::string::npos);
}

TEST_F(SubmitExternalScanTasksTest, ThrownExceptionReachesTheCaller) {
    // The last task is the interesting one: it is the completion that releases the
    // waiter, so a status lost here is a status the caller never sees.
    const Status result = run_tasks([](size_t idx) -> Status {
        if (idx == kRangeCount - 1) {
            throw Exception(ErrorCode::INTERNAL_ERROR, "scanner threw");
        }
        return Status::OK();
    });
    EXPECT_FALSE(result.ok());
    EXPECT_NE(result.to_string().find("scanner threw"), std::string::npos);
}

// multiget_data_v2 runs read_by_rowids() on the remote scan scheduler, which by default is a
TEST_F(SubmitExternalScanTasksTest, WorkerStartupFailureCompletesAcceptedTasks) {
    using namespace std::chrono_literals;
    for (bool time_sharing : {false, true}) {
        for (bool both_fail : {false, true}) {
            SCOPED_TRACE(fmt::format("time_sharing={}, both_fail={}", time_sharing, both_fail));
            std::array<CountDownLatch, 2> starting {CountDownLatch(1), CountDownLatch(1)};
            std::array<CountDownLatch, 2> release {CountDownLatch(1), CountDownLatch(1)};
            CountDownLatch first_submit_returned(1);
            CountDownLatch finished(2);
            CountDownLatch recovered(1);
            std::array<std::atomic<int>, 2> completions {};
            std::atomic<int> attempts {0};
            auto scheduler = make_scheduler(time_sharing);
            ASSERT_TRUE(scheduler->start(2, 0, 2, 1).ok());
            Defer stop([&] { scheduler->stop(); });

            auto* sync = SyncPoint::get_instance();
            const bool was_enabled = sync->get_enable();
            Defer restore([&] {
                if (!was_enabled) {
                    sync->disable_processing();
                }
            });
            SyncPoint::CallbackGuard callback;
            sync->set_call_back(
                    time_sharing ? "TimeSharingTaskExecutor::_create_thread"
                                 : "ThreadPool::create_thread",
                    [&](std::vector<std::any>&& args) {
                        const auto i = attempts.fetch_add(1);
                        if (i < 2) {
                            starting[i].count_down();
                            EXPECT_TRUE(release[i].wait_for(5s));
                            if (i == 0 || both_fail) {
                                *try_any_cast_ret<Status>(args) = {
                                        Status::RuntimeError("injected worker startup failure"),
                                        true};
                            }
                        }
                    },
                    &callback);
            sync->enable_processing();

            auto submit = [&](int i) {
                run_tasks(
                        *scheduler,
                        [both_fail](size_t) {
                            EXPECT_FALSE(both_fail) << "stranded task must not run";
                            return Status::OK();
                        },
                        [&, i](Status status) {
                            EXPECT_EQ(0, completions[i].fetch_add(1));
                            if (both_fail) {
                                EXPECT_NE(
                                        status.to_string().find("injected worker startup failure"),
                                        std::string::npos);
                            } else {
                                EXPECT_TRUE(status.ok()) << status;
                            }
                            finished.count_down();
                        },
                        1);
                if (i == 0) {
                    first_submit_returned.count_down();
                }
            };

            std::jthread first;
            std::jthread second;
            Defer unblock([&] {
                release[0].count_down();
                release[1].count_down();
            });
            first = std::jthread(submit, 0);
            ASSERT_TRUE(starting[0].wait_for(5s));
            second = std::jthread(submit, 1);
            ASSERT_TRUE(starting[1].wait_for(5s));
            release[0].count_down();
            ASSERT_TRUE(first_submit_returned.wait_for(5s));
            EXPECT_EQ(2, finished.count());
            release[1].count_down();
            ASSERT_TRUE(finished.wait_for(5s));
            EXPECT_EQ(0, scheduler->get_queue_size());

            run_tasks(
                    *scheduler, [](size_t) { return Status::OK(); },
                    [&](Status status) {
                        EXPECT_TRUE(status.ok()) << status;
                        recovered.count_down();
                    },
                    1);
            ASSERT_TRUE(recovered.wait_for(5s));
            scheduler->stop();
            EXPECT_EQ(1, completions[0].load());
            EXPECT_EQ(1, completions[1].load());
        }
    }
}

class ExternalRowIdFetchRpcTest : public SubmitExternalScanTasksTest {
protected:
    void SetUp() override {
        _saved_id_manager = ExecEnv::GetInstance()->get_id_manager();
        ExecEnv::GetInstance()->set_id_manager(&_id_manager);
        TUniqueId id = UniqueId::gen_uid().to_thrift();
        _request.mutable_query_id()->set_hi(id.hi);
        _request.mutable_query_id()->set_lo(id.lo);
        _id_file_map = _id_manager.add_id_file_map(_request.query_id(), 1024);
        _id_file_map->_file_scan_range_params_map.try_emplace(1);
    }

    void TearDown() override { ExecEnv::GetInstance()->set_id_manager(_saved_id_manager); }

    void add_block(const std::shared_ptr<FileMapping>& file) {
        auto* block = _request.add_request_block_descs();
        make_slot({}).to_protobuf(block->add_slots());
        block->add_column_idxs(0);
        block->add_file_id(_id_file_map->get_file_mapping_id(file));
        block->add_row_id(0);
    }

    void add_external_block(const std::string& path) {
        TFileRangeDesc range;
        range.__set_path(path);
        range.__set_format_type(TFileFormatType::FORMAT_PARQUET);
        range.__set_start_offset(0);
        add_block(std::make_shared<FileMapping>(1, range, false));
    }

    static void supply_row(std::vector<std::any>& args, int32_t value) {
        auto* block = std::any_cast<Block*>(args[0]);
        auto column = block->mutate_column_scoped(0);
        column.mutable_column()->insert_data(reinterpret_cast<const char*>(&value), sizeof(value));
        *try_any_cast_ret<Status>(args) = {Status::OK(), true};
    }

    IdManager _id_manager;
    IdManager* _saved_id_manager = nullptr;
    PMultiGetRequestV2 _request;
    std::shared_ptr<IdFileMap> _id_file_map;
};

TEST_F(ExternalRowIdFetchRpcTest, FailureFreesTrackedColumnsBeforeReply) {
    using namespace std::chrono_literals;
    add_external_block("rowid-error.parquet");
    auto* sync = SyncPoint::get_instance();
    const bool was_enabled = sync->get_enable();
    Defer restore([&] {
        if (!was_enabled) {
            sync->disable_processing();
        }
    });
    bool fail = true;
    SyncPoint::CallbackGuard callback;
    sync->set_call_back(
            "RowIdStorageReader::external_read",
            [&](std::vector<std::any>&& args) {
                supply_row(args, 12);
                if (fail) {
                    *try_any_cast_ret<Status>(args) = {
                            Status::IOError("injected row-ID read error"), true};
                }
            },
            &callback);
    sync->enable_processing();
    auto tracker = ExecEnv::GetInstance()->rowid_storage_reader_tracker();
    for (bool time_sharing : {false, true}) {
        auto scheduler = make_scheduler(time_sharing);
        ASSERT_TRUE(scheduler->start(1, 1, 1, 1).ok());
        // The callback runs on the last scan worker. Join it before inspecting the
        // tracker delta or running the second request with the hook set to success.
        Defer stop([&] { scheduler->stop(); });
        const auto baseline = tracker->consumption();
        for (bool inject : {true, false}) {
            fail = inject;
            CountDownLatch done(1);
            PMultiGetResponseV2 response;
            Defer protect_rpc([&] {
                if (done.count() != 0) {
                    scheduler->stop();
                }
            });
            RowIdStorageReader::read_by_rowids_for_rpc(_request, &response, *scheduler,
                                                       [&] { done.count_down(); });
            ASSERT_TRUE(done.wait_for(5s));
            const auto status = Status::create(response.status());
            if (inject) {
                EXPECT_NE(status.to_string().find("injected row-ID read error"), std::string::npos);
                EXPECT_EQ(baseline, tracker->consumption());
            } else {
                EXPECT_TRUE(status.ok()) << status;
            }
        }
    }
}

TEST_F(ExternalRowIdFetchRpcTest, ContinuesMixedBlocksWhenQueueIsFull) {
    using namespace std::chrono_literals;
    add_external_block("rowid-first.parquet");
    _request.add_request_block_descs();
    add_block(std::make_shared<FileMapping>(/*tablet_id=*/1, RowsetId(), /*segment_id=*/0));
    add_external_block("rowid-last.parquet");

    auto* sync = SyncPoint::get_instance();
    const bool was_enabled = sync->get_enable();
    Defer restore([&] {
        if (!was_enabled) {
            sync->disable_processing();
        }
    });
    sync->enable_processing();
    SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->rowid_storage_reader_tracker());

    for (bool time_sharing : {false, true}) {
        SCOPED_TRACE(time_sharing);
        CountDownLatch first_range(1);
        CountDownLatch release(1);
        CountDownLatch ordinary_scan(1);
        CountDownLatch done(1);
        int ranges = 0; // The single WG worker owns this counter until the RPC completes.
        PMultiGetResponseV2 response;
        SyncPoint::CallbackGuard external_read;
        SyncPoint::CallbackGuard native_read;
        sync->set_call_back(
                "RowIdStorageReader::external_read",
                [&](std::vector<std::any>&& args) {
                    if (++ranges == 1) {
                        first_range.count_down();
                        EXPECT_TRUE(release.wait_for(5s));
                    }
                    supply_row(args, ranges);
                },
                &external_read);
        sync->set_call_back(
                "RowIdStorageReader::native_read",
                [](std::vector<std::any>&& args) { supply_row(args, 9); }, &native_read);

        auto scheduler = make_scheduler(time_sharing);
        ASSERT_TRUE(scheduler->start(1, 1, 1, 1).ok());
        Defer stop([&] {
            release.count_down();
            scheduler->stop();
        });
        RowIdStorageReader::read_by_rowids_for_rpc(_request, &response, *scheduler,
                                                   [&] { done.count_down(); });
        ASSERT_TRUE(first_range.wait_for(5s));
        scheduler->submit_scan_task_with_completion([] { return Status::OK(); },
                                                    [&](Status status) {
                                                        EXPECT_TRUE(status.ok()) << status;
                                                        ordinary_scan.count_down();
                                                    },
                                                    "ordinary-file-scan");
        EXPECT_EQ(1, scheduler->get_queue_size());
        release.count_down();
        ASSERT_TRUE(done.wait_for(5s));
        ASSERT_TRUE(ordinary_scan.wait_for(5s));
        auto status = Status::create(response.status());
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(4, response.blocks_size());
        EXPECT_EQ(2, ranges);
        std::vector<int64_t> values;
        for (const auto& pblock : response.blocks()) {
            Block block;
            size_t uncompressed_size = 0;
            int64_t decompress_time = 0;
            ASSERT_TRUE(
                    block.deserialize(pblock.block(), &uncompressed_size, &decompress_time).ok());
            if (block.rows() != 0) {
                ASSERT_EQ(1, block.rows());
                const auto* column =
                        check_and_get_column<ColumnNullable>(block.get_by_position(0).column.get());
                ASSERT_NE(nullptr, column);
                ASSERT_FALSE(column->is_null_at(0));
                values.push_back(column->get_nested_column().get_int(0));
            }
        }
        EXPECT_EQ((std::vector<int64_t> {1, 9, 2}), values);
    }
}

// ThreadPool whose worker has no exception boundary. A request whose file mapping exists but
// whose slot carries a PTypeNode this BE cannot decode makes SlotDescriptor's constructor throw;
// the RPC helper must turn that into an error status on the response instead of letting the
// exception leave the worker and terminate the process.
TEST_F(RowIdStorageReaderTest, RpcHelperReportsThrownExceptionOnThreadPoolPath) {
    IdManager id_manager;
    ExecEnv* env = ExecEnv::GetInstance();
    IdManager* saved_id_manager = env->get_id_manager();
    env->set_id_manager(&id_manager);
    Defer restore_id_manager {[&] { env->set_id_manager(saved_id_manager); }};

    PMultiGetRequestV2 request;
    request.mutable_query_id()->set_hi(68610);
    request.mutable_query_id()->set_lo(1);
    request.set_wg_id(1);
    auto id_file_map = id_manager.add_id_file_map(request.query_id(), 1024);
    const uint32_t file_id = id_file_map->get_file_mapping_id(
            std::make_shared<FileMapping>(/*tablet_id=*/1, RowsetId(), /*segment_id=*/0));

    PRequestBlockDesc* block_desc = request.add_request_block_descs();
    block_desc->add_file_id(file_id);
    block_desc->add_row_id(0);
    PSlotDescriptor* slot = block_desc->add_slots();
    slot->set_id(0);
    slot->set_parent(0);
    slot->set_column_pos(0);
    slot->set_byte_offset(0);
    slot->set_null_indicator_byte(0);
    slot->set_null_indicator_bit(-1);
    slot->set_col_name("c");
    slot->set_slot_idx(0);
    // A type node kind unknown to this BE, as a newer FE could send.
    slot->mutable_slot_type()->add_types()->set_type(99);

    // The worker captures the response and the latch by reference. Declare them before the
    // scheduler so every exit, including a failed wait below, joins the worker in stop_scheduler
    // before either captured object is destroyed.
    PMultiGetResponseV2 response;
    CountDownLatch finished(1);
    std::shared_ptr<CgroupCpuCtl> cgroup_cpu_ctl = std::make_shared<CgroupV2CpuCtl>(1);
    ThreadPoolSimplifiedScanScheduler scheduler("rowid_rpc_test", cgroup_cpu_ctl);
    ASSERT_TRUE(scheduler.start(1, 1, 4, 1).ok());
    Defer stop_scheduler {[&] { scheduler.stop(); }};

    RowIdStorageReader::read_by_rowids_for_rpc(request, &response, scheduler,
                                               [&] { finished.count_down(); });
    ASSERT_TRUE(finished.wait_for(std::chrono::seconds(30)));

    EXPECT_NE(response.status().status_code(), 0);
    ASSERT_EQ(response.status().error_msgs_size(), 1);
    EXPECT_NE(response.status().error_msgs(0).find("invalid TTypeNodeType"), std::string::npos);
}

// Phase-two row fetch decodes a PRequestBlockDesc built by another BE. Each case below is a request
// that a newer sender (an unknown ROW_VERSION) or a malformed one could send; it must fail before
// any per-row lookup instead of being read as a FILE_LOCAL_ROW_ID request.
class RowIdFetchRequestValidationTest : public RowIdStorageReaderTest {
protected:
    void SetUp() override {
        _saved_id_manager = ExecEnv::GetInstance()->get_id_manager();
        ExecEnv::GetInstance()->set_id_manager(&_id_manager);
        _request.mutable_query_id()->set_hi(37);
        _request.mutable_query_id()->set_lo(1);
        _id_file_map = _id_manager.add_id_file_map(_request.query_id(), 1024);
        _internal_file_id = _id_file_map->get_file_mapping_id(
                std::make_shared<FileMapping>(/*tablet_id=*/1, RowsetId(), /*segment_id=*/0));
        _block_desc = _request.add_request_block_descs();
        make_slot({}).to_protobuf(_block_desc->add_slots());
    }

    void TearDown() override { ExecEnv::GetInstance()->set_id_manager(_saved_id_manager); }

    Status fetch() const {
        PMultiGetResponseV2 response;
        InlineScanScheduler scheduler;
        bool completed = false;
        RowIdStorageReader::read_by_rowids_for_rpc(_request, &response, scheduler,
                                                   [&] { completed = true; });
        EXPECT_TRUE(completed);
        return Status::create(response.status());
    }

    IdManager _id_manager;
    IdManager* _saved_id_manager = nullptr;
    PMultiGetRequestV2 _request;
    std::shared_ptr<IdFileMap> _id_file_map;
    PRequestBlockDesc* _block_desc = nullptr;
    uint32_t _internal_file_id = 0;
};

TEST_F(RowIdFetchRequestValidationTest, RejectsMismatchedFileIdAndRowIdCounts) {
    _block_desc->add_file_id(_internal_file_id);
    _block_desc->add_row_id(0);
    _block_desc->add_row_id(1);

    const Status st = fetch();
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.to_string().find("file_ids=1, row_ids=2"), std::string::npos) << st;
}

TEST_F(RowIdFetchRequestValidationTest, RejectsUnknownRowLocationVersion) {
    _block_desc->add_file_id(_internal_file_id);
    _block_desc->add_row_id(0);
    _block_desc->set_row_location_version(99);

    const Status st = fetch();
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.to_string().find("unsupported row location version in fetch: 99"),
              std::string::npos)
            << st;
}

TEST_F(RowIdFetchRequestValidationTest, RejectsLanceRowIdForInternalMapping) {
    _block_desc->add_file_id(_internal_file_id);
    _block_desc->add_row_id(0);
    _block_desc->set_row_location_version(static_cast<uint32_t>(ROW_VERSION::LANCE_DATASET_ROW_ID));

    const Status st = fetch();
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.to_string().find("Lance dataset row IDs require an external file mapping"),
              std::string::npos)
            << st;
}

TEST_F(RowIdFetchRequestValidationTest, RejectsInternalRowIdBeyondUint32) {
    // 2^32 is representable on the uint64 wire but is not a segment ordinal. Truncating it would
    // fetch row 0 of the segment.
    constexpr uint64_t row_id = static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) + 1;
    _block_desc->add_file_id(_internal_file_id);
    _block_desc->add_row_id(row_id);

    const Status st = fetch();
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.to_string().find("internal row id exceeds uint32 range: 4294967296"),
              std::string::npos)
            << st;
}

} // namespace doris
