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

#include <google/protobuf/stubs/callback.h>
#include <gtest/gtest.h>

#include <chrono>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "agent/cgroup_cpu_ctl.h"
#include "cloud/config.h"
#include "common/config.h"
#include "common/exception.h"
#include "exec/scan/file_scanner_v2.h"
#include "exec/scan/scanner_scheduler.h"
#include "format_v2/column_mapper.h"
#include "format_v2/table/hive_reader.h"
#include "gen_cpp/internal_service.pb.h"
#include "load/channel/load_stream_mgr.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_group/workload_group_manager.h"
#include "service/internal_service.h"
#include "storage/data_dir.h"
#include "storage/id_manager.h"
#include "storage/options.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset_id.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_loader.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "testutil/creators.h"
#include "testutil/test_config.h"
#include "util/uid_util.h"
#include "util/async_io.h"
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
    void reset_thread_num(int, int, int) override {}
    int get_queue_size() override { return 0; }
    int get_active_threads() override { return 0; }
    std::vector<int> thread_debug_info() override { return {}; }
    Status schedule_scan_task(std::shared_ptr<ScannerContext>, std::shared_ptr<ScanTask>,
                              std::unique_lock<std::mutex>&) override {
        return Status::OK();
    }
};

// submit_external_scan_tasks() signals completion from a Defer, so a worker that leaves
// without publishing its status would still wake the waiter and the caller would report
// success over a partially filled result block.
class SubmitExternalScanTasksTest : public RowIdStorageReaderTest {
protected:
    static constexpr size_t kTaskCount = 3;

    static Status run_tasks(const std::function<Status(size_t)>& run_task) {
        InlineScanScheduler scheduler;
        std::counting_semaphore<> semaphore {kTaskCount};
        return RowIdStorageReader::submit_external_scan_tasks(
                &scheduler, semaphore, kTaskCount,
                [](size_t idx) { return fmt::format("task-{}", idx); }, run_task);
    }
};

TEST_F(SubmitExternalScanTasksTest, AllTasksSucceedingReturnsOk) {
    size_t ran = 0;
    EXPECT_TRUE(run_tasks([&](size_t) -> Status {
                    ++ran;
                    return Status::OK();
                }).ok());
    EXPECT_EQ(ran, kTaskCount);
}

TEST_F(SubmitExternalScanTasksTest, ReturnedErrorReachesTheCaller) {
    const Status result = run_tasks([](size_t idx) -> Status {
        return idx == kTaskCount - 1 ? Status::InternalError("scanner returned an error")
                                     : Status::OK();
    });
    EXPECT_FALSE(result.ok());
    EXPECT_NE(result.to_string().find("scanner returned an error"), std::string::npos);
}

TEST_F(SubmitExternalScanTasksTest, ThrownExceptionReachesTheCaller) {
    // The last task is the interesting one: it is the completion that releases the
    // waiter, so a status lost here is a status the caller never sees.
    const Status result = run_tasks([](size_t idx) -> Status {
        if (idx == kTaskCount - 1) {
            throw Exception(ErrorCode::INTERNAL_ERROR, "scanner threw");
        }
        return Status::OK();
    });
    EXPECT_FALSE(result.ok());
    EXPECT_NE(result.to_string().find("scanner threw"), std::string::npos);
}

// multiget_data_v2 runs read_by_rowids() on the remote scan scheduler, which by default is a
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

    ASSERT_TRUE(scheduler
                        .submit_scan_task(SimplifiedScanTask(
                                                  [&]() {
                                                      RowIdStorageReader::read_by_rowids_for_rpc(
                                                              request, &response);
                                                      finished.count_down();
                                                      return true;
                                                  },
                                                  nullptr, nullptr),
                                          "rowid_rpc_test_task")
                        .ok());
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
        return RowIdStorageReader::read_by_rowids(_request, &response);
    }

    IdManager _id_manager;
    IdManager* _saved_id_manager = nullptr;
    PMultiGetRequestV2 _request;
    std::shared_ptr<IdFileMap> _id_file_map;
    PRequestBlockDesc* _block_desc = nullptr;
    uint32_t _internal_file_id = 0;
};

class RowIdFetchSchedulingTest : public RowIdFetchRequestValidationTest {
protected:
    uint32_t pin_rowset(int64_t tablet_id, bool local) {
        auto meta = std::make_shared<RowsetMeta>();
        meta->set_tablet_id(tablet_id);
        if (!local) {
            meta->set_resource_id("remote");
        }
        _id_file_map->add_temp_rowset(std::make_shared<BetaRowset>(nullptr, meta, ""));
        return _id_file_map->get_file_mapping_id(
                std::make_shared<FileMapping>(tablet_id, meta->rowset_id(), 0));
    }

    static void add_row(PRequestBlockDesc* block, uint32_t file_id) {
        block->add_file_id(file_id);
        block->add_row_id(block->row_id_size());
    }
};

DORIS_TEST_SUITE_CONFIG(RowIdFetchSchedulingTest) {
    config::deploy_mode.clear();
    config::cloud_unique_id.clear();
}

DORIS_TEST_CONFIG(RowIdFetchSchedulingTest, LocalFetchProgressesWhileRemoteWorkerIsBusy) {
    config::brpc_heavy_work_pool_threads = 1;
    config::brpc_light_work_pool_threads = 1;
    config::brpc_peer_fetch_pool_threads = 1;
    config::brpc_arrow_flight_work_pool_threads = 1;
    config::brpc_load_light_work_pool_threads = 1;
}

TEST_F(RowIdFetchSchedulingTest, LocalFetchProgressesWhileRemoteWorkerIsBusy) {
    ExecEnv service_env;
    service_env._load_stream_mgr = std::make_unique<LoadStreamMgr>(1);
    const auto previous_key = AsyncIO::btls_io_ctx_key;
    Defer restore_key([&] { AsyncIO::btls_io_ctx_key = previous_key; });
    PInternalService service(&service_env);
    Defer detach_pool([&] { service_env.load_stream_mgr()->set_heavy_work_pool(nullptr); });

    WorkloadGroupMgr groups;
    auto* env = ExecEnv::GetInstance();
    auto* previous_groups = std::exchange(env->_workload_group_manager, &groups);
    Defer restore_groups([&] { env->_workload_group_manager = previous_groups; });
    auto wg = groups.get_or_create_workload_group({.id = 37001, .name = "rowid_fetch_test"});
    _request.set_wg_id(wg->id());
    add_row(_block_desc, _internal_file_id);
    PMultiGetResponseV2 response;
    struct FetchDone final : google::protobuf::Closure {
        void Run() override { completed.count_down(); }
        CountDownLatch completed {1};
    } done;

    CountDownLatch started(2);
    CountDownLatch release_local(1);
    CountDownLatch release_remote(1);
    std::shared_ptr<CgroupCpuCtl> ctl = std::make_shared<CgroupV2CpuCtl>(1);
    auto& local = wg->_scan_task_sched;
    auto& remote = wg->_remote_scan_task_sched;
    local = std::make_unique<ThreadPoolSimplifiedScanScheduler>("rowid_local", ctl);
    remote = std::make_unique<ThreadPoolSimplifiedScanScheduler>("rowid_remote", ctl);
    ASSERT_TRUE(local->start(1, 1, 4, 1).ok());
    Defer stop_local([&] {
        release_local.count_down();
        local->stop();
    });
    ASSERT_TRUE(remote->start(1, 1, 4, 1).ok());
    Defer stop_remote([&] {
        release_remote.count_down();
        remote->stop();
    });
    auto hold_worker = [&started](ScannerScheduler& scheduler, CountDownLatch& release) {
        auto wait = [&started, &release] {
            started.count_down();
            EXPECT_TRUE(release.wait_for(std::chrono::seconds(30)));
            return true;
        };
        return scheduler.submit_scan_task({wait, nullptr, nullptr});
    };
    ASSERT_TRUE(hold_worker(*local, release_local).ok());
    ASSERT_TRUE(hold_worker(*remote, release_remote).ok());
    ASSERT_TRUE(started.wait_for(std::chrono::seconds(10)));

    service.multiget_data_v2(nullptr, &_request, &response, &done);
    EXPECT_EQ(1, local->get_queue_size());
    EXPECT_EQ(0, remote->get_queue_size());

    // Retire the mapping after dispatch so the reader returns an empty block without tablet I/O.
    _id_manager.remove_id_file_map(_request.query_id());
    release_local.count_down();
    ASSERT_TRUE(done.completed.wait_for(std::chrono::seconds(5)));
    ASSERT_TRUE(response.has_status());
    EXPECT_EQ(TStatusCode::OK, response.status().status_code());
    EXPECT_EQ(1, response.blocks_size());
    EXPECT_TRUE(response.has_rowid_fetch_queue_time_ns());
    EXPECT_TRUE(response.has_rowid_fetch_execution_time_ns());
}

TEST_F(RowIdFetchSchedulingTest, AllNonemptyRelationsMustBeInternal) {
    InlineScanScheduler local;
    InlineScanScheduler remote;
    auto select = [&] {
        return RowIdStorageReader::select_scan_scheduler(_request, &local, &remote);
    };
    EXPECT_EQ(&remote, select());
    add_row(_block_desc, pin_rowset(1, true));
    add_row(_block_desc, pin_rowset(2, false));
    EXPECT_EQ(&local, select()); // OLAP scans use the same pool for hot and cold rowsets.
    auto* second = _request.add_request_block_descs();
    second->set_row_location_version(static_cast<uint32_t>(ROW_VERSION::LANCE_DATASET_ROW_ID));
    EXPECT_EQ(&local, select()); // Empty relation.
    second->Clear();
    add_row(second, pin_rowset(3, false));
    EXPECT_EQ(&local, select());
    second->Clear();
    auto external = _id_file_map->get_file_mapping_id(
            std::make_shared<FileMapping>(1, TFileRangeDesc(), false));
    add_row(second, external);
    EXPECT_EQ(&remote, select()); // Internal and external relations in a join.
    _block_desc->Clear();
    EXPECT_EQ(&remote, select()); // External scan only.
    add_row(_block_desc, _internal_file_id);
    second->Clear();
    add_row(second, std::numeric_limits<uint32_t>::max());
    EXPECT_EQ(&remote, select());
    second->Clear();
    second->add_row_id(0);
    EXPECT_EQ(&remote, select()); // Incomplete row location.
    second->Clear();
    add_row(second, _internal_file_id);
    second->set_row_location_version(static_cast<uint32_t>(ROW_VERSION::LANCE_DATASET_ROW_ID));
    EXPECT_EQ(&remote, select()); // A nonempty descriptor must have an OLAP row ID.
    second->Clear();
    EXPECT_EQ(&local, select());
    _id_manager.remove_id_file_map(_request.query_id());
    EXPECT_EQ(&remote, select());
}

DORIS_TEST_CONFIG(RowIdFetchSchedulingTest, CloudInternalFetchUsesOlapScheduler) {
    config::deploy_mode = "cloud";
}

TEST_F(RowIdFetchSchedulingTest, CloudInternalFetchUsesOlapScheduler) {
    InlineScanScheduler local;
    InlineScanScheduler remote;
    add_row(_block_desc, pin_rowset(1, false));
    EXPECT_EQ(&local, RowIdStorageReader::select_scan_scheduler(_request, &local, &remote));

    auto external = _id_file_map->get_file_mapping_id(
            std::make_shared<FileMapping>(1, TFileRangeDesc(), false));
    add_row(_request.add_request_block_descs(), external);
    EXPECT_EQ(&remote, RowIdStorageReader::select_scan_scheduler(_request, &local, &remote));
}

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

class RowIdStorageReaderCommitTsoTest : public testing::Test {
protected:
    void SetUp() override {
        char buffer[1024];
        ASSERT_NE(getcwd(buffer, sizeof(buffer)), nullptr);
        _root = std::string(buffer) + "/ut_dir/rowid_fetcher_commit_tso_test";
        test::set_config(config::storage_root_path, _root);

        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->delete_directory(_root).ok());
        ASSERT_TRUE(fs->create_directory(_root).ok());

        std::vector<StorePath> paths;
        paths.emplace_back(_root, -1);
        EngineOptions options;
        options.store_paths = paths;
        auto engine = std::make_unique<StorageEngine>(options);
        ASSERT_TRUE(engine->open().ok());
        _engine = engine.get();
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));

        _saved_id_manager = ExecEnv::GetInstance()->get_id_manager();
        ExecEnv::GetInstance()->set_id_manager(&_id_manager);
    }

    void TearDown() override {
        ExecEnv::GetInstance()->set_id_manager(_saved_id_manager);
        _engine = nullptr;
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
        static_cast<void>(io::global_local_filesystem()->delete_directory(_root));
    }

    std::string _root;
    StorageEngine* _engine = nullptr;
    IdManager _id_manager;
    IdManager* _saved_id_manager = nullptr;
};

// Pure DUPLICATE KEY two-phase read (RowIdStorageReader::read_doris_format_row) must propagate
// rowset version and commit_tso into StorageReadOptions so __DORIS_COMMIT_TSO_COL__ returns the
// real commit_tso instead of the on-disk 0 placeholder and does not poison ColumnReaderCache.
TEST_F(RowIdStorageReaderCommitTsoTest, ReadDorisFormatRowPropagatesCommitTsoWithoutPoisoning) {
    constexpr int64_t kTabletId = 765684;
    constexpr int64_t kCommitTso = 471447373127090177L;

    auto req = testutil::create_tablet_request(kTabletId, /*schema_hash=*/1, /*partition_id=*/10,
                                               /*short_key_column_count=*/1, TKeysType::DUP_KEYS,
                                               {{"k", TPrimitiveType::INT, true},
                                                {"v", TPrimitiveType::INT, false}});
    testutil::enable_changelog(&req);
    {
        TColumn tso_col;
        tso_col.__set_column_name(COMMIT_TSO_COL);
        tso_col.__set_col_unique_id(static_cast<int32_t>(req.tablet_schema.columns.size()));
        tso_col.__set_is_key(false);
        tso_col.__set_is_allow_null(false);
        tso_col.__set_default_value("0");
        tso_col.__set_aggregation_type(TAggregationType::NONE);
        tso_col.column_type.__set_type(TPrimitiveType::BIGINT);
        req.tablet_schema.columns.push_back(std::move(tso_col));
    }
    RuntimeProfile profile("rowid_commit_tso_ut");
    ASSERT_TRUE(_engine->create_tablet(req, &profile).ok());

    auto tablet = _engine->tablet_manager()->get_tablet(kTabletId);
    ASSERT_NE(tablet, nullptr);
    auto schema = tablet->tablet_schema();
    const int32_t commit_tso_idx = schema->field_index(COMMIT_TSO_COL);
    ASSERT_GE(commit_tso_idx, 0);

    RowsetWriterContext ctx;
    UniqueId ns = UniqueId::gen_uid();
    ctx.rowset_id.init(2, 1, ns.hi, ns.lo);
    ctx.tablet_id = kTabletId;
    ctx.tablet_schema_hash = 1;
    ctx.partition_id = 10;
    ctx.rowset_type = BETA_ROWSET;
    ctx.tablet_path = tablet->tablet_path();
    ctx.rowset_state = VISIBLE;
    ctx.tablet_schema = schema;
    ctx.version = Version(2, 2);
    ctx.tablet = tablet;
    ctx.data_dir = tablet->data_dir();
    ctx.write_type = DataWriteType::TYPE_DIRECT;

    auto rw = RowsetFactory::create_rowset_writer(*_engine, ctx, false);
    ASSERT_TRUE(rw.has_value()) << rw.error();
    auto writer = std::move(rw).value();

    Block write_block = schema->create_storage_block();
    auto* k_col = write_block.get_by_position(0).column->assert_mutable().get();
    auto* v_col = write_block.get_by_position(1).column->assert_mutable().get();
    for (int32_t i = 1; i <= 3; ++i) {
        int32_t val = i * 10;
        k_col->insert_data(reinterpret_cast<const char*>(&i), sizeof(int32_t));
        v_col->insert_data(reinterpret_cast<const char*>(&val), sizeof(int32_t));
    }
    for (size_t cid = 2; cid < write_block.columns(); ++cid) {
        write_block.get_by_position(cid).column->assert_mutable()->insert_many_defaults(3);
    }
    ASSERT_TRUE(writer->add_block(&write_block).ok());
    ASSERT_TRUE(writer->flush().ok());
    RowsetSharedPtr rowset;
    ASSERT_TRUE(writer->build(rowset).ok());
    ASSERT_NE(rowset, nullptr);
    rowset->make_visible(Version(2, 2), kCommitTso);

    PUniqueId query_id;
    query_id.set_hi(65684);
    query_id.set_lo(1);
    auto id_file_map = _id_manager.add_id_file_map(query_id, 1024);
    id_file_map->add_temp_rowset(rowset);
    const uint32_t file_id = id_file_map->get_file_mapping_id(
            std::make_shared<FileMapping>(kTabletId, rowset->rowset_id(), /*segment_id=*/0));

    const auto& k_col_meta = schema->column(0);
    const auto& tso_col_meta = schema->column(commit_tso_idx);

    TSlotDescriptor k_tdesc = TSlotDescriptorBuilder()
                                      .type(TYPE_INT)
                                      .nullable(false)
                                      .column_name("k")
                                      .column_pos(0)
                                      .build();
    k_tdesc.__set_id(0);
    k_tdesc.__set_col_unique_id(k_col_meta.unique_id());

    TSlotDescriptor tso_tdesc = TSlotDescriptorBuilder()
                                        .type(TYPE_BIGINT)
                                        .nullable(false)
                                        .column_name(COMMIT_TSO_COL)
                                        .column_pos(commit_tso_idx)
                                        .build();
    tso_tdesc.__set_id(1);
    tso_tdesc.__set_col_unique_id(tso_col_meta.unique_id());

    std::vector<SlotDescriptor> slots;
    slots.emplace_back(k_tdesc);
    slots.emplace_back(tso_tdesc);

    PRequestBlockDesc block_desc;
    slots[0].to_protobuf(block_desc.add_slots());
    slots[1].to_protobuf(block_desc.add_slots());
    k_col_meta.to_schema_pb(block_desc.add_column_descs());
    tso_col_meta.to_schema_pb(block_desc.add_column_descs());
    block_desc.add_file_id(file_id);
    block_desc.add_row_id(0);

    Block result_block;
    OlapReaderStatistics stats;
    int64_t acquire_tablet_ms = 0;
    int64_t acquire_rowsets_ms = 0;
    int64_t acquire_segments_ms = 0;
    int64_t lookup_row_data_ms = 0;
    TUniqueId t_query_id;
    t_query_id.__set_hi(65684);
    t_query_id.__set_lo(1);

    auto st = RowIdStorageReader::read_batch_doris_format_row(
            block_desc, id_file_map, slots, t_query_id, result_block, stats, &acquire_tablet_ms,
            &acquire_rowsets_ms, &acquire_segments_ms, &lookup_row_data_ms,
            io::FileCacheMissPolicy::READ_THROUGH_AND_WRITE_BACK);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(result_block.rows(), 1);
    const auto out_k_col = remove_nullable(result_block.get_by_position(0).column);
    const auto out_tso_col = remove_nullable(result_block.get_by_position(1).column);
    const auto& out_k = assert_cast<const ColumnInt32&>(*out_k_col);
    const auto& out_tso = assert_cast<const ColumnInt64&>(*out_tso_col);
    EXPECT_EQ(out_k.get_element(0), 1);
    EXPECT_EQ(out_tso.get_element(0), kCommitTso);

    // Subsequent scan of the same cached segment (e.g. FOR VERSION AS OF) must still observe
    // kCommitTso for all rows rather than a poisoned 0 placeholder.
    SegmentCacheHandle cache_handle;
    auto beta_rowset = std::static_pointer_cast<BetaRowset>(rowset);
    ASSERT_TRUE(SegmentLoader::instance()
                        ->load_segments(beta_rowset, &cache_handle, /*use_cache=*/true)
                        .ok());
    ASSERT_EQ(cache_handle.get_segments().size(), 1);
    const auto& segment = cache_handle.get_segments()[0];

    StorageReadOptions scan_opts(stats);
    scan_opts.version = Version(2, 2);
    scan_opts.commit_tso = TsoRange(kCommitTso, kCommitTso);
    scan_opts.io_ctx.reader_type = ReaderType::READER_QUERY;

    segment_v2::ColumnIteratorUPtr iter;
    ASSERT_TRUE(segment->new_column_iterator(tso_col_meta, &iter, &scan_opts).ok());
    segment_v2::ColumnIteratorOptions iter_opts;
    iter_opts.stats = &stats;
    iter_opts.file_reader = segment->file_reader().get();
    iter_opts.io_ctx = scan_opts.io_ctx;
    ASSERT_TRUE(iter->init(iter_opts).ok());
    ASSERT_TRUE(iter->seek_to_ordinal(0).ok());

    MutableColumnPtr scanned_tso = ColumnInt64::create();
    size_t n = 3;
    bool has_null = false;
    ASSERT_TRUE(iter->next_batch(&n, scanned_tso, &has_null).ok());
    ASSERT_EQ(n, 3);
    const auto& scanned_vals = assert_cast<const ColumnInt64&>(*scanned_tso);
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_EQ(scanned_vals.get_element(i), kCommitTso) << "row " << i;
    }
}

} // namespace doris
