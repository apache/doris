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

#include "exec/sink/writer/paimon/ffi_paimon_write_backend.h"

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <limits>
#include <utility>

#include "common/config.h"
#include "common/metrics/doris_metrics.h"
#include "core/column/column_array.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_variant_v2.h"
#include "exec/common/endian.h"
#include "exec/sink/writer/paimon/jni_paimon_write_backend.h"
#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_group/workload_group_manager.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/mem_info.h"

namespace doris {

class FfiPaimonWriteBackendTest : public testing::Test {
protected:
    void SetUp() override {
        // Admission must depend on each test's limits, not the runner's current memory pressure.
        _original_soft_mem_limit = MemInfo::soft_mem_limit();
        _original_sys_mem_available =
                MemInfo::set_sys_mem_available_for_test(std::numeric_limits<int64_t>::max() / 2);
        _original_warning_watermark = MemInfo::sys_mem_available_warning_water_mark();
        MemInfo::set_soft_mem_limit_for_test(std::numeric_limits<int64_t>::max() / 2);
        MemInfo::_s_sys_mem_available_warning_water_mark = 0;
        _root = std::filesystem::current_path() /
                ("paimon-rust-writer-" +
                 std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
        std::filesystem::create_directories(_root);
        TUniqueId id;
        id.hi = 77;
        id.lo = 88;
        TQueryOptions options;
        options.__set_mem_limit(2L * 1024 * 1024 * 1024);
        options.__set_query_type(TQueryType::SELECT);
        TNetworkAddress address;
        address.hostname = "127.0.0.1";
        address.port = 9030;
        _query_ctx = QueryContext::create(id, ExecEnv::GetInstance(), options, address, true,
                                          address, QuerySource::INTERNAL_FRONTEND);
        _state = RuntimeState::create_unique(id, 0, options, _query_ctx->query_globals,
                                             ExecEnv::GetInstance(), _query_ctx.get());
        _state->set_task_num(1);
        _initial_query_memory = _state->query_mem_tracker()->consumption();
        TPaimonTableDesc desc;
        desc.__set_table_path(_root.string());
        desc.__set_schema_json(R"({
            "version":3,"id":0,
            "fields":[{"id":0,"name":"id","type":"INT"}],
            "highestFieldId":0,"partitionKeys":[],"primaryKeys":[],
            "options":{"bucket":"-1","file.format":"parquet",
                       "target-file-size":"1 b","write.parquet-buffer-size":"8 mb"},
            "timeMillis":0
        })");
        desc.__set_database_name("default");
        desc.__set_table_name("test");
        desc.__set_branch("main");
        desc.__set_storage_options({});
        _sink.__set_commit_message_version(14);
        _sink.__set_table_desc(desc);
        _sink.__set_backend_type(TPaimonWriteBackendType::FFI);
        _sink.__set_write_mode(TPaimonWriteMode::APPEND);
        _sink.__set_commit_user("doris-rust-test");
        _sink.__set_transaction_id(1);
        _sink.__set_column_names({"id"});
    }

    void TearDown() override {
        _writer.reset();
        auto status = _backend.close();
        EXPECT_TRUE(status.ok()) << status;
        _state->finalize_external_file_report_cleanup(ExternalFileReportOutcome::ACKNOWLEDGED);
        EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
        MemInfo::set_soft_mem_limit_for_test(_original_soft_mem_limit);
        MemInfo::set_sys_mem_available_for_test(_original_sys_mem_available);
        MemInfo::_s_sys_mem_available_warning_water_mark = _original_warning_watermark;
        std::filesystem::remove_all(_root);
    }

    Status open() {
        RETURN_IF_ERROR(_backend.open(_sink, _state.get(), &_profile));
        return _backend.create_writer(&_writer);
    }

    Status write(Block& block) {
        // Pipeline tasks attach the query before converting input to Arrow.
        // Keep the input Block outside that scope so these tests measure only
        // the backend's budget and Arrow buffers.
        SCOPED_ATTACH_TASK(_state.get());
        return _writer->write(_state.get(), block);
    }

    int64_t counter(const std::string& name) {
        return _profile.get_child("RustPaimonWriteBackend")->get_counter(name)->value();
    }

    Block input() {
        auto values = ColumnInt32::create();
        values->insert_value(10);
        values->insert_value(20);
        values->insert_value(30);
        return Block({{std::move(values), std::make_shared<DataTypeInt32>(), "id"}});
    }

    size_t file_count() const {
        size_t result = 0;
        for (const auto& entry : std::filesystem::recursive_directory_iterator(_root)) {
            result += entry.is_regular_file();
        }
        return result;
    }

    std::filesystem::path _root;
    std::shared_ptr<QueryContext> _query_ctx;
    std::unique_ptr<RuntimeState> _state;
    RuntimeProfile _profile {"rust-writer-test"};
    TPaimonTableSink _sink;
    FfiPaimonWriteBackend _backend;
    std::unique_ptr<IPaimonWriter> _writer;
    int64_t _initial_query_memory = 0;
    int64_t _original_soft_mem_limit = 0;
    int64_t _original_sys_mem_available = 0;
    int64_t _original_warning_watermark = 0;
};

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest,
                  ProcessPressureRejectsAdmissionWithoutConsumingCreditAndCanRetry) {
    // The retry must fail if rejected admission leaks even one writer slot.
    config::paimon_rust_writer_max_concurrency = 1;
}

TEST_F(FfiPaimonWriteBackendTest,
       ProcessPressureRejectsAdmissionWithoutConsumingCreditAndCanRetry) {
    MemInfo::set_sys_mem_available_for_test(0);
    MemInfo::_s_sys_mem_available_warning_water_mark = 1;
    auto status = open();
    EXPECT_TRUE(status.is<ErrorCode::PROCESS_MEMORY_EXCEEDED>()) << status;
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);

    MemInfo::set_sys_mem_available_for_test(std::numeric_limits<int64_t>::max() / 2);
    MemInfo::_s_sys_mem_available_warning_water_mark = 0;
    // Each write attempt owns its profile child; retry with a fresh backend and profile.
    RuntimeProfile retry_profile {"retry-writer-test"};
    FfiPaimonWriteBackend retry_backend;
    status = retry_backend.open(_sink, _state.get(), &retry_profile);
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_GT(_state->query_mem_tracker()->consumption(), _initial_query_memory);
    EXPECT_TRUE(retry_backend.close().ok());
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, RetryGroupAdmissionAfterIdleScanRelease) {
    config::paimon_rust_writer_memory_limit_bytes = 16 * 1024 * 1024;
}

TEST_F(FfiPaimonWriteBackendTest, RetryGroupAdmissionAfterIdleScanRelease) {
    constexpr int64_t mib = 1 << 20;
    struct Cache final : MemTrackerLimiter::Reclaimable {
        explicit Cache(MemTrackerLimiter& owner) : tracker(owner) { tracker.consume(idle); }
        ~Cache() override { tracker.release(idle); }
        void release_idle() override { tracker.release(std::exchange(idle, 0)); }
        MemTrackerLimiter& tracker;
        int64_t idle = 80 * mib;
    };
    const auto original = MemInfo::mem_limit();
    Defer restore {[&] { MemInfo::set_mem_limit_for_test(original); }};
    MemInfo::set_mem_limit_for_test(10000 * mib);
    WorkloadGroupMgr groups;
    WorkloadGroupInfo info {.id = 1,
                            .memory_limit = 100 * mib,
                            .max_memory_percent = 1,
                            .memory_high_watermark = 85};
    auto group = groups.get_or_create_workload_group(info);
    ASSERT_TRUE(_query_ctx->set_workload_group(group).ok());
    auto tracker = _state->query_mem_tracker();
    auto cache = std::make_shared<Cache>(*tracker);
    tracker->register_cache(cache);
    // The tentative writer credit fits the query but puts the group over 85 MiB.
    ASSERT_TRUE(open().ok());
    EXPECT_EQ(cache->idle, 0);
    EXPECT_EQ(tracker->consumption(), _initial_query_memory + 16 * mib);
}

TEST_F(FfiPaimonWriteBackendTest, WritesDpcmAndReleasesFixedBudget) {
    // Leave the file open until prepare_commit, unlike the rolled-file abort cases.
    auto json = _sink.table_desc.schema_json;
    json.replace(json.find("\"1 b\""), 5, "\"128 mb\"");
    _sink.table_desc.__set_schema_json(json);
    const auto before = _state->query_mem_tracker()->consumption();
    auto open_status = open();
    ASSERT_TRUE(open_status.ok()) << open_status;
    EXPECT_GT(_state->query_mem_tracker()->consumption(), before);
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    EXPECT_EQ(counter("InputRows"), 3);
    EXPECT_EQ(counter("InputBatches"), 1);
    EXPECT_GT(counter("InputEstimatedBytes"), 0);
    EXPECT_GT(counter("PeakArrowBufferBytes"), 0);
    EXPECT_GT(counter("QueryReservedBytes"), 0);
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    ASSERT_EQ(messages.size(), 1);
    const auto& payload = messages.front().payload;
    ASSERT_GE(payload.size(), 16);
    EXPECT_EQ(payload.substr(0, 4), "DPCM");
    EXPECT_EQ(BigEndian::Load32(payload.data() + 4), 14);
    EXPECT_EQ(BigEndian::Load32(payload.data() + 8), payload.size() - 12);
    EXPECT_EQ(BigEndian::Load32(payload.data() + 12), 1);
    EXPECT_EQ(file_count(), 1);
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_GT(_state->query_mem_tracker()->consumption(), before);
    auto* entity = DorisMetrics::instance()->server_entity();
    auto* metadata_credit =
            static_cast<IntGauge*>(entity->get_metric("paimon_rust_commit_metadata_credit_bytes"));
    EXPECT_GT(metadata_credit->value(), 0);
    _state->finalize_external_file_report_cleanup(ExternalFileReportOutcome::ACKNOWLEDGED);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), before);
    EXPECT_EQ(metadata_credit->value(), 0);
    EXPECT_EQ(counter("QueryReservedBytes"), 0);
    EXPECT_EQ(counter("ReservedMemoryBytes"), 0);
    EXPECT_EQ(counter("ArrowBufferBytes"), 0);
    EXPECT_EQ(counter("PreparedCommitMessages"), 1);
    EXPECT_EQ(static_cast<IntGauge*>(entity->get_metric("paimon_rust_active_writers"))->value(), 0);
    EXPECT_EQ(static_cast<IntGauge*>(entity->get_metric("paimon_rust_fixed_memory_bytes"))->value(),
              0);
    // Once prepared, normal shutdown must preserve files for the FE transaction.
    EXPECT_EQ(file_count(), 1);
}

TEST_F(FfiPaimonWriteBackendTest, EmptyWriterReleasesBudgetWithoutReportMetadata) {
    ASSERT_TRUE(open().ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    EXPECT_TRUE(messages.empty());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(counter("ReservedMemoryBytes"), 0);
    EXPECT_EQ(counter("ArrowBufferBytes"), 0);
    EXPECT_EQ(counter("QueryReservedBytes"), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

class FfiPaimonPrimaryKeyWriteTest : public FfiPaimonWriteBackendTest,
                                     public testing::WithParamInterface<std::string> {
protected:
    void SetUp() override {
        FfiPaimonWriteBackendTest::SetUp();
        // A one-byte write buffer flushes before prepare, so failures also exercise
        // cleanup of files already produced by the primary-key writer.
        _sink.table_desc.__set_schema_json(fmt::format(R"({{
            "version":3,"id":0,
            "fields":[{{"id":0,"name":"id","type":"INT NOT NULL"}}],
            "highestFieldId":0,"partitionKeys":[],"primaryKeys":["id"],
            "options":{{"bucket":"{}","file.format":"parquet",
                       "write-buffer-size":"1 b","write.parquet-buffer-size":"8 mb"}},
            "timeMillis":0
        }})",
                                                       GetParam()));
    }
};

TEST_P(FfiPaimonPrimaryKeyWriteTest, RejectedReportAbortsFilesAndReleasesMemory) {
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    ASSERT_FALSE(messages.empty());
    EXPECT_GT(file_count(), 0);
    EXPECT_GT(counter("PeakReservedMemoryBytes"), 0);
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(counter("QueryReservedBytes"), 0);
    EXPECT_EQ(counter("ReservedMemoryBytes"), 0);
    EXPECT_EQ(counter("ArrowBufferBytes"), 0);
    _state->finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

DORIS_TEST_CONFIG(FfiPaimonPrimaryKeyWriteTest, FailedPrepareAbortsFilesAndReleasesMemory) {
    config::enable_debug_points = true;
}

TEST_P(FfiPaimonPrimaryKeyWriteTest, FailedPrepareAbortsFilesAndReleasesMemory) {
    Defer remove_debug_point(
            [] { DebugPoints::instance()->remove("FfiPaimonWriteBackend.prepare.fail"); });
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    DebugPoints::instance()->add("FfiPaimonWriteBackend.prepare.fail");
    std::vector<TPaimonCommitMessage> messages;
    EXPECT_FALSE(_writer->prepare_commit(messages).ok());
    EXPECT_TRUE(messages.empty());
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

TEST_P(FfiPaimonPrimaryKeyWriteTest, OverwritePreparesAbortableFiles) {
    _sink.__set_write_mode(TPaimonWriteMode::OVERWRITE);
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    ASSERT_FALSE(messages.empty());
    EXPECT_GT(file_count(), 0);
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

DORIS_TEST_CONFIG(FfiPaimonPrimaryKeyWriteTest, ExhaustedKeyValueBufferReleasesMemory) {
    config::paimon_rust_writer_memory_limit_bytes = 32 * 1024;
}

TEST_P(FfiPaimonPrimaryKeyWriteTest, ExhaustedKeyValueBufferReleasesMemory) {
    auto schema = _sink.table_desc.schema_json;
    schema.replace(schema.find("\"1 b\""), 5, "\"16 mb\"");
    _sink.table_desc.__set_schema_json(schema);
    ASSERT_TRUE(open().ok());
    auto values = ColumnInt32::create();
    for (int row = 0; row < 1024; ++row) {
        values->insert_value(row);
    }
    Block block({{std::move(values), std::make_shared<DataTypeInt32>(), "id"}});
    // Each row fits the budget. Retaining repeated batches must exhaust the SDK
    // reservation before the larger write-buffer threshold can flush them.
    Status status = Status::OK();
    for (int batch = 0; batch < 32 && status.ok(); ++batch) {
        status = write(block);
    }
    EXPECT_TRUE(status.is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) << status;
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(counter("QueryReservedBytes"), 0);
    EXPECT_EQ(counter("ReservedMemoryBytes"), 0);
    EXPECT_EQ(counter("ArrowBufferBytes"), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

INSTANTIATE_TEST_SUITE_P(BucketModes, FfiPaimonPrimaryKeyWriteTest, testing::Values("2", "-1"));

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, FailedPrepareAbortsRolledFilesAndReleasesBudget) {
    config::enable_debug_points = true;
}

TEST_F(FfiPaimonWriteBackendTest, FailedPrepareAbortsRolledFilesAndReleasesBudget) {
    Defer remove_debug_point(
            [] { DebugPoints::instance()->remove("FfiPaimonWriteBackend.prepare.fail"); });
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    // Rolled files may still be closing asynchronously when prepare fails.
    DebugPoints::instance()->add("FfiPaimonWriteBackend.prepare.fail");
    std::vector<TPaimonCommitMessage> messages;
    const auto status = _writer->prepare_commit(messages);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Injected Paimon Rust prepare failure"), std::string::npos);
    EXPECT_TRUE(messages.empty());
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
    EXPECT_EQ(counter("QueryReservedBytes"), 0);
    EXPECT_EQ(counter("ReservedMemoryBytes"), 0);
    EXPECT_EQ(counter("ArrowBufferBytes"), 0);
}

TEST_F(FfiPaimonWriteBackendTest, RejectedReportRemovesPreparedFilesAfterClosingWriter) {
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    ASSERT_GT(file_count(), 0);

    _state->finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);

    EXPECT_EQ(0, file_count());
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

TEST_F(FfiPaimonWriteBackendTest, MetadataCreditFailureRemainsAbortable) {
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    {
        auto* tracker = _state->query_mem_tracker().get();
        const int64_t charge = tracker->limit() - tracker->consumption();
        ASSERT_TRUE(tracker->try_consume(charge));
        Defer restore_credit([&] { tracker->release(charge); });

        const Status status = _backend.close();
        EXPECT_TRUE(status.is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) << status;
        ASSERT_TRUE(_writer->abort().ok());
    }
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(0, file_count());
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

TEST_F(FfiPaimonWriteBackendTest, AcknowledgedReportPreservesPreparedFiles) {
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    const size_t prepared_files = file_count();
    ASSERT_GT(prepared_files, 0);

    _state->finalize_external_file_report_cleanup(ExternalFileReportOutcome::ACKNOWLEDGED);
    _state->finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);

    EXPECT_EQ(prepared_files, file_count());
}

TEST_F(FfiPaimonWriteBackendTest, AmbiguousReportPreservesFilesAfterLaterRejection) {
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    const size_t prepared_files = file_count();
    ASSERT_GT(prepared_files, 0);

    _state->finalize_external_file_report_cleanup(ExternalFileReportOutcome::AMBIGUOUS);
    _state->finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);

    EXPECT_EQ(prepared_files, file_count());
}

TEST_F(FfiPaimonWriteBackendTest, AbortRemovesProducerOwnedRolledFiles) {
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
}

TEST_F(FfiPaimonWriteBackendTest, MissingDescriptorReturnsErrorForBothBackends) {
    _sink.__isset.table_desc = false;
    auto status = _backend.open(_sink, _state.get(), &_profile);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(counter("QueryReservedBytes"), 0);
    EXPECT_TRUE(_backend.close().ok());
    JniPaimonWriteBackend jni;
    status = jni.open(_sink, _state.get(), &_profile);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("upgrade the FE"), std::string::npos);
    EXPECT_TRUE(jni.close().ok());
}

TEST_F(FfiPaimonWriteBackendTest, MissingCommitProtocolFailsBeforeMemoryAdmission) {
    _sink.__isset.commit_message_version = false;
    const auto status = _backend.open(_sink, _state.get(), &_profile);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("commit protocol version 14"), std::string::npos);
    EXPECT_EQ(counter("QueryReservedBytes"), 0);
    EXPECT_EQ(counter("FixedBudgetBytes"), 0);
    EXPECT_EQ(file_count(), 0);
}

TEST_F(FfiPaimonWriteBackendTest, RejectsLegacyCommitProtocolBeforeMemoryAdmission) {
    // A pre-upgrade FE requests v11, which this writer must not label as v14.
    _sink.__set_commit_message_version(11);
    const auto status = _backend.open(_sink, _state.get(), &_profile);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("commit protocol version 14"), std::string::npos);
    EXPECT_EQ(counter("QueryReservedBytes"), 0);
    EXPECT_EQ(counter("FixedBudgetBytes"), 0);
    EXPECT_EQ(file_count(), 0);
}

TEST_F(FfiPaimonWriteBackendTest, NullableInputUsesPinnedArrowSchema) {
    ASSERT_TRUE(open().ok());
    auto values = ColumnInt32::create();
    values->insert_value(10);
    values->insert_value(0);
    auto nulls = ColumnUInt8::create();
    nulls->insert_value(0);
    nulls->insert_value(1);
    Block block({{ColumnNullable::create(std::move(values), std::move(nulls)),
                  make_nullable(std::make_shared<DataTypeInt32>()), "id"}});
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    EXPECT_EQ(messages.size(), 1);
    ASSERT_TRUE(_writer->abort().ok());
    EXPECT_EQ(file_count(), 0);
}

TEST_F(FfiPaimonWriteBackendTest, UncompressedOrcReleasesPreparedFilesOnAbort) {
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,"fields":[{"id":0,"name":"id","type":"INT"}],
        "highestFieldId":0,"partitionKeys":[],"primaryKeys":[],
        "options":{"bucket":"-1","file.format":"orc","file.compression":"none"},
        "timeMillis":0
    })");
    ASSERT_TRUE(open().ok());
    auto block = input();
    for (int i = 0; i < 3; ++i) {
        auto status = write(block);
        ASSERT_TRUE(status.ok()) << status;
    }
    std::vector<TPaimonCommitMessage> messages;
    auto prepared = _writer->prepare_commit(messages);
    ASSERT_TRUE(prepared.ok()) << prepared;
    ASSERT_FALSE(messages.empty());
    bool found_orc = false;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(_root)) {
        if (entry.is_regular_file() && entry.path().extension() == ".orc") {
            EXPECT_GT(entry.file_size(), 0);
            found_orc = true;
        }
    }
    EXPECT_TRUE(found_orc);
    ASSERT_TRUE(_writer->abort().ok());
    EXPECT_EQ(file_count(), 0);
}

TEST_F(FfiPaimonWriteBackendTest, ReportsNullInRequiredVariantColumn) {
    _sink.__set_column_names({"payload"});
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,"fields":[{"id":0,"name":"payload","type":"VARIANT NOT NULL"}],
        "highestFieldId":0,"partitionKeys":[],"primaryKeys":[],
        "options":{"bucket":"-1","file.format":"parquet"},"timeMillis":0
    })");
    auto opened = open();
    ASSERT_TRUE(opened.ok()) << opened;
    auto type = make_nullable(std::make_shared<DataTypeVariantV2>());
    auto data = type->create_column();
    data->insert_default();
    Block block({{std::move(data), type, "payload"}});
    auto status = write(block);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("Paimon Rust write failed, SDK error code=4"),
              std::string::npos)
            << status;
    EXPECT_NE(status.to_string().find("Cannot write null to non-null column(payload)"),
              std::string::npos)
            << status;
    ASSERT_TRUE(_writer->abort().ok());
    EXPECT_EQ(file_count(), 0);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, RejectsOversizedNullVectorBeforeArrowAllocation) {
    config::paimon_rust_writer_memory_limit_bytes = 1024 * 1024;
}

TEST_F(FfiPaimonWriteBackendTest, RejectsOversizedNullVectorBeforeArrowAllocation) {
    _sink.__set_column_names({"embedding"});
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,"fields":[{"id":0,"name":"embedding",
        "type":{"type":"VECTOR","element":"FLOAT","length":300000}}],
        "highestFieldId":0,"partitionKeys":[],"primaryKeys":[],
        "options":{"bucket":"-1","file.format":"parquet"},"timeMillis":0
    })");
    auto opened = open();
    ASSERT_TRUE(opened.ok()) << opened;
    auto type = make_nullable(std::make_shared<DataTypeArray>(std::make_shared<DataTypeFloat32>()));
    auto data = type->create_column();
    data->insert_default();
    Block block({{std::move(data), type, "embedding"}});
    auto status = write(block);
    EXPECT_EQ(status.code(), ErrorCode::QUERY_MEMORY_EXCEEDED) << status;
    EXPECT_NE(status.to_string().find("exceeds writer budget"), std::string::npos) << status;
    // Live bytes also return to zero after conversion releases its temporary buffers.
    EXPECT_EQ(counter("PeakArrowBufferBytes"), 0);
    EXPECT_EQ(counter("ArrowBufferBytes"), 0);
    ASSERT_TRUE(_writer->abort().ok());
}

TEST_F(FfiPaimonWriteBackendTest, FixedSizeVectorPreservesNullParentsAndRejectsWrongWidth) {
    _sink.__set_column_names({"embedding"});
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,"fields":[{"id":0,"name":"embedding",
        "type":{"type":"VECTOR","element":"FLOAT","length":2}}],
        "highestFieldId":0,"partitionKeys":[],"primaryKeys":[],
        "options":{"bucket":"-1","file.format":"parquet"},"timeMillis":0
    })");
    auto opened = open();
    ASSERT_TRUE(opened.ok()) << opened;
    auto element = make_nullable(std::make_shared<DataTypeFloat32>());
    auto type = make_nullable(std::make_shared<DataTypeArray>(element));
    auto data = type->create_column();
    data->insert_default();
    data->insert(Field::create_field<TYPE_ARRAY>(
            Array {Field::create_field<TYPE_FLOAT>(1.5f), Field::create_field<TYPE_FLOAT>(-3.5f)}));
    Block block({{std::move(data), type, "embedding"}});
    auto written = write(block);
    ASSERT_TRUE(written.ok()) << written;
    auto invalid = type->create_column();
    invalid->insert(Field::create_field<TYPE_ARRAY>(Array {Field::create_field<TYPE_FLOAT>(1.5f)}));
    Block short_vector({{std::move(invalid), type, "embedding"}});
    auto status = write(short_vector);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("dimension"), std::string::npos) << status;
    ASSERT_TRUE(_writer->abort().ok());
    EXPECT_EQ(file_count(), 0);
}

TEST_F(FfiPaimonWriteBackendTest, RejectsNullElementInFullWidthVector) {
    _sink.__set_column_names({"embedding"});
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,"fields":[{"id":0,"name":"embedding",
        "type":{"type":"VECTOR","element":"FLOAT","length":2}}],
        "highestFieldId":0,"partitionKeys":[],"primaryKeys":[],
        "options":{"bucket":"-1","file.format":"parquet"},"timeMillis":0
    })");
    ASSERT_TRUE(open().ok());
    auto type = std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>()));
    auto data = type->create_column();
    data->insert(Field::create_field<TYPE_ARRAY>(
            Array {Field::create_field<TYPE_FLOAT>(1.5f), Field()}));
    Block block({{std::move(data), type, "embedding"}});
    auto status = write(block);
    EXPECT_FALSE(status.ok());
    EXPECT_NE(status.to_string().find("null element"), std::string::npos) << status;
    ASSERT_TRUE(_writer->abort().ok());
    EXPECT_EQ(file_count(), 0);
}

TEST_F(FfiPaimonWriteBackendTest, IndexedNestedOverwriteReleasesFilesAfterRejectedReport) {
    _sink.__set_write_mode(TPaimonWriteMode::OVERWRITE);
    _sink.__set_column_names({"id", "items"});
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,"fields":[{"id":0,"name":"id","type":"INT","defaultValue":"42"},
        {"id":1,"name":"items","type":{"type":"ARRAY","element":"INT"}}],
        "highestFieldId":1,"partitionKeys":[],"primaryKeys":[],
        "options":{"bucket":"-1","file.format":"parquet","file-index.bloom-filter.columns":"id",
                   "row-tracking.enabled":"true","data-evolution.enabled":"true"},
        "timeMillis":0
    })");
    ASSERT_TRUE(open().ok());
    auto number = make_nullable(std::make_shared<DataTypeInt32>());
    auto ids = number->create_column();
    ids->insert_default();
    ids->insert(Field::create_field<TYPE_INT>(7));
    auto elements = number->create_column();
    elements->insert(Field::create_field<TYPE_INT>(11));
    elements->insert_default();
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->insert_value(2);
    offsets->insert_value(2);
    Block block({{std::move(ids), number, "id"},
                 {ColumnArray::create(std::move(elements), std::move(offsets)),
                  std::make_shared<DataTypeArray>(number), "items"}});
    auto status = write(block);
    ASSERT_TRUE(status.ok()) << status;
    std::vector<TPaimonCommitMessage> messages;
    auto prepared = _writer->prepare_commit(messages);
    ASSERT_TRUE(prepared.ok()) << prepared;
    ASSERT_FALSE(messages.empty());
    EXPECT_GT(file_count(), 0);
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    _state->finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(counter("ArrowBufferBytes"), 0);
}

TEST_F(FfiPaimonWriteBackendTest, WideRowsUseIndividualBatches) {
    auto json = _sink.table_desc.schema_json;
    // An unused log option must not lower a Parquet append writer's input limit.
    json.insert(json.find("\"bucket\""), R"("changelog-file.format":"row",)");
    json.replace(json.find("\"INT\""), 5, "\"STRING\"");
    json.replace(json.find("\"1 b\""), 5, "\"128 mb\"");
    _sink.table_desc.__set_schema_json(json);
    ASSERT_TRUE(open().ok());
    auto values = ColumnString::create();
    // Cover the removed 1 MiB row cap and a row wider than the 8 MiB batch target.
    for (const auto size : {1024 * 1024, 9 * 1024 * 1024, 16}) {
        std::string value(size, 'x');
        values->insert_data(value.data(), value.size());
    }
    Block block({{std::move(values), std::make_shared<DataTypeString>(), "id"}});
    auto status = write(block);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(counter("InputRows"), 3);
    EXPECT_EQ(counter("InputBatches"), 3);
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    ASSERT_EQ(messages.size(), 1);
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(counter("ArrowBufferBytes"), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, EncoderScratchIsPartOfWriterCredit) {
    config::paimon_rust_writer_memory_limit_bytes = 1024 * 1024;
}

TEST_F(FfiPaimonWriteBackendTest, EncoderScratchIsPartOfWriterCredit) {
    for (const auto& format : {"AVRO", "Row"}) {
        auto sink = _sink;
        auto& json = sink.table_desc.schema_json;
        json.replace(json.find("\"INT\""), 5, "\"STRING\"");
        json.replace(json.find("parquet"), 7, format);
        RuntimeProfile profile {format};
        FfiPaimonWriteBackend backend;
        ASSERT_TRUE(backend.open(sink, _state.get(), &profile).ok());
        std::unique_ptr<IPaimonWriter> writer;
        ASSERT_TRUE(backend.create_writer(&writer).ok());
        const auto before = _state->query_mem_tracker()->consumption();
        auto values = ColumnString::create();
        // Input alone fits. Two encoder copies already exceed the admitted writer credit.
        std::string large(600 * 1024, 'x');
        values->insert_data(large.data(), large.size());
        Block block({{std::move(values), std::make_shared<DataTypeString>(), "id"}});
        {
            SCOPED_ATTACH_TASK(_state.get());
            auto status = writer->write(_state.get(), block);
            EXPECT_TRUE(status.is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) << status;
            EXPECT_NE(status.to_string().find("exceeds writer budget"), std::string::npos);
        }
        EXPECT_EQ(profile.get_child("RustPaimonWriteBackend")
                          ->get_counter("PeakArrowBufferBytes")
                          ->value(),
                  0);
        EXPECT_EQ(_state->query_mem_tracker()->consumption(), before);
        ASSERT_TRUE(writer->abort().ok());
        writer.reset();
        ASSERT_TRUE(backend.close().ok());
        EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
        EXPECT_EQ(file_count(), 0);
    }
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, KeyedAvroFlushSharesSdkCredit) {
    config::paimon_rust_writer_memory_limit_bytes = 64 * 1024 * 1024;
}

TEST_F(FfiPaimonWriteBackendTest, KeyedAvroFlushSharesSdkCredit) {
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,
        "fields":[{"id":0,"name":"id","type":"INT NOT NULL"},
                  {"id":1,"name":"v","type":"STRING"}],
        "highestFieldId":1,"partitionKeys":[],"primaryKeys":["id"],
        "options":{"bucket":"2","file.format":"avro","avro.codec":"null","metadata.stats-mode":"none",
                   "write-only":"true","changelog-producer":"input","write-buffer-size":"1048576 b"},
        "timeMillis":0
    })");
    _sink.__set_column_names({"id", "v"});
    ASSERT_TRUE(open().ok());
    auto keys = ColumnInt32::create();
    auto values = ColumnString::create();
    std::string value(1280, 'v');
    for (int i = 0; i < 4096; ++i) {
        keys->insert_value(i);
        values->insert_data(value.data(), value.size());
    }
    Block block({{std::move(keys), std::make_shared<DataTypeInt32>(), "id"},
                 {std::move(values), std::make_shared<DataTypeString>(), "v"}});
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    EXPECT_EQ(counter("InputRows"), 4096);
    EXPECT_GT(messages.size(), 1);
    EXPECT_GT(file_count(), 2);
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    _state->finalize_external_file_report_cleanup(ExternalFileReportOutcome::REJECTED);
    EXPECT_EQ(file_count(), 0);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, PostponedAvroRetainsPartitionCredit) {
    config::paimon_rust_writer_memory_limit_bytes = 8 * 1024 * 1024;
}

TEST_F(FfiPaimonWriteBackendTest, PostponedAvroRetainsPartitionCredit) {
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,
        "fields":[{"id":0,"name":"id","type":"INT NOT NULL"},
                  {"id":1,"name":"p","type":"INT NOT NULL"}],
        "highestFieldId":1,"partitionKeys":["p"],"primaryKeys":["id","p"],
        "options":{"bucket":"-2","file.format":"avro","metadata.stats-mode":"none",
                   "write-only":"true","postpone.default-bucket-num":"2"},
        "timeMillis":0
    })");
    _sink.__set_column_names({"id", "p"});
    ASSERT_TRUE(open().ok());
    auto keys = ColumnInt32::create();
    auto partitions = ColumnInt32::create();
    for (int i = 0; i < 32; ++i) {
        keys->insert_value(i);
        partitions->insert_value(i);
    }
    Block block({{std::move(keys), std::make_shared<DataTypeInt32>(), "id"},
                 {std::move(partitions), std::make_shared<DataTypeInt32>(), "p"}});
    // Each destination survives prepare and must still count towards the next batch.
    auto status = write(block);
    EXPECT_TRUE(status.is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) << status.to_string();
    EXPECT_GT(counter("PreparedCommitMessages"), 0);
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, AvroStagingAcrossPartitions) {
    config::paimon_rust_writer_memory_limit_bytes = 64 * 1024 * 1024;
}

TEST_F(FfiPaimonWriteBackendTest, AvroStagingAcrossPartitions) {
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,
        "fields":[{"id":0,"name":"s","type":"STRING"},
                  {"id":1,"name":"p","type":"INT"}],
        "highestFieldId":1,"partitionKeys":["p"],"primaryKeys":[],
        "options":{"bucket":"-1","file.format":"avro","avro.codec":"null","metadata.stats-mode":"none"},
        "timeMillis":0
    })");
    _sink.__set_column_names({"s", "p"});
    ASSERT_TRUE(open().ok());
    // Each file can retain its own output chunk even after the input batch drains.
    std::string value(4 * 1024 * 1024, 'x');
    for (int i = 0; i < 12; ++i) {
        auto values = ColumnString::create();
        values->insert_data(value.data(), value.size());
        auto partitions = ColumnInt32::create();
        partitions->insert_value(i);
        Block block({{std::move(values), std::make_shared<DataTypeString>(), "s"},
                     {std::move(partitions), std::make_shared<DataTypeInt32>(), "p"}});
        ASSERT_TRUE(write(block).ok());
    }
    // Files closed at an internal prepare still belong to the same uncommitted operation.
    EXPECT_GT(file_count(), 0);
    EXPECT_GT(counter("PreparedCommitMessages"), 0);
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, SkewedRowPartitionTailsStayWithinCredit) {
    config::paimon_rust_writer_memory_limit_bytes = 8 * 1024 * 1024;
}

TEST_F(FfiPaimonWriteBackendTest, SkewedRowPartitionTailsStayWithinCredit) {
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,
        "fields":[{"id":0,"name":"s","type":"STRING"},
                  {"id":1,"name":"p","type":"INT"}],
        "highestFieldId":1,"partitionKeys":["p"],"primaryKeys":[],
        "options":{"bucket":"-1","file.format":"row","metadata.stats-mode":"none"},
        "timeMillis":0
    })");
    _sink.__set_column_names({"s", "p"});
    ASSERT_TRUE(open().ok());
    // Small rows fill a block. The last row keeps most of the bytes in each partition.
    for (int i = 0; i <= 8; ++i) {
        auto values = ColumnString::create();
        auto partitions = ColumnInt32::create();
        for (int row = 0; row < 128; ++row) {
            std::string value(row == 127 ? 60 * 1024 : 507, 'x');
            values->insert_data(value.data(), value.size());
            partitions->insert_value(i);
        }
        Block block({{std::move(values), std::make_shared<DataTypeString>(), "s"},
                     {std::move(partitions), std::make_shared<DataTypeInt32>(), "p"}});
        ASSERT_TRUE(write(block).ok());
    }
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    EXPECT_GT(messages.size(), 1);
    EXPECT_GE(counter("PreparedCommitMessages"), 9);
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, RowAboveBudgetFailsBeforeArrowAllocationAndCanRetry) {
    config::paimon_rust_writer_memory_limit_bytes = 1024 * 1024;
}

TEST_F(FfiPaimonWriteBackendTest, RowAboveBudgetFailsBeforeArrowAllocationAndCanRetry) {
    auto json = _sink.table_desc.schema_json;
    json.replace(json.find("\"INT\""), 5, "\"STRING\"");
    json.replace(json.find("\"1 b\""), 5, "\"128 mb\"");
    _sink.table_desc.__set_schema_json(json);
    ASSERT_TRUE(open().ok());
    const auto before = _state->query_mem_tracker()->consumption();
    auto values = ColumnString::create();
    std::string large(1024 * 1024, 'x');
    values->insert_data(large.data(), large.size());
    Block block({{std::move(values), std::make_shared<DataTypeString>(), "id"}});
    auto status = write(block);
    EXPECT_TRUE(status.is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) << status;
    EXPECT_NE(status.to_string().find("exceeds writer budget"), std::string::npos);
    EXPECT_EQ(counter("PeakArrowBufferBytes"), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), before);
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);

    test::set_config(config::paimon_rust_writer_memory_limit_bytes, 64 * 1024 * 1024);
    RuntimeProfile retry_profile {"retry-wide-row"};
    FfiPaimonWriteBackend retry;
    ASSERT_TRUE(retry.open(_sink, _state.get(), &retry_profile).ok());
    std::unique_ptr<IPaimonWriter> retry_writer;
    ASSERT_TRUE(retry.create_writer(&retry_writer).ok());
    {
        SCOPED_ATTACH_TASK(_state.get());
        status = retry_writer->write(_state.get(), block);
        ASSERT_TRUE(status.ok()) << status;
    }
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(retry_writer->prepare_commit(messages).ok());
    ASSERT_EQ(messages.size(), 1);
    ASSERT_TRUE(retry_writer->abort().ok());
    retry_writer.reset();
    ASSERT_TRUE(retry.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

TEST_F(FfiPaimonWriteBackendTest, LargeBlockIsSplitBeforeImportingIntoRust) {
    auto json = _sink.table_desc.schema_json;
    json.replace(json.find("\"INT\""), 5, "\"STRING\"");
    _sink.table_desc.__set_schema_json(json);
    ASSERT_TRUE(open().ok());
    auto values = ColumnString::create();
    std::string value(4096, 'x');
    for (int row = 0; row < 5000; ++row) {
        values->insert_data(value.data(), value.size());
    }
    Block block({{std::move(values), std::make_shared<DataTypeString>(), "id"}});
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    ASSERT_EQ(messages.size(), 1);
    // prepare_commit waits for the three asynchronously closed files.
    EXPECT_EQ(file_count(), 3);
    ASSERT_GE(messages.front().payload.size(), 16);
    // One commit message contains all three files for this partition and bucket.
    EXPECT_EQ(BigEndian::Load32(messages.front().payload.data() + 12), 1);
    ASSERT_TRUE(_writer->abort().ok());
    EXPECT_EQ(file_count(), 0);
}

TEST_F(FfiPaimonWriteBackendTest, CommitMessageRangesKeepJavaListFraming) {
    // Distinct partitions produce more than one range of commit messages.
    _sink.table_desc.__set_schema_json(R"({
        "version":3,"id":0,
        "fields":[{"id":0,"name":"id","type":"INT"},
                  {"id":1,"name":"p","type":"INT"}],
        "highestFieldId":1,"partitionKeys":["p"],"primaryKeys":[],
        "options":{"bucket":"-1","file.format":"parquet", "target-file-size":"1 b"},
        "timeMillis":0
    })");
    _sink.__set_column_names({"id", "p"});
    ASSERT_TRUE(open().ok());
    auto values = ColumnInt32::create();
    auto partitions = ColumnInt32::create();
    for (int row = 0; row < 513; ++row) {
        values->insert_value(row);
        partitions->insert_value(row);
    }
    Block block({{std::move(values), std::make_shared<DataTypeInt32>(), "id"},
                 {std::move(partitions), std::make_shared<DataTypeInt32>(), "p"}});
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    ASSERT_EQ(messages.size(), 2);
    for (size_t i = 0; i < messages.size(); ++i) {
        const auto& payload = messages[i].payload;
        ASSERT_GE(payload.size(), 16);
        EXPECT_EQ(payload.substr(0, 4), "DPCM");
        EXPECT_EQ(BigEndian::Load32(payload.data() + 4), 14);
        EXPECT_EQ(BigEndian::Load32(payload.data() + 8), payload.size() - 12);
        EXPECT_EQ(BigEndian::Load32(payload.data() + 12), i == 0 ? 512 : 1);
    }
    EXPECT_EQ(file_count(), 513);
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

TEST_F(FfiPaimonWriteBackendTest, AbortBeforePublicationRemovesPreparedFiles) {
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    EXPECT_EQ(file_count(), 1);
    ASSERT_TRUE(_writer->abort().ok());
    EXPECT_EQ(file_count(), 0);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, DictionaryEncodedInputFlushesBeforeExhaustingBudget) {
    config::paimon_rust_writer_memory_limit_bytes = 16 * 1024 * 1024;
}

TEST_F(FfiPaimonWriteBackendTest, DictionaryEncodedInputFlushesBeforeExhaustingBudget) {
    auto json = _sink.table_desc.schema_json;
    json.replace(json.find("\"INT\""), 5, "\"STRING\"");
    json.replace(json.find("\"1 b\""), 5, "\"128 mb\"");
    _sink.table_desc.__set_schema_json(json);
    ASSERT_TRUE(open().ok());
    auto values = ColumnString::create();
    std::string value(4096, 'x');
    for (int row = 0; row < 1024; ++row) {
        values->insert_data(value.data(), value.size());
    }
    Block block({{std::move(values), std::make_shared<DataTypeString>(), "id"}});
    // The encoded dictionary stays small, but 32 MiB of input exceeds the 16 MiB budget.
    // Flushing retained input must release reservations without waiting for a file roll.
    for (int batch = 0; batch < 8; ++batch) {
        ASSERT_TRUE(write(block).ok());
    }
    EXPECT_EQ(counter("InputRows"), 8192);
    EXPECT_LE(counter("PeakReservedMemoryBytes"), config::paimon_rust_writer_memory_limit_bytes);
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(_writer->prepare_commit(messages).ok());
    ASSERT_EQ(messages.size(), 1);
    EXPECT_EQ(file_count(), 1);
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(counter("ReservedMemoryBytes"), 0);
    EXPECT_EQ(counter("ArrowBufferBytes"), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest,
                  ResourceExhaustionReleasesBudgetAndAllowsRetryAfterOnlineUpdate) {
    config::paimon_rust_writer_memory_limit_bytes = 128 * 1024;
}

TEST_F(FfiPaimonWriteBackendTest, ResourceExhaustionReleasesBudgetAndAllowsRetryAfterOnlineUpdate) {
    const auto before = _state->query_mem_tracker()->consumption();
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    // The values alone exceed 128 KiB in one Arrow batch, even after the first file closes.
    auto values = ColumnInt32::create();
    for (int row = 0; row < 40000; ++row) {
        values->insert_value(row);
    }
    Block over_budget({{std::move(values), std::make_shared<DataTypeInt32>(), "id"}});
    auto status = write(over_budget);
    EXPECT_TRUE(status.is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) << status;
    EXPECT_EQ(counter("InputBatches"), 1);
    EXPECT_EQ(counter("FailedOperations"), 1);
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), before);

    // New writers must observe the updated limit without restarting the BE.
    test::set_config(config::paimon_rust_writer_memory_limit_bytes, 4 * 1024 * 1024);
    RuntimeProfile retry_profile {"retry-after-memory-update"};
    FfiPaimonWriteBackend retry;
    ASSERT_TRUE(retry.open(_sink, _state.get(), &retry_profile).ok());
    std::unique_ptr<IPaimonWriter> retry_writer;
    ASSERT_TRUE(retry.create_writer(&retry_writer).ok());
    EXPECT_EQ(retry_profile.get_child("RustPaimonWriteBackend")
                      ->get_counter("FixedBudgetBytes")
                      ->value(),
              config::paimon_rust_writer_memory_limit_bytes);
    {
        SCOPED_ATTACH_TASK(_state.get());
        ASSERT_TRUE(retry_writer->write(_state.get(), over_budget).ok());
    }
    std::vector<TPaimonCommitMessage> messages;
    ASSERT_TRUE(retry_writer->prepare_commit(messages).ok());
    ASSERT_FALSE(messages.empty());
    ASSERT_GE(messages.front().payload.size(), 16);
    EXPECT_EQ(BigEndian::Load32(messages.front().payload.data() + 4), 14);
    ASSERT_TRUE(retry_writer->abort().ok());
    retry_writer.reset();
    ASSERT_TRUE(retry.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), before);
}

TEST_F(FfiPaimonWriteBackendTest, CancellationDoesNotSendAnotherBatch) {
    ASSERT_TRUE(open().ok());
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    ASSERT_EQ(counter("InputRows"), 3);
    _state->cancel(Status::Cancelled("test cancellation"));
    EXPECT_FALSE(write(block).ok());
    EXPECT_EQ(counter("InputRows"), 3);
    ASSERT_TRUE(_writer->abort().ok());
    EXPECT_EQ(file_count(), 0);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, AdmissionSlotIsReturnedAfterClose) {
    config::paimon_rust_writer_max_concurrency = 1;
}

TEST_F(FfiPaimonWriteBackendTest, AdmissionSlotIsReturnedAfterClose) {
    ASSERT_TRUE(open().ok());
    RuntimeProfile second_profile {"rejected-writer"};
    FfiPaimonWriteBackend second;
    EXPECT_FALSE(second.open(_sink, _state.get(), &second_profile).ok());
    auto* rejected_profile = second_profile.get_child("RustPaimonWriteBackend");
    ASSERT_NE(rejected_profile, nullptr);
    EXPECT_EQ(rejected_profile->get_counter("AdmissionRejections")->value(), 1);
    ASSERT_TRUE(second.close().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    RuntimeProfile third_profile {"third-writer"};
    FfiPaimonWriteBackend third;
    ASSERT_TRUE(third.open(_sink, _state.get(), &third_profile).ok());
    ASSERT_TRUE(third.close().ok());
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest,
                  OnlineConcurrencyIncreaseAdmitsWriterWithoutClosingActiveOne) {
    config::paimon_rust_writer_max_concurrency = 1;
}

TEST_F(FfiPaimonWriteBackendTest, OnlineConcurrencyIncreaseAdmitsWriterWithoutClosingActiveOne) {
    ASSERT_TRUE(open().ok());
    const auto active_memory = _state->query_mem_tracker()->consumption();
    RuntimeProfile rejected_profile {"concurrency-rejection"};
    FfiPaimonWriteBackend rejected;
    auto status = rejected.open(_sink, _state.get(), &rejected_profile);
    EXPECT_TRUE(status.is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) << status;
    EXPECT_NE(status.to_string().find("paimon_rust_writer_max_concurrency"), std::string::npos);
    ASSERT_TRUE(rejected.close().ok());
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), active_memory);

    test::set_config(config::paimon_rust_writer_max_concurrency, 2);
    RuntimeProfile retry_profile {"concurrency-retry"};
    FfiPaimonWriteBackend retry;
    ASSERT_TRUE(retry.open(_sink, _state.get(), &retry_profile).ok());
    ASSERT_TRUE(retry.close().ok());
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), active_memory);
    auto block = input();
    ASSERT_TRUE(write(block).ok());
    ASSERT_TRUE(_writer->abort().ok());
    _writer.reset();
    ASSERT_TRUE(_backend.close().ok());
    EXPECT_EQ(file_count(), 0);
    EXPECT_EQ(_state->query_mem_tracker()->consumption(), _initial_query_memory);
}

DORIS_TEST_CONFIG(FfiPaimonWriteBackendTest, FailedOpenReturnsBudgetAndAdmissionSlot) {
    config::paimon_rust_writer_max_concurrency = 1;
}

TEST_F(FfiPaimonWriteBackendTest, FailedOpenReturnsBudgetAndAdmissionSlot) {
    auto tracker = _state->query_mem_tracker();
    const auto before = tracker->consumption();
    {
        const auto charge = tracker->limit();
        tracker->consume(charge);
        Defer release([&] { tracker->release(charge); });
        RuntimeProfile rejected_profile {"rejected-query-budget"};
        FfiPaimonWriteBackend rejected;
        auto status = rejected.open(_sink, _state.get(), &rejected_profile);
        EXPECT_TRUE(status.is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) << status;
        ASSERT_TRUE(rejected.close().ok());
    }
    EXPECT_EQ(tracker->consumption(), before);
    {
        // Fail after admission has charged the budget and created native resources.
        auto invalid_sink = _sink;
        invalid_sink.table_desc.__set_schema_json("{");
        RuntimeProfile invalid_profile {"invalid-schema"};
        FfiPaimonWriteBackend rejected;
        EXPECT_FALSE(rejected.open(invalid_sink, _state.get(), &invalid_profile).ok());
        ASSERT_TRUE(rejected.close().ok());
        EXPECT_EQ(tracker->consumption(), before);
    }
    ASSERT_TRUE(open().ok());
}

} // namespace doris
