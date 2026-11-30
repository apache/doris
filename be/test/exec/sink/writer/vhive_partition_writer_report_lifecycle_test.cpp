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

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/config.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exec/sink/writer/vhive_partition_writer.h"
#include "format/transformer/vfile_format_transformer.h"
#include "io/fs/obj_storage_file_system.h"
#include "io/fs/obj_storage_file_writer.h"
#include "runtime/exec_env.h"
#include "testutil/mock/mock_runtime_state.h"
#include "util/defer_op.h"

namespace doris {
namespace {

class RecordingObjStorageClient final : public io::ObjStorageClient {
public:
    io::ObjStorageUploadResult create_multipart_upload(const io::ObjStoragePath&) override {
        return {.resp = io::ObjStorageResponse::OK(), .upload_id = "upload-id"};
    }

    io::ObjStorageResponse put_object(const io::ObjStoragePath&, std::string_view) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageUploadResult upload_part(const io::ObjStoragePath&, const std::string&,
                                           std::string_view, int) override {
        return {.resp = io::ObjStorageResponse::OK(), .etag = "etag"};
    }

    io::ObjStorageResponse complete_multipart_upload(
            const io::ObjStoragePath&, const std::string&,
            const std::vector<io::ObjStorageCompletedPart>&) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageHeadResult head_object(const io::ObjStoragePath&) override {
        return {.resp = io::ObjStorageResponse::OK(), .file_size = 0};
    }

    io::ObjStorageResponse get_object(const io::ObjStoragePath&, void*, size_t, size_t,
                                      size_t*) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageResponse delete_objects(const io::ObjStoragePath&,
                                          std::vector<std::string>) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageResponse delete_object(const io::ObjStoragePath&) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageCapabilities capabilities() const override { return {}; }

    std::string generate_presigned_url(const io::ObjStoragePath&, int64_t) override { return {}; }

    io::ObjStorageResponse get_lifecycle(const std::string&, int64_t*) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageResponse check_versioning(const std::string&) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageResponse abort_multipart_upload(const io::ObjStoragePath&,
                                                  const std::string&) override {
        return io::ObjStorageResponse::OK();
    }

protected:
    io::ObjStorageListPageResult list_objects_page(const io::ObjStoragePath&,
                                                   std::string_view) override {
        return {.resp = io::ObjStorageResponse::OK()};
    }
};

class FixedLengthTransformer final : public VFileFormatTransformer {
public:
    explicit FixedLengthTransformer(const VExprContextSPtrs& output_exprs)
            : VFileFormatTransformer(nullptr, output_exprs, false) {}

    Status open() override { return Status::OK(); }
    Status write(const Block&) override { return Status::OK(); }
    Status close() override { return Status::OK(); }
    int64_t written_len() override { return 64; }
};

std::unique_ptr<VHivePartitionWriter> create_closed_hive_writer(
        RuntimeState* state, const VExprContextSPtrs& output_exprs,
        const std::shared_ptr<RecordingObjStorageClient>& client,
        ObjStorageClientConfig config = AwsObjStorageConfig {}, std::string staged_block_id = {}) {
    THiveTableSink hive_sink;
    TDataSink sink;
    sink.__set_type(TDataSinkType::HIVE_TABLE_SINK);
    sink.__set_hive_table_sink(hive_sink);
    VHivePartitionWriter::WriteInfo write_info {.write_path = "s3://bucket/staging",
                                                .original_write_path = "s3://bucket/table",
                                                .target_path = "s3://bucket/table",
                                                .file_type = TFileType::FILE_S3,
                                                .broker_addresses = {}};
    static const std::map<std::string, std::string> hadoop_conf;
    auto writer = std::make_unique<VHivePartitionWriter>(
            sink, "", TUpdateMode::APPEND, output_exprs, std::vector<std::string> {},
            std::move(write_info), "part", 0, TFileFormatType::FORMAT_PARQUET,
            TFileCompressType::PLAIN, nullptr, hadoop_conf);

    auto holder = std::make_shared<io::ObjStorageClientHolder>(std::move(config));
    holder->_client = client;
    const bool saved_enable_file_cache = config::enable_file_cache;
    Defer restore_file_cache {[&] { config::enable_file_cache = saved_enable_file_cache; }};
    config::enable_file_cache = false;

    io::FileWriterOptions options {.used_by_s3_committer = true};
    // No file cache is registered in this test, so keep the writer from looking one up.
    const bool old_enable_file_cache = config::enable_file_cache;
    config::enable_file_cache = false;
    auto file_writer = std::make_unique<io::ObjStorageFileWriter>(holder, "bucket",
                                                                  "table/part.parquet", &options);
    config::enable_file_cache = old_enable_file_cache;
    file_writer->_upload_id = "upload-id";
    if (!staged_block_id.empty()) {
        file_writer->_completed_parts.push_back(
                {.part_num = 1, .etag = std::move(staged_block_id)});
    }
    file_writer->_state = io::FileWriter::State::CLOSED;
    writer->_file_writer = std::move(file_writer);
    writer->_file_format_transformer = std::make_unique<FixedLengthTransformer>(output_exprs);
    writer->_state = state;
    EXPECT_TRUE(writer->close(Status::OK()).ok());
    return writer;
}

std::shared_ptr<PipelineFragmentContext> create_fragment_context(TUniqueId query_id) {
    auto query_ctx = MockQueryContext::create(query_id);
    return std::make_shared<PipelineFragmentContext>(query_id, TPipelineFragmentParams(), query_ctx,
                                                     ExecEnv::GetInstance(),
                                                     [](RuntimeState*, Status*) {});
}

ReportStatusRequest report_request(RuntimeState* state, bool done) {
    TNetworkAddress address;
    address.hostname = "external";
    return {.status = Status::OK(),
            .runtime_states = {},
            .done = done,
            .coord_addr = address,
            .query_id = TUniqueId(),
            .fragment_id = 0,
            .fragment_instance_id = TUniqueId(),
            .backend_num = 0,
            .runtime_state = state,
            .load_error_url = "",
            .first_error_msg = "",
            .cancel_fn = [](const Status&) {}};
}

} // namespace

TEST(VHivePartitionWriterReportLifecycleTest,
     PeriodicReportDefersMetadataAndFinalReportTransfersUploadIdentity) {
    MockRuntimeState state;
    VExprContextSPtrs output_exprs;
    auto client = std::make_shared<RecordingObjStorageClient>();
    auto writer = create_closed_hive_writer(&state, output_exprs, client);
    auto context = create_fragment_context(TUniqueId());

    TReportExecStatusParams periodic_params;
    auto periodic_request = report_request(&state, false);
    context->_append_external_file_commit_data(periodic_request, &periodic_params);

    EXPECT_FALSE(periodic_params.__isset.hive_partition_updates);

    TReportExecStatusParams final_params;
    auto final_request = report_request(&state, true);
    context->_append_external_file_commit_data(final_request, &final_params);
    ASSERT_TRUE(final_params.__isset.hive_partition_updates);
    ASSERT_EQ(1, final_params.hive_partition_updates.size());
    ASSERT_TRUE(final_params.hive_partition_updates[0].__isset.s3_mpu_pending_uploads);
    ASSERT_EQ(1, final_params.hive_partition_updates[0].s3_mpu_pending_uploads.size());
    const auto& pending_upload = final_params.hive_partition_updates[0].s3_mpu_pending_uploads[0];
    EXPECT_EQ("bucket", pending_upload.bucket);
    EXPECT_EQ("table/part.parquet", pending_upload.key);
    EXPECT_EQ("upload-id", pending_upload.upload_id);
}

TEST(VHivePartitionWriterReportLifecycleTest, AzureFinalReportCarriesExactBlockIdentity) {
    MockRuntimeState state;
    VExprContextSPtrs output_exprs;
    auto client = std::make_shared<RecordingObjStorageClient>();
    AzureObjStorageConfig config;
    auto writer = create_closed_hive_writer(&state, output_exprs, client, std::move(config),
                                            "exact-block-id");
    auto context = create_fragment_context(TUniqueId());
    auto final_request = report_request(&state, true);
    TReportExecStatusParams final_params;

    context->_append_external_file_commit_data(final_request, &final_params);

    ASSERT_TRUE(final_params.__isset.hive_partition_updates);
    ASSERT_EQ(1, final_params.hive_partition_updates.size());
    const auto& pending_uploads = final_params.hive_partition_updates[0].s3_mpu_pending_uploads;
    ASSERT_EQ(1, pending_uploads.size());
    EXPECT_EQ("upload-id", pending_uploads[0].upload_id);
    EXPECT_EQ("exact-block-id", pending_uploads[0].etags.at(1));
}

} // namespace doris
