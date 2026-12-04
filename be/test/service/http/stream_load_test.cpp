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

#include "service/http/action/stream_load.h"

#include <gtest/gtest.h>

#include <avro/Compiler.hh>
#include <avro/DataFile.hh>
#include <avro/Generic.hh>
#include <fstream>
#include <memory>

#include "common/config.h"
#include "common/utils.h"
#include "core/block/block.h"
#include "cpp/sync_point.h"
#include "event2/buffer.h"
#include "event2/event.h"
#include "event2/http.h"
#include "event2/http_struct.h"
#include "evhttp.h"
#include "format_v2/avro/avro_reader.h"
#include "io/io_common.h"
#include "load/group_commit/wal/wal_manager.h"
#include "load/load_path_mgr.h"
#include "load/message_body_sink.h"
#include "load/stream_load/stream_load_context.h"
#include "load/stream_load/stream_load_executor.h"
#include "runtime/cluster_info.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "service/http/action/http_stream.h"
#include "service/http/ev_http_server.h"
#include "service/http/http_channel.h"
#include "service/http/http_common.h"
#include "service/http/http_handler.h"
#include "service/http/http_handler_with_auth.h"
#include "service/http/http_headers.h"
#include "service/http/http_request.h"
#include "service/http/utils.h"
#include "storage/options.h"
#include "testutil/scoped_temp_dir.h"
#include "util/defer_op.h"

namespace doris {

extern TStreamLoadPutResult k_stream_load_put_result;

class StreamLoadTest : public testing::Test {
public:
    StreamLoadTest() = default;
    virtual ~StreamLoadTest() = default;
    void SetUp() override {}
    void TearDown() override { ExecEnv::GetInstance()->clear_wal_mgr(); }

    void verify_known_length_upload(StreamLoadAction& action, HttpRequest& request,
                                    const std::shared_ptr<StreamLoadContext>& ctx,
                                    const std::string& bytes,
                                    const TStreamLoadPutRequest& captured) {
        // Known-length uploads must still publish the length supplied by Content-Length.
        ctx->is_chunked_transfer = false;
        ctx->body_bytes = bytes.size();
        request.set_header(HttpHeaders::TRANSFER_ENCODING, "");
        request.set_header(HttpHeaders::CONTENT_LENGTH, std::to_string(bytes.size()));
        const auto known_length = action._process_put(&request, ctx);
        ASSERT_TRUE(known_length.ok()) << known_length;
        EXPECT_EQ(captured.file_size, bytes.size());
        ASSERT_TRUE(ctx->body_sink->append(bytes.data(), bytes.size()).ok());
        EXPECT_TRUE(ctx->body_sink->finish().ok());
        ctx->body_sink.reset();
    }

    void verify_staged_avro_file(const TStreamLoadPutRequest& captured) {
        EXPECT_EQ(captured.fileType, TFileType::FILE_LOCAL);
        EXPECT_TRUE(captured.__isset.file_size);
        EXPECT_EQ(captured.file_size, -1);
        auto properties = std::make_shared<io::FileSystemProperties>();
        properties->system_type = TFileType::FILE_LOCAL;
        auto file = std::make_unique<io::FileDescription>();
        file->path = captured.path;
        // The FE planner copies this same sentinel into the file size AND the range size.
        file->file_size = captured.file_size;
        file->range_size = captured.file_size;
        file->range_start_offset = 0;
        RuntimeState state(TQueryOptions(), [] {
            TQueryGlobals globals;
            globals.__set_time_zone("UTC");
            return globals;
        }());
        RuntimeProfile profile("chunked_avro_load");
        io::FileReaderStats stats;
        auto io_context = std::make_shared<io::IOContext>();
        io_context->file_reader_stats = &stats;
        format::avro::AvroReader reader(properties, file, io_context, &profile, false, false);
        const auto initialized = reader.init(&state);
        ASSERT_TRUE(initialized.ok()) << initialized;
        std::vector<format::ColumnDefinition> columns;
        ASSERT_TRUE(reader.get_schema(&columns).ok());
        ASSERT_EQ(columns.size(), 1);
        auto scan = std::make_shared<format::FileScanRequest>();
        scan->local_positions.emplace(format::LocalColumnId(0), format::LocalIndex(0));
        scan->non_predicate_columns.push_back(format::LocalColumnIndex {.index = 0});
        ASSERT_TRUE(reader.open(scan).ok());
        Block block {{columns[0].type->create_column(), columns[0].type, columns[0].name}};
        size_t rows = 0;
        bool eof = false;
        const auto read = reader.get_block(&block, &rows, &eof);
        ASSERT_TRUE(read.ok()) << read;
        ASSERT_EQ(rows, 1);
        EXPECT_EQ(columns[0].type->to_string(*block.get_by_position(0).column, 0), "42");
        EXPECT_TRUE(reader.close().ok());
    }
};

void http_request_done_cb(struct evhttp_request* req, void* arg) {
    event_base_loopbreak((struct event_base*)arg);
}

TEST_F(StreamLoadTest, ChunkedAvroUploadResolvesItsCompletedSpoolSize) {
    test::ScopedTempDirectory temp("chunked_avro_load");
    auto* env = ExecEnv::GetInstance();
    auto* original_paths = env->_load_path_mgr;
    auto* original_cluster = env->cluster_info();
    auto original_stores = env->store_paths();
    auto original_result = k_stream_load_put_result;
    LoadPathMgr paths(env);
    ClusterInfo cluster;
    cluster.backend_id = 1;
    env->_load_path_mgr = &paths;
    env->set_cluster_info(&cluster);
    auto& stores = const_cast<std::vector<StorePath>&>(env->store_paths());
    stores = {StorePath(temp.path().string(), 1024)};
    Defer restore([&] {
        env->_load_path_mgr = original_paths;
        env->set_cluster_info(original_cluster);
        stores = std::move(original_stores);
        k_stream_load_put_result = std::move(original_result);
    });
    k_stream_load_put_result = TStreamLoadPutResult();
    k_stream_load_put_result.__isset.pipeline_params = true;
    auto* raw = evhttp_request_new(nullptr, nullptr);
    Defer free_request([&] { evhttp_request_free(raw); });
    HttpRequest request(raw);
    (*request.params())[HTTP_DB_KEY] = "test_db";
    (*request.params())[HTTP_TABLE_KEY] = "test_table";
    request.set_header(HttpHeaders::TRANSFER_ENCODING, "chunked");
    auto ctx = std::make_shared<StreamLoadContext>(env);
    ctx->format = TFileFormatType::FORMAT_AVRO;
    ctx->is_chunked_transfer = true;
    ctx->body_bytes = 0;
    TStreamLoadPutRequest captured;
    bool planned = false;
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "StreamLoadAction::_process_put::request",
            [&](auto&& args) {
                captured = *try_any_cast<TStreamLoadPutRequest*>(args[0]);
                planned = true;
            },
            &guard);
    sync->enable_processing();
    Defer disable([&] { sync->disable_processing(); });
    StreamLoadAction action(env);
    const auto planned_status = action._process_put(&request, ctx);
    ASSERT_TRUE(planned_status.ok()) << planned_status;
    ASSERT_TRUE(planned);
    const auto source = (temp.path() / "input.avro").string();
    const auto schema = ::avro::compileJsonSchemaFromString(
            R"({"type":"record","name":"r","fields":[{"name":"v","type":"long"}]})");
    {
        ::avro::DataFileWriter<::avro::GenericDatum> writer(source.c_str(), schema);
        ::avro::GenericDatum datum(schema);
        datum.value<::avro::GenericRecord>().fieldAt(0).value<int64_t>() = 42;
        writer.write(datum);
        writer.close();
    }
    std::ifstream input(source, std::ios::binary);
    const std::string bytes((std::istreambuf_iterator<char>(input)), {});
    ASSERT_FALSE(bytes.empty());
    ASSERT_TRUE(ctx->body_sink->append(bytes.data(), bytes.size()).ok());
    ASSERT_TRUE(ctx->body_sink->finish().ok());
    ctx->body_sink.reset();
    ASSERT_NO_FATAL_FAILURE(verify_staged_avro_file(captured));
    ASSERT_NO_FATAL_FAILURE(verify_known_length_upload(action, request, ctx, bytes, captured));
}

TEST_F(StreamLoadTest, WalPlanningFailurePreservesTokenForRetryAndRollback) {
    auto* env = ExecEnv::GetInstance();
    auto* original_cluster_info = env->cluster_info();
    ClusterInfo cluster_info;
    env->set_cluster_info(&cluster_info);
    Defer restore_cluster_info {[&] { env->set_cluster_info(original_cluster_info); }};
    auto ctx = std::make_shared<StreamLoadContext>(env);
    ctx->auth.user = "admin";
    ctx->auth.token = "internal-wal-token";
    ctx->sql_str = "insert into wal_replay select * from http_stream()";
    HttpStreamAction action(env);

    // No FE address: planning fails after constructing the request, before any RPC.
    EXPECT_FALSE(action.process_put(nullptr, ctx).ok());
    EXPECT_EQ("internal-wal-token", ctx->auth.token);
    EXPECT_FALSE(action.process_put(nullptr, ctx).ok());
    EXPECT_EQ("internal-wal-token", ctx->auth.token);

    TLoadTxnCommitRequest commit;
    StreamLoadExecutor executor(env);
    executor.get_commit_request(ctx.get(), commit);
    EXPECT_TRUE(commit.__isset.token);
    EXPECT_EQ("internal-wal-token", commit.token);
    EXPECT_FALSE(commit.__isset.auth_code);

    TLoadTxnRollbackRequest rollback;
    set_request_auth(&rollback, ctx->auth);
    EXPECT_TRUE(rollback.__isset.token);
    EXPECT_EQ(commit.token, rollback.token);
    EXPECT_FALSE(rollback.__isset.auth_code);
}

TEST_F(StreamLoadTest, TestHeader) {
    // 1G
    auto wal_mgr = WalManager::create_unique(ExecEnv::GetInstance(), config::group_commit_wal_path);
    static_cast<void>(wal_mgr->_wal_dirs_info->add("test_path_1", 1000, 0, 0));
    static_cast<void>(wal_mgr->_wal_dirs_info->add("test_path_2", 10000, 0, 0));
    static_cast<void>(wal_mgr->_wal_dirs_info->add("test_path_3", 100000, 0, 0));
    ExecEnv::GetInstance()->set_wal_mgr(std::move(wal_mgr));
    // 1. empty info
    {
        auto* evhttp_req = evhttp_request_new(nullptr, nullptr);
        HttpRequest req(evhttp_req);
        EXPECT_EQ(req.header(HttpHeaders::CONTENT_LENGTH).empty(), true);
        evhttp_request_free(evhttp_req);
    }

    // 2. chunked stream load whih group commit
    {
        //struct event_base* base = nullptr;
        char uri[] = "Http://127.0.0.1/test.txt";
        auto evhttp_req = evhttp_request_new(nullptr, nullptr);
        evhttp_req->type = EVHTTP_REQ_GET;
        evhttp_req->uri = uri;
        evhttp_req->uri_elems = evhttp_uri_parse(uri);
        evhttp_add_header(evhttp_req->input_headers, HTTP_GROUP_COMMIT.c_str(), "true");
        HttpRequest req(evhttp_req);
        req.init_from_evhttp();
        EXPECT_EQ(req.header(HttpHeaders::CONTENT_LENGTH).empty(), true);
        evhttp_uri_free(evhttp_req->uri_elems);
        evhttp_req->uri = nullptr;
        evhttp_req->uri_elems = nullptr;
        evhttp_request_free(evhttp_req);
    }

    // 3. small stream load whih group commit
    {
        char uri[] = "Http://127.0.0.1/test.txt";
        auto evhttp_req = evhttp_request_new(nullptr, nullptr);
        evhttp_req->type = EVHTTP_REQ_GET;
        evhttp_req->uri = uri;
        evhttp_req->uri_elems = evhttp_uri_parse(uri);
        evhttp_add_header(evhttp_req->input_headers, HTTP_GROUP_COMMIT.c_str(), "true");
        evhttp_add_header(evhttp_req->input_headers, HttpHeaders::CONTENT_LENGTH, "20000");
        HttpRequest req(evhttp_req);
        req.init_from_evhttp();
        EXPECT_EQ(req.header(HttpHeaders::CONTENT_LENGTH), "20000");
        EXPECT_EQ(load_size_smaller_than_wal_limit(20000), true);
        evhttp_uri_free(evhttp_req->uri_elems);
        evhttp_req->uri = nullptr;
        evhttp_req->uri_elems = nullptr;
        evhttp_request_free(evhttp_req);
    }

    // 4. large stream load whih group commit
    {
        char uri[] = "Http://127.0.0.1/test.txt";
        auto evhttp_req = evhttp_request_new(nullptr, nullptr);
        evhttp_req->type = EVHTTP_REQ_GET;
        evhttp_req->uri = uri;
        evhttp_req->uri_elems = evhttp_uri_parse(uri);
        evhttp_add_header(evhttp_req->input_headers, HTTP_GROUP_COMMIT.c_str(), "true");
        evhttp_add_header(evhttp_req->input_headers, HttpHeaders::CONTENT_LENGTH, "1073741824");
        HttpRequest req(evhttp_req);
        req.init_from_evhttp();
        EXPECT_EQ(req.header(HttpHeaders::CONTENT_LENGTH), "1073741824");
        EXPECT_EQ(load_size_smaller_than_wal_limit(1073741824), false);
        evhttp_uri_free(evhttp_req->uri_elems);
        evhttp_req->uri = nullptr;
        evhttp_req->uri_elems = nullptr;
        evhttp_request_free(evhttp_req);
    }
}

TEST_F(StreamLoadTest, JsonBodySizeLimitPlusOneErrorIncludesExactBytes) {
    const auto original_json_max_mb = config::streaming_load_json_max_mb;
    Defer restore_json_max_mb {
            [original_json_max_mb] { config::streaming_load_json_max_mb = original_json_max_mb; }};
    config::streaming_load_json_max_mb = 100;

    auto* evhttp_req = evhttp_request_new(nullptr, nullptr);
    HttpRequest req(evhttp_req);
    req.set_header(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    req.set_header(HTTP_FORMAT_KEY, "json");
    req.set_header(HttpHeaders::CONTENT_LENGTH, "104857601");

    StreamLoadAction action(nullptr);
    auto ctx = std::make_shared<StreamLoadContext>(nullptr);
    auto status = action._on_header(&req, ctx);

    EXPECT_TRUE(status.is<ErrorCode::EXCEEDED_LIMIT>());
    EXPECT_EQ(status.to_string_no_stack(),
              "[E-217]json body size 104857601 bytes (100.00 MiB) exceeds the limit of 104857600 "
              "bytes (100 MiB) set by BE's conf streaming_load_json_max_mb. Increase it if you "
              "are sure this load is reasonable");
    evhttp_request_free(evhttp_req);
}

TEST_F(StreamLoadTest, CsvBodySizeLimitPlusOneErrorIncludesExactBytes) {
    const auto original_max_mb = config::streaming_load_max_mb;
    Defer restore_max_mb {[original_max_mb] { config::streaming_load_max_mb = original_max_mb; }};
    config::streaming_load_max_mb = 100;

    auto* evhttp_req = evhttp_request_new(nullptr, nullptr);
    HttpRequest req(evhttp_req);
    req.set_header(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    req.set_header(HTTP_FORMAT_KEY, "csv");
    req.set_header(HttpHeaders::CONTENT_LENGTH, "104857601");

    StreamLoadAction action(nullptr);
    auto ctx = std::make_shared<StreamLoadContext>(nullptr);
    auto status = action._on_header(&req, ctx);

    EXPECT_TRUE(status.is<ErrorCode::EXCEEDED_LIMIT>());
    EXPECT_EQ(status.to_string_no_stack(),
              "[E-217]body size 104857601 bytes (100.00 MiB) exceeds the limit of 104857600 bytes "
              "(100 MiB) set by BE's conf streaming_load_max_mb. Increase it if you are sure this "
              "load is reasonable");
    evhttp_request_free(evhttp_req);
}

TEST_F(StreamLoadTest, HttpStreamBodySizeLimitPlusOneErrorIncludesExactBytes) {
    const auto original_max_mb = config::streaming_load_max_mb;
    Defer restore_max_mb {[original_max_mb] { config::streaming_load_max_mb = original_max_mb; }};
    config::streaming_load_max_mb = 100;

    auto* evhttp_req = evhttp_request_new(nullptr, nullptr);
    HttpRequest req(evhttp_req);
    req.set_header(HttpHeaders::AUTHORIZATION, "Basic cm9vdDo=");
    req.set_header(HttpHeaders::CONTENT_LENGTH, "104857601");

    HttpStreamAction action(nullptr);
    auto ctx = std::make_shared<StreamLoadContext>(nullptr);
    auto status = action._on_header(&req, ctx);

    EXPECT_TRUE(status.is<ErrorCode::EXCEEDED_LIMIT>());
    EXPECT_EQ(status.to_string_no_stack(),
              "[E-217]body size 104857601 bytes (100.00 MiB) exceeds the limit of 104857600 bytes "
              "(100 MiB) set by BE config `streaming_load_max_mb`. Increase it if you are sure "
              "this load is reasonable");
    evhttp_request_free(evhttp_req);
}

// A malformed Content-Length used to escape as an exception from the libevent header
// callback and take the whole BE process down.
TEST_F(StreamLoadTest, HttpStreamMalformedContentLengthIsRejected) {
    for (const auto* content_length : {"not_a_number", "9223372036854775808"}) {
        auto* evhttp_req = evhttp_request_new(nullptr, nullptr);
        HttpRequest req(evhttp_req);
        req.set_header(HTTP_GROUP_COMMIT, "async_mode");
        req.set_header(HttpHeaders::CONTENT_LENGTH, content_length);

        HttpStreamAction action(nullptr);
        auto ctx = std::make_shared<StreamLoadContext>(nullptr);
        auto status = action._handle_group_commit(&req, ctx);

        EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << content_length;
        evhttp_request_free(evhttp_req);
    }
}

TEST_F(StreamLoadTest, HttpStreamMalformedWalIdIsRejected) {
    auto* evhttp_req = evhttp_request_new(nullptr, nullptr);
    HttpRequest req(evhttp_req);
    req.set_header(HTTP_WAL_ID_KY, "not_a_number");

    HttpStreamAction action(nullptr);
    auto ctx = std::make_shared<StreamLoadContext>(nullptr);
    req.set_handler(&action);
    req.set_handler_ctx(ctx);

    action.on_chunk_data(&req);

    EXPECT_TRUE(ctx->status.is<ErrorCode::INVALID_ARGUMENT>());
    // ctx carries no ExecEnv, so detach it before ~HttpRequest calls free_handler_ctx()
    req.set_handler_ctx(nullptr);
    evhttp_request_free(evhttp_req);
}
} // namespace doris
