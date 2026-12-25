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
#include <rapidjson/document.h>

#include <avro/Compiler.hh>
#include <avro/DataFile.hh>
#include <avro/Generic.hh>
#include <fstream>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "cloud/cloud_stream_load_executor.h"
#include "cloud/config.h"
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
#include "testutil/test_config.h"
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

DORIS_TEST_CONFIG(StreamLoadTest, JsonBodySizeLimitPlusOneErrorIncludesExactBytes) {
    config::streaming_load_json_max_mb = 100;
}

TEST_F(StreamLoadTest, JsonBodySizeLimitPlusOneErrorIncludesExactBytes) {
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

DORIS_TEST_CONFIG(StreamLoadTest, CsvBodySizeLimitPlusOneErrorIncludesExactBytes) {
    config::streaming_load_max_mb = 100;
}

TEST_F(StreamLoadTest, CsvBodySizeLimitPlusOneErrorIncludesExactBytes) {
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

DORIS_TEST_CONFIG(StreamLoadTest, HttpStreamBodySizeLimitPlusOneErrorIncludesExactBytes) {
    config::streaming_load_max_mb = 100;
}

TEST_F(StreamLoadTest, HttpStreamBodySizeLimitPlusOneErrorIncludesExactBytes) {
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

TEST_F(StreamLoadTest, ChunkedLoadKeepsLabelUnlessGroupCommitIsUsed) {
    auto label_after_group_commit_check = [](const std::string& group_commit,
                                             bool two_phase_commit) {
        auto* evhttp_req = evhttp_request_new(nullptr, nullptr);
        HttpRequest req(evhttp_req);
        req.set_header(HttpHeaders::TRANSFER_ENCODING, "chunked");
        req.set_header(HTTP_GROUP_COMMIT, group_commit);

        StreamLoadAction action(nullptr);
        auto ctx = std::make_shared<StreamLoadContext>(nullptr);
        ctx->label = "chunked_label";
        ctx->two_phase_commit = two_phase_commit;
        auto status = action._handle_group_commit(&req, ctx);
        EXPECT_TRUE(status.ok()) << status;
        evhttp_request_free(evhttp_req);
        return ctx->label;
    };

    EXPECT_EQ(label_after_group_commit_check("", true), "chunked_label");
    EXPECT_EQ(label_after_group_commit_check("", false), "chunked_label");
    EXPECT_EQ(label_after_group_commit_check("sync_mode", true), "chunked_label");
    EXPECT_EQ(label_after_group_commit_check("sync_mode", false), "");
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

    EXPECT_TRUE(ctx->status.status().is<ErrorCode::INVALID_ARGUMENT>());
    // ctx carries no ExecEnv, so detach it before ~HttpRequest calls free_handler_ctx()
    req.set_handler_ctx(nullptr);
    evhttp_request_free(evhttp_req);
}
TEST_F(StreamLoadTest, HandleSuccessDoesNotOverwriteCompletionFailure) {
    class CompletingSink : public MessageBodySink {
    public:
        CompletingSink(StreamLoadAction* action, HttpRequest* req) : _action(action), _req(req) {}
        Status append(const char*, size_t) override { return Status::OK(); }
        Status finish() override {
            // The fragment finishes on another thread while handle() is still in finish().
            std::thread completion([&] {
                _action->_on_finish(
                        std::static_pointer_cast<StreamLoadContext>(_req->handler_ctx()), _req);
            });
            completion.join();
            return Status::OK();
        }

    private:
        StreamLoadAction* _action;
        HttpRequest* _req;
    };

    auto* evhttp_req = evhttp_request_new(nullptr, nullptr);
    HttpRequest req(evhttp_req);
    StreamLoadAction action(ExecEnv::GetInstance());
    auto ctx = StreamLoadContext::create_shared(ExecEnv::GetInstance());
    ctx->use_streaming = true;
    ctx->_finish_send_reply = true; // This test exercises state publication, not HTTP I/O.
    ctx->load_status_promise.set_value(Status::DataQualityError("invalid input row"));
    ctx->body_sink = std::make_shared<CompletingSink>(&action, &req);
    req.set_handler(&action);
    req.set_handler_ctx(ctx);
    Defer cleanup {[&] {
        req.set_handler_ctx(nullptr);
        evhttp_request_free(evhttp_req);
    }};

    action.handle(&req);
    EXPECT_TRUE(ctx->status.status().is<ErrorCode::DATA_QUALITY_ERROR>());
    EXPECT_EQ(ctx->status.status().msg(), "invalid input row");
    rapidjson::Document document;
    document.Parse(ctx->to_json().c_str());
    ASSERT_FALSE(document.HasParseError());
    EXPECT_STREQ(document["Status"].GetString(), "Fail");
    EXPECT_NE(std::string(document["Message"].GetString()).find("invalid input row"),
              std::string::npos);
}

class CloudStreamLoadStatusTest : public testing::Test {
protected:
    class FinishedSink : public MessageBodySink {
    public:
        Status append(const char*, size_t) override { return Status::OK(); }
    };

    void SetUp() override {
        _saved_executor = std::move(_env->_stream_load_executor);
        _env->set_stream_load_executor(CloudStreamLoadExecutor::create_unique(_env));
        _sync_was_enabled = _sync->get_enable();
        _sync->set_call_back("StreamLoadExecutor::commit_txn::result", [this](auto&& args) {
            ASSERT_LT(_attempts, _results.size());
            auto* result = try_any_cast<TLoadTxnCommitResult*>(args.at(0));
            _results[_attempts++].to_thrift(&result->status);
        });
        _sync->enable_processing();
        reset_context();
    }

    void TearDown() override {
        // Do not issue a real rollback for simulated FE results, even after a fatal assertion.
        _ctx->need_rollback = false;
        _ctx.reset();
        _sync->clear_call_back("StreamLoadExecutor::commit_txn::result");
        if (!_sync_was_enabled) {
            _sync->disable_processing();
        }
        _env->set_stream_load_executor(std::move(_saved_executor));
    }

    void reset_context() {
        _ctx = StreamLoadContext::create_shared(_env);
        _ctx->put_result.__isset.pipeline_params = true;
        _ctx->put_result.pipeline_params.__set_is_mow_table(true);
        _ctx->body_sink = std::make_shared<FinishedSink>();
        _ctx->load_status_promise.set_value(Status::OK());
        _ctx->_finish_send_reply = true;
        _attempts = 0;
    }

    void finish_http_load(bool sql_http_stream) {
        if (sql_http_stream) {
            HttpStreamAction action(_env);
            // Exercise the synchronous handler's completion path without socket I/O.
            _ctx->status.update(action._handle(nullptr, _ctx));
        } else {
            StreamLoadAction action(_env);
            // _finish_send_reply skips socket I/O after the real async completion path.
            action._on_finish(_ctx, nullptr);
        }
    }

    ExecEnv* _env = ExecEnv::GetInstance();
    SyncPoint* _sync = SyncPoint::get_instance();
    std::unique_ptr<StreamLoadExecutor> _saved_executor;
    std::shared_ptr<StreamLoadContext> _ctx;
    bool _sync_was_enabled = false;
    std::vector<Status> _results;
    size_t _attempts = 0;
};

DORIS_TEST_SUITE_CONFIG(CloudStreamLoadStatusTest) {
    config::mow_stream_load_commit_retry_times = 2;
}

TEST_F(CloudStreamLoadStatusTest, HttpCompletionRecoversAfterCommitRetry) {
    for (bool sql_http_stream : {false, true}) {
        SCOPED_TRACE(sql_http_stream ? "HttpStreamAction" : "StreamLoadAction");
        reset_context();
        _ctx->need_rollback = true;
        _results = {Status::Error<ErrorCode::DELETE_BITMAP_LOCK_ERROR, false>("retryable lock"),
                    Status::OK()};

        ASSERT_NO_FATAL_FAILURE(finish_http_load(sql_http_stream));

        EXPECT_EQ(_attempts, 2);
        EXPECT_FALSE(_ctx->need_rollback);
        EXPECT_TRUE(_ctx->status.ok()) << _ctx->status.status();
        rapidjson::Document document;
        document.Parse(_ctx->to_json().c_str());
        ASSERT_FALSE(document.HasParseError());
        EXPECT_STREQ(document["Status"].GetString(), "Success");
        EXPECT_STREQ(document["Message"].GetString(), "OK");
    }
}

TEST_F(CloudStreamLoadStatusTest, HttpCompletionReportsFinalCommitFailure) {
    for (bool sql_http_stream : {false, true}) {
        SCOPED_TRACE(sql_http_stream ? "HttpStreamAction" : "StreamLoadAction");
        reset_context();
        _results = {Status::Error<ErrorCode::DELETE_BITMAP_LOCK_ERROR, false>("retryable lock"),
                    Status::InternalError<false>("final commit failure")};

        ASSERT_NO_FATAL_FAILURE(finish_http_load(sql_http_stream));

        EXPECT_EQ(_attempts, 2);
        const auto status = _ctx->status.status();
        // FE results include the Thrift message decoration before they reach ctx->status.
        const auto expected_status = Status::create<false>(_results.back().to_thrift());
        EXPECT_EQ(status.code(), _results.back().code());
        EXPECT_EQ(status.msg(), expected_status.msg());
        rapidjson::Document document;
        document.Parse(_ctx->to_json().c_str());
        ASSERT_FALSE(document.HasParseError());
        EXPECT_STREQ(document["Status"].GetString(), "Fail");
        EXPECT_NE(std::string(document["Message"].GetString()).find("final commit failure"),
                  std::string::npos);
    }
}

TEST_F(CloudStreamLoadStatusTest, ExhaustedRetriesKeepFinalLockError) {
    _results = {Status::Error<ErrorCode::DELETE_BITMAP_LOCK_ERROR, false>("first lock error"),
                Status::Error<ErrorCode::DELETE_BITMAP_LOCK_ERROR, false>("final lock error")};
    _ctx->need_rollback = true;

    const auto result = _env->stream_load_executor()->commit_txn(_ctx.get());

    EXPECT_EQ(_attempts, 2);
    EXPECT_TRUE(result.is<ErrorCode::DELETE_BITMAP_LOCK_ERROR>());
    EXPECT_TRUE(_ctx->need_rollback);
    const auto expected_status = Status::create<false>(_results.back().to_thrift());
    EXPECT_EQ(result.msg(), expected_status.msg());
    EXPECT_EQ(_ctx->status.status().code(), result.code());
    EXPECT_EQ(_ctx->status.status().msg(), expected_status.msg());
}

TEST_F(CloudStreamLoadStatusTest, CommitRetryPreservesUnrelatedTerminalFailure) {
    _results = {Status::Error<ErrorCode::DELETE_BITMAP_LOCK_ERROR, false>("retryable lock"),
                Status::OK()};
    _ctx->status.update(Status::DataQualityError("invalid input row"));

    const auto result = _env->stream_load_executor()->commit_txn(_ctx.get());

    EXPECT_TRUE(result.ok()) << result;
    EXPECT_EQ(_attempts, 2);
    EXPECT_TRUE(_ctx->status.status().is<ErrorCode::DATA_QUALITY_ERROR>());
    EXPECT_EQ(_ctx->status.status().msg(), "invalid input row");
}

} // namespace doris
