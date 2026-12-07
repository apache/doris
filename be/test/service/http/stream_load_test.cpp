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

#include <memory>
#include <thread>

#include "common/config.h"
#include "common/utils.h"
#include "event2/buffer.h"
#include "event2/event.h"
#include "event2/http.h"
#include "event2/http_struct.h"
#include "evhttp.h"
#include "load/group_commit/wal/wal_manager.h"
#include "load/message_body_sink.h"
#include "load/stream_load/stream_load_context.h"
#include "load/stream_load/stream_load_executor.h"
#include "runtime/cluster_info.h"
#include "runtime/exec_env.h"
#include "service/http/action/http_stream.h"
#include "service/http/ev_http_server.h"
#include "service/http/http_channel.h"
#include "service/http/http_common.h"
#include "service/http/http_handler.h"
#include "service/http/http_handler_with_auth.h"
#include "service/http/http_headers.h"
#include "service/http/http_request.h"
#include "service/http/utils.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {

class StreamLoadTest : public testing::Test {
public:
    StreamLoadTest() = default;
    virtual ~StreamLoadTest() = default;
    void SetUp() override {}
    void TearDown() override { ExecEnv::GetInstance()->clear_wal_mgr(); }
};

void http_request_done_cb(struct evhttp_request* req, void* arg) {
    event_base_loopbreak((struct event_base*)arg);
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

} // namespace doris
