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

#include "service/http/action/rotate_http_token_action.h"

#include <gtest/gtest.h>
#include <rapidjson/document.h>
#include <unistd.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <map>
#include <string>
#include <thread>
#include <vector>

#include "common/config.h"
#include "cpp/sync_point.h"
#include "service/http/action/compaction_profile_action.h"
#include "service/http/ev_http_server.h"
#include "service/http/http_client.h"
#include "service/http/http_headers.h"
#include "service/http/http_token_manager.h"
#include "util/defer_op.h"

namespace doris {

namespace {

void write_text_file(const std::filesystem::path& path, const std::string& content) {
    std::ofstream out(path, std::ios::trunc);
    ASSERT_TRUE(out.is_open()) << path;
    out << content;
}

struct HttpReply {
    long status_code = 0;
    std::string body;
};

HttpReply send_http_request(int port, HttpMethod method, const std::string& path_and_query,
                            const std::string& auth_header = "", const std::string& payload = "") {
    HttpClient client;
    EXPECT_TRUE(
            client.init("http://127.0.0.1:" + std::to_string(port) + path_and_query, false).ok());
    client.set_method(method);
    client.set_timeout_ms(5000);
    if (!auth_header.empty()) {
        client.set_header(HttpHeaders::AUTHORIZATION, auth_header);
    }
    std::string resp;
    Status st = (method == HttpMethod::POST) ? client.execute_post_request(payload, &resp)
                                             : client.execute(&resp);
    EXPECT_TRUE(st.ok()) << st.to_string();
    return {.status_code = client.get_http_status(), .body = std::move(resp)};
}

std::string parse_expire_at(const std::string& body) {
    rapidjson::Document d;
    EXPECT_FALSE(d.Parse(body.c_str()).HasParseError()) << body;
    return d.HasMember("previous_expire_at_ms") ? d["previous_expire_at_ms"].GetString() : "";
}

} // namespace

TEST(RotateHttpTokenActionTest, RotateHttpTokenLifecycleAuthAndFailures) {
    auto temp_dir = std::filesystem::temp_directory_path() /
                    ("be_rotate_http_token_" + std::to_string(::getpid()));
    std::filesystem::create_directories(temp_dir);
    auto base_conf = temp_dir / "be.conf";
    auto custom_conf = temp_dir / "be_custom.conf";

    std::string old_base_path = config::get_base_conf_path();
    std::string old_custom_path = config::get_custom_conf_path();
    std::string old_token = config::http_token;
    bool old_all_auth = config::enable_all_http_auth;
    int32_t old_be_port = config::be_port;
    auto* old_full_conf_map = config::full_conf_map;
    std::map<std::string, std::string> local_conf_map;
    if (config::full_conf_map == nullptr) {
        config::full_conf_map = &local_conf_map;
    }

    Defer restore {[&]() {
        config::set_base_conf_path(old_base_path);
        config::set_custom_conf_path(old_custom_path);
        config::http_token = old_token;
        config::enable_all_http_auth = old_all_auth;
        config::be_port = old_be_port;
        config::full_conf_map = old_full_conf_map;
        HttpTokenManager::instance().reset_for_test(old_token);
        std::error_code ec;
        std::filesystem::remove_all(temp_dir, ec);
    }};

    // A failed startup conversion must identify the field without printing its value.
    write_text_file(custom_conf, "http_token = private-prefix-${\n");
    testing::internal::CaptureStderr();
    EXPECT_FALSE(config::init(custom_conf.c_str(), false, true, false));
    const auto error = testing::internal::GetCapturedStderr();
    EXPECT_NE(error.find("http_token"), std::string::npos);
    EXPECT_EQ(error.find("private-prefix"), std::string::npos);
    std::filesystem::remove(custom_conf);

    write_text_file(base_conf, "http_token = token-A\n");
    config::set_base_conf_path(base_conf.string());
    config::set_custom_conf_path(custom_conf.string());
    config::http_token = "token-A";
    HttpTokenManager::instance().reset_for_test("token-A");

    std::atomic<int64_t> fake_now_ms {1700000000000LL};
    auto* sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard sp_guard;
    sp->set_call_back(
            "HttpTokenManager::now_ms",
            [&](auto&& args) { *try_any_cast<int64_t*>(args[0]) = fake_now_ms.load(); }, &sp_guard);
    sp->enable_processing();
    Defer disable_sp {[&]() { sp->disable_processing(); }};

    RotateHttpTokenAction rotate_token_action;
    CompactionProfileAction profile(nullptr, TPrivilegeHier::GLOBAL, TPrivilegeType::ADMIN);
    EvHttpServer server {0};
    ASSERT_TRUE(server.register_handler(HttpMethod::GET, "/api/compaction/profile", &profile));
    ASSERT_TRUE(server.register_handler(HttpMethod::POST, "/api/rotate_http_token",
                                        &rotate_token_action));
    server.start();
    int port = server.get_real_port();
    ASSERT_GT(port, 0);

    // Idempotent retry before any rotation: OK, no previous_expire_at_ms, no plaintext echo.
    auto noop = send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-A");
    ASSERT_EQ(noop.status_code, 200) << noop.body;
    EXPECT_EQ(parse_expire_at(noop.body), "");
    EXPECT_EQ(noop.body.find("token-A"), std::string::npos);

    write_text_file(base_conf, "http_token = token-base\nbe_port = 19999\n");
    write_text_file(custom_conf, "http_token = token-B\n");

    // Auth rejections (enable_all_http_auth=false, Basic/Bearer header without ?token=, wrong/new).
    config::enable_all_http_auth = false;
    EXPECT_EQ(send_http_request(port, HttpMethod::POST, "/api/rotate_http_token", "Basic cm9vdDo=")
                      .status_code,
              403);
    EXPECT_EQ(send_http_request(port, HttpMethod::POST, "/api/rotate_http_token", "Bearer token-A")
                      .status_code,
              403);
    EXPECT_EQ(
            send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=").status_code,
            403);
    EXPECT_EQ(send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-B")
                      .status_code,
              403);
    EXPECT_NE(send_http_request(port, HttpMethod::GET, "/api/rotate_http_token?token=token-A")
                      .status_code,
              200);

    // Invalid grace_period_seconds / JSON body rejected with 400 without mutating state.
    for (const auto* bad : {"-1", "1.5", R"("60")", "null", "true", "9223372036854776"}) {
        EXPECT_EQ(send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-A",
                                    "", std::string(R"({"grace_period_seconds":)") + bad + "}")
                          .status_code,
                  400)
                << bad;
    }
    EXPECT_EQ(send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-A", "",
                                "not-json")
                      .status_code,
              400);
    EXPECT_FALSE(HttpTokenManager::instance().verify("token-B"));

    // Rotate A -> B: default 10,800s grace, custom override, unrelated config untouched.
    const int64_t expected_deadline = fake_now_ms.load() + HttpTokenManager::kDefaultGracePeriodMs;
    auto rot = send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-A");
    ASSERT_EQ(rot.status_code, 200) << rot.body;
    EXPECT_EQ(parse_expire_at(rot.body), std::to_string(expected_deadline));
    EXPECT_EQ(rot.body.find("token-B"), std::string::npos);
    EXPECT_EQ(config::be_port, old_be_port);
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-A"));
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-B"));
    EXPECT_FALSE(HttpTokenManager::instance().verify("token-base"));

    // Generic config update blocked and get_config_info masks http_token.
    EXPECT_FALSE(config::set_config("http_token", "bypassed").ok());
    bool found_masked = false;
    for (const auto& row : config::get_config_info()) {
        if (!row.empty() && row[0] == "http_token") {
            EXPECT_EQ(row[2], "******");
            found_masked = true;
        }
    }
    EXPECT_TRUE(found_masked);

    // Idempotent retry preserves deadline; exact expiry boundary for A.
    fake_now_ms.fetch_add(1000 * 1000);
    auto retry = send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-B",
                                   "", R"({"grace_period_seconds":0})");
    ASSERT_EQ(retry.status_code, 200);
    EXPECT_EQ(retry.body, rot.body);

    fake_now_ms.store(expected_deadline - 1);
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-A"));
    auto get_profile = [&](const std::string& token) {
        return send_http_request(port, HttpMethod::GET,
                                 "/api/compaction/profile?top_n=1&token=" + token);
    };
    EXPECT_EQ(get_profile("token-A").status_code, 200);
    EXPECT_EQ(get_profile("token-B").status_code, 200);
    fake_now_ms.store(expected_deadline);
    EXPECT_EQ(get_profile("token-A").status_code, 403);
    EXPECT_EQ(get_profile("token-B").status_code, 200);
    EXPECT_FALSE(HttpTokenManager::instance().verify("token-A"));

    // Rotate B -> C (60s), slide C -> D (30s) during active grace (evicts B), then D -> E (0s).
    write_text_file(custom_conf, "http_token = token-C\n");
    const int64_t custom_deadline = expected_deadline + 60 * 1000;
    auto c_reply = send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-B",
                                     "", R"({"grace_period_seconds":60})");
    ASSERT_EQ(c_reply.status_code, 200);
    EXPECT_EQ(parse_expire_at(c_reply.body), std::to_string(custom_deadline));

    fake_now_ms.store(custom_deadline - 1);
    write_text_file(custom_conf, "http_token = token-D\n");
    const int64_t slide_deadline = (custom_deadline - 1) + 30 * 1000;
    auto d_reply = send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-C",
                                     "", R"({"grace_period_seconds":30})");
    ASSERT_EQ(d_reply.status_code, 200);
    EXPECT_EQ(parse_expire_at(d_reply.body), std::to_string(slide_deadline));
    EXPECT_FALSE(HttpTokenManager::instance().verify("token-B"));
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-C"));
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-D"));

    write_text_file(custom_conf, "http_token = token-E\n");
    auto z_reply = send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-D",
                                     "", R"({"grace_period_seconds":0})");
    ASSERT_EQ(z_reply.status_code, 200);
    EXPECT_EQ(parse_expire_at(z_reply.body), std::to_string(custom_deadline - 1));
    EXPECT_FALSE(HttpTokenManager::instance().verify("token-C"));
    EXPECT_FALSE(HttpTokenManager::instance().verify("token-D"));
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-E"));

    // A valid override cannot hide an invalid base token at startup or on reload.
    write_text_file(base_conf, "http_token = ${\n");
    write_text_file(custom_conf, "http_token = token-F\n");
    EXPECT_EQ(send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-E")
                      .status_code,
              500);
    EXPECT_FALSE(HttpTokenManager::instance().verify("token-F"));
    write_text_file(base_conf, "http_token = token-base\n");

    // Empty config -> 400; unreadable directory -> 500; unconfigured empty runtime token -> 403.
    fake_now_ms.fetch_add(30 * 1000);
    write_text_file(custom_conf, "http_token =\n");
    EXPECT_EQ(send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-E")
                      .status_code,
              400);
    std::filesystem::remove(custom_conf);
    std::filesystem::create_directory(custom_conf);
    EXPECT_EQ(send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-E")
                      .status_code,
              500);
    std::filesystem::remove(custom_conf);
    EXPECT_TRUE(HttpTokenManager::instance().verify("token-E"));

    HttpTokenManager::instance().reset_for_test("");
    EXPECT_EQ(send_http_request(port, HttpMethod::POST, "/api/rotate_http_token?token=token-E")
                      .status_code,
              403);

    // Concurrent verify() + rotate() safety.
    sp->disable_processing();
    write_text_file(base_conf, "http_token = token-F\n");
    HttpTokenManager::instance().reset_for_test("token-E");
    std::atomic<bool> stop {false};
    std::vector<std::thread> readers;
    for (int i = 0; i < 4; ++i) {
        readers.emplace_back([&]() {
            while (!stop.load()) {
                EXPECT_TRUE(HttpTokenManager::instance().verify("token-E") ||
                            HttpTokenManager::instance().verify("token-F"));
            }
        });
    }
    int64_t concurrent_expire = 0;
    EXPECT_TRUE(HttpTokenManager::instance().rotate(60, &concurrent_expire).ok());
    EXPECT_GT(concurrent_expire, 0);
    stop.store(true);
    for (auto& t : readers) {
        t.join();
    }
}

} // namespace doris
