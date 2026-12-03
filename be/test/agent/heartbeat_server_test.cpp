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

#include "agent/heartbeat_server.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "common/config.h"
#include "runtime/cluster_info.h"
#include "runtime/exec_env.h"
#include "storage/storage_engine.h"
#include "util/defer_op.h"

namespace doris {

class HeartbeatLogSink : public google::LogSink {
public:
    void send(google::LogSeverity /*severity*/, const char* /*full_filename*/,
              const char* /*base_filename*/, int /*line*/, const google::LogMessageTime& /*time*/,
              const char* message, std::size_t message_len) override {
        messages.append(message, message_len);
    }

    std::string messages;
};

TEST(HeartbeatServerTest, DoesNotExposeTokens) {
    ExecEnv::GetInstance()->set_storage_engine(std::make_unique<StorageEngine>(EngineOptions {}));
    Defer reset_engine([] { ExecEnv::GetInstance()->set_storage_engine(nullptr); });
    ClusterInfo cluster;
    cluster.cluster_id = 7;
    HeartbeatServer server(&cluster);
    TMasterInfo master;
    master.__set_cluster_id(7);
    master.__set_epoch(10);
    TNetworkAddress address;
    address.__set_hostname("master-a");
    address.__set_port(9020);
    master.__set_network_address(address);
    master.__set_token("heartbeat_cluster_secret");

    HeartbeatLogSink log_sink;
    google::AddLogSink(&log_sink);
    Defer remove_log_sink([&] { google::RemoveLogSink(&log_sink); });

    THeartbeatResult result;
    for (const auto* token :
         {"heartbeat_auth_secret_a", "heartbeat_auth_secret_b", "heartbeat_auth_secret_c"}) {
        master.__set_auth_token(token);
        server.heartbeat(result, master);
        ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    }

    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    EXPECT_EQ("heartbeat_auth_secret_c", cluster.curr_auth_token);
    EXPECT_EQ("heartbeat_auth_secret_b", cluster.last_auth_token);

    master.__set_token("heartbeat_mismatched_secret");
    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::INTERNAL_ERROR, result.status.status_code);
    ASSERT_EQ(1, result.status.error_msgs.size());
    EXPECT_NE(std::string::npos, result.status.error_msgs.front().find("invalid token"));
    EXPECT_EQ("heartbeat_cluster_secret", cluster.token);

    for (const auto* secret :
         {"heartbeat_cluster_secret", "heartbeat_mismatched_secret", "heartbeat_auth_secret_a",
          "heartbeat_auth_secret_b", "heartbeat_auth_secret_c"}) {
        EXPECT_EQ(std::string::npos, log_sink.messages.find(secret));
        EXPECT_EQ(std::string::npos, result.status.error_msgs.front().find(secret));
    }
}

TEST(HeartbeatServerTest, PublishesRequestSigningKeys) {
    auto* env = ExecEnv::GetInstance();
    const auto previous_frontends = env->get_frontends();
    const auto previous_backend_id = env->rpc_auth_backend_id();
    const auto previous_cluster_id = env->rpc_auth_cluster_id();
    env->set_storage_engine(std::make_unique<StorageEngine>(EngineOptions {}));
    Defer reset([&] {
        env->update_frontends(previous_frontends, previous_backend_id, previous_cluster_id);
        env->set_storage_engine(nullptr);
    });
    ClusterInfo cluster;
    cluster.cluster_id = 7;
    HeartbeatServer server(&cluster);
    TMasterInfo master;
    master.__set_cluster_id(7);
    master.__set_epoch(10);
    master.network_address.__set_hostname("frontend.example");
    master.network_address.__set_port(9020);
    master.__set_token("synthetic cluster token");
    master.__set_backend_id(42);
    TFrontendInfo frontend;
    frontend.__set_coordinator_address(master.network_address);
    frontend.__set_process_uuid(1);
    frontend.__set_rpc_public_key("synthetic public key");
    master.__set_frontend_infos({frontend});
    THeartbeatResult response;
    server.heartbeat(response, master);
    ASSERT_EQ(response.status.status_code, TStatusCode::OK);
    EXPECT_EQ(env->rpc_auth_backend_id(), 42);
    EXPECT_EQ(env->rpc_auth_cluster_id(), 7);
    ASSERT_EQ(env->get_frontends().size(), 1);
    EXPECT_EQ(env->get_frontends()[0].rpc_public_key, "synthetic public key");

    frontend.__set_rpc_public_key("replacement public key");
    master.__set_frontend_infos({frontend});
    server.heartbeat(response, master);
    ASSERT_EQ(response.status.status_code, TStatusCode::OK);
    EXPECT_EQ(env->get_frontends()[0].rpc_public_key, "replacement public key");
    master.__set_frontend_infos({});
    server.heartbeat(response, master);
    ASSERT_EQ(response.status.status_code, TStatusCode::OK);
    EXPECT_TRUE(env->get_frontends().empty());
}

TEST(HeartbeatServerTest, DelayedAuthorityCannotReplaceNewerSnapshot) {
    auto* env = ExecEnv::GetInstance();
    const auto saved = env->get_frontends();
    const auto saved_backend = env->rpc_auth_backend_id();
    const auto saved_cluster = env->rpc_auth_cluster_id();
    env->set_storage_engine(std::make_unique<StorageEngine>(EngineOptions {}));
    Defer reset([&] {
        env->update_frontends(saved, saved_backend, saved_cluster);
        env->set_storage_engine(nullptr);
    });
    ClusterInfo cluster;
    cluster.cluster_id = 7;
    HeartbeatServer server(&cluster);
    TMasterInfo current;
    current.__set_cluster_id(7);
    current.__set_epoch(10);
    current.network_address.__set_hostname("frontend.example");
    current.network_address.__set_port(9020);
    current.__set_backend_id(42);
    current.__set_rpc_authority_version(2);
    TFrontendInfo frontend;
    frontend.__set_coordinator_address(current.network_address);
    frontend.__set_rpc_public_key("current key");
    current.__set_frontend_infos({frontend});
    THeartbeatResult result;
    server.heartbeat(result, current);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    auto delayed = current;
    delayed.__set_rpc_authority_version(1);
    delayed.__set_backend_id(99);
    delayed.__set_frontend_infos({});
    server.heartbeat(result, delayed);
    EXPECT_EQ(TStatusCode::OK, result.status.status_code);
    ASSERT_EQ(1, env->get_frontends().size());
    EXPECT_EQ("current key", env->get_frontends()[0].rpc_public_key);
    EXPECT_EQ(42, env->rpc_auth_backend_id());
    delayed.__set_epoch(9);
    delayed.__set_rpc_authority_version(999);
    server.heartbeat(result, delayed);
    ASSERT_EQ(1, env->get_frontends().size());
    EXPECT_EQ(42, env->rpc_auth_backend_id());
}

TEST(HeartbeatServerTest, RejectedNewEpochDoesNotCommitAuthorityOrdering) {
    auto* env = ExecEnv::GetInstance();
    const auto saved = env->get_frontends();
    const auto saved_backend = env->rpc_auth_backend_id();
    const auto saved_cluster = env->rpc_auth_cluster_id();
    const bool saved_check = config::enable_meta_service_endpoint_consistency_check;
    const std::string saved_endpoint = config::meta_service_endpoint;
    config::enable_meta_service_endpoint_consistency_check = true;
    config::meta_service_endpoint = "existing-metadata.example:5000";
    env->set_storage_engine(std::make_unique<StorageEngine>(EngineOptions {}));
    Defer reset([&] {
        env->update_frontends(saved, saved_backend, saved_cluster);
        env->set_storage_engine(nullptr);
        config::enable_meta_service_endpoint_consistency_check = saved_check;
        config::meta_service_endpoint = saved_endpoint;
    });
    ClusterInfo cluster;
    cluster.cluster_id = 7;
    HeartbeatServer server(&cluster);
    TMasterInfo current;
    current.__set_cluster_id(7);
    current.__set_epoch(10);
    current.network_address.__set_hostname("frontend.example");
    current.network_address.__set_port(9020);
    current.__set_backend_id(42);
    current.__set_rpc_authority_version(100);
    current.__set_frontend_infos({});
    THeartbeatResult result;
    server.heartbeat(result, current);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    auto rejected = current;
    rejected.__set_epoch(11);
    rejected.__set_backend_id(99);
    rejected.__set_meta_service_endpoint("metadata.example:5000");
    for (int version : {1, 2}) {
        rejected.__set_rpc_authority_version(version);
        server.heartbeat(result, rejected);
        EXPECT_NE(TStatusCode::OK, result.status.status_code);
        EXPECT_EQ(42, env->rpc_auth_backend_id());
    }
    rejected.__set_meta_service_endpoint(config::meta_service_endpoint);
    rejected.__set_rpc_authority_version(3);
    server.heartbeat(result, rejected);
    EXPECT_EQ(TStatusCode::OK, result.status.status_code);
    EXPECT_EQ(99, env->rpc_auth_backend_id());
}

} // namespace doris
