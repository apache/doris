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

#include "runtime/cluster_info.h"
#include "runtime/exec_env.h"
#include "service/backend_options.h"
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
    EXPECT_EQ("heartbeat_auth_secret_c", cluster.get_auth_token());
    EXPECT_TRUE(cluster.check_auth_token("heartbeat_auth_secret_b"));
    EXPECT_FALSE(cluster.check_auth_token("heartbeat_auth_secret_a"));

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

TEST(HeartbeatServerTest, RejectsStaleEpochAfterMasterSelection) {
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
    master.__set_token("cluster_secret");
    TInternalToken token_a;
    token_a.__set_token_id("T1");
    token_a.__set_token("token-a");
    TInternalToken token_b;
    token_b.__set_token_id("T2");
    token_b.__set_token("token-b");
    master.__set_tokens({token_a, token_b});
    master.__set_active_signing_token_id("T2");
    master.__set_auth_token("token-b");
    master.__set_http_port(8030);
    THeartbeatResult result;
    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    auto stale = master;

    // Same-address restart advances the epoch; equal-epoch heartbeats still succeed.
    master.__set_epoch(11);
    master.__set_tokens({token_a});
    master.__set_active_signing_token_id("T1");
    master.__set_auth_token("token-a");
    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);

    // The outer heartbeat check must prevent an old snapshot from restoring the T2 ID and active token.
    stale.__set_http_port(8031);
    server.heartbeat(result, stale);
    EXPECT_EQ(TStatusCode::INVALID_ARGUMENT, result.status.status_code);
    EXPECT_EQ(8030, cluster.master_fe_http_port);
    EXPECT_EQ("token-a", cluster.get_auth_token());
    EXPECT_TRUE(cluster.check_auth_token("token-b")); // Retained as last.
    EXPECT_FALSE(cluster.get_token("T2").has_value());

    // A different address still requires a strictly higher epoch.
    address.__set_hostname("master-b");
    master.__set_network_address(address);
    server.heartbeat(result, master);
    EXPECT_EQ(TStatusCode::INTERNAL_ERROR, result.status.status_code);
    EXPECT_EQ("master-a", cluster.master_fe_addr.hostname);
    master.__set_epoch(12);
    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    EXPECT_EQ("master-b", cluster.master_fe_addr.hostname);

    // During a rolling upgrade, another Master may send only the existing auth_token field.
    address.__set_hostname("master-c");
    master.__set_network_address(address);
    master.__set_epoch(13);
    master.__isset.tokens = false;
    master.__isset.active_signing_token_id = false;
    master.__set_auth_token("token-c");
    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    EXPECT_EQ("master-c", cluster.master_fe_addr.hostname);
    EXPECT_EQ("token-c", cluster.get_auth_token());
    EXPECT_TRUE(cluster.check_auth_token("token-a"));
    EXPECT_EQ("token-a", cluster.get_token("T1").value());
}

TEST(HeartbeatServerTest, TokenSnapshotUsesExistingClusterTokenChecks) {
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
    TInternalToken token;
    token.__set_token_id("T1");
    token.__set_token("token-a");
    master.__set_tokens({token});
    master.__set_active_signing_token_id("T1");
    master.__set_auth_token("token-a");

    // Snapshot fields do not add a mandatory cluster token to the heartbeat protocol.
    THeartbeatResult result;
    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    EXPECT_EQ("token-a", cluster.get_auth_token());
    master.__set_token("");
    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);

    // Once configured, a supplied mismatched token is still rejected.
    cluster.token = "cluster-secret";
    server.heartbeat(result, master);
    EXPECT_EQ(TStatusCode::INTERNAL_ERROR, result.status.status_code);
    master.__set_token("wrong-secret");
    server.heartbeat(result, master);
    EXPECT_EQ(TStatusCode::INTERNAL_ERROR, result.status.status_code);
    master.__isset.token = false;
    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    master.__set_token("cluster-secret");
    server.heartbeat(result, master);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
}

// An address can move from a BE of one cluster to a new BE of another one, for example the IP of a
// Kubernetes Pod. Until the FE of the first cluster notices, its heartbeats reach the new BE.
TEST(HeartbeatServerTest, FirstHeartbeatForAnotherHostDoesNotClaimTheBackend) {
    ExecEnv::GetInstance()->set_storage_engine(std::make_unique<StorageEngine>(EngineOptions {}));
    Defer reset_engine([] { ExecEnv::GetInstance()->set_storage_engine(nullptr); });
    ClusterInfo cluster;
    HeartbeatServer server(&cluster);
    server.init_cluster_id();
    ASSERT_EQ(-1, cluster.cluster_id);

    TMasterInfo other;
    other.__set_cluster_id(8);
    other.__set_epoch(20);
    TNetworkAddress address;
    address.__set_hostname("master-of-another-cluster");
    address.__set_port(9020);
    other.__set_network_address(address);
    other.__set_token("another_cluster_secret");
    other.__set_backend_ip("be-of-another-cluster.invalid");
    THeartbeatResult result;
    server.heartbeat(result, other);
    EXPECT_NE(TStatusCode::OK, result.status.status_code);
    EXPECT_EQ(-1, cluster.cluster_id);
    EXPECT_EQ("", cluster.token);

    TMasterInfo own;
    own.__set_cluster_id(7);
    own.__set_epoch(10);
    address.__set_hostname("master-a");
    own.__set_network_address(address);
    own.__set_token("cluster_secret");
    own.__set_backend_ip(BackendOptions::get_localhost());
    server.heartbeat(result, own);
    ASSERT_EQ(TStatusCode::OK, result.status.status_code);
    EXPECT_EQ(7, cluster.cluster_id);
    EXPECT_EQ("cluster_secret", cluster.token);
    EXPECT_EQ("master-a", cluster.master_fe_addr.hostname);

    // From now on the other cluster is rejected by its id.
    server.heartbeat(result, other);
    EXPECT_EQ(TStatusCode::INTERNAL_ERROR, result.status.status_code);
    EXPECT_EQ(7, cluster.cluster_id);
}

} // namespace doris
