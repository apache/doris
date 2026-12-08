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

#include "runtime/cluster_info.h"

#include <gen_cpp/HeartbeatService_types.h>
#include <gtest/gtest.h>

#include <atomic>
#include <initializer_list>
#include <thread>
#include <utility>
#include <vector>

namespace doris {
namespace {

TMasterInfo snapshot(std::initializer_list<std::pair<std::string, std::string>> entries,
                     const std::string& active) {
    TMasterInfo request;
    request.__set_active_signing_token_id(active);
    std::vector<TInternalToken> tokens;
    for (const auto& [id, value] : entries) {
        TInternalToken entry;
        entry.__set_token_id(id);
        entry.__set_token(value);
        tokens.push_back(entry);
        if (id == active) {
            request.__set_auth_token(value);
        }
    }
    request.__set_tokens(tokens);
    return request;
}

TEST(ClusterInfoTest, AuthTokenAndListUpdateIndependently) {
    ClusterInfo cluster;
    EXPECT_FALSE(cluster.check_auth_token(""));
    TMasterInfo request;
    request.__set_auth_token("A");
    cluster.update_auth_tokens(request);
    request.__set_auth_token("B");
    cluster.update_auth_tokens(request);
    cluster.update_auth_tokens(request);
    EXPECT_EQ("B", cluster.get_auth_token());
    EXPECT_TRUE(cluster.check_auth_token("A"));

    cluster.update_auth_tokens(snapshot({{"T1", "C"}, {"T2", "D"}}, "T2"));
    EXPECT_EQ("D", cluster.get_auth_token());
    EXPECT_TRUE(cluster.check_auth_token("B")); // Full lists do not clear last.
    EXPECT_FALSE(cluster.check_auth_token("A"));
    request.__set_auth_token("E");
    cluster.update_auth_tokens(request);
    cluster.update_auth_tokens(request);
    EXPECT_EQ("E", cluster.get_auth_token());
    EXPECT_TRUE(cluster.check_auth_token("D"));
    EXPECT_EQ("C", cluster.get_token("T1").value()); // No list field preserves the list.

    auto list_only = snapshot({{"T3", "F"}}, "T3");
    list_only.__isset.auth_token = false;
    list_only.__isset.active_signing_token_id = false;
    cluster.update_auth_tokens(list_only);
    EXPECT_EQ("E", cluster.get_auth_token());
    EXPECT_TRUE(cluster.check_auth_token("D"));
    EXPECT_TRUE(cluster.check_auth_token("F"));
    EXPECT_FALSE(cluster.get_token("T1").has_value());
    EXPECT_FALSE(cluster.check_auth_token("C"));

    cluster.update_auth_tokens(TMasterInfo {});
    EXPECT_EQ("F", cluster.get_token("T3").value());
    list_only.__set_tokens({});
    cluster.update_auth_tokens(list_only);
    EXPECT_FALSE(cluster.get_token("T3").has_value());
    EXPECT_FALSE(cluster.check_auth_token("F"));
    EXPECT_EQ("E", cluster.get_auth_token());
    EXPECT_TRUE(cluster.check_auth_token("D"));
}

TEST(ClusterInfoTest, DelayedSnapshotCanRegressAndNextHeartbeatRepairsState) {
    ClusterInfo cluster;
    auto prepared = snapshot({{"T0", "A"}, {"T1", "B"}, {"T2", "C"}}, "T1");
    cluster.update_auth_tokens(prepared);
    EXPECT_EQ("B", cluster.get_auth_token());
    EXPECT_TRUE(cluster.check_auth_token("C"));
    EXPECT_EQ("C", cluster.get_token("T2").value());
    cluster.update_auth_tokens(snapshot({{"T0", "A"}, {"T1", "B"}, {"T2", "C"}}, "T2"));
    auto evicted = snapshot({{"T1", "B"}, {"T2", "C"}}, "T2");
    cluster.update_auth_tokens(evicted);
    cluster.update_auth_tokens(evicted);
    EXPECT_EQ("C", cluster.get_auth_token());
    EXPECT_FALSE(cluster.check_auth_token("A"));
    // The delayed preparation restores both the old active token and an evicted token.
    cluster.update_auth_tokens(prepared);
    EXPECT_EQ("B", cluster.get_auth_token());
    EXPECT_TRUE(cluster.check_auth_token("A"));
    EXPECT_EQ("A", cluster.get_token("T0").value());

    // A subsequent heartbeat with the current snapshot restores activation and eviction.
    cluster.update_auth_tokens(evicted);
    EXPECT_EQ("C", cluster.get_auth_token());
    EXPECT_FALSE(cluster.check_auth_token("A"));
    EXPECT_FALSE(cluster.get_token("T0").has_value());
}

TEST(ClusterInfoTest, UsesAuthTokenWithoutInterpretingActiveId) {
    ClusterInfo cluster;
    auto request = snapshot({{"T1", "A"}}, "T1");
    request.__set_active_signing_token_id("unused");
    request.__set_auth_token("B");
    cluster.update_auth_tokens(request);
    EXPECT_EQ("B", cluster.get_auth_token());
    EXPECT_EQ("A", cluster.get_token("T1").value());

    request = snapshot({{"T1", "C"}}, "T1");
    request.__isset.active_signing_token_id = false;
    cluster.update_auth_tokens(request);
    EXPECT_EQ("C", cluster.get_auth_token());
    EXPECT_EQ("C", cluster.get_token("T1").value());
    EXPECT_TRUE(cluster.check_auth_token("B"));
    EXPECT_FALSE(cluster.check_auth_token("A"));

    TMasterInfo empty_auth;
    empty_auth.__set_auth_token("");
    cluster.update_auth_tokens(empty_auth);
    EXPECT_TRUE(cluster.get_auth_token().empty());
    EXPECT_FALSE(cluster.check_auth_token(""));
    EXPECT_TRUE(cluster.check_auth_token("C"));
    EXPECT_EQ("C", cluster.get_token("T1").value());
}

TEST(ClusterInfoTest, ConcurrentReadersAndHeartbeatUpdates) {
    ClusterInfo cluster;
    cluster.update_auth_tokens(snapshot({{"T1", "B"}, {"T2", "C"}}, "T1"));
    std::atomic<bool> stop = false;
    std::atomic<bool> valid = true;
    std::thread reader([&] {
        while (!stop.load()) {
            auto token = cluster.get_auth_token();
            if ((token != "B" && token != "C") || !cluster.check_auth_token("B") ||
                !cluster.check_auth_token("C")) {
                valid.store(false);
            }
        }
    });
    for (int i = 0; i < 1000; ++i) {
        cluster.update_auth_tokens(snapshot({{"T1", "B"}, {"T2", "C"}}, i % 2 == 0 ? "T2" : "T1"));
    }
    stop.store(true);
    reader.join();
    EXPECT_TRUE(valid.load());
}

} // namespace
} // namespace doris
