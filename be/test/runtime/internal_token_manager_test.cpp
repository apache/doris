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

#include "runtime/internal_token_manager.h"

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

TEST(InternalTokenManagerTest, LegacyHeartbeatAndSnapshotTransitions) {
    InternalTokenManager manager;
    EXPECT_FALSE(manager.check_auth_token(""));
    TMasterInfo legacy;
    legacy.__set_auth_token("A");
    ASSERT_TRUE(manager.update(legacy).ok());
    legacy.__set_auth_token("B");
    ASSERT_TRUE(manager.update(legacy).ok());
    EXPECT_TRUE(manager.check_auth_token("A"));
    EXPECT_EQ("B", manager.get_auth_token());
    legacy.__set_auth_token("C");
    ASSERT_TRUE(manager.update(legacy).ok());
    EXPECT_FALSE(manager.check_auth_token("A"));
    EXPECT_TRUE(manager.check_auth_token("B"));
    EXPECT_EQ("C", manager.get_auth_token());

    ASSERT_TRUE(manager.update(snapshot({{"T1", "B"}, {"T2", "C"}}, "T2")).ok());
    EXPECT_EQ("C", manager.get_auth_token());
    EXPECT_TRUE(manager.check_auth_token("B"));
    // A Master sending only auth_token remains supported after a full snapshot.
    ASSERT_TRUE(manager.update(legacy).ok());
    EXPECT_EQ("C", manager.get_auth_token());
    EXPECT_FALSE(manager.check_auth_token("B"));
    EXPECT_FALSE(manager.get_token("T1").has_value());
    EXPECT_FALSE(manager.get_token("T2").has_value());
    legacy.__set_auth_token("D");
    ASSERT_TRUE(manager.update(legacy).ok());
    ASSERT_TRUE(manager.update(legacy).ok());
    EXPECT_EQ("D", manager.get_auth_token());
    EXPECT_TRUE(manager.check_auth_token("C"));
    legacy.__set_auth_token("E");
    ASSERT_TRUE(manager.update(legacy).ok());
    EXPECT_FALSE(manager.check_auth_token("C"));
    EXPECT_TRUE(manager.check_auth_token("D"));

    // A later full snapshot replaces current/last without retaining the legacy tokens.
    ASSERT_TRUE(manager.update(snapshot({{"T3", "F"}, {"T4", "G"}}, "T4")).ok());
    EXPECT_EQ("G", manager.get_auth_token());
    EXPECT_TRUE(manager.check_auth_token("F"));
    EXPECT_FALSE(manager.check_auth_token("D"));
    EXPECT_FALSE(manager.check_auth_token("E"));

    // Missing token metadata is a no-op; an explicitly empty auth_token is invalid.
    ASSERT_TRUE(manager.update(TMasterInfo {}).ok());
    legacy.__set_auth_token("");
    EXPECT_FALSE(manager.update(legacy).ok());
    EXPECT_EQ("G", manager.get_auth_token());
    EXPECT_EQ("F", manager.get_token("T3").value());
}

TEST(InternalTokenManagerTest, DelayedSnapshotCanRegressAndNextHeartbeatRepairsState) {
    InternalTokenManager manager;
    auto prepared = snapshot({{"T0", "A"}, {"T1", "B"}, {"T2", "C"}}, "T1");
    ASSERT_TRUE(manager.update(prepared).ok());
    EXPECT_EQ("B", manager.get_auth_token());
    EXPECT_TRUE(manager.check_auth_token("C"));
    EXPECT_EQ("C", manager.get_token("T2").value());
    ASSERT_TRUE(manager.update(snapshot({{"T0", "A"}, {"T1", "B"}, {"T2", "C"}}, "T2")).ok());
    auto evicted = snapshot({{"T1", "B"}, {"T2", "C"}}, "T2");
    ASSERT_TRUE(manager.update(evicted).ok());
    ASSERT_TRUE(manager.update(evicted).ok());
    EXPECT_EQ("C", manager.get_auth_token());
    EXPECT_FALSE(manager.check_auth_token("A"));
    // The delayed preparation restores both the old active token and an evicted token.
    ASSERT_TRUE(manager.update(prepared).ok());
    EXPECT_EQ("B", manager.get_auth_token());
    EXPECT_TRUE(manager.check_auth_token("A"));
    EXPECT_EQ("A", manager.get_token("T0").value());

    // A subsequent heartbeat with the current snapshot restores activation and eviction.
    ASSERT_TRUE(manager.update(evicted).ok());
    EXPECT_EQ("C", manager.get_auth_token());
    EXPECT_FALSE(manager.check_auth_token("A"));
    EXPECT_FALSE(manager.get_token("T0").has_value());
}

TEST(InternalTokenManagerTest, RejectsConflictsWithoutReplacingValidState) {
    InternalTokenManager manager;
    auto good = snapshot({{"T1", "B"}, {"T2", "C"}}, "T2");
    ASSERT_TRUE(manager.update(good).ok());
    auto bad = good;
    bad.__set_auth_token("B");
    EXPECT_FALSE(manager.update(bad).ok());
    bad = good;
    bad.__isset.active_signing_token_id = false;
    EXPECT_FALSE(manager.update(bad).ok());
    bad = snapshot({{"T1", "changed"}, {"T2", "C"}}, "T2");
    EXPECT_FALSE(manager.update(bad).ok());
    bad = snapshot({{"T1", "B"}, {"T1", "C"}}, "T1");
    EXPECT_FALSE(manager.update(bad).ok());
    EXPECT_EQ("C", manager.get_auth_token());
    EXPECT_TRUE(manager.check_auth_token("B"));
    EXPECT_FALSE(manager.check_auth_token("changed"));
}

TEST(InternalTokenManagerTest, ConcurrentReadersAndHeartbeatUpdates) {
    InternalTokenManager manager;
    ASSERT_TRUE(manager.update(snapshot({{"T1", "B"}, {"T2", "C"}}, "T1")).ok());
    std::atomic<bool> stop = false;
    std::atomic<bool> valid = true;
    std::thread reader([&] {
        while (!stop.load()) {
            auto token = manager.get_auth_token();
            if ((token != "B" && token != "C") || !manager.check_auth_token("B") ||
                !manager.check_auth_token("C")) {
                valid.store(false);
            }
        }
    });
    for (int i = 0; i < 1000; ++i) {
        EXPECT_TRUE(manager.update(snapshot({{"T1", "B"}, {"T2", "C"}}, i % 2 == 0 ? "T2" : "T1"))
                            .ok());
    }
    stop.store(true);
    reader.join();
    EXPECT_TRUE(valid.load());
}

} // namespace
} // namespace doris
