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
#include <unistd.h>

#include <chrono>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "common/config.h"
#include "common/defer.h"
#include "common/logging.h"
#include "meta-store/txn_kv.h"
#include "meta-store/txn_kv_error.h"

using namespace doris::cloud;

namespace {

#ifdef __linux__
size_t count_external_fdb_client_mappings(std::string_view marker) {
    std::ifstream ifs("/proc/self/maps");
    std::string line;
    std::set<std::string> mappings;
    while (std::getline(ifs, line)) {
        auto pos = line.find('/');
        if (pos == std::string::npos) {
            continue;
        }
        std::string path = line.substr(pos);
        if (path.find(marker) != std::string::npos) {
            mappings.insert(std::move(path));
        }
    }
    return mappings.size();
}
#endif

} // namespace

TEST(FdbMultiClientTest, RejectsInvalidClientThreadConfig) {
    const std::string saved_lib = config::external_client_library;
    const bool saved_enable_dir = config::enable_fdb_external_client_directory;
    const std::string saved_dir = config::fdb_external_client_directory;
    DORIS_CLOUD_DEFER {
        config::external_client_library = saved_lib;
        config::enable_fdb_external_client_directory = saved_enable_dir;
        config::fdb_external_client_directory = saved_dir;
    };

    config::external_client_library = "";
    config::enable_fdb_external_client_directory = true;
    config::fdb_external_client_directory = "";

    EXPECT_NE(fdb::Network(0).init(), 0);
    EXPECT_NE(fdb::Network(-1).init(), 0);
    EXPECT_NE(fdb::Network(1025).init(), 0);
    EXPECT_NE(fdb::Network(3).init(), 0);
    EXPECT_NE(FdbTxnKv(0).init(), 0);
    EXPECT_NE(FdbTxnKv(3).init(), 0);

    config::enable_fdb_external_client_directory = false;
    config::fdb_external_client_directory = ".";
    EXPECT_NE(fdb::Network(3).init(), 0);
    EXPECT_NE(FdbTxnKv(3).init(), 0);
}

TEST(FdbMultiClientTest, MultiClientDirectoryScanAndReadsAcrossAllHandles) {
    constexpr int64_t kClientThreads = 3;
    const std::string saved_lib = config::external_client_library;
    const bool saved_enable_dir = config::enable_fdb_external_client_directory;
    const std::string saved_dir = config::fdb_external_client_directory;
    const std::string saved_cluster = config::fdb_cluster_file_path;
    DORIS_CLOUD_DEFER {
        config::external_client_library = saved_lib;
        config::enable_fdb_external_client_directory = saved_enable_dir;
        config::fdb_external_client_directory = saved_dir;
        config::fdb_cluster_file_path = saved_cluster;
    };

#ifdef __APPLE__
    constexpr const char* kSrcLib = "./libfdb_c.dylib";
    constexpr const char* kCustomLibName = "libfdb_c_custom.dylib";
#else
    constexpr const char* kSrcLib = "./libfdb_c.so";
    constexpr const char* kCustomLibName = "libfdb_c_custom.so";
#endif

    const auto now_ns = std::chrono::steady_clock::now().time_since_epoch().count();
    const auto temp_dir = std::filesystem::temp_directory_path() /
                          ("doris_fdb_multi_client_test_" + std::to_string(::getpid()) + "_" +
                           std::to_string(now_ns));
    std::error_code ec;
    std::filesystem::remove_all(temp_dir, ec);
    ASSERT_TRUE(std::filesystem::create_directories(temp_dir, ec)) << ec.message();
    DORIS_CLOUD_DEFER {
        std::error_code cleanup_ec;
        std::filesystem::remove_all(temp_dir, cleanup_ec);
    };
    ASSERT_TRUE(std::filesystem::copy_file(kSrcLib, temp_dir / kCustomLibName, ec)) << ec.message();

    // Leave external_client_library empty to verify directory scanning with a non-default filename.
    config::external_client_library = "";
    config::enable_fdb_external_client_directory = true;
    config::fdb_external_client_directory = temp_dir.string();
    config::fdb_cluster_file_path = "fdb.cluster";

    auto txn_kv = std::make_shared<FdbTxnKv>(kClientThreads);
    ASSERT_EQ(txn_kv->init(), 0);

#ifdef __linux__
    EXPECT_EQ(count_external_fdb_client_mappings("libfdb_c_custom.so-"),
              static_cast<size_t>(kClientThreads));
#endif

    std::vector<FDBDatabase*> handles;
    handles.reserve(kClientThreads * 2);
    for (int64_t i = 0; i < kClientThreads * 2; ++i) {
        handles.push_back(txn_kv->database_->next_database());
    }
    for (int64_t i = 0; i < kClientThreads; ++i) {
        ASSERT_NE(handles[i], nullptr);
        EXPECT_EQ(handles[i], handles[i + kClientThreads]);
    }
    EXPECT_NE(handles[0], handles[1]);
    EXPECT_NE(handles[1], handles[2]);
    EXPECT_NE(handles[0], handles[2]);

    double busyness = txn_kv->get_client_thread_busyness();
    EXPECT_TRUE(std::isfinite(busyness));
    EXPECT_GE(busyness, 0.0);

    std::string key;
    key.push_back('\xfe');
    key.append("fdb_multi_client_test_");
    key.append(std::to_string(::getpid()));
    key.push_back('_');
    key.append(std::to_string(now_ns));
    const std::string expected_val = "multi_client_ok";

    {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        txn->put(key, expected_val);
        ASSERT_EQ(txn->commit(), TxnErrorCode::TXN_OK);
    }

    DORIS_CLOUD_DEFER {
        std::unique_ptr<Transaction> cleanup_txn;
        if (txn_kv->create_txn(&cleanup_txn) == TxnErrorCode::TXN_OK) {
            cleanup_txn->remove(key);
            (void)cleanup_txn->commit();
        }
    };

    // Three consecutive transactions exercise all three database handles in round-robin order.
    for (int64_t i = 0; i < kClientThreads; ++i) {
        std::unique_ptr<Transaction> txn;
        ASSERT_EQ(txn_kv->create_txn(&txn), TxnErrorCode::TXN_OK);
        std::string val;
        ASSERT_EQ(txn->get(key, &val), TxnErrorCode::TXN_OK);
        EXPECT_EQ(val, expected_val);
    }
}

int main(int argc, char** argv) {
    config::init(nullptr, true);
    if (!init_glog("fdb_multi_client_test")) {
        return -1;
    }
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
