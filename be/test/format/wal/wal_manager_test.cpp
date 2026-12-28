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
#include "load/group_commit/wal/wal_manager.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <string>
#include <vector>

#include "common/config.h"
#include "cpp/sync_point.h"
#include "io/fs/local_file_system.h"
#include "load/group_commit/group_commit_mgr.h"
#include "runtime/cluster_info.h"
#include "runtime/exec_env.h"
#include "testutil/test_config.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris {

class WalManagerTest : public testing::Test {
public:
    void SetUp() override;

    void TearDown() override {
        Status st = io::global_local_filesystem()->delete_directory(_wal_dir);
        if (!st.ok()) {
            LOG(WARNING) << "fail to delete " << _wal_dir;
        } else {
            LOG(INFO) << "delete " << _wal_dir;
        }
        WARN_IF_ERROR(io::global_local_filesystem()->delete_directory(_wal_dir),
                      fmt::format("fail to delete dir={}", _wal_dir));
        SAFE_STOP(_env->_wal_manager);
        _env->clear_wal_mgr();
        _env->set_cluster_info(_previous_cluster_info);
    }

private:
    void _prepare();

    ExecEnv* _env = nullptr;
    ClusterInfo _cluster_info {};
    ClusterInfo* _previous_cluster_info = nullptr;
    std::string _wal_dir = std::string(getenv("DORIS_HOME")) + "/wal_test";
    int64_t _db_id = 1;
    int64_t _tb_id = 2;
    int64_t _txn_id_1 = 123;
    int64_t _txn_id_2 = 456;
    uint32_t _version_0 = 0;
    uint32_t _version_1 = 1;
    int64_t _backend_id = 1001;
    std::string _label_1 = "test1";
    std::string _label_2 = "test2";
};

void WalManagerTest::_prepare() {
    Status st = io::global_local_filesystem()->create_directory(_wal_dir);
    if (!st.ok()) {
        LOG(WARNING) << "fail to create dir  " << _wal_dir;
    }
}
void WalManagerTest::SetUp() {
    _env = ExecEnv::GetInstance();
    _previous_cluster_info = _env->cluster_info();
    _cluster_info.master_fe_addr.hostname = "host name";
    _cluster_info.master_fe_addr.port = _backend_id;
    _cluster_info.backend_id = 1001;
    _env->set_cluster_info(&_cluster_info);
    _env->set_wal_mgr(WalManager::create_unique(_env, _wal_dir));

    test::set_config(config::group_commit_wal_max_disk_limit, "100M");
    _prepare();
    WARN_IF_ERROR(io::global_local_filesystem()->create_directory(
                          _wal_dir + "/" + std::to_string(_db_id) + "/" + std::to_string(_tb_id)),
                  "fail to creat directory");

    std::string base_path;
    auto st = _env->_wal_manager->_init_wal_dirs_info();
    st = _env->_wal_manager->create_wal_path(_db_id, _tb_id, _txn_id_1, _label_1, base_path,
                                             _version_0);
    std::string src = "./be/test/exec/test_data/wal_scanner/wal_version0";
    std::string dst = _wal_dir + "/" + std::to_string(_db_id) + "/" + std::to_string(_tb_id) + "/" +
                      std::to_string(_version_0) + "_" + std::to_string(_backend_id) + "_" +
                      std::to_string(_txn_id_1) + "_" + _label_1;
    std::filesystem::copy(src, dst);
    st = _env->_wal_manager->create_wal_path(_db_id, _tb_id, _txn_id_2, _label_2, base_path,
                                             _version_1);
    src = "./be/test/exec/test_data/wal_scanner/wal_version1";
    dst = _wal_dir + "/" + std::to_string(_db_id) + "/" + std::to_string(_tb_id) + "/" +
          std::to_string(_version_1) + "_" + std::to_string(_backend_id) + "_" +
          std::to_string(_txn_id_2) + "_" + _label_2;
    std::filesystem::copy(src, dst);
}

namespace wal_manager_test {
class ScopedSyncPointProcessing {
public:
    ScopedSyncPointProcessing() : _sp(SyncPoint::get_instance()), _was_enabled(_sp->get_enable()) {
        _sp->enable_processing();
    }
    ~ScopedSyncPointProcessing() {
        if (!_was_enabled) {
            _sp->disable_processing();
        }
    }
    SyncPoint* operator->() const { return _sp; }

private:
    SyncPoint* _sp;
    bool _was_enabled;
};
} // namespace wal_manager_test

DORIS_TEST_CONFIG(WalManagerTest, DefaultWalRootSyncStopsAtStorePath) {
    config::group_commit_wal_sync_before_ack = true;
}

TEST_F(WalManagerTest, DefaultWalRootSyncStopsAtStorePath) {
    const auto store = std::filesystem::canonical(_wal_dir);
    const auto root = store / "wal";
    WalManager mgr(_env, "");
    mgr._wal_dirs = {root.string()};

    wal_manager_test::ScopedSyncPointProcessing sp;
    std::vector<io::Path> synced;
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "sync_dir",
            [&](auto&& args) {
                synced.push_back(try_any_cast<io::Path>(args[0]));
                *try_any_cast_ret<Status>(args) = {Status::OK(), true};
            },
            &guard);

    ASSERT_TRUE(mgr._init_wal_dirs().ok());
    EXPECT_EQ(synced, (std::vector<io::Path> {store}));
    EXPECT_TRUE(std::filesystem::is_directory(root / "tmp"));

    // Once created, subsequent startups do not resync the pre-existing parent directory.
    synced.clear();
    ASSERT_TRUE(mgr._init_wal_dirs().ok());
    EXPECT_TRUE(synced.empty());
}

DORIS_TEST_CONFIG(WalManagerTest, PersistNestedWalRootBeforeUse) {
    config::group_commit_wal_sync_before_ack = true;
}

TEST_F(WalManagerTest, PersistNestedWalRootBeforeUse) {
    const auto base = std::filesystem::canonical(_wal_dir);
    const auto parent = base / "nested";
    const auto root = parent / "wal";
    auto* mgr = _env->wal_mgr();
    mgr->_wal_dirs = {root.string()};

    std::vector<io::Path> synced;
    io::Path fail_at = base;
    wal_manager_test::ScopedSyncPointProcessing sp;
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "sync_dir",
            [&](auto&& args) {
                auto dir = try_any_cast<io::Path>(args[0]);
                synced.push_back(dir);
                auto st = dir == fail_at ? Status::IOError("directory sync failed") : Status::OK();
                *try_any_cast_ret<Status>(args) = {st, true};
            },
            &guard);

    ASSERT_FALSE(mgr->_init_wal_dirs().ok());
    EXPECT_EQ(synced, (std::vector<io::Path> {base}));
    EXPECT_TRUE(std::filesystem::is_directory(parent));
    EXPECT_FALSE(std::filesystem::exists(root));

    synced.clear();
    fail_at = parent;
    ASSERT_FALSE(mgr->_init_wal_dirs().ok());
    EXPECT_EQ(synced, (std::vector<io::Path> {parent}));
    EXPECT_TRUE(std::filesystem::is_directory(root));
    EXPECT_FALSE(std::filesystem::exists(root / "tmp"));

    synced.clear();
    fail_at.clear();
    mgr->_wal_dirs = {(root / ".").string()};
    ASSERT_TRUE(mgr->_init_wal_dirs().ok());
    EXPECT_TRUE(synced.empty());
    EXPECT_TRUE(std::filesystem::is_directory(root / "tmp"));
}

DORIS_TEST_CONFIG(WalManagerTest, SyncDirectoryEntriesAtCreation) {
    config::group_commit_wal_sync_before_ack = true;
}

TEST_F(WalManagerTest, SyncDirectoryEntriesAtCreation) {
    const io::Path root = _wal_dir;
    const auto db = root / "31";
    const auto table = db / "47";
    std::vector<io::Path> synced;
    io::Path fail_at = db;
    wal_manager_test::ScopedSyncPointProcessing sp;
    std::mutex lock;
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "sync_dir",
            [&](auto&& args) {
                std::lock_guard callback_lock(lock);
                auto dir = try_any_cast<io::Path>(args[0]);
                synced.push_back(dir);
                if (dir == fail_at) {
                    *try_any_cast_ret<Status>(args) = {Status::IOError("directory sync failed"),
                                                       true};
                }
            },
            &guard);

    auto create = [&](int64_t id) -> Status {
        std::string label = "sync_at_creation";
        LoadBlockQueue queue(UniqueId(), label, id, 0, 1, std::make_shared<std::atomic_size_t>(0),
                             false, 1000, 1024);
        std::vector<TSlotDescriptor> slots;
        RETURN_IF_ERROR(queue.create_wal(31, 47, id, label, _env->wal_mgr(), slots, 0));
        RETURN_IF_ERROR(queue._v_wal_writer->sync());
        RETURN_IF_ERROR(queue._v_wal_writer->sync());
        return queue.close_wal();
    };
    // mkdir succeeded but syncing the table entry failed. Retry must sync root and db again.
    EXPECT_FALSE(create(800).ok());
    EXPECT_EQ(synced, (std::vector<io::Path> {root, db}));
    fail_at = table;
    synced.clear();
    EXPECT_FALSE(create(800).ok());
    EXPECT_EQ(synced, (std::vector<io::Path> {root, db, table}));
    EXPECT_TRUE(std::filesystem::is_empty(table));
    std::string wal_path;
    EXPECT_FALSE(_env->wal_mgr()->get_wal_path(800, wal_path).ok());
    EXPECT_EQ(0, _env->wal_mgr()->get_wal_queue_size(47));

    // Recreate the empty table directory under concurrent creators. Both must persist
    // root/db/table entries at creation (plus LocalFileWriter::close() syncing table).
    ASSERT_TRUE(std::filesystem::remove(table));
    synced.clear();
    fail_at.clear();
    auto first = std::async(std::launch::async, create, 801);
    auto second = std::async(std::launch::async, create, 802);
    EXPECT_TRUE(first.get().ok());
    EXPECT_TRUE(second.get().ok());
    EXPECT_EQ(2, std::count(synced.begin(), synced.end(), root));
    EXPECT_EQ(2, std::count(synced.begin(), synced.end(), db));
    EXPECT_EQ(4, std::count(synced.begin(), synced.end(), table));
}

DORIS_TEST_CONFIG(WalManagerTest, DisabledWalSyncSkipsDirectorySyncAtCreation) {
    config::group_commit_wal_sync_before_ack = false;
}

TEST_F(WalManagerTest, DisabledWalSyncSkipsDirectorySyncAtCreation) {
    const auto store = std::filesystem::canonical(_wal_dir);
    const auto root = store / "wal_disabled";
    WalManager init_mgr(_env, "");
    init_mgr._wal_dirs = {root.string()};

    std::vector<io::Path> synced;
    wal_manager_test::ScopedSyncPointProcessing sp;
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "sync_dir",
            [&](auto&& args) {
                synced.push_back(try_any_cast<io::Path>(args[0]));
                *try_any_cast_ret<Status>(args) = {Status::OK(), true};
            },
            &guard);

    ASSERT_TRUE(init_mgr._init_wal_dirs().ok());
    EXPECT_TRUE(synced.empty());
    EXPECT_TRUE(std::filesystem::is_directory(root / "tmp"));

    std::string label = "disabled_create";
    LoadBlockQueue queue(UniqueId(), label, 803, 0, 1, std::make_shared<std::atomic_size_t>(0),
                         false, 1000, 1024);
    std::vector<TSlotDescriptor> slots;
    ASSERT_TRUE(queue.create_wal(32, 48, 803, label, _env->wal_mgr(), slots, 0).ok());
    EXPECT_TRUE(synced.empty());
    EXPECT_TRUE(queue.close_wal().ok());
}

DORIS_TEST_CONFIG(WalManagerTest, PreExistingWalRootUnderSearchOnlyParent) {
    config::group_commit_wal_sync_before_ack = true;
}

TEST_F(WalManagerTest, PreExistingWalRootUnderSearchOnlyParent) {
    const auto base = std::filesystem::canonical(_wal_dir);
    const auto preexisting_root = base / "preexisting_wal";
    const auto doris_dir = base / "doris";
    const auto new_root = doris_dir / "wal";
    ASSERT_TRUE(std::filesystem::create_directories(preexisting_root));
    ASSERT_TRUE(std::filesystem::create_directories(doris_dir));

    wal_manager_test::ScopedSyncPointProcessing sp;
    std::vector<io::Path> synced;
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "sync_dir",
            [&](auto&& args) {
                const auto dir = try_any_cast<io::Path>(args[0]);
                synced.push_back(dir);
                if (dir == base) {
                    *try_any_cast_ret<Status>(args) = {
                            Status::Error<ErrorCode::PERMISSION_DENIED>("permission denied"), true};
                    return;
                }
                *try_any_cast_ret<Status>(args) = {Status::OK(), true};
            },
            &guard);

    // Neither a pre-existing WAL root nor a newly created WAL dir under a pre-existing
    // subdirectory should touch an external search-only (0711) ancestor directory.
    WalManager preexisting_mgr(_env, preexisting_root.string());
    ASSERT_TRUE(preexisting_mgr._init_wal_dirs().ok());
    EXPECT_TRUE(synced.empty());

    WalManager nested_mgr(_env, new_root.string());
    ASSERT_TRUE(nested_mgr._init_wal_dirs().ok());
    EXPECT_EQ(synced, (std::vector<io::Path> {doris_dir}));
    EXPECT_TRUE(std::filesystem::is_directory(new_root / "tmp"));
}

TEST_F(WalManagerTest, TestLastReplayWalFailedReason) {
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("WalTable.replay_wals.stop");
    Defer defer([]() { DebugPoints::instance()->remove("WalTable.replay_wals.stop"); });

    const int64_t wal_id = 789;
    const std::string label = "test_last_replay_failed_reason";
    const std::string wal_path = _wal_dir + "/" + std::to_string(_db_id) + "/" +
                                 std::to_string(_tb_id) + "/" + std::to_string(_version_1) + "_" +
                                 std::to_string(_backend_id) + "_" + std::to_string(wal_id) + "_" +
                                 label;
    std::filesystem::copy_file("./be/test/exec/test_data/wal_scanner/wal_version1", wal_path,
                               std::filesystem::copy_options::overwrite_existing);

    WalTable wal_table(_env, _db_id, _tb_id);
    wal_table.add_wal(wal_id, wal_path);
    EXPECT_EQ(wal_table.replay_wals(), Status::OK());
    auto failed_reason = wal_table.get_last_replay_wal_failed_reason();
    EXPECT_NE(failed_reason.find("WalTable.replay_wals.stop"), failed_reason.npos);
    EXPECT_NE(failed_reason.find(wal_path), failed_reason.npos);

    DebugPoints::instance()->remove("WalTable.replay_wals.stop");
    EXPECT_EQ(wal_table.replay_wals(), Status::OK());
    EXPECT_TRUE(wal_table.get_last_replay_wal_failed_reason().empty());
}

TEST_F(WalManagerTest, TestDynamicWalSpaceLimt) {
    // 1T
    size_t available_bytes = 1099511627776;
    size_t wal_limit_bytes;

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "0%");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 0);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "5%");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    wal_limit_bytes = size_t(available_bytes * 0.05);
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, wal_limit_bytes);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "50%");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    wal_limit_bytes = size_t(available_bytes * 0.5);
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, wal_limit_bytes);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "200%");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    wal_limit_bytes = available_bytes * 2;
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, wal_limit_bytes);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "-10%");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::InternalError(""));
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, available_bytes);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "0");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 0);

    // 1M
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "1048576");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 1048576);

    // 1G
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "1073741824");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 1073741824);

    // 100G
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "107374182400");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 107374182400);

    // 1M
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "1M");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 1048576);

    // 1G
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "1G");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 1073741824);

    // 100G
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "100G");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 107374182400);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "-1024");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::InternalError(""));
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, available_bytes);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    test::set_config(config::group_commit_wal_max_disk_limit, "-1M");
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::InternalError(""));
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, available_bytes);
}

} // namespace doris
