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

#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <string>
#include <vector>

#include "common/object_pool.h"
#include "cpp/sync_point.h"
#include "exec/operator/file_scan_operator.h"
#include "exec/scan/file_scanner.h"
#include "io/fs/local_file_system.h"
#include "load/group_commit/group_commit_mgr.h"
#include "runtime/cluster_info.h"
#include "runtime/descriptors.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "runtime/user_function_cache.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris {

class TestSplitSourceConnector : public SplitSourceConnector {
private:
    std::mutex _range_lock;
    TFileScanRange _scan_range;
    int _range_index = 0;

public:
    TestSplitSourceConnector(const TFileScanRange& scan_range) : _scan_range(scan_range) {}

    Status get_next(bool* has_next, TFileRangeDesc* range,
                    const std::atomic_bool* /*scanner_stop*/) override {
        std::lock_guard<std::mutex> l(_range_lock);
        if (_range_index < _scan_range.ranges.size()) {
            *has_next = true;
            *range = _scan_range.ranges[_range_index++];
        } else {
            *has_next = false;
        }
        return Status::OK();
    }

    int num_scan_ranges() override { return _scan_range.ranges.size(); }

    TFileScanRangeParams* get_params() override { return &_scan_range.params; }
};

class WalManagerTest : public testing::Test {
public:
    WalManagerTest() : _runtime_state(TQueryGlobals()), _global_profile("<global profile>") {
        _runtime_state.resize_op_id_to_local_state(-1);
        init();
        _profile = _runtime_state.runtime_profile();
        WARN_IF_ERROR(_runtime_state.init(_unique_id, _query_options, _query_globals, _env),
                      "fail to init _runtime_state");
    }
    void init();
    void generate_scanner(std::shared_ptr<FileScanner>& scanner);

    void TearDown() override {
        Status st = io::global_local_filesystem()->delete_directory(_wal_dir);
        if (!st.ok()) {
            LOG(WARNING) << "fail to delete " << _wal_dir;
        } else {
            LOG(INFO) << "delete " << _wal_dir;
        }
        WARN_IF_ERROR(_scan_node->close(&_runtime_state), "fail to close scan_node")
        WARN_IF_ERROR(io::global_local_filesystem()->delete_directory(_wal_dir),
                      fmt::format("fail to delete dir={}", _wal_dir));
        SAFE_STOP(_env->_wal_manager);
        delete _env->cluster_info();
        _env->clear_wal_mgr();
    }

protected:
    virtual void SetUp() override {}

private:
    void _prepare();
    void _init_desc_table();

    ExecEnv* _env = nullptr;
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

    TupleId _dst_tuple_id = 0;
    RuntimeState _runtime_state;
    RuntimeProfile _global_profile;
    RuntimeProfile* _profile;
    ObjectPool _obj_pool;
    DescriptorTbl* _desc_tbl;
    std::vector<TNetworkAddress> _addresses;
    ScannerCounter _counter;
    std::vector<TExpr> _pre_filter;
    TPlanNode _tnode;
    TUniqueId _unique_id;
    TQueryOptions _query_options;
    TQueryGlobals _query_globals;
    std::shared_ptr<FileScanOperatorX> _scan_node = nullptr;
    std::vector<TFileRangeDesc> _ranges;
    TFileRangeDesc _range_desc;
    TFileScanRange _scan_range;
    std::unique_ptr<ShardedKVCache> _kv_cache = nullptr;
    std::unique_ptr<ClusterInfo> _cluster_info = nullptr;
};

void WalManagerTest::_prepare() {
    Status st = io::global_local_filesystem()->create_directory(_wal_dir);
    if (!st.ok()) {
        LOG(WARNING) << "fail to create dir  " << _wal_dir;
    }
}
void WalManagerTest::_init_desc_table() {
    TDescriptorTable t_desc_table;

    // table descriptors
    TTableDescriptor t_table_desc;

    t_table_desc.id = 0;
    t_table_desc.tableType = TTableType::OLAP_TABLE;
    t_table_desc.numCols = 0;
    t_table_desc.numClusteringCols = 0;
    t_desc_table.tableDescriptors.push_back(t_table_desc);
    t_desc_table.__isset.tableDescriptors = true;

    int next_slot_id = 1;
    // TSlotDescriptor
    // int offset = 1;
    // int i = 0;
    // c1
    {
        TSlotDescriptor slot_desc;

        slot_desc.id = next_slot_id++;
        slot_desc.parent = 0;
        TTypeDesc type;
        {
            TTypeNode node;
            node.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar_type;
            scalar_type.__set_type(TPrimitiveType::VARCHAR);
            scalar_type.__set_len(32);
            node.__set_scalar_type(scalar_type);
            type.types.push_back(node);
        }
        slot_desc.slotType = type;
        slot_desc.columnPos = 0;
        slot_desc.byteOffset = 0;
        slot_desc.nullIndicatorByte = 0;
        slot_desc.nullIndicatorBit = -1;
        slot_desc.colName = "c1";
        slot_desc.slotIdx = 1;
        slot_desc.col_unique_id = 0;

        t_desc_table.slotDescriptors.push_back(slot_desc);
    }
    // c2
    {
        TSlotDescriptor slot_desc;

        slot_desc.id = next_slot_id++;
        slot_desc.parent = 0;
        TTypeDesc type;
        {
            TTypeNode node;
            node.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar_type;
            scalar_type.__set_type(TPrimitiveType::VARCHAR);
            scalar_type.__set_len(32);
            node.__set_scalar_type(scalar_type);
            type.types.push_back(node);
        }
        slot_desc.slotType = type;
        slot_desc.columnPos = 1;
        slot_desc.byteOffset = 4;
        slot_desc.nullIndicatorByte = 0;
        slot_desc.nullIndicatorBit = -1;
        slot_desc.colName = "c2";
        slot_desc.slotIdx = 2;
        slot_desc.col_unique_id = 1;

        t_desc_table.slotDescriptors.push_back(slot_desc);
    }
    // c3
    {
        TSlotDescriptor slot_desc;

        slot_desc.id = next_slot_id++;
        slot_desc.parent = 0;
        TTypeDesc type;
        {
            TTypeNode node;
            node.__set_type(TTypeNodeType::SCALAR);
            TScalarType scalar_type;
            scalar_type.__set_type(TPrimitiveType::VARCHAR);
            scalar_type.__set_len(32);
            node.__set_scalar_type(scalar_type);
            type.types.push_back(node);
        }
        slot_desc.slotType = type;
        slot_desc.columnPos = 2;
        slot_desc.byteOffset = 8;
        slot_desc.nullIndicatorByte = 0;
        slot_desc.nullIndicatorBit = -1;
        slot_desc.colName = "c3";
        slot_desc.slotIdx = 3;
        slot_desc.col_unique_id = 2;

        t_desc_table.slotDescriptors.push_back(slot_desc);
    }

    t_desc_table.__isset.slotDescriptors = true;
    {
        // TTupleDescriptor dest
        TTupleDescriptor t_tuple_desc;
        t_tuple_desc.id = 0;
        t_tuple_desc.byteSize = 12;
        t_tuple_desc.numNullBytes = 0;
        t_tuple_desc.tableId = 0;
        t_tuple_desc.__isset.tableId = true;
        t_desc_table.tupleDescriptors.push_back(t_tuple_desc);
    }

    auto st = DescriptorTbl::create(&_obj_pool, t_desc_table, &_desc_tbl);

    _runtime_state.set_desc_tbl(_desc_tbl);
}

void WalManagerTest::init() {
    config::group_commit_wal_max_disk_limit = "100M";
    _prepare();
    _init_desc_table();
    WARN_IF_ERROR(io::global_local_filesystem()->create_directory(
                          _wal_dir + "/" + std::to_string(_db_id) + "/" + std::to_string(_tb_id)),
                  "fail to creat directory");

    // Node Id
    _tnode.node_id = 0;
    _tnode.node_type = TPlanNodeType::FILE_SCAN_NODE;
    _tnode.num_children = 0;
    _tnode.limit = -1;
    _tnode.row_tuples.push_back(0);
    _tnode.nullable_tuples.push_back(false);
    _tnode.file_scan_node.tuple_id = 0;
    _tnode.__isset.file_scan_node = true;

    _scan_node = std::make_shared<FileScanOperatorX>(&_obj_pool, _tnode, 0, *_desc_tbl, 1);
    _scan_node->_output_tuple_desc = _runtime_state.desc_tbl().get_tuple_descriptor(_dst_tuple_id);
    WARN_IF_ERROR(_scan_node->init(_tnode, &_runtime_state), "fail to init scan_node");
    WARN_IF_ERROR(_scan_node->prepare(&_runtime_state), "fail to prepare scan_node");

    auto local_state = FileScanLocalState::create_unique(&_runtime_state, _scan_node.get());
    std::vector<TScanRangeParams> scan_ranges;
    LocalStateInfo info {.parent_profile = &_global_profile,
                         .scan_ranges = scan_ranges,
                         .shared_state = nullptr,
                         .shared_state_map = {},
                         .task_idx = 0};
    WARN_IF_ERROR(local_state->init(&_runtime_state, info), "fail to init local_state");
    _runtime_state.emplace_local_state(_scan_node->operator_id(), std::move(local_state));

    _range_desc.start_offset = 0;
    _range_desc.size = 1000;
    _ranges.push_back(_range_desc);
    _scan_range.ranges = _ranges;
    _scan_range.__isset.params = true;
    _scan_range.params.format_type = TFileFormatType::FORMAT_WAL;
    _kv_cache.reset(new ShardedKVCache(48));
    _env = ExecEnv::GetInstance();
    _env->set_cluster_info(new ClusterInfo());
    _env->_cluster_info->master_fe_addr.hostname = "host name";
    _env->_cluster_info->master_fe_addr.port = _backend_id;
    _env->_cluster_info->backend_id = 1001;
    _env->set_wal_mgr(WalManager::create_unique(_env, _wal_dir));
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

void WalManagerTest::generate_scanner(std::shared_ptr<FileScanner>& scanner) {
    auto split_source = std::make_shared<TestSplitSourceConnector>(_scan_range);
    std::unordered_map<std::string, int> _colname_to_slot_id;
    scanner = std::make_shared<FileScanner>(
            &_runtime_state, &(_runtime_state.get_local_state(0)->cast<FileScanLocalState>()), -1,
            split_source, _profile, _kv_cache.get(), &_colname_to_slot_id);
    scanner->_is_load = false;
    VExprContextSPtrs _conjuncts;
    WARN_IF_ERROR(scanner->init(&_runtime_state, _conjuncts), "fail to prepare scanner");
}

TEST_F(WalManagerTest, read_block_normal) {
    // read wal file with wal_version=0
    _runtime_state._wal_id = _txn_id_1;
    std::shared_ptr<FileScanner> scanner = nullptr;
    generate_scanner(scanner);
    std::unique_ptr<Block> block(new Block());
    bool eof = false;
    auto st = scanner->get_block(&_runtime_state, block.get(), &eof);
    ASSERT_TRUE(st.ok());
    EXPECT_EQ(3, block->rows());
    block->clear();
    st = scanner->get_block(&_runtime_state, block.get(), &eof);
    ASSERT_TRUE(st.ok());
    EXPECT_EQ(0, block->rows());
    ASSERT_TRUE(eof);
    WARN_IF_ERROR(scanner->close(&_runtime_state), "fail to close scanner");
    // read wal file with wal_version=1
    eof = false;
    _runtime_state._wal_id = _txn_id_2;
    generate_scanner(scanner);
    st = scanner->get_block(&_runtime_state, block.get(), &eof);
    ASSERT_TRUE(st.ok());
    EXPECT_EQ(3, block->rows());
    block->clear();
    st = scanner->get_block(&_runtime_state, block.get(), &eof);
    ASSERT_TRUE(st.ok());
    EXPECT_EQ(0, block->rows());
    ASSERT_TRUE(eof);
    WARN_IF_ERROR(scanner->close(&_runtime_state), "fail to close scanner");
}

TEST_F(WalManagerTest, read_block_fail_with_not_equal) {
    auto sp = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard1;
    sp->set_call_back(
            "WalReader::set_column_id_count",
            [](auto&& args) { *try_any_cast<int64_t*>(args[0]) = 2; }, &guard1);
    SyncPoint::CallbackGuard guard2;
    sp->set_call_back(
            "WalReader::set_out_block_column_size",
            [](auto&& args) { *try_any_cast<size_t*>(args[0]) = 2; }, &guard2);
    sp->enable_processing();

    _runtime_state._wal_id = _txn_id_1;
    std::shared_ptr<FileScanner> scanner = nullptr;
    generate_scanner(scanner);
    std::unique_ptr<Block> block(new Block());
    bool eof = false;
    auto st = scanner->get_block(&_runtime_state, block.get(), &eof);
    ASSERT_FALSE(st.ok());
    auto msg = st.to_string();
    auto pos = msg.find("not equal");
    ASSERT_TRUE(pos != msg.npos);
    WARN_IF_ERROR(scanner->close(&_runtime_state), "fail to close scanner");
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

TEST_F(WalManagerTest, DefaultWalRootSyncStopsAtStorePath) {
    const bool origin_sync_before_ack = config::group_commit_wal_sync_before_ack;
    config::group_commit_wal_sync_before_ack = true;
    Defer restore_config([origin_sync_before_ack]() {
        config::group_commit_wal_sync_before_ack = origin_sync_before_ack;
    });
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

TEST_F(WalManagerTest, PersistNestedWalRootBeforeUse) {
    const bool origin_sync_before_ack = config::group_commit_wal_sync_before_ack;
    config::group_commit_wal_sync_before_ack = true;
    Defer restore_config([origin_sync_before_ack]() {
        config::group_commit_wal_sync_before_ack = origin_sync_before_ack;
    });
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

TEST_F(WalManagerTest, SyncDirectoryEntriesAtCreation) {
    const bool origin_sync_before_ack = config::group_commit_wal_sync_before_ack;
    config::group_commit_wal_sync_before_ack = true;
    Defer restore_config([origin_sync_before_ack]() {
        config::group_commit_wal_sync_before_ack = origin_sync_before_ack;
    });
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
                             false, 1000, 1024, DataTypes {});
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

TEST_F(WalManagerTest, DisabledWalSyncSkipsDirectorySyncAtCreation) {
    const bool origin_sync_before_ack = config::group_commit_wal_sync_before_ack;
    config::group_commit_wal_sync_before_ack = false;
    Defer restore_config([origin_sync_before_ack]() {
        config::group_commit_wal_sync_before_ack = origin_sync_before_ack;
    });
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
                         false, 1000, 1024, DataTypes {});
    std::vector<TSlotDescriptor> slots;
    ASSERT_TRUE(queue.create_wal(32, 48, 803, label, _env->wal_mgr(), slots, 0).ok());
    EXPECT_TRUE(synced.empty());
    EXPECT_TRUE(queue.close_wal().ok());
}

TEST_F(WalManagerTest, PreExistingWalRootUnderSearchOnlyParent) {
    const bool origin_sync_before_ack = config::group_commit_wal_sync_before_ack;
    config::group_commit_wal_sync_before_ack = true;
    Defer restore_config([origin_sync_before_ack]() {
        config::group_commit_wal_sync_before_ack = origin_sync_before_ack;
    });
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
    const auto origin_enable_debug_points = config::enable_debug_points;
    config::enable_debug_points = true;
    DebugPoints::instance()->add("WalTable.replay_wals.stop");
    Defer defer([origin_enable_debug_points]() {
        DebugPoints::instance()->remove("WalTable.replay_wals.stop");
        config::enable_debug_points = origin_enable_debug_points;
    });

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
    config::group_commit_wal_max_disk_limit = "0%";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 0);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "5%";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    wal_limit_bytes = size_t(available_bytes * 0.05);
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, wal_limit_bytes);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "50%";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    wal_limit_bytes = size_t(available_bytes * 0.5);
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, wal_limit_bytes);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "200%";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    wal_limit_bytes = available_bytes * 2;
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, wal_limit_bytes);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "-10%";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::InternalError(""));
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, available_bytes);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "0";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 0);

    // 1M
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "1048576";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 1048576);

    // 1G
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "1073741824";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 1073741824);

    // 100G
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "107374182400";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 107374182400);

    // 1M
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "1M";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 1048576);

    // 1G
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "1G";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 1073741824);

    // 100G
    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "100G";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::OK());
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, 107374182400);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "-1024";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::InternalError(""));
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, available_bytes);

    _env->wal_mgr()->wal_limit_test_bytes = available_bytes;
    config::group_commit_wal_max_disk_limit = "-1M";
    EXPECT_EQ(_env->wal_mgr()->_init_wal_dirs_info(), Status::InternalError(""));
    EXPECT_EQ(_env->wal_mgr()->wal_limit_test_bytes, available_bytes);
}

} // namespace doris
