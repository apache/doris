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

#include <bvar/bvar.h>
#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cloud/cloud_delta_writer.h"
#include "cloud/cloud_engine_calc_delete_bitmap_task.h"
#include "cloud/cloud_rowset_builder.h"
#include "cloud/cloud_storage_engine.h"
#include "cloud/cloud_tablet.h"
#include "cloud/cloud_tablet_mgr.h"
#include "cloud/config.h"
#include "common/config.h"
#include "core/block/block.h"
#include "core/field.h"
#include "io/fs/local_file_system.h"
#include "io/fs/remote_file_system.h"
#include "load/delta_writer/delta_writer_context.h"
#include "load/memtable/memtable_flush_executor.h"
#include "load/memtable/memtable_memory_limiter.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "storage/delete/calc_delete_bitmap_executor.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/storage_policy.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet_info.h"
#include "testutil/creators.h"
#include "testutil/test_config.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"
#include "util/threadpool.h"
#include "util/time.h"

namespace doris {
extern bvar::Adder<int> g_delete_bitmap_backpressure_waiting_threads;

namespace cloud_delete_bitmap_backpressure_test {

constexpr int64_t kStorageResourceId = 6775972001;

class LocalRemoteFileSystem final : public io::RemoteFileSystem {
public:
    explicit LocalRemoteFileSystem(std::string root_path)
            : RemoteFileSystem(std::move(root_path), std::to_string(kStorageResourceId),
                               io::FileSystemType::BROKER) {}

private:
    Status create_file_impl(const io::Path& file, io::FileWriterPtr* writer,
                            const io::FileWriterOptions* opts) override {
        return io::global_local_filesystem()->create_file(file, writer, opts);
    }
    Status create_directory_impl(const io::Path& dir, bool failed_if_exists) override {
        return io::global_local_filesystem()->create_directory(dir, failed_if_exists);
    }
    Status delete_file_impl(const io::Path& file) override {
        return io::global_local_filesystem()->delete_file(file);
    }
    Status batch_delete_impl(const std::vector<io::Path>& files) override {
        return io::global_local_filesystem()->batch_delete(files);
    }
    Status delete_directory_impl(const io::Path& dir) override {
        return io::global_local_filesystem()->delete_directory(dir);
    }
    Status exists_impl(const io::Path& path, bool* res) const override {
        return io::global_local_filesystem()->exists(path, res);
    }
    Status file_size_impl(const io::Path& file, int64_t* file_size) const override {
        return io::global_local_filesystem()->file_size(file, file_size);
    }
    Status list_impl(const io::Path& dir, bool only_file, std::vector<io::FileInfo>* files,
                     bool* exists) override {
        return io::global_local_filesystem()->list(dir, only_file, files, exists);
    }
    Status rename_impl(const io::Path& orig_name, const io::Path& new_name) override {
        return io::global_local_filesystem()->rename(orig_name, new_name);
    }
    Status upload_impl(const io::Path& local_file, const io::Path& remote_file) override {
        return io::global_local_filesystem()->link_file(local_file, remote_file);
    }
    Status batch_upload_impl(const std::vector<io::Path>& local_files,
                             const std::vector<io::Path>& remote_files) override {
        for (size_t i = 0; i < local_files.size(); ++i) {
            RETURN_IF_ERROR(upload_impl(local_files[i], remote_files[i]));
        }
        return Status::OK();
    }
    Status download_impl(const io::Path& remote_file, const io::Path& local_file) override {
        return io::global_local_filesystem()->link_file(remote_file, local_file);
    }
    Status open_file_internal(const io::Path& file, io::FileReaderSPtr* reader,
                              const io::FileReaderOptions& opts) override {
        return io::global_local_filesystem()->open_file(file, reader, &opts);
    }
};

template <typename Pred>
bool wait_until(Pred&& pred, std::chrono::milliseconds timeout = std::chrono::seconds(10)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!pred()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return true;
}

class CloudDeleteBitmapBackpressureTest : public testing::Test {
protected:
    void SetUp() override {
        auto* env = ExecEnv::GetInstance();
        _saved_engine = std::move(env->_storage_engine);
        _saved_limiter = std::move(env->_memtable_memory_limiter);

        test::set_config(config::deploy_mode, std::string("cloud"));
        test::set_config(config::cloud_unique_id, std::string("dbm-bp-ut"));
        test::set_config(config::cloud_mow_sync_rowsets_when_load_txn_begin, false);
        test::set_config(config::enable_file_cache, false);
        test::set_config(config::calc_delete_bitmap_max_thread, 1);
        test::set_config(config::calc_delete_bitmap_for_load_max_thread, 1);
        test::set_config(config::enable_delete_bitmap_backpressure, true);

        _root = (std::filesystem::current_path() / "ut_dir" / "cloud_delete_bitmap_bp").string();
        test::set_config(config::storage_root_path, _root);
        ASSERT_TRUE(io::global_local_filesystem()->delete_directory(_root).ok());
        ASSERT_TRUE(io::global_local_filesystem()->create_directory(_root).ok());

        _attach = std::make_unique<AttachTask>(MemTrackerLimiter::create_shared(
                MemTrackerLimiter::Type::OTHER, "CloudDeleteBitmapBackpressureTest"));

        auto engine = std::make_unique<CloudStorageEngine>(EngineOptions {});
        engine->init_calc_delete_bitmap_executor_for_UT();
        engine->_memtable_flush_executor = std::make_unique<MemTableFlushExecutor>();
        engine->_memtable_flush_executor->init(1);
        ASSERT_TRUE(ThreadPoolBuilder("UtTabletCalDeleteBitmapPool")
                            .set_min_threads(1)
                            .set_max_threads(1)
                            .build(&engine->_calc_tablet_delete_bitmap_task_thread_pool)
                            .ok());
        auto fs = std::make_shared<LocalRemoteFileSystem>(_root);
        engine->set_latest_fs(fs);
        put_storage_resource(kStorageResourceId, StorageResource {fs}, 0);

        _engine = engine.get();
        env->set_storage_engine(std::move(engine));

        auto limiter = std::make_unique<MemTableMemoryLimiter>();
        ASSERT_TRUE(limiter->init(int64_t {1024} * 1024 * 1024).ok());
        _limiter = limiter.get();
        env->_memtable_memory_limiter = std::move(limiter);
    }

    void TearDown() override {
        auto* env = ExecEnv::GetInstance();
        _limiter = nullptr;
        _engine = nullptr;
        env->set_memtable_memory_limiter(nullptr);
        env->set_storage_engine(nullptr);
        delete_storage_resource(kStorageResourceId);
        env->_storage_engine = std::move(_saved_engine);
        env->_memtable_memory_limiter = std::move(_saved_limiter);
        _attach.reset();
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(_root).ok());
    }

    std::shared_ptr<CloudTablet> create_tablet(int64_t tablet_id, int64_t table_id, bool mow) {
        auto req = testutil::create_tablet_request(
                tablet_id, table_id, 83001, 1, mow ? TKeysType::UNIQUE_KEYS : TKeysType::DUP_KEYS,
                {{"k1", TPrimitiveType::INT, true}, {"v1", TPrimitiveType::INT, false}});
        req.__set_enable_unique_key_merge_on_write(mow);
        std::unordered_map<uint32_t, uint32_t> ids {{0, 0}, {1, 1}};
        auto meta = TabletMeta::create(req, TabletUid::gen_uid(), 0, 2, ids);
        auto tablet = std::make_shared<CloudTablet>(*_engine, meta);
        auto rs_meta = std::make_shared<RowsetMeta>();
        rs_meta->set_rowset_type(BETA_ROWSET);
        rs_meta->set_rowset_state(VISIBLE);
        rs_meta->set_tablet_id(tablet_id);
        rs_meta->set_tablet_schema_hash(req.tablet_schema.schema_hash);
        rs_meta->set_tablet_schema(tablet->tablet_schema());
        rs_meta->set_version(Version(0, 1));
        rs_meta->set_segments_overlap(OVERLAP_UNKNOWN);
        RowsetSharedPtr rowset;
        EXPECT_TRUE(
                RowsetFactory::create_rowset(tablet->tablet_schema(), "", rs_meta, &rowset).ok());
        {
            std::unique_lock meta_lock(tablet->get_header_lock());
            tablet->add_rowsets({rowset}, false, meta_lock);
            tablet->set_cumulative_layer_point(2);
        }
        _engine->tablet_mgr().put_tablet_for_UT(tablet);
        EXPECT_TRUE(io::global_local_filesystem()
                            ->create_directory(fmt::format("{}/data/{}", _root, tablet_id))
                            .ok());
        return tablet;
    }

    std::unique_ptr<CloudDeltaWriter> create_writer(const std::shared_ptr<CloudTablet>& tablet,
                                                    int64_t table_id, int64_t txn_id,
                                                    bool high_priority, ObjectPool* obj_pool,
                                                    RuntimeProfile* profile) {
        auto desc = testutil::create_descriptor_table(
                {{TYPE_INT, "k1", false}, {TYPE_INT, "v1", false}});
        DescriptorTbl* desc_tbl = nullptr;
        EXPECT_TRUE(DescriptorTbl::create(obj_pool, desc, &desc_tbl).ok());
        auto* tuple_desc = desc_tbl->get_tuple_descriptor(0);

        TColumn k1;
        k1.column_name = "k1";
        k1.__set_is_key(true);
        k1.column_type.type = TPrimitiveType::INT;
        TColumn v1;
        v1.column_name = "v1";
        v1.__set_is_key(false);
        v1.column_type.type = TPrimitiveType::INT;

        auto schema_param =
                testutil::create_table_schema_param(desc, 82001, tablet->schema_hash(), {k1, v1});
        schema_param->_table_id = table_id;

        WriteRequest req;
        req.tablet_id = tablet->tablet_id();
        req.schema_hash = tablet->schema_hash();
        req.txn_id = txn_id;
        req.partition_id = tablet->partition_id();
        req.tuple_desc = tuple_desc;
        req.slots = &tuple_desc->slots();
        req.is_high_priority = high_priority;
        req.enable_table_memtable_backpressure = false;
        req.table_schema_param = schema_param;
        req.load_cancel_status = std::make_shared<AtomicStatus>();

        auto writer = std::make_unique<CloudDeltaWriter>(*_engine, req, profile, UniqueId {81, 1});
        static_cast<CloudRowsetBuilder*>(writer->_rowset_builder.get())
                ->set_skip_writing_rowset_metadata(true);
        EXPECT_TRUE(CloudDeltaWriter::batch_init({writer.get()}).ok());
        return writer;
    }

    static Block make_block(const std::shared_ptr<CloudTablet>& tablet, int rows) {
        auto block = tablet->tablet_schema()->create_storage_block();
        auto guard = block.mutate_columns_scoped();
        auto& cols = guard.mutable_columns();
        for (int i = 0; i < rows; ++i) {
            cols[0]->insert(Field::create_field<PrimitiveType::TYPE_INT>(i));
            cols[1]->insert(Field::create_field<PrimitiveType::TYPE_INT>(i * 10));
        }
        return block;
    }

    static DorisVector<uint32_t> row_idxs(int rows) {
        DorisVector<uint32_t> idxs;
        idxs.reserve(rows);
        for (int i = 0; i < rows; ++i) {
            idxs.push_back(static_cast<uint32_t>(i));
        }
        return idxs;
    }

    std::string _root;
    std::unique_ptr<BaseStorageEngine> _saved_engine;
    std::unique_ptr<MemTableMemoryLimiter> _saved_limiter;
    std::unique_ptr<AttachTask> _attach;
    CloudStorageEngine* _engine = nullptr;
    MemTableMemoryLimiter* _limiter = nullptr;
};

TEST_F(CloudDeleteBitmapBackpressureTest, SnapshotHasQueuedTasks) {
    DeleteBitmapQueueSnapshot snap;
    EXPECT_FALSE(snap.has_queued_tasks());

    // LoadCalcDeleteBitmapThreadPool backlog alone does not trigger backpressure.
    snap.load_queued = 1;
    EXPECT_FALSE(snap.has_queued_tasks());
    snap.load_queued = 0;

    snap.commit_seg_queued = 1;
    EXPECT_TRUE(snap.has_queued_tasks());
    snap.commit_seg_queued = 0;

    snap.commit_tablet_queued = 1;
    EXPECT_TRUE(snap.has_queued_tasks());
    snap.commit_tablet_queued = 0;

    EXPECT_FALSE(snap.has_queued_tasks());
}

TEST_F(CloudDeleteBitmapBackpressureTest,
       BackpressureTriggersOnCommitPoolsOnlyAndReleasesWhenDrained) {
    auto verify_pool = [&](auto submit_task, auto wait_pool) {
        const int baseline_waiters = g_delete_bitmap_backpressure_waiting_threads.get_value();
        CountDownLatch blocker_entered(1);
        CountDownLatch release_blocker(1);
        CountDownLatch release_queued(1);
        Defer cleanup {[&] {
            release_blocker.count_down();
            release_queued.count_down();
            wait_pool();
        }};

        submit_task([&] {
            blocker_entered.count_down();
            release_blocker.wait();
        });
        ASSERT_TRUE(blocker_entered.wait_for(std::chrono::seconds(10)));

        // Enqueue 2 tasks so at least 1 remains queued after releasing only the blocker.
        for (int i = 0; i < 2; ++i) {
            submit_task([&] { release_queued.wait(); });
        }
        EXPECT_TRUE(_limiter->is_delete_bitmap_backpressure_active());

        auto waiter = std::async(std::launch::async, [&] {
            _limiter->handle_delete_bitmap_backpressure([] { return false; });
        });
        ASSERT_TRUE(wait_until([&] {
            return g_delete_bitmap_backpressure_waiting_threads.get_value() == baseline_waiters + 1;
        }));

        // Release only the blocker: 1 queued task starts running, leaving 1 still queued.
        release_blocker.count_down();
        EXPECT_EQ(waiter.wait_for(std::chrono::milliseconds(30)), std::future_status::timeout);

        // Drain the remaining queued tasks; waiter must exit cleanly with zero counter leak.
        release_queued.count_down();
        wait_pool();
        ASSERT_EQ(waiter.wait_for(std::chrono::seconds(10)), std::future_status::ready);
        waiter.get();
        EXPECT_EQ(g_delete_bitmap_backpressure_waiting_threads.get_value(), baseline_waiters);
        EXPECT_FALSE(_limiter->is_delete_bitmap_backpressure_active());
    };

    // Pool 1: LoadCalcDeleteBitmapThreadPool alone must NOT trigger backpressure.
    {
        const int baseline_waiters = g_delete_bitmap_backpressure_waiting_threads.get_value();
        auto token = _engine->calc_delete_bitmap_executor_for_load()->create_token();
        CountDownLatch blocker_entered(1);
        CountDownLatch release_blocker(1);
        CountDownLatch release_queued(1);
        Defer cleanup {[&] {
            release_blocker.count_down();
            release_queued.count_down();
            EXPECT_TRUE(token->wait().ok());
        }};
        ASSERT_TRUE(token->submit_func([&] {
                             blocker_entered.count_down();
                             release_blocker.wait();
                             return Status::OK();
                         }).ok());
        ASSERT_TRUE(blocker_entered.wait_for(std::chrono::seconds(10)));
        for (int i = 0; i < 2; ++i) {
            ASSERT_TRUE(token->submit_func([&] {
                                 release_queued.wait();
                                 return Status::OK();
                             }).ok());
        }
        EXPECT_FALSE(_limiter->is_delete_bitmap_backpressure_active());
        _limiter->handle_delete_bitmap_backpressure([] { return false; });
        EXPECT_EQ(g_delete_bitmap_backpressure_waiting_threads.get_value(), baseline_waiters);
    }

    // Pool 2: TabletCalcDeleteBitmapThreadPool
    {
        auto token = _engine->calc_delete_bitmap_executor()->create_token();
        ASSERT_NO_FATAL_FAILURE(verify_pool(
                [&](std::function<void()> fn) {
                    ASSERT_TRUE(token->submit_func([fn = std::move(fn)] {
                                         fn();
                                         return Status::OK();
                                     }).ok());
                },
                [&] { EXPECT_TRUE(token->wait().ok()); }));
    }

    // Pool 3: TabletCalDeleteBitmapThreadPool
    {
        auto token = _engine->calc_tablet_delete_bitmap_task_thread_pool().new_token(
                ThreadPool::ExecutionMode::CONCURRENT);
        ASSERT_NO_FATAL_FAILURE(verify_pool(
                [&](std::function<void()> fn) {
                    ASSERT_TRUE(token->submit_func(std::move(fn)).ok());
                },
                [&] { token->wait(); }));
    }
}

TEST_F(CloudDeleteBitmapBackpressureTest, BackpressureRespectsToggleCancelAndLockIsolation) {
    auto token = _engine->calc_delete_bitmap_executor()->create_token();
    CountDownLatch entered(1);
    CountDownLatch release(1);
    Defer cleanup {[&] {
        release.count_down();
        EXPECT_TRUE(token->wait().ok());
    }};
    ASSERT_TRUE(token->submit_func([&] {
                         entered.count_down();
                         release.wait();
                         return Status::OK();
                     }).ok());
    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));
    ASSERT_TRUE(token->submit_func([] { return Status::OK(); }).ok());

    const int baseline_waiters = g_delete_bitmap_backpressure_waiting_threads.get_value();

    // 1. Toggle off: returns immediately without waiting.
    test::set_config(config::enable_delete_bitmap_backpressure, false);
    EXPECT_FALSE(_limiter->is_delete_bitmap_backpressure_active());
    _limiter->handle_delete_bitmap_backpressure([] { return false; });
    EXPECT_EQ(g_delete_bitmap_backpressure_waiting_threads.get_value(), baseline_waiters);
    test::set_config(config::enable_delete_bitmap_backpressure, true);

    // 2. While waiting in delete bitmap backpressure, MemTableMemoryLimiter::_lock is NOT held,
    // so refresh_mem_tracker() from another thread succeeds without blocking, and cancel_check
    // wakes the waiter promptly.
    std::atomic<bool> cancelled {false};
    auto waiter = std::async(std::launch::async, [&] {
        _limiter->handle_delete_bitmap_backpressure([&] { return cancelled.load(); });
    });
    ASSERT_TRUE(wait_until([&] {
        return g_delete_bitmap_backpressure_waiting_threads.get_value() == baseline_waiters + 1;
    }));

    auto lock_probe = std::async(std::launch::async, [&] { _limiter->refresh_mem_tracker(); });
    EXPECT_EQ(lock_probe.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    lock_probe.get();

    cancelled.store(true);
    ASSERT_EQ(waiter.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    waiter.get();
    EXPECT_EQ(g_delete_bitmap_backpressure_waiting_threads.get_value(), baseline_waiters);

    // 3. Disabling enable_delete_bitmap_backpressure at runtime wakes an active waiter promptly.
    auto toggle_waiter = std::async(std::launch::async, [&] {
        _limiter->handle_delete_bitmap_backpressure([] { return false; });
    });
    ASSERT_TRUE(wait_until([&] {
        return g_delete_bitmap_backpressure_waiting_threads.get_value() == baseline_waiters + 1;
    }));
    test::set_config(config::enable_delete_bitmap_backpressure, false);
    ASSERT_EQ(toggle_waiter.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    toggle_waiter.get();
    EXPECT_EQ(g_delete_bitmap_backpressure_waiting_threads.get_value(), baseline_waiters);
}

TEST_F(CloudDeleteBitmapBackpressureTest, SoftLimitFlushPrefersNonMowDuringBackpressure) {
    auto mow_tablet = create_tablet(81001, 80001, true);
    auto dup_tablet = create_tablet(81002, 80002, false);

    ObjectPool obj_pool;
    RuntimeProfile profile("SoftLimitFlushPrefersNonMow");
    auto mow_writer = create_writer(mow_tablet, 80001, 90001, false, &obj_pool, &profile);
    auto dup_writer = create_writer(dup_tablet, 80002, 90002, false, &obj_pool, &profile);

    // Write more rows into the MoW writer so it has a larger active memtable than the Dup writer.
    auto mow_block = make_block(mow_tablet, 200);
    auto dup_block = make_block(dup_tablet, 20);
    ASSERT_TRUE(
            mow_writer->write(&mow_block, TabletAddRowsPayload {.row_idxs = row_idxs(200)}).ok());
    ASSERT_TRUE(
            dup_writer->write(&dup_block, TabletAddRowsPayload {.row_idxs = row_idxs(20)}).ok());

    const int64_t mow_mem = mow_writer->_memtable_writer->active_memtable_mem_consumption();
    const int64_t dup_mem = dup_writer->_memtable_writer->active_memtable_mem_consumption();
    ASSERT_GT(mow_mem, dup_mem);
    ASSERT_GT(dup_mem, 0);

    // Trigger delete bitmap backpressure via TabletCalcDeleteBitmapThreadPool backlog.
    auto token = _engine->calc_delete_bitmap_executor()->create_token();
    CountDownLatch entered(1);
    CountDownLatch release(1);
    Defer cleanup {[&] {
        release.count_down();
        EXPECT_TRUE(token->wait().ok());
        EXPECT_TRUE(mow_writer->wait_flush().ok());
        EXPECT_TRUE(dup_writer->wait_flush().ok());
    }};
    ASSERT_TRUE(token->submit_func([&] {
                         entered.count_down();
                         release.wait();
                         return Status::OK();
                     }).ok());
    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(token->submit_func([] { return Status::OK(); }).ok());
    }
    ASSERT_TRUE(_limiter->is_delete_bitmap_backpressure_active());

    // Under soft limit during delete bitmap backpressure, requesting dup_mem should flush the
    // non-MoW writer first and leave the larger MoW active memtable untouched.
    int64_t flushed = _limiter->_flush_active_memtables(dup_mem, /*hard_limit=*/false);
    EXPECT_EQ(flushed, dup_mem);
    EXPECT_EQ(dup_writer->_memtable_writer->active_memtable_mem_consumption(), 0);
    EXPECT_EQ(mow_writer->_memtable_writer->active_memtable_mem_consumption(), mow_mem);

    // Refill Dup writer with a smaller active memtable again; under hard limit, OOM protection
    // takes precedence and the larger MoW writer is flushed first.
    ASSERT_TRUE(
            dup_writer->write(&dup_block, TabletAddRowsPayload {.row_idxs = row_idxs(20)}).ok());
    const int64_t dup_mem_2 = dup_writer->_memtable_writer->active_memtable_mem_consumption();
    ASSERT_GT(mow_mem, dup_mem_2);

    flushed = _limiter->_flush_active_memtables(dup_mem_2, /*hard_limit=*/true);
    EXPECT_EQ(flushed, mow_mem);
    EXPECT_EQ(mow_writer->_memtable_writer->active_memtable_mem_consumption(), 0);
    EXPECT_EQ(dup_writer->_memtable_writer->active_memtable_mem_consumption(), dup_mem_2);
}

TEST_F(CloudDeleteBitmapBackpressureTest, CloudDeltaWriterWriteBackpressuresMowLoads) {
    auto mow_tablet = create_tablet(81011, 80011, true);
    auto dup_tablet = create_tablet(81012, 80012, false);

    ObjectPool obj_pool;
    RuntimeProfile profile("CloudDeltaWriterBackpressure");
    auto mow_normal = create_writer(mow_tablet, 80011, 90011, false, &obj_pool, &profile);
    auto mow_high_prio = create_writer(mow_tablet, 80011, 90012, true, &obj_pool, &profile);
    auto dup_normal = create_writer(dup_tablet, 80012, 90013, false, &obj_pool, &profile);

    EXPECT_TRUE(mow_normal->_is_unique_mow.load());
    EXPECT_TRUE(mow_high_prio->_is_unique_mow.load());
    EXPECT_FALSE(dup_normal->_is_unique_mow.load());
    EXPECT_EQ(mow_normal->_rowset_builder->_calc_delete_bitmap_token->_thread_token->_pool,
              _engine->calc_delete_bitmap_executor_for_load()->_thread_pool.get());

    // Toggling enable_delete_bitmap_pool_isolation off restores the legacy pool wiring
    // for A/B comparison without restarting BE.
    test::set_config(config::enable_delete_bitmap_pool_isolation, false);
    auto mow_legacy_pool = create_writer(mow_tablet, 80011, 90014, false, &obj_pool, &profile);
    EXPECT_EQ(mow_legacy_pool->_rowset_builder->_calc_delete_bitmap_token->_thread_token->_pool,
              _engine->calc_delete_bitmap_executor()->_thread_pool.get());
    test::set_config(config::enable_delete_bitmap_pool_isolation, true);

    auto token = _engine->calc_delete_bitmap_executor()->create_token();
    CountDownLatch entered(1);
    CountDownLatch release(1);
    Defer cleanup {[&] {
        release.count_down();
        EXPECT_TRUE(token->wait().ok());
    }};
    ASSERT_TRUE(token->submit_func([&] {
                         entered.count_down();
                         release.wait();
                         return Status::OK();
                     }).ok());
    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(token->submit_func([] { return Status::OK(); }).ok());
    }

    auto dup_block = make_block(dup_tablet, 1);
    auto mow_block = make_block(mow_tablet, 1);
    const int baseline_waiters = g_delete_bitmap_backpressure_waiting_threads.get_value();

    // Non-MoW writes must bypass backpressure completely.
    ASSERT_TRUE(dup_normal->write(&dup_block, TabletAddRowsPayload {.row_idxs = {0}}).ok());
    EXPECT_EQ(g_delete_bitmap_backpressure_waiting_threads.get_value(), baseline_waiters);

    // Both normal-priority and high-priority MoW writes must enter delete bitmap backpressure
    // when commit-phase pools are queued and resume once drained.
    auto write_normal = std::async(std::launch::async, [&] {
        SCOPED_ATTACH_TASK(mow_normal->resource_context());
        return mow_normal->write(&mow_block, TabletAddRowsPayload {.row_idxs = {0}});
    });
    auto write_high = std::async(std::launch::async, [&] {
        SCOPED_ATTACH_TASK(mow_high_prio->resource_context());
        return mow_high_prio->write(&mow_block, TabletAddRowsPayload {.row_idxs = {0}});
    });
    ASSERT_TRUE(wait_until([&] {
        return g_delete_bitmap_backpressure_waiting_threads.get_value() == baseline_waiters + 2;
    }));
    release.count_down();
    ASSERT_EQ(write_normal.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    ASSERT_EQ(write_high.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    EXPECT_TRUE(write_normal.get().ok());
    EXPECT_TRUE(write_high.get().ok());
    EXPECT_EQ(g_delete_bitmap_backpressure_waiting_threads.get_value(), baseline_waiters);
}

TEST_F(CloudDeleteBitmapBackpressureTest, CloudEngineCalcDeleteBitmapTaskDropsExpiredQueuedTask) {
    auto& rpc_pool = _engine->calc_tablet_delete_bitmap_task_thread_pool();
    CountDownLatch entered(1);
    CountDownLatch release(1);
    Defer cleanup {[&] {
        release.count_down();
        rpc_pool.wait();
    }};
    ASSERT_TRUE(rpc_pool.submit_func([&] {
                            entered.count_down();
                            release.wait();
                        })
                        .ok());
    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));

    TCalcDeleteBitmapRequest req;
    req.__set_transaction_id(99001);
    req.__set_timeout_ms(50);
    TCalcDeleteBitmapPartitionInfo part;
    part.__set_version(2);
    part.__set_tablet_ids({999999});
    req.partitions.push_back(part);

    std::vector<TTabletId> error_tablets;
    std::vector<TTabletId> succ_tablets;
    CloudEngineCalcDeleteBitmapTask task(*_engine, req, &error_tablets, &succ_tablets);

    auto exec_future = std::async(std::launch::async, [&] { return task.execute(); });

    // Wait until the task is actually queued in rpc_pool, then hold past the 50ms timeout_ms.
    ASSERT_TRUE(wait_until([&] { return rpc_pool.get_queue_size() >= 1; }));
    const int64_t queued_at_us = MonotonicMicros();
    ASSERT_TRUE(
            wait_until([&] { return (MonotonicMicros() - queued_at_us) >= 70 * int64_t {1000}; }));
    release.count_down();

    ASSERT_EQ(exec_future.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    Status st = exec_future.get();
    EXPECT_TRUE(st.is<ErrorCode::TIMEOUT>()) << st.to_string();
    EXPECT_NE(st.to_string().find("expired in queue"), std::string::npos) << st.to_string();
    EXPECT_EQ(error_tablets, std::vector<TTabletId>({999999}));
    EXPECT_TRUE(succ_tablets.empty());

    // When timeout_ms is unset (old FE during rolling upgrade), queue expiration dropping is
    // skipped and handle() is reached. Use a changelog tablet so handle() returns OK without MS.
    auto changelog_tablet = create_tablet(81099, 80099, false);
    changelog_tablet->tablet_meta()->set_tablet_role(TabletRolePB::TABLET_ROLE_CHANGELOG);

    TCalcDeleteBitmapRequest req2;
    req2.__set_transaction_id(99002);
    TCalcDeleteBitmapPartitionInfo part2;
    part2.__set_version(2);
    part2.__set_tablet_ids({81099});
    req2.partitions.push_back(part2);

    std::vector<TTabletId> error_tablets2;
    std::vector<TTabletId> succ_tablets2;
    CloudEngineCalcDeleteBitmapTask task2(*_engine, req2, &error_tablets2, &succ_tablets2);
    Status st2 = task2.execute();
    EXPECT_TRUE(st2.ok()) << st2.to_string();
    EXPECT_EQ(succ_tablets2, std::vector<TTabletId>({81099}));
    EXPECT_TRUE(error_tablets2.empty());
}

} // namespace cloud_delete_bitmap_backpressure_test
} // namespace doris
