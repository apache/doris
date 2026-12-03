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

#include "load/memtable/memtable_flush_executor.h"

#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>
#include <sys/file.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/config.h"
#include "exec/sink/autoinc_buffer.h"
#include "io/fs/local_file_system.h"
#include "load/delta_writer/delta_writer.h"
#include "load/memtable/memtable.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/thread_context.h"
#include "storage/options.h"
#include "storage/rowset/group_rowset_writer.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/schema.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta_manager.h"
#include "storage/utils.h"
#include "testutil/creators.h"
#include "testutil/scoped_shared_load_scheduler.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"

namespace doris {

namespace {

class FlushOrderTask final : public Runnable {
public:
    FlushOrderTask(std::vector<int>* order, int value) : _order(order), _value(value) {}
    void run() override { _order->push_back(_value); }

private:
    std::vector<int>* _order;
    int _value;
};

class MockRowsetWriter final : public RowsetWriter {
public:
    // `flush_enter_cnt`, when set, is incremented at the top of flush_memtable() BEFORE the
    // optional delay, so tests can deterministically wait for "task is inside flush".
    explicit MockRowsetWriter(std::atomic<int>* flush_cnt, bool fail_on_flush = false,
                              const std::string& flush_error_msg = "mock flush failed",
                              int flush_delay_ms = 0, std::atomic<int>* flush_enter_cnt = nullptr)
            : _flush_cnt(flush_cnt),
              _fail_on_flush(fail_on_flush),
              _flush_error_msg(flush_error_msg),
              _flush_delay_ms(flush_delay_ms),
              _flush_enter_cnt(flush_enter_cnt) {}

    Status init(const RowsetWriterContext& ctx) override {
        _context = ctx;
        _context._need_allocate_lsn = _context.write_changelog_opt().enable ||
                                      (_context.tablet_schema != nullptr &&
                                       _context.tablet_schema->row_lsn_col_idx() >= 0);
        return Status::OK();
    }

    Status add_rowset(RowsetSharedPtr) override { return Status::OK(); }

    Status add_rowset_for_linked_schema_change(RowsetSharedPtr) override { return Status::OK(); }

    Status flush() override { return Status::OK(); }

    Status flush_memtable(Block* block, int32_t segment_id, int64_t* flush_size) override {
        EXPECT_GT(block->rows(), 0);
        if (_flush_hook) {
            _flush_hook();
        }
        if (_flush_enter_cnt != nullptr) {
            ++(*_flush_enter_cnt);
        }
        if (_flush_delay_ms > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(_flush_delay_ms));
        }
        _last_segment_id = segment_id;
        // Capture LSN during flush, or it is released after flush.
        if (_context.need_allocated_lsn()) {
            _last_seg_lsn = _context.get_segment_allocated_lsns(segment_id);
            EXPECT_NE(_last_seg_lsn, nullptr);
            EXPECT_EQ(_last_seg_lsn->size(), block->rows());
        }
        ++(*_flush_cnt);
        *flush_size = 1;
        if (_fail_on_flush) {
            return Status::InternalError<false>(_flush_error_msg);
        }
        return Status::OK();
    }

    Status build(RowsetSharedPtr& rowset) override {
        rowset = nullptr;
        return Status::OK();
    }

    RowsetSharedPtr manual_build(const RowsetMetaSharedPtr&) override { return nullptr; }

    PUniqueId load_id() override { return _context.load_id; }

    Version version() override { return _context.version; }

    int64_t num_rows() const override { return 0; }
    int64_t num_rows_updated() const override { return 0; }
    int64_t num_rows_deleted() const override { return 0; }
    int64_t num_rows_new_added() const override { return 0; }
    int64_t num_rows_filtered() const override { return 0; }
    RowsetId rowset_id() override { return _context.rowset_id; }
    RowsetTypePB type() const override { return BETA_ROWSET; }
    Result<int32_t> allocate_segment_id() override { return _next_segment_id++; }
    int32_t get_allocated_segment_id() override { return _next_segment_id; }
    std::shared_ptr<PartialUpdateInfo> get_partial_update_info() override { return nullptr; }
    bool is_partial_update() override { return false; }

    void set_flush_hook(std::function<void()> hook) { _flush_hook = std::move(hook); }

    int32_t last_segment_id() const { return _last_segment_id; }

    ConstAllocatedLsnVectorSharedPtr last_seg_lsn() const { return _last_seg_lsn; }

private:
    std::function<void()> _flush_hook;
    std::atomic<int>* _flush_cnt;
    bool _fail_on_flush;
    std::string _flush_error_msg;
    int _flush_delay_ms;
    std::atomic<int>* _flush_enter_cnt;
    int32_t _next_segment_id = 0;
    int32_t _last_segment_id = -1;
    ConstAllocatedLsnVectorSharedPtr _last_seg_lsn = nullptr;
};

struct GroupFlushTestContext {
    TCreateTabletReq request;
    TDescriptorTable tdesc_tbl;
    TabletSharedPtr tablet;
    ObjectPool obj_pool;
    DescriptorTbl* desc_tbl = nullptr;
    TupleDescriptor* tuple_desc = nullptr;
    std::shared_ptr<MemTable> memtable;
};

class MemTableFlushExecutorGroupFlushTest : public testing::Test {
protected:
    void SetUp() override {
        char buffer[1024];
        ASSERT_NE(getcwd(buffer, 1024), nullptr);
        config::storage_root_path = std::string(buffer) + "/flush_test";
        auto st = io::global_local_filesystem()->delete_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;

        std::vector<StorePath> paths;
        paths.emplace_back(config::storage_root_path, -1);

        doris::EngineOptions options;
        options.store_paths = paths;
        auto engine = std::make_unique<StorageEngine>(options);
        Status s = engine->open();
        ASSERT_TRUE(s.ok()) << s.to_string();
        ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
    }

    void TearDown() override {
        ExecEnv::GetInstance()->set_storage_engine(nullptr);
        EXPECT_EQ(system("rm -rf ./flush_test"), 0);
        EXPECT_TRUE(
                io::global_local_filesystem()
                        ->delete_directory(std::string(getenv("DORIS_HOME")) + "/" + UNUSED_PREFIX)
                        .ok());
    }

    StorageEngine* storage_engine() { return &ExecEnv::GetInstance()->storage_engine().to_local(); }

    std::shared_ptr<OlapTableSchemaParam> create_group_flush_table_schema_param(
            const GroupFlushTestContext& ctx) {
        auto table_schema_param = testutil::create_table_schema_param(
                ctx.tdesc_tbl, ctx.request.tablet_id, ctx.request.tablet_schema.schema_hash,
                ctx.request.tablet_schema.columns, ctx.request.tablet_id + 1,
                ctx.request.tablet_schema.schema_hash + 1, &ctx.request.tablet_schema.columns);
        EXPECT_NE(table_schema_param, nullptr);
        return table_schema_param;
    }

    Status create_group_rowset_writer(const GroupFlushTestContext& ctx, int64_t load_id,
                                      const std::shared_ptr<RowsetWriter>& data_writer,
                                      const std::shared_ptr<RowsetWriter>& changelog_writer,
                                      std::shared_ptr<GroupRowsetWriter>* group_writer) {
        RowsetWriterContext data_ctx;
        data_ctx.tablet_schema = ctx.tablet->tablet_schema();
        data_ctx.load_id.set_hi(load_id);
        data_ctx.load_id.set_lo(load_id);
        RETURN_IF_ERROR(data_writer->init(data_ctx));

        RowsetWriterContext changelog_ctx = data_ctx;
        changelog_ctx.write_changelog_opt().enable = true;
        RETURN_IF_ERROR(changelog_writer->init(changelog_ctx));

        auto writer = std::make_shared<GroupRowsetWriter>();
        writer->set_data_writer(data_writer);
        writer->set_changelog_writer(changelog_writer);
        RETURN_IF_ERROR(writer->init(data_ctx));
        *group_writer = std::move(writer);
        return Status::OK();
    }

    Status create_group_flush_token(const GroupFlushTestContext& ctx,
                                    const std::shared_ptr<GroupRowsetWriter>& group_writer,
                                    std::shared_ptr<FlushToken>* flush_token,
                                    ThreadPool* pool = nullptr) {
        auto table_schema_param = create_group_flush_table_schema_param(ctx);
        if (table_schema_param == nullptr) {
            return Status::InternalError("failed to create group flush table schema param");
        }

        if (pool == nullptr) {
            RETURN_IF_ERROR(storage_engine()->memtable_flush_executor()->create_flush_token(
                    *flush_token, group_writer, false, nullptr, table_schema_param));
        } else {
            auto token = FlushToken::create_shared(pool, nullptr);
            token->set_rowset_writer(group_writer);
            token->set_table_schema_param(table_schema_param);
            *flush_token = std::move(token);
        }

        return Status::OK();
    }

    void prepare_group_flush_test_context(int64_t tablet_id, int32_t schema_hash,
                                          const std::vector<int64_t>& lsns,
                                          GroupFlushTestContext* ctx) {
        ctx->request = testutil::create_tablet_request(tablet_id, schema_hash, 30002, 3,
                                                       TKeysType::UNIQUE_KEYS,
                                                       {{"k1", TPrimitiveType::TINYINT, true},
                                                        {"k2", TPrimitiveType::SMALLINT, true},
                                                        {"k3", TPrimitiveType::INT, true}});
        ctx->request.__set_enable_unique_key_merge_on_write(true);
        testutil::enable_changelog(&ctx->request);
        auto profile = std::make_unique<RuntimeProfile>("CreateTablet");
        ASSERT_TRUE(storage_engine()->create_tablet(ctx->request, profile.get()).ok());

        ctx->tablet = storage_engine()->tablet_manager()->get_tablet(ctx->request.tablet_id);
        ASSERT_NE(ctx->tablet, nullptr);

        ctx->tdesc_tbl = testutil::create_descriptor_table({{TYPE_TINYINT, "k1", false},
                                                            {TYPE_SMALLINT, "k2", false},
                                                            {TYPE_INT, "k3", false}});
        ASSERT_TRUE(DescriptorTbl::create(&ctx->obj_pool, ctx->tdesc_tbl, &ctx->desc_tbl).ok());
        ctx->tuple_desc = ctx->desc_tbl->get_tuple_descriptor(0);
        ASSERT_NE(ctx->tuple_desc, nullptr);

        ctx->memtable = std::make_shared<MemTable>(
                ctx->request.tablet_id, ctx->tablet->tablet_schema(), &ctx->tuple_desc->slots(),
                ctx->tuple_desc, false, nullptr, thread_context()->resource_ctx(), true);
        Block block;
        for (const auto& slot : ctx->tuple_desc->slots()) {
            block.insert(ColumnWithTypeAndName(slot->get_empty_mutable_column(), slot->type(),
                                               slot->col_name()));
        }
        {
            auto cols_guard = block.mutate_columns_scoped();
            auto& cols = cols_guard.mutable_columns();
            for (size_t i = 0; i < lsns.size(); ++i) {
                int8_t k1 = static_cast<int8_t>(-127 + i);
                int16_t k2 = static_cast<int16_t>(-32767 + i);
                int32_t k3 = static_cast<int32_t>(-2147483647 + i);
                cols[0]->insert_data((const char*)&k1, sizeof(k1));
                cols[1]->insert_data((const char*)&k2, sizeof(k2));
                cols[2]->insert_data((const char*)&k3, sizeof(k3));
            }
        }
        TabletAddRowsPayload rows;
        for (size_t i = 0; i < lsns.size(); ++i) {
            rows.row_idxs.emplace_back(i);
            rows.allocated_lsns.emplace_back(lsns[i]);
        }
        ASSERT_TRUE(ctx->memtable->insert(&block, rows).ok());
    }

    void drop_tablet(const TCreateTabletReq& request) {
        EXPECT_TRUE(storage_engine()
                            ->tablet_manager()
                            ->drop_tablet(request.tablet_id, request.replica_id, false)
                            .ok());
    }
};

} // namespace

void set_up() {
    char buffer[1024];
    ASSERT_NE(getcwd(buffer, 1024), nullptr);
    config::storage_root_path = std::string(buffer) + "/flush_test";
    auto st = io::global_local_filesystem()->delete_directory(config::storage_root_path);
    ASSERT_TRUE(st.ok()) << st;
    st = io::global_local_filesystem()->create_directory(config::storage_root_path);
    ASSERT_TRUE(st.ok()) << st;

    std::vector<StorePath> paths;
    paths.emplace_back(config::storage_root_path, -1);

    doris::EngineOptions options;
    options.store_paths = paths;
    auto engine = std::make_unique<StorageEngine>(options);
    Status s = engine->open();
    EXPECT_TRUE(s.ok()) << s.to_string();
    ExecEnv::GetInstance()->set_storage_engine(std::move(engine));
}

void tear_down() {
    ExecEnv::GetInstance()->set_storage_engine(nullptr);
    system("rm -rf ./flush_test");
    EXPECT_TRUE(io::global_local_filesystem()
                        ->delete_directory(std::string(getenv("DORIS_HOME")) + "/" + UNUSED_PREFIX)
                        .ok());
}

TEST(MemTableFlushExecutorTest, AllFlushesUseLowPriority) {
    ScopedSharedLoadScheduler scheduler(true);
    using namespace std::chrono_literals;
    // All key types and MoW modes use P3, including grouped data/changelog flushes.
    for (auto [keys_type, is_mow] : {std::pair {DUP_KEYS, false},
                                     {UNIQUE_KEYS, false},
                                     {UNIQUE_KEYS, true},
                                     {AGG_KEYS, false}}) {
        for (bool grouped : {false, true}) {
            std::unique_ptr<ThreadPool> pool;
            ASSERT_TRUE(
                    ThreadPoolBuilder("flush_priority_test").set_max_threads(1).build(&pool).ok());
            std::atomic<int> flush_count = 0;
            std::shared_ptr<RowsetWriter> writer = std::make_shared<MockRowsetWriter>(&flush_count);
            RowsetWriterContext context;
            context.txn_id = 1;
            context.enable_unique_key_merge_on_write = is_mow;
            context.tablet_schema = std::make_shared<TabletSchema>();
            context.tablet_schema->_keys_type = keys_type;
            ASSERT_TRUE(writer->init(context).ok());
            if (grouped) {
                auto changelog_writer = std::make_shared<MockRowsetWriter>(&flush_count);
                RowsetWriterContext changelog_context;
                changelog_context.txn_id = context.txn_id;
                ASSERT_TRUE(changelog_writer->init(changelog_context).ok());
                auto group_writer = std::make_shared<GroupRowsetWriter>();
                group_writer->set_data_writer(writer);
                group_writer->set_changelog_writer(changelog_writer);
                ASSERT_TRUE(group_writer->init(context).ok());
                writer = group_writer;
            }
            auto flush = FlushToken::create_shared(pool.get(), nullptr);
            flush->set_rowset_writer(writer);
            auto write_bitmap = pool->new_load_token(2, LoadTaskPriority::MID, LoadTaskType::LEAF);
            auto write_end_bitmap =
                    pool->new_load_token(3, LoadTaskPriority::HIGH, LoadTaskType::LEAF);
            auto commit_bitmap =
                    pool->new_load_token(4, LoadTaskPriority::HIGHEST, LoadTaskType::LEAF);
            CountDownLatch entered(1), release(1);
            std::vector<int> order;
            Defer unblock = [&] { release.count_down(); };
            EXPECT_TRUE(pool->submit_func([&] {
                                entered.count_down();
                                release.wait();
                            }).ok());
            EXPECT_TRUE(entered.wait_for(5s));
            EXPECT_TRUE(pool->submit_load(std::make_shared<FlushOrderTask>(&order, 30), 5,
                                          LoadTaskPriority::LOW)
                                .ok());
            EXPECT_TRUE(write_end_bitmap->submit_func([&] { order.push_back(10); }).ok());
            EXPECT_TRUE(flush->_submit_sub_tasks(pool.get(),
                                                 {std::make_shared<FlushOrderTask>(&order, 31),
                                                  std::make_shared<FlushOrderTask>(&order, 32)})
                                .ok());
            EXPECT_TRUE(pool->submit_load(std::make_shared<FlushOrderTask>(&order, 33), 6,
                                          LoadTaskPriority::LOW)
                                .ok());
            EXPECT_TRUE(write_end_bitmap->submit_func([&] { order.push_back(11); }).ok());
            EXPECT_TRUE(write_bitmap->submit_func([&] { order.push_back(2); }).ok());
            EXPECT_TRUE(commit_bitmap->submit_func([&] { order.push_back(0); }).ok());
            release.count_down();
            pool->wait();
            // Bitmap stages run first; all flush tasks retain global P3 FIFO order.
            EXPECT_EQ(order, (std::vector<int> {0, 10, 11, 2, 30, 31, 32, 33}));
        }
    }
}

TEST(MemTableFlushExecutorTest, TestDynamicThreadPoolUpdate) {
    // Setup
    set_up();

    auto* flush_executor = ExecEnv::GetInstance()->storage_engine().memtable_flush_executor();
    ASSERT_NE(flush_executor, nullptr);

    // Store original config values
    int32_t original_flush_thread_num = config::flush_thread_num_per_store;
    int32_t original_high_priority_flush_thread_num =
            config::high_priority_flush_thread_num_per_store;
    int32_t original_max_flush_thread_num = config::max_flush_thread_num_per_cpu;
    bool original_adaptive = config::enable_adaptive_flush_threads;

    // Test 1: Get initial thread pool sizes
    int initial_max_threads = flush_executor->flush_pool()->max_threads();
    int initial_min_threads = flush_executor->flush_pool()->min_threads();
    EXPECT_GT(initial_max_threads, 0);
    EXPECT_GT(initial_min_threads, 0);

    // Disable adaptive mode so flush_thread_num_per_store takes effect
    config::enable_adaptive_flush_threads = false;

    // Test 2: Update flush_thread_num_per_store and verify thread pool updates
    config::flush_thread_num_per_store = 10;
    flush_executor->update_memtable_flush_threads();

    int new_min_threads = flush_executor->flush_pool()->min_threads();
    EXPECT_EQ(new_min_threads, 10);

    // Test 3: Update max_flush_thread_num_per_cpu and verify thread pool updates
    config::max_flush_thread_num_per_cpu = 2;
    flush_executor->update_memtable_flush_threads();

    int num_cpus = std::thread::hardware_concurrency();
    if (num_cpus > 0) {
        int expected_max = std::min(10 * 1, num_cpus * 2); // 1 disk, 10 threads per store
        int actual_max = flush_executor->flush_pool()->max_threads();
        EXPECT_EQ(actual_max, expected_max);
    }

    // Test 4: The retired high-priority setting does not resize the shared pool.
    int shared_max_threads = flush_executor->flush_pool()->max_threads();
    config::high_priority_flush_thread_num_per_store = 8;
    flush_executor->update_memtable_flush_threads();
    EXPECT_EQ(flush_executor->flush_pool()->max_threads(), shared_max_threads);

    // Test 5: Set very small values
    config::flush_thread_num_per_store = 0; // Should be adjusted to 1 by std::max
    flush_executor->update_memtable_flush_threads();
    EXPECT_GE(flush_executor->flush_pool()->min_threads(), 1);

    // Test 6: Set large values
    config::flush_thread_num_per_store = 100;
    flush_executor->update_memtable_flush_threads();
    EXPECT_GE(flush_executor->flush_pool()->min_threads(), 1);

    // Restore original config values
    config::flush_thread_num_per_store = original_flush_thread_num;
    config::high_priority_flush_thread_num_per_store = original_high_priority_flush_thread_num;
    config::max_flush_thread_num_per_cpu = original_max_flush_thread_num;
    config::enable_adaptive_flush_threads = original_adaptive;
    flush_executor->update_memtable_flush_threads();

    // Cleanup
    tear_down();
}

TEST(MemTableFlushExecutorTest, TestConfigUpdateTrigger) {
    // Setup
    set_up();

    auto* flush_executor = ExecEnv::GetInstance()->storage_engine().memtable_flush_executor();
    ASSERT_NE(flush_executor, nullptr);

    // Store original config values
    int32_t original_flush_thread_num = config::flush_thread_num_per_store;
    bool original_adaptive = config::enable_adaptive_flush_threads;

    // Disable adaptive mode so flush_thread_num_per_store takes effect
    config::enable_adaptive_flush_threads = false;
    flush_executor->update_memtable_flush_threads();

    // Get initial thread pool size
    int initial_min_threads = flush_executor->flush_pool()->min_threads();

    // Test: Simulate config update via set_config
    config::flush_thread_num_per_store = 15;
    config::update_config("flush_thread_num_per_store", "15");

    // Verify thread pool was updated
    int updated_min_threads = flush_executor->flush_pool()->min_threads();
    EXPECT_EQ(updated_min_threads, 15);
    EXPECT_NE(updated_min_threads, initial_min_threads);

    // Restore original config values
    config::flush_thread_num_per_store = original_flush_thread_num;
    config::enable_adaptive_flush_threads = original_adaptive;
    flush_executor->update_memtable_flush_threads();

    // Cleanup
    tear_down();
}

TEST(MemTableFlushExecutorTest, TestThreadPoolMinMaxRelationship) {
    // Setup
    set_up();

    auto* flush_executor = ExecEnv::GetInstance()->storage_engine().memtable_flush_executor();
    ASSERT_NE(flush_executor, nullptr);

    // Store original config values
    int32_t original_flush_thread_num = config::flush_thread_num_per_store;
    int32_t original_max_flush_thread_num = config::max_flush_thread_num_per_cpu;
    bool original_adaptive = config::enable_adaptive_flush_threads;

    // Disable adaptive mode so flush_thread_num_per_store takes effect
    config::enable_adaptive_flush_threads = false;

    // Test: Ensure min_threads <= max_threads always
    config::flush_thread_num_per_store = 20;
    config::max_flush_thread_num_per_cpu = 1; // Very restrictive
    flush_executor->update_memtable_flush_threads();

    int min_threads = flush_executor->flush_pool()->min_threads();
    int max_threads = flush_executor->flush_pool()->max_threads();
    EXPECT_LE(min_threads, max_threads);

    // Restore original config values
    config::flush_thread_num_per_store = original_flush_thread_num;
    config::max_flush_thread_num_per_cpu = original_max_flush_thread_num;
    config::enable_adaptive_flush_threads = original_adaptive;
    flush_executor->update_memtable_flush_threads();

    // Cleanup
    tear_down();
}

TEST_F(MemTableFlushExecutorGroupFlushTest, TestGroupFlushToken) {
    SCOPED_INIT_THREAD_CONTEXT();

    {
        GroupFlushTestContext ctx;
        prepare_group_flush_test_context(10001, 270068373, {1000, 1001}, &ctx);

        std::atomic<int> data_flush_cnt = 0;
        std::atomic<int> changelog_flush_cnt = 0;
        auto data_writer = std::make_shared<MockRowsetWriter>(&data_flush_cnt);
        auto changelog_writer = std::make_shared<MockRowsetWriter>(&changelog_flush_cnt);
        std::shared_ptr<GroupRowsetWriter> group_writer;
        ASSERT_TRUE(create_group_rowset_writer(ctx, 1, data_writer, changelog_writer, &group_writer)
                            .ok());

        std::shared_ptr<FlushToken> flush_token;
        ASSERT_TRUE(create_group_flush_token(ctx, group_writer, &flush_token).ok());
        ASSERT_TRUE(flush_token->submit(ctx.memtable).ok());
        ASSERT_TRUE(flush_token->wait().ok());
        EXPECT_EQ(1, data_flush_cnt.load());
        EXPECT_EQ(1, changelog_flush_cnt.load());
        EXPECT_EQ(data_writer->last_segment_id(), changelog_writer->last_segment_id());
        auto seg_lsn = changelog_writer->last_seg_lsn();
        ASSERT_NE(seg_lsn, nullptr);
        ASSERT_EQ(ctx.memtable->raw_rows(), seg_lsn->size());
        EXPECT_EQ(1000, (*seg_lsn)[0]);
        EXPECT_EQ(1001, (*seg_lsn)[1]);
        EXPECT_EQ(2, flush_token->get_stats().flush_finish_count.load());
        EXPECT_EQ(0, flush_token->get_stats().flush_submit_count.load());

        drop_tablet(ctx.request);
    }

    {
        GroupFlushTestContext ctx;
        prepare_group_flush_test_context(10002, 270068374, {2000, 2001}, &ctx);

        std::atomic<int> data_flush_cnt = 0;
        std::atomic<int> changelog_flush_cnt = 0;
        auto data_writer = std::make_shared<MockRowsetWriter>(&data_flush_cnt);
        auto changelog_writer = std::make_shared<MockRowsetWriter>(&changelog_flush_cnt, true,
                                                                   "changelog flush failed");
        std::shared_ptr<GroupRowsetWriter> group_writer;
        ASSERT_TRUE(create_group_rowset_writer(ctx, 2, data_writer, changelog_writer, &group_writer)
                            .ok());

        std::shared_ptr<FlushToken> flush_token;
        ASSERT_TRUE(create_group_flush_token(ctx, group_writer, &flush_token).ok());
        ASSERT_TRUE(flush_token->submit(ctx.memtable).ok());

        Status wait_st = flush_token->wait();
        EXPECT_FALSE(wait_st.ok());
        EXPECT_NE(wait_st.to_string().find("changelog flush failed"), std::string::npos);
        EXPECT_EQ(1, changelog_flush_cnt.load());
        // Data and changelog flush tasks run concurrently. If changelog fails first,
        // data flush may be skipped by the failed flush status.
        EXPECT_LE(flush_token->get_stats().flush_finish_count.load(), 1);
        EXPECT_EQ(0, flush_token->get_stats().flush_submit_count.load());

        drop_tablet(ctx.request);
    }
}

TEST_F(MemTableFlushExecutorGroupFlushTest, TestGroupFlushTokenPartialSuccess) {
    SCOPED_INIT_THREAD_CONTEXT();

    GroupFlushTestContext ctx;
    prepare_group_flush_test_context(10003, 270068375, {3000, 3001}, &ctx);

    std::atomic<int> data_flush_cnt = 0;
    std::atomic<int> changelog_flush_cnt = 0;
    auto data_writer = std::make_shared<MockRowsetWriter>(&data_flush_cnt);
    auto changelog_writer = std::make_shared<MockRowsetWriter>(&changelog_flush_cnt, true,
                                                               "changelog flush failed", 100);
    std::shared_ptr<GroupRowsetWriter> group_writer;
    ASSERT_TRUE(
            create_group_rowset_writer(ctx, 3, data_writer, changelog_writer, &group_writer).ok());

    std::unique_ptr<ThreadPool> pool;
    ASSERT_TRUE(ThreadPoolBuilder("MemTableGroupFlushTestPool")
                        .set_min_threads(2)
                        .set_max_threads(2)
                        .build(&pool)
                        .ok());

    std::shared_ptr<FlushToken> flush_token;
    ASSERT_TRUE(create_group_flush_token(ctx, group_writer, &flush_token, pool.get()).ok());
    ASSERT_TRUE(flush_token->submit(ctx.memtable).ok());

    Status wait_st = flush_token->wait();
    EXPECT_FALSE(wait_st.ok());
    EXPECT_NE(wait_st.to_string().find("changelog flush failed"), std::string::npos);
    EXPECT_EQ(1, data_flush_cnt.load());
    EXPECT_EQ(1, changelog_flush_cnt.load());
    EXPECT_EQ(1, flush_token->get_stats().flush_finish_count.load());
    EXPECT_EQ(0, flush_token->get_stats().flush_submit_count.load());

    // Flush-error path: the LSN entry inserted by the data subtask (whose _memtable2block ran
    // call_once before the changelog flush failed) must still be cleaned up when the shared
    // memtable is destroyed. wait() only observes the in-run() deferred counters, so give the
    // pool a moment to destroy the finished task objects first.
    auto lsn_map = group_writer->context().allocated_lsn_map;
    ASSERT_NE(lsn_map, nullptr);
    int32_t seg_id = data_writer->last_segment_id();
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_FALSE(lsn_map->contains_segment(seg_id));

    drop_tablet(ctx.request);
}

// Regression test for the use-after-free reported in issue #67428 (scenario a): the last
// external FlushToken/RowsetWriter owner is released while a group flush task is still inside
// flush_memtable(). When that task's run() returns, its local shared_ptr<FlushToken> drops the
// last reference, destroying the FlushToken -> GroupRowsetWriter -> RowsetWriterContext, and
// the subsequent task-object destruction runs ~SharedMemtable, which used to dereference the
// dangling raw RowsetWriterContext*. Now SharedMemtable owns the LSN map, so this must be safe.
TEST_F(MemTableFlushExecutorGroupFlushTest, TestGroupFlushTaskOutlivesToken) {
    SCOPED_INIT_THREAD_CONTEXT();

    GroupFlushTestContext ctx;
    prepare_group_flush_test_context(10004, 270068376, {4000, 4001}, &ctx);

    std::atomic<int> data_flush_cnt = 0;
    std::atomic<int> changelog_flush_cnt = 0;
    std::atomic<int> changelog_flush_enter_cnt = 0;
    auto data_writer = std::make_shared<MockRowsetWriter>(&data_flush_cnt);
    auto changelog_writer = std::make_shared<MockRowsetWriter>(&changelog_flush_cnt, false, "", 500,
                                                               &changelog_flush_enter_cnt);
    std::shared_ptr<GroupRowsetWriter> group_writer;
    ASSERT_TRUE(
            create_group_rowset_writer(ctx, 4, data_writer, changelog_writer, &group_writer).ok());

    std::unique_ptr<ThreadPool> pool;
    ASSERT_TRUE(ThreadPoolBuilder("MemTableGroupFlushTestPool")
                        .set_min_threads(2)
                        .set_max_threads(2)
                        .build(&pool)
                        .ok());

    std::shared_ptr<FlushToken> flush_token;
    ASSERT_TRUE(create_group_flush_token(ctx, group_writer, &flush_token, pool.get()).ok());
    ASSERT_TRUE(flush_token->submit(ctx.memtable).ok());

    // Capture the LSN map and segment id while the writer is still alive, then drop every
    // external reference to the token and the group writer while the changelog subtask is parked
    // inside its delayed flush_memtable() and the data subtask has fully finished.
    auto lsn_map = group_writer->context().allocated_lsn_map;
    ASSERT_NE(lsn_map, nullptr);
    while (changelog_flush_enter_cnt.load() == 0 || data_flush_cnt.load() == 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    flush_token.reset();
    group_writer.reset();

    // The changelog subtask finishes run(): its local token shared_ptr is now the LAST reference,
    // so the FlushToken and the GroupRowsetWriter (with RowsetWriterContext) die at the end of
    // run(), before the thread pool destroys the task and ~SharedMemtable() runs. Before the
    // fix this read freed memory (ASAN heap-use-after-free); after the fix SharedMemtable owns
    // the LSN map and the cleanup below is safe.
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    EXPECT_EQ(1, changelog_flush_cnt.load());
    EXPECT_FALSE(lsn_map->contains_segment(data_writer->last_segment_id()));

    drop_tablet(ctx.request);
}

// Regression test for issue #67428 (scenario b): a queued group subtask runs AFTER its weak
// FlushToken reference has already expired. The token's last strong reference dies at the end
// of the first subtask's run(); the sibling subtask then observes the expired token, skips its
// flush, and its task-object destruction still runs ~SharedMemtable with LSNs already inserted
// by the first subtask — which must not touch freed state.
TEST_F(MemTableFlushExecutorGroupFlushTest, TestGroupFlushQueuedSubtaskAfterTokenExpired) {
    SCOPED_INIT_THREAD_CONTEXT();

    GroupFlushTestContext ctx;
    prepare_group_flush_test_context(10005, 270068377, {5000, 5001}, &ctx);

    std::atomic<int> data_flush_cnt = 0;
    std::atomic<int> changelog_flush_cnt = 0;
    std::atomic<int> data_flush_enter_cnt = 0;
    // Single-threaded pool: the data subtask runs first (parked in its delayed flush), the
    // changelog subtask stays queued until the data subtask's run() has returned.
    auto data_writer = std::make_shared<MockRowsetWriter>(&data_flush_cnt, false, "", 500,
                                                          &data_flush_enter_cnt);
    auto changelog_writer = std::make_shared<MockRowsetWriter>(&changelog_flush_cnt);
    std::shared_ptr<GroupRowsetWriter> group_writer;
    ASSERT_TRUE(
            create_group_rowset_writer(ctx, 5, data_writer, changelog_writer, &group_writer).ok());

    std::unique_ptr<ThreadPool> pool;
    ASSERT_TRUE(ThreadPoolBuilder("MemTableGroupFlushTestPool")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&pool)
                        .ok());

    std::shared_ptr<FlushToken> flush_token;
    ASSERT_TRUE(create_group_flush_token(ctx, group_writer, &flush_token, pool.get()).ok());
    ASSERT_TRUE(flush_token->submit(ctx.memtable).ok());

    auto lsn_map = group_writer->context().allocated_lsn_map;
    ASSERT_NE(lsn_map, nullptr);
    // Wait until the data subtask is inside its delayed flush (the LSN entry is already
    // inserted by _memtable2block at this point), then drop the external references while the
    // data subtask's run() still holds the token alive. When its run() returns, the local
    // token shared_ptr is the last reference and the FlushToken/GroupRowsetWriter die; the
    // queued changelog subtask then runs with an expired weak token.
    while (data_flush_enter_cnt.load() == 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    flush_token.reset();
    group_writer.reset();

    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    EXPECT_EQ(1, data_flush_cnt.load());
    // The changelog subtask observed the expired token and skipped its flush.
    EXPECT_EQ(0, changelog_flush_cnt.load());
    // The shared memtable was destroyed by the changelog task's destruction and removed the
    // segment's LSN entry through its OWNED map (no dangling RowsetWriterContext access).
    EXPECT_FALSE(lsn_map->contains_segment(data_writer->last_segment_id()));

    drop_tablet(ctx.request);
}

// Cancelled path: after cancel(), submitted subtasks skip their flush entirely, no LSN entry is
// ever inserted, and the task teardown must stay clean.
TEST_F(MemTableFlushExecutorGroupFlushTest, TestGroupFlushTokenCancelledCleanup) {
    SCOPED_INIT_THREAD_CONTEXT();

    GroupFlushTestContext ctx;
    prepare_group_flush_test_context(10006, 270068378, {6000, 6001}, &ctx);

    std::atomic<int> data_flush_cnt = 0;
    std::atomic<int> changelog_flush_cnt = 0;
    auto data_writer = std::make_shared<MockRowsetWriter>(&data_flush_cnt);
    auto changelog_writer = std::make_shared<MockRowsetWriter>(&changelog_flush_cnt);
    std::shared_ptr<GroupRowsetWriter> group_writer;
    ASSERT_TRUE(
            create_group_rowset_writer(ctx, 6, data_writer, changelog_writer, &group_writer).ok());

    std::unique_ptr<ThreadPool> pool;
    ASSERT_TRUE(ThreadPoolBuilder("MemTableGroupFlushTestPool")
                        .set_min_threads(2)
                        .set_max_threads(2)
                        .build(&pool)
                        .ok());

    std::shared_ptr<FlushToken> flush_token;
    ASSERT_TRUE(create_group_flush_token(ctx, group_writer, &flush_token, pool.get()).ok());
    flush_token->cancel();
    ASSERT_TRUE(flush_token->submit(ctx.memtable).ok());
    ASSERT_TRUE(flush_token->wait().ok());

    auto lsn_map = group_writer->context().allocated_lsn_map;
    ASSERT_NE(lsn_map, nullptr);
    // No flush ran, so no LSN entry was inserted and there is nothing stale to leak.
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    EXPECT_EQ(0, data_flush_cnt.load());
    EXPECT_EQ(0, changelog_flush_cnt.load());

    drop_tablet(ctx.request);
}

class MemTableFlushCancellationTest : public MemTableFlushExecutorGroupFlushTest,
                                      public testing::WithParamInterface<bool> {
protected:
    static void expect_skipped_flush(const FlushStatistic& stats) {
        EXPECT_EQ(stats.flush_submit_count.load(), 0);
        EXPECT_EQ(stats.flush_running_count.load(), 0);
        EXPECT_EQ(stats.flush_finish_count.load(), 0);
    }
};

TEST_P(MemTableFlushCancellationTest, SharedCancellationSkipsQueuedFlushes) {
    SCOPED_INIT_THREAD_CONTEXT();
    const bool group_flush = GetParam();
    GroupFlushTestContext ctx;
    prepare_group_flush_test_context(10007 + group_flush, 270068379 + group_flush, {7000, 7001},
                                     &ctx);
    std::atomic<int> data_flush_cnt = 0;
    std::atomic<int> changelog_flush_cnt = 0;
    auto data_writer = std::make_shared<MockRowsetWriter>(&data_flush_cnt);
    auto changelog_writer = std::make_shared<MockRowsetWriter>(&changelog_flush_cnt);
    std::shared_ptr<GroupRowsetWriter> group_writer;
    ASSERT_TRUE(
            create_group_rowset_writer(ctx, 7, data_writer, changelog_writer, &group_writer).ok());

    std::unique_ptr<ThreadPool> pool;
    ASSERT_TRUE(ThreadPoolBuilder("CancelledFlushTest")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&pool)
                        .ok());
    auto status = std::make_shared<AtomicStatus>();
    auto token = FlushToken::create_shared(pool.get(), nullptr, status);
    token->set_rowset_writer(group_flush ? std::static_pointer_cast<RowsetWriter>(group_writer)
                                         : data_writer);
    token->set_table_schema_param(create_group_flush_table_schema_param(ctx));
    CountDownLatch entered(1);
    CountDownLatch release(1);
    Defer cleanup {[&] {
        release.count_down();
        pool->wait();
    }};
    ASSERT_TRUE(pool->submit_func([&] {
                        entered.count_down();
                        release.wait();
                    }).ok());
    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));
    ASSERT_TRUE(token->submit(ctx.memtable).ok());
    EXPECT_EQ(token->get_stats().flush_submit_count.load(), group_flush ? 2 : 1);
    status->update(Status::Cancelled("cancel queued flush"));
    // Both pre-cancel and post-cancel submissions must skip flushing when dispatched.
    ASSERT_TRUE(token->submit(ctx.memtable).ok());
    release.count_down();
    EXPECT_TRUE(token->wait().is<ErrorCode::CANCELLED>());
    pool->wait();
    EXPECT_EQ(data_flush_cnt.load(), 0);
    EXPECT_EQ(changelog_flush_cnt.load(), 0);
    expect_skipped_flush(token->get_stats());
    EXPECT_FALSE(group_writer->context().allocated_lsn_map->contains_segment(0));
    drop_tablet(ctx.request);
}

INSTANTIATE_TEST_SUITE_P(LoadCancellation, MemTableFlushCancellationTest, testing::Bool());

TEST_F(MemTableFlushExecutorGroupFlushTest, SharedCancellationDuringGroupFlush) {
    SCOPED_INIT_THREAD_CONTEXT();
    GroupFlushTestContext ctx;
    prepare_group_flush_test_context(10009, 270068381, {9000, 9001}, &ctx);
    std::atomic<int> data_flush_cnt = 0;
    std::atomic<int> changelog_flush_cnt = 0;
    auto data_writer = std::make_shared<MockRowsetWriter>(&data_flush_cnt);
    auto changelog_writer = std::make_shared<MockRowsetWriter>(&changelog_flush_cnt);
    CountDownLatch entered(1);
    CountDownLatch release(1);
    data_writer->set_flush_hook([&] {
        entered.count_down();
        release.wait();
    });
    std::shared_ptr<GroupRowsetWriter> group_writer;
    ASSERT_TRUE(
            create_group_rowset_writer(ctx, 9, data_writer, changelog_writer, &group_writer).ok());
    std::unique_ptr<ThreadPool> pool;
    ASSERT_TRUE(ThreadPoolBuilder("RunningFlushCancellationTest")
                        .set_min_threads(1)
                        .set_max_threads(1)
                        .build(&pool)
                        .ok());
    auto status = std::make_shared<AtomicStatus>();
    auto token = FlushToken::create_shared(pool.get(), nullptr, status);
    token->set_rowset_writer(group_writer);
    token->set_table_schema_param(create_group_flush_table_schema_param(ctx));
    Defer cleanup {[&] {
        release.count_down();
        pool->wait();
    }};
    ASSERT_TRUE(token->submit(ctx.memtable).ok());
    ASSERT_TRUE(entered.wait_for(std::chrono::seconds(10)));
    status->update(Status::Cancelled("cancel during data flush"));
    auto waiter = std::async(std::launch::async, [&] { return token->wait(); });
    EXPECT_EQ(waiter.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
    release.count_down();
    EXPECT_TRUE(waiter.get().is<ErrorCode::CANCELLED>());
    pool->wait();
    EXPECT_EQ(data_flush_cnt.load(), 1);
    EXPECT_EQ(changelog_flush_cnt.load(), 0);
    EXPECT_EQ(token->get_stats().flush_submit_count.load(), 0);
    EXPECT_EQ(token->get_stats().flush_running_count.load(), 0);
    EXPECT_FALSE(group_writer->context().allocated_lsn_map->contains_segment(
            data_writer->last_segment_id()));
    drop_tablet(ctx.request);
}

} // namespace doris
