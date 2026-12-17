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

#include <gen_cpp/AgentService_types.h>
#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/block/block.h"
#include "cpp/sync_point.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_profile.h"
#include "storage/delete/calc_delete_bitmap_executor.h"
#include "storage/options.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/task/engine_clone_task.h"
#include "testutil/creators.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {

class IncrementalCloneTest : public testing::Test {
protected:
    void SetUp() override {
        auto* env = ExecEnv::GetInstance();
        _previous_engine = std::move(env->_storage_engine);
        test::set_config(config::storage_root_path, _dir.path().string());
        EngineOptions options;
        options.store_paths.emplace_back(_dir.path().string(), -1);
        auto engine = std::make_unique<StorageEngine>(options);
        ASSERT_TRUE(engine->open().ok());
        _engine = engine.get();
        env->set_storage_engine(std::move(engine));

        auto req = testutil::create_tablet_request(
                12345, 1, 10, 1, TKeysType::UNIQUE_KEYS,
                {{.column_name = "k", .type = TPrimitiveType::INT, .is_key = true},
                 {.column_name = "v", .type = TPrimitiveType::INT, .is_key = false}});
        req.__set_enable_unique_key_merge_on_write(true);
        RuntimeProfile profile("clone");
        ASSERT_TRUE(_engine->create_tablet(req, &profile).ok());
        _tablet = _engine->tablet_manager()->get_tablet(req.tablet_id);
        ASSERT_NE(_tablet, nullptr);
        ASSERT_NO_FATAL_FAILURE(write_rowset(2, &_base));
        ASSERT_TRUE(_tablet->add_inc_rowset(_base).ok());
    }

    void TearDown() override {
        _base.reset();
        _tablet.reset();
        ExecEnv::GetInstance()->set_storage_engine(std::move(_previous_engine));
    }

    // Every version updates the same key, so each consecutive pair must produce a delete.
    void write_rowset(int version, RowsetSharedPtr* rowset) {
        RowsetWriterContext ctx;
        ctx.tablet = _tablet;
        ctx.tablet_schema = _tablet->tablet_schema();
        ctx.rowset_state = VISIBLE;
        ctx.version = {version, version};
        ctx.write_type = DataWriteType::TYPE_DIRECT;
        auto writer = _tablet->create_rowset_writer(ctx, false);
        ASSERT_TRUE(writer.has_value()) << writer.error();
        auto block = ctx.tablet_schema->create_storage_block();
        int key = 1;
        block.get_by_position(0).column->assert_mutable()->insert_data(
                reinterpret_cast<const char*>(&key), sizeof(key));
        block.get_by_position(1).column->assert_mutable()->insert_data(
                reinterpret_cast<const char*>(&version), sizeof(version));
        ASSERT_TRUE((*writer)->add_block(&block).ok());
        ASSERT_TRUE((*writer)->flush().ok());
        ASSERT_TRUE((*writer)->build(*rowset).ok());
    }

    Status clone(const RowsetSharedPtr& rowset) {
        // The writer already placed the segment at its destination. Supply the snapshot header.
        const auto dir = (_dir.path() / "clone").string();
        RETURN_IF_ERROR(io::global_local_filesystem()->create_directory(dir));
        TabletMeta snapshot;
        _tablet->generate_tablet_meta_copy(snapshot, false);
        RETURN_IF_ERROR(snapshot.add_rs_meta(rowset->rowset_meta()));
        RETURN_IF_ERROR(snapshot.save(dir + "/" + std::to_string(_tablet->tablet_id()) + ".hdr"));
        TCloneReq req;
        req.tablet_id = _tablet->tablet_id();
        EngineCloneTask task(*_engine, req, nullptr, 0, nullptr);
        return task._finish_clone(_tablet.get(), dir, rowset->end_version(), true);
    }

    template <typename Callback>
    Status clone_with_callback(const RowsetSharedPtr& rowset, const std::string& point,
                               Callback callback) {
        auto* sync = SyncPoint::get_instance();
        bool was_enabled = sync->get_enable();
        SyncPoint::CallbackGuard guard;
        Defer cleanup {[&] {
            if (!was_enabled) {
                sync->disable_processing();
            }
        }};
        sync->set_call_back(point, std::move(callback), &guard);
        sync->enable_processing();
        return clone(rowset);
    }

    test::ScopedTempDirectory _dir {"incremental_clone"};
    std::unique_ptr<BaseStorageEngine> _previous_engine;
    StorageEngine* _engine = nullptr;
    TabletSharedPtr _tablet;
    RowsetSharedPtr _base;
};

TEST_F(IncrementalCloneTest, ReadersSeeOldVersionDuringBitmapCalculation) {
    RowsetSharedPtr next;
    ASSERT_NO_FATAL_FAILURE(write_rowset(3, &next));
    std::atomic<bool> probed = false;
    auto result = clone_with_callback(next, "BaseTablet::lookup_row_key:found", [&](auto&&) {
        // Executed by the bitmap worker while the clone thread waits for its result.
        std::shared_lock read(_tablet->get_header_lock(), std::try_to_lock);
        ASSERT_TRUE(read.owns_lock());
        EXPECT_EQ(_tablet->max_version_unlocked(), 2);
        EXPECT_EQ(_tablet->get_rowset_by_version({3, 3}), nullptr);
        EXPECT_FALSE(
                _tablet->tablet_meta()->delete_bitmap().contains({_base->rowset_id(), 0, 3}, 0));
        probed = true;
    });
    ASSERT_TRUE(result.ok()) << result;
    EXPECT_TRUE(probed.load());
    std::shared_lock read(_tablet->get_header_lock());
    EXPECT_EQ(_tablet->max_version_unlocked(), 3);
    EXPECT_TRUE(_tablet->tablet_meta()->delete_bitmap().contains({_base->rowset_id(), 0, 3}, 0));
}

TEST_F(IncrementalCloneTest, FailedCalculationLeavesOldVersion) {
    RowsetSharedPtr next;
    ASSERT_NO_FATAL_FAILURE(write_rowset(3, &next));
    auto result = clone_with_callback(
            next, "CalcDeleteBitmapToken::submit_func:before_submit",
            [](auto&& args) { try_any_cast<CalcDeleteBitmapToken*>(args[0])->cancel(); });
    EXPECT_TRUE(result.is<ErrorCode::CANCELLED>()) << result;
    std::shared_lock read(_tablet->get_header_lock());
    EXPECT_EQ(_tablet->max_version_unlocked(), 2);
    EXPECT_EQ(_tablet->get_rowset_by_version({3, 3}), nullptr);
    EXPECT_FALSE(_tablet->tablet_meta()->delete_bitmap().contains({_base->rowset_id(), 0, 3}, 0));
}

TEST_F(IncrementalCloneTest, DiscardsBitmapIfBaseRowsetWasReplaced) {
    RowsetSharedPtr next;
    RowsetSharedPtr replacement;
    ASSERT_NO_FATAL_FAILURE(write_rowset(3, &next));
    ASSERT_NO_FATAL_FAILURE(write_rowset(2, &replacement));
    auto result = clone_with_callback(next, "BaseTablet::lookup_row_key:found", [&](auto&&) {
        // Replace v2 directly to exercise the recheck even though normal compaction
        // is serialized with clone. The maximum version stays the same.
        std::unique_lock write(_tablet->get_header_lock(), std::try_to_lock);
        ASSERT_TRUE(write.owns_lock());
        std::vector<RowsetSharedPtr> add {replacement};
        std::vector<RowsetSharedPtr> remove {_base};
        ASSERT_TRUE(_tablet->modify_rowsets(add, remove, true).ok());
    });
    EXPECT_TRUE(result.is<ErrorCode::TRY_LOCK_FAILED>()) << result;
    std::shared_lock read(_tablet->get_header_lock());
    EXPECT_EQ(_tablet->get_rowset_by_version({2, 2}), replacement);
    EXPECT_EQ(_tablet->get_rowset_by_version({3, 3}), nullptr);
    EXPECT_FALSE(_tablet->tablet_meta()->delete_bitmap().contains({_base->rowset_id(), 0, 3}, 0));
}

TEST_F(IncrementalCloneTest, FillingGapRecalculatesLaterVersion) {
    RowsetSharedPtr missing;
    RowsetSharedPtr later;
    ASSERT_NO_FATAL_FAILURE(write_rowset(3, &missing));
    ASSERT_NO_FATAL_FAILURE(write_rowset(4, &later));
    ASSERT_TRUE(_tablet->add_inc_rowset(later).ok());
    auto result = clone(missing);
    ASSERT_TRUE(result.ok()) << result;
    std::shared_lock read(_tablet->get_header_lock());
    const auto& bitmap = _tablet->tablet_meta()->delete_bitmap();
    EXPECT_TRUE(bitmap.contains({_base->rowset_id(), 0, 3}, 0));
    EXPECT_TRUE(bitmap.contains({missing->rowset_id(), 0, 4}, 0));
}

} // namespace doris
