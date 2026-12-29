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

#include "cloud/cloud_schema_change_job.h"

#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/cloud.pb.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <memory>
#include <vector>

#include "cloud/cloud_cluster_info.h"
#include "cloud/cloud_storage_engine.h"
#include "cloud/cloud_tablet.h"
#include "cloud/cloud_tablet_mgr.h"
#include "common/status.h"
#include "cpp/sync_point.h"
#include "io/fs/local_file_system.h"
#include "io/fs/remote_file_system.h"
#include "json2pb/json_to_pb.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/tablet/tablet_meta.h"
#include "util/uid_util.h"

namespace doris {

namespace {

class LocalRemoteFileSystem final : public io::RemoteFileSystem {
public:
    explicit LocalRemoteFileSystem(std::string root_path)
            : RemoteFileSystem(std::move(root_path), "cloud_schema_change_job_test_fs",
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
        DCHECK_EQ(local_files.size(), remote_files.size());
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

} // namespace

class CloudSchemaChangeJobTest : public testing::Test {
public:
    CloudSchemaChangeJobTest() : _engine(CloudStorageEngine(EngineOptions {})) {}

    void SetUp() override {
        _cluster_info = std::make_shared<CloudClusterInfo>();
        _cluster_info->_is_in_standby = false;
        _previous_cluster_info = ExecEnv::GetInstance()->cluster_info();
        ExecEnv::GetInstance()->set_cluster_info(_cluster_info.get());
        _engine.set_latest_fs(std::make_shared<LocalRemoteFileSystem>("/tmp"));

        _json_rowset_meta = R"({
            "rowset_id": 540081,
            "tablet_id": 10001,
            "txn_id": 4042,
            "tablet_schema_hash": 567997577,
            "rowset_type": "BETA_ROWSET",
            "rowset_state": "VISIBLE",
            "start_version": 2,
            "end_version": 2,
            "num_rows": 0,
            "total_disk_size": 41,
            "data_disk_size": 41,
            "index_disk_size": 235,
            "empty": true,
            "load_id": {
                "hi": -5350970832824939812,
                "lo": -6717994719194512122
            },
            "creation_time": 1553765670,
            "num_segments": 0
        })";
    }

    void TearDown() override {
        ExecEnv::GetInstance()->set_cluster_info(_previous_cluster_info);
        auto* sp = SyncPoint::get_instance();
        sp->disable_processing();
        sp->clear_all_call_backs();
    }

protected:
    RowsetSharedPtr create_rowset(TabletSchemaSPtr schema, int64_t tablet_id, int64_t start,
                                  int64_t end, int64_t rowset_id = 540081) const {
        RowsetMetaPB pb;
        json2pb::JsonToProtoMessage(_json_rowset_meta, &pb);
        pb.set_rowset_id(rowset_id);
        pb.set_tablet_id(tablet_id);
        pb.set_start_version(start);
        pb.set_end_version(end);
        auto rs_meta = std::make_shared<RowsetMeta>();
        rs_meta->init_from_pb(pb);
        rs_meta->set_tablet_schema(schema);
        rs_meta->set_newest_write_timestamp(1553765670);
        RowsetSharedPtr rowset;
        static_cast<void>(RowsetFactory::create_rowset(schema, "", rs_meta, &rowset));
        return rowset;
    }

    void check_schema_change_finish(bool sync_during_commit);
    void run_schema_change(int64_t base_tablet_id, int64_t new_tablet_id,
                           CloudTablet*& loaded_new_tablet, bool sync_during_commit);
    static void check_filled_version_holes(CloudTablet* loaded_new_tablet);

    std::string _json_rowset_meta;
    CloudStorageEngine _engine;
    ClusterInfo* _previous_cluster_info = nullptr;
    std::shared_ptr<CloudClusterInfo> _cluster_info;
};

// GTest assertion macros inflate cognitive complexity for this linear scenario.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST_F(CloudSchemaChangeJobTest, DeleteBitmapTmpTabletDoesNotInheritStaleRowsets) {
    constexpr int64_t new_tablet_id = 60002;

    TabletMetaSharedPtr new_meta(new TabletMeta(
            1, 2, new_tablet_id, new_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(11, 12), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F, -1, true));
    auto placeholder = create_rowset(new_meta->tablet_schema(), new_tablet_id, 0, 1, 6000201);
    auto compacted = create_rowset(new_meta->tablet_schema(), new_tablet_id, 2, 3, 6000202);
    auto sc_output_2 = create_rowset(new_meta->tablet_schema(), new_tablet_id, 2, 2, 6000203);
    auto sc_output_3 = create_rowset(new_meta->tablet_schema(), new_tablet_id, 3, 3, 6000204);
    auto sc_output_4 = create_rowset(new_meta->tablet_schema(), new_tablet_id, 4, 4, 6000205);
    ASSERT_NE(placeholder, nullptr);
    ASSERT_NE(compacted, nullptr);
    ASSERT_NE(sc_output_2, nullptr);
    ASSERT_NE(sc_output_3, nullptr);
    ASSERT_NE(sc_output_4, nullptr);

    ASSERT_TRUE(new_meta->add_rs_meta(placeholder->rowset_meta()).ok());
    ASSERT_TRUE(new_meta->add_rs_meta(compacted->rowset_meta()).ok());
    new_meta->modify_rs_metas({}, {compacted->rowset_meta()});
    ASSERT_EQ(new_meta->all_stale_rs_metas().size(), 1);

    auto new_tablet = std::make_shared<CloudTablet>(_engine, new_meta);
    auto* sp = SyncPoint::get_instance();
    sp->clear_all_call_backs();
    sp->enable_processing();
    sp->set_call_back("CloudMetaMgr::prepare_tablet_job", [](auto&& outcome) {
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();
        auto* resp = try_any_cast<cloud::StartTabletJobResponse*>(outcome[1]);
        resp->mutable_status()->set_code(cloud::MetaServiceCode::OK);
    });

    Status captured_status = Status::InternalError("temporary tablet was not inspected");
    RowsetIdUnorderedSet captured_rowset_ids;
    sp->set_call_back("CloudMetaMgr::sync_tablet_rowsets", [&](auto&& outcome) {
        auto* tablet = try_any_cast<CloudTablet*>(outcome[0]);
        std::shared_lock rlock(tablet->get_header_lock());
        captured_status = tablet->get_all_rs_id_unlocked(4, &captured_rowset_ids);
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::InternalError("stop after inspecting temporary tablet");
    });

    CloudSchemaChangeJob sc_job(_engine, "test_tmp_tablet_stale_rowsets", 9999999999);
    sc_job._new_tablet = new_tablet;
    sc_job._output_rowsets = {sc_output_2, sc_output_3, sc_output_4};
    auto status = sc_job._process_delete_bitmap(4, 5, 12345, "");
    ASSERT_TRUE(_engine.unregister_compaction_stop_token(new_tablet, false).ok());

    ASSERT_FALSE(status.ok());
    ASSERT_NE(status.to_string().find("stop after inspecting temporary tablet"), std::string::npos);
    ASSERT_TRUE(captured_status.ok()) << captured_status.to_string();
    ASSERT_EQ(captured_rowset_ids.size(), 3);
    ASSERT_EQ(new_meta->all_stale_rs_metas().size(), 1);
}

TEST_F(CloudSchemaChangeJobTest, FillVersionHolesBeforeNewTabletRunning) {
    ASSERT_NO_FATAL_FAILURE(check_schema_change_finish(false));
}

TEST_F(CloudSchemaChangeJobTest, DelayedFinishPreservesSyncedOwner) {
    ASSERT_NO_FATAL_FAILURE(check_schema_change_finish(true));
}

void CloudSchemaChangeJobTest::check_schema_change_finish(bool sync_during_commit) {
    int64_t base_tablet_id = 40001;
    int64_t new_tablet_id = 40002;

    TabletMetaSharedPtr base_meta(new TabletMeta(
            1, 2, base_tablet_id, base_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(9, 10), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));
    TabletMetaSharedPtr new_meta(new TabletMeta(
            1, 2, new_tablet_id, new_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(11, 12), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));

    auto base_tablet = std::make_shared<CloudTablet>(_engine, std::move(base_meta));
    auto new_tablet = std::make_shared<CloudTablet>(_engine, std::move(new_meta));
    static_cast<void>(new_tablet->set_tablet_state(TABLET_NOTREADY));

    auto base_rowset = create_rowset(base_tablet->tablet_schema(), base_tablet_id, 2, 2);
    auto placeholder = create_rowset(new_tablet->tablet_schema(), new_tablet_id, 0, 1);
    auto rowset_after_hole = create_rowset(new_tablet->tablet_schema(), new_tablet_id, 4, 4);
    ASSERT_NE(base_rowset, nullptr);
    ASSERT_NE(placeholder, nullptr);
    ASSERT_NE(rowset_after_hole, nullptr);

    auto* sp = SyncPoint::get_instance();
    sp->clear_all_call_backs();
    sp->enable_processing();

    sp->set_call_back("CloudMetaMgr::get_tablet_meta", [&](auto&& args) {
        auto tablet_id = try_any_cast<int64_t>(args[0]);
        auto* meta_ptr = try_any_cast<TabletMetaSharedPtr*>(args[1]);
        if (tablet_id == base_tablet_id) {
            *meta_ptr = base_tablet->tablet_meta();
        } else if (tablet_id == new_tablet_id) {
            *meta_ptr = new_tablet->tablet_meta();
        }
        try_any_cast_ret<Status>(args)->second = true;
    });

    CloudTablet* loaded_new_tablet = nullptr;
    sp->set_call_back("CloudMetaMgr::sync_tablet_rowsets", [&](auto&& outcome) {
        auto* tablet = try_any_cast<CloudTablet*>(outcome[0]);
        if (tablet->tablet_id() == base_tablet_id) {
            std::unique_lock lock(tablet->get_header_lock());
            if (!tablet->rowset_map().count(Version(2, 2))) {
                tablet->add_rowsets({base_rowset}, false, lock, false);
            }
        } else if (tablet->tablet_id() == new_tablet_id) {
            loaded_new_tablet = tablet;
            std::unique_lock lock(tablet->get_header_lock());
            std::vector<RowsetSharedPtr> rowsets;
            if (!tablet->rowset_map().count(Version(0, 1))) {
                rowsets.push_back(placeholder);
            }
            if (!tablet->rowset_map().count(Version(4, 4))) {
                rowsets.push_back(rowset_after_hole);
            }
            tablet->add_rowsets(std::move(rowsets), false, lock, false);
        }
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();
    });

    ASSERT_NO_FATAL_FAILURE(run_schema_change(base_tablet_id, new_tablet_id, loaded_new_tablet,
                                              sync_during_commit));
}

void CloudSchemaChangeJobTest::run_schema_change(int64_t base_tablet_id, int64_t new_tablet_id,
                                                 CloudTablet*& loaded_new_tablet,
                                                 bool sync_during_commit) {
    auto* sp = SyncPoint::get_instance();
    sp->set_call_back("CloudMetaMgr::prepare_tablet_job", [](auto&& outcome) {
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();

        auto* resp = try_any_cast<cloud::StartTabletJobResponse*>(outcome[1]);
        resp->mutable_status()->set_code(cloud::MetaServiceCode::OK);
        resp->set_alter_version(2);
    });

    sp->set_call_back("CloudMetaMgr::prepare_rowset", [](auto&& outcome) {
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();
    });

    sp->set_call_back("CloudMetaMgr::commit_rowset", [](auto&& outcome) {
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();
    });

    bool commit_called = false;
    sp->set_call_back("CloudMetaMgr::commit_tablet_job", [&](auto&& outcome) {
        commit_called = true;
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();

        auto* resp = try_any_cast<cloud::FinishTabletJobResponse*>(outcome[1]);
        resp->mutable_status()->set_code(cloud::MetaServiceCode::OK);
        auto* stats = resp->mutable_stats();
        stats->set_num_rowsets(3);
        stats->set_num_segments(0);
        stats->set_num_rows(0);
        stats->set_data_size(0);
        stats->set_last_active_cluster_id("cluster_b");
        stats->set_last_active_time_ms(123456);
        if (sync_during_commit) {
            // A successful rowset sync observed a later writer before the reply arrived.
            // Two loads can have the same millisecond timestamp.
            ASSERT_NE(loaded_new_tablet, nullptr);
            loaded_new_tablet->set_last_active_cluster_info("cluster_c", 123456);
        }
    });

    TAlterTabletReqV2 request;
    request.base_tablet_id = base_tablet_id;
    request.new_tablet_id = new_tablet_id;
    request.alter_version = 1;
    request.__set_alter_tablet_type(TAlterTabletType::SCHEMA_CHANGE);

    CloudSchemaChangeJob sc_job(_engine, "test_fill_holes_before_running", 9999999999);
    auto status = sc_job.process_alter_tablet(request);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(commit_called);
    ASSERT_NE(loaded_new_tablet, nullptr);
    ASSERT_EQ(loaded_new_tablet->tablet_state(), TABLET_RUNNING);
    EXPECT_EQ(loaded_new_tablet->last_active_cluster_id(),
              sync_during_commit ? "cluster_c" : "cluster_b");
    EXPECT_EQ(loaded_new_tablet->last_active_time_ms(), 123456);
    ASSERT_NO_FATAL_FAILURE(check_filled_version_holes(loaded_new_tablet));
}

void CloudSchemaChangeJobTest::check_filled_version_holes(CloudTablet* loaded_new_tablet) {
    ASSERT_TRUE(loaded_new_tablet->rowset_map().count(Version(3, 3)));
    auto hole_rowset = loaded_new_tablet->rowset_map().at(Version(3, 3));
    ASSERT_TRUE(hole_rowset->empty());
    ASSERT_TRUE(hole_rowset->is_hole_rowset());

    auto versions_result =
            loaded_new_tablet->capture_consistent_versions_unlocked(Version(3, 4), {});
    ASSERT_TRUE(versions_result.has_value()) << versions_result.error();
    const auto& versions = versions_result.value();
    ASSERT_EQ(versions.size(), 2);
    ASSERT_EQ(versions[0], Version(3, 3));
    ASSERT_EQ(versions[1], Version(4, 4));
}

TEST_F(CloudSchemaChangeJobTest, RefreshBaseTabletBeforeRegisteringSchemaChangeJob) {
    int64_t base_tablet_id = 50001;
    int64_t new_tablet_id = 50002;

    TabletMetaSharedPtr base_meta(new TabletMeta(
            1, 2, base_tablet_id, base_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(9, 10), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));
    TabletMetaSharedPtr new_meta(new TabletMeta(
            1, 2, new_tablet_id, new_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(11, 12), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));

    auto base_tablet = std::make_shared<CloudTablet>(_engine, std::move(base_meta));
    auto new_tablet = std::make_shared<CloudTablet>(_engine, std::move(new_meta));
    static_cast<void>(new_tablet->set_tablet_state(TABLET_NOTREADY));

    auto base_initial_rowset = create_rowset(base_tablet->tablet_schema(), base_tablet_id, 2, 6);
    auto base_latest_rowset = create_rowset(base_tablet->tablet_schema(), base_tablet_id, 7, 10);

    auto* sp = SyncPoint::get_instance();
    sp->clear_all_call_backs();
    sp->enable_processing();

    sp->set_call_back("CloudMetaMgr::get_tablet_meta", [&](auto&& args) {
        auto tablet_id = try_any_cast<int64_t>(args[0]);
        auto* meta_ptr = try_any_cast<TabletMetaSharedPtr*>(args[1]);
        if (tablet_id == base_tablet_id) {
            *meta_ptr = base_tablet->tablet_meta();
        } else if (tablet_id == new_tablet_id) {
            *meta_ptr = new_tablet->tablet_meta();
        }
        try_any_cast_ret<Status>(args)->second = true;
    });

    int base_sync_count = 0;
    sp->set_call_back("CloudMetaMgr::sync_tablet_rowsets", [&](auto&& outcome) {
        auto* tablet = try_any_cast<CloudTablet*>(outcome[0]);
        if (tablet->tablet_id() == base_tablet_id) {
            ++base_sync_count;
            std::unique_lock lock(tablet->get_header_lock());
            if (base_sync_count == 1) {
                tablet->add_rowsets({base_initial_rowset}, false, lock);
            } else {
                tablet->add_rowsets({base_latest_rowset}, false, lock);
            }
        }
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();
    });

    int64_t prepared_alter_version = -1;
    sp->set_call_back("CloudMetaMgr::prepare_tablet_job", [&](auto&& outcome) {
        auto job = try_any_cast<cloud::TabletJobInfoPB>(outcome[0]);
        ASSERT_TRUE(job.has_schema_change());
        prepared_alter_version = job.schema_change().alter_version();

        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::InternalError("mock job already success");

        auto* resp = try_any_cast<cloud::StartTabletJobResponse*>(outcome[1]);
        resp->mutable_status()->set_code(cloud::JOB_ALREADY_SUCCESS);
    });

    TAlterTabletReqV2 request;
    request.base_tablet_id = base_tablet_id;
    request.new_tablet_id = new_tablet_id;
    request.alter_version = 4;
    request.__set_alter_tablet_type(TAlterTabletType::SCHEMA_CHANGE);

    CloudSchemaChangeJob sc_job(_engine, "test_refresh_base_tablet_before_sc", 9999999999);
    auto status = sc_job.process_alter_tablet(request);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(base_sync_count, 2);
    ASSERT_EQ(prepared_alter_version, 10);
}

// Test: cross-V1 compaction detected → abort SC job → return SC_COMPACTION_CONFLICT
TEST_F(CloudSchemaChangeJobTest, CrossV1CompactionDetected) {
    int64_t base_tablet_id = 10001;
    int64_t new_tablet_id = 10002;

    // Create tablet metas
    TabletMetaSharedPtr base_meta(new TabletMeta(
            1, 2, base_tablet_id, base_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(9, 10), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));
    TabletMetaSharedPtr new_meta(new TabletMeta(
            1, 2, new_tablet_id, new_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(11, 12), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));

    auto base_tablet = std::make_shared<CloudTablet>(_engine, std::move(base_meta));
    auto new_tablet = std::make_shared<CloudTablet>(_engine, std::move(new_meta));

    // New tablet must be NOTREADY for SC (TABLET_RUNNING would short-circuit)
    static_cast<void>(new_tablet->set_tablet_state(TABLET_NOTREADY));

    // Note: process_alter_tablet calls get_tablet() which creates new CloudTablet
    // instances from meta. Rowsets are injected via the sync_tablet_rowsets mock below.

    // Set up SyncPoint mocks
    auto* sp = SyncPoint::get_instance();
    sp->clear_all_call_backs();
    sp->enable_processing();

    // Mock get_tablet_meta → return the pre-built tablet meta
    sp->set_call_back("CloudMetaMgr::get_tablet_meta", [&](auto&& args) {
        auto tablet_id = try_any_cast<int64_t>(args[0]);
        auto* meta_ptr = try_any_cast<TabletMetaSharedPtr*>(args[1]);
        if (tablet_id == base_tablet_id) {
            *meta_ptr = base_tablet->tablet_meta();
        } else if (tablet_id == new_tablet_id) {
            *meta_ptr = new_tablet->tablet_meta();
        }
        try_any_cast_ret<Status>(args)->second = true;
    });

    // Mock sync_tablet_rowsets → OK, and inject cross-V1 rowset into new tablet
    auto cross_v1_rowset = create_rowset(new_tablet->tablet_schema(), new_tablet_id, 5, 10);
    sp->set_call_back("CloudMetaMgr::sync_tablet_rowsets",
                      [new_tablet_id, cross_v1_rowset](auto&& outcome) {
                          // Inject cross-V1 rowset when syncing the new tablet
                          auto* tablet = try_any_cast<CloudTablet*>(outcome[0]);
                          if (tablet->tablet_id() == new_tablet_id) {
                              std::unique_lock lock(tablet->get_header_lock());
                              tablet->add_rowsets({cross_v1_rowset}, false, lock);
                          }
                          try_any_cast_ret<Status>(outcome)->second = true;
                      });

    // Mock prepare_tablet_job → OK with alter_version=6
    sp->set_call_back("CloudMetaMgr::prepare_tablet_job", [](auto&& outcome) {
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();

        auto* resp = try_any_cast<cloud::StartTabletJobResponse*>(outcome[1]);
        resp->mutable_status()->set_code(cloud::MetaServiceCode::OK);
        resp->set_alter_version(6); // V1=6, rowset [5-10] crosses this
    });

    // Mock abort_tablet_job → OK
    bool abort_called = false;
    sp->set_call_back("CloudMetaMgr::abort_tablet_job", [&abort_called](auto&& outcome) {
        abort_called = true;
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();
    });

    // Build ALTER request
    TAlterTabletReqV2 request;
    request.base_tablet_id = base_tablet_id;
    request.new_tablet_id = new_tablet_id;
    request.alter_version = 4; // V0

    // Execute
    CloudSchemaChangeJob sc_job(_engine, "test_job_1", 9999999999);
    auto status = sc_job.process_alter_tablet(request);

    // Should fail with SC_COMPACTION_CONFLICT
    ASSERT_FALSE(status.ok());
    ASSERT_TRUE(status.is<ErrorCode::SC_COMPACTION_CONFLICT>()) << status.to_string();

    // abort_tablet_job should have been called to clean up the SC job
    ASSERT_TRUE(abort_called);
}

// Test: cross-V1 detected but abort_tablet_job fails → return non-retryable INTERNAL_ERROR
// (not SC_COMPACTION_CONFLICT) to avoid FE burning retries on a stale meta-service job.
TEST_F(CloudSchemaChangeJobTest, CrossV1CompactionAbortFailed) {
    int64_t base_tablet_id = 20001;
    int64_t new_tablet_id = 20002;

    TabletMetaSharedPtr base_meta(new TabletMeta(
            1, 2, base_tablet_id, base_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(9, 10), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));
    TabletMetaSharedPtr new_meta(new TabletMeta(
            1, 2, new_tablet_id, new_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(11, 12), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));

    auto base_tablet = std::make_shared<CloudTablet>(_engine, std::move(base_meta));
    auto new_tablet = std::make_shared<CloudTablet>(_engine, std::move(new_meta));
    static_cast<void>(new_tablet->set_tablet_state(TABLET_NOTREADY));

    auto* sp = SyncPoint::get_instance();
    sp->clear_all_call_backs();
    sp->enable_processing();

    sp->set_call_back("CloudMetaMgr::get_tablet_meta", [&](auto&& args) {
        auto tablet_id = try_any_cast<int64_t>(args[0]);
        auto* meta_ptr = try_any_cast<TabletMetaSharedPtr*>(args[1]);
        if (tablet_id == base_tablet_id) {
            *meta_ptr = base_tablet->tablet_meta();
        } else if (tablet_id == new_tablet_id) {
            *meta_ptr = new_tablet->tablet_meta();
        }
        try_any_cast_ret<Status>(args)->second = true;
    });

    auto cross_v1_rowset = create_rowset(new_tablet->tablet_schema(), new_tablet_id, 5, 10);
    sp->set_call_back("CloudMetaMgr::sync_tablet_rowsets",
                      [new_tablet_id, cross_v1_rowset](auto&& outcome) {
                          auto* tablet = try_any_cast<CloudTablet*>(outcome[0]);
                          if (tablet->tablet_id() == new_tablet_id) {
                              std::unique_lock lock(tablet->get_header_lock());
                              tablet->add_rowsets({cross_v1_rowset}, false, lock);
                          }
                          try_any_cast_ret<Status>(outcome)->second = true;
                      });

    sp->set_call_back("CloudMetaMgr::prepare_tablet_job", [](auto&& outcome) {
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();
        auto* resp = try_any_cast<cloud::StartTabletJobResponse*>(outcome[1]);
        resp->mutable_status()->set_code(cloud::MetaServiceCode::OK);
        resp->set_alter_version(6);
    });

    // Mock abort_tablet_job → FAIL (simulates meta-service RPC failure)
    sp->set_call_back("CloudMetaMgr::abort_tablet_job", [](auto&& outcome) {
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::InternalError("mock abort failed");
    });

    TAlterTabletReqV2 request;
    request.base_tablet_id = base_tablet_id;
    request.new_tablet_id = new_tablet_id;
    request.alter_version = 4;

    CloudSchemaChangeJob sc_job(_engine, "test_job_2", 9999999999);
    auto status = sc_job.process_alter_tablet(request);

    // Should fail with INTERNAL_ERROR (non-retryable), NOT SC_COMPACTION_CONFLICT
    ASSERT_FALSE(status.ok());
    ASSERT_FALSE(status.is<ErrorCode::SC_COMPACTION_CONFLICT>()) << status.to_string();
    ASSERT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>()) << status.to_string();
    ASSERT_TRUE(status.to_string().find("failed to abort SC job") != std::string::npos)
            << status.to_string();
}

// Test: abort_tablet_job RPC replay sees INVALID_ARGUMENT "no running schema_change"
// (first ABORT committed but reply lost). Should treat as idempotent success and
// return SC_COMPACTION_CONFLICT so FE retries.
TEST_F(CloudSchemaChangeJobTest, CrossV1CompactionAbortIdempotentReplay) {
    int64_t base_tablet_id = 30001;
    int64_t new_tablet_id = 30002;

    TabletMetaSharedPtr base_meta(new TabletMeta(
            1, 2, base_tablet_id, base_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(9, 10), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));
    TabletMetaSharedPtr new_meta(new TabletMeta(
            1, 2, new_tablet_id, new_tablet_id + 100, 4, 5, TTabletSchema(), 6, {{7, 8}},
            UniqueId(11, 12), TTabletType::TABLET_TYPE_DISK, TCompressionType::LZ4F));

    auto base_tablet = std::make_shared<CloudTablet>(_engine, std::move(base_meta));
    auto new_tablet = std::make_shared<CloudTablet>(_engine, std::move(new_meta));
    static_cast<void>(new_tablet->set_tablet_state(TABLET_NOTREADY));

    auto* sp = SyncPoint::get_instance();
    sp->clear_all_call_backs();
    sp->enable_processing();

    sp->set_call_back("CloudMetaMgr::get_tablet_meta", [&](auto&& args) {
        auto tablet_id = try_any_cast<int64_t>(args[0]);
        auto* meta_ptr = try_any_cast<TabletMetaSharedPtr*>(args[1]);
        if (tablet_id == base_tablet_id) {
            *meta_ptr = base_tablet->tablet_meta();
        } else if (tablet_id == new_tablet_id) {
            *meta_ptr = new_tablet->tablet_meta();
        }
        try_any_cast_ret<Status>(args)->second = true;
    });

    auto cross_v1_rowset = create_rowset(new_tablet->tablet_schema(), new_tablet_id, 5, 10);
    sp->set_call_back("CloudMetaMgr::sync_tablet_rowsets",
                      [new_tablet_id, cross_v1_rowset](auto&& outcome) {
                          auto* tablet = try_any_cast<CloudTablet*>(outcome[0]);
                          if (tablet->tablet_id() == new_tablet_id) {
                              std::unique_lock lock(tablet->get_header_lock());
                              tablet->add_rowsets({cross_v1_rowset}, false, lock);
                          }
                          try_any_cast_ret<Status>(outcome)->second = true;
                      });

    sp->set_call_back("CloudMetaMgr::prepare_tablet_job", [](auto&& outcome) {
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::OK();
        auto* resp = try_any_cast<cloud::StartTabletJobResponse*>(outcome[1]);
        resp->mutable_status()->set_code(cloud::MetaServiceCode::OK);
        resp->set_alter_version(6);
    });

    // Mock abort_tablet_job → INVALID_ARGUMENT with "no running schema_change"
    // (simulates retry_rpc replay after first ABORT already committed)
    sp->set_call_back("CloudMetaMgr::abort_tablet_job", [](auto&& outcome) {
        auto* pairs = try_any_cast_ret<Status>(outcome);
        pairs->second = true;
        pairs->first = Status::Error<ErrorCode::INVALID_ARGUMENT, false>(
                "failed to abort tablet job: there is no running schema_change, tablet_id=30001");
    });

    TAlterTabletReqV2 request;
    request.base_tablet_id = base_tablet_id;
    request.new_tablet_id = new_tablet_id;
    request.alter_version = 4;

    CloudSchemaChangeJob sc_job(_engine, "test_job_3", 9999999999);
    auto status = sc_job.process_alter_tablet(request);

    // Should treat idempotent replay as success → return SC_COMPACTION_CONFLICT (retryable)
    ASSERT_FALSE(status.ok());
    ASSERT_TRUE(status.is<ErrorCode::SC_COMPACTION_CONFLICT>()) << status.to_string();
}

} // namespace doris
