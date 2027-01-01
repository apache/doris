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

#include "storage/task/engine_publish_version_task.h"

#include <gen_cpp/AgentService_types.h>
#include <gen_cpp/olap_file.pb.h>

#include "util/defer_op.h"
// IWYU pragma: no_include <bits/chrono.h>
#include <algorithm>
#include <chrono> // IWYU pragma: keep
#include <map>
#include <memory>
#include <mutex>
#include <ostream>
#include <set>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include "cloud/config.h"
#include "common/logging.h"
#include "storage/changelog.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet_manager.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/txn/txn_manager.h"
#include "storage/utils.h"
#include "util/bvar_helper.h"
#include "util/debug_points.h"
#include "util/threadpool.h"

namespace doris {

using namespace ErrorCode;

using std::map;

static bvar::LatencyRecorder g_tablet_publish_latency("doris_pk", "tablet_publish");
static bvar::LatencyRecorder g_tablet_publish_schedule_latency("doris_pk",
                                                               "tablet_publish_schedule");
static bvar::LatencyRecorder g_tablet_publish_lock_wait_latency("doris_pk",
                                                                "tablet_publish_lock_wait");
static bvar::LatencyRecorder g_tablet_publish_save_meta_latency("doris_pk",
                                                                "tablet_publish_save_meta");
static bvar::LatencyRecorder g_tablet_publish_delete_bitmap_latency("doris_pk",
                                                                    "tablet_publish_delete_bitmap");
static bvar::LatencyRecorder g_tablet_publish_partial_update_latency(
        "doris_pk", "tablet_publish_partial_update");
static bvar::LatencyRecorder g_tablet_publish_add_inc_latency("doris_pk",
                                                              "tablet_publish_add_inc_rowset");

void TabletPublishStatistics::record_in_bvar() {
    g_tablet_publish_schedule_latency << schedule_time_us;
    g_tablet_publish_lock_wait_latency << lock_wait_time_us;
    g_tablet_publish_save_meta_latency << save_meta_time_us;
    g_tablet_publish_delete_bitmap_latency << calc_delete_bitmap_time_us;
    g_tablet_publish_partial_update_latency << partial_update_write_segment_us;
    g_tablet_publish_add_inc_latency << add_inc_rowset_us;
}

EnginePublishVersionTask::EnginePublishVersionTask(
        StorageEngine& engine, const TPublishVersionRequest& publish_version_req,
        std::set<TTabletId>* error_tablet_ids, std::map<TTabletId, TVersion>* succ_tablets,
        std::vector<DiscontinuousVersionTablet>* discontinuous_version_tablets,
        std::map<TTableId, std::map<TTabletId, int64_t>>* table_id_to_tablet_id_to_num_delta_rows)
        : _engine(engine),
          _publish_version_req(publish_version_req),
          _error_tablet_ids(error_tablet_ids),
          _succ_tablets(succ_tablets),
          _discontinuous_version_tablets(discontinuous_version_tablets),
          _table_id_to_tablet_id_to_num_delta_rows(table_id_to_tablet_id_to_num_delta_rows) {
    _mem_tracker = MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::OTHER,
            fmt::format("EnginePublishVersionTask-transactionID_{}",
                        std::to_string(_publish_version_req.transaction_id)));
}

void EnginePublishVersionTask::add_error_tablet_id(int64_t tablet_id) {
    std::lock_guard<std::mutex> lck(_tablet_ids_mutex);
    _error_tablet_ids->insert(tablet_id);
}

Status EnginePublishVersionTask::execute() {
    Status res = Status::OK();
    std::unordered_map<int64_t, std::shared_ptr<const PChangelogWriteColumnMappings>> mappings;
    for (const auto& snapshot : _publish_version_req.changelog_column_mappings) {
        if (!snapshot.__isset.source_index_id || !snapshot.__isset.mappings) {
            return Status::InvalidArgument("publish changelog snapshot misses index/mapping");
        }
        auto mapping = std::make_shared<PChangelogWriteColumnMappings>();
        RETURN_IF_ERROR(changelog::mapping_from_thrift(snapshot.mappings, mapping.get()));
        if (!mappings.emplace(snapshot.source_index_id, std::move(mapping)).second) {
            return Status::InvalidArgument("duplicate publish changelog index {}",
                                           snapshot.source_index_id);
        }
    }
    int64_t transaction_id = _publish_version_req.transaction_id;
    OlapStopWatch watch;
    VLOG_NOTICE << "begin to process publish version. transaction_id=" << transaction_id;
    DBUG_EXECUTE_IF("EnginePublishVersionTask.finish.random", {
        if (rand() % 100 < (100 * dp->param("percent", 0.5))) {
            LOG_WARNING("EnginePublishVersionTask.finish.random random failed")
                    .tag("txn_id", transaction_id);
            return Status::InternalError("debug engine publish version task random failed");
        }
    });
    DBUG_EXECUTE_IF("EnginePublishVersionTask.finish.wait", {
        if (auto wait = dp->param<int>("duration", 0); wait > 0) {
            LOG_WARNING("EnginePublishVersionTask.finish.wait wait")
                    .tag("txn_id", transaction_id)
                    .tag("wait ms", wait);
            std::this_thread::sleep_for(std::chrono::milliseconds(wait));
        }
    });
    DBUG_EXECUTE_IF("EnginePublishVersionTask::execute.enable_spin_wait", {
        auto token = dp->param<std::string>("token", "invalid_token");
        while (DebugPoints::instance()->is_enable("EnginePublishVersionTask::execute.block")) {
            auto block_dp = DebugPoints::instance()->get_debug_point(
                    "EnginePublishVersionTask::execute.block");
            if (block_dp) {
                auto pass_token = block_dp->param<std::string>("pass_token", "");
                if (pass_token == token) {
                    break;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    });
    std::unique_ptr<ThreadPoolToken> token = _engine.tablet_publish_txn_thread_pool()->new_token(
            ThreadPool::ExecutionMode::CONCURRENT);
    std::unordered_map<int64_t, int64_t> tablet_id_to_num_delta_rows;
    // The changelog rowsets the transaction wrote, their rows reported once they are published.
    // They are retained until this execute attempt finishes; each retry creates a new collection.
    // The frontend discards a report containing an error tablet (for base delta rows as well).
    // A later periodic tablet report refreshes the row count of tablets published in a failed attempt.
    std::vector<RowsetSharedPtr> attached_changelog_rowsets;

#ifndef NDEBUG
    if (UNLIKELY(_publish_version_req.partition_version_infos.empty())) {
        LOG(WARNING) << "transaction_id: " << transaction_id << " empty partition_version_infos";
    }
#endif

    std::vector<std::shared_ptr<TabletPublishTxnTask>> tablet_tasks;
    // each partition
    for (auto& par_ver_info : _publish_version_req.partition_version_infos) {
        int64_t partition_id = par_ver_info.partition_id;
        // get all partition related tablets and check whether the tablet have the related version
        std::set<TabletInfo> partition_related_tablet_infos;
        _engine.tablet_manager()->get_partition_related_tablets(partition_id,
                                                                &partition_related_tablet_infos);
        if (_publish_version_req.strict_mode && partition_related_tablet_infos.empty()) {
            LOG(INFO) << "could not find related tablet for partition " << partition_id
                      << ", skip publish version";
            continue;
        }

        map<TabletInfo, RowsetSharedPtr> tablet_related_rs;
        map<TabletInfo, std::shared_ptr<TabletTxnInfo>> tablet_related_txn_infos;
        _engine.txn_manager()->get_txn_related_tablets(
                transaction_id, partition_id, &tablet_related_rs, &tablet_related_txn_infos);

        Version version(par_ver_info.version, par_ver_info.version);

#ifndef NDEBUG
        if (UNLIKELY(tablet_related_rs.empty())) {
            LOG(WARNING) << "transaction_id: " << transaction_id
                         << ", partition id: " << partition_id << " with empty tablet_related_rs";
        }
#endif
        // each tablet
        for (auto& tablet_rs : tablet_related_rs) {
            TabletInfo tablet_info = tablet_rs.first;
            RowsetSharedPtr rowset = tablet_rs.second;
            auto txn_info_it = tablet_related_txn_infos.find(tablet_info);
            DCHECK(txn_info_it != tablet_related_txn_infos.end());
            VLOG_CRITICAL << "begin to publish version on tablet. "
                          << "tablet_id=" << tablet_info.tablet_id << ", version=" << version.first
                          << ", transaction_id=" << transaction_id;
            // if rowset is null, it means this be received write task, but failed during write
            // and receive fe's publish version task
            // this be must return as an error tablet
            if (rowset == nullptr) {
                add_error_tablet_id(tablet_info.tablet_id);
                res = Status::Error<PUSH_ROWSET_NOT_FOUND>(
                        "could not find related rowset for tablet {}, txn id {}",
                        tablet_info.tablet_id, transaction_id);
                continue;
            }
            TabletSharedPtr tablet = _engine.tablet_manager()->get_tablet(tablet_info.tablet_id,
                                                                          tablet_info.tablet_uid);
            if (tablet == nullptr) {
                add_error_tablet_id(tablet_info.tablet_id);
                res = Status::Error<PUSH_TABLE_NOT_EXIST>(
                        "can't get tablet when publish version. tablet_id={}",
                        tablet_info.tablet_id);
                continue;
            }
            auto attach_changelog = txn_info_it->second->attach_changelog;
            auto mapping_it = mappings.find(rowset->rowset_meta()->index_id());
            attach_changelog.column_mappings =
                    mapping_it == mappings.end() ? nullptr : mapping_it->second;
            if (attach_changelog.rowset != nullptr && attach_changelog.column_mappings == nullptr) {
                add_error_tablet_id(tablet_info.tablet_id);
                res = Status::InvalidArgument("publish txn {} tablet {} misses changelog mapping",
                                              transaction_id, tablet_info.tablet_id);
                continue;
            }
            // in uniq key model with merge-on-write, we should see all
            // previous version when update delete bitmap, so add a check
            // here and wait pre version publish or lock timeout
            if (tablet->keys_type() == KeysType::UNIQUE_KEYS &&
                tablet->enable_unique_key_merge_on_write()) {
                bool first_time_update = false;
                if (_engine.txn_manager()->get_txn_by_tablet_version(tablet_info.tablet_id,
                                                                     version.second) < 0) {
                    first_time_update = true;
                    _engine.txn_manager()->update_tablet_version_txn(
                            tablet_info.tablet_id, version.second, transaction_id);
                }
                int64_t actual_max_version;
                int64_t schema_change_required_version;
                TabletState tablet_state;
                bool is_shadow_tablet;
                bool schema_change_conversion_started;
                auto read_tablet_state_unlocked = [&]() {
                    actual_max_version = tablet->max_version_unlocked();
                    tablet_state = tablet->tablet_state();
                    is_shadow_tablet = tablet_state == TabletState::TABLET_NOTREADY &&
                                       !tablet->tablet_meta()->in_restore_mode();
                    schema_change_conversion_started =
                            tablet->schema_change_conversion_started_unlocked();
                    schema_change_required_version =
                            tablet->schema_change_required_version_unlocked();
                };
                {
                    std::shared_lock rdlock(tablet->get_header_lock());
                    read_tablet_state_unlocked();
                }

                // Before conversion, history must cover the predecessor of every admitted jump.
                if (is_shadow_tablet && !schema_change_conversion_started &&
                    version.first > actual_max_version + 1) {
                    std::lock_guard wrlock(tablet->get_header_lock());
                    // Conversion may have started while switching locks.
                    read_tablet_state_unlocked();
                    if (is_shadow_tablet && !schema_change_conversion_started &&
                        version.first > actual_max_version + 1) {
                        tablet->update_schema_change_required_version_unlocked(version.first - 1);
                    }
                }

                if (version.first != actual_max_version + 1) {
                    if (tablet->check_version_exist(version)) {
                        _engine.txn_manager()->remove_txn_tablet_info(partition_id, transaction_id,
                                                                      tablet->tablet_id(),
                                                                      tablet->tablet_uid());
                        continue;
                    }

                    if (is_shadow_tablet) {
                        // History may still be installing rowsets. Defer gaps beyond its
                        // coverage without cloning the active shadow tablet.
                        if (schema_change_conversion_started &&
                            version.first >
                                    std::max(actual_max_version, schema_change_required_version) +
                                            1) {
                            _handle_publish_version_not_continuous(
                                    partition_id, tablet_info, tablet, version,
                                    par_ver_info.commit_tso,
                                    std::max(actual_max_version, schema_change_required_version),
                                    first_time_update, res, attach_changelog.column_mappings,
                                    /*allow_clone=*/false);
                            continue;
                        }
                    } else if (tablet_state == TabletState::TABLET_NOTREADY) {
                        // Restore tablets retain the original continuity check.
                        Version max_continuous_version = {-1, 0};
                        tablet->max_continuous_version_from_beginning(&max_continuous_version);
                        if (actual_max_version > 1 && version.first > actual_max_version &&
                            max_continuous_version.second != actual_max_version) {
                            _handle_publish_version_not_continuous(
                                    partition_id, tablet_info, tablet, version,
                                    par_ver_info.commit_tso, actual_max_version, first_time_update,
                                    res, attach_changelog.column_mappings);
                            continue;
                        }
                    } else {
                        _handle_publish_version_not_continuous(
                                partition_id, tablet_info, tablet, version, par_ver_info.commit_tso,
                                actual_max_version, first_time_update, res,
                                attach_changelog.column_mappings);
                        continue;
                    }
                }
            }

            auto rowset_meta_ptr = rowset->rowset_meta();
            auto tablet_id = rowset_meta_ptr->tablet_id();
            if (_publish_version_req.base_tablet_ids.contains(tablet_id)) {
                // exclude delta rows in rollup tablets
                tablet_id_to_num_delta_rows.insert(
                        {rowset_meta_ptr->tablet_id(), rowset_meta_ptr->num_rows()});
            }
            // A load which writes a changelog keeps its changelog rowset on the base tablet's
            // transaction info instead of committing a changelog tablet of its own, so its rows are
            // reported separately below, once the publish tasks have finished: a merge-on-write
            // publication can still append changelog segments to that rowset. The frontend cannot
            // derive them from the rows it loaded into the base tablets -- an update writes change
            // rows without adding a base row, and a delete adds none to the base but at least one
            // to the changelog -- and it keeps the count to estimate how many rows a read of the
            // changelog returns.
            if (attach_changelog.rowset != nullptr) {
                attached_changelog_rowsets.push_back(attach_changelog.rowset);
            }

            auto tablet_publish_txn_ptr = std::make_shared<TabletPublishTxnTask>(
                    _engine, this, tablet, rowset, attach_changelog, partition_id, transaction_id,
                    version, tablet_info, par_ver_info.commit_tso);
            tablet_tasks.push_back(tablet_publish_txn_ptr);
            auto submit_st = token->submit_func([=]() { tablet_publish_txn_ptr->handle(); });
#ifndef NDEBUG
            LOG(INFO) << "transaction_id: " << transaction_id << ", partition id: " << partition_id
                      << ", version: " << version.second
                      << " start to publish version on tablet: " << tablet_info.tablet_id
                      << ", submit status: " << submit_st.code()
                      << ", commit_tso: " << par_ver_info.commit_tso;
#endif
            CHECK(submit_st.ok()) << submit_st;
        }
    }
    token->wait();

    if (res.ok()) {
        for (const auto& tablet_task : tablet_tasks) {
            res = tablet_task->result();
            if (!res.ok()) {
                break;
            }
        }
    }

    _succ_tablets->clear();
    // check if the related tablet remained all have the version
    for (auto& par_ver_info : _publish_version_req.partition_version_infos) {
        int64_t partition_id = par_ver_info.partition_id;
        // get all partition related tablets and check whether the tablet have the related version
        std::set<TabletInfo> partition_related_tablet_infos;
        _engine.tablet_manager()->get_partition_related_tablets(partition_id,
                                                                &partition_related_tablet_infos);
        Version version(par_ver_info.version, par_ver_info.version);
        for (auto& tablet_info : partition_related_tablet_infos) {
            TabletSharedPtr tablet = _engine.tablet_manager()->get_tablet(tablet_info.tablet_id);
            auto tablet_id = tablet_info.tablet_id;
            if (tablet == nullptr) {
                add_error_tablet_id(tablet_id);
                _succ_tablets->erase(tablet_id);
                LOG(WARNING) << "publish version failed on transaction, not found tablet. "
                             << "transaction_id=" << transaction_id << ", tablet_id=" << tablet_id
                             << ", version=" << par_ver_info.version;
            } else {
                // check if the version exist, if not exist, then set publish failed
                if (_error_tablet_ids->find(tablet_id) == _error_tablet_ids->end()) {
                    if (tablet->check_version_exist(version)) {
                        // it's better to report the max continous succ version,
                        // but it maybe time cost now.
                        // current just report 0
                        (*_succ_tablets)[tablet_id] = 0;
                    } else {
                        add_error_tablet_id(tablet_id);
                        if (!res.is<PUBLISH_VERSION_NOT_CONTINUOUS>()) {
                            LOG(WARNING)
                                    << "publish version failed on transaction, tablet version not "
                                       "exists. "
                                    << "transaction_id=" << transaction_id
                                    << ", tablet_id=" << tablet_id << ", tablet_state="
                                    << tablet_state_name(tablet->tablet_state())
                                    << ", version=" << par_ver_info.version;
                        }
                    }
                }
            }
        }
    }
    for (const RowsetSharedPtr& changelog_rowset : attached_changelog_rowsets) {
        const RowsetMetaSharedPtr& rowset_meta = changelog_rowset->rowset_meta();
        tablet_id_to_num_delta_rows.insert({rowset_meta->tablet_id(), rowset_meta->num_rows()});
    }
    _calculate_tbl_num_delta_rows(tablet_id_to_num_delta_rows);

    if (!res.is<PUBLISH_VERSION_NOT_CONTINUOUS>()) {
        LOG(INFO) << "finish to publish version on transaction."
                  << "transaction_id=" << transaction_id
                  << ", cost(us): " << watch.get_elapse_time_us()
                  << ", error_tablet_size=" << _error_tablet_ids->size()
                  << ", res=" << res.to_string();
    }
    return res;
}

void EnginePublishVersionTask::_handle_publish_version_not_continuous(
        int64_t partition_id, const TabletInfo& tablet_info, const TabletSharedPtr& tablet,
        const Version& version, const int64_t commit_tso, int64_t max_version,
        bool first_time_update, Status& res,
        std::shared_ptr<const PChangelogWriteColumnMappings> column_mappings, bool allow_clone) {
    if (allow_clone && config::enable_auto_clone_on_mow_publish_missing_version) {
        LOG_INFO("mow publish submit missing rowset clone task.")
                .tag("tablet_id", tablet->tablet_id())
                .tag("version", version.second)
                .tag("replica_id", tablet->replica_id())
                .tag("partition_id", tablet->partition_id())
                .tag("table_id", tablet->table_id())
                .tag("commit_tso", commit_tso);
        Status st = _engine.submit_clone_task(tablet.get(), version.second);
        if (!st) {
            LOG_WARNING("mow publish failed to submit missing rowset clone task.")
                    .tag("st", st.msg())
                    .tag("tablet_id", tablet->tablet_id())
                    .tag("version", version.second)
                    .tag("replica_id", tablet->replica_id())
                    .tag("partition_id", tablet->partition_id())
                    .tag("table_id", tablet->table_id())
                    .tag("commit_tso", commit_tso);
        }
    }
    add_error_tablet_id(tablet_info.tablet_id);
    // When there are too many missing versions, do not directly retry the
    // publish and handle it through async publish.
    if (max_version + config::mow_publish_max_discontinuous_version_num < version.first) {
        _engine.add_async_publish_task(partition_id, tablet_info.tablet_id, version.first,
                                       _publish_version_req.transaction_id, false, commit_tso,
                                       column_mappings);
    } else {
        _discontinuous_version_tablets->emplace_back(
                DiscontinuousVersionTablet {.partition_id = partition_id,
                                            .tablet_id = tablet_info.tablet_id,
                                            .publish_version = version.first,
                                            .commit_tso = commit_tso,
                                            .column_mappings = column_mappings});
    }
    res = Status::Error<PUBLISH_VERSION_NOT_CONTINUOUS>(
            "version not continuous for mow, tablet_id={}, "
            "tablet_max_version={}, txn_version={}, commit_tso={}",
            tablet_info.tablet_id, max_version, version.first, commit_tso);
    int64_t missed_version = max_version + 1;
    int64_t missed_txn_id =
            _engine.txn_manager()->get_txn_by_tablet_version(tablet->tablet_id(), missed_version);
    bool need_log = (config::publish_version_gap_logging_threshold < 0 ||
                     max_version + config::publish_version_gap_logging_threshold >= version.second);
    if (need_log) {
        auto msg = fmt::format(
                "uniq key with merge-on-write version not continuous, "
                "missed version={}, it's transaction_id={}, current publish "
                "version={}, tablet_id={}, transaction_id={}, commit_tso={}",
                missed_version, missed_txn_id, version.second, tablet->tablet_id(),
                _publish_version_req.transaction_id, commit_tso);
        if (first_time_update) {
            LOG(INFO) << msg;
        } else {
            LOG_EVERY_SECOND(INFO) << msg;
        }
    }
}

void EnginePublishVersionTask::_calculate_tbl_num_delta_rows(
        const std::unordered_map<int64_t, int64_t>& tablet_id_to_num_delta_rows) {
    for (const auto& kv : tablet_id_to_num_delta_rows) {
        auto tablet = _engine.tablet_manager()->get_tablet(kv.first);
        if (!tablet) {
            LOG(WARNING) << "cant find tablet by tablet_id=" << kv.first;
            continue;
        }
        auto table_id = tablet->get_table_id();
        if (kv.second > 0) {
            (*_table_id_to_tablet_id_to_num_delta_rows)[table_id][kv.first] += kv.second;
            VLOG_DEBUG << "report delta rows to fe, table_id=" << table_id
                       << ", tablet=" << kv.first << ", num_rows=" << kv.second;
        }
    }
}

TabletPublishTxnTask::TabletPublishTxnTask(
        StorageEngine& engine, EnginePublishVersionTask* engine_task, TabletSharedPtr tablet,
        RowsetSharedPtr rowset, const ChangelogTxnInfo& attach_changelog, int64_t partition_id,
        int64_t transaction_id, Version version, const TabletInfo& tablet_info, int64_t commit_tso)
        : _engine(engine),
          _engine_publish_version_task(engine_task),
          _tablet(std::move(tablet)),
          _rowset(std::move(rowset)),
          _attach_changelog(attach_changelog),
          _partition_id(partition_id),
          _transaction_id(transaction_id),
          _version(version),
          _tablet_info(tablet_info),
          _mem_tracker(MemTrackerLimiter::create_shared(
                  MemTrackerLimiter::Type::OTHER,
                  fmt::format("TabletPublishTxnTask-partitionID_{}-transactionID_{}-version_{}",
                              std::to_string(partition_id), std::to_string(transaction_id),
                              version.to_string()))),
          _commit_tso(commit_tso) {
    _stats.submit_time_us = MonotonicMicros();
}

TabletPublishTxnTask::~TabletPublishTxnTask() = default;

Status publish_version_and_add_rowset(
        StorageEngine& engine, int64_t partition_id, const TabletSharedPtr& tablet,
        const RowsetSharedPtr& rowset, int64_t transaction_id, const Version& version,
        EnginePublishVersionTask* engine_publish_version_task, TabletPublishStatistics& stats,
        int64_t commit_tso, std::shared_ptr<const PChangelogWriteColumnMappings> column_mappings) {
    // ATTN: Here, the life cycle needs to be extended to prevent tablet_txn_info.pending_rs_guard in txn
    // from being released prematurely, causing path gc to mistakenly delete the dat file
    std::shared_ptr<TabletTxnInfo> extend_tablet_txn_info_lifetime = nullptr;

    // Publish the transaction
    auto result = engine.txn_manager()->publish_txn(partition_id, tablet, transaction_id, version,
                                                    &stats, extend_tablet_txn_info_lifetime,
                                                    commit_tso, std::move(column_mappings));
    if (!result.ok()) {
        LOG(WARNING) << "failed to publish version. rowset_id=" << rowset->rowset_id()
                     << ", tablet_id=" << tablet->tablet_id() << ", txn_id=" << transaction_id
                     << ", commit_tso=" << commit_tso << ", res=" << result;
        if (engine_publish_version_task) {
            engine_publish_version_task->add_error_tablet_id(tablet->tablet_id());
        }
        return result;
    }

    DBUG_EXECUTE_IF("EnginePublishVersionTask.handle.block_add_rowsets", DBUG_BLOCK);

    // Add visible rowset to tablet
    auto add_inc_rowset = [&](const TabletSharedPtr& dst_tablet,
                              const RowsetSharedPtr& dst_rowset) -> Status {
        int64_t start_time = MonotonicMicros();
        auto st = dst_tablet->add_inc_rowset(dst_rowset);
        stats.add_inc_rowset_us += MonotonicMicros() - start_time;
        if (!st.ok() && !st.is<PUSH_VERSION_ALREADY_EXIST>()) {
            LOG(WARNING) << "fail to add visible rowset to tablet. rowset_id="
                         << dst_rowset->rowset_id() << ", tablet_id=" << dst_tablet->tablet_id()
                         << ", txn_id=" << transaction_id << ", res=" << st;
            if (engine_publish_version_task) {
                engine_publish_version_task->add_error_tablet_id(dst_tablet->tablet_id());
            }
        }
        return st;
    };

    result = add_inc_rowset(tablet, rowset);
    DBUG_EXECUTE_IF("EnginePublishVersionTask.handle.after_add_inc_rowset_rowsets_block",
                    DBUG_BLOCK);
    if (!result.ok() && !result.is<PUSH_VERSION_ALREADY_EXIST>()) {
        return result;
    }

    // the changelog rowset is added to its own independent changelog tablet version chain.
    if (extend_tablet_txn_info_lifetime != nullptr &&
        extend_tablet_txn_info_lifetime->attach_changelog.rowset != nullptr) {
        const auto& attach_changelog = extend_tablet_txn_info_lifetime->attach_changelog;
        auto changelog_tablet = std::static_pointer_cast<Tablet>(attach_changelog.tablet);
        result = add_inc_rowset(changelog_tablet, attach_changelog.rowset);
        if (!result.ok() && !result.is<PUSH_VERSION_ALREADY_EXIST>()) {
            return result;
        }
    }

    return result;
}

// Acquire the migration read lock of a tablet with a 5s timeout.
static Status try_lock_migration(const TabletSharedPtr& tablet, int64_t transaction_id,
                                 std::shared_lock<std::shared_timed_mutex>& lock) {
    lock = std::shared_lock<std::shared_timed_mutex>(tablet->get_migration_lock(),
                                                     std::chrono::seconds(5));
    if (!lock.owns_lock()) {
        auto st = Status::Error<TRY_LOCK_FAILED, false>("got migration_rlock failed, tablet_id={}",
                                                        tablet->tablet_id());
        LOG(WARNING) << "failed to publish version. tablet_id=" << tablet->tablet_id()
                     << ", txn_id=" << transaction_id << ", res=" << st;
        return st;
    }
    return Status::OK();
}

void TabletPublishTxnTask::handle() {
    SCOPED_ATTACH_TASK(_mem_tracker);
    // the changelog is published to its own changelog tablet together with the base tablet, acquire
    // both tablets' locks in changelog-first order.
    auto changelog_tablet = std::static_pointer_cast<Tablet>(_attach_changelog.tablet);
    std::shared_lock<std::shared_timed_mutex> changelog_migration_rlock;
    std::shared_lock<std::shared_timed_mutex> migration_rlock;
    if (changelog_tablet != nullptr) {
        if (_result = try_lock_migration(changelog_tablet, _transaction_id,
                                         changelog_migration_rlock);
            !_result.ok()) {
            return;
        }
    }
    if (_result = try_lock_migration(_tablet, _transaction_id, migration_rlock); !_result.ok()) {
        return;
    }

    std::unique_lock<std::mutex> changelog_rowset_update_lock;
    if (changelog_tablet != nullptr) {
        changelog_rowset_update_lock =
                std::unique_lock<std::mutex>(changelog_tablet->get_rowset_update_lock());
    }
    std::unique_lock<std::mutex> rowset_update_lock(_tablet->get_rowset_update_lock(),
                                                    std::defer_lock);
    if (_tablet->enable_unique_key_merge_on_write()) {
        rowset_update_lock.lock();
    }
    _stats.schedule_time_us = MonotonicMicros() - _stats.submit_time_us;
    _result = publish_version_and_add_rowset(
            _engine, _partition_id, _tablet, _rowset, _transaction_id, _version,
            _engine_publish_version_task, _stats, _commit_tso, _attach_changelog.column_mappings);

    if (!_result.ok()) {
        return;
    }

    int64_t cost_us = MonotonicMicros() - _stats.submit_time_us;
    g_tablet_publish_latency << cost_us;
    _stats.record_in_bvar();
    LOG(INFO) << "publish version successfully on tablet"
              << ", table_id=" << _tablet->table_id() << ", tablet=" << _tablet->tablet_id()
              << ", transaction_id=" << _transaction_id << ", version=" << _version.first
              << ", num_rows=" << _rowset->num_rows() << ", res=" << _result
              << ", cost: " << cost_us << "(us) "
              << (cost_us > 500 * 1000 ? _stats.to_string() : "");

    _result = Status::OK();
}

void AsyncTabletPublishTask::handle() {
    SCOPED_ATTACH_TASK(_mem_tracker);
    std::map<TabletInfo, RowsetSharedPtr> tablet_related_rs;
    std::map<TabletInfo, std::shared_ptr<TabletTxnInfo>> tablet_related_txn_infos;
    _engine.txn_manager()->get_txn_related_tablets(_transaction_id, _partition_id,
                                                   &tablet_related_rs, &tablet_related_txn_infos);
    auto iter = tablet_related_rs.find(TabletInfo(_tablet->tablet_id(), _tablet->tablet_uid()));
    if (iter == tablet_related_rs.end()) {
        return;
    }
    auto txn_info_it =
            tablet_related_txn_infos.find(TabletInfo(_tablet->tablet_id(), _tablet->tablet_uid()));
    DCHECK(txn_info_it != tablet_related_txn_infos.end());
    RowsetSharedPtr rowset = iter->second;
    Version version(_version, _version);

    // the changelog is published to its own changelog tablet together with the base tablet, acquire
    // both tablets' locks in changelog-first order.
    auto changelog_tablet =
            std::static_pointer_cast<Tablet>(txn_info_it->second->attach_changelog.tablet);
    std::shared_lock<std::shared_timed_mutex> changelog_migration_rlock;
    std::shared_lock<std::shared_timed_mutex> migration_rlock;
    if (changelog_tablet != nullptr) {
        if (!try_lock_migration(changelog_tablet, _transaction_id, changelog_migration_rlock)
                     .ok()) {
            return;
        }
    }
    if (!try_lock_migration(_tablet, _transaction_id, migration_rlock).ok()) {
        return;
    }
    std::unique_lock<std::mutex> changelog_rowset_update_lock;
    if (changelog_tablet != nullptr) {
        changelog_rowset_update_lock =
                std::unique_lock<std::mutex>(changelog_tablet->get_rowset_update_lock());
    }
    std::lock_guard<std::mutex> wrlock(_tablet->get_rowset_update_lock());
    _stats.schedule_time_us = MonotonicMicros() - _stats.submit_time_us;

    auto publish_status =
            publish_version_and_add_rowset(_engine, _partition_id, _tablet, rowset, _transaction_id,
                                           version, nullptr, _stats, _commit_tso, _column_mappings);

    if (!publish_status.ok()) {
        return;
    }

    int64_t cost_us = MonotonicMicros() - _stats.submit_time_us;
    // print stats if publish cost > 500ms
    g_tablet_publish_latency << cost_us;
    _stats.record_in_bvar();
    LOG(INFO) << "async publish version successfully on tablet, table_id=" << _tablet->table_id()
              << ", tablet=" << _tablet->tablet_id() << ", transaction_id=" << _transaction_id
              << ", version=" << _version << ", num_rows=" << rowset->num_rows()
              << ", res=" << publish_status << ", cost: " << cost_us << "(us) "
              << (cost_us > 500 * 1000 ? _stats.to_string() : "");
}

} // namespace doris
