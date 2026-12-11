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

#include "runtime/exec_env.h"

#include <gen_cpp/HeartbeatService_types.h>
#include <glog/logging.h>

#include <algorithm>
#include <mutex>
#include <set>
#include <utility>

#include "common/config.h"
#include "common/logging.h"
#include "exec/exchange/vdata_stream_mgr.h"
#include "exec/sink/delta_writer_v2_pool.h"
#include "exec/sink/load_stream_map_pool.h"
#include "format_v2/table/fluss_union_lake_reader.h"
#include "io/cache/fs_file_cache_storage.h"
#include "load/channel/load_channel_mgr.h"
#include "load/channel/load_stream_mgr.h"
#include "load/memtable/memtable_memory_limiter.h"
#include "load/stream_load/stream_load_context.h"
#include "runtime/cluster_info.h"
#include "runtime/fragment_mgr.h"
#include "runtime/frontend_info.h"
#include "runtime/memory/lru_cache_policy.h"
#include "storage/index/index_writer.h" // TmpFileDirs, completed here rather than in the header
#include "storage/olap_define.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet_manager.h"
#include "util/debug_util.h"
#include "util/threadpool.h" // ThreadPool must be complete: unique_ptr member assignment
#include "util/time.h"

namespace doris {

#ifdef BE_TEST
void ExecEnv::set_inverted_index_searcher_cache(
        segment_v2::InvertedIndexSearcherCache* inverted_index_searcher_cache) {
    _inverted_index_searcher_cache = inverted_index_searcher_cache;
}
void ExecEnv::set_tmp_file_dir(std::unique_ptr<segment_v2::TmpFileDirs> tmp_file_dirs) {
    _tmp_file_dirs = std::move(tmp_file_dirs);
}
void ExecEnv::set_storage_engine(std::unique_ptr<BaseStorageEngine>&& engine) {
    _storage_engine = std::move(engine);
}
void ExecEnv::set_write_cooldown_meta_executors() {
    _write_cooldown_meta_executors = std::make_unique<WriteCooldownMetaExecutors>();
}

void ExecEnv::set_memtable_memory_limiter(MemTableMemoryLimiter* limiter) {
    _memtable_memory_limiter.reset(limiter);
}
void ExecEnv::set_file_cache_open_fd_cache(std::unique_ptr<io::FDCache>&& fd_cache) {
    _file_cache_open_fd_cache = std::move(fd_cache);
}
void ExecEnv::set_non_block_close_thread_pool(std::unique_ptr<ThreadPool>&& pool) {
    _non_block_close_thread_pool = std::move(pool);
}
void ExecEnv::set_obj_storage_upload_thread_pool(std::unique_ptr<ThreadPool>&& pool) {
    _obj_storage_upload_thread_pool = std::move(pool);
}
#endif // BE_TEST

// init_mem_env() and destroy() call these in production, where BE_TEST is not defined.
void ExecEnv::init_fluss_union_tail_cache() {
    DCHECK(_fluss_union_tail_cache == nullptr);
    _fluss_union_tail_cache = format::fluss::FlussUnionLakeReader::create_tail_cache();
}

void ExecEnv::destroy_fluss_union_tail_cache() {
    // A function-static cache would unregister after graceful exit has already deleted CacheManager.
    SAFE_DELETE(_fluss_union_tail_cache);
}

Result<BaseTabletSPtr> ExecEnv::get_tablet(int64_t tablet_id, SyncRowsetStats* sync_stats,
                                           bool force_use_only_cached, bool cache_on_miss) {
    auto storage_engine = GetInstance()->_storage_engine.get();
    return storage_engine != nullptr
                   ? storage_engine->get_tablet(tablet_id, sync_stats, force_use_only_cached,
                                                cache_on_miss)
                   : ResultError(Status::InternalError("failed to get tablet {}", tablet_id));
}

Status ExecEnv::get_tablet_meta(int64_t tablet_id, TabletMetaSharedPtr* tablet_meta,
                                bool force_use_only_cached) {
    auto storage_engine = GetInstance()->_storage_engine.get();
    if (storage_engine == nullptr) {
        return Status::InternalError("storage engine is not initialized");
    }
    return storage_engine->get_tablet_meta(tablet_id, tablet_meta, force_use_only_cached);
}

const std::string& ExecEnv::token() const {
    return _cluster_info->token;
}

void ExecEnv::clear_stream_mgr() {
    if (_vstream_mgr) {
        SAFE_DELETE(_vstream_mgr);
    }
}

std::vector<TFrontendInfo> ExecEnv::get_frontends() {
    std::lock_guard<std::mutex> lg(_frontends_lock);
    std::vector<TFrontendInfo> infos;
    for (const auto& cur_fe : *_frontends) {
        infos.push_back(cur_fe.second.info);
    }
    return infos;
}

void ExecEnv::update_frontends(const std::vector<TFrontendInfo>& new_fe_infos) {
    std::lock_guard<std::mutex> lg(_frontends_lock);

    std::set<TNetworkAddress> dropped_fes;

    for (const auto& cur_fe : *_frontends) {
        dropped_fes.insert(cur_fe.first);
    }

    for (const auto& coming_fe_info : new_fe_infos) {
        auto itr = _frontends->find(coming_fe_info.coordinator_address);

        if (itr == _frontends->end()) {
            LOG(INFO) << "A completely new frontend, " << PrintFrontendInfo(coming_fe_info);

            _frontends->insert(std::pair<TNetworkAddress, FrontendInfo>(
                    coming_fe_info.coordinator_address,
                    FrontendInfo {coming_fe_info, GetCurrentTimeMicros() / 1000, /*first time*/
                                  GetCurrentTimeMicros() / 1000 /*last time*/}));

            continue;
        }

        dropped_fes.erase(coming_fe_info.coordinator_address);

        if (coming_fe_info.process_uuid == 0) {
            LOG(WARNING) << "Frontend " << PrintFrontendInfo(coming_fe_info)
                         << " is in an unknown state.";
        }

        if (coming_fe_info.process_uuid == itr->second.info.process_uuid) {
            itr->second.last_reveiving_time_ms = GetCurrentTimeMicros() / 1000;
            continue;
        }

        // If we get here, means this frontend has already restarted.
        itr->second.info.process_uuid = coming_fe_info.process_uuid;
        itr->second.first_receiving_time_ms = GetCurrentTimeMicros() / 1000;
        itr->second.last_reveiving_time_ms = GetCurrentTimeMicros() / 1000;
        LOG(INFO) << "Update frontend " << PrintFrontendInfo(coming_fe_info);
    }

    for (const auto& dropped_fe : dropped_fes) {
        LOG(INFO) << "Frontend " << PrintThriftNetworkAddress(dropped_fe)
                  << " has already been dropped, remove it";
        _frontends->erase(dropped_fe);
    }
}

std::map<TNetworkAddress, FrontendInfo> ExecEnv::get_running_frontends() {
    std::lock_guard<std::mutex> lg(_frontends_lock);
    std::map<TNetworkAddress, FrontendInfo> res;
    const int expired_duration = config::fe_expire_duration_seconds * 1000;
    const auto now = GetCurrentTimeMicros() / 1000;

    for (const auto& pair : *_frontends) {
        auto& brpc_addr = pair.first;
        auto& fe_info = pair.second;

        if (fe_info.info.process_uuid == 0) {
            // FE is in an unknown state, regart it as alive. conservative
            res[brpc_addr] = fe_info;
        } else {
            if (now - fe_info.last_reveiving_time_ms < expired_duration) {
                // If fe info has just been update in last expired_duration, regard it as running.
                res[brpc_addr] = fe_info;
            } else {
                // Fe info has not been udpate for more than expired_duration, regard it as an abnormal.
                // Abnormal means this fe can not connect to master, and it is not dropped from cluster.
                // or fe do not have master yet.
                LOG_EVERY_N(WARNING, 50) << fmt::format(
                        "Frontend {}:{} has not update its hb for more than {} secs, regard it as "
                        "abnormal",
                        brpc_addr.hostname, brpc_addr.port, config::fe_expire_duration_seconds);
            }
        }
    }

    return res;
}

void ExecEnv::wait_for_shutdown_heartbeat() {
    int32_t elapsed = 0;
    while (!k_shutdown_heartbeat_sent && elapsed < config::grace_shutdown_heartbeat_wait_seconds) {
        sleep(1);
        ++elapsed;
    }
    LOG(INFO) << "shutdown heartbeat prepared: " << k_shutdown_heartbeat_sent.load() << ", waited "
              << elapsed << " seconds";
    // The response may still be in transit. This buffer also gives followers time
    // to replay shutdown state. It does not prove that every FE has applied it.
    sleep(std::max(0, config::grace_shutdown_heartbeat_propagation_seconds));
}

void ExecEnv::wait_for_all_tasks_done() {
    // The cloud load receiver and coordinator must finish. For example,
    // an HTTP upload or transaction commit can outlive all of its pipeline fragments.
    // Shared-nothing LoadStreamMgr receivers are not counted here. With a remote
    // coordinator they can still be writing when all three counts below are zero.
    // TODO: Extend draining to shared-nothing receivers with a nonblocking census
    // and cleanup of failed StreamAccept registrations.
    int32_t wait_seconds_passed = 0;
    while (true) {
        int num_queries = _fragment_mgr->running_query_num();
        size_t num_channels = _load_channel_mgr->num_active_channels();
        size_t num_loads = StreamLoadContext::num_active_contexts();
        if (num_queries == 0 && num_channels == 0 && num_loads == 0) {
            break;
        }
        if (wait_seconds_passed >= doris::config::grace_shutdown_wait_seconds) {
            LOG(INFO) << "shutdown wait expired after " << wait_seconds_passed
                      << " seconds: " << num_queries << " queries, " << num_channels
                      << " load channels, " << num_loads << " load contexts";
            break;
        }
        LOG(INFO) << "waiting for shutdown: " << num_queries << " queries, " << num_channels
                  << " load channels, " << num_loads << " load contexts";
        sleep(1);
        ++wait_seconds_passed;
    }
    // This is a conservative strategy.
    // Because a query might still have fragments running on other BE nodes.
    // In other words, the query hasn't truly terminated.
    // If the current BE is shut down at this point,
    // the FE will detect the downtime of a related BE and cancel the entire query,
    // defeating the purpose of a graceful stop.
    sleep(config::grace_shutdown_post_delay_seconds);
}

bool ExecEnv::check_auth_token(const std::string& auth_token) {
    return _cluster_info->curr_auth_token == auth_token ||
           _cluster_info->last_auth_token == auth_token;
}

} // namespace doris
