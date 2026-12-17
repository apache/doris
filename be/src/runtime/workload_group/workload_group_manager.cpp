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

#include "runtime/workload_group/workload_group_manager.h"

#include <glog/logging.h>

#include <algorithm>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/block/block.h"
#include "exec/pipeline/task_scheduler.h"
#include "exec/scan/scanner_scheduler.h"
#include "information_schema/schema_scanner_helper.h"
#include "runtime/memory/global_memory_arbitrator.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_group/workload_group_metrics.h"
#include "util/mem_info.h"
#include "util/pretty_printer.h"
#include "util/threadpool.h"
#include "util/time.h"

namespace doris {

#include "common/compile_check_begin.h"

const static std::string INTERNAL_NORMAL_WG_NAME = "normal";
const static uint64_t INTERNAL_NORMAL_WG_ID = 1;

PausedQuery::PausedQuery(std::shared_ptr<ResourceContext> resource_ctx, double cache_ratio,
                         int64_t reserve_size, int64_t enqueue_at_ms)
        : resource_ctx_(resource_ctx),
          enqueue_at(enqueue_at_ms),
          cache_ratio_(cache_ratio),
          reserve_size_(reserve_size),
          query_id_(print_id(resource_ctx->task_controller()->task_id())) {}

WorkloadGroupMgr::~WorkloadGroupMgr() = default;

WorkloadGroupMgr::WorkloadGroupMgr() = default;

WorkloadGroupPtr WorkloadGroupMgr::get_or_create_workload_group(
        const WorkloadGroupInfo& fe_wg_info) {
    std::lock_guard<std::shared_mutex> w_lock(_group_mutex);
    // 1. update internal wg's id
    if (fe_wg_info.name == INTERNAL_NORMAL_WG_NAME) {
        // normal wg's id maybe not equal to BE's id, so that need update it
        reset_workload_group_id(INTERNAL_NORMAL_WG_NAME, fe_wg_info.id);
    }

    // 2. check and update wg
    if (LIKELY(_workload_groups.count(fe_wg_info.id))) {
        auto workload_group = _workload_groups[fe_wg_info.id];
        workload_group->check_and_update(fe_wg_info);
        return workload_group;
    }

    auto new_task_group = WorkloadGroup::create_shared(fe_wg_info);
    _workload_groups[fe_wg_info.id] = new_task_group;
    return new_task_group;
}

WorkloadGroupPtr WorkloadGroupMgr::get_group(std::vector<uint64_t>& id_list) {
    WorkloadGroupPtr ret_wg = nullptr;
    int wg_cout = 0;
    {
        std::shared_lock<std::shared_mutex> r_lock(_group_mutex);
        for (auto& wg_id : id_list) {
            if (_workload_groups.find(wg_id) != _workload_groups.end()) {
                wg_cout++;
                ret_wg = _workload_groups.at(wg_id);
            }
        }
    }

    if (wg_cout > 1) {
        std::stringstream ss;
        ss << "Unexpected error: find too much wg in BE; input id=";

        for (auto& id : id_list) {
            ss << id << ",";
        }

        ss << " be wg: ";
        for (auto& wg_pair : _workload_groups) {
            ss << wg_pair.second->debug_string() << ", ";
        }
        LOG(ERROR) << ss.str();
    }
    DCHECK(wg_cout <= 1);

    if (ret_wg == nullptr) {
        std::shared_lock<std::shared_mutex> r_lock(_group_mutex);
        for (auto& wg_pair : _workload_groups) {
            if (wg_pair.second->name() == INTERNAL_NORMAL_WG_NAME) {
                ret_wg = wg_pair.second;
                break;
            }
        }
    }

    if (ret_wg == nullptr) {
        throw Exception(ErrorCode::INTERNAL_ERROR, "not even find normal wg in BE");
    }
    return ret_wg;
}

void WorkloadGroupMgr::reset_workload_group_id(std::string workload_group_name, uint64_t new_id) {
    WorkloadGroupPtr wg_ptr = nullptr;
    uint64_t old_wg_id = -1;
    for (auto& wg_pair : _workload_groups) {
        uint64_t wg_id = wg_pair.first;
        WorkloadGroupPtr wg = wg_pair.second;
        if (workload_group_name == wg->name() && wg_id != new_id) {
            wg_ptr = wg_pair.second;
            old_wg_id = wg_id;
            break;
        }
    }
    if (wg_ptr) {
        _workload_groups.erase(old_wg_id);
        // The group stays in the cgroup directory of the id it was created with, which
        // delete_workload_group_by_ids() keeps only for the internal normal group.
        wg_ptr->set_id(new_id);
        _workload_groups[wg_ptr->id()] = wg_ptr;
        LOG(INFO) << "workload group's id changed, before: " << old_wg_id
                  << ", after:" << wg_ptr->id();
    }
}

void WorkloadGroupMgr::delete_workload_group_by_ids(std::set<uint64_t> used_wg_id) {
    int64_t begin_time = MonotonicMillis();
    // 1 get delete group without running queries
    std::vector<WorkloadGroupPtr> deleted_task_groups;
    size_t old_wg_size = 0;
    size_t new_wg_size = 0;
    {
        std::lock_guard<std::shared_mutex> write_lock(_group_mutex);
        old_wg_size = _workload_groups.size();
        for (auto& _workload_group : _workload_groups) {
            uint64_t wg_id = _workload_group.first;
            auto workload_group_ptr = _workload_group.second;
            if (used_wg_id.find(wg_id) == used_wg_id.end()) {
                workload_group_ptr->shutdown();
                LOG(INFO) << "[topic_publish_wg] shutdown wg:" << wg_id;
            }
            // wg is shutdown and running rum = 0, its resource can be released in BE
            if (workload_group_ptr->can_be_dropped()) {
                LOG(INFO) << "[topic_publish_wg]There is no query in wg " << wg_id
                          << ", delete it.";
                deleted_task_groups.push_back(workload_group_ptr);
            }
        }
    }

    // 2 stop active thread
    for (auto& wg : deleted_task_groups) {
        // There is not lock here, but the tg may be released by another
        // thread, so that we should use shared ptr here, not use wg_id
        wg->try_stop_schedulers();
    }

    // 3 release resource in memory
    {
        std::lock_guard<std::shared_mutex> write_lock(_group_mutex);
        for (auto& wg : deleted_task_groups) {
            _workload_groups.erase(wg->id());
        }
        new_wg_size = _workload_groups.size();
    }

    // 4 clear cgroup dir
    // NOTE(wb) currently we use rmdir to delete cgroup path,
    // this action may be failed until task file is cleared which means all thread are stopped.
    // So the first time to rmdir a cgroup path may failed.
    // Using cgdelete has no such issue.
    {
        if (!config::doris_cgroup_cpu_path.empty()) {
            // reset_workload_group_id() changes the internal normal group's id, but its threads
            // stay in query/1. Keep that directory even when the FE omits INTERNAL_NORMAL_WG_ID.
            used_wg_id.insert(INTERNAL_NORMAL_WG_ID);
            std::lock_guard<std::shared_mutex> write_lock(_clear_cgroup_lock);
            Status ret = CgroupCpuCtl::delete_unused_cgroup_path(used_wg_id);
            if (!ret.ok()) {
                LOG(WARNING) << "[topic_publish_wg]" << ret.to_string();
            }
        }
    }
    int64_t time_cost_ms = MonotonicMillis() - begin_time;
    if (deleted_task_groups.size() > 0) {
        LOG(INFO) << "[topic_publish_wg]finish clear unused workload group, time cost: "
                  << time_cost_ms << " ms, deleted group size:" << deleted_task_groups.size()
                  << ", before wg size=" << old_wg_size << ", after wg size=" << new_wg_size;
    }
}

void WorkloadGroupMgr::do_sweep() {
    std::shared_lock<std::shared_mutex> r_lock(_group_mutex);
    for (auto& [wg_id, wg] : _workload_groups) {
        wg->do_sweep();
    }
}

struct WorkloadGroupMemInfo {
    int64_t total_mem_used = 0;
    std::list<std::shared_ptr<MemTrackerLimiter>> tracker_snapshots =
            std::list<std::shared_ptr<MemTrackerLimiter>>();
};

void WorkloadGroupMgr::refresh_workload_group_memory_state() {
    std::shared_lock<std::shared_mutex> r_lock(_group_mutex);

    // 1. make all workload groups memory snapshots(refresh workload groups total memory used at the same time)
    // and calculate total memory used of all queries.
    int64_t all_workload_groups_mem_usage = 0;
    for (auto& [wg_id, wg] : _workload_groups) {
        all_workload_groups_mem_usage += wg->refresh_memory_usage();
    }
    if (all_workload_groups_mem_usage > 0) {
        std::string debug_msg = fmt::format(
                "\nProcess Memory Summary: {}, {}, all workload groups memory usage: {}",
                doris::GlobalMemoryArbitrator::process_memory_used_details_str(),
                doris::GlobalMemoryArbitrator::sys_mem_available_details_str(),
                PrettyPrinter::print(all_workload_groups_mem_usage, TUnit::BYTES));
        LOG_EVERY_T(INFO, 60) << debug_msg;
    }
    for (auto& wg : _workload_groups) {
        update_queries_limit_(wg.second, false);
    }
}

void WorkloadGroupMgr::get_wg_resource_usage(Block* block) {
    int64_t be_id = ExecEnv::GetInstance()->cluster_info()->backend_id;
    int cpu_num = CpuInfo::num_cores();
    cpu_num = cpu_num <= 0 ? 1 : cpu_num;
    uint64_t total_cpu_time_ns_per_second = cpu_num * 1000000000LL;

    std::shared_lock<std::shared_mutex> r_lock(_group_mutex);
    block->reserve(_workload_groups.size());
    for (const auto& [id, wg] : _workload_groups) {
        SchemaScannerHelper::insert_int64_value(0, be_id, block);
        SchemaScannerHelper::insert_int64_value(1, wg->id(), block);
        SchemaScannerHelper::insert_int64_value(2, wg->get_metrics()->get_memory_used(), block);

        double cpu_usage_p = (double)wg->get_metrics()->get_cpu_time_nanos_per_second() /
                             (double)total_cpu_time_ns_per_second * 100;
        cpu_usage_p = std::round(cpu_usage_p * 100.0) / 100.0;

        SchemaScannerHelper::insert_double_value(3, cpu_usage_p, block);
        SchemaScannerHelper::insert_int64_value(
                4, wg->get_metrics()->get_local_scan_bytes_per_second(), block);
        SchemaScannerHelper::insert_int64_value(
                5, wg->get_metrics()->get_remote_scan_bytes_per_second(), block);
    }
}

void WorkloadGroupMgr::refresh_workload_group_metrics() {
    std::shared_lock<std::shared_mutex> r_lock(_group_mutex);
    for (const auto& [id, wg] : _workload_groups) {
        wg->get_metrics()->refresh_metrics();
    }
}

void WorkloadGroupMgr::update_memtable_flush_threads() {
    std::shared_lock<std::shared_mutex> r_lock(_group_mutex);
    for (const auto& [id, wg] : _workload_groups) {
        wg->update_memtable_flush_threads();
    }
}

void WorkloadGroupMgr::add_paused_query(const std::shared_ptr<ResourceContext>& resource_ctx,
                                        int64_t reserve_size, const Status& status) {
    DCHECK(resource_ctx != nullptr);
    resource_ctx->task_controller()->update_paused_reason(status);
    resource_ctx->task_controller()->set_low_memory_mode(true);
    resource_ctx->task_controller()->set_memory_sufficient(false);
    // A query paused for process memory is resumed once its recorded reservation fits and every
    // blocked task then retries its own request. A retry that fails again (another task took the
    // memory first, or a sibling that fit on its own still does not fit next to the others)
    // pauses the query again: it continues the wait it was resumed from, so that the wait stays
    // bounded by spill_in_paused_queue_timeout_ms. The wait ends with the first reservation that
    // succeeds, see PipelineTask::_try_to_reserve_memory().
    const int64_t now_ms = MonotonicMillis();
    const int64_t enqueue_at =
            status.is<ErrorCode::PROCESS_MEMORY_EXCEEDED>()
                    ? resource_ctx->task_controller()->start_process_memory_wait(now_ms)
                    : now_ms;
    std::lock_guard<std::mutex> lock(_paused_queries_lock);
    auto wg = resource_ctx->workload_group();
    auto& queries_list = _paused_queries_list[wg];
    auto&& [it, inserted] = queries_list.emplace(
            resource_ctx,
            doris::GlobalMemoryArbitrator::last_affected_cache_capacity_adjust_weighted,
            reserve_size, enqueue_at);
    // Check if this is an invalid reserve, for example, if the reserve size is too large, larger than the query limit
    // if hard limit is enabled, then not need enable other queries hard limit.
    if (inserted) {
        LOG(INFO) << "Insert one new paused query: "
                  << resource_ctx->task_controller()->debug_string()
                  << ", workload group: " << wg->debug_string() << ", waited " << it->elapsed_time()
                  << " ms";
    } else if (reserve_size > it->reserve_size_) {
        // Another task of the same query already failed a smaller reservation. The query is
        // resumed as a whole and every blocked task then retries its own request, so record the
        // largest pending one: the query is woken up once that one fits, which is when the
        // tasks can reserve one after another (a task releases its reservation after each
        // block, so the pending requests do not need to fit at the same time). Waking it up
        // for a smaller one would fail the largest again right away.
        LOG(INFO) << "Query: " << print_id(resource_ctx->task_controller()->task_id())
                  << " is already paused, raise the recorded reservation from "
                  << PrettyPrinter::print_bytes(it->reserve_size_) << " to "
                  << PrettyPrinter::print_bytes(reserve_size);
        auto node = queries_list.extract(it);
        node.value().reserve_size_ = reserve_size;
        queries_list.insert(std::move(node));
    } else {
        LOG(INFO) << "Query: " << print_id(resource_ctx->task_controller()->task_id())
                  << " is already paused, keep the recorded reservation "
                  << PrettyPrinter::print_bytes(it->reserve_size_)
                  << " which is not smaller than the pending "
                  << PrettyPrinter::print_bytes(reserve_size);
    }
}

/**
 * Strategy 1: A revocable query should not have any running task(PipelineTask).
 * strategy 2: If the workload group has any task exceed workload group memlimit, then set all queryctx's memlimit
 * strategy 3: If any query exceed process memlimit, then should clear all caches.
 * strategy 4: If any query exceed query's memlimit, then do spill disk or cancel it.
 * strategy 5: If any query exceed process's memlimit and cache is zero, then do following:
 */
void WorkloadGroupMgr::handle_paused_queries() {
    {
        std::shared_lock<std::shared_mutex> r_lock(_group_mutex);
        std::unique_lock<std::mutex> lock(_paused_queries_lock);
        for (auto& [wg_id, wg] : _workload_groups) {
            if (_paused_queries_list[wg].empty()) {
                // Add an empty set to wg that not contains paused queries.
            }
        }
    }

    std::unique_lock<std::mutex> lock(_paused_queries_lock);
    bool has_recently_cancelled_query = false;
    std::set<WorkloadGroupPtr> wgs_with_recently_cancelled;
    for (auto it = _paused_queries_list.begin(); it != _paused_queries_list.end();) {
        auto& queries_list = it->second;
        for (auto query_it = queries_list.begin(); query_it != queries_list.end();) {
            auto resource_ctx = query_it->resource_ctx_.lock();
            // The query is finished during in paused list.
            if (resource_ctx == nullptr) {
                LOG(INFO) << "Query: " << query_it->query_id() << " is nullptr, erase it.";
                query_it = queries_list.erase(query_it);
                continue;
            }
            if (resource_ctx->task_controller()->is_cancelled()) {
                if (resource_ctx->task_controller()->cancel_elapsed_millis() <
                    config::wait_cancel_release_memory_ms) {
                    // Recently cancelled — may still be releasing memory. Record it so that
                    // PROCESS_MEMORY_EXCEEDED queries wait globally and
                    // WORKLOAD_GROUP_MEMORY_EXCEEDED queries wait within the same WG.
                    has_recently_cancelled_query = true;
                    wgs_with_recently_cancelled.insert(it->first);
                    ++query_it;
                } else {
                    // Cancelled long ago — no longer releasing memory. Remove it now to
                    // avoid unnecessary processing in Phase 4.
                    LOG(INFO) << "Query: " << query_it->query_id()
                              << " was cancelled and has exceeded wait time, erase it.";
                    query_it = queries_list.erase(query_it);
                }
                continue;
            }
            ++query_it;
        }
        if (queries_list.empty()) {
            it = _paused_queries_list.erase(it);
            continue;
        } else {
            // Finished deal with one workload group, and should deal with next one.
            ++it;
        }
    }

    // In previous loop, some query is cancelled, and now there is no query in cancel list. Resume all paused queries.
    if (revoking_memory_from_other_query_) {
        if (has_recently_cancelled_query) {
            // Still waiting for the cancelled query to release memory.
            return;
        }
        for (auto it = _paused_queries_list.begin(); it != _paused_queries_list.end();) {
            auto& queries_list = it->second;
            for (auto query_it = queries_list.begin(); query_it != queries_list.end();) {
                auto resource_ctx = query_it->resource_ctx_.lock();
                // The query is finished during in paused list.
                if (resource_ctx == nullptr) {
                    LOG(INFO) << "Query: " << query_it->query_id() << " is nullptr, erase it.";
                    query_it = queries_list.erase(query_it);
                    continue;
                }
                if (resource_ctx->task_controller()->is_cancelled()) {
                    LOG(INFO) << "Query: " << query_it->query_id()
                              << " is already cancelled, erase it from paused list.";
                    query_it = queries_list.erase(query_it);
                    continue;
                }
                LOG(INFO) << "Query " << print_id(resource_ctx->task_controller()->task_id())
                          << " is blocked due to process memory not enough, but already "
                             "cancelled some queries, resume it now.";
                resource_ctx->task_controller()->set_memory_sufficient(true);
                query_it = queries_list.erase(query_it);
            }
            if (queries_list.empty()) {
                it = _paused_queries_list.erase(it);
            } else {
                ++it;
            }
        }
        revoking_memory_from_other_query_ = false;
        return;
    }

    for (auto it = _paused_queries_list.begin(); it != _paused_queries_list.end();) {
        auto& queries_list = it->second;
        auto query_count = queries_list.size();
        const auto& wg = it->first;

        if (query_count != 0) {
            LOG_EVERY_T(INFO, 1) << "Paused queries count of workload group " << wg->name() << ": "
                                 << query_count;
        }

        bool has_changed_hard_limit = false;
        bool exceed_low_watermark = false;
        bool exceed_high_watermark = false;
        wg->check_mem_used(&exceed_low_watermark, &exceed_high_watermark);
        // If the query is paused because its limit exceed the query itself's memlimit, then just spill disk.
        // The query's memlimit is set using slot mechanism and its value is set using the user settings, not
        // by weighted value. So if reserve failed, then it is actually exceed limit.
        for (auto query_it = queries_list.begin(); query_it != queries_list.end();) {
            auto resource_ctx = query_it->resource_ctx_.lock();
            // The query is finished during in paused list.
            if (resource_ctx == nullptr) {
                LOG(INFO) << "Query: " << query_it->query_id() << " is nullptr, erase it.";
                query_it = queries_list.erase(query_it);
                continue;
            }

            // Recently cancelled queries are kept in the list by Phase 2 for
            // delay-waiting tracking. Skip them here — they must not be processed
            // (spilled/cancelled/resumed) by Phase 4.
            if (resource_ctx->task_controller()->is_cancelled()) {
                ++query_it;
                continue;
            }

            if (resource_ctx->task_controller()
                        ->paused_reason()
                        .is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) {
                // Streamload, kafka load, group commit will never have query memory exceeded error because
                // their  query limit is very large.
                bool spill_res = handle_single_query_(
                        resource_ctx, query_it->reserve_size_, query_it->elapsed_time(),
                        resource_ctx->task_controller()->paused_reason());
                if (!spill_res) {
                    ++query_it;
                    continue;
                } else {
                    VLOG_DEBUG << "Query: " << print_id(resource_ctx->task_controller()->task_id())
                               << " remove from paused list";
                    query_it = queries_list.erase(query_it);
                    // The query is cancelled, just break. And wait for the query to release the memory. Other query maybe not need spill.
                    if (resource_ctx->task_controller()->is_cancelled()) {
                        revoking_memory_from_other_query_ = true;
                        return;
                    }
                    continue;
                }
            } else if (resource_ctx->task_controller()
                               ->paused_reason()
                               .is<ErrorCode::WORKLOAD_GROUP_MEMORY_EXCEEDED>()) {
                // For WORKLOAD_GROUP_MEMORY_EXCEEDED: only wait if a cancelled query in the
                // SAME WG is releasing memory (WG memory pools are independent across WGs).
                if (wgs_with_recently_cancelled.contains(wg)) {
                    ++query_it;
                    continue;
                }
                // here query is paused because of WORKLOAD_GROUP_MEMORY_EXCEEDED,
                // wg of the current query may not actually exceed the limit,
                // just (wg consumption + current query expected reserve memory > wg memory limit)
                // if the current query memory consumption + expected reserve memory exceeds the limit,
                // it may be that the expected reserve memory is too large,
                // wg memory is insufficient at this time,
                // so the current query should try to release memory by itself,
                // but here we did not directly try to spill this query,
                // set the query's limit only, and then wake up the current query to continue execution.
                //
                // if the expected reserve memory estimate is correct, high probability,
                // query will enter the pause state again, the reason is expected to be QUERY_MEMORY_EXCEEDED,
                // and handle_single_query_ will be called to spill.
                //
                // Of course, if the actual required memory is less than the reserved memory,
                // or if there is enough memory when continuing to execute,
                // it will run successfully without spilling.
                if (resource_ctx->memory_context()->adjusted_mem_limit() <
                    resource_ctx->memory_context()->current_memory_bytes() +
                            query_it->reserve_size_) {
                    // The query not exceed the query limit, but exceed the expected query limit when the workload
                    // group memory is not enough, use the litter memory limit to let the query exceed query limit.
                    resource_ctx->memory_context()->set_mem_limit(
                            resource_ctx->memory_context()->adjusted_mem_limit());
                    resource_ctx->task_controller()->set_memory_sufficient(true);
                    LOG(INFO) << "Workload group memory reserve failed because "
                              << resource_ctx->task_controller()->debug_string() << " reserve size "
                              << PrettyPrinter::print_bytes(query_it->reserve_size_)
                              << " is too large, set hard limit to "
                              << PrettyPrinter::print_bytes(
                                         resource_ctx->memory_context()->adjusted_mem_limit())
                              << " and resume running.";
                    query_it = queries_list.erase(query_it);
                    continue;
                }

                // when running here, current query adjusted_mem_limit >= query memory consumption + reserve_size,
                // which means that the current query itself has not exceeded the adjusted memory limit.
                //
                // this means that there must be queries in the wg of the current query whose memory exceeds
                // adjusted_mem_limit, but these queries may not have entered the paused state,
                // so these queries may not modify the mem limit and continue to execute
                // when (adjusted_mem_limit < consumption + reserve_size_) is judged above.
                //
                // so call `update_queries_limit_` to force the update of the mem_limit of all queries
                // in the wg of the current query to the adjusted_mem_limit,
                // hoping that these queries that exceed limit will release memory.
                if (!has_changed_hard_limit) {
                    update_queries_limit_(wg, true);
                    has_changed_hard_limit = true;
                    LOG(INFO) << "Query: " << print_id(resource_ctx->task_controller()->task_id())
                              << " reserve memory("
                              << PrettyPrinter::print_bytes(query_it->reserve_size_)
                              << ") failed due to workload group memory exceed, "
                                 "should set the workload group work in memory insufficent mode, "
                                 "so that other query will reduce their memory."
                              << " Query mem limit: "
                              << PrettyPrinter::print_bytes(
                                         resource_ctx->memory_context()->mem_limit())
                              << " mem usage: "
                              << PrettyPrinter::print_bytes(
                                         resource_ctx->memory_context()->current_memory_bytes())
                              << ", wg: " << wg->debug_string();
                }
                if (wg->slot_memory_policy() == TWgSlotMemoryPolicy::NONE) {
                    // we not encourage not enable slot memory.
                    //
                    // If not enable slot memory policy, then should spill directly
                    // Maybe there are another query that use too much memory, if these queries
                    // exceed the memory limit, they will enter the paused state
                    // due to `QUERY_MEMORY_EXCEEDED` and will also try to spill.
                    //
                    // TODO should kill the query that exceed limit.
                    bool spill_res = handle_single_query_(
                            resource_ctx, query_it->reserve_size_, query_it->elapsed_time(),
                            resource_ctx->task_controller()->paused_reason());

                    if (!spill_res) {
                        ++query_it;
                        continue;
                    } else {
                        VLOG_DEBUG
                                << "Query: " << print_id(resource_ctx->task_controller()->task_id())
                                << " remove from paused list";
                        query_it = queries_list.erase(query_it);
                        // The query is cancelled, just break. And wait for the query to release the memory. Other query maybe not need spill.
                        if (resource_ctx->task_controller()->is_cancelled()) {
                            revoking_memory_from_other_query_ = true;
                            return;
                        }
                        continue;
                    }
                } else {
                    // Should not put the query back to task scheduler immediately, because when wg's memory not sufficient,
                    // and then set wg's flag, other query may not free memory very quickly.
                    // If the workload group's memusage is less than low watermark then dispatch the query to run.
                    if (query_it->elapsed_time() > config::spill_in_paused_queue_timeout_ms ||
                        !exceed_low_watermark) {
                        // set wg's memory to sufficient, then add it back to task scheduler to run.
                        LOG(INFO) << "Query: "
                                  << print_id(resource_ctx->task_controller()->task_id())
                                  << " has waited in paused query queue for "
                                  << query_it->elapsed_time() << " ms. Resume it.";
                        resource_ctx->task_controller()->set_memory_sufficient(true);
                        query_it = queries_list.erase(query_it);
                        continue;
                    } else {
                        ++query_it;
                        continue;
                    }
                }
            } else {
                if (handle_process_memory_exceeded_(wg, queries_list, query_it, resource_ctx,
                                                    has_recently_cancelled_query)) {
                    return;
                }
            }
        }

        // even if wg has no query in the paused state, the following code will still be executed
        // because `handle_paused_queries` adds a <wg, empty set> to `_paused_queries_list` at the beginning.
        if (queries_list.empty()) {
            it = _paused_queries_list.erase(it);
            continue;
        } else {
            // Finished deal with one workload group, and should deal with next one.
            ++it;
        }
    }
}

bool WorkloadGroupMgr::handle_process_memory_exceeded_(
        const WorkloadGroupPtr& wg, PausedQuerySet& queries_list, PausedQueryIterator& query_it,
        const std::shared_ptr<ResourceContext>& resource_ctx, bool has_recently_cancelled_query) {
    // PROCESS_MEMORY_EXCEEDED: a recently cancelled query anywhere may be releasing
    // process-level memory, so wait globally before spilling or revoking.
    if (has_recently_cancelled_query) {
        ++query_it;
        return false;
    }

    // The process memory pressure may have been relieved by cache reclamation or by other
    // queries that finished. Check it before routing the query below, otherwise a query in a
    // workload group that uses less than its min memory limit has to wait for the timeout.
    // Test the recorded reservation itself: this is the predicate the failed reservation used,
    // so the query is resumed exactly when its request fits now.
    if (!GlobalMemoryArbitrator::is_exceed_soft_mem_limit(query_it->reserve_size_)) {
        resume_process_paused_query_(wg, queries_list, query_it, resource_ctx);
        return false;
    }

    // If workload group's memory usage > min memory, then it means the workload group use too much memory
    // in memory contention state. Should just spill
    if (wg->total_mem_used() > wg->min_memory_limit()) {
        return release_query_memory_(queries_list, query_it, resource_ctx, true);
    }

    // Other workload groups many use a lot of memory, should revoke memory from other workload groups
    // by cancelling their queries. Only the memory actually revoked counts: a workload group that
    // exceeds its min memory but has nothing cancellable releases nothing (the next exceeding
    // workload group is tried instead), and waiting for it would resume this query without any
    // memory being freed.
    int64_t revoked_size = revoke_memory_from_other_groups_(query_it->reserve_size_);
    if (revoked_size > 0) {
        // Revoke memory from other workload groups will cancel some queries, wait them cancel finished
        // and then check it again.
        revoking_memory_from_other_query_ = true;
        return true;
    }

    // While the other workload groups were scanned, other queries or the cache may have released
    // enough memory for the recorded reservation (the walk stops as soon as it fits). Resume the
    // query instead of cancelling it below from the stale observation.
    if (!GlobalMemoryArbitrator::is_exceed_soft_mem_limit(query_it->reserve_size_)) {
        resume_process_paused_query_(wg, queries_list, query_it, resource_ctx);
        return false;
    }

    // TODO revoke from memtable

    // Fallback: if the process reaches the hard limit or we have waited too long and cannot
    // revoke from anywhere, let this query spill or cancel it to protect the process.
    if (GlobalMemoryArbitrator::is_exceed_hard_mem_limit() ||
        query_it->elapsed_time() > config::spill_in_paused_queue_timeout_ms) {
        // No other workload group can release memory, and process memory is still exceeded.
        return release_query_memory_(queries_list, query_it, resource_ctx, true);
    }
    ++query_it;
    return false;
}

void WorkloadGroupMgr::resume_process_paused_query_(
        const WorkloadGroupPtr& wg, PausedQuerySet& queries_list, PausedQueryIterator& query_it,
        const std::shared_ptr<ResourceContext>& resource_ctx) {
    LOG(INFO) << "Query: " << print_id(resource_ctx->task_controller()->task_id())
              << ", process limit not exceeded now, resume this query"
              << ", process memory info: "
              << GlobalMemoryArbitrator::process_memory_used_details_str()
              << ", wg info: " << wg->debug_string();
    resource_ctx->task_controller()->set_memory_sufficient(true);
    query_it = queries_list.erase(query_it);
}

bool WorkloadGroupMgr::release_query_memory_(PausedQuerySet& queries_list,
                                             PausedQueryIterator& query_it,
                                             const std::shared_ptr<ResourceContext>& resource_ctx,
                                             bool stop_after_release) {
    bool spill_res =
            handle_single_query_(resource_ctx, query_it->reserve_size_, query_it->elapsed_time(),
                                 resource_ctx->task_controller()->paused_reason());
    if (!spill_res) {
        ++query_it;
        return false;
    }

    VLOG_DEBUG << "Query: " << print_id(resource_ctx->task_controller()->task_id())
               << " remove from paused list";
    query_it = queries_list.erase(query_it);
    if (resource_ctx->task_controller()->is_cancelled()) {
        // The query is cancelled, just break. And wait for the query to release the memory.
        // Other query maybe not need spill.
        revoking_memory_from_other_query_ = true;
        return true;
    }
    return stop_after_release;
}

// Find the workload groups that could revoke lot of memory:
// 1. order the workload groups by (total used memory - min memory that should reserved for it),
//    starting with the one that exceeds most.
// 2. revoke 10% memory of the workload group that exceeded. For example, if the workload group exceed 10g,
//    then revoke 1g memory. A workload group may release nothing although it exceeds its min
//    memory (for example, every query is too small to be cancelled), then try the next one.
// 3. After revoke memory, go to the loop and wait for the query to be cancelled and check again.
// `reserve_size` is the reservation of the paused query this walk serves: the walk stops once it
// fits, nothing needs to be revoked for it any more.
// Returns the memory actually revoked, which is 0 when no query of any of these workload groups
// could be cancelled.
int64_t WorkloadGroupMgr::revoke_memory_from_other_groups_(int64_t reserve_size) {
    MonotonicStopWatch watch;
    watch.start();
    std::unique_ptr<RuntimeProfile> profile =
            std::make_unique<RuntimeProfile>("RevokeMemoryFromOtherGroups");

    // (exceeded memory, workload group), the most exceeded first.
    std::vector<std::pair<int64_t, WorkloadGroupPtr>> exceeded_wgs;
    {
        std::shared_lock<std::shared_mutex> r_lock(_group_mutex);
        for (auto& workload_group : _workload_groups) {
            int64_t min_memory_limit = workload_group.second->min_memory_limit();
            int64_t total_used_memory = workload_group.second->total_mem_used();
            if (total_used_memory <= min_memory_limit) {
                // min memory is reserved for this workload group, if it used less than min memory,
                // then not revoke memory from it.
                continue;
            }
            exceeded_wgs.emplace_back(total_used_memory - min_memory_limit, workload_group.second);
        }
    }
    std::sort(exceeded_wgs.begin(), exceeded_wgs.end(),
              [](const auto& lhs, const auto& rhs) { return lhs.first > rhs.first; });

    int64_t freed_mem = 0;
    size_t tried_wgs = 0;
    for (const auto& [snapshot_exceeded_memory, wg] : exceeded_wgs) {
        if (snapshot_exceeded_memory < 1 << 27) {
            // The remaining workload groups exceed even less.
            LOG(INFO) << "The workload group that exceed most memory among the untried ones is :"
                      << wg->memory_debug_string() << ", exceeded_memory: "
                      << PrettyPrinter::print(snapshot_exceeded_memory, TUnit::BYTES)
                      << " less than 128MB, no need to revoke memory";
            break;
        }
        // Scanning the earlier workload groups took time (a cancellation in flight is waited for
        // up to revoke_memory_max_tolerance_ms), during which other queries or the cache may have
        // released memory. The caller checked the reservation before the walk only: stop as soon
        // as it fits, so that no further query is cancelled for pressure that is gone.
        if (tried_wgs > 0 && !GlobalMemoryArbitrator::is_exceed_soft_mem_limit(reserve_size)) {
            LOG(INFO) << "Process memory pressure is relieved after trying " << tried_wgs
                      << " workload group(s), the reservation "
                      << PrettyPrinter::print_bytes(reserve_size)
                      << " fits now, stop revoking memory from other workload groups";
            break;
        }
        // The snapshot above was taken before the earlier workload groups were scanned, during
        // which this one may have released memory (its queries finished or were cancelled).
        // total_mem_used() is the usage cached by the last maintenance refresh, so refresh it and
        // decide from the current usage: the min memory stays reserved for a workload group that
        // no longer exceeds it, and the amount to revoke is what it exceeds by now.
        const int64_t exceeded_memory = wg->refresh_memory_usage() - wg->min_memory_limit();
        if (exceeded_memory < 1 << 27) {
            LOG(INFO) << "The workload group " << wg->memory_debug_string()
                      << " exceeded its min memory by "
                      << PrettyPrinter::print(snapshot_exceeded_memory, TUnit::BYTES)
                      << " when the walk started, now by "
                      << PrettyPrinter::print(exceeded_memory, TUnit::BYTES)
                      << " less than 128MB, skip it";
            continue;
        }
        auto need_free_mem = static_cast<int64_t>((double)exceeded_memory * 0.1);
        // Revoke 10% of memory from the workload group that exceed most memory
        freed_mem = wg->revoke_memory(need_free_mem, "exceed_memory", profile.get());
        ++tried_wgs;
        LOG(INFO) << fmt::format(
                "[MemoryGC] process memory not enough, revoke memory from workload_group: {}, "
                "need free memory {}, freed memory {}. cost(us): {}",
                wg->memory_debug_string(), PrettyPrinter::print_bytes(need_free_mem),
                PrettyPrinter::print_bytes(freed_mem), watch.elapsed_time() / 1000);
        if (freed_mem > 0) {
            break;
        }
        // Nothing could be cancelled in this workload group, try the next one that exceeds
        // its min memory.
    }
    if (tried_wgs > 0) {
        // Every tried workload group appended its own child to the profile, so print it once
        // after the walk instead of once per group: this runs under _paused_queries_lock on
        // every maintenance round while the pressure lasts.
        std::stringstream ss;
        profile->pretty_print(&ss);
        LOG(INFO) << fmt::format(
                "[MemoryGC] process memory not enough, tried to revoke memory from {} workload "
                "group(s), freed memory {}. cost(us): {}, details: {}",
                tried_wgs, PrettyPrinter::print_bytes(freed_mem), watch.elapsed_time() / 1000,
                ss.str());
    }
    return freed_mem;
}

// streamload, kafka routine load, group commit
// insert into select
// select

// If the query could release some memory, for example, spill disk, then the return value is true.
// If the query could not release memory, then cancel the query, the return value is true.
// If the query is not ready to do these tasks, it means just wait, then return value is false.
// Return value:
// true: the query is spilled or be cancelled. The manager should remove it from paused queries list.
// false: the query is not ready to do these tasks. The manager should continue to wait.
bool WorkloadGroupMgr::handle_single_query_(const std::shared_ptr<ResourceContext>& requestor,
                                            size_t size_to_reserve, int64_t time_in_queue,
                                            Status paused_reason) {
    size_t revocable_size = 0;
    size_t memory_usage = 0;
    bool has_running_task = false;
    const auto query_id = print_id(requestor->task_controller()->task_id());
    requestor->task_controller()->get_revocable_info(&revocable_size, &memory_usage,
                                                     &has_running_task);
    if (!paused_reason.is<ErrorCode::QUERY_MEMORY_EXCEEDED>() &&
        !paused_reason.is<ErrorCode::WORKLOAD_GROUP_MEMORY_EXCEEDED>()) {
        // PROCESS_MEMORY_EXCEEDED is resolved separately: the process hard limit and the
        // timeout must be enforced even when a running task prevents spilling, which the
        // early exits below skip.
        return resolve_process_memory_exceeded_query_(requestor, size_to_reserve, time_in_queue,
                                                      memory_usage, has_running_task);
    }
    if (has_running_task) {
        LOG(INFO) << "Query: " << query_id << " is paused, but still has running task, skip it.";
        return false;
    }

    const auto wg = requestor->workload_group();
    auto revocable_tasks = requestor->task_controller()->get_revocable_tasks();
    if (!revocable_tasks.empty()) {
        spill_query_(requestor);
        return true;
    }
    const auto limit = requestor->memory_context()->mem_limit();
    const auto reserved_size = requestor->memory_context()->reserved_consumption();
    if (paused_reason.is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) {
        // During waiting time, another operator in the query may finished and release
        // many memory and we could run.
        if ((memory_usage + size_to_reserve) < limit) {
            LOG(INFO) << "Query: " << query_id << ", usage("
                      << PrettyPrinter::print_bytes(memory_usage) << " + " << size_to_reserve
                      << ") less than limit(" << PrettyPrinter::print_bytes(limit)
                      << "), resume it.";
            requestor->task_controller()->set_memory_sufficient(true);
            return true;
        } else {
            // if cannot find any memory to release, then let the query continue to run as far as possible.
            // after `disable_reserve_memory`, the query will not enter the paused state again,
            // if the memory is really insufficient, Allocator will throw an exception
            // of query memory limit exceed and the query will be canceled,
            // or it will be canceled by memory gc when the process memory exceeds the limit.
            auto log_str = fmt::format(
                    "Query {} memory limit is exceeded, but could "
                    "not find memory that could release or spill to disk, disable reserve "
                    "memory and resume it. Query memory usage: "
                    "{}, limit: {}, reserved "
                    "size: {}, try to reserve: {}, wg info: {}. {}",
                    query_id, PrettyPrinter::print_bytes(memory_usage),
                    PrettyPrinter::print_bytes(limit), PrettyPrinter::print_bytes(reserved_size),
                    PrettyPrinter::print_bytes(size_to_reserve), wg->memory_debug_string(),
                    doris::ProcessProfile::instance()
                            ->memory_profile()
                            ->process_memory_detail_str());
            LOG_LONG_STRING(INFO, log_str);
            // Disable reserve memory will enable query level memory check, if the query
            // need a lot of memory than the memory limit, it will be killed.
            // Do not need set memlimit = ajusted_mem_limit because workload group refresher thread
            // will update automatically.
            requestor->task_controller()->disable_reserve_memory();
            requestor->task_controller()->set_memory_sufficient(true);
            return true;
        }
    }

    DCHECK(paused_reason.is<ErrorCode::WORKLOAD_GROUP_MEMORY_EXCEEDED>());
    {
        bool exceed_low_watermark = false;
        bool exceed_high_watermark = false;
        wg->check_mem_used(size_to_reserve, &exceed_low_watermark, &exceed_high_watermark);
        if (!exceed_high_watermark) {
            LOG(INFO) << "Query: " << query_id
                      << " paused caused by WORKLOAD_GROUP_MEMORY_EXCEEDED, now resume it.";
            requestor->task_controller()->set_memory_sufficient(true);
            return true;
        } else if (memory_usage <= limit) {
            LOG(INFO) << "Query: " << query_id
                      << " paused caused by WORKLOAD_GROUP_MEMORY_EXCEEDED, keep it paused. "
                      << "Reserve size: " << PrettyPrinter::print_bytes(size_to_reserve)
                      << ", wg info: " << wg->memory_debug_string();
            return false;
        } else {
            Status error_status = Status::MemoryLimitExceeded(
                    "Query {} memory limit is exceeded while handling workload group memory "
                    "pressure, and there is no cache now. And could not find task to spill, "
                    "try to cancel query. "
                    "Query memory usage: {}, limit: {}, reserved "
                    "size: {}, try to reserve: {}, wg info: {}."
                    " Maybe you should set the workload group's limit to a lower value. {}",
                    query_id, PrettyPrinter::print_bytes(memory_usage),
                    PrettyPrinter::print_bytes(limit), PrettyPrinter::print_bytes(reserved_size),
                    PrettyPrinter::print_bytes(size_to_reserve), wg->memory_debug_string(),
                    doris::ProcessProfile::instance()
                            ->memory_profile()
                            ->process_memory_detail_str());
            LOG_LONG_STRING(INFO, error_status.to_string());
            requestor->task_controller()->cancel(error_status);
            return true;
        }
    }
}

void WorkloadGroupMgr::spill_query_(const std::shared_ptr<ResourceContext>& requestor) {
    SCOPED_ATTACH_TASK(requestor);
    auto status = requestor->task_controller()->revoke_memory();
    if (!status.ok()) {
        requestor->task_controller()->cancel(status);
    }
}

bool WorkloadGroupMgr::resolve_process_memory_exceeded_query_(
        const std::shared_ptr<ResourceContext>& requestor, size_t size_to_reserve,
        int64_t time_in_queue, size_t memory_usage, bool has_running_task) {
    const auto query_id = print_id(requestor->task_controller()->task_id());
    const auto wg = requestor->workload_group();

    // Spilling needs every task of the query to be idle, so the revocable tasks are only
    // collected while none is running. A running task does not postpone the cancellation
    // below: cancelling is safe while the task runs.
    std::vector<PipelineTask*> revocable_tasks;
    if (!has_running_task) {
        revocable_tasks = requestor->task_controller()->get_revocable_tasks();
    }

    // The caller observed the pressure before it inspected the pipeline tasks and tried to
    // revoke memory from other workload groups, during which other queries or the cache may have
    // released memory. Re-check the recorded reservation after the last inspection and right
    // before acting, so that the query is never spilled or cancelled from a stale observation.
    if (!GlobalMemoryArbitrator::is_exceed_soft_mem_limit(size_to_reserve)) {
        LOG(INFO) << "Query: " << query_id << ", process limit not exceeded now, resume this query"
                  << ", process memory info: "
                  << GlobalMemoryArbitrator::process_memory_used_details_str()
                  << ", wg info: " << wg->debug_string();
        requestor->task_controller()->set_memory_sufficient(true);
        return true;
    }

    if (!revocable_tasks.empty()) {
        // The query is resumed by the spill callback and reserves memory again. If that
        // still fails, it comes back here without revocable memory.
        spill_query_(requestor);
        return true;
    }

    const bool exceed_hard_mem_limit = GlobalMemoryArbitrator::is_exceed_hard_mem_limit();
    if (!exceed_hard_mem_limit && time_in_queue < config::spill_in_paused_queue_timeout_ms) {
        // The query has no revocable memory (or a running task prevents spilling), cancelling
        // it will not release much memory. Keep it paused so that it can be resumed once other
        // queries release memory, and cancel it only after it has waited for
        // `spill_in_paused_queue_timeout_ms`. Stop waiting once the process reaches the hard
        // memory limit, so that the protection does not depend on memory gc, which may be
        // disabled.
        LOG_EVERY_T(INFO, 1) << "Query: " << query_id
                             << " process memory is exceeded, and could not find task to "
                                "spill, keep it paused. Waited "
                             << time_in_queue
                             << " ms, timeout: " << config::spill_in_paused_queue_timeout_ms
                             << " ms, has running task: " << has_running_task
                             << ", process memory info: "
                             << GlobalMemoryArbitrator::process_memory_used_details_str()
                             << ", wg info: " << wg->debug_string();
        return false;
    }

    // Waited long enough or the process reached the hard memory limit, and still could not
    // find any memory to release, cancel the query to protect the process.
    Status error_status = Status::MemoryLimitExceeded(
            "Query {} process memory is exceeded"
            ", and there is no cache now. And could not find task to spill after "
            "waiting {} ms in paused queue (timeout: {} ms, exceed hard limit: {}, has running "
            "task: {}), try to cancel query. "
            "Query memory usage: {}, limit: {}, reserved "
            "size: {}, try to reserve: {}, wg info: {}."
            " Maybe you should set the workload group's limit to a lower value. {}",
            query_id, time_in_queue, config::spill_in_paused_queue_timeout_ms,
            exceed_hard_mem_limit, has_running_task, PrettyPrinter::print_bytes(memory_usage),
            PrettyPrinter::print_bytes(requestor->memory_context()->mem_limit()),
            PrettyPrinter::print_bytes(requestor->memory_context()->reserved_consumption()),
            PrettyPrinter::print_bytes(size_to_reserve), wg->memory_debug_string(),
            doris::ProcessProfile::instance()->memory_profile()->process_memory_detail_str());
    LOG_LONG_STRING(INFO, error_status.to_string());
    requestor->task_controller()->cancel(error_status);
    return true;
}

void WorkloadGroupMgr::update_queries_limit_(WorkloadGroupPtr wg, bool enable_hard_limit) {
    auto wg_mem_limit = wg->memory_limit();
    auto all_resource_ctxs = wg->resource_ctxs();
    bool exceed_low_watermark = false;
    bool exceed_high_watermark = false;
    wg->check_mem_used(&exceed_low_watermark, &exceed_high_watermark);
    int64_t wg_high_water_mark_limit =
            (int64_t)(static_cast<double>(wg_mem_limit) * wg->memory_high_watermark() * 1.0 / 100);
    int64_t wg_high_water_mark_except_load = wg_high_water_mark_limit;
    std::string debug_msg;
    if (exceed_high_watermark || exceed_low_watermark) {
        debug_msg = fmt::format(
                "\nWorkload Group {}: mem limit: {}, mem used: {}, "
                "high water mark mem limit: {}, used ratio: {}",
                wg->name(), PrettyPrinter::print(wg->memory_limit(), TUnit::BYTES),
                PrettyPrinter::print(wg->total_mem_used(), TUnit::BYTES),
                PrettyPrinter::print(wg_high_water_mark_limit, TUnit::BYTES),
                (double)(wg->total_mem_used()) / static_cast<double>(wg_mem_limit));
    }

    int32_t total_used_slot_count = 0;
    int32_t total_slot_count = wg->total_query_slot_count();
    // calculate total used slot count
    for (const auto& resource_ctx_pair : all_resource_ctxs) {
        auto resource_ctx = resource_ctx_pair.second.lock();
        if (!resource_ctx) {
            continue;
        }
        // Streamload kafka load group commit, not modify slot
        if (!resource_ctx->task_controller()->is_pure_load_task()) {
            total_used_slot_count += resource_ctx->task_controller()->get_slot_count();
        }
    }
    // calculate per query weighted memory limit
    debug_msg += "\nQuery Memory Summary: \n";
    for (const auto& resource_ctx_pair : all_resource_ctxs) {
        auto resource_ctx = resource_ctx_pair.second.lock();
        if (!resource_ctx) {
            continue;
        }
        if (exceed_low_watermark) {
            resource_ctx->task_controller()->set_low_memory_mode(true);
        }
        int64_t query_weighted_mem_limit = 0;
        int64_t expected_query_weighted_mem_limit = 0;
        if (wg->slot_memory_policy() == TWgSlotMemoryPolicy::NONE) {
            query_weighted_mem_limit = resource_ctx->memory_context()->user_set_mem_limit();
            // If the policy is NONE, we use the query's memory limit. but the query's memory limit
            // should not be greater than the workload group's memory limit.
            if (query_weighted_mem_limit > wg_mem_limit) {
                query_weighted_mem_limit = wg_mem_limit;
            }
            expected_query_weighted_mem_limit = query_weighted_mem_limit;
        } else if (wg->slot_memory_policy() == TWgSlotMemoryPolicy::FIXED) {
            // TODO, `Policy::FIXED` expects `all_query_used_slot_count < wg_total_slot_count`,
            // which is controlled when query is submitted
            // DCEHCK(total_used_slot_count <= total_slot_count);
            if (total_slot_count < 1) {
                LOG(WARNING)
                        << "Query " << print_id(resource_ctx->task_controller()->task_id())
                        << " enabled hard limit, but the slot count < 1, could not take affect";
                continue;
            } else {
                // If the query enable hard limit, then not use weighted info any more, just use the settings limit.
                query_weighted_mem_limit =
                        (int64_t)((static_cast<double>(wg_high_water_mark_except_load) *
                                   resource_ctx->task_controller()->get_slot_count() * 1.0) /
                                  total_slot_count);
                expected_query_weighted_mem_limit = query_weighted_mem_limit;
            }
        } else if (wg->slot_memory_policy() == TWgSlotMemoryPolicy::DYNAMIC) {
            // If low water mark is not reached, then use process memory limit as query memory limit.
            // It means it will not take effect.
            // If there are some query in paused list, then limit should take effect.
            // numerator `+ total_used_slot_count` ensures that the result is greater than 1.
            expected_query_weighted_mem_limit =
                    total_used_slot_count > 0
                            ? (int64_t)(static_cast<double>(wg_high_water_mark_except_load +
                                                            total_used_slot_count) *
                                        resource_ctx->task_controller()->get_slot_count() * 1.0 /
                                        total_used_slot_count)
                            : wg_high_water_mark_except_load;
            if (!exceed_low_watermark && !enable_hard_limit) {
                query_weighted_mem_limit = wg_high_water_mark_except_load;
            } else {
                query_weighted_mem_limit = expected_query_weighted_mem_limit;
            }
        }
        debug_msg += resource_ctx->task_controller()->debug_string() + "\n";
        // If the query is a pure load task, then should not modify its limit. Or it will reserve
        // memory failed and we did not hanle it.
        if (!resource_ctx->task_controller()->is_pure_load_task()) {
            // The effective limit should be min(user_set_mem_limit, query_weighted_mem_limit).
            // This ensures limits are both lowered under memory pressure and restored when
            // pressure eases (e.g., when concurrent queries finish or WG memory drops below
            // low watermark).
            int64_t effective_limit = std::min(resource_ctx->memory_context()->user_set_mem_limit(),
                                               query_weighted_mem_limit);
            resource_ctx->memory_context()->set_mem_limit(effective_limit);
            resource_ctx->memory_context()->set_adjusted_mem_limit(
                    expected_query_weighted_mem_limit);
        }
    }
    LOG_EVERY_T(INFO, 60) << debug_msg;
}

void WorkloadGroupMgr::stop() {
    std::shared_lock<std::shared_mutex> r_lock(_group_mutex);
    for (auto iter = _workload_groups.begin(); iter != _workload_groups.end(); iter++) {
        iter->second->try_stop_schedulers();
    }
}

void WorkloadGroupMgr::destroy_schedulers() {
    std::shared_lock<std::shared_mutex> r_lock(_group_mutex);
    for (auto iter = _workload_groups.begin(); iter != _workload_groups.end(); iter++) {
        iter->second->destroy_schedulers();
    }
}

Status WorkloadGroupMgr::create_internal_wg() {
    TWorkloadGroupInfo twg_info;
    twg_info.__set_id(INTERNAL_NORMAL_WG_ID);
    twg_info.__set_name(INTERNAL_NORMAL_WG_NAME);
    twg_info.__set_max_memory_percent(100); // The normal wg will occupy all memory by default.
    twg_info.__set_min_memory_percent(0);   // The normal wg will occupy all memory by default.
    twg_info.__set_max_cpu_percent(100);
    twg_info.__set_min_cpu_percent(0);
    twg_info.__set_version(0);

    WorkloadGroupInfo wg_info = WorkloadGroupInfo::parse_topic_info(twg_info);
    auto normal_wg = std::make_shared<WorkloadGroup>(wg_info);

    auto status = normal_wg->upsert_task_scheduler(&wg_info);
    if (!status.ok()) {
        // A later pool may have started and registered an adaptive callback even
        // when an earlier scheduler failed. This WG is not owned by the manager
        // yet, so drain its callbacks before the local shared_ptr releases it.
        normal_wg->try_stop_schedulers();
        return status;
    }

    {
        std::lock_guard<std::shared_mutex> w_lock(_group_mutex);
        _workload_groups[normal_wg->id()] = normal_wg;
    }

    return Status::OK();
}

#include "common/compile_check_end.h"

} // namespace doris
