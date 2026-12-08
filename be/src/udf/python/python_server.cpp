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

#include "udf/python/python_server.h"

#include <arrow/type_fwd.h>
#include <butil/fd_utility.h>
#include <dirent.h>
#include <fmt/core.h>
#include <sys/poll.h>
#include <unistd.h>
#ifdef __APPLE__
#include <libproc.h>
#endif

#include <algorithm>
#include <boost/asio.hpp>
#include <boost/process.hpp>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fstream>
#include <iterator>
#include <thread>
#include <utility>

#include "common/config.h"
#include "common/status.h"
#include "cpp/sync_point.h"
#include "runtime/thread_context.h"
#include "runtime/user_function_cache.h"
#include "udf/python/python_udaf_client.h"
#include "udf/python/python_udf_client.h"
#include "udf/python/python_udtf_client.h"
#include "util/cpu_info.h"
#include "util/defer_op.h"

namespace doris {

PythonFunctionRuntime::PythonFunctionRuntime(
        const PythonUDFMeta& meta, PythonVersion version,
        std::shared_ptr<UserFunctionCacheEntry> package_cache_entry, PythonServerManager* manager)
        : version(std::move(version)),
          _function_id(meta.id),
          _pool_size(std::min(meta.pool_size, std::max(1, CpuInfo::num_cores()))),
          _auto_suspend(meta.auto_suspend),
          package_cache_entry(std::move(package_cache_entry)),
          _manager(manager) {}

bool PythonFunctionRuntime::is_uninitialized() {
    std::scoped_lock lock(mutex);
    return state == PoolState::UNINITIALIZED;
}

bool PythonFunctionRuntime::is_idle() {
    std::scoped_lock lock(mutex);
    return active_clients == 0 &&
           (state == PoolState::INITIALIZING || state == PoolState::INITIALIZED);
}

bool PythonFunctionRuntime::_has_alive_process_locked() const {
    return std::ranges::any_of(
            processes, [](const ProcessPtr& process) { return process && process->is_alive(); });
}

size_t PythonFunctionRuntime::_detach_processes_locked(
        std::vector<ProcessPtr>* detached_processes) {
    const size_t released = processes.size();
    for (auto& process : processes) {
        if (process) {
            detached_processes->emplace_back(std::move(process));
        }
    }
    processes.clear();
    return released;
}

Status PythonFunctionRuntime::acquire_client() {
    bool became_active = false;
    {
        std::scoped_lock lock(mutex);
        // A GROUP BY can request another client after DROP retired this runtime.
        if (state == PoolState::STOPPED) {
            return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python UDF function {} is being deleted", _function_id);
        }
        became_active = (++active_clients == 1);
    }
    if (became_active && _manager != nullptr) {
        _manager->_on_pool_active(_function_id);
    }
    return Status::OK();
}

void PythonFunctionRuntime::release_client() {
    std::vector<ProcessPtr> processes_to_shutdown;
    size_t freed = 0;
    bool became_idle = false;
    {
        std::scoped_lock lock(mutex);
        DCHECK_GT(active_clients, 0);
        // 1. Decrement client count; the last client either cleans up a stopped pool or marks idle.
        if (--active_clients == 0) {
            idle_since = std::chrono::steady_clock::now();
            if (state == PoolState::STOPPED) {
                freed = _detach_processes_locked(&processes_to_shutdown);
            } else if (state == PoolState::INITIALIZING || state == PoolState::INITIALIZED) {
                became_idle = true;
            }
        }
    }
    // 2. Shut down detached processes outside runtime->mutex.
    for (const auto& process : processes_to_shutdown) {
        process->shutdown();
    }
    if (_manager == nullptr) {
        return;
    }
    // 3. Return freed global slots or move the pool into the idle LRU queue.
    if (freed > 0) {
        _manager->_release_process_slots(freed);
    } else if (became_idle) {
        _manager->_on_pool_idle(this);
    }
}

std::vector<pid_t> PythonFunctionRuntime::snapshot_alive_pids() {
    std::scoped_lock lock(mutex);
    std::vector<pid_t> pids;
    pids.reserve(processes.size());
    for (const auto& process : processes) {
        if (process && process->is_alive()) {
            pids.push_back(process->get_child_pid());
        }
    }
    return pids;
}

Result<std::shared_ptr<PythonFunctionRuntime>> PythonServerManager::get_runtime(
        const PythonUDFMeta& meta, const PythonVersion& version,
        std::shared_ptr<UserFunctionCacheEntry> package_cache_entry) {
#ifdef BE_TEST
    TEST_SYNC_POINT_CALLBACK("PythonServerManager::get_runtime:before_register");
#endif
    std::scoped_lock lock(_pools_mutex);
    // Reject acquisition once manager shutdown has started.
    if (_shutdown_flag.load(std::memory_order_acquire)) {
        return ResultError(Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python server manager is shutting down"));
    }
    if (meta.pool_size <= 0) {
        return ResultError(
                Status::InvalidArgument("Python UDF pool_size must be a positive integer"));
    }
    if (meta.auto_suspend < -1) {
        return ResultError(Status::InvalidArgument(
                "Python UDF auto_suspend must be -1 or a non-negative integer"));
    }
    // Check deletion before inserting so DROP racing with get_runtime never leaves a dead pool.
    if (package_cache_entry && UserFunctionCache::is_pending_deletion(*package_cache_entry)) {
        return ResultError(Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python UDF function {} is being deleted", meta.id));
    }
    auto& pool = _process_pools[meta.id];
    if (!pool) {
        pool = std::make_shared<PythonFunctionRuntime>(meta, version,
                                                       std::move(package_cache_entry), this);
        _start_health_check_thread();
    }
    return pool;
}

std::vector<std::shared_ptr<PythonFunctionRuntime>> PythonServerManager::_snapshot_process_pools(
        bool include_dropped) {
    std::scoped_lock lock(_pools_mutex);
    std::vector<std::shared_ptr<PythonFunctionRuntime>> snapshot;
    snapshot.reserve(_process_pools.size() + (include_dropped ? _dropped_pools.size() : 0));
    for (const auto& [function_id, pool] : _process_pools) {
        snapshot.emplace_back(pool);
    }
    if (include_dropped) {
        std::erase_if(_dropped_pools, [&snapshot](const auto& weak_pool) {
            if (auto pool = weak_pool.lock()) {
                snapshot.emplace_back(std::move(pool));
                return false;
            }
            return true;
        });
    }
    return snapshot;
}

bool PythonFunctionRuntime::_select_alive_process_from_pool(ProcessPtr* process, bool* is_idle) {
    const auto& pool = processes;
    auto alive_iter = std::ranges::min_element(pool, [](const ProcessPtr& a, const ProcessPtr& b) {
        const bool a_alive = a && a->is_alive();
        const bool b_alive = b && b->is_alive();
        if (a_alive != b_alive) {
            return a_alive > b_alive;
        }
        return a.use_count() < b.use_count();
    });
    if (alive_iter == pool.end() || !*alive_iter || !(*alive_iter)->is_alive()) {
        return false;
    }
    if (is_idle != nullptr) {
        *is_idle = (alive_iter->use_count() == 1);
    }
    *process = *alive_iter;
    return true;
}

void PythonServerManager::_add_idle_locked(int64_t function_id, int64_t auto_suspend) {
    _remove_idle_locked(function_id);
    auto& target_list = (auto_suspend < 0) ? _resident_idle_list : _normal_idle_list;
    target_list.push_back(function_id);
    _idle_map.emplace(function_id, IdleNode {&target_list, std::prev(target_list.end())});
}

void PythonServerManager::_remove_idle_locked(int64_t function_id) {
    auto it = _idle_map.find(function_id);
    if (it == _idle_map.end()) {
        return;
    }
    it->second.list->erase(it->second.iter);
    _idle_map.erase(it);
}

std::vector<int64_t> PythonServerManager::_get_idle_functions_to_evict_locked(
        int64_t exclude_function_id) const {
    std::vector<int64_t> result;
    result.reserve(_normal_idle_list.size() + _resident_idle_list.size());
    for (int64_t id : _normal_idle_list) {
        if (id != exclude_function_id) {
            result.push_back(id);
        }
    }
    for (int64_t id : _resident_idle_list) {
        if (id != exclude_function_id) {
            result.push_back(id);
        }
    }
    return result;
}

void PythonServerManager::_on_pool_active(int64_t function_id) {
    std::scoped_lock lock(_pools_mutex);
    _remove_idle_locked(function_id);
}

void PythonServerManager::_on_pool_idle(PythonFunctionRuntime* runtime) {
    std::scoped_lock lock(_pools_mutex);
    if (_shutdown_flag.load(std::memory_order_acquire) ||
        !_process_pools.contains(runtime->function_id()) || !runtime->is_idle()) {
        return;
    }
    _add_idle_locked(runtime->function_id(), runtime->auto_suspend());
}

void PythonServerManager::_on_pool_init_failed(int64_t function_id, size_t released) {
    std::scoped_lock lock(_pools_mutex);
    _remove_idle_locked(function_id);
    if (released > 0) {
        DCHECK_GE(_used_processes, released);
        _used_processes -= released;
    }
}

void PythonServerManager::_release_process_slots(size_t count) {
    if (count == 0) {
        return;
    }
    std::scoped_lock lock(_pools_mutex);
    DCHECK_GE(_used_processes, count);
    _used_processes -= count;
}

template <typename ClientType>
Status PythonServerManager::get_client(
        const PythonUDFMeta& func_meta, const PythonVersion& version,
        std::shared_ptr<ClientType>* client, const std::shared_ptr<arrow::Schema>& data_schema,
        std::shared_ptr<UserFunctionCacheEntry> package_cache_entry) {
    auto runtime = DORIS_TRY(get_runtime(func_meta, version, std::move(package_cache_entry)));
    return get_client(runtime, func_meta, client, data_schema);
}

template <typename ClientType>
Status PythonServerManager::get_client(const std::shared_ptr<PythonFunctionRuntime>& runtime,
                                       const PythonUDFMeta& func_meta,
                                       std::shared_ptr<ClientType>* client,
                                       const std::shared_ptr<arrow::Schema>& data_schema) {
    if (!runtime) {
        return Status::InternalError("Python function runtime is null");
    }
    RETURN_IF_ERROR(runtime->acquire_client());
    bool acquired = false;
    Defer release_on_failure([&]() {
        if (!acquired) {
            runtime->release_client();
        }
    });

    ProcessPtr process;
    RETURN_IF_ERROR(runtime->acquire_process(&process));

    if constexpr (std::is_same_v<ClientType, PythonUDAFClient>) {
        RETURN_IF_ERROR(ClientType::create(func_meta, std::move(process), data_schema, client));
    } else {
        RETURN_IF_ERROR(ClientType::create(func_meta, std::move(process), client));
    }

    (*client)->attach_runtime(runtime);
    acquired = true;
    return Status::OK();
}

std::optional<size_t> PythonServerManager::_get_max_process_num() {
    const int32_t limit = config::max_python_process_num;
    if (limit < 0) {
        return std::nullopt;
    }
    if (limit == 0) {
        return static_cast<size_t>(std::max(1, CpuInfo::num_cores()));
    }
    return static_cast<size_t>(limit);
}

Status PythonServerManager::_reserve_one_slot(PythonFunctionRuntime* runtime, bool cold_start,
                                              uint64_t* generation, bool* reserved) {
    *reserved = false;
    std::vector<ProcessPtr> evicted_processes;
    size_t evicted_slots = 0;
    std::optional<size_t> limit;
    bool has_capacity = false;

    {
        std::scoped_lock map_lock(_pools_mutex);
        if (_shutdown_flag.load(std::memory_order_acquire)) {
            return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python server manager is shutting down");
        }
        if (cold_start && !runtime->is_uninitialized()) {
            return Status::OK();
        }

        // 1. Check BE-wide cap; if full, evict idle pools (normal LRU before resident LRU) to free >= 1 slot.
        limit = _get_max_process_num();
        if (limit && _used_processes + 1 > *limit) {
            for (int64_t idle_id : _get_idle_functions_to_evict_locked(runtime->function_id())) {
                if (evicted_slots >= 1) {
                    break;
                }
                auto iter = _process_pools.find(idle_id);
                if (iter == _process_pools.end() || !iter->second) {
                    continue;
                }
                const size_t detached = iter->second->reclaim_if_idle(&evicted_processes);
                if (detached > 0) {
                    _remove_idle_locked(idle_id);
                    evicted_slots += detached;
                    LOG(INFO) << "Evicted idle Python process pool for function " << idle_id
                              << " (limit=" << *limit << ")";
                }
            }
        }

        // 2. Transfer evicted capacity directly to this cold-start or expand request if allowed.
        DCHECK_GE(_used_processes, evicted_slots);
        const size_t effective_used = _used_processes - evicted_slots;
        has_capacity = (!limit || effective_used < *limit);
        if (has_capacity && (cold_start ? runtime->try_reserve_init_slot(1, generation)
                                        : runtime->try_reserve_expand_slot(generation))) {
            *reserved = true;
            _used_processes = effective_used + 1;
            if (cold_start && runtime->is_idle()) {
                _add_idle_locked(runtime->function_id(), runtime->auto_suspend());
            }
        }
    }

    // 3. Shut down evicted processes outside locks before returning so old processes exit before new fork.
    for (const auto& process : evicted_processes) {
        if (process) {
            process->shutdown();
        }
    }
    if (!*reserved && evicted_slots > 0) {
        _release_process_slots(evicted_slots);
    }
    if (!has_capacity && limit) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python process limit ({}) reached; all active Python UDF pools are busy", *limit);
    }
    return Status::OK();
}

Status PythonServerManager::_start_pool_with_limit(PythonFunctionRuntime* runtime,
                                                   std::chrono::milliseconds init_timeout) {
    uint64_t generation = 0;
    bool reserved = false;
    RETURN_IF_ERROR(_reserve_one_slot(runtime, /*cold_start=*/true, &generation, &reserved));
    if (reserved) {
        runtime->launch_init_workers(generation, init_timeout, 1);
    }
    return Status::OK();
}

bool PythonFunctionRuntime::try_reserve_init_slot(size_t target_pool_size, uint64_t* generation) {
    std::scoped_lock lock(mutex);
    if (state != PoolState::UNINITIALIZED) {
        return false;
    }
    *generation = ++pool_generation;
    state = PoolState::INITIALIZING;
    processes.assign(target_pool_size, nullptr);
    return true;
}

bool PythonFunctionRuntime::try_reserve_expand_slot(uint64_t* generation) {
    std::scoped_lock lock(mutex);
    if ((state != PoolState::INITIALIZING && state != PoolState::INITIALIZED) ||
        processes.size() + _pending_expands >= static_cast<size_t>(_pool_size)) {
        return false;
    }
    const bool has_idle = std::ranges::any_of(processes, [](const ProcessPtr& process) {
        return process && process->is_alive() && process.use_count() == 1;
    });
    if (has_idle) {
        return false;
    }
    ++_pending_expands;
    *generation = pool_generation;
    return true;
}

Status PythonFunctionRuntime::_expand_process(ProcessPtr* process) {
    // 1. Reserve 1 global slot (and _pending_expands); if capped or busy-free, fall back to sharing.
    bool reserved = false;
    uint64_t generation = 0;
    if (_manager == nullptr) {
        return Status::OK();
    }
    static_cast<void>(
            _manager->_reserve_one_slot(this, /*cold_start=*/false, &generation, &reserved));
    if (!reserved) {
        return Status::OK();
    }

    // 2. Spawn 1 new worker outside locks.
    ProcessPtr new_process;
    Status status = PythonUDFProcess::create(version, &new_process);
    bool stopped = false;
    {
        std::scoped_lock lock(mutex);
        DCHECK_GT(_pending_expands, 0);
        --_pending_expands;
        // 3. Publish into processes if create succeeded and the runtime generation is still active.
        if (status.ok() && pool_generation == generation &&
            (state == PoolState::INITIALIZING || state == PoolState::INITIALIZED) &&
            processes.size() < static_cast<size_t>(_pool_size)) {
            new_process->set_package_cache_entry(package_cache_entry);
            processes.push_back(new_process);
            *process = std::move(new_process);
            cv.notify_all();
            return Status::OK();
        }
        stopped = (state == PoolState::STOPPED);
    }

    // 4. Otherwise shut down the unused worker, release the reserved slot, and report STOPPED or fallback.
    if (!status.ok()) {
        LOG(WARNING) << "Failed to expand Python process pool for function " << _function_id
                     << ", runtime=" << version.to_string() << ": " << status.to_string();
    }
    if (new_process) {
        new_process->shutdown();
    }
    _manager->_release_process_slots(1);
    if (stopped) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python process pool has stopped for version {}", version.to_string());
    }
    return Status::OK();
}

void PythonFunctionRuntime::launch_init_workers(uint64_t generation,
                                                std::chrono::milliseconds init_timeout,
                                                size_t target_pool_size) {
    auto init_finished_count = std::make_shared<std::atomic<int>>(0);
    {
        std::scoped_lock lock(mutex);
        if (state != PoolState::INITIALIZING || pool_generation != generation) {
            return;
        }
#ifdef BE_TEST
        TEST_SYNC_POINT_CALLBACK(
                "PythonFunctionRuntime::_ensure_pool_initialized:generation_started", &version,
                init_finished_count.get());
#endif
    }

    LOG(INFO) << "Initializing Python process pool for function " << _function_id << " with "
              << target_pool_size << " processes, runtime=" << version.to_string();

    auto self = shared_from_this();
    std::thread([self, init_finished_count, init_timeout, generation, target_pool_size]() {
        SCOPED_INIT_THREAD_CONTEXT();
        size_t released = 0;
        {
            std::unique_lock<std::mutex> lock(self->mutex);
            self->cv.wait_for(lock, init_timeout,
                              [&self, init_finished_count, generation, target_pool_size]() {
                                  return self->state != PoolState::INITIALIZING ||
                                         self->pool_generation != generation ||
                                         init_finished_count->load(std::memory_order_acquire) >=
                                                 static_cast<int>(target_pool_size);
                              });
            if (self->state == PoolState::INITIALIZING && self->pool_generation == generation) {
                if (self->_has_alive_process_locked()) {
                    self->state = PoolState::INITIALIZED;
                } else {
                    released = self->processes.size();
                    self->state = PoolState::UNINITIALIZED;
                    ++self->pool_generation;
                    self->processes.clear();
                }
            }
        }
        self->cv.notify_all();
        if (released > 0 && self->_manager != nullptr) {
            self->_manager->_on_pool_init_failed(self->_function_id, released);
        }
    }).detach();

    for (size_t i = 0; i < target_pool_size; ++i) {
        std::thread([self, i, init_finished_count, generation, target_pool_size]() {
            SCOPED_INIT_THREAD_CONTEXT();
            ProcessPtr process;
            Status status = PythonUDFProcess::create(self->version, &process);
            if (status.ok()) {
                self->_publish_process(std::move(process), i, generation);
            } else [[unlikely]] {
                LOG(WARNING) << "Failed to create Python process " << (i + 1) << "/"
                             << target_pool_size << " for version " << self->version.to_string()
                             << ": " << status.to_string();
            }
            {
                std::scoped_lock lock(self->mutex);
                init_finished_count->fetch_add(1, std::memory_order_acq_rel);
            }
            self->cv.notify_all();
#ifdef BE_TEST
            TEST_SYNC_POINT_CALLBACK(
                    "PythonFunctionRuntime::_ensure_pool_initialized:init_worker_finished",
                    &self->version, init_finished_count.get());
#endif
        }).detach();
    }
}

bool PythonFunctionRuntime::_publish_process(ProcessPtr process, size_t index,
                                             uint64_t generation) {
    {
        std::scoped_lock lock(mutex);
        // DROP and idle suspension invalidate workers; rejected processes are released after unlock.
        if (pool_generation != generation ||
            (state != PoolState::INITIALIZING && state != PoolState::INITIALIZED)) {
            return false;
        }
        DCHECK_LT(index, processes.size());
        // Initialization and repair can finish for the same slot in either order.
        if (processes[index] && processes[index]->is_alive()) {
            return false;
        }
        process->set_package_cache_entry(package_cache_entry);
        processes[index] = std::move(process);
    }
    cv.notify_all();
    return true;
}

void PythonFunctionRuntime::_start_pool_repair() {
    // Called with the pool lock held so concurrent requests cannot schedule the same repair.
    repairing = true;
    const auto generation = pool_generation;
    // Repair is done in the background because fork can be slow. The current request still
    // waits briefly below so a transient all-dead pool can recover without failing.
    std::thread([self = shared_from_this(), generation]() {
        SCOPED_INIT_THREAD_CONTEXT();
        int recreated = self->_repair_process_pool(generation);
        if (recreated > 0) {
            LOG(INFO) << "Repaired Python process pool for version " << self->version.to_string()
                      << ": recreated=" << recreated;
        }
    }).detach();
}

Status PythonFunctionRuntime::acquire_process(ProcessPtr* process) {
    auto process_pool_init_timeout = PROCESS_POOL_INIT_TIMEOUT;
#ifdef BE_TEST
    TEST_SYNC_POINT_CALLBACK(
            "PythonFunctionRuntime::_ensure_pool_initialized:process_pool_init_timeout",
            &process_pool_init_timeout);
#endif

    std::unique_lock<std::mutex> lock(mutex);
    if (state == PoolState::STOPPED) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python process pool has stopped for version {}", version.to_string());
    }
    // 1. Fast path: pick the least-loaded alive worker; expand by 1 only if all are busy below pool_size.
    bool is_idle = false;
    if (_select_alive_process_from_pool(process, &is_idle)) [[likely]] {
        if (is_idle || processes.size() + _pending_expands >= static_cast<size_t>(_pool_size) ||
            _manager == nullptr) [[likely]] {
            return Status::OK();
        }
        process->reset();
        lock.unlock();
        RETURN_IF_ERROR(_expand_process(process));
        if (*process) {
            return Status::OK();
        }
        lock.lock();
        if (state == PoolState::STOPPED) {
            return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python process pool has stopped for version {}", version.to_string());
        }
        if (_select_alive_process_from_pool(process)) {
            return Status::OK();
        }
    }

    // 2. Cold start: unlock to reserve 1 global slot and spawn the first async init worker.
    if (state == PoolState::UNINITIALIZED) {
        if (_manager == nullptr) {
            return Status::InternalError("Python server manager is null");
        }
        lock.unlock();
        RETURN_IF_ERROR(_manager->_start_pool_with_limit(this, process_pool_init_timeout));
        lock.lock();
        if (state == PoolState::STOPPED) {
            return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python process pool has stopped for version {}", version.to_string());
        }
        if (_select_alive_process_from_pool(process)) {
            return Status::OK();
        }
    }

    // 3. Wait for an in-flight cold start to publish its first alive worker.
    if (state == PoolState::INITIALIZING) {
        // Requests can proceed as soon as the first process is published.
        cv.wait_for(lock, process_pool_init_timeout, [this]() {
            return _has_alive_process_locked() || state != PoolState::INITIALIZING;
        });
        if (state == PoolState::STOPPED) {
            return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python process pool has stopped for version {}", version.to_string());
        }
        if (_select_alive_process_from_pool(process)) {
            return Status::OK();
        }
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Failed to initialize Python process pool for version {}: no process became "
                "available within {} ms",
                version.to_string(), process_pool_init_timeout.count());
    }

    if (state != PoolState::INITIALIZED) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python process pool is not initialized for version {}", version.to_string());
    }

    // 4. All workers in an INITIALIZED pool died: trigger background repair and wait briefly.
    if (!repairing) {
        _start_pool_repair();
    }

    // Keep the request recoverable in the common case where the Python runtime can fork
    // normally and only the existing pool entries died. The wait is short so a wedged fork path
    // still returns SERVICE_UNAVAILABLE promptly.
    cv.wait_for(lock, PROCESS_REPAIR_WAIT_TIMEOUT,
                [this]() { return _has_alive_process_locked() || state == PoolState::STOPPED; });
    if (state == PoolState::STOPPED) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python process pool has stopped for version {}", version.to_string());
    }
    if (_select_alive_process_from_pool(process)) {
        return Status::OK();
    }

    return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
            "Python process pool has no available process for version {} after waiting repair for "
            "{} ms",
            version.to_string(), PROCESS_REPAIR_WAIT_TIMEOUT.count());
}

void PythonServerManager::_reclaim_idle_pools(std::chrono::steady_clock::time_point now) {
    std::vector<ProcessPtr> processes_to_shutdown;
    size_t total_freed = 0;
    {
        std::scoped_lock lock(_pools_mutex);
        std::vector<int64_t> reclaim_ids(_normal_idle_list.begin(), _normal_idle_list.end());
        for (int64_t id : reclaim_ids) {
            auto iter = _process_pools.find(id);
            if (iter == _process_pools.end() || !iter->second) {
                _remove_idle_locked(id);
                continue;
            }
            const size_t freed = iter->second->reclaim_if_idle(&processes_to_shutdown, now);
            if (freed > 0) {
                _remove_idle_locked(id);
                total_freed += freed;
            }
        }
    }
    for (const auto& process : processes_to_shutdown) {
        process->shutdown();
    }
    _release_process_slots(total_freed);
}

size_t PythonFunctionRuntime::reclaim_if_idle(
        std::vector<ProcessPtr>* detached_processes,
        std::optional<std::chrono::steady_clock::time_point> now) {
    size_t released = 0;
    {
        std::scoped_lock lock(mutex);
        // Skip active, repairing, or expanding pools; an already suspended pool has nothing to reclaim.
        if (active_clients != 0 || repairing || _pending_expands != 0 ||
            (state != PoolState::INITIALIZING && state != PoolState::INITIALIZED)) {
            return 0;
        }
        if (now.has_value() &&
            (_auto_suspend < 0 ||
             std::chrono::duration_cast<std::chrono::seconds>(*now - idle_since).count() <
                     _auto_suspend)) {
            return 0;
        }
        // Keep the query's runtime usable; invalidate workers from the suspended pool.
        ++pool_generation;
        state = PoolState::UNINITIALIZED;
        released = _detach_processes_locked(detached_processes);
    }
    cv.notify_all();
    return released;
}

void PythonServerManager::_start_health_check_thread() {
    std::scoped_lock lock(_health_check_mutex);
    if (_health_check_thread || _shutdown_flag.load(std::memory_order_acquire)) return;

    LOG(INFO) << "Starting Python process monitor";

    _health_check_thread = std::make_unique<std::thread>([this]() {
        while (!_shutdown_flag.load(std::memory_order_acquire)) {
            // Wait for interval or shutdown signal
            {
                std::unique_lock<std::mutex> lock(_health_check_mutex);
                _health_check_cv.wait_for(lock, std::chrono::seconds(30), [this]() {
                    return _shutdown_flag.load(std::memory_order_acquire);
                });
            }

            if (_shutdown_flag.load(std::memory_order_acquire)) {
                break;
            }

            _reclaim_idle_pools(std::chrono::steady_clock::now());
            _check_and_recreate_processes();
            _refresh_memory_stats();
        }

        LOG(INFO) << "Python process health check thread exiting";
    });
}

void PythonServerManager::_check_and_recreate_processes() {
    int total_recreated = 0;
    for (const auto& function_pool : _snapshot_process_pools()) {
        total_recreated += function_pool->repair();
    }

    if (total_recreated > 0) {
        LOG(INFO) << "Health check completed: recreated=" << total_recreated;
    }
}

int PythonFunctionRuntime::repair() {
    uint64_t generation;
    {
        std::scoped_lock lock(mutex);
        if (state != PoolState::INITIALIZED || repairing) {
            return 0;
        }
        // Foreground requests and health checks must not repair the same slots concurrently.
        repairing = true;
        generation = pool_generation;
    }
    return _repair_process_pool(generation);
}

int PythonFunctionRuntime::_repair_process_pool(uint64_t generation) {
    Defer finish_repair([this, generation]() {
        {
            std::scoped_lock lock(mutex);
            if (pool_generation == generation) {
                repairing = false;
            }
        }
        cv.notify_all();
    });
    std::vector<size_t> died_process_indices;
    {
        std::scoped_lock lock(mutex);
        if (state != PoolState::INITIALIZED || pool_generation != generation) {
            return 0;
        }

        auto& pool = processes;
        died_process_indices.reserve(pool.size());
        for (size_t i = 0; i < pool.size(); ++i) {
            const auto& process = pool[i];
            if (!process || !process->is_alive()) {
                died_process_indices.push_back(i);
            }
        }
    }

    if (died_process_indices.empty()) [[likely]] {
        return 0;
    }

    int recreated = 0;
    for (size_t index : died_process_indices) {
        {
            std::scoped_lock lock(mutex);
            if (state != PoolState::INITIALIZED || pool_generation != generation) {
                break;
            }
        }

        ProcessPtr new_process;
        Status status = PythonUDFProcess::create(version, &new_process);
        if (status.ok()) {
            if (_publish_process(std::move(new_process), index, generation)) {
                ++recreated;
            }
        } else {
            LOG(ERROR) << "Failed to recreate Python process for version " << version.to_string()
                       << ": " << status.to_string();
        }
    }

    // Keep empty/dead slots instead of shrinking the vector. Init workers are detached and
    // publish by original slot index; shrinking here would make a late successful init look
    // out-of-range and discard a usable process.
    return recreated;
}

size_t PythonFunctionRuntime::stop(std::vector<ProcessPtr>* detached_processes, bool force_detach,
                                   bool* has_retained_processes) {
    size_t released = 0;
    bool retained = false;
    {
        std::scoped_lock lock(mutex);
        // 1. Mark STOPPED and clear repairing so no new client or background publication proceeds.
        const PoolState prev_state = state;
        state = PoolState::STOPPED;
        repairing = false;
        // 2. Detach unused/all slots based on prev_state and active_clients; retain in-use workers.
        if (prev_state == PoolState::UNINITIALIZED) {
            _detach_processes_locked(detached_processes);
        } else if (force_detach || active_clients == 0) {
            released = _detach_processes_locked(detached_processes);
        } else {
            std::vector<ProcessPtr> active_processes;
            active_processes.reserve(processes.size());
            for (auto& process : processes) {
                if (!process) {
                    ++released;
                } else if (process.use_count() == 1) {
                    ++released;
                    detached_processes->emplace_back(std::move(process));
                } else {
                    active_processes.emplace_back(std::move(process));
                }
            }
            processes.swap(active_processes);
            retained = !processes.empty();
        }
    }
    // 3. Notify waiters and report whether any retained worker still needs tracking until close.
    if (has_retained_processes != nullptr) {
        *has_retained_processes = retained;
    }
    cv.notify_all();
    return released;
}

void PythonServerManager::shutdown() {
    std::vector<std::shared_ptr<PythonFunctionRuntime>> pools_to_shutdown;
    std::vector<ProcessPtr> processes_to_shutdown;
    {
        // 1. Set shutdown flag, detach all active and dropped pools, and deduct their quota.
        std::scoped_lock lock(_pools_mutex);
        _shutdown_flag.store(true, std::memory_order_release);
        pools_to_shutdown.reserve(_process_pools.size() + _dropped_pools.size());
        for (auto& [function_id, function_pool] : _process_pools) {
            pools_to_shutdown.emplace_back(std::move(function_pool));
        }
        _process_pools.clear();
        for (const auto& weak_pool : _dropped_pools) {
            if (auto pool = weak_pool.lock()) {
                pools_to_shutdown.emplace_back(std::move(pool));
            }
        }
        _dropped_pools.clear();
        _normal_idle_list.clear();
        _resident_idle_list.clear();
        _idle_map.clear();

        for (const auto& function_pool : pools_to_shutdown) {
            const size_t freed = function_pool->stop(&processes_to_shutdown, /*force_detach=*/true);
            DCHECK_GE(_used_processes, freed);
            _used_processes -= freed;
        }
    }

    // 2. Wake up and join the health-check thread before tearing down worker processes.
    std::unique_ptr<std::thread> health_check_thread;
    {
        std::scoped_lock lock(_health_check_mutex);
        health_check_thread = std::move(_health_check_thread);
    }
    _health_check_cv.notify_one();
    if (health_check_thread && health_check_thread->joinable()) {
        health_check_thread->join();
    }

    // 3. Shut down detached processes outside all pool locks.
    for (const auto& process : processes_to_shutdown) {
        process->shutdown();
    }
}

Status PythonServerManager::_read_process_memory(pid_t pid, size_t* rss_bytes) {
#ifdef __APPLE__
    // macOS has no /proc. The kernel reports the resident size in bytes.
    struct proc_taskinfo info {};
    if (proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &info, sizeof(info)) != sizeof(info)) {
        return Status::InternalError("Cannot read the task info of pid {}: {}", pid,
                                     std::strerror(errno));
    }
    *rss_bytes = info.pti_resident_size;
    return Status::OK();
#else
    // Read from /proc/{pid}/statm
    // Format: size resident shared text lib data dt
    std::string statm_path = fmt::format("/proc/{}/statm", pid);
    std::ifstream statm_file(statm_path);

    if (!statm_file.is_open()) {
        return Status::InternalError("Cannot open {}", statm_path);
    }

    size_t size_pages = 0, rss_pages = 0;
    // we only care about RSS, read and ignore the total size field
    statm_file >> size_pages >> rss_pages;

    if (statm_file.fail()) {
        return Status::InternalError("Failed to read {}", statm_path);
    }

    // Convert pages to bytes
    long page_size = sysconf(_SC_PAGESIZE);
    *rss_bytes = rss_pages * page_size;

    return Status::OK();
#endif
}

void PythonServerManager::_refresh_memory_stats() {
    int64_t total_rss = 0;

    // DROP keeps active pools in _dropped_pools until their last client releases them.
    for (const auto& pool : _snapshot_process_pools(/*include_dropped=*/true)) {
        for (pid_t pid : pool->snapshot_alive_pids()) {
            size_t rss_bytes = 0;
            Status s = _read_process_memory(pid, &rss_bytes);
            if (s.ok()) {
                total_rss += rss_bytes;
            } else [[unlikely]] {
                LOG(WARNING) << "Failed to read memory info for Python process (pid=" << pid
                             << "): " << s.to_string();
            }
        }
    }
    _mem_tracker.set_consumption(total_rss);
    LOG(INFO) << _mem_tracker.log_usage();

    if (config::python_udf_processes_memory_limit_bytes > 0 &&
        total_rss > config::python_udf_processes_memory_limit_bytes) {
        LOG(WARNING) << "Python UDF process memory usage exceeds limit: rss_bytes=" << total_rss
                     << ", limit_bytes=" << config::python_udf_processes_memory_limit_bytes;
    }
}

void PythonServerManager::drop_function(int64_t function_id) {
    std::shared_ptr<PythonFunctionRuntime> pool;
    std::vector<ProcessPtr> processes;
    size_t freed = 0;
    {
        // 1. Remove pool from active map and idle LRU, then stop it while preserving held workers.
        std::scoped_lock map_lock(_pools_mutex);
        auto iter = _process_pools.find(function_id);
        if (iter == _process_pools.end()) {
            return;
        }
        pool = std::move(iter->second);
        _process_pools.erase(iter);
        _remove_idle_locked(function_id);
        bool has_retained_processes = false;
        freed = pool->stop(&processes, /*force_detach=*/false, &has_retained_processes);
        if (has_retained_processes) {
            _dropped_pools.emplace_back(pool);
        }
    }
    // 2. Shut down immediately freed/unheld processes outside locks.
    for (const auto& process : processes) {
        process->shutdown();
    }
    // 3. Return only the slots freed now; retained workers stay charged until last release_client().
    _release_process_slots(freed);
}

// Explicit template instantiation for UDF, UDAF and UDTF clients
template Status PythonServerManager::get_client<PythonUDFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>);

template Status PythonServerManager::get_client<PythonUDAFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDAFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>);

template Status PythonServerManager::get_client<PythonUDTFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDTFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>);

template Status PythonServerManager::get_client<PythonUDFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDFClient>*, const std::shared_ptr<arrow::Schema>&);

template Status PythonServerManager::get_client<PythonUDAFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDAFClient>*, const std::shared_ptr<arrow::Schema>&);

template Status PythonServerManager::get_client<PythonUDTFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDTFClient>*, const std::shared_ptr<arrow::Schema>&);

} // namespace doris
