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

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/status.h"
#include "runtime/memory/mem_tracker.h"
#include "udf/python/python_udf_meta.h"
#include "udf/python/python_udf_runtime.h"

namespace doris {
struct UserFunctionCacheEntry;
class PythonUDFClient;
class PythonUDAFClient;
class PythonUDTFClient;
class PythonServerManager;

class PythonFunctionRuntime : public std::enable_shared_from_this<PythonFunctionRuntime> {
public:
    PythonFunctionRuntime(const PythonUDFMeta& meta, PythonVersion version,
                          std::shared_ptr<UserFunctionCacheEntry> package_cache_entry,
                          PythonServerManager* manager = nullptr);

    int64_t function_id() const { return _function_id; }
    int32_t pool_size() const { return _pool_size; }
    int64_t auto_suspend() const { return _auto_suspend; }
    bool is_uninitialized();
    bool is_idle();

    // Register/unregister a client lease to track active_clients and idle LRU transitions.
    Status acquire_client();
    void release_client();

    // Acquire a usable worker: reuse an idle one, expand by 1 on demand, cold-start, or repair.
    Status acquire_process(ProcessPtr* process);

    // Reserve placeholder slots and transition UNINITIALIZED -> INITIALIZING with a new generation.
    bool try_reserve_init_slot(size_t target_pool_size, uint64_t* generation);

    // Reserve 1 expand slot under mutex when all alive workers are busy and below pool_size.
    bool try_reserve_expand_slot(uint64_t* generation);

    // Launch async init workers and a coordinator that finalizes state or releases failed quota.
    void launch_init_workers(uint64_t generation, std::chrono::milliseconds init_timeout,
                             size_t target_pool_size);

    // Collect alive worker PIDs under mutex so /proc RSS reads happen without touching objects.
    std::vector<pid_t> snapshot_alive_pids();

    // Suspend an idle unrepairing pool back to UNINITIALIZED and detach its workers for shutdown.
    size_t reclaim_if_idle(std::vector<ProcessPtr>* detached_processes,
                           std::optional<std::chrono::steady_clock::time_point> now = std::nullopt);

    // Recreate dead slots in an INITIALIZED pool (no-op if already repairing or not initialized).
    int repair();

    // Stop acquisition and publication; the caller releases processes outside its locks.
    size_t stop(std::vector<ProcessPtr>* detached_processes, bool force_detach = false,
                bool* has_retained_processes = nullptr);

private:
    enum class PoolState { UNINITIALIZED, INITIALIZING, INITIALIZED, STOPPED };

    bool _has_alive_process_locked() const;
    size_t _detach_processes_locked(std::vector<ProcessPtr>* detached_processes);

    // Publish an initialized/repaired worker into processes[index] if generation still matches.
    bool _publish_process(ProcessPtr process, size_t index, uint64_t generation);

    // Pick the alive worker with the lowest use_count; is_idle is true iff use_count == 1.
    bool _select_alive_process_from_pool(ProcessPtr* process, bool* is_idle = nullptr);

    // Reserve 1 global slot and create 1 worker synchronously; returns nullptr in *process if capped.
    Status _expand_process(ProcessPtr* process);

    // Schedule a background repair thread for an all-dead INITIALIZED pool.
    void _start_pool_repair();
    int _repair_process_pool(uint64_t generation);

#ifdef BE_TEST
    static constexpr std::chrono::milliseconds PROCESS_POOL_INIT_TIMEOUT {4000};
    static constexpr std::chrono::milliseconds PROCESS_REPAIR_WAIT_TIMEOUT {500};
#else
    // Keep initialization below FE's default 30s send-fragments RPC timeout.
    static constexpr std::chrono::milliseconds PROCESS_POOL_INIT_TIMEOUT {20000};
    static constexpr std::chrono::milliseconds PROCESS_REPAIR_WAIT_TIMEOUT {1000};
#endif

    PythonVersion version;
    int64_t _function_id = 0;
    int32_t _pool_size = 3;
    int64_t _auto_suspend = PythonUDFMeta::DEFAULT_AUTO_SUSPEND_SECONDS;
    size_t active_clients = 0;
    std::chrono::steady_clock::time_point idle_since = std::chrono::steady_clock::now();
    std::shared_ptr<UserFunctionCacheEntry> package_cache_entry;
    PythonServerManager* _manager = nullptr;
    std::mutex mutex;
    std::condition_variable cv;
    std::vector<ProcessPtr> processes;
    PoolState state = PoolState::UNINITIALIZED;
    bool repairing = false;
    size_t _pending_expands = 0;
    // Initialization workers from before idle suspension cannot publish into a reopened pool.
    uint64_t pool_generation = 0;
};

class PythonServerManager {
public:
    PythonServerManager() = default;

    ~PythonServerManager() { shutdown(); }

    static PythonServerManager& instance() {
        static PythonServerManager instance;
        return instance;
    }

    // Acquire an Arrow Flight client backed by a function-isolated worker pool.
    template <typename T>
    Status get_client(const PythonUDFMeta& func_meta, const PythonVersion& version,
                      std::shared_ptr<T>* client,
                      const std::shared_ptr<arrow::Schema>& data_schema = nullptr,
                      std::shared_ptr<UserFunctionCacheEntry> package_cache_entry = nullptr);

    template <typename T>
    Status get_client(const std::shared_ptr<PythonFunctionRuntime>& runtime,
                      const PythonUDFMeta& func_meta, std::shared_ptr<T>* client,
                      const std::shared_ptr<arrow::Schema>& data_schema = nullptr);

    // Look up or register a function's runtime after validating meta and pending-deletion status.
    Result<std::shared_ptr<PythonFunctionRuntime>> get_runtime(
            const PythonUDFMeta& meta, const PythonVersion& version,
            std::shared_ptr<UserFunctionCacheEntry> package_cache_entry);

    // Remove the pool. Existing clients retain their processes until they release them.
    void drop_function(int64_t function_id);

    // Stop all pools, join the health-check thread, and shut down detached workers.
    void shutdown();

private:
    friend class PythonFunctionRuntime;

    struct IdleNode {
        std::list<int64_t>* list = nullptr;
        std::list<int64_t>::iterator iter {};
    };

    void _start_health_check_thread();

    // Suspend expired pools from the normal idle LRU list and release their quota.
    void _reclaim_idle_pools(std::chrono::steady_clock::time_point now);

    // Repair dead worker slots across active registered pools.
    void _check_and_recreate_processes();

    /**
     * Read resident set size (RSS) for a single process from /proc/{pid}/statm (on macOS, from
     * proc_pidinfo())
     */
    Status _read_process_memory(pid_t pid, size_t* rss_bytes);

    // Sum RSS across all live processes (including retained dropped pools) into _mem_tracker.
    void _refresh_memory_stats();

    std::vector<std::shared_ptr<PythonFunctionRuntime>> _snapshot_process_pools(
            bool include_dropped = false);

    static std::optional<size_t> _get_max_process_num();

    // Cold-start a pool with 1 initial worker after reserving global quota.
    Status _start_pool_with_limit(PythonFunctionRuntime* runtime,
                                  std::chrono::milliseconds init_timeout);

    // Reserve 1 global slot (evicting idle LRU pools first if full) for cold start or expand.
    Status _reserve_one_slot(PythonFunctionRuntime* runtime, bool cold_start, uint64_t* generation,
                             bool* reserved);

    // Remove pool from idle LRU when its active client count rises above zero.
    void _on_pool_active(int64_t function_id);

    // Add an active pool to the normal/resident idle LRU when its last client closes.
    void _on_pool_idle(PythonFunctionRuntime* runtime);

    // Clean up idle LRU state and release reserved quota when all init workers fail.
    void _on_pool_init_failed(int64_t function_id, size_t released);

    // Subtract freed worker slots from _used_processes after processes have been shut down.
    void _release_process_slots(size_t count);

    void _add_idle_locked(int64_t function_id, int64_t auto_suspend);
    void _remove_idle_locked(int64_t function_id);
    std::vector<int64_t> _get_idle_functions_to_evict_locked(int64_t exclude_function_id) const;

    // function_id -> process_pool, plus global process limit and idle LRU protected by _pools_mutex.
    std::unordered_map<int64_t, std::shared_ptr<PythonFunctionRuntime>> _process_pools;
    // Keeps active dropped runtimes observable for memory stats and shutdown without extending life.
    std::vector<std::weak_ptr<PythonFunctionRuntime>> _dropped_pools;
    size_t _used_processes = 0;
    std::list<int64_t> _normal_idle_list;
    std::list<int64_t> _resident_idle_list;
    std::unordered_map<int64_t, IdleNode> _idle_map;
    // Protects _process_pools, _dropped_pools, _used_processes, and idle LRU lists;
    // when taking both locks, acquire this before PythonFunctionRuntime::mutex.
    std::mutex _pools_mutex;
    // Health check background thread
    std::unique_ptr<std::thread> _health_check_thread;
    std::atomic<bool> _shutdown_flag {false};
    std::condition_variable _health_check_cv;
    std::mutex _health_check_mutex;
    MemTracker _mem_tracker {"PythonUDFProcesses"};
};

extern template Status PythonServerManager::get_client<PythonUDFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>);
extern template Status PythonServerManager::get_client<PythonUDAFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDAFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>);
extern template Status PythonServerManager::get_client<PythonUDTFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDTFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>);
extern template Status PythonServerManager::get_client<PythonUDFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDFClient>*, const std::shared_ptr<arrow::Schema>&);
extern template Status PythonServerManager::get_client<PythonUDAFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDAFClient>*, const std::shared_ptr<arrow::Schema>&);
extern template Status PythonServerManager::get_client<PythonUDTFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDTFClient>*, const std::shared_ptr<arrow::Schema>&);

} // namespace doris
