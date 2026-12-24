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
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/status.h"
#include "runtime/memory/mem_tracker.h"
#include "udf/python/python_udf_meta.h"
#include "udf/python/python_udf_runtime.h"

namespace doris {
struct UserFunctionCacheEntry;
class UserFunctionCache;
class PythonUDFClient;
class PythonUDAFClient;
class PythonUDTFClient;

class PythonFunctionRuntime : public std::enable_shared_from_this<PythonFunctionRuntime> {
public:
    enum class State { ACTIVE, RETIRED, STOPPED };

    struct ProcessSlot {
        ProcessPtr process;
        size_t active_clients = 0;
        std::chrono::steady_clock::time_point idle_since = std::chrono::steady_clock::now();
    };

    struct EvictionCandidate {
        bool is_resident = false;
        bool has_idle = false;
        std::chrono::steady_clock::time_point oldest_idle_since {};
    };

    using ColdStartSlotAcquirer = std::function<Result<ProcessPermit>(
            const PythonFunctionRuntime*, std::chrono::steady_clock::time_point)>;

    PythonFunctionRuntime(const PythonUDFMeta& meta, PythonVersion version,
                          std::shared_ptr<UserFunctionCacheEntry> package_cache_entry,
                          std::shared_ptr<ProcessQuota> quota);
    ~PythonFunctionRuntime();

    int64_t function_id() const { return _function_id; }
    int32_t pool_size() const { return _pool_size; }
    int64_t auto_suspend() const { return _auto_suspend; }
    bool has_packages() const { return _has_packages; }
    bool is_stopped() const;
    bool is_active() const;
    bool is_empty() const;

    // Load MODULE .zip code on demand after passing the manager's drop gate.
    Status load_module_if_unloaded(const PythonUDFMeta& meta, UserFunctionCache* cache);

    // Acquire a usable worker: reuse idle, expand by 1 O(1) if quota available, or cold-start.
    Status acquire_process(ProcessPtr* process,
                           const ColdStartSlotAcquirer& acquire_cold_start_slot = {});

    // Decrement active_clients for the given process and retire it if pool is RETIRED or process died.
    void release_process(ProcessPtr process);

    // Construct a typed Arrow Flight client backed by a process from this pool.
    template <typename ClientType>
    Status create_client(const PythonUDFMeta& func_meta, std::shared_ptr<ClientType>* client,
                         const std::shared_ptr<arrow::Schema>& data_schema,
                         const ColdStartSlotAcquirer& acquire_cold_start_slot,
                         const std::function<bool()>& cancel_checker = {});

    // Return idle summary for cross-pool LRU eviction without exposing ProcessPtr.
    EvictionCandidate get_eviction_info();

    // Detach and shut down the least-recently-used idle process in this pool.
    bool evict_one_idle_process();

    // Suspend all idle processes whose idle duration exceeds _auto_suspend.
    void suspend_expired_processes();

#ifdef BE_TEST
    void suspend_expired_processes_for_test(std::chrono::steady_clock::time_point now);
#endif

    // Probe and remove dead processes so their quota permits are released immediately.
    void cleanup_dead_processes();

    // Sum RSS bytes across all alive processes in this pool without holding _mutex during /proc reads.
    int64_t collect_rss_bytes();

    // Mark RETIRED (for DROP FUNCTION) and immediately shut down all idle processes.
    void retire();

    // Mark STOPPED (for BE shutdown), drain in-flight creators/cleanups, and shut down all processes.
    void stop_and_detach_for_shutdown();

private:
    Status _check_bindable_locked(bool already_bound) const;
    Status _prepare_pip_packages(const PythonUDFMeta& meta,
                                 const std::function<bool()>& cancel_checker);
    void _suspend_expired_processes_at(std::chrono::steady_clock::time_point now);
    void _shutdown_detached_process(ProcessPtr detached);
    void _shutdown_detached_processes(std::vector<ProcessPtr> detached);
    ProcessSlot* _select_best_alive_slot_locked();

#ifdef BE_TEST
    static constexpr std::chrono::milliseconds PROCESS_POOL_INIT_TIMEOUT {4000};
#else
    // Keep initialization below FE's default 30s send-fragments RPC timeout.
    static constexpr std::chrono::milliseconds PROCESS_POOL_INIT_TIMEOUT {20000};
#endif

    const PythonVersion _version;
    const int64_t _function_id = 0;
    const int32_t _pool_size = 3;
    const int64_t _auto_suspend = PythonUDFMeta::DEFAULT_AUTO_SUSPEND_SECONDS;
    const bool _has_packages = false;

    std::shared_ptr<ProcessQuota> _quota;

    mutable std::mutex _mutex;
    std::condition_variable _cv;
    std::vector<ProcessSlot> _processes;
    State _state = State::ACTIVE;
    bool _dropped = false;
    std::shared_ptr<UserFunctionCacheEntry> _package_cache_entry;
    std::string _resolved_location;
    bool _packages_ready = false;
    std::string _package_dir;
    bool _is_creating = false;
    uint64_t _create_epoch = 0;
    Status _last_create_status;
    size_t _in_cleanups = 0;
};

class PythonServerManager {
public:
    PythonServerManager();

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
                      std::shared_ptr<UserFunctionCacheEntry> package_cache_entry = nullptr,
                      const std::function<bool()>& cancel_checker = {});

    template <typename T>
    Status get_client(const std::shared_ptr<PythonFunctionRuntime>& runtime,
                      const PythonUDFMeta& func_meta, std::shared_ptr<T>* client,
                      const std::shared_ptr<arrow::Schema>& data_schema = nullptr,
                      const std::function<bool()>& cancel_checker = {});

    // Look up or register a function's runtime after validating meta and drop state.
    Result<std::shared_ptr<PythonFunctionRuntime>> get_runtime(
            const PythonUDFMeta& meta, const PythonVersion& version,
            std::shared_ptr<UserFunctionCacheEntry> package_cache_entry = nullptr);

    // Retire the function's pool. Existing queries retain their runtime until they close.
    void drop_function(int64_t function_id);

    // Stop all pools, drain in-flight operations, and join the health-check thread.
    void shutdown();

private:
    void _start_health_check_thread();
    void _cleanup_dead_processes();
    void _reclaim_idle_pools();
#ifdef BE_TEST
    void _reclaim_idle_pools(std::chrono::steady_clock::time_point now);
#endif
    void _reconcile_quota_limit();
    void _refresh_memory_stats();
    void _evict_empty_runtime(int64_t function_id);
    void _evict_empty_runtimes();

    std::vector<std::shared_ptr<PythonFunctionRuntime>> _snapshot_process_pools(
            bool include_dropped = false);

    // Evict one idle process from the highest-priority candidate pool (Normal LRU -> Resident LRU).
    bool _evict_one_idle_pool_process(const PythonFunctionRuntime* exclude);

    // Acquire 1 global process permit for cold start, evicting idle processes when at capacity.
    Result<ProcessPermit> _acquire_slot_for_cold_start(
            const PythonFunctionRuntime* requester, std::chrono::steady_clock::time_point deadline);

    static constexpr size_t MAX_DROPPED_FUNCTIONS = 4096;

    // function_id -> ACTIVE pool, and function_id -> DROPPED weak_ptr (blocking resurrection while
    // retaining a weak reference for RSS accounting and shutdown draining).
    std::unordered_map<int64_t, std::shared_ptr<PythonFunctionRuntime>> _process_pools;
    std::unordered_map<int64_t, std::weak_ptr<PythonFunctionRuntime>> _dropped_functions;
    std::deque<int64_t> _dropped_order;
    std::shared_ptr<ProcessQuota> _quota;
    std::mutex _pools_mutex;

    // Health check background thread
    std::unique_ptr<std::thread> _health_check_thread;
    std::once_flag _shutdown_once;
    std::atomic<bool> _shutdown_flag {false};
    std::condition_variable _health_check_cv;
    std::mutex _health_check_mutex;
    MemTracker _mem_tracker {"PythonUDFProcesses"};
};

extern template Status PythonFunctionRuntime::create_client<PythonUDFClient>(
        const PythonUDFMeta&, std::shared_ptr<PythonUDFClient>*,
        const std::shared_ptr<arrow::Schema>&, const ColdStartSlotAcquirer&,
        const std::function<bool()>&);
extern template Status PythonFunctionRuntime::create_client<PythonUDAFClient>(
        const PythonUDFMeta&, std::shared_ptr<PythonUDAFClient>*,
        const std::shared_ptr<arrow::Schema>&, const ColdStartSlotAcquirer&,
        const std::function<bool()>&);
extern template Status PythonFunctionRuntime::create_client<PythonUDTFClient>(
        const PythonUDFMeta&, std::shared_ptr<PythonUDTFClient>*,
        const std::shared_ptr<arrow::Schema>&, const ColdStartSlotAcquirer&,
        const std::function<bool()>&);

extern template Status PythonServerManager::get_client<PythonUDFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>,
        const std::function<bool()>&);
extern template Status PythonServerManager::get_client<PythonUDAFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDAFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>,
        const std::function<bool()>&);
extern template Status PythonServerManager::get_client<PythonUDTFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDTFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>,
        const std::function<bool()>&);
extern template Status PythonServerManager::get_client<PythonUDFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDFClient>*, const std::shared_ptr<arrow::Schema>&,
        const std::function<bool()>&);
extern template Status PythonServerManager::get_client<PythonUDAFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDAFClient>*, const std::shared_ptr<arrow::Schema>&,
        const std::function<bool()>&);
extern template Status PythonServerManager::get_client<PythonUDTFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDTFClient>*, const std::shared_ptr<arrow::Schema>&,
        const std::function<bool()>&);

} // namespace doris
