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
#include <fmt/core.h>
#include <unistd.h>
#ifdef __APPLE__
#include <libproc.h>
#endif

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fstream>
#include <thread>
#include <utility>

#include "common/config.h"
#include "common/status.h"
#include "cpp/sync_point.h"
#include "runtime/thread_context.h"
#include "runtime/user_function_cache.h"
#include "udf/python/python_package_manager.h"
#include "udf/python/python_udaf_client.h"
#include "udf/python/python_udf_client.h"
#include "udf/python/python_udtf_client.h"
#include "util/cpu_info.h"
#include "util/defer_op.h"

namespace doris {

namespace {

constexpr std::chrono::milliseconds STOPPING_WAIT_EVICT_GRACE {200};

Status read_process_memory(pid_t pid, size_t* rss_bytes) {
#ifdef __APPLE__
    struct proc_taskinfo info {};
    if (proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &info, sizeof(info)) != sizeof(info)) {
        return Status::InternalError("Cannot read the task info of pid {}: {}", pid,
                                     std::strerror(errno));
    }
    *rss_bytes = info.pti_resident_size;
    return Status::OK();
#else
    std::string statm_path = fmt::format("/proc/{}/statm", pid);
    std::ifstream statm_file(statm_path);

    if (!statm_file.is_open()) {
        return Status::InternalError("Cannot open {}", statm_path);
    }

    size_t size_pages = 0, rss_pages = 0;
    statm_file >> size_pages >> rss_pages;

    if (statm_file.fail()) {
        return Status::InternalError("Failed to read {}", statm_path);
    }

    long page_size = sysconf(_SC_PAGESIZE);
    *rss_bytes = rss_pages * page_size;

    return Status::OK();
#endif
}

} // namespace

PythonFunctionRuntime::PythonFunctionRuntime(
        const PythonUDFMeta& meta, PythonVersion version,
        std::shared_ptr<UserFunctionCacheEntry> package_cache_entry,
        std::shared_ptr<ProcessQuota> quota)
        : _version(std::move(version)),
          _function_id(meta.id),
          _pool_size(std::min(meta.pool_size, std::max(1, CpuInfo::num_cores()))),
          _auto_suspend(meta.auto_suspend),
          _has_packages(!meta.packages.empty()),
          _quota(std::move(quota)),
          _package_cache_entry(std::move(package_cache_entry)) {}

PythonFunctionRuntime::~PythonFunctionRuntime() {
    if (_dropped && _has_packages && _function_id > 0) {
        PythonPackageManager::instance().purge(_function_id);
    }
}

bool PythonFunctionRuntime::is_stopped() const {
    std::scoped_lock lock(_mutex);
    return _state == State::STOPPED;
}

bool PythonFunctionRuntime::is_active() const {
    std::scoped_lock lock(_mutex);
    return _state == State::ACTIVE && !_dropped;
}

bool PythonFunctionRuntime::is_empty() const {
    std::scoped_lock lock(_mutex);
    return _processes.empty();
}

PythonFunctionRuntime::ProcessSlot* PythonFunctionRuntime::_select_best_alive_slot_locked() {
    ProcessSlot* best = nullptr;
    for (auto& slot : _processes) {
        if (!slot.process || slot.process->is_shutdown()) {
            continue;
        }
        if (best == nullptr || slot.active_clients < best->active_clients) {
            best = &slot;
        }
    }
    return best;
}

void PythonFunctionRuntime::_shutdown_detached_process(ProcessPtr detached) {
    if (!detached) {
        return;
    }
    // Keep this runtime alive until shutdown finishes and _in_cleanups is decremented.
    auto self = shared_from_this();
    Defer finish_cleanup([this]() noexcept {
        {
            std::scoped_lock lock(_mutex);
            DCHECK_GT(_in_cleanups, 0);
            --_in_cleanups;
        }
        _cv.notify_all();
    });
#ifdef BE_TEST
    TEST_SYNC_POINT_CALLBACK("PythonFunctionRuntime::_shutdown_detached_processes:before_shutdown");
#endif
    detached->shutdown();
}

void PythonFunctionRuntime::_shutdown_detached_processes(std::vector<ProcessPtr> detached) {
    if (detached.empty()) {
        return;
    }
    // Keep this runtime alive until all detached processes finish shutting down and _in_cleanups is updated.
    auto self = shared_from_this();
    const size_t count = detached.size();
    Defer finish_cleanup([this, count]() noexcept {
        {
            std::scoped_lock lock(_mutex);
            DCHECK_GE(_in_cleanups, count);
            _in_cleanups -= count;
        }
        _cv.notify_all();
    });
#ifdef BE_TEST
    TEST_SYNC_POINT_CALLBACK("PythonFunctionRuntime::_shutdown_detached_processes:before_shutdown");
#endif
    for (const auto& process : detached) {
        if (process) {
            process->shutdown();
        }
    }
}

Status PythonFunctionRuntime::acquire_process(
        ProcessPtr* process, const ColdStartSlotAcquirer& acquire_cold_start_slot) {
    cleanup_dead_processes();

    auto init_timeout = PROCESS_POOL_INIT_TIMEOUT;
#ifdef BE_TEST
    TEST_SYNC_POINT_CALLBACK(
            "PythonFunctionRuntime::_ensure_pool_initialized:process_pool_init_timeout",
            &init_timeout);
#endif
    const auto deadline = std::chrono::steady_clock::now() + init_timeout;

    bool start_creator = false;
    bool is_cold_start = false;
    std::optional<ProcessPermit> warm_permit;

    while (true) {
        std::unique_lock<std::mutex> lock(_mutex);
        if (_state == State::STOPPED) {
            return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python process pool has stopped for version {}", _version.to_string());
        }
        if (_quota && _quota->is_closed()) {
            return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python server manager is shutting down");
        }

        if (ProcessSlot* best = _select_best_alive_slot_locked()) {
            // Fast path: reuse an idle worker without touching manager or quota.
            if (best->active_clients == 0) {
                ++best->active_clients;
                *process = best->process;
                return Status::OK();
            }

            const size_t effective_pool_size =
                    (_state == State::RETIRED) ? 1 : static_cast<size_t>(_pool_size);
            if (!_is_creating && _processes.size() < effective_pool_size && _quota) {
                // Warm expand: single O(1) non-blocking quota probe; share best if full.
                warm_permit = _quota->try_acquire();
                if (warm_permit.has_value()) {
                    _is_creating = true;
                    is_cold_start = false;
                    start_creator = true;
                    break;
                }
            }

            ++best->active_clients;
            *process = best->process;
            return Status::OK();
        }

        if (std::chrono::steady_clock::now() >= deadline) {
            return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Timed out acquiring Python process for version {}", _version.to_string());
        }

        if (!_is_creating) {
            _is_creating = true;
            is_cold_start = true;
            start_creator = true;
            break;
        }

        // Another caller is already creating the initial worker; wait for this attempt to finish.
        const uint64_t saved_epoch = _create_epoch;
        const bool finished = _cv.wait_until(lock, deadline, [this, saved_epoch]() {
            return _create_epoch != saved_epoch || _state == State::STOPPED;
        });
        if (_state == State::STOPPED) {
            return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python process pool has stopped for version {}", _version.to_string());
        }
        if (!finished || _create_epoch == saved_epoch) {
            return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Failed to initialize Python process pool for version {}: no process became "
                    "available within {} ms",
                    _version.to_string(), init_timeout.count());
        }
        if (!_last_create_status.ok()) {
            return _last_create_status;
        }
    }

    DCHECK(start_creator);
    bool creator_finished = false;
    auto finish_creator = [this, &creator_finished](Status status) noexcept {
        creator_finished = true;
        {
            std::scoped_lock lock(_mutex);
            _last_create_status = std::move(status);
            ++_create_epoch;
            _is_creating = false;
        }
        _cv.notify_all();
    };

    // Install guard before any allocating operation so exceptions never strand _is_creating.
    Defer ensure_creator_finished([&]() noexcept {
        if (creator_finished) {
            return;
        }
        Status aborted;
        try {
            aborted = Status::Error<ErrorCode::INTERNAL_ERROR, false>(
                    "Unexpected failure creating Python process for function {}", _function_id);
        } catch (...) {
        }
        finish_creator(std::move(aborted));
    });

    std::optional<ProcessPermit> permit = std::move(warm_permit);
    if (is_cold_start) {
        if (!acquire_cold_start_slot) {
            if (_quota) {
                permit = _quota->try_acquire();
            }
            if (!permit.has_value()) {
                Status err = Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                        "Python process limit reached for version {}", _version.to_string());
                finish_creator(Status(err));
                return err;
            }
        } else {
            auto permit_res = acquire_cold_start_slot(this, deadline);
            if (!permit_res.has_value()) {
                Status err = std::move(permit_res).error();
                finish_creator(Status(err));
                return err;
            }
            permit = std::move(permit_res).value();
        }
    }

    if (is_stopped() || (_quota && _quota->is_closed())) {
        permit.reset();
        Status err = Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python process pool has stopped for version {}", _version.to_string());
        finish_creator(Status(err));
        return err;
    }

    ProcessPtr new_process;
    std::shared_ptr<UserFunctionCacheEntry> package_cache_entry;
    std::string package_dir;
    {
        std::lock_guard lock(_mutex);
        package_cache_entry = _package_cache_entry;
        package_dir = _package_dir;
    }
    Status create_status =
            PythonUDFProcess::create(_version, std::move(*permit), &new_process, package_dir);
    if (!create_status.ok()) {
        if (!is_cold_start) {
            // Re-probe outside _mutex so any worker that died during expansion is removed first.
            cleanup_dead_processes();
            std::unique_lock<std::mutex> lock(_mutex);
            if (_state != State::STOPPED && (!_quota || !_quota->is_closed())) {
                if (ProcessSlot* best = _select_best_alive_slot_locked()) {
                    ++best->active_clients;
                    *process = best->process;
                    lock.unlock();
                    finish_creator(Status::OK());
                    return Status::OK();
                }
            }
        }
        finish_creator(Status(create_status));
        return create_status;
    }

    new_process->set_package_cache_entry(std::move(package_cache_entry));
    {
        std::unique_lock<std::mutex> lock(_mutex);
        if (_state == State::STOPPED || (_quota && _quota->is_closed())) {
            lock.unlock();
            new_process->shutdown();
            Status err = Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python process pool has stopped for version {}", _version.to_string());
            finish_creator(Status(err));
            return err;
        }
        _processes.push_back(ProcessSlot {new_process, 1, std::chrono::steady_clock::now()});
        *process = std::move(new_process);
    }

    finish_creator(Status::OK());
    return Status::OK();
}

void PythonFunctionRuntime::release_process(ProcessPtr process) {
    if (!process) {
        return;
    }
    auto self = shared_from_this();
    ProcessPtr detached;
    {
        std::scoped_lock lock(_mutex);
        for (auto it = _processes.begin(); it != _processes.end(); ++it) {
            if (it->process != process) {
                continue;
            }
            DCHECK_GT(it->active_clients, 0);
            --it->active_clients;
            it->idle_since = std::chrono::steady_clock::now();
            if (it->active_clients == 0 &&
                (_state == State::RETIRED || it->process->is_shutdown())) {
                it->process->mark_stopping();
                detached = std::move(it->process);
                _processes.erase(it);
                ++_in_cleanups;
            }
            break;
        }
    }
    process.reset();
    _shutdown_detached_process(std::move(detached));
}

Status PythonFunctionRuntime::_check_bindable_locked(bool already_bound) const {
    if (_state == State::STOPPED) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python UDF function {} was dropped or stopped", _function_id);
    }
    if (already_bound) {
        return Status::OK();
    }
    if (_state != State::ACTIVE || _dropped) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python UDF function {} was dropped or stopped", _function_id);
    }
    return Status::OK();
}

Status PythonFunctionRuntime::load_module_if_unloaded(const PythonUDFMeta& meta,
                                                      UserFunctionCache* cache) {
    if (meta.type != PythonUDFLoadType::MODULE) {
        return Status::OK();
    }
    {
        std::lock_guard lock(_mutex);
        RETURN_IF_ERROR(_check_bindable_locked(_package_cache_entry != nullptr));
        if (_package_cache_entry) {
            return Status::OK();
        }
    }
    if (!cache) {
        return Status::InternalError("UserFunctionCache is not initialized");
    }
#ifdef BE_TEST
    TEST_SYNC_POINT_CALLBACK("PythonFunctionRuntime::load_module_if_unloaded:before_get_pypath",
                             &_function_id);
#endif
    std::string local_path;
    std::shared_ptr<UserFunctionCacheEntry> entry;
    RETURN_IF_ERROR(cache->get_pypath(meta.id, meta.location, meta.checksum, &local_path, &entry));
    std::unique_lock lock(_mutex);
    const bool already_bound = (_package_cache_entry != nullptr);
    Status st = _check_bindable_locked(false);
    if (!st.ok() || (entry && UserFunctionCache::is_pending_deletion(*entry))) {
        lock.unlock();
        if (!already_bound) {
            cache->drop_function_cache(_function_id);
        }
        return !st.ok() ? st
                        : Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                                  "Python UDF function {} was dropped or stopped", _function_id);
    }
    if (!already_bound) {
        _package_cache_entry = std::move(entry);
        _resolved_location = std::move(local_path);
    }
    return Status::OK();
}

Status PythonFunctionRuntime::_prepare_pip_packages(const PythonUDFMeta& meta,
                                                    const std::function<bool()>& cancel_checker) {
    {
        std::lock_guard lock(_mutex);
        RETURN_IF_ERROR(_check_bindable_locked(_packages_ready));
        if (_packages_ready) {
            return Status::OK();
        }
    }
#ifdef BE_TEST
    TEST_SYNC_POINT_CALLBACK("PythonFunctionRuntime::_prepare_pip_packages:before_install",
                             &_function_id);
#endif
    // Installation consumes neither a process permit nor the pool's cold-start budget.
    std::string package_dir;
    Status st = PythonPackageManager::instance().install_if_needed(
            _function_id, _version, meta.packages,
            [this, &cancel_checker] {
                return !is_active() || (cancel_checker && cancel_checker());
            },
            &package_dir);
    std::lock_guard lock(_mutex);
    if (!st.ok()) {
        Status bind_st = _check_bindable_locked(false);
        return bind_st.ok() ? st : bind_st;
    }
    RETURN_IF_ERROR(_check_bindable_locked(_packages_ready));
    if (!_packages_ready) {
        _package_dir = std::move(package_dir);
        _packages_ready = true;
    }
    return Status::OK();
}

template <typename ClientType>
Status PythonFunctionRuntime::create_client(const PythonUDFMeta& func_meta,
                                            std::shared_ptr<ClientType>* client,
                                            const std::shared_ptr<arrow::Schema>& data_schema,
                                            const ColdStartSlotAcquirer& acquire_cold_start_slot,
                                            const std::function<bool()>& cancel_checker) {
    if (!func_meta.packages.empty()) {
        RETURN_IF_ERROR(_prepare_pip_packages(func_meta, cancel_checker));
    }
    ProcessPtr process;
    RETURN_IF_ERROR(acquire_process(&process, acquire_cold_start_slot));

    bool attached = false;
    Defer release_on_failure([&]() {
        if (!attached && process) {
            release_process(std::move(process));
        }
    });

    std::string resolved_location;
    if (func_meta.type == PythonUDFLoadType::MODULE) {
        std::lock_guard lock(_mutex);
        resolved_location = _resolved_location;
    }
    const PythonUDFMeta* client_meta = &func_meta;
    PythonUDFMeta localized_meta;
    if (!resolved_location.empty()) {
        localized_meta = func_meta;
        localized_meta.location = std::move(resolved_location);
        client_meta = &localized_meta;
    }

    if constexpr (std::is_same_v<ClientType, PythonUDAFClient>) {
        RETURN_IF_ERROR(ClientType::create(*client_meta, process, data_schema, client));
    } else {
        RETURN_IF_ERROR(ClientType::create(*client_meta, process, client));
    }

    (*client)->attach_runtime(shared_from_this());
    attached = true;
    return Status::OK();
}

PythonFunctionRuntime::EvictionCandidate PythonFunctionRuntime::get_eviction_info() {
    std::scoped_lock lock(_mutex);
    EvictionCandidate info;
    info.is_resident = (_auto_suspend < 0);
    if (_state != State::ACTIVE) {
        return info;
    }
    for (const auto& slot : _processes) {
        if (slot.active_clients == 0 && slot.process && !slot.process->is_shutdown()) {
            if (!info.has_idle || slot.idle_since < info.oldest_idle_since) {
                info.has_idle = true;
                info.oldest_idle_since = slot.idle_since;
            }
        }
    }
    return info;
}

bool PythonFunctionRuntime::evict_one_idle_process() {
    ProcessPtr detached;
    {
        std::scoped_lock lock(_mutex);
        if (_state == State::STOPPED) {
            return false;
        }
        auto victim = _processes.end();
        for (auto it = _processes.begin(); it != _processes.end(); ++it) {
            if (it->active_clients == 0 && it->process) {
                if (victim == _processes.end() || it->idle_since < victim->idle_since) {
                    victim = it;
                }
            }
        }
        if (victim == _processes.end()) {
            return false;
        }
        victim->process->mark_stopping();
        detached = std::move(victim->process);
        _processes.erase(victim);
        ++_in_cleanups;
    }
    LOG(INFO) << "Evicting idle Python process from function " << _function_id;
    _shutdown_detached_process(std::move(detached));
    return true;
}

void PythonFunctionRuntime::suspend_expired_processes() {
    _suspend_expired_processes_at(std::chrono::steady_clock::now());
}

#ifdef BE_TEST
void PythonFunctionRuntime::suspend_expired_processes_for_test(
        std::chrono::steady_clock::time_point now) {
    _suspend_expired_processes_at(now);
}
#endif

void PythonFunctionRuntime::_suspend_expired_processes_at(
        std::chrono::steady_clock::time_point now) {
    std::vector<ProcessPtr> detached;
    {
        std::scoped_lock lock(_mutex);
        if (_state != State::ACTIVE || _auto_suspend < 0) {
            return;
        }
        detached.reserve(_processes.size());
        for (auto it = _processes.begin(); it != _processes.end();) {
            if (it->active_clients == 0 && it->process &&
                std::chrono::duration_cast<std::chrono::seconds>(now - it->idle_since).count() >=
                        _auto_suspend) {
                it->process->mark_stopping();
                detached.emplace_back(std::move(it->process));
                it = _processes.erase(it);
                ++_in_cleanups;
            } else {
                ++it;
            }
        }
    }
    _shutdown_detached_processes(std::move(detached));
}

void PythonFunctionRuntime::cleanup_dead_processes() {
    std::vector<ProcessPtr> candidates;
    {
        std::scoped_lock lock(_mutex);
        if (_state == State::STOPPED || _processes.empty()) {
            return;
        }
        candidates.reserve(_processes.size());
        for (const auto& slot : _processes) {
            if (slot.process) {
                candidates.push_back(slot.process);
            }
        }
    }

    std::vector<ProcessPtr> dead_processes;
    for (const auto& process : candidates) {
        if (!process->is_alive()) {
            dead_processes.push_back(process);
        }
    }
    if (dead_processes.empty()) {
        return;
    }

    std::scoped_lock lock(_mutex);
    std::erase_if(_processes, [&dead_processes](const ProcessSlot& slot) {
        return std::ranges::find(dead_processes, slot.process) != dead_processes.end();
    });
}

int64_t PythonFunctionRuntime::collect_rss_bytes() {
    std::vector<pid_t> pids;
    {
        std::scoped_lock lock(_mutex);
        pids.reserve(_processes.size());
        for (const auto& slot : _processes) {
            if (slot.process && !slot.process->is_shutdown()) {
                pids.push_back(slot.process->get_child_pid());
            }
        }
    }

    int64_t total_rss = 0;
    for (pid_t pid : pids) {
        size_t rss_bytes = 0;
        Status s = read_process_memory(pid, &rss_bytes);
        if (s.ok()) {
            total_rss += static_cast<int64_t>(rss_bytes);
        } else [[unlikely]] {
            LOG(WARNING) << "Failed to read memory info for Python process (pid=" << pid
                         << "): " << s.to_string();
        }
    }
    return total_rss;
}

void PythonFunctionRuntime::retire() {
    bool notified = false;
    while (true) {
        ProcessPtr detached;
        {
            std::scoped_lock lock(_mutex);
            _dropped = true;
            if (_state == State::STOPPED) {
                return;
            }
            _state = State::RETIRED;
            for (auto it = _processes.begin(); it != _processes.end(); ++it) {
                if (it->active_clients == 0 && it->process) {
                    it->process->mark_stopping();
                    detached = std::move(it->process);
                    _processes.erase(it);
                    ++_in_cleanups;
                    break;
                }
            }
        }
        if (!notified) {
            _cv.notify_all();
            notified = true;
        }
        if (!detached) {
            return;
        }
        _shutdown_detached_process(std::move(detached));
    }
}

void PythonFunctionRuntime::stop_and_detach_for_shutdown() {
    auto self = shared_from_this();
    {
        std::unique_lock<std::mutex> lock(_mutex);
        _state = State::STOPPED;
        for (auto& slot : _processes) {
            if (slot.process) {
                slot.process->mark_stopping();
            }
        }
    }
    _cv.notify_all();

    auto drain_all_slots = [this]() {
        while (true) {
            ProcessPtr process;
            {
                std::scoped_lock lock(_mutex);
                while (!_processes.empty()) {
                    process = std::move(_processes.back().process);
                    _processes.pop_back();
                    if (process) {
                        break;
                    }
                }
            }
            if (!process) {
                return;
            }
            process->shutdown();
        }
    };

    drain_all_slots();

    {
        std::unique_lock<std::mutex> lock(_mutex);
#ifdef BE_TEST
        if (_is_creating || _in_cleanups > 0) {
            TEST_SYNC_POINT_CALLBACK(
                    "PythonFunctionRuntime::stop_and_detach_for_shutdown:before_wait");
        }
#endif
        _cv.wait(lock, [this]() { return !_is_creating && _in_cleanups == 0; });
        for (auto& slot : _processes) {
            if (slot.process) {
                slot.process->mark_stopping();
            }
        }
    }
    drain_all_slots();
}

PythonServerManager::PythonServerManager() : _quota(ProcessQuota::create()) {
    // Ensure PythonPackageManager is constructed first so ~PythonServerManager runs first.
    (void)PythonPackageManager::instance();
}

Result<std::shared_ptr<PythonFunctionRuntime>> PythonServerManager::get_runtime(
        const PythonUDFMeta& meta, const PythonVersion& version,
        std::shared_ptr<UserFunctionCacheEntry> package_cache_entry) {
#ifdef BE_TEST
    TEST_SYNC_POINT_CALLBACK("PythonServerManager::get_runtime:before_register");
#endif
    const bool load_module = (meta.type == PythonUDFLoadType::MODULE && !package_cache_entry);
    std::shared_ptr<PythonFunctionRuntime> pool;
    {
        std::scoped_lock lock(_pools_mutex);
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
        // Active draining checks run first, followed by historical dropped-function lookup.
        if (package_cache_entry && UserFunctionCache::is_pending_deletion(*package_cache_entry)) {
            return ResultError(Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python UDF function {} is being deleted", meta.id));
        }
        if (auto dit = _dropped_functions.find(meta.id); dit != _dropped_functions.end()) {
            if (!dit->second.expired()) {
                return ResultError(Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                        "Python UDF function {} is being deleted", meta.id));
            }
            return ResultError(Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python UDF function {} was dropped", meta.id));
        }
        auto& slot = _process_pools[meta.id];
        if (!slot) {
            slot = std::make_shared<PythonFunctionRuntime>(meta, version,
                                                           std::move(package_cache_entry), _quota);
            _start_health_check_thread();
        }
        pool = slot;
    }
    if (load_module) {
        RETURN_IF_ERROR_RESULT(pool->load_module_if_unloaded(meta, UserFunctionCache::instance()));
    }
    return pool;
}

std::vector<std::shared_ptr<PythonFunctionRuntime>> PythonServerManager::_snapshot_process_pools(
        bool include_dropped) {
    std::scoped_lock lock(_pools_mutex);
    std::vector<std::shared_ptr<PythonFunctionRuntime>> snapshot;
    snapshot.reserve(_process_pools.size() + (include_dropped ? _dropped_functions.size() : 0));
    for (const auto& [function_id, pool] : _process_pools) {
        snapshot.emplace_back(pool);
    }
    if (include_dropped) {
        for (const auto& [function_id, weak_pool] : _dropped_functions) {
            if (auto pool = weak_pool.lock()) {
                snapshot.emplace_back(std::move(pool));
            }
        }
    }
    return snapshot;
}

template <typename ClientType>
Status PythonServerManager::get_client(const PythonUDFMeta& func_meta, const PythonVersion& version,
                                       std::shared_ptr<ClientType>* client,
                                       const std::shared_ptr<arrow::Schema>& data_schema,
                                       std::shared_ptr<UserFunctionCacheEntry> package_cache_entry,
                                       const std::function<bool()>& cancel_checker) {
    auto runtime = DORIS_TRY(get_runtime(func_meta, version, std::move(package_cache_entry)));
    return get_client(runtime, func_meta, client, data_schema, cancel_checker);
}

template <typename ClientType>
Status PythonServerManager::get_client(const std::shared_ptr<PythonFunctionRuntime>& runtime,
                                       const PythonUDFMeta& func_meta,
                                       std::shared_ptr<ClientType>* client,
                                       const std::shared_ptr<arrow::Schema>& data_schema,
                                       const std::function<bool()>& cancel_checker) {
    if (!runtime) {
        return Status::InternalError("Python function runtime is null");
    }
    if (runtime->is_stopped()) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>("Python process pool has stopped");
    }
    if (_shutdown_flag.load(std::memory_order_acquire)) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python server manager is shutting down");
    }
    return runtime->create_client(
            func_meta, client, data_schema,
            [this](const PythonFunctionRuntime* requester,
                   std::chrono::steady_clock::time_point deadline) {
                return _acquire_slot_for_cold_start(requester, deadline);
            },
            cancel_checker);
}

bool PythonServerManager::_evict_one_idle_pool_process(const PythonFunctionRuntime* exclude) {
    std::vector<std::shared_ptr<PythonFunctionRuntime>> pools = _snapshot_process_pools();
    struct Candidate {
        std::shared_ptr<PythonFunctionRuntime> pool;
        PythonFunctionRuntime::EvictionCandidate info;
    };
    std::vector<Candidate> candidates;
    candidates.reserve(pools.size());
    for (auto& pool : pools) {
        if (!pool || pool.get() == exclude) {
            continue;
        }
        auto info = pool->get_eviction_info();
        if (!info.has_idle) {
            continue;
        }
        candidates.push_back(Candidate {std::move(pool), info});
    }
    if (candidates.empty()) {
        return false;
    }
    std::sort(candidates.begin(), candidates.end(), [](const Candidate& a, const Candidate& b) {
        if (a.info.is_resident != b.info.is_resident) {
            return !a.info.is_resident;
        }
        return a.info.oldest_idle_since < b.info.oldest_idle_since;
    });
    int64_t evicted_fid = -1;
    bool evicted = false;
    for (const auto& candidate : candidates) {
        if (candidate.pool->evict_one_idle_process()) {
            evicted_fid = candidate.pool->function_id();
            evicted = true;
            break;
        }
    }
    // Release local shared_ptr snapshots before checking use_count() == 1 on eviction.
    candidates.clear();
    pools.clear();
    if (evicted) {
        _evict_empty_runtime(evicted_fid);
    }
    return evicted;
}

Result<ProcessPermit> PythonServerManager::_acquire_slot_for_cold_start(
        const PythonFunctionRuntime* requester, std::chrono::steady_clock::time_point deadline) {
    if (_shutdown_flag.load(std::memory_order_acquire) || requester->is_stopped()) {
        return ResultError(Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python server manager is shutting down"));
    }

    if (auto permit = _quota->try_acquire()) {
        return std::move(*permit);
    }

    // Reclaim any dead processes across active/dropped pools before resorting to eviction.
    _cleanup_dead_processes();
    if (auto permit = _quota->try_acquire()) {
        return std::move(*permit);
    }

    bool allow_evict_past_stopping = false;
    std::optional<std::chrono::steady_clock::time_point> stopping_stall_since;
    size_t last_seen_used = 0;

    while (!_shutdown_flag.load(std::memory_order_acquire) && !requester->is_stopped()) {
        if (auto permit = _quota->try_acquire()) {
            return std::move(*permit);
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            break;
        }

        if (_quota->needs_more_eviction() || allow_evict_past_stopping) {
            allow_evict_past_stopping = false;
            if (_evict_one_idle_pool_process(requester)) {
                stopping_stall_since.reset();
                if (auto permit = _quota->try_acquire()) {
                    return std::move(*permit);
                }
                continue;
            }
        }

        const size_t used_before_wait = _quota->used();
        if (!stopping_stall_since.has_value() || used_before_wait != last_seen_used) {
            last_seen_used = used_before_wait;
            stopping_stall_since = now;
        }

#ifdef BE_TEST
        TEST_SYNC_POINT_CALLBACK("PythonServerManager::_acquire_slot_for_cold_start:before_wait");
#endif
        const auto wait_until = std::min(deadline, now + std::chrono::milliseconds(50));
        std::optional<ProcessPermit> permit;
        const auto wait_res = _quota->try_acquire_or_wait(wait_until, &permit);
        if (wait_res == ProcessQuota::WaitResult::ACQUIRED && permit.has_value()) {
            return std::move(*permit);
        }
        if (wait_res == ProcessQuota::WaitResult::CLOSED) {
            return ResultError(Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                    "Python server manager is shutting down"));
        }
        if (wait_res == ProcessQuota::WaitResult::FULL_NO_STOPPING) {
            // A stopping child may have exited and another caller took its slot before wait.
            if (_evict_one_idle_pool_process(requester)) {
                if (auto immediate = _quota->try_acquire()) {
                    return std::move(*immediate);
                }
                continue;
            }
            // Auto-suspend or another caller may have started detaching the idle worker concurrently;
            // recheck under the quota lock before giving up.
            const auto recheck_res =
                    _quota->try_acquire_or_wait(std::chrono::steady_clock::time_point {}, &permit);
            if (recheck_res == ProcessQuota::WaitResult::ACQUIRED && permit.has_value()) {
                return std::move(*permit);
            }
            if (recheck_res == ProcessQuota::WaitResult::CLOSED) {
                return ResultError(Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                        "Python server manager is shutting down"));
            }
            if (recheck_res == ProcessQuota::WaitResult::FULL_NO_STOPPING) {
                break;
            }
            continue;
        }

        const auto after_wait = std::chrono::steady_clock::now();
        const size_t used_after_wait = _quota->used();
        if (used_after_wait < last_seen_used) {
            last_seen_used = used_after_wait;
            stopping_stall_since = after_wait;
        } else if (stopping_stall_since.has_value() &&
                   after_wait - *stopping_stall_since >= STOPPING_WAIT_EVICT_GRACE) {
            // Bound wait on a wedged stopping child when another evictable idle worker exists.
            allow_evict_past_stopping = true;
        }
    }

    return ResultError(Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
            "Python process limit ({}) reached; all active Python UDF pools are busy",
            _quota->limit()));
}

void PythonServerManager::_evict_empty_runtime(int64_t function_id) {
    std::shared_ptr<PythonFunctionRuntime> evicted;
    {
        std::scoped_lock lock(_pools_mutex);
        auto iter = _process_pools.find(function_id);
        if (iter == _process_pools.end()) {
            return;
        }
        if (!iter->second || (iter->second.use_count() == 1 && iter->second->is_empty())) {
            evicted = std::move(iter->second);
            _process_pools.erase(iter);
        }
    }
}

void PythonServerManager::_evict_empty_runtimes() {
    std::vector<std::shared_ptr<PythonFunctionRuntime>> evicted;
    {
        std::scoped_lock lock(_pools_mutex);
        for (auto iter = _process_pools.begin(); iter != _process_pools.end();) {
            if (!iter->second || (iter->second.use_count() == 1 && iter->second->is_empty())) {
                evicted.emplace_back(std::move(iter->second));
                iter = _process_pools.erase(iter);
            } else {
                ++iter;
            }
        }
    }
}

void PythonServerManager::_cleanup_dead_processes() {
    for (const auto& pool : _snapshot_process_pools(/*include_dropped=*/true)) {
        if (pool) {
            pool->cleanup_dead_processes();
        }
    }
    _evict_empty_runtimes();
}

void PythonServerManager::_reclaim_idle_pools() {
    for (const auto& pool : _snapshot_process_pools(/*include_dropped=*/false)) {
        if (pool) {
            pool->suspend_expired_processes();
        }
    }
    _evict_empty_runtimes();
}

#ifdef BE_TEST
void PythonServerManager::_reclaim_idle_pools(std::chrono::steady_clock::time_point now) {
    for (const auto& pool : _snapshot_process_pools(/*include_dropped=*/false)) {
        if (pool) {
            pool->suspend_expired_processes_for_test(now);
        }
    }
    _evict_empty_runtimes();
}
#endif

void PythonServerManager::_reconcile_quota_limit() {
    while (!_shutdown_flag.load(std::memory_order_acquire) &&
           _quota->is_over_limit_excluding_stopping()) {
        if (!_evict_one_idle_pool_process(nullptr)) {
            break;
        }
    }
}

void PythonServerManager::_refresh_memory_stats() {
    int64_t total_rss = 0;
    for (const auto& pool : _snapshot_process_pools(/*include_dropped=*/true)) {
        if (pool) {
            total_rss += pool->collect_rss_bytes();
        }
    }
    _mem_tracker.set_consumption(total_rss);
    LOG(INFO) << _mem_tracker.log_usage();

    int64_t memory_limit_bytes = 0;
    {
        std::scoped_lock lock(*config::get_mutable_string_config_lock());
        memory_limit_bytes = config::python_udf_processes_memory_limit_bytes;
    }
    if (memory_limit_bytes > 0 && total_rss > memory_limit_bytes) {
        LOG(WARNING) << "Python UDF process memory usage exceeds limit: rss_bytes=" << total_rss
                     << ", limit_bytes=" << memory_limit_bytes;
    }
}

void PythonServerManager::_start_health_check_thread() {
    std::scoped_lock lock(_health_check_mutex);
    if (_health_check_thread || _shutdown_flag.load(std::memory_order_acquire)) {
        return;
    }

    LOG(INFO) << "Starting Python process monitor";

    _health_check_thread = std::make_unique<std::thread>([this]() {
        auto health_check_interval = std::chrono::milliseconds(30000);
#ifdef BE_TEST
        TEST_SYNC_POINT_CALLBACK("PythonServerManager::_start_health_check_thread:interval",
                                 &health_check_interval);
#endif
        while (!_shutdown_flag.load(std::memory_order_acquire)) {
            {
                std::unique_lock<std::mutex> lock(_health_check_mutex);
                _health_check_cv.wait_for(lock, health_check_interval, [this]() {
                    return _shutdown_flag.load(std::memory_order_acquire);
                });
            }

            if (_shutdown_flag.load(std::memory_order_acquire)) {
                break;
            }

            _cleanup_dead_processes();
            _reclaim_idle_pools();
            _reconcile_quota_limit();
            _refresh_memory_stats();
        }

        LOG(INFO) << "Python process health check thread exiting";
    });
}

void PythonServerManager::drop_function(int64_t function_id) {
    if (function_id <= 0) {
        return;
    }
    std::shared_ptr<PythonFunctionRuntime> pool;
    bool should_purge_now = false;
    {
        std::scoped_lock lock(_pools_mutex);
        auto iter = _process_pools.find(function_id);
        if (iter != _process_pools.end()) {
            _dropped_functions[function_id] = iter->second;
            _dropped_order.push_back(function_id);
            pool = std::move(iter->second);
            _process_pools.erase(iter);
        } else if (_dropped_functions.contains(function_id)) {
            return;
        } else {
            _dropped_functions.emplace(function_id, std::weak_ptr<PythonFunctionRuntime> {});
            _dropped_order.push_back(function_id);
            should_purge_now = true;
        }
        const size_t limit = _dropped_order.size();
        for (size_t scanned = 0;
             _dropped_functions.size() > MAX_DROPPED_FUNCTIONS && scanned < limit; ++scanned) {
            const int64_t oldest_id = _dropped_order.front();
            _dropped_order.pop_front();
            auto dit = _dropped_functions.find(oldest_id);
            if (dit == _dropped_functions.end()) {
                continue;
            }
            if (dit->second.expired()) {
                _dropped_functions.erase(dit);
            } else {
                _dropped_order.push_back(oldest_id);
            }
        }
    }
    if (pool) {
        pool->retire();
        if (pool->has_packages()) {
            PythonPackageManager::instance().cancel_install(function_id);
        }
    } else if (should_purge_now) {
        PythonPackageManager::instance().purge(function_id);
    }
}

void PythonServerManager::shutdown() {
#ifdef BE_TEST
    TEST_SYNC_POINT_CALLBACK("PythonServerManager::shutdown:enter");
#endif
    std::call_once(_shutdown_once, [this]() {
        _shutdown_flag.store(true, std::memory_order_release);
        _quota->close();
#ifdef BE_TEST
        TEST_SYNC_POINT_CALLBACK("PythonServerManager::shutdown:after_quota_close");
#endif

        std::vector<std::shared_ptr<PythonFunctionRuntime>> pools_to_shutdown =
                _snapshot_process_pools(/*include_dropped=*/true);

        for (const auto& pool : pools_to_shutdown) {
            if (pool) {
                pool->stop_and_detach_for_shutdown();
            }
        }

        {
            std::scoped_lock lock(_pools_mutex);
            _process_pools.clear();
            _dropped_functions.clear();
            _dropped_order.clear();
        }

        std::unique_ptr<std::thread> health_check_thread;
        {
            std::scoped_lock lock(_health_check_mutex);
            health_check_thread = std::move(_health_check_thread);
        }
        _health_check_cv.notify_one();
        if (health_check_thread && health_check_thread->joinable()) {
            health_check_thread->join();
        }
        if (this == &PythonServerManager::instance()) {
            PythonPackageManager::instance().shutdown();
        }
    });
}

// Explicit template instantiation for UDF, UDAF and UDTF clients
template Status PythonFunctionRuntime::create_client<PythonUDFClient>(
        const PythonUDFMeta&, std::shared_ptr<PythonUDFClient>*,
        const std::shared_ptr<arrow::Schema>&, const ColdStartSlotAcquirer&,
        const std::function<bool()>&);

template Status PythonFunctionRuntime::create_client<PythonUDAFClient>(
        const PythonUDFMeta&, std::shared_ptr<PythonUDAFClient>*,
        const std::shared_ptr<arrow::Schema>&, const ColdStartSlotAcquirer&,
        const std::function<bool()>&);

template Status PythonFunctionRuntime::create_client<PythonUDTFClient>(
        const PythonUDFMeta&, std::shared_ptr<PythonUDTFClient>*,
        const std::shared_ptr<arrow::Schema>&, const ColdStartSlotAcquirer&,
        const std::function<bool()>&);

template Status PythonServerManager::get_client<PythonUDFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>,
        const std::function<bool()>&);

template Status PythonServerManager::get_client<PythonUDAFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDAFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>,
        const std::function<bool()>&);

template Status PythonServerManager::get_client<PythonUDTFClient>(
        const PythonUDFMeta&, const PythonVersion&, std::shared_ptr<PythonUDTFClient>*,
        const std::shared_ptr<arrow::Schema>&, std::shared_ptr<UserFunctionCacheEntry>,
        const std::function<bool()>&);

template Status PythonServerManager::get_client<PythonUDFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDFClient>*, const std::shared_ptr<arrow::Schema>&,
        const std::function<bool()>&);

template Status PythonServerManager::get_client<PythonUDAFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDAFClient>*, const std::shared_ptr<arrow::Schema>&,
        const std::function<bool()>&);

template Status PythonServerManager::get_client<PythonUDTFClient>(
        const std::shared_ptr<PythonFunctionRuntime>&, const PythonUDFMeta&,
        std::shared_ptr<PythonUDTFClient>*, const std::shared_ptr<arrow::Schema>&,
        const std::function<bool()>&);

} // namespace doris
