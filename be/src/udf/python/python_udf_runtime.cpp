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

#include "udf/python/python_udf_runtime.h"

#include <butil/fd_utility.h>
#include <signal.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <boost/process.hpp>
#include <boost/process/extend.hpp>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <thread>
#include <vector>

#include "common/config.h"
#include "common/logging.h"
#include "cpp/sync_point.h"
#include "runtime/thread_context.h"
#include "util/cpu_info.h"

namespace doris {

#ifdef BE_TEST
static constexpr std::chrono::milliseconds PROCESS_START_TIMEOUT {500};
static constexpr std::chrono::milliseconds PROCESS_TERMINATE_TIMEOUT {100};
#else
static constexpr std::chrono::milliseconds PROCESS_START_TIMEOUT {5000};
static constexpr std::chrono::milliseconds PROCESS_TERMINATE_TIMEOUT {1000};
#endif
static constexpr std::chrono::milliseconds BACKGROUND_REAP_INTERVAL {1000};

namespace {

struct QuotaRegistry {
    std::mutex mutex;
    std::vector<std::weak_ptr<ProcessQuota>> quotas;
};

QuotaRegistry& quota_registry() {
    static auto* registry = new QuotaRegistry();
    return *registry;
}

} // namespace

void update_all_process_quotas(int32_t raw_limit) {
    auto& registry = quota_registry();
    std::vector<std::shared_ptr<ProcessQuota>> live_quotas;
    {
        std::scoped_lock lock(registry.mutex);
        std::erase_if(registry.quotas, [&live_quotas](const auto& wp) {
            if (auto sp = wp.lock()) {
                live_quotas.emplace_back(std::move(sp));
                return false;
            }
            return true;
        });
    }
    for (const auto& quota : live_quotas) {
        quota->_update_limit(raw_limit);
    }
}

namespace config {
DEFINE_ON_UPDATE(max_python_process_num,
                 [](int32_t /*old_val*/, int32_t new_val) { update_all_process_quotas(new_val); });
} // namespace config

void ProcessPermit::mark_stopping() {
    if (_quota && !_stopping) {
        _stopping = true;
        _quota->_inc_stopping();
    }
}

void ProcessPermit::reset() {
    if (_quota) {
        _quota->_release(_stopping);
        _quota.reset();
        _stopping = false;
    }
}

size_t ProcessQuota::_parse_limit(int32_t raw_limit) {
    if (raw_limit <= 0) {
        return static_cast<size_t>(std::max(1, CpuInfo::num_cores()));
    }
    return static_cast<size_t>(raw_limit);
}

std::shared_ptr<ProcessQuota> ProcessQuota::create() {
    auto quota = std::shared_ptr<ProcessQuota>(new ProcessQuota());
    // Acquire config lock first, initialize the unpublished quota, then register it.
    std::scoped_lock config_lock(*config::get_mutable_string_config_lock());
    quota->_limit = _parse_limit(config::max_python_process_num);
    std::scoped_lock registry_lock(quota_registry().mutex);
    auto& quotas = quota_registry().quotas;
    std::erase_if(quotas, [](const auto& wp) { return wp.expired(); });
    quotas.emplace_back(quota);
    return quota;
}

void ProcessQuota::_update_limit(int32_t raw_limit) {
    const size_t new_limit = _parse_limit(raw_limit);
    bool relaxed = false;
    {
        std::scoped_lock lock(_mutex);
        relaxed = new_limit > _limit;
        _limit = new_limit;
    }
    if (relaxed) {
        _cv.notify_all();
    }
}

void ProcessQuota::_inc_stopping() {
    std::scoped_lock lock(_mutex);
    ++_stopping;
}

void ProcessQuota::_release(bool was_stopping) {
    {
        std::scoped_lock lock(_mutex);
        DCHECK_GT(_used, 0);
        --_used;
        if (was_stopping) {
            DCHECK_GT(_stopping, 0);
            --_stopping;
        }
    }
    _cv.notify_all();
}

std::optional<ProcessPermit> ProcessQuota::try_acquire() {
    std::scoped_lock lock(_mutex);
    if (_closed || _used >= _limit) {
        return std::nullopt;
    }
    ++_used;
    return ProcessPermit(shared_from_this());
}

ProcessQuota::WaitResult ProcessQuota::try_acquire_or_wait(
        std::chrono::steady_clock::time_point wait_until,
        std::optional<ProcessPermit>* out_permit) {
    std::unique_lock<std::mutex> lock(_mutex);
    if (_closed) {
        return WaitResult::CLOSED;
    }
    if (_used < _limit) {
        ++_used;
        ProcessPermit acquired(shared_from_this());
        lock.unlock();
        *out_permit = std::move(acquired);
        return WaitResult::ACQUIRED;
    }
    if (_stopping == 0) {
        return WaitResult::FULL_NO_STOPPING;
    }
    if (wait_until > std::chrono::steady_clock::now()) {
        const size_t prev_used = _used;
        _cv.wait_until(lock, wait_until, [this, prev_used]() {
            return _closed || _used < _limit || _used < prev_used || _stopping == 0;
        });
    }
    return _closed ? WaitResult::CLOSED : WaitResult::RETRY;
}

bool ProcessQuota::needs_more_eviction() const {
    std::scoped_lock lock(_mutex);
    return _used > _stopping && (_used - _stopping >= _limit);
}

bool ProcessQuota::is_over_limit_excluding_stopping() const {
    std::scoped_lock lock(_mutex);
    return _used > _stopping && (_used - _stopping > _limit);
}

bool ProcessQuota::is_closed() const {
    std::scoped_lock lock(_mutex);
    return _closed;
}

void ProcessQuota::close() {
    {
        std::scoped_lock lock(_mutex);
        _closed = true;
    }
    _cv.notify_all();
}

size_t ProcessQuota::used() const {
    std::scoped_lock lock(_mutex);
    return _used;
}

size_t ProcessQuota::stopping() const {
    std::scoped_lock lock(_mutex);
    return _stopping;
}

size_t ProcessQuota::limit() const {
    std::scoped_lock lock(_mutex);
    return _limit;
}

Status PythonUDFProcess::create(const PythonVersion& version, ProcessPermit permit,
                                ProcessPtr* process) {
    std::vector<std::string> args = {"-u", get_fight_server_path(), get_base_unix_socket_path()};
    boost::process::environment env = boost::this_process::environment();
    boost::process::ipstream child_output;
    // Test synchronization precedes child creation so it cannot consume readiness timeout.
#ifdef BE_TEST
    TEST_SYNC_POINT_CALLBACK("PythonUDFProcess::create:before_process_start", &version);
#endif
    // The launch below does not report a failed exec. Check the interpreter first: when, for
    // example, its environment was deleted while the BE runs, the error has to name the missing
    // file, not only the socket file that never appears.
    const std::string& executable = version.get_executable_path();
    if (::access(executable.c_str(), X_OK) != 0) {
        return Status::InternalError("Failed to start Python UDF server: cannot execute {}: {}",
                                     executable, std::strerror(errno));
    }
    std::error_code fork_error;
    try {
        // By default the constructor learns whether exec succeeded by reading a pipe until every
        // copy of its write end is closed. Boost marks the pipe close-on-exec only after creating
        // it, so a process that another thread forks in between keeps a copy until it exits. For
        // example, a worker of function B forked at that moment blocks the launch of function A's
        // worker, and the queries that wait for it, for as long as B's worker lives.
        // ignore_error launches without the pipe; the bounded readiness wait below notices a
        // worker that did not start.
        boost::process::child c(
                executable, args, boost::process::std_out > child_output, boost::process::env = env,
                boost::process::ignore_error,
                boost::process::extend::on_fork_error =
                        [&fork_error](auto&, const std::error_code& ec) { fork_error = ec; },
                boost::process::on_exit([](int exit_code, const std::error_code& ec) {
                    if (ec) {
                        LOG(WARNING) << "Python UDF server exited with error: " << ec.message();
                    }
                }));
        // When fork() fails, for example with EAGAIN at the process limit, the pid is -1, and the
        // cleanup below would call kill(-1), which signals every process this user may signal.
        if (!c.valid()) {
            return Status::InternalError("Failed to start Python UDF server: fork failed: {}",
                                         fork_error.message());
        }

        // A child may start without creating its Flight socket; bound the readiness wait.
        pid_t child_pid = c.id();
        std::string expected_socket_path = get_unix_socket_file_path(child_pid);
        bool started_successfully = false;
        std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();

        while (std::chrono::steady_clock::now() - start < PROCESS_START_TIMEOUT) {
            struct stat buffer;
            if (stat(expected_socket_path.c_str(), &buffer) == 0) {
                started_successfully = true;
                break;
            }
            if (!c.running()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        if (!started_successfully) {
            int exit_status = 0;
            pid_t probe_ret = ::waitpid(child_pid, &exit_status, WNOHANG);
            while (probe_ret < 0 && errno == EINTR) {
                probe_ret = ::waitpid(child_pid, &exit_status, WNOHANG);
            }
            if (probe_ret == 0) {
                permit.mark_stopping();
                // Bound termination as well: boost::process::wait() can block indefinitely.
                ::kill(child_pid, SIGTERM);
                auto wait_result =
                        wait_child_exit(child_pid, PROCESS_TERMINATE_TIMEOUT, &exit_status);
                if (wait_result == ChildExitWaitResult::TIMEOUT ||
                    wait_result == ChildExitWaitResult::ERROR) {
                    LOG(WARNING) << "Python server start timeout and terminate timeout exceeded,"
                                 << " sending SIGKILL to pid=" << child_pid;
                    ::kill(child_pid, SIGKILL);
                    wait_result =
                            wait_child_exit(child_pid, PROCESS_TERMINATE_TIMEOUT, &exit_status);
                    if (wait_result == ChildExitWaitResult::TIMEOUT ||
                        wait_result == ChildExitWaitResult::ERROR) [[unlikely]] {
                        // Retain waitpid ownership and quota permit until the child exits.
                        enqueue_child_for_reap(child_pid, std::move(permit));
                        c.detach();
                        return Status::InternalError(
                                "Python server start failed: process did not exit after SIGKILL, "
                                "pid={}",
                                child_pid);
                    }
                }
            }
            c.detach();
            return Status::InternalError("Python server start failed: socket file not found at {}",
                                         expected_socket_path);
        }

        *process = std::make_shared<PythonUDFProcess>(std::move(c), std::move(child_output),
                                                      std::move(permit));
    } catch (const std::exception& e) {
        return Status::InternalError("Failed to start Python UDF server: {}", e.what());
    }
    return Status::OK();
}

#ifdef BE_TEST
// The waits that force_child_exit_timeouts_for_test() turns into timeouts are the calling
// thread's. The background reaper waits on a thread of its own for the pids it owns: with one
// count for the whole process, a pid an earlier test had left to the reaper made the reaper take
// a timeout forced for a test's own shutdown() or fork(), whose child then really exited.
static thread_local int forced_child_exit_timeouts = 0;

static bool consume_forced_child_exit_timeout() {
    if (forced_child_exit_timeouts == 0) {
        return false;
    }
    --forced_child_exit_timeouts;
    return true;
}
#endif

struct BackgroundChildReaper {
    struct ReapEntry {
        pid_t pid = -1;
        ProcessPermit permit;
    };

    std::mutex mutex;
    std::condition_variable cv;
    std::deque<ReapEntry> entries;
#ifdef BE_TEST
    std::deque<pid_t> reaped_pids;
#endif
    std::thread thread;
};

static BackgroundChildReaper& background_child_reaper() {
    static auto* reaper = new BackgroundChildReaper();
    return *reaper;
}

void PythonUDFProcess::enqueue_child_for_reap(pid_t pid, ProcessPermit permit) {
    if (pid <= 0) [[unlikely]] {
        return;
    }

    auto& reaper = background_child_reaper();
    {
        std::lock_guard<std::mutex> lock(reaper.mutex);
        auto it = std::find_if(reaper.entries.begin(), reaper.entries.end(),
                               [pid](const auto& entry) { return entry.pid == pid; });
        if (it != reaper.entries.end()) {
            if (!it->permit && permit) {
                it->permit = std::move(permit);
            }
            return;
        }
        reaper.entries.push_back(BackgroundChildReaper::ReapEntry {pid, std::move(permit)});
        if (!reaper.thread.joinable()) {
            // This thread only owns pids that were already SIGKILLed but could not be reaped within
            // the bounded shutdown wait. Such processes may be stuck in uninterruptible I/O; if they
            // exit later and nobody calls waitpid(), they stay as zombies under BE. Keep reaping them
            // asynchronously so foreground shutdown remains bounded without dropping wait ownership.
            reaper.thread = std::thread([]() {
                SCOPED_INIT_THREAD_CONTEXT();
                std::deque<BackgroundChildReaper::ReapEntry> pending_entries;
                while (true) {
                    auto& reaper_ref = background_child_reaper();
                    std::unique_lock<std::mutex> lock(reaper_ref.mutex);
                    if (pending_entries.empty()) {
                        reaper_ref.cv.wait(lock,
                                           [&reaper_ref]() { return !reaper_ref.entries.empty(); });
                    } else {
                        reaper_ref.cv.wait_for(lock, BACKGROUND_REAP_INTERVAL);
                    }
                    for (auto& entry : reaper_ref.entries) {
                        pending_entries.push_back(std::move(entry));
                    }
                    reaper_ref.entries.clear();
                    std::deque<BackgroundChildReaper::ReapEntry> batch;
                    batch.swap(pending_entries);
                    lock.unlock();

                    for (auto& entry : batch) {
                        int exit_status = 0;
                        auto wait_result = PythonUDFProcess::wait_child_exit(
                                entry.pid, std::chrono::milliseconds(0), &exit_status);
                        if (wait_result == ChildExitWaitResult::EXITED ||
                            wait_result == ChildExitWaitResult::ALREADY_REAPED) {
                            pid_t reaped_pid = entry.pid;
#ifdef BE_TEST
                            TEST_SYNC_POINT_CALLBACK(
                                    "PythonUDFProcess::background_reap:before_release",
                                    &reaped_pid);
#endif
                            LOG(INFO) << "Background reaped Python process pid=" << reaped_pid;
                            entry.permit.reset();
#ifdef BE_TEST
                            {
                                std::lock_guard<std::mutex> reaped_lock(reaper_ref.mutex);
                                reaper_ref.reaped_pids.push_back(reaped_pid);
                            }
                            reaper_ref.cv.notify_all();
#endif
                        } else if (wait_result == ChildExitWaitResult::TIMEOUT) {
                            pending_entries.push_back(std::move(entry));
                        } else {
                            LOG(WARNING)
                                    << "Background failed to reap Python process pid=" << entry.pid;
                        }
                    }
                }
            });
        }
    }
    reaper.cv.notify_one();
}

#ifdef BE_TEST
bool PythonUDFProcess::wait_background_reaped_for_test(pid_t pid,
                                                       std::chrono::milliseconds timeout) {
    auto& reaper = background_child_reaper();
    std::unique_lock<std::mutex> lock(reaper.mutex);
    return reaper.cv.wait_for(lock, timeout, [&reaper, pid]() {
        return std::find(reaper.reaped_pids.begin(), reaper.reaped_pids.end(), pid) !=
               reaper.reaped_pids.end();
    });
}

void PythonUDFProcess::force_child_exit_timeouts_for_test(int count) {
    forced_child_exit_timeouts = count;
}
#endif

PythonUDFProcess::ChildExitWaitResult PythonUDFProcess::wait_child_exit(
        pid_t pid, std::chrono::milliseconds timeout, int* exit_status) {
#ifdef BE_TEST
    if (consume_forced_child_exit_timeout()) {
        return ChildExitWaitResult::TIMEOUT;
    }
#endif
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (true) {
        pid_t ret = waitpid(pid, exit_status, WNOHANG);
        if (ret == pid) {
            return ChildExitWaitResult::EXITED;
        }
        if (ret < 0) {
            if (errno == EINTR) {
                // retry if interrupted
                continue;
            }
            // Another owner may already have observed the child exit through boost::process.
            if (errno == ECHILD) {
                return ChildExitWaitResult::ALREADY_REAPED;
            }
            LOG(WARNING) << "Failed to wait Python process pid=" << pid << ": " << strerror(errno);
            return ChildExitWaitResult::ERROR;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
            return ChildExitWaitResult::TIMEOUT;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

void PythonUDFProcess::mark_stopping() {
    std::scoped_lock lock(_process_mutex);
    if (!_is_shutdown.load(std::memory_order_acquire)) {
        _quota_permit.mark_stopping();
    }
}

bool PythonUDFProcess::is_alive() const {
    std::scoped_lock lock(_process_mutex);
    if (_is_shutdown.load(std::memory_order_acquire) || _shutdown_in_progress || !_child.valid()) {
        return false;
    }

    int exit_status = 0;
    while (true) {
        pid_t ret = ::waitpid(_child_pid, &exit_status, WNOHANG);
        if (ret == 0) {
            return true;
        }
        if (ret == _child_pid || (ret < 0 && errno == ECHILD)) {
            _child.detach();
            _output_stream.close();
            remove_unix_socket();
            _is_shutdown.store(true, std::memory_order_release);
            _quota_permit.reset();
            return false;
        }
        if (ret < 0 && errno == EINTR) {
            continue;
        }
        LOG(WARNING) << "Failed to probe Python process pid=" << _child_pid << ": "
                     << std::strerror(errno);
        return false;
    }
}

void PythonUDFProcess::remove_unix_socket() const {
    if (_uri.empty() || _unix_socket_file_path.empty()) return;

    if (unlink(_unix_socket_file_path.c_str()) == 0) {
        LOG(INFO) << "Successfully removed unix socket: " << _unix_socket_file_path;
        return;
    }

    if (errno == ENOENT) {
        // File does not exist, this is fine, no need to warn
        LOG(INFO) << "Unix socket not found (already removed): " << _uri;
    } else {
        LOG(WARNING) << "Failed to remove unix socket " << _uri << ": " << std::strerror(errno)
                     << " (errno=" << errno << ")";
    }
}

void PythonUDFProcess::shutdown() {
    std::unique_lock<std::mutex> lock(_process_mutex);
    if (!_child.valid() || _is_shutdown.load(std::memory_order_acquire)) {
        return;
    }
    if (_shutdown_in_progress) {
        _shutdown_cv.wait(lock, [this]() { return !_shutdown_in_progress; });
        return;
    }
    _shutdown_in_progress = true;
    _quota_permit.mark_stopping();
    const pid_t pid = _child_pid;

    int exit_status = 0;
    pid_t probe_ret = ::waitpid(pid, &exit_status, WNOHANG);
    while (probe_ret < 0 && errno == EINTR) {
        probe_ret = ::waitpid(pid, &exit_status, WNOHANG);
    }

    bool exited = (probe_ret == pid || (probe_ret < 0 && errno == ECHILD));
    bool status_available = (probe_ret == pid);
    bool already_reaped = (probe_ret < 0 && errno == ECHILD);

    if (!exited) {
        ::kill(pid, SIGTERM);
        lock.unlock();
        auto wait_result = wait_child_exit(pid, PROCESS_TERMINATE_TIMEOUT, &exit_status);
        exited = wait_result == ChildExitWaitResult::EXITED ||
                 wait_result == ChildExitWaitResult::ALREADY_REAPED;
        status_available = wait_result == ChildExitWaitResult::EXITED;
        already_reaped = wait_result == ChildExitWaitResult::ALREADY_REAPED;
        if (!exited) {
            LOG(WARNING) << "Python process did not terminate gracefully, sending SIGKILL, pid="
                         << pid;
            ::kill(pid, SIGKILL);
            wait_result = wait_child_exit(pid, PROCESS_TERMINATE_TIMEOUT, &exit_status);
            exited = wait_result == ChildExitWaitResult::EXITED ||
                     wait_result == ChildExitWaitResult::ALREADY_REAPED;
            status_available = wait_result == ChildExitWaitResult::EXITED;
            already_reaped = wait_result == ChildExitWaitResult::ALREADY_REAPED;
        }
        lock.lock();
    }

    _child.detach();
    _output_stream.close();
    remove_unix_socket();
    _is_shutdown.store(true, std::memory_order_release);
    _shutdown_in_progress = false;

    if (!exited) [[unlikely]] {
        LOG(WARNING) << "Python process did not exit after SIGKILL, enqueue background reap, pid="
                     << pid;
        enqueue_child_for_reap(pid, std::move(_quota_permit));
    } else {
        _quota_permit.reset();
        if (already_reaped) {
            LOG(INFO) << "Python process already reaped by another owner, pid=" << pid;
        } else if (!status_available) {
            LOG(INFO) << "Python process exited but exit status is unavailable, pid=" << pid;
        } else {
            if (WIFSIGNALED(exit_status)) {
                LOG(INFO) << "Python process was killed by signal " << WTERMSIG(exit_status);
            } else if (WIFEXITED(exit_status)) {
                LOG(INFO) << "Python process exited normally with code: "
                          << WEXITSTATUS(exit_status);
            } else {
                LOG(INFO) << "Python process exited";
            }
        }
    }
    _shutdown_cv.notify_all();
}

std::string PythonUDFProcess::to_string() const {
    return fmt::format(
            "PythonUDFProcess(child_pid={}, uri={}, "
            "unix_socket_file_path={}, is_shutdown={})",
            _child_pid, _uri, _unix_socket_file_path, is_shutdown());
}

} // namespace doris
