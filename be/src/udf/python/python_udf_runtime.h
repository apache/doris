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

#include <unistd.h>

#include <atomic>
#include <boost/process.hpp>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <optional>

#include "common/status.h"
#include "udf/python/python_env.h"

namespace doris {

struct UserFunctionCacheEntry;
class ProcessQuota;

static const char* UNIX_SOCKET_PREFIX = "grpc+unix://";
// Use /tmp directory for Unix socket to avoid path length limit (max 107 chars)
static const char* BASE_UNIX_SOCKET_PATH_TEMPLATE = "/tmp/doris_python_udf";
static const char* UNIX_SOCKET_PATH_TEMPLATE = "{}_{}.sock";
static const char* FLIGHT_SERVER_PATH_TEMPLATE = "{}/plugins/python_udf/{}";
static const char* FLIGHT_SERVER_FILENAME = "python_server.py";

inline std::string get_base_unix_socket_file_path() {
#ifdef BE_TEST
    // Parallel workers own this short directory. Include the test process's PID so a stale
    // marker from an earlier batch cannot advertise readiness for a reused child PID.
    if (const char* dir = std::getenv("DORIS_BE_UT_PYTHON_SOCKET_DIR")) {
        return fmt::format("{}/doris_python_udf_{}", dir, getpid());
    }
#endif
    return BASE_UNIX_SOCKET_PATH_TEMPLATE;
}

inline std::string get_base_unix_socket_path() {
    return fmt::format("{}{}", UNIX_SOCKET_PREFIX, get_base_unix_socket_file_path());
}

inline std::string get_unix_socket_path(pid_t child_pid) {
    return fmt::format(UNIX_SOCKET_PATH_TEMPLATE, get_base_unix_socket_path(), child_pid);
}

inline std::string get_unix_socket_file_path(pid_t child_pid) {
    return fmt::format(UNIX_SOCKET_PATH_TEMPLATE, get_base_unix_socket_file_path(), child_pid);
}

inline std::string get_fight_server_path() {
    return fmt::format(FLIGHT_SERVER_PATH_TEMPLATE, std::getenv("DORIS_HOME"),
                       FLIGHT_SERVER_FILENAME);
}

// Move-only RAII token representing a single physical Python process slot in ProcessQuota.
class ProcessPermit {
public:
    ProcessPermit() = default;
    ProcessPermit(ProcessPermit&& other) noexcept
            : _quota(std::move(other._quota)), _stopping(other._stopping) {
        other._stopping = false;
    }
    ProcessPermit& operator=(ProcessPermit&& other) noexcept {
        if (this != &other) {
            reset();
            _quota = std::move(other._quota);
            _stopping = other._stopping;
            other._stopping = false;
        }
        return *this;
    }
    ProcessPermit(const ProcessPermit&) = delete;
    ProcessPermit& operator=(const ProcessPermit&) = delete;
    ~ProcessPermit() { reset(); }

    void mark_stopping();
    void reset();
    explicit operator bool() const { return _quota != nullptr; }

private:
    friend class ProcessQuota;
    explicit ProcessPermit(std::shared_ptr<ProcessQuota> quota) : _quota(std::move(quota)) {}

    std::shared_ptr<ProcessQuota> _quota;
    bool _stopping = false;
};

// BE-wide Python process slot ledger synchronized with config::max_python_process_num.
class ProcessQuota : public std::enable_shared_from_this<ProcessQuota> {
public:
    enum class WaitResult { ACQUIRED, CLOSED, FULL_NO_STOPPING, RETRY };

    static std::shared_ptr<ProcessQuota> create();

    std::optional<ProcessPermit> try_acquire();
    WaitResult try_acquire_or_wait(std::chrono::steady_clock::time_point wait_until,
                                   std::optional<ProcessPermit>* out_permit);

    bool needs_more_eviction() const;
    bool is_over_limit_excluding_stopping() const;
    bool is_closed() const;
    void close();

    size_t used() const;
    size_t stopping() const;
    size_t limit() const;

private:
    friend class ProcessPermit;
    friend void update_all_process_quotas(int32_t raw_limit);

    ProcessQuota() = default;

    static size_t _parse_limit(int32_t raw_limit);
    void _update_limit(int32_t raw_limit);
    void _inc_stopping();
    void _release(bool was_stopping);

    mutable std::mutex _mutex;
    std::condition_variable _cv;
    size_t _limit = 1;
    size_t _used = 0;
    size_t _stopping = 0;
    bool _closed = false;
};

class PythonUDFProcess;

using ProcessPtr = std::shared_ptr<PythonUDFProcess>;

class PythonUDFProcess {
public:
    static Status create(const PythonVersion& version, ProcessPermit permit, ProcessPtr* process,
                         const std::string& package_dir = "");

    PythonUDFProcess(boost::process::child child, boost::process::ipstream output_stream,
                     ProcessPermit permit = {})
            : _is_shutdown(false),
              _child_pid(child.id()),
              _uri(get_unix_socket_path(_child_pid)),
              _unix_socket_file_path(get_unix_socket_file_path(_child_pid)),
              _quota_permit(std::move(permit)),
              _child(std::move(child)),
              _output_stream(std::move(output_stream)) {}

    ~PythonUDFProcess() { shutdown(); }

    std::string get_uri() const { return _uri; }

    const std::string& get_socket_file_path() const { return _unix_socket_file_path; }

    bool is_shutdown() const { return _is_shutdown.load(std::memory_order_acquire); }

    bool is_alive() const;

    void mark_stopping();

    void remove_unix_socket() const;

    void shutdown();

    enum class ChildExitWaitResult { EXITED, ALREADY_REAPED, TIMEOUT, ERROR };

    static ChildExitWaitResult wait_child_exit(pid_t pid, std::chrono::milliseconds timeout,
                                               int* exit_status);

    // Hand off a killed child that could not be reaped synchronously. The background reaper keeps
    // waitpid ownership (and any attached ProcessPermit) until the child exits.
    static void enqueue_child_for_reap(pid_t pid, ProcessPermit permit = {});

    std::string to_string() const;

    pid_t get_child_pid() const { return _child_pid; }

    void set_package_cache_entry(std::shared_ptr<UserFunctionCacheEntry> entry) {
        _package_cache_entry = std::move(entry);
    }

    bool operator==(const PythonUDFProcess& other) const { return _child_pid == other._child_pid; }

    bool operator!=(const PythonUDFProcess& other) const { return !(*this == other); }

#ifdef BE_TEST
    void set_uri_for_test(std::string uri) { _uri = std::move(uri); }

    void set_quota_permit_for_test(ProcessPermit permit) {
        std::scoped_lock lock(_process_mutex);
        _quota_permit = std::move(permit);
    }

    static bool wait_background_reaped_for_test(pid_t pid, std::chrono::milliseconds timeout);

    // The calling thread's next `count` waits for a child report a timeout without waiting.
    static void force_child_exit_timeouts_for_test(int count);
#endif

private:
    constexpr static size_t MAX_ACCUMULATED_LOG_SIZE = 65536;

    // Keep package files available for lazy imports until this process is destroyed.
    std::shared_ptr<UserFunctionCacheEntry> _package_cache_entry;

    mutable std::mutex _process_mutex;
    std::condition_variable _shutdown_cv;
    bool _shutdown_in_progress {false};
    mutable std::atomic<bool> _is_shutdown {false};
    pid_t _child_pid;
    std::string _uri;
    std::string _unix_socket_file_path;
    // Declared before _child so reverse destruction closes _child before freeing _quota_permit.
    mutable ProcessPermit _quota_permit;
    mutable boost::process::child _child;
    mutable boost::process::ipstream _output_stream;
    std::string _accumulated_log;
};

} // namespace doris
