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

#include <boost/process.hpp>
#include <chrono>
#include <cstdlib>
#include <memory>

#include "common/status.h"
#include "udf/python/python_env.h"

namespace doris {

struct UserFunctionCacheEntry;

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

class PythonUDFProcess;

using ProcessPtr = std::shared_ptr<PythonUDFProcess>;

class PythonUDFProcess {
public:
    static Status create(const PythonVersion& version, ProcessPtr* process);

    PythonUDFProcess(boost::process::child child, boost::process::ipstream output_stream)
            : _is_shutdown(false),
              _child_pid(child.id()),
              _uri(get_unix_socket_path(_child_pid)),
              _unix_socket_file_path(get_unix_socket_file_path(_child_pid)),
              _child(std::move(child)),
              _output_stream(std::move(output_stream)) {}

    ~PythonUDFProcess() { shutdown(); }

    std::string get_uri() const { return _uri; }

    const std::string& get_socket_file_path() const { return _unix_socket_file_path; }

    bool is_shutdown() const { return _is_shutdown; }

    bool is_alive() const { return !_is_shutdown && _child.running(); }

    void remove_unix_socket();

    void shutdown();

    enum class ChildExitWaitResult { EXITED, ALREADY_REAPED, TIMEOUT, ERROR };

    static ChildExitWaitResult wait_child_exit(pid_t pid, std::chrono::milliseconds timeout,
                                               int* exit_status);

    // Hand off a killed child that could not be reaped synchronously. The background reaper keeps
    // waitpid ownership so a later child exit will not become a zombie under BE.
    static void enqueue_child_for_reap(pid_t pid);

    std::string to_string() const;

    pid_t get_child_pid() const { return _child_pid; }

    void set_package_cache_entry(std::shared_ptr<UserFunctionCacheEntry> entry) {
        _package_cache_entry = std::move(entry);
    }

    bool operator==(const PythonUDFProcess& other) const { return _child_pid == other._child_pid; }

    bool operator!=(const PythonUDFProcess& other) const { return !(*this == other); }

#ifdef BE_TEST
    void set_uri_for_test(std::string uri) { _uri = std::move(uri); }

    static bool wait_background_reaped_for_test(pid_t pid, std::chrono::milliseconds timeout);

    // The calling thread's next `count` waits for a child report a timeout without waiting.
    static void force_child_exit_timeouts_for_test(int count);
#endif

private:
    constexpr static size_t MAX_ACCUMULATED_LOG_SIZE = 65536;

    // Keep package files available for lazy imports until this process is destroyed.
    std::shared_ptr<UserFunctionCacheEntry> _package_cache_entry;
    bool _is_shutdown {false};
    pid_t _child_pid;
    std::string _uri;
    std::string _unix_socket_file_path;
    mutable boost::process::child _child;
    boost::process::ipstream _output_stream;
    std::string _accumulated_log;
};

} // namespace doris
