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
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <regex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/status.h"

namespace doris {

struct PythonVersion;
class ThreadPool;

class PythonPackageManager {
public:
    struct Options {
        int max_threads = 0;
        int max_queue_size = 64;
        std::chrono::seconds install_timeout {120};
    };

    PythonPackageManager();
    explicit PythonPackageManager(Options options);
    ~PythonPackageManager();

    static PythonPackageManager& instance();

    Status get_specific_package_versions(const PythonVersion& version,
                                         const std::vector<std::string>& packages,
                                         std::vector<std::string>* specific_packages);
    Status install_if_needed(int64_t function_id, const PythonVersion& version,
                             const std::vector<std::string>& packages,
                             const std::function<bool()>& cancel_checker, std::string* package_dir);
    void cancel_install(int64_t function_id) noexcept { _cancel_entry(function_id, false); }
    void purge(int64_t function_id) noexcept { _cancel_entry(function_id, true); }
    void shutdown();

#ifdef BE_TEST
    void set_install_timeout_for_test(std::chrono::seconds timeout) {
        _install_timeout_sec.store(timeout.count(), std::memory_order_relaxed);
    }
#endif

private:
    struct Entry;
    struct InstallAttempt;
    using TimePoint = std::chrono::steady_clock::time_point;

    void _install_packages(const std::shared_ptr<Entry>& entry,
                           const std::shared_ptr<InstallAttempt>& attempt) noexcept;
    void _finish_attempt(const std::shared_ptr<Entry>& entry,
                         const std::shared_ptr<InstallAttempt>& expected_attempt,
                         Status status) noexcept;
    Status _check_state(const Entry& entry, const std::function<bool()>& cancel_checker = {},
                        std::optional<TimePoint> deadline = std::nullopt) const;
    void _cancel_entry(int64_t function_id, bool purge_files) noexcept;
    void _try_purge_entry(const std::shared_ptr<Entry>& entry) noexcept;
    Status _validate_pin(const std::string& spec,
                         const std::map<std::string, std::string>* core_packages,
                         std::string_view python_version, bool* is_core) const;

    static Status _run_command(const PythonVersion& version, const std::vector<std::string>& args,
                               const std::string& log_file, TimePoint deadline,
                               const std::function<bool()>& interrupted);
    static std::string _function_dir(int64_t function_id);
    static void _remove_dir(const std::string& dir) noexcept;

    const int _max_threads;
    const int _max_queue_size;
    std::atomic<int64_t> _install_timeout_sec;
    const std::regex _pin_regex {
            R"(^([A-Za-z0-9][A-Za-z0-9_.-]*)==([A-Za-z0-9][A-Za-z0-9_.+!-]*)$)"};
    const std::regex _sep_regex {"[-_.]+"};
    std::atomic<int> _active_resolvers {0};
    std::mutex _core_packages_mutex;
    std::unordered_map<std::string, std::map<std::string, std::string>> _core_packages_by_exe;
    std::mutex _entries_mutex;
    std::unordered_map<int64_t, std::shared_ptr<Entry>> _entries;
    std::mutex _pool_mutex;
    std::unique_ptr<ThreadPool> _install_pool;
    std::atomic<bool> _stopping {false};
    std::once_flag _shutdown_once;
};

} // namespace doris
