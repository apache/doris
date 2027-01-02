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

#include "udf/python/python_package_manager.h"

#include <fmt/format.h>
#include <rapidjson/document.h>
#include <sys/wait.h>

#include <algorithm>
#include <cctype>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>

#include "common/config.h"
#include "common/exception.h"
#include "cpp/sync_point.h"
#include "udf/python/python_env.h"
#include "udf/python/python_udf_runtime.h"
#include "util/cpu_info.h"
#include "util/defer_op.h"
#include "util/md5.h"
#include "util/threadpool.h"
#include "util/uid_util.h"

namespace doris {

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

constexpr auto RESOLVE_TIMEOUT = 30s;
constexpr int MAX_CONCURRENT_RESOLVERS = 2;
constexpr size_t MAX_PACKAGE_DECLARATIONS = 64;
constexpr size_t MAX_LOG_TAIL_BYTES = 8192;

struct PythonPackageManager::InstallAttempt {
    const TimePoint enqueued_at;
    const TimePoint deadline;
    const std::vector<std::string> install_packages;
    const std::string digest;
    const std::string manifest;
    std::condition_variable cv;
    bool finished = false;
    Status status;

    InstallAttempt(std::chrono::seconds timeout, std::vector<std::string> pkgs, std::string dig,
                   std::string man)
            : enqueued_at(Clock::now()),
              deadline(enqueued_at + timeout),
              install_packages(std::move(pkgs)),
              digest(std::move(dig)),
              manifest(std::move(man)) {}
};

struct PythonPackageManager::Entry {
    std::mutex mutex;
    const int64_t function_id;
    const std::string root;
    const PythonVersion version;
    std::string package_dir;
    bool ready = false;
    std::atomic<bool> cancelled {false};
    bool purge_on_finish = false;
    size_t active_callers = 0;
    std::shared_ptr<InstallAttempt> current_attempt;

    Entry(int64_t id, std::string dir, PythonVersion ver)
            : function_id(id), root(std::move(dir)), version(std::move(ver)) {}
};

PythonPackageManager::PythonPackageManager() : PythonPackageManager(Options {}) {}

PythonPackageManager::PythonPackageManager(Options options)
        : _max_threads(options.max_threads > 0 ? options.max_threads
                                               : std::max(1, CpuInfo::num_cores() / 2)),
          _max_queue_size(options.max_queue_size),
          _install_timeout_sec(options.install_timeout.count()) {}

PythonPackageManager::~PythonPackageManager() {
    shutdown();
}

PythonPackageManager& PythonPackageManager::instance() {
    static PythonPackageManager manager;
    return manager;
}

Status PythonPackageManager::get_specific_package_versions(
        const PythonVersion& version, const std::vector<std::string>& packages,
        std::vector<std::string>* specific_packages) {
    const int active = ++_active_resolvers;
    Defer release([this] { --_active_resolvers; });
    if (active > MAX_CONCURRENT_RESOLVERS) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>("Python package resolver is busy");
    }
    if (packages.empty() || packages.size() > MAX_PACKAGE_DECLARATIONS) {
        return Status::InvalidArgument("Invalid Python package declarations");
    }

    const fs::path temp_dir = fs::absolute(fs::path(config::user_function_dir)).lexically_normal() /
                              "python_packages" / "tmp" / generate_uuid_string();
    if (std::error_code ec; !fs::create_directories(temp_dir, ec) && ec) {
        return Status::IOError("Failed to create temp directory {}: {}", temp_dir.string(),
                               ec.message());
    }
    Defer cleanup([&temp_dir]() noexcept { _remove_dir(temp_dir.string()); });

    const auto deadline = Clock::now() + RESOLVE_TIMEOUT;
    std::map<std::string, std::string> core_packages;
    bool have_core = false;
    {
        std::scoped_lock lock(_core_packages_mutex);
        if (auto iter = _core_packages_by_exe.find(version.executable_path);
            iter != _core_packages_by_exe.end()) {
            core_packages = iter->second;
            have_core = true;
        }
    }
    if (!have_core) {
        const fs::path versions_file = temp_dir / "versions";
        constexpr const char* PROBE =
                "import importlib.metadata as m, sys\n"
                "with open(sys.argv[1], 'w') as out:\n"
                "    for name in ('pip', 'numpy', 'pandas', 'pyarrow'):\n"
                "        try: print(name, m.version(name), file=out)\n"
                "        except m.PackageNotFoundError: pass\n";
        RETURN_IF_ERROR(_run_command(version, {"-c", PROBE, versions_file.string()},
                                     (temp_dir / "probe.log").string(), deadline, {}));
        std::ifstream in(versions_file);
        std::map<std::string, std::string> found;
        for (std::string name, ver; in >> name >> ver;) {
            found.emplace(std::move(name), std::move(ver));
        }
        if (!found.contains("pip") || std::atoi(found.at("pip").c_str()) < 23) {
            return Status::InvalidArgument("Python packages require pip >= 23.0");
        }
        found.erase("pip");
        std::scoped_lock lock(_core_packages_mutex);
        core_packages = _core_packages_by_exe.try_emplace(version.executable_path, std::move(found))
                                .first->second;
    }

    const fs::path constraints_file = temp_dir / "core_constraints.txt";
    const fs::path report_file = temp_dir / "report.json";
    {
        std::ofstream out(constraints_file);
        for (const auto& [name, ver] : core_packages) {
            out << name << "==" << ver << "\n";
        }
        if (!out) {
            return Status::IOError("Cannot write Python core constraints");
        }
    }

    std::vector<std::string> args {"-m", "pip", "install", "--dry-run", "--ignore-installed"};
    args.insert(args.end(), {"--only-binary=:all:", "--disable-pip-version-check", "--no-input"});
    args.insert(args.end(), {"--quiet", "--report", report_file.string()});
    args.insert(args.end(), {"-c", constraints_file.string(), "--"});
    args.insert(args.end(), packages.begin(), packages.end());
    RETURN_IF_ERROR(_run_command(version, args, (temp_dir / "resolve.log").string(), deadline, {}));

    std::ifstream input(report_file);
    std::string json {std::istreambuf_iterator<char>(input), {}};
    rapidjson::Document doc;
    doc.Parse(json.c_str());
    if (!doc.IsObject() || !doc.HasMember("version") || doc["version"] != "1" ||
        !doc.HasMember("install") || !doc["install"].IsArray() || doc["install"].Empty()) {
        return Status::InvalidArgument(
                "Expected pip >= 23.0 report version 1 with a nonempty install list");
    }

    std::vector<std::string> third_party_packages;
    for (const auto& item : doc["install"].GetArray()) {
        if (!item.IsObject() || !item.HasMember("metadata") || !item["metadata"].IsObject() ||
            !item["metadata"].HasMember("name") || !item["metadata"]["name"].IsString() ||
            !item["metadata"].HasMember("version") || !item["metadata"]["version"].IsString()) {
            return Status::InvalidArgument("Invalid pip report metadata");
        }
        std::string pin = fmt::format("{}=={}", item["metadata"]["name"].GetString(),
                                      item["metadata"]["version"].GetString());
        bool is_core = false;
        RETURN_IF_ERROR(_validate_pin(pin, &core_packages, version.full_version, &is_core));
        if (!is_core) {
            third_party_packages.push_back(std::move(pin));
        }
    }
    *specific_packages = std::move(third_party_packages);
    return Status::OK();
}

Status PythonPackageManager::install_if_needed(int64_t function_id, const PythonVersion& version,
                                               const std::vector<std::string>& packages,
                                               const std::function<bool()>& cancel_checker,
                                               std::string* package_dir) {
    package_dir->clear();
    if (packages.empty()) {
        return Status::OK();
    }
    Md5Digest md5;
    for (const auto& pkg : packages) {
        RETURN_IF_ERROR(_validate_pin(pkg, nullptr, {}, nullptr));
        md5.update(pkg.c_str(), pkg.size() + 1);
    }
    md5.digest();
    std::string digest = md5.hex();

    // Lock order is strictly _entries_mutex -> entry->mutex everywhere.
    std::shared_ptr<Entry> entry;
    std::shared_ptr<InstallAttempt> attempt;
    bool need_submit = false;
    {
        std::unique_lock map_lock(_entries_mutex);
        auto iter = _entries.find(function_id);
        entry = (iter != _entries.end())
                        ? iter->second
                        : std::make_shared<Entry>(function_id, _function_dir(function_id), version);
        std::scoped_lock entry_lock(entry->mutex);
        RETURN_IF_ERROR(_check_state(*entry, cancel_checker));
        if (iter == _entries.end()) {
            _entries.emplace(function_id, entry);
        }
        map_lock.unlock();

        if (entry->ready) {
            *package_dir = entry->package_dir;
            return Status::OK();
        }
        if (entry->current_attempt) {
            attempt = entry->current_attempt;
        } else {
            std::string manifest = fmt::format(
                    "format_version=1\npython_full_version={}\npython_executable={}\n"
                    "packages_digest={}\n",
                    entry->version.full_version, entry->version.executable_path, digest);
            const fs::path dest = fs::path(entry->root) / "packages";
            entry->package_dir = dest.string();
            std::ifstream mf(dest / ".doris_manifest", std::ios::binary);
            if (mf && std::string(std::istreambuf_iterator<char>(mf), {}) == manifest) {
                entry->ready = true;
                *package_dir = entry->package_dir;
                return Status::OK();
            }
            const auto timeout =
                    std::chrono::seconds(_install_timeout_sec.load(std::memory_order_relaxed));
            attempt = std::make_shared<InstallAttempt>(timeout, packages, std::move(digest),
                                                       std::move(manifest));
            entry->current_attempt = attempt;
            need_submit = true;
        }
        ++entry->active_callers;
    }

    Defer release_caller([this, &entry]() noexcept {
        {
            std::scoped_lock lock(entry->mutex);
            DCHECK_GT(entry->active_callers, 0);
            --entry->active_callers;
        }
        _try_purge_entry(entry);
    });

    if (need_submit) {
        Status submit_st = [this, &entry, &attempt]() -> Status {
            std::scoped_lock lock(_pool_mutex);
            if (_stopping.load()) {
                return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                        "Python package installer stopped");
            }
            if (!_install_pool) {
                RETURN_IF_ERROR(ThreadPoolBuilder("PythonPackageInstall")
                                        .set_min_threads(0)
                                        .set_max_threads(_max_threads)
                                        .set_max_queue_size(_max_queue_size)
                                        .build(&_install_pool));
            }
            return _install_pool->submit_func(
                    [this, entry, attempt] { _install_packages(entry, attempt); });
        }();
        if (!submit_st.ok()) {
            _finish_attempt(entry, attempt, submit_st);
            return submit_st;
        }
    }

    while (true) {
        std::unique_lock lock(entry->mutex);
        RETURN_IF_ERROR(_check_state(*entry, cancel_checker));
        if (attempt->finished) {
            RETURN_IF_ERROR(attempt->status);
            *package_dir = entry->package_dir;
            return Status::OK();
        }
        RETURN_IF_ERROR(_check_state(*entry, {}, attempt->deadline));
        attempt->cv.wait_until(lock, std::min(attempt->deadline, Clock::now() + 200ms));
    }
}

void PythonPackageManager::_install_packages(
        const std::shared_ptr<Entry>& entry,
        const std::shared_ptr<InstallAttempt>& attempt) noexcept {
    {
        std::scoped_lock lock(entry->mutex);
        if (entry->current_attempt != attempt || attempt->finished) {
            return;
        }
    }
    const auto start = Clock::now();
    Status status = Status::OK();
    Defer finish([&]() noexcept {
        auto info = fmt::format(
                "Python package install function_id={} python={} digest={} queue_ms={} "
                "install_ms={}",
                entry->function_id, entry->version.full_version, attempt->digest,
                (start - attempt->enqueued_at) / 1ms, (Clock::now() - start) / 1ms);
        if (!status.ok()) {
            status.prepend(info + " ");
        }
        LOG(INFO) << (status.ok() ? info : status.to_string());
        _finish_attempt(entry, attempt, std::move(status));
    });

    try {
        status = [&]() -> Status {
            RETURN_IF_ERROR(_check_state(*entry, {}, attempt->deadline));
            const fs::path root_dir(entry->root);
            const fs::path dest = root_dir / "packages";
            const fs::path staging = root_dir / ("packages.installing." + generate_uuid_string());
            Defer cleanup_staging([&staging]() noexcept { _remove_dir(staging.string()); });

            std::error_code ec;
            if (fs::remove_all(dest, ec); ec) {
                return Status::IOError("Failed to clear {}: {}", dest.string(), ec.message());
            }
            if (fs::create_directories(root_dir, ec); ec) {
                return Status::IOError("Failed to create {}: {}", entry->root, ec.message());
            }
            std::vector<std::string> args {"-m", "pip", "install",
                                           "--only-binary=:all:", "--no-deps"};
            args.insert(args.end(), {"--disable-pip-version-check", "--no-input"});
            args.insert(args.end(), {"--target", staging.string(), "--"});
            args.insert(args.end(), attempt->install_packages.begin(),
                        attempt->install_packages.end());
            RETURN_IF_ERROR(_run_command(
                    entry->version, args, (root_dir / "install.log").string(), attempt->deadline,
                    [this, &entry] { return _stopping.load() || entry->cancelled.load(); }));
            if (!(std::ofstream(staging / ".doris_manifest") << attempt->manifest)) {
                return Status::IOError("Failed to write Python package manifest");
            }
#ifdef BE_TEST
            TEST_SYNC_POINT_CALLBACK("PythonPackageManager::before_publish", &entry->function_id);
#endif
            std::scoped_lock lock(entry->mutex);
            RETURN_IF_ERROR(_check_state(*entry, {}, attempt->deadline));
            if (fs::rename(staging, dest, ec); ec) {
                return Status::IOError("Failed to publish {}: {}", dest.string(), ec.message());
            }
            entry->ready = true;
            return Status::OK();
        }();
    } catch (const doris::Exception& ex) {
        status = ex.to_status();
    } catch (const std::exception& ex) {
        status = Status::InternalError("Unexpected exception installing Python packages: {}",
                                       ex.what());
    } catch (...) {
        status = Status::InternalError("Unknown exception installing Python packages");
    }
}

void PythonPackageManager::_finish_attempt(const std::shared_ptr<Entry>& entry,
                                           const std::shared_ptr<InstallAttempt>& expected_attempt,
                                           Status status) noexcept {
    std::shared_ptr<InstallAttempt> finished_attempt;
    {
        std::scoped_lock lock(entry->mutex);
        if (entry->current_attempt &&
            (!expected_attempt || entry->current_attempt == expected_attempt)) {
            finished_attempt = std::move(entry->current_attempt);
            finished_attempt->status = std::move(status);
            finished_attempt->finished = true;
        }
    }
    if (finished_attempt) {
        finished_attempt->cv.notify_all();
        _try_purge_entry(entry);
    }
}

void PythonPackageManager::_cancel_entry(int64_t function_id, bool purge_files) noexcept {
    if (function_id <= 0) {
        return;
    }
    std::shared_ptr<Entry> entry;
    std::shared_ptr<InstallAttempt> attempt;
    {
        std::scoped_lock map_lock(_entries_mutex);
        if (auto iter = _entries.find(function_id); iter != _entries.end()) {
            entry = iter->second;
            std::scoped_lock entry_lock(entry->mutex);
            entry->cancelled = true;
            entry->purge_on_finish |= purge_files;
            attempt = entry->current_attempt;
        }
    }
    if (attempt) {
        attempt->cv.notify_all();
    }
    if (purge_files) {
        entry ? _try_purge_entry(entry) : _remove_dir(_function_dir(function_id));
    }
}

void PythonPackageManager::shutdown() {
    std::call_once(_shutdown_once, [this] {
        std::unique_ptr<ThreadPool> pool;
        {
            std::scoped_lock lock(_pool_mutex);
            _stopping = true;
            pool = std::move(_install_pool);
        }
        std::vector<std::shared_ptr<Entry>> entries;
        {
            std::scoped_lock lock(_entries_mutex);
            for (const auto& [id, entry] : _entries) {
                std::scoped_lock entry_lock(entry->mutex);
                entries.push_back(entry);
                if (entry->current_attempt) {
                    entry->current_attempt->cv.notify_all();
                }
            }
        }
        if (pool) {
            pool->shutdown();
        }
        for (const auto& entry : entries) {
            _finish_attempt(entry, nullptr,
                            Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                                    "Python package installer stopped"));
        }
    });
}

Status PythonPackageManager::_check_state(const Entry& entry,
                                          const std::function<bool()>& cancel_checker,
                                          std::optional<TimePoint> deadline) const {
    if (_stopping.load()) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>("Python package installer stopped");
    }
    if (entry.cancelled.load()) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>("Python function {} was dropped",
                                                             entry.function_id);
    }
    if (cancel_checker && cancel_checker()) {
        return Status::Cancelled("Cancelled waiting for Python packages for function {}",
                                 entry.function_id);
    }
    if (deadline && Clock::now() >= *deadline) {
        return Status::TimedOut("Timed out waiting for Python packages for function {}",
                                entry.function_id);
    }
    return Status::OK();
}

void PythonPackageManager::_try_purge_entry(const std::shared_ptr<Entry>& entry) noexcept {
    bool should_remove = false;
    {
        std::scoped_lock map_lock(_entries_mutex);
        std::scoped_lock entry_lock(entry->mutex);
        if (entry->purge_on_finish && entry->active_callers == 0 && !entry->current_attempt) {
            if (auto iter = _entries.find(entry->function_id);
                iter != _entries.end() && iter->second == entry) {
                _entries.erase(iter);
                should_remove = true;
            }
        }
    }
    if (should_remove) {
        _remove_dir(entry->root);
    }
}

Status PythonPackageManager::_validate_pin(const std::string& spec,
                                           const std::map<std::string, std::string>* core_packages,
                                           std::string_view python_version, bool* is_core) const {
    std::smatch match;
    if (spec.size() > 512 || !std::regex_match(spec, match, _pin_regex)) {
        return Status::InvalidArgument("Expected a locked Python package, got {}", spec);
    }
    std::string name = std::regex_replace(match[1].str(), _sep_regex, "-");
    std::ranges::transform(name, name.begin(),
                           [](unsigned char ch) { return static_cast<char>(std::tolower(ch)); });
    const bool core = (name == "numpy" || name == "pandas" || name == "pyarrow");
    if (is_core) {
        *is_core = core;
    }
    if (!core) {
        return Status::OK();
    }
    if (!core_packages) {
        return Status::InvalidArgument("Core Python package {} cannot be installed per function",
                                       spec);
    }
    auto iter = core_packages->find(name);
    if (iter == core_packages->end() || iter->second != match[2].str()) {
        return Status::InvalidArgument(
                "Core Python package {} conflicts with {} in Python {}", spec,
                iter == core_packages->end() ? "missing" : iter->second, python_version);
    }
    return Status::OK();
}

Status PythonPackageManager::_run_command(const PythonVersion& version,
                                          const std::vector<std::string>& args,
                                          const std::string& log_file, TimePoint deadline,
                                          const std::function<bool()>& interrupted) {
    using Wait = PythonUDFProcess::ChildExitWaitResult;
    if (interrupted && interrupted()) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python package command interrupted before launch");
    }
    if (Clock::now() >= deadline) {
        return Status::TimedOut("Python package command timed out before launch");
    }

    const fs::path abs_log = fs::absolute(fs::path(log_file)).lexically_normal();
    auto read_tail = [&abs_log]() -> std::string {
        std::ifstream f(abs_log, std::ios::binary | std::ios::ate);
        if (f) {
            f.seekg(std::max<std::streamoff>(0, f.tellg() - std::streamoff(MAX_LOG_TAIL_BYTES)));
        }
        return f ? std::string(std::istreambuf_iterator<char>(f), {}) : std::string {};
    };

    boost::process::environment env = boost::this_process::environment();
    for (const auto* key : {"PIP_NO_DEPS", "PIP_REQUIREMENT", "PIP_CONSTRAINT", "PIP_DRY_RUN"}) {
        env.erase(key);
    }
    boost::process::group group;
    pid_t pid = -1;
    try {
        boost::process::child child(
                version.executable_path, args, boost::process::env = env,
                boost::process::start_dir = abs_log.parent_path().string(), group,
                (boost::process::std_out & boost::process::std_err) > abs_log.string());
        pid = child.id();
        child.detach();
    } catch (const std::exception& ex) {
        return Status::InternalError("Failed to launch Python package command: {}", ex.what());
    }

    int exit_status = 0;
    auto wait_result = Wait::TIMEOUT;
    while (Clock::now() < deadline && !(interrupted && interrupted())) {
        wait_result = PythonUDFProcess::wait_child_exit(pid, 50ms, &exit_status);
        if (wait_result == Wait::TIMEOUT) {
            continue;
        }
        if (wait_result == Wait::ERROR) {
            break;
        }
        group.detach();
        if (WIFEXITED(exit_status)) {
            return WEXITSTATUS(exit_status) == 0
                           ? Status::OK()
                           : Status::InternalError("Python package command failed (exit {}): {}",
                                                   WEXITSTATUS(exit_status), read_tail());
        }
        return Status::InternalError("Python package command failed (signal {}): {}",
                                     WTERMSIG(exit_status), read_tail());
    }

    std::error_code ec;
    group.terminate(ec);
    if (auto reap = PythonUDFProcess::wait_child_exit(pid, 1s, &exit_status);
        reap == Wait::TIMEOUT || reap == Wait::ERROR) {
        PythonUDFProcess::enqueue_child_for_reap(pid);
    }
    if (wait_result == Wait::ERROR) {
        return Status::InternalError("Failed waiting for Python package command: {}", read_tail());
    }
    if (interrupted && interrupted()) {
        return Status::Error<ErrorCode::SERVICE_UNAVAILABLE>(
                "Python package command interrupted: {}", read_tail());
    }
    return Status::TimedOut("Python package command timed out: {}", read_tail());
}

std::string PythonPackageManager::_function_dir(int64_t function_id) {
    return (fs::absolute(fs::path(config::user_function_dir)).lexically_normal() /
            "python_packages" / std::to_string(function_id % 128) / std::to_string(function_id))
            .string();
}

void PythonPackageManager::_remove_dir(const std::string& dir) noexcept {
    std::error_code ec;
    fs::remove_all(dir, ec);
    if (ec) {
        LOG(WARNING) << "Failed to remove Python package directory " << dir << ": " << ec.message();
    }
}

} // namespace doris
