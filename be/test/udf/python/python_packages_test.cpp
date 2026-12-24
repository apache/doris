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

#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <initializer_list>

#include "common/config.h"
#include "cpp/sync_point.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "udf/python/python_package_manager.h"
#include "udf/python/python_server.h"
#include "util/defer_op.h"
#include "util/threadpool.h"

namespace doris {
using namespace std::chrono_literals;

class PythonPackagesTest : public ::testing::Test {
protected:
    test::ScopedTempDirectory scratch {"python_packages_test"};
    const fs::path root = scratch.path();
    const fs::path dir = root / "python_packages/1/129";
    PythonVersion version {"3.11.17", root.string(), (root / "python").string()};
    PythonPackageManager manager;
    std::string package_dir;

    void SetUp() override {
        test::set_config(config::user_function_dir, root.string());
        // The fake interpreter checks the pip contract without contacting any package index.
        std::ofstream script(version.executable_path);
        script << R"SH(#!/bin/sh
set -eu
cd "$(dirname "$0")"
if [ "$1" = "-u" ]; then
    echo "$PYTHONPATH" > path
    : > "${3#grpc+unix://}_$$.sock"
    exec sleep 60
fi
if [ "$1" = "-c" ]; then
    if [ -f old ]; then echo 'pip 22.3' > "$3"; else printf 'pip 23.0\nnumpy 1.26.4\n' > "$3"; fi
    exit 0
fi
[ "$1 $2 $3" = "-m pip install" ]
[ -z "${PIP_NO_DEPS-}${PIP_REQUIREMENT-}${PIP_CONSTRAINT-}${PIP_DRY_RUN-}" ]
case "$*" in *--only-binary=:all:*) ;; *) exit 2;; esac
if [ "$4" = "--dry-run" ]; then
    while [ "$1" != "--report" ]; do shift; done
    grep -qx 'numpy==1.26.4' "$4"
    case "$2" in "$PWD"/python_packages/tmp/*/report.json) ;; *) exit 5;; esac
    echo "$2" >> resolves
    while [ -f resolve_block ]; do sleep 0.05; done
    cp report "$2"
    exit 0
fi
case "$*" in *--no-deps*) ;; *) exit 3;; esac
while [ "$1" != "--target" ]; do shift; done
[ "$3" = "--" ]
[ "$4" = "demo==1" ]
[ "$#" = 4 ]
echo "$2" >> calls
mkdir "$2"
touch "$2/demo.py"
if [ -f fail ]; then echo "wheel unavailable"; exit 4; fi
while [ -f block ]; do sleep 0.05; done
)SH";
        script.close();
        fs::permissions(version.executable_path, fs::perms::owner_all);
    }

    void TearDown() override {
        fs::remove(root / "block");
        manager.shutdown();
    }

    Status install(PythonPackageManager& mgr, std::string* out,
                   const std::function<bool()>& cancel = {}, int64_t function_id = 129) {
        return mgr.install_if_needed(function_id, version, {"demo==1"}, cancel, out);
    }

    fs::path func_dir(int64_t function_id) const {
        return root / "python_packages" / std::to_string(function_id % 128) /
               std::to_string(function_id);
    }

    static int64_t next_singleton_function_id() {
        static std::atomic<int64_t> next_id {10000};
        return next_id.fetch_add(1);
    }

    std::vector<std::string> calls(const char* name = "calls") const {
        std::ifstream in(root / name);
        std::vector<std::string> lines;
        std::string line;
        while (std::getline(in, line)) {
            lines.push_back(line);
        }
        return lines;
    }

    void expect_failed_install(const char* flag, std::initializer_list<const char*> messages) {
        ASSERT_TRUE(std::ofstream(root / flag).is_open());
        auto status = install(manager, &package_dir);
        fs::remove(root / flag);
        ASSERT_FALSE(status.ok());
        for (const auto* message : messages) {
            EXPECT_NE(status.to_string().find(message), std::string::npos) << status;
        }
        EXPECT_FALSE(fs::exists(dir / "packages"));
    }

    void fill_queue_and_check_rejection(PythonPackageManager& mgr) {
        for (int i = 0; i < 64; ++i) {
            std::string queued;
            auto st = install(
                    mgr, &queued, [calls = 0]() mutable { return ++calls > 1; }, 200 + i);
            EXPECT_TRUE(st.is<ErrorCode::CANCELLED>());
        }
        std::string rejected;
        EXPECT_TRUE(install(mgr, &rejected, {}, 300).is<ErrorCode::SERVICE_UNAVAILABLE>());
    }

    bool started(const char* name = "calls", size_t count = 1) const {
        for (int i = 0; i < 500; ++i) {
            if (calls(name).size() >= count) {
                return true;
            }
            std::this_thread::sleep_for(10ms);
        }
        return false;
    }
};

TEST_F(PythonPackagesTest, SingleFlightAndIndependentCancellation) {
    ASSERT_TRUE(std::ofstream(root / "block").is_open());
    auto first = std::async(std::launch::async, [&] { return install(manager, &package_dir); });
    Defer release([&] { fs::remove(root / "block"); });
    ASSERT_TRUE(started());
    std::string other;
    int polls = 0;
    auto cancelled = install(manager, &other, [&] { return ++polls == 2; });
    EXPECT_TRUE(cancelled.is<ErrorCode::CANCELLED>());
    EXPECT_TRUE(other.empty());
    EXPECT_FALSE(fs::exists(dir / "packages"));
    fs::remove(root / "block");
    ASSERT_TRUE(install(manager, &other).ok());
    ASSERT_TRUE(first.get().ok());
    EXPECT_EQ(package_dir, other);
    EXPECT_EQ(calls().size(), 1);
    EXPECT_TRUE(fs::exists(dir / "packages/demo.py"));
}

TEST_F(PythonPackagesTest, FailedInstallThenRetry) {
    expect_failed_install("fail", {"exit 4", "wheel unavailable"});
    ASSERT_TRUE(install(manager, &package_dir).ok());
    auto paths = calls();
    ASSERT_EQ(paths.size(), 2);
    EXPECT_NE(paths[0], paths[1]);
    for (const auto& path : paths) {
        EXPECT_FALSE(fs::exists(path));
    }
}

TEST_F(PythonPackagesTest, TimeoutAndQueueBudget) {
    PythonPackageManager mgr({.max_threads = 1, .install_timeout = 10s});
    Defer stop([&] { mgr.shutdown(); });
    ASSERT_TRUE(std::ofstream(root / "block").is_open());
    auto first = std::async(std::launch::async, [&] { return install(mgr, &package_dir); });
    Defer unblock([&] { fs::remove(root / "block"); });
    ASSERT_TRUE(started());
    mgr.set_install_timeout_for_test(1s);
    std::string second;
    const auto start = std::chrono::steady_clock::now();
    auto status = install(mgr, &second, {}, 130);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_TRUE(status.is<ErrorCode::TIMEOUT>()) << status;
    EXPECT_GE(elapsed, 1s);
    EXPECT_LT(elapsed, 2s);
    EXPECT_EQ(first.wait_for(0s), std::future_status::timeout);
    fs::remove(root / "block");
    ASSERT_TRUE(first.get().ok());
    ASSERT_TRUE(mgr._install_pool->wait_for(2s));
    EXPECT_EQ(calls().size(), 1);
}

TEST_F(PythonPackagesTest, RunningInstallTimeoutAndRetry) {
    PythonPackageManager mgr({.install_timeout = 1s});
    Defer stop([&] { mgr.shutdown(); });
    ASSERT_TRUE(std::ofstream(root / "block").is_open());
    EXPECT_TRUE(install(mgr, &package_dir).is<ErrorCode::TIMEOUT>());
    ASSERT_TRUE(mgr._install_pool->wait_for(2s));
    ASSERT_EQ(calls().size(), 1);
    EXPECT_FALSE(fs::exists(calls().at(0)));
    fs::remove(root / "block");
    mgr.set_install_timeout_for_test(10s);
    ASSERT_TRUE(install(mgr, &package_dir).ok());
    EXPECT_EQ(calls().size(), 2);
}

TEST_F(PythonPackagesTest, RestartManifestAndDiskOnlyDrop) {
    ASSERT_TRUE(install(manager, &package_dir).ok());
    package_dir.clear();
    manager.shutdown();
    {
        PythonPackageManager restart;
        ASSERT_TRUE(install(restart, &package_dir).ok());
        EXPECT_EQ(restart._install_pool, nullptr);
        EXPECT_EQ(package_dir, (dir / "packages").string());
        EXPECT_EQ(calls().size(), 1);
    }
    std::ofstream(dir / "packages/.doris_manifest") << "format_version=0";
    {
        PythonPackageManager restart;
        ASSERT_TRUE(install(restart, &package_dir).ok());
        EXPECT_EQ(calls().size(), 2);
    }
    PythonPackageManager fresh;
    fresh.purge(129);
    fresh.purge(129);
    EXPECT_FALSE(fs::exists(dir));
}

TEST_F(PythonPackagesTest, EmptyCoreAndUnpinnedValidationWithoutSubprocess) {
    EXPECT_TRUE(manager.install_if_needed(1, version, {}, {}, &package_dir).ok());
    EXPECT_TRUE(package_dir.empty());
    EXPECT_EQ(manager._install_pool, nullptr);
    for (const char* rejected :
         {"NumPy==1.26.4", "numpy==2.0", "pandas==2.2.0", "pyarrow==1", "demo>=1"}) {
        EXPECT_TRUE(manager.install_if_needed(2, version, {rejected}, {}, &package_dir)
                            .is<ErrorCode::INVALID_ARGUMENT>())
                << rejected;
    }
    EXPECT_FALSE(fs::exists(root / "python_packages"));
    EXPECT_TRUE(manager.install_if_needed(129, version, {"demo==1"}, {}, &package_dir).ok());
    EXPECT_EQ(calls().size(), 1);
}

TEST_F(PythonPackagesTest, DropInterruptsRunningInstaller) {
    ASSERT_TRUE(std::ofstream(root / "block").is_open());
    auto first = std::async(std::launch::async, [&] { return install(manager, &package_dir); });
    Defer unblock([&] { fs::remove(root / "block"); });
    ASSERT_TRUE(started());
    manager.purge(129);
    EXPECT_EQ(first.wait_for(1s), std::future_status::ready);
    EXPECT_FALSE(first.get().ok());
    manager.shutdown();
    EXPECT_FALSE(fs::exists(dir));
}

TEST_F(PythonPackagesTest, DropBeforeRename) {
    auto* sp = SyncPoint::get_instance();
    const std::string point = "PythonPackageManager::before_publish";
    sp->set_call_back(point, [&](std::vector<std::any>&&) { manager.purge(129); });
    sp->enable_processing();
    Defer reset([&] {
        sp->disable_processing();
        sp->clear_call_back(point);
    });
    EXPECT_FALSE(install(manager, &package_dir).ok());
    manager.shutdown();
    EXPECT_FALSE(fs::exists(dir));
}

TEST_F(PythonPackagesTest, RetiredRuntimePinsReadyDirectory) {
    PythonServerManager mgr;
    PythonUDFMeta meta;
    meta.id = next_singleton_function_id();
    meta.packages = {"demo==1"};
    const auto target_dir = func_dir(meta.id);
    auto runtime = mgr.get_runtime(meta, version).value();
    auto unbound = std::make_shared<PythonFunctionRuntime>(meta, version, nullptr, nullptr);
    ASSERT_TRUE(runtime->_prepare_pip_packages(meta, {}).ok());
    unbound->retire();
    mgr.drop_function(meta.id);
    mgr.drop_function(meta.id);
    EXPECT_TRUE(runtime->_prepare_pip_packages(meta, {}).ok());
    EXPECT_FALSE(unbound->_prepare_pip_packages(meta, {}).ok());
    EXPECT_FALSE(mgr.get_runtime(meta, version).has_value());
    EXPECT_TRUE(fs::exists(target_dir / "packages/demo.py"));
    runtime.reset();
    EXPECT_FALSE(fs::exists(target_dir));
    EXPECT_EQ(calls().size(), 1);
    mgr.shutdown();
}

TEST_F(PythonPackagesTest, ProcessPrependsPythonPath) {
    ASSERT_TRUE(install(manager, &package_dir).ok());
    ProcessPtr process;
    auto status = PythonUDFProcess::create(version, {}, &process, package_dir);
    ASSERT_TRUE(status.ok()) << status.to_string();
    std::string actual;
    std::ifstream path(root / "path");
    std::getline(path, actual);
    auto expected = package_dir;
    if (const char* inherited = std::getenv("PYTHONPATH"); inherited && *inherited) {
        expected += std::string(":") + inherited;
    }
    EXPECT_EQ(actual, expected);
    process.reset();
    manager.purge(129);
    manager.shutdown();
    EXPECT_FALSE(fs::exists(dir));
}

TEST_F(PythonPackagesTest, RetirementDuringInstallRejectsFirstBinding) {
    PythonUDFMeta meta;
    meta.id = next_singleton_function_id();
    meta.packages = {"demo==1"};
    const auto target_dir = func_dir(meta.id);
    auto runtime = std::make_shared<PythonFunctionRuntime>(meta, version, nullptr, nullptr);
    auto* sp = SyncPoint::get_instance();
    const std::string point = "PythonPackageManager::before_publish";
    sp->set_call_back(point, [&](std::vector<std::any>&&) {
        runtime->retire();
        PythonPackageManager::instance().cancel_install(meta.id);
    });
    sp->enable_processing();
    Defer reset([&] {
        sp->disable_processing();
        sp->clear_call_back(point);
    });
    EXPECT_TRUE(runtime->_prepare_pip_packages(meta, {}).is<ErrorCode::SERVICE_UNAVAILABLE>());
    EXPECT_FALSE(runtime->_packages_ready);
    EXPECT_EQ(calls().size(), 1);
    runtime.reset();
    for (int i = 0; i < 200 && fs::exists(target_dir); ++i) {
        std::this_thread::sleep_for(5ms);
    }
    EXPECT_FALSE(fs::exists(target_dir));
}

TEST_F(PythonPackagesTest, DropDuringPreemptedPreparePackagesDoesNotEscapePip) {
    PythonServerManager mgr;
    PythonUDFMeta meta;
    meta.id = next_singleton_function_id();
    meta.packages = {"demo==1"};
    const auto target_dir = func_dir(meta.id);
    auto runtime = mgr.get_runtime(meta, version).value();
    auto* sp = SyncPoint::get_instance();
    const std::string point = "PythonFunctionRuntime::_prepare_pip_packages:before_install";
    sp->set_call_back(point, [&](std::vector<std::any>&& args) {
        if (*std::any_cast<const int64_t*>(args.at(0)) == meta.id) {
            mgr.drop_function(meta.id);
        }
    });
    sp->enable_processing();
    Defer reset([&] {
        sp->disable_processing();
        sp->clear_call_back(point);
    });
    EXPECT_TRUE(runtime->_prepare_pip_packages(meta, {}).is<ErrorCode::SERVICE_UNAVAILABLE>());
    EXPECT_FALSE(runtime->_packages_ready);
    EXPECT_TRUE(calls().empty());
    runtime.reset();
    EXPECT_FALSE(fs::exists(target_dir));
    mgr.shutdown();
}

TEST_F(PythonPackagesTest, ShutdownStopsRunningAndQueuedJobs) {
    PythonPackageManager mgr({.max_threads = 1});
    ASSERT_TRUE(std::ofstream(root / "block").is_open());
    auto first = std::async(std::launch::async, [&] { return install(mgr, &package_dir); });
    Defer unblock([&] { fs::remove(root / "block"); });
    ASSERT_TRUE(started());
    fill_queue_and_check_rejection(mgr);
    mgr.shutdown();
    mgr.shutdown();
    EXPECT_TRUE(first.get().is<ErrorCode::SERVICE_UNAVAILABLE>());
    EXPECT_EQ(calls().size(), 1);
    EXPECT_FALSE(fs::exists(calls().at(0)));
    EXPECT_EQ(mgr._install_pool, nullptr);
}

TEST_F(PythonPackagesTest, DiskHitBypassesFullQueueAndRejectedInstallCanRetry) {
    {
        PythonPackageManager previous;
        std::string cached;
        ASSERT_TRUE(install(previous, &cached, {}, 130).ok());
    }
    fs::remove(root / "calls");
    PythonPackageManager mgr({.max_threads = 1});
    Defer stop([&] { mgr.shutdown(); });
    ASSERT_TRUE(std::ofstream(root / "block").is_open());
    auto first = std::async(std::launch::async, [&] { return install(mgr, &package_dir); });
    Defer unblock([&] { fs::remove(root / "block"); });
    ASSERT_TRUE(started());
    fill_queue_and_check_rejection(mgr);
    std::string other;
    ASSERT_TRUE(install(mgr, &other, {}, 130).ok());
    EXPECT_TRUE(fs::exists(fs::path(other) / "demo.py"));
    EXPECT_EQ(calls().size(), 1);

    for (int i = 0; i < 64; ++i) {
        mgr.purge(200 + i);
    }
    fs::remove(root / "block");
    ASSERT_TRUE(first.get().ok());
    ASSERT_TRUE(mgr._install_pool->wait_for(2s));
    ASSERT_TRUE(install(mgr, &other, {}, 300).ok());
    EXPECT_EQ(calls().size(), 2);
}

TEST_F(PythonPackagesTest, WorkerExceptionRetainsInstallContext) {
    fs::remove(version.executable_path);
    auto status = install(manager, &package_dir);
    ASSERT_FALSE(status.ok());
    for (const auto* key :
         {"function_id=129", "python=3.11.17", "digest=", "queue_ms=", "install_ms="}) {
        EXPECT_NE(status.to_string().find(key), std::string::npos) << status;
    }
}

TEST_F(PythonPackagesTest, ResolveLimitsConcurrentPipCommands) {
    std::ofstream(root / "report")
            << R"({"version":"1","install":[{"metadata":{"name":"demo","version":"1"}}]})";
    ASSERT_TRUE(std::ofstream(root / "resolve_block").is_open());
    auto resolve = [&] {
        std::vector<std::string> pins;
        return manager.get_specific_package_versions(version, {"demo (>=1, <2)"}, &pins);
    };
    auto first = std::async(std::launch::async, resolve);
    auto second = std::async(std::launch::async, resolve);
    Defer unblock([&] { fs::remove(root / "resolve_block"); });
    ASSERT_TRUE(started("resolves", 2));
    EXPECT_TRUE(resolve().is<ErrorCode::SERVICE_UNAVAILABLE>());
    EXPECT_EQ(calls("resolves").size(), 2);
    fs::remove(root / "resolve_block");
    EXPECT_TRUE(first.get().ok());
    EXPECT_TRUE(second.get().ok());
    EXPECT_TRUE(resolve().ok());
    EXPECT_TRUE(fs::is_empty(root / "python_packages/tmp"));
}

TEST_F(PythonPackagesTest, ResolveFiltersCorePackagesAndHandlesRelativeDir) {
    std::vector<std::string> pins;
    ASSERT_TRUE(std::ofstream(root / "old").is_open());
    EXPECT_FALSE(manager.get_specific_package_versions(version, {"demo"}, &pins).ok());
    fs::remove(root / "old");
    for (const auto* report :
         {R"({"version":"2","install":[]})", R"({"version":"1","install":[{}]})", "bad"}) {
        std::ofstream(root / "report") << report;
        EXPECT_FALSE(manager.get_specific_package_versions(version, {"demo"}, &pins).ok());
    }
    std::ofstream(root / "report")
            << R"({"version":"1","install":[{"metadata":{"name":"demo","version":"1"}},{"metadata":{"name":"numpy","version":"1.26.4"}}]})";
    ASSERT_TRUE(manager.get_specific_package_versions(version, {"demo>=1"}, &pins).ok());
    EXPECT_EQ(pins, (std::vector<std::string> {"demo==1"}));

    std::ofstream(root / "report")
            << R"({"version":"1","install":[{"metadata":{"name":"NumPy","version":"1.26.4"}}]})";
    ASSERT_TRUE(manager.get_specific_package_versions(version, {"numpy==1.26.4"}, &pins).ok());
    EXPECT_TRUE(pins.empty());

    for (const auto* conflict :
         {R"({"version":"1","install":[{"metadata":{"name":"numpy","version":"2.0.0"}}]})",
          R"({"version":"1","install":[{"metadata":{"name":"pyarrow","version":"15.0.0"}}]})"}) {
        std::ofstream(root / "report") << conflict;
        EXPECT_TRUE(manager.get_specific_package_versions(version, {"numpy"}, &pins)
                            .is<ErrorCode::INVALID_ARGUMENT>());
    }

    // Verify relative user_function_dir paths work across subprocess start_dir changes.
    test::set_config(config::user_function_dir, fs::relative(root).string());
    std::ofstream(root / "report")
            << R"({"version":"1","install":[{"metadata":{"name":"demo","version":"1"}}]})";
    PythonPackageManager rel_mgr;
    Defer stop([&] { rel_mgr.shutdown(); });
    ASSERT_TRUE(rel_mgr.get_specific_package_versions(version, {"demo>=1"}, &pins).ok());
    EXPECT_EQ(pins, (std::vector<std::string> {"demo==1"}));
    ASSERT_TRUE(install(rel_mgr, &package_dir).ok());
    EXPECT_EQ(package_dir, (dir / "packages").string());
}

} // namespace doris
