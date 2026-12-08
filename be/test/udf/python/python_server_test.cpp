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

#include <gtest/gtest.h>
#include <minizip/zip.h>
#include <sys/socket.h>
#include <sys/un.h>

#include <algorithm>
#include <boost/process.hpp>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "cpp/sync_point.h"
#include "runtime/user_function_cache.h"
#include "testutil/test_config.h"
#include "udf/python/python_env.h"
#include "udf/python/python_udaf_client.h"
#include "udf/python/python_udf_client.h"
#include "udf/python/python_udf_meta.h"
#include "udf/python/python_udtf_client.h"
#include "util/cpu_info.h"
#include "util/defer_op.h"
#include "util/md5.h"

namespace doris {

namespace fs = std::filesystem;
namespace bp = boost::process;

class PythonServerTest : public ::testing::Test {
protected:
    std::string test_dir_;
    std::optional<std::string> original_doris_home_;
    int test_pool_size_ = 1;

    void set_process_pool(PythonServerManager& manager, const PythonUDFMeta& meta,
                          const PythonVersion& version, std::vector<ProcessPtr> processes,
                          bool initialized = true) {
        auto runtime = manager.get_runtime(meta, version, nullptr).value();
        std::scoped_lock locks(manager._pools_mutex, runtime->mutex);
        if ((runtime->state == PythonFunctionRuntime::PoolState::INITIALIZING ||
             runtime->state == PythonFunctionRuntime::PoolState::INITIALIZED) &&
            !runtime->processes.empty()) {
            DCHECK_GE(manager._used_processes, runtime->processes.size());
            manager._used_processes -= runtime->processes.size();
        }
        runtime->processes = std::move(processes);
        if (initialized && !runtime->processes.empty()) {
            manager._used_processes += runtime->processes.size();
            if (runtime->active_clients == 0) {
                manager._add_idle_locked(runtime->function_id(), runtime->auto_suspend());
            }
        } else {
            manager._remove_idle_locked(runtime->function_id());
        }
        runtime->state = initialized ? PythonFunctionRuntime::PoolState::INITIALIZED
                                     : PythonFunctionRuntime::PoolState::UNINITIALIZED;
    }

    size_t used_process_count(PythonServerManager& manager) {
        std::scoped_lock lock(manager._pools_mutex);
        return manager._used_processes;
    }

    Status acquire_test_client(PythonServerManager&,
                               const std::shared_ptr<PythonFunctionRuntime>& runtime) {
        return runtime->acquire_client();
    }

    void release_test_client(PythonServerManager&,
                             const std::shared_ptr<PythonFunctionRuntime>& runtime) {
        runtime->release_client();
    }

    std::vector<ProcessPtr> process_pool_snapshot(PythonServerManager& manager,
                                                  int64_t function_id) {
        std::scoped_lock map_lock(manager._pools_mutex);
        auto iter = manager._process_pools.find(function_id);
        if (iter == manager._process_pools.end()) {
            return {};
        }
        std::scoped_lock lock(iter->second->mutex);
        return iter->second->processes;
    }

    bool wait_for_pool_initialized(PythonServerManager& manager, int64_t function_id,
                                   std::chrono::milliseconds timeout) {
        std::shared_ptr<PythonFunctionRuntime> runtime;
        {
            std::scoped_lock map_lock(manager._pools_mutex);
            runtime = manager._process_pools.at(function_id);
        }
        std::unique_lock<std::mutex> lock(runtime->mutex);
        return runtime->cv.wait_for(lock, timeout, [&]() {
            return runtime->state == PythonFunctionRuntime::PoolState::INITIALIZED;
        });
    }

    bool wait_for_pool_initialization_finished(PythonServerManager& manager, int64_t function_id,
                                               std::chrono::milliseconds timeout) {
        std::shared_ptr<PythonFunctionRuntime> runtime;
        {
            std::scoped_lock map_lock(manager._pools_mutex);
            runtime = manager._process_pools.at(function_id);
        }
        std::unique_lock<std::mutex> lock(runtime->mutex);
        return runtime->cv.wait_for(lock, timeout, [&]() {
            return runtime->state != PythonFunctionRuntime::PoolState::INITIALIZING;
        });
    }

    Result<std::shared_ptr<PythonFunctionRuntime>> initialize_runtime(
            PythonServerManager& manager, const PythonUDFMeta& meta, const PythonVersion& version) {
        auto runtime = manager.get_runtime(meta, version, nullptr);
        if (!runtime.has_value()) {
            return runtime;
        }
        ProcessPtr process;
        RETURN_IF_ERROR_RESULT(runtime.value()->acquire_process(&process));
        return runtime;
    }

    void SetUp() override {
        test_dir_ = fs::temp_directory_path().string() + "/python_server_test_" +
                    std::to_string(getpid()) + "_" + std::to_string(rand());
        fs::create_directories(test_dir_);

        if (const char* doris_home = std::getenv("DORIS_HOME")) {
            original_doris_home_ = doris_home;
        }
    }

    void TearDown() override {
        // Restore configuration

        if (!test_dir_.empty() && fs::exists(test_dir_)) {
            fs::remove_all(test_dir_);
        }

        if (original_doris_home_) {
            setenv("DORIS_HOME", original_doris_home_->c_str(), 1);
        } else {
            unsetenv("DORIS_HOME");
        }
    }

    void check_dropped_process_memory(bool repair) {
        auto version = fake_socket_version();
        SCOPED_TRACE(repair ? "repaired process" : "initial process");
        PythonServerManager mgr;
        auto meta = test_meta(version);
        std::shared_ptr<PythonFunctionRuntime> pool;
        start_pool(mgr, meta, version, &pool);
        // Model an active PythonClient holding a process during an ongoing exchange.
        ASSERT_TRUE(acquire_test_client(mgr, pool).ok());
        ProcessPtr client_process;
        ASSERT_TRUE(pool->acquire_process(&client_process).ok());
        if (repair) {
            client_process->shutdown();
            client_process.reset();
            mgr._check_and_recreate_processes();
            ASSERT_TRUE(pool->acquire_process(&client_process).ok());
        }
        mgr._refresh_memory_stats();
        ASSERT_GT(mgr._mem_tracker.consumption(), 0);

        std::weak_ptr<PythonUDFProcess> process_lifetime = client_process;
        mgr.drop_function(meta.id);
        EXPECT_TRUE(process_pool_snapshot(mgr, meta.id).empty());
        ASSERT_TRUE(client_process->is_alive());
        mgr._refresh_memory_stats();
        EXPECT_GT(mgr._mem_tracker.consumption(), 0);

        client_process.reset();
        release_test_client(mgr, pool);
        EXPECT_TRUE(process_lifetime.expired());
        mgr._refresh_memory_stats();
        EXPECT_EQ(mgr._mem_tracker.consumption(), 0);
    }

    PythonUDFMeta test_meta(const PythonVersion& version) const {
        PythonUDFMeta meta;
        meta.id = static_cast<int64_t>(std::hash<std::string>()(version.to_string()) & INT64_MAX);
        meta.pool_size = test_pool_size_;
        return meta;
    }

    void load_package(UserFunctionCache& cache, int64_t fid, std::string* local_path,
                      std::shared_ptr<UserFunctionCacheEntry>* entry) {
        ASSERT_TRUE(cache.init(test_dir_ + "/cache").ok());
        const auto zip_path = test_dir_ + "/entry.zip";
        {
            zipFile archive = zipOpen(zip_path.c_str(), APPEND_STATUS_CREATE);
            ASSERT_NE(nullptr, archive);
            Defer close_archive {[&]() { EXPECT_EQ(ZIP_OK, zipClose(archive, nullptr)); }};
            zip_fileinfo info {};
            ASSERT_EQ(ZIP_OK, zipOpenNewFileInZip(archive, "entry.py", &info, nullptr, 0, nullptr,
                                                  0, nullptr, Z_DEFLATED, Z_DEFAULT_COMPRESSION));
            const std::string source = "def evaluate(x): return x + 7\n";
            ASSERT_EQ(ZIP_OK, zipWriteInFileInZip(archive, source.data(), source.size()));
            ASSERT_EQ(ZIP_OK, zipCloseFileInZip(archive));
        }
        std::ifstream input(zip_path, std::ios::binary);
        const std::string bytes((std::istreambuf_iterator<char>(input)),
                                std::istreambuf_iterator<char>());
        Md5Digest digest;
        digest.update(bytes.data(), bytes.size());
        digest.digest();
        ASSERT_TRUE(
                cache.get_pypath(fid, "file://" + zip_path, digest.hex(), local_path, entry).ok());
    }

    // A stand-in for a Python installation. The interpreter is a link to /bin/bash, so the
    // product's `<python> -u <DORIS_HOME>/plugins/python_udf/python_server.py <socket prefix>`
    // runs the fake server below with the socket prefix in $1, as Python runs the real one, and a
    // missing server makes it exit at once. A link to an installed program rather than a new
    // executable file: macOS checks every new executable on its first launch, which takes
    // 0.2-0.5s, as long as the 500 ms that BE_TEST gives a process to create its socket.
    std::string install_fake_python(const std::string& binary_name = "python3") {
        std::string bin_dir = test_dir_ + "/bin";
        std::string python_path = bin_dir + "/" + binary_name;
        fs::create_directories(bin_dir);
        fs::remove(python_path);
        fs::create_symlink("/bin/bash", python_path);
        return python_path;
    }

    // Replace what the fake interpreters run. Renamed into place: a running one may still be
    // reading the file it started with.
    void write_fake_server(const std::string& script) {
        std::string server_path = test_dir_ + "/plugins/python_udf/python_server.py";
        fs::create_directories(fs::path(server_path).parent_path());
        {
            std::ofstream ofs(server_path + ".tmp");
            ofs << script;
        }
        fs::rename(server_path + ".tmp", server_path);
    }

    // Creates the socket file the product waits for, then runs until SIGTERM or SIGINT.
    static constexpr const char* kServerCreatingSocket =
            "SOCKET_FILE=\"${1#grpc+unix://}_$$.sock\"\n"
            ": > \"$SOCKET_FILE\"\n"
            "trap 'rm -f \"$SOCKET_FILE\"; exit 0' TERM INT\n"
            "while true; do sleep 1; done\n";
    // Never creates the socket file and ignores SIGTERM: only SIGKILL ends it.
    static constexpr const char* kServerStuck = "trap '' TERM\nwhile true; do sleep 1; done\n";

    std::string create_fake_python_with_socket_creation(
            const std::string& binary_name = "python3") {
        write_fake_server(kServerCreatingSocket);
        return install_fake_python(binary_name);
    }

    std::string create_fake_python_without_socket_creation(const std::string& binary_name) {
        write_fake_server(kServerStuck);
        return install_fake_python(binary_name);
    }

    // The first process started gets stuck without a socket; every later one creates its socket.
    std::string create_fake_python_with_one_stuck_and_others_socket(
            const std::string& binary_name) {
        write_fake_server("if mkdir \"" + test_dir_ + "/first_python_start\" 2>/dev/null; then\n" +
                          kServerStuck + "fi\n" + kServerCreatingSocket);
        return install_fake_python(binary_name);
    }

    // Set DORIS_HOME and create flight server script directory
    void setup_doris_home() {
        setenv("DORIS_HOME", test_dir_.c_str(), 1);
        // A server that exits at once. Cases that start processes write the one they need.
        write_fake_server("exit 0\n");
    }

    ProcessPtr create_sleep_process() {
        bp::ipstream output_stream;
        std::string sleep_path = fs::exists("/bin/sleep") ? "/bin/sleep" : "/usr/bin/sleep";
        bp::child child(sleep_path, "60", bp::std_out > output_stream, bp::std_err > bp::null);
        return std::make_shared<PythonUDFProcess>(std::move(child), std::move(output_stream));
    }

    Status get_process_with_retry(
            const std::shared_ptr<PythonFunctionRuntime>& runtime, ProcessPtr* process,
            std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
        Status last_status;
        auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            last_status = runtime->acquire_process(process);
            if (last_status.ok()) {
                return last_status;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return last_status;
    }

    PythonVersion fake_socket_version(const std::string& version = "3.9.16",
                                      const std::string& binary_name = "python3") {
        setup_doris_home();
        return PythonVersion(version, test_dir_,
                             create_fake_python_with_socket_creation(binary_name));
    }

    PythonVersion unused_version(const std::string& binary_name = "unused_python") const {
        return PythonVersion("3.9.16", test_dir_, test_dir_ + "/" + binary_name);
    }

    PythonUDFMeta make_meta(int64_t id, int pool_size = 1, int64_t auto_suspend = 14400) const {
        PythonUDFMeta meta;
        meta.id = id;
        meta.pool_size = pool_size;
        meta.auto_suspend = auto_suspend;
        return meta;
    }

    void start_pool(PythonServerManager& mgr, const PythonUDFMeta& meta,
                    const PythonVersion& version,
                    std::shared_ptr<PythonFunctionRuntime>* out = nullptr) {
        auto result = initialize_runtime(mgr, meta, version);
        ASSERT_TRUE(result.has_value()) << result.error().to_string();
        ASSERT_TRUE(wait_for_pool_initialized(mgr, meta.id, std::chrono::seconds(5)));
        if (out != nullptr) {
            *out = result.value();
        }
    }

    template <typename GetFn>
    void expect_all_client_types_rejected(GetFn&& get_fn) {
        std::shared_ptr<PythonUDFClient> udf;
        std::shared_ptr<PythonUDAFClient> udaf;
        std::shared_ptr<PythonUDTFClient> udtf;
        EXPECT_NE(std::string::npos, get_fn(&udf).to_string().find("is being deleted"));
        EXPECT_NE(std::string::npos, get_fn(&udaf).to_string().find("is being deleted"));
        EXPECT_NE(std::string::npos, get_fn(&udtf).to_string().find("is being deleted"));
    }

    void create_alive_process(const PythonVersion& version, ProcessPtr* out) {
        ASSERT_TRUE(PythonUDFProcess::create(version, out).ok());
        ASSERT_NE(*out, nullptr);
        ASSERT_TRUE((*out)->is_alive());
    }

    void create_dead_process(const PythonVersion& version, ProcessPtr* out) {
        create_alive_process(version, out);
        (*out)->shutdown();
        ASSERT_FALSE((*out)->is_alive());
    }
};

// ============================================================================
// PythonServerManager::instance() - singleton test
// ============================================================================

TEST_F(PythonServerTest, SingletonReturnsSameInstance) {
    PythonServerManager& mgr1 = PythonServerManager::instance();
    PythonServerManager& mgr2 = PythonServerManager::instance();

    // Verify both calls return the same instance
    EXPECT_EQ(&mgr1, &mgr2);
}

// ============================================================================
// PythonUDFProcess::create() - process creation test
// ============================================================================

TEST_F(PythonServerTest, ForkWithNonExistentPythonReturnsError) {
    PythonVersion invalid_version("3.9.16", test_dir_, test_dir_ + "/nonexistent_python");

    ProcessPtr process;
    Status status = PythonUDFProcess::create(invalid_version, &process);

    // Verify: non-existent Python should return an error
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(process, nullptr);
}

TEST_F(PythonServerTest, ForkWithMissingFlightServerReturnsError) {
    setup_doris_home();
    std::string python_path = create_fake_python_with_socket_creation();
    PythonVersion version("3.9.16", test_dir_, python_path);

    // Prove that the same executable and arguments start correctly while the production server
    // entry exists, then remove only that entry to isolate the failure cause.
    ProcessPtr healthy_process;
    ASSERT_TRUE(PythonUDFProcess::create(version, &healthy_process).ok());
    ASSERT_NE(healthy_process, nullptr);
    healthy_process->shutdown();

    ASSERT_TRUE(fs::remove(test_dir_ + "/plugins/python_udf/python_server.py"));
    ProcessPtr process;
    Status status = PythonUDFProcess::create(version, &process);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(process, nullptr);
}

TEST_F(PythonServerTest, ForkWithProcessThatExitsImmediatelyReturnsError) {
    setup_doris_home();
    // The server exits immediately and does not create the socket file.
    write_fake_server("exit 1\n");
    std::string python_path = install_fake_python();

    PythonVersion version("3.9.16", test_dir_, python_path);

    ProcessPtr process;
    Status status = PythonUDFProcess::create(version, &process);

    // Verify: process exits immediately (socket file not created), should return an error
    EXPECT_FALSE(status.ok());
    // Error message should contain socket-related content
    std::string err_msg = status.to_string();
    EXPECT_TRUE(err_msg.find("socket") != std::string::npos ||
                err_msg.find("start") != std::string::npos);
}

TEST_F(PythonServerTest, ForkWithoutSocketCreationReturnsAfterBoundedTerminate) {
    setup_doris_home();
    std::string python_path =
            create_fake_python_without_socket_creation("python3.no_socket_direct");

    PythonVersion version("3.9.16", test_dir_, python_path);

    auto start = std::chrono::steady_clock::now();
    ProcessPtr process;
    Status status = PythonUDFProcess::create(version, &process);
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(process, nullptr);
    EXPECT_NE(status.to_string().find("socket file not found"), std::string::npos);
    EXPECT_LT(elapsed.count(), 8000);
}

TEST_F(PythonServerTest, ForkEnqueuesBackgroundReapWhenKilledStartFailureIsNotReaped) {
    setup_doris_home();
    std::string python_path = create_fake_python_without_socket_creation("python3.no_socket_reap");

    PythonVersion version("3.9.16", test_dir_, python_path);

    // SIGKILL not becoming reapable inside the bounded wait depends on kernel state. Force only the
    // wait results so this test covers PythonUDFProcess::create() handing waitpid ownership to the
    // shared background reaper instead of detaching and losing the pid.
    PythonUDFProcess::force_child_exit_timeouts_for_test(2);
    ProcessPtr process;
    Status status = PythonUDFProcess::create(version, &process);
    PythonUDFProcess::force_child_exit_timeouts_for_test(0);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(process, nullptr);
    EXPECT_NE(status.to_string().find("process did not exit after SIGKILL"), std::string::npos);

    std::string status_text = status.to_string();
    size_t pid_pos = status_text.find("pid=");
    ASSERT_NE(pid_pos, std::string::npos) << status_text;
    pid_t child_pid = static_cast<pid_t>(std::stol(status_text.substr(pid_pos + 4)));
    EXPECT_TRUE(PythonUDFProcess::wait_background_reaped_for_test(child_pid,
                                                                  std::chrono::milliseconds(5000)));
}

// ============================================================================
// PythonFunctionRuntime::_ensure_pool_initialized() - pool initialization test
// ============================================================================

TEST_F(PythonServerTest, EnsurePoolInitializedWithInvalidVersionFails) {
    PythonServerManager mgr;
    test_pool_size_ = 1;

    PythonVersion invalid_version("3.99.99", "/non/existent/path", "/non/existent/python");

    auto result = initialize_runtime(mgr, test_meta(invalid_version), invalid_version);

    // Verify: invalid version should cause initialization to fail
    EXPECT_FALSE(result.has_value());
    // Error message should indicate process creation failure or bounded initialization timeout.
    EXPECT_TRUE(result.error().to_string().find("Failed") != std::string::npos ||
                result.error().to_string().find("failed") != std::string::npos ||
                result.error().to_string().find("Timed out") != std::string::npos);
}

TEST_F(PythonServerTest, EnsurePoolInitializedRetriesAfterRuntimeIsRepaired) {
    setup_doris_home();
    test_pool_size_ = 1;

    // The first executable starts but never publishes its Flight socket. This reproduces a real
    // worker-start failure and verifies that the pool does not remain stuck in INITIALIZING.
    std::string python_path = create_fake_python_without_socket_creation("python3");
    PythonVersion version("3.9.16", test_dir_, python_path);
    PythonServerManager mgr;

    struct GenerationCompletionLatch {
        std::mutex mutex;
        std::condition_variable cv;
        std::atomic<int>* generation = nullptr;
        bool worker_finished = false;
    };
    auto generation_completion = std::make_shared<GenerationCompletionLatch>();
    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_point {[sync_point]() {
        sync_point->disable_processing();
        sync_point->clear_call_back(
                "PythonFunctionRuntime::_ensure_pool_initialized:generation_started");
        sync_point->clear_call_back(
                "PythonFunctionRuntime::_ensure_pool_initialized:init_worker_finished");
    }};
    sync_point->set_call_back(
            "PythonFunctionRuntime::_ensure_pool_initialized:generation_started",
            [generation_completion, version](auto&& args) {
                const auto* started_version = try_any_cast<PythonVersion*>(args.at(0));
                if (*started_version != version) {
                    return;
                }
                std::lock_guard lock(generation_completion->mutex);
                generation_completion->generation = try_any_cast<std::atomic<int>*>(args.at(1));
            });
    sync_point->set_call_back(
            "PythonFunctionRuntime::_ensure_pool_initialized:init_worker_finished",
            [generation_completion, version](auto&& args) {
                const auto* finished_version = try_any_cast<PythonVersion*>(args.at(0));
                if (*finished_version != version) {
                    return;
                }
                auto* finished_generation = try_any_cast<std::atomic<int>*>(args.at(1));
                {
                    std::lock_guard lock(generation_completion->mutex);
                    if (finished_generation != generation_completion->generation) {
                        return;
                    }
                    generation_completion->worker_finished = true;
                }
                generation_completion->cv.notify_all();
            });
    sync_point->enable_processing();

    auto failed_result = initialize_runtime(mgr, test_meta(version), version);
    ASSERT_FALSE(failed_result.has_value());

    // Wait for both parts of the failed generation to finish. Otherwise an old detached worker can
    // execute the repaired file and publish its process into the next generation's pool.
    {
        std::unique_lock lock(generation_completion->mutex);
        ASSERT_TRUE(generation_completion->cv.wait_for(lock, std::chrono::seconds(10), [&]() {
            return generation_completion->worker_finished;
        }));
    }
    ASSERT_TRUE(wait_for_pool_initialization_finished(mgr, test_meta(version).id,
                                                      std::chrono::seconds(10)));

    // Repair the runtime in place and retry the same version key. Production can hit this when an
    // environment or server entry is fixed after a transient initialization failure.
    ASSERT_EQ(create_fake_python_with_socket_creation(), python_path);
    auto recovered_result = initialize_runtime(mgr, test_meta(version), version);
    ASSERT_TRUE(recovered_result.has_value()) << recovered_result.error().to_string();

    ProcessPtr process;
    ASSERT_TRUE(recovered_result.value()->acquire_process(&process).ok());
    ASSERT_NE(process, nullptr);
    EXPECT_TRUE(process->is_alive());

    mgr.shutdown();
}

TEST_F(PythonServerTest, EnsurePoolInitializedAfterShutdownReturnsServiceUnavailable) {
    PythonServerManager mgr;
    mgr.shutdown();

    auto version = fake_socket_version();
    auto result = initialize_runtime(mgr, test_meta(version), version);
    EXPECT_FALSE(result.has_value());
    EXPECT_NE(result.error().to_string().find("shutting down"), std::string::npos);
}

TEST_F(PythonServerTest, ShutdownCalledMultipleTimesDoesNotCrash) {
    PythonServerManager mgr;
    EXPECT_NO_THROW({
        mgr.shutdown();
        mgr.shutdown();
        mgr.shutdown();
    });
}

TEST_F(PythonServerTest, ShutdownAfterFailedInitializationDoesNotCrash) {
    PythonServerManager mgr;
    test_pool_size_ = 1;
    PythonVersion invalid_version("3.99.99", "/bad/path", "/bad/python");
    EXPECT_FALSE(initialize_runtime(mgr, test_meta(invalid_version), invalid_version).has_value());
    EXPECT_NO_THROW(mgr.shutdown());
}

TEST_F(PythonServerTest, GetProcessFromStoppedPoolReturnsUnavailable) {
    auto version = fake_socket_version();
    test_pool_size_ = 1;

    PythonServerManager mgr;
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, test_meta(version), version, &pool);

    mgr.shutdown();

    ProcessPtr process;
    Status status = pool->acquire_process(&process);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(process, nullptr);
    EXPECT_NE(status.to_string().find("stopped"), std::string::npos);
}

TEST_F(PythonServerTest, DropUnknownFunctionIsNoOp) {
    PythonServerManager mgr;
    EXPECT_NO_THROW(mgr.drop_function(12345));
}

TEST_F(PythonServerTest, GetClientWithInvalidVersionFails) {
    PythonServerManager mgr;
    PythonVersion invalid_version("3.9.16", "/invalid/path", "/invalid/python");
    PythonUDFMeta meta;
    meta.name = "test_udf";
    meta.symbol = "test_func";
    meta.runtime_version = "3.9.16";
    meta.type = PythonUDFLoadType::INLINE;
    meta.client_type = PythonClientType::UDF;

    std::shared_ptr<PythonUDFClient> client;
    Status status = mgr.get_client(meta, invalid_version, &client);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(client, nullptr);
}

TEST_F(PythonServerTest, DestructorCleansUpResources) {
    auto version = fake_socket_version();
    test_pool_size_ = 1;

    ProcessPtr process;
    std::string socket_path;
    {
        PythonServerManager mgr;
        std::shared_ptr<PythonFunctionRuntime> pool;
        start_pool(mgr, test_meta(version), version, &pool);
        ASSERT_TRUE(pool->acquire_process(&process).ok());
        ASSERT_NE(process, nullptr);
        ASSERT_TRUE(process->is_alive());
        socket_path = process->get_socket_file_path();
        ASSERT_TRUE(fs::exists(socket_path));
    }

    EXPECT_TRUE(process->is_shutdown());
    EXPECT_FALSE(process->is_alive());
    EXPECT_FALSE(fs::exists(socket_path));
}

TEST_F(PythonServerTest, ForkSuccessWithFakePython) {
    auto version = fake_socket_version();
    ProcessPtr process;
    Status status = PythonUDFProcess::create(version, &process);

    EXPECT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(process, nullptr);
    EXPECT_TRUE(process->is_alive());
    EXPECT_GT(process->get_child_pid(), 0);
    EXPECT_NE(process->get_uri().find("grpc+unix://"), std::string::npos);

    process->shutdown();
    EXPECT_TRUE(process->is_shutdown());
}

TEST_F(PythonServerTest, EnsurePoolInitializedSuccess) {
    auto version = fake_socket_version();
    test_pool_size_ = 1;

    PythonServerManager mgr;
    start_pool(mgr, test_meta(version), version);
    mgr.shutdown();
}

TEST_F(PythonServerTest, EnsurePoolInitializedSucceedsWithOneStuckWorkerAndOneUsableWorker) {
    setup_doris_home();
    std::string python_path = create_fake_python_with_one_stuck_and_others_socket("python3.mixed");

    test_pool_size_ = 2;

    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, python_path);

    // Cold start launches 1 worker first; the stuck first attempt fails and resets the pool cleanly.
    auto first_attempt = initialize_runtime(mgr, test_meta(version), version);
    ASSERT_FALSE(first_attempt.has_value());
    ASSERT_TRUE(wait_for_pool_initialization_finished(mgr, test_meta(version).id,
                                                      std::chrono::seconds(5)));

    // Retry starts the usable worker and succeeds.
    auto result = initialize_runtime(mgr, test_meta(version), version);
    ASSERT_TRUE(result.has_value()) << result.error().to_string();

    ProcessPtr process;
    EXPECT_TRUE(result.value()->acquire_process(&process).ok());
    ASSERT_NE(process, nullptr);
    EXPECT_TRUE(process->is_alive());

    EXPECT_TRUE(
            wait_for_pool_initialized(mgr, test_meta(version).id, std::chrono::milliseconds(8000)));
    EXPECT_TRUE(
            wait_for_pool_initialized(mgr, test_meta(version).id, std::chrono::milliseconds(0)));

    mgr.shutdown();
}

TEST_F(PythonServerTest, EnsurePoolInitializedIdempotent) {
    auto version = fake_socket_version();
    test_pool_size_ = 1;

    PythonServerManager mgr;
    std::shared_ptr<PythonFunctionRuntime> pool1;
    start_pool(mgr, test_meta(version), version, &pool1);
    auto first_snapshot = process_pool_snapshot(mgr, test_meta(version).id);
    ASSERT_EQ(first_snapshot.size(), 1);
    ASSERT_NE(first_snapshot[0], nullptr);
    pid_t first_pid = first_snapshot[0]->get_child_pid();

    // Re-initialization must reuse both the versioned pool and its live process.
    auto result2 = initialize_runtime(mgr, test_meta(version), version);
    ASSERT_TRUE(result2.has_value()) << result2.error().to_string();
    EXPECT_EQ(result2.value(), pool1);
    auto second_snapshot = process_pool_snapshot(mgr, test_meta(version).id);
    ASSERT_EQ(second_snapshot.size(), 1);
    EXPECT_EQ(second_snapshot[0], first_snapshot[0]);
    EXPECT_EQ(second_snapshot[0]->get_child_pid(), first_pid);

    mgr.shutdown();
}

TEST_F(PythonServerTest, GetProcessFromInitializedPool) {
    auto version = fake_socket_version();
    test_pool_size_ = 1;

    PythonServerManager mgr;
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, test_meta(version), version, &pool);

    ProcessPtr process;
    Status status = pool->acquire_process(&process);
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_NE(process, nullptr);
    EXPECT_TRUE(process->is_alive());

    mgr.shutdown();
}

TEST_F(PythonServerTest, GetProcessRecreatesDeadProcessWhenNoAliveProcess) {
    auto version = fake_socket_version();
    test_pool_size_ = 1;

    PythonServerManager mgr;
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, test_meta(version), version, &pool);

    ProcessPtr first_process;
    ASSERT_TRUE(pool->acquire_process(&first_process).ok());
    ASSERT_NE(first_process, nullptr);
    ASSERT_TRUE(first_process->is_alive());
    pid_t first_pid = first_process->get_child_pid();

    first_process->shutdown();
    ASSERT_FALSE(first_process->is_alive());

    ProcessPtr replacement;
    Status status = get_process_with_retry(pool, &replacement);
    EXPECT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(replacement, nullptr);
    EXPECT_TRUE(replacement->is_alive());
    EXPECT_NE(replacement->get_child_pid(), first_pid);

    mgr.shutdown();
}

TEST_F(PythonServerTest, GetProcessSkipsDeadProcessWhenAliveProcessExists) {
    auto version = fake_socket_version();
    test_pool_size_ = 3;

    PythonServerManager mgr;
    ProcessPtr alive_process;
    create_alive_process(version, &alive_process);
    pid_t alive_pid = alive_process->get_child_pid();

    ProcessPtr dead_process;
    create_dead_process(version, &dead_process);
    pid_t dead_pid = dead_process->get_child_pid();

    set_process_pool(mgr, test_meta(version), version, {alive_process, dead_process});
    alive_process.reset();
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, test_meta(version), version, &pool);

    ProcessPtr selected;
    Status status = pool->acquire_process(&selected);
    EXPECT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(selected, nullptr);
    EXPECT_EQ(selected->get_child_pid(), alive_pid);
    auto pool_snapshot = process_pool_snapshot(mgr, test_meta(version).id);
    ASSERT_EQ(pool_snapshot.size(), 2);
    EXPECT_FALSE(pool_snapshot[1]->is_alive());
    EXPECT_EQ(pool_snapshot[1]->get_child_pid(), dead_pid);

    mgr.shutdown();
}

TEST_F(PythonServerTest, RejectsInvalidPoolSizeBeforeStartingProcesses) {
    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    auto meta = test_meta(version);
    for (const int pool_size : {0, -1}) {
        meta.pool_size = pool_size;
        auto result = initialize_runtime(mgr, meta, version);
        ASSERT_FALSE(result.has_value());
        EXPECT_NE(result.error().to_string().find("pool_size must be a positive integer"),
                  std::string::npos);
    }
    mgr.shutdown();
}

TEST_F(PythonServerTest, CapsPoolSizeBeforeAllocatingProcessSlots) {
    CpuInfo::init();
    const int cores = CpuInfo::num_cores();
    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    for (const int requested : {1, 3, cores, cores + 1, 10000}) {
        PythonUDFMeta meta;
        meta.id = requested;
        meta.pool_size = requested;
        auto result = mgr.get_runtime(meta, version, nullptr);
        ASSERT_TRUE(result.has_value()) << result.error().to_string();
        EXPECT_EQ(std::min(requested, cores), result.value()->pool_size());
        EXPECT_TRUE(result.value()->processes.empty());
    }
}

TEST_F(PythonServerTest, DefaultAutoSuspendReclaimsAfterFourHoursWithoutClients) {
    PythonServerManager mgr;
    auto version = fake_socket_version();
    PythonUDFMeta meta;
    meta.id = 911;
    ASSERT_EQ(14400, meta.auto_suspend);
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, meta, version, &pool);
    ASSERT_EQ(14400, pool->auto_suspend());
    ASSERT_TRUE(acquire_test_client(mgr, pool).ok());
    EXPECT_EQ(std::min(3, CpuInfo::num_cores()), pool->pool_size());
    mgr._reclaim_idle_pools(pool->idle_since + std::chrono::hours(5));
    {
        std::scoped_lock lock(mgr._pools_mutex);
        EXPECT_EQ(pool, mgr._process_pools.at(meta.id));
    }
    EXPECT_EQ(1, used_process_count(mgr));
    release_test_client(mgr, pool);
    mgr._reclaim_idle_pools(pool->idle_since + std::chrono::seconds(14399));
    {
        std::scoped_lock lock(mgr._pools_mutex);
        EXPECT_EQ(pool, mgr._process_pools.at(meta.id));
    }
    EXPECT_EQ(1, used_process_count(mgr));
    mgr._reclaim_idle_pools(pool->idle_since + std::chrono::seconds(14400));
    EXPECT_EQ(pool, mgr.get_runtime(meta, version, nullptr).value());
    EXPECT_EQ(PythonFunctionRuntime::PoolState::UNINITIALIZED, pool->state);
    EXPECT_EQ(0, used_process_count(mgr));
}

TEST_F(PythonServerTest, RejectsAutoSuspendBelowMinusOneBeforeStartingProcesses) {
    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    PythonUDFMeta meta;
    meta.auto_suspend = -2;
    auto result = mgr.get_runtime(meta, version, nullptr);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(result.error().to_string().find("auto_suspend must be -1 or a non-negative integer"),
              std::string::npos);
}

TEST_F(PythonServerTest, GetProcessSelectsLeastLoadedProcess) {
    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    set_process_pool(mgr, test_meta(version), version,
                     {create_sleep_process(), create_sleep_process()});

    auto init_result = initialize_runtime(mgr, test_meta(version), version);
    EXPECT_TRUE(init_result.has_value()) << init_result.error().to_string();

    // Keeping the first process shared_ptr raises its use_count, so select the other
    // live process. An implementation that always returns pool[0] fails this assertion.
    ProcessPtr p1, p2;
    ASSERT_TRUE(init_result.value()->acquire_process(&p1).ok());
    ASSERT_NE(p1, nullptr);
    ASSERT_TRUE(init_result.value()->acquire_process(&p2).ok());
    ASSERT_NE(p2, nullptr);
    EXPECT_NE(p1->get_child_pid(), p2->get_child_pid());

    mgr.shutdown();
}

TEST_F(PythonServerTest, ShutdownWithRunningProcesses) {
    auto version = fake_socket_version();
    test_pool_size_ = 2;

    PythonServerManager mgr;
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, test_meta(version), version, &pool);

    ProcessPtr process;
    EXPECT_TRUE(pool->acquire_process(&process).ok());
    EXPECT_TRUE(process->is_alive());

    mgr.shutdown();
    EXPECT_TRUE(process->is_shutdown());
}

TEST_F(PythonServerTest, MultipleVersionPools) {
    test::set_config(config::max_python_process_num, 4);
    auto version39 = fake_socket_version("3.9.16", "python3.9");
    auto version310 = fake_socket_version("3.10.0", "python3.10");
    test_pool_size_ = 1;

    PythonServerManager mgr;
    std::shared_ptr<PythonFunctionRuntime> pool39;
    std::shared_ptr<PythonFunctionRuntime> pool310;
    start_pool(mgr, test_meta(version39), version39, &pool39);
    start_pool(mgr, test_meta(version310), version310, &pool310);

    ProcessPtr p39, p310;
    EXPECT_TRUE(pool39->acquire_process(&p39).ok());
    EXPECT_TRUE(pool310->acquire_process(&p310).ok());
    EXPECT_NE(p39->get_child_pid(), p310->get_child_pid());

    mgr.shutdown();
}

TEST_F(PythonServerTest, EnsurePoolInitializedForDifferentVersionsDoesNotShareVersionLock) {
    setup_doris_home();

    test_pool_size_ = 1;

    std::string python39_path = create_fake_python_with_socket_creation();
    std::string python310_path = install_fake_python("python3.10");

    PythonServerManager mgr;
    PythonVersion version39("3.9.16", test_dir_, python39_path);
    PythonVersion version310("3.10.0", test_dir_, python310_path);

    struct ForkBarrier {
        std::mutex mutex;
        std::condition_variable cv;
        int entries = 0;
        bool released = false;
    };
    auto fork_barrier = std::make_shared<ForkBarrier>();
    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_point {[fork_barrier, sync_point]() {
        {
            std::lock_guard lock(fork_barrier->mutex);
            fork_barrier->released = true;
        }
        fork_barrier->cv.notify_all();
        sync_point->disable_processing();
        sync_point->clear_call_back("PythonUDFProcess::create:before_process_start");
        sync_point->clear_call_back(
                "PythonFunctionRuntime::_ensure_pool_initialized:process_pool_init_timeout");
    }};
    // Keep callers inside initialization longer than the fork barrier. A manager-wide lock must
    // therefore fail the barrier instead of serializing through the short BE_TEST pool timeout.
    sync_point->set_call_back(
            "PythonFunctionRuntime::_ensure_pool_initialized:process_pool_init_timeout",
            [](auto&& args) {
                auto* timeout = try_any_cast<std::chrono::milliseconds*>(args.front());
                *timeout = std::chrono::seconds(10);
            });
    sync_point->set_call_back(
            "PythonUDFProcess::create:before_process_start",
            [fork_barrier, version39, version310](auto&& args) {
                if (args.empty()) {
                    return;
                }
                const auto* entering_version = try_any_cast<const PythonVersion*>(args.front());
                if (*entering_version != version39 && *entering_version != version310) {
                    return;
                }
                std::unique_lock lock(fork_barrier->mutex);
                ++fork_barrier->entries;
                fork_barrier->cv.notify_all();
                fork_barrier->cv.wait(lock, [&]() { return fork_barrier->released; });
            });
    sync_point->enable_processing();

    auto future39 = std::async(std::launch::async, [&]() {
        return initialize_runtime(mgr, test_meta(version39), version39);
    });
    auto future310 = std::async(std::launch::async, [&]() {
        return initialize_runtime(mgr, test_meta(version310), version310);
    });

    bool both_forks_entered = false;
    {
        std::unique_lock lock(fork_barrier->mutex);
        both_forks_entered = fork_barrier->cv.wait_for(
                lock, std::chrono::seconds(5), [&]() { return fork_barrier->entries >= 2; });
        fork_barrier->released = true;
    }
    fork_barrier->cv.notify_all();

    // The assertion below is the concurrency evidence. Pool completion also has a separate short
    // BE_TEST timeout, so its status must not turn host scheduling after this barrier into noise.
    static_cast<void>(future39.get());
    static_cast<void>(future310.get());

    mgr.shutdown();

    EXPECT_TRUE(both_forks_entered)
            << "Both version pools must enter fork before either process starts";
}

TEST_F(PythonServerTest, FunctionsWithSameRuntimeHaveIndependentFixedPools) {
    test::set_config(config::max_python_process_num, 4);
    PythonServerManager mgr;
    auto version = fake_socket_version();
    auto first = make_meta(101, 1);
    auto second = make_meta(102, 2);
    std::shared_ptr<PythonFunctionRuntime> first_runtime;
    std::shared_ptr<PythonFunctionRuntime> second_runtime;
    start_pool(mgr, first, version, &first_runtime);
    start_pool(mgr, second, version, &second_runtime);

    auto first_pool = process_pool_snapshot(mgr, 101);
    auto second_pool = process_pool_snapshot(mgr, 102);
    ASSERT_EQ(first_pool.size(), 1);
    ASSERT_EQ(second_pool.size(), 1);
    EXPECT_NE(first_pool[0]->get_child_pid(), second_pool[0]->get_child_pid());

    ProcessPtr first_client, second_client_1, second_client_2, second_client_3;
    ASSERT_TRUE(first_runtime->acquire_process(&first_client).ok());
    ASSERT_TRUE(second_runtime->acquire_process(&second_client_1).ok());
    EXPECT_NE(first_client, second_client_1);

    // Holding second_client_1 makes slot 0 busy, so the next acquisition expands pool 102 to 2.
    ASSERT_TRUE(second_runtime->acquire_process(&second_client_2).ok());
    auto scaled_second_pool = process_pool_snapshot(mgr, 102);
    ASSERT_EQ(scaled_second_pool.size(), std::min(second.pool_size, CpuInfo::num_cores()));
    if (CpuInfo::num_cores() >= 2) {
        EXPECT_NE(second_client_1->get_child_pid(), second_client_2->get_child_pid());
    }
    for (const auto& process : scaled_second_pool) {
        ASSERT_NE(process, nullptr);
        EXPECT_NE(first_pool[0]->get_child_pid(), process->get_child_pid());
    }

    // Once pool 102 reaches pool_size, additional concurrent calls share existing processes.
    ASSERT_TRUE(second_runtime->acquire_process(&second_client_3).ok());
    EXPECT_EQ(process_pool_snapshot(mgr, 102).size(),
              std::min(second.pool_size, CpuInfo::num_cores()));
}

TEST_F(PythonServerTest, DroppedInlineRuntimeRejectsAllClientTypesAndAllowsFreshAcquisition) {
    PythonServerManager mgr;
    auto version = unused_version();
    auto meta = make_meta(test_meta(version).id, 1, -1);
    meta.type = PythonUDFLoadType::INLINE;
    auto runtime = mgr.get_runtime(meta, version, nullptr).value();
    EXPECT_TRUE(mgr._process_pools.contains(meta.id));
    mgr.drop_function(meta.id);

    expect_all_client_types_rejected(
            [&](auto* client) { return mgr.get_client(runtime, meta, client); });
    EXPECT_TRUE(mgr._process_pools.empty());
    EXPECT_EQ(0, runtime->active_clients);

    auto recovered = mgr.get_runtime(meta, version, nullptr).value();
    EXPECT_NE(runtime, recovered);
    EXPECT_EQ(PythonFunctionRuntime::PoolState::UNINITIALIZED, recovered->state);
    EXPECT_EQ(PythonFunctionRuntime::PoolState::STOPPED, runtime->state);
    EXPECT_TRUE(mgr._process_pools.contains(meta.id));
}

TEST_F(PythonServerTest, ConcurrentQueriesShareOneRuntimeAndDropStopsEveryReference) {
    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    auto meta = test_meta(version);
    std::promise<void> start;
    auto ready = start.get_future().share();
    std::vector<std::future<std::shared_ptr<PythonFunctionRuntime>>> queries;
    for (int i = 0; i < 8; ++i) {
        queries.emplace_back(std::async(std::launch::async, [&]() {
            ready.wait();
            return mgr.get_runtime(meta, version, nullptr).value();
        }));
    }
    start.set_value();
    auto runtime = queries.front().get();
    for (size_t i = 1; i < queries.size(); ++i) {
        EXPECT_EQ(runtime, queries[i].get());
    }
    mgr.drop_function(meta.id);
    EXPECT_FALSE(runtime->acquire_client().ok());
    EXPECT_TRUE(mgr._process_pools.empty());
}

TEST_F(PythonServerTest, DropPackageRetainsFilesUntilLastReferenceReleased) {
    UserFunctionCache cache;
    std::shared_ptr<UserFunctionCacheEntry> entry;
    std::string location;
    load_package(cache, 12345, &location, &entry);
    EXPECT_TRUE(cache._entry_map.contains(12345));
    cache.drop_function_cache(12345);
    EXPECT_TRUE(cache._entry_map.empty());
    EXPECT_TRUE(fs::exists(location));
    entry.reset();
    EXPECT_FALSE(fs::exists(location));
}

TEST_F(PythonServerTest, DroppedPackageRejectsNewClientsAfterPoolRemoval) {
    PythonServerManager mgr;
    auto version = unused_version();
    auto meta = test_meta(version);
    UserFunctionCache cache;
    std::shared_ptr<UserFunctionCacheEntry> entry;
    load_package(cache, meta.id, &meta.location, &entry);
    ASSERT_NE(nullptr, entry);
    auto process = create_sleep_process();
    auto pool = mgr.get_runtime(meta, version, entry).value();
    set_process_pool(mgr, meta, version, {process});
    ASSERT_TRUE(acquire_test_client(mgr, pool).ok());

    cache.drop_function_cache(meta.id);
    mgr.drop_function(meta.id);
    ASSERT_FALSE(mgr._process_pools.contains(meta.id));
    EXPECT_EQ(PythonFunctionRuntime::PoolState::STOPPED, pool->state);
    EXPECT_TRUE(process->is_alive());

    // Retained entry -> DROP -> request a new UDF/UDAF/UDTF client.
    expect_all_client_types_rejected(
            [&](auto* client) { return mgr.get_client(meta, version, client, nullptr, entry); });
    EXPECT_FALSE(mgr._process_pools.contains(meta.id));
    EXPECT_EQ(1, pool->active_clients);

    EXPECT_TRUE(process->is_alive());
    mgr.drop_function(meta.id);

    std::weak_ptr<PythonUDFProcess> process_lifetime = process;
    process.reset();
    release_test_client(mgr, pool);
    EXPECT_EQ(0, pool->active_clients);
    EXPECT_TRUE(process_lifetime.expired());
    EXPECT_TRUE(fs::exists(meta.location));
    pool.reset();
    entry.reset();
    EXPECT_FALSE(fs::exists(meta.location));
}

TEST_F(PythonServerTest, DropReleasesIdleProcessesRegardlessOfAutoSuspend) {
    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    for (int64_t timeout : {-1, 0, 3600}) {
        auto meta = test_meta(version);
        meta.id = 3000 + timeout;
        meta.auto_suspend = timeout;
        auto process = create_sleep_process();
        std::weak_ptr<PythonUDFProcess> process_lifetime = process;
        set_process_pool(mgr, meta, version, {process});
        process.reset();
        mgr.drop_function(meta.id);
        EXPECT_FALSE(mgr._process_pools.contains(meta.id));
        EXPECT_TRUE(process_lifetime.expired());
    }
}

TEST_F(PythonServerTest, DropBeforeFirstPoolRejectsRetainedPackage) {
    PythonServerManager mgr;
    UserFunctionCache cache;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    auto meta = test_meta(version);
    std::shared_ptr<UserFunctionCacheEntry> entry;
    load_package(cache, meta.id, &meta.location, &entry);
    ASSERT_NE(nullptr, entry);
    cache.drop_function_cache(meta.id);
    mgr.drop_function(meta.id);

    auto result = mgr.get_runtime(meta, version, entry);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(std::string::npos, result.error().to_string().find("is being deleted"));
    EXPECT_TRUE(mgr._process_pools.empty());
    EXPECT_TRUE(fs::exists(meta.location));
    entry.reset();
    EXPECT_FALSE(fs::exists(meta.location));
}

TEST_F(PythonServerTest, DropBetweenPoolRegistrationAndEntryCheckRejectsPool) {
    PythonServerManager mgr;
    UserFunctionCache cache;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    auto meta = test_meta(version);
    std::shared_ptr<UserFunctionCacheEntry> entry;
    load_package(cache, meta.id, &meta.location, &entry);
    ASSERT_NE(nullptr, entry);
    auto* sync_point = SyncPoint::get_instance();
    const std::string point = "PythonServerManager::get_runtime:before_register";
    Defer clear {[&]() {
        sync_point->disable_processing();
        sync_point->clear_call_back(point);
    }};
    sync_point->set_call_back(point, [&](auto&&) { cache.drop_function_cache(meta.id); });
    sync_point->enable_processing();

    auto result = mgr.get_runtime(meta, version, entry);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(std::string::npos, result.error().to_string().find("is being deleted"));
    EXPECT_TRUE(mgr._process_pools.empty());
}

TEST_F(PythonServerTest, LastClientClosesDroppedProcessWithoutHealthCheck) {
    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    auto meta = test_meta(version);
    auto process = create_sleep_process();
    set_process_pool(mgr, meta, version, {process});
    PythonClient client;
    auto runtime = mgr.get_runtime(meta, version, nullptr).value();
    client.attach_runtime(runtime);
    ASSERT_TRUE(runtime->acquire_client().ok());
    client._process = process;
    std::weak_ptr<PythonUDFProcess> process_lifetime = process;
    mgr.drop_function(meta.id);
    EXPECT_TRUE(process->is_alive());
    EXPECT_EQ(1, used_process_count(mgr));
    process.reset();
    ASSERT_TRUE(client.close().ok());
    EXPECT_TRUE(process_lifetime.expired());
    EXPECT_TRUE(process_pool_snapshot(mgr, meta.id).empty());
    EXPECT_EQ(0, used_process_count(mgr));
}

TEST_F(PythonServerTest, ConcurrentDropAndPoolAcquisitionLeaveNoRegisteredPool) {
    PythonServerManager mgr;
    UserFunctionCache cache;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    auto meta = test_meta(version);
    std::shared_ptr<UserFunctionCacheEntry> entry;
    load_package(cache, meta.id, &meta.location, &entry);
    ASSERT_NE(nullptr, entry);
    std::promise<void> start;
    auto ready = start.get_future().share();
    using PoolResult = Result<std::shared_ptr<PythonFunctionRuntime>>;
    std::vector<std::future<PoolResult>> acquisitions;
    for (int i = 0; i < 8; ++i) {
        acquisitions.emplace_back(std::async(std::launch::async, [&]() {
            ready.wait();
            return mgr.get_runtime(meta, version, entry);
        }));
    }
    auto drop = std::async(std::launch::async, [&]() {
        ready.wait();
        cache.drop_function_cache(meta.id);
        mgr.drop_function(meta.id);
    });
    start.set_value();
    drop.get();
    for (auto& acquisition : acquisitions) {
        auto result = acquisition.get();
        if (result.has_value()) {
            EXPECT_EQ(PythonFunctionRuntime::PoolState::STOPPED, result.value()->state);
        } else {
            EXPECT_NE(std::string::npos, result.error().to_string().find("is being deleted"));
        }
    }
    EXPECT_TRUE(mgr._process_pools.empty());
    entry.reset();
    EXPECT_FALSE(fs::exists(meta.location));
}

TEST_F(PythonServerTest, DropDefersProcessCleanupAndDoesNotAffectOtherFunction) {
    PythonServerManager mgr;
    auto version = unused_version();
    auto active = create_sleep_process();
    set_process_pool(mgr, make_meta(101), version, {active});
    auto pool101 = mgr.get_runtime(make_meta(101), version, nullptr).value();
    ASSERT_TRUE(acquire_test_client(mgr, pool101).ok());
    set_process_pool(mgr, make_meta(102), version, {create_sleep_process()});
    mgr.drop_function(101);
    EXPECT_TRUE(active->is_alive());
    EXPECT_TRUE(process_pool_snapshot(mgr, 101).empty());
    EXPECT_EQ(process_pool_snapshot(mgr, 102).size(), 1);
    std::weak_ptr<PythonUDFProcess> process_lifetime = active;
    active.reset();
    release_test_client(mgr, pool101);
    EXPECT_TRUE(process_lifetime.expired());
}

TEST_F(PythonServerTest, DroppedClientProcessesRemainCountedUntilReleased) {
    check_dropped_process_memory(false);
}

TEST_F(PythonServerTest, RepairedDroppedClientProcessesRemainCountedUntilReleased) {
    check_dropped_process_memory(true);
}

TEST_F(PythonServerTest, DropDuringInitializationKeepsPeriodicMemoryAccounting) {
    if (CpuInfo::num_cores() < 2) {
        GTEST_SKIP() << "A usable worker and an initializing worker require a pool of at least two";
    }
    setup_doris_home();
    auto python_path = create_fake_python_with_socket_creation();
    PythonVersion version("3.9.16", test_dir_, python_path);
    PythonServerManager mgr;
    struct ForkBarrier {
        std::mutex mutex;
        std::condition_variable cv;
        int entries = 0;
        bool released = false;
    };
    auto barrier = std::make_shared<ForkBarrier>();
    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_point {[barrier, sync_point]() {
        {
            std::scoped_lock lock(barrier->mutex);
            barrier->released = true;
        }
        barrier->cv.notify_all();
        sync_point->disable_processing();
        sync_point->clear_call_back("PythonUDFProcess::create:before_process_start");
    }};
    sync_point->set_call_back("PythonUDFProcess::create:before_process_start", [barrier](auto&&) {
        std::unique_lock lock(barrier->mutex);
        if (++barrier->entries == 2) {
            barrier->cv.wait(lock, [&]() { return barrier->released; });
        }
    });
    sync_point->enable_processing();
    auto meta = test_meta(version);
    meta.pool_size = 2;
    auto pool = initialize_runtime(mgr, meta, version);
    ASSERT_TRUE(pool.has_value()) << pool.error().to_string();
    ASSERT_TRUE(acquire_test_client(mgr, pool.value()).ok());
    ProcessPtr client_process;
    ASSERT_TRUE(pool.value()->acquire_process(&client_process).ok());
    mgr.drop_function(meta.id);
    ASSERT_TRUE(client_process->is_alive());

    // Exercise the real periodic sampler: no explicit _refresh_memory_stats() call.
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(35);
    while (mgr._mem_tracker.consumption() == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    EXPECT_GT(mgr._mem_tracker.consumption(), 0);
    client_process.reset();
    release_test_client(mgr, pool.value());
}

TEST_F(PythonServerTest, ShutdownStopsDroppedClientProcesses) {
    auto version = fake_socket_version();
    PythonServerManager mgr;
    auto meta = test_meta(version);
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, meta, version, &pool);
    ASSERT_TRUE(acquire_test_client(mgr, pool).ok());
    ProcessPtr client_process;
    ASSERT_TRUE(pool->acquire_process(&client_process).ok());
    mgr.drop_function(meta.id);
    ASSERT_TRUE(client_process->is_alive());

    mgr.shutdown();
    EXPECT_FALSE(client_process->is_alive());
}

TEST_F(PythonServerTest, AutoSuspendDestroysIdleProcessesAndAllowsRecreation) {
    auto version = fake_socket_version();
    PythonServerManager mgr;
    auto meta = make_meta(test_meta(version).id, 1, 0);
    std::shared_ptr<PythonFunctionRuntime> old_pool;
    start_pool(mgr, meta, version, &old_pool);
    auto process = process_pool_snapshot(mgr, meta.id).front();
    ASSERT_TRUE(process->is_alive());

    mgr._reclaim_idle_pools(std::chrono::steady_clock::now());
    EXPECT_FALSE(process->is_alive());
    EXPECT_TRUE(process_pool_snapshot(mgr, meta.id).empty());
    auto reopened = initialize_runtime(mgr, meta, version);
    ASSERT_TRUE(reopened.has_value()) << reopened.error().to_string();
    EXPECT_EQ(old_pool, reopened.value());
}

TEST_F(PythonServerTest, ExplicitMinusOneKeepsIdleProcessesAlive) {
    PythonServerManager mgr;
    auto version = unused_version();
    auto meta = make_meta(test_meta(version).id, 1, -1);
    auto process = create_sleep_process();
    set_process_pool(mgr, meta, version, {process});
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now() + std::chrono::hours(24));
    EXPECT_TRUE(process->is_alive());
}

TEST_F(PythonServerTest, AutoSuspendWaitsForLastClientAndStartsANewIdlePeriod) {
    PythonServerManager mgr;
    auto version = unused_version();
    auto meta = make_meta(test_meta(version).id, 1, 3);
    auto process = create_sleep_process();
    set_process_pool(mgr, meta, version, {process});
    auto pool = mgr.get_runtime(meta, version, nullptr).value();
    ASSERT_TRUE(acquire_test_client(mgr, pool).ok());
    ASSERT_TRUE(acquire_test_client(mgr, pool).ok());
    EXPECT_EQ(2, pool->active_clients);
    auto future = std::chrono::steady_clock::now() + std::chrono::hours(24);
    mgr._reclaim_idle_pools(future);
    EXPECT_TRUE(process->is_alive());
    release_test_client(mgr, pool);
    EXPECT_EQ(1, pool->active_clients);
    mgr._reclaim_idle_pools(future);
    EXPECT_TRUE(process->is_alive());
    release_test_client(mgr, pool);
    EXPECT_EQ(0, pool->active_clients);
    mgr._reclaim_idle_pools(pool->idle_since + std::chrono::seconds(2));
    EXPECT_TRUE(process->is_alive());
    mgr._reclaim_idle_pools(pool->idle_since + std::chrono::seconds(3));
    EXPECT_FALSE(process->is_alive());
    const auto generation = pool->pool_generation;
    mgr._reclaim_idle_pools(pool->idle_since + std::chrono::seconds(33));
    EXPECT_EQ(generation, pool->pool_generation);
    EXPECT_EQ(PythonFunctionRuntime::PoolState::UNINITIALIZED, pool->state);
    EXPECT_TRUE(pool->processes.empty());
}

TEST_F(PythonServerTest, AutoSuspendClientCloseReleasesUsageWithoutAWriter) {
    PythonServerManager mgr;
    auto version = unused_version();
    auto meta = make_meta(test_meta(version).id, 1, 0);
    auto process = create_sleep_process();
    set_process_pool(mgr, meta, version, {process});
    PythonClient client;
    auto pool = mgr.get_runtime(meta, version, nullptr).value();
    ASSERT_TRUE(acquire_test_client(mgr, pool).ok());
    client.attach_runtime(pool);
    client._process = process;
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now());
    EXPECT_TRUE(process->is_alive());
    ASSERT_TRUE(client.close().ok());
    EXPECT_EQ(0, pool->active_clients);
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now());
    EXPECT_FALSE(process->is_alive());
}

TEST_F(PythonServerTest, AutoSuspendInitializationFailureReleasesUsage) {
    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/missing_python");
    auto meta = test_meta(version);
    meta.auto_suspend = 0;
    std::shared_ptr<PythonUDFClient> client;
    EXPECT_FALSE(mgr.get_client(meta, version, &client).ok());
    std::shared_ptr<PythonFunctionRuntime> pool;
    {
        std::scoped_lock lock(mgr._pools_mutex);
        pool = mgr._process_pools.at(meta.id);
    }
    EXPECT_EQ(0, pool->active_clients);
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now());
    EXPECT_TRUE(process_pool_snapshot(mgr, meta.id).empty());
}

TEST_F(PythonServerTest, AutoSuspendProtectsClientInitialization) {
    setup_doris_home();
    auto python_path = create_fake_python_with_socket_creation();
    PythonVersion version("3.9.16", test_dir_, python_path);
    PythonServerManager mgr;
    auto meta = test_meta(version);
    meta.auto_suspend = 0;
    std::promise<void> started;
    std::promise<void> resume;
    auto resumed = resume.get_future().share();
    auto* sync_point = SyncPoint::get_instance();
    sync_point->set_call_back("PythonUDFProcess::create:before_process_start", [&](auto&&) {
        started.set_value();
        resumed.wait();
    });
    sync_point->enable_processing();
    Defer cleanup {[&]() {
        sync_point->disable_processing();
        sync_point->clear_call_back("PythonUDFProcess::create:before_process_start");
    }};
    auto opening = std::async(std::launch::async, [&]() {
        std::shared_ptr<PythonUDFClient> client;
        return mgr.get_client(meta, version, &client);
    });
    EXPECT_EQ(std::future_status::ready, started.get_future().wait_for(std::chrono::seconds(5)));
    std::shared_ptr<PythonFunctionRuntime> pool;
    {
        std::scoped_lock lock(mgr._pools_mutex);
        pool = mgr._process_pools.at(meta.id);
    }
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now() + std::chrono::hours(24));
    EXPECT_EQ(1, pool->active_clients);
    EXPECT_NE(PythonFunctionRuntime::PoolState::STOPPED, pool->state);
    resume.set_value();
    // Either an initialization error or client destruction must release usage.
    (void)opening.get();
    EXPECT_EQ(0, pool->active_clients);
}

TEST_F(PythonServerTest, AutoSuspendMonitorTerminatesAnIdleProcess) {
    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    auto meta = test_meta(version);
    meta.auto_suspend = 0;
    auto process = create_sleep_process();
    set_process_pool(mgr, meta, version, {process});
    // A zero timeout becomes eligible immediately, but reclamation waits for the monitor scan.
    std::this_thread::sleep_for(std::chrono::seconds(2));
    EXPECT_EQ(1, used_process_count(mgr));
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(40);
    while (used_process_count(mgr) > 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_EQ(0, used_process_count(mgr));
    EXPECT_FALSE(process->is_alive());
    EXPECT_TRUE(process_pool_snapshot(mgr, meta.id).empty());
}

TEST_F(PythonServerTest, CheckAndRecreateProcessesRecreatesDeadProcess) {
    auto version = fake_socket_version();
    test_pool_size_ = 3;

    PythonServerManager mgr;
    ProcessPtr alive_process;
    create_alive_process(version, &alive_process);

    ProcessPtr dead_process;
    create_dead_process(version, &dead_process);
    pid_t dead_pid_before = dead_process->get_child_pid();

    set_process_pool(mgr, test_meta(version), version, {alive_process, dead_process, nullptr});
    mgr._check_and_recreate_processes();

    auto pool_snapshot = process_pool_snapshot(mgr, test_meta(version).id);
    ASSERT_EQ(pool_snapshot.size(), 3);
    EXPECT_EQ(pool_snapshot[0], alive_process);

    ProcessPtr recreated = pool_snapshot[1];
    ASSERT_NE(recreated, nullptr);
    EXPECT_TRUE(recreated->is_alive());
    EXPECT_NE(recreated->get_child_pid(), dead_pid_before);
    ASSERT_NE(pool_snapshot[2], nullptr);
    EXPECT_TRUE(pool_snapshot[2]->is_alive());

    mgr.shutdown();
}

TEST_F(PythonServerTest, CheckAndRecreateProcessesSkipsRepairingPool) {
    auto version = fake_socket_version();
    test_pool_size_ = 1;

    PythonServerManager mgr;
    ProcessPtr dead_process;
    create_dead_process(version, &dead_process);
    pid_t dead_pid = dead_process->get_child_pid();

    set_process_pool(mgr, test_meta(version), version, {dead_process});
    auto pool_result = mgr.get_runtime(test_meta(version), version, nullptr);
    ASSERT_TRUE(pool_result.has_value()) << pool_result.error().to_string();
    {
        std::lock_guard<std::mutex> lock(pool_result.value()->mutex);
        pool_result.value()->repairing = true;
    }

    mgr._check_and_recreate_processes();

    auto pool_snapshot = process_pool_snapshot(mgr, test_meta(version).id);
    ASSERT_EQ(pool_snapshot.size(), 1);
    ASSERT_NE(pool_snapshot[0], nullptr);
    EXPECT_FALSE(pool_snapshot[0]->is_alive());
    EXPECT_EQ(pool_snapshot[0]->get_child_pid(), dead_pid);
    {
        std::lock_guard<std::mutex> lock(pool_result.value()->mutex);
        pool_result.value()->repairing = false;
    }

    mgr.shutdown();
}

TEST_F(PythonServerTest, CheckAndRecreateProcessesSkipsUninitializedPool) {
    auto version = fake_socket_version();
    test_pool_size_ = 1;

    PythonServerManager mgr;
    ProcessPtr dead_process;
    create_dead_process(version, &dead_process);
    pid_t dead_pid = dead_process->get_child_pid();

    set_process_pool(mgr, test_meta(version), version, {dead_process}, false);
    mgr._check_and_recreate_processes();

    auto pool_snapshot = process_pool_snapshot(mgr, test_meta(version).id);
    ASSERT_EQ(pool_snapshot.size(), 1);
    ASSERT_NE(pool_snapshot[0], nullptr);
    EXPECT_FALSE(pool_snapshot[0]->is_alive());
    EXPECT_EQ(pool_snapshot[0]->get_child_pid(), dead_pid);

    mgr.shutdown();
}

TEST_F(PythonServerTest, CheckAndRecreateProcessesKeepsDeadSlotsWhenRecreateFails) {
    auto live_version = fake_socket_version();
    test_pool_size_ = 2;

    PythonServerManager mgr;
    ProcessPtr dead_process_1;
    ProcessPtr dead_process_2;
    create_dead_process(live_version, &dead_process_1);
    create_dead_process(live_version, &dead_process_2);

    auto invalid_version = unused_version("bin/nonexistent_python");
    set_process_pool(mgr, test_meta(invalid_version), invalid_version,
                     {dead_process_1, dead_process_2});

    mgr._check_and_recreate_processes();

    auto pool_snapshot = process_pool_snapshot(mgr, test_meta(invalid_version).id);
    ASSERT_EQ(pool_snapshot.size(), 2);
    EXPECT_FALSE(pool_snapshot[0]->is_alive());
    EXPECT_FALSE(pool_snapshot[1]->is_alive());

    mgr.shutdown();
}

TEST_F(PythonServerTest, ReadProcessMemoryCurrentProcessSucceeds) {
    PythonServerManager mgr;
    size_t rss_bytes = 0;

    Status status = mgr._read_process_memory(getpid(), &rss_bytes);

    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_GT(rss_bytes, 0);
}

TEST_F(PythonServerTest, ReadProcessMemoryInvalidPidFails) {
    PythonServerManager mgr;
    size_t rss_bytes = 0;

    Status status = mgr._read_process_memory(-1, &rss_bytes);

    EXPECT_FALSE(status.ok());
    // The message names where the memory is read from on each platform.
#ifdef __APPLE__
    EXPECT_NE(status.to_string().find("task info of pid -1"), std::string::npos) << status;
#else
    EXPECT_NE(status.to_string().find("/proc/-1/statm"), std::string::npos) << status;
#endif
}

TEST_F(PythonServerTest, MaxPythonProcessNumEvictsLeastRecentlyUsedIdlePool) {
    test::set_config(config::max_python_process_num, 2);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool1, pool2, pool3;
    start_pool(mgr, make_meta(4001), version, &pool1);
    start_pool(mgr, make_meta(4002), version, &pool2);
    auto proc1 = process_pool_snapshot(mgr, 4001).front();
    auto proc2 = process_pool_snapshot(mgr, 4002).front();
    ASSERT_TRUE(proc1->is_alive() && proc2->is_alive());

    // Re-access pool1 so pool2 becomes the least recently used idle pool.
    ASSERT_TRUE(acquire_test_client(mgr, pool1).ok());
    release_test_client(mgr, pool1);

    start_pool(mgr, make_meta(4003), version, &pool3);
    EXPECT_TRUE(proc1->is_alive());
    EXPECT_FALSE(proc2->is_alive());
    EXPECT_EQ(PythonFunctionRuntime::PoolState::UNINITIALIZED, pool2->state);
    EXPECT_TRUE(process_pool_snapshot(mgr, 4002).empty());
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4001).size());
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4003).size());
    EXPECT_EQ(2, used_process_count(mgr));

    mgr.shutdown();
    EXPECT_EQ(0, used_process_count(mgr));
}

TEST_F(PythonServerTest, MaxPythonProcessNumEvictsNormalIdlePoolsBeforeResidentPools) {
    test::set_config(config::max_python_process_num, 2);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> resident_pool, normal_pool, third_pool, fourth_pool;
    start_pool(mgr, make_meta(4051, 1, -1), version, &resident_pool);
    start_pool(mgr, make_meta(4052, 1, 14400), version, &normal_pool);
    auto resident_proc = process_pool_snapshot(mgr, 4051).front();
    auto normal_proc = process_pool_snapshot(mgr, 4052).front();
    ASSERT_TRUE(resident_proc->is_alive() && normal_proc->is_alive());

    // normal_meta was used more recently than resident_meta, yet normal_meta must be evicted first.
    start_pool(mgr, make_meta(4053, 1, 14400), version, &third_pool);
    auto third_proc = process_pool_snapshot(mgr, 4053).front();
    EXPECT_TRUE(resident_proc->is_alive());
    EXPECT_FALSE(normal_proc->is_alive());
    EXPECT_EQ(PythonFunctionRuntime::PoolState::UNINITIALIZED, normal_pool->state);
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4051).size());
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4053).size());
    EXPECT_EQ(2, used_process_count(mgr));

    // When capacity shrinks further, both normal and resident idle pools are evicted as needed.
    test::set_config(config::max_python_process_num, 1);
    start_pool(mgr, make_meta(4054), version, &fourth_pool);
    EXPECT_FALSE(third_proc->is_alive());
    EXPECT_FALSE(resident_proc->is_alive());
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4054).size());
    EXPECT_EQ(1, used_process_count(mgr));

    mgr.shutdown();
    EXPECT_EQ(0, used_process_count(mgr));
}

TEST_F(PythonServerTest, MaxPythonProcessNumEvictsIdlePoolWithMinusOneAutoSuspend) {
    test::set_config(config::max_python_process_num, 1);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool1, pool2;
    start_pool(mgr, make_meta(4011, 1, -1), version, &pool1);
    auto proc1 = process_pool_snapshot(mgr, 4011).front();
    ASSERT_TRUE(proc1->is_alive());

    start_pool(mgr, make_meta(4012), version, &pool2);
    EXPECT_FALSE(proc1->is_alive());
    EXPECT_EQ(PythonFunctionRuntime::PoolState::UNINITIALIZED, pool1->state);
    EXPECT_TRUE(process_pool_snapshot(mgr, 4011).empty());
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4012).size());
    EXPECT_EQ(1, used_process_count(mgr));

    mgr.shutdown();
}

TEST_F(PythonServerTest, MaxPythonProcessNumSkipsActivePoolsAndUsesRemainingCapacity) {
    test::set_config(config::max_python_process_num, 2);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool1, pool2, pool3;
    start_pool(mgr, make_meta(4021), version, &pool1);
    ASSERT_TRUE(acquire_test_client(mgr, pool1).ok());
    start_pool(mgr, make_meta(4022), version, &pool2);
    auto proc1 = process_pool_snapshot(mgr, 4021).front();
    auto proc2 = process_pool_snapshot(mgr, 4022).front();

    {
        std::scoped_lock lock1(pool1->mutex);
        pool1->idle_since = std::chrono::steady_clock::now() - std::chrono::seconds(100);
    }

    start_pool(mgr, make_meta(4023, 2), version, &pool3);
    EXPECT_TRUE(proc1->is_alive());
    EXPECT_FALSE(proc2->is_alive());
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4021).size());
    EXPECT_TRUE(process_pool_snapshot(mgr, 4022).empty());
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4023).size());
    EXPECT_EQ(2, used_process_count(mgr));

    release_test_client(mgr, pool1);
    mgr.shutdown();
}

TEST_F(PythonServerTest, MaxPythonProcessNumRejectsWhenAllPoolsBusyAndRecoversAfterRelease) {
    test::set_config(config::max_python_process_num, 1);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool1, pool2;
    start_pool(mgr, make_meta(4031), version, &pool1);
    ASSERT_TRUE(acquire_test_client(mgr, pool1).ok());
    auto proc1 = process_pool_snapshot(mgr, 4031).front();

    auto rejected = initialize_runtime(mgr, make_meta(4032), version);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::SERVICE_UNAVAILABLE, rejected.error().code());
    EXPECT_NE(std::string::npos, rejected.error().to_string().find("Python process limit (1)"));
    EXPECT_TRUE(proc1->is_alive());
    EXPECT_EQ(1, used_process_count(mgr));

    release_test_client(mgr, pool1);
    start_pool(mgr, make_meta(4032), version, &pool2);
    EXPECT_FALSE(proc1->is_alive());
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4032).size());
    EXPECT_EQ(1, used_process_count(mgr));

    mgr.shutdown();
}

TEST_F(PythonServerTest, MaxPythonProcessNumReleasesQuotaAcrossReclaimDropFailureAndUnlimitedMode) {
    test::set_config(config::max_python_process_num, 2);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    auto meta1 = make_meta(4041, 2, 0);
    start_pool(mgr, meta1, version);
    EXPECT_EQ(1, used_process_count(mgr));

    mgr._reclaim_idle_pools(std::chrono::steady_clock::now());
    EXPECT_EQ(0, used_process_count(mgr));

    start_pool(mgr, meta1, version);
    mgr.drop_function(meta1.id);
    EXPECT_EQ(0, used_process_count(mgr));

    auto failed = initialize_runtime(mgr, make_meta(4042, 2), unused_version("missing_python"));
    EXPECT_FALSE(failed.has_value());
    ASSERT_TRUE(wait_for_pool_initialization_finished(mgr, 4042, std::chrono::seconds(5)));
    EXPECT_EQ(0, used_process_count(mgr));

    test::set_config(config::max_python_process_num, -1);
    const size_t cores = static_cast<size_t>(std::max(1, CpuInfo::num_cores()));
    for (size_t i = 0; i < cores; ++i) {
        set_process_pool(mgr, make_meta(4100 + static_cast<int64_t>(i)), version,
                         {create_sleep_process()});
    }
    start_pool(mgr, make_meta(4100 + static_cast<int64_t>(cores)), version);
    EXPECT_EQ(cores + 1, used_process_count(mgr));

    mgr.shutdown();
    EXPECT_EQ(0, used_process_count(mgr));
}

TEST_F(PythonServerTest, MaxPythonProcessNumKeepsRetainedDroppedProcessChargedUntilExit) {
    test::set_config(config::max_python_process_num, 1);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool1, pool2;
    start_pool(mgr, make_meta(4061, 1), version, &pool1);
    ASSERT_TRUE(acquire_test_client(mgr, pool1).ok());
    ProcessPtr retained_proc;
    ASSERT_TRUE(pool1->acquire_process(&retained_proc).ok());
    ASSERT_TRUE(retained_proc->is_alive());
    std::weak_ptr<PythonUDFProcess> proc_lifetime = retained_proc;
    EXPECT_EQ(1, used_process_count(mgr));

    mgr.drop_function(4061);
    EXPECT_TRUE(process_pool_snapshot(mgr, 4061).empty());
    EXPECT_TRUE(retained_proc->is_alive());
    EXPECT_EQ(1, used_process_count(mgr));

    auto rejected = initialize_runtime(mgr, make_meta(4062, 1), version);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::SERVICE_UNAVAILABLE, rejected.error().code());
    EXPECT_NE(std::string::npos, rejected.error().to_string().find("Python process limit (1)"));
    EXPECT_TRUE(retained_proc->is_alive());
    EXPECT_EQ(1, used_process_count(mgr));

    retained_proc.reset();
    release_test_client(mgr, pool1);
    EXPECT_TRUE(proc_lifetime.expired());
    EXPECT_EQ(0, used_process_count(mgr));

    start_pool(mgr, make_meta(4062, 1), version, &pool2);
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4062).size());
    EXPECT_EQ(1, used_process_count(mgr));

    if (CpuInfo::num_cores() >= 2) {
        mgr.shutdown();
        test::set_config(config::max_python_process_num, 2);
        PythonServerManager mgr2;
        std::shared_ptr<PythonFunctionRuntime> pool3;
        start_pool(mgr2, make_meta(4063, 2), version, &pool3);
        ASSERT_EQ(1, used_process_count(mgr2));
        ASSERT_TRUE(acquire_test_client(mgr2, pool3).ok());
        ProcessPtr held_proc, extra_proc;
        ASSERT_TRUE(pool3->acquire_process(&held_proc).ok());
        ASSERT_TRUE(pool3->acquire_process(&extra_proc).ok());
        ASSERT_EQ(2, used_process_count(mgr2));
        EXPECT_NE(held_proc->get_child_pid(), extra_proc->get_child_pid());
        extra_proc.reset();
        std::weak_ptr<PythonUDFProcess> held_lifetime = held_proc;
        std::weak_ptr<PythonUDFProcess> unheld_lifetime;
        {
            auto procs = process_pool_snapshot(mgr2, 4063);
            ASSERT_EQ(2, procs.size());
            unheld_lifetime = (procs[0] == held_proc) ? procs[1] : procs[0];
        }

        mgr2.drop_function(4063);
        EXPECT_TRUE(unheld_lifetime.expired());
        EXPECT_FALSE(held_lifetime.expired());
        EXPECT_TRUE(held_proc->is_alive());
        EXPECT_EQ(1, used_process_count(mgr2));

        held_proc.reset();
        release_test_client(mgr2, pool3);
        EXPECT_TRUE(held_lifetime.expired());
        EXPECT_EQ(0, used_process_count(mgr2));
        mgr2.shutdown();
    }

    mgr.shutdown();
    EXPECT_EQ(0, used_process_count(mgr));
}

TEST_F(PythonServerTest, MaxPythonProcessNumShutsDownEvictedProcessBeforeStartingReplacement) {
    test::set_config(config::max_python_process_num, 1);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool1, pool2;
    start_pool(mgr, make_meta(4071, 1), version, &pool1);
    auto old_proc = process_pool_snapshot(mgr, 4071).front();
    ASSERT_TRUE(old_proc->is_alive());

    bool callback_ran = false;
    bool old_alive_before_fork = true;
    size_t used_before_fork = 0;
    auto* sync_point = SyncPoint::get_instance();
    Defer clear_sync_point([sync_point]() {
        sync_point->disable_processing();
        sync_point->clear_call_back("PythonUDFProcess::create:before_process_start");
    });
    sync_point->set_call_back("PythonUDFProcess::create:before_process_start", [&](auto&&) {
        callback_ran = true;
        old_alive_before_fork = old_proc->is_alive();
        used_before_fork = used_process_count(mgr);
    });
    sync_point->enable_processing();

    start_pool(mgr, make_meta(4072, 1), version, &pool2);
    EXPECT_TRUE(callback_ran);
    EXPECT_FALSE(old_alive_before_fork);
    EXPECT_EQ(1, used_before_fork);
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4072).size());
    EXPECT_EQ(1, used_process_count(mgr));

    mgr.shutdown();
    EXPECT_EQ(0, used_process_count(mgr));
}

TEST_F(PythonServerTest, MaxPythonProcessNumOnDemandAllowsMultipleFunctionsInSameQuery) {
    test::set_config(config::max_python_process_num, 3);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    // Simulates SELECT f(k), g(k) FROM t on a BE with cap=3 where each function has pool_size=3.
    std::shared_ptr<PythonFunctionRuntime> pool1, pool2;
    start_pool(mgr, make_meta(4081, 3), version, &pool1);
    ASSERT_TRUE(acquire_test_client(mgr, pool1).ok());
    ProcessPtr p1_a;
    ASSERT_TRUE(pool1->acquire_process(&p1_a).ok());
    EXPECT_EQ(1, used_process_count(mgr));

    start_pool(mgr, make_meta(4082, 3), version, &pool2);
    ASSERT_TRUE(acquire_test_client(mgr, pool2).ok());
    ProcessPtr p2_a;
    ASSERT_TRUE(pool2->acquire_process(&p2_a).ok());
    EXPECT_EQ(2, used_process_count(mgr));
    EXPECT_NE(p1_a->get_child_pid(), p2_a->get_child_pid());

    if (CpuInfo::num_cores() >= 2) {
        // Busy pool1 expands by 1 when cap allows.
        ProcessPtr p1_b;
        ASSERT_TRUE(pool1->acquire_process(&p1_b).ok());
        EXPECT_EQ(2, process_pool_snapshot(mgr, 4081).size());
        EXPECT_EQ(3, used_process_count(mgr));
        EXPECT_NE(p1_a->get_child_pid(), p1_b->get_child_pid());

        // Cap (3) is now full: busy pool2 shares its existing process instead of failing.
        ProcessPtr p2_b;
        ASSERT_TRUE(pool2->acquire_process(&p2_b).ok());
        EXPECT_EQ(p2_a->get_child_pid(), p2_b->get_child_pid());
        EXPECT_EQ(1, process_pool_snapshot(mgr, 4082).size());
        EXPECT_EQ(3, used_process_count(mgr));

        // Releasing p1_b frees an idle worker in pool1, so acquiring again reuses it directly.
        p1_b.reset();
        ProcessPtr p1_reused;
        ASSERT_TRUE(pool1->acquire_process(&p1_reused).ok());
        EXPECT_EQ(2, process_pool_snapshot(mgr, 4081).size());
        EXPECT_EQ(3, used_process_count(mgr));
        p1_reused.reset();
        p2_b.reset();
    }

    p1_a.reset();
    p2_a.reset();
    release_test_client(mgr, pool1);
    release_test_client(mgr, pool2);
    mgr.shutdown();
    EXPECT_EQ(0, used_process_count(mgr));
}

} // namespace doris
