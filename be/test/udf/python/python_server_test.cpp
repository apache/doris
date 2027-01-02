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
    struct SyncGate {
        std::mutex mu;
        std::condition_variable cv;
        int entered = 0;
        bool released = false;

        void notify() {
            std::scoped_lock lock(mu);
            ++entered;
            cv.notify_all();
        }

        void block() {
            std::unique_lock<std::mutex> lock(mu);
            ++entered;
            cv.notify_all();
            cv.wait(lock, [this]() { return released; });
        }

        bool wait_entered(int count = 1, std::chrono::seconds timeout = std::chrono::seconds(5)) {
            std::unique_lock<std::mutex> lock(mu);
            return cv.wait_for(lock, timeout, [this, count]() { return entered >= count; });
        }

        void release() {
            {
                std::scoped_lock lock(mu);
                released = true;
            }
            cv.notify_all();
        }
    };

    class ScopedSyncPoints {
    public:
        ~ScopedSyncPoints() {
            for (const auto& gate : _gates) {
                gate->release();
            }
            for (const auto& join_fn : _joins) {
                join_fn();
            }
            auto* sp = SyncPoint::get_instance();
            sp->disable_processing();
            for (const auto& point : _points) {
                sp->clear_call_back(point);
            }
        }

        std::shared_ptr<SyncGate> make_gate() {
            auto gate = std::make_shared<SyncGate>();
            _gates.push_back(gate);
            return gate;
        }

        void on(const std::string& point, std::function<void(std::vector<std::any>&&)> cb) {
            auto* sp = SyncPoint::get_instance();
            sp->set_call_back(point, std::move(cb));
            _points.push_back(point);
            sp->enable_processing();
        }

        void on_teardown(std::function<void()> fn) { _joins.push_back(std::move(fn)); }

    private:
        std::vector<std::shared_ptr<SyncGate>> _gates;
        std::vector<std::string> _points;
        std::vector<std::function<void()>> _joins;
    };

    std::string test_dir_;
    std::optional<std::string> original_doris_home_;
    int test_pool_size_ = 1;

    PythonFunctionRuntime::ColdStartSlotAcquirer cold_start_acquirer(PythonServerManager& mgr) {
        return [&mgr](const PythonFunctionRuntime* requester,
                      std::chrono::steady_clock::time_point deadline) {
            return mgr._acquire_slot_for_cold_start(requester, deadline);
        };
    }

    void set_process_pool(PythonServerManager& manager, const PythonUDFMeta& meta,
                          const PythonVersion& version, std::vector<ProcessPtr> processes) {
        auto runtime = manager.get_runtime(meta, version, nullptr).value();
        std::vector<PythonFunctionRuntime::ProcessSlot> old_slots;
        {
            std::scoped_lock lock(runtime->_mutex);
            old_slots.swap(runtime->_processes);
            for (auto& process : processes) {
                if (!process) {
                    continue;
                }
                if (process->is_alive()) {
                    auto permit = manager._quota->try_acquire();
                    EXPECT_TRUE(permit.has_value());
                    if (permit.has_value()) {
                        process->set_quota_permit_for_test(std::move(*permit));
                    }
                }
                runtime->_processes.push_back(PythonFunctionRuntime::ProcessSlot {
                        std::move(process), 0, std::chrono::steady_clock::now()});
            }
        }
        for (auto& slot : old_slots) {
            if (slot.process) {
                slot.process->shutdown();
            }
        }
    }

    size_t used_process_count(PythonServerManager& manager) { return manager._quota->used(); }

    Status acquire_test_process(PythonServerManager& manager,
                                const std::shared_ptr<PythonFunctionRuntime>& runtime,
                                ProcessPtr* process) {
        return runtime->acquire_process(process, cold_start_acquirer(manager));
    }

    void release_test_process(const std::shared_ptr<PythonFunctionRuntime>& runtime,
                              ProcessPtr* process) {
        if (process != nullptr && *process) {
            runtime->release_process(std::move(*process));
        }
    }

    size_t active_client_count(const std::shared_ptr<PythonFunctionRuntime>& runtime) {
        std::scoped_lock lock(runtime->_mutex);
        size_t total = 0;
        for (const auto& slot : runtime->_processes) {
            total += slot.active_clients;
        }
        return total;
    }

    std::vector<ProcessPtr> process_pool_snapshot(PythonServerManager& manager,
                                                  int64_t function_id) {
        std::scoped_lock map_lock(manager._pools_mutex);
        auto iter = manager._process_pools.find(function_id);
        if (iter == manager._process_pools.end()) {
            return {};
        }
        std::scoped_lock lock(iter->second->_mutex);
        std::vector<ProcessPtr> result;
        result.reserve(iter->second->_processes.size());
        for (const auto& slot : iter->second->_processes) {
            result.push_back(slot.process);
        }
        return result;
    }

    Result<std::shared_ptr<PythonFunctionRuntime>> initialize_runtime(
            PythonServerManager& manager, const PythonUDFMeta& meta, const PythonVersion& version) {
        auto runtime = manager.get_runtime(meta, version, nullptr);
        if (!runtime.has_value()) {
            return runtime;
        }
        ProcessPtr process;
        RETURN_IF_ERROR_RESULT(acquire_test_process(manager, runtime.value(), &process));
        runtime.value()->release_process(std::move(process));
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
        if (!test_dir_.empty() && fs::exists(test_dir_)) {
            fs::remove_all(test_dir_);
        }
        if (original_doris_home_) {
            setenv("DORIS_HOME", original_doris_home_->c_str(), 1);
        } else {
            unsetenv("DORIS_HOME");
        }
    }

    void check_dropped_process_memory(bool recreate) {
        auto version = fake_socket_version();
        SCOPED_TRACE(recreate ? "recreated process" : "initial process");
        PythonServerManager mgr;
        auto meta = test_meta(version);
        std::shared_ptr<PythonFunctionRuntime> pool;
        start_pool(mgr, meta, version, &pool);

        ProcessPtr client_process;
        ASSERT_TRUE(acquire_test_process(mgr, pool, &client_process).ok());
        if (recreate) {
            client_process->shutdown();
            release_test_process(pool, &client_process);
            ASSERT_TRUE(acquire_test_process(mgr, pool, &client_process).ok());
        }
        mgr._refresh_memory_stats();
        ASSERT_GT(mgr._mem_tracker.consumption(), 0);

        std::weak_ptr<PythonUDFProcess> process_lifetime = client_process;
        mgr.drop_function(meta.id);
        EXPECT_TRUE(process_pool_snapshot(mgr, meta.id).empty());
        ASSERT_TRUE(client_process->is_alive());
        mgr._refresh_memory_stats();
        EXPECT_GT(mgr._mem_tracker.consumption(), 0);

        release_test_process(pool, &client_process);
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

    std::string install_fake_python(const std::string& binary_name = "python3") {
        std::string bin_dir = test_dir_ + "/bin";
        std::string python_path = bin_dir + "/" + binary_name;
        fs::create_directories(bin_dir);
        fs::remove(python_path);
        fs::create_symlink("/bin/bash", python_path);
        return python_path;
    }

    void write_fake_server(const std::string& script) {
        std::string server_path = test_dir_ + "/plugins/python_udf/python_server.py";
        fs::create_directories(fs::path(server_path).parent_path());
        {
            std::ofstream ofs(server_path + ".tmp");
            ofs << script;
        }
        fs::rename(server_path + ".tmp", server_path);
    }

    static constexpr const char* kServerCreatingSocket =
            "SOCKET_FILE=\"${1#grpc+unix://}_$$.sock\"\n"
            ": > \"$SOCKET_FILE\"\n"
            "trap 'rm -f \"$SOCKET_FILE\"; exit 0' TERM INT\n"
            "while true; do sleep 1; done\n";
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

    void setup_doris_home() {
        setenv("DORIS_HOME", test_dir_.c_str(), 1);
        write_fake_server("exit 0\n");
    }

    ProcessPtr create_sleep_process(bool ignore_term = false) {
        bp::ipstream output_stream;
        if (ignore_term) {
            bp::child child("/bin/bash", "-c", "trap '' TERM; exec sleep 60",
                            bp::std_out > output_stream, bp::std_err > bp::null);
            return std::make_shared<PythonUDFProcess>(std::move(child), std::move(output_stream));
        }
        std::string sleep_path = fs::exists("/bin/sleep") ? "/bin/sleep" : "/usr/bin/sleep";
        bp::child child(sleep_path, "60", bp::std_out > output_stream, bp::std_err > bp::null);
        return std::make_shared<PythonUDFProcess>(std::move(child), std::move(output_stream));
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
        ASSERT_FALSE(process_pool_snapshot(mgr, meta.id).empty());
        if (out != nullptr) {
            *out = result.value();
        }
    }

    template <typename GetFn>
    void expect_all_client_types_rejected(GetFn&& get_fn, const std::string& substr) {
        std::shared_ptr<PythonUDFClient> udf;
        std::shared_ptr<PythonUDAFClient> udaf;
        std::shared_ptr<PythonUDTFClient> udtf;
        EXPECT_NE(std::string::npos, get_fn(&udf).to_string().find(substr));
        EXPECT_NE(std::string::npos, get_fn(&udaf).to_string().find(substr));
        EXPECT_NE(std::string::npos, get_fn(&udtf).to_string().find(substr));
    }

    void create_alive_process(const PythonVersion& version, ProcessPtr* out) {
        ASSERT_TRUE(PythonUDFProcess::create(version, ProcessPermit {}, out).ok());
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
// Basic lifecycle & PythonUDFProcess::create() tests
// ============================================================================

TEST_F(PythonServerTest, SingletonAndForkFailureCases) {
    EXPECT_EQ(&PythonServerManager::instance(), &PythonServerManager::instance());

    ProcessPtr process;
    EXPECT_FALSE(PythonUDFProcess::create(
                         PythonVersion("3.9.16", "/non/existent/path", "/non/existent/python"),
                         ProcessPermit {}, &process)
                         .ok());
    EXPECT_EQ(process, nullptr);

    setup_doris_home();
    std::string python_path = install_fake_python();
    fs::remove(test_dir_ + "/plugins/python_udf/python_server.py");
    PythonVersion version("3.9.16", test_dir_, python_path);
    Status status = PythonUDFProcess::create(version, ProcessPermit {}, &process);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(process, nullptr);
    EXPECT_NE(status.to_string().find("socket file not found"), std::string::npos);

    write_fake_server("exit 1\n");
    status = PythonUDFProcess::create(version, ProcessPermit {}, &process);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(process, nullptr);
    EXPECT_NE(status.to_string().find("socket file not found"), std::string::npos);

    PythonVersion stuck_version("3.9.16", test_dir_,
                                create_fake_python_without_socket_creation("python3.stuck"));
    auto start = std::chrono::steady_clock::now();
    status = PythonUDFProcess::create(stuck_version, ProcessPermit {}, &process);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(process, nullptr);
    EXPECT_NE(status.to_string().find("socket file not found"), std::string::npos);
    EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(5));
}

TEST_F(PythonServerTest, ForkEnqueuesBackgroundReapWhenKilledStartFailureIsNotReaped) {
    setup_doris_home();
    std::string python_path = create_fake_python_without_socket_creation("python3.reap");
    PythonVersion version("3.9.16", test_dir_, python_path);
    auto quota = ProcessQuota::create();
    auto permit = quota->try_acquire();
    ASSERT_TRUE(permit.has_value());
    EXPECT_EQ(1, quota->used());

    ScopedSyncPoints syncs;
    auto reap_gate = syncs.make_gate();
    syncs.on("PythonUDFProcess::background_reap:before_release",
             [reap_gate](auto&&) { reap_gate->block(); });

    ProcessPtr process;
    PythonUDFProcess::force_child_exit_timeouts_for_test(2);
    Status status = PythonUDFProcess::create(version, std::move(*permit), &process);
    PythonUDFProcess::force_child_exit_timeouts_for_test(0);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(process, nullptr);
    const auto pid_pos = status.to_string().find("pid=");
    ASSERT_NE(pid_pos, std::string::npos) << status.to_string();
    pid_t child_pid = static_cast<pid_t>(std::stol(status.to_string().substr(pid_pos + 4)));
    EXPECT_EQ(1, quota->used());

    reap_gate->release();
    EXPECT_TRUE(PythonUDFProcess::wait_background_reaped_for_test(child_pid,
                                                                  std::chrono::milliseconds(5000)));
    EXPECT_EQ(0, quota->used());
}

TEST_F(PythonServerTest, ForkSuccessWithFakePython) {
    auto version = fake_socket_version();
    ProcessPtr process;
    Status status = PythonUDFProcess::create(version, ProcessPermit {}, &process);
    EXPECT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(process, nullptr);
    EXPECT_TRUE(process->is_alive());
    EXPECT_GT(process->get_child_pid(), 0);
    EXPECT_NE(process->get_uri().find("grpc+unix://"), std::string::npos);
    process->shutdown();
    EXPECT_TRUE(process->is_shutdown());
}

// ============================================================================
// PythonFunctionRuntime pool initialization & validation tests
// ============================================================================

TEST_F(PythonServerTest, InvalidVersionDropAndShutdownEdgeCases) {
    PythonServerManager mgr;
    EXPECT_NO_THROW(mgr.drop_function(12345));

    PythonVersion invalid_version("3.99.99", "/non/existent/path", "/non/existent/python");
    auto bad_init = initialize_runtime(mgr, test_meta(invalid_version), invalid_version);
    EXPECT_FALSE(bad_init.has_value());
    EXPECT_TRUE(bad_init.error().to_string().find("Failed") != std::string::npos ||
                bad_init.error().to_string().find("failed") != std::string::npos ||
                bad_init.error().to_string().find("Timed out") != std::string::npos);

    PythonUDFMeta udf_meta;
    udf_meta.name = "test_udf";
    udf_meta.symbol = "test_func";
    udf_meta.runtime_version = "3.9.16";
    udf_meta.type = PythonUDFLoadType::INLINE;
    udf_meta.client_type = PythonClientType::UDF;
    std::shared_ptr<PythonUDFClient> client;
    EXPECT_FALSE(mgr.get_client(udf_meta,
                                PythonVersion("3.9.16", "/invalid/path", "/invalid/python"),
                                &client)
                         .ok());
    EXPECT_EQ(client, nullptr);

    auto version = fake_socket_version();
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, test_meta(version), version, &pool);
    mgr.shutdown();
    mgr.shutdown();

    ProcessPtr process;
    Status stopped_st = pool->acquire_process(&process);
    EXPECT_FALSE(stopped_st.ok());
    EXPECT_EQ(process, nullptr);
    EXPECT_NE(stopped_st.to_string().find("stopped"), std::string::npos);

    auto after_shutdown = initialize_runtime(mgr, make_meta(9001), version);
    EXPECT_FALSE(after_shutdown.has_value());
    EXPECT_EQ(after_shutdown.error().code(), ErrorCode::SERVICE_UNAVAILABLE);
}

TEST_F(PythonServerTest, EnsurePoolInitializedRetriesAfterRuntimeIsRepaired) {
    setup_doris_home();
    PythonVersion version("3.9.16", test_dir_,
                          create_fake_python_without_socket_creation("python3"));
    PythonServerManager mgr;

    ASSERT_FALSE(initialize_runtime(mgr, test_meta(version), version).has_value());
    EXPECT_EQ(0, used_process_count(mgr));
    PythonVersion repaired("3.9.16", test_dir_, create_fake_python_with_socket_creation("python3"));
    auto ok_result = initialize_runtime(mgr, test_meta(repaired), repaired);
    ASSERT_TRUE(ok_result.has_value()) << ok_result.error().to_string();
    EXPECT_EQ(1, used_process_count(mgr));

    ProcessPtr process;
    EXPECT_TRUE(acquire_test_process(mgr, ok_result.value(), &process).ok());
    EXPECT_TRUE(process->is_alive());
    release_test_process(ok_result.value(), &process);
    mgr.shutdown();
}

TEST_F(PythonServerTest, DestructorAndShutdownCleanUpRunningProcesses) {
    auto version = fake_socket_version();
    ProcessPtr process;
    std::string socket_path;
    {
        PythonServerManager mgr;
        std::shared_ptr<PythonFunctionRuntime> pool;
        start_pool(mgr, test_meta(version), version, &pool);
        ASSERT_TRUE(acquire_test_process(mgr, pool, &process).ok());
        ASSERT_TRUE(process->is_alive());
        socket_path = process->get_socket_file_path();
        ASSERT_TRUE(fs::exists(socket_path));
        ProcessPtr released = process;
        release_test_process(pool, &released);
    }
    EXPECT_TRUE(process->is_shutdown());
    EXPECT_FALSE(process->is_alive());
    EXPECT_FALSE(fs::exists(socket_path));

    test_pool_size_ = 2;
    PythonServerManager mgr2;
    std::shared_ptr<PythonFunctionRuntime> pool2;
    start_pool(mgr2, test_meta(version), version, &pool2);
    ProcessPtr running;
    EXPECT_TRUE(acquire_test_process(mgr2, pool2, &running).ok());
    EXPECT_TRUE(running->is_alive());
    mgr2.shutdown();
    EXPECT_TRUE(running->is_shutdown());
}

TEST_F(PythonServerTest, EnsurePoolInitializedIdempotentAndAcquiresProcess) {
    auto version = fake_socket_version();
    PythonServerManager mgr;
    std::shared_ptr<PythonFunctionRuntime> pool1;
    start_pool(mgr, test_meta(version), version, &pool1);
    auto first_snapshot = process_pool_snapshot(mgr, test_meta(version).id);
    ASSERT_EQ(first_snapshot.size(), 1);

    auto result2 = initialize_runtime(mgr, test_meta(version), version);
    ASSERT_TRUE(result2.has_value()) << result2.error().to_string();
    EXPECT_EQ(result2.value(), pool1);
    auto second_snapshot = process_pool_snapshot(mgr, test_meta(version).id);
    ASSERT_EQ(second_snapshot.size(), 1);
    EXPECT_EQ(second_snapshot[0], first_snapshot[0]);

    ProcessPtr process;
    EXPECT_TRUE(acquire_test_process(mgr, pool1, &process).ok());
    ASSERT_NE(process, nullptr);
    EXPECT_TRUE(process->is_alive());
    release_test_process(pool1, &process);
    mgr.shutdown();
}

TEST_F(PythonServerTest, GetProcessRecreatesDeadProcessWhenNoAliveProcess) {
    auto version = fake_socket_version();
    PythonServerManager mgr;
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, test_meta(version), version, &pool);

    ProcessPtr first_process;
    ASSERT_TRUE(acquire_test_process(mgr, pool, &first_process).ok());
    pid_t first_pid = first_process->get_child_pid();

    first_process->shutdown();
    ASSERT_FALSE(first_process->is_alive());
    release_test_process(pool, &first_process);
    EXPECT_EQ(0, used_process_count(mgr));

    ProcessPtr replacement;
    EXPECT_TRUE(acquire_test_process(mgr, pool, &replacement).ok());
    ASSERT_NE(replacement, nullptr);
    EXPECT_TRUE(replacement->is_alive());
    EXPECT_NE(replacement->get_child_pid(), first_pid);
    release_test_process(pool, &replacement);
    mgr.shutdown();
}

TEST_F(PythonServerTest, GetProcessSkipsDeadProcessWhenAliveProcessExists) {
    auto version = fake_socket_version();
    test_pool_size_ = 3;
    PythonServerManager mgr;
    ProcessPtr alive_process, dead_process;
    create_alive_process(version, &alive_process);
    pid_t alive_pid = alive_process->get_child_pid();
    create_dead_process(version, &dead_process);

    set_process_pool(mgr, test_meta(version), version, {alive_process, dead_process});
    alive_process.reset();
    auto pool = mgr.get_runtime(test_meta(version), version, nullptr).value();

    ProcessPtr selected;
    EXPECT_TRUE(acquire_test_process(mgr, pool, &selected).ok());
    ASSERT_NE(selected, nullptr);
    EXPECT_EQ(selected->get_child_pid(), alive_pid);
    auto pool_snapshot = process_pool_snapshot(mgr, test_meta(version).id);
    ASSERT_EQ(pool_snapshot.size(), 1);
    EXPECT_EQ(pool_snapshot[0]->get_child_pid(), alive_pid);
    release_test_process(pool, &selected);
    mgr.shutdown();
}

TEST_F(PythonServerTest, ValidatesRuntimeMetaPoolSizeAndAutoSuspend) {
    CpuInfo::init();
    const int cores = CpuInfo::num_cores();
    PythonServerManager mgr;
    PythonVersion version("3.9.16", test_dir_, test_dir_ + "/unused_python");
    auto meta = test_meta(version);

    for (const int pool_size : {0, -1}) {
        meta.pool_size = pool_size;
        auto res = initialize_runtime(mgr, meta, version);
        ASSERT_FALSE(res.has_value());
        EXPECT_NE(res.error().to_string().find("pool_size must be a positive integer"),
                  std::string::npos);
    }

    meta.pool_size = 1;
    meta.auto_suspend = -2;
    auto bad_suspend = mgr.get_runtime(meta, version, nullptr);
    ASSERT_FALSE(bad_suspend.has_value());
    EXPECT_NE(bad_suspend.error().to_string().find("auto_suspend must be -1 or a non-negative"),
              std::string::npos);

    for (const int requested : {1, 3, cores, cores + 1, 10000}) {
        auto result = mgr.get_runtime(make_meta(requested, requested), version, nullptr);
        ASSERT_TRUE(result.has_value()) << result.error().to_string();
        EXPECT_EQ(std::min(requested, cores), result.value()->pool_size());
        EXPECT_TRUE(result.value()->_processes.empty());
    }
}

TEST_F(PythonServerTest, GetProcessSelectsLeastLoadedProcess) {
    test::set_config(config::max_python_process_num, 4);
    PythonServerManager mgr;
    auto version = unused_version();
    set_process_pool(mgr, test_meta(version), version,
                     {create_sleep_process(), create_sleep_process()});
    auto runtime = mgr.get_runtime(test_meta(version), version, nullptr).value();

    ProcessPtr p1, p2;
    ASSERT_TRUE(acquire_test_process(mgr, runtime, &p1).ok());
    ASSERT_TRUE(acquire_test_process(mgr, runtime, &p2).ok());
    EXPECT_NE(p1->get_child_pid(), p2->get_child_pid());
    release_test_process(runtime, &p1);
    release_test_process(runtime, &p2);
    mgr.shutdown();
}

TEST_F(PythonServerTest, MultipleVersionPools) {
    test::set_config(config::max_python_process_num, 4);
    auto version1 = fake_socket_version("3.9.16", "python3");
    auto version2 = fake_socket_version("3.10.0", "python3.10");

    PythonServerManager mgr;
    std::shared_ptr<PythonFunctionRuntime> pool1, pool2;
    start_pool(mgr, make_meta(1), version1, &pool1);
    start_pool(mgr, make_meta(2), version2, &pool2);
    EXPECT_NE(pool1, pool2);
    mgr.shutdown();
}

TEST_F(PythonServerTest, EnsurePoolInitializedForDifferentVersionsDoesNotShareVersionLock) {
    test::set_config(config::max_python_process_num, 2);
    setup_doris_home();
    PythonVersion version39("3.9.16", test_dir_, create_fake_python_with_socket_creation());
    PythonVersion version310("3.10.0", test_dir_, install_fake_python("python3.10"));
    PythonServerManager mgr;

    std::future<Result<std::shared_ptr<PythonFunctionRuntime>>> f39, f310;
    ScopedSyncPoints syncs;
    auto fork_barrier = syncs.make_gate();
    syncs.on("PythonFunctionRuntime::_ensure_pool_initialized:process_pool_init_timeout",
             [](auto&& args) {
                 *try_any_cast<std::chrono::milliseconds*>(args.front()) = std::chrono::seconds(10);
             });
    syncs.on("PythonUDFProcess::create:before_process_start",
             [fork_barrier, version39, version310](auto&& args) {
                 if (args.empty()) {
                     return;
                 }
                 const auto* v = try_any_cast<const PythonVersion*>(args.front());
                 if (*v == version39 || *v == version310) {
                     fork_barrier->block();
                 }
             });

    f39 = std::async(std::launch::async,
                     [&]() { return initialize_runtime(mgr, make_meta(1), version39); });
    f310 = std::async(std::launch::async,
                      [&]() { return initialize_runtime(mgr, make_meta(2), version310); });
    syncs.on_teardown([&]() {
        if (f39.valid()) f39.wait();
        if (f310.valid()) f310.wait();
    });

    bool both_entered = fork_barrier->wait_entered(2);
    fork_barrier->release();
    static_cast<void>(f39.get());
    static_cast<void>(f310.get());
    mgr.shutdown();
    EXPECT_TRUE(both_entered);
}

TEST_F(PythonServerTest, FunctionsShareManagerWithIndependentOnDemandPools) {
    test::set_config(config::max_python_process_num, 3);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool1, pool2;
    start_pool(mgr, make_meta(101, 3), version, &pool1);
    start_pool(mgr, make_meta(102, 3), version, &pool2);

    ProcessPtr p1_a, p2_a;
    ASSERT_TRUE(acquire_test_process(mgr, pool1, &p1_a).ok());
    ASSERT_TRUE(acquire_test_process(mgr, pool2, &p2_a).ok());
    EXPECT_NE(p1_a->get_child_pid(), p2_a->get_child_pid());
    EXPECT_EQ(2, used_process_count(mgr));

    if (CpuInfo::num_cores() >= 2) {
        // Warm expand pool 101 to 2 processes (uses last global slot -> 3).
        ProcessPtr p1_b, p2_b, p1_reused;
        ASSERT_TRUE(acquire_test_process(mgr, pool1, &p1_b).ok());
        EXPECT_EQ(2, process_pool_snapshot(mgr, 101).size());
        EXPECT_NE(p1_a->get_child_pid(), p1_b->get_child_pid());
        EXPECT_EQ(3, used_process_count(mgr));

        // Pool 102 shares p2_a when global cap is reached (no cross-pool eviction on warm expand).
        ASSERT_TRUE(acquire_test_process(mgr, pool2, &p2_b).ok());
        EXPECT_EQ(p2_a->get_child_pid(), p2_b->get_child_pid());
        EXPECT_EQ(1, process_pool_snapshot(mgr, 102).size());

        release_test_process(pool1, &p1_b);
        ASSERT_TRUE(acquire_test_process(mgr, pool1, &p1_reused).ok());
        EXPECT_EQ(2, process_pool_snapshot(mgr, 101).size());
        release_test_process(pool1, &p1_reused);
        release_test_process(pool2, &p2_b);
    }

    release_test_process(pool1, &p1_a);
    release_test_process(pool2, &p2_a);
    mgr.shutdown();
    EXPECT_EQ(0, used_process_count(mgr));
}

// ============================================================================
// Function drop, package cache retention & retirement tests
// ============================================================================

TEST_F(PythonServerTest, DroppedInlineRuntimeRejectsSameIdAndRetainedQueriesFinish) {
    auto version = fake_socket_version();
    PythonServerManager mgr;
    auto meta = make_meta(test_meta(version).id, 1, -1);
    meta.type = PythonUDFLoadType::INLINE;
    auto runtime = mgr.get_runtime(meta, version, nullptr).value();
    ProcessPtr retained_proc;
    ASSERT_TRUE(acquire_test_process(mgr, runtime, &retained_proc).ok());

    mgr.drop_function(meta.id);
    EXPECT_TRUE(mgr._process_pools.empty());
    EXPECT_EQ(PythonFunctionRuntime::State::RETIRED, runtime->_state);

    // Late query for the dropped id is rejected while the retained runtime is still alive.
    auto rejected_draining = mgr.get_runtime(meta, version, nullptr);
    ASSERT_FALSE(rejected_draining.has_value());
    EXPECT_NE(std::string::npos, rejected_draining.error().to_string().find("is being deleted"));

    // Retained runtime still serves new groups until all in-flight queries finish.
    ProcessPtr group2_proc;
    ASSERT_TRUE(acquire_test_process(mgr, runtime, &group2_proc).ok());
    EXPECT_EQ(retained_proc, group2_proc);
    release_test_process(runtime, &group2_proc);
    release_test_process(runtime, &retained_proc);
    EXPECT_EQ(0, used_process_count(mgr));

    // After the retained runtime is released, the dropped id still cannot resurrect an ACTIVE pool.
    runtime.reset();
    auto rejected_after_drain = mgr.get_runtime(meta, version, nullptr);
    ASSERT_FALSE(rejected_after_drain.has_value());
    EXPECT_NE(std::string::npos, rejected_after_drain.error().to_string().find("was dropped"));
    EXPECT_TRUE(mgr._process_pools.empty());

    // Recreating a function allocates a new function_id, which gets a fresh ACTIVE runtime.
    auto recreated_meta = make_meta(meta.id + 1, 1, -1);
    recreated_meta.type = PythonUDFLoadType::INLINE;
    auto recreated = mgr.get_runtime(recreated_meta, version, nullptr).value();
    EXPECT_EQ(PythonFunctionRuntime::State::ACTIVE, recreated->_state);

    mgr.shutdown();
    expect_all_client_types_rejected(
            [&](auto* client) { return mgr.get_client(recreated, recreated_meta, client); },
            "stopped");
}

TEST_F(PythonServerTest, DropBeforeFirstGetRuntimeBlocksResurrection) {
    auto version = unused_version();
    PythonServerManager mgr;
    auto meta = make_meta(4201, 1, -1);
    meta.type = PythonUDFLoadType::INLINE;

    // Non-positive ids are ignored and never poison the dropped table.
    mgr.drop_function(0);
    mgr.drop_function(-1);
    EXPECT_TRUE(mgr._dropped_functions.empty());

    mgr.drop_function(meta.id);
    mgr.drop_function(meta.id);
    auto rejected = mgr.get_runtime(meta, version, nullptr);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_NE(std::string::npos, rejected.error().to_string().find("was dropped"));
    EXPECT_TRUE(mgr._process_pools.empty());
}

TEST_F(PythonServerTest, LoadModuleIfUnloadedSelfCleansWhenDroppedMidDownload) {
    UserFunctionCache cache;
    ASSERT_TRUE(cache.init(test_dir_ + "/module_cache").ok());
    const std::string zip_path = test_dir_ + "/self_clean.zip";
    {
        zipFile archive = zipOpen(zip_path.c_str(), APPEND_STATUS_CREATE);
        ASSERT_NE(nullptr, archive);
        Defer close_archive {[&]() { EXPECT_EQ(ZIP_OK, zipClose(archive, nullptr)); }};
        zip_fileinfo info {};
        ASSERT_EQ(ZIP_OK, zipOpenNewFileInZip(archive, "entry.py", &info, nullptr, 0, nullptr, 0,
                                              nullptr, Z_DEFLATED, Z_DEFAULT_COMPRESSION));
        const std::string source = "def evaluate(x): return x\n";
        ASSERT_EQ(ZIP_OK, zipWriteInFileInZip(archive, source.data(), source.size()));
        ASSERT_EQ(ZIP_OK, zipCloseFileInZip(archive));
    }
    std::ifstream input(zip_path, std::ios::binary);
    const std::string bytes((std::istreambuf_iterator<char>(input)),
                            std::istreambuf_iterator<char>());
    Md5Digest digest;
    digest.update(bytes.data(), bytes.size());
    digest.digest();

    auto version = unused_version();
    auto meta = make_meta(4202);
    meta.type = PythonUDFLoadType::MODULE;
    meta.location = "file://" + zip_path;
    meta.checksum = digest.hex();

    auto runtime = std::make_shared<PythonFunctionRuntime>(meta, version, nullptr, nullptr);
    ScopedSyncPoints syncs;
    syncs.on("PythonFunctionRuntime::load_module_if_unloaded:before_get_pypath", [&](auto&& args) {
        if (*std::any_cast<const int64_t*>(args.at(0)) == meta.id) {
            runtime->retire();
            cache.drop_function_cache(meta.id);
        }
    });
    auto status = runtime->load_module_if_unloaded(meta, &cache);
    ASSERT_TRUE(status.is<ErrorCode::SERVICE_UNAVAILABLE>()) << status.to_string();
    EXPECT_EQ(nullptr, runtime->_package_cache_entry);
    EXPECT_TRUE(cache._entry_map.empty());
}

TEST_F(PythonServerTest, ConcurrentQueriesShareOneRuntimeAndDropRetiresEveryReference) {
    PythonServerManager mgr;
    auto version = unused_version();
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
    EXPECT_EQ(PythonFunctionRuntime::State::RETIRED, runtime->_state);
    EXPECT_TRUE(mgr._process_pools.empty());
}

TEST_F(PythonServerTest, DroppedPackageRetainsFilesRejectsNewClientsAndCleansUpOnLastClose) {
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
    ProcessPtr held;
    ASSERT_TRUE(acquire_test_process(mgr, pool, &held).ok());

    cache.drop_function_cache(meta.id);
    mgr.drop_function(meta.id);
    EXPECT_FALSE(mgr._process_pools.contains(meta.id));
    EXPECT_EQ(PythonFunctionRuntime::State::RETIRED, pool->_state);
    EXPECT_TRUE(process->is_alive());
    expect_all_client_types_rejected(
            [&](auto* client) { return mgr.get_client(meta, version, client, nullptr, entry); },
            "is being deleted");

    std::weak_ptr<PythonUDFProcess> proc_lifetime = process;
    process.reset();
    release_test_process(pool, &held);
    EXPECT_TRUE(proc_lifetime.expired());
    EXPECT_TRUE(fs::exists(meta.location));
    pool.reset();
    entry.reset();
    EXPECT_FALSE(fs::exists(meta.location));
}

TEST_F(PythonServerTest, DropBetweenPackageCacheAndRuntimeCheckRejectsRegistration) {
    PythonServerManager mgr;
    UserFunctionCache cache;
    auto version = unused_version();
    auto meta = test_meta(version);
    std::shared_ptr<UserFunctionCacheEntry> entry;
    load_package(cache, meta.id, &meta.location, &entry);
    ASSERT_NE(nullptr, entry);

    cache.drop_function_cache(meta.id);
    EXPECT_FALSE(mgr.get_runtime(meta, version, entry).has_value());

    // Racing drop right before get_runtime acquires _pools_mutex also rejects registration.
    std::shared_ptr<UserFunctionCacheEntry> entry2;
    auto meta2 = make_meta(meta.id + 1);
    load_package(cache, meta2.id, &meta2.location, &entry2);
    ScopedSyncPoints syncs;
    syncs.on("PythonServerManager::get_runtime:before_register",
             [&](auto&&) { cache.drop_function_cache(meta2.id); });

    auto result = mgr.get_runtime(meta2, version, entry2);
    ASSERT_FALSE(result.has_value());
    EXPECT_NE(std::string::npos, result.error().to_string().find("is being deleted"));
    EXPECT_TRUE(mgr._process_pools.empty());
}

TEST_F(PythonServerTest, DropReleasesIdleProcessesAndLastClientClosesDroppedWorker) {
    PythonServerManager mgr;
    auto version = unused_version();
    for (int64_t timeout : {-1, 0, 3600}) {
        auto meta = make_meta(3000 + timeout, 1, timeout);
        auto process = create_sleep_process();
        std::weak_ptr<PythonUDFProcess> proc_lifetime = process;
        set_process_pool(mgr, meta, version, {process});
        process.reset();
        mgr.drop_function(meta.id);
        EXPECT_TRUE(proc_lifetime.expired());
    }

    auto meta = test_meta(version);
    auto process = create_sleep_process();
    set_process_pool(mgr, meta, version, {process});
    PythonClient client;
    auto runtime = mgr.get_runtime(meta, version, nullptr).value();
    ProcessPtr acquired;
    ASSERT_TRUE(acquire_test_process(mgr, runtime, &acquired).ok());
    client.attach_runtime(runtime);
    client._process = std::move(acquired);
    std::weak_ptr<PythonUDFProcess> lifetime = process;
    mgr.drop_function(meta.id);
    EXPECT_TRUE(process->is_alive());
    process.reset();
    ASSERT_TRUE(client.close().ok());
    EXPECT_TRUE(lifetime.expired());
    EXPECT_EQ(0, used_process_count(mgr));

    // Remaining dropped active workers are also stopped when manager shuts down.
    auto meta2 = make_meta(3100);
    auto proc2 = create_sleep_process();
    set_process_pool(mgr, meta2, version, {proc2});
    auto rt2 = mgr.get_runtime(meta2, version, nullptr).value();
    ProcessPtr held2;
    ASSERT_TRUE(acquire_test_process(mgr, rt2, &held2).ok());
    mgr.drop_function(meta2.id);
    ASSERT_TRUE(proc2->is_alive());
    mgr.shutdown();
    EXPECT_FALSE(proc2->is_alive());
}

TEST_F(PythonServerTest, ConcurrentDropAndPoolAcquisitionLeaveNoRegisteredPool) {
    PythonServerManager mgr;
    UserFunctionCache cache;
    auto version = unused_version();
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
            EXPECT_EQ(PythonFunctionRuntime::State::RETIRED, result.value()->_state);
        } else {
            EXPECT_NE(std::string::npos, result.error().to_string().find("is being deleted"));
        }
    }
    EXPECT_TRUE(mgr._process_pools.empty());
    entry.reset();
    EXPECT_FALSE(fs::exists(meta.location));
}

TEST_F(PythonServerTest, DroppedClientProcessesRemainCountedUntilReleased) {
    check_dropped_process_memory(false);
    check_dropped_process_memory(true);
}

TEST_F(PythonServerTest, DropDuringWarmExpansionKeepsPeriodicMemoryAccounting) {
    if (CpuInfo::num_cores() < 2) {
        GTEST_SKIP() << "Requires at least 2 CPU cores for warm expansion";
    }
    test::set_config(config::max_python_process_num, 2);
    auto version = fake_socket_version();
    auto meta = test_meta(version);
    meta.pool_size = 2;
    PythonServerManager mgr;
    std::shared_ptr<PythonFunctionRuntime> pool;
    ProcessPtr client_process, second_process;
    std::atomic<int> entries {0};
    std::future<Status> expanding;

    ScopedSyncPoints syncs;
    auto expand_gate = syncs.make_gate();
    syncs.on("PythonServerManager::_start_health_check_thread:interval", [](auto&& args) {
        *try_any_cast<std::chrono::milliseconds*>(args.front()) = std::chrono::milliseconds(50);
    });
    syncs.on("PythonUDFProcess::create:before_process_start", [&](auto&&) {
        if (++entries == 2) {
            expand_gate->block();
        }
    });
    syncs.on_teardown([&]() {
        if (expanding.valid()) expanding.wait();
        mgr.shutdown();
    });

    pool = mgr.get_runtime(meta, version, nullptr).value();
    ASSERT_TRUE(acquire_test_process(mgr, pool, &client_process).ok());
    expanding = std::async(std::launch::async,
                           [&]() { return acquire_test_process(mgr, pool, &second_process); });
    ASSERT_TRUE(expand_gate->wait_entered());

    mgr.drop_function(meta.id);
    ASSERT_TRUE(client_process->is_alive());

    // Exercise the periodic health-check sampler without calling _refresh_memory_stats().
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (mgr._mem_tracker.consumption() == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_GT(mgr._mem_tracker.consumption(), 0);

    expand_gate->release();
    EXPECT_TRUE(expanding.get().ok());
    release_test_process(pool, &second_process);
    release_test_process(pool, &client_process);
    mgr.shutdown();
}

// ============================================================================
// Auto-suspend & monitor tests
// ============================================================================

TEST_F(PythonServerTest, DefaultAutoSuspendReclaimsAfterFourHoursWithoutClients) {
    PythonServerManager mgr;
    auto version = fake_socket_version();
    PythonUDFMeta meta;
    meta.id = 911;
    ASSERT_EQ(14400, meta.auto_suspend);
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, meta, version, &pool);

    ProcessPtr active_proc;
    ASSERT_TRUE(acquire_test_process(mgr, pool, &active_proc).ok());
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now() + std::chrono::hours(5));
    EXPECT_EQ(1, used_process_count(mgr));

    release_test_process(pool, &active_proc);
    std::chrono::steady_clock::time_point idle_since;
    {
        std::scoped_lock lock(pool->_mutex);
        ASSERT_EQ(1, pool->_processes.size());
        idle_since = pool->_processes[0].idle_since;
    }

    mgr._reclaim_idle_pools(idle_since + std::chrono::seconds(14399));
    EXPECT_EQ(1, used_process_count(mgr));
    mgr._reclaim_idle_pools(idle_since + std::chrono::seconds(14400));
    EXPECT_EQ(pool, mgr.get_runtime(meta, version, nullptr).value());
    EXPECT_EQ(PythonFunctionRuntime::State::ACTIVE, pool->_state);
    EXPECT_EQ(0, used_process_count(mgr));

    pool.reset();
    mgr._reclaim_idle_pools(idle_since + std::chrono::seconds(14400));
    EXPECT_FALSE(mgr._process_pools.contains(meta.id));
}

TEST_F(PythonServerTest, AutoSuspendWaitsForClientsHonorsMinusOneAndRecreatesAfterSuspend) {
    auto version = fake_socket_version();
    PythonServerManager mgr;

    auto resident = create_sleep_process();
    set_process_pool(mgr, make_meta(2001, 1, -1), version, {resident});
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now() + std::chrono::hours(24));
    EXPECT_TRUE(resident->is_alive());

    auto meta = make_meta(2002, 1, 3);
    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, meta, version, &pool);

    ProcessPtr p1, p2;
    ASSERT_TRUE(acquire_test_process(mgr, pool, &p1).ok());
    ASSERT_TRUE(acquire_test_process(mgr, pool, &p2).ok());
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now() + std::chrono::hours(24));
    EXPECT_TRUE(p1->is_alive());

    release_test_process(pool, &p1);
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now() + std::chrono::hours(24));
    EXPECT_TRUE(p2->is_alive());

    release_test_process(pool, &p2);
    std::chrono::steady_clock::time_point idle_since;
    {
        std::scoped_lock lock(pool->_mutex);
        idle_since = pool->_processes[0].idle_since;
    }
    mgr._reclaim_idle_pools(idle_since + std::chrono::seconds(2));
    EXPECT_EQ(1, process_pool_snapshot(mgr, meta.id).size());
    mgr._reclaim_idle_pools(idle_since + std::chrono::seconds(3));
    EXPECT_TRUE(process_pool_snapshot(mgr, meta.id).empty());

    // After auto-suspend clears processes, runtime lazily recreates a worker.
    auto reopened = initialize_runtime(mgr, meta, version);
    ASSERT_TRUE(reopened.has_value()) << reopened.error().to_string();
    EXPECT_EQ(pool, reopened.value());
    EXPECT_EQ(1, process_pool_snapshot(mgr, meta.id).size());
    mgr.shutdown();
}

TEST_F(PythonServerTest, AutoSuspendProtectsInitFailureAndClientClose) {
    auto version = fake_socket_version();
    PythonServerManager mgr;

    // Close without writer releases usage so suspend reclaims.
    auto proc = create_sleep_process();
    auto meta = make_meta(2101, 1, 0);
    set_process_pool(mgr, meta, version, {proc});
    auto pool = mgr.get_runtime(meta, version, nullptr).value();
    ProcessPtr acquired;
    ASSERT_TRUE(acquire_test_process(mgr, pool, &acquired).ok());
    PythonClient client;
    client.attach_runtime(pool);
    client._process = std::move(acquired);
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now());
    EXPECT_TRUE(proc->is_alive());
    ASSERT_TRUE(client.close().ok());
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now());
    EXPECT_FALSE(proc->is_alive());

    // Failed init leaves zero usage; paused init is protected from concurrent reclaim.
    PythonVersion missing("3.9.16", test_dir_, test_dir_ + "/missing_python");
    std::shared_ptr<PythonUDFClient> failed_client;
    EXPECT_FALSE(mgr.get_client(make_meta(2102, 1, 0), missing, &failed_client).ok());
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now());
    EXPECT_TRUE(process_pool_snapshot(mgr, 2102).empty());

    std::future<Status> opening;
    ScopedSyncPoints syncs;
    auto init_gate = syncs.make_gate();
    syncs.on("PythonUDFProcess::create:before_process_start",
             [init_gate](auto&&) { init_gate->block(); });
    opening = std::async(std::launch::async, [&]() {
        std::shared_ptr<PythonUDFClient> c;
        return mgr.get_client(make_meta(2103, 1, 0), version, &c);
    });
    syncs.on_teardown([&]() {
        if (opening.valid()) opening.wait();
    });
    ASSERT_TRUE(init_gate->wait_entered());
    mgr._reclaim_idle_pools(std::chrono::steady_clock::now() + std::chrono::hours(24));
    auto p2103 = mgr.get_runtime(make_meta(2103, 1, 0), version, nullptr).value();
    {
        std::scoped_lock lock(p2103->_mutex);
        EXPECT_TRUE(p2103->_is_creating);
    }
    init_gate->release();
    (void)opening.get();
    EXPECT_EQ(0, active_client_count(p2103));
    mgr.shutdown();
}

TEST_F(PythonServerTest, AutoSuspendMonitorTerminatesAnIdleProcess) {
    PythonServerManager mgr;
    ScopedSyncPoints syncs;
    syncs.on("PythonServerManager::_start_health_check_thread:interval", [](auto&& args) {
        *try_any_cast<std::chrono::milliseconds*>(args.front()) = std::chrono::milliseconds(50);
    });
    syncs.on_teardown([&]() { mgr.shutdown(); });

    auto meta = make_meta(2201, 1, 0);
    auto process = create_sleep_process();
    set_process_pool(mgr, meta, unused_version(), {process});
    EXPECT_EQ(1, used_process_count(mgr));

    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (used_process_count(mgr) > 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_EQ(0, used_process_count(mgr));
    EXPECT_FALSE(process->is_alive());
    mgr.shutdown();
}

// ============================================================================
// Quota, priority LRU eviction, per-process eviction & concurrency tests
// ============================================================================

TEST_F(PythonServerTest, MaxPythonProcessNumEvictsNormalBeforeResidentLru) {
    test::set_config(config::max_python_process_num, 2);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> resident_pool, normal1, normal2, p3, p4;
    start_pool(mgr, make_meta(4001, 1, -1), version, &resident_pool);
    start_pool(mgr, make_meta(4002, 1, 3600), version, &normal1);
    auto resident_proc = process_pool_snapshot(mgr, 4001).front();
    auto normal1_proc = process_pool_snapshot(mgr, 4002).front();

    // Evicts normal pool before resident (-1) pool.
    start_pool(mgr, make_meta(4003), version, &p3);
    EXPECT_TRUE(resident_proc->is_alive());
    EXPECT_FALSE(normal1_proc->is_alive());

    // Lower cap to 1: evicts the remaining resident pool.
    test::set_config(config::max_python_process_num, 1);
    start_pool(mgr, make_meta(4004), version, &p4);
    EXPECT_FALSE(resident_proc->is_alive());
    EXPECT_EQ(1, used_process_count(mgr));

    // Normal LRU among two active-cap pools.
    test::set_config(config::max_python_process_num, 2);
    start_pool(mgr, make_meta(4005), version, &normal1);
    ProcessPtr touch;
    ASSERT_TRUE(acquire_test_process(mgr, p4, &touch).ok());
    release_test_process(p4, &touch);
    start_pool(mgr, make_meta(4006), version, &normal2);
    EXPECT_EQ(1, process_pool_snapshot(mgr, 4004).size());
    EXPECT_TRUE(process_pool_snapshot(mgr, 4005).empty());
    EXPECT_EQ(2, used_process_count(mgr));

    mgr.shutdown();
}

TEST_F(PythonServerTest, MaxPythonProcessNumSkipsActivePoolsAndFastFailsWhenAllBusy) {
    test::set_config(config::max_python_process_num, 2);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool1, pool2, pool3;
    start_pool(mgr, make_meta(4021), version, &pool1);
    ProcessPtr held1;
    ASSERT_TRUE(acquire_test_process(mgr, pool1, &held1).ok());
    start_pool(mgr, make_meta(4022), version, &pool2);
    {
        std::scoped_lock lock1(pool1->_mutex);
        pool1->_processes[0].idle_since =
                std::chrono::steady_clock::now() - std::chrono::seconds(100);
    }

    // Skips busy pool1 (even though oldest) and evicts idle pool2.
    start_pool(mgr, make_meta(4023), version, &pool3);
    EXPECT_TRUE(held1->is_alive());
    EXPECT_TRUE(process_pool_snapshot(mgr, 4022).empty());

    // Now at cap=1 with pool1 busy: new function fast-fails (< 500ms) instead of self-waiting.
    mgr.drop_function(4023);
    test::set_config(config::max_python_process_num, 1);
    auto start = std::chrono::steady_clock::now();
    auto rejected = initialize_runtime(mgr, make_meta(4024), version);
    auto elapsed = std::chrono::steady_clock::now() - start;
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(ErrorCode::SERVICE_UNAVAILABLE, rejected.error().code());
    EXPECT_LT(elapsed, std::chrono::milliseconds(500));

    release_test_process(pool1, &held1);
    start_pool(mgr, make_meta(4024), version, &pool3);
    EXPECT_EQ(1, used_process_count(mgr));
    mgr.shutdown();
}

TEST_F(PythonServerTest,
       MaxPythonProcessNumReleasesQuotaAcrossReclaimDropFailureAndNonPositiveFallback) {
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

    EXPECT_FALSE(initialize_runtime(mgr, make_meta(4042, 2), unused_version()).has_value());
    EXPECT_EQ(0, used_process_count(mgr));

    const size_t cores = static_cast<size_t>(std::max(1, CpuInfo::num_cores()));
    test::set_config(config::max_python_process_num, -1);
    EXPECT_EQ(cores, mgr._quota->limit());
    test::set_config(config::max_python_process_num, 0);
    EXPECT_EQ(cores, mgr._quota->limit());
    mgr.shutdown();
    EXPECT_EQ(0, used_process_count(mgr));
}

TEST_F(PythonServerTest, MaxPythonProcessNumKeepsRetainedAndInFlightInitChargedUntilExit) {
    test::set_config(config::max_python_process_num, 1);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    // Drop while busy keeps quota charged until last client releases.
    std::shared_ptr<PythonFunctionRuntime> pool1, pool2;
    start_pool(mgr, make_meta(4061), version, &pool1);
    ProcessPtr held;
    ASSERT_TRUE(acquire_test_process(mgr, pool1, &held).ok());
    mgr.drop_function(4061);
    EXPECT_EQ(1, used_process_count(mgr));
    EXPECT_FALSE(initialize_runtime(mgr, make_meta(4062), version).has_value());
    release_test_process(pool1, &held);
    EXPECT_EQ(0, used_process_count(mgr));

    // Drop during in-flight cold start keeps slot charged until init finishes and client closes.
    auto rt_init = mgr.get_runtime(make_meta(4091), version, nullptr).value();
    ProcessPtr init_proc;
    Status init_st = Status::OK();
    std::atomic<bool> gated_once {false};
    std::thread init_thread;
    ScopedSyncPoints syncs;
    auto gate = syncs.make_gate();
    syncs.on("PythonUDFProcess::create:before_process_start", [&](auto&&) {
        if (!gated_once.exchange(true)) {
            gate->block();
        }
    });
    init_thread = std::thread([&]() { init_st = acquire_test_process(mgr, rt_init, &init_proc); });
    syncs.on_teardown([&]() {
        if (init_thread.joinable()) init_thread.join();
    });
    ASSERT_TRUE(gate->wait_entered());

    mgr.drop_function(4091);
    EXPECT_EQ(1, used_process_count(mgr));
    EXPECT_FALSE(initialize_runtime(mgr, make_meta(4092), version).has_value());

    gate->release();
    init_thread.join();
    ASSERT_TRUE(init_st.ok()) << init_st.to_string();
    EXPECT_EQ(1, used_process_count(mgr));
    release_test_process(rt_init, &init_proc);
    EXPECT_EQ(0, used_process_count(mgr));

    start_pool(mgr, make_meta(4092), version, &pool2);
    EXPECT_EQ(1, used_process_count(mgr));
    mgr.shutdown();
}

TEST_F(PythonServerTest, MaxPythonProcessNumShutsDownEvictedVictimBeforeReplacement) {
    test::set_config(config::max_python_process_num, 1);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool1, pool2;
    start_pool(mgr, make_meta(4071), version, &pool1);
    auto old_proc = process_pool_snapshot(mgr, 4071).front();

    bool old_alive_before_fork = true;
    size_t used_before_fork = 0;
    ScopedSyncPoints syncs;
    syncs.on("PythonUDFProcess::create:before_process_start", [&](auto&&) {
        old_alive_before_fork = old_proc->is_alive();
        used_before_fork = used_process_count(mgr);
    });
    start_pool(mgr, make_meta(4072), version, &pool2);
    EXPECT_FALSE(old_alive_before_fork);
    EXPECT_EQ(1, used_before_fork);

    // Evicted victim stays charged in quota while its shutdown() is in progress.
    if (CpuInfo::num_cores() >= 2) {
        mgr.shutdown();
        test::set_config(config::max_python_process_num, 2);
        PythonServerManager mgr2;
        set_process_pool(mgr2, make_meta(4073, 2), version,
                         {create_sleep_process(), create_sleep_process()});
        ASSERT_EQ(2, used_process_count(mgr2));

        std::thread replacement;
        ScopedSyncPoints syncs2;
        auto evict_gate = syncs2.make_gate();
        syncs2.on("PythonFunctionRuntime::_shutdown_detached_processes:before_shutdown",
                  [evict_gate](auto&&) { evict_gate->block(); });
        replacement = std::thread([&]() { start_pool(mgr2, make_meta(4074), version); });
        syncs2.on_teardown([&]() {
            if (replacement.joinable()) replacement.join();
        });
        ASSERT_TRUE(evict_gate->wait_entered());
        EXPECT_EQ(2, used_process_count(mgr2));
        evict_gate->release();
        replacement.join();
        EXPECT_EQ(2, used_process_count(mgr2));
        mgr2.shutdown();
    }
}

TEST_F(PythonServerTest, PerProcessEvictionFromActiveMultiWorkerPoolKeepsBusyWorkerAlive) {
    if (CpuInfo::num_cores() < 3) {
        GTEST_SKIP() << "Requires at least 3 CPU cores for a 3-worker pool";
    }
    test::set_config(config::max_python_process_num, 3);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool_a, pool_b;
    start_pool(mgr, make_meta(5001, 3), version, &pool_a);
    ProcessPtr a1, a2, a3;
    ASSERT_TRUE(acquire_test_process(mgr, pool_a, &a1).ok());
    ASSERT_TRUE(acquire_test_process(mgr, pool_a, &a2).ok());
    ASSERT_TRUE(acquire_test_process(mgr, pool_a, &a3).ok());
    release_test_process(pool_a, &a2);
    release_test_process(pool_a, &a3);

    start_pool(mgr, make_meta(5002, 1), version, &pool_b);
    EXPECT_TRUE(a1->is_alive());
    EXPECT_EQ(2, process_pool_snapshot(mgr, 5001).size());
    EXPECT_EQ(1, process_pool_snapshot(mgr, 5002).size());
    EXPECT_EQ(3, used_process_count(mgr));
    release_test_process(pool_a, &a1);
    mgr.shutdown();
}

TEST_F(PythonServerTest, ColdStartWaitsDuringAutoSuspendTeardownAndSucceeds) {
    test::set_config(config::max_python_process_num, 1);
    auto version = fake_socket_version();
    PythonServerManager mgr;
    start_pool(mgr, make_meta(5011, 1, 0), version);

    std::thread suspend_thread;
    std::future<Result<std::shared_ptr<PythonFunctionRuntime>>> cold_start;
    ScopedSyncPoints syncs;
    auto teardown_gate = syncs.make_gate();
    auto waiter_gate = syncs.make_gate();
    syncs.on("PythonFunctionRuntime::_shutdown_detached_processes:before_shutdown",
             [teardown_gate](auto&&) { teardown_gate->block(); });
    syncs.on("PythonServerManager::_acquire_slot_for_cold_start:before_wait",
             [waiter_gate](auto&&) { waiter_gate->notify(); });

    suspend_thread =
            std::thread([&]() { mgr._reclaim_idle_pools(std::chrono::steady_clock::now()); });
    syncs.on_teardown([&]() {
        if (suspend_thread.joinable()) suspend_thread.join();
        if (cold_start.valid()) cold_start.wait();
    });
    ASSERT_TRUE(teardown_gate->wait_entered());

    cold_start = std::async(std::launch::async,
                            [&]() { return initialize_runtime(mgr, make_meta(5012), version); });
    ASSERT_TRUE(waiter_gate->wait_entered());
    teardown_gate->release();

    suspend_thread.join();
    auto res = cold_start.get();
    ASSERT_TRUE(res.has_value()) << res.error().to_string();
    EXPECT_EQ(1, process_pool_snapshot(mgr, 5012).size());
    EXPECT_EQ(1, used_process_count(mgr));
    mgr.shutdown();
}

TEST_F(PythonServerTest, DeadProcessesFreeQuotaAcrossCleanupAndStaleClientRelease) {
    test::set_config(config::max_python_process_num, 1);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    auto pool1 = mgr.get_runtime(make_meta(5021, 1), version, nullptr).value();
    ProcessPtr held1;
    ASSERT_TRUE(acquire_test_process(mgr, pool1, &held1).ok());
    ::kill(held1->get_child_pid(), SIGKILL);
    int exit_status = 0;
    ASSERT_NE(PythonUDFProcess::ChildExitWaitResult::TIMEOUT,
              PythonUDFProcess::wait_child_exit(held1->get_child_pid(),
                                                std::chrono::milliseconds(2000), &exit_status));

    // Cold start reaps dead process via cleanup_dead_processes() and succeeds; stale close is safe.
    start_pool(mgr, make_meta(5022, 1), version);
    EXPECT_EQ(1, used_process_count(mgr));
    release_test_process(pool1, &held1);
    EXPECT_EQ(1, used_process_count(mgr));

    // Explicit health-check cleanup also frees quota when pool shuts down its dead worker.
    mgr._reconcile_quota_limit();
    process_pool_snapshot(mgr, 5022).front()->shutdown();
    mgr._cleanup_dead_processes();
    EXPECT_EQ(0, used_process_count(mgr));
    EXPECT_TRUE(process_pool_snapshot(mgr, 5022).empty());
    mgr.shutdown();
}

TEST_F(PythonServerTest, DynamicConfigLoweringConvergesAndRaisingTakesEffect) {
    test::set_config(config::max_python_process_num, 17);
    auto version = fake_socket_version();
    PythonServerManager mgr;
    for (int64_t fid = 6001; fid <= 6017; ++fid) {
        set_process_pool(mgr, make_meta(fid, 1), version, {create_sleep_process()});
    }
    ASSERT_EQ(17, used_process_count(mgr));

    // Reconcile down from 17 -> 2 via health-check path.
    test::set_config(config::max_python_process_num, 2);
    mgr._reconcile_quota_limit();
    EXPECT_EQ(2, used_process_count(mgr));
    EXPECT_EQ(2, mgr._process_pools.size());

    // Re-add 15 idle workers so >16 workers exist (17 total) and cold start evicts all 17 at cap=1.
    test::set_config(config::max_python_process_num, 17);
    for (int64_t fid = 6021; fid <= 6035; ++fid) {
        set_process_pool(mgr, make_meta(fid, 1), version, {create_sleep_process()});
    }
    ASSERT_EQ(17, used_process_count(mgr));
    test::set_config(config::max_python_process_num, 1);
    start_pool(mgr, make_meta(6099, 1), version);
    EXPECT_EQ(1, used_process_count(mgr));
    EXPECT_EQ(1, mgr._process_pools.size());

    // Raise cap back to 2: new pool starts without eviction.
    test::set_config(config::max_python_process_num, 2);
    start_pool(mgr, make_meta(6100, 1), version);
    EXPECT_EQ(2, used_process_count(mgr));
    mgr.shutdown();
}

TEST_F(PythonServerTest, DropBetweenUdafGroupsAllowsExistingRuntimeToFinish) {
    if (CpuInfo::num_cores() < 2) {
        GTEST_SKIP() << "Requires at least 2 CPU cores";
    }
    test::set_config(config::max_python_process_num, 2);
    auto version = fake_socket_version();
    PythonServerManager mgr;
    UserFunctionCache cache;
    auto meta = make_meta(5041, 2);
    std::shared_ptr<UserFunctionCacheEntry> entry;
    load_package(cache, meta.id, &meta.location, &entry);
    ASSERT_NE(nullptr, entry);

    auto udaf_runtime = mgr.get_runtime(meta, version, entry).value();
    ProcessPtr group1_proc, group2_proc;
    ASSERT_TRUE(acquire_test_process(mgr, udaf_runtime, &group1_proc).ok());
    std::weak_ptr<PythonUDFProcess> group1_lifetime = group1_proc;
    std::weak_ptr<UserFunctionCacheEntry> dropped_entry_ref = entry;

    cache.drop_function_cache(meta.id);
    mgr.drop_function(meta.id);
    entry.reset();
    release_test_process(udaf_runtime, &group1_proc);
    EXPECT_TRUE(group1_lifetime.expired());
    EXPECT_TRUE(fs::exists(meta.location));

    // Group 2 in same UDAF recreates worker through the empty RETIRED runtime; new query fails.
    ASSERT_TRUE(acquire_test_process(mgr, udaf_runtime, &group2_proc).ok());
    EXPECT_TRUE(group2_proc->is_alive());
    std::shared_ptr<PythonUDAFClient> new_query_client;
    EXPECT_FALSE(mgr.get_client(meta, version, &new_query_client, nullptr, dropped_entry_ref.lock())
                         .ok());

    release_test_process(udaf_runtime, &group2_proc);
    EXPECT_EQ(0, used_process_count(mgr));
    udaf_runtime.reset();
    EXPECT_FALSE(fs::exists(meta.location));
    mgr.shutdown();
}

TEST_F(PythonServerTest, ShutdownWaitsForInFlightCleanupAndSerializesConcurrentCallers) {
    auto version = fake_socket_version();
    PythonServerManager mgr;
    start_pool(mgr, make_meta(5051, 1), version);
    auto proc = process_pool_snapshot(mgr, 5051).front();

    std::atomic<int> finished_count {0};
    bool s1_dead = false;
    bool s2_dead = false;
    size_t s1_used = 999;
    size_t s2_used = 999;

    std::thread retiree, s1, s2;
    ScopedSyncPoints syncs;
    auto cleanup_gate = syncs.make_gate();
    auto enter_gate = syncs.make_gate();
    auto wait_gate = syncs.make_gate();
    syncs.on("PythonFunctionRuntime::_shutdown_detached_processes:before_shutdown",
             [cleanup_gate](auto&&) { cleanup_gate->block(); });
    syncs.on("PythonServerManager::shutdown:enter", [enter_gate](auto&&) { enter_gate->notify(); });
    syncs.on("PythonFunctionRuntime::stop_and_detach_for_shutdown:before_wait",
             [wait_gate](auto&&) { wait_gate->notify(); });

    retiree = std::thread([&]() { mgr.drop_function(5051); });
    syncs.on_teardown([&]() {
        if (retiree.joinable()) retiree.join();
        if (s1.joinable()) s1.join();
        if (s2.joinable()) s2.join();
    });
    ASSERT_TRUE(cleanup_gate->wait_entered());

    auto run_shutdown = [&](bool* dead, size_t* used) {
        mgr.shutdown();
        *dead = !proc->is_alive();
        *used = used_process_count(mgr);
        finished_count.fetch_add(1, std::memory_order_release);
    };
    s1 = std::thread(run_shutdown, &s1_dead, &s1_used);
    s2 = std::thread(run_shutdown, &s2_dead, &s2_used);

    ASSERT_TRUE(enter_gate->wait_entered(2));
    ASSERT_TRUE(wait_gate->wait_entered());
    EXPECT_EQ(0, finished_count.load(std::memory_order_acquire));
    EXPECT_TRUE(proc->is_alive());

    cleanup_gate->release();
    retiree.join();
    s1.join();
    s2.join();

    EXPECT_EQ(2, finished_count.load(std::memory_order_acquire));
    EXPECT_TRUE(s1_dead && s2_dead);
    EXPECT_EQ(0, s1_used);
    EXPECT_EQ(0, s2_used);
}

TEST_F(PythonServerTest, ColdStartEvictsIdleWorkerAfterStoppingChildStalls) {
    test::set_config(config::max_python_process_num, 2);
    auto version = fake_socket_version();
    PythonServerManager mgr;

    ScopedSyncPoints syncs;
    auto reap_gate = syncs.make_gate();
    syncs.on("PythonUDFProcess::background_reap:before_release",
             [reap_gate](auto&&) { reap_gate->block(); });

    auto wedged_proc = create_sleep_process(/*ignore_term=*/true);
    pid_t wedged_pid = wedged_proc->get_child_pid();
    set_process_pool(mgr, make_meta(6100, 1), version, {wedged_proc});
    PythonUDFProcess::force_child_exit_timeouts_for_test(2);
    wedged_proc->shutdown();
    PythonUDFProcess::force_child_exit_timeouts_for_test(0);
    EXPECT_EQ(1, used_process_count(mgr));

    start_pool(mgr, make_meta(6101, 1), version);
    ASSERT_EQ(2, used_process_count(mgr));

    // Even with stopping==1 stalled in reaper, cold-starting 6102 evicts 6101 after grace period.
    start_pool(mgr, make_meta(6102, 1), version);
    EXPECT_TRUE(process_pool_snapshot(mgr, 6101).empty());
    EXPECT_EQ(1, process_pool_snapshot(mgr, 6102).size());
    EXPECT_EQ(2, used_process_count(mgr));

    reap_gate->release();
    EXPECT_TRUE(PythonUDFProcess::wait_background_reaped_for_test(wedged_pid,
                                                                  std::chrono::milliseconds(5000)));
    EXPECT_EQ(1, used_process_count(mgr));
    mgr.shutdown();
}

TEST_F(PythonServerTest, WarmExpansionFailureProbesDeadExistingWorkerBeforeFallback) {
    if (CpuInfo::num_cores() < 2) {
        GTEST_SKIP() << "Requires at least 2 CPU cores for warm expansion";
    }
    test::set_config(config::max_python_process_num, 2);
    setup_doris_home();
    auto python_path = install_fake_python("python3.warm_fail");
    write_fake_server("if mkdir \"" + test_dir_ + "/only_first_ok\" 2>/dev/null; then\n" +
                      std::string(kServerCreatingSocket) + "fi\nexit 1\n");
    PythonVersion version("3.9.16", test_dir_, python_path);
    PythonServerManager mgr;

    std::shared_ptr<PythonFunctionRuntime> pool;
    start_pool(mgr, make_meta(6151, 2), version, &pool);
    ProcessPtr worker1, worker2;
    ASSERT_TRUE(acquire_test_process(mgr, pool, &worker1).ok());
    pid_t worker1_pid = worker1->get_child_pid();

    std::future<Status> expand_future;
    ScopedSyncPoints syncs;
    auto expand_gate = syncs.make_gate();
    syncs.on("PythonUDFProcess::create:before_process_start",
             [expand_gate](auto&&) { expand_gate->block(); });

    expand_future = std::async(std::launch::async,
                               [&]() { return acquire_test_process(mgr, pool, &worker2); });
    syncs.on_teardown([&]() {
        if (expand_future.valid()) expand_future.wait();
    });
    ASSERT_TRUE(expand_gate->wait_entered());

    ::kill(worker1_pid, SIGKILL);
    int exit_status = 0;
    ASSERT_NE(PythonUDFProcess::ChildExitWaitResult::TIMEOUT,
              PythonUDFProcess::wait_child_exit(worker1_pid, std::chrono::milliseconds(2000),
                                                &exit_status));
    expand_gate->release();

    EXPECT_FALSE(expand_future.get().ok());
    EXPECT_EQ(worker2, nullptr);
    EXPECT_TRUE(process_pool_snapshot(mgr, 6151).empty());
    EXPECT_EQ(0, used_process_count(mgr));
    release_test_process(pool, &worker1);
    mgr.shutdown();
}

TEST_F(PythonServerTest, RetainedRuntimeRejectsGetClientOnceManagerShutdownStarts) {
    auto version = unused_version();
    PythonServerManager mgr;
    auto meta2 = make_meta(6302, 1);
    set_process_pool(mgr, meta2, version, {create_sleep_process()});
    auto rt2 = mgr.get_runtime(meta2, version, nullptr).value();

    std::thread shutdown_thread;
    ScopedSyncPoints syncs;
    auto quota_close_gate = syncs.make_gate();
    syncs.on("PythonServerManager::shutdown:after_quota_close",
             [quota_close_gate](auto&&) { quota_close_gate->block(); });

    shutdown_thread = std::thread([&]() { mgr.shutdown(); });
    syncs.on_teardown([&]() {
        if (shutdown_thread.joinable()) shutdown_thread.join();
    });
    ASSERT_TRUE(quota_close_gate->wait_entered());
    ASSERT_FALSE(rt2->is_stopped());

    std::shared_ptr<PythonUDAFClient> client;
    EXPECT_EQ(ErrorCode::SERVICE_UNAVAILABLE, mgr.get_client(rt2, meta2, &client).code());
    ProcessPtr proc;
    EXPECT_EQ(ErrorCode::SERVICE_UNAVAILABLE,
              rt2->acquire_process(&proc, cold_start_acquirer(mgr)).code());

    quota_close_gate->release();
    shutdown_thread.join();
    EXPECT_TRUE(rt2->is_stopped());
}

} // namespace doris
