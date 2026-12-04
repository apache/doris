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

#include "format/table/paimon/paimon_file_io.h"

#include <gtest/gtest.h>
#include <paimon_rust/paimon.h>

#include <array>
#include <barrier>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <thread>

#include "gen_cpp/Descriptors_types.h"
#include "io/cache/block_file_cache_factory.h"
#include "io/cache/block_file_cache_test_common.h"
#include "io/cache/cache_context.h"
#include "io/cache/file_block.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "runtime/workload_management/resource_context.h"
#include "testutil/test_config.h"

namespace doris::paimon {
namespace {

class PaimonFileIOTest : public testing::Test {
protected:
    void SetUp() override {
        _previous = io::FileCacheFactory::instance();
        _factory = std::make_unique<io::FileCacheFactory>();
        ExecEnv::GetInstance()->set_file_cache_factory(_factory.get());
        _path = (std::filesystem::current_path() / "paimon-file-cache-XXXXXX").string();
        ASSERT_NE(mkdtemp(_path.data()), nullptr);
        auto settings = io::get_file_cache_settings(8 * 1024 * 1024, 0, 0, 0, 100, 0);
        settings.max_file_block_size = 4;
        auto status = _factory->create_file_cache(_path, settings);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(io::wait_until_cache_ready(*_factory->get_caches().front()));
        _resources = ResourceContext::create_shared();
        _resources->memory_context()->set_mem_tracker(MemTrackerLimiter::create_shared(
                MemTrackerLimiter::Type::QUERY, "paimon-cache-callback-test"));
        _callbacks = make_file_cache_callbacks(_factory.get(), "catalog-identity:", _resources,
                                               TUniqueId());
    }

    void TearDown() override {
        if (_callbacks.destroy != nullptr) {
            _callbacks.destroy(_callbacks.context);
        }
        _resources.reset();
        _factory.reset();
        ExecEnv::GetInstance()->set_file_cache_factory(_previous);
        std::error_code error;
        std::filesystem::remove_all(_path, error);
        EXPECT_FALSE(error) << error;
    }

    static const uint8_t* bytes(const std::string& s) {
        return reinterpret_cast<const uint8_t*>(s.data());
    }

    int64_t get(const std::string& path, uint64_t offset, size_t size, uint8_t* output) const {
        return _callbacks.get(_callbacks.context, bytes(path), path.size(), offset, size, output);
    }

    int put(const std::string& path, uint64_t offset, const std::string& data) const {
        return _callbacks.put(_callbacks.context, bytes(path), path.size(), offset, bytes(data),
                              data.size());
    }

    void repeated_round_trip(const std::string& path) const {
        for (int i = 0; i < 20; ++i) {
            EXPECT_EQ(put(path, 0, "abcdefgh"), 0);
            std::array<uint8_t, 8> output {};
            const auto size = get(path, 0, 8, output.data());
            if (size != -1) {
                EXPECT_EQ(size, 8);
                EXPECT_EQ(std::string(reinterpret_cast<char*>(output.data()), 8), "abcdefgh");
            }
        }
    }

    io::FileCacheFactory* _previous = nullptr;
    std::unique_ptr<io::FileCacheFactory> _factory;
    std::shared_ptr<ResourceContext> _resources;
    std::string _path;
    paimon_file_cache_callbacks_v1 _callbacks {};
};

DORIS_TEST_SUITE_CONFIG(PaimonFileIOTest) {
    io::declare_block_file_cache_test_config();
    config::enable_file_cache = true;
}

TEST_F(PaimonFileIOTest, ExplicitBypassCreatesPlainFileIOWithoutRetainingCallbackResources) {
    TPaimonTableDesc descriptor;
    descriptor.__set_table_path(_path);
    descriptor.__set_storage_options({});
    for (bool use_cache : {false, true}) {
        auto resources = ResourceContext::create_shared();
        resources->memory_context()->set_mem_tracker(_resources->memory_context()->mem_tracker());
        std::weak_ptr<ResourceContext> lifetime = resources;
        auto result = create_file_io(descriptor, resources, TUniqueId(), use_cache);
        ASSERT_EQ(result.error, nullptr);
        resources.reset();
        EXPECT_EQ(lifetime.expired(), !use_cache);
        paimon_file_io_free(result.file_io);
        EXPECT_TRUE(lifetime.expired());
    }
}

TEST_F(PaimonFileIOTest, DestroyOnScannerThreadPreservesItsAttachedTask) {
    auto scanner = ResourceContext::create_shared();
    scanner->memory_context()->set_mem_tracker(MemTrackerLimiter::create_shared(
            MemTrackerLimiter::Type::QUERY, "paimon-cache-scanner-destroy-test"));
    SCOPED_ATTACH_TASK(scanner);
    _callbacks.destroy(_callbacks.context);
    _callbacks.destroy = nullptr;
    ASSERT_TRUE(thread_context()->is_attach_task());
    EXPECT_EQ(thread_context()->resource_ctx().get(), scanner.get());
}

TEST_F(PaimonFileIOTest, MissPutSliceAndInvalidationPreserveBytesAndBinaryKeys) {
    const std::string path("storage\0schema/schema-1", 23);
    std::array<uint8_t, 8> output {};
    EXPECT_EQ(get(path, 0, 8, output.data()), -1);
    ASSERT_EQ(put(path, 0, "abcdefgh"), 0);
    ASSERT_EQ(get(path, 2, 4, output.data()), 4);
    EXPECT_EQ(std::string(reinterpret_cast<char*>(output.data()), 4), "cdef");
    // A C-string truncation would incorrectly hit this different storage key.
    EXPECT_EQ(get("storage", 0, 4, output.data()), -1);
    EXPECT_EQ(_callbacks.invalidate_path(_callbacks.context, bytes(path), path.size()), 0);
    EXPECT_EQ(get(path, 0, 8, output.data()), -1);
    ASSERT_EQ(put(path, 0, "12345678"), 0);
    const std::string prefix("storage\0schema/", 15);
    EXPECT_EQ(_callbacks.invalidate_prefix(_callbacks.context, bytes(prefix), prefix.size()), 0);
    EXPECT_EQ(get(path, 0, 8, output.data()), -1);
}

TEST_F(PaimonFileIOTest, CompetingDownloaderAndPartialPutCannotPublishAnIncompleteBlock) {
    const std::string path = "schema/schema-2";
    const auto key = io::BlockFileCache::hash("catalog-identity:" + path);
    io::ReadStatistics stats;
    io::CacheContext context;
    context.stats = &stats;
    context.cache_type = io::FileCacheType::INDEX;
    auto blocks = _factory->get_by_path(key)->get_or_set(key, 0, 4, context);
    blocks.file_blocks.front()->get_or_set_downloader();
    ASSERT_TRUE(blocks.file_blocks.front()->is_downloader());
    std::thread competing([&] {
        std::array<uint8_t, 4> output {};
        EXPECT_EQ(put(path, 0, "abcd"), 0);
        EXPECT_EQ(get(path, 0, 4, output.data()), -1);
    });
    competing.join();
    ASSERT_TRUE(blocks.file_blocks.front()->append(Slice("abcd", 4)).ok());
    ASSERT_TRUE(blocks.file_blocks.front()->finalize().ok());
    EXPECT_EQ(put(path, 1, "XX"), 0);
    std::array<uint8_t, 4> output {};
    ASSERT_EQ(get(path, 0, 4, output.data()), 4);
    EXPECT_EQ(std::string(reinterpret_cast<char*>(output.data()), 4), "abcd");
}

TEST_F(PaimonFileIOTest, CallbacksAreConcurrentAndCredentialNamespacesAreIsolated) {
    const std::string path = "schema/schema-3";
    auto other = make_file_cache_callbacks(_factory.get(), "another-credential:", _resources,
                                           TUniqueId());
    std::barrier start(3);
    std::array<std::thread, 2> workers;
    for (auto& worker : workers) {
        worker = std::thread([&] {
            start.arrive_and_wait();
            repeated_round_trip(path);
        });
    }
    start.arrive_and_wait();
    for (auto& worker : workers) {
        worker.join();
    }
    std::array<uint8_t, 8> output {};
    EXPECT_EQ(other.get(other.context, bytes(path), path.size(), 0, 8, output.data()), -1);
    other.destroy(other.context);
    std::weak_ptr<ResourceContext> lifetime = _resources;
    _resources.reset();
    EXPECT_FALSE(lifetime.expired());
    _callbacks.destroy(_callbacks.context);
    _callbacks.destroy = nullptr;
    EXPECT_TRUE(lifetime.expired());
}

} // namespace
} // namespace doris::paimon
