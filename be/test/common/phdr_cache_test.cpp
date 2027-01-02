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

#if defined(__linux__) && !defined(THREAD_SANITIZER) && !defined(USE_MUSL)

#include "common/phdr_cache.h"

#include <dlfcn.h>
#include <gtest/gtest.h>
#include <link.h>

#include <cstdlib>
#include <filesystem>
#include <string>
#include <string_view>

#include "testutil/scoped_temp_dir.h"

namespace phdr_cache_test {

struct PhdrSearchQuery {
    std::string_view expected_path;
    bool found = false;
};

int find_test_dso(dl_phdr_info* info, size_t /*size*/, void* data) {
    auto* query = reinterpret_cast<PhdrSearchQuery*>(data);
    if (info->dlpi_name != nullptr && std::string_view(info->dlpi_name) == query->expected_path) {
        query->found = true;
        return 1;
    }
    return 0;
}

bool phdr_contains_test_dso(std::string_view expected_path) {
    PhdrSearchQuery query {.expected_path = expected_path};
    dl_iterate_phdr(find_test_dso, &query);
    return query.found;
}

bool unwind_phdr_cache_contains_test_dso(std::string_view expected_path, uintptr_t ip) {
    PhdrSearchQuery query {.expected_path = expected_path};
    doris_unwind_iterate_phdr(find_test_dso, &query, ip);
    return query.found;
}

std::filesystem::path source_test_dso_path() {
    const char* doris_home = std::getenv("DORIS_HOME");
    std::filesystem::path path = doris_home == nullptr ? "." : doris_home;
    path /= "libphdr_cache_test_dso.so";
    return path;
}

} // namespace phdr_cache_test

#if defined(ADDRESS_SANITIZER)
TEST(PhdrCacheDeathTest, FailedSymbolLookupsWithSlowUnwinding) {
    const char* asan_options = std::getenv("ASAN_OPTIONS");
    const bool had_options = asan_options != nullptr;
    const std::string saved_options = had_options ? asan_options : "";
    const std::string child_options = saved_options + ":fast_unwind_on_malloc=0:disable_coredump=1";
    ASSERT_EQ(0, setenv("ASAN_OPTIONS", child_options.c_str(), 1));

    // Re-exec so ASAN reads the slow-unwind option before initializing the child process.
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(
            {
                // Do not consume dlerror() between lookups: the second dlsym must free the
                // first lookup's error string while ASAN collects the free stack trace.
                void* first = dlsym(RTLD_DEFAULT, "doris_phdr_cache_missing_symbol_one");
                void* second = dlsym(RTLD_DEFAULT, "doris_phdr_cache_missing_symbol_two");
                std::_Exit(static_cast<int>(first != nullptr || second != nullptr));
            },
            ::testing::ExitedWithCode(0), "");

    EXPECT_EQ(0, had_options ? setenv("ASAN_OPTIONS", saved_options.c_str(), 1)
                             : unsetenv("ASAN_OPTIONS"));
}
#endif

// Covers the exact late-dlopen risk of PHDR caching. Normal callers of dl_iterate_phdr must keep
// seeing the live loader list, while the stack-trace signal handler can explicitly opt in to the
// cached snapshot to avoid re-entering glibc's loader lock from an interrupted thread.
TEST(PhdrCacheTest, DefaultLoaderViewIsLiveWhileScopedViewUsesSnapshot) {
    // Copy the DSO into a unique temp directory per invocation so repeated runs in one process
    // (GTEST_REPEAT) each load a fresh link_map entry without calling dlclose().
    doris::test::ScopedTempDirectory temp_dir("phdr_cache_test");
    const std::filesystem::path unique_dso = temp_dir.path() / "libphdr_cache_test_dso.so";
    std::filesystem::copy_file(phdr_cache_test::source_test_dso_path(), unique_dso);
    const std::string dso_path = unique_dso.string();

    updatePHDRCache();
    ASSERT_TRUE(hasPHDRCache());
    ASSERT_FALSE(phdr_cache_test::phdr_contains_test_dso(dso_path))
            << "test DSO was loaded before the snapshot";

    void* handle = dlopen(dso_path.c_str(), RTLD_NOW | RTLD_LOCAL);
    ASSERT_NE(nullptr, handle) << dlerror();
    using MarkerFunction = int (*)();
    auto* marker = reinterpret_cast<MarkerFunction>(dlsym(handle, "phdr_cache_test_dso_marker"));
    ASSERT_NE(nullptr, marker) << dlerror();
    // Keep the handle open. Several sanitizer configurations are known to be fragile around
    // dlclose(), and this test only needs a late-loaded object in the process loader list.
    (void)handle;

    EXPECT_TRUE(phdr_cache_test::phdr_contains_test_dso(dso_path))
            << "default dl_iterate_phdr must use glibc's live loader list";

    {
        ScopedPHDRCacheRead cache_scope;
#if defined(ADDRESS_SANITIZER) || defined(LEAK_SANITIZER) || defined(MEMORY_SANITIZER)
        EXPECT_TRUE(phdr_cache_test::phdr_contains_test_dso(dso_path))
                << "ASAN/LSAN/MSAN must use the live loader list even inside a cache scope";
#else
        EXPECT_FALSE(phdr_cache_test::phdr_contains_test_dso(dso_path))
                << "scoped PHDR cache should read the pre-dlopen snapshot";
#endif
    }
    EXPECT_FALSE(phdr_cache_test::unwind_phdr_cache_contains_test_dso(
            dso_path, reinterpret_cast<uintptr_t>(marker)))
            << "libunwind PHDR hook should also read the pre-dlopen snapshot";

    updatePHDRCache();
    EXPECT_TRUE(phdr_cache_test::unwind_phdr_cache_contains_test_dso(
            dso_path, reinterpret_cast<uintptr_t>(marker)))
            << "libunwind PHDR hook should use the refreshed snapshot without scoped opt-in";
    {
        ScopedPHDRCacheRead cache_scope;
        EXPECT_TRUE(phdr_cache_test::phdr_contains_test_dso(dso_path))
                << "refreshed scoped PHDR cache should include the late-loaded DSO";
    }
}

#endif
