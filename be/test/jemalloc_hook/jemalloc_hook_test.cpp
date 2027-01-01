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

#include <dlfcn.h>
#include <gtest/gtest.h>
#include <jemalloc/jemalloc.h>
#include <malloc.h>
#include <sched.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "../testutil/scoped_temp_dir.h"

extern "C" void* doris_memalign(size_t alignment, size_t size) noexcept;

namespace doris {

class JemallocHookTest : public testing::Test {
protected:
    using AllocationFunction = void* (*)(size_t);
    using CallocFunction = void* (*)(size_t, size_t);
    using FreeFunction = void (*)(void*);
    using ReallocationFunction = void* (*)(void*, size_t);
    using MemalignFunction = void* (*)(size_t, size_t);

    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(check_executable_interposition());
        ASSERT_NO_FATAL_FAILURE(check_legacy_allocation_pair());
    }

    void check_executable_interposition() {
        // Anchor the lookup to the linked production hook. A libc allocation
        // paired with a libc free could otherwise pass without testing the hook.
        Dl_info hook_image = {};
        ASSERT_NE(0, dladdr(reinterpret_cast<void*>(&doris_memalign), &hook_image));
        constexpr std::array<const char*, 9> symbol_names = {
                "__libc_memalign", "malloc",        "free",
                "__libc_malloc",   "__libc_free",   "__libc_calloc",
                "__libc_realloc",  "__libc_valloc", "__libc_pvalloc"};
        for (size_t i = 0; i < symbol_names.size(); ++i) {
            _allocator_symbols[i] = dlsym(RTLD_DEFAULT, symbol_names[i]);
            ASSERT_NE(nullptr, _allocator_symbols[i]) << symbol_names[i] << ": " << dlerror();
            Dl_info symbol_image = {};
            ASSERT_NE(0, dladdr(_allocator_symbols[i], &symbol_image)) << symbol_names[i];
            ASSERT_EQ(hook_image.dli_fbase, symbol_image.dli_fbase)
                    << symbol_names[i] << " resolved to " << symbol_image.dli_fname
                    << " instead of " << hook_image.dli_fname;
        }
        _memalign = reinterpret_cast<MemalignFunction>(_allocator_symbols[0]);
        _libc_malloc = reinterpret_cast<AllocationFunction>(_allocator_symbols[3]);
        _libc_free = reinterpret_cast<FreeFunction>(_allocator_symbols[4]);
        _libc_calloc = reinterpret_cast<CallocFunction>(_allocator_symbols[5]);
        _libc_realloc = reinterpret_cast<ReallocationFunction>(_allocator_symbols[6]);
        _libc_valloc = reinterpret_cast<AllocationFunction>(_allocator_symbols[7]);
        _libc_pvalloc = reinterpret_cast<AllocationFunction>(_allocator_symbols[8]);
    }

    void check_legacy_allocation_pair() {
        // Exercise the legacy allocation/free pair even on newer glibc versions
        // whose loader no longer uses __libc_memalign for TLS. A subprocess turns
        // an allocator-mismatch crash into a test failure instead of aborting UT.
        ASSERT_EXIT(
                {
                    void* ptr = _memalign(16, 32);
                    const int result = (ptr == nullptr);
                    std::free(ptr);
                    std::_Exit(result);
                },
                testing::ExitedWithCode(0), "");
    }

    std::array<void*, 9> _allocator_symbols = {};
    MemalignFunction _memalign = nullptr;
    AllocationFunction _libc_malloc = nullptr;
    FreeFunction _libc_free = nullptr;
    CallocFunction _libc_calloc = nullptr;
    ReallocationFunction _libc_realloc = nullptr;
    AllocationFunction _libc_valloc = nullptr;
    AllocationFunction _libc_pvalloc = nullptr;
};

static std::vector<int> allowed_cpus() {
    cpu_set_t mask;
    CPU_ZERO(&mask);
    std::vector<int> cpus;
    if (sched_getaffinity(0, sizeof(mask), &mask) != 0) {
        return cpus;
    }
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (CPU_ISSET(cpu, &mask)) {
            cpus.push_back(cpu);
        }
    }
    return cpus;
}

static void check_arena_separation(size_t threshold, unsigned narenas) {
    for (size_t size : {threshold / 2, threshold}) {
        std::unique_ptr<void, decltype(&std::free)> ptr(std::malloc(size), &std::free);
        ASSERT_NE(nullptr, ptr);
        void* allocation = ptr.get();
        unsigned arena = 0;
        size_t arena_size = sizeof(arena);
        ASSERT_EQ(0,
                  jemallctl("arenas.lookup", &arena, &arena_size, &allocation, sizeof(allocation)));
        if (size < threshold) {
            EXPECT_LT(arena, narenas);
        } else {
            EXPECT_EQ(narenas, arena);
        }
    }
}

TEST(JemallocArenaTest, PerCpuAndOversizeArenasAreSeparate) {
    const char* mode = nullptr;
    size_t len = sizeof(mode);
    ASSERT_EQ(0, jemallctl("opt.percpu_arena", &mode, &len, nullptr, 0));
    ASSERT_STREQ("percpu", mode);
    unsigned narenas = 0;
    len = sizeof(narenas);
    ASSERT_EQ(0, jemallctl("opt.narenas", &narenas, &len, nullptr, 0));
    size_t threshold = 0;
    len = sizeof(threshold);
    ASSERT_EQ(0, jemallctl("opt.oversize_threshold", &threshold, &len, nullptr, 0));
    ASSERT_EQ(64ULL << 20, threshold);

    // A new thread selects its arena on first use. Under a single nonzero CPU
    // mask (e.g. taskset -c 27), that CPU maps to arena 0, leaving arena 1
    // exclusively for oversize allocations.
    std::thread worker(check_arena_separation, threshold, narenas);
    worker.join();
}

[[noreturn]] static void exec_sparse_cpu_child(int target_cpu) {
    cpu_set_t sparse_mask;
    CPU_ZERO(&sparse_mask);
    CPU_SET(target_cpu, &sparse_mask);
    if (sched_setaffinity(0, sizeof(sparse_mask), &sparse_mask) != 0) {
        std::_Exit(2);
    }
    setenv("DORIS_JEMALLOC_SPARSE_CHILD", "1", 1);
    char exe_arg[] = "jemalloc_hook_test";
    char filter_arg[] = "--gtest_filter=JemallocArenaTest.PerCpuAndOversizeArenasAreSeparate";
    char* const argv[] = {exe_arg, filter_arg, nullptr};
    execv("/proc/self/exe", argv);
    std::_Exit(127);
}

TEST(JemallocArenaTest, SparseAffinitySubprocessMapsIntoRegisteredArenas) {
    if (std::getenv("DORIS_JEMALLOC_SPARSE_CHILD") != nullptr) {
        return;
    }
    const std::vector<int> cpus = allowed_cpus();
    int target_cpu = -1;
    for (int cpu : cpus) {
        if (cpu > 0) {
            target_cpu = cpu;
        }
    }
    if (target_cpu <= 0) {
        GTEST_SKIP() << "No nonzero CPU in current affinity mask to test sparse CPU mapping";
    }

    ASSERT_EXIT(exec_sparse_cpu_child(target_cpu), testing::ExitedWithCode(0), "");
}

static void pin_current_thread_to_cpu(int target_cpu) {
    cpu_set_t mask;
    CPU_ZERO(&mask);
    CPU_SET(target_cpu, &mask);
    ASSERT_EQ(0, sched_setaffinity(0, sizeof(mask), &mask));
    for (int i = 0; i < 1000 && sched_getcpu() != target_cpu; ++i) {
        sched_yield();
    }
    ASSERT_EQ(target_cpu, sched_getcpu());
}

static void flush_tcache_and_lookup_1k_arena(unsigned* out_arena) {
    ASSERT_EQ(0, jemallctl("thread.tcache.flush", nullptr, nullptr, nullptr, 0));
    void* ptr = jemallocx(1024, 0);
    ASSERT_NE(nullptr, ptr);
    size_t sz = sizeof(*out_arena);
    ASSERT_EQ(0, jemallctl("arenas.lookup", out_arena, &sz, &ptr, sizeof(ptr)));
    jedallocx(ptr, 0);
}

static bool pin_and_lookup_1k_arena(int target_cpu, unsigned* out_arena) {
    pin_current_thread_to_cpu(target_cpu);
    if (testing::Test::HasFatalFailure()) {
        return false;
    }
    flush_tcache_and_lookup_1k_arena(out_arena);
    return !testing::Test::HasFatalFailure();
}

static void check_migrated_worker_arena_switch(int first_cpu, int second_cpu) {
    unsigned first_arena = 0;
    unsigned second_arena = 0;
    if (!pin_and_lookup_1k_arena(first_cpu, &first_arena) ||
        !pin_and_lookup_1k_arena(second_cpu, &second_arena)) {
        return;
    }
    EXPECT_NE(first_arena, second_arena) << "Worker migrated from CPU " << first_cpu << " to CPU "
                                         << second_cpu << " kept arena " << first_arena;
}

TEST(JemallocArenaTest, MigratedWorkerSwitchesArenaOnTcacheRefill) {
    const std::vector<int> cpus = allowed_cpus();
    if (cpus.size() < 2) {
        GTEST_SKIP() << "Need at least two allowed CPUs to test per-CPU arena migration";
    }
    std::thread worker(check_migrated_worker_arena_switch, cpus.front(), cpus.back());
    worker.join();
}

static bool heap_profile_has_nonzero_frame(std::istream& profile) {
    std::string line;
    while (std::getline(profile, line)) {
        if (line.size() < 2 || line[0] != '@' || line[1] != ' ') {
            continue;
        }
        std::istringstream frames(line.substr(2));
        std::string addr_token;
        while (frames >> addr_token) {
            if (std::stoull(addr_token, nullptr, 0) != 0) {
                return true;
            }
        }
    }
    return false;
}

struct ScopedMallctlBool {
    const char* name;
    bool prev = false;
    bool armed = false;

    ScopedMallctlBool(const char* ctl_name, bool next) : name(ctl_name) {
        size_t sz = sizeof(prev);
        armed = (jemallctl(name, &prev, &sz, &next, sizeof(next)) == 0);
    }
    ~ScopedMallctlBool() {
        if (armed) {
            (void)jemallctl(name, nullptr, nullptr, &prev, sizeof(prev));
        }
    }
};

static void verify_dumped_heap_profile(const std::filesystem::path& profile_path) {
    std::ifstream profile(profile_path);
    ASSERT_TRUE(profile.is_open());
    std::string header;
    std::getline(profile, header);
    EXPECT_EQ("heap_v2/1", header);
    std::string tag;
    size_t samples = 0;
    profile >> tag >> samples;
    EXPECT_EQ("t*:", tag);
    EXPECT_GT(samples, 0);
    EXPECT_TRUE(heap_profile_has_nonzero_frame(profile))
            << "Heap profile contains no sampled frame addresses for jeprof";
}

TEST_F(JemallocHookTest, VersionAndHeapProfiling) {
    const char* version = nullptr;
    size_t version_size = sizeof(version);
    ASSERT_EQ(0, jemallctl("version", &version, &version_size, nullptr, 0));
    EXPECT_STREQ(JEMALLOC_VERSION, version);
    EXPECT_EQ(0, std::string(version).find("5.4.0-"));

    bool profiling = false;
    size_t bool_size = sizeof(profiling);
    ASSERT_EQ(0, jemallctl("config.prof", &profiling, &bool_size, nullptr, 0));
    ASSERT_TRUE(profiling);
    ASSERT_EQ(0, jemallctl("opt.prof", &profiling, &bool_size, nullptr, 0));
    ASSERT_TRUE(profiling);

    // Sample every allocation so a small test deterministically produces a profile.
    size_t lg_sample = 0;
    ASSERT_EQ(0, jemallctl("prof.reset", nullptr, nullptr, &lg_sample, sizeof(lg_sample)));
    const test::ScopedTempDirectory temp_dir("jemalloc-profile");
    const auto profile_path = temp_dir.path() / "profile.heap";

    int dump_result = 0;
    {
        ScopedMallctlBool thread_prof("thread.prof.active", true);
        ASSERT_TRUE(thread_prof.armed);
        ScopedMallctlBool global_prof("prof.active", true);
        ASSERT_TRUE(global_prof.armed);

        std::unique_ptr<void, decltype(&std::free)> allocation(std::malloc(1024 * 1024),
                                                               &std::free);
        EXPECT_NE(nullptr, allocation);
        const char* filename = profile_path.c_str();
        dump_result = jemallctl("prof.dump", nullptr, nullptr, &filename, sizeof(filename));
    }
    ASSERT_EQ(0, dump_result);
    verify_dumped_heap_profile(profile_path);
}

TEST_F(JemallocHookTest, LibcAllocationsCanBeFreedThroughPublicEntry) {
    for (size_t size : {0, 17, 4097}) {
        void* ptr = _libc_malloc(size);
        ASSERT_NE(nullptr, ptr);
        std::memset(ptr, 0x5a, size);
        std::free(ptr);
    }
}

TEST_F(JemallocHookTest, PublicAllocationsCanBeFreedThroughLibcEntry) {
    _libc_free(nullptr);
    for (size_t size : {0, 17, 4097}) {
        std::unique_ptr<void, decltype(&std::free)> ptr(std::malloc(size), &std::free);
        ASSERT_NE(nullptr, ptr.get());
        std::memset(ptr.get(), 0x5a, size);
        errno = EDOM;
        _libc_free(ptr.release());
        const int free_errno = errno;
        EXPECT_EQ(EDOM, free_errno);
    }
}

TEST_F(JemallocHookTest, LibcCallocInitializesMemoryAndRejectsOverflow) {
    for (size_t count : {0, 17}) {
        constexpr size_t element_size = 13;
        void* ptr = _libc_calloc(count, element_size);
        ASSERT_NE(nullptr, ptr);
        for (size_t i = 0; i < count * element_size; ++i) {
            EXPECT_EQ(0, static_cast<unsigned char*>(ptr)[i]);
        }
        std::free(ptr);
    }

    errno = 0;
    EXPECT_EQ(nullptr, _libc_calloc(std::numeric_limits<size_t>::max(), 2));
    EXPECT_EQ(ENOMEM, errno);
}

TEST_F(JemallocHookTest, ReallocCanCrossLibcAndPublicEntryPoints) {
    struct AllocationPair {
        AllocationFunction allocate;
        ReallocationFunction reallocate;
        FreeFunction release;
    };
    const std::array<AllocationPair, 3> pairs = {{{&std::malloc, _libc_realloc, &std::free},
                                                  {_libc_malloc, &std::realloc, _libc_free},
                                                  {_libc_malloc, _libc_realloc, &std::free}}};
    for (const auto& pair : pairs) {
        void* ptr = pair.allocate(17);
        ASSERT_NE(nullptr, ptr);
        std::memset(ptr, 0x5a, 17);
        void* resized = pair.reallocate(ptr, 1031);
        ASSERT_NE(nullptr, resized);
        for (size_t i = 0; i < 17; ++i) {
            EXPECT_EQ(0x5a, static_cast<unsigned char*>(resized)[i]);
        }
        std::memset(resized, 0x5a, 1031);
        pair.release(resized);
    }
}

TEST_F(JemallocHookTest, LibcReallocFailurePreservesTheOriginalAllocation) {
    void* ptr = _libc_realloc(nullptr, 17);
    ASSERT_NE(nullptr, ptr);
    std::memset(ptr, 0x5a, 17);

    errno = 0;
    void* resized = _libc_realloc(ptr, std::numeric_limits<size_t>::max());
    const int allocation_errno = errno;
    ASSERT_EQ(nullptr, resized);
    EXPECT_EQ(ENOMEM, allocation_errno);
    for (size_t i = 0; i < 17; ++i) {
        EXPECT_EQ(0x5a, static_cast<unsigned char*>(ptr)[i]);
    }
    std::free(ptr);
}

TEST_F(JemallocHookTest, LibcReallocZeroSizeIsNotReportedAsOutOfMemory) {
    std::unique_ptr<void, decltype(&std::free)> ptr(std::malloc(17), &std::free);
    ASSERT_NE(nullptr, ptr.get());
    errno = 0;
    void* resized = _libc_realloc(ptr.release(), 0);
    const int allocation_errno = errno;
    EXPECT_NE(ENOMEM, allocation_errno);
    std::free(resized);
}

TEST_F(JemallocHookTest, LibcPageAlignedAllocationsCanBeFreed) {
    const long page_size = sysconf(_SC_PAGESIZE);
    ASSERT_GT(page_size, 0);
    for (auto allocate : {_libc_valloc, _libc_pvalloc}) {
        for (size_t size : {size_t {0}, size_t {1}, static_cast<size_t>(page_size) + 1}) {
            void* ptr = allocate(size);
            ASSERT_NE(nullptr, ptr);
            EXPECT_EQ(0, reinterpret_cast<uintptr_t>(ptr) % page_size) << "size: " << size;
            std::memset(ptr, 0x5a, size);
            std::free(ptr);
        }
        errno = 0;
        void* ptr = allocate(std::numeric_limits<size_t>::max());
        const int allocation_errno = errno;
        EXPECT_EQ(nullptr, ptr);
        EXPECT_EQ(ENOMEM, allocation_errno);
    }
}

TEST_F(JemallocHookTest, LibcPvallocRoundsAllocationSizeToPages) {
    const size_t page_size = getpagesize();
    for (size_t size : {size_t {0}, size_t {1}, page_size + 1}) {
        void* ptr = _libc_pvalloc(size);
        ASSERT_NE(nullptr, ptr);
        const size_t rounded_size = (size + page_size - 1) / page_size * page_size;
        ASSERT_GE(malloc_usable_size(ptr), rounded_size);
        std::memset(ptr, 0x5a, rounded_size);
        std::free(ptr);
    }
}

TEST_F(JemallocHookTest, AlignedAllocationsCanBeFreed) {
    for (size_t alignment : {1, 8, 16, 64, 4096}) {
        for (size_t size : {0, 1, 17, 4097}) {
            void* ptr = _memalign(alignment, size);
            ASSERT_NE(nullptr, ptr);
            EXPECT_EQ(0, reinterpret_cast<uintptr_t>(ptr) % alignment);
            std::memset(ptr, 0x5a, size);
            std::free(ptr);
        }
    }
}

TEST_F(JemallocHookTest, AllocationErrorsPreserveMemalignSemantics) {
    errno = 0;
    void* ptr = _memalign(3, 16);
    EXPECT_EQ(nullptr, ptr);
    EXPECT_EQ(EINVAL, errno);
    std::free(ptr);

    errno = 0;
    ptr = _memalign(64, std::numeric_limits<size_t>::max());
    EXPECT_EQ(nullptr, ptr);
    EXPECT_EQ(ENOMEM, errno);
    std::free(ptr);
}

TEST_F(JemallocHookTest, AllocationsCanBeFreedAfterAllocatingThreadsExit) {
    std::array<void*, 64> pointers = {};
    std::array<std::thread, 64> threads;
    for (size_t i = 0; i < threads.size(); ++i) {
        threads[i] = std::thread([&, i] { pointers[i] = _memalign(64, 1031); });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    for (void* ptr : pointers) {
        ASSERT_NE(nullptr, ptr);
        std::memset(ptr, 0x5a, 1031);
        std::free(ptr);
    }
}

TEST_F(JemallocHookTest, LateLoadedDynamicTlsCanBeFreedAfterThreadsExit) {
    std::unique_ptr<void, decltype(&dlclose)> handle(
            dlopen(JEMALLOC_HOOK_TEST_DSO, RTLD_NOW | RTLD_LOCAL), &dlclose);
    ASSERT_NE(nullptr, handle) << dlerror();
    using GetAllocatorSymbols = void (*)(void**);
    auto get_allocator_symbols = reinterpret_cast<GetAllocatorSymbols>(
            dlsym(handle.get(), "jemalloc_hook_test_allocator_symbols"));
    ASSERT_NE(nullptr, get_allocator_symbols) << dlerror();
    std::array<void*, 9> allocator_symbols = {};
    get_allocator_symbols(allocator_symbols.data());
    // Check the DSO's actual relocations for every glibc allocation entry point
    // before exercising dynamic TLS.
    ASSERT_EQ(_allocator_symbols, allocator_symbols);

    using TouchTlsFunction = int (*)();
    auto touch_tls =
            reinterpret_cast<TouchTlsFunction>(dlsym(handle.get(), "jemalloc_hook_test_touch_tls"));
    ASSERT_NE(nullptr, touch_tls) << dlerror();

    // Exceed glibc's default stack cache to exercise TLS deallocation instead
    // of only keeping exited threads' stacks cached.
    for (int round = 0; round < 8; ++round) {
        std::array<int, 64> results = {};
        std::array<std::thread, 64> threads;
        for (size_t i = 0; i < threads.size(); ++i) {
            threads[i] = std::thread([&, i] {
                for (int call = 0; call < 8; ++call) {
                    results[i] = touch_tls();
                }
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }
        for (int result : results) {
            EXPECT_EQ(8, result);
        }
    }
}

} // namespace doris
