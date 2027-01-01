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

#include <bthread/bthread.h>
#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <butil/logging.h>
#include <cctz/civil_time.h>
#include <cctz/time_zone.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#if defined(__linux__) && (defined(MEMORY_SANITIZER) || defined(THREAD_SANITIZER))
#ifndef _OPENMP
#error "Expected _OPENMP to be enabled via in-graph LLVM OpenMP under Linux MSan/TSan"
#endif
#endif

#ifdef _OPENMP
#include <omp.h>
#endif

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <latch>
#include <numeric>
#include <thread>
#include <vector>

#include "common/config.h"

namespace doris::sanitizer_instrumentation_test {

struct SyncedBthreadSharedState {
    bthread_mutex_t mutex;
    bthread_cond_t cond;
    int64_t accumulator = 0;
    int completed = 0;
    int target = 0;
};

struct SyncedBthreadTaskArg {
    SyncedBthreadSharedState* shared = nullptr;
    int64_t delta = 0;
};

void* synced_bthread_worker(void* raw_arg) {
    auto* arg = static_cast<SyncedBthreadTaskArg*>(raw_arg);
    SyncedBthreadSharedState* shared = arg->shared;

    // Exercise cooperative fiber switches and stack save/restore before mutating
    // mutex-protected shared memory.
    bthread_yield();
    bthread_mutex_lock(&shared->mutex);
    shared->accumulator += arg->delta;
    bthread_mutex_unlock(&shared->mutex);

    bthread_yield();

    bthread_mutex_lock(&shared->mutex);
    shared->accumulator += arg->delta * 2;
    ++shared->completed;
    if (shared->completed == shared->target) {
        bthread_cond_broadcast(&shared->cond);
    }
    bthread_mutex_unlock(&shared->mutex);
    return nullptr;
}

#ifdef THREAD_SANITIZER
struct UnsyncedBthreadRaceState {
    std::atomic<int> ready {0};
    std::atomic<bool> go {false};
    int unsynced_counter = 0;
};

void* unsynced_bthread_racer(void* raw_arg) {
    auto* state = static_cast<UnsyncedBthreadRaceState*>(raw_arg);
    state->ready.fetch_add(1, std::memory_order_acq_rel);
    while (!state->go.load(std::memory_order_acquire)) {
        bthread_yield();
    }
    for (int i = 0; i < 64; ++i) {
        // Deliberately unsynchronized read-modify-write across bthreads. TSan sees it between two
        // workers only: a fiber switch orders the bthreads of one worker, because they share the
        // scheduler state, the object pools, and the thread-local data of that worker.
        state->unsynced_counter = state->unsynced_counter + 1;
        bthread_yield();
    }
    return nullptr;
}
#endif

TEST(SanitizerInstrumentationTest, JavaSupportDefaultMatchesSanitizerMode) {
#ifdef MEMORY_SANITIZER
    EXPECT_FALSE(config::enable_java_support);
#else
    EXPECT_TRUE(config::enable_java_support);
#endif
}

TEST(SanitizerInstrumentationTest, ConcurrentGlogCctzAndBrpcRateLimitedLogging) {
    // Verify LogMessageTime matches cctz local timezone decomposition for a fixed epoch.
    constexpr std::time_t kFixedEpoch = 1700000000;
    const auto expected =
            cctz::local_time_zone().lookup(std::chrono::system_clock::from_time_t(kFixedEpoch));
    google::LogMessageTime log_time(kFixedEpoch, static_cast<double>(kFixedEpoch) + 0.125);
    EXPECT_EQ(log_time.year() + 1900, expected.cs.year());
    EXPECT_EQ(log_time.month() + 1, expected.cs.month());
    EXPECT_EQ(log_time.day(), expected.cs.day());
    EXPECT_EQ(log_time.hour(), expected.cs.hour());
    EXPECT_EQ(log_time.min(), expected.cs.minute());
    EXPECT_EQ(log_time.sec(), expected.cs.second());
    EXPECT_EQ(log_time.gmtoff(), static_cast<long int>(expected.offset));

    // Hammer concurrent glog timestamp formatting and brpc LOG_EVERY_SECOND / LOG_FIRST_N
    // across 8 OS threads to verify zero tzset_internal or non-atomic static counter races.
    constexpr int kThreads = 8;
    constexpr int kIters = 32;
    std::latch start_gate(kThreads);
    std::atomic<int64_t> observed_sum {0};
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            start_gate.arrive_and_wait();
            int64_t local_sum = 0;
            for (int i = 0; i < kIters; ++i) {
                google::LogMessageTime msg_time(kFixedEpoch + i, static_cast<double>(kFixedEpoch));
                local_sum += msg_time.hour() + msg_time.min() + msg_time.sec();
                LOG_FIRST_N(INFO, 2) << "SanitizerInstrumentationTest LOG_FIRST_N tid=" << t;
                LOG_EVERY_SECOND(INFO) << "SanitizerInstrumentationTest LOG_EVERY_SECOND tid=" << t;
            }
            observed_sum.fetch_add(local_sum, std::memory_order_relaxed);
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    EXPECT_GT(observed_sum.load(std::memory_order_relaxed), 0);
}

#ifdef _OPENMP
TEST(SanitizerInstrumentationTest, OpenMpParallelBarrierAndStackMicrotaskArgs) {
    // Capture >6 local variables so the outlined OpenMP microtask passes arguments
    // both in registers and on the stack (__kmp_invoke_microtask stack shadow test
    // under MSan), and read cross-thread neighbor slots after an OpenMP barrier
    // (OMPT Archer barrier happens-before test under TSan). The variables are volatile, or the
    // compiler folds their sum and captures none of them.
    volatile int64_t c0 = 1;
    volatile int64_t c1 = 2;
    volatile int64_t c2 = 3;
    volatile int64_t c3 = 4;
    volatile int64_t c4 = 5;
    volatile int64_t c5 = 6;
    volatile int64_t c6 = 7;
    volatile int64_t c7 = 8;
    volatile int64_t c8 = 9;
    volatile int64_t c9 = 10;

    constexpr int kSlots = 128;
    std::vector<int64_t> slots(kSlots, 0);
    int64_t checksum = 0;

#pragma omp parallel num_threads(4) reduction(+ : checksum)
    {
        const int64_t weight = c0 + c1 + c2 + c3 + c4 + c5 + c6 + c7 + c8 + c9;
#pragma omp for schedule(static, 4)
        for (int i = 0; i < kSlots; ++i) {
            slots[i] = static_cast<int64_t>(i + 1) * weight;
        }
        // Implicit barrier at end of `#pragma omp for` synchronizes all worker writes
        // before neighbor reads in the next loop.
#pragma omp for schedule(dynamic, 3)
        for (int i = 0; i < kSlots; ++i) {
            checksum += slots[i] + slots[(i + 1) % kSlots];
        }
    }

    constexpr int64_t kWeight = 55;
    int64_t expected = 0;
    for (int i = 0; i < kSlots; ++i) {
        const auto cur = static_cast<int64_t>(i + 1) * kWeight;
        const auto nxt = static_cast<int64_t>(((i + 1) % kSlots) + 1) * kWeight;
        expected += cur + nxt;
    }
    EXPECT_EQ(checksum, expected);
}
#endif

void run_synced_bthread_wave(SyncedBthreadSharedState& shared, int wave, int tasks_per_wave,
                             int64_t* expected_total) {
    shared.completed = 0;
    shared.target = tasks_per_wave;
    std::vector<bthread_t> tids(tasks_per_wave);
    std::vector<SyncedBthreadTaskArg> args(tasks_per_wave);

    for (int i = 0; i < tasks_per_wave; ++i) {
        const auto delta = static_cast<int64_t>(wave * 100 + i + 1);
        args[i] = SyncedBthreadTaskArg {.shared = &shared, .delta = delta};
        *expected_total += delta * 3;
        const int rc = ((i & 1) == 0) ? bthread_start_background(&tids[i], nullptr,
                                                                 synced_bthread_worker, &args[i])
                                      : bthread_start_urgent(&tids[i], nullptr,
                                                             synced_bthread_worker, &args[i]);
        ASSERT_EQ(0, rc);
    }

    bthread_mutex_lock(&shared.mutex);
    while (shared.completed < shared.target) {
        bthread_cond_wait(&shared.cond, &shared.mutex);
    }
    bthread_mutex_unlock(&shared.mutex);

    for (bthread_t tid : tids) {
        ASSERT_EQ(0, bthread_join(tid, nullptr));
    }
}

TEST(SanitizerInstrumentationTest, BthreadSynchronizedHandoffAndStackReuse) {
    SyncedBthreadSharedState shared;
    ASSERT_EQ(0, bthread_mutex_init(&shared.mutex, nullptr));
    ASSERT_EQ(0, bthread_cond_init(&shared.cond, nullptr));

    // Run multiple waves so pooled ContextualStacks and TaskMetas are recycled
    // across both start_background and start_urgent (ending_sched stack handoff).
    constexpr int kWaves = 3;
    constexpr int kTasksPerWave = 16;
    int64_t expected_total = 0;
    for (int wave = 0; wave < kWaves; ++wave) {
        run_synced_bthread_wave(shared, wave, kTasksPerWave, &expected_total);
    }

    EXPECT_EQ(shared.accumulator, expected_total);
    bthread_cond_destroy(&shared.cond);
    bthread_mutex_destroy(&shared.mutex);
}

struct UrgentParentArg {
    int64_t value = 0;
    int rc = -1;
};

void* urgent_child(void* raw_arg) {
    static_cast<UrgentParentArg*>(raw_arg)->value += 1;
    bthread_yield();
    static_cast<UrgentParentArg*>(raw_arg)->value += 2;
    return nullptr;
}

void* urgent_parent(void* raw_arg) {
    auto* arg = static_cast<UrgentParentArg*>(raw_arg);
    for (int i = 0; i < 16; ++i) {
        arg->value += 4;
        bthread_t child;
        arg->rc = bthread_start_urgent(&child, nullptr, urgent_child, arg);
        if (arg->rc != 0) {
            return nullptr;
        }
        bthread_join(child, nullptr);
    }
    return nullptr;
}

// A bthread that starts an urgent child gives its worker to the child at once. From a pthread, as in
// the test above, bthread_start_urgent() only queues the child.
TEST(SanitizerInstrumentationTest, BthreadUrgentStartFromWorker) {
    UrgentParentArg arg;
    bthread_t parent;
    ASSERT_EQ(0, bthread_start_background(&parent, nullptr, urgent_parent, &arg));
    ASSERT_EQ(0, bthread_join(parent, nullptr));
    EXPECT_EQ(0, arg.rc);
    EXPECT_EQ(16 * 7, arg.value);
}

#ifdef THREAD_SANITIZER
[[noreturn]] void run_unsynchronized_bthread_race_child() {
    UnsyncedBthreadRaceState state;
    constexpr size_t kRacers = 4;
    std::array<bthread_t, kRacers> tids {};
    for (bthread_t& tid : tids) {
        if (bthread_start_background(&tid, nullptr, unsynced_bthread_racer, &state) != 0) {
            std::_Exit(2);
        }
    }
    while (state.ready.load(std::memory_order_acquire) < static_cast<int>(kRacers)) {
        std::this_thread::yield();
    }
    state.go.store(true, std::memory_order_release);
    for (bthread_t tid : tids) {
        bthread_join(tid, nullptr);
    }
    // std::exit invokes __tsan_on_finalize so TSan exits with its error code
    // even if halt_on_error=0 was passed in TSAN_OPTIONS.
    std::exit(0);
}

TEST(SanitizerInstrumentationTest, BthreadUnsynchronizedRaceDetectedUnderTsan) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    const char* raw_prev = std::getenv("TSAN_OPTIONS");
    const bool had_prev = (raw_prev != nullptr);
    const std::string prev_opts = had_prev ? raw_prev : "";
    setenv("TSAN_OPTIONS", "halt_on_error=0:exitcode=66:ignore_noninstrumented_modules=1", 1);
    struct RestoreTsanOptions {
        bool had_prev;
        std::string prev_opts;
        ~RestoreTsanOptions() {
            if (had_prev) {
                setenv("TSAN_OPTIONS", prev_opts.c_str(), 1);
            } else {
                unsetenv("TSAN_OPTIONS");
            }
        }
    } restore {had_prev, prev_opts};
    EXPECT_EXIT(
            run_unsynchronized_bthread_race_child(),
            [](int exit_status) { return exit_status != 0; }, "ThreadSanitizer: data race");
}
#endif

} // namespace doris::sanitizer_instrumentation_test
