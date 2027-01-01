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
#include <sys/syscall.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <iterator>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <vector>

// Tests of std::shared_mutex itself: BE depends on an order between readers and writers that the C++
// standard leaves open. glibc's pthread_rwlock_t, and so libstdc++, has it. libc++ gets it from
// thirdparty/patches/source-build/llvm-project-20.1.7.src/01-shared-mutex-reader-order.patch.

namespace doris {

#ifdef __linux__
// Holds a shared lock, starts a thread that waits for the exclusive lock, and expects lock_shared_again
// to get a second shared lock.
template <typename Mutex, typename LockSharedAgain>
void expect_waiting_writer_lets_readers_in(LockSharedAgain lock_shared_again) {
    Mutex mutex;
    std::atomic<int64_t> writer_tid {0};
    std::atomic<bool> written {false};

    mutex.lock_shared();
    std::thread writer([&] {
        writer_tid = syscall(SYS_gettid);
        std::unique_lock lock(mutex);
        written = true;
    });

    const auto writer_sleeps = [&] {
        std::ifstream file("/proc/self/task/" + std::to_string(writer_tid) + "/stat");
        const std::string stat((std::istreambuf_iterator<char>(file)), {});
        // The state follows the thread name, which is in parentheses.
        const size_t name_end = stat.rfind(')');
        return name_end != std::string::npos && stat.substr(name_end, 3) == ") S";
    };
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    bool writer_waits = false;
    while (!writer_waits && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
        writer_waits = writer_sleeps();
    }
    EXPECT_TRUE(writer_waits);

    const bool locked_again = lock_shared_again(mutex);
    EXPECT_TRUE(locked_again);
    if (locked_again) {
        mutex.unlock_shared();
    }
    EXPECT_FALSE(written);
    mutex.unlock_shared();
    writer.join();
    EXPECT_TRUE(written);
}

// Some code takes a shared lock twice in one thread, such as DeleteBitmap::snapshot(). This must work
// even if a writer starts to wait between the two calls.
TEST(SharedMutexTest, WaitingWriterDoesNotBlockReaders) {
    expect_waiting_writer_lets_readers_in<std::shared_mutex>([](std::shared_mutex& mutex) {
        // try_lock_shared() first: lock_shared() would hang if waiting writers blocked readers.
        if (!mutex.try_lock_shared()) {
            return false;
        }
        mutex.lock_shared();
        mutex.unlock_shared();
        return true;
    });
}

// Loads take the migration lock of a tablet with a timeout. They must get it while a storage migration
// waits for a schema change to release it, which can take longer than any load waits.
TEST(SharedMutexTest, WaitingWriterDoesNotBlockTimedReaders) {
    expect_waiting_writer_lets_readers_in<std::shared_timed_mutex>(
            [](std::shared_timed_mutex& mutex) {
                return mutex.try_lock_shared_for(std::chrono::seconds(1));
            });
}
#endif

TEST(SharedMutexTest, WriterExcludesOthers) {
    constexpr int THREADS = 4;
    constexpr int ROUNDS = 2000;
    std::shared_mutex mutex;
    // Writers change all numbers, so they differ only while a writer owns the lock.
    std::array<int64_t, 64> numbers {};
    std::atomic<int64_t> torn_reads {0};

    std::vector<std::thread> threads;
    for (int i = 0; i < THREADS; ++i) {
        threads.emplace_back([&] {
            for (int round = 0; round < ROUNDS; ++round) {
                std::unique_lock lock(mutex);
                for (auto& number : numbers) {
                    ++number;
                }
            }
        });
        threads.emplace_back([&] {
            for (int round = 0; round < ROUNDS; ++round) {
                std::shared_lock lock(mutex);
                for (const auto& number : numbers) {
                    torn_reads += number != numbers[0];
                }
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(torn_reads, 0);
    EXPECT_EQ(numbers[0], THREADS * ROUNDS);
}

} // namespace doris
