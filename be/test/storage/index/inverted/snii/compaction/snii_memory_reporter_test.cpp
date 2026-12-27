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

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <thread>
#include <type_traits>
#include <utility>

#include "common/status.h"
#include "storage/index/inverted/snii/writer/memory_reporter.h"

namespace {

namespace ErrorCode = doris::ErrorCode;
using doris::snii::writer::MemoryReporter;

static_assert(!std::is_copy_constructible_v<MemoryReporter::Reservation>);
static_assert(!std::is_copy_assignable_v<MemoryReporter::Reservation>);
static_assert(std::is_nothrow_move_constructible_v<MemoryReporter::Reservation>);
static_assert(std::is_nothrow_move_assignable_v<MemoryReporter::Reservation>);

TEST(SniiMemoryReporterTest, ReservationGrowthFailureLeavesStateUnchanged) {
    int64_t mirrored_bytes = 0;
    MemoryReporter reporter([&](int64_t delta) { mirrored_bytes += delta; }, 100);

    {
        auto first = reporter.make_reservation();
        ASSERT_TRUE(first.set_bytes(60).ok());
        EXPECT_EQ(first.bytes(), 60);
        EXPECT_EQ(reporter.current_bytes(), 60);
        EXPECT_EQ(mirrored_bytes, 60);

        const auto rejected = first.set_bytes(101);
        EXPECT_TRUE(rejected.is<ErrorCode::MEM_LIMIT_EXCEEDED>());
        EXPECT_EQ(first.bytes(), 60);
        EXPECT_EQ(reporter.current_bytes(), 60);
        EXPECT_EQ(mirrored_bytes, 60);

        auto second = reporter.make_reservation();
        ASSERT_TRUE(second.set_bytes(40).ok());
        EXPECT_EQ(reporter.current_bytes(), 100);
        EXPECT_EQ(mirrored_bytes, 100);

        ASSERT_TRUE(first.set_bytes(20).ok());
        EXPECT_EQ(reporter.current_bytes(), 60);
        EXPECT_EQ(mirrored_bytes, 60);
        second.reset();
        EXPECT_EQ(reporter.current_bytes(), 20);
        EXPECT_EQ(mirrored_bytes, 20);
    }

    EXPECT_EQ(reporter.current_bytes(), 0);
    EXPECT_EQ(mirrored_bytes, 0);
}

TEST(SniiMemoryReporterTest, ReservationIncludesLegacyReportedBytesAtAcquireTime) {
    MemoryReporter reporter(nullptr, 100);
    reporter.report(40);

    auto reservation = reporter.make_reservation();
    const auto rejected = reservation.set_bytes(61);
    EXPECT_TRUE(rejected.is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(reservation.bytes(), 0);
    EXPECT_EQ(reporter.current_bytes(), 40);

    ASSERT_TRUE(reservation.set_bytes(60).ok());
    EXPECT_EQ(reporter.current_bytes(), 100);
    reservation.reset();
    reporter.report(-40);
    EXPECT_EQ(reporter.current_bytes(), 0);
}

TEST(SniiMemoryReporterTest, SpillThresholdReservationsRemainAccountedAboveCap) {
    MemoryReporter reporter(nullptr, 100, MemoryReporter::CapPolicy::kSpillThreshold);
    reporter.report(120);
    EXPECT_TRUE(reporter.over_cap());

    auto reservation = reporter.make_reservation();
    ASSERT_TRUE(reservation.set_bytes(60).ok());
    EXPECT_EQ(reservation.bytes(), 60);
    EXPECT_EQ(reporter.current_bytes(), 180);
    EXPECT_TRUE(reporter.over_cap());

    reservation.reset();
    reporter.report(-120);
    EXPECT_EQ(reporter.current_bytes(), 0);
}

TEST(SniiMemoryReporterTest, ReservationMoveTransfersChargeAndUnlimitedCapStillCounts) {
    int64_t mirrored_bytes = 0;
    MemoryReporter reporter([&](int64_t delta) { mirrored_bytes += delta; });

    auto source = reporter.make_reservation();
    ASSERT_TRUE(source.set_bytes(512).ok());
    auto destination = std::move(source);
    EXPECT_EQ(source.bytes(), 0);
    EXPECT_EQ(destination.bytes(), 512);
    EXPECT_EQ(reporter.current_bytes(), 512);

    ASSERT_TRUE(destination.set_bytes(1024).ok());
    EXPECT_EQ(reporter.current_bytes(), 1024);
    ASSERT_TRUE(destination.set_bytes(17).ok());
    EXPECT_EQ(reporter.current_bytes(), 17);
    EXPECT_EQ(mirrored_bytes, 17);

    auto replacement = reporter.make_reservation();
    ASSERT_TRUE(replacement.set_bytes(23).ok());
    destination = std::move(replacement);
    EXPECT_EQ(reporter.current_bytes(), 23);
    EXPECT_EQ(destination.bytes(), 23);
    destination.reset();
    EXPECT_EQ(reporter.current_bytes(), 0);
    EXPECT_EQ(mirrored_bytes, 0);
}

TEST(SniiMemoryReporterTest, RequiredReservationTakesTheRoomOfOptionalMemory) {
    int64_t mirrored_bytes = 0;
    MemoryReporter reporter([&](int64_t delta) { mirrored_bytes += delta; }, 100);
    auto first = reporter.make_optional_reservation();
    auto second = reporter.make_optional_reservation();
    reporter.add_optional_holder([&] { first.reset(); });
    const auto second_holder = reporter.add_optional_holder([&] { second.reset(); });
    ASSERT_TRUE(first.set_bytes(20).ok());
    ASSERT_TRUE(second.set_bytes(30).ok());

    auto required = reporter.make_reservation();
    ASSERT_TRUE(required.set_bytes(50).ok());
    EXPECT_EQ(first.bytes(), 20);
    EXPECT_EQ(second.bytes(), 30);

    // One holder makes enough room, so the other keeps its memory.
    ASSERT_TRUE(required.set_bytes(70).ok());
    EXPECT_EQ(first.bytes(), 0);
    EXPECT_EQ(second.bytes(), 30);
    EXPECT_EQ(reporter.current_bytes(), 100);
    EXPECT_EQ(mirrored_bytes, 100);

    // Not enough room even without the optional memory, so it stays.
    EXPECT_TRUE(required.set_bytes(101).is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(second.bytes(), 30);
    EXPECT_EQ(required.bytes(), 70);

    reporter.remove_optional_holder(second_holder);
    EXPECT_TRUE(required.set_bytes(80).is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(second.bytes(), 30);
}

TEST(SniiMemoryReporterTest, OptionalReservationReleasesNothing) {
    MemoryReporter reporter(nullptr, 100);
    auto held = reporter.make_optional_reservation();
    reporter.add_optional_holder([&] { held.reset(); });
    ASSERT_TRUE(held.set_bytes(60).ok());

    auto other = reporter.make_optional_reservation();
    EXPECT_TRUE(other.set_bytes(41).is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(held.bytes(), 60);
    EXPECT_EQ(other.bytes(), 0);
    EXPECT_EQ(reporter.current_bytes(), 60);
}

TEST(SniiMemoryReporterTest, TryReservationLeavesOptionalMemoryAlone) {
    MemoryReporter reporter(nullptr, 100);
    auto held = reporter.make_optional_reservation();
    reporter.add_optional_holder([&] { held.reset(); });
    ASSERT_TRUE(held.set_bytes(60).ok());

    auto flexible = reporter.make_reservation();
    ASSERT_TRUE(flexible.try_set_bytes(40).ok());
    EXPECT_TRUE(flexible.try_set_bytes(41).is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(held.bytes(), 60);
    EXPECT_EQ(flexible.bytes(), 40);

    ASSERT_TRUE(flexible.set_bytes(41).ok());
    EXPECT_EQ(held.bytes(), 0);
}

TEST(SniiMemoryReporterTest, PostingLimitDoesNotCountOptionalMemory) {
    MemoryReporter reporter(nullptr, 100, MemoryReporter::CapPolicy::kHardLimit,
                            /*postings_cap_bytes=*/50);
    auto optional = reporter.make_optional_reservation();
    reporter.add_optional_holder([&] { optional.reset(); });
    ASSERT_TRUE(optional.set_bytes(80).ok());
    EXPECT_EQ(reporter.postings_available_bytes(), 50);

    // The posting limit refuses this one, and optional memory does not count against that limit.
    auto postings = reporter.make_postings_reservation();
    EXPECT_TRUE(postings.set_bytes(51).is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(optional.bytes(), 80);

    ASSERT_TRUE(postings.set_bytes(50).ok());
    EXPECT_EQ(optional.bytes(), 0);
    EXPECT_EQ(reporter.postings_current_bytes(), 50);
    EXPECT_EQ(reporter.current_bytes(), 50);
}

TEST(SniiMemoryReporterTest, ConcurrentReservationsCannotOversubscribeCap) {
    std::atomic<int64_t> mirrored_bytes {0};
    MemoryReporter reporter(
            [&mirrored_bytes](int64_t delta) {
                mirrored_bytes.fetch_add(delta, std::memory_order_relaxed);
            },
            100);
    std::array<bool, 2> succeeded {};
    std::array<bool, 2> rejected_by_limit {};
    std::atomic<uint32_t> ready {0};
    std::atomic<uint32_t> attempted {0};
    std::atomic<bool> start {false};
    std::array<std::thread, 2> threads;

    for (size_t i = 0; i < threads.size(); ++i) {
        threads[i] = std::thread([&, i] {
            auto reservation = reporter.make_reservation();
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            const auto status = reservation.set_bytes(60);
            succeeded[i] = status.ok();
            rejected_by_limit[i] = status.is<ErrorCode::MEM_LIMIT_EXCEEDED>();
            attempted.fetch_add(1, std::memory_order_release);
            while (attempted.load(std::memory_order_acquire) != threads.size()) {
                std::this_thread::yield();
            }
        });
    }

    while (ready.load(std::memory_order_acquire) != threads.size()) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);
    for (std::thread& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(std::count(succeeded.begin(), succeeded.end(), true), 1);
    EXPECT_EQ(std::count(rejected_by_limit.begin(), rejected_by_limit.end(), true), 1);
    EXPECT_EQ(reporter.current_bytes(), 0);
    EXPECT_EQ(mirrored_bytes.load(std::memory_order_relaxed), 0);
}

} // namespace
