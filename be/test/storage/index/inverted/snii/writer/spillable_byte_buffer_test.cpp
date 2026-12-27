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

#include "storage/index/inverted/snii/writer/spillable_byte_buffer.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

#include "common/status.h"
#include "storage/index/inverted/snii/common/slice.h"
#include "storage/index/inverted/snii/io/file_writer.h"
#include "storage/index/inverted/snii/writer/memory_reporter.h"

using doris::snii::writer::MemoryReporter;
using doris::snii::writer::SpillableByteBuffer;
using doris::snii::Slice;
using doris::Status;

namespace {

// In-RAM sink: collects everything appended so a test can compare stream_into's
// output against the exact bytes that were fed in.
class CollectWriter : public doris::snii::io::FileWriter {
public:
    Status append(Slice s) override {
        bytes_.insert(bytes_.end(), s.data(), s.data() + s.size());
        written_ += s.size();
        return Status::OK();
    }
    Status finalize() override { return Status::OK(); }
    uint64_t bytes_written() const override { return written_; }
    const std::vector<uint8_t>& bytes() const { return bytes_; }

private:
    std::vector<uint8_t> bytes_;
    uint64_t written_ = 0;
};

std::vector<uint8_t> Pattern(size_t n, uint8_t seed) {
    std::vector<uint8_t> v(n);
    for (size_t i = 0; i < n; ++i) {
        v[i] = static_cast<uint8_t>((i * 31 + seed) & 0xFF);
    }
    return v;
}

// Feeds `blocks` chunks of `block` bytes through a buffer with the given cap, then
// asserts: size() == total, spilled() matches expectation, and stream_into()
// reproduces the exact concatenation (RAM-resident or read back from the temp).
void RoundTrip(uint64_t cap, size_t block, int blocks, bool expect_spill) {
    SpillableByteBuffer buf(cap, "test");
    std::vector<uint8_t> expect;
    for (int b = 0; b < blocks; ++b) {
        const auto chunk = Pattern(block, static_cast<uint8_t>(b));
        ASSERT_TRUE(buf.append(Slice(chunk)).ok());
        expect.insert(expect.end(), chunk.begin(), chunk.end());
    }
    EXPECT_EQ(buf.size(), expect.size());
    EXPECT_EQ(buf.spilled(), expect_spill);
    ASSERT_TRUE(buf.seal().ok());
    CollectWriter out;
    ASSERT_TRUE(buf.stream_into(&out).ok());
    EXPECT_EQ(out.bytes(), expect);
}

// append_move adopts the caller's vector; verify identical bytes for RAM + spill.
void RoundTripMove(uint64_t cap, size_t block, int blocks, bool expect_spill) {
    SpillableByteBuffer buf(cap, "test");
    std::vector<uint8_t> expect;
    for (int b = 0; b < blocks; ++b) {
        auto chunk = Pattern(block, static_cast<uint8_t>(b + 7));
        expect.insert(expect.end(), chunk.begin(), chunk.end());
        ASSERT_TRUE(buf.append_move(std::move(chunk)).ok());
    }
    EXPECT_EQ(buf.size(), expect.size());
    EXPECT_EQ(buf.spilled(), expect_spill);
    ASSERT_TRUE(buf.seal().ok());
    CollectWriter out;
    ASSERT_TRUE(buf.stream_into(&out).ok());
    EXPECT_EQ(out.bytes(), expect);
}

} // namespace

TEST(SniiSpillableByteBuffer, StaysInRamUnderCap) {
    RoundTrip(/*cap=*/1U << 20, /*block=*/4096, /*blocks=*/4, /*expect_spill=*/false);
}

TEST(SniiSpillableByteBuffer, SpillsOverCapAndRoundTripsByteForByte) {
    // 8 x 4 KiB = 32 KiB through an 8 KiB cap -> spills after the 2nd block.
    RoundTrip(/*cap=*/8192, /*block=*/4096, /*blocks=*/8, /*expect_spill=*/true);
}

TEST(SniiSpillableByteBuffer, MaxCapNeverSpills) {
    RoundTrip(/*cap=*/UINT64_MAX, /*block=*/65536, /*blocks=*/8, /*expect_spill=*/false);
}

TEST(SniiSpillableByteBuffer, MoveAppendStaysInRam) {
    RoundTripMove(/*cap=*/1U << 20, /*block=*/4096, /*blocks=*/4, /*expect_spill=*/false);
}

TEST(SniiSpillableByteBuffer, MoveAppendSpillsAndRoundTrips) {
    RoundTripMove(/*cap=*/8192, /*block=*/4096, /*blocks=*/8, /*expect_spill=*/true);
}

// Writes and reads back a buffer while optional memory fills all but `left` bytes of the limit.
void RoundTripBesideOptionalMemory(uint64_t left, bool expect_optional_kept) {
    SCOPED_TRACE(left);
    constexpr uint64_t kCap = 1U << 20;
    constexpr uint64_t kOptional = 512U << 10;
    MemoryReporter reporter(nullptr, kCap);
    auto optional = reporter.make_optional_reservation();
    reporter.add_optional_holder([&] { optional.reset(); });
    ASSERT_TRUE(optional.set_bytes(kOptional).ok());
    auto taken = reporter.make_reservation();
    ASSERT_TRUE(taken.set_bytes(kCap - kOptional - left).ok());

    SpillableByteBuffer buf(/*cap_bytes=*/UINT64_MAX, "optional", &reporter);
    // The read window halves from here to 4 KiB exactly.
    const auto bytes = Pattern(256U << 10, 5);
    ASSERT_TRUE(buf.append(Slice(bytes)).ok());
    EXPECT_TRUE(buf.spilled());
    EXPECT_EQ(optional.bytes(), kOptional);

    ASSERT_TRUE(buf.seal().ok());
    CollectWriter out;
    ASSERT_TRUE(buf.stream_into(&out).ok());
    EXPECT_EQ(out.bytes(), bytes);
    EXPECT_EQ(optional.bytes(), expect_optional_kept ? kOptional : 0);
}

// Optional memory stays while the buffer can go to disk or read itself back in smaller pieces. Only
// when not even a piece of 4 KiB fits does the buffer take it.
TEST(SniiSpillableByteBuffer, TakesOptionalMemoryOnlyAsTheLastResort) {
    RoundTripBesideOptionalMemory(64U << 10, /*expect_optional_kept=*/true);
    RoundTripBesideOptionalMemory(4096, /*expect_optional_kept=*/true);
    RoundTripBesideOptionalMemory(4095, /*expect_optional_kept=*/false);
    RoundTripBesideOptionalMemory(100, /*expect_optional_kept=*/false);
}

TEST(SniiSpillableByteBuffer, EmptyBufferStreamsNothing) {
    SpillableByteBuffer buf(1U << 20, "test");
    EXPECT_EQ(buf.size(), 0U);
    EXPECT_FALSE(buf.spilled());
    ASSERT_TRUE(buf.seal().ok());
    CollectWriter out;
    ASSERT_TRUE(buf.stream_into(&out).ok());
    EXPECT_TRUE(out.bytes().empty());
}
