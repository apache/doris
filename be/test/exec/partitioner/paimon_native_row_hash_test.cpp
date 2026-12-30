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

#include <limits>
#include <string>

#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_varbinary.h"
#include "exec/partitioner/external/paimon_fixed_bucket_partition_function.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"

namespace doris {
namespace {

void check_routing(Block& input, std::vector<int32_t> partition_keys,
                   std::vector<int32_t> bucket_keys, int32_t buckets,
                   const std::vector<uint32_t>& expected) {
    // Use enough logical writers to observe the full absolute partition hash.
    constexpr uint32_t WRITERS = std::numeric_limits<int32_t>::max();
    PaimonFixedBucketPartitionFunction function(WRITERS, buckets, std::move(partition_keys),
                                                std::move(bucket_keys));
    auto status = function._init_router(MockSlotRef::create_mock_contexts(input.get_data_types()));
    ASSERT_TRUE(status.ok()) << status;
    RuntimeState state;
    std::vector<uint32_t> channels;
    status = function.get_partitions(&state, &input, WRITERS, channels);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(expected, channels);
}

TEST(PaimonNativeRowHashTest, MatchesPaimonBinaryRowGoldenValues) {
    auto strings = ColumnString::create();
    strings->insert_data("abc", 3);
    strings->insert_data("abcdefgh", 8);
    strings->insert_default();
    auto nulls = ColumnUInt8::create();
    for (uint8_t value : {0, 0, 1}) {
        nulls->insert_value(value);
    }
    auto number = ColumnInt32::create();
    number->insert_value(1);
    Block input;
    input.insert({ColumnNullable::create(std::move(strings), std::move(nulls)),
                  make_nullable(std::make_shared<DataTypeString>()), "s"});
    input.insert(
            {ColumnConst::create(std::move(number), 3), std::make_shared<DataTypeInt32>(), "i"});

    // Java PaimonNativeRoutingGoldenTest covers these exact BinaryRow hashes.
    check_routing(input, {}, {1}, 4, {1670924195 + 2, 1670924195 + 2, 1670924195 + 2});
    check_routing(input, {0}, {1}, 4, {101922419 + 2, 843760178 + 2, 1748325344 + 2});
    check_routing(input, {1}, {0}, 4, {1465514398 + 3, 1465514398 + 2, 1465514398});
    check_routing(input, {0}, {0}, 1, {101922419, 843760178, 1748325344});

    // The two key lists share a field and differ from the input order.
    check_routing(input, {1, 0}, {1}, 4, {261371745 + 2, 577775525 + 2, 74682006 + 2});
    check_routing(input, {0}, {1, 0}, 4, {101922419 + 1, 843760178 + 1, 1748325344 + 2});
}

TEST(PaimonNativeRowHashTest, BinaryKeysKeepEmbeddedBytes) {
    auto bytes = ColumnVarbinary::create();
    bytes->insert_data("abc", 3);
    bytes->insert_data("abcdefgh", 8);
    bytes->insert_data("a\0\xff", 3);
    Block input;
    input.insert({std::move(bytes), std::make_shared<DataTypeVarbinary>(), "b"});
    check_routing(input, {0}, {0}, 4, {101922419 + 3, 843760178 + 2, 1527350327 + 3});
}

TEST(PaimonNativeRowHashTest, SplitsExpandedConstantBeforeArrowConversion) {
    // The full projection would expand to more than 2 GiB. Stop after the
    // first batch so this test only needs a few MiB of physical key data.
    class StopAfterBatch : public RuntimeState {
    public:
        bool is_cancelled() const override { return query_mem_tracker()->peak_consumption() > 0; }
        Status cancel_reason() const override { return Status::Cancelled("first batch routed"); }
    } state;
    constexpr size_t MIB = 1024 * 1024;
    constexpr size_t ROWS = 1025;
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER, "PaimonRouting",
                                                    32 * MIB);
    state.set_query_mem_tracker(tracker);
    auto value = ColumnString::create();
    value->insert_value(std::string(2 * MIB, 'x'));
    Block input;
    input.insert(
            {ColumnConst::create(std::move(value), ROWS), std::make_shared<DataTypeString>(), "s"});
    PaimonFixedBucketPartitionFunction function(1, 4, {0}, {0});
    auto status = function._init_router(MockSlotRef::create_mock_contexts(input.get_data_types()));
    ASSERT_TRUE(status.ok()) << status;
    std::vector<uint32_t> channels(ROWS, 1);
    status = function.get_partitions(&state, &input, 1, channels);
    ASSERT_TRUE(status.is<ErrorCode::CANCELLED>()) << status;
    // The shared key occurs in both BinaryRows. Two rows would exceed 8 MiB.
    ASSERT_EQ(ROWS, channels.size());
    EXPECT_EQ(0, channels[0]);
    EXPECT_EQ(1, channels[1]);
    EXPECT_GT(tracker->peak_consumption(), 4 * MIB);
    EXPECT_EQ(0, tracker->consumption());
}

Status route_wide_binary_key(const std::shared_ptr<MemTrackerLimiter>& tracker,
                             std::vector<uint32_t>& channels) {
    auto bytes = ColumnVarbinary::create();
    bytes->insert_data("abc", 3);
    std::string wide(9 * 1024 * 1024, 'x');
    bytes->insert_data(wide.data(), wide.size());
    bytes->insert_data("abcdefgh", 8);
    Block input;
    input.insert({std::move(bytes), std::make_shared<DataTypeVarbinary>(), "b"});
    constexpr uint32_t WRITERS = std::numeric_limits<int32_t>::max();
    PaimonFixedBucketPartitionFunction function(WRITERS, 4, {}, {0});
    RETURN_IF_ERROR(
            function._init_router(MockSlotRef::create_mock_contexts(input.get_data_types())));
    RuntimeState state;
    state.set_query_mem_tracker(tracker);
    return function.get_partitions(&state, &input, WRITERS, channels);
}

TEST(PaimonNativeRowHashTest, RejectsWideKeyAfterReleasingFirstBatch) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER, "PaimonRouting",
                                                    1024 * 1024);
    std::vector<uint32_t> channels;
    auto status = route_wide_binary_key(tracker, channels);
    ASSERT_TRUE(status.is<ErrorCode::QUERY_MEMORY_EXCEEDED>()) << status;
    ASSERT_FALSE(channels.empty());
    EXPECT_EQ(1670924195 + 3, channels[0]);
    EXPECT_GT(tracker->peak_consumption(), 0);
    EXPECT_EQ(0, tracker->consumption());
}

TEST(PaimonNativeRowHashTest, RoutesOversizedBinaryKeyAloneAndReleasesCredit) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER, "PaimonRouting",
                                                    32 * 1024 * 1024);
    std::vector<uint32_t> channels;
    auto status = route_wide_binary_key(tracker, channels);
    ASSERT_TRUE(status.ok()) << status;
    // The previous BinaryRow encoder hashes the 9 MiB key to 1903045273 (bucket 1).
    EXPECT_EQ((std::vector<uint32_t> {1670924195 + 3, 1670924195 + 1, 1670924195 + 2}), channels);
    EXPECT_GT(tracker->peak_consumption(), 9 * 1024 * 1024);
    EXPECT_EQ(0, tracker->consumption());
}

TEST(PaimonNativeRowHashTest, MatchesChannelComputer) {
    auto channel = [](int32_t hash, int32_t bucket, uint32_t writers) {
        return PaimonFixedBucketPartitionFunction(writers, 4, {}, {0})._channel(hash, bucket);
    };
    EXPECT_EQ(channel(-1670924195, 2, 1), 0);
    EXPECT_EQ(channel(-1670924195, 2, 2), 1);
    EXPECT_EQ(channel(-1670924195, 2, 3), 1);
    EXPECT_EQ(channel(-1670924195, 2, 8), 5);

    EXPECT_EQ(channel(1465514398, 1, 1), 0);
    EXPECT_EQ(channel(1465514398, 1, 2), 1);
    EXPECT_EQ(channel(1465514398, 1, 3), 2);
    EXPECT_EQ(channel(1465514398, 1, 4), 3);
    EXPECT_EQ(channel(1465514398, 1, 8), 7);

    EXPECT_EQ(channel(-101922419, 3, 1), 0);
    EXPECT_EQ(channel(-101922419, 3, 2), 0);
    EXPECT_EQ(channel(-101922419, 3, 3), 2);
    EXPECT_EQ(channel(-101922419, 3, 4), 2);
    EXPECT_EQ(channel(-101922419, 3, 8), 6);

    ASSERT_EQ(channel(std::numeric_limits<int32_t>::min(), 1, 8), 0);
}

TEST(PaimonNativeRowHashTest, RejectsInvalidRoutingMetadata) {
    auto keys = MockSlotRef::create_mock_contexts(std::make_shared<DataTypeInt32>());
    EXPECT_FALSE(PaimonFixedBucketPartitionFunction(0, 4, {}, {0})._init_router(keys).ok());
    EXPECT_FALSE(PaimonFixedBucketPartitionFunction(8, 0, {}, {0})._init_router(keys).ok());
    EXPECT_FALSE(PaimonFixedBucketPartitionFunction(8, 4, {}, {})._init_router(keys).ok());
    EXPECT_FALSE(PaimonFixedBucketPartitionFunction(8, 4, {-1}, {0})._init_router(keys).ok());
    EXPECT_FALSE(PaimonFixedBucketPartitionFunction(8, 4, {}, {1})._init_router(keys).ok());
}

} // namespace
} // namespace doris
