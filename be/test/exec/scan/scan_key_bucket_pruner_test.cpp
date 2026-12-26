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

#include "exec/scan/scan_key_bucket_pruner.h"

#include <gtest/gtest.h>

#include "core/column/column_string.h"
#include "storage/key_range.h"

namespace doris {
namespace {

RawKeyRange varchar_point(const std::string& value) {
    OlapTuple tuple;
    tuple.add_field(Field::create_field<TYPE_VARCHAR>(value));
    return RawKeyRange {
            .lower = tuple,
            .upper = tuple,
            .include_lower = true,
            .include_upper = true,
    };
}

} // namespace

TEST(ScanKeyBucketPrunerTest, MatchesDistributionHashAndPreservesRangeIdentity) {
    const std::vector<std::string> values {"", "a", "address000001", std::string("a\0b", 3),
                                           "中文"};
    // Python zlib.crc32(bytes) % 128, independent of the routing implementation.
    const std::vector<uint32_t> expected_buckets {0, 67, 76, 113, 55};
    auto column = ColumnString::create();
    std::vector<RawKeyRange> ranges;
    ranges.reserve(values.size());
    for (const auto& value : values) {
        ranges.push_back(varchar_point(value));
        column->insert_data(value.data(), value.size());
    }
    std::vector<uint32_t> hashes(values.size(), 0);
    column->update_crcs_with_value(hashes.data(), TYPE_VARCHAR,
                                   static_cast<uint32_t>(values.size()), 0, nullptr);
    ScanKeyBucketPruner pruner;
    ASSERT_TRUE(pruner.init(ranges, 128));
    size_t routed_count = 0;
    for (int bucket = 0; bucket < 128; ++bucket) {
        routed_count += pruner.ranges_for_bucket(bucket).size();
    }
    EXPECT_EQ(routed_count, ranges.size());
    for (size_t i = 0; i < ranges.size(); ++i) {
        EXPECT_EQ(hashes[i] % 128, expected_buckets[i]);
        const auto& routed = pruner.ranges_for_bucket(expected_buckets[i]);
        ASSERT_EQ(routed.size(), 1);
        EXPECT_EQ(routed.front(), &ranges[i]);
    }
    EXPECT_TRUE(pruner.ranges_for_bucket(1).empty());
}

TEST(ScanKeyBucketPrunerTest, KeepsDuplicatesAndBucketLocalOrder) {
    std::vector<RawKeyRange> ranges;
    ranges.push_back(varchar_point("a"));
    ranges.push_back(varchar_point("a"));
    ScanKeyBucketPruner pruner;
    ASSERT_TRUE(pruner.init(ranges, 128));
    EXPECT_EQ(pruner.ranges_for_bucket(67),
              (std::vector<const RawKeyRange*> {&ranges[0], &ranges[1]}));
}

TEST(ScanKeyBucketPrunerTest, RejectsIntervalsAndUnsupportedKeys) {
    ScanKeyBucketPruner pruner;
    std::vector<RawKeyRange> ranges;
    EXPECT_FALSE(pruner.init(ranges, 128));
    ranges.push_back(varchar_point("a"));
    auto check_fallback = [&](RawKeyRange range) {
        ASSERT_TRUE(pruner.init(ranges, 128));
        ranges.push_back(std::move(range));
        EXPECT_FALSE(pruner.init(ranges, 128));
        ranges.pop_back();
    };
    check_fallback(RawKeyRange {});
    auto range = varchar_point("b");
    range.upper->get_field(0) = Field::create_field<TYPE_VARCHAR>("z");
    check_fallback(std::move(range));
    range = varchar_point("b");
    range.include_lower = false;
    check_fallback(std::move(range));
    range = varchar_point("b");
    range.include_upper = false;
    check_fallback(std::move(range));
    range = varchar_point("b");
    range.upper.reset();
    check_fallback(std::move(range));
    range = varchar_point("b");
    range.lower->add_null();
    range.upper->add_null();
    check_fallback(std::move(range));
    range = varchar_point("b");
    range.lower->get_field(0) = Field(TYPE_NULL);
    range.upper->get_field(0) = Field(TYPE_NULL);
    check_fallback(std::move(range));
    range = varchar_point("b");
    range.lower->get_field(0) = Field::create_field<TYPE_INT>(1);
    range.upper->get_field(0) = Field::create_field<TYPE_INT>(1);
    check_fallback(std::move(range));
}

} // namespace doris
