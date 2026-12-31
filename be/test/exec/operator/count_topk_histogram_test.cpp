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

#include "exec/operator/count_topk_histogram.h"

#include <gtest/gtest.h>

#include <random>

namespace doris {

namespace {

using Histogram = CountTopKHistogram<std::allocator>;

void repeat_count_key(Histogram& hist, uint16_t bin, std::string_view key, size_t n) {
    for (size_t i = 0; i < n; ++i) {
        hist.add(bin, key);
    }
}

TEST(CountTopKHistogramTest, UntrackedWinnerSurvivesWitnessLimit) {
    Histogram hist;
    // Use the witness byte budget on the first key. The second key still
    // contributes its full bin count and must survive the cutoff of 2.
    repeat_count_key(hist, 1, "prefix", Histogram::PROMOTION_ROWS - 1);
    repeat_count_key(hist, 1, std::string(Histogram::MAX_KEY_BYTES, 'x'), 2);
    repeat_count_key(hist, 2, "winner", Histogram::PROMOTION_ROWS + 10);
    hist.add(3, "loser");
    CountTopKBounds<std::allocator> bounds;
    bounds.merge(std::move(hist));
    EXPECT_EQ(2, bounds.finish(1));
    EXPECT_TRUE(bounds.keep(2));
    EXPECT_FALSE(bounds.keep(3));
}

TEST(CountTopKHistogramTest, CollisionsCannotInflateBoundAndTiesSurvive) {
    Histogram hist;
    repeat_count_key(hist, 0, "collision", Histogram::PROMOTION_ROWS - 1);
    repeat_count_key(hist, 0, "winner", 60);
    repeat_count_key(hist, 0, "collision", 5000);
    repeat_count_key(hist, 65535, "tie", 60);
    repeat_count_key(hist, 1, "loser", 59);
    CountTopKBounds<std::allocator> bounds;
    bounds.merge(std::move(hist));
    EXPECT_EQ(60, bounds.finish(1));
    EXPECT_TRUE(bounds.keep(0));
    EXPECT_TRUE(bounds.keep(65535));
    EXPECT_FALSE(bounds.keep(1));
}

TEST(CountTopKHistogramTest, OneKeyOnTwoTasksCannotFillTwoRanks) {
    CountTopKBounds<std::allocator> bounds;
    for (int i = 0; i < 2; ++i) {
        Histogram hist;
        repeat_count_key(hist, 9, "", 5000);
        bounds.merge(std::move(hist));
    }
    bounds.merge(Histogram {});
    EXPECT_EQ(0, bounds.finish(2));
    EXPECT_TRUE(bounds.keep(42));
}

TEST(CountTopKHistogramTest, BinaryWitnessesAcrossTasksAndOffset) {
    CountTopKBounds<std::allocator> bounds;
    for (int i = 0; i < 2; ++i) {
        Histogram hist;
        const std::string key = i == 0 ? std::string("a\0b", 3) : std::string("a\0c", 3);
        repeat_count_key(hist, 7, key, Histogram::PROMOTION_ROWS + 20);
        repeat_count_key(hist, 8, "shared", Histogram::PROMOTION_ROWS + 15);
        bounds.merge(std::move(hist));
    }
    // LIMIT 1 OFFSET 2 needs three distinct witnesses, even when two share a bin.
    EXPECT_EQ(21, bounds.finish(3));
    EXPECT_TRUE(bounds.keep(7));
    EXPECT_TRUE(bounds.keep(8));
    EXPECT_FALSE(bounds.keep(0));
}

TEST(CountTopKHistogramTest, OversizedWitnessFallsBack) {
    Histogram hist;
    repeat_count_key(hist, 4, "prefix", Histogram::PROMOTION_ROWS - 1);
    hist.add(4, std::string(Histogram::MAX_KEY_BYTES + 1, 'x'));
    hist.add(4, "small");
    CountTopKBounds<std::allocator> bounds;
    bounds.merge(std::move(hist));
    EXPECT_EQ(0, bounds.finish(1));
    EXPECT_TRUE(bounds.keep(4));
}

TEST(CountTopKHistogramTest, RetainsEveryExactWinnerAcrossPartitions) {
    std::mt19937 rng(7);
    for (size_t k : {1, 2, 5, 12}) {
        std::vector<Histogram> tasks(3);
        std::vector<size_t> counts(64);
        for (size_t i = 0; i < counts.size(); ++i) {
            counts[i] = i < 10 ? 18000 + rng() % 24000 : 1 + rng() % 100;
            const auto key = std::to_string(i);
            for (size_t row = 0; row < counts[i]; ++row) {
                tasks[rng() % tasks.size()].add(i % 23, key);
            }
        }
        CountTopKBounds<std::allocator> bounds;
        for (auto& task : tasks) {
            bounds.merge(std::move(task));
        }
        auto sorted = counts;
        std::ranges::sort(sorted, std::greater<>());
        EXPECT_LE(bounds.finish(k), sorted[k - 1]);
        for (size_t i = 0; i < counts.size(); ++i) {
            if (counts[i] >= sorted[k - 1]) {
                EXPECT_TRUE(bounds.keep(i % 23)) << i;
            }
        }
        EXPECT_EQ(k > 10, bounds.keep(22));
    }
}

} // namespace
} // namespace doris
