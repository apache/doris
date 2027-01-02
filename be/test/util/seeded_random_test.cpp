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

#include "util/seeded_random.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <numeric>
#include <random>
#include <vector>

namespace doris::seeded_random_test {

constexpr int64_t kInt64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kInt64Max = std::numeric_limits<int64_t>::max();

static int64_t uniform_with_seed(uint64_t seed, int64_t min, int64_t max) {
    std::mt19937_64 generator(seed);
    return seeded_uniform_int(generator, min, max);
}

static std::vector<int> shuffle_with_seed(size_t size, uint64_t seed) {
    std::vector<int> values(size);
    std::iota(values.begin(), values.end(), 1);
    std::mt19937_64 generator(seed);
    seeded_shuffle(values.data(), values.size(), generator);
    return values;
}

// The expected values are what Doris returned before it had its own functions. A change here changes
// the results of array_shuffle(array, seed) and uniform(min, max, seed) for users.
TEST(SeededRandomTest, UniformIntKeepsResults) {
    const std::vector<int64_t> expected = {14, 91, 56, 79, 68};
    for (uint64_t seed = 1; seed <= expected.size(); ++seed) {
        EXPECT_EQ(uniform_with_seed(seed, 1, 100), expected[seed - 1]) << seed;
    }
    EXPECT_EQ(uniform_with_seed(static_cast<uint64_t>(-1), -5, 5), -5);
    EXPECT_EQ(uniform_with_seed(1, 7, 7), 7);
    EXPECT_EQ(uniform_with_seed(1, kInt64Min, kInt64Max), -6753783847308464280);
}

// The range has just over 2^63 numbers, so about half of the draws are rejected and drawn again.
TEST(SeededRandomTest, UniformIntKeepsResultsWithRejectedDraws) {
    std::mt19937_64 generator(7);
    for (int64_t expected :
         {-467613867542159182, -996924983462609284, -7920371851198206098, -915784214974160348}) {
        EXPECT_EQ(seeded_uniform_int(generator, kInt64Min, 1), expected);
    }
}

TEST(SeededRandomTest, ShuffleKeepsResults) {
    EXPECT_EQ(shuffle_with_seed(0, 1), std::vector<int> {});
    EXPECT_EQ(shuffle_with_seed(1, 1), std::vector<int> {1});
    EXPECT_EQ(shuffle_with_seed(2, 1), (std::vector<int> {2, 1}));
    EXPECT_EQ(shuffle_with_seed(2, 2), (std::vector<int> {1, 2}));
    EXPECT_EQ(shuffle_with_seed(5, 1), (std::vector<int> {4, 1, 5, 3, 2}));
    EXPECT_EQ(shuffle_with_seed(5, 2), (std::vector<int> {1, 2, 5, 4, 3}));
    EXPECT_EQ(shuffle_with_seed(8, 1), (std::vector<int> {7, 8, 5, 1, 2, 4, 3, 6}));
    EXPECT_EQ(shuffle_with_seed(8, 2), (std::vector<int> {1, 2, 4, 8, 3, 6, 7, 5}));
}

TEST(SeededRandomTest, ShuffleKeepsElements) {
    for (size_t size = 0; size < 70; ++size) {
        auto values = shuffle_with_seed(size, size);
        std::ranges::sort(values);
        std::vector<int> expected(size);
        std::iota(expected.begin(), expected.end(), 1);
        EXPECT_EQ(values, expected) << size;
    }
}

} // namespace doris::seeded_random_test
