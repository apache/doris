// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "exec/runtime_filter/runtime_int32_set.h"

#include <gtest/gtest.h>

#include <array>
#include <barrier>
#include <cstdint>
#include <cstring>
#include <limits>
#include <thread>
#include <utility>

#include "core/column/column_nullable.h"

namespace doris {
namespace {

template <size_t Rows>
std::array<uint8_t, Rows> probe(const HybridSetBase& set, const std::array<int32_t, Rows>& values,
                                std::array<uint8_t, Rows> matches) {
    std::array<uint8_t, Rows * sizeof(int32_t) + 1> unaligned {};
    std::memcpy(unaligned.data() + 1, values.data(), Rows * sizeof(int32_t));
    set.find_batch_raw_fixed(unaligned.data() + 1, Rows, sizeof(int32_t), matches.data());
    return matches;
}

TEST(RuntimeInt32SetTest, ExactSignedMembershipAndExistingMask) {
    RuntimeInt32Set set(true);
    for (int32_t i = -128; i < 128; i += 2) {
        set.insert(&i);
    }
    set.insert(static_cast<const void*>(nullptr));
    const std::array<int32_t, 9> values {
            std::numeric_limits<int32_t>::min(), -129, -128, -127, -2, 0, 126, 128,
            std::numeric_limits<int32_t>::max()};
    const std::array<uint8_t, 9> input {1, 1, 1, 1, 1, 0, 0xFF, 1, 1};
    const std::array<uint8_t, 9> expected {0, 0, 1, 0, 1, 0, 1, 0, 0};
    EXPECT_EQ(probe(set, values, input), expected);
    EXPECT_TRUE(set.contain_null());
}

TEST(RuntimeInt32SetTest, WideAndSmallSetsUseExactFallback) {
    RuntimeInt32Set set(false);
    const std::array<int32_t, 4> values {std::numeric_limits<int32_t>::min(), -1, 10000000, 17};
    const std::array<uint8_t, 4> input {1, 1, 1, 0};
    set.insert(&values[0]);
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 0, 0, 0}));
    for (int32_t i = 0; i < 65; ++i) {
        set.insert(&i);
    }
    set.insert(&values[2]);
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 0, 1, 0}));
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 0, 1, 0}));
}

TEST(RuntimeInt32SetTest, ProbeAfterInsertMergeAndClear) {
    RuntimeInt32Set set(true);
    for (int32_t i = 0; i < 64; ++i) {
        set.insert(&i);
    }
    const std::array<int32_t, 4> values {0, 64, 65, 66};
    const std::array<uint8_t, 4> input {1, 1, 1, 1};
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 0, 0, 0}));

    int32_t next = 64;
    HybridSetBase& base = set;
    base.insert(&next, sizeof(next));
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 1, 0, 0}));

    auto data = ColumnInt32::create();
    data->get_data().push_back(65);
    data->get_data().push_back(66);
    auto null_map = ColumnUInt8::create();
    null_map->get_data().push_back(0);
    null_map->get_data().push_back(1);
    set.insert_fixed_len(ColumnNullable::create(std::move(data), std::move(null_map)), 0);
    EXPECT_TRUE(set.contain_null());
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {1, 1, 1, 0}));

    HybridSet<TYPE_INT> other(false);
    other.insert(&values[3]);
    base.insert(&other);
    EXPECT_EQ(probe(set, values, input), input);

    set.clear();
    for (int32_t i = 100; i < 164; ++i) {
        set.insert(&i);
    }
    EXPECT_EQ(probe(set, values, input), (std::array<uint8_t, 4> {}));
}

TEST(RuntimeInt32SetTest, ConcurrentFirstProbe) {
    RuntimeInt32Set set(false);
    for (int32_t i = -64; i < 64; ++i) {
        set.insert(&i);
    }
    const std::array<int32_t, 5> values {-65, -64, 0, 63, 64};
    const std::array<uint8_t, 5> input {1, 1, 0, 1, 1};
    const std::array<uint8_t, 5> expected {0, 1, 0, 1, 0};
    std::array<std::jthread, 4> workers;
    std::array<std::array<uint8_t, 5>, 4> results {};
    std::barrier start(workers.size());
    for (size_t i = 0; i < workers.size(); ++i) {
        workers[i] = std::jthread([&, i] {
            start.arrive_and_wait();
            results[i] = probe(set, values, input);
        });
    }
    for (auto& worker : workers) {
        worker.join();
    }
    for (const auto& result : results) {
        EXPECT_EQ(result, expected);
    }
}

} // namespace
} // namespace doris
