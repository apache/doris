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

#include "common/compare.h"

#include <gtest/gtest.h>

#include <bit>
#include <cstdint>
#include <limits>
#include <type_traits>

namespace doris {

template <typename T>
static void check_normalize_float_bits() {
    using Limits = std::numeric_limits<T>;
    using Bits = std::conditional_t<std::is_same_v<T, float>, uint32_t, uint64_t>;
    auto expect = [](T value, T expected) {
        NormalizeFloat(value);
        EXPECT_EQ(std::bit_cast<Bits>(value), std::bit_cast<Bits>(expected));
    };
    for (T value : {T {-1}, T {1}, Limits::denorm_min(), -Limits::denorm_min(), Limits::max(),
                    Limits::infinity(), -Limits::infinity()}) {
        expect(value, value);
    }
    expect(T {0}, T {0});
    expect(-T {0}, T {0});
    expect(-Limits::quiet_NaN(), Limits::quiet_NaN());
    expect(Limits::signaling_NaN(), Limits::quiet_NaN());
}

TEST(CompareTest, NormalizeFloatPreservesBitsOutsideZeroAndNaN) {
    check_normalize_float_bits<float>();
    check_normalize_float_bits<double>();
}

} // namespace doris
