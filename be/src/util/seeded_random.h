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

#pragma once

#include <glog/logging.h>

#include <cstddef>
#include <cstdint>
#include <random>
#include <utility>

namespace doris {

// Random draws for SQL functions that take a seed. The C++ standard fixes the numbers that
// std::mt19937_64 produces, but not how std::uniform_int_distribution and std::shuffle use them:
// libstdc++ and libc++ return different results for the same seed. A seeded function must return
// the same result on every BE and after an upgrade, so it uses the functions below, which return
// what Doris has always returned.

// Returns a uniform number in [0, bound), or any 64-bit number if bound is 0. This is the
// multiply-shift method of Lemire, "Fast Random Integer Generation in an Interval", 2019.
inline uint64_t seeded_uniform_below(std::mt19937_64& generator, uint64_t bound) {
    if (bound == 0) {
        return generator();
    }
    auto product = static_cast<unsigned __int128>(generator()) * bound;
    if (static_cast<uint64_t>(product) < bound) {
        const uint64_t threshold = (0 - bound) % bound;
        while (static_cast<uint64_t>(product) < threshold) {
            product = static_cast<unsigned __int128>(generator()) * bound;
        }
    }
    return static_cast<uint64_t>(product >> 64);
}

// Returns a uniform number in [min, max].
inline int64_t seeded_uniform_int(std::mt19937_64& generator, int64_t min, int64_t max) {
    const uint64_t range = static_cast<uint64_t>(max) - static_cast<uint64_t>(min);
    return static_cast<int64_t>(static_cast<uint64_t>(min) +
                                seeded_uniform_below(generator, range + 1));
}

// Shuffles data[0, size). One random number gives the positions of two elements, so size * size must
// fit in 64 bits.
template <typename T>
void seeded_shuffle(T* data, size_t size, std::mt19937_64& generator) {
    DCHECK_LT(size, uint64_t {1} << 32);
    size_t i = 1;
    if (size > 0 && size % 2 == 0) {
        std::swap(data[1], data[seeded_uniform_below(generator, 2)]);
        i = 2;
    }
    for (; i < size; i += 2) {
        const uint64_t positions = seeded_uniform_below(generator, (i + 1) * (i + 2));
        std::swap(data[i], data[positions / (i + 2)]);
        std::swap(data[i + 1], data[positions % (i + 2)]);
    }
}

} // namespace doris
