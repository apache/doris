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

#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string_view>

namespace doris::geohash {

inline constexpr std::string_view ALPHABET = "0123456789bcdefghjkmnpqrstuvwxyz";
inline constexpr int MAX_PRECISION = 12;
using Buffer = std::array<char, MAX_PRECISION>;

struct BottomLeft {
    double longitude;
    double latitude;
};

namespace detail {

// Twelve Base32 characters use 30 bits per axis.
inline constexpr int AXIS_BITS = MAX_PRECISION * 5 / 2;
inline constexpr int32_t BIAS = 1 << (AXIS_BITS - 1);
inline constexpr double LON_STEP = 180.0 / BIAS;
inline constexpr double LAT_STEP = 90.0 / BIAS;

// Map both cases to the same digit. Invalid bytes stay negative.
inline constexpr auto DECODE_TABLE = [] {
    std::array<int8_t, 256> table {};
    for (auto& value : table) {
        value = -1;
    }
    for (size_t i = 0; i < ALPHABET.size(); ++i) {
        const auto c = static_cast<unsigned char>(ALPHABET[i]);
        table[c] = static_cast<int8_t>(i);
        if (c >= 'a' && c <= 'z') {
            table[c - 'a' + 'A'] = table[c];
        }
    }
    return table;
}();

inline constexpr auto BASE32_PAIRS = [] {
    std::array<std::array<char, 2>, 1024> pairs {};
    for (size_t i = 0; i < pairs.size(); ++i) {
        pairs[i] = {ALPHABET[i >> 5], ALPHABET[i & 31]};
    }
    return pairs;
}();

inline uint32_t quantize(double coord, double step) {
    // Bias after flooring to preserve the side of a cell boundary near zero.
    const auto index = static_cast<int32_t>(std::floor(coord / step));
    return index == BIAS ? 2 * BIAS - 1 : index + BIAS;
}

// Spread the low 30 bits into the even bit positions.
inline uint64_t spread(uint64_t x) {
    x = (x | (x << 16)) & 0x0000ffff0000ffffULL;
    x = (x | (x << 8)) & 0x00ff00ff00ff00ffULL;
    x = (x | (x << 4)) & 0x0f0f0f0f0f0f0f0fULL;
    x = (x | (x << 2)) & 0x3333333333333333ULL;
    return (x | (x << 1)) & 0x5555555555555555ULL;
}

inline int32_t compact(uint64_t x) {
    x &= 0x5555555555555555ULL;
    x = (x | (x >> 1)) & 0x3333333333333333ULL;
    x = (x | (x >> 2)) & 0x0f0f0f0f0f0f0f0fULL;
    x = (x | (x >> 4)) & 0x00ff00ff00ff00ffULL;
    x = (x | (x >> 8)) & 0x0000ffff0000ffffULL;
    return static_cast<int32_t>((x | (x >> 16)) & 0xffffffffULL);
}

} // namespace detail

inline bool encode(double longitude, double latitude, int precision, Buffer& output) {
    if (!(std::abs(longitude) <= 180 && std::abs(latitude) <= 90) || precision < 1 ||
        precision > MAX_PRECISION) {
        return false;
    }
    const auto x = detail::quantize(longitude, detail::LON_STEP);
    const auto y = detail::quantize(latitude, detail::LAT_STEP);
    // Longitude comes first. Align the Morton code to the high end of the word.
    uint64_t code = ((detail::spread(x) << 1) | detail::spread(y)) << (64 - MAX_PRECISION * 5);
    int i = 0;
    for (; i + 1 < precision; i += 2) {
        std::memcpy(output.data() + i, detail::BASE32_PAIRS[code >> 54].data(), 2);
        code <<= 10;
    }
    if (i < precision) {
        output[i] = ALPHABET[code >> 59];
    }
    return true;
}

inline std::optional<BottomLeft> decode(std::string_view hash) {
    if (hash.empty() || hash.size() > MAX_PRECISION) {
        return std::nullopt;
    }
    uint64_t code = 0;
    for (char c : hash) {
        const auto value = detail::DECODE_TABLE[static_cast<unsigned char>(c)];
        if (value < 0) {
            return std::nullopt;
        }
        code = (code << 5) | static_cast<uint64_t>(value);
    }
    // Zero-fill missing bits to recover the bottom-left corner.
    code <<= (MAX_PRECISION - hash.size()) * 5;
    return BottomLeft {(detail::compact(code >> 1) - detail::BIAS) * detail::LON_STEP,
                       (detail::compact(code) - detail::BIAS) * detail::LAT_STEP};
}

} // namespace doris::geohash
