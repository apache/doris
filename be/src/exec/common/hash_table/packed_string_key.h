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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace doris::packed_string_key {

template <typename Key>
inline constexpr auto MASKS = [] {
    std::array<Key, sizeof(Key) + 1> masks {};
    std::array<uint8_t, sizeof(Key)> bytes {};
    for (size_t i = 0; i < sizeof(Key); ++i) {
        bytes[i] = 0xff;
        masks[i + 1] = std::bit_cast<Key>(bytes);
    }
    return masks;
}();

// Callers guarantee length <= sizeof(Key) and a padded string column for full-width loads.
// Keep the original length separately when trailing zero bytes are significant.
template <typename Key>
inline Key pack(const uint8_t* chars, size_t begin, size_t length) {
    if (length == 0) {
        return Key {};
    }
    Key key;
    std::memcpy(&key, chars + begin, sizeof(Key));
    return key & MASKS<Key>[length];
}

} // namespace doris::packed_string_key
