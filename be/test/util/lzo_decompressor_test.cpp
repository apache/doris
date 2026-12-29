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

#include <string>

#include "util/decompressor.h"

namespace doris {

TEST(LzopDecompressorTest, requires_exact_output_size) {
    // A valid LZO literal run followed by the end marker.
    const uint8_t input[] = {0x1d, 'a', 'b', 'c', 'd', 'e',  'f', 'g',
                             'h',  'i', 'j', 'k', 'l', 0x11, 0,   0};
    uint8_t output[16] {};
    ASSERT_TRUE(LzopDecompressor::decompress_block(input, sizeof(input), output, 12).ok());
    EXPECT_EQ("abcdefghijkl", std::string(reinterpret_cast<char*>(output), 12));
    const auto status =
            LzopDecompressor::decompress_block(input, sizeof(input), output, sizeof(output));
    EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>());
}

TEST(LzopDecompressorTest, stored_block_supports_output_retry) {
    LzopDecompressor decoder;
    decoder._is_header_loaded = true;
    uint8_t input[] = {0, 0, 0, 3, 0, 0, 0, 3, 'a', 'b', 'c'};
    uint8_t output[3] {};
    size_t read = 0, written = 0, more_input = 0, more_output = 0;
    bool end = false;
    ASSERT_TRUE(decoder.decompress(input, sizeof(input), &read, output, 2, &written, &end,
                                   &more_input, &more_output)
                        .ok());
    EXPECT_EQ(1, more_output);
    EXPECT_EQ(0, read);
    EXPECT_EQ(0, written);
    more_output = 0;
    ASSERT_TRUE(decoder.decompress(input, sizeof(input), &read, output, sizeof(output), &written,
                                   &end, &more_input, &more_output)
                        .ok());
    EXPECT_TRUE(end);
    EXPECT_EQ(sizeof(input), read);
    EXPECT_EQ(3, written);
    EXPECT_EQ("abc", std::string(reinterpret_cast<char*>(output), written));
}

} // namespace doris
