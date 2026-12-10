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

#include "storage/segment/rle_page.h"

namespace doris::segment_v2 {

TEST(RleBooleanPageTest, DiscardsFailedSeekOnTruncatedLiteral) {
    const uint8_t bytes[] = {16, 0, 0, 0, 5, 0x55};
    const Slice page(bytes, sizeof(bytes));
    RlePageDecoder<FieldType::OLAP_FIELD_TYPE_BOOL> decoder(page, PageDecoderOptions {});
    ASSERT_TRUE(decoder.init().ok());
    ASSERT_TRUE(decoder.seek_to_position_in_page(5).ok());
    EXPECT_FALSE(decoder.seek_to_position_in_page(9).ok());
    EXPECT_EQ(5, decoder.current_index());
    ASSERT_TRUE(decoder.seek_to_position_in_page(3).ok());
    EXPECT_EQ(3, decoder.current_index());
}

} // namespace doris::segment_v2
