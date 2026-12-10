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

#include <memory>
#include <vector>

#include "storage/segment/rle_page.h"

namespace doris::segment_v2 {

TEST(RleBooleanPageTest, LimitsValuesEvenWhenEncodedDataIsSmall) {
    using Builder = RlePageBuilder<FieldType::OLAP_FIELD_TYPE_BOOL>;
    PageBuilderOptions options;
    PageBuilder* page_builder = nullptr;
    ASSERT_TRUE(Builder::create(&page_builder, options).ok());
    std::unique_ptr<PageBuilder> builder(page_builder);

    const std::vector<uint8_t> values(options.data_page_size + 3, 1);
    size_t count = options.data_page_size - 1;
    ASSERT_TRUE(builder->add(values.data(), &count).ok());
    ASSERT_EQ(options.data_page_size - 1, count);
    EXPECT_FALSE(builder->is_page_full());

    count = 4;
    ASSERT_TRUE(builder->add(values.data() + options.data_page_size - 1, &count).ok());
    EXPECT_EQ(1, count);
    EXPECT_EQ(options.data_page_size, builder->count());
    EXPECT_TRUE(builder->is_page_full());

    OwnedSlice page;
    ASSERT_TRUE(builder->finish(&page).ok());
    EXPECT_EQ(options.data_page_size,
              decode_fixed32_le(reinterpret_cast<const uint8_t*>(page.slice().data)));
    ASSERT_TRUE(builder->reset().ok());
    count = 3;
    ASSERT_TRUE(builder->add(values.data() + options.data_page_size, &count).ok());
    EXPECT_EQ(3, builder->count());
    EXPECT_FALSE(builder->is_page_full());
}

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
