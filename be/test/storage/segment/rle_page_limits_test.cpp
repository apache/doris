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

TEST(RlePageLimitTest, CapsUncompressedSizeAcrossTypes) {
    auto check = []<FieldType Type>() {
        using Value = typename TypeTraits<Type>::CppType;
        const PageBuilderOptions options;
        const size_t capacity = options.data_page_size / sizeof(Value);
        PageBuilder* page_builder = nullptr;
        ASSERT_TRUE(RlePageBuilder<Type>::create(&page_builder, options).ok());
        std::unique_ptr<PageBuilder> builder(page_builder);

        const std::vector<Value> values(capacity + 3, 1);
        const auto* bytes = reinterpret_cast<const uint8_t*>(values.data());
        size_t count = capacity - 1;
        ASSERT_TRUE(builder->add(bytes, &count).ok());
        ASSERT_EQ(capacity - 1, count);
        EXPECT_FALSE(builder->is_page_full());

        count = 4;
        ASSERT_TRUE(builder->add(bytes + (capacity - 1) * sizeof(Value), &count).ok());
        EXPECT_EQ(1, count);
        EXPECT_EQ(capacity, builder->count());
        EXPECT_EQ(options.data_page_size, builder->get_raw_data_size());
        EXPECT_TRUE(builder->is_page_full());

        OwnedSlice page;
        ASSERT_TRUE(builder->finish(&page).ok());
        EXPECT_EQ(capacity, decode_fixed32_le(reinterpret_cast<const uint8_t*>(page.slice().data)));
        ASSERT_TRUE(builder->reset().ok());
        count = 3;
        ASSERT_TRUE(builder->add(bytes + capacity * sizeof(Value), &count).ok());
        EXPECT_EQ(3, builder->count());
        EXPECT_EQ(3 * sizeof(Value), builder->get_raw_data_size());
        EXPECT_FALSE(builder->is_page_full());
    };
    check.template operator()<FieldType::OLAP_FIELD_TYPE_BOOL>();
    check.template operator()<FieldType::OLAP_FIELD_TYPE_INT>();
    check.template operator()<FieldType::OLAP_FIELD_TYPE_BIGINT>();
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
