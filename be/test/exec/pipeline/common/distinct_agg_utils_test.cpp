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

#include "exec/common/distinct_agg_utils.h"

#include <gtest/gtest.h>

#include "common/status.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/uint128.h"

namespace doris {

class DistinctAggUtilsTest : public testing::Test {
protected:
    template <typename Table>
    void check_single_key(const DataTypePtr& type, GroupingHash hash) {
        DistinctDataVariants variants;
        EXPECT_TRUE(init_hash_table_context(&variants, {type}, hash).ok());
        EXPECT_TRUE(std::holds_alternative<SingleFixedKeyContext<Table>>(variants.context));
        EXPECT_TRUE(init_hash_table_context(&variants, {make_nullable(type)}, hash).ok());
        EXPECT_TRUE(std::holds_alternative<NullableFixedKeyContext<Table>>(variants.context));
    }

    template <typename Key>
    void check_packed(const DataTypes& types, HashKeyType expected) {
        EXPECT_EQ(get_hash_key_type(types), expected);
        for (const auto hash : {GroupingHash::Default, GroupingHash::Mixed}) {
            DistinctDataVariants variants;
            EXPECT_TRUE(init_hash_table_context(&variants, types, hash).ok());
            EXPECT_TRUE(
                    std::holds_alternative<PackedKeyContext<DistinctData<Key>>>(variants.context));
        }
    }
};

TEST_F(DistinctAggUtilsTest, TestDistinctHashSetType) {
    static_assert(std::is_same_v<DistinctData<UInt32>, PHHashSet<UInt32, HashCRC32<UInt32>>>);
    static_assert(std::is_same_v<DistinctData<UInt8>, SmallFixedSizeHashSet<UInt8>>);
    static_assert(std::is_same_v<DistinctData<Int8>, SmallFixedSizeHashSet<Int8>>);
}

TEST_F(DistinctAggUtilsTest, TestDistinctPhase2HashSetType) {
    static_assert(std::is_same_v<DistinctData<UInt32, HashMixWrapper<UInt32>>,
                                 PHHashSet<UInt32, HashMixWrapper<UInt32>>>);
    static_assert(std::is_same_v<DistinctData<UInt8, HashMixWrapper<UInt8>>,
                                 SmallFixedSizeHashSet<UInt8>>);
    static_assert(
            std::is_same_v<DistinctData<Int8, HashMixWrapper<Int8>>, SmallFixedSizeHashSet<Int8>>);
}

TEST_F(DistinctAggUtilsTest, TestDistinctDataVariantsInitSerialized) {
    DistinctDataVariants variants;
    std::vector<DataTypePtr> data_types = {std::make_shared<DataTypeString>()};

    ASSERT_NO_THROW(variants.init(KeyLayoutSpec(data_types, HashKeyType::serialized),
                                  GroupingHash::Default));
    ASSERT_TRUE(std::holds_alternative<SerializedKeyContext<DistinctDataWithStringKey>>(
            variants.context));
}

TEST_F(DistinctAggUtilsTest, TestDistinctDataVariantsInitString) {
    {
        DistinctDataVariants variants;
        auto data_type = std::make_shared<DataTypeString>();

        ASSERT_NO_THROW(variants.init(KeyLayoutSpec({data_type}, HashKeyType::string_key),
                                      GroupingHash::Default));
        ASSERT_TRUE(std::holds_alternative<StringKeyContext<DistinctDataWithShortStringKey>>(
                variants.context));
    }

    {
        DistinctDataVariants variants;
        auto data_type = std::make_shared<DataTypeString>();

        ASSERT_NO_THROW(
                variants.init(KeyLayoutSpec({make_nullable(data_type)}, HashKeyType::string_key),
                              GroupingHash::Default));
        ASSERT_TRUE(std::holds_alternative<
                    StringKeyContext<DataWithNullKey<DistinctDataWithShortStringKey>>>(
                variants.context));
    }
}

TEST_F(DistinctAggUtilsTest, TestDistinctDataVariantsInitNumerics) {
    for (const auto hash : {GroupingHash::Default, GroupingHash::Mixed}) {
        check_single_key<DistinctData<UInt8>>(std::make_shared<DataTypeUInt8>(), hash);
        check_single_key<DistinctData<UInt16>>(std::make_shared<DataTypeInt16>(), hash);
        check_single_key<DistinctData<UInt128>>(std::make_shared<DataTypeInt128>(), hash);
        check_single_key<DistinctData<UInt256>>(std::make_shared<DataTypeDecimal256>(), hash);
    }
    const auto int32 = std::make_shared<DataTypeInt32>();
    const auto int64 = std::make_shared<DataTypeInt64>();
    check_single_key<DistinctData<UInt32>>(int32, GroupingHash::Default);
    check_single_key<DistinctData<UInt64>>(int64, GroupingHash::Default);
    check_single_key<DistinctData<UInt32, HashMixWrapper<UInt32>>>(int32, GroupingHash::Mixed);
    check_single_key<DistinctData<UInt64, HashMixWrapper<UInt64>>>(int64, GroupingHash::Mixed);
}

TEST_F(DistinctAggUtilsTest, TestDistinctDataVariantsInitFixedKeys) {
    const auto byte = std::make_shared<DataTypeUInt8>();
    const auto int32 = std::make_shared<DataTypeInt32>();
    const auto int64 = std::make_shared<DataTypeInt64>();
    const auto int128 = std::make_shared<DataTypeInt128>();
    check_packed<UInt64>({byte, byte}, HashKeyType::fixed64);
    check_packed<UInt64>({int32, int32}, HashKeyType::fixed64);
    check_packed<UInt72>({int64, byte}, HashKeyType::fixed72);
    check_packed<UInt96>({int64, int32}, HashKeyType::fixed96);
    check_packed<UInt104>({int64, int32, byte}, HashKeyType::fixed104);
    check_packed<UInt128>({int64, int64}, HashKeyType::fixed128);
    check_packed<UInt136>({int128, byte}, HashKeyType::fixed136);
    check_packed<UInt256>({int128, int128}, HashKeyType::fixed256);
}

// Test error handling for invalid hash key type
TEST_F(DistinctAggUtilsTest, TestInvalidHashKeyType) {
    DistinctDataVariants variants;
    std::vector<DataTypePtr> data_types = {std::make_shared<DataTypeString>()};

    ASSERT_THROW(
            {
                variants.init(KeyLayoutSpec(data_types, HashKeyType::EMPTY), GroupingHash::Default);
            },
            Exception);
}

} // namespace doris