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

#include "exec/common/agg_utils.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <new>

#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exec/common/key_input.h"
#include "testutil/column_helper.h"

namespace doris {

class AggregatedDataVariantsTest : public testing::Test {
protected:
    void SetUp() override { _variants = std::make_unique<AggregatedDataVariants>(); }

    std::unique_ptr<AggregatedDataVariants> _variants;
};

class AggregateDataContainerTest : public testing::Test {
protected:
    void SetUp() override {}
    void TearDown() override {
        AggregateDataContainer::_before_key_registration = nullptr;
        AggregateDataContainer::_before_value_registration = nullptr;
    }

    void check_first_registration_failure(bool fail_key);
    void check_later_registration_failure(bool fail_key);
    static void fill_first_block(AggregateDataContainer& container);
    static void check_first_block(AggregateDataContainer& container);
    static void check_failed_later_registration(AggregateDataContainer& container, char* old_keys,
                                                AggregateDataPtr old_data);
};

namespace {
void fail_container_registration() {
    throw std::bad_alloc();
}
} // namespace

void AggregateDataContainerTest::check_first_registration_failure(bool fail_key) {
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));
    auto& hook = fail_key ? AggregateDataContainer::_before_key_registration
                          : AggregateDataContainer::_before_value_registration;
    hook = fail_container_registration;
    EXPECT_THROW(container.append_data(uint32_t {1}), std::bad_alloc);
    hook = nullptr;
    EXPECT_EQ(container.total_count(), 0);
    EXPECT_EQ(container._key_containers.size(), 0);
    EXPECT_EQ(container._value_containers.size(), 0);
    EXPECT_EQ(container._index_in_sub_container, 0);
    EXPECT_NE(container.append_data(uint32_t {1}), nullptr);
    EXPECT_EQ(container.total_count(), 1);
}

void AggregateDataContainerTest::fill_first_block(AggregateDataContainer& container) {
    for (uint32_t i = 0; i < 8192; ++i) {
        ASSERT_NE(container.append_data(i), nullptr);
    }
}

void AggregateDataContainerTest::check_first_block(AggregateDataContainer& container) {
    auto it = container.begin();
    for (uint32_t i = 0; i < 8192; ++i, ++it) {
        ASSERT_EQ(it.get_key<uint32_t>(), i);
    }
}

void AggregateDataContainerTest::check_failed_later_registration(AggregateDataContainer& container,
                                                                 char* old_keys,
                                                                 AggregateDataPtr old_data) {
    EXPECT_EQ(container.total_count(), 8192);
    EXPECT_EQ(container._key_containers.size(), 1);
    EXPECT_EQ(container._value_containers.size(), 1);
    EXPECT_EQ(container._index_in_sub_container, 8192);
    EXPECT_EQ(container._current_keys, old_keys);
    EXPECT_EQ(container._current_agg_data, old_data);
}

void AggregateDataContainerTest::check_later_registration_failure(bool fail_key) {
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));
    fill_first_block(container);
    auto* old_keys = container._current_keys;
    auto* old_data = container._current_agg_data;
    auto& hook = fail_key ? AggregateDataContainer::_before_key_registration
                          : AggregateDataContainer::_before_value_registration;
    hook = fail_container_registration;
    EXPECT_THROW(container.append_data(uint32_t {8192}), std::bad_alloc);
    hook = nullptr;
    check_failed_later_registration(container, old_keys, old_data);
    check_first_block(container);
    EXPECT_NE(container.append_data(uint32_t {8192}), nullptr);
    EXPECT_EQ(container.total_count(), 8193);
}

TEST_F(AggregateDataContainerTest, FailedFirstKeyRegistrationLeavesNoPublishedBlock) {
    check_first_registration_failure(true);
}

TEST_F(AggregateDataContainerTest, FailedFirstValueRegistrationLeavesNoPublishedBlock) {
    check_first_registration_failure(false);
}

TEST_F(AggregateDataContainerTest, FailedLaterKeyRegistrationKeepsOldBlockAndCursor) {
    check_later_registration_failure(true);
}

TEST_F(AggregateDataContainerTest, FailedLaterValueRegistrationKeepsOldBlockAndCursor) {
    check_later_registration_failure(false);
}

TEST_F(AggregateDataContainerTest, BasicConstruction) {
    // Test basic construction with different sizes
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));
    EXPECT_EQ(0, container.total_count());
    EXPECT_EQ(0, container.memory_usage());
}

TEST_F(AggregateDataContainerTest, AppendDataBasic) {
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));

    // Test single append
    uint32_t key1 = 42;
    auto* data1 = container.append_data(key1);
    EXPECT_NE(nullptr, data1);
    EXPECT_EQ(1, container.total_count());

    // Test multiple appends
    uint32_t key2 = 43;
    auto* data2 = container.append_data(key2);
    EXPECT_NE(nullptr, data2);
    EXPECT_NE(data1, data2);
    EXPECT_EQ(2, container.total_count());
}

TEST_F(AggregateDataContainerTest, IteratorOperations) {
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));

    // Add some test data
    std::vector<uint32_t> test_keys = {1, 2, 3, 4, 5};
    std::vector<AggregateDataPtr> test_data;

    for (auto key : test_keys) {
        test_data.push_back(container.append_data(key));
    }

    // Test iterator traversal
    auto it = container.begin();
    auto const_it = container.cbegin();

    for (size_t i = 0; i < test_keys.size(); ++i) {
        EXPECT_EQ(test_keys[i], it.get_key<uint32_t>());
        EXPECT_EQ(test_keys[i], const_it.get_key<uint32_t>());
        EXPECT_EQ(test_data[i], it.get_aggregate_data());
        ++it;
        ++const_it;
    }

    EXPECT_EQ(container.end(), it);
    EXPECT_EQ(container.cend(), const_it);
}

TEST_F(AggregateDataContainerTest, SubContainerExpansion) {
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));

    // Add enough elements to force container expansion
    const uint32_t SUB_CONTAINER_CAPACITY = 8192;
    const uint32_t TEST_SIZE = SUB_CONTAINER_CAPACITY + 100;

    for (uint32_t i = 0; i < TEST_SIZE; ++i) {
        auto* data = container.append_data(i);
        EXPECT_NE(nullptr, data);
    }

    EXPECT_EQ(TEST_SIZE, container.total_count());

    // Verify all elements are accessible
    auto it = container.begin();
    for (uint32_t i = 0; i < TEST_SIZE; ++i) {
        EXPECT_EQ(i, it.get_key<uint32_t>());
        ++it;
    }
}

TEST_F(AggregateDataContainerTest, EstimateMemory) {
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));

    // Test empty container
    EXPECT_GT(container.estimate_memory(100), 0);

    // Test partially filled container
    uint32_t key = 1;
    container.append_data(key);

    size_t estimate = container.estimate_memory(8192);
    EXPECT_GT(estimate, 0);

    // Test estimate with expansion needed
    estimate = container.estimate_memory(10000);
    EXPECT_GT(estimate, 0);
}

TEST_F(AggregateDataContainerTest, InitOnce) {
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));

    // Test initial state
    container.init_once();
    auto it1 = container.iterator;
    EXPECT_EQ(container.begin(), it1);

    // Test that subsequent calls don't change iterator
    container.init_once();
    auto it2 = container.iterator;
    EXPECT_EQ(it1, it2);
}

TEST_F(AggregateDataContainerTest, MemoryManagement) {
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));

    // Record initial memory usage
    int64_t initial_memory = container.memory_usage();

    // Add data and verify memory increases
    for (uint32_t i = 0; i < 1000; ++i) {
        container.append_data(i);
    }

    EXPECT_GT(container.memory_usage(), initial_memory);
}

TEST_F(AggregateDataContainerTest, EdgeCases) {
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));

    // Test empty container iterators
    EXPECT_EQ(container.begin(), container.end());
    EXPECT_EQ(container.cbegin(), container.cend());

    // Test single element
    uint32_t key = 42;
    container.append_data(key);

    auto it = container.begin();
    EXPECT_EQ(key, it.get_key<uint32_t>());
    ++it;
    EXPECT_EQ(container.end(), it);
}

TEST_F(AggregateDataContainerTest, LargeData) {
    AggregateDataContainer container(sizeof(uint32_t), sizeof(double));

    const auto count = AggregateDataContainer::SUB_CONTAINER_CAPACITY * 2 + 1;

    for (uint32_t i = 0; i < count; ++i) {
        auto* ptr = container.append_data(i);
        double value = i;
        memcpy(ptr, &value, sizeof(double));
    }

    auto it = container.begin();
    uint32_t expected_key = 0;
    while (it != container.end()) {
        EXPECT_EQ(expected_key, it.get_key<uint32_t>());
        auto value = *reinterpret_cast<double*>(it.get_aggregate_data());
        EXPECT_EQ(static_cast<double>(expected_key), value);
        ++it;
        ++expected_key;
    }
    EXPECT_EQ(container.end(), it);
}

TEST_F(AggregatedDataVariantsTest, TestWithoutKey) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeInt32>()};
    _variants->init(KeyLayoutSpec(types, HashKeyType::without_key), GroupingHash::Default);
    ASSERT_TRUE(std::holds_alternative<std::monostate>(_variants->context));
}

TEST_F(AggregatedDataVariantsTest, TestSerializedKey) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeString>()};
    _variants->init(KeyLayoutSpec(types, HashKeyType::serialized), GroupingHash::Default);
    ASSERT_TRUE(std::holds_alternative<SerializedKeyContext<AggregatedDataWithStringKey>>(
            _variants->context));
}

TEST_F(AggregatedDataVariantsTest, TestStringKey) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeString>()};

    // Test string key
    _variants->init(KeyLayoutSpec(types, HashKeyType::string_key), GroupingHash::Default);
    auto value = std::holds_alternative<StringKeyContext<AggregatedDataWithShortStringKey>>(
            _variants->context);
    ASSERT_TRUE(value);
}

TEST_F(AggregatedDataVariantsTest, TestNumericKeys) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeInt32>()};

    // Test int8 key
    _variants->init(KeyLayoutSpec(types, HashKeyType::int8_key), GroupingHash::Default);
    auto value = std::holds_alternative<SingleFixedKeyContext<AggData<UInt8>>>(_variants->context);
    ASSERT_TRUE(value);

    // Test int16 key
    _variants->init(KeyLayoutSpec(types, HashKeyType::int16_key), GroupingHash::Default);
    value = std::holds_alternative<SingleFixedKeyContext<AggData<UInt16>>>(_variants->context);
    ASSERT_TRUE(value);

    // Test int32 key
    _variants->init(KeyLayoutSpec(types, HashKeyType::int32_key), GroupingHash::Default);
    value = std::holds_alternative<SingleFixedKeyContext<AggData<UInt32>>>(_variants->context);
    ASSERT_TRUE(value);

    // Test int64 key
    _variants->init(KeyLayoutSpec(types, HashKeyType::int64_key), GroupingHash::Default);
    value = std::holds_alternative<SingleFixedKeyContext<AggData<UInt64>>>(_variants->context);
    ASSERT_TRUE(value);

    // Test int128 key
    _variants->init(KeyLayoutSpec(types, HashKeyType::int128_key), GroupingHash::Default);
    value = std::holds_alternative<SingleFixedKeyContext<AggData<UInt128>>>(_variants->context);
    ASSERT_TRUE(value);

    // Test int256 key
    _variants->init(KeyLayoutSpec(types, HashKeyType::int256_key), GroupingHash::Default);
    value = std::holds_alternative<SingleFixedKeyContext<AggData<UInt256>>>(_variants->context);
    ASSERT_TRUE(value);
}

template <typename Key, typename Type>
static void check_grouping_hashes(HashKeyType expected_type) {
    const auto type = std::make_shared<Type>();
    const auto input = ColumnHelper::create_column<Type>({7, 42, 7});
    const KeyInput columns({input.get()});
    AggregatedDataVariants local;
    AggregatedDataVariants merge;
    ASSERT_EQ(get_hash_key_type({type}), expected_type);
    ASSERT_TRUE(init_hash_table_context(&local, {type}, grouping_hash_for_phase(true)).ok());
    ASSERT_TRUE(init_hash_table_context(&merge, {type}, grouping_hash_for_phase(false)).ok());

    using Local = SingleFixedKeyContext<AggData<Key>>;
    using Merge = SingleFixedKeyContext<AggData<Key, HashMixWrapper<Key>>>;
    auto* first = std::get_if<Local>(&local.context);
    auto* second = std::get_if<Merge>(&merge.context);
    ASSERT_NE(first, nullptr);
    ASSERT_NE(second, nullptr);
    const auto original = first->prepare_keys(columns);
    const auto mixed = second->prepare_keys(columns);
    ASSERT_EQ(original.size(), 3);
    ASSERT_EQ(mixed.size(), original.size());
    for (uint32_t row = 0; row < original.size(); ++row) {
        EXPECT_EQ(original.key_at(row), mixed.key_at(row));
        EXPECT_EQ(phmap::phmap_mix<sizeof(size_t)> {}(original.hash_at(row)), mixed.hash_at(row));
    }
}

TEST_F(AggregatedDataVariantsTest, MergeChangesHashButPreservesSingleKey) {
    ASSERT_NO_FATAL_FAILURE((check_grouping_hashes<UInt32, DataTypeInt32>(HashKeyType::int32_key)));
    ASSERT_NO_FATAL_FAILURE((check_grouping_hashes<UInt64, DataTypeInt64>(HashKeyType::int64_key)));
}

TEST_F(AggregatedDataVariantsTest, MixedHashOnlyAppliesToSingle32And64BitKeys) {
    const auto type = std::make_shared<DataTypeInt32>();
    const auto nullable = make_nullable(type);
    ASSERT_TRUE(init_hash_table_context(_variants.get(), {nullable}, GroupingHash::Mixed).ok());
    using Nullable = NullableFixedKeyContext<AggData<UInt32, HashMixWrapper<UInt32>>>;
    EXPECT_TRUE(std::holds_alternative<Nullable>(_variants->context));

    // A pair of INTs occupies 64 bits, but its packed layout retains the original hash.
    ASSERT_TRUE(init_hash_table_context(_variants.get(), {type, type}, GroupingHash::Mixed).ok());
    EXPECT_TRUE(std::holds_alternative<PackedKeyContext<AggData<UInt64>>>(_variants->context));
    const auto large = std::make_shared<DataTypeInt128>();
    ASSERT_TRUE(init_hash_table_context(_variants.get(), {large}, GroupingHash::Mixed).ok());
    EXPECT_TRUE(
            std::holds_alternative<SingleFixedKeyContext<AggData<UInt128>>>(_variants->context));
}

TEST_F(AggregatedDataVariantsTest, TestNullableKeys) {
    auto nullable_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    std::vector<DataTypePtr> types {nullable_type};

    // Test nullable int32
    _variants->init(KeyLayoutSpec(types, HashKeyType::int32_key), GroupingHash::Default);
    auto value = std::holds_alternative<SingleFixedKeyContext<AggDataNullable<UInt32>>>(
            _variants->context);
    ASSERT_TRUE(value);

    // Test nullable string
    _variants->init(KeyLayoutSpec(types, HashKeyType::string_key), GroupingHash::Default);
    value = std::holds_alternative<StringKeyContext<AggregatedDataWithNullableShortStringKey>>(
            _variants->context);
    ASSERT_TRUE(value);
}

TEST_F(AggregatedDataVariantsTest, TestFixedKeys) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeInt32>(),
                                    std::make_shared<DataTypeInt32>()};

    // Test fixed64
    _variants->init(KeyLayoutSpec(types, HashKeyType::fixed64), GroupingHash::Default);
    ASSERT_TRUE(std::holds_alternative<PackedKeyContext<AggData<UInt64>>>(_variants->context));

    // Test fixed128
    _variants->init(KeyLayoutSpec(types, HashKeyType::fixed128), GroupingHash::Default);
    ASSERT_TRUE(std::holds_alternative<PackedKeyContext<AggData<UInt128>>>(_variants->context));

    // Test fixed136
    _variants->init(KeyLayoutSpec(types, HashKeyType::fixed136), GroupingHash::Default);
    ASSERT_TRUE(std::holds_alternative<PackedKeyContext<AggData<UInt136>>>(_variants->context));

    // Test fixed256
    _variants->init(KeyLayoutSpec(types, HashKeyType::fixed256), GroupingHash::Default);
    ASSERT_TRUE(std::holds_alternative<PackedKeyContext<AggData<UInt256>>>(_variants->context));
}

TEST_F(AggregatedDataVariantsTest, TestInvalidKeyType) {
    std::vector<DataTypePtr> types {std::make_shared<DataTypeInt32>()};
    ASSERT_THROW(_variants->init(KeyLayoutSpec(types, HashKeyType::EMPTY), GroupingHash::Default),
                 Exception);
}
} // namespace doris
