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

#include "core/value/bitmap_value.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <roaring/roaring.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "gtest/gtest_pred_impl.h"
#include "testutil/test_config.h"
#include "util/bitmap_intersect.h"
#include "util/coding.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/url_coding.h"

namespace doris {
using roaring::Roaring;

TEST(BitmapValueTest, BitmapTypeCode_validate) {
    EXPECT_EQ(BitmapTypeCode::validate(BitmapTypeCode::TYPE_MAX + 1).code(), ErrorCode::CORRUPTION);
}

TEST(BitmapValueTest, Roaring64Map_ctors) {
    const std::vector<uint32_t> values({1, 3, 5, 7, 9, 2, 4, 6, 8, 1, 8, 9});
    detail::Roaring64Map roaring64_map(values.size(), values.data());
    EXPECT_EQ(roaring64_map.cardinality(), 9);
    EXPECT_TRUE(roaring64_map.contains(uint32_t(1)));
    EXPECT_TRUE(roaring64_map.contains(uint32_t(2)));
    EXPECT_TRUE(roaring64_map.contains(uint32_t(9)));
    EXPECT_FALSE(roaring64_map.contains(uint32_t(0)));

    const std::vector<uint64_t> values_long(
            {1, 3, 5, 7, 9, 2, 4, 6, 8, 1, 8, std::numeric_limits<uint64_t>::max()});
    detail::Roaring64Map roaring64_map2(values_long.size(), values_long.data());
    EXPECT_EQ(roaring64_map.cardinality(), 9);
    EXPECT_TRUE(roaring64_map2.contains(uint64_t(1)));
    EXPECT_TRUE(roaring64_map2.contains(uint64_t(2)));
    EXPECT_TRUE(roaring64_map2.contains(uint64_t(9)));
    EXPECT_TRUE(roaring64_map2.contains(std::numeric_limits<uint64_t>::max()));
    EXPECT_FALSE(roaring64_map2.contains(uint32_t(0)));

    auto roaring64_map_and = roaring64_map2 & roaring64_map;
    EXPECT_EQ(roaring64_map_and.cardinality(), 9);
    EXPECT_EQ(roaring64_map_and.cardinality(), roaring64_map2.andCardinality(roaring64_map));

    auto roaring64_map_xor = roaring64_map2 ^ roaring64_map;
    EXPECT_EQ(roaring64_map_xor.cardinality(), 1);
    EXPECT_TRUE(roaring64_map_xor.contains(std::numeric_limits<uint64_t>::max()));

    roaring64_map_and.swap(roaring64_map_xor);
    EXPECT_EQ(roaring64_map_and.cardinality(), 1);
    EXPECT_EQ(roaring64_map_xor.cardinality(), 9);

    roaring::Roaring roaring32(values.size(), values.data());
    detail::Roaring64Map roaring64_map3(roaring32);
    EXPECT_EQ(roaring64_map3.cardinality(), 9);
    EXPECT_TRUE(roaring64_map3.contains(uint32_t(1)));
    EXPECT_TRUE(roaring64_map3.contains(uint32_t(2)));
    EXPECT_TRUE(roaring64_map3.contains(uint32_t(9)));
    EXPECT_FALSE(roaring64_map3.contains(uint32_t(0)));
}

TEST(BitmapValueTest, Roaring64Map_intersect) {
    constexpr uint64_t high32 = uint64_t {1} << 32;
    const std::vector<uint64_t> one_map {1, 2};
    const std::vector<uint64_t> one_map_overlap {2, 3};
    const std::vector<uint64_t> one_map_disjoint {3, 4};
    const std::vector<uint64_t> other_map {high32 + 1, high32 + 2};
    const std::vector<uint64_t> two_maps {1, 2, high32 + 1, high32 + 2};

    detail::Roaring64Map bitmap_one_map(one_map.size(), one_map.data());
    detail::Roaring64Map bitmap_overlap(one_map_overlap.size(), one_map_overlap.data());
    detail::Roaring64Map bitmap_disjoint(one_map_disjoint.size(), one_map_disjoint.data());
    detail::Roaring64Map bitmap_other_map(other_map.size(), other_map.data());
    detail::Roaring64Map bitmap_two_maps(two_maps.size(), two_maps.data());

    EXPECT_TRUE(bitmap_one_map.intersect(bitmap_overlap));
    EXPECT_FALSE(bitmap_one_map.intersect(bitmap_disjoint));
    EXPECT_FALSE(bitmap_one_map.intersect(bitmap_other_map));
    EXPECT_TRUE(bitmap_two_maps.intersect(bitmap_one_map));
    EXPECT_TRUE(bitmap_one_map.intersect(bitmap_two_maps));
}

TEST(BitmapValueTest, Roaring64Map_add_remove) {
    detail::Roaring64Map roaring64_map;
    const std::vector<uint32_t> values({1, 3, 5, 7, 9, 2, 4, 6, 8, 1, 8, 9});
    roaring64_map.addMany(values.size(), values.data());
    EXPECT_EQ(roaring64_map.cardinality(), 9);

    const std::vector<uint16_t> values_short({1, 3, 5, 7, 8, 9, 100});
    roaring64_map.addMany(values_short.size(), values_short.data());
    EXPECT_EQ(roaring64_map.cardinality(), 10);

    const std::vector<uint64_t> values_long(
            {1, 3, 5, 7, 9, 2, 4, 6, 8, 1, 8, std::numeric_limits<uint64_t>::max()});
    roaring64_map.addMany(values_long.size(), values_long.data());
    EXPECT_EQ(roaring64_map.cardinality(), 11);

    roaring64_map.add(uint64_t(1000));
    EXPECT_TRUE(roaring64_map.contains(uint64_t(1000)));
    EXPECT_EQ(roaring64_map.cardinality(), 12);

    roaring64_map.remove(uint32_t(8));
    EXPECT_FALSE(roaring64_map.contains(uint32_t(8)));
    EXPECT_FALSE(roaring64_map.contains(uint64_t(8)));

    roaring64_map.remove(uint64_t(8));
    EXPECT_FALSE(roaring64_map.contains(uint64_t(8)));
}

TEST(BitmapValueTest, Roaring64Map_cardinality) {
    detail::Roaring64Map roaring64_map1, roaring64_map2;

    EXPECT_TRUE(roaring64_map1.isEmpty());
    EXPECT_FALSE(roaring64_map1.contains(std::numeric_limits<uint32_t>::max()));
    EXPECT_FALSE(roaring64_map2.contains(std::numeric_limits<uint64_t>::max()));
    EXPECT_EQ(roaring64_map1.minimum(), std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(roaring64_map1.maximum(), std::numeric_limits<uint64_t>::min());

    const std::vector<uint32_t> values1({0, 1, 2, 3, 4, 5, 6});
    const std::vector<uint32_t> values2({3, 4, 5, 6, 7, 8, 9});

    roaring64_map1.addMany(values1.size(), values1.data());
    roaring64_map2.addMany(values2.size(), values2.data());

    EXPECT_EQ(roaring64_map1.xorCardinality(roaring64_map2), 6);
    EXPECT_EQ(roaring64_map1.orCardinality(roaring64_map2), 10);
    EXPECT_EQ(roaring64_map1.andCardinality(roaring64_map2), 4);
}

TEST(BitmapValueTest, Roaring64Map_operator_eq) {
    detail::Roaring64Map roaring64_map1, roaring64_map2;
    EXPECT_TRUE(roaring64_map1 == roaring64_map2);

    roaring64_map2.add(uint32_t(100));
    EXPECT_FALSE(roaring64_map1 == roaring64_map2);

    roaring64_map2.remove(uint32_t(100));
    EXPECT_TRUE(roaring64_map1 == roaring64_map2);

    roaring64_map1.add(uint32_t(100));
    EXPECT_FALSE(roaring64_map1 == roaring64_map2);

    roaring64_map2.add(uint32_t(100));
    EXPECT_TRUE(roaring64_map1 == roaring64_map2);

    roaring64_map2.remove(uint32_t(100));
    EXPECT_FALSE(roaring64_map1 == roaring64_map2);

    roaring64_map1.remove(uint32_t(100));
    EXPECT_TRUE(roaring64_map1 == roaring64_map2);
}

TEST(BitmapValueTest, Roaring64Map_shrinkToFit) {
    detail::Roaring64Map roaring64_map;
    const std::vector<uint32_t> values({0, 1, 3, 4, 5, 7, 8});
    roaring64_map.addMany(values.size(), values.data());

    EXPECT_EQ(roaring64_map.shrinkToFit(), 12);

    roaring64_map.add(std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(roaring64_map.shrinkToFit(), 11);

    roaring64_map.remove(std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(roaring64_map.shrinkToFit(), 88);
}

TEST(BitmapValueTest, Roaring64Map_iterate) {
    detail::Roaring64Map roaring64_map;
    const std::vector<uint32_t> values({0, 1, 3, 4, 5, 7, 8});
    roaring64_map.addMany(values.size(), values.data());

    std::vector<uint64_t> values2;
    roaring64_map.iterate(
            [](uint64_t low_bits, void* inner_iter_data) -> bool {
                if (low_bits == 7) {
                    return false;
                }
                reinterpret_cast<std::vector<uint64_t>*>(inner_iter_data)->emplace_back(low_bits);
                return true;
            },
            &values2);

    EXPECT_EQ(std::find(values2.begin(), values2.end(), 7), values2.cend());
}

TEST(BitmapValueTest, Roaring64Map_write_read) {
    detail::Roaring64Map roaring64_map;

    // empty bitmap
    auto bytes = roaring64_map.getSizeInBytes(1);
    std::unique_ptr<char[]> buffer(new char[bytes]);

    roaring64_map.write(buffer.get(), 1);

    detail::Roaring64Map bitmap_read = detail::Roaring64Map::read(buffer.get());

    EXPECT_EQ(bitmap_read, roaring64_map);

    bytes = roaring64_map.getSizeInBytes(2);
    buffer.reset(new char[bytes]);

    roaring64_map.write(buffer.get(), 2);
    bitmap_read = detail::Roaring64Map::read(buffer.get());

    EXPECT_EQ(bitmap_read, roaring64_map);

    const std::vector<uint32_t> values({0, 1, 3, 4, 5, 7, 8});
    roaring64_map.addMany(values.size(), values.data());

    bytes = roaring64_map.getSizeInBytes(1);
    buffer.reset(new char[bytes]);

    roaring64_map.write(buffer.get(), 1);

    bitmap_read = detail::Roaring64Map::read(buffer.get());

    EXPECT_EQ(bitmap_read, roaring64_map);

    bytes = roaring64_map.getSizeInBytes(2);
    buffer.reset(new char[bytes]);

    roaring64_map.write(buffer.get(), 2);
    bitmap_read = detail::Roaring64Map::read(buffer.get());

    EXPECT_EQ(bitmap_read, roaring64_map);
}

TEST(BitmapValueTest, Roaring64Map_iterators) {
    detail::Roaring64Map roaring64_map;

    auto begin = roaring64_map.begin();
    auto end = roaring64_map.end();

    EXPECT_TRUE(begin == end);
    EXPECT_FALSE(begin != end);

    const std::vector<uint64_t> values({0, 1, 2, 3, 4, 5, 6, 4294967297, 4294967298});
    roaring64_map.addMany(values.size(), values.data());

    begin = roaring64_map.begin();
    end = roaring64_map.end();

    EXPECT_FALSE(begin == end);
    EXPECT_TRUE(begin != end);

    auto iter = roaring64_map.begin();
    while (iter != end) {
        EXPECT_TRUE(iter != end);
        ++iter;
    }

    iter = roaring64_map.begin();
    while (iter != end) {
        EXPECT_TRUE(iter != end);
        iter++;
    }
}

DORIS_TEST_CONFIG(BitmapValueTest, set) {
    config::enable_set_in_bitmap_value = false;
}

TEST(BitmapValueTest, set) {
    BitmapValue bitmap_value;

    bitmap_value.add(4294967297);
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SINGLE64);
    bitmap_value.reset();

    bitmap_value.add(10);
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SINGLE32);

    test::set_config(config::enable_set_in_bitmap_value, true);
    bitmap_value.add(11);

    BitmapValue bitmap_value2(bitmap_value);
    BitmapValue bitmap_value3(std::move(bitmap_value));

    EXPECT_EQ(bitmap_value2.get_type_code(), BitmapTypeCode::SET);
    EXPECT_EQ(bitmap_value3.get_type_code(), BitmapTypeCode::SET);
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::EMPTY);

    bitmap_value2 &= bitmap_value3;
    EXPECT_EQ(bitmap_value2.cardinality(), bitmap_value3.cardinality());
    EXPECT_TRUE(bitmap_value.empty());

    auto bitmap_value4 = std::move(bitmap_value3);
    EXPECT_EQ(bitmap_value2.cardinality(), bitmap_value4.cardinality());

    std::vector<uint64_t> values(32);
    std::iota(values.begin(), values.end(), 0);

    BitmapValue bitmap_value5(values);
    EXPECT_EQ(bitmap_value5.get_type_code(), BitmapTypeCode::SET);

    values.clear();
    values.resize(64);
    std::iota(values.begin(), values.end(), 0);
    BitmapValue bitmap_value6(values);
    EXPECT_EQ(bitmap_value6.get_type_code(), BitmapTypeCode::BITMAP32);

    bitmap_value6.add(4294967297);
    EXPECT_EQ(bitmap_value6.get_type_code(), BitmapTypeCode::BITMAP64);
}

DORIS_TEST_CONFIG(BitmapValueTest, add) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, add) {
    std::vector<uint64_t> values(1);
    std::iota(values.begin(), values.end(), 0);
    BitmapValue bitmap_value(values);

    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SINGLE32);

    bitmap_value.add(2);
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SET);

    bitmap_value.add(3);
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SET);
    EXPECT_EQ(bitmap_value.cardinality(), 3);

    bitmap_value.remove(3);
    EXPECT_EQ(bitmap_value.cardinality(), 2);
    EXPECT_FALSE(bitmap_value.contains(3));

    values.clear();
    values.resize(32);
    std::iota(values.begin(), values.end(), 1);
    bitmap_value.add_many(values.data(), values.size());
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::BITMAP32);

    values.clear();
    values.resize(32);
    std::iota(values.begin(), values.end(), 32);
    bitmap_value.add_many(values.data(), values.size());
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::BITMAP32);

    bitmap_value.reset();
    values.clear();
    values.resize(31);
    std::iota(values.begin(), values.end(), 0);

    bitmap_value.add_many(values.data(), values.size());
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::SET);

    values.clear();
    values.resize(32);
    std::iota(values.begin(), values.end(), 32);
    bitmap_value.add_many(values.data(), values.size());
    EXPECT_EQ(bitmap_value.get_type_code(), BitmapTypeCode::BITMAP32);
}

TEST(BitmapValueTest, small_set_try_insert_many_over_capacity) {
    BitmapSmallSet set;
    const uint64_t initial_values[] = {1, 2, 3};
    const uint64_t duplicate_values[] = {1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3,
                                         1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3, 1, 2, 3};
    const uint64_t new_values[] = {4,  5,  6,  7,  8,  9,  10, 11, 12, 13, 14, 15, 16, 17, 18,
                                   19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33};

    EXPECT_TRUE(set.try_insert_many(initial_values, std::size(initial_values)));
    EXPECT_TRUE(set.try_insert_many(duplicate_values, std::size(duplicate_values)));
    EXPECT_EQ(3, set.size());
    EXPECT_FALSE(set.try_insert_many(new_values, std::size(new_values)));
    EXPECT_EQ(3, set.size());
}

DORIS_TEST_CONFIG(BitmapValueTest, add_many_all_representations) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, add_many_all_representations) {
    const uint64_t one_value[] = {1};
    const uint64_t small_values[] = {1, 2, 2, 3};
    std::vector<uint64_t> bitmap_values(33);
    std::iota(bitmap_values.begin(), bitmap_values.end(), 1);

    BitmapValue empty;
    empty.add_many(one_value, 0);
    EXPECT_TRUE(empty.empty());
    empty.add_many(one_value, std::size(one_value));
    EXPECT_EQ(BitmapValue::SINGLE, empty._type);

    BitmapValue empty_to_set;
    empty_to_set.add_many(small_values, std::size(small_values));
    EXPECT_EQ(BitmapValue::SET, empty_to_set._type);
    EXPECT_EQ(3, empty_to_set.cardinality());

    BitmapValue empty_to_bitmap;
    empty_to_bitmap.add_many(bitmap_values.data(), bitmap_values.size());
    EXPECT_EQ(BitmapValue::BITMAP, empty_to_bitmap._type);

    BitmapValue single_to_set(1);
    single_to_set.add_many(small_values, std::size(small_values));
    EXPECT_EQ(BitmapValue::SET, single_to_set._type);
    EXPECT_EQ(3, single_to_set.cardinality());

    BitmapValue single_to_bitmap(uint64_t {0});
    single_to_bitmap.add_many(bitmap_values.data(), bitmap_values.size());
    EXPECT_EQ(BitmapValue::BITMAP, single_to_bitmap._type);
    EXPECT_EQ(34, single_to_bitmap.cardinality());

    empty_to_bitmap.add_many(one_value, std::size(one_value));
    EXPECT_EQ(33, empty_to_bitmap.cardinality());

    std::vector<uint64_t> set_values(31);
    std::iota(set_values.begin(), set_values.end(), 0);
    BitmapValue set_to_bitmap(set_values);
    const uint64_t duplicates[] = {0, 1};
    const uint64_t overflow_values[] = {31, 33};
    set_to_bitmap.add_many(duplicates, std::size(duplicates));
    EXPECT_EQ(BitmapValue::SET, set_to_bitmap._type);
    set_to_bitmap.add_many(overflow_values, std::size(overflow_values));
    EXPECT_EQ(BitmapValue::BITMAP, set_to_bitmap._type);
    EXPECT_EQ(33, set_to_bitmap.cardinality());

    test::set_config(config::enable_set_in_bitmap_value, false);
    BitmapValue no_set_empty;
    no_set_empty.add_many(small_values, std::size(small_values));
    EXPECT_EQ(BitmapValue::BITMAP, no_set_empty._type);
    BitmapValue no_set_single(uint64_t {0});
    no_set_single.add_many(one_value, std::size(one_value));
    EXPECT_EQ(BitmapValue::BITMAP, no_set_single._type);
}

void check_bitmap_value_operator(const BitmapValue& left, const BitmapValue& right) {
    auto left_cardinality = left.cardinality();
    auto right_cardinality = right.cardinality();
    auto and_cardinality = left.and_cardinality(right);
    auto and_not_cardinality = left.andnot_cardinality(right);
    auto xor_cardinality = left.xor_cardinality(right);

    std::cout << "left_cardinality: " << left_cardinality
              << ", right_cardinality: " << right_cardinality
              << ", and_cardinality: " << and_cardinality
              << ", and_not_cardinality: " << and_not_cardinality << std::endl;

    EXPECT_EQ(left_cardinality, and_cardinality + and_not_cardinality);

    EXPECT_LE(and_cardinality, left_cardinality);
    EXPECT_LE(and_cardinality, right_cardinality);
    EXPECT_EQ(and_not_cardinality, left_cardinality - and_cardinality);

    auto copy = left;
    copy -= right;
    EXPECT_EQ(copy.cardinality(), and_not_cardinality);

    copy = left;
    copy |= right;
    std::cout << "copy.cardinality(): " << copy.cardinality() << std::endl;
    EXPECT_EQ(copy.cardinality(), left_cardinality + right_cardinality - and_cardinality);

    copy = left;
    copy &= right;
    EXPECT_EQ(copy.cardinality(), and_cardinality);

    copy = left;
    copy ^= right;
    EXPECT_EQ(xor_cardinality, left_cardinality + right_cardinality - and_cardinality * 2);
    EXPECT_EQ(copy.cardinality(), xor_cardinality);
}

// '='
TEST(BitmapValueTest, copy_operator) {
    BitmapValue test_bitmap;

    std::vector<uint64_t> values1(31);
    BitmapValue bitmap;
    values1.resize(128);
    std::iota(values1.begin(), values1.begin() + 16, 0);
    std::iota(values1.begin() + 16, values1.begin() + 32, 4294967297);
    std::iota(values1.begin() + 32, values1.begin() + 64, 8589934594);
    std::iota(values1.begin() + 64, values1.end(), 42949672970);
    bitmap.add_many(values1.data(), values1.size());

    test_bitmap = bitmap; //should be bitmap
    EXPECT_EQ(test_bitmap.cardinality(), bitmap.cardinality());
    EXPECT_EQ(test_bitmap.to_string(), bitmap.to_string());

    BitmapValue single(1);
    test_bitmap = single; //should be single
    EXPECT_EQ(test_bitmap.cardinality(), 1);
    EXPECT_EQ(test_bitmap.cardinality(), single.cardinality());
    EXPECT_EQ(test_bitmap.to_string(), single.to_string());

    BitmapValue empty;
    test_bitmap = empty; // should be empty
    EXPECT_TRUE(test_bitmap.empty());

    BitmapValue bitmap2(bitmap);
    EXPECT_EQ(bitmap2.to_string(), bitmap.to_string());
    bitmap2 = bitmap;
    EXPECT_EQ(bitmap2.to_string(), bitmap.to_string());
}

// '-=', '|=', '&=', '^='
DORIS_TEST_CONFIG(BitmapValueTest, operators) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, operators) {
    BitmapValue left_empty;
    BitmapValue right_emtpy;

    BitmapValue left_single(1);
    BitmapValue right_single(2);

    BitmapValue left_set;
    BitmapValue right_set;

    std::vector<uint64_t> values1(31);
    std::vector<uint64_t> values2(31);

    std::iota(values1.begin(), values1.end(), 0);
    std::iota(values2.begin(), values2.end(), 17);

    left_set.add_many(values1.data(), values1.size());
    right_set.add_many(values2.data(), values2.size());

    BitmapValue left_bitmap;
    BitmapValue right_bitmap;

    values1.resize(128);
    values2.resize(128);

    std::iota(values1.begin(), values1.begin() + 16, 0);
    std::iota(values2.begin(), values2.begin() + 16, 8);

    std::iota(values1.begin() + 16, values1.begin() + 32, 4294967297);
    std::iota(values2.begin() + 16, values2.begin() + 32, 4294967305);

    std::iota(values1.begin() + 32, values1.begin() + 64, 8589934594);
    std::iota(values2.begin() + 32, values2.begin() + 64, 8589934626);

    std::iota(values1.begin() + 64, values1.end(), 42949672970);
    std::iota(values2.begin() + 64, values2.end(), 42949673002);

    left_bitmap.add_many(values1.data(), values1.size());
    right_bitmap.add_many(values2.data(), values2.size());

    check_bitmap_value_operator(left_empty, right_emtpy);
    check_bitmap_value_operator(left_empty, right_single);
    check_bitmap_value_operator(left_empty, right_set);
    check_bitmap_value_operator(left_empty, right_bitmap);

    check_bitmap_value_operator(left_single, right_emtpy);
    check_bitmap_value_operator(left_single, left_single);
    check_bitmap_value_operator(left_single, right_single);
    check_bitmap_value_operator(left_single, right_set);
    check_bitmap_value_operator(left_single, right_bitmap);

    check_bitmap_value_operator(left_set, right_emtpy);
    check_bitmap_value_operator(left_set, right_single);
    check_bitmap_value_operator(left_set, right_set);
    check_bitmap_value_operator(left_set, right_bitmap);

    check_bitmap_value_operator(left_bitmap, right_emtpy);
    check_bitmap_value_operator(left_bitmap, right_single);
    check_bitmap_value_operator(left_bitmap, right_set);
    check_bitmap_value_operator(left_bitmap, right_bitmap);
}

DORIS_TEST_CONFIG(BitmapValueTest, bitmap_operator_cow_with_set_rhs) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, bitmap_operator_cow_with_set_rhs) {
    std::vector<uint64_t> values(128);
    std::iota(values.begin(), values.end(), 0);

    BitmapValue bitmap;
    bitmap.add_many(values.data(), values.size());

    BitmapValue rhs_set({1, 2, 200});

    BitmapValue copied = bitmap;
    bitmap -= rhs_set;
    EXPECT_FALSE(bitmap.contains(1));
    EXPECT_FALSE(bitmap.contains(2));
    EXPECT_TRUE(copied.contains(1));
    EXPECT_TRUE(copied.contains(2));

    bitmap = copied;
    copied = bitmap;
    bitmap |= rhs_set;
    EXPECT_TRUE(copied.contains(1));
    EXPECT_TRUE(copied.contains(2));
    EXPECT_FALSE(copied.contains(200));

    bitmap = copied;
    copied = bitmap;
    bitmap ^= BitmapValue(1);
    EXPECT_FALSE(bitmap.contains(1));
    EXPECT_TRUE(copied.contains(1));
}

DORIS_TEST_CONFIG(BitmapValueTest, bitmap_xor_single_and_set) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, bitmap_xor_single_and_set) {
    BitmapValue lhs_single(1);
    lhs_single ^= BitmapValue(2);
    EXPECT_STREQ("1,2", lhs_single.to_string().c_str());

    lhs_single = BitmapValue(1);
    lhs_single ^= BitmapValue({2, 3});
    EXPECT_STREQ("1,2,3", lhs_single.to_string().c_str());

    lhs_single = BitmapValue(1);
    lhs_single ^= BitmapValue({1, 2});
    EXPECT_STREQ("2", lhs_single.to_string().c_str());
}

DORIS_TEST_CONFIG(BitmapValueTest, bitmap_xor_same_set_returns_empty) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, bitmap_xor_same_set_returns_empty) {
    BitmapValue lhs({1, 2});
    lhs ^= BitmapValue({1, 2});

    EXPECT_EQ(0, lhs.cardinality());
    EXPECT_EQ(BitmapTypeCode::EMPTY, lhs.get_type_code());
}

DORIS_TEST_CONFIG(BitmapValueTest, bitmap_xor_set_bitmap_clear_stale_set) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, bitmap_xor_set_bitmap_clear_stale_set) {
    BitmapValue lhs({1, 2});
    std::vector<uint64_t> rhs_values(33);
    std::iota(rhs_values.begin(), rhs_values.end(), 1);
    BitmapValue rhs(rhs_values);

    lhs ^= rhs;
    for (uint64_t v = 3; v <= 32; ++v) {
        lhs.remove(v);
    }

    EXPECT_STREQ("33", lhs.to_string().c_str());
}

void check_bitmap_equal(const BitmapValue& left, const BitmapValue& right) {
    EXPECT_EQ(left.cardinality(), right.cardinality());
    EXPECT_EQ(left.minimum(), right.minimum());
    EXPECT_EQ(left.maximum(), right.maximum());

    for (auto v : left) {
        EXPECT_TRUE(right.contains(v));
    }

    for (auto v : right) {
        EXPECT_TRUE(left.contains(v));
    }
}

std::vector<uint64_t> sorted_bitmap_values(const BitmapValue& bitmap) {
    std::vector<uint64_t> values;
    for (auto v : bitmap) {
        values.emplace_back(v);
    }
    std::sort(values.begin(), values.end());
    return values;
}

void check_bitmap_values(const BitmapValue& bitmap, std::vector<uint64_t> expected) {
    std::sort(expected.begin(), expected.end());
    EXPECT_EQ(sorted_bitmap_values(bitmap), expected);
}

DORIS_TEST_CONFIG(BitmapValueTest, write_read) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, write_read) {
    BitmapValue bitmap_empty;
    BitmapValue bitmap_single(1);
    BitmapValue bitmap_set;
    BitmapValue bitmap;

    std::vector<uint64_t> values1(31);

    std::iota(values1.begin(), values1.end(), 0);

    bitmap_set.add_many(values1.data(), values1.size());

    values1.resize(128);

    std::iota(values1.begin(), values1.begin() + 16, 0);
    std::iota(values1.begin() + 16, values1.begin() + 32, 4294967297);
    std::iota(values1.begin() + 32, values1.begin() + 64, 8589934594);
    std::iota(values1.begin() + 64, values1.end(), 42949672970);

    bitmap.add_many(values1.data(), values1.size());

    auto size = bitmap_empty.getSizeInBytes();
    std::unique_ptr<char[]> buffer(new char[size]);

    bitmap_empty.write_to(buffer.get());
    BitmapValue deserialized(buffer.get());

    check_bitmap_equal(deserialized, bitmap_empty);

    size = bitmap_single.getSizeInBytes();
    buffer.reset(new char[size]);

    bitmap_single.write_to(buffer.get());
    deserialized.reset();
    deserialized.deserialize(buffer.get());

    check_bitmap_equal(deserialized, bitmap_single);

    size = bitmap_set.getSizeInBytes();
    buffer.reset(new char[size]);

    bitmap_set.write_to(buffer.get());
    deserialized.reset();
    deserialized.deserialize(buffer.get());

    check_bitmap_equal(deserialized, bitmap_set);

    size = bitmap.getSizeInBytes();
    buffer.reset(new char[size]);

    bitmap.write_to(buffer.get());
    deserialized.reset();
    deserialized.deserialize(buffer.get());

    check_bitmap_equal(deserialized, bitmap);
}

DORIS_TEST_CONFIG(BitmapValueTest, set_to_string) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, set_to_string) {
    BitmapValue bitmap;
    bitmap.add(1);
    bitmap.add(2);
    bitmap.add(3);

    EXPECT_EQ(bitmap.get_type_code(), BitmapTypeCode::SET);

    EXPECT_EQ(bitmap.to_string(), "1,2,3");
}

DORIS_TEST_CONFIG(BitmapValueTest, min_max) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, min_max) {
    BitmapValue bitmap;

    bool empty {false};
    auto min = bitmap.min(&empty);
    EXPECT_TRUE(empty);
    auto max = bitmap.max(&empty);
    EXPECT_TRUE(empty);
    EXPECT_EQ(min, 0);
    EXPECT_EQ(max, 0);

    bitmap.add(1);
    min = bitmap.min(&empty);
    EXPECT_FALSE(empty);
    max = bitmap.max(&empty);
    EXPECT_FALSE(empty);
    EXPECT_EQ(min, 1);
    EXPECT_EQ(max, 1);

    bitmap.add(2);
    bitmap.add(3);
    min = bitmap.min(&empty);
    EXPECT_FALSE(empty);
    max = bitmap.max(&empty);
    EXPECT_FALSE(empty);
    EXPECT_EQ(min, 1);
    EXPECT_EQ(max, 3);

    std::vector<uint64_t> values(128);

    std::iota(values.begin(), values.begin() + 16, 0);
    std::iota(values.begin() + 16, values.begin() + 32, 4294967297);
    std::iota(values.begin() + 32, values.begin() + 64, 8589934594);
    std::iota(values.begin() + 64, values.end(), 42949672970);

    bitmap.add_many(values.data(), values.size());
    min = bitmap.min(&empty);
    EXPECT_FALSE(empty);
    max = bitmap.max(&empty);
    EXPECT_FALSE(empty);
    EXPECT_EQ(min, 0);
    EXPECT_EQ(max, bitmap.maximum());
    EXPECT_EQ(max, 42949672970 + 63);
}

DORIS_TEST_CONFIG(BitmapValueTest, sub_range_limit) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, sub_range_limit) {
    BitmapValue bitmap;

    BitmapValue out;
    auto ret = bitmap.sub_range(0, 100, &out);
    EXPECT_EQ(ret, 0);

    EXPECT_TRUE(out.empty());

    ret = bitmap.sub_limit(0, 1, &out);
    EXPECT_EQ(ret, 0);
    EXPECT_TRUE(out.empty());

    ret = bitmap.offset_limit(0, 1, &out);
    EXPECT_EQ(ret, 0);
    EXPECT_TRUE(out.empty());

    BitmapValue bitmap_single(1);
    ret = bitmap_single.sub_range(0, 100, &out);
    EXPECT_EQ(ret, 1);

    ret = bitmap_single.sub_range(0, 1, &out);
    EXPECT_EQ(ret, 0);

    ret = bitmap_single.sub_limit(0, 100, &out);
    EXPECT_EQ(ret, 1);

    ret = bitmap_single.sub_limit(0, 1, &out);
    EXPECT_EQ(ret, 1);

    ret = bitmap_single.offset_limit(0, 100, &out);
    EXPECT_EQ(ret, 1);

    ret = bitmap_single.offset_limit(1, 1, &out);
    EXPECT_EQ(ret, 0);

    bitmap.add(1);
    bitmap.add(2);
    ret = bitmap.sub_range(0, 100, &out);
    EXPECT_EQ(ret, 2);

    ret = bitmap.sub_range(0, 2, &out);
    EXPECT_EQ(ret, 1);

    ret = bitmap.sub_limit(0, 100, &out);
    EXPECT_EQ(ret, 2);

    ret = bitmap.sub_limit(0, 2, &out);
    EXPECT_EQ(ret, 2);

    ret = bitmap.offset_limit(0, 100, &out);
    EXPECT_EQ(ret, 2);

    ret = bitmap.offset_limit(1, 2, &out);
    EXPECT_EQ(ret, 1);

    std::vector<uint64_t> values(128);

    std::iota(values.begin(), values.begin() + 16, 0);
    std::iota(values.begin() + 16, values.begin() + 32, 4294967297);
    std::iota(values.begin() + 32, values.begin() + 64, 8589934594);
    std::iota(values.begin() + 64, values.end(), 42949672970);

    bitmap.add_many(values.data(), values.size());
    ret = bitmap.sub_range(0, 42949672970 + 64, &out);
    EXPECT_EQ(ret, bitmap.cardinality());

    ret = bitmap.sub_range(0, 100, &out);
    EXPECT_EQ(ret, 16);

    ret = bitmap.offset_limit(0, 10, &out);
    EXPECT_EQ(ret, 10);
    ret = bitmap.offset_limit(20, 10, &out);
    EXPECT_EQ(ret, 10);
    ret = bitmap.offset_limit(100, 10, &out);
    EXPECT_EQ(ret, 10);
}

TEST(BitmapValueTest, offset_limit_singleton) {
    const BitmapValue bitmap(7);
    for (int64_t offset : {0, -1}) {
        BitmapValue out;
        EXPECT_EQ(bitmap.offset_limit(offset, 1, &out), 1);
        EXPECT_EQ(out.to_string(), "7");
    }

    for (int64_t offset : {1, -2}) {
        BitmapValue out;
        EXPECT_EQ(bitmap.offset_limit(offset, 1, &out), 0);
        EXPECT_TRUE(out.empty());
    }
}

DORIS_TEST_CONFIG(BitmapValueTest, offset_limit_negative_cardinality_for_set) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, offset_limit_negative_cardinality_for_set) {
    BitmapValue bitmap({1, 2, 3});
    BitmapValue out;
    auto ret = bitmap.offset_limit(-3, 2, &out);
    EXPECT_EQ(ret, 2);
    EXPECT_STREQ("1,2", out.to_string().c_str());
}

void bitmap_checker_for_all_type(const std::function<void(const BitmapValue&)>& checker) {
    BitmapValue bitmap_empty;
    BitmapValue bitmap_single(1);
    BitmapValue bitmap_set;
    BitmapValue bitmap;

    std::vector<uint64_t> values1(31);

    std::iota(values1.begin(), values1.end(), 0);

    bitmap_set.add_many(values1.data(), values1.size());

    values1.resize(128);

    std::iota(values1.begin(), values1.begin() + 16, 0);
    std::iota(values1.begin() + 16, values1.begin() + 32, 4294967297);
    std::iota(values1.begin() + 32, values1.begin() + 64, 8589934594);
    std::iota(values1.begin() + 64, values1.end(), 42949672970);

    bitmap.add_many(values1.data(), values1.size());

    checker(bitmap_empty);
    checker(bitmap_single);
    checker(bitmap_set);
    checker(bitmap);
}

DORIS_TEST_CONFIG(BitmapValueTest, to_array) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, to_array) {
    auto checker = [](const BitmapValue& bitmap) {
        auto size = bitmap.cardinality();
        if (size == 0) {
            EXPECT_TRUE(bitmap.empty());
            return;
        }

        PaddedPODArray<int64_t> data;
        bitmap.to_array(data);

        for (size_t i = 0; i != size; ++i) {
            EXPECT_TRUE(bitmap.contains(data[i]));
        }
    };

    bitmap_checker_for_all_type(checker);
}

DORIS_TEST_CONFIG(BitmapValueTest, BitmapValueIterator) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, BitmapValueIterator) {
    auto checker = [](const BitmapValue& bitmap) {
        auto begin = bitmap.begin();
        const auto end = bitmap.end();

        auto iter = begin;
        while (iter != end) {
            EXPECT_TRUE(bitmap.contains(*iter));
            ++iter;
        }
        EXPECT_EQ(end, iter);

        auto iter2 = begin;
        while (iter2 != end) {
            EXPECT_TRUE(bitmap.contains(*iter2));
            iter2++;
        }
        EXPECT_EQ(end, iter2);
    };

    bitmap_checker_for_all_type(checker);
}

TEST(BitmapValueTest, copy) {
    for (bool enable_set : {false, true}) {
        test::set_config(config::enable_set_in_bitmap_value, enable_set);

        BitmapValue empty;
        BitmapValue single(1024);
        BitmapValue bitmap({1024, 1025, 1026});
        EXPECT_EQ(enable_set ? BitmapValue::SET : BitmapValue::BITMAP, bitmap._type);

        BitmapValue copied = bitmap;
        EXPECT_TRUE(copied.contains(1024));
        EXPECT_TRUE(copied.contains(1025));
        EXPECT_TRUE(copied.contains(1026));
        copied &= single;

        // value of copied changed.
        EXPECT_TRUE(copied.contains(1024));
        EXPECT_FALSE(copied.contains(1025));
        EXPECT_FALSE(copied.contains(1026));

        // value of bitmap not changed.
        EXPECT_TRUE(bitmap.contains(1024));
        EXPECT_TRUE(bitmap.contains(1025));
        EXPECT_TRUE(bitmap.contains(1026));
    }
}

TEST(BitmapValueTest, bitmap_union) {
    BitmapValue empty;
    BitmapValue single(1024);
    BitmapValue bitmap({1024, 1025, 1026});

    EXPECT_EQ(0, empty.cardinality());
    EXPECT_EQ(1, single.cardinality());
    EXPECT_EQ(3, bitmap.cardinality());

    BitmapValue empty2;
    empty2 |= empty;
    EXPECT_EQ(0, empty2.cardinality());
    empty2 |= single;
    EXPECT_EQ(1, empty2.cardinality());
    BitmapValue empty3;
    empty3 |= bitmap;
    EXPECT_EQ(3, empty3.cardinality());

    BitmapValue empty4;
    empty4.fastunion({&empty});
    EXPECT_EQ(0, empty4.cardinality());
    empty4.fastunion({&single});
    EXPECT_EQ(1, empty4.cardinality());
    BitmapValue empty5;
    empty5.fastunion({&bitmap});
    EXPECT_EQ(3, empty3.cardinality());
    BitmapValue empty6;
    empty6.fastunion({&empty, &single, &bitmap});
    EXPECT_EQ(3, empty3.cardinality());

    BitmapValue single2(1025);
    single2 |= empty;
    EXPECT_EQ(1, single2.cardinality());
    single2 |= single;
    EXPECT_EQ(2, single2.cardinality());
    BitmapValue single3(1027);
    single3 |= bitmap;
    EXPECT_EQ(4, single3.cardinality());

    BitmapValue single4(1025);
    single4.fastunion({&empty});
    EXPECT_EQ(1, single4.cardinality());
    single4.fastunion({&single});
    EXPECT_EQ(2, single4.cardinality());
    BitmapValue single5(1027);
    single5.fastunion({&bitmap});
    EXPECT_EQ(4, single5.cardinality());
    BitmapValue single6(1027);
    single6.fastunion({&empty, &single, &bitmap});
    EXPECT_EQ(4, single6.cardinality());

    BitmapValue bitmap2;
    bitmap2.add(1024);
    bitmap2.add(2048);
    bitmap2.add(4096);
    bitmap2 |= empty;
    EXPECT_EQ(3, bitmap2.cardinality());
    bitmap2 |= single;
    EXPECT_EQ(3, bitmap2.cardinality());
    bitmap2 |= bitmap;
    EXPECT_EQ(5, bitmap2.cardinality());

    BitmapValue bitmap3;
    bitmap3.add(1024);
    bitmap3.add(2048);
    bitmap3.add(4096);
    bitmap3.fastunion({&empty});
    EXPECT_EQ(3, bitmap3.cardinality());
    bitmap3.fastunion({&single});
    EXPECT_EQ(3, bitmap3.cardinality());
    bitmap3.fastunion({&bitmap});
    EXPECT_EQ(5, bitmap3.cardinality());

    test::set_config(config::enable_set_in_bitmap_value, true);
    BitmapValue bitmap4; // empty

    BitmapValue bitmap_set1;
    BitmapValue bitmap_set2;
    BitmapValue bitmap_set3;

    const int set_data1[] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
    bitmap_set1.add_many(set_data1, 15);

    const int set_data2[] = {16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30};
    bitmap_set2.add_many(set_data2, 15);

    const int set_data3[] = {31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45};
    bitmap_set3.add_many(set_data3, 15);

    bitmap4.fastunion({&bitmap_set1, &bitmap_set2, &bitmap_set3});

    EXPECT_EQ(bitmap4.cardinality(), 45);
    EXPECT_EQ(bitmap4.get_type_code(), BitmapTypeCode::BITMAP32);
}

DORIS_TEST_CONFIG(BitmapValueTest, fastunion_set_with_bitmap) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, fastunion_set_with_bitmap) {
    std::vector<uint64_t> bitmap_values(33);
    std::iota(bitmap_values.begin(), bitmap_values.end(), 3);
    BitmapValue bitmap(bitmap_values);
    BitmapValue set({1, 2});

    set.fastunion({&bitmap});
    EXPECT_EQ(BitmapValue::BITMAP, set._type);
    EXPECT_EQ(35, set.cardinality());
    EXPECT_TRUE(set.contains(1));
    EXPECT_TRUE(set.contains(35));
}

TEST(BitmapValueTest, bitmap_intersect) {
    BitmapValue empty;
    BitmapValue single(1024);
    BitmapValue bitmap({1024, 1025, 1026});

    BitmapValue empty2;
    empty2 &= empty;
    EXPECT_EQ(0, empty2.cardinality());
    empty2 &= single;
    EXPECT_EQ(0, empty2.cardinality());
    empty2 &= bitmap;
    EXPECT_EQ(0, empty2.cardinality());

    BitmapValue single2(1025);
    single2 &= empty;
    EXPECT_EQ(0, single2.cardinality());

    BitmapValue single4(1025);
    single4 &= single;
    EXPECT_EQ(0, single4.cardinality());

    BitmapValue single3(1024);
    single3 &= single;
    EXPECT_EQ(1, single3.cardinality());

    single3 &= bitmap;
    EXPECT_EQ(1, single3.cardinality());

    BitmapValue single5(2048);
    single5 &= bitmap;
    EXPECT_EQ(0, single5.cardinality());

    BitmapValue bitmap2;
    bitmap2.add(1024);
    bitmap2.add(2048);
    bitmap2 &= empty;
    EXPECT_EQ(0, bitmap2.cardinality());

    BitmapValue bitmap3;
    bitmap3.add(1024);
    bitmap3.add(2048);
    bitmap3 &= single;
    EXPECT_EQ(1, bitmap3.cardinality());

    BitmapValue bitmap4;
    bitmap4.add(2049);
    bitmap4.add(2048);
    bitmap4 &= single;
    EXPECT_EQ(0, bitmap4.cardinality());

    BitmapValue bitmap5;
    bitmap5.add(2049);
    bitmap5.add(2048);
    bitmap5 &= bitmap;
    EXPECT_EQ(0, bitmap5.cardinality());

    BitmapValue bitmap6;
    bitmap6.add(1024);
    bitmap6.add(1025);
    bitmap6 &= bitmap;
    EXPECT_EQ(2, bitmap6.cardinality());
}

TEST(BitmapValueTest, bitmap_intersects_all_representations) {
    test::set_config(config::enable_set_in_bitmap_value, false);
    std::vector<uint64_t> bitmap_values(33);
    std::iota(bitmap_values.begin(), bitmap_values.end(), 0);
    std::vector<uint64_t> bitmap_overlap_values(33);
    std::iota(bitmap_overlap_values.begin(), bitmap_overlap_values.end(), 32);
    std::vector<uint64_t> bitmap_disjoint_values(33);
    std::iota(bitmap_disjoint_values.begin(), bitmap_disjoint_values.end(), 100);
    BitmapValue bitmap(bitmap_values);
    BitmapValue bitmap_overlap(bitmap_overlap_values);
    BitmapValue bitmap_disjoint(bitmap_disjoint_values);
    BitmapValue single(1);
    BitmapValue single_absent(200);
    BitmapValue empty;

    test::set_config(config::enable_set_in_bitmap_value, true);
    BitmapValue set({1, 2, 3});
    BitmapValue set_disjoint({4, 5});

    EXPECT_FALSE(bitmap.intersects(empty));
    EXPECT_FALSE(empty.intersects(single));
    EXPECT_TRUE(bitmap.intersects(single));
    EXPECT_TRUE(set.intersects(single));

    EXPECT_FALSE(empty.intersects(bitmap));
    EXPECT_TRUE(single.intersects(bitmap));
    EXPECT_FALSE(single_absent.intersects(bitmap));
    EXPECT_TRUE(bitmap.intersects(bitmap_overlap));
    EXPECT_FALSE(bitmap.intersects(bitmap_disjoint));
    EXPECT_TRUE(set.intersects(bitmap));
    EXPECT_FALSE(set_disjoint.intersects(bitmap_disjoint));

    EXPECT_FALSE(empty.intersects(set));
    EXPECT_TRUE(single.intersects(set));
    EXPECT_FALSE(single_absent.intersects(set));
    EXPECT_TRUE(bitmap.intersects(set));
    EXPECT_FALSE(bitmap_disjoint.intersects(set));
    EXPECT_TRUE(set.intersects(BitmapValue({2, 4})));
    EXPECT_FALSE(set.intersects(set_disjoint));
}

std::string convert_bitmap_to_string(BitmapValue& bitmap) {
    std::string buf;
    buf.resize(bitmap.getSizeInBytes());
    bitmap.write_to((char*)buf.c_str());
    return buf;
}

std::string decode_base64_to_string(const std::string& base64) {
    std::string decoded;
    EXPECT_TRUE(base64_decode(base64, &decoded));
    return decoded;
}

BitmapValue deserialize_bitmap_from_string(const std::string& buffer) {
    BitmapValue bitmap;
    EXPECT_TRUE(bitmap.deserialize(buffer.data()));
    return bitmap;
}

DORIS_TEST_CONFIG(BitmapValueTest, deserialize_reused_bitmap_to_set_then_promote) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, deserialize_reused_bitmap_to_set_then_promote) {
    std::vector<uint64_t> stale_values(41);
    std::iota(stale_values.begin(), stale_values.end(), 0);
    BitmapValue reused(stale_values);
    EXPECT_EQ(BitmapValue::BITMAP, reused._type);

    std::vector<uint64_t> set_values {100, 101};
    BitmapValue set_bitmap(set_values);
    EXPECT_EQ(BitmapValue::SET, set_bitmap._type);
    std::string set_buffer = convert_bitmap_to_string(set_bitmap);

    EXPECT_TRUE(reused.deserialize(set_buffer.data()));
    EXPECT_EQ(BitmapValue::SET, reused._type);
    check_bitmap_values(reused, set_values);

    std::vector<uint64_t> promote_values(31);
    std::iota(promote_values.begin(), promote_values.end(), 102);
    reused.add_many(promote_values.data(), promote_values.size());

    std::vector<uint64_t> expected {100, 101};
    expected.insert(expected.end(), promote_values.begin(), promote_values.end());
    EXPECT_EQ(BitmapValue::BITMAP, reused._type);
    check_bitmap_values(reused, expected);
}

DORIS_TEST_CONFIG(BitmapValueTest, bitmap_serde) {
    config::enable_set_in_bitmap_value = false;
    config::bitmap_serialize_version = 1;
}

TEST(BitmapValueTest, bitmap_serde) {
    { // EMPTY
        BitmapValue empty;
        std::string buffer = convert_bitmap_to_string(empty);
        std::string expect_buffer(1, BitmapTypeCode::EMPTY);
        EXPECT_EQ(expect_buffer, buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        EXPECT_EQ(0, out.cardinality());
    }
    { // SINGLE32
        uint32_t i = UINT32_MAX;
        BitmapValue single32(i);
        std::string buffer = convert_bitmap_to_string(single32);
        std::string expect_buffer(1, BitmapTypeCode::SINGLE32);
        put_fixed32_le(&expect_buffer, i);
        EXPECT_EQ(expect_buffer, buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        EXPECT_EQ(1, out.cardinality());
        EXPECT_TRUE(out.contains(i));
    }
    { // BITMAP32
        BitmapValue bitmap32({1, 9999999});
        std::string buffer = convert_bitmap_to_string(bitmap32);
        EXPECT_EQ(decode_base64_to_string("AjowAAACAAAAAAAAAJgAAAAYAAAAGgAAAAEAf5Y="), buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        EXPECT_EQ(2, out.cardinality());
        EXPECT_TRUE(out.contains(1));
        EXPECT_TRUE(out.contains(9999999));
    }
    { // SINGLE64
        uint64_t i = static_cast<uint64_t>(UINT32_MAX) + 1;
        BitmapValue single64(i);
        std::string buffer = convert_bitmap_to_string(single64);
        std::string expect_buffer(1, BitmapTypeCode::SINGLE64);
        put_fixed64_le(&expect_buffer, i);
        EXPECT_EQ(expect_buffer, buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        EXPECT_EQ(1, out.cardinality());
        EXPECT_TRUE(out.contains(i));
    }
    { // BITMAP64
        BitmapValue bitmap64({1, static_cast<uint64_t>(UINT32_MAX) + 1});
        std::string buffer = convert_bitmap_to_string(bitmap64);
        EXPECT_EQ(decode_base64_to_string(
                          "BAIAAAAAOjAAAAEAAAAAAAAAEAAAAAEAAQAAADowAAABAAAAAAAAABAAAAAAAA=="),
                  buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        EXPECT_EQ(2, out.cardinality());
        EXPECT_TRUE(out.contains(1));
        EXPECT_TRUE(out.contains(static_cast<uint64_t>(UINT32_MAX) + 1));
    }
    { // BITMAP32_V2
        test::set_config(config::bitmap_serialize_version, 2);
        std::vector<uint64_t> bits32 {0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10,
                                      11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
                                      22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32};
        BitmapValue bitmap32(bits32);
        std::string buffer = convert_bitmap_to_string(bitmap32);
        EXPECT_EQ(decode_base64_to_string("DAI7MAAAAQAAIAABAAAAIAA="), buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        check_bitmap_values(out, bits32);
    }
    { // BITMAP64_V2
        std::vector<uint64_t> bits64 {
                0,  1,  2,  3,  4,  5,  6,  7,  8,  9,  10,
                11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
                22, 23, 24, 25, 26, 27, 28, 29, 30, 31, static_cast<uint64_t>(UINT32_MAX) + 1};
        BitmapValue bitmap64(bits64);
        std::string buffer = convert_bitmap_to_string(bitmap64);
        EXPECT_EQ(decode_base64_to_string("DQIAAAAAAjswAAABAAAfAAEAAAAfAAEAAAABAQAAAAAAAAA="),
                  buffer);

        BitmapValue out = deserialize_bitmap_from_string(buffer);
        check_bitmap_values(out, bits64);
    }
    { // SET serialization is semantic-only because hash-set iteration order is not stable.
        test::set_config(config::enable_set_in_bitmap_value, true);
        test::set_config(config::bitmap_serialize_version, 1);
        std::vector<uint64_t> values {UINT64_MAX, 0, static_cast<uint64_t>(UINT32_MAX) + 1, 7, 1};
        BitmapValue set_bitmap;
        for (auto value : values) {
            set_bitmap.add(value);
        }
        EXPECT_EQ(set_bitmap.get_type_code(), BitmapTypeCode::SET);

        std::string buffer = convert_bitmap_to_string(set_bitmap);
        BitmapValue out = deserialize_bitmap_from_string(buffer);
        check_bitmap_values(out, values);
    }
    { // Deserializing historical SET bytes must not depend on their serialized payload order.
        test::set_config(config::enable_set_in_bitmap_value, true);
        std::vector<uint64_t> values {1, 9999999};
        std::string set_v1_insert_order = decode_base64_to_string("BQIBAAAAAAAAAH+WmAAAAAAA");
        std::string set_v1_reverse_order = decode_base64_to_string("BQJ/lpgAAAAAAAEAAAAAAAAA");
        std::string set_v2_reverse_order = decode_base64_to_string("CgIAAAB/lpgAAAAAAAEAAAAAAAAA");

        BitmapValue set_in_insert_order = deserialize_bitmap_from_string(set_v1_insert_order);
        BitmapValue set_in_reverse_order = deserialize_bitmap_from_string(set_v1_reverse_order);
        BitmapValue set_v2_in_reverse_order = deserialize_bitmap_from_string(set_v2_reverse_order);

        check_bitmap_values(set_in_insert_order, values);
        check_bitmap_values(set_in_reverse_order, values);
        check_bitmap_values(set_v2_in_reverse_order, values);
    }
    { // Historical SET bytes with mixed 32-bit and 64-bit values must remain readable.
        test::set_config(config::enable_set_in_bitmap_value, true);
        std::vector<uint64_t> values {UINT64_MAX, 0, static_cast<uint64_t>(UINT32_MAX) + 1, 7, 1};
        std::string set_v1_mixed =
                decode_base64_to_string("BQX//////////wAAAAAAAAAAAAAAAAEAAAAHAAAAAAAAAAEAAAAAAAAA");

        BitmapValue out = deserialize_bitmap_from_string(set_v1_mixed);
        check_bitmap_values(out, values);
    }
}

// Forked from CRoaring's UT of Roaring64Map
TEST(BitmapValueTest, Roaring64Map) {
    using doris::detail::Roaring64Map;
    // create a new empty bitmap
    Roaring64Map r1;
    uint64_t r1_sum = 0;
    // then we can add values
    for (uint64_t i = 100; i < 1000; i++) {
        r1.add(i);
        r1_sum += i;
    }
    for (uint64_t i = 14000000000000000100ull; i < 14000000000000001000ull; i++) {
        r1.add(i);
        r1_sum += i;
    }
    EXPECT_TRUE(r1.contains((uint64_t)14000000000000000500ull));
    EXPECT_EQ(1800, r1.cardinality());
    size_t size_before = r1.getSizeInBytes(1);
    r1.runOptimize();
    size_t size_after = r1.getSizeInBytes(1);
    EXPECT_LT(size_after, size_before);

    Roaring64Map r2;
    r2.add((uint64_t)1);
    r2.add((uint64_t)2);
    r2.add((uint64_t)234294967296);
    r2.add((uint64_t)195839473298);
    r2.add((uint64_t)14000000000000000100ull);
    EXPECT_EQ(1ull, r2.minimum());
    EXPECT_EQ(14000000000000000100ull, r2.maximum());

    // we can also create a bitmap from a pointer to 32-bit integers
    const uint32_t values[] = {2, 3, 4};
    Roaring64Map r3(3, values);
    EXPECT_EQ(3, r3.cardinality());

    // we can copy and compare bitmaps
    Roaring64Map z(r3);
    EXPECT_TRUE(r3 == z);

    // we can compute union two-by-two
    Roaring64Map r1_2_3 = r1 | r2;
    r1_2_3 |= r3;

    // we can compute a big union
    const Roaring64Map* allmybitmaps[] = {&r1, &r2, &r3};
    Roaring64Map bigunion = Roaring64Map::fastunion(3, allmybitmaps);
    EXPECT_TRUE(r1_2_3 == bigunion);
    EXPECT_EQ(1806, r1_2_3.cardinality());

    // we can compute intersection two-by-two
    Roaring64Map i1_2 = r1 & r2;
    EXPECT_EQ(1, i1_2.cardinality());

    // we can write a bitmap to a pointer and recover it later
    uint32_t expectedsize = r1.getSizeInBytes(1);
    char* serializedbytes = new char[expectedsize];
    r1.write(serializedbytes, 1);
    Roaring64Map t = Roaring64Map::read(serializedbytes);
    EXPECT_TRUE(r1 == t);
    delete[] serializedbytes;

    // we can iterate over all values using custom functions
    uint64_t sum = 0;
    auto func = [](uint64_t value, void* param) {
        *(uint64_t*)param += value;
        return true; // we always process all values
    };
    r1.iterate(func, &sum);
    EXPECT_EQ(r1_sum, sum);

    // we can also iterate the C++ way
    sum = 0;
    for (Roaring64Map::const_iterator i = t.begin(); i != t.end(); i++) {
        sum += *i;
    }
    EXPECT_EQ(r1_sum, sum);
}

TEST(BitmapValueTest, bitmap_to_string) {
    BitmapValue empty;
    EXPECT_STREQ("", empty.to_string().c_str());
    empty.add(1);
    EXPECT_STREQ("1", empty.to_string().c_str());
    empty.add(2);
    EXPECT_STREQ("1,2", empty.to_string().c_str());
}

TEST(BitmapValueTest, sub_limit) {
    for (bool enable_set : {false, true}) {
        test::set_config(config::enable_set_in_bitmap_value, enable_set);

        BitmapValue bitmap({1, 2, 3, 10, 11, 5, 6, 7, 8, 9});
        EXPECT_EQ(enable_set ? BitmapValue::SET : BitmapValue::BITMAP, bitmap._type);

        BitmapValue ret_bitmap1;
        EXPECT_EQ(5, bitmap.sub_limit(0, 5, &ret_bitmap1));
        EXPECT_STREQ("1,2,3,5,6", ret_bitmap1.to_string().c_str());

        BitmapValue ret_bitmap2;
        EXPECT_EQ(6, bitmap.sub_limit(6, 10, &ret_bitmap2));
        EXPECT_STREQ("6,7,8,9,10,11", ret_bitmap2.to_string().c_str());

        BitmapValue ret_bitmap3;
        EXPECT_EQ(3, bitmap.sub_limit(5, 3, &ret_bitmap3));
        EXPECT_STREQ("5,6,7", ret_bitmap3.to_string().c_str());

        BitmapValue ret_bitmap4;
        EXPECT_EQ(5, bitmap.sub_limit(2, 5, &ret_bitmap4));
        EXPECT_STREQ("2,3,5,6,7", ret_bitmap4.to_string().c_str());
    }
}

// The SINGLE -> BITMAP conversions it checks are those without the SET representation.
DORIS_TEST_CONFIG(BitmapValueTest, bitmap_single_convert) {
    config::enable_set_in_bitmap_value = false;
}

TEST(BitmapValueTest, bitmap_single_convert) {
    BitmapValue bitmap;
    EXPECT_STREQ("", bitmap.to_string().c_str());
    bitmap.add(1);
    EXPECT_STREQ("1", bitmap.to_string().c_str());
    bitmap.add(1);
    EXPECT_STREQ("1", bitmap.to_string().c_str());
    EXPECT_EQ(BitmapValue::SINGLE, bitmap._type);

    BitmapValue bitmap_u;
    bitmap_u.add(1);
    bitmap |= bitmap_u;
    EXPECT_EQ(BitmapValue::SINGLE, bitmap._type);

    bitmap_u.add(2);
    EXPECT_EQ(BitmapValue::BITMAP, bitmap_u._type);

    bitmap |= bitmap_u;
    EXPECT_EQ(BitmapValue::BITMAP, bitmap._type);
}

TEST(BitmapValueTest, bitmap_value_iterator_test) {
    for (bool enable_set : {false, true}) {
        test::set_config(config::enable_set_in_bitmap_value, enable_set);

        BitmapValue empty;
        for (auto iter = empty.begin(); iter != empty.end(); ++iter) {
            // should not goes here
            EXPECT_TRUE(false);
        }

        BitmapValue single(1024);
        auto single_iter = single.begin();
        EXPECT_EQ(1024, *single_iter);
        EXPECT_TRUE(single_iter == BitmapValue {1024}.begin());
        EXPECT_TRUE(single_iter != single.end());

        ++single_iter;
        EXPECT_TRUE(single_iter == single.end());

        int i = 0;
        BitmapValue bitmap({0, 1025, 1026, UINT32_MAX, UINT64_MAX});
        EXPECT_EQ(enable_set ? BitmapValue::SET : BitmapValue::BITMAP, bitmap._type);
        for (auto iter = bitmap.begin(); iter != bitmap.end(); ++iter, ++i) {
            switch (i) {
            case 0:
                EXPECT_EQ(0, *iter);
                break;
            case 1:
                EXPECT_EQ(1025, *iter);
                break;
            case 2:
                EXPECT_EQ(1026, *iter);
                break;
            case 3:
                EXPECT_EQ(UINT32_MAX, *iter);
                break;
            case 4:
                EXPECT_EQ(UINT64_MAX, *iter);
                break;
            default:
                EXPECT_TRUE(false);
            }
        }
    }
}

TEST(BitmapValueTest, contains_all_ignore_internal_representation) {
    test::set_config(config::enable_set_in_bitmap_value, false);
    BitmapValue lhs_bitmap({1, 2, 3});
    BitmapValue rhs_bitmap({1, 2});
    EXPECT_EQ(BitmapValue::BITMAP, lhs_bitmap._type);
    EXPECT_EQ(BitmapValue::BITMAP, rhs_bitmap._type);

    test::set_config(config::enable_set_in_bitmap_value, true);
    BitmapValue lhs_set({1, 2, 3});
    BitmapValue rhs_set({1, 2});
    EXPECT_EQ(BitmapValue::SET, lhs_set._type);
    EXPECT_EQ(BitmapValue::SET, rhs_set._type);

    EXPECT_TRUE(lhs_set.contains_all(rhs_bitmap));
    EXPECT_TRUE(lhs_bitmap.contains_all(rhs_set));
    EXPECT_TRUE(lhs_bitmap.contains_all(rhs_bitmap));
    EXPECT_FALSE(rhs_set.contains_all(lhs_bitmap));

    BitmapValue empty_set_rhs({1, 3});
    empty_set_rhs &= BitmapValue({2, 4});
    EXPECT_EQ(0, empty_set_rhs.cardinality());
    EXPECT_TRUE(lhs_set.contains_all(empty_set_rhs));
    EXPECT_TRUE(BitmapValue().contains_all(empty_set_rhs));
}

TEST(BitmapValueTest, contains_all_representation_branches) {
    test::set_config(config::enable_set_in_bitmap_value, false);
    BitmapValue bitmap({1, 2, 3});
    const uint64_t duplicated_one[] = {1, 1};
    BitmapValue bitmap_one;
    bitmap_one.add_many(duplicated_one, std::size(duplicated_one));
    BitmapValue bitmap_two({1, 2});
    BitmapValue bitmap_missing({1, 4});
    BitmapValue single(1);

    test::set_config(config::enable_set_in_bitmap_value, true);
    BitmapValue set({1, 2, 3});
    BitmapValue set_one;
    set_one.add(1);
    BitmapValue set_missing({1, 4});

    EXPECT_FALSE(BitmapValue().contains_all(bitmap_two));
    EXPECT_TRUE(single.contains_all(BitmapValue(1)));
    EXPECT_FALSE(single.contains_all(BitmapValue(2)));
    EXPECT_TRUE(single.contains_all(bitmap_one));
    EXPECT_FALSE(single.contains_all(bitmap_two));
    EXPECT_TRUE(set.contains_all(bitmap_two));
    EXPECT_FALSE(set.contains_all(bitmap_missing));
    EXPECT_TRUE(bitmap.contains_all(set_one));
    EXPECT_FALSE(bitmap.contains_all(set_missing));
    EXPECT_TRUE(single.contains_all(set_one));
    EXPECT_FALSE(single.contains_all(set_missing));
}

DORIS_TEST_CONFIG(BitmapValueTest, deserialize_set_duplicate_values) {
    config::enable_set_in_bitmap_value = true;
}

TEST(BitmapValueTest, deserialize_set_duplicate_values) {
    {
        char data[] = {static_cast<char>(BitmapTypeCode::SET),
                       2,
                       7,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       7,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0};
        BitmapValue bitmap;
        EXPECT_THROW(bitmap.deserialize(data), Exception);
    }

    {
        char data[] = {static_cast<char>(BitmapTypeCode::SET_V2),
                       2,
                       0,
                       0,
                       0,
                       7,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       7,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0,
                       0};
        BitmapValue bitmap;
        EXPECT_TRUE(bitmap.deserialize(data));
        EXPECT_EQ(BitmapValue::SET, bitmap._type);
        EXPECT_EQ(1, bitmap.cardinality());
        EXPECT_TRUE(bitmap.contains(7));
    }
}

DORIS_TEST_CONFIG(BitmapValueTest, deserialize_set_v2_to_bitmap) {
    config::enable_set_in_bitmap_value = false;
}

TEST(BitmapValueTest, deserialize_set_v2_to_bitmap) {
    char data[] = {static_cast<char>(BitmapTypeCode::SET_V2),
                   2,
                   0,
                   0,
                   0,
                   7,
                   0,
                   0,
                   0,
                   0,
                   0,
                   0,
                   0,
                   9,
                   0,
                   0,
                   0,
                   0,
                   0,
                   0,
                   0};
    BitmapValue bitmap;
    EXPECT_TRUE(bitmap.deserialize(data));
    EXPECT_EQ(BitmapValue::BITMAP, bitmap._type);
    EXPECT_EQ(2, bitmap.cardinality());
    EXPECT_TRUE(bitmap.contains(7));
    EXPECT_TRUE(bitmap.contains(9));
}

TEST(BitmapValueTest, invalid_data) {
    BitmapValue bitmap;
    char data[] = {0x02, static_cast<char>(0xff), 0x03};
    EXPECT_FALSE(bitmap.deserialize(data));
    EXPECT_EQ(bitmap.deserialize_with_size(data), 0);
}

TEST(BitmapValueTest, deserialize_consumes_actual_input_size) {
    auto encode_header_bitmap = [](uint32_t cookie, uint32_t num_containers, bool has_runs) {
        // Construct a valid portable roaring buffer containing array containers of card=1
        // under either cookie 12346 or 12347 (even when has_runs is false).
        std::string out;
        const size_t run_bitset_bytes = has_runs ? ((num_containers + 7) / 8) : 0;
        const size_t offsets_bytes =
                (num_containers >= 4) ? (num_containers * sizeof(uint32_t)) : 0;
        const size_t header_bytes = sizeof(uint32_t) + run_bitset_bytes +
                                    num_containers * sizeof(uint32_t) + offsets_bytes;
        out.resize(header_bytes + num_containers * sizeof(uint16_t), '\0');
        char* p = out.data();
        encode_fixed32_le(reinterpret_cast<uint8_t*>(p), cookie | ((num_containers - 1) << 16));
        p += sizeof(uint32_t) + run_bitset_bytes;
        for (uint32_t c = 0; c < num_containers; ++c) {
            encode_fixed16_le(reinterpret_cast<uint8_t*>(p), static_cast<uint16_t>(c));
            encode_fixed16_le(reinterpret_cast<uint8_t*>(p + 2), uint16_t {0});
            p += sizeof(uint32_t);
        }
        if (num_containers >= 4) {
            for (uint32_t c = 0; c < num_containers; ++c) {
                encode_fixed32_le(reinterpret_cast<uint8_t*>(p),
                                  static_cast<uint32_t>(header_bytes + c * sizeof(uint16_t)));
                p += sizeof(uint32_t);
            }
        }
        for (uint32_t c = 0; c < num_containers; ++c) {
            encode_fixed16_le(reinterpret_cast<uint8_t*>(p), uint16_t {1});
            p += sizeof(uint16_t);
        }
        return out;
    };

    // Case 1 (v1): Unoptimized 12346 bitmap whose size grows after runOptimize() (+6 bytes).
    {
        Roaring raw;
        for (uint32_t c = 0; c < 79; ++c) {
            raw.add((c << 16) + 1);
        }
        raw.add((79U << 16) + 1);
        raw.add((79U << 16) + 2);
        raw.add((79U << 16) + 3);

        Roaring optimized(raw);
        optimized.runOptimize();
        const size_t raw_portable_size = raw.getSizeInBytes(true);
        const size_t opt_portable_size = optimized.getSizeInBytes(true);
        ASSERT_GT(opt_portable_size, raw_portable_size);

        // BITMAP32
        std::string bm32(1 + raw_portable_size, '\0');
        bm32[0] = BitmapTypeCode::BITMAP32;
        ASSERT_EQ(raw.write(bm32.data() + 1, true), raw_portable_size);
        BitmapValue decoded32;
        EXPECT_EQ(decoded32.deserialize_with_size(bm32.data()), bm32.size());
        EXPECT_EQ(decoded32.cardinality(), 82);

        // Multi-key BITMAP64: raw unoptimized first group followed by second group.
        Roaring second;
        second.add(42);
        std::string bm64;
        bm64.push_back(BitmapTypeCode::BITMAP64);
        uint8_t varint_buf[10];
        auto* varint_end = encode_varint64(varint_buf, 2);
        bm64.append(reinterpret_cast<const char*>(varint_buf), varint_end - varint_buf);
        const size_t g0_off = bm64.size();
        bm64.resize(g0_off + sizeof(uint32_t) + raw_portable_size);
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64.data() + g0_off), 1);
        raw.write(bm64.data() + g0_off + sizeof(uint32_t), true);
        const size_t g1_off = bm64.size();
        bm64.resize(g1_off + sizeof(uint32_t) + second.getSizeInBytes(true));
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64.data() + g1_off), 2);
        second.write(bm64.data() + g1_off + sizeof(uint32_t), true);

        BitmapValue decoded64;
        EXPECT_EQ(decoded64.deserialize_with_size(bm64.data()), bm64.size());
        EXPECT_EQ(decoded64.cardinality(), 83);
        EXPECT_TRUE(decoded64.contains((uint64_t {2} << 32) + 42));

        // Multi-key BitmapIntersect without length prefix.
        std::string intersect_buf;
        intersect_buf.resize(sizeof(int32_t));
        detail::Helper::write_to(int32_t {2}, intersect_buf.data());
        for (auto& [k, payload] : std::vector<std::pair<int32_t, std::string>> {
                     {11, bm32}, {22, std::string(1, BitmapTypeCode::EMPTY)}}) {
            const size_t off = intersect_buf.size();
            intersect_buf.resize(off + sizeof(int32_t) + payload.size());
            char* w = detail::Helper::write_to(k, intersect_buf.data() + off);
            memcpy(w, payload.data(), payload.size());
        }
        BitmapIntersect<int32_t> intersect(intersect_buf.data());
        EXPECT_TRUE(intersect.has_same_keys([&]() {
            BitmapIntersect<int32_t> expected;
            expected.add_key(11);
            expected.add_key(22);
            return expected;
        }()));
        EXPECT_EQ(intersect.intersect_count(), 0);
    }

    // Case 2 (v1): Fixed SERIAL_COOKIE 12347 buffer with zero run containers (n=1 shorter, n=80 longer).
    for (uint32_t n : {1U, 80U}) {
        const std::string payload = encode_header_bitmap(12347U, n, true);
        std::string bm64;
        bm64.push_back(BitmapTypeCode::BITMAP64);
        uint8_t varint_buf[10];
        auto* varint_end = encode_varint64(varint_buf, 2);
        bm64.append(reinterpret_cast<const char*>(varint_buf), varint_end - varint_buf);
        const size_t g0_off = bm64.size();
        bm64.resize(g0_off + sizeof(uint32_t) + payload.size());
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64.data() + g0_off), 1);
        memcpy(bm64.data() + g0_off + sizeof(uint32_t), payload.data(), payload.size());

        Roaring tail;
        tail.add(77);
        const size_t g1_off = bm64.size();
        bm64.resize(g1_off + sizeof(uint32_t) + tail.getSizeInBytes(true));
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64.data() + g1_off), 5);
        tail.write(bm64.data() + g1_off + sizeof(uint32_t), true);

        BitmapValue decoded;
        EXPECT_EQ(decoded.deserialize_with_size(bm64.data()), bm64.size());
        EXPECT_EQ(decoded.cardinality(), n + 1);
        EXPECT_TRUE(decoded.contains((uint64_t {5} << 32) + 77));
    }

    // Case 3 (v2): Native tag=1 flat uint32 array where decoded getSizeInBytes(false) shrinks to tag=2.
    {
        Roaring raw;
        for (uint32_t c = 0; c < 78; ++c) {
            for (uint32_t v = 0; v < 4; ++v) {
                raw.add((c << 16) + v * 10);
            }
        }
        for (uint32_t v = 0; v < 9; ++v) {
            raw.add((78U << 16) + v * 10);
        }
        raw.add((79U << 16) + 1);
        raw.add((79U << 16) + 2);
        raw.add((79U << 16) + 3);
        ASSERT_EQ(raw.cardinality(), 324);

        Roaring optimized(raw);
        optimized.runOptimize();
        const size_t opt_v2_size = optimized.getSizeInBytes(false);
        const size_t unopt_v2_size = raw.getSizeInBytes(false);
        ASSERT_LT(unopt_v2_size, opt_v2_size);
        std::string opt_v2_bytes(opt_v2_size, '\0');
        ASSERT_EQ(optimized.write(opt_v2_bytes.data(), false), opt_v2_size);
        ASSERT_EQ(static_cast<uint8_t>(opt_v2_bytes[0]), 1);

        // BITMAP32_V2
        std::string bm32_v2(1 + opt_v2_size, '\0');
        bm32_v2[0] = BitmapTypeCode::BITMAP32_V2;
        memcpy(bm32_v2.data() + 1, opt_v2_bytes.data(), opt_v2_size);
        BitmapValue decoded32;
        EXPECT_EQ(decoded32.deserialize_with_size(bm32_v2.data()), bm32_v2.size());
        EXPECT_EQ(decoded32.cardinality(), 324);

        // BITMAP64_V2 multi-group
        Roaring tail;
        tail.add(10);
        std::string bm64_v2;
        bm64_v2.push_back(BitmapTypeCode::BITMAP64_V2);
        uint8_t varint_buf[10];
        auto* varint_end = encode_varint64(varint_buf, 2);
        bm64_v2.append(reinterpret_cast<const char*>(varint_buf), varint_end - varint_buf);
        const size_t g0_off = bm64_v2.size();
        bm64_v2.resize(g0_off + sizeof(uint32_t) + opt_v2_size);
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64_v2.data() + g0_off), 1);
        memcpy(bm64_v2.data() + g0_off + sizeof(uint32_t), opt_v2_bytes.data(), opt_v2_size);
        const size_t g1_off = bm64_v2.size();
        bm64_v2.resize(g1_off + sizeof(uint32_t) + tail.getSizeInBytes(false));
        encode_fixed32_le(reinterpret_cast<uint8_t*>(bm64_v2.data() + g1_off), 9);
        tail.write(bm64_v2.data() + g1_off + sizeof(uint32_t), false);

        BitmapValue decoded64;
        EXPECT_EQ(decoded64.deserialize_with_size(bm64_v2.data()), bm64_v2.size());
        EXPECT_EQ(decoded64.cardinality(), 325);
        EXPECT_TRUE(decoded64.contains((uint64_t {9} << 32) + 10));

        // Multi-key BitmapIntersect<std::string_view> (no length prefix)
        std::string sv_buf;
        sv_buf.resize(sizeof(int32_t));
        detail::Helper::write_to(int32_t {2}, sv_buf.data());
        for (const auto& [k, payload] : std::vector<std::pair<std::string, std::string>> {
                     {"first", bm32_v2}, {"second", [&]() {
                                              BitmapValue s(uint64_t {99});
                                              std::string b(s.getSizeInBytes(), '\0');
                                              s.write_to(b.data());
                                              return b;
                                          }()}}) {
            const size_t off = sv_buf.size();
            sv_buf.resize(off + detail::Helper::serialize_size(k) + payload.size());
            char* w = detail::Helper::write_to(k, sv_buf.data() + off);
            memcpy(w, payload.data(), payload.size());
        }
        BitmapIntersect<std::string_view> sv_intersect(sv_buf.data());
        BitmapIntersect<std::string_view> sv_expected;
        sv_expected.add_key("first");
        sv_expected.add_key("second");
        EXPECT_TRUE(sv_intersect.has_same_keys(sv_expected));
        EXPECT_EQ(sv_intersect.intersect_count(), 0);
    }

    // Case 4: Non-roaring BitmapTypeCode variants (EMPTY, SINGLE32, SINGLE64, SET, SET_V2).
    {
        test::set_config(config::enable_set_in_bitmap_value, true);

        std::vector<std::string> encoded_values;
        auto push_bm = [&](const BitmapValue& bm) {
            std::string b(bm.getSizeInBytes(), '\0');
            bm.write_to(b.data());
            encoded_values.push_back(std::move(b));
        };

        push_bm(BitmapValue());
        {
            BitmapValue s;
            s.add(123);
            std::string b(1 + sizeof(uint32_t), '\0');
            b[0] = BitmapTypeCode::SINGLE32;
            encode_fixed32_le(reinterpret_cast<uint8_t*>(b.data() + 1), 123U);
            encoded_values.push_back(b);
        }
        {
            std::string b(1 + sizeof(uint64_t), '\0');
            b[0] = BitmapTypeCode::SINGLE64;
            encode_fixed64_le(reinterpret_cast<uint8_t*>(b.data() + 1), (uint64_t {1} << 40) + 7);
            encoded_values.push_back(b);
        }
        {
            BitmapValue set_bm;
            set_bm.add(10);
            set_bm.add(20);
            push_bm(set_bm);
        }
        {
            std::string b(1 + sizeof(uint32_t) + 2 * sizeof(uint64_t), '\0');
            b[0] = BitmapTypeCode::SET_V2;
            encode_fixed32_le(reinterpret_cast<uint8_t*>(b.data() + 1), 2U);
            encode_fixed64_le(reinterpret_cast<uint8_t*>(b.data() + 5), 7ULL);
            encode_fixed64_le(reinterpret_cast<uint8_t*>(b.data() + 13), 9ULL);
            encoded_values.push_back(b);
        }

        std::string concatenated;
        for (const auto& part : encoded_values) {
            concatenated.append(part);
        }
        size_t cursor = 0;
        for (const auto& part : encoded_values) {
            BitmapValue bm;
            const size_t consumed = bm.deserialize_with_size(concatenated.data() + cursor);
            EXPECT_EQ(consumed, part.size());
            cursor += consumed;
        }
        EXPECT_EQ(cursor, concatenated.size());
    }
}

TEST(BitmapValueTest, deserialize_with_size_limit) {
    // Each prefix sits in its own heap buffer of exactly that length, so a read past
    // the limit touches unowned memory and ASAN reports it.
    auto check_truncated_prefixes = [](const std::string& encoded) {
        for (size_t len = 0; len < encoded.size(); ++len) {
            auto prefix = std::make_unique<char[]>(len > 0 ? len : 1);
            memcpy(prefix.get(), encoded.data(), len);
            BitmapValue decoded;
            EXPECT_FALSE(decoded.deserialize(prefix.get(), len)) << "len=" << len;
            EXPECT_TRUE(decoded.empty());
        }
    };

    auto check_round_trip = [&](const BitmapValue& bitmap) {
        size_t size = bitmap.getSizeInBytes();
        // Fill the tail with a SINGLE32 type byte so an over-read would parse it.
        std::string buf(size + 16, static_cast<char>(BitmapTypeCode::SINGLE32));
        bitmap.write_to(buf.data());

        BitmapValue decoded;
        EXPECT_TRUE(decoded.deserialize(buf.data(), size));
        EXPECT_EQ(decoded.cardinality(), bitmap.cardinality());
        EXPECT_EQ(decoded.to_string(), bitmap.to_string());

        // Bytes after a complete bitmap are ignored.
        BitmapValue with_tail;
        EXPECT_TRUE(with_tail.deserialize(buf.data(), size + 1));
        EXPECT_EQ(with_tail.to_string(), bitmap.to_string());
        check_truncated_prefixes(buf.substr(0, size));
    };

    {
        const char unknown_type[] = {9, 10, 11};
        BitmapValue decoded;
        EXPECT_FALSE(decoded.deserialize(unknown_type, sizeof(unknown_type)));
        EXPECT_TRUE(decoded.empty());
    }

    {
        // SET rejects duplicate values. The same payload with distinct values decodes.
        auto set_payload = [](uint64_t first, uint64_t second) {
            std::string payload(2 + 2 * sizeof(uint64_t), '\0');
            payload[0] = BitmapTypeCode::SET;
            payload[1] = 2;
            encode_fixed64_le(reinterpret_cast<uint8_t*>(payload.data() + 2), first);
            encode_fixed64_le(reinterpret_cast<uint8_t*>(payload.data() + 10), second);
            return payload;
        };
        BitmapValue decoded;
        const std::string duplicated = set_payload(7, 7);
        EXPECT_FALSE(decoded.deserialize(duplicated.data(), duplicated.size()));
        EXPECT_TRUE(decoded.empty());
        const std::string distinct = set_payload(7, 9);
        EXPECT_TRUE(decoded.deserialize(distinct.data(), distinct.size()));
        EXPECT_EQ(decoded.to_string(), "7,9");
    }

    {
        // The serializer never writes SET_V2, so build it by hand.
        std::string set_v2(1 + sizeof(uint32_t) + 2 * sizeof(uint64_t), '\0');
        set_v2[0] = BitmapTypeCode::SET_V2;
        encode_fixed32_le(reinterpret_cast<uint8_t*>(set_v2.data() + 1), 2U);
        encode_fixed64_le(reinterpret_cast<uint8_t*>(set_v2.data() + 5), 7ULL);
        encode_fixed64_le(reinterpret_cast<uint8_t*>(set_v2.data() + 13), (uint64_t(1) << 40));

        BitmapValue decoded;
        EXPECT_TRUE(decoded.deserialize(set_v2.data(), set_v2.size()));
        EXPECT_EQ(decoded.to_string(), "7,1099511627776");

        std::string with_trailing_byte = set_v2 + '\0';
        BitmapValue with_tail;
        EXPECT_TRUE(with_tail.deserialize(with_trailing_byte.data(), with_trailing_byte.size()));
        EXPECT_EQ(with_tail.to_string(), "7,1099511627776");
        check_truncated_prefixes(set_v2);
    }

    // 33 values: one more than the SET type threshold, so these become BITMAP.
    std::vector<uint64_t> bits32;
    std::vector<uint64_t> bits64;
    for (uint64_t i = 0; i < 33; ++i) {
        bits32.push_back(i);
        bits64.push_back(i + (uint64_t(1) << 32) * (i % 2));
    }

    for (bool enable_set : {false, true}) {
        test::set_config(config::enable_set_in_bitmap_value, enable_set);
        for (int16_t version : {int16_t(1), int16_t(2)}) {
            test::set_config(config::bitmap_serialize_version, version);
            check_round_trip(BitmapValue());
            check_round_trip(BitmapValue(52922226));
            check_round_trip(BitmapValue(uint64_t(1) << 40));
            check_round_trip(BitmapValue({787843, 213133, 45435}));
            check_round_trip(BitmapValue(bits32));
            check_round_trip(BitmapValue(bits64));
        }
    }
}

namespace bitmap_value_test_detail {

static void put_fixed16_le(std::string* dst, uint16_t val) {
    uint8_t buf[sizeof(val)];
    encode_fixed16_le(buf, val);
    dst->append(reinterpret_cast<char*>(buf), sizeof(buf));
}

// BITMAP32_V2 native tag=1: [type=12 | tag=1 | card | uint32[card]].
static std::string native_v2_flat_array(const std::vector<uint32_t>& values) {
    std::string payload(1, static_cast<char>(BitmapTypeCode::BITMAP32_V2));
    payload.push_back('\x01');
    put_fixed32_le(&payload, static_cast<uint32_t>(values.size()));
    for (uint32_t value : values) {
        put_fixed32_le(&payload, value);
    }
    return payload;
}

// The portable roaring layout without run containers: cookie, container count, a
// (key, cardinality - 1) pair and an offset per container, then each array container.
static std::string portable_roaring(
        const std::vector<std::pair<uint16_t, std::vector<uint16_t>>>& containers) {
    std::string out;
    put_fixed32_le(&out, roaring::internal::SERIAL_COOKIE_NO_RUNCONTAINER);
    put_fixed32_le(&out, static_cast<uint32_t>(containers.size()));
    for (const auto& [key, values] : containers) {
        put_fixed16_le(&out, key);
        put_fixed16_le(&out, static_cast<uint16_t>(values.size() - 1));
    }
    auto offset = static_cast<uint32_t>(out.size() + sizeof(uint32_t) * containers.size());
    for (const auto& container : containers) {
        put_fixed32_le(&out, offset);
        offset += static_cast<uint32_t>(sizeof(uint16_t) * container.second.size());
    }
    for (const auto& container : containers) {
        for (uint16_t value : container.second) {
            put_fixed16_le(&out, value);
        }
    }
    return out;
}

// One run container under key 0: cookie with the container count, the run-container
// bitmap, (key, cardinality - 1), then the run count and (start, length - 1) pairs. Fewer
// than four containers carry no offsets.
static std::string portable_run_roaring(uint32_t cardinality,
                                        const std::vector<std::pair<uint16_t, uint16_t>>& runs) {
    std::string out;
    put_fixed32_le(&out, roaring::internal::SERIAL_COOKIE);
    out.push_back('\x01');
    put_fixed16_le(&out, 0);
    put_fixed16_le(&out, static_cast<uint16_t>(cardinality - 1));
    put_fixed16_le(&out, static_cast<uint16_t>(runs.size()));
    for (const auto& [start, length] : runs) {
        put_fixed16_le(&out, start);
        put_fixed16_le(&out, length);
    }
    return out;
}

// One bitset container under key 0 whose header claims `cardinality` values while
// values 0 to bits - 1 are set.
static std::string portable_bitset_roaring(uint32_t cardinality, uint32_t bits) {
    std::string out;
    put_fixed32_le(&out, roaring::internal::SERIAL_COOKIE_NO_RUNCONTAINER);
    put_fixed32_le(&out, 1);
    put_fixed16_le(&out, 0);
    put_fixed16_le(&out, static_cast<uint16_t>(cardinality - 1));
    put_fixed32_le(&out, static_cast<uint32_t>(out.size() + sizeof(uint32_t)));
    std::vector<uint64_t> words(1024, 0);
    for (uint32_t v = 0; v < bits; ++v) {
        words[v / 64] |= uint64_t(1) << (v % 64);
    }
    for (uint64_t word : words) {
        put_fixed64_le(&out, word);
    }
    return out;
}

} // namespace bitmap_value_test_detail

TEST(BitmapValueTest, deserialize_with_size_limit_rejects_inconsistent_roaring) {
    using bitmap_value_test_detail::portable_roaring;
    auto decode = [](const std::string& payload, bool* ok) {
        BitmapValue decoded;
        *ok = decoded.deserialize(payload.data(), payload.size());
        return decoded.to_string();
    };
    auto bitmap32 = [](const std::string& portable) {
        return std::string(1, BitmapTypeCode::BITMAP32) + portable;
    };
    auto bitmap64 = [](const std::vector<std::pair<uint32_t, std::string>>& entries) {
        // The map size is a varint, and a varint below 128 is one byte.
        std::string out(1, BitmapTypeCode::BITMAP64);
        out.push_back(static_cast<char>(entries.size()));
        for (const auto& [key, portable] : entries) {
            put_fixed32_le(&out, key);
            out.append(portable);
        }
        return out;
    };
    bool ok = false;

    // Each rejected payload has every byte the layout asks for, and differs from the
    // accepted one only in a key or in the order of values.
    EXPECT_EQ(decode(bitmap32(portable_roaring({{0, {1}}, {1, {2}}})), &ok), "1,65538");
    EXPECT_TRUE(ok);
    EXPECT_EQ(decode(bitmap32(portable_roaring({{0, {1}}, {0, {2}}})), &ok), "");
    EXPECT_FALSE(ok);

    EXPECT_EQ(decode(bitmap32(portable_roaring({{0, {3, 5}}})), &ok), "3,5");
    EXPECT_TRUE(ok);
    EXPECT_EQ(decode(bitmap32(portable_roaring({{0, {5, 3}}})), &ok), "");
    EXPECT_FALSE(ok);

    const std::string one = portable_roaring({{0, {1}}});
    const std::string two = portable_roaring({{0, {2}}});
    EXPECT_EQ(decode(bitmap64({{0, one}, {1, two}}), &ok), "1,4294967298");
    EXPECT_TRUE(ok);
    EXPECT_EQ(decode(bitmap64({{0, one}, {0, two}}), &ok), "");
    EXPECT_FALSE(ok);
    // Distinct keys are accepted in either order. Signed order differs from unsigned
    // order only when a key is at least 2^31, which the next payload covers.
    EXPECT_EQ(decode(bitmap64({{1, one}, {0, two}}), &ok), "2,4294967297");
    EXPECT_TRUE(ok);

    // Java Roaring64Map writes high keys in signed order, so 2^64-1 (high key
    // 0xFFFFFFFF) comes before 0..31 (high key 0). Doris's Hive UDF emits that order.
    std::vector<uint16_t> low_values(32);
    for (uint16_t value = 0; value < low_values.size(); ++value) {
        low_values[value] = value;
    }
    BitmapValue hive;
    const std::string hive_payload =
            bitmap64({{0xFFFFFFFFu, portable_roaring({{0xFFFF, {0xFFFF}}})},
                      {0, portable_roaring({{0, low_values}})}});
    EXPECT_TRUE(hive.deserialize(hive_payload.data(), hive_payload.size()));
    EXPECT_EQ(hive.cardinality(), 33);
    EXPECT_NE(hive.to_string().find("18446744073709551615"), std::string::npos);
}

TEST(BitmapValueTest, deserialize_with_size_limit_checks_run_and_bitset_containers) {
    using bitmap_value_test_detail::portable_bitset_roaring;
    using bitmap_value_test_detail::portable_roaring;
    using bitmap_value_test_detail::portable_run_roaring;
    auto decode = [](const std::string& portable, bool* ok,
                     uint8_t type = BitmapTypeCode::BITMAP32) {
        std::string payload(1, static_cast<char>(type));
        if (type == BitmapTypeCode::BITMAP32_V2) {
            payload.push_back('\x02');
        }
        payload.append(portable);
        BitmapValue decoded;
        *ok = decoded.deserialize(payload.data(), payload.size());
        return decoded;
    };
    bool ok = false;

    EXPECT_EQ(decode(portable_run_roaring(2, {{1, 0}, {3, 0}}), &ok).to_string(), "1,3");
    EXPECT_TRUE(ok);
    EXPECT_EQ(decode(portable_run_roaring(5, {{1, 4}}), &ok).to_string(), "1,2,3,4,5");
    EXPECT_TRUE(ok);
    EXPECT_EQ(decode(portable_run_roaring(65536, {{0, 65535}}), &ok).cardinality(), 65536);
    EXPECT_TRUE(ok);

    // No runs, overlapping runs, runs out of order, a run past 65535, and runs that touch
    // instead of being one run, which writers such as CRoaring never emit.
    for (const auto& runs : std::vector<std::vector<std::pair<uint16_t, uint16_t>>> {
                 {}, {{1, 2}, {3, 0}}, {{5, 0}, {1, 0}}, {{65535, 1}}, {{1, 2}, {4, 1}}}) {
        EXPECT_TRUE(decode(portable_run_roaring(1, runs), &ok).empty());
        EXPECT_FALSE(ok);
    }

    // Cardinality mismatch is separate from the adjacent-run case below: the header
    // claims one member while the two singleton runs name two values.
    EXPECT_TRUE(decode(portable_run_roaring(1, {{65534, 0}, {65535, 0}}), &ok).empty());
    EXPECT_FALSE(ok);

    // Correctly counted adjacent pair. The portable format requires sorted,
    // non-overlapping runs. Compare the bounded and stored readers: bounded
    // deserialize currently fails CRoaring validate, while stored deserialize
    // skips that check and keeps both members.
    {
        std::string payload(1, static_cast<char>(BitmapTypeCode::BITMAP32));
        payload.append(portable_run_roaring(2, {{65534, 0}, {65535, 0}}));
        auto check_members = [](const BitmapValue& decoded) {
            EXPECT_FALSE(decoded.empty());
            EXPECT_EQ(decoded.cardinality(), 2);
            EXPECT_TRUE(decoded.contains(uint64_t {65534}));
            EXPECT_TRUE(decoded.contains(uint64_t {65535}));
        };

        BitmapValue bounded;
        EXPECT_FALSE(bounded.deserialize(payload.data(), payload.size()));
        EXPECT_TRUE(bounded.empty());

        BitmapValue stored;
        EXPECT_TRUE(stored.deserialize(payload.data()));
        check_members(stored);
    }

    EXPECT_EQ(decode(portable_bitset_roaring(4097, 4097), &ok).cardinality(), 4097);
    EXPECT_TRUE(ok);
    EXPECT_TRUE(decode(portable_bitset_roaring(4097, 4096), &ok).empty());
    EXPECT_FALSE(ok);

    // The V2 layout reads the same portable bytes after its tag.
    const uint8_t v2 = BitmapTypeCode::BITMAP32_V2;
    EXPECT_EQ(decode(portable_roaring({{0, {1}}, {1, {2}}}), &ok, v2).to_string(), "1,65538");
    EXPECT_TRUE(ok);
    EXPECT_TRUE(decode(portable_roaring({{0, {1}}, {0, {2}}}), &ok, v2).empty());
    EXPECT_FALSE(ok);
    EXPECT_TRUE(decode(portable_run_roaring(1, {}), &ok, v2).empty());
    EXPECT_FALSE(ok);
}

// The container checks on the bounded path must accept everything BitmapValue writes.
TEST(BitmapValueTest, deserialize_with_size_limit_accepts_written_containers) {
    std::vector<uint64_t> bits32;
    for (uint64_t i = 0; i < 10000; ++i) {
        bits32.push_back(i);             // a run container after runOptimize
        bits32.push_back(65536 + 2 * i); // a bitset container
    }
    for (uint64_t key = 2; key < 6; ++key) {
        bits32.push_back(key * 65536 + 7); // array containers, six containers in all
    }
    std::vector<uint64_t> bits64 = bits32;
    for (uint64_t value : bits32) {
        bits64.push_back(value + (uint64_t(1) << 32));
    }

    for (int16_t version : {int16_t(1), int16_t(2)}) {
        test::set_config(config::bitmap_serialize_version, version);
        for (const auto* bits : {&bits32, &bits64}) {
            BitmapValue bitmap(*bits);
            std::string buf(bitmap.getSizeInBytes(), '\0');
            bitmap.write_to(buf.data());
            BitmapValue decoded;
            EXPECT_TRUE(decoded.deserialize(buf.data(), buf.size())) << "version=" << version;
            EXPECT_EQ(decoded.cardinality(), bits->size());
            EXPECT_EQ(decoded.to_string(), bitmap.to_string());
        }
    }
}

TEST(BitmapValueTest, deserialize_with_size_limit_reports_allocation_failure) {
    using bitmap_value_test_detail::portable_roaring;
    const std::string payload =
            std::string(1, BitmapTypeCode::BITMAP32) + portable_roaring({{0, {1}}});
    const std::string truncated = payload.substr(0, payload.size() - 1);

    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Roaring64Map.read_roaring.alloc_failed");
    Defer cleanup {
            [] { DebugPoints::instance()->remove("Roaring64Map.read_roaring.alloc_failed"); }};

    BitmapValue decoded;
    try {
        static_cast<void>(decoded.deserialize(payload.data(), payload.size()));
        ADD_FAILURE() << "a well-formed payload that fails to load must throw";
    } catch (const Exception& e) {
        EXPECT_EQ(e.code(), ErrorCode::MEM_ALLOC_FAILED);
    }
    EXPECT_TRUE(decoded.empty());
    // A malformed payload stays a parse failure.
    EXPECT_FALSE(decoded.deserialize(truncated.data(), truncated.size()));
    // The unbounded reader, used for stored bitmaps, does not take this path.
    EXPECT_TRUE(decoded.deserialize(payload.data()));
    EXPECT_EQ(decoded.to_string(), "1");
}

TEST(BitmapValueTest, deserialize_with_size_limit_reports_copy_allocation_failure) {
    using bitmap_value_test_detail::portable_roaring;
    // The loaded bitmap is copied into the map. That copy allocates, and a failure
    // there is an allocation failure rather than a NULL row.
    const std::string payload =
            std::string(1, BitmapTypeCode::BITMAP32) + portable_roaring({{0, {1}}});

    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Roaring64Map.read.emplace_alloc_failed");
    Defer cleanup {
            [] { DebugPoints::instance()->remove("Roaring64Map.read.emplace_alloc_failed"); }};

    BitmapValue decoded;
    try {
        static_cast<void>(decoded.deserialize(payload.data(), payload.size()));
        ADD_FAILURE() << "a copy that fails to allocate must throw";
    } catch (const Exception& e) {
        EXPECT_EQ(e.code(), ErrorCode::MEM_ALLOC_FAILED);
    }
    EXPECT_TRUE(decoded.empty());
    EXPECT_TRUE(decoded.deserialize(payload.data()));
    EXPECT_EQ(decoded.to_string(), "1");
}

TEST(BitmapValueTest, deserialize_normalizes_empty_payloads_to_empty_type) {
    using bitmap_value_test_detail::portable_roaring;

    const std::string empty_set = {static_cast<char>(BitmapTypeCode::SET), '\0'};

    std::string empty_set_v2(1 + sizeof(uint32_t), '\0');
    empty_set_v2[0] = BitmapTypeCode::SET_V2;

    const std::string empty_bitmap64 = {static_cast<char>(BitmapTypeCode::BITMAP64), '\0'};

    const std::string empty_bitmap32 =
            std::string(1, BitmapTypeCode::BITMAP32) + portable_roaring({});

    std::string empty_bitmap32_v2_flat(1 + 1 + sizeof(uint32_t), '\0');
    empty_bitmap32_v2_flat[0] = BitmapTypeCode::BITMAP32_V2;
    empty_bitmap32_v2_flat[1] = '\x01'; // native flat-array tag with card=0

    const std::vector<std::string> payloads = {
            empty_set, empty_set_v2, empty_bitmap64, empty_bitmap32, empty_bitmap32_v2_flat,
    };

    for (bool enable_set : {false, true}) {
        test::set_config(config::enable_set_in_bitmap_value, enable_set);
        for (const std::string& payload : payloads) {
            BitmapValue bounded;
            ASSERT_TRUE(bounded.deserialize(payload.data(), payload.size()));
            EXPECT_TRUE(bounded.empty());
            EXPECT_EQ(bounded.cardinality(), 0);
            EXPECT_EQ(bounded.get_type_code(), BitmapTypeCode::EMPTY);
            bool min_empty = false;
            bool max_empty = false;
            EXPECT_EQ(bounded.min(&min_empty), 0);
            EXPECT_EQ(bounded.max(&max_empty), 0);
            EXPECT_TRUE(min_empty);
            EXPECT_TRUE(max_empty);

            // Re-serializing must produce the canonical 1-byte EMPTY encoding.
            EXPECT_EQ(bounded.getSizeInBytes(), 1);
            char out = '\x7f';
            bounded.write_to(&out);
            EXPECT_EQ(out, static_cast<char>(BitmapTypeCode::EMPTY));

            // deserialize_with_size must still report the original payload byte count.
            BitmapValue sized;
            EXPECT_EQ(sized.deserialize_with_size(payload.data()), payload.size());
            EXPECT_TRUE(sized.empty());
            EXPECT_EQ(sized.get_type_code(), BitmapTypeCode::EMPTY);
        }
    }
}

TEST(BitmapValueTest, deserialize_with_size_limit_rejects_duplicate_high_key_before_reading) {
    using bitmap_value_test_detail::portable_roaring;

    // Build a BITMAP64_V2 payload with two entries:
    //   1) key=0, native tag=1 (flat array of 1 value), which does not hit the portable
    //      read_roaring debug point;
    //   2) key=second_key, native tag=2 (portable roaring), which hits
    //      Roaring64Map.read_roaring.alloc_failed if read_roaring is reached.
    auto make_bitmap64_v2 = [](uint32_t second_key) {
        std::string out(1, BitmapTypeCode::BITMAP64_V2);
        out.push_back('\x02'); // varint map_size = 2
        put_fixed32_le(&out, 0);
        out.push_back('\x01'); // tag=1 flat array
        put_fixed32_le(&out, 1);
        put_fixed32_le(&out, 42);
        put_fixed32_le(&out, second_key);
        out.push_back('\x02'); // tag=2 portable
        out.append(portable_roaring({{0, {7}}}));
        return out;
    };

    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Roaring64Map.read_roaring.alloc_failed");
    Defer cleanup {
            [] { DebugPoints::instance()->remove("Roaring64Map.read_roaring.alloc_failed"); }};

    // Duplicate key=0 must fail fast as malformed input before calling read_roaring.
    const std::string dup_payload = make_bitmap64_v2(0);
    BitmapValue decoded;
    EXPECT_FALSE(decoded.deserialize(dup_payload.data(), dup_payload.size()));
    EXPECT_TRUE(decoded.empty());

    // Control: distinct key=1 reaches read_roaring and reports MEM_ALLOC_FAILED.
    const std::string distinct_payload = make_bitmap64_v2(1);
    try {
        static_cast<void>(decoded.deserialize(distinct_payload.data(), distinct_payload.size()));
        ADD_FAILURE()
                << "distinct second key must reach read_roaring and report allocation failure";
    } catch (const Exception& e) {
        EXPECT_EQ(e.code(), ErrorCode::MEM_ALLOC_FAILED);
    }
    EXPECT_TRUE(decoded.empty());
}

TEST(BitmapValueTest, deserialize_with_size_limit_set_and_large_set_v2_boundaries) {
    // Bounded SET rejects count > SET_TYPE_THRESHOLD (32) as malformed input rather than throwing.
    for (uint8_t bad_count : {uint8_t(33), uint8_t(255)}) {
        std::string payload(2 + sizeof(uint64_t) * bad_count, '\0');
        payload[0] = BitmapTypeCode::SET;
        payload[1] = static_cast<char>(bad_count);
        BitmapValue decoded;
        EXPECT_FALSE(decoded.deserialize(payload.data(), payload.size()))
                << "count=" << static_cast<int>(bad_count);
        EXPECT_TRUE(decoded.empty());
    }

    // SET_V2 with size > SET_TYPE_THRESHOLD takes the BITMAP allocation path.
    constexpr uint32_t kLargeSize = 33;
    std::string large_set_v2(1 + sizeof(uint32_t) + kLargeSize * sizeof(uint64_t), '\0');
    large_set_v2[0] = BitmapTypeCode::SET_V2;
    encode_fixed32_le(reinterpret_cast<uint8_t*>(large_set_v2.data() + 1), kLargeSize);
    for (uint32_t i = 0; i < kLargeSize; ++i) {
        encode_fixed64_le(
                reinterpret_cast<uint8_t*>(large_set_v2.data() + 5 + i * sizeof(uint64_t)),
                uint64_t(i) + (uint64_t(1) << 33));
    }

    BitmapValue decoded;
    EXPECT_TRUE(decoded.deserialize(large_set_v2.data(), large_set_v2.size()));
    EXPECT_EQ(decoded.cardinality(), kLargeSize);
    EXPECT_TRUE(decoded.contains(uint64_t(1) << 33));
    EXPECT_TRUE(decoded.contains(uint64_t(32) + (uint64_t(1) << 33)));

    // Unique SET_V2 values need not be sorted. The bounded reader sorts in place
    // to find duplicates, then addMany still has to keep every member.
    std::string unsorted_set_v2 = large_set_v2;
    for (uint32_t i = 0; i < kLargeSize; ++i) {
        encode_fixed64_le(
                reinterpret_cast<uint8_t*>(unsorted_set_v2.data() + 5 + i * sizeof(uint64_t)),
                uint64_t(kLargeSize - 1 - i) + (uint64_t(1) << 33));
    }
    BitmapValue unsorted;
    EXPECT_TRUE(unsorted.deserialize(unsorted_set_v2.data(), unsorted_set_v2.size()));
    EXPECT_EQ(unsorted.cardinality(), kLargeSize);
    EXPECT_TRUE(unsorted.contains(uint64_t(1) << 33));
    EXPECT_TRUE(unsorted.contains(uint64_t(32) + (uint64_t(1) << 33)));

    // Truncated by 1 byte must be rejected.
    BitmapValue truncated;
    EXPECT_FALSE(truncated.deserialize(large_set_v2.data(), large_set_v2.size() - 1));
    EXPECT_TRUE(truncated.empty());
}

TEST(BitmapValueTest, deserialize_with_size_limit_rejects_negative_and_oversized_portable_count) {
    // CRoaring v2.1.2's ra_portable_deserialize_size checks size > (1 << 16) on a signed
    // int32_t without checking size < 0. Negative counts (0x80000000 / INT32_MIN, 0xFFFFFFFF / -1)
    // and out-of-range counts (> 65536) must be rejected as malformed input rather than
    // throwing MEM_ALLOC_FAILED or causing UB.
    const std::vector<uint32_t> bad_counts = {0x80000000U, 0xFFFFFFFFU, (1U << 16) + 1};
    for (uint32_t bad_count : bad_counts) {
        std::string b32(1, BitmapTypeCode::BITMAP32);
        put_fixed32_le(&b32, roaring::internal::SERIAL_COOKIE_NO_RUNCONTAINER);
        put_fixed32_le(&b32, bad_count);

        BitmapValue decoded;
        EXPECT_FALSE(decoded.deserialize(b32.data(), b32.size())) << "BITMAP32 count=" << bad_count;
        EXPECT_TRUE(decoded.empty());

        std::string b32_v2(1, BitmapTypeCode::BITMAP32_V2);
        b32_v2.push_back('\x02'); // native portable tag
        put_fixed32_le(&b32_v2, roaring::internal::SERIAL_COOKIE_NO_RUNCONTAINER);
        put_fixed32_le(&b32_v2, bad_count);

        EXPECT_FALSE(decoded.deserialize(b32_v2.data(), b32_v2.size()))
                << "BITMAP32_V2 count=" << bad_count;
        EXPECT_TRUE(decoded.empty());
    }
}

TEST(BitmapValueTest, deserialize_with_size_limit_rejects_overflowing_roaring64_varint) {
    using bitmap_value_test_detail::portable_roaring;

    // A 10-byte varint64 whose final byte is > 1 overflows uint64_t because
    // decode_varint64_ptr shifts it left by 63 bits. Bounded deserialization must reject
    // these payloads rather than silently truncating map_size to 0 or 1.
    const std::string overflow_zero(9, '\x80');
    const std::string overflow_one = std::string(1, '\x81') + std::string(8, '\x80');

    for (char type_code : {BitmapTypeCode::BITMAP64, BitmapTypeCode::BITMAP64_V2}) {
        std::string payload_zero(1, type_code);
        payload_zero.append(overflow_zero);
        payload_zero.push_back('\x02'); // decodes as 0 if bits 1..6 are dropped

        BitmapValue decoded;
        EXPECT_FALSE(decoded.deserialize(payload_zero.data(), payload_zero.size()));
        EXPECT_TRUE(decoded.empty());

        std::string payload_one(1, type_code);
        payload_one.append(overflow_one);
        payload_one.push_back('\x02'); // decodes as 1 if bits 1..6 are dropped
        put_fixed32_le(&payload_one, 0);
        if (type_code == BitmapTypeCode::BITMAP64_V2) {
            payload_one.push_back('\x02');
        }
        payload_one.append(portable_roaring({{0, {1}}}));

        EXPECT_FALSE(decoded.deserialize(payload_one.data(), payload_one.size()));
        EXPECT_TRUE(decoded.empty());
    }
}

TEST(BitmapValueTest, deserialize_unbounded_truncated_roaring64_varint_fails) {
    // BITMAP64 followed by ten 0x80 bytes: the map-size varint never terminates.
    // Bounded decode is a bad row. Stored columns use deserialize(src) and ignore
    // false, so that path throws INTERNAL_ERROR and leaves the value empty.
    for (char type_code : {BitmapTypeCode::BITMAP64, BitmapTypeCode::BITMAP64_V2}) {
        std::string payload(1, type_code);
        payload.append(10, static_cast<char>(0x80));

        BitmapValue bounded;
        bounded.add(1);
        EXPECT_FALSE(bounded.deserialize(payload.data(), payload.size()))
                << "type=" << static_cast<int>(type_code);
        EXPECT_TRUE(bounded.empty());

        BitmapValue stored;
        stored.add(1);
        try {
            static_cast<void>(stored.deserialize(payload.data()));
            ADD_FAILURE() << "unbounded decode of a non-terminating map size must throw";
        } catch (const Exception& e) {
            EXPECT_EQ(e.code(), ErrorCode::INTERNAL_ERROR) << e.to_string();
        }
        EXPECT_TRUE(stored.empty()) << "type=" << static_cast<int>(type_code);
    }
}

TEST(BitmapValueTest, deserialize_with_size_limit_rejects_invalid_native_v2_header) {
    // Unknown native V2 serialization tags (anything other than 1 or 2) must be rejected.
    for (uint8_t bad_tag : {uint8_t(0), uint8_t(3), uint8_t(255)}) {
        std::string payload(1, BitmapTypeCode::BITMAP32_V2);
        payload.push_back(static_cast<char>(bad_tag));
        put_fixed32_le(&payload, 0);
        BitmapValue decoded;
        EXPECT_FALSE(decoded.deserialize(payload.data(), payload.size()))
                << "tag=" << static_cast<int>(bad_tag);
        EXPECT_TRUE(decoded.empty());
    }

    // Native V2 tag=1 (flat array) with card exceeding available bytes, including UINT32_MAX,
    // must be rejected without integer overflow.
    for (uint32_t bad_card : {uint32_t(1), uint32_t(100), std::numeric_limits<uint32_t>::max()}) {
        std::string payload(1, BitmapTypeCode::BITMAP32_V2);
        payload.push_back('\x01');
        put_fixed32_le(&payload, bad_card);
        BitmapValue decoded;
        EXPECT_FALSE(decoded.deserialize(payload.data(), payload.size())) << "card=" << bad_card;
        EXPECT_TRUE(decoded.empty());
    }
}

TEST(BitmapValueTest, deserialize_native_v2_flat_array_keeps_duplicate_and_unsorted_values) {
    using bitmap_value_test_detail::native_v2_flat_array;

    // CRoaring 2.1.2 native tag=1 inserts each uint32 with add_bulk. Duplicate and
    // unsorted arrays therefore load as a unique sorted set. Bounded deserialize
    // checks the payload length and skips roaring_bitmap_internal_validate on this
    // tag; stored deserialize uses the same unbounded native reader.
    auto check = [](const std::vector<uint32_t>& payload_values,
                    const std::vector<uint64_t>& expected) {
        const std::string payload = native_v2_flat_array(payload_values);

        BitmapValue bounded;
        ASSERT_TRUE(bounded.deserialize(payload.data(), payload.size()));
        check_bitmap_values(bounded, expected);
        EXPECT_EQ(bounded.cardinality(), expected.size());

        BitmapValue stored;
        ASSERT_TRUE(stored.deserialize(payload.data()));
        check_bitmap_values(stored, expected);
        EXPECT_EQ(stored.cardinality(), expected.size());
        EXPECT_EQ(bounded.to_string(), stored.to_string());
    };

    check({7, 9}, {7, 9});
    check({7, 7}, {7});
    check({9, 7}, {7, 9});
    check({65536, 7}, {7, 65536});
}

TEST(BitmapValueTest, roaring64map_read_rejects_invalid_type_code) {
    for (char bad_type : {static_cast<char>(BitmapTypeCode::EMPTY),
                          static_cast<char>(BitmapTypeCode::SINGLE32), static_cast<char>(9)}) {
        std::string payload(1, bad_type);
        payload.push_back('\x00');
        EXPECT_THROW(static_cast<void>(detail::Roaring64Map::read(payload.data(), nullptr,
                                                                  payload.size(), true)),
                     std::runtime_error);
    }
}

TEST(BitmapValueTest, deserialize_with_size_limit_bitmap64_copy_allocation_failure) {
    using bitmap_value_test_detail::portable_roaring;

    // Multi-entry BITMAP64 exercising the map loop's insert_loaded allocation failure path.
    std::string payload(1, BitmapTypeCode::BITMAP64);
    payload.push_back('\x02'); // varint map_size = 2
    put_fixed32_le(&payload, 0);
    payload.append(portable_roaring({{0, {1}}}));
    put_fixed32_le(&payload, 1);
    payload.append(portable_roaring({{0, {2}}}));

    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Roaring64Map.read.emplace_alloc_failed");
    Defer cleanup {
            [] { DebugPoints::instance()->remove("Roaring64Map.read.emplace_alloc_failed"); }};

    BitmapValue decoded;
    decoded.add(99);
    try {
        static_cast<void>(decoded.deserialize(payload.data(), payload.size()));
        ADD_FAILURE() << "a BITMAP64 copy that fails to allocate must throw";
    } catch (const Exception& e) {
        EXPECT_EQ(e.code(), ErrorCode::MEM_ALLOC_FAILED);
    }
    EXPECT_TRUE(decoded.empty());
}

TEST(BitmapValueTest, roaring64map_read_reports_bad_alloc_on_bounded_path) {
    using bitmap_value_test_detail::portable_roaring;

    const std::string b32_payload =
            std::string(1, BitmapTypeCode::BITMAP32) + portable_roaring({{0, {1}}});
    std::string b64_payload(1, BitmapTypeCode::BITMAP64);
    b64_payload.push_back('\x01'); // varint map_size = 1
    put_fixed32_le(&b64_payload, 1);
    b64_payload.append(portable_roaring({{0, {2}}}));

    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Roaring64Map.read.emplace_bad_alloc");
    Defer cleanup {[] { DebugPoints::instance()->remove("Roaring64Map.read.emplace_bad_alloc"); }};

    const std::vector<std::string> payloads = {b32_payload, b64_payload};
    for (const std::string& payload : payloads) {
        // Direct bounded Roaring64Map::read must translate std::bad_alloc into MEM_ALLOC_FAILED.
        try {
            static_cast<void>(
                    detail::Roaring64Map::read(payload.data(), nullptr, payload.size(), true));
            ADD_FAILURE() << "bounded Roaring64Map::read must report MEM_ALLOC_FAILED";
        } catch (const Exception& e) {
            EXPECT_EQ(e.code(), ErrorCode::MEM_ALLOC_FAILED);
        }

        // Unbounded Roaring64Map::read keeps propagating std::bad_alloc unchanged.
        EXPECT_THROW(static_cast<void>(detail::Roaring64Map::read(payload.data())), std::bad_alloc);

        // BitmapValue::deserialize(src, size) resets to EMPTY and propagates MEM_ALLOC_FAILED.
        BitmapValue decoded;
        decoded.add(99);
        try {
            static_cast<void>(decoded.deserialize(payload.data(), payload.size()));
            ADD_FAILURE() << "bounded deserialize must report MEM_ALLOC_FAILED";
        } catch (const Exception& e) {
            EXPECT_EQ(e.code(), ErrorCode::MEM_ALLOC_FAILED);
        }
        EXPECT_TRUE(decoded.empty());
    }
}

TEST(BitmapValueTest, deserialize_with_size_rejects_null_src) {
    // Only the sized reader accepts a null pointer as a malformed row. The unbounded
    // deserialize(src) used for stored columns must still fault on a null pointer,
    // because column deserialization ignores the bool and would otherwise keep EMPTY.
    BitmapValue decoded;
    decoded.add(1);
    EXPECT_FALSE(decoded.deserialize(nullptr, 0));
    EXPECT_TRUE(decoded.empty());
    EXPECT_FALSE(decoded.deserialize(nullptr, 4));
    EXPECT_TRUE(decoded.empty());
}

TEST(BitmapValueTest, deserialize_with_size_max_stays_bounded) {
    using bitmap_value_test_detail::portable_roaring;

    // deserialize(src, size) always uses the bounded reader, including when size is SIZE_MAX.
    // A SET count above SET_TYPE_THRESHOLD must return false instead of throwing INTERNAL_ERROR.
    constexpr uint8_t bad_count = 33;
    std::string set_payload(2 + sizeof(uint64_t) * bad_count, '\0');
    set_payload[0] = BitmapTypeCode::SET;
    set_payload[1] = static_cast<char>(bad_count);

    BitmapValue decoded;
    EXPECT_FALSE(decoded.deserialize(set_payload.data(), std::numeric_limits<size_t>::max()));
    EXPECT_TRUE(decoded.empty());

    const char unknown_type[] = {9};
    EXPECT_FALSE(decoded.deserialize(unknown_type, std::numeric_limits<size_t>::max()));
    EXPECT_TRUE(decoded.empty());

    // SIZE_MAX must still validate roaring contents (duplicate container key / duplicate
    // high key), not fall back to the unbounded stored-bitmap path.
    const std::string dup_container =
            std::string(1, BitmapTypeCode::BITMAP32) + portable_roaring({{0, {1}}, {0, {2}}});
    EXPECT_FALSE(decoded.deserialize(dup_container.data(), std::numeric_limits<size_t>::max()));
    EXPECT_TRUE(decoded.empty());

    const std::string one = portable_roaring({{0, {1}}});
    const std::string two = portable_roaring({{0, {2}}});
    std::string dup_high_key(1, BitmapTypeCode::BITMAP64);
    dup_high_key.push_back('\x02');
    put_fixed32_le(&dup_high_key, 0);
    dup_high_key.append(one);
    put_fixed32_le(&dup_high_key, 0);
    dup_high_key.append(two);
    EXPECT_FALSE(decoded.deserialize(dup_high_key.data(), std::numeric_limits<size_t>::max()));
    EXPECT_TRUE(decoded.empty());
}

TEST(BitmapValueTest, roaring64map_three_arg_read_defaults_strict_for_finite_bound) {
    using bitmap_value_test_detail::portable_roaring;

    // Three-arg read(buf, bytes_read, max_bytes) enables strict when max_bytes is finite.
    const std::string one = portable_roaring({{0, {1}}});
    const std::string two = portable_roaring({{0, {2}}});
    std::string dup_high_key(1, BitmapTypeCode::BITMAP64);
    dup_high_key.push_back('\x02');
    put_fixed32_le(&dup_high_key, 0);
    dup_high_key.append(one);
    put_fixed32_le(&dup_high_key, 0);
    dup_high_key.append(two);

    EXPECT_THROW(static_cast<void>(detail::Roaring64Map::read(dup_high_key.data(), nullptr,
                                                              dup_high_key.size())),
                 std::runtime_error);

    const std::string bad_portable =
            std::string(1, BitmapTypeCode::BITMAP32) + portable_roaring({{0, {5, 3}}});
    EXPECT_THROW(static_cast<void>(detail::Roaring64Map::read(bad_portable.data(), nullptr,
                                                              bad_portable.size())),
                 std::runtime_error);

    // Unbounded one-arg read keeps propagating std::bad_alloc (not MEM_ALLOC_FAILED).
    test::set_config(config::enable_debug_points, true);
    DebugPoints::instance()->add("Roaring64Map.read.emplace_bad_alloc");
    Defer cleanup {[] { DebugPoints::instance()->remove("Roaring64Map.read.emplace_bad_alloc"); }};
    const std::string ok_payload =
            std::string(1, BitmapTypeCode::BITMAP32) + portable_roaring({{0, {1}}});
    EXPECT_THROW(static_cast<void>(detail::Roaring64Map::read(ok_payload.data())), std::bad_alloc);
}

TEST(BitmapValueTest, deserialize_with_size_limit_rejects_huge_map_size_without_entries) {
    // A syntactically valid 10-byte varint for UINT64_MAX (nine 0xFF bytes + 0x01) must not
    // spin for 2^64 iterations. With no map entries after the varint, the first key read
    // fails immediately as truncated input.
    for (char type_code : {static_cast<char>(BitmapTypeCode::BITMAP64),
                           static_cast<char>(BitmapTypeCode::BITMAP64_V2)}) {
        std::string payload(1, type_code);
        payload.append(9, static_cast<char>(0xFF));
        payload.push_back(static_cast<char>(0x01));

        BitmapValue decoded;
        EXPECT_FALSE(decoded.deserialize(payload.data(), payload.size()))
                << "type=" << static_cast<int>(type_code);
        EXPECT_TRUE(decoded.empty());
    }
}

TEST(BitmapValueTest, deserialize_with_size_limit_rejects_duplicate_set_v2) {
    auto set_v2 = [](const std::vector<uint64_t>& values) {
        std::string payload(1 + sizeof(uint32_t) + values.size() * sizeof(uint64_t), '\0');
        payload[0] = BitmapTypeCode::SET_V2;
        encode_fixed32_le(reinterpret_cast<uint8_t*>(payload.data() + 1),
                          static_cast<uint32_t>(values.size()));
        for (size_t i = 0; i < values.size(); ++i) {
            encode_fixed64_le(reinterpret_cast<uint8_t*>(payload.data() + 5 + i * sizeof(uint64_t)),
                              values[i]);
        }
        return payload;
    };

    // Two copies of 7, and 33 values whose last repeats the first so the bitmap path
    // (size > 32, or enable_set_in_bitmap_value off) sees a duplicate too.
    const std::string pair = set_v2({7, 7});
    std::vector<uint64_t> large(33);
    for (uint32_t i = 0; i < 32; ++i) {
        large[i] = i;
    }
    large[32] = 0;
    const std::string large_dup = set_v2(large);

    for (bool enable_set : {false, true}) {
        test::set_config(config::enable_set_in_bitmap_value, enable_set);
        BitmapValue bounded;
        EXPECT_FALSE(bounded.deserialize(pair.data(), pair.size())) << "enable_set=" << enable_set;
        EXPECT_TRUE(bounded.empty());
        EXPECT_FALSE(bounded.deserialize(large_dup.data(), large_dup.size()))
                << "enable_set=" << enable_set;
        EXPECT_TRUE(bounded.empty());

        // The stored-column reader still merges duplicates.
        BitmapValue stored;
        EXPECT_TRUE(stored.deserialize(pair.data()));
        EXPECT_EQ(stored.cardinality(), 1);
        EXPECT_TRUE(stored.contains(7));
        EXPECT_TRUE(stored.deserialize(large_dup.data()));
        EXPECT_EQ(stored.cardinality(), 32);
        EXPECT_TRUE(stored.contains(0));
        EXPECT_TRUE(stored.contains(31));
    }
}

TEST(BitmapValueTest, deserialize_unbounded_keeps_inconsistent_roaring) {
    using bitmap_value_test_detail::portable_roaring;

    auto check = [](const std::string& payload, const std::string& stored_values) {
        BitmapValue bounded;
        EXPECT_FALSE(bounded.deserialize(payload.data(), payload.size()));
        EXPECT_TRUE(bounded.empty());

        // Stored BITMAP columns call deserialize(src) and skip the strict checks, so a
        // payload this reader already accepted must still load. Duplicate container keys
        // stay as CRoaring left them; a repeated 64-bit map key keeps the first roaring.
        BitmapValue stored;
        EXPECT_TRUE(stored.deserialize(payload.data()));
        EXPECT_EQ(stored.to_string(), stored_values);
    };

    check(std::string(1, BitmapTypeCode::BITMAP32) + portable_roaring({{0, {1}}, {0, {2}}}), "1,2");
    check(std::string(1, BitmapTypeCode::BITMAP32) + portable_roaring({{0, {5, 3}}}), "5,3");

    const std::string one = portable_roaring({{0, {1}}});
    const std::string two = portable_roaring({{0, {2}}});
    std::string dup_high_key(1, BitmapTypeCode::BITMAP64);
    dup_high_key.push_back('\x02');
    put_fixed32_le(&dup_high_key, 0);
    dup_high_key.append(one);
    put_fixed32_le(&dup_high_key, 0);
    dup_high_key.append(two);
    check(dup_high_key, "1");
}
} // namespace doris
