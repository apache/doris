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
#include <vector>

#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "exec/common/agg_utils.h"

namespace doris {
namespace {

using StringMethod = MethodStringNoCache<BucketedStringHashMap>;

TEST(BucketedStringKeyTest, ShortKeysIgnoreAdjacentBytes) {
    auto column = ColumnString::create();
    column->insert_data("a", 1);
    column->insert_data("a\0", 2);
    column->insert_data("b", 1);
    column->insert_data("a", 1);

    StringMethod method;
    method.init_serialized_keys({column.get()}, 4);
    EXPECT_EQ(method.keys[0], method.keys[3]);
    EXPECT_EQ(method.hash_values[0], method.hash_values[3]);
    // On CRC hardware zero padding makes "a" and "a\0" collide.
    EXPECT_FALSE(method.keys[0] == method.keys[1]);
    auto collision = method.keys[2];
    collision.hash = method.keys[0].hash;
    EXPECT_EQ(BucketedStringKey::Hash()(collision), method.keys[0].hash);
    EXPECT_FALSE(collision == method.keys[0]);
}

TEST(BucketedStringKeyTest, BinaryEqualityWithHashCollisions) {
    EXPECT_EQ(BucketedStringKey(), BucketedStringKey());
    for (uint32_t len = 0; len <= 257; ++len) {
        std::string lhs(len + 1, '\0');
        std::string rhs(len + 3, '\0');
        const BucketedStringKey a(reinterpret_cast<const uint8_t*>(lhs.data() + 1), len);
        BucketedStringKey b(reinterpret_cast<const uint8_t*>(rhs.data() + 3), len);
        ASSERT_EQ(a, b);
        ++b.hash;
        EXPECT_FALSE(a == b);
        b.hash = a.hash;
        ++b.size;
        EXPECT_FALSE(a == b);
        b.size = len;
        // Hold the hash constant to exercise full comparisons at every byte offset.
        for (uint32_t i = 0; i < len; ++i) {
            rhs[i + 3] = 'x';
            ASSERT_FALSE(a == b) << "length " << len << " offset " << i;
            rhs[i + 3] = '\0';
        }
    }
}

TEST(BucketedStringKeyTest, PersistGrowMergeAndOutput) {
    std::vector<std::string> values {"", "a", std::string("a\0", 2), std::string("a\0b", 3)};
    for (size_t i = 2; i <= 140; ++i) {
        values.emplace_back(i, 'x');
    }
    auto column = ColumnString::create();
    for (const auto& value : values) {
        column->insert_data(value.data(), value.size());
    }

    Arena arena;
    StringMethod method;
    const auto rows = static_cast<uint32_t>(values.size());
    method.init_serialized_keys({column.get()}, rows);
    auto& src = *method.hash_table;
    for (uint32_t i = 0; i < rows; ++i) {
        auto& key = method.keys[i];
        if (key.size >= 8) {
            EXPECT_EQ(key.hash, static_cast<uint32_t>(StringRefHash()(StringRef(values[i]))));
        }
        BucketedStringHashMap::LookupResult it;
        src.lazy_emplace(key, it, method.hash_values[i],
                         [&](const auto& ctor, auto& k, auto& origin) {
                             StringMethod::try_presis_key_and_origin(k, origin, arena);
                             ctor(k, nullptr);
                         });
    }
    ASSERT_EQ(src.size(), rows);
    column->clear();
    column->insert_data(std::string(1024, 'z').data(), 1024);

    BucketedStringHashMap dst;
    src.for_each([&](const auto& key, auto&) {
        BucketedStringHashMap::LookupResult it;
        bool inserted = false;
        dst.emplace(key, it, inserted);
        EXPECT_TRUE(inserted);
    });
    for (uint32_t i = 0; i < rows; ++i) {
        auto* it = dst.find(method.keys[i], method.hash_values[i]);
        ASSERT_NE(it, nullptr);
        method.output_keys.push_back(it->first);
    }
    MutableColumns output;
    output.emplace_back(ColumnString::create());
    method.insert_keys_into_columns(method.output_keys, output, rows);
    ASSERT_EQ(output[0]->size(), rows);
    for (uint32_t i = 0; i < rows; ++i) {
        EXPECT_EQ(output[0]->get_data_at(i), StringRef(values[i]));
    }
}

TEST(BucketedStringKeyTest, NullableKeyKeepsNullSeparateFromEmpty) {
    using Method = MethodSingleNullableColumn<MethodStringNoCache<NullableBucketedStringHashMap>>;
    auto column = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
    column->insert_default();
    column->insert_data("", 0);
    ColumnRawPtrs columns {column.get()};
    Method method;
    Method::State state(columns);
    method.init_serialized_keys(columns, 2);
    auto& table = *method.hash_table;
    for (size_t row = 0; row < 2; ++row) {
        state.lazy_emplace_key(
                table, row, method.keys[row], method.hash_values[row],
                [](const auto& ctor, auto& key, auto&) { ctor(key, nullptr); },
                [](auto& mapped) { mapped = nullptr; });
    }
    EXPECT_TRUE(table.has_null_key_data());
    EXPECT_EQ(table.size(), 2);
    EXPECT_NE(table.find(method.keys[1]), nullptr);
}
} // namespace
} // namespace doris
