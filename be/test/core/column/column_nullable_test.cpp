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

#include "core/column/column_nullable.h"

#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <random>
#include <thread>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_decimal.h"
#include "core/column/column_nullable_test.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/column/common_column_test.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "core/types.h"
#include "exec/sort/hybrid_sorter.h"
#include "testutil/column_helper.h"
#include "util/hash_util.hpp"

namespace doris {

namespace {
void check_nullable_limit(const ColumnNullable& col, bool reverse, int hint,
                          bool expect_partial_sort) {
    IColumn::Permutation expected;
    CommonColumnTest::stable_get_column_permutation(col, !reverse, 0, hint, expected);
    for (size_t limit : {1, 4, 5, 8, 60, 64, 65}) {
        SCOPED_TRACE(testing::Message()
                     << "reverse=" << reverse << " hint=" << hint << " limit=" << limit);
        HybridSorter sorter(true);
        IColumn::Permutation actual;
        col.get_permutation(reverse, limit, hint, sorter, actual);
        ASSERT_EQ(col.size(), actual.size());
        std::vector<bool> seen(col.size());
        for (auto row : actual) {
            ASSERT_LT(row, col.size());
            ASSERT_FALSE(seen[row]);
            seen[row] = true;
        }
        for (size_t i = 0; i < std::min(limit, col.size()); ++i) {
            EXPECT_EQ(0, col.compare_at(actual[i], expected[i], col, hint));
        }
        // Int32 partial_sort bypasses HybridSorter for prefixes up to rows / 8.
        if (limit == 4) {
            EXPECT_EQ(expect_partial_sort ? 0 : 1, sorter.block_cnt);
        }
    }
}
} // namespace

TEST(ColumnNullableTest, NestedPartialSortEligibility) {
    auto ints = ColumnInt32::create(64, 0);
    EXPECT_FALSE(ints->can_use_partial_sort(0));
    EXPECT_TRUE(ints->can_use_partial_sort(8));
    EXPECT_FALSE(ints->can_use_partial_sort(9));

    auto decimals = ColumnDecimal64::create(64, 2);
    EXPECT_TRUE(decimals->can_use_partial_sort(7));
    EXPECT_FALSE(decimals->can_use_partial_sort(8));
    decimals->resize(65);
    EXPECT_TRUE(decimals->can_use_partial_sort(8));

    auto binary = ColumnVarbinary::create(64);
    EXPECT_FALSE(binary->can_use_partial_sort(1));
}

TEST(ColumnNullableTest, PermutationWithLimit) {
    constexpr size_t rows = 64;
    // Hide both extremes behind NULLs so a naive partial sort loses candidates in either direction.
    for (size_t nulls_per_end : {0, 2, 32}) {
        SCOPED_TRACE(nulls_per_end);
        auto values = ColumnInt32::create();
        auto nulls = ColumnUInt8::create();
        for (size_t i = 0; i < rows; ++i) {
            const auto value = (i * 17) % rows;
            values->insert_value(static_cast<Int32>(value));
            nulls->insert_value(value < nulls_per_end || value >= rows - nulls_per_end);
        }
        auto col = ColumnNullable::create(std::move(values), std::move(nulls));
        for (bool reverse : {false, true}) {
            for (int hint : {-1, 1}) {
                check_nullable_limit(*col, reverse, hint, nulls_per_end < rows / 2);
            }
        }
    }
}

TEST(ColumnNullableTest, ReverseOrderedLimitKeepsFullSorter) {
    auto values = ColumnInt32::create();
    values->insert_range_of_integer(0, 64);
    auto col = ColumnNullable::create(std::move(values), ColumnUInt8::create(64, 0));
    HybridSorter sorter(true);
    IColumn::Permutation perm;
    col->get_permutation(true, 4, -1, sorter, perm);
    EXPECT_EQ(1, sorter.block_cnt);
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_EQ(63 - i, perm[i]);
    }
}

TEST(ColumnNullableTest, LeadingOutlierKeepsFullSorter) {
    // After the leading zero, every new row would replace the heap root.
    auto values = ColumnInt32::create();
    values->insert_value(0);
    for (int i = 255; i > 0; --i) {
        values->insert_value(i);
    }
    auto col = ColumnNullable::create(std::move(values), ColumnUInt8::create(256, 0));
    check_nullable_limit(*col, false, 1, /*expect_partial_sort=*/false);
}

TEST(ColumnNullableTest, OrderedRunsKeepFullSorter) {
    // Five descending runs whose ranges increase from one run to the next.
    auto values = ColumnInt32::create();
    for (int start = 0; start < 320; start += 64) {
        for (int i = 63; i >= 0; --i) {
            values->insert_value(start + i);
        }
    }
    auto col = ColumnNullable::create(std::move(values), ColumnUInt8::create(320, 0));
    check_nullable_limit(*col, false, 1, /*expect_partial_sort=*/false);
}

TEST(ColumnNullableTest, RandomKeysUsePartialSort) {
    // Also exercise the case where only the last two windows are mixed.
    for (int ordered_rows : {0, 128}) {
        SCOPED_TRACE(ordered_rows);
        auto values = ColumnInt32::create();
        std::mt19937 rng(71987);
        for (int i = 0; i < 256; ++i) {
            values->insert_value(i < ordered_rows ? i : static_cast<Int32>(rng() % 1024));
        }
        auto col = ColumnNullable::create(std::move(values), ColumnUInt8::create(256, 0));
        check_nullable_limit(*col, false, 1, /*expect_partial_sort=*/true);
    }
}

TEST(ColumnNullableTest, NullTest) {
    ColumnNullable::MutablePtr null_col = create_column_nullable<TYPE_BIGINT>(500, true);
    EXPECT_TRUE(null_col->has_null());

    ColumnNullable::MutablePtr dst_col = ColumnNullable::create(
            create_nested_column<TYPE_BIGINT>(10), ColumnUInt8::create(10, 0));
    EXPECT_FALSE(dst_col->has_null());

    ColumnInt64::MutablePtr source_col = ColumnInt64::create();
    source_col->insert_range_of_integer(0, 100);

    dst_col->insert(Field());
    EXPECT_TRUE(dst_col->has_null());
    dst_col->clear();
    EXPECT_FALSE(dst_col->has_null());
    dst_col->insert_range_from(
            *ColumnNullable::create(std::move(source_col), ColumnUInt8::create(100, 0)), 5, 5);
    EXPECT_FALSE(dst_col->has_null());

    dst_col->clear();
    EXPECT_FALSE(dst_col->has_null());
    dst_col->insert_many_defaults(10);
    EXPECT_TRUE(dst_col->has_null());

    dst_col->clear();
    EXPECT_FALSE(dst_col->has_null());
    dst_col->insert_from(*null_col, 100);
    EXPECT_TRUE(dst_col->has_null());

    auto tmp_col = ColumnNullable::create(create_nested_column<TYPE_BIGINT>(10),
                                          ColumnUInt8::create(10, 1));

    dst_col->clear();
    EXPECT_FALSE(dst_col->has_null());
    dst_col->insert_from(*tmp_col, 9);
    EXPECT_TRUE(dst_col->has_null());

    dst_col->clear();
    EXPECT_FALSE(dst_col->has_null());
    dst_col->insert_range_from(*tmp_col, 0, 3);
    EXPECT_TRUE(dst_col->has_null());

    dst_col->clear();
    EXPECT_FALSE(dst_col->has_null());
    dst_col->insert_from(*tmp_col, 9);
    EXPECT_TRUE(dst_col->has_null());
}

TEST(ColumnNullableTest, CreateRejectsMismatchedNestedAndNullMapSizes) {
    EXPECT_THROW(
            {
                auto nullable = ColumnNullable::create(create_nested_column<TYPE_BIGINT>(100),
                                                       ColumnUInt8::create(10, 0));
            },
            doris::Exception);
}

TEST(ColumnNullableTest, PredicateTest) {
    auto nullable_pred = ColumnNullable::create(ColumnDate::create(), ColumnUInt8::create());
    nullable_pred->insert_many_defaults(3);
    EXPECT_TRUE(nullable_pred->has_null());
    nullable_pred->insert_many_defaults(10);
    EXPECT_TRUE(nullable_pred->has_null());

    nullable_pred->clear();
    EXPECT_FALSE(nullable_pred->has_null());
    nullable_pred->insert_many_defaults(10);
    EXPECT_TRUE(nullable_pred->has_null()); // now it have 10 nulls

    auto null_dst = ColumnNullable::create(ColumnDate::create(), ColumnUInt8::create());
    EXPECT_FALSE(null_dst->has_null());

    uint16_t selector[] = {5, 8}; // both null
    const IColumn& nullable_src = *nullable_pred;
    EXPECT_EQ(nullable_src.filter_by_selector(selector, 2, null_dst.get()), Status::OK());
    // filter_by_selector must announce to update has_null to make below right.
    EXPECT_TRUE(null_dst->has_null());
}

TEST(ColumnNullableTest, SharedCreatePreservesImmutableSubcolumns) {
    auto nested_mut = ColumnInt64::create();
    nested_mut->insert_value(10);
    ColumnPtr nested = std::move(nested_mut);
    ColumnPtr nested_alias = nested;

    auto null_map_mut = ColumnUInt8::create();
    null_map_mut->insert_value(0);
    ColumnPtr null_map = std::move(null_map_mut);
    ColumnPtr null_map_alias = null_map;

    auto nullable = ColumnNullable::create(nested, null_map);
    const auto& nullable_ref = *nullable;
    EXPECT_EQ(nullable_ref.get_nested_column_ptr().get(), nested_alias.get());
    EXPECT_EQ(nullable_ref.get_null_map_column_ptr().get(), null_map_alias.get());
    EXPECT_EQ(nested_alias->size(), 1);
    EXPECT_EQ(null_map_alias->size(), 1);
    EXPECT_FALSE(nullable->is_exclusive());

    nested.reset();
    nested_alias.reset();
    null_map.reset();
    null_map_alias.reset();
    EXPECT_TRUE(nullable->is_exclusive());
}

TEST(ColumnNullableTest, UpdateCrc32cBatchKeepsBlockInsertable) {
    auto nested = ColumnInt32::create();
    nested->insert_value(1);
    nested->insert_value(2);
    nested->insert_value(3);
    nested->insert_value(4);

    auto null_map = ColumnUInt8::create();
    null_map->insert_value(0);
    null_map->insert_value(1);
    null_map->insert_value(0);
    null_map->insert_value(1);

    ColumnPtr nullable = ColumnNullable::create(std::move(nested), std::move(null_map));
    const auto& nullable_ref = assert_cast<const ColumnNullable&>(*nullable);
    const auto* nested_before_hash = nullable_ref.get_nested_column_ptr().get();

    auto nullable_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    Block block({ColumnWithTypeAndName(nullable, nullable_type, "v")});
    ASSERT_TRUE(block.check_type_and_column().ok());

    std::vector<uint32_t> hashes(block.rows(), 0);
    nullable->update_crc32c_batch(hashes.data(), nullptr);

    ASSERT_TRUE(block.check_type_and_column().ok());

    const auto& nullable_after_hash =
            assert_cast<const ColumnNullable&>(*block.get_by_position(0).column);
    EXPECT_EQ(nullable_after_hash.get_nested_column_ptr().get(), nested_before_hash);

    auto dst_block = block.clone_empty();
    auto mutable_block = MutableBlock::create_unique(std::move(dst_block));
    std::vector<uint32_t> indices = {0, 1, 2, 3};
    ASSERT_TRUE(
            mutable_block->add_rows(&block, indices.data(), indices.data() + indices.size()).ok());
    EXPECT_EQ(mutable_block->rows(), block.rows());
}

TEST(ColumnNullableTest, UpdateCrc32cBatchDoesNotMutateSharedNestedColumn) {
    auto nested_mut = ColumnInt32::create();
    nested_mut->insert_value(10);
    nested_mut->insert_value(20);
    nested_mut->insert_value(30);
    nested_mut->insert_value(40);
    ColumnPtr nested = std::move(nested_mut);
    ColumnPtr nested_alias = nested;

    auto null_map_mut = ColumnUInt8::create();
    null_map_mut->insert_value(0);
    null_map_mut->insert_value(1);
    null_map_mut->insert_value(0);
    null_map_mut->insert_value(1);
    ColumnPtr null_map = std::move(null_map_mut);

    ColumnPtr nullable = ColumnNullable::create(nested, null_map);
    const auto& nullable_ref = assert_cast<const ColumnNullable&>(*nullable);
    EXPECT_EQ(nullable_ref.get_nested_column_ptr().get(), nested_alias.get());

    auto expected_nested = nested->clone_resized(nested->size());
    expected_nested->replace_column_null_data(
            assert_cast<const ColumnUInt8&>(*null_map).get_data().data());
    std::vector<uint32_t> expected_hashes(nullable->size(), 0);
    expected_nested->update_crc32c_batch(expected_hashes.data(), nullptr);

    std::vector<uint32_t> hashes(nullable->size(), 0);
    nullable->update_crc32c_batch(hashes.data(), nullptr);
    EXPECT_EQ(hashes, expected_hashes);

    const auto& nullable_after_hash = assert_cast<const ColumnNullable&>(*nullable);
    EXPECT_EQ(nullable_after_hash.get_nested_column_ptr().get(), nested_alias.get());
    EXPECT_EQ(assert_cast<const ColumnInt32&>(*nested_alias).get_data()[1], 20);
    EXPECT_EQ(
            assert_cast<const ColumnInt32&>(nullable_after_hash.get_nested_column()).get_data()[1],
            20);

    auto nullable_type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>());
    Block block({ColumnWithTypeAndName(nullable, nullable_type, "v")});
    ASSERT_TRUE(block.check_type_and_column().ok());

    auto dst_block = block.clone_empty();
    auto mutable_block = MutableBlock::create_unique(std::move(dst_block));
    std::vector<uint32_t> indices = {3, 2, 1, 0};
    ASSERT_TRUE(
            mutable_block->add_rows(&block, indices.data(), indices.data() + indices.size()).ok());
    EXPECT_EQ(mutable_block->rows(), block.rows());
}

TEST(ColumnNullableTest, ApplyNullMapAfterMutateLeavesSharedSourceUnchanged) {
    auto nested_mut = ColumnString::create();
    nested_mut->insert_data("-", 1);
    nested_mut->insert_data("-", 1);
    nested_mut->insert_data("2628", 4);
    ColumnPtr nested = std::move(nested_mut);

    auto null_map_mut = ColumnUInt8::create();
    null_map_mut->insert_value(0);
    null_map_mut->insert_value(0);
    null_map_mut->insert_value(0);
    ColumnPtr null_map = std::move(null_map_mut);

    ColumnPtr src = ColumnNullable::create(nested, null_map);
    ColumnPtr held = src; // second owner, as if() holds arg_else.column alongside the block's copy

    auto cond = ColumnUInt8::create();
    cond->insert_value(1);
    cond->insert_value(1);
    cond->insert_value(0);

    // mirrors if(cond, NULL, nullable_col): mutate() the shared column, then OR in the null map
    auto mutated = (*std::move(held)).mutate();
    assert_cast<ColumnNullable&>(*mutated).apply_null_map(*cond);

    EXPECT_FALSE(assert_cast<const ColumnNullable&>(*src).has_null());
    EXPECT_TRUE(assert_cast<const ColumnNullable&>(*mutated).has_null());
}

TEST(ColumnNullableTest, UpdateCrc32cBatchHashesNullAsNestedDefaultForWideType) {
    auto nested_mut = ColumnInt64::create();
    nested_mut->insert_value(10);
    nested_mut->insert_value(20);
    nested_mut->insert_value(30);
    nested_mut->insert_value(40);
    ColumnPtr nested = std::move(nested_mut);

    auto null_map_mut = ColumnUInt8::create();
    null_map_mut->insert_value(0);
    null_map_mut->insert_value(1);
    null_map_mut->insert_value(0);
    null_map_mut->insert_value(1);
    ColumnPtr null_map = std::move(null_map_mut);

    ColumnPtr nullable = ColumnNullable::create(nested, null_map);

    auto expected_nested = nested->clone_resized(nested->size());
    expected_nested->replace_column_null_data(
            assert_cast<const ColumnUInt8&>(*null_map).get_data().data());
    constexpr uint32_t seed = 0xDEADBEEF;
    std::vector<uint32_t> expected_hashes(nullable->size(), seed);
    expected_nested->update_crc32c_batch(expected_hashes.data(), nullptr);

    std::vector<uint32_t> hashes(nullable->size(), seed);
    nullable->update_crc32c_batch(hashes.data(), nullptr);

    EXPECT_EQ(hashes, expected_hashes);
    EXPECT_NE(hashes[1], HashUtil::crc32c_null(seed));
    EXPECT_NE(hashes[3], HashUtil::crc32c_null(seed));
}

TEST(ColumnNullableTest, UpdateCrc32cBatchHashesNullAsDecimalDefault) {
    auto nested_mut = ColumnDecimal64::create(0, 2);
    nested_mut->insert_value(Decimal64(1010));
    nested_mut->insert_value(Decimal64(2020));
    nested_mut->insert_value(Decimal64(3030));
    nested_mut->insert_value(Decimal64(4040));
    ColumnPtr nested = std::move(nested_mut);

    auto null_map_mut = ColumnUInt8::create();
    null_map_mut->insert_value(0);
    null_map_mut->insert_value(1);
    null_map_mut->insert_value(0);
    null_map_mut->insert_value(1);
    ColumnPtr null_map = std::move(null_map_mut);

    ColumnPtr nullable = ColumnNullable::create(nested, null_map);

    auto expected_nested = nested->clone_resized(nested->size());
    expected_nested->replace_column_null_data(
            assert_cast<const ColumnUInt8&>(*null_map).get_data().data());
    constexpr uint32_t seed = 0xDEADBEEF;
    std::vector<uint32_t> expected_hashes(nullable->size(), seed);
    expected_nested->update_crc32c_batch(expected_hashes.data(), nullptr);

    std::vector<uint32_t> hashes(nullable->size(), seed);
    nullable->update_crc32c_batch(hashes.data(), nullptr);

    EXPECT_EQ(hashes, expected_hashes);
    EXPECT_NE(hashes[1], HashUtil::crc32c_null(seed));
    EXPECT_NE(hashes[3], HashUtil::crc32c_null(seed));
}

TEST(ColumnNullableTest, ConcurrentUpdateCrc32cBatchAndInsertIndicesFrom) {
    constexpr int rows = 4096;
    constexpr int hash_threads = 4;
    constexpr int insert_threads = 4;
    constexpr int iterations = 2000;

    auto nested = ColumnInt32::create();
    auto null_map = ColumnUInt8::create();
    for (int i = 0; i < rows; ++i) {
        nested->insert_value(i);
        null_map->insert_value(i % 3 == 0);
    }

    ColumnPtr nullable = ColumnNullable::create(std::move(nested), std::move(null_map));
    std::vector<uint32_t> indices(rows);
    for (uint32_t i = 0; i < rows; ++i) {
        indices[i] = rows - i - 1;
    }

    std::atomic<bool> start = false;
    std::atomic<bool> stop = false;
    std::atomic<int> failures = 0;
    std::vector<std::thread> threads;

    for (int t = 0; t < hash_threads; ++t) {
        threads.emplace_back([&] {
            while (!start.load(std::memory_order_acquire)) {
            }
            std::vector<uint32_t> hashes(rows);
            for (int i = 0; i < iterations && !stop.load(std::memory_order_relaxed); ++i) {
                std::ranges::fill(hashes, 0);
                nullable->update_crc32c_batch(hashes.data(), nullptr);
            }
        });
    }

    for (int t = 0; t < insert_threads; ++t) {
        threads.emplace_back([&] {
            while (!start.load(std::memory_order_acquire)) {
            }
            for (int i = 0; i < iterations && !stop.load(std::memory_order_relaxed); ++i) {
                auto dst = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
                try {
                    dst->insert_indices_from(*nullable, indices.data(), indices.data() + rows);
                    if (dst->size() != rows) {
                        failures.fetch_add(1, std::memory_order_relaxed);
                        stop.store(true, std::memory_order_relaxed);
                    }
                } catch (...) {
                    failures.fetch_add(1, std::memory_order_relaxed);
                    stop.store(true, std::memory_order_relaxed);
                }
            }
        });
    }

    start.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(failures.load(std::memory_order_relaxed), 0);
}

TEST(ColumnNullableTest, append_data_by_selector) {
    auto srt_column = ColumnHelper::create_nullable_column<DataTypeInt64>(
            {1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
            {true, false, true, false, false, false, true, false, false, false});

    IColumn::Selector selector = {0, 2, 4, 6, 8};

    IColumn::MutablePtr dst_column =
            ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());

    srt_column->append_data_by_selector(dst_column, selector);

    auto expected_column = ColumnHelper::create_nullable_column<DataTypeInt64>(
            {1, 3, 5, 7, 9}, {true, true, false, true, false});

    EXPECT_TRUE(ColumnHelper::column_equal(std::move(dst_column), expected_column));
}

// The null bits come back offset to row_pos, so a batch reads its own rows' flags from
// index 0; a column that is not Nullable has none.
TEST(ColumnNullableTest, PeelNullableOffsetsTheNullBitsToTheBatch) {
    auto values = ColumnInt32::create();
    values->insert_value(1);
    values->insert_value(2);
    values->insert_value(3);
    auto nulls = ColumnUInt8::create();
    nulls->insert_value(0);
    nulls->insert_value(1);
    nulls->insert_value(0);
    const auto nullable = ColumnNullable::create(std::move(values), std::move(nulls));

    const uint8_t* null_map = nullptr;
    const IColumn& peeled = peel_nullable(*nullable, 1, &null_map);
    EXPECT_EQ(&peeled, &nullable->get_nested_column());
    ASSERT_NE(null_map, nullptr);
    EXPECT_EQ(null_map[0], 1);
    EXPECT_EQ(null_map[1], 0);

    auto plain = ColumnInt32::create();
    plain->insert_value(1);
    EXPECT_EQ(&peel_nullable(*plain, 0, &null_map), plain.get());
    EXPECT_EQ(null_map, nullptr);
}

// A Const over a Nullable is not a ColumnNullable, so without the check it would come back as
// itself, with no null bits for its NULL row.
TEST(ColumnNullableTest, PeelNullableRejectsAConstColumn) {
    auto values = ColumnInt32::create();
    values->insert_value(0);
    auto nulls = ColumnUInt8::create();
    nulls->insert_value(1);
    const auto constant =
            ColumnConst::create(ColumnNullable::create(std::move(values), std::move(nulls)), 3);

    const uint8_t* null_map = nullptr;
#ifndef NDEBUG
    EXPECT_DEATH(peel_nullable(*constant, 0, &null_map), "Check failed: !is_column_const");
#else
    EXPECT_THROW(peel_nullable(*constant, 0, &null_map), doris::Exception);
#endif
}

TEST(ColumnNullableTest, XxHashUsesOneBasedPositionRelativeToRange) {
    auto column = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
    auto zero = Field::create_field<TYPE_INT>(0);
    auto seven = Field::create_field<TYPE_INT>(7);
    for (const auto& value : {Field(), seven, seven, Field(), Field(), seven, zero, seven}) {
        column->insert(value);
    }

    auto hash_range = [&](size_t start) {
        uint64_t hash = 42;
        column->update_xxHash_with_value(start, start + 2, hash, nullptr);
        return hash;
    };

    EXPECT_EQ(hash_range(0), hash_range(4));
    EXPECT_NE(hash_range(0), hash_range(2));
    EXPECT_NE(hash_range(0), hash_range(6));
}

} // namespace doris
