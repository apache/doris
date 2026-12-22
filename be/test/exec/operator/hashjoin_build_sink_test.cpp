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

#include "exec/operator/hashjoin_build_sink.h"

#include <gen_cpp/DataSinks_types.h>
#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/PlanNodes_types.h>
#include <gen_cpp/Types_types.h>
#include <gmock/gmock-actions.h>
#include <gmock/gmock-function-mocker.h>
#include <gmock/gmock-spec-builders.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <array>
#include <limits>
#include <memory>
#include <string>
#include <variant>
#include <vector>

#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/column/column_string.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/string_ref.h"
#include "exec/common/asof_grouping.h"
#include "exec/operator/hash_join_test_helper.h"
#include "exec/operator/operator.h"
#include "exec/pipeline/pipeline_task.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {

class HashJoinBuildSinkTest : public testing::Test {
public:
    void SetUp() override { _helper.SetUp(); }
    void TearDown() override { _helper.TearDown(); }

    template <typename Func>
    void run_test_block(Func test_block) {
        auto testing_join_ops = {TJoinOp::INNER_JOIN,
                                 TJoinOp::LEFT_OUTER_JOIN,
                                 TJoinOp::RIGHT_OUTER_JOIN,
                                 TJoinOp::FULL_OUTER_JOIN,
                                 TJoinOp::LEFT_SEMI_JOIN,
                                 TJoinOp::RIGHT_SEMI_JOIN,
                                 TJoinOp::LEFT_ANTI_JOIN,
                                 TJoinOp::RIGHT_ANTI_JOIN,
                                 TJoinOp::NULL_AWARE_LEFT_ANTI_JOIN,
                                 TJoinOp::NULL_AWARE_LEFT_SEMI_JOIN};
        auto testing_key_types = {
                TPrimitiveType::BOOLEAN,    TPrimitiveType::TINYINT,    TPrimitiveType::SMALLINT,
                TPrimitiveType::INT,        TPrimitiveType::BIGINT,     TPrimitiveType::FLOAT,
                TPrimitiveType::DOUBLE,     TPrimitiveType::DATE,       TPrimitiveType::DATETIME,
                TPrimitiveType::BINARY,     TPrimitiveType::CHAR,       TPrimitiveType::LARGEINT,
                TPrimitiveType::VARCHAR,    TPrimitiveType::DECIMALV2,  TPrimitiveType::STRING,
                TPrimitiveType::DATEV2,     TPrimitiveType::DATETIMEV2, TPrimitiveType::TIMEV2,
                TPrimitiveType::DECIMAL32,  TPrimitiveType::DECIMAL64,  TPrimitiveType::DECIMAL128I,
                TPrimitiveType::DECIMAL256, TPrimitiveType::IPV4,       TPrimitiveType::IPV6};

        for (const auto& op_type : testing_join_ops) {
            for (const auto key_type : testing_key_types) {
                for (auto left_nullable : {true, false}) {
                    for (auto right_nullable : {true, false}) {
                        test_block(op_type, {key_type}, {left_nullable}, {right_nullable});
                    }
                }

                for (const auto key_type2 : testing_key_types) {
                    for (auto left_nullable : {true, false}) {
                        for (auto right_nullable : {true, false}) {
                            test_block(op_type, {key_type, key_type2},
                                       {left_nullable, right_nullable},
                                       {right_nullable, left_nullable});
                        }
                    }
                }
            }
        }
    }

protected:
    HashJoinTestHelper _helper;
};

class MockAsofBuildExpr : public VExpr {
public:
    explicit MockAsofBuildExpr(DataTypePtr type)
            : VExpr(std::move(type), TExprNodeType::FUNCTION_CALL) {}

    const std::string& expr_name() const override { return _name; }

    MOCK_METHOD(Status, execute_column_impl,
                (VExprContext*, const Block*, const Selector*, size_t, ColumnPtr&),
                (const, override));

private:
    const std::string _name = "asof_key";
};

TEST_F(HashJoinBuildSinkTest, ReserveAsofIndexAtBuildEos) {
    auto* state = _helper.runtime_state.get();
    const size_t rows = state->batch_size();
    const size_t heads = hash_join_table_calc_bucket_size(rows) * sizeof(uint32_t);
    for (const auto op :
         {TJoinOp::INNER_JOIN, TJoinOp::ASOF_LEFT_INNER_JOIN, TJoinOp::ASOF_LEFT_OUTER_JOIN}) {
        auto node = _helper.create_test_plan_node(op, {TPrimitiveType::INT}, {false}, {false});
        auto [probe, sink] = _helper.create_operators(node);
        auto shared = HashJoinSharedState::create_shared();
        HashJoinBuildSinkLocalState local(sink.get(), state);
        local._shared_state = shared.get();
        EXPECT_EQ(local.get_reserve_mem_size(state, false), 0);
        if (op == TJoinOp::INNER_JOIN) {
            EXPECT_EQ(local.get_reserve_mem_size(state, true), heads + rows * sizeof(uint32_t));
            continue;
        }
        auto time_expr =
                std::make_shared<MockAsofBuildExpr>(std::make_shared<DataTypeDateTimeV2>());
        sink->_asof_build_side_expr = std::make_shared<VExprContext>(time_expr);
        EXPECT_GE(local.get_reserve_mem_size(state, true), heads + rows * 28);
        local._should_build_hash_table = false;
        EXPECT_EQ(local.get_reserve_mem_size(state, true), 0);
    }
}

TEST_F(HashJoinBuildSinkTest, ReserveAsofIndexSkipsOnlyTheMockRow) {
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN, {TPrimitiveType::INT},
                                              {false}, {false});
    auto [probe, sink] = _helper.create_operators(node);
    sink->_build_expr_ctxs.push_back(std::make_shared<VExprContext>(
            VSlotRef::create_shared(0, 0, -1, std::make_shared<DataTypeInt32>(), "region")));
    sink->_asof_build_side_expr = std::make_shared<VExprContext>(
            VSlotRef::create_shared(1, 1, -1, std::make_shared<DataTypeDateTimeV2>(), "time"));
    constexpr size_t rows = 1U << 18;
    std::vector<int32_t> keys(rows, 1000000000);
    keys[0] = 0;
    MutableBlock block(ColumnHelper::create_block<DataTypeInt32>(keys));
    const auto materialized = sink->get_asof_reserve_mem_size(block, rows, std::array {0});
    EXPECT_GE(materialized, rows * 28);
    EXPECT_LT(materialized, rows * sizeof(AsofIndexGroup<uint64_t>));
    // For a recovered partition, the zero is a real key and widens the range.
    EXPECT_GT(sink->get_asof_reserve_mem_size(block, rows), materialized);
}

TEST_F(HashJoinBuildSinkTest, ReuseCachedBuildKeyBoundsAcrossReserveAndDirectMapping) {
    auto* state = _helper.runtime_state.get();

    // Case 1: reservation caches prefix bounds, retry reuses them without rescanning,
    // and _hash_table_init extends only over rows appended by the final block.
    {
        auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN,
                                                  {TPrimitiveType::INT}, {false}, {false});
        auto [probe, sink] = _helper.create_operators(node);
        auto key_expr = std::make_shared<VExprContext>(
                VSlotRef::create_shared(0, 0, -1, std::make_shared<DataTypeInt32>(), "region"));
        sink->_build_expr_ctxs.push_back(key_expr);
        sink->_serialize_null_into_key.push_back(false);
        sink->_asof_build_side_expr = std::make_shared<VExprContext>(
                VSlotRef::create_shared(1, 1, -1, std::make_shared<DataTypeDateTimeV2>(), "time"));

        auto shared = HashJoinSharedState::create_shared();
        shared->hash_table_variant_vector.push_back(std::make_shared<JoinDataVariants>());
        shared->build_exprs_size = 1;
        HashJoinBuildSinkLocalState local(sink.get(), state);
        local._shared_state = shared.get();
        local._build_expr_ctxs = sink->_build_expr_ctxs;
        local._build_col_ids = {0};

        // Row 0 is the mock row (0); rows [1, 5) are compact keys [1000, 1010].
        local._build_side_mutable_block = MutableBlock(
                ColumnHelper::create_block<DataTypeInt32>({0, 1000, 1005, 1010, 1002}));
        const size_t first_reserve = local.get_reserve_mem_size(state, true);
        ASSERT_TRUE(std::holds_alternative<PrimaryKeyBounds<UInt32>>(local._build_key_bounds));
        const auto& cached = std::get<PrimaryKeyBounds<UInt32>>(local._build_key_bounds);
        EXPECT_EQ(cached.scanned_rows, 5U);
        EXPECT_EQ(cached.min_key, 1000U);
        EXPECT_EQ(cached.max_key, 1010U);

        // Poison an already-scanned row to prove retries and _hash_table_init do not rescan [1, 5).
        assert_cast<ColumnInt32*>(local._build_side_mutable_block.get_column_by_position(0).get())
                ->get_data()[1] = 1 << 25;
        EXPECT_EQ(local.get_reserve_mem_size(state, true), first_reserve);
        {
            const auto& after_retry = std::get<PrimaryKeyBounds<UInt32>>(local._build_key_bounds);
            EXPECT_EQ(after_retry.min_key, 1000U);
            EXPECT_EQ(after_retry.max_key, 1010U);
        }

        // Append final-block rows [995, 1020] and initialize the hash table.
        Block final_block = ColumnHelper::create_block<DataTypeInt32>({995, 1020});
        ASSERT_TRUE(
                local._build_side_mutable_block.merge_ignore_overflow(std::move(final_block)).ok());
        Block merged = local._build_side_mutable_block.to_block();
        ColumnRawPtrs raw_ptrs {merged.get_by_position(0).column.get()};
        ASSERT_TRUE(local._hash_table_init(raw_ptrs, nullptr, false).ok());

        const auto& extended = std::get<PrimaryKeyBounds<UInt32>>(local._build_key_bounds);
        EXPECT_EQ(extended.scanned_rows, 7U);
        EXPECT_EQ(extended.min_key, 995U);
        EXPECT_EQ(extended.max_key, 1020U);
        ASSERT_TRUE(std::holds_alternative<DirectPrimaryTypeHashTableContext<UInt32>>(
                shared->hash_table_variant_vector.front()->method_variant));
        const auto& direct = std::get<DirectPrimaryTypeHashTableContext<UInt32>>(
                shared->hash_table_variant_vector.front()->method_variant);
        EXPECT_EQ(direct._min_key, 995U);
        EXPECT_EQ(direct._max_key, 1020U);
    }

    // Case 2: a wide key in the final block disables direct mapping after a compact prefix.
    {
        auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_INNER_JOIN,
                                                  {TPrimitiveType::INT}, {false}, {false});
        auto [probe, sink] = _helper.create_operators(node);
        auto key_expr = std::make_shared<VExprContext>(
                VSlotRef::create_shared(0, 0, -1, std::make_shared<DataTypeInt32>(), "region"));
        sink->_build_expr_ctxs.push_back(key_expr);
        sink->_serialize_null_into_key.push_back(false);
        sink->_asof_build_side_expr = std::make_shared<VExprContext>(
                VSlotRef::create_shared(1, 1, -1, std::make_shared<DataTypeDateTimeV2>(), "time"));

        auto shared = HashJoinSharedState::create_shared();
        shared->hash_table_variant_vector.push_back(std::make_shared<JoinDataVariants>());
        shared->build_exprs_size = 1;
        HashJoinBuildSinkLocalState local(sink.get(), state);
        local._shared_state = shared.get();
        local._build_expr_ctxs = sink->_build_expr_ctxs;
        local._build_col_ids = {0};

        local._build_side_mutable_block =
                MutableBlock(ColumnHelper::create_block<DataTypeInt32>({0, 1000, 1010}));
        (void)local.get_reserve_mem_size(state, true);

        Block final_block = ColumnHelper::create_block<DataTypeInt32>({1000 + (1 << 23)});
        ASSERT_TRUE(
                local._build_side_mutable_block.merge_ignore_overflow(std::move(final_block)).ok());
        Block merged = local._build_side_mutable_block.to_block();
        ColumnRawPtrs raw_ptrs {merged.get_by_position(0).column.get()};
        ASSERT_TRUE(local._hash_table_init(raw_ptrs, nullptr, false).ok());

        EXPECT_TRUE(std::holds_alternative<PrimaryTypeHashTableContext<UInt32>>(
                shared->hash_table_variant_vector.front()->method_variant));
    }

    // Case 3: without prior reservation, _hash_table_init scans from row 1 and selects
    // direct mapping normally.
    {
        auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_INNER_JOIN,
                                                  {TPrimitiveType::BIGINT}, {false}, {false});
        auto [probe, sink] = _helper.create_operators(node);
        auto key_expr = std::make_shared<VExprContext>(
                VSlotRef::create_shared(0, 0, -1, std::make_shared<DataTypeInt64>(), "region"));
        sink->_build_expr_ctxs.push_back(key_expr);
        sink->_serialize_null_into_key.push_back(false);

        auto shared = HashJoinSharedState::create_shared();
        shared->hash_table_variant_vector.push_back(std::make_shared<JoinDataVariants>());
        shared->build_exprs_size = 1;
        HashJoinBuildSinkLocalState local(sink.get(), state);
        local._shared_state = shared.get();
        local._build_expr_ctxs = sink->_build_expr_ctxs;
        local._build_col_ids = {0};

        Block merged = ColumnHelper::create_block<DataTypeInt64>({0, -5, -1});
        ColumnRawPtrs raw_ptrs {merged.get_by_position(0).column.get()};
        ASSERT_TRUE(local._hash_table_init(raw_ptrs, nullptr, false).ok());

        ASSERT_TRUE(std::holds_alternative<DirectPrimaryTypeHashTableContext<UInt64>>(
                shared->hash_table_variant_vector.front()->method_variant));
        const auto& direct = std::get<DirectPrimaryTypeHashTableContext<UInt64>>(
                shared->hash_table_variant_vector.front()->method_variant);
        EXPECT_EQ(direct._min_key, static_cast<UInt64>(int64_t {-5}));
        EXPECT_EQ(direct._max_key, static_cast<UInt64>(int64_t {-1}));
    }
}

TEST_F(HashJoinBuildSinkTest, PrimaryKeyBoundsNullUnsignedWidthAndConst) {
    // Nullable column: NULL payload 0 must not widen the range in either reservation
    // or direct-mapping selection.
    {
        auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN,
                                                  {TPrimitiveType::INT}, {true}, {true});
        auto [probe, sink] = _helper.create_operators(node);
        auto key_type = make_nullable(std::make_shared<DataTypeInt32>());
        sink->_build_expr_ctxs.push_back(
                std::make_shared<VExprContext>(VSlotRef::create_shared(0, 0, -1, key_type, "k")));
        sink->_asof_build_side_expr = std::make_shared<VExprContext>(
                VSlotRef::create_shared(1, 1, -1, std::make_shared<DataTypeDateTimeV2>(), "t"));

        constexpr size_t rows = 1U << 18;
        std::vector<int32_t> values(rows, 1000000000);
        std::vector<uint8_t> nulls(rows, 0);
        values[0] = 0;
        nulls[0] = 1;
        values[1] = 0;
        nulls[1] = 1;
        auto col = ColumnHelper::create_nullable_column<DataTypeInt32>(values, nulls);
        MutableBlock block(Block {{col, key_type, "k"}});

        PrimaryKeyBoundsVariant bounds;
        const size_t reserved =
                sink->get_asof_reserve_mem_size(block, rows, std::array {0}, &bounds);
        EXPECT_GE(reserved, (rows - 2) * 28);
        EXPECT_LT(reserved, rows * sizeof(AsofIndexGroup<uint64_t>));
        ASSERT_TRUE(std::holds_alternative<PrimaryKeyBounds<UInt32>>(bounds));
        const auto& b = std::get<PrimaryKeyBounds<UInt32>>(bounds);
        EXPECT_EQ(b.min_key, 1000000000U);
        EXPECT_EQ(b.max_key, 1000000000U);
        EXPECT_EQ(b.non_null_rows, rows - 2);
        EXPECT_EQ(b.capped_range(), 1U);

        // Direct mapping with external null_map (matching _extract_join_column) agrees.
        auto variant = std::make_shared<JoinDataVariants>();
        variant->method_variant.emplace<PrimaryTypeHashTableContext<UInt32>>();
        auto& ctx = std::get<PrimaryTypeHashTableContext<UInt32>>(variant->method_variant);
        const auto* nullable = assert_cast<const ColumnNullable*>(col.get());
        ColumnRawPtrs raw_ptrs {&nullable->get_nested_column()};
        std::vector<std::shared_ptr<JoinDataVariants>> variants {variant};
        PrimaryKeyBoundsVariant uncached;
        try_convert_to_direct_mapping(&ctx, raw_ptrs, nullable->get_null_map_data().data(),
                                      variants, &uncached);
        ASSERT_TRUE(std::holds_alternative<DirectPrimaryTypeHashTableContext<UInt32>>(
                variant->method_variant));
        const auto& direct =
                std::get<DirectPrimaryTypeHashTableContext<UInt32>>(variant->method_variant);
        EXPECT_EQ(direct._min_key, 1000000000U);
        EXPECT_EQ(direct._max_key, 1000000000U);
    }

    // All-NULL column: ordinary equality excludes observed NULL keys from entry/search
    // budgets (charging only bucket scratch plus any pending EOS rows), while null-safe
    // equality (<=>) reserves the dense NULL group and its entry/search storage.
    {
        auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN,
                                                  {TPrimitiveType::INT}, {true}, {true});
        auto [probe, sink] = _helper.create_operators(node);
        auto key_type = make_nullable(std::make_shared<DataTypeInt32>());
        sink->_build_expr_ctxs.push_back(
                std::make_shared<VExprContext>(VSlotRef::create_shared(0, 0, -1, key_type, "k")));
        sink->_is_null_safe_eq_join = {false};
        sink->_asof_build_side_expr = std::make_shared<VExprContext>(
                VSlotRef::create_shared(1, 1, -1, std::make_shared<DataTypeDateTimeV2>(), "t"));

        constexpr size_t rows = 1U << 18;
        constexpr size_t pending = 4096;
        auto col = ColumnHelper::create_nullable_column<DataTypeInt32>(
                std::vector<int32_t>(rows, 10), std::vector<uint8_t>(rows, 1));
        MutableBlock block(Block {{col, key_type, "k"}});

        // Recovered partition (no pending rows): only per-row bucket scratch is reserved.
        EXPECT_EQ(sink->get_asof_reserve_mem_size(block, rows), (rows + 1) * sizeof(uint32_t));

        // EOS build with pending final batch: bucket scratch for all rows, entries for pending.
        PrimaryKeyBoundsVariant bounds;
        const size_t eos_reserved =
                sink->get_asof_reserve_mem_size(block, rows + pending, std::array {0}, &bounds);
        ASSERT_TRUE(std::holds_alternative<PrimaryKeyBounds<UInt32>>(bounds));
        const auto& b = std::get<PrimaryKeyBounds<UInt32>>(bounds);
        EXPECT_EQ(b.capped_range(), 0U);
        EXPECT_EQ(b.non_null_rows, 0U);
        EXPECT_TRUE(b.empty());
        // A real NULL in the prefix caps even an unseen batch at the hashed directory size.
        EXPECT_EQ(eos_reserved,
                  estimate_asof_index_bytes<uint64_t>(pending, pending, false, rows + pending));

        // Null-safe equal (<=>): observed NULL rows enter the NULL group and keep full budget.
        sink->_is_null_safe_eq_join = {true};
        EXPECT_EQ(sink->get_asof_reserve_mem_size(block, rows, std::array {0}, &bounds),
                  estimate_asof_index_bytes<uint64_t>(rows, 1, true, rows));
    }

    // Full-width signed BIGINT ({-1, 0}) caps span without overflow; compact negative
    // keys ({-5, -1}) stay direct-mappable.
    {
        auto key_type = std::make_shared<DataTypeInt64>();
        auto wide_col = ColumnHelper::create_column<DataTypeInt64>({0, -1, 0});
        PrimaryKeyBoundsVariant wide_bounds;
        const auto wide_stats =
                update_primary_key_bounds_for_type(key_type, *wide_col, 1, wide_bounds);
        ASSERT_TRUE(wide_stats.has_value());
        EXPECT_EQ(wide_stats->range, static_cast<size_t>(std::numeric_limits<uint32_t>::max()) + 1);
        EXPECT_EQ(wide_stats->non_null_rows, 2U);
        EXPECT_GT(wide_stats->range, direct_mapping_range_limit(sizeof(UInt64), 3, false));

        auto neg_col = ColumnHelper::create_column<DataTypeInt64>({0, -5, -1});
        PrimaryKeyBoundsVariant neg_bounds;
        const auto neg_stats =
                update_primary_key_bounds_for_type(key_type, *neg_col, 1, neg_bounds);
        ASSERT_TRUE(neg_stats.has_value());
        EXPECT_EQ(neg_stats->range, 5U);
        EXPECT_EQ(neg_stats->non_null_rows, 2U);
        EXPECT_LE(neg_stats->range, direct_mapping_range_limit(sizeof(UInt64), 3, false));
    }

    // Narrow (UInt8/UInt16) and 128-bit widths avoid truncation in capped_range().
    {
        PrimaryKeyBounds<UInt8> b8 {0, 255, 3, 2};
        EXPECT_EQ(b8.capped_range(), 256U);
        EXPECT_EQ(b8.capped_range(), direct_mapping_range_limit(sizeof(UInt8), 3, true));

        PrimaryKeyBounds<UInt16> b16 {0, 65535, 3, 2};
        EXPECT_EQ(b16.capped_range(), 65536U);
        EXPECT_EQ(b16.capped_range(), direct_mapping_range_limit(sizeof(UInt16), 3, true));

        PrimaryKeyBounds<UInt128> b128_compact {UInt128(100), UInt128(110), 3, 2};
        EXPECT_EQ(b128_compact.capped_range(), 11U);
        EXPECT_LE(b128_compact.capped_range(),
                  direct_mapping_range_limit(sizeof(UInt128), 3, false));

        PrimaryKeyBounds<UInt128> b128_wide {UInt128(0), std::numeric_limits<UInt128>::max(), 3, 2};
        EXPECT_EQ(b128_wide.capped_range(),
                  static_cast<size_t>(std::numeric_limits<uint32_t>::max()) + 1);
        EXPECT_GT(b128_wide.capped_range(), direct_mapping_range_limit(sizeof(UInt128), 3, false));
    }

    // ColumnConst (possible in recovered spill blocks) handles both non-NULL and NULL in O(1).
    {
        auto key_type = std::make_shared<DataTypeInt32>();
        auto non_null_const =
                ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({42}), 100);
        PrimaryKeyBoundsVariant bounds;
        const auto stats = update_primary_key_bounds_for_type(key_type, *non_null_const, 0, bounds);
        ASSERT_TRUE(stats.has_value());
        EXPECT_EQ(stats->range, 1U);
        EXPECT_EQ(stats->non_null_rows, 100U);
        EXPECT_EQ(std::get<PrimaryKeyBounds<UInt32>>(bounds).min_key, 42U);
        EXPECT_EQ(std::get<PrimaryKeyBounds<UInt32>>(bounds).max_key, 42U);

        auto nullable_type = make_nullable(key_type);
        auto null_const = ColumnConst::create(
                ColumnHelper::create_nullable_column<DataTypeInt32>({7}, {1}), 100);
        PrimaryKeyBoundsVariant null_bounds;
        const auto null_stats =
                update_primary_key_bounds_for_type(nullable_type, *null_const, 0, null_bounds);
        ASSERT_TRUE(null_stats.has_value());
        EXPECT_EQ(null_stats->range, 0U);
        EXPECT_EQ(null_stats->non_null_rows, 0U);
        EXPECT_TRUE(std::get<PrimaryKeyBounds<UInt32>>(null_bounds).empty());
    }
}

TEST_F(HashJoinBuildSinkTest, ReserveAsofIndexCountsRecoveryMockRowAtDenseThreshold) {
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN, {TPrimitiveType::INT},
                                              {false}, {false});
    auto [probe, sink] = _helper.create_operators(node);
    sink->_build_expr_ctxs.push_back(std::make_shared<VExprContext>(
            VSlotRef::create_shared(0, 0, -1, std::make_shared<DataTypeInt32>(), "region")));
    sink->_is_null_safe_eq_join = {false};
    sink->_asof_build_side_expr = std::make_shared<VExprContext>(
            VSlotRef::create_shared(1, 1, -1, std::make_shared<DataTypeDateTimeV2>(), "time"));

    constexpr size_t cutoff_minus_one = (1U << 18) - 1;
    // Recovered partition with MIN_ROWS - 1 real rows will receive 1 mock row in the inner
    // sink, reaching MIN_ROWS total build slots and qualifying for dense grouping.
    MutableBlock recovered_dense(
            ColumnHelper::create_block<DataTypeInt32>(std::vector<int32_t>(cutoff_minus_one, 42)));
    EXPECT_EQ(sink->get_asof_reserve_mem_size(recovered_dense, cutoff_minus_one),
              estimate_asof_index_bytes<uint64_t>(cutoff_minus_one, 1, true, cutoff_minus_one + 1));

    // Even when key range == rows (MAX_BUCKETS - 1), adding the mock row reaches both
    // MIN_ROWS build slots and MAX_BUCKETS bucket slots, so dense mode still applies.
    std::vector<int32_t> full_range_keys(cutoff_minus_one, 0);
    full_range_keys.back() = static_cast<int32_t>(cutoff_minus_one - 1);
    MutableBlock recovered_full_range(ColumnHelper::create_block<DataTypeInt32>(full_range_keys));
    EXPECT_EQ(sink->get_asof_reserve_mem_size(recovered_full_range, cutoff_minus_one),
              estimate_asof_index_bytes<uint64_t>(cutoff_minus_one, cutoff_minus_one, true,
                                                  cutoff_minus_one + 1));

    // One row fewer stays below the dense cutoff even after adding the mock row.
    constexpr size_t cutoff_minus_two = (1U << 18) - 2;
    MutableBlock recovered_non_dense(
            ColumnHelper::create_block<DataTypeInt32>(std::vector<int32_t>(cutoff_minus_two, 42)));
    EXPECT_EQ(
            sink->get_asof_reserve_mem_size(recovered_non_dense, cutoff_minus_two),
            estimate_asof_index_bytes<uint64_t>(cutoff_minus_two, 1, false, cutoff_minus_two + 1));

    // A materialized build block already includes mock row 0, so MIN_ROWS - 1 rows stays non-dense.
    EXPECT_EQ(sink->get_asof_reserve_mem_size(recovered_dense, cutoff_minus_one, std::array {0}),
              estimate_asof_index_bytes<uint64_t>(cutoff_minus_one, 1, false, cutoff_minus_one));
}

TEST_F(HashJoinBuildSinkTest, NullSkippingDirectMappingCachesOnlyAsofBounds) {
    auto* state = _helper.runtime_state.get();
    auto key_type = make_nullable(std::make_shared<DataTypeInt32>());

    auto run_build = [&](TJoinOp::type op, int32_t last_key) {
        auto node = _helper.create_test_plan_node(op, {TPrimitiveType::INT}, {true}, {true});
        auto [probe, sink] = _helper.create_operators(node);
        sink->_build_expr_ctxs.push_back(
                std::make_shared<VExprContext>(VSlotRef::create_shared(0, 0, -1, key_type, "k")));
        sink->_serialize_null_into_key = {false};
        sink->_is_null_safe_eq_join = {false};

        auto shared = HashJoinSharedState::create_shared();
        shared->join_op_variants = sink->_join_op_variants;
        shared->hash_table_variant_vector.push_back(std::make_shared<JoinDataVariants>());
        shared->build_exprs_size = 1;

        RuntimeProfile::Counter build_timer(TUnit::TIME_NS);
        RuntimeProfile::Counter insert_timer(TUnit::TIME_NS);
        RuntimeProfile::Counter blocks_mem(TUnit::BYTES);
        RuntimeProfile::Counter ht_mem(TUnit::BYTES);
        RuntimeProfile::Counter arena_mem(TUnit::BYTES);
        RuntimeProfile::HighWaterMarkCounter used_mem(TUnit::BYTES, 1, "");

        HashJoinBuildSinkLocalState local(sink.get(), state);
        local._shared_state = shared.get();
        local._build_expr_ctxs = sink->_build_expr_ctxs;
        local._build_col_ids = {0};
        local._task_idx = 0;
        local._build_table_timer = &build_timer;
        local._build_table_insert_timer = &insert_timer;
        local._build_blocks_memory_usage = &blocks_mem;
        local._hash_table_memory_usage = &ht_mem;
        local._build_arena_memory_usage = &arena_mem;
        local._memory_used_counter = &used_mem;

        // Row 0 is the mock row (NULL, 0); row 1 is a real NULL with payload 0; rows 2-3 are
        // high keys whose span determines whether the masked directory fits.
        auto col = ColumnHelper::create_nullable_column<DataTypeInt32>({0, 0, 100000000, last_key},
                                                                       {1, 1, 0, 0});
        Block block {{std::move(col), key_type, "k"}};
        Status st = local.process_build_block(state, block);
        return std::tuple {st, shared, local._build_key_bounds};
    };

    // Both joins ignore hidden zeroes and reject a sparse masked directory.
    for (auto op : {TJoinOp::FULL_OUTER_JOIN, TJoinOp::ASOF_LEFT_OUTER_JOIN}) {
        auto [st, shared, bounds] = run_build(op, 100001000);
        EXPECT_EQ(std::holds_alternative<PrimaryKeyBounds<UInt32>>(bounds), is_asof_join(op));
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_TRUE(std::holds_alternative<PrimaryTypeHashTableContext<UInt32>>(
                shared->hash_table_variant_vector.front()->method_variant));
    }
    {
        auto [st, shared, bounds] = run_build(TJoinOp::FULL_OUTER_JOIN, 100000001);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_TRUE(std::holds_alternative<DirectPrimaryTypeHashTableContext<UInt32>>(
                shared->hash_table_variant_vector.front()->method_variant));
        EXPECT_TRUE(std::holds_alternative<std::monostate>(bounds));
    }

    // ASOF join skips NULL rows consistently with reservation and uses direct mapping.
    {
        auto [st, shared, bounds] = run_build(TJoinOp::ASOF_LEFT_OUTER_JOIN, 100000001);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_TRUE(std::holds_alternative<DirectPrimaryTypeHashTableContext<UInt32>>(
                shared->hash_table_variant_vector.front()->method_variant));
        const auto& direct = std::get<DirectPrimaryTypeHashTableContext<UInt32>>(
                shared->hash_table_variant_vector.front()->method_variant);
        EXPECT_EQ(direct._min_key, 100000000U);
        EXPECT_EQ(direct._max_key, 100000001U);
        ASSERT_TRUE(std::holds_alternative<PrimaryKeyBounds<UInt32>>(bounds));
        EXPECT_EQ(std::get<PrimaryKeyBounds<UInt32>>(bounds).scanned_rows, 4U);
    }
}

TEST_F(HashJoinBuildSinkTest, ReserveAsofIndexAccountsForSparseDirectMappingHeads) {
    auto* state = _helper.runtime_state.get();
    auto key_type = make_nullable(std::make_shared<DataTypeInt32>());
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN, {TPrimitiveType::INT},
                                              {true}, {true});
    auto [probe, sink] = _helper.create_operators(node);
    sink->_build_expr_ctxs.push_back(
            std::make_shared<VExprContext>(VSlotRef::create_shared(0, 0, -1, key_type, "k")));
    sink->_serialize_null_into_key = {false};
    sink->_is_null_safe_eq_join = {false};
    sink->_asof_build_side_expr = std::make_shared<VExprContext>(
            VSlotRef::create_shared(1, 1, -1, std::make_shared<DataTypeDateTimeV2>(), "t"));

    // 40,000 nullable rows: 39,998 NULLs with payload 0 and 2 real keys spanning 8,000,000.
    // The masked range exceeds the ordinary hash directory, so no extra heads are needed.
    constexpr size_t rows = 40000;
    std::vector<int32_t> vals(rows, 0);
    std::vector<uint8_t> nulls(rows, 1);
    vals[1] = 100000000;
    nulls[1] = 0;
    vals[2] = 108000000;
    nulls[2] = 0;
    auto col = ColumnHelper::create_nullable_column<DataTypeInt32>(vals, nulls);
    MutableBlock block(Block {{col, key_type, "k"}});

    EXPECT_EQ(sink->get_asof_reserve_mem_size(block, rows),
              estimate_asof_index_bytes<uint64_t>(2, 2, false, rows + 1));

    // Without a real NULL, the same sparse range can still use direct mapping.
    std::fill(nulls.begin(), nulls.end(), 0);
    std::fill(vals.begin(), vals.end(), 100000000);
    vals[2] = 108000000;
    constexpr size_t direct_slots = 8000001U + 3U;
    const size_t hashed_slots = hash_join_table_calc_bucket_size(rows + 2) + 2;
    const size_t expected_extra = (direct_slots - hashed_slots) * sizeof(uint32_t);
    auto unmasked = ColumnHelper::create_nullable_column<DataTypeInt32>(vals, nulls);
    MutableBlock unmasked_block(Block {{unmasked, key_type, "k"}});
    EXPECT_EQ(sink->get_asof_reserve_mem_size(unmasked_block, rows),
              expected_extra + estimate_asof_index_bytes<uint64_t>(rows, rows, false, rows + 1));

    auto shared = HashJoinSharedState::create_shared();
    shared->hash_table_variant_vector.push_back(std::make_shared<JoinDataVariants>());
    shared->build_exprs_size = 1;
    HashJoinBuildSinkLocalState local(sink.get(), state);
    local._shared_state = shared.get();
    local._build_expr_ctxs = sink->_build_expr_ctxs;
    local._build_col_ids = {0};
    auto eos_col = ColumnHelper::create_nullable_column<DataTypeInt32>(vals, nulls);
    local._build_side_mutable_block = MutableBlock(Block {{std::move(eos_col), key_type, "k"}});
    const size_t eos_rows = rows + state->batch_size();
    const size_t eos_reserved = local.get_reserve_mem_size(state, true);
    EXPECT_GE(eos_reserved,
              direct_slots * sizeof(uint32_t) +
                      estimate_asof_index_bytes<uint64_t>(eos_rows, eos_rows, false, eos_rows));

    // Adding a wide key disables direct mapping, so no direct-mapping head excess is added.
    vals.push_back(100000000 + (1 << 23));
    nulls.push_back(0);
    auto wide_col = ColumnHelper::create_nullable_column<DataTypeInt32>(vals, nulls);
    MutableBlock wide_block(Block {{wide_col, key_type, "k"}});
    EXPECT_EQ(sink->get_asof_reserve_mem_size(wide_block, rows + 1),
              estimate_asof_index_bytes<uint64_t>(rows + 1, rows + 1, false, rows + 2));
}

TEST_F(HashJoinBuildSinkTest, TinyAsofBuildReleasesBucketScratchBeforeProbe) {
    auto* state = _helper.runtime_state.get();
    state->_batch_size = 65535;
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_INNER_JOIN, {TPrimitiveType::INT},
                                              {false}, {false});
    auto [probe, sink] = _helper.create_operators(node);
    auto shared = HashJoinSharedState::create_shared();
    auto& ctx = shared->hash_table_variant_vector.front()
                        ->method_variant.emplace<DirectPrimaryTypeHashTableContext<UInt32>>(5, 5);
    ctx.hash_table->prepare_build<TJoinOp::ASOF_LEFT_INNER_JOIN>(2, state->batch_size(), false,
                                                                 ctx.direct_mapping_range());
    const std::array<UInt32, 2> keys {0, 5};
    ctx.hash_table->init_asof_build(keys.data(), false);
    ctx.bucket_nums = {0, 1};

    RuntimeProfile::Counter timer(TUnit::TIME_NS);
    RuntimeProfile::Counter ht_mem(TUnit::BYTES);
    RuntimeProfile::HighWaterMarkCounter used_mem(TUnit::BYTES, 1, "");
    HashJoinBuildSinkLocalState local(sink.get(), state);
    local._shared_state = shared.get();
    local._hash_table_memory_usage = &ht_mem;
    local._memory_used_counter = &used_mem;
    local._asof_index_total_timer = &timer;
    local._asof_index_group_timer = &timer;
    local._asof_index_sort_timer = &timer;
    local._asof_build_col_id = 0;
    Block block = ColumnHelper::create_block<DataTypeDateTimeV2>(
            std::vector<DataTypeDateTimeV2::FieldType>(2));
    ASSERT_TRUE(local.build_asof_index(block).ok());
    EXPECT_EQ(ctx.bucket_nums.capacity(), 0U);
    const auto& groups = std::get<AsofIndexGroups<uint64_t>>(shared->asof_index_groups);
    ASSERT_EQ(groups.size(), 1U);
    EXPECT_EQ(groups.front().row_indexes, (DorisVector<uint32_t> {1}));
}

TEST_F(HashJoinBuildSinkTest, ReserveAsofIndexInspectsPendingEosBlock) {
    auto* state = _helper.runtime_state.get();
    auto key_type = std::make_shared<DataTypeInt32>();
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN, {TPrimitiveType::INT},
                                              {false}, {false});
    auto [probe, sink] = _helper.create_operators(node);
    sink->_build_expr_ctxs.push_back(
            std::make_shared<VExprContext>(VSlotRef::create_shared(0, 0, -1, key_type, "k")));
    sink->_serialize_null_into_key = {false};
    sink->_is_null_safe_eq_join = {false};
    sink->_asof_build_side_expr = std::make_shared<VExprContext>(
            VSlotRef::create_shared(1, 1, -1, std::make_shared<DataTypeDateTimeV2>(), "t"));

    constexpr size_t prefix_rows = (1U << 18) + 1; // mock row 0 + 262,144 zeros
    auto shared = HashJoinSharedState::create_shared();
    shared->hash_table_variant_vector.push_back(std::make_shared<JoinDataVariants>());
    shared->build_exprs_size = 1;
    HashJoinBuildSinkLocalState local(sink.get(), state);
    local._shared_state = shared.get();
    local._build_expr_ctxs = sink->_build_expr_ctxs;
    local._build_col_ids = {0};
    local._build_side_mutable_block = MutableBlock(
            ColumnHelper::create_block<DataTypeInt32>(std::vector<int32_t>(prefix_rows, 0)));

    // Outlier key (1 << 23) in the final EOS block disables dense direct mapping, so reservation
    // must budget hashed entry growth (with <= 2 groups) without mutating cached prefix bounds.
    Block outlier_eos = ColumnHelper::create_block<DataTypeInt32>({1 << 23});
    const size_t outlier_total_rows = prefix_rows + 1;
    const size_t outlier_heads =
            hash_join_table_calc_bucket_size(outlier_total_rows + 1) * sizeof(uint32_t);
    const size_t outlier_index = sink->get_asof_reserve_mem_size(
            local._build_side_mutable_block, outlier_total_rows, local._build_col_ids,
            &local._build_key_bounds, &outlier_eos);
    EXPECT_EQ(outlier_index, estimate_asof_index_bytes<uint64_t>(outlier_total_rows, 2, false,
                                                                 outlier_total_rows));
    EXPECT_GT(outlier_index,
              estimate_asof_index_bytes<uint64_t>(outlier_total_rows, 1, true, outlier_total_rows));
    EXPECT_GE(local.get_reserve_mem_size(state, true, &outlier_eos), outlier_heads + outlier_index);
    ASSERT_TRUE(std::holds_alternative<PrimaryKeyBounds<UInt32>>(local._build_key_bounds));
    const auto& cached = std::get<PrimaryKeyBounds<UInt32>>(local._build_key_bounds);
    EXPECT_EQ(cached.scanned_rows, prefix_rows);
    EXPECT_EQ(cached.min_key, 0U);
    EXPECT_EQ(cached.max_key, 0U);

    // Compact final EOS block keeps dense estimation using the combined key range.
    Block compact_eos = ColumnHelper::create_block<DataTypeInt32>({0, 5});
    const size_t compact_total_rows = prefix_rows + 2;
    EXPECT_EQ(sink->get_asof_reserve_mem_size(local._build_side_mutable_block, compact_total_rows,
                                              local._build_col_ids, &local._build_key_bounds,
                                              &compact_eos),
              estimate_asof_index_bytes<uint64_t>(compact_total_rows, 3, true, compact_total_rows));

    // Empty final EOS block keeps dense estimation with zero pending rows.
    Block empty_eos;
    EXPECT_EQ(sink->get_asof_reserve_mem_size(local._build_side_mutable_block, prefix_rows,
                                              local._build_col_ids, &local._build_key_bounds,
                                              &empty_eos),
              estimate_asof_index_bytes<uint64_t>(prefix_rows, 1, true, prefix_rows));

    // Empty accumulated build block (first and only batch arrives at EOS): empty EOS must not
    // underflow hash_join_table_calc_bucket_size(0), and non-empty EOS inspects the pending keys.
    {
        HashJoinBuildSinkLocalState empty_local(sink.get(), state);
        empty_local._shared_state = shared.get();
        empty_local._build_expr_ctxs = sink->_build_expr_ctxs;
        const size_t empty_reserved = empty_local.get_reserve_mem_size(state, true, &empty_eos);
        EXPECT_LT(empty_reserved, 1024U);
        // [0, 5] needs nine direct slots, but the hashed estimate now has
        // eight buckets plus NULL and miss. [0, 8] needs twelve direct slots.
        const size_t single_batch_rows = 1 + compact_eos.rows();
        const auto index =
                estimate_asof_index_bytes<uint64_t>(single_batch_rows, 2, false, single_batch_rows);
        EXPECT_EQ(empty_local.get_reserve_mem_size(state, true, &compact_eos),
                  compact_eos.allocated_bytes() + 10 * sizeof(uint32_t) + index);
        auto sparse_eos = ColumnHelper::create_block<DataTypeInt32>({0, 8});
        EXPECT_EQ(empty_local.get_reserve_mem_size(state, true, &sparse_eos),
                  sparse_eos.allocated_bytes() + 12 * sizeof(uint32_t) + index);

        // The first block is copied into the mock-prefixed block before grouping.
        state->_batch_size = 65535;
        Block wide = ColumnHelper::create_block<DataTypeInt32>({5});
        wide.insert({ColumnHelper::create_column<DataTypeDateTimeV2>(
                             {DataTypeDateTimeV2::FieldType {}}),
                     std::make_shared<DataTypeDateTimeV2>(), "time"});
        wide.insert({ColumnHelper::create_column<DataTypeString>({std::string(128 * 1024, 'x')}),
                     std::make_shared<DataTypeString>(), "payload"});
        EXPECT_GE(empty_local.get_reserve_mem_size(state, true, &wide), wide.allocated_bytes());

        constexpr size_t repeats = 4096;
        auto repeated = ColumnHelper::create_block<DataTypeInt32>(std::vector<int32_t>(repeats, 5));
        repeated.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeString>(
                                                     {std::string(1024, 'x')}),
                                             repeats),
                         std::make_shared<DataTypeString>(), "payload"});
        EXPECT_GE(empty_local.get_reserve_mem_size(state, true, &repeated), 2 * repeats * 1024);

        // A narrow prefix cannot predict the last row's payload. Conversely, a
        // destination with spare capacity does not need to copy the whole prefix.
        Block narrow = ColumnHelper::create_block<DataTypeInt32>({0, 5});
        narrow.insert({ColumnHelper::create_column<DataTypeDateTimeV2>(
                               std::vector<DataTypeDateTimeV2::FieldType>(2)),
                       std::make_shared<DataTypeDateTimeV2>(), "time"});
        narrow.insert({ColumnHelper::create_column<DataTypeString>({"", "x"}),
                       std::make_shared<DataTypeString>(), "payload"});
        empty_local._build_side_mutable_block = MutableBlock(std::move(narrow));
        empty_local._build_col_ids = {0};
        EXPECT_GE(empty_local.get_reserve_mem_size(state, true, &wide), 128 * 1024);
        auto& payload = empty_local._build_side_mutable_block.get_column_by_position(2);
        assert_cast<ColumnString&>(*payload).get_chars().reserve(256 * 1024);
        EXPECT_LT(empty_local.get_reserve_mem_size(state, true, &wide), 64 * 1024);
    }

    // Exact hashed bucket-size cliff: rows = 7 * 2^17 has calc_bucket_size(rows) == 2^20,
    // while JoinHashTable::prepare_build() allocates calc_bucket_size(rows + 1) == 2^21.
    {
        constexpr size_t cliff_rows = 7U * (1U << 17);
        HashJoinBuildSinkLocalState cliff_local(sink.get(), state);
        cliff_local._shared_state = shared.get();
        cliff_local._build_expr_ctxs = sink->_build_expr_ctxs;
        cliff_local._build_col_ids = {0};
        std::vector<int32_t> cliff_keys(cliff_rows, 0);
        cliff_keys.back() = 1 << 23;
        cliff_local._build_side_mutable_block =
                MutableBlock(ColumnHelper::create_block<DataTypeInt32>(cliff_keys));
        EXPECT_EQ(hash_join_table_calc_bucket_size(cliff_rows), 1U << 20);
        EXPECT_EQ(hash_join_table_calc_bucket_size(cliff_rows + 1), 1U << 21);
        const size_t cliff_index =
                estimate_asof_index_bytes<uint64_t>(cliff_rows, cliff_rows, false, cliff_rows);
        EXPECT_GE(cliff_local.get_reserve_mem_size(state, true, &empty_eos),
                  (1U << 21) * sizeof(uint32_t) + cliff_index);
    }

    // Computed (non-VSlotRef) key with a non-empty EOS block falls back to non-dense without
    // evaluating the key expression during estimation.
    auto computed_expr = std::make_shared<testing::StrictMock<MockAsofBuildExpr>>(key_type);
    sink->_build_expr_ctxs[0] = std::make_shared<VExprContext>(computed_expr);
    EXPECT_EQ(sink->get_asof_reserve_mem_size(local._build_side_mutable_block, compact_total_rows,
                                              local._build_col_ids, &local._build_key_bounds,
                                              &compact_eos),
              ((1U << 23) - hash_join_table_calc_bucket_size(compact_total_rows + 1)) *
                              sizeof(uint32_t) +
                      estimate_asof_index_bytes<uint64_t>(compact_total_rows, 3, false,
                                                          compact_total_rows));
}

TEST_F(HashJoinBuildSinkTest, ReserveAsofStringPrefixAtEos) {
    auto* state = _helper.runtime_state.get();
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN,
                                              {TPrimitiveType::VARCHAR}, {false}, {false});
    auto [probe, sink] = _helper.create_operators(node);
    auto type = std::make_shared<DataTypeString>();
    sink->_build_expr_ctxs.push_back(
            std::make_shared<VExprContext>(VSlotRef::create_shared(0, 0, -1, type, "k")));
    sink->_serialize_null_into_key = {false};
    sink->_asof_build_side_expr = std::make_shared<VExprContext>(
            VSlotRef::create_shared(1, 1, -1, std::make_shared<DataTypeDateTimeV2>(), "t"));
    auto shared = HashJoinSharedState::create_shared();
    shared->hash_table_variant_vector.push_back(std::make_shared<JoinDataVariants>());
    shared->build_exprs_size = 1;
    HashJoinBuildSinkLocalState local(sink.get(), state);
    local._shared_state = shared.get();
    local._build_expr_ctxs = sink->_build_expr_ctxs;
    local._build_col_ids = {0};
    constexpr size_t slots = 4097;
    std::vector<std::string> keys(slots, std::string(64, 'a'));
    keys[0].clear(); // mock row is not another group
    local._build_side_mutable_block =
            MutableBlock(ColumnHelper::create_block<DataTypeString>(keys));
    Block empty;
    const size_t expected = (hash_join_table_calc_bucket_size(slots + 1) + 2) * sizeof(uint32_t) +
                            slots * sizeof(StringRef) +
                            estimate_asof_index_bytes<uint64_t>(slots, 1, false, slots);
    EXPECT_EQ(local.get_reserve_mem_size(state, true, &empty), expected);
    // Change one byte to detect a second prefix scan, then restore it.
    auto& chars =
            assert_cast<ColumnString&>(*local._build_side_mutable_block.get_column_by_position(0))
                    .get_chars();
    chars[0] = 'z';
    EXPECT_EQ(local.get_reserve_mem_size(state, true, &empty), expected);
    chars[0] = 'a';

    // Pending rows may introduce two more groups even if the prefix is constant.
    auto pending = ColumnHelper::create_block<DataTypeString>({"b", "c"});
    EXPECT_EQ(sink->get_asof_reserve_mem_size(local._build_side_mutable_block, slots + 2,
                                              local._build_col_ids, nullptr, &pending),
              estimate_asof_index_bytes<uint64_t>(slots + 2, 3, false, slots + 2));
}

TEST_F(HashJoinBuildSinkTest, ReserveAsofSerializedKeysAtFirstEos) {
    auto* state = _helper.runtime_state.get();
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN,
                                              {TPrimitiveType::VARCHAR, TPrimitiveType::VARCHAR},
                                              {false, false}, {false, false});
    auto [probe, sink] = _helper.create_operators(node);
    auto type = std::make_shared<DataTypeString>();
    sink->_serialize_null_into_key = {false, false};
    auto shared = HashJoinSharedState::create_shared();
    HashJoinBuildSinkLocalState local(sink.get(), state);
    local._shared_state = shared.get();
    Block input;
    constexpr size_t width = 60 * 1024;
    for (int i = 0; i < 2; ++i) {
        auto name = std::to_string(i);
        sink->_build_expr_ctxs.push_back(
                std::make_shared<VExprContext>(VSlotRef::create_shared(i, i, -1, type, name)));
        input.insert({ColumnHelper::create_column<DataTypeString>({std::string(width, 'k')}), type,
                      name});
    }
    local._build_expr_ctxs = sink->_build_expr_ctxs;
    auto time_type = std::make_shared<DataTypeDateTimeV2>();
    sink->_asof_build_side_expr =
            std::make_shared<VExprContext>(VSlotRef::create_shared(2, 2, -1, time_type, "t"));
    input.insert(
            {ColumnHelper::create_column<DataTypeDateTimeV2>({DataTypeDateTimeV2::FieldType {}}),
             time_type, "t"});
    // Batch serialization uses the maximum width even for the synthetic row.
    const size_t arena = 2 * 2 * (width + sizeof(uint32_t));
    EXPECT_GE(local.get_reserve_mem_size(state, true, &input),
              input.allocated_bytes() + arena + 2 * sizeof(StringRef));

    // With a prefix, the same outlier would exceed the batch serialization
    // limit. Row-wise serialization only stores the actual lengths.
    constexpr size_t prefix_rows = 512;
    Block prefix;
    for (const auto& col : input) {
        auto data = col.type->create_column();
        data->insert_many_defaults(prefix_rows);
        prefix.insert({std::move(data), col.type, col.name});
    }
    local._build_side_mutable_block = MutableBlock(std::move(prefix));
    local._build_col_ids = {0, 1};
    ASSERT_GT((prefix_rows + 1) * 2 * width, config::pre_serialize_keys_limit_bytes);
    const auto rowwise = local.get_reserve_mem_size(state, true, &input);
    EXPECT_GE(rowwise, 4 * width); // both the merge and serialization
    EXPECT_LT(rowwise, 1024 * 1024);
    EXPECT_EQ(local.get_reserve_mem_size(state, true, &input), rowwise);
}

TEST_F(HashJoinBuildSinkTest, ReserveAsofUnseenNullableDirectHeads) {
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN, {TPrimitiveType::INT},
                                              {true}, {true});
    auto [probe, sink] = _helper.create_operators(node);
    auto key_type = make_nullable(std::make_shared<DataTypeInt32>());
    sink->_build_expr_ctxs.push_back(std::make_shared<VExprContext>(
            std::make_shared<testing::StrictMock<MockAsofBuildExpr>>(key_type)));
    sink->_asof_build_side_expr = std::make_shared<VExprContext>(
            VSlotRef::create_shared(1, 1, -1, std::make_shared<DataTypeDateTimeV2>(), "t"));

    // A real NULL caps the direct directory even if the final expression produces
    // a far-away key. Only the known non-NULL row and the pending row need entries.
    sink->_is_null_safe_eq_join = {false};
    constexpr size_t rows = 40000;
    std::vector<int32_t> keys(rows, 0);
    std::vector<uint8_t> nulls(rows, 1);
    keys.back() = 100000000;
    nulls.back() = 0;
    MutableBlock prefix(Block {
            {ColumnHelper::create_nullable_column<DataTypeInt32>(keys, nulls), key_type, "k"}});
    PrimaryKeyBoundsVariant bounds;
    auto pending = ColumnHelper::create_block<DataTypeInt32>({108000000});
    const auto reserve =
            sink->get_asof_reserve_mem_size(prefix, rows + 1, std::array {0}, &bounds, &pending);
    EXPECT_EQ(reserve, estimate_asof_index_bytes<uint64_t>(2, 2, false, rows + 1));
    EXPECT_EQ(std::get<PrimaryKeyBounds<UInt32>>(bounds).scanned_rows, rows);

    // A NULL confined to the mock row does not cap the range. The same unseen
    // expression can now select 8,000,001 keys without being evaluated here.
    std::fill(keys.begin() + 1, keys.end(), 100000000);
    std::fill(nulls.begin() + 1, nulls.end(), 0);
    MutableBlock unmasked(Block {
            {ColumnHelper::create_nullable_column<DataTypeInt32>(keys, nulls), key_type, "k"}});
    const auto unmasked_reserve =
            sink->get_asof_reserve_mem_size(unmasked, rows + 1, std::array {0}, nullptr, &pending);
    const size_t heads = hash_join_table_calc_bucket_size(rows + 2) + 2;
    EXPECT_GE(unmasked_reserve + heads * sizeof(uint32_t), 8000004U * sizeof(uint32_t));

    // A computed first batch has no prefix to consult.
    MutableBlock no_prefix;
    auto first = ColumnHelper::create_block<DataTypeInt32>({100000000, 108000000});
    EXPECT_GE(sink->get_asof_reserve_mem_size(no_prefix, 3, {}, nullptr, &first),
              8000004U * sizeof(uint32_t));
    Block empty;
    EXPECT_LT(sink->get_asof_reserve_mem_size(prefix, rows, std::array {0}, &bounds, &empty),
              8000004U * sizeof(uint32_t));
}

TEST_F(HashJoinBuildSinkTest, ReserveAsofIndexBoundsRecoveredStringAndCompositeGroups) {
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN,
                                              {TPrimitiveType::VARCHAR}, {true}, {true});
    auto [probe, sink] = _helper.create_operators(node);
    auto key_type = make_nullable(std::make_shared<DataTypeString>());
    auto int_type = std::make_shared<DataTypeInt32>();
    sink->_build_expr_ctxs.push_back(
            std::make_shared<VExprContext>(VSlotRef::create_shared(0, 0, -1, key_type, "k")));
    sink->_asof_build_side_expr = std::make_shared<VExprContext>(
            VSlotRef::create_shared(2, 2, -1, std::make_shared<DataTypeDateTimeV2>(), "t"));
    sink->_is_null_safe_eq_join = {true};

    constexpr size_t rows = 8;
    auto repeated = ColumnHelper::create_nullable_column<DataTypeString>(
            std::vector<std::string>(rows, "a"), std::vector<uint8_t>(rows, 0));
    MutableBlock single(Block {{repeated, key_type, "k"}});
    EXPECT_EQ(sink->get_asof_reserve_mem_size(single, rows),
              estimate_asof_index_bytes<uint64_t>(rows, 1, false, rows + 1));

    // NULL and the empty string are different keys, and the second slot splits
    // the empty-string run into two groups.
    auto strings = ColumnHelper::create_nullable_column<DataTypeString>(
            std::vector<std::string>(rows, ""), {1, 1, 1, 1, 0, 0, 0, 0});
    auto ints = ColumnHelper::create_column<DataTypeInt32>({1, 1, 1, 1, 1, 1, 2, 2});
    MutableBlock composite(Block {{strings, key_type, "k"}, {ints, int_type, "n"}});
    EXPECT_EQ(sink->get_asof_reserve_mem_size(composite, rows),
              estimate_asof_index_bytes<uint64_t>(rows, 2, false, rows + 1));
    sink->_build_expr_ctxs.push_back(
            std::make_shared<VExprContext>(VSlotRef::create_shared(1, 1, -1, int_type, "n")));
    EXPECT_EQ(sink->get_asof_reserve_mem_size(composite, rows),
              estimate_asof_index_bytes<uint64_t>(rows, 3, false, rows + 1));
    sink->_build_expr_ctxs.back() = std::make_shared<VExprContext>(
            std::make_shared<testing::StrictMock<MockAsofBuildExpr>>(int_type));
    EXPECT_EQ(sink->get_asof_reserve_mem_size(composite, rows),
              estimate_asof_index_bytes<uint64_t>(rows, rows, false, rows + 1));
}

TEST_F(HashJoinBuildSinkTest, ReserveAsofIndexExcludesNullTimestampsOnRecovery) {
    auto key_type = std::make_shared<DataTypeInt32>();
    auto time_type = make_nullable(std::make_shared<DataTypeDateTimeV2>());
    auto node = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_OUTER_JOIN, {TPrimitiveType::INT},
                                              {false}, {false});
    auto [probe, sink] = _helper.create_operators(node);
    sink->_build_expr_ctxs.push_back(
            std::make_shared<VExprContext>(VSlotRef::create_shared(0, 0, -1, key_type, "k")));
    sink->_serialize_null_into_key = {false};
    sink->_is_null_safe_eq_join = {false};
    sink->_asof_build_side_expr =
            std::make_shared<VExprContext>(VSlotRef::create_shared(1, 1, -1, time_type, "t"));

    constexpr size_t rows = 1U << 18;
    using TimeField = DataTypeDateTimeV2::FieldType;
    auto key_col = ColumnHelper::create_column<DataTypeInt32>(std::vector<int32_t>(rows, 42));
    auto all_null_time = ColumnHelper::create_nullable_column<DataTypeDateTimeV2>(
            std::vector<TimeField>(rows, TimeField {}), std::vector<uint8_t>(rows, 1));
    MutableBlock all_null_recovered(
            Block {{key_col, key_type, "k"}, {all_null_time, time_type, "t"}});

    // Recovered partition with all-NULL timestamps needs only bucket_nums scratch.
    EXPECT_EQ(sink->get_asof_reserve_mem_size(all_null_recovered, rows),
              (rows + 1) * sizeof(uint32_t));

    // Normal EOS build does not scan the timestamp column's null map.
    EXPECT_EQ(sink->get_asof_reserve_mem_size(all_null_recovered, rows, std::array {0}),
              estimate_asof_index_bytes<uint64_t>(rows, 1, true, rows));

    // Partial NULL timestamps size entry/search arrays for valid time rows and bucket scratch
    // for all rows.
    std::vector<uint8_t> half_nulls(rows, 0);
    std::fill(half_nulls.begin(), half_nulls.begin() + rows / 2, 1);
    auto half_null_time = ColumnHelper::create_nullable_column<DataTypeDateTimeV2>(
            std::vector<TimeField>(rows, TimeField {}), half_nulls);
    MutableBlock half_null_recovered(
            Block {{key_col, key_type, "k"}, {half_null_time, time_type, "t"}});
    EXPECT_EQ(sink->get_asof_reserve_mem_size(half_null_recovered, rows),
              estimate_asof_index_bytes<uint64_t>(rows / 2, 1, true, rows + 1));

    // ColumnConst all-NULL timestamp slot in a recovered partition resolves in O(1).
    auto const_null_time = ColumnConst::create(
            ColumnHelper::create_nullable_column<DataTypeDateTimeV2>({TimeField {}}, {1}), rows);
    MutableBlock const_null_recovered(
            Block {{key_col, key_type, "k"}, {std::move(const_null_time), time_type, "t"}});
    EXPECT_EQ(sink->get_asof_reserve_mem_size(const_null_recovered, rows),
              (rows + 1) * sizeof(uint32_t));

    // Sparse direct-mapping head excess is still budgeted even when all timestamps are NULL.
    constexpr size_t sparse_rows = 40000;
    std::vector<int32_t> sparse_keys(sparse_rows, 100000000);
    sparse_keys.back() = 108000000;
    auto sparse_key_col = ColumnHelper::create_column<DataTypeInt32>(sparse_keys);
    auto sparse_null_time = ColumnHelper::create_nullable_column<DataTypeDateTimeV2>(
            std::vector<TimeField>(sparse_rows, TimeField {}),
            std::vector<uint8_t>(sparse_rows, 1));
    MutableBlock sparse_recovered(
            Block {{sparse_key_col, key_type, "k"}, {sparse_null_time, time_type, "t"}});
    constexpr size_t direct_slots = 8000001U + 3U;
    const size_t expected_extra =
            (direct_slots - (hash_join_table_calc_bucket_size(sparse_rows + 2) + 2)) *
            sizeof(uint32_t);
    EXPECT_EQ(sink->get_asof_reserve_mem_size(sparse_recovered, sparse_rows),
              expected_extra + (sparse_rows + 1) * sizeof(uint32_t));
}

TEST_F(HashJoinBuildSinkTest, MaterializeAsofKeyWithoutEvaluatingMockRow) {
    for (const auto join_op : {TJoinOp::ASOF_LEFT_INNER_JOIN, TJoinOp::ASOF_LEFT_OUTER_JOIN}) {
        for (bool nullable : {false, true}) {
            for (bool constant : {false, true}) {
                auto tnode = _helper.create_test_plan_node(join_op, {TPrimitiveType::INT}, {false},
                                                           {false});
                auto [probe, sink] = _helper.create_operators(tnode);
                HashJoinBuildSinkLocalState local_state(sink.get(), _helper.runtime_state.get());
                DataTypePtr type = std::make_shared<DataTypeInt32>();
                ColumnPtr keys = ColumnHelper::create_column<DataTypeInt32>({1800, 1801, 1802});
                if (nullable) {
                    type = make_nullable(type);
                    keys = ColumnHelper::create_nullable_column<DataTypeInt32>({1800, 0, 1802},
                                                                               {0, 1, 0});
                }
                if (constant) {
                    keys = ColumnConst::create(keys->cut(0, 1), 3);
                }
                auto expr = std::make_shared<testing::StrictMock<MockAsofBuildExpr>>(type);
                sink->_asof_build_side_expr = std::make_shared<VExprContext>(expr);
                RuntimeProfile::Counter timer(TUnit::TIME_NS);
                VExprContextSPtrs equality_exprs;
                std::vector<int> equality_ids;

                // No execute call is permitted for the synthetic default input.
                Block mock {{ColumnHelper::create_column<DataTypeInt32>({1970}),
                             std::make_shared<DataTypeInt32>(), "dt"}};
                auto st = local_state._do_evaluate(mock, equality_exprs, timer, equality_ids, true);
                ASSERT_TRUE(st.ok()) << st;
                ASSERT_EQ(local_state._asof_build_col_id, 1);
                ASSERT_EQ(mock.get_by_position(1).column->size(), 1);

                Block real {{ColumnHelper::create_column<DataTypeInt32>({2200, 2201, 2202}),
                             std::make_shared<DataTypeInt32>(), "dt"}};
                EXPECT_CALL(*expr,
                            execute_column_impl(testing::_, testing::_, nullptr, 3, testing::_))
                        .Times(2)
                        .WillRepeatedly(testing::DoAll(testing::SetArgReferee<4>(keys),
                                                       testing::Return(Status::OK())));
                st = local_state._do_evaluate(real, equality_exprs, timer, equality_ids);
                ASSERT_TRUE(st.ok()) << st;
                auto materialized = real.get_by_position(1).column;
                EXPECT_FALSE(is_column_const(*materialized));
                EXPECT_TRUE(ColumnHelper::column_equal(materialized,
                                                       keys->convert_to_full_column_if_const()));

                auto merged = MutableBlock::build_mutable_block(std::move(mock));
                ASSERT_TRUE(merged.merge_ignore_overflow(std::move(real)).ok());
                Block next {{ColumnHelper::create_column<DataTypeInt32>({2200, 2201, 2202}),
                             std::make_shared<DataTypeInt32>(), "dt"}};
                ASSERT_TRUE(
                        local_state._do_evaluate(next, equality_exprs, timer, equality_ids).ok());
                ASSERT_TRUE(merged.merge_ignore_overflow(std::move(next)).ok());
                auto block = merged.to_block();
                ASSERT_EQ(block.rows(), 7);
                EXPECT_TRUE(ColumnHelper::column_equal(block.get_by_position(1).column->cut(1, 3),
                                                       materialized));
                EXPECT_TRUE(ColumnHelper::column_equal(block.get_by_position(1).column->cut(4, 3),
                                                       materialized));
            }
        }
    }
}

TEST_F(HashJoinBuildSinkTest, PropagateAsofKeyEvaluationError) {
    auto tnode = _helper.create_test_plan_node(TJoinOp::ASOF_LEFT_INNER_JOIN, {TPrimitiveType::INT},
                                               {false}, {false});
    auto [probe, sink] = _helper.create_operators(tnode);
    HashJoinBuildSinkLocalState local_state(sink.get(), _helper.runtime_state.get());
    auto type = std::make_shared<DataTypeInt32>();
    auto expr = std::make_shared<testing::StrictMock<MockAsofBuildExpr>>(type);
    sink->_asof_build_side_expr = std::make_shared<VExprContext>(expr);
    RuntimeProfile::Counter timer(TUnit::TIME_NS);
    VExprContextSPtrs equality_exprs;
    std::vector<int> equality_ids;
    Block mock {{ColumnHelper::create_column<DataTypeInt32>({1970}), type, "dt"}};
    ASSERT_TRUE(local_state._do_evaluate(mock, equality_exprs, timer, equality_ids, true).ok());
    Block real {{ColumnHelper::create_column<DataTypeInt32>({1600}), type, "dt"}};
    EXPECT_CALL(*expr, execute_column_impl(testing::_, &real, nullptr, 1, testing::_))
            .WillOnce(testing::Return(Status::InvalidArgument("TIMESTAMP_NS overflow")));
    auto st = local_state._do_evaluate(real, equality_exprs, timer, equality_ids);
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.to_string().find("TIMESTAMP_NS overflow"), std::string::npos);
    EXPECT_EQ(real.columns(), 1);
}

TEST_F(HashJoinBuildSinkTest, Init) {
    auto test_block = [&](TJoinOp::type op_type, const std::vector<TPrimitiveType::type>& key_types,
                          const std::vector<bool>& left_nullables,
                          const std::vector<bool>& right_nullables) {
        auto tnode =
                _helper.create_test_plan_node(op_type, key_types, left_nullables, right_nullables);
        auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
        ASSERT_TRUE(probe_operator);
        ASSERT_TRUE(sink_operator);

        auto runtime_state = std::make_unique<MockRuntimeState>();
        runtime_state->_query_ctx = _helper.query_ctx.get();
        runtime_state->_query_id = _helper.query_ctx->query_id();
        runtime_state->resize_op_id_to_local_state(-100);
        runtime_state->set_max_operator_id(-100);
        runtime_state->set_desc_tbl(_helper.desc_tbl);

        auto st = sink_operator->init(tnode, runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

        st = sink_operator->prepare(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "prepare failed: " << st.to_string();

        auto shared_state = sink_operator->create_shared_state();
        ASSERT_TRUE(shared_state);

        std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                std::vector<std::shared_ptr<Dependency>>>>
                shared_state_map;
        LocalSinkStateInfo info {.task_idx = 0,
                                 .parent_profile = _helper.runtime_profile.get(),
                                 .sender_id = 0,
                                 .shared_state = shared_state.get(),
                                 .shared_state_map = shared_state_map,
                                 .tsink = TDataSink()};
        st = sink_operator->setup_local_state(runtime_state.get(), info);
        ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        st = probe_operator->init(tnode, runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();
        st = probe_operator->prepare(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "prepare failed: " << st.to_string();

        LocalStateInfo info2 {.parent_profile = _helper.runtime_profile.get(),
                              .scan_ranges = {},
                              .shared_state = shared_state.get(),
                              .shared_state_map = shared_state_map,
                              .task_idx = 0};

        st = probe_operator->setup_local_state(runtime_state.get(), info2);
        ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        auto* probe_local_state = runtime_state->get_local_state(probe_operator->operator_id());
        ASSERT_TRUE(probe_local_state);

        st = probe_local_state->open(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();

        auto* local_state = reinterpret_cast<HashJoinBuildSinkLocalState*>(
                runtime_state->get_sink_local_state());
        ASSERT_TRUE(local_state);

        st = local_state->open(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();

        ASSERT_GT(sink_operator->get_memory_usage_debug_str(runtime_state.get()).size(), 0);

        st = local_state->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        st = sink_operator->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        st = probe_operator->close(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        st = probe_local_state->close(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();
    };

    run_test_block(test_block);
}

TEST_F(HashJoinBuildSinkTest, RejectBroadcastJoinThatRequiresBuildSideFinalize) {
    for (const auto join_op : {TJoinOp::RIGHT_OUTER_JOIN, TJoinOp::FULL_OUTER_JOIN,
                               TJoinOp::RIGHT_SEMI_JOIN, TJoinOp::RIGHT_ANTI_JOIN}) {
        auto tnode =
                _helper.create_test_plan_node(join_op, {TPrimitiveType::INT}, {false}, {false});
        tnode.hash_join_node.__set_is_broadcast_join(true);

        auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
        ASSERT_TRUE(probe_operator);
        ASSERT_TRUE(sink_operator);

        auto runtime_state = std::make_unique<MockRuntimeState>();
        runtime_state->_query_ctx = _helper.query_ctx.get();
        runtime_state->_query_id = _helper.query_ctx->query_id();
        runtime_state->resize_op_id_to_local_state(-100);
        runtime_state->set_max_operator_id(-100);
        runtime_state->set_desc_tbl(_helper.desc_tbl);

        auto st = sink_operator->init(tnode, runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

        st = sink_operator->prepare(runtime_state.get());
        ASSERT_TRUE(st.is<ErrorCode::NOT_IMPLEMENTED_ERROR>())
                << "broadcast " << to_string(join_op)
                << " should be rejected, got: " << st.to_string();
    }
}

TEST_F(HashJoinBuildSinkTest, RightAntiMarkJoinRejected) {
    auto tnode = _helper.create_test_plan_node(TJoinOp::RIGHT_ANTI_JOIN,
                                               {TPrimitiveType::INT, TPrimitiveType::STRING},
                                               {false, false}, {false, false}, true, 1);
    auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
    ASSERT_TRUE(probe_operator);
    ASSERT_TRUE(sink_operator);

    auto runtime_state = std::make_unique<MockRuntimeState>();
    runtime_state->_query_ctx = _helper.query_ctx.get();
    runtime_state->_query_id = _helper.query_ctx->query_id();
    runtime_state->resize_op_id_to_local_state(-100);
    runtime_state->set_max_operator_id(-100);
    runtime_state->set_desc_tbl(_helper.desc_tbl);

    auto st = sink_operator->init(tnode, runtime_state.get());
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(), testing::HasSubstr("right anti mark join"));
    EXPECT_THAT(st.to_string(), testing::HasSubstr("node=0"));
}

TEST_F(HashJoinBuildSinkTest, Sink) {
    auto test_block = [&](TJoinOp::type op_type, const std::vector<TPrimitiveType::type>& key_types,
                          const std::vector<bool>& left_nullables,
                          const std::vector<bool>& right_nullables) {
        auto tnode =
                _helper.create_test_plan_node(op_type, key_types, left_nullables, right_nullables);
        auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
        ASSERT_TRUE(probe_operator);
        ASSERT_TRUE(sink_operator);

        auto runtime_state = std::make_unique<MockRuntimeState>();
        runtime_state->_query_ctx = _helper.query_ctx.get();
        runtime_state->_query_id = _helper.query_ctx->query_id();
        runtime_state->resize_op_id_to_local_state(-100);
        runtime_state->set_max_operator_id(-100);
        runtime_state->set_desc_tbl(_helper.desc_tbl);

        auto st = sink_operator->init(TDataSink());
        ASSERT_FALSE(st.ok());

        st = sink_operator->init(tnode, runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

        st = sink_operator->prepare(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "prepare failed: " << st.to_string();

        auto shared_state = sink_operator->create_shared_state();
        ASSERT_TRUE(shared_state);

        shared_state->create_source_dependency(sink_operator->operator_id(), tnode.node_id,
                                               "HashJoinSinkTestDep");

        std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                std::vector<std::shared_ptr<Dependency>>>>
                shared_state_map;
        LocalSinkStateInfo info {.task_idx = 0,
                                 .parent_profile = _helper.runtime_profile.get(),
                                 .sender_id = 0,
                                 .shared_state = shared_state.get(),
                                 .shared_state_map = shared_state_map,
                                 .tsink = TDataSink()};
        st = sink_operator->setup_local_state(runtime_state.get(), info);
        ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        auto* local_state = reinterpret_cast<HashJoinBuildSinkLocalState*>(
                runtime_state->get_sink_local_state());
        ASSERT_TRUE(local_state);

        st = local_state->open(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();

        ASSERT_EQ(sink_operator->get_reserve_mem_size(runtime_state.get(), false), 0);

        const auto& row_desc = sink_operator->child()->operator_row_desc_after_projection();
        Block block(row_desc.tuple_descriptors()[0]->slots(), 0);

        auto mutable_block = MutableBlock(block.clone_empty());
        for (auto& col : mutable_block.mutable_columns()) {
            col->insert_default();
            if (col->is_nullable()) {
                auto& nullable_column = assert_cast<ColumnNullable&>(*col);
                nullable_column.insert_not_null_elements(1);
            } else {
                col->insert_default();
            }
        }

        auto block2 = mutable_block.to_block();
        st = sink_operator->sink(runtime_state.get(), &block2, false);
        ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();

        ASSERT_GT(sink_operator->get_reserve_mem_size(runtime_state.get(), true), 0);
        st = sink_operator->sink(runtime_state.get(), &block, true);
        ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();

        ASSERT_EQ(sink_operator->get_reserve_mem_size(runtime_state.get(), true), 0);

        ASSERT_GT(sink_operator->get_memory_usage(runtime_state.get()), 0);

        st = local_state->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        st = sink_operator->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();
    };

    run_test_block(test_block);
}

TEST_F(HashJoinBuildSinkTest, BroadcastJoinRequiredDataDistribution) {
    auto tnode = _helper.create_test_plan_node(TJoinOp::INNER_JOIN, {TPrimitiveType::INT}, {false},
                                               {false});
    tnode.hash_join_node.__set_is_broadcast_join(true);
    auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
    ASSERT_TRUE(probe_operator);
    ASSERT_TRUE(sink_operator);

    EXPECT_EQ(sink_operator->required_data_distribution(_helper.runtime_state.get())
                      .distribution_type,
              TLocalPartitionType::NOOP);

    sink_operator->child()->set_serial_operator();
    _helper.runtime_state->_enable_share_hash_table_for_broadcast_join = true;
    EXPECT_EQ(sink_operator->required_data_distribution(_helper.runtime_state.get())
                      .distribution_type,
              TLocalPartitionType::PASS_TO_ONE);

    _helper.runtime_state->_enable_share_hash_table_for_broadcast_join = false;
    EXPECT_EQ(sink_operator->required_data_distribution(_helper.runtime_state.get())
                      .distribution_type,
              TLocalPartitionType::BROADCAST);
}

TEST_F(HashJoinBuildSinkTest, Terminate) {
    auto test_block = [&](TJoinOp::type op_type, const std::vector<TPrimitiveType::type>& key_types,
                          const std::vector<bool>& left_nullables,
                          const std::vector<bool>& right_nullables) {
        auto tnode =
                _helper.create_test_plan_node(op_type, key_types, left_nullables, right_nullables);
        auto [probe_operator, sink_operator] = _helper.create_operators(tnode);
        ASSERT_TRUE(probe_operator);
        ASSERT_TRUE(sink_operator);

        auto runtime_state = std::make_unique<MockRuntimeState>();
        runtime_state->_query_ctx = _helper.query_ctx.get();
        runtime_state->_query_id = _helper.query_ctx->query_id();
        runtime_state->resize_op_id_to_local_state(-100);
        runtime_state->set_max_operator_id(-100);
        runtime_state->set_desc_tbl(_helper.desc_tbl);

        auto st = sink_operator->init(TDataSink());
        ASSERT_FALSE(st.ok());

        st = sink_operator->init(tnode, runtime_state.get());
        ASSERT_TRUE(st.ok()) << "init failed: " << st.to_string();

        st = sink_operator->prepare(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "prepare failed: " << st.to_string();

        auto shared_state = sink_operator->create_shared_state();
        ASSERT_TRUE(shared_state);

        shared_state->create_source_dependency(sink_operator->operator_id(), tnode.node_id,
                                               "HashJoinSinkTestDep");

        std::map<int, std::pair<std::shared_ptr<BasicSharedState>,
                                std::vector<std::shared_ptr<Dependency>>>>
                shared_state_map;
        LocalSinkStateInfo info {.task_idx = 0,
                                 .parent_profile = _helper.runtime_profile.get(),
                                 .sender_id = 0,
                                 .shared_state = shared_state.get(),
                                 .shared_state_map = shared_state_map,
                                 .tsink = TDataSink()};
        st = sink_operator->setup_local_state(runtime_state.get(), info);
        ASSERT_TRUE(st.ok()) << "setup_local_state failed: " << st.to_string();

        auto* local_state = reinterpret_cast<HashJoinBuildSinkLocalState*>(
                runtime_state->get_sink_local_state());
        ASSERT_TRUE(local_state);

        st = local_state->open(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "open failed: " << st.to_string();

        ASSERT_EQ(sink_operator->get_reserve_mem_size(runtime_state.get(), false), 0);

        const auto& row_desc = sink_operator->child()->operator_row_desc_after_projection();
        Block block(row_desc.tuple_descriptors()[0]->slots(), 0);

        auto mutable_block = MutableBlock(block.clone_empty());
        for (auto& col : mutable_block.mutable_columns()) {
            col->insert_default();
            if (col->is_nullable()) {
                auto& nullable_column = assert_cast<ColumnNullable&>(*col);
                nullable_column.insert_not_null_elements(1);
            } else {
                col->insert_default();
            }
        }

        auto block2 = mutable_block.to_block();
        st = sink_operator->sink(runtime_state.get(), &block2, false);
        ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();

        st = sink_operator->terminate(runtime_state.get());
        ASSERT_TRUE(st.ok()) << "terminate failed: " << st.to_string();

        ASSERT_GT(sink_operator->get_reserve_mem_size(runtime_state.get(), true), 0);
        st = sink_operator->sink(runtime_state.get(), &block, true);
        ASSERT_TRUE(st.ok()) << "sink failed: " << st.to_string();

        ASSERT_EQ(sink_operator->get_reserve_mem_size(runtime_state.get(), true), 0);

        ASSERT_GT(sink_operator->get_memory_usage(runtime_state.get()), 0);

        st = local_state->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();

        st = sink_operator->close(runtime_state.get(), st);
        ASSERT_TRUE(st.ok()) << "close failed: " << st.to_string();
    };

    run_test_block(test_block);
}

// ============================================================================
// Tests for shared hash table signaling when builder task is terminated.
//
// The problematic timing sequence (before the fix):
//   Thread A: triggers make_all_runnable
//   Thread A: make_all_runnable wakes up task0 (the builder)
//   Thread B: task0 is terminated (wake_up_early) and close() runs ->
//             unconditionally sets _signaled=true and wakes other tasks
//   Thread C: task1 (non-builder) wakes up, calls sink() ->
//             sees _signaled=true, enters std::visit on monostate hash table -> crash
//   Thread A: make_all_runnable continues
//
// The fix: In close(), only set _signaled=true when the builder was NOT terminated
// (i.e., the hash table was actually built). When terminated, _signaled stays false,
// so non-builder tasks return EOF safely.
// ============================================================================

class SharedHashTableSignalTest : public testing::Test {
public:
    void SetUp() override { _helper.SetUp(); }
    void TearDown() override { _helper.TearDown(); }

protected:
    // Set up a broadcast join with shared hash table containing num_instances tasks.
    // Returns the sink operator, shared state, and runtime states for all tasks.
    struct BroadcastJoinSetup {
        std::shared_ptr<HashJoinBuildSinkOperatorX> sink_op;
        std::shared_ptr<HashJoinProbeOperatorX> probe_op;
        std::shared_ptr<BasicSharedState> shared_state;
        // runtime_state for the builder (task_idx=0)
        MockRuntimeState* builder_state;
        // runtime_states for non-builder tasks (task_idx=1..N-1)
        std::vector<std::shared_ptr<MockRuntimeState>> non_builder_states;
    };

    BroadcastJoinSetup setup_broadcast_join(int num_instances) {
        BroadcastJoinSetup result;

        auto tnode = _helper.create_test_plan_node(TJoinOp::INNER_JOIN, {TPrimitiveType::INT},
                                                   {false}, {false});

        tnode.hash_join_node.__isset.is_broadcast_join = true;
        tnode.hash_join_node.is_broadcast_join = true;

        auto [probe_op, sink_op] = _helper.create_operators(tnode);
        EXPECT_TRUE(probe_op);
        EXPECT_TRUE(sink_op);

        auto st = sink_op->init(tnode, _helper.runtime_state.get());
        EXPECT_TRUE(st.ok()) << st.to_string();

        st = sink_op->prepare(_helper.runtime_state.get());
        EXPECT_TRUE(st.ok()) << st.to_string();

        st = probe_op->init(tnode, _helper.runtime_state.get());
        EXPECT_TRUE(st.ok()) << st.to_string();

        st = probe_op->prepare(_helper.runtime_state.get());
        EXPECT_TRUE(st.ok()) << st.to_string();

        // Create shared state for broadcast join with num_instances
        auto shared_state = HashJoinSharedState::create_shared(num_instances);
        shared_state->create_source_dependencies(num_instances, sink_op->operator_id(),
                                                 sink_op->node_id(), "HASH_JOIN_PROBE");

        // Set up non-builder tasks first (task_idx=1..N-1)
        for (int i = 1; i < num_instances; i++) {
            auto non_builder_state = std::make_shared<MockRuntimeState>();
            non_builder_state->_query_ctx = _helper.runtime_state->_query_ctx;
            non_builder_state->_query_id = _helper.runtime_state->_query_id;
            non_builder_state->resize_op_id_to_local_state(-100);
            non_builder_state->set_max_operator_id(-100);

            LocalSinkStateInfo info {
                    .task_idx = i,
                    .parent_profile = _helper.runtime_profile.get(),
                    .sender_id = 0,
                    .shared_state = shared_state.get(),
                    .shared_state_map = {},
                    .tsink = TDataSink(),
            };
            st = sink_op->setup_local_state(non_builder_state.get(), info);
            EXPECT_TRUE(st.ok()) << st.to_string();

            auto* local_state = assert_cast<HashJoinBuildSinkLocalState*>(
                    non_builder_state->get_sink_local_state());
            EXPECT_TRUE(local_state);
            st = local_state->open(non_builder_state.get());
            EXPECT_TRUE(st.ok()) << st.to_string();

            // Non-builder should have _should_build_hash_table=false
            EXPECT_FALSE(local_state->_should_build_hash_table);

            result.non_builder_states.push_back(non_builder_state);
        }

        // Set up builder task (task_idx=0) using _helper.runtime_state
        LocalSinkStateInfo builder_info {
                .task_idx = 0,
                .parent_profile = _helper.runtime_profile.get(),
                .sender_id = 0,
                .shared_state = shared_state.get(),
                .shared_state_map = {},
                .tsink = TDataSink(),
        };
        st = sink_op->setup_local_state(_helper.runtime_state.get(), builder_info);
        EXPECT_TRUE(st.ok()) << st.to_string();

        auto* builder_local_state = assert_cast<HashJoinBuildSinkLocalState*>(
                _helper.runtime_state->get_sink_local_state());
        EXPECT_TRUE(builder_local_state);
        st = builder_local_state->open(_helper.runtime_state.get());
        EXPECT_TRUE(st.ok()) << st.to_string();

        // Builder should have _should_build_hash_table=true
        EXPECT_TRUE(builder_local_state->_should_build_hash_table);

        result.sink_op = sink_op;
        result.probe_op = probe_op;
        result.shared_state = shared_state;
        result.builder_state = _helper.runtime_state.get();

        return result;
    }

    HashJoinTestHelper _helper;
};

// Test the fix: when the builder task is terminated (woken up early because the probe side
// finished first), close() should NOT set _signaled=true. This prevents non-builder tasks
// from entering std::visit on an uninitialized (monostate) hash table.
//
// Reproduces the problematic timing sequence:
//   1. Builder task is woken up and gets terminated (wake_up_early)
//   2. Builder's terminate() sets _terminated=true (like pipeline_task.cpp's Defer)
//   3. Builder's close() runs — should NOT set _signaled=true
//   4. Non-builder task calls sink(eos=true) — should see _signaled=false and return EOF
TEST_F(SharedHashTableSignalTest, BuilderTerminatedDoesNotSignal) {
    auto setup = setup_broadcast_join(2);

    auto* builder_local_state =
            assert_cast<HashJoinBuildSinkLocalState*>(setup.builder_state->get_sink_local_state());

    // Verify initial state: _signaled should be false, hash table should be monostate
    ASSERT_FALSE(setup.sink_op->_signaled);
    ASSERT_TRUE(
            std::holds_alternative<std::monostate>(setup.shared_state->cast<HashJoinSharedState>()
                                                           ->hash_table_variant_vector.front()
                                                           ->method_variant));

    // Step 1-2: Simulate the builder being terminated (wake_up_early path).
    // In the real code path, pipeline_task.cpp's execute() Defer calls terminate()
    // BEFORE close() runs.
    auto st = builder_local_state->terminate(setup.builder_state);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_TRUE(builder_local_state->_terminated);

    // Step 3: Builder's close() runs. With the fix, _signaled should stay false
    // because the builder was terminated without building the hash table.
    st = setup.sink_op->close(setup.builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Key assertion: _signaled must remain false after terminated builder's close()
    ASSERT_FALSE(setup.sink_op->_signaled) << "_signaled should NOT be set when builder was "
                                              "terminated without building hash table";

    // Step 4: Non-builder task calls sink(eos=true).
    // It should see _signaled=false and return EOF, NOT crash on monostate.
    auto* non_builder_state = setup.non_builder_states[0].get();
    Block empty_block;
    st = setup.sink_op->sink(non_builder_state, &empty_block, true);
    ASSERT_TRUE(st.is<ErrorCode::END_OF_FILE>())
            << "Non-builder should return EOF when builder was terminated, got: " << st.to_string();

    // Clean up the non-builder
    st = setup.sink_op->close(non_builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();
}

TEST_F(SharedHashTableSignalTest, UnbuiltHashTableDoesNotSignal) {
    auto setup = setup_broadcast_join(2);
    auto* builder_local_state =
            assert_cast<HashJoinBuildSinkLocalState*>(setup.builder_state->get_sink_local_state());

    ASSERT_FALSE(builder_local_state->_terminated);
    ASSERT_TRUE(
            std::holds_alternative<std::monostate>(setup.shared_state->cast<HashJoinSharedState>()
                                                           ->hash_table_variant_vector.front()
                                                           ->method_variant));

    auto st = setup.sink_op->close(setup.builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_FALSE(setup.sink_op->_signaled)
            << "_signaled should NOT be set when build failed before hash table was built";

    auto* non_builder_state = setup.non_builder_states[0].get();
    Block empty_block;
    st = setup.sink_op->sink(non_builder_state, &empty_block, true);
    ASSERT_TRUE(st.is<ErrorCode::END_OF_FILE>())
            << "Non-builder should return EOF after builder failure, got: " << st.to_string();

    st = setup.sink_op->close(non_builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();
}

// Test the normal path: when the builder completes normally (not terminated),
// close() should set _signaled=true, and non-builder tasks should proceed
// to share the hash table successfully.
TEST_F(SharedHashTableSignalTest, BuilderNormalCompletionSignals) {
    auto setup = setup_broadcast_join(2);

    auto* builder_local_state =
            assert_cast<HashJoinBuildSinkLocalState*>(setup.builder_state->get_sink_local_state());

    // Verify initial state
    ASSERT_FALSE(setup.sink_op->_signaled);
    ASSERT_FALSE(builder_local_state->_terminated);

    // Builder sinks data normally
    auto build_block = ColumnHelper::create_block<DataTypeInt32>({1, 2, 3});
    auto st = setup.sink_op->sink(setup.builder_state, &build_block, false);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Builder receives eos
    Block empty_block;
    st = setup.sink_op->sink(setup.builder_state, &empty_block, true);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Hash table should have been built (no longer monostate)
    ASSERT_FALSE(
            std::holds_alternative<std::monostate>(setup.shared_state->cast<HashJoinSharedState>()
                                                           ->hash_table_variant_vector.front()
                                                           ->method_variant));

    // Builder closes normally (not terminated)
    ASSERT_FALSE(builder_local_state->_terminated);
    st = setup.sink_op->close(setup.builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Key assertion: _signaled should be true after normal builder close
    ASSERT_TRUE(setup.sink_op->_signaled)
            << "_signaled should be set when builder completed normally";

    // Non-builder task calls sink(eos=true) — should succeed, sharing the hash table
    auto* non_builder_state = setup.non_builder_states[0].get();
    st = setup.sink_op->sink(non_builder_state, &empty_block, true);
    ASSERT_TRUE(st.ok()) << "Non-builder should succeed when builder signaled, got: "
                         << st.to_string();

    // Clean up
    st = setup.sink_op->close(non_builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();
}

// Test with multiple non-builder tasks: when builder is terminated,
// ALL non-builder tasks should return EOF safely (no crash on monostate).
TEST_F(SharedHashTableSignalTest, MultipleNonBuildersAllReturnEOFWhenTerminated) {
    constexpr int num_instances = 4;
    auto setup = setup_broadcast_join(num_instances);

    auto* builder_local_state =
            assert_cast<HashJoinBuildSinkLocalState*>(setup.builder_state->get_sink_local_state());

    // Terminate the builder (simulate wake_up_early)
    auto st = builder_local_state->terminate(setup.builder_state);
    ASSERT_TRUE(st.ok()) << st.to_string();

    // Builder close — should NOT set _signaled
    st = setup.sink_op->close(setup.builder_state, Status::OK());
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_FALSE(setup.sink_op->_signaled);

    // All non-builder tasks should return EOF safely
    for (int i = 0; i < num_instances - 1; i++) {
        auto* non_builder_state = setup.non_builder_states[i].get();
        Block empty_block;
        st = setup.sink_op->sink(non_builder_state, &empty_block, true);
        ASSERT_TRUE(st.is<ErrorCode::END_OF_FILE>())
                << "Non-builder task " << (i + 1) << " should return EOF, got: " << st.to_string();

        st = setup.sink_op->close(non_builder_state, Status::OK());
        ASSERT_TRUE(st.ok()) << st.to_string();
    }
}

} // namespace doris
