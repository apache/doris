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

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "agent/be_exec_version_manager.h"
#include "common/exception.h"
#include "core/arena.h"
#include "core/assert_cast.h"
#include "core/column/column_complex.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_bitmap.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/string_buffer.hpp"
#include "core/value/bitmap_value.h"
#include "exprs/aggregate/aggregate_function.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "testutil/column_helper.h"
#include "util/bitmap_intersect.h"

namespace doris {

static void check_nullable_formula(const std::string& name, const DataTypePtr& result_type) {
    auto bitmap_type = std::make_shared<DataTypeBitMap>();
    auto string_type = std::make_shared<DataTypeString>();
    auto formula_type = make_nullable(string_type);
    auto bitmap = ColumnBitmap::create();
    bitmap->insert_value(BitmapValue {uint64_t(1)});
    auto key = ColumnHelper::create_column<DataTypeString>({"1"});
    auto null_formula = ColumnHelper::create_nullable_column<DataTypeString>({"1"}, {1});
    auto valid_formula = ColumnHelper::create_nullable_column<DataTypeString>({"1"}, {0});

    AggregateFunctionAttr attr;
    auto function = AggregateFunctionSimpleFactory::instance().get(
            name, {bitmap_type, string_type, formula_type}, result_type, false,
            BeExecVersionManager::get_newest_version(), attr);
    ASSERT_NE(function, nullptr);

    const IColumn* null_columns[] = {bitmap.get(), key.get(), null_formula.get()};
    EXPECT_THROW(function->check_input_columns_type(null_columns), Exception);

    const IColumn* valid_columns[] = {bitmap.get(), key.get(), valid_formula.get()};
    EXPECT_NO_THROW(function->check_input_columns_type(valid_columns));
}

TEST(AggregateFunctionOrthogonalBitmapTest, RejectNullableFormulaBeforeSkippingRows) {
    check_nullable_formula("orthogonal_bitmap_expr_calculate", std::make_shared<DataTypeBitMap>());
    check_nullable_formula("orthogonal_bitmap_expr_calculate_count",
                           std::make_shared<DataTypeInt64>());
}

TEST(BitmapIntersectTest, EmptyStringMapIntersectReturnsEmptyBitmap) {
    BitmapIntersect<std::string_view> intersect;
    EXPECT_TRUE(intersect.empty());
    EXPECT_TRUE(intersect.intersect().empty());
    EXPECT_EQ(intersect.intersect_count(), 0);

    intersect.add_key("a");
    intersect.add_key("b");
    EXPECT_FALSE(intersect.empty());
    EXPECT_TRUE(intersect.intersect().empty());
}

namespace {

AggregateFunctionPtr make_orth_function(const std::string& name, const DataTypes& argument_types,
                                        const DataTypePtr& result_type) {
    AggregateFunctionAttr attr;
    return AggregateFunctionSimpleFactory::instance().get(
            name, argument_types, result_type, false, BeExecVersionManager::get_newest_version(),
            attr);
}

// String-key maps keep views into the key columns, so the caller must keep `held`
// alive until the state is serialized or finalized.
void add_string_key_row(const IAggregateFunction& function, AggregateDataPtr state, Arena& arena,
                        std::vector<ColumnPtr>* held, const BitmapValue& bitmap,
                        const std::string& key, const std::vector<std::string>& filters) {
    auto bitmap_col = ColumnBitmap::create();
    bitmap_col->insert_value(bitmap);
    held->push_back(std::move(bitmap_col));
    held->push_back(ColumnHelper::create_column<DataTypeString>({key}));
    for (const auto& filter : filters) {
        held->push_back(ColumnHelper::create_column<DataTypeString>({filter}));
    }

    std::vector<const IColumn*> columns;
    columns.reserve(held->size());
    const size_t first = held->size() - 2 - filters.size();
    for (size_t i = first; i < held->size(); ++i) {
        columns.push_back((*held)[i].get());
    }
    function.add(state, columns.data(), 0, arena);
}

BitmapValue read_bitmap_result(const IAggregateFunction& function, ConstAggregateDataPtr state) {
    auto column = ColumnBitmap::create();
    function.insert_result_into(state, *column);
    return column->get_data()[0];
}

void serialize_state(const IAggregateFunction& function, ConstAggregateDataPtr state,
                     ColumnString* serialized) {
    BufferWritable writer(*serialized);
    function.serialize(state, writer);
    writer.commit();
}

void deserialize_state(const IAggregateFunction& function, AggregateDataPtr state,
                       const ColumnString& serialized, Arena& arena) {
    auto data = serialized.get_data_at(0);
    BufferReadable reader(data);
    function.deserialize(state, reader, arena);
}

void add_int_key_row(const IAggregateFunction& function, AggregateDataPtr state, Arena& arena,
                     const BitmapValue& bitmap, int32_t key, const std::vector<int32_t>& filters) {
    auto bitmap_col = ColumnBitmap::create();
    bitmap_col->insert_value(bitmap);
    auto key_col = ColumnHelper::create_column<DataTypeInt32>({key});
    std::vector<ColumnPtr> filter_cols;
    std::vector<const IColumn*> columns {bitmap_col.get(), key_col.get()};
    for (int32_t filter : filters) {
        filter_cols.push_back(ColumnHelper::create_column<DataTypeInt32>({filter}));
        columns.push_back(filter_cols.back().get());
    }
    function.add(state, columns.data(), 0, arena);
}

int64_t read_count_result(const IAggregateFunction& function, ConstAggregateDataPtr state) {
    auto column = ColumnInt64::create();
    function.insert_result_into(state, *column);
    return column->get_data()[0];
}

// Serialize a restored state, then restore that second payload. write() after
// read() must keep the restored result instead of recomputing from an empty map.
void serialize_restored_state(const IAggregateFunction& function, ConstAggregateDataPtr restored,
                              Arena& arena, AggregateFunctionGuard* again) {
    auto serialized = ColumnString::create();
    serialize_state(function, restored, serialized.get());
    deserialize_state(function, again->data(), *serialized, arena);
}

} // namespace

TEST(AggregateFunctionOrthogonalBitmapTest, StringKeyIntersectOnePhaseAndTwoPhase) {
    auto bitmap_type = std::make_shared<DataTypeBitMap>();
    auto string_type = std::make_shared<DataTypeString>();
    auto function =
            make_orth_function("orthogonal_bitmap_intersect",
                               {bitmap_type, string_type, string_type, string_type}, bitmap_type);
    ASSERT_NE(function, nullptr);

    Arena arena;
    std::vector<ColumnPtr> held;

    // One-phase get() never serializes. Empty member bitmaps still leave filter keys
    // in the local map, so the result is a non-NULL empty bitmap.
    {
        AggregateFunctionGuard state(function.get());
        add_string_key_row(*function, state.data(), arena, &held, BitmapValue {}, "a", {"a", "b"});
        add_string_key_row(*function, state.data(), arena, &held, BitmapValue {}, "b", {"a", "b"});
        BitmapValue result = read_bitmap_result(*function, state.data());
        EXPECT_TRUE(result.empty());
        EXPECT_EQ(result.cardinality(), 0);
    }

    // One-phase non-empty intersection, then serialize / deserialize / merge.
    held.clear();
    AggregateFunctionGuard left(function.get());
    AggregateFunctionGuard right(function.get());
    add_string_key_row(*function, left.data(), arena, &held, BitmapValue {uint64_t(1)}, "a",
                       {"a", "b"});
    add_string_key_row(*function, left.data(), arena, &held, BitmapValue {uint64_t(1)}, "b",
                       {"a", "b"});
    add_string_key_row(*function, right.data(), arena, &held, BitmapValue {uint64_t(1)}, "a",
                       {"a", "b"});
    add_string_key_row(*function, right.data(), arena, &held, BitmapValue {uint64_t(1)}, "b",
                       {"a", "b"});
    EXPECT_EQ(read_bitmap_result(*function, left.data()).to_string(), "1");

    auto left_bytes = ColumnString::create();
    auto right_bytes = ColumnString::create();
    serialize_state(*function, left.data(), left_bytes.get());
    serialize_state(*function, right.data(), right_bytes.get());

    AggregateFunctionGuard restored(function.get());
    AggregateFunctionGuard restored_right(function.get());
    deserialize_state(*function, restored.data(), *left_bytes, arena);
    deserialize_state(*function, restored_right.data(), *right_bytes, arena);
    EXPECT_EQ(read_bitmap_result(*function, restored.data()).to_string(), "1");
    function->merge(restored.data(), restored_right.data(), arena);
    EXPECT_EQ(read_bitmap_result(*function, restored.data()).to_string(), "1");

    // Two-phase empty result: read() restores only the merged bitmap.
    held.clear();
    AggregateFunctionGuard empty_left(function.get());
    auto empty_bytes = ColumnString::create();
    add_string_key_row(*function, empty_left.data(), arena, &held, BitmapValue {}, "a", {"a", "b"});
    add_string_key_row(*function, empty_left.data(), arena, &held, BitmapValue {}, "b", {"a", "b"});
    serialize_state(*function, empty_left.data(), empty_bytes.get());

    AggregateFunctionGuard empty_restored(function.get());
    deserialize_state(*function, empty_restored.data(), *empty_bytes, arena);
    BitmapValue empty_result = read_bitmap_result(*function, empty_restored.data());
    EXPECT_TRUE(empty_result.empty());
    EXPECT_EQ(empty_result.cardinality(), 0);

    function->reset(empty_restored.data());
    held.clear();
    add_string_key_row(*function, empty_restored.data(), arena, &held, BitmapValue {uint64_t(7)},
                       "a", {"a", "b"});
    add_string_key_row(*function, empty_restored.data(), arena, &held, BitmapValue {uint64_t(7)},
                       "b", {"a", "b"});
    EXPECT_EQ(read_bitmap_result(*function, empty_restored.data()).to_string(), "7");
}

TEST(AggregateFunctionOrthogonalBitmapTest, StringKeyExprCalculateTwoPhaseEmptyResult) {
    auto bitmap_type = std::make_shared<DataTypeBitMap>();
    auto string_type = std::make_shared<DataTypeString>();
    auto function = make_orth_function("orthogonal_bitmap_expr_calculate",
                                       {bitmap_type, string_type, string_type}, bitmap_type);
    ASSERT_NE(function, nullptr);

    Arena arena;
    std::vector<ColumnPtr> held;
    AggregateFunctionGuard state(function.get());
    add_string_key_row(*function, state.data(), arena, &held, BitmapValue {}, "a", {"a"});
    EXPECT_TRUE(read_bitmap_result(*function, state.data()).empty());

    auto serialized = ColumnString::create();
    serialize_state(*function, state.data(), serialized.get());

    AggregateFunctionGuard restored(function.get());
    deserialize_state(*function, restored.data(), *serialized, arena);
    BitmapValue result = read_bitmap_result(*function, restored.data());
    EXPECT_TRUE(result.empty());
    EXPECT_EQ(result.cardinality(), 0);

    AggregateFunctionGuard restored_again(function.get());
    serialize_restored_state(*function, restored.data(), arena, &restored_again);
    BitmapValue again_result = read_bitmap_result(*function, restored_again.data());
    EXPECT_TRUE(again_result.empty());
    EXPECT_EQ(again_result.cardinality(), 0);
}

TEST(AggregateFunctionOrthogonalBitmapTest, StringKeyIntersectSerializeAfterRestoreAndMerge) {
    auto bitmap_type = std::make_shared<DataTypeBitMap>();
    auto string_type = std::make_shared<DataTypeString>();
    auto function =
            make_orth_function("orthogonal_bitmap_intersect",
                               {bitmap_type, string_type, string_type, string_type}, bitmap_type);
    ASSERT_NE(function, nullptr);

    Arena arena;
    std::vector<ColumnPtr> held;
    AggregateFunctionGuard left(function.get());
    AggregateFunctionGuard right(function.get());
    add_string_key_row(*function, left.data(), arena, &held,
                       BitmapValue(std::vector<uint64_t> {1, 2, 3}), "c", {"c", "d"});
    add_string_key_row(*function, left.data(), arena, &held,
                       BitmapValue(std::vector<uint64_t> {2, 3, 4}), "d", {"c", "d"});
    add_string_key_row(*function, right.data(), arena, &held,
                       BitmapValue(std::vector<uint64_t> {1, 2, 3}), "c", {"c", "d"});
    add_string_key_row(*function, right.data(), arena, &held,
                       BitmapValue(std::vector<uint64_t> {2, 3, 4}), "d", {"c", "d"});
    EXPECT_EQ(read_bitmap_result(*function, left.data()).to_string(), "2,3");

    auto left_bytes = ColumnString::create();
    auto right_bytes = ColumnString::create();
    serialize_state(*function, left.data(), left_bytes.get());
    serialize_state(*function, right.data(), right_bytes.get());

    AggregateFunctionGuard restored_left(function.get());
    AggregateFunctionGuard restored_right(function.get());
    deserialize_state(*function, restored_left.data(), *left_bytes, arena);
    deserialize_state(*function, restored_right.data(), *right_bytes, arena);
    EXPECT_EQ(read_bitmap_result(*function, restored_left.data()).to_string(), "2,3");

    AggregateFunctionGuard restored_again(function.get());
    serialize_restored_state(*function, restored_left.data(), arena, &restored_again);
    EXPECT_EQ(read_bitmap_result(*function, restored_again.data()).to_string(), "2,3");

    function->merge(restored_left.data(), restored_right.data(), arena);
    EXPECT_EQ(read_bitmap_result(*function, restored_left.data()).to_string(), "2,3");
    AggregateFunctionGuard merged_again(function.get());
    serialize_restored_state(*function, restored_left.data(), arena, &merged_again);
    EXPECT_EQ(read_bitmap_result(*function, merged_again.data()).to_string(), "2,3");

    held.clear();
    AggregateFunctionGuard empty_state(function.get());
    add_string_key_row(*function, empty_state.data(), arena, &held, BitmapValue {}, "a",
                       {"a", "b"});
    add_string_key_row(*function, empty_state.data(), arena, &held, BitmapValue {}, "b",
                       {"a", "b"});
    auto empty_bytes = ColumnString::create();
    serialize_state(*function, empty_state.data(), empty_bytes.get());
    AggregateFunctionGuard empty_restored(function.get());
    deserialize_state(*function, empty_restored.data(), *empty_bytes, arena);
    AggregateFunctionGuard empty_again(function.get());
    serialize_restored_state(*function, empty_restored.data(), arena, &empty_again);
    BitmapValue empty_result = read_bitmap_result(*function, empty_again.data());
    EXPECT_TRUE(empty_result.empty());
    EXPECT_EQ(empty_result.cardinality(), 0);
}

TEST(AggregateFunctionOrthogonalBitmapTest, IntKeyIntersectTwoPhaseEmptyAndSerializeAfterRestore) {
    auto bitmap_type = std::make_shared<DataTypeBitMap>();
    auto int_type = std::make_shared<DataTypeInt32>();
    auto function = make_orth_function("orthogonal_bitmap_intersect",
                                       {bitmap_type, int_type, int_type, int_type}, bitmap_type);
    ASSERT_NE(function, nullptr);

    Arena arena;
    AggregateFunctionGuard state(function.get());
    add_int_key_row(*function, state.data(), arena, BitmapValue {}, 1, {1, 2});
    add_int_key_row(*function, state.data(), arena, BitmapValue {}, 2, {1, 2});
    EXPECT_TRUE(read_bitmap_result(*function, state.data()).empty());

    auto serialized = ColumnString::create();
    serialize_state(*function, state.data(), serialized.get());
    AggregateFunctionGuard restored(function.get());
    deserialize_state(*function, restored.data(), *serialized, arena);
    BitmapValue restored_result = read_bitmap_result(*function, restored.data());
    EXPECT_TRUE(restored_result.empty());
    EXPECT_EQ(restored_result.cardinality(), 0);

    AggregateFunctionGuard restored_again(function.get());
    serialize_restored_state(*function, restored.data(), arena, &restored_again);
    BitmapValue again_result = read_bitmap_result(*function, restored_again.data());
    EXPECT_TRUE(again_result.empty());
    EXPECT_EQ(again_result.cardinality(), 0);

    AggregateFunctionGuard nonempty(function.get());
    add_int_key_row(*function, nonempty.data(), arena, BitmapValue(std::vector<uint64_t> {1, 2, 3}),
                    1, {1, 2});
    add_int_key_row(*function, nonempty.data(), arena, BitmapValue(std::vector<uint64_t> {2, 3, 4}),
                    2, {1, 2});
    EXPECT_EQ(read_bitmap_result(*function, nonempty.data()).to_string(), "2,3");
    auto nonempty_bytes = ColumnString::create();
    serialize_state(*function, nonempty.data(), nonempty_bytes.get());
    AggregateFunctionGuard nonempty_restored(function.get());
    deserialize_state(*function, nonempty_restored.data(), *nonempty_bytes, arena);
    AggregateFunctionGuard nonempty_again(function.get());
    serialize_restored_state(*function, nonempty_restored.data(), arena, &nonempty_again);
    EXPECT_EQ(read_bitmap_result(*function, nonempty_again.data()).to_string(), "2,3");
}

TEST(AggregateFunctionOrthogonalBitmapTest, StringKeyExprCalculateSerializeAfterRestore) {
    auto bitmap_type = std::make_shared<DataTypeBitMap>();
    auto string_type = std::make_shared<DataTypeString>();
    auto function = make_orth_function("orthogonal_bitmap_expr_calculate",
                                       {bitmap_type, string_type, string_type}, bitmap_type);
    ASSERT_NE(function, nullptr);

    Arena arena;
    std::vector<ColumnPtr> held;
    AggregateFunctionGuard state(function.get());
    add_string_key_row(*function, state.data(), arena, &held,
                       BitmapValue(std::vector<uint64_t> {1, 2, 3}), "c", {"c&d"});
    add_string_key_row(*function, state.data(), arena, &held,
                       BitmapValue(std::vector<uint64_t> {2, 3, 4}), "d", {"c&d"});
    EXPECT_EQ(read_bitmap_result(*function, state.data()).to_string(), "2,3");

    auto serialized = ColumnString::create();
    serialize_state(*function, state.data(), serialized.get());
    AggregateFunctionGuard restored(function.get());
    deserialize_state(*function, restored.data(), *serialized, arena);
    EXPECT_EQ(read_bitmap_result(*function, restored.data()).to_string(), "2,3");

    AggregateFunctionGuard restored_again(function.get());
    serialize_restored_state(*function, restored.data(), arena, &restored_again);
    EXPECT_EQ(read_bitmap_result(*function, restored_again.data()).to_string(), "2,3");
}

TEST(AggregateFunctionOrthogonalBitmapTest, StringKeyIntersectCountSerializeAfterRestore) {
    auto bitmap_type = std::make_shared<DataTypeBitMap>();
    auto string_type = std::make_shared<DataTypeString>();
    auto int64_type = std::make_shared<DataTypeInt64>();
    auto function =
            make_orth_function("orthogonal_bitmap_intersect_count",
                               {bitmap_type, string_type, string_type, string_type}, int64_type);
    ASSERT_NE(function, nullptr);

    Arena arena;
    std::vector<ColumnPtr> held;
    AggregateFunctionGuard empty_state(function.get());
    add_string_key_row(*function, empty_state.data(), arena, &held, BitmapValue {}, "a",
                       {"a", "b"});
    add_string_key_row(*function, empty_state.data(), arena, &held, BitmapValue {}, "b",
                       {"a", "b"});
    EXPECT_EQ(read_count_result(*function, empty_state.data()), 0);

    auto empty_bytes = ColumnString::create();
    serialize_state(*function, empty_state.data(), empty_bytes.get());
    AggregateFunctionGuard empty_restored(function.get());
    deserialize_state(*function, empty_restored.data(), *empty_bytes, arena);
    EXPECT_EQ(read_count_result(*function, empty_restored.data()), 0);
    AggregateFunctionGuard empty_again(function.get());
    serialize_restored_state(*function, empty_restored.data(), arena, &empty_again);
    EXPECT_EQ(read_count_result(*function, empty_again.data()), 0);

    held.clear();
    AggregateFunctionGuard nonempty_state(function.get());
    add_string_key_row(*function, nonempty_state.data(), arena, &held,
                       BitmapValue(std::vector<uint64_t> {1, 2, 3}), "c", {"c", "d"});
    add_string_key_row(*function, nonempty_state.data(), arena, &held,
                       BitmapValue(std::vector<uint64_t> {2, 3, 4}), "d", {"c", "d"});
    EXPECT_EQ(read_count_result(*function, nonempty_state.data()), 2);

    auto nonempty_bytes = ColumnString::create();
    serialize_state(*function, nonempty_state.data(), nonempty_bytes.get());
    AggregateFunctionGuard nonempty_restored(function.get());
    deserialize_state(*function, nonempty_restored.data(), *nonempty_bytes, arena);
    EXPECT_EQ(read_count_result(*function, nonempty_restored.data()), 2);
    AggregateFunctionGuard nonempty_again(function.get());
    serialize_restored_state(*function, nonempty_restored.data(), arena, &nonempty_again);
    EXPECT_EQ(read_count_result(*function, nonempty_again.data()), 2);
}

TEST(AggregateFunctionOrthogonalBitmapTest, StringKeyTwoPhaseStoredEmptySet) {
    // Stored BITMAP columns decode with unbounded deserialize(src). A legacy
    // zero-member SET payload is {SET, count=0}; that reader now normalizes it
    // to EMPTY. Two-phase string-key aggregation of those stored empties must
    // return a non-NULL empty bitmap after serialize / deserialize.
    const std::string empty_set = {static_cast<char>(BitmapTypeCode::SET), '\0'};
    BitmapValue stored_empty;
    ASSERT_TRUE(stored_empty.deserialize(empty_set.data()));
    EXPECT_TRUE(stored_empty.empty());
    EXPECT_EQ(stored_empty.cardinality(), 0);
    EXPECT_EQ(stored_empty.get_type_code(), BitmapTypeCode::EMPTY);

    auto bitmap_type = std::make_shared<DataTypeBitMap>();
    auto string_type = std::make_shared<DataTypeString>();
    auto intersect =
            make_orth_function("orthogonal_bitmap_intersect",
                               {bitmap_type, string_type, string_type, string_type}, bitmap_type);
    ASSERT_NE(intersect, nullptr);

    Arena arena;
    std::vector<ColumnPtr> held;
    AggregateFunctionGuard intersect_state(intersect.get());
    add_string_key_row(*intersect, intersect_state.data(), arena, &held, stored_empty, "a",
                       {"a", "b"});
    add_string_key_row(*intersect, intersect_state.data(), arena, &held, stored_empty, "b",
                       {"a", "b"});
    EXPECT_TRUE(read_bitmap_result(*intersect, intersect_state.data()).empty());

    auto intersect_bytes = ColumnString::create();
    serialize_state(*intersect, intersect_state.data(), intersect_bytes.get());
    AggregateFunctionGuard intersect_restored(intersect.get());
    deserialize_state(*intersect, intersect_restored.data(), *intersect_bytes, arena);
    BitmapValue intersect_result = read_bitmap_result(*intersect, intersect_restored.data());
    EXPECT_TRUE(intersect_result.empty());
    EXPECT_EQ(intersect_result.cardinality(), 0);

    AggregateFunctionGuard intersect_again(intersect.get());
    serialize_restored_state(*intersect, intersect_restored.data(), arena, &intersect_again);
    BitmapValue intersect_again_result = read_bitmap_result(*intersect, intersect_again.data());
    EXPECT_TRUE(intersect_again_result.empty());
    EXPECT_EQ(intersect_again_result.cardinality(), 0);

    auto expr = make_orth_function("orthogonal_bitmap_expr_calculate",
                                   {bitmap_type, string_type, string_type}, bitmap_type);
    ASSERT_NE(expr, nullptr);
    held.clear();
    AggregateFunctionGuard expr_state(expr.get());
    add_string_key_row(*expr, expr_state.data(), arena, &held, stored_empty, "a", {"a"});
    EXPECT_TRUE(read_bitmap_result(*expr, expr_state.data()).empty());

    auto expr_bytes = ColumnString::create();
    serialize_state(*expr, expr_state.data(), expr_bytes.get());
    AggregateFunctionGuard expr_restored(expr.get());
    deserialize_state(*expr, expr_restored.data(), *expr_bytes, arena);
    BitmapValue expr_result = read_bitmap_result(*expr, expr_restored.data());
    EXPECT_TRUE(expr_result.empty());
    EXPECT_EQ(expr_result.cardinality(), 0);

    AggregateFunctionGuard expr_again(expr.get());
    serialize_restored_state(*expr, expr_restored.data(), arena, &expr_again);
    BitmapValue expr_again_result = read_bitmap_result(*expr, expr_again.data());
    EXPECT_TRUE(expr_again_result.empty());
    EXPECT_EQ(expr_again_result.cardinality(), 0);
}

TEST(AggregateFunctionOrthogonalBitmapTest, StringKeyExprCalculateCountSerializeAfterRestore) {
    auto bitmap_type = std::make_shared<DataTypeBitMap>();
    auto string_type = std::make_shared<DataTypeString>();
    auto int64_type = std::make_shared<DataTypeInt64>();
    auto function = make_orth_function("orthogonal_bitmap_expr_calculate_count",
                                       {bitmap_type, string_type, string_type}, int64_type);
    ASSERT_NE(function, nullptr);

    Arena arena;
    std::vector<ColumnPtr> held;
    AggregateFunctionGuard state(function.get());
    add_string_key_row(*function, state.data(), arena, &held,
                       BitmapValue(std::vector<uint64_t> {1, 2, 3}), "c", {"c&d"});
    add_string_key_row(*function, state.data(), arena, &held,
                       BitmapValue(std::vector<uint64_t> {2, 3, 4}), "d", {"c&d"});
    EXPECT_EQ(read_count_result(*function, state.data()), 2);

    auto serialized = ColumnString::create();
    serialize_state(*function, state.data(), serialized.get());
    AggregateFunctionGuard restored(function.get());
    deserialize_state(*function, restored.data(), *serialized, arena);
    EXPECT_EQ(read_count_result(*function, restored.data()), 2);

    AggregateFunctionGuard restored_again(function.get());
    serialize_restored_state(*function, restored.data(), arena, &restored_again);
    EXPECT_EQ(read_count_result(*function, restored_again.data()), 2);
}

} // namespace doris
