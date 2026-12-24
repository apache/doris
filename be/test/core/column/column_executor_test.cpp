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

#include "core/column/column_executor.h"

#include <gtest/gtest.h>

#include <array>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>

#include "core/column/prepared_view.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "testutil/column_helper.h"

namespace doris::column_executor_test {

using column_execution::ColumnBuilder;

Block result_block(const DataTypePtr& type) {
    Block block;
    block.insert({type->create_column(), type, "result"});
    return block;
}

constexpr auto identity_int = [](Int32 value) { return value; };

// A deleted copy constructor verifies that executor inputs are passed by reference.
class NonCopyableView {
public:
    explicit NonCopyableView(const ColumnView<TYPE_INT>& view) : _view(view) {}
    NonCopyableView(const NonCopyableView&) = delete;
    NonCopyableView& operator=(const NonCopyableView&) = delete;

    size_t size() const { return _view.size(); }
    bool is_null_at(size_t row) const { return _view.is_null_at(row); }
    bool only_null() const { return _view.only_null(); }
    Int32 value_at(size_t row) {
        ++value_calls;
        return _view.value_at(row);
    }

    size_t value_calls = 0;

private:
    ColumnView<TYPE_INT> _view;
};

struct MissingSizeView {
    [[maybe_unused]] bool is_null_at(size_t) const;
    [[maybe_unused]] bool only_null() const;
    [[maybe_unused]] Int32 value_at(size_t);
};

struct MissingNullView {
    [[maybe_unused]] size_t size() const;
    [[maybe_unused]] bool only_null() const;
    [[maybe_unused]] Int32 value_at(size_t);
};

struct MissingValueView {
    [[maybe_unused]] size_t size() const;
    [[maybe_unused]] bool is_null_at(size_t) const;
    [[maybe_unused]] bool only_null() const;
};

struct MissingOnlyNullView {
    [[maybe_unused]] size_t size() const;
    [[maybe_unused]] bool is_null_at(size_t) const;
    [[maybe_unused]] Int32 value_at(size_t);
};

static_assert(ColumnExecutionView<ColumnView<TYPE_INT>>);
static_assert(ColumnExecutionView<const ColumnView<TYPE_INT>>);
static_assert(ColumnExecutionView<PreparedView<TYPE_INT, decltype(identity_int)>>);
static_assert(ColumnExecutionView<NonCopyableView>);
static_assert(!ColumnExecutionView<MissingSizeView>);
static_assert(!ColumnExecutionView<MissingNullView>);
static_assert(!ColumnExecutionView<MissingValueView>);
static_assert(!ColumnExecutionView<MissingOnlyNullView>);
static_assert(ColumnExecutionKernel<TYPE_INT, decltype(identity_int), ColumnView<TYPE_INT>>);
static_assert(!ColumnExecutionKernel<TYPE_INT, decltype(identity_int), ColumnView<TYPE_STRING>>);
static_assert(!ColumnExecutionKernel<TYPE_INT, decltype([](Int32) {}), ColumnView<TYPE_INT>>);
static_assert(!ColumnExecutionKernel<TYPE_INT, decltype([](Int32) { return std::string {}; }),
                                     ColumnView<TYPE_INT>>);

TEST(ColumnExecutorTest, RawUnaryViewNeedsNoPreparationWrapper) {
    auto column = ColumnHelper::create_nullable_column<DataTypeInt32>({2, -1, 4}, {0, 1, 0});
    const auto input = ColumnView<TYPE_INT>::create(column);
    int kernel_calls = 0;
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(ColumnExecutor::execute_unary<TYPE_INT>(block, 0, 3, input, [&](Int32 value) {
                    ++kernel_calls;
                    return value * 2;
                }).ok());
    auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_EQ(output.value_at(0), 4);
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_EQ(output.value_at(2), 8);
    EXPECT_EQ(kernel_calls, 2);
}

TEST(ColumnExecutorTest, AllNineBinaryShapes) {
    const std::array<ColumnPtr, 3> columns {
            ColumnHelper::create_column<DataTypeInt32>({1, 2}),
            ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({3}), 2),
            ColumnHelper::create_nullable_column<DataTypeInt32>({4, 5}, {1, 0})};
    for (const auto& lhs : columns) {
        for (const auto& rhs : columns) {
            const auto left = ColumnView<TYPE_INT>::create(lhs);
            const auto right = ColumnView<TYPE_INT>::create(rhs);
            auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
            auto status = ColumnExecutor::execute_binary<TYPE_INT>(
                    block, 0, 2, left, right, [](Int32 a, Int32 b) { return a - b; });
            ASSERT_TRUE(status.ok()) << status;
            const auto result = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
            for (size_t row = 0; row < 2; ++row) {
                bool is_null = lhs->is_null_at(row) || rhs->is_null_at(row);
                ASSERT_EQ(result.is_null_at(row), is_null);
                if (!is_null) {
                    EXPECT_EQ(result.value_at(row), left.value_at(row) - right.value_at(row));
                }
            }
        }
    }
}

TEST(ColumnExecutorTest, RawBinaryViewsHandleConstNullable) {
    ColumnPtr left_column =
            ColumnConst::create(ColumnHelper::create_nullable_column<DataTypeInt32>({5}, {0}), 3);
    auto right_column = ColumnHelper::create_nullable_column<DataTypeInt32>({2, -1, 4}, {0, 1, 0});
    auto left = ColumnView<TYPE_INT>::create(left_column);
    auto right = ColumnView<TYPE_INT>::create(right_column);
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(ColumnExecutor::execute_binary<TYPE_INT>(block, 0, 3, left, right,
                                                         [](Int32 a, Int32 b) { return a + b; })
                        .ok());
    auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_EQ(output.value_at(0), 7);
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_EQ(output.value_at(2), 9);
}

TEST(ColumnExecutorTest, BinaryPreparedStringsSkipEitherNullAndBorrowCallable) {
    auto strings = ColumnHelper::create_nullable_column<DataTypeString>(
            {"", "bad", "bad", "bad", std::string("a\0b", 3)}, {0, 1, 0, 1, 0});
    auto numbers =
            ColumnHelper::create_nullable_column<DataTypeInt32>({7, 8, 9, 10, 11}, {0, 0, 1, 1, 0});
    int calls = 0;
    auto left = make_prepared_view(ColumnView<TYPE_STRING>::create(strings),
                                   [state = std::make_unique<int>(0), &calls](StringRef s) {
                                       EXPECT_NE(s.to_string(), "bad");
                                       calls = ++*state;
                                       return static_cast<Int32>(s.size);
                                   });
    auto right = ColumnView<TYPE_INT>::create(numbers);
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    auto add = [](Int32 x, Int32 y) { return x + y; };
    ASSERT_TRUE(ColumnExecutor::execute_binary<TYPE_INT>(block, 0, 5, left, right, add).ok());
    EXPECT_EQ(calls, 2);
    const auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_FALSE(output.is_null_at(0));
    EXPECT_EQ(output.value_at(0), 7);
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_TRUE(output.is_null_at(2));
    EXPECT_TRUE(output.is_null_at(3));
    EXPECT_FALSE(output.is_null_at(4));
    EXPECT_EQ(output.value_at(4), 14);
}

TEST(ColumnExecutorTest, CustomBinaryViewKeepsShortCircuitNullChecks) {
    struct RightView : NonCopyableView {
        using NonCopyableView::NonCopyableView;
        bool is_null_at(size_t row) const {
            EXPECT_NE(row, 0);
            return NonCopyableView::is_null_at(row);
        }
    };
    auto a = ColumnHelper::create_nullable_column<DataTypeInt32>({-1, 2}, {1, 0});
    auto b = ColumnHelper::create_column<DataTypeInt32>({3, 4});
    auto left = ColumnView<TYPE_INT>::create(a);
    RightView right(ColumnView<TYPE_INT>::create(b));
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    auto add = [](Int32 x, Int32 y) { return x + y; };
    ASSERT_TRUE(ColumnExecutor::execute_binary<TYPE_INT>(block, 0, 2, left, right, add).ok());
    EXPECT_EQ(right.value_calls, 1);
    const auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_TRUE(output.is_null_at(0));
    EXPECT_EQ(output.value_at(1), 6);
}

TEST(ColumnExecutorTest, MixedBinaryViewsKeepPreparedCacheInCaller) {
    struct ParsedNumber {
        Int32 value;
    };
    ColumnPtr string_column =
            ColumnConst::create(ColumnHelper::create_column<DataTypeString>({"12"}), 3);
    auto raw_column = ColumnHelper::create_nullable_column<DataTypeInt32>({1, -1, 3}, {0, 1, 0});
    int prepare_calls = 0;
    auto prepared = make_prepared_view(ColumnView<TYPE_STRING>::create(string_column),
                                       [&](StringRef value) {
                                           ++prepare_calls;
                                           return ParsedNumber {std::stoi(value.to_string())};
                                       });
    auto raw = ColumnView<TYPE_INT>::create(raw_column);
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(
            ColumnExecutor::execute_binary<TYPE_INT>(
                    block, 0, 3, prepared, raw, [](ParsedNumber a, Int32 b) { return a.value + b; })
                    .ok());
    auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_EQ(output.value_at(0), 13);
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_EQ(output.value_at(2), 15);
    EXPECT_EQ(prepared.value_at(0).value, 12);
    EXPECT_EQ(prepare_calls, 1);
}

TEST(ColumnExecutorTest, RawConstNullSkipsPreparedInvalidConstant) {
    ColumnPtr null_column =
            ColumnConst::create(ColumnHelper::create_nullable_column<DataTypeInt32>({0}, {1}), 3);
    ColumnPtr invalid_column =
            ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({-1}), 3);
    auto raw = ColumnView<TYPE_INT>::create(null_column);
    int prepare_calls = 0;
    auto prepared =
            make_prepared_view(ColumnView<TYPE_INT>::create(invalid_column), [&](Int32) -> Int32 {
                ++prepare_calls;
                throw std::invalid_argument("invalid constant");
            });
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(ColumnExecutor::execute_binary<TYPE_INT>(block, 0, 3, raw, prepared,
                                                         [](Int32 a, Int32 b) { return a + b; })
                        .ok());
    EXPECT_TRUE(block.get_by_position(0).column->only_null());
    EXPECT_EQ(prepare_calls, 0);
}

TEST(ColumnExecutorTest, MixedTernaryViewsSkipComplementaryNulls) {
    auto first_column = ColumnHelper::create_nullable_column<DataTypeInt32>({2, -1, 4}, {0, 1, 0});
    auto second_column = ColumnHelper::create_column<DataTypeInt32>({3, -1, -1});
    auto third_column = ColumnHelper::create_nullable_column<DataTypeInt32>({5, 6, -1}, {0, 0, 1});
    auto first = ColumnView<TYPE_INT>::create(first_column);
    int prepare_calls = 0;
    auto second = make_prepared_view(ColumnView<TYPE_INT>::create(second_column), [&](Int32 value) {
        ++prepare_calls;
        if (value < 0) {
            throw std::invalid_argument("invalid input");
        }
        return value * 2;
    });
    auto third = ColumnView<TYPE_INT>::create(third_column);
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(ColumnExecutor::execute_ternary<TYPE_INT>(
                        block, 0, 3, first, second, third,
                        [](Int32 a, Int32 b, Int32 c) { return a + b + c; })
                        .ok());
    auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_EQ(output.value_at(0), 13);
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_TRUE(output.is_null_at(2));
    EXPECT_EQ(prepare_calls, 1);
}

TEST(ColumnExecutorTest, MinimalNonCopyableViewIsPassedByReference) {
    auto column = ColumnHelper::create_nullable_column<DataTypeInt32>({2, -1, 4}, {0, 1, 0});
    NonCopyableView input(ColumnView<TYPE_INT>::create(column));
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(ColumnExecutor::execute_unary<TYPE_INT>(block, 0, 3, input, identity_int).ok());
    EXPECT_EQ(input.value_calls, 2);
    auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_EQ(output.value_at(0), 2);
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_EQ(output.value_at(2), 4);
}

TEST(ColumnExecutorTest, ConstPreparationIsLazyAndCached) {
    int prepare_calls = 0;
    ColumnPtr column = ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({7}), 4);
    auto prepared = make_prepared_view(ColumnView<TYPE_INT>::create(column), [&](Int32 value) {
        ++prepare_calls;
        return value * 2;
    });
    EXPECT_EQ(prepare_calls, 0);
    EXPECT_EQ(prepared.value_at(3), 14);
    EXPECT_EQ(prepared.value_at(0), 14);
    EXPECT_EQ(prepare_calls, 1);
}

TEST(ColumnExecutorTest, PreparedOnlyNullDelegatesWithoutPreparation) {
    auto column = ColumnHelper::create_nullable_column<DataTypeInt32>({-1, -1}, {1, 1});
    auto view = ColumnView<TYPE_INT>::create(column);
    int prepare_calls = 0;
    auto prepared = make_prepared_view(view, [&](Int32 value) {
        ++prepare_calls;
        return value;
    });
    EXPECT_EQ(prepared.only_null(), view.only_null());
    EXPECT_TRUE(prepared.only_null());
    EXPECT_EQ(prepare_calls, 0);
}

TEST(ColumnExecutorTest, BinarySkipsNullPayloadAndPreparesConstOnce) {
    auto left_column = ColumnHelper::create_nullable_column<DataTypeInt32>({-1, 3, 5}, {1, 0, 0});
    ColumnPtr right_column =
            ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({2}), 3);
    int left_calls = 0;
    int right_calls = 0;
    auto left = make_prepared_view(ColumnView<TYPE_INT>::create(left_column), [&](Int32 value) {
        ++left_calls;
        if (value < 0) {
            throw std::invalid_argument("invalid input");
        }
        return value;
    });
    auto right = make_prepared_view(ColumnView<TYPE_INT>::create(right_column), [&](Int32 value) {
        ++right_calls;
        return value;
    });
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(ColumnExecutor::execute_binary<TYPE_INT>(block, 0, 3, left, right,
                                                         [](Int32 a, Int32 b) { return a + b; })
                        .ok());
    auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_TRUE(output.is_null_at(0));
    EXPECT_EQ(output.value_at(1), 5);
    EXPECT_EQ(output.value_at(2), 7);
    EXPECT_EQ(left_calls, 2);
    EXPECT_EQ(right_calls, 1);
}

TEST(ColumnExecutorTest, ConstNullSkipsInvalidConstPreparation) {
    ColumnPtr null_column =
            ColumnConst::create(ColumnHelper::create_nullable_column<DataTypeInt32>({0}, {1}), 3);
    ColumnPtr invalid_column =
            ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({-1}), 3);
    auto left = make_prepared_view(ColumnView<TYPE_INT>::create(null_column), identity_int);
    int prepare_calls = 0;
    auto right =
            make_prepared_view(ColumnView<TYPE_INT>::create(invalid_column), [&](Int32) -> Int32 {
                ++prepare_calls;
                throw std::invalid_argument("invalid constant");
            });
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(ColumnExecutor::execute_binary<TYPE_INT>(block, 0, 3, left, right,
                                                         [](Int32 a, Int32 b) { return a + b; })
                        .ok());
    EXPECT_TRUE(block.get_by_position(0).column->only_null());
    EXPECT_EQ(block.get_by_position(0).column->size(), 3);
    EXPECT_EQ(prepare_calls, 0);
}

TEST(ColumnExecutorTest, FlatNullOnlyAndComplementaryMapsNeverExecute) {
    for (const auto& left_map : {NullMap {1, 1, 1}, NullMap {1, 0, 1}}) {
        auto left_column = ColumnHelper::create_nullable_column<DataTypeInt32>(
                {-1, -1, -1}, {left_map[0], left_map[1], left_map[2]});
        auto right_column =
                ColumnHelper::create_nullable_column<DataTypeInt32>({-1, -1, -1}, {0, 1, 0});
        int prepare_calls = 0;
        auto prepare = [&](Int32) -> Int32 {
            ++prepare_calls;
            throw std::invalid_argument("NULL payload must not be prepared");
        };
        auto left = make_prepared_view(ColumnView<TYPE_INT>::create(left_column), prepare);
        auto right = make_prepared_view(ColumnView<TYPE_INT>::create(right_column), prepare);
        auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
        ASSERT_TRUE(ColumnExecutor::execute_binary<TYPE_INT>(block, 0, 3, left, right,
                                                             [](Int32 a, Int32 b) { return a + b; })
                            .ok());
        EXPECT_TRUE(block.get_by_position(0).column->only_null());
        EXPECT_EQ(prepare_calls, 0);
    }
}

TEST(ColumnExecutorTest, UnaryUsesExplicitRowCountAndKeepsNullableOutput) {
    auto column = ColumnHelper::create_column<DataTypeInt32>({1, 2, 3});
    auto prepared = make_prepared_view(ColumnView<TYPE_INT>::create(column), identity_int);
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(ColumnExecutor::execute_unary<TYPE_INT>(block, 0, 2, prepared, [](Int32 value) {
                    return value * 2;
                }).ok());
    const auto& output_column = block.get_by_position(0).column;
    EXPECT_NE(check_and_get_column<ColumnNullable>(output_column.get()), nullptr);
    auto output = ColumnView<TYPE_INT>::create(output_column);
    EXPECT_EQ(output.size(), 2);
    EXPECT_FALSE(output.is_null_at(0));
    EXPECT_FALSE(output.is_null_at(1));
    EXPECT_EQ(output.value_at(0), 2);
    EXPECT_EQ(output.value_at(1), 4);
}

TEST(ColumnExecutorTest, TernaryHandlesConstNullable) {
    ColumnPtr first_column =
            ColumnConst::create(ColumnHelper::create_nullable_column<DataTypeInt32>({4}, {0}), 2);
    auto second_column = ColumnHelper::create_nullable_column<DataTypeInt32>({2, -1}, {0, 1});
    auto third_column = ColumnHelper::create_column<DataTypeInt32>({1, 3});
    auto first = make_prepared_view(ColumnView<TYPE_INT>::create(first_column), identity_int);
    auto second = make_prepared_view(ColumnView<TYPE_INT>::create(second_column), identity_int);
    auto third = make_prepared_view(ColumnView<TYPE_INT>::create(third_column), identity_int);
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    ASSERT_TRUE(ColumnExecutor::execute_ternary<TYPE_INT>(
                        block, 0, 2, first, second, third,
                        [](Int32 a, Int32 b, Int32 c) { return a + b + c; })
                        .ok());
    auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_EQ(output.value_at(0), 7);
    EXPECT_TRUE(output.is_null_at(1));
}

TEST(ColumnExecutorTest, EmptyInputDoesNotPrepare) {
    auto column = ColumnHelper::create_column<DataTypeInt32>({});
    int prepare_calls = 0;
    auto prepared = make_prepared_view(ColumnView<TYPE_INT>::create(column), [&](Int32 value) {
        ++prepare_calls;
        return value;
    });
    auto block = result_block(std::make_shared<DataTypeInt32>());
    ASSERT_TRUE(ColumnExecutor::execute_unary<TYPE_INT>(block, 0, 0, prepared, identity_int).ok());
    EXPECT_EQ(block.get_by_position(0).column->size(), 0);
    EXPECT_EQ(prepare_calls, 0);
}

TEST(ColumnExecutorTest, InvalidNonNullPreparationPropagates) {
    auto column = ColumnHelper::create_column<DataTypeInt32>({-1});
    auto prepared = make_prepared_view(ColumnView<TYPE_INT>::create(column), [](Int32) -> Int32 {
        throw std::invalid_argument("invalid input");
    });
    auto block = result_block(std::make_shared<DataTypeInt32>());
    EXPECT_THROW((void)ColumnExecutor::execute_unary<TYPE_INT>(block, 0, 1, prepared, identity_int),
                 std::invalid_argument);
    EXPECT_EQ(block.get_by_position(0).column->size(), 0);
}

TEST(ColumnExecutorTest, StringBuilderCopiesDataAndWritesNullOffsets) {
    auto builder = ColumnBuilder<TYPE_STRING>::create(
            make_nullable(std::make_shared<DataTypeString>()), 3);
    std::string value = "abc";
    builder.append_value(StringRef(value.data(), value.size()));
    value[0] = 'z';
    builder.append_null();
    builder.append_value(StringRef("", 0));
    auto column = builder.finalize();
    auto output = ColumnView<TYPE_STRING>::create(column);
    EXPECT_EQ(output.value_at(0).to_string(), "abc");
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_EQ(output.value_at(2).size, 0);
}

TEST(ColumnExecutorTest, DecimalBuilderPreservesScale) {
    auto builder =
            ColumnBuilder<TYPE_DECIMAL32>::create(std::make_shared<DataTypeDecimal32>(9, 3), 1);
    builder.set_value(0, Decimal32(1234));
    auto column = builder.finalize();
    const auto& decimal = assert_cast<const ColumnDecimal32&>(*column);
    EXPECT_EQ(decimal.get_scale(), 3);
    EXPECT_EQ(decimal.get_data()[0], Decimal32(1234));
}

#ifndef NDEBUG
TEST(ColumnExecutorTest, NonNullableBuilderRejectsNull) {
    auto builder = ColumnBuilder<TYPE_INT>::create(std::make_shared<DataTypeInt32>(), 1);
    EXPECT_DEATH(builder.set_null(0), "non-nullable result");
    auto strings = ColumnBuilder<TYPE_STRING>::create(std::make_shared<DataTypeString>(), 1);
    EXPECT_DEATH(strings.append_null(), "non-nullable result");
}
#endif

TEST(ColumnExecutorTest, NonNullableResultChecksOnlyExecutedRows) {
    auto column = ColumnHelper::create_nullable_column<DataTypeInt32>({7, 8}, {0, 1});
    auto raw = ColumnView<TYPE_INT>::create(column);
    auto prepared = make_prepared_view(raw, identity_int);
    auto block = result_block(std::make_shared<DataTypeInt32>());
    auto run = [&](size_t rows) {
        return ColumnExecutor::execute_unary<TYPE_INT>(block, 0, rows, prepared, identity_int);
    };
    ASSERT_TRUE(run(1).ok());
    EXPECT_EQ(block.get_by_position(0).column->get_int(0), 7);
#ifndef NDEBUG
    EXPECT_DEATH((void)run(2), "NULL input requires a nullable result");
#else
    EXPECT_THROW((void)run(2), Exception);
#endif
}

TEST(ColumnExecutorTest, FixedWidthBuilderWritesEachRowOnceOutOfOrder) {
    auto builder =
            ColumnBuilder<TYPE_INT>::create(make_nullable(std::make_shared<DataTypeInt32>()), 3);
    builder.set_value(2, 30);
    builder.set_null(0);
    builder.set_value(1, 20);
    auto column = builder.finalize();
    auto output = ColumnView<TYPE_INT>::create(column);
    EXPECT_EQ(output.size(), 3);
    EXPECT_TRUE(output.is_null_at(0));
    EXPECT_EQ(output.value_at(0), 0);
    EXPECT_FALSE(output.is_null_at(1));
    EXPECT_EQ(output.value_at(1), 20);
    EXPECT_FALSE(output.is_null_at(2));
    EXPECT_EQ(output.value_at(2), 30);
}

TEST(ColumnExecutorTest, StringExecutorAppendsInRowOrder) {
    auto input_column = ColumnHelper::create_nullable_column<DataTypeString>(
            {"first", "ignored", "last"}, {0, 1, 0});
    auto input = ColumnView<TYPE_STRING>::create(input_column);
    for (auto type : {TYPE_STRING, TYPE_VARCHAR, TYPE_CHAR}) {
        auto block = result_block(make_nullable(std::make_shared<DataTypeString>(5, type)));
        ASSERT_TRUE(
                ColumnExecutor::execute_unary<TYPE_STRING>(block, 0, 3, input, [](StringRef value) {
                    return value;
                }).ok());
        const auto& result = block.get_by_position(0);
        EXPECT_EQ(result.type->get_primitive_type(), type);
        auto output = ColumnView<TYPE_STRING>::create(result.column);
        EXPECT_EQ(output.value_at(0).to_string(), "first");
        EXPECT_TRUE(output.is_null_at(1));
        EXPECT_EQ(output.value_at(2).to_string(), "last");
    }
}

TEST(ColumnExecutorTest, OptionalCombinesKernelAndInputNulls) {
    auto left_column =
            ColumnHelper::create_nullable_column<DataTypeInt32>({12, -1, 20, 24}, {0, 1, 0, 0});
    auto right_column = ColumnHelper::create_column<DataTypeInt32>({3, 2, 0, 4});
    auto left = ColumnView<TYPE_INT>::create(left_column);
    auto right = ColumnView<TYPE_INT>::create(right_column);
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    int calls = 0;
    auto divide = [&](Int32 a, Int32 b) -> std::optional<Int32> {
        ++calls;
        EXPECT_GT(a, 0);
        if (b == 0) {
            return std::nullopt;
        }
        return a / b;
    };
    ASSERT_TRUE(ColumnExecutor::execute_binary<TYPE_INT>(block, 0, 4, left, right, divide).ok());
    EXPECT_EQ(calls, 3);
    const auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_FALSE(output.is_null_at(0));
    EXPECT_EQ(output.value_at(0), 4);
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_TRUE(output.is_null_at(2));
    EXPECT_FALSE(output.is_null_at(3));
    EXPECT_EQ(output.value_at(3), 6);
}

TEST(ColumnExecutorTest, OptionalStringWithFlatInput) {
    auto column = ColumnHelper::create_column<DataTypeString>({"first", "", "last"});
    auto input = ColumnView<TYPE_STRING>::create(column);
    auto block = result_block(make_nullable(std::make_shared<DataTypeString>()));
    auto nonempty = [](StringRef s) -> std::optional<StringRef> {
        if (s.size == 0) {
            return std::nullopt;
        }
        return s;
    };
    ASSERT_TRUE(ColumnExecutor::execute_unary<TYPE_STRING>(block, 0, 3, input, nonempty).ok());
    const auto output = ColumnView<TYPE_STRING>::create(block.get_by_position(0).column);
    EXPECT_EQ(output.value_at(0).to_string(), "first");
    EXPECT_FALSE(output.is_null_at(0));
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_EQ(output.value_at(1).size, 0);
    EXPECT_FALSE(output.is_null_at(2));
    EXPECT_EQ(output.value_at(2).to_string(), "last");
}

TEST(ColumnExecutorTest, OptionalStringBorrowsPreparedArgument) {
    auto column = ColumnHelper::create_column<DataTypeInt32>({1, 2});
    auto input = make_prepared_view(ColumnView<TYPE_INT>::create(column), [](Int32 n) {
        return std::string(128, static_cast<char>('a' + n));
    });
    auto block = result_block(make_nullable(std::make_shared<DataTypeString>()));
    auto borrow = [](const std::string& text) -> std::optional<StringRef> {
        return StringRef(text.data(), text.size());
    };
    ASSERT_TRUE(ColumnExecutor::execute_unary<TYPE_STRING>(block, 0, 2, input, borrow).ok());
    const auto output = ColumnView<TYPE_STRING>::create(block.get_by_position(0).column);
    EXPECT_EQ(output.value_at(0).to_string(), std::string(128, 'b'));
    EXPECT_EQ(output.value_at(1).to_string(), std::string(128, 'c'));
}

TEST(ColumnExecutorTest, TernaryBorrowsMoveOnlyPreparedValues) {
    auto column = ColumnHelper::create_column<DataTypeInt32>({1, 2, 3});
    ColumnPtr constant = ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({7}), 3);
    auto plain = ColumnView<TYPE_INT>::create(column);
    auto first =
            make_prepared_view(plain, [](Int32 value) { return std::make_unique<Int32>(value); });
    int calls = 0;
    auto second = make_prepared_view(ColumnView<TYPE_INT>::create(constant), [&](Int32 value) {
        ++calls;
        return std::make_unique<Int32>(value);
    });
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    auto add = [](const auto& a, const auto& b, Int32 c) -> std::optional<Int32> {
        if (c == 2) {
            return std::nullopt;
        }
        return *a + *b + c;
    };
    ASSERT_TRUE(
            ColumnExecutor::execute_ternary<TYPE_INT>(block, 0, 3, first, second, plain, add).ok());
    EXPECT_EQ(calls, 1);
    const auto output = ColumnView<TYPE_INT>::create(block.get_by_position(0).column);
    EXPECT_EQ(output.value_at(0), 9);
    EXPECT_TRUE(output.is_null_at(1));
    EXPECT_EQ(output.value_at(2), 13);
}

TEST(ColumnExecutorTest, EmptyPrefixSkipsPreparationEvenForConstantInputs) {
    ColumnPtr column = ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({1}), 3);
    auto raw = ColumnView<TYPE_INT>::create(column);
    auto prepared = make_prepared_view(
            raw, [](Int32) -> Int32 { throw std::invalid_argument("unexpected preparation"); });
    auto block = result_block(make_nullable(std::make_shared<DataTypeInt32>()));
    auto fail = [](auto...) -> Int32 { throw std::invalid_argument("unexpected execution"); };
    ASSERT_TRUE(ColumnExecutor::execute_binary<TYPE_INT>(block, 0, 0, raw, prepared, fail).ok());
    EXPECT_EQ(block.get_by_position(0).column->size(), 0);
    EXPECT_TRUE(block.get_by_position(0).column->is_nullable());
    ASSERT_TRUE(
            ColumnExecutor::execute_ternary<TYPE_INT>(block, 0, 0, raw, raw, prepared, fail).ok());
    EXPECT_EQ(block.get_by_position(0).column->size(), 0);
}

} // namespace doris::column_executor_test
