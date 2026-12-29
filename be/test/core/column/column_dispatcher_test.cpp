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

#include "core/column/column_dispatcher.h"

#include <gtest/gtest.h>

#include <array>
#include <functional>
#include <memory>
#include <type_traits>

#include "core/data_type/data_type_number.h"
#include "testutil/column_helper.h"

namespace doris::column_dispatcher_test {

TEST(ColumnDispatcherTest, VisitEveryShapeOnceAndReturnCallbackResult) {
    const std::array<ColumnPtr, 6> columns {
            ColumnHelper::create_column<DataTypeInt32>({10, 11, 12}),
            ColumnConst::create(ColumnHelper::create_column<DataTypeInt32>({20}), 3),
            ColumnHelper::create_nullable_column<DataTypeInt32>({30, -1, 32}, {0, 1, 0}),
            ColumnConst::create(ColumnHelper::create_nullable_column<DataTypeInt32>({40}, {0}), 3),
            ColumnConst::create(ColumnHelper::create_nullable_column<DataTypeInt32>({50}, {1}), 3),
            ColumnHelper::create_nullable_column<DataTypeInt32>({1, 2, 3}, {1, 1, 1})};
    constexpr std::array sums {33, 60, 62, 120, 0, 0};
    for (size_t i = 0; i < columns.size(); ++i) {
        int calls = 0;
        auto sum =
                ColumnDispatcher::dispatch_column<TYPE_INT>(columns[i], [&]<typename V>(V& view) {
                    ++calls;
                    EXPECT_EQ(V::is_const, i == 1 || i == 3 || i == 4);
                    EXPECT_EQ(V::is_nullable, i == 2 || i >= 4);
                    EXPECT_EQ(view.size(), 3);
                    int total = 0;
                    for (size_t j = 0; j < view.size(); ++j) {
                        if (!view.is_null_at(j)) {
                            total += view.value_at(j);
                        }
                    }
                    return total;
                });
        EXPECT_EQ(sum, sums[i]);
        EXPECT_EQ(calls, 1);
    }
}

TEST(ColumnDispatcherTest, EmptyViewReturnsReference) {
    auto column = ColumnHelper::create_column<DataTypeInt32>({});
    const auto view = ColumnView<TYPE_INT>::create(column);
    int calls = 0;
    auto& result = ColumnDispatcher::dispatch_column(view, [&](auto& input) -> int& {
        EXPECT_EQ(input.size(), 0);
        return ++calls;
    });
    EXPECT_EQ(&result, &calls);
    EXPECT_EQ(calls, 1);
}

TEST(ColumnDispatcherTest, IdentityMaterializesTemporaryElements) {
    const std::array<ColumnPtr, 2> columns {
            ColumnHelper::create_column<DataTypeInt32>({7, 8}),
            ColumnHelper::create_nullable_column<DataTypeInt32>({7, 8}, {0, 1})};
    for (const auto& column : columns) {
        auto prepared = make_prepared_view(ColumnView<TYPE_INT>::create(column), std::identity {});
        ColumnDispatcher::dispatch_column(prepared, []<typename View>(View& view) {
            using Result = decltype(view.value_at(0));
            static_assert(std::is_same_v<Result,
                                         std::conditional_t<View::is_const, const Int32&, Int32>>);
            EXPECT_EQ(view.value_at(0), 7);
        });
    }
}

TEST(ColumnDispatcherTest, PreparedDispatchBorrowsMoveOnlyCallableAndConstant) {
    ColumnPtr column =
            ColumnConst::create(ColumnHelper::create_nullable_column<DataTypeInt32>({7}, {0}), 3);
    int calls = 0;
    auto prepared = make_prepared_view(ColumnView<TYPE_INT>::create(column),
                                       [offset = std::make_unique<int>(1), &calls](Int32 value) {
                                           ++calls;
                                           return std::make_unique<Int32>(value + *offset);
                                       });
    const Int32* address = nullptr;
    auto inspect = [&]<typename V>(V& view) {
        using Value = decltype(view.value_at(0));
        if constexpr (V::is_const) {
            static_assert(std::is_same_v<Value, const std::unique_ptr<Int32>&>);
            const auto& value = view.value_at(2);
            EXPECT_EQ(*value, 8);
            address = value.get();
        } else {
            static_assert(std::is_same_v<Value, std::unique_ptr<Int32>>);
            ADD_FAILURE() << "Expected a normalized constant";
        }
    };
    ColumnDispatcher::dispatch_column(prepared, inspect);
    EXPECT_EQ(prepared.value_at(0).get(), address);
    ColumnDispatcher::dispatch_column(prepared, inspect);
    EXPECT_EQ(calls, 1);
}

} // namespace doris::column_dispatcher_test
