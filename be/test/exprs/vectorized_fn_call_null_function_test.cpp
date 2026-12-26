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

#include "core/column/column.h"
#include "exprs/vectorized_fn_call.h"

namespace doris {

// A VectorizedFnCall that has not been prepared has a null _function.
// These tests make sure it does not crash the process in that state.
TEST(VectorizedFnCallNullFunctionTest, is_constant_with_null_function) {
    VectorizedFnCall call;
    EXPECT_FALSE(call.is_constant());
}

TEST(VectorizedFnCallNullFunctionTest, is_blockable_with_null_function) {
    VectorizedFnCall call;
    EXPECT_FALSE(call.is_blockable());
}

TEST(VectorizedFnCallNullFunctionTest, execute_with_null_function_returns_error) {
    VectorizedFnCall call;
    ColumnPtr result_column;
    Status st = call.execute_column_impl(nullptr, nullptr, nullptr, 1, result_column);
    EXPECT_FALSE(st.ok());
    EXPECT_NE(st.to_string().find("not prepared"), std::string::npos);
}

} // namespace doris
