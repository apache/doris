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

#include "exprs/function/function_python_udf.h"

#include <gtest/gtest.h>

#include <memory>

#include "exprs/function_context.h"
#include "udf/python/python_udf_client.h"

namespace doris {

TEST(PythonFunctionCallTest, CloseThreadLocalClient) {
    using Scope = FunctionContext::FunctionStateScope;
    TFunction fn;
    PythonFunctionCall call(fn, {}, nullptr);
    auto ctx = FunctionContext::create_context(nullptr, nullptr, {});
    ASSERT_TRUE(call.close(ctx.get(), Scope::THREAD_LOCAL).ok());

    // Keep the context as the sole owner so ASAN detects access after the state is cleared.
    ctx->set_function_state(Scope::THREAD_LOCAL, std::make_shared<PythonUDFClient>());
    ctx->set_function_state(Scope::FRAGMENT_LOCAL, std::make_shared<PythonUDFClient>());
    ASSERT_TRUE(call.close(ctx.get(), Scope::FRAGMENT_LOCAL).ok());
    ASSERT_NE(ctx->get_function_state(Scope::FRAGMENT_LOCAL), nullptr);
    ASSERT_NE(ctx->get_function_state(Scope::THREAD_LOCAL), nullptr);

    ASSERT_TRUE(call.close(ctx.get(), Scope::THREAD_LOCAL).ok());
    EXPECT_EQ(ctx->get_function_state(Scope::THREAD_LOCAL), nullptr);
    EXPECT_TRUE(call.close(ctx.get(), Scope::THREAD_LOCAL).ok());
}

} // namespace doris
