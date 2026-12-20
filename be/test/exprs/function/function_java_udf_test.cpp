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

#include "core/column/column_string.h"
#include "core/data_type/data_type_string.h"
#include "exprs/function_context.h"
#include "runtime/exec_env.h"
#include "runtime/query_context.h"
#include "runtime/runtime_state.h"

namespace doris {

TEST(JavaFunctionCallTest, PrepareSelectedAiResource) {
    TNetworkAddress fe;
    fe.__set_hostname("127.0.0.1");
    fe.__set_port(9020);
    auto query = QueryContext::create({}, ExecEnv::GetInstance(), {}, fe, true, fe,
                                      QuerySource::INTERNAL_FRONTEND);
    RuntimeState state;
    state._query_ctx = query.get();
    auto type = std::make_shared<DataTypeString>();
    auto context = FunctionContext::create_context(&state, type, {type});
    TJavaUdfExecutorCtorParams params;
    params.fn.__set_use_ai_resource(false);
    ASSERT_TRUE(context->set_udf_prepare_params(params).ok());
    EXPECT_FALSE(params.__isset.prepare_params);

    params.fn.__set_use_ai_resource(true);
    EXPECT_FALSE(context->set_udf_prepare_params(params).ok());

    auto name = ColumnString::create();
    name->insert_data("selected", 8);
    context->set_constant_cols({std::make_shared<ConstantExprResult>(std::move(name))});
    EXPECT_FALSE(context->set_udf_prepare_params(params).ok());

    TAIResource other;
    other.__set_model_name("other-model");
    query->set_ai_resources({{"other", other}});
    EXPECT_FALSE(context->set_udf_prepare_params(params).ok());
    EXPECT_FALSE(params.__isset.prepare_params);

    TAIResource selected;
    selected.__set_endpoint("http://localhost:8000");
    selected.__set_provider_type("LOCAL");
    selected.__set_model_name("model");
    selected.__set_max_retries(2);
    selected.__set_retry_delay_second(1);
    selected.__set_embed_api_key("embedding-only");
    query->set_ai_resources({{"other", other}, {"selected", selected}});
    ASSERT_TRUE(context->set_udf_prepare_params(params).ok());
    ASSERT_TRUE(params.__isset.prepare_params);
    ASSERT_TRUE(params.prepare_params.__isset.ai_resource);
    const auto& resource = params.prepare_params.ai_resource;
    EXPECT_EQ(5, resource.size());
    EXPECT_EQ("model", resource.at("model_name"));
    EXPECT_EQ("2", resource.at("max_retries"));
    EXPECT_EQ("1", resource.at("retry_delay_second"));
    EXPECT_FALSE(resource.contains("api_key"));
    EXPECT_FALSE(resource.contains("embed_api_key"));

    selected.__set_api_key("general-only");
    query->set_ai_resources({{"selected", selected}});
    ASSERT_TRUE(context->set_udf_prepare_params(params).ok());
    EXPECT_EQ("general-only", params.prepare_params.ai_resource.at("api_key"));
}

} // namespace doris
