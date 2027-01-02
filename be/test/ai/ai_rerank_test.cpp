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

#include "exprs/function/ai/ai_rerank.h"

#include <gtest/gtest.h>

#include "core/column/column_struct.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/value/jsonb_value.h"
#include "exprs/function/simple_function_factory.h"
#include "runtime/runtime_profile.h"
#include "service/http/ev_http_server.h"
#include "service/http/http_channel.h"
#include "service/http/http_handler.h"
#include "testutil/column_helper.h"

namespace doris {

TEST(AI_RERANK_TEST, RegisteredFunctionWithConstantColumns) {
    class Handler : public HttpHandler {
    public:
        void handle(HttpRequest* request) override {
            HttpChannel::send_reply(request, HttpStatus::OK,
                                    R"({"results":[{"index":0,"relevance_score":0.75}]})");
        }
    } handler;
    EvHttpServer server(0);
    ASSERT_TRUE(server.register_handler(POST, "/rerank", &handler));
    server.start();
    TAIResource resource;
    resource.endpoint = "http://127.0.0.1:" + std::to_string(server.get_real_port()) + "/rerank";
    resource.provider_type = "LOCAL";
    resource.model_name = "model";
    resource.max_retries = 0;
    TQueryOptions options;
    options.__set_execution_timeout(10);
    TNetworkAddress fe;
    fe.hostname = "127.0.0.1";
    fe.port = 9020;
    auto query = QueryContext::create({}, ExecEnv::GetInstance(), options, fe, true, fe,
                                      QuerySource::INTERNAL_FRONTEND);
    query->set_ai_resources({{"r", resource}});
    options.__set_enable_profile(true);
    TQueryGlobals globals;
    RuntimeState state(TUniqueId(), 0, options, globals, nullptr, query.get());
    auto ctx = FunctionContext::create_context(&state, {}, {});
    auto text = std::make_shared<DataTypeString>();
    auto array = std::make_shared<DataTypeArray>(make_nullable(text));
    JsonBinaryValue option;
    ASSERT_TRUE(option.from_json_string(R"({"top_n":1})").ok());
    constexpr size_t rows = 3;
    for (bool nullable : {false, true}) {
        for (bool with_option : {false, true}) {
            Block block;
            auto add = [&](ColumnPtr column, DataTypePtr type, const char* name) {
                if (nullable) {
                    column = make_nullable(column);
                    type = make_nullable(type);
                }
                block.insert({ColumnConst::create(column, rows), type, name});
            };
            add(ColumnHelper::create_column<DataTypeString>({"r"}), text, "resource");
            add(ColumnHelper::create_column<DataTypeString>({"q"}), text, "query");
            auto docs = make_nullable(ColumnHelper::create_column<DataTypeString>({"a"}));
            add(ColumnArray::create(docs, ColumnOffset64::create(1, 1)), array, "documents");
            ColumnNumbers args {0, 1, 2};
            if (with_option) {
                auto parameters = ColumnString::create();
                parameters->insert_data(option.value(), option.size());
                add(std::move(parameters), std::make_shared<DataTypeJsonb>(), "option");
                args.push_back(3);
            }
            auto output = FunctionAIRerank().get_nested_return_type_impl({});
            if (nullable) {
                output = make_nullable(output);
            }
            auto function = SimpleFunctionFactory::instance().get_function(
                    "ai_rerank", block.get_columns_with_type_and_name(), output);
            ASSERT_NE(function, nullptr);
            ASSERT_TRUE(function->is_use_default_implementation_for_constants());
            block.insert({nullptr, output, "result"});
            auto status = function->execute(ctx.get(), block, args, args.size(), rows);
            ASSERT_TRUE(status.ok()) << status.to_string();
            const auto& column = block.get_by_position(args.size()).column;
            ASSERT_TRUE(is_column_const(*column));
            auto result = column->convert_to_full_column_if_const();
            ASSERT_EQ(rows, result->size());
            EXPECT_EQ(nullable, result->is_nullable());
            const auto& arrays = assert_cast<const ColumnArray&>(*remove_nullable(result));
            const auto& entries =
                    assert_cast<const ColumnStruct&>(*remove_nullable(arrays.get_data_ptr()));
            auto scores = remove_nullable(entries.get_column_ptr(1));
            for (size_t row = 0; row < rows; ++row) {
                EXPECT_FALSE(result->is_null_at(row));
                ASSERT_EQ(1, arrays.size_at(row));
                EXPECT_EQ(0.75, assert_cast<const ColumnFloat64&>(*scores).get_data()[row]);
            }
        }
    }
    auto* profile = query->get_ai_statistics(state.fragment_id())->profile();
    EXPECT_EQ(4, profile->get_counter("AIFunctionRequestCount")->value());
    EXPECT_EQ(4 * rows, profile->get_counter("AIFunctionInputRows")->value());
}

TEST(AI_RERANK_TEST, EmptyAndNullInputsSkipRequests) {
    TQueryOptions options;
    options.__set_execution_timeout(5);
    TNetworkAddress fe;
    fe.hostname = "127.0.0.1";
    fe.port = 9020;
    auto query = QueryContext::create({}, ExecEnv::GetInstance(), options, fe, true, fe,
                                      QuerySource::INTERNAL_FRONTEND);
    TAIResource resource;
    resource.provider_type = "LOCAL";
    resource.endpoint = "http://127.0.0.1:1/v1/completions";
    resource.max_retries = 0;
    query->set_ai_resources({{"r", resource}});
    options.__set_enable_profile(true);
    TQueryGlobals globals;
    RuntimeState state(TUniqueId(), 0, options, globals, nullptr, query.get());
    auto ctx = FunctionContext::create_context(&state, {}, {});
    FunctionAIRerank function;
    EXPECT_TRUE(function.is_variadic());
    EXPECT_EQ(0, function.get_number_of_arguments());
    EXPECT_EQ((ColumnNumbers {0, 3}), function.get_arguments_that_are_always_constant());
    EXPECT_TRUE(function.use_default_implementation_for_constants());
    Block invalid;
    EXPECT_EQ(ErrorCode::INVALID_ARGUMENT,
              function.execute_impl(ctx.get(), invalid, {0, 1}, 2, 4).code());
    EXPECT_EQ(ErrorCode::INVALID_ARGUMENT,
              function.execute_impl(ctx.get(), invalid, {0, 1, 2, 3, 4}, 5, 4).code());
    AIResource config(resource);
    function.normalize_endpoint(config);
    EXPECT_EQ(resource.endpoint, config.endpoint);

    auto text = std::make_shared<DataTypeString>();
    auto array = std::make_shared<DataTypeArray>(make_nullable(text));
    auto json = make_nullable(std::make_shared<DataTypeJsonb>());
    auto output = make_nullable(function.get_nested_return_type_impl({}));
    auto docs = ColumnHelper::create_column<DataTypeString>({"", "", "a", "b"});
    auto flags = ColumnUInt8::create();
    auto offsets = ColumnOffset64::create();
    for (int value : {1, 1, 0, 0}) {
        flags->insert_value(value);
    }
    for (int value : {0, 2, 3, 4}) {
        offsets->insert_value(value);
    }
    auto arrays = ColumnArray::create(ColumnNullable::create(std::move(docs), std::move(flags)),
                                      std::move(offsets));
    auto queries = ColumnHelper::create_column<DataTypeString>({"q", "q", "q", "q"});
    auto query_nulls = ColumnUInt8::create(4, 0);
    query_nulls->get_data()[2] = 1;
    auto doc_nulls = ColumnUInt8::create(4, 0);
    doc_nulls->get_data()[3] = 1;
    Block block;
    block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeString>({"r"}), 4), text,
                  "resource"});
    block.insert({ColumnNullable::create(std::move(queries), std::move(query_nulls)),
                  make_nullable(text), "query"});
    block.insert({ColumnNullable::create(std::move(arrays), std::move(doc_nulls)),
                  make_nullable(array), "documents"});
    block.insert({nullptr, output, "result"});
    auto status = function.execute_impl(ctx.get(), block, {0, 1, 2}, 3, 4);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(3).column);
    const auto& values = assert_cast<const ColumnArray&>(result.get_nested_column());
    for (size_t row = 0; row < 4; ++row) {
        EXPECT_EQ(row >= 2, result.is_null_at(row));
        EXPECT_EQ(0, values.size_at(row));
    }

    block.get_by_position(3) = {json->create_column_const(4, Field()), json, "option"};
    block.insert({nullptr, output, "result"});
    status = function.execute_impl(ctx.get(), block, {0, 1, 2, 3}, 4, 4);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(block.get_by_position(4).column->only_null());
    auto nullable_text = make_nullable(text);
    block.get_by_position(0) = {nullable_text->create_column_const(4, Field()), nullable_text,
                                "resource"};
    status = function.execute_impl(ctx.get(), block, {0, 1, 2}, 4, 4);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(block.get_by_position(4).column->only_null());
    auto* profile = query->get_ai_statistics(state.fragment_id())->profile();
    EXPECT_EQ(12, profile->get_counter("AIFunctionInputRows")->value());
    EXPECT_EQ(10, profile->get_counter("AIFunctionSkippedNullRows")->value());
    EXPECT_EQ(0, profile->get_counter("AIFunctionRequestCount")->value());
}

} // namespace doris
