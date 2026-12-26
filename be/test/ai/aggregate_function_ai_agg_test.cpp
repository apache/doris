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

#include "exprs/aggregate/aggregate_function_ai_agg.h"

#include <gmock/gmock-matchers.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "core/arena.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/value/jsonb_value.h"
#include "exprs/aggregate/aggregate_function_simple_factory.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "service/http/ev_http_server.h"
#include "service/http/http_channel.h"
#include "service/http/http_client.h"
#include "service/http/http_handler.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {

// declare function
void register_aggregate_function_ai_agg(AggregateFunctionSimpleFactory& factory);

class MockHttpClient : public HttpClient {
public:
    curl_slist* get() { return this->_header_list; }

private:
    std::unordered_map<std::string, std::string> _headers;
    std::string _content_type;
};

class AggregateFunctionAIAggTest : public ::testing::Test {
public:
    void SetUp() override {
        _runtime_state = std::make_unique<MockRuntimeState>();
        _query_ctx = _runtime_state->_query_ctx_uptr;

        AggregateFunctionSimpleFactory factory;
        register_aggregate_function_ai_agg(factory);
        _factory = &factory;

        _data_types = {std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>(),
                       std::make_shared<DataTypeString>()};

        _agg_function = _factory->get("ai_agg", _data_types, nullptr, false, -1);
        ASSERT_TRUE(_agg_function != nullptr);

        _agg_function->set_query_context(_query_ctx.get());
    }

    void TearDown() override { unsetenv("AI_TEST_RESULT"); }

protected:
    void check_streaming_null_rows(int version, bool all_null);

    std::unique_ptr<MockRuntimeState> _runtime_state;
    std::shared_ptr<QueryContext> _query_ctx;
    AggregateFunctionSimpleFactory* _factory;
    DataTypes _data_types;
    AggregateFunctionPtr _agg_function;
    Arena _arena;
};

TEST_F(AggregateFunctionAIAggTest, add_test) {
    auto resource_col = ColumnString::create();
    auto text_col = ColumnString::create();
    auto task_col = ColumnString::create();

    resource_col->insert_data("mock_resource", 13);
    text_col->insert_data("Hello world", 11);
    task_col->insert_data("summarize this text", 19);

    std::unique_ptr<char[]> memory(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    _agg_function->create(place);

    const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};
    _agg_function->add(place, columns, 0, _arena);

    const auto& data = *reinterpret_cast<const AggregateFunctionAIAggData*>(place);
    EXPECT_TRUE(data.inited);
    EXPECT_EQ(data.get_task(), "summarize this text");
    EXPECT_EQ(data.data.size(), 11); // "Hello world"

    _agg_function->destroy(place);
}

TEST_F(AggregateFunctionAIAggTest, multiple_add_test) {
    auto resource_col = ColumnString::create();
    auto text_col = ColumnString::create();
    auto task_col = ColumnString::create();

    std::vector<std::string> texts = {"First text", "Second text", "Third text"};

    for (const auto& text : texts) {
        resource_col->insert_data("mock_resource", 13);
        text_col->insert_data(text.c_str(), text.size());
        task_col->insert_data("summarize", 9);
    }

    std::unique_ptr<char[]> memory(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    _agg_function->create(place);
    const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};
    for (size_t i = 0; i < texts.size(); ++i) {
        _agg_function->add(place, columns, i, _arena);
    }

    const auto& data = *reinterpret_cast<const AggregateFunctionAIAggData*>(place);
    EXPECT_TRUE(data.inited);
    EXPECT_EQ(data.get_task(), "summarize");
    std::string expected = "First text\nSecond text\nThird text";
    std::string actual(reinterpret_cast<const char*>(data.data.data()), data.data.size());
    EXPECT_EQ(actual, expected);

    _agg_function->destroy(place);
}

TEST_F(AggregateFunctionAIAggTest, merge_test) {
    std::unique_ptr<char[]> memory1(new char[_agg_function->size_of_data()]);
    std::unique_ptr<char[]> memory2(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place1 = memory1.get();
    AggregateDataPtr place2 = memory2.get();

    _agg_function->create(place1);
    _agg_function->create(place2);

    auto resource_col1 = ColumnString::create();
    auto text_col1 = ColumnString::create();
    auto task_col1 = ColumnString::create();

    resource_col1->insert_data("mock_resource", 13);
    text_col1->insert_data("First part", 10);
    task_col1->insert_data("analyze", 7);

    const IColumn* columns1[3] = {resource_col1.get(), text_col1.get(), task_col1.get()};
    _agg_function->add(place1, columns1, 0, _arena);

    auto resource_col2 = ColumnString::create();
    auto text_col2 = ColumnString::create();
    auto task_col2 = ColumnString::create();

    resource_col2->insert_data("mock_resource", 13);
    text_col2->insert_data("Second part", 11);
    task_col2->insert_data("analyze", 7);

    const IColumn* columns2[3] = {resource_col2.get(), text_col2.get(), task_col2.get()};
    _agg_function->add(place2, columns2, 0, _arena);

    _agg_function->merge(place1, place2, _arena);

    const auto& data = *reinterpret_cast<const AggregateFunctionAIAggData*>(place1);
    std::string actual(reinterpret_cast<const char*>(data.data.data()), data.data.size());
    std::string expected = "First part\nSecond part";
    EXPECT_EQ(actual, expected);

    _agg_function->destroy(place1);
    _agg_function->destroy(place2);
}

TEST_F(AggregateFunctionAIAggTest, serialize_deserialize_test) {
    std::unique_ptr<char[]> memory1(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place1 = memory1.get();
    _agg_function->create(place1);

    auto resource_col = ColumnString::create();
    auto text_col = ColumnString::create();
    auto task_col = ColumnString::create();

    resource_col->insert_data("mock_resource", 13);
    text_col->insert_data("Test data for serialization", 28);
    task_col->insert_data("process", 7);

    const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};
    _agg_function->add(place1, columns, 0, _arena);

    auto serialize_column = _agg_function->create_serialize_column();
    _agg_function->serialize_without_key_to_column(place1, *serialize_column);

    std::unique_ptr<char[]> memory2(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place2 = memory2.get();
    _agg_function->create(place2);

    _agg_function->deserialize_and_merge_from_column(place2, *serialize_column, _arena);

    const auto& data1 = *reinterpret_cast<const AggregateFunctionAIAggData*>(place1);
    const auto& data2 = *reinterpret_cast<const AggregateFunctionAIAggData*>(place2);

    EXPECT_EQ(data1.inited, data2.inited);
    std::string str1(reinterpret_cast<const char*>(data1.data.data()), data1.data.size());
    std::string str2(reinterpret_cast<const char*>(data2.data.data()), data2.data.size());
    EXPECT_EQ(str1, str2);

    _agg_function->destroy(place1);
    _agg_function->destroy(place2);
}

TEST(AggregateFunctionAIAggOptionTest, ReadLegacyResourceState) {
    for (bool with_effort : {false, true}) {
        auto column = ColumnString::create();
        BufferWritable out(*column);
        out.write_binary(std::string("input"));
        out.write_binary(true);
        out.write_binary(std::string("summarize"));
        out.write_binary(std::string("http://localhost/v1/chat/completions"));
        out.write_binary(std::string("OPENAI"));
        out.write_binary(std::string("test-model"));
        out.write_binary(std::string("key"));
        out.write_binary(0.75);
        out.write_binary(int64_t {4096});
        out.write_binary(int32_t {3});
        out.write_binary(int32_t {2});
        out.write_binary(std::string("2023-06-01"));
        out.write_binary(int32_t {768});
        if (with_effort) {
            out.write_binary(std::string("high"));
        }
        out.commit();

        BufferReadable in(column->get_data_at(0));
        AggregateFunctionAIAggData state;
        state.read(in);
        EXPECT_FALSE(in.has_remaining());
        EXPECT_EQ("summarize", state.get_task());
        EXPECT_EQ(3, state._ai_config.max_retries);
        EXPECT_EQ(2, state._ai_config.retry_delay_second);
        EXPECT_EQ("2023-06-01", state._ai_config.anthropic_version);
        EXPECT_TRUE(state._option.empty());
    }
}

TEST(AggregateFunctionAIAggOptionTest, MergeAndSerialize) {
    TQueryOptions options;
    options.__set_execution_timeout(5);
    options.__set_ai_context_window_size(4096);
    TNetworkAddress fe;
    fe.hostname = "127.0.0.1";
    fe.port = 9020;
    auto query = QueryContext::create({}, ExecEnv::GetInstance(), options, fe, true, fe,
                                      QuerySource::INTERNAL_FRONTEND);
    TAIResource resource;
    resource.provider_type = "OPENAI";
    resource.endpoint = "http://127.0.0.1:1/v1/chat/completions";
    resource.max_retries = 0;
    query->set_ai_resources({{"r", resource}});
    auto text = std::make_shared<DataTypeString>();
    auto json = std::make_shared<DataTypeJsonb>();
    auto name = ColumnHelper::create_column<DataTypeString>({"r"});
    auto input = ColumnHelper::create_column<DataTypeString>({"a", "b"});
    auto task = ColumnHelper::create_column<DataTypeString>({"summarize"});
    const std::string value = R"({"temperature":0.25})";
    JsonBinaryValue binary;
    ASSERT_TRUE(binary.from_json_string(value).ok());
    Arena arena;
    for (bool jsonb : {false, true}) {
        DataTypes types {text, text, text};
        if (jsonb) {
            types.push_back(json);
        } else {
            types.push_back(text);
        }
        AggregateFunctionAIAgg function(types);
        function.set_query_context(query.get());
        auto option = ColumnString::create();
        option->insert_data(jsonb ? binary.value() : value.data(),
                            jsonb ? binary.size() : value.size());
        const IColumn* columns[] = {name.get(), input.get(), task.get(), option.get()};
        std::vector<char> place(function.size_of_data()), merged(function.size_of_data());
        function.create(place.data());
        function.create(merged.data());
        function.add_batch_single_place(2, place.data(), columns, arena);
        auto serialized = function.create_serialize_column();
        function.serialize_without_key_to_column(place.data(), *serialized);
        function.deserialize_and_merge_from_column(merged.data(), *serialized, arena);
        auto& state = function.data(merged.data());
        EXPECT_EQ(value, state._option);
        EXPECT_EQ("summarize", state.get_task());
        function.reset(merged.data());
        EXPECT_TRUE(state._option.empty());
        auto nullable = make_nullable(types.back());
        auto nulls = nullable->create_column_const(2, Field());
        columns[3] = nulls.get();
        function.add(merged.data(), columns, 0, arena);
        EXPECT_FALSE(state.inited);
        EXPECT_TRUE(state._option.empty());
        if (!jsonb) {
            auto invalid = ColumnHelper::create_column<DataTypeString>({"[]"});
            columns[3] = invalid.get();
            EXPECT_THROW(function.add(merged.data(), columns, 0, arena), Exception);
        }
        function.destroy(merged.data());
        function.destroy(place.data());
    }
}

TEST_F(AggregateFunctionAIAggTest, reset_test) {
    std::unique_ptr<char[]> memory(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    _agg_function->create(place);

    auto resource_col = ColumnString::create();
    auto text_col = ColumnString::create();
    auto task_col = ColumnString::create();

    resource_col->insert_data("mock_resource", 13);
    text_col->insert_data("Some text", 9);
    task_col->insert_data("task", 4);

    const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};
    _agg_function->add(place, columns, 0, _arena);

    const auto& data_before = *reinterpret_cast<const AggregateFunctionAIAggData*>(place);
    EXPECT_TRUE(data_before.inited);
    EXPECT_FALSE(data_before.data.empty());

    _agg_function->reset(place);

    const auto& data_after = *reinterpret_cast<const AggregateFunctionAIAggData*>(place);
    EXPECT_FALSE(data_after.inited);
    EXPECT_TRUE(data_after.data.empty());
    EXPECT_TRUE(data_after.get_task().empty());

    _agg_function->destroy(place);
}

TEST_F(AggregateFunctionAIAggTest, empty_data_test) {
    std::unique_ptr<char[]> memory(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    _agg_function->create(place);

    auto resource_col = ColumnString::create();
    auto text_col = ColumnString::create();
    auto task_col = ColumnString::create();

    resource_col->insert_data("mock_resource", 13);
    text_col->insert_data("", 0);
    task_col->insert_data("process", 7);

    const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};
    _agg_function->add(place, columns, 0, _arena);

    const auto& data = *reinterpret_cast<const AggregateFunctionAIAggData*>(place);
    EXPECT_TRUE(data.inited);
    EXPECT_EQ(data.data.size(), 0);

    try {
        ColumnString to;
        _agg_function->insert_result_into(place, to);
    } catch (const Exception& e) {
        EXPECT_EQ(e.code(), ErrorCode::INVALID_ARGUMENT);
        EXPECT_THAT(e.to_string().c_str(), ::testing::EndsWith("data is empty"));
    }

    _agg_function->destroy(place);
}

TEST_F(AggregateFunctionAIAggTest, merge_empty_test) {
    std::unique_ptr<char[]> memory1(new char[_agg_function->size_of_data()]);
    std::unique_ptr<char[]> memory2(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place1 = memory1.get();
    AggregateDataPtr place2 = memory2.get();

    _agg_function->create(place1);
    _agg_function->create(place2);

    auto resource_col = ColumnString::create();
    auto text_col = ColumnString::create();
    auto task_col = ColumnString::create();

    resource_col->insert_data("mock_resource", 13);
    text_col->insert_data("Test data", 9);
    task_col->insert_data("analyze", 7);

    const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};
    _agg_function->add(place1, columns, 0, _arena);

    _agg_function->merge(place1, place2, _arena);

    const auto& data = *reinterpret_cast<const AggregateFunctionAIAggData*>(place1);
    std::string actual(reinterpret_cast<const char*>(data.data.data()), data.data.size());
    EXPECT_EQ(actual, "Test data");

    _agg_function->destroy(place1);
    _agg_function->destroy(place2);
}

TEST_F(AggregateFunctionAIAggTest, return_type_and_name_test) {
    auto return_type = _agg_function->get_return_type();
    EXPECT_TRUE(return_type != nullptr);
    EXPECT_EQ(return_type->get_name(), "String");
    EXPECT_EQ(_agg_function->get_name(), "ai_agg");
}

TEST_F(AggregateFunctionAIAggTest, add_batch_single_place_test) {
    auto resource_col = ColumnString::create();
    auto text_col = ColumnString::create();
    auto task_col = ColumnString::create();

    std::vector<std::string> texts = {"First batch text", "Second batch text", "Third batch text"};

    for (const auto& text : texts) {
        resource_col->insert_data("mock_resource", 13);
        text_col->insert_data(text.c_str(), text.size());
        task_col->insert_data("summarize", 9);
    }

    constexpr size_t batch_size = 3;

    std::unique_ptr<char[]> memory(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    _agg_function->create(place);

    const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};

    _agg_function->add_batch_single_place(batch_size, place, columns, _arena);
    const auto& data = *reinterpret_cast<const AggregateFunctionAIAggData*>(place);
    EXPECT_TRUE(data.inited);
    EXPECT_EQ(data.get_task(), "summarize");

    std::string expected = "First batch text\nSecond batch text\nThird batch text";
    std::string actual(reinterpret_cast<const char*>(data.data.data()), data.data.size());
    EXPECT_EQ(actual, expected);

    _agg_function->destroy(place);
}

TEST_F(AggregateFunctionAIAggTest, add_batch_single_place_multiple_calls_test) {
    auto resource_col = ColumnString::create();
    auto text_col = ColumnString::create();
    auto task_col = ColumnString::create();

    std::vector<std::string> first_batch = {"Initial text 1", "Initial text 2"};
    for (const auto& text : first_batch) {
        resource_col->insert_data("mock_resource", 13);
        text_col->insert_data(text.c_str(), text.size());
        task_col->insert_data("analyze", 7);
    }

    constexpr size_t batch_size = 2;

    std::unique_ptr<char[]> memory(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    _agg_function->create(place);

    const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};

    _agg_function->add_batch_single_place(batch_size, place, columns, _arena);
    auto resource_col2 = ColumnString::create();
    auto text_col2 = ColumnString::create();
    auto task_col2 = ColumnString::create();

    std::vector<std::string> second_batch = {"Additional text 1", "Additional text 2"};
    for (const auto& text : second_batch) {
        resource_col2->insert_data("mock_resource", 13);
        text_col2->insert_data(text.c_str(), text.size());
        task_col2->insert_data("analyze", 7);
    }

    const IColumn* columns2[3] = {resource_col2.get(), text_col2.get(), task_col2.get()};

    _agg_function->add_batch_single_place(batch_size, place, columns2, _arena);

    const auto& data = *reinterpret_cast<const AggregateFunctionAIAggData*>(place);
    EXPECT_TRUE(data.inited);
    EXPECT_EQ(data.get_task(), "analyze");

    std::string expected = "Initial text 1\nInitial text 2\nAdditional text 1\nAdditional text 2";
    std::string actual(reinterpret_cast<const char*>(data.data.data()), data.data.size());
    EXPECT_EQ(actual, expected);

    _agg_function->destroy(place);
}

TEST_F(AggregateFunctionAIAggTest, ai_context_window_size_session_variable_test) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_ai_context_window_size(8);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    query_ctx->set_mock_ai_resource();
    _query_ctx = query_ctx;
    _agg_function->set_query_context(query_ctx.get());

    auto resource_col = ColumnString::create();
    auto text_col = ColumnString::create();
    auto task_col = ColumnString::create();

    resource_col->insert_data("mock_resource", 13);
    text_col->insert_data("abcd", 4);
    task_col->insert_data("summarize", 9);

    resource_col->insert_data("mock_resource", 13);
    text_col->insert_data("efgh", 4);
    task_col->insert_data("summarize", 9);

    std::unique_ptr<char[]> memory(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    _agg_function->create(place);

    const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};
    _agg_function->add(place, columns, 0, _arena);
    _agg_function->add(place, columns, 1, _arena);

    const auto& data = *reinterpret_cast<const AggregateFunctionAIAggData*>(place);
    std::string actual(reinterpret_cast<const char*>(data.data.data()), data.data.size());
    EXPECT_EQ(actual, "this is a mock response\nefgh");

    _agg_function->destroy(place);
}

TEST_F(AggregateFunctionAIAggTest, query_context_is_isolated_between_function_instances_test) {
    TQueryOptions first_query_options = create_fake_query_options();
    first_query_options.__set_ai_context_window_size(8);
    auto first_query_ctx =
            MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), first_query_options);
    first_query_ctx->set_mock_ai_resource();

    TQueryOptions second_query_options = create_fake_query_options();
    second_query_options.__set_ai_context_window_size(1024);
    auto second_query_ctx =
            MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), second_query_options);
    second_query_ctx->set_mock_ai_resource();

    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_ai_agg(factory);
    auto first_agg_function = factory.get("ai_agg", _data_types, nullptr, false, -1);
    auto second_agg_function = factory.get("ai_agg", _data_types, nullptr, false, -1);
    ASSERT_TRUE(first_agg_function != nullptr);
    ASSERT_TRUE(second_agg_function != nullptr);

    first_agg_function->set_query_context(first_query_ctx.get());
    second_agg_function->set_query_context(second_query_ctx.get());

    auto resource_col = ColumnString::create();
    auto text_col = ColumnString::create();
    auto task_col = ColumnString::create();

    resource_col->insert_data("mock_resource", 13);
    text_col->insert_data("abcd", 4);
    task_col->insert_data("summarize", 9);

    resource_col->insert_data("mock_resource", 13);
    text_col->insert_data("efgh", 4);
    task_col->insert_data("summarize", 9);

    std::unique_ptr<char[]> memory(new char[first_agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    first_agg_function->create(place);

    const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};
    first_agg_function->add(place, columns, 0, _arena);
    first_agg_function->add(place, columns, 1, _arena);

    const auto& data = *reinterpret_cast<const AggregateFunctionAIAggData*>(place);
    std::string actual(reinterpret_cast<const char*>(data.data.data()), data.data.size());
    EXPECT_EQ(actual, "this is a mock response\nefgh");

    first_agg_function->destroy(place);
}

TEST_F(AggregateFunctionAIAggTest, gemini_endpoint_normalize_to_generate_content_test) {
    AIResource resource;
    resource.provider_type = "GEMINI";
    resource.model_name = "gemini-pro";
    resource.endpoint = "https://generativelanguage.googleapis.com/v1beta";
    AggregateFunctionAIAggData::normalize_endpoint_for_test(resource);
    EXPECT_EQ(resource.endpoint,
              "https://generativelanguage.googleapis.com/v1beta/models/gemini-pro:generateContent");
}

TEST_F(AggregateFunctionAIAggTest, openai_completions_endpoint_normalize_test) {
    AIResource resource;
    resource.provider_type = "OPENAI";
    resource.endpoint = "https://api.openai.com/v1/completions";
    AggregateFunctionAIAggData::normalize_endpoint_for_test(resource);
    EXPECT_EQ(resource.endpoint, "https://api.openai.com/v1/chat/completions");
}

TEST_F(AggregateFunctionAIAggTest, mock_resource_send_request_test) {
    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> texts = {"test input"};
    std::vector<std::string> task = {"summarize"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);
    auto col_task = ColumnHelper::create_column<DataTypeString>(task);

    std::unique_ptr<char[]> memory(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    _agg_function->create(place);

    const IColumn* columns[3] = {col_resource.get(), col_text.get(), col_task.get()};
    _agg_function->add(place, columns, 0, _arena);

    ColumnString result_column;
    _agg_function->insert_result_into(place, result_column);

    StringRef result_ref = result_column.get_data_at(0);
    std::string result(result_ref.data, result_ref.size);

    _agg_function->destroy(place);
}

TEST_F(AggregateFunctionAIAggTest, EmptyAnthropicContentProducesEmptyString) {
    class Handler : public HttpHandler {
    public:
        void handle(HttpRequest* request) override {
            HttpChannel::send_reply(request, HttpStatus::OK, R"({"content":[]})");
        }
    } handler;
    EvHttpServer server(0);
    ASSERT_TRUE(server.register_handler(POST, "/messages", &handler));
    server.start();
    TAIResource resource;
    resource.provider_type = "ANTHROPIC";
    resource.endpoint = "http://127.0.0.1:" + std::to_string(server.get_real_port()) + "/messages";
    resource.max_retries = 0;
    _query_ctx->set_ai_resources({{"r", resource}});
    auto name = ColumnHelper::create_column<DataTypeString>({"r"});
    auto text = ColumnHelper::create_column<DataTypeString>({"hello"});
    auto task = ColumnHelper::create_column<DataTypeString>({"summarize"});
    const IColumn* columns[] = {name.get(), text.get(), task.get()};
    auto memory = std::make_unique<char[]>(_agg_function->size_of_data());
    _agg_function->create(memory.get());
    _agg_function->add(memory.get(), columns, 0, _arena);
    ColumnString result;
    _agg_function->insert_result_into(memory.get(), result);
    _agg_function->destroy(memory.get());
    ASSERT_EQ(1, result.size());
    EXPECT_EQ(0, result.get_data_at(0).size);
}

TEST_F(AggregateFunctionAIAggTest, openai_responses_preserves_model_output_as_one_result) {
    TAIResource ai_resource;
    ai_resource.provider_type = "OPENAI";
    ai_resource.model_name = "test_model";
    ai_resource.endpoint = "https://api.openai.com/v1/responses";
    _query_ctx->set_ai_resources(
            std::map<std::string, TAIResource> {{"openai_response", ai_resource}});

    const std::vector<std::pair<std::string, std::string>> test_cases = {
            {R"({"object":"response","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"[\"north\",\"south\"]"}]}]})",
             R"(["north","south"])"},
            {R"({"object":"response","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"[]"}]}]})",
             "[]"}};

    for (const auto& [response, expected] : test_cases) {
        setenv("AI_TEST_RESULT", response.c_str(), 1);

        auto resource_col = ColumnString::create();
        auto text_col = ColumnString::create();
        auto task_col = ColumnString::create();
        resource_col->insert_data("openai_response", 15);
        text_col->insert_data("test input", 10);
        task_col->insert_data("summarize", 9);

        std::unique_ptr<char[]> memory(new char[_agg_function->size_of_data()]);
        AggregateDataPtr place = memory.get();
        _agg_function->create(place);

        const IColumn* columns[3] = {resource_col.get(), text_col.get(), task_col.get()};
        _agg_function->add(place, columns, 0, _arena);

        ColumnString result_column;
        _agg_function->insert_result_into(place, result_column);
        StringRef result_ref = result_column.get_data_at(0);
        EXPECT_EQ(std::string(result_ref.data, result_ref.size), expected);

        _agg_function->destroy(place);
    }
}

TEST_F(AggregateFunctionAIAggTest, missing_ai_resources_metadata_test) {
    auto empty_query_ctx = MockQueryContext::create();
    _agg_function->set_query_context(empty_query_ctx.get());

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"test input"};
    std::vector<std::string> task = {"summarize"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);
    auto col_task = ColumnHelper::create_column<DataTypeString>(task);

    std::unique_ptr<char[]> memory(new char[_agg_function->size_of_data()]);
    AggregateDataPtr place = memory.get();
    _agg_function->create(place);

    const IColumn* columns[3] = {col_resource.get(), col_text.get(), col_task.get()};

    try {
        _agg_function->add(place, columns, 0, _arena);
        FAIL() << "Expected exception for missing AI resources";
    } catch (const Exception& e) {
        EXPECT_EQ(e.code(), ErrorCode::INTERNAL_ERROR);
        EXPECT_NE(e.to_string().find("AI resources metadata missing"), std::string::npos);
    }

    _agg_function->destroy(place);
}

TEST_F(AggregateFunctionAIAggTest, NullableInputCountsUnionWithoutCountingMerge) {
    // The second row has two NULL arguments. It must count as one skipped row.
    // A merge reads existing states and must not count their input rows again.
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_ai_agg(factory);
    auto string_type = std::make_shared<DataTypeString>();
    auto nullable_type = make_nullable(string_type);
    auto function = factory.get("ai_agg", {string_type, nullable_type, nullable_type},
                                nullable_type, true, 19);
    ASSERT_NE(function, nullptr);
    // A version-19 evaluator installs the byte codec before it attaches statistics.
    function = make_nullable_wire_compatible_function(std::move(function), 19, false);
    auto statistics = std::make_shared<AIExecutionStatistics>();
    function->set_query_context(_query_ctx.get());
    function->set_ai_statistics(statistics);
    auto resource = ColumnHelper::create_column<DataTypeString>(
            std::vector<std::string>(4, "mock_resource"));
    auto text = ColumnHelper::create_nullable_column<DataTypeString>(
            {"first", "", "", "last"}, std::vector<UInt8> {0, 1, 1, 0});
    auto task = ColumnHelper::create_nullable_column<DataTypeString>(
            std::vector<std::string>(4, "summarize"), std::vector<UInt8> {0, 1, 0, 0});
    const IColumn* columns[] = {resource.get(), text.get(), task.get()};
    std::vector<char> place(function->size_of_data());
    function->create(place.data());
    function->add_batch_single_place(4, place.data(), columns, _arena);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), 4);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionSkippedNullRows")->value(), 2);

    auto serialized = function->create_serialize_column();
    function->serialize_without_key_to_column(place.data(), *serialized);
    std::vector<char> merged(function->size_of_data());
    function->create(merged.data());
    function->deserialize_and_merge_from_column(merged.data(), *serialized, _arena);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), 4);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionRequestCount")->value(), 0);

    function->reset(place.data());
    function->add(place.data(), columns, 1, _arena);
    function->add(place.data(), columns, 3, _arena);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), 6);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionSkippedNullRows")->value(), 3);
    function->destroy(merged.data());
    function->destroy(place.data());
}

void AggregateFunctionAIAggTest::check_streaming_null_rows(int version, bool all_null) {
    SCOPED_TRACE(testing::Message() << "version=" << version << " all_null=" << all_null);
    const int64_t expected_skipped_rows = all_null ? 2 : 1;
    AggregateFunctionSimpleFactory factory;
    register_aggregate_function_ai_agg(factory);
    auto string_type = std::make_shared<DataTypeString>();
    auto nullable_type = make_nullable(string_type);
    auto function = factory.get("ai_agg", {string_type, nullable_type, nullable_type},
                                nullable_type, true, version);
    ASSERT_NE(function, nullptr);
    function = make_nullable_wire_compatible_function(std::move(function), version, false);
    auto statistics = std::make_shared<AIExecutionStatistics>();
    function->set_query_context(_query_ctx.get());
    function->set_ai_statistics(statistics);
    auto resource = ColumnHelper::create_column<DataTypeString>(
            std::vector<std::string>(2, "mock_resource"));
    auto text = ColumnHelper::create_nullable_column<DataTypeString>(
            {"first", ""}, std::vector<UInt8> {UInt8(all_null), 1});
    auto task = ColumnHelper::create_nullable_column<DataTypeString>({"summarize", "summarize"},
                                                                     std::vector<UInt8> {0, 1});
    const IColumn* columns[] = {resource.get(), text.get(), task.get()};
    auto serialized = function->create_serialize_column();
    function->streaming_agg_serialize_to_column(columns, serialized, 2, _arena);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), 2);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionSkippedNullRows")->value(),
              expected_skipped_rows);

    // Merge reads partial states. It must not count input rows or issue a request.
    AggregateFunctionGuard merged(function.get());
    function->deserialize_and_merge_from_column(merged.data(), *serialized, _arena);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), 2);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionSkippedNullRows")->value(),
              expected_skipped_rows);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionRequestCount")->value(), 0);
}

TEST_F(AggregateFunctionAIAggTest, StreamingCountsNullRowsOnceThroughBothCodecs) {
    // Two rows are enough for a mixed batch. Both nullable arguments are NULL on row 1,
    // so the wrapper must count one skipped row, not two. The all-NULL case reuses two rows.
    for (int version : {19, 20, 21}) {
        for (bool all_null : {false, true}) {
            check_streaming_null_rows(version, all_null);
        }
    }
}

} // namespace doris
