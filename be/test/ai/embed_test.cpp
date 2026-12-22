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

#include "exprs/function/ai/embed.h"

#include <curl/curl.h>
#include <fmt/format.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gmock/gmock-matchers.h>
#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "common/config.h"
#include "core/column/column_const.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_number.h"
#include "core/value/jsonb_value.h"
#include "cpp/obj-storage/client/obj_storage_client.h"
#include "cpp/obj-storage/client/obj_storage_client_factory.h"
#include "exprs/function/ai/ai_adapter.h"
#include "exprs/function/simple_function_factory.h"
#include "runtime/runtime_profile.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/obj_storage_client_test_stub.h"

namespace doris {

class MockHttpClient : public HttpClient {
public:
    curl_slist* get() { return this->_header_list; }

private:
    std::unordered_map<std::string, std::string> _headers;
    std::string _content_type;
};

class MockEmbedObjStorageClient : public io::ObjStorageClientTestStub {
public:
    io::ObjStorageUploadResult create_multipart_upload(
            const io::ObjStoragePath& /*opts*/) override {
        return {};
    }

    io::ObjStorageResponse put_object(const io::ObjStoragePath& /*opts*/,
                                      std::string_view /*stream*/) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageUploadResult upload_part(const io::ObjStoragePath& /*opts*/,
                                           const std::string& /*upload_id*/,
                                           std::string_view /*stream*/, int /*part_num*/) override {
        return {};
    }

    io::ObjStorageResponse complete_multipart_upload(
            const io::ObjStoragePath& /*opts*/, const std::string& /*upload_id*/,
            const std::vector<io::ObjStorageCompletedPart>& /*completed_parts*/) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageHeadResult head_object(const io::ObjStoragePath& /*opts*/) override { return {}; }

    io::ObjStorageResponse get_object(const io::ObjStoragePath& /*opts*/, void* /*buffer*/,
                                      size_t /*offset*/, size_t /*bytes_read*/,
                                      size_t* /*size_return*/) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageListPageResult list_objects_page(
            const io::ObjStoragePath& /*opts*/, std::string_view /*continuation_token*/) override {
        return {.resp = io::ObjStorageResponse::OK()};
    }

    io::ObjStorageResponse delete_objects(const io::ObjStoragePath& /*opts*/,
                                          std::vector<std::string> /*objs*/) override {
        return io::ObjStorageResponse::OK();
    }

    io::ObjStorageResponse delete_object(const io::ObjStoragePath& /*opts*/) override {
        return io::ObjStorageResponse::OK();
    }

    std::string generate_presigned_url(const io::ObjStoragePath& opts,
                                       int64_t expiration_secs) override {
        last_opts = opts;
        last_expiration_secs = expiration_secs;
        return fmt::format("mock-s3://{}/{}?ttl={}", opts.bucket, opts.key, expiration_secs);
    }

    io::ObjStoragePath last_opts;
    int64_t last_expiration_secs = 0;
    ObjStorageClientConfig last_conf;
};

class CountingMultimodalMockAdapter : public MockAdapter {
public:
    Status build_multimodal_embedding_request(
            const std::vector<MultimodalType>& media_types,
            const std::vector<std::string>& media_urls,
            const std::vector<std::string>& media_content_types, std::string& request_body,
            const rapidjson::Value* option = nullptr) const override {
        EXPECT_EQ(media_types.size(), media_urls.size());
        EXPECT_EQ(media_content_types.size(), media_urls.size());
        batch_sizes.push_back(media_urls.size());
        request_body = "{}";
        return Status::OK();
    }

    mutable std::vector<size_t> batch_sizes;
};

class CountingTextMockAdapter : public MockAdapter {
public:
    Status build_embedding_request(const std::vector<std::string>& inputs,
                                   std::string& request_body,
                                   const rapidjson::Value* option = nullptr) const override {
        batch_sizes.push_back(inputs.size());
        request_body = "{}";
        return Status::OK();
    }

    mutable std::vector<size_t> batch_sizes;
};

static ColumnString::MutablePtr create_jsonb_column(const std::vector<std::string>& json_rows) {
    auto column = ColumnString::create();
    for (const auto& json_row : json_rows) {
        JsonBinaryValue jsonb_value;
        Status st = jsonb_value.from_json_string(json_row);
        EXPECT_TRUE(st.ok()) << st.to_string();
        column->insert_data(jsonb_value.value(), jsonb_value.size());
    }
    return column;
}

static ColumnPtr create_nullable_jsonb_column(const std::vector<std::string>& json_rows,
                                              const std::vector<UInt8>& null_map) {
    EXPECT_EQ(json_rows.size(), null_map.size());
    auto column = ColumnString::create();
    auto null_column = ColumnUInt8::create();
    for (size_t i = 0; i < json_rows.size(); ++i) {
        if (null_map[i]) {
            column->insert_default();
        } else {
            JsonBinaryValue jsonb_value;
            Status st = jsonb_value.from_json_string(json_rows[i]);
            EXPECT_TRUE(st.ok()) << st.to_string();
            column->insert_data(jsonb_value.value(), jsonb_value.size());
        }
        null_column->insert_value(null_map[i]);
    }
    return ColumnNullable::create(std::move(column), std::move(null_column));
}

static void assert_mock_embedding_column(const ColumnArray& col_array, size_t row_count) {
    const auto& offsets = col_array.get_offsets();
    ASSERT_EQ(offsets.size(), row_count);

    const auto& nested_nullable_col = assert_cast<const ColumnNullable&>(col_array.get_data());
    const auto& nested_col =
            assert_cast<const ColumnFloat32&>(*nested_nullable_col.get_nested_column_ptr());
    ASSERT_EQ(nested_col.size(), row_count * 5);

    for (size_t row = 0; row < row_count; ++row) {
        ASSERT_EQ(offsets[row], (row + 1) * 5);
        for (size_t i = 0; i < 5; ++i) {
            ASSERT_FLOAT_EQ(nested_col.get_element(row * 5 + i), static_cast<float>(i));
        }
    }
}

static void assert_mock_nullable_embedding_column(const IColumn& column,
                                                  const std::vector<UInt8>& expected_null_map) {
    const auto& nullable_column = assert_cast<const ColumnNullable&>(column);
    ASSERT_EQ(nullable_column.size(), expected_null_map.size());

    const auto& col_array = assert_cast<const ColumnArray&>(nullable_column.get_nested_column());
    const auto& offsets = col_array.get_offsets();
    const auto& nested_nullable_col = assert_cast<const ColumnNullable&>(col_array.get_data());
    const auto& nested_col =
            assert_cast<const ColumnFloat32&>(*nested_nullable_col.get_nested_column_ptr());

    size_t expected_offset = 0;
    for (size_t row = 0; row < expected_null_map.size(); ++row) {
        ASSERT_EQ(nullable_column.is_null_at(row), expected_null_map[row] != 0);
        if (expected_null_map[row]) {
            ASSERT_EQ(offsets[row], expected_offset);
            continue;
        }

        expected_offset += 5;
        ASSERT_EQ(offsets[row], expected_offset);
        for (size_t i = 0; i < 5; ++i) {
            ASSERT_FLOAT_EQ(nested_col.get_element(expected_offset - 5 + i), static_cast<float>(i));
        }
    }
    ASSERT_EQ(nested_col.size(), expected_offset);
}

static FunctionBasePtr get_embed_function(const Block& block, const DataTypePtr& return_type) {
    return SimpleFunctionFactory::instance().get_function(
            "embed", block.get_columns_with_type_and_name(), return_type);
}

TEST(EMBED_TEST, embed_function_build_test) {
    FunctionEmbed function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"this is a test prompt"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});

    ColumnNumbers arguments = {0, 1};
    std::string prompt;
    Status status = function.build_prompt({block.get_by_position(arguments[1]).column}, 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt, "this is a test prompt");
}

TEST(EMBED_TEST, embed_function_test) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> texts = {"test input"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto sentiment_func = FunctionEmbed::create();
    Status exec_status =
            sentiment_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    const auto& col_array =
            assert_cast<const ColumnArray&>(*block.get_by_position(result_idx).column);
    const auto& offsets = col_array.get_offsets();
    ASSERT_EQ(offsets.size(), 1U);
    const auto& nested_nullable_col = assert_cast<const ColumnNullable&>(col_array.get_data());
    const auto& nested_col =
            assert_cast<const ColumnFloat32&>(*nested_nullable_col.get_nested_column_ptr());
    ASSERT_EQ(nested_col.size(), 5U);
    for (int i = 0; i < 5; ++i) {
        ASSERT_FLOAT_EQ(nested_col.get_element(i), static_cast<float>(i));
    }
}

TEST(EMBED_TEST, prefer_embed_resource_properties) {
    TQueryOptions query_options = create_fake_query_options();
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);

    TAIResource ai_resource;
    ai_resource.__set_endpoint("invalid://general-endpoint");
    ai_resource.__set_provider_type("OPENAI");
    ai_resource.__set_model_name("general-model");
    ai_resource.__set_api_key("general-api-key");
    ai_resource.__set_embed_endpoint("http://localhost");
    ai_resource.__set_embed_provider_type("MOCK");
    ai_resource.__set_embed_model_name("embed-model");
    ai_resource.__set_embed_api_key("embed-api-key");
    ai_resource.__set_max_retries(1);
    ai_resource.__set_retry_delay_second(1);
    query_ctx->set_ai_resources(
            std::map<std::string, TAIResource> {{"embed_resource", ai_resource}});

    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    auto col_resource = ColumnHelper::create_column<DataTypeString>(
            std::vector<std::string> {"embed_resource"});
    auto col_text =
            ColumnHelper::create_column<DataTypeString>(std::vector<std::string> {"test input"});

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    auto embed_func = FunctionEmbed::create();
    Status exec_status = embed_func->execute_impl(ctx.get(), block, {0, 1}, 2, 1);

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
}

TEST(EMBED_TEST, select_resource_properties_by_input_type) {
    TAIResource ai_resource;
    EXPECT_EQ(-1, AIResource(ai_resource).dimensions);
    ai_resource.__set_dimensions(512);
    ai_resource.__set_endpoint("general-endpoint");
    ai_resource.__set_provider_type("OPENAI");
    ai_resource.__set_model_name("general-model");
    ai_resource.__set_api_key("general-api-key");
    ai_resource.__set_embed_endpoint("embed-endpoint");
    ai_resource.__set_embed_provider_type("QWEN");
    ai_resource.__set_embed_model_name("embed-model");
    ai_resource.__set_embed_api_key("embed-api-key");
    ai_resource.__set_embed_mm_endpoint("multimodal-endpoint");
    ai_resource.__set_embed_mm_provider_type("GEMINI");
    ai_resource.__set_embed_mm_model_name("multimodal-model");
    ai_resource.__set_embed_mm_api_key("multimodal-api-key");

    FunctionEmbed embed_function;
    AIResource text_resource =
            embed_function.select_ai_resource(ai_resource, PrimitiveType::TYPE_STRING);
    EXPECT_EQ(text_resource.endpoint, "embed-endpoint");
    EXPECT_EQ(text_resource.provider_type, "QWEN");
    EXPECT_EQ(text_resource.dimensions, 512);

    AIResource multimodal_resource =
            embed_function.select_ai_resource(ai_resource, PrimitiveType::TYPE_JSONB);
    EXPECT_EQ(multimodal_resource.endpoint, "multimodal-endpoint");
    EXPECT_EQ(multimodal_resource.provider_type, "GEMINI");
    EXPECT_EQ(multimodal_resource.dimensions, 512);

    AIResource fused_resource =
            embed_function.select_ai_resource(ai_resource, PrimitiveType::TYPE_ARRAY);
    EXPECT_EQ(fused_resource.endpoint, "multimodal-endpoint");
    EXPECT_EQ(fused_resource.provider_type, "GEMINI");
    EXPECT_EQ(fused_resource.dimensions, 512);
}

TEST(EMBED_TEST, multimodal_resource_fallback) {
    TAIResource ai_resource;
    ai_resource.__set_endpoint("general-endpoint");
    ai_resource.__set_provider_type("OPENAI");
    ai_resource.__set_model_name("general-model");
    ai_resource.__set_api_key("general-api-key");
    ai_resource.__set_embed_endpoint("embed-endpoint");
    ai_resource.__set_embed_provider_type("QWEN");
    ai_resource.__set_embed_model_name("embed-model");
    ai_resource.__set_embed_api_key("embed-api-key");

    FunctionEmbed embed_function;
    AIResource embed_resource =
            embed_function.select_ai_resource(ai_resource, PrimitiveType::TYPE_JSONB);
    EXPECT_EQ(embed_resource.endpoint, "embed-endpoint");

    TAIResource general_resource;
    general_resource.__set_endpoint("general-endpoint");
    general_resource.__set_provider_type("OPENAI");
    general_resource.__set_model_name("general-model");
    general_resource.__set_api_key("general-api-key");
    AIResource fallback_resource =
            embed_function.select_ai_resource(general_resource, PrimitiveType::TYPE_JSONB);
    EXPECT_EQ(fallback_resource.endpoint, "general-endpoint");

    general_resource.__set_embed_mm_endpoint("multimodal-endpoint");
    general_resource.__set_embed_mm_provider_type("GEMINI");
    general_resource.__set_embed_mm_model_name("multimodal-model");
    general_resource.__set_embed_mm_api_key("multimodal-api-key");
    AIResource text_resource =
            embed_function.select_ai_resource(general_resource, PrimitiveType::TYPE_STRING);
    EXPECT_EQ(text_resource.endpoint, "general-endpoint");
}

TEST(EMBED_TEST, incomplete_dedicated_resource_fallback) {
    TAIResource ai_resource;
    ai_resource.__set_endpoint("general-endpoint");
    ai_resource.__set_provider_type("OPENAI");
    ai_resource.__set_model_name("general-model");
    ai_resource.__set_api_key("general-api-key");
    ai_resource.__set_embed_endpoint("incomplete-embed-endpoint");

    FunctionEmbed embed_function;
    AIResource text_resource =
            embed_function.select_ai_resource(ai_resource, PrimitiveType::TYPE_STRING);
    EXPECT_EQ(text_resource.endpoint, "general-endpoint");
    EXPECT_EQ(text_resource.provider_type, "OPENAI");

    ai_resource.__set_embed_provider_type("QWEN");
    ai_resource.__set_embed_model_name("embed-model");
    ai_resource.__set_embed_api_key("embed-api-key");
    ai_resource.__set_embed_mm_endpoint("incomplete-multimodal-endpoint");
    AIResource multimodal_resource =
            embed_function.select_ai_resource(ai_resource, PrimitiveType::TYPE_JSONB);
    EXPECT_EQ(multimodal_resource.endpoint, "incomplete-embed-endpoint");
    EXPECT_EQ(multimodal_resource.provider_type, "QWEN");
}

TEST(EMBED_TEST, empty_dedicated_resource_properties_fallback) {
    TAIResource ai_resource;
    ai_resource.__set_endpoint("general-endpoint");
    ai_resource.__set_provider_type("OPENAI");
    ai_resource.__set_model_name("general-model");
    ai_resource.__set_api_key("general-api-key");
    ai_resource.__set_embed_endpoint("");
    ai_resource.__set_embed_provider_type("");
    ai_resource.__set_embed_model_name("");
    ai_resource.__set_embed_api_key("");

    FunctionEmbed embed_function;
    AIResource text_resource =
            embed_function.select_ai_resource(ai_resource, PrimitiveType::TYPE_STRING);
    EXPECT_EQ(text_resource.endpoint, "general-endpoint");
    EXPECT_EQ(text_resource.provider_type, "OPENAI");
}

TEST(EMBED_TEST, embed_function_text_multi_rows) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource", "mock_resource"};
    std::vector<std::string> texts = {"test input 1", "test input 2"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto embed_func = FunctionEmbed::create();
    Status exec_status =
            embed_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    const auto& col_array =
            assert_cast<const ColumnArray&>(*block.get_by_position(result_idx).column);
    assert_mock_embedding_column(col_array, texts.size());
}

TEST(EMBED_TEST, embed_function_multimodal_direct_url) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_file_presigned_url_ttl_seconds(0);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    query_ctx->set_mock_ai_resource();
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    std::vector<std::string> resources = {"mock_resource", "mock_resource", "mock_resource"};
    std::vector<std::string> file_json_rows = {
            R"({"content_type":"image/png","uri":"https://example.com/a.png"})",
            R"({"content_type":"video/mp4","uri":"https://example.com/b.mp4"})",
            R"({"content_type":"audio/mpeg","uri":"https://example.com/c.mp3"})"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_file = create_jsonb_column(file_json_rows);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto embed_func = FunctionEmbed::create();
    Status exec_status = embed_func->execute_impl(ctx.get(), block, arguments, result_idx,
                                                  file_json_rows.size());

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    const auto& col_array =
            assert_cast<const ColumnArray&>(*block.get_by_position(result_idx).column);
    assert_mock_embedding_column(col_array, file_json_rows.size());
}

TEST(EMBED_TEST, embed_function_partial_null_through_framework) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    runtime_state->_query_options.__set_enable_profile(true);
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> texts = {"", "text-a", "", "text-c", ""};
    std::vector<UInt8> null_map = {1, 0, 1, 0, 1};
    auto col_resource = ColumnConst::create(
            ColumnHelper::create_column<DataTypeString>({"mock_resource"}), texts.size());
    auto col_text = ColumnHelper::create_nullable_column<DataTypeString>(texts, null_map);
    auto return_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())));

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), make_nullable(std::make_shared<DataTypeString>()), "text"});

    auto function = get_embed_function(block, return_type);
    ASSERT_NE(function, nullptr);
    EXPECT_TRUE(function->get_return_type()->equals(*return_type));

    block.insert({nullptr, return_type, "result"});
    const size_t result_idx = 2;
    MockAdapter::clear_embedding_inputs_for_test();
    Status exec_status = function->execute(ctx.get(), block, {0, 1}, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    EXPECT_THAT(MockAdapter::get_embedding_inputs_for_test(),
                ::testing::ElementsAre("text-a", "text-c"));
    assert_mock_nullable_embedding_column(*block.get_by_position(result_idx).column, null_map);
    auto statistics =
            runtime_state->get_query_ctx()->find_ai_statistics(runtime_state->fragment_id());
    ASSERT_NE(statistics, nullptr);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), 5);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionSkippedNullRows")->value(), 3);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionRequestCount")->value(), 0);
}

TEST(EMBED_TEST, embed_function_multimodal_partial_null_through_framework) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> file_json_rows = {
            "", R"({"content_type":"image/png","uri":"https://example.com/a.png"})", "",
            R"({"content_type":"video/mp4","uri":"https://example.com/b.mp4"})", ""};
    std::vector<UInt8> null_map = {1, 0, 1, 0, 1};
    auto col_resource = ColumnConst::create(
            ColumnHelper::create_column<DataTypeString>({"mock_resource"}), file_json_rows.size());
    auto col_file = create_nullable_jsonb_column(file_json_rows, null_map);
    auto return_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())));

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), make_nullable(std::make_shared<DataTypeJsonb>()), "file"});

    auto function = get_embed_function(block, return_type);
    ASSERT_NE(function, nullptr);

    block.insert({nullptr, return_type, "result"});
    const size_t result_idx = 2;
    Status exec_status =
            function->execute(ctx.get(), block, {0, 1}, result_idx, file_json_rows.size());

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    assert_mock_nullable_embedding_column(*block.get_by_position(result_idx).column, null_map);
}

TEST(EMBED_TEST, embed_function_all_null_const_nullable_through_framework) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    runtime_state->_query_options.__set_enable_profile(true);
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    constexpr size_t row_count = 5;
    auto col_resource = ColumnConst::create(
            ColumnHelper::create_column<DataTypeString>({"mock_resource"}), row_count);
    auto nullable_text =
            ColumnHelper::create_nullable_column<DataTypeString>({""}, std::vector<UInt8> {1});
    auto col_text = ColumnConst::create(std::move(nullable_text), row_count);
    auto return_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())));

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), make_nullable(std::make_shared<DataTypeString>()), "text"});

    auto function = get_embed_function(block, return_type);
    ASSERT_NE(function, nullptr);

    block.insert({nullptr, return_type, "result"});
    const size_t result_idx = 2;
    Status exec_status = function->execute(ctx.get(), block, {0, 1}, result_idx, row_count);

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    const auto& result_column = block.get_by_position(result_idx).column;
    ASSERT_TRUE(is_column_const(*result_column));
    EXPECT_TRUE(result_column->only_null());
    ColumnPtr full_result = result_column->convert_to_full_column_if_const();
    assert_mock_nullable_embedding_column(*full_result, std::vector<UInt8>(row_count, 1));
    auto statistics =
            runtime_state->get_query_ctx()->find_ai_statistics(runtime_state->fragment_id());
    ASSERT_NE(statistics, nullptr);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), 5);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionSkippedNullRows")->value(), 5);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionRequestCount")->value(), 0);
}

TEST(EMBED_TEST, embed_function_null_rows_across_batches_through_framework) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_embed_max_batch_size(2);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    query_ctx->set_mock_ai_resource();
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    std::vector<std::string> texts = {"", "text-a", "", "text-b", "", "text-c",
                                      "", "text-d", "", "text-e", ""};
    std::vector<UInt8> null_map = {1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1};
    auto col_resource = ColumnConst::create(
            ColumnHelper::create_column<DataTypeString>({"mock_resource"}), texts.size());
    auto col_text = ColumnHelper::create_nullable_column<DataTypeString>(texts, null_map);
    auto return_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())));

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), make_nullable(std::make_shared<DataTypeString>()), "text"});

    auto function = get_embed_function(block, return_type);
    ASSERT_NE(function, nullptr);

    block.insert({nullptr, return_type, "result"});
    const size_t result_idx = 2;
    Status exec_status = function->execute(ctx.get(), block, {0, 1}, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    assert_mock_nullable_embedding_column(*block.get_by_position(result_idx).column, null_map);
}

TEST(EMBED_TEST, embed_function_multimodal_batch_request) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource", "mock_resource", "mock_resource"};
    std::vector<std::string> file_json_rows = {
            R"({"content_type":"image/png","uri":"https://example.com/a.png"})",
            R"({"content_type":"video/mp4","uri":"https://example.com/b.mp4"})",
            R"({"content_type":"audio/mpeg","uri":"https://example.com/c.mp3"})"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_file = create_jsonb_column(file_json_rows);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    TAIResource config;
    config.provider_type = "MOCK";
    auto counting_adapter = std::make_shared<CountingMultimodalMockAdapter>();
    std::shared_ptr<AIAdapter> adapter = counting_adapter;
    adapter->init(config);

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;
    FunctionEmbed embed_func;
    Status exec_status = embed_func.execute(ctx.get(), block, arguments, result_idx,
                                            file_json_rows.size(), config, adapter);

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    EXPECT_THAT(counting_adapter->batch_sizes, ::testing::ElementsAre(3));

    const auto& col_array =
            assert_cast<const ColumnArray&>(*block.get_by_position(result_idx).column);
    assert_mock_embedding_column(col_array, file_json_rows.size());
}

TEST(EMBED_TEST, embed_function_multimodal_batch_split_by_session_variable) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_embed_max_batch_size(2);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    std::vector<std::string> resources = {"mock_resource", "mock_resource", "mock_resource"};
    std::vector<std::string> file_json_rows = {
            R"({"content_type":"image/png","uri":"https://example.com/a.png"})",
            R"({"content_type":"image/png","uri":"https://example.com/b.png"})",
            R"({"content_type":"image/png","uri":"https://example.com/c.png"})"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_file = create_jsonb_column(file_json_rows);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    TAIResource config;
    config.provider_type = "MOCK";
    auto counting_adapter = std::make_shared<CountingMultimodalMockAdapter>();
    std::shared_ptr<AIAdapter> adapter = counting_adapter;
    adapter->init(config);

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;
    FunctionEmbed embed_func;
    Status exec_status = embed_func.execute(ctx.get(), block, arguments, result_idx,
                                            file_json_rows.size(), config, adapter);

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    EXPECT_THAT(counting_adapter->batch_sizes, ::testing::ElementsAre(2, 1));

    const auto& col_array =
            assert_cast<const ColumnArray&>(*block.get_by_position(result_idx).column);
    assert_mock_embedding_column(col_array, file_json_rows.size());
}

TEST(EMBED_TEST, embed_function_text_batch_split_by_session_variable) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_embed_max_batch_size(2);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    std::vector<std::string> resources = {"mock_resource", "mock_resource", "mock_resource"};
    std::vector<std::string> texts = {"text-a", "text-b", "text-c"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    TAIResource config;
    config.provider_type = "MOCK";
    auto counting_adapter = std::make_shared<CountingTextMockAdapter>();
    std::shared_ptr<AIAdapter> adapter = counting_adapter;
    adapter->init(config);

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;
    FunctionEmbed embed_func;
    Status exec_status = embed_func.execute(ctx.get(), block, arguments, result_idx, texts.size(),
                                            config, adapter);

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    EXPECT_THAT(counting_adapter->batch_sizes, ::testing::ElementsAre(2, 1));

    const auto& col_array =
            assert_cast<const ColumnArray&>(*block.get_by_position(result_idx).column);
    assert_mock_embedding_column(col_array, texts.size());
}

TEST(EMBED_TEST, embed_function_multimodal_s3_presigned_url) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_file_presigned_url_ttl_seconds(123);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    query_ctx->set_mock_ai_resource();
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    auto mock_client = std::make_shared<MockEmbedObjStorageClient>();
    ObjStorageClientFactory::instance().set_client_creator_for_test(
            [mock_client](const ObjStorageClientConfig& conf) {
                mock_client->last_conf = conf;
                return mock_client;
            });

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> file_json_rows = {R"({
        "content_type":"image/png",
        "uri":"s3://test-bucket/path/to/image.png",
        "endpoint":"cos.ap-beijing.myqcloud.com",
        "region":"ap-beijing",
        "ak":"test-ak",
        "sk":"test-sk",
        "role_arn":"test-role",
        "external_id":"test-external-id"
    })"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_file = create_jsonb_column(file_json_rows);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto embed_func = FunctionEmbed::create();
    Status exec_status = embed_func->execute_impl(ctx.get(), block, arguments, result_idx,
                                                  file_json_rows.size());

    ObjStorageClientFactory::instance().clear_client_creator_for_test();

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    const auto& col_array =
            assert_cast<const ColumnArray&>(*block.get_by_position(result_idx).column);
    assert_mock_embedding_column(col_array, file_json_rows.size());

    ASSERT_EQ(mock_client->last_opts.bucket, "test-bucket");
    ASSERT_EQ(mock_client->last_opts.key, "path/to/image.png");
    ASSERT_EQ(mock_client->last_expiration_secs, 123);
    const auto& s3 = std::get<AwsObjStorageConfig>(mock_client->last_conf);
    EXPECT_EQ(s3.connection.endpoint,
              config::s3_client_http_scheme + "://cos.ap-beijing.myqcloud.com");
    ASSERT_EQ(s3.region, "ap-beijing");
    const auto& keys = std::get<AccessKeyObjStorageAuth>(s3.auth.source);
    EXPECT_EQ(keys.access_key, "test-ak");
    EXPECT_EQ(keys.secret_key, "test-sk");
    EXPECT_FALSE(s3.auth.assume_role);
}

TEST(EMBED_TEST, embed_function_multimodal_s3_missing_endpoint) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> file_json_rows = {R"({
        "content_type":"image/png",
        "uri":"s3://test-bucket/path/to/image.png",
        "region":"ap-beijing"
    })"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_file = create_jsonb_column(file_json_rows);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto embed_func = FunctionEmbed::create();
    Status exec_status = embed_func->execute_impl(ctx.get(), block, arguments, result_idx,
                                                  file_json_rows.size());

    ASSERT_FALSE(exec_status.ok());
    ASSERT_NE(exec_status.to_string().find("field 'endpoint' is required"), std::string::npos);
}

TEST(EMBED_TEST, embed_function_multimodal_s3_missing_region) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> file_json_rows = {R"({
        "content_type":"image/png",
        "uri":"s3://test-bucket/path/to/image.png",
        "endpoint":"cos.ap-beijing.myqcloud.com"
    })"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_file = create_jsonb_column(file_json_rows);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto embed_func = FunctionEmbed::create();
    Status exec_status = embed_func->execute_impl(ctx.get(), block, arguments, result_idx,
                                                  file_json_rows.size());

    ASSERT_FALSE(exec_status.ok());
    ASSERT_NE(exec_status.to_string().find("field 'region' is required"), std::string::npos);
}

TEST(EMBED_TEST, ConstantOptionForTextAndFile) {
    TQueryOptions options;
    options.__set_execution_timeout(5);
    options.__set_ai_context_window_size(4096);
    options.__set_embed_max_batch_size(1);
    TNetworkAddress fe;
    fe.hostname = "127.0.0.1";
    fe.port = 9020;
    auto query = QueryContext::create({}, ExecEnv::GetInstance(), options, fe, true, fe,
                                      QuerySource::INTERNAL_FRONTEND);
    TAIResource resource;
    resource.provider_type = "QWEN";
    resource.endpoint = "http://127.0.0.1:1/embedding";
    resource.max_retries = 0;
    query->set_ai_resources({{"r", resource}});
    TQueryGlobals globals;
    RuntimeState state(TUniqueId(), 0, options, globals, nullptr, query.get());
    auto ctx = FunctionContext::create_context(&state, {}, {});
    auto text = std::make_shared<DataTypeString>();
    auto json = std::make_shared<DataTypeJsonb>();
    auto option = make_nullable(json);
    auto output = make_nullable(FunctionEmbed().get_nested_return_type_impl({}));
    for (bool file : {false, true}) {
        Block block;
        block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeString>({"r"}), 2),
                      text, "resource"});
        if (file) {
            auto media = create_jsonb_column(
                    {R"({"content_type":"image/png","uri":"https://example.com/a.png"})"});
            block.insert({ColumnConst::create(std::move(media), 2), json, "file"});
        } else {
            block.insert({ColumnHelper::create_column<DataTypeString>({"a", "b"}), text, "text"});
        }
        block.insert({option->create_column_const(2, Field()), option, "option"});
        auto function = get_embed_function(block, output);
        ASSERT_NE(nullptr, function);
        EXPECT_TRUE(function->is_use_default_implementation_for_constants());
        block.insert({nullptr, output, "result"});
        ASSERT_TRUE(function->execute(ctx.get(), block, {0, 1, 2}, 3, 2).ok());
        EXPECT_TRUE(block.get_by_position(3).column->only_null());
        EXPECT_EQ(2, block.get_by_position(3).column->size());
        block.get_by_position(2).column =
                ColumnConst::create(make_nullable(create_jsonb_column({"[]"})), 2);
        auto status = function->execute(ctx.get(), block, {0, 1, 2}, 3, 2);
        EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
        EXPECT_NE(std::string::npos, status.to_string().find("option must be a JSON object"));
    }
}

TEST(EMBED_TEST, embed_function_wrong_argument_count) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    ColumnNumbers arguments = {0};
    size_t result_idx = 1;

    auto embed_func = FunctionEmbed::create();
    Status exec_status =
            embed_func->execute_impl(ctx.get(), block, arguments, result_idx, resources.size());

    ASSERT_FALSE(exec_status.ok());
    ASSERT_NE(exec_status.to_string().find("embed expects 2 or 3 arguments"), std::string::npos);
}

TEST(EMBED_TEST, embed_function_invalid_input_type) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<Int32> ids = {1};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_ids = ColumnHelper::create_column<DataTypeInt32>(ids);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_ids), std::make_shared<DataTypeInt32>(), "id"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto embed_func = FunctionEmbed::create();
    Status exec_status =
            embed_func->execute_impl(ctx.get(), block, arguments, result_idx, resources.size());

    ASSERT_FALSE(exec_status.ok());
    ASSERT_NE(exec_status.to_string().find("Function EMBED expects the second argument to be "
                                           "STRING, JSON, or ARRAY<JSON>"),
              std::string::npos);
}

TEST(EMBED_TEST, embed_function_missing_required_json_field) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> file_json_rows = {R"({"uri":"https://example.com/a.png"})"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_file = create_jsonb_column(file_json_rows);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto embed_func = FunctionEmbed::create();
    Status exec_status = embed_func->execute_impl(ctx.get(), block, arguments, result_idx,
                                                  file_json_rows.size());

    ASSERT_FALSE(exec_status.ok());
    ASSERT_NE(exec_status.to_string().find("field 'content_type' is required"), std::string::npos);
}

TEST(EMBED_TEST, embed_function_unsupported_content_type) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> file_json_rows = {
            R"({"content_type":"text/plain","uri":"https://example.com/a.txt"})"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_file = create_jsonb_column(file_json_rows);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto embed_func = FunctionEmbed::create();
    Status exec_status = embed_func->execute_impl(ctx.get(), block, arguments, result_idx,
                                                  file_json_rows.size());

    ASSERT_FALSE(exec_status.ok());
    ASSERT_NE(exec_status.to_string().find("Unsupported content_type for EMBED"),
              std::string::npos);
}

TEST(EMBED_TEST, local_adapter_embedding_request) {
    LocalAdapter adapter;
    TAIResource config;
    config.model_name = "local-embedding-model";
    adapter.init(config);

    // header test
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    curl_slist* headers = mock_client.get();
    ASSERT_TRUE(headers != nullptr);
    EXPECT_STREQ(headers->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"test sentence for embedding"};
    std::string request_body;
    Status st = adapter.build_embedding_request(inputs, request_body);
    ASSERT_TRUE(st.ok());

    // body test
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    // model name
    ASSERT_TRUE(doc.HasMember("model")) << "Missing model field";
    ASSERT_TRUE(doc["model"].IsString()) << "Model field is not a string";
    ASSERT_STREQ(doc["model"].GetString(), "local-embedding-model");

    // input
    ASSERT_TRUE(doc.HasMember("input")) << "Missing input field";
    ASSERT_TRUE(doc["input"].IsString() || doc["input"].IsArray())
            << "Input field is not a string or array";
    if (doc["input"].IsString()) {
        ASSERT_STREQ(doc["input"].GetString(), "test sentence for embedding");
    } else {
        ASSERT_EQ(doc["input"].Size(), 1);
        ASSERT_STREQ(doc["input"][0].GetString(), "test sentence for embedding");
    }
}

TEST(EMBED_TEST, local_adapter_parse_embedding_response) {
    LocalAdapter adapter;

    std::string resp1 = R"({
        "object": "list",
        "data": [
            {
                "object": "embedding",
                "embedding": [0.1, 0.2, 0.3],
                "index": 0
            },
            {
                "object": "embedding",
                "embedding": [0.4, 0.5],
                "index": 1
            }
        ],
        "model": "mxbai-embed-large",
        "usage": {
            "prompt_tokens": 8,
            "total_tokens": 8
        }
    })";

    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(resp1, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 2);
    ASSERT_EQ(results[0].size(), 3);
    ASSERT_EQ(results[1].size(), 2);
    ASSERT_FLOAT_EQ(results[0][0], 0.1F);
    ASSERT_FLOAT_EQ(results[0][1], 0.2F);
    ASSERT_FLOAT_EQ(results[0][2], 0.3F);
    ASSERT_FLOAT_EQ(results[1][0], 0.4F);
    ASSERT_FLOAT_EQ(results[1][1], 0.5F);

    std::string resp2 = R"({
        "embedding": [0.1, 0.2, 0.3]
    })";
    results.clear();
    st = adapter.parse_embedding_response(resp2, results);
    ASSERT_TRUE(st.ok()) << "Format 2 failed: " << st.to_string();
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0].size(), 3);
    ASSERT_FLOAT_EQ(results[0][0], 0.1F);
    ASSERT_FLOAT_EQ(results[0][2], 0.3F);

    std::string resp3 = R"({
        "embeddings": [[0.6, 0.7]]
    })";
    results.clear();
    st = adapter.parse_embedding_response(resp3, results);
    ASSERT_TRUE(st.ok()) << "Format 3 failed: " << st.to_string();
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0].size(), 2);
    ASSERT_FLOAT_EQ(results[0][0], 0.6F);
    ASSERT_FLOAT_EQ(results[0][1], 0.7F);
}

TEST(EMBED_TEST, local_adapter_rejects_non_object_data_item) {
    LocalAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(R"({"data":[1]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, local_adapter_rejects_non_numeric_data_embedding) {
    LocalAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st =
            adapter.parse_embedding_response(R"({"data":[{"embedding":[0.1,"bad"]}]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, local_adapter_rejects_non_array_embeddings_item) {
    LocalAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(R"({"embeddings":[0.1,0.2]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, local_adapter_rejects_non_numeric_embeddings_item) {
    LocalAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(R"({"embeddings":[[0.1,"bad"]]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, local_adapter_rejects_non_numeric_embedding) {
    LocalAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(R"({"embedding":[0.1,"bad"]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, mock_adapter_rejects_non_numeric_embedding) {
    MockAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(R"({"embedding":[0.1,"bad"]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, openai_adapter_embedding_request) {
    OpenAIAdapter adapter;
    TAIResource config;
    config.model_name = "text-embedding-ada-002";
    config.api_key = "test_openai_key";
    adapter.init(config);

    // header test
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    EXPECT_STREQ(mock_client.get()->data, "Authorization: Bearer test_openai_key");
    EXPECT_STREQ(mock_client.get()->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"embed this text"};
    std::string request_body;
    Status st = adapter.build_embedding_request(inputs, request_body);
    ASSERT_TRUE(st.ok());

    // body test
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    // model name
    ASSERT_TRUE(doc.HasMember("model")) << "Missing model field";
    ASSERT_TRUE(doc["model"].IsString()) << "Model field is not a string";
    ASSERT_STREQ(doc["model"].GetString(), "text-embedding-ada-002");

    // input
    ASSERT_TRUE(doc.HasMember("input")) << "Missing input field";
    ASSERT_TRUE(doc["input"].IsArray()) << "Input field is not an array";
    ASSERT_EQ(doc["input"].Size(), 1);
    ASSERT_STREQ(doc["input"][0].GetString(), "embed this text");

    ASSERT_FALSE(doc.HasMember("dimensions"));

    config.model_name = "text-embedding-3";
    adapter.init(config);
    rapidjson::Document option;
    option.Parse(R"({"dimensions":1536})");
    st = adapter.build_embedding_request(inputs, request_body, &option);
    ASSERT_TRUE(st.ok());
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";
    ASSERT_TRUE(doc.HasMember("dimensions")) << request_body;
    ASSERT_TRUE(doc["dimensions"].IsInt()) << "Dimensions is not an integer";
    ASSERT_EQ(doc["dimensions"].GetInt(), 1536);
}

TEST(EMBED_TEST, openai_adapter_parse_embedding_response) {
    OpenAIAdapter adapter;

    std::string resp = R"({
        "object": "list",
        "data": [
            {
                "object": "embedding",
                "embedding": [0.1, 0.2, 0.3],
                "index": 0
            },
            {
                "object": "embedding",
                "embedding": [0.4, 0.5],
                "index": 1
            }
        ],
        "model": "text-embedding-ada-002",
        "usage": {
            "prompt_tokens": 8,
            "total_tokens": 8
        }
    })";

    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(resp, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 2);
    ASSERT_EQ(results[0].size(), 3);
    ASSERT_EQ(results[1].size(), 2);
    ASSERT_FLOAT_EQ(results[0][0], 0.1F);
    ASSERT_FLOAT_EQ(results[0][1], 0.2F);
    ASSERT_FLOAT_EQ(results[0][2], 0.3F);
    ASSERT_FLOAT_EQ(results[1][0], 0.4F);
    ASSERT_FLOAT_EQ(results[1][1], 0.5F);
}

TEST(EMBED_TEST, zhipu_embedding_request) {
    ZhipuAdapter adapter;
    TAIResource config;
    config.model_name = "embedding-2";
    config.api_key = "test_zhipu_key";
    adapter.init(config);

    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());
    EXPECT_STREQ(mock_client.get()->data, "Authorization: Bearer test_zhipu_key");
    EXPECT_STREQ(mock_client.get()->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"embed this text"};
    std::string request_body;
    Status st = adapter.build_embedding_request(inputs, request_body);
    ASSERT_TRUE(st.ok());

    // body test
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";
    ASSERT_FALSE(doc.HasMember("dimensions")) << request_body;

    config.model_name = "embedding-3";
    adapter.init(config);
    rapidjson::Document option;
    option.Parse(R"({"dimensions":1024})");
    st = adapter.build_embedding_request(inputs, request_body, &option);
    ASSERT_TRUE(st.ok());
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";
    ASSERT_TRUE(doc.HasMember("dimensions")) << request_body;
    ASSERT_TRUE(doc["dimensions"].IsInt()) << "Dimensions is not an integer";
    ASSERT_EQ(doc["dimensions"].GetInt(), 1024);
}

TEST(EMBED_TEST, qwen_embedding_request) {
    QwenAdapter adapter;
    TAIResource config;
    config.model_name = "text-embedding-v2";
    config.api_key = "test_qwen_key";
    adapter.init(config);

    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());
    EXPECT_STREQ(mock_client.get()->data, "Authorization: Bearer test_qwen_key");
    EXPECT_STREQ(mock_client.get()->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"embed this text"};
    std::string request_body;
    Status st = adapter.build_embedding_request(inputs, request_body);
    ASSERT_TRUE(st.ok());

    // body test
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";
    ASSERT_FALSE(doc.HasMember("dimension")) << request_body;

    config.model_name = "test-embedding-v4";
    adapter.init(config);
    rapidjson::Document option;
    option.Parse(R"({"dimension":1024})");
    st = adapter.build_embedding_request(inputs, request_body, &option);
    ASSERT_TRUE(st.ok());
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";
    ASSERT_TRUE(doc.HasMember("dimension")) << request_body;
    ASSERT_TRUE(doc["dimension"].IsInt()) << "Dimension is not an integer";
    ASSERT_EQ(doc["dimension"].GetInt(), 1024);
}

TEST(EMBED_TEST, qwen_adapter_rejects_non_object_embedding_item) {
    QwenAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(R"({"output":{"embeddings":[1]}})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, qwen_adapter_rejects_non_numeric_embedding) {
    QwenAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(
            R"({"output":{"embeddings":[{"embedding":[0.1,"bad"]}]}})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, gemini_adapter_embedding_request) {
    GeminiAdapter adapter;
    TAIResource config;
    config.model_name = "embedding-001";
    config.api_key = "test_gemini_key";
    adapter.init(config);

    // header test
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    EXPECT_STREQ(mock_client.get()->data, "x-goog-api-key: test_gemini_key");
    EXPECT_STREQ(mock_client.get()->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"embed with gemini", "embed batch with gemini"};
    std::string request_body;
    Status st = adapter.build_embedding_request(inputs, request_body);
    ASSERT_TRUE(st.ok());

    // body test
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    ASSERT_TRUE(doc.HasMember("requests")) << "Missing requests field";
    ASSERT_TRUE(doc["requests"].IsArray()) << request_body;
    ASSERT_EQ(doc["requests"].Size(), 2);

    const auto& request0 = doc["requests"][0];
    ASSERT_TRUE(request0.HasMember("model")) << request_body;
    ASSERT_STREQ(request0["model"].GetString(), "models/embedding-001");
    ASSERT_TRUE(request0.HasMember("content")) << request_body;
    ASSERT_TRUE(request0["content"].IsObject()) << request_body;
    ASSERT_TRUE(request0["content"].HasMember("parts")) << request_body;
    ASSERT_TRUE(request0["content"]["parts"].IsArray()) << request_body;
    ASSERT_EQ(request0["content"]["parts"].Size(), 1);
    ASSERT_TRUE(request0["content"]["parts"][0].HasMember("text")) << request_body;
    ASSERT_STREQ(request0["content"]["parts"][0]["text"].GetString(), "embed with gemini");
    ASSERT_FALSE(request0.HasMember("outputDimensionality"));

    const auto& request1 = doc["requests"][1];
    ASSERT_TRUE(request1.HasMember("model")) << request_body;
    ASSERT_STREQ(request1["model"].GetString(), "models/embedding-001");
    ASSERT_TRUE(request1.HasMember("content")) << request_body;
    ASSERT_TRUE(request1["content"].IsObject()) << request_body;
    ASSERT_TRUE(request1["content"].HasMember("parts")) << request_body;
    ASSERT_TRUE(request1["content"]["parts"].IsArray()) << request_body;
    ASSERT_EQ(request1["content"]["parts"].Size(), 1);
    ASSERT_TRUE(request1["content"]["parts"][0].HasMember("text")) << request_body;
    ASSERT_STREQ(request1["content"]["parts"][0]["text"].GetString(), "embed batch with gemini");

    config.model_name = "gemini-embedding-001";
    adapter.init(config);
    rapidjson::Document option;
    option.Parse(R"({"outputDimensionality":768})");
    st = adapter.build_embedding_request(inputs, request_body, &option);
    ASSERT_TRUE(st.ok());
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";
    ASSERT_TRUE(doc.HasMember("requests")) << request_body;
    ASSERT_TRUE(doc["requests"].IsArray()) << request_body;
    ASSERT_EQ(doc["requests"].Size(), 2);
    ASSERT_TRUE(doc["requests"][0].HasMember("outputDimensionality")) << request_body;
    ASSERT_EQ(doc["requests"][0]["outputDimensionality"].GetInt(), 768) << request_body;
    ASSERT_TRUE(doc["requests"][1].HasMember("outputDimensionality")) << request_body;
    ASSERT_EQ(doc["requests"][1]["outputDimensionality"].GetInt(), 768) << request_body;
}

TEST(EMBED_TEST, gemini_adapter_parse_embedding_response) {
    GeminiAdapter adapter;

    std::string resp = R"({
        "embedding": {
            "values":[
                0.1,
                0.2,
                0.3
            ]
        }
    })";

    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(resp, results);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0].size(), 3);
    ASSERT_FLOAT_EQ(results[0][0], 0.1F);
    ASSERT_FLOAT_EQ(results[0][1], 0.2F);
    ASSERT_FLOAT_EQ(results[0][2], 0.3F);

    resp = R"({
        "embeddings": [
            {
                "values":[
                    1.1,
                    1.2
                ]
            },
            {
                "values":[
                    2.1,
                    2.2,
                    2.3
                ]
            }
        ]
    })";

    results.clear();
    st = adapter.parse_embedding_response(resp, results);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(results.size(), 2);
    ASSERT_EQ(results[0].size(), 2);
    ASSERT_EQ(results[1].size(), 3);
    ASSERT_FLOAT_EQ(results[0][0], 1.1F);
    ASSERT_FLOAT_EQ(results[0][1], 1.2F);
    ASSERT_FLOAT_EQ(results[1][0], 2.1F);
    ASSERT_FLOAT_EQ(results[1][1], 2.2F);
    ASSERT_FLOAT_EQ(results[1][2], 2.3F);
}

TEST(EMBED_TEST, gemini_adapter_rejects_non_object_embedding_item) {
    GeminiAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(R"({"embeddings":[1]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, gemini_adapter_rejects_non_numeric_batch_embedding) {
    GeminiAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st =
            adapter.parse_embedding_response(R"({"embeddings":[{"values":[0.1,"bad"]}]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, gemini_adapter_rejects_non_numeric_single_embedding) {
    GeminiAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st =
            adapter.parse_embedding_response(R"({"embedding":{"values":[0.1,"bad"]}})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, voyageai_adapter_embedding_request) {
    VoyageAIAdapter adapter;
    TAIResource config;
    config.model_name = "voyage-multimodal-3";
    config.api_key = "test_voyage_key";
    adapter.init(config);

    // header test
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    EXPECT_STREQ(mock_client.get()->data, "Authorization: Bearer test_voyage_key");
    EXPECT_STREQ(mock_client.get()->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"embed with voyage"};
    std::string request_body;
    Status st = adapter.build_embedding_request(inputs, request_body);
    ASSERT_TRUE(st.ok());

    // body test
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    // model name
    ASSERT_TRUE(doc.HasMember("model")) << "Missing model field";
    ASSERT_TRUE(doc["model"].IsString()) << "Model field is not a string";
    ASSERT_STREQ(doc["model"].GetString(), "voyage-multimodal-3");

    // input
    ASSERT_TRUE(doc.HasMember("input")) << "Missing input field";
    ASSERT_TRUE(doc["input"].IsArray()) << "Input field is not an array";
    ASSERT_EQ(doc["input"].Size(), 1);
    ASSERT_STREQ(doc["input"][0].GetString(), "embed with voyage");

    // dimension parameter
    ASSERT_FALSE(doc.HasMember("output_dimension"));

    config.model_name = "voyage-3.5";
    adapter.init(config);
    rapidjson::Document option;
    option.Parse(R"({"output_dimension":1024})");
    st = adapter.build_embedding_request(inputs, request_body, &option);
    ASSERT_TRUE(st.ok());
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";
    ASSERT_TRUE(doc.HasMember("model"));
    ASSERT_STREQ(doc["model"].GetString(), "voyage-3.5") << request_body;
    ASSERT_TRUE(doc.HasMember("output_dimension")) << request_body;
}

TEST(EMBED_TEST, voyageai_adapter_parse_embedding_response) {
    VoyageAIAdapter adapter;

    std::string resp = R"({
        "object": "list",
        "data": [
            {
            "embedding": [0.1, 0.2, 0.3],
            "index": 0
            },
            {
            "embedding": [0.4, 0.5],
            "index": 1
            }
        ],
        "model": "voyage-3.5",
        "usage": {
            "total_tokens": 10
        }
    })";

    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(resp, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 2);
    ASSERT_EQ(results[0].size(), 3);
    ASSERT_EQ(results[1].size(), 2);
    ASSERT_FLOAT_EQ(results[0][0], 0.1F);
    ASSERT_FLOAT_EQ(results[0][1], 0.2F);
    ASSERT_FLOAT_EQ(results[0][2], 0.3F);
    ASSERT_FLOAT_EQ(results[1][0], 0.4F);
    ASSERT_FLOAT_EQ(results[1][1], 0.5F);
}

TEST(EMBED_TEST, voyageai_adapter_rejects_non_object_data_item) {
    VoyageAIAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(R"({"data":[1]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, voyageai_adapter_rejects_non_numeric_embedding) {
    VoyageAIAdapter adapter;
    std::vector<std::vector<float>> results;
    Status st =
            adapter.parse_embedding_response(R"({"data":[{"embedding":[0.1,"bad"]}]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(EMBED_TEST, voyageai_adapter_parse_error_test) {
    VoyageAIAdapter adapter;

    // doc is not an object
    std::string resp = R"(
        "object": "list",
        "data": [
            {
            "embedding": [0.1, 0.2, 0.3],
            "index": 0
            },
            {
            "embedding": [0.4, 0.5],
            "index": 1
            }
        ],
        "model": "voyage-3.5",
        "usage": {
            "total_tokens": 10
        }
    )";
    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(resp, results);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Failed to parse  response"));

    // `data` is not an array
    resp = R"({
        "object": "list",
        "data": {
            "embedding": [0.1, 0.2, 0.3],
            "index": 0
        },
        "model": "voyage-3.5",
        "usage": {
            "total_tokens": 10
        }
    })";
    st = adapter.parse_embedding_response(resp, results);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Invalid  response format"));

    // member `embedding` is missing
    resp = R"({
        "object": "list",
        "data": [
            {
            "embeddings": [0.1, 0.2, 0.3],
            "index": 0
            }
        ],
        "model": "voyage-3.5",
        "usage": {
            "total_tokens": 10
        }
    })";
    st = adapter.parse_embedding_response(resp, results);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Invalid  response format"));
}

TEST(EMBED_TEST, deepseek_adapter_embedding_request) {
    DeepSeekAdapter adapter;
    TAIResource config;
    config.model_name = "deepseek-embedding";
    config.api_key = "test_deepseek_key";
    adapter.init(config);

    // header test
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    curl_slist* headers = mock_client.get();
    ASSERT_TRUE(headers != nullptr);
    EXPECT_STREQ(headers->data, "Authorization: Bearer test_deepseek_key");
    EXPECT_STREQ(headers->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"embed with deepseek"};
    std::string request_body;
    Status st = adapter.build_embedding_request(inputs, request_body);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string(),
                ::testing::HasSubstr("Currently supported providers are OpenAI, Gemini, "
                                     "Voyage, Jina, Qwen, and Minimax"));
}

TEST(EMBED_TEST, deepseek_adapter_parse_embedding_response) {
    DeepSeekAdapter adapter;

    std::string resp = R"({
        "data": [
            {
                "embedding": [0.1, 0.2, 0.3, 0.4, 0.5],
                "index": 0,
                "object": "embedding"
            }
        ],
        "model": "deepseek-embedding",
        "object": "list",
        "usage": {
            "prompt_tokens": 4,
            "total_tokens": 4
        }
    })";

    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(resp, results);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string(),
                ::testing::HasSubstr("Currently supported providers are OpenAI, Gemini, "
                                     "Voyage, Jina, Qwen, and Minimax"));
}

TEST(EMBED_TEST, moonshot_adapter_embedding_request) {
    MoonShotAdapter adapter;
    TAIResource config;
    config.model_name = "moonshot-embedding";
    config.api_key = "test_moonshot_key";
    adapter.init(config);

    // header test
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    curl_slist* headers = mock_client.get();
    ASSERT_TRUE(headers != nullptr);
    EXPECT_STREQ(headers->data, "Authorization: Bearer test_moonshot_key");
    EXPECT_STREQ(headers->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"embed with moonshot"};
    std::string request_body;
    Status st = adapter.build_embedding_request(inputs, request_body);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string(),
                ::testing::HasSubstr("Currently supported providers are OpenAI, Gemini, "
                                     "Voyage, Jina, Qwen, and Minimax"));
}

TEST(EMBED_TEST, moonshot_adapter_parse_embedding_response) {
    MoonShotAdapter adapter;

    std::string resp = R"({
        "id": "embedding-123",
        "object": "list",
        "data": [
            {
                "embedding": [0.1, 0.2, 0.3, 0.4, 0.5],
                "index": 0,
                "object": "embedding"
            }
        ],
        "model": "moonshot-embedding",
        "usage": {
            "prompt_tokens": 3,
            "total_tokens": 3
        }
    })";

    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(resp, results);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string(),
                ::testing::HasSubstr("Currently supported providers are OpenAI, Gemini, "
                                     "Voyage, Jina, Qwen, and Minimax"));
}

TEST(EMBED_TEST, minimax_adapter_embedding_request) {
    MinimaxAdapter adapter;
    TAIResource config;
    config.model_name = "minimax-embedding";
    config.api_key = "test_minimax_key";
    adapter.init(config);

    // header test
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    curl_slist* headers = mock_client.get();
    ASSERT_TRUE(headers != nullptr);
    EXPECT_STREQ(headers->data, "Authorization: Bearer test_minimax_key");
    EXPECT_STREQ(headers->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"embed with minimax"};
    std::string request_body;
    Status st = adapter.build_embedding_request(inputs, request_body);
    ASSERT_TRUE(st.ok());

    // body test
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    // model name
    ASSERT_TRUE(doc.HasMember("model")) << "Missing model field";
    ASSERT_TRUE(doc["model"].IsString()) << "Model field is not a string";
    ASSERT_STREQ(doc["model"].GetString(), "minimax-embedding");

    // type
    ASSERT_TRUE(doc.HasMember("type")) << "Missing type field";
    ASSERT_TRUE(doc["type"].IsString());
    ASSERT_STREQ(doc["type"].GetString(), "db");

    // input
    ASSERT_TRUE(doc.HasMember("texts")) << "Missing texts field";
    ASSERT_TRUE(doc["texts"].IsArray()) << "Texts field is not an array";
    ASSERT_EQ(doc["texts"].Size(), 1);
    ASSERT_STREQ(doc["texts"][0].GetString(), "embed with minimax");
}

TEST(EMBED_TEST, embed_function_multimodal_text_input) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource", "mock_resource", "mock_resource"};
    std::vector<std::string> file_json_rows = {
            R"({"content_type":"text","text":"hello multimodal"})",
            R"({"content_type":"TEXT","text":"plain text input"})",
            R"({"content_type":"image/png","uri":"https://example.com/a.png"})"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_file = create_jsonb_column(file_json_rows);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    class CapturingMultimodalMockAdapter : public MockAdapter {
    public:
        Status build_multimodal_embedding_request(
                const std::vector<MultimodalType>& media_types,
                const std::vector<std::string>& media_urls,
                const std::vector<std::string>& media_content_types, std::string& request_body,
                const rapidjson::Value* /*option*/) const override {
            captured_types = media_types;
            captured_inputs = media_urls;
            captured_content_types = media_content_types;
            request_body = "{}";
            return Status::OK();
        }

        mutable std::vector<MultimodalType> captured_types;
        mutable std::vector<std::string> captured_inputs;
        mutable std::vector<std::string> captured_content_types;
    };

    TAIResource config;
    config.provider_type = "MOCK";
    auto capturing_adapter = std::make_shared<CapturingMultimodalMockAdapter>();
    std::shared_ptr<AIAdapter> adapter = capturing_adapter;
    adapter->init(config);

    FunctionEmbed embed_func;
    Status exec_status =
            embed_func.execute(ctx.get(), block, {0, 1}, 2, file_json_rows.size(), config, adapter);

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    EXPECT_THAT(capturing_adapter->captured_types,
                ::testing::ElementsAre(MultimodalType::TEXT, MultimodalType::TEXT,
                                       MultimodalType::IMAGE));
    EXPECT_THAT(capturing_adapter->captured_inputs,
                ::testing::ElementsAre("hello multimodal", "plain text input",
                                       "https://example.com/a.png"));
    EXPECT_THAT(capturing_adapter->captured_content_types,
                ::testing::ElementsAre("text", "TEXT", "image/png"));

    const auto& col_array = assert_cast<const ColumnArray&>(*block.get_by_position(2).column);
    assert_mock_embedding_column(col_array, file_json_rows.size());
}

TEST(EMBED_TEST, embed_function_multimodal_text_missing_or_empty) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    for (const std::string& json_row : {std::string(R"({"content_type":"text"})"),
                                        std::string(R"({"content_type":"text","text":""})")}) {
        auto col_resource = ColumnHelper::create_column<DataTypeString>(
                std::vector<std::string> {"mock_resource"});
        auto col_file = create_jsonb_column({json_row});

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
        block.insert({nullptr,
                      std::make_shared<DataTypeArray>(
                              make_nullable(std::make_shared<DataTypeFloat32>())),
                      "result"});

        TAIResource config;
        config.provider_type = "MOCK";
        auto adapter = std::make_shared<CountingMultimodalMockAdapter>();
        std::shared_ptr<AIAdapter> base_adapter = adapter;
        base_adapter->init(config);

        FunctionEmbed embed_func;
        Status exec_status =
                embed_func.execute(ctx.get(), block, {0, 1}, 2, 1, config, base_adapter);
        ASSERT_FALSE(exec_status.ok()) << json_row;
        ASSERT_NE(exec_status.to_string().find("field 'text'"), std::string::npos)
                << exec_status.to_string();
    }
}

TEST(EMBED_TEST, embed_function_fused_multimodal_batch_and_nullable) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_embed_max_batch_size(2);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    class CapturingFusedMockAdapter : public MockAdapter {
    public:
        Status build_fused_multimodal_embedding_request(
                const std::vector<std::vector<MultimodalInputItem>>& fused_inputs,
                std::string& request_body, const rapidjson::Value* option) const override {
            EXPECT_NE(option, nullptr);
            batches.push_back(fused_inputs);
            request_body = "{}";
            return Status::OK();
        }

        mutable std::vector<std::vector<std::vector<MultimodalInputItem>>> batches;
    };

    auto nested_json = ColumnString::create();
    auto nested_null = ColumnUInt8::create();
    auto offsets = ColumnArray::ColumnOffsets::create();

    auto append_json = [&](const std::string& json) {
        JsonBinaryValue jsonb_value;
        Status st = jsonb_value.from_json_string(json);
        EXPECT_TRUE(st.ok()) << st.to_string();
        nested_json->insert_data(jsonb_value.value(), jsonb_value.size());
        nested_null->insert_value(0);
    };

    // Row 0: NULL row (placeholder 1 element)
    append_json(R"({"content_type":"text","text":"ignored"})");
    offsets->insert_value(1);
    // Row 1: text + image
    append_json(R"({"content_type":"text","text":"row1 text"})");
    append_json(R"({"content_type":"image/png","uri":"https://example.com/1.png"})");
    offsets->insert_value(3);
    // Row 2: video
    append_json(R"({"content_type":"video/mp4","uri":"https://example.com/2.mp4"})");
    offsets->insert_value(4);
    // Row 3: text
    append_json(R"({"content_type":"text","text":"row3 text"})");
    offsets->insert_value(5);

    auto col_array = ColumnArray::create(
            ColumnNullable::create(std::move(nested_json), std::move(nested_null)),
            std::move(offsets));
    std::vector<UInt8> row_null_map = {1, 0, 0, 0};
    auto null_col = ColumnUInt8::create();
    for (UInt8 v : row_null_map) {
        null_col->insert_value(v);
    }
    auto col_nullable_array = ColumnNullable::create(std::move(col_array), std::move(null_col));

    auto col_resource = ColumnHelper::create_column<DataTypeString>(std::vector<std::string> {
            "mock_resource", "mock_resource", "mock_resource", "mock_resource"});
    auto array_data_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeJsonb>())));
    auto return_type = make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())));

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_nullable_array), array_data_type, "fused"});
    block.insert({nullptr, return_type, "result"});

    TAIResource config;
    config.provider_type = "MOCK";
    auto capturing_adapter = std::make_shared<CapturingFusedMockAdapter>();
    std::shared_ptr<AIAdapter> adapter = capturing_adapter;
    adapter->init(config);

    FunctionEmbed embed_func;
    rapidjson::Document option;
    option.Parse(R"({"dimension":1024})");
    Status exec_status = embed_func.execute(ctx.get(), block, {0, 1}, 2, row_null_map.size(),
                                            config, adapter, &option);
    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();

    ASSERT_EQ(capturing_adapter->batches.size(), 2);
    ASSERT_EQ(capturing_adapter->batches[0].size(), 2);
    ASSERT_EQ(capturing_adapter->batches[1].size(), 1);
    ASSERT_EQ(capturing_adapter->batches[0][0].size(), 2);
    EXPECT_EQ(capturing_adapter->batches[0][0][0].type, MultimodalType::TEXT);
    EXPECT_EQ(capturing_adapter->batches[0][0][0].value, "row1 text");
    EXPECT_EQ(capturing_adapter->batches[0][0][1].type, MultimodalType::IMAGE);
    EXPECT_EQ(capturing_adapter->batches[0][0][1].value, "https://example.com/1.png");
    EXPECT_EQ(capturing_adapter->batches[0][1][0].type, MultimodalType::VIDEO);
    EXPECT_EQ(capturing_adapter->batches[1][0][0].type, MultimodalType::TEXT);
    EXPECT_EQ(capturing_adapter->batches[1][0][0].value, "row3 text");

    assert_mock_nullable_embedding_column(*block.get_by_position(2).column, row_null_map);
}

TEST(EMBED_TEST, embed_function_fused_multimodal_const_and_errors) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    // 1. Const ARRAY<JSON>
    {
        auto nested_json = create_jsonb_column(
                {R"({"content_type":"text","text":"const text"})",
                 R"({"content_type":"image/png","uri":"https://example.com/c.png"})"});
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(2);
        auto single_array = ColumnArray::create(std::move(nested_json), std::move(offsets));
        auto const_array = ColumnConst::create(std::move(single_array), 2);
        auto col_resource = ColumnHelper::create_column<DataTypeString>(
                std::vector<std::string> {"mock_resource", "mock_resource"});
        auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeJsonb>());
        auto return_type =
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>()));

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(const_array), array_type, "fused"});
        block.insert({nullptr, return_type, "result"});

        TAIResource config;
        config.provider_type = "MOCK";
        auto adapter = std::make_shared<MockAdapter>();
        std::shared_ptr<AIAdapter> base_adapter = adapter;
        base_adapter->init(config);

        FunctionEmbed embed_func;
        Status st = embed_func.execute(ctx.get(), block, {0, 1}, 2, 2, config, base_adapter);
        ASSERT_TRUE(st.ok()) << st.to_string();
        assert_mock_embedding_column(
                assert_cast<const ColumnArray&>(*block.get_by_position(2).column), 2);
    }

    // 2. Empty array error
    {
        auto nested_json = ColumnString::create();
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(0);
        auto empty_array = ColumnArray::create(std::move(nested_json), std::move(offsets));
        auto col_resource = ColumnHelper::create_column<DataTypeString>(
                std::vector<std::string> {"mock_resource"});
        auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeJsonb>());
        auto return_type =
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>()));

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(empty_array), array_type, "fused"});
        block.insert({nullptr, return_type, "result"});

        TAIResource config;
        config.provider_type = "MOCK";
        std::shared_ptr<AIAdapter> adapter = std::make_shared<MockAdapter>();
        adapter->init(config);
        FunctionEmbed embed_func;
        Status st = embed_func.execute(ctx.get(), block, {0, 1}, 2, 1, config, adapter);
        ASSERT_FALSE(st.ok());
        ASSERT_NE(st.to_string().find("can not be empty"), std::string::npos);
    }

    // 3. NULL element inside array error
    {
        auto nested_json = ColumnString::create();
        nested_json->insert_default();
        auto nested_null = ColumnUInt8::create();
        nested_null->insert_value(1);
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(1);
        auto arr = ColumnArray::create(
                ColumnNullable::create(std::move(nested_json), std::move(nested_null)),
                std::move(offsets));
        auto col_resource = ColumnHelper::create_column<DataTypeString>(
                std::vector<std::string> {"mock_resource"});
        auto array_type =
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeJsonb>()));
        auto return_type =
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>()));

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(arr), array_type, "fused"});
        block.insert({nullptr, return_type, "result"});

        TAIResource config;
        config.provider_type = "MOCK";
        std::shared_ptr<AIAdapter> adapter = std::make_shared<MockAdapter>();
        adapter->init(config);
        FunctionEmbed embed_func;
        Status st = embed_func.execute(ctx.get(), block, {0, 1}, 2, 1, config, adapter);
        ASSERT_FALSE(st.ok());
        ASSERT_NE(st.to_string().find("NULL element"), std::string::npos);
    }

    // 4. Non-JSON array error
    {
        auto nested_str =
                ColumnHelper::create_column<DataTypeString>(std::vector<std::string> {"not json"});
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insert_value(1);
        auto arr = ColumnArray::create(std::move(nested_str), std::move(offsets));
        auto col_resource = ColumnHelper::create_column<DataTypeString>(
                std::vector<std::string> {"mock_resource"});
        auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
        auto return_type =
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>()));

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(arr), array_type, "fused"});
        block.insert({nullptr, return_type, "result"});

        TAIResource config;
        config.provider_type = "MOCK";
        std::shared_ptr<AIAdapter> adapter = std::make_shared<MockAdapter>();
        adapter->init(config);
        FunctionEmbed embed_func;
        Status st = embed_func.execute(ctx.get(), block, {0, 1}, 2, 1, config, adapter);
        ASSERT_FALSE(st.ok());
        ASSERT_NE(st.to_string().find("ARRAY<JSON>"), std::string::npos);
    }
}

TEST(EMBED_TEST, embed_function_multimodal_non_object_json_errors) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    for (const std::string& bad_json :
         {std::string("null"), std::string("123"), std::string("[1, 2]")}) {
        // Scalar JSON
        {
            auto col_resource = ColumnHelper::create_column<DataTypeString>(
                    std::vector<std::string> {"mock_resource"});
            auto col_file = create_jsonb_column({bad_json});
            auto return_type = std::make_shared<DataTypeArray>(
                    make_nullable(std::make_shared<DataTypeFloat32>()));

            Block block;
            block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
            block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
            block.insert({nullptr, return_type, "result"});

            TAIResource config;
            config.provider_type = "MOCK";
            std::shared_ptr<AIAdapter> adapter = std::make_shared<MockAdapter>();
            adapter->init(config);
            FunctionEmbed embed_func;
            Status st = embed_func.execute(ctx.get(), block, {0, 1}, 2, 1, config, adapter);
            ASSERT_FALSE(st.ok()) << bad_json;
            ASSERT_NE(st.to_string().find("JSON object"), std::string::npos) << st.to_string();
        }

        // Fused ARRAY<JSON>
        {
            auto nested_json = create_jsonb_column({bad_json});
            auto offsets = ColumnArray::ColumnOffsets::create();
            offsets->insert_value(1);
            auto arr = ColumnArray::create(std::move(nested_json), std::move(offsets));
            auto col_resource = ColumnHelper::create_column<DataTypeString>(
                    std::vector<std::string> {"mock_resource"});
            auto array_type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeJsonb>());
            auto return_type = std::make_shared<DataTypeArray>(
                    make_nullable(std::make_shared<DataTypeFloat32>()));

            Block block;
            block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
            block.insert({std::move(arr), array_type, "fused"});
            block.insert({nullptr, return_type, "result"});

            TAIResource config;
            config.provider_type = "MOCK";
            std::shared_ptr<AIAdapter> adapter = std::make_shared<MockAdapter>();
            adapter->init(config);
            FunctionEmbed embed_func;
            Status st = embed_func.execute(ctx.get(), block, {0, 1}, 2, 1, config, adapter);
            ASSERT_FALSE(st.ok()) << bad_json;
            ASSERT_NE(st.to_string().find("JSON object"), std::string::npos) << st.to_string();
        }
    }
}

TEST(EMBED_TEST, embed_function_multimodal_preserves_embedded_nul) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    class CapturingNulAdapter : public MockAdapter {
    public:
        Status build_multimodal_embedding_request(
                const std::vector<MultimodalType>& media_types,
                const std::vector<std::string>& media_urls,
                const std::vector<std::string>& /*media_content_types*/, std::string& request_body,
                const rapidjson::Value* /*option*/) const override {
            captured_types = media_types;
            captured_inputs = media_urls;
            request_body = "{}";
            return Status::OK();
        }

        mutable std::vector<MultimodalType> captured_types;
        mutable std::vector<std::string> captured_inputs;
    };

    auto col_resource =
            ColumnHelper::create_column<DataTypeString>(std::vector<std::string> {"mock_resource"});
    auto col_file = create_jsonb_column({R"({"content_type":"text","text":"ab\u0000cd"})"});

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_file), std::make_shared<DataTypeJsonb>(), "file"});
    block.insert(
            {nullptr,
             std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeFloat32>())),
             "result"});

    TAIResource config;
    config.provider_type = "MOCK";
    auto capturing_adapter = std::make_shared<CapturingNulAdapter>();
    std::shared_ptr<AIAdapter> adapter = capturing_adapter;
    adapter->init(config);

    FunctionEmbed embed_func;
    Status st = embed_func.execute(ctx.get(), block, {0, 1}, 2, 1, config, adapter);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(capturing_adapter->captured_inputs.size(), 1);
    EXPECT_EQ(capturing_adapter->captured_inputs[0], std::string("ab\0cd", 5));
}

} // namespace doris
