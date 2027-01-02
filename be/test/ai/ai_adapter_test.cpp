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

#include "exprs/function/ai/ai_adapter.h"

#include <curl/curl.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gmock/gmock-matchers.h>
#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "common/status.h"
#include "exprs/function/ai/ai_classify.h"
#include "exprs/function/ai/ai_extract.h"
#include "exprs/function/ai/ai_sentiment.h"
#include "exprs/function/ai/ai_summarize.h"

namespace doris {

static void check_unique_members(const rapidjson::Value& value) {
    if (value.IsObject()) {
        for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it) {
            EXPECT_TRUE(value.FindMember(it->name) == it) << it->name.GetString();
            check_unique_members(it->value);
        }
    } else if (value.IsArray()) {
        for (const auto& element : value.GetArray()) {
            check_unique_members(element);
        }
    }
}

TEST(AI_ADAPTER_TEST, IgnoreLegacyGenerationParameters) {
    TAIResource config;
    config.__set_temperature(0.5);
    config.__set_max_tokens(256);
    config.__set_dimensions(768);
    config.__set_effort("high");

    OpenAIAdapter adapter;
    adapter.init(config);
    std::string body;
    rapidjson::Document request;
    ASSERT_TRUE(adapter.build_request_payload({"hi"}, "sys", body).ok());
    ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
    EXPECT_FALSE(request.HasMember("temperature"));
    EXPECT_FALSE(request.HasMember("max_tokens"));
    EXPECT_FALSE(request.HasMember("reasoning_effort"));

    ASSERT_TRUE(adapter.build_embedding_request({"hi"}, body).ok());
    ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
    EXPECT_EQ(768, request["dimensions"].GetInt());
}

TEST(AI_ADAPTER_TEST, LegacyEmbeddingDimensions) {
    struct Case {
        const char* provider;
        const char* key;
        const char* unsupported_model;
    };
    const Case cases[] = {{"OPENAI", "dimensions", "text-embedding-ada-002"},
                          {"LOCAL", "dimensions", nullptr},
                          {"ZHIPU", "dimensions", "embedding-2"},
                          {"VOYAGEAI", "output_dimension", "voyage-2"},
                          {"JINA", "dimensions", nullptr},
                          {"QWEN", "dimension", "text-embedding-v2"},
                          {"GEMINI", "outputDimensionality", "models/embedding-001"}};
    for (const auto& test : cases) {
        SCOPED_TRACE(test.provider);
        auto adapter = AIAdapterFactory::create_adapter(test.provider);
        TAIResource config;
        config.model_name = "model";
        config.__set_dimensions(768);
        adapter->init(config);
        rapidjson::Document option, request;
        option.SetObject().AddMember(rapidjson::StringRef(test.key), 256, option.GetAllocator());
        std::string body;
        for (bool override_dimension : {false, true}) {
            auto status = adapter->build_embedding_request({"a", "b"}, body,
                                                           override_dimension ? &option : nullptr);
            ASSERT_TRUE(status.ok()) << status.to_string();
            ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
            check_unique_members(request);
            if (request.HasMember("requests")) {
                ASSERT_EQ(2, request["requests"].Size());
                for (const auto& item : request["requests"].GetArray()) {
                    EXPECT_EQ(override_dimension ? 256 : 768, item[test.key].GetInt());
                }
            } else {
                EXPECT_EQ(override_dimension ? 256 : 768, request[test.key].GetInt());
            }
        }
        if (test.unsupported_model) {
            config.model_name = test.unsupported_model;
            adapter->init(config);
            ASSERT_TRUE(adapter->build_embedding_request({"a"}, body).ok());
            ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
            const rapidjson::Value& item =
                    request.HasMember("requests") ? request["requests"][0] : request;
            EXPECT_FALSE(item.HasMember(test.key));
        }
    }
}

TEST(AI_ADAPTER_TEST, TextOptions) {
    for (std::string provider :
         {"OPENAI", "DEEPSEEK", "MOONSHOT", "ZHIPU", "BAICHUAN", "QWEN", "MINIMAX", "LOCAL"}) {
        SCOPED_TRACE(provider);
        TAIResource config;
        config.provider_type = provider;
        config.endpoint = "/v1/chat/completions";
        auto adapter = AIAdapterFactory::create_adapter(provider);
        adapter->init(config);
        rapidjson::Document option, request;
        option.Parse(R"({"temperature":0.1,"temperature":0.9,"stop":["a"],"stop":["b"],
                         "extra":{"a":1},"extra":{"b":2,"b":3},"items":[{"x":1,"x":2}]})");
        std::string body;
        ASSERT_TRUE(adapter->build_request_payload({"hi"}, "sys", body, true, &option).ok());
        ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
        check_unique_members(request);
        EXPECT_DOUBLE_EQ(0.9, request["temperature"].GetDouble());
        EXPECT_FALSE(request.HasMember("max_tokens"));
        EXPECT_STREQ("b", request["stop"][0].GetString());
        EXPECT_EQ(1, request["extra"].MemberCount());
        EXPECT_EQ(3, request["extra"]["b"].GetInt());
        EXPECT_EQ(2, request["items"][0]["x"].GetInt());
        bool schema = provider != "MINIMAX" && provider != "LOCAL";
        EXPECT_EQ(schema, request.HasMember("response_format"));
        for (auto key : {"model", "messages"}) {
            option.SetObject().AddMember(rapidjson::StringRef(key), true, option.GetAllocator());
            auto status = adapter->build_request_payload({"hi"}, "sys", body, true, &option);
            EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
            EXPECT_NE(std::string::npos, status.to_string().find(key));
        }
        option.Parse(R"({"stream":true,"response_format":{"type":"text"}})");
        ASSERT_TRUE(adapter->build_request_payload({"hi"}, "sys", body, true, &option).ok());
        ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
        check_unique_members(request);
        for (const auto& member : option.GetObject()) {
            EXPECT_EQ(member.value, request[member.name]);
        }
    }
}

TEST(AI_ADAPTER_TEST, NestedGenerationOptions) {
    struct Case {
        const char* provider;
        const char* parent;
        const char* format;
        const char* json;
    };
    const Case cases[] = {
            {"OPENAI", "text", "format", R"({"text":{"verbosity":"low"},"reasoning":{"x":1}})"},
            {"ANTHROPIC", "output_config", "format", R"({"output_config":{"verbosity":"low"}})"},
            {"GEMINI", "generationConfig", "responseFormat",
             R"({"generationConfig":{"verbosity":"low","temperature":0.2,"thinkingConfig":{"x":1}}})"}};
    for (auto& test : cases) {
        SCOPED_TRACE(test.provider);
        TAIResource config;
        config.endpoint = "/v1/responses";
        auto adapter = AIAdapterFactory::create_adapter(test.provider);
        adapter->init(config);
        rapidjson::Document option, request;
        option.Parse(test.json);
        std::string body;
        ASSERT_TRUE(adapter->build_request_payload({"hi"}, "sys", body, true, &option).ok());
        ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
        check_unique_members(request);
        const auto& parent = request[test.parent];
        EXPECT_TRUE(parent[test.format].IsObject());
        EXPECT_STREQ("low", parent["verbosity"].GetString());
        if (request.HasMember("reasoning")) {
            EXPECT_EQ(1, request["reasoning"]["x"].GetInt());
        } else if (request.HasMember("generationConfig")) {
            EXPECT_DOUBLE_EQ(0.2, parent["temperature"].GetDouble());
            EXPECT_EQ(1, parent["thinkingConfig"]["x"].GetInt());
        }
        option[test.parent].AddMember(rapidjson::StringRef(test.format), 1, option.GetAllocator());
        ASSERT_TRUE(adapter->build_request_payload({"hi"}, "sys", body, true, &option).ok());
        ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
        check_unique_members(request);
        EXPECT_EQ(option[test.parent], request[test.parent]);
        option[test.parent].SetNull();
        ASSERT_TRUE(adapter->build_request_payload({"hi"}, "sys", body, true, &option).ok());
        EXPECT_TRUE(request.Parse(body.c_str())[test.parent].IsNull());
    }
    for (auto endpoint : {"/api/chat", "/api/generate"}) {
        LocalAdapter adapter;
        TAIResource config;
        config.endpoint = endpoint;
        adapter.init(config);
        rapidjson::Document option, request;
        option.Parse(R"({"options":{"temperature":0.3,"seed":4}})");
        std::string body;
        ASSERT_TRUE(adapter.build_request_payload({"hi"}, "sys", body, false, &option).ok());
        ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
        check_unique_members(request);
        EXPECT_DOUBLE_EQ(0.3, request["options"]["temperature"].GetDouble());
        EXPECT_FALSE(request["options"].HasMember("max_token"));
        EXPECT_EQ(4, request["options"]["seed"].GetInt());
    }
}

TEST(AI_ADAPTER_TEST, EmbeddingOptions) {
    for (std::string provider :
         {"OPENAI", "MINIMAX", "LOCAL", "VOYAGEAI", "JINA", "QWEN", "GEMINI"}) {
        SCOPED_TRACE(provider);
        auto adapter = AIAdapterFactory::create_adapter(provider);
        TAIResource config;
        config.model_name = "test-model";
        adapter->init(config);
        rapidjson::Document option, request;
        std::string body;
        for (bool media : {false, true}) {
            if (media && (provider == "MINIMAX" || provider == "OPENAI" || provider == "LOCAL")) {
                continue;
            }
            auto build = [&]() {
                if (!media) {
                    return adapter->build_embedding_request({"a", "b"}, body, &option);
                }
                return adapter->build_multimodal_embedding_request(
                        {MultimodalType::IMAGE, MultimodalType::IMAGE}, {"a", "b"},
                        {"image/png", "image/png"}, body, &option);
            };
            option.Parse(
                    R"({"extra":"test","extra":"search","dimension":128,"outputDimensionality":64})");
            ASSERT_TRUE(build().ok());
            ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
            check_unique_members(request);
            if (provider == "GEMINI") {
                ASSERT_EQ(2, request["requests"].Size());
                for (const auto& item : request["requests"].GetArray()) {
                    EXPECT_EQ(64, item["outputDimensionality"].GetInt());
                    EXPECT_STREQ("search", item["extra"].GetString());
                }
                for (auto key : {"model", "content"}) {
                    option.SetObject().AddMember(rapidjson::StringRef(key), 1,
                                                 option.GetAllocator());
                    EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, build().code());
                }
            } else if (media && provider == "QWEN") {
                EXPECT_FALSE(request.HasMember("extra"));
                EXPECT_EQ(128, request["parameters"]["dimension"].GetInt());
                EXPECT_STREQ("search", request["parameters"]["extra"].GetString());
            } else {
                EXPECT_STREQ("search", request["extra"].GetString());
            }
        }
    }
}

TEST(AI_ADAPTER_TEST, RerankProviderPayloads) {
    constexpr auto text = R"("train")";
    constexpr auto docs = R"(["boat","train","bridge"])";
    constexpr auto image = R"({"image":"https://example.com/train.jpg"})";
    constexpr auto mixed =
            R"([{"text":"bridge"},{"image":"https://example.com/train.jpg"},"boat"])";
    constexpr auto content =
            R"([{"content":[{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,YQ=="}},{"type":"text","text":"bridge"}]},{"content":[{"type":"text","text":"train"}]}])";
    constexpr auto top_n = R"({"top_n":1})";
    constexpr auto dashscope = R"({
        "output": {"results": [
            {"index": 0, "relevance_score": 0.9334521178273196},
            {"index": 2, "relevance_score": 0.34100082626411193}
        ]},
        "usage": {"prompt_tokens": 79, "total_tokens": 79},
        "request_id": "85ba5752-1900-47d2-8896-23f99b13f6e1"
    })";
    constexpr auto compatible = R"({
        "id": "85ba5752-1900-47d2-8896-23f99b13f6e1",
        "model": "qwen3-rerank",
        "results": [{"index": 1, "relevance_score": 0.9334521178273196}],
        "usage": {"prompt_tokens": 79, "total_tokens": 79}
    })";
    constexpr auto zhipu = R"({
        "id": "85ba5752-1900-47d2-8896-23f99b13f6e1",
        "model": "rerank",
        "results": [{"index": 1, "relevance_score": 0.9334521178273196}],
        "usage": {"prompt_tokens": 84, "total_tokens": 84}
    })";
    constexpr auto voyage = R"({
        "object": "list",
        "data": [{"index": 1, "relevance_score": 0.9334521178273196, "document": "train"}],
        "model": "rerank-3",
        "usage": {"total_tokens": 63}
    })";
    auto standard = [](const std::string& model, const std::string& document) {
        return R"({"model": ")" + model + R"(",
            "usage": {"total_tokens": 84, "prompt_tokens": 84},
            "results": [{"index": 1, "relevance_score": 0.9334521178273196, "document": )" +
               document + R"(}]})";
    };
    constexpr auto train = R"({"text":"train"})";
    struct Case {
        const char* provider;
        const char* path;
        const char* model;
        const char* query;
        const char* documents;
        const char* option;
        std::string response;
    };
    const Case cases[] = {
            {"QWEN", "/api/v1/services/rerank/text-rerank/text-rerank", "qwen3.7-text-rerank", text,
             R"(["train","boat","railway"])",
             R"({"top_n":2,"instruct":"Retrieve relevant passages."})", dashscope},
            {"QWEN", "/text-rerank", "qwen3-vl-rerank", image,
             R"([{"text":"train"},{"image":"https://example.com/boat.jpg"},{"video":"https://example.com/train.mp4"}])",
             R"({"top_n":2,"fps":1.0})", dashscope},
            {"QWEN", "/compatible-api/v1/reranks", "qwen3-rerank", text, docs, top_n, compatible},
            {"QWEN", "/v1/reranks", "qwen3-rerank", text, docs, top_n, compatible},
            {"QWEN", "/v1/reranks?key=abc#section", "qwen3-rerank", text, docs, top_n, compatible},
            {"QWEN", "/v1/reranks#section", "qwen3-rerank", text, docs, top_n, compatible},
            {"QWEN", "/text-rerank?next=/compatible-api/v1/reranks", "qwen3-rerank", text, docs,
             top_n, dashscope},
            {"JINA", "/v1/rerank", "jina-reranker-v3.5", text, docs, top_n,
             standard("jina-reranker-v3.5", train)},
            {"JINA", "/v1/rerank", "jina-reranker-m0", image, mixed, top_n,
             standard("jina-reranker-m0", image)},
            {"ZHIPU", "/api/paas/v4/rerank", "rerank", text, docs, top_n, zhipu},
            {"VOYAGEAI", "/v1/rerank", "rerank-3", text, docs,
             R"({"top_k":1,"return_documents":true})", voyage},
            {"LOCAL", "/v1/rerank", "BAAI/bge-reranker-v2-m3", text, docs, top_n,
             standard("BAAI/bge-reranker-v2-m3", train)},
            {"LOCAL", "/v1/rerank", "TomoroAI/tomoro-colqwen3-embed-4b", text, content, top_n,
             standard("TomoroAI/tomoro-colqwen3-embed-4b",
                      R"({"content":[{"type":"text","text":"train"}]})")},
            {"LOCAL", "/rerank", "BAAI/bge-reranker-v2-m3", text, docs, top_n,
             standard("BAAI/bge-reranker-v2-m3", train)},
            {"LOCAL", "/rerank", "Qwen/Qwen3-VL-Reranker-2B", image, mixed, top_n,
             standard("Qwen/Qwen3-VL-Reranker-2B", image)}};
    for (const auto& test : cases) {
        SCOPED_TRACE(test.path);
        SCOPED_TRACE(test.model);
        TAIResource resource;
        resource.provider_type = test.provider;
        resource.endpoint = std::string("https://example.com") + test.path;
        resource.model_name = test.model;
        auto adapter = AIAdapterFactory::create_adapter(test.provider);
        adapter->init(resource);
        rapidjson::Document query, documents, option, request;
        ASSERT_FALSE(query.Parse(test.query).HasParseError());
        ASSERT_TRUE(documents.Parse(test.documents).IsArray());
        ASSERT_TRUE(option.Parse(test.option).IsObject());
        std::string body;
        ASSERT_TRUE(adapter->build_rerank_request(query, documents, body, &option).ok());
        ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
        ASSERT_TRUE(request.HasMember("model"));
        EXPECT_EQ(resource.model_name, request["model"].GetString());
        const std::string_view response = test.response;
        if (response == dashscope) {
            ASSERT_TRUE(request.HasMember("input"));
            EXPECT_EQ(query, request["input"]["query"]);
            EXPECT_EQ(documents, request["input"]["documents"]);
            EXPECT_EQ(option, request["parameters"]);
            EXPECT_EQ(3, request.MemberCount());
        } else {
            EXPECT_EQ(query, request["query"]);
            EXPECT_EQ(documents, request["documents"]);
            auto limit = resource.provider_type == "VOYAGEAI" ? "top_k" : "top_n";
            EXPECT_EQ(1, request[limit].GetInt());
            if (response == voyage) {
                EXPECT_TRUE(request["return_documents"].GetBool());
            }
            EXPECT_EQ(3 + option.MemberCount(), request.MemberCount());
        }
        std::vector<std::pair<int32_t, double>> results;
        ASSERT_TRUE(adapter->parse_rerank_response(test.response, documents.Size(), results).ok());
        ASSERT_EQ(response == dashscope ? 2 : 1, results.size());
        EXPECT_EQ(response == dashscope ? 0 : 1, results[0].first);
        EXPECT_DOUBLE_EQ(0.9334521178273196, results[0].second);
        if (response == dashscope) {
            EXPECT_EQ(2, results[1].first);
            EXPECT_DOUBLE_EQ(0.34100082626411193, results[1].second);
        }
    }
}

TEST(AI_ADAPTER_TEST, LocalRerankAuthentication) {
    for (const std::string key : {"", "test-key"}) {
        TAIResource resource;
        resource.endpoint = "http://127.0.0.1/v1/rerank";
        resource.api_key = key;
        LocalAdapter adapter;
        adapter.init(resource);
        HttpClient client;
        ASSERT_TRUE(client.init(resource.endpoint, false, HttpClient::AuthTokenMode::NONE).ok());
        ASSERT_TRUE(adapter.set_authentication(&client).ok());
        std::vector<std::string> auth;
        for (auto* header = client._header_list; header; header = header->next) {
            if (std::string_view(header->data).starts_with("Authorization:")) {
                auth.emplace_back(header->data);
            }
        }
        if (key.empty()) {
            EXPECT_TRUE(auth.empty());
        } else {
            EXPECT_THAT(auth, testing::ElementsAre("Authorization: Bearer test-key"));
        }
    }
}

TEST(AI_ADAPTER_TEST, RerankJsonPassthrough) {
    constexpr auto standard = R"({"results":[{"index":1,"relevance_score":0.75}]})";
    struct Case {
        const char* provider;
        const char* endpoint;
        const char* response;
    };
    const Case cases[] = {
            {"QWEN", "/text-rerank",
             R"({"output":{"results":[{"index":1,"relevance_score":0.75}]}})"},
            {"QWEN", "/compatible-api/v1/rerank", standard},
            {"QWEN", "/v1/reranks", standard},
            {"JINA", "/rerank", standard},
            {"ZHIPU", "/rerank", standard},
            {"VOYAGEAI", "/rerank", R"({"data":[{"index":1,"relevance_score":0.75}]})"},
            {"LOCAL", "/rerank", standard}};
    rapidjson::Document query, docs, option;
    query.Parse(R"({"image":"image.jpg"})");
    docs.Parse(R"([{"text":"a"},{"content":[{"type":"text","text":"b"}]}])");
    for (const auto& test : cases) {
        SCOPED_TRACE(test.endpoint);
        SCOPED_TRACE(test.provider);
        TAIResource resource;
        resource.provider_type = test.provider;
        resource.endpoint = test.endpoint;
        resource.model_name = resource.endpoint == "/text-rerank" ? "test-model" : "";
        auto adapter = AIAdapterFactory::create_adapter(resource.provider_type);
        adapter->init(resource);
        option.Parse(resource.provider_type == "VOYAGEAI" ? R"({"top_k":2,"top_k":1})"
                                                          : R"({"top_n":2,"top_n":1})");
        std::string body;
        ASSERT_TRUE(adapter->build_rerank_request(query, docs, body, &option).ok());
        rapidjson::Document request;
        ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
        check_unique_members(request);
        EXPECT_EQ(!resource.model_name.empty(), request.HasMember("model"));
        if (!resource.model_name.empty()) {
            EXPECT_EQ(resource.model_name, request["model"].GetString());
        }
        bool native = resource.endpoint == "/text-rerank";
        const rapidjson::Value& input = native ? request["input"] : request;
        EXPECT_EQ(query, input["query"]);
        EXPECT_EQ(docs, input["documents"]);
        if (native) {
            EXPECT_EQ(1, request["parameters"]["top_n"].GetInt());
            option.SetObject();
            ASSERT_TRUE(adapter->build_rerank_request(query, docs, body, &option).ok());
            EXPECT_FALSE(request.Parse(body.c_str()).HasMember("parameters"));
        } else {
            EXPECT_EQ(1,
                      request[resource.provider_type == "VOYAGEAI" ? "top_k" : "top_n"].GetInt());
        }
        std::vector<std::pair<int32_t, double>> results;
        ASSERT_TRUE(adapter->parse_rerank_response(test.response, 2, results).ok());
        ASSERT_EQ(1, results.size());
        EXPECT_EQ(1, results.front().first);
        EXPECT_EQ(0.75, results.front().second);
        option.Parse(R"({"query":"custom"})");
        auto status = adapter->build_rerank_request(query, docs, body, &option);
        if (native) {
            ASSERT_TRUE(status.ok());
            ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
            EXPECT_EQ(query, request["input"]["query"]);
            EXPECT_EQ(option["query"], request["parameters"]["query"]);
        } else {
            EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
        }
    }
}

TEST(AI_ADAPTER_TEST, RerankResponseShape) {
    constexpr auto standard = R"({"results":[{"index":0,"relevance_score":0.9}]})";
    struct Case {
        const char* provider;
        const char* endpoint;
        const char* response;
    };
    const Case cases[] = {
            {"LOCAL", "/rerank", standard},
            {"QWEN", "/text-rerank", standard},
            {"QWEN", "/v1/reranks",
             R"({"output":{"results":[{"index":0,"relevance_score":0.9}]},"results":[]})"}};
    for (const auto& test : cases) {
        SCOPED_TRACE(test.response);
        TAIResource resource;
        resource.provider_type = test.provider;
        resource.endpoint = test.endpoint;
        auto adapter = AIAdapterFactory::create_adapter(test.provider);
        adapter->init(resource);
        std::vector<std::pair<int32_t, double>> results;
        ASSERT_TRUE(adapter->parse_rerank_response(test.response, 1, results).ok());
        EXPECT_THAT(results, testing::ElementsAre(testing::Pair(0, 0.9)));
    }
}

TEST(AI_ADAPTER_TEST, RerankUnsupportedProviders) {
    rapidjson::Value query("q"), docs(rapidjson::kArrayType);
    for (auto provider :
         {"OPENAI", "DEEPSEEK", "ANTHROPIC", "GEMINI", "MOONSHOT", "MINIMAX", "BAICHUAN"}) {
        SCOPED_TRACE(provider);
        auto adapter = AIAdapterFactory::create_adapter(provider);
        std::string body;
        std::vector<std::pair<int32_t, double>> results;
        EXPECT_EQ(ErrorCode::NOT_IMPLEMENTED_ERROR,
                  adapter->build_rerank_request(query, docs, body).code());
        EXPECT_EQ(ErrorCode::NOT_IMPLEMENTED_ERROR,
                  adapter->parse_rerank_response(R"({"data":[]})", 1, results).code());
    }
}

TEST(AI_ADAPTER_TEST, RerankInvalidResponses) {
    JinaAdapter adapter;
    std::vector<std::pair<int32_t, double>> results;
    for (auto body :
         {"{", "[]", "{}", R"({"results":{}})", R"({"results":[null]})",
          R"({"results":[{"index":1,"relevance_score":1}]})",
          R"({"results":[{"index":-1,"relevance_score":1}]})",
          R"({"results":[{"index":0.5,"relevance_score":1}]})",
          R"({"results":[{"index":"0","relevance_score":1}]})",
          R"({"results":[{"index":0,"relevance_score":1e999}]})",
          R"({"results":[{"index":0,"relevance_score":"1"}]})", R"({"results":[{"index":0}]})",
          R"({"results":[{"relevance_score":1}]})",
          R"({"results":[{"index":0,"relevance_score":1},{"index":0,"relevance_score":2}]})"}) {
        EXPECT_EQ(ErrorCode::INVALID_ARGUMENT,
                  adapter.parse_rerank_response(body, 1, results).code())
                << body;
    }
    ASSERT_TRUE(adapter.parse_rerank_response(R"({"results":[]})", 1, results).ok());
    EXPECT_TRUE(results.empty());
    for (auto body : {"{", "null", "[]", R"({"results":{}})", R"({"output":{"results":null}})"}) {
        EXPECT_EQ(ErrorCode::INVALID_ARGUMENT,
                  LocalAdapter().parse_rerank_response(body, 1, results).code());
        EXPECT_EQ(ErrorCode::INVALID_ARGUMENT,
                  QwenAdapter().parse_rerank_response(body, 1, results).code());
    }
}

TEST(AI_ADAPTER_TEST, parses_only_reported_usage_fields) {
    struct UsageCase {
        const char* provider;
        const char* body;
        std::optional<int64_t> prompt;
        std::optional<int64_t> completion;
        std::optional<int64_t> total;
    };
    const UsageCase cases[] = {
            {.provider = "OPENAI",
             .body = R"({"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})",
             .prompt = 7,
             .completion = 3,
             .total = 10},
            {.provider = "OPENAI",
             .body = R"({"usage":{"input_tokens":7,"output_tokens":3,"total_tokens":10}})",
             .prompt = 7,
             .completion = 3,
             .total = 10},
            {.provider = "OPENAI",
             .body = R"({"usage":{"prompt_tokens":7,"total_tokens":7}})",
             .prompt = 7,
             .completion = std::nullopt,
             .total = 7},
            {.provider = "OPENAI",
             .body = R"({"usage":{"prompt_tokens":0,"completion_tokens":0}})",
             .prompt = 0,
             .completion = 0,
             .total = std::nullopt},
            {.provider = "DEEPSEEK",
             .body = R"({"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})",
             .prompt = 7,
             .completion = 3,
             .total = 10},
            {.provider = "MOONSHOT",
             .body = R"({"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})",
             .prompt = 7,
             .completion = 3,
             .total = 10},
            {.provider = "MINIMAX",
             .body = R"({"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})",
             .prompt = 7,
             .completion = 3,
             .total = 10},
            {.provider = "ZHIPU",
             .body = R"({"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})",
             .prompt = 7,
             .completion = 3,
             .total = 10},
            {.provider = "BAICHUAN",
             .body = R"({"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})",
             .prompt = 7,
             .completion = 3,
             .total = 10},
            {.provider = "ANTHROPIC",
             .body = R"({"usage":{"input_tokens":7,"output_tokens":3,"cache_read_input_tokens":20}})",
             .prompt = 7,
             .completion = 3,
             .total = std::nullopt},
            {.provider = "GEMINI",
             .body = R"({"usageMetadata":{"promptTokenCount":7,"candidatesTokenCount":3,"totalTokenCount":12}})",
             .prompt = 7,
             .completion = 3,
             .total = 12},
            {.provider = "QWEN",
             .body = R"({"usage":{"input_tokens":7,"output_tokens":3,"total_tokens":10}})",
             .prompt = 7,
             .completion = 3,
             .total = 10},
            {.provider = "QWEN",
             .body = R"({"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})",
             .prompt = 7,
             .completion = 3,
             .total = 10},
            {.provider = "LOCAL",
             .body = R"({"prompt_eval_count":7,"eval_count":3})",
             .prompt = 7,
             .completion = 3,
             .total = std::nullopt},
            {.provider = "LOCAL",
             .body = R"({"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})",
             .prompt = 7,
             .completion = 3,
             .total = 10},
            {.provider = "VOYAGEAI",
             .body = R"({"usage":{"total_tokens":7}})",
             .prompt = std::nullopt,
             .completion = std::nullopt,
             .total = 7},
            {.provider = "JINA",
             .body = R"({"usage":{"total_tokens":7}})",
             .prompt = std::nullopt,
             .completion = std::nullopt,
             .total = 7},
            {.provider = "OPENAI",
             .body = R"({"error":{"message":"rate limited"},"usage":{"prompt_tokens":7}})",
             .prompt = 7,
             .completion = std::nullopt,
             .total = std::nullopt},
    };
    for (const auto& test : cases) {
        SCOPED_TRACE(test.provider);
        SCOPED_TRACE(test.body);
        const auto adapter = AIAdapterFactory::create_adapter(test.provider);
        const auto usage = adapter->parse_usage(test.body);
        EXPECT_EQ(usage.prompt_tokens, test.prompt);
        EXPECT_EQ(usage.completion_tokens, test.completion);
        EXPECT_EQ(usage.total_tokens, test.total);
    }
}

TEST(AI_ADAPTER_TEST, missing_or_malformed_usage_is_absent) {
    for (const auto* provider :
         {"OPENAI", "ANTHROPIC", "GEMINI", "QWEN", "LOCAL", "VOYAGEAI", "MOCK"}) {
        const auto adapter = AIAdapterFactory::create_adapter(provider);
        for (const auto* body :
             {"", "not json", "null", "[]", "{}", R"({"usage":[]})",
              R"({"usage":null,"usageMetadata":false})",
              R"({"usage":{"prompt_tokens":-1,"completion_tokens":"3","total_tokens":1.5,"input_tokens":true,"output_tokens":null},"usageMetadata":{"promptTokenCount":-1,"candidatesTokenCount":"3","totalTokenCount":1.5},"prompt_eval_count":-1,"eval_count":false})",
              R"({"usage":{"total_tokens":9223372036854775808}})"}) {
            SCOPED_TRACE(provider);
            SCOPED_TRACE(body);
            const auto usage = adapter->parse_usage(body);
            EXPECT_FALSE(usage.prompt_tokens.has_value());
            EXPECT_FALSE(usage.completion_tokens.has_value());
            EXPECT_FALSE(usage.total_tokens.has_value());
        }
    }
}

TEST(AI_ADAPTER_TEST, malformed_usage_field_does_not_discard_other_counts) {
    OpenAIAdapter adapter;
    const auto usage = adapter.parse_usage(
            R"({"usage":{"prompt_tokens":-1,"completion_tokens":3,"total_tokens":9223372036854775807}})");
    EXPECT_FALSE(usage.prompt_tokens.has_value());
    EXPECT_EQ(usage.completion_tokens, 3);
    EXPECT_EQ(usage.total_tokens, INT64_MAX);
}

class MockHttpClient : public HttpClient {
public:
    curl_slist* get() { return this->_header_list; }

private:
    std::unordered_map<std::string, std::string> _headers;
    std::string _content_type;
};

TEST(AI_ADAPTER_TEST, local_adapter_request_chat_endpoint) {
    LocalAdapter adapter;
    TAIResource config;
    config.model_name = "ollama";
    rapidjson::Document option;
    option.Parse(R"({"options":{"temperature":0.7,"max_token":128}})");
    config.endpoint = "http://localhost:11434/api/chat";
    adapter.init(config);

    // header test
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());
    EXPECT_STREQ(mock_client.get()->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"hello world"};
    std::string request_body;
    Status st = adapter.build_request_payload(inputs, FunctionAISummarize::system_prompt,
                                              request_body, false, &option);
    ASSERT_TRUE(st.ok());

    // body test
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    // general flags
    ASSERT_TRUE(doc.HasMember("model")) << "Missing model field";
    ASSERT_TRUE(doc["model"].IsString()) << "Model field is not a string";
    ASSERT_STREQ(doc["model"].GetString(), "ollama");
    ASSERT_TRUE(doc.HasMember("stream")) << "Missing stream field";
    ASSERT_TRUE(doc["stream"].IsBool()) << "Stream field is not a bool";
    ASSERT_FALSE(doc["stream"].GetBool());
    ASSERT_TRUE(doc.HasMember("think")) << "Missing think field";
    ASSERT_TRUE(doc["think"].IsBool()) << "Think field is not a bool";
    ASSERT_FALSE(doc["think"].GetBool());

    // options (temperature + max_token)
    ASSERT_FALSE(doc.HasMember("temperature")) << "Temperature should be nested in options";
    ASSERT_FALSE(doc.HasMember("max_tokens")) << "Max tokens should be nested in options";
    ASSERT_TRUE(doc.HasMember("options")) << "Missing options field";
    ASSERT_TRUE(doc["options"].IsObject()) << "Options is not an object";
    const auto& options = doc["options"];
    ASSERT_TRUE(options.HasMember("temperature")) << "Missing options.temperature field";
    ASSERT_TRUE(options["temperature"].IsNumber()) << "options.temperature is not a number";
    ASSERT_DOUBLE_EQ(options["temperature"].GetDouble(), 0.7);
    ASSERT_TRUE(options.HasMember("max_token")) << "Missing options.max_token field";
    ASSERT_TRUE(options["max_token"].IsInt()) << "options.max_token is not an integer";
    ASSERT_EQ(options["max_token"].GetInt(), 128);

    // content
    ASSERT_TRUE(doc.HasMember("messages")) << "Missing messages field";
    ASSERT_TRUE(doc["messages"].IsArray()) << "Messages is not an array";
    ASSERT_GE(doc["messages"].Size(), 2) << "Messages should contain system and user prompts";
    const auto& first_message = doc["messages"][0];
    ASSERT_TRUE(first_message.HasMember("role")) << "Message missing role field";
    ASSERT_TRUE(first_message["role"].IsString()) << "Role field is not a string";
    ASSERT_STREQ(first_message["role"].GetString(), "system");
    ASSERT_TRUE(first_message.HasMember("content")) << "Message missing content field";
    ASSERT_TRUE(first_message["content"].IsString()) << "Content field is not a string";
    ASSERT_STREQ(first_message["content"].GetString(), FunctionAISummarize::system_prompt);

    const auto& user_message = doc["messages"][doc["messages"].Size() - 1];
    ASSERT_TRUE(user_message.HasMember("role")) << "User message missing role field";
    ASSERT_TRUE(user_message["role"].IsString()) << "User role field is not a string";
    ASSERT_STREQ(user_message["role"].GetString(), "user");
    ASSERT_TRUE(user_message.HasMember("content")) << "User message missing content field";
    ASSERT_TRUE(user_message["content"].IsString()) << "User content field is not a string";
    ASSERT_STREQ(user_message["content"].GetString(), inputs[0].c_str());
}

TEST(AI_ADAPTER_TEST, local_adapter_request_generate_endpoint) {
    LocalAdapter adapter;
    TAIResource config;
    config.model_name = "ollama";
    rapidjson::Document option;
    option.Parse(R"({"options":{"temperature":0.8,"max_token":64}})");
    config.endpoint = "http://localhost:11434/api/generate";
    adapter.init(config);

    std::vector<std::string> inputs = {"hello world"};
    std::string request_body;
    Status st = adapter.build_request_payload(inputs, FunctionAISummarize::system_prompt,
                                              request_body, false, &option);
    ASSERT_TRUE(st.ok());

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    ASSERT_TRUE(doc.HasMember("model")) << "Missing model field";
    ASSERT_STREQ(doc["model"].GetString(), "ollama");
    ASSERT_TRUE(doc.HasMember("system")) << "Missing system field";
    ASSERT_TRUE(doc["system"].IsString()) << "System field is not a string";
    ASSERT_STREQ(doc["system"].GetString(), FunctionAISummarize::system_prompt);
    ASSERT_TRUE(doc.HasMember("prompt")) << "Missing prompt field";
    ASSERT_TRUE(doc["prompt"].IsString()) << "Prompt field is not a string";
    ASSERT_STREQ(doc["prompt"].GetString(), inputs[0].c_str());

    ASSERT_FALSE(doc.HasMember("messages")) << "Generate endpoint should not include messages";

    ASSERT_TRUE(doc.HasMember("options")) << "Missing options field";
    ASSERT_TRUE(doc["options"].IsObject()) << "Options is not an object";
    const auto& options = doc["options"];
    ASSERT_TRUE(options.HasMember("temperature")) << "Missing options.temperature field";
    ASSERT_DOUBLE_EQ(options["temperature"].GetDouble(), 0.8);
    ASSERT_TRUE(options.HasMember("max_token")) << "Missing options.max_token field";
    ASSERT_EQ(options["max_token"].GetInt(), 64);
}

TEST(AI_ADAPTER_TEST, local_adapter_parse_response) {
    LocalAdapter adapter;
    // OpenAI type
    std::string resp = R"({"choices":[{"message":{"content":"hi"}}]})";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "hi");

    // Simple text type
    resp = R"({"text":"simple result"})";
    results.clear();
    st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "simple result");

    resp = R"({"content":"simple result"})";
    results.clear();
    st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "simple result");

    // Ollama response type
    resp = R"({"response":"ollama result"})";
    results.clear();
    st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "ollama result");

    // Ollama chat message type
    resp = R"({"message":{"content":"ollama chat"}})";
    results.clear();
    st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "ollama chat");
}

TEST(AI_ADAPTER_TEST, local_adapter_request_default_endpoint) {
    LocalAdapter adapter;
    TAIResource config;
    config.model_name = "local-default";
    rapidjson::Document option;
    option.Parse(R"({"temperature":0.3,"max_tokens":42})");
    config.endpoint = "http://localhost:8000/v1/completions";
    adapter.init(config);

    std::vector<std::string> inputs = {"default prompt"};
    std::string request_body;
    Status st = adapter.build_request_payload(inputs, FunctionAISummarize::system_prompt,
                                              request_body, false, &option);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    ASSERT_TRUE(doc.HasMember("model"));
    ASSERT_STREQ(doc["model"].GetString(), "local-default");

    ASSERT_TRUE(doc.HasMember("temperature"));
    ASSERT_DOUBLE_EQ(doc["temperature"].GetDouble(), 0.3);

    ASSERT_TRUE(doc.HasMember("max_tokens"));
    ASSERT_EQ(doc["max_tokens"].GetInt(), 42);

    ASSERT_TRUE(doc.HasMember("messages"));
    ASSERT_TRUE(doc["messages"].IsArray());
    ASSERT_GE(doc["messages"].Size(), 2);

    const auto& system_msg = doc["messages"][0];
    ASSERT_TRUE(system_msg.HasMember("role"));
    ASSERT_STREQ(system_msg["role"].GetString(), "system");
    ASSERT_TRUE(system_msg.HasMember("content"));
    ASSERT_STREQ(system_msg["content"].GetString(), FunctionAISummarize::system_prompt);

    const auto& user_msg = doc["messages"][doc["messages"].Size() - 1];
    ASSERT_TRUE(user_msg.HasMember("role"));
    ASSERT_STREQ(user_msg["role"].GetString(), "user");
    ASSERT_TRUE(user_msg.HasMember("content"));
    ASSERT_STREQ(user_msg["content"].GetString(), inputs[0].c_str());
}

TEST(AI_ADAPTER_TEST, openai_adapter_completions_request) {
    OpenAIAdapter adapter;
    TAIResource config;
    config.model_name = "gpt-3.5-turbo";
    rapidjson::Document option;
    option.Parse(R"({"temperature":0.5,"max_tokens":64,"reasoning_effort":"low"})");
    config.api_key = "test_openai_key";
    adapter.init(config);

    // header
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    EXPECT_STREQ(mock_client.get()->data, "Authorization: Bearer test_openai_key");
    EXPECT_STREQ(mock_client.get()->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"hi openai"};
    std::string request_body;
    Status st = adapter.build_request_payload(inputs, FunctionAISentiment::system_prompt,
                                              request_body, false, &option);
    ASSERT_TRUE(st.ok());

    // body
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    // model
    ASSERT_TRUE(doc.HasMember("model")) << "Missing model field";
    ASSERT_TRUE(doc["model"].IsString()) << "Model field is not a string";
    ASSERT_STREQ(doc["model"].GetString(), "gpt-3.5-turbo");

    // temperature
    ASSERT_TRUE(doc.HasMember("temperature")) << "Missing temperature field";
    ASSERT_TRUE(doc["temperature"].IsNumber()) << "Temperature field is not a number";
    ASSERT_DOUBLE_EQ(doc["temperature"].GetDouble(), 0.5);

    // max token
    ASSERT_TRUE(doc.HasMember("max_tokens")) << "Missing max_tokens field";
    ASSERT_TRUE(doc["max_tokens"].IsInt()) << "Max_tokens field is not an integer";
    ASSERT_EQ(doc["max_tokens"].GetInt(), 64);
    ASSERT_TRUE(doc.HasMember("reasoning_effort"));
    ASSERT_STREQ(doc["reasoning_effort"].GetString(), "low");
    // msg
    ASSERT_TRUE(doc.HasMember("messages")) << "Missing messages field";
    ASSERT_TRUE(doc["messages"].IsArray()) << "Messages is not an array";
    ASSERT_GT(doc["messages"].Size(), 0) << "Messages array is empty";

    // system_prompt
    const auto& first_message = doc["messages"][0];
    ASSERT_TRUE(first_message.HasMember("role")) << "Message missing role field";
    ASSERT_TRUE(first_message["role"].IsString()) << "Role field is not a string";
    ASSERT_STREQ(first_message["role"].GetString(), "system");
    ASSERT_STREQ(first_message["content"].GetString(), FunctionAISentiment::system_prompt);

    // The content of the last message
    const auto& last_message = doc["messages"][doc["messages"].Size() - 1];
    ASSERT_TRUE(last_message.HasMember("content")) << "Message missing content field";
    ASSERT_TRUE(last_message["content"].IsString()) << "Content field is not a string";
    ASSERT_STREQ(last_message["content"].GetString(), inputs[0].c_str());
}

TEST(AI_ADAPTER_TEST, openai_adapter_completions_parse_response) {
    OpenAIAdapter adapter;
    std::string resp = R"({"choices":[{"message":{"content":"openai result"}}]})";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "openai result");
}

TEST(AI_ADAPTER_TEST, openai_adatper_responses_request) {
    OpenAIAdapter adapter;
    TAIResource config;
    config.model_name = "gpt-5";
    rapidjson::Document option;
    option.Parse(R"({"temperature":0.5,"max_output_tokens":64,"reasoning":{"effort":"max"}})");
    config.api_key = "test_openai_key";
    config.endpoint = "https://api.openai.com/v1/responses";
    adapter.init(config);

    // header
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    EXPECT_STREQ(mock_client.get()->data, "Authorization: Bearer test_openai_key");
    EXPECT_STREQ(mock_client.get()->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"hi openai"};
    std::string request_body;
    Status st = adapter.build_request_payload(inputs, FunctionAISentiment::system_prompt,
                                              request_body, false, &option);
    ASSERT_TRUE(st.ok());

    // body
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    // model
    ASSERT_TRUE(doc.HasMember("model")) << "Missing model field";
    ASSERT_TRUE(doc["model"].IsString()) << "Model field is not a string";
    ASSERT_STREQ(doc["model"].GetString(), "gpt-5");

    // temperature
    ASSERT_TRUE(doc.HasMember("temperature")) << "Missing temperature field";
    ASSERT_TRUE(doc["temperature"].IsNumber()) << "Temperature field is not a number";
    ASSERT_DOUBLE_EQ(doc["temperature"].GetDouble(), 0.5);

    // max tokens
    ASSERT_TRUE(doc.HasMember("max_output_tokens")) << "Missing max_output_tokens field";
    ASSERT_TRUE(doc["max_output_tokens"].IsInt()) << "max_output_tokens field is not an integer";
    ASSERT_EQ(doc["max_output_tokens"].GetInt(), 64);
    ASSERT_TRUE(doc.HasMember("reasoning"));
    ASSERT_TRUE(doc["reasoning"].IsObject());
    ASSERT_STREQ(doc["reasoning"]["effort"].GetString(), "max");

    // input
    ASSERT_TRUE(doc.HasMember("input")) << "Missing input field";
    ASSERT_TRUE(doc["input"].IsArray()) << "Input is not an array";
    ASSERT_GT(doc["input"].Size(), 0) << "Input array is empty";

    // system_prompt
    const auto& input = doc["input"];
    ASSERT_TRUE(input[0].HasMember("role")) << request_body;
    ASSERT_TRUE(input[0]["role"].IsString()) << "Role field is not a string";
    ASSERT_STREQ(input[0]["role"].GetString(), "system");
    ASSERT_TRUE(input[0].HasMember("content")) << request_body;
    ASSERT_TRUE(input[0]["content"].IsString()) << "Content field is not a string";
    ASSERT_STREQ(input[0]["content"].GetString(), FunctionAISentiment::system_prompt);

    // input content
    ASSERT_TRUE(input[1].HasMember("role")) << request_body;
    ASSERT_TRUE(input[1]["role"].IsString()) << "Role field is not a string";
    ASSERT_STREQ(input[1]["role"].GetString(), "user");
    ASSERT_TRUE(input[1].HasMember("content")) << request_body;
    ASSERT_TRUE(input[1]["content"].IsString()) << "Content field is not a string";
    ASSERT_STREQ(input[1]["content"].GetString(), inputs[0].c_str());
}

TEST(AI_ADAPTER_TEST, openai_adapter_responses_parse_response_skips_empty_reasoning) {
    OpenAIAdapter adapter;
    std::string resp = R"({
        "id": "resp_123", 
        "object": "response",
        "status": "completed",
        "output": [
            {
                "id": "rs_123",
                "type": "reasoning",
                "content": [],
                "summary": []
            },
            {
                "id": "msg_123",
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [
                    {
                        "type": "output_text",
                        "text": "openai response result",
                        "annotations": []
                    }
                ]
            }
        ]
    })";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "openai response result");
}

TEST(AI_ADAPTER_TEST, openai_adapter_responses_parse_response_skips_reasoning_text) {
    OpenAIAdapter adapter;
    std::string resp = R"({
        "id": "resp_456",
        "object": "response",
        "status": "completed",
        "output": [
            {
                "id": "rs_456",
                "type": "reasoning",
                "status": "completed",
                "content": [
                    {
                        "type": "reasoning_text",
                        "text": "The model reasoning must not become a batch result."
                    }
                ],
                "summary": []
            },
            {
                "id": "msg_456",
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [
                    {
                        "type": "output_text",
                        "text": "[\"translation one\",\"translation two\"]",
                        "annotations": []
                    }
                ]
            }
        ]
    })";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(results.size(), 2);
    EXPECT_EQ(results[0], "translation one");
    EXPECT_EQ(results[1], "translation two");
}

TEST(AI_ADAPTER_TEST, openai_adapter_responses_parse_response_rejects_incomplete_status) {
    OpenAIAdapter adapter;
    std::string resp = R"({
        "id": "resp_incomplete",
        "object": "response",
        "status": "incomplete",
        "incomplete_details": {
            "reason": "max_output_tokens"
        },
        "output": [
            {
                "id": "msg_incomplete",
                "type": "message",
                "status": "incomplete",
                "role": "assistant",
                "content": [
                    {
                        "type": "output_text",
                        "text": "[\"truncated result\"",
                        "annotations": []
                    }
                ]
            }
        ]
    })";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(), ::testing::HasSubstr("incomplete"));
    EXPECT_THAT(st.to_string(), ::testing::HasSubstr("max_output_tokens"));
    EXPECT_TRUE(results.empty());
}

TEST(AI_ADAPTER_TEST, openai_adapter_responses_status_cannot_fall_back_to_choices) {
    OpenAIAdapter adapter;
    std::string resp = R"({
        "object": "response",
        "status": "incomplete",
        "incomplete_details": {
            "reason": "max_output_tokens"
        },
        "output": null,
        "choices": [
            {
                "message": {
                    "content": "[\"partial result\"]"
                }
            }
        ]
    })";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string(), ::testing::HasSubstr("incomplete"));
    EXPECT_THAT(st.to_string(), ::testing::HasSubstr("max_output_tokens"));
    EXPECT_TRUE(results.empty());
}

TEST(AI_ADAPTER_TEST, openai_adapter_responses_parse_response_rejects_missing_final_text) {
    OpenAIAdapter adapter;
    std::string resp = R"({
        "id": "resp_no_text",
        "object": "response",
        "status": "completed",
        "output": [
            {
                "id": "rs_no_text",
                "type": "reasoning",
                "status": "completed",
                "content": [],
                "summary": []
            }
        ]
    })";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(results.empty());
}

TEST(AI_ADAPTER_TEST, openai_adapter_responses_parse_response_joins_output_text_before_parsing) {
    OpenAIAdapter adapter;
    std::string resp = R"({
        "id": "resp_split_text",
        "object": "response",
        "status": "completed",
        "output": [
            {
                "id": "msg_split_text_1",
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [
                    {
                        "type": "output_text",
                        "text": "[\"translation",
                        "annotations": []
                    },
                    {
                        "type": "output_text",
                        "text": " one\",",
                        "annotations": []
                    }
                ]
            },
            {
                "id": "msg_split_text_2",
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [
                    {
                        "type": "output_text",
                        "text": "\"translation two\"]",
                        "annotations": []
                    }
                ]
            }
        ]
    })";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(results.size(), 2);
    EXPECT_EQ(results[0], "translation one");
    EXPECT_EQ(results[1], "translation two");
}

TEST(AI_ADAPTER_TEST, openai_adapter_responses_parse_response_keeps_json_array_in_opaque_mode) {
    OpenAIAdapter adapter;
    std::string resp = R"({
        "id": "resp_opaque",
        "object": "response",
        "status": "completed",
        "output": [
            {
                "id": "msg_opaque",
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [
                    {
                        "type": "output_text",
                        "text": "[\"north\",",
                        "annotations": []
                    },
                    {
                        "type": "output_text",
                        "text": "\"south\"]",
                        "annotations": []
                    }
                ]
            }
        ]
    })";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results, false);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(results.size(), 1);
    EXPECT_EQ(results[0], R"(["north","south"])");
}

TEST(AI_ADAPTER_TEST, non_openai_text_adapters_keep_json_array_in_opaque_mode) {
    auto check_opaque_mode = [](const char* provider, AIAdapter& adapter,
                                const std::string& response) {
        SCOPED_TRACE(provider);
        std::vector<std::string> results;
        Status st = adapter.parse_response(response, results, false);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(results.size(), 1);
        EXPECT_EQ(results[0], R"(["north","south"])");
    };

    LocalAdapter local_adapter;
    check_opaque_mode("local", local_adapter,
                      R"({"choices":[{"message":{"content":"[\"north\",\"south\"]"}}]})");

    GeminiAdapter gemini_adapter;
    check_opaque_mode(
            "gemini", gemini_adapter,
            R"({"candidates":[{"content":{"parts":[{"text":"[\"north\",\"south\"]"}]}}]})");

    AnthropicAdapter anthropic_adapter;
    check_opaque_mode("anthropic", anthropic_adapter,
                      R"({"content":[{"type":"text","text":"[\"north\",\"south\"]"}]})");

    MockAdapter mock_adapter;
    check_opaque_mode("mock", mock_adapter, R"(["north","south"])");
}

TEST(AI_ADAPTER_TEST, openai_adapter_parse_response_keeps_mask_literals) {
    OpenAIAdapter adapter;
    std::string resp = R"({"choices":[{"message":{"content":"[MSKED]"}}]})";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "[MSKED]");

    resp = R"({"choices":[{"message":{"content":"[MASK]"}}]})";
    results.clear();
    st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "[MASK]");
}

TEST(AI_ADAPTER_TEST, gemini_adapter_request) {
    GeminiAdapter adapter;
    TAIResource config;
    rapidjson::Document option;
    option.Parse(R"({"generationConfig":{"temperature":0.2,"maxOutputTokens":32,
                    "thinkingConfig":{"thinkingLevel":"high"}}})");
    config.api_key = "test_gemini_key";
    adapter.init(config);

    // header test
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    EXPECT_STREQ(mock_client.get()->data, "x-goog-api-key: test_gemini_key");
    EXPECT_STREQ(mock_client.get()->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"hello gemini"};
    std::string request_body;
    Status st = adapter.build_request_payload(inputs, FunctionAIExtract::system_prompt,
                                              request_body, false, &option);
    ASSERT_TRUE(st.ok());

    // body test
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    ASSERT_TRUE(doc.HasMember("generationConfig"));
    const auto& gen_cfg = doc["generationConfig"];

    //temperature
    ASSERT_TRUE(gen_cfg.HasMember("temperature"));
    ASSERT_TRUE(gen_cfg["temperature"].IsNumber());
    ASSERT_DOUBLE_EQ(gen_cfg["temperature"].GetDouble(), 0.2);

    //max_token
    ASSERT_TRUE(gen_cfg.HasMember("maxOutputTokens")) << "Missing maxOutputTokens field";
    ASSERT_TRUE(gen_cfg["maxOutputTokens"].IsInt());
    ASSERT_EQ(gen_cfg["maxOutputTokens"].GetInt(), 32);
    ASSERT_TRUE(gen_cfg.HasMember("thinkingConfig"));
    ASSERT_TRUE(gen_cfg["thinkingConfig"].IsObject());
    ASSERT_STREQ(gen_cfg["thinkingConfig"]["thinkingLevel"].GetString(), "high");

    // system_prompt
    ASSERT_TRUE(doc.HasMember("systemInstruction")) << "Missing system field";
    ASSERT_TRUE(doc["systemInstruction"].IsObject()) << request_body;
    ASSERT_TRUE(doc["systemInstruction"].HasMember("parts")) << request_body;
    ASSERT_TRUE(doc["systemInstruction"]["parts"].IsArray()) << request_body;
    ASSERT_GT(doc["systemInstruction"]["parts"].Size(), 0) << request_body;

    const auto& content_sys = doc["systemInstruction"]["parts"][0];
    ASSERT_TRUE(content_sys.HasMember("text")) << "parts missing text field";
    ASSERT_TRUE(content_sys["text"].IsString()) << "Text field is not a string";
    ASSERT_STREQ(content_sys["text"].GetString(), FunctionAIExtract::system_prompt);

    // content structure
    ASSERT_TRUE(doc.HasMember("contents")) << "Missing contents field";
    ASSERT_TRUE(doc["contents"].IsArray()) << "Contents is not an array";
    ASSERT_GT(doc["contents"].Size(), 0) << "Contents array is empty";

    // content
    const auto& content = doc["contents"][0];
    ASSERT_TRUE(content.HasMember("parts")) << "Content missing parts field";
    ASSERT_TRUE(content["parts"].IsArray()) << "Parts is not an array";
    ASSERT_GT(content["parts"].Size(), 0) << "Parts array is empty";

    const auto& part = content["parts"][0];
    ASSERT_TRUE(part.HasMember("text")) << "Part missing text field";
    ASSERT_TRUE(part["text"].IsString()) << "Text field is not a string";
    ASSERT_STREQ(part["text"].GetString(), "hello gemini");
}

TEST(AI_ADAPTER_TEST, GeminiSkipsThoughtsAndJoinsTextParts) {
    GeminiAdapter adapter;
    std::vector<std::string> results;
    auto status = adapter.parse_response(
            R"({"candidates":[{"content":{"parts":[{"thought":true,"text":"summary"},
              {"text":"hello "},{"inlineData":{}},{"thought":false,"text":"world"}]}}]})",
            results, false);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_THAT(results, testing::ElementsAre("hello world"));
    results.clear();
    status = adapter.parse_response(
            R"({"candidates":[{"content":{"parts":[{"thought":true,"text":"summary"}]}}]})",
            results, false);
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, status.code());
    EXPECT_TRUE(results.empty());
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
              adapter.parse_response(R"({"candidates":[]})", results).code());
}

TEST(AI_ADAPTER_TEST, gemini_adapter_parse_response) {
    GeminiAdapter adapter;
    std::string resp = R"({"candidates":[{"content":{"parts":[{"text":"gemini result"}]}}]})";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "gemini result");
}

TEST(AI_ADAPTER_TEST, AnthropicMaxTokensOption) {
    AnthropicAdapter adapter;
    adapter.init(TAIResource {});
    rapidjson::Document option, request;
    option.Parse(R"({"max_tokens":4096})");
    std::string body;
    for (bool structured : {false, true}) {
        ASSERT_TRUE(adapter.build_request_payload({"hello"}, "sys", body, structured).ok());
        ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
        EXPECT_EQ(2048, request["max_tokens"].GetInt());
        ASSERT_TRUE(
                adapter.build_request_payload({"hello"}, "sys", body, structured, &option).ok());
        ASSERT_TRUE(request.Parse(body.c_str()).IsObject());
        check_unique_members(request);
        EXPECT_EQ(4096, request["max_tokens"].GetInt());
    }
}

TEST(AI_ADAPTER_TEST, anthropic_adapter_request) {
    AnthropicAdapter adapter;
    TAIResource config;
    config.model_name = "claude-3";
    rapidjson::Document option;
    option.Parse(R"({"temperature":1.0,"max_tokens":256,"output_config":{"effort":"medium"}})");
    config.api_key = "test_anthropic_key";
    config.anthropic_version = "2023-06-01";
    adapter.init(config);

    // header
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());

    EXPECT_STREQ(mock_client.get()->data, "x-api-key: test_anthropic_key");
    EXPECT_STREQ(mock_client.get()->next->data, "anthropic-version: 2023-06-01");
    EXPECT_STREQ(mock_client.get()->next->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"hi anthropic"};
    std::string request_body;
    Status st = adapter.build_request_payload(inputs, FunctionAIClassify::system_prompt,
                                              request_body, false, &option);
    ASSERT_TRUE(st.ok());

    // body
    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << "JSON parse error";
    ASSERT_TRUE(doc.IsObject()) << "JSON is not an object";

    // model
    ASSERT_TRUE(doc.HasMember("model")) << "Missing model field";
    ASSERT_TRUE(doc["model"].IsString()) << "Model field is not a string";
    ASSERT_STREQ(doc["model"].GetString(), "claude-3");

    // temperature
    ASSERT_TRUE(doc.HasMember("temperature")) << "Missing temperature field";
    ASSERT_TRUE(doc["temperature"].IsNumber()) << "Temperature field is not a number";
    ASSERT_DOUBLE_EQ(doc["temperature"].GetDouble(), 1.0);

    // max token
    ASSERT_TRUE(doc.HasMember("max_tokens")) << "Missing max_tokens field";
    ASSERT_TRUE(doc["max_tokens"].IsInt()) << "Max_tokens field is not an integer";
    ASSERT_EQ(doc["max_tokens"].GetInt(), 256);
    ASSERT_TRUE(doc.HasMember("output_config"));
    ASSERT_TRUE(doc["output_config"].IsObject());
    ASSERT_STREQ(doc["output_config"]["effort"].GetString(), "medium");

    // system_prompt
    ASSERT_TRUE(doc.HasMember("system")) << "Missing system field";
    ASSERT_TRUE(doc["system"].IsString()) << "System field is not a string";
    ASSERT_STREQ(doc["system"].GetString(), FunctionAIClassify::system_prompt);

    // message Format
    ASSERT_TRUE(doc.HasMember("messages")) << "Missing messages field";
    ASSERT_TRUE(doc["messages"].IsArray()) << "Messages is not an array";
    ASSERT_GT(doc["messages"].Size(), 0) << "Messages array is empty";

    const auto& message = doc["messages"][0];
    ASSERT_TRUE(message.HasMember("role")) << "Message missing role field";
    ASSERT_TRUE(message.HasMember("content")) << "Message missing content field";

    // content of the last message
    if (message["content"].IsArray()) {
        ASSERT_GT(message["content"].Size(), 0) << "Content array is empty";
        const auto& content = message["content"][0];
        ASSERT_TRUE(content.HasMember("type")) << "Content missing type field";
        ASSERT_TRUE(content.HasMember("text")) << "Content missing text field";
        ASSERT_STREQ(content["text"].GetString(), "hi anthropic");
    } else if (message["content"].IsString()) {
        ASSERT_STREQ(message["content"].GetString(), "hi anthropic");
    }
}

TEST(AI_ADAPTER_TEST, anthropic_adapter_parse_response) {
    AnthropicAdapter adapter;
    std::string resp = R"({"content":[{"type":"text","text":"anthropic result"}]})";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_TRUE(st.ok());
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0], "anthropic result");
}

TEST(AI_ADAPTER_TEST, unsupported_provider_type) {
    TAIResource config;
    config.provider_type = "not_exist";
    auto adapter = doris::AIAdapterFactory::create_adapter(config.provider_type);
    ASSERT_EQ(adapter, nullptr);
}

TEST(AI_ADAPTER_TEST, adapter_factory_all_types) {
    std::vector<std::string> types = {"LOCAL",  "OPENAI",   "MOONSHOT", "DEEPSEEK", "MINIMAX",
                                      "ZHIPU",  "QWEN",     "JINA",     "BAICHUAN", "ANTHROPIC",
                                      "GEMINI", "VOYAGEAI", "MOCK"};
    for (const auto& type : types) {
        auto adapter = doris::AIAdapterFactory::create_adapter(type);
        ASSERT_TRUE(adapter != nullptr) << "Adapter not found for type: " << type;
    }
}

TEST(AI_ADAPTER_TEST, local_adapter_parse_response_parse_error) {
    LocalAdapter adapter;
    std::string resp = "not a json";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
}

TEST(AI_ADAPTER_TEST, parse_response_wrong_type) {
    LocalAdapter adapter;
    // response field is not a string
    std::string resp = R"({"response":123})";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string().c_str(),
                ::testing::HasSubstr("Unsupported response format from local AI."));
}

TEST(AI_ADAPTER_TEST, local_adapter_rejects_non_object_choice) {
    LocalAdapter adapter;
    std::vector<std::string> results;
    Status st = adapter.parse_response(R"({"choices":[1]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(AI_ADAPTER_TEST, local_adapter_rejects_non_object_message) {
    LocalAdapter adapter;
    std::vector<std::string> results;
    Status st = adapter.parse_response(R"({"choices":[{"message":1}]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(AI_ADAPTER_TEST, openai_adapter_parse_response_choice_format_error) {
    OpenAIAdapter adapter;
    // message field missing
    std::string resp = R"({"choices":[{}]})";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Invalid choice format in  response"));

    // content field is not a string
    resp = R"({"choices":[{"message":{"content":123}}]})";
    results.clear();
    st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Invalid choice format in  response"));
}

TEST(AI_ADAPTER_TEST, openai_adapter_rejects_non_object_choice) {
    OpenAIAdapter adapter;
    std::vector<std::string> results;
    Status st = adapter.parse_response(R"({"choices":[1]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(AI_ADAPTER_TEST, openai_adapter_rejects_non_object_message) {
    OpenAIAdapter adapter;
    std::vector<std::string> results;
    Status st = adapter.parse_response(R"({"choices":[{"message":1}]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(AI_ADAPTER_TEST, openai_adapter_parse_response_parse_error) {
    OpenAIAdapter adapter;
    std::string resp = "not a json";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Failed to parse"));
}

TEST(AI_ADAPTER_TEST, openai_adapter_parse_response_choices_not_array) {
    OpenAIAdapter adapter;
    std::string resp = R"({"choices":123})";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Invalid  response format"));
}

TEST(AI_ADAPTER_TEST, gemini_adapter_parse_response_parse_error) {
    GeminiAdapter adapter;
    std::string resp = "not a json";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Failed to parse"));
}

TEST(AI_ADAPTER_TEST, gemini_parse_response_missing_candidates) {
    GeminiAdapter adapter;
    std::string resp = R"({"foo":"bar"})";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Invalid  response format"));
}

TEST(AI_ADAPTER_TEST, gemini_adapter_rejects_non_object_candidate) {
    GeminiAdapter adapter;
    std::vector<std::string> results;
    Status st = adapter.parse_response(R"({"candidates":[1]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(AI_ADAPTER_TEST, gemini_adapter_rejects_non_object_content) {
    GeminiAdapter adapter;
    std::vector<std::string> results;
    Status st = adapter.parse_response(R"({"candidates":[{"content":1}]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(AI_ADAPTER_TEST, gemini_adapter_rejects_non_object_part) {
    GeminiAdapter adapter;
    std::vector<std::string> results;
    Status st = adapter.parse_response(R"({"candidates":[{"content":{"parts":[1]}}]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(AI_ADAPTER_TEST, anthropic_adapter_parse_response_parse_error) {
    AnthropicAdapter adapter;
    std::string resp = "not a json";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Failed to parse"));
}

TEST(AI_ADAPTER_TEST, anthropic_adapter_parse_response_content_not_array) {
    AnthropicAdapter adapter;
    std::string resp = R"({"content":123})";
    std::vector<std::string> results;
    Status st = adapter.parse_response(resp, results);
    ASSERT_FALSE(st.ok());
    EXPECT_THAT(st.to_string().c_str(), ::testing::HasSubstr("Invalid  response format"));
}

TEST(AI_ADAPTER_TEST, anthropic_adapter_rejects_non_object_content_item) {
    AnthropicAdapter adapter;
    std::vector<std::string> results;
    Status st = adapter.parse_response(R"({"content":[1]})", results);
    ASSERT_FALSE(st.ok());
}

TEST(AI_ADAPTER_TEST, voyage_adapter_chat_test) {
    VoyageAIAdapter adapter;
    TAIResource config;
    config.api_key = "test_voyage_key";
    config.provider_type = "VoyageAI";

    adapter.init(config);
    MockHttpClient mock_client;
    Status auth_status = adapter.set_authentication(&mock_client);
    ASSERT_TRUE(auth_status.ok());
    EXPECT_STREQ(mock_client.get()->data, "Authorization: Bearer test_voyage_key");
    EXPECT_STREQ(mock_client.get()->next->data, "Content-Type: application/json");

    std::vector<std::string> inputs = {"test_inputs"};
    std::string request_body;
    Status st = adapter.build_request_payload(inputs, "test_system_prompt", request_body);
    ASSERT_FALSE(st.ok());
    ASSERT_STREQ(st.to_string().c_str(),
                 "[NOT_IMPLEMENTED_ERROR]VoyageAI don't support text generation");

    std::string response_body = "test_response_body";
    std::vector<std::string> result;
    st = adapter.parse_response(response_body, result);
    ASSERT_FALSE(st.ok());
    ASSERT_STREQ(st.to_string().c_str(),
                 "[NOT_IMPLEMENTED_ERROR]VoyageAI don't support text generation");
}

TEST(AI_ADAPTER_TEST, qwen_multimodal_embedding_request_image) {
    QwenAdapter adapter;
    TAIResource config;
    config.model_name = "tongyi-embedding-vision-plus";
    config.__set_dimensions(512);
    rapidjson::Document option;
    option.Parse(R"({"dimension":1024})");
    adapter.init(config);

    std::string request_body;
    Status st = adapter.build_multimodal_embedding_request(
            {MultimodalType::IMAGE}, {"https://a/b/c.png"}, {}, request_body, &option);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << request_body;
    ASSERT_TRUE(doc.IsObject());
    ASSERT_TRUE(doc.HasMember("model"));
    ASSERT_STREQ(doc["model"].GetString(), "tongyi-embedding-vision-plus");
    ASSERT_TRUE(doc.HasMember("input"));
    ASSERT_TRUE(doc["input"].HasMember("contents"));
    const auto& contents = doc["input"]["contents"];
    ASSERT_TRUE(contents.IsArray());
    ASSERT_EQ(contents.Size(), 1);
    ASSERT_TRUE(contents[0].HasMember("image"));
    ASSERT_STREQ(contents[0]["image"].GetString(), "https://a/b/c.png");
    ASSERT_TRUE(doc.HasMember("parameters"));
    ASSERT_TRUE(doc["parameters"].IsObject());
    ASSERT_TRUE(doc["parameters"].HasMember("dimension"));
    ASSERT_EQ(doc["parameters"]["dimension"].GetInt(), 1024);
}

TEST(AI_ADAPTER_TEST, qwen_multimodal_embedding_request_video) {
    QwenAdapter adapter;
    TAIResource config;
    config.model_name = "tongyi-embedding-vision-plus";
    rapidjson::Document option;
    option.Parse(R"({"dimension":1024})");
    adapter.init(config);

    std::string request_body;
    Status st = adapter.build_multimodal_embedding_request(
            {MultimodalType::VIDEO}, {"https://a/b/c.mp4"}, {}, request_body, &option);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << request_body;
    ASSERT_TRUE(doc.IsObject());
    ASSERT_TRUE(doc.HasMember("model"));
    ASSERT_STREQ(doc["model"].GetString(), "tongyi-embedding-vision-plus");
    ASSERT_TRUE(doc.HasMember("input"));
    ASSERT_TRUE(doc["input"].HasMember("contents"));
    const auto& contents = doc["input"]["contents"];
    ASSERT_TRUE(contents.IsArray());
    ASSERT_EQ(contents.Size(), 1);
    ASSERT_TRUE(contents[0].HasMember("video"));
    ASSERT_STREQ(contents[0]["video"].GetString(), "https://a/b/c.mp4");
    ASSERT_TRUE(doc.HasMember("parameters"));
    ASSERT_TRUE(doc["parameters"].IsObject());
    ASSERT_TRUE(doc["parameters"].HasMember("dimension"));
    ASSERT_EQ(doc["parameters"]["dimension"].GetInt(), 1024);
}

TEST(AI_ADAPTER_TEST, qwen_multimodal_embedding_batch_request) {
    QwenAdapter adapter;
    TAIResource config;
    config.model_name = "tongyi-embedding-vision-plus";
    adapter.init(config);

    std::vector<MultimodalType> media_types = {MultimodalType::IMAGE, MultimodalType::VIDEO};
    std::vector<std::string> media_urls = {"https://a/b/c.png", "https://a/b/c.mp4"};
    std::string request_body;
    Status st =
            adapter.build_multimodal_embedding_request(media_types, media_urls, {}, request_body);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << request_body;
    ASSERT_TRUE(doc.IsObject());
    ASSERT_TRUE(doc.HasMember("input"));
    ASSERT_TRUE(doc["input"].HasMember("contents"));
    const auto& contents = doc["input"]["contents"];
    ASSERT_TRUE(contents.IsArray());
    ASSERT_EQ(contents.Size(), 2);
    ASSERT_TRUE(contents[0].HasMember("image"));
    ASSERT_STREQ(contents[0]["image"].GetString(), "https://a/b/c.png");
    ASSERT_TRUE(contents[1].HasMember("video"));
    ASSERT_STREQ(contents[1]["video"].GetString(), "https://a/b/c.mp4");
}

TEST(AI_ADAPTER_TEST, qwen_multimodal_embedding_request_text_and_mixed) {
    QwenAdapter adapter;
    TAIResource config;
    config.model_name = "tongyi-embedding-vision-plus";
    adapter.init(config);

    std::vector<MultimodalType> media_types = {MultimodalType::TEXT, MultimodalType::IMAGE,
                                               MultimodalType::VIDEO};
    std::vector<std::string> media_inputs = {"multimodal embedding text", "https://a/b/c.png",
                                             "https://a/b/c.mp4"};
    std::string request_body;
    Status st =
            adapter.build_multimodal_embedding_request(media_types, media_inputs, {}, request_body);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << request_body;
    ASSERT_TRUE(doc.IsObject());
    const auto& contents = doc["input"]["contents"];
    ASSERT_TRUE(contents.IsArray());
    ASSERT_EQ(contents.Size(), 3);
    ASSERT_TRUE(contents[0].HasMember("text"));
    ASSERT_STREQ(contents[0]["text"].GetString(), "multimodal embedding text");
    ASSERT_TRUE(contents[1].HasMember("image"));
    ASSERT_STREQ(contents[1]["image"].GetString(), "https://a/b/c.png");
    ASSERT_TRUE(contents[2].HasMember("video"));
    ASSERT_STREQ(contents[2]["video"].GetString(), "https://a/b/c.mp4");
}

TEST(AI_ADAPTER_TEST, voyage_jina_gemini_multimodal_embedding_request_text) {
    {
        VoyageAIAdapter adapter;
        TAIResource config;
        config.model_name = "voyage-multimodal-3.5";
        adapter.init(config);

        std::string request_body;
        Status st = adapter.build_multimodal_embedding_request(
                {MultimodalType::TEXT}, {"voyage text"}, {"text"}, request_body);
        ASSERT_TRUE(st.ok()) << st.to_string();

        rapidjson::Document doc;
        doc.Parse(request_body.c_str());
        ASSERT_FALSE(doc.HasParseError()) << request_body;
        ASSERT_STREQ(doc["inputs"][0]["content"][0]["type"].GetString(), "text");
        ASSERT_STREQ(doc["inputs"][0]["content"][0]["text"].GetString(), "voyage text");
    }
    {
        JinaAdapter adapter;
        TAIResource config;
        config.model_name = "jina-embeddings-v4";
        adapter.init(config);

        std::string request_body;
        Status st = adapter.build_multimodal_embedding_request(
                {MultimodalType::TEXT}, {"jina text"}, {"text"}, request_body);
        ASSERT_TRUE(st.ok()) << st.to_string();

        rapidjson::Document doc;
        doc.Parse(request_body.c_str());
        ASSERT_FALSE(doc.HasParseError()) << request_body;
        ASSERT_STREQ(doc["input"][0]["text"].GetString(), "jina text");
    }
    {
        GeminiAdapter adapter;
        TAIResource config;
        config.model_name = "gemini-embedding-2-preview";
        adapter.init(config);

        std::string request_body;
        Status st = adapter.build_multimodal_embedding_request(
                {MultimodalType::TEXT}, {"gemini text"}, {"text/plain"}, request_body);
        ASSERT_TRUE(st.ok()) << st.to_string();

        rapidjson::Document doc;
        doc.Parse(request_body.c_str());
        ASSERT_FALSE(doc.HasParseError()) << request_body;
        const auto& part = doc["requests"][0]["content"]["parts"][0];
        ASSERT_TRUE(part.HasMember("text"));
        ASSERT_STREQ(part["text"].GetString(), "gemini text");
        ASSERT_FALSE(part.HasMember("file_data"));
    }
}

TEST(AI_ADAPTER_TEST, qwen_fused_multimodal_embedding_request) {
    QwenAdapter adapter;
    TAIResource config;
    config.model_name = "qwen3-vl-embedding";
    config.__set_dimensions(768);
    adapter.init(config);

    std::vector<std::vector<MultimodalInputItem>> fused_inputs = {
            {{MultimodalType::TEXT, "多模态向量模型", "text"},
             {MultimodalType::IMAGE,
              "https://img.alicdn.com/imgextra/i3/"
              "O1CN01rdstgY1uiZWt8gqSL_!!6000000006071-0-tps-1970-356.jpg",
              "image/jpeg"}},
            {{MultimodalType::TEXT, "多模态向量模型", "text"},
             {MultimodalType::IMAGE,
              "https://img.alicdn.com/imgextra/i3/"
              "O1CN01rdstgY1uiZWt8gqSL_!!6000000006071-0-tps-1970-356.jpg",
              "image/jpeg"}}};
    std::string request_body;
    rapidjson::Document option;
    ASSERT_TRUE(adapter.build_fused_multimodal_embedding_request(fused_inputs, request_body).ok());
    rapidjson::Document legacy;
    ASSERT_TRUE(legacy.Parse(request_body.c_str()).IsObject());
    EXPECT_EQ(768, legacy["parameters"]["dimension"].GetInt());
    option.Parse(R"({"dimension":1024})");
    Status st =
            adapter.build_fused_multimodal_embedding_request(fused_inputs, request_body, &option);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << request_body;
    ASSERT_TRUE(doc.IsObject());
    ASSERT_STREQ(doc["model"].GetString(), "qwen3-vl-embedding");
    check_unique_members(doc);
    ASSERT_EQ(doc["parameters"]["dimension"].GetInt(), 1024);
    const auto& contents = doc["input"]["contents"];
    ASSERT_TRUE(contents.IsArray());
    ASSERT_EQ(contents.Size(), 2);
    for (rapidjson::SizeType i = 0; i < 2; ++i) {
        ASSERT_TRUE(contents[i].IsObject());
        ASSERT_STREQ(contents[i]["text"].GetString(), "多模态向量模型");
        ASSERT_STREQ(contents[i]["image"].GetString(),
                     "https://img.alicdn.com/imgextra/i3/"
                     "O1CN01rdstgY1uiZWt8gqSL_!!6000000006071-0-tps-1970-356.jpg");
    }
}

TEST(AI_ADAPTER_TEST, qwen_fused_multimodal_embedding_request_errors) {
    QwenAdapter adapter;
    TAIResource config;
    config.model_name = "qwen3-vl-embedding";
    adapter.init(config);

    std::string request_body;
    Status empty_st = adapter.build_fused_multimodal_embedding_request({}, request_body);
    ASSERT_FALSE(empty_st.ok());

    Status empty_row_st = adapter.build_fused_multimodal_embedding_request({{}}, request_body);
    ASSERT_FALSE(empty_row_st.ok());

    Status dup_st = adapter.build_fused_multimodal_embedding_request(
            {{{MultimodalType::TEXT, "a", "text"}, {MultimodalType::TEXT, "b", "text"}}},
            request_body);
    ASSERT_FALSE(dup_st.ok());
    ASSERT_THAT(dup_st.to_string(), ::testing::HasSubstr("duplicate 'text' item"));

    Status audio_st = adapter.build_fused_multimodal_embedding_request(
            {{{MultimodalType::AUDIO, "https://a/b/c.mp3", "audio/mpeg"}}}, request_body);
    ASSERT_FALSE(audio_st.ok());
    ASSERT_THAT(audio_st.to_string(),
                ::testing::HasSubstr("QWEN only supports image/video/text fused multimodal embed"));
}

TEST(AI_ADAPTER_TEST, fused_multimodal_provider_support) {
    const std::vector<std::vector<MultimodalInputItem>> fused_inputs = {
            {{MultimodalType::TEXT, "hello", "text"}}};
    std::string request_body;

    for (const std::string& provider : {"LOCAL", "OPENAI", "VOYAGEAI", "JINA", "GEMINI"}) {
        auto adapter = AIAdapterFactory::create_adapter(provider);
        ASSERT_NE(adapter, nullptr);
        TAIResource config;
        config.provider_type = provider;
        adapter->init(config);
        Status st = adapter->build_fused_multimodal_embedding_request(fused_inputs, request_body);
        ASSERT_FALSE(st.ok()) << provider;
        ASSERT_THAT(st.to_string(), ::testing::HasSubstr("does not support fused multimodal Embed"))
                << provider;
    }
}

TEST(AI_ADAPTER_TEST, multimodal_embedding_preserves_embedded_nul) {
    const std::string text_with_nul("ab\0cd", 5);
    auto assert_json_text = [&](const rapidjson::Value& val) {
        ASSERT_TRUE(val.IsString());
        ASSERT_EQ(val.GetStringLength(), 5);
        EXPECT_EQ(std::string(val.GetString(), val.GetStringLength()), text_with_nul);
    };

    {
        QwenAdapter adapter;
        TAIResource config;
        config.model_name = "qwen3-vl-embedding";
        adapter.init(config);

        std::string request_body;
        ASSERT_TRUE(adapter.build_multimodal_embedding_request(
                                   {MultimodalType::TEXT}, {text_with_nul}, {"text"}, request_body)
                            .ok());
        rapidjson::Document doc;
        doc.Parse(request_body.data(), request_body.size());
        ASSERT_FALSE(doc.HasParseError());
        assert_json_text(doc["input"]["contents"][0]["text"]);

        std::string fused_body;
        ASSERT_TRUE(adapter.build_fused_multimodal_embedding_request(
                                   {{{MultimodalType::TEXT, text_with_nul, "text"}}}, fused_body)
                            .ok());
        rapidjson::Document fused_doc;
        fused_doc.Parse(fused_body.data(), fused_body.size());
        ASSERT_FALSE(fused_doc.HasParseError());
        assert_json_text(fused_doc["input"]["contents"][0]["text"]);
    }
    {
        VoyageAIAdapter adapter;
        TAIResource config;
        config.model_name = "voyage-multimodal-3.5";
        adapter.init(config);

        std::string request_body;
        ASSERT_TRUE(adapter.build_multimodal_embedding_request(
                                   {MultimodalType::TEXT}, {text_with_nul}, {"text"}, request_body)
                            .ok());
        rapidjson::Document doc;
        doc.Parse(request_body.data(), request_body.size());
        ASSERT_FALSE(doc.HasParseError());
        assert_json_text(doc["inputs"][0]["content"][0]["text"]);
    }
    {
        JinaAdapter adapter;
        TAIResource config;
        config.model_name = "jina-embeddings-v4";
        adapter.init(config);

        std::string request_body;
        ASSERT_TRUE(adapter.build_multimodal_embedding_request(
                                   {MultimodalType::TEXT}, {text_with_nul}, {"text"}, request_body)
                            .ok());
        rapidjson::Document doc;
        doc.Parse(request_body.data(), request_body.size());
        ASSERT_FALSE(doc.HasParseError());
        assert_json_text(doc["input"][0]["text"]);
    }
    {
        GeminiAdapter adapter;
        TAIResource config;
        config.model_name = "gemini-embedding-2-preview";
        adapter.init(config);

        std::string request_body;
        ASSERT_TRUE(adapter.build_multimodal_embedding_request(
                                   {MultimodalType::TEXT}, {text_with_nul}, {"text"}, request_body)
                            .ok());
        rapidjson::Document doc;
        doc.Parse(request_body.data(), request_body.size());
        ASSERT_FALSE(doc.HasParseError());
        assert_json_text(doc["requests"][0]["content"]["parts"][0]["text"]);
    }
}

TEST(AI_ADAPTER_TEST, qwen_multimodal_embedding_request_audio_not_supported) {
    QwenAdapter adapter;
    TAIResource config;
    config.model_name = "tongyi-embedding-vision-plus";
    adapter.init(config);

    std::string request_body;
    Status st = adapter.build_multimodal_embedding_request({MultimodalType::AUDIO},
                                                           {"https://a/b/c.mp3"}, {}, request_body);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string(),
                ::testing::HasSubstr("QWEN only supports image/video/text multimodal embed"));
    ASSERT_THAT(st.to_string(), ::testing::HasSubstr("audio"));
}

TEST(AI_ADAPTER_TEST, voyage_multimodal_embedding_request) {
    VoyageAIAdapter adapter;
    TAIResource config;
    config.model_name = "voyage-multimodal-3.5";
    adapter.init(config);

    std::string request_body;
    Status st = adapter.build_multimodal_embedding_request({MultimodalType::VIDEO},
                                                           {"https://a/b/c.mp4"}, {}, request_body);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << request_body;
    ASSERT_TRUE(doc.IsObject());
    ASSERT_TRUE(doc.HasMember("inputs"));
    const auto& inputs = doc["inputs"];
    ASSERT_TRUE(inputs.IsArray());
    ASSERT_EQ(inputs.Size(), 1);
    ASSERT_TRUE(inputs[0].HasMember("content"));
    const auto& content = inputs[0]["content"];
    ASSERT_TRUE(content.IsArray());
    ASSERT_EQ(content.Size(), 1);
    ASSERT_TRUE(content[0].HasMember("type"));
    ASSERT_STREQ(content[0]["type"].GetString(), "video_url");
    ASSERT_TRUE(content[0].HasMember("video_url"));
    ASSERT_STREQ(content[0]["video_url"].GetString(), "https://a/b/c.mp4");
    ASSERT_FALSE(doc.HasMember("dimensions"));
    ASSERT_FALSE(doc.HasMember("output_dimension"));
}

TEST(AI_ADAPTER_TEST, voyage_multimodal_embedding_batch_request) {
    VoyageAIAdapter adapter;
    TAIResource config;
    config.model_name = "voyage-multimodal-3.5";
    adapter.init(config);

    std::vector<MultimodalType> media_types = {MultimodalType::IMAGE, MultimodalType::VIDEO};
    std::vector<std::string> media_urls = {"https://a/b/c.png", "https://a/b/c.mp4"};
    std::string request_body;
    Status st =
            adapter.build_multimodal_embedding_request(media_types, media_urls, {}, request_body);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << request_body;
    ASSERT_TRUE(doc.IsObject());
    ASSERT_TRUE(doc.HasMember("inputs"));
    const auto& request_inputs = doc["inputs"];
    ASSERT_TRUE(request_inputs.IsArray());
    ASSERT_EQ(request_inputs.Size(), 2);
    ASSERT_TRUE(request_inputs[0]["content"].IsArray());
    ASSERT_STREQ(request_inputs[0]["content"][0]["type"].GetString(), "image_url");
    ASSERT_STREQ(request_inputs[0]["content"][0]["image_url"].GetString(), "https://a/b/c.png");
    ASSERT_TRUE(request_inputs[1]["content"].IsArray());
    ASSERT_STREQ(request_inputs[1]["content"][0]["type"].GetString(), "video_url");
    ASSERT_STREQ(request_inputs[1]["content"][0]["video_url"].GetString(), "https://a/b/c.mp4");
}

TEST(AI_ADAPTER_TEST, jina_multimodal_embedding_request) {
    JinaAdapter adapter;
    TAIResource config;
    config.model_name = "jina-embeddings-v4";
    rapidjson::Document option;
    config.__set_dimensions(768);
    option.Parse(R"({"dimensions":512,"task":"retrieval.passage"})");
    adapter.init(config);

    std::string request_body;
    Status st = adapter.build_multimodal_embedding_request(
            {MultimodalType::IMAGE}, {"https://a/b/c.jpg"}, {}, request_body, &option);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << request_body;
    ASSERT_TRUE(doc.IsObject());
    ASSERT_TRUE(doc.HasMember("task"));
    ASSERT_STREQ(doc["task"].GetString(), "retrieval.passage");
    ASSERT_TRUE(doc.HasMember("input"));
    const auto& input = doc["input"];
    ASSERT_TRUE(input.IsArray());
    ASSERT_EQ(input.Size(), 1);
    ASSERT_TRUE(input[0].HasMember("image"));
    ASSERT_STREQ(input[0]["image"].GetString(), "https://a/b/c.jpg");
    ASSERT_TRUE(doc.HasMember("dimensions"));
    ASSERT_EQ(doc["dimensions"].GetInt(), 512);
    check_unique_members(doc);
    ASSERT_TRUE(adapter.build_multimodal_embedding_request({MultimodalType::IMAGE},
                                                           {"https://a/b/c.jpg"}, {}, request_body)
                        .ok());
    ASSERT_TRUE(doc.Parse(request_body.c_str()).IsObject());
    EXPECT_FALSE(doc.HasMember("task"));
    EXPECT_EQ(768, doc["dimensions"].GetInt());
}

TEST(AI_ADAPTER_TEST, jina_multimodal_embedding_batch_request) {
    JinaAdapter adapter;
    TAIResource config;
    config.model_name = "jina-embeddings-v4";
    adapter.init(config);

    std::vector<MultimodalType> media_types = {MultimodalType::IMAGE, MultimodalType::VIDEO};
    std::vector<std::string> media_urls = {"https://a/b/c.jpg", "https://a/b/c.mp4"};
    std::string request_body;
    Status st =
            adapter.build_multimodal_embedding_request(media_types, media_urls, {}, request_body);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << request_body;
    ASSERT_TRUE(doc.IsObject());
    ASSERT_TRUE(doc.HasMember("input"));
    const auto& input = doc["input"];
    ASSERT_TRUE(input.IsArray());
    ASSERT_EQ(input.Size(), 2);
    ASSERT_TRUE(input[0].HasMember("image"));
    ASSERT_STREQ(input[0]["image"].GetString(), "https://a/b/c.jpg");
    ASSERT_TRUE(input[1].HasMember("video"));
    ASSERT_STREQ(input[1]["video"].GetString(), "https://a/b/c.mp4");
}

TEST(AI_ADAPTER_TEST, multimodal_provider_support) {
    OpenAIAdapter openai_adapter;
    TAIResource openai_config;
    openai_config.provider_type = "OPENAI";
    openai_adapter.init(openai_config);

    std::string request_body;
    Status st = openai_adapter.build_multimodal_embedding_request(
            {MultimodalType::IMAGE}, {"https://a/b/c.png"}, {}, request_body);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string(), ::testing::HasSubstr("does not support multimodal Embed"));
}

TEST(AI_ADAPTER_TEST, gemini_multimodal_embedding_request) {
    GeminiAdapter gemini_adapter;
    TAIResource gemini_config;
    gemini_config.provider_type = "GEMINI";
    gemini_config.model_name = "gemini-embedding-2-preview";
    gemini_config.__set_dimensions(512);
    rapidjson::Document option;
    option.Parse(R"({"outputDimensionality":768})");
    gemini_adapter.init(gemini_config);

    std::string body;
    ASSERT_TRUE(gemini_adapter
                        .build_multimodal_embedding_request({MultimodalType::TEXT}, {"hello"},
                                                            {"text/plain"}, body)
                        .ok());
    rapidjson::Document legacy;
    ASSERT_TRUE(legacy.Parse(body.c_str()).IsObject());
    EXPECT_EQ(512, legacy["requests"][0]["outputDimensionality"].GetInt());

    struct GeminiMultimodalCase {
        MultimodalType media_type;
        const char* media_url;
        const char* mime_type;
    };
    const std::vector<GeminiMultimodalCase> test_cases = {
            {MultimodalType::IMAGE, "https://a/b/c.jpg", "image/jpeg"},
            {MultimodalType::IMAGE, "https://a/b/c.webp", "image/webp"},
            {MultimodalType::AUDIO, "https://a/b/c.wav", "audio/wav"},
            {MultimodalType::VIDEO, "https://a/b/c.webm", "video/webm"},
    };

    for (const auto& test_case : test_cases) {
        std::string request_body;
        Status st = gemini_adapter.build_multimodal_embedding_request(
                {test_case.media_type}, {test_case.media_url}, {test_case.mime_type}, request_body,
                &option);
        ASSERT_TRUE(st.ok()) << st.to_string();

        rapidjson::Document doc;
        doc.Parse(request_body.c_str());
        ASSERT_FALSE(doc.HasParseError()) << request_body;
        ASSERT_TRUE(doc.IsObject());
        ASSERT_TRUE(doc.HasMember("requests"));
        ASSERT_TRUE(doc["requests"].IsArray());
        ASSERT_EQ(doc["requests"].Size(), 1);
        const auto& request = doc["requests"][0];
        ASSERT_TRUE(request.HasMember("model"));
        ASSERT_STREQ(request["model"].GetString(), "models/gemini-embedding-2-preview");
        ASSERT_TRUE(request.HasMember("outputDimensionality"));
        ASSERT_EQ(request["outputDimensionality"].GetInt(), 768);
        ASSERT_TRUE(request.HasMember("content"));
        ASSERT_TRUE(request["content"].HasMember("parts"));
        ASSERT_TRUE(request["content"]["parts"].IsArray());
        ASSERT_EQ(request["content"]["parts"].Size(), 1);
        ASSERT_TRUE(request["content"]["parts"][0].HasMember("file_data"));
        ASSERT_TRUE(request["content"]["parts"][0]["file_data"].IsObject());
        ASSERT_STREQ(request["content"]["parts"][0]["file_data"]["mime_type"].GetString(),
                     test_case.mime_type);
        ASSERT_STREQ(request["content"]["parts"][0]["file_data"]["file_uri"].GetString(),
                     test_case.media_url);
    }
}

TEST(AI_ADAPTER_TEST, gemini_multimodal_embedding_batch_request) {
    GeminiAdapter adapter;
    TAIResource config;
    config.provider_type = "GEMINI";
    config.model_name = "gemini-embedding-2-preview";
    rapidjson::Document option;
    option.Parse(R"({"outputDimensionality":768})");
    adapter.init(config);

    std::vector<MultimodalType> media_types = {MultimodalType::IMAGE, MultimodalType::AUDIO,
                                               MultimodalType::VIDEO};
    std::vector<std::string> media_urls = {"https://a/b/c.jpg", "https://a/b/c.wav",
                                           "https://a/b/c.webm"};
    std::vector<std::string> media_content_types = {"image/jpeg", "audio/wav", "video/webm"};
    std::string request_body;
    Status st = adapter.build_multimodal_embedding_request(
            media_types, media_urls, media_content_types, request_body, &option);
    ASSERT_TRUE(st.ok()) << st.to_string();

    rapidjson::Document doc;
    doc.Parse(request_body.c_str());
    ASSERT_FALSE(doc.HasParseError()) << request_body;
    ASSERT_TRUE(doc.IsObject());
    ASSERT_TRUE(doc.HasMember("requests"));
    const auto& requests = doc["requests"];
    ASSERT_TRUE(requests.IsArray());
    ASSERT_EQ(requests.Size(), 3);

    ASSERT_STREQ(requests[0]["model"].GetString(), "models/gemini-embedding-2-preview");
    ASSERT_EQ(requests[0]["outputDimensionality"].GetInt(), 768);
    ASSERT_STREQ(requests[0]["content"]["parts"][0]["file_data"]["mime_type"].GetString(),
                 "image/jpeg");
    ASSERT_STREQ(requests[0]["content"]["parts"][0]["file_data"]["file_uri"].GetString(),
                 "https://a/b/c.jpg");

    ASSERT_STREQ(requests[1]["content"]["parts"][0]["file_data"]["mime_type"].GetString(),
                 "audio/wav");
    ASSERT_STREQ(requests[1]["content"]["parts"][0]["file_data"]["file_uri"].GetString(),
                 "https://a/b/c.wav");

    ASSERT_STREQ(requests[2]["content"]["parts"][0]["file_data"]["mime_type"].GetString(),
                 "video/webm");
    ASSERT_STREQ(requests[2]["content"]["parts"][0]["file_data"]["file_uri"].GetString(),
                 "https://a/b/c.webm");
}

TEST(AI_ADAPTER_TEST, gemini_multimodal_embedding_request_empty_inputs) {
    GeminiAdapter adapter;
    TAIResource config;
    config.provider_type = "GEMINI";
    config.model_name = "gemini-embedding-2-preview";
    adapter.init(config);

    std::string request_body;
    Status st = adapter.build_multimodal_embedding_request({}, {}, {}, request_body);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string(),
                ::testing::HasSubstr("Gemini multimodal embed inputs can not be empty"));
}

TEST(AI_ADAPTER_TEST, gemini_multimodal_embedding_request_size_mismatch) {
    GeminiAdapter adapter;
    TAIResource config;
    config.provider_type = "GEMINI";
    config.model_name = "gemini-embedding-2-preview";
    adapter.init(config);

    std::string request_body;
    Status st = adapter.build_multimodal_embedding_request(
            {MultimodalType::IMAGE, MultimodalType::VIDEO}, {"https://a/b/c.png"}, {},
            request_body);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(
            st.to_string(),
            ::testing::HasSubstr(
                    "Gemini multimodal embed input size mismatch, media_types=2, media_urls=1"));
}

TEST(AI_ADAPTER_TEST, gemini_multimodal_embedding_content_type_size_mismatch) {
    GeminiAdapter adapter;
    TAIResource config;
    config.provider_type = "GEMINI";
    config.model_name = "gemini-embedding-2-preview";
    adapter.init(config);

    std::string request_body;
    Status st = adapter.build_multimodal_embedding_request({MultimodalType::IMAGE},
                                                           {"https://a/b/c.jpg"}, {}, request_body);
    ASSERT_FALSE(st.ok());
    ASSERT_THAT(st.to_string(), ::testing::HasSubstr("Gemini multimodal embed input size mismatch, "
                                                     "media_content_types=0, media_urls=1"));
}

TEST(AI_ADAPTER_TEST, gemini_parse_batch_embedding_response) {
    GeminiAdapter adapter;
    std::string resp = R"({
        "embeddings": [
            {"values": [0.1, 0.2, 0.3]},
            {"values": [0.4, 0.5]}
        ]
    })";

    std::vector<std::vector<float>> results;
    Status st = adapter.parse_embedding_response(resp, results);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(results.size(), 2);
    ASSERT_EQ(results[0].size(), 3);
    ASSERT_EQ(results[1].size(), 2);
    ASSERT_FLOAT_EQ(results[0][0], 0.1F);
    ASSERT_FLOAT_EQ(results[0][2], 0.3F);
    ASSERT_FLOAT_EQ(results[1][0], 0.4F);
    ASSERT_FLOAT_EQ(results[1][1], 0.5F);
}

TEST(AI_ADAPTER_TEST, batch_protocol_is_fixed_by_adapter_type) {
    OpenAIAdapter openai;
    DeepSeekAdapter deepseek;
    MoonShotAdapter moonshot;
    MinimaxAdapter minimax;
    ZhipuAdapter zhipu;
    QwenAdapter qwen;
    BaichuanAdapter baichuan;
    GeminiAdapter gemini;
    AnthropicAdapter anthropic;
    const AIAdapter* structured_adapters[] = {&openai, &deepseek, &moonshot, &minimax,  &zhipu,
                                              &qwen,   &baichuan, &gemini,   &anthropic};
    for (const auto* adapter : structured_adapters) {
        EXPECT_TRUE(adapter->supports_structured_batch());
    }
    LocalAdapter local;
    VoyageAIAdapter voyage;
    EXPECT_FALSE(local.supports_structured_batch());
    EXPECT_FALSE(voyage.supports_structured_batch());
}

TEST(AI_ADAPTER_TEST, structured_batch_results) {
    OpenAIAdapter adapter;
    TAIResource config;
    config.provider_type = "OPENAI";
    config.endpoint = "https://example.com/v1/chat/completions";
    adapter.init(config);
    std::vector<std::string> results;
    ASSERT_TRUE(
            adapter.parse_batch_response(
                           R"({"choices":[{"message":{"content":"{\"results\":[\"hello\",\"bye\"]}"}}]})",
                           results)
                    .ok());
    EXPECT_EQ(results, (std::vector<std::string> {"hello", "bye"}));
}

TEST(AI_ADAPTER_TEST, structured_batch_requests) {
    const std::vector<std::string> inputs = {
            R"([{"idx":0,"input":"Hello."},{"idx":1,"input":"Goodbye."}])"};
    rapidjson::Document expected_schema;
    expected_schema.Parse(
            R"({"type":"object","properties":{"results":{"type":"array","items":{"type":"string"}}},"required":["results"],"additionalProperties":false})");
    for (int api = 0; api < 4; ++api) {
        std::unique_ptr<AIAdapter> adapter;
        if (api < 2) {
            adapter = std::make_unique<OpenAIAdapter>();
        } else if (api == 2) {
            adapter = std::make_unique<GeminiAdapter>();
        } else {
            adapter = std::make_unique<AnthropicAdapter>();
        }
        TAIResource config;
        config.provider_type = api < 2 ? "OPENAI" : (api == 2 ? "GEMINI" : "ANTHROPIC");
        config.endpoint = api == 1 ? "https://example.com/v1/responses"
                                   : "https://example.com/v1/chat/completions";
        config.model_name = "test-model";
        constexpr const char* options[] = {
                R"({"reasoning_effort":"high"})", R"({"reasoning":{"effort":"high"}})",
                R"({"generationConfig":{"thinkingConfig":{"thinkingLevel":"high"}}})",
                R"({"output_config":{"effort":"high"}})"};
        rapidjson::Document option;
        option.Parse(options[api]);
        adapter->init(config);
        // Repeated requests must not consume or mutate the shared format template.
        for (int request = 0; request < 2; ++request) {
            std::string body;
            ASSERT_TRUE(adapter->build_request_payload(
                                       inputs, FunctionAISummarize::batch_system_prompt(true), body,
                                       true, &option)
                                .ok());
            rapidjson::Document doc;
            doc.Parse(body.c_str());
            ASSERT_FALSE(doc.HasParseError());
            const rapidjson::Value* format = nullptr;
            const char* sent_prompt = nullptr;
            if (api == 0) {
                ASSERT_TRUE(doc.HasMember("response_format"));
                EXPECT_STREQ(doc["response_format"]["type"].GetString(), "json_schema");
                format = &doc["response_format"]["json_schema"];
                sent_prompt = doc["messages"][0]["content"].GetString();
                EXPECT_STREQ(doc["messages"][1]["content"].GetString(), inputs[0].c_str());
                EXPECT_STREQ(doc["reasoning_effort"].GetString(), "high");
            } else if (api == 1) {
                ASSERT_TRUE(doc.HasMember("text"));
                format = &doc["text"]["format"];
                sent_prompt = doc["input"][0]["content"].GetString();
                EXPECT_STREQ(doc["input"][1]["content"].GetString(), inputs[0].c_str());
                EXPECT_STREQ(doc["reasoning"]["effort"].GetString(), "high");
            } else if (api == 2) {
                ASSERT_TRUE(doc["generationConfig"].HasMember("responseFormat"));
                format = &doc["generationConfig"]["responseFormat"]["text"];
                sent_prompt = doc["systemInstruction"]["parts"][0]["text"].GetString();
                EXPECT_STREQ((*format)["mimeType"].GetString(), "APPLICATION_JSON");
                EXPECT_STREQ(doc["contents"][0]["parts"][0]["text"].GetString(), inputs[0].c_str());
                EXPECT_STREQ(doc["generationConfig"]["thinkingConfig"]["thinkingLevel"].GetString(),
                             "high");
            } else {
                ASSERT_TRUE(doc.HasMember("output_config"));
                format = &doc["output_config"]["format"];
                sent_prompt = doc["system"].GetString();
                EXPECT_STREQ(doc["messages"][0]["content"].GetString(), inputs[0].c_str());
                EXPECT_STREQ(doc["output_config"]["effort"].GetString(), "high");
            }
            EXPECT_STREQ(sent_prompt, FunctionAISummarize::batch_system_prompt(true));
            ASSERT_TRUE(format->HasMember("schema"));
            EXPECT_EQ((*format)["schema"], expected_schema);
            if (api < 2) {
                EXPECT_TRUE((*format)["strict"].GetBool());
            }
        }
        if (api == 3) {
            // Without effort, the serializer must create output_config for the format itself.
            std::string body;
            ASSERT_TRUE(adapter->build_request_payload(
                                       inputs, FunctionAISummarize::batch_system_prompt(true), body,
                                       true)
                                .ok());
            rapidjson::Document doc;
            doc.Parse(body.c_str());
            ASSERT_FALSE(doc.HasParseError());
            ASSERT_TRUE(doc.HasMember("output_config"));
            EXPECT_FALSE(doc["output_config"].HasMember("effort"));
            EXPECT_EQ(doc["output_config"]["format"]["schema"], expected_schema);
        }
        // AI_AGG uses the non-batch entry point and must not acquire an output schema.
        std::string body;
        ASSERT_TRUE(adapter->build_request_payload(inputs, "Summarize the input.", body).ok());
        EXPECT_EQ(body.find("json_schema"), std::string::npos);
        EXPECT_EQ(body.find("responseFormat"), std::string::npos);
    }
}

TEST(AI_ADAPTER_TEST, structured_batch_response_validation) {
    for (int api = 0; api < 4; ++api) {
        std::unique_ptr<AIAdapter> adapter;
        if (api < 2) {
            adapter = std::make_unique<OpenAIAdapter>();
        } else if (api == 2) {
            adapter = std::make_unique<GeminiAdapter>();
        } else {
            adapter = std::make_unique<AnthropicAdapter>();
        }
        TAIResource config;
        config.provider_type = api < 2 ? "OPENAI" : (api == 2 ? "GEMINI" : "ANTHROPIC");
        config.endpoint = api == 1 ? "https://example.com/v1/responses"
                                   : "https://example.com/v1/chat/completions";
        adapter->init(config);
        auto envelope = [api](const std::string& text) {
            rapidjson::StringBuffer buffer;
            rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
            writer.String(text.data(), text.size());
            std::string encoded(buffer.GetString(), buffer.GetSize());
            switch (api) {
            case 0:
                return std::string(R"({"choices":[{"message":{"content":)") + encoded + "}}]}";
            case 1:
                return std::string(
                               R"({"status":"completed","output":[{"type":"reasoning","summary":[]},{"type":"message","content":[{"type":"output_text","text":)") +
                       encoded + "}]}]}";
            case 2:
                return std::string(R"({"candidates":[{"content":{"parts":[{"text":)") + encoded +
                       "}]}}]}";
            default:
                return std::string(R"({"content":[{"type":"text","text":)") + encoded +
                       "}],\"stop_reason\":\"end_turn\"}";
            }
        };
        std::vector<std::string> results;
        const std::string text = R"({"results":["hello\nworld","bye\u0000!"]})";
        ASSERT_TRUE(adapter->parse_batch_response(envelope(text), results).ok());
        EXPECT_EQ(results, (std::vector<std::string> {"hello\nworld", std::string("bye\0!", 5)}));
        results.clear();
        ASSERT_TRUE(adapter->parse_response(envelope(text), results, false).ok());
        EXPECT_EQ(results, (std::vector<std::string> {text}));
        // Plain-text responses decode NUL at the outer envelope, before batch parsing.
        for (const auto& plain :
             {std::string("A\0B", 3), std::string("\0AB", 3), std::string("AB\0", 3)}) {
            results.clear();
            ASSERT_TRUE(adapter->parse_response(envelope(plain), results, false).ok());
            ASSERT_EQ(results.size(), 1);
            EXPECT_EQ(results[0], plain);
            EXPECT_EQ(results[0].size(), 3);
        }
        for (const auto* invalid :
             {R"(["hello","bye"])", R"({"result":["hello","bye"]})", R"({"results":"hello"})",
              R"({"results":["hello",1]})", R"({"results":["hello",null]})",
              R"({"results":["hello",{}]})", R"({"results":["hello",[]]})",
              R"({"results":["hello"],"extra":1})", "```json\n{\"results\":[\"hello\"]}\n```",
              "plain text", "{"}) {
            results.clear();
            EXPECT_FALSE(adapter->parse_batch_response(envelope(invalid), results).ok()) << invalid;
            EXPECT_TRUE(results.empty());
        }
    }
}

TEST(AI_ADAPTER_TEST, deepseek_batch_format_matches_endpoint_capability) {
    DeepSeekAdapter adapter;
    TAIResource config;
    config.provider_type = "DEEPSEEK";
    config.model_name = "deepseek-v4-flash";
    const std::vector<std::string> inputs = {
            R"([{"idx":0,"input":"hello"},{"idx":1,"input":"bye"}])"};
    // Reuse the adapter across endpoints to verify that Chat's JSON mode does not leak into
    // Responses, and that switching back never sends Chat an unsupported json_schema.
    for (const auto* endpoint :
         {"https://api.deepseek.com/chat/completions", "https://api.deepseek.com/responses",
          "https://api.deepseek.com/v1/chat/completions"}) {
        config.endpoint = endpoint;
        adapter.init(config);
        ASSERT_TRUE(adapter.supports_structured_batch());
        std::string body;
        ASSERT_TRUE(adapter.build_request_payload(inputs,
                                                  FunctionAISummarize::batch_system_prompt(true),
                                                  body, true)
                            .ok());
        rapidjson::Document doc;
        doc.Parse(body.c_str());
        ASSERT_FALSE(doc.HasParseError());
        if (config.endpoint.ends_with("responses")) {
            ASSERT_TRUE(doc.HasMember("text"));
            EXPECT_FALSE(doc.HasMember("response_format"));
            const auto& format = doc["text"]["format"];
            EXPECT_STREQ(format["type"].GetString(), "json_schema");
            EXPECT_TRUE(format["strict"].GetBool());
            EXPECT_STREQ(format["schema"]["properties"]["results"]["type"].GetString(), "array");
        } else {
            ASSERT_TRUE(doc.HasMember("response_format"));
            EXPECT_EQ(doc["response_format"].MemberCount(), 1);
            EXPECT_STREQ(doc["response_format"]["type"].GetString(), "json_object");
            EXPECT_EQ(body.find("json_schema"), std::string::npos);
            EXPECT_STREQ(doc["messages"][0]["content"].GetString(),
                         FunctionAISummarize::batch_system_prompt(true));
            EXPECT_STREQ(doc["messages"][1]["content"].GetString(), inputs[0].c_str());
        }
        ASSERT_TRUE(adapter.build_request_payload(inputs, "Summarize the input.", body).ok());
        rapidjson::Document aggregate_doc;
        aggregate_doc.Parse(body.c_str());
        ASSERT_FALSE(aggregate_doc.HasParseError());
        EXPECT_FALSE(aggregate_doc.HasMember("response_format"));
        EXPECT_FALSE(aggregate_doc.HasMember("text"));
    }
    std::vector<std::string> results;
    ASSERT_TRUE(
            adapter.parse_batch_response(
                           R"({"choices":[{"message":{"content":"{\"results\":[\"hello\",\"bye\"]}"}}]})",
                           results)
                    .ok());
    EXPECT_EQ(results, (std::vector<std::string> {"hello", "bye"}));
    results.clear();
    EXPECT_FALSE(adapter.parse_batch_response(
                                R"({"choices":[{"message":{"content":"{\"results\":[1,2]}"}}]})",
                                results)
                         .ok());
    EXPECT_TRUE(results.empty());
}

TEST(AI_ADAPTER_TEST, zhipu_batch_uses_json_mode) {
    ZhipuAdapter adapter;
    TAIResource config;
    config.provider_type = "ZHIPU";
    config.endpoint = "https://open.bigmodel.cn/api/paas/v4/chat/completions";
    config.model_name = "glm-4.5";
    adapter.init(config);
    const std::vector<std::string> inputs = {
            R"([{"idx":0,"input":"hello"},{"idx":1,"input":"bye"}])"};
    std::string body;
    ASSERT_TRUE(adapter.build_request_payload(
                               inputs, FunctionAISummarize::batch_system_prompt(true), body, true)
                        .ok());
    rapidjson::Document doc;
    doc.Parse(body.c_str());
    ASSERT_FALSE(doc.HasParseError());
    ASSERT_TRUE(doc.HasMember("response_format"));
    EXPECT_EQ(doc["response_format"].MemberCount(), 1);
    EXPECT_STREQ(doc["response_format"]["type"].GetString(), "json_object");
    EXPECT_EQ(body.find("json_schema"), std::string::npos);
    EXPECT_STREQ(doc["messages"][0]["content"].GetString(),
                 FunctionAISummarize::batch_system_prompt(true));
    EXPECT_STREQ(doc["messages"][1]["content"].GetString(), inputs[0].c_str());

    // Disabling structured output (and AI_AGG) must omit the output format entirely.
    ASSERT_TRUE(adapter.build_request_payload(inputs, "Summarize the input.", body).ok());
    doc.Parse(body.c_str());
    ASSERT_FALSE(doc.HasParseError());
    EXPECT_FALSE(doc.HasMember("response_format"));
}

TEST(AI_ADAPTER_TEST, baichuan_batch_uses_json_mode) {
    BaichuanAdapter adapter;
    TAIResource config;
    config.provider_type = "BAICHUAN";
    config.endpoint = "https://api.baichuan-ai.com/v1/chat/completions";
    config.model_name = "Baichuan4-Turbo";
    adapter.init(config);
    const std::vector<std::string> inputs = {
            R"([{"idx":0,"input":"hello"},{"idx":1,"input":"bye"}])"};
    std::string body;
    ASSERT_TRUE(adapter.build_request_payload(
                               inputs, FunctionAISummarize::batch_system_prompt(true), body, true)
                        .ok());
    rapidjson::Document doc;
    doc.Parse(body.c_str());
    ASSERT_FALSE(doc.HasParseError());
    ASSERT_TRUE(doc.HasMember("response_format"));
    EXPECT_EQ(doc["response_format"].MemberCount(), 1);
    EXPECT_STREQ(doc["response_format"]["type"].GetString(), "json_object");
    EXPECT_EQ(body.find("json_schema"), std::string::npos);
    EXPECT_STREQ(doc["messages"][0]["content"].GetString(),
                 FunctionAISummarize::batch_system_prompt(true));
    EXPECT_STREQ(doc["messages"][1]["content"].GetString(), inputs[0].c_str());

    // Disabling structured output (and AI_AGG) must omit the output format entirely.
    ASSERT_TRUE(adapter.build_request_payload(inputs, "Summarize the input.", body).ok());
    doc.Parse(body.c_str());
    ASSERT_FALSE(doc.HasParseError());
    EXPECT_FALSE(doc.HasMember("response_format"));
}

TEST(AI_ADAPTER_TEST, minimax_batch_omits_format_constraints) {
    MinimaxAdapter adapter;
    TAIResource config;
    config.provider_type = "MINIMAX";
    config.model_name = "MiniMax-M3.1-Flash";
    const std::vector<std::string> inputs = {
            R"([{"idx":0,"input":"hello"},{"idx":1,"input":"bye"}])"};
    const auto* prompt = FunctionAISummarize::batch_system_prompt(true);
    for (bool responses : {false, true}) {
        config.endpoint = responses ? "https://api.minimax.io/v1/responses"
                                    : "https://api.minimax.io/v1/chat/completions";
        adapter.init(config);
        ASSERT_TRUE(adapter.supports_structured_batch());
        for (bool structured_batch : {false, true}) {
            std::string body;
            ASSERT_TRUE(adapter.build_request_payload(inputs, prompt, body, structured_batch).ok());
            rapidjson::Document doc;
            doc.Parse(body.c_str());
            ASSERT_FALSE(doc.HasParseError());
            EXPECT_FALSE(doc.HasMember("response_format"));
            EXPECT_FALSE(doc.HasMember("text"));
            const auto* messages_key = responses ? "input" : "messages";
            ASSERT_TRUE(doc.HasMember(messages_key));
            const auto& messages = doc[messages_key];
            ASSERT_EQ(messages.Size(), 2);
            EXPECT_STREQ(messages[0]["content"].GetString(), prompt);
            EXPECT_STREQ(messages[1]["content"].GetString(), inputs[0].c_str());
        }
    }
}

TEST(AI_ADAPTER_TEST, deepseek_responses_with_reasoning_and_two_rows) {
    DeepSeekAdapter adapter;
    TAIResource config;
    config.provider_type = "DEEPSEEK";
    config.endpoint = "https://api.deepseek.com/responses";
    config.model_name = "deepseek-v4-flash";
    adapter.init(config);

    // Captured DeepSeek Responses output: reasoning text is not an additional result row.
    const std::string response = R"({
        "object": "response",
        "status": "completed",
        "error": null,
        "incomplete_details": null,
        "model": "deepseek-flash",
        "output": [
            {
                "type": "reasoning",
                "status": "completed",
                "content": [{
                    "type": "reasoning_text",
                    "text": "We need answer JSON only. Need translate Hello/Goodbye to Simplified Chinese. Items. Results [\"你好。\",\"再见。\"] Need no extra. Ensure exact schema."
                }],
                "summary": []
            },
            {
                "type": "message",
                "status": "completed",
                "content": [{
                    "type": "output_text",
                    "annotations": [],
                    "logprobs": [],
                    "text": "{\"results\":[\"你好。\",\"再见。\"]}"
                }],
                "phase": "final_answer",
                "role": "assistant"
            }
        ]
    })";
    std::vector<std::string> results;
    ASSERT_TRUE(adapter.parse_batch_response(response, results).ok());
    EXPECT_EQ(results, (std::vector<std::string> {"你好。", "再见。"}));
}

TEST(AI_ADAPTER_TEST, local_provider_keeps_legacy_batch_format) {
    LocalAdapter adapter;
    TAIResource config;
    config.provider_type = "LOCAL";
    config.endpoint = "https://example.com/chat/completions";
    adapter.init(config);
    ASSERT_FALSE(adapter.supports_structured_batch());
    std::string body;
    ASSERT_TRUE(adapter.build_request_payload(
                               {R"([{"idx":0,"input":"hello"},{"idx":1,"input":"bye"}])"},
                               FunctionAISummarize::batch_system_prompt(false), body, false)
                        .ok());
    rapidjson::Document doc;
    doc.Parse(body.c_str());
    ASSERT_FALSE(doc.HasParseError());
    EXPECT_FALSE(doc.HasMember("response_format"));
    std::vector<std::string> results;
    ASSERT_TRUE(adapter.parse_batch_response(
                               R"({"choices":[{"message":{"content":"[\"hello\",\"bye\"]"}}]})",
                               results)
                        .ok());
    EXPECT_EQ(results, (std::vector<std::string> {"hello", "bye"}));
}

TEST(AI_ADAPTER_TEST, local_plain_text_preserves_nul) {
    LocalAdapter adapter;
    for (const auto* response : {R"({"choices":[{"message":{"content":"A\u0000B"}}]})",
                                 R"({"choices":[{"text":"A\u0000B"}]})", R"({"text":"A\u0000B"})",
                                 R"({"content":"A\u0000B"})", R"({"response":"A\u0000B"})",
                                 R"({"message":{"content":"A\u0000B"}})"}) {
        std::vector<std::string> results;
        ASSERT_TRUE(adapter.parse_response(response, results, false).ok());
        ASSERT_EQ(results.size(), 1);
        EXPECT_EQ(results[0], std::string("A\0B", 3));
    }
}

} // namespace doris
