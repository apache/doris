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

#include <arpa/inet.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <string>
#include <thread>

#include "core/block/block.h"
#include "core/column/column_array.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/value/jsonb_value.h"
#include "exec/pipeline/pipeline_fragment_context.h"
#include "exprs/function/ai/ai_adapter.h"
#include "exprs/function/ai/ai_classify.h"
#include "exprs/function/ai/ai_extract.h"
#include "exprs/function/ai/ai_filter.h"
#include "exprs/function/ai/ai_fix_grammar.h"
#include "exprs/function/ai/ai_generate.h"
#include "exprs/function/ai/ai_mask.h"
#include "exprs/function/ai/ai_rerank.h"
#include "exprs/function/ai/ai_sentiment.h"
#include "exprs/function/ai/ai_similarity.h"
#include "exprs/function/ai/ai_summarize.h"
#include "exprs/function/ai/ai_translate.h"
#include "exprs/function/ai/embed.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_profile.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_query_context.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {

class FunctionAITransportTestHelper : public FunctionAISentiment {
public:
    using FunctionAISentiment::send_request_to_llm;
};

class FunctionAIFilterBatchTestHelper : public AIFunction<FunctionAIFilterBatchTestHelper> {
public:
    friend class AIFunction<FunctionAIFilterBatchTestHelper>;

    static constexpr auto name = "ai_filter";
    static constexpr auto system_prompt = FunctionAIFilter::system_prompt;
    static constexpr size_t base_arguments = FunctionAIFilter::base_arguments;

    using AIFunction<FunctionAIFilterBatchTestHelper>::execute_batch_request;

    DataTypePtr get_nested_return_type_impl(const DataTypes& /*arguments*/) const {
        return std::make_shared<DataTypeBool>();
    }

    MutableColumnPtr create_result_column() const { return ColumnUInt8::create(); }

    Status append_batch_results(const std::vector<std::string>& batch_results,
                                IColumn& col_result) const {
        auto& bool_col = assert_cast<ColumnUInt8&>(col_result);
        for (const auto& batch_result : batch_results) {
            std::string_view trimmed = doris::trim(batch_result);
            if (trimmed != "1" && trimmed != "0") {
                return Status::RuntimeError("Failed to parse boolean value: " +
                                            std::string(trimmed));
            }
            bool_col.insert_value(static_cast<UInt8>(trimmed == "1"));
        }
        return Status::OK();
    }
};

class OneShotHttpServer {
public:
    OneShotHttpServer(int status_code, std::string response_body)
            : _status_code(status_code), _response_body(std::move(response_body)) {
        _listen_fd = socket(AF_INET, SOCK_STREAM, 0);
        DCHECK_GE(_listen_fd, 0);

        int reuse_addr = 1;
        int ret = setsockopt(_listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse_addr, sizeof(reuse_addr));
        DCHECK_EQ(ret, 0);

        sockaddr_in addr {};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        ret = bind(_listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        DCHECK_EQ(ret, 0);
        ret = listen(_listen_fd, 1);
        DCHECK_EQ(ret, 0);

        socklen_t addr_len = sizeof(addr);
        ret = getsockname(_listen_fd, reinterpret_cast<sockaddr*>(&addr), &addr_len);
        DCHECK_EQ(ret, 0);
        _port = ntohs(addr.sin_port);

        _thread = std::thread([this] { _serve_once(); });
    }

    ~OneShotHttpServer() {
        if (_thread.joinable()) {
            shutdown(_listen_fd, SHUT_RDWR);
            _thread.join();
        }
        if (_listen_fd >= 0) {
            close(_listen_fd);
        }
    }

    std::string endpoint() const { return "http://127.0.0.1:" + std::to_string(_port); }

    std::string join_and_get_request() {
        if (_thread.joinable()) {
            _thread.join();
        }
        return _request;
    }

private:
    void _serve_once() {
        int client_fd = accept(_listen_fd, nullptr, nullptr);
        if (client_fd < 0) {
            return;
        }

        char buffer[4096];
        while (true) {
            ssize_t read_bytes = recv(client_fd, buffer, sizeof(buffer), 0);
            if (read_bytes <= 0) {
                break;
            }
            _request.append(buffer, read_bytes);
            if (_request.find("\r\n\r\n") != std::string::npos) {
                auto header_end = _request.find("\r\n\r\n");
                size_t body_length = 0;
                size_t length_pos = _request.find("Content-Length:");
                if (length_pos != std::string::npos) {
                    size_t value_begin = length_pos + sizeof("Content-Length:") - 1;
                    size_t value_end = _request.find("\r\n", value_begin);
                    std::string length_str = _request.substr(value_begin, value_end - value_begin);
                    body_length = std::stoul(length_str);
                }
                if (_request.size() >= header_end + 4 + body_length) {
                    break;
                }
            }
        }

        std::string status_text = _status_code == 200 ? "OK" : "Internal Server Error";
        std::string response = "HTTP/1.1 " + std::to_string(_status_code) + " " + status_text +
                               "\r\nContent-Type: application/json\r\nContent-Length: " +
                               std::to_string(_response_body.size()) +
                               "\r\nConnection: close\r\n\r\n" + _response_body;
        size_t sent_bytes = 0;
        while (sent_bytes < response.size()) {
            ssize_t sent =
                    send(client_fd, response.data() + sent_bytes, response.size() - sent_bytes, 0);
            DCHECK_GT(sent, 0);
            sent_bytes += sent;
        }
        shutdown(client_fd, SHUT_RDWR);
        close(client_fd);
    }

    int _listen_fd = -1;
    uint16_t _port = 0;
    int _status_code;
    std::string _response_body;
    std::string _request;
    std::thread _thread;
};

namespace {
MutableColumnPtr create_string_array_column(const std::vector<std::vector<std::string>>& rows,
                                            const std::vector<UInt8>& null_map = {}) {
    auto nested_column = ColumnString::create();
    auto null_map_column = ColumnUInt8::create();
    auto offsets_column = ColumnOffset64::create();

    IColumn::Offset offset = 0;
    size_t element = 0;
    for (const auto& row : rows) {
        for (const auto& value : row) {
            nested_column->insert_data(value.data(), value.size());
            null_map_column->insert_value(null_map.empty() ? 0 : null_map[element]);
            ++element;
        }
        offset += row.size();
        offsets_column->insert_value(offset);
    }

    return ColumnArray::create(
            ColumnNullable::create(std::move(nested_column), std::move(null_map_column)),
            std::move(offsets_column));
}

FunctionBasePtr get_ai_function(const std::string& name, const Block& arguments,
                                const DataTypePtr& return_type) {
    return SimpleFunctionFactory::instance().get_function(
            name, arguments.get_columns_with_type_and_name(), return_type);
}

Columns get_prompt_columns(const Block& block, const ColumnNumbers& arguments) {
    Columns prompt_columns;
    prompt_columns.reserve(arguments.size() - 1);
    for (size_t i = 1; i < arguments.size(); ++i) {
        const auto& argument = block.get_by_position(arguments[i]);
        prompt_columns.emplace_back(
                argument.unnest_nullable(argument.type->is_nullable()
                                                 ? argument.get_nullable_column_info()
                                                 : NullableColumnInfo {},
                                         false)
                        .column);
    }
    return prompt_columns;
}
} // namespace

template <typename Function>
void check_batch_system_prompt() {
    const char* structured = Function::batch_system_prompt(true);
    const char* legacy = Function::batch_system_prompt(false);
    EXPECT_EQ(structured, Function::batch_system_prompt(true));
    EXPECT_EQ(legacy, Function::batch_system_prompt(false));
    const std::string structured_text(structured);
    const std::string legacy_text(legacy);
    EXPECT_NE(structured_text.find(Function::system_prompt), std::string::npos);
    EXPECT_NE(legacy_text.find(Function::system_prompt), std::string::npos);
    EXPECT_NE(structured_text.find(R"({"results":["row1","row2"]})"), std::string::npos);
    EXPECT_EQ(structured_text.find("Return exactly one JSON array"), std::string::npos);
    EXPECT_NE(legacy_text.find(R"(["row1","row2"])"), std::string::npos);
    EXPECT_EQ(legacy_text.find("`results`"), std::string::npos);
    EXPECT_NE(structured_text.find("same length and order"), std::string::npos);
    EXPECT_NE(legacy_text.find("same length and order"), std::string::npos);
}

TEST(AIFunctionTest, cached_batch_system_prompts) {
    check_batch_system_prompt<FunctionAIClassify>();
    check_batch_system_prompt<FunctionAIExtract>();
    check_batch_system_prompt<FunctionAIFilter>();
    check_batch_system_prompt<FunctionAIFixGrammar>();
    check_batch_system_prompt<FunctionAIGenerate>();
    check_batch_system_prompt<FunctionAIMask>();
    check_batch_system_prompt<FunctionAISentiment>();
    check_batch_system_prompt<FunctionAISimilarity>();
    check_batch_system_prompt<FunctionAISummarize>();
    check_batch_system_prompt<FunctionAITranslate>();
}

TEST(AIFunctionTest, AISummarizeTest) {
    FunctionAISummarize function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"This is a test document that needs to be summarized."};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});

    ColumnNumbers arguments = {0, 1};
    std::string prompt;
    Status status = function.build_prompt(get_prompt_columns(block, arguments), 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt, "This is a test document that needs to be summarized.");
}

TEST(AIFunctionTest, AISentimentTest) {
    FunctionAISentiment function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"I really enjoyed the doris community!"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});

    ColumnNumbers arguments = {0, 1};
    std::string prompt;
    Status status = function.build_prompt(get_prompt_columns(block, arguments), 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt, "I really enjoyed the doris community!");
}

TEST(AIFunctionTest, AIMaskTest) {
    FunctionAIMask function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {
            "My email is rarity@example.com and my phone is 123-456-7890"};
    std::vector<std::vector<std::string>> labels = {{"email", "phone"}};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);
    auto array_column = create_string_array_column(labels);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({std::move(array_column),
                  std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()), "labels"});

    ColumnNumbers arguments = {0, 1, 2};
    std::string prompt;
    Status status = function.build_prompt(get_prompt_columns(block, arguments), 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt,
              "Labels: [\"email\", \"phone\"]\n"
              "Text: My email is rarity@example.com and my phone is 123-456-7890");
}

TEST(AIFunctionTest, AIGenerateTest) {
    FunctionAIGenerate function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"Write a poem about spring"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});

    ColumnNumbers arguments = {0, 1};
    std::string prompt;
    Status status = function.build_prompt(get_prompt_columns(block, arguments), 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt, "Write a poem about spring");
}

TEST(AIFunctionTest, AIFixGrammarTest) {
    FunctionAIFixGrammar function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"She don't like apples"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});

    ColumnNumbers arguments = {0, 1};
    std::string prompt;
    Status status = function.build_prompt(get_prompt_columns(block, arguments), 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt, "She don't like apples");
}

TEST(AIFunctionTest, AIExtractTest) {
    FunctionAIExtract function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"John Smith was born on January 15, 1980"};
    std::vector<std::vector<std::string>> labels = {{"name", "birthdate"}};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);
    auto array_column = create_string_array_column(labels);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({std::move(array_column),
                  std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()), "labels"});

    ColumnNumbers arguments = {0, 1, 2};
    std::string prompt;
    Status status = function.build_prompt(get_prompt_columns(block, arguments), 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt,
              "Labels: [\"name\", \"birthdate\"]\n"
              "Text: John Smith was born on January 15, 1980");
}

TEST(AIFunctionTest, AIClassifyTest) {
    FunctionAIClassify function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"This product exceeded my expectations"};
    std::vector<std::vector<std::string>> labels = {{"positive", "negative", "neutral"}};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);
    auto array_column = create_string_array_column(labels);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({std::move(array_column),
                  std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()), "labels"});

    ColumnNumbers arguments = {0, 1, 2};
    std::string prompt;
    Status status = function.build_prompt(get_prompt_columns(block, arguments), 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt,
              "Labels: [\"positive\", \"negative\", \"neutral\"]\n"
              "Text: This product exceeded my expectations");
}

TEST(AIFunctionTest, NullableLabelElementsAreSkipped) {
    std::vector<std::string> texts = {"good product"};
    auto labels = create_string_array_column({{"positive", "unused-null", "negative"}},
                                             std::vector<UInt8> {0, 1, 0});

    Block block;
    block.insert({ColumnHelper::create_column<DataTypeString>({"resource_name"}),
                  std::make_shared<DataTypeString>(), "resource"});
    block.insert({ColumnHelper::create_column<DataTypeString>(texts),
                  std::make_shared<DataTypeString>(), "text"});
    block.insert({std::move(labels),
                  std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()), "labels"});

    Columns prompt_columns = get_prompt_columns(block, {0, 1, 2});
    std::string prompt;
    const std::string expected =
            "Labels: [\"positive\", \"negative\"]\n"
            "Text: good product";

    FunctionAIClassify classify;
    ASSERT_TRUE(classify.build_prompt(prompt_columns, 0, prompt).ok());
    EXPECT_EQ(prompt, expected);

    FunctionAIExtract extract;
    ASSERT_TRUE(extract.build_prompt(prompt_columns, 0, prompt).ok());
    EXPECT_EQ(prompt, expected);

    FunctionAIMask mask;
    ASSERT_TRUE(mask.build_prompt(prompt_columns, 0, prompt).ok());
    EXPECT_EQ(prompt, expected);
}

TEST(AIFunctionTest, AITranslateTest) {
    FunctionAITranslate function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"Hello world"};
    std::vector<std::string> target_langs = {"Spanish"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);
    auto col_target_lang = ColumnHelper::create_column<DataTypeString>(target_langs);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({std::move(col_target_lang), std::make_shared<DataTypeString>(), "target_lang"});

    ColumnNumbers arguments = {0, 1, 2};
    std::string prompt;
    Status status = function.build_prompt(get_prompt_columns(block, arguments), 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt,
              "Translate the following text to Spanish.\n"
              "Text: Hello world");
}

TEST(AIFunctionTest, AISimilarityTest) {
    FunctionAISimilarity function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> text1 = {"I like this dish"};
    std::vector<std::string> text2 = {"This dish is very good"};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text1 = ColumnHelper::create_column<DataTypeString>(text1);
    auto col_text2 = ColumnHelper::create_column<DataTypeString>(text2);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text1), std::make_shared<DataTypeString>(), "text1"});
    block.insert({std::move(col_text2), std::make_shared<DataTypeString>(), "text2"});

    ColumnNumbers arguments = {0, 1, 2};
    std::string prompt;
    Status status = function.build_prompt(get_prompt_columns(block, arguments), 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt, "Text 1: I like this dish\nText 2: This dish is very good");
}

TEST(AIFunctionTest, AISimilarityExecuteTest) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});
    setenv("AI_TEST_RESULT", R"(["0.5"])", 1);

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> text1 = {"I like this dish"};
    std::vector<std::string> text2 = {"This dish is very good"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text1 = ColumnHelper::create_column<DataTypeString>(text1);
    auto col_text2 = ColumnHelper::create_column<DataTypeString>(text2);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text1), std::make_shared<DataTypeString>(), "text1"});
    block.insert({std::move(col_text2), std::make_shared<DataTypeString>(), "text2"});
    block.insert({nullptr, std::make_shared<DataTypeFloat32>(), "result"});

    ColumnNumbers arguments = {0, 1, 2};
    size_t result_idx = 3;

    auto similarity_func = FunctionAISimilarity::create();
    Status exec_status =
            similarity_func->execute_impl(ctx.get(), block, arguments, result_idx, text1.size());

    ASSERT_TRUE(exec_status.ok());
    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AISimilarityTrimWhitespace) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::pair<std::string, float>> test_cases = {
            {R"(["0.5"])", 0.5f},
            {R"(["1.0"])", 1.0f},
            {R"(["0.0"])", 0.0f},
            {" " + std::string(R"(["0.5"])"), 0.5f},
            {std::string(R"(["0.5"])") + " ", 0.5f},
            {" " + std::string(R"(["0.5"])") + " ", 0.5f},
            {"\n" + std::string(R"(["0.8"])"), 0.8f},
            {std::string(R"(["0.3"])") + "\n", 0.3f},
            {"\n" + std::string(R"(["0.7"])") + "\n", 0.7f},
            {"\t" + std::string(R"(["0.2"])") + "\t", 0.2f},
            {" \n\t" + std::string(R"(["0.9"])") + " \n\t", 0.9f},
            {"  " + std::string(R"(["0.1"])") + "  ", 0.1f},
            {"\r\n" + std::string(R"(["0.6"])") + "\r\n", 0.6f}};

    for (const auto& test_case : test_cases) {
        setenv("AI_TEST_RESULT", test_case.first.c_str(), 1);

        std::vector<std::string> resources = {"mock_resource"};
        std::vector<std::string> text1 = {"Test text 1"};
        std::vector<std::string> text2 = {"Test text 2"};
        auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
        auto col_text1 = ColumnHelper::create_column<DataTypeString>(text1);
        auto col_text2 = ColumnHelper::create_column<DataTypeString>(text2);

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(col_text1), std::make_shared<DataTypeString>(), "text1"});
        block.insert({std::move(col_text2), std::make_shared<DataTypeString>(), "text2"});
        block.insert({nullptr, std::make_shared<DataTypeFloat32>(), "result"});

        ColumnNumbers arguments = {0, 1, 2};
        size_t result_idx = 3;

        auto similarity_func = FunctionAISimilarity::create();
        Status exec_status = similarity_func->execute_impl(ctx.get(), block, arguments, result_idx,
                                                           text1.size());

        ASSERT_TRUE(exec_status.ok()) << "Failed for test case: '" << test_case.first << "'";

        const auto& res_col =
                assert_cast<const ColumnFloat32&>(*block.get_by_position(result_idx).column);
        float val = res_col.get_data()[0];
        ASSERT_FLOAT_EQ(val, test_case.second)
                << "Failed for test case: '" << test_case.first
                << "', expected: " << test_case.second << ", got: " << val;
    }

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AISimilarityInvalidValue) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    runtime_state->_query_options.__set_enable_profile(true);
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> invalid_cases = {"abc", "1.2x", "", " ", "\n\t", "1,2"};

    for (const auto& invalid_value : invalid_cases) {
        setenv("AI_TEST_RESULT", invalid_value.c_str(), 1);

        std::vector<std::string> resources = {"mock_resource"};
        std::vector<std::string> text1 = {"Test text 1"};
        std::vector<std::string> text2 = {"Test text 2"};
        auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
        auto col_text1 = ColumnHelper::create_column<DataTypeString>(text1);
        auto col_text2 = ColumnHelper::create_column<DataTypeString>(text2);

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(col_text1), std::make_shared<DataTypeString>(), "text1"});
        block.insert({std::move(col_text2), std::make_shared<DataTypeString>(), "text2"});
        block.insert({nullptr, std::make_shared<DataTypeFloat32>(), "result"});

        ColumnNumbers arguments = {0, 1, 2};
        size_t result_idx = 3;

        auto similarity_func = FunctionAISimilarity::create();
        Status exec_status = similarity_func->execute_impl(ctx.get(), block, arguments, result_idx,
                                                           text1.size());

        ASSERT_FALSE(exec_status.ok())
                << "Should have failed for invalid value: '" << invalid_value << "'";
        ASSERT_NE(exec_status.to_string().find("Failed to parse float value"), std::string::npos);
    }
    unsetenv("AI_TEST_RESULT");
    auto statistics =
            runtime_state->get_query_ctx()->find_ai_statistics(runtime_state->fragment_id());
    ASSERT_NE(statistics, nullptr);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionParseErrorCount")->value(),
              invalid_cases.size());
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionErrorCount")->value(),
              invalid_cases.size());
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionRequestCount")->value(), 0);
}

TEST(AIFunctionTest, AISimilarityBatchExecuteTest) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    setenv("AI_TEST_RESULT", R"(["0.5","1.0","0.0"])", 1);

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> text1 = {"a", "b", "c"};
    std::vector<std::string> text2 = {"d", "e", "f"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text1 = ColumnHelper::create_column<DataTypeString>(text1);
    auto col_text2 = ColumnHelper::create_column<DataTypeString>(text2);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text1), std::make_shared<DataTypeString>(), "text1"});
    block.insert({std::move(col_text2), std::make_shared<DataTypeString>(), "text2"});
    block.insert({nullptr, std::make_shared<DataTypeFloat32>(), "result"});

    ColumnNumbers arguments = {0, 1, 2};
    size_t result_idx = 3;

    auto similarity_func = FunctionAISimilarity::create();
    Status exec_status =
            similarity_func->execute_impl(ctx.get(), block, arguments, result_idx, text1.size());

    ASSERT_TRUE(exec_status.ok());

    const auto& res_col =
            assert_cast<const ColumnFloat32&>(*block.get_by_position(result_idx).column);
    ASSERT_EQ(res_col.size(), 3);
    EXPECT_FLOAT_EQ(res_col.get_data()[0], 0.5f);
    EXPECT_FLOAT_EQ(res_col.get_data()[1], 1.0f);
    EXPECT_FLOAT_EQ(res_col.get_data()[2], 0.0f);

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterTest) {
    FunctionAIFilter function;

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"This is a valid sentence."};

    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});

    ColumnNumbers arguments = {0, 1};
    std::string prompt;
    Status status = function.build_prompt(get_prompt_columns(block, arguments), 0, prompt);

    ASSERT_TRUE(status.ok());
    ASSERT_EQ(prompt, "This is a valid sentence.");
}

TEST(AIFunctionTest, AIFilterExecuteTest) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});
    setenv("AI_TEST_RESULT", R"(["0"])", 1);

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> texts = {"This is a valid sentence."};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto filter_func = FunctionAIFilter::create();
    Status exec_status =
            filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok());

    const auto& res_col =
            assert_cast<const ColumnUInt8&>(*block.get_by_position(result_idx).column);
    UInt8 val = res_col.get_data()[0];
    ASSERT_TRUE(val == 0);
    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterExecuteMultipleRows) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    setenv("AI_TEST_RESULT", R"(["1","1"])", 1);

    std::vector<std::string> resources = {"mock_resource", "mock_resource"};
    std::vector<std::string> texts = {"This is valid.", "This is also valid."};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto filter_func = FunctionAIFilter::create();
    Status exec_status =
            filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    unsetenv("AI_TEST_RESULT");

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    const auto& res_col =
            assert_cast<const ColumnUInt8&>(*block.get_by_position(result_idx).column);
    ASSERT_EQ(res_col.size(), 2);
    ASSERT_EQ(res_col.get_data()[0], 1);
    ASSERT_EQ(res_col.get_data()[1], 1);
}

TEST(AIFunctionTest, AIFilterTrimWhitespace) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::pair<std::string, UInt8>> test_cases = {
            {R"(["0"])", 0},
            {R"(["1"])", 1},
            {" " + std::string(R"(["0"])"), 0},
            {std::string(R"(["0"])") + " ", 0},
            {" " + std::string(R"(["0"])") + " ", 0},
            {"\n" + std::string(R"(["0"])"), 0},
            {std::string(R"(["0"])") + "\n", 0},
            {"\n" + std::string(R"(["0"])") + "\n", 0},
            {"\t" + std::string(R"(["1"])") + "\t", 1},
            {" \n\t" + std::string(R"(["1"])") + " \n\t", 1},
            {"  " + std::string(R"(["1"])") + "  ", 1},
            {"\r\n" + std::string(R"(["0"])") + "\r\n", 0}};

    for (const auto& test_case : test_cases) {
        setenv("AI_TEST_RESULT", test_case.first.c_str(), 1);

        std::vector<std::string> resources = {"mock_resource"};
        std::vector<std::string> texts = {"Test input"};
        auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
        auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
        block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

        ColumnNumbers arguments = {0, 1};
        size_t result_idx = 2;

        auto filter_func = FunctionAIFilter::create();
        Status exec_status =
                filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

        ASSERT_TRUE(exec_status.ok()) << "Failed for test case: '" << test_case.first << "'";

        const auto& res_col =
                assert_cast<const ColumnUInt8&>(*block.get_by_position(result_idx).column);
        UInt8 val = res_col.get_data()[0];
        ASSERT_EQ(val, test_case.second)
                << "Failed for test case: '" << test_case.first
                << "', expected: " << (int)test_case.second << ", got: " << (int)val;
    }

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterInvalidValue) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> invalid_cases = {
            R"(["2"])",    R"(["maybe"])", R"(["ok"])",    R"([""])",       R"(["01"])",
            R"(["0.5"])",  R"(["sure"])",  R"(["truee"])", R"(["falsee"])", R"(["yess"])",
            R"(["noo"])",  R"(["true"])",  R"(["false"])", R"(["yes"])",    R"(["no"])",
            R"(["TRUE"])", R"(["FALSE"])", R"(["YES"])",   "[\"NO\"]"};

    for (const auto& invalid_value : invalid_cases) {
        setenv("AI_TEST_RESULT", invalid_value.c_str(), 1);

        std::vector<std::string> resources = {"mock_resource"};
        std::vector<std::string> texts = {"Test input"};
        auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
        auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
        block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

        ColumnNumbers arguments = {0, 1};
        size_t result_idx = 2;

        auto filter_func = FunctionAIFilter::create();
        Status exec_status =
                filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

        ASSERT_FALSE(exec_status.ok())
                << "Should have failed for invalid value: '" << invalid_value << "'";
        ASSERT_TRUE(exec_status.to_string().find("Failed to parse boolean value") !=
                    std::string::npos)
                << "Error message should mention boolean parsing for value: '" << invalid_value
                << "'";
    }

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterBatchExecuteTest) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    setenv("AI_TEST_RESULT", R"(["1","0","1"])", 1);

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> texts = {"valid text", "invalid text", "valid again"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto filter_func = FunctionAIFilter::create();
    Status exec_status =
            filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok());

    const auto& res_col =
            assert_cast<const ColumnUInt8&>(*block.get_by_position(result_idx).column);
    ASSERT_EQ(res_col.size(), 3);
    EXPECT_EQ(res_col.get_data()[0], 1);
    EXPECT_EQ(res_col.get_data()[1], 0);
    EXPECT_EQ(res_col.get_data()[2], 1);

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterBatchLengthMismatch) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    setenv("AI_TEST_RESULT", R"(["1","0"])", 1);

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> texts = {"row1", "row2", "row3"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto filter_func = FunctionAIFilter::create();
    Status exec_status =
            filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_FALSE(exec_status.ok());
    ASSERT_TRUE(exec_status.to_string().find("expected 3 items but got 2") != std::string::npos);

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterBatchInvalidJson) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> invalid_cases = {"1,0", "{}", "", "   "};

    for (const auto& invalid_value : invalid_cases) {
        setenv("AI_TEST_RESULT", invalid_value.c_str(), 1);

        std::vector<std::string> resources = {"mock_resource"};
        std::vector<std::string> texts = {"row1", "row2"};
        auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
        auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
        block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

        ColumnNumbers arguments = {0, 1};
        size_t result_idx = 2;

        auto filter_func = FunctionAIFilter::create();
        Status exec_status =
                filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

        ASSERT_FALSE(exec_status.ok())
                << "Should have failed for invalid batch json: '" << invalid_value << "'";
        ASSERT_TRUE(
                exec_status.to_string().find("Invalid batch result format") != std::string::npos ||
                exec_status.to_string().find("expected 2 items but got 1") != std::string::npos);
    }

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterBatchInvalidElement) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> invalid_cases = {R"(["1","2"])", R"(["1",0])", R"(["yes","no"])"};

    for (const auto& invalid_value : invalid_cases) {
        setenv("AI_TEST_RESULT", invalid_value.c_str(), 1);

        std::vector<std::string> resources = {"mock_resource"};
        std::vector<std::string> texts = {"row1", "row2"};
        auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
        auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

        Block block;
        block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
        block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
        block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

        ColumnNumbers arguments = {0, 1};
        size_t result_idx = 2;

        auto filter_func = FunctionAIFilter::create();
        Status exec_status =
                filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

        ASSERT_FALSE(exec_status.ok())
                << "Should have failed for invalid batch element: '" << invalid_value << "'";
        ASSERT_TRUE(exec_status.to_string().find("Failed to parse boolean value") !=
                            std::string::npos ||
                    exec_status.to_string().find("Invalid batch result format") !=
                            std::string::npos);
    }

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterBatchSplitByWindow) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_ai_context_window_size(128 * 1024);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    query_ctx->set_mock_ai_resource();
    TQueryGlobals query_globals;
    auto runtime_state = std::make_unique<MockRuntimeState>(
            TUniqueId(), 0, query_options, query_globals, nullptr, query_ctx.get());
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    setenv("AI_TEST_RESULT", R"(["1"])", 1);

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> texts = {std::string(70 * 1024, 'a'), std::string(70 * 1024, 'b'),
                                      std::string(70 * 1024, 'c')};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto filter_func = FunctionAIFilter::create();
    Status exec_status =
            filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok());

    const auto& res_col =
            assert_cast<const ColumnUInt8&>(*block.get_by_position(result_idx).column);
    ASSERT_EQ(res_col.size(), 3);
    EXPECT_EQ(res_col.get_data()[0], 1);
    EXPECT_EQ(res_col.get_data()[1], 1);
    EXPECT_EQ(res_col.get_data()[2], 1);

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterSingleRowExceedsBatchWindow) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_ai_context_window_size(128 * 1024);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    query_ctx->set_mock_ai_resource();
    TQueryGlobals query_globals;
    auto runtime_state = std::make_unique<MockRuntimeState>(
            TUniqueId(), 0, query_options, query_globals, nullptr, query_ctx.get());
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> texts = {std::string(130 * 1024, 'x')};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto filter_func = FunctionAIFilter::create();
    // Even if a single row exceeds the batch window, it should be sent as a standalone request.
    setenv("AI_TEST_RESULT", "[\"1\"]", 1);
    Status exec_status =
            filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok());

    const auto& res_col =
            assert_cast<const ColumnUInt8&>(*block.get_by_position(result_idx).column);
    ASSERT_EQ(res_col.size(), 1);
    EXPECT_EQ(res_col.get_data()[0], 1);

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterOversizedRowFlushesHistoryBatchFirst) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_ai_context_window_size(128 * 1024);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    query_ctx->set_mock_ai_resource();
    TQueryGlobals query_globals;
    auto runtime_state = std::make_unique<MockRuntimeState>(
            TUniqueId(), 0, query_options, query_globals, nullptr, query_ctx.get());
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource", "mock_resource"};
    std::vector<std::string> texts = {"small row", std::string(130 * 1024, 'x')};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto filter_func = FunctionAIFilter::create();
    setenv("AI_TEST_RESULT", R"(["1"])", 1);
    Status exec_status =
            filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();

    const auto& res_col =
            assert_cast<const ColumnUInt8&>(*block.get_by_position(result_idx).column);
    ASSERT_EQ(res_col.size(), 2);
    EXPECT_EQ(res_col.get_data()[0], 1);
    EXPECT_EQ(res_col.get_data()[1], 1);

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, AIFilterUsesAiContextWindowSizeSessionVariable) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_ai_context_window_size(16);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    query_ctx->set_mock_ai_resource();
    TQueryGlobals query_globals;
    auto runtime_state = std::make_unique<MockRuntimeState>(
            TUniqueId(), 0, query_options, query_globals, nullptr, query_ctx.get());
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    setenv("AI_TEST_RESULT", R"(["1"])", 1);

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> texts = {"12345678901234567890", "abcdefghijabcdefghij"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeBool>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto filter_func = FunctionAIFilter::create();
    Status exec_status =
            filter_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();

    const auto& res_col =
            assert_cast<const ColumnUInt8&>(*block.get_by_position(result_idx).column);
    ASSERT_EQ(res_col.size(), 2);
    EXPECT_EQ(res_col.get_data()[0], 1);
    EXPECT_EQ(res_col.get_data()[1], 1);

    unsetenv("AI_TEST_RESULT");
}

TEST(AIFunctionTest, ResourceNotFound) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"not_exist_resource"};
    std::vector<std::string> texts = {"test"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeString>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    ASSERT_DEATH(
            {
                auto sentiment_func = FunctionAISentiment::create();
                Status exec_status = sentiment_func->execute_impl(ctx.get(), block, arguments,
                                                                  result_idx, texts.size());
                static_cast<void>(exec_status);
            },
            "it != ai_resources->end");
}

TEST(AIFunctionTest, MockResourceSendRequest) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> texts = {"test input"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeString>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto sentiment_func = FunctionAISentiment::create();
    Status exec_status =
            sentiment_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok()) << exec_status.to_string();
    const auto& res_col =
            assert_cast<const ColumnString&>(*block.get_by_position(result_idx).column);
    StringRef ref = res_col.get_data_at(0);
    std::string val(ref.data, ref.size);
    ASSERT_EQ(val, "this is a mock response. test input");
}

TEST(AIFunctionTest, AIStringFunctionBatchExecuteTest) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});

    setenv("AI_TEST_RESULT", R"(["positive","negative","neutral"])", 1);

    std::vector<std::string> resources = {"mock_resource"};
    std::vector<std::string> texts = {"great", "bad", "okay"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeString>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    auto sentiment_func = FunctionAISentiment::create();
    Status exec_status =
            sentiment_func->execute_impl(ctx.get(), block, arguments, result_idx, texts.size());

    ASSERT_TRUE(exec_status.ok());

    const auto& res_col =
            assert_cast<const ColumnString&>(*block.get_by_position(result_idx).column);
    ASSERT_EQ(res_col.size(), 3);
    EXPECT_EQ(res_col.get_data_at(0).to_string(), "positive");
    EXPECT_EQ(res_col.get_data_at(1).to_string(), "negative");
    EXPECT_EQ(res_col.get_data_at(2).to_string(), "neutral");

    unsetenv("AI_TEST_RESULT");
}

static ColumnWithTypeAndName constant_resource(size_t rows) {
    auto name = ColumnHelper::create_column<DataTypeString>({"mock_resource"});
    return {ColumnConst::create(std::move(name), rows), std::make_shared<DataTypeString>(),
            "resource"};
}

TEST(AIFunctionTest, NullableStringResultThroughPreparedFunction) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});
    setenv("AI_TEST_RESULT", R"(["answer-a","answer-c"])", 1);

    std::vector<std::string> texts = {"unused-null", "text-a", "unused-null", "text-c",
                                      "unused-null"};
    std::vector<UInt8> null_map = {1, 0, 1, 0, 1};
    Block block;
    block.insert(constant_resource(texts.size()));
    block.insert({ColumnHelper::create_nullable_column<DataTypeString>(texts, null_map),
                  make_nullable(std::make_shared<DataTypeString>()), "text"});

    auto return_type = make_nullable(std::make_shared<DataTypeString>());
    auto function = get_ai_function("ai_generate", block, return_type);
    ASSERT_NE(function, nullptr);
    EXPECT_TRUE(function->get_return_type()->equals(*return_type));

    block.insert({nullptr, return_type, "result"});
    Status status = function->execute(ctx.get(), block, {0, 1}, 2, texts.size());
    unsetenv("AI_TEST_RESULT");

    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    const auto& nested = assert_cast<const ColumnString&>(result.get_nested_column());
    ASSERT_EQ(result.size(), texts.size());
    for (size_t row = 0; row < null_map.size(); ++row) {
        EXPECT_EQ(result.is_null_at(row), null_map[row] != 0);
    }
    EXPECT_EQ(nested.get_data_at(1).to_string(), "answer-a");
    EXPECT_EQ(nested.get_data_at(3).to_string(), "answer-c");
}

TEST(AIFunctionTest, NullableInputWithoutNullsThroughPreparedFunction) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});
    setenv("AI_TEST_RESULT", R"(["answer-a","answer-b","answer-c"])", 1);

    std::vector<std::string> texts = {"text-a", "text-b", "text-c"};
    Block block;
    block.insert(constant_resource(texts.size()));
    block.insert({ColumnHelper::create_nullable_column<DataTypeString>(
                          texts, std::vector<UInt8>(texts.size(), 0)),
                  make_nullable(std::make_shared<DataTypeString>()), "text"});

    auto return_type = make_nullable(std::make_shared<DataTypeString>());
    auto function = get_ai_function("ai_generate", block, return_type);
    ASSERT_NE(function, nullptr);

    block.insert({nullptr, return_type, "result"});
    Status status = function->execute(ctx.get(), block, {0, 1}, 2, texts.size());
    unsetenv("AI_TEST_RESULT");

    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    const auto& nested = assert_cast<const ColumnString&>(result.get_nested_column());
    ASSERT_EQ(result.size(), texts.size());
    for (size_t row = 0; row < texts.size(); ++row) {
        EXPECT_FALSE(result.is_null_at(row));
    }
    EXPECT_EQ(nested.get_data_at(0).to_string(), "answer-a");
    EXPECT_EQ(nested.get_data_at(1).to_string(), "answer-b");
    EXPECT_EQ(nested.get_data_at(2).to_string(), "answer-c");
}

TEST(AIFunctionTest, NullableBoolResultThroughPreparedFunction) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});
    setenv("AI_TEST_RESULT", R"(["1","0"])", 1);

    std::vector<std::string> texts = {"unused-null", "valid", "unused-null", "invalid"};
    std::vector<UInt8> null_map = {1, 0, 1, 0};
    Block block;
    block.insert(constant_resource(texts.size()));
    block.insert({ColumnHelper::create_nullable_column<DataTypeString>(texts, null_map),
                  make_nullable(std::make_shared<DataTypeString>()), "text"});

    auto return_type = make_nullable(std::make_shared<DataTypeBool>());
    auto function = get_ai_function("ai_filter", block, return_type);
    ASSERT_NE(function, nullptr);
    EXPECT_TRUE(function->get_return_type()->equals(*return_type));

    block.insert({nullptr, return_type, "result"});
    Status status = function->execute(ctx.get(), block, {0, 1}, 2, texts.size());
    unsetenv("AI_TEST_RESULT");

    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(2).column);
    const auto& nested = assert_cast<const ColumnUInt8&>(result.get_nested_column());
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_EQ(nested.get_element(1), 1);
    EXPECT_TRUE(result.is_null_at(2));
    EXPECT_EQ(nested.get_element(3), 0);
}

TEST(AIFunctionTest, NullableFloatResultMergesArgumentNullMaps) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    runtime_state->_query_options.__set_enable_profile(true);
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});
    setenv("AI_TEST_RESULT", R"(["0.5","1.5"])", 1);

    std::vector<std::string> text1 = {"left-a", "unused-null", "left-c", "left-d"};
    std::vector<std::string> text2 = {"right-a", "right-b", "unused-null", "right-d"};
    std::vector<UInt8> null_map1 = {0, 1, 0, 0};
    std::vector<UInt8> null_map2 = {0, 0, 1, 0};
    Block block;
    block.insert(constant_resource(text1.size()));
    block.insert({ColumnHelper::create_nullable_column<DataTypeString>(text1, null_map1),
                  make_nullable(std::make_shared<DataTypeString>()), "text1"});
    block.insert({ColumnHelper::create_nullable_column<DataTypeString>(text2, null_map2),
                  make_nullable(std::make_shared<DataTypeString>()), "text2"});

    auto return_type = make_nullable(std::make_shared<DataTypeFloat32>());
    auto function = get_ai_function("ai_similarity", block, return_type);
    ASSERT_NE(function, nullptr);
    EXPECT_TRUE(function->get_return_type()->equals(*return_type));

    block.insert({nullptr, return_type, "result"});
    Status status = function->execute(ctx.get(), block, {0, 1, 2}, 3, text1.size());
    unsetenv("AI_TEST_RESULT");

    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(3).column);
    const auto& nested = assert_cast<const ColumnFloat32&>(result.get_nested_column());
    EXPECT_FALSE(result.is_null_at(0));
    EXPECT_FLOAT_EQ(nested.get_element(0), 0.5f);
    EXPECT_TRUE(result.is_null_at(1));
    EXPECT_TRUE(result.is_null_at(2));
    EXPECT_FALSE(result.is_null_at(3));
    EXPECT_FLOAT_EQ(nested.get_element(3), 1.5f);
    auto statistics =
            runtime_state->get_query_ctx()->find_ai_statistics(runtime_state->fragment_id());
    ASSERT_NE(statistics, nullptr);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), 4);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionSkippedNullRows")->value(), 2);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionRequestCount")->value(), 0);
}

TEST(AIFunctionTest, NullableArrayArgumentThroughPreparedFunction) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});
    setenv("AI_TEST_RESULT", R"(["positive"])", 1);

    std::vector<std::string> texts = {"unused-null", "good product", "unused-null"};
    std::vector<UInt8> labels_null_map = {1, 0, 1};
    auto labels = create_string_array_column({{}, {"positive", "negative"}, {}});
    Block block;
    block.insert(constant_resource(texts.size()));
    block.insert({ColumnHelper::create_column<DataTypeString>(texts),
                  std::make_shared<DataTypeString>(), "text"});
    block.insert(
            {ColumnNullable::create(std::move(labels),
                                    ColumnHelper::create_column<DataTypeUInt8>(labels_null_map)),
             make_nullable(std::make_shared<DataTypeArray>(
                     make_nullable(std::make_shared<DataTypeString>()))),
             "labels"});

    auto return_type = make_nullable(std::make_shared<DataTypeString>());
    auto function = get_ai_function("ai_classify", block, return_type);
    ASSERT_NE(function, nullptr);

    block.insert({nullptr, return_type, "result"});
    Status status = function->execute(ctx.get(), block, {0, 1, 2}, 3, texts.size());
    unsetenv("AI_TEST_RESULT");

    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result = assert_cast<const ColumnNullable&>(*block.get_by_position(3).column);
    const auto& nested = assert_cast<const ColumnString&>(result.get_nested_column());
    EXPECT_TRUE(result.is_null_at(0));
    EXPECT_EQ(nested.get_data_at(1).to_string(), "positive");
    EXPECT_TRUE(result.is_null_at(2));
}

TEST(AIFunctionTest, NullableLabelElementsThroughPreparedFunction) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});
    setenv("AI_TEST_RESULT", R"(["positive"])", 1);

    auto labels = create_string_array_column({{"positive", "unused-null", "negative"}},
                                             std::vector<UInt8> {0, 1, 0});
    Block block;
    block.insert(constant_resource(1));
    block.insert({ColumnHelper::create_column<DataTypeString>({"good product"}),
                  std::make_shared<DataTypeString>(), "text"});
    block.insert({std::move(labels),
                  std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>()), "labels"});

    auto return_type = std::make_shared<DataTypeString>();
    auto function = get_ai_function("ai_classify", block, return_type);
    ASSERT_NE(function, nullptr);

    block.insert({nullptr, return_type, "result"});
    Status status = function->execute(ctx.get(), block, {0, 1, 2}, 3, 1);
    unsetenv("AI_TEST_RESULT");

    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto& result = assert_cast<const ColumnString&>(*block.get_by_position(3).column);
    ASSERT_EQ(result.size(), 1);
    EXPECT_EQ(result.get_data_at(0).to_string(), "positive");
}

TEST(AIFunctionTest, AllNullConstArgumentReturnsConstNull) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    runtime_state->_query_options.__set_enable_profile(true);
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});
    constexpr size_t row_count = 5;

    auto resource = ColumnConst::create(
            ColumnHelper::create_column<DataTypeString>({"mock_resource"}), row_count);
    auto nullable_text =
            ColumnHelper::create_nullable_column<DataTypeString>({""}, std::vector<UInt8> {1});
    auto text = ColumnConst::create(std::move(nullable_text), row_count);
    Block block;
    block.insert({std::move(resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(text), make_nullable(std::make_shared<DataTypeString>()), "text"});

    auto return_type = make_nullable(std::make_shared<DataTypeString>());
    auto function = get_ai_function("ai_generate", block, return_type);
    ASSERT_NE(function, nullptr);

    block.insert({nullptr, return_type, "result"});
    Status status = function->execute(ctx.get(), block, {0, 1}, 2, row_count);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(is_column_const(*block.get_by_position(2).column));
    ColumnPtr full_result = block.get_by_position(2).column->convert_to_full_column_if_const();
    const auto& nullable_result = assert_cast<const ColumnNullable&>(*full_result);
    ASSERT_EQ(nullable_result.size(), row_count);
    for (size_t row = 0; row < row_count; ++row) {
        EXPECT_TRUE(nullable_result.is_null_at(row));
    }
    auto statistics =
            runtime_state->get_query_ctx()->find_ai_statistics(runtime_state->fragment_id());
    ASSERT_NE(statistics, nullptr);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), row_count);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionSkippedNullRows")->value(), row_count);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionRequestCount")->value(), 0);
}

TEST(AIFunctionTest, NullResourceReturnsConstNullBeforeLookup) {
    auto runtime_state = std::make_unique<MockRuntimeState>();
    runtime_state->_query_options.__set_enable_profile(true);
    auto ctx = FunctionContext::create_context(runtime_state.get(), {}, {});
    constexpr size_t row_count = 3;

    auto nullable_resource =
            ColumnHelper::create_nullable_column<DataTypeString>({""}, std::vector<UInt8> {1});
    auto resource = ColumnConst::create(std::move(nullable_resource), row_count);
    auto text = ColumnHelper::create_column<DataTypeString>(
            std::vector<std::string>(row_count, "prompt"));
    Block block;
    block.insert(
            {std::move(resource), make_nullable(std::make_shared<DataTypeString>()), "resource"});
    block.insert({std::move(text), std::make_shared<DataTypeString>(), "text"});

    auto return_type = make_nullable(std::make_shared<DataTypeString>());
    auto function = get_ai_function("ai_generate", block, return_type);
    ASSERT_NE(function, nullptr);

    block.insert({nullptr, return_type, "result"});
    Status status = function->execute(ctx.get(), block, {0, 1}, 2, row_count);

    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(is_column_const(*block.get_by_position(2).column));
    EXPECT_TRUE(block.get_by_position(2).column->only_null());
    auto statistics =
            runtime_state->get_query_ctx()->find_ai_statistics(runtime_state->fragment_id());
    ASSERT_NE(statistics, nullptr);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), 3);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionSkippedNullRows")->value(), 3);
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionRequestCount")->value(), 0);
}

TEST(AIFunctionTest, MissingAIResourcesMetadataTest) {
    auto query_ctx = MockQueryContext::create();
    TQueryOptions query_options;
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    std::vector<std::string> resources = {"resource_name"};
    std::vector<std::string> texts = {"test"};
    auto col_resource = ColumnHelper::create_column<DataTypeString>(resources);
    auto col_text = ColumnHelper::create_column<DataTypeString>(texts);

    Block block;
    block.insert({std::move(col_resource), std::make_shared<DataTypeString>(), "resource"});
    block.insert({std::move(col_text), std::make_shared<DataTypeString>(), "text"});
    block.insert({nullptr, std::make_shared<DataTypeString>(), "result"});

    ColumnNumbers arguments = {0, 1};
    size_t result_idx = 2;

    ASSERT_DEATH(
            {
                auto sentiment_func = FunctionAISentiment::create();
                Status exec_status = sentiment_func->execute_impl(ctx.get(), block, arguments,
                                                                  result_idx, texts.size());
                static_cast<void>(exec_status);
            },
            "ai_resources");
}

TEST(AIFunctionTest, ReturnTypeTest) {
    FunctionAIClassify func_classify;
    DataTypes args;
    DataTypePtr ret_type = func_classify.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "String");

    FunctionAIExtract func_extract;
    ret_type = func_extract.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "String");

    FunctionAIFilter func_filter;
    ret_type = func_filter.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "BOOL");

    FunctionAIFixGrammar func_fix_grammar;
    ret_type = func_fix_grammar.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "String");

    FunctionAIGenerate func_generate;
    ret_type = func_generate.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "String");

    FunctionAIMask func_mask;
    ret_type = func_mask.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "String");

    FunctionAISentiment func_sentiment;
    ret_type = func_sentiment.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "String");

    FunctionAISimilarity func_similarity;
    ret_type = func_similarity.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "FLOAT");

    FunctionAISummarize func_summarize;
    ret_type = func_summarize.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "String");

    FunctionAITranslate func_translate;
    ret_type = func_translate.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "String");

    FunctionEmbed func_embed;
    ret_type = func_embed.get_return_type_impl(args);
    ASSERT_TRUE(ret_type != nullptr);
    ASSERT_EQ(ret_type->get_family_name(), "Array");
}

class FunctionAISentimentTestHelper : public FunctionAISentiment {
public:
    using FunctionAISentiment::normalize_endpoint;
};

class FunctionEmbedTestHelper : public FunctionEmbed {
public:
    using FunctionEmbed::normalize_endpoint;
};

TEST(AIFunctionTest, NormalizeLegacyCompletionsEndpoint) {
    AIResource resource;
    resource.endpoint = "https://api.openai.com/v1/completions";
    FunctionAISentimentTestHelper::normalize_endpoint(resource);
    ASSERT_EQ(resource.endpoint, "https://api.openai.com/v1/chat/completions");
}

TEST(AIFunctionTest, NormalizeEndpointNoopForOtherPaths) {
    AIResource resource;
    resource.endpoint = "https://api.openai.com/v1/chat/completions";
    FunctionAISentimentTestHelper::normalize_endpoint(resource);
    ASSERT_EQ(resource.endpoint, "https://api.openai.com/v1/chat/completions");

    resource.endpoint = "https://localhost/v1/responses";
    FunctionAISentimentTestHelper::normalize_endpoint(resource);
    ASSERT_EQ(resource.endpoint, "https://localhost/v1/responses");
}

TEST(AIFunctionTest, NormalizeGeminiGenerateEndpointFromBaseVersion) {
    AIResource resource;
    resource.provider_type = "gemini";
    resource.model_name = "gemini-pro";
    resource.endpoint = "https://generativelanguage.googleapis.com/v1beta";

    FunctionAISentimentTestHelper::normalize_endpoint(resource);
    ASSERT_EQ(resource.endpoint,
              "https://generativelanguage.googleapis.com/v1beta/models/gemini-pro:generateContent");
}

TEST(AIFunctionTest, NormalizeGeminiEmbedEndpointFromBaseVersion) {
    AIResource resource;
    resource.provider_type = "GEMINI";
    resource.model_name = "gemini-embedding-2-preview";
    resource.endpoint = "https://generativelanguage.googleapis.com/v1beta";

    FunctionEmbedTestHelper::normalize_endpoint(resource);
    ASSERT_EQ(resource.endpoint,
              "https://generativelanguage.googleapis.com/v1beta/models/"
              "gemini-embedding-2-preview:batchEmbedContents");
}

TEST(AIFunctionTest, NormalizeGeminiEndpointNoopForNonBasePath) {
    AIResource resource;
    resource.provider_type = "gemini";
    resource.model_name = "gemini-pro";
    resource.endpoint =
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-pro:generateContent";

    FunctionAISentimentTestHelper::normalize_endpoint(resource);
    ASSERT_EQ(resource.endpoint,
              "https://generativelanguage.googleapis.com/v1beta/models/gemini-pro:generateContent");
}

TEST(AIFunctionTest, NormalizeGeminiEmbedLegacySingleEndpointToBatchEndpoint) {
    AIResource resource;
    resource.provider_type = "gemini";
    resource.model_name = "gemini-embedding-2-preview";
    resource.endpoint =
            "https://generativelanguage.googleapis.com/v1beta/models/"
            "gemini-embedding-2-preview:embedContent";

    FunctionEmbedTestHelper::normalize_endpoint(resource);
    ASSERT_EQ(resource.endpoint,
              "https://generativelanguage.googleapis.com/v1beta/models/"
              "gemini-embedding-2-preview:batchEmbedContents");
}

TEST(AIFunctionTest, HttpServerStopsWithoutRequest) {
    OneShotHttpServer server(200, "{}");
}

TEST(AIFunctionTest, ConstantGenerateReusesOneRequestAcrossBlocks) {
    OneShotHttpServer server(200,
                             R"({"choices":[{"message":{"content":"{\"results\":[\"ok\"]}"}}]})");
    TAIResource resource;
    resource.provider_type = "OPENAI";
    resource.endpoint = server.endpoint();
    resource.model_name = "model";
    resource.max_retries = 0;
    TQueryOptions options;
    options.__set_execution_timeout(5);
    options.__set_ai_context_window_size(4096);
    TNetworkAddress fe;
    fe.hostname = "127.0.0.1";
    fe.port = 9020;
    auto query = QueryContext::create({}, ExecEnv::GetInstance(), options, fe, true, fe,
                                      QuerySource::INTERNAL_FRONTEND);
    query->set_ai_resources({{"r", resource}});
    options.__set_enable_profile(true);
    TQueryGlobals globals;
    RuntimeState state(TUniqueId(), 0, options, globals, nullptr, query.get());

    TExpr expression;
    DataTypePtr text = std::make_shared<DataTypeString>();
    TExprNode call;
    call.__set_node_type(TExprNodeType::FUNCTION_CALL);
    call.__set_type(text->to_thrift());
    call.__set_is_nullable(false);
    call.__set_num_children(2);
    TFunction function;
    function.name.function_name = "ai_generate";
    function.binary_type = TFunctionBinaryType::BUILTIN;
    call.__set_fn(function);
    expression.nodes.push_back(call);
    for (const auto* value : {"r", "hello"}) {
        TExprNode literal;
        literal.__set_node_type(TExprNodeType::STRING_LITERAL);
        literal.__set_type(call.type);
        literal.__set_is_nullable(false);
        TStringLiteral str;
        str.value = value;
        literal.__set_string_literal(str);
        expression.nodes.push_back(literal);
    }

    VExprContextSPtr context;
    ASSERT_TRUE(VExpr::create_expr_tree(expression, context).ok());
    ASSERT_TRUE(context->prepare(&state, RowDescriptor()).ok());
    auto status = context->open(&state);
    ASSERT_TRUE(status.ok()) << status.to_string();
    for (int i = 0; i < 2; ++i) {
        Block block;
        block.insert({ColumnHelper::create_column<DataTypeString>({"a", "b", "c"}), text, "id"});
        ColumnPtr result;
        ASSERT_TRUE(context->execute(&block, result).ok());
        ASSERT_TRUE(is_column_const(*result));
        ASSERT_EQ(3, result->size());
        for (size_t row = 0; row < result->size(); ++row) {
            EXPECT_EQ("ok", result->get_data_at(row).to_string());
        }
    }
    auto* profile = query->get_ai_statistics(state.fragment_id())->profile();
    EXPECT_EQ(1, profile->get_counter("AIFunctionRequestCount")->value());
    EXPECT_EQ(1, profile->get_counter("AIFunctionInputRows")->value());
}

TEST(AIFunctionTest, ConstantJsonOptionAndNullStatistics) {
    TQueryOptions options;
    options.__set_execution_timeout(5);
    options.__set_ai_context_window_size(4096);
    TNetworkAddress fe;
    fe.hostname = "127.0.0.1";
    fe.port = 9020;
    auto query = QueryContext::create({}, ExecEnv::GetInstance(), options, fe, true, fe,
                                      QuerySource::INTERNAL_FRONTEND);
    options.__set_enable_profile(true);
    TQueryGlobals globals;
    RuntimeState state(TUniqueId(), 0, options, globals, nullptr, query.get());
    auto ctx = FunctionContext::create_context(&state, {}, {});
    TAIResource resource;
    resource.provider_type = "OPENAI";
    resource.endpoint = "http://127.0.0.1:1/v1/chat/completions";
    resource.max_retries = 0;
    query->set_ai_resources({{"r", resource}});
    auto text = std::make_shared<DataTypeString>();
    auto json = make_nullable(std::make_shared<DataTypeJsonb>());
    auto output = make_nullable(text);
    Block block;
    block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeString>({"r"}), 3), text,
                  "resource"});
    block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeString>({"hi"}), 3), text,
                  "text"});
    block.insert({json->create_column_const(3, Field()), json, "option"});
    auto function = get_ai_function("ai_generate", block, output);
    ASSERT_NE(nullptr, function);
    ASSERT_TRUE(function->is_use_default_implementation_for_constants());
    block.insert({nullptr, output, "result"});
    ASSERT_TRUE(function->execute(ctx.get(), block, {0, 1, 2}, 3, 3).ok());
    EXPECT_TRUE(block.get_by_position(3).column->only_null());
    auto* profile = query->get_ai_statistics(state.fragment_id())->profile();
    EXPECT_EQ(3, profile->get_counter("AIFunctionSkippedNullRows")->value());
    for (auto value : {"1", "[]"}) {
        JsonBinaryValue binary;
        ASSERT_TRUE(binary.from_json_string(value).ok());
        auto column = ColumnString::create();
        column->insert_data(binary.value(), binary.size());
        block.get_by_position(2).column = ColumnConst::create(make_nullable(std::move(column)), 3);
        auto status = function->execute(ctx.get(), block, {0, 1, 2}, 3, 3);
        EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
        EXPECT_NE(std::string::npos, status.to_string().find("option"));
    }
    EXPECT_EQ(0, profile->get_counter("AIFunctionRequestCount")->value());
}

TEST(AI_RERANK_TEST, ExecuteWithConstantOptionAndPartialNullDocuments) {
    TQueryOptions options;
    options.__set_execution_timeout(5);
    TNetworkAddress fe;
    fe.hostname = "127.0.0.1";
    fe.port = 9020;
    auto query = QueryContext::create({}, ExecEnv::GetInstance(), options, fe, true, fe,
                                      QuerySource::INTERNAL_FRONTEND);
    options.__set_enable_profile(true);
    TQueryGlobals globals;
    RuntimeState state(TUniqueId(), 0, options, globals, nullptr, query.get());
    auto ctx = FunctionContext::create_context(&state, {}, {});
    auto text = std::make_shared<DataTypeString>();
    auto docs = std::make_shared<DataTypeArray>(make_nullable(text));
    auto json = std::make_shared<DataTypeJsonb>();
    JsonBinaryValue option;
    ASSERT_TRUE(
            option.from_json_string(R"({"top_n":1,"top_n":2,"extra":{"flag":false,"flag":true}})")
                    .ok());
    auto parameters = ColumnString::create();
    parameters->insert_data(option.value(), option.size());
    Block block;
    block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeString>({"r"}), 2), text,
                  "resource"});
    block.insert({ColumnConst::create(ColumnHelper::create_column<DataTypeString>({"q"}), 2), text,
                  "query"});
    block.insert({create_string_array_column({{}, {"", "a", "", "b"}}, {1, 0, 1, 0}), docs,
                  "documents"});
    block.insert({ColumnConst::create(std::move(parameters), 2), json, "option"});
    auto output = FunctionAIRerank().get_nested_return_type_impl({});
    auto function = get_ai_function("ai_rerank", block, output);
    ASSERT_NE(function, nullptr);
    block.insert({nullptr, output, "result"});

    OneShotHttpServer server(200, R"({
        "model": "BAAI/bge-reranker-v2-m3",
        "usage": {"total_tokens": 84, "prompt_tokens": 84},
        "results": [
            {"index": 1, "document": {"text": "b"}, "relevance_score": 0.9334521178273196},
            {"index": 0, "document": {"text": "a"}, "relevance_score": 0.34100082626411193}
        ]
    })");
    TAIResource resource;
    resource.provider_type = "LOCAL";
    resource.endpoint = server.endpoint() + "/v1/rerank";
    resource.model_name = "BAAI/bge-reranker-v2-m3";
    resource.api_key = "secret";
    resource.max_retries = 0;
    query->set_ai_resources({{"r", resource}});
    auto status = function->execute(ctx.get(), block, {0, 1, 2, 3}, 4, 2);
    ASSERT_TRUE(status.ok()) << status.to_string();
    auto request = server.join_and_get_request();
    EXPECT_NE(request.find("Authorization: Bearer secret"), std::string::npos);
    EXPECT_NE(request.find(R"("documents":["a","b"])"), std::string::npos);
    EXPECT_NE(request.find(R"("extra":{"flag":true})"), std::string::npos);
    EXPECT_NE(request.find(R"("top_n":2)"), std::string::npos);
    EXPECT_EQ(request.find(R"("top_n")"), request.rfind(R"("top_n")"));
    const auto& arrays = assert_cast<const ColumnArray&>(*block.get_by_position(4).column);
    EXPECT_EQ(0, arrays.size_at(0));
    ASSERT_EQ(2, arrays.size_at(1));
    const auto& entries = assert_cast<const ColumnStruct&>(*remove_nullable(arrays.get_data_ptr()));
    auto indices = remove_nullable(entries.get_column_ptr(0));
    auto scores = remove_nullable(entries.get_column_ptr(1));
    EXPECT_EQ(3, indices->get_int(0));
    EXPECT_EQ(1, indices->get_int(1));
    EXPECT_DOUBLE_EQ(0.9334521178273196, assert_cast<const ColumnFloat64&>(*scores).get_data()[0]);
    EXPECT_DOUBLE_EQ(0.34100082626411193, assert_cast<const ColumnFloat64&>(*scores).get_data()[1]);
    auto* profile = query->get_ai_statistics(state.fragment_id())->profile();
    EXPECT_EQ(2, profile->get_counter("AIFunctionInputRows")->value());
    EXPECT_EQ(1, profile->get_counter("AIFunctionRequestCount")->value());
    EXPECT_EQ(84, profile->get_counter("AIFunctionPromptTokens")->value());
    EXPECT_EQ(84, profile->get_counter("AIFunctionTotalTokens")->value());
    EXPECT_EQ(0, profile->get_counter("AIFunctionParseErrorCount")->value());

    OneShotHttpServer invalid(200, R"({
        "model": "BAAI/bge-reranker-v2-m3",
        "usage": {"total_tokens": 84, "prompt_tokens": 84},
        "results": [{"index": 2, "document": {"text": "b"}, "relevance_score": 0.9334521178273196}]
    })");
    resource.endpoint = invalid.endpoint() + "/v1/rerank?tenant=a";
    resource.api_key.clear();
    query->set_ai_resources({{"r", resource}});
    status = function->execute(ctx.get(), block, {0, 1, 2, 3}, 4, 2);
    EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
    request = invalid.join_and_get_request();
    EXPECT_NE(request.find("POST /v1/rerank?tenant=a "), std::string::npos);
    EXPECT_EQ(request.find("Authorization:"), std::string::npos);
    EXPECT_EQ(2, profile->get_counter("AIFunctionRequestCount")->value());
    EXPECT_EQ(1, profile->get_counter("AIFunctionParseErrorCount")->value());
    EXPECT_EQ(1, profile->get_counter("AIFunctionErrorCount")->value());
}

TEST(AIFunctionTest, ExecuteBatchRequestSuccess) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_query_timeout(5);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    OneShotHttpServer server(
            200, R"({"choices":[{"message":{"content":"{\"results\":[\"1\",\"0\"]}"}}]})");

    TAIResource config;
    config.endpoint = server.endpoint();
    config.provider_type = "OPENAI";
    config.model_name = "test-model";
    config.api_key = "secret";
    config.max_retries = 0;

    std::shared_ptr<AIAdapter> adapter = std::make_shared<OpenAIAdapter>();
    adapter->init(config);

    FunctionAIFilterBatchTestHelper helper;
    std::vector<std::string> results;
    Status st = helper.execute_batch_request({"first row", "second row"}, results, config, adapter,
                                             ctx.get());

    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(results.size(), 2);
    EXPECT_EQ(results[0], "1");
    EXPECT_EQ(results[1], "0");

    std::string request = server.join_and_get_request();
    ASSERT_NE(request.find("Authorization: Bearer secret"), std::string::npos);
    ASSERT_NE(
            request.find(
                    R"([{\"idx\":0,\"input\":\"first row\"},{\"idx\":1,\"input\":\"second row\"}])"),
            std::string::npos);
}

TEST(AIFunctionTest, StructuredOutputDisabledStillBatchesRows) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_query_timeout(5);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    OneShotHttpServer server(
            200,
            R"({"choices":[{"message":{"content":"{\"results\":[\"A\\u0000B\",\"second row\"]}"}}]})");
    TAIResource config;
    config.endpoint = server.endpoint();
    config.provider_type = "OPENAI";
    config.model_name = "gpt-4-turbo";
    config.max_retries = 0;
    config.__set_enable_structured_output(false);
    std::shared_ptr<AIAdapter> adapter = std::make_shared<OpenAIAdapter>();
    adapter->init(config);

    FunctionAIFilterBatchTestHelper helper;
    std::vector<std::string> results;
    auto status = helper.execute_batch_request({"first row", "second row"}, results, config,
                                               adapter, ctx.get());
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(results.size(), 2);
    EXPECT_EQ(results[0], std::string("A\0B", 3));
    EXPECT_EQ(results[1], "second row");
    auto request_text = server.join_and_get_request();
    auto body_start = request_text.find("\r\n\r\n");
    ASSERT_NE(body_start, std::string::npos);
    rapidjson::Document request;
    request.Parse(request_text.substr(body_start + 4).c_str());
    ASSERT_FALSE(request.HasParseError());
    EXPECT_FALSE(request.HasMember("response_format"));
    EXPECT_STREQ(request["messages"][0]["content"].GetString(),
                 FunctionAIFilter::batch_system_prompt(true));
    rapidjson::Document input;
    input.Parse(request["messages"][1]["content"].GetString());
    ASSERT_TRUE(input.IsArray());
    ASSERT_EQ(input.Size(), 2);
    EXPECT_STREQ(input[0]["input"].GetString(), "first row");
    EXPECT_STREQ(input[1]["input"].GetString(), "second row");
}

TEST(AIFunctionTest, StructuredOutputDefaultsTrueForOlderResources) {
    TAIResource config;
    EXPECT_TRUE(AIResource(config).enable_structured_output);
    config.__set_enable_structured_output(false);
    EXPECT_FALSE(AIResource(config).enable_structured_output);
    config.__set_enable_structured_output(true);
    EXPECT_TRUE(AIResource(config).enable_structured_output);
}

TEST(AIFunctionTest, ExecuteBatchRequestResultSizeMismatch) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_query_timeout(5);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    OneShotHttpServer server(200,
                             R"({"choices":[{"message":{"content":"{\"results\":[\"1\"]}"}}]})");

    TAIResource config;
    config.endpoint = server.endpoint();
    config.provider_type = "OPENAI";
    config.model_name = "test-model";
    config.api_key = "secret";
    config.max_retries = 0;

    std::shared_ptr<AIAdapter> adapter = std::make_shared<OpenAIAdapter>();
    adapter->init(config);

    FunctionAIFilterBatchTestHelper helper;
    std::vector<std::string> results;
    Status st = helper.execute_batch_request({"first row", "second row"}, results, config, adapter,
                                             ctx.get());

    ASSERT_FALSE(st.ok());
    ASSERT_NE(st.to_string().find(
                      "Failed to parse ai_filter batch result, expected 2 items but got 1"),
              std::string::npos);
}

TEST(AIFunctionTest, DoSendRequestTransportError) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_query_timeout(5);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    TAIResource config;
    config.endpoint = "http://127.0.0.1:1";
    config.provider_type = "OPENAI";
    config.model_name = "test-model";
    config.api_key = "secret";
    config.max_retries = 0;

    std::shared_ptr<AIAdapter> adapter = std::make_shared<OpenAIAdapter>();
    adapter->init(config);

    std::string response;
    FunctionAITransportTestHelper helper;
    Status st = helper.send_request_to_llm("{}", response, config, adapter, ctx.get());

    ASSERT_FALSE(st.ok());
    ASSERT_EQ(response, "");
}

TEST(AIFunctionTest, DoSendRequestNon200) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_query_timeout(5);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    OneShotHttpServer server(500, R"({"error":"bad request"})");

    TAIResource config;
    config.endpoint = server.endpoint();
    config.provider_type = "OPENAI";
    config.model_name = "test-model";
    config.api_key = "secret";
    config.max_retries = 0;

    std::shared_ptr<AIAdapter> adapter = std::make_shared<OpenAIAdapter>();
    adapter->init(config);

    std::string response;
    FunctionAITransportTestHelper helper;
    Status st = helper.send_request_to_llm(R"({"message":"hello"})", response, config, adapter,
                                           ctx.get());

    ASSERT_FALSE(st.ok());
    ASSERT_NE(st.to_string().find("http status code is not 200"), std::string::npos);
    ASSERT_EQ(response, R"({"error":"bad request"})");

    std::string request = server.join_and_get_request();
    ASSERT_NE(request.find("Authorization: Bearer secret"), std::string::npos);
    ASSERT_NE(request.find("Content-Type: application/json"), std::string::npos);
}

TEST(AIFunctionTest, DoSendRequestSuccess) {
    TQueryOptions query_options = create_fake_query_options();
    query_options.__set_query_timeout(5);
    auto query_ctx = MockQueryContext::create(TUniqueId(), ExecEnv::GetInstance(), query_options);
    TQueryGlobals query_globals;
    RuntimeState runtime_state(TUniqueId(), 0, query_options, query_globals, nullptr,
                               query_ctx.get());
    auto ctx = FunctionContext::create_context(&runtime_state, {}, {});

    OneShotHttpServer server(200, R"({"ok":true})");

    TAIResource config;
    config.endpoint = server.endpoint();
    config.provider_type = "OPENAI";
    config.model_name = "test-model";
    config.api_key = "secret";
    config.max_retries = 0;

    std::shared_ptr<AIAdapter> adapter = std::make_shared<OpenAIAdapter>();
    adapter->init(config);

    std::string response;
    FunctionAITransportTestHelper helper;
    Status st = helper.send_request_to_llm(R"({"message":"hello"})", response, config, adapter,
                                           ctx.get());

    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(response, R"({"ok":true})");

    std::string request = server.join_and_get_request();
    ASSERT_NE(request.find("POST "), std::string::npos);
    ASSERT_NE(request.find(R"({"message":"hello"})"), std::string::npos);
}

// Keep the snapshot lifetime scenario together; GTest macros inflate its complexity.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
TEST(AIFunctionTest, FragmentProfileSnapshotsAreIsolatedAndDoNotDuplicateCounters) {
    auto query = MockQueryContext::create();
    TPipelineFragmentParams params;
    params.fragment_id = 7;
    auto fragment = PipelineFragmentContext::create_unique(
            TUniqueId(), params, query, ExecEnv::GetInstance(),
            std::function<void(RuntimeState*, Status*)> {});
    fragment->_runtime_state = std::make_unique<MockRuntimeState>();
    fragment->_runtime_state->_profile_level = 1;
    fragment->_fragment_level_profile = std::make_unique<RuntimeProfile>("Fragment");
    fragment->_prepared = true;
    EXPECT_EQ(query->find_ai_statistics(7), nullptr);
    auto empty = fragment->collect_realtime_profile();
    ASSERT_EQ(empty.size(), 1);
    EXPECT_EQ(query->find_ai_statistics(7), nullptr);

    auto statistics = query->get_ai_statistics(7);
    EXPECT_EQ(statistics, query->get_ai_statistics(7));
    statistics->record_input(10, 3);
    query->get_ai_statistics(8)->record_input(100, 90);
    auto first = fragment->collect_realtime_profile();
    auto repeated = fragment->collect_realtime_profile();
    for (const auto& snapshot : {first, repeated}) {
        ASSERT_EQ(snapshot.size(), 1);
        ASSERT_EQ(snapshot.front()->nodes.size(), 1);
        const auto& root = snapshot.front()->nodes.front();
        EXPECT_EQ(root.num_children, 0);
        int input_counter_count = 0;
        for (const auto& counter : root.counters) {
            if (counter.name == "AIFunctionInputRows") {
                ++input_counter_count;
                EXPECT_EQ(counter.value, 10);
            }
            if (counter.name == "AIFunctionSkippedNullRows") {
                EXPECT_EQ(counter.value, 3);
            }
        }
        EXPECT_EQ(input_counter_count, 1);
        EXPECT_TRUE(root.child_counters_map.at("").contains("AIFunctionInputRows"));
    }
    statistics->record_input(1, 0);
    fragment.reset();
    query.reset();
    EXPECT_EQ(statistics->profile()->get_counter("AIFunctionInputRows")->value(), 11);
    for (const auto& counter : first.front()->nodes.front().counters) {
        if (counter.name == "AIFunctionInputRows") {
            EXPECT_EQ(counter.value, 10);
        }
    }
}

} // namespace doris
