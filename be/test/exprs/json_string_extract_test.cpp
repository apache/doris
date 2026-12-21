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

#include "exprs/json_string_extract.h"

#include <gen_cpp/Exprs_types.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "core/block/block.h"
#include "core/data_type/data_type_jsonb.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/field.h"
#include "exprs/vcast_expr.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "format_v2/expr/cast.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "util/jsonb_document.h"

namespace doris {
namespace {

VExprSPtr json_string_expr(const std::string& path, bool file_local,
                           const std::string& function = "jsonb_extract", bool strict = false) {
    DataTypePtr text = std::make_shared<DataTypeString>();
    auto json = std::make_shared<DataTypeJsonb>();
    auto cast = [file_local](const DataTypePtr& type, VExprSPtr child, bool is_strict) {
        VExprSPtr expr;
        if (file_local) {
            expr = format::Cast::create_shared(make_nullable(type));
        } else {
            TExprNode node;
            node.__set_node_type(TExprNodeType::CAST_EXPR);
            node.__set_type(type->to_thrift());
            node.__set_is_nullable(true);
            node.__set_is_strict_cast(is_strict);
            expr = VCastExpr::create_shared(node);
        }
        expr->add_child(child);
        return expr;
    };
    TFunctionName name;
    name.__set_function_name(function);
    TFunction fn;
    fn.__set_name(name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_arg_types({json->to_thrift(), text->to_thrift()});
    fn.__set_ret_type(json->to_thrift());
    fn.__set_has_var_args(false);
    TExprNode node;
    node.__set_node_type(TExprNodeType::FUNCTION_CALL);
    node.__set_type(json->to_thrift());
    node.__set_is_nullable(true);
    node.__set_fn(fn);
    node.__set_num_children(2);
    auto extract = VectorizedFnCall::create_shared(node);
    auto slot = VSlotRef::create_shared(0, 0, -1, make_nullable(text), "doc");
    extract->add_child(cast(json, slot, strict));
    extract->add_child(VLiteral::create_shared(text, Field::create_field<TYPE_STRING>(path)));
    return cast(text, extract, false);
}

Block json_text_block(const std::vector<std::string>& docs) {
    auto type = make_nullable(std::make_shared<DataTypeString>());
    auto input = type->create_column();
    for (const auto& doc : docs) {
        input->insert_data(doc.data(), doc.size());
    }
    input->insert_default();
    return Block {{std::move(input), type, "doc"}};
}

TEST(JsonStringExtractTest, MatchesJsonbForMixedRows) {
    auto nested = [](size_t depth) {
        return R"({"k":"ok","tail":)" + std::string(depth, '[') + "0" + std::string(depth, ']') +
               "}";
    };
    auto block = json_text_block({R"({"k":"first","k":"second"})",
                                  R"({"k":null,"k":"second"})",
                                  R"({"nested":{"k":"ignored"},"\u006b":"a\u0000b"})",
                                  R"({"k":""})",
                                  R"({"k":"ok","tail":01})",
                                  R"({"k":"ok","tail":"\uZZZZ"})",
                                  R"({"k":"ok"} {})",
                                  R"({"k":true})",
                                  R"({"k":18446744073709551616})",
                                  R"({"k":[null,1.25,{"k":"inner"}],"tail":false})",
                                  R"({"k":{"str":"\n","empty":"","v":false}})",
                                  R"({"z":[{"k":"missing"}]})",
                                  R"([{"k":"ignored"}])",
                                  "null",
                                  "1",
                                  "",
                                  nested(MaxNestingLevel - 1),
                                  nested(MaxNestingLevel),
                                  R"({"k":"ok",")" + std::string(256, 'x') + R"(":0})",
                                  R"({"k":"after errors"})"});
    RuntimeState state;
    for (bool file_local : {false, true}) {
        auto expr = json_string_expr("$.k", file_local);
        VExprContext ctx(expr);
        ASSERT_TRUE(ctx.prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(ctx.open(&state).ok());
        ColumnPtr direct;
        ASSERT_TRUE(try_extract_json_string(*expr, &ctx, &block, block.rows(), direct).ok());
        ASSERT_TRUE(direct);
        EXPECT_EQ(direct->get_data_at(0).to_string(), "first");
        EXPECT_TRUE(direct->is_null_at(1));
        EXPECT_EQ(direct->get_data_at(2).to_string(), std::string("a\0b", 3));
        EXPECT_FALSE(direct->is_null_at(3));
        EXPECT_TRUE(direct->is_null_at(4));
        EXPECT_TRUE(direct->is_null_at(5));
        EXPECT_TRUE(direct->is_null_at(6));

        // The registered alias runs the same JSONB function through the unfused casts.
        auto reference = json_string_expr("$.k", file_local, "json_extract");
        VExprContext ref_ctx(reference);
        ASSERT_TRUE(ref_ctx.prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(ref_ctx.open(&state).ok());
        ColumnPtr expected;
        ASSERT_TRUE(
                reference->execute_column(&ref_ctx, &block, nullptr, block.rows(), expected).ok());
        ColumnPtr actual;
        ASSERT_TRUE(expr->execute_column(&ctx, &block, nullptr, block.rows(), actual).ok());
        for (size_t i = 0; i < block.rows(); ++i) {
            EXPECT_EQ(direct->compare_at(i, i, *expected, 1), 0) << i;
            EXPECT_EQ(actual->compare_at(i, i, *expected, 1), 0) << i;
        }
    }
}

TEST(JsonStringExtractTest, DoesNotModifyEscapedPathAcrossBatches) {
    RuntimeState state;
    auto block = json_text_block({R"({"a\tb":"tab"})"});
    auto expr = json_string_expr(R"($.a\tb)", false);
    VExprContext ctx(expr);
    ASSERT_TRUE(ctx.prepare(&state, RowDescriptor()).ok());
    ASSERT_TRUE(ctx.open(&state).ok());
    for (int i = 0; i < 2; ++i) {
        ColumnPtr result;
        ASSERT_TRUE(try_extract_json_string(*expr, &ctx, &block, block.rows(), result).ok());
        ASSERT_TRUE(result);
        ASSERT_FALSE(result->is_null_at(0));
        EXPECT_EQ(result->get_data_at(0).to_string(), "tab");
    }
}

TEST(JsonStringExtractTest, PreservesGeneralPathsAndStrictErrors) {
    RuntimeState state;
    auto block = json_text_block({R"({"k":{"x":"value"}})", "bad"});
    for (const std::string path : {"$.k.x", "$.*", "$[0]", "$", "$.k"}) {
        const bool strict = path == "$.k";
        auto expr = json_string_expr(path, false, "jsonb_extract", strict);
        VExprContext ctx(expr);
        ASSERT_TRUE(ctx.prepare(&state, RowDescriptor()).ok());
        ASSERT_TRUE(ctx.open(&state).ok());
        ColumnPtr result;
        ASSERT_TRUE(try_extract_json_string(*expr, &ctx, &block, block.rows(), result).ok());
        EXPECT_FALSE(result);
        auto st = expr->execute_column(&ctx, &block, nullptr, block.rows(), result);
        if (strict) {
            EXPECT_TRUE(st.is<ErrorCode::INVALID_ARGUMENT>()) << st;
        } else {
            ASSERT_TRUE(st.ok()) << st;
            if (path == "$.k.x") {
                EXPECT_EQ(result->get_data_at(0).to_string(), "value");
            }
        }
    }
}

} // namespace
} // namespace doris
