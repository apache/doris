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

#include <gen_cpp/Exprs_types.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>

#include "core/data_type/data_type_string.h"
#include "core/data_type/primitive_type.h"
#include "core/field.h"
#include "exprs/virtual_slot_ref.h"
#include "exprs/vliteral.h"
#include "exprs/vmatch_predicate.h"
#include "exprs/vslot_ref.h"
#include "runtime/exec_env.h"
#include "runtime/index_policy/index_policy_mgr.h"
#include "util/defer_op.h"

namespace doris {
namespace {

TExprNode match_digest_node() {
    TMatchPredicate match;
    match.__set_parser_type("standard");
    match.__set_parser_mode("");
    match.__set_analyzer_name("standard");
    match.__set_parser_lowercase(true);

    TFunction fn;
    fn.name.__set_function_name("match_any");
    TExprNode node;
    node.__set_fn(fn);
    node.__set_node_type(TExprNodeType::MATCH_PRED);
    node.__set_type(create_type_desc(TYPE_BOOLEAN));
    node.__set_num_children(2);
    node.__set_match_predicate(match);
    return node;
}

auto make_digest_predicate(const TExprNode& node, const std::string& term = "apple") {
    auto type = std::make_shared<DataTypeString>();
    auto expr = VMatchPredicate::create_shared(node);
    expr->add_child(VSlotRef::create_shared(0, 0, 1, type, "name"));
    expr->add_child(VLiteral::create_shared(type, Field::create_field<TYPE_STRING>(term)));
    return expr;
}

TEST(VMatchDigestTest, IncludesAnalyzerSettingsAndChildren) {
    auto node = match_digest_node();
    const auto original = make_digest_predicate(node)->get_digest(42);
    EXPECT_NE(0, original);
    EXPECT_EQ(original, make_digest_predicate(match_digest_node())->get_digest(42));
    EXPECT_NE(original, make_digest_predicate(node, "pear")->get_digest(42));

    node.match_predicate.__set_analyzer_name("english");
    EXPECT_NE(original, make_digest_predicate(node)->get_digest(42));

    // The name alone does not capture case-sensitive matching.
    node = match_digest_node();
    node.match_predicate.__set_parser_lowercase(false);
    EXPECT_NE(original, make_digest_predicate(node)->get_digest(42));
}

TEST(VMatchDigestTest, BindsPolicyAtProviderCreation) {
    IndexPolicyMgr manager;
    auto* env = ExecEnv::GetInstance();
    auto* previous = env->index_policy_mgr();
    env->_index_policy_mgr = &manager;
    DEFER(env->_index_policy_mgr = previous);

    TIndexPolicy policy;
    policy.id = 1;
    policy.name = "match_digest_policy";
    policy.type = TIndexPolicyType::ANALYZER;
    policy.properties["tokenizer"] = "keyword";
    manager.apply_policy_changes({policy}, {});

    auto node = match_digest_node();
    node.match_predicate.__set_analyzer_name(policy.name);
    auto first = make_digest_predicate(node);
    const auto original = first->get_digest(42);
    ASSERT_NE(0, original);
    EXPECT_EQ(original, make_digest_predicate(node)->get_digest(42));

    // Recreating the policy changes the provider while the wire predicate stays identical.
    policy.id = 2;
    policy.properties["token_filter"] = "lowercase";
    manager.apply_policy_changes({policy}, {1});
    const auto recreated = make_digest_predicate(node)->get_digest(42);
    EXPECT_NE(0, recreated);
    EXPECT_NE(original, recreated);
    EXPECT_EQ(original, first->get_digest(42));
}

TEST(VMatchDigestTest, PreservesDisabledCacheForVirtualColumn) {
    TExprNode slot;
    slot.__set_node_type(TExprNodeType::VIRTUAL_SLOT_REF);
    slot.__set_type(create_type_desc(TYPE_STRING));
    auto expr = VMatchPredicate::create_shared(match_digest_node());
    expr->add_child(VirtualSlotRef::create_shared(slot));
    expr->add_child(VLiteral::create_shared(std::make_shared<DataTypeString>(),
                                            Field::create_field<TYPE_STRING>("apple")));
    EXPECT_EQ(0, expr->get_digest(42));
}

} // namespace
} // namespace doris
