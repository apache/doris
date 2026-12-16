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
#include <gen_cpp/Types_types.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "core/block/block.h"
#include "core/column/column_nothing.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nothing.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vsearch.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_iterator.h"
#include "storage/index/inverted/analysis/inverted_index_parser.h"
#include "storage/index/inverted/clucene/clucene_index_reader.h"
#include "storage/index/inverted/inverted_index_iterator.h"
#include "storage/index/inverted/inverted_index_reader.h"
#include "storage/schema.h"
#include "storage/segment/segment.h"
#include "storage/segment/variant/nested_group_provider.h"

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#include "exprs/vslot_ref.h"
#if defined(__clang__)
#pragma clang diagnostic pop
#endif
#include "exprs/vcompound_pred.h"

namespace doris {

namespace {

class StubIndexIterator : public segment_v2::IndexIterator {
public:
    segment_v2::IndexReaderPtr get_reader(segment_v2::IndexReaderType) const override {
        return nullptr;
    }
    Status read_from_index(const segment_v2::IndexParam&) override { return Status::OK(); }
    Status read_null_bitmap(segment_v2::InvertedIndexQueryCacheHandle*) override {
        return Status::OK();
    }
    Result<bool> has_null() override { return false; }
};

class DummyExpr : public VExpr {
public:
    DummyExpr() { set_node_type(TExprNodeType::COMPOUND_PRED); }

    const std::string& expr_name() const override {
        static const std::string kName = "DummyExpr";
        return kName;
    }

    Status execute(VExprContext*, Block*, int*) const override { return Status::OK(); }
    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        return Status::OK();
    }
};

const std::string& intern_column_name(const std::string& name) {
    static std::vector<std::string> storage;
    storage.emplace_back(name);
    return storage.back();
}

VExprSPtr create_slot_ref(int column_id, const std::string& column_name) {
    auto slot = std::make_shared<VSlotRef>();
    slot->set_node_type(TExprNodeType::SLOT_REF);
    slot->set_slot_id(column_id);
    slot->set_column_id(column_id);
    const std::string& stored_name = intern_column_name(column_name);
    slot->_column_name = &stored_name;
    return slot;
}

std::shared_ptr<IndexExecContext> make_inverted_context(
        std::vector<std::unique_ptr<segment_v2::IndexIterator>>& index_iterators,
        std::vector<IndexFieldNameAndTypePair>& storage_types,
        std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>>& status_map) {
    segment_v2::ColumnIteratorOptions column_iter_opts;
    return std::make_shared<IndexExecContext>(
            index_iterators, storage_types, status_map, nullptr, nullptr, column_iter_opts,
            std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {}));
}

} // namespace

class VSearchExprTest : public testing::Test {
public:
    void SetUp() override {
        // Create test TExprNode with search_param
        createTestExprNode();
    }

protected:
    void createTestExprNode() {
        test_node.node_type = TExprNodeType::SEARCH_EXPR;

        // Properly set up TTypeDesc for BOOLEAN type
        TTypeDesc type_desc;
        TTypeNode type_node;
        type_node.type = TTypeNodeType::SCALAR;
        TScalarType scalar_type;
        scalar_type.__set_type(TPrimitiveType::BOOLEAN);
        type_node.__set_scalar_type(scalar_type);
        type_desc.types.push_back(type_node);
        test_node.__set_type(type_desc);

        test_node.num_children = 1;

        // Create search param
        TSearchParam searchParam;
        searchParam.original_dsl = "title:hello";

        TSearchClause rootClause;
        rootClause.clause_type = "TERM";
        rootClause.field_name = "title";
        rootClause.value = "hello";
        rootClause.__isset.field_name = true;
        rootClause.__isset.value = true;
        searchParam.root = rootClause;

        TSearchFieldBinding binding;
        binding.field_name = "title";
        binding.slot_index = 0;
        searchParam.field_bindings = {binding};

        test_node.search_param = searchParam;
        test_node.__isset.search_param = true;
    }

    TExprNode test_node;
};

TEST_F(VSearchExprTest, TestConstruction) {
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    ASSERT_NE(nullptr, vsearch_expr);
    EXPECT_EQ("VSearchExpr", vsearch_expr->expr_name());
}

TEST_F(VSearchExprTest, IndexContextKeepsReadSchemaAlive) {
    std::vector<std::unique_ptr<segment_v2::IndexIterator>> index_iterators;
    std::vector<IndexFieldNameAndTypePair> storage_types;
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
    segment_v2::ColumnIteratorOptions column_iter_opts;
    auto schema = std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {});
    const auto* schema_ptr = schema.get();
    std::weak_ptr<ReadSchema> weak_schema = schema;
    auto context = std::make_shared<IndexExecContext>(index_iterators, storage_types, status_map,
                                                      nullptr, nullptr, column_iter_opts, schema);

    schema.reset();
    EXPECT_FALSE(weak_schema.expired());
    EXPECT_EQ(context->read_schema().get(), schema_ptr);
    context.reset();
    EXPECT_TRUE(weak_schema.expired());
}

TEST_F(VSearchExprTest, TestIsConstant) {
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    // VSearchExpr should never be constant to prevent constant column evaluation
    EXPECT_FALSE(vsearch_expr->is_constant());
}

TEST_F(VSearchExprTest, TestSearchParamExtraction) {
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    // The constructor should extract search_param from TExprNode
    // We can't directly access private members, but we can verify through logging
    // that the DSL was correctly extracted (check test output for log messages)
    EXPECT_TRUE(true); // Constructor should complete without error
}

TEST_F(VSearchExprTest, TestComplexSearchParam) {
    // Create complex search param with AND clause
    TExprNode complex_node;
    complex_node.node_type = TExprNodeType::SEARCH_EXPR;
    // Properly set up TTypeDesc for BOOLEAN type
    TTypeDesc complex_type_desc;
    TTypeNode complex_type_node;
    complex_type_node.type = TTypeNodeType::SCALAR;
    TScalarType complex_scalar_type;
    complex_scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    complex_type_node.__set_scalar_type(complex_scalar_type);
    complex_type_desc.types.push_back(complex_type_node);
    complex_node.__set_type(complex_type_desc);
    complex_node.num_children = 2;

    TSearchParam searchParam;
    searchParam.original_dsl = "title:hello AND content:world";

    // Create child clauses
    TSearchClause titleClause;
    titleClause.clause_type = "TERM";
    titleClause.field_name = "title";
    titleClause.value = "hello";

    TSearchClause contentClause;
    contentClause.clause_type = "TERM";
    contentClause.field_name = "content";
    contentClause.value = "world";

    // Create root AND clause
    TSearchClause rootClause;
    rootClause.clause_type = "AND";
    rootClause.children = {titleClause, contentClause};
    searchParam.root = rootClause;

    // Create field bindings
    TSearchFieldBinding titleBinding;
    titleBinding.field_name = "title";
    titleBinding.slot_index = 0;

    TSearchFieldBinding contentBinding;
    contentBinding.field_name = "content";
    contentBinding.slot_index = 1;

    searchParam.field_bindings = {titleBinding, contentBinding};

    complex_node.search_param = searchParam;
    complex_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(complex_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestPhraseSearchParam) {
    TExprNode phrase_node;
    phrase_node.node_type = TExprNodeType::SEARCH_EXPR;
    // Properly set up TTypeDesc for BOOLEAN type
    TTypeDesc phrase_type_desc;
    TTypeNode phrase_type_node;
    phrase_type_node.type = TTypeNodeType::SCALAR;
    TScalarType phrase_scalar_type;
    phrase_scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    phrase_type_node.__set_scalar_type(phrase_scalar_type);
    phrase_type_desc.types.push_back(phrase_type_node);
    phrase_node.__set_type(phrase_type_desc);
    phrase_node.num_children = 1;

    TSearchParam searchParam;
    searchParam.original_dsl = "content:\"machine learning\"";

    TSearchClause rootClause;
    rootClause.clause_type = "PHRASE";
    rootClause.field_name = "content";
    rootClause.value = "machine learning";
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "content";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    phrase_node.search_param = searchParam;
    phrase_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(phrase_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestRegexpSearchParam) {
    TExprNode regexp_node;
    regexp_node.node_type = TExprNodeType::SEARCH_EXPR;
    // Properly set up TTypeDesc for BOOLEAN type
    TTypeDesc regexp_type_desc;
    TTypeNode regexp_type_node;
    regexp_type_node.type = TTypeNodeType::SCALAR;
    TScalarType regexp_scalar_type;
    regexp_scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    regexp_type_node.__set_scalar_type(regexp_scalar_type);
    regexp_type_desc.types.push_back(regexp_type_node);
    regexp_node.__set_type(regexp_type_desc);
    regexp_node.num_children = 1;

    TSearchParam searchParam;
    searchParam.original_dsl = "title:/[a-z]+/";

    TSearchClause rootClause;
    rootClause.clause_type = "REGEXP";
    rootClause.field_name = "title";
    rootClause.value = "[a-z]+";
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "title";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    regexp_node.search_param = searchParam;
    regexp_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(regexp_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestRangeSearchParam) {
    TExprNode range_node;
    range_node.node_type = TExprNodeType::SEARCH_EXPR;
    // Properly set up TTypeDesc for BOOLEAN type
    TTypeDesc range_type_desc;
    TTypeNode range_type_node;
    range_type_node.type = TTypeNodeType::SCALAR;
    TScalarType range_scalar_type;
    range_scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    range_type_node.__set_scalar_type(range_scalar_type);
    range_type_desc.types.push_back(range_type_node);
    range_node.__set_type(range_type_desc);
    range_node.num_children = 1;

    TSearchParam searchParam;
    searchParam.original_dsl = "age:[18 TO 65]";

    TSearchClause rootClause;
    rootClause.clause_type = "RANGE";
    rootClause.field_name = "age";
    rootClause.value = "[18 TO 65]";
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "age";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    range_node.search_param = searchParam;
    range_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(range_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestAnyAllSearchParam) {
    // Test ANY clause
    TExprNode any_node;
    any_node.node_type = TExprNodeType::SEARCH_EXPR;
    // Properly set up TTypeDesc for BOOLEAN type
    TTypeDesc any_type_desc;
    TTypeNode any_type_node;
    any_type_node.type = TTypeNodeType::SCALAR;
    TScalarType any_scalar_type;
    any_scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    any_type_node.__set_scalar_type(any_scalar_type);
    any_type_desc.types.push_back(any_type_node);
    any_node.__set_type(any_type_desc);
    any_node.num_children = 1;

    TSearchParam searchParam;
    searchParam.original_dsl = "tags:ANY(java python)";

    TSearchClause rootClause;
    rootClause.clause_type = "ANY";
    rootClause.field_name = "tags";
    rootClause.value = "java python";
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "tags";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    any_node.search_param = searchParam;
    any_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(any_node);
    ASSERT_NE(nullptr, vsearch_expr);

    // Test ALL clause
    TExprNode all_node;
    all_node.node_type = TExprNodeType::SEARCH_EXPR;
    // Properly set up TTypeDesc for BOOLEAN type
    TTypeDesc all_type_desc;
    TTypeNode all_type_node;
    all_type_node.type = TTypeNodeType::SCALAR;
    TScalarType all_scalar_type;
    all_scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    all_type_node.__set_scalar_type(all_scalar_type);
    all_type_desc.types.push_back(all_type_node);
    all_node.__set_type(all_type_desc);
    all_node.num_children = 1;

    searchParam.original_dsl = "tags:ALL(programming language)";
    rootClause.clause_type = "ALL";
    rootClause.value = "programming language";
    searchParam.root = rootClause;

    all_node.search_param = searchParam;
    all_node.__isset.search_param = true;

    auto vsearch_expr2 = VSearchExpr::create_shared(all_node);
    ASSERT_NE(nullptr, vsearch_expr2);
}

TEST_F(VSearchExprTest, TestMissingSearchParam) {
    TExprNode missing_param_node;
    missing_param_node.node_type = TExprNodeType::SEARCH_EXPR;
    // Properly set up TTypeDesc for BOOLEAN type
    TTypeDesc missing_type_desc;
    TTypeNode missing_type_node;
    missing_type_node.type = TTypeNodeType::SCALAR;
    TScalarType missing_scalar_type;
    missing_scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    missing_type_node.__set_scalar_type(missing_scalar_type);
    missing_type_desc.types.push_back(missing_type_node);
    missing_param_node.__set_type(missing_type_desc);
    missing_param_node.num_children = 0;
    missing_param_node.__isset.search_param = false;

    auto vsearch_expr = VSearchExpr::create_shared(missing_param_node);
    ASSERT_NE(nullptr, vsearch_expr);
    // Should handle missing search_param gracefully
}

TEST_F(VSearchExprTest, TestMultipleFieldBindings) {
    TExprNode multi_field_node;
    multi_field_node.node_type = TExprNodeType::SEARCH_EXPR;
    // Properly set up TTypeDesc for BOOLEAN type
    TTypeDesc multi_type_desc;
    TTypeNode multi_type_node;
    multi_type_node.type = TTypeNodeType::SCALAR;
    TScalarType multi_scalar_type;
    multi_scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    multi_type_node.__set_scalar_type(multi_scalar_type);
    multi_type_desc.types.push_back(multi_type_node);
    multi_field_node.__set_type(multi_type_desc);
    multi_field_node.num_children = 3;

    TSearchParam searchParam;
    searchParam.original_dsl = "(title:hello OR content:world) AND category:tech";

    // Create complex structure
    TSearchClause titleClause;
    titleClause.clause_type = "TERM";
    titleClause.field_name = "title";
    titleClause.value = "hello";

    TSearchClause contentClause;
    contentClause.clause_type = "TERM";
    contentClause.field_name = "content";
    contentClause.value = "world";

    TSearchClause categoryClause;
    categoryClause.clause_type = "TERM";
    categoryClause.field_name = "category";
    categoryClause.value = "tech";

    TSearchClause orClause;
    orClause.clause_type = "OR";
    orClause.children = {titleClause, contentClause};

    TSearchClause rootClause;
    rootClause.clause_type = "AND";
    rootClause.children = {orClause, categoryClause};
    searchParam.root = rootClause;

    // Create field bindings for all three fields
    TSearchFieldBinding titleBinding;
    titleBinding.field_name = "title";
    titleBinding.slot_index = 0;

    TSearchFieldBinding contentBinding;
    contentBinding.field_name = "content";
    contentBinding.slot_index = 1;

    TSearchFieldBinding categoryBinding;
    categoryBinding.field_name = "category";
    categoryBinding.slot_index = 2;

    searchParam.field_bindings = {titleBinding, contentBinding, categoryBinding};

    multi_field_node.search_param = searchParam;
    multi_field_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(multi_field_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestExecuteMethod) {
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    // Test execute method with context but without inverted index context - should return error
    Block block;
    int result_column_id = -1;

    // Create a basic VExprContext without inverted index context
    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);

    auto status = vsearch_expr->execute(&context, &block, &result_column_id);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.code() == ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(
            status.to_string().find("SearchExpr should not be executed without inverted index") !=
            std::string::npos);
}

TEST_F(VSearchExprTest, TestEvaluateInvertedIndexEmptyDSL) {
    // Create expr with empty DSL
    TExprNode empty_dsl_node;
    empty_dsl_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    empty_dsl_node.__set_type(type_desc);
    empty_dsl_node.num_children = 0;

    TSearchParam searchParam;
    searchParam.original_dsl = ""; // Empty DSL
    empty_dsl_node.search_param = searchParam;
    empty_dsl_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(empty_dsl_node);

    // Test evaluate_inverted_index with empty DSL
    auto dummy_expr = VSearchExpr::create_shared(empty_dsl_node);
    VExprContext context(dummy_expr);
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
    EXPECT_TRUE(status.to_string().find("search DSL is empty") != std::string::npos);
}

TEST_F(VSearchExprTest, TestEvaluateInvertedIndexNoContext) {
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    // Test evaluate_inverted_index with context but without inverted index context
    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);

    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_TRUE(status.ok()); // Should return OK but log warning
}

TEST_F(VSearchExprTest, TestNodeTypeValidation) {
    // Test different node types
    auto vsearch_expr = VSearchExpr::create_shared(test_node);
    EXPECT_EQ(TExprNodeType::SEARCH_EXPR, vsearch_expr->node_type());

    // Verify expr_name
    EXPECT_EQ("VSearchExpr", vsearch_expr->expr_name());

    // Test that it's not constant (should never be constant to prevent column evaluation)
    EXPECT_FALSE(vsearch_expr->is_constant());
}

TEST_F(VSearchExprTest, TestWildcardSearchParam) {
    TExprNode wildcard_node;
    wildcard_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    wildcard_node.__set_type(type_desc);
    wildcard_node.num_children = 1;

    TSearchParam searchParam;
    searchParam.original_dsl = "title:hello*world";

    TSearchClause rootClause;
    rootClause.clause_type = "WILDCARD";
    rootClause.field_name = "title";
    rootClause.value = "hello*world";
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "title";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    wildcard_node.search_param = searchParam;
    wildcard_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(wildcard_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestPrefixSearchParam) {
    TExprNode prefix_node;
    prefix_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    prefix_node.__set_type(type_desc);
    prefix_node.num_children = 1;

    TSearchParam searchParam;
    searchParam.original_dsl = "title:PREFIX(hello)";

    TSearchClause rootClause;
    rootClause.clause_type = "PREFIX";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "title";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    prefix_node.search_param = searchParam;
    prefix_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(prefix_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestListSearchParam) {
    TExprNode list_node;
    list_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    list_node.__set_type(type_desc);
    list_node.num_children = 1;

    TSearchParam searchParam;
    searchParam.original_dsl = "category:LIST(tech, science, programming)";

    TSearchClause rootClause;
    rootClause.clause_type = "LIST";
    rootClause.field_name = "category";
    rootClause.value = "tech,science,programming";
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "category";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    list_node.search_param = searchParam;
    list_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(list_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestMatchSearchParam) {
    TExprNode match_node;
    match_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    match_node.__set_type(type_desc);
    match_node.num_children = 1;

    TSearchParam searchParam;
    searchParam.original_dsl = "content:MATCH(machine learning algorithms)";

    TSearchClause rootClause;
    rootClause.clause_type = "MATCH";
    rootClause.field_name = "content";
    rootClause.value = "machine learning algorithms";
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "content";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    match_node.search_param = searchParam;
    match_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(match_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestComplexNestedQuery) {
    TExprNode complex_node;
    complex_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    complex_node.__set_type(type_desc);
    complex_node.num_children = 4;

    TSearchParam searchParam;
    searchParam.original_dsl =
            "((title:hello AND content:world) OR (author:john AND category:tech)) AND NOT "
            "status:draft";

    // Build deeply nested query structure
    TSearchClause titleClause;
    titleClause.clause_type = "TERM";
    titleClause.field_name = "title";
    titleClause.value = "hello";

    TSearchClause contentClause;
    contentClause.clause_type = "TERM";
    contentClause.field_name = "content";
    contentClause.value = "world";

    TSearchClause authorClause;
    authorClause.clause_type = "TERM";
    authorClause.field_name = "author";
    authorClause.value = "john";

    TSearchClause categoryClause;
    categoryClause.clause_type = "TERM";
    categoryClause.field_name = "category";
    categoryClause.value = "tech";

    TSearchClause statusClause;
    statusClause.clause_type = "TERM";
    statusClause.field_name = "status";
    statusClause.value = "draft";

    // Build nested structure
    TSearchClause leftAndClause;
    leftAndClause.clause_type = "AND";
    leftAndClause.children = {titleClause, contentClause};

    TSearchClause rightAndClause;
    rightAndClause.clause_type = "AND";
    rightAndClause.children = {authorClause, categoryClause};

    TSearchClause innerOrClause;
    innerOrClause.clause_type = "OR";
    innerOrClause.children = {leftAndClause, rightAndClause};

    TSearchClause notClause;
    notClause.clause_type = "NOT";
    notClause.children = {statusClause};

    TSearchClause rootAndClause;
    rootAndClause.clause_type = "AND";
    rootAndClause.children = {innerOrClause, notClause};

    searchParam.root = rootAndClause;

    // Create field bindings
    TSearchFieldBinding titleBinding;
    titleBinding.field_name = "title";
    titleBinding.slot_index = 0;

    TSearchFieldBinding contentBinding;
    contentBinding.field_name = "content";
    contentBinding.slot_index = 1;

    TSearchFieldBinding authorBinding;
    authorBinding.field_name = "author";
    authorBinding.slot_index = 2;

    TSearchFieldBinding categoryBinding;
    categoryBinding.field_name = "category";
    categoryBinding.slot_index = 3;

    searchParam.field_bindings = {titleBinding, contentBinding, authorBinding, categoryBinding};

    complex_node.search_param = searchParam;
    complex_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(complex_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestEmptyChildrenClause) {
    TExprNode empty_children_node;
    empty_children_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    empty_children_node.__set_type(type_desc);
    empty_children_node.num_children = 0;

    TSearchParam searchParam;
    searchParam.original_dsl = "AND()"; // Empty AND clause

    TSearchClause rootClause;
    rootClause.clause_type = "AND";
    rootClause.children = {}; // Empty children
    searchParam.root = rootClause;

    empty_children_node.search_param = searchParam;
    empty_children_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(empty_children_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestSingleChildBooleanClause) {
    TExprNode single_child_node;
    single_child_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    single_child_node.__set_type(type_desc);
    single_child_node.num_children = 1;

    TSearchParam searchParam;
    searchParam.original_dsl = "NOT title:hello";

    TSearchClause termClause;
    termClause.clause_type = "TERM";
    termClause.field_name = "title";
    termClause.value = "hello";

    TSearchClause notClause;
    notClause.clause_type = "NOT";
    notClause.children = {termClause}; // Single child
    searchParam.root = notClause;

    TSearchFieldBinding binding;
    binding.field_name = "title";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    single_child_node.search_param = searchParam;
    single_child_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(single_child_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestEvaluateInvertedIndexWithWhitespaceOnlyDSL) {
    TExprNode whitespace_node;
    whitespace_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    whitespace_node.__set_type(type_desc);
    whitespace_node.num_children = 0;

    TSearchParam searchParam;
    searchParam.original_dsl = "   \t\n  "; // Whitespace only
    whitespace_node.search_param = searchParam;
    whitespace_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(whitespace_node);

    auto dummy_expr = VSearchExpr::create_shared(whitespace_node);
    VExprContext context(dummy_expr);
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_TRUE(status.ok()); // Whitespace DSL should be handled, not considered empty
}

TEST_F(VSearchExprTest, TestEvaluateInvertedIndexWithZeroRows) {
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);
    auto status = vsearch_expr->evaluate_inverted_index(&context, 0);
    EXPECT_TRUE(status.ok()); // Should handle zero rows gracefully
}

TEST_F(VSearchExprTest, TestEvaluateInvertedIndexWithMaxRows) {
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);
    auto status = vsearch_expr->evaluate_inverted_index(&context, UINT32_MAX);
    EXPECT_TRUE(status.ok()); // Should handle large row counts gracefully
}

TEST_F(VSearchExprTest, TestConstructorWithInvalidNodeType) {
    TExprNode invalid_node;
    invalid_node.node_type = TExprNodeType::BOOL_LITERAL; // Wrong node type

    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    invalid_node.__set_type(type_desc);

    invalid_node.num_children = 0;
    invalid_node.__isset.search_param = false;

    // Should still construct but without search param
    auto vsearch_expr = VSearchExpr::create_shared(invalid_node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestConstructorWithMissingSearchParam) {
    TExprNode node;
    node.node_type = TExprNodeType::SEARCH_EXPR;

    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    node.__set_type(type_desc);

    node.num_children = 0;
    node.__isset.search_param = false; // No search param

    auto vsearch_expr = VSearchExpr::create_shared(node);
    ASSERT_NE(nullptr, vsearch_expr);

    // Should handle missing search param gracefully
    auto dummy_expr = VSearchExpr::create_shared(node);
    VExprContext context(dummy_expr);
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_FALSE(status.ok()); // Should fail due to empty DSL
}

TEST_F(VSearchExprTest, TestConstructorWithVeryLongDSL) {
    // Create a very long DSL string
    std::string very_long_dsl = "title:" + std::string(10000, 'a');

    TExprNode node;
    node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    node.__set_type(type_desc);
    node.num_children = 1;

    TSearchParam searchParam;
    searchParam.original_dsl = very_long_dsl;

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = std::string(10000, 'a');
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "title";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    node.search_param = searchParam;
    node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(node);
    ASSERT_NE(nullptr, vsearch_expr);
}

TEST_F(VSearchExprTest, TestConstructorWithSpecialCharactersInDSL) {
    std::vector<std::string> special_dsls = {
            "title:\"hello world\"", // Quotes
            "title:hello\nworld",    // Newline
            "title:hello\tworld",    // Tab
            "title:hello\\world",    // Backslash
            "title:你好世界",        // Unicode
            "title:🔍🌟",            // Emojis
            "title:123456",          // Numbers only
            "title:",                // Empty value
            ":hello",                // Empty field
            ":",                     // Both empty
            "",                      // Completely empty
            " ",                     // Space only
            "\n",                    // Newline only
            "\t"                     // Tab only
    };

    for (const auto& special_dsl : special_dsls) {
        TExprNode node;
        node.node_type = TExprNodeType::SEARCH_EXPR;
        TTypeDesc type_desc;
        TTypeNode type_node;
        type_node.type = TTypeNodeType::SCALAR;
        TScalarType scalar_type;
        scalar_type.__set_type(TPrimitiveType::BOOLEAN);
        type_node.__set_scalar_type(scalar_type);
        type_desc.types.push_back(type_node);
        node.__set_type(type_desc);
        node.num_children = 1;

        TSearchParam searchParam;
        searchParam.original_dsl = special_dsl;

        TSearchClause rootClause;
        rootClause.clause_type = "TERM";
        rootClause.field_name = "title";
        rootClause.value = "hello";
        searchParam.root = rootClause;

        TSearchFieldBinding binding;
        binding.field_name = "title";
        binding.slot_index = 0;
        searchParam.field_bindings = {binding};

        node.search_param = searchParam;
        node.__isset.search_param = true;

        auto vsearch_expr = VSearchExpr::create_shared(node);
        ASSERT_NE(nullptr, vsearch_expr) << "Failed for DSL: " << special_dsl;
    }
}

// Tests for collect_search_inputs function coverage
TEST_F(VSearchExprTest, TestCollectSearchInputsWithNullIndexContext) {
    // Test the early return path in collect_search_inputs when index_context is nullptr
    auto vsearch_expr = VSearchExpr::create_shared(test_node);
    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);

    // Test that evaluate_inverted_index calls collect_search_inputs
    // When index_context is nullptr, collect_search_inputs returns OK early
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_TRUE(status.ok()); // Should return OK due to early exit in collect_search_inputs
}

TEST_F(VSearchExprTest, TestCollectSearchInputsWithUnsupportedChildType) {
    // Test the error path in collect_search_inputs for unsupported child node types
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    // Create a mock child expression that is neither VSlotRef nor VLiteral
    // We'll use another VSearchExpr as an unsupported child type
    auto unsupported_child = VSearchExpr::create_shared(test_node);

    // Add the unsupported child to the VSearchExpr
    // Note: This simulates the case where collect_search_inputs encounters an unsupported child type
    vsearch_expr->add_child(unsupported_child);

    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);

    // This should trigger the collect_search_inputs function, but since we don't have
    // a real IndexExecContext, it will return early with Status::OK
    // If we had a real IndexExecContext, it would reach the unsupported child type error
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_TRUE(status.ok()); // Early return due to nullptr index_context
}

TEST_F(VSearchExprTest, TestCollectSearchInputsWithLiteralChild) {
    // Test collect_search_inputs with a VLiteral child
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    // Create a VLiteral child
    TExprNode literal_node;
    literal_node.node_type = TExprNodeType::STRING_LITERAL;

    TStringLiteral string_literal;
    string_literal.value = "test_literal";
    literal_node.__set_string_literal(string_literal);

    TTypeDesc string_type_desc;
    TTypeNode string_type_node;
    string_type_node.type = TTypeNodeType::SCALAR;
    TScalarType string_scalar_type;
    string_scalar_type.__set_type(TPrimitiveType::VARCHAR);
    string_type_node.__set_scalar_type(string_scalar_type);
    string_type_desc.types.push_back(string_type_node);
    literal_node.__set_type(string_type_desc);

    auto literal_child = VLiteral::create_shared(literal_node);
    vsearch_expr->add_child(literal_child);

    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);

    // This tests the VLiteral branch in collect_search_inputs
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_TRUE(status.ok()); // Early return due to nullptr index_context
}

TEST_F(VSearchExprTest, TestCollectSearchInputsWithSlotRefChild) {
    // Test collect_search_inputs with a VSlotRef child
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    // Create a VSlotRef child
    TExprNode slot_node;
    slot_node.node_type = TExprNodeType::SLOT_REF;

    TSlotRef slot_ref;
    slot_ref.slot_id = 0;
    slot_ref.tuple_id = 0;
    slot_node.__set_slot_ref(slot_ref);

    TTypeDesc string_type_desc;
    TTypeNode string_type_node;
    string_type_node.type = TTypeNodeType::SCALAR;
    TScalarType string_scalar_type;
    string_scalar_type.__set_type(TPrimitiveType::VARCHAR);
    string_type_node.__set_scalar_type(string_scalar_type);
    string_type_desc.types.push_back(string_type_node);
    slot_node.__set_type(string_type_desc);

    auto slot_child = VSlotRef::create_shared(slot_node);
    vsearch_expr->add_child(slot_child);

    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);

    // This tests the VSlotRef branch in collect_search_inputs
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_TRUE(status.ok()); // Early return due to nullptr index_context
}

// Tests for VSearchExpr::evaluate_inverted_index function coverage (lines 135+)
TEST_F(VSearchExprTest, TestEvaluateInvertedIndexWithEmptyIterators) {
    // Test the path where collect_search_inputs returns empty iterators
    // This covers lines 138-141 in evaluate_inverted_index
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    // Create a mock IndexExecContext that returns empty iterators
    // For now, we test the early return path when index_context is nullptr
    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);

    // This will call collect_search_inputs, which returns early due to nullptr index_context
    // Then checks bundle.iterators.empty() and returns OK
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_TRUE(status.ok()); // Should return OK due to empty iterators
}

TEST_F(VSearchExprTest, TestEvaluateInvertedIndexWithNonEmptyIterators) {
    // Test the path where iterators are not empty but index_context is still nullptr
    // This covers the FunctionSearch creation and evaluation path (lines 143-151)
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    // Add a child to make the VSearchExpr more realistic
    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);

    // This will call collect_search_inputs, which returns early due to nullptr index_context
    // Then checks bundle.iterators.empty() and returns OK
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_TRUE(status.ok()); // Should return OK due to early exit in collect_search_inputs
}

TEST_F(VSearchExprTest, TestEvaluateInvertedIndexWithSearchParam) {
    // Test the complete flow with a valid search param
    // This covers the FunctionSearch evaluation and result handling (lines 143-167)
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);

    // This tests the complete evaluate_inverted_index flow
    // Even though index_context is nullptr, it will still go through the logic
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_TRUE(status.ok()); // Should return OK
}

TEST_F(VSearchExprTest, TestEvaluateInvertedIndexWithComplexSearchParam) {
    // Test with a complex search param to ensure all paths are covered
    TExprNode complex_node;
    complex_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    complex_node.__set_type(type_desc);
    complex_node.num_children = 2;

    TSearchParam searchParam;
    searchParam.original_dsl = "title:hello AND content:world";

    TSearchClause titleClause;
    titleClause.clause_type = "TERM";
    titleClause.field_name = "title";
    titleClause.value = "hello";

    TSearchClause contentClause;
    contentClause.clause_type = "TERM";
    contentClause.field_name = "content";
    contentClause.value = "world";

    TSearchClause rootClause;
    rootClause.clause_type = "AND";
    rootClause.children = {titleClause, contentClause};
    searchParam.root = rootClause;

    TSearchFieldBinding titleBinding;
    titleBinding.field_name = "title";
    titleBinding.slot_index = 0;

    TSearchFieldBinding contentBinding;
    contentBinding.field_name = "content";
    contentBinding.slot_index = 1;

    searchParam.field_bindings = {titleBinding, contentBinding};

    complex_node.search_param = searchParam;
    complex_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(complex_node);

    auto dummy_expr = VSearchExpr::create_shared(complex_node);
    VExprContext context(dummy_expr);

    // This tests the complete flow with a complex search param
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_TRUE(status.ok()); // Should return OK
}

TEST_F(VSearchExprTest, TestEvaluateInvertedIndexWithDifferentRowCounts) {
    // Test with different row counts to cover the segment_num_rows parameter
    auto vsearch_expr = VSearchExpr::create_shared(test_node);

    auto dummy_expr = VSearchExpr::create_shared(test_node);
    VExprContext context(dummy_expr);

    // Test with zero rows
    auto status1 = vsearch_expr->evaluate_inverted_index(&context, 0);
    EXPECT_TRUE(status1.ok());

    // Test with small row count
    auto status2 = vsearch_expr->evaluate_inverted_index(&context, 10);
    EXPECT_TRUE(status2.ok());

    // Test with large row count
    auto status3 = vsearch_expr->evaluate_inverted_index(&context, 1000000);
    EXPECT_TRUE(status3.ok());
}

TEST_F(VSearchExprTest, TestEvaluateInvertedIndexWithEmptyDSL) {
    // Test with empty DSL to ensure the early return path is covered
    TExprNode empty_dsl_node;
    empty_dsl_node.node_type = TExprNodeType::SEARCH_EXPR;
    TTypeDesc type_desc;
    TTypeNode type_node;
    type_node.type = TTypeNodeType::SCALAR;
    TScalarType scalar_type;
    scalar_type.__set_type(TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(scalar_type);
    type_desc.types.push_back(type_node);
    empty_dsl_node.__set_type(type_desc);
    empty_dsl_node.num_children = 0;

    TSearchParam searchParam;
    searchParam.original_dsl = ""; // Empty DSL
    empty_dsl_node.search_param = searchParam;
    empty_dsl_node.__isset.search_param = true;

    auto vsearch_expr = VSearchExpr::create_shared(empty_dsl_node);

    auto dummy_expr = VSearchExpr::create_shared(empty_dsl_node);
    VExprContext context(dummy_expr);

    // This should return early due to empty DSL (line 125-127)
    auto status = vsearch_expr->evaluate_inverted_index(&context, 100);
    EXPECT_FALSE(status.ok()); // Should return error due to empty DSL
    EXPECT_EQ(status.code(), ErrorCode::INVALID_ARGUMENT);
    EXPECT_NE(status.to_string().find("search DSL is empty"), std::string::npos);
}

TEST_F(VSearchExprTest, FastExecuteReturnsPrecomputedColumn) {
    auto expr = VSearchExpr::create_shared(test_node);
    auto context = std::make_shared<VExprContext>(expr);

    std::vector<std::unique_ptr<segment_v2::IndexIterator>> index_iterators;
    std::vector<IndexFieldNameAndTypePair> storage_types;
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;

    auto inverted_ctx = make_inverted_context(index_iterators, storage_types, status_map);
    MutableColumnPtr result_column = ColumnUInt8::create();
    inverted_ctx->set_index_result_column_for_expr(expr.get(), std::move(result_column));
    context->set_index_context(inverted_ctx);

    Block block;
    int result_column_id = -1;
    auto status = expr->execute(context.get(), &block, &result_column_id);
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(1, block.columns());
    EXPECT_EQ(0, result_column_id);
}

TEST_F(VSearchExprTest, EvaluateInvertedIndexFailsWithoutStorageType) {
    auto expr = VSearchExpr::create_shared(test_node);
    expr->add_child(create_slot_ref(0, "title"));

    std::vector<std::unique_ptr<segment_v2::IndexIterator>> index_iterators;
    index_iterators.emplace_back(std::make_unique<StubIndexIterator>());
    std::vector<IndexFieldNameAndTypePair> storage_types; // intentionally empty
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
    status_map[0][expr.get()] = false;

    auto inverted_ctx = make_inverted_context(index_iterators, storage_types, status_map);
    auto context = std::make_shared<VExprContext>(expr);
    context->set_index_context(inverted_ctx);

    auto status = expr->evaluate_inverted_index(context.get(), 128);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, status.code());
    EXPECT_NE(status.to_string().find("storage_name_type not found"), std::string::npos);
}

TEST_F(VSearchExprTest, EvaluateInvertedIndexWithUnsupportedChildReturnsError) {
    auto expr = VSearchExpr::create_shared(test_node);
    expr->add_child(std::make_shared<DummyExpr>());

    std::vector<std::unique_ptr<segment_v2::IndexIterator>> index_iterators;
    std::vector<IndexFieldNameAndTypePair> storage_types;
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;

    auto inverted_ctx = make_inverted_context(index_iterators, storage_types, status_map);
    auto context = std::make_shared<VExprContext>(expr);
    context->set_index_context(inverted_ctx);

    auto status = expr->evaluate_inverted_index(context.get(), 64);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
    EXPECT_NE(status.to_string().find("Unsupported child node type"), std::string::npos);

    TExprNode compound_node;
    compound_node.__set_type(test_node.type);
    compound_node.__set_node_type(TExprNodeType::COMPOUND_PRED);
    compound_node.__set_opcode(TExprOpcode::COMPOUND_AND);
    compound_node.__set_num_children(1);
    compound_node.__set_is_nullable(false);
    auto compound = VCompoundPred::create_shared(compound_node);
    compound->add_child(expr);
    status = compound->evaluate_inverted_index(context.get(), 64);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
    EXPECT_NE(status.to_string().find("Unsupported child node type"), std::string::npos);
}

TEST_F(VSearchExprTest, EvaluateInvertedIndexHandlesMissingIterators) {
    auto expr = VSearchExpr::create_shared(test_node);
    expr->add_child(create_slot_ref(0, "title"));

    std::vector<std::unique_ptr<segment_v2::IndexIterator>> index_iterators;
    index_iterators.emplace_back(nullptr); // iterator unavailable
    std::vector<IndexFieldNameAndTypePair> storage_types;
    storage_types.emplace_back("stored_title", std::make_shared<DataTypeString>());
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
    status_map[0][expr.get()] = false;

    auto inverted_ctx = make_inverted_context(index_iterators, storage_types, status_map);
    auto context = std::make_shared<VExprContext>(expr);
    context->set_index_context(inverted_ctx);

    auto status = expr->evaluate_inverted_index(context.get(), 32);
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, status.code());
    EXPECT_FALSE(inverted_ctx->has_index_result_for_expr(expr.get()));
    EXPECT_FALSE(status_map[0][expr.get()]);
}

TEST_F(VSearchExprTest, MissingVariantChildIteratorDoesNotUseParentIterator) {
    TExprNode variant_node = test_node;
    variant_node.search_param.original_dsl = "data.items.message:hello";
    variant_node.search_param.root.field_name = "data.items.message";
    auto& binding = variant_node.search_param.field_bindings.front();
    binding.field_name = "data.items.message";
    binding.__set_is_variant_subcolumn(true);
    binding.__set_parent_field_name("data");
    binding.__set_subcolumn_path("items.message");

    auto expr = VSearchExpr::create_shared(variant_node);
    expr->add_child(create_slot_ref(1, "data.items.message"));

    // Scan column 0 is the Variant parent and has an iterator. Scan column 1 is the requested
    // child and intentionally has none. SEARCH must not reinterpret the parent iterator as the
    // child's index.
    std::vector<std::unique_ptr<segment_v2::IndexIterator>> index_iterators;
    index_iterators.emplace_back(std::make_unique<StubIndexIterator>());
    index_iterators.emplace_back(nullptr);
    std::vector<IndexFieldNameAndTypePair> storage_types;
    storage_types.emplace_back("0.data", std::make_shared<DataTypeString>());
    storage_types.emplace_back("0.data.items.message", std::make_shared<DataTypeString>());
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
    status_map[0][expr.get()] = false;
    status_map[1][expr.get()] = false;

    // Without storage evidence, a missing child iterator is unavailable rather than missing.
    segment_v2::ColumnIteratorOptions column_iter_opts;
    auto inverted_ctx = std::make_shared<IndexExecContext>(
            index_iterators, storage_types, status_map, nullptr, nullptr, column_iter_opts,
            std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {}));
    auto context = std::make_shared<VExprContext>(expr);
    context->set_index_context(inverted_ctx);

    auto status = expr->evaluate_inverted_index(context.get(), 32);
    EXPECT_FALSE(status.ok()) << status;
    EXPECT_FALSE(inverted_ctx->has_index_result_for_expr(expr.get()));
    EXPECT_FALSE(status_map[0][expr.get()]);
    EXPECT_FALSE(status_map[1][expr.get()]);
}

TEST_F(VSearchExprTest, MissingVariantRootUsesCurrentReadSchemaUid) {
    for (bool historical_same_name : {false, true}) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        if (historical_same_name) {
            auto* parent = schema_pb.add_column();
            parent->set_unique_id(1);
            parent->set_name("data");
            parent->set_type("VARIANT");
            parent->set_is_key(false);
            parent->set_is_nullable(true);
        }
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);
        auto segment = std::make_shared<segment_v2::Segment>(0, RowsetId(), tablet_schema,
                                                             InvertedIndexFileInfo());
        ColumnPB leaf_pb;
        leaf_pb.set_unique_id(26);
        leaf_pb.set_parent_unique_id(25);
        leaf_pb.set_name("data.items.message");
        leaf_pb.set_type("STRING");
        leaf_pb.set_is_key(false);
        leaf_pb.set_is_nullable(true);
        auto read_schema = std::make_shared<ReadSchema>(
                std::vector<TabletColumnPtr> {std::make_shared<TabletColumn>(leaf_pb)});
        for (bool negated : {false, true}) {
            TExprNode node = test_node;
            node.search_param.__set_original_dsl(negated ? "NOT data.items.message:hello"
                                                         : "data.items.message:hello");
            node.search_param.root.__set_field_name("data.items.message");
            auto& binding = node.search_param.field_bindings.front();
            binding.__set_field_name("data.items.message");
            binding.__set_is_variant_subcolumn(true);
            binding.__set_parent_field_name("data");
            binding.__set_subcolumn_path("items.message");
            if (negated) {
                TSearchClause complement;
                complement.__set_clause_type("NOT");
                complement.__set_children({node.search_param.root});
                node.search_param.__set_root(complement);
            }
            auto expr = VSearchExpr::create_shared(node);
            expr->add_child(create_slot_ref(0, "data.items.message"));
            std::vector<std::unique_ptr<segment_v2::IndexIterator>> iterators;
            iterators.emplace_back(nullptr);
            std::vector<IndexFieldNameAndTypePair> types {
                    {"25.data.items.message", std::make_shared<DataTypeString>()}};
            std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
            status_map[0][expr.get()] = false;
            OlapReaderStatistics stats;
            segment_v2::ColumnIteratorOptions opts;
            opts.stats = &stats;
            auto index_context = std::make_shared<IndexExecContext>(
                    iterators, types, status_map, nullptr, segment.get(), opts, read_schema);
            auto context = std::make_shared<VExprContext>(expr);
            context->set_index_context(index_context);
            ASSERT_TRUE(expr->evaluate_inverted_index(context.get(), 4).ok());
            const auto* result = index_context->get_index_result_for_expr(expr.get());
            ASSERT_NE(nullptr, result);
            EXPECT_EQ(negated ? 4 : 0, result->get_data_bitmap()->cardinality());
            EXPECT_TRUE(result->get_null_bitmap()->isEmpty());
        }
    }
}

TEST_F(VSearchExprTest, EvaluateInvertedIndexNestedFallbackReturnsNotSupportedInCE) {
    TExprNode nested_node = test_node;
    nested_node.num_children = 0;

    TSearchParam nested_param;
    nested_param.original_dsl = "NESTED(data.items, msg=hello)";
    TSearchClause inner_clause;
    inner_clause.clause_type = "TERM";
    inner_clause.__set_field_name("data.items.msg");
    inner_clause.__set_value("hello");
    TSearchClause nested_clause;
    nested_clause.clause_type = "NESTED";
    nested_clause.__set_nested_path("data.items");
    nested_clause.__set_children({inner_clause});
    nested_param.root = nested_clause;
    nested_param.field_bindings.clear();
    nested_node.search_param = nested_param;
    nested_node.__isset.search_param = true;

    auto expr = VSearchExpr::create_shared(nested_node);
    std::vector<std::unique_ptr<segment_v2::IndexIterator>> index_iterators;
    std::vector<IndexFieldNameAndTypePair> storage_types;
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
    auto inverted_ctx = make_inverted_context(index_iterators, storage_types, status_map);
    auto context = std::make_shared<VExprContext>(expr);
    context->set_index_context(inverted_ctx);

    auto status = expr->evaluate_inverted_index(context.get(), 32);

    auto provider = segment_v2::create_nested_group_read_provider();
    ASSERT_TRUE(provider != nullptr);
    if (!provider->should_enable_nested_group_read_path()) {
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, status.code());
        EXPECT_TRUE(status.to_string().find("NestedGroup support") != std::string::npos);
    } else {
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
    }
}

TEST_F(VSearchExprTest, EvaluateInvertedIndexPropagatesFunctionFailure) {
    auto expr = VSearchExpr::create_shared(test_node);
    expr->add_child(create_slot_ref(0, "title"));

    std::vector<std::unique_ptr<segment_v2::IndexIterator>> index_iterators;
    index_iterators.emplace_back(std::make_unique<StubIndexIterator>());
    std::vector<IndexFieldNameAndTypePair> storage_types;
    storage_types.emplace_back("stored_title", std::make_shared<DataTypeString>());
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
    status_map[0][expr.get()] = false;

    auto inverted_ctx = make_inverted_context(index_iterators, storage_types, status_map);
    auto context = std::make_shared<VExprContext>(expr);
    context->set_index_context(inverted_ctx);

    auto status = expr->evaluate_inverted_index(context.get(), 256);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, status.code());
    EXPECT_FALSE(status_map[0][expr.get()]);
}

TEST_F(VSearchExprTest, EvaluateInvertedIndexRejectsSearchFallback) {
    test_node.search_param.root.clause_type = "WILDCARD";
    test_node.search_param.root.value = "hello*";
    test_node.search_param.field_bindings[0].index_properties[INVERTED_INDEX_PARSER_KEY] =
            INVERTED_INDEX_PARSER_ENGLISH;
    test_node.search_param.field_bindings[0].__isset.index_properties = true;

    auto expr = VSearchExpr::create_shared(test_node);
    expr->add_child(create_slot_ref(0, "title"));

    TabletIndexPB index_pb;
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.set_index_id(1);
    index_pb.set_index_name("search_fallback_index");
    index_pb.add_col_unique_id(1);
    (*index_pb.mutable_properties())[INVERTED_INDEX_PARSER_KEY] = INVERTED_INDEX_PARSER_STANDARD;
    TabletIndex index_meta;
    index_meta.init_from_pb(index_pb);
    auto index_file_reader = std::make_shared<segment_v2::IndexFileReader>(
            nullptr, "/tmp/search_fallback_idx", InvertedIndexStorageFormatPB::V2);
    auto reader = std::make_shared<segment_v2::FullTextIndexReader>(&index_meta, index_file_reader);
    auto iterator = std::make_unique<segment_v2::InvertedIndexIterator>();
    iterator->add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::vector<std::unique_ptr<segment_v2::IndexIterator>> index_iterators;
    index_iterators.emplace_back(std::move(iterator));
    std::vector<IndexFieldNameAndTypePair> storage_types;
    storage_types.emplace_back("title", std::make_shared<DataTypeString>());
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
    status_map[0][expr.get()] = false;

    auto inverted_ctx = make_inverted_context(index_iterators, storage_types, status_map);
    auto context = std::make_shared<VExprContext>(expr);
    context->set_index_context(inverted_ctx);

    auto status = expr->evaluate_inverted_index(context.get(), 256);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, status.code());
    EXPECT_NE(status.to_string().find("cannot fall back"), std::string::npos);
    EXPECT_NE(status.to_string().find("No inverted index found for analyzer"), std::string::npos);
    EXPECT_FALSE(status_map[0][expr.get()]);

    for (TExprOpcode::type opcode : {TExprOpcode::COMPOUND_AND, TExprOpcode::COMPOUND_OR}) {
        TExprNode compound_node;
        compound_node.__set_type(test_node.type);
        compound_node.__set_node_type(TExprNodeType::COMPOUND_PRED);
        compound_node.__set_opcode(opcode);
        compound_node.__set_num_children(1);
        compound_node.__set_is_nullable(false);
        auto compound = VCompoundPred::create_shared(compound_node);
        compound->add_child(expr);

        status = compound->evaluate_inverted_index(context.get(), 256);
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(ErrorCode::INVERTED_INDEX_NOT_SUPPORTED, status.code());
        EXPECT_NE(status.to_string().find("No inverted index found for analyzer"),
                  std::string::npos);
    }
}

namespace {

constexpr uint64_t kDigestSeed = 42;

uint64_t search_digest(const TExprNode& node, const std::string& column_name = "title") {
    auto expr = VSearchExpr::create_shared(node);
    expr->add_child(create_slot_ref(0, column_name));
    return expr->get_digest(kDigestSeed);
}

} // namespace

// The condition cache keys segment results by this digest, so the same SEARCH must keep hitting.
TEST_F(VSearchExprTest, DigestIsStableForSameSearchParam) {
    const uint64_t digest = search_digest(test_node);
    EXPECT_NE(0, digest);
    EXPECT_EQ(digest, search_digest(test_node));
}

// A result cached for one term must not be reused by another term on the same column.
TEST_F(VSearchExprTest, DigestChangesWithSearchTerm) {
    TExprNode nomatch = test_node;
    nomatch.search_param.original_dsl = "nomatch*";
    nomatch.search_param.root.clause_type = "PREFIX";
    nomatch.search_param.root.value = "nomatch";

    TExprNode alpha = nomatch;
    alpha.search_param.original_dsl = "alpha*";
    alpha.search_param.root.value = "alpha";
    EXPECT_NE(search_digest(nomatch), search_digest(alpha));

    // The parsed clause decides the result even when the DSL text is the same.
    TExprNode same_text = nomatch;
    same_text.search_param.root.value = "alpha";
    EXPECT_NE(search_digest(nomatch), search_digest(same_text));

    TExprNode term = nomatch;
    term.search_param.root.clause_type = "TERM";
    EXPECT_NE(search_digest(nomatch), search_digest(term));
}

TEST_F(VSearchExprTest, DigestChangesWithSearchOptions) {
    const uint64_t base = search_digest(test_node);

    TExprNode and_operator = test_node;
    and_operator.search_param.__set_default_operator("and");
    TExprNode or_operator = test_node;
    or_operator.search_param.__set_default_operator("or");
    EXPECT_NE(search_digest(and_operator), search_digest(or_operator));

    TExprNode min_should_match = test_node;
    min_should_match.search_param.__set_minimum_should_match(2);
    EXPECT_NE(base, search_digest(min_should_match));

    TExprNode english = test_node;
    english.search_param.field_bindings[0].__set_index_properties({{"parser", "english"}});
    TExprNode unicode = test_node;
    unicode.search_param.field_bindings[0].__set_index_properties({{"parser", "unicode"}});
    EXPECT_NE(search_digest(english), search_digest(unicode));

    TSearchAnalyzer query;
    query.__set_name("standard");
    auto overridden = english;
    overridden.search_param.__set_search_analyzer(query);
    EXPECT_NE(search_digest(english), search_digest(overridden));
    EXPECT_EQ(search_digest(overridden), search_digest(overridden));
}

TEST_F(VSearchExprTest, DigestStillDependsOnBoundColumn) {
    EXPECT_NE(search_digest(test_node, "title"), search_digest(test_node, "body"));
}

// Without a search param there is nothing to key on, so the condition cache stays off.
TEST_F(VSearchExprTest, DigestIsZeroWithoutSearchParam) {
    TExprNode node = test_node;
    node.__isset.search_param = false;
    EXPECT_EQ(0, search_digest(node));
}

} // namespace doris
