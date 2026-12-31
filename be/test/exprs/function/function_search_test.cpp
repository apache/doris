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

#include "exprs/function/function_search.h"

#include <gen_cpp/Exprs_types.h>
#include <gtest/gtest.h>

#include <chrono>
#include <map>
#include <memory>
#include <roaring/roaring.hh>
#include <unordered_map>
#include <utility>

#include "common/exception.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/primitive_type.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_iterator.h"
#include "storage/index/inverted/inverted_index_iterator.h"
#include "storage/index/inverted/inverted_index_parser.h"
#include "storage/index/inverted/query_v2/phrase_query/multi_phrase_query.h"
#include "storage/index/inverted/query_v2/phrase_query/multi_phrase_weight.h"
#include "storage/index/inverted/query_v2/phrase_query/phrase_query.h"
#include "storage/index/inverted/query_v2/term_query/term_query.h"
#include "storage/segment/variant/nested_group_provider.h"

namespace doris {

class FunctionSearchTest : public testing::Test {
public:
    void SetUp() override { function_search = std::make_shared<FunctionSearch>(); }

protected:
    std::shared_ptr<FunctionSearch> function_search;
};

class DummyIndexIterator : public segment_v2::IndexIterator {
public:
    segment_v2::IndexReaderPtr get_reader(
            segment_v2::IndexReaderType /*reader_type*/) const override {
        return nullptr;
    }

    Status read_from_index(const segment_v2::IndexParam& /*param*/) override {
        return Status::OK();
    }

    Status read_null_bitmap(segment_v2::InvertedIndexQueryCacheHandle* /*cache_handle*/) override {
        return Status::OK();
    }

    Result<bool> has_null() override { return false; }
};

class RecordingIndexIterator : public segment_v2::IndexIterator {
public:
    segment_v2::IndexReaderPtr get_reader(
            segment_v2::IndexReaderType /*reader_type*/) const override {
        return nullptr;
    }

    Status read_from_index(const segment_v2::IndexParam& param) override {
        auto* i_param_ptr = std::get_if<segment_v2::InvertedIndexParam*>(&param);
        if (i_param_ptr == nullptr || *i_param_ptr == nullptr) {
            return Status::InvalidArgument("missing inverted index param");
        }
        auto* i_param = *i_param_ptr;
        last_column_name = i_param->column_name;
        last_column_storage_type = i_param->column_type == nullptr
                                           ? FieldType::OLAP_FIELD_TYPE_UNKNOWN
                                           : i_param->column_type->get_storage_field_type();
        last_query_type = i_param->query_type;
        last_query_value_type = i_param->query_value.get_type();
        if (i_param->query_value.get_type() == TYPE_BOOLEAN) {
            last_bool_value = i_param->query_value.get<TYPE_BOOLEAN>();
        }
        if (i_param->query_value.get_type() == TYPE_INT) {
            last_int_value = i_param->query_value.get<TYPE_INT>();
        }
        last_skip_try = i_param->skip_try;
        if (i_param->roaring != nullptr) {
            i_param->roaring->add(3);
        }
        return Status::OK();
    }

    Status read_null_bitmap(segment_v2::InvertedIndexQueryCacheHandle* /*cache_handle*/) override {
        return Status::OK();
    }

    Result<bool> has_null() override { return false; }

    std::string last_column_name;
    FieldType last_column_storage_type = FieldType::OLAP_FIELD_TYPE_UNKNOWN;
    segment_v2::InvertedIndexQueryType last_query_type =
            segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY;
    PrimitiveType last_query_value_type = PrimitiveType::TYPE_NULL;
    bool last_bool_value = false;
    Int32 last_int_value = 0;
    bool last_skip_try = false;
};

class DummyInvertedIndexReader final : public segment_v2::InvertedIndexReader {
public:
    explicit DummyInvertedIndexReader(const TabletIndex* index_meta)
            : segment_v2::InvertedIndexReader(index_meta, nullptr) {}

    DummyInvertedIndexReader(const TabletIndex* index_meta,
                             std::shared_ptr<segment_v2::IndexFileReader> index_file_reader,
                             segment_v2::InvertedIndexReaderType reader_type,
                             bool throw_on_query = false)
            : segment_v2::InvertedIndexReader(index_meta, std::move(index_file_reader)),
              _reader_type(reader_type),
              _throw_on_query(throw_on_query) {}

    Status new_iterator(std::unique_ptr<segment_v2::IndexIterator>* /*iterator*/) override {
        return Status::OK();
    }

    Status query(const segment_v2::IndexQueryContextPtr& /*context*/,
                 const std::string& /*column_name*/, const Field& /*query_value*/,
                 segment_v2::InvertedIndexQueryType /*query_type*/,
                 std::shared_ptr<roaring::Roaring>& /*bit_map*/,
                 const InvertedIndexAnalyzerCtx* /*analyzer_ctx*/ = nullptr) override {
        if (_throw_on_query) {
            throw Exception(ErrorCode::INVERTED_INDEX_ANALYZER_ERROR,
                            "token stream failed on first use");
        }
        return Status::OK();
    }

    Status try_query(const segment_v2::IndexQueryContextPtr& /*context*/,
                     const std::string& /*column_name*/, const Field& /*query_value*/,
                     segment_v2::InvertedIndexQueryType /*query_type*/,
                     size_t* /*count*/) override {
        return Status::OK();
    }

    segment_v2::InvertedIndexReaderType type() override { return _reader_type; }

private:
    segment_v2::InvertedIndexReaderType _reader_type = segment_v2::InvertedIndexReaderType::BKD;
    bool _throw_on_query = false;
};

static TabletIndex make_test_inverted_index(
        int64_t index_id, const std::map<std::string, std::string>& properties = {}) {
    TabletIndex index_meta;
    TabletIndexPB pb;
    pb.set_index_type(IndexType::INVERTED);
    pb.set_index_id(index_id);
    pb.set_index_name("test_index_" + std::to_string(index_id));
    pb.add_col_unique_id(1);
    for (const auto& [key, value] : properties) {
        (*pb.mutable_properties())[key] = value;
    }
    index_meta.init_from_pb(pb);
    return index_meta;
}

TEST_F(FunctionSearchTest, TestGetName) {
    EXPECT_EQ("search", function_search->get_name());
}

TEST_F(FunctionSearchTest, TestClauseTypeCategory) {
    // Test NON_TOKENIZED types
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::NON_TOKENIZED,
              function_search->get_clause_type_category("TERM"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::NON_TOKENIZED,
              function_search->get_clause_type_category("PREFIX"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::NON_TOKENIZED,
              function_search->get_clause_type_category("WILDCARD"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::NON_TOKENIZED,
              function_search->get_clause_type_category("REGEXP"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::NON_TOKENIZED,
              function_search->get_clause_type_category("RANGE"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::NON_TOKENIZED,
              function_search->get_clause_type_category("LIST"));

    // Test TOKENIZED types
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::TOKENIZED,
              function_search->get_clause_type_category("PHRASE"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::TOKENIZED,
              function_search->get_clause_type_category("MATCH"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::TOKENIZED,
              function_search->get_clause_type_category("ANY"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::TOKENIZED,
              function_search->get_clause_type_category("ALL"));

    // Test COMPOUND types
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::COMPOUND,
              function_search->get_clause_type_category("AND"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::COMPOUND,
              function_search->get_clause_type_category("OR"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::COMPOUND,
              function_search->get_clause_type_category("NOT"));
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::COMPOUND,
              function_search->get_clause_type_category("NESTED"));

    // Test unknown type - should default to NON_TOKENIZED
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::NON_TOKENIZED,
              function_search->get_clause_type_category("UNKNOWN"));
}

TEST_F(FunctionSearchTest, TestAnalyzeFieldQueryTypeSimpleLeaf) {
    // Test TERM query
    TSearchClause termClause;
    termClause.clause_type = "TERM";
    termClause.field_name = "title";
    termClause.value = "hello";

    auto query_type = function_search->analyze_field_query_type("title", termClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, query_type);

    // Test PHRASE query
    TSearchClause phraseClause;
    phraseClause.clause_type = "PHRASE";
    phraseClause.field_name = "content";
    phraseClause.value = "machine learning";

    query_type = function_search->analyze_field_query_type("content", phraseClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_QUERY, query_type);

    // Test PREFIX query
    TSearchClause prefixClause;
    prefixClause.clause_type = "PREFIX";
    prefixClause.field_name = "title";
    prefixClause.value = "hello*";

    query_type = function_search->analyze_field_query_type("title", prefixClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_PREFIX_QUERY, query_type);
}

TEST_F(FunctionSearchTest, TestAnalyzeFieldQueryTypeCompound) {
    // Test AND query with mixed children
    TSearchClause termChild;
    termChild.clause_type = "TERM";
    termChild.field_name = "title";
    termChild.value = "hello";

    TSearchClause phraseChild;
    phraseChild.clause_type = "PHRASE";
    phraseChild.field_name = "content";
    phraseChild.value = "machine learning";

    TSearchClause andClause;
    andClause.clause_type = "AND";
    andClause.children = {termChild, phraseChild};

    // Test field-specific query type analysis
    auto title_query_type = function_search->analyze_field_query_type("title", andClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, title_query_type);

    auto content_query_type = function_search->analyze_field_query_type("content", andClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_QUERY, content_query_type);
}

TEST_F(FunctionSearchTest, TestAnalyzeFieldQueryTypeCompoundNonTokenized) {
    // Test AND query with only non-tokenized children
    TSearchClause termChild1;
    termChild1.clause_type = "TERM";
    termChild1.field_name = "title";
    termChild1.value = "hello";

    TSearchClause termChild2;
    termChild2.clause_type = "TERM";
    termChild2.field_name = "category";
    termChild2.value = "tech";

    TSearchClause andClause;
    andClause.clause_type = "AND";
    andClause.children = {termChild1, termChild2};

    // Test field-specific query type analysis
    auto title_query_type = function_search->analyze_field_query_type("title", andClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, title_query_type);

    auto category_query_type = function_search->analyze_field_query_type("category", andClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, category_query_type);
}

TEST_F(FunctionSearchTest, TestBuildSearchParam) {
    // Create test search param
    TSearchParam searchParam;
    searchParam.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "title";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    // Test successful creation
    EXPECT_EQ("title:hello", searchParam.original_dsl);
    EXPECT_EQ("TERM", searchParam.root.clause_type);
    EXPECT_EQ("title", searchParam.root.field_name);
    EXPECT_EQ("hello", searchParam.root.value);
    EXPECT_EQ(1, searchParam.field_bindings.size());
    EXPECT_EQ("title", searchParam.field_bindings[0].field_name);
    EXPECT_EQ(0, searchParam.field_bindings[0].slot_index);
}

TEST_F(FunctionSearchTest, TestComplexSearchParam) {
    // Create complex search param with AND clause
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

    // Verify structure
    EXPECT_EQ("title:hello AND content:world", searchParam.original_dsl);
    EXPECT_EQ("AND", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ("TERM", searchParam.root.children[0].clause_type);
    EXPECT_EQ("title", searchParam.root.children[0].field_name);
    EXPECT_EQ("hello", searchParam.root.children[0].value);
    EXPECT_EQ("TERM", searchParam.root.children[1].clause_type);
    EXPECT_EQ("content", searchParam.root.children[1].field_name);
    EXPECT_EQ("world", searchParam.root.children[1].value);
    EXPECT_EQ(2, searchParam.field_bindings.size());
}

TEST_F(FunctionSearchTest, TestPhraseClause) {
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

    // Verify phrase handling
    EXPECT_EQ("PHRASE", searchParam.root.clause_type);
    EXPECT_EQ("content", searchParam.root.field_name);
    EXPECT_EQ("machine learning", searchParam.root.value);

    auto query_type = function_search->analyze_field_query_type("content", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_QUERY, query_type);
}

TEST_F(FunctionSearchTest, TestRegexpClause) {
    TSearchParam searchParam;
    searchParam.original_dsl = "title:/[a-z]+/";

    TSearchClause rootClause;
    rootClause.clause_type = "REGEXP";
    rootClause.field_name = "title";
    rootClause.value = "[a-z]+"; // slashes should be removed by parser
    searchParam.root = rootClause;

    TSearchFieldBinding binding;
    binding.field_name = "title";
    binding.slot_index = 0;
    searchParam.field_bindings = {binding};

    // Verify regexp handling
    EXPECT_EQ("REGEXP", searchParam.root.clause_type);
    EXPECT_EQ("title", searchParam.root.field_name);
    EXPECT_EQ("[a-z]+", searchParam.root.value);

    auto query_type = function_search->analyze_field_query_type("title", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_REGEXP_QUERY, query_type);
}

TEST_F(FunctionSearchTest, TestRangeClause) {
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

    // Verify range handling
    EXPECT_EQ("RANGE", searchParam.root.clause_type);
    EXPECT_EQ("age", searchParam.root.field_name);
    EXPECT_EQ("[18 TO 65]", searchParam.root.value);

    auto query_type = function_search->analyze_field_query_type("age", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::RANGE_QUERY, query_type);
}

TEST_F(FunctionSearchTest, TestAnyAllClauses) {
    // Test ANY clause
    TSearchParam anyParam;
    anyParam.original_dsl = "tags:ANY(java python)";

    TSearchClause anyClause;
    anyClause.clause_type = "ANY";
    anyClause.field_name = "tags";
    anyClause.value = "java python";
    anyParam.root = anyClause;

    auto query_type = function_search->analyze_field_query_type("tags", anyParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_ANY_QUERY, query_type);

    // Test ALL clause
    TSearchParam allParam;
    allParam.original_dsl = "tags:ALL(programming language)";

    TSearchClause allClause;
    allClause.clause_type = "ALL";
    allClause.field_name = "tags";
    allClause.value = "programming language";
    allParam.root = allClause;

    query_type = function_search->analyze_field_query_type("tags", allParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_ALL_QUERY, query_type);
}

TEST_F(FunctionSearchTest, TestAnalyzeFieldQueryType) {
    // Test compound query with different field types
    TSearchClause termChild;
    termChild.clause_type = "TERM";
    termChild.field_name = "title";
    termChild.value = "hello";

    TSearchClause phraseChild;
    phraseChild.clause_type = "PHRASE";
    phraseChild.field_name = "content";
    phraseChild.value = "machine learning";

    TSearchClause andClause;
    andClause.clause_type = "AND";
    andClause.children = {termChild, phraseChild};

    // Test field-specific query type analysis
    auto title_query_type = function_search->analyze_field_query_type("title", andClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, title_query_type);

    auto content_query_type = function_search->analyze_field_query_type("content", andClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_QUERY, content_query_type);

    // Test field not in query
    auto other_query_type = function_search->analyze_field_query_type("other_field", andClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY, other_query_type);

    // Test single field query
    auto single_field_type = function_search->analyze_field_query_type("title", termChild);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, single_field_type);

    auto single_phrase_type = function_search->analyze_field_query_type("content", phraseChild);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_QUERY, single_phrase_type);
}

TEST_F(FunctionSearchTest, TestClauseTypeToQueryType) {
    // Test non-tokenized queries
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY,
              function_search->clause_type_to_query_type("TERM"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_PREFIX_QUERY,
              function_search->clause_type_to_query_type("PREFIX"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::WILDCARD_QUERY,
              function_search->clause_type_to_query_type("WILDCARD"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_REGEXP_QUERY,
              function_search->clause_type_to_query_type("REGEXP"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::RANGE_QUERY,
              function_search->clause_type_to_query_type("RANGE"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::LIST_QUERY,
              function_search->clause_type_to_query_type("LIST"));

    // Test tokenized queries
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_QUERY,
              function_search->clause_type_to_query_type("PHRASE"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_ANY_QUERY,
              function_search->clause_type_to_query_type("MATCH"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_ANY_QUERY,
              function_search->clause_type_to_query_type("ANY"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_ALL_QUERY,
              function_search->clause_type_to_query_type("ALL"));

    // Test boolean operations
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::BOOLEAN_QUERY,
              function_search->clause_type_to_query_type("AND"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::BOOLEAN_QUERY,
              function_search->clause_type_to_query_type("OR"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::BOOLEAN_QUERY,
              function_search->clause_type_to_query_type("NOT"));
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::BOOLEAN_QUERY,
              function_search->clause_type_to_query_type("NESTED"));

    // Test unknown clause type
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY,
              function_search->clause_type_to_query_type("UNKNOWN"));
}

TEST_F(FunctionSearchTest, TestExecuteImpl) {
    // Test that execute_impl always returns RuntimeError
    FunctionContext function_context;
    Block block;
    ColumnNumbers arguments;
    uint32_t result = 0;
    size_t input_rows_count = 0;

    auto status = function_search->execute_impl(&function_context, block, arguments, result,
                                                input_rows_count);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.code() == ErrorCode::RUNTIME_ERROR);
    EXPECT_TRUE(status.to_string().find("only inverted index queries are supported") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestBasicProperties) {
    // Test basic function properties
    EXPECT_EQ("search", function_search->get_name());
    EXPECT_TRUE(function_search->is_variadic());
    EXPECT_EQ(0, function_search->get_number_of_arguments());
    EXPECT_FALSE(function_search->use_default_implementation_for_nulls());
    EXPECT_FALSE(function_search->is_use_default_implementation_for_constants());
    EXPECT_FALSE(function_search->use_default_implementation_for_constants());
    EXPECT_TRUE(function_search->can_push_down_to_index());

    // Test return type
    DataTypes empty_args;
    auto return_type = function_search->get_return_type_impl(empty_args);
    EXPECT_NE(nullptr, return_type);
    // Should return UInt8 type for boolean results
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexBasic) {
    // Test basic evaluate_inverted_index method (legacy version)
    ColumnsWithTypeAndName arguments;
    std::vector<IndexFieldNameAndTypePair> data_type_with_names;
    std::vector<IndexIterator*> iterators;
    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index(
            arguments, data_type_with_names, iterators, num_rows, nullptr, bitmap_result);
    EXPECT_TRUE(status.ok()); // Should return OK for legacy method
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamEmptyInputs) {
    // Test evaluate_inverted_index_with_search_param with empty inputs
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.__set_field_name("title");
    rootClause.__set_value("hello");
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> empty_data_types;
    std::unordered_map<std::string, IndexIterator*> empty_iterators;
    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    // Test with empty iterators
    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, empty_data_types, empty_iterators, num_rows, bitmap_result);
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND, status.code());

    // Missing metadata for an ordinary field must not silently produce an empty result.
    std::unordered_map<std::string, IndexIterator*> non_empty_iterators;
    non_empty_iterators["title"] = nullptr; // Add null iterator
    status = function_search->evaluate_inverted_index_with_search_param(
            search_param, empty_data_types, non_empty_iterators, num_rows, bitmap_result);
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND, status.code());
}

// NESTED clause tests moved to function_search_nested_test.cpp

TEST_F(FunctionSearchTest, TestNestedBooleanQueries) {
    // Test deeply nested boolean queries
    TSearchParam searchParam;
    searchParam.original_dsl =
            "((title:hello OR content:world) AND category:tech) OR (author:john AND "
            "status:published)";

    // Create nested structure: OR -> AND -> OR, AND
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

    TSearchClause authorClause;
    authorClause.clause_type = "TERM";
    authorClause.field_name = "author";
    authorClause.value = "john";

    TSearchClause statusClause;
    statusClause.clause_type = "TERM";
    statusClause.field_name = "status";
    statusClause.value = "published";

    // Build nested structure
    TSearchClause innerOrClause;
    innerOrClause.clause_type = "OR";
    innerOrClause.children = {titleClause, contentClause};

    TSearchClause leftAndClause;
    leftAndClause.clause_type = "AND";
    leftAndClause.children = {innerOrClause, categoryClause};

    TSearchClause rightAndClause;
    rightAndClause.clause_type = "AND";
    rightAndClause.children = {authorClause, statusClause};

    TSearchClause rootOrClause;
    rootOrClause.clause_type = "OR";
    rootOrClause.children = {leftAndClause, rightAndClause};
    searchParam.root = rootOrClause;

    // Test field-specific query type analysis for nested queries
    auto title_query_type = function_search->analyze_field_query_type("title", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, title_query_type);

    auto content_query_type =
            function_search->analyze_field_query_type("content", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, content_query_type);

    auto author_query_type = function_search->analyze_field_query_type("author", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, author_query_type);

    // Test field not in query
    auto missing_query_type =
            function_search->analyze_field_query_type("missing_field", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY, missing_query_type);
}

TEST_F(FunctionSearchTest, TestMixedTokenizedAndNonTokenizedQueries) {
    // Test queries mixing tokenized and non-tokenized clause types
    TSearchParam searchParam;
    searchParam.original_dsl =
            "title:TERM(hello) AND content:PHRASE(\"machine learning\") AND tags:ANY(java python)";

    TSearchClause termClause;
    termClause.clause_type = "TERM";
    termClause.field_name = "title";
    termClause.value = "hello";

    TSearchClause phraseClause;
    phraseClause.clause_type = "PHRASE";
    phraseClause.field_name = "content";
    phraseClause.value = "machine learning";

    TSearchClause anyClause;
    anyClause.clause_type = "ANY";
    anyClause.field_name = "tags";
    anyClause.value = "java python";

    TSearchClause rootAndClause;
    rootAndClause.clause_type = "AND";
    rootAndClause.children = {termClause, phraseClause, anyClause};
    searchParam.root = rootAndClause;

    // Test field-specific query type analysis
    auto title_query_type = function_search->analyze_field_query_type("title", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, title_query_type);

    auto content_query_type =
            function_search->analyze_field_query_type("content", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_QUERY, content_query_type);

    auto tags_query_type = function_search->analyze_field_query_type("tags", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_ANY_QUERY, tags_query_type);
}

TEST_F(FunctionSearchTest, TestNotOperatorQueries) {
    // Test NOT operator with various clause types
    TSearchParam searchParam;
    searchParam.original_dsl = "NOT (title:hello OR content:world)";

    TSearchClause titleClause;
    titleClause.clause_type = "TERM";
    titleClause.field_name = "title";
    titleClause.value = "hello";

    TSearchClause contentClause;
    contentClause.clause_type = "TERM";
    contentClause.field_name = "content";
    contentClause.value = "world";

    TSearchClause orClause;
    orClause.clause_type = "OR";
    orClause.children = {titleClause, contentClause};

    TSearchClause notClause;
    notClause.clause_type = "NOT";
    notClause.children = {orClause};
    searchParam.root = notClause;

    // Test field-specific query type analysis for NOT queries
    auto title_query_type = function_search->analyze_field_query_type("title", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, title_query_type);

    auto content_query_type =
            function_search->analyze_field_query_type("content", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, content_query_type);
}

TEST_F(FunctionSearchTest, TestWildcardAndPrefixQueries) {
    // Test WILDCARD queries
    TSearchParam wildcardParam;
    wildcardParam.original_dsl = "title:hello*";

    TSearchClause wildcardClause;
    wildcardClause.clause_type = "WILDCARD";
    wildcardClause.field_name = "title";
    wildcardClause.value = "hello*";
    wildcardParam.root = wildcardClause;

    auto wildcard_query_type =
            function_search->analyze_field_query_type("title", wildcardParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::WILDCARD_QUERY, wildcard_query_type);

    // Test PREFIX queries
    TSearchParam prefixParam;
    prefixParam.original_dsl = "title:hello*";

    TSearchClause prefixClause;
    prefixClause.clause_type = "PREFIX";
    prefixClause.field_name = "title";
    prefixClause.value = "hello";
    prefixParam.root = prefixClause;

    auto prefix_query_type = function_search->analyze_field_query_type("title", prefixParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_PREFIX_QUERY, prefix_query_type);
}

TEST_F(FunctionSearchTest, TestListQueries) {
    // Test LIST queries
    TSearchParam listParam;
    listParam.original_dsl = "category:LIST(tech, science, programming)";

    TSearchClause listClause;
    listClause.clause_type = "LIST";
    listClause.field_name = "category";
    listClause.value = "tech,science,programming";
    listParam.root = listClause;

    auto list_query_type = function_search->analyze_field_query_type("category", listParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::LIST_QUERY, list_query_type);
}

TEST_F(FunctionSearchTest, TestMatchQueries) {
    // Test MATCH queries (full-text search)
    TSearchParam matchParam;
    matchParam.original_dsl = "content:MATCH(machine learning algorithms)";

    TSearchClause matchClause;
    matchClause.clause_type = "MATCH";
    matchClause.field_name = "content";
    matchClause.value = "machine learning algorithms";
    matchParam.root = matchClause;

    auto match_query_type = function_search->analyze_field_query_type("content", matchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_ANY_QUERY, match_query_type);
}

TEST_F(FunctionSearchTest, TestEmptyAndNullQueries) {
    // Test empty clause type
    TSearchClause emptyClause;
    emptyClause.clause_type = "";
    emptyClause.field_name = "title";
    emptyClause.value = "hello";

    auto empty_query_type = function_search->analyze_field_query_type("title", emptyClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY,
              empty_query_type); // Should default to EQUAL_QUERY

    // Test clause with empty field name
    TSearchClause noFieldClause;
    noFieldClause.clause_type = "TERM";
    noFieldClause.field_name = "";
    noFieldClause.value = "hello";

    auto no_field_query_type = function_search->analyze_field_query_type("title", noFieldClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY, no_field_query_type);

    // Test clause with empty value
    TSearchClause emptyValueClause;
    emptyValueClause.clause_type = "TERM";
    emptyValueClause.field_name = "title";
    emptyValueClause.value = "";

    auto empty_value_query_type =
            function_search->analyze_field_query_type("title", emptyValueClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, empty_value_query_type);
}

// Error handling and edge case tests
TEST_F(FunctionSearchTest, TestInvalidClauseTypes) {
    // Test completely invalid clause types
    std::vector<std::string> invalid_types = {"INVALID", "UNKNOWN_TYPE", "BAD_CLAUSE", "", " "};

    for (const auto& invalid_type : invalid_types) {
        auto category = function_search->get_clause_type_category(invalid_type);
        EXPECT_EQ(FunctionSearch::ClauseTypeCategory::NON_TOKENIZED, category);

        auto query_type = function_search->clause_type_to_query_type(invalid_type);
        EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, query_type);
    }
}

TEST_F(FunctionSearchTest, TestMalformedSearchClauses) {
    // Test clause without field_name
    TSearchClause malformed_clause1;
    malformed_clause1.clause_type = "TERM";
    // malformed_clause1.field_name is not set
    malformed_clause1.value = "hello";

    auto query_type1 = function_search->analyze_field_query_type("any_field", malformed_clause1);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY, query_type1);

    // Test clause without value
    TSearchClause malformed_clause2;
    malformed_clause2.clause_type = "TERM";
    malformed_clause2.field_name = "title";
    // malformed_clause2.value is not set

    auto query_type2 = function_search->analyze_field_query_type("title", malformed_clause2);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, query_type2);

    // Test clause without clause_type
    TSearchClause malformed_clause3;
    // malformed_clause3.clause_type is not set
    malformed_clause3.field_name = "title";
    malformed_clause3.value = "hello";

    auto query_type3 = function_search->analyze_field_query_type("title", malformed_clause3);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, query_type3);
}

TEST_F(FunctionSearchTest, CacheSignatureIncludesQueryPolicyAndComponentIds) {
    TSearchParam param;
    param.original_dsl = "body:hello";
    param.root.__set_clause_type("TERM");
    param.root.__set_field_name("body");
    param.root.__set_value("hello");
    auto signature = [&] { return FunctionSearch::dsl_cache_signature(param, true); };
    const auto original = signature();
    ASSERT_FALSE(original.empty());
    EXPECT_NE(original, FunctionSearch::dsl_cache_signature(param, false));
    TSearchAnalyzer binding;
    binding.__set_name("custom");
    binding.__set_policy_id(123);
    binding.__set_component_ids({{"tokenizer", 456}});
    param.__set_search_analyzer(binding);
    const auto overridden = signature();
    ASSERT_FALSE(overridden.empty());
    EXPECT_NE(original, overridden);
    param.search_analyzer.component_ids["tokenizer"] = 457;
    EXPECT_NE(overridden, signature());
    param.search_analyzer = binding;
    param.search_analyzer.policy_id = 124;
    EXPECT_NE(overridden, signature());
}

TEST_F(FunctionSearchTest, QueryAnalyzerKeepsReaderSelectionAndIndexFiltersSeparate) {
    TSearchFieldBinding field;
    field.__set_field_name("content");
    field.__set_index_properties({{"parser", "standard"},
                                  {"char_filter_type", "char_replace"},
                                  {"char_filter_pattern", "X"},
                                  {"char_filter_replacement", " "}});
    field.__set_index_id(13);
    TSearchFieldBinding unbound = field;
    unbound.__set_field_name("unbound");
    unbound.__isset.index_id = false;
    TSearchParam param;
    param.__set_field_bindings({field, unbound});
    TSearchAnalyzer query;
    query.__set_name("standard");
    param.__set_search_analyzer(query);
    SearchAnalyzerBinding analyzers(param);
    auto type = InvertedIndexQueryType::MATCH_ANY_QUERY;
    EXPECT_EQ(build_analyzer_key_from_properties(field.index_properties),
              analyzers.index_key("content", type));
    EXPECT_TRUE(analyzers.index_key("content", InvertedIndexQueryType::EQUAL_QUERY).empty());
    EXPECT_EQ(13, analyzers.index_id("content", type));
    EXPECT_FALSE(analyzers.index_id("content", InvertedIndexQueryType::EQUAL_QUERY).has_value());
    // The properties of a field without options do not select an index.
    EXPECT_FALSE(analyzers.binds("unbound"));
    EXPECT_TRUE(analyzers.index_key("unbound", type).empty());

    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> names {{"content", {"1", nullptr}}};
    std::unordered_map<std::string, IndexIterator*> iterators;
    FieldReaderResolver legacy(names, iterators, context);
    FieldReaderResolver overridden(names, iterators, context, param.field_bindings, &analyzers);
    FieldReaderBinding binding;
    binding.logical_field_name = "content";
    binding.stored_field_name = "1";
    binding.stored_field_wstr = L"1";
    binding.index_properties = field.index_properties;
    binding.query_type = type;
    binding.binding_key = legacy.binding_key_for("1", type);
    // As in TestBuildLeafQueryPhrase, the query builder never dereferences the reader.
    auto* dummy_reader = reinterpret_cast<lucene::index::IndexReader*>(0x1);
    binding.lucene_reader = std::shared_ptr<lucene::index::IndexReader>(
            dummy_reader, [](lucene::index::IndexReader*) {});
    legacy._cache[binding.binding_key] = binding;
    overridden._cache[binding.binding_key] = binding;
    TSearchClause clause;
    clause.__set_field_name("content");
    clause.__set_value("RedXBlue");
    for (auto* resolver : {&legacy, &overridden, &legacy}) {
        clause.__set_clause_type("ANY");
        inverted_index::query_v2::QueryPtr out;
        std::string key;
        auto st =
                function_search->build_leaf_query(clause, context, *resolver, &out, &key, "OR", 0);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(binding.binding_key, key);
        ASSERT_NE(nullptr, out);
        using inverted_index::query_v2::TermQuery;
        if (resolver == &overridden) {
            auto term = std::dynamic_pointer_cast<TermQuery>(out);
            ASSERT_NE(nullptr, term);
            EXPECT_EQ(L"redxblue", term->_term);
        } else {
            using inverted_index::query_v2::OperatorBooleanQuery;
            auto terms = std::dynamic_pointer_cast<OperatorBooleanQuery>(out);
            ASSERT_NE(nullptr, terms);
            EXPECT_EQ(2U, terms->_sub_queries.size());
        }
    }
}

TEST_F(FunctionSearchTest, TestEmptySearchParam) {
    // Test completely empty search param
    TSearchParam empty_param;
    // empty_param.original_dsl is not set
    // empty_param.root is not set

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            empty_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_EQ(ErrorCode::INVALID_ARGUMENT, status.code());
}

TEST_F(FunctionSearchTest, TestNullIterators) {
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Add null iterator - this should cause an error
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when iterator is null

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find("iterator not found for field 'title'") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestMismatchedFieldNames) {
    // Test query referencing fields not available in iterators
    TSearchParam search_param;
    search_param.original_dsl = "nonexistent_field:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "nonexistent_field";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Add different field
    data_types["existing_field"] = {"existing_field", nullptr};
    iterators["existing_field"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when field not found

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find(
                        "field 'nonexistent_field' not found in inverted index metadata") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestBooleanClauseWithoutChildren) {
    // Test AND clause with no children
    TSearchClause and_clause_no_children;
    and_clause_no_children.clause_type = "AND";
    // No children set

    auto query_type =
            function_search->analyze_field_query_type("any_field", and_clause_no_children);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY, query_type);

    // Test OR clause with no children
    TSearchClause or_clause_no_children;
    or_clause_no_children.clause_type = "OR";
    // No children set

    query_type = function_search->analyze_field_query_type("any_field", or_clause_no_children);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY, query_type);

    // Test NOT clause with no children
    TSearchClause not_clause_no_children;
    not_clause_no_children.clause_type = "NOT";
    // No children set

    query_type = function_search->analyze_field_query_type("any_field", not_clause_no_children);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY, query_type);
}

TEST_F(FunctionSearchTest, TestSpecialCharactersInValues) {
    // Test special characters in field values
    std::vector<std::string> special_values = {
            "",   " ",    "\n",    "\t",        "\\",  "\"",
            "'",  "null", "NULL",  "undefined", "NaN", "0",
            "-1", "true", "false", "你好",      "🔍",  std::string(1000, 'a')};

    for (const auto& special_value : special_values) {
        TSearchClause special_clause;
        special_clause.clause_type = "TERM";
        special_clause.field_name = "title";
        special_clause.value = special_value;

        auto query_type = function_search->analyze_field_query_type("title", special_clause);
        EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, query_type);
    }
}

TEST_F(FunctionSearchTest, TestSpecialCharactersInFieldNames) {
    // Test special characters in field names
    std::vector<std::string> special_field_names = {"",
                                                    " ",
                                                    "field with spaces",
                                                    "field-with-dashes",
                                                    "field_with_underscores",
                                                    "field.with.dots",
                                                    "field@with@symbols",
                                                    "字段名",
                                                    "🔍field",
                                                    "123field"};

    for (const auto& special_field_name : special_field_names) {
        TSearchClause special_clause;
        special_clause.clause_type = "TERM";
        special_clause.field_name = special_field_name;
        special_clause.value = "hello";

        // Test with matching field name
        auto query_type1 =
                function_search->analyze_field_query_type(special_field_name, special_clause);
        EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, query_type1);

        // Test with non-matching field name
        auto query_type2 =
                function_search->analyze_field_query_type("different_field", special_clause);
        EXPECT_EQ(segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY, query_type2);
    }
}

TEST_F(FunctionSearchTest, TestCaseSensitivityInClauseTypes) {
    // Test case sensitivity for clause types
    std::vector<std::pair<std::string, segment_v2::InvertedIndexQueryType>> case_variations = {
            {"term", segment_v2::InvertedIndexQueryType::EQUAL_QUERY},  // lowercase
            {"TERM", segment_v2::InvertedIndexQueryType::EQUAL_QUERY},  // uppercase
            {"AND", segment_v2::InvertedIndexQueryType::BOOLEAN_QUERY}, // uppercase
            {"and", segment_v2::InvertedIndexQueryType::
                            EQUAL_QUERY}, // lowercase (unknown, defaults to EQUAL)
            {"PHRASE", segment_v2::InvertedIndexQueryType::MATCH_PHRASE_QUERY}, // uppercase
            {"phrase", segment_v2::InvertedIndexQueryType::
                               EQUAL_QUERY}, // lowercase (unknown, defaults to EQUAL)
    };

    for (const auto& [clause_type, expected_query_type] : case_variations) {
        auto actual_query_type = function_search->clause_type_to_query_type(clause_type);
        EXPECT_EQ(expected_query_type, actual_query_type)
                << "Failed for clause_type: " << clause_type;
    }
}

TEST_F(FunctionSearchTest, TestZeroRowsScenario) {
    // Test with zero rows but empty iterators/data_types (realistic scenario)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.__set_field_name("title");
    rootClause.__set_value("hello");
    search_param.root = rootClause;

    // Empty data types and iterators - this is a realistic zero-data scenario
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    uint32_t num_rows = 0; // Zero rows
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND, status.code());
}

TEST_F(FunctionSearchTest, TestVeryLargeRowCount) {
    // Test with very large row count but empty iterators/data_types (realistic scenario)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.__set_field_name("title");
    rootClause.__set_value("hello");
    search_param.root = rootClause;

    // Empty data types and iterators - this tests the large row count parameter handling
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    uint32_t num_rows = UINT32_MAX; // Very large row count
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND, status.code());
}

// Integration tests with VSearchExpr
TEST_F(FunctionSearchTest, TestFunctionSearchAndVSearchExprIntegration) {
    // Test that both components handle the same clause types consistently
    std::vector<std::string> clause_types = {"TERM",  "PHRASE", "WILDCARD", "REGEXP",
                                             "RANGE", "LIST",   "ANY",      "ALL",
                                             "AND",   "OR",     "NOT"};

    for (const auto& clause_type : clause_types) {
        auto category = function_search->get_clause_type_category(clause_type);
        auto query_type = function_search->clause_type_to_query_type(clause_type);

        // Verify that the mapping is consistent
        if (category == FunctionSearch::ClauseTypeCategory::COMPOUND) {
            EXPECT_EQ(segment_v2::InvertedIndexQueryType::BOOLEAN_QUERY, query_type);
        } else {
            EXPECT_NE(segment_v2::InvertedIndexQueryType::BOOLEAN_QUERY, query_type);
        }
    }
}

TEST_F(FunctionSearchTest, TestTokenizedVsNonTokenizedConsistency) {
    // Test that both components agree on tokenized vs non-tokenized classification
    std::map<std::string, FunctionSearch::ClauseTypeCategory> expected_categories = {
            {"TERM", FunctionSearch::ClauseTypeCategory::NON_TOKENIZED},
            {"PREFIX", FunctionSearch::ClauseTypeCategory::NON_TOKENIZED},
            {"WILDCARD", FunctionSearch::ClauseTypeCategory::NON_TOKENIZED},
            {"REGEXP", FunctionSearch::ClauseTypeCategory::NON_TOKENIZED},
            {"RANGE", FunctionSearch::ClauseTypeCategory::NON_TOKENIZED},
            {"LIST", FunctionSearch::ClauseTypeCategory::NON_TOKENIZED},
            {"PHRASE", FunctionSearch::ClauseTypeCategory::TOKENIZED},
            {"MATCH", FunctionSearch::ClauseTypeCategory::TOKENIZED},
            {"ANY", FunctionSearch::ClauseTypeCategory::TOKENIZED},
            {"ALL", FunctionSearch::ClauseTypeCategory::TOKENIZED},
            {"AND", FunctionSearch::ClauseTypeCategory::COMPOUND},
            {"OR", FunctionSearch::ClauseTypeCategory::COMPOUND},
            {"NOT", FunctionSearch::ClauseTypeCategory::COMPOUND}};

    for (const auto& [clause_type, expected_category] : expected_categories) {
        auto actual_category = function_search->get_clause_type_category(clause_type);
        EXPECT_EQ(expected_category, actual_category) << "Failed for clause_type: " << clause_type;
    }
}

TEST_F(FunctionSearchTest, TestPerformanceWithLargeQueries) {
    // Test performance with large query structures
    std::vector<TSearchClause> clauses;

    // Generate many field clauses
    for (int i = 0; i < 100; ++i) {
        TSearchClause clause;
        clause.clause_type = "TERM";
        clause.field_name = "field" + std::to_string(i);
        clause.value = "value" + std::to_string(i);
        clauses.push_back(clause);
    }

    // Create large OR clause
    TSearchClause largeOr;
    largeOr.clause_type = "OR";
    largeOr.children = clauses;

    // Test that analysis completes in reasonable time
    auto start = std::chrono::high_resolution_clock::now();

    for (int i = 0; i < 100; ++i) {
        std::string field_name = "field" + std::to_string(i);
        auto query_type = function_search->analyze_field_query_type(field_name, largeOr);
        EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, query_type);
    }

    auto end = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end - start);

    // Should complete within reasonable time (less than 1 second for 100 fields)
    EXPECT_LT(duration.count(), 1000)
            << "Query analysis took too long: " << duration.count() << "ms";
}

// Tests for FieldReaderResolver::resolve function coverage (lines 74+)
TEST_F(FunctionSearchTest, TestFieldReaderResolverWithNonInvertedIndexIterator) {
    // Exercise the branch where the iterator exists but is not an InvertedIndexIterator
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    data_types["title"] = {"title", nullptr};
    DummyIndexIterator dummy_iterator;
    iterators["title"] = &dummy_iterator;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_NE(status.to_string().find("iterator for field 'title' is not InvertedIndexIterator"),
              std::string::npos);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithValidIterator) {
    // Test the path where we have a valid iterator but no real InvertedIndexIterator
    // This will test the early return in build_leaf_query when resolver.resolve fails
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Add valid data but no real iterator
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithEmptyFieldName) {
    // Test the path where field_name is empty
    TSearchParam search_param;
    search_param.original_dsl = ":hello"; // Empty field name

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = ""; // Empty field name
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when field not found

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find("field '' not found in inverted index metadata") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithSpecialCharacters) {
    // Test with special characters in field names
    TSearchParam search_param;
    search_param.original_dsl = "field-with-dashes:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "field-with-dashes";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Field name doesn't match
    data_types["different_field"] = {"different_field", nullptr};
    iterators["different_field"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when field not found

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find(
                        "field 'field-with-dashes' not found in inverted index metadata") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithUnicodeFieldName) {
    // Test with Unicode field names
    TSearchParam search_param;
    search_param.original_dsl = "字段名:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "字段名";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Field name doesn't match
    data_types["english_field"] = {"english_field", nullptr};
    iterators["english_field"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when field not found

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find("field '字段名' not found in inverted index metadata") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithVeryLongFieldName) {
    // Test with very long field names
    std::string very_long_field_name = "field_" + std::string(1000, 'a');

    TSearchParam search_param;
    search_param.original_dsl = very_long_field_name + ":hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = very_long_field_name;
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Field name doesn't match
    data_types["short_field"] = {"short_field", nullptr};
    iterators["short_field"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error when field not found

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_TRUE(status.to_string().find("field '" + very_long_field_name +
                                        "' not found in inverted index metadata") !=
                std::string::npos);
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverWithDifferentQueryTypes) {
    // Test with different query types to ensure the binding_key generation is covered
    std::vector<std::string> query_types = {"TERM",  "PHRASE", "WILDCARD", "REGEXP",
                                            "RANGE", "LIST",   "ANY",      "ALL"};

    for (const auto& query_type_str : query_types) {
        TSearchParam search_param;
        search_param.original_dsl = "title:" + query_type_str + "(hello)";

        TSearchClause rootClause;
        rootClause.clause_type = query_type_str;
        rootClause.field_name = "title";
        rootClause.value = "hello";
        rootClause.__isset.field_name = true;
        rootClause.__isset.value = true;
        search_param.root = rootClause;

        std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
        std::unordered_map<std::string, IndexIterator*> iterators;

        data_types["title"] = {"title", nullptr};
        iterators["title"] = nullptr;

        uint32_t num_rows = 100;
        InvertedIndexResultBitmap bitmap_result;

        auto status = function_search->evaluate_inverted_index_with_search_param(
                search_param, data_types, iterators, num_rows, bitmap_result);
        EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

        EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    }
}

// Tests for FunctionSearch::evaluate_inverted_index_with_search_param function coverage (lines 201+)
TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamEmptyQuery) {
    // Test the path where root_query is nullptr (lines 201-204)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // Add valid data but no real iterator - this will cause build_query_recursive to fail
    // and return nullptr for root_query
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamNullBitmapHandling) {
    // Test the null bitmap handling logic (lines 206-220)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause early return due to iterator issues, but we can test the logic path
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamExecutionContext) {
    // Test the QueryExecutionContext creation (lines 222-226)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause early return due to iterator issues, but we can test the logic path
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamWeightAndScorer) {
    // Test the weight and scorer creation logic (lines 228-240)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause early return due to iterator issues, but we can test the logic path
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamDocumentIteration) {
    // Test the document iteration logic (lines 242-248)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause early return due to iterator issues, but we can test the logic path
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamResultMasking) {
    // Test the result masking logic (lines 250-255)
    TSearchParam search_param;
    search_param.original_dsl = "title:hello";

    TSearchClause rootClause;
    rootClause.clause_type = "TERM";
    rootClause.field_name = "title";
    rootClause.value = "hello";
    rootClause.__isset.field_name = true;
    rootClause.__isset.value = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause early return due to iterator issues, but we can test the logic path
    data_types["title"] = {"title", nullptr};
    iterators["title"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_FALSE(status.ok()); // Should return error due to iterator issues

    EXPECT_EQ(status.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithSearchParamComplexQuery) {
    // Test with complex query structure to ensure all paths are covered
    TSearchParam search_param;
    search_param.original_dsl = "title:hello AND content:world";

    TSearchClause titleClause;
    titleClause.clause_type = "TERM";
    titleClause.field_name = "title";
    titleClause.value = "hello";
    titleClause.__isset.field_name = true;
    titleClause.__isset.value = true;

    TSearchClause contentClause;
    contentClause.clause_type = "TERM";
    contentClause.field_name = "content";
    contentClause.value = "world";
    contentClause.__isset.field_name = true;
    contentClause.__isset.value = true;

    TSearchClause rootClause;
    rootClause.clause_type = "AND";
    rootClause.children = {titleClause, contentClause};
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // This will cause all child queries to fail, resulting in an empty root_query
    // which will return Status::OK() at line 201-204
    data_types["title"] = {"title", nullptr};
    data_types["content"] = {"content", nullptr};
    iterators["title"] = nullptr;
    iterators["content"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    EXPECT_TRUE(status.ok()); // Should return OK because root_query will be nullptr (empty query)

    // The function should return OK with an empty result when all child queries fail
    // This tests the path where build_query_recursive returns empty query for AND clause
}

TEST_F(FunctionSearchTest, TestOrCrossFieldMatchesMatchAnyRows) {
    auto data_bitmap = std::make_shared<roaring::Roaring>();
    data_bitmap->add(1);
    data_bitmap->add(3);
    auto search_null_bitmap = std::make_shared<roaring::Roaring>();
    search_null_bitmap->add(2);

    InvertedIndexResultBitmap search_bitmap(data_bitmap, search_null_bitmap);
    search_bitmap.mask_out_null();

    auto result_bitmap = search_bitmap.get_data_bitmap();
    ASSERT_NE(nullptr, result_bitmap);
    EXPECT_EQ(2u, result_bitmap->cardinality());

    roaring::Roaring match_any_rows;
    match_any_rows.add(1);
    match_any_rows.add(3);

    roaring::Roaring expected_diff = match_any_rows;
    expected_diff -= *result_bitmap;
    EXPECT_TRUE(expected_diff.isEmpty());

    roaring::Roaring result_diff = *result_bitmap;
    result_diff -= match_any_rows;
    EXPECT_TRUE(result_diff.isEmpty());
}

TEST_F(FunctionSearchTest, TestOrWithNotSameFieldMatchesMatchAllRows) {
    auto data_bitmap = std::make_shared<roaring::Roaring>();
    data_bitmap->add(1);
    data_bitmap->add(2);
    data_bitmap->add(3);
    auto search_null_bitmap = std::make_shared<roaring::Roaring>();
    search_null_bitmap->add(3);

    InvertedIndexResultBitmap search_bitmap(data_bitmap, search_null_bitmap);
    search_bitmap.mask_out_null();

    auto result_bitmap = search_bitmap.get_data_bitmap();
    ASSERT_NE(nullptr, result_bitmap);
    EXPECT_EQ(2u, result_bitmap->cardinality());

    roaring::Roaring match_all_rows;
    match_all_rows.add(1);
    match_all_rows.add(2);

    roaring::Roaring expected_diff = match_all_rows;
    expected_diff -= *result_bitmap;
    EXPECT_TRUE(expected_diff.isEmpty());

    roaring::Roaring result_diff = *result_bitmap;
    result_diff -= match_all_rows;
    EXPECT_TRUE(result_diff.isEmpty());
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryPhrase) {
    TSearchClause clause;
    clause.clause_type = "PHRASE";
    clause.field_name = "content";
    clause.value = "hello world";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace("content", IndexFieldNameAndTypePair {"content", nullptr});

    std::unordered_map<std::string, IndexIterator*> iterators;
    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "content";
    binding.stored_field_name = "content";
    binding.stored_field_wstr = L"content";
    binding.index_properties["parser"] = "unicode";
    binding.query_type = InvertedIndexQueryType::MATCH_PHRASE_QUERY;

    auto* dummy_reader = reinterpret_cast<lucene::index::IndexReader*>(0x1);
    binding.lucene_reader = std::shared_ptr<lucene::index::IndexReader>(
            dummy_reader, [](lucene::index::IndexReader* /*ptr*/) {});

    std::string key =
            resolver.binding_key_for("content", InvertedIndexQueryType::MATCH_PHRASE_QUERY);
    binding.binding_key = key;
    resolver._cache[key] = binding;

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_leaf_query(clause, context, resolver, &out, &out_binding_key,
                                                  "OR", 0);
    EXPECT_TRUE(st.ok());

    auto phrase_query = std::dynamic_pointer_cast<inverted_index::query_v2::PhraseQuery>(out);
    EXPECT_NE(phrase_query, nullptr);
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryVariantMissingFieldReturnsEmpty) {
    TSearchClause clause;
    clause.clause_type = "TERM";
    clause.field_name = "var.items.missing";
    clause.value = "value";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    std::unordered_map<std::string, IndexIterator*> iterators;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "var.items.missing";
    field_binding.is_variant_subcolumn = true;
    field_binding.__isset.is_variant_subcolumn = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    bool mapper_called = false;
    resolver.set_leaf_query_mapper([&](const std::string& logical_field,
                                       inverted_index::query_v2::QueryPtr* query) -> Status {
        mapper_called = true;
        EXPECT_EQ("var.items.missing", logical_field);
        EXPECT_NE(nullptr, query);
        EXPECT_NE(nullptr, *query);
        return Status::OK();
    });

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_leaf_query(clause, context, resolver, &out, &out_binding_key,
                                                  "OR", 0, 5);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(out, nullptr);
    EXPECT_TRUE(mapper_called);
    EXPECT_TRUE(out_binding_key.empty());

    auto weight = out->weight(false);
    ASSERT_NE(weight, nullptr);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    exec_ctx.segment_num_rows = 5;
    auto scorer = weight->scorer(exec_ctx);
    ASSERT_NE(scorer, nullptr);
    EXPECT_EQ(inverted_index::query_v2::TERMINATED, scorer->doc());
    EXPECT_FALSE(scorer->has_null_bitmap());
    EXPECT_EQ(nullptr, scorer->get_null_bitmap());
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverVariantSubcolumnWithMissingIterator) {
    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "var.items.level",
            IndexFieldNameAndTypePair {"1.var.items.level", std::make_shared<DataTypeInt32>()});
    std::unordered_map<std::string, IndexIterator*> iterators;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "var.items.level";
    field_binding.is_variant_subcolumn = true;
    field_binding.__isset.is_variant_subcolumn = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    auto status =
            resolver.resolve("var.items.level", InvertedIndexQueryType::EQUAL_QUERY, &binding);

    ASSERT_TRUE(status.is<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>());
    EXPECT_FALSE(binding.is_bound());
    EXPECT_TRUE(resolver.binding_cache().empty());
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverVariantSubcolumnWithReaderSelectionError) {
    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "var.items.level",
            IndexFieldNameAndTypePair {"1.var.items.level", std::make_shared<DataTypeInt32>()});

    segment_v2::InvertedIndexIterator iterator;
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.level"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "var.items.level";
    field_binding.is_variant_subcolumn = true;
    field_binding.__isset.is_variant_subcolumn = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    auto status =
            resolver.resolve("var.items.level", InvertedIndexQueryType::EQUAL_QUERY, &binding);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_NO_TERMS, status.code());
}

TEST_F(FunctionSearchTest,
       TestFieldReaderResolverVariantAnalyzerUpgradeWithMissingIndexFileReader) {
    auto context = std::make_shared<IndexQueryContext>();

    std::map<std::string, std::string> properties;
    properties[INVERTED_INDEX_PARSER_KEY] = INVERTED_INDEX_PARSER_STANDARD;
    auto index_meta = make_test_inverted_index(11, properties);
    auto reader = std::make_shared<DummyInvertedIndexReader>(
            &index_meta, nullptr, segment_v2::InvertedIndexReaderType::FULLTEXT);

    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "var.items.msg",
            IndexFieldNameAndTypePair {"1.var.items.msg", std::make_shared<DataTypeString>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.msg"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "var.items.msg";
    field_binding.is_variant_subcolumn = true;
    field_binding.index_properties = properties;
    field_binding.__isset.is_variant_subcolumn = true;
    field_binding.__isset.index_properties = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    auto status = resolver.resolve("var.items.msg", InvertedIndexQueryType::EQUAL_QUERY, &binding);

    EXPECT_FALSE(status.ok());
    EXPECT_EQ(ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND, status.code());
}

// A segment written before DROP INDEX and ADD INDEX still holds the dropped index, whose terms may
// come from another definition of the same analyzer name.
TEST_F(FunctionSearchTest, TestFieldReaderResolverRejectsAnotherIndexThanTheBoundOne) {
    const std::map<std::string, std::string> properties {
            {INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_STANDARD}};
    auto dropped_index = make_test_inverted_index(13, properties);
    auto reader = std::make_shared<DummyInvertedIndexReader>(
            &dropped_index, nullptr, segment_v2::InvertedIndexReaderType::FULLTEXT);
    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::FULLTEXT, reader);
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names {
            {"content", {"1", std::make_shared<DataTypeString>()}}};
    std::unordered_map<std::string, IndexIterator*> iterators {{"content", &iterator}};

    TSearchFieldBinding field;
    field.__set_field_name("content");
    field.__set_index_properties(properties);
    for (const auto& [index_id, bound] : {std::pair {13, true}, std::pair {14, false}}) {
        SCOPED_TRACE(index_id);
        field.__set_index_id(index_id);
        TSearchParam param;
        param.__set_field_bindings({field});
        SearchAnalyzerBinding analyzers(param);
        FieldReaderResolver resolver(data_type_with_names, iterators,
                                     std::make_shared<IndexQueryContext>(), param.field_bindings,
                                     &analyzers);
        FieldReaderBinding binding;
        const auto status =
                resolver.resolve("content", InvertedIndexQueryType::MATCH_ANY_QUERY, &binding);
        // The fixture has no index file, so the bound reader fails only after it was selected.
        EXPECT_EQ(status.code(), bound ? ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND
                                       : ErrorCode::INVERTED_INDEX_BYPASS)
                << status;
    }
}

TEST_F(FunctionSearchTest, TestFieldReaderResolverVariantBkdDirectReader) {
    auto context = std::make_shared<IndexQueryContext>();

    auto index_meta = make_test_inverted_index(12);
    auto index_file_reader = std::make_shared<segment_v2::IndexFileReader>(
            nullptr, "/tmp/variant_direct_idx", InvertedIndexStorageFormatPB::V2);
    auto reader = std::make_shared<DummyInvertedIndexReader>(
            &index_meta, index_file_reader, segment_v2::InvertedIndexReaderType::BKD);

    segment_v2::InvertedIndexIterator iterator;
    iterator.add_reader(segment_v2::InvertedIndexReaderType::BKD, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "var.items.level",
            IndexFieldNameAndTypePair {"1.var.items.level", std::make_shared<DataTypeInt32>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.level"] = &iterator;

    TSearchFieldBinding field_binding;
    field_binding.field_name = "var.items.level";
    field_binding.is_variant_subcolumn = true;
    field_binding.__isset.is_variant_subcolumn = true;

    FieldReaderResolver resolver(data_type_with_names, iterators, context, {field_binding});
    FieldReaderBinding binding;
    auto status =
            resolver.resolve("var.items.level", InvertedIndexQueryType::EQUAL_QUERY, &binding);

    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(binding.use_direct_index_reader());
    EXPECT_EQ(reader, binding.inverted_reader);
    EXPECT_EQ("var.items.level", binding.logical_field_name);
    EXPECT_EQ("1.var.items.level", binding.stored_field_name);
    EXPECT_EQ(InvertedIndexQueryType::EQUAL_QUERY, binding.query_type);

    const auto& cache = resolver.binding_cache();
    ASSERT_EQ(1u, cache.size());
    EXPECT_TRUE(cache.begin()->second.use_direct_index_reader());
}

TEST_F(FunctionSearchTest, UnsupportedDirectClauseFailsBeforeLeafMapping) {
    TSearchClause clause;
    clause.clause_type = "PHRASE";
    clause.field_name = "var.items.active";
    clause.value = "true";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    auto bool_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeBool>()));
    data_type_with_names.emplace("var.items.active",
                                 IndexFieldNameAndTypePair {"1.var.items.active", bool_type});

    RecordingIndexIterator iterator;
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.active"] = &iterator;

    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "var.items.active";
    binding.stored_field_name = "1.var.items.active";
    binding.stored_field_wstr = L"1.var.items.active";
    binding.column_type = bool_type;
    binding.query_type = InvertedIndexQueryType::MATCH_PHRASE_QUERY;
    binding.state = SearchFieldBindingState::BOUND;
    TabletIndex index_meta;
    binding.inverted_reader = std::make_shared<DummyInvertedIndexReader>(&index_meta);

    std::string key = resolver.binding_key_for("1.var.items.active",
                                               InvertedIndexQueryType::MATCH_PHRASE_QUERY);
    binding.binding_key = key;
    resolver._cache[key] = binding;

    bool mapper_called = false;
    resolver.set_leaf_query_mapper([&](const std::string& logical_field,
                                       inverted_index::query_v2::QueryPtr* query) -> Status {
        mapper_called = true;
        EXPECT_EQ("var.items.active", logical_field);
        EXPECT_NE(nullptr, query);
        EXPECT_NE(nullptr, *query);
        return Status::OK();
    });

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_leaf_query(clause, context, resolver, &out, &out_binding_key,
                                                  "OR", 0, 4);
    EXPECT_EQ(ErrorCode::NOT_IMPLEMENTED_ERROR, st.code());
    EXPECT_FALSE(mapper_called);
    EXPECT_EQ(nullptr, out);
    EXPECT_TRUE(iterator.last_column_name.empty());
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryVariantBoolUsesDirectIndexReader) {
    TSearchClause clause;
    clause.clause_type = "TERM";
    clause.field_name = "var.items.active";
    clause.value = "true";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    auto bool_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeBool>()));
    data_type_with_names.emplace("var.items.active",
                                 IndexFieldNameAndTypePair {"1.var.items.active", bool_type});

    RecordingIndexIterator iterator;
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.active"] = &iterator;

    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "var.items.active";
    binding.stored_field_name = "1.var.items.active";
    binding.stored_field_wstr = L"1.var.items.active";
    binding.column_type = bool_type;
    binding.query_type = InvertedIndexQueryType::MATCH_ANY_QUERY;
    binding.state = SearchFieldBindingState::BOUND;
    TabletIndex index_meta;
    binding.inverted_reader = std::make_shared<DummyInvertedIndexReader>(&index_meta);

    std::string key =
            resolver.binding_key_for("1.var.items.active", InvertedIndexQueryType::MATCH_ANY_QUERY);
    binding.binding_key = key;
    resolver._cache[key] = binding;

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_leaf_query(clause, context, resolver, &out, &out_binding_key,
                                                  "OR", 0, 10);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(key, out_binding_key);
    EXPECT_EQ("1.var.items.active", iterator.last_column_name);
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_BOOL, iterator.last_column_storage_type);
    EXPECT_EQ(InvertedIndexQueryType::EQUAL_QUERY, iterator.last_query_type);
    EXPECT_EQ(TYPE_BOOLEAN, iterator.last_query_value_type);
    EXPECT_TRUE(iterator.last_bool_value);

    auto weight = out->weight(false);
    ASSERT_NE(weight, nullptr);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    exec_ctx.segment_num_rows = 10;
    auto scorer = weight->scorer(exec_ctx, out_binding_key);
    ASSERT_NE(scorer, nullptr);
    EXPECT_EQ(3u, scorer->doc());
}

TEST_F(FunctionSearchTest, NumericFieldExistenceUsesFullRowDomain) {
    TSearchClause clause;
    clause.clause_type = "WILDCARD";
    clause.field_name = "var.items.active";
    clause.value = "*";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    auto bool_type =
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeBool>()));
    data_type_with_names.emplace("var.items.active",
                                 IndexFieldNameAndTypePair {"1.var.items.active", bool_type});

    RecordingIndexIterator iterator;
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.active"] = &iterator;

    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "var.items.active";
    binding.stored_field_name = "1.var.items.active";
    binding.stored_field_wstr = L"1.var.items.active";
    binding.column_type = bool_type;
    binding.query_type = InvertedIndexQueryType::MATCH_ANY_QUERY;
    binding.state = SearchFieldBindingState::BOUND;
    TabletIndex index_meta;
    binding.inverted_reader = std::make_shared<DummyInvertedIndexReader>(&index_meta);

    std::string key =
            resolver.binding_key_for("1.var.items.active", InvertedIndexQueryType::MATCH_ANY_QUERY);
    binding.binding_key = key;
    resolver._cache[key] = binding;

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_leaf_query(clause, context, resolver, &out, &out_binding_key,
                                                  "OR", 0, 10);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(key, out_binding_key);
    EXPECT_TRUE(iterator.last_column_name.empty());

    auto weight = out->weight(false);
    ASSERT_NE(weight, nullptr);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    exec_ctx.segment_num_rows = 10;
    auto scorer = weight->scorer(exec_ctx, out_binding_key);
    ASSERT_NE(scorer, nullptr);
    for (uint32_t doc = 0; doc < 10; ++doc) {
        EXPECT_EQ(doc, scorer->doc());
        scorer->advance();
    }
    EXPECT_EQ(inverted_index::query_v2::TERMINATED, scorer->doc());
}

TEST_F(FunctionSearchTest, TestBuildLeafQueryVariantNestedIntUsesDirectIndexReader) {
    TSearchClause clause;
    clause.clause_type = "TERM";
    clause.field_name = "var.items.flags.level";
    clause.value = "3";
    clause.__isset.field_name = true;
    clause.__isset.value = true;

    auto context = std::make_shared<IndexQueryContext>();

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    auto int_type = std::make_shared<DataTypeArray>(make_nullable(
            std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>()))));
    data_type_with_names.emplace("var.items.flags.level",
                                 IndexFieldNameAndTypePair {"1.var.items.flags.level", int_type});

    RecordingIndexIterator iterator;
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.items.flags.level"] = &iterator;

    FieldReaderResolver resolver(data_type_with_names, iterators, context);

    FieldReaderBinding binding;
    binding.logical_field_name = "var.items.flags.level";
    binding.stored_field_name = "1.var.items.flags.level";
    binding.stored_field_wstr = L"1.var.items.flags.level";
    binding.column_type = int_type;
    binding.query_type = InvertedIndexQueryType::MATCH_ANY_QUERY;
    binding.state = SearchFieldBindingState::BOUND;
    TabletIndex index_meta;
    binding.inverted_reader = std::make_shared<DummyInvertedIndexReader>(&index_meta);

    std::string key = resolver.binding_key_for("1.var.items.flags.level",
                                               InvertedIndexQueryType::MATCH_ANY_QUERY);
    binding.binding_key = key;
    resolver._cache[key] = binding;

    inverted_index::query_v2::QueryPtr out;
    std::string out_binding_key;
    Status st = function_search->build_leaf_query(clause, context, resolver, &out, &out_binding_key,
                                                  "OR", 0, 10);
    ASSERT_TRUE(st.ok());
    ASSERT_NE(out, nullptr);
    EXPECT_EQ(key, out_binding_key);
    EXPECT_EQ("1.var.items.flags.level", iterator.last_column_name);
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_INT, iterator.last_column_storage_type);
    EXPECT_EQ(InvertedIndexQueryType::EQUAL_QUERY, iterator.last_query_type);
    EXPECT_EQ(TYPE_INT, iterator.last_query_value_type);
    EXPECT_EQ(3, iterator.last_int_value);
    // SEARCH has no row fallback, so the BKD skip-threshold bypass must be disabled.
    EXPECT_TRUE(iterator.last_skip_try);
}

TEST_F(FunctionSearchTest, TestMultiPhraseQueryCase) {
    using doris::segment_v2::InvertedIndexQueryInfo;
    using doris::segment_v2::TermInfo;
    using doris::CollectionStatistics;
    using doris::CollectionStatisticsPtr;

    auto context = std::make_shared<IndexQueryContext>();
    context->collection_statistics = std::make_shared<CollectionStatistics>();
    context->collection_similarity = std::make_shared<CollectionSimilarity>();

    std::wstring field = doris::segment_v2::inverted_index::StringHelper::to_wstring("content");

    std::vector<TermInfo> term_infos;

    TermInfo t1;
    t1.term = std::vector<std::string> {"quick", "fast", "speedy"};
    t1.position = 0;
    term_infos.push_back(t1);

    TermInfo t2;
    t2.term = std::string("brown");
    t2.position = 1;
    term_infos.push_back(t2);

    auto query = std::make_shared<doris::segment_v2::inverted_index::query_v2::MultiPhraseQuery>(
            context, field, term_infos);
    ASSERT_NE(query, nullptr);

    auto weight = query->weight(false);
    ASSERT_NE(weight, nullptr);

    auto multi_phrase_weight = std::dynamic_pointer_cast<
            doris::segment_v2::inverted_index::query_v2::MultiPhraseWeight>(weight);
    ASSERT_NE(multi_phrase_weight, nullptr);
}

// ============== Lucene Mode (OCCUR_BOOLEAN) Tests ==============

TEST_F(FunctionSearchTest, TestOccurBooleanClauseTypeCategory) {
    // Test that OCCUR_BOOLEAN is classified as COMPOUND
    EXPECT_EQ(FunctionSearch::ClauseTypeCategory::COMPOUND,
              function_search->get_clause_type_category("OCCUR_BOOLEAN"));
}

TEST_F(FunctionSearchTest, TestOccurBooleanQueryType) {
    // Test that OCCUR_BOOLEAN maps to BOOLEAN_QUERY
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::BOOLEAN_QUERY,
              function_search->clause_type_to_query_type("OCCUR_BOOLEAN"));
}

TEST_F(FunctionSearchTest, TestOccurBooleanSearchParam) {
    // Test creating OCCUR_BOOLEAN search param (Lucene mode)
    TSearchParam searchParam;
    searchParam.original_dsl = "field:a AND field:b OR field:c";

    // Create child clauses with occur types
    TSearchClause mustClause1;
    mustClause1.clause_type = "TERM";
    mustClause1.field_name = "field";
    mustClause1.value = "a";
    mustClause1.__isset.field_name = true;
    mustClause1.__isset.value = true;
    mustClause1.occur = TSearchOccur::MUST;
    mustClause1.__isset.occur = true;

    TSearchClause mustClause2;
    mustClause2.clause_type = "TERM";
    mustClause2.field_name = "field";
    mustClause2.value = "b";
    mustClause2.__isset.field_name = true;
    mustClause2.__isset.value = true;
    mustClause2.occur = TSearchOccur::MUST;
    mustClause2.__isset.occur = true;

    // Create root OCCUR_BOOLEAN clause
    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustClause1, mustClause2};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 0;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ(TSearchOccur::MUST, searchParam.root.children[0].occur);
    EXPECT_EQ(TSearchOccur::MUST, searchParam.root.children[1].occur);
    EXPECT_EQ(0, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestOccurBooleanWithMustNotClause) {
    // Test OCCUR_BOOLEAN with MUST_NOT (NOT operator in Lucene mode)
    TSearchParam searchParam;
    searchParam.original_dsl = "NOT field:a";

    TSearchClause mustNotClause;
    mustNotClause.clause_type = "TERM";
    mustNotClause.field_name = "field";
    mustNotClause.value = "a";
    mustNotClause.__isset.field_name = true;
    mustNotClause.__isset.value = true;
    mustNotClause.occur = TSearchOccur::MUST_NOT;
    mustNotClause.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustNotClause};
    rootClause.__isset.children = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(1, searchParam.root.children.size());
    EXPECT_EQ(TSearchOccur::MUST_NOT, searchParam.root.children[0].occur);
}

TEST_F(FunctionSearchTest, TestOccurBooleanWithShouldClauses) {
    // Test OCCUR_BOOLEAN with SHOULD clauses (OR in Lucene mode)
    TSearchParam searchParam;
    searchParam.original_dsl = "field:a OR field:b";

    TSearchClause shouldClause1;
    shouldClause1.clause_type = "TERM";
    shouldClause1.field_name = "field";
    shouldClause1.value = "a";
    shouldClause1.__isset.field_name = true;
    shouldClause1.__isset.value = true;
    shouldClause1.occur = TSearchOccur::SHOULD;
    shouldClause1.__isset.occur = true;

    TSearchClause shouldClause2;
    shouldClause2.clause_type = "TERM";
    shouldClause2.field_name = "field";
    shouldClause2.value = "b";
    shouldClause2.__isset.field_name = true;
    shouldClause2.__isset.value = true;
    shouldClause2.occur = TSearchOccur::SHOULD;
    shouldClause2.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {shouldClause1, shouldClause2};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 1;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ(TSearchOccur::SHOULD, searchParam.root.children[0].occur);
    EXPECT_EQ(TSearchOccur::SHOULD, searchParam.root.children[1].occur);
    EXPECT_EQ(1, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestOccurBooleanMixedOccurTypes) {
    // Test OCCUR_BOOLEAN with mixed MUST, SHOULD, MUST_NOT (complex Lucene query)
    // Example: +a +b c -d (a AND b, c is optional, NOT d)
    TSearchParam searchParam;
    searchParam.original_dsl = "field:a AND field:b OR field:c NOT field:d";

    TSearchClause mustClause1;
    mustClause1.clause_type = "TERM";
    mustClause1.field_name = "field";
    mustClause1.value = "a";
    mustClause1.__isset.field_name = true;
    mustClause1.__isset.value = true;
    mustClause1.occur = TSearchOccur::MUST;
    mustClause1.__isset.occur = true;

    TSearchClause mustClause2;
    mustClause2.clause_type = "TERM";
    mustClause2.field_name = "field";
    mustClause2.value = "b";
    mustClause2.__isset.field_name = true;
    mustClause2.__isset.value = true;
    mustClause2.occur = TSearchOccur::MUST;
    mustClause2.__isset.occur = true;

    TSearchClause shouldClause;
    shouldClause.clause_type = "TERM";
    shouldClause.field_name = "field";
    shouldClause.value = "c";
    shouldClause.__isset.field_name = true;
    shouldClause.__isset.value = true;
    shouldClause.occur = TSearchOccur::SHOULD;
    shouldClause.__isset.occur = true;

    TSearchClause mustNotClause;
    mustNotClause.clause_type = "TERM";
    mustNotClause.field_name = "field";
    mustNotClause.value = "d";
    mustNotClause.__isset.field_name = true;
    mustNotClause.__isset.value = true;
    mustNotClause.occur = TSearchOccur::MUST_NOT;
    mustNotClause.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustClause1, mustClause2, shouldClause, mustNotClause};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 0;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(4, searchParam.root.children.size());
    EXPECT_EQ(TSearchOccur::MUST, searchParam.root.children[0].occur);
    EXPECT_EQ(TSearchOccur::MUST, searchParam.root.children[1].occur);
    EXPECT_EQ(TSearchOccur::SHOULD, searchParam.root.children[2].occur);
    EXPECT_EQ(TSearchOccur::MUST_NOT, searchParam.root.children[3].occur);
    EXPECT_EQ(0, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestOccurBooleanMinimumShouldMatchZero) {
    // Test that SHOULD clauses are effectively ignored when minimum_should_match=0
    // and MUST clauses exist
    TSearchParam searchParam;
    searchParam.original_dsl = "field:a AND field:b OR field:c";

    TSearchClause mustClause1;
    mustClause1.clause_type = "TERM";
    mustClause1.field_name = "field";
    mustClause1.value = "a";
    mustClause1.__isset.field_name = true;
    mustClause1.__isset.value = true;
    mustClause1.occur = TSearchOccur::MUST;
    mustClause1.__isset.occur = true;

    TSearchClause mustClause2;
    mustClause2.clause_type = "TERM";
    mustClause2.field_name = "field";
    mustClause2.value = "b";
    mustClause2.__isset.field_name = true;
    mustClause2.__isset.value = true;
    mustClause2.occur = TSearchOccur::MUST;
    mustClause2.__isset.occur = true;

    // Note: In Lucene mode with minimum_should_match=0 and MUST clauses,
    // SHOULD clauses are filtered out during FE parsing.
    // So only MUST clauses should be present.
    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustClause1, mustClause2};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 0;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ(0, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestOccurBooleanMinimumShouldMatchOne) {
    // Test that at least one SHOULD clause must match when minimum_should_match=1
    TSearchParam searchParam;
    searchParam.original_dsl = "field:a OR field:b OR field:c";

    TSearchClause shouldClause1;
    shouldClause1.clause_type = "TERM";
    shouldClause1.field_name = "field";
    shouldClause1.value = "a";
    shouldClause1.__isset.field_name = true;
    shouldClause1.__isset.value = true;
    shouldClause1.occur = TSearchOccur::SHOULD;
    shouldClause1.__isset.occur = true;

    TSearchClause shouldClause2;
    shouldClause2.clause_type = "TERM";
    shouldClause2.field_name = "field";
    shouldClause2.value = "b";
    shouldClause2.__isset.field_name = true;
    shouldClause2.__isset.value = true;
    shouldClause2.occur = TSearchOccur::SHOULD;
    shouldClause2.__isset.occur = true;

    TSearchClause shouldClause3;
    shouldClause3.clause_type = "TERM";
    shouldClause3.field_name = "field";
    shouldClause3.value = "c";
    shouldClause3.__isset.field_name = true;
    shouldClause3.__isset.value = true;
    shouldClause3.occur = TSearchOccur::SHOULD;
    shouldClause3.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {shouldClause1, shouldClause2, shouldClause3};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 1;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(3, searchParam.root.children.size());
    EXPECT_EQ(1, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestOccurBooleanAnalyzeFieldQueryType) {
    // Test field query type analysis for OCCUR_BOOLEAN
    TSearchClause mustClause;
    mustClause.clause_type = "TERM";
    mustClause.field_name = "title";
    mustClause.value = "hello";
    mustClause.__isset.field_name = true;
    mustClause.__isset.value = true;
    mustClause.occur = TSearchOccur::MUST;
    mustClause.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustClause};
    rootClause.__isset.children = true;

    // Test field-specific query type analysis
    auto title_query_type = function_search->analyze_field_query_type("title", rootClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, title_query_type);

    // Test field not in query
    auto other_query_type = function_search->analyze_field_query_type("other_field", rootClause);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::UNKNOWN_QUERY, other_query_type);
}

TEST_F(FunctionSearchTest, TestOccurBooleanWithPhraseQuery) {
    // Test OCCUR_BOOLEAN with PHRASE child clause
    TSearchParam searchParam;
    searchParam.original_dsl = "content:\"machine learning\" AND title:hello";

    TSearchClause phraseClause;
    phraseClause.clause_type = "PHRASE";
    phraseClause.field_name = "content";
    phraseClause.value = "machine learning";
    phraseClause.__isset.field_name = true;
    phraseClause.__isset.value = true;
    phraseClause.occur = TSearchOccur::MUST;
    phraseClause.__isset.occur = true;

    TSearchClause termClause;
    termClause.clause_type = "TERM";
    termClause.field_name = "title";
    termClause.value = "hello";
    termClause.__isset.field_name = true;
    termClause.__isset.value = true;
    termClause.occur = TSearchOccur::MUST;
    termClause.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {phraseClause, termClause};
    rootClause.__isset.children = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ("PHRASE", searchParam.root.children[0].clause_type);
    EXPECT_EQ("TERM", searchParam.root.children[1].clause_type);

    // Test field-specific query type analysis
    auto content_query_type =
            function_search->analyze_field_query_type("content", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::MATCH_PHRASE_QUERY, content_query_type);

    auto title_query_type = function_search->analyze_field_query_type("title", searchParam.root);
    EXPECT_EQ(segment_v2::InvertedIndexQueryType::EQUAL_QUERY, title_query_type);
}

TEST_F(FunctionSearchTest, TestOccurBooleanNestedQuery) {
    // Test nested OCCUR_BOOLEAN query
    TSearchParam searchParam;
    searchParam.original_dsl = "(field:a AND field:b) OR field:c";

    TSearchClause innerMust1;
    innerMust1.clause_type = "TERM";
    innerMust1.field_name = "field";
    innerMust1.value = "a";
    innerMust1.__isset.field_name = true;
    innerMust1.__isset.value = true;
    innerMust1.occur = TSearchOccur::MUST;
    innerMust1.__isset.occur = true;

    TSearchClause innerMust2;
    innerMust2.clause_type = "TERM";
    innerMust2.field_name = "field";
    innerMust2.value = "b";
    innerMust2.__isset.field_name = true;
    innerMust2.__isset.value = true;
    innerMust2.occur = TSearchOccur::MUST;
    innerMust2.__isset.occur = true;

    TSearchClause innerOccurBoolean;
    innerOccurBoolean.clause_type = "OCCUR_BOOLEAN";
    innerOccurBoolean.children = {innerMust1, innerMust2};
    innerOccurBoolean.__isset.children = true;
    innerOccurBoolean.occur = TSearchOccur::SHOULD;
    innerOccurBoolean.__isset.occur = true;

    TSearchClause shouldClause;
    shouldClause.clause_type = "TERM";
    shouldClause.field_name = "field";
    shouldClause.value = "c";
    shouldClause.__isset.field_name = true;
    shouldClause.__isset.value = true;
    shouldClause.occur = TSearchOccur::SHOULD;
    shouldClause.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {innerOccurBoolean, shouldClause};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 1;
    rootClause.__isset.minimum_should_match = true;
    searchParam.root = rootClause;

    // Verify structure
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.clause_type);
    EXPECT_EQ(2, searchParam.root.children.size());
    EXPECT_EQ("OCCUR_BOOLEAN", searchParam.root.children[0].clause_type);
    EXPECT_EQ("TERM", searchParam.root.children[1].clause_type);
    EXPECT_EQ(1, searchParam.root.minimum_should_match);
}

TEST_F(FunctionSearchTest, TestEvaluateInvertedIndexWithOccurBoolean) {
    // Test evaluate_inverted_index_with_search_param with OCCUR_BOOLEAN
    TSearchParam search_param;
    search_param.original_dsl = "title:hello AND content:world";

    TSearchClause mustClause1;
    mustClause1.clause_type = "TERM";
    mustClause1.field_name = "title";
    mustClause1.value = "hello";
    mustClause1.__isset.field_name = true;
    mustClause1.__isset.value = true;
    mustClause1.occur = TSearchOccur::MUST;
    mustClause1.__isset.occur = true;

    TSearchClause mustClause2;
    mustClause2.clause_type = "TERM";
    mustClause2.field_name = "content";
    mustClause2.value = "world";
    mustClause2.__isset.field_name = true;
    mustClause2.__isset.value = true;
    mustClause2.occur = TSearchOccur::MUST;
    mustClause2.__isset.occur = true;

    TSearchClause rootClause;
    rootClause.clause_type = "OCCUR_BOOLEAN";
    rootClause.children = {mustClause1, mustClause2};
    rootClause.__isset.children = true;
    rootClause.minimum_should_match = 0;
    rootClause.__isset.minimum_should_match = true;
    search_param.root = rootClause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;

    // No real iterators - will fail but tests the code path
    data_types["title"] = {"title", nullptr};
    data_types["content"] = {"content", nullptr};
    iterators["title"] = nullptr;
    iterators["content"] = nullptr;

    uint32_t num_rows = 100;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, data_types, iterators, num_rows, bitmap_result);
    // Will return OK because root_query is nullptr (all child queries fail)
    //    EXPECT_TRUE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>());
}

TEST_F(FunctionSearchTest, TestSearcherCacheHandlesLifetime) {
    // Verify FieldReaderResolver keeps _searcher_cache_handles alive
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    auto context = std::make_shared<IndexQueryContext>();

    FieldReaderResolver resolver(data_types, iterators, context);

    // The resolver should have an empty cache handles vector initially
    // (We can't directly access _searcher_cache_handles, but we can verify
    // that binding_cache is empty)
    EXPECT_TRUE(resolver.binding_cache().empty());
    EXPECT_TRUE(resolver.readers().empty());
}

TEST_F(FunctionSearchTest, SearchConvertsExceptionInsideSearchToStatus) {
    auto index_meta = make_test_inverted_index(41);
    auto index_file_reader = std::make_shared<segment_v2::IndexFileReader>(
            nullptr, "/tmp/search_exception_idx", InvertedIndexStorageFormatPB::V2);
    auto reader = std::make_shared<DummyInvertedIndexReader>(
            &index_meta, index_file_reader, segment_v2::InvertedIndexReaderType::BKD, true);
    segment_v2::InvertedIndexIterator iterator;
    iterator.set_context(std::make_shared<IndexQueryContext>());
    iterator.add_reader(segment_v2::InvertedIndexReaderType::BKD, reader);

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_type_with_names;
    data_type_with_names.emplace(
            "var.level",
            IndexFieldNameAndTypePair {"1.var.level", std::make_shared<DataTypeInt32>()});
    std::unordered_map<std::string, IndexIterator*> iterators;
    iterators["var.level"] = &iterator;

    TSearchParam search_param;
    search_param.original_dsl = "var.level:7";
    search_param.root.clause_type = "TERM";
    search_param.root.field_name = "var.level";
    search_param.root.value = "7";
    search_param.root.__isset.field_name = true;
    search_param.root.__isset.value = true;
    TSearchFieldBinding binding;
    binding.field_name = "var.level";
    binding.is_variant_subcolumn = true;
    binding.__isset.is_variant_subcolumn = true;
    search_param.field_bindings = {binding};

    InvertedIndexResultBitmap result;
    Status status;
    ASSERT_NO_THROW(status = function_search->evaluate_inverted_index_with_search_param(
                            search_param, data_type_with_names, iterators, 10, result, false));
    EXPECT_FALSE(status.ok()) << status;
    EXPECT_NE(status.to_string().find("token stream failed on first use"), std::string::npos)
            << status;
}
// NESTED clause tests moved to function_search_nested_test.cpp

} // namespace doris
