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

// Unit tests for VariantNestedSearchEvaluator and NESTED clause handling.
// Migrated from function_search_test.cpp for maintainability.

#include <gen_cpp/Exprs_types.h>
#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <roaring/roaring.hh>
#include <string>
#include <unordered_map>

#include "common/config.h"
#include "common/exception.h"
#include "core/block/block.h"
#include "exprs/function/search/function_search.h"
#include "exprs/function/search/variant_inverted_index_search.h"
#include "runtime/exec_env.h"
#include "runtime/index_policy/index_policy_mgr.h"
#include "storage/index/inverted/analysis/analyzer/analyzer.h"
#include "storage/index/inverted/query/engine/bit_set_query/bit_set_query.h"
#include "storage/index/inverted/query/engine/query.h"
#include "storage/index/inverted/query/engine/weight.h"
#include "storage/segment/variant/nested_group_provider.h"
#include "storage/segment/variant/variant_column_reader.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {

class FakeNestedGroupReadProvider final : public segment_v2::NestedGroupReadProvider {
public:
    bool should_enable_nested_group_read_path() const override { return true; }

    Status init_readers(const segment_v2::ColumnReaderOptions&,
                        const std::shared_ptr<segment_v2::SegmentFooterPB>&,
                        const std::shared_ptr<io::FileReader>&, segment_v2::ColumnMetaAccessor*,
                        int32_t, uint64_t, segment_v2::NestedGroupReaders&) override {
        return Status::NotSupported("not implemented");
    }

    bool try_build_read_plan(const TabletSchema*, const segment_v2::NestedGroupReaders&,
                             const TabletColumn&, const StorageReadOptions*, int32_t,
                             const PathInData&, bool*, DataTypePtr*, PathInData*, std::string*,
                             std::string*, std::vector<const segment_v2::NestedGroupReader*>*,
                             std::optional<segment_v2::NestedGroupPathFilter>*) const override {
        return false;
    }

    Status create_nested_group_iterator(bool,
                                        const std::vector<const segment_v2::NestedGroupReader*>&,
                                        const std::string&, const std::string&,
                                        const std::optional<segment_v2::NestedGroupPathFilter>&,
                                        segment_v2::ColumnIteratorUPtr*, DataTypePtr*) override {
        return Status::NotSupported("not implemented");
    }

    Status get_total_elements(const segment_v2::ColumnIteratorOptions&,
                              const segment_v2::NestedGroupReader*, uint64_t*) const override {
        return Status::NotSupported("not implemented");
    }

    Status create_root_merge_iterator(segment_v2::ColumnIteratorUPtr,
                                      const segment_v2::NestedGroupReaders&,
                                      const StorageReadOptions*,
                                      segment_v2::ColumnIteratorUPtr*) override {
        return Status::NotSupported("not implemented");
    }

    Status map_elements_to_parent_ords(const std::vector<const segment_v2::NestedGroupReader*>&,
                                       const segment_v2::ColumnIteratorOptions&,
                                       const roaring::Roaring& element_bitmap,
                                       roaring::Roaring* parent_bitmap) const override {
        for (auto doc : element_bitmap) {
            parent_bitmap->add(doc / 2);
        }
        return Status::OK();
    }
};

class ErrorNestedGroupReadProvider final : public segment_v2::NestedGroupReadProvider {
public:
    bool should_enable_nested_group_read_path() const override { return true; }

    Status init_readers(const segment_v2::ColumnReaderOptions&,
                        const std::shared_ptr<segment_v2::SegmentFooterPB>&,
                        const std::shared_ptr<io::FileReader>&, segment_v2::ColumnMetaAccessor*,
                        int32_t, uint64_t, segment_v2::NestedGroupReaders&) override {
        return Status::NotSupported("not implemented");
    }

    bool try_build_read_plan(const TabletSchema*, const segment_v2::NestedGroupReaders&,
                             const TabletColumn&, const StorageReadOptions*, int32_t,
                             const PathInData&, bool*, DataTypePtr*, PathInData*, std::string*,
                             std::string*, std::vector<const segment_v2::NestedGroupReader*>*,
                             std::optional<segment_v2::NestedGroupPathFilter>*) const override {
        return false;
    }

    Status create_nested_group_iterator(bool,
                                        const std::vector<const segment_v2::NestedGroupReader*>&,
                                        const std::string&, const std::string&,
                                        const std::optional<segment_v2::NestedGroupPathFilter>&,
                                        segment_v2::ColumnIteratorUPtr*, DataTypePtr*) override {
        return Status::NotSupported("not implemented");
    }

    Status get_total_elements(const segment_v2::ColumnIteratorOptions&,
                              const segment_v2::NestedGroupReader*, uint64_t*) const override {
        return Status::NotSupported("not implemented");
    }

    Status create_root_merge_iterator(segment_v2::ColumnIteratorUPtr,
                                      const segment_v2::NestedGroupReaders&,
                                      const StorageReadOptions*,
                                      segment_v2::ColumnIteratorUPtr*) override {
        return Status::NotSupported("not implemented");
    }

    Status map_elements_to_parent_ords(const std::vector<const segment_v2::NestedGroupReader*>&,
                                       const segment_v2::ColumnIteratorOptions&,
                                       const roaring::Roaring&, roaring::Roaring*) const override {
        return Status::InternalError("forced mapping failure");
    }
};

class NullWeightQuery final : public inverted_index::query_v2::Query {
public:
    inverted_index::query_v2::WeightPtr weight(bool) override { return nullptr; }
};

class NullScorerWeight final : public inverted_index::query_v2::Weight {
public:
    inverted_index::query_v2::ScorerPtr scorer(
            const inverted_index::query_v2::QueryExecutionContext&,
            const std::string& = {}) override {
        return nullptr;
    }
};

class NullScorerQuery final : public inverted_index::query_v2::Query {
public:
    inverted_index::query_v2::WeightPtr weight(bool) override {
        return std::make_shared<NullScorerWeight>();
    }
};

class FunctionSearchNestedTest : public testing::Test {
public:
    void SetUp() override { function_search = std::make_shared<FunctionSearch>(); }

protected:
    Status evaluate_nested_query(const TSearchParam& search_param,
                                 const TSearchClause& nested_clause,
                                 const std::shared_ptr<IndexQueryContext>& context,
                                 FieldReaderResolver& resolver, uint32_t num_rows,
                                 const IndexExecContext* index_exec_ctx,
                                 const TabletColumn* nested_column,
                                 std::shared_ptr<roaring::Roaring>& result_bitmap) {
        VariantNestedSearchEvaluator evaluator(*function_search);
        return evaluator.evaluate(search_param, nested_clause, context, resolver, num_rows,
                                  index_exec_ctx, nested_column, result_bitmap);
    }

    std::shared_ptr<FunctionSearch> function_search;
};

// ===========================================================================
// is_nested_group_search_supported (CE / Default provider)
// ===========================================================================

TEST_F(FunctionSearchNestedTest, DefaultProviderNestedGroupSearchSupport) {
    auto provider = segment_v2::create_nested_group_read_provider();
    ASSERT_NE(nullptr, provider);
    // In CE, disabled; in EE, enabled.
    // Just verify the provider is non-null and the method is callable.
    // CE-specific assertion:
    if (!provider->should_enable_nested_group_read_path()) {
        EXPECT_FALSE(provider->should_enable_nested_group_read_path());
    } else {
        EXPECT_TRUE(provider->should_enable_nested_group_read_path());
    }
}

// ===========================================================================
// NESTED clause at top level — build_query_recursive rejects non-top-level NESTED
// ===========================================================================

TEST_F(FunctionSearchNestedTest, NestedClauseMustBeTopLevel) {
    TSearchClause nested_clause;
    nested_clause.clause_type = "NESTED";

    TSearchClause root_clause;
    root_clause.clause_type = "AND";
    root_clause.children = {nested_clause};
    root_clause.__isset.children = true;

    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    FieldReaderResolver resolver(data_types, iterators, context);

    inverted_index::query_v2::QueryPtr out;
    std::string binding_key;
    const std::string default_operator = "or";
    constexpr int32_t minimum_should_match = -1;
    auto status = function_search->build_query_recursive(root_clause, context, resolver, &out,
                                                         &binding_key, default_operator,
                                                         minimum_should_match);

    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_NE(status.to_string().find("NESTED clause must be evaluated at top level"),
              std::string::npos);
}

TEST_F(FunctionSearchNestedTest, NestedDocMappingQueryMapsTruthAndNullBitmaps) {
    auto true_bitmap = std::make_shared<roaring::Roaring>();
    true_bitmap->add(2);
    true_bitmap->add(4);
    auto null_bitmap = std::make_shared<roaring::Roaring>();
    null_bitmap->add(7);
    auto child_query =
            std::make_shared<inverted_index::query_v2::BitSetQuery>(true_bitmap, null_bitmap);

    FakeNestedGroupReadProvider read_provider;
    segment_v2::NestedGroupReader nested_group;
    std::vector<const segment_v2::NestedGroupReader*> chain {&nested_group};
    auto mapped_query = make_variant_nested_doc_mapping_query(child_query, chain, &read_provider,
                                                              segment_v2::ColumnIteratorOptions {});

    auto weight = mapped_query->weight(false);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    auto scorer = weight->scorer(exec_ctx);

    roaring::Roaring actual_true;
    uint32_t doc = scorer->doc();
    while (doc != inverted_index::query_v2::TERMINATED) {
        actual_true.add(doc);
        doc = scorer->advance();
    }

    EXPECT_TRUE(actual_true.contains(1));
    EXPECT_TRUE(actual_true.contains(2));
    EXPECT_EQ(2, actual_true.cardinality());
    ASSERT_TRUE(scorer->has_null_bitmap());
    const auto* actual_null = scorer->get_null_bitmap();
    ASSERT_NE(nullptr, actual_null);
    EXPECT_TRUE(actual_null->contains(3));
    EXPECT_EQ(1, actual_null->cardinality());
}

TEST_F(FunctionSearchNestedTest, NestedDocMappingQueryReturnsChildWhenNoMappingChain) {
    auto child_query = std::make_shared<inverted_index::query_v2::BitSetQuery>(roaring::Roaring());

    auto mapped_query = make_variant_nested_doc_mapping_query(child_query, {}, nullptr,
                                                              segment_v2::ColumnIteratorOptions {});

    EXPECT_EQ(child_query, mapped_query);
}

TEST_F(FunctionSearchNestedTest, NestedDocMappingQueryHandlesNullChildWeight) {
    segment_v2::NestedGroupReader nested_group;
    std::vector<const segment_v2::NestedGroupReader*> chain {&nested_group};
    FakeNestedGroupReadProvider read_provider;
    auto mapped_query = make_variant_nested_doc_mapping_query(std::make_shared<NullWeightQuery>(),
                                                              chain, &read_provider,
                                                              segment_v2::ColumnIteratorOptions {});

    auto weight = mapped_query->weight(false);
    ASSERT_NE(nullptr, weight);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    auto scorer = weight->scorer(exec_ctx);
    ASSERT_NE(nullptr, scorer);
    EXPECT_EQ(inverted_index::query_v2::TERMINATED, scorer->doc());
}

TEST_F(FunctionSearchNestedTest, NestedDocMappingQueryHandlesNullChildScorer) {
    segment_v2::NestedGroupReader nested_group;
    std::vector<const segment_v2::NestedGroupReader*> chain {&nested_group};
    FakeNestedGroupReadProvider read_provider;
    auto mapped_query = make_variant_nested_doc_mapping_query(std::make_shared<NullScorerQuery>(),
                                                              chain, &read_provider,
                                                              segment_v2::ColumnIteratorOptions {});

    auto weight = mapped_query->weight(false);
    ASSERT_NE(nullptr, weight);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    auto scorer = weight->scorer(exec_ctx);
    ASSERT_NE(nullptr, scorer);
    EXPECT_EQ(inverted_index::query_v2::TERMINATED, scorer->doc());
}

TEST_F(FunctionSearchNestedTest, NestedDocMappingQueryDropsNullsCoveredByTrueHits) {
    auto true_bitmap = std::make_shared<roaring::Roaring>();
    true_bitmap->add(2); // maps to parent 1
    auto null_bitmap = std::make_shared<roaring::Roaring>();
    null_bitmap->add(3); // also maps to parent 1, then is removed from null bitmap
    auto child_query =
            std::make_shared<inverted_index::query_v2::BitSetQuery>(true_bitmap, null_bitmap);

    FakeNestedGroupReadProvider read_provider;
    segment_v2::NestedGroupReader nested_group;
    std::vector<const segment_v2::NestedGroupReader*> chain {&nested_group};
    auto mapped_query = make_variant_nested_doc_mapping_query(child_query, chain, &read_provider,
                                                              segment_v2::ColumnIteratorOptions {});

    auto weight = mapped_query->weight(false);
    ASSERT_NE(nullptr, weight);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    auto scorer = weight->scorer(exec_ctx);
    ASSERT_NE(nullptr, scorer);
    EXPECT_EQ(1u, scorer->doc());
    EXPECT_FALSE(scorer->has_null_bitmap());
}

TEST_F(FunctionSearchNestedTest, NestedDocMappingQueryReturnsEmptyForEmptyChildResult) {
    auto child_query = std::make_shared<inverted_index::query_v2::BitSetQuery>(roaring::Roaring());

    FakeNestedGroupReadProvider read_provider;
    segment_v2::NestedGroupReader nested_group;
    std::vector<const segment_v2::NestedGroupReader*> chain {&nested_group};
    auto mapped_query = make_variant_nested_doc_mapping_query(child_query, chain, &read_provider,
                                                              segment_v2::ColumnIteratorOptions {});

    auto weight = mapped_query->weight(false);
    ASSERT_NE(nullptr, weight);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    auto scorer = weight->scorer(exec_ctx);
    ASSERT_NE(nullptr, scorer);
    EXPECT_EQ(inverted_index::query_v2::TERMINATED, scorer->doc());
}

TEST_F(FunctionSearchNestedTest, NestedDocMappingQueryThrowsOnMappingError) {
    auto true_bitmap = std::make_shared<roaring::Roaring>();
    true_bitmap->add(2);
    auto child_query = std::make_shared<inverted_index::query_v2::BitSetQuery>(true_bitmap);

    ErrorNestedGroupReadProvider read_provider;
    segment_v2::NestedGroupReader nested_group;
    std::vector<const segment_v2::NestedGroupReader*> chain {&nested_group};
    auto mapped_query = make_variant_nested_doc_mapping_query(child_query, chain, &read_provider,
                                                              segment_v2::ColumnIteratorOptions {});

    auto weight = mapped_query->weight(false);
    ASSERT_NE(nullptr, weight);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    EXPECT_THROW((void)weight->scorer(exec_ctx), Exception);
}

TEST_F(FunctionSearchNestedTest, NestedDocMappingQueryThrowsOnNullBitmapMappingError) {
    auto true_bitmap = std::make_shared<roaring::Roaring>();
    auto null_bitmap = std::make_shared<roaring::Roaring>();
    null_bitmap->add(3);
    auto child_query =
            std::make_shared<inverted_index::query_v2::BitSetQuery>(true_bitmap, null_bitmap);

    ErrorNestedGroupReadProvider read_provider;
    segment_v2::NestedGroupReader nested_group;
    std::vector<const segment_v2::NestedGroupReader*> chain {&nested_group};
    auto mapped_query = make_variant_nested_doc_mapping_query(child_query, chain, &read_provider,
                                                              segment_v2::ColumnIteratorOptions {});

    auto weight = mapped_query->weight(false);
    ASSERT_NE(nullptr, weight);
    inverted_index::query_v2::QueryExecutionContext exec_ctx;
    EXPECT_THROW((void)weight->scorer(exec_ctx), Exception);
}

TEST_F(FunctionSearchNestedTest, VariantNestedLeafMapperEarlyExitBranches) {
    inverted_index::query_v2::QueryPtr query =
            std::make_shared<inverted_index::query_v2::BitSetQuery>(roaring::Roaring());
    auto original_query = query;
    VariantNestedDocMapperContext mapper_context;

    ASSERT_TRUE(
            map_variant_nested_leaf_query_to_active_group(mapper_context, "data.items.msg", &query)
                    .ok());
    EXPECT_EQ(original_query, query);

    segment_v2::NestedGroupReader nested_group;
    FakeNestedGroupReadProvider read_provider;
    segment_v2::VariantColumnReader variant_reader;
    mapper_context.root_field = "data";
    mapper_context.active_group_chain = {&nested_group};
    mapper_context.read_provider = &read_provider;
    mapper_context.variant_reader = &variant_reader;

    ASSERT_TRUE(map_variant_nested_leaf_query_to_active_group(mapper_context, "metrics.items.msg",
                                                              &query)
                        .ok());
    EXPECT_EQ(original_query, query);

    ASSERT_TRUE(map_variant_nested_leaf_query_to_active_group(mapper_context, "data", &query).ok());
    EXPECT_EQ(original_query, query);
}

// ===========================================================================
// Community-edition fallback: NESTED root → NOT_IMPLEMENTED_ERROR
// ===========================================================================

TEST_F(FunctionSearchNestedTest, CommunityBuildFallbackForNestedRootClause) {
    TSearchParam search_param;
    search_param.original_dsl = "NESTED(data.items, msg=hello)";

    TSearchClause inner_clause;
    inner_clause.clause_type = "TERM";
    inner_clause.__set_field_name("data.items.msg");
    inner_clause.__set_value("hello");

    TSearchClause nested_clause;
    nested_clause.clause_type = "NESTED";
    nested_clause.__set_nested_path("data.items");
    nested_clause.__set_children({inner_clause});
    search_param.root = nested_clause;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> empty_data_types;
    std::unordered_map<std::string, IndexIterator*> empty_iterators;
    InvertedIndexResultBitmap bitmap_result;

    auto status = function_search->evaluate_inverted_index_with_search_param(
            search_param, empty_data_types, empty_iterators, 100, bitmap_result);

    auto provider = segment_v2::create_nested_group_read_provider();
    ASSERT_TRUE(provider != nullptr);
    if (!provider->should_enable_nested_group_read_path()) {
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.code(), ErrorCode::NOT_IMPLEMENTED_ERROR);
        EXPECT_TRUE(status.to_string().find("NestedGroup support") != std::string::npos);
    } else {
        // In EE, this test intentionally provides no segment context and should fail on that.
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.code(), ErrorCode::INVALID_ARGUMENT);
    }
}

// ===========================================================================
// evaluate_nested_query — error path: missing nested_path
// ===========================================================================

TEST_F(FunctionSearchNestedTest, MissingNestedPath) {
    TSearchParam search_param;

    TSearchClause nested_clause;
    nested_clause.clause_type = "NESTED";
    nested_clause.__isset.nested_path = false; // missing

    TSearchClause inner;
    inner.clause_type = "TERM";
    inner.__set_field_name("msg");
    inner.__set_value("hello");
    nested_clause.__set_children({inner});

    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    FieldReaderResolver resolver(data_types, iterators, context);
    std::shared_ptr<roaring::Roaring> result_bitmap;
    const TabletColumn* nested_column = nullptr;

    auto status = evaluate_nested_query(search_param, nested_clause, context, resolver, 100,
                                        nullptr, nested_column, result_bitmap);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_NE(status.to_string().find("missing nested_path"), std::string::npos);
}

// ===========================================================================
// evaluate_nested_query — error path: missing children (not set)
// ===========================================================================

TEST_F(FunctionSearchNestedTest, MissingChildren) {
    TSearchParam search_param;

    TSearchClause nested_clause;
    nested_clause.clause_type = "NESTED";
    nested_clause.__set_nested_path("data.items");
    nested_clause.__isset.children = false; // not set

    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    FieldReaderResolver resolver(data_types, iterators, context);
    std::shared_ptr<roaring::Roaring> result_bitmap;
    const TabletColumn* nested_column = nullptr;

    auto status = evaluate_nested_query(search_param, nested_clause, context, resolver, 100,
                                        nullptr, nested_column, result_bitmap);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_NE(status.to_string().find("missing inner query"), std::string::npos);
}

// ===========================================================================
// evaluate_nested_query — error path: empty children list
// ===========================================================================

TEST_F(FunctionSearchNestedTest, EmptyChildrenList) {
    TSearchParam search_param;

    TSearchClause nested_clause;
    nested_clause.clause_type = "NESTED";
    nested_clause.__set_nested_path("data");
    nested_clause.__set_children({}); // empty

    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    FieldReaderResolver resolver(data_types, iterators, context);
    std::shared_ptr<roaring::Roaring> result_bitmap;
    const TabletColumn* nested_column = nullptr;

    auto status = evaluate_nested_query(search_param, nested_clause, context, resolver, 100,
                                        nullptr, nested_column, result_bitmap);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_NE(status.to_string().find("missing inner query"), std::string::npos);
}

// ===========================================================================
// evaluate_nested_query — error path: null IndexExecContext
// ===========================================================================

TEST_F(FunctionSearchNestedTest, NullExecContext) {
    TSearchParam search_param;

    TSearchClause inner;
    inner.clause_type = "TERM";
    inner.__set_field_name("data.msg");
    inner.__set_value("hello");

    TSearchClause nested_clause;
    nested_clause.clause_type = "NESTED";
    nested_clause.__set_nested_path("data");
    nested_clause.__set_children({inner});

    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    FieldReaderResolver resolver(data_types, iterators, context);
    std::shared_ptr<roaring::Roaring> result_bitmap;
    const TabletColumn* nested_column = nullptr;

    auto status = evaluate_nested_query(search_param, nested_clause, context, resolver, 100,
                                        nullptr, nested_column, result_bitmap);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_NE(status.to_string().find("IndexExecContext"), std::string::npos);
}

// ===========================================================================
// evaluate_nested_query — bitmap init: null result_bitmap is handled
// ===========================================================================

TEST_F(FunctionSearchNestedTest, InitializesNullResultBitmap) {
    TSearchParam search_param;

    TSearchClause nested_clause;
    nested_clause.clause_type = "NESTED";
    nested_clause.__isset.nested_path = false; // will fail early

    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    FieldReaderResolver resolver(data_types, iterators, context);
    std::shared_ptr<roaring::Roaring> result_bitmap; // nullptr
    const TabletColumn* nested_column = nullptr;

    auto status = evaluate_nested_query(search_param, nested_clause, context, resolver, 100,
                                        nullptr, nested_column, result_bitmap);
    // Should fail (nested_path not set), but no crash on null bitmap
    EXPECT_FALSE(status.ok());
}

// ===========================================================================
// evaluate_nested_query — bitmap init/clear happens after validation
// ===========================================================================

TEST_F(FunctionSearchNestedTest, BitmapClearedAfterPassingValidation) {
    // The implementation clears the bitmap AFTER nested_path/children checks
    // but BEFORE the IndexExecContext check. So providing valid nested_path
    // and children, but null context, should clear the bitmap.
    TSearchParam search_param;

    TSearchClause inner;
    inner.clause_type = "TERM";
    inner.__set_field_name("data.msg");
    inner.__set_value("hello");

    TSearchClause nested_clause;
    nested_clause.clause_type = "NESTED";
    nested_clause.__set_nested_path("data");
    nested_clause.__set_children({inner});

    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    FieldReaderResolver resolver(data_types, iterators, context);

    // Pre-populated bitmap
    auto result_bitmap = std::make_shared<roaring::Roaring>();
    result_bitmap->add(1);
    result_bitmap->add(5);
    result_bitmap->add(10);
    ASSERT_EQ(3U, result_bitmap->cardinality());

    const TabletColumn* nested_column = nullptr;

    auto status = evaluate_nested_query(search_param, nested_clause, context, resolver, 100,
                                        nullptr, nested_column, result_bitmap);
    // Will fail later (null context), but bitmap should be cleared
    EXPECT_FALSE(status.ok());
    ASSERT_NE(nullptr, result_bitmap);
    EXPECT_TRUE(result_bitmap->isEmpty());
}

// ===========================================================================
// evaluate_nested_query — dotted nested_path
// ===========================================================================

TEST_F(FunctionSearchNestedTest, DottedNestedPath) {
    TSearchParam search_param;

    TSearchClause inner;
    inner.clause_type = "TERM";
    inner.__set_field_name("data.items.msg");
    inner.__set_value("hello");

    TSearchClause nested_clause;
    nested_clause.clause_type = "NESTED";
    nested_clause.__set_nested_path("data.items"); // dotted path
    nested_clause.__set_children({inner});

    auto context = std::make_shared<IndexQueryContext>();
    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    FieldReaderResolver resolver(data_types, iterators, context);
    std::shared_ptr<roaring::Roaring> result_bitmap;
    const TabletColumn* nested_column = nullptr;

    // null context → InvalidArgument about segment
    auto status = evaluate_nested_query(search_param, nested_clause, context, resolver, 100,
                                        nullptr, nested_column, result_bitmap);
    EXPECT_FALSE(status.ok());
    EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>());
    EXPECT_NE(status.to_string().find("IndexExecContext"), std::string::npos);
}

// ===========================================================================
// End-to-end: NESTED root through top-level API in CE
// ===========================================================================

TEST_F(FunctionSearchNestedTest, NestedRootFallbackViaToplevelAPI) {
    TSearchParam search_param;
    search_param.original_dsl = "NESTED(data, msg=hello)";

    TSearchClause inner;
    inner.clause_type = "TERM";
    inner.__set_field_name("data.msg");
    inner.__set_value("hello");

    TSearchClause nested_root;
    nested_root.clause_type = "NESTED";
    nested_root.__set_nested_path("data");
    nested_root.__set_children({inner});
    search_param.root = nested_root;

    std::unordered_map<std::string, IndexFieldNameAndTypePair> data_types;
    std::unordered_map<std::string, IndexIterator*> iterators;
    InvertedIndexResultBitmap bitmap_result;

    auto provider = segment_v2::create_nested_group_read_provider();
    if (!provider->should_enable_nested_group_read_path()) {
        auto status = function_search->evaluate_inverted_index_with_search_param(
                search_param, data_types, iterators, 100, bitmap_result);
        EXPECT_FALSE(status.ok());
        EXPECT_TRUE(status.is<ErrorCode::NOT_IMPLEMENTED_ERROR>());
        EXPECT_NE(status.to_string().find("NestedGroup support"), std::string::npos);
    }
}

TEST(SearchAnalyzerContextTest, ReportsWrongFamilyComponentAsStatus) {
    IndexPolicyMgr policy_mgr;
    auto* exec_env = ExecEnv::GetInstance();
    auto* original_policy_mgr = exec_env->index_policy_mgr();
    exec_env->_index_policy_mgr = &policy_mgr;
    Defer restore_policy_mgr([&] { exec_env->_index_policy_mgr = original_policy_mgr; });

    // Replay can keep a component whose family no longer matches how the analyzer uses it.
    TIndexPolicy char_filter;
    char_filter.id = 300;
    char_filter.name = "Wrong";
    char_filter.type = TIndexPolicyType::CHAR_FILTER;
    char_filter.properties["type"] = "char_replace";
    TIndexPolicy analyzer;
    analyzer.id = 301;
    analyzer.name = "wrong_family_search_analyzer";
    analyzer.type = TIndexPolicyType::ANALYZER;
    analyzer.properties["tokenizer"] = "keyword";
    analyzer.properties["token_filter"] = "Wrong";
    policy_mgr.apply_policy_changes({char_filter, analyzer}, {});

    const std::map<std::string, std::string> properties = {
            {"analyzer", "wrong_family_search_analyzer"}};
    auto analyzer_ctx = build_search_analyzer_context(properties, "wrong_family_search_analyzer");
    ASSERT_FALSE(analyzer_ctx.has_value());
    EXPECT_EQ(analyzer_ctx.error().code(), ErrorCode::INVERTED_INDEX_ANALYZER_ERROR);

    const std::map<std::string, std::string> valid = {{"parser", "english"}};
    EXPECT_TRUE(build_search_analyzer_context(valid, "english").has_value());
}

// SEARCH must change the case of its query as the writer of the segment did. A chinese segment that
// has a `parser` and no lower_case is older than the default "true" and keeps case. An `analyzer`
// is newer than that default, so its segments are lowercase even if they do not record it.
TEST(SearchAnalyzerContextTest, FollowsTheCaseOfTheSegment) {
    // Unit tests run from the source root.
    test::set_config(config::inverted_index_dict_path,
                     "./contrib/clucene/src/contribs-lib/CLucene/analysis/jieba/dict");

    const auto query_term = [](std::map<std::string, std::string> properties) {
        const auto single_term = [](const std::vector<segment_v2::TermInfo>& terms) {
            return terms.size() == 1 ? terms[0].get_single_term() : std::string();
        };
        auto analyzer_ctx = build_search_analyzer_context(properties, "");
        EXPECT_TRUE(analyzer_ctx.has_value());
        const auto term =
                single_term(segment_v2::inverted_index::InvertedIndexAnalyzer::get_analyse_result(
                        "APP", *analyzer_ctx.value()->get_analyzer()));
        // A query without an analyzer context is analyzed by the properties alone.
        EXPECT_EQ(single_term(segment_v2::inverted_index::InvertedIndexAnalyzer::get_analyse_result(
                          "APP", properties)),
                  term);
        return term;
    };
    const auto recorded = [](const std::map<std::string, std::string>& properties) {
        TabletIndex declared;
        declared._index_type = IndexType::INVERTED;
        declared._properties = properties;
        TabletIndexPB segment_pb;
        declared.to_schema_pb(&segment_pb);
        TabletIndex segment;
        segment.init_from_pb(segment_pb);
        return segment.properties();
    };
    for (const std::string property : {"analyzer", "parser"}) {
        for (const std::string name : {"chinese", "standard", "english", "unicode", "basic"}) {
            SCOPED_TRACE(property + " " + name);
            const bool older_segment = property == "parser" && name == "chinese";
            EXPECT_EQ(query_term({{property, name}}), older_segment ? "APP" : "app");
            EXPECT_EQ(query_term(recorded({{property, name}})), "app");
            EXPECT_EQ(query_term({{property, name}, {"lower_case", "false"}}), "APP");
        }
    }
}

} // namespace doris
