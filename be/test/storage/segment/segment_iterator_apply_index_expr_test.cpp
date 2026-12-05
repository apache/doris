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

#include <gtest/gtest.h>

#include <functional>
#include <memory>

#include "common/status.h"
#include "core/data_type/data_type_number.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "runtime/runtime_state.h"
#include "storage/index/index_query_context.h"
#include "storage/index/inverted/query/scoring/collection_similarity.h"
#include "storage/olap_common.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/variant/variant_column_reader.h"
#include "storage/tablet/tablet_schema.h"

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#include "storage/segment/segment.h"
#include "storage/segment/segment_iterator.h"
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

namespace doris::segment_v2 {

namespace {

// A test VExpr that returns a configurable Status from evaluate_inverted_index.
class MockEvalExpr : public VExpr {
public:
    MockEvalExpr() {
        _data_type = std::make_shared<DataTypeUInt8>();
        set_node_type(TExprNodeType::MATCH_PRED);
    }

    void set_evaluate_status(Status st) { _eval_status = std::move(st); }
    void set_on_evaluate(std::function<void()> on_evaluate) {
        _on_evaluate = std::move(on_evaluate);
    }
    int evaluate_count() const { return _evaluate_count; }

    const std::string& expr_name() const override {
        static const std::string kName = "MockEvalExpr";
        return kName;
    }

    Status execute(VExprContext*, Block*, int*) const override { return Status::OK(); }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        return Status::OK();
    }

    Status evaluate_inverted_index(VExprContext* context, uint32_t segment_num_rows) override {
        ++_evaluate_count;
        if (_on_evaluate) {
            _on_evaluate();
        }
        return _eval_status;
    }

private:
    Status _eval_status = Status::OK();
    std::function<void()> _on_evaluate;
    int _evaluate_count = 0;
};

TabletSchemaSPtr make_tablet_schema() {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* col = schema_pb.add_column();
    col->set_unique_id(0);
    col->set_name("k0");
    col->set_type("INT");
    col->set_is_key(true);
    col->set_is_nullable(false);
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);
    return tablet_schema;
}

// Helper to create a minimal Segment with a given num_rows.
std::shared_ptr<Segment> make_stub_segment(uint32_t num_rows,
                                           const TabletSchemaSPtr& tablet_schema) {
    auto seg = std::make_shared<Segment>(0, RowsetId(), tablet_schema, InvertedIndexFileInfo());
    seg->_num_rows = num_rows;
    return seg;
}

// Helper to create a VExprContext with a MockEvalExpr root.
VExprContextSPtr make_mock_ctx(Status eval_status, bool with_index_context = true) {
    auto expr = std::make_shared<MockEvalExpr>();
    expr->set_evaluate_status(std::move(eval_status));
    auto ctx = std::make_shared<VExprContext>(expr);
    if (with_index_context) {
        std::vector<std::unique_ptr<IndexIterator>> index_iters;
        std::vector<IndexFieldNameAndTypePair> storage_types;
        std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
        ColumnIteratorOptions column_iter_opts;
        auto index_ctx = std::make_shared<IndexExecContext>(
                index_iters, storage_types, status_map, nullptr, nullptr, column_iter_opts,
                std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {}));
        ctx->set_index_context(index_ctx);
    }
    return ctx;
}

} // namespace

TEST(VariantSparseStatsTest, RequiresRowsetSchemaAndLiteralPrefix) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* column = schema_pb.add_column();
    column->set_unique_id(0);
    column->set_name("v");
    column->set_type("VARIANT");
    column->set_is_nullable(true);
    column->set_variant_enable_doc_mode(false);
    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    auto& root = schema->mutable_column_by_uid(0);

    auto add_template = [&](const char* pattern, PatternTypePB type) {
        ColumnPB field_pb;
        field_pb.set_unique_id(-1);
        field_pb.set_name(pattern);
        field_pb.set_type("STRING");
        field_pb.set_is_nullable(true);
        field_pb.set_pattern_type(type);
        TabletColumn field;
        field.init_from_pb(field_pb);
        root.add_sub_column(field);
    };
    add_template("string_*", PatternTypePB::MATCH_NAME_GLOB);
    add_template("exact_key", PatternTypePB::MATCH_NAME);
    add_template("number_?*", PatternTypePB::MATCH_NAME_GLOB);

    VariantColumnReader reader;
    reader._tablet_schema = schema;
    reader._root_unique_id = root.unique_id();
    reader._statistics = std::make_unique<VariantStatistics>();
    reader._variant_sparse_column_statistics_size = 1;
    const PathInData field("string_subject");
    auto complete = reader.sparse_stats_may_hide_path(field, {}, /*use_rowset_template=*/false);
    ASSERT_TRUE(complete.has_value()) << complete.error();
    EXPECT_FALSE(*complete);
    reader._statistics->sparse_column_non_null_size.emplace("noise", 1);
    auto untrusted = reader.sparse_stats_may_hide_path(field, {}, /*use_rowset_template=*/false);
    ASSERT_TRUE(untrusted.has_value()) << untrusted.error();
    EXPECT_TRUE(*untrusted);
    EXPECT_TRUE(reader._has_literal_text_template(field));
    EXPECT_FALSE(reader._has_literal_text_template(PathInData("String_subject")));
    EXPECT_FALSE(reader._has_literal_text_template(PathInData("exact_key")));
    EXPECT_FALSE(reader._has_literal_text_template(PathInData("number_1")));
    EXPECT_FALSE(reader._has_literal_text_template(PathInData("string_nested.leaf")));
    root.set_variant_enable_typed_paths_to_sparse(true);
    EXPECT_FALSE(reader._has_literal_text_template(field));
}

class SegmentIteratorApplyIndexExprTest : public testing::Test {
protected:
    void SetUp() override {
        _tablet_schema = make_tablet_schema();
        _segment = make_stub_segment(100, _tablet_schema);

        // Read schema covers all tablet columns in order, so ordinal == tablet cid.
        _read_schema = std::make_shared<ReadSchema>(_tablet_schema->columns());
        StorageReadOptions opts(_stats);
        _iter = std::make_unique<SegmentIterator>(_segment, _read_schema, opts);
        _iter->_row_bitmap.addRange(0, _segment->num_rows());

        // Set up RuntimeState with fallback enabled so _downgrade_without_index works
        TQueryOptions query_options;
        query_options.__set_enable_fallback_on_missing_inverted_index(true);
        _runtime_state.set_query_options(query_options);

        _iter->_opts.runtime_state = &_runtime_state;
    }

    std::shared_ptr<Segment> _segment;
    std::shared_ptr<TabletSchema> _tablet_schema;
    ReadSchemaSPtr _read_schema;
    std::unique_ptr<SegmentIterator> _iter;
    RuntimeState _runtime_state;
    OlapReaderStatistics _stats;
};

// A projected MATCH must not add BM25 scores to the ones the filtering conjuncts collect,
// otherwise a score() range would compare against an inflated score.
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_does_not_collect_scores) {
    auto similarity = std::make_shared<CollectionSimilarity>();
    _iter->_index_query_context = std::make_shared<IndexQueryContext>();
    _iter->_index_query_context->collection_similarity = similarity;
    auto ctx = make_mock_ctx(Status::OK());
    bool scoring_visible = true;
    static_cast<MockEvalExpr*>(ctx->root().get())->set_on_evaluate([&]() {
        scoring_visible = _iter->_index_query_context->collection_similarity != nullptr;
    });
    _iter->_virtual_column_exprs[0] = ctx;

    EXPECT_TRUE(_iter->_apply_index_expr().ok());
    EXPECT_EQ(1, static_cast<MockEvalExpr*>(ctx->root().get())->evaluate_count());
    EXPECT_FALSE(scoring_visible);
    EXPECT_EQ(similarity, _iter->_index_query_context->collection_similarity);
}

// When evaluate_inverted_index returns OK, _apply_index_expr should succeed.
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_evaluate_ok) {
    _iter->_virtual_column_exprs[0] = make_mock_ctx(Status::OK());
    EXPECT_TRUE(_iter->_apply_index_expr().ok());
}

// When the index context is null, the expr should be skipped (continue).
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_null_index_context_skipped) {
    auto ctx = make_mock_ctx(Status::Error<ErrorCode::INTERNAL_ERROR>("unexpected evaluation"),
                             /*with_index_context=*/false);
    _iter->_virtual_column_exprs[0] = ctx;
    EXPECT_TRUE(_iter->_apply_index_expr().ok());
    EXPECT_EQ(std::static_pointer_cast<MockEvalExpr>(ctx->root())->evaluate_count(), 0);
}

// When evaluate_inverted_index returns INVERTED_INDEX_BYPASS (a downgrade error),
// _apply_index_expr should continue and return OK.
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_downgrade_bypass_continues) {
    _iter->_virtual_column_exprs[0] =
            make_mock_ctx(Status::Error<ErrorCode::INVERTED_INDEX_BYPASS>("bypass"));
    Status st = _iter->_apply_index_expr();
    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(_stats.inverted_index_downgrade_count, 1);
}

// When evaluate_inverted_index returns INVERTED_INDEX_FILE_NOT_FOUND with fallback enabled,
// _apply_index_expr should downgrade and continue.
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_downgrade_file_not_found_continues) {
    _iter->_virtual_column_exprs[0] =
            make_mock_ctx(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>("not found"));
    Status st = _iter->_apply_index_expr();
    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(_stats.inverted_index_downgrade_count, 1);
}

TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_file_not_found_without_fallback_fails) {
    TQueryOptions query_options = _runtime_state.query_options();
    query_options.__set_enable_fallback_on_missing_inverted_index(false);
    _runtime_state.set_query_options(query_options);
    _iter->_virtual_column_exprs[0] =
            make_mock_ctx(Status::Error<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>("not found"));

    Status st = _iter->_apply_index_expr();
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND);
    EXPECT_EQ(_stats.inverted_index_downgrade_count, 0);
}

// When evaluate_inverted_index returns INVERTED_INDEX_EVALUATE_SKIPPED,
// _apply_index_expr should downgrade and continue.
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_downgrade_evaluate_skipped_continues) {
    _iter->_virtual_column_exprs[0] =
            make_mock_ctx(Status::Error<ErrorCode::INVERTED_INDEX_EVALUATE_SKIPPED>("skipped"));
    Status st = _iter->_apply_index_expr();
    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(_stats.inverted_index_downgrade_count, 1);
}

// When evaluate_inverted_index returns INVERTED_INDEX_FILE_CORRUPTED,
// _apply_index_expr should downgrade and continue.
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_downgrade_file_corrupted_continues) {
    _iter->_virtual_column_exprs[0] =
            make_mock_ctx(Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("corrupted"));
    Status st = _iter->_apply_index_expr();
    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(_stats.inverted_index_downgrade_count, 1);
}

// When evaluate_inverted_index returns NOT_IMPLEMENTED_ERROR,
// _apply_index_expr should continue and return OK.
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_not_implemented_continues) {
    _iter->_virtual_column_exprs[0] =
            make_mock_ctx(Status::Error<ErrorCode::NOT_IMPLEMENTED_ERROR>("not impl"));
    Status st = _iter->_apply_index_expr();
    EXPECT_TRUE(st.ok()) << st.to_string();
    // NOT_IMPLEMENTED_ERROR does not go through _downgrade_without_index, so count stays 0
    EXPECT_EQ(_stats.inverted_index_downgrade_count, 0);
}

// When evaluate_inverted_index returns an unhandled error (e.g., INTERNAL_ERROR),
// _apply_index_expr should propagate the error.
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_unhandled_error_propagated) {
    _iter->_virtual_column_exprs[0] =
            make_mock_ctx(Status::Error<ErrorCode::INTERNAL_ERROR>("internal error"));
    Status st = _iter->_apply_index_expr();
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(st.code(), ErrorCode::INTERNAL_ERROR);
}

// Multiple virtual column exprs: one OK and one downgrade error should both continue.
TEST_F(SegmentIteratorApplyIndexExprTest, multiple_virtual_columns_mixed_results) {
    _iter->_virtual_column_exprs[0] = make_mock_ctx(Status::OK());
    _iter->_virtual_column_exprs[1] =
            make_mock_ctx(Status::Error<ErrorCode::INVERTED_INDEX_BYPASS>("bypass"));
    auto final_ctx = make_mock_ctx(Status::OK());
    _iter->_virtual_column_exprs[2] = final_ctx;
    Status st = _iter->_apply_index_expr();
    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(_stats.inverted_index_downgrade_count, 1);
    EXPECT_EQ(std::static_pointer_cast<MockEvalExpr>(final_ctx->root())->evaluate_count(), 1);
}

// Multiple virtual column exprs: second one returns unhandled error, should stop and propagate.
TEST_F(SegmentIteratorApplyIndexExprTest, multiple_virtual_columns_error_stops_iteration) {
    _iter->_virtual_column_exprs[0] = make_mock_ctx(Status::OK());
    _iter->_virtual_column_exprs[1] =
            make_mock_ctx(Status::Error<ErrorCode::INTERNAL_ERROR>("fail"));
    _iter->_virtual_column_exprs[2] = make_mock_ctx(Status::OK());
    Status st = _iter->_apply_index_expr();
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(st.code(), ErrorCode::INTERNAL_ERROR);
}

// Empty virtual_column_exprs should just succeed.
TEST_F(SegmentIteratorApplyIndexExprTest, empty_virtual_columns_ok) {
    EXPECT_TRUE(_iter->_apply_index_expr().ok());
}

} // namespace doris::segment_v2
