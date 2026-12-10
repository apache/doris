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

#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/status.h"
#include "core/block/block.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/primitive_type_thrift.h"
#include "exprs/vcompound_pred.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vsearch.h"
#include "runtime/runtime_state.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_query_context.h"
#include "storage/index/inverted/inverted_index_iterator.h"
#include "storage/index/inverted/inverted_index_reader.h"
#include "storage/index/inverted/query/scoring/collection_similarity.h"
#include "storage/olap_common.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/tablet/tablet_schema.h"

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#include "exprs/vslot_ref.h"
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

// A MATCH whose index result is row 0, which it scores into the query's BM25 scores.
class ScoredMatchExpr final : public MockEvalExpr {
public:
    Status evaluate_inverted_index(VExprContext* context, uint32_t /*segment_num_rows*/) override {
        const auto& index_context = context->get_index_context();
        index_context->get_index_query_context()->collection_similarity->collect(0, 1.0F);
        auto rows = std::make_shared<roaring::Roaring>();
        rows->add(0);
        index_context->set_index_result_for_expr(
                this, InvertedIndexResultBitmap(rows, std::make_shared<roaring::Roaring>()));
        return Status::OK();
    }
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

// Helper to create an index context without index iterators.
std::shared_ptr<IndexExecContext> make_index_context() {
    std::vector<std::unique_ptr<IndexIterator>> index_iters;
    std::vector<IndexFieldNameAndTypePair> storage_types;
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
    ColumnIteratorOptions column_iter_opts;
    return std::make_shared<IndexExecContext>(
            index_iters, storage_types, status_map, nullptr, nullptr, column_iter_opts,
            std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {}));
}

// Helper to create a VExprContext with a MockEvalExpr root.
VExprContextSPtr make_mock_ctx(Status eval_status, bool with_index_context = true) {
    auto expr = std::make_shared<MockEvalExpr>();
    expr->set_evaluate_status(std::move(eval_status));
    auto ctx = std::make_shared<VExprContext>(expr);
    if (with_index_context) {
        ctx->set_index_context(make_index_context());
    }
    return ctx;
}

// Helper to create a VExprContext whose root is an AND or OR of `children`.
VExprContextSPtr make_compound_ctx(TExprOpcode::type op, const VExprSPtrs& children) {
    TExprNode node;
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_node_type(TExprNodeType::COMPOUND_PRED);
    node.__set_opcode(op);
    node.__set_num_children(static_cast<int>(children.size()));
    node.__set_is_nullable(false);
    auto compound = VCompoundPred::create_shared(node);
    for (const auto& child : children) {
        compound->add_child(child);
    }
    auto ctx = std::make_shared<VExprContext>(compound);
    ctx->set_index_context(make_index_context());
    return ctx;
}

// Helper to create a VExprContext whose root is an AND or OR of two MockEvalExprs.
VExprContextSPtr make_compound_ctx(TExprOpcode::type op, Status left_status, Status right_status) {
    VExprSPtrs children;
    for (Status* status : {&left_status, &right_status}) {
        auto child = std::make_shared<MockEvalExpr>();
        child->set_evaluate_status(std::move(*status));
        children.push_back(child);
    }
    return make_compound_ctx(op, children);
}

// Helper to create a VExprContext whose root is an OR that a query ordering by score() evaluates:
// its first child scores row 0, and the index read of its second child returns `second_status`.
VExprContextSPtr make_scored_or_ctx(Status second_status, RuntimeState* runtime_state) {
    auto second = std::make_shared<MockEvalExpr>();
    second->set_evaluate_status(std::move(second_status));
    auto ctx = make_compound_ctx(TExprOpcode::COMPOUND_OR,
                                 VExprSPtrs {std::make_shared<ScoredMatchExpr>(), second});
    auto query_context = std::make_shared<IndexQueryContext>();
    query_context->runtime_state = runtime_state;
    query_context->collection_similarity = std::make_shared<CollectionSimilarity>();
    ctx->get_index_context()->set_index_query_context(query_context);
    return ctx;
}

// A BKD index reader whose query returns `status`, as a SNII BKD read returns the result of its
// bkd_data check, or the query's cancel reason when the query is cancelled during that check.
class StatusBkdIndexReader final : public InvertedIndexReader {
public:
    StatusBkdIndexReader(const TabletIndex* index_meta, Status status)
            : InvertedIndexReader(index_meta, std::make_shared<IndexFileReader>(
                                                      nullptr, "search_over_status_bkd",
                                                      InvertedIndexStorageFormatPB::SNII)),
              _status(std::move(status)) {}

    Status new_iterator(std::unique_ptr<IndexIterator>* /*iterator*/) override {
        return Status::OK();
    }
    Status query(const IndexQueryContextPtr& /*context*/, const std::string& /*column_name*/,
                 const Field& /*query_value*/, InvertedIndexQueryType /*query_type*/,
                 std::shared_ptr<roaring::Roaring>& /*bit_map*/,
                 const InvertedIndexAnalyzerCtx* /*analyzer_ctx*/) override {
        return _status;
    }
    Status try_query(const IndexQueryContextPtr& /*context*/, const std::string& /*column_name*/,
                     const Field& /*query_value*/, InvertedIndexQueryType /*query_type*/,
                     size_t* /*count*/) override {
        return Status::OK();
    }
    InvertedIndexReaderType type() override { return InvertedIndexReaderType::BKD; }

private:
    const Status _status;
};

// A BKD index on k0 whose read returns `read_status`. The index query context of its iterators
// carries the query's runtime state, as SegmentIterator sets it up.
class StatusBkdIndex {
public:
    StatusBkdIndex(Status read_status, RuntimeState* runtime_state) {
        TabletIndexPB index_pb;
        index_pb.set_index_type(IndexType::INVERTED);
        index_pb.set_index_id(1);
        index_pb.set_index_name("k0_idx");
        index_pb.add_col_unique_id(0);
        _index_meta.init_from_pb(index_pb);
        _query_context->runtime_state = runtime_state;
        _query_context->stats = &_stats;
        _reader = std::make_shared<StatusBkdIndexReader>(&_index_meta, std::move(read_status));
    }

    std::unique_ptr<IndexIterator> new_iterator() const {
        auto iterator = std::make_unique<InvertedIndexIterator>();
        iterator->add_reader(InvertedIndexReaderType::BKD, _reader);
        iterator->set_context(_query_context);
        return iterator;
    }
    const IndexQueryContextPtr& query_context() const { return _query_context; }

private:
    TabletIndex _index_meta;
    OlapReaderStatistics _stats;
    IndexQueryContextPtr _query_context = std::make_shared<IndexQueryContext>();
    std::shared_ptr<StatusBkdIndexReader> _reader;
};

// The SEARCH conjunct `k0:5` over a BKD index on k0 whose read returns `read_status`.
class SearchOverBkd {
public:
    SearchOverBkd(Status read_status, RuntimeState* runtime_state)
            : _index(std::move(read_status), runtime_state) {
        _iterators.push_back(_index.new_iterator());
        _storage_types.emplace_back("k0", std::make_shared<DataTypeInt32>());

        TSearchParam param;
        param.original_dsl = "k0:5";
        param.root.clause_type = "TERM";
        param.root.__set_field_name("k0");
        param.root.__set_value("5");
        TSearchFieldBinding binding;
        binding.field_name = "k0";
        binding.slot_index = 0;
        param.field_bindings = {binding};
        TExprNode node;
        node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
        node.__set_node_type(TExprNodeType::SEARCH_EXPR);
        node.__set_num_children(1);
        node.__set_is_nullable(false);
        node.__set_search_param(param);
        auto search = VSearchExpr::create_shared(node);
        auto slot = VSlotRef::create_shared(0, 0, -1, std::make_shared<DataTypeInt32>(), "k0");
        slot->set_node_type(TExprNodeType::SLOT_REF);
        search->add_child(slot);
        _status_map[0][search.get()] = false;

        auto index_context = std::make_shared<IndexExecContext>(
                _iterators, _storage_types, _status_map, nullptr, nullptr, _column_iter_opts,
                std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {}));
        index_context->set_index_query_context(_index.query_context());
        _ctx = std::make_shared<VExprContext>(search);
        _ctx->set_index_context(index_context);
    }

    const VExprContextSPtr& ctx() const { return _ctx; }

private:
    StatusBkdIndex _index;
    std::vector<std::unique_ptr<IndexIterator>> _iterators;
    std::vector<IndexFieldNameAndTypePair> _storage_types;
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> _status_map;
    ColumnIteratorOptions _column_iter_opts;
    VExprContextSPtr _ctx;
};

} // namespace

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

    // Applies the column predicate `k0 > 5` through `index` and returns its status.
    Status apply_k0_greater_than_5(const StatusBkdIndex& index,
                                   std::vector<std::shared_ptr<ColumnPredicate>>* remaining) {
        _iter->_index_iterators.resize(1);
        _iter->_index_iterators[0] = index.new_iterator();
        _iter->_storage_name_and_type.resize(1);
        _iter->_storage_name_and_type[0] = {"k0", std::make_shared<DataTypeInt32>()};
        auto pred = create_comparison_predicate<PredicateType::GT>(
                0, "k0", std::make_shared<DataTypeInt32>(), Field::create_field<TYPE_INT>(5),
                false);
        bool continue_apply = true;
        return _iter->_apply_inverted_index_on_column_predicate(pred, *remaining, &continue_apply);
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

// An index read of a cancelled query can return the cancel reason, such as
// INVERTED_INDEX_FILE_CORRUPTED after another index of the query failed. That reason is not an
// error of this index, so _apply_index_expr returns it instead of reading the column.
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_cancel_reason_is_not_downgraded) {
    const Status reason = Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("other index");
    _runtime_state.cancel(reason);
    _iter->_virtual_column_exprs[0] = make_mock_ctx(reason);
    Status st = _iter->_apply_index_expr();
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_FILE_CORRUPTED) << st.to_string();
    EXPECT_EQ(_stats.inverted_index_downgrade_count, 0);
}

// A LIMIT query cancels itself with LIMIT_REACH once it has its rows. An index result that would
// have the expression evaluated row by row stops the scan with that reason instead.
TEST_F(SegmentIteratorApplyIndexExprTest, virtual_column_fallback_stops_a_cancelled_query) {
    _runtime_state.cancel(Status::Error<ErrorCode::LIMIT_REACH>("limit reached"));
    _iter->_virtual_column_exprs[0] =
            make_mock_ctx(Status::Error<ErrorCode::INVERTED_INDEX_BYPASS>("bypass"));
    auto next_ctx = make_mock_ctx(Status::OK());
    _iter->_virtual_column_exprs[1] = next_ctx;
    Status st = _iter->_apply_index_expr();
    EXPECT_EQ(st.code(), ErrorCode::LIMIT_REACH) << st.to_string();
    EXPECT_EQ(std::static_pointer_cast<MockEvalExpr>(next_ctx->root())->evaluate_count(), 0);
}

// An AND takes an index error such as INVERTED_INDEX_FILE_CORRUPTED as a missing index and returns
// OK without a result, so the conjunct would be evaluated row by row. When that error is the cancel
// reason of the query, the scan stops with it instead.
TEST_F(SegmentIteratorApplyIndexExprTest, compound_conjunct_fallback_stops_a_cancelled_query) {
    const Status reason = Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("other index");
    _runtime_state.cancel(reason);
    _iter->_common_expr_ctxs_push_down.push_back(
            make_compound_ctx(TExprOpcode::COMPOUND_AND, reason, Status::OK()));
    Status st = _iter->_apply_index_expr();
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_FILE_CORRUPTED) << st.to_string();
}

// While the query runs, the same AND still falls back: the conjunct stays for row evaluation.
TEST_F(SegmentIteratorApplyIndexExprTest, compound_conjunct_falls_back_while_the_query_runs) {
    _iter->_common_expr_ctxs_push_down.push_back(make_compound_ctx(
            TExprOpcode::COMPOUND_AND,
            Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("corrupted"), Status::OK()));
    Status st = _iter->_apply_index_expr();
    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(_iter->_common_expr_ctxs_push_down.size(), 1);
    EXPECT_EQ(_iter->_row_bitmap.cardinality(), _segment->num_rows());
}

// A virtual column whose OR got the cancel reason stops the scan the same way.
TEST_F(SegmentIteratorApplyIndexExprTest,
       virtual_column_compound_fallback_stops_a_cancelled_query) {
    const Status reason = Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("other index");
    _runtime_state.cancel(reason);
    _iter->_virtual_column_exprs[0] =
            make_compound_ctx(TExprOpcode::COMPOUND_OR, reason, Status::OK());
    Status st = _iter->_apply_index_expr();
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_FILE_CORRUPTED) << st.to_string();
}

// A conjunct whose index answers NOT_IMPLEMENTED_ERROR is evaluated row by row. When that status is
// the cancel reason of the query, the scan stops with it instead.
TEST_F(SegmentIteratorApplyIndexExprTest, not_implemented_cancel_reason_stops_the_scan) {
    const Status reason = Status::Error<ErrorCode::NOT_IMPLEMENTED_ERROR>("other operator");
    _runtime_state.cancel(reason);
    _iter->_common_expr_ctxs_push_down.push_back(make_mock_ctx(reason));
    Status st = _iter->_apply_index_expr();
    EXPECT_EQ(st.code(), ErrorCode::NOT_IMPLEMENTED_ERROR) << st.to_string();
}

// An index error that does not fall back is returned as it is, also in a cancelled query.
TEST_F(SegmentIteratorApplyIndexExprTest, cancelled_query_returns_other_index_errors) {
    _runtime_state.cancel(Status::Error<ErrorCode::LIMIT_REACH>("limit reached"));
    _iter->_common_expr_ctxs_push_down.push_back(
            make_mock_ctx(Status::Error<ErrorCode::INTERNAL_ERROR>("internal error")));
    Status st = _iter->_apply_index_expr();
    EXPECT_EQ(st.code(), ErrorCode::INTERNAL_ERROR) << st.to_string();
}

// A scan stopped by the cancel reason of its query found no failure of the segment, so the segment
// cache keeps the segment instead of loading it again. next_batch on this stub segment fails while
// it applies the index expressions.
TEST_F(SegmentIteratorApplyIndexExprTest, cancel_reason_keeps_the_segment_healthy) {
    const Status reason = Status::Error<ErrorCode::LIMIT_REACH>("limit reached");
    _runtime_state.cancel(reason);
    _iter->_common_expr_ctxs_push_down.push_back(make_mock_ctx(reason));
    Block block = _read_schema->create_read_block();
    Status st = _iter->next_batch(&block);
    EXPECT_EQ(st.code(), ErrorCode::LIMIT_REACH) << st.to_string();
    EXPECT_TRUE(_segment->healthy_status().ok()) << _segment->healthy_status().to_string();
}

// SEARCH cannot fall back to rows, so it turns an index error into INVERTED_INDEX_NOT_SUPPORTED,
// but it returns the cancel reason of its query as it is. Here another index of the query failed
// and cancelled it with INVERTED_INDEX_FILE_CORRUPTED, and the BKD read of this healthy segment
// returned that reason, so the segment stays healthy.
TEST_F(SegmentIteratorApplyIndexExprTest, search_cancel_reason_keeps_the_segment_healthy) {
    const Status reason =
            Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("another index is corrupted");
    _runtime_state.cancel(reason);
    SearchOverBkd search(reason, &_runtime_state);
    _iter->_common_expr_ctxs_push_down.push_back(search.ctx());
    Block block = _read_schema->create_read_block();
    Status st = _iter->next_batch(&block);
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_FILE_CORRUPTED) << st.to_string();
    EXPECT_TRUE(_segment->healthy_status().ok()) << _segment->healthy_status().to_string();
}

// A corrupted index of the segment itself fails SEARCH with INVERTED_INDEX_NOT_SUPPORTED, which
// marks the segment unhealthy.
TEST_F(SegmentIteratorApplyIndexExprTest, search_index_corruption_marks_the_segment_unhealthy) {
    SearchOverBkd search(
            Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("bkd_data does not match"),
            &_runtime_state);
    _iter->_common_expr_ctxs_push_down.push_back(search.ctx());
    Block block = _read_schema->create_read_block();
    Status st = _iter->next_batch(&block);
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED) << st.to_string();
    EXPECT_EQ(_segment->healthy_status().code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
}

// In a query cancelled for another reason, a corrupted index of the segment still fails SEARCH
// with INVERTED_INDEX_NOT_SUPPORTED and marks the segment unhealthy.
TEST_F(SegmentIteratorApplyIndexExprTest,
       cancelled_search_marks_the_segment_unhealthy_on_index_corruption) {
    _runtime_state.cancel(Status::Error<ErrorCode::LIMIT_REACH>("limit reached"));
    SearchOverBkd search(
            Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("bkd_data does not match"),
            &_runtime_state);
    _iter->_common_expr_ctxs_push_down.push_back(search.ctx());
    Block block = _read_schema->create_read_block();
    Status st = _iter->next_batch(&block);
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED) << st.to_string();
    EXPECT_EQ(_segment->healthy_status().code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
}

// The query was cancelled with the error of another index, and the BKD index of this segment fails
// with its own error of the same code. That error is not the cancel reason, so SEARCH fails with
// INVERTED_INDEX_NOT_SUPPORTED and marks the segment unhealthy.
TEST_F(SegmentIteratorApplyIndexExprTest,
       search_tells_its_own_error_from_a_cancel_reason_with_the_same_code) {
    _runtime_state.cancel(Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>(
            "SNII BKD index 1 in other.idx: bkd_data does not match"));
    SearchOverBkd search(Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>(
                                 "SNII BKD index 1 in this.idx: bkd_data does not match"),
                         &_runtime_state);
    _iter->_common_expr_ctxs_push_down.push_back(search.ctx());
    Block block = _read_schema->create_read_block();
    Status st = _iter->next_batch(&block);
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED) << st.to_string();
    EXPECT_EQ(_segment->healthy_status().code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
}

// A column predicate whose BKD index fails with its own INVERTED_INDEX_FILE_CORRUPTED is evaluated
// row by row, also when the error of another index with that code cancelled the query.
TEST_F(SegmentIteratorApplyIndexExprTest,
       column_predicate_tells_its_own_error_from_a_cancel_reason_with_the_same_code) {
    _runtime_state.cancel(Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("other index"));
    StatusBkdIndex index(Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("this index"),
                         &_runtime_state);
    std::vector<std::shared_ptr<ColumnPredicate>> remaining;
    Status st = apply_k0_greater_than_5(index, &remaining);
    EXPECT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(remaining.size(), 1);
    EXPECT_EQ(_stats.inverted_index_downgrade_count, 1);
}

// The cancel reason itself stops the scan instead of having the column predicate evaluated row by
// row.
TEST_F(SegmentIteratorApplyIndexExprTest, column_predicate_cancel_reason_is_not_downgraded) {
    const Status reason = Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("other index");
    _runtime_state.cancel(reason);
    StatusBkdIndex index(reason, &_runtime_state);
    std::vector<std::shared_ptr<ColumnPredicate>> remaining;
    Status st = apply_k0_greater_than_5(index, &remaining);
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_FILE_CORRUPTED) << st.to_string();
    EXPECT_EQ(st.msg(), reason.msg());
    EXPECT_TRUE(remaining.empty());
    EXPECT_EQ(_stats.inverted_index_downgrade_count, 0);
}

// A query that orders by score() evaluates an OR with scores. When a child of the OR gets the cancel
// reason of the query, the OR returns it, so the scan stops with it and the segment stays healthy.
TEST_F(SegmentIteratorApplyIndexExprTest, scored_or_cancel_reason_keeps_the_segment_healthy) {
    const Status reason =
            Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("another index is corrupted");
    _runtime_state.cancel(reason);
    _iter->_common_expr_ctxs_push_down.push_back(make_scored_or_ctx(reason, &_runtime_state));
    Block block = _read_schema->create_read_block();
    Status st = _iter->next_batch(&block);
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_FILE_CORRUPTED) << st.to_string();
    EXPECT_TRUE(_segment->healthy_status().ok()) << _segment->healthy_status().to_string();
}

// A child's own error with the code of the cancel reason still leaves the scored OR incomplete, so it
// fails with INVERTED_INDEX_NOT_SUPPORTED and marks the segment unhealthy.
TEST_F(SegmentIteratorApplyIndexExprTest,
       scored_or_tells_a_child_error_from_a_cancel_reason_with_the_same_code) {
    _runtime_state.cancel(Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("other index"));
    _iter->_common_expr_ctxs_push_down.push_back(make_scored_or_ctx(
            Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>("this index"),
            &_runtime_state));
    Block block = _read_schema->create_read_block();
    Status st = _iter->next_batch(&block);
    EXPECT_EQ(st.code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED) << st.to_string();
    EXPECT_EQ(_segment->healthy_status().code(), ErrorCode::INVERTED_INDEX_NOT_SUPPORTED);
}

// Another error of the scan still marks the segment unhealthy.
TEST_F(SegmentIteratorApplyIndexExprTest, index_error_marks_the_segment_unhealthy) {
    _iter->_common_expr_ctxs_push_down.push_back(
            make_mock_ctx(Status::Error<ErrorCode::INTERNAL_ERROR>("internal error")));
    Block block = _read_schema->create_read_block();
    Status st = _iter->next_batch(&block);
    EXPECT_EQ(st.code(), ErrorCode::INTERNAL_ERROR) << st.to_string();
    EXPECT_EQ(_segment->healthy_status().code(), ErrorCode::INTERNAL_ERROR);
}

// Also in a cancelled query, an error other than its cancel reason marks the segment unhealthy.
TEST_F(SegmentIteratorApplyIndexExprTest,
       cancelled_query_marks_the_segment_unhealthy_on_other_errors) {
    _runtime_state.cancel(Status::Error<ErrorCode::LIMIT_REACH>("limit reached"));
    _iter->_common_expr_ctxs_push_down.push_back(
            make_mock_ctx(Status::Error<ErrorCode::INTERNAL_ERROR>("internal error")));
    Block block = _read_schema->create_read_block();
    Status st = _iter->next_batch(&block);
    EXPECT_EQ(st.code(), ErrorCode::INTERNAL_ERROR) << st.to_string();
    EXPECT_EQ(_segment->healthy_status().code(), ErrorCode::INTERNAL_ERROR);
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
