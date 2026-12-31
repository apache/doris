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

// White-box tests for progressive intersection and short-circuit of pushed-down
// conjuncts in SegmentIterator::_apply_index_expr. Once an earlier conjunct's
// index result empties _row_bitmap, the remaining (potentially expensive, e.g.
// MATCH_PHRASE_PREFIX) conjuncts must not be evaluated against the index at
// all; skipped conjuncts stay pushed down so the row-level path keeps their
// semantics over the (now empty) candidate set. Uses the established
// `#define private public` convention of segment_iterator_limit_opt_test.cpp.
#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "common/status.h"
#include "core/data_type/data_type_number.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "runtime/runtime_state.h"
#include "storage/index/ann/ann_index_iterator.h"
#include "storage/index/ann/ann_index_reader.h"
#include "storage/index/ann/ann_topn_runtime.h"
#include "storage/index/inverted/inverted_index_reader.h"
#include "storage/olap_common.h"
#include "storage/tablet/tablet_schema.h"

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#define private public
#define protected public
#include "storage/segment/segment.h"
#include "storage/segment/segment_iterator.h"
#undef private
#undef protected
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

namespace doris::segment_v2 {

namespace {

// A test VExpr that counts evaluations and registers a fixed-cardinality index
// result bitmap, mimicking how real match exprs publish results.
class BitmapEvalExpr : public VExpr {
public:
    // kExact is a regular inverted-index result, which the iterator consumes: the expression is
    // erased from the push-down list. kApproximate is a gram push-down -- a superset of
    // candidate rows that only prunes _row_bitmap while the expression stays pushed down.
    // kApproximateNoBitmap is the default-constructed "no result" shape, which the approximate
    // map is not supposed to hold but which must not crash the reader either. kNone publishes
    // nothing, as an index that could not be used does.
    enum class ResultKind { kNone, kExact, kApproximate, kApproximateNoBitmap };

    explicit BitmapEvalExpr(std::vector<uint32_t> rows, ResultKind kind = ResultKind::kExact)
            : _rows(std::move(rows)), _kind(kind) {
        set_node_type(TExprNodeType::MATCH_PRED);
        _data_type = std::make_shared<DataTypeUInt8>();
    }

    const std::string& expr_name() const override {
        static const std::string kName = "BitmapEvalExpr";
        return kName;
    }

    Status execute(VExprContext*, Block*, int*) const override { return Status::OK(); }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        return Status::OK();
    }

    Status evaluate_inverted_index(VExprContext* context, uint32_t segment_num_rows) override {
        ++_eval_count;
        auto index_context = context->get_index_context();
        if (_kind == ResultKind::kNone) {
            return Status::OK();
        }
        if (_kind == ResultKind::kApproximateNoBitmap) {
            InvertedIndexResultBitmap empty;
            empty.set_approximate(true);
            index_context->set_approx_index_result_for_expr(this, std::move(empty));
            return Status::OK();
        }
        auto data = std::make_shared<roaring::Roaring>();
        for (uint32_t row : _rows) {
            data->add(row);
        }
        InvertedIndexResultBitmap result(std::move(data), std::make_shared<roaring::Roaring>());
        if (_kind == ResultKind::kApproximate) {
            result.set_approximate(true);
            index_context->set_approx_index_result_for_expr(this, std::move(result));
        } else {
            index_context->set_index_result_for_expr(this, std::move(result));
        }
        return Status::OK();
    }

    Status evaluate_ann_range_search(
            const segment_v2::AnnRangeSearchRuntime&,
            const std::vector<std::unique_ptr<segment_v2::IndexIterator>>&,
            const std::vector<ColumnId>&,
            const std::vector<std::unique_ptr<segment_v2::ColumnIterator>>&, size_t,
            roaring::Roaring&, segment_v2::AnnIndexStats&,
            AnnRangeSearchEvaluationResult& result) override {
        ++_ann_eval_count;
        result.executed = false;
        return Status::OK();
    }

    int eval_count() const { return _eval_count; }
    int ann_eval_count() const { return _ann_eval_count; }

private:
    std::vector<uint32_t> _rows;
    ResultKind _kind;
    int _eval_count = 0;
    int _ann_eval_count = 0;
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

// Minimal Segment stub: _apply_index_expr only consults num_rows().
std::shared_ptr<Segment> make_stub_segment(uint32_t num_rows,
                                           const TabletSchemaSPtr& tablet_schema) {
    auto seg = std::make_shared<Segment>(0, RowsetId(), tablet_schema, InvertedIndexFileInfo());
    seg->_num_rows = num_rows;
    return seg;
}

// VExprContext with a BitmapEvalExpr root and an index context to publish into.
struct TestIndexContextStorage {
    std::vector<ColumnId> col_ids {0};
    std::vector<std::unique_ptr<IndexIterator>> index_iters;
    std::vector<IndexFieldNameAndTypePair> storage_types;
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
    ColumnIteratorOptions column_iter_opts;

    std::shared_ptr<IndexExecContext> make_context() {
        return std::make_shared<IndexExecContext>(col_ids, index_iters, storage_types, status_map,
                                                  nullptr, nullptr, column_iter_opts);
    }
};

TestIndexContextStorage& test_index_context_storage() {
    static TestIndexContextStorage storage;
    return storage;
}

VExprContextSPtr make_bitmap_ctx(const std::shared_ptr<BitmapEvalExpr>& expr) {
    auto ctx = std::make_shared<VExprContext>(expr);
    auto index_ctx = test_index_context_storage().make_context();
    ctx->set_index_context(index_ctx);
    return ctx;
}

} // namespace

class SegmentIteratorConjunctShortCircuitTest : public testing::Test {
protected:
    void SetUp() override {
        test_index_context_storage().status_map.clear();
        _tablet_schema = make_tablet_schema();
        _segment = make_stub_segment(100, _tablet_schema);
        _read_schema =
                std::make_shared<Schema>(_tablet_schema->columns(), std::vector<ColumnId> {0});
        _iter = std::make_unique<SegmentIterator>(_segment, _read_schema);

        TQueryOptions query_options;
        query_options.__set_enable_fallback_on_missing_inverted_index(true);
        _runtime_state.set_query_options(query_options);

        _iter->_opts.runtime_state = &_runtime_state;
        _iter->_opts.stats = &_stats;
    }

    std::shared_ptr<Segment> _segment;
    std::shared_ptr<TabletSchema> _tablet_schema;
    SchemaSPtr _read_schema;
    std::unique_ptr<SegmentIterator> _iter;
    RuntimeState _runtime_state;
    OlapReaderStatistics _stats;
};

// Once an earlier conjunct's index result empties the row bitmap, remaining
// conjuncts must not be evaluated against the index. With zero surviving
// rows every remaining conjunct is trivially satisfied, so the whole
// pushed-down list is consumed -- mirroring the column-predicate path and
// keeping both the "all conditions consumed" contract (debug point
// segment_iterator.apply_inverted_index) and the condition-cache digest
// intact.
TEST_F(SegmentIteratorConjunctShortCircuitTest, empty_bitmap_short_circuits_remaining) {
    _iter->_row_bitmap.addRange(0, 100);

    auto empty_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {});
    auto expensive_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {0, 1, 2, 3, 4});
    auto empty_ctx = make_bitmap_ctx(empty_expr);
    auto expensive_ctx = make_bitmap_ctx(expensive_expr);
    _iter->_common_expr_ctxs_push_down = {empty_ctx, expensive_ctx};

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    // The empty result is intersected as soon as it is produced ...
    EXPECT_TRUE(_iter->_row_bitmap.isEmpty());
    // ... so the expensive conjunct is never evaluated against the index ...
    EXPECT_EQ(empty_expr->eval_count(), 1);
    EXPECT_EQ(expensive_expr->eval_count(), 0);
    // ... and the whole list is consumed: zero surviving rows satisfy every
    // remaining conjunct, exactly like the column-predicate short circuit.
    EXPECT_TRUE(_iter->_common_expr_ctxs_push_down.empty());
    // The skip is visible in reader statistics (profile:
    // InvertedIndexConjunctsShortCircuited).
    EXPECT_EQ(_stats.inverted_index_conjuncts_short_circuited, 1);
}

// Once the candidate bitmap is empty, virtual-column MATCH projections must
// not run their whole-segment index evaluation either: with zero surviving
// rows their result column is never materialized, so the postings walk is
// pure waste (SELECT msg MATCH_PHRASE_PREFIX '...' WHERE ns MATCH 'no-hit').
TEST_F(SegmentIteratorConjunctShortCircuitTest, empty_bitmap_skips_virtual_column_projections) {
    _iter->_row_bitmap.addRange(0, 100);

    auto empty_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {});
    auto projection_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {1, 2});
    _iter->_common_expr_ctxs_push_down = {make_bitmap_ctx(empty_expr)};
    _iter->_virtual_column_exprs[0] = make_bitmap_ctx(projection_expr);

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    EXPECT_TRUE(_iter->_row_bitmap.isEmpty());
    EXPECT_EQ(projection_expr->eval_count(), 0);
}

// The ANN range-search pass iterates the same conjunct list; on an empty
// bitmap a range search cannot produce rows, so with the small-candidate
// fallback thresholds disabled it must still not load or search the index.
TEST_F(SegmentIteratorConjunctShortCircuitTest, empty_bitmap_skips_ann_range_search) {
    _iter->_row_bitmap.addRange(0, 100);

    auto empty_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {});
    auto ann_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {1, 2});
    // The short circuit keeps the second conjunct away from the inverted-index
    // loop; only the ANN pass below it iterates the (uncleared) list.
    _iter->_common_expr_ctxs_push_down = {make_bitmap_ctx(empty_expr), make_bitmap_ctx(ann_expr)};

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    EXPECT_TRUE(_iter->_row_bitmap.isEmpty());
    EXPECT_EQ(ann_expr->ann_eval_count(), 0);
}

// An indexed prefix that empties the bitmap proves the WHOLE conjunction
// false, which is exactly what the condition cache wants to remember. The
// consumed-list clear must therefore keep the digest alive (an empty result
// is correct for the full conjunction) instead of letting the empty list
// zero it, which would silently drop the all-false cache entry that repeated
// scans relied on before the short circuit existed.
TEST_F(SegmentIteratorConjunctShortCircuitTest, exhausted_prefix_preserves_condition_cache_digest) {
    _iter->_row_bitmap.addRange(0, 100);
    _iter->_opts.condition_cache_digest = 12345;
    TQueryOptions query_options;
    query_options.__set_enable_fallback_on_missing_inverted_index(true);
    query_options.__set_enable_inverted_index_query(true);
    _runtime_state.set_query_options(query_options);

    auto empty_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {});
    auto residual_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {0, 1});
    _iter->_common_expr_ctxs_push_down = {make_bitmap_ctx(empty_expr),
                                          make_bitmap_ctx(residual_expr)};

    ASSERT_TRUE(_iter->_get_row_ranges_by_column_conditions().ok());

    EXPECT_TRUE(_iter->_row_bitmap.isEmpty());
    EXPECT_TRUE(_iter->_common_expr_ctxs_push_down.empty());
    EXPECT_EQ(_iter->_opts.condition_cache_digest, 12345)
            << "the all-false result is valid for the full conjunction and must stay cacheable";
}

// Counter-case guarding against an over-wide digest fix: when every conjunct
// is consumed normally (no short circuit, surviving rows remain), the digest
// still zeroes exactly as before -- the preserved digest is only for the
// proved-empty conjunction.
TEST_F(SegmentIteratorConjunctShortCircuitTest, fully_consumed_conjuncts_still_zero_digest) {
    _iter->_row_bitmap.addRange(0, 100);
    _iter->_opts.condition_cache_digest = 12345;
    TQueryOptions query_options;
    query_options.__set_enable_fallback_on_missing_inverted_index(true);
    query_options.__set_enable_inverted_index_query(true);
    _runtime_state.set_query_options(query_options);

    auto first_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {1, 2, 3});
    auto second_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {2, 3, 4});
    _iter->_common_expr_ctxs_push_down = {make_bitmap_ctx(first_expr),
                                          make_bitmap_ctx(second_expr)};

    ASSERT_TRUE(_iter->_get_row_ranges_by_column_conditions().ok());

    EXPECT_EQ(_iter->_row_bitmap.cardinality(), 2);
    EXPECT_TRUE(_iter->_common_expr_ctxs_push_down.empty());
    EXPECT_EQ(_iter->_opts.condition_cache_digest, 0);
}

// ANN TopN falls back before touching the index once the candidate bitmap is
// empty: there is nothing to select, and the veto that residual conjuncts
// used to provide is gone after the consumed-list clear. The fixture leaves
// _index_iterators empty, so reaching past the guard would index out of
// bounds -- passing proves the guard runs before any ANN state is touched.
TEST_F(SegmentIteratorConjunctShortCircuitTest, empty_bitmap_skips_ann_topn) {
    auto order_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {});
    _iter->_ann_topn_runtime =
            std::make_shared<AnnTopNRuntime>(true, 10, make_bitmap_ctx(order_expr));

    ASSERT_TRUE(_iter->_apply_ann_topn_predicate().ok());
}

// Missing query vectors must fall back before accessing ANN readers or validating dimensions.
TEST_F(SegmentIteratorConjunctShortCircuitTest,
       missing_query_preserves_candidates_for_scalar_topn) {
    auto order_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {});
    auto runtime = std::make_shared<AnnTopNRuntime>(true, 10, make_bitmap_ctx(order_expr));
    runtime->_src_column_idx = 0;
    runtime->_dest_column_idx = 0;
    runtime->_metric_type = AnnIndexMetric::L2;
    runtime->_query_array = ColumnFloat32::create();
    _iter->_ann_topn_runtime = std::move(runtime);
    _iter->_row_bitmap.addRange(0, 100);
    _iter->_need_read_data_indices[0] = false;

    ASSERT_TRUE(_iter->_apply_ann_topn_predicate().ok());
    EXPECT_TRUE(_iter->_need_read_data_indices[0]);
    EXPECT_EQ(_iter->_row_bitmap.cardinality(), 100);
    EXPECT_EQ(_stats.ann_fall_back_brute_force_cnt, 1);
}

TEST_F(SegmentIteratorConjunctShortCircuitTest,
       ann_k_covering_candidates_preserves_bitmap_for_scalar_topn) {
    class UnloadedAnnIterator : public AnnIndexIterator {
    public:
        explicit UnloadedAnnIterator(const IndexReaderPtr& reader) : AnnIndexIterator(reader) {}
        Status load_index() override {
            ++load_calls;
            return Status::InternalError("ANN index load reached");
        }
        int load_calls = 0;
    };
    TabletIndex meta;
    meta._properties = {{"index_type", "hnsw"}, {"metric_type", "l2_distance"}, {"dim", "1"}};
    auto reader = std::make_shared<AnnIndexReader>(&meta, nullptr, 100);
    auto iterator = std::make_unique<UnloadedAnnIterator>(reader);
    auto* unloaded_iterator = iterator.get();
    _iter->_index_iterators.resize(1);
    _iter->_index_iterators[0] = std::move(iterator);
    // The segment has 100 rows, but earlier filtering left only these 42 candidates.
    _iter->_row_bitmap.addRange(10, 52);
    const auto candidates = _iter->_row_bitmap;
    const size_t int_max = std::numeric_limits<int>::max();
    const std::vector<std::pair<size_t, bool>> cases = {{41, false},
                                                        {42, true},
                                                        {43, true},
                                                        {int_max, true},
                                                        {int_max + 1, true},
                                                        {size_t {1} << 32, true},
                                                        {(size_t {1} << 32) + 1, true}};
    for (const auto& [limit, should_fallback] : cases) {
        SCOPED_TRACE(limit);
        auto order_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {});
        auto runtime = std::make_shared<AnnTopNRuntime>(true, limit, make_bitmap_ctx(order_expr));
        runtime->_user_params.ann_index_max_distance_computations = 0;
        runtime->_src_column_idx = 0;
        runtime->_dest_column_idx = 0;
        runtime->_metric_type = AnnIndexMetric::L2;
        runtime->_query_array = ColumnFloat32::create(1);
        _iter->_ann_topn_runtime = std::move(runtime);
        _iter->_need_read_data_indices[0] = false;
        const auto fallbacks = _stats.ann_fall_back_brute_force_cnt;
        unloaded_iterator->load_calls = 0;

        auto status = _iter->_apply_ann_topn_predicate();
        if (should_fallback) {
            ASSERT_TRUE(status.ok()) << status;
            EXPECT_EQ(unloaded_iterator->load_calls, 0);
            EXPECT_TRUE(_iter->_need_read_data_indices[0]);
            EXPECT_EQ(_stats.ann_fall_back_brute_force_cnt, fallbacks + 1);
        } else {
            // k below the candidate count must still take the index path.
            EXPECT_FALSE(status.ok());
            EXPECT_EQ(unloaded_iterator->load_calls, 1);
            EXPECT_FALSE(_iter->_need_read_data_indices[0]);
            EXPECT_EQ(_stats.ann_fall_back_brute_force_cnt, fallbacks);
        }
        EXPECT_TRUE(_iter->_row_bitmap == candidates);
        EXPECT_EQ(_stats.ann_topn_fallback_by_small_candidate_cnt, 0);
    }
}

// A conjunct whose index result does not empty the bitmap must not stop
// evaluation of the following conjuncts; consumed results are intersected
// progressively.
TEST_F(SegmentIteratorConjunctShortCircuitTest, progressive_intersection_keeps_going) {
    _iter->_row_bitmap.addRange(0, 100);

    auto first_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {1, 2, 3, 50, 60});
    auto second_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {2, 3, 4});
    auto first_ctx = make_bitmap_ctx(first_expr);
    auto second_ctx = make_bitmap_ctx(second_expr);
    _iter->_common_expr_ctxs_push_down = {first_ctx, second_ctx};

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    EXPECT_EQ(first_expr->eval_count(), 1);
    EXPECT_EQ(second_expr->eval_count(), 1);
    // {1,2,3,50,60} intersected with {2,3,4} is {2,3}.
    EXPECT_EQ(_iter->_row_bitmap.cardinality(), 2);
    EXPECT_TRUE(_iter->_row_bitmap.contains(2));
    EXPECT_TRUE(_iter->_row_bitmap.contains(3));
    // Both conjuncts were fully consumed by the index; nothing was skipped.
    EXPECT_TRUE(_iter->_common_expr_ctxs_push_down.empty());
    EXPECT_EQ(_stats.inverted_index_conjuncts_short_circuited, 0);
}

// ---------------------------------------------------------------------------------------------
// _apply_approx_index_result: the single door through which an approximate (superset) index
// result reaches _row_bitmap.
// ---------------------------------------------------------------------------------------------

// An approximate result narrows the candidate rows and does nothing else: the expression stays
// in _common_expr_ctxs_push_down, because rows inside the bitmap have not been proved to match
// and _execute_common_expr still has to re-verify every one of them. The two gram profile
// counters account for what survived and what was pruned.
TEST_F(SegmentIteratorConjunctShortCircuitTest, approx_result_narrows_bitmap_but_keeps_the_expr) {
    _iter->_row_bitmap.addRange(0, 10);

    auto approx_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {1, 3, 5, 42},
                                                        BitmapEvalExpr::ResultKind::kApproximate);
    _iter->_common_expr_ctxs_push_down = {make_bitmap_ctx(approx_expr)};

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    EXPECT_EQ(_iter->_row_bitmap.cardinality(), 3);
    EXPECT_TRUE(_iter->_row_bitmap.contains(1));
    EXPECT_TRUE(_iter->_row_bitmap.contains(3));
    EXPECT_TRUE(_iter->_row_bitmap.contains(5));
    EXPECT_EQ(_iter->_common_expr_ctxs_push_down.size(), 1)
            << "an approximate result must never consume the expression";
    EXPECT_EQ(_stats.gram_index_candidate_rows, 3);
    EXPECT_EQ(_stats.rows_gram_index_filtered, 7);
}

TEST_F(SegmentIteratorConjunctShortCircuitTest, approx_candidates_count_final_index_bitmap_once) {
    _iter->_row_bitmap.addRange(0, 100);
    auto rows_below = [](uint32_t end) {
        std::vector<uint32_t> rows;
        for (uint32_t row = 0; row < end; ++row) {
            rows.push_back(row);
        }
        return rows;
    };

    auto first_approx = std::make_shared<BitmapEvalExpr>(rows_below(80),
                                                         BitmapEvalExpr::ResultKind::kApproximate);
    auto first_exact = std::make_shared<BitmapEvalExpr>(rows_below(60));
    auto second_approx = std::make_shared<BitmapEvalExpr>(rows_below(50),
                                                          BitmapEvalExpr::ResultKind::kApproximate);
    auto last_exact = std::make_shared<BitmapEvalExpr>(rows_below(10));
    _iter->_common_expr_ctxs_push_down = {
            make_bitmap_ctx(first_approx), make_bitmap_ctx(first_exact),
            make_bitmap_ctx(second_approx), make_bitmap_ctx(last_exact)};

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    EXPECT_EQ(_iter->_row_bitmap.cardinality(), 10);
    EXPECT_EQ(_iter->_common_expr_ctxs_push_down.size(), 2);
    EXPECT_EQ(_stats.gram_index_candidate_rows, 10);
    EXPECT_EQ(_stats.rows_gram_index_filtered, 30);
}

// An approximate result that prunes nothing still counts its candidates and reports zero rows
// filtered, rather than a negative number from the unsigned difference.
TEST_F(SegmentIteratorConjunctShortCircuitTest, approx_result_that_prunes_nothing_filters_none) {
    _iter->_row_bitmap.addRange(0, 3);

    auto approx_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {0, 1, 2, 3},
                                                        BitmapEvalExpr::ResultKind::kApproximate);
    _iter->_common_expr_ctxs_push_down = {make_bitmap_ctx(approx_expr)};

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    EXPECT_EQ(_iter->_row_bitmap.cardinality(), 3);
    EXPECT_EQ(_stats.gram_index_candidate_rows, 3);
    EXPECT_EQ(_stats.rows_gram_index_filtered, 0);
}

// Nothing was published for this expression: the index could not be used, which may only cost
// the acceleration. Every row survives and neither counter moves.
TEST_F(SegmentIteratorConjunctShortCircuitTest, no_published_result_leaves_the_bitmap_untouched) {
    _iter->_row_bitmap.addRange(0, 4);

    auto silent_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {1},
                                                        BitmapEvalExpr::ResultKind::kNone);
    _iter->_common_expr_ctxs_push_down = {make_bitmap_ctx(silent_expr)};

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    EXPECT_EQ(_iter->_row_bitmap.cardinality(), 4);
    EXPECT_EQ(_iter->_common_expr_ctxs_push_down.size(), 1);
    EXPECT_EQ(_stats.gram_index_candidate_rows, 0);
    EXPECT_EQ(_stats.rows_gram_index_filtered, 0);
}

// A default-constructed InvertedIndexResultBitmap carries a null data bitmap. It is not a shape
// the approximate map is meant to hold, but dereferencing it would be a segfault, so the null
// check has to turn it into "no pruning" instead.
TEST_F(SegmentIteratorConjunctShortCircuitTest, approx_result_without_a_bitmap_prunes_nothing) {
    _iter->_row_bitmap.addRange(0, 4);

    auto approx_expr = std::make_shared<BitmapEvalExpr>(
            std::vector<uint32_t> {1}, BitmapEvalExpr::ResultKind::kApproximateNoBitmap);
    _iter->_common_expr_ctxs_push_down = {make_bitmap_ctx(approx_expr)};

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    EXPECT_EQ(_iter->_row_bitmap.cardinality(), 4);
    EXPECT_EQ(_iter->_common_expr_ctxs_push_down.size(), 1);
    EXPECT_EQ(_stats.gram_index_candidate_rows, 0);
    EXPECT_EQ(_stats.rows_gram_index_filtered, 0);
}

// The contrast that pins the two paths apart: an exact result is consumed -- the expression
// leaves the push-down list because the index decided every row -- and it must not show up on
// the gram counters, which describe approximate pruning only.
TEST_F(SegmentIteratorConjunctShortCircuitTest, exact_result_consumes_and_skips_gram_counters) {
    _iter->_row_bitmap.addRange(0, 5);

    auto exact_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {1, 3});
    _iter->_common_expr_ctxs_push_down = {make_bitmap_ctx(exact_expr)};

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    EXPECT_EQ(_iter->_row_bitmap.cardinality(), 2);
    EXPECT_TRUE(_iter->_common_expr_ctxs_push_down.empty())
            << "an exact result must consume the expression";
    EXPECT_EQ(_stats.gram_index_candidate_rows, 0);
    EXPECT_EQ(_stats.rows_gram_index_filtered, 0);
}

// An approximate conjunct that empties the candidate set short-circuits exactly like an exact
// one: zero rows satisfy the whole conjunction, so the remaining conjuncts are never evaluated
// and the list is cleared, while the counters still describe what the approximate result did.
TEST_F(SegmentIteratorConjunctShortCircuitTest, approx_result_emptying_the_bitmap_short_circuits) {
    _iter->_row_bitmap.addRange(0, 3);

    auto approx_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {7, 8},
                                                        BitmapEvalExpr::ResultKind::kApproximate);
    auto expensive_expr = std::make_shared<BitmapEvalExpr>(std::vector<uint32_t> {0, 1});
    _iter->_common_expr_ctxs_push_down = {make_bitmap_ctx(approx_expr),
                                          make_bitmap_ctx(expensive_expr)};

    ASSERT_TRUE(_iter->_apply_index_expr().ok());

    EXPECT_TRUE(_iter->_row_bitmap.isEmpty());
    EXPECT_EQ(expensive_expr->eval_count(), 0);
    EXPECT_TRUE(_iter->_common_expr_ctxs_push_down.empty());
    EXPECT_TRUE(_iter->_index_conjuncts_proved_empty);
    EXPECT_EQ(_stats.gram_index_candidate_rows, 0);
    EXPECT_EQ(_stats.rows_gram_index_filtered, 3);
}

} // namespace doris::segment_v2
