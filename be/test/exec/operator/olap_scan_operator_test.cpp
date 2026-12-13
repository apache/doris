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

#include "exec/operator/olap_scan_operator.h"

#include <gtest/gtest.h>

#include <array>
#include <memory>
#include <optional>
#include <tuple>

#include "common/object_pool.h"
#include "core/column/column_const.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "exec/pipeline/thrift_builder.h"
#include "exprs/hybrid_set.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vtopn_pred.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gen_cpp/QueryCache_types.h"
#include "runtime/query_context.h"
#include "runtime/runtime_predicate.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/rowset/beta_rowset.h"
#include "testutil/column_helper.h"
#include "testutil/desc_tbl_builder.h"
#include "testutil/mock/mock_fn_call.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"

namespace doris {

class OlapScanOperatorChangelogPushDownTest : public testing::Test {
protected:
    void SetUp() override {
        _state = std::make_shared<MockRuntimeState>();

        DescriptorTblBuilder desc_builder(&_pool);
        desc_builder.declare_tuple()
                << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(), "k1"}
                << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(), "v1"};
        _descs = desc_builder.build();
        ASSERT_NE(_descs, nullptr);

        auto* tuple_desc = _descs->get_tuple_descriptor(0);
        ASSERT_NE(tuple_desc, nullptr);
        ASSERT_EQ(tuple_desc->slots().size(), 2);
        _key_slot = tuple_desc->slots()[0];
        _value_slot = tuple_desc->slots()[1];

        TOlapScanNode olap_scan_node;
        olap_scan_node.__set_tuple_id(0);
        olap_scan_node.__set_keyType(TKeysType::UNIQUE_KEYS);
        olap_scan_node.__set_key_column_name({"k1"});
        olap_scan_node.__set_key_column_type({TPrimitiveType::INT});

        TPlanNode plan_node;
        plan_node.__set_node_id(0);
        plan_node.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
        plan_node.__set_num_children(0);
        plan_node.__set_row_tuples({0});
        plan_node.__set_olap_scan_node(olap_scan_node);

        _parent = std::make_shared<OlapScanOperatorX>(&_pool, plan_node, 0, *_descs, 1,
                                                      TQueryCacheParam {});
        _local_state = OlapScanLocalState::create_shared(_state.get(), _parent.get());

        auto range = std::make_unique<TPaloScanRange>();
        range->__set_changelog_scan_type(TChangelogScanType::MIN_DELTA);
        _local_state->_scan_ranges.push_back(std::move(range));
        ASSERT_TRUE(_local_state->_is_changelog_merge_scan());
    }

    ObjectPool _pool;
    DescriptorTbl* _descs = nullptr;
    SlotDescriptor* _key_slot = nullptr;
    SlotDescriptor* _value_slot = nullptr;
    std::shared_ptr<MockRuntimeState> _state;
    std::shared_ptr<OlapScanOperatorX> _parent;
    std::shared_ptr<OlapScanLocalState> _local_state;
};

TEST_F(OlapScanOperatorChangelogPushDownTest, MergeScanPushesDownOnlyKeyColumns) {
    EXPECT_TRUE(_local_state->can_push_down_column_predicate(_key_slot));
    EXPECT_FALSE(_local_state->can_push_down_column_predicate(_value_slot));
}

TEST_F(OlapScanOperatorChangelogPushDownTest, AppendOnlyKeepsValuePredicatePushDown) {
    _local_state->_scan_ranges[0]->__set_changelog_scan_type(TChangelogScanType::APPEND_ONLY);
    ASSERT_FALSE(_local_state->_is_changelog_merge_scan());

    EXPECT_TRUE(_local_state->can_push_down_column_predicate(_key_slot));
    EXPECT_TRUE(_local_state->can_push_down_column_predicate(_value_slot));
}

class OlapScanLikeConstantPatternTest : public OlapScanOperatorChangelogPushDownTest {
protected:
    void check_pattern(bool wrap_const, uint8_t is_null, const std::string& value, bool opposite) {
        ColumnPtr column = ColumnHelper::create_nullable_column<DataTypeString>({value}, {is_null});
        if (wrap_const) {
            column = ColumnConst::create(column, 1);
        }
        auto pattern = MockFnCall::create("pattern");
        pattern->_mock_is_constant = true;
        pattern->_data_type = make_nullable(std::make_shared<DataTypeString>());
        pattern->set_const_expr_col(std::move(column));
        auto like = MockFnCall::create("like");
        like->add_child(std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeString>()));
        like->add_child(pattern);
        VExprSPtr root = like;
        if (opposite) {
            auto not_expr = MockFnCall::create("not");
            not_expr->_node_type = TExprNodeType::COMPOUND_PRED;
            not_expr->add_child(like);
            root = not_expr;
        }
        auto ctx = VExprContext::create_shared(root);
        like->_fn_context_index = ctx->register_function_context(
                _state.get(), make_nullable(std::make_shared<DataTypeBool>()),
                {std::make_shared<DataTypeString>(), pattern->data_type()});
        auto pdt = PushDownType::ACCEPTABLE;
        StringRef constant_str;
        FunctionContext* fn_ctx = nullptr;
        auto st = _local_state->_should_push_down_function_filter(like.get(), ctx.get(),
                                                                  &constant_str, &fn_ctx, pdt);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_EQ(pdt, is_null ? PushDownType::UNACCEPTABLE : PushDownType::ACCEPTABLE);
        if (is_null) {
            check_expression_fallback(ctx.get());
        } else {
            EXPECT_EQ(constant_str.to_string(), value);
            EXPECT_EQ(fn_ctx, ctx->fn_context(like->_fn_context_index));
        }
    }

    void check_expression_fallback(VExprContext* ctx) {
        // Rejecting pushdown must leave both LIKE and NOT LIKE for expression evaluation.
        std::vector<std::shared_ptr<ColumnPredicate>> predicates;
        auto pdt = PushDownType::UNACCEPTABLE;
        auto st = _local_state->_normalize_function_filters(ctx, _key_slot, predicates, &pdt);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_TRUE(predicates.empty());
        EXPECT_EQ(pdt, PushDownType::UNACCEPTABLE);
    }
};

TEST_F(OlapScanLikeConstantPatternTest, NullPatternsRetainExpressionEvaluation) {
    for (bool wrap_const : {false, true}) {
        for (bool opposite : {false, true}) {
            check_pattern(wrap_const, 1, "", opposite);
            // A nonempty NULL payload must never be read as a LIKE pattern.
            check_pattern(wrap_const, 1, "ignored%", opposite);
        }
    }
}

TEST_F(OlapScanLikeConstantPatternTest, EmptyAndNonemptyPatternsRemainPushable) {
    for (bool wrap_const : {false, true}) {
        check_pattern(wrap_const, 0, "", false);
        check_pattern(wrap_const, 0, "prefix%", false);
    }
}

TEST_F(OlapScanLikeConstantPatternTest, BinaryPredicatePreservesNullConstant) {
    for (bool wrap_const : {false, true}) {
        ColumnPtr column = ColumnHelper::create_nullable_column<DataTypeInt32>({42}, {1});
        if (wrap_const) {
            column = ColumnConst::create(column, 1);
        }
        auto constant = MockFnCall::create("constant");
        constant->_mock_is_constant = true;
        constant->set_const_expr_col(std::move(column));
        auto eq = MockFnCall::create("eq");
        eq->add_child(std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt32>()));
        eq->add_child(constant);
        auto ctx = VExprContext::create_shared(eq);
        Field value;
        EXPECT_EQ(_local_state->_should_push_down_binary_predicate(eq.get(), ctx.get(), value,
                                                                   {"eq"}),
                  PushDownType::ACCEPTABLE);
        EXPECT_TRUE(value.is_null());
    }
}

class OlapScanOperatorTsoPruningTest : public OlapScanOperatorChangelogPushDownTest {
protected:
    void SetUp() override {
        OlapScanOperatorChangelogPushDownTest::SetUp();
        // Match prepare()'s tablet slots, but leave the tablets null so the empty-source
        // tests still verify that TSO pruning finishes without accessing a tablet.
        _local_state->_tablets.resize(_local_state->_scan_ranges.size());
        _parent->_olap_scan_node.__set_read_changelog(true);
        _profile = std::make_unique<RuntimeProfile>("TsoPruningTest");
        _local_state->_scanner_init_timer = ADD_TIMER(_profile, "ScannerInitTime");
        _local_state->_rowset_tso_prune_timer = ADD_TIMER(_profile, "RowsetTsoPruneTime");
        _local_state->_rowsets_pruned_by_tso_counter =
                ADD_COUNTER(_profile, "RowsetsPrunedByTso", TUnit::UNIT);
        _local_state->_segments_pruned_by_tso_counter =
                ADD_COUNTER(_profile, "SegmentsPrunedByTso", TUnit::UNIT);
        _local_state->_tablets_pruned_by_tso_counter =
                ADD_COUNTER(_profile, "TabletsPrunedByTso", TUnit::UNIT);
        _local_state->_scan_dependency = Dependency::create_shared(0, 0, "Scan", false);
    }

    RowsetReaderSharedPtr make_reader(std::optional<TsoRange> tso, int64_t segments = 1,
                                      int64_t rows = 1) {
        auto meta = std::make_shared<RowsetMeta>();
        meta->set_version(tso && tso->start_tso() == tso->end_tso() ? Version(2, 2)
                                                                    : Version(2, 4));
        meta->set_num_segments(segments);
        meta->set_num_rows(rows);
        if (tso) {
            meta->set_commit_tso(*tso);
        }
        auto rowset = std::make_shared<BetaRowset>(std::make_shared<TabletSchema>(), meta,
                                                   "/nonexistent/tso_pruning_test");
        RowsetReaderSharedPtr reader;
        EXPECT_TRUE(rowset->create_reader(&reader).ok());
        return reader;
    }

    std::unique_ptr<RuntimeProfile> _profile;
};

TEST_F(OlapScanOperatorTsoPruningTest, HalfOpenBoundsPreserveOverlappingAndUnknownRowsets) {
    TPaloScanRange range;
    range.__set_start_tso(100);
    range.__set_end_tso(200);

    auto before = make_reader(TsoRange {99, 99}, 2);
    auto lower = make_reader(TsoRange {100, 100});
    auto inside = make_reader(TsoRange {199, 199}, 3);
    auto upper = make_reader(TsoRange {200, 200}, 4);
    auto compacted_before = make_reader(TsoRange {10, 99}, 2);
    auto touches_lower = make_reader(TsoRange {90, 100}, 3);
    auto compacted_inside = make_reader(TsoRange {120, 170}, 2);
    auto spans_window = make_reader(TsoRange {0, 250}, 6);
    auto compacted_after = make_reader(TsoRange {200, 250}, 5);
    auto missing = make_reader(std::nullopt, 2);
    auto unknown_lower = make_reader(TsoRange {-1, 170});
    auto unknown_upper = make_reader(TsoRange {100, -1});

    TabletReadSource source;
    for (const auto& reader :
         {before, lower, inside, upper, compacted_before, touches_lower, compacted_inside,
          spans_window, compacted_after, missing, unknown_lower, unknown_upper}) {
        source.rs_splits.emplace_back(reader);
    }
    // Pruning the data source must not discard separately captured delete predicates.
    source.delete_predicates.push_back(before->rowset()->rowset_meta());
    _local_state->_prune_rowsets_by_tso(range, source);

    const std::vector<RowsetReaderSharedPtr> expected {
            lower,        inside,  touches_lower, compacted_inside,
            spans_window, missing, unknown_lower, unknown_upper};
    ASSERT_EQ(source.rs_splits.size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(source.rs_splits[i].rs_reader, expected[i]);
    }
    ASSERT_EQ(source.delete_predicates.size(), 1);
    EXPECT_EQ(source.delete_predicates.front(), before->rowset()->rowset_meta());
    EXPECT_EQ(_local_state->_rowsets_pruned_by_tso_counter->value(), 4);
    EXPECT_EQ(_local_state->_segments_pruned_by_tso_counter->value(), 13);
}

TEST_F(OlapScanOperatorTsoPruningTest, LowerBoundOnly) {
    TPaloScanRange range;
    range.__set_start_tso(100);
    TabletReadSource source;
    auto at_lower = make_reader(TsoRange {100, 100});
    auto later = make_reader(TsoRange {200, 200});
    source.rs_splits.emplace_back(make_reader(TsoRange {99, 99}));
    source.rs_splits.emplace_back(at_lower);
    source.rs_splits.emplace_back(later);

    _local_state->_prune_rowsets_by_tso(range, source);

    ASSERT_EQ(source.rs_splits.size(), 2);
    EXPECT_EQ(source.rs_splits[0].rs_reader, at_lower);
    EXPECT_EQ(source.rs_splits[1].rs_reader, later);
    EXPECT_EQ(_local_state->_rowsets_pruned_by_tso_counter->value(), 1);
}

TEST_F(OlapScanOperatorTsoPruningTest, UpperBoundOnly) {
    TPaloScanRange range;
    range.__set_end_tso(100);
    TabletReadSource source;
    auto earlier = make_reader(TsoRange {99, 99});
    source.rs_splits.emplace_back(earlier);
    source.rs_splits.emplace_back(make_reader(TsoRange {100, 100}));
    source.rs_splits.emplace_back(make_reader(TsoRange {200, 200}));

    _local_state->_prune_rowsets_by_tso(range, source);

    ASSERT_EQ(source.rs_splits.size(), 1);
    EXPECT_EQ(source.rs_splits.front().rs_reader, earlier);
    EXPECT_EQ(_local_state->_rowsets_pruned_by_tso_counter->value(), 2);
}

TEST_F(OlapScanOperatorTsoPruningTest, NoBoundsPreservesAllRowsets) {
    TPaloScanRange range;
    TabletReadSource source;
    source.rs_splits.emplace_back(make_reader(TsoRange {100, 100}));
    source.rs_splits.emplace_back(make_reader(std::nullopt));

    _local_state->_prune_rowsets_by_tso(range, source);

    EXPECT_EQ(source.rs_splits.size(), 2);
    EXPECT_EQ(_local_state->_rowsets_pruned_by_tso_counter->value(), 0);
    EXPECT_EQ(_local_state->_segments_pruned_by_tso_counter->value(), 0);
}

TEST_F(OlapScanOperatorTsoPruningTest, EmptyWindowSkipsScannersAndSignalsEos) {
    auto& range = *_local_state->_scan_ranges.front();
    range.__set_changelog_scan_type(TChangelogScanType::DETAIL);
    range.__set_start_tso(100);
    range.__set_end_tso(200);
    _local_state->_read_sources.resize(1);
    auto& source = _local_state->_read_sources.front();
    source.rs_splits.emplace_back(make_reader(TsoRange {99, 99}, 2));
    source.rs_splits.emplace_back(make_reader(TsoRange {200, 200}, 3));

    // There are no tablet or segment files. Successful preparation proves that the
    // fully pruned source is not recaptured or passed to a scanner for initialization.
    EXPECT_TRUE(_local_state->_prepare_scanners().ok());

    EXPECT_TRUE(_local_state->_scanners.empty());
    EXPECT_TRUE(_local_state->_eos);
    EXPECT_EQ(_local_state->_scan_dependency->is_blocked_by(nullptr), nullptr);
    EXPECT_EQ(_local_state->_rowsets_pruned_by_tso_counter->value(), 2);
    EXPECT_EQ(_local_state->_segments_pruned_by_tso_counter->value(), 5);
    EXPECT_EQ(_local_state->_tablets_pruned_by_tso_counter->value(), 1);
}

TEST_F(OlapScanOperatorTsoPruningTest, EmptyBootstrapDoesNotStartMinDeltaScanner) {
    auto& range = *_local_state->_scan_ranges.front();
    range.__set_start_tso(100);
    range.__set_end_tso(200);
    _local_state->_read_sources.resize(1);
    auto& source = _local_state->_read_sources.front();
    source.rs_splits.emplace_back(make_reader(std::nullopt, 0, 0));
    source.rs_splits.emplace_back(make_reader(TsoRange {99, 99}, 2));

    EXPECT_TRUE(_local_state->_prepare_scanners().ok());

    EXPECT_TRUE(_local_state->_scanners.empty());
    EXPECT_TRUE(_local_state->_eos);
    EXPECT_EQ(_local_state->_scan_dependency->is_blocked_by(nullptr), nullptr);
    EXPECT_EQ(_local_state->_rowsets_pruned_by_tso_counter->value(), 1);
    EXPECT_EQ(_local_state->_segments_pruned_by_tso_counter->value(), 2);
    EXPECT_EQ(_local_state->_tablets_pruned_by_tso_counter->value(), 1);
}

class OlapScanRuntimePredicateTest : public testing::TestWithParam<std::tuple<bool, bool>> {
protected:
    void SetUp() override {
        _state = std::make_shared<MockRuntimeState>();
        DescriptorTblBuilder desc_builder(&_pool);
        desc_builder.declare_tuple()
                << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(), "k1"};
        _descs = desc_builder.build();
        _slot = _descs->get_tuple_descriptor(0)->slots()[0];

        TOlapScanNode scan_node;
        scan_node.__set_tuple_id(0);
        scan_node.__set_keyType(TKeysType::DUP_KEYS);
        scan_node.__set_key_column_name({"k1"});
        scan_node.__set_key_column_type({TPrimitiveType::INT});
        TPlanNode plan_node;
        plan_node.__set_node_id(0);
        plan_node.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
        plan_node.__set_num_children(0);
        plan_node.__set_row_tuples({0});
        plan_node.__set_limit(-1);
        plan_node.__set_olap_scan_node(scan_node);
        _parent = std::make_shared<OlapScanOperatorX>(&_pool, plan_node, 0, *_descs, 1,
                                                      TQueryCacheParam {});
        _parent->_push_down_agg_type = TPushAggOp::NONE;
        _parent->_colname_to_slot_id = {{"k1", _slot->id()}};
        // The normalization capability check needs a physical column UID, without opening tablets.
        TColumn column;
        column.__set_col_unique_id(0);
        _parent->_olap_scan_node.__set_columns_desc({column});
        _local_state = OlapScanLocalState::create_shared(_state.get(), _parent.get());
        _local_state->_custom_profile = std::make_unique<RuntimeProfile>("RuntimePredicateTest");

        TTopnFilterDesc desc;
        desc.__set_source_node_id(10);
        desc.__set_is_asc(std::get<0>(GetParam()));
        desc.__set_null_first(false);
        desc.__set_target_node_id_to_target_expr(
                {{0, TRuntimeFilterDescBuilder::get_default_expr()}});
        _state->get_query_ctx()->init_runtime_predicates({desc});
        _runtime_predicate = &_state->get_query_ctx()->get_runtime_predicate(10);
        _runtime_predicate->set_detected_source();
        ASSERT_TRUE(_runtime_predicate->init_target(0, {{_slot->id(), _slot}}, 0).ok());
        _shared_predicate = _runtime_predicate->get_predicate(0);
        if (std::get<1>(GetParam())) {
            ASSERT_TRUE(_runtime_predicate
                                ->update(Field::create_field<TYPE_INT>(
                                        std::get<0>(GetParam()) ? 60 : 40))
                                .ok());
        }
    }

    void check_retained(ColumnValueRange<TYPE_INT> range,
                        std::shared_ptr<ColumnPredicate> static_predicate = nullptr) {
        auto& predicates = _local_state->_slot_id_to_predicates[_slot->id()];
        if (static_predicate) {
            predicates.push_back(std::move(static_predicate));
        }
        _local_state->_slot_id_to_value_range[_slot->id()] = std::move(range);
        VExprSPtr expr;
        ASSERT_TRUE(VTopNPred::create_vtopn_pred(_runtime_predicate->get_texpr(0), 10, expr).ok());
        PushDownType push_down = PushDownType::UNACCEPTABLE;
        ASSERT_TRUE(
                _local_state->_normalize_topn_filter(nullptr, expr, _slot, predicates, &push_down)
                        .ok());
        ASSERT_EQ(push_down, PushDownType::ACCEPTABLE);
        ASSERT_EQ(predicates.back(), _shared_predicate);

        ASSERT_TRUE(_local_state->_build_key_ranges_and_filters().ok());
        // Reaching an exact scan key must still remove its static range and static predicate.
        EXPECT_EQ(_local_state->_slot_id_to_value_range.count(_slot->id()), 0);
        ASSERT_EQ(_local_state->_slot_id_to_predicates.count(_slot->id()), 1);
        const auto& retained = _local_state->_slot_id_to_predicates.at(_slot->id());
        ASSERT_EQ(retained.size(), 1);
        EXPECT_EQ(retained.front(), _shared_predicate);
        EXPECT_TRUE(retained.front()->is_runtime_filter());
        EXPECT_EQ(retained.front()->clone(0), _shared_predicate);

        auto column = ColumnInt32::create();
        column->get_data().assign({49, 50, 51});
        std::array<bool, 3> matches {};
        retained.front()->evaluate_vec(*column, matches.size(), matches.data());
        EXPECT_EQ(matches, (std::array<bool, 3> {true, true, true}));
        ASSERT_TRUE(_runtime_predicate->update(Field::create_field<TYPE_INT>(50)).ok());
        retained.front()->evaluate_vec(*column, matches.size(), matches.data());
        const bool ascending = std::get<0>(GetParam());
        EXPECT_EQ(matches, (std::array<bool, 3> {ascending, true, !ascending}));
    }

    ObjectPool _pool;
    DescriptorTbl* _descs = nullptr;
    SlotDescriptor* _slot = nullptr;
    std::shared_ptr<MockRuntimeState> _state;
    std::shared_ptr<OlapScanOperatorX> _parent;
    std::shared_ptr<OlapScanLocalState> _local_state;
    RuntimePredicate* _runtime_predicate = nullptr;
    std::shared_ptr<ColumnPredicate> _shared_predicate;
};

TEST_P(OlapScanRuntimePredicateTest, WholeRangePreservesRuntimePredicate) {
    check_retained(ColumnValueRange<TYPE_INT>("k1", false, 0, 0));
}

TEST_P(OlapScanRuntimePredicateTest, ScopeRangeRemovesOnlyStaticPredicate) {
    ColumnValueRange<TYPE_INT> range("k1", false, 0, 0);
    ASSERT_TRUE(range.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, 100).ok());
    check_retained(std::move(range),
                   create_comparison_predicate<PredicateType::LE>(
                           0, "k1", _slot->type(), Field::create_field<TYPE_INT>(100), false));
}

TEST_P(OlapScanRuntimePredicateTest, FixedRangeRemovesOnlyStaticPredicate) {
    ColumnValueRange<TYPE_INT> range("k1", false, 0, 0);
    ASSERT_TRUE(range.add_fixed_value(50).ok());
    check_retained(std::move(range),
                   create_comparison_predicate<PredicateType::EQ>(
                           0, "k1", _slot->type(), Field::create_field<TYPE_INT>(50), false));
}

INSTANTIATE_TEST_SUITE_P(Bounds, OlapScanRuntimePredicateTest,
                         testing::Combine(testing::Bool(), testing::Bool()));

class OlapScanPrefixRangeTest : public testing::Test {
protected:
    void SetUp() override {
        _state = std::make_shared<MockRuntimeState>();
        DescriptorTblBuilder desc_builder(&_pool);
        desc_builder.declare_tuple()
                << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(), "k0"}
                << TupleDescBuilder::SlotType {std::make_shared<DataTypeString>(256, TYPE_VARCHAR),
                                               "k"}
                << TupleDescBuilder::SlotType {std::make_shared<DataTypeString>(256, TYPE_VARCHAR),
                                               "v"}
                << TupleDescBuilder::SlotType {std::make_shared<DataTypeString>(32, TYPE_CHAR),
                                               "c"};
        _descs = desc_builder.build();
        ASSERT_NE(_descs, nullptr);
        auto* tuple_desc = _descs->get_tuple_descriptor(0);
        _slot = tuple_desc->slots()[1];

        TOlapScanNode scan_node;
        scan_node.__set_tuple_id(0);
        scan_node.__set_keyType(TKeysType::DUP_KEYS);
        scan_node.__set_key_column_name({"k"});
        scan_node.__set_key_column_type({TPrimitiveType::VARCHAR});

        TPlanNode plan_node;
        plan_node.__set_node_id(0);
        plan_node.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
        plan_node.__set_num_children(0);
        plan_node.__set_row_tuples({0});
        plan_node.__set_limit(-1);
        plan_node.__set_olap_scan_node(scan_node);

        _parent = std::make_shared<OlapScanOperatorX>(&_pool, plan_node, 0, *_descs, 1,
                                                      TQueryCacheParam {});
        _parent->_push_down_agg_type = TPushAggOp::NONE;
        _parent->_max_scan_key_num = 1024;
        _parent->_max_pushdown_conditions_per_column = 1024;
        _parent->_output_tuple_desc = tuple_desc;
        std::vector<TColumn> cols;
        for (int i = 0; i < static_cast<int>(tuple_desc->slots().size()); ++i) {
            auto* s = tuple_desc->slots()[i];
            _parent->_colname_to_slot_id[s->col_name()] = s->id();
            _parent->_slot_id_to_slot_desc[s->id()] = s;
            TColumn col;
            col.__set_col_unique_id(i);
            col.__set_column_name(s->col_name());
            cols.push_back(col);
        }
        _parent->_olap_scan_node.__set_columns_desc(cols);
        reset();
    }

    void reset() {
        _local = OlapScanLocalState::create_shared(_state.get(), _parent.get());
        _local->_custom_profile = std::make_unique<RuntimeProfile>("PrefixRangeTest");
        _local->_process_conjunct_timer = ADD_TIMER(_local->_custom_profile, "ProcessConjunctTime");
        _local->_scan_dependency = Dependency::create_shared(0, 0, "Scan", false);
        for (auto* s : _parent->_output_tuple_desc->slots()) {
            ScanLocalStateBase::_init_slot_value_range(_local->_slot_id_to_value_range, s,
                                                       s->type());
            _local->_slot_id_to_predicates[s->id()] = {};
        }
    }

    std::shared_ptr<MockFnCall> constant(const std::string& val, bool is_null = false,
                                         bool wrap_const = true) {
        ColumnPtr col = ColumnHelper::create_nullable_column<DataTypeString>(
                {val}, {static_cast<uint8_t>(is_null ? 1 : 0)});
        if (wrap_const) {
            col = ColumnConst::create(col, 1);
        }
        auto expr = MockFnCall::create("const");
        expr->_mock_is_constant = true;
        expr->_data_type = make_nullable(std::make_shared<DataTypeString>());
        expr->set_const_expr_col(std::move(col));
        return expr;
    }

    std::shared_ptr<MockFnCall> function(
            const std::string& name, const std::string& pattern, SlotDescriptor* target = nullptr,
            TFunctionBinaryType::type binary_type = TFunctionBinaryType::BUILTIN) {
        if (!target) {
            target = _slot;
        }
        auto fn = MockFnCall::create(name);
        fn->_node_type = TExprNodeType::FUNCTION_CALL;
        fn->_data_type = make_nullable(std::make_shared<DataTypeUInt8>());
        fn->_fn.__set_binary_type(binary_type);
        auto slot_ref = std::make_shared<MockSlotRef>(target->id(), target->type());
        slot_ref->_slot_id = target->id();
        fn->add_child(slot_ref);
        fn->add_child(constant(pattern));
        return fn;
    }

    ColumnValueRange<TYPE_VARCHAR>& range(SlotDescriptor* s = nullptr) {
        if (!s) {
            s = _slot;
        }
        return std::get<ColumnValueRange<TYPE_VARCHAR>>(
                _local->_slot_id_to_value_range.at(s->id()));
    }

    Status collect(const std::vector<VExprSPtr>& exprs,
                   OlapScanLocalState::StringPrefixRanges* out) {
        _local->_conjuncts.clear();
        for (const auto& e : exprs) {
            _local->_conjuncts.push_back(VExprContext::create_shared(e));
        }
        return _local->_collect_string_prefix_ranges(out);
    }

    void expect_single_key(const std::string& lower, const std::string& upper) {
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
        ASSERT_EQ(keys.size(), 1);
        EXPECT_TRUE(keys[0]->begin_include);
        EXPECT_FALSE(keys[0]->end_include);
        EXPECT_EQ(keys[0]->begin_scan_range.get_field(0).as_string_view(), lower);
        EXPECT_EQ(keys[0]->end_scan_range.get_field(0).as_string_view(), upper);
    }

    ObjectPool _pool;
    DescriptorTbl* _descs = nullptr;
    SlotDescriptor* _slot = nullptr;
    std::shared_ptr<MockRuntimeState> _state;
    std::shared_ptr<OlapScanOperatorX> _parent;
    std::shared_ptr<OlapScanLocalState> _local;
};

TEST_F(OlapScanPrefixRangeTest, BasicLikeAndStartsWithDeferredExactClassification) {
    for (const auto& [name, pattern, exp_lo, exp_hi, exp_exact] :
         std::vector<std::tuple<std::string, std::string, std::string, std::string, bool>> {
                 {"like", "abc%", "abc", "abd", true},
                 {"like", "abc%%", "abc", "abd", true},
                 {"like", "abc%tail", "abc", "abd", false},
                 {"like", "abc_tail", "abc", "abd", false},
                 {"like", R"(ab\%c%)", "ab%c", "ab%d", false},
                 {"starts_with", "abc", "abc", "abd", true},
                 {"starts_with", "中文", "中文", std::string("\xe4\xb8\xad\xe6\x96\x88", 6),
                  true}}) {
        reset();
        OlapScanLocalState::StringPrefixRanges prefixes;
        ASSERT_TRUE(collect({function(name, pattern)}, &prefixes).ok());
        ASSERT_EQ(prefixes.size(), 1) << name << ":" << pattern;
        const auto& entry = prefixes.at(_slot->id());
        EXPECT_EQ(entry.lower, exp_lo);
        EXPECT_EQ(entry.upper, exp_hi);
        EXPECT_EQ(entry.deferred_exact_conjuncts.size(), exp_exact ? 1 : 0)
                << name << ":" << pattern;
        EXPECT_EQ(_local->_conjuncts.size(), exp_exact ? 0 : 1) << name << ":" << pattern;
        ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
        expect_single_key(exp_lo, exp_hi);
        EXPECT_TRUE(prefixes.at(_slot->id()).deferred_exact_conjuncts.empty());
        ASSERT_TRUE(_local->_dispatch_deferred_conjuncts(_state.get(), &prefixes).ok());
        EXPECT_EQ(_local->_conjuncts.size(), exp_exact ? 0 : 1) << name << ":" << pattern;
    }

    // 3-argument LIKE ... ESCAPE is skipped safely.
    for (const std::string& esc : {"^", "\\"}) {
        reset();
        auto custom = function("like", "ab^_c%");
        custom->add_child(constant(esc));
        OlapScanLocalState::StringPrefixRanges prefixes;
        ASSERT_TRUE(collect({custom}, &prefixes).ok());
        EXPECT_TRUE(prefixes.empty());
    }
}

TEST_F(OlapScanPrefixRangeTest, LongPrefixesTruncateAt128BytesInsteadOfDropping) {
    // 16-byte, 36-byte (UUID-length), and 128-byte prefixes keep exact full bounds (no 15-byte cliff).
    for (size_t len : {size_t(16), size_t(36), size_t(128)}) {
        reset();
        const std::string p(len, 'a');
        const std::string expected_upper = std::string(len - 1, 'a') + "b";
        OlapScanLocalState::StringPrefixRanges prefixes;
        ASSERT_TRUE(collect({function("starts_with", p)}, &prefixes).ok());
        ASSERT_EQ(prefixes.size(), 1) << "len=" << len;
        ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
        expect_single_key(p, expected_upper);
    }

    // Prefixes longer than 128 bytes truncate to a sound 128-byte prefix rather than dropping.
    for (const auto& [name, pattern] : std::vector<std::pair<std::string, std::string>> {
                 {"starts_with", std::string(200, 'a')},
                 {"like", std::string(200, 'a') + "%tail"},
                 {"starts_with", std::string(1048577, 'a')}}) {
        reset();
        OlapScanLocalState::StringPrefixRanges prefixes;
        ASSERT_TRUE(collect({function(name, pattern)}, &prefixes).ok());
        ASSERT_EQ(prefixes.size(), 1) << name;
        ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
        expect_single_key(std::string(128, 'a'), std::string(127, 'a') + "b");
    }
}

TEST_F(OlapScanPrefixRangeTest, MultiplePrefixConjunctsTightenOrShortCircuitEos) {
    reset();
    OlapScanLocalState::StringPrefixRanges prefixes;
    ASSERT_TRUE(
            collect({function("starts_with", "ab"), function("like", "abc%tail")}, &prefixes).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
    EXPECT_FALSE(_local->_eos);
    expect_single_key("abc", "abd");

    // Contradictory prefixes set _eos even when the VARCHAR key is non-leading and unreached.
    _parent->_olap_scan_node.__set_key_column_name({"k0", "k"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::INT, TPrimitiveType::VARCHAR});
    reset();
    prefixes.clear();
    ASSERT_TRUE(collect({function("starts_with", "abc"), function("starts_with", "abd")}, &prefixes)
                        .ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
    EXPECT_TRUE(_local->_eos);
    EXPECT_TRUE(_local->_scan_dependency->ready());
}

TEST_F(OlapScanPrefixRangeTest, NonBuiltinUdfAndUnsupportedShapesAreSkipped) {
    for (auto binary_type :
         {TFunctionBinaryType::JAVA_UDF, TFunctionBinaryType::RPC, TFunctionBinaryType::HIVE}) {
        for (const auto& [name, pattern] : std::vector<std::pair<std::string, std::string>> {
                     {"like", "abc%"}, {"starts_with", "abc"}}) {
            reset();
            OlapScanLocalState::StringPrefixRanges prefixes;
            ASSERT_TRUE(collect({function(name, pattern, _slot, binary_type)}, &prefixes).ok());
            EXPECT_TRUE(prefixes.empty());
        }
    }

    // Aggregate pushdown fast paths skip prefix inference.
    for (auto agg : {TPushAggOp::COUNT_ON_INDEX, TPushAggOp::MINMAX}) {
        reset();
        _parent->_push_down_agg_type = agg;
        OlapScanLocalState::StringPrefixRanges prefixes;
        ASSERT_TRUE(collect({function("starts_with", "abc")}, &prefixes).ok());
        EXPECT_TRUE(prefixes.empty());
    }
    _parent->_push_down_agg_type = TPushAggOp::NONE;

    // Unsupported patterns, NULL, dynamic, CHAR, non-key, cast, virtual, RF wrapper, bad escape.
    for (const auto& [name, pattern] :
         std::vector<std::pair<std::string, std::string>> {{"like", "%abc"},
                                                           {"like", "_abc"},
                                                           {"like", "abc"},
                                                           {"like", R"(ab\q%)"},
                                                           {"like", std::string("abc%\0tail", 9)},
                                                           {"starts_with", ""},
                                                           {"starts_with", std::string("\xff", 1)},
                                                           {"starts_with", std::string("\xff"
                                                                                       "a",
                                                                                       2)},
                                                           {"ends_with", "abc"}}) {
        reset();
        OlapScanLocalState::StringPrefixRanges prefixes;
        ASSERT_TRUE(collect({function(name, pattern)}, &prefixes).ok());
        EXPECT_TRUE(prefixes.empty()) << name << ":" << pattern;
    }

    reset();
    auto* char_slot = _parent->_output_tuple_desc->slots()[3];
    auto* val_slot = _parent->_output_tuple_desc->slots()[2];
    OlapScanLocalState::StringPrefixRanges prefixes;
    ASSERT_TRUE(collect({function("starts_with", "abc", char_slot),
                         function("starts_with", "abc", val_slot)},
                        &prefixes)
                        .ok());
    EXPECT_TRUE(prefixes.empty());

    reset();
    auto null_pat = function("like", "abc%");
    null_pat->_children[1] = constant("ignored%", true);
    auto dyn_pat = function("starts_with", "abc");
    std::static_pointer_cast<MockFnCall>(dyn_pat->children()[1])->_mock_is_constant = false;
    auto wrapped = RuntimeFilterExpr::create_shared(null_pat->clone_texpr_node(),
                                                    function("starts_with", "abc"), 1.0, false, 1);
    auto explicit_bs = function("like", "ab\\\\%%");
    explicit_bs->add_child(constant("\\"));
    ASSERT_TRUE(collect({null_pat, dyn_pat, wrapped, explicit_bs}, &prefixes).ok());
    EXPECT_TRUE(prefixes.empty());
}

TEST_F(OlapScanPrefixRangeTest, PrefixRespectsInBudgetAndPreservesInPredicate) {
    // 1. IN exceeding max_scan_key_num degrades via apply_fixed_value_budget, narrows scope,
    //    and retains the original IN predicate.
    _parent->_max_scan_key_num = 1;
    reset();
    auto set = build_set<TYPE_VARCHAR>();
    for (const std::string v : {"abc1", "zzz"}) {
        ASSERT_TRUE(range().add_fixed_value(v).ok());
        StringRef ref(v);
        set->insert(&ref);
    }
    auto in_pred = create_in_list_predicate<PredicateType::IN_LIST>(_slot->id(), "k", _slot->type(),
                                                                    set, false);
    _local->_slot_id_to_predicates[_slot->id()].push_back(in_pred);
    OlapScanLocalState::StringPrefixRanges prefixes;
    ASSERT_TRUE(collect({function("starts_with", "abc")}, &prefixes).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
    ASSERT_EQ(_local->_slot_id_to_predicates.at(_slot->id()).size(), 1);
    EXPECT_EQ(_local->_slot_id_to_predicates.at(_slot->id()).front(), in_pred);
    expect_single_key("abc1", "abd");

    // 2. Disjoint IN within budget short-circuits to eos without building scan keys.
    _parent->_max_scan_key_num = 48;
    reset();
    ASSERT_TRUE(range().add_fixed_value("zzz1").ok());
    ASSERT_TRUE(range().add_fixed_value("zzz2").ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
    EXPECT_TRUE(_local->_eos);
    EXPECT_EQ(_local->_scan_keys.size(), 0);
}

TEST_F(OlapScanPrefixRangeTest, CompoundKeyFixedPrefixAndScopeCollapse) {
    _parent->_olap_scan_node.__set_key_column_name({"k0", "k"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::INT, TPrimitiveType::VARCHAR});
    reset();
    auto* left_slot = _parent->_output_tuple_desc->slots()[0];
    auto& left = std::get<ColumnValueRange<TYPE_INT>>(
            _local->_slot_id_to_value_range.at(left_slot->id()));
    ASSERT_TRUE(left.add_fixed_value(7).ok());
    ASSERT_TRUE(left.add_fixed_value(9).ok());
    OlapScanLocalState::StringPrefixRanges prefixes;
    ASSERT_TRUE(collect({function("like", "abc%tail")}, &prefixes).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 2);
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_EQ(keys[i]->begin_scan_range.size(), 2);
        EXPECT_EQ(keys[i]->begin_scan_range.get_field(0),
                  Field::create_field<TYPE_INT>(i == 0 ? 7 : 9));
        EXPECT_EQ(keys[i]->begin_scan_range.get_field(1).as_string_view(), "abc");
        EXPECT_EQ(keys[i]->end_scan_range.get_field(1).as_string_view(), "abd");
        EXPECT_FALSE(keys[i]->end_include);
    }

    // Scope range k <= 'abc' intersected with LIKE 'abc%' collapses to fixed point 'abc':
    // encode 'abc' into _scan_keys, then stop before trailing key column k0 so k0 stays a filter.
    _parent->_olap_scan_node.__set_key_column_name({"k", "k0"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::VARCHAR, TPrimitiveType::INT});
    reset();
    ASSERT_TRUE(range().add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, std::string("abc")).ok());
    auto& trailing = std::get<ColumnValueRange<TYPE_INT>>(
            _local->_slot_id_to_value_range.at(left_slot->id()));
    ASSERT_TRUE(trailing.add_fixed_value(7).ok());
    auto trailing_pred = create_comparison_predicate<PredicateType::EQ>(
            left_slot->id(), "k0", left_slot->type(), Field::create_field<TYPE_INT>(7), false);
    _local->_slot_id_to_predicates[left_slot->id()].push_back(trailing_pred);

    OlapScanLocalState::StringPrefixRanges collapse_prefixes;
    ASSERT_TRUE(collect({function("like", "abc%")}, &collapse_prefixes).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters(&collapse_prefixes).ok());
    EXPECT_FALSE(_local->_eos);
    keys.clear();
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 1);
    ASSERT_EQ(keys[0]->begin_scan_range.size(), 1);
    EXPECT_EQ(keys[0]->begin_scan_range.get_field(0).as_string_view(), "abc");
    EXPECT_EQ(keys[0]->end_scan_range.get_field(0).as_string_view(), "abc");
    EXPECT_TRUE(keys[0]->begin_include);
    EXPECT_TRUE(keys[0]->end_include);
    ASSERT_EQ(_local->_slot_id_to_predicates.at(left_slot->id()).size(), 1);
    EXPECT_EQ(_local->_slot_id_to_predicates.at(left_slot->id()).front(), trailing_pred);
}

TEST_F(OlapScanPrefixRangeTest, OverflowedNumericInFallsBackToSingleScopeRange) {
    // 49 fixed INT values exceed the default max_scan_key_num=48 and must degrade to one scope
    // range [0, 48] rather than entering average range splitting.
    ColumnValueRange<TYPE_INT> fixed_range("k0", false, 0, 0);
    for (int32_t v = 0; v <= 48; ++v) {
        ASSERT_TRUE(fixed_range.add_fixed_value(v).ok());
    }
    OlapScanKeys fixed_keys;
    fixed_keys.set_is_convertible(true);
    bool exact = true;
    bool eos = false;
    bool should_break = false;
    ASSERT_TRUE(fixed_keys.extend_scan_key(fixed_range, 48, &exact, &eos, &should_break).ok());
    EXPECT_FALSE(exact);
    EXPECT_FALSE(eos);
    EXPECT_FALSE(should_break);
    std::vector<std::unique_ptr<OlapScanRange>> ranges;
    ASSERT_TRUE(fixed_keys.get_key_range(&ranges).ok());
    ASSERT_EQ(ranges.size(), 1);
    EXPECT_EQ(ranges[0]->begin_scan_range.get_field(0), Field::create_field<TYPE_INT>(0));
    EXPECT_EQ(ranges[0]->end_scan_range.get_field(0), Field::create_field<TYPE_INT>(48));
    EXPECT_TRUE(ranges[0]->begin_include);
    EXPECT_TRUE(ranges[0]->end_include);

    // Control: an original scope range [0, 48] still enters average range splitting.
    ColumnValueRange<TYPE_INT> scope_range("k0", false, 0, 0);
    ASSERT_TRUE(scope_range.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, 0).ok());
    ASSERT_TRUE(scope_range.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, 48).ok());
    OlapScanKeys scope_keys;
    scope_keys.set_is_convertible(true);
    exact = true;
    eos = false;
    should_break = false;
    ASSERT_TRUE(scope_keys.extend_scan_key(scope_range, 48, &exact, &eos, &should_break).ok());
    ranges.clear();
    ASSERT_TRUE(scope_keys.get_key_range(&ranges).ok());
    EXPECT_GT(ranges.size(), 1);
}

TEST_F(OlapScanPrefixRangeTest, CharSortKeyPrefixRangesAndScopeCollapse) {
    auto* char_slot = _parent->_output_tuple_desc->slots()[3];
    auto* int_slot = _parent->_output_tuple_desc->slots()[0];

    // Mismatched physical key_column_type (VARCHAR declared for a CHAR slot) is skipped.
    _parent->_olap_scan_node.__set_key_column_name({"c"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::VARCHAR});
    reset();
    OlapScanLocalState::StringPrefixRanges prefixes;
    ASSERT_TRUE(collect({function("starts_with", "abc", char_slot)}, &prefixes).ok());
    EXPECT_TRUE(prefixes.empty());

    // Physical CHAR sort key collects LIKE / starts_with prefixes and skips embedded NUL.
    _parent->_olap_scan_node.__set_key_column_name({"c"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::CHAR});
    reset();
    ASSERT_TRUE(
            collect({function("starts_with", std::string("a\0b", 3), char_slot)}, &prefixes).ok());
    EXPECT_TRUE(prefixes.empty());

    for (const auto& expr : std::vector<VExprSPtr> {function("like", "abc%tail", char_slot),
                                                    function("starts_with", "abc", char_slot)}) {
        reset();
        prefixes.clear();
        ASSERT_TRUE(collect({expr}, &prefixes).ok());
        ASSERT_EQ(prefixes.size(), 1);
        EXPECT_EQ(prefixes.at(char_slot->id()).lower, "abc");
        EXPECT_EQ(prefixes.at(char_slot->id()).upper, "abd");
        EXPECT_TRUE(prefixes.at(char_slot->id()).deferred_exact_conjuncts.empty());
        ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
        expect_single_key("abc", "abd");
    }

    // Disjoint fixed IN on CHAR short-circuits to eos.
    reset();
    auto& char_range = std::get<ColumnValueRange<TYPE_CHAR>>(
            _local->_slot_id_to_value_range.at(char_slot->id()));
    ASSERT_TRUE(char_range.add_fixed_value("zzz1").ok());
    ASSERT_TRUE(char_range.add_fixed_value("zzz2").ok());
    prefixes.clear();
    ASSERT_TRUE(collect({function("like", "abc%", char_slot)}, &prefixes).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
    EXPECT_TRUE(_local->_eos);
    EXPECT_EQ(_local->_scan_keys.size(), 0);

    // Compound key (c CHAR, k0 INT): c <= 'abc' AND c LIKE 'abc%' collapses to point 'abc'
    // and keeps trailing k0 predicate intact.
    _parent->_olap_scan_node.__set_key_column_name({"c", "k0"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::CHAR, TPrimitiveType::INT});
    reset();
    auto& char_scope = std::get<ColumnValueRange<TYPE_CHAR>>(
            _local->_slot_id_to_value_range.at(char_slot->id()));
    ASSERT_TRUE(char_scope.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, std::string("abc")).ok());
    auto& trailing = std::get<ColumnValueRange<TYPE_INT>>(
            _local->_slot_id_to_value_range.at(int_slot->id()));
    ASSERT_TRUE(trailing.add_fixed_value(7).ok());
    auto trailing_pred = create_comparison_predicate<PredicateType::EQ>(
            int_slot->id(), "k0", int_slot->type(), Field::create_field<TYPE_INT>(7), false);
    _local->_slot_id_to_predicates[int_slot->id()].push_back(trailing_pred);
    prefixes.clear();
    ASSERT_TRUE(collect({function("like", "abc%", char_slot)}, &prefixes).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters(&prefixes).ok());
    EXPECT_FALSE(_local->_eos);
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 1);
    ASSERT_EQ(keys[0]->begin_scan_range.size(), 1);
    EXPECT_EQ(keys[0]->begin_scan_range.get_field(0).as_string_view(), "abc");
    EXPECT_EQ(keys[0]->end_scan_range.get_field(0).as_string_view(), "abc");
    EXPECT_TRUE(keys[0]->begin_include);
    EXPECT_TRUE(keys[0]->end_include);
    ASSERT_EQ(_local->_slot_id_to_predicates.at(int_slot->id()).size(), 1);
    EXPECT_EQ(_local->_slot_id_to_predicates.at(int_slot->id()).front(), trailing_pred);
    EXPECT_EQ(_local->_conjuncts.size(), 1);
}

TEST_F(OlapScanPrefixRangeTest, DeferredDispatchExactPrefixEliminationAndGuards) {
    auto* int_slot = _parent->_output_tuple_desc->slots()[0];
    auto* char_slot = _parent->_output_tuple_desc->slots()[3];

    auto run_full_pipeline = [&](const std::vector<VExprSPtr>& exprs,
                                 OlapScanLocalState::StringPrefixRanges* out) {
        ASSERT_TRUE(collect(exprs, out).ok());
        ASSERT_TRUE(_local->_build_key_ranges_and_filters(out).ok());
        if (!_local->_eos) {
            ASSERT_TRUE(_local->_dispatch_deferred_conjuncts(_state.get(), out).ok());
        }
    };

    // 1. Truncated >128-byte starts_with / LIKE are necessary-only and stay in _conjuncts.
    for (const auto& expr :
         std::vector<VExprSPtr> {function("starts_with", std::string(129, 'a')),
                                 function("like", std::string(129, 'a') + "%")}) {
        reset();
        OlapScanLocalState::StringPrefixRanges prefixes;
        ASSERT_TRUE(collect({expr}, &prefixes).ok());
        ASSERT_EQ(prefixes.size(), 1);
        EXPECT_TRUE(prefixes.at(_slot->id()).deferred_exact_conjuncts.empty());
        EXPECT_EQ(_local->_conjuncts.size(), 1);
    }

    // 2. Exact 128-byte LIKE / starts_with are not truncated and ARE deferred + eliminated.
    for (const auto& expr :
         std::vector<VExprSPtr> {function("starts_with", std::string(128, 'a')),
                                 function("like", std::string(128, 'a') + "%")}) {
        reset();
        OlapScanLocalState::StringPrefixRanges prefixes;
        run_full_pipeline({expr}, &prefixes);
        EXPECT_TRUE(_local->_conjuncts.empty());
        EXPECT_TRUE(_local->_common_expr_ctxs_push_down.empty());
        EXPECT_FALSE(_local->_slot_id_to_predicates.contains(_slot->id()));
        EXPECT_TRUE(_local->_stale_expr_ctxs.empty());
    }

    // 3. UNIQUE-MoW keeps exact prefix conjuncts in _conjuncts (never parked/erased).
    _parent->_olap_scan_node.__set_keyType(TKeysType::UNIQUE_KEYS);
    _parent->_olap_scan_node.__set_enable_unique_key_merge_on_write(true);
    reset();
    {
        OlapScanLocalState::StringPrefixRanges prefixes;
        ASSERT_TRUE(collect({function("starts_with", "abc")}, &prefixes).ok());
        ASSERT_EQ(prefixes.size(), 1);
        EXPECT_TRUE(prefixes.at(_slot->id()).deferred_exact_conjuncts.empty());
        EXPECT_EQ(_local->_conjuncts.size(), 1);
    }
    _parent->_olap_scan_node.__set_keyType(TKeysType::DUP_KEYS);
    _parent->_olap_scan_node.__set_enable_unique_key_merge_on_write(false);

    // 4. enable_short_key_string_prefix_pruning defaults to true (including unset option);
    //    setting it to false disables both short-key prefix pruning and exact elimination.
    EXPECT_TRUE(_state->enable_short_key_string_prefix_pruning());
    _state->_query_options.__set_enable_short_key_string_prefix_pruning(false);
    EXPECT_FALSE(_state->enable_short_key_string_prefix_pruning());
    reset();
    {
        _local->_conjuncts = {VExprContext::create_shared(function("starts_with", "abc"))};
        ASSERT_TRUE(_local->_process_conjuncts(_state.get()).ok());
        EXPECT_FALSE(_local->_eos);
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
        ASSERT_EQ(keys.size(), 1);
        EXPECT_TRUE(keys[0]->begin_scan_range.get_field(0).is_null());
        EXPECT_EQ(keys[0]->end_scan_range.get_field(0).as_string_view(),
                  type_limit<std::string>::max());
        EXPECT_EQ(_local->_conjuncts.size() + _local->_common_expr_ctxs_push_down.size(), 1);
    }
    _state->_query_options.__set_enable_short_key_string_prefix_pruning(true);
    EXPECT_TRUE(_state->enable_short_key_string_prefix_pruning());
    reset();
    {
        _local->_conjuncts = {VExprContext::create_shared(function("starts_with", "abc"))};
        ASSERT_TRUE(_local->_process_conjuncts(_state.get()).ok());
        EXPECT_FALSE(_local->_eos);
        expect_single_key("abc", "abd");
        EXPECT_TRUE(_local->_conjuncts.empty());
        EXPECT_TRUE(_local->_common_expr_ctxs_push_down.empty());
    }

    // 5. CHAR sort key never defers/erases exact prefix conjuncts.
    _parent->_olap_scan_node.__set_key_column_name({"c"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::CHAR});
    reset();
    {
        OlapScanLocalState::StringPrefixRanges prefixes;
        ASSERT_TRUE(collect({function("like", "abc%", char_slot)}, &prefixes).ok());
        ASSERT_EQ(prefixes.size(), 1);
        EXPECT_TRUE(prefixes.at(char_slot->id()).deferred_exact_conjuncts.empty());
        EXPECT_EQ(_local->_conjuncts.size(), 1);
    }

    // 6. Non-leading key blocked by an earlier scope range (k0 > 10) keeps deferred starts_with
    //    and re-dispatches it into _common_expr_ctxs_push_down.
    _parent->_olap_scan_node.__set_key_column_name({"k0", "k"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::INT, TPrimitiveType::VARCHAR});
    reset();
    {
        auto& left = std::get<ColumnValueRange<TYPE_INT>>(
                _local->_slot_id_to_value_range.at(int_slot->id()));
        ASSERT_TRUE(left.add_range(SQLFilterOp::FILTER_LARGER, 10).ok());
        OlapScanLocalState::StringPrefixRanges prefixes;
        run_full_pipeline({function("starts_with", "abc")}, &prefixes);
        EXPECT_TRUE(_local->_conjuncts.empty());
        EXPECT_EQ(_local->_common_expr_ctxs_push_down.size(), 1);
    }

    // 7. Compound key (k0 = 7 AND k LIKE 'abc%') absorbs k at column 1 and eliminates it.
    reset();
    {
        auto& left = std::get<ColumnValueRange<TYPE_INT>>(
                _local->_slot_id_to_value_range.at(int_slot->id()));
        ASSERT_TRUE(left.add_fixed_value(7).ok());
        OlapScanLocalState::StringPrefixRanges prefixes;
        run_full_pipeline({function("starts_with", "abc")}, &prefixes);
        EXPECT_TRUE(_local->_conjuncts.empty());
        EXPECT_TRUE(_local->_common_expr_ctxs_push_down.empty());
        EXPECT_FALSE(_local->_slot_id_to_predicates.contains(_slot->id()));
    }

    // 8. Mixed fixed IN ('abc1', 'zzz') + exact starts_with('abc'): not every point falls inside
    //    ['abc', 'abd'), so deferred starts_with MUST survive and be re-dispatched.
    _parent->_olap_scan_node.__set_key_column_name({"k"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::VARCHAR});
    reset();
    {
        ASSERT_TRUE(range().add_fixed_value("abc1").ok());
        ASSERT_TRUE(range().add_fixed_value("zzz").ok());
        OlapScanLocalState::StringPrefixRanges prefixes;
        run_full_pipeline({function("starts_with", "abc")}, &prefixes);
        EXPECT_FALSE(_local->_eos);
        EXPECT_EQ(_local->_common_expr_ctxs_push_down.size(), 1);
    }

    // 9. Covered fixed IN ('abc1', 'abc2') + exact starts_with('abc'): all points satisfy the
    //    prefix, so both IN and deferred starts_with are eliminated.
    reset();
    {
        ASSERT_TRUE(range().add_fixed_value("abc1").ok());
        ASSERT_TRUE(range().add_fixed_value("abc2").ok());
        OlapScanLocalState::StringPrefixRanges prefixes;
        run_full_pipeline({function("starts_with", "abc")}, &prefixes);
        EXPECT_FALSE(_local->_eos);
        EXPECT_TRUE(_local->_conjuncts.empty());
        EXPECT_TRUE(_local->_common_expr_ctxs_push_down.empty());
        EXPECT_FALSE(_local->_slot_id_to_predicates.contains(_slot->id()));
    }

    // 10. IS NULL (empty + contain_null) + exact starts_with('abc') short-circuits to _eos=true.
    reset();
    {
        range().set_contain_null(true);
        OlapScanLocalState::StringPrefixRanges prefixes;
        run_full_pipeline({function("starts_with", "abc")}, &prefixes);
        EXPECT_TRUE(_local->_eos);
        EXPECT_TRUE(_local->_common_expr_ctxs_push_down.empty());
    }

    // 11. Exact + non-exact on same key (starts_with('a') AND LIKE 'ab_c%'): exact conjunct is
    //     eliminated while non-exact LIKE stays in _conjuncts.
    reset();
    {
        OlapScanLocalState::StringPrefixRanges prefixes;
        run_full_pipeline({function("starts_with", "a"), function("like", "ab_c%")}, &prefixes);
        expect_single_key("ab", "ac");
        EXPECT_EQ(_local->_conjuncts.size(), 1);
        EXPECT_TRUE(_local->_common_expr_ctxs_push_down.empty());
    }

    // 12. IN exceeding max_pushdown_conditions_per_column + exact starts_with('abc'):
    //     within_column_budget is false, so deferred starts_with is re-dispatched.
    _parent->_max_pushdown_conditions_per_column = 1;
    reset();
    {
        ASSERT_TRUE(range().add_fixed_value("abc1").ok());
        ASSERT_TRUE(range().add_fixed_value("abc2").ok());
        OlapScanLocalState::StringPrefixRanges prefixes;
        run_full_pipeline({function("starts_with", "abc")}, &prefixes);
        EXPECT_EQ(_local->_common_expr_ctxs_push_down.size(), 1);
    }
    _parent->_max_pushdown_conditions_per_column = 1024;

    // 13. Legacy ZORDER rowset schema disables exact-prefix deferral/elimination even when
    //     enable_short_key_string_prefix_pruning is default-on or omitted by an older FE.
    _state->_query_options.__isset.enable_short_key_string_prefix_pruning = false;
    for (const auto& expr :
         std::vector<VExprSPtr> {function("like", "abc%"), function("starts_with", "abc")}) {
        reset();
        TabletSchemaPB zorder_pb;
        zorder_pb.set_keys_type(DUP_KEYS);
        zorder_pb.set_sort_type(SortType::ZORDER);
        zorder_pb.set_sort_col_num(1);
        auto zorder_schema = std::make_shared<TabletSchema>();
        zorder_schema->init_from_pb(zorder_pb);
        auto meta = std::make_shared<RowsetMeta>();
        meta->set_version(Version(2, 2));
        meta->set_num_segments(1);
        meta->set_num_rows(2);
        auto rowset = std::make_shared<BetaRowset>(zorder_schema, meta, "/nonexistent/zorder_test");
        RowsetReaderSharedPtr reader;
        ASSERT_TRUE(rowset->create_reader(&reader).ok());
        TabletReadSource source;
        source.rs_splits.emplace_back(std::move(reader));
        _local->_read_sources.push_back(std::move(source));

        OlapScanLocalState::StringPrefixRanges prefixes;
        ASSERT_TRUE(collect({expr}, &prefixes).ok());
        ASSERT_EQ(prefixes.size(), 1);
        EXPECT_TRUE(prefixes.at(_slot->id()).deferred_exact_conjuncts.empty());
        EXPECT_EQ(_local->_conjuncts.size(), 1);
    }

    // 14. A prefix key after a fixed CHAR key (c = 'a' AND starts_with(k, 'abc')) must NOT
    //     extend _scan_keys past c and must re-dispatch the deferred predicate so embedded
    //     NUL bytes in c cannot break in-block binary search order on k.
    _parent->_olap_scan_node.__set_key_column_name({"c", "k"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::CHAR, TPrimitiveType::VARCHAR});
    reset();
    {
        auto& left_char = std::get<ColumnValueRange<TYPE_CHAR>>(
                _local->_slot_id_to_value_range.at(char_slot->id()));
        ASSERT_TRUE(left_char.add_fixed_value(std::string("a")).ok());
        OlapScanLocalState::StringPrefixRanges prefixes;
        run_full_pipeline({function("starts_with", "abc")}, &prefixes);
        EXPECT_FALSE(_local->_eos);
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
        ASSERT_EQ(keys.size(), 1);
        ASSERT_EQ(keys[0]->begin_scan_range.size(), 2);
        EXPECT_EQ(keys[0]->begin_scan_range.get_field(0).as_string_view(), "a");
        EXPECT_TRUE(keys[0]->begin_scan_range.get_field(1).is_null());
        EXPECT_EQ(keys[0]->end_scan_range.get_field(0).as_string_view(), "a");
        EXPECT_EQ(keys[0]->end_scan_range.get_field(1).as_string_view(),
                  type_limit<std::string>::max());
        EXPECT_TRUE(_local->_conjuncts.empty());
        EXPECT_EQ(_local->_common_expr_ctxs_push_down.size(), 1);
    }
}

} // namespace doris
