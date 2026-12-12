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

#include <fmt/format.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/object_pool.h"
#include "core/column/column_const.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/string_ref.h"
#include "exec/pipeline/dependency.h"
#include "exec/pipeline/thrift_builder.h"
#include "exprs/hybrid_set.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vin_predicate.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "exprs/vtopn_pred.h"
#include "gen_cpp/Exprs_types.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gen_cpp/QueryCache_types.h"
#include "gen_cpp/Types_types.h"
#include "runtime/descriptors.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/query_context.h"
#include "runtime/runtime_predicate.h"
#include "storage/iterator/block_reader.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/row_cursor.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/tablet/tablet_schema.h"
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
        _state->init_mem_trackers("PrefixRangeTest", TUniqueId {});
        TQueryOptions options;
        options.__set_enable_function_pushdown(false);
        _state->set_query_options(options);
        DescriptorTblBuilder builder(&_pool);
        builder.declare_tuple()
                << TupleDescBuilder::SlotType {std::make_shared<DataTypeInt32>(), "k0"}
                << TupleDescBuilder::SlotType {make_nullable(std::make_shared<DataTypeString>(
                                                       32, TYPE_VARCHAR)),
                                               "k"}
                << TupleDescBuilder::SlotType {std::make_shared<DataTypeString>(1024, TYPE_VARCHAR),
                                               "v"};
        _descs = builder.build();
        _state->set_desc_tbl(_descs);
        auto* tuple = _descs->get_tuple_descriptor(0);
        _slot = tuple->slots()[1];
        TOlapScanNode scan_node;
        scan_node.__set_tuple_id(0);
        scan_node.__set_keyType(TKeysType::DUP_KEYS);
        scan_node.__set_key_column_name({"k"});
        scan_node.__set_key_column_type({TPrimitiveType::VARCHAR});
        TColumn column;
        column.__set_col_unique_id(0);
        scan_node.__set_columns_desc({column});
        TPlanNode plan;
        plan.__set_node_id(0);
        plan.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
        plan.__set_num_children(0);
        plan.__set_row_tuples({0});
        plan.__set_limit(-1);
        plan.__set_olap_scan_node(scan_node);
        _parent = std::make_shared<OlapScanOperatorX>(&_pool, plan, 0, *_descs, 1,
                                                      TQueryCacheParam {});
        _parent->_push_down_agg_type = TPushAggOp::NONE;
        _parent->_max_scan_key_num = 1024;
        _parent->_max_pushdown_conditions_per_column = 1024;
        _parent->_output_tuple_desc = tuple;
        for (auto* slot : tuple->slots()) {
            _parent->_colname_to_slot_id[slot->col_name()] = slot->id();
            _parent->_slot_id_to_slot_desc[slot->id()] = slot;
        }
        reset();
    }

    void reset() {
        _local = OlapScanLocalState::create_shared(_state.get(), _parent.get());
        _local->_custom_profile = std::make_unique<RuntimeProfile>("PrefixRangeTest");
        _local->_scan_dependency = Dependency::create_shared(0, 0, "Scan", false);
        _contexts.clear();
        for (auto* slot : _parent->_output_tuple_desc->slots()) {
            _local->_init_slot_value_range(_local->_slot_id_to_value_range, slot, slot->type());
            _local->_slot_id_to_predicates[slot->id()] = {};
        }
    }

    std::shared_ptr<MockFnCall> constant(const std::string& value, bool is_null = false,
                                         bool wrap_const = true) {
        auto expr = MockFnCall::create("constant");
        expr->_mock_is_constant = true;
        expr->_data_type = make_nullable(std::make_shared<DataTypeString>(32, TYPE_VARCHAR));
        ColumnPtr column =
                ColumnHelper::create_nullable_column<DataTypeString>({value}, {uint8_t(is_null)});
        if (wrap_const) {
            column = ColumnConst::create(column, 1);
        }
        expr->set_const_expr_col(std::move(column));
        return expr;
    }

    std::shared_ptr<MockFnCall> function(const std::string& name, const std::string& pattern,
                                         SlotDescriptor* slot = nullptr) {
        slot = slot ? slot : _slot;
        auto expr = MockFnCall::create(name);
        expr->_fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
        expr->_node_type = TExprNodeType::FUNCTION_CALL;
        expr->_data_type = make_nullable(std::make_shared<DataTypeUInt8>());
        auto ref = std::make_shared<MockSlotRef>(slot->id(), slot->type());
        ref->set_slot_id(slot->id());
        ref->set_expr_name(slot->col_name());
        expr->add_child(ref);
        expr->add_child(constant(pattern));
        return expr;
    }

    Status normalize(const VExprSPtr& expr) {
        auto ctx = VExprContext::create_shared(expr);
        _contexts.push_back(ctx);
        VExprSPtr retained;
        RETURN_IF_ERROR(_local->_normalize_predicate(ctx.get(), expr, retained));
        EXPECT_EQ(retained, expr);
        return Status::OK();
    }

    ColumnValueRange<TYPE_VARCHAR>& range() {
        return std::get<ColumnValueRange<TYPE_VARCHAR>>(
                _local->_slot_id_to_value_range.at(_slot->id()));
    }

    void expect_bounds(const std::string& low, const std::string& high) {
        ASSERT_TRUE(_local->_slot_id_to_prefix_range.contains(_slot->id()));
        const auto& bounds = _local->_slot_id_to_prefix_range.at(_slot->id());
        EXPECT_EQ(bounds.first, low);
        EXPECT_EQ(bounds.second, high);
    }

    ObjectPool _pool;
    DescriptorTbl* _descs = nullptr;
    SlotDescriptor* _slot = nullptr;
    std::shared_ptr<MockRuntimeState> _state;
    std::shared_ptr<OlapScanOperatorX> _parent;
    std::shared_ptr<OlapScanLocalState> _local;
    VExprContextSPtrs _contexts;
};

TEST_F(OlapScanPrefixRangeTest, NormalizeAndBuildTypedScanKeys) {
    for (const auto& [name, pattern] :
         std::vector<std::pair<std::string, std::string>> {{"starts_with", "abc"},
                                                           {"like", "abc%"},
                                                           {"like", "abc%tail"},
                                                           {"like", "abc_tail"}}) {
        reset();
        ASSERT_TRUE(normalize(function(name, pattern)).ok());
        expect_bounds("abc", "abd");
        ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
        ASSERT_EQ(keys.size(), 1);
        EXPECT_TRUE(keys[0]->has_lower_bound);
        EXPECT_TRUE(keys[0]->has_upper_bound);

        EXPECT_TRUE(keys.front()->begin_include);
        EXPECT_FALSE(keys.front()->end_include);
        ASSERT_EQ(keys.front()->begin_scan_range.size(), 1);
        EXPECT_EQ(keys.front()->begin_scan_range.get_field(0).as_string_view(), "abc");
        EXPECT_EQ(keys.front()->end_scan_range.get_field(0).as_string_view(), "abd");
    }
}

TEST_F(OlapScanPrefixRangeTest, LargeConstantsKeepNativeRangeAndKeyOwnersBounded) {
    // Test the actual range/key owners, not merely the (already tracked) constant column.
    // Closing the scan does not clear its range map, so fallback must never populate it.
    auto options = _state->query_options();
    options.__set_enable_reserve_memory(false);
    _state->set_query_options(options);
    for (size_t size : {size_t(16), size_t(128), size_t(129), size_t(65536)}) {
        for (const auto& name : {"starts_with", "like"}) {
            for (bool custom_escape : {false, true}) {
                if (custom_escape && std::string_view(name) != "like") {
                    continue;
                }
                reset();
                auto root = function(name, std::string(size, 'a') +
                                                   (std::string_view(name) == "like" ? "%" : ""));
                if (custom_escape) {
                    root->add_child(constant("^"));
                }
                ASSERT_TRUE(normalize(root).ok());
                EXPECT_TRUE(range().is_whole_value_range());
                EXPECT_LE(range().get_range_min_value().size(), 1);
                EXPECT_LE(range().get_range_max_value().size(), 1);
                EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
                ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
                // The unchanged whole range produces a NULL/0xff sentinel key, not a
                // user-sized prefix bound. Inspect its payload instead of assuming no key.
                std::vector<std::unique_ptr<OlapScanRange>> keys;
                ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
                ASSERT_EQ(keys.size(), 1);
                EXPECT_TRUE(keys.front()->begin_scan_range.get_field(0).is_null());
                EXPECT_LE(keys.front()->end_scan_range.get_field(0).as_string_view().size(), 1);
            }
        }
    }
    // The inline-storage budget remains eligible, including every later deep copy.
    for (const auto& name : {"starts_with", "like"}) {
        reset();
        const std::string prefix(15, 'a');
        ASSERT_TRUE(
                normalize(function(name, prefix + (std::string_view(name) == "like" ? "%" : "")))
                        .ok());
        expect_bounds(prefix, std::string(14, 'a') + "b");
        ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
        ASSERT_EQ(keys.size(), 1);

        const auto expect_inline = [](const Field& field) {
            const auto& value = field.get<TYPE_VARCHAR>();
            EXPECT_EQ(value.size(), 15);
            const auto object = reinterpret_cast<uintptr_t>(&value);
            const auto bytes = reinterpret_cast<uintptr_t>(value.data());
            EXPECT_GE(bytes, object);
            EXPECT_LT(bytes + value.size(), object + sizeof(value));
        };
        auto schema = std::make_shared<TabletSchema>();
        schema->append_column(TabletColumn(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                                           FieldType::OLAP_FIELD_TYPE_VARCHAR, true));
        for (const auto* tuple : {&keys.front()->begin_scan_range, &keys.front()->end_scan_range}) {
            expect_inline(tuple->get_field(0));
            // TabletReader::ReaderParams owns a further optional<OlapTuple> copy.
            std::optional<OlapTuple> reader_key = *tuple;
            expect_inline(reader_key->get_field(0));
            RowCursor cursor;
            ASSERT_TRUE(cursor.init(schema, *reader_key).ok());
            expect_inline(cursor.field(0));
            auto clone = cursor.clone();
            expect_inline(clone.field(0));
        }
    }
    // Default LIKE parses the existing constant view; a large suffix is never copied.
    reset();
    ASSERT_TRUE(normalize(function("like", "abc%" + std::string(65536, 'z'))).ok());
    expect_bounds("abc", "abd");
    reset();
    auto custom = function("like", "abc%" + std::string(65536, 'z'));
    custom->add_child(constant("^"));
    ASSERT_TRUE(normalize(custom).ok());
    EXPECT_TRUE(range().is_whole_value_range());
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
}

TEST_F(OlapScanPrefixRangeTest, LongPrefixDoesNotAddHeapPayloadToCompoundKeys) {
    _parent->_olap_scan_node.__set_key_column_name({"k0", "k"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::INT, TPrimitiveType::VARCHAR});
    _parent->_max_scan_key_num = 65536;
    auto* left_slot = _parent->_output_tuple_desc->slots()[0];
    auto& left = std::get<ColumnValueRange<TYPE_INT>>(
            _local->_slot_id_to_value_range.at(left_slot->id()));
    ASSERT_TRUE(left.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, 1).ok());
    ASSERT_TRUE(left.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, 65536).ok());
    ASSERT_TRUE(normalize(function("like", std::string(128, 'a') + "%")).ok());
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 65536);
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& begin = keys[i]->begin_scan_range;
        const auto& end = keys[i]->end_scan_range;
        ASSERT_EQ(begin.size(), 2);
        ASSERT_EQ(end.size(), 2);
        EXPECT_EQ(begin.get_field(0), Field::create_field<TYPE_INT>(static_cast<int32_t>(i + 1)));
        EXPECT_EQ(end.get_field(0), begin.get_field(0));
        EXPECT_TRUE(begin.get_field(1).is_null());
        EXPECT_EQ(end.get_field(1).as_string_view(), std::string(1, '\xff'));
    }
}

TEST_F(OlapScanPrefixRangeTest, PrefixInferencePreservesLongLeadingKeySeeks) {
    _parent->_olap_scan_node.__set_key_column_name({"v", "k"});
    _parent->_olap_scan_node.__set_key_column_type(
            {TPrimitiveType::VARCHAR, TPrimitiveType::VARCHAR});
    auto* leading_slot = _parent->_output_tuple_desc->slots()[2];
    const std::string tenant(600, 'a');
    for (bool pushdown : {false, true}) {
        TQueryOptions options;
        options.__set_enable_function_pushdown(pushdown);
        _state->set_query_options(options);
        for (bool prefix_first : {false, true}) {
            for (const auto& name : {"starts_with", "like"}) {
                reset();
                auto& leading = std::get<ColumnValueRange<TYPE_VARCHAR>>(
                        _local->_slot_id_to_value_range.at(leading_slot->id()));
                TExprNode node;
                node.__set_node_type(TExprNodeType::FUNCTION_CALL);
                node.__set_type(create_type_desc(TYPE_BOOLEAN));
                node.__set_is_nullable(true);
                node.fn.name.__set_function_name(name);
                node.fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
                node.__set_fn(node.fn);
                auto prefix = std::make_shared<VectorizedFnCall>(node);
                prefix->add_child(std::make_shared<VSlotRef>(_slot));
                prefix->add_child(std::make_shared<VLiteral>(
                        _slot->type(), Field::create_field<TYPE_VARCHAR>(
                                               std::string_view(name) == "like" ? "abc%" : "abc")));
                auto context = VExprContext::create_shared(prefix);
                ASSERT_TRUE(context->prepare(_state.get(), RowDescriptor(*_descs, {0})).ok());
                ASSERT_TRUE(context->open(_state.get()).ok());
                _contexts.push_back(context);
                VExprSPtr retained;
                if (prefix_first) {
                    ASSERT_TRUE(_local->_normalize_predicate(context.get(), prefix, retained).ok());
                }
                ASSERT_TRUE(leading.add_fixed_value(tenant).ok());
                if (!prefix_first) {
                    ASSERT_TRUE(_local->_normalize_predicate(context.get(), prefix, retained).ok());
                }
                ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
                std::vector<std::unique_ptr<OlapScanRange>> keys;
                ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
                ASSERT_EQ(keys.size(), 1);
                ASSERT_EQ(keys.front()->begin_scan_range.size(), 2);
                EXPECT_EQ(keys.front()->begin_scan_range.get_field(0).as_string_view(), tenant);
                EXPECT_EQ(keys.front()->end_scan_range.get_field(0).as_string_view(), tenant);

                EXPECT_EQ(keys.front()->begin_scan_range.get_field(1).as_string_view(), "abc");
                EXPECT_EQ(keys.front()->end_scan_range.get_field(1).as_string_view(), "abd");
                context->close();
            }
        }
    }
}

TEST_F(OlapScanPrefixRangeTest, PrefixNarrowsOverCapScopeWithoutAddingRanges) {
    _parent->_max_scan_key_num = 4;
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(range().add_fixed_value(fmt::format("abc{}", i)).ok());
    }
    ASSERT_TRUE(range().add_fixed_value("zzz").ok());
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    EXPECT_EQ(range().get_fixed_value_size(), 5);
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 1);
    EXPECT_EQ(keys.front()->begin_scan_range.get_field(0).as_string_view(), "abc0");
    EXPECT_EQ(keys.front()->end_scan_range.get_field(0).as_string_view(), "abd");
    EXPECT_FALSE(keys.front()->end_include);
}

TEST_F(OlapScanPrefixRangeTest, PrefixCannotUnlockMorePointKeys) {
    _parent->_olap_scan_node.__set_key_column_name({"k", "k0"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::VARCHAR, TPrimitiveType::INT});
    _parent->_max_scan_key_num = 6;
    auto* suffix = _parent->_output_tuple_desc->slots()[0];
    for (bool infer_prefix : {false, true}) {
        reset();
        for (const auto* value : {"abc1", "zzz1", "zzz2"}) {
            ASSERT_TRUE(range().add_fixed_value(value).ok());
        }
        auto& following = std::get<ColumnValueRange<TYPE_INT>>(
                _local->_slot_id_to_value_range.at(suffix->id()));
        for (int value : {0, 2, 4, 6}) {
            ASSERT_TRUE(following.add_fixed_value(value).ok());
        }
        // If the leading IN collapsed to one point, all four suffix points could
        // fit. Ordinary construction uses three leading keys with terminal scopes.
        if (infer_prefix) {
            ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
        }
        ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
        EXPECT_EQ(_local->_scan_keys.size(), 3);
        EXPECT_TRUE(_local->_scan_keys.has_range_value());
    }
}

TEST_F(OlapScanPrefixRangeTest, SingletonScopeDoesNotUnlockSuffix) {
    _parent->_olap_scan_node.__set_key_column_name({"k", "k0"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::VARCHAR, TPrimitiveType::INT});
    auto* suffix = _parent->_output_tuple_desc->slots()[0];
    auto& following =
            std::get<ColumnValueRange<TYPE_INT>>(_local->_slot_id_to_value_range.at(suffix->id()));
    ASSERT_TRUE(following.add_fixed_value(0).ok());
    ASSERT_TRUE(following.add_fixed_value(1).ok());
    ASSERT_TRUE(range().add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, "abc").ok());
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 1);
    EXPECT_EQ(keys.front()->begin_scan_range.size(), 1);
    EXPECT_EQ(keys.front()->end_scan_range.size(), 1);
    EXPECT_EQ(keys.front()->begin_scan_range.get_field(0).as_string_view(), "abc");
    EXPECT_EQ(keys.front()->end_scan_range.get_field(0).as_string_view(), "abc");
    EXPECT_TRUE(keys.front()->begin_include);
    EXPECT_TRUE(keys.front()->end_include);
}

TEST_F(OlapScanPrefixRangeTest, PrefixEmptyIntersectionSignalsEos) {
    for (int kind = 0; kind < 3; ++kind) {
        reset();
        if (kind == 0) {
            ASSERT_TRUE(range().add_fixed_value("abb").ok());
            ASSERT_TRUE(range().add_fixed_value("abd").ok());
        } else if (kind == 1) {
            ASSERT_TRUE(range().add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, "abd").ok());
        } else {
            range().set_contain_null(true);
        }
        ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
        ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
        EXPECT_TRUE(_local->_eos);
        EXPECT_TRUE(_local->_scan_dependency->ready());
    }
}

TEST_F(OlapScanPrefixRangeTest, PrefixNarrowsOverColumnBudgetWithoutErasingIn) {
    _parent->_max_pushdown_conditions_per_column = 2;
    auto set = build_set<TYPE_VARCHAR>();
    for (const std::string value : {"abb", "abc1", "zzz"}) {
        ASSERT_TRUE(range().add_fixed_value(value).ok());
        const StringRef ref(value);
        set->insert(&ref);
    }
    auto in = create_in_list_predicate<PredicateType::IN_LIST>(_slot->id(), "k", _slot->type(), set,
                                                               false);
    _local->_slot_id_to_predicates[_slot->id()].push_back(in);
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 1);
    EXPECT_EQ(keys.front()->begin_scan_range.get_field(0).as_string_view(), "abc");
    EXPECT_EQ(keys.front()->end_scan_range.get_field(0).as_string_view(), "abd");
    EXPECT_FALSE(keys.front()->end_include);
    ASSERT_EQ(_local->_slot_id_to_predicates.at(_slot->id()).size(), 1);
    EXPECT_EQ(_local->_slot_id_to_predicates.at(_slot->id()).front(), in);
}

TEST_F(OlapScanPrefixRangeTest, SameNameUdfsDoNotDeriveBuiltinRanges) {
    for (auto binary_type :
         {TFunctionBinaryType::HIVE, TFunctionBinaryType::NATIVE, TFunctionBinaryType::IR,
          TFunctionBinaryType::RPC, TFunctionBinaryType::JAVA_UDF, TFunctionBinaryType::AGG_STATE,
          TFunctionBinaryType::PYTHON_UDF}) {
        for (const auto& [name, pattern] : std::vector<std::pair<std::string, std::string>> {
                     {"starts_with", "abc"}, {"like", "abc%tail"}}) {
            SCOPED_TRACE(testing::Message() << "binary_type=" << binary_type << ", name=" << name);
            reset();
            auto root = function(name, pattern);
            root->_fn.__set_binary_type(binary_type);
            root->_fn.name.__set_db_name("prefix_udf_db");
            ASSERT_TRUE(normalize(root).ok());
            EXPECT_TRUE(range().is_whole_value_range());
            EXPECT_TRUE(range().contain_null());
            EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
            EXPECT_TRUE(_local->_slot_id_to_predicates.at(_slot->id()).empty());

            // A UDF may accept keys outside [abc, abd), or NULL. It must still be evaluated.
            reset();
            auto context = VExprContext::create_shared(root);
            _local->_conjuncts = {context};
            ASSERT_TRUE(_local->_normalize_conjuncts(_state.get()).ok());
            EXPECT_TRUE(range().is_whole_value_range());
            EXPECT_TRUE(range().contain_null());
            EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
            EXPECT_FALSE(_local->_eos);
            EXPECT_TRUE(_local->_stale_expr_ctxs.empty());
            EXPECT_TRUE(_local->_slot_id_to_predicates.at(_slot->id()).empty());
            const auto& expressions = _local->_common_expr_ctxs_push_down;
            EXPECT_EQ(_local->_conjuncts.size() + expressions.size(), 1);
            if (!_local->_conjuncts.empty()) {
                EXPECT_EQ(_local->_conjuncts.front(), context);
            } else {
                ASSERT_EQ(expressions.size(), 1);
                EXPECT_EQ(expressions.front(), context);
            }
        }
    }
}

TEST_F(OlapScanPrefixRangeTest, EscapesAndByteBounds) {
    for (auto [pattern, low, high] :
         std::vector<std::tuple<std::string, std::string, std::string>> {
                 {R"(ab\%c%)", "ab%c", "ab%d"},
                 {R"(ab\_c%)", "ab_c", "ab_d"},
                 {R"(ab\\c%)", R"(ab\c)", R"(ab\d)"}}) {
        reset();
        ASSERT_TRUE(normalize(function("like", pattern)).ok());
        expect_bounds(low, high);
    }
    reset();
    auto custom = function("like", "ab^_c%");
    custom->add_child(constant("^"));
    ASSERT_TRUE(normalize(custom).ok());
    expect_bounds("ab_c", "ab_d");
    for (const auto& [prefix, upper] : std::vector<std::pair<std::string, std::string>> {
                 {std::string("a\xff", 2), "b"},
                 {std::string("\xfe", 1), std::string("\xff", 1)},
                 {std::string("\xc3\xbf", 2), std::string("\xc3\xc0", 2)},
                 {std::string("a\0", 2), std::string("a\1", 2)}}) {
        reset();
        ASSERT_TRUE(normalize(function("starts_with", prefix)).ok());
        expect_bounds(prefix, upper);
    }
    reset();
    ASSERT_TRUE(normalize(function("starts_with", std::string(33, 'a'))).ok());
    // Valid VARCHAR bounds can exceed the inline budget; retain the ordinary range.
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
    EXPECT_TRUE(range().is_whole_value_range());
}

TEST_F(OlapScanPrefixRangeTest, IntersectionsDoNotReplaceOrdinaryFilters) {
    for (bool prefix_first : {false, true}) {
        reset();
        if (prefix_first) {
            ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
        }
        ASSERT_TRUE(range().add_range(SQLFilterOp::FILTER_LARGER, "abc1").ok());
        ASSERT_TRUE(range().add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, "zzz").ok());
        if (!prefix_first) {
            ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
        }
        ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());

        EXPECT_FALSE(keys.front()->begin_include);
        EXPECT_FALSE(keys.front()->end_include);
        EXPECT_EQ(keys.front()->begin_scan_range.get_field(0).as_string_view(), "abc1");
        EXPECT_EQ(keys.front()->end_scan_range.get_field(0).as_string_view(), "abd");
    }
    reset();
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_TRUE(normalize(function("starts_with", "abd")).ok());
    EXPECT_TRUE(_local->_eos);
    EXPECT_TRUE(_local->_scan_dependency->ready());
}

TEST_F(OlapScanPrefixRangeTest, PrefixKeepsInPredicateAcrossScanKeyCap) {
    _parent->_max_scan_key_num = 1;
    for (auto keys_type : {TKeysType::DUP_KEYS, TKeysType::AGG_KEYS, TKeysType::UNIQUE_KEYS}) {
        _parent->_olap_scan_node.__set_keyType(keys_type);
        _parent->_olap_scan_node.__set_enable_unique_key_merge_on_write(false);
        for (bool seekable : {false, true}) {
            for (const auto& [name, pattern] : std::vector<std::pair<std::string, std::string>> {
                         {"starts_with", "abc"}, {"like", "abc%"}}) {
                SCOPED_TRACE(testing::Message() << keys_type << ":" << seekable << ":" << name);
                // FE omits both key lists for cluster-key scans, whose
                // readers skip lexical seeks. The ordinary lexical path is the positive control.
                _parent->_olap_scan_node.__set_key_column_name(
                        seekable ? std::vector<std::string> {"k"} : std::vector<std::string> {});
                _parent->_olap_scan_node.__set_key_column_type(
                        seekable ? std::vector<TPrimitiveType::type> {TPrimitiveType::VARCHAR}
                                 : std::vector<TPrimitiveType::type> {});
                reset();
                auto set = build_set<TYPE_VARCHAR>();
                for (const std::string value : {"abc1", "zzz"}) {
                    ASSERT_TRUE(range().add_fixed_value(value).ok());
                    const StringRef ref(value);
                    set->insert(&ref);
                }
                auto in = create_in_list_predicate<PredicateType::IN_LIST>(
                        _slot->id(), "k", _slot->type(), set, false);
                _local->_slot_id_to_predicates[_slot->id()].push_back(in);
                // Two IN values exceed budget 1. The prefix may narrow the ordinary
                // scope, but cannot turn it into a point or subsume the IN predicate.
                ASSERT_EQ(range().get_fixed_value_size(), 2);
                // Start from the normalized IN range/predicate above. normalize() also
                // asserts that the complete prefix expression remains for final matching.
                ASSERT_TRUE(normalize(function(name, pattern)).ok());
                ASSERT_EQ(range().get_fixed_value_size(), 2);
                ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
                const auto& predicates = _local->_slot_id_to_predicates.at(_slot->id());
                ASSERT_EQ(predicates.size(), 1);
                EXPECT_EQ(predicates.front(), in);
                auto column = ColumnHelper::create_nullable_column<DataTypeString>(
                        {"abc1", "abc2", "zzz"}, {0, 0, 0});
                std::array<uint16_t, 3> selected {0, 1, 2};
                ASSERT_EQ(predicates.front()->evaluate(*column, selected.data(), selected.size()),
                          2);
                EXPECT_EQ(selected[0], 0);
                EXPECT_EQ(selected[1], 2);
                EXPECT_EQ(_local->_scan_keys.size(), seekable ? 1 : 0);
            }
        }
    }
}

TEST_F(OlapScanPrefixRangeTest, UnsupportedInputsLeaveRangeUntouched) {
    for (const auto& [name, pattern] :
         std::vector<std::pair<std::string, std::string>> {{"like", "%abc"},
                                                           {"like", "_abc"},
                                                           {"like", "%"},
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
        ASSERT_TRUE(normalize(function(name, pattern)).ok());
        EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
        EXPECT_TRUE(range().is_whole_value_range());
    }
    for (bool wrap : {false, true}) {
        reset();
        auto root = function("like", "abc%");
        root->_children[1] = constant("ignored%", true, wrap);
        ASSERT_TRUE(normalize(root).ok());
        EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
        EXPECT_TRUE(range().is_whole_value_range());
    }
    reset();
    auto dynamic = function("starts_with", "abc");
    std::static_pointer_cast<MockFnCall>(dynamic->children()[1])->_mock_is_constant = false;
    ASSERT_TRUE(normalize(dynamic).ok());
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
    EXPECT_TRUE(range().is_whole_value_range());
    auto* value_slot = _parent->_output_tuple_desc->slots()[2];
    ASSERT_TRUE(normalize(function("starts_with", "abc", value_slot)).ok());
    EXPECT_TRUE(std::get<ColumnValueRange<TYPE_VARCHAR>>(
                        _local->_slot_id_to_value_range.at(value_slot->id()))
                        .is_whole_value_range());
    auto reversed = function("starts_with", "abc");
    std::swap(reversed->_children[0], reversed->_children[1]);
    ASSERT_TRUE(normalize(reversed).ok());
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
    EXPECT_TRUE(range().is_whole_value_range());
    for (const auto& op : {"not", "or"}) {
        auto root = MockFnCall::create(op);
        root->_node_type = TExprNodeType::COMPOUND_PRED;
        root->add_child(function("like", "abc%"));
        if (std::string(op) == "or") {
            root->add_child(function("like", "abd%"));
        }
        ASSERT_TRUE(normalize(root).ok());
        EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
        EXPECT_TRUE(range().is_whole_value_range());
    }
}

TEST_F(OlapScanPrefixRangeTest, CastVirtualRuntimeAndEscapeShapesAreNotDerived) {
    auto casted = function("starts_with", "abc");
    auto cast = MockFnCall::create("cast");
    cast->_node_type = TExprNodeType::CAST_EXPR;
    cast->_data_type = _slot->type();
    cast->add_child(casted->children()[0]);
    casted->_children[0] = cast;
    ASSERT_TRUE(normalize(casted).ok());
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
    EXPECT_TRUE(range().is_whole_value_range());
    auto virtual_expr = function("starts_with", "abc");
    _slot->virtual_column_expr = std::make_shared<TExpr>();
    ASSERT_TRUE(normalize(virtual_expr).ok());
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
    EXPECT_TRUE(range().is_whole_value_range());
    _slot->virtual_column_expr.reset();
    auto wrong_type = function("starts_with", "abc");
    wrong_type->children()[0]->_data_type = std::make_shared<DataTypeString>(32, TYPE_CHAR);
    ASSERT_TRUE(normalize(wrong_type).ok());
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
    EXPECT_TRUE(range().is_whole_value_range());
    auto impl = function("starts_with", "abc");
    auto wrapped = RuntimeFilterExpr::create_shared(impl->clone_texpr_node(), impl, 1.0, false, 1);
    ASSERT_TRUE(normalize(wrapped).ok());
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
    EXPECT_TRUE(range().is_whole_value_range());
    for (const auto& escape : {constant("ignored", true), constant(""), constant("xx"),
                               constant(std::string("\xff", 1))}) {
        auto root = function("like", "abc%tail");
        root->add_child(escape);
        ASSERT_TRUE(normalize(root).ok());
        EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
        EXPECT_TRUE(range().is_whole_value_range());
    }
    auto nul_escape = function("like", std::string("ab\0%c%", 6));
    nul_escape->add_child(constant(std::string("\0", 1)));
    ASSERT_TRUE(normalize(nul_escape).ok());
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
    EXPECT_TRUE(range().is_whole_value_range());
    auto dynamic_escape = function("like", "abc%tail");
    auto escape = constant("^");
    escape->_mock_is_constant = false;
    dynamic_escape->add_child(escape);
    ASSERT_TRUE(normalize(dynamic_escape).ok());
    EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
    EXPECT_TRUE(range().is_whole_value_range());
}

TEST_F(OlapScanPrefixRangeTest, TableModesAndAggregateFastpaths) {
    for (auto mode : {TKeysType::DUP_KEYS, TKeysType::AGG_KEYS, TKeysType::UNIQUE_KEYS}) {
        reset();
        _parent->_olap_scan_node.__set_keyType(mode);
        _parent->_olap_scan_node.__set_enable_unique_key_merge_on_write(false);
        ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
        expect_bounds("abc", "abd");
    }
    reset();
    _parent->_olap_scan_node.__set_enable_unique_key_merge_on_write(true);
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    expect_bounds("abc", "abd");
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    EXPECT_EQ(_local->_scan_keys.size(), 1);
    reset();
    _parent->_olap_scan_node.__set_keyType(TKeysType::DUP_KEYS);
    for (auto agg : {TPushAggOp::COUNT_ON_INDEX, TPushAggOp::MINMAX}) {
        _parent->_push_down_agg_type = agg;
        ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
        EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
        EXPECT_TRUE(range().is_whole_value_range());
    }
}

TEST_F(OlapScanPrefixRangeTest, LegacyLayoutRetainsPredicateAndProfile) {
    _parent->_olap_scan_node.__set_keyType(TKeysType::UNIQUE_KEYS);
    _parent->_olap_scan_node.__set_enable_unique_key_merge_on_write(true);
    for (bool cluster_key : {false, true}) {
        for (bool profile_enabled : {false, true}) {
            reset();
            auto options = _state->query_options();
            options.__set_enable_profile(profile_enabled);
            _state->set_query_options(options);
            TabletSchemaPB schema_pb;
            schema_pb.set_keys_type(UNIQUE_KEYS);
            schema_pb.set_sort_type(cluster_key ? SortType::LEXICAL : SortType::ZORDER);
            if (cluster_key) {
                schema_pb.add_cluster_key_uids(1);
            }
            auto schema = std::make_shared<TabletSchema>();
            schema->init_from_pb(schema_pb);
            ASSERT_FALSE(schema->supports_key_range_seek());

            auto rowset = std::make_shared<BetaRowset>(schema, std::make_shared<RowsetMeta>(), "");
            RowsetReaderSharedPtr reader;
            ASSERT_TRUE(rowset->create_reader(&reader).ok());
            _local->_read_sources.resize(1);
            _local->_read_sources.front().rs_splits.emplace_back(std::move(reader));
            for (int64_t tablet_id : {17, 23}) {
                auto scan_range = std::make_unique<TPaloScanRange>();
                scan_range->__set_tablet_id(tablet_id);
                _local->_scan_ranges.push_back(std::move(scan_range));
            }
            ASSERT_TRUE(range().add_fixed_value("abc1").ok());
            auto eq = create_comparison_predicate<PredicateType::EQ>(
                    _slot->id(), "k", _slot->type(), Field::create_field<TYPE_VARCHAR>("abc1"),
                    false);
            _local->_slot_id_to_predicates[_slot->id()].push_back(eq);
            ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
            ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
            EXPECT_EQ(_local->_scan_keys.size(), 0);
            EXPECT_TRUE(_local->_slot_id_to_prefix_range.empty());
            ASSERT_EQ(_local->_slot_id_to_predicates.at(_slot->id()).size(), 1);
            EXPECT_EQ(_local->_slot_id_to_predicates.at(_slot->id()).front(), eq);
            const auto* key_ranges = _local->custom_profile()->get_info_string("KeyRanges");
            const auto* tablet_ids = _local->custom_profile()->get_info_string("TabletIds");
            if (profile_enabled) {
                ASSERT_NE(key_ranges, nullptr);
                ASSERT_NE(tablet_ids, nullptr);
                EXPECT_EQ(*key_ranges, "ScanKeys:");
                EXPECT_EQ(*tablet_ids, "[17, 23]");
            } else {
                EXPECT_EQ(key_ranges, nullptr);
                EXPECT_EQ(tablet_ids, nullptr);
            }
        }
    }
}

TEST_F(OlapScanPrefixRangeTest, CompoundKeysRequireFixedLeftPrefix) {
    _parent->_olap_scan_node.__set_key_column_name({"k0", "k"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::INT, TPrimitiveType::VARCHAR});
    auto* left_slot = _parent->_output_tuple_desc->slots()[0];
    auto& left = std::get<ColumnValueRange<TYPE_INT>>(
            _local->_slot_id_to_value_range.at(left_slot->id()));
    ASSERT_TRUE(left.add_fixed_value(7).ok());
    ASSERT_TRUE(left.add_fixed_value(9).ok());
    ASSERT_TRUE(normalize(function("like", "abc%tail")).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 2);

    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_EQ(keys[i]->begin_scan_range.size(), 2);
        EXPECT_EQ(keys[i]->begin_scan_range.get_field(0), Field::create_field<TYPE_INT>(i ? 9 : 7));
        EXPECT_EQ(keys[i]->begin_scan_range.get_field(1).as_string_view(), "abc");
        EXPECT_EQ(keys[i]->end_scan_range.get_field(1).as_string_view(), "abd");
        EXPECT_FALSE(keys.front()->end_include);
    }
    reset();
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    keys.clear();
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 1);
    EXPECT_EQ(keys[0]->begin_scan_range.size(), 1);
    EXPECT_EQ(keys[0]->end_scan_range.size(), 1);
}

TEST_F(OlapScanPrefixRangeTest, UnreachedPrefixDoesNotRetainExactLeadingRange) {
    _parent->_olap_scan_node.__set_key_column_name({"v", "k"});
    _parent->_olap_scan_node.__set_key_column_type(
            {TPrimitiveType::VARCHAR, TPrimitiveType::VARCHAR});
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "UnreachedPrefixBudget", 1);
    _state->set_query_mem_tracker(tracker);
    auto* leading_slot = _parent->_output_tuple_desc->slots()[2];
    auto& leading = std::get<ColumnValueRange<TYPE_VARCHAR>>(
            _local->_slot_id_to_value_range.at(leading_slot->id()));
    const std::string lower(60000, 'a');
    const std::string upper(60000, 'z');
    ASSERT_TRUE(leading.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, lower).ok());
    ASSERT_TRUE(leading.add_range(SQLFilterOp::FILTER_LESS, upper).ok());
    _local->_slot_id_to_predicates[leading_slot->id()] = {
            create_comparison_predicate<PredicateType::GE>(
                    leading_slot->id(), "v", leading_slot->type(),
                    Field::create_field<TYPE_VARCHAR>(lower), false),
            create_comparison_predicate<PredicateType::LT>(
                    leading_slot->id(), "v", leading_slot->type(),
                    Field::create_field<TYPE_VARCHAR>(upper), false)};
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    EXPECT_EQ(_local->_slot_id_to_predicates.count(leading_slot->id()), 0);
    EXPECT_EQ(tracker->consumption(), 0);
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 1);
    ASSERT_EQ(keys.front()->begin_scan_range.size(), 1);
    EXPECT_EQ(keys.front()->begin_scan_range.get_field(0).as_string_view(), lower);
    EXPECT_EQ(keys.front()->end_scan_range.get_field(0).as_string_view(), upper);
    // The later prefix remains a residual; the wide leading column can stay deferred.
    EXPECT_EQ(_local->_slot_id_to_value_range.count(_slot->id()), 1);
}

TEST_F(OlapScanPrefixRangeTest, CompoundLeftRangeAndKeyBudgetDoNotConsumeLaterRange) {
    _parent->_olap_scan_node.__set_key_column_name({"k0", "k"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::INT, TPrimitiveType::VARCHAR});
    auto* left_slot = _parent->_output_tuple_desc->slots()[0];
    _parent->_max_scan_key_num = 1;
    for (bool budget_fallback : {false, true}) {
        reset();
        auto& left = std::get<ColumnValueRange<TYPE_INT>>(
                _local->_slot_id_to_value_range.at(left_slot->id()));
        if (budget_fallback) {
            _parent->_max_scan_key_num = 1;
            ASSERT_TRUE(left.add_fixed_value(7).ok());
            ASSERT_TRUE(left.add_fixed_value(9).ok());
        } else {
            ASSERT_TRUE(left.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, 7).ok());
            ASSERT_TRUE(left.add_range(SQLFilterOp::FILTER_LESS, 10).ok());
        }
        ASSERT_TRUE(normalize(function("like", "abc%tail")).ok());
        ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
        ASSERT_EQ(keys.size(), 1);
        EXPECT_EQ(keys[0]->begin_scan_range.size(), 1);
        EXPECT_EQ(keys[0]->end_scan_range.size(), 1);
        EXPECT_EQ(_local->_slot_id_to_value_range.count(_slot->id()), 1);
    }
    reset();
    _parent->_colname_to_slot_id.erase("k0");
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    EXPECT_EQ(_local->_scan_keys.size(), 0);
}

TEST_F(OlapScanPrefixRangeTest, NarrowIntegerLeftRangeCanBecomeExactPointPrefixes) {
    _parent->_olap_scan_node.__set_key_column_name({"k0", "k"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::INT, TPrimitiveType::VARCHAR});
    auto* left_slot = _parent->_output_tuple_desc->slots()[0];
    auto& left = std::get<ColumnValueRange<TYPE_INT>>(
            _local->_slot_id_to_value_range.at(left_slot->id()));
    ASSERT_TRUE(left.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, 7).ok());
    ASSERT_TRUE(left.add_range(SQLFilterOp::FILTER_LESS, 10).ok());
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 3);

    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_EQ(keys[i]->begin_scan_range.size(), 2);
        EXPECT_EQ(keys[i]->begin_scan_range.get_field(0),
                  Field::create_field<TYPE_INT>(static_cast<int32_t>(7 + i)));
        EXPECT_EQ(keys[i]->end_scan_range.get_field(0),
                  Field::create_field<TYPE_INT>(static_cast<int32_t>(7 + i)));
        EXPECT_EQ(keys[i]->begin_scan_range.get_field(1).as_string_view(), "abc");
        EXPECT_EQ(keys[i]->end_scan_range.get_field(1).as_string_view(), "abd");
        EXPECT_FALSE(keys.front()->end_include);
    }
}

} // namespace doris
