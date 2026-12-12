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
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <functional>
#include <limits>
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
#include "core/types.h"
#include "exec/pipeline/dependency.h"
#include "exec/pipeline/thrift_builder.h"
#include "exec/scan/olap_scanner.h"
#include "exec/scan/scan_key_memory.h"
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
#include "runtime/workload_group/workload_group.h"
#include "runtime/workload_management/resource_context.h"
#include "storage/iterator/block_reader.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/column_helper.h"
#include "testutil/desc_tbl_builder.h"
#include "testutil/mock/mock_fn_call.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/mock/mock_slot_ref.h"
#include "util/uid_util.h"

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
        EXPECT_EQ(range().get_range_min_value(), low);
        EXPECT_EQ(range().get_range_max_value(), high);
        EXPECT_EQ(range().get_range_low_op(), SQLFilterOp::FILTER_LARGER_OR_EQUAL);
        EXPECT_EQ(range().get_range_high_op(), SQLFilterOp::FILTER_LESS);
        EXPECT_FALSE(range().contain_null());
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
        EXPECT_TRUE(keys[0]->begin_include);
        EXPECT_FALSE(keys[0]->end_include);
        ASSERT_EQ(keys[0]->begin_scan_range.size(), 1);
        EXPECT_EQ(keys[0]->begin_scan_range.get_field(0).as_string_view(), "abc");
        EXPECT_EQ(keys[0]->end_scan_range.get_field(0).as_string_view(), "abd");
    }
}

TEST_F(OlapScanPrefixRangeTest, LargeConstantsKeepNativeRangeAndKeyOwnersBounded) {
    // Test the actual range/key owners, not merely the (already tracked) constant column.
    // Closing the scan does not clear its range map, so fallback must never populate it.
    auto options = _state->query_options();
    options.__set_enable_reserve_memory(false);
    _state->set_query_options(options);
    for (size_t size : {size_t(129), size_t(65536)}) {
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
                EXPECT_FALSE(_local->_has_string_prefix_range);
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
    // The exact budget remains eligible and all native key payloads have that bound.
    for (const auto& name : {"starts_with", "like"}) {
        reset();
        const std::string prefix(128, 'a');
        ASSERT_TRUE(
                normalize(function(name, prefix + (std::string_view(name) == "like" ? "%" : "")))
                        .ok());
        expect_bounds(prefix, std::string(127, 'a') + "b");
        ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
        ASSERT_EQ(keys.size(), 1);
        EXPECT_EQ(keys.front()->begin_scan_range.get_field(0).as_string_view().size(), 128);
        EXPECT_EQ(keys.front()->end_scan_range.get_field(0).as_string_view().size(), 128);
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
    EXPECT_FALSE(_local->_has_string_prefix_range);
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

TEST_F(OlapScanPrefixRangeTest, PrefixIntersectionChargesAllScannerCopiesUntilDestruction) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "PrefixKeys");
    _state->set_query_mem_tracker(tracker);
    auto resource = ResourceContext::create_shared();
    resource->memory_context()->set_mem_tracker(tracker);
    const auto group_id = UniqueId::gen_uid();
    WorkloadGroupInfo info {.id = static_cast<uint64_t>(group_id.lo), .name = group_id.to_string()};
    auto group = std::make_shared<WorkloadGroup>(info);
    ASSERT_TRUE(group->add_resource_ctx(TUniqueId {}, resource).ok());
    const auto initial = tracker->consumption();
    // Ordinary VInPredicate normalization has no early cap: prefix intersection
    // turns IN1025 into IN1024 and activates 1024 point seeks rather than a scope.
    TExprNode node;
    node.__set_node_type(TExprNodeType::IN_PRED);
    node.__set_type(create_type_desc(TYPE_BOOLEAN));
    node.in_predicate.__set_is_not_in(false);
    auto in = std::make_shared<VInPredicate>(node);
    in->add_child(std::make_shared<VSlotRef>(_slot));
    for (int i = 0; i < 1024; ++i) {
        const auto value = "abc" + std::string(120, 'a') + fmt::format("{:05d}", i);
        in->add_child(std::make_shared<VLiteral>(_slot->type(),
                                                 Field::create_field<TYPE_VARCHAR>(value)));
    }
    in->add_child(
            std::make_shared<VLiteral>(_slot->type(), Field::create_field<TYPE_VARCHAR>("zzz")));
    auto ctx = VExprContext::create_shared(in);
    auto prepared = ctx->prepare(_state.get(), RowDescriptor(*_descs, {0}));
    ASSERT_TRUE(prepared.ok()) << prepared;
    ASSERT_TRUE(ctx->open(_state.get()).ok());
    _contexts.push_back(ctx);
    VExprSPtr retained;
    ASSERT_TRUE(_local->_normalize_predicate(ctx.get(), in, retained).ok());
    ASSERT_EQ(range().get_fixed_value_size(), 1025);
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_EQ(range().get_fixed_value_size(), 1024);
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    ASSERT_EQ(_local->_scan_keys.size(), 1024);
    ASSERT_NE(_local->_scan_key_memory, nullptr);
    const auto local_charge = _local->_scan_key_memory->bytes();
    EXPECT_GE(tracker->consumption() - initial, local_charge);
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&_local->_cond_ranges).ok());
    std::vector<OlapScanRange*> keys;
    for (const auto& key : _local->_cond_ranges) {
        keys.push_back(key.get());
    }
    auto make_scanner = [&]() {
        OlapScanner::Params params;
        params.state = _state.get();
        params.profile = _local->_custom_profile.get();
        params.limit = -1;
        return std::make_unique<OlapScanner>(_local.get(), std::move(params));
    };
    const auto before_scanners = tracker->consumption();
    auto first = make_scanner();
    auto second = make_scanner();
    ASSERT_TRUE(first->_reserve_scan_key_memory(keys).ok());
    const auto scanner_charge = first->_scan_key_memory->bytes();
    EXPECT_GE(scanner_charge, 4 * 1024 * 128);
    tracker->set_limit(before_scanners + scanner_charge);
    const auto rejected = second->_reserve_scan_key_memory(keys);
    EXPECT_TRUE(rejected.is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_TRUE(second->_tablet_reader_params.start_key.empty());
    EXPECT_TRUE(second->_tablet_reader_params.end_key.empty());
    EXPECT_EQ(tracker->consumption(), before_scanners + scanner_charge);
    tracker->set_limit(-1);
    ASSERT_TRUE(second->_reserve_scan_key_memory(keys).ok());
    EXPECT_EQ(tracker->consumption(), before_scanners + 2 * scanner_charge);
    EXPECT_EQ(group->memory_used(), tracker->consumption());
    bool low = false, high = false;
    group->check_mem_used(&low, &high);
    EXPECT_TRUE(high);
    // Materialize the same ReaderParams owners as prepare; RowCursor's second
    // copy is already covered. No actual multi-megabyte buffer is used to charge.
    for (auto* key : keys) {
        first->_tablet_reader_params.start_key.push_back(key->begin_scan_range);
        first->_tablet_reader_params.end_key.push_back(key->end_scan_range);
    }
    auto schema = std::make_shared<TabletSchema>();
    TabletColumn column;
    column.set_type(FieldType::OLAP_FIELD_TYPE_VARCHAR);
    column.set_length(128);
    column.set_is_key(true);
    column.set_unique_id(0);
    schema->append_column(column);
    first->_tablet_reader = std::make_unique<BlockReader>();
    first->_tablet_reader->_tablet_schema = schema;
    ASSERT_TRUE(first->_tablet_reader->_init_keys_param(first->_tablet_reader_params).ok());
    ASSERT_EQ(first->_tablet_reader->_keys_param.start_keys.size(), 1024);
    ASSERT_EQ(first->_tablet_reader->_keys_param.end_keys.size(), 1024);
    EXPECT_EQ(group->memory_used(), tracker->consumption());
    // A scanner that is not prepared still closes, but retains ReaderParams and cursors.
    ASSERT_TRUE(first->close(_state.get()).ok());
    EXPECT_EQ(tracker->consumption(), before_scanners + 2 * scanner_charge);
    first.reset();
    EXPECT_EQ(tracker->consumption(), before_scanners + scanner_charge);
    second.reset();
    EXPECT_EQ(tracker->consumption(), before_scanners);
    _local.reset();
    EXPECT_EQ(tracker->consumption(), before_scanners - local_charge);
    EXPECT_EQ(group->memory_used(), tracker->consumption());
}

TEST_F(OlapScanPrefixRangeTest, PrefixKeyMemoryChargesIntegerRangeSplitting) {
    _parent->_olap_scan_node.__set_key_column_name({"k0", "k"});
    _parent->_olap_scan_node.__set_key_column_type({TPrimitiveType::INT, TPrimitiveType::VARCHAR});
    auto& leading = std::get<ColumnValueRange<TYPE_INT>>(
            _local->_slot_id_to_value_range.at(_parent->_output_tuple_desc->slots()[0]->id()));
    ASSERT_TRUE(leading.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, 1).ok());
    ASSERT_TRUE(leading.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, 1024).ok());
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    EXPECT_GT(_local->_scan_keys.size(), 1);
    EXPECT_GE(_local->_scan_key_memory->bytes(),
              _local->_scan_keys.size() * 2 * (sizeof(OlapTuple) + sizeof(Field)));
}

TEST_F(OlapScanPrefixRangeTest, UnsplitLeadingRangeDoesNotChargeConfiguredCap) {
    _parent->_olap_scan_node.__set_key_column_name({"k0", "k"});
    _parent->_olap_scan_node.__set_key_column_type(
            {TPrimitiveType::BIGINT, TPrimitiveType::VARCHAR});
    _parent->_max_scan_key_num = 1000000;
    for (bool only_null : {false, true}) {
        reset();
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                        "UnsplitPrefixKeys", 2 * 1024 * 1024);
        _state->set_query_mem_tracker(tracker);
        ColumnValueRange<TYPE_BIGINT> leading("k0", true, 0, 0);
        if (only_null) {
            leading.set_contain_null(true);
        }
        _local->_slot_id_to_value_range.at(_parent->_output_tuple_desc->slots()[0]->id()) = leading;
        ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
        const auto status = _local->_build_key_ranges_and_filters();
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ(_local->_scan_keys.size(), 1);
        EXPECT_LT(_local->_scan_key_memory->bytes(), 64 * 1024);
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
        ASSERT_EQ(keys.size(), 1);
        ASSERT_EQ(keys[0]->begin_scan_range.size(), 1);
        EXPECT_TRUE(keys[0]->begin_scan_range.get_field(0).is_null());
        EXPECT_EQ(keys[0]->end_scan_range.get_field(0).is_null(), only_null);
        _local.reset();
        EXPECT_EQ(tracker->consumption(), 0);
    }
}

TEST_F(OlapScanPrefixRangeTest, MixedLengthCartesianKeysChargeTotalPayload) {
    _parent->_olap_scan_node.__set_key_column_name({"v", "k0", "k"});
    _parent->_olap_scan_node.__set_key_column_type(
            {TPrimitiveType::VARCHAR, TPrimitiveType::INT, TPrimitiveType::VARCHAR});
    _parent->_max_scan_key_num = 2048;
    // 2048 three-column pairs need Field-vector capacity too (Field can be 320
    // bytes). 64 MiB admits that constant headroom, but not longest-value * count.
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "MixedPrefixKeys", 64 * 1024 * 1024);
    _state->set_query_mem_tracker(tracker);
    auto& leading = std::get<ColumnValueRange<TYPE_VARCHAR>>(
            _local->_slot_id_to_value_range.at(_parent->_output_tuple_desc->slots()[2]->id()));
    const std::string long_value(65500, 'a');
    ASSERT_TRUE(leading.add_fixed_value(long_value).ok());
    for (int i = 0; i < 1023; ++i) {
        ASSERT_TRUE(leading.add_fixed_value(fmt::format("b{:04d}", i)).ok());
    }
    auto& middle = std::get<ColumnValueRange<TYPE_INT>>(
            _local->_slot_id_to_value_range.at(_parent->_output_tuple_desc->slots()[0]->id()));
    ASSERT_TRUE(middle.add_fixed_value(1).ok());
    ASSERT_TRUE(middle.add_fixed_value(2).ok());
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    const auto status = _local->_build_key_ranges_and_filters();
    ASSERT_TRUE(status.ok()) << status << "; charge=" << _local->_scan_key_memory->bytes()
                             << "; keys=" << _local->_scan_keys.size()
                             << "; field_size=" << sizeof(Field);
    ASSERT_EQ(_local->_scan_keys.size(), 2048);
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&keys).ok());
    size_t long_count = 0;
    for (const auto& key : keys) {
        ASSERT_EQ(key->begin_scan_range.size(), 3);
        EXPECT_EQ(key->begin_scan_range.get_field(2).as_string_view(), "abc");
        EXPECT_EQ(key->end_scan_range.get_field(2).as_string_view(), "abd");
        long_count += key->begin_scan_range.get_field(0).as_string_view() == long_value;
    }
    EXPECT_EQ(long_count, 2);
    EXPECT_LT(_local->_scan_key_memory->bytes(), 64 * 1024 * 1024);
    EXPECT_GE(_local->_scan_key_memory->bytes(), 4 * long_value.size());
    _local.reset();
    EXPECT_EQ(tracker->consumption(), 0);
}

TEST_F(OlapScanPrefixRangeTest, UnopenedScannerReleasesChargeBeforeSiblingReservation) {
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "PrunedPrefixKeys");
    _state->set_query_mem_tracker(tracker);
    auto resource = ResourceContext::create_shared();
    resource->memory_context()->set_mem_tracker(tracker);
    const auto id = UniqueId::gen_uid();
    WorkloadGroupInfo info {.id = static_cast<uint64_t>(id.lo), .name = id.to_string()};
    auto group = std::make_shared<WorkloadGroup>(info);
    ASSERT_TRUE(group->add_resource_ctx(TUniqueId {}, resource).ok());
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
    ASSERT_TRUE(_local->_scan_keys.get_key_range(&_local->_cond_ranges).ok());
    std::vector<OlapScanRange*> keys {_local->_cond_ranges.front().get()};
    auto make_scanner = [&]() {
        OlapScanner::Params params;
        params.state = _state.get();
        params.profile = _local->_custom_profile.get();
        params.limit = -1;
        return std::make_unique<OlapScanner>(_local.get(), std::move(params));
    };
    const auto before = tracker->consumption();
    auto first = make_scanner();
    auto sibling = make_scanner();
    ASSERT_TRUE(first->_reserve_scan_key_memory(keys).ok());
    const auto charge = first->_scan_key_memory->bytes();
    first->_tablet_reader_params.start_key.push_back(keys[0]->begin_scan_range);
    first->_tablet_reader_params.end_key.push_back(keys[0]->end_scan_range);
    auto schema = std::make_shared<TabletSchema>();
    TabletColumn column;
    column.set_type(FieldType::OLAP_FIELD_TYPE_VARCHAR);
    column.set_length(32);
    column.set_is_key(true);
    column.set_unique_id(0);
    schema->append_column(column);
    first->_tablet_reader = std::make_unique<BlockReader>();
    first->_tablet_reader->_tablet_schema = schema;
    ASSERT_TRUE(first->_tablet_reader->_init_keys_param(first->_tablet_reader_params).ok());
    ASSERT_EQ(first->_tablet_reader->_keys_param.start_keys.size(), 1);
    first->_has_prepared = true;
    tracker->set_limit(before + charge);
    EXPECT_TRUE(sibling->_reserve_scan_key_memory(keys).is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    // A late partition/bucket RF discards this prepared scanner before open().
    // Keep the scanner alive, just as the local state's ScannerDelegate does.
    first->release_unopened_resources();
    EXPECT_FALSE(first->_has_prepared);
    EXPECT_EQ(first->_tablet_reader, nullptr);
    EXPECT_TRUE(first->_tablet_reader_params.start_key.empty());
    EXPECT_TRUE(first->_tablet_reader_params.end_key.empty());
    EXPECT_EQ(first->_scan_key_memory, nullptr);
    EXPECT_EQ(tracker->consumption(), before);
    EXPECT_EQ(group->memory_used(), before);
    ASSERT_TRUE(sibling->_reserve_scan_key_memory(keys).ok());
    EXPECT_EQ(tracker->consumption(), before + charge);
    sibling->release_unopened_resources();
    EXPECT_EQ(tracker->consumption(), before);
    // Final cleanup must not release the same charge twice.
    first.reset();
    sibling.reset();
    EXPECT_EQ(tracker->consumption(), before);
}

TEST_F(OlapScanPrefixRangeTest, SplitPlanMatchesMaterializedPairs) {
    struct Case {
        int64_t low;
        int64_t high;
        int cap;
        bool exclusive;
        size_t expected_count;
    };
    const std::vector<Case> cases {{1, 10, 1, false, 1},
                                   {1, 10, 4, false, 4},
                                   {1, 10, 4, true, 4},
                                   {0, 3, 1024, false, 4},
                                   {0, 4 * (1 << 20), 4, false, 4},
                                   {0, 4 * ((1 << 20) + 1), 4, false, 1},
                                   {std::numeric_limits<int64_t>::min(),
                                    std::numeric_limits<int64_t>::max(), 1000000, false, 1}};
    for (const auto& c : cases) {
        SCOPED_TRACE(testing::Message() << c.low << "," << c.high << ",cap=" << c.cap);
        ColumnValueRange<TYPE_BIGINT> range("k0", false, 0, 0);
        ASSERT_TRUE(range.add_range(c.exclusive ? SQLFilterOp::FILTER_LARGER
                                                : SQLFilterOp::FILTER_LARGER_OR_EQUAL,
                                    c.low)
                            .ok());
        ASSERT_TRUE(range.add_range(c.exclusive ? SQLFilterOp::FILTER_LESS
                                                : SQLFilterOp::FILTER_LESS_OR_EQUAL,
                                    c.high)
                            .ok());
        OlapScanKeys keys;
        keys.set_is_convertible(true);
        bool exact = true, eos = false, stop = false, called = false;
        const auto status =
                keys.extend_scan_key(range, c.cap, &exact, &eos, &stop, [&](int64_t bytes) {
                    EXPECT_EQ(keys.size(), 0);
                    EXPECT_GT(bytes, 0);
                    called = true;
                    return Status::OK();
                });
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_TRUE(called);
        EXPECT_EQ(keys.size(), c.expected_count);
    }
    // NULL-inclusive small scope and NULL-only must match the same split plan.
    for (bool only_null : {false, true}) {
        ColumnValueRange<TYPE_TINYINT> range("k0", true, 0, 0);
        if (only_null) {
            range.set_contain_null(true);
        }
        std::vector<OlapTuple> begins, ends;
        bool begin_include = false, end_include = false;
        ASSERT_FALSE(range.convert_to_close_range(begins, ends, begin_include, end_include));
        const auto plan = range.get_range_split_plan(1000000);
        EXPECT_EQ(plan.count, only_null ? 1 : 257);
        range.convert_to_avg_range_value(begins, ends, begin_include, end_include, plan);
        EXPECT_EQ(begins.size(), plan.count);
        EXPECT_EQ(ends.size(), plan.count);
    }
}

TEST_F(OlapScanPrefixRangeTest, Unsigned128SplitPlanMatchesMaterializedPairs) {
    auto check = [this]<PrimitiveType type>() {
        const uint128_t max = ~uint128_t(0);
        struct Case {
            uint128_t low;
            uint128_t high;
            int cap;
            size_t count;
            bool no_split;
            bool nullable = false;
            bool only_null = false;
        };
        const std::vector<Case> cases {{0, max, 48, 1, true},
                                       {0, max, 1000000, 1, true},
                                       {0, max, 48, 1, true, true},
                                       {0, max, 1, 1, true, true},
                                       {0, max, 48, 1, true, true, true},
                                       {1, (uint128_t(1) << 127) + 1, 48, 1, true},
                                       {0, (uint128_t(1) << 127) - 1, 48, 1, true},
                                       {max - 9, max, 4, 4, false},
                                       {0, 3, 48, 4, false}};
        for (const auto& c : cases) {
            SCOPED_TRACE(testing::Message()
                         << "type=" << type << ",cap=" << c.cap << ",count=" << c.count
                         << ",nullable=" << c.nullable << ",null_only=" << c.only_null);
            ColumnValueRange<type> source("k0", c.nullable, 0, 0);
            if (c.only_null) {
                source.set_contain_null(true);
            } else if (c.low != 0 || c.high != max) {
                ASSERT_TRUE(source.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, c.low).ok());
                ASSERT_TRUE(source.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, c.high).ok());
            }
            auto range = source;
            std::vector<OlapTuple> begins, ends;
            bool begin_include = false, end_include = false;
            ASSERT_FALSE(range.convert_to_close_range(begins, ends, begin_include, end_include));
            const auto plan = range.get_range_split_plan(c.cap);
            // Verify the bounded plan before constructing any tuples from a wide domain.
            ASSERT_EQ(plan.no_split, c.no_split);
            ASSERT_EQ(plan.count, c.count);
            range.convert_to_avg_range_value(begins, ends, begin_include, end_include, plan);
            ASSERT_EQ(begins.size(), plan.count);
            ASSERT_EQ(ends.size(), plan.count);
            EXPECT_TRUE(begin_include);
            EXPECT_TRUE(end_include);
            if (c.nullable) {
                EXPECT_TRUE(begins.front().get_field(0).is_null());
            } else {
                EXPECT_EQ(begins.front().get_field(0).template get<type>(), c.low);
            }
            if (c.only_null) {
                EXPECT_TRUE(ends.back().get_field(0).is_null());
            } else {
                EXPECT_EQ(ends.back().get_field(0).template get<type>(), c.high);
            }
            // Exercise both ordinary callers and the prefix caller's reservation path.
            for (bool with_prefix : {false, true}) {
                reset();
                if (with_prefix) {
                    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
                }
                auto key_range = source;
                OlapScanKeys keys;
                keys.set_is_convertible(true);
                bool exact = true, eos = false, stop = false, called = false;
                std::function<Status(int64_t)> reserve;
                if (with_prefix) {
                    reserve = [&](int64_t bytes) {
                        EXPECT_EQ(keys.size(), 0);
                        EXPECT_GT(bytes, 0);
                        called = true;
                        return Status::OK();
                    };
                }
                ASSERT_TRUE(
                        keys.extend_scan_key(key_range, c.cap, &exact, &eos, &stop, reserve).ok());
                EXPECT_EQ(called, with_prefix);
                EXPECT_FALSE(eos);
                EXPECT_FALSE(stop);
                EXPECT_EQ(keys.size(), plan.count);
                if (with_prefix) {
                    ASSERT_TRUE(
                            keys.extend_scan_key(this->range(), c.cap, &exact, &eos, &stop).ok());
                    EXPECT_EQ(keys.size(), plan.count);
                }
            }
        }
    };
    ASSERT_NO_FATAL_FAILURE(check.template operator()<TYPE_IPV6>());
    ASSERT_NO_FATAL_FAILURE(check.template operator()<TYPE_UUID>());
}

TEST_F(OlapScanPrefixRangeTest, KeyReservationFailurePrecedesTupleCopies) {
    ColumnValueRange<TYPE_VARCHAR> range("k", false, 0, 0);
    ASSERT_TRUE(range.add_fixed_value(std::string(1024, 'a')).ok());
    OlapScanKeys keys;
    bool exact = true, eos = false, stop = false;
    const auto status = keys.extend_scan_key(range, 1024, &exact, &eos, &stop, [&](int64_t bytes) {
        EXPECT_GT(bytes, 2 * 1024);
        EXPECT_EQ(keys.size(), 0);
        return Status::MemoryLimitExceeded("test budget");
    });
    EXPECT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(keys.size(), 0);
}

TEST_F(OlapScanPrefixRangeTest, NativeKeyChargeRejectsCopiesBeforeMaterialization) {
    auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                    "SmallPrefixKeys", 1024);
    _state->set_query_mem_tracker(tracker);
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    const auto status = _local->_build_key_ranges_and_filters();
    EXPECT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(_local->_scan_keys.size(), 0);
    EXPECT_EQ(tracker->consumption(), 0);
    _local.reset();
    EXPECT_EQ(tracker->consumption(), 0);
    ScanKeyMemory memory(tracker);
    EXPECT_TRUE(memory.grow_for_copies(std::numeric_limits<size_t>::max(), 128)
                        .is<ErrorCode::MEM_LIMIT_EXCEEDED>());
    EXPECT_EQ(tracker->consumption(), 0);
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
            EXPECT_TRUE(_local->_slot_id_to_predicates.at(_slot->id()).empty());

            // A UDF may accept keys outside [abc, abd), or NULL. It must still be evaluated.
            reset();
            auto context = VExprContext::create_shared(root);
            _local->_conjuncts = {context};
            ASSERT_TRUE(_local->_normalize_conjuncts(_state.get()).ok());
            EXPECT_TRUE(range().is_whole_value_range());
            EXPECT_TRUE(range().contain_null());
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
                 {std::string("a\0", 2), std::string("a\1", 2)},
                 {std::string(33, 'a'), std::string(32, 'a') + "b"}}) {
        reset();
        ASSERT_TRUE(normalize(function("starts_with", prefix)).ok());
        expect_bounds(prefix, upper);
    }
}

TEST_F(OlapScanPrefixRangeTest, IntersectionsPreserveNecessaryNotSufficientSemantics) {
    for (bool prefix_first : {false, true}) {
        reset();
        if (prefix_first) {
            ASSERT_TRUE(normalize(function("like", "abc%tail")).ok());
        }
        ASSERT_TRUE(range().add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, "abb").ok());
        ASSERT_TRUE(range().add_range(SQLFilterOp::FILTER_LESS, "abc9").ok());
        if (!prefix_first) {
            ASSERT_TRUE(normalize(function("like", "abc%tail")).ok());
        }
        expect_bounds("abc", "abc9");
    }
    reset();
    for (const auto& value : {"aba", "abc1", "abc2", "abd"}) {
        ASSERT_TRUE(range().add_fixed_value(value).ok());
    }
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    EXPECT_EQ(range().get_fixed_value_set(),
              (ColumnValueRange<TYPE_VARCHAR>::SetType {"abc1", "abc2"}));
    reset();
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    ASSERT_TRUE(normalize(function("starts_with", "abc1")).ok());
    expect_bounds("abc1", "abc2");
    reset();
    ASSERT_TRUE(range().add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, "abd").ok());
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    EXPECT_TRUE(range().is_empty_value_range());
    reset();
    _local->_conjuncts = {VExprContext::create_shared(function("starts_with", "abc")),
                          VExprContext::create_shared(function("starts_with", "abd"))};
    EXPECT_FALSE(_local->_scan_dependency->ready());
    ASSERT_TRUE(_local->_normalize_conjuncts(_state.get()).ok());
    EXPECT_TRUE(range().is_empty_value_range());
    EXPECT_TRUE(_local->_eos);
    EXPECT_TRUE(_local->_scan_dependency->ready());
    reset();
    range().set_contain_null(true);
    ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
    EXPECT_TRUE(range().is_empty_value_range());
}

TEST_F(OlapScanPrefixRangeTest, LexicalSeekSubsumesInPredicateAcrossPrefixBudgetBoundary) {
    _parent->_max_scan_key_num = 1;
    for (auto keys_type : {TKeysType::DUP_KEYS, TKeysType::AGG_KEYS, TKeysType::UNIQUE_KEYS}) {
        _parent->_olap_scan_node.__set_keyType(keys_type);
        _parent->_olap_scan_node.__set_enable_unique_key_merge_on_write(false);
        for (bool seekable : {false, true}) {
            for (const auto& [name, pattern] : std::vector<std::pair<std::string, std::string>> {
                         {"starts_with", "abc"}, {"like", "abc%"}}) {
                SCOPED_TRACE(testing::Message() << keys_type << ":" << seekable << ":" << name);
                // FE omits both key lists for legacy ZORDER and cluster-key scans, whose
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
                // Two IN values exceed budget 1; a lexical prefix intersection leaves one.
                ASSERT_EQ(range().get_fixed_value_size(), 2);
                // Start from the normalized IN range/predicate above. normalize() also
                // asserts that the complete prefix expression remains for final matching.
                ASSERT_TRUE(normalize(function(name, pattern)).ok());
                ASSERT_EQ(range().get_fixed_value_size(), seekable ? 1 : 2);
                ASSERT_TRUE(_local->_build_key_ranges_and_filters().ok());
                if (seekable) {
                    EXPECT_EQ(_local->_slot_id_to_predicates.count(_slot->id()), 0);
                    EXPECT_EQ(_local->_scan_keys.size(), 1);
                    continue;
                }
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
                // A nonempty key list may also come from an old FE planning a ZORDER scan.
                // Keep IN in both cases, but lexical readers still use the inferred point seek.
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
        EXPECT_TRUE(range().is_whole_value_range());
    }
    for (bool wrap : {false, true}) {
        reset();
        auto root = function("like", "abc%");
        root->_children[1] = constant("ignored%", true, wrap);
        ASSERT_TRUE(normalize(root).ok());
        EXPECT_TRUE(range().is_whole_value_range());
    }
    reset();
    auto dynamic = function("starts_with", "abc");
    std::static_pointer_cast<MockFnCall>(dynamic->children()[1])->_mock_is_constant = false;
    ASSERT_TRUE(normalize(dynamic).ok());
    EXPECT_TRUE(range().is_whole_value_range());
    auto* value_slot = _parent->_output_tuple_desc->slots()[2];
    ASSERT_TRUE(normalize(function("starts_with", "abc", value_slot)).ok());
    EXPECT_TRUE(std::get<ColumnValueRange<TYPE_VARCHAR>>(
                        _local->_slot_id_to_value_range.at(value_slot->id()))
                        .is_whole_value_range());
    auto reversed = function("starts_with", "abc");
    std::swap(reversed->_children[0], reversed->_children[1]);
    ASSERT_TRUE(normalize(reversed).ok());
    EXPECT_TRUE(range().is_whole_value_range());
    for (const auto& op : {"not", "or"}) {
        auto root = MockFnCall::create(op);
        root->_node_type = TExprNodeType::COMPOUND_PRED;
        root->add_child(function("like", "abc%"));
        if (std::string(op) == "or") {
            root->add_child(function("like", "abd%"));
        }
        ASSERT_TRUE(normalize(root).ok());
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
    EXPECT_TRUE(range().is_whole_value_range());
    auto virtual_expr = function("starts_with", "abc");
    _slot->virtual_column_expr = std::make_shared<TExpr>();
    ASSERT_TRUE(normalize(virtual_expr).ok());
    EXPECT_TRUE(range().is_whole_value_range());
    _slot->virtual_column_expr.reset();
    auto wrong_type = function("starts_with", "abc");
    wrong_type->children()[0]->_data_type = std::make_shared<DataTypeString>(32, TYPE_CHAR);
    ASSERT_TRUE(normalize(wrong_type).ok());
    EXPECT_TRUE(range().is_whole_value_range());
    auto impl = function("starts_with", "abc");
    auto wrapped = RuntimeFilterExpr::create_shared(impl->clone_texpr_node(), impl, 1.0, false, 1);
    ASSERT_TRUE(normalize(wrapped).ok());
    EXPECT_TRUE(range().is_whole_value_range());
    for (const auto& escape : {constant("ignored", true), constant(""), constant("xx"),
                               constant(std::string("\xff", 1))}) {
        auto root = function("like", "abc%tail");
        root->add_child(escape);
        ASSERT_TRUE(normalize(root).ok());
        EXPECT_TRUE(range().is_whole_value_range());
    }
    auto nul_escape = function("like", std::string("ab\0%c%", 6));
    nul_escape->add_child(constant(std::string("\0", 1)));
    ASSERT_TRUE(normalize(nul_escape).ok());
    EXPECT_TRUE(range().is_whole_value_range());
    auto dynamic_escape = function("like", "abc%tail");
    auto escape = constant("^");
    escape->_mock_is_constant = false;
    dynamic_escape->add_child(escape);
    ASSERT_TRUE(normalize(dynamic_escape).ok());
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
    EXPECT_TRUE(range().is_whole_value_range());
    _parent->_olap_scan_node.__set_keyType(TKeysType::DUP_KEYS);
    for (auto agg : {TPushAggOp::COUNT_ON_INDEX, TPushAggOp::MINMAX}) {
        _parent->_push_down_agg_type = agg;
        ASSERT_TRUE(normalize(function("starts_with", "abc")).ok());
        EXPECT_TRUE(range().is_whole_value_range());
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
        EXPECT_FALSE(keys[i]->end_include);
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
        expect_bounds("abc", "abd");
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
        EXPECT_FALSE(keys[i]->end_include);
    }
}

} // namespace doris
