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

#include "runtime/runtime_predicate.h"

#include <gtest/gtest.h>

#include <array>
#include <utility>

#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_number.h"
#include "core/field.h"
#include "core/value/timestamp_ns_value.h"
#include "exec/pipeline/thrift_builder.h"
#include "exprs/expr_zonemap_filter.h"
#include "exprs/vexpr_context.h"
#include "exprs/vtopn_pred.h"
#include "runtime/descriptors.h"
#include "runtime/query_context.h"
#include "storage/index/zone_map/zone_map_index.h"
#include "testutil/mock/mock_runtime_state.h"

namespace doris {
namespace {

constexpr TPlanNodeId SOURCE_NODE_ID = 10;
constexpr TPlanNodeId TARGET_NODE_ID = 20;
constexpr SlotId SLOT_ID = 0;

TTopnFilterDesc create_topn_filter_desc(PrimitiveType type = TYPE_INT, bool is_asc = true,
                                        bool nulls_first = false, bool strict = false) {
    auto target_expr = TRuntimeFilterDescBuilder::get_default_expr();
    target_expr.nodes[0].__set_type(create_type_desc(type));

    TTopnFilterDesc desc;
    desc.__set_source_node_id(SOURCE_NODE_ID);
    desc.__set_is_asc(is_asc);
    desc.__set_null_first(nulls_first);
    desc.__set_target_node_id_to_target_expr({{TARGET_NODE_ID, target_expr}});
    if (strict) {
        desc.__set_strict_target_node_ids({TARGET_NODE_ID});
    }
    return desc;
}

SlotDescriptor create_int_slot_descriptor() {
    SlotDescriptor slot_desc;
    slot_desc._id = SLOT_ID;
    slot_desc._col_name = "k1";
    slot_desc._type = DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_INT, false);
    return slot_desc;
}

VExprContextSPtr prepare_topn_target(MockRuntimeState* state, const DataTypePtr& data_type) {
    TExprNode node;
    node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
    node.__set_is_nullable(data_type->is_nullable());
    auto expr = VTopNPred::create_shared(node, SOURCE_NODE_ID, nullptr);
    expr->add_child(VSlotRef::create_shared(SLOT_ID, 0, -1, data_type, "topn_column"));
    auto context = VExprContext::create_shared(std::move(expr));
    DORIS_CHECK(context->prepare(state, RowDescriptor()).ok());
    DORIS_CHECK(context->open(state).ok());
    return context;
}

VExprContextSPtr create_prepared_topn_expr(MockRuntimeState* state, const DataTypePtr& data_type,
                                           const Field& top_value = Field(), bool is_asc = true,
                                           bool nulls_first = false, bool is_strict = false,
                                           bool init_source = true) {
    DORIS_CHECK(state != nullptr);
    DORIS_CHECK(data_type != nullptr);
    auto desc = create_topn_filter_desc(data_type->get_primitive_type(), is_asc, nulls_first);
    if (is_strict) {
        desc.__set_strict_target_node_ids({TARGET_NODE_ID});
    }
    state->get_query_ctx()->init_runtime_predicates({desc});
    auto& predicate = state->get_query_ctx()->get_runtime_predicate(SOURCE_NODE_ID);
    if (init_source) {
        predicate.set_detected_source();
    }
    DORIS_CHECK(predicate.init_target(TARGET_NODE_ID, nullptr, -1).ok());
    if (!top_value.is_null()) {
        DORIS_CHECK(predicate.update(top_value).ok());
    }

    return prepare_topn_target(state, data_type);
}

void check_topn_uuid_scanner_predicate(bool is_asc, bool nulls_first) {
    constexpr UUIDValueType boundary = static_cast<UUIDValueType>(1) << 127;
    const std::array<UUIDValueType, 5> values {0, boundary - 1, boundary, boundary + 1,
                                               static_cast<UUIDValueType>(-1)};
    const auto type = DataTypeFactory::instance().create_data_type(TYPE_UUID, true);
    auto column = type->create_column();
    for (const auto value : values) {
        column->insert(Field::create_field<TYPE_UUID>(value));
    }
    column->insert_default(); // NULL

    SCOPED_TRACE(is_asc);
    SCOPED_TRACE(nulls_first);
    RuntimePredicate predicate(create_topn_filter_desc(TYPE_UUID, is_asc, nulls_first));
    predicate.set_detected_source();
    SlotDescriptor slot_desc;
    slot_desc._id = SLOT_ID;
    slot_desc._col_name = "u";
    slot_desc._type = type;
    ASSERT_TRUE(predicate.init_target(TARGET_NODE_ID, &slot_desc, 0).ok());
    ASSERT_TRUE(predicate.enable());
    const auto scanner_predicate = predicate.get_predicate(TARGET_NODE_ID);
    ASSERT_NE(scanner_predicate, nullptr);

    // A scanner that runs before the sorter publishes its first bound must pass all
    // rows, including NULLs. It can legitimately report zero filtered rows.
    std::array<bool, 6> matches {};
    EXPECT_FALSE(predicate.has_value());
    scanner_predicate->evaluate_vec(*column, matches.size(), matches.data());
    EXPECT_EQ(matches, (std::array<bool, 6> {true, true, true, true, true, true}));

    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_UUID>(boundary)).ok());
    EXPECT_TRUE(predicate.has_value());
    scanner_predicate->evaluate_vec(*column, matches.size(), matches.data());
    EXPECT_EQ(matches,
              is_asc ? (std::array<bool, 6> {true, true, true, false, false, nulls_first})
                     : (std::array<bool, 6> {false, false, true, true, true, nulls_first}));

    const auto tighter_bound = is_asc ? boundary - 1 : boundary + 1;
    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_UUID>(tighter_bound)).ok());
    scanner_predicate->evaluate_vec(*column, matches.size(), matches.data());
    EXPECT_EQ(matches,
              is_asc ? (std::array<bool, 6> {true, true, false, false, false, nulls_first})
                     : (std::array<bool, 6> {false, false, false, true, true, nulls_first}));
}

void check_strict_scanner_predicate(bool ascending, bool nulls_first) {
    RuntimePredicate predicate(create_topn_filter_desc(TYPE_INT, ascending, nulls_first, true));
    predicate.set_detected_source();
    auto slot = create_int_slot_descriptor();
    ASSERT_TRUE(predicate.init_target(TARGET_NODE_ID, &slot, 0).ok());
    const auto scanner_predicate = predicate.get_predicate(TARGET_NODE_ID);
    auto column = ColumnInt32::create();
    for (int value : {2, 3, 4}) {
        column->insert_value(value);
    }
    std::array<bool, 3> matches {};
    scanner_predicate->evaluate_vec(*column, matches.size(), matches.data());
    EXPECT_EQ(matches, (std::array<bool, 3> {true, true, true}));
    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_INT>(3)).ok());
    scanner_predicate->evaluate_vec(*column, matches.size(), matches.data());
    EXPECT_EQ(matches, ascending ? (std::array<bool, 3> {true, false, false})
                                 : (std::array<bool, 3> {false, false, true}));
    segment_v2::ZoneMap zone_map;
    zone_map.has_not_null = true;
    zone_map.min_value = Field::create_field<TYPE_INT>(3);
    zone_map.max_value = Field::create_field<TYPE_INT>(3);
    EXPECT_EQ(scanner_predicate->evaluate_zonemap_filter(zone_map), ZoneMapFilterResult::kNoMatch);
    zone_map.has_null = true;
    EXPECT_EQ(scanner_predicate->evaluate_zonemap_filter(zone_map),
              nulls_first ? ZoneMapFilterResult::kMayMatch : ZoneMapFilterResult::kNoMatch);
}

void check_comparison_mode(bool ascending, bool strict, const char* expected_function,
                           TExprOpcode::type expected_opcode) {
    RuntimePredicate predicate(create_topn_filter_desc(TYPE_INT, ascending, false, strict));
    EXPECT_EQ(predicate.comparison_opcode(), expected_opcode);
    predicate.set_detected_source();
    EXPECT_EQ(predicate.comparison_opcode(), expected_opcode);
    EXPECT_STREQ(predicate.comparison_function(), expected_function);
    const auto bound = Field::create_field<TYPE_INT>(3);
    ASSERT_TRUE(predicate.update(bound).ok());
    predicate.set_detected_source();
    EXPECT_TRUE(predicate.has_value());
    EXPECT_EQ(predicate.get_value(), bound);
}

void check_scan_prepared_before_source(bool ascending) {
    MockRuntimeState state;
    const auto type = std::make_shared<DataTypeInt32>();
    auto context = create_prepared_topn_expr(&state, type, Field(), ascending, false, true, false);
    auto& predicate = state.get_query_ctx()->get_runtime_predicate(SOURCE_NODE_ID);
    auto slot = create_int_slot_descriptor();
    ASSERT_TRUE(predicate.init_target(TARGET_NODE_ID, &slot, 0).ok());
    const auto scanner_predicate = predicate.get_predicate(TARGET_NODE_ID);
    ASSERT_NE(scanner_predicate, nullptr);

    Block block;
    auto column = ColumnInt32::create();
    for (int value : {2, 3, 4}) {
        column->insert_value(value);
    }
    block.insert({std::move(column), type, "topn_column"});
    ColumnPtr result;
    ASSERT_TRUE(context->root()->execute_column(context.get(), &block, nullptr, 3, result).ok());
    for (size_t row = 0; row < 3; ++row) {
        EXPECT_TRUE(result->get_bool(row));
    }

    predicate.set_detected_source();
    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_INT>(3)).ok());
    ASSERT_TRUE(context->root()->execute_column(context.get(), &block, nullptr, 3, result).ok());
    const std::array<int32_t, 3> values {2, 3, 4};
    IColumn::Filter matches(3, 1);
    ASSERT_TRUE(context->root()
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), type, 0, matches.data())
                        .ok());
    const IColumn::Filter expected =
            ascending ? IColumn::Filter {1, 0, 0} : IColumn::Filter {0, 0, 1};
    std::array<bool, 3> scanner_matches {};
    scanner_predicate->evaluate_vec(*block.get_by_position(0).column, 3, scanner_matches.data());
    EXPECT_EQ(matches, expected);
    for (size_t row = 0; row < 3; ++row) {
        EXPECT_EQ(result->get_bool(row), expected[row]);
        EXPECT_EQ(scanner_matches[row], expected[row]);
    }
    context->close();
}

void check_bounds_reset(bool ascending, bool strict) {
    RuntimePredicate predicate(create_topn_filter_desc(TYPE_INT, ascending, false, strict));
    predicate.set_detected_source();
    auto slot = create_int_slot_descriptor();
    ASSERT_TRUE(predicate.init_target(TARGET_NODE_ID, &slot, 0).ok());
    const auto scanner_predicate = predicate.get_predicate(TARGET_NODE_ID);
    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_INT>(3)).ok());

    predicate.reset_bounds();
    EXPECT_FALSE(predicate.has_value());
    EXPECT_EQ(predicate.get_predicate(TARGET_NODE_ID), scanner_predicate);

    auto column = ColumnInt32::create();
    const int new_bound = ascending ? 5 : 1;
    for (int value : {new_bound - 1, new_bound, new_bound + 1}) {
        column->insert_value(value);
    }
    std::array<bool, 3> matches {};
    scanner_predicate->evaluate_vec(*column, 3, matches.data());
    EXPECT_EQ(matches, (std::array<bool, 3> {true, true, true}));

    // The new heap can have a worse frontier than the previous round's heap.
    predicate.set_detected_source();
    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_INT>(new_bound)).ok());
    EXPECT_EQ(predicate.get_value(), Field::create_field<TYPE_INT>(new_bound));
    scanner_predicate->evaluate_vec(*column, 3, matches.data());
    EXPECT_EQ(matches, ascending ? (std::array<bool, 3> {true, !strict, false})
                                 : (std::array<bool, 3> {false, !strict, true}));
}

void check_inclusive_bounds(bool ascending) {
    RuntimePredicate predicate(create_topn_filter_desc(TYPE_INT, ascending, false));
    predicate.set_detected_source();
    EXPECT_STREQ(predicate.comparison_function(), ascending ? "le" : "ge");
    EXPECT_EQ(predicate.comparison_opcode(), ascending ? TExprOpcode::LE : TExprOpcode::GE);

    auto slot = create_int_slot_descriptor();
    ASSERT_TRUE(predicate.init_target(TARGET_NODE_ID, &slot, 0).ok());
    ASSERT_TRUE(predicate.enable());
    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_INT>(3)).ok());
    const auto scanner_predicate = predicate.get_predicate(TARGET_NODE_ID);
    auto column = ColumnInt32::create();
    for (const int value : {2, 3, 4}) {
        column->insert_value(value);
    }
    std::array<bool, 3> matches {};
    scanner_predicate->evaluate_vec(*column, matches.size(), matches.data());
    EXPECT_EQ(matches, ascending ? (std::array<bool, 3> {true, true, false})
                                 : (std::array<bool, 3> {false, true, true}));
    segment_v2::ZoneMap zone_map;
    zone_map.has_not_null = true;
    zone_map.min_value = Field::create_field<TYPE_INT>(3);
    zone_map.max_value = Field::create_field<TYPE_INT>(3);
    EXPECT_EQ(scanner_predicate->evaluate_zonemap_filter(zone_map), ZoneMapFilterResult::kMayMatch);
}

void check_source_target_evaluation(RuntimePredicate& predicate, const VExprContextSPtr& context,
                                    int target, bool ascending, bool strict) {
    const auto type = std::make_shared<DataTypeInt32>();
    std::array<int32_t, 24> values {};
    auto column = ColumnInt32::create();
    for (size_t row = 0; row < values.size(); ++row) {
        values[row] = 2 + row % 3;
        column->insert_value(values[row]);
    }
    Block block;
    block.insert({std::move(column), type, "topn_column"});
    ColumnPtr result;
    ASSERT_TRUE(context->root()
                        ->execute_column(context.get(), &block, nullptr, values.size(), result)
                        .ok());
    IColumn::Filter matches(values.size(), 1);
    ASSERT_TRUE(context->root()
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), type, 0, matches.data())
                        .ok());
    std::array<bool, 24> storage_matches {};
    predicate.get_predicate(target)->evaluate_vec(*block.get_by_position(0).column, values.size(),
                                                  storage_matches.data());
    for (size_t row = 0; row < values.size(); ++row) {
        const bool expected =
                (values[row] == 3 && !strict) || (ascending ? values[row] < 3 : values[row] > 3);
        EXPECT_EQ(result->get_bool(row), expected);
        EXPECT_EQ(matches[row], expected);
        EXPECT_EQ(storage_matches[row], expected);
    }
    DictionaryEvalContext dictionary;
    dictionary.slots.emplace(
            0, DictionaryEvalContext::SlotDictionary {
                       .data_type = type, .values = {Field::create_field<TYPE_INT>(3)}});
    EXPECT_EQ(context->root()->evaluate_dictionary_filter(dictionary),
              strict ? ZoneMapFilterResult::kNoMatch : ZoneMapFilterResult::kMayMatch);
    VExprSPtr binary;
    ASSERT_TRUE(assert_cast<VTopNPred*>(context->root().get())->get_binary_expr(binary));
    EXPECT_EQ(binary->op(), predicate.comparison_opcode());
}

void check_source_targets_evaluation(
        RuntimePredicate& predicate,
        const std::vector<std::pair<int, VExprContextSPtr>>& expressions, bool ascending,
        bool strict) {
    for (const auto& [target, expression] : expressions) {
        ASSERT_NO_FATAL_FAILURE(
                check_source_target_evaluation(predicate, expression, target, ascending, strict));
    }
}

Status prepare_source_target_expressions(
        MockRuntimeState& state, std::vector<std::pair<int, VExprContextSPtr>>& expressions) {
    auto& predicate = state.get_query_ctx()->get_runtime_predicate(SOURCE_NODE_ID);
    const auto type = std::make_shared<DataTypeInt32>();
    auto slot = create_int_slot_descriptor();
    for (const auto target : {20, 30}) {
        RETURN_IF_ERROR(predicate.init_target(target, &slot, 0));
        auto expression = prepare_topn_target(&state, type);
        VExprContextSPtr clone;
        RETURN_IF_ERROR(expression->clone(&state, clone));
        expressions.emplace_back(target, expression);
        expressions.emplace_back(target, clone);
    }
    return Status::OK();
}

void check_source_target_lifecycle(bool ascending, bool strict) {
    MockRuntimeState state;
    auto desc = create_topn_filter_desc(TYPE_INT, ascending);
    desc.target_node_id_to_target_expr.emplace(30, desc.target_node_id_to_target_expr.at(20));
    if (strict) {
        desc.__set_strict_target_node_ids({20, 30});
    }
    state.get_query_ctx()->init_runtime_predicates({desc});
    auto& predicate = state.get_query_ctx()->get_runtime_predicate(SOURCE_NODE_ID);
    std::vector<std::pair<int, VExprContextSPtr>> expressions;
    ASSERT_TRUE(prepare_source_target_expressions(state, expressions).ok());
    // Prepare both targets (and clones) before detecting the source and publishing a bound.
    predicate.set_detected_source();
    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_INT>(3)).ok());
    ASSERT_NO_FATAL_FAILURE(
            check_source_targets_evaluation(predicate, expressions, ascending, strict));
    const auto opcode = predicate.comparison_opcode();
    predicate.reset_bounds();
    EXPECT_EQ(predicate.comparison_opcode(), opcode);
    EXPECT_FALSE(predicate.has_value());
    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_INT>(3)).ok());
    ASSERT_NO_FATAL_FAILURE(
            check_source_targets_evaluation(predicate, expressions, ascending, strict));
    for (auto& [target, expression] : expressions) {
        expression->close();
    }
}

} // namespace

TEST(RuntimePredicateTest, InclusiveBoundsRetainEqualRows) {
    for (const bool ascending : {false, true}) {
        ASSERT_NO_FATAL_FAILURE(check_inclusive_bounds(ascending));
    }
}

TEST(RuntimePredicateTest, SourcePreservesComparisonModeAndPublishedBounds) {
    ASSERT_NO_FATAL_FAILURE(check_comparison_mode(true, false, "le", TExprOpcode::LE));
    ASSERT_NO_FATAL_FAILURE(check_comparison_mode(true, true, "lt", TExprOpcode::LT));
    ASSERT_NO_FATAL_FAILURE(check_comparison_mode(false, false, "ge", TExprOpcode::GE));
    ASSERT_NO_FATAL_FAILURE(check_comparison_mode(false, true, "gt", TExprOpcode::GT));
}

TEST(RuntimePredicateTest, MissingOrEmptyFrontendModesKeepTies) {
    for (const bool ascending : {false, true}) {
        for (const bool explicit_empty : {false, true}) {
            MockRuntimeState state;
            auto desc = create_topn_filter_desc(TYPE_INT, ascending);
            if (explicit_empty) {
                desc.__set_strict_target_node_ids({});
            }
            state.get_query_ctx()->init_runtime_predicates({desc});
            EXPECT_EQ(state.get_query_ctx()
                              ->get_runtime_predicate(SOURCE_NODE_ID)
                              .comparison_opcode(),
                      ascending ? TExprOpcode::LE : TExprOpcode::GE);
        }
    }
}

TEST(RuntimePredicateDeathTest, RejectsInconsistentStrictTargets) {
    auto desc = create_topn_filter_desc();
    desc.target_node_id_to_target_expr.emplace(30, desc.target_node_id_to_target_expr.at(20));
    for (const auto& targets : {std::vector<int32_t> {20}, std::vector<int32_t> {20, 99},
                                std::vector<int32_t> {20, 20}}) {
        desc.__set_strict_target_node_ids(targets);
#ifdef NDEBUG
        EXPECT_THROW({ RuntimePredicate predicate(desc); }, Exception);
#else
        EXPECT_DEATH({ RuntimePredicate predicate(desc); }, "Check failed");
#endif
    }
}

TEST(RuntimePredicateTest, TargetsShareSourceModeAcrossEvaluationCloneAndReset) {
    for (const bool ascending : {false, true}) {
        for (const bool strict : {false, true}) {
            ASSERT_NO_FATAL_FAILURE(check_source_target_lifecycle(ascending, strict));
        }
    }
}

TEST(RuntimePredicateTest, ScanPreparedBeforeSourceUsesFrontendModeAcrossEvaluationPaths) {
    ASSERT_NO_FATAL_FAILURE(check_scan_prepared_before_source(true));
    ASSERT_NO_FATAL_FAILURE(check_scan_prepared_before_source(false));
}

TEST(RuntimePredicateTest, NewExecutionClearsBoundsAndAcceptsAWorseFrontier) {
    ASSERT_NO_FATAL_FAILURE(check_bounds_reset(true, false));
    ASSERT_NO_FATAL_FAILURE(check_bounds_reset(true, true));
    ASSERT_NO_FATAL_FAILURE(check_bounds_reset(false, false));
    ASSERT_NO_FATAL_FAILURE(check_bounds_reset(false, true));
}

TEST(RuntimePredicateTest, StrictBoundsRejectEqualRowsAndEqualZoneMaps) {
    for (const bool ascending : {false, true}) {
        for (const bool nulls_first : {false, true}) {
            ASSERT_NO_FATAL_FAILURE(check_strict_scanner_predicate(ascending, nulls_first));
        }
    }
}

TEST(RuntimePredicateTest, StrictBoundsAgreeAcrossColumnRawAndDictionaryEvaluation) {
    for (const bool ascending : {false, true}) {
        MockRuntimeState state;
        const auto type = std::make_shared<DataTypeInt32>();
        auto context = create_prepared_topn_expr(&state, type, Field::create_field<TYPE_INT>(3),
                                                 ascending, false, true);
        const std::array<int32_t, 3> values {2, 3, 4};
        IColumn::Filter matches(3, 1);
        ASSERT_TRUE(context->root()
                            ->execute_on_raw_fixed_values(
                                    reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                    sizeof(int32_t), type, 0, matches.data())
                            .ok());
        EXPECT_EQ(matches, ascending ? (IColumn::Filter {1, 0, 0}) : (IColumn::Filter {0, 0, 1}));
        Block block;
        auto column = ColumnInt32::create();
        for (const auto value : values) {
            column->insert_value(value);
        }
        block.insert({std::move(column), type, "topn_column"});
        ColumnPtr result;
        ASSERT_TRUE(
                context->root()->execute_column(context.get(), &block, nullptr, 3, result).ok());
        for (size_t row = 0; row < 3; ++row) {
            EXPECT_EQ(result->get_bool(row), matches[row]);
        }
        DictionaryEvalContext dictionary;
        dictionary.slots.emplace(
                0, DictionaryEvalContext::SlotDictionary {
                           .data_type = type, .values = {Field::create_field<TYPE_INT>(3)}});
        EXPECT_EQ(context->root()->evaluate_dictionary_filter(dictionary),
                  ZoneMapFilterResult::kNoMatch);
        context->close();
    }
}

TEST(RuntimePredicateTest, StrictBinaryBoundsRejectEquality) {
    for (const bool ascending : {false, true}) {
        MockRuntimeState state;
        const auto type = DataTypeFactory::instance().create_data_type(TYPE_STRING, false);
        auto context = create_prepared_topn_expr(
                &state, type, Field::create_field<TYPE_STRING>("middle"), ascending, false, true);
        const std::array<StringRef, 3> values {StringRef("alpha"), StringRef("middle"),
                                               StringRef("zulu")};
        IColumn::Filter matches(3, 1);
        ASSERT_TRUE(context->root()
                            ->execute_on_raw_binary_values(values.data(), values.size(), type, 0,
                                                           matches.data())
                            .ok());
        EXPECT_EQ(matches, ascending ? (IColumn::Filter {1, 0, 0}) : (IColumn::Filter {0, 0, 1}));
        context->close();
    }
}

TEST(RuntimePredicateTest, init_target_creates_column_predicate_for_valid_column_id) {
    RuntimePredicate predicate(create_topn_filter_desc());
    predicate.set_detected_source();

    auto slot_desc = create_int_slot_descriptor();

    ASSERT_TRUE(predicate.init_target(TARGET_NODE_ID, &slot_desc, 0).ok());

    EXPECT_TRUE(predicate.enable());
    EXPECT_EQ("k1", predicate.get_col_name(TARGET_NODE_ID));
    EXPECT_NE(nullptr, predicate.get_predicate(TARGET_NODE_ID));
}

TEST(RuntimePredicateTest, init_target_without_column_predicate_still_enables_runtime_filter) {
    RuntimePredicate predicate(create_topn_filter_desc());
    predicate.set_detected_source();

    ASSERT_TRUE(predicate.init_target(TARGET_NODE_ID, nullptr, -1).ok());

    EXPECT_TRUE(predicate.enable());
    EXPECT_EQ(nullptr, predicate.get_predicate(TARGET_NODE_ID));

    auto top_value = Field::create_field<TYPE_INT>(10);
    ASSERT_TRUE(predicate.update(top_value).ok());
    EXPECT_TRUE(predicate.has_value());
    EXPECT_EQ(top_value, predicate.get_value());
}

TEST(RuntimePredicateTest, TopNPredicateFiltersRawFixedValuesUsingCurrentBound) {
    MockRuntimeState state;
    const auto type = std::make_shared<DataTypeInt32>();
    auto context = create_prepared_topn_expr(&state, type, Field::create_field<TYPE_INT>(3));
    const std::array<int32_t, 4> values {1, 3, 4, 2};
    IColumn::Filter matches(values.size(), 1);

    ASSERT_TRUE(context->root()->can_execute_on_raw_fixed_values(type, 0));
    ASSERT_TRUE(context->root()
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (IColumn::Filter {1, 1, 0, 1}));
    context->close();
}

TEST(RuntimePredicateTest, TopNPredicateEvaluatesDictionaryValuesUsingCurrentBound) {
    MockRuntimeState state;
    const auto type = std::make_shared<DataTypeInt32>();
    auto context = create_prepared_topn_expr(&state, type, Field::create_field<TYPE_INT>(3));
    DictionaryEvalContext dictionary_ctx;
    dictionary_ctx.slots.emplace(0, DictionaryEvalContext::SlotDictionary {
                                            .data_type = type,
                                            .values = {Field::create_field<TYPE_INT>(4),
                                                       Field::create_field<TYPE_INT>(5)}});

    ASSERT_TRUE(context->root()->can_evaluate_dictionary_filter());
    EXPECT_EQ(context->root()->evaluate_dictionary_filter(dictionary_ctx),
              ZoneMapFilterResult::kNoMatch);
    dictionary_ctx.slots.at(0).values.push_back(Field::create_field<TYPE_INT>(2));
    EXPECT_EQ(context->root()->evaluate_dictionary_filter(dictionary_ctx),
              ZoneMapFilterResult::kMayMatch);
    context->close();
}

TEST(RuntimePredicateTest, TopNPredicateFiltersRawBinaryValuesUsingCurrentBound) {
    MockRuntimeState state;
    const auto type = DataTypeFactory::instance().create_data_type(TYPE_STRING, false);
    auto context =
            create_prepared_topn_expr(&state, type, Field::create_field<TYPE_STRING>("middle"));
    const std::array<StringRef, 3> values {StringRef("alpha"), StringRef("middle"),
                                           StringRef("zulu")};
    IColumn::Filter matches(values.size(), 1);

    ASSERT_TRUE(context->root()->can_execute_on_raw_binary_values(type, 0));
    ASSERT_TRUE(context->root()
                        ->execute_on_raw_binary_values(values.data(), values.size(), type, 0,
                                                       matches.data())
                        .ok());
    EXPECT_EQ(matches, (IColumn::Filter {1, 1, 0}));
    context->close();
}

TEST(RuntimePredicateTest, TopNPredicateFiltersRawVarbinaryAndDictionaryValues) {
    MockRuntimeState state;
    const auto type = DataTypeFactory::instance().create_data_type(TYPE_VARBINARY, false);
    auto context = create_prepared_topn_expr(
            &state, type, Field::create_field<TYPE_VARBINARY>(StringView("middle")));
    const std::array<StringRef, 3> values {StringRef("alpha"), StringRef("middle"),
                                           StringRef("zulu")};
    IColumn::Filter matches(values.size(), 1);

    ASSERT_TRUE(context->root()
                        ->execute_on_raw_binary_values(values.data(), values.size(), type, 0,
                                                       matches.data())
                        .ok());
    EXPECT_EQ(matches, (IColumn::Filter {1, 1, 0}));

    DictionaryEvalContext dictionary_ctx;
    dictionary_ctx.slots.emplace(
            0, DictionaryEvalContext::SlotDictionary {
                       .data_type = type,
                       .values = {Field::create_field<TYPE_VARBINARY>(StringView("zulu"))}});
    EXPECT_EQ(context->root()->evaluate_dictionary_filter(dictionary_ctx),
              ZoneMapFilterResult::kNoMatch);
    dictionary_ctx.slots.at(0).values.push_back(
            Field::create_field<TYPE_VARBINARY>(StringView("alpha")));
    EXPECT_EQ(context->root()->evaluate_dictionary_filter(dictionary_ctx),
              ZoneMapFilterResult::kMayMatch);
    context->close();
}

TEST(RuntimePredicateTest, TopNPredicateKeepsDirectCapabilityBeforeFirstBound) {
    MockRuntimeState state;
    const auto type = std::make_shared<DataTypeInt32>();
    auto context = create_prepared_topn_expr(&state, type);
    const std::array<int32_t, 2> values {1, 4};
    IColumn::Filter matches(values.size(), 1);

    ASSERT_TRUE(context->root()->can_execute_on_raw_fixed_values(type, 0));
    EXPECT_TRUE(context->root()->raw_predicate_result_for_null());
    ASSERT_TRUE(context->root()
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (IColumn::Filter {1, 1}));

    auto& predicate = state.get_query_ctx()->get_runtime_predicate(SOURCE_NODE_ID);
    ASSERT_TRUE(predicate.update(Field::create_field<TYPE_INT>(2)).ok());
    EXPECT_FALSE(context->root()->raw_predicate_result_for_null());
    ASSERT_TRUE(context->root()
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (IColumn::Filter {1, 0}));
    context->close();
}

TEST(RuntimePredicateTest, TopNPredicateFiltersTimestampNsRawValues) {
    MockRuntimeState state;
    const auto type = DataTypeFactory::instance().create_data_type(TYPE_TIMESTAMP_NS, false);
    auto context = create_prepared_topn_expr(
            &state, type, Field::create_field<TYPE_TIMESTAMP_NS>(TimeStampNsValue(0)));
    const std::array<TimeStampNsValue, 3> values {TimeStampNsValue(-1), TimeStampNsValue(0),
                                                  TimeStampNsValue(1)};
    IColumn::Filter matches(values.size(), 1);

    ASSERT_TRUE(context->root()->can_execute_on_raw_fixed_values(type, 0));
    ASSERT_TRUE(context->root()
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(TimeStampNsValue), type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (IColumn::Filter {1, 1, 0}));
    context->close();
}

TEST(RuntimePredicateTest, TopNPredicateAdvertisesDirectCapabilityForEverySupportedType) {
    struct TypeSpec {
        PrimitiveType type;
        int precision = 0;
        int scale = 0;
        bool binary = false;
    };
    const std::array<TypeSpec, 25> supported_types {{
            {TYPE_BOOLEAN},
            {TYPE_TINYINT},
            {TYPE_SMALLINT},
            {TYPE_INT},
            {TYPE_BIGINT},
            {TYPE_LARGEINT},
            {TYPE_DATE},
            {TYPE_DATETIME},
            {TYPE_DATEV2},
            {TYPE_DATETIMEV2},
            {TYPE_TIMESTAMP_NS},
            {TYPE_TIMESTAMPTZ},
            {TYPE_TIMEV2},
            {TYPE_DECIMAL32, 9, 2},
            {TYPE_DECIMAL64, 18, 2},
            {TYPE_DECIMALV2, 27, 9},
            {TYPE_DECIMAL128I, 38, 2},
            {TYPE_DECIMAL256, 76, 2},
            {TYPE_IPV4},
            {TYPE_IPV6},
            {TYPE_UUID},
            {TYPE_CHAR, 0, 0, true},
            {TYPE_STRING, 0, 0, true},
            {TYPE_VARCHAR, 0, 0, true},
            {TYPE_VARBINARY, 0, 0, true},
    }};

    for (const auto& spec : supported_types) {
        SCOPED_TRACE(type_to_string(spec.type));
        MockRuntimeState state;
        const auto data_type = DataTypeFactory::instance().create_data_type(
                spec.type, false, spec.precision, spec.scale);
        auto context = create_prepared_topn_expr(&state, data_type);
        if (spec.binary) {
            EXPECT_TRUE(context->root()->can_execute_on_raw_binary_values(data_type, 0));
        } else {
            EXPECT_TRUE(context->root()->can_execute_on_raw_fixed_values(data_type, 0));
        }
        EXPECT_TRUE(context->root()->can_evaluate_dictionary_filter());
        context->close();
    }
}

TEST(RuntimePredicateTest, TopNScannerPredicateFiltersUuidAfterBoundIsPublished) {
    for (const bool is_asc : {false, true}) {
        for (const bool nulls_first : {false, true}) {
            check_topn_uuid_scanner_predicate(is_asc, nulls_first);
        }
    }
}

TEST(RuntimePredicateTest, TopNPredicateFiltersUuidUnsignedBoundariesAndNulls) {
    constexpr UUIDValueType boundary = static_cast<UUIDValueType>(1) << 127;
    const std::array<UUIDValueType, 5> values {0, boundary - 1, boundary, boundary + 1,
                                               static_cast<UUIDValueType>(-1)};
    for (const bool is_asc : {false, true}) {
        for (const bool nulls_first : {false, true}) {
            SCOPED_TRACE(is_asc);
            SCOPED_TRACE(nulls_first);
            MockRuntimeState state;
            const auto type = DataTypeFactory::instance().create_data_type(TYPE_UUID, true);
            auto context = create_prepared_topn_expr(
                    &state, type, Field::create_field<TYPE_UUID>(boundary), is_asc, nulls_first);
            IColumn::Filter matches(values.size(), 1);
            ASSERT_TRUE(context->root()->can_execute_on_raw_fixed_values(type, 0));
            ASSERT_TRUE(context->root()
                                ->execute_on_raw_fixed_values(
                                        reinterpret_cast<const uint8_t*>(values.data()),
                                        values.size(), sizeof(UUIDValueType), type, 0,
                                        matches.data())
                                .ok());
            EXPECT_EQ(matches, is_asc ? (IColumn::Filter {1, 1, 1, 0, 0})
                                      : (IColumn::Filter {0, 0, 1, 1, 1}));
            EXPECT_EQ(context->root()->raw_predicate_result_for_null(), nulls_first);
            context->close();
        }
    }
}

TEST(RuntimePredicateTest, DescTopNPredicateFiltersRawValuesUsingCurrentBound) {
    MockRuntimeState state;
    const auto type = std::make_shared<DataTypeInt32>();
    auto context = create_prepared_topn_expr(&state, type, Field::create_field<TYPE_INT>(3), false);
    const std::array<int32_t, 3> values {1, 3, 4};
    IColumn::Filter matches(values.size(), 1);

    ASSERT_TRUE(context->root()
                        ->execute_on_raw_fixed_values(
                                reinterpret_cast<const uint8_t*>(values.data()), values.size(),
                                sizeof(int32_t), type, 0, matches.data())
                        .ok());
    EXPECT_EQ(matches, (IColumn::Filter {0, 1, 1}));
    context->close();
}

TEST(RuntimePredicateTest, NullableNullsFirstTopNSupportsRawNullSemantics) {
    MockRuntimeState state;
    const auto type = make_nullable(std::make_shared<DataTypeInt32>());
    auto context =
            create_prepared_topn_expr(&state, type, Field::create_field<TYPE_INT>(3), true, true);

    EXPECT_TRUE(context->root()->can_execute_on_raw_fixed_values(type, 0));
    EXPECT_TRUE(context->root()->raw_predicate_result_for_null());
    EXPECT_FALSE(context->root()->can_evaluate_dictionary_filter());
    context->close();
}

TEST(RuntimePredicateTest, TopNPredicateNormalizesConstNullableComparisonResult) {
    constexpr size_t rows = 3;
    const auto type = make_nullable(std::make_shared<DataTypeInt32>());

    for (const bool nulls_first : {false, true}) {
        SCOPED_TRACE(nulls_first ? "NULLS FIRST" : "NULLS LAST");
        MockRuntimeState state;
        auto context = create_prepared_topn_expr(&state, type, Field::create_field<TYPE_INT>(3),
                                                 true, nulls_first);

        Block block;
        block.insert(
                {ColumnNullable::create(ColumnInt32::create(rows, 0), ColumnUInt8::create(rows, 1)),
                 type, "topn_column"});

        ColumnPtr result_column;
        auto status = context->root()->execute_column(context.get(), &block, nullptr, block.rows(),
                                                      result_column);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(is_column_const(*result_column));
        EXPECT_FALSE(result_column->is_null_at(0));
        EXPECT_EQ(result_column->get_bool(0), nulls_first);

        int result_column_id = -1;
        status = context->execute(&block, &result_column_id);
        ASSERT_TRUE(status.ok()) << status;
        const auto& strict_result = block.get_by_position(result_column_id);
        ASSERT_TRUE(is_column_const(*strict_result.column));
        EXPECT_NE(nullptr, check_and_get_column_with_const<ColumnNullable>(*strict_result.column));
        EXPECT_FALSE(strict_result.column->is_null_at(0));
        EXPECT_EQ(strict_result.column->get_bool(0), nulls_first);

        IColumn::Filter filter(rows, 1);
        bool can_filter_all = false;
        status = context->execute_filter(&block, filter.data(), rows, false, &can_filter_all);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(filter, IColumn::Filter(rows, nulls_first));
        EXPECT_EQ(can_filter_all, !nulls_first);
        context->close();
    }
}

} // namespace doris
