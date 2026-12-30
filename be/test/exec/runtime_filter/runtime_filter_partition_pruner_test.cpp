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

#include "exec/runtime_filter/runtime_filter_partition_pruner.h"

#include <gtest/gtest.h>

#include <memory>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "core/data_type/data_type_factory.hpp"
#include "core/string_ref.h"
#include "core/types.h"
#include "exec/runtime_filter/runtime_filter_definitions.h"
#include "exec/runtime_filter/utils.h"
#include "exprs/create_predicate_function.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vbloom_predicate.h"
#include "exprs/vdirect_in_predicate.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "runtime/descriptors.h"

namespace doris {

class IdentityWrapperExpr final : public VExpr {
public:
    explicit IdentityWrapperExpr(DataTypePtr type)
            : VExpr(std::move(type), TExprNodeType::FUNCTION_CALL) {}

    const std::string& expr_name() const override { return _expr_name; }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        return get_child(0)->execute_column(context, block, selector, count, result_column);
    }

private:
    std::string _expr_name = "identity_wrapper";
};

class RuntimeFilterPartitionPrunerTest : public testing::Test {
protected:
    static constexpr SlotId SLOT_ID = 1;

    template <PrimitiveType PT>
    using CppType = typename PrimitiveTypeTraits<PT>::CppType;

    template <PrimitiveType PT>
    TExprNode literal_node(const CppType<PT>& value, int precision = 0, int scale = 0) {
        TExprNode node;
        EXPECT_TRUE(create_texpr_literal_node<PT>(&value, &node, precision, scale).ok());
        return node;
    }

    TExprNode null_node(PrimitiveType ptype, int precision = 0, int scale = 0) {
        TExprNode node;
        node.__set_node_type(TExprNodeType::NULL_LITERAL);
        node.__set_type(create_type_desc(ptype, precision, scale));
        return node;
    }

    template <PrimitiveType PT>
    TPartitionBoundary list_boundary(int64_t partition_id, const std::vector<TExprNode>& values) {
        TPartitionBoundary boundary;
        boundary.__set_partition_id(partition_id);
        boundary.__set_slot_id(SLOT_ID);
        boundary.__set_list_values(values);
        return boundary;
    }

    template <PrimitiveType PT>
    TPartitionBoundary range_boundary(int64_t partition_id, const CppType<PT>& start,
                                      const CppType<PT>& end, int precision = 0, int scale = 0) {
        TPartitionBoundary boundary;
        boundary.__set_partition_id(partition_id);
        boundary.__set_slot_id(SLOT_ID);
        boundary.__set_range_start(literal_node<PT>(start, precision, scale));
        boundary.__set_range_end(literal_node<PT>(end, precision, scale));
        return boundary;
    }

    template <PrimitiveType PT>
    TPartitionBoundary lower_unbounded_range_boundary(int64_t partition_id, const CppType<PT>& end,
                                                      int precision = 0, int scale = 0) {
        TPartitionBoundary boundary;
        boundary.__set_partition_id(partition_id);
        boundary.__set_slot_id(SLOT_ID);
        boundary.__set_range_end(literal_node<PT>(end, precision, scale));
        return boundary;
    }

    template <PrimitiveType PT>
    TPartitionBoundary upper_unbounded_range_boundary(int64_t partition_id,
                                                      const CppType<PT>& start, int precision = 0,
                                                      int scale = 0) {
        TPartitionBoundary boundary;
        boundary.__set_partition_id(partition_id);
        boundary.__set_slot_id(SLOT_ID);
        boundary.__set_range_start(literal_node<PT>(start, precision, scale));
        return boundary;
    }

    SlotDescriptor slot_desc(PrimitiveType ptype, bool nullable, int precision = 0, int scale = 0) {
        SlotDescriptor slot;
        slot._id = SLOT_ID;
        slot._type = DataTypeFactory::instance().create_data_type(
                create_type_desc(ptype, precision, scale), nullable);
        slot._col_name = "part_col";
        return slot;
    }

    std::unique_ptr<ParsedPartitionBoundaries> parse_boundaries(
            PrimitiveType ptype, const std::vector<TPartitionBoundary>& boundaries,
            bool nullable = false, int precision = 0, int scale = 0) {
        auto slot = slot_desc(ptype, nullable, precision, scale);
        phmap::flat_hash_map<int, SlotDescriptor*> slots;
        slots[SLOT_ID] = &slot;
        auto parsed = std::make_unique<ParsedPartitionBoundaries>();
        EXPECT_TRUE(parsed->parse(boundaries, slots).ok());
        return parsed;
    }

    template <PrimitiveType PT>
    std::shared_ptr<HybridSetBase> in_filter(const CppType<PT>& value, bool contain_null = false) {
        std::shared_ptr<HybridSetBase> set(create_set(PT, contain_null));
        if constexpr (std::is_same_v<CppType<PT>, String>) {
            StringRef ref(value.data(), value.size());
            set->insert(&ref);
        } else {
            set->insert(&value);
        }
        if (contain_null) {
            set->insert(static_cast<const void*>(nullptr));
        }
        return set;
    }

    template <PrimitiveType PT>
    VExprSPtr in_predicate(const CppType<PT>& value, bool contain_null = false) {
        TExprNode node;
        node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
        node.__set_node_type(contain_null ? TExprNodeType::NULL_AWARE_IN_PRED
                                          : TExprNodeType::IN_PRED);
        node.in_predicate.__set_is_not_in(false);
        node.__set_opcode(TExprOpcode::FILTER_IN);
        node.__set_is_nullable(false);
        return VDirectInPredicate::create_shared(node, in_filter<PT>(value, contain_null), true);
    }

    template <PrimitiveType PT>
    VExprSPtr bloom_predicate(const std::vector<CppType<PT>>& values, bool contain_null = false) {
        std::shared_ptr<BloomFilterFuncBase> filter(create_bloom_filter(PT, contain_null));
        RuntimeFilterParams params;
        params.filter_type = RuntimeFilterType::BLOOM_FILTER;
        params.column_return_type = PT;
        params.null_aware = contain_null;
        params.bloom_filter_size = 1024;
        filter->init_params(&params);
        EXPECT_TRUE(filter->init_with_fixed_length(1024).ok());

        using ColumnType = typename PrimitiveTypeTraits<PT>::ColumnType;
        MutableColumnPtr values_column = ColumnType::create();
        auto* typed_column = assert_cast<ColumnType*>(values_column.get());
        for (const auto& value : values) {
            typed_column->insert_value(value);
        }
        ColumnPtr values_column_ptr = std::move(values_column);
        filter->insert_fixed_len(values_column_ptr, 0);

        if (contain_null) {
            std::shared_ptr<HybridSetBase> null_set(create_set(PT, contain_null));
            null_set->insert(static_cast<const void*>(nullptr));
            filter->insert_set(null_set);
        }

        TExprNode node;
        node.__set_type(create_type_desc(PrimitiveType::TYPE_BOOLEAN));
        node.__set_node_type(TExprNodeType::BLOOM_PRED);
        node.__set_opcode(TExprOpcode::RT_FILTER);
        node.__set_is_nullable(false);
        auto bloom_pred = VBloomPredicate::create_shared(node);
        bloom_pred->set_filter(filter);
        return bloom_pred;
    }

    template <PrimitiveType PT>
    VExprSPtr minmax_predicate(const CppType<PT>& value, const DataTypePtr& type,
                               TExprOpcode::type op) {
        VExprSPtr pred;
        TExprNode node;
        EXPECT_TRUE(create_vbin_predicate(type, op, pred, &node, false).ok());
        VExprSPtr rhs;
        EXPECT_TRUE(create_literal(type, &value, rhs).ok());
        pred->add_child(slot_ref_expr(type));
        pred->add_child(rhs);
        return pred;
    }

    VExprSPtr slot_ref_expr(const DataTypePtr& type) {
        TSlotRef slot_ref_thrift;
        slot_ref_thrift.__set_slot_id(SLOT_ID);
        slot_ref_thrift.__set_tuple_id(0);
        TExprNode node;
        node.__set_type(create_type_desc(type->get_primitive_type(), type->get_precision(),
                                         type->get_scale()));
        node.__set_node_type(TExprNodeType::SLOT_REF);
        node.__set_num_children(0);
        node.__set_slot_ref(slot_ref_thrift);
        auto slot_ref = VSlotRef::create_shared(node);
        slot_ref->set_slot_id(SLOT_ID);
        slot_ref->set_column_id(0);
        return slot_ref;
    }

    VExprSPtr identity_wrapper_expr(const DataTypePtr& type) {
        auto expr = std::make_shared<IdentityWrapperExpr>(type);
        expr->add_child(slot_ref_expr(type));
        return expr;
    }

    VExprContextSPtr rf_conjunct(int filter_id, const VExprSPtr& impl) {
        auto wrapper = RuntimeFilterExpr::create_shared(impl->clone_texpr_node(), impl, 0, false,
                                                        filter_id);
        return std::make_shared<VExprContext>(wrapper);
    }

    TRuntimeFilterDesc rf_desc_with_monotonicity(int filter_id, int scan_node_id,
                                                 const std::vector<int64_t>& partition_ids) {
        TRuntimeFilterDesc desc;
        desc.__set_filter_id(filter_id);
        std::vector<TPartitionTargetExprMonotonicity> entries;
        entries.reserve(partition_ids.size());
        for (int64_t partition_id : partition_ids) {
            TPartitionTargetExprMonotonicity entry;
            entry.__set_partition_id(partition_id);
            entry.__set_monotonicity(TTargetExprMonotonicity::MONOTONIC_INCREASING);
            entries.emplace_back(std::move(entry));
        }
        desc.__set_planId_to_partition_target_monotonicity({{scan_node_id, std::move(entries)}});
        return desc;
    }

    template <PrimitiveType PT>
    void assert_parse_and_prune_type(const CppType<PT>& keep_value, const CppType<PT>& prune_value,
                                     int precision = 0, int scale = 0) {
        auto boundaries = std::vector<TPartitionBoundary> {
                list_boundary<PT>(1, {literal_node<PT>(keep_value, precision, scale)}),
                list_boundary<PT>(2, {literal_node<PT>(prune_value, precision, scale)})};
        auto parsed = parse_boundaries(PT, boundaries, false, precision, scale);
        ASSERT_FALSE(parsed->empty());
        ASSERT_EQ(parsed->total_partitions(), 2);
        const auto& parsed_boundaries = parsed->slot_to_boundaries().at(SLOT_ID);
        EXPECT_TRUE(parsed_boundaries[0].is_list_boundary);

        RuntimeFilterPartitionPruner in_pruner;
        phmap::flat_hash_set<int64_t> in_pruned;
        in_pruner._try_prune_by_single_rf(parsed_boundaries, in_predicate<PT>(keep_value),
                                          in_pruned);
        EXPECT_FALSE(in_pruned.contains(1));
        EXPECT_TRUE(in_pruned.contains(2));

        auto slot = slot_desc(PT, false, precision, scale);
        RuntimeFilterPartitionPruner minmax_pruner;
        phmap::flat_hash_set<int64_t> minmax_pruned;
        minmax_pruner._try_prune_by_single_rf(
                parsed_boundaries, minmax_predicate<PT>(keep_value, slot.type(), TExprOpcode::LE),
                minmax_pruned);
        EXPECT_FALSE(minmax_pruned.contains(1));
        EXPECT_TRUE(minmax_pruned.contains(2));

        auto range_boundaries = std::vector<TPartitionBoundary> {
                range_boundary<PT>(3, keep_value, prune_value, precision, scale)};
        auto parsed_range = parse_boundaries(PT, range_boundaries, false, precision, scale);
        EXPECT_FALSE(parsed_range->empty());
        EXPECT_EQ(parsed_range->total_partitions(), 1);
        EXPECT_FALSE(parsed_range->slot_to_boundaries().at(SLOT_ID)[0].is_list_boundary);
    }

    DateV2Value<DateV2ValueType> date_v2(uint16_t year, uint8_t month, uint8_t day) {
        DateV2Value<DateV2ValueType> value;
        value.unchecked_set_time(year, month, day, 0, 0, 0, 0);
        return value;
    }

    DateV2Value<DateTimeV2ValueType> datetime_v2(uint16_t year, uint8_t month, uint8_t day) {
        DateV2Value<DateTimeV2ValueType> value;
        value.unchecked_set_time(year, month, day, 12, 0, 0, 123000);
        return value;
    }

    TimestampTzValue timestamptz(uint16_t year, uint8_t month, uint8_t day) {
        auto local_dt = datetime_v2(year, month, day);
        TimestampTzValue value;
        EXPECT_TRUE(value.from_datetime(local_dt, cctz::utc_time_zone(), 6, 6));
        return value;
    }
};

TEST_F(RuntimeFilterPartitionPrunerTest, ProjectedBoundariesPreserveOpenRangeBounds) {
    int32_t range_start = 10;
    int32_t range_end = 20;
    std::vector<TPartitionBoundary> boundaries {
            lower_unbounded_range_boundary<TYPE_INT>(1, range_start),
            upper_unbounded_range_boundary<TYPE_INT>(2, range_start),
            range_boundary<TYPE_INT>(3, range_start, range_end)};
    auto parsed = parse_boundaries(TYPE_INT, boundaries);
    auto slot = slot_desc(TYPE_INT, false);
    auto target_expr = identity_wrapper_expr(slot.type());
    VExprContext ctx(target_expr);

    std::unordered_map<int64_t, TTargetExprMonotonicity::type> increasing_directions {
            {1, TTargetExprMonotonicity::MONOTONIC_INCREASING},
            {2, TTargetExprMonotonicity::MONOTONIC_INCREASING},
            {3, TTargetExprMonotonicity::MONOTONIC_INCREASING}};
    std::shared_ptr<const std::vector<ParsedBoundary>> increasing;
    ASSERT_TRUE(parsed->get_or_compute_projected_boundaries(
                              /*filter_id=*/101, target_expr, SLOT_ID, /*leaf_column_id=*/0,
                              increasing_directions, &ctx, &increasing)
                        .ok());
    ASSERT_EQ(increasing->size(), 3);
    const auto& inc_lower_unbounded =
            std::get<ColumnValueRange<TYPE_INT>>(increasing->at(0).boundary_cvr);
    EXPECT_TRUE(inc_lower_unbounded.is_low_value_minimum());
    EXPECT_FALSE(inc_lower_unbounded.is_high_value_maximum());
    EXPECT_EQ(inc_lower_unbounded.get_range_max_value(), range_start);
    const auto& inc_upper_unbounded =
            std::get<ColumnValueRange<TYPE_INT>>(increasing->at(1).boundary_cvr);
    EXPECT_FALSE(inc_upper_unbounded.is_low_value_minimum());
    EXPECT_EQ(inc_upper_unbounded.get_range_min_value(), range_start);
    EXPECT_TRUE(inc_upper_unbounded.is_high_value_maximum());

    std::unordered_map<int64_t, TTargetExprMonotonicity::type> decreasing_directions {
            {1, TTargetExprMonotonicity::MONOTONIC_DECREASING},
            {2, TTargetExprMonotonicity::MONOTONIC_DECREASING},
            {3, TTargetExprMonotonicity::MONOTONIC_DECREASING}};
    std::shared_ptr<const std::vector<ParsedBoundary>> decreasing;
    ASSERT_TRUE(parsed->get_or_compute_projected_boundaries(
                              /*filter_id=*/102, target_expr, SLOT_ID, /*leaf_column_id=*/0,
                              decreasing_directions, &ctx, &decreasing)
                        .ok());
    ASSERT_EQ(decreasing->size(), 3);
    const auto& dec_lower_unbounded =
            std::get<ColumnValueRange<TYPE_INT>>(decreasing->at(0).boundary_cvr);
    EXPECT_FALSE(dec_lower_unbounded.is_low_value_minimum());
    EXPECT_EQ(dec_lower_unbounded.get_range_min_value(), range_start);
    EXPECT_TRUE(dec_lower_unbounded.is_high_value_maximum());
    const auto& dec_upper_unbounded =
            std::get<ColumnValueRange<TYPE_INT>>(decreasing->at(1).boundary_cvr);
    EXPECT_TRUE(dec_upper_unbounded.is_low_value_minimum());
    EXPECT_FALSE(dec_upper_unbounded.is_high_value_maximum());
    EXPECT_EQ(dec_upper_unbounded.get_range_max_value(), range_start);
}

TEST_F(RuntimeFilterPartitionPrunerTest, ProjectedBoundariesSupportListValues) {
    int32_t one = 1;
    int32_t two = 2;
    int32_t three = 3;
    std::vector<TPartitionBoundary> boundaries {
            list_boundary<TYPE_INT>(1, {literal_node<TYPE_INT>(one), literal_node<TYPE_INT>(two)}),
            list_boundary<TYPE_INT>(2, {literal_node<TYPE_INT>(three)})};
    auto parsed = parse_boundaries(TYPE_INT, boundaries);
    auto slot = slot_desc(TYPE_INT, false);
    auto target_expr = identity_wrapper_expr(slot.type());
    VExprContext ctx(target_expr);

    std::unordered_map<int64_t, TTargetExprMonotonicity::type> increasing_directions {
            {1, TTargetExprMonotonicity::MONOTONIC_INCREASING},
            {2, TTargetExprMonotonicity::MONOTONIC_INCREASING}};
    std::shared_ptr<const std::vector<ParsedBoundary>> projected;
    ASSERT_TRUE(parsed->get_or_compute_projected_boundaries(
                              /*filter_id=*/201, target_expr, SLOT_ID, /*leaf_column_id=*/0,
                              increasing_directions, &ctx, &projected)
                        .ok());
    ASSERT_EQ(projected->size(), 2);

    EXPECT_TRUE(projected->at(0).is_list_boundary);
    EXPECT_TRUE(projected->at(1).is_list_boundary);
    const auto& first = std::get<ColumnValueRange<TYPE_INT>>(projected->at(0).boundary_cvr);
    EXPECT_TRUE(first.is_fixed_value_range());
    EXPECT_TRUE(first.get_fixed_value_set().contains(one));
    EXPECT_TRUE(first.get_fixed_value_set().contains(two));
    const auto& second = std::get<ColumnValueRange<TYPE_INT>>(projected->at(1).boundary_cvr);
    EXPECT_TRUE(second.is_fixed_value_range());
    EXPECT_TRUE(second.get_fixed_value_set().contains(three));

    RuntimeFilterPartitionPruner pruner;
    phmap::flat_hash_set<int64_t> pruned;
    pruner._try_prune_by_single_rf(*projected, in_predicate<TYPE_INT>(two), pruned);
    EXPECT_FALSE(pruned.contains(1));
    EXPECT_TRUE(pruned.contains(2));
}

TEST_F(RuntimeFilterPartitionPrunerTest, ProjectedBoundariesSupportTimestampNs) {
    const TimeStampNsValue lower(-1);
    const TimeStampNsValue upper(1);
    auto range_parsed =
            parse_boundaries(TYPE_TIMESTAMP_NS,
                             {range_boundary<TYPE_TIMESTAMP_NS>(
                                     1, lower, upper, 0, TimeStampNsValue::FRACTIONAL_DIGITS)},
                             false, 0, TimeStampNsValue::FRACTIONAL_DIGITS);
    auto slot = slot_desc(TYPE_TIMESTAMP_NS, false, 0, TimeStampNsValue::FRACTIONAL_DIGITS);
    auto target_expr = identity_wrapper_expr(slot.type());
    VExprContext ctx(target_expr);
    std::unordered_map<int64_t, TTargetExprMonotonicity::type> directions {
            {1, TTargetExprMonotonicity::MONOTONIC_INCREASING}};

    std::shared_ptr<const std::vector<ParsedBoundary>> projected_range;
    ASSERT_TRUE(range_parsed
                        ->get_or_compute_projected_boundaries(
                                /*filter_id=*/301, target_expr, SLOT_ID,
                                /*leaf_column_id=*/0, directions, &ctx, &projected_range)
                        .ok());
    ASSERT_EQ(projected_range->size(), 1);
    const auto& range =
            std::get<ColumnValueRange<TYPE_TIMESTAMP_NS>>(projected_range->at(0).boundary_cvr);
    EXPECT_EQ(range.get_range_min_value(), lower);
    EXPECT_EQ(range.get_range_max_value(), upper);

    auto list_parsed = parse_boundaries(
            TYPE_TIMESTAMP_NS,
            {list_boundary<TYPE_TIMESTAMP_NS>(
                    1,
                    {literal_node<TYPE_TIMESTAMP_NS>(lower, 0, TimeStampNsValue::FRACTIONAL_DIGITS),
                     literal_node<TYPE_TIMESTAMP_NS>(upper, 0,
                                                     TimeStampNsValue::FRACTIONAL_DIGITS)})},
            false, 0, TimeStampNsValue::FRACTIONAL_DIGITS);
    std::shared_ptr<const std::vector<ParsedBoundary>> projected_list;
    ASSERT_TRUE(list_parsed
                        ->get_or_compute_projected_boundaries(
                                /*filter_id=*/302, target_expr, SLOT_ID,
                                /*leaf_column_id=*/0, directions, &ctx, &projected_list)
                        .ok());
    ASSERT_EQ(projected_list->size(), 1);
    const auto& list =
            std::get<ColumnValueRange<TYPE_TIMESTAMP_NS>>(projected_list->at(0).boundary_cvr);
    EXPECT_TRUE(list.is_fixed_value_range());
    EXPECT_TRUE(list.get_fixed_value_set().contains(lower));
    EXPECT_TRUE(list.get_fixed_value_set().contains(upper));
}

TEST_F(RuntimeFilterPartitionPrunerTest, BloomPrunesListPartitionFixedValues) {
    int32_t one = 1;
    int32_t two = 2;
    int32_t three = 3;
    int32_t four = 4;
    int32_t five = 5;
    std::vector<TPartitionBoundary> boundaries {
            list_boundary<TYPE_INT>(1, {literal_node<TYPE_INT>(one)}),
            list_boundary<TYPE_INT>(2,
                                    {literal_node<TYPE_INT>(two), literal_node<TYPE_INT>(three)}),
            list_boundary<TYPE_INT>(3,
                                    {literal_node<TYPE_INT>(four), literal_node<TYPE_INT>(five)})};
    auto parsed = parse_boundaries(TYPE_INT, boundaries);
    const auto& parsed_boundaries = parsed->slot_to_boundaries().at(SLOT_ID);

    RuntimeFilterPartitionPruner pruner;
    phmap::flat_hash_set<int64_t> pruned;
    pruner._try_prune_by_single_rf(parsed_boundaries, bloom_predicate<TYPE_INT>({two}), pruned);
    EXPECT_TRUE(pruned.contains(1));
    EXPECT_FALSE(pruned.contains(2));
    EXPECT_TRUE(pruned.contains(3));
}

TEST_F(RuntimeFilterPartitionPrunerTest, BloomPreservesListNullSemantics) {
    int32_t one = 1;
    int32_t two = 2;
    std::vector<TPartitionBoundary> boundaries {
            list_boundary<TYPE_INT>(1, {null_node(TYPE_INT)}),
            list_boundary<TYPE_INT>(2, {null_node(TYPE_INT), literal_node<TYPE_INT>(one)}),
            list_boundary<TYPE_INT>(3, {literal_node<TYPE_INT>(two)})};
    auto parsed = parse_boundaries(TYPE_INT, boundaries, true);
    const auto& parsed_boundaries = parsed->slot_to_boundaries().at(SLOT_ID);

    RuntimeFilterPartitionPruner non_null_pruner;
    phmap::flat_hash_set<int64_t> non_null_pruned;
    non_null_pruner._try_prune_by_single_rf(parsed_boundaries, bloom_predicate<TYPE_INT>({one}),
                                            non_null_pruned);
    EXPECT_TRUE(non_null_pruned.contains(1));
    EXPECT_FALSE(non_null_pruned.contains(2));
    EXPECT_TRUE(non_null_pruned.contains(3));

    RuntimeFilterPartitionPruner null_aware_pruner;
    phmap::flat_hash_set<int64_t> null_aware_pruned;
    null_aware_pruner._try_prune_by_single_rf(
            parsed_boundaries, bloom_predicate<TYPE_INT>({one}, true), null_aware_pruned);
    EXPECT_FALSE(null_aware_pruned.contains(1));
    EXPECT_FALSE(null_aware_pruned.contains(2));
    EXPECT_TRUE(null_aware_pruned.contains(3));
}

TEST_F(RuntimeFilterPartitionPrunerTest, BloomDoesNotPruneRangePartition) {
    int32_t one = 1;
    int32_t two = 2;
    int32_t miss = 100;
    std::vector<TPartitionBoundary> boundaries {range_boundary<TYPE_INT>(1, one, two)};
    auto parsed = parse_boundaries(TYPE_INT, boundaries);
    const auto& parsed_boundaries = parsed->slot_to_boundaries().at(SLOT_ID);
    ASSERT_FALSE(parsed_boundaries[0].is_list_boundary);

    RuntimeFilterPartitionPruner pruner;
    phmap::flat_hash_set<int64_t> pruned;
    pruner._try_prune_by_single_rf(parsed_boundaries, bloom_predicate<TYPE_INT>({miss}), pruned);
    EXPECT_TRUE(pruned.empty());
}

TEST_F(RuntimeFilterPartitionPrunerTest, InvalidPartitionBoundaryRejected) {
    TPartitionBoundary boundary;
    boundary.__set_partition_id(1);
    boundary.__set_slot_id(SLOT_ID);
    auto slot = slot_desc(TYPE_INT, false);
    phmap::flat_hash_map<int, SlotDescriptor*> slots;
    slots[SLOT_ID] = &slot;
    ParsedPartitionBoundaries parsed;
    EXPECT_DEATH({ static_cast<void>(parsed.parse({boundary}, slots)); }, "Check failed");
}

TEST_F(RuntimeFilterPartitionPrunerTest, NullBoundaryOnNonNullableSlotRejected) {
    int32_t one = 1;
    EXPECT_DEATH(
            {
                static_cast<void>(parse_boundaries(
                        TYPE_INT, {list_boundary<TYPE_INT>(1, {null_node(TYPE_INT)})}, false));
            },
            "Check failed");

    TPartitionBoundary null_start;
    null_start.__set_partition_id(2);
    null_start.__set_slot_id(SLOT_ID);
    null_start.__set_range_start(null_node(TYPE_INT));
    null_start.__set_range_end(literal_node<TYPE_INT>(one));
    EXPECT_DEATH({ static_cast<void>(parse_boundaries(TYPE_INT, {null_start}, false)); },
                 "Check failed");

    TPartitionBoundary null_end;
    null_end.__set_partition_id(3);
    null_end.__set_slot_id(SLOT_ID);
    null_end.__set_range_start(literal_node<TYPE_INT>(one));
    null_end.__set_range_end(null_node(TYPE_INT));
    EXPECT_DEATH({ static_cast<void>(parse_boundaries(TYPE_INT, {null_end}, false)); },
                 "Check failed");
}

TEST_F(RuntimeFilterPartitionPrunerTest, InvalidPartitionMonotonicityRejected) {
    int32_t one = 1;
    std::vector<TPartitionBoundary> boundaries {
            list_boundary<TYPE_INT>(1, {literal_node<TYPE_INT>(one)})};
    auto parsed = parse_boundaries(TYPE_INT, boundaries);

    TPartitionTargetExprMonotonicity entry;
    entry.__set_partition_id(1);
    entry.__set_monotonicity(TTargetExprMonotonicity::NON_MONOTONIC);
    TRuntimeFilterDesc desc;
    desc.__set_filter_id(7);
    desc.__set_planId_to_partition_target_monotonicity({{/*scan_node_id=*/0, {entry}}});

    RuntimeFilterPartitionPruner pruner;
    int64_t newly_pruned = 0;
    EXPECT_DEATH(
            {
                static_cast<void>(pruner.prune_by_runtime_filters(
                        *parsed, {}, {desc}, /*scan_node_id=*/0, &newly_pruned));
            },
            "Check failed");
}

TEST_F(RuntimeFilterPartitionPrunerTest, ParseAndPrunePrimitiveTypeMatrix) {
    assert_parse_and_prune_type<TYPE_BOOLEAN>(false, true);
    assert_parse_and_prune_type<TYPE_TINYINT>(int8_t {1}, int8_t {2});
    assert_parse_and_prune_type<TYPE_SMALLINT>(int16_t {10}, int16_t {20});
    assert_parse_and_prune_type<TYPE_INT>(int32_t {100}, int32_t {200});
    assert_parse_and_prune_type<TYPE_BIGINT>(int64_t {1000}, int64_t {2000});
    assert_parse_and_prune_type<TYPE_LARGEINT>(int128_t {10000}, int128_t {20000});
    assert_parse_and_prune_type<TYPE_FLOAT>(1.5F, 2.5F);
    assert_parse_and_prune_type<TYPE_DOUBLE>(1.5, 2.5);
    assert_parse_and_prune_type<TYPE_CHAR>(String("aa"), String("bb"));
    assert_parse_and_prune_type<TYPE_VARCHAR>(String("alpha"), String("bravo"));
    assert_parse_and_prune_type<TYPE_STRING>(String("left"), String("right"));
    assert_parse_and_prune_type<TYPE_DATE>(VecDateTimeValue(0, TIME_DATE, 0, 0, 0, 2024, 1, 1),
                                           VecDateTimeValue(0, TIME_DATE, 0, 0, 0, 2024, 2, 1));
    assert_parse_and_prune_type<TYPE_DATETIME>(
            VecDateTimeValue(0, TIME_DATETIME, 0, 0, 0, 2024, 1, 1),
            VecDateTimeValue(0, TIME_DATETIME, 0, 0, 0, 2024, 2, 1));
    assert_parse_and_prune_type<TYPE_DATEV2>(date_v2(2024, 1, 1), date_v2(2024, 2, 1));
    assert_parse_and_prune_type<TYPE_DATETIMEV2>(datetime_v2(2024, 1, 1), datetime_v2(2024, 2, 1),
                                                 0, 6);
    assert_parse_and_prune_type<TYPE_TIMESTAMP_NS>(TimeStampNsValue(-1), TimeStampNsValue(1), 0,
                                                   TimeStampNsValue::FRACTIONAL_DIGITS);
    assert_parse_and_prune_type<TYPE_TIMESTAMPTZ>(timestamptz(2024, 1, 1), timestamptz(2024, 2, 1),
                                                  0, 6);
    assert_parse_and_prune_type<TYPE_DECIMAL32>(Decimal32(100), Decimal32(200), 9, 2);
    assert_parse_and_prune_type<TYPE_DECIMAL64>(Decimal64(100), Decimal64(200), 18, 2);
    assert_parse_and_prune_type<TYPE_DECIMAL128I>(Decimal128V3(100), Decimal128V3(200), 38, 2);
    assert_parse_and_prune_type<TYPE_DECIMAL256>(Decimal256(100), Decimal256(200), 76, 2);
    assert_parse_and_prune_type<TYPE_DECIMALV2>(DecimalV2Value(1, 0), DecimalV2Value(2, 0), 27, 9);
    assert_parse_and_prune_type<TYPE_IPV4>(IPv4(1), IPv4(2));
    assert_parse_and_prune_type<TYPE_IPV6>(IPv6(1), IPv6(2));
}

TEST_F(RuntimeFilterPartitionPrunerTest, NullPartitionSemantics) {
    int32_t one = 1;
    int32_t two = 2;
    std::vector<TPartitionBoundary> boundaries {
            list_boundary<TYPE_INT>(1, {null_node(TYPE_INT)}),
            list_boundary<TYPE_INT>(2, {null_node(TYPE_INT), literal_node<TYPE_INT>(one)}),
            list_boundary<TYPE_INT>(3, {literal_node<TYPE_INT>(two)})};
    auto parsed = parse_boundaries(TYPE_INT, boundaries, true);
    const auto& parsed_boundaries = parsed->slot_to_boundaries().at(SLOT_ID);
    ASSERT_EQ(parsed_boundaries.size(), 3);
    EXPECT_TRUE(parsed_boundaries[0].only_null);
    EXPECT_TRUE(parsed_boundaries[0].contains_null);
    EXPECT_FALSE(parsed_boundaries[1].only_null);
    EXPECT_TRUE(parsed_boundaries[1].contains_null);
    EXPECT_FALSE(parsed_boundaries[2].only_null);
    EXPECT_FALSE(parsed_boundaries[2].contains_null);

    RuntimeFilterPartitionPruner non_null_pruner;
    phmap::flat_hash_set<int64_t> non_null_pruned;
    non_null_pruner._try_prune_by_single_rf(parsed_boundaries, in_predicate<TYPE_INT>(one),
                                            non_null_pruned);
    EXPECT_TRUE(non_null_pruned.contains(1));
    EXPECT_FALSE(non_null_pruned.contains(2));
    EXPECT_TRUE(non_null_pruned.contains(3));

    RuntimeFilterPartitionPruner null_aware_pruner;
    phmap::flat_hash_set<int64_t> null_aware_pruned;
    null_aware_pruner._try_prune_by_single_rf(parsed_boundaries, in_predicate<TYPE_INT>(one, true),
                                              null_aware_pruned);
    EXPECT_FALSE(null_aware_pruned.contains(1));
    EXPECT_FALSE(null_aware_pruned.contains(2));
    EXPECT_TRUE(null_aware_pruned.contains(3));
}

TEST_F(RuntimeFilterPartitionPrunerTest, PublicPruneByRuntimeFiltersIdentitySlot) {
    int32_t keep = 10;
    int32_t prune = 20;
    std::vector<TPartitionBoundary> boundaries {
            list_boundary<TYPE_INT>(1, {literal_node<TYPE_INT>(keep)}),
            list_boundary<TYPE_INT>(2, {literal_node<TYPE_INT>(prune)})};
    auto parsed = parse_boundaries(TYPE_INT, boundaries);
    auto slot = slot_desc(TYPE_INT, false);

    auto impl = in_predicate<TYPE_INT>(keep);
    impl->add_child(slot_ref_expr(slot.type()));
    VExprContextSPtrs conjuncts {rf_conjunct(7, impl)};

    RuntimeFilterPartitionPruner pruner;
    std::vector<TRuntimeFilterDesc> rf_descs {rf_desc_with_monotonicity(/*filter_id=*/7,
                                                                        /*scan_node_id=*/0,
                                                                        {1, 2})};
    int64_t newly_pruned = 0;
    EXPECT_TRUE(pruner.prune_by_runtime_filters(*parsed, conjuncts, rf_descs, /*scan_node_id=*/0,
                                                &newly_pruned)
                        .ok());
    EXPECT_EQ(newly_pruned, 1);
    EXPECT_FALSE(pruner.is_partition_pruned(1));
    EXPECT_TRUE(pruner.is_partition_pruned(2));
    EXPECT_EQ(pruner.pruned_partition_count(), 1);
    EXPECT_TRUE(pruner.prune_by_runtime_filters(*parsed, conjuncts, rf_descs, /*scan_node_id=*/0,
                                                &newly_pruned)
                        .ok());
    EXPECT_EQ(newly_pruned, 0);
}

TEST_F(RuntimeFilterPartitionPrunerTest, MinMaxPrunesBothSidesOfPlannedPartition) {
    auto slot = slot_desc(TYPE_INT, false);
    // Both bounds of a MIN_MAX filter share one filter ID. The lower bound is
    // exactly the exclusive end of the preceding partition.
    VExprContextSPtrs conjuncts {
            rf_conjunct(7, minmax_predicate<TYPE_INT>(19, slot.type(), TExprOpcode::LE)),
            rf_conjunct(7, minmax_predicate<TYPE_INT>(10, slot.type(), TExprOpcode::GE))};
    auto parsed = parse_boundaries(
            TYPE_INT, {range_boundary<TYPE_INT>(11, 0, 10), range_boundary<TYPE_INT>(42, 10, 20),
                       range_boundary<TYPE_INT>(33, 20, 30)});
    auto desc = rf_desc_with_monotonicity(7, 0, {11, 42, 33});
    RuntimeFilterPartitionPruner pruner;
    int64_t newly_pruned = 0;
    ASSERT_TRUE(pruner.prune_by_runtime_filters(*parsed, conjuncts, {desc}, 0, &newly_pruned).ok());
    EXPECT_EQ(parsed->total_partitions(), 3);
    EXPECT_EQ(newly_pruned, 2);
    EXPECT_TRUE(pruner.is_partition_pruned(11));
    EXPECT_FALSE(pruner.is_partition_pruned(42));
    EXPECT_TRUE(pruner.is_partition_pruned(33));
}

TEST_F(RuntimeFilterPartitionPrunerTest, LateInFilterIntersectsEarlierFilter) {
    auto parsed = parse_boundaries(
            TYPE_INT, {range_boundary<TYPE_INT>(1, 0, 10), range_boundary<TYPE_INT>(2, 10, 20),
                       range_boundary<TYPE_INT>(3, 20, 30), range_boundary<TYPE_INT>(4, 30, 40)});
    auto slot = slot_desc(TYPE_INT, false);
    auto upper = rf_conjunct(7, minmax_predicate<TYPE_INT>(19, slot.type(), TExprOpcode::LE));
    // The first filter keeps partitions 1 and 2, the second keeps 2 and 4.
    // Partition 3 is rejected by both and must be counted only once.
    auto in = in_predicate<TYPE_INT>(10);
    int32_t other_key = 30;
    in->get_set_func()->insert(&other_key);
    in->add_child(slot_ref_expr(slot.type()));
    auto exact = rf_conjunct(8, in);
    std::vector<TRuntimeFilterDesc> descs {rf_desc_with_monotonicity(7, 0, {1, 2, 3, 4}),
                                           rf_desc_with_monotonicity(8, 0, {1, 2, 3, 4})};

    RuntimeFilterPartitionPruner pruner;
    int64_t newly_pruned = 0;
    ASSERT_TRUE(pruner.prune_by_runtime_filters(*parsed, {upper}, descs, 0, &newly_pruned).ok());
    EXPECT_EQ(newly_pruned, 2);
    EXPECT_TRUE(pruner.is_partition_pruned(3));
    EXPECT_TRUE(pruner.is_partition_pruned(4));

    ASSERT_TRUE(pruner.prune_by_runtime_filters(*parsed, {exact}, descs, 0, &newly_pruned).ok());
    EXPECT_EQ(newly_pruned, 1);
    EXPECT_EQ(pruner.pruned_partition_count(), 3);

    RuntimeFilterPartitionPruner together;
    ASSERT_TRUE(together.prune_by_runtime_filters(*parsed, {upper, exact}, descs, 0, &newly_pruned)
                        .ok());
    EXPECT_EQ(newly_pruned, 3);
    for (int64_t id : {1, 2, 3, 4}) {
        EXPECT_EQ(together.is_partition_pruned(id), id != 2);
        EXPECT_EQ(pruner.is_partition_pruned(id), id != 2);
    }
}

TEST_F(RuntimeFilterPartitionPrunerTest, BloomPrunesOnlyEligibleListPartitions) {
    auto parsed = parse_boundaries(
            TYPE_INT,
            {list_boundary<TYPE_INT>(1, {literal_node<TYPE_INT>(1)}),
             list_boundary<TYPE_INT>(2, {literal_node<TYPE_INT>(2), literal_node<TYPE_INT>(3)}),
             list_boundary<TYPE_INT>(3, {literal_node<TYPE_INT>(4)}),
             list_boundary<TYPE_INT>(4, {literal_node<TYPE_INT>(5)}),
             list_boundary<TYPE_INT>(5, {literal_node<TYPE_INT>(6)})});
    auto slot = slot_desc(TYPE_INT, false);
    auto bloom = bloom_predicate<TYPE_INT>({3});
    bloom->add_child(slot_ref_expr(slot.type()));
    VExprContextSPtrs conjuncts {rf_conjunct(7, bloom)};
    auto desc = rf_desc_with_monotonicity(7, 0, {1, 2, 3, 4, 5});
    RuntimeFilterPartitionPruner pruner;
    int64_t newly_pruned = 0;
    ASSERT_TRUE(pruner.prune_by_runtime_filters(*parsed, conjuncts, {desc}, 0, &newly_pruned).ok());
    EXPECT_EQ(parsed->total_partitions(), 5);
    EXPECT_EQ(newly_pruned, 4);
    EXPECT_FALSE(pruner.is_partition_pruned(2));

    auto range = parse_boundaries(TYPE_INT, {range_boundary<TYPE_INT>(1, 10, 20)});
    RuntimeFilterPartitionPruner range_pruner;
    auto range_desc = rf_desc_with_monotonicity(7, 0, {1});
    ASSERT_TRUE(
            range_pruner.prune_by_runtime_filters(*range, conjuncts, {range_desc}, 0, &newly_pruned)
                    .ok());
    EXPECT_EQ(newly_pruned, 0);
    EXPECT_FALSE(range_pruner.is_partition_pruned(1));
}

TEST_F(RuntimeFilterPartitionPrunerTest, ProjectedTargetRequiresMatchingFilterScanAndPartition) {
    auto parsed = parse_boundaries(
            TYPE_INT, {range_boundary<TYPE_INT>(1, 0, 10), range_boundary<TYPE_INT>(2, 10, 20),
                       range_boundary<TYPE_INT>(3, 20, 30)});
    auto slot = slot_desc(TYPE_INT, false);
    auto in = in_predicate<TYPE_INT>(15);
    in->add_child(identity_wrapper_expr(slot.type()));
    VExprContextSPtrs conjuncts {rf_conjunct(7, in)};
    RuntimeFilterPartitionPruner pruner;
    int64_t newly_pruned = 0;
    auto desc = rf_desc_with_monotonicity(7, 0, {1, 2});
    ParsedPartitionBoundaries empty;
    ASSERT_TRUE(pruner.prune_by_runtime_filters(empty, conjuncts, {desc}, 0, &newly_pruned).ok());
    EXPECT_EQ(newly_pruned, 0);

    // Metadata for another scan or another filter cannot authorize pruning.
    auto other_scan = rf_desc_with_monotonicity(7, 1, {1, 2, 3});
    auto other_filter = rf_desc_with_monotonicity(8, 0, {1, 2, 3});
    ASSERT_TRUE(pruner.prune_by_runtime_filters(*parsed, conjuncts, {other_scan, other_filter}, 0,
                                                &newly_pruned)
                        .ok());
    EXPECT_EQ(newly_pruned, 0);
    EXPECT_EQ(pruner.pruned_partition_count(), 0);

    // The target is projectable only for the first two partitions. Keep the
    // third one even though its range does not contain 15.
    ASSERT_TRUE(pruner.prune_by_runtime_filters(*parsed, conjuncts, {desc}, 0, &newly_pruned).ok());
    EXPECT_EQ(newly_pruned, 1);
    EXPECT_TRUE(pruner.is_partition_pruned(1));
    EXPECT_FALSE(pruner.is_partition_pruned(2));
    EXPECT_FALSE(pruner.is_partition_pruned(3));
}

} // namespace doris
