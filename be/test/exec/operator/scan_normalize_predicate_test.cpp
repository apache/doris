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

#include <limits>
#include <memory>

#include "common/object_pool.h"
#include "core/block/block.h"
#include "core/column/column_const.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_timestamp_ns.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type.h"
#include "exec/operator/mock_operator.h"
#include "exec/operator/mock_scan_operator.h"
#include "exec/operator/operator_helper.h"
#include "exprs/function/in.h"
#include "storage/olap_scan_common.h"
#include "testutil/column_helper.h"
#include "testutil/mock/mock_descriptors.h"
#include "testutil/mock/mock_fn_call.h"
#include "testutil/mock/mock_in_expr.h"
#include "testutil/mock/mock_literal_expr.h"
#include "testutil/mock/mock_slot_ref.h"

namespace doris {

struct ScanNormalizePredicate : public ::testing::Test {
    void SetUp() override {
        state = std::make_shared<MockRuntimeState>();
        op = std::make_shared<MockScanOperatorX>();
        // Predicate column ids are ordinals in the operator's pre-projection descriptor, which is
        // what the scanner reads (ScanOperatorX::operator_row_desc_before_projection).
        op->_row_descriptor = MockRowDescriptor {
                std::vector<DataTypePtr> {std::make_shared<DataTypeInt64>()}, &pool};
        op->_output_tuple_desc = op->_row_descriptor.tuple_descriptors()[0];
    }
    void check_nullable_constant_conjunct(bool wrap_const, uint8_t is_null, bool value) {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ASSERT_NE(local_state->_scan_dependency, nullptr);
        ColumnPtr column = ColumnHelper::create_nullable_column<DataTypeBool>({value}, {is_null});
        if (wrap_const) {
            column = ColumnConst::create(column, 1);
        }
        auto fn = MockFnCall::create("eq");
        fn->_mock_is_constant = true;
        fn->set_const_expr_col(std::move(column));
        auto ctx = VExprContext::create_shared(fn);
        auto pdt = PushDownType::UNACCEPTABLE;
        auto st = local_state->_eval_const_conjuncts(ctx.get(), &pdt);
        ASSERT_TRUE(st.ok()) << st.to_string();
        const bool rejects_rows = is_null || !value;
        EXPECT_EQ(local_state->_eos, rejects_rows);
        EXPECT_EQ(local_state->_scan_dependency->ready(), rejects_rows);
        EXPECT_EQ(pdt == PushDownType::ACCEPTABLE, rejects_rows);
    }
    ObjectPool pool;
    std::shared_ptr<MockRuntimeState> state;
    std::shared_ptr<MockScanOperatorX> op;
};

TEST_F(ScanNormalizePredicate, test1) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
    VExprSPtr new_root;
    auto conjunct_expr_root =
            MockSlotRef::create_mock_context(0, std::make_shared<DataTypeInt64>());
    auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                conjunct_expr_root->root(), new_root);
    EXPECT_TRUE(st) << st.msg();
    std::cout << new_root->debug_string() << std::endl;
}

TEST_F(ScanNormalizePredicate, test_eval_const_conjuncts1) {
    // case
    // Predicate false and xxx and xxx ....
    // In this case, it will not execute directly, wake up scan op, and set eos to true
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    auto fn_eq = MockFnCall::create("eq");
    fn_eq->_mock_is_constant = true;
    fn_eq->set_const_expr_col(
            ColumnConst::create(ColumnHelper::create_column<DataTypeBool>({false}), 1));
    EXPECT_TRUE(fn_eq->is_constant());

    ASSERT_NE(local_state->_scan_dependency, nullptr);

    EXPECT_FALSE(local_state->_scan_dependency->ready());
    EXPECT_FALSE(local_state->_eos);

    auto ctx = VExprContext::create_shared(fn_eq);
    ctx->_prepared = true;
    ctx->_opened = true;

    VExprSPtr new_root;
    auto conjunct_expr_root = ctx;
    auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                conjunct_expr_root->root(), new_root);

    EXPECT_EQ(new_root, nullptr);
    EXPECT_TRUE(local_state->_scan_dependency->ready());
    EXPECT_TRUE(local_state->_eos);
}

TEST_F(ScanNormalizePredicate, test_eval_const_conjuncts2) {
    // case
    // Predicate false and xxx and xxx ....
    // In this case, it will not execute directly, wake up scan op, and set eos to true
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    auto fn_eq = MockFnCall::create("eq");
    fn_eq->_mock_is_constant = true;
    fn_eq->set_const_expr_col(ColumnHelper::create_column<DataTypeBool>({false}));
    EXPECT_TRUE(fn_eq->is_constant());

    ASSERT_NE(local_state->_scan_dependency, nullptr);

    EXPECT_FALSE(local_state->_scan_dependency->ready());
    EXPECT_FALSE(local_state->_eos);

    auto ctx = VExprContext::create_shared(fn_eq);
    ctx->_prepared = true;
    ctx->_opened = true;

    VExprSPtr new_root;
    auto conjunct_expr_root = ctx;
    auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                conjunct_expr_root->root(), new_root);
    EXPECT_EQ(new_root, nullptr);
    EXPECT_TRUE(local_state->_scan_dependency->ready());
    EXPECT_TRUE(local_state->_eos);
}

TEST_F(ScanNormalizePredicate, NullableConstantConjuncts) {
    for (bool wrap_const : {false, true}) {
        for (uint8_t is_null : {0, 1}) {
            for (bool value : {false, true}) {
                check_nullable_constant_conjunct(wrap_const, is_null, value);
            }
        }
    }
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot1) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    // slot eq 42
    // The final range is a fixed value 42

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto fn_eq = MockFnCall::create("eq");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeInt64>({42}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        std::cout << st.msg() << std::endl;

        const auto& predicates = local_state->_slot_id_to_predicates[SlotId];
        ASSERT_EQ(predicates.size(), 1);
        EXPECT_EQ(predicates.front()->column_id(), 0);
    }

    EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));

    auto& output_range = local_state->_slot_id_to_value_range[SlotId];

    std::visit(
            [](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_BIGINT>>) {
                    EXPECT_EQ(arg._fixed_values.size(), 1);
                    auto it = arg._fixed_values.begin();
                    EXPECT_EQ(*it, 42);
                } else {
                    FAIL() << "unexpected type";
                }
            },
            output_range);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot2) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    // slot eq 42 and slot eq 43
    // The two values conflict, and the final fixed value is empty
    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto fn_eq = MockFnCall::create("eq");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeInt64>({42}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        std::cout << st.msg() << std::endl;
    }

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto fn_eq = MockFnCall::create("eq");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeInt64>({43}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        std::cout << st.msg() << std::endl;
    }

    EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));

    auto& output_range = local_state->_slot_id_to_value_range[SlotId];

    std::visit(
            [](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_BIGINT>>) {
                    EXPECT_EQ(arg._fixed_values.size(), 0);
                } else {
                    FAIL() << "unexpected type";
                }
            },
            output_range);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot3) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    // slot eq null
    // 直接返回，设置eos = true

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    ASSERT_NE(local_state->_scan_dependency, nullptr);

    EXPECT_FALSE(local_state->_scan_dependency->ready());
    EXPECT_FALSE(local_state->_eos);
    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto fn_eq = MockFnCall::create("eq");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_nullable_column_with_name<DataTypeInt64>({42}, {true}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }
    EXPECT_TRUE(local_state->_scan_dependency->ready());
    EXPECT_TRUE(local_state->_eos);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot4) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    //  slot in (1,10,100)

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto ctx = MockInExpr::create_with_ctx(
                ColumnHelper::create_column<DataTypeInt64>({1, 10, 100}));
        auto fn_in = ctx->root();

        fn_in->add_child(slot_ref);
        fn_in->_node_type = TExprNodeType::IN_PRED;
        slot_ref->_slot_id = SlotId;

        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }

    EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));

    auto& output_range = local_state->_slot_id_to_value_range[SlotId];

    std::visit(
            [](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_BIGINT>>) {
                    EXPECT_EQ(arg._fixed_values.size(), 3);
                    auto it = arg._fixed_values.begin();
                    EXPECT_EQ(*it, 1);
                    ++it;
                    EXPECT_EQ(*it, 10);
                    ++it;
                    EXPECT_EQ(*it, 100);
                } else {
                    FAIL() << "unexpected type";
                }
            },
            output_range);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot5) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    //  slot in (1,10,100)

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto ctx = MockInExpr::create_with_ctx(
                ColumnHelper::create_column<DataTypeInt64>({1, 10, 100}));
        auto fn_in = ctx->root();

        fn_in->add_child(slot_ref);
        fn_in->_node_type = TExprNodeType::IN_PRED;
        slot_ref->_slot_id = SlotId;

        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }

    EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));

    auto& output_range = local_state->_slot_id_to_value_range[SlotId];

    std::visit(
            [](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_BIGINT>>) {
                    EXPECT_EQ(arg._fixed_values.size(), 3);
                    auto it = arg._fixed_values.begin();
                    EXPECT_EQ(*it, 1);
                    ++it;
                    EXPECT_EQ(*it, 10);
                    ++it;
                    EXPECT_EQ(*it, 100);
                } else {
                    FAIL() << "unexpected type";
                }
            },
            output_range);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot6) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    //  slot in (col,1,10,100)

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto ctx = MockInExpr::create_with_ctx(
                ColumnHelper::create_column<DataTypeInt64>({1, 10, 100}));
        auto fn_in = ctx->root();

        fn_in->add_child(slot_ref);
        fn_in->_node_type = TExprNodeType::IN_PRED;
        slot_ref->_slot_id = SlotId;

        ctx->_prepared = true;
        ctx->_opened = true;

        auto* state = reinterpret_cast<InState*>(
                ctx->fn_context(fn_in->fn_context_index())
                        ->get_function_state(FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));

        state->use_set = false;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }

    EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));

    auto& output_range = local_state->_slot_id_to_value_range[SlotId];

    std::visit(
            [](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_BIGINT>>) {
                    EXPECT_EQ(arg._fixed_values.size(), 0);
                } else {
                    FAIL() << "unexpected type";
                }
            },
            output_range);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot7) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    //  slot not in (null,1,10,100)

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto ctx = MockInExpr::create_with_ctx(
                ColumnHelper::create_column<DataTypeInt64>({1, 10, 100}), true);
        auto fn_in = ctx->root();

        fn_in->add_child(slot_ref);
        fn_in->_node_type = TExprNodeType::IN_PRED;
        slot_ref->_slot_id = SlotId;

        ctx->_prepared = true;
        ctx->_opened = true;

        auto* state = reinterpret_cast<InState*>(
                ctx->fn_context(fn_in->fn_context_index())
                        ->get_function_state(FunctionContext::FunctionStateScope::FRAGMENT_LOCAL));

        state->use_set = true;
        state->hybrid_set->insert(nullptr, 0);

        ASSERT_NE(local_state->_scan_dependency, nullptr);

        EXPECT_FALSE(local_state->_scan_dependency->ready());
        EXPECT_FALSE(local_state->_eos);

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }

    EXPECT_TRUE(local_state->_scan_dependency->ready());
    EXPECT_TRUE(local_state->_eos);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot8) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    // range (1,10,100,1000)
    //  slot not in (1,10,100)

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    EXPECT_TRUE(range.add_fixed_value(1));
    EXPECT_TRUE(range.add_fixed_value(10));
    EXPECT_TRUE(range.add_fixed_value(100));
    EXPECT_TRUE(range.add_fixed_value(1000));

    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto ctx = MockInExpr::create_with_ctx(
                ColumnHelper::create_column<DataTypeInt64>({1, 10, 100}), true);
        auto fn_in = ctx->root();

        fn_in->add_child(slot_ref);
        fn_in->_node_type = TExprNodeType::IN_PRED;
        slot_ref->_slot_id = SlotId;

        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }

    auto& output_range = local_state->_slot_id_to_value_range[SlotId];
    std::visit(
            [](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_BIGINT>>) {
                    EXPECT_EQ(arg._fixed_values.size(), 1);
                    auto it = arg._fixed_values.begin();
                    EXPECT_EQ(*it, 1000);
                } else {
                    FAIL() << "unexpected type";
                }
            },
            output_range);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot10) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    // range ()
    //  slot not in (1,10,100)

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);

    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto ctx = MockInExpr::create_with_ctx(
                ColumnHelper::create_column<DataTypeInt64>({1, 10, 100}), true);
        auto fn_in = ctx->root();

        fn_in->add_child(slot_ref);
        fn_in->_node_type = TExprNodeType::IN_PRED;
        slot_ref->_slot_id = SlotId;

        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot11) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    // range ()
    //  slot not eq 100

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);

    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto fn_eq = MockFnCall::create("ne");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeInt64>({100}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot12) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    // range (1，10，100)
    //  slot is null

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    EXPECT_TRUE(range.add_fixed_value(1));
    EXPECT_TRUE(range.add_fixed_value(10));
    EXPECT_TRUE(range.add_fixed_value(100));

    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto fn_eq = MockFnCall::create("is_null_pred");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeInt64>({100}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::FUNCTION_CALL;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }

    auto& output_range = local_state->_slot_id_to_value_range[SlotId];
    std::visit(
            [](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_BIGINT>>) {
                    EXPECT_EQ(arg._fixed_values.size(), 0);
                } else {
                    FAIL() << "unexpected type";
                }
            },
            output_range);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot13) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    // range (1，10，100)
    //  slot is not null

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    EXPECT_TRUE(range.add_fixed_value(1));
    EXPECT_TRUE(range.add_fixed_value(10));
    EXPECT_TRUE(range.add_fixed_value(100));

    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto fn_eq = MockFnCall::create("is_not_null_pred");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeInt64>({100}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::FUNCTION_CALL;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }

    auto& output_range = local_state->_slot_id_to_value_range[SlotId];
    std::visit(
            [](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_BIGINT>>) {
                    EXPECT_EQ(arg._fixed_values.size(), 3);
                } else {
                    FAIL() << "unexpected type";
                }
            },
            output_range);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot14) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    // range (1，10，100)
    //  slot  <= 10

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    EXPECT_TRUE(range.add_fixed_value(1));
    EXPECT_TRUE(range.add_fixed_value(10));
    EXPECT_TRUE(range.add_fixed_value(100));

    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto fn_eq = MockFnCall::create("le");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeInt64>({10}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }

    auto& output_range = local_state->_slot_id_to_value_range[SlotId];
    std::visit(
            [](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_BIGINT>>) {
                    EXPECT_EQ(arg._fixed_values.size(), 2);
                    auto it = arg._fixed_values.begin();
                    EXPECT_EQ(*it, 1);
                    ++it;
                    EXPECT_EQ(*it, 10);
                } else {
                    FAIL() << "unexpected type";
                }
            },
            output_range);
}

TEST_F(ScanNormalizePredicate, test_is_predicate_acting_on_slot15) {
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());

    // case
    // range (1，10，100)
    //  slot  <= 10

    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_BIGINT, false);

    ColumnValueRange<TYPE_BIGINT> range("mock", false, 0, 0);
    EXPECT_TRUE(range.add_fixed_value(1));
    EXPECT_TRUE(range.add_fixed_value(10));
    EXPECT_TRUE(range.add_fixed_value(100));

    local_state->_slot_id_to_value_range[SlotId] = range;
    local_state->_slot_id_to_predicates[SlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

    {
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeInt64>());
        auto fn_eq = MockFnCall::create("ge");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeInt64>({10}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
    }

    auto& output_range = local_state->_slot_id_to_value_range[SlotId];
    std::visit(
            [](auto&& arg) {
                using T = std::decay_t<decltype(arg)>;
                if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_BIGINT>>) {
                    EXPECT_EQ(arg._fixed_values.size(), 2);
                    auto it = arg._fixed_values.begin();
                    EXPECT_EQ(*it, 10);
                    ++it;
                    EXPECT_EQ(*it, 100);
                } else {
                    FAIL() << "unexpected type";
                }
            },
            output_range);
}

TEST_F(ScanNormalizePredicate, test_double_predicate) {
    std::vector<double> test_values = {std::numeric_limits<double>::quiet_NaN(),
                                       std::numeric_limits<double>::infinity(),
                                       -std::numeric_limits<double>::infinity(),
                                       std::numeric_limits<double>::lowest(),
                                       std::numeric_limits<double>::max(),
                                       std::numeric_limits<float>::lowest(),
                                       std::numeric_limits<float>::max(),
                                       123456.789012345,
                                       -123456.789012345,
                                       0.0};
    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_DOUBLE, false);
    SlotDescriptor nullable_slot_desc;
    nullable_slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_DOUBLE, true);
    // test eq
    for (auto const_v : test_values) {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_DOUBLE> range("mock", false, 0, 0);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeFloat64>());
        auto fn_eq = MockFnCall::create("eq");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeFloat64>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);

        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
        const auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_DOUBLE>>) {
                        EXPECT_EQ(arg._fixed_values.size(), 1);
                        auto it = arg._fixed_values.begin();
                        EXPECT_TRUE(Compare::equal(*it, const_v));
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test in
    {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_DOUBLE> range("mock", false, 0, 0);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeFloat64>());
        auto ctx = MockInExpr::create_with_ctx(
                ColumnHelper::create_column<DataTypeFloat64>(test_values));
        auto fn_in = ctx->root();

        fn_in->add_child(slot_ref);
        fn_in->_node_type = TExprNodeType::IN_PRED;
        slot_ref->_slot_id = SlotId;

        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);
        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));

        auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_DOUBLE>>) {
                        EXPECT_EQ(arg._fixed_values.size(), test_values.size());
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test ne
    for (auto const_v : test_values) {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_DOUBLE> range("mock", false, 0, 0);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeFloat64>());
        auto fn_eq = MockFnCall::create("ne");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeFloat64>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
        EXPECT_EQ(new_root, nullptr);
        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
    }
    // test not in
    {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_DOUBLE> range("mock", false, 0, 0);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;
        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeFloat64>());
        auto ctx = MockInExpr::create_with_ctx(
                ColumnHelper::create_column<DataTypeFloat64>(test_values), true);
        auto fn_in = ctx->root();

        fn_in->add_child(slot_ref);
        fn_in->_node_type = TExprNodeType::IN_PRED;
        slot_ref->_slot_id = SlotId;

        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);
        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
    }
    // test is null
    {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_DOUBLE> range("mock", true, 0, 0);
        local_state->_slot_id_to_value_range[SlotId] = range;
        auto slot_ref = std::make_shared<MockSlotRef>(
                0, std::make_shared<DataTypeNullable>(std::make_shared<DataTypeFloat64>()));
        auto fn_eq = MockFnCall::create("is_null_pred");

        fn_eq->add_child(slot_ref);
        fn_eq->_node_type = TExprNodeType::FUNCTION_CALL;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
        auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_DOUBLE>>) {
                        EXPECT_EQ(arg._fixed_values.size(), 0);
                        EXPECT_FALSE(arg.is_fixed_value_range());
                        EXPECT_TRUE(arg.contain_null());
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test is not null
    {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_DOUBLE> range("mock", true, 0, 0);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;
        auto slot_ref = std::make_shared<MockSlotRef>(
                0, std::make_shared<DataTypeNullable>(std::make_shared<DataTypeFloat64>()));
        auto fn_eq = MockFnCall::create("is_not_null_pred");

        fn_eq->add_child(slot_ref);
        fn_eq->_node_type = TExprNodeType::FUNCTION_CALL;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
        auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_DOUBLE>>) {
                        EXPECT_FALSE(arg.is_fixed_value_range());
                        EXPECT_FALSE(arg.contain_null());
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test less
    for (auto const_v : test_values) {
        // std::cout << "test less const_v=" << const_v << std::endl;
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_DOUBLE> range("mock", false, 0, 0);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeFloat64>());
        auto fn_eq = MockFnCall::create("lt");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeFloat64>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);

        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
        const auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        /*
        _low_value = -inf,
        _high_value = 90,
        _low_op = doris::FILTER_LARGER_OR_EQUAL,
        _high_op = doris::FILTER_LESS,
        */
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_DOUBLE>>) {
                        EXPECT_FALSE(arg.is_fixed_value_range());
                        if (const_v == -std::numeric_limits<double>::infinity()) {
                            EXPECT_TRUE(arg.is_empty_value_range());
                        } else {
                            EXPECT_TRUE(arg.is_scope_value_range());
                            EXPECT_EQ(arg.get_range_low_op(),
                                      doris::SQLFilterOp::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(), doris::SQLFilterOp::FILTER_LESS);
                            EXPECT_TRUE(arg.is_low_value_minimum());
                            EXPECT_TRUE(Compare::equal(arg.get_range_max_value(), const_v));
                        }
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test less or equal
    for (auto const_v : test_values) {
        // std::cout << "test less or equal const_v=" << const_v << std::endl;
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_DOUBLE> range("mock", false, 0, 0);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeFloat64>());
        auto fn_eq = MockFnCall::create("le");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeFloat64>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);

        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
        const auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_DOUBLE>>) {
                        if (const_v == -std::numeric_limits<double>::infinity()) {
                            EXPECT_EQ(arg._fixed_values.size(), 1);
                            auto it = arg._fixed_values.begin();
                            EXPECT_TRUE(Compare::equal(*it, const_v));
                        } else {
                            EXPECT_FALSE(arg.is_fixed_value_range());
                            EXPECT_TRUE(arg.is_scope_value_range());
                            EXPECT_EQ(arg.get_range_low_op(),
                                      doris::SQLFilterOp::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(),
                                      doris::SQLFilterOp::FILTER_LESS_OR_EQUAL);
                            EXPECT_TRUE(arg.is_low_value_minimum());
                            EXPECT_TRUE(Compare::equal(arg.get_range_max_value(), const_v));
                        }
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }

    // test greater
    for (auto const_v : test_values) {
        // std::cout << "test greater const_v=" << const_v << std::endl;
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_DOUBLE> range("mock", false, 0, 0);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeFloat64>());
        auto fn_eq = MockFnCall::create("gt");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeFloat64>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);

        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
        const auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        /*
        _low_value = 90,
        _high_value = nan,
        _low_op = doris::FILTER_LARGER,
        _high_op = doris::FILTER_LESS_OR_EQUAL,
        */
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_DOUBLE>>) {
                        if (std::isnan(const_v)) {
                            EXPECT_TRUE(arg.is_empty_value_range());
                        } else {
                            EXPECT_FALSE(arg.is_fixed_value_range());
                            EXPECT_TRUE(arg.is_scope_value_range());
                            EXPECT_EQ(arg.get_range_low_op(), doris::SQLFilterOp::FILTER_LARGER);
                            EXPECT_EQ(arg.get_range_high_op(),
                                      doris::SQLFilterOp::FILTER_LESS_OR_EQUAL);
                            EXPECT_TRUE(arg.is_high_value_maximum());
                            EXPECT_TRUE(Compare::equal(arg.get_range_min_value(), const_v));
                        }
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test greater or equal
    for (auto const_v : test_values) {
        // std::cout << "test greater or equal const_v=" << const_v << std::endl;
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_DOUBLE> range("mock", false, 0, 0);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

        auto slot_ref = std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeFloat64>());
        auto fn_eq = MockFnCall::create("ge");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeFloat64>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);

        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
        const auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_DOUBLE>>) {
                        if (std::isnan(const_v)) {
                            EXPECT_EQ(arg._fixed_values.size(), 1);
                            auto it = arg._fixed_values.begin();
                            EXPECT_TRUE(Compare::equal(*it, const_v));
                        } else {
                            EXPECT_FALSE(arg.is_fixed_value_range());
                            EXPECT_TRUE(arg.is_scope_value_range());
                            EXPECT_EQ(arg.get_range_low_op(),
                                      doris::SQLFilterOp::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(),
                                      doris::SQLFilterOp::FILTER_LESS_OR_EQUAL);
                            EXPECT_TRUE(arg.is_high_value_maximum());
                            EXPECT_TRUE(Compare::equal(arg.get_range_min_value(), const_v));
                        }
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
}
TEST_F(ScanNormalizePredicate, test_timestamptz_predicate) {
    UInt32 test_scale = 0;
    std::vector<std::string> test_values = {"0000-01-01 00:00:00", "2023-01-01 15:00:00",
                                            "9999-12-31 23:59:59"};
    std::vector<TimestampTzValue> test_tz_values;
    std::vector<PrimitiveTypeTraits<TYPE_TIMESTAMPTZ>::CppType> test_tz_raw_values;
    cctz::time_zone time_zone = cctz::fixed_time_zone(std::chrono::hours(0));
    TimezoneUtils::load_offsets_to_cache();
    CastParameters params;
    params.is_strict = true;
    for (auto& str : test_values) {
        TimestampTzValue tz {};
        EXPECT_TRUE(tz.from_string(StringRef {str}, &time_zone, params, 0));
        test_tz_values.push_back(tz);
        test_tz_raw_values.push_back(tz);
    }
    const int SlotId = 0;

    SlotDescriptor slot_desc;
    slot_desc._type = DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_TIMESTAMPTZ,
                                                                   false, 0, test_scale);
    SlotDescriptor nullable_slot_desc;
    nullable_slot_desc._type = DataTypeFactory::instance().create_data_type(
            PrimitiveType::TYPE_TIMESTAMPTZ, true, 0, test_scale);
    // test eq
    for (auto const_v : test_tz_values) {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_TIMESTAMPTZ> range("mock", false, 0, test_scale);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

        auto slot_ref =
                std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeTimeStampTz>(test_scale));
        auto fn_eq = MockFnCall::create("eq");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeTimeStampTz>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);

        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
        const auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_TIMESTAMPTZ>>) {
                        EXPECT_EQ(arg._fixed_values.size(), 1);
                        auto it = arg._fixed_values.begin();
                        EXPECT_TRUE(*it == const_v);
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test in
    {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_TIMESTAMPTZ> range("mock", false, 0, test_scale);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;
        auto slot_ref =
                std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeTimeStampTz>(test_scale));
        auto ctx = MockInExpr::create_with_ctx(
                ColumnHelper::create_column<DataTypeTimeStampTz>(test_tz_raw_values));
        auto fn_in = ctx->root();

        fn_in->add_child(slot_ref);
        fn_in->_node_type = TExprNodeType::IN_PRED;
        slot_ref->_slot_id = SlotId;

        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);
        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));

        auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_TIMESTAMPTZ>>) {
                        EXPECT_EQ(arg._fixed_values.size(), test_tz_raw_values.size());
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test ne
    for (auto const_v : test_tz_values) {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_TIMESTAMPTZ> range("mock", false, 0, test_scale);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;
        auto slot_ref =
                std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeTimeStampTz>(test_scale));
        auto fn_eq = MockFnCall::create("ne");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeTimeStampTz>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
        EXPECT_EQ(new_root, nullptr);
        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
    }
    // test not in
    {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_TIMESTAMPTZ> range("mock", false, 0, test_scale);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;
        auto slot_ref =
                std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeTimeStampTz>(test_scale));
        auto ctx = MockInExpr::create_with_ctx(
                ColumnHelper::create_column<DataTypeTimeStampTz>(test_tz_raw_values), true);
        auto fn_in = ctx->root();

        fn_in->add_child(slot_ref);
        fn_in->_node_type = TExprNodeType::IN_PRED;
        slot_ref->_slot_id = SlotId;

        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);
        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
    }
    // test is null
    {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_TIMESTAMPTZ> range("mock", true, 0, test_scale);
        local_state->_slot_id_to_value_range[SlotId] = range;
        // local_state->_slot_id_to_predicates[SlotId] =
        //         std::vector<std::shared_ptr<ColumnPredicate>>();
        // op->_slot_id_to_slot_desc[SlotId] = &slot_desc;
        auto slot_ref = std::make_shared<MockSlotRef>(
                0, std::make_shared<DataTypeNullable>(
                           std::make_shared<DataTypeTimeStampTz>(test_scale)));
        auto fn_eq = MockFnCall::create("is_null_pred");

        fn_eq->add_child(slot_ref);
        fn_eq->_node_type = TExprNodeType::FUNCTION_CALL;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
        auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_TIMESTAMPTZ>>) {
                        EXPECT_EQ(arg._fixed_values.size(), 0);
                        EXPECT_FALSE(arg.is_fixed_value_range());
                        EXPECT_TRUE(arg.contain_null());
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test is not null
    {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_TIMESTAMPTZ> range("mock", true, 0, test_scale);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;
        auto slot_ref = std::make_shared<MockSlotRef>(
                0, std::make_shared<DataTypeNullable>(
                           std::make_shared<DataTypeTimeStampTz>(test_scale)));
        auto fn_eq = MockFnCall::create("is_not_null_pred");

        fn_eq->add_child(slot_ref);
        fn_eq->_node_type = TExprNodeType::FUNCTION_CALL;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        EXPECT_TRUE(local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                      conjunct_expr_root->root(), new_root));
        auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_TIMESTAMPTZ>>) {
                        EXPECT_FALSE(arg.is_fixed_value_range());
                        EXPECT_FALSE(arg.contain_null());
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test less
    for (auto const_v : test_tz_values) {
        // std::cout << "test less const_v=" << const_v << std::endl;
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_TIMESTAMPTZ> range("mock", false, 0, test_scale);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &slot_desc;

        auto slot_ref =
                std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeTimeStampTz>(test_scale));
        auto fn_eq = MockFnCall::create("lt");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeTimeStampTz>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);

        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
        const auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        /*
        _low_value = -inf,
        _high_value = 90,
        _low_op = doris::FILTER_LARGER_OR_EQUAL,
        _high_op = doris::FILTER_LESS,
        */
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_TIMESTAMPTZ>>) {
                        EXPECT_FALSE(arg.is_fixed_value_range());
                        if (const_v == type_limit<TimestampTzValue>::min()) {
                            EXPECT_TRUE(arg.is_empty_value_range());
                        } else {
                            EXPECT_TRUE(arg.is_scope_value_range());
                            EXPECT_EQ(arg.get_range_low_op(),
                                      doris::SQLFilterOp::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(), doris::SQLFilterOp::FILTER_LESS);
                            EXPECT_TRUE(arg.is_low_value_minimum());
                            EXPECT_TRUE(Compare::equal(arg.get_range_max_value(), const_v));
                        }
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test less or equal
    for (auto const_v : test_tz_values) {
        // std::cout << "test less or equal const_v=" << const_v << std::endl;
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_TIMESTAMPTZ> range("mock", false, 0, test_scale);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();

        auto slot_ref =
                std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeTimeStampTz>(test_scale));
        auto fn_eq = MockFnCall::create("le");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeTimeStampTz>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);

        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
        const auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_TIMESTAMPTZ>>) {
                        if (const_v == type_limit<TimestampTzValue>::min()) {
                            EXPECT_EQ(arg._fixed_values.size(), 1);
                            auto it = arg._fixed_values.begin();
                            EXPECT_TRUE(Compare::equal(*it, const_v));
                        } else {
                            EXPECT_FALSE(arg.is_fixed_value_range());
                            EXPECT_TRUE(arg.is_scope_value_range());
                            EXPECT_EQ(arg.get_range_low_op(),
                                      doris::SQLFilterOp::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(),
                                      doris::SQLFilterOp::FILTER_LESS_OR_EQUAL);
                            EXPECT_TRUE(arg.is_low_value_minimum());
                            EXPECT_TRUE(Compare::equal(arg.get_range_max_value(), const_v));
                        }
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }

    // test greater
    for (auto const_v : test_tz_values) {
        // std::cout << "test greater const_v=" << const_v << std::endl;
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_TIMESTAMPTZ> range("mock", false, 0, test_scale);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();

        auto slot_ref =
                std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeTimeStampTz>(test_scale));
        auto fn_eq = MockFnCall::create("gt");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeTimeStampTz>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);

        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
        const auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        /*
        _low_value = 90,
        _high_value = nan,
        _low_op = doris::FILTER_LARGER,
        _high_op = doris::FILTER_LESS_OR_EQUAL,
        */
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_TIMESTAMPTZ>>) {
                        if (const_v == type_limit<TimestampTzValue>::max()) {
                            EXPECT_TRUE(arg.is_empty_value_range());
                        } else {
                            EXPECT_FALSE(arg.is_fixed_value_range());
                            EXPECT_TRUE(arg.is_scope_value_range());
                            EXPECT_EQ(arg.get_range_low_op(), doris::SQLFilterOp::FILTER_LARGER);
                            EXPECT_EQ(arg.get_range_high_op(),
                                      doris::SQLFilterOp::FILTER_LESS_OR_EQUAL);
                            EXPECT_TRUE(arg.is_high_value_maximum());
                            EXPECT_TRUE(Compare::equal(arg.get_range_min_value(), const_v));
                        }
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
    // test greater or equal
    for (auto const_v : test_tz_values) {
        // std::cout << "test greater or equal const_v=" << const_v << std::endl;
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        ColumnValueRange<TYPE_TIMESTAMPTZ> range("mock", false, 0, test_scale);
        local_state->_slot_id_to_value_range[SlotId] = range;
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();

        auto slot_ref =
                std::make_shared<MockSlotRef>(0, std::make_shared<DataTypeTimeStampTz>(test_scale));
        auto fn_eq = MockFnCall::create("ge");
        auto const_val = std::make_shared<MockLiteral>(
                ColumnHelper::create_column_with_name<DataTypeTimeStampTz>({const_v}));

        fn_eq->add_child(slot_ref);
        fn_eq->add_child(const_val);
        fn_eq->_node_type = TExprNodeType::BINARY_PRED;
        slot_ref->_slot_id = SlotId;
        EXPECT_FALSE(fn_eq->is_constant());

        auto ctx = VExprContext::create_shared(fn_eq);
        ctx->_prepared = true;
        ctx->_opened = true;

        VExprSPtr new_root;
        auto conjunct_expr_root = ctx;
        auto st = local_state->_normalize_predicate(conjunct_expr_root.get(),
                                                    conjunct_expr_root->root(), new_root);
        EXPECT_TRUE(st.ok());
        EXPECT_EQ(new_root, nullptr);

        EXPECT_TRUE(local_state->_slot_id_to_value_range.contains(SlotId));
        const auto& output_range = local_state->_slot_id_to_value_range[SlotId];
        std::visit(
                [&](auto&& arg) {
                    using T = std::decay_t<decltype(arg)>;
                    if constexpr (std::is_same_v<T, ColumnValueRange<TYPE_TIMESTAMPTZ>>) {
                        if (const_v == type_limit<TimestampTzValue>::max()) {
                            EXPECT_EQ(arg._fixed_values.size(), 1);
                            auto it = arg._fixed_values.begin();
                            EXPECT_TRUE(Compare::equal(*it, const_v));
                        } else {
                            EXPECT_FALSE(arg.is_fixed_value_range());
                            EXPECT_TRUE(arg.is_scope_value_range());
                            EXPECT_EQ(arg.get_range_low_op(),
                                      doris::SQLFilterOp::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(),
                                      doris::SQLFilterOp::FILTER_LESS_OR_EQUAL);
                            EXPECT_TRUE(arg.is_high_value_maximum());
                            EXPECT_TRUE(Compare::equal(arg.get_range_min_value(), const_v));
                        }
                    } else {
                        FAIL() << "unexpected type";
                    }
                },
                output_range);
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity) -- GTest assertions inflate it.
TEST_F(ScanNormalizePredicate, TimestampNsInPredicateBuildsPointScanKeys) {
    constexpr int kSlotId = 0;
    const std::vector<TimeStampNsValue> values = {
            TimeStampNsValue(std::numeric_limits<int64_t>::min()), TimeStampNsValue(-1),
            TimeStampNsValue(0), TimeStampNsValue(1),
            TimeStampNsValue(std::numeric_limits<int64_t>::max())};

    SlotDescriptor slot_desc;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_TIMESTAMP_NS, false);
    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
    local_state->_slot_id_to_value_range[kSlotId] = ColumnValueRange<TYPE_TIMESTAMP_NS>(
            "dt", false, 0, TimeStampNsValue::FRACTIONAL_DIGITS);
    local_state->_slot_id_to_predicates[kSlotId] = std::vector<std::shared_ptr<ColumnPredicate>>();
    op->_slot_id_to_slot_desc[kSlotId] = &slot_desc;

    auto slot_ref = std::make_shared<MockSlotRef>(kSlotId, std::make_shared<DataTypeTimeStampNs>());
    auto context =
            MockInExpr::create_with_ctx(ColumnHelper::create_column<DataTypeTimeStampNs>(values));
    auto in_predicate = context->root();
    in_predicate->add_child(slot_ref);
    in_predicate->_node_type = TExprNodeType::IN_PRED;
    slot_ref->_slot_id = kSlotId;
    context->_prepared = true;
    context->_opened = true;

    VExprSPtr new_root;
    EXPECT_TRUE(local_state->_normalize_predicate(context.get(), context->root(), new_root));
    EXPECT_EQ(new_root, nullptr);
    ASSERT_EQ(local_state->_slot_id_to_predicates[kSlotId].size(), 1);

    auto* normalized_range = std::get_if<ColumnValueRange<TYPE_TIMESTAMP_NS>>(
            &local_state->_slot_id_to_value_range[kSlotId]);
    ASSERT_NE(normalized_range, nullptr);
    ASSERT_TRUE(normalized_range->is_fixed_value_range());
    ASSERT_EQ(normalized_range->get_fixed_value_size(), values.size());

    OlapScanKeys scan_keys;
    bool exact_value = true;
    bool eos = false;
    bool should_break = false;
    EXPECT_TRUE(scan_keys.extend_scan_key<TYPE_TIMESTAMP_NS>(*normalized_range, 1024, &exact_value,
                                                             &eos, &should_break));
    EXPECT_TRUE(exact_value);
    EXPECT_FALSE(eos);
    EXPECT_FALSE(should_break);
    EXPECT_FALSE(scan_keys.has_range_value());
    ASSERT_EQ(scan_keys.size(), values.size());

    const auto& key_ranges = scan_keys.key_ranges();
    ASSERT_EQ(key_ranges.size(), values.size());
    for (size_t row = 0; row < values.size(); ++row) {
        const auto& key_range = key_ranges[row];
        EXPECT_TRUE(key_range.has_lower());
        EXPECT_TRUE(key_range.has_upper());
        EXPECT_TRUE(key_range.include_lower);
        EXPECT_TRUE(key_range.include_upper);
        ASSERT_EQ(key_range.lower->size(), 1);
        ASSERT_EQ(key_range.upper->size(), 1);
        EXPECT_EQ(key_range.lower->get_field(0).get<TYPE_TIMESTAMP_NS>(), values[row]);
        EXPECT_EQ(key_range.upper->get_field(0).get<TYPE_TIMESTAMP_NS>(), values[row]);
    }
}

TEST_F(ScanNormalizePredicate, TimestampNsSlotInitializesValueRange) {
    constexpr int kSlotId = 0;
    SlotDescriptor slot_desc;
    slot_desc._id = kSlotId;
    slot_desc._type =
            DataTypeFactory::instance().create_data_type(PrimitiveType::TYPE_TIMESTAMP_NS, false);
    slot_desc._col_name = "dt";

    auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
    local_state->_init_slot_value_range(local_state->_slot_id_to_value_range, &slot_desc,
                                        slot_desc.type());

    ASSERT_TRUE(local_state->_slot_id_to_value_range.contains(kSlotId));
    auto* range = std::get_if<ColumnValueRange<TYPE_TIMESTAMP_NS>>(
            &local_state->_slot_id_to_value_range[kSlotId]);
    ASSERT_NE(range, nullptr);
    EXPECT_EQ(range->column_name(), "dt");
    EXPECT_TRUE(range->is_whole_value_range());
    EXPECT_EQ(range->scale(), TimeStampNsValue::FRACTIONAL_DIGITS);
}

// A BOOLEAN key column cannot turn its fixed values into a range, so going over the budget stops
// the scan keys. The column never reaches them, so its predicate has to stay.
TEST_F(ScanNormalizePredicate, BooleanOverBudgetKeepsPredicate) {
    ColumnValueRange<TYPE_BOOLEAN> range("b", true, -1, -1);
    static_cast<void>(range.add_fixed_value(0));
    static_cast<void>(range.add_fixed_value(1));
    ASSERT_EQ(range.get_fixed_value_size(), 2);

    OlapScanKeys scan_keys;
    bool exact_value = true;
    bool eos = false;
    bool should_break = false;
    EXPECT_TRUE(
            scan_keys.extend_scan_key<TYPE_BOOLEAN>(range, 1, &exact_value, &eos, &should_break));
    EXPECT_FALSE(exact_value);
    EXPECT_TRUE(should_break);
    EXPECT_FALSE(eos);
    EXPECT_EQ(scan_keys.size(), 0);
}

// The same budget one point higher fits, so the scan keys carry both values exactly.
TEST_F(ScanNormalizePredicate, BooleanWithinBudgetIsExact) {
    ColumnValueRange<TYPE_BOOLEAN> range("b", true, -1, -1);
    static_cast<void>(range.add_fixed_value(0));
    static_cast<void>(range.add_fixed_value(1));

    OlapScanKeys scan_keys;
    bool exact_value = true;
    bool eos = false;
    bool should_break = false;
    EXPECT_TRUE(
            scan_keys.extend_scan_key<TYPE_BOOLEAN>(range, 2, &exact_value, &eos, &should_break));
    EXPECT_TRUE(exact_value);
    EXPECT_FALSE(should_break);
    EXPECT_EQ(scan_keys.size(), 2);
}

// String TYPE_MAX is 16 consecutive 0xFF bytes so predicates on short 0xFF prefixes
// (such as s > UNHEX('FF') or s >= UNHEX('FF')) stay non-empty and preserve multi-byte
// 0xFF-prefixed keys (e.g. UNHEX('FF61')) in scan key ranges.
TEST_F(ScanNormalizePredicate, StringTypeMaxUsesSixteen0xFFBytes) {
    const std::string kMax16(StringRef::MAX_STRING_VAL_LENGTH, '\xff');
    EXPECT_EQ(StringRef::MAX_STRING_VAL_LENGTH, 16);
    EXPECT_EQ(StringRef::max_string_val().to_string(), kMax16);
    EXPECT_EQ(type_limit<std::string>::max(), kMax16);

    // Unpredicated whole range stops without emitting a dummy full-scan bound.
    {
        ColumnValueRange<TYPE_VARCHAR> whole("s", false, -1, -1);
        EXPECT_TRUE(whole.is_whole_value_range());
        OlapScanKeys scan_keys;
        bool exact_value = true;
        bool eos = false;
        bool should_break = false;
        EXPECT_TRUE(scan_keys.extend_scan_key<TYPE_VARCHAR>(whole, 48, &exact_value, &eos,
                                                            &should_break));
        EXPECT_FALSE(exact_value);
        EXPECT_TRUE(should_break);
        EXPECT_FALSE(eos);
        EXPECT_EQ(scan_keys.size(), 0);
    }

    // s > UNHEX('FF') is NOT collapsed to empty; it produces ("\xff", 16*0xFF] covering "\xffa".
    {
        ColumnValueRange<TYPE_VARCHAR> range("s", false, -1, -1);
        static_cast<void>(range.add_range(SQLFilterOp::FILTER_LARGER, std::string(1, '\xff')));
        EXPECT_FALSE(range.is_empty_value_range());

        OlapScanKeys scan_keys;
        bool exact_value = true;
        bool eos = false;
        bool should_break = false;
        EXPECT_TRUE(scan_keys.extend_scan_key<TYPE_VARCHAR>(range, 48, &exact_value, &eos,
                                                            &should_break));
        EXPECT_TRUE(exact_value);
        EXPECT_FALSE(should_break);
        EXPECT_FALSE(eos);
        EXPECT_TRUE(scan_keys.has_range_value());
        ASSERT_EQ(scan_keys.size(), 1);
        const auto& key_range = scan_keys.key_ranges()[0];
        ASSERT_TRUE(key_range.has_lower());
        ASSERT_TRUE(key_range.has_upper());
        EXPECT_FALSE(key_range.include_lower);
        EXPECT_TRUE(key_range.include_upper);
        EXPECT_EQ(key_range.lower->get_field(0).get<TYPE_VARCHAR>(), std::string(1, '\xff'));
        EXPECT_EQ(key_range.upper->get_field(0).get<TYPE_VARCHAR>(), kMax16);
        EXPECT_LT(std::string("\xff"
                              "a",
                              2),
                  key_range.upper->get_field(0).get<TYPE_VARCHAR>());
    }

    // Trailing VARCHAR range after fixed prefix emits full 2-column bounds [(1, "a"), (1, 16*0xFF)].
    {
        ColumnValueRange<TYPE_INT> k_range("k", false, -1, -1);
        static_cast<void>(k_range.add_fixed_value(1));
        ColumnValueRange<TYPE_VARCHAR> s_range("s", false, -1, -1);
        static_cast<void>(s_range.add_range(SQLFilterOp::FILTER_LARGER, std::string("a")));

        OlapScanKeys scan_keys;
        bool exact_value = true;
        bool eos = false;
        bool should_break = false;
        EXPECT_TRUE(scan_keys.extend_scan_key<TYPE_INT>(k_range, 48, &exact_value, &eos,
                                                        &should_break));
        exact_value = true;
        EXPECT_TRUE(scan_keys.extend_scan_key<TYPE_VARCHAR>(s_range, 48, &exact_value, &eos,
                                                            &should_break));
        EXPECT_TRUE(exact_value);
        EXPECT_FALSE(should_break);
        EXPECT_TRUE(scan_keys.has_range_value());
        ASSERT_EQ(scan_keys.size(), 1);
        const auto& key_range = scan_keys.key_ranges()[0];
        ASSERT_TRUE(key_range.has_lower());
        ASSERT_TRUE(key_range.has_upper());
        EXPECT_EQ(key_range.lower->size(), 2);
        EXPECT_EQ(key_range.upper->size(), 2);
        EXPECT_FALSE(key_range.include_lower);
        EXPECT_TRUE(key_range.include_upper);
        EXPECT_EQ(key_range.lower->get_field(0).get<TYPE_INT>(), 1);
        EXPECT_EQ(key_range.lower->get_field(1).get<TYPE_VARCHAR>(), "a");
        EXPECT_EQ(key_range.upper->get_field(0).get<TYPE_INT>(), 1);
        EXPECT_EQ(key_range.upper->get_field(1).get<TYPE_VARCHAR>(), kMax16);
    }
}

// Explicit string upper bounds reach the scan keys with exact inclusivity.
TEST_F(ScanNormalizePredicate, StringWithRealHighEndReachesScanKeys) {
    ColumnValueRange<TYPE_VARCHAR> range("s", false, -1, -1);
    static_cast<void>(range.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, std::string("a")));
    static_cast<void>(range.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, std::string("b")));

    OlapScanKeys scan_keys;
    bool exact_value = true;
    bool eos = false;
    bool should_break = false;
    EXPECT_TRUE(
            scan_keys.extend_scan_key<TYPE_VARCHAR>(range, 48, &exact_value, &eos, &should_break));
    EXPECT_FALSE(should_break);
    EXPECT_TRUE(exact_value);
    EXPECT_EQ(scan_keys.size(), 1);
    const auto& key_range = scan_keys.key_ranges()[0];
    ASSERT_TRUE(key_range.has_lower());
    ASSERT_TRUE(key_range.has_upper());
    EXPECT_TRUE(key_range.include_lower);
    EXPECT_TRUE(key_range.include_upper);
    EXPECT_EQ(key_range.lower->get_field(0).get<TYPE_VARCHAR>(), "a");
    EXPECT_EQ(key_range.upper->get_field(0).get<TYPE_VARCHAR>(), "b");
}

TEST_F(ScanNormalizePredicate, EmptyValueRangeSetsEosAndClearsScanKeys) {
    ColumnValueRange<TYPE_INT> k1_range("k1", false, -1, -1);
    static_cast<void>(k1_range.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, 1));
    static_cast<void>(k1_range.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, 10));

    OlapScanKeys scan_keys;
    bool exact_value = true;
    bool eos = false;
    bool should_break = false;
    EXPECT_TRUE(
            scan_keys.extend_scan_key<TYPE_INT>(k1_range, 48, &exact_value, &eos, &should_break));
    ASSERT_EQ(scan_keys.size(), 1);
    ASSERT_TRUE(scan_keys.has_range_value());

    auto empty_range = ColumnValueRange<TYPE_INT>::create_empty_column_value_range(false, -1, -1);
    ASSERT_TRUE(empty_range.is_empty_value_range());
    EXPECT_TRUE(scan_keys.extend_scan_key<TYPE_INT>(empty_range, 48, &exact_value, &eos,
                                                    &should_break));
    EXPECT_TRUE(eos);
    EXPECT_EQ(scan_keys.size(), 0);
    EXPECT_FALSE(scan_keys.has_range_value());
}

// Intersecting s >= UNHEX('FF') with IS NOT NULL preserves the 16-byte 0xFF upper bound and clears null.
TEST_F(ScanNormalizePredicate, StringIntersectionPreservesSixteen0xFFHighEnd) {
    ColumnValueRange<TYPE_VARCHAR> range("s", true, -1, -1);
    static_cast<void>(range.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, std::string(1, '\xff')));

    ColumnValueRange<TYPE_VARCHAR> not_null_range("s", true, -1, -1);
    not_null_range.set_contain_null(false);

    range.intersection(not_null_range);
    EXPECT_FALSE(range.contain_null());
    EXPECT_FALSE(range.is_empty_value_range());
    EXPECT_EQ(range.get_range_max_value(), std::string(StringRef::MAX_STRING_VAL_LENGTH, '\xff'));
}

TEST_F(ScanNormalizePredicate, DateV1UpperOnlyBoundsKeepTimeDateLowerType) {
    VecDateTimeValue upper;
    upper.unchecked_set_time(2024, 2, 1, 0, 0, 0);
    upper.cast_to_date();

    auto check_date_field_order = [](const KeyRange& kr, size_t col) {
        ASSERT_TRUE(kr.has_lower());
        ASSERT_TRUE(kr.has_upper());
        const auto& lo = kr.lower->get_field(col);
        const auto& hi = kr.upper->get_field(col);
        EXPECT_EQ(lo.get<TYPE_DATE>().type(), TimeType::TIME_DATE);
        EXPECT_EQ(hi.get<TYPE_DATE>().type(), TimeType::TIME_DATE);
        EXPECT_EQ(lo <=> hi, std::strong_ordering::less);
    };

    // 1. Composite key (id = 1 AND dt <= '2024-02-01') -> Branch 5c.
    {
        ColumnValueRange<TYPE_INT> id_range("id", false, -1, -1);
        static_cast<void>(id_range.add_fixed_value(1));
        ColumnValueRange<TYPE_DATE> dt_range("dt", false, -1, -1);
        static_cast<void>(dt_range.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, upper));

        OlapScanKeys scan_keys;
        scan_keys.set_is_convertible(true);
        bool exact_value = true;
        bool eos = false;
        bool should_break = false;
        ASSERT_TRUE(scan_keys.extend_scan_key<TYPE_INT>(id_range, 48, &exact_value, &eos,
                                                        &should_break));
        ASSERT_TRUE(scan_keys.extend_scan_key<TYPE_DATE>(dt_range, 48, &exact_value, &eos,
                                                         &should_break));
        ASSERT_FALSE(eos);
        ASSERT_EQ(scan_keys.key_ranges().size(), 1);
        check_date_field_order(scan_keys.key_ranges()[0], 1);
    }

    // 2. First key column with LIMIT (_is_convertible == false) -> Branch 5c.
    {
        ColumnValueRange<TYPE_DATE> dt_range("dt", false, -1, -1);
        static_cast<void>(dt_range.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, upper));

        OlapScanKeys scan_keys;
        scan_keys.set_is_convertible(false);
        bool exact_value = true;
        bool eos = false;
        bool should_break = false;
        ASSERT_TRUE(scan_keys.extend_scan_key<TYPE_DATE>(dt_range, 48, &exact_value, &eos,
                                                         &should_break));
        ASSERT_FALSE(eos);
        ASSERT_EQ(scan_keys.key_ranges().size(), 1);
        check_date_field_order(scan_keys.key_ranges()[0], 0);
    }

    // 3. First key column hitting convert_to_avg_range_value no_split() (max_scan_key_num = 1).
    {
        ColumnValueRange<TYPE_DATE> dt_range("dt", false, -1, -1);
        static_cast<void>(dt_range.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, upper));

        OlapScanKeys scan_keys;
        scan_keys.set_is_convertible(true);
        bool exact_value = true;
        bool eos = false;
        bool should_break = false;
        ASSERT_TRUE(scan_keys.extend_scan_key<TYPE_DATE>(dt_range, 1, &exact_value, &eos,
                                                         &should_break));
        ASSERT_FALSE(eos);
        ASSERT_EQ(scan_keys.key_ranges().size(), 1);
        check_date_field_order(scan_keys.key_ranges()[0], 0);
    }
}

} // namespace doris
