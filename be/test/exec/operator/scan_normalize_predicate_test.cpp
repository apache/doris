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
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/beta_rowset_reader.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_reader.h"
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
    }
    void check_nullable_constant_conjunct(bool wrap_const, uint8_t is_null, bool value) {
        auto local_state = std::make_shared<MockScanLocalState>(state.get(), op.get());
        local_state->_scan_dependency = Dependency::create_shared(0, 0, "DEPENDENCY");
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

    local_state->_scan_dependency = Dependency::create_shared(0, 0, "DEPENDENCY");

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

    local_state->_scan_dependency = Dependency::create_shared(0, 0, "DEPENDENCY");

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

    local_state->_scan_dependency = Dependency::create_shared(0, 0, "DEPENDENCY");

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
                        ->get_function_state(FunctionContext::FRAGMENT_LOCAL));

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
                        ->get_function_state(FunctionContext::FRAGMENT_LOCAL));

        state->use_set = true;
        state->hybrid_set->insert(nullptr, 0);

        local_state->_scan_dependency = Dependency::create_shared(0, 0, "DEPENDENCY");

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
                            EXPECT_EQ(arg.get_range_low_op(), doris::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(), doris::FILTER_LESS);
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
                            EXPECT_EQ(arg.get_range_low_op(), doris::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(), doris::FILTER_LESS_OR_EQUAL);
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
                            EXPECT_EQ(arg.get_range_low_op(), doris::FILTER_LARGER);
                            EXPECT_EQ(arg.get_range_high_op(), doris::FILTER_LESS_OR_EQUAL);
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
                            EXPECT_EQ(arg.get_range_low_op(), doris::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(), doris::FILTER_LESS_OR_EQUAL);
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
        local_state->_slot_id_to_predicates[SlotId] =
                std::vector<std::shared_ptr<ColumnPredicate>>();
        op->_slot_id_to_slot_desc[SlotId] = &nullable_slot_desc;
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
                            EXPECT_EQ(arg.get_range_low_op(), doris::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(), doris::FILTER_LESS);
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
                            EXPECT_EQ(arg.get_range_low_op(), doris::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(), doris::FILTER_LESS_OR_EQUAL);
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
                            EXPECT_EQ(arg.get_range_low_op(), doris::FILTER_LARGER);
                            EXPECT_EQ(arg.get_range_high_op(), doris::FILTER_LESS_OR_EQUAL);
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
                            EXPECT_EQ(arg.get_range_low_op(), doris::FILTER_LARGER_OR_EQUAL);
                            EXPECT_EQ(arg.get_range_high_op(), doris::FILTER_LESS_OR_EQUAL);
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

    std::vector<std::unique_ptr<OlapScanRange>> key_ranges;
    EXPECT_TRUE(scan_keys.get_key_range(&key_ranges));
    ASSERT_EQ(key_ranges.size(), values.size());
    for (size_t row = 0; row < values.size(); ++row) {
        const auto& key_range = *key_ranges[row];
        EXPECT_TRUE(key_range.has_lower_bound);
        EXPECT_TRUE(key_range.has_upper_bound);
        EXPECT_TRUE(key_range.begin_include);
        EXPECT_TRUE(key_range.end_include);
        ASSERT_EQ(key_range.begin_scan_range.size(), 1);
        ASSERT_EQ(key_range.end_scan_range.size(), 1);
        EXPECT_EQ(key_range.begin_scan_range.get_field(0).get<TYPE_TIMESTAMP_NS>(), values[row]);
        EXPECT_EQ(key_range.end_scan_range.get_field(0).get<TYPE_TIMESTAMP_NS>(), values[row]);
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

// A VARCHAR range with no upper bound keeps its lower bound for short-key seek and represents
// +inf as an empty end_scan_range (first column) or a prefix-truncated end_scan_range (trailing).
TEST_F(ScanNormalizePredicate, StringUnboundedHighEndUsesUnboundedUpper) {
    // Unpredicated whole range stops without emitting a dummy full-scan bound.
    {
        ColumnValueRange<TYPE_VARCHAR> whole("s", false, -1, -1);
        EXPECT_FALSE(whole.is_scan_key_convertible());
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

    // s >= 0xFF must stay an unbounded scope range rather than collapsing into s = 0xFF.
    {
        ColumnValueRange<TYPE_VARCHAR> ff_range("s", false, -1, -1);
        static_cast<void>(
                ff_range.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, std::string("\xFF", 1)));
        EXPECT_FALSE(ff_range.is_fixed_value_range());
        EXPECT_TRUE(ff_range.is_scope_value_range());
        EXPECT_FALSE(ff_range.is_scan_key_convertible());
        EXPECT_TRUE(ff_range.is_in_range(std::string("\xFF\x61", 2)));
    }

    // First column with lower bound only emits [lower, +inf) with empty end_scan_range.
    {
        ColumnValueRange<TYPE_VARCHAR> range("s", false, -1, -1);
        static_cast<void>(range.add_range(SQLFilterOp::FILTER_LARGER, std::string("a")));
        EXPECT_FALSE(range.is_scan_key_convertible());

        OlapScanKeys scan_keys;
        bool exact_value = true;
        bool eos = false;
        bool should_break = false;
        EXPECT_TRUE(scan_keys.extend_scan_key<TYPE_VARCHAR>(range, 48, &exact_value, &eos,
                                                            &should_break));
        EXPECT_FALSE(exact_value);
        EXPECT_FALSE(should_break);
        EXPECT_FALSE(eos);
        EXPECT_TRUE(scan_keys.has_range_value());
        ASSERT_EQ(scan_keys.size(), 1);
        std::vector<std::unique_ptr<OlapScanRange>> ranges;
        ASSERT_TRUE(scan_keys.get_key_range(&ranges).ok());
        ASSERT_EQ(ranges.size(), 1);
        EXPECT_TRUE(ranges[0]->has_lower_bound);
        EXPECT_FALSE(ranges[0]->has_upper_bound);
        EXPECT_FALSE(ranges[0]->begin_include);
        EXPECT_FALSE(ranges[0]->end_include);
        ASSERT_EQ(ranges[0]->begin_scan_range.size(), 1);
        EXPECT_EQ(ranges[0]->end_scan_range.size(), 0);
        EXPECT_EQ(ranges[0]->begin_scan_range.get_field(0).get<TYPE_VARCHAR>(), "a");
    }

    // Trailing column after fixed prefix keeps end_scan_range truncated to prefix as (prefix, +inf).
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
        EXPECT_FALSE(exact_value);
        EXPECT_FALSE(should_break);
        EXPECT_TRUE(scan_keys.has_range_value());
        ASSERT_EQ(scan_keys.size(), 1);
        std::vector<std::unique_ptr<OlapScanRange>> ranges;
        ASSERT_TRUE(scan_keys.get_key_range(&ranges).ok());
        ASSERT_EQ(ranges.size(), 1);
        EXPECT_TRUE(ranges[0]->has_lower_bound);
        EXPECT_TRUE(ranges[0]->has_upper_bound);
        EXPECT_EQ(ranges[0]->begin_scan_range.size(), 2);
        EXPECT_EQ(ranges[0]->end_scan_range.size(), 1);
        EXPECT_FALSE(ranges[0]->begin_include);
        EXPECT_TRUE(ranges[0]->end_include);
        EXPECT_EQ(ranges[0]->begin_scan_range.get_field(0).get<TYPE_INT>(), 1);
        EXPECT_EQ(ranges[0]->begin_scan_range.get_field(1).get<TYPE_VARCHAR>(), "a");
        EXPECT_EQ(ranges[0]->end_scan_range.get_field(0).get<TYPE_INT>(), 1);
    }
}

// A real upper bound clears the unbounded state, and then the column does reach the scan keys.
TEST_F(ScanNormalizePredicate, StringWithRealHighEndReachesScanKeys) {
    ColumnValueRange<TYPE_VARCHAR> range("s", false, -1, -1);
    static_cast<void>(range.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, std::string("a")));
    static_cast<void>(range.add_range(SQLFilterOp::FILTER_LESS_OR_EQUAL, std::string("b")));
    EXPECT_TRUE(range.is_scan_key_convertible());

    OlapScanKeys scan_keys;
    bool exact_value = true;
    bool eos = false;
    bool should_break = false;
    EXPECT_TRUE(
            scan_keys.extend_scan_key<TYPE_VARCHAR>(range, 48, &exact_value, &eos, &should_break));
    EXPECT_FALSE(should_break);
    EXPECT_TRUE(exact_value);
    std::vector<std::unique_ptr<OlapScanRange>> ranges;
    ASSERT_TRUE(scan_keys.get_key_range(&ranges).ok());
    ASSERT_EQ(ranges.size(), 1);
    EXPECT_TRUE(ranges[0]->has_lower_bound);
    EXPECT_TRUE(ranges[0]->has_upper_bound);
    EXPECT_TRUE(ranges[0]->begin_include);
    EXPECT_TRUE(ranges[0]->end_include);
    EXPECT_EQ(ranges[0]->begin_scan_range.get_field(0).get<TYPE_VARCHAR>(), "a");
    EXPECT_EQ(ranges[0]->end_scan_range.get_field(0).get<TYPE_VARCHAR>(), "b");
}

// Intersecting a range that carries no upper bound must not hand the sentinel over as one.
TEST_F(ScanNormalizePredicate, StringIntersectionKeepsUnboundedHighEnd) {
    ColumnValueRange<TYPE_VARCHAR> range("s", true, -1, -1);
    static_cast<void>(range.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, std::string("a")));

    ColumnValueRange<TYPE_VARCHAR> not_null_range("s", true, -1, -1);
    not_null_range.set_contain_null(false);
    ASSERT_FALSE(not_null_range.is_scan_key_convertible());

    range.intersection(not_null_range);
    EXPECT_FALSE(range.is_scan_key_convertible());
    EXPECT_FALSE(range.is_empty_value_range());
}

TEST_F(ScanNormalizePredicate, TabletReaderHandlesUnboundedAndPrefixTruncatedEndKeys) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    schema_pb.set_num_short_key_columns(2);
    {
        auto* c0 = schema_pb.add_column();
        c0->set_unique_id(10);
        c0->set_name("k");
        c0->set_type("INT");
        c0->set_length(4);
        c0->set_index_length(4);
        c0->set_is_key(true);
        c0->set_is_nullable(false);
    }
    {
        auto* c1 = schema_pb.add_column();
        c1->set_unique_id(11);
        c1->set_name("s");
        c1->set_type("VARCHAR");
        c1->set_length(16);
        c1->set_index_length(16);
        c1->set_is_key(true);
        c1->set_is_nullable(false);
    }
    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);

    StorageEngine engine({});
    auto tablet_meta = std::make_shared<TabletMeta>();
    auto tablet = std::make_shared<Tablet>(engine, std::move(tablet_meta), nullptr);

    RowsetMetaPB rs_pb;
    rs_pb.set_rowset_id(0);
    rs_pb.set_rowset_id_v2("0200000000000099");
    rs_pb.set_tablet_id(10001);
    rs_pb.set_start_version(2);
    rs_pb.set_end_version(2);
    rs_pb.set_num_rows(0);
    rs_pb.set_num_segments(0);
    rs_pb.set_segments_overlap_pb(NONOVERLAPPING);
    schema->to_schema_pb(rs_pb.mutable_tablet_schema());
    auto rs_meta = std::make_shared<RowsetMeta>();
    rs_meta->init_from_pb(rs_pb);
    auto empty_rs = std::shared_ptr<BetaRowset>(new BetaRowset(schema, rs_meta, ""));

    auto tuple_k = [](int32_t k) {
        OlapTuple t;
        t.add_field(Field::create_field<TYPE_INT>(k));
        return t;
    };
    auto tuple_ks = [](int32_t k, const std::string& s) {
        OlapTuple t;
        t.add_field(Field::create_field<TYPE_INT>(k));
        t.add_field(Field::create_field<TYPE_VARCHAR>(s));
        return t;
    };

    // 1. Unbounded 0-column end_key leaves end_keys empty and passes nullptr upper_key to segment options.
    {
        RowsetReaderSharedPtr rs_reader;
        ASSERT_TRUE(empty_rs->create_reader(&rs_reader).ok());

        TabletReader::ReaderParams params;
        params.tablet = tablet;
        params.tablet_schema = schema;
        params.version = Version(2, 2);
        params.return_columns = {0, 1};
        params.origin_return_columns = &params.return_columns;
        params.rs_splits.emplace_back(rs_reader);
        params.start_key = {tuple_k(1)};
        params.end_key = {OlapTuple()};
        params.start_key_include = false;
        params.end_key_include = false;

        TabletReader reader;
        ASSERT_TRUE(reader.init(params).ok());
        ASSERT_TRUE(reader._capture_rs_readers(params).ok());
        ASSERT_EQ(reader._keys_param.start_keys.size(), 1);
        EXPECT_TRUE(reader._keys_param.end_keys.empty());

        auto* beta_reader = static_cast<BetaRowsetReader*>(rs_reader.get());
        std::vector<RowwiseIteratorUPtr> iters;
        ASSERT_TRUE(beta_reader->get_segment_iterators(&reader._reader_context, &iters).ok());
        ASSERT_EQ(beta_reader->_read_options.key_ranges.size(), 1);
        EXPECT_NE(beta_reader->_read_options.key_ranges[0].lower_key, nullptr);
        EXPECT_EQ(beta_reader->_read_options.key_ranges[0].upper_key, nullptr);
    }

    // 2. Prefix-truncated end_key ((1, "a") .. (1] for k = 1 AND s > 'a') must NOT trigger false EOF.
    {
        RowsetReaderSharedPtr rs_reader;
        ASSERT_TRUE(empty_rs->create_reader(&rs_reader).ok());

        TabletReader::ReaderParams params;
        params.tablet = tablet;
        params.tablet_schema = schema;
        params.version = Version(2, 2);
        params.return_columns = {0, 1};
        params.origin_return_columns = &params.return_columns;
        params.rs_splits.emplace_back(rs_reader);
        params.start_key = {tuple_ks(1, "a"), tuple_ks(3, "a")};
        params.end_key = {tuple_k(1), tuple_k(3)};
        params.start_key_include = false;
        params.end_key_include = true;

        TabletReader reader;
        ASSERT_TRUE(reader.init(params).ok());
        Status st = reader._capture_rs_readers(params);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(reader._keys_param.start_keys.size(), 2);
        ASSERT_EQ(reader._keys_param.end_keys.size(), 2);
        EXPECT_EQ(reader._keys_param.start_keys[0].field_count(), 2);
        EXPECT_EQ(reader._keys_param.end_keys[0].field_count(), 1);

        auto* beta_reader = static_cast<BetaRowsetReader*>(rs_reader.get());
        std::vector<RowwiseIteratorUPtr> iters;
        ASSERT_TRUE(beta_reader->get_segment_iterators(&reader._reader_context, &iters).ok());
        ASSERT_EQ(beta_reader->_read_options.key_ranges.size(), 2);
        EXPECT_EQ(beta_reader->_read_options.key_ranges[0].lower_key->field_count(), 2);
        ASSERT_NE(beta_reader->_read_options.key_ranges[0].upper_key, nullptr);
        EXPECT_EQ(beta_reader->_read_options.key_ranges[0].upper_key->field_count(), 1);
    }

    // 3. Exclusive prefix upper bound ((1, "a") .. (1) with end_key_include = false) IS empty -> EndOfFile.
    {
        RowsetReaderSharedPtr rs_reader;
        ASSERT_TRUE(empty_rs->create_reader(&rs_reader).ok());

        TabletReader::ReaderParams params;
        params.tablet = tablet;
        params.tablet_schema = schema;
        params.version = Version(2, 2);
        params.return_columns = {0, 1};
        params.origin_return_columns = &params.return_columns;
        params.rs_splits.emplace_back(rs_reader);
        params.start_key = {tuple_ks(1, "a")};
        params.end_key = {tuple_k(1)};
        params.start_key_include = true;
        params.end_key_include = false;

        TabletReader reader;
        ASSERT_TRUE(reader.init(params).ok());
        EXPECT_TRUE(reader._capture_rs_readers(params).is<ErrorCode::END_OF_FILE>());
    }

    // 4. Invalid end_key shapes return INVALID_ARGUMENT.
    {
        TabletReader reader;
        reader._tablet_schema = schema;

        TabletReader::ReaderParams bad_count;
        bad_count.start_key = {tuple_k(1), tuple_k(2)};
        bad_count.end_key = {tuple_k(1)};
        EXPECT_TRUE(reader._init_keys_param(bad_count).is<ErrorCode::INVALID_ARGUMENT>());

        TabletReader::ReaderParams wider_end;
        wider_end.start_key = {tuple_k(1)};
        wider_end.end_key = {tuple_ks(1, "z")};
        EXPECT_TRUE(reader._init_keys_param(wider_end).is<ErrorCode::INVALID_ARGUMENT>());
    }
}

} // namespace doris
