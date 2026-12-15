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

#include <fmt/format.h>
#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/Opcodes_types.h>
#include <gen_cpp/Types_types.h>

#include <cstddef>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/object_pool.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_variant.h"
#include "exprs/function/function.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vin_predicate.h"
#include "exprs/vliteral.h"
#include "exprs/vmatch_predicate.h"
#include "exprs/vslot_ref.h"
#include "gtest/gtest.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/index/index_iterator.h"
#include "storage/schema.h"

// test expr is: v not in (ipv4_literal, casttoipv4(varchar))
TEST(TExprInvertedIndexTest, test_expr_evaluate_inverted_index) {
    doris::TExprNode in_expr_node;
    in_expr_node.__set_node_type(doris::TExprNodeType::IN_PRED);
    doris::TTypeDesc type_desc;

    doris::TTypeNode type_node;
    type_node.__set_type(doris::TTypeNodeType::SCALAR);
    doris::TScalarType result_scalar_type;
    result_scalar_type.__set_type(doris::TPrimitiveType::BOOLEAN);
    type_node.__set_scalar_type(result_scalar_type);
    type_desc.types.push_back(type_node);
    in_expr_node.__set_type(type_desc);
    in_expr_node.__set_opcode(TExprOpcode::FILTER_NOT_IN);
    in_expr_node.__set_num_children(3);
    doris::TInPredicate in_predicate;
    in_predicate.__set_is_not_in(true);
    in_expr_node.__set_in_predicate(in_predicate);
    in_expr_node.__set_output_scale(-1);
    in_expr_node.__set_is_nullable(true);

    doris::TExprNode ipv4_literal_node;
    ipv4_literal_node.node_type = doris::TExprNodeType::IPV4_LITERAL;
    doris::TTypeDesc child2_type;

    doris::TTypeNode child2_type_node;
    child2_type_node.type = doris::TTypeNodeType::SCALAR;
    doris::TScalarType child2_scalar_type;
    child2_scalar_type.__set_type(doris::TPrimitiveType::IPV4);
    child2_type_node.__set_scalar_type(child2_scalar_type);
    child2_type.types.push_back(child2_type_node);
    ipv4_literal_node.__set_type(child2_type);
    ipv4_literal_node.__set_num_children(0);
    ipv4_literal_node.__set_output_scale(-1);
    ipv4_literal_node.__set_is_nullable(false);
    doris::TIPv4Literal ipv4_literal;
    ipv4_literal.__set_value(555819297);
    ipv4_literal_node.__set_ipv4_literal(ipv4_literal);

    doris::TExprNode cast_ipv4_node;
    cast_ipv4_node.__set_node_type(doris::TExprNodeType::CAST_EXPR);
    doris::TTypeDesc child3_type;

    doris::TTypeNode child3_type_node;
    child3_type_node.type = doris::TTypeNodeType::SCALAR;
    doris::TScalarType child3_scalar_type;
    child3_scalar_type.__set_type(doris::TPrimitiveType::IPV4);
    child3_type_node.__set_scalar_type(child3_scalar_type);
    child3_type.types.push_back(child3_type_node);
    cast_ipv4_node.__set_type(child3_type);
    cast_ipv4_node.__set_opcode(TExprOpcode::CAST);
    cast_ipv4_node.__set_num_children(1);
    cast_ipv4_node.__set_output_scale(-1);
    cast_ipv4_node.__set_is_nullable(false);

    doris::TFunction function;
    doris::TFunctionName function_name;
    function_name.__set_function_name("casttoipv4");
    function.__set_name(function_name);
    function.__set_binary_type(doris::TFunctionBinaryType::BUILTIN);

    doris::TTypeNode arg_type_node;
    arg_type_node.__set_type(doris::TTypeNodeType::SCALAR);
    doris::TScalarType arg_scalar_type;
    arg_scalar_type.__set_type(doris::TPrimitiveType::VARCHAR);
    arg_scalar_type.__set_len(65533);
    arg_type_node.__set_scalar_type(arg_scalar_type);
    doris::TTypeDesc arg_type;
    arg_type.types.push_back(arg_type_node);
    function.arg_types.push_back(arg_type);

    doris::TTypeNode ret_type_node;
    ret_type_node.__set_type(doris::TTypeNodeType::SCALAR);
    doris::TScalarType ret_scalar_type;
    ret_scalar_type.__set_type(doris::TPrimitiveType::IPV4);
    ret_type_node.__set_scalar_type(ret_scalar_type);
    doris::TTypeDesc ret_type;
    ret_type.types.push_back(ret_type_node);
    function.__set_ret_type(ret_type);
    function.__set_has_var_args(false);
    function.__set_signature("casttoipv4(varchar(65533))");
    function.__set_id(0);
    function.__set_vectorized(true);
    function.__set_is_udtf_function(false);
    function.__set_is_static_load(false);
    function.__set_expiration_time(360);
    cast_ipv4_node.__set_fn(function);
    cast_ipv4_node.__set_is_nullable(true);

    doris::TExprNode string_literal_node;
    string_literal_node.__set_node_type(doris::TExprNodeType::STRING_LITERAL);
    doris::TTypeDesc child4_type;
    doris::TTypeNode child4_type_node;
    child4_type_node.type = doris::TTypeNodeType::SCALAR;
    doris::TScalarType child4_scalar_type;
    child4_scalar_type.__set_type(doris::TPrimitiveType::VARCHAR);
    child4_scalar_type.__set_len(65533);
    child4_type_node.__set_scalar_type(child4_scalar_type);
    child4_type.types.push_back(child4_type_node);
    string_literal_node.__set_type(child4_type);
    string_literal_node.__set_num_children(0);
    string_literal_node.__set_output_scale(-1);
    string_literal_node.__set_is_nullable(false);
    doris::TStringLiteral string_literal;
    string_literal.__set_value("abc");
    string_literal_node.__set_string_literal(string_literal);

    doris::VExprSPtr in_expr;
    EXPECT_TRUE(doris::VExpr::create_expr(in_expr_node, in_expr).ok());
    doris::VExprSPtr ipv4_literal_expr;
    EXPECT_TRUE(doris::VExpr::create_expr(ipv4_literal_node, ipv4_literal_expr).ok());

    doris::VExprSPtr cast_ipv4_expr;
    EXPECT_TRUE(doris::VExpr::create_expr(cast_ipv4_node, cast_ipv4_expr).ok());

    doris::VExprSPtr string_literal_expr;
    EXPECT_TRUE(doris::VExpr::create_expr(string_literal_node, string_literal_expr).ok());

    cast_ipv4_expr->add_child(string_literal_expr);

    in_expr->add_child(ipv4_literal_expr);
    in_expr->add_child(cast_ipv4_expr);

    doris::VExprContext expr_ctx(in_expr);

    std::unordered_map<doris::ColumnId, std::unordered_map<const doris::VExpr*, bool>>
            common_expr_inverted_index_status;
    std::vector<std::unique_ptr<doris::segment_v2::IndexIterator>> index_iterators;
    std::vector<doris::IndexFieldNameAndTypePair> storage_types;
    doris::segment_v2::ColumnIteratorOptions column_iter_opts;
    auto inverted_index_context = std::make_shared<doris::IndexExecContext>(
            index_iterators, storage_types, common_expr_inverted_index_status, nullptr, nullptr,
            column_iter_opts,
            std::make_shared<doris::ReadSchema>(std::vector<doris::TabletColumnPtr> {}));
    expr_ctx.set_index_context(inverted_index_context);
    doris::RuntimeState state;
    doris::RowDescriptor row_desc;
    EXPECT_TRUE(in_expr->prepare(&state, row_desc, &expr_ctx).ok());
    EXPECT_TRUE(in_expr->evaluate_inverted_index(&expr_ctx, 100).ok());
    EXPECT_FALSE(expr_ctx.get_index_context()->has_index_result_for_expr(in_expr.get()));
    EXPECT_TRUE(expr_ctx.get_index_context()->_index_result_bitmap.empty());
    EXPECT_TRUE(expr_ctx.get_index_context()->_expr_index_status.empty());
}

namespace doris {
namespace {

class TestIndexIterator final : public segment_v2::IndexIterator {
public:
    segment_v2::IndexReaderPtr get_reader(
            segment_v2::IndexReaderType /*reader_type*/) const override {
        return nullptr;
    }

    Status read_from_index(const segment_v2::IndexParam& /*param*/) override {
        return Status::OK();
    }

    Status read_null_bitmap(segment_v2::InvertedIndexQueryCacheHandle* /*cache_handle*/) override {
        return Status::OK();
    }

    Result<bool> has_null() override { return false; }
};

class RecordingIndexFunction final : public IFunctionBase {
public:
    String get_name() const override { return "is_null_pred"; }

    const DataTypes& get_argument_types() const override { return _argument_types; }

    const DataTypePtr& get_return_type() const override { return _return_type; }

    PreparedFunctionPtr prepare(FunctionContext* /*context*/, const Block& /*sample_block*/,
                                const ColumnNumbers& /*arguments*/,
                                uint32_t /*result*/) const override {
        return nullptr;
    }

    Status evaluate_inverted_index(
            const ColumnsWithTypeAndName& /*arguments*/,
            const std::vector<IndexFieldNameAndTypePair>& data_type_with_names,
            std::vector<segment_v2::IndexIterator*> iterators, uint32_t /*num_rows*/,
            const InvertedIndexAnalyzerCtx* /*analyzer_ctx*/,
            segment_v2::InvertedIndexResultBitmap& /*bitmap_result*/) const override {
        ++call_count;
        EXPECT_EQ(data_type_with_names.size(), 1);
        EXPECT_EQ(iterators.size(), 1);
        return Status::OK();
    }

    bool is_use_default_implementation_for_constants() const override { return false; }

    mutable size_t call_count = 0;

private:
    DataTypes _argument_types;
    DataTypePtr _return_type = std::make_shared<DataTypeUInt8>();
};

class TestIndexExpr final : public VExpr {
public:
    explicit TestIndexExpr(FunctionBasePtr function)
            : VExpr(std::make_shared<DataTypeUInt8>(), false), _function(std::move(function)) {}

    const std::string& expr_name() const override { return _name; }

    Status execute_column_impl(VExprContext* /*context*/, const Block* /*block*/,
                               const Selector* /*selector*/, size_t /*count*/,
                               ColumnPtr& /*result_column*/) const override {
        return Status::NotSupported("TestIndexExpr is only used for inverted-index evaluation");
    }

    Status evaluate_inverted_index(VExprContext* context, uint32_t segment_num_rows) override {
        return _evaluate_inverted_index(context, _function, segment_num_rows);
    }

private:
    FunctionBasePtr _function;
    std::string _name = "test_index_expr";
};

struct SlotDescriptorSpec {
    PrimitiveType type;
    std::string column_name;
    std::vector<std::string> column_paths;
};

DescriptorTbl* create_test_descriptor_table(ObjectPool* object_pool,
                                            const std::vector<SlotDescriptorSpec>& slot_specs) {
    TDescriptorTableBuilder descriptor_table_builder;
    TTupleDescriptorBuilder tuple_builder;
    int column_pos = 0;
    for (const auto& slot_spec : slot_specs) {
        auto slot_descriptor = TSlotDescriptorBuilder()
                                       .type(slot_spec.type)
                                       .column_name(slot_spec.column_name)
                                       .column_pos(column_pos)
                                       .nullable(true)
                                       .build();
        slot_descriptor.__set_col_unique_id(column_pos);
        slot_descriptor.__set_column_paths(slot_spec.column_paths);
        tuple_builder.add_slot(slot_descriptor);
        ++column_pos;
    }
    tuple_builder.build(&descriptor_table_builder);

    DescriptorTbl* descriptor_table = nullptr;
    const auto status = DescriptorTbl::create(object_pool, descriptor_table_builder.desc_tbl(),
                                              &descriptor_table);
    DORIS_CHECK(status.ok()) << status.to_string();
    return descriptor_table;
}

size_t evaluate_index_call_count(const DataTypePtr& slot_type, const DataTypePtr& storage_type) {
    auto function = std::make_shared<RecordingIndexFunction>();
    auto expr = std::make_shared<TestIndexExpr>(function);
    expr->add_child(std::make_shared<VSlotRef>(0, 0, 0, slot_type, "c0"));
    VExprContext context(expr);

    std::vector<std::unique_ptr<segment_v2::IndexIterator>> index_iterators;
    index_iterators.emplace_back(std::make_unique<TestIndexIterator>());
    std::vector<IndexFieldNameAndTypePair> storage_name_and_type {{"c0", storage_type}};
    std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> index_status;
    segment_v2::ColumnIteratorOptions iterator_options;
    auto read_schema = std::make_shared<ReadSchema>(std::vector<TabletColumnPtr> {});
    context.set_index_context(
            std::make_shared<IndexExecContext>(index_iterators, storage_name_and_type, index_status,
                                               nullptr, nullptr, iterator_options, read_schema));

    EXPECT_TRUE(expr->evaluate_inverted_index(&context, 10).ok());
    return function->call_count;
}

TEST(TExprInvertedIndexTest, SlotTypeMustMatchSegmentStorageType) {
    EXPECT_EQ(evaluate_index_call_count(make_nullable(std::make_shared<DataTypeInt32>()),
                                        std::make_shared<DataTypeInt32>()),
              1);
    EXPECT_EQ(evaluate_index_call_count(std::make_shared<DataTypeInt32>(),
                                        std::make_shared<DataTypeInt64>()),
              0);
    EXPECT_EQ(evaluate_index_call_count(std::make_shared<DataTypeFloat32>(),
                                        std::make_shared<DataTypeFloat64>()),
              0);
    EXPECT_EQ(evaluate_index_call_count(std::make_shared<DataTypeDecimal64>(9, 2),
                                        std::make_shared<DataTypeDecimal64>(9, 3)),
              0);
    EXPECT_EQ(evaluate_index_call_count(
                      std::make_shared<DataTypeString>(20, PrimitiveType::TYPE_VARCHAR),
                      std::make_shared<DataTypeString>(10, PrimitiveType::TYPE_CHAR)),
              1);

    auto slot_array = std::make_shared<DataTypeArray>(
            make_nullable(std::make_shared<DataTypeString>(20, PrimitiveType::TYPE_VARCHAR)));
    auto storage_array = std::make_shared<DataTypeArray>(
            std::make_shared<DataTypeString>(10, PrimitiveType::TYPE_CHAR));
    EXPECT_EQ(evaluate_index_call_count(slot_array, storage_array), 1);
    EXPECT_EQ(evaluate_index_call_count(
                      std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt64>()),
                      std::make_shared<DataTypeArray>(std::make_shared<DataTypeInt32>())),
              0);
    EXPECT_EQ(evaluate_index_call_count(
                      std::make_shared<DataTypeArray>(std::make_shared<DataTypeVariant>()),
                      std::make_shared<DataTypeArray>(std::make_shared<DataTypeVariant>())),
              0);
    EXPECT_EQ(evaluate_index_call_count(std::make_shared<DataTypeVariant>(),
                                        std::make_shared<DataTypeVariant>()),
              0);
}

TEST(TExprInvertedIndexTest, SlotGetsSubpathStateFromDescriptor) {
    auto slot_descriptor = TSlotDescriptorBuilder()
                                   .type(TYPE_VARIANT)
                                   .column_name("v.a")
                                   .column_pos(0)
                                   .nullable(true)
                                   .build();
    slot_descriptor.__set_col_unique_id(0);
    slot_descriptor.__set_column_paths({"a"});
    TDescriptorTableBuilder descriptor_table_builder;
    TTupleDescriptorBuilder tuple_builder;
    tuple_builder.add_slot(slot_descriptor);
    tuple_builder.build(&descriptor_table_builder);

    ObjectPool object_pool;
    DescriptorTbl* descriptor_table = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&object_pool, descriptor_table_builder.desc_tbl(),
                                      &descriptor_table)
                        .ok());
    RuntimeState state;
    state.set_desc_tbl(descriptor_table);
    RowDescriptor row_descriptor(*descriptor_table, {0});

    TExprNode slot_node;
    slot_node.__set_node_type(TExprNodeType::SLOT_REF);
    slot_node.__set_type(create_type_desc(TYPE_VARIANT));
    slot_node.__set_num_children(0);
    slot_node.__set_is_nullable(true);
    TSlotRef slot_ref;
    slot_ref.__set_slot_id(0);
    slot_node.__set_slot_ref(slot_ref);
    auto slot = std::make_shared<VSlotRef>(slot_node);
    VExprContext context(slot);
    ASSERT_TRUE(context.prepare(&state, row_descriptor).ok());
    EXPECT_TRUE(slot->has_subpath());

    VExprSPtr cloned_expr;
    ASSERT_TRUE(slot->deep_clone(&cloned_expr).ok());
    const auto* cloned_slot = dynamic_cast<const VSlotRef*>(cloned_expr.get());
    ASSERT_NE(cloned_slot, nullptr);
    EXPECT_TRUE(cloned_slot->has_subpath());
}

TEST(TExprInvertedIndexTest, NullPredicateCanUseVariantSubpathIndex) {
    TFunctionName function_name;
    function_name.__set_function_name("is_null_pred");
    TFunction function;
    function.__set_name(function_name);
    TExprNode node;
    node.__set_node_type(TExprNodeType::IS_NULL_PRED);
    node.__set_type(create_type_desc(TYPE_BOOLEAN));
    node.__set_fn(function);
    VectorizedFnCall is_null(node);

    const auto int_type = std::make_shared<DataTypeInt32>();
    const auto string_type = std::make_shared<DataTypeString>();
    ObjectPool object_pool;
    const auto* descriptor_table = create_test_descriptor_table(
            &object_pool, {{.type = TYPE_VARIANT, .column_name = "v", .column_paths = {}},
                           {.type = TYPE_VARIANT, .column_name = "v.a", .column_paths = {"a"}},
                           {.type = TYPE_INT, .column_name = "v.a", .column_paths = {"a"}}});
    VSlotRef root_variant_slot(descriptor_table->get_slot_descriptor(0));
    VSlotRef variant_subpath_slot(descriptor_table->get_slot_descriptor(1));
    VSlotRef typed_subpath_slot(descriptor_table->get_slot_descriptor(2));
    EXPECT_FALSE(is_null.can_evaluate_inverted_index_on_slot(int_type, root_variant_slot));
    EXPECT_TRUE(is_null.can_evaluate_inverted_index_on_slot(int_type, variant_subpath_slot));
    // A narrowed subpath slot uses the index through the normal encoding match only; it gets no
    // NULL-predicate exemption when the physical encoding differs.
    EXPECT_TRUE(is_null.can_evaluate_inverted_index_on_slot(int_type, typed_subpath_slot));
    EXPECT_FALSE(is_null.can_evaluate_inverted_index_on_slot(string_type, typed_subpath_slot));

    function_name.__set_function_name("is_not_null_pred");
    function.__set_name(function_name);
    node.__set_fn(function);
    VectorizedFnCall is_not_null(node);
    EXPECT_TRUE(is_not_null.can_evaluate_inverted_index_on_slot(int_type, variant_subpath_slot));
}

TEST(TExprInvertedIndexTest, MatchPredicateAllowsRootVariantValuesIndexOnly) {
    TMatchPredicate match;
    match.__set_parser_type("english");
    match.__set_parser_lowercase(true);
    TFunction fn;
    TFunctionName name;
    name.__set_function_name("match_any");
    fn.__set_name(name);
    TExprNode node;
    node.__set_node_type(TExprNodeType::MATCH_PRED);
    node.__set_type(create_type_desc(TYPE_BOOLEAN));
    node.__set_fn(fn);
    node.__set_match_predicate(match);
    VMatchPredicate match_pred(node);

    const auto variant_type = make_nullable(std::make_shared<DataTypeVariant>());
    const auto string_type = make_nullable(std::make_shared<DataTypeString>());
    ObjectPool object_pool;
    const auto* descriptor_table = create_test_descriptor_table(
            &object_pool, {{.type = TYPE_VARIANT, .column_name = "v", .column_paths = {}},
                           {.type = TYPE_VARIANT, .column_name = "v.a", .column_paths = {"a"}},
                           {.type = TYPE_STRING, .column_name = "v.a", .column_paths = {"a"}}});
    VSlotRef root_variant_slot(descriptor_table->get_slot_descriptor(0));
    VSlotRef variant_subpath_slot(descriptor_table->get_slot_descriptor(1));
    VSlotRef string_subpath_slot(descriptor_table->get_slot_descriptor(2));

    EXPECT_TRUE(match_pred.can_evaluate_inverted_index_on_slot(variant_type, root_variant_slot));
    EXPECT_FALSE(
            match_pred.can_evaluate_inverted_index_on_slot(variant_type, variant_subpath_slot));
    EXPECT_FALSE(match_pred.can_evaluate_inverted_index_on_slot(variant_type, string_subpath_slot));
    EXPECT_TRUE(match_pred.can_evaluate_inverted_index_on_slot(string_type, string_subpath_slot));
}

} // namespace
} // namespace doris
