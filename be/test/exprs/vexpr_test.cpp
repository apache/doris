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

#include "exprs/vexpr.h"

#include <gen_cpp/Descriptors_types.h>
#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/PaloInternalService_types.h>
#include <gen_cpp/Types_types.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>
#include <stdint.h>
#include <string.h>
#include <sys/types.h>

#include <cmath>
#include <limits>
#include <new>
#include <string>
#include <type_traits>

#include "common/object_pool.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_nothing.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_nothing.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/define_primitive_type.h"
#include "core/field.h"
#include "core/types.h"
#include "core/value/jsonb_value.h"
#include "core/value/large_int_value.h"
#include "core/value/time_value.h"
#include "core/value/timestamptz_value.h"
#include "core/value/vdatetime_value.h"
#include "exec/common/util.hpp"
#include "exprs/function/cast/cast_to_date_or_datetime_impl.hpp"
#include "exprs/function/cast/cast_to_datetimev2_impl.hpp"
#include "exprs/function/cast/cast_to_datev2_impl.hpp"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "gtest/gtest_pred_impl.h"
#include "information_schema/schema_scanner.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "testutil/desc_tbl_builder.h"
#include "util/timezone_utils.h"

TEST(TEST_VEXPR, DecimalV2TypeIsCanonicalAtConstruction) {
    using namespace doris;
    auto type = make_nullable(std::make_shared<DataTypeDecimalV2>(18, 2));
    VSlotRef direct(1, 0, 1, type, "amount");
    EXPECT_EQ(direct.data_type(), type);

    TScalarType scalar;
    scalar.__set_type(TPrimitiveType::DECIMALV2);
    scalar.__set_precision(18);
    scalar.__set_scale(2);
    TTypeNode type_node;
    type_node.__set_type(TTypeNodeType::SCALAR);
    type_node.__set_scalar_type(scalar);
    TTypeDesc desc;
    desc.types.push_back(type_node);
    TExprNode node;
    node.__set_type(desc);
    node.__set_node_type(TExprNodeType::DECIMAL_LITERAL);
    node.__set_is_nullable(true);
    node.__set_num_children(0);
    TDecimalLiteral literal;
    literal.__set_value("123.45");
    node.__set_decimal_literal(literal);
    VLiteral from_thrift(node);
    EXPECT_TRUE(from_thrift.data_type()->is_nullable());
    EXPECT_TRUE(from_thrift.data_type()->equals(*type));
    const auto& decimal =
            assert_cast<const DataTypeDecimalV2&>(*remove_nullable(from_thrift.data_type()));
    EXPECT_EQ(decimal.get_precision(), 27);
    EXPECT_EQ(decimal.get_scale(), 9);
    EXPECT_EQ(decimal.get_original_precision(), 18);
    EXPECT_EQ(decimal.get_original_scale(), 2);
}

TEST(TEST_VEXPR, ABSTEST) {
    doris::ObjectPool object_pool;
    doris::DescriptorTblBuilder builder(&object_pool);
    builder.declare_tuple() << doris::DataTypeFactory::instance().create_data_type(doris::TYPE_INT,
                                                                                   false)
                            << doris::DataTypeFactory::instance().create_data_type(
                                       doris::TYPE_DOUBLE, false);
    doris::DescriptorTbl* desc_tbl = builder.build();

    auto tuple_desc = const_cast<doris::TupleDescriptor*>(desc_tbl->get_tuple_descriptor(0));
    doris::RowDescriptor row_desc(tuple_desc);
    std::string expr_json =
            R"|({"1":{"lst":["rec",2,{"1":{"i32":20},"2":{"rec":{"1":{"lst":["rec",1,{"1":{"i32":0},"2":{"rec":{"1":{"i32":6}}}}]}}},"4":{"i32":1},"20":{"i32":-1},"26":{"rec":{"1":{"rec":{"2":{"str":"abs"}}},"2":{"i32":0},"3":{"lst":["rec",1,{"1":{"lst":["rec",1,{"1":{"i32":0},"2":{"rec":{"1":{"i32":5}}}}]}}]},"4":{"rec":{"1":{"lst":["rec",1,{"1":{"i32":0},"2":{"rec":{"1":{"i32":6}}}}]}}},"5":{"tf":0},"7":{"str":"abs(INT)"},"9":{"rec":{"1":{"str":"_ZN5doris13MathFunctions3absEPN9doris_udf15FunctionContextERKNS1_6IntValE"}}},"11":{"i64":0}}}},{"1":{"i32":16},"2":{"rec":{"1":{"lst":["rec",1,{"1":{"i32":0},"2":{"rec":{"1":{"i32":5}}}}]}}},"4":{"i32":0},"15":{"rec":{"1":{"i32":0},"2":{"i32":0}}},"20":{"i32":-1},"23":{"i32":-1}}]}})|";
    doris::TExpr exprx = apache::thrift::from_json_string<doris::TExpr>(expr_json);
    doris::VExprContextSPtr context;
    static_cast<void>(doris::VExpr::create_expr_tree(exprx, context));

    doris::RuntimeState runtime_stat;
    runtime_stat.set_desc_tbl(desc_tbl);
    auto state = doris::Status::OK();
    state = context->prepare(&runtime_stat, row_desc);
    ASSERT_TRUE(state.ok());
    state = context->open(&runtime_stat);
    ASSERT_TRUE(state.ok());
}

// Only the unit test depend on this, but it is wrong, should not use TTupleDesc to create tuple desc, not
// use columndesc
static doris::TupleDescriptor* create_tuple_desc(
        doris::ObjectPool* pool, std::vector<doris::SchemaScanner::ColumnDesc>& column_descs) {
    using namespace doris;
    int null_column = 0;
    for (int i = 0; i < column_descs.size(); ++i) {
        if (column_descs[i].is_null) {
            null_column++;
        }
    }

    int offset = (null_column + 7) / 8;
    std::vector<SlotDescriptor*> slots;
    int null_byte = 0;
    int null_bit = 0;

    for (int i = 0; i < column_descs.size(); ++i) {
        TSlotDescriptor t_slot_desc;
        if (column_descs[i].type == TYPE_DECIMALV2) {
            t_slot_desc.__set_slotType(DataTypeFactory::instance()
                                               .create_data_type(TYPE_DECIMALV2, false, 27, 9)
                                               ->to_thrift());
        } else {
            auto descriptor = DataTypeFactory::instance().create_data_type(
                    column_descs[i].type, false,
                    column_descs[i].precision >= 0 ? column_descs[i].precision : 0,
                    column_descs[i].scale >= 0 ? column_descs[i].scale : 0);
            t_slot_desc.__set_slotType(descriptor->to_thrift());
        }
        t_slot_desc.__set_colName(column_descs[i].name);
        t_slot_desc.__set_columnPos(i);
        t_slot_desc.__set_byteOffset(offset);

        if (column_descs[i].is_null) {
            t_slot_desc.__set_nullIndicatorByte(null_byte);
            t_slot_desc.__set_nullIndicatorBit(null_bit);
            null_bit = (null_bit + 1) % 8;

            if (0 == null_bit) {
                null_byte++;
            }
        } else {
            t_slot_desc.__set_nullIndicatorByte(0);
            t_slot_desc.__set_nullIndicatorBit(-1);
        }

        t_slot_desc.id = i;
        t_slot_desc.__set_slotIdx(i);
        t_slot_desc.__set_isMaterialized(true);

        SlotDescriptor* slot = pool->add(new (std::nothrow) SlotDescriptor(t_slot_desc));
        slots.push_back(slot);
        offset += column_descs[i].size;
    }

    TTupleDescriptor t_tuple_desc;
    t_tuple_desc.__set_byteSize(offset);
    t_tuple_desc.__set_numNullBytes(0);
    doris::TupleDescriptor* tuple_desc =
            pool->add(new (std::nothrow) doris::TupleDescriptor(t_tuple_desc));

    for (int i = 0; i < slots.size(); ++i) {
        tuple_desc->add_slot(slots[i]);
    }

    return tuple_desc;
}

TEST(TEST_VEXPR, ABSTEST2) {
    using namespace doris;
    std::vector<doris::SchemaScanner::ColumnDesc> column_descs = {
            {"k1", TYPE_INT, sizeof(int32_t), false}};
    ObjectPool object_pool;
    doris::TupleDescriptor* tuple_desc = create_tuple_desc(&object_pool, column_descs);
    RowDescriptor row_desc(tuple_desc);
    std::string expr_json =
            R"|({"1":{"lst":["rec",2,{"1":{"i32":20},"2":{"rec":{"1":{"lst":["rec",1,{"1":{"i32":0},"2":{"rec":{"1":{"i32":6}}}}]}}},"4":{"i32":1},"20":{"i32":-1},"26":{"rec":{"1":{"rec":{"2":{"str":"abs"}}},"2":{"i32":0},"3":{"lst":["rec",1,{"1":{"lst":["rec",1,{"1":{"i32":0},"2":{"rec":{"1":{"i32":5}}}}]}}]},"4":{"rec":{"1":{"lst":["rec",1,{"1":{"i32":0},"2":{"rec":{"1":{"i32":6}}}}]}}},"5":{"tf":0},"7":{"str":"abs(INT)"},"9":{"rec":{"1":{"str":"_ZN5doris13MathFunctions3absEPN9doris_udf15FunctionContextERKNS1_6IntValE"}}},"11":{"i64":0}}}},{"1":{"i32":16},"2":{"rec":{"1":{"lst":["rec",1,{"1":{"i32":0},"2":{"rec":{"1":{"i32":5}}}}]}}},"4":{"i32":0},"15":{"rec":{"1":{"i32":0},"2":{"i32":0}}},"20":{"i32":-1},"23":{"i32":-1}}]}})|";
    TExpr exprx = apache::thrift::from_json_string<TExpr>(expr_json);

    doris::VExprContextSPtr context;
    static_cast<void>(doris::VExpr::create_expr_tree(exprx, context));

    doris::RuntimeState runtime_stat;
    DescriptorTbl desc_tbl;
    desc_tbl._slot_desc_map[0] = tuple_desc->slots()[0];
    runtime_stat.set_desc_tbl(&desc_tbl);
    auto state = Status::OK();
    state = context->prepare(&runtime_stat, row_desc);
    ASSERT_TRUE(state.ok());
    state = context->open(&runtime_stat);
    ASSERT_TRUE(state.ok());
}

namespace doris {
template <PrimitiveType T>
struct literal_traits {};

template <>
struct literal_traits<TYPE_BOOLEAN> {
    const static TPrimitiveType::type ttype = TPrimitiveType::BOOLEAN;
    const static TExprNodeType::type tnode_type = TExprNodeType::BOOL_LITERAL;
    using CXXType = bool;
};

template <>
struct literal_traits<TYPE_SMALLINT> {
    const static TPrimitiveType::type ttype = TPrimitiveType::SMALLINT;
    const static TExprNodeType::type tnode_type = TExprNodeType::INT_LITERAL;
    using CXXType = int16_t;
};

template <>
struct literal_traits<TYPE_INT> {
    const static TPrimitiveType::type ttype = TPrimitiveType::INT;
    const static TExprNodeType::type tnode_type = TExprNodeType::INT_LITERAL;
    using CXXType = int32_t;
};

template <>
struct literal_traits<TYPE_BIGINT> {
    const static TPrimitiveType::type ttype = TPrimitiveType::BIGINT;
    const static TExprNodeType::type tnode_type = TExprNodeType::INT_LITERAL;
    using CXXType = int64_t;
};

template <>
struct literal_traits<TYPE_LARGEINT> {
    const static TPrimitiveType::type ttype = TPrimitiveType::LARGEINT;
    const static TExprNodeType::type tnode_type = TExprNodeType::LARGE_INT_LITERAL;
    using CXXType = __int128_t;
};

template <>
struct literal_traits<TYPE_FLOAT> {
    const static TPrimitiveType::type ttype = TPrimitiveType::FLOAT;
    const static TExprNodeType::type tnode_type = TExprNodeType::FLOAT_LITERAL;
    using CXXType = float;
};

template <>
struct literal_traits<TYPE_DOUBLE> {
    const static TPrimitiveType::type ttype = TPrimitiveType::DOUBLE;
    const static TExprNodeType::type tnode_type = TExprNodeType::FLOAT_LITERAL;
    using CXXType = float;
};

template <>
struct literal_traits<TYPE_DATETIME> {
    const static TPrimitiveType::type ttype = TPrimitiveType::DATETIME;
    const static TExprNodeType::type tnode_type = TExprNodeType::DATE_LITERAL;
    using CXXType = std::string;
};
template <>
struct literal_traits<TYPE_DATETIMEV2> {
    const static TPrimitiveType::type ttype = TPrimitiveType::DATETIMEV2;
    const static TExprNodeType::type tnode_type = TExprNodeType::DATE_LITERAL;
    using CXXType = std::string;
};

template <>
struct literal_traits<TYPE_TIMESTAMPTZ> {
    const static TPrimitiveType::type ttype = TPrimitiveType::TIMESTAMPTZ;
    const static TExprNodeType::type tnode_type = TExprNodeType::DATE_LITERAL;
    using CXXType = std::string;
};
template <>
struct literal_traits<TYPE_DATE> {
    const static TPrimitiveType::type ttype = TPrimitiveType::DATE;
    const static TExprNodeType::type tnode_type = TExprNodeType::DATE_LITERAL;
    using CXXType = std::string;
};
template <>
struct literal_traits<TYPE_DATEV2> {
    const static TPrimitiveType::type ttype = TPrimitiveType::DATEV2;
    const static TExprNodeType::type tnode_type = TExprNodeType::DATE_LITERAL;
    using CXXType = std::string;
};

template <>
struct literal_traits<TYPE_JSONB> {
    const static TPrimitiveType::type ttype = TPrimitiveType::JSONB;
    const static TExprNodeType::type tnode_type = TExprNodeType::JSON_LITERAL;
    using CXXType = std::string;
};

template <>
struct literal_traits<TYPE_STRING> {
    const static TPrimitiveType::type ttype = TPrimitiveType::STRING;
    const static TExprNodeType::type tnode_type = TExprNodeType::STRING_LITERAL;
    using CXXType = std::string;
};

template <>
struct literal_traits<TYPE_DECIMALV2> {
    const static TPrimitiveType::type ttype = TPrimitiveType::DECIMALV2;
    const static TExprNodeType::type tnode_type = TExprNodeType::DECIMAL_LITERAL;
    using CXXType = std::string;
};

template <>
struct literal_traits<TYPE_TIMEV2> {
    const static TPrimitiveType::type ttype = TPrimitiveType::TIMEV2;
    const static TExprNodeType::type tnode_type = TExprNodeType::TIMEV2_LITERAL;
    using CXXType = double;
};

//======================== set literal ===================================
template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires std::is_integral_v<U>
void set_literal(TExprNode& node, const U& value) {
    TIntLiteral int_literal;
    int_literal.__set_value(value);
    node.__set_int_literal(int_literal);
}

template <>
void set_literal<TYPE_BOOLEAN, bool>(TExprNode& node, const bool& value) {
    TBoolLiteral bool_literal;
    bool_literal.__set_value(value);
    node.__set_bool_literal(bool_literal);
}

template <>
void set_literal<TYPE_LARGEINT, __int128_t>(TExprNode& node, const __int128_t& value) {
    TLargeIntLiteral largeIntLiteral;
    largeIntLiteral.__set_value(LargeIntValue::to_string(value));
    node.__set_large_int_literal(largeIntLiteral);
}
// std::is_same<U, std::string>::value
template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires(T == TYPE_DATETIME)
void set_literal(TExprNode& node, const U& value) {
    TDateLiteral date_literal;
    date_literal.__set_value(value);
    node.__set_date_literal(date_literal);
}

template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires(T == TYPE_DATETIMEV2)
void set_literal(TExprNode& node, const U& value) {
    TDateLiteral date_literal;
    date_literal.__set_value(value);
    node.__set_date_literal(date_literal);
}

template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires(T == TYPE_TIMESTAMPTZ)
void set_literal(TExprNode& node, const U& value) {
    TDateLiteral date_literal;
    date_literal.__set_value(value);
    node.__set_date_literal(date_literal);
}

template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires(T == TYPE_DATE)
void set_literal(TExprNode& node, const U& value) {
    TDateLiteral date_literal;
    date_literal.__set_value(value);
    node.__set_date_literal(date_literal);
}

template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires(T == TYPE_DATEV2)
void set_literal(TExprNode& node, const U& value) {
    TDateLiteral date_literal;
    date_literal.__set_value(value);
    node.__set_date_literal(date_literal);
}

template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires(T == TYPE_JSONB)
void set_literal(TExprNode& node, const U& value) {
    TJsonLiteral jsonb_literal;
    jsonb_literal.__set_value(value);
    node.__set_json_literal(jsonb_literal);
}

template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires(T == TYPE_STRING)
void set_literal(TExprNode& node, const U& value) {
    TStringLiteral string_literal;
    string_literal.__set_value(value);
    node.__set_string_literal(string_literal);
}

template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires(std::numeric_limits<U>::is_iec559 && T != TYPE_TIMEV2)
void set_literal(TExprNode& node, const U& value) {
    TFloatLiteral floatLiteral;
    floatLiteral.__set_value(value);
    node.__set_float_literal(floatLiteral);
}

template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires(T == TYPE_DECIMALV2)
void set_literal(TExprNode& node, const U& value) {
    TDecimalLiteral decimal_literal;
    decimal_literal.__set_value(value);
    node.__set_decimal_literal(decimal_literal);
}

template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
    requires(T == TYPE_TIMEV2)
void set_literal(TExprNode& node, const U& value) {
    TTimeV2Literal timev2_literal;
    timev2_literal.__set_value(value);
    node.__set_timev2_literal(timev2_literal);
}

template <PrimitiveType T, class U = typename literal_traits<T>::CXXType>
doris::TExprNode create_literal(const U& value, int scale = 9) {
    TExprNode node;
    TTypeDesc type_desc;
    TTypeNode type_node;
    std::vector<TTypeNode> type_nodes;
    type_nodes.emplace_back();
    TScalarType scalar_type;
    scalar_type.__set_precision(27);
    scalar_type.__set_scale(scale);
    scalar_type.__set_len(20);
    scalar_type.__set_type(literal_traits<T>::ttype);
    type_nodes[0].__set_scalar_type(scalar_type);
    type_desc.__set_types(type_nodes);
    node.__set_type(type_desc);
    node.__set_node_type(literal_traits<T>::tnode_type);
    set_literal<T, U>(node, value);
    return node;
}
} // namespace doris

TEST(TEST_VEXPR, CheckedConstantCastRunsOnlyOnSelectedBranch) {
    using namespace doris;
    TExprNode cast;
    cast.__set_node_type(TExprNodeType::CAST_EXPR);
    cast.__set_type(create_literal<TYPE_INT>(0).type);
    cast.__set_is_strict_cast(true);
    cast.__set_num_children(1);
    auto value = create_literal<TYPE_BIGINT>(4000000001LL);

    // A standalone checked cast has no conditional parent and must still fail during open.
    {
        TExpr expr;
        expr.__set_nodes({cast, value});
        RuntimeState state;
        VExprContextSPtr context;
        ASSERT_TRUE(VExpr::create_expr_tree(expr, context).ok());
        ASSERT_TRUE(context->prepare(&state, RowDescriptor {}).ok());
        auto status = context->open(&state);
        EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
    }

    TExprNode branch;
    branch.__set_node_type(TExprNodeType::FUNCTION_CALL);
    branch.__set_type(cast.type);
    branch.__set_num_children(3);
    branch.__set_short_circuit_evaluation(true);
    TFunction fn;
    fn.name.function_name = "if";
    branch.__set_fn(fn);
    for (bool selected : {false, true}) {
        TExpr expr;
        expr.__set_nodes({branch, create_literal<TYPE_BOOLEAN>(selected), cast, value,
                          create_literal<TYPE_INT>(42)});
        RuntimeState state;
        VExprContextSPtr context;
        ASSERT_TRUE(VExpr::create_expr_tree(expr, context).ok());
        ASSERT_TRUE(context->prepare(&state, RowDescriptor {}).ok());
        auto status = context->open(&state);
        if (selected) {
            EXPECT_TRUE(status.is<ErrorCode::INVALID_ARGUMENT>()) << status;
        } else {
            ASSERT_TRUE(status.ok()) << status;
            ColumnWithTypeAndName result;
            ASSERT_TRUE(context->execute_const_expr(result).ok());
            EXPECT_EQ(42, (*result.column)[0].get<TYPE_INT>());
        }
    }
}

TEST(TEST_VEXPR, LITERALTEST) {
    using namespace doris;
    using namespace doris;
    // bool
    {
        VLiteral literal(create_literal<TYPE_BOOLEAN>(true));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        auto v = (*result_column)[0].get<TYPE_BOOLEAN>();
        EXPECT_EQ(v, true);
        EXPECT_EQ("1", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_BOOLEAN, 0, 0), true);
        EXPECT_EQ("1", node->value());
    }
    // smallint
    {
        VLiteral literal(create_literal<TYPE_SMALLINT>(1024));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        auto v = (*result_column)[0].get<TYPE_SMALLINT>();
        EXPECT_EQ(v, 1024);
        EXPECT_EQ("1024", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_SMALLINT, 0, 0), true);
        EXPECT_EQ("1024", node->value());
    }
    // int
    {
        VLiteral literal(create_literal<TYPE_INT>(1024));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        auto v = (*result_column)[0].get<TYPE_INT>();
        EXPECT_EQ(v, 1024);
        EXPECT_EQ("1024", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_INT, 0, 0), true);
        EXPECT_EQ("1024", node->value());
    }
    // bigint
    {
        VLiteral literal(create_literal<TYPE_BIGINT>(1024));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        auto v = (*result_column)[0].get<TYPE_BIGINT>();
        EXPECT_EQ(v, 1024);
        EXPECT_EQ("1024", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_BIGINT, 0, 0), true);
        EXPECT_EQ("1024", node->value());
    }
    // large int
    {
        VLiteral literal(create_literal<TYPE_LARGEINT, __int128_t>(1024));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        auto v = (*result_column)[0].get<TYPE_LARGEINT>();
        EXPECT_EQ(v, 1024);
        EXPECT_EQ("1024", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_LARGEINT, 0, 0), true);
        EXPECT_EQ("1024", node->value());
    }
    // float
    {
        VLiteral literal(create_literal<TYPE_FLOAT, float>(1024.0F));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        auto v = (*result_column)[0].get<TYPE_FLOAT>();
        EXPECT_FLOAT_EQ(v, 1024.0F);
        EXPECT_EQ("1024", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_FLOAT, 0, 0), true);
        EXPECT_EQ("1024", node->value());
    }
    // double
    {
        VLiteral literal(create_literal<TYPE_DOUBLE, double>(1024.0));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        auto v = (*result_column)[0].get<TYPE_DOUBLE>();
        EXPECT_FLOAT_EQ(v, 1024.0) << result_column->get_name();
        EXPECT_EQ("1024", literal.value()) << result_column->get_name();

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_DOUBLE, 0, 0), true);
        EXPECT_EQ("1024", node->value());
    }
    // datetime
    {
        VecDateTimeValue data_time_value;
        const char* date = "20210407000000";
        {
            CastParameters p;
            CastToDateOrDatetime::from_string_strict_mode<DatelikeParseMode::STRICT,
                                                          DatelikeTargetType::DATE_TIME>(
                    {date, strlen(date)}, data_time_value, nullptr, p);
        }
        std::cout << data_time_value.type() << std::endl;
        VLiteral literal(create_literal<TYPE_DATETIME, std::string>(std::string(date)));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        EXPECT_EQ("2021-04-07 00:00:00", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_DATETIME, 0, 0), true);
        EXPECT_EQ("2021-04-07 00:00:00", node->value());
    }
    // datetimev2
    {
        uint16_t year = 1997;
        uint8_t month = 11;
        uint8_t day = 18;
        uint8_t hour = 9;
        uint8_t minute = 12;
        uint8_t second = 46;
        uint32_t microsecond = 999999; // target scale is 4, so the microsecond will be rounded up
        DateV2Value<DateTimeV2ValueType> datetime_v2;
        datetime_v2.unchecked_set_time(year, month, day, hour, minute, second, microsecond);
        std::string date = datetime_v2.to_string();

        VLiteral literal(create_literal<TYPE_DATETIMEV2, std::string>(date, 4));
        ColumnPtr result_column;
        EXPECT_TRUE(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column).ok());
        EXPECT_EQ("1997-11-18 09:12:47.0000", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_DATETIMEV2, 0, 4), true);
        EXPECT_EQ("1997-11-18 09:12:47.0000", node->value());
    }
    // timestamptz
    {
        TimezoneUtils::load_timezones_to_cache();
        uint16_t year = 1997;
        uint8_t month = 11;
        uint8_t day = 18;
        uint8_t hour = 9;
        uint8_t minute = 12;
        uint8_t second = 46;
        uint32_t microsecond = 999999; // target scale is 4, so the microsecond will be rounded up
        int scale = 6;
        std::string tz_str = "+08:00";
        cctz::time_zone tz;
        ASSERT_TRUE(TimezoneUtils::find_cctz_time_zone(tz_str, tz));
        DateV2Value<DateTimeV2ValueType> datetime_v2;
        datetime_v2.unchecked_set_time(year, month, day, hour, minute, second, microsecond);
        TimestampTzValue tz_value;
        tz_value.from_datetime(datetime_v2, tz, scale, scale);
        std::string tz_value_str = tz_value.to_string(tz, scale);

        VLiteral literal(create_literal<TYPE_TIMESTAMPTZ, std::string>(tz_value_str, scale));
        ColumnPtr result_column;
        EXPECT_TRUE(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column).ok());
        EXPECT_EQ("1997-11-18 01:12:46.999999+00:00", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_TIMESTAMPTZ, 0, scale), true);
        EXPECT_EQ("1997-11-18 01:12:46.999999+00:00", node->value());

        node = std::make_shared<VLiteral>(
                create_texpr_node_from(&tz_value, TYPE_TIMESTAMPTZ, 0, scale), true);
        EXPECT_EQ("1997-11-18 01:12:46.999999+00:00", node->value());
    }
    // date
    {
        VecDateTimeValue date_time_value;
        date_time_value.set_type(TIME_DATE);
        const char* date = "20210407";
        {
            CastParameters p;
            CastToDateOrDatetime::from_string_strict_mode<DatelikeParseMode::STRICT,
                                                          DatelikeTargetType::DATE>(
                    {date, strlen(date)}, date_time_value, nullptr, p);
        }
        __int64_t dt;
        memcpy(&dt, &date_time_value, sizeof(__int64_t));
        VLiteral literal(create_literal<TYPE_DATE, std::string>(std::string(date)));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        EXPECT_EQ("2021-04-07", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_DATE, 0, 0), true);
        EXPECT_EQ("2021-04-07", node->value());
    }
    // datev2
    {
        DateV2Value<DateV2ValueType> data_time_value;
        const char* date = "20210407";
        {
            CastParameters p;
            CastToDateV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                    {date, strlen(date)}, data_time_value, nullptr, p);
        }
        uint32_t dt;
        memcpy(&dt, &data_time_value, sizeof(uint32_t));
        VLiteral literal(create_literal<TYPE_DATEV2, std::string>(std::string(date)));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        auto v = (*result_column)[0].get<TYPE_DATEV2>();
        EXPECT_EQ(v, dt);
        EXPECT_EQ("2021-04-07", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_DATEV2, 0, 0), true);
        EXPECT_EQ("2021-04-07", node->value());
    }
    config::allow_zero_date = true;
    {
        DateV2Value<DateV2ValueType> data_time_value;
        const char* date = "00000000";
        {
            CastParameters p;
            EXPECT_EQ(CastToDateV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                              {date, strlen(date)}, data_time_value, nullptr, p),
                      true);
        }

        DateV2Value<DateV2ValueType> data_time_value1;
        const char* date1 = "00000101";
        {
            CastParameters p;
            EXPECT_EQ(CastToDateV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                              {date1, strlen(date1)}, data_time_value1, nullptr, p),
                      true);
        }
        EXPECT_EQ(data_time_value.to_int64(), data_time_value1.to_int64());

        {
            CastParameters p;
            EXPECT_EQ(CastToDateV2::from_string_non_strict_mode({date, strlen(date)},
                                                                data_time_value, nullptr, p),
                      true);
        }
    }
    {
        DateV2Value<DateTimeV2ValueType> data_time_value;
        const char* date = "00000000111111";
        {
            CastParameters p;
            EXPECT_EQ(CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                              {date, strlen(date)}, data_time_value, nullptr, -1, p),
                      true);
        }

        DateV2Value<DateTimeV2ValueType> data_time_value1;
        const char* date1 = "00000101111111";
        {
            CastParameters p;
            EXPECT_EQ(CastToDatetimeV2::from_string_strict_mode<DatelikeParseMode::STRICT>(
                              {date1, strlen(date1)}, data_time_value1, nullptr, -1, p),
                      true);
        }
        EXPECT_EQ(data_time_value.to_int64(), data_time_value1.to_int64());

        {
            CastParameters p;
            EXPECT_EQ(CastToDatetimeV2::from_string_non_strict_mode(
                              {date, strlen(date)}, data_time_value, nullptr, -1, p),
                      true);
        }
    }
    // jsonb
    {
        std::string j = R"([null,true,false,100,6.18,"abc"])";
        VLiteral literal(create_literal<TYPE_JSONB, std::string>(j));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        EXPECT_EQ(j, literal.value());
    }
    // string
    {
        std::string s = "I am Amory, 24";
        VLiteral literal(create_literal<TYPE_STRING, std::string>(std::string("I am Amory, 24")));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        auto v = (*result_column)[0].get<TYPE_STRING>();
        EXPECT_EQ(v, s);
        EXPECT_EQ(s, literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_STRING, 0, 0), true);
        EXPECT_EQ(s, node->value());
    }
    // varbinary
    {
        const std::vector<std::string> values = {std::string("bin\0ary", 7),
                                                 std::string("0123456789abc\0xyz", 17)};
        for (const auto& value : values) {
            auto field = Field::create_field<TYPE_VARBINARY>(
                    StringView(value.data(), cast_set<uint32_t>(value.size())));
            auto texpr_node = create_texpr_node_from(field, TYPE_VARBINARY, 0, 0);
            EXPECT_EQ(TExprNodeType::VARBINARY_LITERAL, texpr_node.node_type);
            EXPECT_EQ(value, texpr_node.varbinary_literal.value);

            VLiteral literal(texpr_node);
            EXPECT_EQ(value, literal.value());

            ColumnPtr result_column;
            ASSERT_TRUE(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column).ok());
            // The view borrows the Field's owned bytes, so keep the Field alive for the assertion.
            const auto result_field = (*result_column)[0];
            const auto& sv = result_field.get<TYPE_VARBINARY>();
            EXPECT_EQ(value, std::string(sv.data(), sv.size()));
        }
    }
    // decimalv2
    {
        VLiteral literal(create_literal<TYPE_DECIMALV2, std::string>(std::string("1234.56")));
        ColumnPtr result_column;
        static_cast<void>(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column));
        auto v = (*result_column)[0].get<TYPE_DECIMALV2>();
        EXPECT_FLOAT_EQ(((double)v.value()) / (std::pow(10, 9)), 1234.56);
        EXPECT_EQ("1234.560000000", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_DECIMALV2, 27, 9), true);
        EXPECT_EQ("1234.560000000", node->value());
    }
    // timev2
    {
        VLiteral literal(create_literal<TYPE_TIMEV2, double>(12123400, 4));
        ColumnPtr result_column;
        EXPECT_TRUE(literal.execute_column(nullptr, nullptr, nullptr, 1, result_column).ok());
        auto v = (*result_column)[0].get<TYPE_TIMEV2>();
        EXPECT_FLOAT_EQ(v / 1000000, 12.1234);
        EXPECT_EQ("00:00:12.1234", literal.value());

        auto node = std::make_shared<VLiteral>(
                create_texpr_node_from((*result_column)[0], TYPE_TIMEV2, 0, 0), true);
        EXPECT_EQ("00:00:12", node->value());
    }
    // deciaml32
    {
        auto src_col = ColumnDecimal32::create(9, 2);
        auto& src_data = src_col->get_data();
        src_data.resize(0);
        src_data.push_back(Decimal32(12345));  // 123.45
        src_data.push_back(Decimal32(-12345)); // -123.45
        {
            auto node = std::make_shared<VLiteral>(
                    create_texpr_node_from(src_col->operator[](0), TYPE_DECIMAL32, 9, 2), true);
            EXPECT_EQ("123.45", node->value());
        }
        {
            auto node = std::make_shared<VLiteral>(
                    create_texpr_node_from(src_col->operator[](1), TYPE_DECIMAL32, 9, 2), true);
            EXPECT_EQ("-123.45", node->value());
        }
    }

    // decimal64
    {
        auto src_col = ColumnDecimal64::create(18, 4);
        auto& src_data = src_col->get_data();
        src_data.resize(0);
        src_data.push_back(Decimal64(123456789));  // 12345.6789
        src_data.push_back(Decimal64(-123456789)); // -12345.6789
        {
            auto node = std::make_shared<VLiteral>(
                    create_texpr_node_from(src_col->operator[](0), TYPE_DECIMAL64, 18, 4), true);
            EXPECT_EQ("12345.6789", node->value());
        }
        {
            auto node = std::make_shared<VLiteral>(
                    create_texpr_node_from(src_col->operator[](1), TYPE_DECIMAL64, 18, 4), true);
            EXPECT_EQ("-12345.6789", node->value());
        }
    }
    // decimal128
    {
        auto src_col = ColumnDecimal128V3::create(38, 6);
        auto& src_data = src_col->get_data();
        src_data.resize(0);
        src_data.push_back(Decimal128V3(int64_t(123456789012345)));
        src_data.push_back(Decimal128V3(int64_t(-123456789012345)));
        {
            auto node = std::make_shared<VLiteral>(
                    create_texpr_node_from(src_col->operator[](0), TYPE_DECIMAL128I, 38, 6), true);
            EXPECT_EQ("123456789.012345", node->value());
        }
        {
            auto node = std::make_shared<VLiteral>(
                    create_texpr_node_from(src_col->operator[](1), TYPE_DECIMAL128I, 38, 6), true);
            EXPECT_EQ("-123456789.012345", node->value());
        }
    }
    // decimal256
    {
        auto src_col = ColumnDecimal256::create(76, 8);
        auto& src_data = src_col->get_data();
        src_data.resize(0);
        src_data.push_back(Decimal256(1));
        src_data.push_back(Decimal256(123456789));
        {
            auto node = std::make_shared<VLiteral>(
                    create_texpr_node_from(src_col->operator[](0), TYPE_DECIMAL256, 76, 8), true);
            EXPECT_EQ("0.00000001", node->value());
        }
        {
            auto node = std::make_shared<VLiteral>(
                    create_texpr_node_from(src_col->operator[](1), TYPE_DECIMAL256, 76, 8), true);
            EXPECT_EQ("1.23456789", node->value());
        }
    }
    config::allow_zero_date = false;
}

namespace doris {

// A concrete VExpr that returns a column provided at construction time.
// The declared type is set via set_data_type(); the returned column may differ.
class FakeVExpr final : public VExpr {
public:
    FakeVExpr() = default;
    const std::string& expr_name() const override {
        static const std::string name = "FakeVExpr";
        return name;
    }
    Status execute_column_impl(VExprContext* /*context*/, const Block* /*block*/,
                               const Selector* /*selector*/, size_t /*count*/,
                               ColumnPtr& result_column) const override {
        result_column = _column;
        return Status::OK();
    }
    void set_column(ColumnPtr col) { _column = std::move(col); }
    void set_data_type(DataTypePtr type) { _data_type = std::move(type); }

private:
    ColumnPtr _column;
};

} // namespace doris

// Tests for VExpr::execute_column post-condition checks.
TEST(VExprExecuteColumnTest, SizeCheckFails) {
    using namespace doris;
    FakeVExpr expr;
    auto type = std::make_shared<DataTypeInt32>();
    expr.set_data_type(type);

    // Column has 2 rows but count == 1 → size mismatch
    auto col = ColumnInt32::create();
    col->insert_value(1);
    col->insert_value(2);
    expr.set_column(std::move(col));

    ColumnPtr result;
    auto st = expr.execute_column(nullptr, nullptr, nullptr, 1, result);
    EXPECT_FALSE(st.ok());
    EXPECT_TRUE(st.to_string().find("not equal to expected size") != std::string::npos);
}

TEST(VExprExecuteColumnTest, TypeMismatchFails) {
    using namespace doris;
    FakeVExpr expr;
    // Declare type as Int32, but return a Float64 column — clear type mismatch
    expr.set_data_type(std::make_shared<DataTypeInt32>());

    auto col = ColumnFloat64::create();
    col->insert_value(3.14);
    expr.set_column(std::move(col));

    ColumnPtr result;
    auto st = expr.execute_column(nullptr, nullptr, nullptr, 1, result);
    EXPECT_FALSE(st.ok());
}

TEST(VExprExecuteColumnTest, NullableTypeWithNonNullableColumnIsWrapped) {
    using namespace doris;
    FakeVExpr expr;
    // Declared type is Nullable(Int32), so the result must carry a nullable column wrapper.
    expr.set_data_type(std::make_shared<DataTypeNullable>(std::make_shared<DataTypeInt32>()));

    auto col = ColumnInt32::create();
    col->insert_value(7);
    expr.set_column(std::move(col));

    ColumnPtr result;
    auto st = expr.execute_column(nullptr, nullptr, nullptr, 1, result);
    EXPECT_TRUE(st.ok());
    EXPECT_TRUE(result->is_nullable());
}

TEST(VExprExecuteColumnTest, ColumnNothingPassesTypeCheck) {
    using namespace doris;
    FakeVExpr expr;
    // Declare type as Int32, but return ColumnNothing — check should be skipped
    expr.set_data_type(std::make_shared<DataTypeInt32>());
    expr.set_column(ColumnNothing::create(1));

    ColumnPtr result;
    auto st = expr.execute_column(nullptr, nullptr, nullptr, 1, result);
    EXPECT_TRUE(st.ok());
}

TEST(VExprExecuteColumnTest, CorrectColumnPasses) {
    using namespace doris;
    FakeVExpr expr;
    auto type = std::make_shared<DataTypeInt32>();
    expr.set_data_type(type);

    auto col = ColumnInt32::create();
    col->insert_value(42);
    expr.set_column(std::move(col));

    ColumnPtr result;
    auto st = expr.execute_column(nullptr, nullptr, nullptr, 1, result);
    EXPECT_TRUE(st.ok());
    EXPECT_EQ(result->size(), 1U);
}
