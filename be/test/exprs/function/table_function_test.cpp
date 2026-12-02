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

#include <gmock/gmock-actions.h>
#include <gmock/gmock-matchers.h>
#include <gmock/gmock-spec-builders.h>
#include <gtest/gtest-matchers.h>

#include <memory>
#include <string>
#include <vector>

#include "core/data_type/data_type_file.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_varbinary.h"
#include "core/types.h"
#include "exprs/function/function_test_util.h"
#include "exprs/function/simple_function_factory.h"
#include "exprs/mock_vexpr.h"
#include "exprs/table_function/table_function_factory.h"
#include "exprs/table_function/vexplode.h"
#include "exprs/table_function/vexplode_bitmap.h"
#include "exprs/table_function/vexplode_numbers.h"
#include "exprs/table_function/vexplode_v2.h"
#include "exprs/table_function/vjson_each.h"
#include "exprs/table_function/vstack.h"
#include "exprs/vectorized_fn_call.h"
#include "runtime/runtime_state.h"
#include "testutil/any_type.h"
#include "testutil/desc_tbl_builder.h"
#include "util/jsonb_parser_simd.h"
#include "util/jsonb_utils.h"
#include "util/jsonb_writer.h"

namespace doris {

using ::testing::_;
using ::testing::DoAll;
using ::testing::Invoke;
using ::testing::Return;
using ::testing::SetArgPointee;

class TableFunctionTest : public testing::Test {
protected:
    void SetUp() override {}
    void TearDown() override {}

    void clear() {
        _ctx = nullptr;
        _root = nullptr;
        _children.clear();
        _column_ids.clear();
    }

    void init_expr_context(int child_num) {
        clear();

        _root = std::make_shared<MockVExpr>();
        for (int i = 0; i < child_num; ++i) {
            _column_ids.push_back(i);
            _children.push_back(std::make_shared<MockVExpr>());
            EXPECT_CALL(*_children[i], execute(_, _, _))
                    .WillRepeatedly(DoAll(SetArgPointee<2>(_column_ids[i]), Return(Status::OK())));
            const int col_id = _column_ids[i];
            EXPECT_CALL(*_children[i], execute_column_impl(_, _, _, _, _))
                    .WillRepeatedly(Invoke([col_id](VExprContext*, const Block* block,
                                                    const Selector*, size_t, ColumnPtr& result) {
                        result = block->get_by_position(col_id).column;
                        return Status::OK();
                    }));
            _root->add_child(_children[i]);
        }
        _ctx = std::make_shared<VExprContext>(_root);
    }

private:
    VExprContextSPtr _ctx;
    std::shared_ptr<MockVExpr> _root;
    std::vector<std::shared_ptr<MockVExpr>> _children;
    std::vector<int> _column_ids;
};

TEST_F(TableFunctionTest, ExplodeFilePreparesThroughVExpr) {
    const DataTypePtr text = make_nullable(std::make_shared<DataTypeString>());
    const DataTypePtr bigint = make_nullable(std::make_shared<DataTypeInt64>());
    const DataTypePtr inline_bytes = make_nullable(std::make_shared<DataTypeVarbinary>());
    const auto output_type = make_nullable(std::make_shared<DataTypeStruct>(
            DataTypes {text, bigint, bigint, text, text, inline_bytes},
            Strings {"uri", "offset", "size", "content_type", "checksum", "inline"}));

    for (const auto* name : {"explode_file", "explode_file_outer"}) {
        SCOPED_TRACE(name);
        for (const bool nullable : {false, true}) {
            SCOPED_TRACE(nullable);
            DataTypePtr input_type = std::make_shared<DataTypeFile>();
            if (nullable) input_type = make_nullable(input_type);
            ObjectPool pool;
            DescriptorTblBuilder builder(&pool);
            builder.declare_tuple() << std::make_tuple(input_type, std::string("f"));
            auto* descriptors = builder.build();
            auto* tuple = const_cast<TupleDescriptor*>(descriptors->get_tuple_descriptor(0));
            RuntimeState state;
            state.set_desc_tbl(descriptors);

            TFunction function;
            TFunctionName function_name;
            function_name.__set_function_name(name);
            function.__set_name(function_name);
            function.__set_binary_type(TFunctionBinaryType::BUILTIN);
            function.__set_arg_types({input_type->to_thrift()});
            function.__set_ret_type(output_type->to_thrift());
            function.__set_scalar_fn(TScalarFunction());
            TExprNode call;
            call.__set_node_type(TExprNodeType::FUNCTION_CALL);
            call.__set_type(output_type->to_thrift());
            call.__set_is_nullable(true);
            call.__set_num_children(1);
            call.__set_fn(function);

            TSlotRef slot_ref;
            slot_ref.__set_slot_id(tuple->slots()[0]->id());
            slot_ref.__set_tuple_id(tuple->id());
            TExprNode slot;
            slot.__set_node_type(TExprNodeType::SLOT_REF);
            slot.__set_type(input_type->to_thrift());
            slot.__set_is_nullable(nullable);
            slot.__set_num_children(0);
            slot.__set_slot_ref(slot_ref);
            slot.__set_label("f");
            TExpr tree;
            tree.__set_nodes({call, slot});

            // Real expression preparation resolves the scalar placeholder before the
            // lateral-view operator can use the separately registered table function.
            VExprContextSPtr context;
            auto status = VExpr::create_expr_tree(tree, context);
            ASSERT_TRUE(status.ok()) << status;
            status = context->prepare(&state, RowDescriptor(tuple));
            ASSERT_TRUE(status.ok()) << status;
            auto* prepared = dynamic_cast<VectorizedFnCall*>(context->root().get());
            ASSERT_NE(prepared, nullptr);
            ASSERT_NE(prepared->_function, nullptr);
            EXPECT_TRUE(prepared->_function->get_return_type()->equals(*output_type));

            // Inspect the implementation's inferred signature separately from the FE plan type.
            const auto executable = prepared->_function->prepare(nullptr, Block {}, {}, 0);
            const auto* implementation = dynamic_cast<const IFunction*>(executable.get());
            ASSERT_NE(implementation, nullptr);
            const auto inferred_type = implementation->get_return_type(
                    ColumnsWithTypeAndName {{nullptr, input_type, "f"}});
            ASSERT_TRUE(inferred_type->is_nullable());
            const auto* structure =
                    check_and_get_data_type<DataTypeStruct>(remove_nullable(inferred_type).get());
            ASSERT_NE(structure, nullptr);
            ASSERT_EQ(structure->get_elements().size(), 6);
            EXPECT_EQ(structure->get_element_names(),
                      (Strings {"uri", "offset", "size", "content_type", "checksum", "inline"}));
            const auto& inline_type = structure->get_element(5);
            ASSERT_TRUE(inline_type->is_nullable());
            EXPECT_EQ(remove_nullable(inline_type)->get_primitive_type(), TYPE_VARBINARY);
            EXPECT_TRUE(inferred_type->equals(*output_type));
            status = context->open(&state);
            ASSERT_TRUE(status.ok()) << status;
            context->close();
        }
    }
}

TEST_F(TableFunctionTest, vexplode_outer) {
    init_expr_context(1);
    VExplodeTableFunction explode_outer;
    explode_outer.set_outer();
    explode_outer.set_expr_context(_ctx);

    // explode_outer(Array<Int32>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_INT};
        TestArray vec = {Int32(1), Null(), Int32(2), Int32(3)};
        InputDataSet input_set = {{AnyType {vec}}, {Null()}, {AnyType {TestArray {}}}};

        InputTypeSet output_types = {PrimitiveType::TYPE_INT};
        InputDataSet output_set = {{Int32(1)}, {Null()}, {Int32(2)},
                                   {Int32(3)}, {Null()}, {Null()}};

        check_vec_table_function(&explode_outer, input_types, input_set, output_types, output_set);
    }

    // explode_outer(Array<String>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_VARCHAR};
        TestArray vec = {std::string("abc"), std::string(""), std::string("def")};
        InputDataSet input_set = {{Null()}, {AnyType {TestArray {}}}, {AnyType {vec}}};

        InputTypeSet output_types = {PrimitiveType::TYPE_VARCHAR};
        InputDataSet output_set = {
                {Null()}, {Null()}, {std::string("abc")}, {std::string("")}, {std::string("def")}};

        check_vec_table_function(&explode_outer, input_types, input_set, output_types, output_set);
    }

    // explode_outer(Array<Decimal>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_DECIMALV2};
        TestArray vec = {ut_type::DECIMALV2VALUEFROMDOUBLE(17014116.67),
                         ut_type::DECIMALV2VALUEFROMDOUBLE(-17014116.67)};
        InputDataSet input_set = {{Null()}, {AnyType {TestArray {}}}, {AnyType {vec}}};

        InputTypeSet output_types = {PrimitiveType::TYPE_DECIMALV2};
        InputDataSet output_set = {{Null()},
                                   {Null()},
                                   {ut_type::DECIMALV2VALUEFROMDOUBLE(17014116.67)},
                                   {ut_type::DECIMALV2VALUEFROMDOUBLE(-17014116.67)}};

        check_vec_table_function(&explode_outer, input_types, input_set, output_types, output_set);
    }
}

TEST_F(TableFunctionTest, vexplode_outer_v2) {
    init_expr_context(1);
    VExplodeV2TableFunction explode_outer;
    explode_outer.set_outer();
    explode_outer.set_expr_context(_ctx);

    // explode_outer(Array<Int32>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_INT};
        TestArray vec = {Int32(1), Null(), Int32(2), Int32(3)};
        InputDataSet input_set = {{AnyType {vec}}, {Null()}, {AnyType {TestArray {}}}};

        InputTypeSet output_types = {PrimitiveType::TYPE_INT};

        InputDataSet output_set = {{Int32(1)}, {Null()}, {Int32(2)},
                                   {Int32(3)}, {Null()}, {Null()}};

        check_vec_table_function(&explode_outer, input_types, input_set, output_types, output_set);
    }

    // explode_outer(Array<String>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_VARCHAR};
        TestArray vec = {std::string("abc"), std::string(""), std::string("def")};
        InputDataSet input_set = {{Null()}, {AnyType {TestArray {}}}, {AnyType {vec}}};

        InputTypeSet output_types = {PrimitiveType::TYPE_VARCHAR};

        InputDataSet output_set = {
                {Null()}, {Null()}, {std::string("abc")}, {std::string("")}, {std::string("def")}};

        check_vec_table_function(&explode_outer, input_types, input_set, output_types, output_set);
    }

    // // explode_outer(Array<Decimal>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_DECIMALV2};
        TestArray vec = {ut_type::DECIMALV2VALUEFROMDOUBLE(17014116.67),
                         ut_type::DECIMALV2VALUEFROMDOUBLE(-17014116.67)};
        InputDataSet input_set = {{Null()}, {AnyType {TestArray {}}}, {AnyType {vec}}};

        InputTypeSet output_types = {PrimitiveType::TYPE_DECIMALV2};

        InputDataSet output_set = {{Null()},
                                   {Null()},
                                   {ut_type::DECIMALV2VALUEFROMDOUBLE(17014116.67)},
                                   {ut_type::DECIMALV2VALUEFROMDOUBLE(-17014116.67)}};

        check_vec_table_function(&explode_outer, input_types, input_set, output_types, output_set);
    }
}

TEST_F(TableFunctionTest, vexplode) {
    init_expr_context(1);
    VExplodeTableFunction explode;
    explode.set_expr_context(_ctx);

    // explode(Array<Int32>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_INT};

        TestArray vec = {Int32(1), Null(), Int32(2), Int32(3)};
        InputDataSet input_set = {{AnyType {vec}}, {Null()}, {AnyType {TestArray {}}}};

        InputTypeSet output_types = {PrimitiveType::TYPE_INT};
        InputDataSet output_set = {{Int32(1)}, {Null()}, {Int32(2)}, {Int32(3)}};

        check_vec_table_function(&explode, input_types, input_set, output_types, output_set);
    }

    // explode(Array<String>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_VARCHAR};
        TestArray vec = {std::string("abc"), std::string(""), std::string("def")};
        InputDataSet input_set = {{Null()}, {AnyType {TestArray {}}}, {AnyType {vec}}};

        InputTypeSet output_types = {PrimitiveType::TYPE_VARCHAR};
        InputDataSet output_set = {{std::string("abc")}, {std::string("")}, {std::string("def")}};

        check_vec_table_function(&explode, input_types, input_set, output_types, output_set);
    }
}

TEST_F(TableFunctionTest, vexplode_v2) {
    init_expr_context(1);
    VExplodeV2TableFunction explode;
    explode.set_expr_context(_ctx);

    // explode(Array<Int32>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_INT};

        TestArray vec = {Int32(1), Null(), Int32(2), Int32(3)};
        InputDataSet input_set = {{AnyType {vec}}, {Null()}, {AnyType {TestArray {}}}};

        InputTypeSet output_types = {PrimitiveType::TYPE_INT};
        InputDataSet output_set = {{Int32(1)}, {Null()}, {Int32(2)}, {Int32(3)}};

        check_vec_table_function(&explode, input_types, input_set, output_types, output_set);
    }

    // explode(Array<String>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_VARCHAR};
        TestArray vec = {std::string("abc"), std::string(""), std::string("def")};
        InputDataSet input_set = {{Null()}, {AnyType {TestArray {}}}, {AnyType {vec}}};

        InputTypeSet output_types = {PrimitiveType::TYPE_VARCHAR};

        InputDataSet output_set = {{std::string("abc")}, {std::string("")}, {std::string("def")}};
        check_vec_table_function(&explode, input_types, input_set, output_types, output_set);
    }
}

TEST_F(TableFunctionTest, vexplode_v2_two_param) {
    init_expr_context(2);
    VExplodeV2TableFunction explode;
    explode.set_expr_context(_ctx);
    // explode(Array<String>, Array<String>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_VARCHAR};
        TestArray vec = {std::string("one"), std::string("two"), std::string("three")};
        TestArray vec1 = {std::string("1"), std::string("2"), std::string("3")};
        InputDataSet input_set = {{vec, vec1}};

        InputTypeSet output_types = {PrimitiveType::TYPE_STRUCT, PrimitiveType::TYPE_VARCHAR,
                                     PrimitiveType::TYPE_VARCHAR};

        InputDataSet output_set = {{{TestArray {std::string("one"), std::string("1")}}},
                                   {{TestArray {std::string("two"), std::string("2")}}},
                                   {{TestArray {std::string("three"), std::string("3")}}}};
        check_vec_table_function(&explode, input_types, input_set, output_types, output_set, false);
        check_vec_table_function(&explode, input_types, input_set, output_types, output_set, true);
    }

    // explode(null, Array<String>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_VARCHAR};
        TestArray vec = {std::string("one"), std::string("two"), std::string("three")};
        InputDataSet input_set = {{Null(), vec}};

        InputTypeSet output_types = {PrimitiveType::TYPE_STRUCT, PrimitiveType::TYPE_VARCHAR,
                                     PrimitiveType::TYPE_VARCHAR};

        InputDataSet output_set = {{{TestArray {Null(), std::string("one")}}},
                                   {{TestArray {Null(), std::string("two")}}},
                                   {{TestArray {Null(), std::string("three")}}}};

        check_vec_table_function(&explode, input_types, input_set, output_types, output_set, false);
        check_vec_table_function(&explode, input_types, input_set, output_types, output_set, true);
    }

    // explode(Array<Null>, Array<String>)
    {
        InputTypeSet input_types = {PrimitiveType::TYPE_ARRAY, PrimitiveType::TYPE_VARCHAR};
        TestArray vec = {std::string("one"), std::string("two"), std::string("three")};
        TestArray vec1 = {std::string("1"), Null(), std::string("3")};
        InputDataSet input_set = {{vec, vec1}};

        InputTypeSet output_types = {PrimitiveType::TYPE_STRUCT, PrimitiveType::TYPE_VARCHAR,
                                     PrimitiveType::TYPE_VARCHAR};

        InputDataSet output_set = {{{TestArray {std::string("one"), std::string("1")}}},
                                   {{TestArray {std::string("two"), Null()}}},
                                   {{TestArray {std::string("three"), std::string("3")}}}};

        check_vec_table_function(&explode, input_types, input_set, output_types, output_set, false);
        check_vec_table_function(&explode, input_types, input_set, output_types, output_set, true);
    }
}

TEST_F(TableFunctionTest, vstack) {
    init_expr_context(4);
    VStackTableFunction stack;
    stack.set_expr_context(_ctx);

    {
        InputTypeSet input_types = {ConstedNotnull {PrimitiveType::TYPE_INT},
                                    PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT,
                                    PrimitiveType::TYPE_INT};
        InputDataSet input_set = {{Int32(2), Int32(1), Int32(2), Int32(3)}};

        InputTypeSet output_types = {PrimitiveType::TYPE_STRUCT, PrimitiveType::TYPE_INT,
                                     PrimitiveType::TYPE_INT};
        InputDataSet output_set = {{{TestArray {Int32(1), Int32(2)}}},
                                   {{TestArray {Int32(3), Null()}}}};

        check_vec_table_function(&stack, input_types, input_set, output_types, output_set, false);
        check_vec_table_function(&stack, input_types, input_set, output_types, output_set, true);
    }

    {
        InputTypeSet input_types = {
                ConstedNotnull {PrimitiveType::TYPE_INT}, ConstedNotnull {PrimitiveType::TYPE_INT},
                ConstedNotnull {PrimitiveType::TYPE_INT}, ConstedNotnull {PrimitiveType::TYPE_INT}};
        InputDataSet input_set = {{Int32(2), Int32(1), Int32(2), Int32(3)},
                                  {Int32(2), Int32(1), Int32(2), Int32(3)}};

        InputTypeSet output_types = {PrimitiveType::TYPE_STRUCT, PrimitiveType::TYPE_INT,
                                     PrimitiveType::TYPE_INT};
        InputDataSet output_set = {{{TestArray {Int32(1), Int32(2)}}},
                                   {{TestArray {Int32(3), Null()}}},
                                   {{TestArray {Int32(1), Int32(2)}}},
                                   {{TestArray {Int32(3), Null()}}}};

        check_vec_table_function(&stack, input_types, input_set, output_types, output_set, false);
        check_vec_table_function(&stack, input_types, input_set, output_types, output_set, true);
    }

    {
        InputTypeSet input_types = {ConstedNotnull {PrimitiveType::TYPE_INT},
                                    PrimitiveType::TYPE_INT, PrimitiveType::TYPE_INT,
                                    PrimitiveType::TYPE_INT};
        InputDataSet input_set = {{Int32(4), Int32(1), Null(), Int32(3)}};

        InputTypeSet output_types = {PrimitiveType::TYPE_INT};
        InputDataSet output_set = {{Int32(1)}, {Null()}, {Int32(3)}, {Null()}};

        check_vec_table_function(&stack, input_types, input_set, output_types, output_set, false);
        check_vec_table_function(&stack, input_types, input_set, output_types, output_set, true);
    }
}

TEST_F(TableFunctionTest, vexplode_numbers) {
    init_expr_context(1);
    VExplodeNumbersTableFunction tfn;
    tfn.set_expr_context(_ctx);

    {
        InputTypeSet input_types = {PrimitiveType::TYPE_INT};
        InputDataSet input_set = {{Int32(2)}, {Int32(3)}, {Null()}, {Int32(0)}, {Int32(-2)}};

        InputTypeSet output_types = {PrimitiveType::TYPE_INT};
        InputDataSet output_set = {{Int32(0)}, {Int32(1)}, {Int32(0)}, {Int32(1)}, {Int32(2)}};

        check_vec_table_function(&tfn, input_types, input_set, output_types, output_set);
    }
}

// ---------------------------------------------------------------------------
// Direct-API helpers for json_each / json_each_text tests.
// The test framework's check_vec_table_function does not properly support
// TYPE_STRUCT output (insert_cell always expects ColumnNullable wrapping the
// struct column), so we drive the table function API directly.
// ---------------------------------------------------------------------------

// Build a one-column JSONB input block.  An empty string means SQL NULL.
static std::unique_ptr<Block> build_jsonb_input_block(const std::vector<std::string>& json_rows) {
    auto str_col = ColumnString::create();
    auto null_col = ColumnUInt8::create();
    for (const auto& json : json_rows) {
        if (json.empty()) {
            str_col->insert_default();
            null_col->insert_value(1);
        } else {
            JsonbWriter writer;
            if (JsonbParser::parse(json.c_str(), json.size(), writer).ok()) {
                str_col->insert_data(writer.getOutput()->getBuffer(),
                                     writer.getOutput()->getSize());
                null_col->insert_value(0);
            } else {
                str_col->insert_default();
                null_col->insert_value(1);
            }
        }
    }
    auto col = ColumnNullable::create(std::move(str_col), std::move(null_col));
    auto block = Block::create_unique();
    block->insert({std::move(col),
                   make_nullable(DataTypeFactory::instance().create_data_type(
                           doris::PrimitiveType::TYPE_JSONB, false)),
                   "jval"});
    return block;
}

// Run the given table function over all rows in block.
// Returns list of (key, value) pairs where value == "__NULL__" means SQL NULL.
// val_is_jsonb controls whether the value column is decoded as JSONB→JSON text or plain text.
static std::vector<std::pair<std::string, std::string>> run_json_each_fn(TableFunction* fn,
                                                                         Block* block,
                                                                         bool val_is_jsonb) {
    // Output type: Nullable(Struct(Nullable(VARCHAR key), Nullable(VARCHAR/JSONB value)))
    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            val_is_jsonb ? doris::PrimitiveType::TYPE_JSONB : doris::PrimitiveType::TYPE_VARCHAR,
            false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    auto out_col = struct_dt->create_column();
    fn->set_nullable();

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);
    EXPECT_TRUE(fn->process_init(block, &rs).ok());

    for (size_t row = 0; row < block->rows(); ++row) {
        fn->process_row(row);
        if (!fn->current_empty()) {
            do {
                fn->get_value(out_col, 1);
            } while (!fn->eos());
        }
    }
    fn->process_close();

    std::vector<std::pair<std::string, std::string>> result;
    const auto& nullable_out = assert_cast<const ColumnNullable&>(*out_col);
    const auto& struct_col = assert_cast<const ColumnStruct&>(nullable_out.get_nested_column());
    const auto& key_col = assert_cast<const ColumnNullable&>(struct_col.get_column(0));
    const auto& val_col = assert_cast<const ColumnNullable&>(struct_col.get_column(1));

    for (size_t i = 0; i < struct_col.size(); ++i) {
        if (nullable_out.is_null_at(i)) {
            result.emplace_back("__NULL_ROW__", "__NULL_ROW__");
            continue;
        }
        std::string key;
        if (!key_col.is_null_at(i)) {
            StringRef sr = key_col.get_nested_column().get_data_at(i);
            key.assign(sr.data, sr.size);
        }
        std::string val;
        if (val_col.is_null_at(i)) {
            val = "__NULL__";
        } else {
            StringRef sr = val_col.get_nested_column().get_data_at(i);
            if (val_is_jsonb) {
                // JSONB binary → JSON text for comparison
                const JsonbDocument* doc = nullptr;
                if (JsonbDocument::checkAndCreateDocument(sr.data, sr.size, &doc).ok() && doc &&
                    doc->getValue()) {
                    JsonbToJson converter;
                    val = converter.to_json_string(doc->getValue());
                } else {
                    val = "__BAD_JSONB__";
                }
            } else {
                val.assign(sr.data, sr.size);
            }
        }
        result.emplace_back(std::move(key), std::move(val));
    }
    return result;
}

TEST_F(TableFunctionTest, vjson_each) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);

    // basic: string and numeric values; JSONB value column shows JSON text with quotes
    {
        auto block = build_jsonb_input_block({{R"({"a":"foo","b":123})"}});
        auto rows = run_json_each_fn(&fn, block.get(), true);
        ASSERT_EQ(2u, rows.size());
        EXPECT_EQ("a", rows[0].first);
        EXPECT_EQ("\"foo\"", rows[0].second); // JSONB string → JSON text includes quotes
        EXPECT_EQ("b", rows[1].first);
        EXPECT_EQ("123", rows[1].second);
    }

    // JSON null value → SQL NULL
    {
        auto block = build_jsonb_input_block({{R"({"x":null})"}});
        auto rows = run_json_each_fn(&fn, block.get(), true);
        ASSERT_EQ(1u, rows.size());
        EXPECT_EQ("x", rows[0].first);
        EXPECT_EQ("__NULL__", rows[0].second);
    }

    // boolean and negative int
    {
        auto block = build_jsonb_input_block({{R"({"flag":true,"neg":-1})"}});
        auto rows = run_json_each_fn(&fn, block.get(), true);
        ASSERT_EQ(2u, rows.size());
        bool ok_flag = false, ok_neg = false;
        for (auto& kv : rows) {
            if (kv.first == "flag") {
                EXPECT_EQ("true", kv.second);
                ok_flag = true;
            }
            if (kv.first == "neg") {
                EXPECT_EQ("-1", kv.second);
                ok_neg = true;
            }
        }
        EXPECT_TRUE(ok_flag) << "key 'flag' not found";
        EXPECT_TRUE(ok_neg) << "key 'neg' not found";
    }

    // SQL NULL input → 0 rows
    {
        auto block = build_jsonb_input_block({{""}}); // empty string → SQL NULL
        auto rows = run_json_each_fn(&fn, block.get(), true);
        EXPECT_EQ(0u, rows.size());
    }

    // empty object → 0 rows
    {
        auto block = build_jsonb_input_block({{"{}"}});
        auto rows = run_json_each_fn(&fn, block.get(), true);
        EXPECT_EQ(0u, rows.size());
    }

    // non-object input → 0 rows
    {
        auto block = build_jsonb_input_block({{"[1,2,3]"}});
        auto rows = run_json_each_fn(&fn, block.get(), true);
        EXPECT_EQ(0u, rows.size());
    }
}

TEST_F(TableFunctionTest, vjson_each_text) {
    init_expr_context(1);
    VJsonEachTextTableFn fn;
    fn.set_expr_context(_ctx);

    // basic: strings unquoted (text mode), numbers as plain text
    {
        auto block = build_jsonb_input_block({{R"({"a":"foo","b":123})"}});
        auto rows = run_json_each_fn(&fn, block.get(), false);
        ASSERT_EQ(2u, rows.size());
        EXPECT_EQ("a", rows[0].first);
        EXPECT_EQ("foo", rows[0].second); // string unquoted in text mode
        EXPECT_EQ("b", rows[1].first);
        EXPECT_EQ("123", rows[1].second);
    }

    // booleans
    {
        auto block = build_jsonb_input_block({{R"({"t":true,"f":false})"}});
        auto rows = run_json_each_fn(&fn, block.get(), false);
        ASSERT_EQ(2u, rows.size());
        bool ok_t = false, ok_f = false;
        for (auto& kv : rows) {
            if (kv.first == "t") {
                EXPECT_EQ("true", kv.second);
                ok_t = true;
            }
            if (kv.first == "f") {
                EXPECT_EQ("false", kv.second);
                ok_f = true;
            }
        }
        EXPECT_TRUE(ok_t) << "key 't' not found";
        EXPECT_TRUE(ok_f) << "key 'f' not found";
    }

    // JSON null → SQL NULL
    {
        auto block = build_jsonb_input_block({{R"({"x":null})"}});
        auto rows = run_json_each_fn(&fn, block.get(), false);
        ASSERT_EQ(1u, rows.size());
        EXPECT_EQ("x", rows[0].first);
        EXPECT_EQ("__NULL__", rows[0].second);
    }

    // SQL NULL input → 0 rows
    {
        auto block = build_jsonb_input_block({{""}});
        auto rows = run_json_each_fn(&fn, block.get(), false);
        EXPECT_EQ(0u, rows.size());
    }

    // empty object → 0 rows
    {
        auto block = build_jsonb_input_block({{"{}"}});
        auto rows = run_json_each_fn(&fn, block.get(), false);
        EXPECT_EQ(0u, rows.size());
    }
}
TEST_F(TableFunctionTest, vjson_each_get_same_many_values) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);
    fn.set_nullable();

    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(
            DataTypeFactory::instance().create_data_type(doris::PrimitiveType::TYPE_JSONB, false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    // Case 1: normal object — get_same_many_values replicates the entry at _cur_offset.
    // Simulates a non-last table function being asked to copy its current value 3 times
    // to match 3 rows emitted by the driving (last) function in the same pass.
    {
        auto block = build_jsonb_input_block({{R"({"k0":"v0","k1":"v1"})"}});
        ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
        fn.process_row(0);
        ASSERT_FALSE(fn.current_empty());

        auto out_col = struct_dt->create_column();
        fn.get_same_many_values(out_col, 3);

        const auto& nullable_out = assert_cast<const ColumnNullable&>(*out_col);
        ASSERT_EQ(3u, nullable_out.size());
        const auto& struct_col = assert_cast<const ColumnStruct&>(nullable_out.get_nested_column());
        const auto& key_col = assert_cast<const ColumnNullable&>(struct_col.get_column(0));
        // All 3 output rows should carry the entry at _cur_offset=0 ("k0")
        for (size_t i = 0; i < 3; ++i) {
            EXPECT_FALSE(nullable_out.is_null_at(i));
            ASSERT_FALSE(key_col.is_null_at(i));
            StringRef k = key_col.get_nested_column().get_data_at(i);
            EXPECT_EQ("k0", std::string(k.data, k.size));
        }
        fn.process_close();
    }

    // Case 2: SQL NULL input — current_empty() is true → insert_many_defaults.
    {
        auto block = build_jsonb_input_block({{""}}); // empty string → SQL NULL
        ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
        fn.process_row(0);
        ASSERT_TRUE(fn.current_empty());

        auto out_col = struct_dt->create_column();
        fn.get_same_many_values(out_col, 2);

        ASSERT_EQ(2u, out_col->size());
        const auto& nullable_out = assert_cast<const ColumnNullable&>(*out_col);
        EXPECT_TRUE(nullable_out.is_null_at(0));
        EXPECT_TRUE(nullable_out.is_null_at(1));
        fn.process_close();
    }
}

TEST_F(TableFunctionTest, vjson_each_outer) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);

    // set_outer() correctly sets the is_outer flag
    EXPECT_FALSE(fn.is_outer());
    fn.set_outer();
    EXPECT_TRUE(fn.is_outer());

    // Normal object: outer flag does not affect KV expansion
    {
        auto block = build_jsonb_input_block({{R"({"a":"foo","b":123})"}});
        auto rows = run_json_each_fn(&fn, block.get(), true);
        ASSERT_EQ(2u, rows.size());
        EXPECT_EQ("a", rows[0].first);
        EXPECT_EQ("\"foo\"", rows[0].second);
        EXPECT_EQ("b", rows[1].first);
        EXPECT_EQ("123", rows[1].second);
    }

    // For NULL / empty-object / non-object inputs: current_empty() is true.
    // The operator calls get_value() unconditionally when is_outer() — verify that
    // get_value() inserts exactly one default (NULL) struct row in each case.
    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(
            DataTypeFactory::instance().create_data_type(doris::PrimitiveType::TYPE_JSONB, false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    for (const char* input : {"", "{}", "[1,2,3]"}) {
        auto block = build_jsonb_input_block({{input}});
        ASSERT_TRUE(fn.process_init(block.get(), &rs).ok()) << "input: " << input;
        fn.process_row(0);
        EXPECT_TRUE(fn.current_empty()) << "input: " << input;

        auto out_col = struct_dt->create_column();
        fn.get_value(out_col, 1);
        ASSERT_EQ(1u, out_col->size()) << "input: " << input;
        EXPECT_TRUE(out_col->is_null_at(0)) << "input: " << input;
        fn.process_close();
    }
}

TEST_F(TableFunctionTest, vjson_each_text_outer) {
    init_expr_context(1);
    VJsonEachTextTableFn fn;
    fn.set_expr_context(_ctx);

    EXPECT_FALSE(fn.is_outer());
    fn.set_outer();
    EXPECT_TRUE(fn.is_outer());

    // Normal object: text mode (strings unquoted), outer flag does not affect expansion
    {
        auto block = build_jsonb_input_block({{R"({"a":"foo","b":123})"}});
        auto rows = run_json_each_fn(&fn, block.get(), false);
        ASSERT_EQ(2u, rows.size());
        EXPECT_EQ("a", rows[0].first);
        EXPECT_EQ("foo", rows[0].second);
        EXPECT_EQ("b", rows[1].first);
        EXPECT_EQ("123", rows[1].second);
    }

    // NULL / empty-object / non-object → current_empty(), get_value() inserts one default row
    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    for (const char* input : {"", "{}", "[1,2,3]"}) {
        auto block = build_jsonb_input_block({{input}});
        ASSERT_TRUE(fn.process_init(block.get(), &rs).ok()) << "input: " << input;
        fn.process_row(0);
        EXPECT_TRUE(fn.current_empty()) << "input: " << input;

        auto out_col = struct_dt->create_column();
        fn.get_value(out_col, 1);
        ASSERT_EQ(1u, out_col->size()) << "input: " << input;
        EXPECT_TRUE(out_col->is_null_at(0)) << "input: " << input;
        fn.process_close();
    }
}

// Helper: build a one-column JSONB block with raw bytes, bypassing JSON parse.
static std::unique_ptr<Block> build_raw_jsonb_block(
        const std::vector<std::pair<std::string, bool>>& entries) {
    auto str_col = ColumnString::create();
    auto null_col = ColumnUInt8::create();
    for (const auto& [data, is_null] : entries) {
        if (is_null) {
            str_col->insert_default();
            null_col->insert_value(1);
        } else {
            str_col->insert_data(data.data(), data.size());
            null_col->insert_value(0);
        }
    }
    auto col = ColumnNullable::create(std::move(str_col), std::move(null_col));
    auto block = Block::create_unique();
    block->insert({std::move(col),
                   make_nullable(DataTypeFactory::instance().create_data_type(
                           doris::PrimitiveType::TYPE_JSONB, false)),
                   "jval"});
    return block;
}

// Corrupt JSONB binary input — hits checkAndCreateDocument failure branch in process_row.
TEST_F(TableFunctionTest, vjson_each_corrupt_jsonb_binary) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);
    fn.set_nullable();

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    // Garbage bytes marked as non-null — checkAndCreateDocument should fail,
    // process_row should leave _cur_size=0 (current_empty() == true).
    std::string garbage = "\xDE\xAD\xBE\xEF";
    auto block = build_raw_jsonb_block({{garbage, false}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);

    // Directly verify internal state via BE_TEST-exposed members
    EXPECT_TRUE(fn.current_empty());
    EXPECT_TRUE(!fn.test_kv_pairs_first());
    EXPECT_TRUE(!fn.test_kv_pairs_second());

    fn.process_close();
}

// Corrupt JSONB + outer mode → get_value should insert exactly one default (NULL) row.
TEST_F(TableFunctionTest, vjson_each_corrupt_jsonb_outer) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);
    fn.set_outer();
    fn.set_nullable();

    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(
            DataTypeFactory::instance().create_data_type(doris::PrimitiveType::TYPE_JSONB, false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    std::string garbage = "\x00\x01\x02\x03";
    auto block = build_raw_jsonb_block({{garbage, false}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    EXPECT_TRUE(fn.current_empty());

    auto out_col = struct_dt->create_column();
    fn.get_value(out_col, 1);
    ASSERT_EQ(1U, out_col->size());
    EXPECT_TRUE(out_col->is_null_at(0)); // outer: one default NULL row

    fn.process_close();
}

// Corrupt JSONB in json_each_text mode — same behaviour.
TEST_F(TableFunctionTest, vjson_each_text_corrupt_jsonb_binary) {
    init_expr_context(1);
    VJsonEachTextTableFn fn;
    fn.set_expr_context(_ctx);
    fn.set_nullable();

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    std::string garbage = "\xFF\xFE\xFD";
    auto block = build_raw_jsonb_block({{garbage, false}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);

    EXPECT_TRUE(fn.current_empty());
    EXPECT_TRUE(!fn.test_kv_pairs_first());
    EXPECT_TRUE(!fn.test_kv_pairs_second());

    fn.process_close();
}

// Corrupt JSONB in json_each_text_outer mode should still emit one default row.
TEST_F(TableFunctionTest, vjson_each_text_corrupt_jsonb_outer) {
    init_expr_context(1);
    VJsonEachTextTableFn fn;
    fn.set_expr_context(_ctx);
    fn.set_outer();
    fn.set_nullable();

    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    std::string garbage = "\xFA\xFB\xFC";
    auto block = build_raw_jsonb_block({{garbage, false}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    EXPECT_TRUE(fn.current_empty());

    auto out_col = struct_dt->create_column();
    fn.get_value(out_col, 1);
    ASSERT_EQ(1U, out_col->size());
    EXPECT_TRUE(out_col->is_null_at(0));

    fn.process_close();
}

// get_same_many_values at non-zero offset — verify it copies current offset entry,
// not the first entry.
TEST_F(TableFunctionTest, vjson_each_get_same_many_values_nonzero_offset) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);
    fn.set_nullable();

    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(
            DataTypeFactory::instance().create_data_type(doris::PrimitiveType::TYPE_JSONB, false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    // Object with 3 keys: k0, k1, k2
    auto block = build_jsonb_input_block({{R"({"k0":"v0","k1":"v1","k2":"v2"})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    ASSERT_FALSE(fn.current_empty());

    // Consume the first entry via get_value(max_step=1) to advance _cur_offset to 1
    {
        auto tmp_col = struct_dt->create_column();
        int step = fn.get_value(tmp_col, 1);
        EXPECT_EQ(1, step);
        EXPECT_FALSE(fn.eos());
    }

    // Now _cur_offset == 1. get_same_many_values should replicate entry at offset 1 ("k1").
    auto out_col = struct_dt->create_column();
    fn.get_same_many_values(out_col, 3);

    const auto& nullable_out = assert_cast<const ColumnNullable&>(*out_col);
    ASSERT_EQ(3U, nullable_out.size());
    const auto& struct_col = assert_cast<const ColumnStruct&>(nullable_out.get_nested_column());
    const auto& key_col = assert_cast<const ColumnNullable&>(struct_col.get_column(0));
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_FALSE(nullable_out.is_null_at(i));
        ASSERT_FALSE(key_col.is_null_at(i));
        StringRef k = key_col.get_nested_column().get_data_at(i);
        EXPECT_EQ("k1", std::string(k.data, k.size))
                << "Expected entry at offset 1, got '" << std::string(k.data, k.size) << "'";
    }
    fn.process_close();
}

// Same test for json_each_text mode.
TEST_F(TableFunctionTest, vjson_each_text_get_same_many_values_nonzero_offset) {
    init_expr_context(1);
    VJsonEachTextTableFn fn;
    fn.set_expr_context(_ctx);
    fn.set_nullable();

    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    auto block = build_jsonb_input_block({{R"({"a":"A","b":"B","c":"C"})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    ASSERT_FALSE(fn.current_empty());

    // Advance offset past first entry
    {
        auto tmp_col = struct_dt->create_column();
        fn.get_value(tmp_col, 1);
    }

    auto out_col = struct_dt->create_column();
    fn.get_same_many_values(out_col, 2);

    const auto& nullable_out = assert_cast<const ColumnNullable&>(*out_col);
    ASSERT_EQ(2U, nullable_out.size());
    const auto& struct_col = assert_cast<const ColumnStruct&>(nullable_out.get_nested_column());
    const auto& key_col = assert_cast<const ColumnNullable&>(struct_col.get_column(0));
    const auto& val_col = assert_cast<const ColumnNullable&>(struct_col.get_column(1));
    for (size_t i = 0; i < 2; ++i) {
        StringRef k = key_col.get_nested_column().get_data_at(i);
        EXPECT_EQ("b", std::string(k.data, k.size)); // offset 1 = "b"
        StringRef v = val_col.get_nested_column().get_data_at(i);
        EXPECT_EQ("B", std::string(v.data, v.size)); // text mode: unquoted
    }
    fn.process_close();
}

// process_close — directly verify private members are reset.
TEST_F(TableFunctionTest, vjson_each_process_close_internal_state) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    auto block = build_jsonb_input_block({{R"({"a":1,"b":2})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);

    // Before close: members should be populated
    EXPECT_TRUE(fn.test_json_column());
    EXPECT_TRUE(fn.test_kv_pairs_first());
    EXPECT_TRUE(fn.test_kv_pairs_second());
    EXPECT_FALSE(fn.current_empty());

    fn.process_close();

    // After close: all pointers null, _cur_size reset
    EXPECT_TRUE(!fn.test_json_column());
    EXPECT_TRUE(!fn.test_kv_pairs_first());
    EXPECT_TRUE(!fn.test_kv_pairs_second());
    EXPECT_TRUE(fn.current_empty());
}

// process_row with _is_const — second call should skip re-parsing when _cur_size > 0.
// Verify by inspecting _kv_pairs: they should remain from the first call.
TEST_F(TableFunctionTest, vjson_each_process_row_const_column) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    // Build a const column (ColumnConst wrapping a single JSONB value)
    JsonbWriter writer;
    const std::string json_const_obj = R"({"x":10,"y":20})";
    ASSERT_TRUE(JsonbParser::parse(json_const_obj.data(), json_const_obj.size(), writer).ok());
    auto inner_str_col = ColumnString::create();
    auto inner_null_col = ColumnUInt8::create();
    inner_str_col->insert_data(writer.getOutput()->getBuffer(), writer.getOutput()->getSize());
    inner_null_col->insert_value(0);
    auto inner_nullable =
            ColumnNullable::create(std::move(inner_str_col), std::move(inner_null_col));
    // Wrap as ColumnConst with 3 logical rows
    auto const_col = ColumnConst::create(std::move(inner_nullable), 3);

    auto block = Block::create_unique();
    block->insert({std::move(const_col),
                   make_nullable(DataTypeFactory::instance().create_data_type(
                           doris::PrimitiveType::TYPE_JSONB, false)),
                   "jval"});

    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());

    // First process_row: parses and populates _kv_pairs
    fn.process_row(0);
    ASSERT_FALSE(fn.current_empty());
    auto* kv_first_ptr = fn.test_kv_pairs_first().get();
    ASSERT_NE(nullptr, kv_first_ptr);

    // Reset offset to simulate next iteration (the operator resets between rows)
    fn.reset();

    // Second process_row on a different logical row: should skip reparsing (_is_const && _cur_size>0)
    fn.process_row(1);
    EXPECT_FALSE(fn.current_empty());
    // _kv_pairs.first pointer should be identical — no re-allocation
    EXPECT_EQ(kv_first_ptr, fn.test_kv_pairs_first().get());

    fn.process_close();
}

TEST_F(TableFunctionTest, vjson_each_process_row_const_empty_object_column) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    JsonbWriter writer;
    const std::string json_empty_obj = R"({})";
    ASSERT_TRUE(JsonbParser::parse(json_empty_obj.data(), json_empty_obj.size(), writer).ok());
    auto inner_str_col = ColumnString::create();
    auto inner_null_col = ColumnUInt8::create();
    inner_str_col->insert_data(writer.getOutput()->getBuffer(), writer.getOutput()->getSize());
    inner_null_col->insert_value(0);
    auto inner_nullable =
            ColumnNullable::create(std::move(inner_str_col), std::move(inner_null_col));
    auto const_col = ColumnConst::create(std::move(inner_nullable), 2);

    auto block = Block::create_unique();
    block->insert({std::move(const_col),
                   make_nullable(DataTypeFactory::instance().create_data_type(
                           doris::PrimitiveType::TYPE_JSONB, false)),
                   "jval"});

    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());

    fn.process_row(0);
    EXPECT_TRUE(fn.current_empty());
    EXPECT_TRUE(!fn.test_kv_pairs_first());
    EXPECT_TRUE(!fn.test_kv_pairs_second());

    fn.reset();
    fn.process_row(1);
    EXPECT_TRUE(fn.current_empty());
    EXPECT_TRUE(!fn.test_kv_pairs_first());
    EXPECT_TRUE(!fn.test_kv_pairs_second());

    fn.process_close();
}

// get_value on current_empty — inserts exactly one default and returns 1.
TEST_F(TableFunctionTest, vjson_each_get_value_current_empty) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);
    fn.set_nullable();

    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(
            DataTypeFactory::instance().create_data_type(doris::PrimitiveType::TYPE_JSONB, false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    // Empty object → current_empty
    auto block = build_jsonb_input_block({{"{}"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    EXPECT_TRUE(fn.current_empty());

    auto out_col = struct_dt->create_column();
    int step = fn.get_value(out_col, 5); // max_step ignored when empty
    EXPECT_EQ(1, step);
    ASSERT_EQ(1U, out_col->size());
    EXPECT_TRUE(out_col->is_null_at(0)); // default row is NULL struct
    EXPECT_TRUE(fn.eos());

    fn.process_close();
}

// get_value with max_step > _cur_size — clamped to actual size.
TEST_F(TableFunctionTest, vjson_each_get_value_max_step_clamped) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);
    fn.set_nullable();

    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(
            DataTypeFactory::instance().create_data_type(doris::PrimitiveType::TYPE_JSONB, false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    auto block = build_jsonb_input_block({{R"({"a":1,"b":2})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    ASSERT_FALSE(fn.current_empty());

    auto out_col = struct_dt->create_column();
    int step = fn.get_value(out_col, 100); // request 100, only 2 available
    EXPECT_EQ(2, step);
    ASSERT_EQ(2U, out_col->size());
    EXPECT_TRUE(fn.eos());

    fn.process_close();
}

TEST_F(TableFunctionTest, vjson_each_get_value_zero_max_step) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);
    fn.set_nullable();

    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(
            DataTypeFactory::instance().create_data_type(doris::PrimitiveType::TYPE_JSONB, false));
    DataTypePtr struct_dt =
            make_nullable(std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt}));

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    auto block = build_jsonb_input_block({{R"({"a":1,"b":2})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    ASSERT_FALSE(fn.current_empty());

    auto out_col = struct_dt->create_column();
    int step = fn.get_value(out_col, 0);
    EXPECT_EQ(0, step);
    EXPECT_EQ(0U, out_col->size());
    EXPECT_FALSE(fn.eos());

    fn.process_close();
}

// Verify _kv_pairs content directly after process_row (json_each mode) —
// value column should contain JSONB binary, not JSON text.
TEST_F(TableFunctionTest, vjson_each_kv_pairs_jsonb_binary) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    auto block = build_jsonb_input_block({{R"({"k":"hello"})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    ASSERT_FALSE(fn.current_empty());

    // Inspect key column
    const auto& key_col = assert_cast<const ColumnNullable&>(*fn.test_kv_pairs_first());
    ASSERT_EQ(1U, key_col.size());
    ASSERT_FALSE(key_col.is_null_at(0));
    StringRef key = key_col.get_nested_column().get_data_at(0);
    EXPECT_EQ("k", std::string(key.data, key.size));

    // Inspect value column — should be valid JSONB binary, not plain text
    const auto& val_col = assert_cast<const ColumnNullable&>(*fn.test_kv_pairs_second());
    ASSERT_EQ(1U, val_col.size());
    ASSERT_FALSE(val_col.is_null_at(0));
    StringRef val_raw = val_col.get_nested_column().get_data_at(0);
    // Verify it's valid JSONB by parsing it back
    const JsonbDocument* doc = nullptr;
    ASSERT_TRUE(JsonbDocument::checkAndCreateDocument(val_raw.data, val_raw.size, &doc).ok());
    ASSERT_NE(nullptr, doc);
    ASSERT_NE(nullptr, doc->getValue());
    EXPECT_TRUE(doc->getValue()->isString());

    fn.process_close();
}

// Verify _kv_pairs content directly after process_row (json_each_text mode) —
// string values should be raw blob content (unquoted), not JSONB binary.
TEST_F(TableFunctionTest, vjson_each_text_kv_pairs_plain_text) {
    init_expr_context(1);
    VJsonEachTextTableFn fn;
    fn.set_expr_context(_ctx);

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    auto block = build_jsonb_input_block({{R"({"k":"hello","n":42})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    ASSERT_FALSE(fn.current_empty());

    const auto& val_col = assert_cast<const ColumnNullable&>(*fn.test_kv_pairs_second());
    ASSERT_EQ(2U, val_col.size());

    // Find the entries (order depends on JSONB iteration)
    std::map<std::string, std::string> kv;
    const auto& key_col = assert_cast<const ColumnNullable&>(*fn.test_kv_pairs_first());
    for (size_t i = 0; i < 2; ++i) {
        StringRef kr = key_col.get_nested_column().get_data_at(i);
        StringRef vr = val_col.get_nested_column().get_data_at(i);
        kv[std::string(kr.data, kr.size)] = std::string(vr.data, vr.size);
    }
    // Text mode: string "hello" unquoted, number "42" as plain text
    EXPECT_EQ("hello", kv["k"]);
    EXPECT_EQ("42", kv["n"]);

    fn.process_close();
}

// Verify _kv_pairs for JSON null value — should produce SQL NULL (is_null_at == true).
TEST_F(TableFunctionTest, vjson_each_kv_pairs_null_value) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    auto block = build_jsonb_input_block({{R"({"k":null})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    ASSERT_FALSE(fn.current_empty());

    const auto& val_col = assert_cast<const ColumnNullable&>(*fn.test_kv_pairs_second());
    ASSERT_EQ(1U, val_col.size());
    EXPECT_TRUE(val_col.is_null_at(0)); // JSON null → SQL NULL via insert_default

    fn.process_close();
}

// forward() and eos() interaction — test the base class forward logic
// through the json_each function.
TEST_F(TableFunctionTest, vjson_each_forward_eos) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    auto block = build_jsonb_input_block({{R"({"a":1,"b":2})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);
    ASSERT_FALSE(fn.current_empty());

    EXPECT_FALSE(fn.eos());
    fn.forward(1); // offset 0 → 1
    EXPECT_FALSE(fn.eos());
    fn.forward(1); // offset 1 → 2, == _cur_size → eos
    EXPECT_TRUE(fn.eos());

    fn.process_close();
}

// Non-nullable get_value path (without set_nullable) — struct_col directly, no ColumnNullable wrapper.
TEST_F(TableFunctionTest, vjson_each_get_value_non_nullable) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);
    // Intentionally NOT calling fn.set_nullable()

    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(
            DataTypeFactory::instance().create_data_type(doris::PrimitiveType::TYPE_JSONB, false));
    // Non-nullable struct type — no wrapping Nullable
    DataTypePtr struct_dt = std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt});

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    auto block = build_jsonb_input_block({{R"({"a":1})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);

    auto out_col = struct_dt->create_column();
    int step = fn.get_value(out_col, 10);
    EXPECT_EQ(1, step);
    ASSERT_EQ(1U, out_col->size());

    // Directly a ColumnStruct, not wrapped in ColumnNullable
    const auto& struct_col = assert_cast<const ColumnStruct&>(*out_col);
    const auto& key_col = assert_cast<const ColumnNullable&>(struct_col.get_column(0));
    StringRef k = key_col.get_nested_column().get_data_at(0);
    EXPECT_EQ("a", std::string(k.data, k.size));

    fn.process_close();
}

// Non-nullable get_same_many_values path.
TEST_F(TableFunctionTest, vjson_each_get_same_many_values_non_nullable) {
    init_expr_context(1);
    VJsonEachTableFn fn;
    fn.set_expr_context(_ctx);
    // NOT calling fn.set_nullable()

    DataTypePtr key_dt = make_nullable(DataTypeFactory::instance().create_data_type(
            doris::PrimitiveType::TYPE_VARCHAR, false));
    DataTypePtr val_dt = make_nullable(
            DataTypeFactory::instance().create_data_type(doris::PrimitiveType::TYPE_JSONB, false));
    DataTypePtr struct_dt = std::make_shared<DataTypeStruct>(DataTypes {key_dt, val_dt});

    TQueryOptions q_opts;
    TQueryGlobals q_globals;
    RuntimeState rs(q_opts, q_globals);

    auto block = build_jsonb_input_block({{R"({"x":1})"}});
    ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
    fn.process_row(0);

    auto out_col = struct_dt->create_column();
    fn.get_same_many_values(out_col, 2);
    ASSERT_EQ(2U, out_col->size());

    const auto& struct_col = assert_cast<const ColumnStruct&>(*out_col);
    const auto& key_col = assert_cast<const ColumnNullable&>(struct_col.get_column(0));
    for (size_t i = 0; i < 2; ++i) {
        StringRef k = key_col.get_nested_column().get_data_at(i);
        EXPECT_EQ("x", std::string(k.data, k.size));
    }

    fn.process_close();
}

// Regression test for a BE core crash when exploding a bitmap whose cardinality
// exceeds INT_MAX. VExplodeBitmapTableFunction::get_value used to compute the
// batch size as `std::min(max_step, (int)(_cur_size - _cur_offset))`. Both
// `_cur_size` (the bitmap cardinality) and `_cur_offset` are int64_t, so when
// the cardinality is above INT_MAX the C-style `(int)` cast overflows to a
// NEGATIVE value, which is then fed into `target->resize(origin_size + max_step)`
// and underflows -> crash. The overflow happens on the FIRST get_value call
// (_cur_offset == 0), before any element is materialized, so we only need a
// bitmap whose *cardinality* exceeds INT_MAX -- built cheaply here from a
// Roaring range (a few KB, microseconds), not billions of individual inserts.
TEST_F(TableFunctionTest, vexplode_bitmap_cardinality_exceeds_int_max) {
    auto check = [&]<PrimitiveType type>() {
        using T = typename PrimitiveTypeTraits<type>::CppType;
        // Build a bitmap holding [0, 3'000'000'000) via a Roaring range. All values
        // are < 2^32 so a plain 32-bit Roaring suffices; the range is stored as run
        // containers (a few KB). Cardinality 3e9 > INT_MAX (2^31 - 1). Serialize to
        // the Doris BITMAP wire format and deserialize into a BitmapValue, since
        // BitmapValue has no public addRange.
        roaring::Roaring inner;
        inner.addRange(0, 3000000000ULL); // [0, 3e9)
        detail::Roaring64Map r64(inner);
        const int serialize_version = config::bitmap_serialize_version;
        const size_t nbytes = r64.getSizeInBytes(serialize_version);
        std::string buffer;
        buffer.resize(nbytes);
        r64.write(buffer.data(), serialize_version);
        BitmapValue bv(buffer.data());
        // Fail fast if the cheap build path did not actually exceed INT_MAX.
        ASSERT_GT(bv.cardinality(), static_cast<uint64_t>(std::numeric_limits<int>::max()));

        // One-column bitmap input block; the MockVExpr child returns column at pos 0.
        init_expr_context(1);
        auto bitmap_col = ColumnBitmap::create();
        bitmap_col->insert_value(std::move(bv));
        auto block = Block::create_unique();
        block->insert({std::move(bitmap_col), std::make_shared<DataTypeBitMap>(), "bm"});

        VExplodeBitmapTableFunctionImpl<type> fn;
        fn.set_expr_context(_ctx);

        TQueryOptions q_opts;
        TQueryGlobals q_globals;
        RuntimeState rs(q_opts, q_globals);
        ASSERT_TRUE(fn.process_init(block.get(), &rs).ok());
        fn.process_row(0);
        ASSERT_FALSE(fn.current_empty());

        // Non-nullable path (_is_nullable == false): request exactly ONE batch.
        // Pre-fix: (int)(_cur_size - _cur_offset) overflows to a negative max_step
        //          -> target->resize underflow -> crash (caught by ASAN).
        // Fixed:   the std::min is done in int64_t then cast back -> positive batch.
        MutableColumnPtr out = ColumnVector<type>::create();
        int ret = fn.get_value(out, 4096);
        EXPECT_EQ(ret, 4096);
        EXPECT_EQ(out->size(), 4096);

        // The first batch materializes the smallest elements 0,1,2,... in order.
        const auto& data = assert_cast<const ColumnVector<type>&>(*out).get_data();
        for (int i = 0; i < 10; ++i) {
            EXPECT_EQ(data[i], static_cast<T>(i));
        }

        fn.process_close();
    };
    check.operator()<TYPE_BIGINT>();
    check.operator()<TYPE_LARGEINT>();
}

TEST_F(TableFunctionTest, bitmap_uint64_prepares_through_vexpr) {
    for (const auto* name : {"explode_bitmap", "explode_bitmap_outer", "explode_bitmap_v2",
                             "explode_bitmap_v2_outer"}) {
        const bool is_v2 = std::string(name).find("_v2") != std::string::npos;
        SCOPED_TRACE(name);
        for (const bool nullable : {false, true}) {
            SCOPED_TRACE(nullable);
            DataTypePtr input_type = std::make_shared<DataTypeBitMap>();
            if (nullable) {
                input_type = make_nullable(input_type);
            }
            DataTypePtr output_type = is_v2 ? DataTypePtr(std::make_shared<DataTypeInt128>())
                                            : DataTypePtr(std::make_shared<DataTypeInt64>());
            const bool output_nullable = nullable || std::string(name).ends_with("_outer");
            if (output_nullable) {
                output_type = make_nullable(output_type);
            }
            ObjectPool pool;
            DescriptorTblBuilder builder(&pool);
            builder.declare_tuple() << std::make_tuple(input_type, std::string("f"));
            auto* descriptors = builder.build();
            auto* tuple = const_cast<TupleDescriptor*>(descriptors->get_tuple_descriptor(0));
            RuntimeState state;
            state.set_desc_tbl(descriptors);

            TFunction function;
            TFunctionName function_name;
            function_name.__set_function_name(name);
            function.__set_name(function_name);
            function.__set_binary_type(TFunctionBinaryType::BUILTIN);
            function.__set_arg_types({input_type->to_thrift()});
            function.__set_ret_type(output_type->to_thrift());
            function.__set_scalar_fn(TScalarFunction());
            TExprNode call;
            call.__set_node_type(TExprNodeType::FUNCTION_CALL);
            call.__set_type(output_type->to_thrift());
            call.__set_is_nullable(output_nullable);
            call.__set_num_children(1);
            call.__set_fn(function);

            TSlotRef slot_ref;
            slot_ref.__set_slot_id(tuple->slots()[0]->id());
            slot_ref.__set_tuple_id(tuple->id());
            TExprNode slot;
            slot.__set_node_type(TExprNodeType::SLOT_REF);
            slot.__set_type(input_type->to_thrift());
            slot.__set_is_nullable(nullable);
            slot.__set_num_children(0);
            slot.__set_slot_ref(slot_ref);
            slot.__set_label("f");
            TExpr tree;
            tree.__set_nodes({call, slot});

            // Real expression preparation resolves the scalar placeholder before the
            // lateral-view operator can use the separately registered table function.
            VExprContextSPtr context;
            auto status = VExpr::create_expr_tree(tree, context);
            ASSERT_TRUE(status.ok()) << status;
            status = context->prepare(&state, RowDescriptor(tuple));
            ASSERT_TRUE(status.ok()) << status;
            auto* prepared = dynamic_cast<VectorizedFnCall*>(context->root().get());
            ASSERT_NE(prepared, nullptr);
            ASSERT_NE(prepared->_function, nullptr);
            EXPECT_TRUE(prepared->_function->get_return_type()->equals(*output_type));

            // Inspect the implementation's inferred signature separately from the FE plan type.
            const auto executable = prepared->_function->prepare(nullptr, Block {}, {}, 0);
            const auto* implementation = dynamic_cast<const IFunction*>(executable.get());
            ASSERT_NE(implementation, nullptr);
            const auto inferred_type = implementation->get_return_type(
                    ColumnsWithTypeAndName {{nullptr, input_type, "f"}});
            EXPECT_EQ(inferred_type->is_nullable(), output_nullable);
            EXPECT_EQ(remove_nullable(inferred_type)->get_primitive_type(),
                      is_v2 ? TYPE_LARGEINT : TYPE_BIGINT);
            EXPECT_TRUE(inferred_type->equals(*output_type));
            status = context->open(&state);
            ASSERT_TRUE(status.ok()) << status;
            context->close();
            TableFunction* generator = nullptr;
            ASSERT_TRUE(TableFunctionFactory::get_fn(function, &pool, &generator,
                                                     BeExecVersionManager::get_newest_version())
                                .ok());
            ASSERT_NE(generator, nullptr);
            EXPECT_EQ(dynamic_cast<VExplodeBitmapV2TableFunction*>(generator) != nullptr, is_v2);
            EXPECT_EQ(dynamic_cast<VExplodeBitmapTableFunction*>(generator) != nullptr, !is_v2);
        }
    }
}

TEST_F(TableFunctionTest, bitmap_uint64_materialization) {
    auto check = [&]<PrimitiveType type>() {
        using T = typename PrimitiveTypeTraits<type>::CppType;
        const UInt64 h = UInt64 {1} << 63;
        const UInt64 u = std::numeric_limits<UInt64>::max();
        for (bool outer : {false, true}) {
            for (bool nullable : {false, true}) {
                SCOPED_TRACE(outer);
                SCOPED_TRACE(nullable);
                init_expr_context(1);
                auto values = ColumnBitmap::create();
                values->insert_value(BitmapValue(std::vector<UInt64> {20, 30, h, u}));
                values->insert_value(BitmapValue());
                values->insert_value(BitmapValue());
                values->insert_value(BitmapValue(std::vector<UInt64> {h, u}));
                DataTypePtr input_type = std::make_shared<DataTypeBitMap>();
                ColumnPtr input = std::move(values);
                if (nullable) {
                    input_type = make_nullable(input_type);
                    auto nulls = ColumnUInt8::create(4, 0);
                    nulls->get_data()[2] = 1;
                    input = ColumnNullable::create(std::move(input), std::move(nulls));
                }
                Block block;
                block.insert({input, input_type, "b"});
                VExplodeBitmapTableFunctionImpl<type> fn;
                fn.set_expr_context(_ctx);
                if (outer) {
                    fn.set_outer();
                }
                const bool output_nullable = outer || nullable;
                if (output_nullable) {
                    fn.set_nullable();
                }
                RuntimeState state;
                ASSERT_TRUE(fn.process_init(&block, &state).ok());
                DataTypePtr output_type = std::make_shared<DataTypeNumber<type>>();
                if (output_nullable) {
                    output_type = make_nullable(output_type);
                }
                auto output = output_type->create_column();
                std::vector<T> expected;
                std::vector<UInt8> expected_nulls;
                for (size_t row = 0; row < 4; ++row) {
                    fn.process_row(row);
                    if (row == 1 || row == 2) {
                        ASSERT_TRUE(fn.current_empty());
                        // The operator skips ordinary empty rows and requests one default for outer rows.
                        if (outer) {
                            EXPECT_EQ(fn.get_value(output, 2), 1);
                            EXPECT_TRUE(fn.eos());
                            expected.push_back(0);
                            expected_nulls.push_back(1);
                            auto repeated = output_type->create_column();
                            fn.get_same_many_values(repeated, 3);
                            ASSERT_EQ(repeated->size(), 3);
                            const auto& nulls = assert_cast<const ColumnNullable&>(*repeated)
                                                        .get_null_map_data();
                            for (UInt8 null : nulls) {
                                EXPECT_EQ(null, 1);
                            }
                        }
                        continue;
                    }
                    ASSERT_FALSE(fn.current_empty());
                    EXPECT_EQ(fn.get_value(output, 1), 1);
                    EXPECT_FALSE(fn.eos());
                    EXPECT_EQ(fn.get_value(output, 8), row == 0 ? 3 : 1);
                    EXPECT_TRUE(fn.eos());
                    if (row == 0) expected.insert(expected.end(), {20, 30});
                    expected.insert(expected.end(), {static_cast<T>(h), static_cast<T>(u)});
                    expected_nulls.resize(expected.size(), 0);
                }
                const IColumn* nested = output.get();
                if (output_nullable) {
                    const auto& result = assert_cast<const ColumnNullable&>(*output);
                    ASSERT_EQ(result.get_null_map_data().size(), expected_nulls.size());
                    for (size_t i = 0; i < expected_nulls.size(); ++i)
                        EXPECT_EQ(result.get_null_map_data()[i], expected_nulls[i]);
                    nested = &result.get_nested_column();
                }
                const auto& actual = assert_cast<const ColumnVector<type>&>(*nested).get_data();
                ASSERT_EQ(actual.size(), expected.size());
                for (size_t i = 0; i < expected.size(); ++i) {
                    EXPECT_EQ(actual[i], expected[i]);
                }
                fn.process_close();
            }
        }
    };
    check.operator()<TYPE_BIGINT>();
    check.operator()<TYPE_LARGEINT>();
}

TEST_F(TableFunctionTest, bitmap_uint64_repeated_values) {
    auto check = [&]<PrimitiveType type>() {
        using T = typename PrimitiveTypeTraits<type>::CppType;
        const UInt64 h = UInt64 {1} << 63;
        const UInt64 u = std::numeric_limits<UInt64>::max();
        for (bool nullable : {false, true}) {
            init_expr_context(1);
            auto values = ColumnBitmap::create();
            values->insert_value(BitmapValue(std::vector<UInt64> {20, 30, h, u}));
            Block block;
            block.insert({std::move(values), std::make_shared<DataTypeBitMap>(), "b"});
            VExplodeBitmapTableFunctionImpl<type> fn;
            fn.set_expr_context(_ctx);
            if (nullable) {
                fn.set_nullable();
            }
            RuntimeState state;
            ASSERT_TRUE(fn.process_init(&block, &state).ok());
            DataTypePtr output_type = std::make_shared<DataTypeNumber<type>>();
            if (nullable) {
                output_type = make_nullable(output_type);
            }
            auto output = output_type->create_column();
            fn.process_row(0);
            EXPECT_EQ(fn.get_value(output, 2), 2);
            fn.get_same_many_values(output, 3);
            EXPECT_EQ(fn.get_value(output, 1), 1);
            EXPECT_EQ(fn.get_value(output, 1), 1);
            EXPECT_TRUE(fn.eos());
            fn.reset();
            fn.forward(2);
            fn.get_same_many_values(output, 2);
            EXPECT_EQ(fn.get_value(output, 8), 2);
            EXPECT_TRUE(fn.eos());
            const IColumn* nested = output.get();
            if (nullable) {
                const auto& result = assert_cast<const ColumnNullable&>(*output);
                for (UInt8 null : result.get_null_map_data()) {
                    EXPECT_EQ(null, 0);
                }
                nested = &result.get_nested_column();
            }
            const std::vector<T> expected {20,
                                           30,
                                           static_cast<T>(h),
                                           static_cast<T>(h),
                                           static_cast<T>(h),
                                           static_cast<T>(h),
                                           static_cast<T>(u),
                                           static_cast<T>(h),
                                           static_cast<T>(h),
                                           static_cast<T>(h),
                                           static_cast<T>(u)};
            const auto& actual = assert_cast<const ColumnVector<type>&>(*nested).get_data();
            ASSERT_EQ(actual.size(), expected.size());
            for (size_t i = 0; i < expected.size(); ++i) {
                EXPECT_EQ(actual[i], expected[i]);
            }
            fn.process_close();
        }
    };
    check.operator()<TYPE_BIGINT>();
    check.operator()<TYPE_LARGEINT>();
}

TEST_F(TableFunctionTest, bitmap_uint64_output_width) {
    constexpr size_t member_count = 65536;
    std::vector<UInt64> members;
    members.reserve(member_count);
    for (UInt64 value = 0; value < member_count; ++value) members.push_back(value);
    init_expr_context(1);
    auto input = ColumnBitmap::create();
    input->insert_value(BitmapValue(members));
    auto input_type = std::make_shared<DataTypeBitMap>();
    auto block = Block::create_unique();
    block->insert({std::move(input), input_type, "b"});
    auto builder = SimpleFunctionFactory::instance().function_creators.at("explode_bitmap_v2")();
    const auto* implementation = dynamic_cast<const FunctionBuilderImpl*>(builder.get());
    ASSERT_NE(implementation, nullptr);
    auto output_type = implementation->get_return_type(block->get_columns_with_type_and_name());
    auto output = output_type->create_column();
    VExplodeBitmapV2TableFunction function;
    function.set_expr_context(_ctx);
    RuntimeState state;
    ASSERT_TRUE(function.process_init(block.get(), &state).ok());
    function.process_row(0);
    while (!function.eos()) {
        EXPECT_GT(function.get_value(output, 1024), 0);
    }
    ASSERT_EQ(output->size(), member_count);
    RecordProperty("bitmap_generator_output_bytes", std::to_string(output->byte_size()));
    EXPECT_EQ(output->byte_size(), member_count * sizeof(Int128));
    function.process_close();
}

} // namespace doris
