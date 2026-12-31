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

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/object_pool.h"
#include "core/block/block.h"
#include "core/column/column_nothing.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "exprs/scan_batch_virtual_columns.h"
#include "exprs/short_circuit_evaluation_expr.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/virtual_slot_ref.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/index/inverted/inverted_index_reader.h"
#include "storage/olap_common.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_iterator.h"
#include "storage/tablet/tablet_schema.h"

namespace doris::segment_v2 {
namespace {

TabletSchemaSPtr make_tablet_schema(int columns = 1) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    for (int i = 0; i < columns; ++i) {
        auto* column = schema_pb.add_column();
        column->set_unique_id(i);
        column->set_name("virtual_column" + std::to_string(i));
        column->set_type("DOUBLE");
        column->set_is_key(true);
        column->set_is_nullable(true);
    }
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);
    return tablet_schema;
}

class CountingVirtualColumn final : public VExpr {
public:
    CountingVirtualColumn()
            : VExpr(std::make_shared<DataTypeUInt8>(), TExprNodeType::FUNCTION_CALL) {}

    const std::string& expr_name() const override {
        static const std::string name = "counting_virtual_column";
        return name;
    }

    Status execute_column_impl(VExprContext* context, const Block*, const Selector* selector,
                               size_t count, ColumnPtr& result) const override {
        if (fast_execute(context, selector, count, result)) {
            return Status::OK();
        }
        ++calls;
        if (fail) {
            return Status::InternalError("virtual column test failure");
        }
        auto values = ColumnUInt8::create();
        for (size_t i = 0; i < count; ++i) {
            values->insert_value(keep_all || (selector ? (*selector)[i] : i) % 2 == 0);
        }
        result = std::move(values);
        return Status::OK();
    }

    mutable size_t calls = 0;
    bool keep_all = false;
    bool fail = false;
};

// Count evaluations at the expression boundary and run the actual registered function.
class CountingVirtualFunction final : public VectorizedFnCall {
public:
    using VectorizedFnCall::VectorizedFnCall;

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result) const override {
        ++calls;
        return VectorizedFnCall::execute_column_impl(context, block, selector, count, result);
    }

    mutable size_t calls = 0;
};

TExprNode virtual_function_node(const std::string& name, const DataTypePtr& type,
                                const DataTypes& args) {
    TFunction fn;
    fn.name.__set_function_name(name);
    fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    fn.__set_ret_type(type->to_thrift());
    for (const auto& arg : args) {
        fn.arg_types.push_back(arg->to_thrift());
    }
    TExprNode node;
    node.__set_node_type(TExprNodeType::FUNCTION_CALL);
    node.__set_type(fn.ret_type);
    node.__set_is_nullable(type->is_nullable());
    node.__set_fn(fn);
    node.__set_num_children(args.size());
    return node;
}

std::shared_ptr<CountingVirtualFunction> make_virtual_function(const std::string& name,
                                                               const DataTypePtr& type,
                                                               const VExprSPtrs& args) {
    DataTypes types;
    for (const auto& arg : args) {
        types.push_back(arg->data_type());
    }
    auto node = virtual_function_node(name, type, types);
    auto call = std::make_shared<CountingVirtualFunction>(node);
    for (const auto& arg : args) {
        call->add_child(arg);
    }
    return call;
}

VExprContextSPtr make_counting_virtual_ref(const VExprSPtr& definition, int cid = 0) {
    SlotDescriptor desc;
    desc._id = SlotId(10 + cid);
    desc._type = definition->data_type();
    auto slot = std::make_shared<VirtualSlotRef>(&desc);
    slot->set_column_id(cid);
    slot->set_column_name(&definition->expr_name());
    slot->set_column_data_type(desc._type);
    slot->set_virtual_column_expr(definition);
    return std::make_shared<VExprContext>(slot);
}

void check_projected_column(SegmentIterator& iter, Block& block,
                            const std::shared_ptr<CountingVirtualColumn>& output) {
    ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
    EXPECT_EQ(output->calls, 0);
    ColumnPtr result;
    auto project = make_counting_virtual_ref(output);
    ASSERT_TRUE(project->root()->execute_column(project.get(), &block, nullptr, 2, result).ok());
    EXPECT_TRUE(result->get_bool(0));
    EXPECT_TRUE(result->get_bool(1));
    EXPECT_EQ(output->calls, 0);
    EXPECT_EQ(iter._common_expr_ctxs_push_down.front()->scan_batch_virtual_columns(), nullptr);
}

TExprNode add_test_slot(TTupleDescriptorBuilder& tuple, const std::string& name,
                        const DataTypePtr& type, int id, const std::vector<TExprNode>& nodes = {}) {
    auto desc = TSlotDescriptorBuilder()
                        .type(type->get_primitive_type())
                        .nullable(type->is_nullable())
                        .column_name(name)
                        .column_pos(id)
                        .build();
    if (!nodes.empty()) {
        TExpr expr;
        expr.__set_nodes(nodes);
        desc.__set_virtual_column_expr(expr);
    }
    tuple.add_slot(desc);
    TExprNode node;
    node.__set_node_type(TExprNodeType::SLOT_REF);
    node.__set_type(type->to_thrift());
    node.__set_is_nullable(type->is_nullable());
    TSlotRef ref;
    ref.__set_slot_id(id);
    node.__set_slot_ref(ref);
    return node;
}

} // namespace

TEST(SegmentIteratorVirtualColumnTest, PrepareFromDescriptorAndSelectNull) {
    TTupleDescriptorBuilder tuple;
    auto str = make_nullable(std::make_shared<DataTypeString>());
    auto s = add_test_slot(tuple, "s", str, 0);
    add_test_slot(tuple, "normalized", str, 1, {virtual_function_node("lower", str, {str}), s});
    TDescriptorTableBuilder builder;
    tuple.build(&builder);
    ObjectPool pool;
    DescriptorTbl* descriptors = nullptr;
    auto table = builder.desc_tbl();
    ASSERT_TRUE(DescriptorTbl::create(&pool, table, &descriptors).ok());
    RuntimeState state;
    state.set_desc_tbl(descriptors);
    RowDescriptor row(*descriptors, {0});

    Block block;
    auto strings = str->create_column();
    strings->insert_data("A", 1);
    strings->insert_default();
    block.insert({std::move(strings), str, "s"});
    block.insert({ColumnNothing::create(0), str, "normalized"});
    auto slot = std::make_shared<VirtualSlotRef>(descriptors->get_slot_descriptor(1));
    VExprContext context(slot);
    auto status = context.prepare(&state, row);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_TRUE(context.open(&state).ok());
    ScanBatchVirtualColumns columns(&block, 2);
    ScanBatchVirtualColumns::Scope scope(context, columns);
    ColumnPtr full;
    ASSERT_TRUE(slot->execute_column(&context, &block, nullptr, 2, full).ok());
    EXPECT_EQ(full->get_data_at(0).to_string(), "a");
    // TRIM needs the constant NULL that LOWER produces for row 1 alone.
    Selector null_row = {1};
    ColumnPtr result;
    ASSERT_TRUE(slot->execute_column(&context, &block, &null_row, 1, result).ok());
    ASSERT_TRUE(is_column_const(*result));
    EXPECT_TRUE(result->only_null());
    ASSERT_TRUE(columns.lookup(1, result));
    EXPECT_EQ(result.get(), full.get());
}

TEST(SegmentIteratorVirtualColumnTest, ReuseAddWithCustomConstantHandling) {
    RuntimeState state;
    auto type = std::make_shared<DataTypeInt64>();
    auto add = make_virtual_function(
            "add", type,
            {VSlotRef::create_shared(0, 0, 0, type, "a"),
             VLiteral::create_shared(type, Field::create_field<TYPE_BIGINT>(1))});
    VExprContext context(add);
    ASSERT_TRUE(context.prepare(&state, RowDescriptor {}).ok());
    ASSERT_TRUE(context.open(&state).ok());
    auto slot = make_counting_virtual_ref(add, 1);
    Block block;
    auto input = ColumnInt64::create();
    input->insert_value(10);
    input->insert_value(20);
    block.insert({std::move(input), type, "a"});
    block.insert({ColumnNothing::create(0), type, "a_plus_one"});
    ScanBatchVirtualColumns columns(&block, 2);
    ScanBatchVirtualColumns::Scope scope(context, columns);
    ColumnPtr result;
    ASSERT_TRUE(slot->root()->execute_column(&context, &block, nullptr, 2, result).ok());
    EXPECT_EQ(result->get_int(0), 11);
    EXPECT_EQ(result->get_int(1), 21);
    ASSERT_TRUE(slot->root()->execute_column(&context, &block, nullptr, 2, result).ok());
    EXPECT_EQ(add->calls, 1);
    // Each selected call evaluates its own rows.
    Selector subset = {1};
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(slot->root()->execute_column(&context, &block, &subset, 1, result).ok());
        EXPECT_EQ(result->get_int(0), 21);
    }
    EXPECT_EQ(add->calls, 3);
}

TEST(SegmentIteratorVirtualColumnTest, CommonExprFiltersBlockAndExistingSelectorTogether) {
    auto schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    SegmentIterator iter(segment, read_schema, options);
    auto expr = std::make_shared<CountingVirtualColumn>();
    iter._common_expr_ctxs_push_down = {std::make_shared<VExprContext>(expr)};
    iter._predicate_ordinals = {0};
    iter._block_rowids = {3, 7, 11, 15, 19};
    iter._selection.reset(iter._block_rowids);
    iter._selection.evaluate_vector_predicates([](bool* flags) {
        flags[0] = flags[3] = false;
        flags[1] = flags[2] = flags[4] = true;
    });
    Block block;
    auto values = ColumnUInt8::create();
    values->insert_value(7);
    values->insert_value(11);
    values->insert_value(19);
    block.insert({std::move(values), expr->data_type(), "input"});

    // The expression keeps positions 0 and 2 in the three-row block.
    ASSERT_TRUE(iter._execute_common_expr(&block).ok());
    ASSERT_EQ(2, iter._selection.size());
    ASSERT_EQ(2, block.rows());
    EXPECT_EQ(7, iter._selection.rowids()[0]);
    EXPECT_EQ(19, iter._selection.rowids()[1]);
    EXPECT_EQ(7, block.get_by_position(0).column->get_int(0));
    EXPECT_EQ(19, block.get_by_position(0).column->get_int(1));
    EXPECT_EQ(3, stats.expr_cond_input_rows);
    EXPECT_EQ(1, stats.rows_expr_cond_filtered);
}

TEST(SegmentIteratorVirtualColumnTest, EmptyMaskStopsBeforeNextExpression) {
    auto schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    SegmentIterator iter(segment, read_schema, options);
    auto type = std::make_shared<DataTypeUInt8>();
    auto never = std::make_shared<VLiteral>(type, Field::create_field<TYPE_BOOLEAN>(false));
    auto next = std::make_shared<CountingVirtualColumn>();
    iter._common_expr_ctxs_push_down = {std::make_shared<VExprContext>(never),
                                        std::make_shared<VExprContext>(next)};
    iter._common_expr_ordinals = {0};
    iter._block_rowids = {3, 7, 11};
    iter._selection.reset(iter._block_rowids);
    Block block;
    block.insert({ColumnUInt8::create(3, 1), type, "input"});
    ASSERT_TRUE(iter._execute_common_expr(&block).ok());
    EXPECT_EQ(next->calls, 0);
    EXPECT_EQ(iter._selection.size(), 0);
    EXPECT_EQ(block.rows(), 0);
    EXPECT_EQ(stats.expr_cond_input_rows, 3);
    EXPECT_EQ(stats.rows_expr_cond_filtered, 3);
}

TEST(SegmentIteratorVirtualColumnTest, ShareAcrossConjunctsAndOutputOnlyWithinOneBatch) {
    auto schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    SegmentIterator iter(segment, read_schema, options);
    auto first = std::make_shared<CountingVirtualColumn>();
    first->keep_all = true;
    auto second = std::make_shared<CountingVirtualColumn>();
    auto output = std::make_shared<CountingVirtualColumn>();
    iter._common_expr_ctxs_push_down = {make_counting_virtual_ref(first),
                                        make_counting_virtual_ref(second)};
    iter._virtual_column_exprs[0] = std::make_shared<VExprContext>(output);
    Block block;
    block.insert({ColumnNothing::create(0), first->data_type(), "virtual_column"});
    for (size_t batch = 1; batch <= 2; ++batch) {
        iter._init_virtual_columns(&block);
        // The first column is a placeholder. Both rows survive. Their storage row IDs are 3 and 11.
        ASSERT_EQ(block.rows(), 0);
        iter._block_rowids = {3, 11};
        iter._selection.reset(iter._block_rowids);
        ASSERT_TRUE(iter._execute_common_expr(&block).ok());
        EXPECT_EQ(iter._selection.size(), 2);
        EXPECT_EQ(iter._selection.rowids()[0], 3);
        EXPECT_EQ(iter._selection.rowids()[1], 11);
        EXPECT_EQ(first->calls, batch);
        EXPECT_EQ(second->calls, 0);
        ASSERT_NO_FATAL_FAILURE(check_projected_column(iter, block, output));
    }
}

TEST(SegmentIteratorVirtualColumnTest, FilterCachedColumnsAndReevaluateOnlyAfterTruncation) {
    auto schema = make_tablet_schema(3);
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    for (bool use_limit : {false, true}) {
        SCOPED_TRACE(use_limit);
        StorageReadOptions options(stats);
        options.read_limit = use_limit ? 1 : 0;
        SegmentIterator iter(segment, read_schema, options);
        // Keep rows 0 and 2, or let the read limit truncate all three rows to one.
        auto expr = std::make_shared<CountingVirtualColumn>();
        expr->keep_all = use_limit;
        auto other = std::make_shared<CountingVirtualColumn>();
        other->keep_all = true;
        auto output = std::make_shared<CountingVirtualColumn>();
        iter._common_expr_ctxs_push_down = {make_counting_virtual_ref(other, 1),
                                            make_counting_virtual_ref(expr)};
        iter._virtual_column_exprs[0] = std::make_shared<VExprContext>(expr);
        iter._virtual_column_exprs[1] = std::make_shared<VExprContext>(other);
        iter._virtual_column_exprs[2] = std::make_shared<VExprContext>(output);
        Block block;
        block.insert({ColumnNothing::create(0), expr->data_type(), "virtual_column"});
        block.insert({ColumnNothing::create(0), other->data_type(), "other"});
        block.insert({ColumnNothing::create(0), output->data_type(), "output"});
        iter._block_rowids = {3, 7, 11};
        iter._selection.reset(iter._block_rowids);
        ASSERT_TRUE(iter._execute_common_expr(&block).ok());
        ASSERT_EQ(expr->calls, 1);
        ASSERT_EQ(other->calls, 1);
        ASSERT_EQ(output->calls, 0);
        ASSERT_TRUE(iter._apply_read_limit_to_selected_rows(&block).ok());
        ASSERT_EQ(iter._selection.size(), use_limit ? 1 : 2);
        EXPECT_EQ(iter._selection.rowids()[0], 3);
        if (!use_limit) {
            EXPECT_EQ(iter._selection.rowids()[1], 11);
        }
        ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
        EXPECT_EQ(expr->calls, use_limit ? 2 : 1);
        EXPECT_EQ(other->calls, use_limit ? 2 : 1);
        EXPECT_EQ(output->calls, 1);
        for (size_t cid = 0; cid < block.columns(); ++cid) {
            const auto& column = block.get_by_position(cid).column;
            ASSERT_EQ(column->size(), iter._selection.size());
            EXPECT_TRUE(column->get_bool(0));
            if (!use_limit) {
                // Both cached columns retain row 2. Only the output expression runs on two rows.
                EXPECT_EQ(column->get_bool(1), cid != 2);
            }
        }
    }
}

TEST(SegmentIteratorVirtualColumnTest, ReuseFirstResultAcrossIndexedAndScalarReferences) {
    auto schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    for (bool index_first : {true, false}) {
        SCOPED_TRACE(index_first);
        SegmentIterator iter(segment, read_schema, options);
        auto index = std::make_shared<IndexExecContext>(
                iter._index_iterators, iter._storage_name_and_type,
                iter._common_expr_index_exec_status, nullptr, segment.get(),
                ColumnIteratorOptions {}, read_schema);
        // The index and the scalar function both match positions 0 and 2. The first
        // reference supplies the slot for the second conjunct and the projection.
        auto scalar = std::make_shared<CountingVirtualColumn>();
        auto indexed = std::make_shared<CountingVirtualColumn>();
        indexed->fail = true; // Only the prepared bitmap can supply this expression.
        auto matches = std::make_shared<roaring::Roaring>();
        matches->add(3);
        matches->add(11);
        index->set_index_result_for_expr(
                indexed.get(),
                InvertedIndexResultBitmap(matches, std::make_shared<roaring::Roaring>()));
        auto first = make_counting_virtual_ref(index_first ? indexed : scalar);
        auto second = make_counting_virtual_ref(index_first ? scalar : indexed);
        first->set_index_context(index);
        second->set_index_context(index);
        iter._common_expr_ctxs_push_down = {first, second};
        auto projection = std::make_shared<VExprContext>(index_first ? scalar : indexed);
        projection->set_index_context(index);
        iter._virtual_column_exprs[0] = projection;
        iter._block_rowids = {3, 7, 11};
        iter._selection.reset(iter._block_rowids);
        Block block;
        block.insert({ColumnNothing::create(0), scalar->data_type(), "v"});
        ASSERT_TRUE(iter._execute_common_expr(&block).ok());
        ASSERT_EQ(iter._selection.size(), 2);
        EXPECT_EQ(iter._selection.rowids()[0], 3);
        EXPECT_EQ(iter._selection.rowids()[1], 11);
        // Filtering a shared result must leave the original bitmap column intact.
        const auto& prepared = index->get_index_result_column().at(indexed.get());
        ASSERT_EQ(prepared->size(), 3);
        EXPECT_FALSE(prepared->get_bool(1));
        iter._output_index_result_column({projection});
        ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
        ASSERT_EQ(block.rows(), 2);
        EXPECT_TRUE(block.get_by_position(0).column->get_bool(0));
        EXPECT_TRUE(block.get_by_position(0).column->get_bool(1));
        EXPECT_EQ(scalar->calls, index_first ? 0 : 1);
        EXPECT_EQ(indexed->calls, 0);
    }
}

TEST(SegmentIteratorVirtualColumnTest, SelectorsBypassFullBatchResults) {
    auto expr = std::make_shared<CountingVirtualColumn>();
    auto ctx = make_counting_virtual_ref(expr);
    Block block;
    block.insert({ColumnNothing::create(0), expr->data_type(), "virtual_column"});
    ScanBatchVirtualColumns columns(&block, 4);
    ScanBatchVirtualColumns::Scope scope(*ctx, columns);
    ColumnPtr result;
    auto evaluate = [&](const Selector& selector) {
        return ctx->root()->execute_column(ctx.get(), &block, &selector, selector.size(), result);
    };
    // Even an identity selector must leave the full slot unbound.
    ASSERT_TRUE(evaluate(Selector {0, 1, 2, 3}).ok());
    EXPECT_FALSE(columns.lookup(0, result));
    ColumnPtr full;
    ASSERT_TRUE(ctx->root()->execute_column(ctx.get(), &block, nullptr, 4, full).ok());
    EXPECT_EQ(expr->calls, 2);
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(evaluate(Selector {3, 0, 0, 1}).ok());
        ASSERT_EQ(result->size(), 4);
        EXPECT_FALSE(result->get_bool(0));
        EXPECT_TRUE(result->get_bool(1));
        EXPECT_TRUE(result->get_bool(2));
        EXPECT_FALSE(result->get_bool(3));
    }
    EXPECT_EQ(expr->calls, 4);
    ASSERT_TRUE(columns.lookup(0, result));
    EXPECT_EQ(result.get(), full.get());
}

TEST(SegmentIteratorVirtualColumnTest, ShortCircuitLowerAlwaysRecomputesForProjection) {
    RuntimeState state;
    auto schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    auto text = std::make_shared<DataTypeString>();
    auto boolean = std::make_shared<DataTypeUInt8>();
    auto make_lower = [&] {
        return make_virtual_function("lower", text, {VSlotRef::create_shared(1, 1, 1, text, "s")});
    };

    // IF(take, lower(s) > bound, fallback) evaluates lower only at positions [0, 2].
    // Three rows are sufficient for two distinct selections of size two.
    // A read limit can turn a matching subset into a different output row set.
    // Use three small strings to cover that case without a large LPAD allocation.
    for (auto [match, limit] : {std::pair {true, 0}, {false, 0}, {true, 1}}) {
        SCOPED_TRACE(match);
        SCOPED_TRACE(limit);
        options.read_limit = limit;
        SegmentIterator iter(segment, read_schema, options);
        iter._common_expr_ordinals = {1, 2};
        TExprNode node;
        node.__set_node_type(TExprNodeType::FUNCTION_CALL);
        node.__set_type(boolean->to_thrift());
        node.__set_is_nullable(false);
        auto branch = ShortCircuitIfExpr::create_shared(node);
        auto predicate = std::make_shared<VExprContext>(branch);
        auto lower = make_lower();
        ASSERT_TRUE(lower->prepare(&state, RowDescriptor {}, predicate.get()).ok());
        auto slot = make_counting_virtual_ref(lower)->root();
        // The test supplies the slot definition directly. Skip descriptor lookup.
        assert_cast<VirtualSlotRef&>(*slot)._slot_id = -1;
        auto bound = VLiteral::create_shared(
                text, Field::create_field<TYPE_STRING>(std::string(match ? "a" : "b")));
        branch->add_child(VSlotRef::create_shared(2, 2, 2, boolean, "take"));
        branch->add_child(make_virtual_function("gt", boolean, {slot, bound}));
        branch->add_child(
                VLiteral::create_shared(boolean, Field::create_field<TYPE_BOOLEAN>(!match)));
        ASSERT_TRUE(predicate->prepare(&state, RowDescriptor {}).ok());
        ASSERT_TRUE(predicate->open(&state).ok());
        iter._common_expr_ctxs_push_down = {predicate};
        auto output = make_lower();
        auto projection = std::make_shared<VExprContext>(output);
        ASSERT_TRUE(projection->prepare(&state, RowDescriptor {}).ok());
        ASSERT_TRUE(projection->open(&state).ok());
        iter._virtual_column_exprs[0] = projection;

        Block block;
        block.insert({ColumnNothing::create(0), text, "lower_s"});
        auto strings = ColumnString::create();
        for (const char* value : {"B", "D", "C"}) {
            strings->insert_data(value, 1);
        }
        block.insert({std::move(strings), text, "s"});
        auto take = ColumnUInt8::create(3, 1);
        take->get_data()[1] = 0;
        block.insert({std::move(take), boolean, "take"});

        // Storage row IDs are sparse. The selector uses positions in the compact Block.
        iter._block_rowids = {3, 7, 11};
        iter._selection.reset(iter._block_rowids);
        ASSERT_TRUE(iter._execute_common_expr(&block).ok());
        ASSERT_EQ(iter._selection.size(), 2);
        EXPECT_EQ(iter._selection.rowids()[0], match ? 3 : 7);
        EXPECT_EQ(iter._selection.rowids()[1], 11);
        EXPECT_EQ(lower->calls, 1);

        // The projection must evaluate LOWER even when exactly rows [0, 2] survive.
        ASSERT_TRUE(iter._apply_read_limit_to_selected_rows(&block).ok());
        ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
        EXPECT_EQ(output->calls, 1);
        const auto& result = block.get_by_position(0).column;
        ASSERT_EQ(result->size(), limit ? 1 : 2);
        EXPECT_EQ(result->get_data_at(0).to_string(), match ? "b" : "d");
        if (!limit) {
            EXPECT_EQ(result->get_data_at(1).to_string(), "c");
        }
    }
}

TEST(SegmentIteratorVirtualColumnTest, NestedSlotsAndFailedEvaluation) {
    auto expr = std::make_shared<CountingVirtualColumn>();
    auto inner = make_counting_virtual_ref(expr);
    auto outer = make_counting_virtual_ref(inner->root(), 1);
    Block block;
    block.insert({ColumnNothing::create(0), expr->data_type(), "inner"});
    block.insert({ColumnNothing::create(0), expr->data_type(), "outer"});
    ScanBatchVirtualColumns columns(&block, 4);
    ColumnPtr result;
    auto evaluate = [&]() {
        ScanBatchVirtualColumns::Scope scope(*outer, columns);
        return outer->root()->execute_column(outer.get(), &block, nullptr, 4, result);
    };
    expr->fail = true;
    EXPECT_FALSE(evaluate().ok());
    EXPECT_EQ(outer->scan_batch_virtual_columns(), nullptr);
    EXPECT_FALSE(columns.lookup(0, result));
    EXPECT_FALSE(columns.lookup(1, result));
    expr->fail = false;
    ASSERT_TRUE(evaluate().ok());
    EXPECT_EQ(expr->calls, 2);
    Selector subset = {3, 2, 2};
    {
        ScanBatchVirtualColumns::Scope scope(*outer, columns);
        ASSERT_TRUE(outer->root()->execute_column(outer.get(), &block, &subset, 3, result).ok());
    }
    EXPECT_FALSE(result->get_bool(0));
    EXPECT_TRUE(result->get_bool(1));
    EXPECT_TRUE(result->get_bool(2));
    ASSERT_TRUE(evaluate().ok());
    EXPECT_EQ(expr->calls, 3);
}

TEST(SegmentIteratorVirtualColumnTest, DifferentBlockOrInputSizeBypassesReuse) {
    auto expr = std::make_shared<CountingVirtualColumn>();
    auto ctx = make_counting_virtual_ref(expr);
    Block block;
    Block other;
    block.insert({ColumnNothing::create(0), expr->data_type(), "virtual_column"});
    other.insert({ColumnNothing::create(0), expr->data_type(), "virtual_column"});
    ScanBatchVirtualColumns columns(&block, 4);
    ScanBatchVirtualColumns::Scope scope(*ctx, columns);
    ColumnPtr result;
    ASSERT_TRUE(ctx->root()->execute_column(ctx.get(), &block, nullptr, 4, result).ok());
    ASSERT_TRUE(ctx->root()->execute_column(ctx.get(), &other, nullptr, 4, result).ok());
    ASSERT_TRUE(ctx->root()->execute_column(ctx.get(), &block, nullptr, 2, result).ok());
    EXPECT_EQ(result->size(), 2);
    EXPECT_EQ(expr->calls, 3);
    ASSERT_TRUE(ctx->root()->execute_column(ctx.get(), &block, nullptr, 4, result).ok());
    EXPECT_EQ(result->size(), 4);
    EXPECT_EQ(expr->calls, 3);
}

TEST(SegmentIteratorVirtualColumnTest, ReleaseSharedStructFieldBeforeLazyRead) {
    class ReadSecondField final : public ColumnIterator {
    public:
        Status seek_to_ordinal(ordinal_t) override { return Status::OK(); }
        ordinal_t get_current_ordinal() const override { return 0; }
        Status read_by_rowids(const rowid_t*, size_t, MutableColumnPtr& dst) override {
            auto& field = assert_cast<ColumnStruct&>(*dst).get_column(1);
            assert_cast<ColumnInt32&>(field).get_data()[0] = 42;
            return Status::OK();
        }
    };

    RuntimeState state;
    auto schema = make_tablet_schema(2);
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    SegmentIterator iter(nullptr, read_schema, options);
    auto text = std::make_shared<DataTypeString>();
    auto type = std::make_shared<DataTypeStruct>(
            DataTypes {text, std::make_shared<DataTypeInt32>()}, Strings {"a", "b"});
    auto key = VLiteral::create_shared(text, Field::create_field<TYPE_STRING>(std::string("a")));
    auto field = make_virtual_function("element_at", make_nullable(text),
                                       {VSlotRef::create_shared(0, 0, 0, type, "s"), key});
    auto slot = make_counting_virtual_ref(field, 1)->root();
    assert_cast<VirtualSlotRef&>(*slot)._slot_id = -1;
    auto predicate = std::make_shared<VExprContext>(make_virtual_function(
            "gt", make_nullable(std::make_shared<DataTypeUInt8>()), {slot, key}));
    ASSERT_TRUE(field->prepare(&state, RowDescriptor {}, predicate.get()).ok());
    ASSERT_TRUE(predicate->prepare(&state, RowDescriptor {}).ok());
    ASSERT_TRUE(predicate->open(&state).ok());
    auto& projection = iter._virtual_column_exprs[1];
    ASSERT_TRUE(predicate->clone(&state, projection).ok());
    projection->set_root(field);
    iter._common_expr_ctxs_push_down = {predicate, predicate};
    iter._common_expr_ordinals = {0};
    iter._lazy_pruned_ordinals = {0};
    iter._column_iterators.resize(1);
    iter._column_iterators[0] = std::make_unique<ReadSecondField>();
    iter._block_rowids = {0};
    iter._selection.reset(iter._block_rowids);

    Block block;
    auto values = type->create_column();
    auto& fields = assert_cast<ColumnStruct&>(*values);
    fields.get_column(0).insert_data("abc", 3);
    fields.get_column(1).insert_default();
    const auto* chars = fields.get_column(0).get_data_at(0).data;
    block.insert({std::move(values), type, "s"});
    block.insert({ColumnNothing::create(0), field->data_type(), "v"});

    ASSERT_TRUE(iter._execute_common_expr(&block).ok());
    ASSERT_EQ(iter._selection.size(), 1);
    EXPECT_EQ(field->calls, 1);
    // ELEMENT_AT shares s.a. Recovering s.b must not copy the string buffer.
    ASSERT_TRUE(iter._read_lazy_pruned_columns(&block).ok());
    const auto& recovered = assert_cast<const ColumnStruct&>(*block.get_by_position(0).column);
    EXPECT_EQ(recovered.get_column(0).get_data_at(0).data, chars);
    EXPECT_EQ(recovered.get_column(1).get_int(0), 42);
    ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
    EXPECT_EQ(field->calls, 2);
    EXPECT_EQ(block.get_by_position(1).column->get_data_at(0).to_string(), "abc");
}

TEST(SegmentIteratorVirtualColumnTest, ReuseNestedSlotsInEitherBlockOrder) {
    RuntimeState state;
    auto schema = make_tablet_schema(3);
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    auto text = std::make_shared<DataTypeString>();
    auto number = std::make_shared<DataTypeInt32>();
    auto boolean = std::make_shared<DataTypeUInt8>();
    for (int inner : {0, 1}) {
        SCOPED_TRACE(inner);
        StorageReadOptions options(stats);
        int outer = 1 - inner;
        // The literal models a constant produced by IF on a uniform batch.
        // TRIM removes every character of the first string. Only the second row survives.
        auto literal =
                VLiteral::create_shared(text, Field::create_field<TYPE_STRING>(std::string("x")));
        auto arg = make_counting_virtual_ref(literal, inner)->root();
        assert_cast<VirtualSlotRef&>(*arg)._slot_id = -1;
        auto trim = make_virtual_function("trim", text,
                                          {VSlotRef::create_shared(2, 2, 2, text, "s"), arg});
        auto slot = make_counting_virtual_ref(trim, outer)->root();
        assert_cast<VirtualSlotRef&>(*slot)._slot_id = -1;
        auto length = make_virtual_function("length", number, {slot});
        auto zero = VLiteral::create_shared(number, Field::create_field<TYPE_INT>(0));
        auto predicate = std::make_shared<VExprContext>(
                make_virtual_function("gt", boolean, {length, zero}));
        ASSERT_TRUE(literal->prepare(&state, RowDescriptor {}, predicate.get()).ok());
        ASSERT_TRUE(trim->prepare(&state, RowDescriptor {}, predicate.get()).ok());
        ASSERT_TRUE(predicate->prepare(&state, RowDescriptor {}).ok());
        ASSERT_TRUE(predicate->open(&state).ok());
        SegmentIterator iter(segment, read_schema, options);
        iter._common_expr_ordinals = {2};
        iter._virtual_column_exprs[inner] = std::make_shared<VExprContext>(literal);
        auto& projection = iter._virtual_column_exprs[outer];
        ASSERT_TRUE(predicate->clone(&state, projection).ok());
        projection->set_root(trim);
        iter._common_expr_ctxs_push_down = {predicate, predicate};
        Block block;
        block.insert({ColumnNothing::create(0), text, "v0"});
        block.insert({ColumnNothing::create(0), text, "v1"});
        auto strings = ColumnString::create();
        strings->insert_data("xxx", 3);
        strings->insert_data("abc", 3);
        block.insert({std::move(strings), text, "s"});
        iter._block_rowids = {0, 1};
        iter._selection.reset(iter._block_rowids);
        ASSERT_TRUE(iter._execute_common_expr(&block).ok());
        ASSERT_EQ(iter._selection.size(), 1);
        EXPECT_EQ(iter._selection.rowids()[0], 1);
        ASSERT_TRUE(is_column_const(*block.get_by_position(inner).column));
        EXPECT_EQ(block.get_by_position(inner).column->size(), 1);
        EXPECT_EQ(trim->calls, 1);
        // Expand the inner constant for output without running TRIM again.
        ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
        EXPECT_EQ(trim->calls, 1);
        EXPECT_FALSE(is_column_const(*block.get_by_position(inner).column));
        EXPECT_EQ(block.get_by_position(inner).column->get_data_at(0).to_string(), "x");
        EXPECT_EQ(block.get_by_position(outer).column->get_data_at(0).to_string(), "abc");
    }
}

TEST(SegmentIteratorVirtualColumnTest, MaterializationExpandsConstNullableResult) {
    auto tablet_schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), tablet_schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(tablet_schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    SegmentIterator iterator(segment, read_schema, read_options);

    auto type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeFloat64>());
    auto expr = std::make_shared<VLiteral>(type, Field());
    iterator._virtual_column_exprs[0] = std::make_shared<VExprContext>(std::move(expr));
    iterator._block_rowids = {0, 1, 2, 3};
    iterator._selection.reset(iterator._block_rowids);

    Block block;
    block.insert({ColumnNothing::create(0), type, "virtual_column"});

    ASSERT_TRUE(iterator._materialization_of_virtual_column(&block).ok());
    const auto& result = block.get_by_position(0).column;
    EXPECT_FALSE(is_column_const(*result));
    const auto* nullable = check_and_get_column<ColumnNullable>(result.get());
    ASSERT_NE(nullable, nullptr);
    EXPECT_EQ(nullable->size(), 4);
    EXPECT_TRUE(nullable->only_null());
}

} // namespace doris::segment_v2
