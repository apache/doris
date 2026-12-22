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
#include "core/column/column_vector.h"
#include "core/data_type/data_type_decimal.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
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
#include "storage/olap_common.h"
#include "storage/schema.h"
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

    Status execute_column_impl(VExprContext*, const Block*, const Selector* selector, size_t count,
                               ColumnPtr& result) const override {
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

TEST(SegmentIteratorVirtualColumnTest, PreserveSeededRandomStateAcrossBatches) {
    // Older plans can use the same slot v = k + RAND(1) in two predicates.
    // Preparing each reference from the descriptor creates two independent generators.
    auto number = std::make_shared<DataTypeFloat64>();
    auto bigint = std::make_shared<DataTypeInt64>();
    auto boolean = std::make_shared<DataTypeUInt8>();
    TTupleDescriptorBuilder tuple;
    auto k = add_test_slot(tuple, "k", number, 0);
    TIntLiteral literal;
    literal.__set_value(1);
    TExprNode seed;
    seed.__set_node_type(TExprNodeType::INT_LITERAL);
    seed.__set_type(bigint->to_thrift());
    seed.__set_is_nullable(false);
    seed.__set_int_literal(literal);
    add_test_slot(tuple, "v", number, 1,
                  {virtual_function_node("add", number, {number, number}), k,
                   virtual_function_node("random", number, {bigint}), seed});
    add_test_slot(tuple, "lo", number, 2);
    TDescriptorTableBuilder builder;
    tuple.build(&builder);
    ObjectPool pool;
    DescriptorTbl* descriptors = nullptr;
    auto table = builder.desc_tbl();
    ASSERT_TRUE(DescriptorTbl::create(&pool, table, &descriptors).ok());
    RuntimeState state;
    state.set_desc_tbl(descriptors);
    RowDescriptor row(*descriptors, {0});

    auto first = std::make_shared<VirtualSlotRef>(descriptors->get_slot_descriptor(1));
    auto second = std::make_shared<VirtualSlotRef>(descriptors->get_slot_descriptor(1));
    auto lo = VSlotRef::create_shared(2, 2, 2, number, "lo");
    // k is zero. A third generator with the same seed must match v on every row.
    // This avoids hard-coding the random sequence of a particular standard library.
    auto control = make_virtual_function(
            "random", number,
            {VLiteral::create_shared(bigint, Field::create_field<TYPE_BIGINT>(1))});
    VExprContextSPtrs predicates {
            std::make_shared<VExprContext>(make_virtual_function("ge", boolean, {first, lo})),
            std::make_shared<VExprContext>(
                    make_virtual_function("eq", boolean, {second, control}))};
    for (auto& predicate : predicates) {
        ASSERT_TRUE(predicate->prepare(&state, row).ok());
        ASSERT_TRUE(predicate->open(&state).ok());
    }
    auto schema = make_tablet_schema(3);
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    options.virtual_column_exprs[1] =
            std::make_shared<VExprContext>(first->get_virtual_column_expr());
    SegmentIterator iter(segment, read_schema, options);
    iter._init_virtual_column_exprs();
    iter._common_expr_ctxs_push_down = predicates;
    iter._common_expr_ordinals = {0, 2};
    // Batch one passes both predicates. Reuse would skip the second slot's generator.
    // Batch two drops one row, so the second predicate must evaluate its own slot.
    for (uint16_t rows : {1, 2}) {
        auto bounds = ColumnFloat64::create(rows, 0);
        if (rows == 2) {
            bounds->get_data()[1] = 2;
        }
        Block block;
        block.insert({ColumnFloat64::create(rows, 0), number, "k"});
        block.insert({ColumnNothing::create(0), number, "v"});
        block.insert({std::move(bounds), number, "lo"});
        uint16_t rowids[] = {0, 1};
        iter._selected_size = rows;
        ASSERT_TRUE(iter._execute_common_expr(rowids, iter._selected_size, &block).ok());
        ASSERT_EQ(iter._selected_size, 1) << "batch size " << rows;
        EXPECT_EQ(rowids[0], 0);
    }
}

TEST(SegmentIteratorVirtualColumnTest, PreserveExclusiveNullableDecimalForRound) {
    // Two different flags make IF build a fresh column. One NULL triggers payload
    // normalization in ROUND and one value prevents the all-NULL shortcut.
    RuntimeState state;
    auto boolean = std::make_shared<DataTypeUInt8>();
    auto decimal = std::make_shared<DataTypeDecimal256>(76, 2);
    auto type = make_nullable(decimal);
    auto choose = make_virtual_function("if", type,
                                        {VSlotRef::create_shared(0, 0, 0, boolean, "take"),
                                         VSlotRef::create_shared(1, 1, 1, type, "x"),
                                         VSlotRef::create_shared(2, 2, 2, type, "y")});
    VExprContext context(choose);
    ASSERT_TRUE(context.prepare(&state, RowDescriptor {}).ok());
    ASSERT_TRUE(context.open(&state).ok());
    Block block;
    auto flags = ColumnUInt8::create(2, 0);
    flags->get_data()[0] = 1;
    block.insert({std::move(flags), boolean, "take"});
    for (const auto* name : {"x", "y"}) {
        auto data = decimal->create_column();
        data->insert_many_defaults(2);
        auto nulls = ColumnUInt8::create(2, 0);
        nulls->get_data()[0] = 1;
        block.insert({ColumnNullable::create(std::move(data), std::move(nulls)), type, name});
    }
    block.insert({ColumnNothing::create(0), type, "v"});
    auto slot = make_counting_virtual_ref(choose, 3);
    ScanBatchVirtualColumns columns(&block, 2);
    ScanBatchVirtualColumns::Scope scope(context, columns);
    ColumnPtr result;
    ASSERT_TRUE(slot->root()->execute_column(&context, &block, nullptr, 2, result).ok());
    ColumnWithTypeAndName arg {std::move(result), type, "v"};
    const auto info = arg.get_nullable_column_info();
    ASSERT_TRUE(info.has_null);
    ASSERT_FALSE(info.only_null);
    // Save only the address. Holding a ColumnPtr here would itself trigger a copy.
    const auto* original = &assert_cast<const ColumnNullable&>(*arg.column).get_nested_column();
    auto normalized = arg.unnest_nullable(info, true);
    EXPECT_EQ(normalized.column.get(), original);
}

TEST(SegmentIteratorVirtualColumnTest, ReleaseOnlyVariableResultBeforeNextEvaluation) {
    Block block;
    constexpr size_t bytes = 8 * 1024 * 1024 + 1;
    ScanBatchVirtualColumns columns(&block, 1);
    auto wide = ColumnString::create();
    wide->insert_data(std::string(bytes, 'x').data(), bytes);
    ColumnPtr full = std::move(wide);
    columns.store(1, ColumnUInt8::create(1, 42));
    columns.store(0, full);
    ColumnPtr result;
    ASSERT_TRUE(columns.lookup(0, result));
    EXPECT_EQ(result.get(), full.get());
    ASSERT_TRUE(columns.lookup(1, result));
    EXPECT_EQ(result->get_int(0), 42);
    // A hit on either slot keeps both results. Evaluating another definition
    // releases the string while the fixed-width column can still be reused.
    columns.release_variable_column();
    EXPECT_TRUE(full->is_exclusive());
    EXPECT_FALSE(columns.lookup(0, result));
    ASSERT_TRUE(columns.lookup(1, result));
    EXPECT_EQ(result->get_int(0), 42);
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
        uint16_t rowids[] = {3, 11};
        iter._selected_size = 2;
        ASSERT_TRUE(iter._execute_common_expr(rowids, iter._selected_size, &block).ok());
        EXPECT_EQ(iter._selected_size, 2);
        EXPECT_EQ(rowids[0], 3);
        EXPECT_EQ(rowids[1], 11);
        EXPECT_EQ(first->calls, batch);
        EXPECT_EQ(second->calls, 0);
        ASSERT_NO_FATAL_FAILURE(check_projected_column(iter, block, output));
    }
}

TEST(SegmentIteratorVirtualColumnTest, ReevaluateAfterFilteringOrLimit) {
    auto schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    for (bool use_limit : {false, true}) {
        SCOPED_TRACE(use_limit);
        StorageReadOptions options(stats);
        options.read_limit = use_limit ? 1 : 0;
        SegmentIterator iter(segment, read_schema, options);
        // Two rows suffice. Either the predicate removes row 1 or the limit does.
        auto expr = std::make_shared<CountingVirtualColumn>();
        expr->keep_all = use_limit;
        auto ref = make_counting_virtual_ref(expr);
        iter._common_expr_ctxs_push_down = {ref, ref};
        iter._virtual_column_exprs[0] = std::make_shared<VExprContext>(expr);
        Block block;
        block.insert({ColumnNothing::create(0), expr->data_type(), "virtual_column"});
        uint16_t rowids[] = {0, 1};
        iter._selected_size = 2;
        ASSERT_TRUE(iter._execute_common_expr(rowids, iter._selected_size, &block).ok());
        // A selective predicate releases the batch before the next conjunct.
        const size_t predicate_calls = use_limit ? 1 : 2;
        ASSERT_EQ(expr->calls, predicate_calls);
        ASSERT_TRUE(iter._apply_read_limit_to_selected_rows(&block, iter._selected_size).ok());
        ASSERT_EQ(iter._selected_size, 1);
        ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
        EXPECT_EQ(expr->calls, predicate_calls + 1);
        ASSERT_EQ(block.rows(), 1);
        EXPECT_TRUE(block.get_by_position(0).column->get_bool(0));
    }
}

TEST(SegmentIteratorVirtualColumnTest, PreserveNestedMaterializationOrder) {
    auto schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    for (bool wrapped : {false, true}) {
        SCOPED_TRACE(wrapped);
        StorageReadOptions options(stats);
        auto inner = std::make_shared<CountingVirtualColumn>();
        auto ref = make_counting_virtual_ref(inner);
        // Column 1 depends on column 0. Cover both a direct reference and
        // NOT(column 0). A root-only check misses the function argument.
        options.virtual_column_exprs[0] = std::make_shared<VExprContext>(inner);
        options.virtual_column_exprs[1] = ref;
        auto predicate = ref;
        if (wrapped) {
            auto parent = make_virtual_function("not", inner->data_type(), {ref->root()});
            options.virtual_column_exprs[1] = std::make_shared<VExprContext>(parent);
        } else {
            predicate = make_counting_virtual_ref(ref->root(), 1);
        }
        SegmentIterator iter(segment, read_schema, options);
        iter._init_virtual_column_exprs();
        iter._common_expr_ctxs_push_down = {predicate, predicate};
        Block block;
        block.insert({ColumnNothing::create(0), inner->data_type(), "inner"});
        block.insert({ColumnNothing::create(0), inner->data_type(), "outer"});
        uint16_t rowids[] = {0};
        iter._selected_size = 1;
        ASSERT_TRUE(iter._execute_common_expr(rowids, iter._selected_size, &block).ok());
        ASSERT_EQ(iter._selected_size, 1);
        EXPECT_EQ(inner->calls, 2);
        for (int cid : {0, 1}) {
            EXPECT_NE(check_and_get_column<ColumnNothing>(block.get_by_position(cid).column.get()),
                      nullptr);
        }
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

TEST(SegmentIteratorVirtualColumnTest, PreserveSleepCallsFromOlderPlans) {
    RuntimeState state;
    auto schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    auto number = std::make_shared<DataTypeInt32>();
    auto boolean = std::make_shared<DataTypeUInt8>();
    for (bool wrapped : {false, true}) {
        SCOPED_TRACE(wrapped);
        auto sleep = make_virtual_function("sleep", boolean,
                                           {VSlotRef::create_shared(1, 1, 1, number, "seconds")});
        auto definition = wrapped ? make_virtual_function("not", boolean, {sleep}) : sleep;
        auto ref = make_counting_virtual_ref(definition)->root();
        assert_cast<VirtualSlotRef&>(*ref)._slot_id = -1;
        auto predicate = std::make_shared<VExprContext>(definition);
        ASSERT_TRUE(definition->prepare(&state, RowDescriptor {}, predicate.get()).ok());
        predicate->set_root(wrapped ? ref : make_virtual_function("not", boolean, {ref}));
        ASSERT_TRUE(predicate->prepare(&state, RowDescriptor {}).ok());
        ASSERT_TRUE(predicate->open(&state).ok());

        StorageReadOptions options(stats);
        auto& projection = options.virtual_column_exprs[0];
        ASSERT_TRUE(predicate->clone(&state, projection).ok());
        projection->set_root(definition);
        SegmentIterator iter(segment, read_schema, options);
        iter._init_virtual_column_exprs();
        iter._common_expr_ctxs_push_down = {predicate};
        iter._common_expr_ordinals = {1};
        Block block;
        block.insert({ColumnNothing::create(0), boolean, "result"});
        block.insert({ColumnInt32::create(1, 0), number, "seconds"});
        uint16_t rowids[] = {0};
        iter._selected_size = 1;
        ASSERT_TRUE(iter._execute_common_expr(rowids, iter._selected_size, &block).ok());
        ASSERT_EQ(iter._selected_size, 1);
        ASSERT_EQ(sleep->calls, 1);
        ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
        EXPECT_EQ(sleep->calls, 2);
        EXPECT_EQ(block.get_by_position(0).column->get_bool(0), wrapped);
    }
}

TEST(SegmentIteratorVirtualColumnTest, FilterSharedStringInputOnce) {
    RuntimeState state;
    auto schema = make_tablet_schema(2);
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    auto text = std::make_shared<DataTypeString>();
    auto number = std::make_shared<DataTypeInt32>();
    auto boolean = std::make_shared<DataTypeUInt8>();
    Block block;
    block.insert({ColumnNothing::create(0), text, "left"});
    block.insert({ColumnNothing::create(0), text, "right"});
    auto strings = ColumnString::create();
    std::string wide(65536, 'x');
    strings->insert_data("a", 1);
    strings->insert_data(wide.data(), wide.size());
    const auto address = reinterpret_cast<uintptr_t>(strings->get_chars().data());
    block.insert({std::move(strings), text, "s"});
    VExprContextSPtrs predicates;
    for (int cid : {0, 1}) {
        int flag = 3 + cid;
        block.insert({ColumnUInt8::create(2, 1), boolean, "flag" + std::to_string(cid)});
        // IF with identical branches forwards the input pointer. Different
        // branches would clone the selected string even for a uniform flag.
        auto input = VSlotRef::create_shared(2, 2, 2, text, "s");
        auto choose = make_virtual_function(
                "if", text,
                {VSlotRef::create_shared(flag, flag, flag, boolean, "flag"), input, input});
        auto predicate = std::make_shared<VExprContext>(choose);
        ASSERT_TRUE(choose->prepare(&state, RowDescriptor {}, predicate.get()).ok());
        auto ref = make_counting_virtual_ref(choose, cid)->root();
        assert_cast<VirtualSlotRef&>(*ref)._slot_id = -1;
        auto length = make_virtual_function("length", number, {ref});
        auto one = VLiteral::create_shared(number, Field::create_field<TYPE_INT>(1));
        predicate->set_root(make_virtual_function("gt", boolean, {length, one}));
        ASSERT_TRUE(predicate->prepare(&state, RowDescriptor {}).ok());
        ASSERT_TRUE(predicate->open(&state).ok());
        auto& projection = options.virtual_column_exprs[cid];
        ASSERT_TRUE(predicate->clone(&state, projection).ok());
        projection->set_root(choose);
        predicates.push_back(predicate);
    }
    SegmentIterator iter(segment, read_schema, options);
    iter._init_virtual_column_exprs();
    iter._common_expr_ctxs_push_down = predicates;
    iter._common_expr_ordinals = {2, 3, 4};
    uint16_t rowids[] = {0, 1};
    iter._selected_size = 2;
    ASSERT_TRUE(iter._execute_common_expr(rowids, iter._selected_size, &block).ok());
    ASSERT_EQ(iter._selected_size, 1);
    ASSERT_EQ(rowids[0], 1);
    ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
    for (int cid : {0, 1, 2}) {
        const auto& column = block.get_by_position(cid).column;
        ASSERT_EQ(column->size(), 1);
        EXPECT_EQ(column->get_data_at(0).to_string(), wide);
        EXPECT_EQ(reinterpret_cast<uintptr_t>(column->get_data_at(0).data), address);
    }
}

TEST(SegmentIteratorVirtualColumnTest, ReleaseSharedNullMapBeforeFilteringStrings) {
    RuntimeState state;
    auto schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    auto text = make_nullable(std::make_shared<DataTypeString>());
    auto number = std::make_shared<DataTypeInt32>();
    auto boolean = make_nullable(std::make_shared<DataTypeUInt8>());
    for (bool nested : {false, true}) {
        SCOPED_TRACE(nested);
        auto ascii = make_virtual_function("ascii", make_nullable(number),
                                           {VSlotRef::create_shared(1, 1, 1, text, "s")});
        auto predicate = std::make_shared<VExprContext>(ascii);
        ASSERT_TRUE(ascii->prepare(&state, RowDescriptor {}, predicate.get()).ok());
        auto ref = make_counting_virtual_ref(ascii);
        // The test supplies the slot definition directly. Skip descriptor lookup.
        assert_cast<VirtualSlotRef&>(*ref->root())._slot_id = -1;
        auto zero = VLiteral::create_shared(number, Field::create_field<TYPE_INT>(0));
        predicate->set_root(make_virtual_function("gt", boolean, {ref->root(), zero}));
        ASSERT_TRUE(predicate->prepare(&state, RowDescriptor {}).ok());
        ASSERT_TRUE(predicate->open(&state).ok());

        StorageReadOptions options(stats);
        auto& projection = options.virtual_column_exprs[0];
        ASSERT_TRUE(predicate->clone(&state, projection).ok());
        projection->set_root(ascii);
        Block block;
        block.insert({ColumnNothing::create(0), ascii->data_type(), "code"});
        // ASCII shares the NULL map of s. Keep only the address. A ColumnPtr
        // in this test would itself force the filter to copy the string.
        auto strings = ColumnString::create();
        strings->insert_data("a", 1);
        strings->insert_default();
        const auto address = reinterpret_cast<uintptr_t>(strings->get_chars().data());
        auto nulls = ColumnUInt8::create(2, 0);
        nulls->get_data()[1] = 1;
        block.insert({ColumnNullable::create(std::move(strings), std::move(nulls)), text, "s"});
        if (nested) {
            options.virtual_column_exprs[2] = ref;
            block.insert({ColumnNothing::create(0), ascii->data_type(), "outer"});
        }
        SegmentIterator iter(segment, read_schema, options);
        iter._init_virtual_column_exprs();
        iter._common_expr_ordinals = {1};
        iter._common_expr_ctxs_push_down = {predicate};
        uint16_t rowids[] = {0, 1};
        iter._selected_size = 2;
        ASSERT_TRUE(iter._execute_common_expr(rowids, iter._selected_size, &block).ok());
        ASSERT_EQ(iter._selected_size, 1);
        EXPECT_EQ(ascii->calls, 1);

        // Release the shared NULL map before filtering s in place.
        const auto& input = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& data = assert_cast<const ColumnString&>(input.get_nested_column());
        ASSERT_EQ(input.size(), 1);
        EXPECT_FALSE(input.is_null_at(0));
        EXPECT_EQ(data.get_data_at(0).to_string(), "a");
        EXPECT_EQ(reinterpret_cast<uintptr_t>(data.get_chars().data()), address);
        if (!nested) {
            ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
            EXPECT_EQ(ascii->calls, 2);
            const auto& code = block.get_by_position(0).column;
            ASSERT_EQ(code->size(), 1);
            EXPECT_FALSE(code->is_null_at(0));
            EXPECT_EQ(assert_cast<const ColumnNullable&>(*code).get_nested_column().get_int(0), 97);
        }
    }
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
        uint16_t rowids[] = {3, 7, 11};
        iter._selected_size = 3;
        ASSERT_TRUE(iter._execute_common_expr(rowids, iter._selected_size, &block).ok());
        ASSERT_EQ(iter._selected_size, 2);
        EXPECT_EQ(rowids[0], match ? 3 : 7);
        EXPECT_EQ(rowids[1], 11);
        EXPECT_EQ(lower->calls, 1);

        // The projection must evaluate LOWER even when exactly rows [0, 2] survive.
        ASSERT_TRUE(iter._apply_read_limit_to_selected_rows(&block, iter._selected_size).ok());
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

TEST(SegmentIteratorVirtualColumnTest, KeepConstantsCompactUntilFinalRowCount) {
    auto schema = make_tablet_schema();
    auto segment = std::make_shared<Segment>(0, RowsetId(), schema, InvertedIndexFileInfo());
    auto read_schema = std::make_shared<::doris::ReadSchema>(schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    options.read_limit = 1;
    auto type = std::make_shared<DataTypeNullable>(std::make_shared<DataTypeFloat64>());
    auto literal = std::make_shared<VLiteral>(type, Field());
    auto ctx = make_counting_virtual_ref(literal);
    // A compact NULL exposes the same premature expansion as a large string.
    // Check the column type at both boundaries without allocating gigabytes.
    SegmentIterator iter(segment, read_schema, options);
    iter._virtual_column_exprs[0] = std::make_shared<VExprContext>(literal);
    Block block;
    block.insert({ColumnNothing::create(0), type, "virtual_column"});
    ScanBatchVirtualColumns columns(&block, 3);
    {
        ScanBatchVirtualColumns::Scope scope(*ctx, columns);
        ColumnPtr result;
        ASSERT_TRUE(ctx->root()->execute_column(ctx.get(), &block, nullptr, 3, result).ok());
        ASSERT_TRUE(columns.lookup(0, result));
        ASSERT_TRUE(is_column_const(*result));
        ASSERT_EQ(result->size(), 3);
    }
    iter._selected_size = 3;
    columns.publish_columns(block);
    const auto& column = block.get_by_position(0).column;
    ASSERT_TRUE(is_column_const(*column));
    ASSERT_EQ(column->size(), iter._selected_size);

    // The limit trims the compact result before the final expansion.
    ASSERT_TRUE(iter._apply_read_limit_to_selected_rows(&block, iter._selected_size).ok());
    ASSERT_EQ(iter._selected_size, 1);
    ASSERT_TRUE(is_column_const(*column));
    ASSERT_EQ(column->size(), 1);
    ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
    ASSERT_NE(check_and_get_column<ColumnNullable>(column.get()), nullptr);
    EXPECT_EQ(column->size(), 1);
    EXPECT_TRUE(column->only_null());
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
    iterator._selected_size = 4;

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
