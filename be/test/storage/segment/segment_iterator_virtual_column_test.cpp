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
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_uuid.h"
#include "exprs/short_circuit_evaluation_expr.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/virtual_column_cache.h"
#include "exprs/virtual_slot_ref.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "storage/olap_common.h"
#include "storage/schema.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_iterator.h"
#include "storage/tablet/tablet_schema.h"

namespace doris::segment_v2 {
namespace {

TabletSchemaSPtr make_tablet_schema() {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* column = schema_pb.add_column();
    column->set_unique_id(0);
    column->set_name("virtual_column");
    column->set_type("DOUBLE");
    column->set_is_key(true);
    column->set_is_nullable(true);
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

    bool is_deterministic() const override { return deterministic; }

    mutable size_t calls = 0;
    bool deterministic = true;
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
    slot->_init_column_reuse();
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
    EXPECT_EQ(iter._common_expr_ctxs_push_down.front()->virtual_column_cache(), nullptr);
}

} // namespace

TEST(SegmentIteratorVirtualColumnTest, PrepareFromDescriptorAndSelectNull) {
    // Let VirtualSlotRef::prepare build both definitions. Setting the flag in
    // the test would hide a missing call to _init_column_reuse in prepare().
    TTupleDescriptorBuilder tuple;
    auto add_slot = [&](const std::string& name, const DataTypePtr& type, int id,
                        const std::vector<TExprNode>& nodes = {}) {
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
    };
    auto str = make_nullable(std::make_shared<DataTypeString>());
    auto flag = std::make_shared<DataTypeUInt8>();
    auto integer = std::make_shared<DataTypeInt32>();
    auto s = add_slot("s", str, 0);
    auto take = add_slot("take", flag, 1);
    auto seconds = add_slot("seconds", integer, 2);
    add_slot("normalized", str, 3, {virtual_function_node("lower", str, {str}), s});
    // IF is eligible on its own. Its ordinary child SLEEP must veto reuse.
    TExprNode no;
    no.__set_node_type(TExprNodeType::BOOL_LITERAL);
    no.__set_type(flag->to_thrift());
    no.__set_is_nullable(false);
    TBoolLiteral literal;
    literal.__set_value(false);
    no.__set_bool_literal(literal);
    add_slot("delay", flag, 4,
             {virtual_function_node("if", flag, {flag, flag, flag}), take,
              virtual_function_node("sleep", flag, {integer}), seconds, no});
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
    block.insert({ColumnUInt8::create(2, 1), flag, "take"});
    block.insert({ColumnInt32::create(2, 0), integer, "seconds"});
    block.insert({ColumnNothing::create(0), str, "normalized"});
    block.insert({ColumnNothing::create(0), flag, "delay"});
    VirtualColumnCache cache(&block, 2);
    for (int id : {3, 4}) {
        auto slot = std::make_shared<VirtualSlotRef>(descriptors->get_slot_descriptor(id));
        VExprContext context(slot);
        auto status = context.prepare(&state, row);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_TRUE(context.open(&state).ok());
        VirtualColumnCache::Scope scope(context, cache);
        ColumnPtr result;
        ASSERT_TRUE(slot->execute_column(&context, &block, nullptr, 2, result).ok());
        ColumnPtr hit;
        if (id == 4) {
            EXPECT_FALSE(slot->can_reuse_column());
            EXPECT_FALSE(cache.lookup(id, nullptr, 2, hit));
            continue;
        }
        ASSERT_TRUE(cache.lookup(id, nullptr, 2, hit));
        EXPECT_EQ(result.get(), hit.get());
        EXPECT_EQ(hit->get_data_at(0).to_string(), "a");
        // The full result is a nullable vector. TRIM needs the constant NULL
        // that LOWER produces when the second branch sees only row 1.
        Selector null_row = {1};
        EXPECT_FALSE(cache.lookup(id, &null_row, 1, hit));
        ASSERT_TRUE(slot->execute_column(&context, &block, &null_row, 1, result).ok());
        ASSERT_TRUE(is_column_const(*result));
        EXPECT_TRUE(result->only_null());
        ASSERT_TRUE(cache.lookup(id, &null_row, 1, hit));
        EXPECT_EQ(result.get(), hit.get());
    }
}

TEST(SegmentIteratorVirtualColumnTest, LimitCapacityAcrossSlotsAndSelectors) {
    // Keep just one byte of data in a column with a larger backing buffer.
    // A filter can leave the same amount of unused space after compaction.
    auto strings = ColumnString::create();
    strings->get_chars().reserve(1024);
    strings->insert_data("x", 1);
    ColumnPtr value = std::move(strings);
    const size_t bytes = value->allocated_bytes();
    ASSERT_GT(bytes, value->byte_size());
    Block block;
    ColumnPtr result;
    // The normal batch budget admits this result. Set only the tracker
    // headroom below the size of the next equal allocation.
    {
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::OTHER,
                                                        "virtual-column-headroom", bytes - 1);
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(tracker);
        VirtualColumnCache limited(&block, 1);
        limited.store(0, nullptr, value);
        EXPECT_FALSE(limited.lookup(0, nullptr, 1, result));
    }
    VirtualColumnCache too_small(&block, 1, bytes - 1);
    too_small.store(0, nullptr, value);
    EXPECT_FALSE(too_small.lookup(0, nullptr, 1, result));

    // Each column fits alone. The selector positions count toward the same limit.
    Selector row = {0};
    VirtualColumnCache cache(&block, 1, 2 * bytes);
    cache.store(0, &row, value);
    ASSERT_TRUE(cache.lookup(0, &row, 1, result));
    cache.store(1, nullptr, value);
    EXPECT_FALSE(cache.lookup(1, nullptr, 1, result));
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
    VirtualColumnCache cache(&block, 2);
    VirtualColumnCache::Scope scope(context, cache);
    ColumnPtr result;
    ASSERT_TRUE(slot->root()->execute_column(&context, &block, nullptr, 2, result).ok());
    EXPECT_EQ(result->get_int(0), 11);
    EXPECT_EQ(result->get_int(1), 21);
    ASSERT_TRUE(slot->root()->execute_column(&context, &block, nullptr, 2, result).ok());
    EXPECT_EQ(add->calls, 1);
    // Each distinct selection runs once. A full vector cannot serve a branch.
    Selector subset = {1};
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(slot->root()->execute_column(&context, &block, &subset, 1, result).ok());
        EXPECT_EQ(result->get_int(0), 21);
    }
    EXPECT_EQ(add->calls, 2);
}

TEST(SegmentIteratorVirtualColumnTest, SleepRunsForEachReference) {
    RuntimeState state;
    auto type = std::make_shared<DataTypeInt32>();
    auto sleep = make_virtual_function("sleep", std::make_shared<DataTypeUInt8>(),
                                       {VSlotRef::create_shared(0, 0, 0, type, "seconds")});
    VExprContext context(sleep);
    ASSERT_TRUE(context.prepare(&state, RowDescriptor {}).ok());
    ASSERT_TRUE(context.open(&state).ok());
    auto slot = make_counting_virtual_ref(sleep, 1);
    Block block;
    // Zero seconds exercises the real implementation without relying on a timer.
    block.insert({ColumnInt32::create(1, 0), type, "seconds"});
    block.insert({ColumnNothing::create(0), sleep->data_type(), "delay"});
    VirtualColumnCache cache(&block, 1);
    VirtualColumnCache::Scope scope(context, cache);
    ColumnPtr result;
    for (int i = 0; i < 2; ++i) {
        ASSERT_TRUE(slot->root()->execute_column(&context, &block, nullptr, 1, result).ok());
        EXPECT_FALSE(result->get_bool(0));
    }
    EXPECT_EQ(sleep->calls, 2);
    EXPECT_FALSE(cache.lookup(1, nullptr, 1, result));
}

TEST(SegmentIteratorVirtualColumnTest, GeneratedUUIDsAreNotReusable) {
    RuntimeState state;
    auto type = std::make_shared<DataTypeUUID>();
    auto timestamp = VSlotRef::create_shared(0, 0, 0, std::make_shared<DataTypeDateTimeV2>(), "ts");
    for (const auto& uuid :
         {make_virtual_function("uuid_v4", type, {}), make_virtual_function("uuid_v7", type, {}),
          make_virtual_function("datetime_to_uuid_v7", make_nullable(type), {timestamp})}) {
        VExprContext context(uuid);
        auto status = context.prepare(&state, RowDescriptor {});
        ASSERT_TRUE(status.ok()) << status;
        auto slot = make_counting_virtual_ref(uuid, 1);
        EXPECT_FALSE(assert_cast<VirtualSlotRef&>(*slot->root()).can_reuse_column());
    }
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

TEST(SegmentIteratorVirtualColumnTest, ReuseFilteredFullColumnUnlessLimitTruncatesOutput) {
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
        // Only the predicate mask is available when preparing the cached column.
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
        ASSERT_EQ(expr->calls, 1);
        ASSERT_TRUE(iter._apply_read_limit_to_selected_rows(&block, iter._selected_size).ok());
        ASSERT_EQ(iter._selected_size, 1);
        ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
        EXPECT_EQ(expr->calls, use_limit ? 2 : 1);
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
        EXPECT_EQ(inner->calls, 1);
        for (int cid : {0, 1}) {
            EXPECT_NE(check_and_get_column<ColumnNothing>(block.get_by_position(cid).column.get()),
                      nullptr);
        }
    }
}

TEST(SegmentIteratorVirtualColumnTest, SelectorOrderAndContent) {
    auto expr = std::make_shared<CountingVirtualColumn>();
    auto ctx = make_counting_virtual_ref(expr);
    Block block;
    block.insert({ColumnNothing::create(0), expr->data_type(), "virtual_column"});
    VirtualColumnCache cache(&block, 4);
    ColumnPtr result;
    auto evaluate = [&](const Selector& selector) {
        VirtualColumnCache::Scope scope(*ctx, cache);
        return ctx->root()->execute_column(ctx.get(), &block, &selector, selector.size(), result);
    };
    Selector selector = {0, 3};
    ASSERT_TRUE(evaluate(selector).ok());
    ASSERT_TRUE(evaluate(Selector {0, 3}).ok());
    EXPECT_EQ(expr->calls, 1);
    selector[0] = 3;
    selector[1] = 0;
    ASSERT_TRUE(evaluate(selector).ok());
    EXPECT_EQ(expr->calls, 2);
    EXPECT_FALSE(result->get_bool(0));
    EXPECT_TRUE(result->get_bool(1));
    ASSERT_TRUE(evaluate(Selector {1, 1}).ok());
    EXPECT_EQ(expr->calls, 3);
    EXPECT_FALSE(result->get_bool(0));
    EXPECT_FALSE(result->get_bool(1));
    // The first two selectors already occupy a full batch of retained rows.
    Selector repeated = {1, 1};
    EXPECT_FALSE(cache.lookup(0, &repeated, 2, result));
}

TEST(SegmentIteratorVirtualColumnTest, SubsetHandoffRequiresExactSurvivors) {
    auto expr = std::make_shared<CountingVirtualColumn>();
    auto ctx = make_counting_virtual_ref(expr);
    Block block;
    block.insert({ColumnNothing::create(0), expr->data_type(), "virtual_column"});
    // Each batch has one final filter. Both filters keep two rows, but only
    // the second one keeps exactly the positions computed by the branch.
    for (bool match : {false, true}) {
        VirtualColumnCache cache(&block, 4);
        Selector selector = {0, 3};
        ColumnPtr result;
        {
            VirtualColumnCache::Scope scope(*ctx, cache);
            ASSERT_TRUE(ctx->root()->execute_column(ctx.get(), &block, &selector, 2, result).ok());
        }
        EXPECT_FALSE(cache.lookup(0, nullptr, 4, result));
        // A full entry must not hide a subset with exactly the surviving rows.
        if (match) {
            cache.store(0, nullptr, ColumnUInt8::create(4, 0));
        }
        IColumn::Filter filter {static_cast<uint8_t>(match), static_cast<uint8_t>(!match), 0, 1};
        cache.prepare_output_columns(filter, 2);
        EXPECT_EQ(block.rows(), 0);
        cache.publish_columns(block);
        ASSERT_EQ(block.rows(), match ? 2 : 0);
    }
    EXPECT_TRUE(block.get_by_position(0).column->get_bool(0));
    EXPECT_FALSE(block.get_by_position(0).column->get_bool(1));
}

TEST(SegmentIteratorVirtualColumnTest, CompactFullResultInOrderWithoutMutatingOtherReaders) {
    for (bool shared : {false, true}) {
        SCOPED_TRACE(shared);
        Block block;
        block.insert({ColumnNothing::create(0), std::make_shared<DataTypeInt64>(), "v"});
        VirtualColumnCache cache(&block, 4);
        auto values = ColumnInt64::create();
        for (int value : {10, 20, 30, 40}) {
            values->insert_value(value);
        }
        ColumnPtr full = std::move(values);
        const auto address = reinterpret_cast<uintptr_t>(full.get());
        cache.store(0, nullptr, full);
        if (!shared) {
            full.reset();
        }
        Selector other = {3, 1};
        cache.store(0, &other, ColumnInt64::create(2, 0));
        cache.prepare_output_columns({0, 1, 0, 1}, 2);
        ASSERT_EQ(block.rows(), 0);
        cache.publish_columns(block);
        const auto& result = block.get_by_position(0).column;
        ASSERT_EQ(result->size(), 2);
        EXPECT_EQ(result->get_int(0), 20);
        EXPECT_EQ(result->get_int(1), 40);
        if (shared) {
            ASSERT_EQ(full->size(), 4);
            EXPECT_EQ(full->get_int(0), 10);
            EXPECT_EQ(full->get_int(2), 30);
        } else {
            EXPECT_EQ(reinterpret_cast<uintptr_t>(result.get()), address);
        }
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
        options.virtual_column_exprs[0] = std::make_shared<VExprContext>(ascii);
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
        iter._common_expr_ctxs_push_down = {predicate, predicate};
        uint16_t rowids[] = {0, 1};
        iter._selected_size = 2;
        ASSERT_TRUE(iter._execute_common_expr(rowids, iter._selected_size, &block).ok());
        ASSERT_EQ(iter._selected_size, 1);
        EXPECT_EQ(ascii->calls, 1);

        // Compact the ASCII result or release it for a dependent slot before filtering s.
        const auto& input = assert_cast<const ColumnNullable&>(*block.get_by_position(1).column);
        const auto& data = assert_cast<const ColumnString&>(input.get_nested_column());
        ASSERT_EQ(input.size(), 1);
        EXPECT_FALSE(input.is_null_at(0));
        EXPECT_EQ(data.get_data_at(0).to_string(), "a");
        EXPECT_EQ(reinterpret_cast<uintptr_t>(data.get_chars().data()), address);
        if (!nested) {
            ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
            EXPECT_EQ(ascii->calls, 1);
            const auto& code = block.get_by_position(0).column;
            ASSERT_EQ(code->size(), 1);
            EXPECT_FALSE(code->is_null_at(0));
            EXPECT_EQ(assert_cast<const ColumnNullable&>(*code).get_nested_column().get_int(0), 97);
        }
    }
}

TEST(SegmentIteratorVirtualColumnTest, ShortCircuitLowerReusesOnlyMatchingSurvivors) {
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
        // Bind the definition to the filter context before checking its reuse property.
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

        // [0, 2] can reuse ["b", "c"]. Recompute for [1, 2] or [0].
        ASSERT_TRUE(iter._apply_read_limit_to_selected_rows(&block, iter._selected_size).ok());
        ASSERT_TRUE(iter._materialization_of_virtual_column(&block).ok());
        EXPECT_EQ(output->calls, match && !limit ? 0 : 1);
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
    VirtualColumnCache cache(&block, 4);
    ColumnPtr result;
    auto evaluate = [&]() {
        VirtualColumnCache::Scope scope(*outer, cache);
        return outer->root()->execute_column(outer.get(), &block, nullptr, 4, result);
    };
    expr->fail = true;
    EXPECT_FALSE(evaluate().ok());
    EXPECT_EQ(outer->virtual_column_cache(), nullptr);
    EXPECT_FALSE(cache.lookup(0, nullptr, 4, result));
    EXPECT_FALSE(cache.lookup(1, nullptr, 4, result));
    expr->fail = false;
    ASSERT_TRUE(evaluate().ok());
    EXPECT_EQ(expr->calls, 2);
    Selector subset = {3, 2, 2};
    EXPECT_FALSE(cache.lookup(0, &subset, 3, result));
    {
        VirtualColumnCache::Scope scope(*outer, cache);
        ASSERT_TRUE(outer->root()->execute_column(outer.get(), &block, &subset, 3, result).ok());
    }
    ASSERT_TRUE(cache.lookup(0, &subset, 3, result));
    EXPECT_FALSE(result->get_bool(0));
    EXPECT_TRUE(result->get_bool(1));
    EXPECT_TRUE(result->get_bool(2));
    ASSERT_TRUE(evaluate().ok());
    EXPECT_EQ(expr->calls, 3);
}

TEST(SegmentIteratorVirtualColumnTest, DifferentBlockOrInputSizeBypassesCache) {
    auto expr = std::make_shared<CountingVirtualColumn>();
    auto ctx = make_counting_virtual_ref(expr);
    Block block;
    Block other;
    block.insert({ColumnNothing::create(0), expr->data_type(), "virtual_column"});
    other.insert({ColumnNothing::create(0), expr->data_type(), "virtual_column"});
    VirtualColumnCache cache(&block, 4);
    VirtualColumnCache::Scope scope(*ctx, cache);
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

TEST(SegmentIteratorVirtualColumnTest, VolatileDefinitionIsNotSharedThroughNestedSlot) {
    auto expr = std::make_shared<CountingVirtualColumn>();
    expr->deterministic = false;
    auto inner = make_counting_virtual_ref(expr);
    auto outer = make_counting_virtual_ref(inner->root(), 1);
    Block block;
    block.insert({ColumnNothing::create(0), expr->data_type(), "inner"});
    block.insert({ColumnNothing::create(0), expr->data_type(), "outer"});
    VirtualColumnCache cache(&block, 4);
    VirtualColumnCache::Scope scope(*outer, cache);
    ColumnPtr result;
    for (size_t i = 0; i < 2; ++i) {
        ASSERT_TRUE(outer->root()->execute_column(outer.get(), &block, nullptr, 4, result).ok());
    }
    EXPECT_EQ(expr->calls, 2);
    EXPECT_FALSE(cache.lookup(0, nullptr, 4, result));
    EXPECT_FALSE(cache.lookup(1, nullptr, 4, result));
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
    for (bool subset : {false, true}) {
        SCOPED_TRACE(subset);
        SegmentIterator iter(segment, read_schema, options);
        iter._virtual_column_exprs[0] = std::make_shared<VExprContext>(literal);
        Block block;
        block.insert({ColumnNothing::create(0), type, "virtual_column"});
        VirtualColumnCache cache(&block, 3);
        Selector selected = {0, 2};
        {
            VirtualColumnCache::Scope scope(*ctx, cache);
            ColumnPtr result;
            ASSERT_TRUE(ctx->root()
                                ->execute_column(ctx.get(), &block, subset ? &selected : nullptr,
                                                 subset ? 2 : 3, result)
                                .ok());
            ASSERT_TRUE(cache.lookup(0, subset ? &selected : nullptr, subset ? 2 : 3, result));
            ASSERT_TRUE(is_column_const(*result));
            ASSERT_EQ(result->size(), subset ? 2 : 3);
        }
        // Compact the full constant or transfer the matching subset without expansion.
        IColumn::Filter filter {1, 0, 1};
        iter._selected_size = 2;
        cache.prepare_output_columns(filter, iter._selected_size);
        cache.publish_columns(block);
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
