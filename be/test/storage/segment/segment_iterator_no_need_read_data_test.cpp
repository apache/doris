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

#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_variant.h"
#include "exec/common/variant_util.h"
#include "exprs/vexpr_context.h"
#include "exprs/virtual_slot_ref.h"
#include "exprs/vslot_ref.h"
#include "gtest/gtest.h"
#include "storage/segment/mock/mock_segment.h"
#include "storage/segment/segment_iterator.h"
#include "storage/tablet/tablet_schema.h"
#include "util/json/path_in_data.h"

namespace doris::segment_v2 {

TEST(SegmentIteratorNoNeedReadDataTest, extracted_variant_count_on_index) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* root = schema_pb.add_column();
    root->set_unique_id(1);
    root->set_name("data");
    root->set_type("VARIANT");
    root->set_is_key(false);
    root->set_is_nullable(true);
    root->set_variant_max_subcolumns_count(3);
    root->set_variant_max_sparse_column_statistics_size(10000);
    root->set_variant_sparse_hash_shard_count(1);

    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);

    const PathInData path("data", std::vector<std::string> {"items", "content"});
    TabletColumn subcol = variant_util::get_column_by_type(
            make_nullable(std::make_shared<DataTypeVariant>(3)), path.get_path(),
            variant_util::ExtraInfo {.parent_unique_id = 1, .path_info = path});
    tablet_schema->append_column(subcol, TabletSchema::ColumnType::VARIANT);

    const ColumnId subcol_cid = tablet_schema->field_index(*subcol.path_info_ptr());
    ASSERT_GE(subcol_cid, 0);

    // Read schema covers all tablet columns in order, so ordinal == tablet cid.
    auto read_schema = std::make_shared<ReadSchema>(tablet_schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    read_options.push_down_agg_type_opt = TPushAggOp::COUNT_ON_INDEX;
    SegmentIterator iter(std::make_shared<MockSegment>(tablet_schema), read_schema, read_options);
    iter._column_states[subcol_cid].need_read_data = false;
    iter._output_column_uids.emplace(1);

    EXPECT_FALSE(iter._need_read_data(subcol_cid));

    iter._opts.push_down_agg_type_opt = TPushAggOp::NONE;
    EXPECT_TRUE(iter._need_read_data(subcol_cid));
}

TEST(SegmentIteratorNoNeedReadDataTest, extracted_variant_filter_only) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* key = schema_pb.add_column();
    key->set_unique_id(1);
    key->set_name("k");
    key->set_type("INT");
    key->set_is_key(true);
    key->set_is_nullable(false);
    auto* root = schema_pb.add_column();
    root->set_unique_id(2);
    root->set_name("data");
    root->set_type("VARIANT");
    root->set_is_key(false);
    root->set_is_nullable(true);
    root->set_variant_max_subcolumns_count(3);
    root->set_variant_max_sparse_column_statistics_size(10000);
    root->set_variant_sparse_hash_shard_count(1);

    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);

    const PathInData path("data", std::vector<std::string> {"desc"});
    TabletColumn subcol = variant_util::get_column_by_type(
            make_nullable(std::make_shared<DataTypeVariant>(3)), path.get_path(),
            variant_util::ExtraInfo {.parent_unique_id = 2, .path_info = path});
    tablet_schema->append_column(subcol, TabletSchema::ColumnType::VARIANT);

    const ColumnId subcol_cid = tablet_schema->field_index(*subcol.path_info_ptr());
    ASSERT_GE(subcol_cid, 0);

    // Read schema covers all tablet columns in order, so ordinal == tablet cid.
    auto read_schema = std::make_shared<ReadSchema>(tablet_schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    SegmentIterator iter(std::make_shared<MockSegment>(tablet_schema), read_schema, read_options);
    // The index answered every filter on the subcolumn.
    iter._column_states[subcol_cid].need_read_data = false;

    // No output set: which variants are output is unknown, so the subcolumn is read.
    EXPECT_TRUE(iter._need_read_data(subcol_cid));

    // Only the key is output: the subcolumn is used only by the index-answered filter.
    std::set<int32_t> output_columns {1};
    iter._opts.output_columns = &output_columns;
    iter._output_column_uids = output_columns;
    EXPECT_FALSE(iter._need_read_data(subcol_cid));

    // A virtual column may read the subcolumn outside the output set.
    iter._virtual_column_exprs.emplace(0, nullptr);
    EXPECT_TRUE(iter._need_read_data(subcol_cid));
    iter._virtual_column_exprs.clear();

    // A column of the same variant is output, and the output set cannot tell which one.
    iter._output_column_uids.emplace(2);
    EXPECT_TRUE(iter._need_read_data(subcol_cid));
    iter._output_column_uids.erase(2);

    // A filter the index did not answer still needs the values.
    iter._column_states[subcol_cid].need_read_data = true;
    EXPECT_TRUE(iter._need_read_data(subcol_cid));
}

TEST(SegmentIteratorNoNeedReadDataTest, zonemap_always_true_predicate_column) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* key = schema_pb.add_column();
    key->set_unique_id(1);
    key->set_name("k");
    key->set_type("INT");
    key->set_is_key(true);
    key->set_is_nullable(false);

    auto* pred_col = schema_pb.add_column();
    pred_col->set_unique_id(2);
    pred_col->set_name("event_time");
    pred_col->set_type("DATETIMEV2");
    pred_col->set_frac(0);
    pred_col->set_is_key(false);
    pred_col->set_is_nullable(false);

    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);

    // Read schema covers all tablet columns in order, so ordinal == tablet cid.
    auto read_schema = std::make_shared<ReadSchema>(tablet_schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    read_options.zonemap_always_true_pred_cols.emplace(1);
    SegmentIterator iter(std::make_shared<MockSegment>(tablet_schema), read_schema, read_options);

    EXPECT_FALSE(iter._need_read_data(1));

    iter._output_column_uids.emplace(2);
    EXPECT_TRUE(iter._need_read_data(1));

    iter._opts.push_down_agg_type_opt = TPushAggOp::COUNT_ON_INDEX;
    EXPECT_FALSE(iter._need_read_data(1));
}

namespace {

class StubExpr final : public VExpr {
public:
    explicit StubExpr(const DataTypePtr& type,
                      TExprNodeType::type node_type = TExprNodeType::FUNCTION_CALL)
            : VExpr(type, node_type) {}

    const std::string& expr_name() const override {
        static const std::string kName = "stub_expr";
        return kName;
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        return Status::OK();
    }
};

// Observes the parent expression's shared_ptr use_count during traversal right after stack.pop().
// When the only persistent owner is the parent tree (use_count == 1), a loop that retains
// ownership of the popped VExprSPtr by value observes use_count == 2, whereas binding a
// reference to stack.top() and popping immediately drops use_count back to 1.
class LifetimeProbeExpr final : public VExpr {
public:
    LifetimeProbeExpr(const DataTypePtr& type, std::weak_ptr<VExpr> parent_weak,
                      long* observed_use_count)
            : VExpr(type, TExprNodeType::FUNCTION_CALL),
              _parent_weak(std::move(parent_weak)),
              _observed_use_count(observed_use_count) {}

    const std::string& expr_name() const override {
        static const std::string kName = "lifetime_probe_expr";
        return kName;
    }

    bool is_virtual_slot_ref() const override {
        *_observed_use_count = _parent_weak.use_count();
        return false;
    }

    bool is_slot_ref() const override {
        *_observed_use_count = _parent_weak.use_count();
        return false;
    }

    Status execute_column_impl(VExprContext* context, const Block* block, const Selector* selector,
                               size_t count, ColumnPtr& result_column) const override {
        return Status::OK();
    }

private:
    std::weak_ptr<VExpr> _parent_weak;
    long* _observed_use_count = nullptr;
};

} // namespace

TEST(SegmentIteratorNoNeedReadDataTest,
     calculate_common_expr_index_exec_status_multi_level_and_virtual_slot) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    for (int i = 0; i < 4; ++i) {
        auto* col = schema_pb.add_column();
        col->set_unique_id(i + 1);
        col->set_name("c" + std::to_string(i));
        col->set_type("INT");
        col->set_is_key(i == 0);
        col->set_is_nullable(false);
    }

    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);
    auto read_schema = std::make_shared<ReadSchema>(tablet_schema->columns());
    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    SegmentIterator iter(std::make_shared<MockSegment>(tablet_schema), read_schema, read_options);

    auto int_type = std::make_shared<DataTypeInt32>();

    long outer_popped_use_count = 0;
    long inner_popped_use_count = 0;

    // Multi-level regular branch: root -> branch_a -> {slot0, outer_probe, nested_a -> slot1}
    auto slot0 = std::make_shared<VSlotRef>(0, 0, 1, int_type, "c0");
    auto slot1 = std::make_shared<VSlotRef>(1, 1, 2, int_type, "c1");
    auto nested_a = std::make_shared<StubExpr>(int_type);
    nested_a->add_child(slot1);
    auto branch_a = std::make_shared<StubExpr>(int_type);
    branch_a->add_child(slot0);
    branch_a->add_child(
            std::make_shared<LifetimeProbeExpr>(int_type, branch_a, &outer_popped_use_count));
    branch_a->add_child(nested_a);

    // Virtual slot branch:
    // root -> branch_b -> vir_slot_ref -> vir_root -> {slot3, vir_inner -> {slot2, inner_probe}}
    auto slot2 = std::make_shared<VSlotRef>(2, 2, 3, int_type, "c2");
    auto slot3 = std::make_shared<VSlotRef>(3, 3, 4, int_type, "c3");
    auto vir_inner = std::make_shared<StubExpr>(int_type);
    vir_inner->add_child(slot2);
    vir_inner->add_child(
            std::make_shared<LifetimeProbeExpr>(int_type, vir_inner, &inner_popped_use_count));
    auto vir_root = std::make_shared<StubExpr>(int_type);
    vir_root->add_child(slot3);
    vir_root->add_child(vir_inner);

    TExprNode vir_node;
    vir_node.__set_node_type(TExprNodeType::VIRTUAL_SLOT_REF);
    TSlotRef tslot;
    tslot.__set_slot_id(10);
    tslot.__set_is_virtual_slot(true);
    vir_node.__set_slot_ref(tslot);
    TTypeDesc tdesc;
    TTypeNode tnode;
    TScalarType stype;
    stype.__set_type(TPrimitiveType::INT);
    tnode.__set_type(TTypeNodeType::SCALAR);
    tnode.__set_scalar_type(stype);
    tdesc.types.push_back(tnode);
    vir_node.__set_type(tdesc);

    auto vir_slot_ref = std::make_shared<VirtualSlotRef>(vir_node);
    vir_slot_ref->set_virtual_column_expr(vir_root);

    auto branch_b = std::make_shared<StubExpr>(int_type, TExprNodeType::BINARY_PRED);
    branch_b->add_child(vir_slot_ref);

    auto root = std::make_shared<StubExpr>(int_type, TExprNodeType::COMPOUND_PRED);
    root->add_child(branch_a);
    root->add_child(branch_b);

    auto root_ctx = std::make_shared<VExprContext>(root);
    iter._common_expr_ctxs_push_down.push_back(root_ctx);

    VExpr* branch_a_ptr = branch_a.get();
    VExpr* nested_a_ptr = nested_a.get();
    VExpr* branch_b_ptr = branch_b.get();

    // Release test-local strong references so only the expression tree holds branch_a and
    // vir_inner (use_count == 1) before traversal begins.
    branch_a.reset();
    nested_a.reset();
    branch_b.reset();
    vir_inner.reset();
    vir_root.reset();
    vir_slot_ref.reset();
    root.reset();

    iter._calculate_common_expr_index_exec_status();

    // Both walks must retain ownership of the popped VExprSPtr through the loop body.
    EXPECT_EQ(outer_popped_use_count, 2);
    EXPECT_EQ(inner_popped_use_count, 2);

    ASSERT_EQ(iter._common_expr_index_exec_status[0].count(branch_a_ptr), 1);
    EXPECT_FALSE(iter._common_expr_index_exec_status[0][branch_a_ptr]);
    ASSERT_EQ(iter._common_expr_index_exec_status[1].count(nested_a_ptr), 1);
    EXPECT_FALSE(iter._common_expr_index_exec_status[1][nested_a_ptr]);
    ASSERT_EQ(iter._common_expr_index_exec_status[2].count(branch_b_ptr), 1);
    EXPECT_FALSE(iter._common_expr_index_exec_status[2][branch_b_ptr]);
    ASSERT_EQ(iter._common_expr_index_exec_status[3].count(branch_b_ptr), 1);
    EXPECT_FALSE(iter._common_expr_index_exec_status[3][branch_b_ptr]);

    ASSERT_EQ(iter._common_expr_to_slotref_map.count(root_ctx.get()), 1);
    const auto& slot_map = iter._common_expr_to_slotref_map[root_ctx.get()];
    EXPECT_EQ(slot_map.at(0), branch_a_ptr);
    EXPECT_EQ(slot_map.at(1), nested_a_ptr);
    EXPECT_EQ(slot_map.at(2), branch_b_ptr);
    EXPECT_EQ(slot_map.at(3), branch_b_ptr);
}

} // namespace doris::segment_v2
