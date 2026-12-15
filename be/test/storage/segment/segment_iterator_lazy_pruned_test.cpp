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

#include <memory>
#include <string>
#include <vector>

#include "common/cast_set.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/field.h"
#include "storage/olap_common.h"
#include "storage/predicate/comparison_predicate.h"
#include "storage/predicate/null_predicate.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/tablet/tablet_schema.h"

// and the small amount of state it consumes. This mirrors the existing
// segment_iterator_* white-box tests.
#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#include "storage/segment/segment_iterator.h"
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

namespace doris::segment_v2 {
namespace {

class TrackingLazyColumnIterator final : public ColumnIterator {
public:
    explicit TrackingLazyColumnIterator(bool uses_page_read_ahead = false)
            : _uses_page_read_ahead(uses_page_read_ahead) {}

    bool uses_page_read_ahead() const override { return _uses_page_read_ahead; }

    Status seek_to_ordinal(ordinal_t ord) override {
        seek_ordinals.push_back(ord);
        return Status::OK();
    }

    Status read_by_rowids(const rowid_t* rowids, const size_t count,
                          MutableColumnPtr& dst) override {
        read_phases.push_back(_read_phase);
        read_rowids.assign(rowids, rowids + count);
        ++read_by_rowids_count;

        auto& int_column = assert_cast<ColumnVector<TYPE_INT>&>(*dst);
        for (size_t i = 0; i < count; ++i) {
            int_column.insert_value(cast_set<int32_t>(rowids[i]));
        }
        return Status::OK();
    }

    void finalize_lazy_phase(MutableColumnPtr& dst) override {
        finalize_phases.push_back(_read_phase);
        ++finalize_count;
    }

    ordinal_t get_current_ordinal() const override { return 0; }

    ReadPhase phase() const { return _read_phase; }

    std::vector<ordinal_t> seek_ordinals;
    std::vector<rowid_t> read_rowids;
    std::vector<ReadPhase> read_phases;
    std::vector<ReadPhase> finalize_phases;
    int read_by_rowids_count = 0;
    int finalize_count = 0;

private:
    const bool _uses_page_read_ahead;
};

TabletSchemaSPtr make_tablet_schema() {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* col = schema_pb.add_column();
    col->set_unique_id(0);
    col->set_name("c0");
    col->set_type("INT");
    col->set_is_key(true);
    col->set_is_nullable(false);

    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);
    return tablet_schema;
}

TabletSchemaSPtr make_multi_int_tablet_schema(int column_count) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    for (int i = 0; i < column_count; ++i) {
        auto* col = schema_pb.add_column();
        col->set_unique_id(i);
        col->set_name("c" + std::to_string(i));
        col->set_type("INT");
        col->set_is_key(true);
        col->set_is_nullable(false);
    }
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);
    return tablet_schema;
}

// Read schema covers all tablet columns in order, so ordinal == tablet cid.
ReadSchemaSPtr make_read_schema(const TabletSchemaSPtr& tablet_schema) {
    return std::make_shared<ReadSchema>(tablet_schema->columns());
}

Block make_int_block() {
    Block block;
    block.insert({ColumnInt32::create(), std::make_shared<DataTypeInt32>(), "c0"});
    return block;
}

} // namespace

class SegmentIteratorLazyPrunedTest : public ::testing::Test {
protected:
    void SetUp() override {
        _tablet_schema = make_tablet_schema();
        _read_schema = make_read_schema(_tablet_schema);
    }

    std::unique_ptr<SegmentIterator> make_iter(TrackingLazyColumnIterator** tracking_iter) {
        StorageReadOptions opts(_stats);
        auto iter = std::make_unique<SegmentIterator>(nullptr, _read_schema, opts);
        iter->_lazy_pruned_ordinals.push_back(0);
        iter->_column_iterators.resize(1);

        auto column_iter = std::make_unique<TrackingLazyColumnIterator>();
        *tracking_iter = column_iter.get();
        iter->_column_iterators[0] = std::move(column_iter);
        return iter;
    }

    TabletSchemaSPtr _tablet_schema;
    ReadSchemaSPtr _read_schema;
    OlapReaderStatistics _stats;
};

TEST_F(SegmentIteratorLazyPrunedTest, readsSelectedRowidsInLazyPhaseAndRestoresPhase) {
    TrackingLazyColumnIterator* tracking_iter = nullptr;
    auto iter = make_iter(&tracking_iter);
    iter->_selected_size = 2;
    iter->_block_rowids = {10, 20, 30, 40};
    iter->_sel_rowid_idx = {2, 0};

    auto block = make_int_block();
    auto st = iter->_read_lazy_pruned_columns(&block);
    ASSERT_TRUE(st.ok()) << st.to_string();

    EXPECT_EQ(tracking_iter->read_by_rowids_count, 1);
    EXPECT_EQ(tracking_iter->finalize_count, 1);
    EXPECT_EQ(tracking_iter->read_rowids, (std::vector<rowid_t> {30, 10}));
    EXPECT_EQ(tracking_iter->read_phases,
              (std::vector<ColumnIterator::ReadPhase> {ColumnIterator::ReadPhase::LAZY}));
    EXPECT_EQ(tracking_iter->finalize_phases,
              (std::vector<ColumnIterator::ReadPhase> {ColumnIterator::ReadPhase::LAZY}));
    EXPECT_EQ(tracking_iter->phase(), ColumnIterator::ReadPhase::NORMAL);

    const auto& result =
            assert_cast<const ColumnVector<TYPE_INT>&>(*block.get_by_position(0).column);
    ASSERT_EQ(result.size(), 2);
    EXPECT_EQ(result.get_data()[0], 30);
    EXPECT_EQ(result.get_data()[1], 10);
}

TEST_F(SegmentIteratorLazyPrunedTest, emptySelectionStillFinalizesLazyPlaceholders) {
    TrackingLazyColumnIterator* tracking_iter = nullptr;
    auto iter = make_iter(&tracking_iter);
    iter->_selected_size = 0;

    auto block = make_int_block();
    auto st = iter->_read_lazy_pruned_columns(&block);
    ASSERT_TRUE(st.ok()) << st.to_string();

    EXPECT_EQ(tracking_iter->read_by_rowids_count, 0);
    EXPECT_EQ(tracking_iter->finalize_count, 1);
    EXPECT_EQ(tracking_iter->finalize_phases,
              (std::vector<ColumnIterator::ReadPhase> {ColumnIterator::ReadPhase::LAZY}));
    EXPECT_EQ(tracking_iter->phase(), ColumnIterator::ReadPhase::NORMAL);
    EXPECT_EQ(block.get_by_position(0).column->size(), 0);
}

TEST_F(SegmentIteratorLazyPrunedTest, splitsShortCircuitOnlyColumnsFromFirstRead) {
    auto tablet_schema = make_multi_int_tablet_schema(7);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._col_predicates = {ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                                    0, "c0", Field::create_field<TYPE_INT>(1)),
                            NullPredicate::create_shared(1, "c1", false, TYPE_INT),
                            ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                                    2, "c2", Field::create_field<TYPE_INT>(2)),
                            NullPredicate::create_shared(2, "c2", false, TYPE_INT),
                            NullPredicate::create_shared(3, "c3", false, TYPE_INT),
                            NullPredicate::create_shared(4, "c4", false, TYPE_INT),
                            NullPredicate::create_shared(1, "c1", false, TYPE_INT),
                            NullPredicate::create_shared(4, "c4", false, TYPE_INT),
                            NullPredicate::create_shared(5, "c5", false, TYPE_INT)};
    iter._column_states[3].has_delete_pred = true;

    ASSERT_TRUE(iter._vec_init_lazy_materialization().ok());

    EXPECT_EQ(iter._predicate_ordinals, (std::vector<ColumnId> {0, 1, 2, 3, 4}));
    EXPECT_EQ(iter._short_circuit_ordinals, (std::vector<ColumnId> {5}));
    EXPECT_TRUE(iter._common_expr_ordinals.empty());
    EXPECT_EQ(iter._output_ordinals, (std::vector<ColumnId> {6}));

    // Keeping c1's second predicate in the prefix pulls in c4 and its second predicate too.
    const std::vector<ColumnId> expected_prefix {1, 2, 3, 4, 1, 4};
    ASSERT_EQ(iter._short_cir_eval_predicate.size(), expected_prefix.size());
    for (size_t i = 0; i < expected_prefix.size(); ++i) {
        EXPECT_EQ(iter._short_cir_eval_predicate[i]->column_id(), expected_prefix[i]);
    }
    ASSERT_EQ(iter._dense_short_circuit_predicates.size(), 1);
    EXPECT_EQ(iter._dense_short_circuit_predicates[0]->column_id(), 5);
    EXPECT_TRUE(iter._is_need_vec_eval);
    EXPECT_TRUE(iter._is_need_short_eval);
}

TEST_F(SegmentIteratorLazyPrunedTest, pageReadAheadPredicateStaysInFirstRead) {
    auto tablet_schema = make_multi_int_tablet_schema(3);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._col_predicates = {ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                                    0, "c0", Field::create_field<TYPE_INT>(1)),
                            NullPredicate::create_shared(1, "c1", false, TYPE_INT),
                            NullPredicate::create_shared(2, "c2", false, TYPE_INT)};
    iter._column_iterators.resize(3);
    iter._column_iterators[1] = std::make_unique<TrackingLazyColumnIterator>(true);

    ASSERT_TRUE(iter._vec_init_lazy_materialization().ok());

    // c1 owns page-driven ranges whose budget is released when the first read consumes them.
    // Keeping c1 sparse preserves that timing, while c2 can still use the deferred dense path.
    EXPECT_EQ(iter._predicate_ordinals, (std::vector<ColumnId> {0, 1}));
    EXPECT_EQ(iter._short_circuit_ordinals, (std::vector<ColumnId> {2}));
    ASSERT_EQ(iter._short_cir_eval_predicate.size(), 1);
    EXPECT_EQ(iter._short_cir_eval_predicate[0]->column_id(), 1);
    ASSERT_EQ(iter._dense_short_circuit_predicates.size(), 1);
    EXPECT_EQ(iter._dense_short_circuit_predicates[0]->column_id(), 2);
}

} // namespace doris::segment_v2
