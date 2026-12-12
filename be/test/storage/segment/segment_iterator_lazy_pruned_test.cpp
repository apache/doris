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
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "storage/olap_common.h"
#include "storage/predicate/block_column_predicate.h"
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
    explicit TrackingLazyColumnIterator(bool supports_sequential_read = true,
                                        bool uses_page_read_ahead = false)
            : _supports_sequential_read(supports_sequential_read),
              _uses_page_read_ahead(uses_page_read_ahead) {}

    bool supports_sequential_read_for_rowids() const override { return _supports_sequential_read; }
    bool uses_page_read_ahead() const override { return _uses_page_read_ahead; }

    Status seek_to_ordinal(ordinal_t ord) override {
        seek_ordinals.push_back(ord);
        return Status::OK();
    }

    Status next_batch(size_t* n, MutableColumnPtr& dst, bool* has_null) override {
        next_batch_sizes.push_back(*n);
        auto& int_column = assert_cast<ColumnVector<TYPE_INT>&>(*dst);
        for (size_t i = 0; i < *n; ++i) {
            int_column.insert_value(cast_set<int32_t>(i));
        }
        if (has_null != nullptr) {
            *has_null = false;
        }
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
    std::vector<size_t> next_batch_sizes;
    std::vector<rowid_t> read_rowids;
    std::vector<ReadPhase> read_phases;
    std::vector<ReadPhase> finalize_phases;
    int read_by_rowids_count = 0;
    int finalize_count = 0;

private:
    const bool _supports_sequential_read;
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

TabletSchemaSPtr make_nullable_map_tablet_schema() {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* col = schema_pb.add_column();
    col->set_unique_id(0);
    col->set_name("c0");
    col->set_type("MAP");
    col->set_is_key(false);
    col->set_is_nullable(true);
    auto* key = col->add_children_columns();
    key->set_unique_id(1);
    key->set_name("key");
    key->set_type("INT");
    key->set_is_key(false);
    key->set_is_nullable(false);
    auto* value = col->add_children_columns();
    value->set_unique_id(2);
    value->set_name("value");
    value->set_type("INT");
    value->set_is_key(false);
    value->set_is_nullable(true);
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);
    return tablet_schema;
}

TabletSchemaSPtr make_array_tablet_schema() {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    auto* col = schema_pb.add_column();
    col->set_unique_id(0);
    col->set_name("c0");
    col->set_type("ARRAY");
    col->set_is_key(false);
    col->set_is_nullable(false);
    auto* item = col->add_children_columns();
    item->set_unique_id(1);
    item->set_name("item");
    item->set_type("INT");
    item->set_is_key(false);
    item->set_is_nullable(false);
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
    iter._column_iterators[1] = std::make_unique<TrackingLazyColumnIterator>(true, true);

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

TEST_F(SegmentIteratorLazyPrunedTest,
       shortCircuitOnlyColumnsStayInFirstReadWithoutVectorizedPredicate) {
    auto tablet_schema = make_multi_int_tablet_schema(2);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._col_predicates = {NullPredicate::create_shared(0, "c0", false, TYPE_INT),
                            NullPredicate::create_shared(1, "c1", false, TYPE_INT)};

    ASSERT_TRUE(iter._vec_init_lazy_materialization().ok());

    EXPECT_TRUE(iter._pre_eval_block_predicate.empty());
    EXPECT_EQ(iter._predicate_ordinals, (std::vector<ColumnId> {0, 1}));
    EXPECT_TRUE(iter._short_circuit_ordinals.empty());
    EXPECT_TRUE(iter._output_ordinals.empty());
    EXPECT_EQ(iter._short_cir_eval_predicate.size(), 2);
    EXPECT_TRUE(iter._dense_short_circuit_predicates.empty());
    EXPECT_FALSE(iter._is_need_vec_eval);
    EXPECT_TRUE(iter._is_need_short_eval);
}

TEST_F(SegmentIteratorLazyPrunedTest, runtimeFilterPredicateStaysOnSparsePath) {
    auto tablet_schema = make_multi_int_tablet_schema(2);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._col_predicates = {
            ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                    0, "c0", Field::create_field<TYPE_INT>(1)),
            NullPredicate::create_shared(1, "c1", false, TYPE_INT)};

    RuntimeFilterSelectivity selectivity;
    iter._col_predicates[1]->attach_profile_counter(
            7, std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0),
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0),
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0), selectivity);

    ASSERT_TRUE(iter._vec_init_lazy_materialization().ok());

    EXPECT_EQ(iter._predicate_ordinals, (std::vector<ColumnId> {0, 1}));
    EXPECT_TRUE(iter._short_circuit_ordinals.empty());
    EXPECT_TRUE(iter._dense_short_circuit_predicates.empty());
    ASSERT_EQ(iter._short_cir_eval_predicate.size(), 1);
    EXPECT_EQ(iter._short_cir_eval_predicate[0]->column_id(), 1);
    EXPECT_TRUE(iter._is_need_vec_eval);
    EXPECT_TRUE(iter._is_need_short_eval);
}

TEST_F(SegmentIteratorLazyPrunedTest, runtimeFilterKeepsSiblingShortCircuitPredicatesSparse) {
    auto tablet_schema = make_multi_int_tablet_schema(2);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._col_predicates = {
            ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                    0, "c0", Field::create_field<TYPE_INT>(1)),
            NullPredicate::create_shared(1, "c1", false, TYPE_INT),
            NullPredicate::create_shared(1, "c1", true, TYPE_INT)};

    RuntimeFilterSelectivity selectivity;
    iter._col_predicates[1]->attach_profile_counter(
            7, std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0),
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0),
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0), selectivity);

    ASSERT_TRUE(iter._vec_init_lazy_materialization().ok());

    // A column that samples a runtime filter must be read in the first pass, so its sibling
    // short-circuit predicates also stay on the sparse path instead of being split off.
    EXPECT_EQ(iter._predicate_ordinals, (std::vector<ColumnId> {0, 1}));
    EXPECT_TRUE(iter._short_circuit_ordinals.empty());
    EXPECT_TRUE(iter._dense_short_circuit_predicates.empty());
    ASSERT_EQ(iter._short_cir_eval_predicate.size(), 2);
    EXPECT_EQ(iter._short_cir_eval_predicate[0]->column_id(), 1);
    EXPECT_EQ(iter._short_cir_eval_predicate[1]->column_id(), 1);
    EXPECT_TRUE(iter._is_need_vec_eval);
    EXPECT_TRUE(iter._is_need_short_eval);
}

TEST_F(SegmentIteratorLazyPrunedTest, predicatesBeforeRuntimeFilterStaySparse) {
    auto tablet_schema = make_multi_int_tablet_schema(3);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._col_predicates = {
            ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                    0, "c0", Field::create_field<TYPE_INT>(1)),
            NullPredicate::create_shared(1, "c1", false, TYPE_INT),
            NullPredicate::create_shared(2, "c2", false, TYPE_INT)};

    RuntimeFilterSelectivity selectivity;
    iter._col_predicates[2]->attach_profile_counter(
            7, std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0),
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0),
            std::make_shared<RuntimeProfile::Counter>(TUnit::UNIT, 0), selectivity);

    ASSERT_TRUE(iter._vec_init_lazy_materialization().ok());

    // Predicates ordered before the runtime filter stay on the sparse path too, preserving
    // the merge-base evaluation order so the filter samples the same rows.
    EXPECT_EQ(iter._predicate_ordinals, (std::vector<ColumnId> {0, 1, 2}));
    EXPECT_TRUE(iter._short_circuit_ordinals.empty());
    EXPECT_TRUE(iter._dense_short_circuit_predicates.empty());
    ASSERT_EQ(iter._short_cir_eval_predicate.size(), 2);
    EXPECT_EQ(iter._short_cir_eval_predicate[0]->column_id(), 1);
    EXPECT_EQ(iter._short_cir_eval_predicate[1]->column_id(), 2);
    EXPECT_TRUE(iter._is_need_vec_eval);
    EXPECT_TRUE(iter._is_need_short_eval);
}

TEST_F(SegmentIteratorLazyPrunedTest, densePredicateFiltersWithIdentitySelector) {
    auto tablet_schema = make_multi_int_tablet_schema(1);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    auto column = ColumnVector<TYPE_INT>::create();
    for (int32_t value : {10, 20, 30, 40}) {
        column->insert_value(value);
    }
    iter._current_columns.resize(1);
    iter._current_columns[0] = std::move(column);
    iter._dense_short_circuit_predicates.push_back(
            ComparisonPredicateBase<TYPE_INT, PredicateType::GT>::create_shared(
                    0, "c0", Field::create_field<TYPE_INT>(25)));

    std::vector<uint16_t> sel {0, 1, 2, 3};
    uint16_t selected = iter._evaluate_dense_short_circuit_predicate(sel.data(), sel.size());

    ASSERT_EQ(selected, 2);
    EXPECT_EQ(sel[0], 2);
    EXPECT_EQ(sel[1], 3);
    EXPECT_EQ(_stats.rows_short_circuit_cond_filtered, 2);
}

TEST_F(SegmentIteratorLazyPrunedTest, emptySparseBatchAdvancesRuntimeFilterSampling) {
    auto tablet_schema = make_multi_int_tablet_schema(1);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    auto predicate = ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
            0, "c0", Field::create_field<TYPE_INT>(1));
    predicate->_runtime_filter_id = 1;
    predicate->_rf_selectivity.set_sampling_frequency(3);
    iter._short_cir_eval_predicate.push_back(predicate);
    iter._is_need_short_eval = true;
    iter._current_columns.resize(1);
    iter._current_columns[0] = ColumnVector<TYPE_INT>::create();

    uint16_t selected = iter._evaluate_short_circuit_predicate(nullptr, 0);

    EXPECT_EQ(selected, 0);
    EXPECT_EQ(predicate->_rf_selectivity._judge_counter, 1);
}

TEST_F(SegmentIteratorLazyPrunedTest, LazyTargetUsesRowidReadForContiguousRowids) {
    TrackingLazyColumnIterator* tracking_iter = nullptr;
    auto iter = make_iter(&tracking_iter);
    RuntimeState runtime_state;
    TQueryOptions query_options;
    query_options.__set_enable_no_need_read_data_opt(false);
    runtime_state.set_query_options(query_options);
    iter->_opts.runtime_state = &runtime_state;
    iter->_current_columns.resize(1);
    iter->_current_columns[0] = ColumnInt32::create();

    std::vector<rowid_t> block_rowids {0, 1, 2, 3};
    uint16_t sel_rowid_idx[] {1, 2};
    std::vector<ColumnId> read_ordinals {0};

    auto st = iter->_read_columns_by_rowids(read_ordinals, block_rowids, sel_rowid_idx, 2,
                                            &iter->_current_columns, false, true);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(tracking_iter->read_by_rowids_count, 1);
    EXPECT_EQ(tracking_iter->read_rowids, (std::vector<rowid_t> {1, 2}));
    EXPECT_TRUE(tracking_iter->next_batch_sizes.empty());
    EXPECT_TRUE(tracking_iter->seek_ordinals.empty());
}

TEST_F(SegmentIteratorLazyPrunedTest, NoLazyTargetKeepsSequentialReadForContiguousRowids) {
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, _read_schema, opts);
    RuntimeState runtime_state;
    TQueryOptions query_options;
    query_options.__set_enable_no_need_read_data_opt(false);
    runtime_state.set_query_options(query_options);
    iter._opts.runtime_state = &runtime_state;
    iter._column_iterators.resize(1);
    iter._current_columns.resize(1);
    iter._current_columns[0] = ColumnInt32::create();
    auto column_iter = std::make_unique<TrackingLazyColumnIterator>();
    auto* tracking_iter = column_iter.get();
    iter._column_iterators[0] = std::move(column_iter);

    std::vector<rowid_t> block_rowids {0, 1, 2, 3};
    uint16_t sel_rowid_idx[] {1, 2};
    std::vector<ColumnId> read_ordinals {0};

    auto st = iter._read_columns_by_rowids(read_ordinals, block_rowids, sel_rowid_idx, 2,
                                           &iter._current_columns, false, true);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(tracking_iter->next_batch_sizes, (std::vector<size_t> {2}));
    EXPECT_EQ(tracking_iter->read_by_rowids_count, 0);
    EXPECT_EQ(tracking_iter->seek_ordinals, (std::vector<ordinal_t> {1}));
    EXPECT_EQ(_stats.block_lazy_read_seek_num, 1);
}

TEST_F(SegmentIteratorLazyPrunedTest, NullableMapKeepsRowidReadForContiguousRowids) {
    auto tablet_schema = make_nullable_map_tablet_schema();
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);
    RuntimeState runtime_state;
    TQueryOptions query_options;
    query_options.__set_enable_no_need_read_data_opt(false);
    runtime_state.set_query_options(query_options);
    iter._opts.runtime_state = &runtime_state;
    iter._column_iterators.resize(1);
    iter._current_columns.resize(1);
    iter._current_columns[0] = ColumnInt32::create();
    auto column_iter = std::make_unique<TrackingLazyColumnIterator>(false);
    auto* tracking_iter = column_iter.get();
    iter._column_iterators[0] = std::move(column_iter);

    std::vector<rowid_t> block_rowids {0, 1, 2, 3};
    uint16_t sel_rowid_idx[] {1, 2};
    std::vector<ColumnId> read_ordinals {0};

    auto st = iter._read_columns_by_rowids(read_ordinals, block_rowids, sel_rowid_idx, 2,
                                           &iter._current_columns, false, false);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(tracking_iter->read_by_rowids_count, 1);
    EXPECT_EQ(tracking_iter->read_rowids, (std::vector<rowid_t> {1, 2}));
    EXPECT_TRUE(tracking_iter->next_batch_sizes.empty());
    EXPECT_TRUE(tracking_iter->seek_ordinals.empty());
}

TEST_F(SegmentIteratorLazyPrunedTest, ArrayKeepsRowidReadForContiguousRowids) {
    auto tablet_schema = make_array_tablet_schema();
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);
    RuntimeState runtime_state;
    TQueryOptions query_options;
    query_options.__set_enable_no_need_read_data_opt(false);
    runtime_state.set_query_options(query_options);
    iter._opts.runtime_state = &runtime_state;
    iter._column_iterators.resize(1);
    iter._current_columns.resize(1);
    iter._current_columns[0] = ColumnInt32::create();
    auto column_iter = std::make_unique<TrackingLazyColumnIterator>(false);
    auto* tracking_iter = column_iter.get();
    iter._column_iterators[0] = std::move(column_iter);

    std::vector<rowid_t> block_rowids {0, 1, 2, 3};
    uint16_t sel_rowid_idx[] {1, 2};
    std::vector<ColumnId> read_ordinals {0};

    auto st = iter._read_columns_by_rowids(read_ordinals, block_rowids, sel_rowid_idx, 2,
                                           &iter._current_columns, false, false);
    ASSERT_TRUE(st.ok()) << st.to_string();
    EXPECT_EQ(tracking_iter->read_by_rowids_count, 1);
    EXPECT_EQ(tracking_iter->read_rowids, (std::vector<rowid_t> {1, 2}));
    EXPECT_TRUE(tracking_iter->next_batch_sizes.empty());
    EXPECT_TRUE(tracking_iter->seek_ordinals.empty());
}

TEST_F(SegmentIteratorLazyPrunedTest, denseOnlyShortCircuitRowsAreCountedOnce) {
    auto tablet_schema = make_multi_int_tablet_schema(2);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._col_predicates = {ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                                    0, "c0", Field::create_field<TYPE_INT>(1)),
                            NullPredicate::create_shared(1, "c1", false, TYPE_INT)};
    ASSERT_TRUE(iter._vec_init_lazy_materialization().ok());
    ASSERT_TRUE(iter._short_cir_eval_predicate.empty());
    ASSERT_EQ(iter._dense_short_circuit_predicates.size(), 1);

    auto dense_column = ColumnVector<TYPE_INT>::create();
    for (int32_t value : {10, 20, 30, 40}) {
        dense_column->insert_value(value);
    }
    iter._current_columns.resize(2);
    iter._current_columns[1] = std::move(dense_column);

    std::vector<uint16_t> sel {0, 1, 2, 3};
    uint16_t selected = iter._evaluate_short_circuit_predicate(sel.data(), sel.size());
    ASSERT_EQ(selected, 4);

    std::vector<uint16_t> dense_sel {0, 1, 2, 3};
    selected = iter._evaluate_dense_short_circuit_predicate(dense_sel.data(), selected);

    EXPECT_EQ(selected, 4);
    EXPECT_EQ(_stats.short_circuit_cond_input_rows, 4);
}

TEST_F(SegmentIteratorLazyPrunedTest, mixedShortCircuitRowsAreCountedOnce) {
    auto tablet_schema = make_multi_int_tablet_schema(3);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._col_predicates = {ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                                    0, "c0", Field::create_field<TYPE_INT>(1)),
                            ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                                    1, "c1", Field::create_field<TYPE_INT>(2)),
                            NullPredicate::create_shared(1, "c1", false, TYPE_INT),
                            NullPredicate::create_shared(2, "c2", false, TYPE_INT)};
    ASSERT_TRUE(iter._vec_init_lazy_materialization().ok());
    ASSERT_EQ(iter._pre_eval_block_predicate.size(), 2);
    ASSERT_EQ(iter._short_cir_eval_predicate.size(), 1);
    ASSERT_EQ(iter._dense_short_circuit_predicates.size(), 1);

    auto sparse_column = ColumnVector<TYPE_INT>::create();
    auto dense_column = ColumnVector<TYPE_INT>::create();
    for (int32_t value : {10, 20, 30, 40}) {
        sparse_column->insert_value(value);
        dense_column->insert_value(value);
    }
    iter._current_columns.resize(3);
    iter._current_columns[1] = std::move(sparse_column);
    iter._current_columns[2] = std::move(dense_column);

    std::vector<uint16_t> sel {0, 1, 2, 3};
    uint16_t selected = iter._evaluate_short_circuit_predicate(sel.data(), sel.size());
    ASSERT_EQ(selected, 4);

    std::vector<uint16_t> dense_sel {0, 1, 2, 3};
    selected = iter._evaluate_dense_short_circuit_predicate(dense_sel.data(), selected);

    EXPECT_EQ(selected, 4);
    EXPECT_EQ(_stats.short_circuit_cond_input_rows, 4);
}

TEST_F(SegmentIteratorLazyPrunedTest, deleteConditionEvaluatesSeparatelyFromSparseShortCircuit) {
    auto tablet_schema = make_multi_int_tablet_schema(1);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._short_cir_eval_predicate.push_back(
            NullPredicate::create_shared(0, "c0", false, TYPE_INT));
    iter._is_need_short_eval = true;

    auto eq_pred = ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
            0, "c0", Field::create_field<TYPE_INT>(1));
    iter._opts.delete_condition_predicates->add_column_predicate(
            SingleColumnBlockPredicate::create_unique(eq_pred));

    auto column = ColumnVector<TYPE_INT>::create();
    for (int32_t v : {1, 2, 3, 4}) {
        column->insert_value(v);
    }
    iter._current_columns.resize(1);
    iter._current_columns[0] = std::move(column);

    std::vector<uint16_t> sel {0, 1, 2, 3};
    uint16_t selected = iter._evaluate_short_circuit_predicate(sel.data(), 4);
    EXPECT_EQ(selected, 4);
    EXPECT_EQ(_stats.rows_vec_del_cond_filtered, 0);

    selected = iter._evaluate_delete_condition(sel.data(), selected);
    EXPECT_EQ(selected, 1);
    EXPECT_EQ(_stats.rows_vec_del_cond_filtered, 3);
}

TEST_F(SegmentIteratorLazyPrunedTest, profileReportsDenseOnlyShortCircuitPredicate) {
    auto tablet_schema = make_multi_int_tablet_schema(2);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._col_predicates = {ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                                    0, "c0", Field::create_field<TYPE_INT>(1)),
                            NullPredicate::create_shared(1, "c1", false, TYPE_INT)};
    ASSERT_TRUE(iter._vec_init_lazy_materialization().ok());
    ASSERT_TRUE(iter._short_cir_eval_predicate.empty());
    ASSERT_EQ(iter._dense_short_circuit_predicates.size(), 1);
    const auto dense_debug = iter._dense_short_circuit_predicates[0]->debug_string();

    RuntimeProfile profile("SegmentIterator");
    iter.update_profile(&profile);

    const auto* info = profile.get_info_string("ShortCircuitPredicates");
    ASSERT_NE(info, nullptr);
    EXPECT_NE(info->find(dense_debug), std::string::npos);
}

TEST_F(SegmentIteratorLazyPrunedTest, profileReportsBothShortCircuitPredicateGroups) {
    auto tablet_schema = make_multi_int_tablet_schema(3);
    auto read_schema = make_read_schema(tablet_schema);
    StorageReadOptions opts(_stats);
    SegmentIterator iter(nullptr, read_schema, opts);

    iter._col_predicates = {ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                                    0, "c0", Field::create_field<TYPE_INT>(1)),
                            ComparisonPredicateBase<TYPE_INT, PredicateType::EQ>::create_shared(
                                    1, "c1", Field::create_field<TYPE_INT>(2)),
                            NullPredicate::create_shared(1, "c1", false, TYPE_INT),
                            NullPredicate::create_shared(2, "c2", false, TYPE_INT)};
    ASSERT_TRUE(iter._vec_init_lazy_materialization().ok());
    ASSERT_EQ(iter._short_cir_eval_predicate.size(), 1);
    ASSERT_EQ(iter._dense_short_circuit_predicates.size(), 1);
    const auto sparse_debug = iter._short_cir_eval_predicate[0]->debug_string();
    const auto dense_debug = iter._dense_short_circuit_predicates[0]->debug_string();

    RuntimeProfile profile("SegmentIterator");
    iter.update_profile(&profile);

    const auto* info = profile.get_info_string("ShortCircuitPredicates");
    ASSERT_NE(info, nullptr);
    EXPECT_NE(info->find(sparse_debug), std::string::npos);
    EXPECT_NE(info->find(dense_debug), std::string::npos);
}

} // namespace doris::segment_v2
