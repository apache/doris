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

#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <iostream>
#include <list>
#include <memory>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "common/object_pool.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type.h"
#include "core/field.h"
#include "core/string_ref.h"
#include "exec/operator/olap_scan_operator.h"
#include "exec/pipeline/dependency.h"
#include "exec/scan/olap_scanner.h"
#include "exprs/hybrid_set.h"
#include "exprs/vectorized_fn_call.h"
#include "exprs/vexpr_context.h"
#include "exprs/vin_predicate.h"
#include "exprs/vliteral.h"
#include "exprs/vslot_ref.h"
#include "gen_cpp/Descriptors_types.h"
#include "gen_cpp/PlanNodes_types.h"
#include "gen_cpp/QueryCache_types.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/index/ordinal_page_index.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/olap_scan_common.h"
#include "storage/predicate/column_predicate.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/row_cursor.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/unique_rowset_id_generator.h"
#include "storage/schema.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/scoped_temp_dir.h"
#include "util/string_util.h"
#include "util/uid_util.h"

namespace doris::segment_v2 {

class SegmentIteratorShortKeyPrefixTest : public testing::Test {
protected:
    Status build_segment(SortType sort_type = SortType::LEXICAL) {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_sort_type(sort_type);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(128);
        pb.set_next_column_unique_id(2);
        auto* key = pb.add_column();
        key->set_unique_id(0);
        key->set_name("k");
        key->set_type("VARCHAR");
        key->set_is_key(true);
        key->set_is_nullable(false);
        key->set_length(64);
        key->set_index_length(36);
        auto* value = pb.add_column();
        value->set_unique_id(1);
        value->set_name("id");
        value->set_type("INT");
        value->set_is_key(false);
        value->set_is_nullable(false);
        value->set_length(4);
        value->set_aggregation("NONE");
        _schema = std::make_shared<TabletSchema>();
        _schema->init_from_pb(pb);
        _schema->set_storage_page_size(4096);

        auto fs = io::global_local_filesystem();
        auto path = (_dir.path() / "prefix.dat").string();
        io::FileWriterPtr file;
        RETURN_IF_ERROR(fs->create_file(path, &file));
        VerticalSegmentWriterOptions options;
        options.num_rows_per_block = 128;
        TestVerticalSegmentWriter writer(file.get(), 0, _schema, nullptr, nullptr, options,
                                         nullptr);
        RETURN_IF_ERROR(writer.init());
        RowCursor row;
        RETURN_IF_ERROR(row.init_scan_key(
                _schema, {Field(PrimitiveType::TYPE_NULL), Field(PrimitiveType::TYPE_NULL)}));
        const std::vector<std::string> prefixes {"aaa", "abc", "abd", "zzz"};
        for (int rid = 0; rid < 4096; ++rid) {
            const auto& prefix = prefixes[rid / 1024];
            auto number = std::to_string(10000000 + rid);
            row.mutable_field(0) = Field::create_field<TYPE_VARCHAR>(prefix + number +
                                                                     (rid % 2 ? "other" : "tail"));
            row.mutable_field(1) = Field::create_field<TYPE_INT>(rid);
            RETURN_IF_ERROR(writer.append_row(row));
        }
        uint64_t file_size = 0;
        uint64_t index_size = 0;
        RETURN_IF_ERROR(writer.finalize_columns(&index_size));
        RETURN_IF_ERROR(writer.finalize_footer(&file_size));
        RETURN_IF_ERROR(file->close());
        UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
        return Segment::open(fs, path, 100, 0, ids.next_id(), _schema, io::FileReaderOptions {},
                             &_segment);
    }

    Status scan(StorageReadOptions& options, std::vector<int32_t>& ids,
                const VExprContextSPtrs& residuals = {}) {
        options.runtime_state = &_state;
        options.use_page_cache = false;
        options.io_ctx.reader_type = ReaderType::READER_QUERY;
        auto read_schema = std::make_shared<ReadSchema>(_schema->columns());
        std::unique_ptr<RowwiseIterator> iter;
        RETURN_IF_ERROR(_segment->new_iterator(read_schema, options, &iter));
        Block block = read_schema->create_read_block();
        while (true) {
            block.clear_column_data();
            auto st = iter->next_batch(&block);
            if (st.is<ErrorCode::END_OF_FILE>()) {
                break;
            }
            RETURN_IF_ERROR(st);
            RETURN_IF_ERROR(VExprContext::filter_block(residuals, &block, _schema->num_columns()));
            const auto& id_column = assert_cast<const ColumnInt32&>(
                    *block.get_by_position(_schema->num_columns() - 1).column);
            for (size_t i = 0; i < block.rows(); ++i) {
                ids.push_back(id_column.get_element(i));
            }
        }
        return Status::OK();
    }

    test::ScopedTempDirectory _dir {"SegmentIteratorShortKeyPrefixTest"};
    TabletSchemaSPtr _schema;
    std::shared_ptr<Segment> _segment;
    RuntimeState _state;
};

// The two Z-order dimensions are (k, k2). k2 is constant, so this input is ordered
// by both the historical Z-order comparator and the lexical comparator.
class SegmentIteratorShortKeyPrefixLegacyPlanTest
        : public SegmentIteratorShortKeyPrefixTest,
          public testing::WithParamInterface<std::tuple<SortType, bool, bool, bool, bool>> {
protected:
    void check_plan(bool split_scanners, bool with_prefix = true);

    Status build_legacy_segment(SortType sort_type) {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_sort_type(sort_type);
        pb.set_sort_col_num(2);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(128);
        pb.set_next_column_unique_id(3);
        for (int i = 0; i < 3; ++i) {
            auto* col = pb.add_column();
            col->set_unique_id(i);
            col->set_name(i == 0 ? "k" : i == 1 ? "k2" : "id");
            col->set_type(i == 0 ? "VARCHAR" : "INT");
            col->set_is_key(true);
            col->set_is_nullable(false);
            col->set_length(i == 0 ? 40 : 4);
            col->set_index_length(i == 0 ? 20 : 4);
        }
        auto schema = std::make_shared<TabletSchema>();
        schema->init_from_pb(pb);
        auto fs = io::global_local_filesystem();
        const auto path = (_dir.path() / "legacy.dat").string();
        io::FileWriterPtr file;
        RETURN_IF_ERROR(fs->create_file(path, &file));
        VerticalSegmentWriterOptions options;
        options.num_rows_per_block = 128;
        TestVerticalSegmentWriter writer(file.get(), 0, schema, nullptr, nullptr, options, nullptr);
        RETURN_IF_ERROR(writer.init());
        RowCursor row;
        RETURN_IF_ERROR(row.init_scan_key(
                schema, {Field(PrimitiveType::TYPE_NULL), Field(PrimitiveType::TYPE_NULL),
                         Field(PrimitiveType::TYPE_NULL)}));
        const std::vector<std::string> values {"abc1", "abc1", "abc2", "zzz"};
        for (int i = 0; i < values.size(); ++i) {
            row.mutable_field(0) = Field::create_field<TYPE_VARCHAR>(values[i]);
            row.mutable_field(1) = Field::create_field<TYPE_INT>(0);
            row.mutable_field(2) = Field::create_field<TYPE_INT>(i);
            RETURN_IF_ERROR(writer.append_row(row));
        }
        uint64_t file_size = 0, index_size = 0;
        RETURN_IF_ERROR(writer.finalize_columns(&index_size));
        RETURN_IF_ERROR(writer.finalize_footer(&file_size));
        RETURN_IF_ERROR(file->close());
        // Reopen with the persisted physical sort marker, independently of the FE plan.
        TabletSchemaPB persisted;
        schema->to_schema_pb(&persisted);
        _schema = std::make_shared<TabletSchema>();
        _schema->init_from_pb(persisted);
        UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
        return Segment::open(fs, path, 100, 0, ids.next_id(), _schema, io::FileReaderOptions {},
                             &_segment);
    }
};

void SegmentIteratorShortKeyPrefixLegacyPlanTest::check_plan(bool split_scanners,
                                                             bool with_prefix) {
    const auto [sort_type, empty_keys, like, prefix_first, function_pushdown] = GetParam();
    ASSERT_TRUE(build_legacy_segment(sort_type).ok());
    ASSERT_EQ(_schema->sort_type(), sort_type);
    ASSERT_EQ(_schema->sort_col_num(), 2);
    ASSERT_EQ(_schema->num_key_columns(), 3);

    ObjectPool pool;
    const DataTypePtr varchar_type = std::make_shared<DataTypeString>(40, TYPE_VARCHAR);
    const DataTypePtr int_type = std::make_shared<DataTypeInt32>();
    TDescriptorTable thrift_descs;
    TTupleDescriptor tuple_desc;
    tuple_desc.__set_id(0);
    thrift_descs.__set_tupleDescriptors({tuple_desc});
    for (int i = 0; i < 3; ++i) {
        TSlotDescriptor slot;
        slot.__set_id(i);
        slot.__set_parent(0);
        slot.__set_slotType(i == 0 ? varchar_type->to_thrift() : int_type->to_thrift());
        slot.__set_nullIndicatorBit(-1);
        slot.__set_slotIdx(i);
        slot.__set_isMaterialized(true);
        slot.__set_colName(i == 0 ? "k" : i == 1 ? "k2" : "id");
        slot.__set_col_unique_id(i);
        thrift_descs.slotDescriptors.push_back(slot);
    }
    thrift_descs.__isset.slotDescriptors = true;
    DescriptorTbl* descs = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&pool, thrift_descs, &descs).ok());
    auto* tuple = descs->get_tuple_descriptor(0);
    MockRuntimeState state;
    state.init_mem_trackers("LegacyPrefixPlan", TUniqueId {});
    state.set_desc_tbl(descs);
    TQueryOptions query_options;
    query_options.__set_enable_function_pushdown(function_pushdown);
    query_options.__set_enable_parallel_scan(false);
    state.set_query_options(query_options);
    TOlapScanNode scan_node;
    scan_node.__set_tuple_id(0);
    scan_node.__set_keyType(TKeysType::DUP_KEYS);
    // Old FE plans send all keys even for ZORDER. New FE omits them for that layout.
    scan_node.__set_key_column_name(empty_keys ? std::vector<std::string> {}
                                               : std::vector<std::string> {"k", "k2", "id"});
    scan_node.__set_key_column_type(empty_keys ? std::vector<TPrimitiveType::type> {}
                                               : std::vector<TPrimitiveType::type> {
                                                         TPrimitiveType::VARCHAR,
                                                         TPrimitiveType::INT, TPrimitiveType::INT});
    TColumn column;
    column.__set_col_unique_id(0);
    scan_node.__set_columns_desc({column});
    TPlanNode plan;
    plan.__set_node_id(0);
    plan.__set_node_type(TPlanNodeType::OLAP_SCAN_NODE);
    plan.__set_num_children(0);
    plan.__set_row_tuples({0});
    plan.__set_limit(-1);
    plan.__set_olap_scan_node(scan_node);
    auto parent =
            std::make_shared<OlapScanOperatorX>(&pool, plan, 0, *descs, 1, TQueryCacheParam {});
    parent->_push_down_agg_type = TPushAggOp::NONE;
    parent->_max_scan_key_num = split_scanners ? 2 : 1;
    parent->_max_pushdown_conditions_per_column = 1024;
    parent->_output_tuple_desc = tuple;
    for (auto* slot : tuple->slots()) {
        parent->_colname_to_slot_id[slot->col_name()] = slot->id();
        parent->_slot_id_to_slot_desc[slot->id()] = slot;
    }
    auto local = OlapScanLocalState::create_shared(&state, parent.get());
    local->_custom_profile = std::make_unique<RuntimeProfile>("LegacyPrefixPlan");
    local->_scan_dependency = Dependency::create_shared(0, 0, "Scan", false);
    RowDescriptor row_desc(*descs, {0});
    auto boolean_node = [](TExprNodeType::type node_type) {
        TExprNode node;
        node.__set_node_type(node_type);
        node.__set_type(create_type_desc(TYPE_BOOLEAN));
        node.__set_is_nullable(false);
        return node;
    };
    auto make_in = [&](int slot_index, std::vector<Field> values) {
        auto node = boolean_node(TExprNodeType::IN_PRED);
        node.in_predicate.__set_is_not_in(false);
        auto expr = std::make_shared<VInPredicate>(node);
        auto* slot = tuple->slots()[slot_index];
        expr->add_child(std::make_shared<VSlotRef>(slot));
        for (const auto& value : values) {
            expr->add_child(std::make_shared<VLiteral>(slot->type(), value));
        }
        return VExprContext::create_shared(expr);
    };
    auto node = boolean_node(TExprNodeType::FUNCTION_CALL);
    node.fn.name.__set_function_name(like ? "like" : "starts_with");
    node.fn.__set_binary_type(TFunctionBinaryType::BUILTIN);
    node.__set_fn(node.fn);
    auto prefix = std::make_shared<VectorizedFnCall>(node);
    prefix->add_child(std::make_shared<VSlotRef>(tuple->slots()[0]));
    prefix->add_child(std::make_shared<VLiteral>(
            varchar_type, Field::create_field<TYPE_VARCHAR>(like ? "abc%" : "abc")));
    auto prefix_context = VExprContext::create_shared(prefix);
    std::vector<Field> in_values {Field::create_field<TYPE_VARCHAR>("abc1"),
                                  Field::create_field<TYPE_VARCHAR>("zzz")};
    if (split_scanners) {
        in_values.push_back(Field::create_field<TYPE_VARCHAR>("abc2"));
    }
    if (!with_prefix) {
        // Two points fit the cap without any inferred prefix. An old FE can send
        // this exact IN list for physical ZORDER, which must still use one scanner.
        in_values.erase(in_values.begin() + 1);
    }
    auto in = make_in(0, std::move(in_values));
    auto k2 = make_in(1, {Field::create_field<TYPE_INT>(0)});
    auto id = make_in(2, {Field::create_field<TYPE_INT>(0)});
    VExprContextSPtrs contexts {in, k2};
    if (!split_scanners) {
        contexts.push_back(id);
    }
    if (with_prefix) {
        contexts.insert(prefix_first ? contexts.begin() : contexts.end(), prefix_context);
    }
    for (const auto& ctx : contexts) {
        auto status = ctx->prepare(&state, row_desc);
        ASSERT_TRUE(status.ok()) << status;
        status = ctx->open(&state);
        ASSERT_TRUE(status.ok()) << status;
    }
    auto meta = std::make_shared<RowsetMeta>();
    meta->set_version(Version(1, 1));
    meta->set_num_rows(4);
    meta->set_num_segments(1);
    meta->set_total_disk_size(int64_t(2) << 30);
    UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
    meta->set_rowset_id(ids.next_id());
    auto rowset = std::make_shared<BetaRowset>(_schema, meta, _dir.path().string());
    RowsetReaderSharedPtr reader;
    ASSERT_TRUE(rowset->create_reader(&reader).ok());
    // Production captures the physical source before normalizing/removing predicates.
    local->_read_sources.resize(1);
    local->_read_sources[0].rs_splits.emplace_back(std::move(reader));
    local->_conjuncts = contexts;
    ASSERT_TRUE(local->_normalize_conjuncts(&state).ok());
    ASSERT_FALSE(local->_eos);
    ASSERT_TRUE(local->_build_key_ranges_and_filters().ok());
    VExprContextSPtrs residuals = local->_conjuncts;
    residuals.insert(residuals.end(), local->_common_expr_ctxs_push_down.begin(),
                     local->_common_expr_ctxs_push_down.end());
    std::vector<int32_t> selected;
    int64_t filtered_rows = 0;
    auto read_scanner_keys = [&](const std::vector<OlapScanRange*>& keys) {
        std::vector<std::unique_ptr<RowCursor>> cursors;
        OlapReaderStatistics stats;
        StorageReadOptions options(stats);
        for (const auto* key : keys) {
            if (!key->has_lower_bound) {
                continue;
            }
            auto lower = std::make_unique<RowCursor>();
            auto upper = std::make_unique<RowCursor>();
            std::vector<Field> lower_fields, upper_fields;
            for (int i = 0; i < key->begin_scan_range.size(); ++i) {
                lower_fields.push_back(key->begin_scan_range.get_field(i));
                upper_fields.push_back(key->end_scan_range.get_field(i));
            }
            ASSERT_TRUE(lower->init_scan_key(_schema, lower_fields).ok());
            ASSERT_TRUE(upper->init_scan_key(_schema, upper_fields).ok());
            options.key_ranges.emplace_back(lower.get(), key->begin_include, upper.get(),
                                            key->end_include);
            cursors.push_back(std::move(lower));
            cursors.push_back(std::move(upper));
        }
        for (const auto& [slot_id, predicates] : local->_slot_id_to_predicates) {
            auto conjunction = AndBlockColumnPredicate::create_shared();
            for (const auto& pred : predicates) {
                options.column_predicates.push_back(pred);
                conjunction->add_column_predicate(SingleColumnBlockPredicate::create_unique(pred));
            }
            options.col_id_to_predicates.emplace(slot_id, std::move(conjunction));
        }
        ASSERT_TRUE(scan(options, selected, residuals).ok());
        filtered_rows += stats.rows_key_range_filtered;
    };
    if (split_scanners) {
        // Three IN values exceed budget 2 before intersection; two survive the prefix.
        // A 2 GiB footprint crosses the real default key-partitioning threshold without
        // allocating a large segment. Each scanner gets the same captured read source.
        StorageEngine engine(EngineOptions {});
        // The latest tablet schema alone is not proof about every captured rowset.
        TabletSchemaPB latest_pb;
        _schema->to_schema_pb(&latest_pb);
        latest_pb.set_sort_type(SortType::LEXICAL);
        auto latest_schema = std::make_shared<TabletSchema>();
        latest_schema->init_from_pb(latest_pb);
        auto tablet_meta = std::make_shared<TabletMeta>(latest_schema);
        ASSERT_TRUE(tablet_meta->add_rs_meta(meta).ok());
        auto tablet = std::make_shared<Tablet>(engine, tablet_meta, nullptr);
        local->_tablets.push_back({tablet, 1});
        auto range = std::make_unique<TPaloScanRange>();
        range->__set_tablet_id(tablet->tablet_id());
        range->__set_version("1");
        local->_scan_ranges.push_back(std::move(range));
        local->_scanner_profile = std::make_unique<RuntimeProfile>("PrefixScanners");
        local->_scanner_init_timer = ADD_TIMER(local->_custom_profile, "ScannerInit");
        local->_key_range_counter = ADD_COUNTER(local->_custom_profile, "KeyRanges", TUnit::UNIT);
        std::list<ScannerSPtr> scanners;
        auto status = local->_init_scanners(&scanners);
        ASSERT_TRUE(status.ok()) << status;
        EXPECT_EQ(scanners.size(), !empty_keys && sort_type == SortType::LEXICAL ? 2 : 1);
        for (const auto& scanner : scanners) {
            auto* olap = assert_cast<OlapScanner*>(scanner.get());
            ASSERT_EQ(olap->_tablet_reader_params.rs_splits.size(), 1);
            EXPECT_EQ(olap->_tablet_reader_params.rs_splits.front().rs_reader->rowset(), rowset);
            ASSERT_NO_FATAL_FAILURE(read_scanner_keys(olap->_key_ranges));
        }
        // Exact multiplicity matters: residual filtering cannot remove duplicated scans.
        std::sort(selected.begin(), selected.end());
        EXPECT_EQ(selected, (std::vector<int32_t> {0, 1, 2}));
    } else {
        std::vector<std::unique_ptr<OlapScanRange>> keys;
        ASSERT_TRUE(local->_scan_keys.get_key_range(&keys).ok());
        std::vector<OlapScanRange*> key_ptrs;
        for (const auto& key : keys) {
            key_ptrs.push_back(key.get());
        }
        ASSERT_NO_FATAL_FAILURE(read_scanner_keys(key_ptrs));
        // abc2 passes the prefix but not the first IN; the other abc1 fails the third-key IN.
        EXPECT_EQ(selected, (std::vector<int32_t> {0}));
    }
    if (sort_type == SortType::ZORDER || empty_keys) {
        EXPECT_EQ(filtered_rows, 0);
    } else {
        EXPECT_GT(filtered_rows, 0);
    }
    for (int slot_index : split_scanners ? std::vector<int> {0} : std::vector<int> {0, 2}) {
        auto found = local->_slot_id_to_predicates.find(tuple->slots()[slot_index]->id());
        if (!empty_keys && sort_type == SortType::LEXICAL) {
            // The exact IN is subsumed; a pushed-down LIKE is not a seek bound
            // and may still need this column's predicate list.
            if (found != local->_slot_id_to_predicates.end()) {
                EXPECT_TRUE(std::none_of(
                        found->second.begin(), found->second.end(),
                        [](const auto& pred) { return pred->type() == PredicateType::IN_LIST; }));
            }
            continue;
        }
        ASSERT_NE(found, local->_slot_id_to_predicates.end());
        EXPECT_TRUE(std::any_of(found->second.begin(), found->second.end(), [](const auto& pred) {
            return pred->type() == PredicateType::IN_LIST;
        }));
    }
}

TEST_P(SegmentIteratorShortKeyPrefixLegacyPlanTest, NormalizeBuildAndReadWithOriginalRowFilters) {
    ASSERT_NO_FATAL_FAILURE(check_plan(false));
}

TEST_P(SegmentIteratorShortKeyPrefixLegacyPlanTest, ScannerPartitionsReturnEachRowOnce) {
    ASSERT_NO_FATAL_FAILURE(check_plan(true));
}

TEST_P(SegmentIteratorShortKeyPrefixLegacyPlanTest, ScannerPartitionsWithoutInferredPrefix) {
    ASSERT_NO_FATAL_FAILURE(check_plan(true, false));
}

INSTANTIATE_TEST_SUITE_P(LayoutAndPlan, SegmentIteratorShortKeyPrefixLegacyPlanTest,
                         testing::Combine(testing::Values(SortType::LEXICAL, SortType::ZORDER),
                                          testing::Bool(), testing::Bool(), testing::Bool(),
                                          testing::Bool()));

TEST_F(SegmentIteratorShortKeyPrefixTest, DisjointUnsortedPointRanges) {
    ASSERT_TRUE(build_segment().ok());
    OlapReaderStatistics stats;
    StorageReadOptions options(stats);
    std::vector<std::unique_ptr<RowCursor>> cursors;
    // Descending order prevents relying on planner order; adjacent and repeated
    // ranges check union semantics in addition to 1024 alternating singleton rows.
    std::vector<int32_t> expected;
    for (int rid = 2046; rid >= 0; rid -= 2) {
        auto key = std::make_unique<RowCursor>();
        const auto prefix = rid < 1024 ? "aaa" : "abc";
        ASSERT_TRUE(key->init_scan_key(_schema,
                                       {Field::create_field<TYPE_VARCHAR>(
                                               prefix + std::to_string(10000000 + rid) + "tail")})
                            .ok());
        options.key_ranges.emplace_back(key.get(), true, key.get(), true);
        cursors.push_back(std::move(key));
        expected.push_back(rid);
    }
    options.key_ranges.push_back(options.key_ranges.front());
    std::sort(expected.begin(), expected.end());
    std::vector<int32_t> actual;
    ASSERT_TRUE(scan(options, actual).ok());
    EXPECT_EQ(actual, expected);
    EXPECT_EQ(stats.rows_key_range_filtered, 4096 - expected.size());
}

TEST_F(SegmentIteratorShortKeyPrefixTest, LegacyZOrderRequiresInPredicateWhenSeeksAreSkipped) {
    ASSERT_TRUE(build_segment(SortType::ZORDER).ok());
    ASSERT_EQ(_schema->sort_type(), SortType::ZORDER);
    // A single key's Z-order equals its lexical order. Persist and restore the schema marker
    // rather than relying on the FE ReadSchema, which does not carry the legacy sort type.
    TabletSchemaPB persisted;
    _schema->to_schema_pb(&persisted);
    auto restored = std::make_shared<TabletSchema>();
    restored->init_from_pb(persisted);
    ASSERT_EQ(restored->sort_type(), SortType::ZORDER);
    _schema = std::move(restored);
    UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
    ASSERT_TRUE(Segment::open(io::global_local_filesystem(), (_dir.path() / "prefix.dat").string(),
                              100, 0, ids.next_id(), _schema, io::FileReaderOptions {}, &_segment)
                        .ok());

    RowCursor key;
    ASSERT_TRUE(key.init_scan_key(_schema, {Field::create_field<TYPE_VARCHAR>("abc10001024tail")})
                        .ok());
    OlapReaderStatistics without_in_stats;
    StorageReadOptions without_in(without_in_stats);
    without_in.key_ranges.emplace_back(&key, true, &key, true);
    std::vector<int32_t> all;
    ASSERT_TRUE(scan(without_in, all).ok());
    ASSERT_EQ(all.size(), 4096);
    EXPECT_EQ(without_in_stats.rows_key_range_filtered, 0);

    // IN('abc10001024tail','zzz10003072tail') exceeds budget 1 before the prefix
    // intersection. abc10001026tail also has the prefix but must not pass the IN predicate.
    auto set = build_set<TYPE_VARCHAR>();
    for (const std::string value : {"abc10001024tail", "zzz10003072tail"}) {
        const StringRef ref(value);
        set->insert(&ref);
    }
    auto in = create_in_list_predicate<PredicateType::IN_LIST>(
            0, "k", std::make_shared<DataTypeString>(64, TYPE_VARCHAR), set, false);
    OlapReaderStatistics with_in_stats;
    StorageReadOptions with_in(with_in_stats);
    with_in.key_ranges.emplace_back(&key, true, &key, true);
    with_in.column_predicates.push_back(in);
    auto predicates = AndBlockColumnPredicate::create_shared();
    predicates->add_column_predicate(SingleColumnBlockPredicate::create_unique(in));
    with_in.col_id_to_predicates.emplace(0, std::move(predicates));
    std::vector<int32_t> selected;
    ASSERT_TRUE(scan(with_in, selected).ok());
    EXPECT_EQ(selected, (std::vector<int32_t> {1024, 3072}));
    EXPECT_EQ(with_in_stats.rows_key_range_filtered, 0);
}

TEST_F(SegmentIteratorShortKeyPrefixTest, TypedPrefixRangeFiltersRowsAndRetainsFewerDataPages) {
    ASSERT_TRUE(build_segment().ok());
    OlapReaderStatistics full_stats;
    StorageReadOptions full_options(full_stats);
    std::vector<int32_t> all;
    ASSERT_TRUE(scan(full_options, all).ok());
    ASSERT_EQ(all.size(), 4096);
    for (size_t i = 0; i < all.size(); ++i) {
        ASSERT_EQ(all[i], i);
    }

    auto upper = next_lexicographic_prefix("abc");
    ASSERT_TRUE(upper.has_value());
    ColumnValueRange<TYPE_VARCHAR> range("k", false, 0, 0);
    ASSERT_TRUE(range.add_range(SQLFilterOp::FILTER_LARGER_OR_EQUAL, "abc").ok());
    ASSERT_TRUE(range.add_range(SQLFilterOp::FILTER_LESS, *upper).ok());
    OlapScanKeys scan_keys;
    bool exact = true, eos = false, should_break = false;
    ASSERT_TRUE(scan_keys.extend_scan_key(range, 1024, &exact, &eos, &should_break).ok());
    EXPECT_TRUE(exact);
    EXPECT_FALSE(eos);
    std::vector<std::unique_ptr<OlapScanRange>> keys;
    ASSERT_TRUE(scan_keys.get_key_range(&keys).ok());
    ASSERT_EQ(keys.size(), 1);
    RowCursor lower_cursor, upper_cursor;
    ASSERT_TRUE(lower_cursor.init_scan_key(_schema, {keys[0]->begin_scan_range.get_field(0)}).ok());
    ASSERT_TRUE(upper_cursor.init_scan_key(_schema, {keys[0]->end_scan_range.get_field(0)}).ok());
    OlapReaderStatistics prefix_stats;
    StorageReadOptions prefix_options(prefix_stats);
    prefix_options.key_ranges.emplace_back(&lower_cursor, keys[0]->begin_include, &upper_cursor,
                                           keys[0]->end_include);
    std::vector<int32_t> candidates;
    ASSERT_TRUE(scan(prefix_options, candidates).ok());
    ASSERT_EQ(candidates.size(), 1024);
    for (size_t i = 0; i < candidates.size(); ++i) {
        ASSERT_EQ(candidates[i], i + 1024);
    }
    EXPECT_EQ(full_stats.rows_key_range_filtered, 0);
    EXPECT_EQ(prefix_stats.rows_key_range_filtered, 3072);

    // Count logical candidate data pages from independent ordinal metadata after both scans.
    // These metadata reads must not contaminate either scan's page/byte statistics.
    OlapReaderStatistics metadata_stats;
    StorageReadOptions metadata_options(metadata_stats);
    std::shared_ptr<ColumnReader> reader;
    ASSERT_TRUE(
            _segment->get_column_reader_for_pruning(_schema->column(0), metadata_options, &reader)
                    .ok());
    OrdinalIndexReader* index = nullptr;
    ASSERT_TRUE(reader->get_ordinal_index_reader(index, &metadata_stats).ok());
    ASSERT_NE(index, nullptr);
    int retained = 0;
    for (int i = 0; i < index->num_data_pages(); ++i) {
        retained += index->get_first_ordinal(i) < 2048 && index->get_last_ordinal(i) >= 1024;
    }
    EXPECT_GT(retained, 0);
    EXPECT_LT(retained, index->num_data_pages());
    std::cout << "ShortKey prefix: rows_filtered=" << prefix_stats.rows_key_range_filtered
              << ", key_data_pages=" << retained << '/' << index->num_data_pages()
              << ", accessed_pages=" << prefix_stats.total_pages_num << '/'
              << full_stats.total_pages_num
              << ", compressed_bytes=" << prefix_stats.compressed_bytes_read << '/'
              << full_stats.compressed_bytes_read << std::endl;
}

} // namespace doris::segment_v2
