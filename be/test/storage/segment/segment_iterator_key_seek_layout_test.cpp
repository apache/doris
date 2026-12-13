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
#include <list>
#include <memory>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/object_pool.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type/primitive_type.h"
#include "core/field.h"
#include "exec/operator/olap_scan_operator.h"
#include "exec/pipeline/dependency.h"
#include "exec/scan/olap_scanner.h"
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
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "storage/olap_common.h"
#include "storage/row_cursor.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/unique_rowset_id_generator.h"
#include "storage/segment/test_segment_writer.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/mock/mock_runtime_state.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/uid_util.h"

namespace doris::segment_v2 {
namespace key_seek_layout_test {

struct RowsetFixture {
    TabletSchemaSPtr persisted_schema;
    RowsetId rowset_id;
};

Status write_layout_rowset(const std::filesystem::path& dir, SortType sort_type,
                           bool with_cluster_key, const RowsetId& rowset_id, RowsetFixture* out) {
    TabletSchemaPB pb;
    pb.set_keys_type(with_cluster_key ? UNIQUE_KEYS : DUP_KEYS);
    pb.set_sort_type(sort_type);
    pb.set_sort_col_num(2);
    pb.set_num_short_key_columns(1);
    pb.set_num_rows_per_row_block(128);
    pb.set_next_column_unique_id(3);
    if (with_cluster_key) {
        pb.add_cluster_key_uids(1);
    }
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
    const auto path = local_segment_path(dir.string(), rowset_id.to_string(), 0);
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
    for (int i = 0; i < 2048; ++i) {
        row.mutable_field(0) = Field::create_field<TYPE_VARCHAR>(i < 1024   ? "abc1"
                                                                 : i < 2047 ? "abc2"
                                                                            : "zzz");
        row.mutable_field(1) = Field::create_field<TYPE_INT>(0);
        row.mutable_field(2) = Field::create_field<TYPE_INT>(i);
        RETURN_IF_ERROR(writer.append_row(row));
    }
    uint64_t file_size = 0;
    uint64_t index_size = 0;
    RETURN_IF_ERROR(writer.finalize_columns(&index_size));
    RETURN_IF_ERROR(writer.finalize_footer(&file_size));
    RETURN_IF_ERROR(file->close());

    TabletSchemaPB persisted;
    schema->to_schema_pb(&persisted);
    out->persisted_schema = std::make_shared<TabletSchema>();
    out->persisted_schema->init_from_pb(persisted);
    out->rowset_id = rowset_id;
    return Status::OK();
}

} // namespace key_seek_layout_test

class SegmentIteratorKeySeekLayoutTest
        : public testing::TestWithParam<std::tuple<SortType, bool, bool>> {
protected:
    void run_scan(SortType sort_type, bool with_cluster_key, bool multi_in_values,
                  bool parallel_scan, std::vector<int32_t>* selected_ids, size_t* scanner_count,
                  int64_t* key_range_filtered_rows) {
        UniqueRowsetIdGenerator ids(UniqueId::gen_uid());
        key_seek_layout_test::RowsetFixture fixture;
        ASSERT_TRUE(key_seek_layout_test::write_layout_rowset(
                            _dir.path(), sort_type, with_cluster_key, ids.next_id(), &fixture)
                            .ok());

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
        state.init_mem_trackers("KeySeekLayoutTest", TUniqueId {});
        state.set_desc_tbl(descs);
        TQueryOptions query_options;
        query_options.__set_enable_parallel_scan(parallel_scan);
        query_options.__set_parallel_scan_max_scanners_count(2);
        query_options.__set_parallel_scan_min_rows_per_scanner(1024);
        state.set_query_options(query_options);

        TOlapScanNode scan_node;
        scan_node.__set_tuple_id(0);
        scan_node.__set_keyType(with_cluster_key ? TKeysType::UNIQUE_KEYS : TKeysType::DUP_KEYS);
        // FE OlapScanNode sends key_column_name for ZORDER tables (and older FEs or
        // schema mismatches can also send non-empty key metadata).
        scan_node.__set_key_column_name({"k", "k2", "id"});
        scan_node.__set_key_column_type(
                {TPrimitiveType::VARCHAR, TPrimitiveType::INT, TPrimitiveType::INT});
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
        parent->_max_scan_key_num = 48;
        parent->_max_pushdown_conditions_per_column = 1024;
        parent->_output_tuple_desc = tuple;
        for (auto* slot : tuple->slots()) {
            parent->_colname_to_slot_id[slot->col_name()] = slot->id();
            parent->_slot_id_to_slot_desc[slot->id()] = slot;
        }

        auto local = OlapScanLocalState::create_shared(&state, parent.get());
        local->_custom_profile = std::make_unique<RuntimeProfile>("KeySeekLayoutTest");
        local->_scan_dependency = Dependency::create_shared(0, 0, "Scan", false);
        RowDescriptor row_desc(*descs, {0});

        auto make_in = [&](int slot_index, std::vector<Field> values) {
            TExprNode node;
            node.__set_node_type(TExprNodeType::IN_PRED);
            node.__set_type(create_type_desc(TYPE_BOOLEAN));
            node.__set_is_nullable(false);
            node.in_predicate.__set_is_not_in(false);
            auto expr = std::make_shared<VInPredicate>(node);
            auto* slot = tuple->slots()[slot_index];
            expr->add_child(std::make_shared<VSlotRef>(slot));
            for (const auto& value : values) {
                expr->add_child(std::make_shared<VLiteral>(slot->type(), value));
            }
            return VExprContext::create_shared(expr);
        };

        std::vector<Field> k_values {Field::create_field<TYPE_VARCHAR>("abc1")};
        if (multi_in_values) {
            k_values.push_back(Field::create_field<TYPE_VARCHAR>("abc2"));
        }
        auto k_pred = make_in(0, std::move(k_values));
        auto k2_pred = make_in(1, {Field::create_field<TYPE_INT>(0)});
        // Row 2047 has k="zzz" and must be filtered out solely by k_pred.
        auto id_pred =
                make_in(2, {Field::create_field<TYPE_INT>(0), Field::create_field<TYPE_INT>(1024),
                            Field::create_field<TYPE_INT>(2047)});
        VExprContextSPtrs contexts {k_pred, k2_pred, id_pred};
        for (const auto& ctx : contexts) {
            auto st = ctx->prepare(&state, row_desc);
            ASSERT_TRUE(st.ok()) << st;
            st = ctx->open(&state);
            ASSERT_TRUE(st.ok()) << st;
        }

        auto meta = std::make_shared<RowsetMeta>();
        meta->set_version(Version(1, 1));
        meta->set_num_rows(2048);
        meta->set_num_segments(1);
        // 2 GiB footprint with doris_scan_range_max_mb = 64 triggers non-parallel
        // key-range splitting across multiple scanners whenever scan keys exist.
        meta->set_total_disk_size(int64_t(2) << 30);
        meta->set_rowset_id(fixture.rowset_id);
        auto rowset =
                std::make_shared<BetaRowset>(fixture.persisted_schema, meta, _dir.path().string());
        RowsetReaderSharedPtr reader;
        ASSERT_TRUE(rowset->create_reader(&reader).ok());
        local->_read_sources.resize(1);
        local->_read_sources[0].rs_splits.emplace_back(std::move(reader));

        local->_conjuncts = contexts;
        ASSERT_TRUE(local->_normalize_conjuncts(&state).ok());
        ASSERT_FALSE(local->_eos);
        ASSERT_TRUE(local->_build_key_ranges_and_filters().ok());

        // Latest tablet metadata is LEXICAL even when the captured historical rowset
        // is ZORDER, verifying that scan-key construction checks captured rowsets.
        StorageEngine engine(EngineOptions {});
        TabletSchemaPB latest_pb;
        fixture.persisted_schema->to_schema_pb(&latest_pb);
        latest_pb.set_sort_type(SortType::LEXICAL);
        latest_pb.clear_cluster_key_uids();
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
        local->_scanner_profile = std::make_unique<RuntimeProfile>("KeySeekLayoutScanners");
        local->_segment_profile = std::make_unique<RuntimeProfile>("KeySeekLayoutSegments");
        local->_key_range_counter = ADD_COUNTER(local->_custom_profile, "KeyRanges", TUnit::UNIT);

        std::list<ScannerSPtr> scanners;
        auto status = local->_init_scanners(&scanners);
        ASSERT_TRUE(status.ok()) << status;
        *scanner_count = scanners.size();

        int64_t filtered_rows = 0;
        for (const auto& scanner : scanners) {
            ASSERT_TRUE(scanner->prepare().ok());
            ASSERT_TRUE(scanner->open(&state).ok());
            bool eos = false;
            while (!eos) {
                Block block;
                ASSERT_TRUE(scanner->get_block(&state, &block, &eos).ok());
                if (block.rows() != 0) {
                    const auto& id_col =
                            assert_cast<const ColumnInt32&>(*block.get_by_position(2).column);
                    for (size_t row = 0; row < block.rows(); ++row) {
                        selected_ids->push_back(id_col.get_element(row));
                    }
                }
            }
            const auto* olap = assert_cast<const OlapScanner*>(scanner.get());
            filtered_rows += olap->_tablet_reader->stats().rows_key_range_filtered;
            ASSERT_TRUE(scanner->close(&state).ok());
        }
        *key_range_filtered_rows = filtered_rows;
    }

    test::ScopedTempDirectory _dir {"SegmentIteratorKeySeekLayoutTest"};
};

DORIS_TEST_SUITE_CONFIG(SegmentIteratorKeySeekLayoutTest) {
    config::doris_scan_range_max_mb = 64;
}

TEST_P(SegmentIteratorKeySeekLayoutTest, RespectsCapturedRowsetSeekLayout) {
    const auto [sort_type, multi_in_values, parallel_scan] = GetParam();
    std::vector<int32_t> selected;
    size_t scanner_count = 0;
    int64_t filtered_rows = 0;
    ASSERT_NO_FATAL_FAILURE(run_scan(sort_type, false, multi_in_values, parallel_scan, &selected,
                                     &scanner_count, &filtered_rows));

    std::sort(selected.begin(), selected.end());
    const std::vector<int32_t> expected =
            multi_in_values ? std::vector<int32_t> {0, 1024} : std::vector<int32_t> {0};
    EXPECT_EQ(selected, expected);

    const bool seekable = sort_type == SortType::LEXICAL;
    EXPECT_EQ(filtered_rows > 0, seekable);
    if (!parallel_scan) {
        EXPECT_EQ(scanner_count, seekable ? (multi_in_values ? 6 : 3) : 1);
    }
}

INSTANTIATE_TEST_SUITE_P(Layouts, SegmentIteratorKeySeekLayoutTest,
                         testing::Combine(testing::Values(SortType::LEXICAL, SortType::ZORDER),
                                          testing::Bool(), testing::Bool()));

class SegmentIteratorClusterKeySeekLayoutTest : public SegmentIteratorKeySeekLayoutTest {};

DORIS_TEST_SUITE_CONFIG(SegmentIteratorClusterKeySeekLayoutTest) {
    config::doris_scan_range_max_mb = 64;
}

TEST_F(SegmentIteratorClusterKeySeekLayoutTest, ClusterKeyRowsetRetainsExactPredicates) {
    for (bool parallel_scan : {false, true}) {
        std::vector<int32_t> selected;
        size_t scanner_count = 0;
        int64_t filtered_rows = 0;
        ASSERT_NO_FATAL_FAILURE(run_scan(SortType::LEXICAL, true, true, parallel_scan, &selected,
                                         &scanner_count, &filtered_rows));
        std::sort(selected.begin(), selected.end());
        EXPECT_EQ(selected, (std::vector<int32_t> {0, 1024}));
        EXPECT_EQ(filtered_rows, 0);
        if (!parallel_scan) {
            EXPECT_EQ(scanner_count, 1);
        }
    }
}

} // namespace doris::segment_v2
