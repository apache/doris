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

#include "storage/mow/historical_row_fetcher.h"

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <vector>

#include "cpp/sync_point.h"
#include "storage/mow/mow_transform_test_base.h"
#include "storage/partial_update_info.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_loader.h"

namespace doris {

class HistoricalRowFetcherTest : public MowTransformTestBase {
protected:
    // A fixed partial update that carries only the key column, so `v` is the missing column the
    // fetcher has to fill.
    std::shared_ptr<PartialUpdateInfo> key_only_partial_update(const TabletSchemaSPtr& schema) {
        auto info = std::make_shared<PartialUpdateInfo>();
        EXPECT_TRUE(info->init(kTabletId, /*txn_id=*/1, *schema,
                               UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND, {"k"}, /*is_strict_mode=*/false,
                               /*timestamp_ms=*/0, /*nano_seconds=*/0, "UTC", "")
                            .ok());
        return info;
    }

    // A narrow input block holding just the key column.
    static Block key_block(const TabletSchemaSPtr& schema, const std::vector<int32_t>& keys) {
        Block block = schema->create_storage_block({0});
        auto* column = block.get_by_position(0).column->assert_mutable().get();
        for (int32_t k : keys) {
            column->insert_data(reinterpret_cast<const char*>(&k), sizeof(int32_t));
        }
        return block;
    }
};

// The raw read path: whatever rows were planned come back, addressed through read_index by the
// destination position the caller planned them under.
TEST_F(HistoricalRowFetcherTest, ReadColumnsReturnsThePlannedRows) {
    auto schema = create_mow_schema(/*has_seq=*/false); // k(0) v(1) delete_sign(2)
    TabletSharedPtr tablet;
    auto rowset = write_rowset(schema, 5001, 2, {{1, 11}, {2, 22}, {3, 33}}, &tablet);

    HistoricalRowFetcher fetcher {make_fetcher_ctx(schema, tablet)};
    fetcher.pin_rowset(rowset);
    // planned out of segment order, the way a load's incoming rows arrive
    fetcher.plan_fixed_read(RowLocation {rowset->rowset_id(), 0, 2}, /*dst_pos=*/0);
    fetcher.plan_fixed_read(RowLocation {rowset->rowset_id(), 0, 0}, /*dst_pos=*/1);
    ASSERT_EQ(fetcher.pinned_rowsets().size(), 1);

    std::vector<uint32_t> cids {1};
    Block old_values = schema->create_storage_block(cids);
    std::map<uint32_t, uint32_t> read_index;
    auto st = fetcher.read_columns(*schema, cids, old_values, &read_index,
                                   /*force_read_old_delete_signs=*/false);
    ASSERT_TRUE(st.ok()) << st;

    ASSERT_EQ(old_values.rows(), 2);
    ASSERT_EQ(read_index.size(), 2);
    EXPECT_EQ(read_int(old_values, 0, read_index[0]), 33); // dst 0 <- row 2
    EXPECT_EQ(read_int(old_values, 0, read_index[1]), 11); // dst 1 <- row 0
}

TEST_F(HistoricalRowFetcherTest, RowidReadsUseTemporaryTsoUntilPublish) {
    auto schema = create_mow_schema(/*has_seq=*/false);
    TabletColumn tso_column;
    tso_column.set_unique_id(3);
    tso_column.set_name(COMMIT_TSO_COL);
    tso_column.set_type(FieldType::OLAP_FIELD_TYPE_BIGINT);
    tso_column.set_is_nullable(false);
    tso_column.set_length(8);
    tso_column.set_index_length(8);
    tso_column.set_default_value("0");
    schema->append_column(std::move(tso_column));

    TabletSharedPtr tablet;
    auto rowset = write_rowset(schema, 5005, 0, {{1, 11}, {2, 22}}, &tablet);
    ASSERT_NE(rowset, nullptr);
    ASSERT_EQ(rowset->commit_tso(), TsoRange(-1, -1));
    // CloudTabletCalcDeleteBitmapTask sets the version while the rowset is still unpublished.
    rowset->set_version(Version(6, 6));
    std::map<RowsetId, RowsetSharedPtr> rowsets {{rowset->rowset_id(), rowset}};
    FixedReadPlan read_plan;
    read_plan.prepare_to_read(RowLocation {rowset->rowset_id(), 0, 1}, 0);
    read_plan.prepare_to_read(RowLocation {rowset->rowset_id(), 0, 0}, 1);
    const std::vector<uint32_t> cids {3};

    auto check_read = [&](int64_t expected_tso) {
        auto block = schema->create_storage_block(cids);
        std::map<uint32_t, uint32_t> read_index;
        auto st = read_plan.read_columns_by_plan(*schema, cids, rowsets, block, &read_index,
                                                 FixedReadPlan::ReadStrategy::COLUMN_STORE, false);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(block.rows(), 2);
        const auto& values = assert_cast<const ColumnInt64&>(*block.get_by_position(0).column);
        EXPECT_EQ(values.get_element(0), expected_tso);
        EXPECT_EQ(values.get_element(1), expected_tso);

        MutableColumnPtr column = ColumnInt64::create();
        st = BaseTablet::fetch_value_by_rowids(rowset, 0, {1, 0}, schema->column(3), column);
        ASSERT_TRUE(st.ok()) << st;
        const auto& scalar_values = assert_cast<const ColumnInt64&>(*column);
        ASSERT_EQ(scalar_values.size(), 2);
        EXPECT_EQ(scalar_values.get_element(0), expected_tso);
        EXPECT_EQ(scalar_values.get_element(1), expected_tso);
    };

    // An assigned version with unknown TSO must still fail in the generic reader.
    auto block = schema->create_storage_block(cids);
    std::map<uint32_t, uint32_t> read_index;
    auto st = read_plan.read_columns_by_plan(*schema, cids, rowsets, block, &read_index,
                                             FixedReadPlan::ReadStrategy::COLUMN_STORE, false);
    ASSERT_TRUE(st.is<ErrorCode::INTERNAL_ERROR>()) << st;
    EXPECT_NE(st.to_string().find("requires a valid commit tso"), std::string::npos);

    // Cloud delete-bitmap calculation supplies this placeholder before partial-update reads.
    // The reader needs no publish-state flag and must not cache the temporary constant.
    rowset->rowset_meta()->set_commit_tso(0);
    ASSERT_NO_FATAL_FAILURE(check_read(0));

    constexpr int64_t commit_tso = 123456;
    rowset->make_visible(Version(6, 6), commit_tso);
    ASSERT_NO_FATAL_FAILURE(check_read(commit_tso));
}

// Fetching __DORIS_COMMIT_TSO_COL__ by rowid (MoW UPDATE/DELETE/partial update path) must return
// the rowset's commit_tso and must not poison ColumnReaderCache with the on-disk 0 placeholder for
// subsequent full-segment reads (e.g. time-travel snapshot or Cloud vertical compaction) or reads
// with a different request commit_tso.
TEST_F(HistoricalRowFetcherTest, FetchValueByRowidsDoesNotPoisonCommitTsoCache) {
    auto schema = create_mow_schema(/*has_seq=*/false);
    TabletColumn tso_column;
    tso_column.set_unique_id(3);
    tso_column.set_name(COMMIT_TSO_COL);
    tso_column.set_type(FieldType::OLAP_FIELD_TYPE_BIGINT);
    tso_column.set_is_nullable(false);
    tso_column.set_length(8);
    tso_column.set_index_length(8);
    tso_column.set_default_value("0");
    schema->append_column(std::move(tso_column));

    TabletSharedPtr tablet;
    auto rowset = write_rowset(schema, 5006, 2, {{1, 11}, {2, 22}, {3, 33}}, &tablet);
    ASSERT_NE(rowset, nullptr);
    constexpr int64_t kCommitTso1 = 471386318432632833L;
    constexpr int64_t kCommitTso2 = kCommitTso1 + 100;
    rowset->make_visible(Version(2, 2), kCommitTso1);

    // 1. Single-column rowid fetch via BaseTablet::_get_segment_column_iterator (use_cache=true).
    MutableColumnPtr single_col = ColumnInt64::create();
    auto st = BaseTablet::fetch_value_by_rowids(rowset, 0, {0}, schema->column(3), single_col);
    ASSERT_TRUE(st.ok()) << st;
    const auto& single_vals = assert_cast<const ColumnInt64&>(*single_col);
    ASSERT_EQ(single_vals.size(), 1);
    EXPECT_EQ(single_vals.get_element(0), kCommitTso1);

    // 2. Multi-column rowid fetch via BaseTablet::fetch_values_by_rowids.
    MutableColumns multi_cols;
    multi_cols.emplace_back(ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create()));
    multi_cols.emplace_back(ColumnInt64::create());
    st = BaseTablet::fetch_values_by_rowids(rowset, *schema, 0, {0}, {1, 3}, multi_cols);
    ASSERT_TRUE(st.ok()) << st;
    const auto& multi_tso_vals = assert_cast<const ColumnInt64&>(*multi_cols[1]);
    ASSERT_EQ(multi_tso_vals.size(), 1);
    EXPECT_EQ(multi_tso_vals.get_element(0), kCommitTso1);

    // 3. Reuse the same cached Segment from SegmentCache and scan all 3 rows (including untouched
    // surviving rows 1 and 2) with kCommitTso1 and then kCommitTso2.
    SegmentCacheHandle cache_handle;
    auto beta_rowset = std::static_pointer_cast<BetaRowset>(rowset);
    st = SegmentLoader::instance()->load_segments(beta_rowset, &cache_handle, /*use_cache=*/true);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(cache_handle.get_segments().size(), 1);
    const auto& cached_segment = cache_handle.get_segments()[0];

    auto scan_all_commit_tso = [&](int64_t request_tso) {
        OlapReaderStatistics stats;
        StorageReadOptions opts(stats);
        opts.version = Version(2, 2);
        opts.commit_tso = TsoRange(request_tso, request_tso);
        opts.io_ctx.reader_type = ReaderType::READER_QUERY;

        segment_v2::ColumnIteratorUPtr iter;
        ASSERT_TRUE(cached_segment->new_column_iterator(schema->column(3), &iter, &opts).ok());
        segment_v2::ColumnIteratorOptions iter_opts;
        iter_opts.stats = &stats;
        iter_opts.file_reader = cached_segment->file_reader().get();
        iter_opts.io_ctx = opts.io_ctx;
        ASSERT_TRUE(iter->init(iter_opts).ok());
        ASSERT_TRUE(iter->seek_to_ordinal(0).ok());

        MutableColumnPtr dst = ColumnInt64::create();
        size_t n = 3;
        bool has_null = false;
        ASSERT_TRUE(iter->next_batch(&n, dst, &has_null).ok());
        ASSERT_EQ(n, 3);
        const auto& vals = assert_cast<const ColumnInt64&>(*dst);
        for (size_t i = 0; i < 3; ++i) {
            EXPECT_EQ(vals.get_element(i), request_tso) << "row " << i;
        }
    };

    ASSERT_NO_FATAL_FAILURE(scan_all_commit_tso(kCommitTso1));
    ASSERT_NO_FATAL_FAILURE(scan_all_commit_tso(kCommitTso2));
}

// A full row-store schema can still read a narrow projection directly from physical columns.
// Both sources must preserve planned row order and delete-sign semantics.
TEST_F(HistoricalRowFetcherTest, FixedPlanColumnStoreReadMatchesRowStore) {
    auto schema = create_row_store_schema();
    TabletSharedPtr tablet;
    auto rowset = write_rowset(schema, 5002, 2, {{1, 11, 0, 0}, {2, 22, 0, 1}}, &tablet);
    std::map<RowsetId, RowsetSharedPtr> rowsets {{rowset->rowset_id(), rowset}};

    FixedReadPlan read_plan;
    read_plan.prepare_to_read(RowLocation {rowset->rowset_id(), 0, 1}, /*dst_pos=*/0);
    read_plan.prepare_to_read(RowLocation {rowset->rowset_id(), 0, 0}, /*dst_pos=*/1);

    const std::vector<uint32_t> cids {0, 1};
    auto column_store_block = schema->create_storage_block(cids);
    auto row_store_block = schema->create_storage_block(cids);
    std::map<uint32_t, uint32_t> column_store_read_index;
    std::map<uint32_t, uint32_t> row_store_read_index;

    ASSERT_TRUE(read_plan
                        .read_columns_by_plan(*schema, cids, rowsets, column_store_block,
                                              &column_store_read_index,
                                              FixedReadPlan::ReadStrategy::COLUMN_STORE,
                                              /*force_read_old_delete_signs=*/true)
                        .ok());
    ASSERT_TRUE(read_plan
                        .read_columns_by_plan(*schema, cids, rowsets, row_store_block,
                                              &row_store_read_index,
                                              FixedReadPlan::ReadStrategy::PREFER_ROW_STORE,
                                              /*force_read_old_delete_signs=*/true)
                        .ok());

    EXPECT_EQ(column_store_read_index, row_store_read_index);
    EXPECT_EQ(column_store_block.dump_data(), row_store_block.dump_data());
    ASSERT_EQ(column_store_block.rows(), 2);
    EXPECT_EQ(read_int(column_store_block, 0, 0), 2);
    EXPECT_EQ(read_int(column_store_block, 0, 1), 1);
    EXPECT_EQ(read_int(column_store_block, 1, 0), 22);
    EXPECT_EQ(read_int(column_store_block, 1, 1), 11);
    EXPECT_EQ(read_tinyint(column_store_block, 2, 0), 1);
    EXPECT_EQ(read_tinyint(column_store_block, 2, 1), 0);
}

// The production publish-conflict rebuild must read the current rowset's update projection from
// physical columns, while the historical missing projection still uses the row store. The batch
// physical read must load/locate each planned segment once, not once per update column.
TEST_F(HistoricalRowFetcherTest, PublishConflictUsesBatchedColumnStoreForCurrentProjection) {
    auto schema = create_row_store_schema(/*has_seq=*/true);
    TabletSharedPtr tablet;
    auto current_rowset = write_rowset(schema, 5003, 3, {{1, 101, 5, 0}}, &tablet);
    auto historical_rowset = write_rowset(schema, 5004, 2, {{1, 11, 3, 0}}, &tablet);

    auto partial_update_info = std::make_shared<PartialUpdateInfo>();
    ASSERT_TRUE(partial_update_info
                        ->init(kTabletId, /*txn_id=*/1, *schema,
                               UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND, {"k", "v"},
                               /*is_strict_mode=*/false, /*timestamp_ms=*/0,
                               /*nano_seconds=*/0, "UTC", "")
                        .ok());

    FixedReadPlan read_plan_update;
    read_plan_update.prepare_to_read(
            RowLocation {current_rowset->rowset_id(), /*segment_id=*/0, /*row_id=*/0},
            /*dst_pos=*/0);
    FixedReadPlan read_plan_historical;
    read_plan_historical.prepare_to_read(
            RowLocation {historical_rowset->rowset_id(), /*segment_id=*/0, /*row_id=*/0},
            /*dst_pos=*/0);
    std::map<RowsetId, RowsetSharedPtr> rowsets {
            {current_rowset->rowset_id(), current_rowset},
            {historical_rowset->rowset_id(), historical_rowset}};

    int current_segment_loads = 0;
    int historical_segment_loads = 0;
    int current_batch_reads = 0;
    int current_row_store_reads = 0;
    int historical_row_store_reads = 0;
    size_t current_batch_column_count = 0;
    auto* sync_point = SyncPoint::get_instance();
    SyncPoint::CallbackGuard load_segment_guard;
    SyncPoint::CallbackGuard batch_read_guard;
    SyncPoint::CallbackGuard row_store_read_guard;
    sync_point->set_call_back(
            "BaseTablet::_load_segment",
            [&](auto&& args) {
                auto* rowset = try_any_cast<BetaRowset*>(args[0]);
                if (rowset->rowset_id() == current_rowset->rowset_id()) {
                    ++current_segment_loads;
                } else if (rowset->rowset_id() == historical_rowset->rowset_id()) {
                    ++historical_segment_loads;
                }
            },
            &load_segment_guard);
    sync_point->set_call_back(
            "BaseTablet::fetch_values_by_rowids",
            [&](auto&& args) {
                auto* rowset = try_any_cast<BetaRowset*>(args[0]);
                if (rowset->rowset_id() == current_rowset->rowset_id()) {
                    ++current_batch_reads;
                    current_batch_column_count =
                            try_any_cast<const std::vector<uint32_t>*>(args[1])->size();
                }
            },
            &batch_read_guard);
    sync_point->set_call_back(
            "BaseTablet::fetch_value_through_row_column",
            [&](auto&& args) {
                auto* rowset = try_any_cast<BetaRowset*>(args[0]);
                if (rowset->rowset_id() == current_rowset->rowset_id()) {
                    ++current_row_store_reads;
                } else if (rowset->rowset_id() == historical_rowset->rowset_id()) {
                    ++historical_row_store_reads;
                }
            },
            &row_store_read_guard);
    sync_point->enable_processing();

    auto output_block = schema->create_storage_block();
    auto st = BaseTablet::generate_new_block_for_partial_update(
            schema, partial_update_info.get(), read_plan_historical, read_plan_update, rowsets,
            &output_block);
    sync_point->disable_processing();

    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(output_block.rows(), 1);
    EXPECT_EQ(read_int(output_block, 0, 0), 1);
    EXPECT_EQ(read_int(output_block, 1, 0), 101);
    EXPECT_EQ(read_int(output_block, 2, 0), 3);
    EXPECT_EQ(read_tinyint(output_block, 3, 0), 0);
    EXPECT_EQ(current_batch_reads, 1);
    EXPECT_EQ(current_batch_column_count, 2);
    EXPECT_EQ(current_row_store_reads, 0);
    EXPECT_EQ(historical_row_store_reads, 1);
    EXPECT_EQ(current_segment_loads, 1);
    EXPECT_EQ(historical_segment_loads, 1);
}

// The fixed partial update fill: rows flagged for a historical read take the old value, rows
// flagged use-default take the column default.
TEST_F(HistoricalRowFetcherTest, FillMissingColumnsMixesHistoryAndDefaults) {
    auto schema = create_mow_schema(/*has_seq=*/false);
    TabletSharedPtr tablet;
    auto rowset = write_rowset(schema, 5011, 2, {{1, 11}, {2, 22}, {3, 33}}, &tablet);

    HistoricalRowFetcher fetcher {
            make_fetcher_ctx(schema, tablet, key_only_partial_update(schema))};
    fetcher.pin_rowset(rowset);
    // input rows are keys 1, 3 and the brand-new 99
    fetcher.plan_fixed_read(RowLocation {rowset->rowset_id(), 0, 0}, /*dst_pos=*/0);
    fetcher.plan_fixed_read(RowLocation {rowset->rowset_id(), 0, 2}, /*dst_pos=*/1);

    Block input = key_block(schema, {1, 3, 99});
    Block full_block = schema->create_storage_block();
    full_block.replace_by_position(0, input.get_by_position(0).column);
    std::vector<bool> use_default_or_null_flag {false, false, true};

    auto st = fetcher.fill_missing_columns(*schema, full_block, use_default_or_null_flag,
                                           /*has_default_or_nullable=*/true,
                                           /*segment_start_pos=*/0, &input);
    ASSERT_TRUE(st.ok()) << st;

    ASSERT_EQ(full_block.rows(), 3);
    EXPECT_EQ(read_int(full_block, 1, 0), 11);
    EXPECT_EQ(read_int(full_block, 1, 1), 33);
    EXPECT_EQ(read_int(full_block, 1, 2), 0); // column default, not NULL
    EXPECT_FALSE(read_is_null(full_block, 1, 2));
}

// A fixed partial update may read history from a segment written before a later value column was
// added. The historical row fetch must synthesize that column's schema default for both an
// existing key and a brand-new key instead of treating the old segment as malformed.
TEST_F(HistoricalRowFetcherTest, FillAddedColumnFromHistoricalSegmentDefault) {
    auto historical_schema = create_mow_schema(/*has_seq=*/false);
    historical_schema->set_schema_version(1);
    TabletSharedPtr tablet;
    auto rowset = write_rowset(historical_schema, 5012, 2, {{1, 11}}, &tablet);

    auto current_schema = std::make_shared<TabletSchema>(*historical_schema);
    TabletColumn added_column;
    added_column.set_unique_id(3);
    added_column.set_name("added_v");
    added_column.set_type(FieldType::OLAP_FIELD_TYPE_INT);
    added_column.set_is_key(false);
    added_column.set_is_nullable(false);
    added_column.set_length(4);
    added_column.set_index_length(4);
    added_column.set_aggregation_method(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE);
    added_column.set_default_value("99");
    current_schema->append_column(std::move(added_column));
    current_schema->set_schema_version(2);
    tablet->update_max_version_schema(current_schema);

    HistoricalRowFetcher fetcher {
            make_fetcher_ctx(current_schema, tablet, key_only_partial_update(current_schema))};
    fetcher.pin_rowset(rowset);
    fetcher.plan_fixed_read(RowLocation {rowset->rowset_id(), 0, 0}, /*dst_pos=*/0);

    Block input = key_block(current_schema, {1, 99});
    Block full_block = current_schema->create_storage_block();
    full_block.replace_by_position(0, input.get_by_position(0).column);
    std::vector<bool> use_default_or_null_flag {false, true};

    auto st = fetcher.fill_missing_columns(*current_schema, full_block, use_default_or_null_flag,
                                           /*has_default_or_nullable=*/true,
                                           /*segment_start_pos=*/0, &input);
    ASSERT_TRUE(st.ok()) << st;

    ASSERT_EQ(2, full_block.rows());
    EXPECT_EQ(11, read_int(full_block, 1, 0));
    EXPECT_EQ(0, read_int(full_block, 1, 1));
    EXPECT_EQ(99, read_int(full_block, 3, 0));
    EXPECT_EQ(99, read_int(full_block, 3, 1));
}

// A row whose historical value sits behind a delete sign gets the default instead: the old row is
// gone, there is nothing to carry forward.
TEST_F(HistoricalRowFetcherTest, FillMissingColumnsSkipsDeletedHistory) {
    auto schema = create_mow_schema(/*has_seq=*/false);
    TabletSharedPtr tablet;
    auto rowset = write_rowset(schema, 5021, 2, {{1, 11, 0, 0}, {2, 22, 0, 1}}, &tablet);

    HistoricalRowFetcher fetcher {
            make_fetcher_ctx(schema, tablet, key_only_partial_update(schema))};
    fetcher.pin_rowset(rowset);
    fetcher.plan_fixed_read(RowLocation {rowset->rowset_id(), 0, 0}, /*dst_pos=*/0);
    fetcher.plan_fixed_read(RowLocation {rowset->rowset_id(), 0, 1}, /*dst_pos=*/1);

    Block input = key_block(schema, {1, 2});
    Block full_block = schema->create_storage_block();
    full_block.replace_by_position(0, input.get_by_position(0).column);
    std::vector<bool> use_default_or_null_flag {false, false};

    auto st = fetcher.fill_missing_columns(*schema, full_block, use_default_or_null_flag,
                                           /*has_default_or_nullable=*/true,
                                           /*segment_start_pos=*/0, &input);
    ASSERT_TRUE(st.ok()) << st;

    ASSERT_EQ(full_block.rows(), 2);
    EXPECT_EQ(read_int(full_block, 1, 0), 11); // live old row
    EXPECT_EQ(read_int(full_block, 1, 1), 0);  // old row was delete-signed
}

} // namespace doris
