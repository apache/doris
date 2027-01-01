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

#include "storage/segment/historical_row_retriever.h"

#include <gtest/gtest.h>

#include <map>
#include <memory>
#include <vector>

#include "core/column/column_nullable.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_number.h"
#include "storage/changelog.h"
#include "storage/mow/historical_row_fetcher.h"
#include "storage/mow/mow_transform_test_base.h"
#include "storage/partial_update_info.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset_writer_context.h"

namespace doris {

using segment_v2::PrimaryKeyModelRowRetriever;

// The changelog retriever probes the primary key index for every incoming row to decide the
// changelog operator and, when needed, to read the old row.
class HistoricalRowRetrieverTest : public MowTransformTestBase {
protected:
    std::shared_ptr<PartialUpdateInfo> key_only_partial_update(const TabletSchemaSPtr& schema) {
        auto info = std::make_shared<PartialUpdateInfo>();
        EXPECT_TRUE(info->init(kTabletId, /*txn_id=*/1, *schema,
                               UniqueKeyUpdateModePB::UPDATE_FIXED_COLUMNS,
                               PartialUpdateNewRowPolicyPB::APPEND, {"k"}, /*is_strict_mode=*/false,
                               /*timestamp_ms=*/0, /*nano_seconds=*/0, "UTC", "")
                            .ok());
        return info;
    }

    void fill_rowset_ctx(RowsetWriterContext* ctx, const TabletSchemaSPtr& schema,
                         const TabletSharedPtr& tablet,
                         const std::shared_ptr<PartialUpdateInfo>& info, bool need_before) {
        ctx->tablet_id = kTabletId;
        ctx->tablet = tablet;
        ctx->tablet_schema = schema;
        ctx->partial_update_info = info;
        ctx->write_type = DataWriteType::TYPE_DIRECT;
        ctx->write_changelog_opt().enable = true;
        auto layout = std::make_shared<changelog::ResolvedChangelogLayout>();
        layout->source_schema = schema;
        layout->need_historical_value = need_before;
        ctx->write_changelog_opt().write_changelog_config().layout = std::move(layout);
    }

    // A block holding the key column and the sequence column, in that order.
    static Block key_seq_block(const TabletSchemaSPtr& schema, int32_t key, int32_t seq) {
        Block block = schema->create_storage_block(
                {0, static_cast<uint32_t>(schema->sequence_col_idx())});
        block.get_by_position(0).column->assert_mutable()->insert_data(
                reinterpret_cast<const char*>(&key), sizeof(int32_t));
        block.get_by_position(1).column->assert_mutable()->insert_data(
                reinterpret_cast<const char*>(&seq), sizeof(int32_t));
        return block;
    }

    // A block holding only the key column, plus the full-width block the AFTER image is built into.
    static Block key_block(const TabletSchemaSPtr& schema, const std::vector<int32_t>& keys) {
        Block block = schema->create_storage_block({0});
        auto* column = block.get_by_position(0).column->assert_mutable().get();
        for (int32_t k : keys) {
            column->insert_data(reinterpret_cast<const char*>(&k), sizeof(int32_t));
        }
        return block;
    }
};

// An existing key becomes an update whose old value is read, a missing key becomes an append that
// takes the column default.
TEST_F(HistoricalRowRetrieverTest, UpdateReadsHistoryAndAppendTakesDefault) {
    auto schema = create_mow_schema(/*has_seq=*/false); // k(0) v(1) delete_sign(2)
    TabletSharedPtr tablet;
    auto rowset = write_rowset(schema, 6001, 2, {{1, 11}, {2, 22}}, &tablet);
    auto mow = make_mow_context(100, {rowset});
    auto info = key_only_partial_update(schema);

    RowsetWriterContext rowset_ctx;
    fill_rowset_ctx(&rowset_ctx, schema, tablet, info, /*need_before=*/false);

    Block input = key_block(schema, {1, 99});
    std::vector<const IColumn*> key_columns {input.get_by_position(0).column.get()};

    PrimaryKeyModelRowRetriever retriever;
    ASSERT_TRUE(retriever.init(rowset_ctx.make_historical_row_retriever_context()).ok());
    ASSERT_TRUE(retriever.prepare_lookup_plan_from_source_columns(key_columns, nullptr, mow).ok());
    auto st = retriever.retrieve_historical_row(/*delete_sign_column_data=*/nullptr, 0, 2);
    ASSERT_TRUE(st.ok()) << st;

    ASSERT_EQ(retriever.get_operators().size(), 2);
    EXPECT_EQ(retriever.get_operators()[0], ChangelogOp::UPDATE);
    EXPECT_EQ(retriever.get_operators()[1], ChangelogOp::APPEND);
    // a read-only probe: the load's delete bitmap must stay untouched
    EXPECT_EQ(mow->delete_bitmap->cardinality(), 0U);

    Block after_block = schema->create_storage_block();
    after_block.replace_by_position(0, input.get_by_position(0).column);
    st = retriever.build_after_block(&after_block, 0, 2);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(read_int(after_block, 1, 0), 11); // old value of key 1
    EXPECT_EQ(read_int(after_block, 1, 1), 0);  // brand-new key 99 -> default
}

// A singleton rowset stores a zero placeholder (including in its row-store document).
// A compacted rowset stores individual commit TSOs. Both paths must align the TSO with
// the probed row even when the input order differs from the order on disk.
TEST_F(HistoricalRowRetrieverTest, BeforeCommitTsoFollowsTheLivePredecessor) {
    for (bool row_store : {false, true}) {
        auto schema =
                with_commit_tso(row_store ? create_row_store_schema() : create_mow_schema(false));
        TabletSharedPtr tablet;
        auto rowset = write_rowset_block(
                schema, row_store ? 6021 : 6022, 2,
                [&](Block& block) {
                    auto guard = block.mutate_columns_scoped();
                    auto& cols = guard.mutable_columns();
                    for (int32_t key : {1, 2, 3}) {
                        cols[0]->insert_data(reinterpret_cast<const char*>(&key), sizeof(key));
                        cols[1]->insert_default(); // an all-NULL live predecessor still has a TSO
                        assert_cast<ColumnInt8&>(*cols[schema->delete_sign_idx()])
                                .insert_value(key == 2);
                        if (row_store) {
                            cols[schema->field_index(BeConsts::ROW_STORE_COL)]->insert_default();
                        }
                        assert_cast<ColumnInt64&>(*cols.back()).insert_value(key == 1 ? 10 : 30);
                    }
                },
                &tablet);

        for (bool compacted : {false, true}) {
            rowset->set_version(compacted ? Version(2, 3) : Version(2, 2));
            rowset->rowset_meta()->set_commit_tso(compacted ? TsoRange(10, 30) : TsoRange(20, 20));
            RowsetWriterContext ctx;
            fill_rowset_ctx(&ctx, schema, tablet, key_only_partial_update(schema), true);
            PrimaryKeyModelRowRetriever retriever;
            ASSERT_TRUE(retriever.init(ctx.make_historical_row_retriever_context()).ok());
            Block input = key_block(schema, {3, 99, 1, 2});
            ASSERT_TRUE(retriever
                                .prepare_lookup_plan_from_source_columns(
                                        {input.get_by_position(0).column.get()}, nullptr,
                                        make_mow_context(100, {rowset}))
                                .ok());
            ASSERT_TRUE(retriever.retrieve_historical_row(nullptr, 0, 4).ok());

            Block before = schema->create_storage_block({1});
            auto prev = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
            ASSERT_TRUE(retriever.build_before_block(&before, {1}, 4, *prev).ok());
            EXPECT_EQ(prev->get_nested_column().get_int(0), compacted ? 30 : 20);
            EXPECT_FALSE(prev->is_null_at(0));
            EXPECT_TRUE(prev->is_null_at(1));
            EXPECT_FALSE(prev->is_null_at(2));
            EXPECT_EQ(prev->get_nested_column().get_int(2), compacted ? 10 : 20);
            EXPECT_TRUE(prev->is_null_at(3));

            // Publish must use its selected location even when an independent probe of this
            // tablet could find a different predecessor. A Cloud subtransaction still needs
            // the intermediate business value for DETAIL; its physical TSO is the same-transaction marker.
            PrimaryKeyModelRowRetriever publish;
            auto& source = ctx.write_changelog_opt().write_changelog_config().source;
            source.publish_commit_tso = compacted ? 30 : -1;
            ASSERT_TRUE(publish.init(ctx.make_historical_row_retriever_context()).ok());
            publish.plan_publish_predecessors({{rowset, {rowset->rowset_id(), 0, 0}, true},
                                               {rowset, {rowset->rowset_id(), 0, 2}, false},
                                               {}},
                                              nullptr);
            auto publish_tso = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
            Block keys_only;
            ASSERT_TRUE(publish.build_before_block(&keys_only, {}, 3, *publish_tso).ok());
            ASSERT_FALSE(publish_tso->is_null_at(0));
            ASSERT_FALSE(publish_tso->is_null_at(1));
            EXPECT_TRUE(publish_tso->is_null_at(2));
            EXPECT_EQ(publish.get_operators().at(2), ChangelogOp::APPEND);
            EXPECT_EQ(publish_tso->get_nested_column().get_int(0),
                      changelog::SAME_TXN_PREDECESSOR_TSO);
            EXPECT_EQ(publish_tso->get_nested_column().get_int(1),
                      compacted ? changelog::SAME_TXN_PREDECESSOR_TSO : 20);
        }
    }
}

TEST_F(HistoricalRowRetrieverTest, FullUpsertIgnoresRetiredSequenceTombstone) {
    auto schema = create_mow_schema(true);
    TabletSharedPtr tablet;
    auto old = write_rowset(schema, 6031, 2, {{1, 10, 20, 1}, {2, 20, 20, 0}}, &tablet);
    ASSERT_TRUE(tablet->set_tablet_state(TABLET_RUNNING).ok());
    ASSERT_TRUE(tablet->add_rowset(old).ok());
    auto mow = make_mow_context(2, {old});

    // Simulate FULL replacing the flush snapshot before the writer probes it.
    // The tombstone for k=1 is gone, but the live higher-sequence k=2 must still win.
    TabletSharedPtr unused;
    auto compacted = write_rowset(schema, 6032, 2, {{2, 20, 20, 0}}, &unused);
    compacted->set_version({0, 2});
    ASSERT_TRUE(tablet->add_rowset(compacted).ok());
    auto block = schema->create_storage_block();
    {
        auto guard = block.mutate_columns_scoped();
        auto& cols = guard.mutable_columns();
        for (int32_t key : {1, 2}) {
            cols[0]->insert(Field::create_field<TYPE_INT>(key));
            cols[1]->insert_default();
            cols[2]->insert(Field::create_field<TYPE_INT>(15));
            cols[3]->insert_default();
        }
    }
    RowsetSharedPtr incoming;
    auto st = flush_partial_rowset(schema, 6033, 3, tablet, mow, nullptr, &block, &incoming);
    ASSERT_TRUE(st.ok()) << st;
    std::vector<segment_v2::SegmentSharedPtr> segments;
    ASSERT_TRUE(std::static_pointer_cast<BetaRowset>(incoming)->load_segments(&segments).ok());
    st = BaseTablet::commit_phase_update_delete_bitmap(
            tablet, incoming, *mow->rowset_ids, mow->delete_bitmap, segments, mow->txn_id, nullptr);
    ASSERT_TRUE(st.ok()) << st;
    const DeleteBitmap::BitmapKey key {incoming->rowset_id(), 0, DeleteBitmap::TEMP_VERSION_COMMON};
    EXPECT_FALSE(mow->delete_bitmap->contains(key, 0));
    EXPECT_TRUE(mow->delete_bitmap->contains(key, 1));
}

// A private bitmap accumulated for an explicit transaction can hide the first matching
// physical key, even if that key has a sequence higher than the new row's sequence.
TEST_F(HistoricalRowRetrieverTest, PublishProbeSkipsMaskedSequenceLoser) {
    auto schema = create_mow_schema(true);
    TabletSharedPtr tablet;
    auto live = write_rowset(schema, 6023, 2, {{1, 10, 30, 0}}, &tablet);
    auto masked = write_rowset(schema, 6024, 3, {{1, 11, 20, 0}}, &tablet);
    auto bitmap = std::make_shared<DeleteBitmap>(tablet->tablet_meta()->delete_bitmap());
    bitmap->add({masked->rowset_id(), 0, 3}, 0);
    RowKeyEncoder encoder(*schema, true);
    std::vector<RowsetSharedPtr> rowsets {masked, live};
    for (int32_t seq : {15, 35}) {
        auto key = encode_key_with_seq(schema, encoder, 1, seq);
        RowLocation loc;
        RowsetSharedPtr found;
        std::vector<std::unique_ptr<SegmentCacheHandle>> segments(2);
        Status st = tablet->lookup_row_key(key, schema.get(), true, rowsets, &loc, 3, segments,
                                           &found, false, nullptr, nullptr, bitmap);
        ASSERT_TRUE(st.ok() || st.is<ErrorCode::KEY_ALREADY_EXISTS>()) << st;
        EXPECT_EQ(st.ok(), seq == 35);
        EXPECT_EQ(found, live);
        EXPECT_EQ(loc.rowset_id, live->rowset_id());
    }
}

// A delete-signed row: without the BEFORE image there is nothing to read back, with it the old row
// must still be fetched so the BEFORE columns can be filled.
TEST_F(HistoricalRowRetrieverTest, DeleteReadsHistoryOnlyWhenBeforeImageIsWanted) {
    for (bool need_before : {false, true}) {
        auto schema = with_commit_tso(create_mow_schema(/*has_seq=*/false));
        TabletSharedPtr tablet;
        auto rowset = write_rowset(schema, need_before ? 6011 : 6012, 2, {{1, 11}}, &tablet);
        rowset->rowset_meta()->set_commit_tso(20);
        auto mow = make_mow_context(100, {rowset});
        auto info = key_only_partial_update(schema);

        RowsetWriterContext rowset_ctx;
        fill_rowset_ctx(&rowset_ctx, schema, tablet, info, need_before);

        Block input = key_block(schema, {1});
        std::vector<const IColumn*> key_columns {input.get_by_position(0).column.get()};
        std::vector<Int8> delete_signs {1};

        PrimaryKeyModelRowRetriever retriever;
        ASSERT_TRUE(retriever.init(rowset_ctx.make_historical_row_retriever_context()).ok());
        ASSERT_TRUE(
                retriever.prepare_lookup_plan_from_source_columns(key_columns, nullptr, mow).ok());
        auto st = retriever.retrieve_historical_row(delete_signs.data(), 0, 1);
        ASSERT_TRUE(st.ok()) << st;

        ASSERT_EQ(retriever.get_operators().size(), 1);
        EXPECT_EQ(retriever.get_operators()[0], ChangelogOp::DELETE);

        Block before_block = schema->create_storage_block({1});
        auto prev_tso = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
        st = retriever.build_before_block(&before_block, {1}, 1, *prev_tso);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(before_block.rows(), 1);
        EXPECT_EQ(prev_tso->is_null_at(0), !need_before);
        EXPECT_EQ(read_is_null(before_block, 0, 0), !need_before) << "need_before=" << need_before;
        if (need_before) {
            EXPECT_EQ(read_int(before_block, 0, 0), 11);
        }
    }
}

// A row that loses on sequence: the writers would stop reading the old row here, the retriever must
// not — the surviving old row is what the changelog reports. This is the retriever's
// `use_defaults_for_seq_loser = false`.
TEST_F(HistoricalRowRetrieverTest, RowLosingOnSequenceStillReadsTheStoredRow) {
    auto schema =
            with_commit_tso(create_mow_schema(/*has_seq=*/true)); // k(0) v(1) seq(2) delete_sign(3)
    TabletSharedPtr tablet;
    auto rowset = write_rowset(schema, 6031, 2, {{1, 11, 10, 0}}, &tablet);
    rowset->rowset_meta()->set_commit_tso(20);
    auto mow = make_mow_context(100, {rowset});
    auto info = key_only_partial_update(schema);

    RowsetWriterContext rowset_ctx;
    fill_rowset_ctx(&rowset_ctx, schema, tablet, info, /*need_before=*/false);

    // incoming sequence 5 < stored 10
    Block input = key_seq_block(schema, /*key=*/1, /*seq=*/5);
    std::vector<const IColumn*> key_columns {input.get_by_position(0).column.get()};
    const IColumn* seq_column = input.get_by_position(1).column.get();

    PrimaryKeyModelRowRetriever retriever;
    ASSERT_TRUE(retriever.init(rowset_ctx.make_historical_row_retriever_context()).ok());
    ASSERT_TRUE(
            retriever.prepare_lookup_plan_from_source_columns(key_columns, seq_column, mow).ok());
    auto st = retriever.retrieve_historical_row(nullptr, 0, 1);
    ASSERT_TRUE(st.ok()) << st;

    ASSERT_EQ(retriever.get_operators().size(), 1);
    EXPECT_EQ(retriever.get_operators()[0], ChangelogOp::UPDATE);
    EXPECT_EQ(mow->delete_bitmap->cardinality(), 0U); // MarkDeleted::NONE: nothing is marked

    Block before_block = schema->create_storage_block({1});
    auto prev_tso = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    ASSERT_TRUE(retriever.build_before_block(&before_block, {1}, 1, *prev_tso).ok());
    ASSERT_EQ(before_block.rows(), 1);
    EXPECT_FALSE(read_is_null(before_block, 0, 0));
    EXPECT_EQ(read_int(before_block, 0, 0), 11); // the row that survives
}

// One retriever per flush, the way the derive stage builds them. The first block goes through the
// production order -- AFTER then BEFORE, both served by the same read plan -- and the second block
// gets a fresh retriever for a key that is a miss, so a plan leaking across retrievers would be
// observable: a stale entry would be read back into the BEFORE image of a row with no history.
TEST_F(HistoricalRowRetrieverTest, PerFlushRetrieverKeepsNoStateFromTheLastBlock) {
    auto schema = with_commit_tso(create_mow_schema(/*has_seq=*/false));
    TabletSharedPtr tablet;
    auto rowset = write_rowset(schema, 6021, 2, {{1, 11}, {2, 22}}, &tablet);
    rowset->rowset_meta()->set_commit_tso(20);
    auto mow = make_mow_context(100, {rowset});
    auto info = key_only_partial_update(schema);

    RowsetWriterContext rowset_ctx;
    fill_rowset_ctx(&rowset_ctx, schema, tablet, info, /*need_before=*/true);

    PrimaryKeyModelRowRetriever retriever;
    ASSERT_TRUE(retriever.init(rowset_ctx.make_historical_row_retriever_context()).ok());

    Block first = key_block(schema, {1});
    {
        std::vector<const IColumn*> key_columns {first.get_by_position(0).column.get()};
        ASSERT_TRUE(
                retriever.prepare_lookup_plan_from_source_columns(key_columns, nullptr, mow).ok());
        ASSERT_TRUE(retriever.retrieve_historical_row(nullptr, 0, 1).ok());
        ASSERT_EQ(retriever.get_operators().size(), 1);
        EXPECT_EQ(retriever.get_operators()[0], ChangelogOp::UPDATE);

        Block after_block = schema->create_storage_block();
        after_block.replace_by_position(0, first.get_by_position(0).column);
        ASSERT_TRUE(retriever.build_after_block(&after_block, 0, 1).ok());
        EXPECT_EQ(read_int(after_block, 1, 0), 11);
        // the same plan still serves the BEFORE image after the AFTER image consumed it
        Block before_block = schema->create_storage_block({1});
        auto prev_tso = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
        ASSERT_TRUE(retriever.build_before_block(&before_block, {1}, 1, *prev_tso).ok());
        ASSERT_EQ(before_block.rows(), 1);
        EXPECT_FALSE(read_is_null(before_block, 0, 0));
        EXPECT_EQ(read_int(before_block, 0, 0), 11);
    }
    // the next block of the same load gets its own retriever
    PrimaryKeyModelRowRetriever next_retriever;
    ASSERT_TRUE(next_retriever.init(rowset_ctx.make_historical_row_retriever_context()).ok());

    // key 99 is in no rowset, so nothing may be planned for it
    Block second = key_block(schema, {99});
    std::vector<const IColumn*> key_columns {second.get_by_position(0).column.get()};
    ASSERT_TRUE(
            next_retriever.prepare_lookup_plan_from_source_columns(key_columns, nullptr, mow).ok());
    ASSERT_TRUE(next_retriever.retrieve_historical_row(nullptr, 0, 1).ok());
    ASSERT_EQ(next_retriever.get_operators().size(), 1);
    EXPECT_EQ(next_retriever.get_operators()[0], ChangelogOp::APPEND);

    Block before_block = schema->create_storage_block({1});
    auto prev_tso = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
    ASSERT_TRUE(next_retriever.build_before_block(&before_block, {1}, 1, *prev_tso).ok());
    ASSERT_EQ(before_block.rows(), 1);
    // key 1's plan entry would land here, since both blocks plan destination position 0
    EXPECT_TRUE(read_is_null(before_block, 0, 0));
    EXPECT_TRUE(prev_tso->is_null_at(0));

    Block after_block = schema->create_storage_block();
    after_block.replace_by_position(0, second.get_by_position(0).column);
    ASSERT_TRUE(next_retriever.build_after_block(&after_block, 0, 1).ok());
    ASSERT_EQ(after_block.rows(), 1);
    EXPECT_EQ(read_int(after_block, 1, 0), 0); // brand-new key -> column default
}

// Insert -> delete -> insert inside one load: the lookup still finds the tombstone row, so the
// operator this retriever first reported as UPDATE has to be corrected to APPEND. Rows the read
// plan never reached keep a zero old delete sign and their operator.
TEST_F(HistoricalRowRetrieverTest, ReviseOperatorWithOldDeleteSign) {
    auto delete_sign_column = ColumnInt8::create();
    delete_sign_column->insert_value(1);
    delete_sign_column->insert_value(0);
    delete_sign_column->insert_value(1);

    Block old_value_block;
    old_value_block.insert(
            {std::move(delete_sign_column), std::make_shared<DataTypeInt8>(), DELETE_SIGN});

    // row 2 of the batch has no old row, so it is absent from the read index
    std::map<uint32_t, uint32_t> read_index {
            {0, 0},
            {1, 1},
            {3, 2},
    };

    // init() is what hands the retriever its fetcher; only the schema is read here
    segment_v2::HistoricalRowRetrieverContext context;
    context.tablet_schema = create_mow_schema(/*has_seq=*/false);
    PrimaryKeyModelRowRetriever retriever;
    ASSERT_TRUE(retriever.init(context).ok());

    ASSERT_TRUE(retriever._fill_old_delete_signs(old_value_block, read_index, 4).ok());
    ASSERT_EQ((std::vector<signed char> {1, 0, 0, 1}), retriever._old_delete_signs);

    retriever._operators = {ChangelogOp::UPDATE, ChangelogOp::UPDATE, ChangelogOp::UPDATE,
                            ChangelogOp::DELETE};
    // a planned read is what tells revise() that old rows were looked up at all
    RowsetId rowset_id;
    rowset_id.init(1);
    retriever._row_fetcher->plan_fixed_read(RowLocation(rowset_id, 0, 0), 0);
    ASSERT_TRUE(retriever.revise_operators_by_old_delete_sign(4).ok());

    EXPECT_EQ(ChangelogOp::APPEND, retriever._operators[0]);
    EXPECT_EQ(ChangelogOp::UPDATE, retriever._operators[1]);
    EXPECT_EQ(ChangelogOp::UPDATE, retriever._operators[2]);
    EXPECT_EQ(ChangelogOp::DELETE, retriever._operators[3]);
}

} // namespace doris
