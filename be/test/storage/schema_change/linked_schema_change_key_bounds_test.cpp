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

#include <cstdint>
#include <filesystem>
#include <initializer_list>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "cloud/pb_convert.h"
#include "common/cast_set.h"
#include "common/config.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/field.h"
#include "cpp/sync_point.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/delete/delete_handler.h"
#include "storage/iterator/block_reader.h"
#include "storage/row_cursor.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/beta_rowset_reader.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/schema_change/schema_change.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris {

class TrustedSegmentKeyBoundsTest : public testing::Test {
protected:
    using Rows = std::vector<std::vector<int32_t>>;

    TabletSchemaSPtr from_pb(const TabletSchemaPB& pb) {
        auto result = std::make_shared<TabletSchema>();
        result->init_from_pb(pb);
        return result;
    }

    TabletSchemaSPtr schema(const std::vector<int>& ids, bool add_value = false) {
        TabletSchemaPB pb;
        pb.set_keys_type(DUP_KEYS);
        pb.set_num_short_key_columns(1);
        pb.set_num_rows_per_row_block(1024);
        pb.set_compress_kind(COMPRESS_NONE);
        pb.set_next_column_unique_id(101);
        for (int id : ids) {
            auto* column = pb.add_column();
            column->set_unique_id(id);
            column->set_name("k" + std::to_string(id));
            column->set_type("INT");
            column->set_is_key(true);
            column->set_is_nullable(false);
            column->set_length(4);
            column->set_index_length(4);
            if (id >= 5) {
                column->set_default_value(id == 5 ? "0" : "9");
            }
        }
        if (add_value) {
            auto* column = pb.add_column();
            column->set_unique_id(100);
            column->set_name("v");
            column->set_type("INT");
            column->set_is_key(false);
            column->set_is_nullable(false);
            column->set_length(4);
            column->set_default_value("7");
        }
        return from_pb(pb);
    }
    RowsetWriterContext context(const TabletSchemaSPtr& tablet_schema) {
        RowsetWriterContext result;
        result.rowset_id = _engine.next_rowset_id();
        result.rowset_type = BETA_ROWSET;
        result.rowset_state = VISIBLE;
        result.tablet_schema = tablet_schema;
        result.tablet_path = _directory.path().string();
        result.version = {2, 2};
        result.segments_overlap = NONOVERLAPPING;
        return result;
    }

    Block int_block(const TabletSchemaSPtr& tablet_schema, const Rows& rows) {
        auto block = tablet_schema->create_storage_block();
        {
            auto guard = block.mutate_columns_scoped();
            auto& columns = guard.mutable_columns();
            for (const auto& row : rows) {
                for (size_t cid = 0; cid < row.size(); ++cid) {
                    columns[cid]->insert(Field::create_field<TYPE_INT>(row[cid]));
                }
            }
        }
        return block;
    }

    TabletSchemaSPtr varchar_schema(const std::vector<int>& ids, int pos) {
        TabletSchemaPB pb;
        schema(ids)->to_schema_pb(&pb);
        pb.mutable_column(pos)->set_type("VARCHAR");
        pb.mutable_column(pos)->set_length(64);
        pb.mutable_column(pos)->set_index_length(20);
        return from_pb(pb);
    }

    Block varchar_block(const TabletSchemaSPtr& schema, int a, const std::string& text) {
        auto block = schema->create_storage_block();
        {
            auto guard = block.mutate_columns_scoped();
            auto& columns = guard.mutable_columns();
            columns[0]->insert(Field::create_field<TYPE_INT>(a));
            columns[1]->insert_data(text.data(), text.size());
            if (schema->num_key_columns() == 3) {
                columns[2]->insert(Field::create_field<TYPE_INT>(0));
            }
        }
        return block;
    }

    void write_blocks(const TabletSchemaSPtr& schema, std::vector<Block> blocks,
                      RowsetSharedPtr* rowset, bool memtable) {
        auto writer = RowsetFactory::create_rowset_writer(_engine, context(schema), false);
        ASSERT_TRUE(writer.has_value()) << writer.error();
        for (size_t pos = 0; pos < blocks.size(); ++pos) {
            if (memtable) {
                ASSERT_TRUE(writer.value()->flush_memtable(&blocks[pos], pos, nullptr).ok());
            } else {
                ASSERT_TRUE(writer.value()->add_block(&blocks[pos]).ok());
                ASSERT_TRUE(writer.value()->flush().ok());
            }
        }
        ASSERT_TRUE(writer.value()->build(*rowset).ok());
        ASSERT_EQ((*rowset)->num_segments(), blocks.size());
    }

    void write_rows(const TabletSchemaSPtr& schema, const std::vector<Rows>& segments,
                    RowsetSharedPtr* rowset, bool memtable = true) {
        std::vector<Block> blocks;
        for (const auto& rows : segments) {
            blocks.push_back(int_block(schema, rows));
        }
        ASSERT_NO_FATAL_FAILURE(write_blocks(schema, std::move(blocks), rowset, memtable));
    }

    void reopen(const RowsetSharedPtr& source, const RowsetMetaPB& pb, RowsetSharedPtr* rowset) {
        auto meta = std::make_shared<RowsetMeta>();
        ASSERT_TRUE(meta->init_from_pb(pb));
        ASSERT_TRUE(RowsetFactory::create_rowset(source->tablet_schema(),
                                                 _directory.path().string(), meta, rowset)
                            .ok());
    }
    void link(const RowsetSharedPtr& source, const TabletSchemaSPtr& base,
              const TabletSchemaSPtr& target, RowsetSharedPtr* output,
              bool expect_corruption = false) {
        std::string before;
        ASSERT_TRUE(source->rowset_meta()->serialize(&before));
        RowsetReaderSharedPtr reader;
        ASSERT_TRUE(source->create_reader(&reader).ok());
        DescriptorTbl descriptors;
        DeleteHandler deletes;
        auto state = std::make_shared<RuntimeState>();
        BlockChanger changer(target, descriptors, state);
        SchemaChangeParams params {};
        params.alter_tablet_type = SCHEMA_CHANGE;
        params.desc_tbl = &descriptors;
        params.delete_handler = &deletes;
        params.ref_rowset_readers = {reader};
        bool sorting = false;
        bool directly = false;
        ASSERT_TRUE(SchemaChangeJob::parse_request(params, base.get(), target.get(), &changer,
                                                   &sorting, &directly)
                            .ok());
        ASSERT_FALSE(sorting);
        ASSERT_FALSE(directly);

        auto ctx = context(target);
        ctx.version = source->version();
        ctx.segments_overlap = source->rowset_meta()->segments_overlap();
        auto writer = RowsetFactory::create_rowset_writer(_engine, ctx, false);
        ASSERT_TRUE(writer.has_value()) << writer.error();
        TabletMetaPB tablet_pb;
        tablet_pb.set_tablet_id(823456);
        target->to_schema_pb(tablet_pb.mutable_schema());
        auto tablet_meta = std::make_shared<TabletMeta>();
        tablet_meta->init_from_pb(tablet_pb);
        auto tablet = std::make_shared<Tablet>(_engine, tablet_meta, nullptr);
        LinkedSchemaChange linked;
        auto status = linked.process(reader, writer.value().get(), tablet, tablet, base, target);
        if (expect_corruption) {
            EXPECT_TRUE(status.is<ErrorCode::CORRUPTION>()) << status;
            return;
        }
        ASSERT_TRUE(status.ok()) << status;
        status = writer.value()->build(*output);
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_EQ((*output)->num_segments(), source->num_segments());
        ASSERT_EQ((*output)->num_rows(), source->num_rows());
        EXPECT_EQ((*output)->version(), source->version());
        std::vector<uint32_t> actual_rows;
        std::vector<uint32_t> expected_rows;
        (*output)->rowset_meta()->get_num_segment_rows(&actual_rows);
        source->rowset_meta()->get_num_segment_rows(&expected_rows);
        EXPECT_EQ(actual_rows, expected_rows);
        for (int segment = 0; segment < source->num_segments(); ++segment) {
            auto old_path = source->segment_path(segment);
            auto new_path = (*output)->segment_path(segment);
            ASSERT_TRUE(old_path.has_value());
            ASSERT_TRUE(new_path.has_value());
            EXPECT_TRUE(std::filesystem::equivalent(*old_path, *new_path));
        }
        std::string after;
        ASSERT_TRUE(source->rowset_meta()->serialize(&after));
        EXPECT_EQ(before, after);
    }

    void expect_block_reader_merge(std::initializer_list<RowsetSharedPtr> rowsets, bool merge) {
        TabletReader::ReaderParams params;
        for (const auto& rowset : rowsets) {
            RowSetSplits split;
            ASSERT_TRUE(rowset->create_reader(&split.rs_reader).ok());
            params.rs_splits.push_back(std::move(split));
        }
        BlockReader reader;
        EXPECT_EQ(merge, reader._rowsets_not_mono_asc_disjoint(params));
    }

    void expect_same_bounds(const RowsetSharedPtr& source, const RowsetSharedPtr& linked) {
        const auto& before = source->rowset_meta()->get_segments_key_bounds();
        const auto& after = linked->rowset_meta()->get_segments_key_bounds();
        ASSERT_EQ(before.size(), after.size());
        for (int i = 0; i < before.size(); ++i) {
            EXPECT_EQ(before.Get(i).min_key(), after.Get(i).min_key());
            EXPECT_EQ(before.Get(i).max_key(), after.Get(i).max_key());
        }
    }

    std::vector<Field> int_fields(std::initializer_list<int32_t> values) {
        std::vector<Field> result;
        for (auto value : values) {
            result.push_back(Field::create_field<TYPE_INT>(value));
        }
        return result;
    }

    void expect_bounds(const RowsetSharedPtr& rowset, size_t pos, const std::vector<Field>& min,
                       const std::vector<Field>& max) {
        // Encode the expected logical endpoints with RowCursor, independently of the writer.
        const auto& bounds = rowset->rowset_meta()->segment(pos).key_bounds();
        RowCursor cursor;
        ASSERT_TRUE(cursor.init_scan_key(rowset->tablet_schema(), min).ok());
        std::string encoded_min;
        cursor.encode_key<true>(&encoded_min, min.size());
        EXPECT_EQ(encoded_min, bounds.min_key());

        RowCursor upper;
        ASSERT_TRUE(upper.init_scan_key(rowset->tablet_schema(), max).ok());
        std::string encoded_max;
        upper.encode_key<true>(&encoded_max, max.size());
        EXPECT_EQ(encoded_max, bounds.max_key());
    }

    test::ScopedTempDirectory _directory {"trusted_segment_key_bounds"};
    StorageEngine _engine {EngineOptions {}};
};

DORIS_TEST_SUITE_CONFIG(TrustedSegmentKeyBoundsTest) {
    config::enable_aggregate_non_mow_key_bounds = false;
    config::enable_trusted_segment_key_bounds = true;
    config::segments_key_bounds_truncation_threshold = -1;
    config::random_segments_key_bounds_truncation = false;
    config::check_segment_when_build_rowset_meta = true;
}

TEST_F(TrustedSegmentKeyBoundsTest, WriterSwitchOnlySignsExistingBounds) {
    auto layout = schema({1, 2});
    const std::vector<Rows> segments {{{1, 100}, {1, 101}}, {{2, 200}}};
    RowsetSharedPtr certified;
    ASSERT_NO_FATAL_FAILURE(write_rows(layout, segments, &certified));
    ASSERT_TRUE(certified->rowset_meta()->segments_key_bounds_trusted());
    ASSERT_NO_FATAL_FAILURE(
            expect_bounds(certified, 0, int_fields({1, 100}), int_fields({1, 101})));
    ASSERT_NO_FATAL_FAILURE(
            expect_bounds(certified, 1, int_fields({2, 200}), int_fields({2, 200})));

    test::set_config(config::enable_trusted_segment_key_bounds, false);
    RowsetSharedPtr legacy;
    ASSERT_NO_FATAL_FAILURE(write_rows(layout, segments, &legacy));
    EXPECT_FALSE(legacy->get_rowset_pb().has_segments_key_bounds_trusted());
    EXPECT_FALSE(legacy->rowset_meta()->segments_key_bounds_trusted());
    ASSERT_NO_FATAL_FAILURE(expect_bounds(legacy, 0, int_fields({1, 100}), int_fields({1, 101})));
    ASSERT_NO_FATAL_FAILURE(expect_bounds(legacy, 1, int_fields({2, 200}), int_fields({2, 200})));
}

TEST_F(TrustedSegmentKeyBoundsTest, CompatibleLinkedAlterKeepsCertifiedOrVerifiedBounds) {
    auto base = schema({1, 2});
    auto target = schema({1, 2}, /*add_value=*/true);
    RowsetSharedPtr certified;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 100}, {1, 101}, {1, 102}}}, &certified));
    ASSERT_TRUE(certified->rowset_meta()->segments_key_bounds_trusted());

    test::set_config(config::enable_trusted_segment_key_bounds, false);
    RowsetSharedPtr legacy;
    ASSERT_NO_FATAL_FAILURE(
            write_rows(base, {{{1, 100}, {1, 101}, {1, 102}}, {{2, 200}, {2, 201}}}, &legacy));
    ASSERT_FALSE(legacy->get_rowset_pb().has_segments_key_bounds_trusted());
    RowsetSharedPtr disabled;
    ASSERT_NO_FATAL_FAILURE(link(certified, base, target, &disabled));
    EXPECT_FALSE(disabled->rowset_meta()->segments_key_bounds_trusted());
    ASSERT_NO_FATAL_FAILURE(expect_same_bounds(certified, disabled));

    test::set_config(config::enable_trusted_segment_key_bounds, true);
    RowsetSharedPtr reused;
    ASSERT_NO_FATAL_FAILURE(link(certified, base, target, &reused));
    EXPECT_TRUE(reused->rowset_meta()->segments_key_bounds_trusted());
    ASSERT_NO_FATAL_FAILURE(expect_same_bounds(certified, reused));
    RowsetSharedPtr verified;
    ASSERT_NO_FATAL_FAILURE(link(legacy, base, target, &verified));
    EXPECT_TRUE(verified->rowset_meta()->segments_key_bounds_trusted());
    ASSERT_NO_FATAL_FAILURE(expect_same_bounds(legacy, verified));

    // Endpoint verification must not replace a stale bound, even on the same layout.
    auto pb = legacy->get_rowset_pb();
    pb.mutable_segments_key_bounds(0)->set_max_key("stale");
    RowsetSharedPtr stale;
    ASSERT_NO_FATAL_FAILURE(reopen(legacy, pb, &stale));
    RowsetSharedPtr rejected;
    ASSERT_NO_FATAL_FAILURE(link(stale, base, target, &rejected));
    EXPECT_FALSE(rejected->rowset_meta()->segments_key_bounds_trusted());
    ASSERT_NO_FATAL_FAILURE(expect_same_bounds(stale, rejected));
}

TEST_F(TrustedSegmentKeyBoundsTest, IntegerKeyRemovalKeepsLegacyBoundsAndOverlap) {
    auto base = schema({1, 2});
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 100}}, {{1, 101}}}, &source));
    auto target = schema({1});
    RowsetSharedPtr linked;
    ASSERT_NO_FATAL_FAILURE(link(source, base, target, &linked));
    EXPECT_FALSE(linked->rowset_meta()->segments_key_bounds_trusted());
    EXPECT_EQ(source->rowset_meta()->segments_overlap(), linked->rowset_meta()->segments_overlap());
    ASSERT_NO_FATAL_FAILURE(expect_same_bounds(source, linked));
}

TEST_F(TrustedSegmentKeyBoundsTest, LinkedLayoutChangeDoesNotMixSingleSegmentBounds) {
    auto base = schema({1, 2});
    auto target = schema({1, 5, 2});
    RowsetSharedPtr a;
    RowsetSharedPtr b;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 100}}}, &a));
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 49}, {1, 50}, {1, 51}}}, &b));
    b->rowset_meta()->set_version({3, 3});
    ASSERT_NO_FATAL_FAILURE(expect_block_reader_merge({a, b}, true));

    RowsetSharedPtr linked_a;
    RowsetSharedPtr linked_b;
    ASSERT_NO_FATAL_FAILURE(link(a, base, target, &linked_a));
    ASSERT_NO_FATAL_FAILURE(link(b, base, target, &linked_b));
    ASSERT_EQ(1, linked_a->num_segments());
    ASSERT_EQ(1, linked_b->num_segments());
    EXPECT_FALSE(linked_a->rowset_meta()->segments_key_bounds_trusted());
    EXPECT_FALSE(linked_b->rowset_meta()->segments_key_bounds_trusted());
    ASSERT_NO_FATAL_FAILURE(expect_same_bounds(a, linked_a));
    ASSERT_NO_FATAL_FAILURE(expect_same_bounds(b, linked_b));
    ASSERT_NO_FATAL_FAILURE(expect_block_reader_merge({linked_a, linked_b}, true));
}

TEST_F(TrustedSegmentKeyBoundsTest, LinkedLayoutChangeDoesNotReuseUnsafeSegmentOrder) {
    auto base = varchar_schema({1, 2, 3}, 1);
    auto target = varchar_schema({1, 2}, 1);
    RowsetSharedPtr source;
    const std::string long_key("a\x01z", 3);
    ASSERT_NO_FATAL_FAILURE(write_blocks(
            base, {varchar_block(base, 1, long_key), varchar_block(base, 1, "a")}, &source, true));
    ASSERT_EQ(NONOVERLAPPING, source->rowset_meta()->segments_overlap());

    test::set_config(config::enable_trusted_segment_key_bounds, false);
    RowsetSharedPtr legacy;
    ASSERT_NO_FATAL_FAILURE(link(source, base, target, &legacy));
    EXPECT_EQ(NONOVERLAPPING, legacy->rowset_meta()->segments_overlap());
    ASSERT_NO_FATAL_FAILURE(expect_block_reader_merge({legacy}, false));
    ASSERT_NO_FATAL_FAILURE(expect_same_bounds(source, legacy));

    test::set_config(config::enable_trusted_segment_key_bounds, true);
    RowsetSharedPtr linked;
    ASSERT_NO_FATAL_FAILURE(link(source, base, target, &linked));
    ASSERT_EQ(2, linked->num_segments());
    EXPECT_FALSE(linked->rowset_meta()->segments_key_bounds_trusted());
    EXPECT_EQ(OVERLAPPING, linked->rowset_meta()->segments_overlap());
    ASSERT_NO_FATAL_FAILURE(expect_same_bounds(source, linked));
    ASSERT_NO_FATAL_FAILURE(expect_block_reader_merge({linked}, true));

    // Even after the writer switch is disabled, the existing segment reader
    // honors the persisted overlap flag and merges instead of concatenating.
    test::set_config(config::enable_trusted_segment_key_bounds, false);
    RowsetReaderSharedPtr reader;
    ASSERT_TRUE(linked->create_reader(&reader).ok());
    RowsetReaderContext context;
    context.need_ordered_result = true;
    ASSERT_TRUE(reader->init(&context, {}).ok());
    EXPECT_TRUE(reader->is_merge_iterator());
}

TEST_F(TrustedSegmentKeyBoundsTest, CompactedRowsetWithUnsafeSegmentOrderCannotBeLinked) {
    auto base = varchar_schema({1, 2, 3}, 1);
    auto target = varchar_schema({1, 2}, 1);
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_blocks(
            base, {varchar_block(base, 1, "a\x01z"), varchar_block(base, 1, "a")}, &source, true));
    source->rowset_meta()->set_version({2, 3});
    RowsetReaderSharedPtr reader;
    ASSERT_TRUE(source->create_reader(&reader).ok());
    DescriptorTbl descriptors;
    DeleteHandler deletes;
    BlockChanger changer(target, descriptors, std::make_shared<RuntimeState>());
    SchemaChangeParams params {};
    params.alter_tablet_type = SCHEMA_CHANGE;
    params.desc_tbl = &descriptors;
    params.delete_handler = &deletes;
    params.ref_rowset_readers = {reader};
    for (bool enabled : {false, true}) {
        test::set_config(config::enable_trusted_segment_key_bounds, enabled);
        bool sorting = false;
        bool directly = false;
        ASSERT_TRUE(SchemaChangeJob::parse_request(params, base.get(), target.get(), &changer,
                                                   &sorting, &directly)
                            .ok());
        EXPECT_EQ(enabled, sorting);
        EXPECT_FALSE(directly);
    }
}

TEST_F(TrustedSegmentKeyBoundsTest, LinkedEndpointReadErrorsAreNotAnUnknownProof) {
    // Use the real local file reader rather than the corruption/remote-cache retry.
    test::set_config(config::enable_file_cache, false);
    auto base = schema({1, 2});
    RowsetSharedPtr source;
    test::set_config(config::enable_trusted_segment_key_bounds, false);
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 100}}}, &source));
    test::set_config(config::enable_trusted_segment_key_bounds, true);
    const auto path = source->segment_path(0);
    ASSERT_TRUE(path.has_value());
    // The hard link itself would still succeed. It is the opted-in footer
    // read that must fail instead of publishing an uncertified linked file.
    std::filesystem::resize_file(*path, 1);
    RowsetSharedPtr linked;
    ASSERT_NO_FATAL_FAILURE(link(source, base, base, &linked, /*expect_corruption=*/true));
}

TEST_F(TrustedSegmentKeyBoundsTest, NonTerminalVarcharSkipsLinkedReads) {
    auto base = varchar_schema({1, 2}, 1);
    auto target = varchar_schema({1, 2, 5}, 1);
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_blocks(base, {varchar_block(base, 1, "key")}, &source, true));
    ASSERT_TRUE(source->rowset_meta()->segments_key_bounds_trusted());

    auto* sync_point = SyncPoint::get_instance();
    const bool was_enabled = sync_point->get_enable();
    Defer restore {[sync_point, was_enabled] {
        if (!was_enabled) {
            sync_point->disable_processing();
        }
    }};
    int loads = 0;
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "LinkedSchemaChange::load_segment_for_key_bounds", [&](auto&&) { ++loads; }, &guard);
    sync_point->enable_processing();
    RowsetSharedPtr linked;
    ASSERT_NO_FATAL_FAILURE(link(source, base, target, &linked));
    EXPECT_EQ(0, loads);
    EXPECT_FALSE(linked->rowset_meta()->segments_key_bounds_trusted());

    // Positive control: a compatible unmarked, one-row segment can verify its bytes.
    auto pb = source->get_rowset_pb();
    pb.clear_segments_key_bounds_trusted();
    RowsetSharedPtr legacy;
    ASSERT_NO_FATAL_FAILURE(reopen(source, pb, &legacy));
    RowsetSharedPtr verified;
    ASSERT_NO_FATAL_FAILURE(link(legacy, base, base, &verified));
    EXPECT_EQ(1, loads);
    EXPECT_TRUE(verified->rowset_meta()->segments_key_bounds_trusted());
    ASSERT_NO_FATAL_FAILURE(expect_same_bounds(source, verified));
}

TEST_F(TrustedSegmentKeyBoundsTest, TerminalVarcharUsesFullBytesUnlessTruncated) {
    auto layout = varchar_schema({1, 2}, 1);
    const std::string text("a\x01z", 3);
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_blocks(layout, {varchar_block(layout, 1, text)}, &source, true));
    ASSERT_TRUE(source->rowset_meta()->segments_key_bounds_trusted());
    auto full_key = int_fields({1});
    full_key.push_back(Field::create_field<TYPE_STRING>(text));
    ASSERT_NO_FATAL_FAILURE(expect_bounds(source, 0, full_key, full_key));

    test::set_config(config::segments_key_bounds_truncation_threshold, 6);
    RowsetSharedPtr truncated;
    ASSERT_NO_FATAL_FAILURE(
            write_blocks(layout, {varchar_block(layout, 1, text)}, &truncated, true));
    ASSERT_TRUE(truncated->rowset_meta()->is_segments_key_bounds_truncated());
    EXPECT_FALSE(truncated->rowset_meta()->segments_key_bounds_trusted());
    EXPECT_LT(truncated->rowset_meta()->segment(0).key_bounds().max_key().size(),
              source->rowset_meta()->segment(0).key_bounds().max_key().size());
}

TEST_F(TrustedSegmentKeyBoundsTest, UnsortedAppendCannotSignItsEndpoints) {
    auto layout = schema({1});
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(layout, {{{1}, {10}, {2}}}, &source, false));
    EXPECT_FALSE(source->rowset_meta()->segments_key_bounds_trusted());
    // Row 10 lies outside the first/last pair; that pair is not a range proof.
    ASSERT_NO_FATAL_FAILURE(expect_bounds(source, 0, int_fields({1}), int_fields({2})));

    // Even a linked order-preserving column mapping cannot prove original row order.
    auto added = schema({1, 5});
    RowsetSharedPtr linked;
    ASSERT_NO_FATAL_FAILURE(link(source, layout, added, &linked));
    EXPECT_FALSE(linked->rowset_meta()->segments_key_bounds_trusted());
}

TEST_F(TrustedSegmentKeyBoundsTest, MetadataMutationClearsTrustAndMalformedShapesAreIgnored) {
    auto layout = schema({1, 2});
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(layout, {{{1, 100}}, {{2, 200}}}, &source));
    auto pb = source->get_rowset_pb();
    ASSERT_TRUE(pb.segments_key_bounds_trusted());
    std::string serialized;
    ASSERT_TRUE(source->rowset_meta()->serialize(&serialized));
    RowsetMeta reloaded;
    ASSERT_TRUE(reloaded.init(serialized));
    EXPECT_TRUE(reloaded.segments_key_bounds_trusted());
    auto cloud_pb = cloud::doris_rowset_meta_to_cloud(pb);
    ASSERT_TRUE(cloud_pb.segments_key_bounds_trusted());
    auto local = cloud::cloud_rowset_meta_to_doris(std::move(cloud_pb));
    ASSERT_TRUE(local.segments_key_bounds_trusted());
    RowsetSharedPtr cloned;
    ASSERT_NO_FATAL_FAILURE(reopen(source, local, &cloned));
    EXPECT_TRUE(cloned->rowset_meta()->segments_key_bounds_trusted());
    ASSERT_NO_FATAL_FAILURE(expect_bounds(cloned, 0, int_fields({1, 100}), int_fields({1, 100})));
    ASSERT_NO_FATAL_FAILURE(expect_bounds(cloned, 1, int_fields({2, 200}), int_fields({2, 200})));

    // Same segment count, but different file IDs. Trust must not follow positions.
    cloned->rowset_meta()->set_segment_ids({4, 9});
    EXPECT_FALSE(cloned->rowset_meta()->segments_key_bounds_trusted());

    ASSERT_NO_FATAL_FAILURE(reopen(source, pb, &cloned));
    auto different_key = schema({1, 5});
    cloned->rowset_meta()->set_tablet_schema(different_key);
    EXPECT_FALSE(cloned->get_rowset_pb().segments_key_bounds_trusted());
    ASSERT_NO_FATAL_FAILURE(reopen(source, pb, &cloned));
    cloned->rowset_meta()->set_segments_key_bounds({});
    EXPECT_FALSE(cloned->get_rowset_pb().segments_key_bounds_trusted());

    // Even a copied true bit cannot authorize aggregated or truncated bounds.
    pb.set_segments_key_bounds_aggregated(true);
    ASSERT_NO_FATAL_FAILURE(reopen(source, pb, &cloned));
    EXPECT_FALSE(cloned->rowset_meta()->segments_key_bounds_trusted());
    pb.set_segments_key_bounds_aggregated(false);
    pb.set_segments_key_bounds_truncated(true);
    ASSERT_NO_FATAL_FAILURE(reopen(source, pb, &cloned));
    EXPECT_FALSE(cloned->rowset_meta()->segments_key_bounds_trusted());
    pb.set_segments_key_bounds_truncated(false);
    pb.mutable_segments_key_bounds()->RemoveLast();
    ASSERT_NO_FATAL_FAILURE(reopen(source, pb, &cloned));
    EXPECT_FALSE(cloned->rowset_meta()->segments_key_bounds_trusted());

    // A conversion into a reused output protobuf must also reset the field.
    auto legacy = source->get_rowset_pb();
    auto reused = cloud::doris_rowset_meta_to_cloud(legacy);
    legacy.clear_tablet_schema();
    ASSERT_NO_FATAL_FAILURE(reopen(source, legacy, &cloned));
    EXPECT_FALSE(legacy.has_tablet_schema());
    EXPECT_FALSE(cloned->get_rowset_pb().segments_key_bounds_trusted());
    cloud::doris_rowset_meta_to_cloud(&reused, std::move(legacy));
    EXPECT_FALSE(reused.segments_key_bounds_trusted());
}

TEST_F(TrustedSegmentKeyBoundsTest, AggregatingAndStreamingCannotSignOutput) {
    auto layout = schema({1});
    RowsetSharedPtr source;
    test::set_config(config::enable_aggregate_non_mow_key_bounds, true);
    ASSERT_NO_FATAL_FAILURE(write_rows(layout, {{{1}}, {{2}}}, &source));
    EXPECT_TRUE(source->rowset_meta()->is_segments_key_bounds_aggregated());
    EXPECT_FALSE(source->rowset_meta()->segments_key_bounds_trusted());

    test::set_config(config::enable_aggregate_non_mow_key_bounds, false);
    RowsetSharedPtr local;
    ASSERT_NO_FATAL_FAILURE(write_rows(layout, {{{1}}}, &local));
    auto ctx = context(layout);
    auto writer = RowsetFactory::create_rowset_writer(_engine, ctx, false);
    ASSERT_TRUE(writer.has_value()) << writer.error();
    ASSERT_TRUE(local->link_files_to(ctx.tablet_path, ctx.rowset_id).ok());
    std::vector<size_t> sizes;
    ASSERT_TRUE(std::static_pointer_cast<BetaRowset>(local)->get_segments_size(&sizes).ok());
    ASSERT_EQ(1, sizes.size());
    SegmentStatistics stat;
    stat.row_num = 1;
    stat.data_size = sizes[0];
    stat.index_size = 0;
    stat.key_bounds = local->rowset_meta()->segment(0).key_bounds();
    stat.ordered_memtable_bounds = true;
    SegmentStatisticsPB on_wire;
    stat.to_pb(&on_wire);
    ASSERT_TRUE(writer.value()->add_segment(0, SegmentStatistics(on_wire)).ok());
    RowsetSharedPtr streamed;
    ASSERT_TRUE(writer.value()->build(streamed).ok());
    EXPECT_FALSE(streamed->rowset_meta()->segments_key_bounds_trusted());
}

} // namespace doris
