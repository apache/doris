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
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/consts.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "core/field.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/compaction/cumulative_compaction.h"
#include "storage/delete/delete_handler.h"
#include "storage/iterator/block_reader.h"
#include "storage/iterators.h"
#include "storage/key/row_key_encoder.h"
#include "storage/olap_common.h"
#include "storage/options.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/schema_change/schema_change.h"
#include "storage/segment/column_iterator_options.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/segment.h"
#include "storage/storage_engine.h"
#include "storage/tablet/tablet.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_reader.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"

namespace doris {

class LinkedSchemaChangeKeyBoundsTest : public testing::Test {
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
        pb.set_num_short_key_columns(3);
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

    TabletSchemaSPtr varchar_unique_schema(bool add_key) {
        TabletSchemaPB pb;
        schema(add_key ? std::vector<int> {1, 2, 3, 4, 5} : std::vector<int> {1, 2, 3, 4}, true)
                ->to_schema_pb(&pb);
        pb.set_keys_type(UNIQUE_KEYS);
        pb.mutable_column(3)->set_type("VARCHAR");
        pb.mutable_column(3)->set_length(32);
        pb.mutable_column(pb.column_size() - 1)->set_aggregation("REPLACE");
        return from_pb(pb);
    }

    Block varchar_block(const TabletSchemaSPtr& tablet_schema, const std::string& key, int value) {
        auto block = tablet_schema->create_storage_block();
        {
            auto guard = block.mutate_columns_scoped();
            auto& columns = guard.mutable_columns();
            for (size_t cid = 0; cid < tablet_schema->num_columns(); ++cid) {
                if (cid == 3) {
                    columns[cid]->insert_data(key.data(), key.size());
                } else {
                    columns[cid]->insert(Field::create_field<TYPE_INT>(
                            cid < 3 ? 1 : (cid == tablet_schema->num_columns() - 1 ? value : 0)));
                }
            }
        }
        return block;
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

    void write_blocks(const TabletSchemaSPtr& tablet_schema, std::vector<Block> blocks,
                      RowsetSharedPtr* rowset) {
        auto writer = RowsetFactory::create_rowset_writer(_engine, context(tablet_schema), false);
        ASSERT_TRUE(writer.has_value()) << writer.error();
        for (auto& block : blocks) {
            ASSERT_TRUE(writer.value()->add_block(&block).ok());
            ASSERT_TRUE(writer.value()->flush().ok());
        }
        ASSERT_TRUE(writer.value()->build(*rowset).ok());
        ASSERT_EQ((*rowset)->num_segments(), blocks.size());
    }

    void write_rows(const TabletSchemaSPtr& tablet_schema, const std::vector<Rows>& segments,
                    RowsetSharedPtr* rowset) {
        std::vector<Block> blocks;
        for (const auto& rows : segments) {
            blocks.push_back(int_block(tablet_schema, rows));
        }
        ASSERT_NO_FATAL_FAILURE(write_blocks(tablet_schema, std::move(blocks), rowset));
    }

    void link(const RowsetSharedPtr& source, const TabletSchemaSPtr& base,
              const TabletSchemaSPtr& target, RowsetSharedPtr* output) {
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

    void compare_bounds(const RowsetMeta& expected, const RowsetMeta& actual) {
        const auto& lhs = expected.get_segments_key_bounds();
        const auto& rhs = actual.get_segments_key_bounds();
        ASSERT_EQ(lhs.size(), rhs.size());
        for (int i = 0; i < lhs.size(); ++i) {
            EXPECT_EQ(lhs[i].min_key(), rhs[i].min_key()) << "segment " << i;
            EXPECT_EQ(lhs[i].max_key(), rhs[i].max_key()) << "segment " << i;
        }
        RowsetMetaPB lhs_pb;
        RowsetMetaPB rhs_pb;
        expected.to_rowset_pb(&lhs_pb);
        actual.to_rowset_pb(&rhs_pb);
        EXPECT_EQ(lhs_pb.has_segments_key_bounds_aggregated(),
                  rhs_pb.has_segments_key_bounds_aggregated());
        EXPECT_EQ(lhs_pb.has_segments_key_bounds_truncated(),
                  rhs_pb.has_segments_key_bounds_truncated());
        EXPECT_EQ(expected.is_segments_key_bounds_aggregated(),
                  actual.is_segments_key_bounds_aggregated());
        EXPECT_EQ(expected.is_segments_key_bounds_truncated(),
                  actual.is_segments_key_bounds_truncated());
    }

    void check_reload(const RowsetSharedPtr& output) {
        std::string serialized;
        ASSERT_TRUE(output->rowset_meta()->serialize(&serialized));
        RowsetMeta reloaded;
        ASSERT_TRUE(reloaded.init(serialized));
        ASSERT_NO_FATAL_FAILURE(compare_bounds(*output->rowset_meta(), reloaded));
        EXPECT_EQ(output->num_rows(), reloaded.num_rows());
        EXPECT_EQ(output->num_segments(), reloaded.num_segments());
    }

    // Independent oracle: read every physical output row under the explicit target schema.
    // Do not use the production endpoint proof or its recompute helper.
    void check_oracle(const RowsetSharedPtr& output, const TabletSchemaSPtr& target,
                      std::vector<std::vector<std::string>>* all_keys = nullptr) {
        std::vector<KeyBoundsPB> full_bounds;
        const RowKeyEncoder encoder(*target, false);
        auto beta = std::static_pointer_cast<BetaRowset>(output);
        for (auto seg : output->rowset_meta()->segments()) {
            OlapReaderStatistics stats;
            StorageReadOptions opts(stats);
            opts.version = output->version();
            opts.commit_tso = output->commit_tso();
            opts.io_ctx.file_cache_stats = &stats.file_cache_stats;
            segment_v2::SegmentSharedPtr segment;
            ASSERT_TRUE(beta->load_segment(seg.ref(), &stats, &segment, &opts.io_ctx).ok());
            segment_v2::ColumnIteratorOptions col_opts {.file_reader = segment->file_reader().get(),
                                                        .stats = &stats,
                                                        .io_ctx = opts.io_ctx};
            MutableColumns columns;
            std::vector<const IColumn*> pointers;
            for (size_t cid = 0; cid < target->num_key_columns(); ++cid) {
                std::unique_ptr<segment_v2::ColumnIterator> iterator;
                auto status = segment->new_column_iterator(target->column(cid), &iterator, &opts);
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_TRUE(iterator->init(col_opts).ok());
                ASSERT_TRUE(iterator->seek_to_ordinal(0).ok());
                auto column = target->column(cid).get_vec_type()->create_column();
                size_t count = segment->num_rows();
                ASSERT_TRUE(iterator->next_batch(&count, column).ok());
                ASSERT_EQ(count, segment->num_rows());
                ASSERT_EQ(column->size(), count);
                pointers.push_back(column.get());
                columns.push_back(std::move(column));
            }
            std::vector<std::string> keys;
            for (size_t row = 0; row < segment->num_rows(); ++row) {
                keys.push_back(encoder.full_encode(pointers, row));
            }
            ASSERT_FALSE(keys.empty());
            KeyBoundsPB bound;
            bound.set_min_key(*std::min_element(keys.begin(), keys.end()));
            bound.set_max_key(*std::max_element(keys.begin(), keys.end()));
            full_bounds.push_back(std::move(bound));
            if (all_keys != nullptr) {
                all_keys->push_back(std::move(keys));
            }
        }
        RowsetMeta expected;
        expected.set_segments_key_bounds(full_bounds, config::enable_aggregate_non_mow_key_bounds);
        ASSERT_NO_FATAL_FAILURE(compare_bounds(expected, *output->rowset_meta()));
        ASSERT_NO_FATAL_FAILURE(check_reload(output));
    }

    void check_linked(const TabletSchemaSPtr& target, const std::vector<Rows>& expected_rows) {
        auto base = schema({1, 2, 3, 4});
        RowsetSharedPtr source;
        ASSERT_NO_FATAL_FAILURE(write_rows(
                base, {{{1, 2, 3, 100}, {1, 2, 3, 200}}, {{2, 2, 3, 300}, {2, 2, 3, 400}}},
                &source));
        RowsetSharedPtr output;
        ASSERT_NO_FATAL_FAILURE(link(source, base, target, &output));
        RowsetSharedPtr reference;
        ASSERT_NO_FATAL_FAILURE(write_rows(target, expected_rows, &reference));
        ASSERT_NO_FATAL_FAILURE(compare_bounds(*reference->rowset_meta(), *output->rowset_meta()));
        ASSERT_NO_FATAL_FAILURE(check_oracle(output, target));
    }

    test::ScopedTempDirectory _directory {"linked_schema_change_key_bounds"};
    StorageEngine _engine {EngineOptions {}};
};

DORIS_TEST_SUITE_CONFIG(LinkedSchemaChangeKeyBoundsTest) {
    config::enable_aggregate_non_mow_key_bounds = false;
    config::segments_key_bounds_truncation_threshold = -1;
    config::random_segments_key_bounds_truncation = false;
    config::check_segment_when_build_rowset_meta = true;
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, AddDefaultKeyBeforeTrailingKey) {
    ASSERT_NO_FATAL_FAILURE(check_linked(
            schema({1, 2, 3, 5, 4}),
            {{{1, 2, 3, 0, 100}, {1, 2, 3, 0, 200}}, {{2, 2, 3, 0, 300}, {2, 2, 3, 0, 400}}}));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, DropTrailingDuplicateKey) {
    ASSERT_NO_FATAL_FAILURE(
            check_linked(schema({1, 2, 3}), {{{1, 2, 3}, {1, 2, 3}}, {{2, 2, 3}, {2, 2, 3}}}));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, ReplaceTrailingKeyWithDefault) {
    ASSERT_NO_FATAL_FAILURE(check_linked(
            schema({1, 2, 3, 6}), {{{1, 2, 3, 9}, {1, 2, 3, 9}}, {{2, 2, 3, 9}, {2, 2, 3, 9}}}));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, DroppedKeyMakesSegmentsOverlap) {
    auto base = schema({1, 2, 3, 4});
    auto target = schema({1, 2, 3});
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 2, 3, 100}}, {{1, 2, 3, 200}}}, &source));
    ASSERT_EQ(source->rowset_meta()->segments_overlap(), NONOVERLAPPING);
    RowsetSharedPtr output;
    ASSERT_NO_FATAL_FAILURE(link(source, base, target, &output));
    EXPECT_EQ(output->rowset_meta()->segments_overlap(), OVERLAPPING);
    ASSERT_NO_FATAL_FAILURE(check_oracle(output, target));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, NullableDefaultAndSingleRow) {
    auto base = schema({1, 2, 3, 4});
    TabletSchemaPB pb;
    schema({1, 2, 3, 4, 5})->to_schema_pb(&pb);
    pb.mutable_column(4)->set_is_nullable(true);
    pb.mutable_column(4)->clear_default_value();
    auto target = from_pb(pb);
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{-3, 2, 3, -100}}}, &source));
    RowsetSharedPtr output;
    ASSERT_NO_FATAL_FAILURE(link(source, base, target, &output));
    std::vector<std::vector<std::string>> keys;
    ASSERT_NO_FATAL_FAILURE(check_oracle(output, target, &keys));
    ASSERT_EQ(keys.size(), 1);
    ASSERT_EQ(keys[0].size(), 1);
    EXPECT_EQ(keys[0][0].size(), 21);
    EXPECT_EQ(keys[0][0].back(), KeyConsts::KEY_NULL_FIRST_MARKER);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, NullableOldKeyAndNonzeroDefault) {
    TabletSchemaPB pb;
    schema({1, 2, 3, 4})->to_schema_pb(&pb);
    pb.mutable_column(0)->set_is_nullable(true);
    auto base = from_pb(pb);
    auto block = base->create_storage_block();
    {
        auto guard = block.mutate_columns_scoped();
        auto& columns = guard.mutable_columns();
        columns[0]->insert_default();
        columns[0]->insert(Field::create_field<TYPE_INT>(-1));
        for (int cid = 1; cid < 4; ++cid) {
            columns[cid]->insert(Field::create_field<TYPE_INT>(cid));
            columns[cid]->insert(Field::create_field<TYPE_INT>(cid));
        }
    }
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_blocks(base, {block}, &source));
    TabletSchemaPB target_pb;
    schema({1, 2, 3, 6, 4})->to_schema_pb(&target_pb);
    target_pb.mutable_column(0)->set_is_nullable(true);
    auto target = from_pb(target_pb);
    RowsetSharedPtr output;
    ASSERT_NO_FATAL_FAILURE(link(source, base, target, &output));
    std::vector<std::vector<std::string>> keys;
    ASSERT_NO_FATAL_FAILURE(check_oracle(output, target, &keys));
    ASSERT_EQ(keys.size(), 1);
    ASSERT_EQ(keys[0].size(), 2);
    EXPECT_EQ(keys[0][0].front(), KeyConsts::KEY_NULL_FIRST_MARKER);
    EXPECT_LT(keys[0][0], keys[0][1]);
    EXPECT_EQ(keys[0][0].size(), 21);
    EXPECT_EQ(keys[0][1].size(), 25);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, ScanVariableLengthKeysForExtremaAcrossBatches) {
    TabletSchemaPB pb;
    schema({1, 2, 3, 4})->to_schema_pb(&pb);
    pb.mutable_column(3)->set_type("VARCHAR");
    pb.mutable_column(3)->set_length(32);
    auto base = from_pb(pb);
    auto* added = pb.add_column();
    added->set_unique_id(5);
    added->set_name("k5");
    added->set_type("INT");
    added->set_is_key(true);
    added->set_is_nullable(false);
    added->set_length(4);
    added->set_index_length(4);
    added->set_default_value("0");
    auto target = from_pb(pb);
    auto block = base->create_storage_block();
    {
        auto guard = block.mutate_columns_scoped();
        auto& columns = guard.mutable_columns();
        // Legitimately sorted VARCHAR values. The new full encoded minimum is an interior row.
        for (int row = 0; row < 4100; ++row) {
            for (int cid = 0; cid < 3; ++cid) {
                columns[cid]->insert(Field::create_field<TYPE_INT>(1));
            }
            std::string value = row <= 4064 ? "a" : (row == 4065 ? std::string("a\x01z", 3) : "b");
            columns[3]->insert_data(value.data(), value.size());
        }
    }
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_blocks(base, {block}, &source));
    RowsetSharedPtr output;
    ASSERT_NO_FATAL_FAILURE(link(source, base, target, &output));
    std::vector<std::vector<std::string>> keys;
    ASSERT_NO_FATAL_FAILURE(check_oracle(output, target, &keys));
    ASSERT_EQ(keys.size(), 1);
    ASSERT_EQ(keys[0].size(), 4100);
    EXPECT_LT(keys[0][4065], keys[0][0]);
    EXPECT_EQ(output->rowset_meta()->get_segments_key_bounds()[0].min_key(), keys[0][4065]);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, FullKeyOrderProof) {
    EXPECT_TRUE(RowKeyEncoder::full_key_is_order_preserving(*schema({1, 2, 3, 4, 5})));
    EXPECT_TRUE(RowKeyEncoder::full_key_is_order_preserving(*varchar_unique_schema(false)));
    EXPECT_FALSE(RowKeyEncoder::full_key_is_order_preserving(*varchar_unique_schema(true)));
    TabletSchemaPB pb;
    varchar_unique_schema(true)->to_schema_pb(&pb);
    pb.mutable_column(3)->set_type("STRING");
    EXPECT_FALSE(RowKeyEncoder::full_key_is_order_preserving(*from_pb(pb)));
    schema({1, 2, 3})->to_schema_pb(&pb);
    pb.add_cluster_key_uids(2);
    EXPECT_FALSE(RowKeyEncoder::full_key_is_order_preserving(*from_pb(pb)));
    pb.clear_cluster_key_uids();
    pb.set_sort_type(SortType::ZORDER);
    EXPECT_FALSE(RowKeyEncoder::full_key_is_order_preserving(*from_pb(pb)));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, NormalWriterAccumulatesExtremaAcrossAppends) {
    auto target = varchar_unique_schema(true);
    auto writer = RowsetFactory::create_rowset_writer(_engine, context(target), false);
    ASSERT_TRUE(writer.has_value()) << writer.error();
    for (const auto& key : {std::string("a"), std::string("a\x01z", 3), std::string("b")}) {
        auto block = varchar_block(target, key, 1);
        ASSERT_TRUE(writer.value()->add_block(&block).ok());
    }
    ASSERT_TRUE(writer.value()->flush().ok());
    RowsetSharedPtr output;
    ASSERT_TRUE(writer.value()->build(output).ok());
    ASSERT_EQ(output->num_segments(), 1);
    std::vector<std::vector<std::string>> keys;
    ASSERT_NO_FATAL_FAILURE(check_oracle(output, target, &keys));
    ASSERT_EQ(keys.size(), 1);
    ASSERT_EQ(keys[0].size(), 3);
    EXPECT_LT(keys[0][1], keys[0][0]);
    EXPECT_EQ(output->rowset_meta()->get_segments_key_bounds()[0].min_key(), keys[0][1]);
    EXPECT_EQ(output->rowset_meta()->get_segments_key_bounds()[0].max_key(), keys[0][2]);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, NonOrderPreservingBoundsRequireMerge) {
    test::set_config(config::enable_ordered_data_compaction, true);
    test::set_config(config::ordered_data_compaction_min_segment_size, 0);
    auto base = varchar_unique_schema(false);
    auto target = varchar_unique_schema(true);
    RowsetSharedPtr source_a;
    RowsetSharedPtr source_b;
    ASSERT_NO_FATAL_FAILURE(
            write_blocks(base, {varchar_block(base, std::string("a\x01z", 3), 1)}, &source_a));
    ASSERT_NO_FATAL_FAILURE(write_blocks(base, {varchar_block(base, "a", 2)}, &source_b));
    source_a->rowset_meta()->set_version({2, 3});
    source_b->rowset_meta()->set_version({4, 5});
    RowsetSharedPtr linked_a;
    RowsetSharedPtr linked_b;
    ASSERT_NO_FATAL_FAILURE(link(source_a, base, target, &linked_a));
    ASSERT_NO_FATAL_FAILURE(link(source_b, base, target, &linked_b));
    ASSERT_NO_FATAL_FAILURE(check_oracle(linked_a, target));
    ASSERT_NO_FATAL_FAILURE(check_oracle(linked_b, target));
    const auto& a = linked_a->rowset_meta()->get_segments_key_bounds()[0];
    const auto& b = linked_b->rowset_meta()->get_segments_key_bounds()[0];
    // These bytes appear ordered/disjoint, but the logical VARCHAR keys are reversed.
    ASSERT_LT(a.max_key(), b.min_key());
    TabletReader::ReaderParams params;
    params.tablet_schema = target;
    for (auto rowset : {linked_a, linked_b}) {
        RowsetReaderSharedPtr reader;
        ASSERT_TRUE(rowset->create_reader(&reader).ok());
        RowSetSplits split;
        split.rs_reader = std::move(reader);
        params.rs_splits.push_back(std::move(split));
    }
    BlockReader reader;
    EXPECT_TRUE(reader._rowsets_not_mono_asc_disjoint(params));

    TabletMetaPB tablet_pb;
    tablet_pb.set_tablet_id(823457);
    target->to_schema_pb(tablet_pb.mutable_schema());
    auto tablet_meta = std::make_shared<TabletMeta>();
    tablet_meta->init_from_pb(tablet_pb);
    auto tablet = std::make_shared<Tablet>(_engine, tablet_meta, nullptr);
    tablet->_tablet_path = _directory.path().string();
    CumulativeCompaction compaction(_engine, tablet);
    compaction._input_rowsets = {linked_a, linked_b};
    EXPECT_FALSE(compaction.handle_ordered_data_compaction());
    EXPECT_EQ(compaction._output_rowset, nullptr);
    EXPECT_EQ(compaction._input_rowsets.size(), 2);

    // A historical physical schema must not override the actual target/read layout.
    params.rs_splits.clear();
    for (auto rowset : {source_a, source_b}) {
        RowsetReaderSharedPtr rs_reader;
        ASSERT_TRUE(rowset->create_reader(&rs_reader).ok());
        RowSetSplits split;
        split.rs_reader = std::move(rs_reader);
        params.rs_splits.push_back(std::move(split));
    }
    EXPECT_TRUE(reader._rowsets_not_mono_asc_disjoint(params));
    // Conversely an order-preserving read schema does not make unsafe stored bounds usable.
    params.tablet_schema = base;
    params.rs_splits.front().rs_reader = nullptr;
    ASSERT_TRUE(linked_a->create_reader(&params.rs_splits.front().rs_reader).ok());
    EXPECT_TRUE(reader._rowsets_not_mono_asc_disjoint(params));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, ValueOnlyChangePreservesAggregatedTruncatedBounds) {
    test::set_config(config::enable_aggregate_non_mow_key_bounds, true);
    test::set_config(config::segments_key_bounds_truncation_threshold, 18);
    auto base = schema({1, 2, 3, 4});
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 2, 3, 100}}, {{2, 2, 3, 200}}}, &source));
    ASSERT_TRUE(source->rowset_meta()->is_segments_key_bounds_aggregated());
    ASSERT_TRUE(source->rowset_meta()->is_segments_key_bounds_truncated());
    test::set_config(config::enable_aggregate_non_mow_key_bounds, false);
    test::set_config(config::segments_key_bounds_truncation_threshold, 8);
    RowsetSharedPtr output;
    ASSERT_NO_FATAL_FAILURE(link(source, base, schema({1, 2, 3, 4}, true), &output));
    ASSERT_NO_FATAL_FAILURE(compare_bounds(*source->rowset_meta(), *output->rowset_meta()));
    EXPECT_EQ(output->rowset_meta()->segments_overlap(), source->rowset_meta()->segments_overlap());
    ASSERT_NO_FATAL_FAILURE(check_reload(output));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, UnchangedKeysPreserveAbsentFlags) {
    auto base = schema({1, 2, 3, 4});
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 2, 3, 100}}}, &source));
    source->rowset_meta()->_rowset_meta_pb.clear_segments_key_bounds_aggregated();
    source->rowset_meta()->_rowset_meta_pb.clear_segments_key_bounds_truncated();
    test::set_config(config::segments_key_bounds_truncation_threshold, 8);
    RowsetSharedPtr output;
    ASSERT_NO_FATAL_FAILURE(link(source, base, schema({1, 2, 3, 4}, true), &output));
    ASSERT_NO_FATAL_FAILURE(compare_bounds(*source->rowset_meta(), *output->rowset_meta()));
    ASSERT_NO_FATAL_FAILURE(check_reload(output));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, RebuildFromAggregatedTruncatedSource) {
    test::set_config(config::enable_aggregate_non_mow_key_bounds, true);
    test::set_config(config::segments_key_bounds_truncation_threshold, 18);
    auto base = schema({1, 2, 3, 4});
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 2, 3, 100}}, {{2, 2, 3, 200}}}, &source));
    ASSERT_EQ(source->rowset_meta()->get_segments_key_bounds().size(), 1);
    ASSERT_TRUE(source->rowset_meta()->is_segments_key_bounds_truncated());
    test::set_config(config::enable_aggregate_non_mow_key_bounds, false);
    test::set_config(config::segments_key_bounds_truncation_threshold, -1);
    for (auto target : {schema({1, 2, 3, 5, 4}), schema({1, 2, 3})}) {
        RowsetSharedPtr output;
        ASSERT_NO_FATAL_FAILURE(link(source, base, target, &output));
        ASSERT_NO_FATAL_FAILURE(check_oracle(output, target));
        EXPECT_EQ(output->rowset_meta()->get_segments_key_bounds().size(), 2);
        EXPECT_FALSE(output->rowset_meta()->is_segments_key_bounds_aggregated());
        EXPECT_FALSE(output->rowset_meta()->is_segments_key_bounds_truncated());
    }
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, RecomputedAggregationAndTruncation) {
    auto base = schema({1, 2, 3, 4});
    auto target = schema({1, 2, 3, 5, 4});
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 2, 3, 100}}, {{2, 2, 3, 200}}}, &source));
    test::set_config(config::enable_aggregate_non_mow_key_bounds, true);
    for (int threshold : {-1, 22}) {
        test::set_config(config::segments_key_bounds_truncation_threshold, threshold);
        RowsetSharedPtr output;
        ASSERT_NO_FATAL_FAILURE(link(source, base, target, &output));
        ASSERT_NO_FATAL_FAILURE(check_oracle(output, target));
        EXPECT_EQ(output->rowset_meta()->get_segments_key_bounds().size(), 1);
        EXPECT_TRUE(output->rowset_meta()->is_segments_key_bounds_aggregated());
        EXPECT_EQ(output->rowset_meta()->is_segments_key_bounds_truncated(), threshold > 0);
    }
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, MissingOldBoundsAndEmptyRowset) {
    auto base = schema({1, 2, 3, 4});
    auto target = schema({1, 2, 3, 5, 4});
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{1, 2, 3, 100}}}, &source));
    source->rowset_meta()->_rowset_meta_pb.clear_segments_key_bounds();
    RowsetSharedPtr output;
    ASSERT_NO_FATAL_FAILURE(link(source, base, target, &output));
    ASSERT_NO_FATAL_FAILURE(check_oracle(output, target));
    RowsetSharedPtr empty;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {}, &empty));
    ASSERT_NO_FATAL_FAILURE(link(empty, base, target, &output));
    EXPECT_EQ(output->num_rows(), 0);
    EXPECT_EQ(output->num_segments(), 0);
    EXPECT_TRUE(output->rowset_meta()->get_segments_key_bounds().empty());
    ASSERT_NO_FATAL_FAILURE(check_oracle(output, target));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, RepeatedLinkedChanges) {
    auto base = schema({1, 2, 3, 4});
    auto first = schema({1, 2, 3, 5, 4});
    auto second = schema({1, 2, 3, 5, 6, 4});
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{-1, 2, 3, 100}}, {{2, 2, 3, 200}}}, &source));
    RowsetSharedPtr output;
    ASSERT_NO_FATAL_FAILURE(link(source, base, first, &output));
    RowsetSharedPtr next;
    ASSERT_NO_FATAL_FAILURE(link(output, first, second, &next));
    ASSERT_NO_FATAL_FAILURE(check_oracle(next, second));
    RowsetSharedPtr reference;
    ASSERT_NO_FATAL_FAILURE(
            write_rows(second, {{{-1, 2, 3, 0, 9, 100}}, {{2, 2, 3, 0, 9, 200}}}, &reference));
    ASSERT_NO_FATAL_FAILURE(compare_bounds(*reference->rowset_meta(), *next->rowset_meta()));
}

} // namespace doris
