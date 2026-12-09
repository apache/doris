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
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/dynamic_message.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "cloud/pb_convert.h"
#include "common/config.h"
#include "common/consts.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "core/field.h"
#include "cpp/sync_point.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/compaction/cumulative_compaction.h"
#include "storage/data_dir.h"
#include "storage/delete/delete_handler.h"
#include "storage/iterator/block_reader.h"
#include "storage/iterators.h"
#include "storage/key/row_key_encoder.h"
#include "storage/mow/key_probe.h"
#include "storage/olap_common.h"
#include "storage/options.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/beta_rowset_reader.h"
#include "storage/rowset/beta_rowset_writer.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/rowset/rowset_reader_context.h"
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
#include "util/defer_op.h"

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

    struct QueryBoundsRange {
        std::vector<Field> lower;
        std::vector<Field> upper;
    };

    std::vector<Field> int_fields(std::initializer_list<int32_t> values) {
        std::vector<Field> result;
        for (auto value : values) {
            result.push_back(Field::create_field<TYPE_INT>(value));
        }
        return result;
    }

    bool rowsets_need_merge(BlockReader& reader, const TabletReader::ReaderParams& params) {
        auto result = reader._rowsets_not_mono_asc_disjoint(params);
        EXPECT_TRUE(result.has_value()) << result.error();
        return result.value_or(true);
    }

    TabletSharedPtr tablet_for(const TabletSchemaSPtr& target, bool mow = false) {
        TabletMetaPB pb;
        pb.set_tablet_id(823460);
        pb.set_enable_unique_key_merge_on_write(mow);
        target->to_schema_pb(pb.mutable_schema());
        auto meta = std::make_shared<TabletMeta>();
        meta->init_from_pb(pb);
        auto tablet = std::make_shared<Tablet>(_engine, meta, nullptr);
        tablet->_tablet_path = _directory.path().string();
        return tablet;
    }

    TabletSchemaSPtr one_short_key(const TabletSchemaSPtr& source) {
        TabletSchemaPB pb;
        source->to_schema_pb(&pb);
        pb.set_num_short_key_columns(1);
        return from_pb(pb);
    }

    void scan_bounds(const RowsetSharedPtr& rowset, const TabletSchemaSPtr& target,
                     const std::vector<QueryBoundsRange>& ranges, size_t iterator_count,
                     int64_t filtered_count, Rows* rows = nullptr,
                     std::pair<int64_t, int64_t> offsets = {0, 0}, bool mow = false) {
        std::vector<std::optional<RowCursor>> lower;
        std::vector<std::optional<RowCursor>> upper;
        std::vector<bool> included(ranges.size(), true);
        for (const auto& range : ranges) {
            lower.emplace_back();
            upper.emplace_back();
            if (!range.lower.empty()) {
                lower.back().emplace();
                ASSERT_TRUE(lower.back()->init_scan_key(target, range.lower).ok());
            }
            if (!range.upper.empty()) {
                upper.back().emplace();
                ASSERT_TRUE(upper.back()->init_scan_key(target, range.upper).ok());
            }
        }
        RowsetReaderContext ctx;
        ctx.reader_type = ReaderType::READER_QUERY;
        ctx.version = rowset->version();
        ctx.key_bounds_schema = target.get();
        ctx.read_schema = std::make_shared<ReadSchema>(target->columns());
        ASSERT_TRUE(ctx.read_schema->init_from_tablet_schema(*target, false).ok());
        ctx.enable_unique_key_merge_on_write = mow;
        ctx.lower_bound_keys = &lower;
        ctx.upper_bound_keys = &upper;
        ctx.is_lower_keys_included = &included;
        ctx.is_upper_keys_included = &included;
        OlapReaderStatistics stats;
        ctx.stats = &stats;
        RowSetSplits split;
        split.segment_offsets = offsets;
        BetaRowsetReader reader(std::static_pointer_cast<BetaRowset>(rowset));
        ASSERT_TRUE(reader.init(&ctx, split).ok());
        std::vector<RowwiseIteratorUPtr> iters;
        ASSERT_TRUE(reader.get_segment_iterators(&ctx, &iters, false).ok());
        // These counts are checked BEFORE lazy iterators load segments/zone maps.
        // A fallback that scans everything cannot satisfy this assertion.
        ASSERT_EQ(iterator_count, iters.size());
        ASSERT_EQ(filtered_count, stats.filtered_segment_number);
        ASSERT_EQ(filtered_count, stats.total_segment_number);
        if (rows == nullptr) {
            return;
        }
        for (auto& iter : iters) {
            auto block = ctx.read_schema->create_read_block();
            while (true) {
                block.clear_column_data();
                const auto status = iter->next_batch(&block);
                ASSERT_TRUE(status.ok() || status.is<ErrorCode::END_OF_FILE>()) << status;
                for (size_t rid = 0; rid < block.rows(); ++rid) {
                    std::vector<int32_t> row;
                    for (size_t cid = 0; cid < target->num_columns(); ++cid) {
                        row.push_back(
                                cast_set<int32_t>(block.get_by_position(cid).column->get_int(rid)));
                    }
                    rows->push_back(std::move(row));
                }
                if (status.is<ErrorCode::END_OF_FILE>()) {
                    break;
                }
            }
        }
    }

    template <typename ConsumeRow>
    void read_ordered(const RowsetSharedPtr& rowset, const TabletSchemaSPtr& target,
                      ConsumeRow consume_row) {
        RowsetReaderContext ctx;
        ctx.reader_type = ReaderType::READER_QUERY;
        ctx.version = rowset->version();
        ctx.key_bounds_schema = target.get();
        ctx.is_unique = target->keys_type() == UNIQUE_KEYS;
        ctx.read_schema = std::make_shared<ReadSchema>(target->columns());
        ASSERT_TRUE(ctx.read_schema->init_from_tablet_schema(*target, false).ok());
        BetaRowsetReader reader(std::static_pointer_cast<BetaRowset>(rowset));
        ASSERT_TRUE(reader.init(&ctx, RowSetSplits {}).ok());
        EXPECT_TRUE(reader.is_merge_iterator());
        auto block = ctx.read_schema->create_read_block();
        while (true) {
            block.clear_column_data();
            const auto status = reader.next_batch(&block);
            ASSERT_TRUE(status.ok() || status.is<ErrorCode::END_OF_FILE>()) << status;
            for (size_t rid = 0; rid < block.rows(); ++rid) {
                consume_row(block, rid);
            }
            if (status.is<ErrorCode::END_OF_FILE>()) {
                break;
            }
        }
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
    params.tablet = tablet_for(target);
    for (auto rowset : {linked_a, linked_b}) {
        RowsetReaderSharedPtr reader;
        ASSERT_TRUE(rowset->create_reader(&reader).ok());
        RowSetSplits split;
        split.rs_reader = std::move(reader);
        params.rs_splits.push_back(std::move(split));
    }
    BlockReader reader;
    EXPECT_TRUE(rowsets_need_merge(reader, params));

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
    EXPECT_TRUE(rowsets_need_merge(reader, params));
    // Conversely an order-preserving read schema does not make unsafe stored bounds usable.
    params.tablet_schema = base;
    params.rs_splits.front().rs_reader = nullptr;
    ASSERT_TRUE(linked_a->create_reader(&params.rs_splits.front().rs_reader).ok());
    EXPECT_TRUE(rowsets_need_merge(reader, params));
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

TEST_F(LinkedSchemaChangeKeyBoundsTest, HistoricalIntPrefixAndTrustedQueryPruning) {
    auto base = one_short_key(schema({1}));
    auto target = one_short_key(schema({1, 5}));
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{10}}}, &source));
    // Simulate the historical linked writer: copy old bounds and link actual files,
    // without the current LinkedSchemaChange::process recomputation.
    auto writer = RowsetFactory::create_rowset_writer(_engine, context(target), false);
    ASSERT_TRUE(writer.has_value()) << writer.error();
    ASSERT_TRUE(writer.value()->add_rowset(source).ok());
    RowsetSharedPtr historical;
    ASSERT_TRUE(writer.value()->build(historical).ok());
    ASSERT_FALSE(historical->rowset_meta()->has_trusted_segments_key_bounds(*target, false));
    ASSERT_TRUE(RowKeyEncoder::full_key_is_order_preserving(*base));
    ASSERT_TRUE(RowKeyEncoder::full_key_is_order_preserving(*target));
    const auto fields = int_fields({10, 0});
    RowCursor point;
    ASSERT_TRUE(point.init_scan_key(target, fields).ok());
    std::string encoded;
    point.encode_key<true>(&encoded, 2);
    const auto& old_max = historical->rowset_meta()->get_segments_key_bounds().Get(0).max_key();
    ASSERT_LT(old_max.size(), encoded.size());
    ASSERT_EQ(encoded.substr(0, old_max.size()), old_max);
    ASSERT_LT(old_max, encoded); // The old max would incorrectly exclude the row.
    Rows result;
    ASSERT_NO_FATAL_FAILURE(scan_bounds(historical, target, {{fields, fields}}, 1, 0, &result));
    ASSERT_EQ((Rows {{10, 0}}), result);

    RowsetSharedPtr trusted;
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{20, 0}}}, &trusted));
    ASSERT_TRUE(trusted->rowset_meta()->has_trusted_segments_key_bounds(*target, false));
    ASSERT_NO_FATAL_FAILURE(scan_bounds(trusted, target, {{fields, fields}}, 0, 1));

    // Value-only linking must not turn unknown history into a trusted proof.
    auto with_value = one_short_key(schema({1, 5}, true));
    RowsetSharedPtr value_linked;
    ASSERT_NO_FATAL_FAILURE(link(historical, target, with_value, &value_linked));
    EXPECT_FALSE(value_linked->rowset_meta()->has_trusted_segments_key_bounds(*with_value, false));
    // A real key-layout rebuild reads the rows and restores trustworthy bounds.
    auto third = one_short_key(schema({1, 5, 6}));
    RowsetSharedPtr rebuilt;
    ASSERT_NO_FATAL_FAILURE(link(historical, target, third, &rebuilt));
    EXPECT_TRUE(rebuilt->rowset_meta()->has_trusted_segments_key_bounds(*third, false));
    const auto next_fields = int_fields({10, 0, 9});
    Rows rebuilt_rows;
    ASSERT_NO_FATAL_FAILURE(
            scan_bounds(rebuilt, third, {{next_fields, next_fields}}, 1, 0, &rebuilt_rows));
    EXPECT_EQ((Rows {{10, 0, 9}}), rebuilt_rows);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, QueryRangeUnionTruncationAndAggregation) {
    auto target = one_short_key(schema({1, 5}));
    RowsetSharedPtr rowset;
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{10, 0}}, {{20, 0}}, {{30, 0}}}, &rowset));
    const auto ten = int_fields({10, 0});
    const auto thirty = int_fields({30, 0});
    ASSERT_NO_FATAL_FAILURE(scan_bounds(rowset, target, {{ten, ten}}, 1, 2));
    ASSERT_NO_FATAL_FAILURE(scan_bounds(rowset, target, {{ten, ten}, {thirty, thirty}}, 2, 1));
    ASSERT_NO_FATAL_FAILURE(
            scan_bounds(rowset, target, {{int_fields({11, 0}), int_fields({29, 0})}}, 1, 2));
    ASSERT_NO_FATAL_FAILURE(
            scan_bounds(rowset, target, {{int_fields({10}), int_fields({10})}}, 3, 0));
    ASSERT_NO_FATAL_FAILURE(scan_bounds(rowset, target, {{{}, int_fields({9, 0})}}, 0, 3));
    // Split offsets address metadata positions, not segment ids.
    ASSERT_NO_FATAL_FAILURE(scan_bounds(rowset, target, {{ten, ten}}, 0, 2, nullptr, {1, 3}));

    test::set_config(config::segments_key_bounds_truncation_threshold, 5);
    RowsetSharedPtr truncated;
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{10, 0}}, {{20, 0}}}, &truncated));
    ASSERT_TRUE(truncated->is_segments_key_bounds_truncated());
    ASSERT_NO_FATAL_FAILURE(scan_bounds(truncated, target, {{ten, ten}}, 1, 1));
    test::set_config(config::segments_key_bounds_truncation_threshold, 1);
    RowsetSharedPtr uncertain;
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{10, 0}}, {{20, 0}}}, &uncertain));
    ASSERT_NO_FATAL_FAILURE(scan_bounds(uncertain, target, {{ten, ten}}, 2, 0));

    test::set_config(config::segments_key_bounds_truncation_threshold, -1);
    test::set_config(config::enable_aggregate_non_mow_key_bounds, true);
    RowsetSharedPtr aggregated;
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{10, 0}}, {{20, 0}}, {{30, 0}}}, &aggregated));
    ASSERT_TRUE(aggregated->rowset_meta()->is_segments_key_bounds_aggregated());
    ASSERT_NO_FATAL_FAILURE(scan_bounds(aggregated, target, {{ten, ten}}, 3, 0));
    const auto absent = int_fields({100, 0});
    ASSERT_NO_FATAL_FAILURE(scan_bounds(aggregated, target, {{absent, absent}}, 0, 3));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, VarcharIntEqualityButNotLogicalRange) {
    TabletSchemaPB pb;
    one_short_key(schema({1, 5}))->to_schema_pb(&pb);
    pb.mutable_column(0)->set_type("VARCHAR");
    pb.mutable_column(0)->set_length(32);
    auto target = from_pb(pb);
    std::vector<Block> blocks;
    for (const std::string& key : {std::string("a"), std::string("a\x01z"), std::string("z")}) {
        auto block = target->create_storage_block();
        {
            auto guard = block.mutate_columns_scoped();
            guard.mutable_columns()[0]->insert_data(key.data(), key.size());
            guard.mutable_columns()[1]->insert(Field::create_field<TYPE_INT>(0));
        }
        blocks.push_back(std::move(block));
    }
    RowsetSharedPtr rowset;
    ASSERT_NO_FATAL_FAILURE(write_blocks(target, std::move(blocks), &rowset));
    const std::vector<Field> a {Field::create_field<TYPE_STRING>(std::string("a")),
                                Field::create_field<TYPE_INT>(0)};
    const std::vector<Field> az {Field::create_field<TYPE_STRING>(std::string("a\x01z")),
                                 Field::create_field<TYPE_INT>(0)};
    ASSERT_NO_FATAL_FAILURE(scan_bounds(rowset, target, {{a, a}}, 1, 2));
    ASSERT_NO_FATAL_FAILURE(scan_bounds(rowset, target, {{a, az}}, 3, 0));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, LegacyEnvelopePreservesPreciseBoundsAcrossPersistence) {
    const auto target = varchar_unique_schema(true);
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_blocks(
            target, {varchar_block(target, "a", 2), varchar_block(target, "z", 3)}, &source));
    ASSERT_EQ(OVERLAPPING, source->rowset_meta()->segments_overlap());
    const auto persisted = source->rowset_meta()->get_rowset_pb();
    ASSERT_TRUE(persisted.has_reader_key_bounds());
    ASSERT_EQ(2, persisted.reader_key_bounds().bounds_size());
    ASSERT_TRUE(persisted.segments_key_bounds_truncated());
    for (const auto& bound : persisted.segments_key_bounds()) {
        EXPECT_TRUE(bound.min_key().empty());
        EXPECT_TRUE(bound.max_key().empty());
        EXPECT_FALSE(Slice::lhs_is_strictly_less_than_rhs(Slice(bound.max_key()), true,
                                                          Slice("target"), false));
    }
    RowsetMeta restored;
    ASSERT_TRUE(restored.init_from_pb(persisted));
    ASSERT_TRUE(restored.has_trusted_segments_key_bounds(*target, false));
    ASSERT_NO_FATAL_FAILURE(compare_bounds(*source->rowset_meta(), restored));
    std::string serialized;
    ASSERT_TRUE(restored.serialize(&serialized));
    RowsetMeta reloaded;
    ASSERT_TRUE(reloaded.init(serialized));
    ASSERT_TRUE(reloaded.has_trusted_segments_key_bounds(*target, false));
    ASSERT_NO_FATAL_FAILURE(compare_bounds(restored, reloaded));
    for (bool moving : {false, true}) {
        auto input = persisted;
        auto cloud_pb = moving ? cloud::doris_rowset_meta_to_cloud(std::move(input))
                               : cloud::doris_rowset_meta_to_cloud(input);
        auto local = moving ? cloud::cloud_rowset_meta_to_doris(std::move(cloud_pb))
                            : cloud::cloud_rowset_meta_to_doris(cloud_pb);
        RowsetMeta cloud_roundtrip;
        ASSERT_TRUE(cloud_roundtrip.init_from_pb(local));
        EXPECT_TRUE(cloud_roundtrip.has_trusted_segments_key_bounds(*target, false));
        ASSERT_NO_FATAL_FAILURE(compare_bounds(restored, cloud_roundtrip));
    }
    // An older writer can retain unknown fields while changing known bounds/id.
    // Neither that stale payload nor a field discarded by it may be restored.
    for (int mutation = 0; mutation < 4; ++mutation) {
        auto rewritten = persisted;
        if (mutation == 0) {
            rewritten.set_rowset_id_v2(_engine.next_rowset_id().to_string());
        } else if (mutation == 1) {
            rewritten.mutable_segments_key_bounds(0)->set_max_key("changed");
        } else if (mutation == 2) {
            rewritten.clear_segments_key_bounds_fingerprint();
        } else {
            rewritten.clear_reader_key_bounds();
        }
        RowsetMeta unknown;
        ASSERT_TRUE(unknown.init_from_pb(rewritten));
        EXPECT_FALSE(unknown.has_trusted_segments_key_bounds(*target, false));
        EXPECT_EQ(rewritten.segments_key_bounds(0).max_key(),
                  unknown.get_segments_key_bounds().Get(0).max_key());
    }
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, ProvenanceRejectsUnknownVersionAndLegacyForwarding) {
    auto target = one_short_key(schema({1, 5}));
    RowsetSharedPtr rowset;
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{10, 0}}}, &rowset));
    const auto& original = rowset->rowset_meta()->get_rowset_pb();
    // This deliberately tiny older descriptor knows only rowset identity and bounds.
    // Protobuf must preserve field 60 as unknown while an old writer edits known fields.
    google::protobuf::FileDescriptorProto file;
    file.set_name("old_key_bounds_test.proto");
    file.set_package("old_key_bounds_test");
    auto* message = file.add_message_type();
    message->set_name("RowsetMeta");
    for (auto [name, number] : {std::pair {"rowset_id_v2", 23}, {"segments_key_bounds", 27}}) {
        auto* field = message->add_field();
        field->set_name(name);
        field->set_number(number);
        field->set_type(google::protobuf::FieldDescriptorProto::TYPE_BYTES);
        field->set_label(number == 27 ? google::protobuf::FieldDescriptorProto::LABEL_REPEATED
                                      : google::protobuf::FieldDescriptorProto::LABEL_OPTIONAL);
    }
    google::protobuf::DescriptorPool pool;
    auto* id_field = message->add_field();
    id_field->set_name("rowset_id");
    id_field->set_number(1);
    id_field->set_type(google::protobuf::FieldDescriptorProto::TYPE_INT64);
    id_field->set_label(google::protobuf::FieldDescriptorProto::LABEL_REQUIRED);
    const auto* legacy_file = pool.BuildFile(file);
    ASSERT_NE(nullptr, legacy_file);
    const auto* descriptor = legacy_file->message_type(0);
    google::protobuf::DynamicMessageFactory factory(&pool);
    std::unique_ptr<google::protobuf::Message> old(factory.GetPrototype(descriptor)->New());
    ASSERT_TRUE(old->ParseFromString(original.SerializeAsString()));
    RowsetMeta unchanged;
    ASSERT_TRUE(unchanged.init(old->SerializeAsString()));
    ASSERT_TRUE(unchanged.has_trusted_segments_key_bounds(*target, false));

    old->GetReflection()->SetString(old.get(), descriptor->FindFieldByNumber(23),
                                    _engine.next_rowset_id().to_string());
    RowsetMeta relinked;
    ASSERT_TRUE(relinked.init(old->SerializeAsString()));
    EXPECT_FALSE(relinked.has_trusted_segments_key_bounds(*target, false));
    ASSERT_TRUE(old->ParseFromString(original.SerializeAsString()));
    old->GetReflection()->SetInt64(old.get(), descriptor->FindFieldByNumber(1), 1);
    RowsetMeta legacy_id;
    ASSERT_TRUE(legacy_id.init(old->SerializeAsString()));
    EXPECT_FALSE(legacy_id.has_trusted_segments_key_bounds(*target, false));
    // Also catch a rewritten bound when an old node happens to retain the id.
    ASSERT_TRUE(old->ParseFromString(original.SerializeAsString()));
    KeyBoundsPB edited = original.segments_key_bounds(0);
    edited.set_max_key("rewritten");
    old->GetReflection()->SetRepeatedString(old.get(), descriptor->FindFieldByNumber(27), 0,
                                            edited.SerializeAsString());
    RowsetMeta rewritten;
    ASSERT_TRUE(rewritten.init(old->SerializeAsString()));
    EXPECT_FALSE(rewritten.has_trusted_segments_key_bounds(*target, false));

    ASSERT_TRUE(old->ParseFromString(original.SerializeAsString()));
    old->DiscardUnknownFields();
    RowsetMeta discarded;
    ASSERT_TRUE(discarded.init(old->SerializeAsString()));
    EXPECT_FALSE(discarded.has_trusted_segments_key_bounds(*target, false));
    RowsetMetaPB future_pb = original;
    future_pb.set_segments_key_bounds_fingerprint("2:future");
    RowsetMeta future;
    ASSERT_TRUE(future.init_from_pb(future_pb));
    EXPECT_FALSE(future.has_trusted_segments_key_bounds(*target, false));
    EXPECT_FALSE(rowset->rowset_meta()->has_trusted_segments_key_bounds(*schema({1}), false));
    EXPECT_FALSE(rowset->rowset_meta()->has_trusted_segments_key_bounds(*target, true));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, AggregatingDifferentTruncationLengthsKeepsWideUpperBound) {
    auto target = one_short_key(schema({1, 5}));
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{10, 0}}, {{20, 0}}}, &source));
    std::vector<KeyBoundsPB> full;
    ASSERT_TRUE(source->get_segments_key_bounds(&full).ok());
    auto truncated = full;
    truncated[1].set_min_key(full[1].min_key().substr(0, 1));
    truncated[1].set_max_key(full[1].max_key().substr(0, 1));
    // The short upper prefix represents a value above the other, complete max.
    ASSERT_LT(truncated[1].max_key(), truncated[0].max_key());
    const auto twenty = int_fields({20, 0});
    for (int permutation = 0; permutation < 2; ++permutation) {
        source->rowset_meta()->set_segments_key_bounds_truncated(true);
        source->rowset_meta()->set_segments_key_bounds(truncated, true);
        source->rowset_meta()->mark_segments_key_bounds_trusted(*target, false);
        EXPECT_EQ(full[1].max_key().substr(0, 1),
                  source->rowset_meta()->get_segments_key_bounds().Get(0).max_key());
        Rows rows;
        ASSERT_NO_FATAL_FAILURE(scan_bounds(source, target, {{twenty, twenty}}, 2, 0, &rows));
        EXPECT_EQ((Rows {{20, 0}}), rows);
        std::reverse(truncated.begin(), truncated.end());
    }
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, UnknownRangeRowsetMergesSegmentsForMorDeduplication) {
    TabletSchemaPB pb;
    one_short_key(schema({1, 5}, true))->to_schema_pb(&pb);
    pb.set_keys_type(UNIQUE_KEYS);
    pb.mutable_column(2)->set_aggregation("REPLACE");
    auto target = from_pb(pb);
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{10, 0, 7}}, {{10, 0, 8}}}, &source));
    // Historical link compaction can claim NONOVERLAPPING on a range rowset.
    source->rowset_meta()->set_segments_overlap(NONOVERLAPPING);
    source->rowset_meta()->set_version({2, 3});
    source->rowset_meta()->_rowset_meta_pb.clear_segments_key_bounds_fingerprint();
    ASSERT_FALSE(source->is_segments_overlapping());
    std::vector<int64_t> values;
    ASSERT_NO_FATAL_FAILURE(read_ordered(source, target, [&](const Block& block, size_t row) {
        values.push_back(block.get_by_position(2).column->get_int(row));
    }));
    EXPECT_EQ((std::vector<int64_t> {8}), values);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, KnownVarcharIntBoundsDoNotProveSegmentUnionOrder) {
    auto target = varchar_unique_schema(true);
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_blocks(target,
                                         {varchar_block(target, std::string("a\x01z"), 1),
                                          varchar_block(target, std::string("a"), 2)},
                                         &source));
    source->rowset_meta()->set_version({2, 3});
    ASSERT_FALSE(source->is_segments_overlapping());
    ASSERT_TRUE(source->rowset_meta()->has_trusted_segments_key_bounds(*target, false));
    std::vector<std::string> keys;
    ASSERT_NO_FATAL_FAILURE(read_ordered(source, target, [&](const Block& block, size_t row) {
        keys.push_back(block.get_by_position(3).column->get_data_at(row).to_string());
    }));
    EXPECT_EQ((std::vector<std::string> {"a", "a\x01z"}), keys);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, WriterDoesNotInferNonOverlapFromTruncatedPrefix) {
    auto target = one_short_key(schema({1, 5}));
    auto ctx = context(target);
    ctx.segments_overlap = OVERLAPPING;
    auto writer = RowsetFactory::create_rowset_writer(_engine, ctx, false);
    ASSERT_TRUE(writer.has_value()) << writer.error();
    test::set_config(config::segments_key_bounds_truncation_threshold, 1);
    auto first = int_block(target, {{20, 0}});
    ASSERT_TRUE(writer.value()->add_block(&first).ok());
    ASSERT_TRUE(writer.value()->flush().ok());
    test::set_config(config::segments_key_bounds_truncation_threshold, -1);
    auto second = int_block(target, {{10, 0}});
    ASSERT_TRUE(writer.value()->add_block(&second).ok());
    ASSERT_TRUE(writer.value()->flush().ok());
    RowsetSharedPtr source;
    ASSERT_TRUE(writer.value()->build(source).ok());
    ASSERT_TRUE(source->is_segments_key_bounds_truncated());
    ASSERT_EQ(OVERLAPPING, source->rowset_meta()->segments_overlap());
    std::vector<int64_t> keys;
    ASSERT_NO_FATAL_FAILURE(read_ordered(source, target, [&](const Block& block, size_t row) {
        keys.push_back(block.get_by_position(0).column->get_int(row));
    }));
    EXPECT_EQ((std::vector<int64_t> {10, 20}), keys);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, VariantPhysicalSchemaDoesNotSignLogicalBounds) {
    auto variant_schema = [&](std::vector<int> keys, bool extra_value) {
        TabletSchemaPB pb;
        one_short_key(schema(keys, true))->to_schema_pb(&pb);
        pb.mutable_column(pb.column_size() - 1)->set_type("VARIANT");
        if (extra_value) {
            auto* column = pb.add_column();
            column->set_unique_id(101);
            column->set_name("v2");
            column->set_type("INT");
            column->set_is_key(false);
            column->set_is_nullable(false);
            column->set_length(4);
            column->set_default_value("7");
        }
        return from_pb(pb);
    };
    auto base = variant_schema({1}, false);
    auto first = variant_schema({1, 5}, false);
    auto value_only = variant_schema({1, 5}, true);
    auto next = variant_schema({1, 5, 6}, true);
    auto block = base->create_storage_block();
    {
        auto guard = block.mutate_columns_scoped();
        guard.mutable_columns()[0]->insert(Field::create_field<TYPE_INT>(10));
        guard.mutable_columns()[1]->insert_default();
    }
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_blocks(base, {block}, &source));
    RowsetSharedPtr linked;
    ASSERT_NO_FATAL_FAILURE(link(source, base, first, &linked));
    ASSERT_EQ(1, linked->tablet_schema()->num_key_columns());
    ASSERT_TRUE(linked->rowset_meta()->has_trusted_segments_key_bounds(*first, false));
    EXPECT_FALSE(linked->rowset_meta()->has_trusted_segments_key_bounds(*base, false));
    ASSERT_NO_FATAL_FAILURE(check_oracle(linked, first));
    RowsetSharedPtr copied;
    ASSERT_NO_FATAL_FAILURE(link(linked, first, value_only, &copied));
    ASSERT_TRUE(copied->rowset_meta()->has_trusted_segments_key_bounds(*value_only, false));
    ASSERT_EQ(1, copied->tablet_schema()->num_key_columns());
    RowsetSharedPtr rebuilt;
    ASSERT_NO_FATAL_FAILURE(link(copied, value_only, next, &rebuilt));
    ASSERT_TRUE(rebuilt->rowset_meta()->has_trusted_segments_key_bounds(*next, false));
    EXPECT_FALSE(rebuilt->rowset_meta()->has_trusted_segments_key_bounds(*base, false));
    ASSERT_NO_FATAL_FAILURE(check_oracle(rebuilt, next));
    const auto absent = int_fields({20, 0, 9});
    ASSERT_NO_FATAL_FAILURE(scan_bounds(rebuilt, next, {{absent, absent}}, 0, 1));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, MowLookupRevalidatesLegacyOnceWithoutBloom) {
    TabletSchemaPB schema_pb;
    one_short_key(schema({1, 5}, true))->to_schema_pb(&schema_pb);
    schema_pb.set_keys_type(UNIQUE_KEYS);
    schema_pb.mutable_column(2)->set_aggregation("REPLACE");
    auto target = from_pb(schema_pb);
    auto ctx = context(target);
    ctx.enable_unique_key_merge_on_write = true;
    auto writer = RowsetFactory::create_rowset_writer(_engine, ctx, false);
    ASSERT_TRUE(writer.has_value()) << writer.error();
    for (auto values : {Rows {{10, 0, 7}}, Rows {{20, 0, 8}}}) {
        auto block = int_block(target, values);
        ASSERT_TRUE(writer.value()->add_block(&block).ok());
        ASSERT_TRUE(writer.value()->flush().ok());
    }
    RowsetSharedPtr rowset;
    ASSERT_TRUE(writer.value()->build(rowset).ok());
    ASSERT_TRUE(rowset->rowset_meta()->has_trusted_segments_key_bounds(*target, true));
    TabletMetaPB tablet_pb;
    tablet_pb.set_tablet_id(823459);
    tablet_pb.set_enable_unique_key_merge_on_write(true);
    target->to_schema_pb(tablet_pb.mutable_schema());
    auto tablet_meta = std::make_shared<TabletMeta>();
    tablet_meta->init_from_pb(tablet_pb);
    auto tablet = std::make_shared<Tablet>(_engine, tablet_meta, nullptr);
    const std::vector<RowsetSharedPtr> rowsets {rowset};
    auto probe = [&](int32_t key, bool expect_found, bool expect_loaded, int expected_segment = 0) {
        RowCursor cursor;
        ASSERT_TRUE(cursor.init_scan_key(target, int_fields({key, 0})).ok());
        std::string encoded;
        cursor.encode_key<true>(&encoded, 2);
        std::vector<std::unique_ptr<SegmentCacheHandle>> caches(1);
        RowLocation location;
        RowsetSharedPtr found;
        OlapReaderStatistics stats;
        const auto status = tablet->lookup_row_key(encoded, nullptr, false, rowsets, &location,
                                                   rowset->end_version(), caches, &found, false,
                                                   nullptr, &stats);
        EXPECT_EQ(expect_found, status.ok()) << status;
        EXPECT_EQ(expect_loaded, caches[0] != nullptr);
        if (expect_found) {
            EXPECT_EQ(rowset, found);
            EXPECT_EQ(expected_segment, location.segment_id);
        } else {
            EXPECT_TRUE(status.is<ErrorCode::KEY_NOT_FOUND>()) << status;
        }
    };
    // No cache handle means metadata excluded every segment before PK index loading.
    ASSERT_NO_FATAL_FAILURE(probe(100, false, false));
    rowset->rowset_meta()->_rowset_meta_pb.clear_segments_key_bounds_fingerprint();
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard verify_guard;
    SyncPoint::CallbackGuard footer_guard;
    int verifications = 0;
    int footer_verifications = 0;
    sync->set_call_back(
            "BetaRowset::legacy_key_bounds_segment",
            [&](auto&& args) {
                auto* segment = try_any_cast<segment_v2::Segment*>(args[0]);
                ++footer_verifications;
                EXPECT_FALSE(segment->_load_index_once.has_called());
                EXPECT_FALSE(segment->_load_pk_bf_once.has_called());
            },
            &footer_guard);
    sync->set_call_back(
            "BetaRowset::verify_legacy_key_bounds", [&](auto&&) { ++verifications; },
            &verify_guard);
    const bool was_enabled = sync->get_enable();
    sync->enable_processing();
    Defer restore_sync([&] {
        if (!was_enabled) {
            sync->disable_processing();
        }
    });
    for (int iteration = 0; iteration < 4; ++iteration) {
        // Both cold and warm out-of-range probes avoid PK-reader/Bloom initialization.
        ASSERT_NO_FATAL_FAILURE(probe(100, false, false));
    }
    EXPECT_EQ(1, verifications);
    EXPECT_EQ(2, footer_verifications);
    ASSERT_NO_FATAL_FAILURE(probe(10, true, true));
    EXPECT_EQ(1, verifications);

    auto extra_block = int_block(target, {{30, 0, 9}});
    // The transient writer must use a fresh id before linking its one segment.
    auto extra_ctx = context(target);
    extra_ctx.enable_unique_key_merge_on_write = true;
    auto extra_writer = RowsetFactory::create_rowset_writer(_engine, extra_ctx, false);
    ASSERT_TRUE(extra_writer.has_value()) << extra_writer.error();
    ASSERT_TRUE(extra_writer.value()->add_block(&extra_block).ok());
    ASSERT_TRUE(extra_writer.value()->flush().ok());
    RowsetSharedPtr extra;
    ASSERT_TRUE(extra_writer.value()->build(extra).ok());
    ASSERT_TRUE(extra->link_files_to(_directory.path().string(), rowset->rowset_id(), 2).ok());
    rowset->merge_rowset_meta(*extra->rowset_meta());
    ASSERT_EQ(3, rowset->num_segments());
    ASSERT_NO_FATAL_FAILURE(probe(30, true, true, 2));
    EXPECT_EQ(1, verifications);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, BoundsProvenanceInvalidationAndValueOnlyInheritance) {
    auto target = one_short_key(schema({1, 5}));
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{10, 0}}, {{20, 0}}}, &source));
    auto check_mutation = [&](auto mutate) {
        RowsetMeta copy;
        ASSERT_TRUE(copy.init(source->rowset_meta().get()));
        ASSERT_TRUE(copy.has_trusted_segments_key_bounds(*target, false));
        mutate(copy);
        EXPECT_FALSE(copy.has_trusted_segments_key_bounds(*target, false));
    };
    ASSERT_NO_FATAL_FAILURE(
            check_mutation([&](auto& meta) { meta.set_rowset_id(_engine.next_rowset_id()); }));
    ASSERT_NO_FATAL_FAILURE(check_mutation([](auto& meta) { meta.set_num_segments(3); }));
    ASSERT_NO_FATAL_FAILURE(
            check_mutation([](auto& meta) { meta.set_segments_overlap(OVERLAPPING); }));
    ASSERT_NO_FATAL_FAILURE(check_mutation([](auto& meta) { meta.set_segment_ids({7, 11}); }));
    ASSERT_NO_FATAL_FAILURE(
            check_mutation([](auto& meta) { meta.set_segments_key_bounds_truncated(true); }));
    ASSERT_NO_FATAL_FAILURE(
            check_mutation([](auto& meta) { meta.set_segments_key_bounds_aggregated(true); }));
    ASSERT_NO_FATAL_FAILURE(check_mutation(
            [&](auto& meta) { meta.copy_segments_key_bounds_from(*source->rowset_meta()); }));
    ASSERT_NO_FATAL_FAILURE(check_mutation([&](auto& meta) {
        std::vector<KeyBoundsPB> bounds;
        ASSERT_TRUE(source->get_segments_key_bounds(&bounds).ok());
        meta.set_segments_key_bounds(bounds);
    }));
    ASSERT_NO_FATAL_FAILURE(check_mutation([&](auto& meta) {
        meta.add_segment_key_bounds(source->rowset_meta()->get_segments_key_bounds().Get(0));
    }));
    auto with_value = one_short_key(schema({1, 5}, true));
    RowsetSharedPtr first;
    RowsetSharedPtr second;
    ASSERT_NO_FATAL_FAILURE(link(source, target, with_value, &first));
    ASSERT_TRUE(first->rowset_meta()->has_trusted_segments_key_bounds(*with_value, false));
    // A second unchanged linked operation must retain the guarantee, with its new id.
    auto back = one_short_key(schema({1, 5}));
    ASSERT_NO_FATAL_FAILURE(link(first, with_value, back, &second));
    ASSERT_TRUE(second->rowset_meta()->has_trusted_segments_key_bounds(*back, false));
    const auto point = int_fields({10, 0});
    ASSERT_NO_FATAL_FAILURE(scan_bounds(second, back, {{point, point}}, 1, 1));

    // A cloud segment-list rowset indexes bounds by position, never by physical id.
    // The excluded split must not open its file, while the retained split below
    // reads the corresponding nonzero physical segment id.
    for (auto [old_id, new_id] : {std::pair {0, 7}, {1, 11}}) {
        auto old_path = source->segment_path(old_id);
        auto new_path = source->segment_path(new_id);
        ASSERT_TRUE(old_path.has_value());
        ASSERT_TRUE(new_path.has_value());
        std::filesystem::create_hard_link(*old_path, *new_path);
    }
    source->rowset_meta()->set_segment_ids({7, 11});
    source->rowset_meta()->mark_segments_key_bounds_trusted(*target, false);
    const auto absent = int_fields({100, 0});
    ASSERT_NO_FATAL_FAILURE(scan_bounds(source, target, {{absent, absent}}, 0, 1, nullptr, {1, 2}));
    Rows retained;
    ASSERT_NO_FATAL_FAILURE(scan_bounds(source, target, {{point, point}}, 1, 0, &retained, {0, 1}));
    EXPECT_EQ((Rows {{10, 0}}), retained);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, LegacyIntBoundsRecoverMergeAndOrderedCompaction) {
    test::set_config(config::enable_ordered_data_compaction, true);
    test::set_config(config::ordered_data_compaction_min_segment_size, 0);
    auto target = one_short_key(schema({1, 5}));
    RowsetSharedPtr first;
    RowsetSharedPtr second;
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{10, 0}}}, &first));
    ASSERT_NO_FATAL_FAILURE(write_rows(target, {{{20, 0}}}, &second));
    first->rowset_meta()->set_version({2, 3});
    second->rowset_meta()->set_version({4, 5});
    TabletReader::ReaderParams params;
    params.tablet_schema = target;
    params.tablet = tablet_for(target);
    for (const auto& rowset : {first, second}) {
        RowSetSplits split;
        ASSERT_TRUE(rowset->create_reader(&split.rs_reader).ok());
        params.rs_splits.push_back(std::move(split));
    }
    BlockReader reader;
    EXPECT_FALSE(rowsets_need_merge(reader, params));
    first->rowset_meta()->_rowset_meta_pb.clear_segments_key_bounds_fingerprint();
    EXPECT_FALSE(rowsets_need_merge(reader, params));
    EXPECT_FALSE(first->rowset_meta()->has_trusted_segments_key_bounds(*target, false));
    TabletMetaPB tablet_pb;
    tablet_pb.set_tablet_id(823458);
    target->to_schema_pb(tablet_pb.mutable_schema());
    auto tablet_meta = std::make_shared<TabletMeta>();
    tablet_meta->init_from_pb(tablet_pb);
    DataDir data_dir(_engine, _directory.path().string());
    ASSERT_TRUE(data_dir.update_capacity().ok());
    auto tablet = std::make_shared<Tablet>(_engine, tablet_meta, &data_dir);
    tablet->_tablet_path = _directory.path().string();
    CumulativeCompaction compaction(_engine, tablet);
    compaction._input_rowsets = {first, second};
    EXPECT_TRUE(compaction.handle_ordered_data_compaction());
    ASSERT_NE(nullptr, compaction._output_rowset);
    EXPECT_TRUE(compaction._output_rowset->rowset_meta()->has_trusted_segments_key_bounds(*target,
                                                                                          false));
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, RemoteStatisticsCannotAcquireLocalProvenance) {
    const auto target = varchar_unique_schema(true);
    for (bool aggregate : {false, true}) {
        test::set_config(config::enable_aggregate_non_mow_key_bounds, aggregate);
        RowsetSharedPtr source;
        ASSERT_NO_FATAL_FAILURE(write_blocks(
                target, {varchar_block(target, "a", 1), varchar_block(target, "b", 2)}, &source));
        ASSERT_TRUE(source->rowset_meta()->has_trusted_segments_key_bounds(*target, false));
        auto ctx = context(target);
        ctx.segments_overlap = OVERLAPPING;
        auto receiver = RowsetFactory::create_rowset_writer(_engine, ctx, false);
        ASSERT_TRUE(receiver.has_value()) << receiver.error();
        ASSERT_TRUE(source->link_files_to(ctx.tablet_path, ctx.rowset_id).ok());
        std::vector<size_t> sizes;
        ASSERT_TRUE(std::static_pointer_cast<BetaRowset>(source)->get_segments_size(&sizes).ok());
        // Correct statistics are still external evidence, not an algorithm capability.
        // Their provenance must not depend on the receiver's binary version.
        for (size_t pos = 0; pos < sizes.size(); ++pos) {
            SegmentStatistics stat;
            stat.row_num = 1;
            stat.data_size = sizes[pos];
            stat.index_size = 0;
            const auto block = varchar_block(target, pos == 0 ? "a" : "b", 1);
            std::vector<const IColumn*> keys;
            for (size_t cid = 0; cid < target->num_key_columns(); ++cid) {
                keys.push_back(block.get_by_position(cid).column.get());
            }
            const auto key = RowKeyEncoder(*target, false).full_encode(keys, 0);
            stat.key_bounds.set_min_key(key);
            stat.key_bounds.set_max_key(key);
            ASSERT_TRUE(receiver.value()->add_remote_segment(cast_set<uint32_t>(pos), stat).ok());
        }
        RowsetSharedPtr received;
        ASSERT_TRUE(receiver.value()->build(received).ok());
        EXPECT_FALSE(received->rowset_meta()->has_trusted_segments_key_bounds(*target, false));
        RowsetMetaPB persisted;
        received->rowset_meta()->to_rowset_pb(&persisted);
        EXPECT_FALSE(persisted.has_segments_key_bounds_fingerprint());
        EXPECT_EQ(aggregate, received->rowset_meta()->is_segments_key_bounds_aggregated());
    }
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, PreparedMowLayoutIsReusedAcrossRowsAndRowsets) {
    TabletSchemaPB pb;
    one_short_key(schema({1, 5}, true))->to_schema_pb(&pb);
    pb.set_keys_type(UNIQUE_KEYS);
    pb.mutable_column(2)->set_aggregation("REPLACE");
    const auto target = from_pb(pb);
    const auto tablet = tablet_for(target, true);
    auto ctx = context(target);
    ctx.enable_unique_key_merge_on_write = true;
    auto writer = RowsetFactory::create_rowset_writer(_engine, ctx, false);
    ASSERT_TRUE(writer.has_value()) << writer.error();
    auto block = int_block(target, {{10, 0, 7}});
    ASSERT_TRUE(writer.value()->add_block(&block).ok());
    ASSERT_TRUE(writer.value()->flush().ok());
    RowsetSharedPtr source;
    ASSERT_TRUE(writer.value()->build(source).ok());
    auto mow = std::make_shared<MowContext>(2, 1, std::make_shared<RowsetIdUnorderedSet>(),
                                            std::vector<RowsetSharedPtr> {},
                                            std::make_shared<DeleteBitmap>(tablet->tablet_id()));
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard digest_guard;
    int digests = 0;
    sync->set_call_back(
            "RowsetMeta::key_bounds_layout_digest", [&](auto&&) { ++digests; }, &digest_guard);
    const bool was_enabled = sync->get_enable();
    sync->enable_processing();
    Defer restore_sync([&] {
        if (!was_enabled) {
            sync->disable_processing();
        }
    });
    auto probe =
            segment_v2::MowKeyProbe::for_changelog(tablet.get(), target.get(), false, mow, false);
    EXPECT_EQ(1, digests);
    RowCursor cursor;
    ASSERT_TRUE(cursor.init_scan_key(target, int_fields({100, 0})).ok());
    std::string key;
    cursor.encode_key<true>(&key, 2);
    const std::vector<RowsetSharedPtr> rowsets {source, source};
    std::vector<std::unique_ptr<SegmentCacheHandle>> caches(rowsets.size());
    for (int row = 0; row < 8; ++row) {
        auto result = probe.probe_previous_seq_value(key, rowsets, caches);
        ASSERT_TRUE(result.has_value()) << result.error();
        EXPECT_EQ(segment_v2::KeyProbeResult::NOT_FOUND, result->outcome.result);
    }
    EXPECT_EQ(1, digests);
    EXPECT_EQ(nullptr, caches[0]);
    EXPECT_EQ(nullptr, caches[1]);
}

TEST_F(LinkedSchemaChangeKeyBoundsTest, LegacyIntVerificationUsesRowsAndKeepsPublishedMeta) {
    const auto base = one_short_key(schema({1}));
    const auto target = one_short_key(schema({1, 5}));
    RowsetSharedPtr source;
    ASSERT_NO_FATAL_FAILURE(write_rows(base, {{{10}}, {{20}}}, &source));
    auto writer = RowsetFactory::create_rowset_writer(_engine, context(target), false);
    ASSERT_TRUE(writer.has_value()) << writer.error();
    ASSERT_TRUE(writer.value()->add_rowset(source).ok());
    RowsetSharedPtr legacy;
    ASSERT_TRUE(writer.value()->build(legacy).ok());
    std::string original;
    ASSERT_TRUE(legacy->rowset_meta()->serialize(&original));
    const auto layout = RowsetMeta::key_bounds_layout_digest(*target, false);
    const auto beta = std::static_pointer_cast<BetaRowset>(legacy);
    auto first = beta->verified_key_bounds(layout, false);
    ASSERT_TRUE(first.has_value()) << first.error();
    ASSERT_NE(legacy->rowset_meta().get(), first->get());
    EXPECT_TRUE((*first)->has_trusted_segments_key_bounds(layout));
    EXPECT_EQ(NONOVERLAPPING, (*first)->segments_overlap());
    const auto block = int_block(target, {{10, 0}, {20, 0}});
    const std::vector<const IColumn*> columns {block.get_by_position(0).column.get(),
                                               block.get_by_position(1).column.get()};
    const RowKeyEncoder encoder(*target, false);
    EXPECT_EQ(encoder.full_encode(columns, 0), (*first)->segment(0).key_bounds().min_key());
    EXPECT_EQ(encoder.full_encode(columns, 1), (*first)->segment(1).key_bounds().max_key());
    auto second = beta->verified_key_bounds(layout, false);
    ASSERT_TRUE(second.has_value()) << second.error();
    EXPECT_EQ(first->get(), second->get());
    const auto other_layout = RowsetMeta::key_bounds_layout_digest(*schema({1, 5, 6}), false);
    auto mismatch = beta->verified_key_bounds(other_layout, false);
    ASSERT_TRUE(mismatch.has_value()) << mismatch.error();
    EXPECT_FALSE((*mismatch)->has_trusted_segments_key_bounds(other_layout));
    std::string after;
    ASSERT_TRUE(legacy->rowset_meta()->serialize(&after));
    EXPECT_EQ(original, after);
}

} // namespace doris
