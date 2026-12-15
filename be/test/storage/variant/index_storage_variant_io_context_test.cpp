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

#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/object_pool.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/column/variant_v2/column_variant_v2.h"
#include "core/data_type/data_type_number.h"
#include "cpp/sync_point.h"
#include "io/cache/remote_scan_cache_write_limiter.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "storage/iterators.h"
#include "storage/predicate/predicate_creator.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/schema.h"
#include "storage/segment/cast_column_iterator.h"
#include "storage/segment/cast_column_reader.h"
#include "testutil/index_storage_test_util.h"

namespace doris::index_storage_test {
namespace {

constexpr int32_t kVariantUid = 2;

class IndexStorageVariantIoContextTest : public IndexStorageTestFixture {};

TEST_F(IndexStorageVariantIoContextTest,
       GetDataTypeOfPropagatesQueryIoContextToExternalVariantMeta) {
    VariantColumnSpec variant;
    variant.unique_id = kVariantUid;
    variant.name = "v";
    variant.max_subcolumns_count = 4;
    VariantPathSpec hot_path;
    hot_path.path = "hot";
    hot_path.type = FieldType::OLAP_FIELD_TYPE_INT;
    variant.predefined_paths = {std::move(hot_path)};

    const auto index_case =
            IndexStorageCaseBuilder("variant_get_data_type_of_query_io_context")
                    .variant_column(std::move(variant))
                    .rowset(0, IndexDataSourceSpec::inline_variant({R"({"hot": 1})"}))
                    .build();
    ASSERT_TRUE(create_tablet(index_case.tablet_options).ok());
    auto rowsets = write_rowsets(index_case.rowsets);
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();
    ASSERT_FALSE(rowsets->empty());

    auto beta_rowset = std::dynamic_pointer_cast<BetaRowset>(rowsets->front());
    ASSERT_NE(beta_rowset, nullptr);
    std::vector<segment_v2::SegmentSharedPtr> segments;
    ASSERT_TRUE(beta_rowset->load_segments(&segments).ok());
    ASSERT_FALSE(segments.empty());

    auto reader_schema = build_schema_with_variant_path_column(*tablet_schema(), kVariantUid, "hot",
                                                               FieldType::OLAP_FIELD_TYPE_INT);
    const ColumnId path_column_id = static_cast<ColumnId>(reader_schema->num_columns() - 1);
    auto scan_schema = std::make_shared<ReadSchema>(project_columns_by_ordinal(
            reader_schema->columns(), std::vector<ColumnId> {path_column_id}));

    TUniqueId query_id;
    query_id.hi = 101;
    query_id.lo = 202;
    io::RemoteScanCacheWriteLimiter limiter(query_id, 0);
    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    read_options.io_ctx.reader_type = ReaderType::READER_QUERY;
    read_options.io_ctx.query_id = &query_id;
    read_options.io_ctx.file_cache_stats = &stats.file_cache_stats;
    read_options.io_ctx.file_cache_miss_policy = io::FileCacheMissPolicy::REMOTE_ONLY_ON_MISS;
    read_options.io_ctx.remote_scan_cache_write_limiter = &limiter;

    auto* sp = SyncPoint::get_instance();
    sp->enable_processing();
    bool observed_key_reader_io_ctx = false;
    SyncPoint::CallbackGuard guard;
    sp->set_call_back(
            "VariantExternalMetaReader::init_from_footer:key_reader_io_ctx",
            [&](auto&& args) {
                const auto* source_io_ctx = try_any_cast<const io::IOContext*>(args[0]);
                ASSERT_NE(source_io_ctx, nullptr);
                observed_key_reader_io_ctx = true;
                EXPECT_EQ(source_io_ctx->reader_type, ReaderType::READER_QUERY);
                EXPECT_EQ(source_io_ctx->query_id, &query_id);
                EXPECT_EQ(source_io_ctx->file_cache_stats, &stats.file_cache_stats);
                EXPECT_EQ(source_io_ctx->file_cache_miss_policy,
                          io::FileCacheMissPolicy::REMOTE_ONLY_ON_MISS);
                EXPECT_EQ(source_io_ctx->remote_scan_cache_write_limiter, &limiter);
            },
            &guard);

    std::unique_ptr<RowwiseIterator> iter;
    auto st = segments.front()->new_iterator(scan_schema, read_options, &iter);
    sp->disable_processing();

    ASSERT_TRUE(st.ok()) << st;
    ASSERT_NE(iter, nullptr);
    EXPECT_TRUE(observed_key_reader_io_ctx);
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity,readability-function-size) -- GTest assertions inflate the end-to-end scenario.
TEST_F(IndexStorageVariantIoContextTest,
       NewColumnIteratorCastsTypedVariantLeafToRequestedTypesForBatchAndRowids) {
    VariantColumnSpec variant;
    variant.unique_id = kVariantUid;
    variant.name = "v";
    variant.max_subcolumns_count = 4;
    VariantPathSpec hot_path;
    hot_path.path = "hot";
    hot_path.type = FieldType::OLAP_FIELD_TYPE_STRING;
    variant.predefined_paths = {std::move(hot_path)};

    constexpr size_t kRowCount = 32;
    std::vector<std::string> variant_rows {R"({"hot": "100"})", R"({"hot": null})",
                                           R"({"hot": "2"})", R"({})"};
    variant_rows.resize(kRowCount, R"({"hot": "2"})");
    const auto index_case =
            IndexStorageCaseBuilder("variant_segment_string_cast_iterator")
                    .tablet_id(110064)
                    .variant_column(std::move(variant))
                    .inverted_index(
                            IndexSpec::field_pattern_index(240064, "idx_v_hot", kVariantUid, "hot"))
                    .rowset(0, IndexDataSourceSpec::inline_variant(std::move(variant_rows)))
                    .build();
    ASSERT_TRUE(create_tablet(index_case.tablet_options).ok());
    auto rowsets = write_rowsets(index_case.rowsets);
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();
    ASSERT_EQ(rowsets->size(), 1);

    auto beta_rowset = std::dynamic_pointer_cast<BetaRowset>(rowsets->front());
    ASSERT_NE(beta_rowset, nullptr);
    std::vector<segment_v2::SegmentSharedPtr> segments;
    ASSERT_TRUE(beta_rowset->load_segments(&segments).ok());
    ASSERT_EQ(segments.size(), 1);
    const auto& segment = segments.front();

    auto reader_schema = build_schema_with_variant_path_column(*tablet_schema(), kVariantUid, "hot",
                                                               FieldType::OLAP_FIELD_TYPE_VARIANT);
    ASSERT_NE(reader_schema, nullptr);
    const auto path_column_id = static_cast<ColumnId>(reader_schema->num_columns() - 1);
    const TabletColumn& requested_column = reader_schema->column(path_column_id);

    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    read_options.io_ctx.reader_type = ReaderType::READER_QUERY;

    segment_v2::ColumnIteratorUPtr batch_iterator;
    ASSERT_TRUE(
            segment->new_column_iterator(requested_column, &batch_iterator, &read_options).ok());
    ASSERT_NE(dynamic_cast<segment_v2::CastColumnIterator*>(batch_iterator.get()), nullptr);

    const DataTypePtr storage_type = segment->get_data_type_of(requested_column, read_options);
    const DataTypePtr requested_type = requested_column.get_vec_type();
    ASSERT_NE(storage_type, nullptr);
    ASSERT_NE(requested_type, nullptr);
    EXPECT_EQ(storage_type->get_primitive_type(), PrimitiveType::TYPE_STRING);
    EXPECT_EQ(requested_type->get_primitive_type(), PrimitiveType::TYPE_VARIANT);
    EXPECT_FALSE(storage_type->equals(*requested_type));

    auto file_reader = segment->file_reader();
    segment_v2::ColumnIteratorOptions iterator_options;
    iterator_options.stats = &stats;
    iterator_options.file_reader = file_reader.get();
    iterator_options.io_ctx.reader_type = ReaderType::READER_QUERY;

    auto expect_variant_values = [](const MutableColumnPtr& column,
                                    const std::vector<std::optional<std::string>>& expected) {
        ASSERT_EQ(column->size(), expected.size());
        const auto* nullable = check_and_get_column<ColumnNullable>(*column);
        ASSERT_NE(nullable, nullptr);
        const auto& variant_column =
                assert_cast<const ColumnVariantV2&>(nullable->get_nested_column());
        ASSERT_EQ(variant_column.size(), expected.size());
        ASSERT_TRUE(variant_column.is_typed());
        EXPECT_EQ(variant_column.typed_type()->get_primitive_type(), PrimitiveType::TYPE_STRING);

        const auto* nullable_typed =
                check_and_get_column<ColumnNullable>(variant_column.typed_column());
        ASSERT_NE(nullable_typed, nullptr);
        const auto& root_values =
                assert_cast<const ColumnString&>(nullable_typed->get_nested_column());

        for (size_t row = 0; row < expected.size(); ++row) {
            EXPECT_EQ(column->is_null_at(row), !expected[row].has_value());
            if (expected[row].has_value()) {
                EXPECT_EQ(root_values.get_data_at(row).to_string(), expected[row].value());
            }
        }
    };

    ASSERT_TRUE(batch_iterator->init(iterator_options).ok());
    ASSERT_TRUE(batch_iterator->seek_to_ordinal(0).ok());

    MutableColumnPtr batch_result = requested_type->create_column();
    ColumnPtr batch_owner = batch_result->get_ptr();
    size_t rows = 2;
    bool has_null = false;
    ASSERT_TRUE(batch_iterator->next_batch(&rows, batch_result, &has_null).ok());
    EXPECT_EQ(batch_result.get(), batch_owner.get());
    EXPECT_EQ(batch_owner->size(), 2);
    EXPECT_EQ(rows, 2);
    EXPECT_TRUE(has_null);
    expect_variant_values(batch_result, {"100", std::nullopt});

    // Reuse the same iterator and append into the non-empty destination. Clearing the reusable
    // storage scratch for this batch must not mutate the first batch's values or null map.
    rows = 2;
    has_null = false;
    ASSERT_TRUE(batch_iterator->next_batch(&rows, batch_result, &has_null).ok());
    EXPECT_EQ(rows, 2);
    EXPECT_TRUE(has_null);
    expect_variant_values(batch_result, {"100", std::nullopt, "2", std::nullopt});

    ASSERT_TRUE(batch_iterator->seek_to_ordinal(2).ok());
    MutableColumnPtr seek_result = requested_type->create_column();
    rows = 2;
    ASSERT_TRUE(batch_iterator->next_batch(&rows, seek_result).ok());
    EXPECT_EQ(rows, 2);
    expect_variant_values(seek_result, {"2", std::nullopt});

    segment_v2::ColumnIteratorUPtr rowid_iterator;
    ASSERT_TRUE(
            segment->new_column_iterator(requested_column, &rowid_iterator, &read_options).ok());
    ASSERT_NE(dynamic_cast<segment_v2::CastColumnIterator*>(rowid_iterator.get()), nullptr);
    ASSERT_TRUE(rowid_iterator->init(iterator_options).ok());

    constexpr segment_v2::rowid_t rowids[] = {0, 2, 3};
    MutableColumnPtr rowid_result = requested_type->create_column();
    ASSERT_TRUE(rowid_iterator->read_by_rowids(rowids, std::size(rowids), rowid_result).ok());
    expect_variant_values(rowid_result, {"100", "2", std::nullopt});

    auto narrowed_schema = build_schema_with_variant_path_column(
            *tablet_schema(), kVariantUid, "hot", FieldType::OLAP_FIELD_TYPE_BIGINT);
    ASSERT_NE(narrowed_schema, nullptr);
    const auto narrowed_column_id = static_cast<ColumnId>(narrowed_schema->num_columns() - 1);
    const TabletColumn& narrowed_column = narrowed_schema->column(narrowed_column_id);

    segment_v2::ColumnIteratorUPtr narrowed_iterator;
    ASSERT_TRUE(
            segment->new_column_iterator(narrowed_column, &narrowed_iterator, &read_options).ok());
    ASSERT_NE(dynamic_cast<segment_v2::CastColumnIterator*>(narrowed_iterator.get()), nullptr);
    ASSERT_TRUE(narrowed_iterator->init(iterator_options).ok());
    ASSERT_TRUE(narrowed_iterator->seek_to_ordinal(0).ok());

    const DataTypePtr narrowed_type = narrowed_column.get_vec_type();
    ASSERT_EQ(narrowed_type->get_primitive_type(), PrimitiveType::TYPE_BIGINT);
    MutableColumnPtr narrowed_result = narrowed_type->create_column();
    rows = 4;
    ASSERT_TRUE(narrowed_iterator->next_batch(&rows, narrowed_result).ok());
    ASSERT_EQ(rows, 4);
    const auto* narrowed_nullable = check_and_get_column<ColumnNullable>(*narrowed_result);
    ASSERT_NE(narrowed_nullable, nullptr);
    const auto& narrowed_values =
            assert_cast<const ColumnInt64&>(narrowed_nullable->get_nested_column());
    EXPECT_EQ(narrowed_values.get_element(0), 100);
    EXPECT_TRUE(narrowed_result->is_null_at(1));
    EXPECT_EQ(narrowed_values.get_element(2), 2);
    EXPECT_TRUE(narrowed_result->is_null_at(3));

    TSlotDescriptor point_slot = TSlotDescriptorBuilder()
                                         .type(TYPE_BIGINT)
                                         .nullable(true)
                                         .column_name("v.hot")
                                         .column_pos(0)
                                         .build();
    point_slot.__set_col_unique_id(kVariantUid);
    point_slot.__set_column_paths({"hot"});
    TDescriptorTableBuilder descriptor_builder;
    TTupleDescriptorBuilder().add_slot(point_slot).build(&descriptor_builder);
    ObjectPool object_pool;
    DescriptorTbl* descriptor_table = nullptr;
    ASSERT_TRUE(
            DescriptorTbl::create(&object_pool, descriptor_builder.desc_tbl(), &descriptor_table)
                    .ok());
    SlotDescriptor* point_slot_descriptor = descriptor_table->get_slot_descriptor(0);
    ASSERT_NE(point_slot_descriptor, nullptr);

    StorageReadOptions point_read_options(stats);
    point_read_options.io_ctx.reader_type = ReaderType::READER_QUERY;
    MutableColumnPtr point_result = narrowed_type->create_column();
    ColumnPtr point_owner = point_result->get_ptr();
    std::unique_ptr<segment_v2::ColumnIterator> point_iterator;
    ASSERT_TRUE(segment->seek_and_read_by_rowid(tablet_schema()->column_by_uid(kVariantUid),
                                                point_slot_descriptor,
                                                std::vector<uint32_t> {0, 2, 3}, point_result,
                                                point_read_options, point_iterator)
                        .ok());
    ASSERT_NE(dynamic_cast<segment_v2::CastColumnIterator*>(point_iterator.get()), nullptr);
    EXPECT_EQ(point_result.get(), point_owner.get());
    ASSERT_EQ(point_result->size(), 3);
    const auto* point_nullable = check_and_get_column<ColumnNullable>(*point_result);
    ASSERT_NE(point_nullable, nullptr);
    const auto& point_values = assert_cast<const ColumnInt64&>(point_nullable->get_nested_column());
    EXPECT_EQ(point_values.get_element(0), 100);
    EXPECT_EQ(point_values.get_element(1), 2);
    EXPECT_TRUE(point_result->is_null_at(2));

    // Exercise the complete SegmentIterator path. Lexicographically both physical STRING values
    // are below "50", while numerically 100 is above 50. The physical zone map/index must therefore
    // be skipped and row-level evaluation must run on the casted BIGINT column.
    auto scan_schema = std::make_shared<ReadSchema>(
            project_columns_by_ordinal(narrowed_schema->columns(), {narrowed_column_id}));
    auto predicate = create_comparison_predicate<PredicateType::GT>(
            0, narrowed_column.name(), std::make_shared<DataTypeInt64>(),
            Field::create_field<TYPE_BIGINT>(50), false);
    read_options.column_predicates = {predicate};
    auto compound_predicate = AndBlockColumnPredicate::create_shared();
    compound_predicate->add_column_predicate(SingleColumnBlockPredicate::create_unique(predicate));
    read_options.col_id_to_predicates[0] = std::move(compound_predicate);

    EXPECT_FALSE(segment->can_apply_predicate_safely(0, *scan_schema, read_options, storage_type));
    OlapReaderStatistics scan_stats;
    read_options.stats = &scan_stats;
    RuntimeState runtime_state;
    read_options.runtime_state = &runtime_state;
    std::unique_ptr<RowwiseIterator> segment_iterator;
    ASSERT_TRUE(segment->new_iterator(scan_schema, read_options, &segment_iterator).ok());
    ASSERT_NE(segment_iterator, nullptr);

    Block block = scan_schema->create_read_block();
    ASSERT_TRUE(segment_iterator->next_batch(&block).ok());
    ASSERT_EQ(block.rows(), 1);
    ASSERT_EQ(block.columns(), 1);
    const auto* block_nullable =
            check_and_get_column<ColumnNullable>(*block.get_by_position(0).column);
    ASSERT_NE(block_nullable, nullptr);
    const auto& block_values = assert_cast<const ColumnInt64&>(block_nullable->get_nested_column());
    EXPECT_EQ(block_values.get_element(0), 100);
    EXPECT_EQ(scan_stats.raw_rows_read, static_cast<int64_t>(kRowCount));
    EXPECT_EQ(scan_stats.rows_stats_filtered, 0);
    EXPECT_EQ(scan_stats.rows_inverted_index_filtered, 0);
    EXPECT_EQ(scan_stats.rows_vec_cond_filtered, static_cast<int64_t>(kRowCount - 1));
}

void expect_all_page_zone_maps_result(
        const segment_v2::SegmentSharedPtr& segment, segment_v2::ColumnIterator* column_iterator,
        const std::shared_ptr<AndBlockColumnPredicate>& compound_predicate,
        ZoneMapFilterResult expected_result, OlapReaderStatistics* stats) {
    auto file_reader = segment->file_reader();
    segment_v2::ColumnIteratorOptions iterator_options;
    iterator_options.stats = stats;
    iterator_options.file_reader = file_reader.get();
    iterator_options.io_ctx.reader_type = ReaderType::READER_QUERY;
    ASSERT_TRUE(column_iterator->init(iterator_options).ok());
    size_t page_zone_map_count = 0;
    ASSERT_TRUE(column_iterator->get_page_zone_map_count(&page_zone_map_count).ok());
    ASSERT_GT(page_zone_map_count, 0);
    for (size_t page_idx = 0; page_idx < page_zone_map_count; ++page_idx) {
        segment_v2::RowRange page_rows;
        segment_v2::ZoneMap page_zone_map;
        ASSERT_TRUE(column_iterator->get_page_zone_map(page_idx, &page_rows, &page_zone_map).ok());
        EXPECT_EQ(compound_predicate->evaluate_zonemap_filter(page_zone_map), expected_result);
    }
}

void expect_segment_pruned_by_zone_map(const segment_v2::SegmentSharedPtr& segment,
                                       const TabletSchemaSPtr& reader_schema,
                                       ColumnId path_column_id, StorageReadOptions* read_options,
                                       const OlapReaderStatistics& stats, size_t expected_rows) {
    auto scan_schema = std::make_shared<ReadSchema>(
            project_columns_by_ordinal(reader_schema->columns(), {path_column_id}));
    std::unique_ptr<RowwiseIterator> segment_iterator;
    ASSERT_TRUE(segment->new_iterator(scan_schema, *read_options, &segment_iterator).ok());
    ASSERT_NE(segment_iterator, nullptr);
    EXPECT_EQ(stats.filtered_segment_number, 1);
    EXPECT_EQ(stats.rows_stats_filtered, static_cast<int64_t>(expected_rows));

    Block block = scan_schema->create_read_block();
    ASSERT_TRUE(segment_iterator->next_batch(&block).is<ErrorCode::END_OF_FILE>());
    EXPECT_EQ(block.rows(), 0);
}

TEST_F(IndexStorageVariantIoContextTest, WidenedVariantLeafPrunesThroughCastColumnReader) {
    VariantColumnSpec variant;
    variant.unique_id = kVariantUid;
    variant.name = "v";
    variant.max_subcolumns_count = 4;
    VariantPathSpec hot_path;
    hot_path.path = "hot";
    hot_path.type = FieldType::OLAP_FIELD_TYPE_INT;
    variant.predefined_paths = {std::move(hot_path)};

    constexpr size_t kRowCount = 32;
    std::vector<std::string> variant_rows(kRowCount, R"({"hot": 100})");
    const auto index_case =
            IndexStorageCaseBuilder("variant_int_to_bigint_cast_reader_zonemap")
                    .tablet_id(110065)
                    .variant_column(std::move(variant))
                    .rowset(0, IndexDataSourceSpec::inline_variant(std::move(variant_rows)))
                    .build();
    ASSERT_TRUE(create_tablet(index_case.tablet_options).ok());
    auto rowsets = write_rowsets(index_case.rowsets);
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();
    ASSERT_EQ(rowsets->size(), 1);

    auto beta_rowset = std::dynamic_pointer_cast<BetaRowset>(rowsets->front());
    ASSERT_NE(beta_rowset, nullptr);
    std::vector<segment_v2::SegmentSharedPtr> segments;
    ASSERT_TRUE(beta_rowset->load_segments(&segments).ok());
    ASSERT_EQ(segments.size(), 1);
    const auto& segment = segments.front();

    auto reader_schema = build_schema_with_variant_path_column(*tablet_schema(), kVariantUid, "hot",
                                                               FieldType::OLAP_FIELD_TYPE_BIGINT);
    ASSERT_NE(reader_schema, nullptr);
    const auto path_column_id = static_cast<ColumnId>(reader_schema->num_columns() - 1);
    const TabletColumn& requested_column = reader_schema->column(path_column_id);

    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    read_options.io_ctx.reader_type = ReaderType::READER_QUERY;

    segment_v2::ColumnIteratorUPtr column_iterator;
    ASSERT_TRUE(
            segment->new_column_iterator(requested_column, &column_iterator, &read_options).ok());
    const DataTypePtr storage_type = segment->get_data_type_of(requested_column, read_options);
    ASSERT_NE(dynamic_cast<segment_v2::CastColumnIterator*>(column_iterator.get()), nullptr);
    ASSERT_NE(storage_type, nullptr);
    EXPECT_EQ(storage_type->get_primitive_type(), PrimitiveType::TYPE_INT);
    EXPECT_EQ(requested_column.get_vec_type()->get_primitive_type(), PrimitiveType::TYPE_BIGINT);

    // Widening keeps the leaf zone map usable: the requested-typed envelope is [100, 100], so a
    // predicate on 0 prunes every page and the whole segment.
    auto eq_zero = create_comparison_predicate<PredicateType::EQ>(
            0, requested_column.name(), std::make_shared<DataTypeInt64>(),
            Field::create_field<TYPE_BIGINT>(0), false);
    auto compound_predicate = AndBlockColumnPredicate::create_shared();
    compound_predicate->add_column_predicate(SingleColumnBlockPredicate::create_unique(eq_zero));

    expect_all_page_zone_maps_result(segment, column_iterator.get(), compound_predicate,
                                     ZoneMapFilterResult::kNoMatch, &stats);
    ASSERT_FALSE(HasFatalFailure());

    read_options.column_predicates = {eq_zero};
    read_options.col_id_to_predicates[0] = compound_predicate;
    expect_segment_pruned_by_zone_map(segment, reader_schema, path_column_id, &read_options, stats,
                                      kRowCount);
}

TEST_F(IndexStorageVariantIoContextTest, NarrowedVariantLeafGivesUpZoneMapPruning) {
    VariantColumnSpec variant;
    variant.unique_id = kVariantUid;
    variant.name = "v";
    variant.max_subcolumns_count = 4;
    VariantPathSpec hot_path;
    hot_path.path = "hot";
    hot_path.type = FieldType::OLAP_FIELD_TYPE_BIGINT;
    variant.predefined_paths = {std::move(hot_path)};

    // The second value does not fit in INT. A narrowing cast turns it into NULL, so the storage
    // [min, max] cannot be converted into a sound requested-typed envelope.
    constexpr size_t kRowCount = 32;
    std::vector<std::string> variant_rows(kRowCount, R"({"hot": 2147483648})");
    variant_rows.front() = R"({"hot": 1})";
    const auto index_case =
            IndexStorageCaseBuilder("variant_bigint_to_int_cast_reader_zonemap")
                    .tablet_id(110065)
                    .variant_column(std::move(variant))
                    .rowset(0, IndexDataSourceSpec::inline_variant(std::move(variant_rows)))
                    .build();
    ASSERT_TRUE(create_tablet(index_case.tablet_options).ok());
    auto rowsets = write_rowsets(index_case.rowsets);
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();
    ASSERT_EQ(rowsets->size(), 1);

    auto beta_rowset = std::dynamic_pointer_cast<BetaRowset>(rowsets->front());
    ASSERT_NE(beta_rowset, nullptr);
    std::vector<segment_v2::SegmentSharedPtr> segments;
    ASSERT_TRUE(beta_rowset->load_segments(&segments).ok());
    ASSERT_EQ(segments.size(), 1);
    const auto& segment = segments.front();

    auto reader_schema = build_schema_with_variant_path_column(*tablet_schema(), kVariantUid, "hot",
                                                               FieldType::OLAP_FIELD_TYPE_INT);
    ASSERT_NE(reader_schema, nullptr);
    const auto path_column_id = static_cast<ColumnId>(reader_schema->num_columns() - 1);
    const TabletColumn& requested_column = reader_schema->column(path_column_id);

    OlapReaderStatistics stats;
    StorageReadOptions read_options(stats);
    read_options.io_ctx.reader_type = ReaderType::READER_QUERY;

    segment_v2::ColumnIteratorUPtr column_iterator;
    ASSERT_TRUE(
            segment->new_column_iterator(requested_column, &column_iterator, &read_options).ok());
    const DataTypePtr storage_type = segment->get_data_type_of(requested_column, read_options);
    // The data path still narrows row by row; only the zone map is given up.
    ASSERT_NE(dynamic_cast<segment_v2::CastColumnIterator*>(column_iterator.get()), nullptr);
    ASSERT_NE(storage_type, nullptr);
    EXPECT_EQ(storage_type->get_primitive_type(), PrimitiveType::TYPE_BIGINT);
    EXPECT_EQ(requested_column.get_vec_type()->get_primitive_type(), PrimitiveType::TYPE_INT);
    EXPECT_FALSE(segment_v2::CastColumnReader::can_cast_zone_map(storage_type,
                                                                 requested_column.get_vec_type()));

    auto file_reader = segment->file_reader();
    segment_v2::ColumnIteratorOptions iterator_options;
    iterator_options.stats = &stats;
    iterator_options.file_reader = file_reader.get();
    iterator_options.io_ctx.reader_type = ReaderType::READER_QUERY;
    ASSERT_TRUE(column_iterator->init(iterator_options).ok());
    size_t page_zone_map_count = 1;
    ASSERT_TRUE(column_iterator->get_page_zone_map_count(&page_zone_map_count).ok());
    // No sound target-typed envelope exists for narrowing, so CastColumnIterator exposes 0 page
    // zone maps and keeps every row for row-level evaluation.
    EXPECT_EQ(page_zone_map_count, 0);

    auto scan_schema = std::make_shared<ReadSchema>(
            project_columns_by_ordinal(reader_schema->columns(), {path_column_id}));
    auto scan_eq_zero = create_comparison_predicate<PredicateType::EQ>(
            0, requested_column.name(), std::make_shared<DataTypeInt32>(),
            Field::create_field<TYPE_INT>(0), false);
    auto scan_compound = AndBlockColumnPredicate::create_shared();
    scan_compound->add_column_predicate(SingleColumnBlockPredicate::create_unique(scan_eq_zero));
    read_options.column_predicates = {scan_eq_zero};
    read_options.col_id_to_predicates[0] = scan_compound;
    RuntimeState runtime_state;
    read_options.runtime_state = &runtime_state;
    std::unique_ptr<RowwiseIterator> segment_iterator;
    ASSERT_TRUE(segment->new_iterator(scan_schema, read_options, &segment_iterator).ok());
    ASSERT_NE(segment_iterator, nullptr);
    EXPECT_EQ(stats.filtered_segment_number, 0);
    EXPECT_EQ(stats.rows_stats_filtered, 0);
}

} // namespace
} // namespace doris::index_storage_test
