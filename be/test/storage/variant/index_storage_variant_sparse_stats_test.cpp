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

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "exec/common/variant_util.h"
#include "storage/variant/index_storage_variant_test_base.h"

namespace doris::index_storage_test {
namespace {

std::string sparse_filler_for_bucket(uint32_t bucket_num, uint32_t bucket,
                                     std::string_view prefix = "aa_filler_") {
    for (uint32_t candidate_id = 0; candidate_id < 10000; ++candidate_id) {
        std::string candidate =
                std::string(prefix) + std::to_string(bucket) + "_" + std::to_string(candidate_id);
        const StringRef path {candidate.data(), candidate.size()};
        if (variant_util::variant_binary_shard_of(path, bucket_num) == bucket) {
            return candidate;
        }
    }
    DORIS_CHECK(false) << "failed to find sparse filler for bucket " << bucket;
    return {};
}

std::string sparse_row_with_all_buckets_filled(uint32_t bucket_num) {
    std::string json = R"({"a":"hot-0")";
    for (uint32_t bucket = 0; bucket < bucket_num; ++bucket) {
        json += ",\"" + sparse_filler_for_bucket(bucket_num, bucket) +
                "\":" + std::to_string(bucket);
    }
    json += R"(,"b":"scalar-0","d":"dense-0"})";
    return json;
}

} // namespace

class IndexStorageVariantSparseStatsTest : public IndexStorageTestFixture {
protected:
    void run_sparse_stats_limit_boundary_case(int32_t sparse_stats_limit,
                                              size_t expected_sparse_stat_entries,
                                              bool expect_b_c_sparse_stat, int64_t tablet_id,
                                              int32_t sparse_hash_shard_count,
                                              bool external_segment_meta);
    void check_extracted_parent_with_sparse_child(int64_t tablet_id, int32_t stats_limit,
                                                  int32_t shard_count, bool external_segment_meta,
                                                  VariantSerializeTypePB serialize_type);
};

TEST_F(IndexStorageVariantSparseStatsTest, VariantCompactionSchemaTopNRecordsSparseOverflowPaths) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 1;
    variant.max_sparse_column_statistics_size = 2;

    IndexTabletOptions options;
    options.tablet_id = 110045;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    IndexRowsetSpec rowset0;
    rowset0.version = 0;
    rowset0.batches.push_back(IndexBatch::single_variant(
            {R"({"hot": "h0", "warm": "w0", "rare0": "r0"})",
             R"({"hot": "h1", "warm": "w1", "rare1": "r1"})", R"({"hot": "h2", "rare2": "r2"})"},
            0));
    IndexRowsetSpec rowset1;
    rowset1.version = 1;
    rowset1.batches.push_back(IndexBatch::single_variant(
            {R"({"hot": "h3", "warm": "w3", "rare3": "r3"})", R"({"hot": "h4", "rare4": "r4"})"},
            100));

    auto rowsets = write_rowsets({rowset0, rowset1});
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();

    auto compaction_schema = std::make_shared<TabletSchema>(*tablet_schema());
    VariantCompactionPathsMap compaction_paths;
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            rowsets.value(), compaction_schema, compaction_paths);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto* path_set_info = compaction_paths.contains(2) ? &compaction_paths.at(2) : nullptr;
    ASSERT_NE(path_set_info, nullptr);
    EXPECT_TRUE(path_set_info->sub_path_set.contains(StringRef("hot")));
    EXPECT_FALSE(path_set_info->sub_path_set.contains(StringRef("warm")));
    EXPECT_TRUE(path_set_info->sparse_path_set.contains(StringRef("warm")));
    EXPECT_TRUE(path_set_info->sparse_path_set.contains(StringRef("rare0")));
}

TEST_F(IndexStorageVariantSparseStatsTest, VariantSparseStatsLimitIsPreservedAfterCompaction) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 1;
    variant.max_sparse_column_statistics_size = 2;

    IndexTabletOptions options;
    options.tablet_id = 110046;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    IndexRowsetSpec rowset0;
    rowset0.version = 0;
    rowset0.batches.push_back(IndexBatch::single_variant(
            {R"({"hot": "h0", "warm": "w0", "rare0": "r0"})",
             R"({"hot": "h1", "warm": "w1", "rare1": "r1"})", R"({"hot": "h2", "rare2": "r2"})"},
            0));
    IndexRowsetSpec rowset1;
    rowset1.version = 1;
    rowset1.batches.push_back(IndexBatch::single_variant(
            {R"({"hot": "h3", "warm": "w3", "rare3": "r3"})", R"({"hot": "h4", "rare4": "r4"})"},
            100));

    auto rowsets = write_rowsets({rowset0, rowset1});
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();

    auto compacted = compact_rowsets(IndexCompactionKind::CUMULATIVE, rowsets.value());
    ASSERT_TRUE(compacted.has_value()) << compacted.error();
    ASSERT_NE(compacted.value(), nullptr);
    ASSERT_EQ(compacted.value()->num_rows(), 5);

    auto probe = probe_rowset(compacted.value());
    ASSERT_TRUE(probe.has_value()) << probe.error();
    EXPECT_TRUE(has_variant_layout(probe.value(), 2, "hot"));
    EXPECT_FALSE(has_variant_layout(probe.value(), 2, "warm"));
    EXPECT_TRUE(has_sparse_path_stat(probe.value(), "warm"));
    EXPECT_LE(sparse_stat_entry_count(probe.value()), 2);
}

TEST_F(IndexStorageVariantSparseStatsTest, VariantSparseStatsLimitOneIsPreservedAfterCompaction) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 1;
    variant.max_sparse_column_statistics_size = 1;

    IndexTabletOptions options;
    options.tablet_id = 110051;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    IndexRowsetSpec rowset0;
    rowset0.version = 0;
    rowset0.batches.push_back(IndexBatch::single_variant(
            {R"({"hot": "h0", "warm": "w0", "rare0": "r0"})",
             R"({"hot": "h1", "warm": "w1", "rare1": "r1"})", R"({"hot": "h2", "rare2": "r2"})"},
            0));
    IndexRowsetSpec rowset1;
    rowset1.version = 1;
    rowset1.batches.push_back(IndexBatch::single_variant(
            {R"({"hot": "h3", "warm": "w3", "rare3": "r3"})", R"({"hot": "h4", "rare4": "r4"})"},
            100));

    auto rowsets = write_rowsets({rowset0, rowset1});
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();

    auto compacted = compact_rowsets(IndexCompactionKind::CUMULATIVE, rowsets.value());
    ASSERT_TRUE(compacted.has_value()) << compacted.error();
    ASSERT_NE(compacted.value(), nullptr);
    ASSERT_EQ(compacted.value()->num_rows(), 5);

    auto probe = probe_rowset(compacted.value());
    ASSERT_TRUE(probe.has_value()) << probe.error();
    EXPECT_TRUE(has_variant_layout(probe.value(), 2, "hot"));
    EXPECT_LE(sparse_stat_entry_count(probe.value()), 1);
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity) -- GTest macros inflate the matrix.
void IndexStorageVariantSparseStatsTest::run_sparse_stats_limit_boundary_case(
        int32_t sparse_stats_limit, size_t expected_sparse_stat_entries,
        bool expect_b_c_sparse_stat, int64_t tablet_id, int32_t sparse_hash_shard_count,
        bool external_segment_meta) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 1;
    variant.max_sparse_column_statistics_size = sparse_stats_limit;
    variant.sparse_hash_shard_count = sparse_hash_shard_count;

    IndexTabletOptions options;
    options.tablet_id = tablet_id;
    options.external_segment_meta = external_segment_meta;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    const bool force_truncation_in_all_shards =
            sparse_hash_shard_count > 1 && sparse_stats_limit == 1;
    IndexRowsetSpec rowset0;
    rowset0.version = 0;
    rowset0.batches.push_back(IndexBatch::single_variant(
            {force_truncation_in_all_shards
                     ? sparse_row_with_all_buckets_filled(sparse_hash_shard_count)
                     : R"({"a": "hot-0", "b": "scalar-0", "d": "dense-0"})",
             R"({"a": "hot-1", "b": "scalar-1", "d": "dense-1"})",
             R"({"a": "hot-2", "b": "scalar-2", "d": "dense-2"})"},
            0));

    IndexRowsetSpec rowset1;
    rowset1.version = 1;
    rowset1.batches.push_back(
            IndexBatch::single_variant({R"({"a": "hot-3", "b": "scalar-3", "d": "dense-3"})",
                                        R"({"a": "hot-4", "b": {"c": "child-0"}})"},
                                       100));

    auto rowsets = write_rowsets({rowset0, rowset1});
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();

    auto compacted = compact_rowsets(IndexCompactionKind::CUMULATIVE, rowsets.value());
    ASSERT_TRUE(compacted.has_value()) << compacted.error();
    ASSERT_NE(compacted.value(), nullptr);
    ASSERT_EQ(compacted.value()->num_rows(), 5);

    auto reloaded = reload_rowsets({compacted.value()});
    ASSERT_TRUE(reloaded.has_value()) << reloaded.error();

    auto v2_schema = build_schema_with_variant_path_column(*tablet_schema(), 2, "v.b.c",
                                                           FieldType::OLAP_FIELD_TYPE_VARIANT);
    ASSERT_NE(v2_schema, nullptr);
    v2_schema = build_schema_with_variant_path_column(*v2_schema, 2, "v.b.missing",
                                                      FieldType::OLAP_FIELD_TYPE_VARIANT);
    ASSERT_NE(v2_schema, nullptr);
    v2_schema = build_schema_with_variant_path_column(*v2_schema, 2, "v.a",
                                                      FieldType::OLAP_FIELD_TYPE_VARIANT);
    ASSERT_NE(v2_schema, nullptr);

    auto readable = inject_reader_schema_for_rowsets(reloaded.value(), std::move(v2_schema));
    ASSERT_TRUE(readable.has_value()) << readable.error();

    auto probe = probe_rowset(readable->front());
    ASSERT_TRUE(probe.has_value()) << probe.error();
    EXPECT_TRUE(has_variant_layout(probe.value(), 2, "a"));
    EXPECT_EQ(has_sparse_path_stat(probe.value(), "b"), !force_truncation_in_all_shards);
    EXPECT_EQ(has_sparse_path_stat(probe.value(), "b.c"), expect_b_c_sparse_stat);
    EXPECT_EQ(sparse_stat_entry_count(probe.value()), expected_sparse_stat_entries);

    const int32_t child_column_id = column_id_by_path("v.b.c");
    ASSERT_GE(child_column_id, 0) << dump_schema_paths(*tablet_schema());
    const int32_t missing_column_id = column_id_by_path("v.b.missing");
    ASSERT_GE(missing_column_id, 0) << dump_schema_paths(*tablet_schema());

    auto read_path = [&](int32_t column_id) {
        IndexReadOptions read_options;
        read_options.need_ordered_result = true;
        read_options.return_columns = {0, static_cast<uint32_t>(column_id)};
        read_options.collect_variant_values = true;
        return read_rowsets(readable.value(), std::move(read_options));
    };

    // When b.c is recorded, all three sparse paths in this fixture are counted.
    const bool stats_complete = expect_b_c_sparse_stat;
    const int32_t leaf_column_id = column_id_by_path("v.a");
    ASSERT_GE(leaf_column_id, 0) << dump_schema_paths(*tablet_schema());
    auto leaf = read_path(leaf_column_id);
    ASSERT_TRUE(leaf.has_value()) << leaf.error();
    ASSERT_EQ(leaf->rows_read, 5);
    ASSERT_TRUE(leaf->variant_values_by_uid.contains(-1));
    EXPECT_EQ(canonical_variant_values(leaf->variant_values_by_uid.at(-1)),
              canonical_variant_values(
                      {R"("hot-0")", R"("hot-1")", R"("hot-2")", R"("hot-3")", R"("hot-4")"}));
    if (stats_complete) {
        EXPECT_GT(leaf->stats.variant_subtree_leaf_iter_count, 0);
    } else {
        EXPECT_GT(leaf->stats.variant_subtree_hierarchical_iter_count, 0);
    }

    const auto expected_child_values = canonical_variant_values(
            {std::nullopt, std::nullopt, std::nullopt, std::nullopt, R"("child-0")"});
    const auto expected_missing_values = canonical_variant_values(
            {std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt});
    auto child = read_path(child_column_id);
    ASSERT_TRUE(child.has_value()) << child.error();
    ASSERT_EQ(child->rows_read, 5);
    EXPECT_TRUE(child->variant_v2_output_uids.contains(-1));
    ASSERT_TRUE(child->variant_values_by_uid.contains(-1));
    const auto& child_values = child->variant_values_by_uid.at(-1);
    ASSERT_EQ(child_values.size(), 5);
    EXPECT_EQ(canonical_variant_values(child_values), expected_child_values)
            << describe_optional_string_values(child_values);
    if (stats_complete) {
        EXPECT_GT(child->stats.variant_subtree_sparse_iter_count, 0);
    } else {
        EXPECT_GT(child->stats.variant_subtree_hierarchical_iter_count, 0);
    }

    auto missing = read_path(missing_column_id);
    ASSERT_TRUE(missing.has_value()) << missing.error();
    ASSERT_EQ(missing->rows_read, 5);
    EXPECT_TRUE(missing->variant_v2_output_uids.contains(-1));
    ASSERT_TRUE(missing->variant_values_by_uid.contains(-1));
    const auto& missing_values = missing->variant_values_by_uid.at(-1);
    ASSERT_EQ(missing_values.size(), 5);
    EXPECT_EQ(canonical_variant_values(missing_values), expected_missing_values)
            << describe_optional_string_values(missing_values);
    if (stats_complete) {
        EXPECT_GT(missing->stats.variant_subtree_default_iter_count, 0);
    } else {
        EXPECT_GT(missing->stats.variant_subtree_hierarchical_iter_count, 0);
    }
}

TEST_F(IndexStorageVariantSparseStatsTest,
       SparseStatsBeforeLimitReadsRecordedExactChildAndMissingChildNull) {
    run_sparse_stats_limit_boundary_case(/*sparse_stats_limit=*/4,
                                         /*expected_sparse_stat_entries=*/3,
                                         /*expect_b_c_sparse_stat=*/true, 110055,
                                         /*sparse_hash_shard_count=*/0,
                                         /*external_segment_meta=*/true);
}

TEST_F(IndexStorageVariantSparseStatsTest,
       SparseStatsAtLimitReadsRecordedExactChildAndMissingChildNull) {
    run_sparse_stats_limit_boundary_case(/*sparse_stats_limit=*/3,
                                         /*expected_sparse_stat_entries=*/3,
                                         /*expect_b_c_sparse_stat=*/true, 110056,
                                         /*sparse_hash_shard_count=*/1,
                                         /*external_segment_meta=*/true);
}

TEST_F(IndexStorageVariantSparseStatsTest,
       SparseStatsAfterLimitTruncationReadsUnrecordedExactChildAndMissingChildNull) {
    run_sparse_stats_limit_boundary_case(/*sparse_stats_limit=*/2,
                                         /*expected_sparse_stat_entries=*/2,
                                         /*expect_b_c_sparse_stat=*/false, 110057,
                                         /*sparse_hash_shard_count=*/0,
                                         /*external_segment_meta=*/true);
}

TEST_F(IndexStorageVariantSparseStatsTest,
       V3FormatShardNReadsExactLeafAfterPerShardStatsTruncation) {
    run_sparse_stats_limit_boundary_case(/*sparse_stats_limit=*/1,
                                         /*expected_sparse_stat_entries=*/3,
                                         /*expect_b_c_sparse_stat=*/false, 110061,
                                         /*sparse_hash_shard_count=*/3,
                                         /*external_segment_meta=*/true);
}

TEST_F(IndexStorageVariantSparseStatsTest,
       V2FormatShardZeroReadsSparseBeforeStatsLimitAndDefaultFill) {
    run_sparse_stats_limit_boundary_case(/*sparse_stats_limit=*/4,
                                         /*expected_sparse_stat_entries=*/3,
                                         /*expect_b_c_sparse_stat=*/true, 110058,
                                         /*sparse_hash_shard_count=*/0,
                                         /*external_segment_meta=*/false);
}

TEST_F(IndexStorageVariantSparseStatsTest, V2FormatShardOneReadsSparseAtStatsLimitAndMissingPath) {
    run_sparse_stats_limit_boundary_case(/*sparse_stats_limit=*/3,
                                         /*expected_sparse_stat_entries=*/3,
                                         /*expect_b_c_sparse_stat=*/true, 110059,
                                         /*sparse_hash_shard_count=*/1,
                                         /*external_segment_meta=*/false);
}

TEST_F(IndexStorageVariantSparseStatsTest, V2FormatShardNReadsExactLeafAfterStatsTruncation) {
    run_sparse_stats_limit_boundary_case(/*sparse_stats_limit=*/1,
                                         /*expected_sparse_stat_entries=*/3,
                                         /*expect_b_c_sparse_stat=*/false, 110060,
                                         /*sparse_hash_shard_count=*/3,
                                         /*external_segment_meta=*/false);
}

TEST_F(IndexStorageVariantSparseStatsTest,
       ExactSparsePathReadsHiddenChildAfterSparseStatsLimitTruncated) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 1;
    variant.max_sparse_column_statistics_size = 2;

    IndexTabletOptions options;
    options.tablet_id = 110028;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    IndexRowsetSpec rowset0;
    rowset0.version = 0;
    rowset0.batches.push_back(
            IndexBatch::single_variant({R"({"a": "hot-0", "b": "scalar-0", "d": "dense-0"})",
                                        R"({"a": "hot-1", "b": "scalar-1", "d": "dense-1"})",
                                        R"({"a": "hot-2", "b": "scalar-2", "d": "dense-2"})"},
                                       0));

    IndexRowsetSpec rowset1;
    rowset1.version = 1;
    rowset1.batches.push_back(
            IndexBatch::single_variant({R"({"a": "hot-3", "b": "scalar-3", "d": "dense-3"})",
                                        R"({"a": "hot-4", "b": {"c": "child-0"}})"},
                                       100));

    auto rowsets = write_rowsets({rowset0, rowset1});
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();

    auto compacted = compact_rowsets(IndexCompactionKind::CUMULATIVE, rowsets.value());
    ASSERT_TRUE(compacted.has_value()) << compacted.error();
    ASSERT_NE(compacted.value(), nullptr);
    ASSERT_EQ(compacted.value()->num_rows(), 5);

    auto reloaded = reload_rowsets({compacted.value()});
    ASSERT_TRUE(reloaded.has_value()) << reloaded.error();

    auto read_schema = build_schema_with_variant_path_column(*tablet_schema(), 2, "b",
                                                             FieldType::OLAP_FIELD_TYPE_VARIANT);
    ASSERT_NE(read_schema, nullptr);
    auto readable_compacted =
            inject_reader_schema_for_rowsets(reloaded.value(), std::move(read_schema));
    ASSERT_TRUE(readable_compacted.has_value()) << readable_compacted.error();

    auto compacted_probe = probe_rowset(readable_compacted->front());
    ASSERT_TRUE(compacted_probe.has_value()) << compacted_probe.error();
    ASSERT_TRUE(has_variant_layout(compacted_probe.value(), 2, "a"));
    ASSERT_TRUE(has_sparse_path_stat(compacted_probe.value(), "b"));
    ASSERT_FALSE(has_sparse_path_stat(compacted_probe.value(), "b.c"));

    const int32_t b_column_id = column_id_by_path("v.b");
    ASSERT_GE(b_column_id, 0) << dump_schema_paths(*tablet_schema());
    const auto& b_column = tablet_schema()->column(b_column_id);
    ASSERT_TRUE(b_column.is_variant_type());

    IndexReadOptions read_options;
    read_options.need_ordered_result = true;
    read_options.return_columns = {0, static_cast<uint32_t>(b_column_id)};
    read_options.collect_variant_values = true;
    auto read_result = read_rowsets(readable_compacted.value(), read_options);
    ASSERT_TRUE(read_result.has_value()) << read_result.error();
    ASSERT_EQ(read_result->rows_read, 5);
    ASSERT_TRUE(read_result->variant_values_by_uid.contains(b_column.unique_id()));

    const auto& b_values = read_result->variant_values_by_uid.at(b_column.unique_id());
    const auto expected =
            canonical_variant_values({R"("scalar-0")", R"("scalar-1")", R"("scalar-2")",
                                      R"("scalar-3")", R"({"c":"child-0"})"});
    EXPECT_EQ(canonical_variant_values(b_values), expected)
            << describe_optional_string_values(b_values);
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity) -- GTest assertions expand to branches.
void IndexStorageVariantSparseStatsTest::check_extracted_parent_with_sparse_child(
        int64_t tablet_id, int32_t stats_limit, int32_t shard_count, bool external_segment_meta,
        VariantSerializeTypePB serialize_type) {
    VariantColumnSpec variant;
    variant.max_subcolumns_count = 1;
    variant.max_sparse_column_statistics_size = stats_limit;
    variant.sparse_hash_shard_count = shard_count;
    variant.serialize_type = serialize_type;

    IndexTabletOptions options;
    options.tablet_id = tablet_id;
    options.external_segment_meta = external_segment_meta;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    // With a cap of one, put the filler in the child's shard so a.child is unrecorded.
    // With a cap of two, put it in another shard so only the merged count reaches the cap.
    std::string filler = "b";
    if (shard_count > 1) {
        const auto child_bucket =
                variant_util::variant_binary_shard_of(StringRef("a.child", 7), shard_count);
        const auto filler_bucket =
                stats_limit == 1 ? child_bucket : (child_bucket + 1) % shard_count;
        filler = sparse_filler_for_bucket(shard_count, filler_bucket);
    }
    const std::string first_row = R"({"a":1,")" + filler + R"(":10})";
    IndexRowsetSpec rowset;
    rowset.version = 0;
    rowset.batches.push_back(
            IndexBatch::single_variant({first_row, R"({"a":2})", R"({"a":{"child":30}})"}, 0));
    auto rowsets = write_rowsets({rowset});
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();
    auto reloaded = reload_rowsets(rowsets.value());
    ASSERT_TRUE(reloaded.has_value()) << reloaded.error();

    auto probe = probe_rowset(reloaded->front());
    ASSERT_TRUE(probe.has_value()) << probe.error();
    ASSERT_TRUE(has_variant_layout(probe.value(), 2, "a"));
    ASSERT_FALSE(has_variant_layout(probe.value(), 2, "a.child"));
    ASSERT_FALSE(has_sparse_path_stat(probe.value(), "a"));
    ASSERT_TRUE(has_sparse_path_stat(probe.value(), filler));
    ASSERT_EQ(has_sparse_path_stat(probe.value(), "a.child"), stats_limit > 1);

    auto read_schema = build_schema_with_variant_path_column(*tablet_schema(), 2, "v.a",
                                                             FieldType::OLAP_FIELD_TYPE_VARIANT);
    ASSERT_NE(read_schema, nullptr);
    read_schema = build_schema_with_variant_path_column(*read_schema, 2, "v.a.child",
                                                        FieldType::OLAP_FIELD_TYPE_VARIANT);
    ASSERT_NE(read_schema, nullptr);
    auto readable = inject_reader_schema_for_rowsets(reloaded.value(), std::move(read_schema));
    ASSERT_TRUE(readable.has_value()) << readable.error();

    const auto check_path = [&](const std::string& path,
                                const std::vector<std::optional<std::string>>& expected) {
        SCOPED_TRACE(path);
        const int32_t column_id = column_id_by_path(path);
        ASSERT_GE(column_id, 0) << dump_schema_paths(*tablet_schema());
        IndexReadOptions read_options;
        read_options.need_ordered_result = true;
        read_options.return_columns = {0, static_cast<uint32_t>(column_id)};
        read_options.collect_variant_values = true;
        auto result = read_rowsets(readable.value(), std::move(read_options));
        ASSERT_TRUE(result.has_value()) << result.error();
        ASSERT_EQ(result->rows_read, static_cast<int64_t>(expected.size()));
        const int32_t uid = tablet_schema()->column(column_id).unique_id();
        ASSERT_TRUE(result->variant_values_by_uid.contains(uid));
        EXPECT_EQ(canonical_variant_values(result->variant_values_by_uid.at(uid)),
                  canonical_variant_values(expected));
        if (path == "v.a.child" && stats_limit > 1) {
            EXPECT_GT(result->stats.variant_subtree_sparse_iter_count, 0);
        }
    };
    ASSERT_NO_FATAL_FAILURE(check_path("v.a.child", {std::nullopt, std::nullopt, "30"}));
    ASSERT_NO_FATAL_FAILURE(check_path("v.a", {"1", "2", R"({"child":30})"}));
}

TEST_F(IndexStorageVariantSparseStatsTest,
       ExtractedParentReadsUnrecordedChildInSingleSparseColumn) {
    ASSERT_NO_FATAL_FAILURE(check_extracted_parent_with_sparse_child(
            110071, 1, 0, false, VariantSerializeTypePB::VARIANT_SERIALIZE_V1));
}

TEST_F(IndexStorageVariantSparseStatsTest,
       ExtractedParentReadsUnrecordedChildInShardedSparseColumn) {
    ASSERT_NO_FATAL_FAILURE(check_extracted_parent_with_sparse_child(
            110072, 1, 3, true, VariantSerializeTypePB::VARIANT_SERIALIZE_V2));
}

TEST_F(IndexStorageVariantSparseStatsTest, CombinedSparseStatsDoNotCapIndividualShards) {
    ASSERT_NO_FATAL_FAILURE(check_extracted_parent_with_sparse_child(
            110073, 2, 3, true, VariantSerializeTypePB::VARIANT_SERIALIZE_V2));
}

TEST_F(IndexStorageVariantSparseStatsTest, SubtreeSkipsUnrelatedCompleteSparseShard) {
    constexpr uint32_t shard_count = 3;
    const uint32_t child_bucket =
            variant_util::variant_binary_shard_of(StringRef("a.child", 7), shard_count);
    const std::string filler = sparse_filler_for_bucket(shard_count, child_bucket);
    const std::string unrelated =
            sparse_filler_for_bucket(shard_count, (child_bucket + 1) % shard_count);
    const std::string known_child =
            sparse_filler_for_bucket(shard_count, (child_bucket + 2) % shard_count, "a.known_");
    const std::string known_key = known_child.substr(2);
    const std::string unrelated_value(4096, 'x');

    VariantColumnSpec variant;
    variant.max_subcolumns_count = 1;
    variant.max_sparse_column_statistics_size = 1;
    variant.sparse_hash_shard_count = shard_count;

    IndexTabletOptions options;
    options.tablet_id = 110074;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    const std::string first_row =
            R"({"a":1,")" + filler + R"(":10,")" + unrelated + R"(":")" + unrelated_value + R"("})";
    IndexRowsetSpec rowset;
    rowset.version = 0;
    const std::string last_row = R"({"a":{"child":30,")" + known_key + R"(":40}})";
    rowset.batches.push_back(IndexBatch::single_variant({first_row, R"({"a":2})", last_row}, 0));
    auto rowsets = write_rowsets({rowset});
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();
    auto reloaded = reload_rowsets(rowsets.value());
    ASSERT_TRUE(reloaded.has_value()) << reloaded.error();

    auto probe = probe_rowset(reloaded->front());
    ASSERT_TRUE(probe.has_value()) << probe.error();
    ASSERT_TRUE(has_variant_layout(probe.value(), 2, "a"));
    ASSERT_FALSE(has_variant_layout(probe.value(), 2, "a.child"));
    ASSERT_TRUE(has_sparse_path_stat(probe.value(), filler));
    ASSERT_TRUE(has_sparse_path_stat(probe.value(), unrelated));
    ASSERT_TRUE(has_sparse_path_stat(probe.value(), known_child));
    ASSERT_FALSE(has_variant_layout(probe.value(), 2, known_child));
    ASSERT_FALSE(has_sparse_path_stat(probe.value(), "a.child"));

    auto read_schema = build_schema_with_variant_path_column(*tablet_schema(), 2, "v.a",
                                                             FieldType::OLAP_FIELD_TYPE_VARIANT);
    ASSERT_NE(read_schema, nullptr);
    const std::string exact_path = "v." + known_child;
    read_schema = build_schema_with_variant_path_column(*read_schema, 2, exact_path,
                                                        FieldType::OLAP_FIELD_TYPE_VARIANT);
    ASSERT_NE(read_schema, nullptr);
    auto readable = inject_reader_schema_for_rowsets(reloaded.value(), std::move(read_schema));
    ASSERT_TRUE(readable.has_value()) << readable.error();

    const int32_t column_id = column_id_by_path("v.a");
    ASSERT_GE(column_id, 0) << dump_schema_paths(*tablet_schema());
    const int32_t uid = tablet_schema()->column(column_id).unique_id();
    IndexReadOptions read_options;
    read_options.need_ordered_result = true;
    read_options.return_columns = {0, static_cast<uint32_t>(column_id)};
    read_options.collect_variant_values = true;
    auto result = read_rowsets(readable.value(), read_options);
    ASSERT_TRUE(result.has_value()) << result.error();
    ASSERT_EQ(result->rows_read, 3);
    ASSERT_TRUE(result->variant_values_by_uid.contains(uid));
    EXPECT_EQ(canonical_variant_values(result->variant_values_by_uid.at(uid)),
              canonical_variant_values({"1", "2", R"({"child":30,")" + known_key + R"(":40})"}));
    EXPECT_GT(result->stats.variant_subtree_hierarchical_iter_count, 0);
    // Read the unrecorded child and the known child from their respective shards. The
    // unrelated string alone is larger than all the bytes needed for those children.
    EXPECT_GT(result->stats.variant_scan_sparse_column_bytes, 0);
    EXPECT_LT(result->stats.variant_scan_sparse_column_bytes, unrelated_value.size());

    // Project the same key directly. Its complete shard must be selected even without a prefix hit.
    const int32_t exact_id = column_id_by_path(exact_path);
    ASSERT_GE(exact_id, 0);
    read_options.return_columns = {0, static_cast<uint32_t>(exact_id)};
    auto exact = read_rowsets(readable.value(), std::move(read_options));
    ASSERT_TRUE(exact.has_value()) << exact.error();
    const int32_t exact_uid = tablet_schema()->column(exact_id).unique_id();
    ASSERT_TRUE(exact->variant_values_by_uid.contains(exact_uid));
    EXPECT_EQ(canonical_variant_values(exact->variant_values_by_uid.at(exact_uid)),
              canonical_variant_values({std::nullopt, std::nullopt, "40"}));
}

} // namespace doris::index_storage_test
