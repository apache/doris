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

#include <algorithm>
#include <string>
#include <vector>

#include "common/exception.h"
#include "cpp/sync_point.h"
#include "exec/common/variant_util.h"
#include "io/fs/local_file_system.h"
#include "storage/olap_define.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/segment/segment_loader.h"
#include "storage/tablet/tablet.h"
#include "storage/variant/index_storage_variant_test_base.h"
#include "util/defer_op.h"

namespace doris::index_storage_test {

class IndexStorageVariantCompactionSchemaTest : public IndexStorageTestFixture {
protected:
    Status write_desc_rowsets(std::vector<RowsetSharedPtr>& rowsets, int64_t tablet_id = 110055);
};

Status IndexStorageVariantCompactionSchemaTest::write_desc_rowsets(
        std::vector<RowsetSharedPtr>& rowsets, int64_t tablet_id) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 0;
    IndexTabletOptions options;
    options.tablet_id = tablet_id;
    options.external_segment_meta = true;
    options.variant_columns = {std::move(variant)};
    RETURN_IF_ERROR(create_tablet(options));

    const std::vector<std::string> documents {R"({"existing":1})", R"({"extra":2})"};
    for (size_t i = 0; i < documents.size(); ++i) {
        IndexRowsetSpec spec;
        spec.version = i;
        spec.batches.push_back(IndexBatch::single_variant({documents[i]}, 0));
        auto rowset = write_rowset(spec);
        if (!rowset.has_value()) {
            return std::move(rowset).error();
        }
        rowsets.push_back(std::move(rowset).value());
    }
    return Status::OK();
}

TEST_F(IndexStorageVariantCompactionSchemaTest, DescReadsOnlyTheCapturedRowsets) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_rowsets(rowsets);
    ASSERT_TRUE(status.ok()) << status;
    auto describe = [&](const std::vector<RowsetSharedPtr>& snapshot) {
        return variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
                snapshot, tablet_schema());
    };

    const std::vector<RowsetSharedPtr> original {rowsets.front()};
    auto first = describe(original);
    ASSERT_TRUE(first.has_value()) << first.error();
    EXPECT_TRUE(schema_has_extracted_variant_path(*first.value(), 2, "existing"));
    EXPECT_FALSE(schema_has_extracted_variant_path(*first.value(), 2, "extra"));

    auto updated = describe(rowsets);
    ASSERT_TRUE(updated.has_value()) << updated.error();
    EXPECT_TRUE(schema_has_extracted_variant_path(*updated.value(), 2, "existing"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*updated.value(), 2, "extra"));
    auto previous = describe(original);
    ASSERT_TRUE(previous.has_value()) << previous.error();
    EXPECT_FALSE(schema_has_extracted_variant_path(*previous.value(), 2, "extra"));
}

TEST_F(IndexStorageVariantCompactionSchemaTest, DescUsesNewerCapturedRowsetSchema) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_rowsets(rowsets);
    ASSERT_TRUE(status.ok()) << status;

    TabletSchemaPB cached_schema_pb;
    tablet_schema()->to_schema_pb(&cached_schema_pb);
    ASSERT_EQ(2, cached_schema_pb.column_size());
    cached_schema_pb.mutable_column()->RemoveLast();
    auto cached_schema = std::make_shared<TabletSchema>();
    cached_schema->init_from_pb(cached_schema_pb);

    for (const auto& rowset : rowsets) {
        rowset->tablet_schema()->set_schema_version(cached_schema->schema_version() + 1);
    }

    auto schema = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, cached_schema);
    ASSERT_TRUE(schema.has_value()) << schema.error();
    EXPECT_TRUE(schema_has_extracted_variant_path(*schema.value(), 2, "existing"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*schema.value(), 2, "extra"));

    // A newer cached schema can already know that the root was dropped.
    cached_schema->set_schema_version(schema.value()->schema_version() + 1);
    auto dropped = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, cached_schema);
    ASSERT_TRUE(dropped.has_value()) << dropped.error();
    EXPECT_FALSE(schema_has_extracted_variant_path(*dropped.value(), 2, "existing"));
}

TEST_F(IndexStorageVariantCompactionSchemaTest, DescFailsOnUnreadableExternalMetadata) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_rowsets(rowsets, 110056);
    ASSERT_TRUE(status.ok()) << status;

    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "VariantCompactionUtil::calculate_variant_extended_schema.external_meta_status",
            [&](auto&& args) {
                if (try_any_cast<Rowset*>(args[1]) == rowsets.back().get()) {
                    *try_any_cast<Status*>(args[0]) = Status::IOError("DESC metadata read failed");
                }
            },
            &guard);
    {
        sync->enable_processing();
        Defer cleanup {[&] { sync->disable_processing(); }};
        auto result = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
                rowsets, tablet_schema());
        ASSERT_FALSE(result.has_value()) << "DESC returned a partial schema";
        EXPECT_TRUE(result.error().is<ErrorCode::IO_ERROR>()) << result.error();
    }
    auto recovered = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, tablet_schema());
    ASSERT_TRUE(recovered.has_value()) << recovered.error();
    EXPECT_TRUE(schema_has_extracted_variant_path(*recovered.value(), 2, "existing"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*recovered.value(), 2, "extra"));
}

TEST_F(IndexStorageVariantCompactionSchemaTest, DescFailsWhenVariantRootMetadataObjectIsMissing) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_rowsets(rowsets, 110057);
    ASSERT_TRUE(status.ok()) << status;

    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "ExternalColMetaUtil::read_col_meta:read_status",
            [](auto&& args) {
                *try_any_cast<Status*>(args[0]) = Status::NotFound("metadata object missing");
            },
            &guard);
    {
        sync->enable_processing();
        Defer cleanup {[&] { sync->disable_processing(); }};
        auto result = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
                rowsets, tablet_schema());
        ASSERT_FALSE(result.has_value()) << "DESC returned a schema without the Variant root";
        EXPECT_TRUE(result.error().is<ErrorCode::IO_ERROR>()) << result.error();
        EXPECT_NE(result.error().to_string().find("metadata object missing"), std::string::npos);
    }
    auto recovered = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, tablet_schema());
    ASSERT_TRUE(recovered.has_value()) << recovered.error();
    EXPECT_TRUE(schema_has_extracted_variant_path(*recovered.value(), 2, "existing"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*recovered.value(), 2, "extra"));
}

TEST_F(IndexStorageVariantCompactionSchemaTest, DescHandlesMetadataAllocationException) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_rowsets(rowsets);
    ASSERT_TRUE(status.ok()) << status;

    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "VariantCompactionUtil::calculate_variant_extended_schema.external_meta_status",
            [&](auto&& args) {
                if (try_any_cast<Rowset*>(args[1]) == rowsets.back().get()) {
                    throw Exception(ErrorCode::MEM_ALLOC_FAILED, "DESC metadata allocation");
                }
            },
            &guard);
    sync->enable_processing();
    Defer cleanup {[&] { sync->disable_processing(); }};

    auto result = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, tablet_schema());
    ASSERT_FALSE(result.has_value());
    EXPECT_TRUE(result.error().is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << result.error();
}

TEST_F(IndexStorageVariantCompactionSchemaTest, DescFailsWhenSegmentCannotBeOpened) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_rowsets(rowsets);
    ASSERT_TRUE(status.ok()) << status;
    const auto& rowset = rowsets.back();
    SegmentLoader::instance()->erase_segments(*rowset->rowset_meta());
    const auto path = local_segment_path(rowset->tablet_path(), rowset->rowset_id().to_string(),
                                         rowset->segment(0).id());
    const auto deleted = io::global_local_filesystem()->delete_file(path);
    ASSERT_TRUE(deleted.ok()) << deleted;

    auto result = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, tablet_schema());
    ASSERT_FALSE(result.has_value()) << "DESC returned a partial schema";
    EXPECT_NE(result.error().msg().find(rowset->rowset_id().to_string()), std::string::npos);
}

TEST(IndexStorageVariantCompactionUtilTest, GetSubpathsHonorsZeroLimitAndTieOrdering) {
    variant_util::PathToNoneNullValues stats {
            {"alpha", 3},
            {"beta", 3},
            {"gamma", 1},
    };

    VariantCompactionPaths unlimited;
    variant_util::VariantCompactionUtil::get_subpaths(
            0, VariantSerializeTypePB::VARIANT_SERIALIZE_V1, stats, unlimited);
    EXPECT_TRUE(unlimited.sub_path_set.contains(StringRef("alpha")));
    EXPECT_TRUE(unlimited.sub_path_set.contains(StringRef("beta")));
    EXPECT_TRUE(unlimited.sub_path_set.contains(StringRef("gamma")));
    EXPECT_TRUE(unlimited.sparse_path_set.empty());

    // V2 reads a count of 0 as no dynamic subcolumn, so neither set gets a path
    VariantCompactionPaths none;
    variant_util::VariantCompactionUtil::get_subpaths(
            0, VariantSerializeTypePB::VARIANT_SERIALIZE_V2, stats, none);
    EXPECT_TRUE(none.sub_path_set.empty());
    EXPECT_TRUE(none.sparse_path_set.empty());

    VariantCompactionPaths top_one;
    variant_util::VariantCompactionUtil::get_subpaths(
            1, VariantSerializeTypePB::VARIANT_SERIALIZE_V1, stats, top_one);
    EXPECT_TRUE(top_one.sub_path_set.contains(StringRef("beta")));
    EXPECT_FALSE(top_one.sub_path_set.contains(StringRef("alpha")));
    EXPECT_TRUE(top_one.sparse_path_set.contains(StringRef("alpha")));
    EXPECT_TRUE(top_one.sparse_path_set.contains(StringRef("gamma")));
}

TEST(IndexStorageVariantCompactionUtilTest, GetSubpathsKeepsAllPathsAtLimitAndHandlesEmptyStats) {
    variant_util::PathToNoneNullValues exact_limit {
            {"alpha", 2},
            {"beta", 1},
    };

    VariantCompactionPaths at_limit;
    variant_util::VariantCompactionUtil::get_subpaths(
            2, VariantSerializeTypePB::VARIANT_SERIALIZE_V1, exact_limit, at_limit);
    EXPECT_TRUE(at_limit.sub_path_set.contains(StringRef("alpha")));
    EXPECT_TRUE(at_limit.sub_path_set.contains(StringRef("beta")));
    EXPECT_TRUE(at_limit.sparse_path_set.empty());

    VariantCompactionPaths empty;
    variant_util::VariantCompactionUtil::get_subpaths(
            1, VariantSerializeTypePB::VARIANT_SERIALIZE_V1, {}, empty);
    EXPECT_TRUE(empty.sub_path_set.empty());
    EXPECT_TRUE(empty.sparse_path_set.empty());
}

TEST(IndexStorageVariantCompactionUtilTest, EmptyInputsKeepVariantSchemaWithoutPathStats) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";

    IndexTabletOptions options;
    options.tablet_id = 110054;
    options.variant_columns = {std::move(variant)};
    auto base_schema = build_tablet_schema(options);
    ASSERT_NE(base_schema, nullptr);

    auto desc =
            variant_util::VariantCompactionUtil::calculate_variant_extended_schema({}, base_schema);
    ASSERT_TRUE(desc.has_value()) << desc.error();
    EXPECT_TRUE(desc.value()->has_column_unique_id(2));

    auto compaction_schema = std::make_shared<TabletSchema>(*base_schema);
    VariantCompactionPathsMap compaction_paths;
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {}, compaction_schema, compaction_paths);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(compaction_schema->has_column_unique_id(2));

    const auto* path_set_info = compaction_paths.contains(2) ? &compaction_paths.at(2) : nullptr;
    ASSERT_NE(path_set_info, nullptr);
    EXPECT_TRUE(path_set_info->typed_path_set.empty());
    EXPECT_TRUE(path_set_info->sub_path_set.empty());
    EXPECT_TRUE(path_set_info->sparse_path_set.empty());
}

TEST(IndexStorageVariantCompactionUtilTest, ValuesIndexPlanningSkipsEmptyColumnIds) {
    IndexTabletOptions options;
    options.index_storage_format = InvertedIndexStorageFormatPB::SNII;
    options.variant_columns = {VariantColumnSpec {}};
    options.inverted_indexes = {IndexSpec::column_index(
            72, "values", 2, {{"variant_index_scope", "values"}, {"parser", "english"}})};
    auto schema = build_tablet_schema(options);
    TabletSchemaPB schema_pb;
    schema->to_schema_pb(&schema_pb);
    ASSERT_EQ(schema_pb.index_size(), 1);
    // Reproduce replay of an index whose column IDs were not persisted.
    schema_pb.mutable_index(0)->clear_col_unique_id();
    schema->init_from_pb(schema_pb);

    EXPECT_FALSE(variant_util::VariantCompactionUtil::has_writable_values_index(*schema));
    VariantCompactionPathsSPtr paths;
    auto status = variant_util::VariantCompactionUtil::plan_values_index_compaction({}, true, {},
                                                                                    schema, &paths);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_NE(paths, nullptr);
    EXPECT_TRUE(paths->contains(2));
    EXPECT_TRUE(schema->has_column_unique_id(2));
}

TEST_F(IndexStorageVariantCompactionSchemaTest,
       VariantMaxSubcolumnsCountZeroMaterializesAllObservedPaths) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 0;

    IndexTabletOptions options;
    options.tablet_id = 110049;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    IndexRowsetSpec rowset;
    rowset.version = 0;
    rowset.batches.push_back(IndexBatch::single_variant(
            {R"({"alpha": "a0", "beta": "b0"})", R"({"alpha": "a1", "gamma": "g1"})"}, 0));
    auto rowset_result = write_rowset(rowset);
    ASSERT_TRUE(rowset_result.has_value()) << rowset_result.error();

    auto compaction_schema = std::make_shared<TabletSchema>(*tablet_schema());
    VariantCompactionPathsMap compaction_paths;
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {rowset_result.value()}, compaction_schema, compaction_paths);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto* path_set_info = compaction_paths.contains(2) ? &compaction_paths.at(2) : nullptr;
    ASSERT_NE(path_set_info, nullptr);
    EXPECT_TRUE(path_set_info->sub_path_set.contains(StringRef("alpha")));
    EXPECT_TRUE(path_set_info->sub_path_set.contains(StringRef("beta")));
    EXPECT_TRUE(path_set_info->sub_path_set.contains(StringRef("gamma")));
    EXPECT_TRUE(path_set_info->sparse_path_set.empty());
    EXPECT_TRUE(schema_has_extracted_variant_path(*compaction_schema, 2, "alpha"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*compaction_schema, 2, "beta"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*compaction_schema, 2, "gamma"));
}

TEST_F(IndexStorageVariantCompactionSchemaTest,
       VariantPathCountAtLimitMaterializesAllObservedPaths) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 2;

    IndexTabletOptions options;
    options.tablet_id = 110050;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    IndexRowsetSpec rowset;
    rowset.version = 0;
    rowset.batches.push_back(IndexBatch::single_variant(
            {R"({"alpha": "a0", "beta": "b0"})", R"({"alpha": "a1", "beta": "b1"})"}, 0));
    auto rowset_result = write_rowset(rowset);
    ASSERT_TRUE(rowset_result.has_value()) << rowset_result.error();

    auto compaction_schema = std::make_shared<TabletSchema>(*tablet_schema());
    VariantCompactionPathsMap compaction_paths;
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {rowset_result.value()}, compaction_schema, compaction_paths);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto* path_set_info = compaction_paths.contains(2) ? &compaction_paths.at(2) : nullptr;
    ASSERT_NE(path_set_info, nullptr);
    EXPECT_TRUE(path_set_info->sub_path_set.contains(StringRef("alpha")));
    EXPECT_TRUE(path_set_info->sub_path_set.contains(StringRef("beta")));
    EXPECT_TRUE(path_set_info->sparse_path_set.empty());
    EXPECT_TRUE(schema_has_extracted_variant_path(*compaction_schema, 2, "alpha"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*compaction_schema, 2, "beta"));
}

TEST_F(IndexStorageVariantCompactionSchemaTest,
       VariantTypedPathAndDynamicSubpathStaySeparatedInCompactionSchema) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 2;
    variant.predefined_paths = {
            VariantPathSpec {.path = "typed_i",
                             .type = FieldType::OLAP_FIELD_TYPE_INT,
                             .nullable = true,
                             .pattern_type = PatternTypePB::MATCH_NAME,
                             .array_item_type = {},
                             .array_item_nullable = true},
    };

    IndexTabletOptions options;
    options.tablet_id = 110052;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    IndexRowsetSpec rowset;
    rowset.version = 0;
    rowset.batches.push_back(IndexBatch::single_variant(
            {R"({"typed_i": 1, "hot": "h0"})", R"({"typed_i": 2, "cold": "c1"})"}, 0));
    auto rowset_result = write_rowset(rowset);
    ASSERT_TRUE(rowset_result.has_value()) << rowset_result.error();

    auto compaction_schema = std::make_shared<TabletSchema>(*tablet_schema());
    VariantCompactionPathsMap compaction_paths;
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {rowset_result.value()}, compaction_schema, compaction_paths);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto* path_set_info = compaction_paths.contains(2) ? &compaction_paths.at(2) : nullptr;
    ASSERT_NE(path_set_info, nullptr);
    EXPECT_TRUE(path_set_info->typed_path_set.contains("typed_i"));
    EXPECT_FALSE(path_set_info->sub_path_set.contains(StringRef("typed_i")));
    EXPECT_TRUE(path_set_info->sub_path_set.contains(StringRef("hot")));
    EXPECT_TRUE(path_set_info->sub_path_set.contains(StringRef("cold")));
    EXPECT_TRUE(schema_has_extracted_variant_path(*compaction_schema, 2, "typed_i"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*compaction_schema, 2, "hot"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*compaction_schema, 2, "cold"));
}

// A compaction can write fewer rows than variant_doc_materialization_min_rows although its inputs
// already extracted subcolumns, when an ALTER raised the threshold or an earlier compaction
// extracted them from more rows than it kept (rows merged or deleted): those paths go to the sparse
// column instead of being dropped.
TEST_F(IndexStorageVariantCompactionSchemaTest,
       VariantRowThresholdAboveCompactionRowsFoldsExtractedInputsIntoSparse) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 2;
    variant.serialize_type = VariantSerializeTypePB::VARIANT_SERIALIZE_V2;

    IndexTabletOptions options;
    options.tablet_id = 110055;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    IndexRowsetSpec rowset;
    rowset.version = 0;
    rowset.batches.push_back(IndexBatch::single_variant(
            {R"({"alpha": "a0", "beta": "b0"})", R"({"alpha": "a1", "beta": "b1"})"}, 0));
    auto rowset_result = write_rowset(rowset);
    ASSERT_TRUE(rowset_result.has_value()) << rowset_result.error();
    auto written = probe_rowset(rowset_result.value());
    ASSERT_TRUE(written.has_value()) << written.error();
    ASSERT_TRUE(has_variant_layout(written.value(), 2, "alpha"));
    ASSERT_TRUE(has_variant_layout(written.value(), 2, "beta"));

    auto compaction_schema = std::make_shared<TabletSchema>(*tablet_schema());
    compaction_schema->mutable_column_by_uid(2).set_variant_doc_materialization_min_rows(100);
    VariantCompactionPathsMap compaction_paths;
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {rowset_result.value()}, compaction_schema, compaction_paths);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto* path_set_info = compaction_paths.contains(2) ? &compaction_paths.at(2) : nullptr;
    ASSERT_NE(path_set_info, nullptr);
    EXPECT_TRUE(path_set_info->sub_path_set.empty());
    EXPECT_TRUE(path_set_info->sparse_path_set.contains(StringRef("alpha")));
    EXPECT_TRUE(path_set_info->sparse_path_set.contains(StringRef("beta")));
    EXPECT_FALSE(schema_has_extracted_variant_path(*compaction_schema, 2, "alpha"));
    EXPECT_FALSE(schema_has_extracted_variant_path(*compaction_schema, 2, "beta"));
}

// A count of 0 under V2 keeps every dynamic path in the sparse column. An older BE that does not know
// the serialize type writes such a column as V1 and extracts every path; compacting that input into the
// V2 schema would drop the extracted paths, so the compaction fails and keeps its inputs.
TEST_F(IndexStorageVariantCompactionSchemaTest, VariantV2CountZeroTargetRefusesExtractedInputs) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 0; // V1 by default: every path extracted

    IndexTabletOptions options;
    options.tablet_id = 110056;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    IndexRowsetSpec rowset;
    rowset.version = 0;
    rowset.batches.push_back(IndexBatch::single_variant(
            {R"({"alpha": "a0", "beta": "b0"})", R"({"alpha": "a1", "beta": "b1"})"}, 0));
    auto rowset_result = write_rowset(rowset);
    ASSERT_TRUE(rowset_result.has_value()) << rowset_result.error();
    auto written = probe_rowset(rowset_result.value());
    ASSERT_TRUE(written.has_value()) << written.error();
    ASSERT_TRUE(has_variant_layout(written.value(), 2, "alpha"));

    // the same column as a newer FE defines it
    auto compaction_schema = std::make_shared<TabletSchema>(*tablet_schema());
    compaction_schema->mutable_column_by_uid(2).set_variant_serialize_type(
            VariantSerializeTypePB::VARIANT_SERIALIZE_V2);
    VariantCompactionPathsMap compaction_paths;
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {rowset_result.value()}, compaction_schema, compaction_paths);
    ASSERT_TRUE(status.is<ErrorCode::INTERNAL_ERROR>()) << status;
    EXPECT_NE(status.to_string().find("max subcolumns count 0"), std::string::npos) << status;
}

// Every VARIANT parameter combination the FE accepts (PropertyAnalyzer.validateVariantProperties
// and LogicalPlanBuilder.visitVariantType): doc mode excludes typed paths to sparse, while the
// subcolumn count, the row threshold and the shard count apply with and without it; nested group
// excludes doc mode and a count above 0. For each one the writer's layout, the compaction schema
// and the compacted layout must follow the same rule, and compaction must keep every value.
namespace {

enum class Layout { ORDINARY, DOC, NESTED_GROUP };

struct MatrixCase {
    Layout layout = Layout::ORDINARY;
    VariantSerializeTypePB serialize_type = VariantSerializeTypePB::VARIANT_SERIALIZE_V1;
    int32_t max_subcolumns_count = 0;
    bool typed_paths_to_sparse = false;
    bool with_template = false;
    int32_t sparse_hash_shard_count = 0;
    int64_t doc_materialization_min_rows = 0;
    int32_t doc_hash_shard_count = 0;
};

std::string case_name(const testing::TestParamInfo<MatrixCase>& info) {
    const MatrixCase& c = info.param;
    std::string name = "nested_group";
    if (c.layout == Layout::ORDINARY) {
        name = "ordinary";
    } else if (c.layout == Layout::DOC) {
        name = "doc";
    }
    name += c.serialize_type == VariantSerializeTypePB::VARIANT_SERIALIZE_V1 ? "_v1" : "_v2";
    name += "_count" + std::to_string(c.max_subcolumns_count);
    name += c.typed_paths_to_sparse ? "_typed_to_sparse" : "";
    name += c.with_template ? "_template" : "";
    name += "_shard" + std::to_string(c.sparse_hash_shard_count);
    name += "_docrows" + std::to_string(c.doc_materialization_min_rows);
    name += "_docshard" + std::to_string(c.doc_hash_shard_count);
    return name;
}

std::vector<MatrixCase> all_cases() {
    std::vector<MatrixCase> cases;
    for (auto serialize_type : {VariantSerializeTypePB::VARIANT_SERIALIZE_V1,
                                VariantSerializeTypePB::VARIANT_SERIALIZE_V2}) {
        for (bool with_template : {false, true}) {
            for (int32_t count : {0, 3, 100}) {
                for (bool to_sparse : {false, true}) {
                    for (int32_t shards : {0, 2}) {
                        // 10 defers 7-row writes until compaction merges 14 rows, 100 both;
                        // without doc mode a V1 column with a count of 0 has no threshold
                        for (int64_t min_rows : {0, 10, 100}) {
                            if (serialize_type == VariantSerializeTypePB::VARIANT_SERIALIZE_V1 &&
                                count == 0 && min_rows != 0) {
                                continue;
                            }
                            cases.push_back({.layout = Layout::ORDINARY,
                                             .serialize_type = serialize_type,
                                             .max_subcolumns_count = count,
                                             .typed_paths_to_sparse = to_sparse,
                                             .with_template = with_template,
                                             .sparse_hash_shard_count = shards,
                                             .doc_materialization_min_rows = min_rows});
                        }
                    }
                }
            }
            for (int32_t count : {0, 3}) {
                for (int64_t min_rows : {0, 100}) {
                    for (int32_t doc_shards : {1, 2}) {
                        cases.push_back({.layout = Layout::DOC,
                                         .serialize_type = serialize_type,
                                         .max_subcolumns_count = count,
                                         .with_template = with_template,
                                         .doc_materialization_min_rows = min_rows,
                                         .doc_hash_shard_count = doc_shards});
                    }
                }
            }
            cases.push_back({.layout = Layout::NESTED_GROUP,
                             .serialize_type = serialize_type,
                             .with_template = with_template});
        }
    }
    return cases;
}

// Paths of the ordinary data, most frequent first; no two share a non-null count, so the writer and
// compaction pick the same top paths whatever their tie-breaking.
const std::vector<std::string> ORDINARY_PATHS {"a", "b", "t", "c", "d", "e", "x.y"};

std::vector<std::string> ordinary_rows() {
    std::vector<std::string> rows;
    for (int row = 0; row < 7; ++row) {
        std::string json = R"({"a": "a)" + std::to_string(row) + "\"";
        const auto add = [&](int rows_with_path, const std::string& field) {
            if (row < rows_with_path) {
                json += ", " + field;
            }
        };
        add(6, R"("b": "b)" + std::to_string(row) + "\"");
        add(5, R"("t": )" + std::to_string(row));
        add(4, R"("c": "c)" + std::to_string(row) + "\"");
        add(3, R"("d": "d)" + std::to_string(row) + "\"");
        add(2, R"("e": "e)" + std::to_string(row) + "\"");
        add(1, R"("x": {"y": "y)" + std::to_string(row) + "\"}");
        rows.push_back(json + "}");
    }
    return rows;
}

std::vector<std::string> nested_group_rows() {
    return {R"({"owner": "alice", "profile": {"region": "us"}, "items": [{"sku": "a", "qty": 1}]})",
            R"({"owner": "bob", "profile": {"region": "eu"}, "items": [{"sku": "b", "qty": 2}]})",
            R"({"owner": "carol", "items": [{"sku": "c", "qty": 3}]})"};
}

// The paths an ordinary VARIANT materializes in a file of `rows` rows: the typed path `t` unless
// typed paths go to the sparse column (then it competes with the dynamic paths), and the most
// frequent dynamic paths up to the count, where a count of 0 means every one under V1 and none
// under V2. A file below the row threshold materializes no dynamic path.
std::vector<std::string> expected_materialized(const MatrixCase& c, int64_t rows) {
    const bool typed_fixed = c.with_template && !c.typed_paths_to_sparse;
    std::vector<std::string> dynamic;
    for (const auto& path : ORDINARY_PATHS) {
        if (!(typed_fixed && path == "t")) {
            dynamic.push_back(path);
        }
    }
    size_t selected = std::min<size_t>(c.max_subcolumns_count, dynamic.size());
    if (c.max_subcolumns_count == 0) {
        selected = c.serialize_type == VariantSerializeTypePB::VARIANT_SERIALIZE_V1 ? dynamic.size()
                                                                                    : 0;
    }
    if (rows < c.doc_materialization_min_rows) {
        selected = 0;
    }
    std::vector<std::string> result(dynamic.begin(), dynamic.begin() + selected);
    if (typed_fixed) {
        result.emplace_back("t");
    }
    return result;
}

// The paths a doc VARIANT materializes beside the document in a file of `rows` rows: none below the
// row threshold (typed paths included), and otherwise those of an ordinary column of the same
// serialize type, so a V1 doc column with a count of 0 materializes every path.
std::vector<std::string> expected_doc_materialized(const MatrixCase& c, int64_t rows) {
    if (rows < c.doc_materialization_min_rows) {
        return {};
    }
    return expected_materialized(c, rows);
}

size_t count_extracted_with_prefix(const TabletSchema& schema, std::string_view prefix) {
    size_t count = 0;
    for (int32_t column_id = 0; column_id < schema.num_columns(); ++column_id) {
        const auto& column = schema.column(column_id);
        if (column.is_extracted_column() && column.has_path_info() &&
            column.path_info_ptr()->copy_pop_front().get_path().starts_with(prefix)) {
            ++count;
        }
    }
    return count;
}

} // namespace

class VariantCompactionSchemaMatrixTest : public IndexStorageTestFixture,
                                          public testing::WithParamInterface<MatrixCase> {};

// NOLINTNEXTLINE(readability-function-cognitive-complexity) -- GTest macros inflate the matrix.
TEST_P(VariantCompactionSchemaMatrixTest, WriterCompactionSchemaAndCompactedLayoutAgree) {
    const MatrixCase& c = GetParam();
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.serialize_type = c.serialize_type;
    variant.max_subcolumns_count = c.max_subcolumns_count;
    variant.enable_typed_paths_to_sparse = c.typed_paths_to_sparse;
    variant.sparse_hash_shard_count = c.sparse_hash_shard_count;
    variant.enable_doc_mode = c.layout == Layout::DOC;
    variant.doc_materialization_min_rows = c.doc_materialization_min_rows;
    variant.doc_hash_shard_count = c.doc_hash_shard_count;
    variant.enable_nested_group = c.layout == Layout::NESTED_GROUP;
    if (c.with_template) {
        variant.predefined_paths = {VariantPathSpec {.path = "t",
                                                     .type = FieldType::OLAP_FIELD_TYPE_INT,
                                                     .nullable = true,
                                                     .pattern_type = PatternTypePB::MATCH_NAME,
                                                     .array_item_type = {},
                                                     .array_item_nullable = true}};
    }
    IndexTabletOptions options;
    options.tablet_id = 120000;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    const std::vector<std::string> rows =
            c.layout == Layout::NESTED_GROUP ? nested_group_rows() : ordinary_rows();
    std::vector<IndexRowsetSpec> specs(2);
    for (int64_t version = 0; version < 2; ++version) {
        specs[version].version = version;
        specs[version].batches.push_back(
                IndexBatch::single_variant(rows, static_cast<int32_t>(version * 100)));
    }
    auto rowsets = write_rowsets(specs);
    if (c.layout == Layout::NESTED_GROUP && !rowsets.has_value() &&
        rowsets.error().is<ErrorCode::NOT_IMPLEMENTED_ERROR>()) {
        GTEST_SKIP() << "NestedGroup write path is not available in this build: "
                     << rowsets.error();
    }
    ASSERT_TRUE(rowsets.has_value()) << rowsets.error();

    // the compaction schema
    auto compaction_schema = std::make_shared<TabletSchema>(*tablet_schema());
    VariantCompactionPathsMap compaction_paths;
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            rowsets.value(), compaction_schema, compaction_paths);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const size_t sparse_columns =
            count_extracted_with_prefix(*compaction_schema, SPARSE_COLUMN_PATH);
    const auto written_rows = static_cast<int64_t>(rows.size());
    const auto compacted_rows = static_cast<int64_t>(rows.size() * 2);
    switch (c.layout) {
    case Layout::ORDINARY: {
        const auto materialized = expected_materialized(c, compacted_rows);
        for (const auto& path : ORDINARY_PATHS) {
            const bool expect = std::ranges::find(materialized, path) != materialized.end();
            EXPECT_EQ(schema_has_extracted_variant_path(*compaction_schema, 2, path), expect)
                    << "compaction schema " << path;
        }
        EXPECT_EQ(sparse_columns, std::max(1, c.sparse_hash_shard_count));
        break;
    }
    case Layout::DOC:
        for (const auto& path : ORDINARY_PATHS) {
            EXPECT_FALSE(schema_has_extracted_variant_path(*compaction_schema, 2, path)) << path;
        }
        EXPECT_EQ(sparse_columns, 0);
        break;
    case Layout::NESTED_GROUP:
        EXPECT_TRUE(schema_has_extracted_variant_path(*compaction_schema, 2, "owner"));
        EXPECT_TRUE(schema_has_extracted_variant_path(*compaction_schema, 2, "profile.region"));
        EXPECT_EQ(sparse_columns, 0);
        break;
    }

    // the layout the writer produced and the one compaction produces
    IndexReadOptions read_options;
    read_options.return_columns = {0, static_cast<uint32_t>(tablet_schema()->field_index("v"))};
    read_options.collect_variant_values = true;
    auto before = read_rowsets(rowsets.value(), read_options);
    ASSERT_TRUE(before.has_value()) << before.error();
    auto written = probe_rowset(rowsets.value()[0]);
    ASSERT_TRUE(written.has_value()) << written.error();
    auto compacted = compact_rowsets(IndexCompactionKind::CUMULATIVE, rowsets.value());
    ASSERT_TRUE(compacted.has_value()) << compacted.error();
    ASSERT_EQ(compacted.value()->num_rows(), static_cast<int64_t>(rows.size() * 2));
    auto compacted_probe = probe_rowset(compacted.value());
    ASSERT_TRUE(compacted_probe.has_value()) << compacted_probe.error();
    for (const auto* probe : {&written.value(), &compacted_probe.value()}) {
        const bool is_written = probe == &written.value();
        const std::string which = is_written ? "written " : "compacted ";
        const int64_t file_rows = is_written ? written_rows : compacted_rows;
        switch (c.layout) {
        case Layout::ORDINARY: {
            const auto materialized = expected_materialized(c, file_rows);
            for (const auto& path : ORDINARY_PATHS) {
                const bool expect = std::ranges::find(materialized, path) != materialized.end();
                EXPECT_EQ(has_variant_layout(*probe, 2, path), expect) << which << path;
                EXPECT_EQ(has_sparse_path_stat(*probe, path), !expect) << which << path;
            }
            break;
        }
        case Layout::DOC: {
            EXPECT_TRUE(has_doc_value_column(*probe)) << which;
            const auto materialized = expected_doc_materialized(c, file_rows);
            for (const auto& path : ORDINARY_PATHS) {
                const bool expect = std::ranges::find(materialized, path) != materialized.end();
                EXPECT_EQ(has_variant_layout(*probe, 2, path), expect) << which << path;
            }
            break;
        }
        case Layout::NESTED_GROUP:
            EXPECT_TRUE(has_variant_layout(*probe, 2, "owner")) << which;
            break;
        }
    }

    // compaction keeps every value
    auto after = read_rowsets({compacted.value()}, read_options);
    ASSERT_TRUE(after.has_value()) << after.error();
    auto before_values = canonical_variant_values(before->variant_values_by_uid[2]);
    auto after_values = canonical_variant_values(after->variant_values_by_uid[2]);
    std::ranges::sort(before_values);
    std::ranges::sort(after_values);
    EXPECT_EQ(before_values.size(), rows.size() * 2);
    EXPECT_EQ(after_values, before_values);
}

INSTANTIATE_TEST_SUITE_P(AllFeVariantParameters, VariantCompactionSchemaMatrixTest,
                         testing::ValuesIn(all_cases()), case_name);

} // namespace doris::index_storage_test
