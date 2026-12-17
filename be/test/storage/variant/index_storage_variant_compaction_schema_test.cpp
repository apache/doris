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

#include <bvar/variable.h>
#include <gen_cpp/segment_v2.pb.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <string>
#include <utility>
#include <vector>

#include "cloud/pb_convert.h"
#include "common/exception.h"
#include "cpp/sync_point.h"
#include "exec/common/variant_util.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "storage/cache/page_cache.h"
#include "storage/olap_define.h"
#include "storage/rowset/beta_rowset.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_loader.h"
#include "storage/segment/variant/variant_desc_fingerprint.h"
#include "storage/tablet/tablet.h"
#include "storage/variant/index_storage_variant_test_base.h"
#include "util/defer_op.h"
#include "util/json/path_in_data.h"

namespace doris::index_storage_test {

class IndexStorageVariantCompactionSchemaTest : public IndexStorageTestFixture {
protected:
    Status write_desc_fingerprint_rowsets(std::vector<RowsetSharedPtr>& rowsets);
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

TEST_F(IndexStorageVariantCompactionSchemaTest, DescFailsWhenCachedSegmentFooterIsMissing) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_rowsets(rowsets, 110058);
    ASSERT_TRUE(status.ok()) << status;
    rowsets.resize(1);

    auto rowset = std::static_pointer_cast<BetaRowset>(rowsets.front());
    auto* loader = SegmentLoader::instance();
    // The default BE test segment cache is too small to retain this segment.
    auto& cache = *loader->_segment_cache->_cache;
    const auto previous_capacity = cache.get_capacity();
    cache.set_capacity(64 << 20);
    Defer restore_cache {[&] {
        loader->erase_segments(rowset->rowset_id(), rowset->num_segments());
        cache.set_capacity(previous_capacity);
    }};

    SegmentCacheHandle cached;
    ASSERT_TRUE(loader->load_segments(rowset, &cached, true).ok());
    ASSERT_EQ(1, cached.get_segments().size());
    SegmentCacheHandle lookup;
    ASSERT_TRUE(loader->load_segments(rowset, &lookup).ok());
    ASSERT_EQ(cached.get_segments(), lookup.get_segments());
    auto footer_key = segment_v2::Segment::get_segment_footer_cache_key(
            cached.get_segments().front()->file_reader());
    ExecEnv::GetInstance()->get_storage_page_cache()->erase(footer_key,
                                                            segment_v2::PageTypePB::INDEX_PAGE);

    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    bool read_failed = false;
    sync->set_call_back(
            "LocalFileReader::read_at_impl",
            [&](auto&& values) {
                auto* result = try_any_cast<std::pair<Status, bool>*>(values.back());
                *result = {Status::NotFound("cached segment footer object missing"), true};
                read_failed = true;
            },
            &guard);
    {
        sync->enable_processing();
        Defer cleanup {[&] { sync->disable_processing(); }};
        auto result = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
                rowsets, tablet_schema());
        ASSERT_TRUE(read_failed);
        ASSERT_FALSE(result.has_value()) << "DESC returned a partial schema";
        EXPECT_TRUE(result.error().is<ErrorCode::IO_ERROR>()) << result.error();
        EXPECT_NE(result.error().to_string().find("cached segment footer object missing"),
                  std::string::npos);
    }

    auto recovered = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, tablet_schema());
    ASSERT_TRUE(recovered.has_value()) << recovered.error();
    EXPECT_TRUE(schema_has_extracted_variant_path(*recovered.value(), 2, "existing"));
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
    SegmentLoader::instance()->erase_segments(rowset->rowset_id(), rowset->num_segments());
    const auto path = local_segment_path(rowset->tablet_path(), rowset->rowset_id().to_string(), 0);
    const auto deleted = io::global_local_filesystem()->delete_file(path);
    ASSERT_TRUE(deleted.ok()) << deleted;

    auto result = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, tablet_schema());
    ASSERT_FALSE(result.has_value()) << "DESC returned a partial schema";
    EXPECT_NE(result.error().msg().find(rowset->rowset_id().to_string()), std::string::npos);
}

static constexpr auto desc_read_counter = "variant_desc_fingerprint_rowsets_read";
static constexpr auto desc_skip_counter = "variant_desc_fingerprint_rowsets_skipped";

static int64_t desc_metric(const char* name) {
    return std::stoll(bvar::Variable::describe_exposed(name));
}

TEST(IndexStorageVariantCompactionUtilTest, DescFingerprintIgnoresFooterColumnOrder) {
    IndexTabletOptions options;
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    options.variant_columns = {std::move(variant)};
    const auto schema = build_tablet_schema(options);

    segment_v2::SegmentFooterPB footer;
    auto* root = footer.add_columns();
    root->set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_VARIANT));
    root->set_unique_id(2);
    auto* amount = footer.add_columns();
    amount->set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_DECIMAL64));
    amount->set_precision(12);
    amount->set_frac(2);
    PathInData("v.amount").to_protobuf(amount->mutable_column_path_info(), 2);
    auto* name = footer.add_columns();
    name->set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_STRING));
    PathInData("v.name").to_protobuf(name->mutable_column_path_info(), 2);

    const auto digest = variant_util::build_segment_desc_fingerprint(footer, *schema);
    ASSERT_FALSE(digest.empty());
    footer.mutable_columns()->SwapElements(0, 2);
    amount->set_column_id(47);
    amount->set_num_rows(100);
    EXPECT_EQ(digest, variant_util::build_segment_desc_fingerprint(footer, *schema));

    amount->set_frac(3);
    const auto changed_type = variant_util::build_segment_desc_fingerprint(footer, *schema);
    ASSERT_FALSE(changed_type.empty());
    EXPECT_NE(digest, changed_type);
}

TEST(IndexStorageVariantCompactionUtilTest, DescFingerprintCoversPhysicalSegmentIds) {
    RowsetMeta rowset;
    RowsetId id;
    id.init(120001);
    rowset.set_rowset_id(id);
    rowset.set_num_segments(2);
    const std::string first(64, 'a');
    const std::string second(64, 'b');
    variant_util::set_rowset_desc_fingerprint(rowset, {{1, second}, {0, first}});
    const auto fingerprint = rowset.variant_desc_fingerprint();
    ASSERT_EQ(32, fingerprint.layout_digest().size());
    ASSERT_EQ(32, fingerprint.segment_set_digest().size());

    variant_util::set_rowset_desc_fingerprint(rowset, {{0, first}, {1, second}});
    EXPECT_EQ(fingerprint.SerializeAsString(),
              rowset.variant_desc_fingerprint().SerializeAsString());

    std::string json;
    ASSERT_TRUE(rowset.json_rowset_meta(&json));
    RowsetMeta restored;
    ASSERT_TRUE(restored.init_from_json(json));
    EXPECT_EQ(fingerprint.SerializeAsString(),
              restored.variant_desc_fingerprint().SerializeAsString());

    variant_util::set_rowset_desc_fingerprint(rowset, {{0, first}, {2, second}});
    EXPECT_TRUE(rowset.variant_desc_fingerprint().layout_digest().empty());
}

Status IndexStorageVariantCompactionSchemaTest::write_desc_fingerprint_rowsets(
        std::vector<RowsetSharedPtr>& rowsets) {
    VariantColumnSpec variant;
    variant.unique_id = 2;
    variant.name = "v";
    variant.max_subcolumns_count = 0;
    IndexTabletOptions options;
    options.tablet_id = 110055;
    options.external_segment_meta = true;
    options.variant_columns = {std::move(variant)};
    RETURN_IF_ERROR(create_tablet(options));

    const std::vector<std::vector<std::string>> documents {
            {R"({"same":1,"a":2})", R"({"same":2,"b":"x"})"},
            {R"({"b":"y","same":3})", R"({"a":4,"same":4})"},
            {R"({"same":"changed","extra":5})", R"({"extra":6,"same":"again"})"},
    };
    for (size_t i = 0; i < documents.size(); ++i) {
        IndexRowsetSpec spec;
        spec.version = i;
        for (const auto& document : documents[i]) {
            spec.batches.push_back(IndexBatch::single_variant({document}, 0));
        }
        auto rowset = write_rowset(spec);
        if (!rowset.has_value()) {
            return rowset.error();
        }
        if (rowset.value()->num_segments() != documents[i].size() ||
            rowset.value()->rowset_meta()->variant_desc_fingerprint().layout_digest().size() !=
                    32) {
            return Status::InternalError("Missing segment coverage or fingerprint for rowset {}",
                                         i);
        }
        rowsets.push_back(std::move(rowset.value()));
    }
    return Status::OK();
}

TEST_F(IndexStorageVariantCompactionSchemaTest, DescFingerprintIgnoresJsonAndSegmentOrder) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_fingerprint_rowsets(rowsets);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto& fingerprint = rowsets[0]->rowset_meta()->variant_desc_fingerprint();
    const auto& reordered = rowsets[1]->rowset_meta()->variant_desc_fingerprint();
    const auto& changed = rowsets[2]->rowset_meta()->variant_desc_fingerprint();
    EXPECT_EQ(fingerprint.layout_digest(), reordered.layout_digest());
    EXPECT_NE(fingerprint.segment_set_digest(), reordered.segment_set_digest());
    EXPECT_NE(fingerprint.layout_digest(), changed.layout_digest());
}

static void expect_desc_deduplication(const std::vector<RowsetSharedPtr>& rowsets,
                                      const TabletSchemaSPtr& schema) {
    const auto before_read = desc_metric(desc_read_counter);
    const auto before_skipped = desc_metric(desc_skip_counter);
    auto result =
            variant_util::VariantCompactionUtil::calculate_variant_extended_schema(rowsets, schema);
    ASSERT_TRUE(result.has_value()) << result.error();
    EXPECT_TRUE(schema_has_extracted_variant_path(*result.value(), 2, "extra"));
    EXPECT_EQ(2, desc_metric(desc_read_counter) - before_read);
    EXPECT_EQ(1, desc_metric(desc_skip_counter) - before_skipped);
}

TEST_F(IndexStorageVariantCompactionSchemaTest, DescReadsNextRepresentativeAfterMissingRoot) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_fingerprint_rowsets(rowsets);
    ASSERT_TRUE(status.ok()) << status.to_string();

    auto remaining = rowsets.front()->num_segments();
    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "VariantDescFingerprint::root_reader_status",
            [&](auto&& args) {
                if (remaining > 0) {
                    --remaining;
                    *try_any_cast<Status*>(args[0]) = Status::NotFound("missing variant root");
                }
            },
            &guard);
    sync->enable_processing();
    Defer cleanup {[&] { sync->disable_processing(); }};

    const auto before_read = desc_metric(desc_read_counter);
    const auto before_skipped = desc_metric(desc_skip_counter);
    auto result = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, tablet_schema());
    ASSERT_TRUE(result.has_value()) << result.error();
    EXPECT_EQ(0, remaining);
    EXPECT_TRUE(schema_has_extracted_variant_path(*result.value(), 2, "a"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*result.value(), 2, "b"));
    EXPECT_TRUE(schema_has_extracted_variant_path(*result.value(), 2, "extra"));
    EXPECT_EQ(3, desc_metric(desc_read_counter) - before_read);
    EXPECT_EQ(0, desc_metric(desc_skip_counter) - before_skipped);
}

TEST_F(IndexStorageVariantCompactionSchemaTest,
       DescFailsWhenFingerprintRepresentativeIsUnreadable) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_fingerprint_rowsets(rowsets);
    ASSERT_TRUE(status.ok()) << status;
    ASSERT_EQ(rowsets[0]->rowset_meta()->variant_desc_fingerprint().layout_digest(),
              rowsets[1]->rowset_meta()->variant_desc_fingerprint().layout_digest());

    auto* sync = SyncPoint::get_instance();
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "VariantCompactionUtil::calculate_variant_extended_schema.external_meta_status",
            [&](auto&& args) {
                if (try_any_cast<Rowset*>(args[1]) == rowsets.front().get()) {
                    *try_any_cast<Status*>(args[0]) = Status::IOError("DESC metadata read failed");
                }
            },
            &guard);
    {
        const auto before_read = desc_metric(desc_read_counter);
        const auto before_skipped = desc_metric(desc_skip_counter);
        sync->enable_processing();
        Defer cleanup {[&] { sync->disable_processing(); }};
        auto result = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
                rowsets, tablet_schema());
        ASSERT_FALSE(result.has_value());
        EXPECT_TRUE(result.error().is<ErrorCode::IO_ERROR>()) << result.error();
        EXPECT_NE(result.error().msg().find(rowsets.front()->rowset_id().to_string()),
                  std::string::npos);
        EXPECT_EQ(1, desc_metric(desc_read_counter) - before_read);
        EXPECT_EQ(0, desc_metric(desc_skip_counter) - before_skipped);
    }
    expect_desc_deduplication(rowsets, tablet_schema());
}

TEST_F(IndexStorageVariantCompactionSchemaTest, DescFingerprintSkipsAfterMetadataRoundTrips) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_fingerprint_rowsets(rowsets);
    ASSERT_TRUE(status.ok()) << status.to_string();
    for (const auto& rowset : rowsets) {
        auto meta = rowset->rowset_meta();
        std::string serialized;
        ASSERT_TRUE(meta->serialize(&serialized));
        ASSERT_TRUE(meta->init(serialized));
    }
    expect_desc_deduplication(rowsets, tablet_schema());

    for (const auto& rowset : rowsets) {
        auto meta = rowset->rowset_meta();
        auto cloud_meta = cloud::doris_rowset_meta_to_cloud(meta->get_rowset_pb());
        auto restored = cloud::cloud_rowset_meta_to_doris(std::move(cloud_meta));
        // The Cloud converter materializes resource_id. These files live in the local fixture.
        restored.clear_resource_id();
        ASSERT_TRUE(meta->init_from_pb(restored));
    }
    expect_desc_deduplication(rowsets, tablet_schema());
}

TEST_F(IndexStorageVariantCompactionSchemaTest, DescFingerprintMatchesLegacyReader) {
    std::vector<RowsetSharedPtr> rowsets;
    const auto status = write_desc_fingerprint_rowsets(rowsets);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto& fingerprint = rowsets[0]->rowset_meta()->variant_desc_fingerprint();
    auto from_fingerprints = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, tablet_schema());
    ASSERT_TRUE(from_fingerprints.has_value()) << from_fingerprints.error();
    EXPECT_TRUE(schema_has_extracted_variant_path(*from_fingerprints.value(), 2, "extra"));

    rowsets[2]->rowset_meta()->mutable_variant_desc_fingerprint()->CopyFrom(fingerprint);
    auto with_stale_fingerprint =
            variant_util::VariantCompactionUtil::calculate_variant_extended_schema(rowsets,
                                                                                   tablet_schema());
    ASSERT_TRUE(with_stale_fingerprint.has_value()) << with_stale_fingerprint.error();
    EXPECT_EQ(from_fingerprints.value()->to_key(), with_stale_fingerprint.value()->to_key());

    for (const auto& rowset : rowsets) {
        rowset->rowset_meta()->mutable_variant_desc_fingerprint()->set_layout_digest("short");
    }
    const auto before_reads = desc_metric(desc_read_counter);
    auto with_short_fingerprints =
            variant_util::VariantCompactionUtil::calculate_variant_extended_schema(rowsets,
                                                                                   tablet_schema());
    ASSERT_TRUE(with_short_fingerprints.has_value()) << with_short_fingerprints.error();
    EXPECT_EQ(from_fingerprints.value()->to_key(), with_short_fingerprints.value()->to_key());
    EXPECT_EQ(3, desc_metric(desc_read_counter) - before_reads);

    for (const auto& rowset : rowsets) {
        rowset->rowset_meta()->clear_variant_desc_fingerprint();
    }
    auto from_segments = variant_util::VariantCompactionUtil::calculate_variant_extended_schema(
            rowsets, tablet_schema());
    ASSERT_TRUE(from_segments.has_value()) << from_segments.error();
    EXPECT_EQ(from_fingerprints.value()->to_key(), from_segments.value()->to_key());
}

TEST(IndexStorageVariantCompactionUtilTest, GetSubpathsHonorsZeroLimitAndTieOrdering) {
    variant_util::PathToNoneNullValues stats {
            {"alpha", 3},
            {"beta", 3},
            {"gamma", 1},
    };

    TabletSchema::PathsSetInfo unlimited;
    variant_util::VariantCompactionUtil::get_subpaths(
            0, VariantSerializeTypePB::VARIANT_SERIALIZE_V1, stats, unlimited);
    EXPECT_TRUE(unlimited.sub_path_set.contains(StringRef("alpha")));
    EXPECT_TRUE(unlimited.sub_path_set.contains(StringRef("beta")));
    EXPECT_TRUE(unlimited.sub_path_set.contains(StringRef("gamma")));
    EXPECT_TRUE(unlimited.sparse_path_set.empty());

    // V2 reads a count of 0 as no dynamic subcolumn, so neither set gets a path
    TabletSchema::PathsSetInfo none;
    variant_util::VariantCompactionUtil::get_subpaths(
            0, VariantSerializeTypePB::VARIANT_SERIALIZE_V2, stats, none);
    EXPECT_TRUE(none.sub_path_set.empty());
    EXPECT_TRUE(none.sparse_path_set.empty());

    TabletSchema::PathsSetInfo top_one;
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

    TabletSchema::PathsSetInfo at_limit;
    variant_util::VariantCompactionUtil::get_subpaths(
            2, VariantSerializeTypePB::VARIANT_SERIALIZE_V1, exact_limit, at_limit);
    EXPECT_TRUE(at_limit.sub_path_set.contains(StringRef("alpha")));
    EXPECT_TRUE(at_limit.sub_path_set.contains(StringRef("beta")));
    EXPECT_TRUE(at_limit.sparse_path_set.empty());

    TabletSchema::PathsSetInfo empty;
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
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {}, compaction_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(compaction_schema->has_column_unique_id(2));

    const auto* path_set_info = compaction_schema->try_path_set_info(2);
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
    auto status =
            variant_util::VariantCompactionUtil::plan_values_index_compaction({}, true, {}, schema);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_NE(schema->try_path_set_info(2), nullptr);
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
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {rowset_result.value()}, compaction_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto* path_set_info = compaction_schema->try_path_set_info(2);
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
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {rowset_result.value()}, compaction_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto* path_set_info = compaction_schema->try_path_set_info(2);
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
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {rowset_result.value()}, compaction_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto* path_set_info = compaction_schema->try_path_set_info(2);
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
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {rowset_result.value()}, compaction_schema);
    ASSERT_TRUE(status.ok()) << status.to_string();

    const auto* path_set_info = compaction_schema->try_path_set_info(2);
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
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            {rowset_result.value()}, compaction_schema);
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
enum class ComputeMode { V1_PARSE_TIME, V1_DOC_STAGING, V2 };

struct MatrixCase {
    ComputeMode compute_mode = ComputeMode::V1_PARSE_TIME;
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
    std::string name =
            c.compute_mode == ComputeMode::V2
                    ? "compute_v2_"
                    : (c.compute_mode == ComputeMode::V1_DOC_STAGING ? "compute_v1_staging_"
                                                                     : "compute_v1_parse_");
    if (c.layout == Layout::ORDINARY) {
        name += "ordinary";
    } else if (c.layout == Layout::DOC) {
        name += "doc";
    } else {
        name += "nested_group";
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
                        // without doc mode a V1 column has no threshold
                        for (int64_t min_rows : {0, 10, 100}) {
                            if (serialize_type == VariantSerializeTypePB::VARIANT_SERIALIZE_V1 &&
                                min_rows != 0) {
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
    std::vector<MatrixCase> expanded;
    expanded.reserve(cases.size() * 3);
    for (const auto& base : cases) {
        for (auto mode :
             {ComputeMode::V1_PARSE_TIME, ComputeMode::V1_DOC_STAGING, ComputeMode::V2}) {
            if (mode == ComputeMode::V2 && base.layout == Layout::NESTED_GROUP) {
                continue;
            }
            if (mode == ComputeMode::V1_DOC_STAGING && base.layout != Layout::ORDINARY) {
                continue;
            }
            MatrixCase copy = base;
            copy.compute_mode = mode;
            expanded.push_back(copy);
        }
    }
    return expanded;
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
// row threshold (typed paths included). Otherwise the legacy writer materializes every path whatever
// the count, as branch-4.2 did before the serialize type, and the V2 writer those of an ordinary
// column of the same serialize type.
std::vector<std::string> expected_doc_materialized(const MatrixCase& c, int64_t rows,
                                                   bool legacy_writer) {
    if (rows < c.doc_materialization_min_rows) {
        return {};
    }
    if (legacy_writer) {
        return ORDINARY_PATHS;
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
    options.use_variant_v2 = c.compute_mode == ComputeMode::V2;
    options.variant_columns = {std::move(variant)};
    ASSERT_TRUE(create_tablet(options).ok());

    const std::vector<std::string> rows =
            c.layout == Layout::NESTED_GROUP ? nested_group_rows() : ordinary_rows();
    std::vector<IndexRowsetSpec> specs(2);
    for (int64_t version = 0; version < 2; ++version) {
        specs[version].version = version;
        IndexBatch batch = IndexBatch::single_variant(rows, static_cast<int32_t>(version * 100));
        if (c.compute_mode == ComputeMode::V1_DOC_STAGING) {
            batch.parse_to = ParseConfig::ParseTo::OnlyDocValueColumn;
        }
        specs[version].batches.push_back(std::move(batch));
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
    auto status = variant_util::VariantCompactionUtil::get_extended_compaction_schema(
            rowsets.value(), compaction_schema);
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
            // BE writes a V1 column with the legacy writer outside V2 execution and compacts it
            // with the legacy writer whatever the execution
            const bool legacy_writer =
                    c.serialize_type == VariantSerializeTypePB::VARIANT_SERIALIZE_V1 &&
                    (!is_written || c.compute_mode != ComputeMode::V2);
            const auto materialized = expected_doc_materialized(c, file_rows, legacy_writer);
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
