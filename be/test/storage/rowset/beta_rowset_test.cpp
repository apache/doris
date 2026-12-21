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
#include "storage/rowset/beta_rowset.h"

#include <aws/core/auth/AWSAuthSigner.h>
#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/client/ClientConfiguration.h>
#include <aws/core/utils/Outcome.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/S3Errors.h>
#include <aws/s3/model/GetObjectResult.h>
#include <aws/s3/model/HeadObjectResult.h>
#include <gen_cpp/olap_common.pb.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest-message.h>
#include <gtest/gtest-test-part.h>
#include <gtest/gtest.h>
#include <stdint.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <initializer_list>
#include <memory>
#include <optional>
#include <roaring/roaring.hh>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/field.h"
#include "core/string_ref.h"
#include "cpp/obj-storage/client/s3_obj_storage_client.h"
#include "cpp/obj-storage/parser/obj_storage_config.h"
#include "cpp/sync_point.h"
#include "gtest/gtest_pred_impl.h"
#include "io/fs/file_system.h"
#include "io/fs/local_file_system.h"
#include "io/fs/obj_storage_file_system.h"
#include "json2pb/json_to_pb.h"
#include "runtime/exec_env.h"
#include "storage/data_dir.h"
#include "storage/key/row_key_encoder.h"
#include "storage/olap_common.h"
#include "storage/options.h"
#include "storage/row_cursor.h"
#include "storage/rowset/beta_rowset_writer.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_meta.h"
#include "storage/rowset/rowset_reader.h"
#include "storage/rowset/rowset_reader_context.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset/unique_rowset_id_generator.h"
#include "storage/schema.h"
#include "storage/segment/lazy_init_segment_iterator.h"
#include "storage/segment/segment.h"
#include "storage/storage_engine.h"
#include "storage/storage_policy.h"
#include "storage/tablet/tablet_meta.h"
#include "storage/tablet/tablet_schema.h"
#include "storage/utils.h"

namespace Aws {
namespace S3 {
namespace Model {
class GetObjectRequest;
class HeadObjectRequest;
} // namespace Model
} // namespace S3
} // namespace Aws
namespace doris {
struct RowsetReaderContext;
} // namespace doris

using std::string;

namespace doris {
using namespace ErrorCode;

static const uint32_t MAX_PATH_LEN = 1024;
static const std::string kTestDir = "./data_test/data/beta_rowset_test";

class BetaRowsetTest : public testing::Test {
public:
    static void SetUpTestSuite() {
        config::tablet_map_shard_size = 1;
        config::txn_map_shard_size = 1;
        config::txn_shard_size = 1;

        char buffer[MAX_PATH_LEN];
        EXPECT_NE(getcwd(buffer, MAX_PATH_LEN), nullptr);
        config::storage_root_path = std::string(buffer) + "/data_test";

        auto st = io::global_local_filesystem()->delete_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(config::storage_root_path);
        ASSERT_TRUE(st.ok()) << st;

        EXPECT_TRUE(io::global_local_filesystem()->create_directory(kTestDir).ok());
    }

protected:
    OlapReaderStatistics _stats;

    // (k1 int, k2 varchar(20), k3 int) duplicated key (k1, k2)
    void create_tablet_schema(TabletSchemaSPtr tablet_schema) {
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(DUP_KEYS);
        tablet_schema_pb.set_num_short_key_columns(2);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
        tablet_schema_pb.set_next_column_unique_id(4);

        ColumnPB* column_1 = tablet_schema_pb.add_column();
        column_1->set_unique_id(1);
        column_1->set_name("k1");
        column_1->set_type("INT");
        column_1->set_is_key(true);
        column_1->set_length(4);
        column_1->set_index_length(4);
        column_1->set_is_nullable(true);
        column_1->set_is_bf_column(false);

        ColumnPB* column_2 = tablet_schema_pb.add_column();
        column_2->set_unique_id(2);
        column_2->set_name("k2");
        column_2->set_type(
                "INT"); // TODO change to varchar(20) when dict encoding for string is supported
        column_2->set_length(4);
        column_2->set_index_length(4);
        column_2->set_is_nullable(true);
        column_2->set_is_key(true);
        column_2->set_is_nullable(true);
        column_2->set_is_bf_column(false);

        ColumnPB* column_3 = tablet_schema_pb.add_column();
        column_3->set_unique_id(3);
        column_3->set_name("v1");
        column_3->set_type("INT");
        column_3->set_length(4);
        column_3->set_is_key(false);
        column_3->set_is_nullable(false);
        column_3->set_is_bf_column(false);
        column_3->set_aggregation("SUM");

        tablet_schema->init_from_pb(tablet_schema_pb);
    }

    void create_rowset_writer_context(TabletSchemaSPtr tablet_schema,
                                      RowsetWriterContext* rowset_writer_context) {
        RowsetId rowset_id;
        rowset_id.init(10000);
        rowset_writer_context->rowset_id = rowset_id;
        rowset_writer_context->tablet_id = 12345;
        rowset_writer_context->tablet_schema_hash = 1111;
        rowset_writer_context->partition_id = 10;
        rowset_writer_context->rowset_type = BETA_ROWSET;
        rowset_writer_context->tablet_path = kTestDir;
        rowset_writer_context->rowset_state = VISIBLE;
        rowset_writer_context->tablet_schema = tablet_schema;
        rowset_writer_context->version.first = 10;
        rowset_writer_context->version.second = 10;
    }

    void create_and_init_rowset_reader(Rowset* rowset, RowsetReaderContext& context,
                                       RowsetReaderSharedPtr* result) {
        auto s = rowset->create_reader(result);
        EXPECT_EQ(Status::OK(), s);
        EXPECT_TRUE(*result != nullptr);

        s = (*result)->init(&context);
        EXPECT_EQ(Status::OK(), s);
    }

    // (k1 int, k2 int, v int) unique key (k1, k2)
    void create_unique_tablet_schema(TabletSchemaSPtr tablet_schema) {
        TabletSchemaPB tablet_schema_pb;
        tablet_schema_pb.set_keys_type(UNIQUE_KEYS);
        tablet_schema_pb.set_num_short_key_columns(2);
        tablet_schema_pb.set_num_rows_per_row_block(1024);
        tablet_schema_pb.set_compress_kind(COMPRESS_NONE);
        tablet_schema_pb.set_next_column_unique_id(4);
        const std::array<const char*, 3> names {"k1", "k2", "v"};
        for (int32_t i = 0; i < 3; ++i) {
            ColumnPB* column = tablet_schema_pb.add_column();
            column->set_unique_id(i + 1);
            column->set_name(names[i]);
            column->set_type("INT");
            column->set_is_key(i < 2);
            column->set_length(4);
            column->set_index_length(4);
            column->set_is_nullable(false);
            column->set_is_bf_column(false);
        }
        tablet_schema->init_from_pb(tablet_schema_pb);
    }

    // The rowset one load wrote when it flushed several memtables: segment i holds the rows
    // (k1, k2, v) of `segments[i]`, and the segments overlap on keys.
    void write_overlapping_rowset(StorageEngine& engine, TabletSchemaSPtr tablet_schema,
                                  int64_t rowset_id,
                                  const std::vector<std::vector<std::array<int32_t, 3>>>& segments,
                                  RowsetSharedPtr* rowset) {
        RowsetWriterContext context;
        create_rowset_writer_context(tablet_schema, &context);
        context.rowset_id.init(rowset_id);
        context.segments_overlap = OVERLAPPING;
        auto writer = RowsetFactory::create_rowset_writer(engine, context, false);
        ASSERT_TRUE(writer.has_value()) << writer.error();
        for (const auto& rows : segments) {
            Block block = tablet_schema->create_storage_block();
            {
                auto columns_guard = block.mutate_columns_scoped();
                auto& columns = columns_guard.mutable_columns();
                for (const auto& row : rows) {
                    for (size_t i = 0; i < row.size(); ++i) {
                        columns[i]->insert_data(reinterpret_cast<const char*>(&row[i]),
                                                sizeof(int32_t));
                    }
                }
            }
            auto st = writer.value()->add_block(&block);
            ASSERT_TRUE(st.ok()) << st;
            st = writer.value()->flush();
            ASSERT_TRUE(st.ok()) << st;
        }
        auto st = writer.value()->build(*rowset);
        ASSERT_TRUE(st.ok()) << st;
    }

    // The (k1, k2) of every row a reader of `rowset` initialized with `context` returns.
    std::vector<std::pair<int32_t, int32_t>> read_keys(Rowset* rowset,
                                                       RowsetReaderContext& context) {
        RowsetReaderSharedPtr reader;
        create_and_init_rowset_reader(rowset, context, &reader);
        std::vector<std::pair<int32_t, int32_t>> keys;
        Status st;
        do {
            Block block = context.read_schema->create_read_block();
            st = reader->next_batch(&block);
            for (size_t row = 0; row < block.rows(); ++row) {
                keys.emplace_back(
                        static_cast<int32_t>(block.get_by_position(0).column->get_int(row)),
                        static_cast<int32_t>(block.get_by_position(1).column->get_int(row)));
            }
        } while (st.ok());
        EXPECT_TRUE(st.is<END_OF_FILE>()) << st;
        return keys;
    }

    // The reader context of a read of every column of `tablet_schema` that merges the overlapping
    // segments of a UNIQUE_KEYS rowset, by `orderby_key_columns` when not null and by the whole
    // key otherwise.
    RowsetReaderContext unique_merge_context(const TabletSchema& tablet_schema,
                                             std::vector<uint32_t>* orderby_key_columns) {
        auto read_schema = std::make_shared<ReadSchema>(tablet_schema.columns());
        EXPECT_TRUE(read_schema
                            ->init_from_tablet_schema(tablet_schema,
                                                      /*merge_by_sequence_mapping=*/false,
                                                      /*map_changelog_columns=*/false)
                            .ok());
        RowsetReaderContext context;
        context.read_schema = read_schema;
        context.stats = &_stats;
        context.need_ordered_result = true;
        context.is_unique = true;
        context.read_orderby_key_columns = orderby_key_columns;
        return context;
    }

    void init_rs_meta(RowsetMetaSharedPtr& pb1, int64_t start, int64_t end) {
        std::string json_rowset_meta = R"({
            "rowset_id": 540085,
            "tablet_id": 15674,
            "partition_id": 10000,
            "txn_id": 4045,
            "tablet_schema_hash": 567997588,
            "rowset_type": "BETA_ROWSET",
            "rowset_state": "VISIBLE",
            "start_version": 2,
            "end_version": 2,
            "num_rows": 3929,
            "total_disk_size": 84699,
            "data_disk_size": 84464,
            "index_disk_size": 235,
            "empty": false,
            "load_id": {
                "hi": -5350970832824939812,
                "lo": -6717994719194512122
            },
            "creation_time": 1553765670
        })";

        RowsetMetaPB rowset_meta_pb;
        json2pb::JsonToProtoMessage(json_rowset_meta, &rowset_meta_pb);
        rowset_meta_pb.set_start_version(start);
        rowset_meta_pb.set_end_version(end);
        rowset_meta_pb.set_creation_time(10000);

        pb1->init_from_pb(rowset_meta_pb);
    }

    void construct_column(ColumnPB* column_pb, TabletIndexPB* tablet_index, int64_t index_id,
                          const std::string& index_name, int32_t col_unique_id,
                          const std::string& column_type, const std::string& column_name,
                          const std::map<std::string, std::string>& properties =
                                  std::map<std::string, std::string>(),
                          bool is_key = false) {
        column_pb->set_unique_id(col_unique_id);
        column_pb->set_name(column_name);
        column_pb->set_type(column_type);
        column_pb->set_is_key(is_key);
        column_pb->set_is_nullable(true);
        tablet_index->set_index_id(index_id);
        tablet_index->set_index_name(index_name);
        tablet_index->set_index_type(IndexType::INVERTED);
        tablet_index->add_col_unique_id(col_unique_id);
        if (!properties.empty()) {
            auto* pros = tablet_index->mutable_properties();
            for (const auto& [key, value] : properties) {
                (*pros)[key] = value;
            }
        }
    }

private:
    std::unique_ptr<DataDir> _data_dir;
};

class BetaRowsetWriterForTest : public BetaRowsetWriter {
public:
    explicit BetaRowsetWriterForTest(StorageEngine& engine) : BetaRowsetWriter(engine) {}

    Status build_tmp(RowsetSharedPtr& rowset) { return _build_tmp(rowset); }
};

class S3ClientMock : public Aws::S3::S3Client {
    S3ClientMock() {}
    S3ClientMock(const Aws::Auth::AWSCredentials& credentials,
                 const Aws::Client::ClientConfiguration& clientConfiguration,
                 Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy signPayloads,
                 bool use_virtual_addressing)
            : Aws::S3::S3Client(credentials, clientConfiguration, signPayloads,
                                use_virtual_addressing) {}

    Aws::S3::Model::HeadObjectOutcome HeadObject(
            const Aws::S3::Model::HeadObjectRequest& request) const override {
        Aws::S3::Model::HeadObjectOutcome response;
        response.success = false;
        return response;
    }

    Aws::S3::Model::GetObjectOutcome GetObject(
            const Aws::S3::Model::GetObjectRequest& request) const override {
        Aws::S3::Model::GetObjectOutcome response;
        response.success = false;
        return response;
    }
};

class S3ClientMockGetError : public S3ClientMock {
    Aws::S3::Model::HeadObjectOutcome HeadObject(
            const Aws::S3::Model::HeadObjectRequest& request) const override {
        Aws::S3::Model::HeadObjectOutcome response;
        response.GetResult().SetContentLength(20);
        response.success = true;
        return response;
    }
};

class S3ClientMockGetErrorData : public S3ClientMock {
    Aws::S3::Model::HeadObjectOutcome HeadObject(
            const Aws::S3::Model::HeadObjectRequest& request) const override {
        Aws::S3::Model::HeadObjectOutcome response;
        response.GetResult().SetContentLength(20);
        response.success = true;
        return response;
    }

    Aws::S3::Model::GetObjectOutcome GetObject(
            const Aws::S3::Model::GetObjectRequest& request) const override {
        Aws::S3::Model::GetObjectOutcome response;
        response.GetResult().SetContentLength(4);
        response.success = true;
        return response;
    }
};

class TestBetaRowsetWriter final : public BaseBetaRowsetWriter {
public:
    Status build(RowsetSharedPtr& rowset) override { return Status::OK(); }
};

TEST_F(BetaRowsetTest, ReadTest) {
    RowsetMetaSharedPtr rowset_meta = std::make_shared<RowsetMeta>();
    BetaRowset rowset(nullptr, rowset_meta, "");
    ObjStorageResourceConfig s3_conf {
            .bucket = "bucket",
            .prefix = "prefix",
            .client = AwsObjStorageConfig {
                    .connection = {.endpoint = "endpoint"},
                    .auth = {.source = AccessKeyObjStorageAuth {.access_key = "ak",
                                                                .secret_key = "sk"}},
                    .region = "region"}};
    std::string resource_id = "10000";
    auto res = io::ObjStorageFileSystem::create(std::move(s3_conf), io::FileSystem::TMP_FS_ID);
    ASSERT_TRUE(res.has_value()) << res.error();
    auto fs = res.value();
    StorageResource storage_resource(fs);
    auto& client = fs->client_holder()->_client;
    // failed to head object
    {
        Aws::Auth::AWSCredentials aws_cred("ak", "sk");
        Aws::Client::ClientConfiguration aws_config;
        std::shared_ptr<Aws::S3::S3Client> s3_client = std::make_shared<S3ClientMock>(
                aws_cred, aws_config, Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never,
                true);

        client = std::make_shared<io::S3ObjStorageClient>(std::move(s3_client));

        rowset.rowset_meta()->set_num_segments(1);
        rowset.rowset_meta()->set_remote_storage_resource(storage_resource);

        std::vector<segment_v2::SegmentSharedPtr> segments;
        Status st = rowset.load_segments(&segments);
        ASSERT_FALSE(st.ok());
    }

    // failed to get object
    {
        Aws::Auth::AWSCredentials aws_cred("ak", "sk");
        Aws::Client::ClientConfiguration aws_config;
        client = std::make_shared<io::S3ObjStorageClient>(
                std::make_shared<Aws::S3::S3Client>(S3ClientMockGetError()));

        rowset.rowset_meta()->set_num_segments(1);
        rowset.rowset_meta()->set_remote_storage_resource(storage_resource);

        std::vector<segment_v2::SegmentSharedPtr> segments;
        Status st = rowset.load_segments(&segments);
        ASSERT_FALSE(st.ok());
    }

    // get error data
    {
        Aws::Auth::AWSCredentials aws_cred("ak", "sk");
        Aws::Client::ClientConfiguration aws_config;
        client = std::make_shared<io::S3ObjStorageClient>(
                std::make_shared<Aws::S3::S3Client>(S3ClientMockGetErrorData()));

        rowset.rowset_meta()->set_num_segments(1);
        rowset.rowset_meta()->set_remote_storage_resource(storage_resource);

        std::vector<segment_v2::SegmentSharedPtr> segments;
        Status st = rowset.load_segments(&segments);
        ASSERT_FALSE(st.ok());
    }
}

TEST_F(BetaRowsetTest, AddToBinlogTest) {
    RowsetMetaSharedPtr rowset_meta = std::make_shared<RowsetMeta>();
    BetaRowset rowset(nullptr, rowset_meta, "");
    std::string resource_id = "10000";
    Status s = rowset.add_to_binlog();
    ASSERT_TRUE(s.ok()) << "first add_to_binlog(): " << s;
    s = rowset.add_to_binlog();
    ASSERT_TRUE(s.ok()) << "second add_to_binlog(): " << s;
}

TEST_F(BetaRowsetTest, PersistInvertedIndexStorageFormatInRowsetMeta) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);

    RowsetWriterContext context;
    create_rowset_writer_context(tablet_schema, &context);
    context.inverted_index_storage_format = InvertedIndexStorageFormatPB::SNII;

    context.persist_inverted_index_storage_format = false;
    TestBetaRowsetWriter disabled_writer;
    ASSERT_TRUE(disabled_writer.init(context).ok());
    EXPECT_FALSE(disabled_writer.rowset_meta()->has_inverted_index_storage_format());

    context.persist_inverted_index_storage_format = true;
    TestBetaRowsetWriter enabled_writer;
    ASSERT_TRUE(enabled_writer.init(context).ok());
    ASSERT_TRUE(enabled_writer.rowset_meta()->has_inverted_index_storage_format());
    EXPECT_EQ(InvertedIndexStorageFormatPB::SNII,
              enabled_writer.rowset_meta()->inverted_index_storage_format());

    context.inverted_index_storage_format.reset();
    TestBetaRowsetWriter missing_format_writer;
    ASSERT_TRUE(missing_format_writer.init(context).ok());
    EXPECT_FALSE(missing_format_writer.rowset_meta()->has_inverted_index_storage_format());
}

TEST_F(BetaRowsetTest, GetIndexFileNames) {
    // v1
    {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "key_index", 0,
                         "INT", "key");
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001, "v1_index", 1,
                         "STRING", "v1");
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V1);
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);

        auto rowset_meta = std::make_shared<RowsetMeta>();
        init_rs_meta(rowset_meta, 1, 1);
        rowset_meta->set_num_segments(2);

        BetaRowset rowset(tablet_schema, rowset_meta, "");
        auto file_names = rowset.get_index_file_names();
        ASSERT_EQ(file_names[0], "540085_0_10000.idx");
        ASSERT_EQ(file_names[1], "540085_0_10001.idx");
        ASSERT_EQ(file_names[2], "540085_1_10000.idx");
        ASSERT_EQ(file_names[3], "540085_1_10001.idx");
    }

    // v2
    {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(KeysType::DUP_KEYS);
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "key_index", 0,
                         "INT", "key");
        construct_column(schema_pb.add_column(), schema_pb.add_index(), 10001, "v1_index", 1,
                         "STRING", "v1");
        schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V2);
        auto tablet_schema = std::make_shared<TabletSchema>();
        tablet_schema->init_from_pb(schema_pb);

        auto rowset_meta = std::make_shared<RowsetMeta>();
        init_rs_meta(rowset_meta, 1, 1);
        rowset_meta->set_num_segments(2);

        BetaRowset rowset(tablet_schema, rowset_meta, "");
        auto file_names = rowset.get_index_file_names();
        ASSERT_EQ(file_names[0], "540085_0.idx");
        ASSERT_EQ(file_names[1], "540085_1.idx");
    }
}

TEST_F(BetaRowsetTest, SegmentViewUsesRealSegmentId) {
    TabletSchemaPB schema_pb;
    schema_pb.set_keys_type(KeysType::DUP_KEYS);
    schema_pb.set_inverted_index_storage_format(InvertedIndexStorageFormatPB::V1);
    construct_column(schema_pb.add_column(), schema_pb.add_index(), 10000, "key_index", 0, "INT",
                     "key");
    auto tablet_schema = std::make_shared<TabletSchema>();
    tablet_schema->init_from_pb(schema_pb);

    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    rowset_meta->set_segment_ids({100, 102, 105});

    BetaRowset rowset(tablet_schema, rowset_meta, kTestDir);
    auto first_seg_path = rowset.segment(0).path();
    ASSERT_TRUE(first_seg_path.has_value()) << first_seg_path.error();
    EXPECT_EQ(first_seg_path.value(), kTestDir + "/540085_100.dat");

    auto seg = rowset.segment(1);
    EXPECT_EQ(seg.pos(), 1);
    EXPECT_EQ(seg.id(), 102);
    EXPECT_EQ(seg.file_name(), "540085_102.dat");

    auto seg_path = seg.path();
    ASSERT_TRUE(seg_path.has_value()) << seg_path.error();
    EXPECT_EQ(seg_path.value(), kTestDir + "/540085_102.dat");
    EXPECT_EQ(seg.file_cache_key(), segment_v2::Segment::file_cache_key("540085", 102));

    auto delete_bitmap_key = seg.delete_bitmap_key(7);
    EXPECT_EQ(std::get<0>(delete_bitmap_key), rowset.rowset_id());
    EXPECT_EQ(std::get<1>(delete_bitmap_key), 102);
    EXPECT_EQ(std::get<2>(delete_bitmap_key), 7);

    auto row_location = seg.row_location(10);
    EXPECT_EQ(row_location.rowset_id, rowset.rowset_id());
    EXPECT_EQ(row_location.segment_id, 102);
    EXPECT_EQ(row_location.row_id, 10);

    auto index_file_names = seg.index_file_names();
    ASSERT_EQ(index_file_names.size(), 1);
    EXPECT_EQ(index_file_names[0], "540085_102_10000.idx");

    auto index_file_cache_key = seg.index_file_cache_key(*tablet_schema->inverted_indexes()[0]);
    ASSERT_TRUE(index_file_cache_key.has_value()) << index_file_cache_key.error();
    EXPECT_EQ(index_file_cache_key.value(), kTestDir + "/540085_102_10000");
}

TEST_F(BetaRowsetTest, RowsetInfoShowsExplicitSegmentIds) {
    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    rowset_meta->set_num_segments(3);
    rowset_meta->set_segments_overlap(NONOVERLAPPING);

    BetaRowset rowset(nullptr, rowset_meta, "");
    std::string legacy_rowset_info = rowset.get_rowset_info_str();
    EXPECT_EQ(legacy_rowset_info.find(" []"), std::string::npos);

    rowset_meta->set_segment_ids({100, 101, 200});
    EXPECT_EQ(rowset.get_rowset_info_str(), legacy_rowset_info + " [100,101,200]");
}

TEST_F(BetaRowsetTest, TmpRowsetUsesCompletedSegmentIds) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);
    RowsetWriterContext writer_context;
    create_rowset_writer_context(tablet_schema, &writer_context);

    EngineOptions options;
    StorageEngine engine(options);
    BetaRowsetWriterForTest writer(engine);
    ASSERT_TRUE(writer.init(writer_context).ok());

    SegmentStatistics segment_statistics;
    segment_statistics.row_num = 10;
    ASSERT_TRUE(writer.add_segment(6, segment_statistics).ok());
    ASSERT_TRUE(writer.add_segment(2, segment_statistics).ok());

    RowsetSharedPtr tmp_rowset;
    ASSERT_TRUE(writer.build_tmp(tmp_rowset).ok());
    ASSERT_NE(tmp_rowset, nullptr);
    EXPECT_EQ(tmp_rowset->num_segments(), 2);
    EXPECT_EQ(TEST_TRY(tmp_rowset->rowset_meta()->position_of(2)), 0);
    EXPECT_EQ(TEST_TRY(tmp_rowset->rowset_meta()->position_of(6)), 1);
    EXPECT_EQ(tmp_rowset->rowset_meta()->segment_id(0), 2);
    EXPECT_EQ(tmp_rowset->rowset_meta()->segment_id(1), 6);

    auto* beta_rowset = static_cast<BetaRowset*>(tmp_rowset.get());
    segment_v2::SegmentSharedPtr segment;
    for (int64_t seg_id : {3, 7}) {
        auto status = beta_rowset->load_segment(seg_id, nullptr, &segment);
        EXPECT_TRUE(status.is<NOT_FOUND>()) << status;
        EXPECT_EQ(segment, nullptr);
    }
}

TEST_F(BetaRowsetTest, GetSegmentNumRowsFromMeta) {
    // Test getting segment rows from rowset meta (new version data)
    // This test verifies that when segment_rows is present in rowset meta,
    // it uses the cached data directly without loading segments
    auto tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);

    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    rowset_meta->set_num_segments(3);

    // Set segment rows in rowset meta (simulating new version data)
    std::vector<uint32_t> expected_segment_rows = {100, 200, 300};
    rowset_meta->set_num_segment_rows(expected_segment_rows);

    auto rowset = std::make_shared<BetaRowset>(tablet_schema, rowset_meta, "");

    // Use sync point to verify code path
    auto sp = SyncPoint::get_instance();
    bool used_meta_path = false;
    bool used_footer_path = false;

    sp->set_call_back("BetaRowset::get_segment_num_rows:use_segment_rows_from_meta",
                      [&](auto&& args) { used_meta_path = true; });

    sp->set_call_back("BetaRowset::get_segment_num_rows:load_from_segment_footer",
                      [&](auto&& args) { used_footer_path = true; });

    sp->enable_processing();

    std::vector<uint32_t> segment_rows;
    Status st = rowset->get_segment_num_rows(&segment_rows, false, &_stats);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(segment_rows.size(), 3);
    ASSERT_EQ(segment_rows[0], 100);
    ASSERT_EQ(segment_rows[1], 200);
    ASSERT_EQ(segment_rows[2], 300);

    // Verify that we used the meta path and not the footer path
    ASSERT_TRUE(used_meta_path);
    ASSERT_FALSE(used_footer_path);

    // Test calling get_segment_num_rows twice to verify cache works
    used_meta_path = false;
    used_footer_path = false;
    std::vector<uint32_t> segment_rows_2;
    st = rowset->get_segment_num_rows(&segment_rows_2, false, &_stats);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(segment_rows_2.size(), 3);
    ASSERT_EQ(segment_rows_2[0], 100);
    ASSERT_EQ(segment_rows_2[1], 200);
    ASSERT_EQ(segment_rows_2[2], 300);

    EXPECT_FALSE(used_meta_path);
    EXPECT_FALSE(used_footer_path);

    sp->clear_all_call_backs();
    sp->disable_processing();
    sp->clear_trace();
}

TEST_F(BetaRowsetTest, GetSegmentNumRowsEmptyMeta) {
    // Test when rowset meta has no segment rows (old version data)
    // In this case, it should try to load segments from segment footer
    auto tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);

    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    rowset_meta->set_num_segments(2);
    // segment_rows is empty (simulating old version data)

    auto rowset = std::make_shared<BetaRowset>(tablet_schema, rowset_meta, "");

    // Use sync point to verify code path
    auto sp = SyncPoint::get_instance();
    bool used_meta_path = false;
    bool used_footer_path = false;

    sp->set_call_back("BetaRowset::get_segment_num_rows:use_segment_rows_from_meta",
                      [&](auto&& args) { used_meta_path = true; });

    sp->set_call_back("BetaRowset::get_segment_num_rows:load_from_segment_footer",
                      [&](auto&& args) { used_footer_path = true; });

    sp->enable_processing();

    std::vector<uint32_t> segment_rows;
    Status st = rowset->get_segment_num_rows(&segment_rows, false, &_stats);

    // Since we don't have actual segment files, it will fail to load segments
    // But the important thing is to verify it tried to load from footer
    ASSERT_TRUE(used_footer_path);
    ASSERT_FALSE(used_meta_path);

    sp->clear_all_call_backs();
    sp->disable_processing();
    sp->clear_trace();
}

TEST_F(BetaRowsetTest, GetSegmentNumRowsCorruptedMeta) {
    // Test when segment_rows size doesn't match segment count
    // This simulates a corrupted rowset meta
    auto tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);

    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    rowset_meta->set_num_segments(3);

    // Set segment rows with wrong size (should be 3 but only has 2)
    std::vector<uint32_t> wrong_segment_rows = {100, 200};
    rowset_meta->set_num_segment_rows(wrong_segment_rows);

    auto rowset = std::make_shared<BetaRowset>(tablet_schema, rowset_meta, "");

    // Use sync point to verify code path
    auto sp = SyncPoint::get_instance();
    bool used_meta_path = false;
    bool used_footer_path = false;

    sp->set_call_back("BetaRowset::get_segment_num_rows:use_segment_rows_from_meta",
                      [&](auto&& args) { used_meta_path = true; });

    sp->set_call_back("BetaRowset::get_segment_num_rows:load_from_segment_footer",
                      [&](auto&& args) { used_footer_path = true; });

    sp->enable_processing();

    std::vector<uint32_t> segment_rows;
    Status st = rowset->get_segment_num_rows(&segment_rows, false, &_stats);

    // When segment_rows size doesn't match, it should fall back to loading from footer
    ASSERT_FALSE(used_meta_path);
    ASSERT_TRUE(used_footer_path);

    sp->clear_all_call_backs();
    sp->disable_processing();
    sp->clear_trace();
}

TEST_F(BetaRowsetTest, GetSegmentNumRowsRetryAfterFailure) {
    // A failed load must not be cached. The rowset lives as long as its tablet version, so a
    // cached transient error (e.g. S3 SlowDown) would fail every later caller, such as compaction.
    auto tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);

    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    // Use a dedicated rowset id so that no segment of other tests can be hit in segment cache.
    RowsetId rowset_id;
    rowset_id.init(540099);
    rowset_meta->set_rowset_id(rowset_id);
    rowset_meta->set_num_segments(2);
    // No segment rows in meta and no segment files, so loading from segment footer fails.

    auto rowset = std::make_shared<BetaRowset>(tablet_schema, rowset_meta, "");

    auto sp = SyncPoint::get_instance();
    int meta_path_count = 0;
    int footer_path_count = 0;

    sp->set_call_back("BetaRowset::get_segment_num_rows:use_segment_rows_from_meta",
                      [&](auto&& args) { meta_path_count++; });

    sp->set_call_back("BetaRowset::get_segment_num_rows:load_from_segment_footer",
                      [&](auto&& args) { footer_path_count++; });

    sp->enable_processing();

    std::vector<uint32_t> segment_rows;
    Status st = rowset->get_segment_num_rows(&segment_rows, false, &_stats);
    ASSERT_FALSE(st.ok());
    ASSERT_EQ(footer_path_count, 1);

    // The failure is not cached, so the next call loads again and succeeds.
    rowset_meta->set_num_segment_rows({100, 200});
    st = rowset->get_segment_num_rows(&segment_rows, false, &_stats);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(segment_rows, (std::vector<uint32_t> {100, 200}));
    ASSERT_EQ(meta_path_count, 1);

    // The success is cached, so the following call does not load again.
    std::vector<uint32_t> segment_rows_2;
    st = rowset->get_segment_num_rows(&segment_rows_2, false, &_stats);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(segment_rows_2, (std::vector<uint32_t> {100, 200}));
    ASSERT_EQ(meta_path_count, 1);
    ASSERT_EQ(footer_path_count, 1);

    sp->clear_all_call_backs();
    sp->disable_processing();
    sp->clear_trace();
}

TEST_F(BetaRowsetTest, GetNumSegmentRowsAPI) {
    // Test the simple get_num_segment_rows API (without loading)
    auto tablet_schema = std::make_shared<TabletSchema>();
    create_tablet_schema(tablet_schema);

    auto rowset_meta = std::make_shared<RowsetMeta>();
    init_rs_meta(rowset_meta, 1, 1);
    rowset_meta->set_num_segments(3);

    std::vector<uint32_t> expected_segment_rows = {100, 200, 300};
    rowset_meta->set_num_segment_rows(expected_segment_rows);

    auto rowset = std::make_shared<BetaRowset>(tablet_schema, rowset_meta, "");

    std::vector<uint32_t> segment_rows;
    rowset->get_num_segment_rows(&segment_rows);
    ASSERT_EQ(segment_rows.size(), 3);
    ASSERT_EQ(segment_rows[0], 100);
    ASSERT_EQ(segment_rows[1], 200);
    ASSERT_EQ(segment_rows[2], 300);
}

// A merge-on-write SELECT ... ORDER BY k1 LIMIT n is read by a storage TopN, which merges the
// overlapping segments of a rowset by the ORDER BY prefix (read_orderby_key_columns). Rows equal
// on k1 are different keys, so the merge keeps all of them although the table is UNIQUE_KEYS:
// one load wrote (k1 = i, k2 = i) into the first segment and (k1 = i, k2 = i + 20) into the
// second, and all 40 rows come back in k1 order.
TEST_F(BetaRowsetTest, OrderByKeyPrefixMergeKeepsRowsEqualOnThePrefix) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    create_unique_tablet_schema(tablet_schema);
    std::vector<std::vector<std::array<int32_t, 3>>> segments(2);
    std::vector<std::pair<int32_t, int32_t>> expected_keys;
    for (int32_t i = 0; i < 20; ++i) {
        segments[0].push_back({i, i, i});
        segments[1].push_back({i, i + 20, i + 20});
        expected_keys.emplace_back(i, i);
        expected_keys.emplace_back(i, i + 20);
    }
    EngineOptions options;
    StorageEngine engine(options);
    RowsetSharedPtr rowset;
    ASSERT_NO_FATAL_FAILURE(
            write_overlapping_rowset(engine, tablet_schema, 10100, segments, &rowset));
    ASSERT_TRUE(rowset->is_segments_overlapping());

    std::vector<uint32_t> orderby_key_columns {0};
    auto context = unique_merge_context(*tablet_schema, &orderby_key_columns);
    auto keys = read_keys(rowset.get(), context);
    EXPECT_TRUE(std::ranges::is_sorted(keys, {}, &std::pair<int32_t, int32_t>::first));
    // Rows equal on k1 come out in either order.
    std::ranges::sort(keys);
    EXPECT_EQ(keys, expected_keys);
}

// A merge by the whole key keeps one row of each key that both overlapping segments of a
// UNIQUE_KEYS rowset hold.
TEST_F(BetaRowsetTest, WholeKeyMergeKeepsOneRowPerKey) {
    auto tablet_schema = std::make_shared<TabletSchema>();
    create_unique_tablet_schema(tablet_schema);
    std::vector<std::vector<std::array<int32_t, 3>>> segments(2);
    std::vector<std::pair<int32_t, int32_t>> expected_keys;
    for (int32_t i = 0; i < 20; ++i) {
        segments[0].push_back({i, i, i});
        segments[1].push_back({i, i, i + 20});
        expected_keys.emplace_back(i, i);
    }
    EngineOptions options;
    StorageEngine engine(options);
    RowsetSharedPtr rowset;
    ASSERT_NO_FATAL_FAILURE(
            write_overlapping_rowset(engine, tablet_schema, 10101, segments, &rowset));
    ASSERT_TRUE(rowset->is_segments_overlapping());

    auto context = unique_merge_context(*tablet_schema, nullptr);
    EXPECT_EQ(read_keys(rowset.get(), context), expected_keys);
}

namespace {

struct ScopedKeyBoundsTruncationConfig {
    int32_t saved_threshold = config::segments_key_bounds_truncation_threshold;
    bool saved_random = config::random_segments_key_bounds_truncation;
    ScopedKeyBoundsTruncationConfig() {
        config::segments_key_bounds_truncation_threshold = -1;
        config::random_segments_key_bounds_truncation = false;
    }
    ~ScopedKeyBoundsTruncationConfig() {
        config::segments_key_bounds_truncation_threshold = saved_threshold;
        config::random_segments_key_bounds_truncation = saved_random;
    }
};

} // namespace

TEST_F(BetaRowsetTest, FirstKeyPruningSkipsDeleteBitmapLookups) {
    ScopedKeyBoundsTruncationConfig truncation_guard;
    auto schema = std::make_shared<TabletSchema>();
    create_unique_tablet_schema(schema);
    auto meta = std::make_shared<RowsetMeta>();
    init_rs_meta(meta, 2, 2);
    meta->set_rowset_id(UniqueRowsetIdGenerator(UniqueId::gen_uid()).next_id());
    meta->set_tablet_schema(schema);
    meta->set_segment_ids({10, 20, 30, 40});
    std::vector<KeyBoundsPB> bounds;
    for (int32_t k : {1, 2, 3, 4}) {
        RowCursor key;
        ASSERT_TRUE(key.init_scan_key(schema, {Field::create_field<TYPE_INT>(k)}).ok());
        auto& bound = bounds.emplace_back();
        key.encode_key<true>(bound.mutable_min_key(), 1);
        bound.set_max_key(bound.min_key());
    }
    meta->set_segments_key_bounds(bounds, false);
    auto rowset = std::make_shared<BetaRowset>(schema, meta, "");
    RowsetReaderSharedPtr reader;
    ASSERT_TRUE(rowset->create_reader(&reader).ok());

    // The split excludes 10, k1 >= 3 prunes 20, and only 30 has a delete visible at version 7.
    RowSetSplits split(reader);
    split.segment_offsets = {1, 4};
    std::vector<std::optional<RowCursor>> lower(1), upper(1);
    ASSERT_TRUE(lower[0].emplace().init_scan_key(schema, {Field::create_field<TYPE_INT>(3)}).ok());
    const std::vector<bool> inclusive {true};
    auto context = unique_merge_context(*schema, nullptr);
    context.lower_bound_keys = &lower;
    context.upper_bound_keys = &upper;
    context.is_lower_keys_included = &inclusive;
    context.is_upper_keys_included = &inclusive;
    context.enable_unique_key_merge_on_write = true;
    context.version = {0, 7};
    context.delete_bitmap = std::make_shared<DeleteBitmap>(meta->tablet_id());
    context.delete_bitmap->add({meta->rowset_id(), 30, 7}, 1);
    context.delete_bitmap->add({meta->rowset_id(), 30, 8}, 2);
    ASSERT_TRUE(reader->init(&context, split).ok());
    {
        std::vector<RowwiseIteratorUPtr> iterators;
        ASSERT_TRUE(reader->get_segment_iterators(&context, &iterators).ok());
        ASSERT_EQ(iterators.size(), 2);
        const auto& first = assert_cast<segment_v2::LazyInitSegmentIterator&>(*iterators[0]);
        const auto& second = assert_cast<segment_v2::LazyInitSegmentIterator&>(*iterators[1]);
        ASSERT_TRUE(first._read_options.delete_bitmap.contains(30));
        EXPECT_EQ(*first._read_options.delete_bitmap.at(30), roaring::Roaring {1});
        EXPECT_TRUE(second._read_options.delete_bitmap.empty());
    }

    // Once the iterators release their handles, the LRU snapshot includes even empty bitmaps.
    const auto cache = context.delete_bitmap->agg_cache_snapshot();
    std::vector<int64_t> cached_ids;
    for (auto segment : rowset->segments()) {
        if (cache.get(segment.delete_bitmap_key(7)) != nullptr) {
            cached_ids.push_back(segment.id());
        }
    }
    EXPECT_EQ(cached_ids, (std::vector<int64_t> {30, 40}));
}

TEST_F(BetaRowsetTest, FirstKeyPruningKeepsSegmentPositions) {
    ScopedKeyBoundsTruncationConfig truncation_guard;
    auto schema = std::make_shared<TabletSchema>();
    create_tablet_schema(schema);
    using KeyValues = std::initializer_list<std::optional<int32_t>>;
    auto make_key = [&](KeyValues values) {
        OlapTuple tuple;
        for (auto value : values) {
            if (value) {
                tuple.add_field(Field::create_field<TYPE_INT>(*value));
            } else {
                tuple.add_null();
            }
        }
        RowCursor key;
        EXPECT_TRUE(key.init(schema, tuple).ok());
        return key;
    };
    auto segment_bounds = [&](std::optional<int32_t> first) {
        KeyBoundsPB bounds;
        make_key({first, 0}).encode_key<true>(bounds.mutable_min_key(), 2);
        make_key({first, 9}).encode_key<true>(bounds.mutable_max_key(), 2);
        return bounds;
    };
    auto meta = std::make_shared<RowsetMeta>();
    init_rs_meta(meta, 2, 2);
    meta->set_tablet_schema(schema);
    meta->set_num_segments(3);
    meta->set_segment_ids({10, 20, 30});
    const std::vector<KeyBoundsPB> bounds {segment_bounds(std::nullopt), segment_bounds(-2),
                                           segment_bounds(5)};

    auto make_keys = [&](std::initializer_list<KeyValues> keys) {
        std::vector<std::optional<RowCursor>> result;
        for (auto key : keys) {
            if (key.size() == 0) {
                result.emplace_back();
            } else {
                result.emplace_back(make_key(key));
            }
        }
        return result;
    };
    auto expect_ids = [&](std::initializer_list<KeyValues> lower_values,
                          std::initializer_list<KeyValues> upper_values,
                          const std::vector<bool>& include_lower,
                          const std::vector<bool>& include_upper,
                          const std::vector<uint64_t>& expected,
                          std::pair<int64_t, int64_t> segment_offsets = {0, 0}) {
        auto lower = make_keys(lower_values);
        auto upper = make_keys(upper_values);
        RowsetReaderContext context;
        OlapReaderStatistics stats;
        context.stats = &stats;
        context.read_schema = std::make_shared<ReadSchema>(schema->columns());
        context.lower_bound_keys = &lower;
        context.upper_bound_keys = &upper;
        context.is_lower_keys_included = &include_lower;
        context.is_upper_keys_included = &include_upper;
        auto rowset = std::make_shared<BetaRowset>(schema, meta, "");
        RowsetReaderSharedPtr reader;
        ASSERT_TRUE(rowset->create_reader(&reader).ok());
        RowSetSplits split(reader);
        split.segment_offsets = segment_offsets;
        ASSERT_TRUE(reader->init(&context, split).ok());
        std::vector<RowwiseIteratorUPtr> iterators;
        ASSERT_TRUE(reader->get_segment_iterators(&context, &iterators).ok());
        std::vector<uint64_t> ids;
        for (const auto& iter : iterators) {
            ids.push_back(iter->data_id());
        }
        EXPECT_EQ(ids, expected);
        const auto [start, end] = segment_offsets;
        const auto candidates = start == end ? meta->num_segments() : end - start;
        EXPECT_EQ(stats.segments_pruned_by_key_bounds,
                  candidates - static_cast<int64_t>(expected.size()));
    };

    // Same non-MoW query: three candidates without pruning, one with complete per-segment bounds.
    meta->set_segments_key_bounds({}, false);
    expect_ids({{-2}}, {{-2}}, {true}, {true}, {10, 20, 30});
    meta->set_segments_key_bounds(bounds, false);
    expect_ids({{-2}}, {{-2}}, {true}, {true}, {20});
    expect_ids({{-2}, {std::nullopt}}, {{-2}, {std::nullopt}}, {true, true}, {true, true},
               {10, 20});
    expect_ids({{-2}}, {{}}, {false}, {false}, {30});
    expect_ids({{-2, 5}}, {{}}, {false}, {false}, {20, 30});
    expect_ids({{}}, {{-2, 5}}, {false}, {false}, {10, 20});
    expect_ids({}, {}, {}, {}, {10, 20, 30});

    TabletSchemaPB incompatible;
    schema->to_schema_pb(&incompatible);
    incompatible.mutable_column(0)->set_unique_id(9);
    meta->set_tablet_schema(incompatible);
    expect_ids({{-2}}, {{-2}}, {true}, {true}, {10, 20, 30});
    meta->set_tablet_schema(schema);

    auto short_prefix = bounds;
    short_prefix[1].mutable_max_key()->resize(2);
    meta->set_segments_key_bounds(short_prefix, false);
    expect_ids({{5}}, {{5}}, {true}, {true}, {20, 30});

    // Aggregate bounds can reject the rowset, but cannot eliminate positions within it.
    meta->set_segments_key_bounds(bounds, true);
    expect_ids({{-2}}, {{-2}}, {true}, {true}, {10, 20, 30});
    expect_ids({{6}}, {{}}, {true}, {false}, {});
    expect_ids({{6}}, {{}}, {true}, {false}, {}, {1, 2});

    // Five bytes retain the first INT (marker + four bytes), but not the whole key.
    config::segments_key_bounds_truncation_threshold = 5;
    meta->set_segments_key_bounds(bounds, false);
    ASSERT_TRUE(meta->is_segments_key_bounds_truncated());
    ASSERT_EQ(meta->get_segments_key_bounds().Get(1).max_key().size(), 5);
    const auto suffix_truncated = meta->get_segments_key_bounds().Get(1);
    expect_ids({{-2}}, {{-2}}, {true}, {true}, {20});
    expect_ids({{std::nullopt}}, {{std::nullopt}}, {true}, {true}, {10});

    config::segments_key_bounds_truncation_threshold = -1;
    meta->set_segments_key_bounds(short_prefix, false);
    expect_ids({{5}}, {{5}}, {true}, {true}, {20, 30});

    // If 5's maximum was truncated to the normal marker before aggregation, 0's
    // complete maximum wins the byte comparison. It must not reject a lookup for 5.
    auto mixed = bounds;
    mixed[0] = segment_bounds(0);
    mixed[2].mutable_max_key()->resize(1);
    meta->set_segments_key_bounds(mixed, true);
    ASSERT_EQ(meta->get_segments_key_bounds().Get(0).max_key(), mixed[0].max_key());
    expect_ids({{5}}, {{5}}, {true}, {true}, {10, 20, 30});
    // The minimum remains a lower bound and can exclude k1 < -2, but not k1 <= -2.
    expect_ids({{}}, {{-2}}, {false}, {false}, {});
    expect_ids({{}}, {{-2}}, {false}, {true}, {10, 20, 30});

    // A single-segment aggregate cannot hide a different segment's maximum.
    meta->set_num_segments(1);
    meta->set_segment_ids({20});
    meta->set_segments_key_bounds({suffix_truncated}, true);
    expect_ids({{-2}}, {{}}, {false}, {false}, {});
    expect_ids({{-2}}, {{}}, {true}, {false}, {20});
}

namespace {

struct FirstKeyPruningProbe {
    const TabletSchemaSPtr& schema;
    const RowsetMetaSharedPtr& meta;
    const IColumn& column;

    void expect_ids(std::optional<size_t> lower, std::optional<size_t> upper, bool inclusive,
                    const std::vector<uint64_t>& expected,
                    const TabletSchemaSPtr& scan_schema) const {
        auto endpoint = [&](std::optional<size_t> row,
                            std::vector<std::optional<RowCursor>>& result) -> Status {
            if (!row) {
                return Status::OK();
            }
            Field field;
            column.get(*row, field);
            return result[0].emplace().init_scan_key(scan_schema, {std::move(field)});
        };
        const size_t range_count = lower || upper ? 1 : 0;
        std::vector<std::optional<RowCursor>> lower_keys(range_count), upper_keys(range_count);
        ASSERT_TRUE(endpoint(lower, lower_keys).ok());
        ASSERT_TRUE(endpoint(upper, upper_keys).ok());
        const std::vector<bool> included(range_count, inclusive);
        RowsetReaderContext context;
        context.read_schema = std::make_shared<ReadSchema>(schema->columns());
        context.lower_bound_keys = &lower_keys;
        context.upper_bound_keys = &upper_keys;
        context.is_lower_keys_included = &included;
        context.is_upper_keys_included = &included;
        auto rowset = std::make_shared<BetaRowset>(schema, meta, "");
        RowsetReaderSharedPtr reader;
        ASSERT_TRUE(rowset->create_reader(&reader).ok());
        std::vector<RowwiseIteratorUPtr> iterators;
        ASSERT_TRUE(reader->get_segment_iterators(&context, &iterators).ok());
        std::vector<uint64_t> ids;
        for (const auto& iter : iterators) {
            ids.push_back(iter->data_id());
        }
        EXPECT_EQ(ids, expected);
    }
};

} // namespace

TEST_F(BetaRowsetTest, FirstKeyPruningWithTypedBounds) {
    ScopedKeyBoundsTruncationConfig truncation_guard;
    struct KeyCase {
        const char* type;
        int length;
        std::string_view low;
        std::string_view high;
        int precision = 0;
        int scale = 0;
    };
    constexpr KeyCase cases[] = {
            {.type = "BOOLEAN", .length = 1, .low = "0", .high = "1"},
            {.type = "DATE", .length = 3, .low = "1999-12-31", .high = "2000-01-01"},
            {.type = "DATEV2", .length = 4, .low = "1999-12-31", .high = "2000-01-01"},
            {.type = "DATETIME",
             .length = 8,
             .low = "2000-01-01 00:00:00",
             .high = "2000-01-01 00:00:01"},
            {.type = "DATETIMEV2",
             .length = 8,
             .low = "2000-01-01 00:00:00.000001",
             .high = "2000-01-01 00:00:00.000002",
             .scale = 6},
            {.type = "DECIMAL",
             .length = 12,
             .low = "-0.000000001",
             .high = "0.000000001",
             .precision = 27,
             .scale = 9},
            {.type = "DECIMAL32",
             .length = 4,
             .low = "-1.23",
             .high = "0.01",
             .precision = 9,
             .scale = 2},
            {.type = "DECIMAL64",
             .length = 8,
             .low = "-1234567890123.00001",
             .high = "0.00001",
             .precision = 18,
             .scale = 5},
            {.type = "DECIMAL128I",
             .length = 16,
             .low = "-12345678901234567890123456789012.123456",
             .high = "0.000001",
             .precision = 38,
             .scale = 6},
            {.type = "DECIMAL256",
             .length = 32,
             .low = "-1234567890123456789012345678901234567890.12345678",
             .high = "1234567890123456789012345678901234567890.12345678",
             .precision = 76,
             .scale = 8},
            {.type = "CHAR", .length = 8, .low = "", .high = "a "},
    };
    for (const auto& spec : cases) {
        SCOPED_TRACE(spec.type);
        auto schema = std::make_shared<TabletSchema>();
        create_tablet_schema(schema);
        TabletSchemaPB pb;
        schema->to_schema_pb(&pb);
        auto* first = pb.mutable_column(0);
        first->set_type(spec.type);
        first->set_length(spec.length);
        first->set_index_length(spec.length);
        first->set_precision(spec.precision);
        first->set_frac(spec.scale);
        schema->init_from_pb(pb);

        // Encode metadata from storage columns, not from the query's RowCursor.
        Block block = schema->create_storage_block();
        const bool is_char = std::string_view(spec.type) == "CHAR";
        {
            auto guard = block.mutate_columns_scoped();
            auto& cols = guard.mutable_columns();
            const auto serde = guard.get_datatype_by_position(0)->get_serde();
            cols[0]->insert_default();
            for (auto literal : {spec.low, spec.high}) {
                StringRef value(literal.data(), literal.size());
                const auto status = serde->from_string_strict_mode(value, *cols[0], {});
                ASSERT_TRUE(status.ok()) << status;
            }
            if (is_char) {
                cols[0]->insert_data("a\0b", 3);
                cols[0]->insert_data("a", 1);
            }
            cols[1]->insert_many_defaults(cols[0]->size());
            cols[2]->insert_many_defaults(cols[0]->size());
        }

        const auto& column = block.get_by_position(0).column;
        auto encoded = [&](size_t row) {
            return RowKeyEncoder(*schema, false)
                    .full_encode({column.get(), block.get_by_position(1).column.get()}, row);
        };
        auto bounds_for = [&](size_t row) {
            KeyBoundsPB bounds;
            bounds.set_min_key(encoded(row));
            bounds.set_max_key(bounds.min_key());
            return bounds;
        };
        auto meta = std::make_shared<RowsetMeta>();
        init_rs_meta(meta, 2, 2);
        meta->set_tablet_schema(schema);
        meta->set_num_segments(3);
        meta->set_segment_ids({10, 20, 30});
        const std::vector<KeyBoundsPB> bounds {bounds_for(0), bounds_for(1), bounds_for(2)};
        const FirstKeyPruningProbe probe {.schema = schema, .meta = meta, .column = *column};

        config::segments_key_bounds_truncation_threshold = spec.length + 1;
        meta->set_segments_key_bounds(bounds, false);
        ASSERT_TRUE(meta->is_segments_key_bounds_truncated());
        probe.expect_ids(2, 2, true, {30}, schema);
        probe.expect_ids(0, 0, true, {10}, schema);
        probe.expect_ids(std::nullopt, std::nullopt, true, {10, 20, 30}, schema);
        probe.expect_ids(1, std::nullopt, false,
                         is_char ? std::vector<uint64_t> {20, 30} : std::vector<uint64_t> {30},
                         schema);
        config::segments_key_bounds_truncation_threshold = spec.length;
        meta->set_segments_key_bounds(bounds, false);
        probe.expect_ids(2, 2, true, {20, 30}, schema);

        config::segments_key_bounds_truncation_threshold = -1;
        meta->set_segments_key_bounds(bounds, false);
        if (spec.scale > 0) {
            auto scan_schema = std::make_shared<TabletSchema>();
            const std::string_view type = spec.type;
            const bool scaled_integer = type.starts_with("DECIMAL") && type != "DECIMAL";
            auto* column_pb = pb.mutable_column(0);
            column_pb->set_frac(spec.scale - 1);
            scan_schema->init_from_pb(pb);
            probe.expect_ids(2, 2, true,
                             scaled_integer ? std::vector<uint64_t> {10, 20, 30}
                                            : std::vector<uint64_t> {30},
                             scan_schema);
            if (scaled_integer) {
                column_pb->set_frac(spec.scale);
                column_pb->set_precision(spec.precision - 1);
                scan_schema->init_from_pb(pb);
                probe.expect_ids(2, 2, true, {30}, scan_schema);
            }
        }
        if (is_char) {
            // A page that strips at the first NUL can return "a" for the stored "a\0b".
            // Its bounds therefore cannot rule out equality with "a" or discard a strict
            // range on a tie: the raw and stripped forms need not compare equal.
            meta->set_segments_key_bounds({bounds[0], bounds_for(3), bounds[2]}, false);
            probe.expect_ids(4, 4, true, {20}, schema);
            probe.expect_ids(4, std::nullopt, false, {20, 30}, schema);
            probe.expect_ids(std::nullopt, 4, false, {10, 20}, schema);
        }
        meta->set_segments_key_bounds({bounds[1], bounds[2], bounds[2]}, true);
        probe.expect_ids(0, 0, true, {}, schema);
        probe.expect_ids(2, 2, true, {10, 20, 30}, schema);
    }
}

} // namespace doris
