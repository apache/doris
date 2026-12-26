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

#include "storage/index/index_disk_usage.h"

#include <fmt/format.h>
#include <gen_cpp/Types_types.h>
#include <gen_cpp/olap_file.pb.h>
#include <gtest/gtest.h>

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "common/config.h"
#include "io/fs/file_reader.h"
#include "io/fs/local_file_system.h"
#include "io/io_common.h"
#include "runtime/exec_env.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/index_fs_directory.h"
#include "storage/index/index_writer.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/index/inverted/snii/format/dict_entry.h"
#include "storage/index/inverted/snii/reader/logical_index_reader.h"
#include "storage/index/inverted/snii/snii_query_test_util.h"
#include "storage/index/inverted/snii/writer/snii_compound_writer.h"
#include "storage/options.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/test_config.h"
#include "testutil/tmp_file_dirs_util.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/slice.h"

namespace doris::segment_v2 {

namespace {

const IndexDiskUsageRecord* find_record(const std::vector<IndexDiskUsageRecord>& records,
                                        int64_t index_id, IndexDiskUsageStructure structure) {
    for (const auto& record : records) {
        if (record.index_id == index_id && record.structure == structure) {
            return &record;
        }
    }
    return nullptr;
}

int64_t sum_total(const std::vector<IndexDiskUsageRecord>& records) {
    int64_t total = 0;
    for (const auto& record : records) {
        total += record.total_bytes;
    }
    return total;
}

} // namespace

TEST(IndexDiskUsageClassifyTest, ClassifiesCluceneFiles) {
    IndexDiskUsageRecord record;
    classify_clucene_file("_0.tis", 10, &record);
    classify_clucene_file("_0.tii", 1, &record);
    classify_clucene_file("_0.frq", 20, &record);
    classify_clucene_file("_0.prx", 30, &record);
    classify_clucene_file("_0.nrm", 4, &record);
    classify_clucene_file("_1.nrs", 3, &record);
    classify_clucene_file("_0.fnm", 5, &record);
    classify_clucene_file("segments_3", 6, &record);
    classify_clucene_file("segments.gen", 7, &record);
    classify_clucene_file("null_bitmap", 8, &record);
    EXPECT_EQ(IndexDiskUsageStructure::kTerm, record.structure);
    EXPECT_EQ(11, record.dict_bytes);
    EXPECT_EQ(20, record.posting_bytes);
    EXPECT_EQ(30, record.position_bytes);
    EXPECT_EQ(7, record.stats_bytes);
    EXPECT_EQ(26, record.other_bytes);
    EXPECT_EQ(94, record.total_bytes);
}

TEST(IndexDiskUsageClassifyTest, BkdFilesMarkBkdStructure) {
    IndexDiskUsageRecord record;
    classify_clucene_file("bkd", 100, &record);
    classify_clucene_file("bkd_meta", 10, &record);
    classify_clucene_file("bkd_index", 20, &record);
    classify_clucene_file("null_bitmap", 8, &record);
    EXPECT_EQ(IndexDiskUsageStructure::kBkd, record.structure);
    EXPECT_EQ(138, record.total_bytes);
}

class IndexDiskUsageCollectorTest : public ::testing::Test {
    // Puts back the TmpFileDirs that SetUp replaces; first member, so destroyed last.
    test::ScopedTmpFileDirs _tmp_file_dirs_scope;

protected:
    struct IndexSpec {
        TabletIndex index;
        int column_index;
        std::function<void(IndexColumnWriter*)> feed;
    };

    const std::string kTestDir = "./ut_dir/index_disk_usage_collector_test";

    void SetUp() override {
        auto st = io::global_local_filesystem()->delete_directory(kTestDir);
        ASSERT_TRUE(st.ok()) << st;
        st = io::global_local_filesystem()->create_directory(kTestDir);
        ASSERT_TRUE(st.ok()) << st;
        std::vector<StorePath> paths;
        paths.emplace_back(kTestDir, 1024);
        auto tmp_file_dirs = std::make_unique<TmpFileDirs>(paths);
        st = tmp_file_dirs->init();
        ASSERT_TRUE(st.ok()) << st;
        _tmp_file_dirs_scope.install(std::move(tmp_file_dirs));
    }

    void TearDown() override {
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
    }

    static TabletSchemaSPtr create_schema() {
        auto schema = std::make_shared<TabletSchema>();
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_num_short_key_columns(1);
        schema_pb.set_num_rows_per_row_block(1024);
        schema_pb.set_compress_kind(COMPRESS_NONE);
        schema_pb.set_next_column_unique_id(2);
        schema->init_from_pb(schema_pb);

        TabletColumn key;
        key.set_name("c1");
        key.set_type(FieldType::OLAP_FIELD_TYPE_INT);
        key.set_length(4);
        key.set_index_length(4);
        key.set_is_key(true);
        key.set_is_nullable(true);
        schema->append_column(key);

        TabletColumn text;
        text.set_name("c2");
        text.set_type(FieldType::OLAP_FIELD_TYPE_VARCHAR);
        text.set_length(65535);
        text.set_is_key(false);
        text.set_is_nullable(false);
        schema->append_column(text);
        return schema;
    }

    // The test schema plus a VARIANT column, whose extracted paths can have their own index files.
    static TabletSchemaSPtr create_variant_schema() {
        auto schema = create_schema();
        TabletColumn variant;
        variant.set_name("v");
        variant.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
        variant.set_is_key(false);
        variant.set_is_nullable(true);
        schema->append_column(variant);
        return schema;
    }

    static TabletIndex text_index(int64_t index_id, bool support_phrase) {
        TabletIndexPB index_pb;
        index_pb.set_index_type(IndexType::INVERTED);
        index_pb.set_index_id(index_id);
        index_pb.set_index_name("idx_text");
        index_pb.add_col_unique_id(1);
        (*index_pb.mutable_properties())["parser"] = "english";
        if (support_phrase) {
            (*index_pb.mutable_properties())["support_phrase"] = "true";
        }
        TabletIndex index;
        index.init_from_pb(index_pb);
        return index;
    }

    static TabletIndex numeric_index(int64_t index_id) {
        TabletIndexPB index_pb;
        index_pb.set_index_type(IndexType::INVERTED);
        index_pb.set_index_id(index_id);
        index_pb.set_index_name("idx_num");
        index_pb.add_col_unique_id(0);
        (*index_pb.mutable_properties())["type"] = "bkd";
        TabletIndex index;
        index.init_from_pb(index_pb);
        return index;
    }

    static TabletIndex ann_index(int64_t index_id) {
        TabletIndexPB index_pb;
        index_pb.set_index_type(IndexType::ANN);
        index_pb.set_index_id(index_id);
        index_pb.set_index_name("idx_ann");
        index_pb.add_col_unique_id(1);
        TabletIndex index;
        index.init_from_pb(index_pb);
        return index;
    }

    static TabletIndexPB path_index_pb(const std::string& suffix, int64_t index_id = 1) {
        TabletIndexPB index_pb;
        index_pb.set_index_type(IndexType::INVERTED);
        index_pb.set_index_id(index_id);
        index_pb.set_index_name("idx_text");
        index_pb.add_col_unique_id(1);
        (*index_pb.mutable_properties())["parser"] = "english";
        (*index_pb.mutable_properties())["support_phrase"] = "true";
        index_pb.set_index_suffix_name(suffix);
        return index_pb;
    }

    static TabletIndex path_index(const std::string& suffix, int64_t index_id = 1) {
        TabletIndex index;
        index.init_from_pb(path_index_pb(suffix, index_id));
        return index;
    }

    // Writes raw sub-files as the V1 index file of `index`, standing in for an index writer such
    // as the ANN one.
    static void write_v1_raw_index(const std::string& prefix, const std::string& rowset_id,
                                   const TabletIndex& index,
                                   const std::vector<std::pair<std::string, std::string>>& files) {
        IndexFileWriter writer(io::global_local_filesystem(), prefix, rowset_id, 0,
                               InvertedIndexStorageFormatPB::V1);
        auto directory = writer.open(&index);
        ASSERT_TRUE(directory.has_value()) << directory.error();
        for (const auto& [name, bytes] : files) {
            std::unique_ptr<lucene::store::IndexOutput> output(
                    directory.value()->createOutput(name.c_str()));
            output->writeBytes(reinterpret_cast<const uint8_t*>(bytes.data()),
                               static_cast<int32_t>(bytes.size()));
            output->close();
        }
        ASSERT_TRUE(writer.begin_close().ok());
        ASSERT_TRUE(writer.finish_close().ok());
    }

    static int64_t v1_file_size(const std::string& prefix, int64_t index_id,
                                const std::string& suffix) {
        int64_t size = 0;
        EXPECT_TRUE(io::global_local_filesystem()
                            ->file_size(InvertedIndexDescriptor::get_index_file_path_v1(
                                                prefix, index_id, suffix),
                                        &size)
                            .ok());
        return size;
    }

    static bool is_missing_file(const Status& status) {
        return status.is<ErrorCode::INVERTED_INDEX_FILE_NOT_FOUND>();
    }

    static void feed_text(IndexColumnWriter* writer) {
        std::vector<Slice> values = {Slice("hello world"), Slice("quick brown fox"),
                                     Slice("hello quick fox")};
        ASSERT_TRUE(
                writer->add_values(reinterpret_cast<const uint8_t*>(values.data()), values.size())
                        .ok());
    }

    static void feed_numbers(IndexColumnWriter* writer) {
        std::vector<int32_t> values = {42, 100, 42, 200};
        ASSERT_TRUE(
                writer->add_values(reinterpret_cast<const uint8_t*>(values.data()), values.size())
                        .ok());
    }

    // Writes the given indexes of one segment and returns the index path prefix.
    std::string write_segment(InvertedIndexStorageFormatPB format, const std::string& rowset_id,
                              const TabletSchemaSPtr& schema, std::vector<IndexSpec>* specs) {
        std::string prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
                fmt::format("{}/{}_0.dat", kTestDir, rowset_id))};
        auto fs = io::global_local_filesystem();
        io::FileWriterPtr file_writer;
        if (format != InvertedIndexStorageFormatPB::V1) {
            io::FileWriterOptions opts;
            EXPECT_TRUE(fs->create_file(InvertedIndexDescriptor::get_index_file_path_v2(prefix),
                                        &file_writer, &opts)
                                .ok());
        }
        IndexFileWriter index_file_writer(fs, prefix, rowset_id, 0, format, std::move(file_writer));
        std::vector<std::unique_ptr<IndexColumnWriter>> writers;
        for (auto& spec : *specs) {
            std::unique_ptr<IndexColumnWriter> writer;
            const TabletColumn& column = schema->column(spec.column_index);
            EXPECT_TRUE(IndexColumnWriter::create(&column, &writer, &index_file_writer, &spec.index)
                                .ok());
            spec.feed(writer.get());
            EXPECT_TRUE(writer->finish().ok());
            writers.push_back(std::move(writer));
        }
        EXPECT_TRUE(index_file_writer.begin_close().ok());
        EXPECT_TRUE(index_file_writer.finish_close().ok());
        return prefix;
    }

    static int64_t container_file_size(const std::string& prefix) {
        int64_t size = 0;
        EXPECT_TRUE(
                io::global_local_filesystem()
                        ->file_size(InvertedIndexDescriptor::get_index_file_path_v2(prefix), &size)
                        .ok());
        return size;
    }

    void check_text_index_with_positions(InvertedIndexStorageFormatPB format) {
        auto schema = create_schema();
        std::vector<IndexSpec> specs {
                {.index = text_index(1, true), .column_index = 1, .feed = feed_text}};
        const std::string prefix = write_segment(format, "rs_text", schema, &specs);

        IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema, format,
                                          /*tablet_id=*/1001);
        std::vector<IndexDiskUsageRecord> records;
        const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
        ASSERT_TRUE(st.ok()) << st;

        const IndexDiskUsageRecord* text = find_record(records, 1, IndexDiskUsageStructure::kTerm);
        ASSERT_NE(text, nullptr);
        EXPECT_GT(text->dict_bytes, 0);
        EXPECT_GT(text->posting_bytes, 0);
        EXPECT_GT(text->position_bytes, 0);
        EXPECT_EQ(text->total_bytes, text->dict_bytes + text->posting_bytes + text->position_bytes +
                                             text->stats_bytes + text->other_bytes);
        const IndexDiskUsageRecord* container =
                find_record(records, -1, IndexDiskUsageStructure::kContainer);
        ASSERT_NE(container, nullptr);
        EXPECT_GE(container->total_bytes, 0);
        EXPECT_EQ(container_file_size(prefix), sum_total(records));
    }

    // Enough rows that common terms get non-inline SNII postings with positions.
    static void feed_many_text(IndexColumnWriter* writer) {
        const std::vector<std::string> sentences = {"hello world", "quick brown fox",
                                                    "hello quick fox"};
        std::vector<std::string> storage;
        storage.reserve(1200);
        for (int i = 0; i < 1200; ++i) {
            storage.push_back(sentences[i % sentences.size()] + " doc" + std::to_string(i));
        }
        std::vector<Slice> values(storage.begin(), storage.end());
        ASSERT_TRUE(
                writer->add_values(reinterpret_cast<const uint8_t*>(values.data()), values.size())
                        .ok());
    }

    static std::vector<IndexDiskUsageRecord> collect_snii(const std::string& prefix,
                                                          const TabletSchemaSPtr& schema,
                                                          bool position_detail) {
        IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                          InvertedIndexStorageFormatPB::SNII, 1001);
        IndexDiskUsageOptions options;
        options.position_detail = position_detail;
        std::vector<IndexDiskUsageRecord> records;
        const Status st = collector.collect(options, &records);
        EXPECT_TRUE(st.ok()) << st;
        return records;
    }

    // Independently sums the position bytes of every pod_ref dictionary entry.
    static int64_t sum_pod_ref_prx_bytes(const std::string& prefix, const TabletIndex& index) {
        IndexFileReader reader(io::global_local_filesystem(), prefix,
                               InvertedIndexStorageFormatPB::SNII);
        const Status init_status = reader.init();
        if (!init_status.ok()) {
            ADD_FAILURE() << init_status;
            return -1;
        }
        auto logical = reader.open_snii_index(&index, nullptr,
                                              snii::reader::LogicalIndexOpenMode::kCompaction);
        if (!logical.has_value()) {
            ADD_FAILURE() << logical.error();
            return -1;
        }
        int64_t bytes = 0;
        std::vector<snii::format::DictEntry> entries;
        for (uint32_t block = 0; block < logical.value()->n_dict_blocks(); ++block) {
            uint64_t frq_base = 0;
            uint64_t prx_base = 0;
            const Status st =
                    logical.value()->decode_dict_block(block, &entries, &frq_base, &prx_base);
            if (!st.ok()) {
                ADD_FAILURE() << st;
                return -1;
            }
            for (const auto& entry : entries) {
                if (entry.kind == snii::format::DictEntryKind::kPodRef) {
                    bytes += static_cast<int64_t>(entry.prx_len);
                }
            }
        }
        return bytes;
    }
};

TEST_F(IndexDiskUsageCollectorTest, CollectV2TextIndexWithPositions) {
    check_text_index_with_positions(InvertedIndexStorageFormatPB::V2);
}

TEST_F(IndexDiskUsageCollectorTest, CollectV3TextIndexWithPositions) {
    check_text_index_with_positions(InvertedIndexStorageFormatPB::V3);
}

TEST_F(IndexDiskUsageCollectorTest, CollectV2DocsOnlyHasNoPositions) {
    auto schema = create_schema();
    std::vector<IndexSpec> specs {
            {.index = text_index(1, false), .column_index = 1, .feed = feed_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V2, "rs_docs", schema, &specs);

    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V2, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
    ASSERT_TRUE(st.ok()) << st;
    const IndexDiskUsageRecord* text = find_record(records, 1, IndexDiskUsageStructure::kTerm);
    ASSERT_NE(text, nullptr);
    EXPECT_EQ(0, text->position_bytes);
    EXPECT_GT(text->posting_bytes, 0);
}

TEST_F(IndexDiskUsageCollectorTest, CollectV2NumericIndexIsBkd) {
    auto schema = create_schema();
    std::vector<IndexSpec> specs {
            {.index = numeric_index(2), .column_index = 0, .feed = feed_numbers}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V2, "rs_num", schema, &specs);

    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V2, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
    ASSERT_TRUE(st.ok()) << st;
    const IndexDiskUsageRecord* bkd = find_record(records, 2, IndexDiskUsageStructure::kBkd);
    ASSERT_NE(bkd, nullptr);
    EXPECT_GT(bkd->total_bytes, 0);
    EXPECT_EQ(container_file_size(prefix), sum_total(records));
}

TEST_F(IndexDiskUsageCollectorTest, CollectFiltersIndexIds) {
    auto schema = create_schema();
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_text},
            {.index = numeric_index(2), .column_index = 0, .feed = feed_numbers}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V2, "rs_filter", schema, &specs);

    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V2, 1001);
    IndexDiskUsageOptions options;
    options.index_ids = {2};
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(options, &records);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(1U, records.size());
    EXPECT_EQ(2, records[0].index_id);
    EXPECT_EQ(IndexDiskUsageStructure::kBkd, records[0].structure);
}

// A segment may have no index file, for example when every ANN index skipped a segment too small
// to train, so a missing or empty container holds no index bytes.
TEST_F(IndexDiskUsageCollectorTest, CollectMissingContainerReportsNothing) {
    auto schema = create_schema();
    for (auto format : {InvertedIndexStorageFormatPB::V2, InvertedIndexStorageFormatPB::V3,
                        InvertedIndexStorageFormatPB::SNII}) {
        const std::string name = InvertedIndexStorageFormatPB_Name(format);
        const std::string prefix = kTestDir + "/missing_" + name + "_0";
        IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema, format,
                                          1001);
        std::vector<IndexDiskUsageRecord> records;
        const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
        ASSERT_TRUE(st.ok()) << name << ": " << st;
        EXPECT_TRUE(records.empty()) << name;
    }
}

TEST_F(IndexDiskUsageCollectorTest, CollectEmptyContainerReportsNothing) {
    auto schema = create_schema();
    const std::string prefix = kTestDir + "/empty_0";
    io::FileWriterPtr writer;
    ASSERT_TRUE(
            io::global_local_filesystem()
                    ->create_file(InvertedIndexDescriptor::get_index_file_path_v2(prefix), &writer)
                    .ok());
    ASSERT_TRUE(writer->close().ok());

    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V2, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_TRUE(records.empty());
}

TEST_F(IndexDiskUsageCollectorTest, CollectMissingV1IndexFileSkipsIndex) {
    auto schema = create_schema();
    schema->append_index(text_index(1, true));
    const std::string prefix = kTestDir + "/missing_v1_0";
    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V1, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_TRUE(records.empty());
}

// A file that the rowset meta records with its size was written, so losing it is reported instead
// of being taken for an index the segment skipped.
TEST_F(IndexDiskUsageCollectorTest, CollectMissingRecordedContainerFails) {
    auto schema = create_schema();
    InvertedIndexFileInfo file_info;
    file_info.set_index_size(4096);
    for (auto format : {InvertedIndexStorageFormatPB::V2, InvertedIndexStorageFormatPB::V3,
                        InvertedIndexStorageFormatPB::SNII}) {
        const std::string name = InvertedIndexStorageFormatPB_Name(format);
        IndexDiskUsageCollector collector(io::global_local_filesystem(),
                                          kTestDir + "/lost_" + name + "_0", schema, format, 1001,
                                          file_info);
        std::vector<IndexDiskUsageRecord> records;
        const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
        EXPECT_TRUE(is_missing_file(st)) << name << ": " << st;
        EXPECT_TRUE(records.empty()) << name;
    }
}

TEST_F(IndexDiskUsageCollectorTest, CollectMissingRecordedV1IndexFileFails) {
    auto schema = create_schema();
    schema->append_index(text_index(1, true));
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V1, "rs_v1_lost", schema, &specs);
    InvertedIndexFileInfo file_info;
    for (const char* suffix : {"", "v%2Ea"}) {
        auto* index_info = file_info.add_index_info();
        index_info->set_index_id(1);
        index_info->set_index_suffix(suffix);
        index_info->set_index_file_size(v1_file_size(prefix, 1, ""));
    }

    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V1, 1001, file_info);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
    EXPECT_TRUE(is_missing_file(st)) << st;
}

// A V1 rowset without index file info lists its ANN index files only in the schema.
TEST_F(IndexDiskUsageCollectorTest, CollectV1AnnIndexWithoutFileInfo) {
    for (bool with_text_index : {false, true}) {
        SCOPED_TRACE(with_text_index ? "mixed" : "ann only");
        const std::string rowset_id = with_text_index ? "rs_v1_ann_mixed" : "rs_v1_ann_only";
        auto schema = create_schema();
        std::string prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
                fmt::format("{}/{}_0.dat", kTestDir, rowset_id))};
        if (with_text_index) {
            schema->append_index(text_index(1, true));
            std::vector<IndexSpec> specs {
                    {.index = text_index(1, true), .column_index = 1, .feed = feed_text}};
            prefix = write_segment(InvertedIndexStorageFormatPB::V1, rowset_id, schema, &specs);
        }
        schema->append_index(ann_index(2));
        write_v1_raw_index(prefix, rowset_id, ann_index(2),
                           {{"ann.faiss", std::string(200, 'f')}, {"ann.ivfdata", "ivf"}});
        ASSERT_FALSE(testing::Test::HasFatalFailure());

        IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                          InvertedIndexStorageFormatPB::V1, 1001);
        std::vector<IndexDiskUsageRecord> records;
        const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
        ASSERT_TRUE(st.ok()) << st;
        const IndexDiskUsageRecord* ann = find_record(records, 2, IndexDiskUsageStructure::kAnn);
        ASSERT_NE(ann, nullptr);
        EXPECT_EQ(v1_file_size(prefix, 2, ""), ann->total_bytes);
        EXPECT_EQ(with_text_index ? 2U : 1U, records.size());
        if (with_text_index) {
            EXPECT_NE(find_record(records, 1, IndexDiskUsageStructure::kTerm), nullptr);
        }
    }
}

// A V1 rowset without index file info lists one schema index per extracted VARIANT path, so the
// schema fallback finds the path files.
TEST_F(IndexDiskUsageCollectorTest, CollectV1VariantPathFilesFromLegacyRowsetSchema) {
    TabletSchemaPB schema_pb;
    create_schema()->to_schema_pb(&schema_pb);
    const std::vector<std::string> suffixes {"", "v%2Ea", "v%2Eb"};
    for (const auto& suffix : suffixes) {
        *schema_pb.add_index() = path_index_pb(suffix);
    }
    auto schema = std::make_shared<TabletSchema>();
    schema->init_from_pb(schema_pb);
    std::vector<IndexSpec> specs;
    for (const auto& suffix : suffixes) {
        specs.push_back({.index = path_index(suffix), .column_index = 1, .feed = feed_text});
    }
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V1, "rs_v1_legacy_variant", schema, &specs);

    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V1, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(suffixes.size(), records.size());
    int64_t files_size = 0;
    for (size_t i = 0; i < suffixes.size(); ++i) {
        EXPECT_EQ(suffixes[i], records[i].index_suffix);
        EXPECT_EQ(IndexDiskUsageStructure::kTerm, records[i].structure);
        files_size += v1_file_size(prefix, 1, suffixes[i]);
    }
    EXPECT_EQ(files_size, sum_total(records));
}

TEST_F(IndexDiskUsageCollectorTest, CollectCorruptContainerFails) {
    auto schema = create_schema();
    const std::string prefix = kTestDir + "/corrupt_0";
    io::FileWriterPtr writer;
    ASSERT_TRUE(
            io::global_local_filesystem()
                    ->create_file(InvertedIndexDescriptor::get_index_file_path_v2(prefix), &writer)
                    .ok());
    ASSERT_TRUE(writer->append(Slice("not an inverted index container")).ok());
    ASSERT_TRUE(writer->close().ok());

    // SNII validates its tail, so a damaged file is reported as an error instead of a crash.
    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::SNII, 1001);
    std::vector<IndexDiskUsageRecord> records;
    EXPECT_FALSE(collector.collect(IndexDiskUsageOptions {}, &records).ok());
}

TEST_F(IndexDiskUsageCollectorTest, CollectV1TextIndex) {
    auto schema = create_schema();
    schema->append_index(text_index(1, true));
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V1, "rs_v1", schema, &specs);

    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V1, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(1U, records.size());
    EXPECT_EQ(1, records[0].index_id);
    EXPECT_EQ(IndexDiskUsageStructure::kTerm, records[0].structure);
    EXPECT_GT(records[0].dict_bytes, 0);
    EXPECT_GT(records[0].position_bytes, 0);
    int64_t file_size = 0;
    ASSERT_TRUE(io::global_local_filesystem()
                        ->file_size(InvertedIndexDescriptor::get_index_file_path_v1(prefix, 1, ""),
                                    &file_size)
                        .ok());
    EXPECT_EQ(file_size, records[0].total_bytes);
}

TEST_F(IndexDiskUsageCollectorTest, CollectSniiTextIndex) {
    auto schema = create_schema();
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_many_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::SNII, "rs_snii", schema, &specs);

    auto records = collect_snii(prefix, schema, /*position_detail=*/false);
    const IndexDiskUsageRecord* text = find_record(records, 1, IndexDiskUsageStructure::kTerm);
    ASSERT_NE(text, nullptr);
    EXPECT_GT(text->dict_bytes, 0);
    EXPECT_GT(text->posting_bytes, 0);
    EXPECT_GT(text->stats_bytes, 0);
    EXPECT_EQ(-1, text->position_bytes);
    const IndexDiskUsageRecord* container =
            find_record(records, -1, IndexDiskUsageStructure::kContainer);
    ASSERT_NE(container, nullptr);
    EXPECT_GE(container->total_bytes, 0);
    EXPECT_EQ(container_file_size(prefix), sum_total(records));
}

TEST_F(IndexDiskUsageCollectorTest, CollectSniiDocsOnlyHasNoPositions) {
    auto schema = create_schema();
    std::vector<IndexSpec> specs {
            {.index = text_index(1, false), .column_index = 1, .feed = feed_many_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::SNII, "rs_snii_docs", schema, &specs);

    auto records = collect_snii(prefix, schema, /*position_detail=*/false);
    const IndexDiskUsageRecord* text = find_record(records, 1, IndexDiskUsageStructure::kTerm);
    ASSERT_NE(text, nullptr);
    EXPECT_EQ(0, text->position_bytes);
    EXPECT_GT(text->posting_bytes, 0);
}

// Sparse norms count toward the index that owns them, as dense norms do, so the container keeps
// only its own bytes whichever form the norms take.
TEST_F(IndexDiskUsageCollectorTest, CollectSniiAttributesSparseNormsToTheIndex) {
    // Six rows of text among forty NULL rows, so the sparse norms are far smaller than the dense.
    auto feed_text_among_nulls = [](IndexColumnWriter* writer) {
        feed_text(writer);
        ASSERT_TRUE(writer->add_nulls(40).ok());
        feed_text(writer);
    };
    auto collect = [&](bool sparse, const std::string& rowset_id) {
        const bool debug_points_were_enabled = config::enable_debug_points;
        test::set_config(config::enable_debug_points, !sparse);
        DebugPoints::instance()->clear();
        if (!sparse) {
            DebugPoints::instance()->add("LogicalIndexWriter::build_norms_section.dense_norms");
        }
        auto schema = create_schema();
        std::vector<IndexSpec> specs {
                {.index = text_index(1, true), .column_index = 1, .feed = feed_text_among_nulls}};
        const std::string prefix =
                write_segment(InvertedIndexStorageFormatPB::SNII, rowset_id, schema, &specs);
        DebugPoints::instance()->clear();
        test::set_config(config::enable_debug_points, debug_points_were_enabled);
        return collect_snii(prefix, schema, /*position_detail=*/false);
    };

    const auto dense = collect(/*sparse=*/false, "rs_snii_dense_norms");
    const auto sparse = collect(/*sparse=*/true, "rs_snii_sparse_norms");
    const IndexDiskUsageRecord* dense_text = find_record(dense, 1, IndexDiskUsageStructure::kTerm);
    const IndexDiskUsageRecord* sparse_text =
            find_record(sparse, 1, IndexDiskUsageStructure::kTerm);
    const IndexDiskUsageRecord* dense_container =
            find_record(dense, -1, IndexDiskUsageStructure::kContainer);
    const IndexDiskUsageRecord* sparse_container =
            find_record(sparse, -1, IndexDiskUsageStructure::kContainer);
    ASSERT_NE(dense_text, nullptr);
    ASSERT_NE(sparse_text, nullptr);
    ASSERT_NE(dense_container, nullptr);
    ASSERT_NE(sparse_container, nullptr);
    EXPECT_LT(sparse_text->stats_bytes, dense_text->stats_bytes);
    EXPECT_EQ(sparse_container->total_bytes, dense_container->total_bytes);
}

// dict_gram_summary belongs to the term dictionary of its logical index, so IndexDiskUsageCollector
// must attribute its bytes to record.dict_bytes in both unfiltered and index-filtered collection.
static void write_snii_dict_gram_summary_file(const std::string& prefix) {
    io::FileWriterPtr file_writer;
    ASSERT_TRUE(io::global_local_filesystem()
                        ->create_file(InvertedIndexDescriptor::get_index_file_path_v2(prefix),
                                      &file_writer)
                        .ok());
    snii::writer::SniiIndexInput input;
    input.index_id = 1;
    input.index_suffix = "";
    input.config = snii::format::IndexConfig::kDocsPositions;
    input.doc_count = 3000;
    input.target_dict_block_bytes = 512;
    input.dict_gram_summary = true;
    for (uint32_t i = 0; i < 3000; ++i) {
        input.terms.push_back(snii::snii_test::make_term(
                fmt::format("k{:05d}", i),
                {snii::snii_test::PostingDoc {.docid = i, .positions = {0}}}));
    }
    snii::snii_test::MemoryFile mem_file;
    snii::writer::SniiCompoundWriter compound(&mem_file);
    ASSERT_TRUE(compound.add_logical_index(input).ok());
    ASSERT_TRUE(compound.finish().ok());
    ASSERT_TRUE(file_writer
                        ->append(Slice(reinterpret_cast<const char*>(mem_file.data().data()),
                                       mem_file.data().size()))
                        .ok());
    ASSERT_TRUE(file_writer->close().ok());
}

TEST_F(IndexDiskUsageCollectorTest, CollectSniiAttributesDictGramSummaryToDictBytes) {
    const std::string prefix {InvertedIndexDescriptor::get_index_file_path_prefix(
            fmt::format("{}/rs_snii_dict_gram_summary_0.dat", kTestDir))};
    write_snii_dict_gram_summary_file(prefix);

    auto schema = create_schema();
    IndexFileReader file_reader(io::global_local_filesystem(), prefix,
                                InvertedIndexStorageFormatPB::SNII);
    ASSERT_TRUE(file_reader.init().ok());
    const auto entries = file_reader.snii_logical_indexes();
    ASSERT_TRUE(entries.has_value());
    ASSERT_EQ(entries->size(), 1U);
    snii::format::CoreMetadata core;
    ASSERT_TRUE(file_reader.snii_core_metadata(1, "", &core, nullptr).ok());
    const auto& refs = core.section_refs;
    ASSERT_GT(refs.dict_gram_summary.length, 0U);

    const auto expected_dict_bytes =
            static_cast<int64_t>(refs.dict_region.length + (*entries)[0].sampled_term_index.length +
                                 (*entries)[0].dict_block_directory.length + refs.bsbf.length +
                                 refs.dict_gram_summary.length);

    const auto unfiltered = collect_snii(prefix, schema, /*position_detail=*/false);
    const IndexDiskUsageRecord* text = find_record(unfiltered, 1, IndexDiskUsageStructure::kTerm);
    const IndexDiskUsageRecord* container =
            find_record(unfiltered, -1, IndexDiskUsageStructure::kContainer);
    ASSERT_NE(text, nullptr);
    ASSERT_NE(container, nullptr);
    EXPECT_EQ(expected_dict_bytes, text->dict_bytes);
    EXPECT_EQ(container_file_size(prefix), sum_total(unfiltered));
    EXPECT_LT(container->total_bytes, static_cast<int64_t>(refs.dict_gram_summary.length));

    IndexDiskUsageCollector filtered_collector(io::global_local_filesystem(), prefix, schema,
                                               InvertedIndexStorageFormatPB::SNII, 1001);
    IndexDiskUsageOptions filter_opts;
    filter_opts.index_ids = {1};
    std::vector<IndexDiskUsageRecord> filtered;
    ASSERT_TRUE(filtered_collector.collect(filter_opts, &filtered).ok());
    ASSERT_EQ(1U, filtered.size());
    EXPECT_EQ(expected_dict_bytes, filtered[0].dict_bytes);
    EXPECT_EQ(text->total_bytes, filtered[0].total_bytes);
}

TEST_F(IndexDiskUsageCollectorTest, CollectSniiPositionDetail) {
    auto schema = create_schema();
    TabletIndex index = text_index(1, true);
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_many_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::SNII, "rs_snii_detail", schema, &specs);

    auto coarse = collect_snii(prefix, schema, /*position_detail=*/false);
    auto detailed = collect_snii(prefix, schema, /*position_detail=*/true);
    const IndexDiskUsageRecord* c = find_record(coarse, 1, IndexDiskUsageStructure::kTerm);
    const IndexDiskUsageRecord* d = find_record(detailed, 1, IndexDiskUsageStructure::kTerm);
    ASSERT_NE(c, nullptr);
    ASSERT_NE(d, nullptr);
    const int64_t expected_positions = sum_pod_ref_prx_bytes(prefix, index);
    EXPECT_GT(expected_positions, 0);
    EXPECT_EQ(expected_positions, d->position_bytes);
    EXPECT_EQ(c->posting_bytes, d->posting_bytes + d->position_bytes);
    EXPECT_EQ(c->total_bytes, d->total_bytes);
}

TEST_F(IndexDiskUsageCollectorTest, CollectSniiBkdIndex) {
    auto schema = create_schema();
    std::vector<IndexSpec> specs {
            {.index = numeric_index(2), .column_index = 0, .feed = feed_numbers}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::SNII, "rs_snii_bkd", schema, &specs);

    auto records = collect_snii(prefix, schema, /*position_detail=*/false);
    const IndexDiskUsageRecord* bkd = find_record(records, 2, IndexDiskUsageStructure::kBkd);
    ASSERT_NE(bkd, nullptr);
    EXPECT_GT(bkd->total_bytes, 0);
    EXPECT_EQ(container_file_size(prefix), sum_total(records));
}

TEST(IndexDiskUsageClassifyTest, AnnFilesMarkAnnStructure) {
    IndexDiskUsageRecord record;
    classify_clucene_file("ann.faiss", 100, &record);
    classify_clucene_file("ann.ivfdata", 50, &record);
    EXPECT_EQ(IndexDiskUsageStructure::kAnn, record.structure);
    EXPECT_EQ(150, record.total_bytes);
    EXPECT_EQ(0, record.other_bytes);
}

namespace {

// Forwards to the local filesystem and counts file size lookups, each of which is a remote request
// on object storage.
class SizeCountingFileSystem final : public io::FileSystem {
public:
    SizeCountingFileSystem() : io::FileSystem("size_counting_fs", io::FileSystemType::LOCAL) {}

    int size_requests() const { return _size_requests; }
    void reset() { _size_requests = 0; }

protected:
    Status create_file_impl(const io::Path& file, io::FileWriterPtr* writer,
                            const io::FileWriterOptions* opts) override {
        return _local->create_file_impl(file, writer, opts);
    }
    Status open_file_impl(const io::Path& file, io::FileReaderSPtr* reader,
                          const io::FileReaderOptions* opts) override {
        // An open without a known size makes the filesystem look the size up.
        if (opts == nullptr || opts->file_size < 0) {
            ++_size_requests;
        }
        return _local->open_file_impl(file, reader, opts);
    }
    Status create_directory_impl(const io::Path& dir, bool failed_if_exists) override {
        return _local->create_directory_impl(dir, failed_if_exists);
    }
    Status delete_file_impl(const io::Path& file) override {
        return _local->delete_file_impl(file);
    }
    Status batch_delete_impl(const std::vector<io::Path>& files) override {
        return _local->batch_delete_impl(files);
    }
    Status delete_directory_impl(const io::Path& dir) override {
        return _local->delete_directory_impl(dir);
    }
    Status exists_impl(const io::Path& path, bool* res) const override {
        return _local->exists_impl(path, res);
    }
    Status file_size_impl(const io::Path& file, int64_t* file_size) const override {
        ++_size_requests;
        return _local->file_size_impl(file, file_size);
    }
    Status list_impl(const io::Path& dir, bool only_file, std::vector<io::FileInfo>* files,
                     bool* exists) override {
        return _local->list_impl(dir, only_file, files, exists);
    }
    Status rename_impl(const io::Path& orig_name, const io::Path& new_name) override {
        return _local->rename_impl(orig_name, new_name);
    }
    Status absolute_path(const io::Path& path, io::Path& abs_path) const override {
        return _local->absolute_path(path, abs_path);
    }

private:
    std::shared_ptr<io::LocalFileSystem> _local = io::global_local_filesystem();
    mutable int _size_requests = 0;
};

} // namespace

// A persisted size is trusted as on the query path, which saves a size request per file.
TEST_F(IndexDiskUsageCollectorTest, CollectUsesPersistedContainerSize) {
    auto schema = create_schema();
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V2, "rs_persisted_v2", schema, &specs);
    const int64_t file_size = container_file_size(prefix);
    auto fs = std::make_shared<SizeCountingFileSystem>();
    std::vector<IndexDiskUsageRecord> records;

    IndexDiskUsageCollector unknown_size(fs, prefix, schema, InvertedIndexStorageFormatPB::V2,
                                         1001);
    ASSERT_TRUE(unknown_size.collect(IndexDiskUsageOptions {}, &records).ok());
    EXPECT_GT(fs->size_requests(), 0);

    fs->reset();
    records.clear();
    InvertedIndexFileInfo file_info;
    file_info.set_index_size(file_size);
    IndexDiskUsageCollector persisted_size(fs, prefix, schema, InvertedIndexStorageFormatPB::V2,
                                           1001, file_info);
    const Status st = persisted_size.collect(IndexDiskUsageOptions {}, &records);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(0, fs->size_requests());
    EXPECT_EQ(file_size, sum_total(records));
}

TEST_F(IndexDiskUsageCollectorTest, CollectUsesPersistedV1IndexFileSize) {
    auto schema = create_schema();
    schema->append_index(text_index(1, true));
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V1, "rs_persisted_v1", schema, &specs);
    int64_t file_size = 0;
    ASSERT_TRUE(io::global_local_filesystem()
                        ->file_size(InvertedIndexDescriptor::get_index_file_path_v1(prefix, 1, ""),
                                    &file_size)
                        .ok());
    auto fs = std::make_shared<SizeCountingFileSystem>();
    std::vector<IndexDiskUsageRecord> records;

    IndexDiskUsageCollector unknown_size(fs, prefix, schema, InvertedIndexStorageFormatPB::V1,
                                         1001);
    ASSERT_TRUE(unknown_size.collect(IndexDiskUsageOptions {}, &records).ok());
    EXPECT_GT(fs->size_requests(), 0);

    fs->reset();
    records.clear();
    InvertedIndexFileInfo file_info;
    auto* index_info = file_info.add_index_info();
    index_info->set_index_id(1);
    index_info->set_index_suffix("");
    index_info->set_index_file_size(file_size);
    IndexDiskUsageCollector persisted_size(fs, prefix, schema, InvertedIndexStorageFormatPB::V1,
                                           1001, file_info);
    const Status st = persisted_size.collect(IndexDiskUsageOptions {}, &records);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(0, fs->size_requests());
    EXPECT_EQ(file_size, sum_total(records));
}

TEST_F(IndexDiskUsageCollectorTest, CollectSniiPositionDetailChecksCancellationPerBlock) {
    // Small dictionary blocks make the position scan cross many blocks.
    test::set_config(config::snii_target_dict_block_bytes, 256);
    auto schema = create_schema();
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_many_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::SNII, "rs_snii_cancel", schema, &specs);

    int checks = 0;
    IndexDiskUsageOptions options;
    options.position_detail = true;
    options.check_cancelled = [&checks]() {
        return ++checks < 2 ? Status::OK() : Status::Cancelled("query is cancelled");
    };
    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::SNII, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(options, &records);
    EXPECT_TRUE(st.is<ErrorCode::CANCELLED>()) << st;
    EXPECT_EQ(2, checks);
}

// Each SNII logical index costs a core metadata read, so cancellation is checked before it even
// without a dictionary scan.
TEST_F(IndexDiskUsageCollectorTest, CollectSniiChecksCancellationPerIndex) {
    auto schema = create_schema();
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_many_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::SNII, "rs_snii_cancel_idx", schema, &specs);

    int checks = 0;
    IndexDiskUsageOptions options;
    options.check_cancelled = [&checks]() {
        ++checks;
        return Status::Cancelled("query is cancelled");
    };
    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::SNII, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(options, &records);
    EXPECT_TRUE(st.is<ErrorCode::CANCELLED>()) << st;
    EXPECT_EQ(1, checks);
    EXPECT_TRUE(records.empty());
}

// Each V1 index file is opened separately, so cancellation is checked before every file.
TEST_F(IndexDiskUsageCollectorTest, CollectV1ChecksCancellationPerIndexFile) {
    auto schema = create_schema();
    schema->append_index(text_index(1, true));
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V1, "rs_v1_cancel", schema, &specs);

    int checks = 0;
    IndexDiskUsageOptions options;
    options.check_cancelled = [&checks]() {
        ++checks;
        return Status::Cancelled("query is cancelled");
    };
    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V1, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(options, &records);
    EXPECT_TRUE(st.is<ErrorCode::CANCELLED>()) << st;
    EXPECT_EQ(1, checks);
    EXPECT_TRUE(records.empty());
}

// A rowset file system that cannot be resolved, for example after its tablet is dropped, fails
// the query instead of being dereferenced.
TEST_F(IndexDiskUsageCollectorTest, CollectWithoutFileSystemFails) {
    auto schema = create_schema();
    schema->append_index(text_index(1, true));
    for (auto format : {InvertedIndexStorageFormatPB::V1, InvertedIndexStorageFormatPB::V2,
                        InvertedIndexStorageFormatPB::SNII}) {
        IndexDiskUsageCollector collector(nullptr, kTestDir + "/rs_no_fs", schema, format, 1001);
        std::vector<IndexDiskUsageRecord> records;
        const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
        EXPECT_TRUE(st.is<ErrorCode::INIT_FAILED>()) << st;
        EXPECT_TRUE(records.empty());
    }
}

namespace {

// Counts file reads and how many of them carry the query context the collector was given.
struct ReadContextCounter {
    const TUniqueId* expected_query_id = nullptr;
    int reads = 0;
    int reads_with_context = 0;

    void record(const io::IOContext* io_ctx) {
        ++reads;
        if (io_ctx != nullptr && io_ctx->reader_type == ReaderType::READER_QUERY &&
            io_ctx->query_id == expected_query_id) {
            ++reads_with_context;
        }
    }
};

class ReadContextRecordingReader final : public io::FileReader {
public:
    ReadContextRecordingReader(io::FileReaderSPtr inner, ReadContextCounter* counter)
            : _inner(std::move(inner)), _counter(counter) {}

    Status close() override { return _inner->close(); }
    const io::Path& path() const override { return _inner->path(); }
    size_t size() const override { return _inner->size(); }
    bool closed() const override { return _inner->closed(); }
    int64_t mtime() const override { return _inner->mtime(); }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* io_ctx) override {
        _counter->record(io_ctx);
        return _inner->read_at(offset, result, bytes_read, io_ctx);
    }

private:
    io::FileReaderSPtr _inner;
    ReadContextCounter* _counter;
};

// Forwards to the local filesystem and records the IOContext of every read.
class ReadContextRecordingFileSystem final : public io::FileSystem {
public:
    explicit ReadContextRecordingFileSystem(const TUniqueId* expected_query_id)
            : io::FileSystem("read_context_recording_fs", io::FileSystemType::LOCAL) {
        _counter.expected_query_id = expected_query_id;
    }

    const ReadContextCounter& counter() const { return _counter; }

protected:
    Status create_file_impl(const io::Path& file, io::FileWriterPtr* writer,
                            const io::FileWriterOptions* opts) override {
        return _local->create_file_impl(file, writer, opts);
    }
    Status open_file_impl(const io::Path& file, io::FileReaderSPtr* reader,
                          const io::FileReaderOptions* opts) override {
        io::FileReaderSPtr inner;
        RETURN_IF_ERROR(_local->open_file_impl(file, &inner, opts));
        *reader = std::make_shared<ReadContextRecordingReader>(std::move(inner), &_counter);
        return Status::OK();
    }
    Status create_directory_impl(const io::Path& dir, bool failed_if_exists) override {
        return _local->create_directory_impl(dir, failed_if_exists);
    }
    Status delete_file_impl(const io::Path& file) override {
        return _local->delete_file_impl(file);
    }
    Status batch_delete_impl(const std::vector<io::Path>& files) override {
        return _local->batch_delete_impl(files);
    }
    Status delete_directory_impl(const io::Path& dir) override {
        return _local->delete_directory_impl(dir);
    }
    Status exists_impl(const io::Path& path, bool* res) const override {
        return _local->exists_impl(path, res);
    }
    Status file_size_impl(const io::Path& file, int64_t* file_size) const override {
        return _local->file_size_impl(file, file_size);
    }
    Status list_impl(const io::Path& dir, bool only_file, std::vector<io::FileInfo>* files,
                     bool* exists) override {
        return _local->list_impl(dir, only_file, files, exists);
    }
    Status rename_impl(const io::Path& orig_name, const io::Path& new_name) override {
        return _local->rename_impl(orig_name, new_name);
    }
    Status absolute_path(const io::Path& path, io::Path& abs_path) const override {
        return _local->absolute_path(path, abs_path);
    }

private:
    std::shared_ptr<io::LocalFileSystem> _local = io::global_local_filesystem();
    ReadContextCounter _counter;
};

} // namespace

// Every index file read carries the query context, so the file cache and the remote scan cache
// write limiter treat index_disk_usage like any other scan of the query.
TEST_F(IndexDiskUsageCollectorTest, CollectPassesQueryContextToFileReads) {
    TUniqueId query_id;
    query_id.hi = 7;
    query_id.lo = 9;
    io::IOContext io_ctx;
    io_ctx.reader_type = ReaderType::READER_QUERY;
    io_ctx.query_id = &query_id;

    struct Case {
        InvertedIndexStorageFormatPB format;
        std::string rowset;
        bool position_detail = false;
    };
    const std::vector<Case> cases {
            {.format = InvertedIndexStorageFormatPB::V1, .rowset = "rs_ctx_v1"},
            {.format = InvertedIndexStorageFormatPB::V2, .rowset = "rs_ctx_v2"},
            {.format = InvertedIndexStorageFormatPB::SNII, .rowset = "rs_ctx_snii"},
            {.format = InvertedIndexStorageFormatPB::SNII,
             .rowset = "rs_ctx_snii_pos",
             .position_detail = true}};
    for (const Case& c : cases) {
        SCOPED_TRACE(c.rowset);
        auto schema = create_schema();
        if (c.format == InvertedIndexStorageFormatPB::V1) {
            schema->append_index(text_index(1, true));
        }
        std::vector<IndexSpec> specs {
                {.index = text_index(1, true), .column_index = 1, .feed = feed_many_text}};
        const std::string prefix = write_segment(c.format, c.rowset, schema, &specs);

        auto fs = std::make_shared<ReadContextRecordingFileSystem>(&query_id);
        IndexDiskUsageOptions options;
        options.position_detail = c.position_detail;
        options.io_ctx = &io_ctx;
        IndexDiskUsageCollector collector(fs, prefix, schema, c.format, 1001);
        std::vector<IndexDiskUsageRecord> records;
        const Status st = collector.collect(options, &records);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_GT(fs->counter().reads, 0);
        EXPECT_EQ(fs->counter().reads, fs->counter().reads_with_context);
    }
}

// A V1 VARIANT index writes one file per extracted path under the parent index id, while the
// rowset schema only lists the parent index.
TEST_F(IndexDiskUsageCollectorTest, CollectV1VariantPathFilesFromFileInfo) {
    auto schema = create_variant_schema();
    schema->append_index(text_index(1, true));
    auto path_index = [](const std::string& suffix) {
        TabletIndexPB index_pb;
        index_pb.set_index_type(IndexType::INVERTED);
        index_pb.set_index_id(1);
        index_pb.set_index_name("idx_text");
        index_pb.add_col_unique_id(1);
        (*index_pb.mutable_properties())["parser"] = "english";
        (*index_pb.mutable_properties())["support_phrase"] = "true";
        index_pb.set_index_suffix_name(suffix);
        TabletIndex index;
        index.init_from_pb(index_pb);
        return index;
    };
    std::vector<IndexSpec> specs {
            {.index = path_index("v%2Ea"), .column_index = 1, .feed = feed_text},
            {.index = path_index("v%2Eb"), .column_index = 1, .feed = feed_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V1, "rs_v1_variant", schema, &specs);

    InvertedIndexFileInfo file_info;
    int64_t files_size = 0;
    for (const char* suffix : {"v%2Ea", "v%2Eb"}) {
        int64_t size = 0;
        ASSERT_TRUE(io::global_local_filesystem()
                            ->file_size(InvertedIndexDescriptor::get_index_file_path_v1(prefix, 1,
                                                                                        suffix),
                                        &size)
                            .ok());
        auto* index_info = file_info.add_index_info();
        index_info->set_index_id(1);
        index_info->set_index_suffix(suffix);
        index_info->set_index_file_size(size);
        files_size += size;
    }
    DirectoryFileNames listing;
    IndexDiskUsageOptions options;
    options.directory_files = &listing;
    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V1, 1001, file_info);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(options, &records);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(2U, records.size());
    EXPECT_EQ("v%2Ea", records[0].index_suffix);
    EXPECT_EQ("v%2Eb", records[1].index_suffix);
    EXPECT_EQ(files_size, sum_total(records));
    // The rowset meta names every file, so the directory is not listed.
    EXPECT_EQ(0, listing.listings());
}

// A VARIANT rowset without index file info may hold files of extracted paths that its schema does
// not list, so the segment directory is searched for them.
TEST_F(IndexDiskUsageCollectorTest, CollectV1VariantPathFilesFromDirectory) {
    auto schema = create_variant_schema();
    schema->append_index(text_index(1, true));
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_text},
            {.index = path_index("v%2Ea"), .column_index = 1, .feed = feed_text},
            {.index = path_index("v%2Eb"), .column_index = 1, .feed = feed_text},
            {.index = path_index("v%2Ec", 12), .column_index = 1, .feed = feed_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V1, "rs_v1_dir", schema, &specs);
    // Files of other segments, a V2 container, a non-numeric index id and another extension must
    // not be taken for index files of this segment. Segment 12 shares the prefix of segment 1.
    for (const char* other : {"rs_v1_dir_1_1@v%2Ec.idx", "rs_v1_dir_012_1.idx", "rs_v1_dir_0.idx",
                              "rs_v1_dir_0_x.idx", "rs_v1_dir_0_1.tmp", "rs_v1_dir_0_-1.idx"}) {
        io::FileWriterPtr writer;
        ASSERT_TRUE(
                io::global_local_filesystem()->create_file(kTestDir + "/" + other, &writer).ok());
        ASSERT_TRUE(writer->close().ok());
    }

    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V1, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(IndexDiskUsageOptions {}, &records);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(4U, records.size());
    EXPECT_EQ(std::make_pair(int64_t {1}, std::string()),
              std::make_pair(records[0].index_id, records[0].index_suffix));
    EXPECT_EQ("v%2Ea", records[1].index_suffix);
    EXPECT_EQ("v%2Eb", records[2].index_suffix);
    EXPECT_EQ(std::make_pair(int64_t {12}, std::string("v%2Ec")),
              std::make_pair(records[3].index_id, records[3].index_suffix));
    EXPECT_EQ(v1_file_size(prefix, 1, "") + v1_file_size(prefix, 1, "v%2Ea") +
                      v1_file_size(prefix, 1, "v%2Eb") + v1_file_size(prefix, 12, "v%2Ec"),
              sum_total(records));
}

// Only a VARIANT schema can have extracted paths, so other V1 rowsets never list the directory.
TEST_F(IndexDiskUsageCollectorTest, CollectV1WithoutVariantColumnDoesNotListDirectory) {
    auto schema = create_schema();
    schema->append_index(text_index(1, true));
    std::vector<IndexSpec> specs {
            {.index = text_index(1, true), .column_index = 1, .feed = feed_text},
            {.index = path_index("v%2Ea"), .column_index = 1, .feed = feed_text}};
    const std::string prefix =
            write_segment(InvertedIndexStorageFormatPB::V1, "rs_v1_nodir", schema, &specs);

    DirectoryFileNames listing;
    IndexDiskUsageOptions options;
    options.directory_files = &listing;
    IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                      InvertedIndexStorageFormatPB::V1, 1001);
    std::vector<IndexDiskUsageRecord> records;
    const Status st = collector.collect(options, &records);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_EQ(1U, records.size());
    EXPECT_EQ(0, listing.listings());
}

// The segments of a tablet share its directory, so one listing serves all of them.
TEST_F(IndexDiskUsageCollectorTest, CollectV1SegmentsShareOneDirectoryListing) {
    auto schema = create_variant_schema();
    schema->append_index(text_index(1, true));
    std::vector<std::string> prefixes;
    for (const char* rowset_id : {"rs_v1_share_a", "rs_v1_share_b"}) {
        std::vector<IndexSpec> specs {
                {.index = text_index(1, true), .column_index = 1, .feed = feed_text},
                {.index = path_index("v%2Ea"), .column_index = 1, .feed = feed_text}};
        prefixes.push_back(
                write_segment(InvertedIndexStorageFormatPB::V1, rowset_id, schema, &specs));
    }

    DirectoryFileNames listing;
    IndexDiskUsageOptions options;
    options.directory_files = &listing;
    for (const std::string& prefix : prefixes) {
        IndexDiskUsageCollector collector(io::global_local_filesystem(), prefix, schema,
                                          InvertedIndexStorageFormatPB::V1, 1001);
        std::vector<IndexDiskUsageRecord> records;
        const Status st = collector.collect(options, &records);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_EQ(2U, records.size()) << prefix;
        EXPECT_EQ("v%2Ea", records[1].index_suffix) << prefix;
    }
    EXPECT_EQ(1, listing.listings());
}

TEST_F(IndexDiskUsageCollectorTest, DirectoryFileNamesListsSortedNamesOnce) {
    for (const char* name : {"b.idx", "a.idx", "c_1.idx"}) {
        io::FileWriterPtr writer;
        ASSERT_TRUE(
                io::global_local_filesystem()->create_file(kTestDir + "/" + name, &writer).ok());
        ASSERT_TRUE(writer->close().ok());
    }
    DirectoryFileNames listing;
    const std::vector<std::string>* names = nullptr;
    ASSERT_TRUE(listing.list(kTestDir, &names).ok());
    EXPECT_EQ((std::vector<std::string> {"a.idx", "b.idx", "c_1.idx"}), *names);
    ASSERT_TRUE(listing.list(kTestDir, &names).ok());
    EXPECT_EQ(1, listing.listings());
}

TEST_F(IndexDiskUsageCollectorTest, DirectoryFileNamesOfMissingDirectoryIsEmpty) {
    DirectoryFileNames listing;
    const std::vector<std::string>* names = nullptr;
    const Status st = listing.list(kTestDir + "/no_such_dir", &names);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_TRUE(names->empty());
}

static TabletIndex usage_test_index(int64_t index_id, const std::string& name,
                                    const std::string& suffix) {
    TabletIndexPB index_pb;
    index_pb.set_index_type(IndexType::INVERTED);
    index_pb.set_index_id(index_id);
    index_pb.set_index_name(name);
    index_pb.add_col_unique_id(1);
    index_pb.set_index_suffix_name(suffix);
    TabletIndex index;
    index.init_from_pb(index_pb);
    return index;
}

// An extracted VARIANT path keeps the parent index id with its own suffix, which the current
// schema does not list.
TEST(IndexDiskUsageResolveIndexTest, ResolvesVariantPathToParentIndex) {
    TabletSchema schema;
    schema.append_index(usage_test_index(1, "idx_v", ""));
    schema.append_index(usage_test_index(2, "idx_other", ""));

    const TabletIndex* path_index = resolve_disk_usage_index(schema, 1, "v%2Ea");
    ASSERT_NE(nullptr, path_index);
    EXPECT_EQ("idx_v", path_index->index_name());
    const TabletIndex* other = resolve_disk_usage_index(schema, 2, "");
    ASSERT_NE(nullptr, other);
    EXPECT_EQ("idx_other", other->index_name());
    // A dropped index is not resolved.
    EXPECT_EQ(nullptr, resolve_disk_usage_index(schema, 3, ""));
}

TEST(IndexDiskUsageResolveIndexTest, PrefersExactSuffixMatch) {
    TabletSchema schema;
    schema.append_index(usage_test_index(1, "idx_v", ""));
    schema.append_index(usage_test_index(1, "idx_v", "v%2Ea"));

    const TabletIndex* index = resolve_disk_usage_index(schema, 1, "v%2Ea");
    ASSERT_NE(nullptr, index);
    EXPECT_EQ("v%2Ea", index->get_index_suffix());
}

} // namespace doris::segment_v2
