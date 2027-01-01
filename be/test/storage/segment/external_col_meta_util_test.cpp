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

#include "storage/segment/external_col_meta_util.h"

#include <crc32c/crc32c.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "core/field.h"
#include "cpp/sync_point.h"
#include "exprs/vexpr_context.h"
#include "gtest/gtest.h"
#include "io/cache/remote_scan_cache_write_limiter.h"
#include "io/fs/local_file_system.h"
#include "io/io_common.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"
#include "storage/index/index_iterator.h"
#include "storage/iterators.h"
#include "storage/schema.h"
#include "storage/segment/column_meta_accessor.h"
#include "storage/segment/column_reader_cache.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_writer.h"
#include "storage/segment/variant/variant_column_reader.h"
#include "storage/segment/variant/variant_ext_meta_writer.h"
#include "storage/segment/variant/variant_external_meta_reader.h"
#include "storage/tablet/tablet_schema_helper.h"
#include "storage/types.h"
#include "testutil/scoped_temp_dir.h"
#include "util/coding.h"
#include "util/countdown_latch.h"
#include "util/defer_op.h"
#include "util/json/path_in_data.h"

using namespace doris;
using namespace doris::segment_v2;
using namespace doris;

namespace {

constexpr std::string_view kTestDir = "./ut_dir/external_col_meta_util_test";

struct RecordedRead {
    size_t offset = 0;
    int64_t tracked_bytes = 0;
    ReaderType reader_type = ReaderType::UNKNOWN;
    const TUniqueId* query_id = nullptr;
    io::FileCacheStatistics* file_cache_stats = nullptr;
    io::RemoteScanCacheWriteLimiter* remote_scan_cache_write_limiter = nullptr;
    bool is_index_data = false;
};

class RecordingFileReader final : public io::FileReader {
public:
    explicit RecordingFileReader(io::FileReaderSPtr delegate)
            : _delegate(std::move(delegate)), _path(_delegate->path()) {}

    Status close() override { return _delegate->close(); }
    const io::Path& path() const override { return _path; }
    size_t size() const override { return _delegate->size(); }
    bool closed() const override { return _delegate->closed(); }
    const std::string& get_data_dir_path() override { return _delegate->get_data_dir_path(); }
    int64_t mtime() const override { return _delegate->mtime(); }

    const std::vector<RecordedRead>& records() const { return _records; }
    void clear_records() { _records.clear(); }
    void fail_next_read_with_allocation_error() { _fail_next_read = true; }
    void set_cache_key_suffix(std::string_view suffix) {
        _path = io::Path(_delegate->path().native() + std::string(suffix));
    }

protected:
    Status read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                        const io::IOContext* io_ctx) override {
        RecordedRead record {.offset = offset};
        record.tracked_bytes =
                thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker()->consumption();
        if (io_ctx != nullptr) {
            record.reader_type = io_ctx->reader_type;
            record.query_id = io_ctx->query_id;
            record.file_cache_stats = io_ctx->file_cache_stats;
            record.remote_scan_cache_write_limiter = io_ctx->remote_scan_cache_write_limiter.get();
            record.is_index_data = io_ctx->is_index_data;
        }
        _records.push_back(record);
        if (std::exchange(_fail_next_read, false)) {
            throw Exception(ErrorCode::MEM_ALLOC_FAILED, "injected page allocation failure");
        }
        return _delegate->read_at(offset, result, bytes_read, io_ctx);
    }

private:
    io::FileReaderSPtr _delegate;
    io::Path _path;
    std::vector<RecordedRead> _records;
    bool _fail_next_read = false;
};

// Helper to create a clean local test directory and return absolute path + filename.
std::string make_test_file_path(const std::string& file_name) {
    auto fs = io::global_local_filesystem();
    static_cast<void>(fs->delete_directory(kTestDir));
    CHECK(fs->create_directory(kTestDir).ok());
    return std::string(kTestDir) + "/" + file_name;
}

Status append_footer_trailer(io::FileWriter* fw, SegmentFooterPB* footer) {
    std::string footer_buf;
    if (!footer->SerializeToString(&footer_buf)) {
        return Status::InternalError("failed to serialize SegmentFooterPB for test");
    }
    faststring fixed_buf;
    // footer size (4 bytes)
    put_fixed32_le(&fixed_buf, static_cast<uint32_t>(footer_buf.size()));
    // footer checksum (4 bytes)
    uint32_t checksum = crc32c::Crc32c(footer_buf.data(), footer_buf.size());
    put_fixed32_le(&fixed_buf, checksum);
    // magic number (4 bytes)
    fixed_buf.append("D0R1", 4);
    std::vector<Slice> slices {Slice(footer_buf), Slice(fixed_buf)};
    RETURN_IF_ERROR(fw->appendv(slices.data(), slices.size()));
    return Status::OK();
}

// Helper to read SegmentFooterPB back from a segment-like file and validate checksum.
Status read_footer_from_file(const io::FileReaderSPtr& fr, SegmentFooterPB* footer) {
    const auto file_size = fr->size();
    if (file_size < 12) {
        return Status::Corruption("test segment file too small: {}", file_size);
    }
    uint8_t fixed_buf[12];
    size_t bytes_read = 0;
    RETURN_IF_ERROR(fr->read_at(file_size - 12, Slice(fixed_buf, sizeof(fixed_buf)), &bytes_read));
    if (bytes_read != sizeof(fixed_buf)) {
        return Status::Corruption("short read footer trailer, read={}, expect={}", bytes_read,
                                  sizeof(fixed_buf));
    }
    const uint32_t footer_length = decode_fixed32_le(fixed_buf);
    if (file_size < 12 + footer_length) {
        return Status::Corruption("bad footer length in test segment: file_size={}, footer_len={}",
                                  file_size, footer_length);
    }
    std::string footer_buf;
    footer_buf.resize(footer_length);
    bytes_read = 0;
    RETURN_IF_ERROR(fr->read_at(file_size - 12 - footer_length,
                                Slice(footer_buf.data(), footer_buf.size()), &bytes_read));
    if (bytes_read != footer_length) {
        return Status::Corruption("short read footer pb, read={}, expect={}", bytes_read,
                                  footer_length);
    }
    const uint32_t expect_checksum = decode_fixed32_le(fixed_buf + 4);
    const uint32_t actual_checksum = crc32c::Crc32c(footer_buf.data(), footer_buf.size());
    if (actual_checksum != expect_checksum) {
        return Status::Corruption("footer checksum mismatch, actual={}, expect={}", actual_checksum,
                                  expect_checksum);
    }
    if (!footer->ParseFromArray(footer_buf.data(), static_cast<int>(footer_buf.size()))) {
        return Status::Corruption("failed to parse SegmentFooterPB from test segment");
    }
    return Status::OK();
}

} // namespace

namespace doris {

using Generator = std::function<void(size_t rid, int cid, Field& field)>;

// Helper declarations are defined in tablet_schema_helper.{h,cpp} and
// delete_bitmap_calculator_test.cpp.
TabletSchemaSPtr create_schema(const std::vector<TabletColumnPtr>& columns,
                               KeysType keys_type = UNIQUE_KEYS);

void build_segment(SegmentWriterOptions opts, TabletSchemaSPtr build_schema, size_t segment_id,
                   TabletSchemaSPtr query_schema, size_t nrows, Generator generator,
                   std::shared_ptr<Segment>* res, std::string segment_dir);

void build_segment(SegmentWriterOptions opts, TabletSchemaSPtr build_schema, size_t segment_id,
                   TabletSchemaSPtr query_schema, size_t nrows, Generator generator,
                   std::shared_ptr<Segment>* res, std::string segment_dir, std::string* out_path);

} // namespace doris

// Basic unit test for ExternalColMetaUtil pointer parsing and uid‑>col_id map.
TEST(ExternalColMetaUtilTest, PointersAndUidMapValidation) {
    SegmentFooterPB footer;
    footer.set_col_meta_region_start(100U);
    auto* e0 = footer.add_column_meta_entries();
    e0->set_unique_id(10);
    e0->set_length(50);
    auto* e1 = footer.add_column_meta_entries();
    e1->set_unique_id(20);
    e1->set_length(60);

    ExternalColMetaUtil::ExternalMetaPointers ptrs;
    EXPECT_TRUE(ExternalColMetaUtil::parse_external_meta_pointers(footer, &ptrs).ok());
    EXPECT_EQ(ptrs.region_start, 100U);
    EXPECT_EQ(ptrs.num_columns, 2U);
    EXPECT_EQ(ptrs.region_end, 210U);

    std::unordered_map<int32_t, size_t> uid2colid;
    EXPECT_TRUE(ExternalColMetaUtil::parse_uid_to_colid_map(footer, ptrs, &uid2colid).ok());
    EXPECT_EQ(uid2colid.size(), 2U);
    EXPECT_EQ(uid2colid[10], 0U);
    EXPECT_EQ(uid2colid[20], 1U);

    // Negative cases for pointers
    footer.clear_column_meta_entries();
    EXPECT_FALSE(ExternalColMetaUtil::parse_external_meta_pointers(footer, &ptrs).ok());
    footer.add_column_meta_entries()->set_unique_id(10);
    footer.add_column_meta_entries()->set_unique_id(20);
    footer.mutable_column_meta_entries(0)->set_length(50);
    footer.mutable_column_meta_entries(1)->set_length(60);
    // zero length is illegal
    footer.mutable_column_meta_entries(1)->set_length(0);
    EXPECT_FALSE(ExternalColMetaUtil::parse_external_meta_pointers(footer, &ptrs).ok());
    footer.mutable_column_meta_entries(1)->set_length(60);

    // Slice validation
    ExternalColMetaUtil::ExternalMetaPointers p;
    p.region_start = 100;
    p.region_end = 200;
    EXPECT_TRUE(ExternalColMetaUtil::is_valid_meta_slice(100, 10, p));
    EXPECT_FALSE(ExternalColMetaUtil::is_valid_meta_slice(100, 0, p));  // size == 0
    EXPECT_FALSE(ExternalColMetaUtil::is_valid_meta_slice(50, 10, p));  // pos < region_start
    EXPECT_FALSE(ExternalColMetaUtil::is_valid_meta_slice(195, 10, p)); // pos + size > region_end
    // overflow guard: deliberately craft overflow
    EXPECT_FALSE(ExternalColMetaUtil::is_valid_meta_slice(std::numeric_limits<uint64_t>::max() - 1,
                                                          4, p));
}

// End‑to‑end test of VariantExtMetaWriter + VariantExternalMetaReader on a standalone file.
// This does NOT involve full tablet/rowset plumbing, but exercises:
//  - externalize_from_footer(): classification of root/non‑sparse/sparse columns
//  - flush_to_footer(): writing IndexedColumn metas into footer.file_meta_datas
//  - init_from_footer()/lookup_meta_by_path(): reading back subcolumn ColumnMetaPB by path
//  - legacy unsuffixed keys: "variant_meta_keys" / "variant_meta_values"
TEST(ExternalColMetaUtilTest, VariantExtMetaWriterAndReaderInteropAndCompatibility) {
    // 1. Prepare a simple footer with:
    //    - one non‑variant column (kept as is)
    //    - one variant root (kept, path "v1")
    //    - one non‑sparse subcolumn "v1.key0" (externalized)
    //    - one sparse subcolumn "__DORIS_VARIANT_SPARSE__.key_sparse" (embedded into root)
    SegmentFooterPB footer;
    // non‑variant top level column
    {
        auto* col = footer.add_columns();
        col->set_unique_id(0);
        // use int(FieldType) to match production code
        col->set_type(int(FieldType::OLAP_FIELD_TYPE_INT)); // simple scalar
    }

    const int32_t root_uid = 1;
    // variant root column with path "v1"
    ColumnMetaPB* root = footer.add_columns();
    root->set_unique_id(root_uid);
    root->set_type(int(FieldType::OLAP_FIELD_TYPE_VARIANT));
    {
        PathInData full_root_path("v1");
        full_root_path.to_protobuf(root->mutable_column_path_info(),
                                   /*parent_col_unique_id=*/root_uid);
    }

    // non‑sparse subcolumn: v1.key0
    ColumnMetaPB* non_sparse = footer.add_columns();
    non_sparse->set_unique_id(2);
    non_sparse->set_type(int(FieldType::OLAP_FIELD_TYPE_INT));
    {
        PathInData full_path("v1.key0");
        full_path.to_protobuf(non_sparse->mutable_column_path_info(),
                              /*parent_col_unique_id=*/root_uid);
        non_sparse->set_none_null_size(123);
    }

    // sparse subcolumn: v1.__DORIS_VARIANT_SPARSE__
    ColumnMetaPB* sparse = footer.add_columns();
    sparse->set_unique_id(3);
    sparse->set_type(int(FieldType::OLAP_FIELD_TYPE_VARIANT));
    {
        // For sparse column, the relative path (after pop_front) should contain
        // "__DORIS_VARIANT_SPARSE__" so that VariantExtMetaWriter treats it as sparse.
        PathInData full_path("v1.__DORIS_VARIANT_SPARSE__");
        full_path.to_protobuf(sparse->mutable_column_path_info(),
                              /*parent_col_unique_id=*/root_uid);
        // carry sparse statistics in VariantStatisticsPB
        auto* stats = sparse->mutable_variant_statistics();
        (*stats->mutable_sparse_column_non_null_size())["key_sparse"] = 10;
    }

    // 2. Externalize non‑sparse subcolumns into a dedicated file via VariantExtMetaWriter.
    std::string file_path = make_test_file_path("variant_ext_meta.bin");
    io::FileWriterPtr fw;
    auto fs = io::global_local_filesystem();
    Status st = fs->create_file(file_path, &fw);
    ASSERT_TRUE(st.ok()) << st.to_json();

    std::vector<ColumnMetaPB> out_metas;
    {
        VariantExtMetaWriter ext_writer(fw.get(), CompressionTypePB::LZ4);
        st = ext_writer.externalize_from_footer(&footer, &out_metas);
        ASSERT_TRUE(st.ok()) << st.to_json();
    }

    // Capture region start AFTER Variant Index is written
    uint64_t meta_region_start = fw->bytes_appended();

    // Manually write the Meta Region (simulating ExternalColMetaUtil::write_external_column_meta)
    footer.clear_column_meta_entries();
    footer.set_col_meta_region_start(meta_region_start);

    for (const auto& meta : out_metas) {
        std::string meta_bytes;
        meta.SerializeToString(&meta_bytes);
        ASSERT_TRUE(fw->append(Slice(meta_bytes)).ok());

        auto* entry = footer.add_column_meta_entries();
        entry->set_unique_id(meta.unique_id());
        entry->set_length(meta_bytes.size());
    }

    //  - "v1.key0" should be removed from footer.columns() and only exist in external meta.
    ASSERT_EQ(out_metas.size(), 3);
    const ColumnMetaPB& kept0 = out_metas[0];
    const ColumnMetaPB& kept1 = out_metas[1];
    const ColumnMetaPB& kept2 = out_metas[2];
    EXPECT_EQ(kept0.unique_id(), 0);
    EXPECT_EQ(kept1.unique_id(), root_uid);
    EXPECT_EQ(kept2.has_column_path_info(), true);
    // root should have embedded sparse children
    ASSERT_EQ(kept1.children_columns_size(), 1);
    const ColumnMetaPB& embedded_sparse = kept1.children_columns(0);
    EXPECT_TRUE(embedded_sparse.has_column_path_info());
    PathInData embedded_path;
    embedded_path.from_protobuf(embedded_sparse.column_path_info());
    // full path should keep root prefix
    EXPECT_EQ(embedded_path.get_path(), "v1.__DORIS_VARIANT_SPARSE__");
    ASSERT_TRUE(embedded_sparse.has_variant_statistics());
    EXPECT_EQ(embedded_sparse.variant_statistics().sparse_column_non_null_size().at("key_sparse"),
              10);

    // 3. Verify that ext meta keys metas were flushed into footer.file_meta_datas.
    bool found_keys_meta = false;
    std::string keys_meta_bytes;
    for (const auto& m : footer.file_meta_datas()) {
        if (m.key() == "variant_meta_keys." + std::to_string(root_uid)) {
            found_keys_meta = true;
            keys_meta_bytes = m.value();
        }
    }
    ASSERT_TRUE(found_keys_meta);
    // variant_meta_values should NOT be present

    // 4. Finish the "segment‑like" file by appending footer + trailer, then close.
    st = append_footer_trailer(fw.get(), &footer);
    ASSERT_TRUE(st.ok()) << st.to_json();
    ASSERT_TRUE(fw->close().ok());

    // 5. Open a reader on the same file and build VariantExternalMetaReader from the footer.
    io::FileReaderSPtr fr;
    io::FileReaderOptions opts;
    st = fs->open_file(file_path, &fr, &opts);
    ASSERT_TRUE(st.ok()) << st.to_json();

    for (bool other_root : {false, true}) {
        auto missing = std::make_shared<SegmentFooterPB>();
        if (other_root) {
            missing->CopyFrom(footer);
        }
        std::weak_ptr<SegmentFooterPB> weak_footer = missing;
        VariantExternalMetaReader reader;
        ASSERT_TRUE(reader.init_from_footer(missing, fr, root_uid + 1).ok());
        EXPECT_FALSE(reader.available());
        missing.reset();
        EXPECT_TRUE(weak_footer.expired()) << "other_root=" << other_root;
    }

    VariantExternalMetaReader reader_new;
    auto footer_sp = std::make_shared<SegmentFooterPB>();
    footer_sp->CopyFrom(footer);
    st = reader_new.init_from_footer(footer_sp, fr, root_uid);
    ASSERT_TRUE(st.ok()) << st.to_json();
    ASSERT_TRUE(reader_new.available());
    footer_sp.reset();

    // 6. Lookup meta by relative path and verify content.
    ColumnMetaPB loaded_meta;
    st = reader_new.lookup_meta_by_path("key0", &loaded_meta);
    ASSERT_TRUE(st.ok()) << st.to_json();
    ASSERT_TRUE(loaded_meta.has_column_path_info());
    PathInData loaded_path;
    loaded_path.from_protobuf(loaded_meta.column_path_info());
    // full path should still contain root prefix "v1.key0"
    EXPECT_EQ(loaded_path.get_path(), "v1.key0");
    EXPECT_EQ(loaded_meta.none_null_size(), 123);
    EXPECT_EQ(loaded_meta.column_path_info().parrent_column_unique_id(), root_uid);

    // 7. Legacy compatibility: construct a footer with unsuffixed keys:
    //      "variant_meta_keys"
    SegmentFooterPB legacy_footer;
    legacy_footer.CopyFrom(footer);
    legacy_footer.clear_file_meta_datas();
    {
        auto* p1 = legacy_footer.add_file_meta_datas();
        p1->set_key("variant_meta_keys");
        p1->set_value(keys_meta_bytes);
    }

    VariantExternalMetaReader reader_legacy;
    auto legacy_footer_sp = std::make_shared<SegmentFooterPB>();
    legacy_footer_sp->CopyFrom(legacy_footer);
    st = reader_legacy.init_from_footer(legacy_footer_sp, fr, root_uid);
    ASSERT_TRUE(st.ok()) << st.to_json();
    ASSERT_TRUE(reader_legacy.available());
    legacy_footer_sp.reset();

    ColumnMetaPB loaded_meta_legacy;
    st = reader_legacy.lookup_meta_by_path("key0", &loaded_meta_legacy);
    ASSERT_TRUE(st.ok()) << st.to_json();
    PathInData loaded_path_legacy;
    loaded_path_legacy.from_protobuf(loaded_meta_legacy.column_path_info());
    EXPECT_EQ(loaded_path_legacy.get_path(), "v1.key0");
    EXPECT_EQ(loaded_meta_legacy.none_null_size(), 123);
    EXPECT_EQ(loaded_meta_legacy.column_path_info().parrent_column_unique_id(), root_uid);

    // 8. Bulk load all external metas and verify subcolumn tree and statistics.
    SubcolumnColumnMetaInfo meta_tree;
    VariantStatistics stats;
    st = reader_new.load_all(&meta_tree, &stats);
    ASSERT_TRUE(st.ok()) << st.to_json();
    EXPECT_FALSE(meta_tree.empty());
    // Non-sparse subcolumn v1.key0 should be recorded as relative path "key0".
    ASSERT_EQ(stats.subcolumns_non_null_size.size(), 1);
    EXPECT_EQ(stats.subcolumns_non_null_size.at("key0"), 123);

    // 9. has_prefix should detect existing keys and non-existing prefixes.
    bool has = false;
    st = reader_new.has_prefix("key", &has);
    ASSERT_TRUE(st.ok()) << st.to_json();
    EXPECT_TRUE(has);
    has = false;
    st = reader_new.has_prefix("non_existent_prefix", &has);
    ASSERT_TRUE(st.ok()) << st.to_json();
    EXPECT_FALSE(has);

    has = false;
    st = reader_new.has_prefix("", &has);
    ASSERT_TRUE(st.ok()) << st.to_json();
    EXPECT_TRUE(has);
}

class VariantExternalMetaReaderTest : public testing::Test {
protected:
    static constexpr int32_t root_uid = 1;

    void init(uint32_t encoding, int sparse_limit = 2) {
        footer.set_version(SEGMENT_FOOTER_VERSION_V3_EXT_COL_META);
        auto add_column = [&](const char* path, FieldType type) {
            auto* col = footer.add_columns();
            col->set_type(static_cast<int>(type));
            col->set_encoding(PLAIN_ENCODING);
            PathInData(path).to_protobuf(col->mutable_column_path_info(), root_uid);
            return col;
        };
        auto* root = add_column("v1", FieldType::OLAP_FIELD_TYPE_VARIANT);
        root->set_unique_id(root_uid);
        root->set_variant_path_encoding(encoding);
        add_column("v1.key0", FieldType::OLAP_FIELD_TYPE_INT)->set_none_null_size(123);
        add_column("v1.parent.branch.child", FieldType::OLAP_FIELD_TYPE_INT)
                ->set_none_null_size(42);
        auto* sparse = add_column("v1.__DORIS_VARIANT_SPARSE__", FieldType::OLAP_FIELD_TYPE_STRING);
        (*sparse->mutable_variant_statistics()->mutable_sparse_column_non_null_size())["a"] = 1;

        io::FileWriterPtr fw;
        auto fs = io::global_local_filesystem();
        const auto file_path = dir.path() / "variant.bin";
        ASSERT_TRUE(fs->create_file(file_path, &fw).ok());
        ASSERT_TRUE(ExternalColMetaUtil::write_external_column_meta(
                            fw.get(), &footer, CompressionTypePB::LZ4,
                            [&](const std::vector<Slice>& slices) {
                                return fw->appendv(slices.data(), slices.size());
                            })
                            .ok());
        ASSERT_TRUE(append_footer_trailer(fw.get(), &footer).ok());
        ASSERT_TRUE(fw->close().ok());
        io::FileReaderSPtr fr;
        io::FileReaderOptions opts;
        ASSERT_TRUE(fs->open_file(file_path, &fr, &opts).ok());
        recording_fr = std::make_shared<RecordingFileReader>(fr);
        io_ctx.reader_type = ReaderType::READER_QUERY;
        io_ctx.query_id = &query_id;
        io_ctx.remote_scan_cache_write_limiter = limiter;

        TabletColumn root_col;
        root_col.set_name("v1");
        root_col.set_unique_id(root_uid);
        root_col.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
        root_col.set_variant_max_sparse_column_statistics_size(sparse_limit);
        auto schema = std::make_shared<TabletSchema>();
        schema->append_column(std::move(root_col));
        segment = std::make_shared<Segment>(0, RowsetId {}, schema);
        segment->_file_reader = recording_fr;
        auto st = segment->_open(&reader_stats, &io_ctx);
        ASSERT_TRUE(st.ok()) << st;
        parent.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
        parent.set_unique_id(-1);
        parent.set_parent_unique_id(root_uid);
        parent.set_path_info(PathInData("v1.parent"));
        read_opts.stats = &reader_stats;
        read_opts.io_ctx = io_ctx;
        std::shared_ptr<ColumnReader> column_reader;
        st = segment->get_column_reader(root_uid, &column_reader, &reader_stats, &io_ctx);
        ASSERT_TRUE(st.ok()) << st;
        reader = std::dynamic_pointer_cast<VariantColumnReader>(column_reader);
        ASSERT_NE(reader, nullptr);
        ASSERT_EQ(reader->path_encoding(), encoding);
    }

    void reset_recording(std::string_view suffix) {
        recording_fr->set_cache_key_suffix(suffix);
        recording_fr->clear_records();
    }

    void expect_recorded_reads_with_limiter(std::string_view label) {
        const auto& records = recording_fr->records();
        ASSERT_FALSE(records.empty()) << label;
        for (const auto& record : records) {
            EXPECT_EQ(record.reader_type, ReaderType::READER_QUERY) << label;
            EXPECT_EQ(record.query_id, &query_id) << label;
            EXPECT_EQ(record.file_cache_stats, &reader_stats.file_cache_stats) << label;
            EXPECT_EQ(record.remote_scan_cache_write_limiter, limiter.get()) << label;
            EXPECT_TRUE(record.is_index_data) << label;
        }
        recording_fr->clear_records();
    }

    Status is_absent(const PathInData& path, bool* absent) {
        std::vector<std::unique_ptr<segment_v2::IndexIterator>> no_indexes;
        std::vector<IndexFieldNameAndTypePair> types;
        std::unordered_map<ColumnId, std::unordered_map<const VExpr*, bool>> status_map;
        ColumnIteratorOptions iter_opts;
        iter_opts.stats = &reader_stats;
        iter_opts.io_ctx = io_ctx;
        const std::vector<ColumnId> col_ids {0};
        auto schema = std::make_shared<Schema>(
                std::vector<TabletColumnPtr> {std::make_shared<TabletColumn>(parent)}, col_ids);
        IndexExecContext ctx(col_ids, no_indexes, types, status_map, nullptr, segment.get(),
                             iter_opts, schema);

        return ctx.is_variant_path_absent(0, path, absent);
    }

    test::ScopedTempDirectory dir {"variant_ext_meta"};
    SegmentFooterPB footer;
    TUniqueId query_id {};
    std::shared_ptr<io::RemoteScanCacheWriteLimiter> limiter =
            std::make_shared<io::RemoteScanCacheWriteLimiter>(query_id, 1024);
    OlapReaderStatistics reader_stats;
    io::IOContext io_ctx;
    StorageReadOptions read_opts;
    TabletColumn parent;
    std::shared_ptr<RecordingFileReader> recording_fr;
    std::shared_ptr<Segment> segment;
    std::shared_ptr<VariantColumnReader> reader;
};

TEST_F(VariantExternalMetaReaderTest, ColdVariantPathDoesNotRelockRootMetadata) {
    // A second lookup would recursively lock the same shared_mutex. Detect it
    // before locking so the test also fails on reader-preferring platforms.
    class TrackingReader final : public VariantColumnReader {
    public:
        const SubcolumnColumnMetaInfo::Node* get_subcolumn_meta_by_path(
                const PathInData& path) const override {
            ADD_FAILURE() << "Repeated metadata lookup for " << path.get_path();
            return nullptr;
        }
    };

    ASSERT_NO_FATAL_FAILURE(init(0));
    auto footer_sp = std::make_shared<SegmentFooterPB>(footer);
    ColumnReaderOptions opts;
    opts.tablet_schema = segment->tablet_schema();
    ColumnMetaAccessor accessor;
    ASSERT_TRUE(accessor.init(footer, recording_fr).ok());
    reader = std::make_shared<TrackingReader>();
    ASSERT_TRUE(reader->init(opts, &accessor, footer_sp, root_uid, footer.num_rows(), recording_fr,
                             &reader_stats)
                        .ok());
    parent.set_path_info(PathInData("v1.key0"));

    // Use a fresh path cache for each plan, including after the tree is populated.
    for (auto mode : {ReaderType::READER_QUERY, ReaderType::READER_CHECKSUM}) {
        if (mode == ReaderType::READER_CHECKSUM) {
            read_opts.io_ctx.reader_type = mode;
            // 4.2 detects flat checksum reads from the extracted column in the tablet schema.
            auto checksum_schema = std::make_shared<TabletSchema>();
            checksum_schema->append_column(segment->tablet_schema()->column_by_uid(root_uid));
            TabletColumn leaf;
            leaf.set_name("v1.key0");
            leaf.set_type(FieldType::OLAP_FIELD_TYPE_INT);
            leaf.set_parent_unique_id(root_uid);
            leaf.set_path_info(PathInData("v1.key0"));
            checksum_schema->append_column(leaf);
            read_opts.tablet_schema = std::move(checksum_schema);
            ASSERT_TRUE(reader->_need_read_flat_leaves(&read_opts, parent));
            ASSERT_TRUE(reader->load_external_meta_once(&reader_stats).ok());
        }
        ColumnReaderCache cache(&accessor, opts.tablet_schema, recording_fr, footer.num_rows(),
                                [&](std::shared_ptr<SegmentFooterPB>& out, OlapReaderStatistics*,
                                    const io::IOContext*) {
                                    out = footer_sp;
                                    return Status::OK();
                                });
        cache._insert_direct({root_uid, {}}, reader);
        DataTypePtr type;
        auto st = reader->infer_data_type_for_path(&type, parent, read_opts, &cache);
        ASSERT_TRUE(st.ok()) << st;
        ASSERT_NE(type, nullptr);
        EXPECT_EQ(type->get_primitive_type(), TYPE_INT);
        if (mode == ReaderType::READER_CHECKSUM) {
            parent.set_path_info(PathInData("v1.missing"));
            ASSERT_TRUE(reader->infer_data_type_for_path(&type, parent, read_opts, &cache).ok());
            EXPECT_EQ(type->get_primitive_type(), TYPE_VARIANT);
        }
    }
}

TEST_F(VariantExternalMetaReaderTest, CompleteReplacementSkipsMissingPathLookup) {
    ASSERT_NO_FATAL_FAILURE(init(1));
    auto* cache = segment->_column_reader_cache.get();
    cache->_erase_if_same({root_uid, {}}, reader);
    std::shared_ptr<ColumnReader> replacement_root;
    ASSERT_TRUE(
            segment->get_column_reader(root_uid, &replacement_root, &reader_stats, &io_ctx).ok());
    auto replacement = std::dynamic_pointer_cast<VariantColumnReader>(replacement_root);
    ASSERT_NE(replacement, nullptr);
    ASSERT_NE(reader, replacement);
    ASSERT_TRUE(replacement->load_external_meta_once(&reader_stats, &io_ctx).ok());
    recording_fr->clear_records();

    // Isolate the exact lookup from the planner's prefix probe on the original reader.
    std::shared_lock lock(reader->_subcolumns_meta_mutex);
    VariantColumnReader::ReadPlan plan;
    auto st = reader->_try_build_external_leaf_plan(&plan, root_uid, PathInData("missing"), cache,
                                                    &reader_stats, &io_ctx);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_EQ(plan.leaf_column_reader, nullptr);
    EXPECT_TRUE(recording_fr->records().empty());
}

#if defined(__GLIBC__) && defined(_GLIBCXX_USE_PTHREAD_RWLOCK_T) && _GLIBCXX_USE_PTHREAD_RWLOCK_T
TEST_F(VariantExternalMetaReaderTest, ConcurrentExternalMetaLoadDoesNotDeadlock) {
    ASSERT_NO_FATAL_FAILURE(init(0));
    parent.set_path_info(PathInData("v1.key0"));

    const auto previous_death_test_style = ::testing::GTEST_FLAG(death_test_style);
    Defer restore_death_test_style(
            [&] { ::testing::GTEST_FLAG(death_test_style) = previous_death_test_style; });
    ::testing::GTEST_FLAG(death_test_style) = "threadsafe";

    // Isolate the watchdog exit so a regression reports a failed test instead of hanging BE UT.
    ASSERT_EXIT(
            {
                // The re-executed child skips fixture teardown on _Exit. Reads use the open fd.
                std::filesystem::remove_all(dir.path());
                auto& mutex = reader->_subcolumns_meta_mutex;
                auto* rwlock = static_cast<pthread_rwlock_t*>(mutex.native_handle());
                pthread_rwlockattr_t attr;
                if (pthread_rwlockattr_init(&attr) != 0 ||
                    pthread_rwlockattr_setkind_np(
                            &attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP) != 0 ||
                    pthread_rwlock_destroy(rwlock) != 0 ||
                    pthread_rwlock_init(rwlock, &attr) != 0) {
                    std::_Exit(2);
                }
                pthread_rwlockattr_destroy(&attr);

                std::atomic<bool> completed {false};
                std::thread watchdog([&] {
                    for (int i = 0; i < 1000 && !completed.load(); ++i) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    }
                    if (!completed.load()) {
                        fprintf(stderr, "deadlock timeout\n");
                        std::_Exit(86);
                    }
                });
                std::thread writer;
                Status writer_status;
                ColumnReaderCache cache(
                        segment->_column_meta_accessor.get(), segment->tablet_schema(),
                        recording_fr, footer.num_rows(),
                        [&](std::shared_ptr<SegmentFooterPB>& out, OlapReaderStatistics*,
                            const io::IOContext*) {
                            out = std::make_shared<SegmentFooterPB>(footer);
                            writer = std::thread([&] {
                                SCOPED_ATTACH_TASK(ExecEnv::GetInstance()->orphan_mem_tracker());
                                OlapReaderStatistics stats;
                                writer_status = reader->load_external_meta_once(&stats);
                            });
                            // The outer read lock is held here. A failed try_lock_shared
                            // confirms the writer is queued before path creation continues.
                            std::thread probe([&] {
                                while (mutex.try_lock_shared()) {
                                    mutex.unlock_shared();
                                    std::this_thread::yield();
                                }
                            });
                            probe.join();
                            fprintf(stderr, "writer queued; new reader blocked\n");
                            return Status::OK();
                        });
                cache._insert_direct({root_uid, {}}, reader);
                DataTypePtr type;
                Status read_status =
                        reader->infer_data_type_for_path(&type, parent, read_opts, &cache);
                fprintf(stderr, "reader finished %s\n", read_status.to_string().c_str());
                writer.join();
                fprintf(stderr, "writer finished %s\n", writer_status.to_string().c_str());
                completed.store(true);
                watchdog.join();
                if (!read_status.ok() || !writer_status.ok() || !type ||
                    type->get_primitive_type() != TYPE_INT) {
                    std::_Exit(1);
                }
                fprintf(stderr, "both threads finished successfully\n");
                std::_Exit(0);
            },
            ::testing::ExitedWithCode(0), "both threads finished successfully");
}
#endif

TEST_F(VariantExternalMetaReaderTest, ExternalReadsPreserveQueryContext) {
    ASSERT_NO_FATAL_FAILURE(init(0));
    VariantExternalMetaReader external;
    ASSERT_TRUE(external.init_from_footer(std::make_shared<SegmentFooterPB>(footer), recording_fr,
                                          root_uid, &reader_stats, &io_ctx)
                        .ok());
    ColumnMetaPB meta;
    reset_recording("#lookup");
    ASSERT_TRUE(external.lookup_meta_by_path("key0", &meta, &reader_stats, &io_ctx).ok());
    expect_recorded_reads_with_limiter("lookup");
    EXPECT_EQ(meta.none_null_size(), 123);
    bool has = false;
    reset_recording("#prefix");
    ASSERT_TRUE(external.has_prefix("key", &has, &reader_stats, &io_ctx).ok());
    EXPECT_TRUE(has);
    expect_recorded_reads_with_limiter("prefix");

    reset_recording("#merge");
    recording_fr->fail_next_read_with_allocation_error();
    auto st = reader->load_external_meta_once(&reader_stats, &io_ctx);
    ASSERT_TRUE(st.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << st;
    expect_recorded_reads_with_limiter("first batch");
    ASSERT_TRUE(reader->healthy_status().ok());
    ASSERT_TRUE(reader->load_external_meta_once(&reader_stats, &io_ctx).ok());
    EXPECT_EQ(recording_fr->records().size(), 1);
    expect_recorded_reads_with_limiter("retry");
    const auto& counts = reader->get_stats()->subcolumns_non_null_size;
    EXPECT_EQ(counts.at("key0"), 123);
    EXPECT_EQ(counts.at("parent.branch.child"), 42);
    ASSERT_TRUE(reader->load_external_meta_once(&reader_stats, &io_ctx).ok());
    EXPECT_TRUE(recording_fr->records().empty());
}

TEST_F(VariantExternalMetaReaderTest, CappedSparseStatsAvoidUnnecessaryProbes) {
    ASSERT_NO_FATAL_FAILURE(init(1, 1));
    ASSERT_TRUE(reader->is_exceeded_sparse_column_limit());
    reset_recording("#prefix_failure");
    recording_fr->fail_next_read_with_allocation_error();
    auto* cache = segment->_column_reader_cache.get();
    DataTypePtr type;
    parent.set_path_info(PathInData("v1.a"));
    auto st = reader->infer_data_type_for_path(&type, parent, read_opts, cache);
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_TRUE(recording_fr->records().empty());

    // Before the merge only the key index can tell us about parent.branch.child.
    parent.set_path_info(PathInData("v1.parent"));
    type.reset();
    st = reader->infer_data_type_for_path(&type, parent, read_opts, cache);
    EXPECT_TRUE(st.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << st;
    expect_recorded_reads_with_limiter("prefix failure");
    ASSERT_TRUE(reader->infer_data_type_for_path(&type, parent, read_opts, cache).ok());
    ASSERT_NE(type, nullptr);

    ASSERT_TRUE(reader->load_external_meta_once(&reader_stats, &io_ctx).ok());
    reset_recording("#capped");
    bool absent = true;
    ASSERT_TRUE(is_absent(PathInData("missing"), &absent).ok());
    EXPECT_FALSE(absent);
    EXPECT_TRUE(recording_fr->records().empty());
}

TEST_F(VariantExternalMetaReaderTest, LegacyLookupProbesOnlyInconclusivePaths) {
    ASSERT_NO_FATAL_FAILURE(init(0));
    ASSERT_TRUE(reader->load_external_meta_once(&reader_stats, &io_ctx).ok());
    reset_recording("#absence");
    recording_fr->fail_next_read_with_allocation_error();
    bool absent = true;
    for (const auto& path : {PathInData("a"), PathInData("key0"),
                             PathInData(std::vector<std::string> {"parent.branch"})}) {
        auto st = is_absent(path, &absent);
        ASSERT_TRUE(st.ok()) << st;
        EXPECT_FALSE(absent);
    }
    EXPECT_TRUE(recording_fr->records().empty());
    const PathInData missing("b");
    auto st = is_absent(missing, &absent);
    EXPECT_TRUE(st.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << st;
    ASSERT_TRUE(is_absent(missing, &absent).ok());
    EXPECT_TRUE(absent);
}

TEST_F(VariantExternalMetaReaderTest, EscapedPathsUseMergedTree) {
    ASSERT_NO_FATAL_FAILURE(init(1));
    ASSERT_TRUE(reader->load_external_meta_once(&reader_stats, &io_ctx).ok());
    parent.set_path_info(PathInData("v1.key0"));
    auto* cache = segment->_column_reader_cache.get();
    DataTypePtr type;
    auto st = reader->infer_data_type_for_path(&type, parent, read_opts, cache);
    ASSERT_TRUE(st.ok()) << st;
    ASSERT_NE(type, nullptr);
    EXPECT_EQ(type->get_primitive_type(), TYPE_INT);
    reset_recording("#cold");
    recording_fr->fail_next_read_with_allocation_error();
    type.reset();
    st = reader->infer_data_type_for_path(&type, parent, read_opts, cache);
    EXPECT_TRUE(st.ok()) << st;
    ASSERT_NE(type, nullptr);
    EXPECT_EQ(type->get_primitive_type(), TYPE_INT);
    EXPECT_TRUE(recording_fr->records().empty());
}

TEST_F(VariantExternalMetaReaderTest, EscapedMissingPathUsesMergedTree) {
    ASSERT_NO_FATAL_FAILURE(init(1));
    ASSERT_TRUE(reader->load_external_meta_once(&reader_stats, &io_ctx).ok());
    reset_recording("#missing");
    bool absent = false;
    ASSERT_TRUE(
            is_absent(PathInData(encode_variant_path_component("parent.branch")), &absent).ok());
    EXPECT_TRUE(absent);
    ASSERT_TRUE(is_absent(PathInData("parent.branch"), &absent).ok());
    EXPECT_FALSE(absent);
    recording_fr->fail_next_read_with_allocation_error();
    parent.set_path_info(PathInData("v1.missing"));
    DataTypePtr type;
    auto st = reader->infer_data_type_for_path(&type, parent, read_opts,
                                               segment->_column_reader_cache.get());
    EXPECT_TRUE(st.ok()) << st;
    EXPECT_TRUE(recording_fr->records().empty());
}

TEST_F(VariantExternalMetaReaderTest, EscapedLeafCacheMissReadsOnlyExistingPaths) {
    ASSERT_NO_FATAL_FAILURE(init(1));
    ASSERT_TRUE(reader->load_external_meta_once(&reader_stats, &io_ctx).ok());
    // Keep the footer cached. The merge has not read the external key page.
    recording_fr->clear_records();
    auto* cache = segment->_column_reader_cache.get();
    std::shared_ptr<ColumnReader> leaf;
    auto lookup = [&](const char* path) {
        return cache->get_path_column_reader(root_uid, PathInData(path), &leaf, &reader_stats,
                                             std::nullopt, &io_ctx);
    };
    EXPECT_TRUE(lookup("missing").is<ErrorCode::NOT_FOUND>());
    EXPECT_TRUE(recording_fr->records().empty());
    auto st = lookup("key0");
    ASSERT_TRUE(st.ok()) << st;
    EXPECT_NE(leaf, nullptr);
    expect_recorded_reads_with_limiter("uncached leaf");
}

class VariantExternalMetaBatchTest : public testing::Test {
protected:
    void write_batches(const std::vector<size_t>& sizes) {
        footer->set_version(SEGMENT_FOOTER_VERSION_V3_EXT_COL_META);
        auto* root = footer->add_columns();
        root->set_unique_id(1);
        root->set_encoding(PLAIN_ENCODING);
        root->set_type(int(FieldType::OLAP_FIELD_TYPE_VARIANT));
        PathInData("v").to_protobuf(root->mutable_column_path_info(), 1);
        for (size_t i = 0; i < sizes.size(); ++i) {
            auto* child = footer->add_columns();
            child->set_type(int(FieldType::OLAP_FIELD_TYPE_INT));
            PathInData("v.k" + std::to_string(i)).to_protobuf(child->mutable_column_path_info(), 1);
            child->set_none_null_size(i + 1);
            child->set_function_name(std::string(sizes[i], 'x'));
        }
        auto fs = io::global_local_filesystem();
        auto path = make_test_file_path("variant_ext_meta_batches.bin");
        io::FileWriterPtr fw;
        ASSERT_TRUE(fs->create_file(path, &fw).ok());
        ASSERT_TRUE(ExternalColMetaUtil::write_external_column_meta(
                            fw.get(), footer.get(), CompressionTypePB::LZ4,
                            [&](const std::vector<Slice>& slices) {
                                return fw->appendv(slices.data(), slices.size());
                            })
                            .ok());
        ASSERT_TRUE(fw->close().ok());

        io::FileReaderOptions opts;
        ASSERT_TRUE(fs->open_file(path, &fr, &opts).ok());
    }

    void init_cache() {
        TabletColumn root;
        root.set_name("v");
        root.set_unique_id(1);
        root.set_type(FieldType::OLAP_FIELD_TYPE_VARIANT);
        auto schema = std::make_shared<TabletSchema>();
        schema->append_column(std::move(root));

        ASSERT_TRUE(accessor.init(*footer, fr).ok());
        cache = std::make_unique<ColumnReaderCache>(
                &accessor, schema, fr, footer->num_rows(),
                [&](std::shared_ptr<SegmentFooterPB>& out, OlapReaderStatistics*,
                    const io::IOContext*) {
                    out = footer;
                    return Status::OK();
                });

        ASSERT_TRUE(cache->get_column_reader(1, &cached, &reader_stats).ok());
    }

    ColumnMetaAccessor accessor;
    std::unique_ptr<ColumnReaderCache> cache;
    std::shared_ptr<ColumnReader> cached;
    OlapReaderStatistics reader_stats;
    std::shared_ptr<SegmentFooterPB> footer = std::make_shared<SegmentFooterPB>();
    io::FileReaderSPtr fr;
};

TEST_F(VariantExternalMetaBatchTest, FirstBatchLimitAllowsAnotherQueryToRetry) {
    ASSERT_NO_FATAL_FAILURE(write_batches({300 << 10, 300 << 10, 1 << 20, 0}));
    ASSERT_NO_FATAL_FAILURE(init_cache());
    auto reader = std::static_pointer_cast<VariantColumnReader>(cached);
    constexpr auto before_lock = "VariantColumnReader::load_external_meta_once:before_lock";
    constexpr auto before_merge = "VariantColumnReader::load_external_meta_once:before_merge";
    auto* sync = SyncPoint::get_instance();
    CountDownLatch paused(1);
    CountDownLatch resume(1);
    const auto waiter = std::this_thread::get_id();
    DEFER({
        sync->disable_processing();
        sync->clear_call_back(before_lock);
        sync->clear_call_back(before_merge);
    });
    sync->set_call_back(before_merge, [&](auto&&) {
        if (std::this_thread::get_id() != waiter) {
            paused.count_down();
            EXPECT_TRUE(resume.wait_for(std::chrono::seconds(30)));
        }
    });
    sync->set_call_back(before_lock, [&](auto&&) {
        if (std::this_thread::get_id() == waiter) {
            std::shared_lock probe(reader->_subcolumns_meta_mutex, std::try_to_lock);
            EXPECT_FALSE(probe.owns_lock());
            resume.count_down();
        }
    });
    sync->enable_processing();

    auto limited = std::async(std::launch::async, [&] {
        SCOPED_INIT_THREAD_CONTEXT();
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "limited");
        auto scoped_tracker = SwitchThreadMemTrackerLimiter(tracker);
        tracker->set_enable_check_limit(true);
        tracker->set_limit(512 << 10);
        return reader->load_external_meta_once();
    });
    DEFER(resume.count_down());
    ASSERT_TRUE(paused.wait_for(std::chrono::seconds(10)));
    // The waiting query releases the limited loader only after observing lock contention.
    auto retry = reader->load_external_meta_once();
    auto status = limited.get();
    ASSERT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    ASSERT_TRUE(retry.ok()) << retry;
    EXPECT_TRUE(reader->healthy_status().ok());
    EXPECT_EQ(reader->get_stats()->subcolumns_non_null_size.size(), 4);
}

TEST_F(VariantExternalMetaBatchTest, LimitAfterFirstBatchQuarantinesReader) {
    ASSERT_NO_FATAL_FAILURE(write_batches({300 << 10, 1 << 20}));
    ASSERT_NO_FATAL_FAILURE(init_cache());
    auto reader = std::static_pointer_cast<VariantColumnReader>(cached);
    Status status;
    {
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "partial");
        auto scoped_tracker = SwitchThreadMemTrackerLimiter(tracker);
        tracker->set_enable_check_limit(true);
        tracker->set_limit(512 << 10);
        status = reader->load_external_meta_once();
    }
    ASSERT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
    ASSERT_NE(reader->get_subcolumn_meta_by_path(PathInData("k0")), nullptr);
    EXPECT_EQ(reader->get_subcolumn_meta_by_path(PathInData("k1")), nullptr);
    EXPECT_EQ(reader->healthy_status().to_string(), status.to_string());
    EXPECT_EQ(reader->load_external_meta_once().to_string(), status.to_string());
}

TEST_F(VariantExternalMetaBatchTest, RepeatLoadBypassesWriterLock) {
    ASSERT_NO_FATAL_FAILURE(write_batches({1024}));
    ASSERT_NO_FATAL_FAILURE(init_cache());
    auto reader = std::static_pointer_cast<VariantColumnReader>(cached);
    ASSERT_TRUE(reader->load_external_meta_once().ok());
    std::future<Status> repeat;
    {
        std::shared_lock lock(reader->_subcolumns_meta_mutex);
        repeat = std::async(std::launch::async, [&] {
            SCOPED_INIT_THREAD_CONTEXT();
            return reader->load_external_meta_once();
        });
        EXPECT_EQ(repeat.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    }
    EXPECT_TRUE(repeat.get().ok());
}

TEST_F(VariantExternalMetaBatchTest, BoundedBatchScratch) {
    // Two increasing ordinary batches, an oversized entry, then another ordinary batch.
    ASSERT_NO_FATAL_FAILURE(write_batches({1047900, 1047976, 1100000, 1024}));
    auto recording = std::make_shared<RecordingFileReader>(fr);
    VariantExternalMetaReader reader;
    ASSERT_TRUE(reader.init_from_footer(footer, recording, 1).ok());
    recording->clear_records();
    auto tracker =
            MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY, "BoundedBatchScratch");
    auto scoped_tracker = SwitchThreadMemTrackerLimiter(tracker);
    tracker->set_enable_check_limit(true);
    tracker->set_limit(1280 << 10);
    SubcolumnColumnMetaInfo tree;
    VariantStatistics stats;
    auto status = reader.load_all(&tree, &stats);
    EXPECT_TRUE(status.ok()) << status;
    ASSERT_EQ(recording->records().size(), 4);
    EXPECT_GE(recording->records()[2].tracked_bytes, 1100000);
    EXPECT_LT(recording->records()[3].tracked_bytes, 512 << 10);
    EXPECT_EQ(stats.subcolumns_non_null_size.size(), 4);
}

TEST_F(VariantExternalMetaBatchTest, LoadExternalMetaAcrossBatchBoundaries) {
    ASSERT_NO_FATAL_FAILURE(write_batches({300 << 10, 300 << 10, 1 << 20, 0}));
    auto recording = std::make_shared<RecordingFileReader>(fr);
    VariantExternalMetaReader reader;
    ASSERT_TRUE(reader.init_from_footer(footer, recording, 1).ok());
    recording->clear_records();
    {
        auto tracker = MemTrackerLimiter::create_shared(MemTrackerLimiter::Type::QUERY,
                                                        "VariantExternalMetadataBatch");
        auto scoped_tracker = SwitchThreadMemTrackerLimiter(tracker);
        tracker->set_enable_check_limit(true);
        tracker->set_limit(512 << 10);
        SubcolumnColumnMetaInfo limited_tree;
        VariantStatistics limited_stats;
        auto status = reader.load_all(&limited_tree, &limited_stats);
        EXPECT_TRUE(status.is<ErrorCode::MEM_LIMIT_EXCEEDED>()) << status;
        EXPECT_TRUE(limited_tree.empty());
        EXPECT_TRUE(recording->records().empty());
    }
    recording->clear_records();
    SubcolumnColumnMetaInfo tree;
    VariantStatistics stats;
    ASSERT_TRUE(reader.load_all(&tree, &stats).ok());
    EXPECT_EQ(recording->records().size(), 3);
    for (int i = 0; i < 4; ++i) {
        auto key = "k" + std::to_string(i);
        EXPECT_NE(tree.find_leaf(PathInData(key)), nullptr);
        EXPECT_EQ(stats.subcolumns_non_null_size.at(key), i + 1);
    }
}

// NOLINTNEXTLINE(readability-function-cognitive-complexity) -- GTest assertions inflate it.
TEST_F(VariantExternalMetaBatchTest, ConcurrentSecondBatchFailureReplacesCachedReader) {
    ASSERT_NO_FATAL_FAILURE(write_batches({300 << 10, 300 << 10, 1 << 20, 0}));
    ASSERT_NO_FATAL_FAILURE(init_cache());
    auto failed = std::static_pointer_cast<VariantColumnReader>(cached);

    const auto injected = Status::IOError("injected failure reading second V3 metadata batch");
    {
        constexpr auto read_point = "ExternalColMetaUtil::read_col_meta:read_status";
        auto* sync = SyncPoint::get_instance();
        std::atomic<int> reads {0};
        std::promise<bool> contended;
        std::promise<void> second_read;
        std::promise<void> resume_read;
        auto resume = resume_read.get_future();
        DEFER({
            sync->disable_processing();
            sync->clear_call_back(read_point);
        });
        sync->set_call_back(read_point, [&](auto&& args) {
            if (++reads == 2) {
                second_read.set_value();
                if (resume.wait_for(std::chrono::seconds(30)) != std::future_status::ready) {
                    *try_any_cast<Status*>(args[0]) =
                            Status::IOError("timed out waiting to resume");
                    return;
                }
                *try_any_cast<Status*>(args[0]) = injected;
            }
        });
        sync->enable_processing();

        std::promise<void> second_started;
        std::future<Status> first;
        std::future<Status> second;
        std::future<bool> lookup;
        {
            // Release the callback before either future can join during unwinding.
            DEFER(resume_read.set_value());
            first = std::async(std::launch::async, [&] {
                SCOPED_INIT_THREAD_CONTEXT();
                return failed->load_external_meta_once();
            });
            ASSERT_EQ(second_read.get_future().wait_for(std::chrono::seconds(10)),
                      std::future_status::ready);

            second = std::async(std::launch::async, [&] {
                SCOPED_INIT_THREAD_CONTEXT();
                second_started.set_value();
                return failed->load_external_meta_once();
            });
            ASSERT_EQ(second_started.get_future().wait_for(std::chrono::seconds(10)),
                      std::future_status::ready);
            // Check the reader lock directly while the merge is paused.
            lookup = std::async(std::launch::async, [&] {
                SCOPED_INIT_THREAD_CONTEXT();
                auto& mutex = failed->_subcolumns_meta_mutex;
                const bool acquired = mutex.try_lock_shared();
                if (acquired) {
                    mutex.unlock_shared();
                }
                contended.set_value(!acquired);
                return failed->get_subcolumn_meta_by_path(PathInData("k0")) != nullptr;
            });
            auto result = contended.get_future();
            ASSERT_EQ(result.wait_for(std::chrono::seconds(10)), std::future_status::ready);
            EXPECT_TRUE(result.get());
            EXPECT_EQ(second.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
        }

        EXPECT_TRUE(lookup.get());
        EXPECT_EQ(first.get().to_string(), injected.to_string());
        EXPECT_EQ(second.get().to_string(), injected.to_string());
        EXPECT_EQ(reads.load(), 2);
    }
    EXPECT_EQ(failed->healthy_status().to_string(), injected.to_string());
    EXPECT_NE(failed->get_subcolumn_meta_by_path(PathInData("k0")), nullptr);
    EXPECT_NE(failed->get_subcolumn_meta_by_path(PathInData("k1")), nullptr);
    EXPECT_EQ(failed->get_subcolumn_meta_by_path(PathInData("k2")), nullptr);

    ASSERT_TRUE(cache->get_column_reader(1, &cached, &reader_stats).ok());
    auto replacement = std::static_pointer_cast<VariantColumnReader>(cached);
    ASSERT_NE(failed, replacement);
    ASSERT_TRUE(replacement->load_external_meta_once().ok());
    EXPECT_TRUE(replacement->healthy_status().ok());
    const auto& counts = replacement->get_stats()->subcolumns_non_null_size;
    ASSERT_EQ(counts.size(), 4);
    for (int i = 0; i < 4; ++i) {
        const auto key = "k" + std::to_string(i);
        EXPECT_NE(replacement->get_subcolumn_meta_by_path(PathInData(key)), nullptr);
        EXPECT_EQ(counts.at(key), i + 1);
    }
}

// End-to-end test: use ExternalColMetaUtil to write external ColumnMeta region + CMO
// into a V3 segment-like file, then read footer back and verify:
//  - footer.version() is V3
//  - external meta pointers / uid->col_id map are present and valid
//  - ColumnMetaPB can be read back through CMO by col_id
TEST(ExternalColMetaUtilTest, WriteAndReadV3SegmentExternalMetaRoundTrip) {
    // 1. Build a simple footer with two top-level columns so uid->col_id map is deterministic.
    SegmentFooterPB footer;
    {
        auto* col0 = footer.add_columns();
        col0->set_column_id(0);
        col0->set_unique_id(10);
        col0->set_type(int(FieldType::OLAP_FIELD_TYPE_INT));
        col0->set_length(4);
        col0->set_encoding(DEFAULT_ENCODING);
        col0->set_compression(CompressionTypePB::LZ4);
        col0->set_is_nullable(false);

        auto* col1 = footer.add_columns();
        col1->set_column_id(1);
        col1->set_unique_id(20);
        col1->set_type(int(FieldType::OLAP_FIELD_TYPE_BIGINT));
        col1->set_length(8);
        col1->set_encoding(DEFAULT_ENCODING);
        col1->set_compression(CompressionTypePB::LZ4);
        col1->set_is_nullable(true);
    }

    // Stamp V3 version like SegmentWriter::_write_footer does for external meta enabled tablets.
    footer.set_version(segment_v2::SEGMENT_FOOTER_VERSION_V3_EXT_COL_META);

    std::string file_path = make_test_file_path("v3_ext_col_meta_segment.bin");
    auto fs = io::global_local_filesystem();
    io::FileWriterPtr fw;
    Status st = fs->create_file(file_path, &fw);
    ASSERT_TRUE(st.ok()) << st.to_json();

    // Simulate real segment layout: write some dummy data pages before external meta region
    // so that `col_meta_region_start` is non-zero (as in production segments).
    {
        std::string dummy_data(16, 'X');
        ASSERT_TRUE(fw->append(Slice(dummy_data)).ok());
    }

    // 2. Write external ColumnMeta region + CMO + uid->col_id mapping.
    st = ExternalColMetaUtil::write_external_column_meta(
            fw.get(), &footer, CompressionTypePB::LZ4,
            [fw_raw = fw.get()](const std::vector<Slice>& slices) {
                return fw_raw->appendv(slices.data(), slices.size());
            });
    ASSERT_TRUE(st.ok()) << st.to_json();

    // After write_external_column_meta, inline footer.columns() are cleared in V3 mode.
    ASSERT_EQ(footer.columns_size(), 0);

    // 3. Finish by appending footer + trailer and close writer.
    st = append_footer_trailer(fw.get(), &footer);
    ASSERT_TRUE(st.ok()) << st.to_json();
    ASSERT_TRUE(fw->close().ok());

    // 4. Re-open file, parse footer back from on-disk trailer, and verify footer.version() is V3.
    io::FileReaderSPtr fr;
    io::FileReaderOptions opts;
    st = fs->open_file(file_path, &fr, &opts);
    ASSERT_TRUE(st.ok()) << st.to_json();

    SegmentFooterPB loaded_footer;
    st = read_footer_from_file(fr, &loaded_footer);
    ASSERT_TRUE(st.ok()) << st.to_json();
    EXPECT_EQ(loaded_footer.version(), segment_v2::SEGMENT_FOOTER_VERSION_V3_EXT_COL_META);

    // 5. Parse external meta pointers and uid->col_id mapping from the loaded footer.
    ExternalColMetaUtil::ExternalMetaPointers ptrs;
    ASSERT_TRUE(ExternalColMetaUtil::parse_external_meta_pointers(loaded_footer, &ptrs).ok());
    std::unordered_map<int32_t, size_t> uid2colid;
    ASSERT_TRUE(ExternalColMetaUtil::parse_uid_to_colid_map(loaded_footer, ptrs, &uid2colid).ok());
    ASSERT_EQ(uid2colid.size(), 2U);
    EXPECT_EQ(uid2colid[10], 0U);
    EXPECT_EQ(uid2colid[20], 1U);

    // 6. Read ColumnMetaPB back from external meta region and verify it matches the
    //    original unique_ids.
    ColumnMetaPB meta0;
    st = ExternalColMetaUtil::read_col_meta(fr, loaded_footer, ptrs, /*col_id=*/0, &meta0);
    ASSERT_TRUE(st.ok()) << st.to_json();
    EXPECT_EQ(meta0.unique_id(), 10);
    EXPECT_EQ(meta0.column_id(), 0);

    ColumnMetaPB meta1;
    st = ExternalColMetaUtil::read_col_meta(fr, loaded_footer, ptrs, /*col_id=*/1, &meta1);
    ASSERT_TRUE(st.ok()) << st.to_json();
    EXPECT_EQ(meta1.unique_id(), 20);
    EXPECT_EQ(meta1.column_id(), 1);
}

// Build a real Segment file with data rows, then verify that Segment::num_rows()
// matches the written row count and that footer metadata is consistent with schema.
TEST(ExternalColMetaUtilTest, BuildSegmentAndVerifyDataAndFooterMeta) {
    // 1. Build a simple UNIQUE_KEYS tablet schema: one key column, one value column.
    std::vector<TabletColumnPtr> columns;
    columns.emplace_back(create_int_key(/*id=*/0));
    columns.emplace_back(create_int_value(/*id=*/1));
    TabletSchemaSPtr tablet_schema = create_schema(columns, UNIQUE_KEYS);
    // Enable external ColumnMetaPB so that SegmentWriter produces a V3 footer with
    // externalized column meta region + column_meta_entries.
    tablet_schema->set_storage_format(TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3);

    // 2. Use existing build_segment helper (SegmentWriter-based) to write a segment file.
    SegmentWriterOptions opts;
    opts.enable_unique_key_merge_on_write = true;
    const size_t nrows = 16;

    auto generator = [](size_t rid, int cid, Field& field) {
        // deterministic int payload: value = rid * 10 + cid
        field = Field::create_field<TYPE_INT>(int32_t(rid * 10 + cid));
    };

    const test::ScopedTempDirectory segment_dir("external_col_meta_segment");
    std::shared_ptr<Segment> segment;
    std::string segment_path;
    build_segment(opts, tablet_schema,
                  /*segment_id=*/0, tablet_schema, nrows, generator, &segment,
                  segment_dir.path().string(), &segment_path);

    ASSERT_NE(segment, nullptr);

    // 3. Verify basic segment data property (row count).
    EXPECT_EQ(segment->num_rows(), nrows);

    // 4. Verify external ColumnMetaPB region is actually written on disk and consistent with schema.
    auto fs = io::global_local_filesystem();
    io::FileReaderSPtr fr;
    io::FileReaderOptions reader_opts;
    Status st = fs->open_file(segment_path, &fr, &reader_opts);
    ASSERT_TRUE(st.ok()) << st.to_json();

    SegmentFooterPB loaded_footer;
    st = read_footer_from_file(fr, &loaded_footer);
    ASSERT_TRUE(st.ok()) << st.to_json();
    EXPECT_EQ(loaded_footer.version(), segment_v2::SEGMENT_FOOTER_VERSION_V3_EXT_COL_META);

    ExternalColMetaUtil::ExternalMetaPointers ptrs;
    ASSERT_TRUE(ExternalColMetaUtil::parse_external_meta_pointers(loaded_footer, &ptrs).ok());
    ASSERT_EQ(ptrs.num_columns, tablet_schema->num_columns());

    // Read back per-column meta from external region and check uid/col_id mapping.
    for (uint32_t cid = 0; cid < ptrs.num_columns; ++cid) {
        ColumnMetaPB meta;
        st = ExternalColMetaUtil::read_col_meta(fr, loaded_footer, ptrs, cid, &meta);
        ASSERT_TRUE(st.ok()) << st.to_json();
        EXPECT_EQ(meta.unique_id(), tablet_schema->column(cid).unique_id());
        EXPECT_EQ(meta.column_id(), cid);
    }
}

// Validate argument checks in read_col_meta that do not trigger any IO.
TEST(ExternalColMetaUtilTest, ReadColMetaArgumentValidation) {
    SegmentFooterPB footer;
    // Prepare one entry.
    auto* e = footer.add_column_meta_entries();
    e->set_unique_id(1);
    e->set_length(16);

    ExternalColMetaUtil::ExternalMetaPointers ptrs;
    ColumnMetaPB meta;
    io::FileReaderSPtr dummy_reader; // not used on these failing paths

    // 1) col_id out of range.
    ptrs.num_columns = 1;
    ptrs.region_start = 100;
    ptrs.region_end = 200;
    Status st = ExternalColMetaUtil::read_col_meta(dummy_reader, footer, ptrs,
                                                   /*col_id=*/1, &meta);
    EXPECT_FALSE(st.ok());

    // 2) footer.column_meta_entries_size() != ptrs.num_columns.
    ptrs.num_columns = 2;
    st = ExternalColMetaUtil::read_col_meta(dummy_reader, footer, ptrs,
                                            /*col_id=*/0, &meta);
    EXPECT_FALSE(st.ok());

    // 3) Invalid meta slice (pos + size > region_end).
    ptrs.num_columns = 1;
    ptrs.region_start = 100;
    ptrs.region_end = 105;
    footer.mutable_column_meta_entries(0)->set_length(32);
    st = ExternalColMetaUtil::read_col_meta(dummy_reader, footer, ptrs,
                                            /*col_id=*/0, &meta);
    EXPECT_FALSE(st.ok());
}

// Validate IO and parse error handling paths in read_col_meta.
TEST(ExternalColMetaUtilTest, ReadColMetaIOAndParseErrors) {
    auto fs = io::global_local_filesystem();

    // 1) Short read: file smaller than declared ColumnMetaPB length.
    std::string short_path = make_test_file_path("read_col_meta_short.bin");
    io::FileWriterPtr fw;
    Status st = fs->create_file(short_path, &fw);
    ASSERT_TRUE(st.ok()) << st.to_json();
    std::string small_payload = "abcd";
    ASSERT_TRUE(fw->append(Slice(small_payload)).ok());
    ASSERT_TRUE(fw->close().ok());

    io::FileReaderSPtr short_fr;
    io::FileReaderOptions ropts;
    st = fs->open_file(short_path, &short_fr, &ropts);
    ASSERT_TRUE(st.ok()) << st.to_json();

    SegmentFooterPB footer;
    auto* e = footer.add_column_meta_entries();
    e->set_unique_id(1);
    e->set_length(static_cast<uint32_t>(small_payload.size() * 2)); // request more than exists

    ExternalColMetaUtil::ExternalMetaPointers ptrs;
    ptrs.region_start = 0;
    ptrs.region_end = ptrs.region_start + e->length();
    ptrs.num_columns = 1;

    ColumnMetaPB meta;
    st = ExternalColMetaUtil::read_col_meta(short_fr, footer, ptrs, /*col_id=*/0, &meta);
    EXPECT_FALSE(st.ok()); // short read should fail

    // 2) Parse error: enough bytes but not a valid ColumnMetaPB.
    std::string parse_path = make_test_file_path("read_col_meta_parse.bin");
    st = fs->create_file(parse_path, &fw);
    ASSERT_TRUE(st.ok()) << st.to_json();
    std::string bogus(32, '\xff');
    ASSERT_TRUE(fw->append(Slice(bogus)).ok());
    ASSERT_TRUE(fw->close().ok());

    io::FileReaderSPtr parse_fr;
    st = fs->open_file(parse_path, &parse_fr, &ropts);
    ASSERT_TRUE(st.ok()) << st.to_json();

    footer.clear_column_meta_entries();
    e = footer.add_column_meta_entries();
    e->set_unique_id(1);
    e->set_length(static_cast<uint32_t>(bogus.size()));

    ptrs.region_start = 0;
    ptrs.region_end = ptrs.region_start + e->length();
    ptrs.num_columns = 1;

    st = ExternalColMetaUtil::read_col_meta(parse_fr, footer, ptrs, /*col_id=*/0, &meta);
    EXPECT_FALSE(st.ok()); // ParseFromArray should fail on bogus data
}

// Ensure write_external_column_meta is a no-op when there are no columns.
TEST(ExternalColMetaUtilTest, WriteExternalColumnMetaEmptyColumns) {
    SegmentFooterPB footer;
    ASSERT_EQ(footer.columns_size(), 0);

    std::string file_path = make_test_file_path("empty_footer_ext_meta.bin");
    auto fs = io::global_local_filesystem();
    io::FileWriterPtr fw;
    Status st = fs->create_file(file_path, &fw);
    ASSERT_TRUE(st.ok()) << st.to_json();

    st = ExternalColMetaUtil::write_external_column_meta(
            fw.get(), &footer, CompressionTypePB::LZ4,
            [fw_raw = fw.get()](const std::vector<Slice>& slices) {
                return fw_raw->appendv(slices.data(), slices.size());
            });
    EXPECT_TRUE(st.ok()) << st.to_json();
    // No column meta entries or region start should be written for empty footer.
    EXPECT_EQ(footer.columns_size(), 0);
    EXPECT_EQ(footer.column_meta_entries_size(), 0);
    EXPECT_EQ(footer.col_meta_region_start(), 0);
    EXPECT_TRUE(fw->close().ok());
}
