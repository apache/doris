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

// Exercises numeric BKD writes through IndexColumnWriter into a sealed SNII container. Checks row IDs, KeyCoder encoding, NULL bitmap, and native reads.

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <functional>
#include <future>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "cloud/config.h"
#include "common/config.h"
#include "common/exception.h"
#include "common/status.h"
#include "cpp/sync_point.h"
#include "io/cache/cached_remote_file_reader.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/memory/cache_manager.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/index_query_context.h"
#include "storage/index/index_writer.h"
#include "storage/index/inverted/common/inverted_index_cache.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/index/inverted/snii/bkd/bkd_builder.h"
#include "storage/index/inverted/snii/bkd/bkd_format.h"
#include "storage/index/inverted/snii/bkd/bkd_index_block.h"
#include "storage/index/inverted/snii/bkd/bkd_reader.h"
#include "storage/index/inverted/snii/bkd/bkd_types.h"
#include "storage/index/inverted/snii/bkd/leaf_codec.h"
#include "storage/index/inverted/snii/encoding/byte_sink.h"
#include "storage/index/inverted/snii/format/metadata_directory.h"
#include "storage/index/inverted/snii/format/null_bitmap.h"
#include "storage/index/inverted/snii/io/file_writer.h"
#include "storage/index/inverted/snii/io/local_file.h"
#include "storage/index/inverted/snii/reader/snii_segment_reader.h"
#include "storage/index/inverted/snii/snii_bkd_index_reader.h"
#include "storage/index/inverted/snii/snii_bkd_index_writer.h"
#include "storage/index/inverted/snii/snii_doris_adapter.h"
#include "storage/index/inverted/snii/staged_file_probe.h"
#include "storage/index/inverted/snii/writer/snii_build_memory_tracker.h"
#include "storage/index/inverted/snii/writer/snii_compound_writer.h"
#include "storage/key_coder.h"
#include "storage/segment/column_reader.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/test_config.h"
#include "util/defer_op.h"

namespace doris::segment_v2 {
namespace {

using ::doris::snii::bkd::BkdReader;
using ::doris::snii::bkd::BkdSections;
using ::doris::snii::format::LogicalIndexMetadataRef;
using ::doris::snii::format::NamedBlobFileRef;

constexpr int64_t kIndexId = 11;
// A second index of the same file, in the tests that write two.
constexpr int64_t kOtherIndexId = 12;
constexpr FieldType kFieldType = FieldType::OLAP_FIELD_TYPE_BIGINT;
constexpr const char* kTestDir = "./ut_dir/snii_bkd_adapter_test";

void assert_ok(const Status& status) {
    ASSERT_TRUE(status.ok()) << status.to_string();
}

void init_bkd_index_meta(TabletIndex* meta, int64_t index_id = kIndexId,
                         int32_t col_unique_id = 0) {
    TabletIndexPB pb;
    pb.set_index_type(IndexType::INVERTED);
    pb.set_index_id(index_id);
    pb.set_index_name("bkd_idx");
    pb.add_col_unique_id(col_unique_id);
    meta->init_from_pb(pb);
}

// The one encoder both sides must agree on, resolved from the index's OWN field
// type (INV-1).
std::string encode(int64_t value) {
    std::string out;
    get_key_coder(kFieldType)->full_encode_ascending(&value, &out);
    return out;
}

::doris::snii::Slice slice_of(const std::string& bytes) {
    return ::doris::snii::Slice(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size());
}

// One row of the source column: either a value or a NULL.
struct Row {
    bool is_null = false;
    int64_t value = 0;
};

// A deterministic column with NULL runs interleaved between value runs, so the
// adapter's row-id bookkeeping is exercised in both directions.
std::vector<Row> sample_rows(uint32_t count, int64_t span) {
    std::vector<Row> rows;
    uint64_t state = 0x9E3779B97F4A7C15ULL;
    for (uint32_t i = 0; i < count; ++i) {
        state = state * 6364136223846793005ULL + 1442695040888963407ULL;
        // Every 7th run of 3 rows is NULL.
        if ((i / 3) % 7 == 6) {
            rows.push_back(Row {true, 0});
            continue;
        }
        rows.push_back(
                Row {false, static_cast<int64_t>(state % static_cast<uint64_t>(2 * span)) - span});
    }
    return rows;
}

roaring::Roaring brute_force(const std::vector<Row>& rows, int64_t low, int64_t high) {
    roaring::Roaring hits;
    for (uint32_t rid = 0; rid < rows.size(); ++rid) {
        if (!rows[rid].is_null && rows[rid].value >= low && rows[rid].value <= high) {
            hits.add(rid);
        }
    }
    return hits;
}

roaring::Roaring null_rows(const std::vector<Row>& rows) {
    roaring::Roaring nulls;
    for (uint32_t rid = 0; rid < rows.size(); ++rid) {
        if (rows[rid].is_null) {
            nulls.add(rid);
        }
    }
    return nulls;
}

// One BKD index of a segment and the rows of the column it indexes.
struct IndexedColumn {
    const TabletIndex* meta = nullptr;
    const std::vector<Row>* rows = nullptr;
};

// Drives the adapter exactly the way the segment writer does: consecutive
// non-null rows arrive as ONE add_values call over a contiguous CppType array,
// and each NULL run as one add_nulls.
void write_segment(const std::string& prefix, const std::vector<IndexedColumn>& columns) {
    io::FileWriterPtr file_writer;
    assert_ok(io::global_local_filesystem()->create_file(
            InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer));
    IndexFileWriter index_file_writer(io::global_local_filesystem(), prefix, "test_rowset",
                                      /*seg_id=*/0, InvertedIndexStorageFormatPB::SNII,
                                      std::move(file_writer), /*can_use_ram_dir=*/true,
                                      /*tablet_id=*/301);

    for (const IndexedColumn& column : columns) {
        const std::vector<Row>& rows = *column.rows;
        SniiBkdIndexColumnWriter writer(&index_file_writer, column.meta, kFieldType);
        assert_ok(writer.init());

        size_t i = 0;
        while (i < rows.size()) {
            size_t j = i;
            while (j < rows.size() && rows[j].is_null == rows[i].is_null) {
                ++j;
            }
            if (rows[i].is_null) {
                assert_ok(writer.add_nulls(static_cast<uint32_t>(j - i)));
            } else {
                std::vector<int64_t> run;
                for (size_t k = i; k < j; ++k) {
                    run.push_back(rows[k].value);
                }
                assert_ok(writer.add_values(reinterpret_cast<const uint8_t*>(run.data()),
                                            run.size()));
            }
            i = j;
        }
        assert_ok(writer.finish());
    }
    assert_ok(index_file_writer.begin_close());
    assert_ok(index_file_writer.finish_close());
}

void write_segment(const std::string& prefix, const TabletIndex& meta,
                   const std::vector<Row>& rows) {
    write_segment(prefix, {{.meta = &meta, .rows = &rows}});
}

// Resolves the sealed container's blob entry into the reader's two extents plus
// the raw null-bitmap sub-file bytes. Driven off the CONTAINER's own directory,
// never off anything the producer remembered.
struct OpenedIndex {
    std::unique_ptr<::doris::snii::io::LocalFileReader> file;
    std::unique_ptr<::doris::snii::reader::SniiSegmentReader> segment;
    std::unique_ptr<BkdReader> reader;
    std::vector<uint8_t> null_bitmap_bytes;
};

void open_index(const std::string& prefix, OpenedIndex* out) {
    out->file = std::make_unique<::doris::snii::io::LocalFileReader>();
    assert_ok(out->file->open(InvertedIndexDescriptor::get_index_file_path_v2(prefix)));
    out->segment = std::make_unique<::doris::snii::reader::SniiSegmentReader>();
    assert_ok(::doris::snii::reader::SniiSegmentReader::open(out->file.get(), out->segment.get()));

    const LogicalIndexMetadataRef* entry = nullptr;
    assert_ok(out->segment->blob_entry(static_cast<uint64_t>(kIndexId), "", &entry));
    ASSERT_NE(entry, nullptr);

    BkdSections sections;
    const NamedBlobFileRef* nulls = nullptr;
    for (const NamedBlobFileRef& blob : entry->files) {
        if (blob.name == "bkd_data") {
            sections.data_offset = blob.offset;
            sections.data_length = blob.length;
        } else if (blob.name == "bkd_index") {
            sections.index_offset = blob.offset;
            sections.index_length = blob.length;
        } else if (blob.name == "bkd_nulls") {
            nulls = &blob;
        }
    }
    // bkd_nulls records the row count the writer saw, which stands in for the segment's row count.
    ASSERT_NE(nulls, nullptr);
    assert_ok(out->file->read_at(nulls->offset, nulls->length, &out->null_bitmap_bytes));
    ::doris::snii::format::NullBitmapReader null_reader;
    assert_ok(::doris::snii::format::NullBitmapReader::open(
            ::doris::snii::Slice(out->null_bitmap_bytes), &null_reader));
    assert_ok(BkdReader::open(out->file.get(), sections, null_reader.doc_count(), &out->reader));
}

roaring::Roaring decode_null_bitmap(const std::vector<uint8_t>& bytes) {
    roaring::Roaring nulls;
    if (bytes.empty()) {
        return nulls;
    }
    ::doris::snii::format::NullBitmapReader reader;
    EXPECT_TRUE(::doris::snii::format::NullBitmapReader::open(::doris::snii::Slice(bytes), &reader)
                        .ok());
    reader.copy_to(&nulls);
    return nulls;
}

class SniiBkdAdapterTest : public testing::Test {
protected:
    void SetUp() override {
        assert_ok(io::global_local_filesystem()->delete_directory(kTestDir));
        assert_ok(io::global_local_filesystem()->create_directory(kTestDir));
        init_bkd_index_meta(&_meta);
        // A REAL query cache, installed the way the other SNII reader tests do
        // it: the reader consults it on every query, so leaving the process-wide
        // one unset would exercise a path production never takes.
        _previous_query_cache = ExecEnv::GetInstance()->get_inverted_index_query_cache();
        _query_cache.reset(InvertedIndexQueryCache::create_global_cache(1024 * 1024, 1));
        ExecEnv::GetInstance()->set_inverted_index_query_cache(_query_cache.get());
    }
    void TearDown() override {
        ExecEnv::GetInstance()->set_inverted_index_query_cache(_previous_query_cache);
        _query_cache.reset();
        EXPECT_TRUE(io::global_local_filesystem()->delete_directory(kTestDir).ok());
    }

    InvertedIndexQueryCache* _previous_query_cache = nullptr;
    std::unique_ptr<InvertedIndexQueryCache> _query_cache;
    // A path PREFIX, not a file name: IndexFileWriter and IndexFileReader both
    // append the v2 suffix themselves, and the reader would look in the wrong
    // place if the two disagreed.
    std::string test_path(const std::string& name) const {
        return std::string(kTestDir) + "/" + name;
    }
    TabletIndex _meta;
};

// The whole contract in one pass: what the segment writer pushed in comes back
// out of the sealed container, answered by the native reader.
TEST_F(SniiBkdAdapterTest, NumericColumnLandsInTheContainerAsAQueryableBkd) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("numeric");
    write_segment(path, _meta, rows);

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));

    // doc_count counts rows that own a point, so the NULL rows must NOT be in it.
    EXPECT_EQ(opened.reader->point_count(), rows.size() - null_rows(rows).cardinality());
    EXPECT_EQ(opened.reader->doc_count(), rows.size() - null_rows(rows).cardinality());

    for (const auto& [low, high] : std::vector<std::pair<int64_t, int64_t>> {
                 {-500, 499}, {-100, 100}, {0, 0}, {200, 201}, {-1000, -600}, {499, 499}}) {
        SCOPED_TRACE("range [" + std::to_string(low) + ", " + std::to_string(high) + "]");
        const std::string lower = encode(low);
        const std::string upper = encode(high);
        roaring::Roaring hits;
        assert_ok(opened.reader->range(slice_of(lower), true, slice_of(upper), true, &hits));
        EXPECT_TRUE(hits == brute_force(rows, low, high));
    }
}

// The bkd_data staging file must be gone once the container has sealed, even
// though the producer is still alive. It routinely is: IndexBuilder's SNII ADD
// INDEX path keeps every writer in _index_column_writers until the whole rowset
// has been closed, and a close error returns before that map is cleared. Since
// bkd_data is sized by the point count, a producer that keeps holding it pins one
// such file per numeric index per segment on the temp filesystem.
//
// write_segment() above already keeps its writer alive across begin_close(), so
// this asserts what that flow was silently doing rather than inventing a shape.
TEST_F(SniiBkdAdapterTest, SealingDrainsTheStagedDataWhileTheProducerIsStillAlive) {
    const std::set<std::string> before = doris::snii_test::snii_staged_files("bkd_data");
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string prefix = test_path("held_producer");

    io::FileWriterPtr file_writer;
    assert_ok(io::global_local_filesystem()->create_file(
            InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer));
    IndexFileWriter index_file_writer(io::global_local_filesystem(), prefix, "held_rowset",
                                      /*seg_id=*/0, InvertedIndexStorageFormatPB::SNII,
                                      std::move(file_writer), /*can_use_ram_dir=*/true,
                                      /*tablet_id=*/302);

    SniiBkdIndexColumnWriter writer(&index_file_writer, &_meta, kFieldType);
    assert_ok(writer.init());
    std::vector<int64_t> values;
    for (const Row& row : rows) {
        if (!row.is_null) {
            values.push_back(row.value);
        }
    }
    assert_ok(writer.add_values(reinterpret_cast<const uint8_t*>(values.data()), values.size()));
    assert_ok(writer.finish());
    // Sanity: its absence below must mean the seal drained it, not that it was
    // never staged.
    ASSERT_EQ(doris::snii_test::snii_staged_files("bkd_data").size(), before.size() + 1);

    assert_ok(index_file_writer.begin_close());
    // `writer` is STILL in scope here, exactly as it is in IndexBuilder.
    EXPECT_EQ(doris::snii_test::snii_staged_files("bkd_data"), before)
            << "sealing left bkd_data pinned by the producer";
    assert_ok(index_file_writer.finish_close());
}

// The writer's build memory is visible in the process-wide SNII build tracker while it is held, as
// the text writer's is: the NULL docids until finish() moves them into the bitmap, the builder's
// point buffer until the build is done. None of it may stay charged once finish() returns, even
// though the producer is still alive (IndexBuilder keeps it until the rowset is closed).
TEST_F(SniiBkdAdapterTest, BuildMemoryIsChargedAndGivenBackAtFinish) {
    ::doris::MemTracker* tracker = ::doris::snii::writer::snii_build_mem_tracker();
    const int64_t baseline = tracker->consumption();
    const int64_t registered_baseline = ::doris::snii::writer::snii_registered_build_bytes();

    const std::string prefix = test_path("accounted_producer");
    io::FileWriterPtr file_writer;
    assert_ok(io::global_local_filesystem()->create_file(
            InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer));
    IndexFileWriter index_file_writer(io::global_local_filesystem(), prefix, "accounted_rowset",
                                      /*seg_id=*/0, InvertedIndexStorageFormatPB::SNII,
                                      std::move(file_writer), /*can_use_ram_dir=*/true,
                                      /*tablet_id=*/303);
    SniiBkdIndexColumnWriter writer(&index_file_writer, &_meta, kFieldType);
    assert_ok(writer.init());

    constexpr uint32_t kNulls = 600000;
    assert_ok(writer.add_nulls(kNulls));
    std::vector<int64_t> values(1000);
    std::iota(values.begin(), values.end(), 0);
    assert_ok(writer.add_values(reinterpret_cast<const uint8_t*>(values.data()), values.size()));
    // At least the 4 bytes of every NULL docid, and the builder's point buffer on top. The
    // NULL docids are one change larger than a publish step, so none of it is held back.
    EXPECT_GE(tracker->consumption() - baseline, static_cast<int64_t>(kNulls) * 4);
    // A BKD build cannot be reclaimed by a forced spill, so it is not offered to the spill decision.
    EXPECT_EQ(::doris::snii::writer::snii_registered_build_bytes(), registered_baseline);

    assert_ok(writer.finish());
    EXPECT_EQ(tracker->consumption(), baseline)
            << "finish() left build memory charged to a producer that is still alive";

    assert_ok(index_file_writer.begin_close());
    assert_ok(index_file_writer.finish_close());
}

// NULL rows are carried by the SNII null-bitmap POD, not by the point set: a
// NULL that leaked in as a point would answer `col > x` for a row that has no
// value at all.
TEST_F(SniiBkdAdapterTest, NullRowsBecomeANullBitmapNotPoints) {
    const std::vector<Row> rows = sample_rows(2000, 50);
    const std::string path = test_path("nulls");
    write_segment(path, _meta, rows);

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));

    const roaring::Roaring expected = null_rows(rows);
    ASSERT_GT(expected.cardinality(), 0U) << "the fixture must actually contain NULLs";
    EXPECT_TRUE(decode_null_bitmap(opened.null_bitmap_bytes) == expected);

    // The unbounded range is every row that owns a point -- exactly the
    // complement of the null set over [0, row_count).
    roaring::Roaring all;
    assert_ok(
            opened.reader->range(::doris::snii::Slice(), true, ::doris::snii::Slice(), true, &all));
    roaring::Roaring complement;
    complement.addRange(0, rows.size());
    complement -= expected;
    EXPECT_TRUE(all == complement);
}

// An all-NULL column produces an empty BKD and a full null bitmap.
TEST_F(SniiBkdAdapterTest, AllNullColumnSealsAnEmptyIndex) {
    std::vector<Row> rows;
    for (uint32_t i = 0; i < 500; ++i) {
        rows.push_back(Row {true, 0});
    }
    const std::string path = test_path("all_null");
    write_segment(path, _meta, rows);

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));
    EXPECT_TRUE(opened.reader->empty());
    EXPECT_EQ(opened.reader->point_count(), 0U);
    EXPECT_TRUE(decode_null_bitmap(opened.null_bitmap_bytes) == null_rows(rows));

    roaring::Roaring hits;
    const std::string lower = encode(-1);
    const std::string upper = encode(1);
    assert_ok(opened.reader->range(slice_of(lower), true, slice_of(upper), true, &hits));
    EXPECT_TRUE(hits.isEmpty());
}

// A column with no NULL at all must not emit a null-bitmap sub-file whose
// decode says otherwise; the reader-side has_null path keys off this.
TEST_F(SniiBkdAdapterTest, ColumnWithoutNullsCarriesAnEmptyNullSet) {
    std::vector<Row> rows;
    for (uint32_t i = 0; i < 800; ++i) {
        rows.push_back(Row {false, static_cast<int64_t>(i) - 400});
    }
    const std::string path = test_path("no_null");
    write_segment(path, _meta, rows);

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));
    EXPECT_EQ(opened.reader->point_count(), rows.size());
    EXPECT_TRUE(decode_null_bitmap(opened.null_bitmap_bytes).isEmpty());
}

// The adapter must encode through the INDEX's field type. Driving an INT index
// keeps 4-byte points; if the adapter fell back to a wider stride or another
// coder the values would still round-trip self-consistently but compare in the
// wrong order, which only a semantic oracle catches.
TEST_F(SniiBkdAdapterTest, EncodesThroughTheIndexFieldTypeNotTheWidestOne) {
    io::FileWriterPtr file_writer;
    const std::string path = test_path("int32");
    assert_ok(io::global_local_filesystem()->create_file(
            InvertedIndexDescriptor::get_index_file_path_v2(path), &file_writer));
    IndexFileWriter index_file_writer(io::global_local_filesystem(), path, "test_rowset",
                                      /*seg_id=*/0, InvertedIndexStorageFormatPB::SNII,
                                      std::move(file_writer), /*can_use_ram_dir=*/true,
                                      /*tablet_id=*/301);

    SniiBkdIndexColumnWriter writer(&index_file_writer, &_meta, FieldType::OLAP_FIELD_TYPE_INT);
    assert_ok(writer.init());
    // Straddles zero so the sign-bit flip is the thing under test.
    const std::vector<int32_t> values = {-2147483648, -1, 0, 1, 2147483647, -5, 5};
    assert_ok(writer.add_values(reinterpret_cast<const uint8_t*>(values.data()), values.size()));
    assert_ok(writer.finish());
    assert_ok(index_file_writer.begin_close());
    assert_ok(index_file_writer.finish_close());

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));
    EXPECT_EQ(opened.reader->header().bytes_per_dim, sizeof(int32_t));
    EXPECT_EQ(opened.reader->header().field_type, FieldType::OLAP_FIELD_TYPE_INT);

    const auto encode_int = [](int32_t v) {
        std::string out;
        get_key_coder(FieldType::OLAP_FIELD_TYPE_INT)->full_encode_ascending(&v, &out);
        return out;
    };
    // Everything strictly below zero: rows 0, 1, 5.
    const std::string upper = encode_int(-1);
    roaring::Roaring hits;
    assert_ok(opened.reader->range(::doris::snii::Slice(), true, slice_of(upper), true, &hits));
    roaring::Roaring expected;
    expected.add(0);
    expected.add(1);
    expected.add(5);
    EXPECT_TRUE(hits == expected);
}

// Read the sealed index through the Doris InvertedIndexReader interface.

// A query context with the searcher cache DISABLED by default, so each test opens its own
// reader and cannot pass or fail because of another test's cache entry.
class QueryContextFixture {
public:
    explicit QueryContextFixture(bool enable_searcher_cache = false) {
        TQueryOptions query_options;
        query_options.enable_inverted_index_searcher_cache = enable_searcher_cache;
        _runtime_state.set_query_options(query_options);
        _context->io_ctx = &_io_ctx;
        _context->stats = &_stats;
        _context->runtime_state = &_runtime_state;
    }
    const IndexQueryContextPtr& context() { return _context; }
    const OlapReaderStatistics& stats() const { return _stats; }
    // The query's IO context, for a test that sets the session's read options.
    io::IOContext& io_ctx() { return _io_ctx; }
    // Cancels the query with `reason`, as the fragment does.
    void cancel(const Status& reason) { _runtime_state.cancel(reason); }

private:
    OlapReaderStatistics _stats;
    io::IOContext _io_ctx;
    RuntimeState _runtime_state;
    IndexQueryContextPtr _context = std::make_shared<IndexQueryContext>();
};

std::shared_ptr<IndexFileReader> open_file_reader(const std::string& path) {
    auto reader = std::make_shared<IndexFileReader>(io::global_local_filesystem(), path,
                                                    InvertedIndexStorageFormatPB::SNII);
    EXPECT_TRUE(reader->init().ok());
    return reader;
}

Field int64_field(int64_t value) {
    return Field::create_field<TYPE_BIGINT>(value);
}

// The predicate path: an ordinary comparison over a numeric column reaches the
// SNII BKD through query(), and must answer exactly what a scan would.
TEST_F(SniiBkdAdapterTest, ReaderAnswersComparisonPredicates) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("read_cmp");
    write_segment(path, _meta, rows);

    QueryContextFixture fixture;
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());

    struct Case {
        InvertedIndexQueryType type;
        int64_t value;
    };
    const std::vector<Case> cases = {
            {InvertedIndexQueryType::EQUAL_QUERY, 17},
            {InvertedIndexQueryType::EQUAL_QUERY, -400},
            {InvertedIndexQueryType::LESS_THAN_QUERY, 0},
            {InvertedIndexQueryType::LESS_EQUAL_QUERY, 0},
            {InvertedIndexQueryType::GREATER_THAN_QUERY, 250},
            {InvertedIndexQueryType::GREATER_EQUAL_QUERY, 250},
            {InvertedIndexQueryType::LESS_THAN_QUERY, -600},
            {InvertedIndexQueryType::GREATER_EQUAL_QUERY, 600},
    };
    for (const Case& c : cases) {
        SCOPED_TRACE("type " + std::to_string(static_cast<int>(c.type)) + " value " +
                     std::to_string(c.value));
        auto bitmap = std::make_shared<roaring::Roaring>();
        assert_ok(reader->query(fixture.context(), "c1", int64_field(c.value), c.type, bitmap));

        roaring::Roaring expected;
        for (uint32_t rid = 0; rid < rows.size(); ++rid) {
            if (rows[rid].is_null) {
                continue;
            }
            const int64_t v = rows[rid].value;
            const bool hit = (c.type == InvertedIndexQueryType::EQUAL_QUERY)        ? v == c.value
                             : (c.type == InvertedIndexQueryType::LESS_THAN_QUERY)  ? v < c.value
                             : (c.type == InvertedIndexQueryType::LESS_EQUAL_QUERY) ? v <= c.value
                             : (c.type == InvertedIndexQueryType::GREATER_THAN_QUERY)
                                     ? v > c.value
                                     : v >= c.value;
            if (hit) {
                expected.add(rid);
            }
        }
        EXPECT_TRUE(*bitmap == expected);
    }
}

// A query shape the BKD cannot answer must be REFUSED, not approximated: the
// caller keeps the predicate and evaluates it normally.
TEST_F(SniiBkdAdapterTest, ReaderRefusesUnsupportedQueryTypes) {
    const std::vector<Row> rows = sample_rows(200, 20);
    const std::string path = test_path("read_refuse");
    write_segment(path, _meta, rows);

    QueryContextFixture fixture;
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    auto bitmap = std::make_shared<roaring::Roaring>();
    const Status status = reader->query(fixture.context(), "c1", int64_field(1),
                                        InvertedIndexQueryType::MATCH_ANY_QUERY, bitmap);
    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>()) << status.to_string();
}

// read_null_bitmap must surface the SNII null POD this segment actually carries;
// the NULL-aware predicate paths subtract it from their result.
TEST_F(SniiBkdAdapterTest, ReaderReadsTheNullBitmap) {
    const std::vector<Row> rows = sample_rows(1500, 40);
    const std::string path = test_path("read_nulls");
    write_segment(path, _meta, rows);

    QueryContextFixture fixture;
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    InvertedIndexQueryCacheHandle handle;
    assert_ok(reader->read_null_bitmap(fixture.context(), &handle));
    ASSERT_NE(handle.get_bitmap(), nullptr);
    // Without this the test would also pass against a reader that always
    // returned an EMPTY bitmap, which is exactly the failure it exists to catch.
    ASSERT_GT(null_rows(rows).cardinality(), 0U) << "the fixture must contain NULLs";
    EXPECT_TRUE(*handle.get_bitmap() == null_rows(rows));
}

// try_query answers from the leaf directory alone. It is an ESTIMATE, so the
// contract asserted here is the documented error bound, not equality.
TEST_F(SniiBkdAdapterTest, ReaderEstimatesCardinalityWithinTheDocumentedBound) {
    const std::vector<Row> rows = sample_rows(4000, 300);
    const std::string path = test_path("read_estimate");
    write_segment(path, _meta, rows);

    QueryContextFixture fixture;
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());

    for (const int64_t bound : {-300, -50, 0, 100, 299}) {
        SCOPED_TRACE("less than " + std::to_string(bound));
        size_t estimate = 0;
        assert_ok(reader->try_query(fixture.context(), "c1", int64_field(bound),
                                    InvertedIndexQueryType::LESS_THAN_QUERY, &estimate));
        uint64_t truth = 0;
        for (const Row& row : rows) {
            if (!row.is_null && row.value < bound) {
                ++truth;
            }
        }
        // A bound whose truth is 0 would be satisfied by any estimate below the
        // slack, so the interesting bounds must actually select something.
        if (bound > -300) {
            ASSERT_GT(truth, 0U) << "bound selects nothing; the assertion below is vacuous";
        }
        // Only the two boundary leaves are guessed at, each at half its count.
        const uint64_t slack = 2 * ((::doris::snii::bkd::kDefaultPointsPerLeaf + 1) / 2);
        EXPECT_LE(estimate, truth + slack);
        EXPECT_GE(estimate + slack, truth);
    }
}

// The reader must report itself as a BKD reader: the predicate layer routes on
// exactly this (comparison_predicate.h / in_list_predicate.h check for a BKD
// reader before pushing a numeric comparison down at all).
TEST_F(SniiBkdAdapterTest, ReaderIdentifiesAsBkd) {
    const std::vector<Row> rows = sample_rows(100, 10);
    const std::string path = test_path("read_type");
    write_segment(path, _meta, rows);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    EXPECT_EQ(reader->type(), InvertedIndexReaderType::BKD);
}

// A query over damaged index bytes must fail with INVERTED_INDEX_FILE_CORRUPTED, which makes the
// segment iterator evaluate the predicate row by row, and must leave no answer in the query cache.

// What one predicate returned through a fresh reader, and whether the query cache now holds it.
struct QueryOutcome {
    Status status;
    roaring::Roaring rows;
    bool cached = false;
};

QueryOutcome query_snii_bkd(const std::shared_ptr<SniiBkdIndexReader>& reader,
                            QueryContextFixture* fixture, InvertedIndexQueryType type,
                            int64_t value) {
    auto bitmap = std::make_shared<roaring::Roaring>();
    QueryOutcome outcome;
    outcome.status = reader->query(fixture->context(), "c1", int64_field(value), type, bitmap);
    outcome.rows = *bitmap;
    // The key SniiBkdIndexReader::query caches under.
    const InvertedIndexQueryCache::CacheKey key {
            reader->get_index_file_reader()->get_index_file_cache_key(&reader->get_index_meta()),
            "c1", type, encode(value)};
    InvertedIndexQueryCacheHandle handle;
    outcome.cached = InvertedIndexQueryCache::instance()->lookup(key, &handle);
    return outcome;
}

QueryOutcome query_snii_bkd(const std::string& path, const TabletIndex& meta,
                            uint64_t rows_of_segment, QueryContextFixture* fixture,
                            InvertedIndexQueryType type, int64_t value) {
    return query_snii_bkd(
            SniiBkdIndexReader::create_shared(&meta, open_file_reader(path), rows_of_segment),
            fixture, type, value);
}

// Reads the whole index file. Callers wrap it in ASSERT_NO_FATAL_FAILURE, so a failed read stops
// the test before it changes any byte.
void read_index_bytes(const std::string& prefix, std::vector<uint8_t>* bytes) {
    ::doris::snii::io::LocalFileReader file;
    const Status opened = file.open(InvertedIndexDescriptor::get_index_file_path_v2(prefix));
    ASSERT_TRUE(opened.ok()) << opened.to_string();
    const Status read = file.read_at(0, file.size(), bytes);
    ASSERT_TRUE(read.ok()) << read.to_string();
}

void write_index_bytes(const std::string& prefix, const std::vector<uint8_t>& bytes) {
    ::doris::snii::io::LocalFileWriter file;
    assert_ok(file.open(InvertedIndexDescriptor::get_index_file_path_v2(prefix)));
    assert_ok(file.append(::doris::snii::Slice(bytes)));
    assert_ok(file.finalize());
}

// The container directory entry of one sub-file of a sealed BKD index.
void sealed_bkd_file(const std::string& prefix, const std::string& name, NamedBlobFileRef* out,
                     int64_t index_id = kIndexId) {
    ::doris::snii::io::LocalFileReader file;
    assert_ok(file.open(InvertedIndexDescriptor::get_index_file_path_v2(prefix)));
    ::doris::snii::reader::SniiSegmentReader segment;
    assert_ok(::doris::snii::reader::SniiSegmentReader::open(&file, &segment));
    const LogicalIndexMetadataRef* entry = nullptr;
    assert_ok(segment.blob_entry(static_cast<uint64_t>(index_id), "", &entry));
    ASSERT_NE(entry, nullptr);
    for (const NamedBlobFileRef& blob : entry->files) {
        if (blob.name == name) {
            *out = blob;
            return;
        }
    }
    FAIL() << "the index has no " << name;
}

// One read of the file through DorisSniiFileReader, and what the IO context it reached the file with
// says: whether it is index metadata, which the file cache keeps in its index queue, whether it skips
// peer reads, and whether a cache miss leaves the file cache unwritten.
struct SniiRead {
    uint64_t offset = 0;
    size_t length = 0;
    bool is_index_data = false;
    bool bypass_peer_read = false;
    bool remote_only_on_miss = false;
};

// Records the reads DorisSniiFileReader makes while it is alive, and can fail the reads that start
// inside one sub-file with a chosen status.
class SniiReadRecorder {
public:
    SniiReadRecorder() {
        _sync_point->enable_processing();
        _sync_point->set_call_back(
                "DorisSniiFileReader::_read_at",
                [this](auto&& args) {
                    const auto offset = try_any_cast<uint64_t>(args[0]);
                    const auto length = try_any_cast<size_t>(args[1]);
                    const auto* io_ctx = try_any_cast<const io::IOContext*>(args[2]);
                    _reads.push_back(SniiRead {
                            .offset = offset,
                            .length = length,
                            .is_index_data = io_ctx->is_index_data,
                            .bypass_peer_read = io_ctx->bypass_peer_read,
                            .remote_only_on_miss = io_ctx->file_cache_miss_policy ==
                                                   io::FileCacheMissPolicy::REMOTE_ONLY_ON_MISS});
                    if (_failure.has_value() && inside(offset, _failure->first)) {
                        auto* ret = try_any_cast_ret<Status>(args);
                        ret->first = _failure->second;
                        ret->second = true;
                    }
                },
                &_guard);
    }
    // Leaves SyncPoint processing as it was, so a caller that had it on keeps its own callbacks.
    ~SniiReadRecorder() {
        if (!_sync_point_was_enabled) {
            _sync_point->disable_processing();
        }
    }

    SniiReadRecorder(const SniiReadRecorder&) = delete;
    SniiReadRecorder& operator=(const SniiReadRecorder&) = delete;

    // Every later read that starts inside `blob` returns `status` instead of reading.
    void fail_reads_of(const NamedBlobFileRef& blob, Status status) {
        _failure.emplace(blob, std::move(status));
    }

    const std::vector<SniiRead>& reads() const { return _reads; }

    // The recorded reads that start inside `blob`.
    std::vector<SniiRead> reads_inside(const NamedBlobFileRef& blob) const {
        std::vector<SniiRead> reads;
        std::ranges::copy_if(_reads, std::back_inserter(reads),
                             [&](const SniiRead& read) { return inside(read.offset, blob); });
        return reads;
    }

private:
    static bool inside(uint64_t offset, const NamedBlobFileRef& blob) {
        return offset >= blob.offset && offset - blob.offset < blob.length;
    }

    SyncPoint* const _sync_point = SyncPoint::get_instance();
    // Read before the constructor turns processing on.
    const bool _sync_point_was_enabled = _sync_point->get_enable();
    SyncPoint::CallbackGuard _guard;
    std::vector<SniiRead> _reads;
    std::optional<std::pair<NamedBlobFileRef, Status>> _failure;
};

// A bit flip anywhere in bkd_data must fail the query. bkd_data has no checksum of its own, so the
// crc32c the container directory keeps for the sub-file is what has to catch it.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, DamagedBkdDataFailsTheQuery) {
    std::vector<Row> rows;
    for (uint32_t i = 0; i < 40; ++i) {
        rows.push_back(Row {.is_null = false, .value = 2 * static_cast<int64_t>(i)});
    }
    const std::string pristine = test_path("crc_pristine");
    write_segment(pristine, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(pristine, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);
    std::vector<uint8_t> image;
    ASSERT_NO_FATAL_FAILURE(read_index_bytes(pristine, &image));

    QueryContextFixture fixture;
    const auto type = InvertedIndexQueryType::GREATER_EQUAL_QUERY;
    roaring::Roaring all;
    all.addRange(0, rows.size());
    const QueryOutcome intact = query_snii_bkd(pristine, _meta, rows.size(), &fixture, type, 0);
    assert_ok(intact.status);
    ASSERT_TRUE(intact.rows == all);
    // Shows that `cached` below probes the key the reader caches under.
    ASSERT_TRUE(intact.cached);

    uint64_t answered = 0;
    uint64_t wrong = 0;
    uint64_t cached = 0;
    for (uint64_t i = 0; i < data.length; ++i) {
        std::vector<uint8_t> damaged = image;
        damaged[data.offset + i] ^= 0x01;
        const std::string path = test_path("crc_flip_" + std::to_string(i));
        ASSERT_NO_FATAL_FAILURE(write_index_bytes(path, damaged));
        const QueryOutcome outcome = query_snii_bkd(path, _meta, rows.size(), &fixture, type, 0);
        if (outcome.status.ok()) {
            ++answered;
            wrong += outcome.rows == all ? 0 : 1;
        } else {
            EXPECT_TRUE(outcome.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
                    << "byte " << i << ": " << outcome.status.to_string();
            // The status names the file to rebuild.
            EXPECT_NE(outcome.status.to_string().find(
                              InvertedIndexDescriptor::get_index_file_path_v2(path)),
                      std::string::npos)
                    << outcome.status.to_string();
        }
        cached += outcome.cached ? 1 : 0;
    }
    EXPECT_EQ(answered, 0U) << answered << " of " << data.length
                            << " damaged bkd_data bytes were answered, " << wrong
                            << " of them with wrong rows";
    EXPECT_EQ(cached, 0U);
}

// A bkd_data longer than snii_bkd_data_crc_check_max_bytes is opened without its checksum check, so
// a flip that still decodes is answered. At exactly the limit the check runs and fails the query.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, BkdDataChecksumIsCheckedUpToTheSizeLimit) {
    std::vector<Row> rows;
    for (uint32_t i = 0; i < 40; ++i) {
        rows.push_back(Row {.is_null = false, .value = 2 * static_cast<int64_t>(i)});
    }
    const std::string pristine = test_path("crc_limit_pristine");
    write_segment(pristine, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(pristine, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);
    std::vector<uint8_t> image;
    ASSERT_NO_FATAL_FAILURE(read_index_bytes(pristine, &image));
    const auto damaged_at = [&](uint64_t byte) {
        std::vector<uint8_t> damaged = image;
        damaged[data.offset + byte] ^= 0x01;
        return damaged;
    };

    QueryContextFixture fixture;
    const auto type = InvertedIndexQueryType::GREATER_EQUAL_QUERY;
    // Some flips fail in the leaf decoder either way. With the limit one byte below the length, the
    // first flip the reader answers shows that bkd_data was opened without the check.
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    std::optional<uint64_t> answered;
    for (uint64_t i = 0; i < data.length && !answered.has_value(); ++i) {
        const std::string path = test_path("crc_limit_unchecked_" + std::to_string(i));
        ASSERT_NO_FATAL_FAILURE(write_index_bytes(path, damaged_at(i)));
        if (query_snii_bkd(path, _meta, rows.size(), &fixture, type, 0).status.ok()) {
            answered = i;
        }
    }
    ASSERT_TRUE(answered.has_value());

    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    const std::string path = test_path("crc_limit_checked");
    ASSERT_NO_FATAL_FAILURE(write_index_bytes(path, damaged_at(*answered)));
    const QueryOutcome outcome = query_snii_bkd(path, _meta, rows.size(), &fixture, type, 0);
    EXPECT_TRUE(outcome.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
            << "byte " << *answered << ": " << outcome.status.to_string();
    EXPECT_FALSE(outcome.cached);
}

// config::set_config stores a new value before its validator runs and puts the old one back when the
// validator rejects it. An open in between must still use the last accepted limit.
TEST_F(SniiBkdAdapterTest, RejectedChecksumLimitIsNeverUsed) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_rejected_limit");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);
    // The open below runs inside set_config(), under the config lock, so the last accepted limit is
    // an explicit one, which the open reads without that lock.
    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));

    QueryContextFixture fixture;
    std::optional<bool> checked_during_update;
    auto& validators = *config::RegisterConfValidator::_s_field_validator;
    const auto validator = validators.find("snii_bkd_data_crc_check_max_bytes");
    ASSERT_NE(validator, validators.end());
    const std::function<bool()> validate = validator->second;
    // Runs while the field holds the rejected value. try_query reads no leaf, so a bkd_data read
    // means the open checked bkd_data.
    validator->second = [&] {
        auto reader =
                SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
        SniiReadRecorder recorder;
        size_t count = 0;
        EXPECT_TRUE(reader->try_query(fixture.context(), "c1", int64_field(0),
                                      InvertedIndexQueryType::GREATER_EQUAL_QUERY, &count)
                            .ok());
        checked_during_update = !recorder.reads_inside(data).empty();
        return validate();
    };
    DEFER(validator->second = validate);

    test::expect_config_change(config::snii_bkd_data_crc_check_max_bytes);
    EXPECT_FALSE(config::set_config("snii_bkd_data_crc_check_max_bytes", "-2").ok());
    ASSERT_TRUE(checked_during_update.has_value());
    EXPECT_TRUE(*checked_during_update);
}

// Runs the rest of the test in cloud mode or in shared-nothing mode.
void snii_bkd_adapter_use_cloud_mode(bool cloud) {
    test::set_config(config::deploy_mode, cloud ? "cloud" : "");
    test::set_config(config::cloud_unique_id, "");
}

// By default the bkd_data check covers one file cache block (1 MiB) in cloud mode and 64 MiB
// otherwise.
TEST_F(SniiBkdAdapterTest, DefaultChecksumLimitDependsOnTheDeploymentMode) {
    snii_bkd_adapter_use_cloud_mode(false);
    EXPECT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), 64 * 1024 * 1024);
    snii_bkd_adapter_use_cloud_mode(true);
    EXPECT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), 1024 * 1024);
    test::set_config(config::file_cache_each_block_size, 512 * 1024);
    EXPECT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), 512 * 1024);
}

// An explicit limit wins in both modes: 0 turns the check off and a positive value is the limit.
TEST_F(SniiBkdAdapterTest, ExplicitChecksumLimitWinsInBothModes) {
    for (const bool cloud : {false, true}) {
        snii_bkd_adapter_use_cloud_mode(cloud);
        for (const int64_t limit : {int64_t {0}, int64_t {4096}, int64_t {128} * 1024 * 1024}) {
            test::set_config(config::snii_bkd_data_crc_check_max_bytes, limit);
            EXPECT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), limit)
                    << "cloud mode: " << cloud;
        }
    }
}

// A limit set at runtime is used from the next read on, and -1 goes back to the default.
TEST_F(SniiBkdAdapterTest, ChecksumLimitSetAtRuntimeTakesEffect) {
    snii_bkd_adapter_use_cloud_mode(true);
    test::expect_config_change(config::snii_bkd_data_crc_check_max_bytes);
    ASSERT_TRUE(config::set_config("snii_bkd_data_crc_check_max_bytes", "0").ok());
    EXPECT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), 0);
    ASSERT_TRUE(config::set_config("snii_bkd_data_crc_check_max_bytes", "8388608").ok());
    EXPECT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), 8 * 1024 * 1024);
    ASSERT_TRUE(config::set_config("snii_bkd_data_crc_check_max_bytes", "-1").ok());
    EXPECT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), 1024 * 1024);
}

// Without deploy_mode, cloud mode comes from cloud_unique_id, which a heartbeat sets through
// set_config(). The default limit follows it, and reading the limit takes no lock, so a use of an
// index does not wait while set_config() holds the config lock, such as while it writes
// be_custom.conf.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, DefaultChecksumLimitFollowsCloudUniqueIdWithoutTheConfigLock) {
    snii_bkd_adapter_use_cloud_mode(false);
    EXPECT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), 64 * 1024 * 1024);
    test::expect_config_change(config::cloud_unique_id);
    ASSERT_TRUE(config::set_config("cloud_unique_id", "1:cloud_be_without_deploy_mode").ok());
    EXPECT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), config::file_cache_each_block_size);

    // Bounds the wait, so a read that takes the lock fails the test instead of hanging it.
    constexpr auto wait_limit = std::chrono::seconds(60);
    std::mutex* const config_lock = config::get_mutable_string_config_lock();
    config_lock->lock();
    std::future<int64_t> limit = std::async(
            std::launch::async, [] { return config::get_snii_bkd_data_crc_check_max_bytes(); });
    const bool returned = limit.wait_for(wait_limit) == std::future_status::ready;
    config_lock->unlock();
    EXPECT_TRUE(returned) << "reading the limit waited for the config lock";
    EXPECT_EQ(limit.get(), config::file_cache_each_block_size);
}

// In cloud mode config::init() also sets enable_file_cache and persists it to be_custom.conf, which
// cannot be created under /dev/null, so the test writes no file.
DORIS_TEST_CONFIG(SniiBkdAdapterTest, DefaultChecksumLimitOfCloudModeInBeConf) {
    config::custom_config_dir = "/dev/null";
}

// deploy_mode = cloud in be.conf gives the cloud default limit from startup on, without a
// set_config() call.
TEST_F(SniiBkdAdapterTest, DefaultChecksumLimitOfCloudModeInBeConf) {
    snii_bkd_adapter_use_cloud_mode(false);
    ASSERT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), 64 * 1024 * 1024);
    test::expect_config_change(config::deploy_mode);
    const std::string conf_file = test_path("be.conf");
    std::ofstream(conf_file) << "deploy_mode = cloud\n";
    // set_to_default=false sets only the configs in the file; the others keep their values.
    ASSERT_TRUE(config::init(conf_file.c_str(), false, true, false));
    EXPECT_EQ(config::get_snii_bkd_data_crc_check_max_bytes(), config::file_cache_each_block_size);
}

// With the default limit, a first open in cloud mode checks bkd_data only when it fits in one file
// cache block, and a first open in shared-nothing mode checks it whatever the block size.
TEST_F(SniiBkdAdapterTest, FirstOpenUsesTheDefaultChecksumLimitOfTheDeploymentMode) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_limit_by_mode");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 1U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/false);
    // A new reader has not checked bkd_data yet. try_query reads no leaf, so a bkd_data read is the
    // check.
    const auto first_open_checks_bkd_data = [&] {
        auto reader =
                SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
        SniiReadRecorder recorder;
        size_t count = 0;
        assert_ok(reader->try_query(fixture.context(), "c1", int64_field(0),
                                    InvertedIndexQueryType::GREATER_EQUAL_QUERY, &count));
        return !recorder.reads_inside(data).empty();
    };
    // Powers of two, as cache block sizes are: one below the bkd_data length, one at or above it.
    const auto smaller_block = static_cast<int64_t>(std::bit_floor(data.length - 1));
    test::set_config(config::file_cache_each_block_size, smaller_block);
    snii_bkd_adapter_use_cloud_mode(false);
    EXPECT_TRUE(first_open_checks_bkd_data());
    snii_bkd_adapter_use_cloud_mode(true);
    EXPECT_FALSE(first_open_checks_bkd_data());
    test::set_config(config::file_cache_each_block_size, 2 * smaller_block);
    EXPECT_TRUE(first_open_checks_bkd_data());
}

// With the file cache on, the check reads bkd_data one file cache block at a time, so no read of it
// crosses a block boundary. With the file cache off, it reads up to 1 MiB at a time.
TEST_F(SniiBkdAdapterTest, CheckReadsBkdDataOneFileCacheBlockAtATime) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_cache_blocks");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 8U);
    ASSERT_LT(data.length, 1024U * 1024U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/false);
    // A new reader has not checked bkd_data yet. try_query reads no leaf, so its bkd_data reads are
    // the check.
    const auto check_reads = [&] {
        auto reader =
                SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
        SniiReadRecorder recorder;
        size_t count = 0;
        assert_ok(reader->try_query(fixture.context(), "c1", int64_field(0),
                                    InvertedIndexQueryType::GREATER_EQUAL_QUERY, &count));
        return recorder.reads_inside(data);
    };
    const uint64_t block_size = std::bit_floor(data.length - 1) / 4;
    test::set_config(config::file_cache_each_block_size, static_cast<int64_t>(block_size));
    test::set_config(config::enable_file_cache, true);
    const std::vector<SniiRead> reads = check_reads();
    EXPECT_GT(reads.size(), 4U);
    uint64_t bytes_read = 0;
    for (const SniiRead& read : reads) {
        EXPECT_EQ(read.offset / block_size, (read.offset + read.length - 1) / block_size)
                << "read at " << read.offset << " of " << read.length << " bytes";
        bytes_read += read.length;
    }
    EXPECT_EQ(bytes_read, data.length);

    test::set_config(config::enable_file_cache, false);
    EXPECT_EQ(check_reads().size(), 1U);
}

// The checksum check reads leaf payload, so it runs under a payload IO context and a cold bkd_data
// does not fill the file cache's index metadata queue. bkd_index stays metadata.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, BkdDataIsCheckedAsPayloadNotAsIndexMetadata) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_io_context");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    NamedBlobFileRef index;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_index", &index));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture;
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    SniiReadRecorder recorder;
    // try_query reads no leaf, so every bkd_data read below is the checksum check.
    size_t count = 0;
    assert_ok(reader->try_query(fixture.context(), "c1", int64_field(0),
                                InvertedIndexQueryType::GREATER_EQUAL_QUERY, &count));

    uint64_t checked = 0;
    for (const SniiRead& read : recorder.reads_inside(data)) {
        EXPECT_FALSE(read.is_index_data) << "bkd_data read at " << read.offset;
        checked += read.length;
    }
    EXPECT_EQ(checked, data.length);
    const std::vector<SniiRead> index_reads = recorder.reads_inside(index);
    EXPECT_FALSE(index_reads.empty());
    for (const SniiRead& read : index_reads) {
        EXPECT_TRUE(read.is_index_data) << "bkd_index read at " << read.offset;
    }
}

// With the searcher cache off every query opens the index again. Only the first open checks
// bkd_data, and no open reads bkd_nulls, because the doc id bound is the segment's row count.
// try_query reads no leaf, so a bkd_data read is the checksum check.
TEST_F(SniiBkdAdapterTest, SearcherCacheOffChecksBkdDataOnce) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_checked_once");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    NamedBlobFileRef nulls;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_nulls", &nulls));
    ASSERT_GT(data.length, 0U);
    ASSERT_GT(nulls.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/false);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    for (int query = 0; query < 2; ++query) {
        SCOPED_TRACE(query);
        SniiReadRecorder recorder;
        size_t count = 0;
        assert_ok(reader->try_query(fixture.context(), "c1", int64_field(0),
                                    InvertedIndexQueryType::GREATER_EQUAL_QUERY, &count));
        EXPECT_EQ(recorder.reads_inside(data).empty(), query > 0);
        EXPECT_TRUE(recorder.reads_inside(nulls).empty());
    }
}

// A bkd_data skipped for being above the limit has not passed the check, so the first open after
// the limit is raised checks it, and later opens do not.
TEST_F(SniiBkdAdapterTest, BkdDataSkippedAboveTheLimitIsCheckedOnceTheLimitAllowsIt) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_limit_raised");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/false);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    // Each call opens the index again. try_query reads no leaf, so a bkd_data read is the check.
    const auto open_checks_bkd_data = [&] {
        SniiReadRecorder recorder;
        size_t count = 0;
        assert_ok(reader->try_query(fixture.context(), "c1", int64_field(0),
                                    InvertedIndexQueryType::GREATER_EQUAL_QUERY, &count));
        return !recorder.reads_inside(data).empty();
    };
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    EXPECT_FALSE(open_checks_bkd_data());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    EXPECT_TRUE(open_checks_bkd_data());
    EXPECT_FALSE(open_checks_bkd_data());
}

// At snii_bkd_data_crc_check_max_bytes = 0 no open checks bkd_data, also the 0-byte bkd_data of an
// all-NULL column, which reads nothing. So no pass is recorded until a positive limit checks it.
TEST_F(SniiBkdAdapterTest, ZeroLimitSkipsTheCheckOfAnEmptyBkdData) {
    const std::vector<Row> rows(500, Row {.is_null = true, .value = 0});
    const std::string path = test_path("crc_zero_limit_empty");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_EQ(data.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/false);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    // Each call opens the index again, and the open checks bkd_data unless the limit skips it.
    const auto open = [&] {
        size_t count = 0;
        assert_ok(reader->try_query(fixture.context(), "c1", int64_field(0),
                                    InvertedIndexQueryType::GREATER_EQUAL_QUERY, &count));
    };
    test::set_config(config::snii_bkd_data_crc_check_max_bytes, 0);
    open();
    EXPECT_FALSE(reader->_bkd_data_check.passed());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes, 1);
    open();
    EXPECT_TRUE(reader->_bkd_data_check.passed());
}

// A check that failed does not count as passed, so damaged bkd_data is checked again at every open
// and every query falls back. The checksum message shows that the check, not the leaf decoder,
// failed the second query.
TEST_F(SniiBkdAdapterTest, DamagedBkdDataIsCheckedAgainAtTheNextOpen) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string pristine = test_path("crc_damaged_twice_pristine");
    write_segment(pristine, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(pristine, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);
    std::vector<uint8_t> damaged;
    ASSERT_NO_FATAL_FAILURE(read_index_bytes(pristine, &damaged));
    damaged[data.offset + data.length / 2] ^= 0x01;
    const std::string path = test_path("crc_damaged_twice");
    ASSERT_NO_FATAL_FAILURE(write_index_bytes(path, damaged));

    QueryContextFixture fixture(/*enable_searcher_cache=*/false);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    for (int query = 0; query < 2; ++query) {
        SCOPED_TRACE(query);
        SniiReadRecorder recorder;
        const QueryOutcome outcome =
                query_snii_bkd(reader, &fixture, InvertedIndexQueryType::GREATER_EQUAL_QUERY, 0);
        EXPECT_TRUE(outcome.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
                << outcome.status.to_string();
        EXPECT_NE(outcome.status.to_string().find("bkd_data does not match its crc32c"),
                  std::string::npos)
                << outcome.status.to_string();
        EXPECT_FALSE(recorder.reads_inside(data).empty());
        EXPECT_FALSE(outcome.cached);
    }
}

// Gives the test its own searcher cache and puts the previous one back when it goes out of scope.
// The cache registers in a cache manager of the test's own, because under BE_TEST a destroyed cache
// stays registered in its manager.
class ScopedSearcherCache {
public:
    ScopedSearcherCache() {
        _env->set_cache_manager(_cache_manager.get());
        _cache.reset(InvertedIndexSearcherCache::create_global_instance(1024 * 1024, 1));
        _env->set_inverted_index_searcher_cache(_cache.get());
    }
    ~ScopedSearcherCache() {
        _env->set_inverted_index_searcher_cache(_previous_cache);
        _cache.reset();
        _env->set_cache_manager(_previous_cache_manager);
    }

    ScopedSearcherCache(const ScopedSearcherCache&) = delete;
    ScopedSearcherCache& operator=(const ScopedSearcherCache&) = delete;

private:
    ExecEnv* const _env = ExecEnv::GetInstance();
    InvertedIndexSearcherCache* const _previous_cache = _env->get_inverted_index_searcher_cache();
    CacheManager* const _previous_cache_manager = _env->get_cache_manager();
    std::unique_ptr<CacheManager> _cache_manager {CacheManager::create_global_instance()};
    std::unique_ptr<InvertedIndexSearcherCache> _cache;
};

// Whether the searcher cache holds a searcher of `reader`'s index.
bool searcher_cached(const std::shared_ptr<SniiBkdIndexReader>& reader) {
    const InvertedIndexSearcherCache::CacheKey key(
            reader->get_index_file_reader()->get_index_file_cache_key(&reader->get_index_meta()));
    InvertedIndexCacheHandle handle;
    return InvertedIndexSearcherCache::instance()->lookup(key, &handle);
}

// Runs try_query, which reads no leaf, and returns its reads of bkd_data, which are the checksum
// check.
std::vector<SniiRead> bkd_data_check_reads(const std::shared_ptr<SniiBkdIndexReader>& reader,
                                           QueryContextFixture* fixture,
                                           const NamedBlobFileRef& data) {
    SniiReadRecorder recorder;
    size_t count = 0;
    assert_ok(reader->try_query(fixture->context(), "c1", int64_field(0),
                                InvertedIndexQueryType::GREATER_EQUAL_QUERY, &count));
    return recorder.reads_inside(data);
}

// A searcher cached while bkd_data was above snii_bkd_data_crc_check_max_bytes is checked before
// its first use after the limit is raised to cover it, under the payload IO context the open uses,
// and not again once the check passed. Until then, as with the limit at 0, a use reads nothing for
// the check.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, RaisedLimitChecksACachedSearcherAtItsNextUse) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_cached_limit_raised");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/true);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    EXPECT_TRUE(bkd_data_check_reads(reader, &fixture, data).empty());
    ASSERT_TRUE(searcher_cached(reader));
    EXPECT_TRUE(bkd_data_check_reads(reader, &fixture, data).empty());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes, 0);
    EXPECT_TRUE(bkd_data_check_reads(reader, &fixture, data).empty());

    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    uint64_t checked = 0;
    for (const SniiRead& read : bkd_data_check_reads(reader, &fixture, data)) {
        EXPECT_FALSE(read.is_index_data) << "bkd_data read at " << read.offset;
        checked += read.length;
    }
    EXPECT_EQ(checked, data.length);
    EXPECT_TRUE(bkd_data_check_reads(reader, &fixture, data).empty());
    // Only the first use opened the index, so the check ran at a cache hit.
    EXPECT_EQ(fixture.stats().inverted_index_searcher_cache_miss, 1);
    EXPECT_EQ(fixture.stats().inverted_index_searcher_cache_hit, 4);
}

// The check of a searcher cached unchecked, at its first use after the limit was raised to cover
// its bkd_data, is timed as a searcher open, where the same check runs, not as the cache lookup.
TEST_F(SniiBkdAdapterTest, CheckOfACachedSearcherIsTimedAsAnOpen) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_cached_check_timed");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    QueryContextFixture opening(/*enable_searcher_cache=*/true);
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    EXPECT_TRUE(bkd_data_check_reads(reader, &opening, data).empty());
    ASSERT_TRUE(searcher_cached(reader));

    // The check sleeps before its first read, so it takes at least kCheckTime. It also notes the
    // lookup timer: a timer adds its time when its scope ends, so a lookup timer that still ran
    // during the check would grow after it.
    constexpr auto kCheckTime = std::chrono::milliseconds(200);
    QueryContextFixture hit(/*enable_searcher_cache=*/true);
    int64_t lookup_timer_at_check = -1;
    SyncPoint* const sync_point = SyncPoint::get_instance();
    const bool sync_point_was_enabled = sync_point->get_enable();
    sync_point->enable_processing();
    DEFER(if (!sync_point_was_enabled) { sync_point->disable_processing(); });
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "IndexFileReader::check_bkd_data::before_read",
            [&](auto&& /*args*/) {
                lookup_timer_at_check = hit.stats().inverted_index_lookup_timer;
                std::this_thread::sleep_for(kCheckTime);
            },
            &guard);
    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    // try_query looks up no query cache, so the searcher cache lookup is the only lookup timed.
    EXPECT_FALSE(bkd_data_check_reads(reader, &hit, data).empty());

    EXPECT_EQ(hit.stats().inverted_index_searcher_cache_hit, 1);
    EXPECT_GE(hit.stats().inverted_index_searcher_open_timer,
              std::chrono::nanoseconds(kCheckTime).count());
    EXPECT_EQ(hit.stats().inverted_index_lookup_timer, lookup_timer_at_check);
}

// A damaged bkd_data cached unchecked above the limit fails every query once the limit covers it,
// with the checksum message, and no query is answered or cached from the damaged leaves.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, RaisedLimitFindsDamageInACachedSearcher) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string pristine = test_path("crc_cached_damaged_pristine");
    write_segment(pristine, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(pristine, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);
    std::vector<uint8_t> damaged;
    ASSERT_NO_FATAL_FAILURE(read_index_bytes(pristine, &damaged));
    damaged[data.offset + data.length / 2] ^= 0x01;
    const std::string path = test_path("crc_cached_damaged");
    ASSERT_NO_FATAL_FAILURE(write_index_bytes(path, damaged));

    QueryContextFixture fixture(/*enable_searcher_cache=*/true);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    // try_query reads no leaf, so it caches the searcher without seeing the damage.
    EXPECT_TRUE(bkd_data_check_reads(reader, &fixture, data).empty());
    ASSERT_TRUE(searcher_cached(reader));

    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    for (int query = 0; query < 2; ++query) {
        SCOPED_TRACE(query);
        const QueryOutcome outcome =
                query_snii_bkd(reader, &fixture, InvertedIndexQueryType::GREATER_EQUAL_QUERY, 0);
        EXPECT_TRUE(outcome.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
                << outcome.status.to_string();
        const std::string message = outcome.status.to_string();
        EXPECT_NE(message.find("bkd_data does not match its crc32c"), std::string::npos) << message;
        EXPECT_NE(message.find(InvertedIndexDescriptor::get_index_file_path_v2(path)),
                  std::string::npos)
                << message;
        EXPECT_FALSE(outcome.cached);
    }
    EXPECT_EQ(fixture.stats().inverted_index_searcher_cache_miss, 1);
}

// Runs one query and returns its reads of bkd_data: the check reads, if it checks, then the leaf
// reads. Each call takes its own `value`, so no query cache entry answers it.
std::vector<SniiRead> bkd_data_query_reads(const std::shared_ptr<SniiBkdIndexReader>& reader,
                                           QueryContextFixture* fixture,
                                           const NamedBlobFileRef& data, int64_t value) {
    SniiReadRecorder recorder;
    const QueryOutcome outcome =
            query_snii_bkd(reader, fixture, InvertedIndexQueryType::GREATER_EQUAL_QUERY, value);
    EXPECT_TRUE(outcome.status.ok()) << outcome.status.to_string();
    EXPECT_FALSE(outcome.rows.isEmpty());
    return recorder.reads_inside(data);
}

uint64_t bytes_read(const std::vector<SniiRead>& reads) {
    uint64_t bytes = 0;
    for (const SniiRead& read : reads) {
        bytes += read.length;
    }
    return bytes;
}

// Whether there are reads and each of them skips peer reads exactly when `skip` is set.
testing::AssertionResult reads_skip_peers(const std::vector<SniiRead>& reads, bool skip) {
    if (reads.empty()) {
        return testing::AssertionFailure() << "no read";
    }
    for (const SniiRead& read : reads) {
        if (read.bypass_peer_read != skip) {
            return testing::AssertionFailure() << "the read at " << read.offset
                                               << (skip ? " may read a peer" : " skips peer reads");
        }
    }
    return testing::AssertionSuccess();
}

// With peer reads on, a query that relies on the bkd_data check reads bkd_data only from the file
// cache or remote storage, the copies the check covers: its check reads and its leaf reads skip
// peer reads, also after the check passed. bkd_data above the limit, or any bkd_data at a limit of
// 0, is not checked, and its leaf reads still may read a peer.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, CheckedBkdDataSkipsPeerReads) {
    test::set_config(config::enable_cache_read_from_peer, true);
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_checked_skips_peers");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/false);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    EXPECT_TRUE(reads_skip_peers(bkd_data_query_reads(reader, &fixture, data, 0), false));
    test::set_config(config::snii_bkd_data_crc_check_max_bytes, 0);
    EXPECT_TRUE(reads_skip_peers(bkd_data_query_reads(reader, &fixture, data, 100), false));
    ASSERT_FALSE(reader->_bkd_data_check.passed());

    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    // The first query reads all of bkd_data for the check, then its leaves.
    const std::vector<SniiRead> checking = bkd_data_query_reads(reader, &fixture, data, 200);
    EXPECT_GT(bytes_read(checking), data.length);
    EXPECT_TRUE(reads_skip_peers(checking, true));
    ASSERT_TRUE(reader->_bkd_data_check.passed());
    EXPECT_TRUE(reads_skip_peers(bkd_data_query_reads(reader, &fixture, data, 300), true));

    // Below the limit again, a query does not rely on the check that passed.
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    EXPECT_TRUE(reads_skip_peers(bkd_data_query_reads(reader, &fixture, data, 400), false));
}

// A searcher from the searcher cache follows the same rule at each use: its leaf reads skip peer
// reads while the limit covers its bkd_data, from the use that checks it on.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, CachedSearcherSkipsPeerReadsWhileItsCheckIsReliedOn) {
    ScopedSearcherCache searcher_cache;
    test::set_config(config::enable_cache_read_from_peer, true);
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_cached_skips_peers");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/true);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    EXPECT_TRUE(reads_skip_peers(bkd_data_query_reads(reader, &fixture, data, 0), false));
    ASSERT_TRUE(searcher_cached(reader));

    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    const std::vector<SniiRead> checking = bkd_data_query_reads(reader, &fixture, data, 100);
    EXPECT_GT(bytes_read(checking), data.length);
    EXPECT_TRUE(reads_skip_peers(checking, true));
    EXPECT_TRUE(reads_skip_peers(bkd_data_query_reads(reader, &fixture, data, 200), true));

    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    EXPECT_TRUE(reads_skip_peers(bkd_data_query_reads(reader, &fixture, data, 300), false));
    EXPECT_EQ(fixture.stats().inverted_index_searcher_cache_miss, 1);
}

// A query decides once whether it relies on the check. A limit lowered while its check runs does
// not let its leaf reads read a peer after its check read only cached or remote copies.
TEST_F(SniiBkdAdapterTest, LeafReadsFollowTheCheckDecisionOfTheirQuery) {
    test::set_config(config::enable_cache_read_from_peer, true);
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_checked_limit_lowered");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/false);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    SyncPoint* const sync_point = SyncPoint::get_instance();
    const bool sync_point_was_enabled = sync_point->get_enable();
    sync_point->enable_processing();
    DEFER(if (!sync_point_was_enabled) { sync_point->disable_processing(); });
    SyncPoint::CallbackGuard guard;
    sync_point->set_call_back(
            "IndexFileReader::check_bkd_data::before_read",
            [&](auto&& /*args*/) {
                test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                                 static_cast<int64_t>(data.length) - 1);
            },
            &guard);

    const std::vector<SniiRead> reads = bkd_data_query_reads(reader, &fixture, data, 0);
    EXPECT_GT(bytes_read(reads), data.length);
    EXPECT_TRUE(reads_skip_peers(reads, true));
    EXPECT_TRUE(reader->_bkd_data_check.passed());
}

// Skipping peer reads leaves the session's file cache policy as it is: under
// inverted_index_snii_read_no_write_file_cache the check reads and the leaf reads of checked
// bkd_data skip peer reads and still leave the file cache unwritten on a miss.
TEST_F(SniiBkdAdapterTest, CheckedBkdDataKeepsTheSessionFileCachePolicy) {
    test::set_config(config::enable_cache_read_from_peer, true);
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_checked_no_write_session");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/false);
    fixture.io_ctx().reader_type = ReaderType::READER_QUERY;
    fixture.io_ctx().inverted_index_snii_read_no_write_file_cache = true;
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));

    const std::vector<SniiRead> reads = bkd_data_query_reads(reader, &fixture, data, 0);
    EXPECT_GT(bytes_read(reads), data.length);
    EXPECT_TRUE(reads_skip_peers(reads, true));
    for (const SniiRead& read : reads) {
        EXPECT_TRUE(read.remote_only_on_miss) << "bkd_data read at " << read.offset;
    }
}

// Whether `read` fills a file cache block that holds `data` on a miss. It fills the blocks the file
// cache aligns it to.
bool fills_block_of(const SniiRead& read, const NamedBlobFileRef& data, uint64_t file_size) {
    const auto block = static_cast<uint64_t>(config::file_cache_each_block_size);
    const auto [left, size] =
            io::CachedRemoteFileReader::s_align_size(read.offset, read.length, file_size);
    return data.length > 0 && left / block <= (data.offset + data.length - 1) / block &&
           data.offset / block <= (left + size - 1) / block;
}

// A file cache miss fills whole blocks, and a block that holds checked bkd_data is filled only from
// remote storage. With peer reads on, every read that fills such a block skips peer reads, also a
// read of the checked index's bkd_index or bkd_nulls, or of another index in the file. A read that
// fills only other blocks may still read a peer.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, ReadsThatFillABlockOfCheckedBkdDataSkipPeerReads) {
    test::set_config(config::enable_cache_read_from_peer, true);
    TabletIndex other_meta;
    init_bkd_index_meta(&other_meta, kOtherIndexId, /*col_unique_id=*/1);
    const std::vector<Row> rows = sample_rows(3000, 500);
    // Ascending values, so the lowest and the highest ones are in the first and the last leaves.
    std::vector<Row> other_rows;
    for (int64_t value = 0; value < 40000; ++value) {
        other_rows.push_back(Row {.is_null = false, .value = value});
    }

    for (const bool one_block : {true, false}) {
        SCOPED_TRACE(one_block ? "the file in one block" : "4 KiB blocks");
        const std::string path = test_path(one_block ? "peer_one_block" : "peer_small_blocks");
        write_segment(path, {{.meta = &_meta, .rows = &rows},
                             {.meta = &other_meta, .rows = &other_rows}});
        NamedBlobFileRef data;
        NamedBlobFileRef index;
        NamedBlobFileRef nulls;
        NamedBlobFileRef other_data;
        NamedBlobFileRef other_index;
        ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
        ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_index", &index));
        ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_nulls", &nulls));
        ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &other_data, kOtherIndexId));
        ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_index", &other_index, kOtherIndexId));
        // The limit covers the first index's bkd_data and not the other's.
        ASSERT_GT(data.length, 0U);
        ASSERT_GT(other_data.length, data.length);
        test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                         static_cast<int64_t>(data.length));

        std::shared_ptr<IndexFileReader> file = open_file_reader(path);
        const auto file_size = static_cast<uint64_t>(file->get_inverted_file_size());
        test::set_config(config::file_cache_each_block_size,
                         one_block ? static_cast<int64_t>(file_size) : 4096);
        auto reader = SniiBkdIndexReader::create_shared(&_meta, file, rows.size());
        auto other = SniiBkdIndexReader::create_shared(&other_meta, file, other_rows.size());

        QueryContextFixture fixture(/*enable_searcher_cache=*/false);
        SniiReadRecorder recorder;
        // The open reads bkd_index, then the check and the leaves read bkd_data.
        assert_ok(query_snii_bkd(reader, &fixture, InvertedIndexQueryType::GREATER_EQUAL_QUERY, 0)
                          .status);
        InvertedIndexQueryCacheHandle null_bitmap;
        assert_ok(reader->read_null_bitmap(fixture.context(), &null_bitmap));
        assert_ok(query_snii_bkd(other, &fixture, InvertedIndexQueryType::LESS_EQUAL_QUERY, 10)
                          .status);
        assert_ok(
                query_snii_bkd(other, &fixture, InvertedIndexQueryType::GREATER_EQUAL_QUERY, 39990)
                        .status);

        if (one_block) {
            EXPECT_TRUE(reads_skip_peers(recorder.reads_inside(index), true));
            EXPECT_TRUE(reads_skip_peers(recorder.reads_inside(nulls), true));
            EXPECT_TRUE(reads_skip_peers(recorder.reads_inside(other_index), true));
            EXPECT_TRUE(reads_skip_peers(recorder.reads_inside(other_data), true));
            continue;
        }
        for (const SniiRead& read : recorder.reads()) {
            EXPECT_EQ(read.bypass_peer_read, fills_block_of(read, data, file_size))
                    << "the read at " << read.offset;
        }
        std::vector<SniiRead> other_reads = recorder.reads_inside(other_data);
        std::ranges::copy(recorder.reads_inside(other_index), std::back_inserter(other_reads));
        EXPECT_TRUE(std::ranges::any_of(other_reads, [&](const SniiRead& read) {
            return !fills_block_of(read, data, file_size);
        }));
    }
}

// A failed read in the check of a cached searcher falls back as at open: the query gets
// INVERTED_INDEX_FILE_CORRUPTED with the read error, and the check does not count as passed, so
// the next use checks bkd_data again and answers.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, ReadFailureWhileCheckingACachedSearcherLetsTheScanFallBack) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_cached_read_failure");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/true);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    EXPECT_TRUE(bkd_data_check_reads(reader, &fixture, data).empty());
    ASSERT_TRUE(searcher_cached(reader));

    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    const auto type = InvertedIndexQueryType::GREATER_EQUAL_QUERY;
    const Status failure = Status::IOError("disk error");
    {
        SniiReadRecorder recorder;
        recorder.fail_reads_of(data, failure);
        const QueryOutcome outcome = query_snii_bkd(reader, &fixture, type, 0);
        EXPECT_TRUE(outcome.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
                << outcome.status.to_string();
        const std::string message = outcome.status.to_string();
        EXPECT_NE(message.find(failure.to_string_no_stack()), std::string::npos) << message;
        EXPECT_NE(message.find("which is a read failure"), std::string::npos) << message;
        EXPECT_FALSE(outcome.cached);
    }
    EXPECT_FALSE(bkd_data_check_reads(reader, &fixture, data).empty());
    const QueryOutcome answered = query_snii_bkd(reader, &fixture, type, 0);
    assert_ok(answered.status);
    EXPECT_TRUE(answered.rows == brute_force(rows, 0, std::numeric_limits<int64_t>::max()));
    EXPECT_EQ(fixture.stats().inverted_index_searcher_cache_miss, 1);
}

// Fails the reads of bkd_data with `failure` and expects INVERTED_INDEX_FILE_CORRUPTED with
// `failure`'s code and message, so the scan can evaluate the predicate on the column. Nothing may be
// cached, so the next query opens the index, checks bkd_data again and answers.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
void expect_read_failure_to_fall_back(const TabletIndex& meta, const std::string& path,
                                      const Status& failure) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    write_segment(path, meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/true);
    auto reader = SniiBkdIndexReader::create_shared(&meta, open_file_reader(path), rows.size());
    const auto type = InvertedIndexQueryType::GREATER_EQUAL_QUERY;
    {
        SniiReadRecorder recorder;
        recorder.fail_reads_of(data, failure);
        const QueryOutcome outcome = query_snii_bkd(reader, &fixture, type, 0);
        EXPECT_TRUE(outcome.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
                << outcome.status.to_string();
        // The status keeps the read error's code and message, and says it is a read failure.
        const std::string message = outcome.status.to_string();
        EXPECT_NE(message.find(failure.to_string_no_stack()), std::string::npos) << message;
        EXPECT_NE(message.find("which is a read failure"), std::string::npos) << message;
        EXPECT_FALSE(outcome.cached);
        EXPECT_FALSE(searcher_cached(reader));
    }

    // try_query reads no leaf, so a bkd_data read means the open checked bkd_data again.
    SniiReadRecorder recorder;
    size_t count = 0;
    assert_ok(reader->try_query(fixture.context(), "c1", int64_field(0), type, &count));
    EXPECT_FALSE(recorder.reads_inside(data).empty());
    EXPECT_TRUE(searcher_cached(reader));
    const QueryOutcome answered = query_snii_bkd(reader, &fixture, type, 0);
    assert_ok(answered.status);
    EXPECT_TRUE(answered.rows == brute_force(rows, 0, std::numeric_limits<int64_t>::max()));
}

// Local disk errors return IO_ERROR.
TEST_F(SniiBkdAdapterTest, IoErrorWhileCheckingBkdDataLetsTheScanFallBack) {
    ASSERT_NO_FATAL_FAILURE(expect_read_failure_to_fall_back(_meta, test_path("crc_io_error"),
                                                             Status::IOError("disk error")));
}

// A local read that hits an unexpected end of file, and a failed object storage or HDFS read,
// return INTERNAL_ERROR.
TEST_F(SniiBkdAdapterTest, InternalErrorWhileCheckingBkdDataLetsTheScanFallBack) {
    ASSERT_NO_FATAL_FAILURE(expect_read_failure_to_fall_back(
            _meta, test_path("crc_internal_error"),
            Status::InternalError("failed to read from object storage")));
}

// Object storage returns NETWORK_ERROR when it does not answer, such as when the client times out.
TEST_F(SniiBkdAdapterTest, NetworkErrorWhileCheckingBkdDataLetsTheScanFallBack) {
    ASSERT_NO_FATAL_FAILURE(expect_read_failure_to_fall_back(
            _meta, test_path("crc_network_error"),
            Status::Error<ErrorCode::NETWORK_ERROR, false>("object storage did not answer")));
}

// Object storage returns NOT_FOUND on HTTP 404, and HDFS when the file no longer exists.
TEST_F(SniiBkdAdapterTest, NotFoundWhileCheckingBkdDataLetsTheScanFallBack) {
    ASSERT_NO_FATAL_FAILURE(expect_read_failure_to_fall_back(_meta, test_path("crc_not_found"),
                                                             Status::NotFound("no such object")));
}

// Object storage returns PERMISSION_DENIED on HTTP 401 and 403.
TEST_F(SniiBkdAdapterTest, PermissionDeniedWhileCheckingBkdDataLetsTheScanFallBack) {
    ASSERT_NO_FATAL_FAILURE(expect_read_failure_to_fall_back(
            _meta, test_path("crc_permission_denied"),
            Status::Error<ErrorCode::PERMISSION_DENIED, false>("access denied")));
}

// Only read failures become INVERTED_INDEX_FILE_CORRUPTED. A cancelled read of bkd_data keeps its
// own code, so a cancelled query stops instead of scanning the column.
TEST_F(SniiBkdAdapterTest, CancelledReadAtOpenIsReturnedUnchanged) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("read_cancelled");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture;
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    SniiReadRecorder recorder;
    recorder.fail_reads_of(data, Status::Cancelled("query cancelled while reading bkd_data"));
    const QueryOutcome outcome =
            query_snii_bkd(reader, &fixture, InvertedIndexQueryType::GREATER_EQUAL_QUERY, 0);
    EXPECT_TRUE(outcome.status.is<ErrorCode::CANCELLED>()) << outcome.status.to_string();
    const std::string message = outcome.status.to_string();
    EXPECT_NE(message.find("query cancelled while reading bkd_data"), std::string::npos) << message;
    EXPECT_FALSE(outcome.cached);
}

// A query cancelled while the last read of its own check is in flight, after the check's last
// cancel poll, gets its cancel reason back instead of reading leaves. The check still passed, so
// the next query does not read bkd_data for it.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, QueryCancelledDuringTheLastCheckReadReturnsItsCancelReason) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_cancelled_last_read");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    const auto type = InvertedIndexQueryType::GREATER_EQUAL_QUERY;
    {
        QueryContextFixture cancelled;
        SyncPoint* const sync_point = SyncPoint::get_instance();
        const bool sync_point_was_enabled = sync_point->get_enable();
        sync_point->enable_processing();
        DEFER(if (!sync_point_was_enabled) { sync_point->disable_processing(); });
        SyncPoint::CallbackGuard guard;
        sync_point->set_call_back(
                "DorisSniiFileReader::_read_at",
                [&](auto&& args) {
                    const auto offset = try_any_cast<uint64_t>(args[0]);
                    const auto length = try_any_cast<size_t>(args[1]);
                    if (offset >= data.offset && offset + length == data.offset + data.length) {
                        cancelled.cancel(Status::InternalError("query cancelled by the test"));
                    }
                },
                &guard);
        const QueryOutcome outcome = query_snii_bkd(reader, &cancelled, type, 0);
        EXPECT_TRUE(outcome.status.is<ErrorCode::INTERNAL_ERROR>()) << outcome.status.to_string();
        const std::string message = outcome.status.to_string();
        EXPECT_NE(message.find("query cancelled by the test"), std::string::npos) << message;
    }

    QueryContextFixture fixture;
    EXPECT_TRUE(bkd_data_check_reads(reader, &fixture, data).empty());
    const QueryOutcome answered = query_snii_bkd(reader, &fixture, type, 0);
    assert_ok(answered.status);
    EXPECT_TRUE(answered.rows == brute_force(rows, 0, std::numeric_limits<int64_t>::max()));
}

// A cancelled query stops the check at open before its next read and gets the cancel reason back
// with its own code, here INTERNAL_ERROR, which a failed read would turn into
// INVERTED_INDEX_FILE_CORRUPTED. Nothing is cached and the check does not count as passed, so the
// next query checks bkd_data and answers.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, CancelledQueryStopsTheCheckAtOpen) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_cancelled_at_open");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    const auto type = InvertedIndexQueryType::GREATER_EQUAL_QUERY;
    {
        QueryContextFixture cancelled(/*enable_searcher_cache=*/true);
        cancelled.cancel(Status::InternalError("query cancelled by the test"));
        SniiReadRecorder recorder;
        const QueryOutcome outcome = query_snii_bkd(reader, &cancelled, type, 0);
        EXPECT_TRUE(outcome.status.is<ErrorCode::INTERNAL_ERROR>()) << outcome.status.to_string();
        const std::string message = outcome.status.to_string();
        EXPECT_NE(message.find("query cancelled by the test"), std::string::npos) << message;
        EXPECT_TRUE(recorder.reads_inside(data).empty());
        EXPECT_FALSE(outcome.cached);
        EXPECT_FALSE(searcher_cached(reader));
    }

    QueryContextFixture fixture(/*enable_searcher_cache=*/true);
    EXPECT_FALSE(bkd_data_check_reads(reader, &fixture, data).empty());
    // The searcher was cached after its check passed, so a cache hit does not check it again.
    EXPECT_TRUE(bkd_data_check_reads(reader, &fixture, data).empty());
    const QueryOutcome answered = query_snii_bkd(reader, &fixture, type, 0);
    assert_ok(answered.status);
    EXPECT_TRUE(answered.rows == brute_force(rows, 0, std::numeric_limits<int64_t>::max()));
}

// The check of a cached searcher stops for a cancelled query in the same way and does not count as
// passed, so the next use checks bkd_data.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, CancelledQueryStopsTheCheckOfACachedSearcher) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_cancelled_cached");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    QueryContextFixture fixture(/*enable_searcher_cache=*/true);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    EXPECT_TRUE(bkd_data_check_reads(reader, &fixture, data).empty());
    ASSERT_TRUE(searcher_cached(reader));

    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    const auto type = InvertedIndexQueryType::GREATER_EQUAL_QUERY;
    {
        QueryContextFixture cancelled(/*enable_searcher_cache=*/true);
        cancelled.cancel(Status::InternalError("query cancelled by the test"));
        SniiReadRecorder recorder;
        const QueryOutcome outcome = query_snii_bkd(reader, &cancelled, type, 0);
        EXPECT_TRUE(outcome.status.is<ErrorCode::INTERNAL_ERROR>()) << outcome.status.to_string();
        const std::string message = outcome.status.to_string();
        EXPECT_NE(message.find("query cancelled by the test"), std::string::npos) << message;
        EXPECT_TRUE(recorder.reads_inside(data).empty());
        EXPECT_FALSE(outcome.cached);
        EXPECT_EQ(cancelled.stats().inverted_index_searcher_cache_hit, 1);
    }

    EXPECT_FALSE(bkd_data_check_reads(reader, &fixture, data).empty());
    const QueryOutcome answered = query_snii_bkd(reader, &fixture, type, 0);
    assert_ok(answered.status);
    EXPECT_TRUE(answered.rows == brute_force(rows, 0, std::numeric_limits<int64_t>::max()));
}

// Bounds every wait of the concurrency tests below, so a failing test stops instead of hanging.
constexpr auto kProbeWaitLimit = std::chrono::seconds(60);
constexpr size_t kConcurrentOpens = 4;

// Holds every bkd_data check before its first read until release(), and counts the bkd_data bytes
// read. A thread reaches the probe when its check is about to read, or when it starts waiting for
// another thread's check, so a test knows when concurrent opens have all met at the check. It can
// also fail the bkd_data reads of the first check that reaches it.
class BkdDataCheckProbe {
public:
    explicit BkdDataCheckProbe(NamedBlobFileRef data) : _data(std::move(data)) {
        _sync_point->enable_processing();
        _sync_point->set_call_back(
                "IndexFileReader::check_bkd_data::before_read",
                [this](auto&& /*args*/) {
                    std::unique_lock lock(_mutex);
                    if (!_first_check.has_value()) {
                        _first_check = std::this_thread::get_id();
                    }
                    _reached.insert(std::this_thread::get_id());
                    _changed.notify_all();
                    _changed.wait_for(lock, kProbeWaitLimit, [this] { return _released; });
                },
                &_before_read_guard);
        _sync_point->set_call_back(
                "IndexFileReader::check_bkd_data_once::wait",
                [this](auto&& /*args*/) {
                    std::scoped_lock lock(_mutex);
                    _reached.insert(std::this_thread::get_id());
                    _changed.notify_all();
                },
                &_wait_guard);
        _sync_point->set_call_back(
                "DorisSniiFileReader::_read_at",
                [this](auto&& args) {
                    const auto offset = try_any_cast<uint64_t>(args[0]);
                    const auto length = try_any_cast<size_t>(args[1]);
                    if (offset >= _data.offset && offset - _data.offset < _data.length) {
                        std::scoped_lock lock(_mutex);
                        if (_first_check_failure.has_value() &&
                            _first_check == std::this_thread::get_id()) {
                            auto* ret = try_any_cast_ret<Status>(args);
                            ret->first = *_first_check_failure;
                            ret->second = true;
                            return;
                        }
                        _data_bytes_read += length;
                    }
                },
                &_read_guard);
    }
    // Leaves SyncPoint processing as it was, so a caller that had it on keeps its own callbacks.
    ~BkdDataCheckProbe() {
        release();
        if (!_sync_point_was_enabled) {
            _sync_point->disable_processing();
        }
    }

    BkdDataCheckProbe(const BkdDataCheckProbe&) = delete;
    BkdDataCheckProbe& operator=(const BkdDataCheckProbe&) = delete;

    // Waits until `count` threads reached the probe. Returns false if they did not within the limit.
    bool wait_until_reached(size_t count) {
        std::unique_lock lock(_mutex);
        return _changed.wait_for(lock, kProbeWaitLimit, [&] { return _reached.size() >= count; });
    }

    // Lets every held check read, and no later check is held.
    void release() {
        std::scoped_lock lock(_mutex);
        _released = true;
        _changed.notify_all();
    }

    uint64_t data_bytes_read() {
        std::scoped_lock lock(_mutex);
        return _data_bytes_read;
    }

    // Every bkd_data read of the first check that reaches the probe returns `failure` instead.
    void fail_reads_of_first_check(Status failure) {
        std::scoped_lock lock(_mutex);
        _first_check_failure = std::move(failure);
    }

private:
    SyncPoint* const _sync_point = SyncPoint::get_instance();
    // Read before the constructor turns processing on.
    const bool _sync_point_was_enabled = _sync_point->get_enable();
    const NamedBlobFileRef _data;
    std::mutex _mutex;
    std::condition_variable _changed;
    std::set<std::thread::id> _reached;
    bool _released = false;
    uint64_t _data_bytes_read = 0;
    std::optional<std::thread::id> _first_check;
    std::optional<Status> _first_check_failure;
    // Declared last, so the callbacks are cleared before the state they use is destroyed.
    SyncPoint::CallbackGuard _before_read_guard;
    SyncPoint::CallbackGuard _wait_guard;
    SyncPoint::CallbackGuard _read_guard;
};

// Runs queries on threads of their own. finish(), and the destructor of a test that stopped early,
// releases the probe and joins every thread. A query that has not returned within the limit by then
// fails the test and is cancelled before the join, so a check that never ends cannot hang the test.
class QueriesOnThreads {
public:
    explicit QueriesOnThreads(BkdDataCheckProbe* probe) : _probe(probe) {}
    ~QueriesOnThreads() { join(); }

    QueriesOnThreads(const QueriesOnThreads&) = delete;
    QueriesOnThreads& operator=(const QueriesOnThreads&) = delete;

    // Starts `query`, which runs in the query context of `fixture`.
    void start(QueryContextFixture* fixture, std::function<Status()> query) {
        Query* started = _queries.emplace_back(std::make_unique<Query>()).get();
        started->fixture = fixture;
        started->thread = std::thread([this, started, query = std::move(query)] {
            // The reads allocate through the Doris allocator, which needs a thread context.
            SCOPED_INIT_THREAD_CONTEXT();
            Status status = query();
            std::scoped_lock lock(_mutex);
            started->status = std::move(status);
            started->done = true;
            _done.notify_all();
        });
    }

    // Waits until the query started `index`-th returned. Returns false if it did not within the
    // limit.
    bool wait_until_done(size_t index) {
        std::unique_lock lock(_mutex);
        return _done.wait_for(lock, kProbeWaitLimit, [&] { return _queries[index]->done; });
    }

    // Releases the probe, joins every thread and returns the statuses in the order the queries
    // started.
    std::vector<Status> finish() {
        join();
        std::vector<Status> statuses;
        for (const auto& query : _queries) {
            statuses.push_back(query->status);
        }
        return statuses;
    }

private:
    struct Query {
        QueryContextFixture* fixture = nullptr;
        std::thread thread;
        Status status;
        bool done = false;
    };

    void join() {
        _probe->release();
        std::unique_lock lock(_mutex);
        const bool all_done = _done.wait_for(lock, kProbeWaitLimit, [&] {
            return std::ranges::all_of(_queries, [](const auto& query) { return query->done; });
        });
        if (!all_done) {
            ADD_FAILURE() << "a query did not return within the limit after the probe released it";
            for (const auto& query : _queries) {
                if (!query->done) {
                    query->fixture->cancel(Status::Cancelled("the test stopped waiting for it"));
                }
            }
        }
        lock.unlock();
        for (const auto& query : _queries) {
            if (query->thread.joinable()) {
                query->thread.join();
            }
        }
    }

    BkdDataCheckProbe* const _probe;
    std::mutex _mutex;
    std::condition_variable _done;
    std::vector<std::unique_ptr<Query>> _queries;
};

// try_query reads no leaf, so its reads of bkd_data are the checksum check.
Status try_query_bkd(const std::shared_ptr<SniiBkdIndexReader>& reader,
                     QueryContextFixture* fixture) {
    size_t count = 0;
    return reader->try_query(fixture->context(), "c1", int64_field(0),
                             InvertedIndexQueryType::GREATER_EQUAL_QUERY, &count);
}

// Opens that miss the searcher cache at the same time share one check of bkd_data: the first open
// checks it, and the others wait for that check and take its pass.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, ConcurrentFirstOpensCheckBkdDataOnce) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_concurrent_opens");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    std::vector<std::unique_ptr<QueryContextFixture>> fixtures;
    for (size_t i = 0; i < kConcurrentOpens; ++i) {
        fixtures.push_back(std::make_unique<QueryContextFixture>(/*enable_searcher_cache=*/true));
    }
    BkdDataCheckProbe probe(data);
    QueriesOnThreads queries(&probe);
    for (const auto& fixture : fixtures) {
        queries.start(fixture.get(),
                      [&reader, query = fixture.get()] { return try_query_bkd(reader, query); });
    }
    EXPECT_TRUE(probe.wait_until_reached(fixtures.size()));
    for (const Status& status : queries.finish()) {
        EXPECT_TRUE(status.ok()) << status.to_string();
    }
    EXPECT_EQ(probe.data_bytes_read(), data.length);
    for (const auto& fixture : fixtures) {
        EXPECT_EQ(fixture->stats().inverted_index_searcher_cache_miss, 1);
    }
    EXPECT_TRUE(searcher_cached(reader));
}

// Concurrent opens of damaged bkd_data share the failed check: every open fails with
// INVERTED_INDEX_FILE_CORRUPTED and the checksum message, so each scan falls back, and nothing is
// cached. A failure is not kept, so the next open checks bkd_data again.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, DamagedBkdDataFailsEveryConcurrentOpen) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string pristine = test_path("crc_concurrent_damaged_pristine");
    write_segment(pristine, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(pristine, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);
    std::vector<uint8_t> damaged;
    ASSERT_NO_FATAL_FAILURE(read_index_bytes(pristine, &damaged));
    damaged[data.offset + data.length / 2] ^= 0x01;
    const std::string path = test_path("crc_concurrent_damaged");
    ASSERT_NO_FATAL_FAILURE(write_index_bytes(path, damaged));

    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    const auto type = InvertedIndexQueryType::GREATER_EQUAL_QUERY;
    std::vector<std::unique_ptr<QueryContextFixture>> fixtures;
    for (size_t i = 0; i < kConcurrentOpens; ++i) {
        fixtures.push_back(std::make_unique<QueryContextFixture>(/*enable_searcher_cache=*/true));
    }
    std::vector<QueryOutcome> outcomes(fixtures.size());
    {
        BkdDataCheckProbe probe(data);
        QueriesOnThreads queries(&probe);
        for (size_t i = 0; i < fixtures.size(); ++i) {
            queries.start(fixtures[i].get(), [&, i] {
                outcomes[i] = query_snii_bkd(reader, fixtures[i].get(), type, 0);
                return outcomes[i].status;
            });
        }
        EXPECT_TRUE(probe.wait_until_reached(fixtures.size()));
        static_cast<void>(queries.finish());
        EXPECT_EQ(probe.data_bytes_read(), data.length);
    }
    for (const QueryOutcome& outcome : outcomes) {
        const std::string message = outcome.status.to_string();
        EXPECT_TRUE(outcome.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>()) << message;
        EXPECT_NE(message.find("bkd_data does not match its crc32c"), std::string::npos) << message;
        EXPECT_NE(message.find(InvertedIndexDescriptor::get_index_file_path_v2(path)),
                  std::string::npos)
                << message;
        EXPECT_FALSE(outcome.cached);
    }
    EXPECT_FALSE(searcher_cached(reader));

    QueryContextFixture later(/*enable_searcher_cache=*/true);
    SniiReadRecorder recorder;
    const QueryOutcome outcome = query_snii_bkd(reader, &later, type, 0);
    EXPECT_TRUE(outcome.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
            << outcome.status.to_string();
    EXPECT_FALSE(recorder.reads_inside(data).empty());
}

// When the query whose check the other opens wait for is cancelled, its check stops before reading,
// does not count as passed, and returns the cancel reason to that query alone. That holds for a
// reason with the code of a checksum mismatch too, such as the failure of a sibling scan on another
// corrupt index. One of the waiting opens then checks bkd_data itself and the other takes its pass.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, CancelledFirstCheckLeavesTheNextOpenToCheck) {
    const Status reasons[] = {Status::InternalError("query cancelled by the test"),
                              Status::Error<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED, false>(
                                      "query cancelled by the test")};
    for (size_t i = 0; i < std::size(reasons); ++i) {
        SCOPED_TRACE(reasons[i].to_string());
        ScopedSearcherCache searcher_cache;
        const std::vector<Row> rows = sample_rows(3000, 500);
        const std::string path = test_path("crc_concurrent_cancelled_" + std::to_string(i));
        write_segment(path, _meta, rows);
        NamedBlobFileRef data;
        ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
        ASSERT_GT(data.length, 0U);

        auto reader =
                SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
        QueryContextFixture cancelled(/*enable_searcher_cache=*/true);
        QueryContextFixture second(/*enable_searcher_cache=*/true);
        QueryContextFixture third(/*enable_searcher_cache=*/true);
        BkdDataCheckProbe probe(data);
        QueriesOnThreads queries(&probe);
        queries.start(&cancelled, [&] { return try_query_bkd(reader, &cancelled); });
        ASSERT_TRUE(probe.wait_until_reached(1));
        cancelled.cancel(reasons[i]);
        queries.start(&second, [&] { return try_query_bkd(reader, &second); });
        queries.start(&third, [&] { return try_query_bkd(reader, &third); });
        EXPECT_TRUE(probe.wait_until_reached(3));
        const std::vector<Status> statuses = queries.finish();

        const std::string message = statuses[0].to_string();
        EXPECT_EQ(statuses[0].code(), reasons[i].code()) << message;
        EXPECT_NE(message.find("query cancelled by the test"), std::string::npos) << message;
        EXPECT_TRUE(statuses[1].ok()) << statuses[1].to_string();
        EXPECT_TRUE(statuses[2].ok()) << statuses[2].to_string();
        // The cancelled check read nothing, and one later check read all of bkd_data.
        EXPECT_EQ(probe.data_bytes_read(), data.length);
        EXPECT_TRUE(searcher_cached(reader));
    }
}

// An open waiting for another query's check stops waiting once its own query is cancelled, and
// gets its cancel reason back while that check is still held.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, CancelledQueryStopsWaitingForAnotherCheck) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_concurrent_cancelled_waiter");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    QueryContextFixture checking(/*enable_searcher_cache=*/true);
    QueryContextFixture waiting(/*enable_searcher_cache=*/true);
    BkdDataCheckProbe probe(data);
    QueriesOnThreads queries(&probe);
    queries.start(&checking, [&] { return try_query_bkd(reader, &checking); });
    ASSERT_TRUE(probe.wait_until_reached(1));
    queries.start(&waiting, [&] { return try_query_bkd(reader, &waiting); });
    ASSERT_TRUE(probe.wait_until_reached(2));
    waiting.cancel(Status::InternalError("query cancelled by the test"));
    EXPECT_TRUE(queries.wait_until_done(1));
    // The first check had read nothing, so it was still held and the cancelled open did not wait
    // for it to end, which the probe's time limit would also bring.
    EXPECT_EQ(probe.data_bytes_read(), 0U);
    const std::vector<Status> statuses = queries.finish();

    EXPECT_TRUE(statuses[0].ok()) << statuses[0].to_string();
    const std::string message = statuses[1].to_string();
    EXPECT_TRUE(statuses[1].is<ErrorCode::INTERNAL_ERROR>()) << message;
    EXPECT_NE(message.find("query cancelled by the test"), std::string::npos) << message;
    EXPECT_EQ(probe.data_bytes_read(), data.length);
}

// Uses of a searcher cached unchecked above the limit share one check once the limit is raised.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, ConcurrentUsesOfACachedSearcherCheckBkdDataOnce) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_concurrent_cached");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    QueryContextFixture caching(/*enable_searcher_cache=*/true);
    test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                     static_cast<int64_t>(data.length) - 1);
    EXPECT_TRUE(bkd_data_check_reads(reader, &caching, data).empty());
    ASSERT_TRUE(searcher_cached(reader));

    test::set_config(config::snii_bkd_data_crc_check_max_bytes, static_cast<int64_t>(data.length));
    std::vector<std::unique_ptr<QueryContextFixture>> fixtures;
    for (size_t i = 0; i < kConcurrentOpens; ++i) {
        fixtures.push_back(std::make_unique<QueryContextFixture>(/*enable_searcher_cache=*/true));
    }
    BkdDataCheckProbe probe(data);
    QueriesOnThreads queries(&probe);
    for (const auto& fixture : fixtures) {
        queries.start(fixture.get(),
                      [&reader, query = fixture.get()] { return try_query_bkd(reader, query); });
    }
    EXPECT_TRUE(probe.wait_until_reached(fixtures.size()));
    for (const Status& status : queries.finish()) {
        EXPECT_TRUE(status.ok()) << status.to_string();
    }
    EXPECT_EQ(probe.data_bytes_read(), data.length);
    for (const auto& fixture : fixtures) {
        EXPECT_EQ(fixture->stats().inverted_index_searcher_cache_hit, 1);
        EXPECT_EQ(fixture->stats().inverted_index_searcher_cache_miss, 0);
    }
}

// A check that throws, such as at a memory limit, ends without an answer, so the next caller checks
// bkd_data itself instead of waiting for the check that threw.
TEST_F(SniiBkdAdapterTest, CheckThatThrowsLetsTheNextCallerCheck) {
    ::doris::snii::bkd::BkdDataCheck check;
    const auto never_stop = [] { return Status::OK(); };
    EXPECT_THROW(static_cast<void>(check.run(
                         [](bool* /*stopped*/) -> Status {
                             throw Exception(ErrorCode::MEM_ALLOC_FAILED, "memory limit reached");
                         },
                         never_stop)),
                 Exception);
    EXPECT_FALSE(check.passed());

    // A caller that waits for a check calls `stop` first, so this fails the test instead of hanging.
    const auto must_not_wait = [] { return Status::Cancelled("waited for the check that threw"); };
    bool checked = false;
    const Status status = check.run(
            [&](bool* /*stopped*/) {
                checked = true;
                return Status::OK();
            },
            must_not_wait);
    EXPECT_TRUE(status.ok()) << status.to_string();
    EXPECT_TRUE(checked);
    EXPECT_TRUE(check.passed());
}

// A failed read of bkd_data stays with the query whose check made it, and that query falls back on
// it. The opens that waited for that check do not take the failure: each checks bkd_data itself,
// through its own query's I/O context, and answers.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, FailedReadInASharedCheckStaysWithItsQuery) {
    ScopedSearcherCache searcher_cache;
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_concurrent_failed_read");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_GT(data.length, 0U);

    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    QueryContextFixture failing(/*enable_searcher_cache=*/true);
    QueryContextFixture second(/*enable_searcher_cache=*/true);
    QueryContextFixture third(/*enable_searcher_cache=*/true);
    const Status failure =
            Status::Error<ErrorCode::NETWORK_ERROR, false>("object storage did not answer");
    BkdDataCheckProbe probe(data);
    probe.fail_reads_of_first_check(failure);
    QueriesOnThreads queries(&probe);
    queries.start(&failing, [&] { return try_query_bkd(reader, &failing); });
    ASSERT_TRUE(probe.wait_until_reached(1));
    queries.start(&second, [&] { return try_query_bkd(reader, &second); });
    queries.start(&third, [&] { return try_query_bkd(reader, &third); });
    ASSERT_TRUE(probe.wait_until_reached(3));
    const std::vector<Status> statuses = queries.finish();

    const std::string message = statuses[0].to_string();
    EXPECT_TRUE(statuses[0].is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>()) << message;
    EXPECT_NE(message.find(failure.to_string_no_stack()), std::string::npos) << message;
    EXPECT_NE(message.find("which is a read failure"), std::string::npos) << message;
    EXPECT_TRUE(statuses[1].ok()) << statuses[1].to_string();
    EXPECT_TRUE(statuses[2].ok()) << statuses[2].to_string();
    // Each waiting open read all of bkd_data, instead of one taking the other's pass.
    EXPECT_EQ(probe.data_bytes_read(), 2 * data.length);
    EXPECT_TRUE(searcher_cached(reader));
}

// After a check fails without being stopped, such as on a read that times out while object storage
// is down, the callers that waited for it check bkd_data at the same time, so none of them waits for
// more than one other failure.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, FailedCheckLetsItsWaitersCheckAtTheSameTime) {
    ::doris::snii::bkd::BkdDataCheck check;
    const auto deadline = std::chrono::steady_clock::now() + kProbeWaitLimit;
    std::mutex mutex;
    std::condition_variable changed;
    bool first_check_started = false;
    bool fail_first_check = false;
    std::set<std::thread::id> waiting;
    size_t checking = 0;

    const auto failing_check = [&](bool* /*stopped*/) {
        std::unique_lock lock(mutex);
        first_check_started = true;
        changed.notify_all();
        changed.wait_for(lock, kProbeWaitLimit, [&] { return fail_first_check; });
        return Status::IOError("object storage is down");
    };
    // Passes once both waiters are inside their checks together, which they are not if they take
    // turns.
    const auto check_beside_the_other_waiter = [&](bool* /*stopped*/) {
        std::unique_lock lock(mutex);
        ++checking;
        changed.notify_all();
        return changed.wait_for(lock, kProbeWaitLimit, [&] { return checking == 2; })
                       ? Status::OK()
                       : Status::InternalError("the waiters checked one after another");
    };
    // Stops a waiter at the deadline, so a check that never ends fails the test instead of hanging.
    const auto note_waiting = [&] {
        std::scoped_lock lock(mutex);
        waiting.insert(std::this_thread::get_id());
        changed.notify_all();
        return std::chrono::steady_clock::now() < deadline
                       ? Status::OK()
                       : Status::TimedOut("the test stopped waiting for the check");
    };

    std::vector<Status> statuses(3);
    std::vector<std::thread> threads;
    threads.emplace_back([&] {
        SCOPED_INIT_THREAD_CONTEXT();
        statuses[0] = check.run(failing_check, [] { return Status::OK(); });
    });
    std::unique_lock lock(mutex);
    EXPECT_TRUE(changed.wait_for(lock, kProbeWaitLimit, [&] { return first_check_started; }));
    lock.unlock();
    for (size_t i = 1; i < statuses.size(); ++i) {
        threads.emplace_back([&, i] {
            SCOPED_INIT_THREAD_CONTEXT();
            statuses[i] = check.run(check_beside_the_other_waiter, note_waiting);
        });
    }
    lock.lock();
    EXPECT_TRUE(changed.wait_for(lock, kProbeWaitLimit, [&] { return waiting.size() == 2; }));
    fail_first_check = true;
    changed.notify_all();
    lock.unlock();
    for (std::thread& thread : threads) {
        thread.join();
    }

    EXPECT_TRUE(statuses[0].is<ErrorCode::IO_ERROR>()) << statuses[0].to_string();
    EXPECT_TRUE(statuses[1].ok()) << statuses[1].to_string();
    EXPECT_TRUE(statuses[2].ok()) << statuses[2].to_string();
    EXPECT_TRUE(check.passed());
}

// A caller acts on how the check it waited for ended, even when a later check ended before the
// caller woke: the callers that waited for a failed check check bkd_data at the same time, though a
// cancelled check started and ended in between.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, WaitersActOnTheCheckTheyWaitedFor) {
    ::doris::snii::bkd::BkdDataCheck check;
    const auto deadline = std::chrono::steady_clock::now() + kProbeWaitLimit;
    std::mutex mutex;
    std::condition_variable changed;
    bool first_check_started = false;
    bool fail_first_check = false;
    bool hold_waiters = false;
    std::set<std::thread::id> waiting;
    std::set<std::thread::id> held;
    size_t checking = 0;

    const auto failing_check = [&](bool* /*stopped*/) {
        std::unique_lock lock(mutex);
        first_check_started = true;
        changed.notify_all();
        changed.wait_until(lock, deadline, [&] { return fail_first_check; });
        return Status::IOError("object storage is down");
    };
    // Passes once both waiters are inside their checks together, which they are not if they take
    // turns.
    const auto check_beside_the_other_waiter = [&](bool* /*stopped*/) {
        std::unique_lock lock(mutex);
        ++checking;
        changed.notify_all();
        return changed.wait_until(lock, deadline, [&] { return checking == 2; })
                       ? Status::OK()
                       : Status::InternalError("the waiters checked one after another");
    };
    // Holds a waiter here, outside the lock of `check`, while hold_waiters is set, and stops it at
    // the deadline.
    const auto wait_while_held = [&] {
        std::unique_lock lock(mutex);
        waiting.insert(std::this_thread::get_id());
        if (hold_waiters) {
            held.insert(std::this_thread::get_id());
            changed.notify_all();
            changed.wait_until(lock, deadline, [&] { return !hold_waiters; });
        }
        changed.notify_all();
        return std::chrono::steady_clock::now() < deadline
                       ? Status::OK()
                       : Status::TimedOut("the test stopped waiting for the check");
    };

    std::vector<Status> statuses(3);
    std::vector<std::thread> threads;
    threads.emplace_back([&] {
        SCOPED_INIT_THREAD_CONTEXT();
        statuses[0] = check.run(failing_check, [] { return Status::OK(); });
    });
    std::unique_lock lock(mutex);
    EXPECT_TRUE(changed.wait_until(lock, deadline, [&] { return first_check_started; }));
    lock.unlock();
    for (size_t i = 1; i < statuses.size(); ++i) {
        threads.emplace_back([&, i] {
            SCOPED_INIT_THREAD_CONTEXT();
            statuses[i] = check.run(check_beside_the_other_waiter, wait_while_held);
        });
    }
    lock.lock();
    EXPECT_TRUE(changed.wait_until(lock, deadline, [&] { return waiting.size() == 2; }));
    hold_waiters = true;
    EXPECT_TRUE(changed.wait_until(lock, deadline, [&] { return held.size() == 2; }));
    fail_first_check = true;
    changed.notify_all();
    lock.unlock();
    threads[0].join();

    // While the waiters are held, a caller whose query is cancelled starts a check and ends it.
    const Status cancelled = check.run(
            [](bool* stopped) {
                *stopped = true;
                return Status::Cancelled("query cancelled by the test");
            },
            [] { return Status::Cancelled("waited for another check"); });
    EXPECT_TRUE(cancelled.is<ErrorCode::CANCELLED>()) << cancelled.to_string();
    EXPECT_NE(cancelled.to_string().find("query cancelled by the test"), std::string::npos)
            << cancelled.to_string();

    lock.lock();
    hold_waiters = false;
    changed.notify_all();
    lock.unlock();
    for (size_t i = 1; i < threads.size(); ++i) {
        threads[i].join();
    }

    EXPECT_TRUE(statuses[0].is<ErrorCode::IO_ERROR>()) << statuses[0].to_string();
    EXPECT_TRUE(statuses[1].ok()) << statuses[1].to_string();
    EXPECT_TRUE(statuses[2].ok()) << statuses[2].to_string();
    EXPECT_TRUE(check.passed());
}

// A caller whose query is cancelled while it waits returns its cancel reason, also when the check
// it waited for passes before the caller wakes, so the query does not go on to read leaves.
TEST_F(SniiBkdAdapterTest, WaiterCancelledAsTheCheckPassesReturnsItsCancelReason) {
    ::doris::snii::bkd::BkdDataCheck check;
    const auto deadline = std::chrono::steady_clock::now() + kProbeWaitLimit;
    std::mutex mutex;
    std::condition_variable changed;
    bool check_started = false;
    bool pass_check = false;
    bool leader_returned = false;
    Status leader_status;

    std::thread leader([&] {
        SCOPED_INIT_THREAD_CONTEXT();
        Status status = check.run(
                [&](bool* /*stopped*/) {
                    std::unique_lock lock(mutex);
                    check_started = true;
                    changed.notify_all();
                    changed.wait_until(lock, deadline, [&] { return pass_check; });
                    return Status::OK();
                },
                [] { return Status::OK(); });
        std::scoped_lock lock(mutex);
        leader_status = std::move(status);
        leader_returned = true;
        changed.notify_all();
    });
    std::unique_lock lock(mutex);
    EXPECT_TRUE(changed.wait_until(lock, deadline, [&] { return check_started; }));
    lock.unlock();

    // The caller's first poll finds its query running. Before that poll returns, the query is
    // cancelled and the check the caller waits for passes.
    bool cancelled = false;
    bool checked = false;
    const Status status = check.run(
            [&](bool* /*stopped*/) {
                checked = true;
                return Status::OK();
            },
            [&]() -> Status {
                std::unique_lock poll_lock(mutex);
                if (cancelled) {
                    return Status::Cancelled("query cancelled by the test");
                }
                cancelled = true;
                pass_check = true;
                changed.notify_all();
                changed.wait_until(poll_lock, deadline, [&] { return leader_returned; });
                return Status::OK();
            });
    leader.join();

    EXPECT_TRUE(status.is<ErrorCode::CANCELLED>()) << status.to_string();
    EXPECT_FALSE(checked);
    EXPECT_TRUE(leader_status.ok()) << leader_status.to_string();
    EXPECT_TRUE(check.passed());
}

// A hand-made BKD of kCraftedRows rows, kCraftedPointsPerLeaf points per leaf:
//   leaf 0  values 0..7              doc ids 0..7    kRaw
//   leaf 1  value 100                doc ids 8..15   kAllEqual
//   leaf 2  200 (16..19), 201 (20..23)               kRle
//   leaf 3  values 300..307          doc ids 24..31  kRaw
//   leaf 4  values 400..407          doc ids 32..39  kRaw
constexpr uint32_t kCraftedRows = 40;
constexpr uint32_t kCraftedPointsPerLeaf = 8;

struct CraftedPoint {
    int64_t value = 0;
    uint32_t doc_id = 0;
};

int64_t crafted_value(uint32_t doc_id) {
    if (doc_id < 8) {
        return doc_id;
    }
    if (doc_id < 16) {
        return 100;
    }
    if (doc_id < 24) {
        return doc_id < 20 ? 200 : 201;
    }
    return doc_id < 32 ? 300 + (doc_id - 24) : 400 + (doc_id - 32);
}

// The layout above, with doc id `moved` (if any) renumbered to kCraftedRows. Its value, and so its
// leaf, stays the same.
std::vector<CraftedPoint> crafted_points(std::optional<uint32_t> moved) {
    std::vector<CraftedPoint> points;
    for (uint32_t doc_id = 0; doc_id < kCraftedRows; ++doc_id) {
        if (doc_id != moved) {
            points.push_back(CraftedPoint {.value = crafted_value(doc_id), .doc_id = doc_id});
        }
    }
    if (moved.has_value()) {
        points.push_back(CraftedPoint {.value = crafted_value(*moved), .doc_id = kCraftedRows});
    }
    return points;
}

// Collects bkd_data in memory.
class CraftedBkdDataSink final : public ::doris::snii::io::FileWriter {
public:
    Status append(::doris::snii::Slice data) override {
        bytes.insert(bytes.end(), data.data(), data.data() + data.size());
        return Status::OK();
    }
    Status finalize() override { return Status::OK(); }
    uint64_t bytes_written() const override { return bytes.size(); }

    std::vector<uint8_t> bytes;
};

::doris::snii::writer::BlobFileSource resident_blob(std::string name, std::vector<uint8_t> bytes) {
    auto held = std::make_shared<std::vector<uint8_t>>(std::move(bytes));
    ::doris::snii::writer::BlobFileSource source;
    source.name = std::move(name);
    source.length = held->size();
    source.read_fn = [held](uint64_t offset, size_t len, uint8_t* out) {
        std::copy_n(held->begin() + static_cast<std::ptrdiff_t>(offset), len, out);
        return Status::OK();
    };
    return source;
}

struct CraftedBkd {
    std::vector<uint8_t> data;
    std::vector<uint8_t> index;
};

// Seals `points` (ascending doc ids) into an SNII container the way SniiBkdIndexColumnWriter does,
// with bkd_nulls recording kCraftedRows rows, or with no bkd_nulls at all.
void write_crafted_bkd(const std::string& prefix, const TabletIndex& meta,
                       const std::vector<CraftedPoint>& points, bool with_nulls, CraftedBkd* out) {
    ::doris::snii::bkd::BkdBuilderOptions options;
    options.bytes_per_dim = sizeof(int64_t);
    options.field_type = kFieldType;
    options.points_per_leaf = kCraftedPointsPerLeaf;
    std::unique_ptr<::doris::snii::bkd::BkdBuilder> builder;
    assert_ok(::doris::snii::bkd::BkdBuilder::create(options, &builder));
    for (const CraftedPoint& point : points) {
        const std::string value = encode(point.value);
        assert_ok(builder->add(point.doc_id, slice_of(value)));
    }
    CraftedBkdDataSink data;
    ::doris::snii::ByteSink index;
    ::doris::snii::bkd::BkdStats stats;
    assert_ok(builder->finish(&data, &index, &stats));
    out->data = data.bytes;
    out->index = index.take();

    std::vector<::doris::snii::writer::BlobFileSource> cold;
    cold.push_back(resident_blob("bkd_data", out->data));
    std::vector<::doris::snii::writer::BlobFileSource> hot;
    hot.push_back(resident_blob("bkd_index", out->index));
    if (with_nulls) {
        ::doris::snii::format::NullBitmapWriter null_writer;
        ::doris::snii::ByteSink nulls;
        assert_ok(null_writer.finish(kCraftedRows, &nulls));
        hot.push_back(resident_blob("bkd_nulls", nulls.take()));
    }

    io::FileWriterPtr file_writer;
    assert_ok(io::global_local_filesystem()->create_file(
            InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer));
    IndexFileWriter index_file_writer(io::global_local_filesystem(), prefix, "crafted_rowset",
                                      /*seg_id=*/0, InvertedIndexStorageFormatPB::SNII,
                                      std::move(file_writer), /*can_use_ram_dir=*/true,
                                      /*tablet_id=*/304);
    assert_ok(index_file_writer.add_snii_blob_index(
            &meta, ::doris::snii::format::LogicalIndexKind::kBkd, std::move(cold), std::move(hot)));
    assert_ok(index_file_writer.begin_close());
    assert_ok(index_file_writer.finish_close());
}

// Decodes one leaf of a hand-made BKD.
void decode_crafted_leaf(const CraftedBkd& bkd, uint32_t leaf,
                         ::doris::snii::bkd::DecodedLeafBlock* out) {
    ::doris::snii::bkd::BkdIndexBlockReader block;
    assert_ok(::doris::snii::bkd::BkdIndexBlockReader::open(::doris::snii::Slice(bkd.index),
                                                            bkd.data.size(), &block));
    ASSERT_LT(leaf, block.leaf_count());
    const uint64_t begin = block.leaf(leaf).offset;
    const uint64_t end =
            leaf + 1 < block.leaf_count() ? block.leaf(leaf + 1).offset : bkd.data.size();
    assert_ok(::doris::snii::bkd::decode_leaf_block(
            ::doris::snii::Slice(bkd.data.data() + begin, end - begin), sizeof(int64_t),
            block.leaf(leaf).count, out));
}

// A leaf doc id at or past the segment's row count must fail the query, whatever the leaf's value
// mode and whether it is read as a boundary leaf or a whole leaf. In a segment one row longer the
// same doc id is the last row and must be answered, though bkd_nulls still records kCraftedRows
// rows: the bound is the segment's row count.
// NOLINTNEXTLINE(readability-function-cognitive-complexity): GTest assertions inflate it.
TEST_F(SniiBkdAdapterTest, LeafDocIdPastTheLastRowFailsTheQuery) {
    using ::doris::snii::bkd::LeafValueMode;
    struct Case {
        const char* name;
        uint32_t moved;
        uint32_t leaf;
        LeafValueMode mode;
        int64_t value;
    };
    const std::vector<Case> cases = {
            {.name = "all_equal",
             .moved = 15,
             .leaf = 1,
             .mode = LeafValueMode::kAllEqual,
             .value = 100},
            {.name = "rle", .moved = 23, .leaf = 2, .mode = LeafValueMode::kRle, .value = 201},
            {.name = "raw", .moved = 27, .leaf = 3, .mode = LeafValueMode::kRaw, .value = 303},
    };
    QueryContextFixture fixture;
    for (const Case& c : cases) {
        SCOPED_TRACE(c.name);
        const std::vector<CraftedPoint> points = crafted_points(c.moved);
        const std::string path = test_path(std::string("doc_past_end_") + c.name);
        CraftedBkd bkd;
        ASSERT_NO_FATAL_FAILURE(write_crafted_bkd(path, _meta, points, true, &bkd));
        ::doris::snii::bkd::DecodedLeafBlock leaf;
        ASSERT_NO_FATAL_FAILURE(decode_crafted_leaf(bkd, c.leaf, &leaf));
        ASSERT_EQ(leaf.value_mode, c.mode);
        ASSERT_NE(std::ranges::find(leaf.doc_ids, kCraftedRows), leaf.doc_ids.end());

        // `= value` reads that leaf as a boundary leaf; `> 7` reads leaves 1 to 3 whole.
        const std::vector<std::pair<InvertedIndexQueryType, int64_t>> queries = {
                {InvertedIndexQueryType::EQUAL_QUERY, c.value},
                {InvertedIndexQueryType::GREATER_THAN_QUERY, 7}};
        for (const auto& [type, value] : queries) {
            SCOPED_TRACE("type " + std::to_string(static_cast<int>(type)) + " value " +
                         std::to_string(value));
            const QueryOutcome rejected =
                    query_snii_bkd(path, _meta, kCraftedRows, &fixture, type, value);
            EXPECT_TRUE(rejected.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
                    << rejected.status.to_string() << ", rows " << rejected.rows.toString();
            EXPECT_NE(rejected.status.to_string().find(
                              InvertedIndexDescriptor::get_index_file_path_v2(path)),
                      std::string::npos)
                    << rejected.status.to_string();
            EXPECT_FALSE(rejected.cached);

            roaring::Roaring expected;
            for (const CraftedPoint& point : points) {
                if (type == InvertedIndexQueryType::EQUAL_QUERY ? point.value == value
                                                                : point.value > value) {
                    expected.add(point.doc_id);
                }
            }
            const QueryOutcome answered =
                    query_snii_bkd(path, _meta, kCraftedRows + 1, &fixture, type, value);
            assert_ok(answered.status);
            EXPECT_TRUE(answered.rows == expected) << answered.rows.toString();
            EXPECT_TRUE(answered.cached);
        }
    }
}

// Every SNII BKD writer stores bkd_nulls, so an index without it is damaged.
TEST_F(SniiBkdAdapterTest, IndexWithoutBkdNullsFailsTheQuery) {
    const std::string path = test_path("no_bkd_nulls");
    CraftedBkd bkd;
    ASSERT_NO_FATAL_FAILURE(
            write_crafted_bkd(path, _meta, crafted_points(std::nullopt), false, &bkd));
    QueryContextFixture fixture;
    const QueryOutcome outcome = query_snii_bkd(path, _meta, kCraftedRows, &fixture,
                                                InvertedIndexQueryType::GREATER_THAN_QUERY, 7);
    EXPECT_TRUE(outcome.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>())
            << outcome.status.to_string();
    EXPECT_FALSE(outcome.cached);
}

// ColumnReader builds the SNII BKD reader with the segment's row count, the bound on leaf doc ids,
// so the reader it builds answers an intact index. A smaller bound would fail every query.
TEST_F(SniiBkdAdapterTest, ColumnReaderPassesTheSegmentRowCount) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("column_reader");
    write_segment(path, _meta, rows);

    ColumnReader column_reader;
    column_reader._meta_type = column_reader._type = kFieldType;
    std::unique_ptr<IndexIterator> iterator;
    assert_ok(column_reader.new_index_iterator(open_file_reader(path), &_meta, "column_reader",
                                               /*segment_id=*/0, rows.size(), &iterator));
    ASSERT_NE(iterator, nullptr);
    auto reader = std::dynamic_pointer_cast<SniiBkdIndexReader>(
            column_reader._index_readers.at(_meta.index_id()));
    ASSERT_NE(reader, nullptr);
    QueryContextFixture fixture;
    const QueryOutcome outcome =
            query_snii_bkd(reader, &fixture, InvertedIndexQueryType::GREATER_EQUAL_QUERY, 0);
    assert_ok(outcome.status);
    EXPECT_TRUE(outcome.rows == brute_force(rows, 0, std::numeric_limits<int64_t>::max()));
}

// An all-NULL column seals a BKD without leaves and a 0-byte bkd_data, which the reader opens and
// answers with no rows.
TEST_F(SniiBkdAdapterTest, ReaderAnswersAnAllNullColumnWithNoRows) {
    const std::vector<Row> rows(500, Row {.is_null = true, .value = 0});
    const std::string path = test_path("read_all_null");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(sealed_bkd_file(path, "bkd_data", &data));
    ASSERT_EQ(data.length, 0U);

    QueryContextFixture fixture;
    for (const auto type :
         {InvertedIndexQueryType::GREATER_EQUAL_QUERY, InvertedIndexQueryType::LESS_THAN_QUERY}) {
        const QueryOutcome outcome = query_snii_bkd(path, _meta, rows.size(), &fixture, type, 0);
        assert_ok(outcome.status);
        EXPECT_TRUE(outcome.rows.isEmpty());
    }
}

// Check factory routing for supported numeric and unsupported field types.

TabletColumn numeric_column(FieldType type) {
    TabletColumn column;
    ColumnPB pb;
    pb.set_unique_id(0);
    pb.set_name("c1");
    pb.set_type(TabletColumn::get_string_by_field_type(type));
    pb.set_is_key(false);
    pb.set_is_nullable(true);
    column.init_from_pb(pb);
    return column;
}

TEST_F(SniiBkdAdapterTest, WriterFactoryRoutesNumericColumnsToTheNativeBkd) {
    io::FileWriterPtr file_writer;
    const std::string prefix = test_path("factory");
    assert_ok(io::global_local_filesystem()->create_file(
            InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer));
    IndexFileWriter index_file_writer(io::global_local_filesystem(), prefix, "test_rowset",
                                      /*seg_id=*/0, InvertedIndexStorageFormatPB::SNII,
                                      std::move(file_writer), /*can_use_ram_dir=*/true,
                                      /*tablet_id=*/301);

    const TabletColumn column = numeric_column(kFieldType);
    std::unique_ptr<IndexColumnWriter> writer;
    assert_ok(IndexColumnWriter::create(&column, &writer, &index_file_writer, &_meta));
    ASSERT_NE(writer, nullptr);
    EXPECT_NE(dynamic_cast<SniiBkdIndexColumnWriter*>(writer.get()), nullptr)
            << "a numeric SNII column must be routed to the native BKD writer";
}

// A type that is neither text nor numeric (JSONB) has no representation in
// either SNII writer. Opening the gate must not turn that into a silently
// unindexed column.
TEST_F(SniiBkdAdapterTest, WriterFactoryStillRefusesNonIndexableTypes) {
    io::FileWriterPtr file_writer;
    const std::string prefix = test_path("factory_refuse");
    assert_ok(io::global_local_filesystem()->create_file(
            InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer));
    IndexFileWriter index_file_writer(io::global_local_filesystem(), prefix, "test_rowset",
                                      /*seg_id=*/0, InvertedIndexStorageFormatPB::SNII,
                                      std::move(file_writer), /*can_use_ram_dir=*/true,
                                      /*tablet_id=*/301);

    const TabletColumn column = numeric_column(FieldType::OLAP_FIELD_TYPE_JSONB);
    std::unique_ptr<IndexColumnWriter> writer;
    const Status status = IndexColumnWriter::create(&column, &writer, &index_file_writer, &_meta);
    EXPECT_TRUE(status.is<ErrorCode::INVERTED_INDEX_NOT_SUPPORTED>()) << status.to_string();
}

// Check that numeric arrays index multiple values per row while preserving row IDs and NULL semantics.

// Drives the adapter's array entry points directly, the way the segment writer
// does: one add_array_values over the whole block, then add_array_nulls over
// the SAME rows.
struct ArrayBlock {
    std::vector<int64_t> elements;
    std::vector<uint8_t> element_nulls; // nested null map, per element
    std::vector<uint64_t> offsets;      // count+1 entries
    std::vector<uint8_t> row_nulls;     // array-level null map, per row
    size_t first_item = 0;              // index in `elements` of the batch's first element
};

// `base` reproduces the rebase_offsets() behaviour the CLucene writer warns
// about: offsets accumulate from a base that is NOT necessarily zero, while the
// elements and their null map start at first_item. Indexing elements by offsets[i]
// instead of by a running count silently reads the wrong elements.
ArrayBlock make_array_block(const std::vector<std::vector<int64_t>>& rows, uint64_t base) {
    ArrayBlock block;
    block.offsets.push_back(base);
    for (const std::vector<int64_t>& row : rows) {
        for (const int64_t value : row) {
            block.elements.push_back(value);
            block.element_nulls.push_back(0);
        }
        block.offsets.push_back(block.offsets.back() + row.size());
        block.row_nulls.push_back(0);
    }
    return block;
}

void write_array_segment(const std::string& prefix, const TabletIndex& meta,
                         const ArrayBlock& block) {
    io::FileWriterPtr file_writer;
    assert_ok(io::global_local_filesystem()->create_file(
            InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer));
    IndexFileWriter index_file_writer(io::global_local_filesystem(), prefix, "test_rowset",
                                      /*seg_id=*/0, InvertedIndexStorageFormatPB::SNII,
                                      std::move(file_writer), /*can_use_ram_dir=*/true,
                                      /*tablet_id=*/303);
    SniiBkdIndexColumnWriter writer(&index_file_writer, &meta, kFieldType);
    assert_ok(writer.init());
    const size_t rows = block.offsets.size() - 1;
    const int64_t empty = 0;
    const auto* values = block.elements.empty() ? &empty : block.elements.data() + block.first_item;
    const auto* item_nulls =
            block.element_nulls.empty() ? nullptr : block.element_nulls.data() + block.first_item;
    assert_ok(writer.add_array_values(sizeof(int64_t), reinterpret_cast<const uint8_t*>(values),
                                      item_nulls, block.offsets.data(), rows));
    assert_ok(writer.add_array_nulls(block.row_nulls.data(), rows));
    assert_ok(writer.finish());
    assert_ok(index_file_writer.begin_close());
    assert_ok(index_file_writer.finish_close());
}

// Several values on one row all resolve to that row, and the row is counted
// once. A doc_count that counted points would over-report every array column.
TEST_F(SniiBkdAdapterTest, ArrayRowContributesSeveralPointsUnderOneRowId) {
    const std::vector<std::vector<int64_t>> rows = {{10, 20, 30}, {20}, {40, 50}};
    const std::string path = test_path("array_multi");
    write_array_segment(path, _meta, make_array_block(rows, /*base=*/0));

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));
    EXPECT_EQ(opened.reader->point_count(), 6U);
    EXPECT_EQ(opened.reader->doc_count(), 3U);

    // 20 appears on rows 0 and 1; both must come back.
    const std::string twenty = encode(20);
    roaring::Roaring hits;
    assert_ok(opened.reader->range(slice_of(twenty), true, slice_of(twenty), true, &hits));
    roaring::Roaring expected;
    expected.add(0);
    expected.add(1);
    EXPECT_TRUE(hits == expected);
}

// THE TRAP the CLucene writer documents: offsets accumulate from a base that is
// not zero while the element array starts at zero. Indexing elements by
// offsets[i] reads past the end; only a running count is correct.
TEST_F(SniiBkdAdapterTest, ArrayOffsetsMayStartFromANonZeroBase) {
    const std::vector<std::vector<int64_t>> rows = {{10, 20}, {30}, {40, 50, 60}};
    const std::string path = test_path("array_base");
    write_array_segment(path, _meta, make_array_block(rows, /*base=*/100000));

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));
    EXPECT_EQ(opened.reader->point_count(), 6U);
    EXPECT_EQ(opened.reader->doc_count(), 3U);

    for (const auto& [value, row] : std::vector<std::pair<int64_t, uint32_t>> {
                 {10, 0}, {20, 0}, {30, 1}, {40, 2}, {50, 2}, {60, 2}}) {
        SCOPED_TRACE("value " + std::to_string(value));
        const std::string encoded = encode(value);
        roaring::Roaring hits;
        assert_ok(opened.reader->range(slice_of(encoded), true, slice_of(encoded), true, &hits));
        roaring::Roaring expected;
        expected.add(row);
        EXPECT_TRUE(hits == expected);
    }
}

// The caller selects the block's item pointer and null flags using the
// index of the batch's first element. The elements before it, and their nested
// null flags, belong to earlier batches.
TEST_F(SniiBkdAdapterTest, ArrayBatchStartsAtFirstItem) {
    ArrayBlock block = make_array_block({{10, 20}, {30}}, /*base=*/0);
    block.elements.insert(block.elements.begin(), {1, 2, 3});
    block.element_nulls = {1, 0, 0, 0, 1, 0}; // the batch's own rows: [10, NULL], [30]
    block.first_item = 3;
    const std::string path = test_path("array_first_item");
    write_array_segment(path, _meta, block);

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));
    EXPECT_EQ(opened.reader->point_count(), 2U);
    EXPECT_EQ(opened.reader->doc_count(), 2U);
    for (const auto& [value, row] : std::vector<std::pair<int64_t, uint32_t>> {{10, 0}, {30, 1}}) {
        SCOPED_TRACE("value " + std::to_string(value));
        const std::string encoded = encode(value);
        roaring::Roaring hits;
        assert_ok(opened.reader->range(slice_of(encoded), true, slice_of(encoded), true, &hits));
        roaring::Roaring expected;
        expected.add(row);
        EXPECT_TRUE(hits == expected);
    }
    for (const int64_t absent : {1, 2, 3, 20}) {
        const std::string encoded = encode(absent);
        roaring::Roaring hits;
        assert_ok(opened.reader->range(slice_of(encoded), true, slice_of(encoded), true, &hits));
        EXPECT_TRUE(hits.isEmpty()) << "value " << absent << " is not in the batch";
    }
}

// An EMPTY array is not NULL. It owns no point -- there is nothing to compare --
// but marking it NULL would make `col IS NULL` true for a row that holds [].
TEST_F(SniiBkdAdapterTest, EmptyArrayOwnsNoPointAndIsNotNull) {
    const std::vector<std::vector<int64_t>> rows = {{10}, {}, {20, 30}};
    const std::string path = test_path("array_empty");
    write_array_segment(path, _meta, make_array_block(rows, /*base=*/0));

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));
    EXPECT_EQ(opened.reader->point_count(), 3U);
    // Rows owning at least one point: rows 0 and 2.
    EXPECT_EQ(opened.reader->doc_count(), 2U);
    EXPECT_TRUE(decode_null_bitmap(opened.null_bitmap_bytes).isEmpty())
            << "an empty array was recorded as NULL; [] is not NULL";
}

// A nested null is skipped as an element, and does not make its ROW null
// either -- [NULL, 7] is a non-null array that happens to contain a null.
TEST_F(SniiBkdAdapterTest, NestedNullsAreSkippedWithoutNullingTheRow) {
    // Row 2 is [NULL, NULL] -- every element null. It produces no point and is
    // STILL not a null array; a version that only tracked "did this row produce
    // a value" gets rows 0 and 1 right and this one wrong.
    ArrayBlock block = make_array_block({{5, 6}, {7, 8}, {9, 11}}, /*base=*/0);
    block.element_nulls = {0, 1, 1, 0, 1, 1}; // [5, NULL], [NULL, 8], [NULL, NULL]
    const std::string path = test_path("array_nested_null");
    write_array_segment(path, _meta, block);

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));
    EXPECT_EQ(opened.reader->point_count(), 2U);
    EXPECT_EQ(opened.reader->doc_count(), 2U);
    EXPECT_TRUE(decode_null_bitmap(opened.null_bitmap_bytes).isEmpty())
            << "a nested NULL nulled its whole row";

    // 6 and 7 were the nulled elements and must be absent.
    for (const int64_t absent : {6, 7, 9, 11}) {
        const std::string encoded = encode(absent);
        roaring::Roaring hits;
        assert_ok(opened.reader->range(slice_of(encoded), true, slice_of(encoded), true, &hits));
        EXPECT_TRUE(hits.isEmpty()) << "value " << absent << " was indexed despite being NULL";
    }
}

// add_array_nulls covers the SAME rows add_array_values just walked, so it must
// record them without advancing the row id again.
TEST_F(SniiBkdAdapterTest, ArrayLevelNullsAreRecordedWithoutAdvancingTheRowId) {
    ArrayBlock block = make_array_block({{1}, {2}, {3}}, /*base=*/0);
    block.row_nulls = {0, 1, 0}; // row 1's ARRAY is NULL
    const std::string path = test_path("array_row_null");
    write_array_segment(path, _meta, block);

    OpenedIndex opened;
    ASSERT_NO_FATAL_FAILURE(open_index(path, &opened));
    roaring::Roaring expected;
    expected.add(1);
    EXPECT_TRUE(decode_null_bitmap(opened.null_bitmap_bytes) == expected);

    // Row 2 still holds 3: a null map that advanced the row id would have
    // shifted every later row by one.
    const std::string three = encode(3);
    roaring::Roaring hits;
    assert_ok(opened.reader->range(slice_of(three), true, slice_of(three), true, &hits));
    roaring::Roaring row2;
    row2.add(2);
    EXPECT_TRUE(hits == row2);
}

} // namespace
} // namespace doris::segment_v2
