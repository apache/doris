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

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "cpp/sync_point.h"
#include "io/fs/local_file_system.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "storage/index/index_file_reader.h"
#include "storage/index/index_file_writer.h"
#include "storage/index/index_query_context.h"
#include "storage/index/index_writer.h"
#include "storage/index/inverted/common/inverted_index_cache.h"
#include "storage/index/inverted/common/inverted_index_desc.h"
#include "storage/index/inverted/snii/bkd/bkd_format.h"
#include "storage/index/inverted/snii/bkd/bkd_reader.h"
#include "storage/index/inverted/snii/bkd/bkd_types.h"
#include "storage/index/inverted/snii/format/metadata_directory.h"
#include "storage/index/inverted/snii/format/null_bitmap.h"
#include "storage/index/inverted/snii/io/local_file.h"
#include "storage/index/inverted/snii/reader/snii_segment_reader.h"
#include "storage/index/inverted/snii/snii_bkd_index_reader.h"
#include "storage/index/inverted/snii/snii_bkd_index_writer.h"
#include "storage/index/inverted/snii/staged_file_probe.h"
#include "storage/index/inverted/snii/writer/snii_build_memory_tracker.h"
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
constexpr FieldType kFieldType = FieldType::OLAP_FIELD_TYPE_BIGINT;
constexpr const char* kTestDir = "./ut_dir/snii_bkd_adapter_test";

void assert_ok(const Status& status) {
    ASSERT_TRUE(status.ok()) << status.to_string();
}

void init_bkd_index_meta(TabletIndex* meta) {
    TabletIndexPB pb;
    pb.set_index_type(IndexType::INVERTED);
    pb.set_index_id(kIndexId);
    pb.set_index_name("bkd_idx");
    pb.add_col_unique_id(0);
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

// Drives the adapter exactly the way the segment writer does: consecutive
// non-null rows arrive as ONE add_values call over a contiguous CppType array,
// and each NULL run as one add_nulls.
void write_segment(const std::string& prefix, const TabletIndex& meta,
                   const std::vector<Row>& rows) {
    io::FileWriterPtr file_writer;
    assert_ok(io::global_local_filesystem()->create_file(
            InvertedIndexDescriptor::get_index_file_path_v2(prefix), &file_writer));
    IndexFileWriter index_file_writer(io::global_local_filesystem(), prefix, "test_rowset",
                                      /*seg_id=*/0, InvertedIndexStorageFormatPB::SNII,
                                      std::move(file_writer), /*can_use_ram_dir=*/true,
                                      /*tablet_id=*/301);

    SniiBkdIndexColumnWriter writer(&index_file_writer, &meta, kFieldType);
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
            assert_ok(writer.add_values(reinterpret_cast<const uint8_t*>(run.data()), run.size()));
        }
        i = j;
    }
    assert_ok(writer.finish());
    assert_ok(index_file_writer.begin_close());
    assert_ok(index_file_writer.finish_close());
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
    assert_ok(BkdReader::open(out->file.get(), sections, std::numeric_limits<uint32_t>::max(),
                              &out->reader));
    if (nulls != nullptr && nulls->length > 0) {
        assert_ok(out->file->read_at(nulls->offset, nulls->length, &out->null_bitmap_bytes));
    }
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

// A query context with the searcher cache DISABLED, so each test opens its own
// reader and cannot pass or fail because of another test's cache entry.
class QueryContextFixture {
public:
    explicit QueryContextFixture(bool searcher_cache = false) {
        TQueryOptions query_options;
        query_options.enable_inverted_index_searcher_cache = searcher_cache;
        _runtime_state.set_query_options(query_options);
        _context->io_ctx = &_io_ctx;
        _context->stats = &_stats;
        _context->runtime_state = &_runtime_state;
    }
    const IndexQueryContextPtr& context() { return _context; }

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
    const std::string path = test_path("read_type");
    const std::vector<Row> rows = sample_rows(100, 10);
    write_segment(path, _meta, rows);
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    EXPECT_EQ(reader->type(), InvertedIndexReaderType::BKD);
}

// A query that finds the index damaged must fail with INVERTED_INDEX_FILE_CORRUPTED, which makes the
// segment iterator evaluate the predicate row by row, and must leave no answer in the query cache.

// What one predicate returned, and whether the query cache now holds it.
struct QueryOutcome {
    Status status;
    roaring::Roaring rows;
    bool cached = false;
};

QueryOutcome query_snii_bkd(const std::shared_ptr<SniiBkdIndexReader>& reader,
                            InvertedIndexQueryType type, int64_t value,
                            bool searcher_cache = false) {
    QueryContextFixture fixture(searcher_cache);
    auto bitmap = std::make_shared<roaring::Roaring>();
    QueryOutcome outcome;
    outcome.status = reader->query(fixture.context(), "c1", int64_field(value), type, bitmap);
    outcome.rows = *bitmap;
    // The key SniiBkdIndexReader::query caches under.
    const InvertedIndexQueryCache::CacheKey key {
            reader->get_index_file_reader()->get_index_file_cache_key(&reader->get_index_meta()),
            "c1", type, encode(value)};
    InvertedIndexQueryCacheHandle handle;
    outcome.cached = InvertedIndexQueryCache::instance()->lookup(key, &handle);
    return outcome;
}

// The status falls back to row-by-row evaluation, names the index file, and nothing was cached.
void expect_corrupted(const QueryOutcome& outcome, const std::string& path) {
    const std::string message = outcome.status.to_string();
    EXPECT_TRUE(outcome.status.is<ErrorCode::INVERTED_INDEX_FILE_CORRUPTED>()) << message;
    EXPECT_NE(message.find(InvertedIndexDescriptor::get_index_file_path_v2(path)),
              std::string::npos)
            << message;
    EXPECT_FALSE(outcome.cached);
}

// 40 rows that hold 0, 2, ..., 78.
std::vector<Row> even_rows() {
    std::vector<Row> rows;
    for (int64_t i = 0; i < 40; ++i) {
        rows.push_back(Row {.is_null = false, .value = 2 * i});
    }
    return rows;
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

// The extent of bkd_data in a sealed index file.
void find_bkd_data(const std::string& prefix, NamedBlobFileRef* out) {
    ::doris::snii::io::LocalFileReader file;
    assert_ok(file.open(InvertedIndexDescriptor::get_index_file_path_v2(prefix)));
    ::doris::snii::reader::SniiSegmentReader segment;
    assert_ok(::doris::snii::reader::SniiSegmentReader::open(&file, &segment));
    const LogicalIndexMetadataRef* entry = nullptr;
    assert_ok(segment.blob_entry(static_cast<uint64_t>(kIndexId), "", &entry));
    ASSERT_NE(entry, nullptr);
    for (const NamedBlobFileRef& blob : entry->files) {
        if (blob.name == "bkd_data") {
            *out = blob;
            return;
        }
    }
    FAIL() << "the index has no bkd_data";
}

// Counts the reads that cover all of one bkd_data while it is alive. In an index of several leaves
// only the checksum check makes such a read for an `=` predicate.
class WholeDataReads {
public:
    explicit WholeDataReads(const NamedBlobFileRef& data) {
        _sync_point->enable_processing();
        _sync_point->set_call_back(
                "DorisSniiFileReader::_read_at",
                [this, offset = data.offset, length = data.length](auto&& args) {
                    if (try_any_cast<uint64_t>(args[0]) != offset ||
                        try_any_cast<size_t>(args[1]) != length) {
                        return;
                    }
                    std::unique_lock lock(_mutex);
                    ++_count;
                    _more.notify_all();
                    if (expect_no_second) {
                        _more.wait_for(lock, std::chrono::milliseconds(200),
                                       [this] { return _count > 1; });
                    }
                    if (fail) {
                        try_any_cast_ret<Status>(args)->second = true;
                    }
                },
                &_guard);
    }
    ~WholeDataReads() {
        if (!_was_enabled) {
            _sync_point->disable_processing();
        }
    }

    int count() {
        std::lock_guard lock(_mutex);
        return _count;
    }

    // Set these before the reads start.
    // Fails each read.
    bool fail = false;
    // Holds the first read open for a while, so a concurrent second one has time to start.
    bool expect_no_second = false;

private:
    SyncPoint* const _sync_point = SyncPoint::get_instance();
    // Read before the constructor turns processing on.
    const bool _was_enabled = _sync_point->get_enable();
    std::mutex _mutex;
    std::condition_variable _more;
    int _count = 0;
    SyncPoint::CallbackGuard _guard;
};

// bkd_data has no checksum of its own, and most flips in it still decode, so its crc32c in the
// container directory is what has to catch them.
TEST_F(SniiBkdAdapterTest, DamagedBkdDataFailsTheQuery) {
    const std::vector<Row> rows = even_rows();
    const std::string pristine = test_path("crc_pristine");
    write_segment(pristine, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(find_bkd_data(pristine, &data));
    ASSERT_GT(data.length, 0U);
    std::vector<uint8_t> image;
    ASSERT_NO_FATAL_FAILURE(read_index_bytes(pristine, &image));

    const auto query = [&](const std::string& path) {
        return query_snii_bkd(
                SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size()),
                InvertedIndexQueryType::GREATER_EQUAL_QUERY, 0);
    };
    const QueryOutcome intact = query(pristine);
    assert_ok(intact.status);
    EXPECT_EQ(intact.rows.cardinality(), rows.size());
    ASSERT_TRUE(intact.cached);

    uint64_t answered_unchecked = 0;
    for (uint64_t i = 0; i < data.length; ++i) {
        SCOPED_TRACE("byte " + std::to_string(i));
        std::vector<uint8_t> damaged = image;
        damaged[data.offset + i] ^= 0x01;
        const std::string path = test_path("crc_flip_" + std::to_string(i));
        ASSERT_NO_FATAL_FAILURE(write_index_bytes(path, damaged));
        // A bkd_data of exactly the limit is checked.
        test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                         static_cast<int64_t>(data.length));
        expect_corrupted(query(path), path);
        // Above the limit it is not, and some flips are answered.
        test::set_config(config::snii_bkd_data_crc_check_max_bytes,
                         static_cast<int64_t>(data.length) - 1);
        answered_unchecked += query(path).status.ok() ? 1 : 0;
    }
    EXPECT_GT(answered_unchecked, 0U);
}

// Only query() pays for the check, and only until it passed once. The searcher cache is off, so
// every call opens the index again.
TEST_F(SniiBkdAdapterTest, BkdDataIsCheckedOnceByTheFirstQuery) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_once");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(find_bkd_data(path, &data));
    const auto type = InvertedIndexQueryType::EQUAL_QUERY;

    WholeDataReads checks(data);
    QueryContextFixture fixture;
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    size_t estimate = 0;
    assert_ok(reader->try_query(fixture.context(), "c1", int64_field(17), type, &estimate));
    InvertedIndexQueryCacheHandle nulls;
    assert_ok(reader->read_null_bitmap(fixture.context(), &nulls));
    EXPECT_EQ(checks.count(), 0);

    assert_ok(query_snii_bkd(reader, type, 17).status);
    EXPECT_EQ(checks.count(), 1);
    assert_ok(query_snii_bkd(reader, type, 18).status);
    EXPECT_EQ(checks.count(), 1);

    // A new reader has not checked bkd_data yet, but the query cache already holds this answer.
    auto reopened = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());
    assert_ok(query_snii_bkd(reopened, type, 17).status);
    EXPECT_EQ(checks.count(), 1);
}

// Each query on a column added after the segment was written gets a new index reader. The check
// that passed for the cached searcher must hold for it too.
TEST_F(SniiBkdAdapterTest, NewReaderDoesNotRepeatTheCheckOfACachedSearcher) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_cached_searcher");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(find_bkd_data(path, &data));

    std::unique_ptr<InvertedIndexSearcherCache> cache(
            InvertedIndexSearcherCache::create_global_instance(1024 * 1024, 1));
    auto* const previous = ExecEnv::GetInstance()->get_inverted_index_searcher_cache();
    ExecEnv::GetInstance()->set_inverted_index_searcher_cache(cache.get());
    Defer restore {[&] { ExecEnv::GetInstance()->set_inverted_index_searcher_cache(previous); }};

    WholeDataReads checks(data);
    for (const int64_t value : {17, 18}) {
        const QueryOutcome outcome = query_snii_bkd(
                SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size()),
                InvertedIndexQueryType::EQUAL_QUERY, value, /*searcher_cache=*/true);
        assert_ok(outcome.status);
        EXPECT_TRUE(outcome.rows == brute_force(rows, value, value));
    }
    EXPECT_EQ(checks.count(), 1);
}

TEST_F(SniiBkdAdapterTest, ConcurrentFirstQueriesCheckBkdDataOnce) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_concurrent");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(find_bkd_data(path, &data));
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());

    WholeDataReads checks(data);
    checks.expect_no_second = true;
    constexpr int kQueries = 4;
    std::vector<QueryOutcome> outcomes(kQueries);
    std::vector<std::thread> threads;
    for (int i = 0; i < kQueries; ++i) {
        threads.emplace_back([&, i] {
            SCOPED_INIT_THREAD_CONTEXT();
            outcomes[i] = query_snii_bkd(reader, InvertedIndexQueryType::EQUAL_QUERY, i);
        });
    }
    for (std::thread& thread : threads) {
        thread.join();
    }
    for (int i = 0; i < kQueries; ++i) {
        assert_ok(outcomes[i].status);
        EXPECT_TRUE(outcomes[i].rows == brute_force(rows, i, i)) << "value " << i;
    }
    EXPECT_EQ(checks.count(), 1);
}

// The check reads bytes the query may not need, so a failed read must not fail the scan. Only a
// pass is remembered, so the next query checks again.
TEST_F(SniiBkdAdapterTest, UnreadableBkdDataFailsTheQueryAndIsCheckedAgain) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_unreadable");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(find_bkd_data(path, &data));
    auto reader = SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size());

    WholeDataReads checks(data);
    checks.fail = true;
    const auto type = InvertedIndexQueryType::EQUAL_QUERY;
    const QueryOutcome failed = query_snii_bkd(reader, type, 17);
    expect_corrupted(failed, path);
    EXPECT_NE(failed.status.to_string().find("injected SNII read failure"), std::string::npos)
            << failed.status.to_string();

    checks.fail = false;
    const QueryOutcome answered = query_snii_bkd(reader, type, 17);
    assert_ok(answered.status);
    EXPECT_TRUE(answered.rows == brute_force(rows, 17, 17));
    EXPECT_EQ(checks.count(), 2);
}

// Checking a remote file would download all of bkd_data.
TEST_F(SniiBkdAdapterTest, RemoteBkdDataIsNotChecked) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("crc_remote");
    write_segment(path, _meta, rows);
    NamedBlobFileRef data;
    ASSERT_NO_FATAL_FAILURE(find_bkd_data(path, &data));
    // A local file system that says it is object storage.
    std::shared_ptr<io::LocalFileSystem> remote_fs(new io::LocalFileSystem());
    remote_fs->_type = io::FileSystemType::OBJECT_STORAGE;
    auto file =
            std::make_shared<IndexFileReader>(remote_fs, path, InvertedIndexStorageFormatPB::SNII);
    assert_ok(file->init());

    WholeDataReads checks(data);
    const QueryOutcome outcome =
            query_snii_bkd(SniiBkdIndexReader::create_shared(&_meta, file, rows.size()),
                           InvertedIndexQueryType::EQUAL_QUERY, 17);
    assert_ok(outcome.status);
    EXPECT_TRUE(outcome.rows == brute_force(rows, 17, 17));
    EXPECT_EQ(checks.count(), 0);
}

// An index whose last doc id is not below the column's row count is damaged.
TEST_F(SniiBkdAdapterTest, DocIdPastTheLastRowFailsTheQuery) {
    const std::vector<Row> rows = even_rows();
    const std::string path = test_path("doc_past_end");
    write_segment(path, _meta, rows);
    const auto type = InvertedIndexQueryType::EQUAL_QUERY;
    const int64_t last_value = rows.back().value;

    expect_corrupted(query_snii_bkd(SniiBkdIndexReader::create_shared(
                                            &_meta, open_file_reader(path), rows.size() - 1),
                                    type, last_value),
                     path);
    const QueryOutcome answered = query_snii_bkd(
            SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size()), type,
            last_value);
    assert_ok(answered.status);
    EXPECT_TRUE(answered.rows == brute_force(rows, last_value, last_value));
}

// A column inside a nested array is indexed by element. With 3000 elements in a segment of 3 rows
// its doc ids go up to 2999, so the bound must be the column's row count, not the segment's.
TEST_F(SniiBkdAdapterTest, ColumnReaderBoundsDocIdsByItsOwnRowCount) {
    const std::vector<Row> rows = sample_rows(3000, 500);
    const std::string path = test_path("column_reader");
    write_segment(path, _meta, rows);

    ColumnReader column_reader;
    column_reader._meta_type = column_reader._type = kFieldType;
    column_reader._num_rows = rows.size();
    std::unique_ptr<IndexIterator> iterator;
    assert_ok(column_reader.new_index_iterator(open_file_reader(path), &_meta, "column_reader",
                                               /*segment_id=*/0, /*rows_of_segment=*/3, &iterator));
    auto reader = std::dynamic_pointer_cast<SniiBkdIndexReader>(
            column_reader._index_readers.at(_meta.index_id()));
    ASSERT_NE(reader, nullptr);
    const QueryOutcome outcome =
            query_snii_bkd(reader, InvertedIndexQueryType::GREATER_EQUAL_QUERY, 0);
    assert_ok(outcome.status);
    EXPECT_TRUE(outcome.rows == brute_force(rows, 0, std::numeric_limits<int64_t>::max()));
}

// BUILD INDEX can index a column that was added after the segment was written. The segment has no
// pages for it, so a ConstantColumnReader opens the index.
TEST_F(SniiBkdAdapterTest, ConstantColumnReaderQueriesAnIndexOfItsDefault) {
    const std::vector<Row> rows(40, Row {.is_null = false, .value = 7});
    const std::string path = test_path("constant_column_reader");
    write_segment(path, _meta, rows);

    ConstantColumnReader column_reader(int64_field(7), kFieldType, rows.size());
    std::unique_ptr<IndexIterator> iterator;
    assert_ok(column_reader.new_index_iterator(open_file_reader(path), &_meta, "constant_column",
                                               /*segment_id=*/0, rows.size(), &iterator));
    auto reader = std::dynamic_pointer_cast<SniiBkdIndexReader>(
            column_reader._index_readers.at(_meta.index_id()));
    ASSERT_NE(reader, nullptr);
    const QueryOutcome outcome = query_snii_bkd(reader, InvertedIndexQueryType::EQUAL_QUERY, 7);
    assert_ok(outcome.status);
    EXPECT_EQ(outcome.rows.cardinality(), rows.size());
}

// An all-NULL column seals a BKD without leaves and an empty bkd_data.
TEST_F(SniiBkdAdapterTest, ReaderAnswersAnAllNullColumnWithNoRows) {
    const std::vector<Row> rows(500, Row {.is_null = true, .value = 0});
    const std::string path = test_path("read_all_null");
    write_segment(path, _meta, rows);
    const QueryOutcome outcome = query_snii_bkd(
            SniiBkdIndexReader::create_shared(&_meta, open_file_reader(path), rows.size()),
            InvertedIndexQueryType::GREATER_EQUAL_QUERY, 0);
    assert_ok(outcome.status);
    EXPECT_TRUE(outcome.rows.isEmpty());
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
