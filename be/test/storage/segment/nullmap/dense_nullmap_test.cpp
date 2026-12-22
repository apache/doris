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

#include "storage/segment/dense_nullmap.h"

#include <fmt/format.h>
#include <gen_cpp/olap_file.pb.h>
#include <gen_cpp/segment_v2.pb.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/dynamic_message.h>
#include <google/protobuf/message.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <ctime>
#include <iterator>
#include <limits>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/column/column_decimal.h"
#include "core/column/column_dictionary.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/decimal12.h"
#include "core/value/decimalv2_value.h"
#include "core/value/jsonb_value.h"
#include "core/value/vdatetime_value.h"
#include "cpp/sync_point.h"
#include "io/fs/file_reader.h"
#include "io/fs/file_writer.h"
#include "io/fs/local_file_system.h"
#include "runtime/memory/mem_tracker.h"
#include "runtime/thread_context.h"
#include "storage/index/ordinal_page_index.h"
#include "storage/index/zone_map/zone_map_index.h"
#include "storage/iterators.h"
#include "storage/olap_common.h"
#include "storage/segment/bitshuffle_page.h"
#include "storage/segment/column_reader.h"
#include "storage/segment/column_writer.h"
#include "storage/segment/encoding_info.h"
#include "storage/segment/options.h"
#include "storage/segment/page_builder.h"
#include "storage/segment/page_io.h"
#include "storage/segment/parsed_page.h"
#include "storage/tablet/tablet_schema.h"
#include "testutil/datetime_ut_util.h"
#include "testutil/scoped_temp_dir.h"
#include "testutil/test_config.h"
#include "util/bitmap.h"
#include "util/block_compression.h"
#include "util/coding.h"
#include "util/defer_op.h"
#include "util/faststring.h"

namespace doris::segment_v2::dense_nullmap_test {

template <typename T>
using Numbers = ColumnVector<sizeof(T) == 4 ? TYPE_INT : TYPE_BIGINT>;

enum Pattern { VALID, ALL_NULL, LOW, HIGH, RANDOM_HALF, ALTERNATING, LONG_RUN };

std::vector<uint8_t> make_flags(Pattern pattern, size_t n) {
    std::vector<uint8_t> flags(n);
    if (pattern == ALTERNATING) {
        for (size_t i = 1; i < n; i += 2) {
            flags[i] = 1;
        }
    } else {
        const size_t counts[] = {0, n, n / 100, n - n / 100, n / 2, n / 2, n / 2};
        std::fill_n(flags.begin(), counts[pattern], 1);
        if (pattern == LOW || pattern == HIGH || pattern == RANDOM_HALF) {
            std::shuffle(flags.begin(), flags.end(), std::mt19937(94817));
        }
    }
    return flags;
}

template <typename T>
T value(size_t i, bool hashed) {
    const int64_t v =
            hashed ? static_cast<int64_t>((i * 2654435761ULL) % 1000003) : static_cast<int64_t>(i);
    return static_cast<T>((v - 1000) * (sizeof(T) == 4 ? 1 : 1000000000LL));
}

template <typename T>
ColumnNullable::MutablePtr input(const std::vector<uint8_t>& flags, bool hashed) {
    auto values = Numbers<T>::create();
    auto nulls = ColumnUInt8::create();
    // The prefix is not written. A NULL's nested value must never reach the page or indexes.
    values->insert_value(12345);
    nulls->insert_value(0);
    for (size_t i = 0; i < flags.size(); ++i) {
        values->insert_value(flags[i] ? T(987654) : value<T>(i, hashed));
        nulls->insert_value(flags[i]);
    }
    return ColumnNullable::create(std::move(values), std::move(nulls));
}

struct Timer {
    std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
    std::clock_t cpu = std::clock();

    std::string elapsed() const {
        return fmt::format(
                "{},{}",
                std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start)
                        .count(),
                (std::clock() - cpu) * 1000.0 / CLOCKS_PER_SEC);
    }
};

struct ColumnFile {
    test::ScopedTempDirectory dir {"dense_nullmap"};
    ColumnMetaPB meta;
    io::FileReaderSPtr file;
    std::shared_ptr<ColumnReader> reader;
    size_t raw_bytes = 0;
    size_t scratch = 0;
    std::string time;

    static Status append_batches(ColumnWriter& writer, const ColumnNullable& source,
                                 bool benchmark) {
        const size_t block = benchmark ? 4096 : 137;
        for (size_t pos = 1; pos < source.size(); pos += block) {
            size_t rows = std::min(block, source.size() - pos);
            const auto* map = source.get_null_map_data().data() + pos;
            if (!benchmark && std::all_of(map, map + rows, [](uint8_t f) { return f == 1; })) {
                RETURN_IF_ERROR(writer.append_nulls(rows));
            } else if (!benchmark &&
                       std::all_of(map, map + rows, [](uint8_t f) { return f == 0; })) {
                RETURN_IF_ERROR(writer.append(source.get_nested_column(), pos, rows));
            } else {
                RETURN_IF_ERROR(writer.append(source, pos, rows));
            }
            if (!benchmark && pos == 1) {
                RETURN_IF_ERROR(writer.finish_current_page());
            }
        }
        return Status::OK();
    }

    template <typename T>
    Status write(const ColumnNullable& source, bool dense, CompressionTypePB compression,
                 bool indexes, size_t page_bytes, bool benchmark = false) {
        constexpr auto type =
                sizeof(T) == 4 ? FieldType::OLAP_FIELD_TYPE_INT : FieldType::OLAP_FIELD_TYPE_BIGINT;
        meta.set_column_id(0);
        meta.set_unique_id(0);
        meta.set_type(static_cast<int32_t>(type));
        meta.set_length(sizeof(T));
        meta.set_encoding(BIT_SHUFFLE);
        meta.set_compression(compression);
        meta.set_is_nullable(true);
        const auto path = dir.path() / "data";
        io::FileWriterPtr out;
        auto fs = io::global_local_filesystem();
        RETURN_IF_ERROR(fs->create_file(path, &out));
        ColumnWriterOptions options;
        options.enable_dense_nullmap = dense;
        options.meta = &meta;
        options.data_page_size = page_bytes;
        options.need_zone_map = indexes;
        options.need_bloom_filter = indexes;
        TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, type, true);
        std::unique_ptr<ColumnWriter> writer;
        RETURN_IF_ERROR(ColumnWriter::create(options, &column, out.get(), &writer));
        RETURN_IF_ERROR(writer->init());
        RETURN_IF_ERROR(writer->finish_current_page());
        Timer timer;
        RETURN_IF_ERROR(append_batches(*writer, source, benchmark));
        RETURN_IF_ERROR(writer->finish());
        if (dense) {
            scratch = static_cast<ScalarColumnWriter*>(writer.get())->_dense_buffer_size();
        }
        RETURN_IF_ERROR(writer->write_data());
        RETURN_IF_ERROR(writer->write_ordinal_index());
        RETURN_IF_ERROR(writer->write_zone_map());
        RETURN_IF_ERROR(writer->write_bloom_filter_index());
        RETURN_IF_ERROR(out->close());
        time = timer.elapsed();
        raw_bytes = writer->get_raw_data_bytes();
        RETURN_IF_ERROR(fs->open_file(path, &file));
        auto read_meta = meta;
        if (benchmark) {
            // The BE_TEST-only INT zone-map check re-scans the accumulated output on each batch.
            // Keep the real index write, but exclude that check from both timed readers.
            for (int i = 0; i < read_meta.indexes_size(); ++i) {
                if (read_meta.indexes(i).type() == ZONE_MAP_INDEX) {
                    read_meta.mutable_indexes()->DeleteSubrange(i, 1);
                    break;
                }
            }
        }
        return ColumnReader::create(ColumnReaderOptions(), read_meta, source.size() - 1, file,
                                    &reader);
    }
};

struct Layout {
    size_t values = 0, flags = 0, physical = 0, pages = 0, compressed_pages = 0;
    size_t dense_pages = 0, compact_pages = 0;
    std::vector<bool> page_is_dense;
    std::vector<size_t> page_rows;
    std::vector<uint8_t> row_is_dense;

    bool saw_raw = false;
    bool saw_lz4 = false;

    void measure(const ColumnFile& col, const std::vector<uint8_t>& expected) {
        OlapReaderStatistics stats;
        OrdinalIndexReader* index = nullptr;
        ASSERT_TRUE(col.reader->get_ordinal_index_reader(index, &stats).ok());
        PageReadOptions opts(io::IOContext {});
        opts.stats = &stats;
        opts.file_reader = col.file.get();
        opts.type = DATA_PAGE;
        opts.pre_decode = false;
        opts.encoding_info = col.reader->encoding_info();
        opts.allow_dense_nulls = col.reader->can_read_dense_nulls();
        ASSERT_TRUE(get_block_compression_codec(col.meta.compression(), &opts.codec).ok());
        size_t pos = 0;
        for (auto it = index->begin(); it.valid(); it.next()) {
            PageHandle handle;
            Slice body;
            PageFooterPB footer;
            opts.page_pointer = it.page();
            ASSERT_TRUE(PageIO::read_and_decompress_page(opts, &handle, &body, &footer).ok());
            const auto& page = footer.data_page_footer();
            ASSERT_EQ(page.first_ordinal(), pos);
            ASSERT_GT(page.num_values(), 0);
            ASSERT_LE(pos + page.num_values(), expected.size());
            ASSERT_EQ(footer.uncompressed_size(), body.size);
            size_t total = body.size + footer.ByteSizeLong() + 8;
            if (col.meta.compression() == NO_COMPRESSION) {
                ASSERT_EQ(it.page().size, total);
            }
            compressed_pages += it.page().size < total;
            const size_t m = page.nullmap_size();
            ASSERT_LE(m, body.size);
            const size_t rows = page.num_values();
            const bool is_bitshuffle = col.reader->encoding_info()->encoding() == BIT_SHUFFLE;
            size_t slots = 0;
            if (is_bitshuffle) {
                ASSERT_GE(body.size - m, BITSHUFFLE_PAGE_HEADER_SIZE);
                slots = decode_fixed32_le(reinterpret_cast<const uint8_t*>(body.data));
            }
            const size_t valid =
                    std::count(expected.begin() + pos, expected.begin() + pos + rows, 0);
            ASSERT_EQ(m == 0, valid == rows);
            const bool is_dense_page = page.is_dense_null();
            page_is_dense.push_back(is_dense_page);
            page_rows.push_back(rows);
            row_is_dense.insert(row_is_dense.end(), rows, is_dense_page ? 1 : 0);
            if (is_dense_page) {
                ++dense_pages;
                if (is_bitshuffle) {
                    ASSERT_EQ(slots, rows);
                }
                const size_t packed = BitmapSize(rows);
                ASSERT_LE(m, packed);
                if (m > 0) {
                    Slice map(body.data + body.size - m, m);
                    OwnedSlice buffer;
                    if (m < packed) {
                        saw_lz4 = true;
                        BlockCompressionCodec* codec = nullptr;
                        ASSERT_TRUE(get_block_compression_codec(LZ4, &codec).ok());
                        buffer = OwnedSlice(packed);
                        auto decoded = buffer.slice();
                        ASSERT_TRUE(codec->decompress(map, &decoded).ok());
                        ASSERT_EQ(decoded.size, packed);
                        map = decoded;
                    } else {
                        saw_raw = true;
                        ASSERT_EQ(m, packed);
                    }
                    if (rows % 8 != 0) {
                        const auto tail_mask = static_cast<uint8_t>(~((1U << (rows % 8)) - 1U));
                        ASSERT_EQ(static_cast<uint8_t>(map.data[packed - 1]) & tail_mask, 0U);
                    }
                    for (size_t i = 0; i < rows; ++i) {
                        const bool bit =
                                ((static_cast<uint8_t>(map.data[i >> 3]) >> (i & 7)) & 1U) != 0;
                        ASSERT_EQ(bit, expected[pos + i] != 0) << pos + i;
                    }
                }
            } else {
                ++compact_pages;
                if (is_bitshuffle) {
                    ASSERT_EQ(slots, valid);
                }
            }
            flags += m;
            values += body.size - m;
            physical += it.page().size;
            ++pages;
            pos += page.num_values();
        }
        ASSERT_EQ(pos, expected.size());
    }
};

DORIS_TEST_SUITE_CONFIG(DenseNullMapTest) {
    config::disable_storage_page_cache = false;
    config::zone_map_row_num_threshold = 0;
}

template <typename T>
void check_rows(const IColumn& output, const std::vector<uint8_t>& flags,
                const std::vector<rowid_t>& ids, bool null_only,
                const std::vector<uint8_t>& row_is_dense) {
    const auto& nullable = assert_cast<const ColumnNullable&>(output);
    const auto& values = assert_cast<const Numbers<T>&>(nullable.get_nested_column()).get_data();
    ASSERT_EQ(values.size(), ids.size());
    ASSERT_EQ(nullable.get_null_map_data().size(), ids.size());
    for (size_t i = 0; i < ids.size(); ++i) {
        const auto id = ids[i];
        ASSERT_EQ(nullable.get_null_map_data()[i], flags[id] != 0) << id;
        const bool dense = !row_is_dense.empty() && row_is_dense[id] != 0;
        if (!flags[id] || dense || null_only) {
            ASSERT_EQ(values[i], (flags[id] || null_only) ? 0 : value<T>(id, false)) << id;
        }
    }
}

template <typename T>
void check_rows(const IColumn& output, const std::vector<uint8_t>& flags,
                const std::vector<rowid_t>& ids, bool null_only, bool all_dense) {
    std::vector<uint8_t> row_is_dense(all_dense ? flags.size() : 0, 1);
    ASSERT_NO_FATAL_FAILURE(check_rows<T>(output, flags, ids, null_only, row_is_dense));
}

template <typename T>
void check_reads(const ColumnFile& col, const std::vector<uint8_t>& flags,
                 const std::vector<uint8_t>& row_is_dense, bool cached) {
    OlapReaderStatistics stats;
    ColumnIteratorOptions opts;
    opts.file_reader = col.file.get();
    opts.stats = &stats;
    opts.use_page_cache = cached;
    for (bool null_only : {false, true}) {
        FileColumnIterator it(col.reader);
        ASSERT_TRUE(it.init(opts).ok());
        if (null_only) {
            it._meta_read_mode = ColumnIterator::MetaReadMode::NULL_MAP_ONLY;
        }
        MutableColumnPtr dst = ColumnNullable::create(Numbers<T>::create(), ColumnUInt8::create());
        std::vector<rowid_t> ids;
        // Append into the same output across calls and page transitions.
        ASSERT_TRUE(it.seek_to_ordinal(0).ok());
        for (size_t pos = 0; pos < flags.size();) {
            const size_t request = pos == 0 ? 1 : 173;
            size_t n = std::min(request, flags.size() - pos);
            const size_t wanted = n;
            bool has_null = true;
            ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
            ASSERT_EQ(n, wanted);
            ASSERT_EQ(has_null, std::count(flags.begin() + pos, flags.begin() + pos + n, 0) != n);
            for (size_t i = 0; i < n; ++i) {
                ids.push_back(static_cast<rowid_t>(pos + i));
            }
            pos += n;
            ASSERT_EQ(it.get_current_ordinal(), pos);
        }
        size_t n = 1;
        bool has_null = true;
        ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
        ASSERT_EQ(n, 0);
        ASSERT_NO_FATAL_FAILURE(check_rows<T>(*dst, flags, ids, null_only, row_is_dense));

        // Rewind from EOS and gather across page tails, skipping entire pages.
        std::vector<rowid_t> sparse;
        for (rowid_t cand : {0, 3, 126, 127, 128, 136, 511, 1024, 2047, 2050}) {
            if (cand + 1 < flags.size()) {
                sparse.push_back(cand);
            }
        }
        ASSERT_FALSE(sparse.empty());
        ASSERT_TRUE(it.read_by_rowids(sparse.data(), 0, dst).ok());
        ASSERT_TRUE(it.read_by_rowids(sparse.data(), sparse.size(), dst).ok());
        ids.insert(ids.end(), sparse.begin(), sparse.end());
        ASSERT_NO_FATAL_FAILURE(check_rows<T>(*dst, flags, ids, null_only, row_is_dense));
        if (!row_is_dense.empty() && row_is_dense[sparse.back()] != 0) {
            ASSERT_TRUE(it.get_current_page()->dense_nulls);
            ASSERT_EQ(it.get_current_ordinal(), sparse.back() + 1);
            n = 1;
            ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
            ASSERT_EQ(n, 1);
            ids.push_back(sparse.back() + 1);
            ASSERT_NO_FATAL_FAILURE(check_rows<T>(*dst, flags, ids, null_only, row_is_dense));
        }
        const rowid_t last = static_cast<rowid_t>(flags.size() - 1);
        for (rowid_t start : {last, rowid_t(128), rowid_t(0), rowid_t(511), rowid_t(1)}) {
            if (start >= flags.size()) {
                continue;
            }
            ASSERT_TRUE(it.seek_to_ordinal(start).ok());
            dst->clear();
            n = 1;
            ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
            ASSERT_EQ(n, 1);
            ASSERT_EQ(has_null, flags[start] != 0);
            ASSERT_NO_FATAL_FAILURE(check_rows<T>(*dst, flags, {start}, null_only, row_is_dense));
        }
    }
    ASSERT_EQ(stats.cached_pages_num > 0, cached);
}

template <typename T>
void round_trip() {
    constexpr size_t rows = 2100;
    for (auto pattern : {VALID, ALL_NULL, LOW, HIGH, RANDOM_HALF, ALTERNATING, LONG_RUN}) {
        auto flags = make_flags(pattern, rows);
        auto source = input<T>(flags, false);
        for (auto compression : {NO_COMPRESSION, LZ4F}) {
            for (bool dense : {false, true}) {
                SCOPED_TRACE(fmt::format("width={} pattern={} codec={} dense={}", sizeof(T),
                                         int(pattern), int(compression), int(dense)));
                ColumnFile col;
                auto st = col.write<T>(*source, dense, compression, true, 128 * sizeof(T));
                ASSERT_TRUE(st.ok()) << st;
                const size_t valid = std::count(flags.begin(), flags.end(), 0);
                EXPECT_EQ(col.raw_bytes, valid * sizeof(T));
                Layout layout;
                ASSERT_NO_FATAL_FAILURE(layout.measure(col, flags));
                if (dense) {
                    if (pattern == ALL_NULL) {
                        // Page 0 (128 NULLs) is dense -> triggers compact fallback for page 1
                        // (9 rows at forced flush) and page 2 (remaining 1963 NULLs in 1 page).
                        EXPECT_EQ(layout.dense_pages, 1);
                        EXPECT_EQ(layout.compact_pages, 2);
                        EXPECT_EQ(layout.pages, 3);
                        EXPECT_TRUE(layout.saw_lz4);
                    } else if (pattern == HIGH) {
                        EXPECT_EQ(layout.dense_pages, 1);
                        EXPECT_GE(layout.compact_pages, 2);
                        EXPECT_LE(layout.pages, 4);
                    } else if (pattern == ALTERNATING) {
                        EXPECT_EQ(layout.compact_pages, 0);
                        EXPECT_EQ(layout.dense_pages, layout.pages);
                        EXPECT_TRUE(layout.saw_raw);
                        EXPECT_TRUE(layout.saw_lz4);
                        // First append flushes 128+9 rows; remaining pages have at most 128 slots.
                        EXPECT_EQ(layout.pages, 2 + (rows - 137 + 127) / 128);
                    } else if (pattern == RANDOM_HALF) {
                        EXPECT_EQ(layout.compact_pages, 0);
                        EXPECT_EQ(layout.dense_pages, layout.pages);
                        EXPECT_TRUE(layout.saw_raw);
                    } else if (pattern == LONG_RUN) {
                        // First half triggers compact fallback; second half recovers to dense.
                        EXPECT_GE(layout.compact_pages, 2);
                        EXPECT_GE(layout.dense_pages, 2);
                    }
                } else {
                    EXPECT_EQ(layout.dense_pages, 0);
                }
                const auto& nested = assert_cast<const Numbers<T>&>(source->get_nested_column());
                for (size_t i = 0; i < rows; ++i) {
                    ASSERT_EQ(source->get_null_map_data()[i + 1], flags[i]);
                    ASSERT_EQ(nested.get_data()[i + 1], flags[i] ? T(987654) : value<T>(i, false));
                }
                ASSERT_NO_FATAL_FAILURE(check_reads<T>(col, flags, layout.row_is_dense, false));
                ASSERT_NO_FATAL_FAILURE(check_reads<T>(col, flags, layout.row_is_dense, true));
            }
        }
    }
}

TEST(DenseNullMapTest, RoundTripAndLayout) {
    ASSERT_NO_FATAL_FAILURE(round_trip<int32_t>());
    ASSERT_NO_FATAL_FAILURE(round_trip<int64_t>());
}

TEST(DenseNullMapTest, AdaptiveFallbackAndRecovery) {
    constexpr size_t page_rows = 100;
    constexpr size_t page_bytes = page_rows * sizeof(int32_t);

    auto write_single_batch = [&](const std::vector<uint8_t>& flags, bool all_null_api,
                                  ColumnFile* col) {
        col->meta.set_column_id(0);
        col->meta.set_unique_id(0);
        col->meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
        col->meta.set_length(sizeof(int32_t));
        col->meta.set_encoding(BIT_SHUFFLE);
        col->meta.set_compression(NO_COMPRESSION);
        col->meta.set_is_nullable(true);
        const auto path = col->dir.path() / "data";
        io::FileWriterPtr out;
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->create_file(path, &out).ok());
        ColumnWriterOptions options;
        options.enable_dense_nullmap = true;
        options.meta = &col->meta;
        options.data_page_size = page_bytes;
        options.need_zone_map = true;
        options.need_bloom_filter = true;
        TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_INT, true);
        std::unique_ptr<ColumnWriter> writer;
        ASSERT_TRUE(ColumnWriter::create(options, &column, out.get(), &writer).ok());
        ASSERT_TRUE(writer->init().ok());
        if (all_null_api) {
            ASSERT_TRUE(writer->append_nulls(flags.size()).ok());
        } else {
            auto src = input<int32_t>(flags, false);
            ASSERT_TRUE(writer->append(*src, 1, flags.size()).ok());
        }
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(writer->write_zone_map().ok());
        ASSERT_TRUE(writer->write_bloom_filter_index().ok());
        ASSERT_TRUE(out->close().ok());
        col->raw_bytes = writer->get_raw_data_bytes();
        ASSERT_TRUE(fs->open_file(path, &col->file).ok());
        ASSERT_TRUE(ColumnReader::create(ColumnReaderOptions(), col->meta, flags.size(), col->file,
                                         &col->reader)
                            .ok());
    };

    // Exact 80% NULLs (80 / 100) stays dense; never switches to compact.
    {
        std::vector<uint8_t> flags(2 * page_rows, 0);
        for (size_t p = 0; p < 2; ++p) {
            std::fill_n(flags.begin() + p * page_rows, 80, 1);
        }
        ColumnFile col;
        ASSERT_NO_FATAL_FAILURE(write_single_batch(flags, false, &col));
        Layout layout;
        ASSERT_NO_FATAL_FAILURE(layout.measure(col, flags));
        EXPECT_EQ(layout.page_is_dense, (std::vector<bool> {true, true}));
        EXPECT_EQ(layout.page_rows, (std::vector<size_t> {100, 100}));
        ASSERT_NO_FATAL_FAILURE(check_reads<int32_t>(col, flags, layout.row_is_dense, false));
    }

    // Multi-phase transitions in a single append() call:
    //   Page 0: 81/100 NULLs (81.0% > 80%)  -> dense, switches next page to compact
    //   Page 1: 234/334 NULLs (70.06% > 60%) -> compact, stays compact (hysteresis)
    //   Page 2: 151/251 NULLs (60.16% > 60%) -> compact, stays compact (exact >60% boundary)
    //   Page 3: 150/250 NULLs (60.00% <= 60%) -> compact, recovers next page to dense
    //   Page 4: 50/100 NULLs (50.0% <= 80%) -> dense, stays dense
    //   Page 5: 10/20 NULLs (tail page)     -> dense
    {
        std::vector<uint8_t> flags;
        auto push_phase = [&](size_t nulls, size_t valids) {
            // Interleave NULLs and valid values so the compact page fills on the final valid row.
            size_t n_left = nulls;
            size_t v_left = valids;
            while (n_left > 0 || v_left > 0) {
                if (n_left > 0) {
                    flags.push_back(1);
                    --n_left;
                }
                if (v_left > 0 && (v_left > 1 || n_left == 0)) {
                    flags.push_back(0);
                    --v_left;
                }
            }
        };
        push_phase(81, 19);
        push_phase(234, 100);
        push_phase(151, 100);
        push_phase(150, 100);
        push_phase(50, 50);
        push_phase(10, 10);

        ColumnFile col;
        ASSERT_NO_FATAL_FAILURE(write_single_batch(flags, false, &col));
        Layout layout;
        ASSERT_NO_FATAL_FAILURE(layout.measure(col, flags));
        EXPECT_EQ(layout.page_is_dense,
                  (std::vector<bool> {true, false, false, false, true, true}));
        EXPECT_EQ(layout.page_rows, (std::vector<size_t> {100, 334, 251, 250, 100, 20}));
        EXPECT_EQ(col.raw_bytes, (19 + 100 + 100 + 100 + 50 + 10) * sizeof(int32_t));
        ASSERT_NO_FATAL_FAILURE(check_reads<int32_t>(col, flags, layout.row_is_dense, false));
        ASSERT_NO_FATAL_FAILURE(check_reads<int32_t>(col, flags, layout.row_is_dense, true));

        // Verify ZoneMap min/max ignores NULL placeholders across mixed dense/compact pages.
        ASSERT_NE(col.reader->_segment_zone_map, nullptr);
        ZoneMap zone;
        ASSERT_TRUE(
                ZoneMap::from_proto(*col.reader->_segment_zone_map, col.reader->_data_type, zone)
                        .ok());
        EXPECT_TRUE(zone.has_null);
        EXPECT_TRUE(zone.has_not_null);
        int32_t expected_min = std::numeric_limits<int32_t>::max();
        int32_t expected_max = std::numeric_limits<int32_t>::lowest();
        for (size_t i = 0; i < flags.size(); ++i) {
            if (!flags[i]) {
                expected_min = std::min(expected_min, value<int32_t>(i, false));
                expected_max = std::max(expected_max, value<int32_t>(i, false));
            }
        }
        EXPECT_EQ(zone.min_value.get<TYPE_INT>(), expected_min);
        EXPECT_EQ(zone.max_value.get<TYPE_INT>(), expected_max);
    }

    // Single append_nulls() crossing dense -> compact collapses remaining 2400 NULLs to 1 page.
    {
        std::vector<uint8_t> flags(2500, 1);
        ColumnFile col;
        ASSERT_NO_FATAL_FAILURE(write_single_batch(flags, true, &col));
        Layout layout;
        ASSERT_NO_FATAL_FAILURE(layout.measure(col, flags));
        EXPECT_EQ(layout.page_is_dense, (std::vector<bool> {true, false}));
        EXPECT_EQ(layout.page_rows, (std::vector<size_t> {100, 2400}));
        EXPECT_EQ(col.raw_bytes, 0);
        ASSERT_NO_FATAL_FAILURE(check_reads<int32_t>(col, flags, layout.row_is_dense, false));
        ASSERT_NO_FATAL_FAILURE(check_reads<int32_t>(col, flags, layout.row_is_dense, true));
    }

    // Compact page recovery via non-nullable append_data() (all-valid path).
    {
        std::vector<uint8_t> flags(250, 0);
        std::fill_n(flags.begin(), 100, 1); // Page 0: 100 NULLs -> switches to compact
        // Page 1: 100 valid rows via append_data -> compact 0% NULL -> recovers to dense
        for (size_t i = 200; i < 250; i += 2) {
            flags[i] = 1; // Page 2: 50% NULL -> dense
        }
        ColumnFile col;
        col.meta.set_column_id(0);
        col.meta.set_unique_id(0);
        col.meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
        col.meta.set_length(sizeof(int32_t));
        col.meta.set_encoding(BIT_SHUFFLE);
        col.meta.set_compression(NO_COMPRESSION);
        col.meta.set_is_nullable(true);
        const auto path = col.dir.path() / "data";
        io::FileWriterPtr out;
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->create_file(path, &out).ok());
        ColumnWriterOptions options;
        options.enable_dense_nullmap = true;
        options.meta = &col.meta;
        options.data_page_size = page_bytes;
        TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_INT, true);
        std::unique_ptr<ColumnWriter> writer;
        ASSERT_TRUE(ColumnWriter::create(options, &column, out.get(), &writer).ok());
        ASSERT_TRUE(writer->init().ok());
        auto src = input<int32_t>(flags, false);
        ASSERT_TRUE(writer->append_nulls(100).ok());
        ASSERT_TRUE(writer->append(src->get_nested_column(), 101, 100).ok());
        ASSERT_TRUE(writer->append(*src, 201, 50).ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(out->close().ok());
        ASSERT_TRUE(fs->open_file(path, &col.file).ok());
        ASSERT_TRUE(ColumnReader::create(ColumnReaderOptions(), col.meta, flags.size(), col.file,
                                         &col.reader)
                            .ok());
        Layout layout;
        ASSERT_NO_FATAL_FAILURE(layout.measure(col, flags));
        EXPECT_EQ(layout.page_is_dense, (std::vector<bool> {true, false, true}));
        EXPECT_EQ(layout.page_rows, (std::vector<size_t> {100, 100, 50}));
        ASSERT_NO_FATAL_FAILURE(check_reads<int32_t>(col, flags, layout.row_is_dense, false));
    }
}

TEST(DenseNullMapTest, AllValidDensePageSkipsFlagAllocation) {
    constexpr size_t page_rows = 1024;
    ColumnFile col;
    col.meta.set_column_id(0);
    col.meta.set_unique_id(0);
    col.meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
    col.meta.set_length(sizeof(int32_t));
    col.meta.set_encoding(BIT_SHUFFLE);
    col.meta.set_compression(NO_COMPRESSION);
    col.meta.set_is_nullable(true);
    const auto path = col.dir.path() / "data";
    io::FileWriterPtr out;
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->create_file(path, &out).ok());
    ColumnWriterOptions options;
    options.enable_dense_nullmap = true;
    options.meta = &col.meta;
    options.data_page_size = page_rows * sizeof(int32_t);
    TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                        FieldType::OLAP_FIELD_TYPE_INT, true);
    std::unique_ptr<ColumnWriter> base;
    ASSERT_TRUE(ColumnWriter::create(options, &column, out.get(), &base).ok());
    ASSERT_TRUE(base->init().ok());
    auto& writer = static_cast<ScalarColumnWriter&>(*base);

    // Page 0: all valid rows (both nullable column with all-0 nullmap and non-nullable).
    std::vector<uint8_t> flags(page_rows + 16, 0);
    flags[page_rows + 10] = 1; // First NULL lands in Page 1 after 10 valid rows.
    auto src = input<int32_t>(flags, false);
    ASSERT_TRUE(writer.append(*src, 1, 512).ok());
    EXPECT_EQ(writer._dense_buffer_size(), 0);
    ASSERT_TRUE(writer.append(src->get_nested_column(), 513, 512).ok());
    EXPECT_EQ(writer._dense_buffer_size(), 0);

    // Page 1: 10 valid rows keep flags unallocated, then 1 NULL lazily materializes them.
    ASSERT_TRUE(writer.append(*src, page_rows + 1, 10).ok());
    EXPECT_EQ(writer._dense_buffer_size(), 0);
    ASSERT_TRUE(writer.append(*src, page_rows + 11, 6).ok());
    EXPECT_GT(writer._dense_buffer_size(), 0);

    ASSERT_TRUE(writer.finish().ok());
    ASSERT_TRUE(writer.write_data().ok());
    ASSERT_TRUE(writer.write_ordinal_index().ok());
    ASSERT_TRUE(out->close().ok());
    ASSERT_TRUE(fs->open_file(path, &col.file).ok());
    ASSERT_TRUE(ColumnReader::create(ColumnReaderOptions(), col.meta, flags.size(), col.file,
                                     &col.reader)
                        .ok());
    Layout layout;
    ASSERT_NO_FATAL_FAILURE(layout.measure(col, flags));
    EXPECT_EQ(layout.page_is_dense, (std::vector<bool> {true, true}));
    ASSERT_NO_FATAL_FAILURE(check_reads<int32_t>(col, flags, layout.row_is_dense, false));
}

TEST(DenseNullMapTest, SeekBatchGatherAndMetaOnly) {
    // The last gather in the first page leaves the cursor one before its end.
    const std::vector<uint8_t> flags {0, 1, 0, 1, 0, 0, 0, 0, 0, 0};
    ColumnFile col;
    ASSERT_TRUE(col.write<int32_t>(*input<int32_t>(flags, false), /*dense=*/true, NO_COMPRESSION,
                                   true, 5 * sizeof(int32_t))
                        .ok());
    ASSERT_NE(col.reader->_segment_zone_map, nullptr);
    ZoneMap zone;
    ASSERT_TRUE(
            ZoneMap::from_proto(*col.reader->_segment_zone_map, col.reader->_data_type, zone).ok());
    EXPECT_TRUE(zone.has_null);
    EXPECT_TRUE(zone.has_not_null);
    EXPECT_FALSE(zone.pass_all);
    EXPECT_EQ(zone.min_value.get<TYPE_INT>(), -1000);
    EXPECT_EQ(zone.max_value.get<TYPE_INT>(), -991);

    OlapReaderStatistics stats;
    ColumnIteratorOptions options;
    options.file_reader = col.file.get();
    options.stats = &stats;
    for (bool null_only : {false, true}) {
        FileColumnIterator it(col.reader);
        ASSERT_TRUE(it.init(options).ok());
        if (null_only) {
            it._meta_read_mode = ColumnIterator::MetaReadMode::NULL_MAP_ONLY;
        }
        MutableColumnPtr dst = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
        std::vector<rowid_t> ids {0, 3};
        ASSERT_TRUE(it.read_by_rowids(ids.data(), ids.size(), dst).ok());
        ASSERT_EQ(it.get_current_ordinal(), 4);
        ASSERT_EQ(it.get_current_page()->offset_in_page, 4);
        if (!null_only) {
            ASSERT_EQ(it.get_current_page()->data_decoder->current_index(), 4);
        }
        ASSERT_TRUE(it.seek_to_ordinal(4).ok());
        size_t n = 2;
        bool has_null = true;
        ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
        EXPECT_FALSE(has_null);
        ASSERT_NO_FATAL_FAILURE(check_rows<int32_t>(*dst, flags, {0, 3, 4, 5}, null_only, true));
        ASSERT_TRUE(it.seek_to_ordinal(1).ok());
        n = 2;
        ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
        EXPECT_TRUE(has_null);
        ASSERT_NO_FATAL_FAILURE(
                check_rows<int32_t>(*dst, flags, {0, 3, 4, 5, 1, 2}, null_only, true));

        dst->clear();
        ids = {0, 3, 4, 4, 5, 9, 9};
        ASSERT_TRUE(it.read_by_rowids(ids.data(), ids.size(), dst).ok());
        ASSERT_NO_FATAL_FAILURE(check_rows<int32_t>(*dst, flags, ids, null_only, true));
        EXPECT_EQ(it.get_current_ordinal(), flags.size());
    }
    FileColumnIterator it(col.reader);
    ASSERT_TRUE(it.init(options).ok());
    MutableColumnPtr dst = ColumnInt32::create();
    rowid_t good[] = {0, 2, 4};
    ASSERT_TRUE(it.read_by_rowids(good, 3, dst).ok());
    ASSERT_TRUE(it.seek_to_ordinal(0).ok());
    size_t n = 1;
    bool has_null = true;
    ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
    ASSERT_FALSE(has_null);
    ASSERT_FALSE(it.next_batch(&n, dst, &has_null).ok());
    rowid_t bad[] = {0, 1};
    ASSERT_FALSE(it.read_by_rowids(bad, 2, dst).ok());
    ASSERT_EQ(dst->size(), 4);
}

TEST(DenseNullMapTest, SparseNullGatherAccounting) {
    constexpr size_t rows = 4096;
    // Use one uninterrupted write: the normal fixture seals a short first page.
    auto flags = make_flags(ALTERNATING, rows);
    ColumnFile col;
    ASSERT_TRUE(col.write<int64_t>(*input<int64_t>(flags, false), /*dense=*/true, NO_COMPRESSION,
                                   false, rows * sizeof(int64_t),
                                   /*benchmark=*/true)
                        .ok());
    std::vector<rowid_t> ids;
    for (rowid_t id = 0; id < rows; ++id) {
        if (flags[id]) {
            ids.push_back(id);
        }
    }
    ASSERT_EQ(ids.size(), rows / 2);
    OlapReaderStatistics stats;
    ColumnIteratorOptions opts;
    opts.file_reader = col.file.get();
    opts.stats = &stats;
    for (bool null_only : {false, true}) {
        FileColumnIterator it(col.reader);
        ASSERT_TRUE(it.init(opts).ok());
        if (null_only) {
            it._meta_read_mode = ColumnIterator::MetaReadMode::NULL_MAP_ONLY;
        }
        // Load the page and reserve both output columns outside the decoder's scope.
        ASSERT_TRUE(it.seek_to_ordinal(0).ok());
        ASSERT_TRUE(it.get_current_page()->contains(ids.back()));
        MutableColumnPtr dst = ColumnNullable::create(ColumnInt64::create(), ColumnUInt8::create());
        dst->reserve(ids.size());
        auto tracker = std::make_shared<MemTracker>("dense-gather");
        {
            SCOPED_CONSUME_MEM_TRACKER(tracker);
            ASSERT_TRUE(it.read_by_rowids(ids.data(), ids.size(), dst).ok());
            // Both NULL_MAP_ONLY and direct BIGINT gather allocate zero decoder scratch.
            EXPECT_EQ(tracker->consumption(), 0);
            it.get_current_page()->data_decoder.reset();
            EXPECT_EQ(tracker->consumption(), 0);
        }
        ASSERT_NO_FATAL_FAILURE(check_rows<int64_t>(*dst, flags, ids, null_only, true));
    }

    // Direct BitShuffle gather now covers all BitCast/FloatingPoint types (e.g. FLOAT
    // allocates zero decoder scratch), while repacked V1 layouts (e.g. V1 DATE) still
    // allocate their gather scratch through DorisVector, tracked by the caller's MemTracker.
    {
        ColumnFile float_col;
        float_col.meta.set_column_id(0);
        float_col.meta.set_unique_id(0);
        float_col.meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_FLOAT));
        float_col.meta.set_length(sizeof(float));
        float_col.meta.set_encoding(BIT_SHUFFLE);
        float_col.meta.set_compression(NO_COMPRESSION);
        float_col.meta.set_is_nullable(false);
        const auto path = float_col.dir.path() / "float_data";
        io::FileWriterPtr out;
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->create_file(path, &out).ok());
        ColumnWriterOptions wopts;
        wopts.meta = &float_col.meta;
        wopts.data_page_size = rows * sizeof(float);
        TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_FLOAT, false);
        std::unique_ptr<ColumnWriter> writer;
        ASSERT_TRUE(ColumnWriter::create(wopts, &column, out.get(), &writer).ok());
        ASSERT_TRUE(writer->init().ok());
        auto src = ColumnFloat32::create();
        for (size_t i = 0; i < rows; ++i) {
            src->insert_value(static_cast<float>(i));
        }
        ASSERT_TRUE(writer->append(*src, 0, rows).ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(out->close().ok());
        ASSERT_TRUE(fs->open_file(path, &float_col.file).ok());
        ASSERT_TRUE(ColumnReader::create(ColumnReaderOptions(), float_col.meta, rows,
                                         float_col.file, &float_col.reader)
                            .ok());
        OlapReaderStatistics fstats;
        ColumnIteratorOptions fopts;
        fopts.file_reader = float_col.file.get();
        fopts.stats = &fstats;
        FileColumnIterator fit(float_col.reader);
        ASSERT_TRUE(fit.init(fopts).ok());
        ASSERT_TRUE(fit.seek_to_ordinal(0).ok());
        ASSERT_TRUE(fit.get_current_page()->contains(ids.back()));
        MutableColumnPtr fdst = ColumnFloat32::create();
        fdst->reserve(ids.size());
        auto tracker = std::make_shared<MemTracker>("bitshuffle-direct-float-gather");
        {
            SCOPED_CONSUME_MEM_TRACKER(tracker);
            ASSERT_TRUE(fit.read_by_rowids(ids.data(), ids.size(), fdst).ok());
            EXPECT_EQ(tracker->consumption(), 0);
            fit.get_current_page()->data_decoder.reset();
            EXPECT_EQ(tracker->consumption(), 0);
        }
        const auto& out_floats = assert_cast<const ColumnFloat32&>(*fdst).get_data();
        ASSERT_EQ(out_floats.size(), ids.size());
        for (size_t i = 0; i < ids.size(); ++i) {
            EXPECT_EQ(out_floats[i], static_cast<float>(ids[i]));
        }
    }
    {
        ColumnFile date_col;
        date_col.meta.set_column_id(0);
        date_col.meta.set_unique_id(0);
        date_col.meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_DATE));
        date_col.meta.set_length(sizeof(uint24_t));
        date_col.meta.set_encoding(BIT_SHUFFLE);
        date_col.meta.set_compression(NO_COMPRESSION);
        date_col.meta.set_is_nullable(false);
        const auto path = date_col.dir.path() / "date_data";
        io::FileWriterPtr out;
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->create_file(path, &out).ok());
        ColumnWriterOptions wopts;
        wopts.meta = &date_col.meta;
        wopts.data_page_size = rows * sizeof(uint24_t);
        TabletColumn column(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_DATE, false);
        std::unique_ptr<ColumnWriter> writer;
        ASSERT_TRUE(ColumnWriter::create(wopts, &column, out.get(), &writer).ok());
        ASSERT_TRUE(writer->init().ok());
        auto src = ColumnDate::create();
        for (size_t i = 0; i < rows; ++i) {
            src->insert_value(make_date_v1(2020, 1, static_cast<int>(i % 28) + 1));
        }
        ASSERT_TRUE(writer->append(*src, 0, rows).ok());
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(out->close().ok());
        ASSERT_TRUE(fs->open_file(path, &date_col.file).ok());
        ASSERT_TRUE(ColumnReader::create(ColumnReaderOptions(), date_col.meta, rows, date_col.file,
                                         &date_col.reader)
                            .ok());
        OlapReaderStatistics dstats;
        ColumnIteratorOptions dopts;
        dopts.file_reader = date_col.file.get();
        dopts.stats = &dstats;
        FileColumnIterator dit(date_col.reader);
        ASSERT_TRUE(dit.init(dopts).ok());
        ASSERT_TRUE(dit.seek_to_ordinal(0).ok());
        ASSERT_TRUE(dit.get_current_page()->contains(ids.back()));
        MutableColumnPtr ddst = ColumnDate::create();
        ddst->reserve(ids.size());
        auto tracker = std::make_shared<MemTracker>("bitshuffle-fallback-date-gather");
        {
            SCOPED_CONSUME_MEM_TRACKER(tracker);
            ASSERT_TRUE(dit.read_by_rowids(ids.data(), ids.size(), ddst).ok());
            EXPECT_GE(tracker->consumption(), ids.size() * sizeof(uint24_t));
            dit.get_current_page()->data_decoder.reset();
            EXPECT_EQ(tracker->consumption(), 0);
        }
        const auto& out_dates = assert_cast<const ColumnDate&>(*ddst).get_data();
        ASSERT_EQ(out_dates.size(), ids.size());
        for (size_t i = 0; i < ids.size(); ++i) {
            EXPECT_EQ(out_dates[i], src->get_data()[ids[i]]);
        }
    }
}

TEST(DenseNullMapTest, PointReadsKeepCompactPageCache) {
    auto* sync = SyncPoint::get_instance();
    const bool enabled = sync->get_enable();
    sync->enable_processing();
    Defer restore {[&] {
        if (!enabled) {
            sync->disable_processing();
        }
    }};
    int inflations = 0;
    SyncPoint::CallbackGuard guard;
    sync->set_call_back(
            "DenseNullBitmapView::decompress", [&](auto&&) { ++inflations; }, &guard);

    // Raw and LZ4 bit-packed maps stay compact in PageCache (no 1-byte/row expansion).
    // Keep a cache handle live while opening a fresh iterator per key.
    for (size_t rows : {8, 16384}) {
        auto flags = make_flags(ALTERNATING, rows);
        ColumnFile col;
        ASSERT_TRUE(col.write<int32_t>(*input<int32_t>(flags, false), /*dense=*/true,
                                       NO_COMPRESSION, false, 65536, true)
                            .ok());
        OlapReaderStatistics stats;
        ColumnIteratorOptions opts;
        opts.stats = &stats;
        opts.file_reader = col.file.get();
        opts.use_page_cache = true;
        opts.type = DATA_PAGE;
        OrdinalPageIndexIterator pages;
        ASSERT_TRUE(col.reader->seek_at_or_before(0, &pages, opts).ok());
        // Bypass, cold miss, then cache hit. A miss must not inflate once for
        // validation and again while binding the same page to the iterator.
        for (bool cache : {false, true, true}) {
            opts.use_page_cache = cache;
            FileColumnIterator it(col.reader);
            ASSERT_TRUE(it.init(opts).ok());
            inflations = 0;
            ASSERT_TRUE(it.seek_to_ordinal(0).ok());
            EXPECT_EQ(inflations, rows > 8 ? 1 : 0);
            EXPECT_EQ(it.get_current_page()->dense_null_view.bit_at(1), flags[1]);
        }
        PageHandle pin;
        Slice body;
        PageFooterPB footer;
        for (int i = 0; i < 2; ++i) {
            ASSERT_TRUE(
                    col.reader->read_page(opts, pages.page(), &pin, &body, &footer, nullptr).ok());
        }
        const auto encoded = footer.data_page_footer().nullmap_size();
        const size_t packed = BitmapSize(rows);
        ASSERT_GT(encoded, 0);
        ASSERT_EQ((encoded < packed), (rows > 8));
        const size_t value_bytes = BITSHUFFLE_PAGE_HEADER_SIZE + rows * sizeof(int32_t);
        // PageCache stores the exact on-disk bit-packed/LZ4 nullmap (<= 2 KiB), not rows bytes.
        EXPECT_EQ(body.size, value_bytes + encoded);
        for (rowid_t id : {0, 1, 0, 7}) {
            const auto hits = stats.cached_pages_num;
            FileColumnIterator it(col.reader);
            ASSERT_TRUE(it.init(opts).ok());
            MutableColumnPtr dst =
                    ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
            ASSERT_TRUE(it.read_by_rowids(&id, 1, dst).ok());
            ASSERT_EQ(stats.cached_pages_num, hits + 1);
            EXPECT_EQ(it.get_current_page()->null_bitmap.data, body.data + value_bytes);
            ASSERT_NO_FATAL_FAILURE(check_rows<int32_t>(*dst, flags, {id}, false, true));
        }
    }
}

TEST(DenseNullMapTest, PhysicalStreamMetadata) {
    ColumnMetaPB meta;
    meta.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_INT));
    const EncodingInfo* encoding = nullptr;
    EXPECT_FALSE(ColumnReader::resolve_value_encoding(meta, &encoding).ok());
    meta.set_is_nullable(true);
    meta.set_encoding(ADAPTIVE_DENSE_NULLS);
    EXPECT_TRUE(ColumnReader::resolve_value_encoding(meta, &encoding).is<ErrorCode::CORRUPTION>());
    meta.set_value_encoding(BIT_SHUFFLE);
    ASSERT_TRUE(ColumnReader::resolve_value_encoding(meta, &encoding).ok());
    EXPECT_EQ(BIT_SHUFFLE, encoding->encoding());

    // A scalar state has argument metadata but no argument streams. For array_agg
    // on a nullable argument, the same INT is stored alongside an offset stream.
    ColumnMetaPB state;
    state.set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_AGG_STATE));
    state.set_encoding(PLAIN_ENCODING);
    FieldType type;
    ASSERT_TRUE(ColumnReader::resolve_agg_state_type(state, 0, &type).ok());
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_AGG_STATE, type);
    state.set_function_name("avg");
    auto* arg = state.add_children_columns();
    arg->set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_INT));
    arg->set_encoding(BIT_SHUFFLE);
    ColumnReaderOptions opts;
    opts.be_exec_version = 0;
    std::shared_ptr<ColumnReader> reader;
    ASSERT_TRUE(ColumnReader::create(opts, state, 0, nullptr, &reader).ok());
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_AGG_STATE, reader->get_meta_type());
    EXPECT_TRUE(ColumnReader::has_value_stream(reader->get_meta_type()));

    state.set_function_name("array_agg");
    arg->set_is_nullable(true);
    auto* offsets = state.add_children_columns();
    offsets->set_type(static_cast<int>(FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT));
    offsets->set_encoding(BIT_SHUFFLE);
    ASSERT_TRUE(ColumnReader::create(opts, state, 0, nullptr, &reader).ok());
    EXPECT_EQ(FieldType::OLAP_FIELD_TYPE_ARRAY, reader->get_meta_type());
    EXPECT_FALSE(ColumnReader::has_value_stream(reader->get_meta_type()));
}

TEST(DenseNullMapTest, PreFeatureReaderRejectsDenseColumn) {
    // Recreate the pre-feature proto2 reader's view of ColumnMetaPB field 5.
    // Parse actual writer output: passing enum 10 directly to the old resolver
    // would miss proto2's translation of an unknown enum to the field default.
    google::protobuf::FileDescriptorProto schema;
    schema.set_name("legacy_segment.proto");
    schema.set_package("doris.segment_v2");
    auto* encodings = schema.add_enum_type();
    encodings->set_name("EncodingTypePB");
    for (int i = 0; i <= 9; ++i) {
        EncodingTypePB_descriptor()->FindValueByNumber(i)->CopyTo(encodings->add_value());
    }
    auto* column = schema.add_message_type();
    column->set_name("ColumnMetaPB");
    ColumnMetaPB::descriptor()->FindFieldByNumber(5)->CopyTo(column->add_field());
    google::protobuf::DescriptorPool pool;
    const auto* file = pool.BuildFile(schema);
    ASSERT_NE(file, nullptr);
    google::protobuf::DynamicMessageFactory factory;
    std::unique_ptr<google::protobuf::Message> legacy(
            factory.GetPrototype(file->message_type(0))->New());
    const auto* field = legacy->GetDescriptor()->FindFieldByNumber(5);
    std::vector<uint8_t> flags(16);
    flags[5] = 1;
    auto source = input<int32_t>(flags, false);
    for (bool dense : {false, true}) {
        ColumnFile col;
        ASSERT_TRUE(col.write<int32_t>(*source, dense, NO_COMPRESSION, false, 4096).ok());
        ASSERT_TRUE(legacy->ParseFromString(col.meta.SerializeAsString()));
        auto encoding =
                static_cast<EncodingTypePB>(legacy->GetReflection()->GetEnumValue(*legacy, field));
        EXPECT_EQ(encoding, dense ? UNKNOWN_ENCODING : BIT_SHUFFLE);
        const EncodingInfo* info = nullptr;
        auto st = EncodingInfo::get(FieldType::OLAP_FIELD_TYPE_INT, encoding, &info);
        EXPECT_EQ(st.ok(), !dense) << st;
    }
}

TEST(DenseNullMapTest, FormatContract) {
    ColumnFile col;
    auto source = input<int32_t>({255}, false);
    ASSERT_TRUE(col.write<int32_t>(*source, /*dense=*/true, NO_COMPRESSION, false, 512).ok());
    ASSERT_EQ(source->get_null_map_data()[1], 255);
    OlapReaderStatistics stats;
    ColumnIteratorOptions opts;
    opts.type = DATA_PAGE;
    opts.file_reader = col.file.get();
    opts.stats = &stats;
    OrdinalPageIndexIterator pages;
    ASSERT_TRUE(col.reader->seek_at_or_before(0, &pages, opts).ok());
    PageHandle handle;
    Slice body;
    PageFooterPB footer;
    ASSERT_TRUE(col.reader->read_page(opts, pages.page(), &handle, &body, &footer, nullptr).ok());
    const auto& meta = footer.data_page_footer();
    ASSERT_TRUE(meta.is_dense_null());
    ASSERT_EQ(meta.nullmap_size(), 1);
    ASSERT_EQ(body.data[body.size - 1], 1);
    ParsedPage page;
    auto parse = [&](const Slice& data, const DataPageFooterPB& f, bool eligible = true) {
        DenseNullBitmapView bitmap;
        return ParsedPage::create(PageHandle(), data, f, col.reader->encoding_info(), pages.page(),
                                  0, &page, PageDecoderOptions(), eligible ? &bitmap : nullptr);
    };
    ASSERT_TRUE(parse(body, meta).ok());
    ASSERT_TRUE(page.dense_nulls);
    EXPECT_EQ(page.null_bitmap.data[0], 1);
    auto invalid = meta;
    invalid.set_num_values(2);
    EXPECT_FALSE(parse(body, invalid).ok());
    invalid = meta;
    invalid.set_nullmap_size(2);
    EXPECT_FALSE(parse(body, invalid).ok());
    // Recompute the checksum so rejection must come from dense validation in PageIO.
    auto check_invalid_page = [&](const EncodingInfo* encoding, Slice values, Slice map,
                                  size_t rows, std::string_view detail) {
        PageReadOptions read(io::IOContext {});
        read.stats = &stats;
        read.type = DATA_PAGE;
        PageFooterPB disk;
        disk.set_type(DATA_PAGE);
        disk.mutable_data_page_footer()->set_first_ordinal(0);
        disk.mutable_data_page_footer()->set_num_values(rows);
        disk.mutable_data_page_footer()->set_nullmap_size(static_cast<uint32_t>(map.size));
        disk.mutable_data_page_footer()->set_is_dense_null(true);
        disk.set_uncompressed_size(static_cast<uint32_t>(values.size + map.size));
        test::ScopedTempDirectory temp("invalid_dense_map");
        auto path = temp.path() / "page";
        io::FileWriterPtr out;
        io::FileReaderSPtr in;
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->create_file(path, &out).ok());
        ASSERT_TRUE(PageIO::write_page(out.get(), {values, map}, disk, &read.page_pointer).ok());
        ASSERT_TRUE(out->close().ok());
        ASSERT_TRUE(fs->open_file(path, &in).ok());
        read.file_reader = in.get();
        read.pre_decode = true;
        read.use_page_cache = true;
        read.encoding_info = encoding;
        read.allow_dense_nulls = true;
        PageHandle rejected;
        Slice unused;
        PageFooterPB read_footer;
        auto st = PageIO::read_and_decompress_page(read, &rejected, &unused, &read_footer);
        EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
        if (!detail.empty()) {
            EXPECT_NE(st.msg().find(detail), std::string_view::npos) << st;
            EXPECT_EQ(st.msg().find("decoded 64 bytes"), std::string_view::npos) << st;
        }
    };
    auto check_invalid_map = [&](const ColumnFile& file, Slice map, size_t rows,
                                 std::string_view detail = {}) {
        PageReadOptions read(io::IOContext {});
        read.stats = &stats;
        read.type = DATA_PAGE;
        read.file_reader = file.file.get();
        read.page_pointer = pages.page();
        read.pre_decode = false;
        read.encoding_info = file.reader->encoding_info();
        read.allow_dense_nulls = true;
        PageHandle raw;
        Slice values;
        PageFooterPB disk;
        ASSERT_TRUE(PageIO::read_and_decompress_page(read, &raw, &values, &disk).ok());
        values.size -= disk.data_page_footer().nullmap_size();
        ASSERT_NO_FATAL_FAILURE(check_invalid_page(read.encoding_info, values, map, rows, detail));
    };
    // 0: all-zero byte; 2 and 3: non-zero trailing padding bits for 1-row page.
    for (uint8_t flag : {0, 2, 3}) {
        ASSERT_NO_FATAL_FAILURE(check_invalid_map(col, Slice(&flag, 1), 1));
    }
    // nullmap_size > BitmapSize(1) rejected in PageIO too.
    uint8_t two_bytes[2] = {1, 0};
    ASSERT_NO_FATAL_FAILURE(check_invalid_map(col, Slice(two_bytes, 2), 1));
    // Reject the footer itself, not a later LZ4 or slot-count error. All-valid
    // pages have no bitmap but are subject to the same dense row limit.
    for (size_t bytes : {0, 1}) {
        auto oversized = meta;
        oversized.set_num_values(kMaxDensePageRows + 1);
        oversized.set_nullmap_size(static_cast<uint32_t>(bytes));
        auto st = parse(body, oversized);
        EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
        EXPECT_NE(st.msg().find("Invalid dense NULL page row count"), std::string_view::npos) << st;
        ASSERT_NO_FATAL_FAILURE(check_invalid_map(col, Slice(two_bytes, bytes),
                                                  kMaxDensePageRows + 1,
                                                  "Invalid dense NULL page row count"));
    }
    ASSERT_TRUE(parse(body, meta).ok());

    // A valid flag, but the footer claims two rows for a one-slot BitShuffle page:
    // reject both directly and on a cache miss before returning a pre-decoded page.
    {
        auto mismatch = meta;
        mismatch.set_num_values(2);
        auto st = parse(body, mismatch);
        EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
        ASSERT_NO_FATAL_FAILURE(
                check_invalid_map(col, Slice(two_bytes, 1), 2, "1 slots for 2 rows"));
    }

    // The first value fills the dictionary. After reset the count moves from
    // the codeword header to the binary trailer, even with no NULL bitmap.
    const EncodingInfo* dict = nullptr;
    ASSERT_TRUE(EncodingInfo::get(FieldType::OLAP_FIELD_TYPE_VARCHAR, DICT_ENCODING, &dict).ok());
    ASSERT_NO_FATAL_FAILURE(
            check_invalid_page(dict, Slice(), Slice(two_bytes, 1), 1, "Missing value count"));
    for (auto fallback : {PLAIN_ENCODING, PLAIN_ENCODING_V2, PLAIN_ENCODING_V3}) {
        PageBuilderOptions options;
        options.dict_page_size = 16;
        options.dict_binary_plain_encoding = fallback;
        std::unique_ptr<PageBuilder> builder;
        ASSERT_TRUE(dict->create_page_builder(options, builder).ok());
        const Slice value("longer than the dictionary");
        for (auto tag : {DICT_ENCODING, fallback}) {
            size_t count = 1;
            ASSERT_TRUE(builder->add(reinterpret_cast<const uint8_t*>(&value), &count).ok());
            ASSERT_EQ(count, 1);
            OwnedSlice encoded;
            ASSERT_TRUE(builder->finish(&encoded).ok());
            ASSERT_EQ(decode_fixed32_le(reinterpret_cast<const uint8_t*>(encoded.data())), tag);
            ASSERT_NO_FATAL_FAILURE(
                    check_invalid_page(dict, encoded.slice(), Slice(), 2, "1 slots for 2 rows"));
            ASSERT_TRUE(builder->reset().ok());
        }
    }

    // A valid LZ4 block of the wrong expanded packed length is not a valid dense map.
    // 512 rows have packed_size = 64 bytes so LZ4 blocks compress strictly smaller than 64.
    BlockCompressionCodec* codec = nullptr;
    ASSERT_TRUE(get_block_compression_codec(LZ4, &codec).ok());
    faststring block;
    std::string shorter(63, '\xff');
    ASSERT_TRUE(codec->compress(Slice(shorter), &block).ok());
    ASSERT_LT(block.size(), 64);
    ColumnFile all_null;
    ASSERT_TRUE(all_null.write<int32_t>(*input<int32_t>(make_flags(ALL_NULL, 512), false),
                                        /*dense=*/true, NO_COMPRESSION, false,
                                        512 * sizeof(int32_t), /*benchmark=*/true)
                        .ok());
    opts.file_reader = all_null.file.get();
    ASSERT_TRUE(all_null.reader->seek_at_or_before(0, &pages, opts).ok());
    ASSERT_TRUE(
            all_null.reader->read_page(opts, pages.page(), &handle, &body, &footer, nullptr).ok());
    ASSERT_TRUE(parse(body, footer.data_page_footer()).ok());
    ASSERT_NO_FATAL_FAILURE(check_invalid_map(all_null, Slice(), 511, "512 slots for 511 rows"));
    ASSERT_NO_FATAL_FAILURE(check_invalid_map(all_null, Slice(block.data(), block.size()), 512,
                                              "decoded 63 bytes, expected 64"));

    // A larger valid block fails in the codec. The output capacity is not a decoded count.
    std::string longer(65, '\xff');
    ASSERT_TRUE(codec->compress(Slice(longer), &block).ok());
    ASSERT_LT(block.size(), 64);
    ASSERT_NO_FATAL_FAILURE(check_invalid_map(all_null, Slice(block.data(), block.size()), 512,
                                              "fail to do LZ4 decompress"));

    // A valid LZ4 block expanding to 64 all-zero bytes violates the non-empty NULL invariant.
    std::string all_zeros(64, '\0');
    ASSERT_TRUE(codec->compress(Slice(all_zeros), &block).ok());
    ASSERT_LT(block.size(), 64);
    ASSERT_NO_FATAL_FAILURE(check_invalid_map(all_null, Slice(block.data(), block.size()), 512));

    // is_dense_null = true on an ineligible column must be rejected by both PageIO
    // and ParsedPage::create.
    {
        const EncodingInfo* value_encoding = nullptr;
        ASSERT_TRUE(EncodingInfo::get(FieldType::OLAP_FIELD_TYPE_INT, BIT_SHUFFLE, &value_encoding)
                            .ok());
        ParsedPage bad_page;
        auto st = ParsedPage::create(PageHandle(), body, footer.data_page_footer(), value_encoding,
                                     pages.page(), 0, &bad_page);
        EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;

        PageReadOptions read(io::IOContext {});
        read.stats = &stats;
        read.type = DATA_PAGE;
        read.file_reader = all_null.file.get();
        read.page_pointer = pages.page();
        read.pre_decode = true;
        read.encoding_info = value_encoding;
        read.allow_dense_nulls = false;
        PageHandle rejected;
        Slice unused;
        PageFooterPB read_footer;
        st = PageIO::read_and_decompress_page(read, &rejected, &unused, &read_footer);
        EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
    }

    // Bad wrappers fail before page I/O. Removing the wrapper altogether leaves
    // valid compact metadata, but must not authorize a dense page.
    auto non_nullable = all_null.meta;
    non_nullable.set_is_nullable(false);
    std::shared_ptr<ColumnReader> reader;
    auto open = [&](const ColumnMetaPB& column) {
        return ColumnReader::create(ColumnReaderOptions(), column, 512, all_null.file, &reader);
    };
    EXPECT_TRUE(open(non_nullable).is<ErrorCode::CORRUPTION>());
    auto missing = all_null.meta;
    missing.clear_value_encoding();
    EXPECT_TRUE(open(missing).is<ErrorCode::CORRUPTION>());
    missing.set_encoding(BIT_SHUFFLE);
    ASSERT_TRUE(open(missing).ok());
    opts.use_page_cache = false;
    auto st = reader->read_page(opts, pages.page(), &handle, &body, &footer, nullptr);
    EXPECT_TRUE(st.is<ErrorCode::CORRUPTION>()) << st;
}

namespace {

// Sparse selections consisting entirely of NULLs still gather the dense placeholders.
// Account only for decoder scratch: warm the page and reserve the output before tracking.
void check_null_gather_scratch(const ColumnFile& col, const ColumnNullable& source,
                               bool only_offsets, bool fallback = false) {
    OlapReaderStatistics stats;
    ColumnIteratorOptions opts;
    opts.file_reader = col.file.get();
    opts.stats = &stats;
    opts.only_read_offsets = only_offsets;
    FileColumnIterator it(col.reader);
    ASSERT_TRUE(it.init(opts).ok());
    ASSERT_TRUE(it.seek_to_ordinal(0).ok());
    auto* page = it.get_current_page();
    size_t bytes_per_row = sizeof(int64_t);
    if (col.reader->encoding_info()->encoding() == DICT_ENCODING) {
        ASSERT_TRUE(page->is_dict_encoding);
        bytes_per_row = sizeof(int32_t);
        if (fallback) {
            while (page->is_dict_encoding) {
                const auto next = page->first_ordinal + page->num_rows;
                ASSERT_LT(next, source.size());
                ASSERT_TRUE(it.seek_to_ordinal(next).ok());
                page = it.get_current_page();
            }
            bytes_per_row = only_offsets ? sizeof(uint32_t) : sizeof(StringRef);
        }
    }
    ASSERT_TRUE(page->dense_nulls);
    std::vector<rowid_t> ids;
    for (rowid_t id = page->first_ordinal; page->contains(id); ++id) {
        if (source.get_null_map_data()[id]) {
            ids.push_back(id);
        }
    }
    ASSERT_FALSE(ids.empty());
    const auto in_page = ids.size();
    // A long suffix from later pages must not determine this decoder's allocation.
    ids.resize(8 * in_page, static_cast<rowid_t>(page->first_ordinal + page->num_rows));
    ASSERT_TRUE(it.seek_to_ordinal(ids.front()).ok());
    auto dst = source.clone_empty();
    dst->reserve(in_page);
    auto tracker = std::make_shared<MemTracker>("dense-gather-scratch");
    SCOPED_CONSUME_MEM_TRACKER(tracker);
    size_t count = ids.size();
    ASSERT_TRUE(page->read_by_rowids(ids.data(), &count, dst, nullptr).ok());
    ASSERT_EQ(count, in_page);
    ASSERT_EQ(dst->size(), in_page);
    const auto bytes = static_cast<int64_t>(in_page * bytes_per_row);
    if (bytes <= 1024) {
        EXPECT_EQ(tracker->peak_consumption(), 0);
    } else {
        EXPECT_GE(tracker->consumption(), bytes);
        EXPECT_LE(tracker->consumption(), 2 * bytes);
    }
    page->data_decoder.reset();
    EXPECT_EQ(tracker->consumption(), 0);
}

// Generic round-trip verifier comparing dense and compact pages with the same value
// encoding across sequential scan, seek, sparse read_by_rowids,
// NULL_MAP_ONLY, PageCache on/off, raw_data_bytes, and optional ZoneMap equality.
void verify_generic_column(FieldType type, int32_t length, int32_t precision, int32_t frac,
                           EncodingTypePB value_encoding, TabletStorageFormatPB storage_format,
                           const ColumnNullable& source, size_t page_bytes, size_t dict_bytes,
                           bool need_zone_map, bool expect_dense_pages,
                           bool test_only_read_offsets = false, bool test_dict_column_dst = false,
                           bool expect_fp_specials = false) {
    const size_t total_rows = source.size();
    const auto& src_nulls = source.get_null_map_data();

    auto write_one = [&](bool dense, ColumnFile* out_col, size_t* dense_page_cnt,
                         size_t* compact_page_cnt) {
        out_col->meta.set_column_id(0);
        out_col->meta.set_unique_id(0);
        out_col->meta.set_type(static_cast<int32_t>(type));
        out_col->meta.set_length(length);
        out_col->meta.set_precision(precision);
        out_col->meta.set_frac(frac);
        out_col->meta.set_encoding(value_encoding);
        out_col->meta.set_compression(NO_COMPRESSION);
        out_col->meta.set_is_nullable(true);
        const auto path = out_col->dir.path() / "data";
        io::FileWriterPtr out;
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->create_file(path, &out).ok());
        ColumnWriterOptions wopts;
        wopts.enable_dense_nullmap = dense;
        wopts.meta = &out_col->meta;
        wopts.data_page_size = page_bytes;
        wopts.dict_page_size = dict_bytes;
        wopts.need_zone_map = need_zone_map;
        wopts.storage_format = storage_format;
        TabletColumn col_schema(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, type, true);
        col_schema.set_length(length);
        col_schema.set_precision(precision);
        col_schema.set_frac(frac);
        std::unique_ptr<ColumnWriter> writer;
        ASSERT_TRUE(ColumnWriter::create(wopts, &col_schema, out.get(), &writer).ok());
        ASSERT_TRUE(writer->init().ok());
        for (size_t pos = 0; pos < total_rows;) {
            const size_t batch = std::min<size_t>(113, total_rows - pos);
            ASSERT_TRUE(writer->append(source, pos, batch).ok());
            pos += batch;
        }
        ASSERT_TRUE(writer->finish().ok());
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        if (need_zone_map) {
            ASSERT_TRUE(writer->write_zone_map().ok());
        }
        ASSERT_TRUE(out->close().ok());
        out_col->raw_bytes = writer->get_raw_data_bytes();
        ASSERT_TRUE(fs->open_file(path, &out_col->file).ok());
        ASSERT_TRUE(ColumnReader::create(ColumnReaderOptions(), out_col->meta, total_rows,
                                         out_col->file, &out_col->reader)
                            .ok());

        OlapReaderStatistics stats;
        OrdinalIndexReader* idx = nullptr;
        ASSERT_TRUE(out_col->reader->get_ordinal_index_reader(idx, &stats).ok());
        PageReadOptions popts(io::IOContext {});
        popts.stats = &stats;
        popts.file_reader = out_col->file.get();
        popts.type = DATA_PAGE;
        popts.pre_decode = false;
        popts.encoding_info = out_col->reader->encoding_info();
        popts.allow_dense_nulls = out_col->reader->can_read_dense_nulls();
        *dense_page_cnt = 0;
        *compact_page_cnt = 0;
        for (auto it = idx->begin(); it.valid(); it.next()) {
            PageHandle handle;
            Slice body;
            PageFooterPB footer;
            popts.page_pointer = it.page();
            ASSERT_TRUE(PageIO::read_and_decompress_page(popts, &handle, &body, &footer).ok());
            if (footer.data_page_footer().is_dense_null()) {
                ++(*dense_page_cnt);
            } else {
                ++(*compact_page_cnt);
            }
        }
    };

    ColumnFile legacy;
    ColumnFile dense;
    size_t legacy_dense = 0, legacy_compact = 0;
    size_t dense_pages = 0, dense_compact = 0;
    ASSERT_NO_FATAL_FAILURE(write_one(false, &legacy, &legacy_dense, &legacy_compact));
    ASSERT_NO_FATAL_FAILURE(write_one(true, &dense, &dense_pages, &dense_compact));
    EXPECT_EQ(legacy_dense, 0);
    if (expect_dense_pages) {
        EXPECT_GT(dense_pages, 0);
    }
    EXPECT_EQ(dense.raw_bytes, legacy.raw_bytes);

    if (type == FieldType::OLAP_FIELD_TYPE_BIGINT && value_encoding == PLAIN_ENCODING) {
        ASSERT_NO_FATAL_FAILURE(check_null_gather_scratch(dense, source, false));
    } else if (type == FieldType::OLAP_FIELD_TYPE_VARCHAR && value_encoding == DICT_ENCODING) {
        for (bool only_offsets : {false, true}) {
            ASSERT_NO_FATAL_FAILURE(check_null_gather_scratch(dense, source, only_offsets));
            if (dict_bytes == 512) {
                ASSERT_NO_FATAL_FAILURE(
                        check_null_gather_scratch(dense, source, only_offsets, true));
            }
        }
    }

    if (need_zone_map) {
        ASSERT_NE(legacy.reader->_segment_zone_map, nullptr);
        ASSERT_NE(dense.reader->_segment_zone_map, nullptr);
        const auto& lzm = *legacy.reader->_segment_zone_map;
        const auto& dzm = *dense.reader->_segment_zone_map;
        EXPECT_EQ(dzm.has_null(), lzm.has_null());
        EXPECT_EQ(dzm.has_not_null(), lzm.has_not_null());
        EXPECT_EQ(dzm.has_nan(), lzm.has_nan());
        EXPECT_EQ(dzm.has_positive_inf(), lzm.has_positive_inf());
        EXPECT_EQ(dzm.has_negative_inf(), lzm.has_negative_inf());
        if (type == FieldType::OLAP_FIELD_TYPE_FLOAT || type == FieldType::OLAP_FIELD_TYPE_DOUBLE) {
            EXPECT_EQ(dzm.has_nan(), expect_fp_specials);
            EXPECT_EQ(dzm.has_positive_inf(), expect_fp_specials);
            EXPECT_EQ(dzm.has_negative_inf(), expect_fp_specials);
        }
        EXPECT_EQ(dzm.min(), lzm.min());
        EXPECT_EQ(dzm.max(), lzm.max());
    }

    auto read_all = [&](const ColumnFile& col, bool cached, bool null_only, bool only_offsets,
                        bool use_dict_dst, MutableColumnPtr* seq_out, MutableColumnPtr* gather_out,
                        std::vector<rowid_t>* gather_ids) {
        OlapReaderStatistics stats;
        ColumnIteratorOptions opts;
        opts.file_reader = col.file.get();
        opts.stats = &stats;
        opts.use_page_cache = cached;
        opts.only_read_offsets = only_offsets;
        FileColumnIterator it(col.reader);
        ASSERT_TRUE(it.init(opts).ok());
        if (null_only) {
            it._meta_read_mode = ColumnIterator::MetaReadMode::NULL_MAP_ONLY;
        }
        auto make_dst = [&]() -> MutableColumnPtr {
            if (use_dict_dst) {
                return ColumnNullable::create(ColumnDictI32::create(), ColumnUInt8::create());
            }
            return source.clone_empty();
        };
        *seq_out = make_dst();
        (*seq_out)->reserve(total_rows);
        ASSERT_TRUE(it.seek_to_ordinal(0).ok());
        for (size_t pos = 0; pos < total_rows;) {
            size_t n = std::min<size_t>(97, total_rows - pos);
            bool has_null = true;
            ASSERT_TRUE(it.next_batch(&n, *seq_out, &has_null).ok());
            ASSERT_GT(n, 0);
            const bool expected_null =
                    std::any_of(src_nulls.begin() + pos, src_nulls.begin() + pos + n,
                                [](uint8_t f) { return f != 0; });
            EXPECT_EQ(has_null, expected_null);
            pos += n;
        }

        gather_ids->clear();
        for (size_t i = 0; i < total_rows; i += 17) {
            gather_ids->push_back(static_cast<rowid_t>(i));
        }
        if (gather_ids->back() != total_rows - 1) {
            gather_ids->push_back(static_cast<rowid_t>(total_rows - 1));
        }
        *gather_out = make_dst();
        (*gather_out)->reserve(gather_ids->size());
        ASSERT_TRUE(it.read_by_rowids(gather_ids->data(), gather_ids->size(), *gather_out).ok());
        // If dst stayed a ColumnDictI32 (no dict overflow), materialize it to ColumnString
        // so string values compare directly independent of dictionary codeword numbering.
        auto materialize_dict = [](MutableColumnPtr& col) {
            auto& nullable = assert_cast<ColumnNullable&>(*col);
            MutableColumnPtr nested = nullable.get_nested_column_ptr();
            const IColumn* orig = nested.get();
            nested = nested->convert_to_predicate_column_if_dictionary();
            if (nested.get() != orig) {
                ColumnPtr replacement = std::move(nested);
                nullable.change_nested_column(replacement);
            }
        };
        if (use_dict_dst) {
            const auto& nullable = assert_cast<const ColumnNullable&>(**seq_out);
            // Overflow into PLAIN replaces the dictionary column with a string column.
            if (nullable.get_nested_column().is_column_dictionary()) {
                const auto& dict = assert_cast<const ColumnDictI32&>(nullable.get_nested_column());
                ASSERT_EQ(dict.size(), total_rows);
                // Materialization alone cannot detect two codes decoding to the same word.
                for (int32_t code = 0; code < dict.dict_size(); ++code) {
                    ASSERT_EQ(dict.find_code(dict.get_value(code)), code);
                }
                for (size_t i = 0; i < total_rows; ++i) {
                    if (!src_nulls[i]) {
                        const auto value = source.get_nested_column().get_data_at(i);
                        ASSERT_EQ(dict.get_data()[i], dict.find_code(value)) << i;
                    }
                }
            }
            materialize_dict(*seq_out);
            materialize_dict(*gather_out);
        }
    };

    auto compare_nullable = [](const IColumn& actual_col, const IColumn& expected_col,
                               bool null_only, bool only_offsets) {
        const auto& a = assert_cast<const ColumnNullable&>(actual_col);
        const auto& e = assert_cast<const ColumnNullable&>(expected_col);
        ASSERT_EQ(a.size(), e.size());
        for (size_t i = 0; i < a.size(); ++i) {
            ASSERT_EQ(a.is_null_at(i), e.is_null_at(i)) << "row=" << i;
            if (null_only || e.is_null_at(i)) {
                continue;
            }
            if (only_offsets) {
                const auto& as = assert_cast<const ColumnString&>(a.get_nested_column());
                const auto& es = assert_cast<const ColumnString&>(e.get_nested_column());
                ASSERT_EQ(as.get_offsets()[i] - as.get_offsets()[static_cast<ssize_t>(i) - 1],
                          es.get_offsets()[i] - es.get_offsets()[static_cast<ssize_t>(i) - 1])
                        << "row=" << i;
            } else {
                const auto av = a.get_nested_column().get_data_at(i);
                const auto ev = e.get_nested_column().get_data_at(i);
                ASSERT_EQ(av, ev) << "row=" << i;
            }
        }
    };

    for (bool cached : {false, true}) {
        for (bool null_only : {false, true}) {
            MutableColumnPtr l_seq, l_gather, d_seq, d_gather;
            std::vector<rowid_t> l_ids, d_ids;
            ASSERT_NO_FATAL_FAILURE(
                    read_all(legacy, cached, null_only, false, false, &l_seq, &l_gather, &l_ids));
            ASSERT_NO_FATAL_FAILURE(
                    read_all(dense, cached, null_only, false, false, &d_seq, &d_gather, &d_ids));
            ASSERT_EQ(d_ids, l_ids);
            ASSERT_NO_FATAL_FAILURE(compare_nullable(*d_seq, *l_seq, null_only, false));
            ASSERT_NO_FATAL_FAILURE(compare_nullable(*d_gather, *l_gather, null_only, false));
        }
    }

    if (test_only_read_offsets) {
        MutableColumnPtr l_seq, l_gather, d_seq, d_gather;
        std::vector<rowid_t> l_ids, d_ids;
        ASSERT_NO_FATAL_FAILURE(
                read_all(legacy, true, false, true, false, &l_seq, &l_gather, &l_ids));
        ASSERT_NO_FATAL_FAILURE(
                read_all(dense, true, false, true, false, &d_seq, &d_gather, &d_ids));
        ASSERT_NO_FATAL_FAILURE(compare_nullable(*d_seq, *l_seq, false, true));
        ASSERT_NO_FATAL_FAILURE(compare_nullable(*d_gather, *l_gather, false, true));
    }

    if (test_dict_column_dst) {
        MutableColumnPtr l_seq, l_gather, d_seq, d_gather;
        std::vector<rowid_t> l_ids, d_ids;
        ASSERT_NO_FATAL_FAILURE(
                read_all(legacy, true, false, false, true, &l_seq, &l_gather, &l_ids));
        ASSERT_NO_FATAL_FAILURE(
                read_all(dense, true, false, false, true, &d_seq, &d_gather, &d_ids));
        ASSERT_NO_FATAL_FAILURE(compare_nullable(*d_seq, *l_seq, false, false));
        ASSERT_NO_FATAL_FAILURE(compare_nullable(*d_gather, *l_gather, false, false));
    }
}

} // namespace

TEST(DenseNullMapTest, AllScalarTypesAndEncodingsRoundTrip) {
    constexpr size_t kRows = 600;
    auto flags = make_flags(RANDOM_HALF, kRows);
    // Mix an all-NULL prefix/middle to exercise adaptive dense -> compact -> dense on strings too.
    for (size_t i = 200; i < 320; ++i) {
        flags[i] = 1;
    }

    // 1. BOOL (RLE, BIT_SHUFFLE, PLAIN_ENCODING)
    {
        auto vals = ColumnUInt8::create();
        auto nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            vals->insert_value(static_cast<uint8_t>(flags[i] ? 1 : (i % 3 == 0)));
            nulls->insert_value(flags[i]);
        }
        auto src = ColumnNullable::create(std::move(vals), std::move(nulls));
        for (auto enc : {RLE, BIT_SHUFFLE, PLAIN_ENCODING}) {
            SCOPED_TRACE(fmt::format("BOOL enc={}", EncodingTypePB_Name(enc)));
            ASSERT_NO_FATAL_FAILURE(verify_generic_column(
                    FieldType::OLAP_FIELD_TYPE_BOOL, 1, 0, 0, enc,
                    TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, *src, 128, 65536, true, true));
        }
    }

    // 2. Integer types: TINYINT, SMALLINT, LARGEINT, UNSIGNED_INT, UNSIGNED_BIGINT (V2 & V3)
    {
        auto test_int = [&]<typename ColT, typename CppT>(FieldType ft, EncodingTypePB enc,
                                                          TabletStorageFormatPB fmt,
                                                          bool need_zm = true) {
            auto vals = ColT::create();
            auto nulls = ColumnUInt8::create();
            for (size_t i = 0; i < kRows; ++i) {
                vals->insert_value(flags[i] ? CppT(77) : static_cast<CppT>(i * 3 - 50));
                nulls->insert_value(flags[i]);
            }
            auto src = ColumnNullable::create(std::move(vals), std::move(nulls));
            const size_t page_rows = ft == FieldType::OLAP_FIELD_TYPE_BIGINT ? 512 : 128;
            ASSERT_NO_FATAL_FAILURE(verify_generic_column(ft, sizeof(CppT), 0, 0, enc, fmt, *src,
                                                          page_rows * sizeof(CppT), 65536, need_zm,
                                                          true));
        };
        test_int.template operator()<ColumnInt8, int8_t>(
                FieldType::OLAP_FIELD_TYPE_TINYINT, BIT_SHUFFLE,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
        test_int.template operator()<ColumnInt8, int8_t>(
                FieldType::OLAP_FIELD_TYPE_TINYINT, PLAIN_ENCODING,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3);
        test_int.template operator()<ColumnInt16, int16_t>(
                FieldType::OLAP_FIELD_TYPE_SMALLINT, BIT_SHUFFLE,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
        test_int.template operator()<ColumnInt16, int16_t>(
                FieldType::OLAP_FIELD_TYPE_SMALLINT, PLAIN_ENCODING,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3);
        test_int.template operator()<ColumnInt64, int64_t>(
                FieldType::OLAP_FIELD_TYPE_BIGINT, PLAIN_ENCODING,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3);
        test_int.template operator()<ColumnInt128, int128_t>(
                FieldType::OLAP_FIELD_TYPE_LARGEINT, BIT_SHUFFLE,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2);
        test_int.template operator()<ColumnInt128, int128_t>(
                FieldType::OLAP_FIELD_TYPE_LARGEINT, PLAIN_ENCODING,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3);
        test_int.template operator()<ColumnOffset32, uint32_t>(
                FieldType::OLAP_FIELD_TYPE_UNSIGNED_INT, BIT_SHUFFLE,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, /*need_zm=*/false);
        test_int.template operator()<ColumnOffset64, uint64_t>(
                FieldType::OLAP_FIELD_TYPE_UNSIGNED_BIGINT, BIT_SHUFFLE,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, /*need_zm=*/false);
    }

    // 3. FLOAT / DOUBLE with NaN, +Inf, -Inf in both NULL slots and valid slots.
    //    Case A: NaN/+Inf/-Inf ONLY in NULL slots -> ZoneMap flags must all stay false!
    //    Case B: NaN/+Inf/-Inf in valid rows -> ZoneMap flags must match legacy!
    {
        auto test_fp = [&]<typename ColT, typename FloatT>(FieldType ft, bool valid_specials) {
            auto fp_flags = flags;
            fp_flags[10] = fp_flags[20] = fp_flags[30] = 0;
            auto vals = ColT::create();
            auto nulls = ColumnUInt8::create();
            for (size_t i = 0; i < kRows; ++i) {
                FloatT v = static_cast<FloatT>(static_cast<int>(i) - 100) * FloatT(0.5);
                if (fp_flags[i]) {
                    if (i % 3 == 0) {
                        v = std::numeric_limits<FloatT>::quiet_NaN();
                    } else if (i % 3 == 1) {
                        v = std::numeric_limits<FloatT>::infinity();
                    } else {
                        v = -std::numeric_limits<FloatT>::infinity();
                    }
                } else if (valid_specials) {
                    if (i == 10) {
                        v = std::numeric_limits<FloatT>::quiet_NaN();
                    } else if (i == 20) {
                        v = std::numeric_limits<FloatT>::infinity();
                    } else if (i == 30) {
                        v = -std::numeric_limits<FloatT>::infinity();
                    }
                }
                vals->insert_value(v);
                nulls->insert_value(fp_flags[i]);
            }
            auto src = ColumnNullable::create(std::move(vals), std::move(nulls));
            for (auto enc : {BIT_SHUFFLE, PLAIN_ENCODING}) {
                ASSERT_NO_FATAL_FAILURE(verify_generic_column(
                        ft, sizeof(FloatT), 0, 0, enc,
                        enc == PLAIN_ENCODING ? TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3
                                              : TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2,
                        *src, 128 * sizeof(FloatT), 65536, true, true,
                        /*test_only_read_offsets=*/false, /*test_dict_column_dst=*/false,
                        valid_specials));
            }
        };
        test_fp.template operator()<ColumnFloat32, float>(FieldType::OLAP_FIELD_TYPE_FLOAT, false);
        test_fp.template operator()<ColumnFloat32, float>(FieldType::OLAP_FIELD_TYPE_FLOAT, true);
        test_fp.template operator()<ColumnFloat64, double>(FieldType::OLAP_FIELD_TYPE_DOUBLE,
                                                           false);
        test_fp.template operator()<ColumnFloat64, double>(FieldType::OLAP_FIELD_TYPE_DOUBLE, true);
    }

    // 4. V1 repacked fixed-width types (in-place _buffers.bytes masking): DATE, DATETIME, DECIMAL.
    {
        auto d_vals = ColumnDate::create();
        auto d_nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            d_vals->insert_value(make_date_v1(2021, 1, static_cast<int>(i % 28) + 1));
            d_nulls->insert_value(flags[i]);
        }
        auto d_src = ColumnNullable::create(std::move(d_vals), std::move(d_nulls));
        for (auto enc : {BIT_SHUFFLE, PLAIN_ENCODING}) {
            ASSERT_NO_FATAL_FAILURE(
                    verify_generic_column(FieldType::OLAP_FIELD_TYPE_DATE, sizeof(uint24_t), 0, 0,
                                          enc, TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2,
                                          *d_src, 128 * sizeof(uint24_t), 65536, true, true));
        }

        auto dt_vals = ColumnDateTime::create();
        auto dt_nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            dt_vals->insert_value(make_datetime_v1(2021, 1, 1, 0, 0, static_cast<int>(i % 59)));
            dt_nulls->insert_value(flags[i]);
        }
        auto dt_src = ColumnNullable::create(std::move(dt_vals), std::move(dt_nulls));
        ASSERT_NO_FATAL_FAILURE(
                verify_generic_column(FieldType::OLAP_FIELD_TYPE_DATETIME, sizeof(int64_t), 0, 0,
                                      BIT_SHUFFLE, TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2,
                                      *dt_src, 128 * sizeof(int64_t), 65536, true, true));

        auto dec_vals = ColumnDecimal128V2::create(0, 4);
        auto dec_nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            DecimalV2Value dv(static_cast<int64_t>(i) - 50, static_cast<int32_t>(i % 1000));
            dec_vals->insert_value(dv);
            dec_nulls->insert_value(flags[i]);
        }
        auto dec_src = ColumnNullable::create(std::move(dec_vals), std::move(dec_nulls));
        ASSERT_NO_FATAL_FAILURE(verify_generic_column(
                FieldType::OLAP_FIELD_TYPE_DECIMAL, sizeof(decimal12_t), 18, 4, BIT_SHUFFLE,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, *dec_src,
                128 * sizeof(decimal12_t), 65536, true, true));
    }

    // 5. Modern date/timestamp, Decimal32/64/128I/256 (32B!), IPv4/IPv6/UUID.
    {
        auto dv2_vals = ColumnDateV2::create();
        auto dv2_nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            DateV2Value<DateV2ValueType> dv;
            dv.unchecked_set_time(2024, 1, static_cast<uint8_t>((i % 28) + 1), 0, 0, 0, 0);
            dv2_vals->insert_value(dv);
            dv2_nulls->insert_value(flags[i]);
        }
        auto dv2_src = ColumnNullable::create(std::move(dv2_vals), std::move(dv2_nulls));
        ASSERT_NO_FATAL_FAILURE(verify_generic_column(
                FieldType::OLAP_FIELD_TYPE_DATEV2, 4, 0, 0, BIT_SHUFFLE,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, *dv2_src, 512, 65536, true, true));

        auto dtv2_vals = ColumnDateTimeV2::create();
        auto dtv2_nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            DateV2Value<DateTimeV2ValueType> dv;
            dv.unchecked_set_time(2024, 2, static_cast<uint8_t>((i % 28) + 1), 12, 30,
                                  static_cast<uint8_t>(i % 60), 0);
            dtv2_vals->insert_value(dv);
            dtv2_nulls->insert_value(flags[i]);
        }
        auto dtv2_src = ColumnNullable::create(std::move(dtv2_vals), std::move(dtv2_nulls));
        ASSERT_NO_FATAL_FAILURE(
                verify_generic_column(FieldType::OLAP_FIELD_TYPE_DATETIMEV2, 8, 0, 0, BIT_SHUFFLE,
                                      TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, *dtv2_src,
                                      1024, 65536, true, true));

        auto tsns_vals = ColumnTimeStampNs::create();
        auto tsns_nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            TimeStampNsValue tv(1700000000000000000LL + static_cast<int64_t>(i));
            tsns_vals->insert_value(tv);
            tsns_nulls->insert_value(flags[i]);
        }
        auto tsns_src = ColumnNullable::create(std::move(tsns_vals), std::move(tsns_nulls));
        ASSERT_NO_FATAL_FAILURE(
                verify_generic_column(FieldType::OLAP_FIELD_TYPE_TIMESTAMP_NS, 8, 0, 0, BIT_SHUFFLE,
                                      TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, *tsns_src,
                                      1024, 65536, true, true));

        auto tstz_vals = ColumnTimeStampTz::create();
        auto tstz_nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            DateV2Value<DateTimeV2ValueType> dv;
            dv.unchecked_set_time(2024, 1, static_cast<uint8_t>((i % 28) + 1), 0, 0,
                                  static_cast<uint8_t>(i % 60), 0);
            TimestampTzValue tz(dv);
            tstz_vals->insert_value(tz);
            tstz_nulls->insert_value(flags[i]);
        }
        auto tstz_src = ColumnNullable::create(std::move(tstz_vals), std::move(tstz_nulls));
        ASSERT_NO_FATAL_FAILURE(
                verify_generic_column(FieldType::OLAP_FIELD_TYPE_TIMESTAMPTZ, 8, 0, 0, BIT_SHUFFLE,
                                      TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, *tstz_src,
                                      1024, 65536, true, true));

        auto test_dec = [&]<typename ColT, typename DecT>(FieldType ft, int32_t prec, int32_t scale,
                                                          int32_t len) {
            auto vals = ColT::create(0, scale);
            auto nulls = ColumnUInt8::create();
            for (size_t i = 0; i < kRows; ++i) {
                vals->insert_value(DecT(static_cast<int64_t>(i) * 17 - 300));
                nulls->insert_value(flags[i]);
            }
            auto src = ColumnNullable::create(std::move(vals), std::move(nulls));
            ASSERT_NO_FATAL_FAILURE(
                    verify_generic_column(ft, len, prec, scale, BIT_SHUFFLE,
                                          TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, *src,
                                          128 * len, 65536, true, true));
        };
        test_dec.template operator()<ColumnDecimal32, Decimal32>(
                FieldType::OLAP_FIELD_TYPE_DECIMAL32, 9, 2, 4);
        test_dec.template operator()<ColumnDecimal64, Decimal64>(
                FieldType::OLAP_FIELD_TYPE_DECIMAL64, 18, 4, 8);
        test_dec.template operator()<ColumnDecimal128V3, Decimal128V3>(
                FieldType::OLAP_FIELD_TYPE_DECIMAL128I, 38, 6, 16);
        test_dec.template operator()<ColumnDecimal256, Decimal256>(
                FieldType::OLAP_FIELD_TYPE_DECIMAL256, 76, 8, 32);

        auto ip4_vals = ColumnIPv4::create();
        auto ip4_nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            ip4_vals->insert_value(static_cast<IPv4>(0x0a000000U + i));
            ip4_nulls->insert_value(flags[i]);
        }
        auto ip4_src = ColumnNullable::create(std::move(ip4_vals), std::move(ip4_nulls));
        ASSERT_NO_FATAL_FAILURE(verify_generic_column(
                FieldType::OLAP_FIELD_TYPE_IPV4, 4, 0, 0, BIT_SHUFFLE,
                TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, *ip4_src, 512, 65536, true, true));

        auto ip6_vals = ColumnIPv6::create();
        auto ip6_nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            ip6_vals->insert_value(static_cast<IPv6>(i) + (static_cast<IPv6>(1) << 64));
            ip6_nulls->insert_value(flags[i]);
        }
        auto ip6_src = ColumnNullable::create(std::move(ip6_vals), std::move(ip6_nulls));
        ASSERT_NO_FATAL_FAILURE(
                verify_generic_column(FieldType::OLAP_FIELD_TYPE_IPV6, 16, 0, 0, BIT_SHUFFLE,
                                      TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, *ip6_src,
                                      2048, 65536, true, true));

        auto uuid_vals = ColumnUUID::create();
        auto uuid_nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            uuid_vals->insert_value(static_cast<uint128_t>(i * 997) +
                                    (static_cast<uint128_t>(i + 1) << 64));
            uuid_nulls->insert_value(flags[i]);
        }
        auto uuid_src = ColumnNullable::create(std::move(uuid_vals), std::move(uuid_nulls));
        ASSERT_NO_FATAL_FAILURE(
                verify_generic_column(FieldType::OLAP_FIELD_TYPE_UUID, 16, 0, 0, BIT_SHUFFLE,
                                      TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, *uuid_src,
                                      2048, 65536, true, true));
    }

    // 6. CHAR(8): only PLAIN encodings are eligible for adaptive writes.
    //    Includes oversized garbage strings in NULL slots to verify NULL payloads are never read.
    {
        auto vals = ColumnString::create();
        auto nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            if (flags[i]) {
                std::string garbage = "oversized_null_payload_exceeding_char_length";
                vals->insert_data(garbage.data(), garbage.size());
            } else {
                std::string s = (i % 5 == 0) ? "" : fmt::format("c{}", i % 19);
                vals->insert_data(s.data(), s.size());
            }
            nulls->insert_value(flags[i]);
        }
        auto src = ColumnNullable::create(std::move(vals), std::move(nulls));
        for (auto enc : {PLAIN_ENCODING, PLAIN_ENCODING_V2, PLAIN_ENCODING_V3}) {
            SCOPED_TRACE(fmt::format("CHAR enc={}", EncodingTypePB_Name(enc)));
            ASSERT_NO_FATAL_FAILURE(verify_generic_column(
                    FieldType::OLAP_FIELD_TYPE_CHAR, 8, 0, 0, enc,
                    enc == PLAIN_ENCODING_V3 ? TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3
                                             : TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2,
                    *src, 512, 65536, true, true, /*test_only_read_offsets=*/true));
        }
    }

    // 7. VARCHAR: DICT_ENCODING with small dict_page_size so later pages overflow into
    //    PLAIN_ENCODING (V2) and PLAIN_ENCODING_V3 (V3), verifying ColumnDictI32 -> ColumnString
    //    replacement on both next_batch and read_by_rowids, plus only_read_offsets.
    {
        auto vals = ColumnString::create();
        auto nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            if (flags[i]) {
                std::string dirty = "dirty_null_str_must_not_be_stored";
                vals->insert_data(dirty.data(), dirty.size());
            } else {
                std::string s = (i % 13 == 0) ? "" : fmt::format("val_{:04d}_payload", i);
                vals->insert_data(s.data(), s.size());
            }
            nulls->insert_value(flags[i]);
        }
        auto src = ColumnNullable::create(std::move(vals), std::move(nulls));
        for (auto fmt : {TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2,
                         TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3}) {
            SCOPED_TRACE(fmt::format("VARCHAR DICT overflow fmt={}", int(fmt)));
            // Force overflow with both short and large plain gathers. A large dictionary
            // keeps all rows on a single page for the tracked codeword/length paths.
            for (auto [page_bytes, dict_bytes] :
                 {std::pair {512, 512}, std::pair {8192, 512}, std::pair {8192, 65536}}) {
                ASSERT_NO_FATAL_FAILURE(verify_generic_column(
                        FieldType::OLAP_FIELD_TYPE_VARCHAR, 64, 0, 0, DICT_ENCODING, fmt, *src,
                        page_bytes, dict_bytes, true, true, /*test_only_read_offsets=*/true,
                        /*test_dict_column_dst=*/true));
            }
        }
    }

    // 8. STRING: PLAIN_ENCODING, PLAIN_ENCODING_V2, PLAIN_ENCODING_V3 with small page_bytes
    //    exercising mid-chunk written < n page-full trimming and adaptive dense/compact switching.
    {
        auto vals = ColumnString::create();
        auto nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            std::string s = flags[i] ? std::string(100, 'X')
                                     : fmt::format("row_{:04d}_{}", i, std::string(i % 25, 'a'));
            vals->insert_data(s.data(), s.size());
            nulls->insert_value(flags[i]);
        }
        auto src = ColumnNullable::create(std::move(vals), std::move(nulls));
        for (auto enc : {PLAIN_ENCODING, PLAIN_ENCODING_V2, PLAIN_ENCODING_V3}) {
            SCOPED_TRACE(fmt::format("STRING enc={}", EncodingTypePB_Name(enc)));
            ASSERT_NO_FATAL_FAILURE(verify_generic_column(
                    FieldType::OLAP_FIELD_TYPE_STRING, 65536, 0, 0, enc,
                    enc == PLAIN_ENCODING_V3 ? TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3
                                             : TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2,
                    *src, 512, 65536, true, true, /*test_only_read_offsets=*/true));
        }
    }

    // 9. JSONB: DICT_ENCODING & PLAIN_ENCODING_V3 with invalid JSONB bytes in NULL slots.
    {
        auto vals = ColumnString::create();
        auto nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            if (flags[i]) {
                std::string bad_jsonb = "not_valid_jsonb_bytes";
                vals->insert_data(bad_jsonb.data(), bad_jsonb.size());
            } else {
                JsonBinaryValue doc;
                ASSERT_TRUE(doc.from_json_string(fmt::format(R"({{"id":{},"k":"v{}"}})", i, i % 7))
                                    .ok());
                vals->insert_data(doc.value(), doc.size());
            }
            nulls->insert_value(flags[i]);
        }
        auto src = ColumnNullable::create(std::move(vals), std::move(nulls));
        for (auto enc : {DICT_ENCODING, PLAIN_ENCODING_V3}) {
            SCOPED_TRACE(fmt::format("JSONB enc={}", EncodingTypePB_Name(enc)));
            ASSERT_NO_FATAL_FAILURE(verify_generic_column(
                    FieldType::OLAP_FIELD_TYPE_JSONB, 65536, 0, 0, enc,
                    enc == PLAIN_ENCODING_V3 ? TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3
                                             : TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2,
                    *src, 512, 65536, /*need_zone_map=*/false, true));
        }
    }
}

TEST(DenseNullMapTest, VarcharDictionarySharesEmptyCodeAcrossBatches) {
    for (bool nulls_first : {false, true}) {
        auto vals = ColumnString::create();
        auto nulls = ColumnUInt8::create();
        // verify_generic_column appends 113 rows per batch. Exercise both insertion orders,
        // including a whole batch of NULLs before we see the first real empty string.
        for (size_t i = 0; i < 226; ++i) {
            const bool is_null = (i < 113) == nulls_first;
            vals->insert_data("a", i % 2);
            nulls->insert_value(is_null);
        }
        auto src = ColumnNullable::create(std::move(vals), std::move(nulls));
        for (auto fmt : {TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2,
                         TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3}) {
            SCOPED_TRACE(fmt::format("nulls_first={} format={}", nulls_first, int(fmt)));
            ASSERT_NO_FATAL_FAILURE(verify_generic_column(
                    FieldType::OLAP_FIELD_TYPE_VARCHAR, 4, 0, 0, DICT_ENCODING, fmt, *src, 4096,
                    65536, true, true, /*test_only_read_offsets=*/false,
                    /*test_dict_column_dst=*/true));
        }
    }
}

TEST(DenseNullMapTest, DensePageRowCapOnRleBool) {
    // RlePageBuilder<BOOL>::is_page_full() checks only compressed byte length, so an all-false
    // or alternating BOOL column would otherwise cram millions of rows into one dense page.
    // Verify kMaxDensePageRows (65536) caps dense pages for mixed append() and append_nulls().
    constexpr size_t kTotal = kMaxDensePageRows + 4464;
    auto vals = ColumnUInt8::create();
    auto nulls = ColumnUInt8::create();
    vals->reserve(kTotal);
    nulls->reserve(kTotal);
    for (size_t i = 0; i < kTotal; ++i) {
        vals->insert_value(static_cast<uint8_t>(i % 7 == 0));
        nulls->insert_value(static_cast<uint8_t>(i % 5 == 0));
    }
    auto src = ColumnNullable::create(std::move(vals), std::move(nulls));

    ColumnFile col;
    col.meta.set_column_id(0);
    col.meta.set_unique_id(0);
    col.meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_BOOL));
    col.meta.set_length(1);
    col.meta.set_encoding(RLE);
    col.meta.set_compression(NO_COMPRESSION);
    col.meta.set_is_nullable(true);
    const auto path = col.dir.path() / "bool_rle";
    io::FileWriterPtr out;
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->create_file(path, &out).ok());
    ColumnWriterOptions wopts;
    wopts.enable_dense_nullmap = true;
    wopts.meta = &col.meta;
    wopts.data_page_size = 65536;
    TabletColumn schema_col(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_BOOL, true);
    std::unique_ptr<ColumnWriter> writer;
    ASSERT_TRUE(ColumnWriter::create(wopts, &schema_col, out.get(), &writer).ok());
    ASSERT_TRUE(writer->init().ok());
    ASSERT_TRUE(writer->append(*src, 0, kTotal).ok());
    ASSERT_TRUE(writer->finish().ok());
    ASSERT_TRUE(writer->write_data().ok());
    ASSERT_TRUE(writer->write_ordinal_index().ok());
    ASSERT_TRUE(out->close().ok());
    ASSERT_TRUE(fs->open_file(path, &col.file).ok());
    ASSERT_TRUE(ColumnReader::create(ColumnReaderOptions(), col.meta, kTotal, col.file, &col.reader)
                        .ok());

    std::vector<uint8_t> expected_flags(src->get_null_map_data().begin(),
                                        src->get_null_map_data().end());
    Layout layout;
    ASSERT_NO_FATAL_FAILURE(layout.measure(col, expected_flags));
    EXPECT_EQ(layout.page_is_dense, (std::vector<bool> {true, true}));
    EXPECT_EQ(layout.page_rows, (std::vector<size_t> {kMaxDensePageRows, 4464}));

    // Verify all 70000 rows read back identically (including sparse rowids across page boundary).
    OlapReaderStatistics stats;
    ColumnIteratorOptions iopts;
    iopts.file_reader = col.file.get();
    iopts.stats = &stats;
    FileColumnIterator it(col.reader);
    ASSERT_TRUE(it.init(iopts).ok());
    ASSERT_TRUE(it.seek_to_ordinal(0).ok());
    MutableColumnPtr dst = ColumnNullable::create(ColumnUInt8::create(), ColumnUInt8::create());
    for (size_t pos = 0; pos < kTotal;) {
        size_t n = std::min<size_t>(4096, kTotal - pos);
        bool has_null = false;
        ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
        ASSERT_GT(n, 0);
        pos += n;
    }
    const auto& out_nullable = assert_cast<const ColumnNullable&>(*dst);
    const auto& out_vals = assert_cast<const ColumnUInt8&>(out_nullable.get_nested_column());
    ASSERT_EQ(out_nullable.size(), kTotal);
    for (size_t i = 0; i < kTotal; ++i) {
        ASSERT_EQ(out_nullable.get_null_map_data()[i], expected_flags[i]) << i;
        if (!expected_flags[i]) {
            ASSERT_EQ(out_vals.get_data()[i], static_cast<uint8_t>(i % 7 == 0)) << i;
        }
    }

    const rowid_t ids[] = {65534, 65535, 65536, 65541};
    dst->clear();
    ASSERT_TRUE(it.read_by_rowids(ids, std::size(ids), dst).ok());
    ASSERT_EQ(out_nullable.size(), std::size(ids));
    for (size_t i = 0; i < std::size(ids); ++i) {
        ASSERT_EQ(out_nullable.get_null_map_data()[i], expected_flags[ids[i]]) << i;
        if (!expected_flags[ids[i]]) {
            ASSERT_EQ(out_vals.get_data()[i], static_cast<uint8_t>(ids[i] % 7 == 0)) << i;
        }
    }
    EXPECT_EQ(it.get_current_ordinal(), ids[std::size(ids) - 1] + 1);

    // Also test append_nulls(100000) -> page 0 caps at 65536 dense NULLs and flips to compact,
    // page 1 holds the remaining 34464 compact NULLs.
    {
        ColumnFile null_col;
        null_col.meta = col.meta;
        null_col.meta.set_encoding(RLE);
        null_col.meta.clear_value_encoding();
        null_col.meta.clear_indexes();
        const auto npath = null_col.dir.path() / "bool_rle_nulls";
        io::FileWriterPtr nout;
        ASSERT_TRUE(fs->create_file(npath, &nout).ok());
        ColumnWriterOptions nwopts;
        nwopts.enable_dense_nullmap = true;
        nwopts.meta = &null_col.meta;
        nwopts.data_page_size = 65536;
        std::unique_ptr<ColumnWriter> nwriter;
        ASSERT_TRUE(ColumnWriter::create(nwopts, &schema_col, nout.get(), &nwriter).ok());
        ASSERT_TRUE(nwriter->init().ok());
        ASSERT_TRUE(nwriter->append_nulls(100000).ok());
        ASSERT_TRUE(nwriter->finish().ok());
        ASSERT_TRUE(nwriter->write_data().ok());
        ASSERT_TRUE(nwriter->write_ordinal_index().ok());
        ASSERT_TRUE(nout->close().ok());
        ASSERT_TRUE(fs->open_file(npath, &null_col.file).ok());
        ASSERT_TRUE(ColumnReader::create(ColumnReaderOptions(), null_col.meta, 100000,
                                         null_col.file, &null_col.reader)
                            .ok());
        Layout nlayout;
        std::vector<uint8_t> all_nulls(100000, 1);
        ASSERT_NO_FATAL_FAILURE(nlayout.measure(null_col, all_nulls));
        EXPECT_EQ(nlayout.page_is_dense, (std::vector<bool> {true, false}));
        EXPECT_EQ(nlayout.page_rows,
                  (std::vector<size_t> {kMaxDensePageRows, 100000 - kMaxDensePageRows}));
    }
}

TEST(DenseNullMapTest, RowCappedPagesDoNotRetainLargeValueBuffers) {
    constexpr size_t kPages = 4;
    constexpr size_t kRows = kPages * kMaxDensePageRows;
    for (bool dict : {false, true}) {
        SCOPED_TRACE(dict ? "DICT" : "PLAIN");
        auto type = dict ? FieldType::OLAP_FIELD_TYPE_VARCHAR : FieldType::OLAP_FIELD_TYPE_TINYINT;
        ColumnFile col;
        col.meta.set_column_id(0);
        col.meta.set_unique_id(0);
        col.meta.set_type(static_cast<int32_t>(type));
        col.meta.set_length(dict ? 32 : 1);
        col.meta.set_encoding(dict ? DICT_ENCODING : PLAIN_ENCODING);
        col.meta.set_compression(NO_COMPRESSION);
        col.meta.set_is_nullable(true);
        io::FileWriterPtr out;
        ASSERT_TRUE(io::global_local_filesystem()->create_file(col.dir.path() / "data", &out).ok());
        ColumnWriterOptions opts;
        opts.enable_dense_nullmap = true;
        opts.meta = &col.meta;
        opts.data_page_size = 1024 * 1024;
        TabletColumn schema(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, type, true);
        schema.set_length(col.meta.length());
        std::unique_ptr<ColumnWriter> writer;
        ASSERT_TRUE(ColumnWriter::create(opts, &schema, out.get(), &writer).ok());
        ASSERT_TRUE(writer->init().ok());
        MutableColumnPtr values = dict ? MutableColumnPtr(ColumnString::create())
                                       : MutableColumnPtr(ColumnInt8::create());
        auto nulls = ColumnUInt8::create();
        for (size_t i = 0; i < kRows; ++i) {
            values->insert_data("x", 1);
            nulls->insert_value(i % 2);
        }
        auto src = ColumnNullable::create(std::move(values), std::move(nulls));
        ASSERT_TRUE(writer->append(*src, 0, kRows).ok());
        if (!dict) {
            // A NULL-only dense page switches to compact. The reserve hint must not
            // force the following two row caps of valid values into separate pages.
            ASSERT_TRUE(writer->append_nulls(kMaxDensePageRows).ok());
            ASSERT_TRUE(writer->append(src->get_nested_column(), 0, 2 * kMaxDensePageRows).ok());
        }
        ASSERT_TRUE(writer->finish().ok());
        // Inspect the queued allocations, not encoded lengths or the eventual file size.
        const auto& pages = static_cast<const ScalarColumnWriter&>(*writer)._pages;
        ASSERT_EQ(pages.size(), dict ? kPages : kPages + 2);
        if (!dict) {
            const auto& compact = pages.back()->footer.data_page_footer();
            EXPECT_FALSE(compact.is_dense_null());
            EXPECT_EQ(compact.num_values(), 2 * kMaxDensePageRows);
        }
        size_t retained = 0;
        size_t encoded = 0;
        for (size_t i = 0; i < kPages; ++i) {
            const auto& page = pages[i];
            ASSERT_TRUE(page->footer.data_page_footer().is_dense_null());
            ASSERT_EQ(page->footer.data_page_footer().num_values(), kMaxDensePageRows);
            ASSERT_EQ(page->data.size(), 2);
            retained += page->data[0]._capacity;
            encoded += page->data[0].slice().size;
        }
        RecordProperty(dict ? "dict_retained" : "plain_retained", std::to_string(retained));
        EXPECT_EQ(retained, encoded);
        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(out->close().ok());
    }
}

TEST(DenseNullMapTest, AdaptiveCompactReentryDoesNotOverReserve) {
    // Repeatedly toggle dense -> compact -> dense within a single flush block (4 KiB INT pages,
    // uncompressed): 1024 NULLs seal a dense page (>80% NULLs -> compact), then 1 NULL + 1024
    // values seal a compact page (<=60% NULLs -> dense). Compact nullmap OwnedSlices must stay
    // bounded rather than reserving the entire remaining batch suffix on each cycle.
    constexpr size_t kCycles = 32;
    constexpr size_t kNullsPerCycle = 1025;
    constexpr size_t kValuesPerCycle = 1024;
    constexpr size_t kTotalRows = kCycles * (kNullsPerCycle + kValuesPerCycle);

    auto src = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
    auto& vals = assert_cast<ColumnInt32&>(src->get_nested_column());
    auto& flags = src->get_null_map_data();
    vals.reserve(kTotalRows);
    flags.reserve(kTotalRows);
    for (size_t c = 0; c < kCycles; ++c) {
        for (size_t i = 0; i < kNullsPerCycle; ++i) {
            vals.insert_value(0);
            flags.push_back(1);
        }
        for (size_t i = 0; i < kValuesPerCycle; ++i) {
            vals.insert_value(static_cast<int32_t>(c * 10000 + i));
            flags.push_back(0);
        }
    }

    ColumnFile col;
    col.meta.set_column_id(0);
    col.meta.set_unique_id(0);
    col.meta.set_type(static_cast<int32_t>(FieldType::OLAP_FIELD_TYPE_INT));
    col.meta.set_length(sizeof(int32_t));
    col.meta.set_encoding(BIT_SHUFFLE);
    col.meta.set_compression(NO_COMPRESSION);
    col.meta.set_is_nullable(true);

    const auto path = col.dir.path() / "reentry";
    io::FileWriterPtr out;
    auto fs = io::global_local_filesystem();
    ASSERT_TRUE(fs->create_file(path, &out).ok());
    ColumnWriterOptions wopts;
    wopts.enable_dense_nullmap = true;
    wopts.meta = &col.meta;
    wopts.data_page_size = 4096;
    TabletColumn schema_col(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE,
                            FieldType::OLAP_FIELD_TYPE_INT, true);
    schema_col.set_length(sizeof(int32_t));
    std::unique_ptr<ColumnWriter> writer;
    ASSERT_TRUE(ColumnWriter::create(wopts, &schema_col, out.get(), &writer).ok());
    ASSERT_TRUE(writer->init().ok());
    ASSERT_TRUE(writer->append(*src, 0, kTotalRows).ok());
    ASSERT_TRUE(writer->finish().ok());

    const auto* scalar = static_cast<const ScalarColumnWriter*>(writer.get());
    size_t dense_pages = 0;
    size_t compact_pages = 0;
    size_t max_compact_nullmap_cap = 0;
    size_t total_compact_nullmap_cap = 0;
    for (const auto& page : scalar->_pages) {
        if (page->footer.data_page_footer().is_dense_null()) {
            ++dense_pages;
        } else {
            ++compact_pages;
            ASSERT_EQ(page->data.size(), 2);
            max_compact_nullmap_cap = std::max(max_compact_nullmap_cap, page->data[1]._capacity);
            total_compact_nullmap_cap += page->data[1]._capacity;
        }
    }
    EXPECT_EQ(dense_pages, kCycles);
    EXPECT_EQ(compact_pages, kCycles);
    // Each compact page encodes just two RLE runs (1 NULL + 1024 non-NULLs); without suffix
    // over-reservation each OwnedSlice stays at NullBitmapBuilder's default 512 B capacity
    // instead of reserving ~8 KiB+ for the remaining batch suffix.
    EXPECT_LE(max_compact_nullmap_cap, 512);
    EXPECT_LE(total_compact_nullmap_cap, kCycles * 512);

    ASSERT_TRUE(writer->write_data().ok());
    ASSERT_TRUE(writer->write_ordinal_index().ok());
    ASSERT_TRUE(out->close().ok());
    ASSERT_TRUE(fs->open_file(path, &col.file).ok());
    ASSERT_TRUE(
            ColumnReader::create(ColumnReaderOptions(), col.meta, kTotalRows, col.file, &col.reader)
                    .ok());

    OlapReaderStatistics stats;
    ColumnIteratorOptions iopts;
    iopts.file_reader = col.file.get();
    iopts.stats = &stats;
    FileColumnIterator it(col.reader);
    ASSERT_TRUE(it.init(iopts).ok());
    ASSERT_TRUE(it.seek_to_ordinal(0).ok());
    MutableColumnPtr dst = ColumnNullable::create(ColumnInt32::create(), ColumnUInt8::create());
    for (size_t pos = 0; pos < kTotalRows;) {
        size_t n = std::min<size_t>(4096, kTotalRows - pos);
        bool has_null = false;
        ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
        ASSERT_GT(n, 0);
        pos += n;
    }
    const auto& out_nullable = assert_cast<const ColumnNullable&>(*dst);
    const auto& out_vals = assert_cast<const ColumnInt32&>(out_nullable.get_nested_column());
    ASSERT_EQ(out_nullable.size(), kTotalRows);
    for (size_t i = 0; i < kTotalRows; ++i) {
        ASSERT_EQ(out_nullable.get_null_map_data()[i], flags[i]) << i;
        if (!flags[i]) {
            ASSERT_EQ(out_vals.get_data()[i], vals.get_data()[i]) << i;
        }
    }
}

TEST(DenseNullMapTest, CharPlainReusesPreparedCells) {
    // CHAR(255) fits ~16 non-NULL padded values per 4 KiB plain page. Both alternating-NULL
    // and all-valid batches split across >100 dense pages in a single append().
    constexpr int32_t kCharLen = 255;
    constexpr size_t kRows = ScalarColumnWriter::kDenseChunkRows;
    for (auto [encoding, pattern] :
         {std::pair {PLAIN_ENCODING, ALTERNATING}, std::pair {PLAIN_ENCODING, VALID},
          std::pair {PLAIN_ENCODING_V3, ALTERNATING}, std::pair {PLAIN_ENCODING_V3, VALID},
          std::pair {DICT_ENCODING, LONG_RUN}}) {
        SCOPED_TRACE(EncodingTypePB_Name(encoding));
        // Overflow the VARCHAR dictionary on the first value. Each subsequent group
        // fills a dense plain page with >80% NULLs, then recovers via a compact page.
        const bool fallback = encoding == DICT_ENCODING;
        const auto type =
                fallback ? FieldType::OLAP_FIELD_TYPE_VARCHAR : FieldType::OLAP_FIELD_TYPE_CHAR;
        auto src = ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
        auto& strings = assert_cast<ColumnString&>(src->get_nested_column());
        auto& flags = src->get_null_map_data();
        flags.reserve(kRows);
        std::vector<std::string> expected(kRows);
        for (size_t i = 0; i < kRows; ++i) {
            const bool is_null =
                    (pattern == ALTERNATING && (i & 1) != 0) ||
                    (pattern == LONG_RUN && i != 0 && (i % 128 < 96 || i % 128 == 120));
            flags.push_back(is_null ? 1 : 0);
            if (is_null) {
                // Intentionally place an oversized payload in a NULL slot to confirm
                // CHAR padding never inspects NULL rows across page splits.
                std::string garbage(kCharLen + 32, 'x');
                strings.insert_data(garbage.data(), garbage.size());
            } else {
                expected[i] = fmt::format("char_row_{:06d}", i);
                if (fallback) {
                    expected[i].resize(kCharLen, 'x');
                }
                strings.insert_data(expected[i].data(), expected[i].size());
            }
        }

        ColumnFile col;
        col.meta.set_column_id(0);
        col.meta.set_unique_id(0);
        col.meta.set_type(static_cast<int32_t>(type));
        col.meta.set_length(kCharLen);
        col.meta.set_encoding(encoding);
        col.meta.set_compression(LZ4F);
        col.meta.set_is_nullable(true);

        const auto path = col.dir.path() / "strings";
        io::FileWriterPtr out;
        auto fs = io::global_local_filesystem();
        ASSERT_TRUE(fs->create_file(path, &out).ok());
        ColumnWriterOptions wopts;
        wopts.enable_dense_nullmap = true;
        wopts.meta = &col.meta;
        wopts.data_page_size = 4096;
        if (fallback) {
            wopts.dict_page_size = 128;
        }
        wopts.need_zone_map = true;
        TabletColumn schema_col(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, type, true);
        schema_col.set_length(kCharLen);
        std::unique_ptr<ColumnWriter> writer;
        ASSERT_TRUE(ColumnWriter::create(wopts, &schema_col, out.get(), &writer).ok());
        ASSERT_TRUE(writer->init().ok());
        ASSERT_TRUE(writer->append(*src, 0, kRows).ok());
        ASSERT_TRUE(writer->finish().ok());

        const auto* scalar = static_cast<const ScalarColumnWriter*>(writer.get());
        // A second conversion of any shorter suffix would resize the cell buffer.
        EXPECT_EQ(scalar->_buffers.cells.size(), kRows);
        size_t recoveries = 0;
        bool dense = true;
        for (const auto& page : scalar->_pages) {
            const bool next = page->footer.data_page_footer().is_dense_null();
            recoveries += !dense && next;
            dense = next;
            if (!fallback) {
                EXPECT_TRUE(dense);
            }
            if (pattern == VALID) {
                EXPECT_EQ(page->footer.data_page_footer().nullmap_size(), 0);
            }
        }

        if (fallback) {
            EXPECT_GT(recoveries, 1);
        } else {
            EXPECT_GT(scalar->_pages.size(), 100);
        }

        ASSERT_TRUE(writer->write_data().ok());
        ASSERT_TRUE(writer->write_ordinal_index().ok());
        ASSERT_TRUE(writer->write_zone_map().ok());
        ASSERT_TRUE(out->close().ok());
        ASSERT_TRUE(fs->open_file(path, &col.file).ok());
        ASSERT_TRUE(
                ColumnReader::create(ColumnReaderOptions(), col.meta, kRows, col.file, &col.reader)
                        .ok());

        OlapReaderStatistics stats;
        ColumnIteratorOptions iopts;
        iopts.file_reader = col.file.get();
        iopts.stats = &stats;
        FileColumnIterator it(col.reader);
        ASSERT_TRUE(it.init(iopts).ok());
        ASSERT_TRUE(it.seek_to_ordinal(0).ok());
        MutableColumnPtr dst =
                ColumnNullable::create(ColumnString::create(), ColumnUInt8::create());
        for (size_t pos = 0; pos < kRows;) {
            size_t n = std::min<size_t>(512, kRows - pos);
            bool has_null = false;
            ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
            ASSERT_GT(n, 0);
            pos += n;
        }
        const auto& out_nullable = assert_cast<const ColumnNullable&>(*dst);
        const auto& out_strings =
                assert_cast<const ColumnString&>(out_nullable.get_nested_column());
        ASSERT_EQ(out_nullable.size(), kRows);
        for (size_t i = 0; i < kRows; ++i) {
            ASSERT_EQ(out_nullable.get_null_map_data()[i], flags[i]) << i;
            if (!flags[i]) {
                ASSERT_EQ(out_strings.get_data_at(i).to_string_view(), expected[i]) << i;
            }
        }
    }
}

template <typename T>
void bench_read(const ColumnFile& col, const std::vector<uint8_t>& flags,
                const std::vector<rowid_t>& sparse, bool hashed, const std::string& label) {
    for (int mode = 0; mode < 3; ++mode) {
        // Bypass BE page cache, then warm LRU-K twice and measure with a new iterator.
        for (int pass = 0; pass < 4; ++pass) {
            OlapReaderStatistics stats;
            ColumnIteratorOptions options;
            options.file_reader = col.file.get();
            options.stats = &stats;
            options.use_page_cache = pass != 0;
            FileColumnIterator it(col.reader);
            ASSERT_TRUE(it.init(options).ok());
            if (mode == 1) {
                it._meta_read_mode = ColumnIterator::MetaReadMode::NULL_MAP_ONLY;
            }
            MutableColumnPtr dst =
                    ColumnNullable::create(Numbers<T>::create(), ColumnUInt8::create());
            dst->reserve(flags.size());
            Timer timer;
            if (mode == 2) {
                ASSERT_TRUE(it.read_by_rowids(sparse.data(), sparse.size(), dst).ok());
            } else {
                ASSERT_TRUE(it.seek_to_ordinal(0).ok());
                for (size_t pos = 0; pos < flags.size();) {
                    size_t n = std::min(size_t(4096), flags.size() - pos);
                    bool has_null = false;
                    ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
                    ASSERT_GT(n, 0);
                    pos += n;
                }
            }
            auto time = timer.elapsed();
            const auto& output = assert_cast<const ColumnNullable&>(*dst);
            const auto& data =
                    assert_cast<const Numbers<T>&>(output.get_nested_column()).get_data();
            ASSERT_EQ(output.size(), mode == 2 ? sparse.size() : flags.size());
            ASSERT_EQ(output.size(), data.size());
            ASSERT_EQ(output.size(), output.get_null_map_data().size());
            for (size_t i = 0; i < data.size(); ++i) {
                const size_t row = mode == 2 ? sparse[i] : i;
                ASSERT_EQ(output.get_null_map_data()[i], flags[row]);
                if (!flags[row] || mode == 1) {
                    ASSERT_EQ(data[i], mode == 1 ? 0 : value<T>(row, hashed));
                }
            }
            if (pass == 0 || pass == 3) {
                ASSERT_GT(stats.total_pages_num, 0);
                ASSERT_EQ(stats.cached_pages_num, pass ? stats.total_pages_num : 0);
                fmt::print("NULLMAP_READ,{},{},{},{},{},{}\n", label, mode, int(pass != 0), time,
                           stats.cached_pages_num, stats.total_pages_num);
            }
        }
    }
}

template <typename T>
void benchmark() {
    constexpr size_t rows = 1'000'000;
    std::vector<rowid_t> sparse;
    for (size_t i = 0; i < rows; i += 97) {
        sparse.push_back(static_cast<rowid_t>(i));
    }
    for (auto pattern : {VALID, ALL_NULL, LOW, HIGH, RANDOM_HALF, ALTERNATING, LONG_RUN}) {
        auto flags = make_flags(pattern, rows);
        for (bool hashed : {false, true}) {
            auto source = input<T>(flags, hashed);
            for (bool indexes : {false, true}) {
                for (auto compression : {NO_COMPRESSION, LZ4F}) {
                    for (int sample = -2; sample < 7; ++sample) {
                        // Two warmups, then seven interleaved AB/BA samples.
                        for (int order = 0; order < 2; ++order) {
                            const bool dense = (sample + order + 2) % 2 != 0;
                            auto label = fmt::format("{},{},{},{},{},{},{}", sizeof(T),
                                                     int(pattern), int(hashed), int(indexes),
                                                     int(compression), sample, int(dense));
                            ColumnFile col;
                            auto st =
                                    col.write<T>(*source, dense, compression, indexes, 65536, true);
                            ASSERT_TRUE(st.ok()) << st;
                            Layout layout;
                            ASSERT_NO_FATAL_FAILURE(layout.measure(col, flags));
                            fmt::print("NULLMAP_WRITE,{},{},{},{},{},{},{},{},{}\n", label,
                                       col.time, layout.values, layout.flags, layout.physical,
                                       layout.pages, layout.compressed_pages, col.scratch,
                                       col.file->size());
                            ASSERT_NO_FATAL_FAILURE(
                                    bench_read<T>(col, flags, sparse, hashed, label));
                        }
                    }
                }
            }
        }
    }
}

DORIS_TEST_SUITE_CONFIG(DenseNullMapPerfTest) {
    config::disable_storage_page_cache = false;
}

TEST(DenseNullMapPerfTest, CompareLayouts) {
    const auto* run = std::getenv("DORIS_RUN_NULLMAP_AB");
    if (!run || std::string_view(run) != "1") {
        GTEST_SKIP() << "Set DORIS_RUN_NULLMAP_AB=1 in a Release UT build";
    }
    ASSERT_NO_FATAL_FAILURE(benchmark<int32_t>());
    ASSERT_NO_FATAL_FAILURE(benchmark<int64_t>());
}

TEST(DenseNullMapPerfTest, CompareExtendedTypes) {
    const auto* run = std::getenv("DORIS_RUN_NULLMAP_AB");
    if (!run || std::string_view(run) != "1") {
        GTEST_SKIP() << "Set DORIS_RUN_NULLMAP_AB=1 in a Release UT build";
    }
    constexpr size_t rows = 1'000'000;
    std::vector<rowid_t> sparse;
    for (size_t i = 0; i < rows; i += 97) {
        sparse.push_back(static_cast<rowid_t>(i));
    }

    auto run_case = [&](std::string_view name, FieldType ft, int32_t length,
                        EncodingTypePB value_enc, TabletStorageFormatPB fmt,
                        const std::function<ColumnNullable::MutablePtr(
                                const std::vector<uint8_t>&)>& build_src) {
        for (auto pattern : {VALID, ALL_NULL, LOW, HIGH, RANDOM_HALF, ALTERNATING}) {
            auto flags = make_flags(pattern, rows);
            auto source = build_src(flags);
            for (int sample = -2; sample < 7; ++sample) {
                for (int order = 0; order < 2; ++order) {
                    const bool dense = ((sample + order + 2) % 2) != 0;
                    ColumnFile col;
                    col.meta.set_column_id(0);
                    col.meta.set_unique_id(0);
                    col.meta.set_type(static_cast<int32_t>(ft));
                    col.meta.set_length(length);
                    col.meta.set_encoding(value_enc);
                    col.meta.set_compression(LZ4F);
                    col.meta.set_is_nullable(true);
                    const auto path = col.dir.path() / "data";
                    io::FileWriterPtr out;
                    auto fs = io::global_local_filesystem();
                    ASSERT_TRUE(fs->create_file(path, &out).ok());
                    ColumnWriterOptions wopts;
                    wopts.enable_dense_nullmap = dense;
                    wopts.meta = &col.meta;
                    wopts.data_page_size = 65536;
                    wopts.need_zone_map = true;
                    wopts.storage_format = fmt;
                    TabletColumn tc(FieldAggregationMethod::OLAP_FIELD_AGGREGATION_NONE, ft, true);
                    tc.set_length(length);
                    std::unique_ptr<ColumnWriter> writer;
                    ASSERT_TRUE(ColumnWriter::create(wopts, &tc, out.get(), &writer).ok());
                    ASSERT_TRUE(writer->init().ok());
                    Timer wtimer;
                    for (size_t pos = 0; pos < rows; pos += 4096) {
                        ASSERT_TRUE(writer->append(*source, pos, std::min<size_t>(4096, rows - pos))
                                            .ok());
                    }
                    ASSERT_TRUE(writer->finish().ok());
                    ASSERT_TRUE(writer->write_data().ok());
                    ASSERT_TRUE(writer->write_ordinal_index().ok());
                    ASSERT_TRUE(writer->write_zone_map().ok());
                    ASSERT_TRUE(out->close().ok());
                    auto wtime = wtimer.elapsed();
                    ASSERT_TRUE(fs->open_file(path, &col.file).ok());
                    auto read_meta = col.meta;
                    for (int i = 0; i < read_meta.indexes_size(); ++i) {
                        if (read_meta.indexes(i).type() == ZONE_MAP_INDEX) {
                            read_meta.mutable_indexes()->DeleteSubrange(i, 1);
                            break;
                        }
                    }
                    ASSERT_TRUE(ColumnReader::create(ColumnReaderOptions(), read_meta, rows,
                                                     col.file, &col.reader)
                                        .ok());
                    auto label = fmt::format("{},{},{},{}", name, int(pattern), sample, int(dense));
                    fmt::print("EXT_WRITE,{},{},{}\n", label, wtime, col.file->size());

                    if (sample == -2) {
                        Layout layout;
                        ASSERT_NO_FATAL_FAILURE(layout.measure(col, flags));
                        ASSERT_EQ(layout.dense_pages > 0, dense);
                        fmt::print("EXT_LAYOUT,{},{},{},{}\n", label, layout.pages,
                                   layout.dense_pages, layout.flags);
                    }
                    for (int mode : {0, 1, 2}) {
                        for (int pass = 0; pass < 4; ++pass) {
                            OlapReaderStatistics stats;
                            ColumnIteratorOptions iopts;
                            iopts.file_reader = col.file.get();
                            iopts.stats = &stats;
                            iopts.use_page_cache = (pass != 0);
                            FileColumnIterator it(col.reader);
                            ASSERT_TRUE(it.init(iopts).ok());
                            if (mode == 1) {
                                it._meta_read_mode = ColumnIterator::MetaReadMode::NULL_MAP_ONLY;
                            }
                            MutableColumnPtr dst = source->clone_empty();
                            dst->reserve(mode == 2 ? sparse.size() : rows);
                            Timer rtimer;
                            if (mode == 2) {
                                ASSERT_TRUE(
                                        it.read_by_rowids(sparse.data(), sparse.size(), dst).ok());
                            } else {
                                ASSERT_TRUE(it.seek_to_ordinal(0).ok());
                                for (size_t pos = 0; pos < rows;) {
                                    size_t n = std::min<size_t>(4096, rows - pos);
                                    bool has_null = false;
                                    ASSERT_TRUE(it.next_batch(&n, dst, &has_null).ok());
                                    ASSERT_GT(n, 0);
                                    pos += n;
                                }
                            }
                            auto rtime = rtimer.elapsed();
                            ASSERT_EQ(dst->size(), mode == 2 ? sparse.size() : rows);
                            // Check the first warmup outside the timed region for both cache paths.
                            if (sample == -2 && (pass == 0 || pass == 3)) {
                                const auto& result = assert_cast<const ColumnNullable&>(*dst);
                                for (size_t i = 0; i < result.size(); ++i) {
                                    const auto row = mode == 2 ? sparse[i] : i;
                                    ASSERT_EQ(result.is_null_at(i), flags[row] != 0) << row;
                                    if (mode != 1 && !flags[row]) {
                                        ASSERT_EQ(result.get_nested_column().get_data_at(i),
                                                  source->get_nested_column().get_data_at(row))
                                                << row;
                                    }
                                }
                            }
                            if (pass == 0 || pass == 3) {
                                fmt::print("EXT_READ,{},{},{},{}\n", label, mode, int(pass != 0),
                                           rtime);
                            }
                        }
                    }
                }
            }
        }
    };

    // V3 INT + PLAIN_ENCODING
    run_case("int_plain_v3", FieldType::OLAP_FIELD_TYPE_INT, 4, PLAIN_ENCODING,
             TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V3, [](const std::vector<uint8_t>& f) {
                 auto vals = ColumnInt32::create();
                 auto nulls = ColumnUInt8::create();
                 vals->reserve(f.size());
                 nulls->reserve(f.size());
                 for (size_t i = 0; i < f.size(); ++i) {
                     vals->insert_value(static_cast<int32_t>(i * 2654435761ULL % 1000003));
                     nulls->insert_value(f[i]);
                 }
                 return ColumnNullable::create(std::move(vals), std::move(nulls));
             });

    // V2 DOUBLE + BIT_SHUFFLE
    run_case("double_bs_v2", FieldType::OLAP_FIELD_TYPE_DOUBLE, 8, BIT_SHUFFLE,
             TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, [](const std::vector<uint8_t>& f) {
                 auto vals = ColumnFloat64::create();
                 auto nulls = ColumnUInt8::create();
                 vals->reserve(f.size());
                 nulls->reserve(f.size());
                 for (size_t i = 0; i < f.size(); ++i) {
                     vals->insert_value(static_cast<double>(i % 10000) * 0.25);
                     nulls->insert_value(f[i]);
                 }
                 return ColumnNullable::create(std::move(vals), std::move(nulls));
             });

    // Same cardinality for VARCHAR and CHAR; CHAR pads non-NULL words before encoding.
    auto dict_input = [](const std::vector<uint8_t>& f) {
        std::vector<std::string> dict;
        dict.reserve(128);
        for (size_t k = 0; k < 128; ++k) {
            dict.push_back(fmt::format("city_{:03d}_region", k));
        }
        auto vals = ColumnString::create();
        auto nulls = ColumnUInt8::create();
        vals->reserve(f.size());
        nulls->reserve(f.size());
        for (size_t i = 0; i < f.size(); ++i) {
            const auto& s = dict[(i * 2654435761ULL) & 127];
            vals->insert_data(s.data(), s.size());
            nulls->insert_value(f[i]);
        }
        return ColumnNullable::create(std::move(vals), std::move(nulls));
    };
    run_case("varchar_dict_v2", FieldType::OLAP_FIELD_TYPE_VARCHAR, 32, DICT_ENCODING,
             TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, dict_input);
    run_case("char_plain_v2", FieldType::OLAP_FIELD_TYPE_CHAR, 32, PLAIN_ENCODING,
             TabletStorageFormatPB::TABLET_STORAGE_FORMAT_V2, dict_input);
}
} // namespace doris::segment_v2::dense_nullmap_test
