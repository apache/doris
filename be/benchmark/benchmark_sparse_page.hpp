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

#pragma once

#include <benchmark/benchmark.h>
#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cstring>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <vector>

#include "core/column/column_vector.h"
#include "storage/segment/page_decoder.h"
#include "storage/segment/page_io.h"
#include "storage/segment/plain_page.h"
#include "storage/segment/rle_page.h"
#include "storage/segment/sparse_page.h"
#include "util/block_compression.h"

namespace doris::segment_v2 {
namespace {

// Metadata benchmark: nullable cases append identical packed double payloads
// to each layout. The column-file tests separately cover the actual value
// codecs (bitshuffle, dictionary and binary plain) and their pre-decoders.
struct SparseBenchmarkInput {
    uint32_t rows;
    std::vector<uint8_t> map;
    std::string payload;
    bool nullable;
    SparseBenchmarkInput(int per_mille, bool clustered, bool is_nullable, uint32_t num_rows)
            : rows(num_rows), map(rows, is_nullable ? 1 : 0), nullable(is_nullable) {
        std::vector<uint32_t> order(rows);
        std::iota(order.begin(), order.end(), 0);
        std::mt19937 random(20261208);
        if (!clustered) {
            std::shuffle(order.begin(), order.end(), random);
        }
        for (size_t i = 0; i < rows * per_mille / 1000; ++i) {
            map[order[i]] = !nullable;
        }
        if (nullable) {
            for (uint32_t row = 0; row < rows; ++row) {
                if (!map[row]) {
                    double value = row * 0.125;
                    payload.append(reinterpret_cast<const char*>(&value), sizeof(value));
                }
            }
        }
    }
};

struct SparseBenchmarkPage {
    std::string raw;
    OwnedSlice compressed;
    PageFooterPB footer;
    bool sparse = false;
    size_t payload_size = 0;
    Slice stored() const { return compressed.slice().empty() ? Slice(raw) : compressed.slice(); }
    size_t bytes()
            const { // Page footer length + CRC, plus sparse_value_encoding once for this column.
        return stored().size + footer.ByteSizeLong() + 8 + (sparse ? 3 : 0);
    }
};

SparseBenchmarkPage sparse_benchmark_encode(const SparseBenchmarkInput& input, int layout,
                                            BlockCompressionCodec* codec) {
    SparseBenchmarkPage page;
    page.payload_size = input.payload.size();
    page.footer.set_type(DATA_PAGE);
    auto* data = page.footer.mutable_data_page_footer();
    data->set_first_ordinal(0);
    data->set_num_values(input.rows);
    faststring map;
    SparsePageBuilder builder(65536);
    if (layout == 1) {
        if (!input.nullable) {
            map.resize(4);
            encode_fixed32_le(map.data(), input.rows);
        }
        map.append(input.map.data(), input.map.size());
    } else {
        RleEncoder<bool> encoder(&map, 1);
        if (!input.nullable) {
            encoder.Reserve(4, 0);
        }
        if (input.nullable) {
            // Nullable column append finds equal NULL-map runs before calling
            // NullBitmapBuilder::add_run. Match that path instead of measuring
            // one RLE Put per logical row for an all-NULL page.
            size_t row = 0;
            while (row < input.rows) {
                bool value = input.map[row];
                const auto* end = static_cast<const uint8_t*>(
                        memchr(input.map.data() + row, !value, input.rows - row));
                size_t count = end == nullptr ? input.rows - row : end - input.map.data() - row;
                if (layout == 2 && !value) {
                    builder.add_non_nulls(row, count);
                }
                encoder.Put(value, count);
                row += count;
            }
        } else {
            if (layout == 2) {
                builder.add_bools(0, input.map.data(), input.rows);
            }
            for (auto value : input.map) {
                encoder.Put(value);
            }
        }
        encoder.Flush();
        if (!input.nullable) {
            encode_fixed32_le(map.data(), input.rows);
        }
    }
    data->set_nullmap_size(input.nullable ? cast_set<uint32_t>(map.size()) : 0);
    OwnedSlice positions;
    page.sparse = layout == 2 && builder.finish(data, map.size(), input.nullable, &positions);
    const Slice flags = page.sparse ? positions.slice() : Slice(map);
    page.raw = input.payload;
    page.raw.append(flags.data, flags.size);
    page.footer.set_uncompressed_size(cast_set<uint32_t>(page.raw.size()));
    auto status = PageIO::compress_page_body(codec, 0.1, {Slice(page.raw)}, &page.compressed);
    DORIS_CHECK(status.ok()) << status;
    return page;
}

std::unique_ptr<PageDecoder> sparse_benchmark_bool_decoder(const SparseBenchmarkPage& page,
                                                           int layout) {
    std::unique_ptr<PageDecoder> decoder;
    if (page.sparse) {
        auto status = create_sparse_bool_decoder(
                Slice(page.raw), cast_set<uint32_t>(page.footer.data_page_footer().num_values()),
                &decoder);
        DORIS_CHECK(status.ok()) << status;
    } else {
        if (layout == 1) {
            decoder = std::make_unique<PlainPageDecoder<FieldType::OLAP_FIELD_TYPE_BOOL>>(
                    Slice(page.raw), PageDecoderOptions());
        } else {
            decoder = std::make_unique<RlePageDecoder<FieldType::OLAP_FIELD_TYPE_BOOL>>(
                    Slice(page.raw), PageDecoderOptions());
        }
        auto status = decoder->init();
        DORIS_CHECK(status.ok()) << status;
    }
    return decoder;
}

// operation: 0 encode+compress; 1 hot full decode; 2 hot rowid decode;
// 3 cold local file read+decompress (Linux page cache evicted for this file only).
void BM_sparse_page(benchmark::State& state) {
    const int layout = cast_set<int>(state.range(0));
    const bool nullable = state.range(1);
    const int density = cast_set<int>(state.range(2));
    const bool clustered = state.range(3);
    const auto compression = static_cast<CompressionTypePB>(state.range(4));
    const int operation = cast_set<int>(state.range(5));
    SparseBenchmarkInput input(density, clustered, nullable, cast_set<uint32_t>(state.range(6)));
    BlockCompressionCodec* codec = nullptr;
    auto status = get_block_compression_codec(compression, &codec);
    DORIS_CHECK(status.ok()) << status;
    auto page = sparse_benchmark_encode(input, layout, codec);
    MutableColumnPtr output = ColumnUInt8::create();
    std::vector<rowid_t> rowids;
    for (uint32_t i = 0; i < input.rows; i += 137) {
        rowids.emplace_back(i);
    }
    std::unique_ptr<PageDecoder> decoder;
    SparsePositions positions;
    if (!nullable) {
        decoder = sparse_benchmark_bool_decoder(page, layout);
    } else if (page.sparse) {
        status = positions.init(
                Slice(page.raw.data() + page.payload_size, page.raw.size() - page.payload_size),
                input.rows);
        DORIS_CHECK(status.ok()) << status;
    }
    char file_name[] = "/tmp/doris-sparse-benchmark-XXXXXX";
    int fd = -1;
    std::string disk_buffer(page.stored().size, 0);
    std::string decoded_buffer(page.raw.size(), 0);
    if (operation == 3) {
        fd = mkstemp(file_name);
        DORIS_CHECK_GE(fd, 0);
        DORIS_CHECK_EQ(write(fd, page.stored().data, page.stored().size), page.stored().size);
        DORIS_CHECK_EQ(fsync(fd), 0);
    }
    for (auto _ : state) {
        if (operation == 0) {
            auto encoded = sparse_benchmark_encode(input, layout, codec);
            auto* data = encoded.stored().data;
            benchmark::DoNotOptimize(data);
        } else if (operation == 3) {
#if defined(POSIX_FADV_DONTNEED)
            state.PauseTiming();
            DORIS_CHECK_EQ(posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED), 0);
            state.ResumeTiming();
#endif
            DORIS_CHECK_EQ(pread(fd, disk_buffer.data(), disk_buffer.size(), 0),
                           disk_buffer.size());
            if (!page.compressed.slice().empty()) {
                Slice decoded(decoded_buffer);
                status = codec->decompress(Slice(disk_buffer), &decoded);
                DORIS_CHECK(status.ok()) << status;
            }
            benchmark::DoNotOptimize(disk_buffer);
        } else if (!nullable) {
            output->clear();
            status = decoder->seek_to_position_in_page(0);
            DORIS_CHECK(status.ok()) << status;
            size_t count = operation == 1 ? input.rows : rowids.size();
            status = operation == 1 ? decoder->next_batch(&count, output)
                                    : decoder->read_by_rowids(rowids.data(), 0, &count, output);
            DORIS_CHECK(status.ok()) << status;
            benchmark::DoNotOptimize(output);
        } else {
            auto& values = assert_cast<ColumnUInt8&>(*output).get_data();
            values.resize(operation == 1 ? input.rows : rowids.size());
            const Slice map(page.raw.data() + page.payload_size,
                            page.raw.size() - page.payload_size);
            if (layout == 1) {
                if (operation == 1) {
                    memcpy(values.data(), map.data, input.rows);
                } else {
                    for (size_t i = 0; i < rowids.size(); ++i) {
                        values[i] = map.data[rowids[i]];
                    }
                }
            } else if (page.sparse) {
                positions.seek(0);
                if (operation == 1) {
                    positions.decode(values.data(), input.rows, true);
                } else {
                    positions.gather(rowids.data(), 0, rowids.size(), values.data(), true);
                }
            } else {
                RleDecoder<bool> rle(reinterpret_cast<const uint8_t*>(map.data),
                                     cast_set<int>(map.size), 1);
                if (operation == 1) {
                    size_t row = 0;
                    while (row < input.rows) {
                        bool value = false;
                        auto count = rle.GetNextRun(&value, input.rows - row);
                        DORIS_CHECK_GT(count, 0);
                        memset(values.data() + row, value, count);
                        row += count;
                    }
                } else {
                    size_t current = 0;
                    for (size_t i = 0; i < rowids.size(); ++i) {
                        rle.Skip(rowids[i] - current);
                        bool value = false;
                        DORIS_CHECK(rle.Get(&value));
                        values[i] = value;
                        current = rowids[i] + 1;
                    }
                }
            }
            benchmark::DoNotOptimize(values);
        }
        benchmark::ClobberMemory();
    }
    if (fd >= 0) {
        DORIS_CHECK_EQ(close(fd), 0);
        DORIS_CHECK_EQ(unlink(file_name), 0);
    }
    state.counters["disk_bytes"] = page.bytes();
    state.counters["sparse"] = page.sparse;
    state.counters["payload_bytes"] = page.payload_size;
    state.SetItemsProcessed(state.iterations() * (operation == 2 ? rowids.size() : input.rows));
}

void sparse_benchmark_arguments(benchmark::internal::Benchmark* benchmark) {
#if defined(POSIX_FADV_DONTNEED)
    constexpr int operations[] = {0, 1, 2, 3};
#else
    constexpr int operations[] = {0, 1, 2};
#endif
    for (int layout : {0, 1, 2}) {
        for (int nullable : {0, 1}) {
            for (int density : {0, 1, 10, 50, 100, 500}) {
                for (int clustered : {0, 1}) {
                    for (int codec : {int(NO_COMPRESSION), int(LZ4F), int(ZSTD)}) {
                        for (int operation : operations) {
                            benchmark->Args({layout, nullable, density, clustered, codec, operation,
                                             32768});
                            if (!clustered && density == 10) {
                                benchmark->Args({layout, nullable, density, clustered, codec,
                                                 operation, 131072});
                            }
                        }
                    }
                }
            }
        }
    }
}

BENCHMARK(BM_sparse_page)
        ->Name("sparse_page")
        ->Apply(sparse_benchmark_arguments)
        ->ArgNames({"layout", "nullable", "per_mille", "clustered", "codec", "operation", "rows"})
        ->UseRealTime();

} // namespace
} // namespace doris::segment_v2
