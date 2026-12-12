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

#ifdef __linux__
#include <sys/mman.h>
#include <sys/stat.h>
#endif
#include <fcntl.h>
#include <unistd.h>

#include <chrono>
#include <ctime>
#include <optional>
#include <system_error>

#include "benchmark_parquet_reader.hpp"
#include "parquet_reader_boundary_cases.h"
#include "util/defer_op.h"

namespace doris::parquet_benchmark::boundary {

static_assert(ROWS == reader_detail::READER_ROWS &&
              GROUP_ROWS == reader_detail::READER_ROW_GROUP_ROWS);

inline double column_value(const Case& c, int col, size_t row) {
    if (c.stage == Stage::PREDICATE_LIMIT) {
        return col == 0 ? !predicate_matches(c, row) : static_cast<double>(row);
    }
    // A periodic payload cannot distinguish rows separated by a full period.
    if (col == c.row_id_column) {
        return static_cast<double>(row);
    }
    if (c.stage == Stage::PROJECT) {
        return static_cast<double>(row % 100 + col);
    }
    return static_cast<double>(row % 100) + (c.physical == ValueType::DOUBLE ? 0.25 : 0.0);
}

template <typename Builder, typename T>
inline std::shared_ptr<arrow::Array> make_values(const Case& c, int col) {
    Builder builder;
    PARQUET_THROW_NOT_OK(builder.Reserve(ROWS));
    for (size_t row = 0; row < ROWS; ++row) {
        if ((col == 0 || c.stage != Stage::PREDICATE_LIMIT) && is_null(c, row)) {
            PARQUET_THROW_NOT_OK(builder.AppendNull());
        } else {
            PARQUET_THROW_NOT_OK(builder.Append(static_cast<T>(column_value(c, col, row))));
        }
    }
    return builder.Finish().ValueOrDie();
}

inline ::parquet::Compression::type compression(Codec codec) {
    switch (codec) {
    case Codec::NONE:
        return ::parquet::Compression::UNCOMPRESSED;
    case Codec::SNAPPY:
        return ::parquet::Compression::SNAPPY;
    case Codec::ZSTD:
        return ::parquet::Compression::ZSTD;
    }
    throw std::logic_error("unknown boundary benchmark codec");
}

inline ReaderScenario reader_scenario(const Case& c) {
    return {.operation = c.stage == Stage::PREDICATE_LIMIT ? ReaderOperation::PREDICATE_SCAN
                                                           : ReaderOperation::FULL_SCAN,
            .encoding =
                    c.physical == ValueType::DOUBLE ? Encoding::BYTE_STREAM_SPLIT : Encoding::PLAIN,
            .null_percent = 0,
            .null_pattern = Pattern::ALTERNATING,
            .selectivity_percent = 1,
            .projection = Projection::PREDICATE_PROJECTED,
            .schema_width = c.width,
            .predicate_position = 0};
}

inline std::filesystem::path fixture(const Case& c) {
    const auto dir = std::filesystem::temp_directory_path() / "doris_parquet_reader_benchmark";
    // Include the row-ID column in the cache key so old periodic fixtures cannot be reused.
    const auto version = c.row_id_column == -1 ? "v1" : fmt::format("v2_rowid{}", c.row_id_column);
    const auto path =
            dir / fmt::format("boundary_{}_{}_{}_{}_{}_{}_{}_{}_{}.parquet", version, c.width,
                              static_cast<int>(c.physical), static_cast<int>(c.codec),
                              static_cast<int>(c.nulls), c.null_percent, c.pass_percent, c.front,
                              c.stage == Stage::PROJECT);
    if (!std::filesystem::exists(path)) {
        std::filesystem::create_directories(dir);
        const auto tmp = path.string() + "." + std::to_string(getpid()) + ".tmp";
        std::vector<std::shared_ptr<arrow::Field>> fields;
        std::vector<std::shared_ptr<arrow::Array>> columns;
        for (int col = 0; col < c.width; ++col) {
            if (col > 0 && col != c.row_id_column && c.stage != Stage::PREDICATE_LIMIT &&
                c.stage != Stage::PROJECT) {
                columns.push_back(columns.front());
            } else {
                switch (c.physical) {
                case ValueType::INT32:
                    columns.push_back(make_values<arrow::Int32Builder, int32_t>(c, col));
                    break;
                case ValueType::INT64:
                    columns.push_back(make_values<arrow::Int64Builder, int64_t>(c, col));
                    break;
                case ValueType::DOUBLE:
                    columns.push_back(make_values<arrow::DoubleBuilder, double>(c, col));
                    break;
                default:
                    throw std::logic_error("unsupported benchmark value type");
                }
            }
            fields.push_back(arrow::field("c" + std::to_string(col), columns.back()->type()));
        }
        auto table = arrow::Table::Make(arrow::schema(fields), columns);
        // A failed write or rename can strand a PID-specific file that later runs never reuse.
        bool published = false;
        Defer cleanup_tmp {[&] {
            if (!published) {
                std::error_code ignored;
                std::filesystem::remove(tmp, ignored);
            }
        }};
        reader_detail::write_reader_fixture(tmp, *table, reader_scenario(c).encoding,
                                            compression(c.codec));
        std::filesystem::rename(tmp, path);
        published = true;
    }
    reader_detail::verify_fixture_encoding(path, reader_scenario(c));
    const auto metadata = ::parquet::ParquetFileReader::OpenFile(path.string(), false)->metadata();
    if (metadata->num_row_groups() != ROWS / GROUP_ROWS) {
        throw std::runtime_error("unexpected row group count");
    }
    for (int group = 0; group < metadata->num_row_groups(); ++group) {
        const auto rg = metadata->RowGroup(group);
        if (rg->num_rows() != GROUP_ROWS) {
            throw std::runtime_error("unexpected row group size");
        }
        for (int col : c.columns) {
            if (rg->ColumnChunk(col)->compression() != compression(c.codec)) {
                throw std::runtime_error("unexpected Parquet compression");
            }
        }
    }
    return path;
}

inline void evict_file(const std::filesystem::path& path) {
#ifdef __linux__
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        throw std::system_error(errno, std::generic_category(), "open fixture");
    }
    // Linux may retain dirty pages after DONTNEED. Only advise this fixture's descriptor.
    const int error = ::fsync(fd) != 0 ? errno : ::posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);
    ::close(fd);
    if (error != 0) {
        throw std::system_error(error, std::generic_category(), "evict fixture");
    }
#endif
}

#ifdef __linux__
// mincore observes residency without faulting file pages into the cache.
inline std::optional<size_t> resident_pages(const std::filesystem::path& path) {
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        throw std::system_error(errno, std::generic_category(), "open fixture");
    }
    Defer close_fd {[fd] { ::close(fd); }};
    struct stat metadata {};
    if (::fstat(fd, &metadata) != 0) {
        throw std::system_error(errno, std::generic_category(), "stat fixture");
    }
    // Linux can return all ones for another user's file while hiding its real residency.
    if (metadata.st_uid != ::geteuid()) {
        return std::nullopt;
    }
    const auto length = static_cast<size_t>(metadata.st_size);
    const long page_size = ::sysconf(_SC_PAGESIZE);
    if (page_size <= 0) {
        throw std::runtime_error("invalid system page size");
    }
    std::vector<unsigned char> pages((length + page_size - 1) / page_size);
    void* mapping = ::mmap(nullptr, length, PROT_NONE, MAP_PRIVATE, fd, 0);
    if (mapping == MAP_FAILED) {
        throw std::system_error(errno, std::generic_category(), "map fixture");
    }
    const int error = ::mincore(mapping, length, pages.data()) != 0 ? errno : 0;
    ::munmap(mapping, length);
    if (error != 0) {
        throw std::system_error(error, std::generic_category(), "inspect fixture residency");
    }
    return std::count_if(pages.begin(), pages.end(),
                         [](unsigned char page) { return (page & 1) != 0; });
}
#endif

inline void check_block(const Case& c, const Block& block, size_t rows, size_t* next_row) {
    for (size_t index = 0; index < rows; ++index) {
        if (c.stage == Stage::PREDICATE_LIMIT) {
            while (*next_row < ROWS && !predicate_matches(c, *next_row)) {
                ++*next_row;
            }
        }
        if (*next_row >= ROWS) {
            throw std::runtime_error("unexpected extra row");
        }
        for (size_t i = 0; i < c.columns.size(); ++i) {
            const auto& nullable =
                    assert_cast<const ColumnNullable&>(*block.get_by_position(i).column);
            const int col = c.columns[i];
            const bool missing =
                    (c.stage != Stage::PREDICATE_LIMIT || col == 0) && is_null(c, *next_row);
            if (nullable.size() != rows || nullable.is_null_at(index) != missing) {
                throw std::runtime_error("unexpected Parquet NULL or column size");
            }
            if (missing) {
                continue;
            }
            const auto& data = nullable.get_nested_column();
            double value = 0;
            switch (c.physical) {
            case ValueType::INT32:
                value = assert_cast<const ColumnInt32&>(data).get_element(index);
                break;
            case ValueType::INT64:
                value = static_cast<double>(
                        assert_cast<const ColumnInt64&>(data).get_element(index));
                break;
            case ValueType::DOUBLE:
                value = assert_cast<const ColumnFloat64&>(data).get_element(index);
                break;
            default:
                throw std::logic_error("unsupported benchmark value type");
            }
            if (value != column_value(c, col, *next_row)) {
                throw std::runtime_error("unexpected Parquet value");
            }
        }
        ++*next_row;
    }
}

inline double thread_cpu_seconds() {
    timespec now;
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &now) != 0) {
        throw std::system_error(errno, std::generic_category(), "thread CPU clock");
    }
    return static_cast<double>(now.tv_sec) + static_cast<double>(now.tv_nsec) * 1e-9;
}

struct Sample {
    double seconds = 0;
    double cpu_seconds = 0;
    size_t materialized = 0;
    io::FileReaderStats io;
    std::optional<size_t> resident_pages_after_hint;
};

template <bool Validate>
inline Sample sample(const Case& c, const std::filesystem::path& path) {
    using Clock = std::chrono::steady_clock;
    Sample out;
    std::shared_ptr<io::IOContext> io_ctx;
    if constexpr (Validate) {
        io_ctx = std::make_shared<io::IOContext>();
        io_ctx->file_reader_stats = &out.io;
    }
    if (c.evict) {
        evict_file(path);
#ifdef __linux__
        if constexpr (Validate) {
            out.resident_pages_after_hint = resident_pages(path);
        }
#endif
    }
    const auto scenario = reader_scenario(c);
    const std::vector<int> projection =
            c.stage == Stage::PREDICATE_LIMIT ? std::vector<int> {} : c.columns;
    auto measure = [&](auto&& operation) {
        const auto begin = Clock::now();
        const auto cpu_begin = thread_cpu_seconds();
        operation();
        out.cpu_seconds = thread_cpu_seconds() - cpu_begin;
        out.seconds = std::chrono::duration<double>(Clock::now() - begin).count();
    };
    std::unique_ptr<reader_detail::ReaderSession> session;
    measure([&] { session = reader_detail::open_reader(path, scenario, projection, io_ctx); });
    bool eof = false;
    if (c.stage != Stage::OPEN) {
        session->reader->set_batch_size(c.batch);
        Block block;
        for (int col : c.columns) {
            const auto& def = session->schema[col];
            block.insert({def.type->create_column(), def.type, def.name});
        }
        size_t next_row = 0;
        auto read = [&] {
            block.clear_column_data();
            size_t rows = 0;
            reader_detail::throw_if_error(session->reader->get_block(&block, &rows, &eof));
            if constexpr (Validate) {
                check_block(c, block, rows, &next_row);
            }
            benchmark::DoNotOptimize(block);
            return rows;
        };
        const int skip = c.stage == Stage::SECOND ? 1 : c.stage == Stage::NEXT_GROUP ? 2 : 0;
        for (int i = 0; i < skip; ++i) {
            if (read() != BATCH) {
                throw std::runtime_error("unexpected priming batch size");
            }
        }
        if constexpr (Validate) {
            out.io = {};
        }
        measure([&] {
            do {
                out.materialized += read();
            } while (!eof && (c.stage == Stage::SCAN || c.stage == Stage::PROJECT ||
                              (c.stage == Stage::PREDICATE_LIMIT && out.materialized < LIMIT)));
        });
    }
    reader_detail::throw_if_error(session->reader->close());
    if constexpr (Validate) {
        // The last match can precede EOF by entire row groups.
        if (c.stage == Stage::PREDICATE_LIMIT && total_matches(c) < LIMIT &&
            (!eof || out.io.read_rows != ROWS)) {
            throw std::runtime_error("predicate LIMIT did not consume the full fixture before EOF");
        }
    }
    return out;
}

inline void run(benchmark::State& state, const Case& c) {
    try {
        const auto path = fixture(c);
        const auto checked = sample<true>(c, path);
        const size_t expected = expected_rows(c);
        const size_t delivered = c.stage == Stage::PREDICATE_LIMIT
                                         ? std::min(LIMIT, checked.materialized)
                                         : checked.materialized;
        if (delivered != expected) {
            throw std::runtime_error("unexpected benchmark row count");
        }
        double cpu = 0;
        for (auto _ : state) {
            const auto result = sample<false>(c, path);
            if (result.materialized != checked.materialized) {
                throw std::runtime_error("inconsistent batch size");
            }
            state.SetIterationTime(result.seconds);
            cpu += result.cpu_seconds;
        }
        state.counters["thread_cpu_us"] = cpu * 1e6 / static_cast<double>(state.iterations());
        state.counters["output_rows"] = expected;
        state.counters["materialized_rows"] = checked.materialized;
        state.counters["read_at_calls"] = checked.io.read_calls;
        state.counters["read_at_bytes"] = checked.io.read_bytes;
        state.counters["input_rows"] = checked.io.read_rows;
        if (const auto pages = checked.resident_pages_after_hint) {
            state.counters["resident_pages_after_hint"] = *pages;
        }
        if (c.stage == Stage::PREDICATE_LIMIT) {
            state.counters["fixture_matches"] = total_matches(c);
            state.counters["fixture_null_rows"] = predicate_nulls_before(c, ROWS);
            state.counters["effective_filter_pct"] =
                    100.0 * static_cast<double>(ROWS - total_matches(c)) / ROWS;
            // All groups are equal-sized and the fixture has no statistics, dictionary or filter index.
            state.counters["input_row_groups"] =
                    (checked.io.read_rows + GROUP_ROWS - 1) / GROUP_ROWS;
        }
    } catch (const std::exception& e) {
        state.SkipWithError(e.what());
    }
}

inline const bool REGISTERED = [] {
    for (const auto& c : cases()) {
        auto name = "ParquetReaderBoundary/" + c.name;
        benchmark::RegisterBenchmark(name.c_str(), [c](benchmark::State& state) { run(state, c); })
                ->UseManualTime()
                ->Unit(benchmark::kMicrosecond);
    }
    return true;
}();

} // namespace doris::parquet_benchmark::boundary
