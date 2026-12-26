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
#include <unistd.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/object_pool.h"
#include "core/block/block.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_date_or_datetime_v2.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_number.h"
#include "core/data_type/data_type_string.h"
#include "format_v2/file_reader.h"
#include "format_v2/json/json_reader.h"
#include "format_v2/table/load_reader.h"
#include "gen_cpp/Descriptors_types.h"
#include "gen_cpp/Exprs_types.h"
#include "gen_cpp/PlanNodes_types.h"
#include "io/io_common.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"

namespace doris::json_load_benchmark {

inline DataTypePtr dest_type_for_column(size_t col_idx, bool include_complex) {
    if (col_idx == 0) {
        return std::make_shared<DataTypeInt64>(); // NOT NULL id
    }
    const size_t mod = include_complex ? 6 : 5;
    switch ((col_idx - 1) % mod) {
    case 0:
        return make_nullable(std::make_shared<DataTypeInt32>());
    case 1:
        return make_nullable(std::make_shared<DataTypeInt64>());
    case 2:
        return make_nullable(std::make_shared<DataTypeFloat64>());
    case 3:
        return make_nullable(std::make_shared<DataTypeString>());
    case 4:
        return make_nullable(std::make_shared<DataTypeDateTimeV2>(0));
    default:
        return make_nullable(
                std::make_shared<DataTypeArray>(make_nullable(std::make_shared<DataTypeInt32>())));
    }
}

inline std::string json_value_for_column(size_t col_idx, size_t row_idx, bool include_complex) {
    if (col_idx == 0) {
        return std::to_string(row_idx);
    }
    const size_t mod = include_complex ? 6 : 5;
    switch ((col_idx - 1) % mod) {
    case 0:
        return std::to_string((row_idx * 31 + col_idx) % 1000000);
    case 1:
        return std::to_string(row_idx * 100000 + col_idx);
    case 2:
        return std::to_string(((row_idx * 17 + col_idx) % 10000) / 10.0);
    case 3:
        return "\"val_" + std::to_string(col_idx) + "_" + std::to_string(row_idx % 1000) + "\"";
    case 4: {
        const size_t day = (row_idx % 28) + 1;
        const size_t hour = row_idx % 24;
        const size_t minute = col_idx % 60;
        const size_t second = row_idx % 60;
        char buf[32];
        std::snprintf(buf, sizeof(buf), "\"2026-01-%02zu %02zu:%02zu:%02zu\"", day, hour, minute,
                      second);
        return std::string(buf);
    }
    default:
        return "[" + std::to_string(row_idx % 100) + "," +
               std::to_string((row_idx + col_idx) % 100) + "]";
    }
}

inline std::filesystem::path write_benchmark_jsonl(const std::string& tag, size_t num_rows,
                                                   size_t num_cols, size_t active_keys,
                                                   bool include_complex) {
    const auto dir = std::filesystem::temp_directory_path() /
                     ("doris_bench_json_load_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dir);
    const auto path = dir / (tag + ".jsonl");
    if (std::filesystem::exists(path)) {
        return path;
    }

    std::ofstream out(path, std::ios::out | std::ios::trunc);
    std::string line;
    line.reserve(active_keys * 32);
    const size_t rotating_span =
            (num_cols > active_keys * 2) ? (active_keys * 2) : (num_cols > 1 ? num_cols - 1 : 0);
    for (size_t row = 0; row < num_rows; ++row) {
        line.clear();
        line.append("{\"c0\":");
        line.append(json_value_for_column(0, row, include_complex));
        const size_t extra_keys = active_keys > 1 ? (active_keys - 1) : 0;
        const size_t fixed_keys = std::min<size_t>(extra_keys / 2, num_cols > 1 ? num_cols - 1 : 0);
        for (size_t i = 1; i <= fixed_keys; ++i) {
            line.append(",\"c");
            line.append(std::to_string(i));
            line.append("\":");
            line.append(json_value_for_column(i, row, include_complex));
        }
        const size_t rot_keys = extra_keys - fixed_keys;
        if (rot_keys > 0 && rotating_span > fixed_keys) {
            const size_t avail = rotating_span - fixed_keys;
            const size_t offset = (row % 4) * rot_keys;
            for (size_t k = 0; k < rot_keys; ++k) {
                const size_t col_idx = 1 + fixed_keys + ((offset + k) % avail);
                if (col_idx >= num_cols) {
                    continue;
                }
                line.append(",\"c");
                line.append(std::to_string(col_idx));
                line.append("\":");
                line.append(json_value_for_column(col_idx, row, include_complex));
            }
        }
        line.append("}\n");
        out.write(line.data(), static_cast<std::streamsize>(line.size()));
    }
    out.flush();
    return path;
}

inline TFileScanRangeParams make_json_scan_params() {
    TFileScanRangeParams params;
    params.__set_format_type(TFileFormatType::FORMAT_JSON);
    params.__set_file_type(TFileType::FILE_LOCAL);
    params.__set_compress_type(TFileCompressType::PLAIN);
    params.__set_strict_mode(true);
    TFileAttributes attributes;
    TFileTextScanRangeParams text_params;
    text_params.__set_line_delimiter("\n");
    attributes.__set_text_params(std::move(text_params));
    attributes.__set_read_json_by_line(true);
    attributes.__set_strip_outer_array(false);
    attributes.__set_num_as_string(false);
    attributes.__set_fuzzy_parse(false);
    params.__set_file_attributes(std::move(attributes));
    return params;
}

inline TFileRangeDesc make_json_file_range(const std::filesystem::path& path) {
    const auto fsize = static_cast<int64_t>(std::filesystem::file_size(path));
    TFileRangeDesc range;
    range.__set_path(path.string());
    range.__set_file_type(TFileType::FILE_LOCAL);
    range.__set_format_type(TFileFormatType::FORMAT_JSON);
    range.__set_compress_type(TFileCompressType::PLAIN);
    range.__set_start_offset(0);
    range.__set_size(fsize);
    range.__set_file_size(fsize);
    return range;
}

inline TSlotDescriptor make_slot_desc(int slot_id, int tuple_id, int idx, const DataTypePtr& type,
                                      const std::string& name) {
    TSlotDescriptor slot;
    slot.__set_id(slot_id);
    slot.__set_parent(tuple_id);
    slot.__set_slotType(type->to_thrift());
    slot.__set_columnPos(idx);
    slot.__set_slotIdx(idx);
    slot.__set_byteOffset(0);
    if (type->is_nullable()) {
        slot.__set_nullIndicatorByte(idx / 8);
        slot.__set_nullIndicatorBit(idx % 8);
    } else {
        slot.__set_nullIndicatorByte(0);
        slot.__set_nullIndicatorBit(-1);
    }
    slot.__set_isMaterialized(true);
    slot.__set_colName(name);
    slot.__set_col_unique_id(idx + 1);
    return slot;
}

inline void run_json_reader_benchmark(benchmark::State& state, const std::string& tag,
                                      size_t num_rows, size_t num_cols, size_t active_keys,
                                      bool reject_invalid_rows) {
    const auto path = write_benchmark_jsonl(tag, num_rows, num_cols, active_keys,
                                            /*include_complex=*/false);
    const auto file_bytes = static_cast<int64_t>(std::filesystem::file_size(path));

    ObjectPool pool;
    TDescriptorTable thrift_tbl;
    TTupleDescriptor tuple;
    tuple.__set_id(0);
    tuple.__set_byteSize(0);
    tuple.__set_numNullBytes(static_cast<int>((num_cols + 7) / 8));
    thrift_tbl.__set_tupleDescriptors({tuple});

    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<TSlotDescriptor> slot_descs;
    slot_descs.reserve(num_cols);
    for (size_t i = 0; i < num_cols; ++i) {
        slot_descs.push_back(make_slot_desc(static_cast<int>(i), 0, static_cast<int>(i), str_type,
                                            "c" + std::to_string(i)));
    }
    thrift_tbl.__set_slotDescriptors(std::move(slot_descs));

    DescriptorTbl* desc_tbl = nullptr;
    auto status = DescriptorTbl::create(&pool, thrift_tbl, &desc_tbl);
    if (!status.ok()) {
        state.SkipWithError(status.to_string().c_str());
        return;
    }
    auto* src_tuple = desc_tbl->get_tuple_descriptor(0);

    TQueryOptions query_options;
    query_options.__set_batch_size(4096);
    RuntimeState runtime_state(query_options, TQueryGlobals());
    runtime_state.set_desc_tbl(desc_tbl);

    auto params = make_json_scan_params();
    auto range = make_json_file_range(path);
    auto properties = std::make_shared<io::FileSystemProperties>();
    properties->system_type = TFileType::FILE_LOCAL;

    auto request = std::make_shared<format::FileScanRequest>();
    request->reject_invalid_rows = reject_invalid_rows;
    for (size_t i = 0; i < num_cols; ++i) {
        request->local_positions.emplace(format::LocalColumnId(static_cast<int32_t>(i)),
                                         format::LocalIndex(i));
    }

    int64_t total_rows = 0;
    for (auto _ : state) {
        auto file_desc = std::make_unique<io::FileDescription>();
        file_desc->path = path.string();
        file_desc->file_size = file_bytes;
        file_desc->range_start_offset = 0;
        file_desc->range_size = file_bytes;

        RuntimeProfile profile("bm_json_reader");
        auto io_ctx = std::make_shared<io::IOContext>();
        format::json::JsonReader reader(properties, file_desc, io_ctx, &profile, &params, range,
                                        src_tuple->slots());
        status = reader.init(&runtime_state);
        if (status.ok()) {
            status = reader.open(request);
        }
        if (!status.ok()) {
            state.SkipWithError(status.to_string().c_str());
            return;
        }

        Block block;
        for (size_t i = 0; i < num_cols; ++i) {
            block.insert({str_type->create_column(), str_type, "c" + std::to_string(i)});
        }

        bool eof = false;
        while (!eof) {
            block.clear_column_data();
            size_t rows = 0;
            status = reader.get_block(&block, &rows, &eof);
            if (!status.ok()) {
                state.SkipWithError(status.to_string().c_str());
                return;
            }
            total_rows += static_cast<int64_t>(rows);
            benchmark::DoNotOptimize(rows);
        }
        static_cast<void>(reader.close());
    }
    state.SetItemsProcessed(total_rows);
    state.SetBytesProcessed(state.iterations() * file_bytes);
}

inline void run_load_table_reader_json_benchmark(benchmark::State& state, const std::string& tag,
                                                 size_t num_rows, size_t num_cols,
                                                 size_t active_keys, bool include_complex) {
    const auto path = write_benchmark_jsonl(tag, num_rows, num_cols, active_keys, include_complex);
    const auto file_bytes = static_cast<int64_t>(std::filesystem::file_size(path));

    ObjectPool pool;
    TDescriptorTable thrift_tbl;
    TTupleDescriptor src_tuple_desc;
    src_tuple_desc.__set_id(0);
    src_tuple_desc.__set_byteSize(0);
    src_tuple_desc.__set_numNullBytes(static_cast<int>((num_cols + 7) / 8));

    TTupleDescriptor dest_tuple_desc;
    dest_tuple_desc.__set_id(1);
    dest_tuple_desc.__set_byteSize(0);
    dest_tuple_desc.__set_numNullBytes(static_cast<int>((num_cols + 7) / 8));
    thrift_tbl.__set_tupleDescriptors({src_tuple_desc, dest_tuple_desc});

    auto params = make_json_scan_params();
    params.__set_src_tuple_id(0);
    params.__set_dest_tuple_id(1);
    params.__set_num_of_columns_from_file(static_cast<int32_t>(num_cols));

    auto str_type = make_nullable(std::make_shared<DataTypeString>());
    std::vector<TSlotDescriptor> slot_descs;
    slot_descs.reserve(num_cols * 2);
    std::vector<TFileScanSlotInfo> required_slots;
    required_slots.reserve(num_cols);
    std::map<TSlotId, TExpr> expr_of_dest_slot;
    std::map<TSlotId, TSlotId> direct_slot_map;

    for (size_t i = 0; i < num_cols; ++i) {
        const int src_id = static_cast<int>(i);
        const int dest_id = static_cast<int>(num_cols + i);
        const std::string col_name = "c" + std::to_string(i);
        const auto dest_type = dest_type_for_column(i, include_complex);

        slot_descs.push_back(make_slot_desc(src_id, 0, static_cast<int>(i), str_type, col_name));
        slot_descs.push_back(make_slot_desc(dest_id, 1, static_cast<int>(i), dest_type, col_name));

        TFileScanSlotInfo req;
        req.__set_slot_id(src_id);
        req.__set_is_file_slot(true);
        required_slots.push_back(req);

        TExprNode slot_ref_node;
        slot_ref_node.__set_node_type(TExprNodeType::SLOT_REF);
        slot_ref_node.__set_type(str_type->to_thrift());
        slot_ref_node.__set_num_children(0);
        slot_ref_node.__set_is_nullable(true);
        TSlotRef ref;
        ref.__set_slot_id(src_id);
        ref.__set_tuple_id(0);
        slot_ref_node.__set_slot_ref(ref);

        TExpr expr;
        if (dest_type->equals(*str_type)) {
            expr.__set_nodes({slot_ref_node});
        } else {
            TExprNode cast_node;
            cast_node.__set_node_type(TExprNodeType::CAST_EXPR);
            cast_node.__set_type(make_nullable(dest_type)->to_thrift());
            cast_node.__set_is_nullable(true);
            cast_node.__set_num_children(1);
            expr.__set_nodes({cast_node, slot_ref_node});
        }
        expr_of_dest_slot.emplace(dest_id, std::move(expr));
        direct_slot_map.emplace(dest_id, src_id);
    }
    thrift_tbl.__set_slotDescriptors(std::move(slot_descs));
    params.__set_required_slots(std::move(required_slots));
    params.__set_expr_of_dest_slot(std::move(expr_of_dest_slot));
    params.__set_dest_sid_to_src_sid_without_trans(std::move(direct_slot_map));

    DescriptorTbl* desc_tbl = nullptr;
    auto status = DescriptorTbl::create(&pool, thrift_tbl, &desc_tbl);
    if (!status.ok()) {
        state.SkipWithError(status.to_string().c_str());
        return;
    }
    auto* src_tuple = desc_tbl->get_tuple_descriptor(0);
    auto* dest_tuple = desc_tbl->get_tuple_descriptor(1);

    TQueryOptions query_options;
    query_options.__set_batch_size(4096);
    RuntimeState runtime_state(query_options, TQueryGlobals());
    runtime_state.set_desc_tbl(desc_tbl);

    format::SplitReadOptions split;
    split.current_range = make_json_file_range(path);
    split.current_split_format = format::FileFormat::JSON;

    int64_t total_rows = 0;
    for (auto _ : state) {
        RuntimeProfile profile("bm_load_table_reader_json");
        auto io_ctx = std::make_shared<io::IOContext>();
        format::LoadTableReader reader(src_tuple, dest_tuple);
        status = reader.init({.projected_columns = {},
                              .conjuncts = {},
                              .format = format::FileFormat::JSON,
                              .scan_params = &params,
                              .io_ctx = io_ctx,
                              .runtime_state = &runtime_state,
                              .scanner_profile = &profile});
        if (status.ok()) {
            status = reader.prepare_split(split);
        }
        if (!status.ok()) {
            state.SkipWithError(status.to_string().c_str());
            return;
        }

        Block block(dest_tuple->slots(), 0);
        bool eos = false;
        while (!eos) {
            block.clear_column_data();
            status = reader.get_block(&block, &eos);
            if (!status.ok()) {
                state.SkipWithError(status.to_string().c_str());
                return;
            }
            total_rows += static_cast<int64_t>(block.rows());
            benchmark::DoNotOptimize(block.rows());
        }
        static_cast<void>(reader.close());
    }
    state.SetItemsProcessed(total_rows);
    state.SetBytesProcessed(state.iterations() * file_bytes);
}

static void BM_JsonReaderWideSparseLoad1024Cols32Keys(benchmark::State& state) {
    run_json_reader_benchmark(state, "reader_wide_1024_32keys", /*num_rows=*/8192,
                              /*num_cols=*/1024, /*active_keys=*/32, /*reject_invalid_rows=*/true);
}
BENCHMARK(BM_JsonReaderWideSparseLoad1024Cols32Keys)->Unit(benchmark::kMillisecond);

static void BM_JsonReaderWideSparseScan1024Cols32Keys(benchmark::State& state) {
    run_json_reader_benchmark(state, "reader_wide_1024_32keys", /*num_rows=*/8192,
                              /*num_cols=*/1024, /*active_keys=*/32, /*reject_invalid_rows=*/false);
}
BENCHMARK(BM_JsonReaderWideSparseScan1024Cols32Keys)->Unit(benchmark::kMillisecond);

static void BM_JsonReaderNarrowDenseLoad16Cols16Keys(benchmark::State& state) {
    run_json_reader_benchmark(state, "reader_narrow_16_16keys", /*num_rows=*/32768,
                              /*num_cols=*/16, /*active_keys=*/16, /*reject_invalid_rows=*/true);
}
BENCHMARK(BM_JsonReaderNarrowDenseLoad16Cols16Keys)->Unit(benchmark::kMillisecond);

static void BM_LoadTableReaderJsonWideSparse1024Cols32Keys(benchmark::State& state) {
    run_load_table_reader_json_benchmark(state, "load_wide_1024_32keys", /*num_rows=*/8192,
                                         /*num_cols=*/1024, /*active_keys=*/32,
                                         /*include_complex=*/true);
}
BENCHMARK(BM_LoadTableReaderJsonWideSparse1024Cols32Keys)->Unit(benchmark::kMillisecond);

static void BM_LoadTableReaderJsonWideVerySparse1024Cols8Keys(benchmark::State& state) {
    run_load_table_reader_json_benchmark(state, "load_wide_1024_8keys", /*num_rows=*/8192,
                                         /*num_cols=*/1024, /*active_keys=*/8,
                                         /*include_complex=*/true);
}
BENCHMARK(BM_LoadTableReaderJsonWideVerySparse1024Cols8Keys)->Unit(benchmark::kMillisecond);

static void BM_LoadTableReaderJsonNarrowDense16Cols16Keys(benchmark::State& state) {
    run_load_table_reader_json_benchmark(state, "load_narrow_16_16keys", /*num_rows=*/32768,
                                         /*num_cols=*/16, /*active_keys=*/16,
                                         /*include_complex=*/false);
}
BENCHMARK(BM_LoadTableReaderJsonNarrowDense16Cols16Keys)->Unit(benchmark::kMillisecond);

} // namespace doris::json_load_benchmark
