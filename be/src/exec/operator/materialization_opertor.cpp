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

#include "exec/operator/materialization_opertor.h"

#include <bthread/countdown_event.h>
#include <fmt/format.h>
#include <gen_cpp/internal_service.pb.h>

#include <cstring>
#include <set>
#include <sstream>
#include <utility>

#include "cloud/config.h"
#include "common/config.h"
#include "common/status.h"
#include "core/block/block.h"
#include "core/column/column.h"
#include "exec/operator/operator.h"
#include "exec/rowid_fetcher.h"
#include "exec/scan/file_scanner_v2.h"
#include "runtime/workload_group/workload_group.h"
#include "util/brpc_client_cache.h"
#include "util/brpc_closure.h"
#include "util/defer_op.h"
#include "util/pretty_printer.h"

namespace doris {

namespace {

void fetch_callback(bthread::CountdownEvent* counter) {
    Defer defer([&] { counter->signal(); });
}

constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND =
        "TopNLazyMaterializationSecondPhasePerBackend";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_ROWS_READ =
        "TopNLazyMaterializationSecondPhasePerBackendRowsRead";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_SEGMENTS_READ =
        "TopNLazyMaterializationSecondPhasePerBackendSegmentsRead";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_LOCAL_IO_COUNT =
        "TopNLazyMaterializationSecondPhasePerBackendLocalIOCount";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_LOCAL_IO_BYTES =
        "TopNLazyMaterializationSecondPhasePerBackendLocalIOBytes";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_REMOTE_IO_COUNT =
        "TopNLazyMaterializationSecondPhasePerBackendRemoteIOCount";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_REMOTE_IO_BYTES =
        "TopNLazyMaterializationSecondPhasePerBackendRemoteIOBytes";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_SKIP_CACHE_IO_COUNT =
        "TopNLazyMaterializationSecondPhasePerBackendSkipCacheIOCount";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_WRITE_CACHE_BYTES =
        "TopNLazyMaterializationSecondPhasePerBackendWriteCacheBytes";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_LOCAL_IO_TIME =
        "TopNLazyMaterializationSecondPhasePerBackendLocalIOTime";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_REMOTE_IO_TIME =
        "TopNLazyMaterializationSecondPhasePerBackendRemoteIOTime";
constexpr const char* TOPN_LAZY_MAT_PHASE2_PER_BACKEND_WRITE_CACHE_IO_TIME =
        "TopNLazyMaterializationSecondPhasePerBackendWriteCacheIOTime";

struct MaterializationRowLocation {
    ROW_VERSION version = ROW_VERSION::FILE_LOCAL_ROW_ID;
    int64_t backend_id = 0;
    uint32_t file_id = 0;
    uint64_t row_id = 0;
};

Status decode_global_row_location_v2(const StringRef& encoded, ROW_VERSION version,
                                     MaterializationRowLocation* decoded) {
    if (encoded.size != sizeof(GlobalRowLoacationV2)) {
        return Status::InternalError(
                "invalid global row location size for version {}: actual={}, expected={}",
                static_cast<int>(version), encoded.size, sizeof(GlobalRowLoacationV2));
    }
    GlobalRowLoacationV2 location(GlobalRowLoacationV2::VERSION, 0, 0, 0);
    std::memcpy(&location, encoded.data, sizeof(location));
    decoded->version = version;
    decoded->backend_id = location.backend_id;
    switch (version) {
    case ROW_VERSION::FILE_LOCAL_ROW_ID:
        decoded->file_id = location.file_local.file_id;
        decoded->row_id = location.file_local.row_id;
        return Status::OK();
    case ROW_VERSION::LANCE_DATASET_ROW_ID:
        decoded->file_id = location.lance_file_id;
        decoded->row_id = location.lance_row_id;
        return Status::OK();
    }
    return Status::NotSupported("unsupported V2 global row location version: {}",
                                static_cast<int>(version));
}

Status decode_materialization_row_location(const StringRef& encoded,
                                           MaterializationRowLocation* decoded) {
    if (encoded.size < sizeof(uint8_t)) {
        return Status::InternalError("global row location is empty");
    }

    const auto version_value = static_cast<uint8_t>(encoded.data[0]);
    const auto version = static_cast<ROW_VERSION>(version_value);
    // Keep size validation inside each version-family decoder. A future version can therefore
    // use a different encoded size without being rejected by the current 24-byte V2 contract.
    switch (version) {
    case ROW_VERSION::FILE_LOCAL_ROW_ID:
    case ROW_VERSION::LANCE_DATASET_ROW_ID:
        return decode_global_row_location_v2(encoded, version, decoded);
    }
    return Status::NotSupported("unsupported global row location version: {}, encoded_size={}",
                                static_cast<int>(version_value), encoded.size);
}

void update_counter(RuntimeProfile* profile, const std::string& name, TUnit::type unit,
                    int64_t value) {
    COUNTER_UPDATE(ADD_COUNTER_WITH_LEVEL(profile, name, unit, 2), value);
}

void update_topn_lazy_materialization_profile(RuntimeProfile* profile,
                                              const PTopNLazyMaterializationFileCacheStats& stats) {
    if (profile == nullptr) {
        return;
    }
    update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseLocalIOCount,
                   TUnit::UNIT, stats.local_io_count());
    update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseLocalIOBytes,
                   TUnit::BYTES, stats.local_io_bytes());
    update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseRemoteIOCount,
                   TUnit::UNIT, stats.remote_io_count());
    update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseRemoteIOBytes,
                   TUnit::BYTES, stats.remote_io_bytes());
    update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseSkipCacheIOCount,
                   TUnit::UNIT, stats.skip_cache_io_count());
    update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseWriteCacheBytes,
                   TUnit::BYTES, stats.write_cache_bytes());
    update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseLocalIOTime,
                   TUnit::TIME_NS, stats.local_io_time());
    update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseRemoteIOTime,
                   TUnit::TIME_NS, stats.remote_io_time());
    update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseWriteCacheIOTime,
                   TUnit::TIME_NS, stats.write_cache_io_time());
}

int64_t count_request_rows(const PMultiGetRequestV2& request) {
    int64_t rows = 0;
    for (const auto& request_block_desc : request.request_block_descs()) {
        rows += request_block_desc.row_id_size();
    }
    return rows;
}

int64_t count_request_segments(const PMultiGetRequestV2& request) {
    std::set<uint32_t> file_ids;
    for (const auto& request_block_desc : request.request_block_descs()) {
        DCHECK_EQ(request_block_desc.file_id_size(), request_block_desc.row_id_size());
        for (const auto file_id : request_block_desc.file_id()) {
            file_ids.insert(file_id);
        }
    }
    return file_ids.size();
}

template <typename AppendValue>
std::string format_array(size_t size, AppendValue append_value) {
    std::stringstream values;
    values << "[";
    for (size_t i = 0; i < size; ++i) {
        append_value(values, i);
        values << ", ";
    }
    values << "]";
    return values.str();
}

template <typename GetValue>
std::string format_counter_array(size_t size, TUnit::type unit, GetValue get_value) {
    return format_array(size, [&](std::stringstream& values, size_t i) {
        values << PrettyPrinter::print(static_cast<int64_t>(get_value(i)), unit);
    });
}

} // namespace

void MaterializationSharedState::get_block(Block* block) {
    for (int i = 0, j = 0, rowid_to_block_loc = rowid_locs[j]; i < origin_block.columns(); i++) {
        if (i != rowid_to_block_loc) {
            block->insert(origin_block.get_by_position(i));
        } else {
            auto response_block = response_blocks[j].to_block();
            for (int k = 0; k < response_block.columns(); k++) {
                auto& data = response_block.get_by_position(k);
                response_blocks[j].mutable_columns()[k] = data.column->clone_empty();
                block->insert(data);
            }
            if (++j < rowid_locs.size()) {
                rowid_to_block_loc = rowid_locs[j];
            }
        }
    }
    origin_block.clear();
}

void MaterializationSharedState::_update_topn_lazy_materialization_profile(
        RuntimeProfile* profile) {
    DORIS_CHECK(profile != nullptr);
    for (const auto& [backend_id, rpc_struct] : rpc_struct_map) {
        const int64_t rows_read = count_request_rows(rpc_struct.request);
        const int64_t segments_read = count_request_segments(rpc_struct.request);
        update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseRowsRead,
                       TUnit::UNIT, rows_read);
        update_counter(profile, RowIdStorageReader::TopNLazyMaterializationSecondPhaseSegmentsRead,
                       TUnit::UNIT, segments_read);

        auto& stats = _topn_lazy_materialization_backend_stats[backend_id];
        if (stats.backend.empty()) {
            stats.backend = rpc_struct.backend_address.empty() ? fmt::format("id={}", backend_id)
                                                               : rpc_struct.backend_address;
        }
        stats.rows_read += rows_read;
        stats.segments_read += segments_read;
        // Sum worker times across RPCs. Concurrent backends can overlap, so these
        // totals can exceed MaxRpcTime. Older backends omit both fields.
        if (rpc_struct.response.has_rowid_fetch_queue_time_ns()) {
            update_counter(profile, "RowIdFetchQueueTime", TUnit::TIME_NS,
                           rpc_struct.response.rowid_fetch_queue_time_ns());
        }
        if (rpc_struct.response.has_rowid_fetch_execution_time_ns()) {
            update_counter(profile, "RowIdFetchExecutionTime", TUnit::TIME_NS,
                           rpc_struct.response.rowid_fetch_execution_time_ns());
        }
        if (!rpc_struct.response.has_topn_lazy_materialization_file_cache_stats()) {
            continue;
        }

        const auto& file_cache_stats =
                rpc_struct.response.topn_lazy_materialization_file_cache_stats();
        update_topn_lazy_materialization_profile(profile, file_cache_stats);
        stats.local_io_count += file_cache_stats.local_io_count();
        stats.local_io_bytes += file_cache_stats.local_io_bytes();
        stats.remote_io_count += file_cache_stats.remote_io_count();
        stats.remote_io_bytes += file_cache_stats.remote_io_bytes();
        stats.skip_cache_io_count += file_cache_stats.skip_cache_io_count();
        stats.write_cache_bytes += file_cache_stats.write_cache_bytes();
        stats.local_io_time += file_cache_stats.local_io_time();
        stats.remote_io_time += file_cache_stats.remote_io_time();
        stats.write_cache_io_time += file_cache_stats.write_cache_io_time();
    }

    std::vector<const TopNLazyMaterializationBackendStats*> stats;
    stats.reserve(_topn_lazy_materialization_backend_stats.size());
    for (const auto& [_, backend_stats] : _topn_lazy_materialization_backend_stats) {
        stats.push_back(&backend_stats);
    }

    const size_t size = stats.size();
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND,
                             format_array(size, [&](std::stringstream& values, size_t i) {
                                 values << stats[i]->backend;
                             }));
    profile->add_info_string(
            TOPN_LAZY_MAT_PHASE2_PER_BACKEND_ROWS_READ,
            format_counter_array(size, TUnit::UNIT, [&](size_t i) { return stats[i]->rows_read; }));
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND_SEGMENTS_READ,
                             format_counter_array(size, TUnit::UNIT, [&](size_t i) {
                                 return stats[i]->segments_read;
                             }));
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND_LOCAL_IO_COUNT,
                             format_counter_array(size, TUnit::UNIT, [&](size_t i) {
                                 return stats[i]->local_io_count;
                             }));
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND_LOCAL_IO_BYTES,
                             format_counter_array(size, TUnit::BYTES, [&](size_t i) {
                                 return stats[i]->local_io_bytes;
                             }));
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND_REMOTE_IO_COUNT,
                             format_counter_array(size, TUnit::UNIT, [&](size_t i) {
                                 return stats[i]->remote_io_count;
                             }));
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND_REMOTE_IO_BYTES,
                             format_counter_array(size, TUnit::BYTES, [&](size_t i) {
                                 return stats[i]->remote_io_bytes;
                             }));
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND_SKIP_CACHE_IO_COUNT,
                             format_counter_array(size, TUnit::UNIT, [&](size_t i) {
                                 return stats[i]->skip_cache_io_count;
                             }));
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND_WRITE_CACHE_BYTES,
                             format_counter_array(size, TUnit::BYTES, [&](size_t i) {
                                 return stats[i]->write_cache_bytes;
                             }));
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND_LOCAL_IO_TIME,
                             format_counter_array(size, TUnit::TIME_NS, [&](size_t i) {
                                 return stats[i]->local_io_time;
                             }));
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND_REMOTE_IO_TIME,
                             format_counter_array(size, TUnit::TIME_NS, [&](size_t i) {
                                 return stats[i]->remote_io_time;
                             }));
    profile->add_info_string(TOPN_LAZY_MAT_PHASE2_PER_BACKEND_WRITE_CACHE_IO_TIME,
                             format_counter_array(size, TUnit::TIME_NS, [&](size_t i) {
                                 return stats[i]->write_cache_io_time;
                             }));
}

// Merges RPC responses from multiple BEs into `response_blocks` in the original row order.
//
// After parallel multiget_data_v2 RPCs complete, each BE's response contains a partial block
// with only the rows that BE owns (ordered by file_id/row_id). This function reassembles them
// into the correct TopN output order using `block_order_results` as the ordering guide.
//
// Data flow:
//   rpc_struct_map[backend_id].response  (per-BE partial blocks, unordered across BEs)
//       + block_order_results[i][j]      (maps each output row → its source backend_id)
//       → response_blocks[i]             (final merged result in original TopN row order)
Status MaterializationSharedState::merge_multi_response(RuntimeProfile* profile) {
    _update_topn_lazy_materialization_profile(profile);

    // Outer loop: iterate over each relation (i.e., each rowid column / table).
    // A query with lazy materialization on 2 tables would have block_order_results.size() == 2,
    // each with its own set of response_blocks and RPC request_block_descs.
    for (int i = 0; i < block_order_results.size(); ++i) {
        // Maps backend_id → (deserialized block from that BE, row cursor into the block).
        // The cursor tracks how many rows we've consumed from this BE's block so far,
        // since the rows in the partial block are in the same order as the row_ids we sent.

        // block_maps must be rebuilt for each relation (each i), because a backend that
        // returned a non-empty block for relation i-1 may return an empty block for
        // relation i (e.g. it holds rows only from one of the two tables in a UNION ALL).
        // Keeping block_maps across iterations would leave stale entries from the previous
        // relation and miss entries for the current one, causing the
        // "backend_id not found in block_maps" error.
        std::unordered_map<int64_t, std::pair<Block, int>> block_maps;

        // Phase 1: Deserialize the i-th response block from every BE into block_maps.
        // Each BE's response.blocks(i) corresponds to the i-th relation's fetched columns.
        for (auto& [backend_id, rpc_struct] : rpc_struct_map) {
            const auto request_row_count = rpc_struct.request.request_block_descs(i).row_id_size();
            // This relation can be empty even when another relation needed rows from this BE.
            if (request_row_count == 0) {
                continue;
            }
            Block partial_block;
            size_t uncompressed_size = 0;
            int64_t uncompressed_time = 0;
            DCHECK(rpc_struct.response.blocks_size() > i);
            RETURN_IF_ERROR(partial_block.deserialize(rpc_struct.response.blocks(i).block(),
                                                      &uncompressed_size, &uncompressed_time));
            // Check multiget result rows matches request row id count.
            // 1. A BE may return an empty block event if
            // request.request_block_descs(i).row_id_size() != 0:
            // If the id_file_map was GC'd on the BE before it could process the request,
            // refer 'if (!id_file_map)' in RowIdStorageReader::read_by_rowids.
            // 2. Report error in any case where the row count doesn't match, even if it's not empty,
            //    since that indicates a bug in BE's row fetching logic or serialization logic.
            if (request_row_count != partial_block.rows()) {
                return Status::InternalError(
                        fmt::format("merge_multi_response, "
                                    "backend_id {} returned block with row count {} not match "
                                    "request row id count {}",
                                    backend_id, partial_block.rows(), request_row_count));
            }
            if (rpc_struct.response.blocks(i).has_profile()) {
                auto response_profile =
                        RuntimeProfile::from_proto(rpc_struct.response.blocks(i).profile());
                _update_profile_info(backend_id, response_profile.get());
            }

            // Only insert non-empty blocks.
            if (!partial_block.is_empty_column()) {
                // Reset row cursor to 0 — we'll consume rows from this block sequentially.
                block_maps[backend_id] = std::make_pair(std::move(partial_block), 0);
            }
        }

        // return error if any column in response block is not compatible with source block column
        for (int k = 0; k < response_blocks[i].columns(); ++k) {
            const auto& resp_col_type = response_blocks[i].get_datatype_by_position(k);
            for (const auto& [_, source_block_rows] : block_maps) {
                RETURN_IF_ERROR(resp_col_type->check_column(
                        *source_block_rows.first.get_by_position(k).column));
            }
        }
        // Phase 2: Walk the original row order and copy each row from the correct BE's block
        // into response_blocks[i]. block_order_results[i][j] tells us which backend_id owns
        // row j. A value of 0 means the rowid was NULL (e.g., from an outer join).
        for (int j = 0; j < block_order_results[i].size(); ++j) {
            auto backend_id = block_order_results[i][j];
            // Non-null rowid: copy the next row from this BE's partial block.
            if (backend_id) {
                if (UNLIKELY(block_maps.find(backend_id) == block_maps.end())) {
                    return Status::InternalError(
                            fmt::format("MaterializationSharedState::merge_multi_response, "
                                        "backend_id {} not found in block_maps",
                                        backend_id));
                }
                // source_block_rows.first  = the deserialized Block from this BE
                // source_block_rows.second = current row cursor (how many rows consumed so far)
                auto& source_block_rows = block_maps[backend_id];
                DCHECK(source_block_rows.second < source_block_rows.first.rows());
                // Copy column-by-column from the source block's current row into response_blocks.
                for (int k = 0; k < response_blocks[i].columns(); ++k) {
                    response_blocks[i].get_column_by_position(k)->insert_from(
                            *source_block_rows.first.get_by_position(k).column,
                            source_block_rows.second);
                }
                // Advance the cursor — next time we see this backend_id, we take the next row.
                source_block_rows.second++;
            } else {
                for (int k = 0; k < response_blocks[i].columns(); ++k) {
                    response_blocks[i].get_column_by_position(k)->insert_default();
                }
            }
        }
    }

    // clear request/response
    // Phase 3: Clear the row_id and file_id arrays in each RPC request to prepare for the
    // next batch. The request template (column_descs, slots, etc.) is reused across batches;
    // only the per-row data (file_id, row_id) needs to be cleared.
    for (auto& [_, rpc_struct] : rpc_struct_map) {
        for (int i = 0; i < rpc_struct.request.request_block_descs_size(); ++i) {
            rpc_struct.request.mutable_request_block_descs(i)->clear_row_id();
            rpc_struct.request.mutable_request_block_descs(i)->clear_file_id();
        }
    }
    return Status::OK();
}

Status MaterializationSharedState::validate_rpc_results(int node_id) {
    for (auto& [backend_id, rpc_struct] : rpc_struct_map) {
        if (rpc_struct.cntl->Failed()) {
            if (count_request_rows(rpc_struct.request) > 0) {
                return Status::InternalError(
                        "Failed to send brpc request, error_text=" + rpc_struct.cntl->ErrorText() +
                        " Materialization Sink node id:" + std::to_string(node_id) +
                        " target_backend_id:" + std::to_string(backend_id));
            }
            rpc_struct.cntl->Reset();
            continue;
        }
        if (rpc_struct.response.status().status_code() != 0) {
            Status st = Status::create(rpc_struct.response.status());
            st.append(fmt::format(", Backend:{}, Materialization Sink node id:{}", backend_id,
                                  node_id));
            return st;
        }
        rpc_struct.cntl->Reset();
    }
    return Status::OK();
}

void MaterializationSharedState::_update_profile_info(int64_t backend_id,
                                                      RuntimeProfile* response_profile) {
    DORIS_CHECK(response_profile != nullptr);
    if (!backend_profile_info_string.contains(backend_id)) {
        backend_profile_info_string.emplace(backend_id,
                                            std::map<std::string, fmt::memory_buffer> {});
    }
    auto& info_map = backend_profile_info_string[backend_id];

    auto update_profile_info_key = [&](const std::string& info_key, bool warn_if_missing = true) {
        const auto* info_value = response_profile->get_info_string(info_key);
        if (info_value == nullptr) [[unlikely]] {
            if (warn_if_missing) {
                LOG(WARNING) << "Get row id fetch rpc profile success, but no info key :"
                             << info_key;
            }
            return;
        }
        if (!info_map.contains(info_key)) {
            info_map.emplace(info_key, fmt::memory_buffer {});
        }
        fmt::format_to(info_map[info_key], "{}, ", *info_value);
    };

    update_profile_info_key(RowIdStorageReader::ScannersRunningTimeProfile);
    update_profile_info_key(RowIdStorageReader::InitReaderAvgTimeProfile);
    update_profile_info_key(RowIdStorageReader::GetBlockAvgTimeProfile);
    update_profile_info_key(RowIdStorageReader::FileReadLinesProfile);
    update_profile_info_key(FileScannerV2::FileReadBytesProfile);
    update_profile_info_key(FileScannerV2::FileReadTimeProfile);
    update_profile_info_key(RowIdStorageReader::LanceDatasetOpenTimeProfile, false);
    update_profile_info_key(RowIdStorageReader::LanceRowIdTakeReadTimeProfile, false);
    update_profile_info_key(RowIdStorageReader::LanceArrowToDorisBlockTimeProfile, false);
    update_profile_info_key(RowIdStorageReader::LanceRowIdFetchTotalTimeProfile, false);
    for (const auto& [name, unit] : RowIdStorageReader::LanceFetchCountersProfile) {
        update_profile_info_key(name, false);
    }
}

Status MaterializationSharedState::create_muiltget_result(const Columns& columns, bool child_eos) {
    const auto rows = columns.empty() ? 0 : columns[0]->size();
    block_order_results.resize(columns.size());

    for (int i = 0; i < columns.size(); ++i) {
        const uint8_t* null_map = nullptr;
        const ColumnString* column_rowid = nullptr;
        const auto& column = columns[i];

        if (const auto* const column_ptr = check_and_get_column<ColumnNullable>(*column)) {
            null_map = column_ptr->get_null_map_data().data();
            column_rowid =
                    assert_cast<const ColumnString*>(column_ptr->get_nested_column_ptr().get());
        } else {
            column_rowid = assert_cast<const ColumnString*>(column.get());
        }

        auto& block_order = block_order_results[i];
        block_order.resize(rows);

        for (int j = 0; j < rows; ++j) {
            if (!null_map || !null_map[j]) {
                MaterializationRowLocation row_location;
                RETURN_IF_ERROR(decode_materialization_row_location(column_rowid->get_data_at(j),
                                                                    &row_location));
                auto rpc_struct = rpc_struct_map.find(row_location.backend_id);
                if (UNLIKELY(rpc_struct == rpc_struct_map.end())) {
                    return Status::InternalError(
                            "MaterializationSinkOperatorX failed to find rpc_struct, backend_id={}",
                            row_location.backend_id);
                }
                auto* request_block_desc =
                        rpc_struct->second.request.mutable_request_block_descs(i);
                const auto row_location_version = static_cast<uint32_t>(row_location.version);
                if (request_block_desc->row_id_size() == 0) {
                    request_block_desc->set_row_location_version(row_location_version);
                } else if (request_block_desc->row_location_version() != row_location_version) {
                    return Status::InternalError(
                            "mixed row location versions in one materialization request: "
                            "actual={}, expected={}",
                            row_location_version, request_block_desc->row_location_version());
                }
                request_block_desc->add_row_id(row_location.row_id);
                request_block_desc->add_file_id(row_location.file_id);
                block_order[j] = row_location.backend_id;

                // Count rows per backend
                _backend_rows_count[row_location.backend_id]++;
            } else {
                block_order[j] = 0;
            }
        }
    }

    // Update max rows per backend
    for (const auto& [_, row_count] : _backend_rows_count) {
        if (row_count > _max_rows_per_backend) {
            _max_rows_per_backend = row_count;
        }
    }

    eos = child_eos;
    need_merge_block = rows > 0;

    return Status::OK();
}

Status MaterializationSharedState::init_multi_requests(
        const TMaterializationNode& materialization_node, RuntimeState* state) {
    rpc_struct_inited = true;
    PMultiGetRequestV2 multi_get_request;
    // Initialize the base struct of PMultiGetRequestV2
    multi_get_request.set_be_exec_version(state->be_exec_version());
    multi_get_request.set_wg_id(state->get_query_ctx()->workload_group()->id());
    multi_get_request.set_file_cache_remote_only_on_miss(
            config::is_cloud_mode() &&
            state->query_options().enable_topn_lazy_mat_phase2_no_write_file_cache);
    auto* query_id = multi_get_request.mutable_query_id();
    query_id->set_hi(state->query_id().hi);
    query_id->set_lo(state->query_id().lo);
    DCHECK_EQ(materialization_node.column_descs_lists.size(),
              materialization_node.slot_locs_lists.size());

    const auto& tuple_desc =
            state->desc_tbl().get_tuple_descriptor(materialization_node.intermediate_tuple_id);
    const auto& slots = tuple_desc->slots();
    response_blocks = std::vector<MutableBlock>(materialization_node.column_descs_lists.size());

    for (int i = 0; i < materialization_node.column_descs_lists.size(); ++i) {
        auto* request_block_desc = multi_get_request.add_request_block_descs();
        request_block_desc->set_fetch_row_store(materialization_node.fetch_row_stores[i]);
        // Initialize the column_descs and slot_locs
        const auto& column_descs = materialization_node.column_descs_lists[i];
        for (const auto& column_desc_item : column_descs) {
            TabletColumn(column_desc_item).to_schema_pb(request_block_desc->add_column_descs());
        }

        const auto& slot_locs = materialization_node.slot_locs_lists[i];
        tuple_desc->to_protobuf(request_block_desc->mutable_desc());

        const auto& column_idxs = materialization_node.column_idxs_lists[i];
        for (auto idx : column_idxs) {
            request_block_desc->add_column_idxs(idx);
        }

        std::vector<SlotDescriptor*> slots_res;
        for (const auto& slot_loc_item : slot_locs) {
            slots[slot_loc_item]->to_protobuf(request_block_desc->add_slots());
            slots_res.emplace_back(slots[slot_loc_item]);
        }
        response_blocks[i] = MutableBlock(Block(slots_res, 10));
    }

    // Initialize the stubs and requests for each BE
    for (const auto& node_info : materialization_node.nodes_info.nodes) {
        auto client = ExecEnv::GetInstance()->brpc_internal_client_cache()->get_client(
                node_info.host, node_info.async_internal_port);
        if (!client) {
            LOG(WARNING) << "Get rpc stub failed, host=" << node_info.host
                         << ", port=" << node_info.async_internal_port;
            return Status::InternalError("RowIDFetcher failed to init rpc client, host={}, port={}",
                                         node_info.host, node_info.async_internal_port);
        }
        rpc_struct_map.emplace(node_info.id,
                               FetchRpcStruct {.stub = std::move(client),
                                               .cntl = std::make_unique<brpc::Controller>(),
                                               .request = multi_get_request,
                                               .response = PMultiGetResponseV2(),
                                               .backend_address = fmt::format(
                                                       "id={} {}:{}", node_info.id, node_info.host,
                                                       node_info.async_internal_port)});
    }

    return Status::OK();
}

Status MaterializationOperator::init(const doris::TPlanNode& tnode, doris::RuntimeState* state) {
    RETURN_IF_ERROR(OperatorXBase::init(tnode, state));
    DCHECK(tnode.__isset.materialization_node);
    _materialization_node = tnode.materialization_node;
    // Create result_expr_ctx_lists_ from thrift exprs.
    const auto& fetch_expr_lists = tnode.materialization_node.fetch_expr_lists;
    RETURN_IF_ERROR(VExpr::create_expr_trees(fetch_expr_lists, _rowid_exprs));
    return Status::OK();
}

Status MaterializationOperator::prepare(RuntimeState* state) {
    RETURN_IF_ERROR(Base::prepare(state));
    RETURN_IF_ERROR(
            VExpr::prepare(_rowid_exprs, state, _child->operator_row_desc_after_projection()));
    RETURN_IF_ERROR(VExpr::open(_rowid_exprs, state));
    return Status::OK();
}

bool MaterializationOperator::need_more_input_data(RuntimeState* state) const {
    auto& local_state = get_local_state(state);
    return !local_state._materialization_state.origin_block.rows() &&
           !local_state._materialization_state.eos;
}

Status MaterializationOperator::pull(RuntimeState* state, Block* output_block, bool* eos) const {
    auto& local_state = get_local_state(state);
    output_block->clear();
    if (local_state._materialization_state.need_merge_block) {
        local_state._materialization_state.get_block(output_block);
    }
    *eos = local_state._materialization_state.eos;

    if (*eos) {
        for (const auto& [backend_id, child_info] :
             local_state._materialization_state.backend_profile_info_string) {
            auto* child_profile = local_state.operator_profile()->create_child(
                    "RowIDFetcher: BackendId:" + std::to_string(backend_id));
            for (const auto& [info_key, info_value] : child_info) {
                child_profile->add_info_string(info_key, "{" + fmt::to_string(info_value) + "}");
            }
            local_state.operator_profile()->add_child(child_profile, true);
        }
    }

    return Status::OK();
}

Status MaterializationOperator::push(RuntimeState* state, Block* in_block, bool eos) const {
    auto& local_state = get_local_state(state);
    // StatefulOperatorX::get_block_impl already times push() with this counter.
    // Nesting the same timer counts the synchronous row-fetch RPC wait twice.
    if (!local_state._materialization_state.rpc_struct_inited) {
        RETURN_IF_ERROR(local_state._materialization_state.init_multi_requests(
                _materialization_node, state));
    }

    if (in_block->rows() > 0 || eos) {
        // execute the rowid exprs
        Columns columns;
        if (in_block->rows() != 0) {
            local_state._materialization_state.rowid_locs.resize(_rowid_exprs.size());
            for (int i = 0; i < _rowid_exprs.size(); ++i) {
                const auto& rowid_expr = _rowid_exprs[i];
                RETURN_IF_ERROR(rowid_expr->execute(
                        in_block, &local_state._materialization_state.rowid_locs[i]));
                columns.emplace_back(
                        in_block->get_by_position(local_state._materialization_state.rowid_locs[i])
                                .column);
            }
            local_state._materialization_state.origin_block.swap(*in_block);
        }
        RETURN_IF_ERROR(local_state._materialization_state.create_muiltget_result(columns, eos));

        auto size = local_state._materialization_state.rpc_struct_map.size();
        bthread::CountdownEvent counter(static_cast<int>(size));
        MonotonicStopWatch rpc_timer(true);
        for (auto& [backend_id, rpc_struct] : local_state._materialization_state.rpc_struct_map) {
            // A backend skipped this batch may still have a response from the previous batch.
            rpc_struct.response.Clear();
            if (count_request_rows(rpc_struct.request) == 0) {
                counter.signal();
                continue;
            }
            auto* callback = brpc::NewCallback(fetch_callback, &counter);
            rpc_struct.cntl->set_timeout_ms(state->execution_timeout() * 1000);
            // send brpc request
            rpc_struct.stub->multiget_data_v2(rpc_struct.cntl.get(), &rpc_struct.request,
                                              &rpc_struct.response, callback);
        }
        counter.wait();
        if (auto time = rpc_timer.elapsed_time(); time > local_state._max_rpc_timer->value()) {
            local_state._max_rpc_timer->set(time);
        }

        RETURN_IF_ERROR(local_state._materialization_state.validate_rpc_results(node_id()));

        if (local_state._materialization_state.need_merge_block) {
            SCOPED_TIMER(local_state._merge_response_timer);
            RETURN_IF_ERROR(local_state._materialization_state.merge_multi_response(
                    local_state.operator_profile()));
            local_state._max_rows_per_backend_counter->set(
                    (int64_t)local_state._materialization_state._max_rows_per_backend);
        }
    }

    return Status::OK();
}

} // namespace doris
