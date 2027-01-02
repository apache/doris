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

#include "exec/scan/file_scanner_v2.h"

#include <bvar/reducer.h>
#include <gen_cpp/Exprs_types.h>
#include <gen_cpp/PlanNodes_types.h>

#include <algorithm>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "common/cast_set.h"
#include "common/config.h"
#include "common/consts.h"
#include "common/logging.h"
#include "common/metrics/doris_metrics.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/data_type/data_type.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "core/string_ref.h"
#include "core/string_view.h"
#include "cpp/sync_point.h"
#include "exec/common/util.hpp"
#include "exec/operator/scan_operator.h"
#include "exec/scan/access_path_parser.h"
#include "exec/scan/file_scan_io_context.h"
#include "exec/scan/file_scan_range_utils.h"
#include "exprs/runtime_filter_expr.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "exprs/vslot_ref.h"
#include "format/format_common.h"
#include "format/table/iceberg_scan_semantics.h"
#include "format_v2/column_mapper.h"
#include "format_v2/jni/iceberg_sys_table_reader.h"
#include "format_v2/jni/jdbc_reader.h"
#include "format_v2/jni/max_compute_jni_reader.h"
#include "format_v2/jni/trino_connector_jni_reader.h"
#include "format_v2/native_table_reader.h"
#include "format_v2/predicate_snapshot.h"
#include "format_v2/table/adbc_reader.h"
#include "format_v2/table/es_reader.h"
#include "format_v2/table/fluss_hybrid_reader.h"
#include "format_v2/table/hive_reader.h"
#include "format_v2/table/hudi_reader.h"
#include "format_v2/table/iceberg_position_delete_sys_table_reader.h"
#include "format_v2/table/iceberg_reader.h"
#include "format_v2/table/lance_reader.h"
#include "format_v2/table/load_reader.h"
#include "format_v2/table/mongodb_reader.h"
#include "format_v2/table/paimon_reader.h"
#include "format_v2/table/remote_doris_reader.h"
#include "format_v2/wal/wal_table_reader.h"
#include "io/cache/block_file_cache_profile.h"
#include "io/fs/file_meta_cache.h"
#include "io/io_common.h"
#include "runtime/descriptors.h"
#include "runtime/exec_env.h"
#include "runtime/file_scan_profile.h"
#include "runtime/memory/thread_mem_tracker_mgr.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "service/backend_options.h"
#include "storage/id_manager.h"
#include "util/stopwatch.hpp"
#include "util/string_util.h"

namespace doris {
const std::string FileScannerV2::FileReadBytesProfile = "FileReadBytes";
const std::string FileScannerV2::FileReadTimeProfile = "FileReadTime";

namespace {

bvar::Adder<uint64_t> file_not_found("file_scanner_file_not_found");

std::string table_format_name(const TFileRangeDesc& range);

std::string table_format_name(const TFileRangeDesc& range) {
    return range.__isset.table_format_params ? range.table_format_params.table_format_type
                                             : "NotSet";
}

TFileFormatType::type get_range_format_type(const TFileScanRangeParams& params,
                                            const TFileRangeDesc& range) {
    return range.__isset.format_type ? range.format_type : params.format_type;
}

bool contains_variant_type(const DataTypePtr& input) {
    const auto type = remove_nullable(input);
    switch (type->get_primitive_type()) {
    case TYPE_VARIANT:
        return true;
    case TYPE_ARRAY:
        return contains_variant_type(assert_cast<const DataTypeArray&>(*type).get_nested_type());
    case TYPE_MAP: {
        const auto& map = assert_cast<const DataTypeMap&>(*type);
        return contains_variant_type(map.get_key_type()) ||
               contains_variant_type(map.get_value_type());
    }
    case TYPE_STRUCT:
        return std::ranges::any_of(assert_cast<const DataTypeStruct&>(*type).get_elements(),
                                   contains_variant_type);
    default:
        return false;
    }
}

bool is_legacy_virtual_slot(const std::string& column_name) {
    return column_name.starts_with(BeConsts::GLOBAL_ROWID_COL) ||
           iequal(column_name, BeConsts::ICEBERG_ROWID_COL);
}

bool is_partition_slot(const TFileScanSlotInfo& slot_info, const std::string& column_name) {
    if (slot_info.__isset.category) {
        return slot_info.category == TColumnCategory::PARTITION_KEY;
    }
    return !slot_info.is_file_slot && !is_legacy_virtual_slot(column_name);
}

bool is_data_file_slot(const TFileScanSlotInfo& slot_info, const std::string& column_name) {
    // CSV and other non-self-describing formats need FE slot descriptors for only the columns that
    // are physically read from the file. Partition/default/virtual columns stay in NativeTableReader's
    // mapping layer and are materialized after the file-local block is read. New FE provides an
    // explicit category; old FE falls back to `is_file_slot`.
    if (slot_info.__isset.category) {
        return slot_info.category == TColumnCategory::REGULAR ||
               slot_info.category == TColumnCategory::GENERATED;
    }
    return slot_info.is_file_slot && !is_legacy_virtual_slot(column_name);
}

Status rewrite_slot_refs_to_global_index(
        VExprSPtr* expr,
        const std::unordered_map<int32_t, format::GlobalIndex>& slot_id_to_global_index) {
    DORIS_CHECK(expr != nullptr);
    if (*expr == nullptr) {
        return Status::OK();
    }
    if (auto* runtime_filter = dynamic_cast<RuntimeFilterExpr*>(expr->get());
        runtime_filter != nullptr) {
        auto impl = runtime_filter->get_impl();
        DORIS_CHECK(impl != nullptr);
        RETURN_IF_ERROR(rewrite_slot_refs_to_global_index(&impl, slot_id_to_global_index));
        runtime_filter->set_impl(std::move(impl));
        return Status::OK();
    }
    if ((*expr)->is_slot_ref()) {
        const auto* slot_ref = assert_cast<const VSlotRef*>(expr->get());
        const auto global_index_it = slot_id_to_global_index.find(slot_ref->slot_id());
        if (global_index_it == slot_id_to_global_index.end()) {
            return Status::InternalError(
                    "Can not resolve source slot id {} to a table global index for column {}",
                    slot_ref->slot_id(), slot_ref->column_name());
        }
        const auto global_index = global_index_it->second;
        *expr = VSlotRef::create_shared(cast_set<int>(global_index.value()),
                                        cast_set<int>(global_index.value()), -1,
                                        slot_ref->data_type(), slot_ref->column_name());
        RETURN_IF_ERROR(expr->get()->prepare(nullptr, RowDescriptor(), nullptr));
        return Status::OK();
    }
    auto children = (*expr)->children();
    for (auto& child : children) {
        if (child == nullptr) {
            continue;
        }
        RETURN_IF_ERROR(rewrite_slot_refs_to_global_index(&child, slot_id_to_global_index));
    }
    (*expr)->set_children(std::move(children));
    return Status::OK();
}

} // namespace

int64_t FileScannerV2::_cumulative_profile_delta(int64_t current, int64_t* reported) {
    DORIS_CHECK(reported != nullptr);
    DORIS_CHECK(current >= *reported);
    const int64_t delta = current - *reported;
    *reported = current;
    return delta;
}

FileScannerV2::FileReaderProfileDeltas FileScannerV2::_collect_file_reader_profile_deltas(
        const io::FileReaderStats& stats, int64_t* reported_bytes, int64_t* reported_calls,
        int64_t* reported_time) {
    return {
            .read_bytes =
                    _cumulative_profile_delta(cast_set<int64_t>(stats.read_bytes), reported_bytes),
            .read_calls =
                    _cumulative_profile_delta(cast_set<int64_t>(stats.read_calls), reported_calls),
            .read_time_ns =
                    _cumulative_profile_delta(cast_set<int64_t>(stats.read_time_ns), reported_time),
    };
}

#ifdef BE_TEST
FileScannerV2::FileScannerV2(RuntimeState* state, RuntimeProfile* profile,
                             std::unique_ptr<format::ITableReader> table_reader)
        : Scanner(state, profile), _table_reader(std::move(table_reader)) {}

Status FileScannerV2::TEST_to_file_format(TFileFormatType::type format_type,
                                          format::FileFormat* file_format) {
    return _to_file_format(format_type, file_format);
}

bool FileScannerV2::TEST_is_partition_slot(const TFileScanSlotInfo& slot_info,
                                           const std::string& column_name) {
    return is_partition_slot(slot_info, column_name);
}

bool FileScannerV2::TEST_is_data_file_slot(const TFileScanSlotInfo& slot_info,
                                           const std::string& column_name) {
    return is_data_file_slot(slot_info, column_name);
}

Status FileScannerV2::TEST_rewrite_slot_refs_to_global_index(
        VExprSPtr* expr,
        const std::unordered_map<int32_t, format::GlobalIndex>& slot_id_to_global_index) {
    return rewrite_slot_refs_to_global_index(expr, slot_id_to_global_index);
}

FileScannerV2::RealtimeCounterDeltas FileScannerV2::TEST_collect_realtime_counter_deltas(
        const io::FileReaderStats& file_reader_stats,
        const io::FileCacheStatistics& file_cache_statistics,
        UncachedReaderBytesStorage uncached_reader_bytes_storage, int64_t* last_read_bytes,
        int64_t* last_read_rows, int64_t* last_bytes_read_from_local,
        int64_t* last_bytes_read_from_remote) {
    return _collect_realtime_counter_deltas(file_reader_stats, file_cache_statistics,
                                            uncached_reader_bytes_storage, last_read_bytes,
                                            last_read_rows, last_bytes_read_from_local,
                                            last_bytes_read_from_remote);
}

void FileScannerV2::TEST_report_file_cache_profile(
        RuntimeProfile* profile, const io::FileCacheStatistics& file_cache_statistics) {
    _report_file_cache_profile(profile, file_cache_statistics);
}
#endif

FileScannerV2::FileScannerV2(RuntimeState* state, FileScanLocalState* local_state, int64_t limit,
                             std::shared_ptr<SplitSourceConnector> split_source,
                             RuntimeProfile* profile, ShardedKVCache* kv_cache,
                             const std::unordered_map<std::string, int>* colname_to_slot_id)
        : Scanner(state, local_state, limit, profile),
          _split_source(std::move(split_source)),
          _kv_cache(kv_cache),
          _file_reader_services(
                  std::make_shared<format::FileReaderServices>(format::FileReaderServices {
                          .parquet_profile_cache = local_state->_parquet_profile_cache.get()})),
          _constructed_scanners(local_state->_max_scanners) {
    (void)colname_to_slot_id;
    if (state->get_query_ctx() != nullptr &&
        state->get_query_ctx()->file_scan_range_params_map.count(local_state->parent_id()) > 0) {
        _params = &(state->get_query_ctx()->file_scan_range_params_map[local_state->parent_id()]);
    } else {
        _params = _split_source->get_params();
    }
}

Status FileScannerV2::init(RuntimeState* state) {
    _is_load = state->desc_tbl().get_tuple_descriptor(_params->src_tuple_id) != nullptr;
    auto* profile = _local_state->scanner_profile();
    const auto hierarchy = file_scan_profile::ensure_hierarchy(profile);
    _scanner_total_timer = hierarchy.scanner;
    _io_timer = hierarchy.io;
    _init_timer = ADD_CHILD_TIMER_WITH_LEVEL(profile, "FileScannerV2InitTime",
                                             file_scan_profile::SCANNER, 1);
    _open_timer = ADD_CHILD_TIMER_WITH_LEVEL(profile, "FileScannerV2OpenTime",
                                             file_scan_profile::SCANNER, 1);
    _get_block_timer = ADD_CHILD_TIMER_WITH_LEVEL(profile, "FileScannerV2GetBlockTime",
                                                  file_scan_profile::SCANNER, 1);
    _prepare_split_timer = ADD_CHILD_TIMER_WITH_LEVEL(profile, "FileScannerV2PrepareSplitTime",
                                                      file_scan_profile::SCANNER, 1);
    _get_next_range_timer = ADD_CHILD_TIMER_WITH_LEVEL(profile, "FileScannerV2GetNextRangeTime",
                                                       file_scan_profile::SCANNER, 1);
    _close_timer = ADD_CHILD_TIMER_WITH_LEVEL(profile, "FileScannerV2CloseTime",
                                              file_scan_profile::SCANNER, 1);
    _empty_file_counter = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "EmptyFileNum", TUnit::UNIT,
                                                       file_scan_profile::SCANNER, 1);
    _not_found_file_counter = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "NotFoundFileNum", TUnit::UNIT,
                                                           file_scan_profile::SCANNER, 1);
    _file_counter = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "FileNumber", TUnit::UNIT,
                                                 file_scan_profile::SCANNER, 1);
    _file_read_bytes_counter = ADD_CHILD_COUNTER_WITH_LEVEL(profile, FileReadBytesProfile,
                                                            TUnit::BYTES, file_scan_profile::IO, 1);
    _file_read_calls_counter = ADD_CHILD_COUNTER_WITH_LEVEL(profile, "FileReadCalls", TUnit::UNIT,
                                                            file_scan_profile::IO, 1);
    _file_read_time_counter =
            ADD_CHILD_TIMER_WITH_LEVEL(profile, FileReadTimeProfile, file_scan_profile::IO, 1);
    _adaptive_batch_predicted_rows_counter = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "AdaptiveBatchPredictedRows", TUnit::UNIT, file_scan_profile::SCANNER, 1);
    _adaptive_batch_actual_bytes_counter = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "AdaptiveBatchActualBytes", TUnit::BYTES, file_scan_profile::SCANNER, 1);
    _adaptive_batch_probe_count_counter = ADD_CHILD_COUNTER_WITH_LEVEL(
            profile, "AdaptiveBatchProbeCount", TUnit::UNIT, file_scan_profile::SCANNER, 1);
    SCOPED_TIMER(_scanner_total_timer);
    SCOPED_TIMER(_init_timer);
    _file_cache_statistics = std::make_unique<io::FileCacheStatistics>();
    _file_reader_stats = std::make_unique<io::FileReaderStats>();
    RETURN_IF_ERROR(_init_io_ctx());
    _io_ctx->file_cache_stats = _file_cache_statistics.get();
    _io_ctx->file_reader_stats = _file_reader_stats.get();
    _io_ctx->is_disposable = _state->query_options().disable_file_cache;
    return Status::OK();
}

Status FileScannerV2::_append_current_file_path(Status status) {
    // A multi-file scan may fail while preparing or refreshing its next file, before reading a
    // block. Add the selected path once at the scanner boundary without replacing reader context.
    if (!status.ok()) {
        status.append(". cur path: " + get_current_scan_range_name());
    }
    return status;
}

Status FileScannerV2::_open_impl(RuntimeState* state) {
    SCOPED_TIMER(_scanner_total_timer);
    SCOPED_TIMER(_open_timer);
    return _append_current_file_path(_open_wrapped(state));
}

Status FileScannerV2::_open_wrapped(RuntimeState* state) {
    RETURN_IF_CANCELLED(state);
    RETURN_IF_ERROR(Scanner::_open_impl(state));
    // The first split may open its physical reader eagerly while refining physical children.
    // Synchronize ready filters first so COUNT(*) never treats a future RF carrier as a disposable
    // placeholder.
    const auto rf_status = try_append_late_arrival_runtime_filter();
    if (!rf_status.ok()) {
        // Late RF pushdown is optional and the scheduler already treats refresh failures as
        // best-effort. Keep the original conjunct snapshot instead of failing scanner open after
        // a consumer has transitioned the ready filter to APPLIED.
        LOG(WARNING) << "Failed to append late arrival runtime filter before file scanner open: "
                     << rf_status.to_string();
    }
    RETURN_IF_ERROR(_get_next_scan_range(&_first_scan_range));
    if (_first_scan_range) {
        if (_is_load) {
            _table_reader = std::make_unique<format::LoadTableReader>(
                    state->desc_tbl().get_tuple_descriptor(_params->src_tuple_id),
                    _output_tuple_desc);
        } else {
            RETURN_IF_ERROR(_create_table_reader_for_format(_current_range, &_table_reader));
        }
        DORIS_CHECK(_table_reader != nullptr);
        RETURN_IF_ERROR(_init_expr_ctxes());
        RETURN_IF_ERROR(_init_table_reader(_current_range));
        // Refine the first source split before yielding the scanner worker. Other scanners may be
        // waiting for its physical children, so deferring publication until a later get_block()
        // turn could let those waiters occupy the scan thread pool ahead of the producer.
        bool eos = false;
        RETURN_IF_ERROR(_prepare_next_split(&eos));
    }
    return Status::OK();
}

void FileScannerV2::_release_current_range() {
    // Final counters need the storage type after EOS. Retaining the payload until the
    // next fetch would charge two consecutive oversized singletons at the same time.
    const auto type = _current_range.file_type;
    const bool has_type = _current_range.__isset.file_type;
    // Empty assignment can retain std::string capacity after the charge is released.
    static_cast<void>(std::exchange(_current_split, {}));
    _child_payload_charge.reset();
    if (_table_reader) {
        _table_reader->release_partition_values();
    }
    if (has_type) {
        _current_range.__set_file_type(type);
    }
}

Status FileScannerV2::_get_next_scan_range(bool* has_next) {
    SCOPED_TIMER(_get_next_range_timer);
    DORIS_CHECK(has_next != nullptr);
    _release_current_range();
    RETURN_IF_ERROR(_split_source->get_next_split(has_next, &_current_split, &_should_stop));
    if (*has_next) {
        // Child offsets differ from the immutable source used for row-id lookups.
        if (_current_split.source_range) {
            RETURN_IF_ERROR(SplitPayloadCharge::duplicate(_current_split.payload_charge,
                                                          &_child_payload_charge));
            _current_range = _current_split.materialize_range();
        } else if (_current_split.clear_table_level_row_count) {
            _current_range.table_format_params.__isset.table_level_row_count = false;
        }
        RETURN_IF_ERROR(validate_file_scan_support(*_params, &_current_range));
    }
    return Status::OK();
}

Status FileScannerV2::_retire_current_source_split(std::vector<FileScanSplit> generated_splits) {
    if (!_current_split.is_source_split) {
        return Status::OK();
    }
    const bool transferred_progress = !generated_splits.empty();
    RETURN_IF_ERROR(
            _split_source->finish_source_split(_current_split, std::move(generated_splits)));
    _current_split.is_source_split = false;
    if (transferred_progress) {
        _current_split.source_progress.reset();
    }
    return Status::OK();
}

Status FileScannerV2::_complete_current_split() {
    RETURN_IF_ERROR(_retire_current_source_split());
    if (_current_split.source_progress != nullptr) {
        if (_current_split.source_progress->complete_one()) {
            _state->update_num_finished_scan_range(1);
        }
        _current_split.source_progress.reset();
    }
    return Status::OK();
}

Status FileScannerV2::_get_block_impl(RuntimeState* state, Block* block, bool* eof) {
    SCOPED_TIMER(_scanner_total_timer);
    SCOPED_TIMER(_get_block_timer);
    return _append_current_file_path(_get_block_wrapped(state, block, eof));
}

// Keep split skip/retry/EOF transitions together; the outer wrapper only adds error context.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
Status FileScannerV2::_get_block_wrapped(RuntimeState* state, Block* block, bool* eof) {
    while (true) {
        RETURN_IF_CANCELLED(state);
        if (!_has_prepared_split) {
            RETURN_IF_ERROR(_prepare_next_split(eof));
            if (*eof) {
                return Status::OK();
            }
        }

        {
            if (_table_reader_rf_num != _applied_rf_num) {
                VExprContextSPtrs refreshed_conjuncts;
                RETURN_IF_ERROR(_build_table_conjuncts(&refreshed_conjuncts));
                RETURN_IF_ERROR(_table_reader->refresh_conjuncts(
                        std::move(refreshed_conjuncts), _current_condition_cache_digest(),
                        _applied_rf_num == _total_rf_num, _predicate_snapshot));
                _table_reader_rf_num = _applied_rf_num;
            }
            if (_should_run_adaptive_batch_size()) {
                _table_reader->set_batch_size(_predict_reader_batch_rows());
            }
            const auto status = _table_reader->get_block(block, eof);
            if (!status.ok()) {
                RETURN_IF_ERROR(_handle_split_error(status));
                _has_prepared_split = false;
                block->clear_column_data(cast_set<int64_t>(_projected_columns.size()));
                *eof = false;
                continue;
            }
        }
        if (*eof) {
            RETURN_IF_ERROR(_complete_current_split());
            _has_prepared_split = false;
            *eof = false;
            continue;
        }
        _update_adaptive_batch_size(*block);
        return Status::OK();
    }
}

Status FileScannerV2::_filter_output_block(Block* block) {
    return _append_current_file_path(_contextualize_output_filter_status(
            Scanner::_filter_output_block(block), _get_current_format_type()));
}

bool FileScannerV2::_can_merge_padding_blocks(const Block& /*left*/, const Block& /*right*/) const {
    // A Variant access expression is evaluated above the file reader. Keep each file-local
    // shredded schema intact until that projection turns complete and leaf-only states into a
    // common logical result column.
    return !_has_variant_projection;
}

Status FileScannerV2::_contextualize_output_filter_status(Status status,
                                                          TFileFormatType::type format_type) {
    if (!status.ok() && (format_type == TFileFormatType::FORMAT_ORC ||
                         format_type == TFileFormatType::FORMAT_ORC_ENCRYPTED_DELETES)) {
        // Error-preserving expressions cannot be reordered into the ORC reader and therefore run
        // at the scanner boundary; keep their error context identical to ORC callback failures.
        status.prepend("Orc row reader nextBatch failed. reason = ");
    }
    return status;
}

Status FileScannerV2::_prepare_next_split(bool* eos) {
    SCOPED_TIMER(_prepare_split_timer);
    while (true) {
        bool has_next = _first_scan_range;
        if (!_first_scan_range) {
            RETURN_IF_ERROR(_get_next_scan_range(&has_next));
        }
        _first_scan_range = false;
        if (!has_next || _should_stop) {
            RETURN_IF_ERROR(_complete_current_split());
            *eos = true;
            return Status::OK();
        }
        RETURN_IF_ERROR(_prepare_current_split());
        if (_has_prepared_split) {
            *eos = false;
            return Status::OK();
        }
    }
}

Status FileScannerV2::_prepare_current_split() {
    DORIS_CHECK(_table_reader != nullptr);

    const auto format_type = get_range_format_type(*_params, _current_range);
    _init_adaptive_batch_size_state(format_type);
    if (_block_size_predictor != nullptr) {
        // JNI readers open eagerly in prepare_split(). Always seed the probe before preparing
        // the next split: its metadata-COUNT decision is not available yet, and the state
        // exposed by NativeTableReader can still describe the preceding split. Metadata shortcuts
        // ignore this batch size, while row-scan fallbacks need it for their first physical
        // read batch.
        _table_reader->set_batch_size(_predict_reader_batch_rows());
    }
    std::shared_ptr<SplitPayloadCharge> partition_charge;
    RETURN_IF_ERROR(_reserve_partition_values(_current_range, &partition_charge));
    std::map<std::string, Field> partition_values;
    RETURN_IF_ERROR(_generate_partition_values(_current_range, &partition_values));
    const auto status = _prepare_table_reader_split(_current_range, std::move(partition_values),
                                                    std::move(partition_charge));
    if (status.is<ErrorCode::SPLIT_PRUNED>()) {
        return _complete_current_split();
    }
    if (!status.ok()) {
        return _handle_split_error(status);
    }
    _update_file_counter(_file_counter, _current_split);
    // With a single scanner, scheduling children only repeats reader setup.
    if (!_is_load && _current_split.is_source_split && _constructed_scanners >= 2 &&
        can_refine_source_split(_current_range)) {
        auto result = _table_reader->build_physical_splits(_current_split);
        if (!result) {
            return _handle_split_error(result.error());
        }
        if (auto& plan = result.value(); plan.has_value()) {
            RETURN_IF_ERROR(_table_reader->abort_split());
            if (plan->empty()) {
                return _complete_current_split();
            }
            return _retire_current_source_split(std::move(*plan));
        }
    }
    if (_current_split.is_source_split) {
        // Non-refinable and metadata-only source splits are already fully prepared and cannot
        // publish children. Release the source reservation before yielding the scanner worker
        // so waiters never depend on a later get_block() turn to observe completion.
        RETURN_IF_ERROR(_retire_current_source_split());
    }
    _has_prepared_split = true;
    _table_reader_rf_num = _applied_rf_num;
    return Status::OK();
}

Status FileScannerV2::_init_table_reader(const TFileRangeDesc& range) {
    const auto format_type = get_range_format_type(*_params, range);
    format::FileFormat file_format;
    RETURN_IF_ERROR(_to_file_format(format_type, &file_format));
    DORIS_CHECK(_table_reader != nullptr);

    VExprContextSPtrs table_conjuncts;
    RETURN_IF_ERROR(_build_table_conjuncts(&table_conjuncts));
    std::optional<std::vector<format::GlobalIndex>> push_down_count_columns;
    if (_local_state != nullptr) {
        const auto& push_down_count_slot_ids = _local_state->get_push_down_count_slot_ids();
        if (push_down_count_slot_ids.has_value()) {
            push_down_count_columns.emplace();
            push_down_count_columns->reserve(push_down_count_slot_ids->size());
            for (const auto slot_id : *push_down_count_slot_ids) {
                const auto global_index_it = _slot_id_to_global_index.find(slot_id);
                if (global_index_it == _slot_id_to_global_index.end()) {
                    return Status::InternalError(
                            "Pushed-down COUNT argument is not a projected file scan slot, "
                            "slot_id={}",
                            slot_id);
                }
                push_down_count_columns->push_back(global_index_it->second);
            }
        }
    }
    // A mixed scan can start with a plaintext file. The shared PME marker keeps COUNT on the
    // physical path for the whole reader, so later data/delete keys cannot be bypassed by metadata.
    const bool native_encryption = is_file_encryption_format(_params->format_type) ||
                                   is_file_encryption_format(format_type);
    RETURN_IF_ERROR(_table_reader->init({
            .projected_columns = _projected_columns,
            .conjuncts = std::move(table_conjuncts),
            .format = file_format,
            .scan_params = const_cast<TFileScanRangeParams*>(_params),
            .io_ctx = _io_ctx,
            .runtime_state = _state,
            .scanner_profile = _local_state != nullptr ? _local_state->scanner_profile() : _profile,
            .file_reader_services = _file_reader_services,
            .file_slot_descs = &_file_slot_descs,
            .push_down_agg_type = _local_state != nullptr && !native_encryption
                                          ? _local_state->get_push_down_agg_type()
                                          : TPushAggOp::type::NONE,
            .push_down_count_columns = std::move(push_down_count_columns),
            .count_star_projection_only = native_encryption && _local_state != nullptr &&
                                          _local_state->is_count_star_pushdown(),
            .condition_cache_digest =
                    _local_state != nullptr ? _local_state->get_condition_cache_digest() : 0,
            .predicate_snapshot = _predicate_snapshot,
    }));
    return Status::OK();
}

Status FileScannerV2::read_by_rows(const TFileRangeDesc& range, const std::list<int64_t>& row_ids,
                                   Block* result_block, int64_t* init_reader_ms,
                                   int64_t* get_block_ms,
                                   const std::shared_ptr<SplitPayloadCharge>& payload_charge) {
    if (payload_charge) {
        // The fetch range has shed its delete files. Weigh the remaining fields on the
        // original query, even though the second-phase worker has a separate tracker.
        RETURN_IF_ERROR(SplitPayloadCharge::acquire(range, payload_charge->tracker(),
                                                    &_current_split.payload_charge));
    }
    auto status = _read_by_rows_wrapped(range, row_ids, result_block, init_reader_ms, get_block_ms);
    // Phase-two materialization must return every requested row or fail, even when ordinary
    // scans may skip missing files. Observe once at this boundary, without requiring an IOContext
    // on initialization failures or changing reader cleanup and error propagation.
    _observe_not_found(status, false);
    return _append_current_file_path(std::move(status));
}

// Keep timed initialization, row-id materialization, and reader cleanup in the same path.
// NOLINTNEXTLINE(readability-function-cognitive-complexity)
Status FileScannerV2::_read_by_rows_wrapped(const TFileRangeDesc& range,
                                            const std::list<int64_t>& row_ids, Block* result_block,
                                            int64_t* init_reader_ms, int64_t* get_block_ms) {
    DORIS_CHECK(result_block != nullptr);
    DORIS_CHECK(init_reader_ms != nullptr);
    DORIS_CHECK(get_block_ms != nullptr);
    _current_range = range;
    RETURN_IF_ERROR(validate_file_scan_support(*_params, &range));
    const auto format_type = get_range_format_type(*_params, range);
    if (format_type != TFileFormatType::FORMAT_PARQUET &&
        format_type != TFileFormatType::FORMAT_PARQUET_PME &&
        format_type != TFileFormatType::FORMAT_ORC &&
        format_type != TFileFormatType::FORMAT_ORC_ENCRYPTED_DELETES &&
        format_type != TFileFormatType::FORMAT_AVRO &&
        format_type != TFileFormatType::FORMAT_AVRO_ENCRYPTED) {
        return Status::NotSupported(
                "FileScannerV2 row-id fetch supports only Parquet, encrypted Parquet, ORC and "
                "Avro, file format={}",
                to_string(format_type));
    }

    _file_cache_statistics = std::make_unique<io::FileCacheStatistics>();
    _file_reader_stats = std::make_unique<io::FileReaderStats>();
    _file_read_bytes_counter =
            ADD_COUNTER_WITH_LEVEL(_profile, FileReadBytesProfile, TUnit::BYTES, 1);
    _file_read_time_counter = ADD_TIMER_WITH_LEVEL(_profile, FileReadTimeProfile, 1);
    RETURN_IF_ERROR(_init_io_ctx());
    _io_ctx->file_cache_stats = _file_cache_statistics.get();
    _io_ctx->file_reader_stats = _file_reader_stats.get();
    _io_ctx->is_disposable = _state->query_options().disable_file_cache;

    MonotonicStopWatch init_watch;
    init_watch.start();
    auto init_status = [&]() -> Status {
        RETURN_IF_ERROR(_create_table_reader_for_format(range, &_table_reader));
        TEST_SYNC_POINT_CALLBACK("FileScannerV2::read_by_rows::create_reader", &_table_reader);
        DORIS_CHECK(_table_reader != nullptr);
        RETURN_IF_ERROR(_init_expr_ctxes());
        RETURN_IF_ERROR(_init_table_reader(range));
        std::shared_ptr<SplitPayloadCharge> partition_charge;
        RETURN_IF_ERROR(_reserve_partition_values(range, &partition_charge));
        std::map<std::string, Field> partition_values;
        RETURN_IF_ERROR(_generate_partition_values(range, &partition_values));
        format::FileFormat current_split_format;
        RETURN_IF_ERROR(_to_file_format(format_type, &current_split_format));
        std::vector<int64_t> requested_rows(row_ids.begin(), row_ids.end());
        _table_reader->set_batch_size(std::max<size_t>(requested_rows.size(), 1));
        std::shared_ptr<SplitPayloadCharge> options_charge;
        RETURN_IF_ERROR(
                SplitPayloadCharge::duplicate(_current_split.payload_charge, &options_charge));
        RETURN_IF_ERROR(_table_reader->prepare_split({
                .partition_charge = std::move(partition_charge),
                .partition_values = std::move(partition_values),
                .conjuncts = std::nullopt,
                .partition_prune_conjuncts = {},
                .all_runtime_filters_applied = true,
                .condition_cache_digest = 0,
                .cache = nullptr,
                .payload_charge = std::move(options_charge),
                .current_range = range,
                .current_split_format = current_split_format,
                .global_rowid_context = std::nullopt,
                .row_ids = std::move(requested_rows),
        }));
        return Status::OK();
    }();
    *init_reader_ms += init_watch.elapsed_time() / 1000 / 1000;
    RETURN_IF_ERROR(init_status);

    MonotonicStopWatch read_watch;
    read_watch.start();
    auto read_status = [&]() -> Status {
        Block read_block = result_block->clone_empty();
        ScopedMutableBlock mutable_result(result_block);
        bool eof = false;
        while (!eof) {
            RETURN_IF_ERROR(_table_reader->get_block(&read_block, &eof));
            if (read_block.rows() > 0) {
                RETURN_IF_ERROR(mutable_result.mutable_block().merge(read_block));
            }
        }
        return Status::OK();
    }();
    *get_block_ms += read_watch.elapsed_time() / 1000 / 1000;
    RETURN_IF_ERROR(read_status);

    RETURN_IF_ERROR(_table_reader->close());
    _table_reader.reset();
    COUNTER_UPDATE(_file_read_bytes_counter, _file_reader_stats->read_bytes);
    COUNTER_UPDATE(_file_read_time_counter, _file_reader_stats->read_time_ns);
    return Status::OK();
}

Status FileScannerV2::_create_table_reader_for_format(
        const TFileRangeDesc& range, std::unique_ptr<format::ITableReader>* reader) const {
    DORIS_CHECK(reader != nullptr);
    const auto file_format = get_range_format_type(*_params, range);
    if (file_format == TFileFormatType::FORMAT_WAL) {
        *reader = std::make_unique<format::wal::WalTableReader>();
        return Status::OK();
    }
    const auto table_format = table_format_name(range);
    if (table_format == "NotSet" || table_format == "tvf") {
        *reader = std::make_unique<format::NativeTableReader>();
    } else if (table_format == "hive") {
        *reader = format::hive::HiveReader::create_unique();
    } else if (table_format == "iceberg") {
        if (is_iceberg_position_deletes_sys_table(range)) {
            *reader = std::make_unique<format::iceberg::IcebergPositionDeleteSysTableV2Reader>();
        } else if (get_range_format_type(*_params, range) == TFileFormatType::FORMAT_JNI) {
            *reader = std::make_unique<format::iceberg::IcebergSysTableJniReader>();
        } else {
            *reader = std::make_unique<format::iceberg::IcebergTableReader>();
        }
    } else if (table_format == "lance") {
        *reader = std::make_unique<format::lance::LanceTableReader>();
    } else if (table_format == "paimon") {
        *reader = std::make_unique<format::paimon::PaimonHybridReader>();
    } else if (table_format == "hudi") {
        *reader = std::make_unique<format::hudi::HudiHybridReader>();
    } else if (table_format == "fluss") {
        *reader = std::make_unique<format::fluss::FlussHybridReader>();
    } else if (table_format == "jdbc") {
        *reader = std::make_unique<format::jdbc::JdbcJniReader>();
    } else if (table_format == "max_compute") {
        const auto* mc_desc =
                static_cast<const MaxComputeTableDescriptor*>(_output_tuple_desc->table_desc());
        RETURN_IF_ERROR(mc_desc->init_status());
        *reader = std::make_unique<format::max_compute::MaxComputeJniReader>(mc_desc);
    } else if (table_format == "trino_connector") {
        *reader = std::make_unique<format::trino_connector::TrinoConnectorJniReader>();
    } else if (table_format == "mongodb") {
        *reader = std::make_unique<format::mongodb::MongoReader>();
    } else if (table_format == "es") {
        *reader = std::make_unique<format::es::EsReader>();
    } else if (table_format == "remote_doris") {
        *reader = std::make_unique<format::remote_doris::RemoteDorisReader>();
    } else if (table_format == "adbc") {
        *reader = std::make_unique<format::adbc::AdbcReader>();
    } else {
        return Status::NotSupported("FileScannerV2 does not support table format {}", table_format);
    }
    return Status::OK();
}

Status FileScannerV2::_prepare_table_reader_split(
        const TFileRangeDesc& range, std::map<std::string, Field> partition_values,
        std::shared_ptr<SplitPayloadCharge> partition_charge) {
    const auto format_type = get_range_format_type(*_params, range);
    format::FileFormat current_split_format;
    RETURN_IF_ERROR(_to_file_format(format_type, &current_split_format));
    VExprContextSPtrs conjuncts;
    RETURN_IF_ERROR(_build_table_conjuncts(&conjuncts));
    VExprContextSPtrs partition_prune_conjuncts;
    if (!partition_values.empty()) {
        // A split without partition constants cannot be pruned here, so avoid cloning every
        // conjunct solely for a consumer that must return immediately. FileScannerV2 otherwise
        // keeps safe partition pruning enabled independently of the legacy session gate.
        RETURN_IF_ERROR(_build_table_conjuncts(&partition_prune_conjuncts));
    }
    const auto& source_identity = _current_split.source_identity_range();
    const auto source_start =
            source_identity.__isset.start_offset ? source_identity.start_offset : 0;
    const auto source_size = source_identity.__isset.size ? source_identity.size : -1;
    std::shared_ptr<SplitPayloadCharge> options_charge;
    RETURN_IF_ERROR(SplitPayloadCharge::duplicate(_current_split.payload_charge, &options_charge));
    RETURN_IF_ERROR(_table_reader->prepare_split({
            .partition_charge = std::move(partition_charge),
            .partition_values = std::move(partition_values),
            .conjuncts = std::move(conjuncts),
            .partition_prune_conjuncts = std::move(partition_prune_conjuncts),
            // A metadata COUNT split may span scheduler turns. Do not enter that irreversible
            // synthetic-row path while a runtime filter can still arrive between batches.
            .all_runtime_filters_applied = _applied_rf_num == _total_rf_num,
            .condition_cache_digest = _current_condition_cache_digest(),
            .cache = _kv_cache,
            .payload_charge = std::move(options_charge),
            .current_range = range,
            .current_split_format = current_split_format,
            .file_context = _current_split.file_context,
            .condition_cache_source_range = std::pair(source_start, source_size),
            .condition_cache_split_context = _current_split.condition_cache_split_context,
            .format_split_id = _current_split.format_split_id,
            .format_split_id_end = _current_split.format_split_id_end,
            // A pruned range cannot emit a row ID and must not pin its descriptor in the query map.
            .global_rowid_context = std::nullopt,
            .init_global_rowid_context =
                    [this](auto* context) { return _create_global_rowid_context(context); },
            .row_ids = std::nullopt,
            .predicate_snapshot = _predicate_snapshot,
    }));
    return Status::OK();
}

Status FileScannerV2::_handle_split_error(const Status& status) {
    DCHECK(!status.ok());
    RuntimeProfile::Counter* counter = nullptr;
    if (status.is<ErrorCode::NOT_FOUND>()) {
        const bool ignored = can_ignore_not_found_file(
                _current_range, config::ignore_not_found_file_in_external_table);
        _observe_not_found(status, ignored);
        if (!ignored) {
            return status;
        }
        counter = _not_found_file_counter;
    } else if (status.is<ErrorCode::END_OF_FILE>() && !_should_stop && !_io_ctx->should_stop) {
        // Readers also return EOF for interrupted IO. Only an uninterrupted EOF indicates
        // an empty split that can be counted and marked complete.
        counter = _empty_file_counter;
    } else {
        return status;
    }

    RETURN_IF_ERROR(_table_reader->abort_split());
    COUNTER_UPDATE(counter, 1);
    return _complete_current_split();
}

void FileScannerV2::_observe_not_found(const Status& status, bool ignored) const {
    if (status.is<ErrorCode::NOT_FOUND>()) {
        file_not_found << 1;
        // Iceberg prepare_split also opens auxiliary delete files. The originating error names
        // that object; the data-file range is only scan context, not necessarily the missing file.
        LOG(WARNING) << "FileScanner file not found: query_id=" << print_id(_state->query_id())
                     << " scan_range_path=" << _current_range.path
                     << " ignored=" << (ignored ? "true" : "false")
                     << " error=" << status.to_string_no_stack();
    }
}

bool FileScannerV2::can_refine_source_split(const TFileRangeDesc& range) {
    if (!range.__isset.table_format_params || !range.table_format_params.__isset.iceberg_params) {
        return true;
    }
    const auto& iceberg = range.table_format_params.iceberg_params;
    // Iceberg delete readers build split-local delete state. Refining the data file would rebuild
    // that state for every physical child, so keep the already prepared source reader instead.
    return !iceberg.__isset.delete_files || iceberg.delete_files.empty();
}

void FileScannerV2::_update_file_counter(RuntimeProfile::Counter* counter,
                                         const FileScanSplit& split) {
    if (split.is_source_split) {
        // FileNumber describes FE source ranges, so BE-local physical children must not change it.
        COUNTER_UPDATE(counter, 1);
    }
}

bool FileScannerV2::_should_enable_file_meta_cache() const {
    return ExecEnv::GetInstance()->file_meta_cache()->enabled() &&
           _split_source->num_scan_ranges() < config::max_external_file_meta_cache_num / 3;
}

Status FileScannerV2::_register_external_range(IdFileMap& mappings, int plan_node_id,
                                               const FileScanSplit& split,
                                               bool enable_file_meta_cache, uint32_t* file_id,
                                               const std::shared_ptr<MemTrackerLimiter>& tracker) {
    const auto& range = split.source_identity_range();
    const bool encrypted = range.table_format_params.iceberg_params.__isset.encryption_info;
    // Siblings reuse the parent's mapping. Avoid reserving another full descriptor just to
    // find out it is already registered. Concurrent first publishers still deduplicate under lock.
    if (split.payload_charge || encrypted) {
        if (auto existing = mappings.find_external_file_mapping_id(plan_node_id, range)) {
            *file_id = *existing;
            return Status::OK();
        }
    }
    std::shared_ptr<SplitPayloadCharge> charge;
    if (encrypted && !split.payload_charge) {
        // Eager ranges have no RPC reservation. Their mapping still owns an independent
        // copy and must carry the query budget through the second-phase footer open.
        RETURN_IF_ERROR(SplitPayloadCharge::acquire(range, tracker, &charge));
    } else {
        RETURN_IF_ERROR(SplitPayloadCharge::duplicate(split.payload_charge, &charge));
    }
    auto mapping = std::make_shared<FileMapping>(plan_node_id, range, enable_file_meta_cache);
    mapping->get_external_file_info().payload_charge = std::move(charge);
    *file_id = mappings.get_file_mapping_id(mapping);
    return Status::OK();
}

Status FileScannerV2::_create_global_rowid_context(
        std::optional<format::GlobalRowIdContext>* context) const {
    if (!_need_global_rowid_column) {
        return Status::OK();
    }
    auto& id_file_map = _state->get_id_file_map();
    DORIS_CHECK(id_file_map != nullptr);
    uint32_t file_id;
    RETURN_IF_ERROR(_register_external_range(
            *id_file_map, _local_state->cast<FileScanLocalState>().parent_id(), _current_split,
            _should_enable_file_meta_cache(), &file_id, _state->query_mem_tracker()));
    *context = format::GlobalRowIdContext {
            .version = IdManager::ID_VERSION,
            .backend_id = BackendOptions::get_backend_id(),
            .file_id = file_id,
    };
    return Status::OK();
}

Status FileScannerV2::_reserve_partition_values(const TFileRangeDesc& range,
                                                std::shared_ptr<SplitPayloadCharge>* charge) const {
    const auto& source = _current_split.payload_charge;
    if (!source || !range.__isset.columns_from_path_keys || !range.__isset.columns_from_path ||
        range.columns_from_path_keys.size() != range.columns_from_path.size()) {
        return Status::OK();
    }
    // Decoded Fields own strings separately from the wire descriptor. Reserve before decoding,
    // skipping unbound keys just like _generate_partition_values.
    int64_t bytes = 0;
    for (size_t i = 0; i < range.columns_from_path_keys.size(); ++i) {
        auto it = _partition_slot_descs.find(range.columns_from_path_keys[i]);
        if (it != _partition_slot_descs.end()) {
            auto payload = range.columns_from_path[i].size();
            if (it->second.slot_desc->col_type() == TYPE_VARBINARY) {
                // The range owns the hex literal. Field already charges its non-inline binary
                // buffer unless a row-ID worker allocates it on a different limiter.
                const auto decoded = payload > 2 ? (payload - 2) / 2 : 0;
                const bool is_null = range.__isset.columns_from_path_is_null &&
                                     i < range.columns_from_path_is_null.size() &&
                                     range.columns_from_path_is_null[i];
                SCOPED_INIT_THREAD_CONTEXT();
                auto* manager = thread_context()->thread_mem_tracker_mgr.get();
                payload = 0;
                if (!is_null && decoded > StringView::kInlineSize &&
                    manager->limiter_mem_tracker() != source->tracker().get()) {
                    payload = decoded;
                }
            }
            bytes += cast_set<int64_t>(sizeof(std::pair<const std::string, Field>) +
                                       4 * sizeof(void*) + it->second.canonical_name.size() +
                                       payload);
        }
    }
    return bytes == 0 ? Status::OK()
                      : SplitPayloadCharge::reserve(bytes, source->tracker(), charge);
}

Status FileScannerV2::_generate_partition_values(
        const TFileRangeDesc& range, std::map<std::string, Field>* partition_values) const {
    DORIS_CHECK(partition_values != nullptr);
    partition_values->clear();
    if (!range.__isset.columns_from_path_keys || !range.__isset.columns_from_path) {
        return Status::OK();
    }
    // Split metadata comes from the planner. Reject misaligned values before binding any slot.
    if (range.columns_from_path_keys.size() != range.columns_from_path.size()) {
        return Status::InvalidArgument("Partition key and value counts differ: {} keys, {} values",
                                       range.columns_from_path_keys.size(),
                                       range.columns_from_path.size());
    }
    for (size_t idx = 0; idx < range.columns_from_path_keys.size(); ++idx) {
        const auto& key = range.columns_from_path_keys[idx];
        const auto it = _partition_slot_descs.find(key);
        if (it == _partition_slot_descs.end()) {
            continue;
        }
        const auto& value = range.columns_from_path[idx];
        const bool is_null = range.__isset.columns_from_path_is_null &&
                             idx < range.columns_from_path_is_null.size() &&
                             range.columns_from_path_is_null[idx];
        Field field;
        DORIS_CHECK(it->second.slot_desc != nullptr);
        RETURN_IF_ERROR(_parse_partition_value(it->second.slot_desc, value, is_null, &field));
        partition_values->emplace(it->second.canonical_name, std::move(field));
    }
    return Status::OK();
}

Status FileScannerV2::_parse_partition_value(const SlotDescriptor* slot_desc,
                                             const std::string& value, bool is_null,
                                             Field* field) const {
    DORIS_CHECK(slot_desc != nullptr);
    return format::parse_partition_value(slot_desc->type(), value, is_null, _state, field);
}

Status FileScannerV2::_init_expr_ctxes() {
    _slot_id_to_desc.clear();
    _slot_id_to_global_index.clear();
    _partition_slot_descs.clear();
    _file_slot_descs.clear();
    for (const auto* slot_desc : _output_tuple_desc->slots()) {
        _slot_id_to_desc.emplace(slot_desc->id(), slot_desc);
    }
    DORIS_CHECK(_table_reader != nullptr);
    if (_is_load) {
        // Load required_slots describe the source tuple, not this destination tuple.
        // LoadTableReader owns source projection, defaults and partition materialization.
        _projected_columns.clear();
        for (size_t i = 0; i < _output_tuple_desc->slots().size(); ++i) {
            const auto* slot = _output_tuple_desc->slots()[i];
            _projected_columns.push_back(_build_table_column(slot));
            _slot_id_to_global_index.emplace(slot->id(), format::GlobalIndex(i));
        }
    } else {
        RETURN_IF_ERROR(_build_projected_columns(*_table_reader));
    }
    return Status::OK();
}

Status FileScannerV2::_build_projected_columns(const format::ITableReader& table_reader) {
    _projected_columns.clear();
    _projected_columns.reserve(_params->required_slots.size());
    _need_global_rowid_column = false;
    _has_variant_projection = false;
    format::ProjectedColumnBuildContext build_context {
            .scan_params = _params,
            .range = &_current_range,
            .runtime_state = _state,
    };
    // Field 34 is the rollout boundary for root and nested exact-name precedence.
    const bool prefer_exact_name_match =
            !_params->__isset.history_schema_info || supports_iceberg_scan_semantics_v1(_params);

    for (size_t slot_idx = 0; slot_idx < _params->required_slots.size(); ++slot_idx) {
        const auto& slot_info = _params->required_slots[slot_idx];
        const auto it = _slot_id_to_desc.find(slot_info.slot_id);
        if (it == _slot_id_to_desc.end()) {
            return Status::InternalError("Unknown source slot descriptor, slot_id={}",
                                         slot_info.slot_id);
        }
        auto column = _build_table_column(it->second);
        column.is_synthesized =
                slot_info.__isset.category && slot_info.category == TColumnCategory::SYNTHESIZED;
        _has_variant_projection = _has_variant_projection || contains_variant_type(column.type);
        build_context.slot_desc = it->second;
        if (column.name.starts_with(BeConsts::GLOBAL_ROWID_COL)) {
            _need_global_rowid_column = true;
        }
        RETURN_IF_ERROR(_build_default_expr(slot_info, &column.default_expr));
        build_context.schema_column.reset();
        RETURN_IF_ERROR(table_reader.annotate_projected_column(slot_info, &build_context, &column));
        // Build nested children from access paths generated by the slot's access-path
        // expressions. A projected column can therefore contain only a subset of the schema
        // column's nested children.
        RETURN_IF_ERROR(AccessPathParser::build_nested_children(
                &column, it->second,
                build_context.schema_column.has_value() ? &*build_context.schema_column : nullptr,
                prefer_exact_name_match));
        if (is_partition_slot(slot_info, column.name)) {
            column.is_partition_key = true;
            _partition_slot_descs.emplace(
                    column.name,
                    PartitionSlotInfo {.slot_desc = it->second, .canonical_name = column.name});
            if (column.accepts_partition_aliases()) {
                for (const auto& alias : column.name_mapping) {
                    _partition_slot_descs.emplace(
                            alias, PartitionSlotInfo {.slot_desc = it->second,
                                                      .canonical_name = column.name});
                }
            }
        } else if (is_data_file_slot(slot_info, column.name)) {
            _file_slot_descs.push_back(const_cast<SlotDescriptor*>(it->second));
        }
        const auto global_index = format::GlobalIndex(slot_idx);
        _slot_id_to_global_index.emplace(slot_info.slot_id, global_index);
        _projected_columns.push_back(std::move(column));
    }
#ifndef NDEBUG
    table_reader.validate_projected_columns(build_context);
#endif
    return Status::OK();
}

Status FileScannerV2::_build_default_expr(const TFileScanSlotInfo& slot_info,
                                          VExprContextSPtr* ctx) const {
    DORIS_CHECK(ctx != nullptr);
    if (slot_info.__isset.default_value_expr && !slot_info.default_value_expr.nodes.empty()) {
        return VExpr::create_expr_tree(slot_info.default_value_expr, *ctx);
    }

    if (_params->__isset.default_value_of_src_slot) {
        const auto it = _params->default_value_of_src_slot.find(slot_info.slot_id);
        if (it != _params->default_value_of_src_slot.end() && !it->second.nodes.empty()) {
            return VExpr::create_expr_tree(it->second, *ctx);
        }
    }
    return Status::OK();
}

format::ColumnDefinition FileScannerV2::_build_table_column(const SlotDescriptor* slot_desc) {
    DORIS_CHECK(slot_desc != nullptr);
    format::ColumnDefinition column;
    // TODO(gabriel): why always BY_NAME here?
    column.identifier = Field::create_field<TYPE_STRING>(slot_desc->col_name());
    column.name = slot_desc->col_name();
    column.type = slot_desc->type();
    return column;
}

Status FileScannerV2::_build_table_conjuncts(VExprContextSPtrs* conjuncts) {
    DORIS_CHECK(conjuncts != nullptr);
    conjuncts->clear();
    if (_is_load) {
        return Status::OK();
    }
    conjuncts->reserve(_conjuncts.size());
    for (const auto& conjunct : _conjuncts) {
        VExprSPtr root;
        RETURN_IF_ERROR(format::clone_table_expr_tree(conjunct->root(), &root));
        RETURN_IF_ERROR(rewrite_slot_refs_to_global_index(&root, _slot_id_to_global_index));
        conjuncts->push_back(VExprContext::create_shared(std::move(root)));
    }
    // Ready RF payloads are immutable; only a new arrival replaces Scanner's conjunct set.
    // Keep one lazy key across source/physical splits, including transitions between formats.
    if (_predicate_snapshot_rf_num != _applied_rf_num) {
        _predicate_snapshot = std::make_shared<format::PredicateSnapshot>(*conjuncts);
        _predicate_snapshot_rf_num = _applied_rf_num;
    }
    return Status::OK();
}

TFileFormatType::type FileScannerV2::_get_current_format_type() const {
    return get_range_format_type(*_params, _current_range);
}

Status FileScannerV2::_to_file_format(TFileFormatType::type format_type,
                                      format::FileFormat* file_format) {
    DORIS_CHECK(file_format != nullptr);
    switch (format_type) {
    case TFileFormatType::FORMAT_PARQUET:
    case TFileFormatType::FORMAT_PARQUET_PME:
        *file_format = format::FileFormat::PARQUET;
        return Status::OK();
    case TFileFormatType::FORMAT_ORC:
    case TFileFormatType::FORMAT_ORC_ENCRYPTED_DELETES:
        *file_format = format::FileFormat::ORC;
        return Status::OK();
    case TFileFormatType::FORMAT_AVRO:
    case TFileFormatType::FORMAT_AVRO_ENCRYPTED:
        *file_format = format::FileFormat::AVRO;
        return Status::OK();
    case TFileFormatType::FORMAT_JNI:
        *file_format = format::FileFormat::JNI;
        return Status::OK();
    case TFileFormatType::FORMAT_CSV_PLAIN:
    case TFileFormatType::FORMAT_CSV_GZ:
    case TFileFormatType::FORMAT_CSV_BZ2:
    case TFileFormatType::FORMAT_CSV_LZ4FRAME:
    case TFileFormatType::FORMAT_CSV_LZ4BLOCK:
    case TFileFormatType::FORMAT_CSV_LZOP:
    case TFileFormatType::FORMAT_CSV_DEFLATE:
    case TFileFormatType::FORMAT_CSV_SNAPPYBLOCK:
    case TFileFormatType::FORMAT_PROTO:
        *file_format = format::FileFormat::CSV;
        return Status::OK();
    case TFileFormatType::FORMAT_TEXT:
        *file_format = format::FileFormat::TEXT;
        return Status::OK();
    case TFileFormatType::FORMAT_JSON:
        *file_format = format::FileFormat::JSON;
        return Status::OK();
    case TFileFormatType::FORMAT_ARROW:
        *file_format = format::FileFormat::ARROW;
        return Status::OK();
    case TFileFormatType::FORMAT_MONGODB:
        *file_format = format::FileFormat::MONGODB;
        return Status::OK();
    case TFileFormatType::FORMAT_ES_HTTP:
        *file_format = format::FileFormat::ES_HTTP;
        return Status::OK();
    case TFileFormatType::FORMAT_WAL:
        *file_format = format::FileFormat::WAL;
        return Status::OK();
    case TFileFormatType::FORMAT_LANCE:
        *file_format = format::FileFormat::LANCE;
        return Status::OK();
    default:
        return Status::NotSupported("FileScannerV2 does not support file format {}",
                                    to_string(format_type));
    }
}

Status FileScannerV2::_init_io_ctx() {
    _io_ctx = create_file_scan_io_context(_state);
    return Status::OK();
}

void FileScannerV2::_reset_adaptive_batch_size_state() {
    _block_size_predictor.reset();
    COUNTER_SET(_adaptive_batch_predicted_rows_counter, int64_t(0));
    COUNTER_SET(_adaptive_batch_actual_bytes_counter, int64_t(0));
}

void FileScannerV2::_init_adaptive_batch_size_state(TFileFormatType::type format_type) {
    _reset_adaptive_batch_size_state();
    if (!_should_enable_adaptive_batch_size(format_type)) {
        return;
    }

    // V2 native file readers do not have reliable row-width hints before the first batch. Start
    // every split with a small probe, then learn bytes-per-row from the materialized table block
    // and keep later batches close to RuntimeState::preferred_block_size_bytes().
    _block_size_predictor = std::make_unique<AdaptiveBlockSizePredictor>(
            _state->preferred_block_size_bytes(), 0.0, ADAPTIVE_BATCH_INITIAL_PROBE_ROWS,
            _state->batch_size());
    if (_current_split.source_progress != nullptr) {
        const auto source_history = _current_split.source_progress->adaptive_batch_bytes_per_row();
        if (source_history.has_value()) {
            // Generated children share one FE source budget. Seed the per-scanner predictor from
            // that source so physical refinement does not restart the probe for every child.
            _block_size_predictor->seed_history(*source_history);
        }
    }
}

bool FileScannerV2::_should_enable_adaptive_batch_size(TFileFormatType::type format_type) const {
    if (!config::enable_adaptive_batch_size) {
        return false;
    }
    switch (format_type) {
    case TFileFormatType::FORMAT_PARQUET:
    case TFileFormatType::FORMAT_PARQUET_PME:
    case TFileFormatType::FORMAT_ORC:
    case TFileFormatType::FORMAT_ORC_ENCRYPTED_DELETES:
    // Avro produces materialized blocks and needs the same probe/EWMA byte budget.
    case TFileFormatType::FORMAT_AVRO:
    case TFileFormatType::FORMAT_AVRO_ENCRYPTED:
    case TFileFormatType::FORMAT_CSV_PLAIN:
    case TFileFormatType::FORMAT_CSV_GZ:
    case TFileFormatType::FORMAT_CSV_BZ2:
    case TFileFormatType::FORMAT_CSV_LZ4FRAME:
    case TFileFormatType::FORMAT_CSV_LZ4BLOCK:
    case TFileFormatType::FORMAT_CSV_LZOP:
    case TFileFormatType::FORMAT_CSV_DEFLATE:
    case TFileFormatType::FORMAT_CSV_SNAPPYBLOCK:
    case TFileFormatType::FORMAT_PROTO:
    case TFileFormatType::FORMAT_TEXT:
    case TFileFormatType::FORMAT_JSON:
    case TFileFormatType::FORMAT_JNI:
        return true;
    default:
        return false;
    }
}

bool FileScannerV2::_should_run_adaptive_batch_size() const {
    DORIS_CHECK(_table_reader != nullptr);
    return _should_run_adaptive_batch_size(_block_size_predictor != nullptr,
                                           _table_reader->current_split_uses_aggregate_pushdown());
}

bool FileScannerV2::_should_run_adaptive_batch_size(bool predictor_initialized,
                                                    bool current_split_uses_aggregate_pushdown) {
    // COUNT carriers and MIN/MAX candidates are not physical row-width samples. Use the selected
    // execution path: unsupported aggregates still materialize normal rows and need adaptive batching.
    return predictor_initialized && !current_split_uses_aggregate_pushdown;
}

size_t FileScannerV2::_predict_reader_batch_rows() {
    DORIS_CHECK(_block_size_predictor != nullptr);
    // Before history exists this returns the probe row count; after update(), it returns roughly
    // preferred_block_size_bytes / EWMA(bytes_per_row), capped by RuntimeState::batch_size().
    const size_t predicted_rows = _block_size_predictor->predict_next_rows();
    COUNTER_SET(_adaptive_batch_predicted_rows_counter, static_cast<int64_t>(predicted_rows));
    return predicted_rows;
}

void FileScannerV2::_update_adaptive_batch_size(const Block& block) {
    if (!_should_run_adaptive_batch_size()) {
        return;
    }
    COUNTER_SET(_adaptive_batch_actual_bytes_counter, static_cast<int64_t>(block.bytes()));
    if (block.rows() == 0) {
        return;
    }
    // The sample is taken after NativeTableReader has finalized file-local columns to table columns.
    // This matches the memory shape seen by upstream operators and catches very wide nested
    // columns, such as map/string payloads, after the first probe batch.
    bool first_history_sample = !_block_size_predictor->has_history();
    _block_size_predictor->update(block);
    if (_current_split.source_progress != nullptr) {
        first_history_sample = _current_split.source_progress->update_adaptive_batch_bytes_per_row(
                static_cast<double>(block.bytes()) / static_cast<double>(block.rows()));
    }
    if (first_history_sample) {
        // Concurrent children may all start before the first sample is visible. Count the source's
        // synchronized first sample once instead of reporting one cold probe per racing child.
        COUNTER_UPDATE(_adaptive_batch_probe_count_counter, 1);
    }
}

Status FileScannerV2::close(RuntimeState* state) {
    SCOPED_TIMER(_scanner_total_timer);
    SCOPED_TIMER(_close_timer);
    if (!_try_close()) {
        return Status::OK();
    }
    if (_table_reader != nullptr) {
        const auto close_status = _table_reader->close();
        if (!close_status.ok()) {
            // A failed reader close remains retryable, but this scanner can no longer publish
            // useful children. Retire its source reservation so peer scanners are not stranded.
            const auto split_status = _complete_current_split();
            _is_closed.store(false);
            if (!split_status.ok()) {
                return split_status;
            }
            return close_status;
        }
        _report_condition_cache_profile();
        _table_reader.reset();
    }
    RETURN_IF_ERROR(_complete_current_split());
    _release_current_range();
    return Scanner::close(state);
}

void FileScannerV2::try_stop() {
    Scanner::try_stop();
    _split_source->stop();
    if (_io_ctx) {
        _io_ctx->should_stop = true;
    }
}

void FileScannerV2::update_realtime_counters() {
    if (_file_reader_stats == nullptr) {
        return;
    }
    DORIS_CHECK(_file_cache_statistics != nullptr);
    auto* local_state = static_cast<FileScanLocalState*>(_local_state);
    const auto file_type =
            _current_range.__isset.file_type
                    ? _current_range.file_type
                    : (_params != nullptr && _params->__isset.file_type ? _params->file_type
                                                                        : TFileType::FILE_LOCAL);
    const auto deltas = _collect_realtime_counter_deltas(
            *_file_reader_stats, *_file_cache_statistics, _uncached_reader_bytes_storage(file_type),
            &_last_read_bytes, &_last_read_rows, &_last_bytes_read_from_local,
            &_last_bytes_read_from_remote);

    COUNTER_UPDATE(local_state->_scan_bytes, deltas.scan_bytes);
    COUNTER_UPDATE(local_state->_scan_rows, deltas.scan_rows);

    _state->get_query_ctx()->resource_ctx()->io_context()->update_scan_rows(deltas.scan_rows);
    _state->get_query_ctx()->resource_ctx()->io_context()->update_scan_bytes(deltas.scan_bytes);
    _state->get_query_ctx()->resource_ctx()->io_context()->update_scan_bytes_from_local_storage(
            deltas.scan_bytes_from_local_storage);
    _state->get_query_ctx()->resource_ctx()->io_context()->update_scan_bytes_from_remote_storage(
            deltas.scan_bytes_from_remote_storage);

    // Scanner instances share these profile counters. Publish only scanner-private deltas so one
    // scanner cannot erase or double count values already contributed by a sibling.
    const auto profile_deltas = _collect_file_reader_profile_deltas(
            *_file_reader_stats, &_reported_file_read_bytes, &_reported_file_read_calls,
            &_reported_file_read_time);
    COUNTER_UPDATE(_file_read_bytes_counter, profile_deltas.read_bytes);
    COUNTER_UPDATE(_file_read_calls_counter, profile_deltas.read_calls);
    COUNTER_UPDATE(_file_read_time_counter, profile_deltas.read_time_ns);

    DorisMetrics::instance()->query_scan_bytes->increment(deltas.scan_bytes);
    DorisMetrics::instance()->query_scan_rows->increment(deltas.scan_rows);
    DorisMetrics::instance()->query_scan_bytes_from_local->increment(
            deltas.scan_bytes_from_local_storage);
    DorisMetrics::instance()->query_scan_bytes_from_remote->increment(
            deltas.scan_bytes_from_remote_storage);
}

FileScannerV2::RealtimeCounterDeltas FileScannerV2::_collect_realtime_counter_deltas(
        const io::FileReaderStats& file_reader_stats,
        const io::FileCacheStatistics& file_cache_statistics,
        UncachedReaderBytesStorage uncached_reader_bytes_storage, int64_t* last_read_bytes,
        int64_t* last_read_rows, int64_t* last_bytes_read_from_local,
        int64_t* last_bytes_read_from_remote) {
    DORIS_CHECK(last_read_bytes != nullptr);
    DORIS_CHECK(last_read_rows != nullptr);
    DORIS_CHECK(last_bytes_read_from_local != nullptr);
    DORIS_CHECK(last_bytes_read_from_remote != nullptr);

    const int64_t read_bytes = cast_set<int64_t>(file_reader_stats.read_bytes);
    const int64_t read_rows = cast_set<int64_t>(file_reader_stats.read_rows);
    const int64_t bytes_read_from_local = file_cache_statistics.bytes_read_from_local;
    const int64_t bytes_read_from_remote = file_cache_statistics.bytes_read_from_remote;
    DORIS_CHECK(read_bytes >= *last_read_bytes);
    DORIS_CHECK(read_rows >= *last_read_rows);
    DORIS_CHECK(bytes_read_from_local >= *last_bytes_read_from_local);
    DORIS_CHECK(bytes_read_from_remote >= *last_bytes_read_from_remote);

    RealtimeCounterDeltas deltas;
    deltas.scan_rows = read_rows - *last_read_rows;
    deltas.scan_bytes = read_bytes - *last_read_bytes;
    // Peer cache is a known cache source, but it is not remote object storage.
    const bool has_cache_source_stats = file_cache_statistics.num_local_io_total != 0 ||
                                        file_cache_statistics.num_remote_io_total != 0 ||
                                        file_cache_statistics.num_peer_io_total != 0 ||
                                        bytes_read_from_local != 0 || bytes_read_from_remote != 0 ||
                                        file_cache_statistics.bytes_read_from_peer != 0;
    if (!has_cache_source_stats) {
        switch (uncached_reader_bytes_storage) {
        case UncachedReaderBytesStorage::LOCAL:
            deltas.scan_bytes_from_local_storage = deltas.scan_bytes;
            break;
        case UncachedReaderBytesStorage::REMOTE:
            deltas.scan_bytes_from_remote_storage = deltas.scan_bytes;
            break;
        case UncachedReaderBytesStorage::NONE:
            break;
        }
    } else {
        deltas.scan_bytes_from_local_storage = bytes_read_from_local - *last_bytes_read_from_local;
        deltas.scan_bytes_from_remote_storage =
                bytes_read_from_remote - *last_bytes_read_from_remote;
    }

    *last_read_bytes = read_bytes;
    *last_read_rows = read_rows;
    *last_bytes_read_from_local = bytes_read_from_local;
    *last_bytes_read_from_remote = bytes_read_from_remote;
    return deltas;
}

FileScannerV2::UncachedReaderBytesStorage FileScannerV2::_uncached_reader_bytes_storage(
        TFileType::type file_type) {
    switch (file_type) {
    case TFileType::FILE_LOCAL:
        return UncachedReaderBytesStorage::LOCAL;
    case TFileType::FILE_STREAM:
        return UncachedReaderBytesStorage::NONE;
    case TFileType::FILE_BROKER:
    case TFileType::FILE_S3:
    case TFileType::FILE_HDFS:
    case TFileType::FILE_NET:
    case TFileType::FILE_HTTP:
        return UncachedReaderBytesStorage::REMOTE;
    }
    DORIS_CHECK(false) << "unknown file type: " << file_type;
    return UncachedReaderBytesStorage::NONE;
}

void FileScannerV2::_collect_profile_before_close() {
    _report_file_reader_predicate_filtered_rows();
    Scanner::_collect_profile_before_close();
    if (config::enable_file_cache && _state->query_options().enable_file_cache &&
        _profile != nullptr) {
        auto file_cache_delta = io::diff_file_cache_statistics(*_file_cache_statistics,
                                                               _reported_file_cache_statistics);
        // Profile collection can run more than once. Keep additive fields incremental while
        // publishing high-water gauges and peer identities from the latest complete snapshot.
        file_cache_delta.remote_only_on_miss_triggered =
                _file_cache_statistics->remote_only_on_miss_triggered;
        file_cache_delta.remote_only_on_miss_threshold_bytes =
                _file_cache_statistics->remote_only_on_miss_threshold_bytes;
        file_cache_delta.peer_hosts = _file_cache_statistics->peer_hosts;
        _report_file_cache_profile(_profile, file_cache_delta);
        _state->get_query_ctx()->resource_ctx()->io_context()->update_bytes_write_into_cache(
                file_cache_delta.bytes_write_into_cache);
        _reported_file_cache_statistics = *_file_cache_statistics;
    }
    if (_file_reader_stats != nullptr) {
        const auto profile_deltas = _collect_file_reader_profile_deltas(
                *_file_reader_stats, &_reported_file_read_bytes, &_reported_file_read_calls,
                &_reported_file_read_time);
        COUNTER_UPDATE(_file_read_bytes_counter, profile_deltas.read_bytes);
        COUNTER_UPDATE(_file_read_calls_counter, profile_deltas.read_calls);
        COUNTER_UPDATE(_file_read_time_counter, profile_deltas.read_time_ns);
        const auto read_time = cast_set<int64_t>(_file_reader_stats->read_time_ns);
        DORIS_CHECK(read_time >= _reported_io_read_time);
        // Some transports (for example Arrow Flight) record directly into IO, while filesystem
        // reads arrive through FileReaderStats. Add only the new traced delta so both paths remain
        // visible without double counting repeated profile publication.
        COUNTER_UPDATE(_io_timer, read_time - _reported_io_read_time);
        _reported_io_read_time = read_time;
    }
    // Query profiles can be collected before Scanner::close() runs. Publish condition-cache
    // counters here as well, using deltas so this method and close() cannot double count.
    _report_condition_cache_profile();
}

void FileScannerV2::_report_file_cache_profile(
        RuntimeProfile* profile, const io::FileCacheStatistics& file_cache_statistics) {
    file_scan_profile::ensure_hierarchy(profile);
    io::FileCacheProfileReporter cache_profile(profile, file_scan_profile::IO);
    cache_profile.update(&file_cache_statistics);
}

bool FileScannerV2::_should_update_load_counters() const {
    if (_is_load) {
        return true;
    }
    // TVF based loads (e.g. http_stream, group commit relay) plan the load source as a
    // tvf query scan without src tuple desc, so _is_load is false. But rows filtered by
    // the load's WHERE clause still need to be reported as unselected rows. FILE_STREAM
    // is only reachable from such load entries, never from normal queries, so use it to
    // identify these scanners.
    return (_params != nullptr && _params->__isset.file_type &&
            _params->file_type == TFileType::FILE_STREAM) ||
           (_current_range.__isset.file_type && _current_range.file_type == TFileType::FILE_STREAM);
}

void FileScannerV2::_report_file_reader_predicate_filtered_rows() {
    if (_io_ctx != nullptr && _is_load) {
        _counter.num_rows_filtered += _io_ctx->load_filtered_rows - _reported_load_filtered_rows;
        _counter.num_rows_unselected +=
                _io_ctx->load_unselected_rows - _reported_load_unselected_rows;
        _reported_load_filtered_rows = _io_ctx->load_filtered_rows;
        _reported_load_unselected_rows = _io_ctx->load_unselected_rows;
    }
    const int64_t filtered_rows = _io_ctx != nullptr ? _io_ctx->predicate_filtered_rows : 0;
    const int64_t filtered_delta = filtered_rows - _reported_predicate_filtered_rows;
    if (filtered_delta > 0) {
        // File readers can evaluate localized conjuncts before a block reaches Scanner. Count
        // those rows as scanner-level unselected rows so load statistics stay identical no matter
        // whether a predicate is pushed down or evaluated by Scanner::_filter_output_block().
        _counter.num_rows_unselected += filtered_delta;
        _reported_predicate_filtered_rows = filtered_rows;
    }
}

void FileScannerV2::_report_condition_cache_profile() {
    auto* local_state = static_cast<FileScanLocalState*>(_local_state);
    const int64_t hit_count =
            _table_reader != nullptr ? _table_reader->condition_cache_hit_count() : 0;
    const int64_t hit_delta = hit_count - _reported_condition_cache_hit_count;
    if (hit_delta > 0) {
        COUNTER_UPDATE(local_state->_condition_cache_hit_counter, hit_delta);
        _reported_condition_cache_hit_count = hit_count;
    }
    const int64_t filtered_rows = _io_ctx != nullptr ? _io_ctx->condition_cache_filtered_rows : 0;
    const int64_t filtered_delta = filtered_rows - _reported_condition_cache_filtered_rows;
    if (filtered_delta > 0) {
        COUNTER_UPDATE(local_state->_condition_cache_filtered_rows_counter, filtered_delta);
        _reported_condition_cache_filtered_rows = filtered_rows;
    }
}

} // namespace doris
