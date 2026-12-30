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

#include "format_v2/table/lance_reader.h"

#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <lance/lance.h>

#include <algorithm>
#include <atomic>
#include <memory>

#include "common/config.h"
#include "common/logging.h"
#include "cpp/sync_point.h"
#include "format_v2/lance/lance_arrow_helper.h"
#include "format_v2/lance/lance_reader_helper.h"
#include "format_v2/lance/lance_runtime_filter_helper.h"
#include "format_v2/lance/lance_session_manager.h"
#include "runtime/runtime_state.h"

namespace doris::format::lance {

LanceTableReader::~LanceTableReader() {
    static_cast<void>(close());
}

Status LanceTableReader::fetch_schema(const TFileRangeDesc& range,
                                      const TFileScanRangeParams& scan_params,
                                      std::vector<std::string>* column_names,
                                      std::vector<DataTypePtr>* column_types) const {
    if (column_names == nullptr || column_types == nullptr) {
        return Status::InvalidArgument("Lance schema output must not be null");
    }
    LanceDatasetKey dataset_key;
    RETURN_IF_ERROR(dataset_key.init_or_check_match(scan_params, range));
    std::vector<const char*> storage_option_ptrs;
    RETURN_IF_ERROR(dataset_key.storage_option_pointers(&storage_option_ptrs));
    std::unique_ptr<LanceDataset, LanceDatasetDeleter> dataset(lance_dataset_open(
            dataset_key.uri.c_str(),
            dataset_key.storage_options.empty() ? nullptr : storage_option_ptrs.data(),
            static_cast<uint64_t>(dataset_key.version)));
    if (dataset == nullptr) {
        return lance_error("open Lance dataset for schema");
    }

    std::shared_ptr<arrow::Schema> dataset_schema;
    RETURN_IF_ERROR(import_lance_dataset_schema(dataset.get(), &dataset_schema));
    return convert_arrow_schema_to_doris(dataset_schema, column_names, column_types);
}

Status LanceTableReader::init(TableReadOptions&& options) {
    RETURN_IF_ERROR(TableReaderRuntime::init(std::move(options)));
    DORIS_CHECK(_runtime_state != nullptr);
    DORIS_CHECK(_scanner_profile != nullptr);
    DORIS_CHECK(_scan_params != nullptr);
    RETURN_IF_ERROR(validate_dataset_params(*_scan_params));
    RETURN_IF_ERROR(_search_request.init(*_scan_params));
    _lance_profile.init(_scanner_profile, *_scan_params, _search_request.kind());
    return _record_batch_converter.init(_runtime_state, _projected_columns, _search_request.kind(),
                                        *_scan_params);
}

Status LanceTableReader::prepare_split(const SplitReadOptions& options) {
    _close_scanner();
    _eof = false;

    RETURN_IF_ERROR(TableReaderRuntime::prepare_split(options));
    // COUNT(*)/COUNT(1) with no filter is served from Lance metadata. The base class already set
    // _remaining_table_level_count from the split's table_level_row_count, so skip opening any
    // dataset scanner; get_block() synthesizes the counted rows.
    if (_is_table_level_count_active()) {
        return Status::OK();
    }
    RETURN_IF_ERROR(_resolve_dataset_key(options.current_range));
    const bool projects_global_row_id = _record_batch_converter.has_global_row_id_column();
    if (projects_global_row_id && !_global_rowid_context.has_value()) {
        return Status::InvalidArgument(
                "Lance global row id requested without global row id context");
    }

    // Search splits and deferred row fetches must use the snapshot planned by the FE.
    const bool is_search = _search_request.kind() != SearchKind::NORMAL;
    if (is_search || projects_global_row_id) {
        RETURN_IF_ERROR(
                _dataset_key.require_fixed_version(is_search ? "search split" : "row-id scan"));
    }
    RETURN_IF_ERROR(_ensure_dataset_open());
    if (_search_request.kind() == SearchKind::FULL_TEXT && !_fts_query_context) {
        RETURN_IF_ERROR(_prepare_fts_query_context());
    }
    return _open_scanner(options.current_range, options.cache);
}

Status LanceTableReader::get_block(Block* block, bool* eos) {
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(eos != nullptr);
    DORIS_CHECK(block->columns() == _projected_columns.size());
    *eos = false;

    if (_eof) {
        block->clear_column_data(_projected_columns.size());
        *eos = true;
        return Status::OK();
    }
    // Metadata COUNT(*) split: no scanner is opened. Emit synthetic rows for the upper COUNT
    // operator directly from the row count the base class parsed out of the split.
    if (_is_table_level_count_active()) {
        return _read_table_level_count(block, eos);
    }
    if (_scanner == nullptr) {
        return Status::InternalError("Lance scanner is not initialized for the current split");
    }

    block->clear_column_data(_projected_columns.size());
    const auto target_rows = std::max<size_t>(1, _scanner_batch_size);
    while (block->rows() < target_rows) {
        if (_io_ctx != nullptr &&
            std::atomic_ref(_io_ctx->should_stop).load(std::memory_order_relaxed)) {
            // A stop can arrive after an earlier batch was appended. Scanner expects empty EOF.
            block->clear_column_data(_projected_columns.size());
            _eof = true;
            _close_scanner();
            *eos = true;
            return Status::OK();
        }

        LanceBatch* raw_batch = nullptr;
        int32_t scan_status = 0;
        {
            SCOPED_TIMER(_lance_profile.scanner_next_time);
            scan_status = lance_scanner_next(_scanner.get(), &raw_batch);
        }
        if (scan_status == 1) {
            _eof = true;
            _close_scanner();
            break;
        }
        if (scan_status != 0 || raw_batch == nullptr) {
            return lance_error("read next Lance batch at " + _snapshot_description());
        }

        std::unique_ptr<LanceBatch, LanceBatchDeleter> lance_batch(raw_batch);
        size_t batch_rows = 0;
        {
            SCOPED_TIMER(_lance_profile.arrow_to_doris_block_time);
            RETURN_IF_ERROR(_fill_block_from_lance_batch(lance_batch.get(), block, &batch_rows));
        }
        _record_scan_rows(batch_rows);
        TEST_SYNC_POINT("LanceTableReader::after_batch");
    }

    // Scanner advances on EOF. Let it consume the last non-empty block first.
    *eos = _eof && block->rows() == 0;
    return Status::OK();
}

Status LanceTableReader::read_by_row_ids(const TFileRangeDesc& range,
                                         const std::vector<uint64_t>& row_ids, Block* block) {
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(block->columns() == _projected_columns.size());
    if (row_ids.empty()) {
        return Status::OK();
    }
    _lance_profile.init_row_id_fetch();
    SCOPED_TIMER(_lance_profile.row_id_fetch_total_time);

    // Phase two takes rows from the pinned snapshot without preparing a search context.
    RETURN_IF_ERROR(_resolve_dataset_key(range));
    RETURN_IF_ERROR(_dataset_key.require_fixed_version("row-id fetch"));
    RETURN_IF_ERROR(_ensure_dataset_open());
    std::vector<const char*> column_names;
    column_names.reserve(_projected_columns.size() + 1);
    for (const auto& column : _projected_columns) {
        column_names.emplace_back(column.name.c_str());
    }
    if (_record_batch_converter.has_blob_columns() &&
        std::ranges::find(_projected_columns, LANCE_ROW_ID_COLUMN, &ColumnDefinition::name) ==
                _projected_columns.end()) {
        column_names.emplace_back(LANCE_ROW_ID_COLUMN.data());
    }
    column_names.emplace_back(nullptr);

    ArrowArrayStream take_rows_stream {};
    int32_t take_rows_status = 0;
    {
        SCOPED_TIMER(_lance_profile.row_id_take_read_time);
        COUNTER_UPDATE(_lance_profile.fetch_calls, 1);
        take_rows_status = lance_dataset_take_rows(_dataset.get(), row_ids.data(), row_ids.size(),
                                                   column_names.data(), &take_rows_stream);
    }
    if (take_rows_status != 0) {
        if (take_rows_stream.release != nullptr) {
            take_rows_stream.release(&take_rows_stream);
        }
        return lance_error("take Lance rows by row id at " + _snapshot_description());
    }
    auto imported_reader = arrow::ImportRecordBatchReader(&take_rows_stream);
    if (!imported_reader.ok()) {
        if (take_rows_stream.release != nullptr) {
            take_rows_stream.release(&take_rows_stream);
        }
        return Status::InternalError("import Lance take-rows stream at {} failed: {}",
                                     _snapshot_description(), imported_reader.status().message());
    }

    size_t fetched_rows = 0;
    auto batch_reader = std::move(imported_reader).ValueUnsafe();
    while (true) {
        std::shared_ptr<arrow::RecordBatch> record_batch;
        arrow::Status read_status;
        {
            // Lance may materialize take_rows lazily while its Arrow stream is consumed.
            SCOPED_TIMER(_lance_profile.row_id_take_read_time);
            read_status = batch_reader->ReadNext(&record_batch);
        }
        if (!read_status.ok()) {
            return Status::InternalError("read Lance take-rows batch at {} failed: {}",
                                         _snapshot_description(), read_status.message());
        }
        if (record_batch == nullptr) {
            break;
        }
        size_t batch_rows = 0;
        {
            SCOPED_TIMER(_lance_profile.arrow_to_doris_block_time);
            RETURN_IF_ERROR(_record_batch_converter.append_to_block(
                    *record_batch, block, _global_rowid_context, &batch_rows));
        }
        fetched_rows += batch_rows;
        COUNTER_UPDATE(_lance_profile.fetch_rows, batch_rows);
    }
    if (fetched_rows != row_ids.size()) {
        return Status::InternalError(
                "Lance row-id fetch at {} returned {} rows for {} requested row ids",
                _snapshot_description(), fetched_rows, row_ids.size());
    }
    return Status::OK();
}

Status LanceTableReader::abort_split() {
    _close_scanner();
    _eof = true;
    return TableReaderRuntime::abort_split();
}

Status LanceTableReader::close() {
    {
        SCOPED_TIMER(_profile.total_timer);
        SCOPED_TIMER(_profile.close_timer);
        _close_scanner();
        _close_dataset();
        _eof = true;
    }
    return TableReaderRuntime::close();
}

Status LanceTableReader::_resolve_dataset_key(const TFileRangeDesc& range) {
    // A failed open has no snapshot to retain. Retry against the next split's identity.
    if (!_dataset) {
        _dataset_key = {};
    }
    return _dataset_key.init_or_check_match(*_scan_params, range);
}

Status LanceTableReader::_ensure_dataset_open() {
    if (_dataset) {
        return Status::OK();
    }
    if (_record_batch_converter.has_blob_columns() &&
        (_dataset_key.version <= 0 || lance_blob_storage_is_local(_dataset_key.uri))) {
        return Status::NotSupported("Lance BLOB scan must use the remote snapshot fixed by FE");
    }
    std::vector<const char*> storage_option_ptrs;
    RETURN_IF_ERROR(_dataset_key.storage_option_pointers(&storage_option_ptrs));

    std::unique_ptr<LanceDataset, LanceDatasetDeleter> opened_dataset;
    {
        SCOPED_TIMER(_lance_profile.dataset_open_time);
        auto& session_manager = LanceSessionManager::instance();
        _lance_profile.start_session_window();
        LanceDataset* raw_dataset = nullptr;
        Status open_status = session_manager.open_dataset(
                _dataset_key.uri.c_str(),
                _dataset_key.storage_options.empty() ? nullptr : storage_option_ptrs.data(),
                static_cast<uint64_t>(_dataset_key.version), &raw_dataset);
        if (!open_status.ok()) {
            _lance_profile.stop_session_window();
            return open_status.prepend(
                    fmt::format("Lance dataset version {} at {}: ", _dataset_key.version,
                                display_lance_uri(_dataset_key.uri)));
        }
        opened_dataset.reset(raw_dataset);
    }

    // EXPLAIN plans a moving selector separately, so only the profile shows what this execution
    // read. The version is the one opened, which version 0 (the latest) resolves.
    _opened_version = static_cast<int64_t>(lance_dataset_version(opened_dataset.get()));
    _scanner_profile->add_info_string("LanceDatasetVersion", std::to_string(_opened_version));
    _scanner_profile->add_info_string("LanceDatasetUri", display_lance_uri(_dataset_key.uri));
    _dataset = std::move(opened_dataset);
    return Status::OK();
}

std::string LanceTableReader::_snapshot_description() const {
    // Version 0 asks for the latest version; name the one that was opened. No lance-c call here:
    // callers build this message before lance_error() reads the thread's last error, which a
    // successful lance-c call clears.
    const auto version = _opened_version > 0 ? _opened_version : _dataset_key.version;
    return fmt::format("Lance dataset version {} at {}", version,
                       display_lance_uri(_dataset_key.uri));
}

Status LanceTableReader::_prepare_fts_query_context() {
    DORIS_CHECK(_dataset != nullptr);
    DORIS_CHECK(_fts_query_context == nullptr);
    DORIS_CHECK(_scan_params != nullptr);
    const auto& full_text =
            _scan_params->lance_scan_params.external_search_request.search_query.full_text_search;
    if (full_text.__isset.global_statistics) {
        return Status::NotSupported(
                "Lance FE-provided FTS global statistics require a lance-c consumer API");
    }
    const auto coverage_mode = full_text.coverage_mode == TFtsCoverageMode::STRICT
                                       ? LANCE_FTS_COVERAGE_STRICT
                                       : LANCE_FTS_COVERAGE_INDEX_ONLY;
    // Keep statistics preparation at the reader/scanner lifetime today. A future FE-provided
    // opaque statistics payload should enter through this boundary and create the same context,
    // leaving segment-scoped scanner execution unchanged.
    if (full_text.query_type == TFtsQueryType::MATCH) {
        const auto match_operator = full_text.match_operator == TFtsMatchOperator::AND
                                            ? LANCE_FTS_MATCH_OPERATOR_AND
                                            : LANCE_FTS_MATCH_OPERATOR_OR;
        _fts_query_context.reset(lance_dataset_prepare_fts_match_query(
                _dataset.get(), full_text.column.c_str(), full_text.query.c_str(), match_operator,
                static_cast<uint32_t>(full_text.max_fuzzy_distance), coverage_mode));
    } else {
        DORIS_CHECK(full_text.query_type == TFtsQueryType::PHRASE);
        _fts_query_context.reset(lance_dataset_prepare_fts_phrase_query(
                _dataset.get(), full_text.column.c_str(), full_text.query.c_str(),
                full_text.phrase_slop, coverage_mode));
    }
    if (_fts_query_context == nullptr) {
        return lance_error("prepare Lance FTS query context at " + _snapshot_description());
    }
    return Status::OK();
}

Status LanceTableReader::_open_scanner(const TFileRangeDesc& range,
                                       ShardedKVCache* runtime_filter_cache) {
    if (!range.__isset.table_format_params || !range.table_format_params.__isset.lance_params) {
        return Status::InvalidArgument("Lance scan range requires TLanceFileDesc");
    }
    _lance_profile.init_scanner(_search_request.kind());
    SCOPED_TIMER(_lance_profile.scanner_configure_time);
    std::vector<const char*> column_names;
    column_names.reserve(_projected_columns.size() + 1);
    for (size_t column_index = 0; column_index < _projected_columns.size(); ++column_index) {
        if (_record_batch_converter.is_global_row_id_column(column_index)) {
            continue;
        }
        const auto& column = _projected_columns[column_index];
        column_names.emplace_back(column.name.c_str());
    }
    if (_search_request.kind() != SearchKind::NORMAL && column_names.empty()) {
        // Keep an explicit empty user projection from becoming `nullptr`, which means all dataset
        // columns to lance-c. Search execution already returns its generated result column.
        column_names.emplace_back(_search_request.kind() == SearchKind::VECTOR
                                          ? LANCE_DISTANCE_COLUMN.data()
                                          : LANCE_SCORE_COLUMN.data());
    }
    column_names.emplace_back(nullptr);

    const auto& lance_scan_params = _scan_params->lance_scan_params;
    std::shared_ptr<const LanceRuntimeFilterSql> runtime_filter_sql;
    if (_search_request.kind() == SearchKind::NORMAL && has_lance_runtime_filters(_conjuncts)) {
        if (_dataset_schema == nullptr) {
            RETURN_IF_ERROR(import_lance_dataset_schema(_dataset.get(), &_dataset_schema));
        }
        SCOPED_TIMER(_lance_profile.runtime_filter_sql_translation_time);
        runtime_filter_sql = get_or_create_lance_runtime_filter_sql(_conjuncts, *_dataset_schema,
                                                                    runtime_filter_cache);
    }
    LanceScanner* scanner =
            lance_scanner_new(_dataset.get(), column_names.data(), _search_request.sql_filter());
    if (scanner == nullptr) {
        return lance_error("create Lance scanner");
    }
    std::unique_ptr<LanceScanner, LanceScannerDeleter> scanner_guard(scanner);
    if (_record_batch_converter.has_blob_columns() &&
        lance_scanner_set_blob_handling(scanner, LANCE_BLOB_HANDLING_BLOBS_DESCRIPTIONS) != 0) {
        return lance_error("keep Lance BLOB descriptors in scanner output");
    }
    RETURN_IF_ERROR(_lance_profile.register_statistics_callback(scanner));

    if (_record_batch_converter.needs_native_row_ids() &&
        lance_scanner_with_row_id(scanner, true) != 0) {
        return lance_error("enable Lance row id output");
    }

    if (lance_scan_params.__isset.lance_substrait_filter &&
        lance_scanner_set_substrait_filter(
                scanner,
                reinterpret_cast<const uint8_t*>(lance_scan_params.lance_substrait_filter.data()),
                lance_scan_params.lance_substrait_filter.size()) != 0) {
        return lance_error("set Lance Substrait filter");
    }
    if (runtime_filter_sql != nullptr) {
        if (!runtime_filter_sql->expression.empty() &&
            lance_scanner_additional_sql_filter(scanner, runtime_filter_sql->expression.c_str()) !=
                    0) {
            return lance_error("set Lance additional SQL filter");
        }
        record_lance_runtime_filter_pushdown(_scanner_profile, *runtime_filter_sql);
    }

    const auto batch_size = _batch_size > 0 ? _batch_size : _runtime_state->batch_size();
    if (lance_scanner_set_batch_size(scanner, static_cast<int64_t>(batch_size)) != 0) {
        return lance_error("set Lance scanner batch size");
    }
    RETURN_IF_ERROR(_configure_scan_options(scanner));

    RETURN_IF_ERROR(_configure_split(scanner, range.table_format_params.lance_params));
    _scanner = std::move(scanner_guard);
    _scanner_batch_size = batch_size;
    return Status::OK();
}

Status LanceTableReader::_configure_scan_options(LanceScanner* scanner) const {
    DORIS_CHECK(scanner != nullptr);
    // Doris runs multiple scanners concurrently. Limit each scanner's read-ahead;
    // the I/O budget does not cap its total memory usage.
    const auto io_buffer_size = static_cast<uint64_t>(config::lance_io_buffer_size_bytes);
    const auto batch_readahead = static_cast<size_t>(config::lance_batch_readahead);
    const auto fragment_readahead = static_cast<size_t>(config::lance_fragment_readahead);
    constexpr bool scan_in_order = false;

    if (lance_scanner_set_io_buffer_size(scanner, io_buffer_size) != 0) {
        return lance_error("set Lance scanner I/O buffer size");
    }
    if (lance_scanner_set_batch_readahead(scanner, batch_readahead) != 0) {
        return lance_error("set Lance scanner batch readahead");
    }
    if (lance_scanner_set_fragment_readahead(scanner, fragment_readahead) != 0) {
        return lance_error("set Lance scanner fragment readahead");
    }
    // Storage order is not required; query ordering is enforced by Sort/TopN operators.
    if (lance_scanner_set_scan_in_order(scanner, scan_in_order) != 0) {
        return lance_error("set Lance scanner scan order");
    }

    return Status::OK();
}

Status LanceTableReader::_configure_split(LanceScanner* scanner,
                                          const TLanceFileDesc& split_params) {
    LanceSplit split;
    RETURN_IF_ERROR(split.parse_fragment_ids_and_segment_uuids(split_params));

    // FE plans fragment IDs against the selected snapshot. FTS uses only segment UUIDs
    // because prepared FTS contexts reject fragment filters.
    const auto search_kind = _search_request.kind();
    if (search_kind != SearchKind::FULL_TEXT && !split.fragment_ids.empty() &&
        lance_scanner_set_fragment_ids(scanner, split.fragment_ids.data(),
                                       split.fragment_ids.size()) != 0) {
        return lance_error(search_kind == SearchKind::VECTOR
                                   ? "set Lance vector scanner fragment ids"
                                   : "set Lance scanner fragment ids");
    }
    switch (search_kind) {
    case SearchKind::NORMAL:
        return _configure_normal_scan(scanner, split_params, split);
    case SearchKind::VECTOR:
        RETURN_IF_ERROR(_search_request.configure_vector_search(scanner, split));
        break;
    case SearchKind::FULL_TEXT:
        RETURN_IF_ERROR(_search_request.configure_full_text_search(scanner, split,
                                                                   _fts_query_context.get()));
        break;
    default:
        return Status::InternalError("Unknown Lance search kind");
    }
    _lance_profile.record_search_split(split.index_segment_count(), split.fragment_ids.size());
    return Status::OK();
}

Status LanceTableReader::_configure_normal_scan(LanceScanner* scanner,
                                                const TLanceFileDesc& split_params,
                                                const LanceSplit& split) const {
    const auto segment_count = split.index_segment_count();
    if (segment_count > 1) {
        return Status::InvalidArgument("normal Lance scan accepts only one scalar index segment");
    }
    if (segment_count == 1) {
        if (_dataset_key.version <= 0 || split.fragment_ids.empty()) {
            return Status::InvalidArgument(
                    "Lance scalar index segment requires a fixed version and nonempty fragment "
                    "ids");
        }
        if (split_params.__isset.use_scalar_index && !split_params.use_scalar_index) {
            return Status::InvalidArgument(
                    "Lance scalar index segment cannot be combined with use_scalar_index=false");
        }
        if (lance_scanner_set_scalar_index_auto_selection(
                    scanner, config::enable_lance_scalar_index_auto_selection) != 0) {
            return lance_error("set Lance runtime scalar index selection");
        }
        if (lance_scanner_set_scalar_index_segment(scanner, split.index_segment_uuids.data()) !=
            0) {
            return lance_error("set Lance scanner scalar index segment");
        }
    } else if (split_params.__isset.use_scalar_index &&
               lance_scanner_set_use_scalar_index(scanner, split_params.use_scalar_index) != 0) {
        return lance_error("set Lance scanner scalar index usage");
    }
    // FE sets this only when every predicate has been pushed into Lance.
    if (split_params.__isset.limit && split_params.limit > 0 &&
        lance_scanner_set_limit(scanner, split_params.limit) != 0) {
        return lance_error("set Lance scanner limit");
    }
    return Status::OK();
}

void LanceTableReader::_close_scanner() {
    _scanner.reset();
    _scanner_batch_size = 0;
}

void LanceTableReader::_close_dataset() {
    _fts_query_context.reset();
    if (_dataset) {
        _lance_profile.stop_session_window();
        _lance_profile.collect_data_cache_statistics(_dataset.get());
        _dataset.reset();
    }
    _dataset_key = {};
    _dataset_schema.reset();
    _opened_version = 0;
    _record_batch_converter.reset_column_mapping();
}

Status LanceTableReader::_fill_block_from_lance_batch(LanceBatch* batch, Block* block,
                                                      size_t* rows) {
    DORIS_CHECK(batch != nullptr);
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(rows != nullptr);
    ArrowArray arrow_array {};
    ArrowSchema arrow_schema {};
    if (lance_batch_to_arrow(batch, &arrow_array, &arrow_schema) != 0) {
        return lance_error("export Lance batch to Arrow");
    }
    auto imported_batch = arrow::ImportRecordBatch(&arrow_array, &arrow_schema);
    if (!imported_batch.ok()) {
        if (arrow_array.release != nullptr) {
            arrow_array.release(&arrow_array);
        }
        if (arrow_schema.release != nullptr) {
            arrow_schema.release(&arrow_schema);
        }
        return Status::InternalError("import Lance Arrow batch failed: {}",
                                     imported_batch.status().message());
    }

    return _record_batch_converter.append_to_block(*imported_batch.ValueUnsafe(), block,
                                                   _global_rowid_context, rows);
}

} // namespace doris::format::lance
