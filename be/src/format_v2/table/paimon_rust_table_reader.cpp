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

#include "format_v2/table/paimon_rust_table_reader.h"

#include <algorithm>
#include <utility>

#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/record_batch.h"
#include "arrow/result.h"
#include "common/logging.h"
#include "core/assert_cast.h"
#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column_const.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "exprs/vexpr_context.h"
#include "exprs/vliteral.h"
#include "format/table/paimon/paimon_table_descriptor.h"
#include "format_v2/column_mapper.h"
#include "format_v2/table/paimon_rust_memory.h"
#include "format_v2/table/paimon_rust_predicate_converter.h"
#include "runtime/descriptors.h"
#include "runtime/file_scan_profile.h"
#include "runtime/runtime_state.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/string_util.h"
#include "util/timezone_utils.h"
#include "util/url_coding.h"

extern "C" {
#include "paimon_rust/paimon.h"
}

namespace doris::format::paimon {

namespace rust_handles {

// ---------------------------------------------------------------------------
// RAII wrappers over the paimon-rust C handles. Each handle is an opaque
// pointer owned by Rust and released by a matching paimon_*_free function.
// ---------------------------------------------------------------------------
#define PAIMON_OWNED(type, freefn)                \
    struct type##_deleter {                       \
        void operator()(paimon_##type* p) const { \
            if (p) {                              \
                freefn(p);                        \
            }                                     \
        }                                         \
    };                                            \
    using type##_ptr = std::unique_ptr<paimon_##type, type##_deleter>

PAIMON_OWNED(table, paimon_table_free);
PAIMON_OWNED(read_builder, paimon_read_builder_free);
PAIMON_OWNED(plan, paimon_plan_free);
PAIMON_OWNED(table_read, paimon_table_read_free);
PAIMON_OWNED(record_batch_reader, paimon_record_batch_reader_free);

#undef PAIMON_OWNED

} // namespace rust_handles

namespace {
constexpr const char* VALUE_KIND_FIELD = "_VALUE_KIND";

// One Arrow batch (schema + array containers). Owning it requires a two-step
// teardown that the unique_ptr deleters above can't express: first invoke the
// Arrow C Data Interface `release` callback on each struct (hands buffers back
// to the producer), then free the container structs via paimon_arrow_batch_free.
class ArrowBatch {
public:
    explicit ArrowBatch(paimon_arrow_batch batch) : batch_(batch) {}
    ~ArrowBatch() {
        auto* schema = static_cast<ArrowSchema*>(batch_.schema);
        auto* array = static_cast<ArrowArray*>(batch_.array);
        if (array && array->release) {
            array->release(array);
        }
        if (schema && schema->release) {
            schema->release(schema);
        }
        paimon_arrow_batch_free(batch_);
    }

    ArrowBatch(const ArrowBatch&) = delete;
    ArrowBatch& operator=(const ArrowBatch&) = delete;

    ArrowSchema* schema() const { return static_cast<ArrowSchema*>(batch_.schema); }
    ArrowArray* array() const { return static_cast<ArrowArray*>(batch_.array); }

private:
    paimon_arrow_batch batch_;
};

// Render storage option KEYS for diagnostics. Values are never rendered:
// credential keys arrive under many spellings and cases (AWS_SECRET_KEY,
// AWS_TOKEN, fs.oss.accessKeySecret, s3.secret-key, ...), and a key-name
// blocklist that misses one alias leaks the value into the INFO log, so
// only the key names are printed at all.
std::string format_options(const std::map<std::string, std::string>& options) {
    std::string out;
    for (const auto& kv : options) {
        if (!out.empty()) {
            out += ", ";
        }
        out += kv.first;
    }
    return out;
}

} // namespace

// Paimon-rust handles. Order of members matters: destruction runs in reverse
// declaration order, and the read_builder depends on the table while the arrow
// reader depends on the whole pipeline above it. So the table MUST be declared
// first (destroyed last) and the record batch reader last.
struct PaimonRustTableReader::PaimonHandles {
    rust_handles::table_ptr table;
    rust_handles::read_builder_ptr read_builder;
    rust_handles::plan_ptr plan;
    rust_handles::table_read_ptr table_read;
    rust_handles::record_batch_reader_ptr reader;
};

PaimonRustTableReader::PaimonRustTableReader() = default;

PaimonRustTableReader::~PaimonRustTableReader() {
    _close_split_reader();
    _close_table();
}

Status PaimonRustTableReader::init(format::TableReadOptions&& options) {
    RETURN_IF_ERROR(format::TableReader::init(std::move(options)));
    {
        // Base and derived scopes must not overlap on the same counter: RuntimeProfile timers
        // add deltas, so nested use would double-count instead of extending lifecycle coverage.
        SCOPED_TIMER(_profile.total_timer);
        SCOPED_TIMER(_profile.init_timer);
        // Materialize TIMESTAMP_LTZ in the session timezone — the same
        // convention as the JNI reader (PaimonJniScanner reads time_zone from
        // its scan params) and lance_reader. Timezone-naive (paimon TIMESTAMP)
        // arrow values are decoded in UTC by the DateTimeV2 serde regardless
        // of _ctz, so NTZ wall-clock semantics are preserved.
        DORIS_CHECK(_runtime_state != nullptr);
        _ctz = _runtime_state->timezone_obj();
        if (_scanner_profile != nullptr) {
            file_scan_profile::ensure_hierarchy(_scanner_profile);
            _rust_total_time = ADD_CHILD_TIMER(_scanner_profile, "PaimonRustReader",
                                               file_scan_profile::TABLE_READER);
            _rust_open_split_time =
                    ADD_CHILD_TIMER(_scanner_profile, "OpenSplitTime", "PaimonRustReader");
            _rust_read_batch_time =
                    ADD_CHILD_TIMER(_scanner_profile, "ReadBatchTime", "PaimonRustReader");
            _rust_arrow_to_block_time =
                    ADD_CHILD_TIMER(_scanner_profile, "ArrowToBlockTime", "PaimonRustReader");
            _rust_predicates_input = ADD_CHILD_COUNTER(_scanner_profile, "RustPredicatesInput",
                                                       TUnit::UNIT, "PaimonRustReader");
            _rust_predicates_converted = ADD_CHILD_COUNTER(
                    _scanner_profile, "RustPredicatesConverted", TUnit::UNIT, "PaimonRustReader");
            _rust_predicates_applied = ADD_CHILD_COUNTER(_scanner_profile, "RustPredicatesApplied",
                                                         TUnit::UNIT, "PaimonRustReader");
            _rust_runtime_filters_input = ADD_CHILD_COUNTER(
                    _scanner_profile, "RustRuntimeFiltersInput", TUnit::UNIT, "PaimonRustReader");
            _rust_runtime_filters_applied = ADD_CHILD_COUNTER(
                    _scanner_profile, "RustRuntimeFiltersApplied", TUnit::UNIT, "PaimonRustReader");
        }
        // Projected column name -> fixed output position, registered with both the exact and
        // the lower-case spelling so mixed-case Rust schema output still resolves (v1
        // semantics: exact match first, lower-case fallback on lookup).
        _output_name_to_idx.reserve(_projected_columns.size() * 2);
        for (size_t idx = 0; idx < _projected_columns.size(); ++idx) {
            _output_name_to_idx.emplace(_projected_columns[idx].name, idx);
            _output_name_to_idx.emplace(to_lower(_projected_columns[idx].name), idx);
        }
    }
    return Status::OK();
}

Status PaimonRustTableReader::prepare_split(const format::SplitReadOptions& options) {
    bool prepared = false;
    Defer cleanup {[&] {
        if (!prepared) {
            _close_split_reader();
        }
    }};
    auto status = _prepare_split_impl(options);
    prepared = status.ok();
    return status;
}

Status PaimonRustTableReader::_prepare_split_impl(const format::SplitReadOptions& options) {
    // EOF belongs to the previous split. Keep it set after closing that split so repeated reads
    // are idempotent, and clear it only when a new split is explicitly prepared.
    _close_split_reader();
    _split_eof = false;
    _current_range = options.current_range;
    RETURN_IF_ERROR(format::TableReader::prepare_split(options));
    if (current_split_pruned()) {
        return Status::OK();
    }
    if (_is_table_level_count_active()) {
        // No rust pipeline is opened; get_block emits the synthetic count rows.
        return Status::OK();
    }
    RETURN_IF_CANCELLED(_runtime_state);
    RETURN_IF_ERROR(_validate_rust_split(options.current_range));
    {
        SCOPED_TIMER(_profile.total_timer);
        SCOPED_TIMER(_profile.prepare_split_timer);
        // Open may dominate the scan or fail before get_block; include it in the parent timer.
        SCOPED_TIMER(_rust_total_time);
        SCOPED_TIMER(_rust_open_split_time);
        RETURN_IF_ERROR(_open_split_reader());
    }
    return Status::OK();
}

Status PaimonRustTableReader::get_block(Block* block, bool* eos) {
    SCOPED_TIMER(_profile.total_timer);
    SCOPED_TIMER(_profile.exec_timer);
    SCOPED_TIMER(_rust_total_time);
    bool keep_split = false;
    // A Status or a thrown Arrow/SerDe allocation/conversion failure must release the imported
    // batch before the pipeline and its admission credit, in this same call.
    Defer cleanup {[&] {
        if (!keep_split) {
            _close_split_reader();
        }
    }};
    auto status = _get_block_impl(block, eos);
    keep_split = status.ok() && !*eos;
    return status;
}

Status PaimonRustTableReader::_get_block_impl(Block* block, bool* eos) {
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(eos != nullptr);
    DORIS_CHECK(block->columns() == _projected_columns.size());
    block->clear_column_data(_projected_columns.size());
    *eos = false;

    if (_is_table_level_count_active()) {
        return _read_table_level_count(block, eos);
    }

    // num_splits == 0 yields an empty (but valid) stream: report EOF.
    if (_split_eof) {
        *eos = true;
        return Status::OK();
    }
    if (!_handles || !_handles->reader) {
        return Status::InternalError("paimon-rust reader is not initialized");
    }

    while (true) {
        RETURN_IF_CANCELLED(_runtime_state);
        // Mirror the base TableReader cancellation contract so a cancelled query does not
        // drain the whole split.
        if (_io_ctx != nullptr && _io_ctx->should_stop) {
            _split_eof = true;
            _close_split_reader();
            *eos = true;
            return Status::OK();
        }

        if (!_pending_record_batch) {
            RETURN_IF_ERROR(_read_next_batch());
            if (_split_eof) {
                *eos = true;
                return Status::OK();
            }
            if (_pending_record_batch->num_rows() == 0) {
                _release_pending_batch();
                continue;
            }
        }

        RETURN_IF_ERROR(_convert_pending_batch(block));
        *eos = false;
        return Status::OK();
    }
}

Status PaimonRustTableReader::_read_next_batch() {
    paimon_result_next_batch next;
    {
        SCOPED_TIMER(_rust_read_batch_time);
        next = paimon_record_batch_reader_next(_handles->reader.get());
    }
    _memory_budget->sample_sdk();
    if (next.error != nullptr) {
        return _memory_budget->sdk_error(next.error, "read batch");
    }
    // End of stream: both pointers are null.
    if (next.batch.array == nullptr && next.batch.schema == nullptr) {
        _split_eof = true;
        return Status::OK();
    }

    // RAII: the batch's Arrow release callbacks + container free run when
    // `batch` leaves this scope, including on any early return.
    ArrowBatch batch(next.batch);
    // Fault-injection boundaries exercise real foreign-buffer ownership before import
    // and after retention, including a thrown conversion/allocation failure.
    DBUG_EXECUTE_IF("PaimonRustTableReader.before_arrow_import", {
        Status injected;
        DBUG_RUN_CALLBACK(&injected);
        RETURN_IF_ERROR(injected);
    });
    // next is synchronous and has no cancellation handle. Observe cancellation before
    // importing/converting its output; local Arrow RAII runs before the outer cleanup.
    RETURN_IF_CANCELLED(_runtime_state);
    if (_io_ctx != nullptr && _io_ctx->should_stop) {
        _split_eof = true;
        return Status::OK();
    }
    arrow::Result<std::shared_ptr<arrow::RecordBatch>> import_result =
            arrow::ImportRecordBatch(batch.array(), batch.schema());
    if (!import_result.ok()) {
        return Status::InternalError("failed to import paimon-rust arrow batch: {}",
                                     import_result.status().message());
    }
    auto imported = std::move(import_result).ValueUnsafe();
    RETURN_IF_ERROR(_memory_budget->retain_pending(*imported));
    _pending_record_batch = std::move(imported);
    _pending_record_batch_offset = 0;
    return Status::OK();
}

Status PaimonRustTableReader::_convert_pending_batch(Block* block) {
    const size_t batch_size =
            _batch_size > 0 ? _batch_size
                            : static_cast<size_t>(std::max(1, _runtime_state->batch_size()));
    const size_t remaining =
            static_cast<size_t>(_pending_record_batch->num_rows()) - _pending_record_batch_offset;
    const size_t rows = std::min(batch_size, remaining);
    DBUG_EXECUTE_IF("PaimonRustTableReader.before_arrow_conversion", {
        Status injected;
        DBUG_RUN_CALLBACK(&injected);
        RETURN_IF_ERROR(injected);
    });
    RETURN_IF_ERROR(_fill_block_from_record_batch(_pending_record_batch, block,
                                                  _pending_record_batch_offset, rows));
    _pending_record_batch_offset += rows;
    if (std::cmp_equal(_pending_record_batch_offset, _pending_record_batch->num_rows())) {
        _release_pending_batch();
    }
    _record_scan_rows(rows);
    return Status::OK();
}

Status PaimonRustTableReader::abort_split() {
    {
        SCOPED_TIMER(_profile.total_timer);
        SCOPED_TIMER(_profile.close_timer);
        _close_split_reader();
        _split_eof = false;
    }
    return format::TableReader::abort_split();
}

#ifdef BE_TEST
std::string PaimonRustTableReader::TEST_format_options(
        const std::map<std::string, std::string>& options) {
    return format_options(options);
}
#endif

Status PaimonRustTableReader::close() {
    {
        SCOPED_TIMER(_profile.total_timer);
        SCOPED_TIMER(_profile.close_timer);
        _close_split_reader();
        _close_table();
    }
    return format::TableReader::close();
}

Status PaimonRustTableReader::_validate_rust_split(const TFileRangeDesc& range) const {
    if (!range.__isset.table_format_params || !range.table_format_params.__isset.paimon_params) {
        return Status::InternalError(
                "missing paimon_params for paimon rust reader, possibly caused by FE/BE protocol "
                "mismatch");
    }
    const auto& params = range.table_format_params.paimon_params;
    if (!params.__isset.paimon_split || params.paimon_split.empty()) {
        return Status::InternalError(
                "missing paimon_split for paimon rust reader, possibly caused by FE/BE protocol "
                "mismatch");
    }
    if (params.__isset.reader_type && params.reader_type != TPaimonReaderType::PAIMON_RUST) {
        return Status::InternalError(
                "invalid reader_type for paimon rust reader, possibly caused by FE/BE protocol "
                "mismatch");
    }
    if (_scan_params == nullptr || !_scan_params->__isset.paimon_table_desc) {
        return Status::InvalidArgument(
                "Paimon Rust reader missing scan-level paimon_table_desc; upgrade the FE");
    }
    return doris::paimon::validate_table_descriptor(_scan_params->paimon_table_desc);
}

Status PaimonRustTableReader::_open_table() {
    const auto& descriptor = _scan_params->paimon_table_desc;
    auto opened_table_key =
            std::make_tuple(descriptor.table_path, descriptor.schema_json, descriptor.database_name,
                            descriptor.table_name, descriptor.branch, descriptor.storage_options);
    if (!_handles || !_handles->table || _opened_table_key != opened_table_key) {
        _close_table();
        _handles = std::make_unique<PaimonHandles>();
    }
    _memory_budget = std::make_unique<PaimonRustMemoryBudget>(_runtime_state->query_mem_tracker(),
                                                              _scanner_profile);
    RETURN_IF_ERROR(_memory_budget->acquire());
    if (!_handles->table) {
        LOG(INFO) << "paimon-rust opening pinned table: db=" << descriptor.database_name
                  << " table=" << descriptor.table_name << " path=" << descriptor.table_path
                  << " branch=" << descriptor.branch << " storage_options=["
                  << format_options(descriptor.storage_options) << "]";
        auto tbl_res = doris::paimon::open_table_from_descriptor(descriptor);
        if (tbl_res.error != nullptr) {
            return _memory_budget->sdk_error(tbl_res.error, "table_from_schema_json");
        }
        _handles->table.reset(tbl_res.table);
        _opened_table_key = std::move(opened_table_key);
    }
    return Status::OK();
}

Status PaimonRustTableReader::_open_split_reader() {
    // Decode the FE-planned split first so malformed input fails before filesystem IO.
    std::string split_bytes;
    RETURN_IF_ERROR(_decode_split_bytes(&split_bytes));
    RETURN_IF_ERROR(_open_table());

    // Row granularity does not bound bytes. SDK reservations and imported-output estimates
    // enforce the supported parts of memory admission separately.
    const auto batch_size = std::to_string(
            _batch_size > 0 ? _batch_size : std::max(1, _runtime_state->batch_size()));
    const paimon_option batch_option {"read.batch-size", batch_size.c_str()};
    paimon_result_read_builder rb_res =
            paimon_table_new_read_builder_with_options(_handles->table.get(), &batch_option, 1);
    if (rb_res.error != nullptr) {
        return _memory_budget->sdk_error(rb_res.error, "new read builder");
    }
    _handles->read_builder.reset(rb_res.read_builder);
    if (auto* error = paimon_read_builder_with_resources(_handles->read_builder.get(),
                                                         _memory_budget->sdk_context())) {
        return _memory_budget->sdk_error(error, "bind resource context");
    }

    // Fold column casing on the Rust side so FE-normalized lowercase names
    // resolve against tables with mixed-case column definitions.
    if (paimon_error* case_err =
                paimon_read_builder_with_case_sensitive(_handles->read_builder.get(), false)) {
        return _memory_budget->sdk_error(case_err, "set case_sensitive");
    }

    // Partition keys are excluded: they are materialized from split metadata
    // (see _fill_non_arrow_columns), and paimon-rust does not emit them.
    auto read_columns = _build_read_columns();
    std::vector<const char*> projection;
    projection.reserve(read_columns.size() + 1);
    for (const auto& col : read_columns) {
        projection.push_back(col.c_str());
    }
    projection.push_back(nullptr);
    if (paimon_error* proj_err = paimon_read_builder_with_projection(_handles->read_builder.get(),
                                                                     projection.data())) {
        return _memory_budget->sdk_error(proj_err, "set projection");
    }

    // Convert the scanner conjuncts into a paimon-rust filter and apply it.
    RETURN_IF_ERROR(_apply_predicate());

    // Read only the FE-planned split, using Paimon's shared DataSplit serialization.
    paimon_result_plan plan_res = paimon_plan_from_split_bytes(
            reinterpret_cast<const uint8_t*>(split_bytes.data()), split_bytes.size());
    if (plan_res.error != nullptr) {
        return _memory_budget->sdk_error(plan_res.error, "build plan");
    }
    _handles->plan.reset(plan_res.plan);

    size_t num_splits = paimon_plan_num_splits(_handles->plan.get());
    if (num_splits == 0) {
        _split_eof = true;
        return Status::OK();
    }

    // Open the arrow stream over the plan.
    paimon_result_new_read read_res = paimon_read_builder_new_read(_handles->read_builder.get());
    _memory_budget->sample_sdk();
    if (read_res.error != nullptr) {
        return _memory_budget->sdk_error(read_res.error, "new read");
    }
    _handles->table_read.reset(read_res.read);

    paimon_result_record_batch_reader rdr_res = paimon_table_read_to_arrow(
            _handles->table_read.get(), _handles->plan.get(), /*offset=*/0, /*length=*/num_splits);
    _memory_budget->sample_sdk();
    if (rdr_res.error != nullptr) {
        return _memory_budget->sdk_error(rdr_res.error, "open arrow reader");
    }
    _handles->reader.reset(rdr_res.reader);
    return Status::OK();
}

void PaimonRustTableReader::_release_pending_batch() {
    _pending_record_batch.reset();
    _pending_record_batch_offset = 0;
    if (_memory_budget) {
        _memory_budget->release_pending();
        // Credit admission or context creation can fail before a SDK handle exists.
        if (_memory_budget->sdk_context() != nullptr) {
            _memory_budget->sample_sdk();
        }
    }
}

void PaimonRustTableReader::_close_split_reader() {
    _release_pending_batch();
    if (!_handles) {
        return;
    }
    // Reverse of the declaration order in PaimonHandles.
    _handles->reader.reset();
    _handles->table_read.reset();
    _handles->plan.reset();
    _handles->read_builder.reset();
    _memory_budget.reset();
}

void PaimonRustTableReader::_close_table() {
    if (!_handles) {
        return;
    }
    _close_split_reader();
    _handles->table.reset();
    _opened_table_key.reset();
}

Status PaimonRustTableReader::_apply_predicate() {
    if (_conjuncts.empty() || !_handles || !_handles->table || !_handles->read_builder) {
        return Status::OK();
    }
    if (_scanner_profile != nullptr) {
        COUNTER_UPDATE(_rust_predicates_input, _conjuncts.size());
        for (const auto& conjunct : _conjuncts) {
            if (conjunct && conjunct->root() && conjunct->root()->is_rf_wrapper()) {
                COUNTER_UPDATE(_rust_runtime_filters_input, 1);
            }
        }
    }
    VLOG_DEBUG << "paimon-rust predicate pushdown: " << _conjuncts.size() << " conjunct(s) input";
    // The conjunct VSlotRefs carry table global indices (positions), so the v2
    // converter mode resolves fields by the projected column names; partition
    // keys are excluded because the rust reader does not read them.
    std::vector<std::string> names;
    std::vector<DataTypePtr> types;
    names.reserve(_projected_columns.size());
    types.reserve(_projected_columns.size());
    for (const auto& col : _projected_columns) {
        if (col.is_partition_key) {
            continue;
        }
        names.push_back(col.name);
        types.push_back(col.type);
    }
    PaimonRustPredicateConverter converter(names, types, _handles->table.get());
    paimon_predicate* predicate = converter.build(_conjuncts);
    if (_scanner_profile != nullptr) {
        COUNTER_UPDATE(_rust_predicates_converted, converter.converted_conjuncts());
    }
    if (predicate == nullptr) {
        VLOG_DEBUG << "paimon-rust predicate pushdown: nothing convertible, no filter applied";
        return Status::OK();
    }
    // paimon_read_builder_with_filter consumes the predicate (ownership moves to
    // the builder) on every path, so we must not free it here.
    if (paimon_error* err =
                paimon_read_builder_with_filter(_handles->read_builder.get(), predicate)) {
        return _memory_budget->sdk_error(err, "apply filter");
    }
    // Count application only after the C API accepts the filter; reader timers
    // alone cannot distinguish pushdown from Doris residual-only execution.
    if (_scanner_profile != nullptr) {
        COUNTER_UPDATE(_rust_predicates_applied, converter.converted_conjuncts());
        COUNTER_UPDATE(_rust_runtime_filters_applied, converter.converted_runtime_filters());
    }
    VLOG_DEBUG << "paimon-rust predicate pushdown: applied";
    return Status::OK();
}

Status PaimonRustTableReader::_fill_block_from_record_batch(
        const std::shared_ptr<arrow::RecordBatch>& batch, Block* block, size_t start, size_t rows) {
    SCOPED_TIMER(_rust_arrow_to_block_time);
    DORIS_CHECK(batch != nullptr);
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK_LE(start + rows, static_cast<size_t>(batch->num_rows()));
    const auto arrow_start = static_cast<int64_t>(start);
    const auto arrow_end = static_cast<int64_t>(start + rows);
    std::unordered_set<size_t> materialized_indices;
    materialized_indices.reserve(_projected_columns.size());
    {
        auto columns_guard = block->mutate_columns_scoped();
        auto& columns = columns_guard.mutable_columns();
        for (int c = 0; c < batch->num_columns(); ++c) {
            const auto& field = batch->schema()->field(c);
            if (field->name() == VALUE_KIND_FIELD) {
                continue;
            }
            // Projected column names are FE-normalized to lowercase.
            // paimon-rust's case_sensitive=false setting also case-folds column
            // names in the schema output, so exact match works — but tolerate
            // mixed-case Rust output by folding here as well.
            auto it = _output_name_to_idx.find(field->name());
            if (it == _output_name_to_idx.end()) {
                it = _output_name_to_idx.find(to_lower(field->name()));
            }
            if (it == _output_name_to_idx.end()) {
                // Skip columns that are not in the block (e.g. columns dropped by
                // slot pruning).
                continue;
            }
            const auto output_idx = it->second;
            if (!materialized_indices.emplace(output_idx).second) {
                return Status::InternalError("paimon-rust returned duplicate column '{}'",
                                             field->name());
            }
            try {
                RETURN_IF_ERROR(columns_guard.get_datatype_by_position(output_idx)
                                        ->get_serde()
                                        ->read_column_from_arrow(*columns[output_idx],
                                                                 batch->column(c).get(),
                                                                 arrow_start, arrow_end, _ctz));
            } catch (Exception& e) {
                return Status::InternalError("Failed to convert from arrow to block: {}", e.what());
            }
        }
    }
    // Partition columns and other projected columns absent from the arrow batch
    // are back-filled from split metadata / defaults.
    RETURN_IF_ERROR(_fill_non_arrow_columns(block, rows, materialized_indices));
    // This direct Arrow path bypasses TableReader::finalize_chunk, whose last
    // step enforces truncate_char_or_varchar_columns — without it, a column
    // narrowed by schema evolution returns untruncated historical values.
    RETURN_IF_ERROR(_truncate_char_or_varchar_columns(block));
    return Status::OK();
}

Status PaimonRustTableReader::_truncate_char_or_varchar_columns(Block* block) {
    if (_runtime_state == nullptr ||
        !_runtime_state->query_options().truncate_char_or_varchar_columns) {
        return Status::OK();
    }
    for (size_t idx = 0; idx < block->columns(); ++idx) {
        const auto& column_type = block->get_by_position(idx).type;
        if (column_type == nullptr) {
            continue;
        }
        const auto type = remove_nullable(column_type);
        const auto primitive = type->get_primitive_type();
        if (primitive != TYPE_VARCHAR && primitive != TYPE_CHAR) {
            continue;
        }
        const auto target_len = assert_cast<const DataTypeString*>(type.get())->len();
        if (target_len <= 0) {
            continue;
        }
        // Reuses TableReader's vectorized truncation (substring(column, 1,
        // len)); the base variant maps through column_mapper metadata, which
        // the direct rust path does not populate, so iterate the block's own
        // slot-derived types here — the arrow side is always lengthless Utf8,
        // so any bounded CHAR/VARCHAR target truncates to its declared length.
        // Partition/default expressions can produce ColumnConst(ColumnNullable). The shared
        // truncation helper expects a materialized nullable column, as in finalize_chunk.
        auto& column = block->get_by_position(idx).column;
        column = column->convert_to_full_column_if_const();
        _truncate_char_or_varchar_column(block, idx, target_len);
    }
    return Status::OK();
}

Status PaimonRustTableReader::_fill_non_arrow_columns(
        Block* block, size_t rows, const std::unordered_set<size_t>& materialized_indices) {
    for (size_t idx = 0; idx < _projected_columns.size(); ++idx) {
        if (materialized_indices.count(idx) != 0) {
            continue;
        }
        const auto& column = _projected_columns[idx];
        VExprContextSPtr constant_expr;
        if (const Field* value = find_partition_value(column, _partition_values);
            column.is_partition_key && value != nullptr) {
            // Partition values are split constants (same materialization the
            // TableColumnMapper builds for native readers).
            constant_expr =
                    VExprContext::create_shared(VLiteral::create_shared(column.type, *value));
        } else if (column.default_expr != nullptr) {
            constant_expr = column.default_expr;
        } else {
            // The column is genuinely absent from the arrow batch. Schema
            // evolution is handled by paimon-rust itself, so reaching here means
            // an unexpected schema drift: fill defaults so the scan remains
            // well-defined instead of failing the query.
            LOG(WARNING) << "paimon-rust did not return projected column '" << column.name
                         << "'; filling with defaults";
            auto data = column.type->create_column();
            data->insert_many_defaults(rows);
            block->replace_by_position(idx, std::move(data));
            continue;
        }
        ColumnPtr constant_column;
        RETURN_IF_ERROR(_materialize_constant_column(constant_expr, column.type, column.name, rows,
                                                     &constant_column));
        block->replace_by_position(idx, std::move(constant_column));
    }
    return Status::OK();
}

Status PaimonRustTableReader::_materialize_constant_column(const VExprContextSPtr& expr,
                                                           const DataTypePtr& type,
                                                           const std::string& name, size_t rows,
                                                           ColumnPtr* column) {
    DORIS_CHECK(expr != nullptr);
    DORIS_CHECK(column != nullptr);
    RowDescriptor row_desc;
    RETURN_IF_ERROR(expr->prepare(_runtime_state, row_desc));
    RETURN_IF_ERROR(expr->open(_runtime_state));
    // Constants evaluate per input row, so a rows-sized synthetic block yields a
    // rows-sized result for both plain literals and default expressions.
    Block eval_block;
    eval_block.insert({type->create_column_const_with_default_value(rows), type, name});
    int result_column_id = -1;
    RETURN_IF_ERROR(expr->execute(&eval_block, &result_column_id));
    DORIS_CHECK(result_column_id >= 0);
    ColumnPtr result_column = eval_block.get_by_position(result_column_id).column;
    if (result_column->size() == 1 && rows > 1) {
        result_column = ColumnConst::create(std::move(result_column), rows);
    }
    *column = std::move(result_column);
    return Status::OK();
}

Status PaimonRustTableReader::_decode_split_bytes(std::string* out) const {
    if (!_current_range.__isset.table_format_params ||
        !_current_range.table_format_params.__isset.paimon_params ||
        !_current_range.table_format_params.paimon_params.__isset.paimon_split) {
        return Status::InternalError("paimon-rust missing paimon_split in scan range");
    }
    const auto& encoded_split = _current_range.table_format_params.paimon_params.paimon_split;
    if (!base64_decode(encoded_split, out)) {
        return Status::InternalError("paimon-rust base64 decode paimon_split failed");
    }
    if (out->empty()) {
        return Status::InternalError("paimon-rust decoded paimon_split is empty");
    }
    return Status::OK();
}

std::vector<std::string> PaimonRustTableReader::_build_read_columns() const {
    std::vector<std::string> columns;
    columns.reserve(_projected_columns.size());
    for (const auto& column : _projected_columns) {
        if (column.is_partition_key) {
            continue;
        }
        columns.emplace_back(column.name);
    }
    return columns;
}

} // namespace doris::format::paimon
