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

#include "exec/sink/writer/paimon/ffi_paimon_write_backend.h"

#include <arrow/array.h>
#include <arrow/c/bridge.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>
#include <fmt/format.h>
#include <paimon_rust/paimon.h>
#include <rapidjson/document.h>

#include <algorithm>
#include <boost/algorithm/string/predicate.hpp>
#include <charconv>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>

#include "common/check.h"
#include "common/config.h"
#include "common/logging.h"
#include "common/metrics/doris_metrics.h"
#include "format/parquet/arrow_memory_pool.h"
#include "format/table/paimon/paimon_arrow_block_convertor.h"
#include "format/table/paimon/paimon_table_descriptor.h"
#include "runtime/memory/global_memory_arbitrator.h"
#include "runtime/query_context.h"
#include "runtime/runtime_profile.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "runtime/workload_group/workload_group.h"
#include "util/debug_points.h"
#include "util/defer_op.h"

namespace doris {
namespace {

constexpr size_t MAX_COMMIT_PAYLOAD = 8 * 1024 * 1024;
constexpr size_t DPCM_HEADER_BYTES = 12;
constexpr size_t MAX_COMMIT_TOTAL = 64 * 1024 * 1024;
constexpr size_t MAX_INPUT_BATCH_BYTES = 8 * 1024 * 1024;
// Arrow reservations miss partial blocks. A Row flush releases credit by row count
// even if the last remaining row contains nearly all of the bytes.
class EncoderCredit {
public:
    Status init(const TPaimonTableSink& sink, int64_t budget) {
        _limit = budget;
        rapidjson::Document doc;
        const auto& schema = sink.table_desc.schema_json;
        doc.Parse(schema.data(), schema.size());
        if (!doc.IsObject() || !doc.HasMember("options") || !doc["options"].IsObject()) {
            return Status::OK();
        }
        const auto& options = doc["options"];
        auto option = [&](const char* key) -> std::string_view {
            if (options.HasMember(key) && options[key].IsString()) {
                return {options[key].GetString(), options[key].GetStringLength()};
            }
            return {};
        };
        auto scratch = [](std::string_view format) {
            return boost::iequals(format, "avro") || boost::iequals(format, "row");
        };
        // Postponed writers skip sorting but keep a live configuration per partition
        // until close. Only append writers can release the encoder charge at prepare.
        _retains_config = doc.HasMember("primaryKeys") && doc["primaryKeys"].IsArray() &&
                          !doc["primaryKeys"].Empty();
        _keyed = _retains_config && option("bucket") != "-2";
        bool input = _keyed && sink.write_mode != TPaimonWriteMode::OVERWRITE &&
                     boost::iequals(option("changelog-producer"), "input");
        if (!scratch(option("file.format")) &&
            !(input && scratch(option("changelog-file.format")))) {
            return Status::OK();
        }
        // KV flush holds its input reservation while reserving sorted keys, system
        // columns and output from the same SDK context. Leave room for both.
        _limit = std::max<int64_t>(1, budget / 8);
        _target = std::max<int64_t>(1, _limit / (_keyed ? 8 : 2));
        int buckets = 1;
        auto count = option("bucket");
        if (!count.empty()) {
            auto parsed = std::from_chars(count.data(), count.data() + count.size(), buckets);
            if (parsed.ec != std::errc {} || parsed.ptr != count.data() + count.size()) {
                return Status::InvalidArgument("Invalid Paimon bucket count");
            }
        }
        // At most one new bucket is touched by a row. Reserving all configured
        // buckets here would reject even a one-row insert into a large bucket table.
        _buckets = std::max(1, buckets);
        _outputs = input ? 2 : 1;
        // Each live destination owns copies of the schema, field descriptions
        // and options in addition to the encoder's block and compression workspace.
        _per_file = 256 * 1024 + 8 * schema.size();
        _capacity = budget < 8 * 1024 * 1024 ? 0 : budget / 2;
        if (doc.HasMember("partitionKeys") && doc["partitionKeys"].IsArray()) {
            for (const auto& key : doc["partitionKeys"].GetArray()) {
                const auto& names = sink.column_names;
                if (!key.IsString()) {
                    return Status::InvalidArgument("Invalid Paimon partition key");
                }
                auto it = std::find(names.begin(), names.end(), key.GetString());
                if (it == names.end()) {
                    return Status::InvalidArgument("Missing Paimon partition key");
                }
                _columns.push_back(it - names.begin());
            }
        }
        return Status::OK();
    }

    int64_t limit() const { return _limit; }

    size_t batch_limit() const {
        // Only staged encoders need smaller batches. Splitting Parquet input at the SDK
        // budget would make admission depend on when earlier asynchronous closes finish.
        return _target > 0 ? std::min(MAX_INPUT_BATCH_BYTES, static_cast<size_t>(_target))
                           : MAX_INPUT_BATCH_BYTES;
    }

    void start_batch() {
        if (_target > 0 && !_retains_config) {
            // A rolling append writer may start a new file in every batch while
            // the previous file still owns its schema and buffers in async close.
            _partitions.clear();
            _unpartitioned = 0;
        }
    }

    // A false return requests a prepare boundary before admitting this row.
    bool try_add(Block& block, size_t row, size_t row_bytes) {
        if (_target == 0) {
            return true;
        }
        if (_input >= _target || (_keyed && std::cmp_greater(row_bytes, _limit / 4))) {
            return false;
        }
        std::string key;
        for (auto index : _columns) {
            const auto& column = block.get_by_position(index).column;
            auto offset = key.size();
            auto bytes = column->serialize_size_at(row);
            if (bytes > 64 * 1024 - offset) {
                return false;
            }
            key.resize(offset + bytes);
            column->serialize_impl(key.data() + offset, row);
        }
        int& buckets = _columns.empty() ? _unpartitioned : _partitions[std::move(key)];
        // Charge uncompressed input until prepare has joined every outstanding
        // close. Even a tiny compressed Row frame can retain the original capacity.
        int64_t destination = buckets < _buckets ? _outputs * _per_file : 0;
        int64_t bytes = row_bytes * 4;
        if (destination + bytes > _capacity - _used) {
            return false;
        }
        if (buckets < _buckets) {
            ++buckets;
        }
        if (_retains_config) {
            _retained += destination;
        }
        _used += destination + bytes;
        _input += row_bytes;
        return true;
    }

    bool pending() const { return _input > 0; }

    void flushed() {
        _input = 0;
        // KV writers keep their configuration and sequence state across prepares.
        _used = _retained;
        start_batch();
    }

private:
    int64_t _limit = 0;
    int64_t _target = 0;
    int64_t _capacity = 0;
    int64_t _per_file = 0;
    int64_t _used = 0;
    int64_t _input = 0;
    int64_t _retained = 0;
    bool _keyed = false;
    bool _retains_config = false;
    int _buckets = 1;
    int _outputs = 1;
    std::vector<size_t> _columns;
    int _unpartitioned = 0;
    std::map<std::string, int> _partitions;
};

std::mutex rust_writer_admission_mutex;
int rust_active_writers = 0;

DEFINE_GAUGE_METRIC_PROTOTYPE_2ARG(paimon_rust_active_writers, MetricUnit::NOUNIT);
DEFINE_GAUGE_METRIC_PROTOTYPE_2ARG(paimon_rust_fixed_memory_bytes, MetricUnit::BYTES);
DEFINE_GAUGE_METRIC_PROTOTYPE_2ARG(paimon_rust_commit_metadata_credit_bytes, MetricUnit::BYTES);
DEFINE_COUNTER_METRIC_PROTOTYPE_2ARG(paimon_rust_admission_rejections_total, MetricUnit::REQUESTS);
DEFINE_COUNTER_METRIC_PROTOTYPE_2ARG(paimon_rust_resource_exhaustions_total, MetricUnit::REQUESTS);

struct RustWriterMetrics {
    RustWriterMetrics() {
        auto* entity = DorisMetrics::instance()->server_entity();
        INT_GAUGE_METRIC_REGISTER(entity, paimon_rust_active_writers);
        INT_GAUGE_METRIC_REGISTER(entity, paimon_rust_fixed_memory_bytes);
        INT_GAUGE_METRIC_REGISTER(entity, paimon_rust_commit_metadata_credit_bytes);
        INT_COUNTER_METRIC_REGISTER(entity, paimon_rust_admission_rejections_total);
        INT_COUNTER_METRIC_REGISTER(entity, paimon_rust_resource_exhaustions_total);
    }

    static RustWriterMetrics& instance() {
        static RustWriterMetrics metrics;
        return metrics;
    }

    IntGauge* paimon_rust_active_writers = nullptr;
    IntGauge* paimon_rust_fixed_memory_bytes = nullptr;
    IntGauge* paimon_rust_commit_metadata_credit_bytes = nullptr;
    IntCounter* paimon_rust_admission_rejections_total = nullptr;
    IntCounter* paimon_rust_resource_exhaustions_total = nullptr;
};

template <typename T, void (*Free)(T*)>
struct RustHandleDeleter {
    void operator()(T* handle) const { Free(handle); }
};

template <typename T, void (*Free)(T*)>
using RustHandle = std::unique_ptr<T, RustHandleDeleter<T, Free>>;

Status rust_status(paimon_error* error, const char* operation,
                   const arrow::RecordBatch* batch = nullptr) {
    if (error == nullptr) {
        return Status::OK();
    }
    RustHandle<paimon_error, paimon_error_free> owned(error);
    if (error->code == 6) {
        RustWriterMetrics::instance().paimon_rust_resource_exhaustions_total->increment(1);
        return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>(
                "Paimon Rust {} exhausted its resource budget", operation);
    }
    auto status = Status::InternalError("Paimon Rust {} failed, SDK error code={}", operation,
                                        error->code);
    // SDK messages may contain storage credentials. Reconstruct NOT NULL violations
    // from the exported table schema and the batch's top-level SQL nulls only.
    if (error->code == 4 && batch != nullptr) {
        for (int i = 0; i < batch->num_columns(); ++i) {
            const auto& field = batch->schema()->field(i);
            if (!field->nullable() && batch->column(i)->null_count() > 0) {
                status.append(
                        fmt::format(". Cannot write null to non-null column({})", field->name()));
                break;
            }
        }
    }
    return status;
}

void append_big_endian(std::string& output, uint32_t value) {
    for (int shift : {24, 16, 8, 0}) {
        output.push_back(static_cast<char>(value >> shift));
    }
}

// Allocation stays on the attached pipeline thread. Rust can release imported
// buffers on a runtime thread after write() returns.
class RustWriterArrowPool final : public ArrowMemoryPool<> {
public:
    explicit RustWriterArrowPool(std::shared_ptr<ResourceContext> context)
            : _context(std::move(context)) {}

    void Free(uint8_t* buffer, int64_t size, int64_t alignment) override {
        auto free_buffer = [&] { ArrowMemoryPool<>::Free(buffer, size, alignment); };
        if (!pthread_context_ptr_init && bthread_self() == 0) {
            SCOPED_ATTACH_TASK(_context);
            free_buffer();
            return;
        }
        if (thread_context()->is_attach_task()) {
            SCOPED_SWITCH_RESOURCE_CONTEXT(_context);
            free_buffer();
            return;
        }
        SCOPED_ATTACH_TASK(_context);
        free_buffer();
    }

private:
    std::shared_ptr<ResourceContext> _context;
};

} // namespace

class FfiPaimonWriteBackend::Impl {
public:
    explicit Impl(RuntimeState* state)
            : _arrow_pool(state->get_query_ctx()->resource_ctx()),
              _state(state),
              _tracker(state->query_mem_tracker()) {}

    ~Impl() {
        if (!_closed) {
            Status abort_status = abort();
            if (!abort_status.ok()) {
                LOG(WARNING) << "Paimon Rust abort failed: " << abort_status;
            }
            Status close_status = close();
            DORIS_CHECK(close_status.ok()) << close_status;
        }
    }

    Status open(const TPaimonTableSink& sink, RuntimeProfile* profile) {
        RuntimeProfile* rust_profile = profile->create_child("RustPaimonWriteBackend", true, true);
        _reserved_counter = ADD_COUNTER(rust_profile, "ReservedMemoryBytes", TUnit::BYTES);
        _peak_counter = ADD_COUNTER(rust_profile, "PeakReservedMemoryBytes", TUnit::BYTES);
        _budget_counter = ADD_COUNTER(rust_profile, "FixedBudgetBytes", TUnit::BYTES);
        _prepare_timer = ADD_TIMER(rust_profile, "RustPrepareTime");
        _stop_timer = ADD_TIMER(rust_profile, "RustStopTime");
        _query_credit_counter = ADD_COUNTER(rust_profile, "QueryReservedBytes", TUnit::BYTES);
        _input_batches = ADD_COUNTER(rust_profile, "InputBatches", TUnit::UNIT);
        _input_bytes = ADD_COUNTER(rust_profile, "InputEstimatedBytes", TUnit::BYTES);
        _input_rows = ADD_COUNTER(rust_profile, "InputRows", TUnit::UNIT);
        _arrow_bytes = ADD_COUNTER(rust_profile, "ArrowBufferBytes", TUnit::BYTES);
        _arrow_peak_bytes = ADD_COUNTER(rust_profile, "PeakArrowBufferBytes", TUnit::BYTES);
        _prepared_messages = ADD_COUNTER(rust_profile, "PreparedCommitMessages", TUnit::UNIT);
        _admission_rejections = ADD_COUNTER(rust_profile, "AdmissionRejections", TUnit::UNIT);
        _failed_operations = ADD_COUNTER(rust_profile, "FailedOperations", TUnit::UNIT);
        _cancellations = ADD_COUNTER(rust_profile, "CancelledOperations", TUnit::UNIT);
        _abort_timer = ADD_TIMER(rust_profile, "RustAbortTime");
        _write_timer = ADD_TIMER(rust_profile, "RustWriteTime");
        _admission_timer = ADD_TIMER(rust_profile, "AdmissionTime");
        rust_profile->add_info_string("MemoryAccounting",
                                      "Fixed estimated query credit; SDK reservations cover part "
                                      "of Rust memory, not RSS; report metadata keeps a separate "
                                      "estimated credit until handoff completes");
        if (!sink.__isset.table_desc || (sink.write_mode != TPaimonWriteMode::APPEND &&
                                         sink.write_mode != TPaimonWriteMode::OVERWRITE)) {
            return Status::InvalidArgument("Paimon Rust requires resolved insert table metadata");
        }
        const auto& desc = sink.table_desc;
        RETURN_IF_ERROR(paimon::validate_table_descriptor(desc));
        if (!sink.__isset.commit_message_version || sink.commit_message_version != 14) {
            return Status::NotSupported("Paimon Rust requires Java commit protocol version 14");
        }
        DORIS_CHECK(sink.__isset.commit_user && !sink.commit_user.empty());
        DORIS_CHECK(sink.__isset.column_names);
        _commit_version = sink.commit_message_version;
        Status admission_status;
        {
            SCOPED_TIMER(_admission_timer);
            admission_status = admit();
        }
        COUNTER_SET(_budget_counter, _budget);
        if (!admission_status.ok()) {
            COUNTER_UPDATE(_admission_rejections, 1);
            RustWriterMetrics::instance().paimon_rust_admission_rejections_total->increment(1);
            return admission_status;
        }
        COUNTER_SET(_query_credit_counter, _budget);
        RustWriterMetrics::instance().paimon_rust_active_writers->increment(1);
        RustWriterMetrics::instance().paimon_rust_fixed_memory_bytes->increment(_budget);

        RETURN_IF_ERROR(_encoder_credit.init(sink, _budget));
        auto resources = paimon_resource_context_create(_encoder_credit.limit());
        RETURN_IF_ERROR(rust_status(resources.error, "create resource context"));
        _resources.reset(resources.context);

        RETURN_IF_ERROR(init_table(desc, sink.column_names));

        auto builder = paimon_table_new_write_builder_with_commit_user(_table.get(),
                                                                       sink.commit_user.c_str());
        RETURN_IF_ERROR(rust_status(builder.error, "create write builder"));
        _builder.reset(builder.write_builder);
        if (sink.write_mode == TPaimonWriteMode::OVERWRITE) {
            RETURN_IF_ERROR(rust_status(paimon_write_builder_with_overwrite(_builder.get()),
                                        "configure overwrite"));
        }
        RETURN_IF_ERROR(
                rust_status(paimon_write_builder_with_resources(_builder.get(), _resources.get()),
                            "bind budget"));
        auto writer = paimon_write_builder_new_write(_builder.get());
        RETURN_IF_ERROR(rust_status(writer.error, "create writer"));
        _writer.reset(writer.write);
        return Status::OK();
    }

    class Writer final : public IPaimonWriter {
    public:
        explicit Writer(std::shared_ptr<Impl> impl) : _impl(std::move(impl)) {}
        Status write(RuntimeState* state, Block& block) override {
            DCHECK_EQ(state, _impl->_state);
            return _impl->record_result(_impl->write(block));
        }
        Status prepare_commit(std::vector<TPaimonCommitMessage>& messages) override {
            return _impl->record_result(_impl->prepare(messages));
        }
        Status abort() override { return _impl->record_result(_impl->abort()); }

    private:
        std::shared_ptr<Impl> _impl;
    };

    Status write(Block& block) {
        RETURN_IF_CANCELLED(_state);
        DORIS_CHECK(_writer && !_prepared && !_closed);
        const auto batch_limit = _encoder_credit.batch_limit();
        size_t begin = 0;
        while (begin < block.rows()) {
            _encoder_credit.start_batch();
            size_t end = begin;
            size_t bytes = 0;
            while (end < block.rows() && end - begin < 65536) {
                size_t row_bytes = 8 * block.columns();
                for (const auto& item : block) {
                    row_bytes += item.column->serialize_size_at(end);
                }
                // Arrow pads even a null VECTOR to its declared width. The Doris
                // array has no elements for that row, so serialize_size_at misses it.
                for (const auto& [index, padding] : _vector_null_bytes) {
                    if (block.get_by_position(index).column->is_null_at(end)) {
                        row_bytes += padding;
                    }
                }
                // Reject a row that cannot fit the admitted writer budget before copying it
                // into Arrow. Unlike a fixed row limit, this can be raised for a retry.
                if (std::cmp_greater(row_bytes, _encoder_credit.limit())) {
                    return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>(
                            "Paimon Rust estimated input row size {} exceeds writer budget {}; "
                            "raise paimon_rust_writer_memory_limit_bytes or the query memory limit",
                            row_bytes, _encoder_credit.limit());
                }
                // A row wider than the batch target must still advance the input. Import it
                // alone; for example, a 9 MiB string forms one batch instead of an empty one.
                if (end > begin && row_bytes > batch_limit - bytes) {
                    break;
                }
                if (!_encoder_credit.try_add(block, end, row_bytes)) {
                    break;
                }
                bytes += row_bytes;
                ++end;
                if (bytes >= batch_limit) {
                    break;
                }
            }
            RETURN_IF_CANCELLED(_state);
            if (end == begin) {
                if (!_encoder_credit.pending()) {
                    return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>(
                            "Paimon Rust encoder allocation exceeds writer budget {}. "
                            "Raise paimon_rust_writer_memory_limit_bytes or use the Java writer",
                            _budget);
                }
                SCOPED_TIMER(_prepare_timer);
                RETURN_IF_ERROR(stage_files());
                _encoder_credit.flushed();
                continue;
            }
            std::shared_ptr<arrow::RecordBatch> batch;
            RETURN_IF_ERROR(_convertor->convert_to_arrow(block, &_arrow_pool, &batch, begin, end));
            ArrowArray array {};
            ArrowSchema schema {};
            auto exported = arrow::ExportRecordBatch(*batch, &array, &schema);
            if (!exported.ok()) {
                return Status::InternalError("Cannot export Paimon Arrow batch: {}",
                                             exported.ToString());
            }
            Defer release_data([&] {
                if (array.release != nullptr) {
                    array.release(&array);
                }
                if (schema.release != nullptr) {
                    schema.release(&schema);
                }
            });
            {
                SCOPED_TIMER(_write_timer);
                Status status = rust_status(
                        paimon_table_write_write_arrow_batch(_writer.get(), &array, &schema),
                        "write", batch.get());
                RETURN_IF_ERROR(status);
            }
            COUNTER_UPDATE(_input_batches, 1);
            COUNTER_UPDATE(_input_bytes, bytes);
            COUNTER_UPDATE(_input_rows, end - begin);
            begin = end;
        }
        return Status::OK();
    }

    Status prepare(std::vector<TPaimonCommitMessage>& messages) {
        DBUG_EXECUTE_IF("FfiPaimonWriteBackend.prepare.block", DBUG_BLOCK);
        RETURN_IF_CANCELLED(_state);
        DORIS_CHECK(_writer && !_prepared && !_closed);
        DBUG_EXECUTE_IF("FfiPaimonWriteBackend.prepare.fail",
                        { return Status::InternalError("Injected Paimon Rust prepare failure"); });
        SCOPED_TIMER(_prepare_timer);
        RETURN_IF_ERROR(stage_files());
        for (auto& message : _pending_payloads) {
            messages.push_back(std::move(message));
        }
        _pending_payloads.clear();
        _prepared = true;
        return Status::OK();
    }

    // Preparing closes files without publishing them. Reuse the writer so that
    // sequence numbers keep advancing. A single abort must cover all increments.
    Status stage_files() {
        auto prepared = paimon_table_write_prepare_commit(_writer.get());
        RETURN_IF_ERROR(rust_status(prepared.error, "prepare commit"));
        RustHandle<paimon_commit_messages, paimon_commit_messages_free> increment(
                prepared.messages);
        size_t offset = _message_count;
        if (!_messages) {
            _messages = std::move(increment);
        } else {
            // The writer fixes table, user and overwrite mode for every increment.
            RETURN_IF_ERROR(
                    rust_status(paimon_commit_messages_merge(_messages.get(), increment.get()),
                                "merge prepared files"));
        }
        size_t count = 0;
        RETURN_IF_ERROR(rust_status(paimon_commit_messages_count(_messages.get(), &count),
                                    "count commit messages"));
        _message_count = count;
        size_t total = _prepared_payload_bytes;
        COUNTER_SET(_prepared_messages, static_cast<int64_t>(count));
        while (offset < count) {
            RETURN_IF_CANCELLED(_state);
            size_t chunk = std::min<size_t>(512, count - offset);
            paimon_result_bytes_array encoded {};
            for (;;) {
                // The C API exports individual bodies. Reserve four bytes for Java's list count.
                encoded = paimon_commit_messages_serialize_range(
                        _messages.get(), offset, chunk,
                        MAX_COMMIT_PAYLOAD - DPCM_HEADER_BYTES - sizeof(uint32_t));
                paimon_error* error = encoded.error;
                if (error != nullptr && error->code == 6 && chunk > 1) {
                    paimon_error_free(error);
                    chunk = std::max<size_t>(1, chunk / 2);
                    continue;
                }
                RETURN_IF_ERROR(rust_status(error, "serialize commit messages"));
                break;
            }
            Defer release_bytes([&] { paimon_bytes_array_free(encoded.bytes); });
            DORIS_CHECK(encoded.bytes.len == chunk);
            size_t encoded_size = sizeof(uint32_t);
            for (size_t i = 0; i < encoded.bytes.len; ++i) {
                encoded_size += encoded.bytes.data[i].len;
            }
            const size_t framed_size = encoded_size + DPCM_HEADER_BYTES;
            if (framed_size > MAX_COMMIT_TOTAL - total) {
                return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>(
                        "Paimon Rust commit payloads exceed 64 MiB");
            }
            std::string payload;
            payload.reserve(framed_size);
            payload.append("DPCM", 4);
            append_big_endian(payload, _commit_version);
            append_big_endian(payload, static_cast<uint32_t>(encoded_size));
            append_big_endian(payload, static_cast<uint32_t>(chunk));
            for (size_t i = 0; i < encoded.bytes.len; ++i) {
                const auto& body = encoded.bytes.data[i];
                payload.append(reinterpret_cast<const char*>(body.data), body.len);
            }
            TPaimonCommitMessage message;
            message.payload = std::move(payload);
            message.__isset.payload = true;
            _pending_payloads.push_back(std::move(message));
            total += framed_size;
            offset += chunk;
        }
        // Intermediate native messages remain live until publication or abort.
        if (_encoder_credit.pending() && total > static_cast<size_t>(_budget / 8)) {
            return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>(
                    "Paimon Rust staged file metadata exceeds writer budget {}", _budget);
        }
        _prepared_payload_bytes = static_cast<int64_t>(total);
        update_metrics();
        return Status::OK();
    }

    Status abort() {
        SCOPED_TIMER(_abort_timer);
        RETURN_IF_ERROR(stop());
        _pending_payloads.clear();
        // No messages have been published before backend.close() succeeds.
        if (_messages) {
            auto committer = paimon_write_builder_new_commit(_builder.get());
            RETURN_IF_ERROR(rust_status(committer.error, "create abort committer"));
            RustHandle<paimon_table_commit, paimon_table_commit_free> owned(committer.commit);
            RETURN_IF_ERROR(rust_status(paimon_table_commit_abort(owned.get(), _messages.get()),
                                        "abort prepared files"));
            _messages.reset();
        }
        return Status::OK();
    }

    Status close() {
        if (_closed) {
            return Status::OK();
        }
        // An interrupted write may own completed increments even if final
        // prepare was never called. Such files must not enter the FE report.
        if (!_prepared && _messages) {
            Status cleanup = abort();
            if (!cleanup.ok()) {
                LOG(WARNING) << "Cannot clean up incomplete Paimon Rust write: " << cleanup;
                _messages.reset();
            }
        }
        RETURN_IF_ERROR(stop());
        update_metrics();
        size_t count = 0;
        if (_messages) {
            RETURN_IF_ERROR(rust_status(paimon_commit_messages_count(_messages.get(), &count),
                                        "count commit messages"));
        }
        if (count != 0) {
            struct PreparedFiles {
                ~PreparedFiles() {
                    messages.reset();
                    builder.reset();
                    if (credit > 0) {
                        tracker->release(credit);
                        RustWriterMetrics::instance()
                                .paimon_rust_commit_metadata_credit_bytes->increment(-credit);
                    }
                }
                RustHandle<paimon_commit_messages, paimon_commit_messages_free> messages;
                RustHandle<paimon_write_builder, paimon_write_builder_free> builder;
                std::shared_ptr<MemTrackerLimiter> tracker;
                int64_t credit = 0;
            };
            auto files = std::make_shared<PreparedFiles>();
            // Keep an estimated charge for native commit metadata until the report
            // outcome releases it. Closing the writer only releases its data buffers.
            if (!_tracker->try_consume(_prepared_payload_bytes)) {
                return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>(
                        "Cannot charge Paimon Rust commit metadata to query");
            }
            files->tracker = _tracker;
            files->credit = _prepared_payload_bytes;
            RustWriterMetrics::instance().paimon_rust_commit_metadata_credit_bytes->increment(
                    files->credit);
            files->messages = std::move(_messages);
            files->builder = std::move(_builder);
            // ACK transfers ownership to FE. A definite rejection leaves these files
            // on BE; an ambiguous response must preserve them to avoid deleting a commit.
            _state->add_rejected_external_file_report_cleanup([files] {
                auto result = paimon_write_builder_new_commit(files->builder.get());
                Status status = rust_status(result.error, "create rejected-report committer");
                if (status.ok()) {
                    RustHandle<paimon_table_commit, paimon_table_commit_free> committer(
                            result.commit);
                    status = rust_status(
                            paimon_table_commit_abort(committer.get(), files->messages.get()),
                            "abort rejected-report files");
                }
                if (!status.ok()) {
                    LOG(WARNING) << "Cannot clean up rejected Paimon Rust report: " << status;
                }
            });
        }
        _messages.reset();
        _builder.reset();
        _table.reset();
        _resources.reset();
        _encoder_credit = {};
        DORIS_CHECK(_arrow_pool.bytes_allocated() == 0);
        if (_admitted) {
            _tracker->release(_budget);
            COUNTER_SET(_query_credit_counter, int64_t {0});
            RustWriterMetrics::instance().paimon_rust_active_writers->increment(-1);
            RustWriterMetrics::instance().paimon_rust_fixed_memory_bytes->increment(-_budget);
            std::lock_guard<std::mutex> guard(rust_writer_admission_mutex);
            --rust_active_writers;
            _admitted = false;
        }
        _closed = true;
        return Status::OK();
    }

    Status record_result(Status status) {
        update_metrics();
        if (!status.ok()) {
            COUNTER_UPDATE(_failed_operations, 1);
            if (status.is<ErrorCode::CANCELLED>()) {
                COUNTER_UPDATE(_cancellations, 1);
            }
        }
        return status;
    }

private:
    Status init_table(const TPaimonTableDesc& desc, const std::vector<std::string>& column_names) {
        auto table = paimon::open_table_from_descriptor(desc);
        RETURN_IF_ERROR(rust_status(table.error, "resolve table"));
        _table.reset(table.table);

        ArrowSchema c_schema {};
        Defer release_schema([&] {
            if (c_schema.release != nullptr) {
                c_schema.release(&c_schema);
            }
        });
        RETURN_IF_ERROR(rust_status(paimon_table_export_arrow_schema(_table.get(), &c_schema),
                                    "export table schema"));
        auto imported = arrow::ImportSchema(&c_schema);
        if (!imported.ok()) {
            return Status::InvalidArgument("Cannot import Paimon Arrow schema: {}",
                                           imported.status().ToString());
        }
        auto schema = std::move(imported).ValueUnsafe();
        if (schema->num_fields() != column_names.size()) {
            return Status::InvalidArgument(
                    "Paimon Rust input column count differs from table schema");
        }
        for (size_t i = 0; i < column_names.size(); ++i) {
            if (schema->field(static_cast<int>(i))->name() != column_names[i]) {
                return Status::InvalidArgument("Paimon Rust input columns must follow table order");
            }
            const auto& type = schema->field(static_cast<int>(i))->type();
            if (type->id() == arrow::Type::FIXED_SIZE_LIST) {
                const auto& list = static_cast<const arrow::FixedSizeListType&>(*type);
                const auto width = std::max(1, list.value_type()->byte_width());
                _vector_null_bytes.emplace_back(
                        i, static_cast<size_t>(list.list_size()) * (width + 1));
            }
        }
        _convertor =
                std::make_unique<paimon::PaimonArrowBlockConvertor>(schema, _state->timezone_obj());
        return _convertor->init();
    }

    Status admit() {
        const int64_t tasks = std::max<int64_t>(1, _state->task_num());
        const int64_t query_limit = _tracker->limit();
        _budget = config::paimon_rust_writer_memory_limit_bytes;
        if (query_limit > 0) {
            _budget = std::min(_budget, query_limit / tasks / 2);
        }
        if (_budget <= 0) {
            return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>(
                    "Insufficient fixed budget for Paimon Rust writer");
        }
        {
            std::lock_guard<std::mutex> guard(rust_writer_admission_mutex);
            if (rust_active_writers >= config::paimon_rust_writer_max_concurrency) {
                return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>(
                        "Paimon Rust writer concurrency limit {} reached; lower "
                        "parallel_pipeline_task_num or raise paimon_rust_writer_max_concurrency",
                        config::paimon_rust_writer_max_concurrency);
            }
            ++rust_active_writers;
        }
        Defer return_slot([&] {
            if (!_admitted) {
                std::lock_guard<std::mutex> guard(rust_writer_admission_mutex);
                --rust_active_writers;
            }
        });
        // Keep all existing credits during the retry. An idle scan can yield
        // query memory, but only fresh group or process readings can grant admission.
        auto still_over_limit = [&](auto&& exceeded) {
            if (!exceeded()) {
                return false;
            }
            _tracker->release_idle_caches();
            return exceeded();
        };
        auto under_process_pressure = [&] {
            return _budget >= MemInfo::soft_mem_limit() -
                                      GlobalMemoryArbitrator::process_memory_usage() ||
                   GlobalMemoryArbitrator::sys_mem_available() - _budget <
                           MemInfo::sys_mem_available_warning_water_mark();
        };
        if (still_over_limit(under_process_pressure)) {
            return Status::Error<ErrorCode::PROCESS_MEMORY_EXCEEDED>(
                    "Insufficient process memory for Paimon Rust fixed budget");
        }
        if (!_tracker->try_consume(_budget)) {
            return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>(
                    "Cannot charge Paimon Rust fixed budget to query");
        }
        Defer return_credit([&] {
            if (!_admitted) {
                _tracker->release(_budget);
            }
        });
        auto group = _state->get_query_ctx()->workload_group();
        if (group) {
            // Include this fixed credit in the group snapshot. Refreshing may
            // visit other queries, so keep it outside the writer admission lock.
            auto above_watermark = [&] {
                group->refresh_memory_usage();
                bool low = false;
                bool high = false;
                group->check_mem_used(&low, &high);
                return high;
            };
            if (still_over_limit(above_watermark)) {
                return Status::Error<ErrorCode::WORKLOAD_GROUP_MEMORY_EXCEEDED>(
                        "Insufficient workload group memory for Paimon Rust fixed budget");
            }
        }
        _admitted = true;
        return Status::OK();
    }

    Status stop() {
        if (_writer) {
            SCOPED_TIMER(_stop_timer);
            RETURN_IF_ERROR(rust_status(paimon_table_write_close(_writer.get()), "stop writer"));
            _writer.reset();
        }
        return Status::OK();
    }

    void update_metrics() {
        COUNTER_SET(_arrow_bytes, _arrow_pool.bytes_allocated());
        COUNTER_SET(_arrow_peak_bytes, _arrow_pool.max_memory());
        if (_resources) {
            paimon_resource_metrics metrics {};
            auto status = rust_status(paimon_resource_context_metrics(_resources.get(), &metrics),
                                      "read metrics");
            DORIS_CHECK(status.ok()) << status;
            COUNTER_SET(_reserved_counter, static_cast<int64_t>(metrics.reserved_memory_bytes));
            COUNTER_SET(_peak_counter, static_cast<int64_t>(metrics.peak_reserved_memory_bytes));
        }
    }

    RustWriterArrowPool _arrow_pool;
    RuntimeState* _state;
    std::unique_ptr<paimon::PaimonArrowBlockConvertor> _convertor;
    RustHandle<paimon_table, paimon_table_free> _table;
    RustHandle<paimon_resource_context, paimon_resource_context_free> _resources;
    RustHandle<paimon_write_builder, paimon_write_builder_free> _builder;
    RustHandle<paimon_table_write, paimon_table_write_free> _writer;
    RustHandle<paimon_commit_messages, paimon_commit_messages_free> _messages;
    std::vector<std::pair<size_t, size_t>> _vector_null_bytes;
    int64_t _budget = 0;
    EncoderCredit _encoder_credit;
    size_t _message_count = 0;
    std::vector<TPaimonCommitMessage> _pending_payloads;
    int64_t _prepared_payload_bytes = 0;
    RuntimeProfile::Counter* _reserved_counter = nullptr;
    RuntimeProfile::Counter* _peak_counter = nullptr;
    RuntimeProfile::Counter* _budget_counter = nullptr;
    RuntimeProfile::Counter* _prepare_timer = nullptr;
    RuntimeProfile::Counter* _stop_timer = nullptr;
    RuntimeProfile::Counter* _query_credit_counter = nullptr;
    RuntimeProfile::Counter* _input_batches = nullptr;
    RuntimeProfile::Counter* _input_bytes = nullptr;
    RuntimeProfile::Counter* _input_rows = nullptr;
    RuntimeProfile::Counter* _arrow_bytes = nullptr;
    RuntimeProfile::Counter* _arrow_peak_bytes = nullptr;
    RuntimeProfile::Counter* _prepared_messages = nullptr;
    RuntimeProfile::Counter* _admission_rejections = nullptr;
    RuntimeProfile::Counter* _failed_operations = nullptr;
    RuntimeProfile::Counter* _cancellations = nullptr;
    RuntimeProfile::Counter* _abort_timer = nullptr;
    RuntimeProfile::Counter* _write_timer = nullptr;
    RuntimeProfile::Counter* _admission_timer = nullptr;
    std::shared_ptr<MemTrackerLimiter> _tracker;
    int32_t _commit_version = 0;
    bool _admitted = false;
    bool _prepared = false;
    bool _closed = false;
};

FfiPaimonWriteBackend::FfiPaimonWriteBackend() = default;
FfiPaimonWriteBackend::~FfiPaimonWriteBackend() = default;

Status FfiPaimonWriteBackend::open(const TPaimonTableSink& sink, RuntimeState* state,
                                   RuntimeProfile* profile) {
    DORIS_CHECK(state->get_query_ctx() != nullptr);
    DORIS_CHECK(state->query_mem_tracker() != nullptr);
    _impl = std::make_shared<Impl>(state);
    return _impl->record_result(_impl->open(sink, profile));
}

Status FfiPaimonWriteBackend::create_writer(std::unique_ptr<IPaimonWriter>* writer) {
    DORIS_CHECK(_impl != nullptr);
    *writer = std::make_unique<Impl::Writer>(_impl);
    return Status::OK();
}

Status FfiPaimonWriteBackend::close() {
    return _impl ? _impl->record_result(_impl->close()) : Status::OK();
}

} // namespace doris
