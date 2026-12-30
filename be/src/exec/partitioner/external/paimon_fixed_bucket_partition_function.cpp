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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "exec/partitioner/external/paimon_fixed_bucket_partition_function.h"

#include <arrow/array.h>
#include <arrow/c/bridge.h>
#include <arrow/c/helpers.h>
#include <arrow/record_batch.h>
#include <fmt/ranges.h>
#include <paimon_rust/paimon.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <nlohmann/json.hpp>
#include <unordered_map>
#include <utility>

#include "common/status.h"
#include "core/column/column_nullable.h"
#include "core/data_type/data_type_nullable.h"
#include "format/parquet/arrow_memory_pool.h"
#include "format/table/paimon/paimon_arrow_block_convertor.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/runtime_state.h"
#include "util/defer_op.h"
#include "util/hash_util.hpp"

namespace doris {
namespace {

// Match the Paimon writer's input target. A wider row must be routed alone.
constexpr size_t MAX_ROUTING_BATCH_BYTES = 8 * 1024 * 1024;

struct RoutingBatch {
    size_t rows;
    size_t bytes;
};

RoutingBatch next_routing_batch(const Columns& variable_keys, size_t fixed_bytes_per_row,
                                size_t begin, size_t remaining) {
    if (variable_keys.empty()) {
        const size_t rows = std::min(
                remaining, std::max<size_t>(1, MAX_ROUTING_BATCH_BYTES / fixed_bytes_per_row));
        return {.rows = rows, .bytes = rows * fixed_bytes_per_row};
    }

    RoutingBatch batch {};
    while (batch.rows < remaining && batch.bytes < MAX_ROUTING_BATCH_BYTES) {
        size_t bytes = fixed_bytes_per_row;
        for (const auto& key : variable_keys) {
            bytes += key->serialize_size_at(begin + batch.rows);
        }
        if (batch.rows > 0 && bytes > MAX_ROUTING_BATCH_BYTES - batch.bytes) {
            break;
        }
        batch.bytes += bytes;
        ++batch.rows;
    }
    return batch;
}

const char* routing_type(PrimitiveType type) {
    switch (type) {
    case TYPE_BOOLEAN:
        return "BOOLEAN";
    case TYPE_TINYINT:
        return "TINYINT";
    case TYPE_SMALLINT:
        return "SMALLINT";
    case TYPE_INT:
        return "INT";
    case TYPE_BIGINT:
        return "BIGINT";
    case TYPE_FLOAT:
        return "FLOAT";
    case TYPE_DOUBLE:
        return "DOUBLE";
    case TYPE_CHAR:
    case TYPE_VARCHAR:
    case TYPE_STRING:
        return "STRING";
    case TYPE_BINARY:
    case TYPE_VARBINARY:
        return "BYTES";
    default:
        return nullptr;
    }
}

Status router_status(paimon_error* error) {
    if (error == nullptr) {
        return Status::OK();
    }
    Defer release([&] { paimon_error_free(error); });
    return Status::InternalError(
            "Paimon bucket routing failed: {}",
            std::string_view(reinterpret_cast<const char*>(error->message.data),
                             error->message.len));
}

Status key_names(const std::vector<int32_t>& indexes, size_t field_count,
                 std::vector<std::string>* names) {
    for (int32_t index : indexes) {
        if (index < 0 || std::cmp_greater_equal(index, field_count)) {
            return Status::InvalidArgument("Invalid Paimon routing field index {}", index);
        }
        names->push_back(fmt::format("f{}", index));
    }
    return Status::OK();
}

} // namespace

PaimonFixedBucketPartitionFunction::PaimonFixedBucketPartitionFunction(
        HashValType partition_count, int32_t num_buckets,
        std::vector<int32_t> partition_field_indexes, std::vector<int32_t> bucket_field_indexes)
        : _partition_count(partition_count),
          _num_buckets(num_buckets),
          _partition_field_indexes(std::move(partition_field_indexes)),
          _bucket_field_indexes(std::move(bucket_field_indexes)) {}

Status PaimonFixedBucketPartitionFunction::init(const std::vector<TExpr>& texprs) {
    VExprContextSPtrs contexts;
    RETURN_IF_ERROR(VExpr::create_expr_trees(texprs, contexts));
    return _init_router(contexts);
}

Status PaimonFixedBucketPartitionFunction::_init_router(const VExprContextSPtrs& contexts) {
    if (_partition_count == 0) {
        return Status::InvalidArgument("Paimon writer count must be positive");
    }
    if (_num_buckets <= 0) {
        return Status::InvalidArgument("Paimon fixed-bucket count must be positive");
    }
    if (_bucket_field_indexes.empty()) {
        return Status::InvalidArgument("Paimon routing fields are missing");
    }
    std::vector<std::string> partition_keys;
    std::vector<std::string> bucket_keys;
    RETURN_IF_ERROR(key_names(_partition_field_indexes, contexts.size(), &partition_keys));
    RETURN_IF_ERROR(key_names(_bucket_field_indexes, contexts.size(), &bucket_keys));

    // Both FE encodings describe keys by expression index. Give each expression
    // one stable name, including fields shared by partition and bucket keys.
    std::unordered_map<std::string, VExprContextSPtr> by_name;
    nlohmann::json fields = nlohmann::json::array();
    for (size_t i = 0; i < contexts.size(); ++i) {
        const auto& type = contexts[i]->root()->data_type();
        const char* name = routing_type(remove_nullable(type)->get_primitive_type());
        if (name == nullptr) {
            return Status::InvalidArgument("Unsupported Paimon native routing type {}",
                                           type->get_name());
        }
        auto field = fmt::format("f{}", i);
        fields.push_back({{"id", i}, {"name", field}, {"type", name}});
        by_name.emplace(field, contexts[i]);
    }
    nlohmann::json schema = {{"version", 3},
                             {"id", 0},
                             {"fields", std::move(fields)},
                             {"highestFieldId", contexts.size() - 1},
                             {"partitionKeys", partition_keys},
                             {"primaryKeys", nlohmann::json::array()},
                             {"options",
                              {{"bucket", std::to_string(_num_buckets)},
                               {"bucket-key", fmt::format("{}", fmt::join(bucket_keys, ","))}}},
                             {"timeMillis", 0}};
    auto result = paimon_bucket_router_new_from_schema_json(schema.dump().c_str());
    RETURN_IF_ERROR(router_status(result.error));
    _router.reset(result.router, paimon_bucket_router_free);

    ArrowSchema c_schema {};
    RETURN_IF_ERROR(
            router_status(paimon_bucket_router_export_arrow_schema(_router.get(), &c_schema)));
    auto imported = arrow::ImportSchema(&c_schema);
    if (!imported.ok()) {
        return Status::InternalError("Cannot import Paimon routing schema: {}",
                                     imported.status().ToString());
    }
    // The SDK projects and deduplicates the keys. Evaluate in its Arrow field order.
    for (const auto& field : (*imported)->fields()) {
        _field_expr_ctxs.push_back(by_name.at(field->name()));
    }
    // The SDK may build both a partition row and a bucket row from a shared input.
    for (const auto* names : {&partition_keys, &bucket_keys}) {
        for (const auto& key : *names) {
            int index = (*imported)->GetFieldIndex(key);
            if (index < 0) {
                return Status::InvalidArgument("Missing or ambiguous Paimon routing field {}", key);
            }
            auto type = (*imported)->field(index)->type()->id();
            if (type == arrow::Type::STRING || type == arrow::Type::BINARY) {
                _variable_key_positions.push_back(index);
            }
        }
    }
    _convertor =
            std::make_shared<paimon::PaimonArrowBlockConvertor>(*imported, cctz::utc_time_zone());
    return Status::OK();
}

Status PaimonFixedBucketPartitionFunction::prepare(RuntimeState* state,
                                                   const RowDescriptor& row_desc) {
    return VExpr::prepare(_field_expr_ctxs, state, row_desc);
}

Status PaimonFixedBucketPartitionFunction::open(RuntimeState* state) {
    return VExpr::open(_field_expr_ctxs, state);
}

PartitionFunction::HashValType PaimonFixedBucketPartitionFunction::_channel(int32_t partition_hash,
                                                                            int32_t bucket) const {
    uint64_t start = partition_hash == std::numeric_limits<int32_t>::min()
                             ? std::numeric_limits<int32_t>::max()
                             : std::abs(partition_hash);
    return (start + bucket) % _partition_count;
}

Status PaimonFixedBucketPartitionFunction::get_partitions(
        RuntimeState* state, Block* block, size_t partition_count,
        std::vector<HashValType>& partitions) const {
    if (partition_count != _partition_count) {
        return Status::InvalidArgument("Paimon writer count {} does not match planned count {}",
                                       partition_count, _partition_count);
    }
    const size_t rows = block->rows();
    partitions.resize(rows);
    if (rows == 0) {
        return Status::OK();
    }

    Block keys;
    for (size_t i = 0; i < _field_expr_ctxs.size(); ++i) {
        ColumnWithTypeAndName field;
        RETURN_IF_ERROR(_field_expr_ctxs[i]->execute(block, field));
        field.name = _convertor->arrow_schema()->fields()[i]->name();
        keys.insert(std::move(field));
    }
    // Size the physical values, including those under a null bit. A slice copies
    // the nested column, and a constant expands once per row in the converter.
    Columns variable_keys;
    variable_keys.reserve(_variable_key_positions.size());
    for (size_t pos : _variable_key_positions) {
        variable_keys.push_back(remove_nullable(keys.get_by_position(pos).column));
    }

    // Each BinaryRow needs a null mask, owned buffer and per-field slots/padding.
    // Include both projections even when Arrow can share the input column.
    const size_t groups = _partition_field_indexes.empty() ? 1 : 2;
    const size_t fixed_bytes_per_row =
            64 * groups + 16 * (_partition_field_indexes.size() + _bucket_field_indexes.size());
    auto tracker = state->query_mem_tracker();
    for (size_t begin = 0; begin < rows;) {
        RETURN_IF_CANCELLED(state);
        auto batch = next_routing_batch(variable_keys, fixed_bytes_per_row, begin, rows - begin);
        // The router uses Rust's allocator outside ArrowMemoryPool. Allow for
        // Vec growth plus the serialized partition keys and LargeBinary output.
        const int64_t credit = static_cast<int64_t>(batch.bytes) * (groups == 1 ? 2 : 4);
        if (!tracker->try_consume(credit)) {
            return Status::Error<ErrorCode::QUERY_MEMORY_EXCEEDED>(
                    "Cannot reserve {} bytes for Paimon bucket routing", credit);
        }
        Defer release_credit([&] { tracker->release(credit); });

        auto channels = std::span(partitions).subspan(begin, batch.rows);
        if (batch.rows == rows) {
            return _route_batch(keys, channels);
        }
        // A row range alone is insufficient: Arrow chooses the offset width
        // from the full column size and expands constants before applying ranges.
        Block slice;
        for (const auto& key : keys) {
            auto column = is_column_const(*key.column) ? key.column->clone_resized(batch.rows)
                                                       : key.column->cut(begin, batch.rows);
            slice.insert({std::move(column), key.type, key.name});
        }
        RETURN_IF_ERROR(_route_batch(slice, channels));
        begin += batch.rows;
    }
    return Status::OK();
}

Status PaimonFixedBucketPartitionFunction::_route_batch(const Block& keys,
                                                        std::span<HashValType> partitions) const {
    const size_t rows = keys.rows();
    ArrowMemoryPool<> pool;
    std::shared_ptr<arrow::RecordBatch> batch;
    RETURN_IF_ERROR(_convertor->convert_to_arrow(keys, &pool, &batch));
    // A single value can exceed the 32-bit offset range even when routed alone.
    // Never export a promoted LargeString/LargeBinary array under the SDK's schema.
    auto validation = batch->Validate();
    if (!validation.ok()) {
        return Status::InvalidArgument("Invalid Paimon routing batch: {}", validation.ToString());
    }
    ArrowArray array {};
    ArrowSchema schema {};
    Defer release_input([&] {
        ArrowArrayRelease(&array);
        ArrowSchemaRelease(&schema);
    });
    auto exported = arrow::ExportRecordBatch(*batch, &array, &schema);
    if (!exported.ok()) {
        return Status::InternalError("Cannot export Paimon routing batch: {}", exported.ToString());
    }

    if (_partition_field_indexes.empty()) {
        // Avoid materializing an identical empty BinaryRow for every row.
        constexpr int32_t EMPTY_PARTITION_HASH = -1670924195;
        std::vector<int32_t> buckets(rows);
        RETURN_IF_ERROR(router_status(paimon_bucket_router_route_arrow(
                _router.get(), &array, &schema, buckets.data(), rows)));
        for (size_t row = 0; row < rows; ++row) {
            partitions[row] = _channel(EMPTY_PARTITION_HASH, buckets[row]);
        }
        return Status::OK();
    }

    auto result = paimon_bucket_router_route_with_partitions_arrow(_router.get(), &array, &schema);
    RETURN_IF_ERROR(router_status(result.error));
    Defer release_output([&] { paimon_arrow_batch_free(result.batch); });
    auto output = arrow::ImportRecordBatch(static_cast<ArrowArray*>(result.batch.array),
                                           static_cast<ArrowSchema*>(result.batch.schema));
    if (!output.ok()) {
        return Status::InternalError("Cannot import Paimon routing result: {}",
                                     output.status().ToString());
    }
    const auto& partition_keys = static_cast<const arrow::LargeBinaryArray&>(*(*output)->column(0));
    const auto& buckets = static_cast<const arrow::Int32Array&>(*(*output)->column(1));
    for (size_t row = 0; row < rows; ++row) {
        // Serialized BinaryRow starts with a four-byte arity. Java hashCode
        // hashes only the aligned row body with Murmur3 seed 42.
        auto body = partition_keys.GetView(row).substr(sizeof(int32_t));
        auto hash = HashUtil::murmur_hash3_32(body.data(), body.size(), 42);
        partitions[row] = _channel(std::bit_cast<int32_t>(hash), buckets.Value(row));
    }
    return Status::OK();
}

Status PaimonFixedBucketPartitionFunction::clone(
        RuntimeState* state, std::unique_ptr<PartitionFunction>& function) const {
    auto cloned = std::make_unique<PaimonFixedBucketPartitionFunction>(
            _partition_count, _num_buckets, _partition_field_indexes, _bucket_field_indexes);
    cloned->_router = _router;
    cloned->_variable_key_positions = _variable_key_positions;
    cloned->_convertor = _convertor;
    cloned->_field_expr_ctxs.resize(_field_expr_ctxs.size());
    for (size_t i = 0; i < _field_expr_ctxs.size(); ++i) {
        RETURN_IF_ERROR(_field_expr_ctxs[i]->clone(state, cloned->_field_expr_ctxs[i]));
    }
    function = std::move(cloned);
    return Status::OK();
}

} // namespace doris
