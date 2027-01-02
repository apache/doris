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

#include "format_v2/file_scan_context.h"

#include <map>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/cast_set.h"
#include "common/status.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/thread_context.h"

namespace doris {
namespace {
size_t heap_bytes(const std::string& value) {
    // The containing object already includes the inline string buffer.
    return value.capacity() > std::string {}.capacity() ? value.capacity() + 1 : 0;
}

template <typename T>
size_t heap_bytes(const std::vector<T>& values) {
    if constexpr (std::is_same_v<T, bool>) {
        return (values.capacity() + 7) / 8;
    }
    size_t bytes = values.capacity() * sizeof(T);
    if constexpr (std::is_same_v<T, std::string>) {
        for (const auto& value : values) {
            bytes += heap_bytes(value);
        }
    }
    return bytes;
}

template <typename K>
size_t heap_bytes(const std::map<K, std::string>& values) {
    // Allow for the tree links and the aligned color field on each node.
    size_t bytes = values.size() *
                   (sizeof(typename std::map<K, std::string>::value_type) + 4 * sizeof(void*));
    for (const auto& [key, value] : values) {
        if constexpr (std::is_same_v<K, std::string>) {
            bytes += heap_bytes(key);
        }
        bytes += heap_bytes(value);
    }
    return bytes;
}

template <typename... Fields>
size_t fields_heap_bytes(const Fields&... fields) {
    return (heap_bytes(fields) + ...);
}

size_t heap_bytes(const TFileEncryptionInfo& info) {
    return fields_heap_bytes(info.key, info.aad_prefix, info.column_keys);
}

size_t heap_bytes(const TIcebergFileDesc& iceberg) {
    size_t bytes = fields_heap_bytes(iceberg.original_file_path, iceberg.partition_data_json,
                                     iceberg.serialized_split, iceberg.delete_files,
                                     iceberg.file_select_conjunct.nodes);
    bytes += heap_bytes(iceberg.encryption_info);
    for (const auto& file : iceberg.delete_files) {
        bytes += fields_heap_bytes(file.path, file.original_path, file.referenced_data_file_path,
                                   file.field_ids);
        bytes += heap_bytes(file.encryption_info);
    }
    return bytes;
}

size_t heap_bytes(const TPaimonFileDesc& paimon) {
    size_t bytes = fields_heap_bytes(
            paimon.paimon_split, paimon.paimon_column_names, paimon.db_name, paimon.table_name,
            paimon.paimon_predicate, paimon.paimon_options, paimon.file_format,
            paimon.deletion_file.path, paimon.hadoop_conf, paimon.paimon_table,
            paimon.paimon_table_schema_json, paimon.paimon_branch, paimon.original_file_path,
            paimon.blob_files, paimon.vector_payload.bytes, paimon.blob_descriptor_field_ids);
    for (const auto& blob : paimon.blob_files) {
        bytes += heap_bytes(blob.path);
    }
    return bytes;
}

// Keep the variable-length fields in sync with the scan descriptors in PlanNodes.thrift.
size_t table_heap_bytes(const TTableFormatFileDesc& table) {
    size_t bytes = fields_heap_bytes(table.table_format_type, table.jdbc_params, table.es_params,
                                     table.adbc_params, table.fluss_params);
    if (table.__isset.iceberg_params) {
        bytes += heap_bytes(table.iceberg_params);
    }
    if (table.__isset.paimon_params) {
        bytes += heap_bytes(table.paimon_params);
    }
    if (table.__isset.transactional_hive_params) {
        const auto& hive = table.transactional_hive_params;
        bytes += fields_heap_bytes(hive.partition, hive.delete_deltas);
        for (const auto& delta : hive.delete_deltas) {
            bytes += fields_heap_bytes(delta.directory_location, delta.file_names);
        }
    }
    if (table.__isset.hudi_params) {
        const auto& hudi = table.hudi_params;
        bytes += fields_heap_bytes(hudi.instant_time, hudi.serde, hudi.input_format, hudi.base_path,
                                   hudi.data_file_path, hudi.delta_logs, hudi.column_names,
                                   hudi.column_types, hudi.nested_fields, hudi.hudi_jni_scanner);
    }
    if (table.__isset.lakesoul_params) {
        const auto& lakesoul = table.lakesoul_params;
        bytes += fields_heap_bytes(lakesoul.file_paths, lakesoul.primary_keys,
                                   lakesoul.partition_descs, lakesoul.table_schema,
                                   lakesoul.options);
    }
    if (table.__isset.max_compute_params) {
        const auto& max_compute = table.max_compute_params;
        bytes += fields_heap_bytes(max_compute.partition_spec, max_compute.session_id,
                                   max_compute.table_batch_read_session);
    }
    if (table.__isset.trino_connector_params) {
        const auto& trino = table.trino_connector_params;
        bytes += fields_heap_bytes(
                trino.catalog_name, trino.db_name, trino.table_name, trino.trino_connector_options,
                trino.trino_connector_table_handle, trino.trino_connector_column_handles,
                trino.trino_connector_column_metadata, trino.trino_connector_column_names,
                trino.trino_connector_split, trino.trino_connector_predicate,
                trino.trino_connector_trascation_handle);
    }
    if (table.__isset.remote_doris_params) {
        const auto& remote = table.remote_doris_params;
        bytes += fields_heap_bytes(remote.ip, remote.arrow_port, remote.ticket, remote.location_uri,
                                   remote.user, remote.password);
    }
    if (table.__isset.lance_params) {
        const auto& lance = table.lance_params;
        bytes +=
                fields_heap_bytes(lance.dataset_uri, lance.fragment_ids, lance.index_segment_uuids);
    }
    if (table.__isset.mongodb_params) {
        const auto& mongodb = table.mongodb_params;
        bytes += fields_heap_bytes(
                mongodb.configuration_version, mongodb.database, mongodb.collection,
                mongodb.object_kind, mongodb.collection_uuid, mongodb.schema_version,
                mongodb.bindings_json, mongodb.uri, mongodb.username, mongodb.password,
                mongodb.auth_database, mongodb.read_preference, mongodb.read_concern,
                mongodb.filter_bson, mongodb.projection_bson, mongodb.snapshot.source_kind,
                mongodb.snapshot.source_id, mongodb.snapshot.timeseries_options_json,
                mongodb.split.strategy, mongodb.split.field, mongodb.split.type_family,
                mongodb.split.reason, mongodb.split.filter_bson);
    }
    return bytes;
}

int64_t retained_range_bytes(const TFileRangeDesc& range) {
    // Thrift embeds optional structs inline. Only their backing allocations add to sizeof(range).
    size_t bytes = sizeof(range) +
                   fields_heap_bytes(range.path, range.fs_name, range.columns_from_path,
                                     range.columns_from_path_keys, range.columns_from_path_is_null);
    if (range.__isset.table_format_params) {
        bytes += table_heap_bytes(range.table_format_params);
    }
    return cast_set<int64_t>(bytes);
}
} // namespace

Status SplitPayloadCharge::acquire(const TFileRangeDesc& range,
                                   const std::shared_ptr<MemTrackerLimiter>& tracker,
                                   std::shared_ptr<SplitPayloadCharge>* charge) {
    return reserve(retained_range_bytes(range), tracker, charge);
}

Status SplitPayloadCharge::reserve_keys(const TFileEncryptionInfo& info,
                                        const std::shared_ptr<SplitPayloadCharge>& source,
                                        std::shared_ptr<SplitPayloadCharge>* charge) {
    return reserve(cast_set<int64_t>(heap_bytes(info)), source->_tracker, charge);
}

std::unique_ptr<SplitPayloadCharge> SplitPayloadCharge::detach_keys(
        const TFileEncryptionInfo& info) {
    // The private range already paid for these buffers. Split its reservation without
    // remeasuring unrelated partition strings or potentially large delete lists.
    auto keys = std::unique_ptr<SplitPayloadCharge>(new SplitPayloadCharge());
    keys->_bytes = cast_set<int64_t>(heap_bytes(info));
    DORIS_CHECK_LE(keys->_bytes, _bytes);
    keys->_tracker = _tracker;
    _bytes -= keys->_bytes;
    return keys;
}

void SplitPayloadCharge::shrink_to(const TFileRangeDesc& range) {
    const auto bytes = retained_range_bytes(range);
    if (bytes < _bytes) {
        // Keep the surviving range charged continuously while returning the discarded payload.
        _tracker->release(_bytes - bytes);
        _bytes = bytes;
    }
}

Status SplitPayloadCharge::duplicate(const std::shared_ptr<SplitPayloadCharge>& source,
                                     std::shared_ptr<SplitPayloadCharge>* charge) {
    if (!source) {
        charge->reset();
        return Status::OK();
    }
    return reserve(source->_bytes, source->_tracker, charge);
}

Status SplitPayloadCharge::reserve(int64_t bytes, const std::shared_ptr<MemTrackerLimiter>& tracker,
                                   std::shared_ptr<SplitPayloadCharge>* charge) {
    auto owner = std::shared_ptr<SplitPayloadCharge>(new SplitPayloadCharge());
    owner->_tracker = tracker;
    RETURN_IF_ERROR(owner->grow(bytes));
    *charge = std::move(owner);
    return Status::OK();
}

Status SplitPayloadCharge::grow(int64_t bytes) {
    // This worker can still hold unreported delete columns or frees from a previous split.
    // Include both before admission, without flushing an unrelated RPC worker's tracker.
    SCOPED_INIT_THREAD_CONTEXT();
    auto* manager = thread_context()->thread_mem_tracker_mgr.get();
    if (manager->limiter_mem_tracker() == _tracker.get()) {
        manager->flush_untracked_mem();
    }
    if (!_tracker->try_consume(bytes)) {
        return Status::MemoryLimitExceeded("Cannot retain {} bytes of remote scan range", bytes);
    }
    _bytes += bytes;
    return Status::OK();
}

SplitPayloadCharge::~SplitPayloadCharge() {
    if (_tracker) {
        _tracker->release(_bytes);
    }
}

} // namespace doris
