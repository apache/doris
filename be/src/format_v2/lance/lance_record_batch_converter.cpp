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

#include "format_v2/lance/lance_record_batch_converter.h"

#include <arrow/array.h>
#include <arrow/memory_pool.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>

#include <string_view>
#include <utility>

#include "common/consts.h"
#include "common/exception.h"
#include "core/block/block.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_file.h"
#include "format_v2/lance/lance_blob_column_converter.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "storage/utils.h"

namespace doris::format::lance {
namespace {

bool is_search_result_column(SearchKind search_kind, std::string_view column_name) {
    return (search_kind == SearchKind::VECTOR && column_name == LANCE_DISTANCE_COLUMN) ||
           (search_kind == SearchKind::FULL_TEXT && column_name == LANCE_SCORE_COLUMN);
}

Status validate_search_result_column(SearchKind search_kind, const ColumnDefinition& column) {
    if (is_search_result_column(search_kind, column.name) &&
        column.type->get_primitive_type() != TYPE_FLOAT) {
        return Status::InvalidArgument(
                "Lance {} search column '{}' must have Doris FLOAT type, but was {}",
                search_kind == SearchKind::VECTOR ? "vector" : "full-text", column.name,
                column.type->get_name());
    }
    return Status::OK();
}

Status validate_blob_read_resources(const TFileScanRangeParams& scan_params) {
    // Row-ID fetch has no QueryContext. Both paths use the source IDs assigned by FE.
    if (!scan_params.__isset.blob_read_resources) {
        return Status::NotSupported("Lance BLOB reads require sources assigned by FE");
    }
    for (const auto& [name, resource] : scan_params.blob_read_resources) {
        if (!resource.__isset.lance_resource || !resource.__isset.source_id ||
            resource.source_id <= 0) {
            return Status::InvalidArgument("Incomplete Lance FILE resource for column {}", name);
        }
    }
    return Status::OK();
}

Status append_global_row_ids(std::span<const uint64_t> native_row_ids,
                             const GlobalRowIdContext& context, IColumn& output_column) {
    ColumnString* data_column = nullptr;
    ColumnUInt8::Container* null_map = nullptr;
    if (auto* nullable = check_and_get_column<ColumnNullable>(output_column)) {
        data_column = check_and_get_column<ColumnString>(nullable->get_nested_column());
        null_map = &nullable->get_null_map_data();
    } else {
        data_column = check_and_get_column<ColumnString>(output_column);
    }
    if (data_column == nullptr) {
        return Status::InternalError("Lance global row id output column must be STRING");
    }
    if (null_map != nullptr) {
        null_map->resize_fill(null_map->size() + native_row_ids.size(), 0);
    }
    for (uint64_t row_id : native_row_ids) {
        const GlobalRowLoacationV2 location(ROW_VERSION::LANCE_DATASET_ROW_ID, context.backend_id,
                                            context.file_id, row_id);
        data_column->insert_data(reinterpret_cast<const char*>(&location), sizeof(location));
    }
    return Status::OK();
}

} // namespace

arrow::MemoryPool* LanceRecordBatchConverter::_query_arrow_memory_pool(
        RuntimeState* runtime_state) {
    if (runtime_state->exec_env() != nullptr) {
        if (auto* memory_pool = runtime_state->exec_env()->arrow_memory_pool();
            memory_pool != nullptr) {
            return memory_pool;
        }
    }
    return arrow::default_memory_pool();
}

Status LanceRecordBatchConverter::init(RuntimeState* runtime_state,
                                       const std::vector<ColumnDefinition>& projected_columns,
                                       SearchKind search_kind,
                                       const TFileScanRangeParams& scan_params) {
    DORIS_CHECK(runtime_state != nullptr);
    _search_kind = search_kind;
    _timezone = runtime_state->timezone_obj();
    _memory_pool = _query_arrow_memory_pool(runtime_state);
    _output_columns.clear();
    _output_columns.reserve(projected_columns.size());
    _output_index_by_arrow_name.clear();
    _output_index_by_arrow_name.reserve(projected_columns.size());
    _has_global_row_id_column = false;
    _has_blob_columns = false;
    reset_column_mapping();

    for (const auto& column : projected_columns) {
        RETURN_IF_ERROR(_add_output_column(column, scan_params));
    }
    return Status::OK();
}

Status LanceRecordBatchConverter::_add_output_column(const ColumnDefinition& column,
                                                     const TFileScanRangeParams& scan_params) {
    if (column.type == nullptr) {
        return Status::InvalidArgument("Lance projected column '{}' has no type", column.name);
    }
    if (column.name.starts_with(BeConsts::GLOBAL_ROWID_COL)) {
        return _add_global_row_id_column(column);
    }
    if (!_output_index_by_arrow_name.emplace(column.name, _output_columns.size()).second) {
        return Status::InvalidArgument("duplicate Lance projected column: {}", column.name);
    }
    RETURN_IF_ERROR(validate_search_result_column(_search_kind, column));
    if (column.type->get_primitive_type() == TYPE_FILE) {
        return _add_blob_column(column.name, scan_params);
    }
    if (contains_file_type(column.type)) {
        return Status::NotSupported(
                "Lance BLOB currently supports only top-level scalar FILE columns");
    }
    _output_columns.push_back({column.name, OutputColumnKind::REGULAR, column.type->get_serde()});
    return Status::OK();
}

Status LanceRecordBatchConverter::_add_global_row_id_column(const ColumnDefinition& column) {
    if (_has_global_row_id_column) {
        return Status::InvalidArgument("duplicate Lance global row id projected column: {}",
                                       column.name);
    }
    if (column.type->get_primitive_type() != TYPE_STRING) {
        return Status::InvalidArgument(
                "Lance global row id column '{}' must have Doris STRING type, but was {}",
                column.name, column.type->get_name());
    }
    // A generated global row ID consumes the same Arrow field as a projected _rowid.
    if (!_output_index_by_arrow_name.emplace(LANCE_ROW_ID_COLUMN, _output_columns.size()).second) {
        return Status::InvalidArgument(
                "Lance global row id cannot be combined with projected column '{}'",
                LANCE_ROW_ID_COLUMN);
    }
    _has_global_row_id_column = true;
    _output_columns.push_back({column.name, OutputColumnKind::GLOBAL_ROW_ID, nullptr});
    return Status::OK();
}

Status LanceRecordBatchConverter::_add_blob_column(const std::string& column_name,
                                                   const TFileScanRangeParams& scan_params) {
    if (!_has_blob_columns) {
        RETURN_IF_ERROR(validate_blob_read_resources(scan_params));
    }
    const auto resource = scan_params.blob_read_resources.find(column_name);
    if (resource == scan_params.blob_read_resources.end()) {
        return Status::InvalidArgument("Lance BLOB column '{}' has no FE source ID", column_name);
    }
    _output_columns.push_back({column_name, OutputColumnKind::BLOB, nullptr,
                               static_cast<uint32_t>(resource->second.source_id)});
    _has_blob_columns = true;
    return Status::OK();
}

void LanceRecordBatchConverter::reset_column_mapping() {
    _mapped_schema.reset();
    _column_mappings.clear();
    _arrow_row_id_index = -1;
}

Status LanceRecordBatchConverter::_map_arrow_columns_to_block(
        const std::shared_ptr<arrow::Schema>& schema) {
    DORIS_CHECK(schema != nullptr);
    if (_mapped_schema == schema ||
        (_mapped_schema != nullptr && _mapped_schema->Equals(*schema, true))) {
        return Status::OK();
    }

    // Build the new mapping locally so an invalid schema cannot replace a working one.
    std::vector<ArrowColumnMapping> mappings;
    mappings.reserve(_output_columns.size());
    std::vector<bool> has_arrow_column(_output_columns.size(), false);
    for (int arrow_column_index = 0; arrow_column_index < schema->num_fields();
         ++arrow_column_index) {
        const auto& field = schema->field(arrow_column_index);
        const auto output_index_it = _output_index_by_arrow_name.find(field->name());
        if (output_index_it == _output_index_by_arrow_name.end()) {
            // Lance can return an unprojected score or distance. A hidden _rowid is
            // consumed separately when constructing FILE descriptors.
            if (is_search_result_column(_search_kind, field->name()) ||
                (_has_blob_columns && field->name() == LANCE_ROW_ID_COLUMN)) {
                continue;
            }
            return Status::InternalError("Lance returned unknown column '{}'", field->name());
        }
        const size_t block_column_index = output_index_it->second;
        if (has_arrow_column[block_column_index]) {
            return Status::InternalError("Lance returned duplicate column '{}'", field->name());
        }
        has_arrow_column[block_column_index] = true;
        mappings.push_back({arrow_column_index, block_column_index, {}});
        // The normalizer validates extension metadata. FILE has its own descriptor schema.
        if (_output_columns[block_column_index].kind != OutputColumnKind::BLOB) {
            RETURN_IF_ERROR(LanceArrowArrayNormalizer::create_from_field(
                    field, &mappings.back().normalizer));
        }
    }
    for (size_t block_column_index = 0; block_column_index < _output_columns.size();
         ++block_column_index) {
        if (!has_arrow_column[block_column_index]) {
            return Status::InternalError("Lance did not return requested column '{}'",
                                         _output_columns[block_column_index].name);
        }
    }
    if (needs_native_row_ids()) {
        _arrow_row_id_index = schema->GetFieldIndex(std::string(LANCE_ROW_ID_COLUMN));
    }
    _mapped_schema = schema;
    _column_mappings = std::move(mappings);
    return Status::OK();
}

Status LanceRecordBatchConverter::_get_native_row_ids(const arrow::RecordBatch& batch,
                                                      std::span<const uint64_t>* row_ids) const {
    constexpr auto missing_blob_row_ids =
            "Lance BLOB materialization requires aligned non-NULL row IDs";
    if (_arrow_row_id_index < 0) {
        return Status::InternalError(missing_blob_row_ids);
    }
    const auto& row_id_column = batch.column(_arrow_row_id_index);
    const auto* row_id_array = dynamic_cast<const arrow::UInt64Array*>(row_id_column.get());
    if (_has_blob_columns && batch.num_rows() != 0) {
        if (row_id_array == nullptr || row_id_array->null_count() != 0 ||
            row_id_array->length() != batch.num_rows()) {
            return Status::InternalError(missing_blob_row_ids);
        }
    } else if (row_id_array == nullptr) {
        return Status::InternalError("Lance row id column must be Arrow UINT64, but was {}",
                                     row_id_column->type()->ToString());
    } else if (row_id_array->null_count() != 0) {
        return Status::InternalError("Lance returned null row id");
    }
    // raw_values() includes the slice offset. The batch owns the values until append returns.
    *row_ids = {row_id_array->raw_values(), static_cast<size_t>(row_id_array->length())};
    return Status::OK();
}

Status LanceRecordBatchConverter::append_to_block(
        const arrow::RecordBatch& batch, Block* block,
        const std::optional<GlobalRowIdContext>& global_row_id_context, size_t* rows_appended) {
    DORIS_CHECK(block != nullptr);
    DORIS_CHECK(rows_appended != nullptr);
    RETURN_IF_ERROR(_map_arrow_columns_to_block(batch.schema()));
    if (_has_global_row_id_column && !global_row_id_context.has_value()) {
        return Status::InvalidArgument(
                "Lance global row id requested without global row id context");
    }

    const auto row_count = static_cast<size_t>(batch.num_rows());
    std::span<const uint64_t> native_row_ids;
    // An empty batch of FILE descriptors may omit the hidden _rowid column.
    if (_has_global_row_id_column || (_has_blob_columns && row_count != 0)) {
        RETURN_IF_ERROR(_get_native_row_ids(batch, &native_row_ids));
    }
    auto columns_guard = block->mutate_columns_scoped();
    auto& block_columns = columns_guard.mutable_columns();
    for (const auto& mapping : _column_mappings) {
        const auto& output_column = _output_columns[mapping.block_column_index];
        auto& block_column = *block_columns[mapping.block_column_index];
        switch (output_column.kind) {
        case OutputColumnKind::REGULAR:
            RETURN_IF_ERROR(_append_regular_column(batch, mapping, block_column));
            break;
        case OutputColumnKind::BLOB:
            if (row_count != 0) {
                RETURN_IF_ERROR(append_lance_blob_descriptors(
                        batch.column(mapping.arrow_column_index), native_row_ids,
                        output_column.name, output_column.blob_source_id, block_column));
            }
            break;
        case OutputColumnKind::GLOBAL_ROW_ID:
            RETURN_IF_ERROR(
                    append_global_row_ids(native_row_ids, *global_row_id_context, block_column));
            break;
        }
    }
    *rows_appended = row_count;
    return Status::OK();
}

Status LanceRecordBatchConverter::_append_regular_column(const arrow::RecordBatch& batch,
                                                         const ArrowColumnMapping& mapping,
                                                         IColumn& block_column) const {
    const auto& arrow_column = batch.column(mapping.arrow_column_index);
    const auto& output_column = _output_columns[mapping.block_column_index];
    const auto row_count = static_cast<size_t>(batch.num_rows());
    try {
        if (arrow_column->type_id() == arrow::Type::NA) {
            block_column.insert_many_defaults(row_count);
            return Status::OK();
        }
        std::shared_ptr<arrow::Array> normalized_column;
        RETURN_IF_ERROR(mapping.normalizer.normalize_for_doris(arrow_column, _memory_pool,
                                                               &normalized_column));
        return output_column.serde->read_column_from_arrow(block_column, normalized_column.get(), 0,
                                                           row_count, _timezone);
    } catch (const Exception& e) {
        return Status::InternalError("convert Lance Arrow column '{}' failed: {}",
                                     output_column.name, e.what());
    }
}

} // namespace doris::format::lance
