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

#include "exec/sink/writer/iceberg/viceberg_table_writer.h"

#include <parallel_hashmap/phmap.h>

#include <algorithm>
#include <boost/uuid/string_generator.hpp>

#include "common/exception.h"
#include "core/block/block.h"
#include "core/block/column_with_type_and_name.h"
#include "core/block/materialize_block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_struct.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type_serde/data_type_serde.h"
#include "exec/sink/writer/iceberg/iceberg_partition_path.h"
#include "exec/sink/writer/iceberg/iceberg_write_validator.h"
#include "exec/sink/writer/iceberg/partition_transformers.h"
#include "exec/sink/writer/iceberg/viceberg_partition_writer.h"
#include "exec/sink/writer/iceberg/viceberg_sort_writer.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "format/table/iceberg/partition_spec_parser.h"
#include "format/table/iceberg/schema_parser.h"
#include "io/fs/file_system.h"
#include "runtime/runtime_state.h"
#include "util/url_coding.h"

namespace doris {
#include "common/compile_check_begin.h"

VIcebergTableWriter::VIcebergTableWriter(const TDataSink& t_sink,
                                         const VExprContextSPtrs& output_expr_ctxs)
        : _vec_output_expr_ctxs(output_expr_ctxs), _t_sink(t_sink) {
    DCHECK(_t_sink.__isset.iceberg_table_sink);
}

Status VIcebergTableWriter::open(RuntimeState* state, RuntimeProfile* profile) {
    _state = state;
    _operator_profile = profile;

    // Get target file size from query options
    // If value is 0 or not set, use config::iceberg_sink_max_file_size
    _target_file_size_bytes = config::iceberg_sink_max_file_size;
    if (state->query_options().__isset.iceberg_write_target_file_size_bytes &&
        state->query_options().iceberg_write_target_file_size_bytes > 0) {
        _target_file_size_bytes = state->query_options().iceberg_write_target_file_size_bytes;
    }
    if (_t_sink.iceberg_table_sink.__isset.write_type) {
        _write_type = _t_sink.iceberg_table_sink.write_type;
    }

    // add all counter
    _written_rows_counter = ADD_COUNTER(_operator_profile, "WrittenRows", TUnit::UNIT);
    _send_data_timer = ADD_TIMER(_operator_profile, "SendDataTime");
    _partition_writers_dispatch_timer =
            ADD_CHILD_TIMER(_operator_profile, "PartitionsDispatchTime", "SendDataTime");
    _partition_writers_write_timer =
            ADD_CHILD_TIMER(_operator_profile, "PartitionsWriteTime", "SendDataTime");
    _partition_writers_count = ADD_COUNTER(_operator_profile, "PartitionsWriteCount", TUnit::UNIT);
    _open_timer = ADD_TIMER(_operator_profile, "OpenTime");
    _close_timer = ADD_TIMER(_operator_profile, "CloseTime");
    _write_file_counter = ADD_COUNTER(_operator_profile, "WriteFileCount", TUnit::UNIT);

    SCOPED_TIMER(_open_timer);
    try {
        _schema = iceberg::SchemaParser::from_json(_t_sink.iceberg_table_sink.schema_json);
        std::string partition_spec_json =
                _t_sink.iceberg_table_sink
                        .partition_specs_json[_t_sink.iceberg_table_sink.partition_spec_id];
        if (!partition_spec_json.empty()) {
            _partition_spec = iceberg::PartitionSpecParser::from_json(_schema, partition_spec_json);
            _iceberg_partition_columns = _to_iceberg_partition_columns();
        }
        for (int i = 0; i < _schema->columns().size(); ++i) {
            const auto& col_name = _schema->columns()[i].field_name();
            if (col_name == "_row_id") {
                _row_id_column_idx = i;
            } else if (col_name == "_last_updated_sequence_number") {
                _last_updated_seq_num_column_idx = i;
            }
        }

        // Initialize static partition values if present
        _init_static_partition_values();
    } catch (doris::Exception& e) {
        return e.to_status();
    }

    std::set<int> partition_idx_set;
    for (const auto& iceberg_partition_column : _iceberg_partition_columns) {
        partition_idx_set.insert(iceberg_partition_column.source_idx());
    }

    if (_vec_output_expr_ctxs.size() != _schema->columns().size()) {
        return Status::InternalError(
                "Iceberg table writer data columns {} do not match schema columns {}",
                _vec_output_expr_ctxs.size(), _schema->columns().size());
    }

    for (int i = 0; i < _schema->columns().size(); ++i) {
        _write_output_vexpr_ctxs.emplace_back(_vec_output_expr_ctxs[i]);
    }

    return Status::OK();
}

std::vector<VIcebergTableWriter::IcebergPartitionColumn>
VIcebergTableWriter::_to_iceberg_partition_columns() {
    std::vector<IcebergPartitionColumn> partition_columns;

    for (const auto& partition_field : _partition_spec->fields()) {
        const auto* field_path = _schema->find_field_path(partition_field.source_id());
        if (field_path == nullptr || field_path->empty()) {
            throw Exception(
                    ErrorCode::INTERNAL_ERROR,
                    "Iceberg partition field {} references source field {} outside writer schema",
                    partition_field.field_id(), partition_field.source_id());
        }
        int column_idx = -1;
        for (int i = 0; i < _schema->columns().size(); ++i) {
            if (_schema->columns()[i].field_id() == field_path->front()->field_id()) {
                column_idx = i;
                break;
            }
        }
        DORIS_CHECK(column_idx >= 0);
        std::vector<size_t> child_indices;
        iceberg::Type* iceberg_type = field_path->front()->field_type();
        DataTypePtr source_type = _vec_output_expr_ctxs[column_idx]->root()->data_type();
        for (size_t depth = 1; depth < field_path->size(); ++depth) {
            if (!iceberg_type->is_struct_type()) {
                throw Exception(ErrorCode::INTERNAL_ERROR,
                                "Iceberg partition source field {} has a non-struct ancestor",
                                partition_field.source_id());
            }
            const auto& fields = iceberg_type->as_struct_type()->fields();
            auto child = std::find_if(fields.begin(), fields.end(), [&](const auto& candidate) {
                return candidate.field_id() == (*field_path)[depth]->field_id();
            });
            DORIS_CHECK(child != fields.end());
            const size_t child_idx = std::distance(fields.begin(), child);
            const auto* struct_type =
                    check_and_get_data_type<DataTypeStruct>(remove_nullable(source_type).get());
            if (struct_type == nullptr || child_idx >= struct_type->get_elements().size()) {
                throw Exception(
                        ErrorCode::INTERNAL_ERROR,
                        "Iceberg nested partition source field {} does not match writer type",
                        partition_field.source_id());
            }
            child_indices.push_back(child_idx);
            iceberg_type = child->field_type();
            source_type = struct_type->get_element(child_idx);
        }
        if (!iceberg_type->is_primitive_type()) {
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "Iceberg partition source field {} is not primitive",
                            partition_field.source_id());
        }
        std::unique_ptr<PartitionColumnTransform> partition_column_transform =
                PartitionColumnTransforms::create(partition_field, source_type);
        partition_columns.emplace_back(
                partition_field, remove_nullable(source_type)->get_primitive_type(), column_idx,
                std::move(child_indices), std::move(partition_column_transform));
    }
    return partition_columns;
}

ColumnWithTypeAndName VIcebergTableWriter::_nested_partition_source(
        const Block& block, const IcebergPartitionColumn& partition_column) const {
    ColumnWithTypeAndName source = block.get_by_position(partition_column.source_idx());
    if (partition_column.child_indices().empty()) {
        return source;
    }
    ColumnPtr column = source.column->convert_to_full_column_if_const();
    DataTypePtr type = source.type;
    auto combined_nulls = ColumnUInt8::create(block.rows(), 0);
    bool nullable = false;
    auto unwrap_nullable = [&]() {
        if (const auto* nullable_column = check_and_get_column<ColumnNullable>(column.get())) {
            nullable = true;
            const auto& nulls = nullable_column->get_null_map_data();
            auto& combined = combined_nulls->get_data();
            for (size_t row = 0; row < combined.size(); ++row) {
                combined[row] |= nulls[row];
            }
            column = nullable_column->get_nested_column_ptr();
            type = remove_nullable(type);
        }
    };
    for (size_t child_idx : partition_column.child_indices()) {
        unwrap_nullable();
        const auto* struct_column = check_and_get_column<ColumnStruct>(column.get());
        const auto* struct_type = check_and_get_data_type<DataTypeStruct>(type.get());
        if (struct_column == nullptr || struct_type == nullptr ||
            child_idx >= struct_column->tuple_size()) {
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "Iceberg nested partition source does not match writer block");
        }
        column = struct_column->get_column_ptr(child_idx);
        type = struct_type->get_element(child_idx);
    }
    // Parent NULL masks the leaf even when the nested storage column contains a materialized value.
    unwrap_nullable();
    if (nullable) {
        column = ColumnNullable::create(column, std::move(combined_nulls));
        type = make_nullable(type);
    }
    return {std::move(column), std::move(type), source.name};
}

void VIcebergTableWriter::_init_static_partition_values() {
    auto& iceberg_sink = _t_sink.iceberg_table_sink;
    if (!iceberg_sink.__isset.static_partition_values ||
        iceberg_sink.static_partition_values.empty()) {
        _has_static_partition = false;
        _is_full_static_partition = false;
        return;
    }

    _has_static_partition = true;
    const auto& static_values_map = iceberg_sink.static_partition_values;
    if (_partition_spec == nullptr) {
        throw Exception(ErrorCode::INVALID_ARGUMENT,
                        "Static Iceberg partitions require a partition specification");
    }

    for (const auto& partition_field : _partition_spec->fields()) {
        if (!static_values_map.contains(partition_field.name())) {
            continue;
        }
        const auto* field_path = _schema->find_field_path(partition_field.source_id());
        if (field_path == nullptr) {
            throw Exception(ErrorCode::INTERNAL_ERROR,
                            "Iceberg partition field {} references a missing source field",
                            partition_field.field_id());
        }
        if (field_path->size() > 1) {
            // Static values bypass extraction from the row, so they cannot prove that a nested
            // source leaf written to the file matches the partition label.
            throw Exception(ErrorCode::INVALID_ARGUMENT,
                            "Static Iceberg partition field {} cannot use a nested source column",
                            partition_field.name());
        }
    }

    size_t num_cols = _iceberg_partition_columns.size();
    _partition_column_static_values.resize(num_cols);
    _partition_column_static_path_values.resize(num_cols);
    _partition_column_is_static.assign(num_cols, 0);

    size_t dynamic_count = 0;
    for (size_t i = 0; i < num_cols; ++i) {
        const std::string& col_name = _iceberg_partition_columns[i].field().name();
        auto it = static_values_map.find(col_name);
        if (it != static_values_map.end()) {
            _partition_column_static_values[i] = it->second;
            _partition_column_static_path_values[i] = it->second;
            _partition_column_is_static[i] = 1;
            auto type =
                    _iceberg_partition_columns[i].partition_column_transform().get_result_type();
            if (iceberg_sink.static_partition_null_keys.contains(col_name)) {
                // SQL NULL is not a UUID/hex string, and must not share the empty-byte path.
                _partition_column_static_values[i] =
                        _iceberg_partition_columns[i]
                                .partition_column_transform()
                                .get_partition_value(type, std::any {});
                _partition_column_static_path_values[i] =
                        _partition_value_to_human_string(i, std::any {});
                continue;
            }
            if (type->get_primitive_type() == TYPE_VARBINARY) {
                // Static and dynamic partitions share typed hex commit values, but Iceberg paths
                // render binary as base64 (UUID as canonical text). Decode before rendering.
                // Nullable SerDe turns malformed bytes into NULL. Non-null wire values must fail
                // validation instead of being silently rendered as an empty binary partition.
                auto non_null_type = remove_nullable(type);
                auto column = non_null_type->create_column();
                auto& encoded = _partition_column_static_values[i];
                if (_schema->find_type(_iceberg_partition_columns[i].field().source_id())
                                    ->type_id() == iceberg::TypeID::UUID &&
                    !encoded.starts_with("0x")) {
                    // Preserve the canonical UUID string input accepted before VARBINARY mapping.
                    boost::uuids::uuid uuid;
                    try {
                        uuid = boost::uuids::string_generator()(encoded);
                    } catch (const std::runtime_error&) {
                        throw Exception(ErrorCode::INVALID_ARGUMENT,
                                        "Invalid UUID partition value");
                    }
                    encoded = _iceberg_partition_columns[i]
                                      .partition_column_transform()
                                      .get_partition_value(type,
                                                           std::string(uuid.begin(), uuid.end()));
                }
                StringRef value(encoded.data(), encoded.size());
                DataTypeSerDe::FormatOptions options;
                auto status = non_null_type->get_serde()->from_string(value, *column, options);
                if (!status.ok()) {
                    throw Exception(ErrorCode::INVALID_ARGUMENT, "Invalid binary partition: {}",
                                    status.to_string());
                }
                _partition_column_static_path_values[i] =
                        _partition_value_to_human_string(i, column->get_data_at(0).to_string());
            } else if (type->get_primitive_type() == TYPE_TIMESTAMPTZ) {
                // Static literals and dynamic rows must commit the same UTC value even if their
                // input offsets differ. Unqualified static literals still use the insert session.
                auto non_null_type = remove_nullable(type);
                auto column = non_null_type->create_column();
                auto& encoded = _partition_column_static_values[i];
                StringRef input(encoded.data(), encoded.size());
                DataTypeSerDe::FormatOptions options;
                options.timezone = &_state->timezone_obj();
                auto status = non_null_type->get_serde()->from_string(input, *column, options);
                if (!status.ok()) {
                    throw Exception(ErrorCode::INVALID_ARGUMENT, "Invalid timestamp partition: {}",
                                    status.to_string());
                }
                const auto value = assert_cast<const ColumnTimeStampTz&>(*column).get_data()[0];
                encoded = _iceberg_partition_columns[i]
                                  .partition_column_transform()
                                  .get_partition_value(type, value);
                _partition_column_static_path_values[i] =
                        _partition_value_to_human_string(i, value);
            }
        } else {
            dynamic_count++;
        }
    }

    // Check if all partition columns are statically specified
    _is_full_static_partition = (dynamic_count == 0);

    // Build static partition path prefix
    _static_partition_path = _build_static_partition_path();

    // For full static mode, build complete partition value list
    if (_is_full_static_partition) {
        _static_partition_value_list = _partition_column_static_values;
    }
}

/**
 * Builds the partition path string for static partition columns.
 * Only static partition columns are included, dynamic ones are skipped.
 * Format: "column1=value1/column2=value2/..."
 * Example: "year=2023/month=12"
 */
std::string VIcebergTableWriter::_build_static_partition_path() {
    std::stringstream ss;
    bool first = true;
    for (size_t i = 0; i < _iceberg_partition_columns.size(); ++i) {
        if (_partition_column_is_static[i]) {
            if (!first) {
                ss << "/";
            }
            first = false;
            ss << _escape(_iceberg_partition_columns[i].field().name()) << "="
               << _escape(_partition_column_static_path_values[i]);
        }
    }
    return ss.str();
}

Status VIcebergTableWriter::write(RuntimeState* state, Block& block) {
    SCOPED_RAW_TIMER(&_send_data_ns);
    if (block.rows() == 0) {
        return Status::OK();
    }
    Block output_block;
    RETURN_IF_ERROR(VExprContext::get_output_block_after_execute_exprs(_vec_output_expr_ctxs, block,
                                                                       &output_block, false));
    materialize_block_inplace(output_block);
    return _write_prepared_block(output_block);
}

Status VIcebergTableWriter::write_prepared_block(Block& block) {
    SCOPED_RAW_TIMER(&_send_data_ns);
    if (block.rows() == 0) {
        return Status::OK();
    }
    return _write_prepared_block(block);
}

size_t VIcebergTableWriter::get_reserve_mem_size(RuntimeState* state, bool eos) const {
    size_t reserve_size = state->minimum_operator_memory_required_bytes();
    if (!eos) {
        auto current_writer = _current_writer.load();
        if (!current_writer) {
            return reserve_size;
        }
        auto* sort_writer = dynamic_cast<VIcebergSortWriter*>(current_writer.get());
        DORIS_CHECK(sort_writer != nullptr);
        return std::max(reserve_size, sort_writer->get_reserve_mem_size(state, false));
    }

    auto partition_writer_snapshot = std::make_shared<PartitionWriterSnapshot>();
    partition_writer_snapshot->reserve(_partitions_to_writers.size());
    // close() finalizes partition writers sequentially, so reserve the largest close peak rather
    // than the sum. Publish the same owning set for workload accounting/revoke if reservation
    // fails. The admission floor covers a first non-empty EOS before its first writer exists.
    for (const auto& [_, writer] : _partitions_to_writers) {
        auto* sort_writer = dynamic_cast<VIcebergSortWriter*>(writer.get());
        DORIS_CHECK(sort_writer != nullptr);
        partition_writer_snapshot->emplace_back(
                std::static_pointer_cast<VIcebergSortWriter>(writer));
        reserve_size = std::max(reserve_size, sort_writer->get_reserve_mem_size(state, true));
    }
    _partition_writer_snapshot.store(std::move(partition_writer_snapshot));
    return reserve_size;
}

Status VIcebergTableWriter::_process_row_lineage_columns(Block& block) {
    if (_write_type != TIcebergWriteType::INSERT) {
        return Status::OK();
    }
    if (_last_updated_seq_num_column_idx < 0 ||
        _last_updated_seq_num_column_idx >= static_cast<int>(block.columns())) {
        return Status::OK();
    }

    auto& col_with_type = block.get_by_position(_last_updated_seq_num_column_idx);
    size_t rows = block.rows();
    auto nested_type = remove_nullable(col_with_type.type);
    auto nested_col = nested_type->create_column();
    nested_col->insert_many_defaults(rows);
    auto null_map = ColumnUInt8::create(rows, 1);
    col_with_type.column = ColumnNullable::create(std::move(nested_col), std::move(null_map));
    return Status::OK();
}

Status VIcebergTableWriter::_write_prepared_block(Block& output_block) {
    RETURN_IF_ERROR(_process_row_lineage_columns(output_block));
    RETURN_IF_ERROR(iceberg::validate_write_block(*_schema, output_block));

    std::unordered_map<std::shared_ptr<IPartitionWriterBase>, IColumn::Permutation>
            writer_positions;
    _row_count += output_block.rows();

    // Case 1: Full static partition - all data goes to a single partition
    if (_is_full_static_partition) {
        std::shared_ptr<IPartitionWriterBase> writer;
        {
            SCOPED_RAW_TIMER(&_partition_writers_dispatch_ns);
            auto writer_iter = _partitions_to_writers.find(_static_partition_path);
            if (writer_iter == _partitions_to_writers.end()) {
                try {
                    writer = _create_partition_writer(nullptr, -1);
                } catch (doris::Exception& e) {
                    return e.to_status();
                }
                _partitions_to_writers.insert({_static_partition_path, writer});
                RETURN_IF_ERROR(writer->open(_state, _operator_profile, _row_desc));
            } else {
                if (writer_iter->second->written_len() > _target_file_size_bytes) {
                    std::string file_name(writer_iter->second->file_name());
                    int file_name_index = writer_iter->second->file_name_index();
                    {
                        SCOPED_RAW_TIMER(&_close_ns);
                        RETURN_IF_ERROR(writer_iter->second->close(Status::OK()));
                    }
                    _partitions_to_writers.erase(writer_iter);
                    try {
                        writer = _create_partition_writer(nullptr, -1, &file_name,
                                                          file_name_index + 1);
                    } catch (doris::Exception& e) {
                        return e.to_status();
                    }
                    _partitions_to_writers.insert({_static_partition_path, writer});
                    RETURN_IF_ERROR(writer->open(_state, _operator_profile, _row_desc));
                } else {
                    writer = writer_iter->second;
                }
            }
        }
        SCOPED_RAW_TIMER(&_partition_writers_write_ns);
        output_block.erase(_non_write_columns_indices);
        RETURN_IF_ERROR(writer->write(output_block));
        _current_writer.store(writer);
        return Status::OK();
    }

    // Case 2: Non-partitioned table
    if (_iceberg_partition_columns.empty()) {
        std::shared_ptr<IPartitionWriterBase> writer;
        {
            SCOPED_RAW_TIMER(&_partition_writers_dispatch_ns);
            auto writer_iter = _partitions_to_writers.find("");
            if (writer_iter == _partitions_to_writers.end()) {
                try {
                    writer = _create_partition_writer(nullptr, -1);
                } catch (doris::Exception& e) {
                    return e.to_status();
                }
                _partitions_to_writers.insert({"", writer});
                RETURN_IF_ERROR(writer->open(_state, _operator_profile, _row_desc));
            } else {
                if (writer_iter->second->written_len() > _target_file_size_bytes) {
                    std::string file_name(writer_iter->second->file_name());
                    int file_name_index = writer_iter->second->file_name_index();
                    {
                        SCOPED_RAW_TIMER(&_close_ns);
                        RETURN_IF_ERROR(writer_iter->second->close(Status::OK()));
                    }
                    _partitions_to_writers.erase(writer_iter);
                    try {
                        writer = _create_partition_writer(nullptr, -1, &file_name,
                                                          file_name_index + 1);
                    } catch (doris::Exception& e) {
                        return e.to_status();
                    }
                    _partitions_to_writers.insert({"", writer});
                    RETURN_IF_ERROR(writer->open(_state, _operator_profile, _row_desc));
                } else {
                    writer = writer_iter->second;
                }
            }
        }
        SCOPED_RAW_TIMER(&_partition_writers_write_ns);
        output_block.erase(_non_write_columns_indices);
        RETURN_IF_ERROR(writer->write(output_block));
        _current_writer.store(writer);
        return Status::OK();
    }

    // Case 3: Partitioned table - handle multiple partitions
    {
        Block transformed_block;
        SCOPED_RAW_TIMER(&_partition_writers_dispatch_ns);
        transformed_block.reserve(_iceberg_partition_columns.size());
        for (int i = 0; i < _iceberg_partition_columns.size(); ++i) {
            auto& iceberg_partition_columns = _iceberg_partition_columns[i];
            if (_has_static_partition && _partition_column_is_static[i]) {
                auto result_type =
                        iceberg_partition_columns.partition_column_transform().get_result_type();
                const bool is_null = _t_sink.iceberg_table_sink.static_partition_null_keys.contains(
                        iceberg_partition_columns.field().name());
                if (is_null) {
                    result_type = make_nullable(result_type);
                }
                auto data_col = result_type->create_column();
                if (is_null) {
                    // The wire placeholder is not a textual value to parse in hybrid routing.
                    data_col->insert_default();
                } else {
                    StringRef str_ref(_partition_column_static_values[i].data(),
                                      _partition_column_static_values[i].size());
                    DataTypeSerDe::FormatOptions options;
                    RETURN_IF_ERROR(
                            result_type->get_serde()->from_string(str_ref, *data_col, options));
                }
                auto col = ColumnConst::create(std::move(data_col), output_block.rows());
                transformed_block.insert(
                        {std::move(col), result_type, iceberg_partition_columns.field().name()});
            } else {
                Block source_block;
                source_block.insert(
                        _nested_partition_source(output_block, iceberg_partition_columns));
                transformed_block.insert(
                        iceberg_partition_columns.partition_column_transform().apply(source_block,
                                                                                     0));
            }
        }
        // A single transformed integer (including NULL) determines the writer key.
        // Resolve the first row normally so limits and rollover still apply once per block.
        const ColumnInt32* keys = nullptr;
        const UInt8* nulls = nullptr;
        if (transformed_block.columns() == 1) {
            const auto* column = transformed_block.get_by_position(0).column.get();
            if (const auto* nullable = check_and_get_column<ColumnNullable>(column)) {
                nulls = nullable->get_null_map_data().data();
                column = &nullable->get_nested_column();
            }
            keys = check_and_get_column<ColumnInt32>(column);
        }
        // The index points to lists in writer_positions, not their backing arrays.
        // A map rehash or list growth does not move the list objects.
        phmap::flat_hash_map<std::optional<Int32>, IColumn::Permutation*> positions_by_key;
        if (keys) {
            positions_by_key.reserve(std::min(output_block.rows(), _partitions_to_writers.size()));
        }
        for (int i = 0; i < output_block.rows(); ++i) {
            std::optional<Int32> key;
            if (keys) {
                if (!nulls || !nulls[i]) {
                    key = keys->get_data()[i];
                }
                if (auto it = positions_by_key.find(key); it != positions_by_key.end()) {
                    try {
                        it->second->push_back(i);
                    } catch (const doris::Exception& e) {
                        return e.to_status();
                    }
                    continue;
                }
            }
            std::optional<IcebergPartitionData> partition_data;
            try {
                partition_data = _get_partition_data(&transformed_block, i);
            } catch (doris::Exception& e) {
                return e.to_status();
            }
            std::string partition_name;
            try {
                partition_name = _partition_to_writer_key(partition_data.value());
            } catch (doris::Exception& e) {
                return e.to_status();
            }
            auto create_and_open_writer =
                    [&](const std::string& partition_name, int position,
                        const std::string* file_name, int file_name_index,
                        std::shared_ptr<IPartitionWriterBase>& writer_ptr) -> Status {
                try {
                    auto writer = _create_partition_writer(&transformed_block, position, file_name,
                                                           file_name_index);
                    RETURN_IF_ERROR(writer->open(_state, _operator_profile, _row_desc));
                    _partitions_to_writers.insert({partition_name, writer});
                    writer_ptr = writer;
                } catch (doris::Exception& e) {
                    return e.to_status();
                }
                return Status::OK();
            };

            auto append_row = [&](const std::shared_ptr<IPartitionWriterBase>& writer) -> Status {
                try {
                    // Start with one row instead of allocating a full PODArray page per partition.
                    auto [pos, inserted] =
                            writer_positions.try_emplace(writer, 1, static_cast<size_t>(i));
                    if (!inserted) {
                        pos->second.push_back(i);
                    }
                    if (keys) {
                        positions_by_key.emplace(key, &pos->second);
                    }
                } catch (const doris::Exception& e) {
                    return e.to_status();
                }
                return Status::OK();
            };
            auto writer_iter = _partitions_to_writers.find(partition_name);
            if (writer_iter == _partitions_to_writers.end()) {
                std::shared_ptr<IPartitionWriterBase> writer;
                if (_partitions_to_writers.size() + 1 >
                    config::table_sink_partition_write_max_partition_nums_per_writer) {
                    return Status::InternalError(
                            "Too many open partitions {}",
                            config::table_sink_partition_write_max_partition_nums_per_writer);
                }
                RETURN_IF_ERROR(create_and_open_writer(partition_name, i, nullptr, 0, writer));
                RETURN_IF_ERROR(append_row(writer));
            } else {
                std::shared_ptr<IPartitionWriterBase> writer;
                // A new file header alone may exceed the target. Keep this block's pending
                // rows until the write loop below, then roll on the next block.
                if (writer_iter->second->written_len() > _target_file_size_bytes &&
                    !writer_positions.contains(writer_iter->second)) {
                    std::string file_name(writer_iter->second->file_name());
                    int file_name_index = writer_iter->second->file_name_index();
                    {
                        SCOPED_RAW_TIMER(&_close_ns);
                        RETURN_IF_ERROR(writer_iter->second->close(Status::OK()));
                    }
                    _partitions_to_writers.erase(writer_iter);
                    RETURN_IF_ERROR(create_and_open_writer(partition_name, i, &file_name,
                                                           file_name_index + 1, writer));
                } else {
                    writer = writer_iter->second;
                }
                RETURN_IF_ERROR(append_row(writer));
            }
        }
    }
    SCOPED_RAW_TIMER(&_partition_writers_write_ns);
    output_block.erase(_non_write_columns_indices);
    for (auto it = writer_positions.begin(); it != writer_positions.end(); ++it) {
        Block selected_block;
        RETURN_IF_ERROR(_select_block(output_block, it->second, &selected_block));
        RETURN_IF_ERROR(it->first->write(selected_block));
        _current_writer.store(it->first);
    }
    return Status::OK();
}

Status VIcebergTableWriter::_select_block(doris::Block& block, const IColumn::Permutation& rows,
                                          doris::Block* output_block) {
    // A zero limit means the entire column to permute(). Only writers with rows reach here.
    DCHECK(!rows.empty());
    const auto& columns = block.get_columns_with_type_and_name();
    ColumnsWithTypeAndName result_columns;
    result_columns.reserve(columns.size());
    try {
        for (const auto& col : columns) {
            result_columns.emplace_back(col.column->permute(rows, rows.size()), col.type, col.name);
        }
    } catch (const doris::Exception& e) {
        return e.to_status();
    }
    *output_block = {std::move(result_columns)};
    return Status::OK();
}

Status VIcebergTableWriter::close(Status status) {
    Status result_status;
    int64_t partitions_to_writers_size = _partitions_to_writers.size();
    {
        SCOPED_RAW_TIMER(&_close_ns);
        for (const auto& pair : _partitions_to_writers) {
            Status st = pair.second->close(status);
            if (!st.ok()) {
                LOG(WARNING) << fmt::format("partition writer close failed for partition {}",
                                            st.to_string());
                if (result_status.ok()) {
                    result_status = st;
                    continue;
                }
            }
        }
        _partitions_to_writers.clear();
        _partition_writer_snapshot.store(std::make_shared<PartitionWriterSnapshot>());
    }
    if (status.ok()) {
        SCOPED_TIMER(_operator_profile->total_time_counter());

        COUNTER_SET(_written_rows_counter, static_cast<int64_t>(_row_count));
        COUNTER_SET(_send_data_timer, _send_data_ns);
        COUNTER_SET(_partition_writers_dispatch_timer, _partition_writers_dispatch_ns);
        COUNTER_SET(_partition_writers_write_timer, _partition_writers_write_ns);
        COUNTER_SET(_partition_writers_count, partitions_to_writers_size);
        COUNTER_SET(_close_timer, _close_ns);
        COUNTER_SET(_write_file_counter, _write_file_count);
    }
    if (!status.ok() || !result_status.ok()) {
        _cleanup_closed_files();
    } else if (!_defer_file_cleanup_until_outer_close) {
        _closed_files.clear();
    }
    return result_status;
}

void VIcebergTableWriter::finish_deferred_file_cleanup(Status outer_status) {
    // A successful inner close does not publish MERGE files; the sibling delete close still
    // decides whether these data objects must be removed or released to the transaction.
    if (!outer_status.ok()) {
        _cleanup_closed_files();
    } else {
        _closed_files.clear();
    }
    _defer_file_cleanup_until_outer_close = false;
}

void VIcebergTableWriter::_cleanup_closed_files() {
    for (const auto& [fs, path] : _closed_files) {
        Status delete_status = fs->delete_file(path);
        if (!delete_status.ok()) {
            LOG(WARNING) << fmt::format("Delete rolled Iceberg file {} failed, reason: {}", path,
                                        delete_status.to_string());
        }
    }
    _closed_files.clear();
}

std::string VIcebergTableWriter::_partition_value_to_human_string(size_t index,
                                                                  const std::any& value) {
    auto& partition = _iceberg_partition_columns[index];
    auto& transform = partition.partition_column_transform();
    auto type = transform.get_result_type();
    if (type->get_primitive_type() != TYPE_VARBINARY || !value.has_value()) {
        return transform.to_human_string(type, value);
    }
    const auto& bytes = std::any_cast<const std::string&>(value);
    if (_schema->find_type(partition.field().source_id())->type_id() == iceberg::TypeID::UUID) {
        if (bytes.size() != 16) {
            throw Exception(ErrorCode::INVALID_ARGUMENT, "UUID partition requires 16 bytes");
        }
        boost::uuids::uuid uuid;
        std::copy(bytes.begin(), bytes.end(), uuid.begin());
        return boost::uuids::to_string(uuid);
    }
    std::string encoded;
    base64_encode(bytes, &encoded);
    return encoded;
}

std::string VIcebergTableWriter::_partition_to_writer_key(const doris::iceberg::StructLike& data) {
    std::string key = _partition_to_path(data);
    // Iceberg paths encode both NULL and binary 0x9ee965 as "null". Keep their writers and
    // commit metadata separate without changing the standard, externally visible path.
    key.push_back('\0');
    for (size_t i = 0; i < _iceberg_partition_columns.size(); ++i) {
        // Static fields are constant for this writer; only dynamic fields can collide.
        key.push_back((_has_static_partition && _partition_column_is_static[i]) ||
                                      data.get(i).has_value()
                              ? '1'
                              : '0');
    }
    return key;
}

std::string VIcebergTableWriter::_partition_to_path(const doris::iceberg::StructLike& data) {
    std::stringstream ss;
    for (size_t i = 0; i < _iceberg_partition_columns.size(); i++) {
        auto& iceberg_partition_column = _iceberg_partition_columns[i];
        const std::string& col_name = iceberg_partition_column.field().name();

        std::string value_string;
        // In hybrid mode, check if this column is statically specified
        if (_has_static_partition && _partition_column_is_static[i]) {
            // Use static partition value
            value_string = _partition_column_static_path_values[i];
        } else {
            // Compute from data (dynamic partition)
            value_string = _partition_value_to_human_string(i, data.get(i));
        }

        if (i > 0) {
            ss << "/";
        }
        ss << _escape(col_name) << '=' << _escape(value_string);
    }

    return ss.str();
}

std::string VIcebergTableWriter::_escape(const std::string& path) {
    return IcebergPartitionPath::escape(path);
}

std::vector<std::string> VIcebergTableWriter::_partition_values(
        const doris::iceberg::StructLike& data) {
    std::vector<std::string> partition_values;
    partition_values.reserve(_iceberg_partition_columns.size());
    for (size_t i = 0; i < _iceberg_partition_columns.size(); i++) {
        auto& iceberg_partition_column = _iceberg_partition_columns[i];

        // In hybrid mode, check if this column is statically specified
        if (_has_static_partition && _partition_column_is_static[i]) {
            // Use static partition value
            partition_values.emplace_back(_partition_column_static_values[i]);
        } else {
            // Compute from data (dynamic partition)
            partition_values.emplace_back(
                    iceberg_partition_column.partition_column_transform().get_partition_value(
                            iceberg_partition_column.partition_column_transform().get_result_type(),
                            data.get(i)));
        }
    }

    return partition_values;
}

std::shared_ptr<IPartitionWriterBase> VIcebergTableWriter::_create_partition_writer(
        Block* transformed_block, int position, const std::string* file_name, int file_name_index) {
    auto& iceberg_table_sink = _t_sink.iceberg_table_sink;
    std::vector<std::string> partition_values;
    const std::string& output_path = iceberg_table_sink.output_path;
    std::string write_path;
    std::string original_write_path;
    std::string target_path;

    // Case 1: Full static partition - use pre-computed static partition path and values
    if (_is_full_static_partition) {
        partition_values = _static_partition_value_list;
        if (!_static_partition_path.empty()) {
            original_write_path = fmt::format("{}/{}", iceberg_table_sink.original_output_path,
                                              _static_partition_path);
            target_path = fmt::format("{}/{}", output_path, _static_partition_path);
            write_path = fmt::format("{}/{}", output_path, _static_partition_path);
        } else {
            original_write_path = iceberg_table_sink.original_output_path;
            target_path = output_path;
            write_path = output_path;
        }
    } else if (transformed_block != nullptr) {
        // Case 2: Dynamic partition or Hybrid mode (partial static + partial dynamic)
        // _partition_to_path and _partition_values already handle hybrid mode internally
        IcebergPartitionData partition_data = _get_partition_data(transformed_block, position);
        std::string partition_path = _partition_to_path(partition_data);
        partition_values = _partition_values(partition_data);
        original_write_path =
                fmt::format("{}/{}", iceberg_table_sink.original_output_path, partition_path);
        target_path = fmt::format("{}/{}", output_path, partition_path);
        write_path = fmt::format("{}/{}", output_path, partition_path);
    } else {
        // Case 3: Non-partitioned table
        original_write_path = iceberg_table_sink.original_output_path;
        target_path = output_path;
        write_path = output_path;
    }

    IPartitionWriterBase::WriteInfo write_info = {
            .write_path = std::move(write_path),
            .original_write_path = std::move(original_write_path),
            .target_path = std::move(target_path),
            .file_type = iceberg_table_sink.file_type,
            .broker_addresses = {}};
    if (iceberg_table_sink.__isset.broker_addresses) {
        write_info.broker_addresses.assign(iceberg_table_sink.broker_addresses.begin(),
                                           iceberg_table_sink.broker_addresses.end());
    }

    std::vector<std::string> column_names;
    column_names.reserve(_write_output_vexpr_ctxs.size());
    for (int i = 0; i < _schema->columns().size(); i++) {
        if (!_non_write_columns_indices.contains(i)) {
            column_names.emplace_back(_schema->columns()[i].field_name());
        }
    }

    auto create_writer_lambda =
            [this, partition_values, column_names, write_info](
                    const std::string* file_name,
                    int file_name_index) -> std::shared_ptr<VIcebergPartitionWriter> {
        auto& iceberg_table_sink = _t_sink.iceberg_table_sink;
        _write_file_count++;
        return std::make_shared<VIcebergPartitionWriter>(
                _t_sink, partition_values, _write_output_vexpr_ctxs, *_schema,
                &_t_sink.iceberg_table_sink.schema_json, column_names, write_info,
                (file_name == nullptr) ? _compute_file_name() : *file_name, file_name_index,
                iceberg_table_sink.file_format, iceberg_table_sink.compression_type,
                iceberg_table_sink.hadoop_config,
                [this](std::shared_ptr<io::FileSystem> fs, const std::string& path) {
                    _closed_files.emplace_back(std::move(fs), path);
                });
    };
    auto partition_write = create_writer_lambda(file_name, file_name_index);
    if (iceberg_table_sink.__isset.sort_info) {
        return std::make_shared<VIcebergSortWriter>(partition_write, iceberg_table_sink.sort_info,
                                                    _target_file_size_bytes, create_writer_lambda);
    }
    return partition_write;
}

IcebergPartitionData VIcebergTableWriter::_get_partition_data(Block* transformed_block,
                                                              int position) {
    DCHECK(!_iceberg_partition_columns.empty());
    std::vector<std::any> values;
    values.reserve(_iceberg_partition_columns.size());
    int column_idx = 0;
    for (auto& iceberg_partition_column : _iceberg_partition_columns) {
        if (_has_static_partition && _partition_column_is_static[column_idx]) {
            values.emplace_back();
        } else {
            const ColumnWithTypeAndName& partition_column =
                    transformed_block->get_by_position(column_idx);
            auto value = _get_iceberg_partition_value(
                    iceberg_partition_column.partition_column_transform()
                            .get_result_type()
                            ->get_primitive_type(),
                    partition_column, position);
            values.emplace_back(value);
        }
        ++column_idx;
    }
    return IcebergPartitionData(std::move(values));
}

std::any VIcebergTableWriter::_get_iceberg_partition_value(
        const PrimitiveType& type_desc, const ColumnWithTypeAndName& partition_column,
        int position) {
    //1) get the partition column ptr
    ColumnPtr col_ptr = partition_column.column->convert_to_full_column_if_const();
    CHECK(col_ptr);
    if (col_ptr->is_nullable()) {
        const auto* nullable_column = reinterpret_cast<const ColumnNullable*>(col_ptr.get());
        const auto* __restrict null_map_data = nullable_column->get_null_map_data().data();
        if (null_map_data[position]) {
            return {};
        }
        col_ptr = nullable_column->get_nested_column_ptr();
    }

    //2) get parition field data from paritionblock
    auto [item, size] = col_ptr->get_data_at(position);
    switch (type_desc) {
    case TYPE_BOOLEAN: {
        Field field = check_and_get_column<const ColumnUInt8>(*col_ptr)->operator[](position);
        return field.get<TYPE_BOOLEAN>();
    }
    case TYPE_TINYINT: {
        return *reinterpret_cast<const Int8*>(item);
    }
    case TYPE_SMALLINT: {
        return *reinterpret_cast<const Int16*>(item);
    }
    case TYPE_INT: {
        return *reinterpret_cast<const Int32*>(item);
    }
    case TYPE_BIGINT: {
        return *reinterpret_cast<const Int64*>(item);
    }
    case TYPE_FLOAT: {
        return *reinterpret_cast<const Float32*>(item);
    }
    case TYPE_DOUBLE: {
        return *reinterpret_cast<const Float64*>(item);
    }
    case TYPE_UUID:
        // Identity partition paths and commit metadata use canonical UUID text.
        return UUIDValue::to_string(assert_cast<const ColumnUUID&>(*col_ptr).get_data()[position]);
    case TYPE_VARBINARY:
    case TYPE_VARCHAR:
    case TYPE_CHAR:
    case TYPE_STRING: {
        return std::string(item, size);
    }
    case TYPE_DATE: {
        return binary_cast<int64_t, doris::VecDateTimeValue>(*(int64_t*)item);
    }
    case TYPE_DATETIME: {
        return binary_cast<int64_t, doris::VecDateTimeValue>(*(int64_t*)item);
    }
    case TYPE_DATEV2: {
        return binary_cast<uint32_t, DateV2Value<DateV2ValueType>>(*(int32_t*)item);
    }
    case TYPE_DATETIMEV2: {
        return binary_cast<uint64_t, DateV2Value<DateTimeV2ValueType>>(*(int64_t*)item);
    }
    case TYPE_TIMESTAMP_NS:
        return assert_cast<const ColumnTimeStampNs&>(*col_ptr).get_data()[position];
    case TYPE_TIMESTAMPTZ: {
        // Keep the UTC carrier typed through identity routing and FE commit serialization.
        return assert_cast<const ColumnTimeStampTz&>(*col_ptr).get_data()[position];
    }
    case TYPE_DECIMALV2: {
        return *(Decimal128V2*)(item);
    }
    case TYPE_DECIMAL32: {
        return *(Decimal32*)(item);
    }
    case TYPE_DECIMAL64: {
        return *(Decimal64*)(item);
    }
    case TYPE_DECIMAL128I: {
        return *(Decimal128V3*)(item);
    }
    case TYPE_DECIMAL256: {
        return *(Decimal256*)(item);
    }
    default: {
        throw doris::Exception(doris::ErrorCode::INTERNAL_ERROR,
                               "Unsupported type for partition {}", type_desc);
    }
    }
}

std::string VIcebergTableWriter::_compute_file_name() {
    boost::uuids::uuid uuid = boost::uuids::random_generator()();

    std::string uuid_str = boost::uuids::to_string(uuid);

    return fmt::format("{}_{}", print_id(_state->query_id()), uuid_str);
}

} // namespace doris
