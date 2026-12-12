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

#include "exec/sink/writer/deltalake/vdeltalake_cow_writer.h"

#include <gen_cpp/DataSinks_types.h>

#include <algorithm>

#include "core/block/materialize_block.h"
#include "core/column/column_const.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_factory.hpp"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/data_type_variant_v2.h"
#include "exec/sink/writer/deltalake/delta_write_validator.h"
#include "exec/sink/writer/deltalake/vdeltalake_partition_writer.h"
#include "exec/sink/writer/deltalake/vdeltalake_table_writer.h"
#include "format/format_common.h"
#include "format_v2/table/deltalake_reader.h"
#include "format_v2/table/schema_history_util.h"
#include "runtime/runtime_state.h"

namespace doris {
namespace {

using format::ColumnDefinition;
using schema::external::TFieldPtr;

// Build a full read projection from the physical write contract. Old nested fields can
// be missing, so read nullable and validate the visible rows against the write schema.
Status delta_rewrite_column(const TFieldPtr& ref, ColumnDefinition* column) {
    const auto* field = format::get_field_ptr(ref);
    if (!field || !field->__isset.type || !field->__isset.name) {
        return Status::InvalidArgument("Missing Delta rewrite field or type");
    }
    column->name = field->name;
    if (field->__isset.id && field->id >= 0) {
        column->identifier = Field::create_field<TYPE_INT>(field->id);
    }
    if (field->__isset.timestamp_is_adjusted_to_utc) {
        column->timestamp_is_adjusted_to_utc = field->timestamp_is_adjusted_to_utc;
    }
    column->is_optional = field->is_optional;
    auto nested = [&](const TFieldPtr& child, const char* name) -> Status {
        auto& node = column->children.emplace_back();
        RETURN_IF_ERROR(delta_rewrite_column(child, &node));
        if (name != nullptr) {
            node.name = name;
        }
        return Status::OK();
    };
    const auto& type = field->type;
    switch (type.type) {
    case TPrimitiveType::STRUCT: {
        DataTypes types;
        Strings names;
        for (const auto& child : field->nestedField.struct_field.fields) {
            RETURN_IF_ERROR(nested(child, nullptr));
            types.push_back(column->children.back().type);
            names.push_back(column->children.back().name);
        }
        if (types.empty()) {
            return Status::InvalidArgument("Empty Delta rewrite struct: {}", field->name);
        }
        column->type = make_nullable(std::make_shared<DataTypeStruct>(types, names));
        break;
    }
    case TPrimitiveType::ARRAY:
        RETURN_IF_ERROR(nested(field->nestedField.array_field.item_field, "element"));
        column->type = make_nullable(std::make_shared<DataTypeArray>(column->children[0].type));
        break;
    case TPrimitiveType::MAP:
        RETURN_IF_ERROR(nested(field->nestedField.map_field.key_field, "key"));
        RETURN_IF_ERROR(nested(field->nestedField.map_field.value_field, "value"));
        column->type = make_nullable(
                std::make_shared<DataTypeMap>(column->children[0].type, column->children[1].type));
        break;
    case TPrimitiveType::VARIANT:
        column->type = make_nullable(std::make_shared<DataTypeVariantV2>());
        break;
    default:
        column->type = DataTypeFactory::instance().create_data_type(
                thrift_to_type(type.type), true, type.__isset.precision ? type.precision : 0,
                type.__isset.scale ? type.scale : 0, type.__isset.len ? type.len : -1);
        break;
    }
    return Status::OK();
}

// The full-file reader and the open Parquet stream live only for this source.
// Closed files remain owned by the local DELETE writer until the final report.
class DeltaRewriteFile {
public:
    DeltaRewriteFile(VDeltaLakeCowWriter& owner, const TDeltaLakeDeleteTargetFile& source, bool cdc)
            : _owner(owner), _source(source), _cdc(cdc) {}

    Status run(std::shared_ptr<DeletionVector> positions, int64_t expected_rows) {
        format::SplitReadOptions options;
        RETURN_IF_ERROR(_projection(&options));
        const auto& params = _owner.params;
        TDeltaLakeFileDesc delta;
        if (_source.__isset.schema_id) {
            if (!format::can_map_by_history_schema(&params, _source.schema_id)) {
                return Status::InvalidArgument("Missing Delta rewrite schema {}",
                                               _source.schema_id);
            }
            delta.__set_schema_id(_source.schema_id);
        } else if (_owner.sink.column_mapping_mode != TDeltaLakeColumnMappingMode::NONE) {
            return Status::InvalidArgument("Mapped Delta rewrite has no source schema");
        }
        TTableFormatFileDesc descriptor;
        descriptor.__set_table_format_type("deltalake");
        descriptor.__set_deltalake_params(delta);
        auto& range = options.current_range;
        range.__set_path(_source.physical_file_path);
        range.__set_start_offset(0);
        range.__set_size(_source.file_size);
        range.__set_file_size(_source.file_size);
        range.__set_format_type(TFileFormatType::FORMAT_PARQUET);
        range.__set_table_format_params(descriptor);
        ShardedKVCache cache {1};
        options.cache = &cache;
        format::deltalake::DeltaReader reader;
        RETURN_IF_ERROR(reader.init({.projected_columns = _columns,
                                     .conjuncts = {},
                                     .format = format::FileFormat::PARQUET,
                                     .scan_params = &_owner.params,
                                     .io_ctx = _owner.io_ctx,
                                     .runtime_state = _owner.state,
                                     .scanner_profile = _owner.profile}));
        reader.set_batch_size(_owner.state->batch_size());
        auto status =
                reader.prepare_rewrite(options, std::move(positions), _cdc, std::move(_tracking));
        if (status.ok()) {
            status = _copy(reader);
        }
        auto closed = reader.close();
        RETURN_IF_ERROR(status);
        RETURN_IF_ERROR(closed);
        RETURN_IF_ERROR(_finish());
        if (_rows != expected_rows) {
            return Status::DataQualityError("Delta rewrite of {} produced {} rows, expected {}",
                                            _source.original_file_path, _rows, expected_rows);
        }
        return Status::OK();
    }

private:
    void _append_hidden(const std::string& name, TPrimitiveType::type type) {
        auto field = std::make_shared<schema::external::TField>();
        field->__set_name(name);
        field->__set_is_optional(true);
        // Hidden fields are addressed by physical name in all mapping modes. The
        // Parquet writer uses -1 to omit the field ID.
        field->__set_id(-1);
        TColumnType column;
        column.__set_type(type);
        field->__set_type(column);
        _schema.root_field.fields.emplace_back().__set_field_ptr(field);
    }

    Status _projection(format::SplitReadOptions* options) {
        const auto& sink = _owner.sink;
        const auto& fields = sink.cow_write_schema.root_field.fields;
        const auto& indices = sink.partition_column_indices;
        if (indices.size() != _source.partition_values.size() ||
            indices.size() != _source.partition_null_mask.size() ||
            indices.size() != sink.partition_column_physical_names.size()) {
            return Status::InvalidArgument("Delta rewrite partition arity mismatch");
        }
        std::vector<int> partitions(fields.size(), -1);
        for (int i = 0; i < indices.size(); ++i) {
            const auto index = indices[i];
            if (index < 0 || index >= fields.size() || partitions[index] != -1 ||
                !fields[index].field_ptr ||
                fields[index].field_ptr->name != sink.partition_column_physical_names[i]) {
                return Status::InvalidArgument("Invalid Delta rewrite partition index {}", index);
            }
            partitions[index] = i;
            _key.push_back(_source.partition_null_mask[i]
                                   ? std::nullopt
                                   : std::make_optional(_source.partition_values[i]));
        }
        for (size_t i = 0; i < fields.size(); ++i) {
            const int partition = partitions[i];
            if (partition >= 0 && !sink.materialize_partition_columns) {
                continue;
            }
            auto& column = _columns.emplace_back();
            RETURN_IF_ERROR(delta_rewrite_column(fields[i], &column));
            if (partition >= 0) {
                column.is_partition_key = true;
                RETURN_IF_ERROR(VDeltaLakeTableWriter::partition_constant(
                        _owner.state, column.type, *fields[i].field_ptr, _key[partition],
                        &options->partition_values[column.name]));
            }
            _schema.root_field.fields.push_back(fields[i]);
        }
        if (_columns.empty()) {
            return Status::InvalidArgument("Delta rewrite has no physical columns");
        }
        if (_cdc) {
            _append_hidden("_change_type", TPrimitiveType::STRING);
        } else if (sink.__isset.materialized_row_id_column_name) {
            if (!_source.__isset.base_row_id || !_source.__isset.default_row_commit_version ||
                _source.base_row_id < 0 || _source.default_row_commit_version < 0) {
                return Status::DataQualityError("Missing Delta row identity for {}",
                                                _source.original_file_path);
            }
            _tracking.emplace(format::deltalake::DeltaReader::RowTracking {
                    sink.materialized_row_id_column_name,
                    sink.materialized_row_commit_version_column_name, _source.base_row_id,
                    _source.default_row_commit_version});
            _append_hidden(_tracking->id_name, TPrimitiveType::BIGINT);
            _append_hidden(_tracking->version_name, TPrimitiveType::BIGINT);
        }
        _schema.root_field.__isset.fields = true;
        _schema.__isset.root_field = true;
        return Status::OK();
    }

    Status _copy(format::deltalake::DeltaReader& reader) {
        bool eof = false;
        while (!eof) {
            RETURN_IF_CANCELLED(_owner.state);
            Block block;
            for (const auto& column : _columns) {
                block.insert({column.type->create_column(), column.type, column.name});
            }
            RETURN_IF_ERROR(reader.get_block(&block, &eof));
            if (block.rows() == 0) {
                continue;
            }
            if (_cdc) {
                auto change = ColumnString::create();
                change->insert_data("delete", 6);
                block.insert({ColumnConst::create(std::move(change), block.rows()),
                              std::make_shared<DataTypeString>(), "_change_type"});
            }
            materialize_block_inplace(block);
            RETURN_IF_ERROR(deltalake::validate_write_block(_schema, block));
            if (_writer && _writer->should_roll(_owner.sink.target_file_size_bytes)) {
                RETURN_IF_ERROR(_finish());
            }
            if (!_writer) {
                _writer = std::make_unique<VDeltaLakePartitionWriter>();
                // These blocks are already projected. DeltaArrowBlockConvertor binds the
                // physical schema directly and must never evaluate the DELETE locator expressions.
                RETURN_IF_ERROR(_writer->open(_owner.state, _owner.sink, _schema, _no_exprs,
                                              VDeltaLakeTableWriter::relative_path(
                                                      _owner.state, _owner.sink, _key, _cdc)));
            }
            RETURN_IF_ERROR(_writer->write(block));
        }
        return Status::OK();
    }

    Status _finish() {
        if (!_writer) {
            return Status::OK();
        }
        TDeltaLakeCommitData report;
        report.__set_entry_type(_cdc ? TDeltaLakeCommitEntryType::ADD_CDC_FILE
                                     : TDeltaLakeCommitEntryType::ADD_DATA_FILE);
        report.__set_referenced_data_file_path(_source.original_file_path);
        report.__set_partition_values(_source.partition_values);
        report.__set_partition_null_mask(_source.partition_null_mask);
        int64_t stats_ns = 0;
        RETURN_IF_ERROR(
                _writer->finish(&report, !_cdc && _owner.sink.collect_column_stats, &stats_ns));
        _rows += report.row_count;
        _owner.reports.emplace_back(std::move(report));
        _writer->transfer_cleanup(_owner.cleanups);
        _writer.reset();
        return Status::OK();
    }

    VDeltaLakeCowWriter& _owner;
    const TDeltaLakeDeleteTargetFile& _source;
    const bool _cdc;
    std::optional<format::deltalake::DeltaReader::RowTracking> _tracking;
    VDeltaLakeTableWriter::Key _key;
    schema::external::TSchema _schema;
    std::vector<ColumnDefinition> _columns;
    const VExprContextSPtrs _no_exprs;
    std::unique_ptr<VDeltaLakePartitionWriter> _writer;
    int64_t _rows = 0;
};

} // namespace

Status VDeltaLakeCowWriter::rewrite(const TDeltaLakeDeleteTargetFile& source,
                                    std::shared_ptr<DeletionVector> positions,
                                    int64_t expected_rows, bool cdc) {
    return DeltaRewriteFile(*this, source, cdc).run(std::move(positions), expected_rows);
}

} // namespace doris
