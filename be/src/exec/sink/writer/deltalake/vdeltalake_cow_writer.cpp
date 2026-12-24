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
#include <string_view>

#include "core/block/materialize_block.h"
#include "core/column/column_const.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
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

// The reader and at most two independently rolling streams live only for this source.
// Closed files remain owned by the local DELETE writer until the final report.
class DeltaRewriteFile {
public:
    DeltaRewriteFile(VDeltaLakeCowWriter& owner, const TDeltaLakeDeleteTargetFile& source,
                     const VDeltaLakeCowWriter::Rows& rows)
            : _owner(owner), _source(source), _rows(rows) {}

    Status run() {
        format::SplitReadOptions options;
        RETURN_IF_ERROR(_projection(&options));
        TDeltaLakeFileDesc delta;
        if (_source.__isset.schema_id) {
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
        const auto events = _rows.changes ? static_cast<int64_t>(_rows.changes->cardinality()) : 0;
        const bool mixed = events > 0 && !_rows.preimages.isEmpty() &&
                           _rows.preimages.cardinality() != static_cast<uint64_t>(events);
        const bool only_events = _rows.survivors == 0;
        const bool split = !only_events && events > 0;
        const auto& mask = only_events ? _rows.changes : _rows.excluded;
        auto status = reader.prepare_rewrite(options, mask, only_events, std::move(_tracking),
                                             split || mixed);
        if (status.ok()) {
            status = _copy(reader, mixed, split);
        }
        auto closed = reader.close();
        RETURN_IF_ERROR(status);
        RETURN_IF_ERROR(closed);
        RETURN_IF_ERROR(_finish(_data));
        RETURN_IF_ERROR(_finish(_events));
        if (_data.rows != _rows.survivors || _events.rows != events) {
            return Status::DataQualityError(
                    "Delta rewrite of {} produced {} survivors and {} events, expected {} and {}",
                    _source.original_file_path, _data.rows, _events.rows, _rows.survivors, events);
        }
        return Status::OK();
    }

private:
    struct Output {
        explicit Output(bool is_cdc) : cdc(is_cdc) {}

        const bool cdc;
        schema::external::TSchema schema;
        std::unique_ptr<VDeltaLakePartitionWriter> writer;
        int64_t rows = 0;
        int64_t file_updates = 0;
    };

    Status _projection(format::SplitReadOptions* options) {
        const auto& sink = _owner.sink;
        auto& schema = _rows.survivors > 0 ? _data.schema : _events.schema;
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
            schema.root_field.fields.push_back(fields[i]);
        }
        if (_columns.empty()) {
            return Status::InvalidArgument("Delta rewrite has no physical columns");
        }
        schema.root_field.__isset.fields = true;
        schema.__isset.root_field = true;
        if (_rows.changes) {
            if (_rows.survivors > 0) {
                _events.schema = _data.schema;
            }
            VDeltaLakeTableWriter::append_hidden(_events.schema, "_change_type",
                                                 TPrimitiveType::STRING);
        }
        if (_rows.survivors > 0 && sink.__isset.materialized_row_id_column_name) {
            if (!_source.__isset.base_row_id || !_source.__isset.default_row_commit_version ||
                _source.base_row_id < 0 || _source.default_row_commit_version < 0) {
                return Status::DataQualityError("Missing Delta row identity for {}",
                                                _source.original_file_path);
            }
            _tracking.emplace(format::deltalake::DeltaReader::RowTracking {
                    sink.materialized_row_id_column_name,
                    sink.materialized_row_commit_version_column_name, _source.base_row_id,
                    _source.default_row_commit_version});
            VDeltaLakeTableWriter::append_hidden(_data.schema, _tracking->id_name,
                                                 TPrimitiveType::BIGINT);
            VDeltaLakeTableWriter::append_hidden(_data.schema, _tracking->version_name,
                                                 TPrimitiveType::BIGINT);
        }
        return Status::OK();
    }

    void _append_change_type(Block& block, bool mixed) {
        auto changes = ColumnString::create();
        ColumnPtr column;
        if (mixed) {
            const auto offset = block.columns() - 1;
            const auto& positions =
                    assert_cast<const ColumnInt64&>(*block.get_by_position(offset).column);
            DORIS_CHECK(positions.size() == block.rows());
            changes->reserve(block.rows());
            for (auto pos : positions.get_data()) {
                const bool update = _rows.preimages.contains(static_cast<uint64_t>(pos));
                _events.file_updates += update;
                std::string_view type = update ? "update_preimage" : "delete";
                changes->insert_data(type.data(), type.size());
            }
            block.erase_tail(offset);
            column = std::move(changes);
        } else {
            // A single event type needs no per-row classification.
            const bool update = !_rows.preimages.isEmpty();
            _events.file_updates += update ? block.rows() : 0;
            std::string_view type = update ? "update_preimage" : "delete";
            changes->insert_data(type.data(), type.size());
            column = ColumnConst::create(std::move(changes), block.rows());
        }
        block.insert({std::move(column), std::make_shared<DataTypeString>(), "_change_type"});
    }

    Status _copy(format::deltalake::DeltaReader& reader, bool mixed, bool split) {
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
            if (split) {
                RETURN_IF_ERROR(_split(block, mixed));
            } else {
                RETURN_IF_ERROR(_write(_rows.changes ? _events : _data, block, mixed));
            }
        }
        return Status::OK();
    }

    Status _split(Block& block, bool mixed) {
        // The reader already excluded the old DV. The extra file position comes before
        // any tracking columns. Only the surviving data rows retain those tracking columns.
        const size_t pos = _columns.size();
        const auto& offsets = assert_cast<const ColumnInt64&>(*block.get_by_position(pos).column);
        const size_t rows = block.rows();
        DORIS_CHECK(offsets.size() == rows);
        IColumn::Filter selected(rows);
        size_t events = 0;
        for (size_t i = 0; i < rows; ++i) {
            selected[i] = _rows.changes->contains(static_cast<uint64_t>(offsets.get_element(i)));
            events += selected[i];
        }
        if (events > 0) {
            Block before = block;
            before.erase_tail(pos + (mixed ? 1 : 0));
            if (events < rows) {
                Block::filter_block_internal(&before, selected);
            }
            RETURN_IF_ERROR(_write(_events, before, mixed));
        }
        if (events < rows) {
            block.erase(pos);
            if (events > 0) {
                for (auto& flag : selected) {
                    flag = !flag;
                }
                Block::filter_block_internal(&block, selected);
            }
            RETURN_IF_ERROR(_write(_data, block, false));
        }
        return Status::OK();
    }

    Status _write(Output& out, Block& block, bool mixed) {
        if (out.writer && out.writer->should_roll(_owner.sink.target_file_size_bytes)) {
            RETURN_IF_ERROR(_finish(out));
        }
        if (out.cdc) {
            _append_change_type(block, mixed);
        }
        materialize_block_inplace(block);
        RETURN_IF_ERROR(deltalake::validate_write_block(out.schema, block));
        if (!out.writer) {
            out.writer = std::make_unique<VDeltaLakePartitionWriter>();
            // The block is already projected. Never evaluate the DELETE locator expressions.
            RETURN_IF_ERROR(out.writer->open(_owner.state, _owner.sink, out.schema, _no_exprs,
                                             VDeltaLakeTableWriter::relative_path(
                                                     _owner.state, _owner.sink, _key, out.cdc)));
        }
        return out.writer->write(block);
    }

    Status _finish(Output& out) {
        if (!out.writer) {
            return Status::OK();
        }
        TDeltaLakeCommitData report;
        report.__set_entry_type(out.cdc ? TDeltaLakeCommitEntryType::ADD_CDC_FILE
                                        : TDeltaLakeCommitEntryType::ADD_DATA_FILE);
        report.__set_referenced_data_file_path(_source.original_file_path);
        report.__set_partition_values(_source.partition_values);
        report.__set_partition_null_mask(_source.partition_null_mask);
        int64_t stats_ns = 0;
        RETURN_IF_ERROR(out.writer->finish(&report, !out.cdc && _owner.sink.collect_column_stats,
                                           &stats_ns));
        if (out.cdc && _owner.sink.write_mode != TDeltaLakeWriteMode::DELETE_COW) {
            report.__set_updated_rows(out.file_updates);
            out.file_updates = 0;
        }
        out.rows += report.row_count;
        _owner.reports.emplace_back(std::move(report));
        out.writer->transfer_cleanup(_owner.cleanups);
        out.writer.reset();
        return Status::OK();
    }

    VDeltaLakeCowWriter& _owner;
    const TDeltaLakeDeleteTargetFile& _source;
    const VDeltaLakeCowWriter::Rows& _rows;
    std::optional<format::deltalake::DeltaReader::RowTracking> _tracking;
    VDeltaLakeTableWriter::Key _key;
    std::vector<ColumnDefinition> _columns;
    const VExprContextSPtrs _no_exprs;
    Output _data {false};
    Output _events {true};
};

} // namespace

Status VDeltaLakeCowWriter::rewrite(const TDeltaLakeDeleteTargetFile& source, const Rows& rows) {
    return DeltaRewriteFile(*this, source, rows).run();
}

} // namespace doris
