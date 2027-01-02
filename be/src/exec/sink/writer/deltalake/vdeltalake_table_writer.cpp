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

#include "exec/sink/writer/deltalake/vdeltalake_table_writer.h"

#include <arrow/vendored/double-conversion/double-to-string.h>

#include <algorithm>
#include <atomic>
#include <string_view>
#include <type_traits>

#include "common/config.h"
#include "common/exception.h"
#include "core/block/block.h"
#include "core/block/materialize_block.h"
#include "core/column/column_const.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_nullable.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type/data_type_timestamptz.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/value/timestamptz_value.h"
#include "exec/sink/writer/deltalake/delta_write_validator.h"
#include "exec/sink/writer/deltalake/vdeltalake_partition_writer.h"
#include "exec/sink/writer/vhive_utils.h"
#include "exprs/function/cast/cast_parameters.h"
#include "runtime/runtime_state.h"
#include "util/uid_util.h"
#include "util/utf8_check.h"
#include "util/uuid_generator.h"

namespace doris {
namespace {
using schema::external::TField;

// The fragment's parallel sink drivers share the query and instance IDs.
std::atomic<uint64_t> next_file_sequence {0};

Status static_value(const std::string& text, const DataTypePtr& type, const TField& field,
                    const cctz::time_zone& zone, IColumn& output) {
    const auto primitive = type->get_primitive_type();
    if (is_string_type(primitive) || primitive == TYPE_VARBINARY) {
        output.insert_data(text.data(), text.size());
        return Status::OK();
    }
    StringRef input(text.data(), text.size());
    if (primitive == TYPE_TIMESTAMPTZ) {
        TimestampTzValue instant;
        CastParameters params {.is_strict = true};
        if (!instant.from_string(input, &zone, params, 6)) {
            return Status::DataQualityError("Invalid Delta timestamp partition '{}' for {}", text,
                                            field.name);
        }
        assert_cast<ColumnTimeStampTz&>(output).insert_value(instant);
        return Status::OK();
    }
    auto options = DataTypeSerDe::get_default_format_options();
    options.timezone = &zone;
    return type->get_serde()->from_string_strict_mode(input, output, options);
}

// Ordinary INSERT leaves write_mode unset. OPTIMIZE sets APPEND explicitly, even for
// unclustered tables without row tracking.
bool is_optimize_sink(const TDeltaLakeTableSink& sink) {
    return sink.__isset.write_mode && sink.write_mode == TDeltaLakeWriteMode::APPEND;
}

Status normalize_partition_column(ColumnWithTypeAndName& column, const TField& field,
                                  const std::string* literal, bool static_null,
                                  const cctz::time_zone& zone) {
    size_t rows = column.column->size();
    auto type = remove_nullable(column.type);
    // New empty text/binary partition input denotes NULL, including materialized columns.
    const bool empty_is_null = is_string_type(type->get_primitive_type()) ||
                               type->get_primitive_type() == TYPE_VARBINARY;
    if (literal != nullptr || static_null) {
        bool is_null = static_null || (empty_is_null && literal->empty());
        // Preserve the instant supplied by a static offset, including the second occurrence of a
        // repeated local hour. Re-encoding it as a DATETIMEV2 wall time would lose the offset.
        if (type->get_primitive_type() == TYPE_DATETIMEV2 && field.timestamp_is_adjusted_to_utc) {
            type = std::make_shared<DataTypeTimeStampTz>(6);
        }
        auto value = type->create_column();
        if (is_null) {
            value->insert_default();
        } else {
            RETURN_IF_ERROR(static_value(*literal, type, field, zone, *value));
        }
        ColumnPtr constant = std::move(value);
        bool nullable = is_null || column.type->is_nullable();
        column.type = type;
        if (nullable) {
            constant = make_nullable(constant, is_null);
            column.type = make_nullable(type);
        }
        column.column = ColumnConst::create(constant, rows)->convert_to_full_column_if_const();
    } else if (empty_is_null) {
        // Avoid copying the string payload. Exchange just the null map when this block contains "".
        // _write materializes Const columns before normalization. Decode nullable storage once per block.
        const auto* nullable = check_and_get_column<ColumnNullable>(column.column.get());
        ColumnPtr nested = nullable ? nullable->get_nested_column_ptr() : column.column;
        const auto* previous_nulls = nullable ? nullable->get_null_map_data().data() : nullptr;
        auto nulls = ColumnUInt8::create();
        auto& mask = nulls->get_data();
        mask.resize(rows);
        bool changed = false;
        for (size_t row = 0; row < rows; ++row) {
            const bool was_null = previous_nulls != nullptr && previous_nulls[row];
            const bool empty = !was_null && nested->get_data_at(row).size == 0;
            mask[row] = was_null || empty;
            changed |= empty;
        }
        if (changed) {
            column.column = ColumnNullable::create(nested, std::move(nulls));
            column.type = make_nullable(type);
        }
    }
    return Status::OK();
}

template <typename T>
std::string floating_partition(T value) {
    using Converter = arrow_vendored::double_conversion::DoubleToStringConverter;
    // Java uses ordinary notation for [1e-3, 1e7), and includes a fractional digit even for
    // integral floats. Keep the sign of zero and select shortest conversion at the source width.
    static const Converter converter(
            Converter::EMIT_TRAILING_DECIMAL_POINT | Converter::EMIT_TRAILING_ZERO_AFTER_POINT |
                    Converter::EMIT_TRAILING_DECIMAL_POINT_IN_EXPONENTIAL |
                    Converter::EMIT_TRAILING_ZERO_AFTER_POINT_IN_EXPONENTIAL,
            "Infinity", "NaN", 'E', -3, 7, 0, 0);
    char text[64];
    arrow_vendored::double_conversion::StringBuilder builder(text, sizeof(text));
    [[maybe_unused]] bool formatted;
    if constexpr (std::is_same_v<T, float>) {
        formatted = converter.ToShortestSingle(value, &builder);
    } else {
        formatted = converter.ToShortest(value, &builder);
    }
    DCHECK(formatted);
    return builder.Finalize();
}

std::string decimal_partition(std::string plain) {
    // BigDecimal.toString uses scientific notation below adjusted exponent -6. The plain
    // representation from Doris retains the scale, including the trailing zeros of the significand.
    const std::string_view magnitude = std::string_view(plain).substr(plain.front() == '-' ? 1 : 0);
    if (!magnitude.starts_with("0.000000") || magnitude.size() == 8) {
        return plain;
    }
    auto digit = magnitude.find_first_not_of('0', 2);
    if (digit == std::string_view::npos) {
        return fmt::format("0E-{}", magnitude.size() - 2);
    }
    auto coefficient = std::string(magnitude.substr(digit));
    if (coefficient.size() > 1) {
        coefficient.insert(1, ".");
    }
    return fmt::format("{}{}E-{}", plain.front() == '-' ? "-" : "", coefficient, digit - 1);
}

Result<std::optional<std::string>> partition_text(const ColumnWithTypeAndName& item, size_t row,
                                                  const TField& field,
                                                  const cctz::time_zone& zone) {
    if (item.column->is_null_at(row)) {
        return std::optional<std::string> {};
    }
    const auto type = remove_nullable(item.type);
    const IColumn& column =
            item.column->is_nullable()
                    ? assert_cast<const ColumnNullable&>(*item.column).get_nested_column()
                    : *item.column;
    std::string text;
    switch (type->get_primitive_type()) {
    case TYPE_BOOLEAN:
        text = column.get_bool(row) ? "true" : "false";
        break;
    case TYPE_FLOAT:
        text = floating_partition(assert_cast<const ColumnFloat32&>(column).get_element(row));
        break;
    case TYPE_DOUBLE:
        text = floating_partition(assert_cast<const ColumnFloat64&>(column).get_element(row));
        break;
    case TYPE_DATETIMEV2: {
        const auto& dt = assert_cast<const ColumnDateTimeV2&>(column).get_element(row);
        if (!field.timestamp_is_adjusted_to_utc) {
            text = dt.to_string(6);
            break;
        }
        TimestampTzValue instant;
        if (!instant.from_datetime(dt, zone, 6, 6)) {
            return ResultError(Status::DataQualityError(
                    "Delta timestamp partition out of range: {}", field.name));
        }
        text = instant.utc_dt().to_string(6);
        text[10] = 'T';
        text += 'Z';
        break;
    }
    case TYPE_TIMESTAMPTZ:
        text = assert_cast<const ColumnTimeStampTz&>(column).get_element(row).utc_dt().to_string(6);
        text[10] = 'T';
        text += 'Z';
        break;
    case TYPE_VARBINARY:
    case TYPE_STRING:
    case TYPE_VARCHAR:
    case TYPE_CHAR: {
        auto bytes = column.get_data_at(row);
        // Thrift strings use UTF-8: 0xFF would otherwise become U+FFFD in FE partition keys.
        if (!validate_utf8(bytes.data, bytes.size)) {
            return ResultError(Status::DataQualityError(
                    "Delta {} partition {} cannot be represented as UTF-8",
                    type->get_primitive_type() == TYPE_VARBINARY ? "binary" : "string",
                    field.name));
        }
        text = bytes.to_string();
        break;
    }
    case TYPE_TINYINT:
    case TYPE_SMALLINT:
    case TYPE_INT:
    case TYPE_BIGINT:
    case TYPE_DATE:
    case TYPE_DATEV2:
        text = type->to_string(column, row, DataTypeSerDe::get_default_format_options());
        break;
    case TYPE_DECIMAL32:
    case TYPE_DECIMAL64:
    case TYPE_DECIMAL128I:
        text = decimal_partition(
                type->to_string(column, row, DataTypeSerDe::get_default_format_options()));
        break;
    default:
        return ResultError(
                Status::NotSupported("Unsupported Delta partition type {}", type->get_name()));
    }
    return std::optional<std::string>(std::move(text));
}

std::string_view codec_name(TFileCompressType::type compression) {
    switch (compression) {
    case TFileCompressType::PLAIN:
        return "";
    case TFileCompressType::SNAPPYBLOCK:
        return ".snappy";
    case TFileCompressType::ZSTD:
        return ".zstd";
    case TFileCompressType::GZ:
        return ".gz";
    case TFileCompressType::LZ4BLOCK:
        return ".lz4";
    default:
        return ""; // ParquetBuildHelper rejects unsupported codecs before file creation.
    }
}
} // namespace

struct VDeltaLakeTableWriter::Partition {
    VDeltaLakePartitionWriter data;
    std::unique_ptr<VDeltaLakePartitionWriter> cdc;
    int64_t updates = 0;
};

VDeltaLakeTableWriter::VDeltaLakeTableWriter(const TDataSink& sink, const VExprContextSPtrs& exprs)
        : VDeltaLakeWriter(exprs),
          _spec(std::make_shared<const TDeltaLakeTableSink>(sink.deltalake_table_sink)),
          _sink(*_spec),
          _input_schema(_sink.write_schema) {}

VDeltaLakeTableWriter::VDeltaLakeTableWriter(std::shared_ptr<const TDeltaLakeTableSink> sink,
                                             const VExprContextSPtrs& exprs, ImageOutput output)
        : VDeltaLakeWriter(exprs),
          _spec(std::move(sink)),
          _sink(*_spec),
          _input_schema(_sink.cow_write_schema),
          _images(output) {}

VDeltaLakeTableWriter::~VDeltaLakeTableWriter() = default;

void VDeltaLakeTableWriter::append_hidden(schema::external::TSchema& schema,
                                          const std::string& name, TPrimitiveType::type type) {
    auto field = std::make_shared<TField>();
    field->__set_name(name);
    field->__set_is_optional(true);
    // Hidden fields are addressed by physical name in all mapping modes. The
    // Parquet writer uses -1 to omit the field ID.
    field->__set_id(-1);
    TColumnType column;
    column.__set_type(type);
    field->__set_type(column);
    schema.root_field.fields.emplace_back().__set_field_ptr(field);
}

// IcebergCompatV3 adds two physical fields to the file schema. They are supplied by the
// rewrite or row locator, never by the SQL target list. Older plans only declare their names.
size_t VDeltaLakeTableWriter::data_field_count(const TDeltaLakeTableSink& sink) {
    const auto& schema = sink.__isset.cow_write_schema ? sink.cow_write_schema : sink.write_schema;
    const auto& fields = schema.root_field.fields;
    const size_t size = fields.size();
    if (!sink.__isset.materialized_row_id_column_name ||
        !sink.__isset.materialized_row_commit_version_column_name || size < 2) {
        return size;
    }
    const auto& id = fields[size - 2].field_ptr;
    const auto& version = fields[size - 1].field_ptr;
    if (id && version && id->name == sink.materialized_row_id_column_name &&
        version->name == sink.materialized_row_commit_version_column_name && id->id == 2147483540 &&
        version->id == 2147483539 && id->type.type == TPrimitiveType::BIGINT &&
        version->type.type == TPrimitiveType::BIGINT) {
        return size - 2;
    }
    return size;
}

void VDeltaLakeTableWriter::append_tracking(schema::external::TSchema& output,
                                            const TDeltaLakeTableSink& sink, bool include_version) {
    const auto& schema = sink.__isset.cow_write_schema ? sink.cow_write_schema : sink.write_schema;
    const auto& fields = schema.root_field.fields;
    const size_t count = data_field_count(sink);
    if (count < fields.size()) {
        output.root_field.fields.push_back(fields[count]);
        if (include_version) {
            output.root_field.fields.push_back(fields[count + 1]);
        }
        return;
    }
    append_hidden(output, sink.materialized_row_id_column_name, TPrimitiveType::BIGINT);
    if (include_version) {
        append_hidden(output, sink.materialized_row_commit_version_column_name,
                      TPrimitiveType::BIGINT);
    }
}

Status VDeltaLakeTableWriter::_init_rewrite_options(size_t field_count, size_t* expected_extra) {
    // A DELETE also has two output expressions. Matching the arity of a two-column
    // destination does not make the operation and row ID a valid append payload.
    if (!_images && _sink.__isset.write_mode && _sink.write_mode != TDeltaLakeWriteMode::APPEND) {
        return Status::InvalidArgument("Delta Lake append writer cannot handle write mode {}",
                                       static_cast<int>(_sink.write_mode));
    }
    if (!_images && (_sink.__isset.materialized_row_id_column_name !=
                     _sink.__isset.materialized_row_commit_version_column_name)) {
        return Status::InvalidArgument(
                "Delta Lake rewrite row tracking requires both materialized tracking column names");
    }
    _rewrite_row_tracking = !_images && _sink.__isset.materialized_row_id_column_name &&
                            _sink.__isset.materialized_row_commit_version_column_name;
    if (_rewrite_row_tracking && (_sink.materialized_row_id_column_name.empty() ||
                                  _sink.materialized_row_commit_version_column_name.empty())) {
        return Status::InvalidArgument("Empty Delta materialized row tracking column name");
    }
    *expected_extra = _images ? 2 : (_rewrite_row_tracking ? 2 : 0);
    if (_sink.output_path.empty() || _sink.original_output_path.empty() ||
        !_sink.__isset.file_type || field_count == 0 ||
        field_count + *expected_extra != _exprs.size()) {
        return Status::InvalidArgument(
                "Invalid Delta Lake sink output path, file type or write schema");
    }
    return Status::OK();
}

Status VDeltaLakeTableWriter::_open(RuntimeProfile* profile) {
    _input_schema.root_field.fields.resize(data_field_count(_sink));
    const auto& fields = _input_schema.root_field.fields;
    size_t expected_extra = 0;
    RETURN_IF_ERROR(_init_rewrite_options(fields.size(), &expected_extra));
    const auto& indices = _sink.partition_column_indices;
    if (indices.size() != _sink.partition_column_logical_names.size() ||
        indices.size() != _sink.partition_column_physical_names.size()) {
        return Status::InvalidArgument("Inconsistent Delta Lake partition columns");
    }
    for (size_t i = 0; i < indices.size(); ++i) {
        const auto index = indices[i];
        if (index < 0 || index >= fields.size() || !_partition_indices.insert(index).second ||
            !fields[index].field_ptr ||
            fields[index].field_ptr->name != _sink.partition_column_physical_names[i]) {
            return Status::InvalidArgument("Invalid Delta Lake partition column at index {}",
                                           index);
        }
    }
    auto known_partition = [&](const std::string& name) {
        return std::ranges::find(_sink.partition_column_logical_names, name) !=
               _sink.partition_column_logical_names.end();
    };
    for (const auto& [name, value] : _sink.static_partition_values) {
        if (!known_partition(name)) {
            return Status::InvalidArgument("Unknown static Delta partition column {}", name);
        }
    }
    for (const auto& name : _sink.static_partition_null_keys) {
        if (!known_partition(name)) {
            return Status::InvalidArgument("Unknown static NULL Delta partition column {}", name);
        }
    }
    _file_schema = _input_schema;
    auto& projected = _file_schema.root_field.fields;
    projected.clear();
    for (size_t i = 0; i < fields.size(); ++i) {
        if (!_partition_indices.contains(i) || _sink.materialize_partition_columns) {
            projected.push_back(fields[i]);
            if (!_images) {
                _file_exprs.push_back(_exprs[i]);
            }
        }
    }
    if (projected.empty()) {
        return Status::InvalidArgument("Delta Lake file schema must contain a data column");
    }
    if (_images) {
        if (_sink.change_data_feed_enabled) {
            _cdc_schema = _file_schema;
            append_hidden(_cdc_schema, "_change_type", TPrimitiveType::STRING);
        }
        if (_sink.__isset.materialized_row_id_column_name) {
            // The update gets the commit version ultimately assigned by Kernel, even on
            // a disjoint retry. Only materialize its stable ID, never the old version.
            append_tracking(_file_schema, _sink, false);
        }
    } else if (_rewrite_row_tracking) {
        // Distributed OPTIMIZE (dataChange=false) preserves both the stable row ID and
        // the original row commit version of every surviving row in hidden physical columns.
        append_tracking(_file_schema, _sink, true);
        _file_exprs.push_back(_exprs[fields.size()]);
        _file_exprs.push_back(_exprs[fields.size() + 1]);
    }
    _target_size = _sink.__isset.target_file_size_bytes ? _sink.target_file_size_bytes : 128L << 20;
    if (_target_size <= 0) {
        return Status::InvalidArgument("Delta target file size must be positive");
    }
    _rows = ADD_COUNTER(profile, "WrittenRows", TUnit::UNIT);
    _files = ADD_COUNTER(profile, "WriteFileCount", TUnit::UNIT);
    _bytes = ADD_COUNTER(profile, "WrittenBytes", TUnit::BYTES);
    _close_time = ADD_TIMER(profile, "CloseTime");
    _validate_time = ADD_TIMER(profile, "ValidateTime");
    _stats_time = ADD_TIMER(profile, "CollectStatisticsTime");
    return Status::OK();
}

Status VDeltaLakeTableWriter::_write(Block block) {
    materialize_block_inplace(block);
    const auto& fields = _input_schema.root_field.fields;
    const auto& indices = _sink.partition_column_indices;
    // A prepared after-image has user columns followed by the optional stable ID and
    // a one-byte update flag; distributed OPTIMIZE appends both tracking columns.
    const size_t extra = _images ? 1 + _sink.__isset.materialized_row_id_column_name
                                 : (_rewrite_row_tracking ? 2 : 0);
    if (block.columns() != fields.size() + extra) {
        return Status::InvalidArgument("Delta input has {} columns, expected {}", block.columns(),
                                       fields.size() + extra);
    }
    bool all_static = true;
    for (size_t i = 0; i < indices.size(); ++i) {
        const auto& name = _sink.partition_column_logical_names[i];
        auto it = _sink.static_partition_values.find(name);
        all_static &= it != _sink.static_partition_values.end() ||
                      _sink.static_partition_null_keys.contains(name);
        // OPTIMIZE inherits existing partitions. Turning an explicit empty STRING/BINARY
        // into NULL would disagree with the log when the column is materialized in Parquet.
        if (_images || !is_optimize_sink(_sink)) {
            RETURN_IF_ERROR(normalize_partition_column(
                    block.get_by_position(indices[i]), *fields[indices[i]].field_ptr,
                    it == _sink.static_partition_values.end() ? nullptr : &it->second,
                    _sink.static_partition_null_keys.contains(name), _state->timezone_obj()));
        }
    }
    {
        SCOPED_TIMER(_validate_time);
        if (extra > 0) {
            Block values = block;
            values.erase_tail(fields.size());
            RETURN_IF_ERROR(deltalake::validate_write_block(_input_schema, values));
        } else {
            RETURN_IF_ERROR(deltalake::validate_write_block(_input_schema, block));
        }
    }
    if (indices.empty()) {
        return _write_partition({}, block);
    }
    DorisMap<Key, IColumn::Permutation> groups;
    const size_t route_rows = all_static ? 1 : block.rows();
    Key routing_key;
    routing_key.reserve(indices.size());
    for (size_t row = 0; row < route_rows; ++row) {
        routing_key.clear();
        for (auto index : indices) {
            auto value =
                    DORIS_TRY(partition_text(block.get_by_position(index), row,
                                             *fields[index].field_ptr, _state->timezone_obj()));
            routing_key.push_back(std::move(value));
        }
        auto group = groups.find(routing_key);
        if (group == groups.end()) {
            group = groups.emplace(routing_key, IColumn::Permutation {}).first;
        }
        group->second.push_back(row);
    }
    if (!_sink.materialize_partition_columns) {
        block.erase(_partition_indices);
    }
    for (const auto& [key, rows] : groups) {
        if (all_static || rows.size() == block.rows()) {
            RETURN_IF_ERROR(_write_partition(key, block));
        } else {
            ColumnsWithTypeAndName columns;
            for (const auto& column : block.get_columns_with_type_and_name()) {
                columns.emplace_back(column.column->permute(rows, rows.size()), column.type,
                                     column.name);
            }
            Block selected(std::move(columns));
            RETURN_IF_ERROR(_write_partition(key, selected));
        }
    }
    return Status::OK();
}

Status VDeltaLakeTableWriter::partition_constant(RuntimeState* state, const DataTypePtr& type,
                                                 const TField& field,
                                                 const std::optional<std::string>& value,
                                                 Field* result) {
    if (!value.has_value()) {
        *result = Field::create_field<TYPE_NULL>(Null());
        return Status::OK();
    }
    auto nested = remove_nullable(type);
    auto column = nested->create_column();
    RETURN_IF_ERROR(static_value(*value, nested, field, state->timezone_obj(), *column));
    *result = (*column)[0];
    return Status::OK();
}

std::string VDeltaLakeTableWriter::relative_path(RuntimeState* state,
                                                 const TDeltaLakeTableSink& sink, const Key& key,
                                                 bool cdc) {
    std::string path;
    if (sink.column_mapping_mode != TDeltaLakeColumnMappingMode::NONE) {
        path = fmt::format("{:02x}/", UUIDGenerator::instance()->next_uuid().data[0]);
    } else {
        for (size_t i = 0; i < key.size(); ++i) {
            path += VHiveUtils::escape_path_name(sink.partition_column_physical_names[i]) + "=" +
                    VHiveUtils::escape_path_name(key[i].value_or("")) + "/";
        }
    }
    return fmt::format("{}{}{}-00000-{}-{}-{}.c000{}.parquet", cdc ? "_change_data/" : "", path,
                       cdc ? "cdc" : "part", print_id(state->query_id()),
                       print_id(state->fragment_instance_id()),
                       next_file_sequence.fetch_add(1, std::memory_order_relaxed),
                       codec_name(sink.__isset.compression_type ? sink.compression_type
                                                                : TFileCompressType::SNAPPYBLOCK));
}

Status VDeltaLakeTableWriter::_write_partition(const Key& key, Block& block) {
    auto it = _writers.find(key);
    if (it == _writers.end()) {
        // Each new partition retains a Parquet writer until close. Reject before opening another file.
        if (_writers.size() + 1 >
            config::table_sink_partition_write_max_partition_nums_per_writer) {
            return Status::InvalidArgument(
                    "Too many open partitions for Delta Lake writer: open partitions={}, "
                    "attempted partitions={}, limit={}. This is a per-writer limit "
                    "controlled by BE configuration "
                    "'table_sink_partition_write_max_partition_nums_per_writer'.",
                    _writers.size(), _writers.size() + 1,
                    config::table_sink_partition_write_max_partition_nums_per_writer);
        }
    } else if (it->second->data.should_roll(_target_size) ||
               (it->second->cdc && it->second->cdc->should_roll(_target_size))) {
        RETURN_IF_ERROR(_finish(key, *it->second));
        _writers.erase(it);
        it = _writers.end();
    }
    if (it == _writers.end()) {
        auto writer = std::make_unique<Partition>();
        RETURN_IF_ERROR(writer->data.open(_state, _sink, _file_schema, _file_exprs,
                                          relative_path(_state, _sink, key)));
        if (_images && _sink.change_data_feed_enabled) {
            writer->cdc = std::make_unique<VDeltaLakePartitionWriter>();
            RETURN_IF_ERROR(writer->cdc->open(_state, _sink, _cdc_schema, _file_exprs,
                                              relative_path(_state, _sink, key, true)));
        }
        it = _writers.emplace(key, std::move(writer)).first;
    }
    if (_images) {
        RETURN_IF_ERROR(_write_images(*it->second, block));
    } else {
        RETURN_IF_ERROR(it->second->data.write(block));
    }
    COUNTER_UPDATE(_rows, block.rows());
    return Status::OK();
}

Status VDeltaLakeTableWriter::_write_images(Partition& partition, Block& block) {
    auto flag = block.get_by_position(block.columns() - 1).column;
    block.erase_tail(block.columns() - 1);
    const auto& updates = assert_cast<const ColumnUInt8&>(*flag).get_data();
    partition.updates += std::count(updates.begin(), updates.end(), 1);
    RETURN_IF_ERROR(partition.data.write(block));
    if (partition.cdc) {
        if (_sink.__isset.materialized_row_id_column_name) {
            block.erase_tail(block.columns() - 1);
        }
        auto changes = ColumnString::create();
        changes->reserve(updates.size());
        for (auto update : updates) {
            std::string_view type = update ? "update_postimage" : "insert";
            changes->insert_data(type.data(), type.size());
        }
        block.insert({std::move(changes), std::make_shared<DataTypeString>(), "_change_type"});
        return partition.cdc->write(block);
    }
    return Status::OK();
}

Status VDeltaLakeTableWriter::_finish(const Key& key, Partition& partition) {
    SCOPED_TIMER(_close_time);
    RETURN_IF_ERROR(_finish_file(key, partition.data, false, partition.updates));
    if (partition.cdc) {
        RETURN_IF_ERROR(_finish_file(key, *partition.cdc, true, partition.updates));
    }
    return Status::OK();
}

Status VDeltaLakeTableWriter::_finish_file(const Key& key, VDeltaLakePartitionWriter& writer,
                                           bool cdc, int64_t updates) {
    TDeltaLakeCommitData data;
    std::vector<std::string> values;
    std::vector<bool> nulls;
    for (const auto& value : key) {
        values.push_back(value.value_or(""));
        nulls.push_back(!value.has_value());
    }
    data.__set_partition_values(values);
    data.__set_partition_null_mask(nulls);
    int64_t stats_ns = 0;
    RETURN_IF_ERROR(writer.finish(&data, !cdc && _sink.collect_column_stats, &stats_ns));
    COUNTER_UPDATE(_stats_time, stats_ns);
    const auto bytes = data.file_size;
    if (_images) {
        data.__set_entry_type(cdc ? TDeltaLakeCommitEntryType::ADD_CDC_FILE
                                  : TDeltaLakeCommitEntryType::ADD_DATA_FILE);
        data.__set_updated_rows(updates);
        _images->reports.emplace_back(std::move(data));
        writer.transfer_cleanup(_images->cleanups);
    } else {
        RETURN_IF_ERROR(_state->add_deltalake_commit_datas(std::move(data)));
        writer.transfer_cleanup(_closed_files);
    }
    COUNTER_UPDATE(_files, 1);
    COUNTER_UPDATE(_bytes, bytes);
    return Status::OK();
}

Status VDeltaLakeTableWriter::_finish_writes() {
    for (auto& [key, writer] : _writers) {
        RETURN_IF_ERROR(_finish(key, *writer));
    }
    return Status::OK();
}

void VDeltaLakeTableWriter::_reset() {
    _writers.clear();
}

} // namespace doris
