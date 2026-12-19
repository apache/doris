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

#include "format/transformer/vorc_transformer.h"

#include <glog/logging.h>
#include <stdlib.h>
#include <string.h>

#include <algorithm>
#include <exception>
#include <ostream>
#include <sstream>
#include <stdexcept>
#include <string_view>

#include "common/cast_set.h"
#include "common/check.h"
#include "common/exception.h"
#include "common/status.h"
#include "core/assert_cast.h"
#include "core/binary_cast.hpp"
#include "core/block/column_with_type_and_name.h"
#include "core/column/column.h"
#include "core/column/column_array.h"
#include "core/column/column_complex.h"
#include "core/column/column_decimal.h"
#include "core/column/column_map.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/column/column_struct.h"
#include "core/column/column_varbinary.h"
#include "core/column/column_vector.h"
#include "core/data_type/data_type_array.h"
#include "core/data_type/data_type_map.h"
#include "core/data_type/data_type_struct.h"
#include "core/data_type/define_primitive_type.h"
#include "core/data_type_serde/orc_serde_utils.h"
#include "core/pod_array.h"
#include "core/string_ref.h"
#include "core/types.h"
#include "core/value/vdatetime_value.h"
#include "exprs/vexpr.h"
#include "exprs/vexpr_context.h"
#include "format/arrow/arrow_block_convertor.h"
#include "format_v2/orc/orc_file_input_stream.h"
#include "io/fs/file_writer.h"
#include "orc/Int128.hh"
#include "orc/MemoryPool.hh"
#include "orc/OrcFile.hh"
#include "orc/Type.hh"
#include "orc/Vector.hh"
#include "runtime/exec_env.h"
#include "runtime/runtime_state.h"
#include "runtime/thread_context.h"
#include "util/debug_util.h"
#include "util/timezone_utils.h"

namespace doris {

// ORC exposes no field renaming API. Rebuild the parsed containers in schema order so that
// even a quoted name nested under a list or map is restored before the writer sees the type.
static std::unique_ptr<orc::Type> restore_orc_field_names(const orc::Type& type,
                                                          const std::vector<std::string>& names,
                                                          size_t& next_name) {
    auto child = [&](uint64_t i) {
        return restore_orc_field_names(*type.getSubtype(i), names, next_name);
    };
    switch (type.getKind()) {
    case orc::STRUCT: {
        auto result = orc::createStructType();
        for (uint64_t i = 0; i < type.getSubtypeCount(); ++i) {
            // A colon cannot be an unquoted name. All quoted names, including a literal
            // colon, have a corresponding entry in names.
            const auto& field = type.getFieldName(i);
            const auto& name = field == ":" ? names.at(next_name++) : field;
            result->addStructField(name, child(i));
        }
        return result;
    }
    case orc::LIST:
        return orc::createListType(child(0));
    case orc::MAP: {
        // Consume names in the key before the value regardless of argument evaluation order.
        auto key = child(0);
        return orc::createMapType(std::move(key), child(1));
    }
    case orc::UNION: {
        auto result = orc::createUnionType();
        for (uint64_t i = 0; i < type.getSubtypeCount(); ++i) {
            result->addUnionChild(child(i));
        }
        return result;
    }
    case orc::DECIMAL:
        return orc::createDecimalType(type.getPrecision(), type.getScale());
    case orc::CHAR:
    case orc::VARCHAR:
        return orc::createCharType(type.getKind(), type.getMaximumLength());
    default:
        return orc::createPrimitiveType(type.getKind());
    }
}

static std::unique_ptr<orc::Type> parse_orc_schema(const std::string& schema) {
    // ORC counts angle brackets before parsing quotes, so even `x>y` can close a struct.
    // Keep the library parser for the type grammar and hide quoted identifiers from it.
    size_t start = schema.find('`');
    if (start == std::string::npos) {
        return orc::Type::buildTypeFromString(schema);
    }
    std::string masked;
    std::vector<std::string> names;
    size_t pos = 0;
    while (start != std::string::npos) {
        masked.append(schema, pos, start - pos);
        masked += "`:`";
        pos = start + 1;
        auto& name = names.emplace_back();
        while (true) {
            const auto end = schema.find('`', pos);
            if (end == std::string::npos) {
                throw std::logic_error("Invalid ORC field name: unmatched quote");
            }
            name.append(schema, pos, end - pos);
            pos = end + 1;
            // A doubled backtick is part of the name, as in `item``id`.
            if (pos == schema.size() || schema[pos] != '`') {
                break;
            }
            name += '`';
            ++pos;
        }
        if (name.empty()) {
            throw std::logic_error("Empty quoted ORC field name");
        }
        start = schema.find('`', pos);
    }
    masked.append(schema, pos);
    size_t next_name = 0;
    return restore_orc_field_names(*orc::Type::buildTypeFromString(masked), names, next_name);
}

static Status annotate_orc_uuid(const DataTypePtr& data_type, orc::Type* orc_type) {
    const auto nested_type = remove_nullable(data_type);
    DataTypes children;
    switch (nested_type->get_primitive_type()) {
    case TYPE_UUID:
        if (orc_type->getKind() != orc::BINARY) {
            return Status::InvalidArgument("ORC UUID requires BINARY, got {}",
                                           orc_type->toString());
        }
        orc_type->setAttribute("doris.logical_type", "uuid");
        return Status::OK();
    case TYPE_ARRAY:
        children = {assert_cast<const DataTypeArray&>(*nested_type).get_nested_type()};
        break;
    case TYPE_MAP: {
        const auto& map_type = assert_cast<const DataTypeMap&>(*nested_type);
        children = {map_type.get_key_type(), map_type.get_value_type()};
        break;
    }
    case TYPE_STRUCT:
        children = assert_cast<const DataTypeStruct&>(*nested_type).get_elements();
        break;
    default:
        return Status::OK();
    }
    if (orc_type->getSubtypeCount() != children.size()) {
        return Status::InvalidArgument("ORC schema {} does not match {}", orc_type->toString(),
                                       data_type->get_name());
    }
    for (size_t index = 0; index < children.size(); ++index) {
        RETURN_IF_ERROR(annotate_orc_uuid(children[index],
                                          const_cast<orc::Type*>(orc_type->getSubtype(index))));
    }
    return Status::OK();
}

static Status normalize_iceberg_binary_column(const ColumnPtr& column, const DataTypePtr& type,
                                              const iceberg::NestedField& nested_field,
                                              ColumnPtr* normalized_column,
                                              const NullMap* skipped_rows = nullptr);

bool iceberg_type_requires_binary_normalization(iceberg::Type& type) {
    switch (type.type_id()) {
    case iceberg::TypeID::UUID:
    case iceberg::TypeID::FIXED:
        return true;
    case iceberg::TypeID::STRUCT:
        return std::ranges::any_of(type.as_struct_type()->fields(), [](const auto& field) {
            return iceberg_type_requires_binary_normalization(*field.field_type());
        });
    case iceberg::TypeID::LIST:
        return iceberg_type_requires_binary_normalization(
                *type.as_list_type()->element_field().field_type());
    case iceberg::TypeID::MAP:
        return iceberg_type_requires_binary_normalization(*type.as_map_type()->key_type()) ||
               iceberg_type_requires_binary_normalization(*type.as_map_type()->value_type());
    default:
        return false;
    }
}

VOrcOutputStream::VOrcOutputStream(doris::io::FileWriter* file_writer)
        : _file_writer(file_writer), _cur_pos(0), _written_len(0), _name("VOrcOutputStream") {}

VOrcOutputStream::~VOrcOutputStream() {
    if (!_is_closed) {
        try {
            close();
        } catch (...) {
            /*
         * Under normal circumstances, close() will be called first, and then the destructor will be called.
         * If the task is canceled, close() will not be executed, but the destructor will be called directly,
         * which will cause the be core.When the task is canceled, since the log file has been written during
         * close(), no operation is performed here.
         */
        }
    }
}

void VOrcOutputStream::close() {
    if (!_is_closed) {
        Defer defer {[this] { _is_closed = true; }};
        Status st = _file_writer->close();
        if (!st.ok()) {
            LOG(WARNING) << "close orc output stream failed: " << st;
            throw std::runtime_error(st.to_string());
        }
    }
}

void VOrcOutputStream::write(const void* data, size_t length) {
    if (!_is_closed) {
        Status st = _file_writer->append({static_cast<const uint8_t*>(data), length});
        if (!st.ok()) {
            LOG(WARNING) << "Write to ORC file failed: " << st;
            // When a write error occurs,
            // the error needs to be thrown to the upper layer.
            // so that fe can get the exception.
            throw std::runtime_error(st.to_string());
        }
        _cur_pos += length;
        _written_len += length;
    }
}

void VOrcOutputStream::set_written_len(int64_t written_len) {
    _written_len = written_len;
}

VOrcTransformer::VOrcTransformer(RuntimeState* state, doris::io::FileWriter* file_writer,
                                 const VExprContextSPtrs& output_vexpr_ctxs, std::string schema,
                                 std::vector<std::string> column_names, bool output_object_data,
                                 TFileCompressType::type compress_type,
                                 const iceberg::Schema* iceberg_schema,
                                 std::shared_ptr<io::FileSystem> fs,
                                 const std::vector<int32_t>& nan_count_field_ids)
        : VFileFormatTransformer(state, output_vexpr_ctxs, output_object_data),
          _fs(fs),
          _file_writer(file_writer),
          _column_names(std::move(column_names)),
          _write_options(new orc::WriterOptions()),
          _schema_str(std::move(schema)),
          _iceberg_schema(iceberg_schema),
          _nan_count_field_ids(nan_count_field_ids) {
    // ORC recognizes GMT as its UTC fast path. Other UTC aliases can lack a zoneinfo file
    // or resolve through a locally overridden UTC file, shifting timestamp statistics.
    int32_t fixed_offset = 0;
    const bool is_utc =
            TimezoneUtils::try_get_fixed_offset_seconds(_state->timezone_obj(), &fixed_offset) &&
            fixed_offset == 0;
    _write_options->setTimezoneName(is_utc ? "GMT" : _state->timezone());
    _write_options->setUseTightNumericVector(true);
    set_compression_type(compress_type);
    if (_iceberg_schema != nullptr) {
        _iceberg_binary_normalization_required.reserve(_iceberg_schema->columns().size());
        for (const auto& field : _iceberg_schema->columns()) {
            _iceberg_binary_normalization_required.push_back(
                    iceberg_type_requires_binary_normalization(*field.field_type()));
        }
    }
}

VOrcTransformer::~VOrcTransformer() {
    if (_writer) {
        // A canceled async sink can destroy the writer outside the allocating task's scope.
        SCOPED_SWITCH_THREAD_MEM_TRACKER_LIMITER(_writer_mem_tracker);
        _writer.reset();
    }
}

Status VOrcTransformer::open() {
    if (!_schema_str.empty()) {
        try {
            _schema = parse_orc_schema(_schema_str);
            DORIS_CHECK_EQ(_schema->getSubtypeCount(), _output_vexpr_ctxs.size());
            for (size_t index = 0; index < _output_vexpr_ctxs.size(); ++index) {
                RETURN_IF_ERROR(
                        annotate_orc_uuid(_output_vexpr_ctxs[index]->root()->data_type(),
                                          const_cast<orc::Type*>(_schema->getSubtype(index))));
            }
        } catch (const std::exception& e) {
            return Status::InternalError("Orc build schema from \"{}\" failed: {}", _schema_str,
                                         e.what());
        }
    } else {
        _schema = orc::createStructType();
        const std::vector<iceberg::NestedField>* nested_fields = nullptr;
        if (_iceberg_schema != nullptr) {
            const iceberg::StructType& iceberg_root_struct_type = _iceberg_schema->root_struct();
            nested_fields = &iceberg_root_struct_type.fields();
        }
        for (int i = 0; i < _output_vexpr_ctxs.size(); i++) {
            VExprSPtr column_expr = _output_vexpr_ctxs[i]->root();
            try {
                std::unique_ptr<orc::Type> orc_type = _build_orc_type(
                        column_expr->data_type(), nested_fields ? &(*nested_fields)[i] : nullptr);
                _schema->addStructField(_column_names[i], std::move(orc_type));
            } catch (doris::Exception& e) {
                return e.to_status();
            }
        }
    }

    if (orc_serde_utils::has_nanosecond_timestamp(*_schema)) {
        // ORC and cctz use different ancient local offsets. A UTC wall-clock carrier avoids
        // shifting nanosecond boundary dates when another session reads the file.
        _write_options->setTimezoneName("GMT");
    }
    _output_stream = std::make_unique<VOrcOutputStream>(_file_writer);
    try {
        SCOPED_INIT_THREAD_CONTEXT();
        _writer_mem_tracker = thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr();
        _write_options->setMemoryPool(ExecEnv::GetInstance()->orc_memory_pool());
        // ORC creates the zlib workspaces here, including when an async sink opens the writer.
        RETURN_IF_CATCH_EXCEPTION(
                _writer = orc::createWriter(*_schema, _output_stream.get(), *_write_options));
    } catch (const std::exception& e) {
        return Status::InternalError("failed to create writer: {}", e.what());
    }
    _writer->addUserMetadata("CreatedBy", doris::get_short_version());
    if (_iceberg_schema != nullptr) {
        _nan_value_counter.emplace(*_iceberg_schema, _nan_count_field_ids);
    }
    return Status::OK();
}

void VOrcTransformer::set_compression_type(const TFileCompressType::type& compress_type) {
    switch (compress_type) {
    case TFileCompressType::PLAIN: {
        _write_options->setCompression(orc::CompressionKind::CompressionKind_NONE);
        break;
    }
    case TFileCompressType::SNAPPYBLOCK: {
        _write_options->setCompression(orc::CompressionKind::CompressionKind_SNAPPY);
        break;
    }
    case TFileCompressType::ZLIB: {
        _write_options->setCompression(orc::CompressionKind::CompressionKind_ZLIB);
        break;
    }
    case TFileCompressType::ZSTD: {
        _write_options->setCompression(orc::CompressionKind::CompressionKind_ZSTD);
        break;
    }
    case TFileCompressType::LZ4BLOCK: {
        // ORC has a single, unambiguous LZ4 codec (raw LZ4 inside ORC's own compression
        // framing), interoperable with Spark/Trino. Honor the requested codec instead of
        // silently falling back to ZLIB below.
        _write_options->setCompression(orc::CompressionKind::CompressionKind_LZ4);
        break;
    }
    default: {
        _write_options->setCompression(orc::CompressionKind::CompressionKind_ZLIB);
    }
    }
}

std::unique_ptr<orc::Type> VOrcTransformer::_build_orc_type(
        const DataTypePtr& data_type, const iceberg::NestedField* nested_field) {
    std::unique_ptr<orc::Type> type;
    switch (data_type->get_primitive_type()) {
    case TYPE_BOOLEAN: {
        type = orc::createPrimitiveType(orc::BOOLEAN);
        break;
    }
    case TYPE_TINYINT: {
        type = orc::createPrimitiveType(orc::BYTE);
        break;
    }
    case TYPE_SMALLINT: {
        type = orc::createPrimitiveType(orc::SHORT);
        break;
    }
    case TYPE_IPV4:
    case TYPE_INT: {
        type = orc::createPrimitiveType(orc::INT);
        break;
    }
    case TYPE_BIGINT: {
        type = orc::createPrimitiveType(orc::LONG);
        type->setAttribute(ICEBERG_LONG_TYPE, "LONG");
        break;
    }
    case TYPE_FLOAT: {
        type = orc::createPrimitiveType(orc::FLOAT);
        break;
    }
    case TYPE_DOUBLE: {
        type = orc::createPrimitiveType(orc::DOUBLE);
        break;
    }
    case TYPE_CHAR: {
        type = orc::createCharType(
                orc::CHAR,
                assert_cast<const DataTypeString*>(remove_nullable(data_type).get())->len());
        break;
    }
    case TYPE_VARCHAR: {
        type = orc::createCharType(
                orc::VARCHAR,
                assert_cast<const DataTypeString*>(remove_nullable(data_type).get())->len());
        break;
    }
    case TYPE_STRING:
    case TYPE_IPV6:
    case TYPE_BINARY: {
        type = orc::createPrimitiveType(orc::STRING);
        break;
    }
    case TYPE_UUID: {
        type = orc::createPrimitiveType(orc::BINARY);
        type->setAttribute("doris.logical_type", "uuid");
        break;
    }
    case TYPE_DATEV2: {
        type = orc::createPrimitiveType(orc::DATE);
        break;
    }
    case TYPE_TIMESTAMP_NS: {
        type = orc::createPrimitiveType(orc::TIMESTAMP);
        type->setAttribute("iceberg.timestamp-unit", "NANOS");
        break;
    }
    case TYPE_DATETIMEV2: {
        type = orc::createPrimitiveType(orc::TIMESTAMP);
        break;
    }
    case TYPE_DECIMAL32: {
        type = orc::createDecimalType(data_type->get_precision(), data_type->get_scale());
        break;
    }
    case TYPE_DECIMAL64: {
        type = orc::createDecimalType(data_type->get_precision(), data_type->get_scale());
        break;
    }
    case TYPE_DECIMAL128I: {
        type = orc::createDecimalType(data_type->get_precision(), data_type->get_scale());
        break;
    }
    case TYPE_VARBINARY: {
        type = orc::createPrimitiveType(orc::BINARY);
        break;
    }
    case TYPE_TIMESTAMPTZ: {
        type = orc::createPrimitiveType(orc::TIMESTAMP_INSTANT);
        break;
    }
    case TYPE_STRUCT: {
        type = orc::createStructType();
        const auto* type_struct =
                assert_cast<const DataTypeStruct*>(remove_nullable(data_type).get());
        for (int j = 0; j < type_struct->get_elements().size(); ++j) {
            type->addStructField(
                    type_struct->get_element_name(j),
                    _build_orc_type(
                            type_struct->get_element(j),
                            nested_field
                                    ? &nested_field->field_type()->as_struct_type()->fields()[j]
                                    : nullptr));
        }
        break;
    }
    case TYPE_ARRAY: {
        const auto* type_arr = assert_cast<const DataTypeArray*>(remove_nullable(data_type).get());
        type = orc::createListType(_build_orc_type(
                type_arr->get_nested_type(),
                nested_field ? &nested_field->field_type()->as_list_type()->element_field()
                             : nullptr));
        break;
    }
    case TYPE_MAP: {
        const auto* type_map = assert_cast<const DataTypeMap*>(remove_nullable(data_type).get());
        type = orc::createMapType(
                _build_orc_type(type_map->get_key_type(),
                                nested_field
                                        ? &nested_field->field_type()->as_map_type()->key_field()
                                        : nullptr),
                _build_orc_type(type_map->get_value_type(),
                                nested_field
                                        ? &nested_field->field_type()->as_map_type()->value_field()
                                        : nullptr));
        break;
    }
    default: {
        throw doris::Exception(doris::ErrorCode::INTERNAL_ERROR,
                               "Unsupported type {} to build orc type", data_type->get_name());
    }
    }
    if (nested_field != nullptr) {
        const PrimitiveType primitive_type = data_type->get_primitive_type();
        const auto use_iceberg_binary_type = [&](std::string_view binary_type) {
            DORIS_CHECK(is_string_type(primitive_type) || is_varbinary(primitive_type) ||
                        primitive_type == TYPE_BINARY);
            type = orc::createPrimitiveType(orc::BINARY);
            type->setAttribute(ICEBERG_BINARY_TYPE, std::string(binary_type));
        };
        switch (nested_field->field_type()->type_id()) {
        case iceberg::TypeID::UUID:
            // Native UUID serde already writes network-order bytes; retain its ORC annotation.
            if (primitive_type == TYPE_UUID) {
                type->setAttribute(ICEBERG_BINARY_TYPE, "UUID");
                break;
            }
            use_iceberg_binary_type("UUID");
            break;
        case iceberg::TypeID::FIXED:
            use_iceberg_binary_type("FIXED");
            type->setAttribute(ICEBERG_FIXED_LENGTH,
                               std::to_string(assert_cast<const iceberg::FixedType*>(
                                                      nested_field->field_type())
                                                      ->get_length()));
            break;
        case iceberg::TypeID::BINARY:
            use_iceberg_binary_type("BINARY");
            break;
        default:
            break;
        }
        type->setAttribute(ORC_ICEBERG_ID_KEY, std::to_string(nested_field->field_id()));
        type->setAttribute(ORC_ICEBERG_REQUIRED_KEY, std::to_string(nested_field->is_required()));
    }
    return type;
}

std::unique_ptr<orc::ColumnVectorBatch> VOrcTransformer::_create_row_batch(size_t sz) {
    return _writer->createRowBatch(sz);
}

int64_t VOrcTransformer::written_len() {
    // written_len() will be called in VFileResultWriter::_close_file_writer
    // but _output_stream may be nullptr
    // because the failure built by _schema in open()
    if (_output_stream) {
        return _output_stream->getLength();
    }
    return 0;
}

Status VOrcTransformer::close() {
    try {
        if (_writer != nullptr) {
            _writer->close();
        }
        if (_output_stream) {
            _output_stream->close();
        }
    } catch (const std::exception& e) {
        return Status::IOError(e.what());
    }
    return Status::OK();
}

Status VOrcTransformer::collect_file_statistics_after_close(TIcebergColumnStats* stats) {
    if (stats == nullptr || _iceberg_schema == nullptr || _fs == nullptr) {
        return Status::OK();
    }

    try {
        // orc writer do not provide api to get column statistics
        // so we do not implement it now, we could implement it in future if really needed
        // maybe at the close of orc writer, we could do statistics by hands
        // eg: https://github.com/trinodb/trino/blob/master/lib/trino-orc/src/main/java/io/trino/orc/OrcWriter.java
        io::FileReaderSPtr file_reader;
        io::FileReaderOptions reader_options;
        RETURN_IF_ERROR(_fs->open_file(_file_writer->path(), &file_reader, &reader_options));
        auto input_stream = std::make_unique<format::orc::OrcFileInputStream>(
                _file_writer->path().native(), file_reader, nullptr, nullptr,
                format::orc::OrcFileInputStreamOptions {});
        std::unique_ptr<orc::Reader> reader =
                orc::createReader(std::move(input_stream), orc::ReaderOptions());
        std::unique_ptr<orc::Statistics> file_stats = reader->getStatistics();

        if (file_stats == nullptr) {
            return Status::OK();
        }

        std::map<int32_t, int64_t> value_counts;
        std::map<int32_t, int64_t> null_value_counts;
        std::map<int32_t, std::string> lower_bounds;
        std::map<int32_t, std::string> upper_bounds;
        bool has_any_null_count = false;
        bool has_any_min_max = false;

        const iceberg::StructType& root_struct = _iceberg_schema->root_struct();
        const auto& nested_fields = root_struct.fields();
        const orc::Type& orc_root_type = reader->getType();
        for (uint32_t i = 0; i < nested_fields.size(); i++) {
            if (i >= orc_root_type.getSubtypeCount()) {
                continue;
            }
            // ORC IDs are depth-first, so top-level fields after a complex field are not i + 1.
            const uint64_t raw_orc_col_id = orc_root_type.getSubtype(i)->getColumnId();
            if (raw_orc_col_id >= file_stats->getNumberOfColumns()) {
                continue;
            }

            // The uint32_t column-count check above makes narrowing to the ORC API width safe.
            const uint32_t orc_col_id = static_cast<uint32_t>(raw_orc_col_id);
            const orc::ColumnStatistics* col_stats = file_stats->getColumnStatistics(orc_col_id);
            if (col_stats == nullptr) {
                continue;
            }

            int32_t field_id = nested_fields[i].field_id();
            int64_t non_null_count = col_stats->getNumberOfValues();
            value_counts[field_id] = non_null_count;
            if (col_stats->hasNull()) {
                has_any_null_count = true;
                int64_t null_count = _cur_written_rows - non_null_count;
                null_value_counts[field_id] = null_count;
                value_counts[field_id] += null_count;
            }

            if (_collect_column_bounds(col_stats, field_id,
                                       _output_vexpr_ctxs[i]->root()->data_type(), &lower_bounds,
                                       &upper_bounds)) {
                has_any_min_max = true;
            }
        }

        stats->__set_value_counts(value_counts);
        // ORC statistics carry no NaN count, so it comes from the counter fed during write() rather than
        // from the footer read above. Left unset when no column was counted, so FE keeps reporting
        // "unknown" instead of an empty claim -- the same shape an older BE produces.
        if (_nan_value_counter.has_value() && !_nan_value_counter->empty()) {
            stats->__set_nan_value_counts(_nan_value_counter->counts());
        }
        if (has_any_null_count) {
            stats->__set_null_value_counts(null_value_counts);
        }
        if (has_any_min_max) {
            stats->__set_lower_bounds(lower_bounds);
            stats->__set_upper_bounds(upper_bounds);
        }
        return Status::OK();
    } catch (const std::exception& e) {
        LOG(WARNING) << "Failed to collect ORC file statistics: " << e.what();
        return Status::OK();
    }
}

bool VOrcTransformer::_collect_column_bounds(const orc::ColumnStatistics* col_stats,
                                             int32_t field_id, const DataTypePtr& data_type,
                                             std::map<int32_t, std::string>* lower_bounds,
                                             std::map<int32_t, std::string>* upper_bounds) {
    bool has_bounds = false;
    auto primitive_type = remove_nullable(data_type)->get_primitive_type();
    if (const auto* bool_stats = dynamic_cast<const orc::BooleanColumnStatistics*>(col_stats)) {
        if (bool_stats->hasCount()) {
            uint64_t true_count = bool_stats->getTrueCount();
            uint64_t false_count = bool_stats->getFalseCount();
            if (true_count > 0 || false_count > 0) {
                has_bounds = true;
                bool min_val = (false_count == 0);
                bool max_val = (true_count > 0);
                (*lower_bounds)[field_id] =
                        std::string(reinterpret_cast<const char*>(&min_val), sizeof(bool));
                (*upper_bounds)[field_id] =
                        std::string(reinterpret_cast<const char*>(&max_val), sizeof(bool));
            }
        }
    } else if (const auto* int_stats =
                       dynamic_cast<const orc::IntegerColumnStatistics*>(col_stats)) {
        if (int_stats->hasMinimum() && int_stats->hasMaximum()) {
            has_bounds = true;
            int64_t min_val = int_stats->getMinimum();
            int64_t max_val = int_stats->getMaximum();
            (*lower_bounds)[field_id] =
                    std::string(reinterpret_cast<const char*>(&min_val), sizeof(int64_t));
            (*upper_bounds)[field_id] =
                    std::string(reinterpret_cast<const char*>(&max_val), sizeof(int64_t));
        }
    } else if (const auto* double_stats =
                       dynamic_cast<const orc::DoubleColumnStatistics*>(col_stats)) {
        if (double_stats->hasMinimum() && double_stats->hasMaximum()) {
            has_bounds = true;
            if (primitive_type == TYPE_FLOAT) {
                auto min_val = static_cast<float>(double_stats->getMinimum());
                auto max_val = static_cast<float>(double_stats->getMaximum());
                (*lower_bounds)[field_id] =
                        std::string(reinterpret_cast<const char*>(&min_val), sizeof(float));
                (*upper_bounds)[field_id] =
                        std::string(reinterpret_cast<const char*>(&max_val), sizeof(float));
            } else {
                double min_val = double_stats->getMinimum();
                double max_val = double_stats->getMaximum();
                (*lower_bounds)[field_id] =
                        std::string(reinterpret_cast<const char*>(&min_val), sizeof(double));
                (*upper_bounds)[field_id] =
                        std::string(reinterpret_cast<const char*>(&max_val), sizeof(double));
            }
        }
    } else if (const auto* string_stats =
                       dynamic_cast<const orc::StringColumnStatistics*>(col_stats)) {
        if (string_stats->hasMinimum() && string_stats->hasMaximum()) {
            has_bounds = true;
            (*lower_bounds)[field_id] = string_stats->getMinimum();
            (*upper_bounds)[field_id] = string_stats->getMaximum();
        }
    } else if (const auto* date_stats = dynamic_cast<const orc::DateColumnStatistics*>(col_stats)) {
        if (date_stats->hasMinimum() && date_stats->hasMaximum()) {
            has_bounds = true;
            int32_t min_val = date_stats->getMinimum();
            int32_t max_val = date_stats->getMaximum();
            (*lower_bounds)[field_id] =
                    std::string(reinterpret_cast<const char*>(&min_val), sizeof(int32_t));
            (*upper_bounds)[field_id] =
                    std::string(reinterpret_cast<const char*>(&max_val), sizeof(int32_t));
        }
    } else if (const auto* ts_stats =
                       dynamic_cast<const orc::TimestampColumnStatistics*>(col_stats)) {
        if (remove_nullable(data_type)->get_primitive_type() == TYPE_TIMESTAMP_NS) {
            // Omit bounds rather than publish microseconds as Iceberg nanoseconds.
            return false;
        }
        if (ts_stats->hasMinimum() && ts_stats->hasMaximum()) {
            // ORC stores milliseconds plus a sub-millisecond nanos tail. Dropping that tail
            // makes Iceberg's upper bound smaller than real rows and causes false-negative pruning.
            const int32_t min_nanos = ts_stats->getMinimumNanos();
            const int32_t max_nanos = ts_stats->getMaximumNanos();
            int64_t min_val;
            int64_t max_val;
            if (min_nanos < 0 || min_nanos > 999999 || max_nanos < 0 || max_nanos > 999999 ||
                __builtin_mul_overflow(ts_stats->getMinimum(), int64_t(1000), &min_val) ||
                __builtin_mul_overflow(ts_stats->getMaximum(), int64_t(1000), &max_val) ||
                __builtin_add_overflow(min_val, int64_t(min_nanos / 1000), &min_val) ||
                __builtin_add_overflow(max_val, int64_t((max_nanos + 999) / 1000), &max_val) ||
                min_val > max_val) {
                return false;
            }
            has_bounds = true;
            (*lower_bounds)[field_id] =
                    std::string(reinterpret_cast<const char*>(&min_val), sizeof(int64_t));
            (*upper_bounds)[field_id] =
                    std::string(reinterpret_cast<const char*>(&max_val), sizeof(int64_t));
        }
    } else if (const auto* decimal_stats =
                       dynamic_cast<const orc::DecimalColumnStatistics*>(col_stats)) {
        if (decimal_stats->hasMinimum() && decimal_stats->hasMaximum()) {
            has_bounds = true;
            const auto scale = static_cast<int32_t>(remove_nullable(data_type)->get_scale());
            (*lower_bounds)[field_id] = _decimal_to_bytes(decimal_stats->getMinimum(), scale);
            (*upper_bounds)[field_id] = _decimal_to_bytes(decimal_stats->getMaximum(), scale);
        }
    }

    return has_bounds;
}

std::string VOrcTransformer::_decimal_to_bytes(const orc::Decimal& decimal, int32_t scale) {
    // ORC footer statistics trim trailing zeros: -1.00 becomes value=-1, scale=0.
    // Iceberg requires the unscaled value at the column's declared scale, which is -100 here.
    DORIS_CHECK_GE(scale, decimal.scale);
    bool overflow = false;
    auto val = orc::scaleUpInt128ByPowerOfTen(decimal.value, scale - decimal.scale, overflow);
    DORIS_CHECK(!overflow);

    // Int128 already exposes two's-complement bits; negating -1 again would encode +1.
    const bool negative = val < 0;
    const auto high = static_cast<uint64_t>(val.getHighBits());
    const auto low = val.getLowBits();

    // Serialize to big-endian bytes
    uint8_t buf[16];
    for (int i = 0; i < 8; ++i) {
        buf[i] = static_cast<uint8_t>(high >> (56 - i * 8));
        buf[i + 8] = static_cast<uint8_t>(low >> (56 - i * 8));
    }

    // Strip redundant sign extension, retaining one byte for zero and the sign prefix
    // when the next byte has the opposite sign: 128 -> 00 80, -129 -> FF 7F.
    int start = 0;
    const uint8_t sign_byte = negative ? 0xFF : 0x00;
    while (start < 15 && buf[start] == sign_byte &&
           ((buf[start + 1] & 0x80) == (sign_byte & 0x80))) {
        ++start;
    }
    return std::string(reinterpret_cast<const char*>(buf + start), 16 - start);
}

Status VOrcTransformer::write(const Block& block) {
    if (block.rows() == 0) {
        return Status::OK();
    }
    if (_nan_value_counter.has_value()) {
        _nan_value_counter->count(block);
    }

    // Buffer used by date/datetime/datev2/datetimev2/largeint type
    Arena arena;

    int sz = cast_set<int>(block.rows());
    auto row_batch = _create_row_batch(sz);
    auto* root = dynamic_cast<orc::StructVectorBatch*>(row_batch.get());
    try {
        DataTypeSerDe::FormatOptions options;
        options.timezone = &_state->timezone_obj();
        Columns normalized_columns;
        normalized_columns.reserve(block.columns());
        for (size_t i = 0; i < block.columns(); i++) {
            const auto& col = block.get_by_position(i);
            ColumnPtr raw_column = col.column;
            if (_iceberg_schema != nullptr) {
                DCHECK(i < _iceberg_schema->root_struct().fields().size());
                DCHECK(i < _iceberg_binary_normalization_required.size());
                if (_iceberg_binary_normalization_required[i] != 0) {
                    raw_column = raw_column->convert_to_full_column_if_const();
                    RETURN_IF_ERROR(normalize_iceberg_binary_column(
                            raw_column, col.type, _iceberg_schema->root_struct().fields()[i],
                            &raw_column));
                }
            }
            normalized_columns.push_back(std::move(raw_column));
            const auto& write_column = normalized_columns.back();
            RETURN_IF_ERROR(_resize_row_batch(col.type, *write_column, root->fields[i]));
            RETURN_IF_ERROR(_serdes[i]->write_column_to_orc(_write_options->getTimezoneName(),
                                                            *write_column, nullptr, root->fields[i],
                                                            0, sz, arena, options));
        }
        root->numElements = sz;
        _writer->add(*row_batch);
        _cur_written_rows += sz;
    } catch (const std::exception& e) {
        LOG(WARNING) << "Orc write error: " << e.what();
        return Status::InternalError(e.what());
    }

    return Status::OK();
}

static Status normalize_iceberg_nullable_column(const ColumnPtr& column, const DataTypePtr& type,
                                                const iceberg::NestedField& nested_field,
                                                ColumnPtr* normalized_column,
                                                const NullMap* skipped_rows) {
    const auto& nullable_column = assert_cast<const ColumnNullable&>(*column);
    const auto& null_map = nullable_column.get_null_map_data();
    NullMap combined_null_map;
    const NullMap* combined_skipped_rows = &null_map;
    if (skipped_rows != nullptr) {
        combined_null_map.resize(null_map.size());
        for (size_t row = 0; row < null_map.size(); ++row) {
            combined_null_map[row] = null_map[row] | (*skipped_rows)[row];
        }
        combined_skipped_rows = &combined_null_map;
    }
    ColumnPtr nested_column;
    RETURN_IF_ERROR(normalize_iceberg_binary_column(nullable_column.get_nested_column_ptr(),
                                                    remove_nullable(type), nested_field,
                                                    &nested_column, combined_skipped_rows));
    *normalized_column =
            ColumnNullable::create(nested_column, nullable_column.get_null_map_column_ptr());
    return Status::OK();
}

static Status normalize_iceberg_uuid_column(const ColumnPtr& column, ColumnPtr* normalized_column,
                                            const NullMap* skipped_rows) {
    DORIS_CHECK(check_and_get_column<ColumnString>(*column) != nullptr ||
                check_and_get_column<ColumnVarbinary>(*column) != nullptr);
    auto binary_column = column->clone_empty();
    binary_column->reserve(column->size());
    for (size_t row = 0; row < column->size(); ++row) {
        std::array<uint8_t, 16> bytes;
        if (skipped_rows == nullptr || (*skipped_rows)[row] == 0) {
            RETURN_IF_ERROR(parse_iceberg_uuid_to_bytes(column->get_data_at(row), &bytes));
        } else {
            bytes.fill(0);
        }
        binary_column->insert_data(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    }
    *normalized_column = std::move(binary_column);
    return Status::OK();
}

static Status normalize_iceberg_fixed_column(const ColumnPtr& column,
                                             const iceberg::NestedField& nested_field,
                                             ColumnPtr* normalized_column,
                                             const NullMap* skipped_rows) {
    const auto expected_length = cast_set<size_t>(
            assert_cast<const iceberg::FixedType*>(nested_field.field_type())->get_length());
    for (size_t row = 0; row < column->size(); ++row) {
        if (skipped_rows != nullptr && (*skipped_rows)[row] != 0) {
            continue;
        }
        const auto value = column->get_data_at(row);
        if (value.size != expected_length) {
            return Status::InvalidArgument("Iceberg FIXED[{}] ORC value has {} bytes at row {}",
                                           expected_length, value.size, row);
        }
    }
    *normalized_column = column;
    return Status::OK();
}

static Status normalize_iceberg_struct_column(const ColumnPtr& column, const DataTypePtr& type,
                                              const iceberg::NestedField& nested_field,
                                              ColumnPtr* normalized_column,
                                              const NullMap* skipped_rows) {
    const auto& struct_column = assert_cast<const ColumnStruct&>(*column);
    const auto& struct_type = assert_cast<const DataTypeStruct&>(*type);
    const auto& fields = nested_field.field_type()->as_struct_type()->fields();
    DORIS_CHECK(struct_column.tuple_size() == fields.size());
    Columns children;
    children.reserve(fields.size());
    for (size_t index = 0; index < fields.size(); ++index) {
        ColumnPtr child;
        RETURN_IF_ERROR(normalize_iceberg_binary_column(struct_column.get_column_ptr(index),
                                                        struct_type.get_element(index),
                                                        fields[index], &child, skipped_rows));
        children.push_back(std::move(child));
    }
    *normalized_column = ColumnStruct::create(std::move(children));
    return Status::OK();
}

static const NullMap* expand_iceberg_collection_skipped_rows(const NullMap* skipped_rows,
                                                             const ColumnArray::Offsets64& offsets,
                                                             NullMap& nested_skipped_rows) {
    if (skipped_rows == nullptr) {
        return nullptr;
    }
    DORIS_CHECK(skipped_rows->size() == offsets.size());
    const size_t nested_size = offsets.empty() ? 0 : offsets.back();
    nested_skipped_rows.resize_fill(nested_size, 0);
    size_t begin = 0;
    for (size_t row = 0; row < offsets.size(); ++row) {
        const size_t end = offsets[row];
        DCHECK(begin <= end && end <= nested_size);
        if ((*skipped_rows)[row] != 0) {
            std::fill(nested_skipped_rows.begin() + begin, nested_skipped_rows.begin() + end, 1);
        }
        begin = end;
    }
    return &nested_skipped_rows;
}

static Status normalize_iceberg_array_column(const ColumnPtr& column, const DataTypePtr& type,
                                             const iceberg::NestedField& nested_field,
                                             ColumnPtr* normalized_column,
                                             const NullMap* skipped_rows) {
    const auto& array_column = assert_cast<const ColumnArray&>(*column);
    const auto& array_type = assert_cast<const DataTypeArray&>(*type);
    NullMap element_skipped_rows;
    const NullMap* expanded_skipped_rows = expand_iceberg_collection_skipped_rows(
            skipped_rows, array_column.get_offsets(), element_skipped_rows);
    ColumnPtr elements;
    RETURN_IF_ERROR(normalize_iceberg_binary_column(
            array_column.get_data_ptr(), array_type.get_nested_type(),
            nested_field.field_type()->as_list_type()->element_field(), &elements,
            expanded_skipped_rows));
    *normalized_column = ColumnArray::create(elements, array_column.get_offsets_ptr());
    return Status::OK();
}

static Status normalize_iceberg_map_column(const ColumnPtr& column, const DataTypePtr& type,
                                           const iceberg::NestedField& nested_field,
                                           ColumnPtr* normalized_column,
                                           const NullMap* skipped_rows) {
    const auto& map_column = assert_cast<const ColumnMap&>(*column);
    const auto& map_type = assert_cast<const DataTypeMap&>(*type);
    const auto& iceberg_map = nested_field.field_type()->as_map_type();
    NullMap entry_skipped_rows;
    const NullMap* expanded_skipped_rows = expand_iceberg_collection_skipped_rows(
            skipped_rows, map_column.get_offsets(), entry_skipped_rows);
    ColumnPtr keys;
    ColumnPtr values;
    RETURN_IF_ERROR(normalize_iceberg_binary_column(
            map_column.get_keys_ptr(), map_type.get_key_type(), iceberg_map->key_field(), &keys,
            expanded_skipped_rows));
    RETURN_IF_ERROR(normalize_iceberg_binary_column(
            map_column.get_values_ptr(), map_type.get_value_type(), iceberg_map->value_field(),
            &values, expanded_skipped_rows));
    *normalized_column = ColumnMap::create(keys, values, map_column.get_offsets_ptr());
    return Status::OK();
}

static Status normalize_iceberg_binary_column(const ColumnPtr& column, const DataTypePtr& type,
                                              const iceberg::NestedField& nested_field,
                                              ColumnPtr* normalized_column,
                                              const NullMap* skipped_rows) {
    DORIS_CHECK(static_cast<bool>(column));
    DORIS_CHECK(type != nullptr);
    DORIS_CHECK(normalized_column != nullptr);
    DORIS_CHECK(skipped_rows == nullptr || skipped_rows->size() == column->size());

    if (type->is_nullable()) {
        return normalize_iceberg_nullable_column(column, type, nested_field, normalized_column,
                                                 skipped_rows);
    }

    switch (nested_field.field_type()->type_id()) {
    case iceberg::TypeID::UUID:
        if (type->get_primitive_type() == TYPE_UUID) {
            // Native UUID SerDe emits network-order bytes; do not reinterpret its in-memory layout.
            *normalized_column = column;
            return Status::OK();
        }
        return normalize_iceberg_uuid_column(column, normalized_column, skipped_rows);
    case iceberg::TypeID::FIXED:
        return normalize_iceberg_fixed_column(column, nested_field, normalized_column,
                                              skipped_rows);
    default:
        break;
    }

    switch (type->get_primitive_type()) {
    case TYPE_STRUCT:
        return normalize_iceberg_struct_column(column, type, nested_field, normalized_column,
                                               skipped_rows);
    case TYPE_ARRAY:
        return normalize_iceberg_array_column(column, type, nested_field, normalized_column,
                                              skipped_rows);
    case TYPE_MAP:
        return normalize_iceberg_map_column(column, type, nested_field, normalized_column,
                                            skipped_rows);
    default:
        *normalized_column = column;
        return Status::OK();
    }
}

Status VOrcTransformer::_resize_row_batch(const DataTypePtr& type, const IColumn& column,
                                          orc::ColumnVectorBatch* orc_col_batch) {
    auto real_type = remove_nullable(type);
    switch (type->get_primitive_type()) {
    case TYPE_STRUCT: {
        auto* struct_batch = dynamic_cast<orc::StructVectorBatch*>(orc_col_batch);
        const auto& struct_col =
                is_column_nullable(column)
                        ? assert_cast<const ColumnStruct&>(
                                  assert_cast<const ColumnNullable&>(column).get_nested_column())
                        : assert_cast<const ColumnStruct&>(column);
        int idx = 0;
        for (auto* child : struct_batch->fields) {
            const IColumn& child_column = struct_col.get_column(idx);
            child->resize(child_column.size());
            auto child_type = assert_cast<const DataTypeStruct*>(real_type.get())->get_element(idx);
            ++idx;
            RETURN_IF_ERROR(_resize_row_batch(child_type, child_column, child));
        }
        break;
    }
    case TYPE_MAP: {
        auto* map_batch = dynamic_cast<orc::MapVectorBatch*>(orc_col_batch);
        const auto& map_column =
                is_column_nullable(column)
                        ? assert_cast<const ColumnMap&>(
                                  assert_cast<const ColumnNullable&>(column).get_nested_column())
                        : assert_cast<const ColumnMap&>(column);

        // key of map
        const IColumn& nested_keys_column = map_column.get_keys();
        map_batch->keys->resize(nested_keys_column.size());
        auto key_type = assert_cast<const DataTypeMap*>(real_type.get())->get_key_type();
        RETURN_IF_ERROR(_resize_row_batch(key_type, nested_keys_column, map_batch->keys.get()));

        // value of map
        const IColumn& nested_values_column = map_column.get_values();
        map_batch->elements->resize(nested_values_column.size());
        auto value_type = assert_cast<const DataTypeMap*>(real_type.get())->get_value_type();
        RETURN_IF_ERROR(
                _resize_row_batch(value_type, nested_values_column, map_batch->elements.get()));
        break;
    }
    case TYPE_ARRAY: {
        auto* list_batch = dynamic_cast<orc::ListVectorBatch*>(orc_col_batch);
        const auto& array_col =
                is_column_nullable(column)
                        ? assert_cast<const ColumnArray&>(
                                  assert_cast<const ColumnNullable&>(column).get_nested_column())
                        : assert_cast<const ColumnArray&>(column);
        const IColumn& nested_column = array_col.get_data();
        list_batch->elements->resize(nested_column.size());
        auto child_type = assert_cast<const DataTypeArray*>(real_type.get())->get_nested_type();
        RETURN_IF_ERROR(_resize_row_batch(child_type, nested_column, list_batch->elements.get()));
    }
    default:
        break;
    }
    return Status::OK();
}

} // namespace doris
