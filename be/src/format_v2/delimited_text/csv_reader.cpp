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

#include "format_v2/delimited_text/csv_reader.h"

#include <cstring>
#include <limits>
#include <utility>

#include "core/assert_cast.h"
#include "core/column/column_nullable.h"
#include "core/column/column_string.h"
#include "core/data_type/data_type_string.h"
#include "core/data_type_serde/data_type_string_serde.h"
#include "format/file_reader/new_plain_binary_line_reader.h"
#include "format/file_reader/new_plain_text_line_reader.h"
#include "format_v2/delimited_text/hive_csv_line_reader.h"
#include "format_v2/delimited_text/hive_csv_parser.h"
#include "gen_cpp/internal_service.pb.h"
#include "runtime/descriptors.h"
#include "runtime/runtime_state.h"
#include "util/decompressor.h"
#include "util/utf8_check.h"

namespace doris::format::csv {
namespace {

bool starts_with_at(const Slice& line, size_t pos, const std::string& needle) {
    return !needle.empty() && pos + needle.size() <= line.size &&
           std::memcmp(line.data + pos, needle.data(), needle.size()) == 0;
}

bool is_csv_text_format(TFileFormatType::type format_type) {
    switch (format_type) {
    case TFileFormatType::FORMAT_CSV_PLAIN:
    case TFileFormatType::FORMAT_CSV_GZ:
    case TFileFormatType::FORMAT_CSV_BZ2:
    case TFileFormatType::FORMAT_CSV_LZ4FRAME:
    case TFileFormatType::FORMAT_CSV_LZ4BLOCK:
    case TFileFormatType::FORMAT_CSV_LZOP:
    case TFileFormatType::FORMAT_CSV_SNAPPYBLOCK:
    case TFileFormatType::FORMAT_CSV_DEFLATE:
        return true;
    default:
        return false;
    }
}

} // namespace

CsvReader::CsvReader(std::shared_ptr<io::FileSystemProperties>& system_properties,
                     std::unique_ptr<io::FileDescription>& file_description,
                     std::shared_ptr<io::IOContext> io_ctx, RuntimeProfile* profile,
                     const TFileScanRangeParams* scan_params,
                     const std::vector<SlotDescriptor*>& file_slot_descs,
                     TFileCompressType::type range_compress_type,
                     std::optional<TUniqueId> stream_load_id)
        : DelimitedTextReader(system_properties, file_description, std::move(io_ctx), profile,
                              scan_params, file_slot_descs, range_compress_type,
                              std::move(stream_load_id), "CSV") {}

CsvReader::~CsvReader() = default;

Status CsvReader::_init_format_state() {
    _file_format_type = _scan_params->format_type;
    _file_compress_type =
            _range_compress_type != TFileCompressType::UNKNOWN
                    ? _range_compress_type
                    : (_scan_params->__isset.compress_type ? _scan_params->compress_type
                                                           : TFileCompressType::UNKNOWN);
    if (_file_compress_type == TFileCompressType::UNKNOWN &&
        _file_format_type == TFileFormatType::FORMAT_CSV_PLAIN) {
        // FORMAT_CSV_PLAIN is an uncompressed byte stream even when FE does not fill
        // compress_type. Non-first splits rely on this normalization; otherwise UNKNOWN would be
        // rejected by the split-compressed-file guard in the shared reader base.
        _file_compress_type = TFileCompressType::PLAIN;
    }

    const auto& text_params = _scan_params->file_attributes.text_params;
    _value_separator = text_params.column_separator;
    _line_delimiter = text_params.line_delimiter;
    if (text_params.__isset.enclose) {
        _enclose = text_params.enclose;
    }
    if (text_params.__isset.escape) {
        _escape = text_params.escape;
    }
    _trim_tailing_spaces = _runtime_state != nullptr &&
                           _runtime_state->trim_tailing_spaces_for_external_table_query();
    _options.escape_char = _escape;
    _options.quote_char = _enclose;
    _options.collection_delim =
            text_params.collection_delimiter.empty() ? ',' : text_params.collection_delimiter[0];
    _options.map_key_delim =
            text_params.mapkv_delimiter.empty() ? ':' : text_params.mapkv_delimiter[0];
    if (text_params.__isset.null_format) {
        _options.null_format = text_params.null_format.data();
        _options.null_len = text_params.null_format.length();
    }
    if (_scan_params->file_attributes.__isset.trim_double_quotes) {
        _trim_double_quotes = _scan_params->file_attributes.trim_double_quotes;
    }
    _options.converted_from_string = _trim_double_quotes;
    if (_runtime_state != nullptr) {
        _keep_cr = _runtime_state->query_options().keep_carriage_return;
    }
    if (text_params.__isset.empty_field_as_null) {
        _empty_field_as_null = text_params.empty_field_as_null;
    }
    if (_scan_params->file_attributes.hive_open_csv) {
        // A probe precedes slot planning; a zero OpenCSV field limit would hide every column.
        size_t fields =
                _schema_only ? std::numeric_limits<size_t>::max() : _source_file_slot_descs.size();
        for (int index : _scan_params->column_idxs) {
            fields = std::max(fields, static_cast<size_t>(index) + 1);
        }
        _hive_csv_parser =
                std::make_unique<HiveCsvParser>(_value_separator, _enclose, _escape, fields);
        _options.escape_char = 0;
        _options.converted_from_string = false;
        _options.null_len = 0;
    }
    return Status::OK();
}

Status CsvReader::_create_decompressor() {
    if (_file_compress_type != TFileCompressType::UNKNOWN) {
        return Decompressor::create_decompressor(_file_compress_type, &_decompressor);
    }
    return Decompressor::create_decompressor(_file_format_type, &_decompressor);
}

Status CsvReader::_create_line_reader() {
    _align_split_prefix = false;
    if (is_csv_text_format(_file_format_type)) {
        std::shared_ptr<TextLineReaderContextIf> text_line_reader_ctx;
        if (_hive_csv_parser) {
            text_line_reader_ctx = std::make_shared<HiveCsvLineReaderCtx>();
        } else if (_enclose == 0) {
            text_line_reader_ctx = std::make_shared<PlainTextLineReaderCtx>(
                    _line_delimiter, _line_delimiter.size(), _keep_cr);
            _align_split_prefix = _file_description->range_start_offset != 0;
        } else {
            const size_t col_sep_num =
                    _source_file_slot_descs.size() > 1 ? _source_file_slot_descs.size() - 1 : 0;
            _enclose_reader_ctx = std::make_shared<EncloseCsvLineReaderCtx>(
                    _line_delimiter, _line_delimiter.size(), _value_separator,
                    _value_separator.size(), col_sep_num, _enclose, _escape, _keep_cr,
                    _start_offset == 0);
            text_line_reader_ctx = _enclose_reader_ctx;
        }
        _line_reader = NewPlainTextLineReader::create_unique(
                _profile, _file_reader, _decompressor.get(), std::move(text_line_reader_ctx), _size,
                _start_offset);
        return Status::OK();
    }
    if (_file_format_type == TFileFormatType::FORMAT_PROTO) {
        _line_reader = NewPlainBinaryLineReader::create_unique(_file_reader);
        return Status::OK();
    }
    return Status::InternalError<false>("Unknown CSV format type {}", _file_format_type);
}

Status CsvReader::_validate_line(const Slice& line) {
    if (_file_format_type != TFileFormatType::FORMAT_PROTO && _enable_text_validate_utf8 &&
        !validate_utf8(line.data, line.size)) {
        if (_request != nullptr && _request->reject_invalid_rows) {
            return Status::DataQualityError("Only support csv data in utf8 codec");
        }
        return Status::InternalError<false>("Only support csv data in utf8 codec");
    }
    return Status::OK();
}

void CsvReader::_split_line(const Slice& line) {
    _split_values.clear();
    if (_hive_csv_parser) {
        _hive_csv_parser->parse(line, &_split_values);
        return;
    }
    if (_file_format_type == TFileFormatType::FORMAT_PROTO) {
        auto** row_ptr = reinterpret_cast<PDataRow**>(line.data);
        PDataRow* row = *row_ptr;
        for (const PDataColumn& col : row->col()) {
            _split_values.emplace_back(col.value());
        }
        return;
    }

    const auto append_value = [&](size_t value_start, size_t value_len) {
        while (_trim_tailing_spaces && value_len > 0 &&
               line.data[value_start + value_len - 1] == ' ') {
            --value_len;
        }
        // Preserve structural enclosure until the header or body decoder consumes it.
        _split_values.emplace_back(line.data + value_start, value_len);
    };

    size_t value_start = 0;
    if (_enclose_reader_ctx != nullptr) {
        for (const size_t separator_position : _enclose_reader_ctx->column_sep_positions()) {
            DORIS_CHECK_LE(value_start, separator_position);
            DORIS_CHECK_LE(separator_position, line.size);
            append_value(value_start, separator_position - value_start);
            value_start = separator_position + _value_separator.size();
        }
    } else if (_value_separator.size() == 1) {
        const char separator = _value_separator[0];
        for (size_t i = 0; i < line.size; ++i) {
            if (line.data[i] == separator) {
                append_value(value_start, i - value_start);
                value_start = i + 1;
            }
        }
    } else {
        for (size_t i = 0; i < line.size;) {
            if (starts_with_at(line, i, _value_separator)) {
                append_value(value_start, i - value_start);
                i += _value_separator.size();
                value_start = i;
            } else {
                ++i;
            }
        }
    }
    DORIS_CHECK_LE(value_start, line.size);
    append_value(value_start, line.size - value_start);
}

bool CsvReader::_has_enclosure(const Slice& value) const {
    return !_hive_csv_parser && _file_format_type != TFileFormatType::FORMAT_PROTO &&
           _enclose != 0 && value.size > 1 && value.data[0] == _enclose &&
           value.data[value.size - 1] == _enclose;
}

std::string CsvReader::_decode_header_name(Slice value) const {
    if (!_has_enclosure(value)) {
        return value.to_string();
    }
    value = Slice(value.data + 1, value.size - 2);
    std::string name = value.to_string();
    if (_options.escape_char != 0) {
        size_t len = name.size();
        escape_string_for_csv(name.data(), &len, _options.escape_char, _enclose);
        name.resize(len);
    }
    return name;
}

void CsvReader::_prepare_columns(std::vector<MutableColumnPtr>& columns, size_t batch_size) {
    for (const auto& column : _requested_columns) {
        if (!column.nullable_string_fast_path) {
            continue;
        }
        auto& nullable = assert_cast<ColumnNullable&>(*columns[column.block_position.value()]);
        auto& strings = assert_cast<ColumnString&>(nullable.get_nested_column());
        strings.get_offsets().reserve(strings.size() + batch_size);
        nullable.get_null_map_data().reserve(nullable.size() + batch_size);
    }
}

Status CsvReader::_deserialize_one_cell(const RequestedColumn& column, IColumn* output,
                                        Slice value) {
    DORIS_CHECK(output != nullptr);
    if (_hive_csv_parser && column.file_column_id.value() >= _split_values.size()) {
        return _append_null(output);
    }
    // Missing and normalized empty fields use the configured marker directly.
    if (value.data != _options.null_format && _has_enclosure(value)) {
        const Slice inner(value.data + 1, value.size - 2);
        // Nullable decoding uses the outer quotes to distinguish a literal NULL marker. Let it
        // trim one pair so that four quotes still decode to a single quote.
        const bool decoder_trims_quotes = _enclose == '"' && _trim_double_quotes &&
                                          (column.nullable_string_fast_path ||
                                           (output->is_nullable() && _options.null_len > 0));
        if ((_empty_field_as_null && inner.size == 0) || !decoder_trims_quotes) {
            value = _normalize_value(inner);
        }
    }
    if (column.nullable_string_fast_path) {
        // _prepare_columns validates the concrete types once per batch, after copy-on-write.
        auto& null_column = assert_cast<ColumnNullable&, TypeCheckOnRelease::DISABLE>(*output);
        auto& string_column = assert_cast<ColumnString&, TypeCheckOnRelease::DISABLE>(
                null_column.get_nested_column());
        if (_hive_csv_parser) {
            // Splitting and decoding are one operation for OpenCSV; a second CSV serde pass
            // would unescape literal data and confuse empty strings with missing fields.
            string_column.insert_data(value.data, value.size);
            null_column.get_null_map_data().push_back(0);
            return Status::OK();
        }
        if (_empty_field_as_null && value.size == 0) {
            string_column.insert_default();
            null_column.get_null_map_data().push_back(1);
            return Status::OK();
        }
        // CSV keeps empty-field handling separate from null_format matching. An empty
        // null_format must not turn every empty CSV field into NULL unless FE explicitly sets
        // empty_field_as_null; OpenCSV-compatible tables expect empty fields to stay empty strings.
        const bool quoted = _options.converted_from_string && value.trim_double_quotes();
        if (!quoted && _options.null_len > 0 && value.size == _options.null_len &&
            std::memcmp(value.data, _options.null_format, value.size) == 0) {
            string_column.insert_default();
            null_column.get_null_map_data().push_back(1);
            return Status::OK();
        }
        // Keep the same unescaping as StringSerDe, which always succeeds for CSV strings.
        if (_options.escape_char != 0) {
            escape_string_for_csv(value.data, &value.size, _options.escape_char,
                                  _options.quote_char);
        }
        string_column.insert_data(value.data, value.size);
        null_column.get_null_map_data().push_back(0);
        return Status::OK();
    }
    return column.serde->deserialize_one_cell_from_csv(*output, value, _options);
}

Slice CsvReader::_normalize_value(Slice value) const {
    if (!_hive_csv_parser && _empty_field_as_null && value.size == 0) {
        return Slice(_options.null_format, _options.null_len);
    }
    return value;
}

bool CsvReader::_can_split() const {
    return (_file_compress_type == TFileCompressType::PLAIN) ||
           (_file_compress_type == TFileCompressType::UNKNOWN &&
            _file_format_type == TFileFormatType::FORMAT_CSV_PLAIN);
}

void CsvReader::_on_bom_removed(size_t bom_size) {
    if (_enclose_reader_ctx != nullptr) {
        _enclose_reader_ctx->adjust_column_sep_positions(bom_size);
    }
}

} // namespace doris::format::csv
