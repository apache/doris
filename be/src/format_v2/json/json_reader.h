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

#pragma once

#include <simdjson/simdjson.h> // IWYU pragma: keep

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "core/custom_allocator.h"
#include "core/data_type_serde/data_type_serde.h"
#include "core/data_type_serde/simdjson_read_context.h"
#include "exprs/json_functions.h"
#include "format_v2/materialized_reader_util.h"
#include "gen_cpp/PlanNodes_types.h"
#include "runtime/runtime_profile.h"

namespace doris {
class Decompressor;
class NewPlainTextLineReader;
class SlotDescriptor;
class IColumn;
} // namespace doris

namespace doris::format::json {

struct TransparentStringHash {
    using is_transparent = void;
    size_t operator()(std::string_view value) const {
        return std::hash<std::string_view> {}(value);
    }
};

struct CaseInsensitiveStringHash {
    using is_transparent = void;
    size_t operator()(std::string_view value) const {
        size_t hash = 1469598103934665603ULL;
        for (const unsigned char c : value) {
            const unsigned char folded = c >= 'A' && c <= 'Z' ? c + ('a' - 'A') : c;
            hash = (hash ^ folded) * 1099511628211ULL;
        }
        return hash;
    }
};

struct CaseInsensitiveStringEqual {
    using is_transparent = void;
    bool operator()(std::string_view lhs, std::string_view rhs) const {
        if (lhs.size() != rhs.size()) return false;
        for (size_t i = 0; i < lhs.size(); ++i) {
            const unsigned char left =
                    lhs[i] >= 'A' && lhs[i] <= 'Z' ? lhs[i] + ('a' - 'A') : lhs[i];
            const unsigned char right =
                    rhs[i] >= 'A' && rhs[i] <= 'Z' ? rhs[i] + ('a' - 'A') : rhs[i];
            if (left != right) return false;
        }
        return true;
    }
};

// FileScannerV2 JSON reader.
//
// JSON files do not carry an embedded physical schema. The v2 table layer still needs a
// file-local schema and FileScanRequest contract, so this reader exposes FE-provided file slots as
// v2 file-local columns and performs JSON parsing/materialization directly in the v2 path.
class JsonReader final : public FileReader {
public:
    // `file_slot_descs` is the FE-planned file schema. JSON has no physical schema, so the reader
    // exposes these slots as synthetic file-local columns and materializes only the columns
    // requested by FileScanRequest.
    JsonReader(std::shared_ptr<io::FileSystemProperties>& system_properties,
               std::unique_ptr<io::FileDescription>& file_description,
               std::shared_ptr<io::IOContext> io_ctx, RuntimeProfile* profile,
               const TFileScanRangeParams* scan_params, const TFileRangeDesc& range,
               const std::vector<SlotDescriptor*>& file_slot_descs,
               TFileCompressType::type range_compress_type = TFileCompressType::UNKNOWN,
               std::optional<TUniqueId> stream_load_id = std::nullopt);
    ~JsonReader() override;

    // Initializes scan attributes and builds the synthetic schema from FE slots.
    Status init(RuntimeState* state) override;
    Status infer_schema(RuntimeState* state, std::vector<ColumnDefinition>* schema) override;
    Status get_schema(std::vector<ColumnDefinition>* file_schema) const override;
    std::unique_ptr<TableColumnMapper> create_column_mapper(
            TableColumnMapperOptions options) const override;
    // Opens the underlying file or stream and binds requested local column ids to output block
    // positions. After this call, `get_block` can be called until it returns eof.
    Status open(std::shared_ptr<FileScanRequest> request) override;
    // Appends rows into `file_block` according to the FileScanRequest order. The block must already
    // contain columns matching the requested positions.
    Status get_block(Block* file_block, size_t* rows, bool* eof) override;
    Status close() override;

#ifdef BE_TEST
    bool TEST_document_in_padding_buffer() const {
        return !_document_view.empty() && _document_view.data() == _padding_buffer.data();
    }
    size_t TEST_padding_buffer_size() const { return _padding_buffer.size(); }
#endif

private:
    FileBlockProjector::Plan _projection_plan;
    void _init_profile() override;
    // A requested column keeps both identities:
    // - `source_index`: index in FE file slots, used for jsonpaths and SerDe lookup.
    // - `block_position`: index in the caller's output block, used for materialization.
    struct RequestedColumn {
        LocalColumnId file_column_id = LocalColumnId::invalid();
        LocalIndex block_position;
        size_t source_index = 0;
        SlotDescriptor* slot_desc = nullptr;
        DataTypeSerDeSPtr serde;
    };

    Status _build_requested_columns(const FileScanRequest& request,
                                    std::vector<RequestedColumn>* columns) const;
    // Reconciles NativeTableReader's split/range descriptor with FileReader's concrete file description.
    void _reset_reader_range();
    Status _open_file_reader(bool need_schema = false);
    Status _filter_rows(Block* block, size_t* rows);
    Status _create_decompressor();
    Status _create_line_reader();
    Status _parse_jsonpath_and_json_root();
    // Reads one logical JSON document: one line, one file range, or one pipe message.
    // Chunked HTTP transfers concatenate their pipe buffers into one document.
    Status _read_one_document(size_t* size, bool* eof);
    Status _read_one_document_from_pipe(size_t* read_size);
    // Grows `_padding_buffer` to hold `size` bytes plus simdjson padding, keeping its contents.
    void _grow_padding_buffer(size_t size);
    // Moves the logical document into a simdjson-padded buffer and creates an ondemand document.
    Status _parse_next_json(size_t* size, bool* eof);
    // Applies json_root and validates the object/array shape required by strip_outer_array.
    Status _extract_json_value(size_t size, bool* eof, bool* is_empty_row);
    Status _append_rows_from_current_value(MutableColumns& columns, bool* is_empty_row, bool* eof);
    Status _append_simple_json_rows(MutableColumns& columns, bool* is_empty_row, bool* eof);
    Status _append_flat_array_jsonpath_rows(MutableColumns& columns, bool* is_empty_row, bool* eof);
    Status _append_nested_jsonpath_row(MutableColumns& columns, bool* is_empty_row, bool* eof);
    Status _set_column_values_from_object(simdjson::ondemand::object* object_value,
                                          MutableColumns& columns, bool* valid);
    Status _has_matching_jsonpath(simdjson::ondemand::object* object_value, bool* matches) const;
    Status _write_columns_by_jsonpath(simdjson::ondemand::object* object_value,
                                      MutableColumns& columns, bool* valid);
    template <bool use_string_cache>
    Status _write_data_to_column(simdjson::ondemand::value& value, const DataTypePtr& type_desc,
                                 IColumn* column_ptr, const std::string& column_name,
                                 const DataTypeSerDeSPtr& serde, bool* valid);
    Status _fill_missing_column(const RequestedColumn& column, IColumn* column_ptr, bool* valid);
    Status _append_null_for_malformed_json(MutableColumns& columns, bool use_lazy_default);
    Status _handle_json_error(const Status& status, MutableColumns& columns, size_t original_rows,
                              bool* is_empty_row, bool use_lazy_default);
    void _truncate_columns_to_rows(MutableColumns& columns, size_t num_rows);
    void _init_column_fill_meta();
    size_t _current_block_bytes(const MutableColumns& columns) const;
    Status _read_batch_documents(MutableColumns& columns, size_t batch_size, size_t max_block_bytes,
                                 bool use_lazy_default);
    Status _read_document_into_columns(MutableColumns& columns, size_t original_rows,
                                       bool use_lazy_default, size_t* doc_size, bool* is_empty_row);
    void _fill_lazy_default_gap(IColumn* column_ptr, size_t column_index, size_t prev_size,
                                size_t target_rows);
    void _flush_lazy_default_columns(MutableColumns& columns, size_t target_rows,
                                     bool finalize_missing_fields);
    size_t _column_index(std::string_view key, size_t key_index);
    bool _is_root_path_for_column(const RequestedColumn& column) const;

    const TFileScanRangeParams* _scan_params = nullptr;
    int64_t _range_mtime = 0;
    std::optional<int64_t> _range_file_size;
    int64_t _range_start = 0;
    int64_t _range_size = 0;
    std::vector<SlotDescriptor*> _source_file_slot_descs;
    DataTypeSerDeSPtrs _source_serdes;
    std::vector<ColumnDefinition> _file_schema;
    RuntimeState* _runtime_state = nullptr;
    TFileCompressType::type _range_compress_type = TFileCompressType::UNKNOWN;
    std::optional<TUniqueId> _stream_load_id;
    std::vector<RequestedColumn> _requested_columns;
    std::unordered_map<std::string, size_t, TransparentStringHash, std::equal_to<>>
            _slot_name_to_index;
    std::unordered_map<std::string, size_t, CaseInsensitiveStringHash, CaseInsensitiveStringEqual>
            _hive_slot_name_to_index;
    std::vector<size_t> _previous_positions;
    // Non-nullable and non-STRING columns that are filled/validated eagerly on each row.
    std::vector<size_t> _eager_missing_col_indices;
    // Nullable STRING columns whose omitted values are deferred and filled via insert_many_defaults.
    std::vector<size_t> _lazy_default_col_indices;
    // Use periodic block byte checks when simple JSON reads only STRING columns (and optional
    // skip_bitmap). Materialized string payload bytes stay bounded by raw JSON text, while fixed
    // per-row column metadata (4B/5B per STRING column and sizeof(BitmapValue) for skip_bitmap)
    // is accumulated via `_periodic_min_row_bytes` so wide sparse tables still trigger checks
    // within the max_block_bytes / 16 cadence (e.g., 10,000 Nullable(STRING) cols at 1 MiB budget
    // add 50 KiB/row and check every 2 rows instead of overshooting to 64 rows).
    bool _use_periodic_byte_budget = false;
    size_t _periodic_min_row_bytes = 0;
    // Flat per-position missing-field masks used in lazy simple-JSON mode to avoid per-cell map lookups.
    std::vector<std::vector<uint8_t>> _lazy_missing_masks;

    RuntimeProfile::Counter* _total_time = nullptr;
    RuntimeProfile::Counter* _open_time = nullptr;
    RuntimeProfile::Counter* _read_document_time = nullptr;
    RuntimeProfile::Counter* _parse_time = nullptr;
    RuntimeProfile::Counter* _materialize_time = nullptr;
    RuntimeProfile::Counter* _filter_time = nullptr;

    io::FileReaderSPtr _physical_file_reader;
    std::unique_ptr<Decompressor> _decompressor;
    std::unique_ptr<NewPlainTextLineReader> _line_reader;
    int64_t _current_offset = 0;
    // Partition-only scans have no file columns, so Block::rows() cannot count their records.
    size_t _logical_rows = 0;
    bool _reader_eof = false;
    bool _skip_first_line = false;
    bool _single_document_read = false;

    std::string _line_delimiter;
    size_t _line_delimiter_length = 0;
    std::string _jsonpaths;
    std::string _json_root;
    bool _read_json_by_line = false;
    bool _strip_outer_array = false;
    bool _num_as_string = false;
    bool _fuzzy_parse = false;
    bool _is_hive_table = false;
    bool _openx_json_ignore_malformed = false;
    TFileCompressType::type _file_compress_type = TFileCompressType::UNKNOWN;

    std::vector<std::vector<JsonPath>> _parsed_jsonpaths;
    std::vector<JsonPath> _parsed_json_root;
    bool _parsed_from_json_root = false;
    DataTypeSerDe::FormatOptions _serde_options;

    // simdjson ondemand values point into `_padding_buffer`, so the buffer must outlive all values
    // created from the current document.
    std::unique_ptr<simdjson::ondemand::parser> _json_parser;
    simdjson::ondemand::document _original_json_doc;
    simdjson::ondemand::value _json_value;
    simdjson::ondemand::array _array;
    simdjson::ondemand::array_iterator _array_iter;
    std::string_view _document_view;
    std::string _padding_buffer;
    size_t _original_doc_size = 0;
    SimdJsonReadContext _simdjson_context;
};

} // namespace doris::format::json
