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

#include <gen_cpp/parquet_types.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/status.h"
#include "core/column/column_string.h"
#include "core/column/column_vector.h"
#include "core/custom_allocator.h"
#include "core/data_type/data_type.h"
#include "core/data_type_serde/parquet_decode_source.h"
#include "exprs/vexpr_fwd.h"
#include "format_v2/parquet/native_schema_desc.h"
#include "format_v2/parquet/reader/direct_predicate.h"
#include "format_v2/parquet/reader/native/common.h"
#include "format_v2/parquet/reader/native/decoder.h"
#include "format_v2/parquet/reader/native/level_decoder.h"
#include "format_v2/parquet/reader/native/page_reader.h"
#include "util/slice.h"

namespace doris {
class BlockCompressionCodec;
class DataTypeSerDe;
struct RawFixedComparisonOperands;
namespace io {
class BufferedStreamReader;
struct IOContext;
} // namespace io

} // namespace doris

namespace doris::format::parquet::native {
using ::doris::ColumnString;

struct ColumnChunkRange {
    size_t offset = 0;
    size_t length = 0;
};

struct ParquetReaderCompat {
    bool parquet_816_padding = false;
    bool data_page_v2_always_compressed = false;
    // Legacy parquet-mr and Arrow writers can under-report null_count.
    bool null_count_trusted = true;
};

ParquetReaderCompat parquet_reader_compat(const std::string& created_by);
Status compute_column_chunk_range(const tparquet::ColumnMetaData& metadata, size_t file_size,
                                  bool parquet_816_padding, ColumnChunkRange* range);
bool validate_offset_index(const tparquet::OffsetIndex& index, const ColumnChunkRange& chunk_range,
                           int64_t data_page_offset, int64_t row_count);
bool can_prepare_page_cache_payload(bool session_cache_enabled, bool storage_cache_disabled,
                                    bool cache_available, bool header_available);
Status validate_uncompressed_page_sizes(const tparquet::PageHeader& header,
                                        tparquet::CompressionCodec::type codec,
                                        bool data_page_v2_always_compressed);
Status validate_fixed_width_page_size(const tparquet::PageHeader& header, int32_t type_length,
                                      level_t max_rep_level, level_t max_def_level,
                                      bool schema_is_required = true);
Status validate_dictionary_page_size(const tparquet::PageHeader& header, int32_t type_length = -1);
Status validate_compressed_page_size(tparquet::CompressionCodec::type codec,
                                     const Slice& compressed_data,
                                     size_t expected_uncompressed_size);

// Bind once per reader consumer so each decoded span can reuse the same operands.
std::optional<RawFixedComparisonOperands> bind_raw_fixed_comparison(const VExpr& expr,
                                                                    const DataTypePtr& data_type,
                                                                    int column_id);

struct ColumnChunkReaderStatistics {
    int64_t decompress_time = 0;
    int64_t decompress_cnt = 0;
    int64_t decode_header_time = 0;
    int64_t decode_value_time = 0;
    int64_t materialization_time = 0;
    int64_t hybrid_selection_batches = 0;
    int64_t hybrid_selection_ranges = 0;
    int64_t hybrid_selection_null_fallback_batches = 0;
    int64_t decode_dict_time = 0;
    int64_t decode_level_time = 0;
    int64_t skip_page_header_num = 0;
    int64_t parse_page_header_num = 0;
    int64_t read_page_header_time = 0;
    int64_t page_read_counter = 0;
    int64_t data_page_read_counter = 0;
    int64_t page_cache_write_counter = 0;
    int64_t page_cache_compressed_write_counter = 0;
    int64_t page_cache_decompressed_write_counter = 0;
    int64_t page_cache_hit_counter = 0;
    int64_t page_cache_missing_counter = 0;
    int64_t page_cache_compressed_hit_counter = 0;
    int64_t page_cache_decompressed_hit_counter = 0;
};

/**
 * Read and decode parquet column data into doris block column.
 * <p>Usage:</p>
 * // Create chunk reader
 * ColumnChunkReader chunk_reader(BufferedStreamReader* reader,
 *                                tparquet::ColumnChunk* column_chunk,
 *                                NativeFieldSchema* fieldSchema);
 * // Initialize chunk reader
 * chunk_reader.init();
 * while (chunk_reader.has_next_page()) {
 *   // Seek to next page header.  Only read and parse the page header, not page data.
 *   chunk_reader.next_page();
 *   // Load data to decoder. Load the page data into underlying container.
 *   // Or, we can call the chunk_reader.skip_page() to skip current page.
 *   chunk_reader.load_page_data();
 *   // Decode values into column or slice.
 *   // Or, we can call chunk_reader.skip_values(num_values) to skip some values.
 *   chunk_reader.materialize_values(column, serde, context, state, selection);
 * }
 */
template <bool IN_COLLECTION, bool OFFSET_INDEX>
class ColumnChunkReader {
public:
    ColumnChunkReader(io::BufferedStreamReader* reader, tparquet::ColumnChunk* column_chunk,
                      NativeFieldSchema* field_schema, const tparquet::OffsetIndex* offset_index,
                      size_t total_row, io::IOContext* io_ctx,
                      const ParquetPageReadContext& page_read_ctx,
                      const ColumnChunkRange* chunk_range = nullptr);
    ~ColumnChunkReader() = default;

    // Initialize chunk reader, will generate the decoder and codec.
    Status init();

    // Whether the chunk reader has a more page to read.
    bool has_next_page() const {
        if constexpr (OFFSET_INDEX) {
            if (_page_reader->has_active_offset_index()) {
                return _page_reader->has_next_page();
            }
        }
        // A nested V1 page can invalidate its offset index after initialization. In that mode the
        // validated byte range may contain writer padding, so logical values—not remaining bytes—
        // are the authoritative chunk boundary.
        return _chunk_parsed_values < _metadata.num_values;
    }

    // Skip some values(will not read and parse) in current page if the values are filtered by predicates.
    // when skip_data = false, the underlying decoder will not skip data,
    // only used when maintaining the consistency of _remaining_num_values.
    Status skip_values(size_t num_values, bool skip_data = true);

    // Load page data into the underlying container,
    // and initialize the repetition and definition level decoder for current page data.
    Status load_page_data();
    Status load_page_data_idempotent() {
        if (_state == DATA_LOADED) {
            return Status::OK();
        }
        return load_page_data();
    }
    // The remaining number of values in current page(including null values). Decreased when reading or skipping.
    uint32_t remaining_num_values() const { return _remaining_num_values; }

    // Apply one logical selection to the encoded page. Decoder advances physical payload cursors;
    // SerDe interprets each selected raw span and materializes the destination Doris column.
    Status materialize_values(MutableColumnPtr& doris_column, const DataTypeSerDe& serde,
                              ParquetDecodeContext& context, ParquetMaterializationState& state,
                              ColumnSelectVector& select_vector);

    Status materialize_flat_numeric(IColumn& values, const DataTypeSerDe& serde,
                                    ParquetDecodeContext& context,
                                    ParquetMaterializationState& state, const uint8_t* nulls,
                                    size_t num_values, size_t num_nulls);

    bool supports_fused_nullable_selection(IColumn& column) const;

    Status materialize_fused_nullable_values(MutableColumnPtr& doris_column,
                                             const DataTypeSerDe& serde,
                                             ParquetDecodeContext& context,
                                             ParquetMaterializationState& state, size_t num_values,
                                             size_t num_nulls, const NullMap& selected_nulls);

    static bool supports_raw_fixed_filter_encoding(tparquet::Encoding::type encoding,
                                                   tparquet::Type::type physical_type) {
        switch (encoding) {
        case tparquet::Encoding::PLAIN:
            return physical_type == tparquet::Type::BOOLEAN ||
                   physical_type == tparquet::Type::INT32 ||
                   physical_type == tparquet::Type::INT64 ||
                   physical_type == tparquet::Type::INT96 ||
                   physical_type == tparquet::Type::FLOAT ||
                   physical_type == tparquet::Type::DOUBLE ||
                   physical_type == tparquet::Type::FIXED_LEN_BYTE_ARRAY;
        case tparquet::Encoding::RLE:
            return physical_type == tparquet::Type::BOOLEAN;
        case tparquet::Encoding::BYTE_STREAM_SPLIT:
            return physical_type == tparquet::Type::INT32 ||
                   physical_type == tparquet::Type::INT64 ||
                   physical_type == tparquet::Type::FLOAT ||
                   physical_type == tparquet::Type::DOUBLE ||
                   physical_type == tparquet::Type::FIXED_LEN_BYTE_ARRAY;
        case tparquet::Encoding::DELTA_BINARY_PACKED:
            return physical_type == tparquet::Type::INT32 || physical_type == tparquet::Type::INT64;
        default:
            return false;
        }
    }

    static bool supports_raw_binary_filter_encoding(tparquet::Encoding::type encoding,
                                                    tparquet::Type::type physical_type) {
        if (physical_type == tparquet::Type::BYTE_ARRAY) {
            return encoding == tparquet::Encoding::PLAIN ||
                   encoding == tparquet::Encoding::DELTA_LENGTH_BYTE_ARRAY ||
                   encoding == tparquet::Encoding::DELTA_BYTE_ARRAY;
        }
        return physical_type == tparquet::Type::FIXED_LEN_BYTE_ARRAY &&
               (encoding == tparquet::Encoding::PLAIN ||
                encoding == tparquet::Encoding::BYTE_STREAM_SPLIT);
    }

    // Evaluate selected fixed-width values and return one keep byte per selected logical row.
    // NULL comparisons are false and therefore never enter the physical consumer; non-null
    // matches are appended to projected_column when requested.
    Status filter_fixed_width_values(const VExprSPtrs& conjuncts, int column_id,
                                     ColumnSelectVector& select_vector, NullMap* selected_nulls,
                                     IColumn::Filter* physical_matches, IColumn* projected_column,
                                     IColumn::Filter* conversion_nulls, IColumn::Filter* row_filter,
                                     const DataTypeSerDe& serde,
                                     const ParquetDecodeContext& decode_context,
                                     bool enable_strict_mode, bool* used_filter,
                                     DirectPredicateExecutionKind* execution_kind);
    bool can_filter_fixed_width_values(const VExprSPtrs& conjuncts, int column_id,
                                       const DataTypeSerDe* serde,
                                       const ParquetDecodeContext* decode_context) const;

    Status filter_dictionary_indices(const IColumn::Filter& dictionary_filter,
                                     ColumnSelectVector& select_vector,
                                     const IColumn* typed_dictionary, IColumn* projected_values,
                                     ColumnInt32* matched_dictionary_ids,
                                     IColumn::Filter* row_filter, size_t* survivor_count,
                                     bool* projected_directly, bool* used_filter);

    // Get the repetition level decoder of current page.
    LevelDecoder& rep_level_decoder() { return _rep_level_decoder; }
    // Get the definition level decoder of current page.
    LevelDecoder& def_level_decoder() { return _def_level_decoder; }

    level_t max_rep_level() const { return _max_rep_level; }
    level_t max_def_level() const { return _max_def_level; }

    Status load_dictionary_page(bool* has_dict);

    // Get page decoder
    Decoder* get_page_decoder() { return _page_decoder; }

    void release_decoder_scratch(size_t max_retained_bytes, bool release_decompress = true) {
        _page_reader->release_scratch(max_retained_bytes);
        for (auto& [encoding, decoder] : _decoders) {
            decoder->release_scratch(max_retained_bytes);
        }
        // Level decoders may batch-convert unsigned RLE values into Doris' signed level_t.
        _rep_level_decoder.release_scratch(max_retained_bytes);
        _def_level_decoder.release_scratch(max_retained_bytes);
        if (_selected_dictionary_indices.capacity() * sizeof(uint32_t) > max_retained_bytes) {
            DorisVector<uint32_t>().swap(_selected_dictionary_indices);
        }
        if (_binary_predicate_refs.capacity() * sizeof(StringRef) > max_retained_bytes) {
            std::vector<StringRef>().swap(_binary_predicate_refs);
        }
        if (_binary_projected_refs.capacity() * sizeof(StringRef) > max_retained_bytes) {
            std::vector<StringRef>().swap(_binary_projected_refs);
        }
        if (release_decompress) {
            release_decompression_scratch(max_retained_bytes);
        }
    }

    bool can_age_decompression_scratch(size_t active_bytes, size_t max_retained_bytes) const {
        if (_decompress_buf_size <= max_retained_bytes ||
            _active_decompress_bytes > _decompress_buf_size / 2) {
            return false;
        }
        if (active_bytes <= max_retained_bytes) {
            return true;
        }
        // Bounded dictionary ID work can push aggregate active size over budget even when
        // the page only needs half of the old decompression allocation.
        if (_current_encoding != tparquet::Encoding::RLE_DICTIONARY || _page_decoder == nullptr) {
            return false;
        }
        const size_t dictionary_bytes = _page_decoder->active_scratch_bytes();
        return dictionary_bytes != 0 && dictionary_bytes <= active_bytes &&
               active_bytes - dictionary_bytes <= max_retained_bytes;
    }

    void release_decompression_scratch(size_t max_retained_bytes) {
        if (_decompress_buf_size > max_retained_bytes) {
            if (_page_uses_decompress_buf) {
                // Keep the request until the page boundary because decoders still point into this
                // allocation; dropping it now would trade retained memory for a use-after-free.
                _decompress_release_pending = true;
                _decompress_release_threshold =
                        std::min(_decompress_release_threshold, max_retained_bytes);
            } else {
                _decompress_buf.reset();
                _decompress_buf_size = 0;
                _decompress_release_pending = false;
                _decompress_release_threshold = std::numeric_limits<size_t>::max();
            }
        }
    }

    size_t retained_decoder_scratch_bytes() const {
        size_t bytes = _decompress_buf_size + _rep_level_decoder.retained_scratch_bytes() +
                       _def_level_decoder.retained_scratch_bytes() +
                       _page_reader->retained_scratch_bytes();
        for (const auto& [encoding, decoder] : _decoders) {
            bytes += decoder->retained_scratch_bytes();
        }
        return bytes + _selected_dictionary_indices.capacity() * sizeof(uint32_t) +
               _binary_predicate_refs.capacity() * sizeof(StringRef) +
               _binary_projected_refs.capacity() * sizeof(StringRef);
    }

    size_t active_decoder_scratch_bytes() const {
        // Only the current encoding is active. Old decoder instances retain reusable capacity but
        // must not make the high-water policy treat their last batch as current working memory.
        return _active_decompress_bytes + _page_reader->active_scratch_bytes() +
               (_page_decoder == nullptr ? 0 : _page_decoder->active_scratch_bytes()) +
               _rep_level_decoder.active_scratch_bytes() +
               _def_level_decoder.active_scratch_bytes() +
               _selected_dictionary_indices.size() * sizeof(uint32_t) +
               _binary_predicate_refs.size() * sizeof(StringRef) +
               _binary_projected_refs.size() * sizeof(StringRef);
    }

    tparquet::Encoding::type current_encoding() const { return _current_encoding; }

    ColumnChunkReaderStatistics& chunk_statistics() {
        _chunk_statistics.decode_header_time = _page_reader->page_statistics().decode_header_time;
        _chunk_statistics.skip_page_header_num =
                _page_reader->page_statistics().skip_page_header_num;
        _chunk_statistics.parse_page_header_num =
                _page_reader->page_statistics().parse_page_header_num;
        _chunk_statistics.read_page_header_time =
                _page_reader->page_statistics().read_page_header_time;
        // PageReader statistics are already cumulative. Snapshot them instead of folding the same
        // totals into the chunk on every FileScannerV2 batch. Cache write counters are owned by
        // ColumnChunkReader because insertion happens after decompression and therefore remain in
        // the chunk accumulator above.
        _chunk_statistics.page_read_counter = _page_reader->page_statistics().page_read_counter;
        _chunk_statistics.data_page_read_counter =
                _page_reader->page_statistics().data_page_read_counter;
        _chunk_statistics.page_cache_hit_counter =
                _page_reader->page_statistics().page_cache_hit_counter;
        _chunk_statistics.page_cache_missing_counter =
                _page_reader->page_statistics().page_cache_missing_counter;
        _chunk_statistics.page_cache_compressed_hit_counter =
                _page_reader->page_statistics().page_cache_compressed_hit_counter;
        _chunk_statistics.page_cache_decompressed_hit_counter =
                _page_reader->page_statistics().page_cache_decompressed_hit_counter;
        return _chunk_statistics;
    }

    Decoder* dictionary_decoder() {
        return _decoders[static_cast<int>(tparquet::Encoding::RLE_DICTIONARY)].get();
    }

    size_t page_start_row() const { return _page_reader->start_row(); }

    size_t page_end_row() const { return _page_reader->end_row(); }

    Status ensure_first_data_page_parsed();
    Status parse_page_header();
    Status next_page();

    Status seek_to_nested_row(size_t left_row);
    // Decode level slots without materializing their values. `read_levels` is the flat-column
    // counterpart of load_page_nested_rows()+fill_def(): both advance definition/repetition and
    // value streams together so a levels-only consumer cannot desynchronize the next data page.
    Status read_levels(size_t num_values, std::vector<level_t>* rep_levels,
                       std::vector<level_t>* def_levels);
    Status skip_nested_values(const std::vector<level_t>& def_levels, size_t start_index = 0);
    Status fill_def(std::vector<level_t>& def_values) {
        auto before_sz = def_values.size();
        auto append_sz = _remaining_def_nums - _remaining_rep_nums;
        def_values.resize(before_sz + append_sz, 0);
        if (max_def_level() != 0) {
            auto ptr = def_values.data() + before_sz;
            const size_t decoded = _def_level_decoder.get_levels(ptr, append_sz);
            if (UNLIKELY(decoded != append_sz)) {
                def_values.resize(before_sz);
                return Status::Corruption(
                        "Parquet definition level stream ended after {} of {} slots", decoded,
                        append_sz);
            }
        }
        _remaining_def_nums -= append_sz;
        return Status::OK();
    }

    Status load_page_nested_rows(std::vector<level_t>& rep_levels, size_t max_rows,
                                 size_t* result_rows, bool* cross_page);
    Status load_cross_page_nested_row(std::vector<level_t>& rep_levels, bool* cross_page);

    Slice get_page_data() const { return _page_data; }
    const Slice& v2_rep_levels() const { return _v2_rep_levels; }
    const Slice& v2_def_levels() const { return _v2_def_levels; }
    ColumnChunkReaderStatistics& statistics() { return chunk_statistics(); }

private:
    enum ColumnChunkReaderState { NOT_INIT, INITIALIZED, HEADER_PARSED, DATA_LOADED, PAGE_SKIPPED };

    Status _ensure_dictionary_page_loaded();
    Status _decode_dict_page();

    void _reserve_decompress_buf(size_t size);
    int32_t _get_type_length();
    void _try_cache_page(const Slice& level_bytes, const Slice& payload, bool decompressed);

    Status _get_uncompressed_levels(const tparquet::DataPageHeaderV2& page_v2, Slice& page_data);
    Status _skip_nested_rows_in_page(size_t num_rows);

    level_t _rep_level_get_next() {
        if constexpr (IN_COLLECTION) {
            return _rep_level_decoder.get_next();
        }
        return 0;
    }

    void _rep_level_rewind_one() {
        if constexpr (IN_COLLECTION) {
            _rep_level_decoder.rewind_one();
        }
    }

    ColumnChunkReaderState _state = NOT_INIT;
    NativeFieldSchema* _field_schema = nullptr;
    const level_t _max_rep_level;
    const level_t _max_def_level;

    io::BufferedStreamReader* _stream_reader = nullptr;
    tparquet::ColumnMetaData _metadata;
    const tparquet::OffsetIndex* _offset_index = nullptr;
    size_t _current_row = 0;
    size_t _total_rows = 0;
    io::IOContext* _io_ctx = nullptr;

    std::unique_ptr<PageReader<IN_COLLECTION, OFFSET_INDEX>> _page_reader;
    BlockCompressionCodec* _block_compress_codec = nullptr;

    ParquetPageReadContext _page_read_ctx;
    ColumnChunkRange _chunk_range;
    bool _has_validated_chunk_range = false;

    LevelDecoder _rep_level_decoder;
    LevelDecoder _def_level_decoder;
    // Parsed headers contribute exactly once. This is a complete physical prefix only while
    // no indexed page has been skipped unverified; otherwise sequential fallback is rejected.
    size_t _chunk_parsed_values = 0;
    // this page remaining rep/def nums
    // if max_rep_level = 0 / max_def_level = 0, this value retail hava value.
    uint32_t _remaining_rep_nums = 0;
    uint32_t _remaining_def_nums = 0;
    // this page remaining values to be processed (for read/skip).
    // need parse this page header.
    uint32_t _remaining_num_values = 0;

    Slice _page_data;
    DorisUniqueBufferPtr<uint8_t> _decompress_buf;
    size_t _decompress_buf_size = 0;
    bool _page_uses_decompress_buf = false;
    size_t _active_decompress_bytes = 0;
    bool _decompress_release_pending = false;
    size_t _decompress_release_threshold = std::numeric_limits<size_t>::max();
    Slice _v2_rep_levels;
    Slice _v2_def_levels;
    bool _dict_checked = false;
    bool _first_data_page_parsed = false;
    bool _skipped_unverified_indexed_page = false;
    bool _has_dict = false;
    bool _nested_row_started = false;
    Decoder* _page_decoder = nullptr;
    std::unique_ptr<Decoder> _empty_value_decoder;
    bool _empty_value_section = false;
    tparquet::Encoding::type _current_encoding = tparquet::Encoding::PLAIN;
    // Map: encoding -> Decoder
    // Plain or Dictionary encoding. If the dictionary grows too big, the encoding will fall back to the plain encoding
    std::unordered_map<int, std::unique_ptr<Decoder>> _decoders;
    NullMap _nullable_selection_nulls;
    // The non-NULL path can retain a full decoded fragment even after compacting a sparse mask.
    // Charge that allocation to the scan's query rather than the process's untracked heap.
    DorisVector<uint32_t> _selected_dictionary_indices;
    std::vector<StringRef> _binary_predicate_refs;
    std::vector<StringRef> _binary_projected_refs;
    ColumnChunkReaderStatistics _chunk_statistics;
};

bool has_dict_page(const tparquet::ColumnMetaData& column);

/// Instantiated once in column_chunk_reader.cpp; suppresses per-TU implicit instantiation.
extern template class ColumnChunkReader<true, true>;
extern template class ColumnChunkReader<true, false>;
extern template class ColumnChunkReader<false, true>;
extern template class ColumnChunkReader<false, false>;

} // namespace doris::format::parquet::native
