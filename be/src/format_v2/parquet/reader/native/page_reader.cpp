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

#include "format_v2/parquet/reader/native/page_reader.h"

#include <fmt/format.h>
#include <gen_cpp/parquet_types.h>
#include <stddef.h>
#include <stdint.h>

#include <algorithm>
#include <limits>
#include <new>
#include <utility>

#include "common/compiler_util.h" // IWYU pragma: keep
#include "common/config.h"
#include "format_v2/parquet/selection_vector.h"
#include "io/fs/buffered_reader.h"
#include "runtime/runtime_profile.h"
#include "runtime/thread_context.h"
#include "storage/cache/page_cache.h"
#include "util/coding.h"
#include "util/defer_op.h"
#include "util/slice.h"
#include "util/thrift_util.h"

namespace doris {
namespace io {
struct IOContext;
} // namespace io
} // namespace doris

namespace doris::format::parquet::native {
static constexpr size_t INIT_PAGE_HEADER_SIZE = 128;

void ParquetPagePins::Plan::add(int64_t start, int64_t end) {
    if (count > 0) {
        auto& last = ranges[count - 1];
        // FileCache downloads aligned blocks. Splitting two misses inside one
        // block would enqueue two tasks for the same bytes.
        const auto block = config::file_cache_each_block_size;
        if (count == ranges.size() || last.end == start ||
            (last.end - 1) / block == start / block) {
            last.end = end;
            return;
        }
    }
    ranges[count++] = {.start = start, .end = end};
}

ParquetPagePins::Plan ParquetPagePins::plan_chunk(
        StoragePageCache& cache, const std::string& file_key, int64_t start, int64_t end,
        const tparquet::OffsetIndex* index,
        std::span<const doris::format::parquet::RowRange> selected) {
    Plan plan;
    if (index && !index->page_locations.empty()) {
        // Locations have already been validated against the chunk by the index loader.
        // A dictionary prefix and the first data header are needed even for a late seek.
        const auto& pages = index->page_locations;
        const int64_t first = pages.front().offset;
        if (pages.size() + (first > start) > _budget.remaining_probes ||
            _budget.remaining_bytes == 0) {
            plan.add(start, end);
        } else {
            auto visit = [&](int64_t offset, int64_t size) {
                if (!_pin_page(cache, file_key, offset, end, size)) {
                    plan.add(offset, offset + size);
                }
            };
            if (first > start) {
                visit(start, first - start);
            }
            size_t row = 0;
            for (size_t i = 0; i < pages.size(); ++i) {
                const auto& page = pages[i];
                if (i > 0 && !selected.empty()) {
                    while (row < selected.size() &&
                           selected[row].start + selected[row].length <= page.first_row_index) {
                        ++row;
                    }
                    if (row == selected.size()) {
                        break;
                    }
                    if (i + 1 < pages.size() &&
                        selected[row].start >= pages[i + 1].first_row_index) {
                        continue;
                    }
                }
                visit(page.offset, page.compressed_page_size);
            }
        }
    } else {
        // Without an index only the resident prefix is traversable. At the
        // first hole, retain the prefix and schedule the entire unknown suffix.
        for (int64_t pos = start; pos < end;) {
            const int64_t span = _pin_page(cache, file_key, pos, end, 0);
            if (span == 0) {
                plan.add(pos, end);
                break;
            }
            pos += span;
        }
    }
    _stats.skipped_bytes += end - start;
    for (size_t i = 0; i < plan.count; ++i) {
        _stats.skipped_bytes -= plan.ranges[i].end - plan.ranges[i].start;
    }
    _stats.fallback_chunks += plan.count != 0;
    return plan;
}

int64_t ParquetPagePins::_pin_page(StoragePageCache& cache, const std::string& file_key,
                                   int64_t offset, int64_t end, int64_t span) {
    if (_budget.remaining_probes == 0 || _budget.remaining_bytes == 0 ||
        config::disable_storage_page_cache) {
        return 0;
    }
    --_budget.remaining_probes;
    ++_stats.probes;
    // Retaining the ordinary lookup handle pins the exact object. This counts
    // as a cache access even if the scan later skips the page or stops early.
    PageCacheHandle handle;
    try {
        // Optional read-ahead must leave the query's GC wait available to the
        // decoder if its tracked map allocation hits the memory limit.
        auto& memory = *thread_context()->thread_mem_tracker_mgr;
        const bool wait_gc = memory.wait_gc();
        memory.disable_wait_gc();
        ++enable_thread_catch_bad_alloc;
        Defer restore([&] {
            --enable_thread_catch_bad_alloc;
            if (wait_gc) {
                memory.enable_wait_gc();
            }
        });
        if (!cache.lookup({file_key, cast_set<size_t>(end), offset}, &handle,
                          segment_v2::DATA_PAGE)) {
            return 0;
        }
        const Slice data = handle.data();
        if (data.size > _budget.remaining_bytes) {
            ++_stats.abandoned_pages;
            return 0;
        }
        if (span == 0) {
            // Cached payloads can be decompressed. Only the serialized size
            // from the header locates the next key without an OffsetIndex.
            SCOPED_RAW_TIMER(&_stats.header_decode_ns);
            tparquet::PageHeader header;
            auto header_size = cast_set<uint32_t>(data.size);
            if (!deserialize_thrift_msg(reinterpret_cast<const uint8_t*>(data.data), &header_size,
                                        true, &header)
                         .ok() ||
                header_size == 0 || header.compressed_page_size < 0 ||
                static_cast<int64_t>(header_size) + header.compressed_page_size > end - offset) {
                ++_stats.abandoned_pages;
                return 0;
            }
            span = static_cast<int64_t>(header_size) + header.compressed_page_size;
        }
        _pages.try_emplace(std::make_pair(end, offset), std::move(handle));
        _budget.remaining_bytes -= data.size;
        return span;
    } catch (const Exception& e) {
        if (e.code() != ErrorCode::MEM_ALLOC_FAILED) {
            throw;
        }
    } catch (const std::bad_alloc&) {
    }
    _stats.abandoned_pages += handle.cache() != nullptr;
    _budget.remaining_probes = 0;
    return 0;
}

uint64_t ParquetPagePins::next_pinned_offset(uint64_t end, uint64_t offset) const {
    auto it = _pages.upper_bound({end, offset});
    return it != _pages.end() && it->first.first == end ? it->first.second : end;
}

void ParquetPagePins::release_before(uint64_t end, uint64_t offset) {
    auto it = _pages.lower_bound({end, 0});
    while (it != _pages.end() && it->first.first == end && it->first.second < offset) {
        it = _pages.erase(it);
    }
}

bool ParquetPagePins::take(uint64_t end, uint64_t offset, PageCacheHandle* handle) {
    // Indexed navigation can advance past pages without parsing their headers.
    release_before(end, offset);
    auto it = _pages.find({end, offset});
    if (it == _pages.end()) {
        return false;
    }
    *handle = std::move(it->second);
    _pages.erase(it);
    return true;
}

template <bool IN_COLLECTION, bool OFFSET_INDEX>
Status PageReader<IN_COLLECTION, OFFSET_INDEX>::_validate_page_header(uint32_t header_size) const {
    if (UNLIKELY(_cur_page_header.compressed_page_size < 0 ||
                 _cur_page_header.uncompressed_page_size < 0)) {
        return Status::Corruption("Parquet page has a negative compressed or uncompressed size");
    }
    if (UNLIKELY(header_size > _end_offset - _offset ||
                 static_cast<uint64_t>(_cur_page_header.compressed_page_size) >
                         _end_offset - _offset - header_size)) {
        // Sizes are untrusted signed Thrift fields and must fit the column chunk before arithmetic.
        return Status::Corruption("Parquet page payload exceeds its column chunk");
    }

    const bool has_v1 = _cur_page_header.__isset.data_page_header;
    const bool has_v2 = _cur_page_header.__isset.data_page_header_v2;
    const bool has_dictionary = _cur_page_header.__isset.dictionary_page_header;
    const bool has_index = _cur_page_header.__isset.index_page_header;
    bool matching_layout = false;
    switch (_cur_page_header.type) {
    case tparquet::PageType::DATA_PAGE:
        matching_layout = has_v1 && !has_v2 && !has_dictionary && !has_index;
        break;
    case tparquet::PageType::DATA_PAGE_V2:
        matching_layout = has_v2 && !has_v1 && !has_dictionary && !has_index;
        break;
    case tparquet::PageType::DICTIONARY_PAGE:
        matching_layout = has_dictionary && !has_v1 && !has_v2 && !has_index;
        break;
    case tparquet::PageType::INDEX_PAGE:
        matching_layout = has_index && !has_v1 && !has_v2 && !has_dictionary;
        break;
    default:
        // Forward-compatible auxiliary pages have no known page-specific member. Their bounded
        // payload can be skipped safely; accepting a known member here would let the enum and
        // decoder layout disagree.
        matching_layout = !has_v1 && !has_v2 && !has_dictionary && !has_index;
        break;
    }
    if (UNLIKELY(!matching_layout)) {
        // The type discriminant owns the only valid union member. Guessing from an optional header
        // lets a malformed page use one layout for validation and another for decoding.
        return Status::Corruption("Parquet page type does not match its page-header layout");
    }

    if (_cur_page_header.type == tparquet::PageType::DATA_PAGE_V2) {
        const auto& v2 = _cur_page_header.data_page_header_v2;
        if (UNLIKELY(v2.num_values < 0 || v2.num_rows < 0 || v2.num_nulls < 0 ||
                     v2.repetition_levels_byte_length < 0 ||
                     v2.definition_levels_byte_length < 0)) {
            return Status::Corruption("Parquet data page v2 has negative counts or level sizes");
        }
        if (UNLIKELY(v2.num_nulls > v2.num_values || v2.num_rows > v2.num_values)) {
            return Status::Corruption(
                    "Parquet data page v2 null or row count exceeds its value count");
        }
        const uint64_t level_bytes = static_cast<uint64_t>(v2.repetition_levels_byte_length) +
                                     static_cast<uint64_t>(v2.definition_levels_byte_length);
        if (UNLIKELY(level_bytes > static_cast<uint64_t>(_cur_page_header.compressed_page_size) ||
                     level_bytes >
                             static_cast<uint64_t>(_cur_page_header.uncompressed_page_size))) {
            return Status::Corruption("Parquet data page v2 level bytes exceed the page payload");
        }
    } else if (_cur_page_header.type == tparquet::PageType::DATA_PAGE &&
               UNLIKELY(_cur_page_header.data_page_header.num_values < 0)) {
        return Status::Corruption("Parquet data page has a negative value count");
    } else if (_cur_page_header.type == tparquet::PageType::DICTIONARY_PAGE &&
               UNLIKELY(_cur_page_header.dictionary_page_header.num_values < 0)) {
        return Status::Corruption("Parquet dictionary page has a negative value count");
    }
    return Status::OK();
}

template <bool IN_COLLECTION, bool OFFSET_INDEX>
PageReader<IN_COLLECTION, OFFSET_INDEX>::PageReader(io::BufferedStreamReader* reader,
                                                    io::IOContext* io_ctx, uint64_t offset,
                                                    uint64_t length, size_t total_rows,
                                                    const tparquet::ColumnMetaData& metadata,
                                                    const ParquetPageReadContext& page_read_ctx,
                                                    const tparquet::OffsetIndex* offset_index)
        : _reader(reader),
          _io_ctx(io_ctx),
          _offset(offset),
          _start_offset(offset),
          _end_offset(offset + length),
          _total_rows(total_rows),
          _metadata(metadata),
          _page_read_ctx(page_read_ctx),
          _offset_index(offset_index) {
    _next_header_offset = _offset;
    _state = INITIALIZED;
    _page_cache_key_builder.init(_page_read_ctx.page_cache_file_key);

    if constexpr (OFFSET_INDEX) {
        _end_row = _offset_index != nullptr && _offset_index->page_locations.size() >= 2
                           ? _offset_index->page_locations[1].first_row_index
                           : _total_rows;
    }
}

template <bool IN_COLLECTION, bool OFFSET_INDEX>
void PageReader<IN_COLLECTION, OFFSET_INDEX>::_reconcile_offset_index_location(
        uint64_t header_offset, uint32_t header_size) {
    if constexpr (!OFFSET_INDEX) {
        return;
    }
    if (_offset_index == nullptr || _page_index >= _offset_index->page_locations.size()) {
        return;
    }
    const auto& location = _offset_index->page_locations[_page_index];
    const bool data_page = _cur_page_header.type == tparquet::PageType::DATA_PAGE ||
                           _cur_page_header.type == tparquet::PageType::DATA_PAGE_V2;
    // OffsetIndex sizes describe ciphertext on disk. Using the decrypted compressed size
    // drops GCM framing/tag bytes, falsely invalidates the index and loses the seek's row range.
    const uint64_t serialized_size =
            static_cast<uint64_t>(header_size) + static_cast<uint64_t>(_serialized_page_size);
    const bool matches = data_page && location.offset >= 0 && location.compressed_page_size > 0 &&
                         header_offset == static_cast<uint64_t>(location.offset) &&
                         serialized_size == static_cast<uint64_t>(location.compressed_page_size);
    if (!matches && (data_page || (location.offset >= 0 &&
                                   header_offset >= static_cast<uint64_t>(location.offset)))) {
        // OffsetIndex is optional. Once its data-page rectangle disagrees with the serialized
        // page, continue sequentially so a shifted location cannot redirect the next seek.
        _offset_index = nullptr;
    }
}

template <bool IN_COLLECTION, bool OFFSET_INDEX>
void PageReader<IN_COLLECTION, OFFSET_INDEX>::_update_sequential_row_range() {
    if constexpr (OFFSET_INDEX) {
        if (_offset_index != nullptr) {
            return;
        }
    }
    if (_cur_page_header.type == tparquet::PageType::DATA_PAGE_V2) {
        _end_row = _start_row + _cur_page_header.data_page_header_v2.num_rows;
    } else if constexpr (!IN_COLLECTION) {
        if (_cur_page_header.type == tparquet::PageType::DATA_PAGE) {
            _end_row = _start_row + _cur_page_header.data_page_header.num_values;
        }
    }
}

template <bool IN_COLLECTION, bool OFFSET_INDEX>
Status PageReader<IN_COLLECTION, OFFSET_INDEX>::_try_cached_header(bool* loaded) {
    *loaded = false;
    // Disabling cache lookups must not strand a pin that already replaced remote
    // prefetch. Consume it even after a config change or explicit key erasure.
    PageCacheHandle handle;
    if (!_page_read_ctx.pins || !_page_read_ctx.pins->take(_end_offset, _offset, &handle)) {
        if (!_page_read_ctx.enable_parquet_file_page_cache || config::disable_storage_page_cache ||
            StoragePageCache::instance() == nullptr) {
            return Status::OK();
        }
        if (!StoragePageCache::instance()->lookup(
                    make_page_cache_key(static_cast<int64_t>(_offset)), &handle,
                    segment_v2::DATA_PAGE)) {
            ++_page_statistics.page_cache_missing_counter;
            _page_cache_handle = PageCacheHandle();
            return Status::OK();
        }
    }
    _page_cache_handle = std::move(handle);
    Slice s = _page_cache_handle.data();
    SCOPED_RAW_TIMER(&_page_statistics.decode_header_time);
    auto real_header_size = cast_set<uint32_t>(s.size);
    // Thrift does not clear absent optional fields when reusing an output object.
    _cur_page_header = tparquet::PageHeader {};
    RETURN_IF_ERROR(deserialize_thrift_msg(reinterpret_cast<const uint8_t*>(s.data),
                                           &real_header_size, true, &_cur_page_header));
    RETURN_IF_ERROR(_validate_page_header(real_header_size));
    // Index reconciliation needs this page's disk size on cache hits as well as cold reads.
    _serialized_page_size = _cur_page_header.compressed_page_size;
    _reconcile_offset_index_location(_offset, real_header_size);
    _update_sequential_row_range();
    if (_cur_page_header.type == tparquet::PageType::DATA_PAGE ||
        _cur_page_header.type == tparquet::PageType::DATA_PAGE_V2) {
        ++_page_statistics.data_page_read_counter;
    }
    // Increment page cache counters for a true cache hit on header+payload
    _page_statistics.page_cache_hit_counter += 1;
    // Detect whether the cached payload is compressed or decompressed and record
    bool is_cache_payload_decompressed = should_cache_decompressed(
            &_cur_page_header, _metadata, _page_read_ctx.data_page_v2_always_compressed);

    if (is_cache_payload_decompressed) {
        _page_statistics.page_cache_decompressed_hit_counter += 1;
    } else {
        _page_statistics.page_cache_compressed_hit_counter += 1;
    }

    _is_cache_payload_decompressed = is_cache_payload_decompressed;

    // Save header bytes for later use (e.g., to insert updated cache entries)
    _header_buf.assign(s.data, s.data + real_header_size);
    _last_header_size = real_header_size;
    _page_statistics.parse_page_header_num++;
    _offset += real_header_size;
    _next_header_offset = _offset + _serialized_page_size;
    _state = HEADER_PARSED;
    *loaded = true;
    return Status::OK();
}

template <bool IN_COLLECTION, bool OFFSET_INDEX>
Status PageReader<IN_COLLECTION, OFFSET_INDEX>::_parse_encrypted_header(uint32_t* header_size) {
    const size_t max_size = _end_offset - _offset;
    const size_t max_header_size = config::parquet_header_max_size_mb << 20;
    if (max_size < 4) {
        return Status::Corruption("File encryption [INVALID_MODULE_SIZE]");
    }
    const uint8_t* bytes = nullptr;
    {
        SCOPED_RAW_TIMER(&_page_statistics.read_page_header_time);
        RETURN_IF_ERROR(_reader->read_bytes(&bytes, _offset, 4, _io_ctx));
    }
    const uint64_t encrypted_size = static_cast<uint64_t>(decode_fixed32_le(bytes)) + 4;
    // Bound the prefix before the buffered reader can allocate/read the encrypted header.
    if (encrypted_size > max_size || encrypted_size > max_header_size ||
        encrypted_size > MAX_ENCRYPTED_PARQUET_MODULE_BYTES) {
        return Status::Corruption("File encryption [INVALID_MODULE_SIZE]");
    }
    {
        SCOPED_RAW_TIMER(&_page_statistics.read_page_header_time);
        RETURN_IF_ERROR(_reader->read_bytes(&bytes, _offset, encrypted_size, _io_ctx));
    }
    SCOPED_RAW_TIMER(&_page_statistics.decode_header_time);
    _crypto_dictionary = _metadata.__isset.dictionary_page_offset &&
                         _metadata.dictionary_page_offset < _metadata.data_page_offset &&
                         std::cmp_equal(_offset, _metadata.dictionary_page_offset);
    _crypto_page = _next_crypto_page;
    if constexpr (OFFSET_INDEX) {
        if (_offset_index != nullptr) {
            // An indexed seek from page 0 to page 3 must authenticate physical ordinal 3,
            // rather than the number of headers actually read. Dictionary pages consume no ordinal.
            if (std::cmp_greater(_page_index, std::numeric_limits<int16_t>::max())) {
                return Status::NotSupported("File encryption [ORDINAL_OUT_OF_RANGE]");
            }
            _crypto_page = static_cast<int32_t>(_page_index);
        }
    }
    DorisVector<uint8_t> decrypted;
    RETURN_IF_ERROR(_page_read_ctx.encryption->decrypt_header(
            std::span(bytes, encrypted_size), _crypto_dictionary, _crypto_page, &decrypted));
    uint32_t consumed = 0;
    _cur_page_header = tparquet::PageHeader {};
    RETURN_IF_ERROR(deserialize_crypto_metadata(decrypted, &consumed, &_cur_page_header));
    RETURN_IF_ERROR(validate_crypto_metadata_padding(decrypted, consumed));
    if (_crypto_dictionary != (_cur_page_header.type == tparquet::PageType::DICTIONARY_PAGE)) {
        return Status::Corruption("File encryption [INVALID_PAGE_HEADER]");
    }
    *header_size = static_cast<uint32_t>(encrypted_size);
    return Status::OK();
}

template <bool IN_COLLECTION, bool OFFSET_INDEX>
Status PageReader<IN_COLLECTION, OFFSET_INDEX>::_parse_plaintext_header(const uint8_t** bytes,
                                                                        uint32_t* real_size) {
    const size_t max_size = _end_offset - _offset;
    const size_t max_header_size = config::parquet_header_max_size_mb << 20;
    size_t size = std::min(INIT_PAGE_HEADER_SIZE, max_size);
    while (true) {
        if (UNLIKELY(_io_ctx && _io_ctx->should_stop)) {
            return Status::EndOfFile("stop");
        }
        size = std::min(size, max_size);
        {
            SCOPED_RAW_TIMER(&_page_statistics.read_page_header_time);
            RETURN_IF_ERROR(_reader->read_bytes(bytes, _offset, size, _io_ctx));
        }
        *real_size = cast_set<uint32_t>(size);
        SCOPED_RAW_TIMER(&_page_statistics.decode_header_time);
        // Reset on every retry as partial deserialization may leave stale optional union fields.
        _cur_page_header = tparquet::PageHeader {};
        auto status = deserialize_thrift_msg(*bytes, real_size, true, &_cur_page_header);
        if (status.ok()) {
            return Status::OK();
        }
        if (_offset + size >= _end_offset || *real_size > max_header_size) {
            return Status::IOError(
                    "Failed to deserialize parquet page header. offset: {}, header size: {}, "
                    "end offset: {}, real header size: {}",
                    _offset, size, _end_offset, *real_size);
        }
        size <<= 2;
    }
}

template <bool IN_COLLECTION, bool OFFSET_INDEX>
Status PageReader<IN_COLLECTION, OFFSET_INDEX>::parse_page_header() {
    if (_state == HEADER_PARSED) {
        return Status::OK();
    }
    if (UNLIKELY(_offset < _start_offset || _offset >= _end_offset)) {
        return Status::IOError("Out-of-bounds Access");
    }
    if (UNLIKELY(_offset != _next_header_offset)) {
        return Status::IOError("Wrong header position, should seek to a page header first");
    }
    if (UNLIKELY(_state != INITIALIZED)) {
        return Status::IOError("Should skip or load current page to get next page");
    }
    _page_statistics.page_read_counter += 1;
    bool cached = false;
    RETURN_IF_ERROR(_try_cached_header(&cached));
    if (cached) {
        return Status::OK();
    }
    const uint8_t* bytes = nullptr;
    uint32_t header_size = 0;
    if (_page_read_ctx.encryption != nullptr) {
        RETURN_IF_ERROR(_parse_encrypted_header(&header_size));
    } else {
        RETURN_IF_ERROR(_parse_plaintext_header(&bytes, &header_size));
    }
    RETURN_IF_ERROR(_validate_page_header(header_size));
    _serialized_page_size = _cur_page_header.compressed_page_size;
    if (_page_read_ctx.encryption != nullptr) {
        RETURN_IF_ERROR(_page_read_ctx.encryption->plaintext_size(
                _serialized_page_size, &_cur_page_header.compressed_page_size));
        if (std::cmp_greater(_cur_page_header.uncompressed_page_size,
                             MAX_ENCRYPTED_PARQUET_MODULE_BYTES)) {
            return Status::Corruption("File encryption [INVALID_MODULE_SIZE]");
        }
        RETURN_IF_ERROR(_validate_page_header(header_size));
        if (_cur_page_header.type == tparquet::PageType::DATA_PAGE ||
            _cur_page_header.type == tparquet::PageType::DATA_PAGE_V2) {
            _next_crypto_page = _crypto_page + 1;
        }
    }
    _reconcile_offset_index_location(_offset, header_size);
    _update_sequential_row_range();
    if (_cur_page_header.type == tparquet::PageType::DATA_PAGE ||
        _cur_page_header.type == tparquet::PageType::DATA_PAGE_V2) {
        ++_page_statistics.data_page_read_counter;
    }
    // Encrypted headers and payloads never enter the shared plaintext page cache.
    if (_page_read_ctx.encryption == nullptr) {
        _header_buf.assign(bytes, bytes + header_size);
    }
    _last_header_size = header_size;
    _page_statistics.parse_page_header_num++;
    _offset += header_size;
    _next_header_offset = _offset + _serialized_page_size;
    _state = HEADER_PARSED;
    return Status::OK();
}

template <bool IN_COLLECTION, bool OFFSET_INDEX>
Status PageReader<IN_COLLECTION, OFFSET_INDEX>::get_page_data(Slice& slice) {
    if (UNLIKELY(_state != HEADER_PARSED)) {
        return Status::IOError("Should generate page header first to load current page data");
    }
    if (UNLIKELY(_io_ctx && _io_ctx->should_stop)) {
        return Status::EndOfFile("stop");
    }
    slice.size = _serialized_page_size;
    RETURN_IF_ERROR(_reader->read_bytes(slice, _offset, _io_ctx));
    _offset += slice.size;
    if (_page_read_ctx.encryption != nullptr) {
        RETURN_IF_ERROR(_page_read_ctx.encryption->decrypt_page(
                std::span(reinterpret_cast<const uint8_t*>(slice.data), slice.size),
                _crypto_dictionary, _crypto_page, &_decrypted_page));
        slice = Slice(_decrypted_page.data(), _decrypted_page.size());
        _decrypted_page_active = true;
    }
    _state = DATA_LOADED;
    return Status::OK();
}

template class PageReader<true, true>;
template class PageReader<true, false>;
template class PageReader<false, true>;
template class PageReader<false, false>;

} // namespace doris::format::parquet::native
