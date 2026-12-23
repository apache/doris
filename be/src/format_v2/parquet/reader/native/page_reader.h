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
#include <stdint.h>

#include <array>
#include <memory>
#include <span>
#include <string>
#include <utility>

#include "common/cast_set.h"
#include "common/config.h"
#include "common/status.h"
#include "core/custom_allocator.h"
#include "format_v2/parquet/parquet_crypto.h"
#include "storage/cache/page_cache.h"
#include "util/block_compression.h"
namespace doris {
class BlockCompressionCodec;

namespace io {
class BufferedStreamReader;
struct IOContext;
} // namespace io

} // namespace doris

namespace doris {
namespace io {
class BufferedStreamReader;
struct IOContext;
} // namespace io
struct Slice;
} // namespace doris

namespace doris::format::parquet {
struct RowRange;
}

namespace doris::format::parquet::native {

struct ParquetPagePinBudget {
    // Failed probes count too, so a cold suffix cannot cause unbounded work.
    size_t remaining_bytes = 8 * 1024 * 1024;
    size_t remaining_probes = 128;
};

class ParquetPagePins {
public:
    explicit ParquetPagePins(ParquetPagePinBudget& budget) : _budget(budget) {}
    // The cold ranges are submitted to FileCache. Cap fragmentation on alternating
    // hits and misses, merging the tail into the last request when the cap is reached.
    struct Plan {
        struct Range {
            int64_t start;
            int64_t end;
        };
        std::array<Range, 8> ranges {};
        size_t count = 0;
        void add(int64_t start, int64_t end);
    };

    Plan plan_chunk(StoragePageCache& cache, const std::string& file_key, int64_t start,
                    int64_t end, const tparquet::OffsetIndex* index = nullptr,
                    std::span<const doris::format::parquet::RowRange> selected = {});
    void clear() { _pages.clear(); }
    bool take(uint64_t end, uint64_t offset, PageCacheHandle* handle);
    void release_before(uint64_t end, uint64_t offset);
    uint64_t next_pinned_offset(uint64_t end, uint64_t offset) const;

    // Each stage contributes its scheduling counters once.
    struct Statistics {
        int64_t header_decode_ns = 0;
        int64_t probes = 0;
        int64_t abandoned_pages = 0;
        int64_t fallback_chunks = 0;
        int64_t skipped_bytes = 0;
    };
    const Statistics& statistics() const { return _stats; }

private:
    // Keep only tracked descriptors. Thrift statistics can be larger than the page body.
    using Pages = DorisMap<std::pair<uint64_t, uint64_t>, PageCacheHandle>;
    int64_t _pin_page(StoragePageCache& cache, const std::string& file_key, int64_t offset,
                      int64_t end, int64_t span);
    Pages _pages;
    ParquetPagePinBudget& _budget;
    Statistics _stats;
};

// A predicate on s.a and a deferred projection of s have independent cursors.
// Neither reader may take or discard the other's handles, even for identical offsets.
struct RowGroupPagePins {
    ParquetPagePinBudget budget;
    ParquetPagePins predicate {budget};
    ParquetPagePins output {budget};
};

// Session-level options for parquet page reading/caching.
struct ParquetPageReadContext {
    // A default-constructed context has no stable file identity, so cache lookup must stay off.
    bool enable_parquet_file_page_cache = false;
    std::string page_cache_file_key;
    bool data_page_v2_always_compressed = false;
    std::shared_ptr<ParquetColumnCrypto> encryption;
    ParquetPagePins* pins = nullptr;
    ParquetPageReadContext() = default;
    ParquetPageReadContext(bool enable_parquet_file_page_cache, std::string page_cache_file_key,
                           bool data_page_v2_always_compressed = false,
                           std::shared_ptr<ParquetColumnCrypto> encryption = nullptr)
            : enable_parquet_file_page_cache(enable_parquet_file_page_cache &&
                                             !page_cache_file_key.empty() && encryption == nullptr),
              page_cache_file_key(std::move(page_cache_file_key)),
              data_page_v2_always_compressed(data_page_v2_always_compressed),
              encryption(std::move(encryption)) {}
};

inline bool should_cache_decompressed(const tparquet::PageHeader* header,
                                      const tparquet::ColumnMetaData& metadata,
                                      bool data_page_v2_always_compressed = false) {
    // Data Page V2 declares its payload representation independently of the column codec. A warm
    // hit must never send an explicitly uncompressed cached payload through the codec again.
    if (header->__isset.data_page_header_v2 && !header->data_page_header_v2.is_compressed &&
        !data_page_v2_always_compressed) {
        return true;
    }
    if (header->compressed_page_size <= 0) return true;
    if (metadata.codec == tparquet::CompressionCodec::UNCOMPRESSED) return true;
    if (header->uncompressed_page_size == 0) return true;

    double ratio = static_cast<double>(header->uncompressed_page_size) /
                   static_cast<double>(header->compressed_page_size);
    return ratio <= config::parquet_page_cache_decompress_threshold;
}

class ParquetPageCacheKeyBuilder {
public:
    void init(std::string file_key) { _file_key_prefix = std::move(file_key); }
    StoragePageCache::CacheKey make_key(uint64_t end_offset, int64_t offset) const {
        return StoragePageCache::CacheKey(_file_key_prefix, end_offset, offset);
    }

private:
    std::string _file_key_prefix;
};

/**
 * Use to deserialize parquet page header, and get the page data in iterator interface.
 */
template <bool IN_COLLECTION, bool OFFSET_INDEX>
class PageReader {
public:
    struct PageStatistics {
        int64_t decode_header_time = 0;
        int64_t skip_page_header_num = 0;
        int64_t parse_page_header_num = 0;
        int64_t read_page_header_time = 0;
        int64_t page_cache_hit_counter = 0;
        int64_t page_cache_missing_counter = 0;
        int64_t page_cache_compressed_hit_counter = 0;
        int64_t page_cache_decompressed_hit_counter = 0;
        int64_t page_cache_write_counter = 0;
        int64_t page_cache_compressed_write_counter = 0;
        int64_t page_cache_decompressed_write_counter = 0;
        int64_t page_read_counter = 0;
        int64_t data_page_read_counter = 0;
    };

    PageReader(io::BufferedStreamReader* reader, io::IOContext* io_ctx, uint64_t offset,
               uint64_t length, size_t total_rows, const tparquet::ColumnMetaData& metadata,
               const ParquetPageReadContext& page_read_ctx,
               const tparquet::OffsetIndex* offset_index = nullptr);
    ~PageReader() = default;

    bool has_next_page() const {
        if constexpr (OFFSET_INDEX) {
            if (_offset_index != nullptr) {
                return _page_index + 1 < _offset_index->page_locations.size();
            }
        }
        return _offset < _end_offset;
    }

    Status parse_page_header();

    Status next_page() {
        _page_statistics.skip_page_header_num += _state == INITIALIZED;
        if constexpr (OFFSET_INDEX) {
            if (_offset_index != nullptr) {
                if (UNLIKELY(_page_index + 1 >= _offset_index->page_locations.size())) {
                    return Status::Corruption("Parquet OffsetIndex has no next page location");
                }
                _page_index++;
                _start_row = _offset_index->page_locations[_page_index].first_row_index;
                if (_page_index + 1 < _offset_index->page_locations.size()) {
                    _end_row = _offset_index->page_locations[_page_index + 1].first_row_index;
                } else {
                    _end_row = _total_rows;
                }
                int64_t next_page_offset = _offset_index->page_locations[_page_index].offset;
                _offset = next_page_offset;
                _next_header_offset = next_page_offset;
                _reset_page();
                return Status::OK();
            }
        }

        if (UNLIKELY(_offset == _start_offset)) {
            return Status::Corruption("should parse first page.");
        }
        if (is_header_v2()) {
            _start_row += _cur_page_header.data_page_header_v2.num_rows;
        } else if constexpr (!IN_COLLECTION) {
            _start_row += _cur_page_header.data_page_header.num_values;
        }
        _offset = _next_header_offset;
        _reset_page();

        return Status::OK();
    }

    Status skip_auxiliary_page() {
        if constexpr (OFFSET_INDEX) {
            // OffsetIndex enumerates data pages only, so an auxiliary physical page must not
            // consume a logical page-location entry while advancing to its payload end.
            skip_page_data();
            _reset_page();
            return Status::OK();
        } else {
            return next_page();
        }
    }

    Status dict_next_page() {
        if constexpr (OFFSET_INDEX) {
            _reset_page();
            return Status::OK();
        } else {
            return next_page();
        }
    }

    Status get_page_header(const tparquet::PageHeader** page_header) {
        if (UNLIKELY(_state != HEADER_PARSED)) {
            return Status::InternalError("Page header not parsed");
        }
        *page_header = &_cur_page_header;
        return Status::OK();
    }

    Status get_page_data(Slice& slice);

    void release_scratch(size_t max_retained_bytes) {
        if (_decrypted_page.capacity() <= max_retained_bytes) {
            return;
        }
        if (_decrypted_page_active) {
            // Values and V2 levels can borrow the decrypted body across batches, even after
            // value decompression. Keep a release request until all page views expire.
            _decrypted_release_pending = true;
        } else {
            DorisVector<uint8_t>().swap(_decrypted_page);
        }
    }

    size_t retained_scratch_bytes() const { return _decrypted_page.capacity(); }
    size_t active_scratch_bytes() const {
        return _decrypted_page_active ? _decrypted_page.size() : 0;
    }

    // Skip page data and update offset (used when data is loaded from cache)
    void skip_page_data() {
        if (_state == HEADER_PARSED) {
            _offset = _next_header_offset;
            _state = DATA_LOADED;
        }
    }

    const std::vector<uint8_t>& header_bytes() const { return _header_buf; }
    // header start offset for current page
    int64_t header_start_offset() const {
        return static_cast<int64_t>(_next_header_offset) - static_cast<int64_t>(_last_header_size) -
               static_cast<int64_t>(_serialized_page_size);
    }
    uint64_t file_end_offset() const { return _end_offset; }
    bool cached_decompressed() const {
        return should_cache_decompressed(&_cur_page_header, _metadata,
                                         _page_read_ctx.data_page_v2_always_compressed);
    }

    PageStatistics& page_statistics() { return _page_statistics; }

    bool is_header_v2() { return _cur_page_header.__isset.data_page_header_v2; }

    // Returns whether the current page's cache payload is decompressed
    bool is_cache_payload_decompressed() const { return _is_cache_payload_decompressed; }

    size_t page_value_count() const {
        return _cur_page_header.__isset.data_page_header_v2
                       ? _cur_page_header.data_page_header_v2.num_values
                       : _cur_page_header.data_page_header.num_values;
    }

    size_t start_row() const { return _start_row; }

    size_t end_row() const { return _end_row; }

    void set_sequential_row_start(size_t row) {
        DCHECK(!has_active_offset_index());
        _start_row = row;
        _end_row = row;
    }

    bool has_active_offset_index() const {
        if constexpr (OFFSET_INDEX) {
            return _offset_index != nullptr;
        }
        return false;
    }

    void discard_offset_index() {
        if constexpr (OFFSET_INDEX) {
            _offset_index = nullptr;
        }
    }

    // Accessors for cache handle
    bool has_page_cache_handle() const { return _page_cache_handle.cache() != nullptr; }
    const doris::PageCacheHandle& page_cache_handle() const { return _page_cache_handle; }
    StoragePageCache::CacheKey make_page_cache_key(int64_t offset) const {
        return _page_cache_key_builder.make_key(_end_offset, offset);
    }

private:
    void _reset_page() {
        // An OffsetIndex can jump over pages without ever parsing their headers.
        if (_page_read_ctx.pins) {
            _page_read_ctx.pins->release_before(_end_offset, _offset);
        }
        // Page advancement ends payload/level borrows; dictionary data has already been copied.
        // Header lookup can be disabled for the next page, so it cannot clear the old handle.
        _page_cache_handle = PageCacheHandle();
        _is_cache_payload_decompressed = true;
        _state = INITIALIZED;
        // Keep initialized bytes for reuse: clearing size would make the next resize zero them.
        _decrypted_page_active = false;
        if (_decrypted_release_pending) {
            DorisVector<uint8_t>().swap(_decrypted_page);
            _decrypted_release_pending = false;
        }
    }

    Status _try_cached_header(bool* loaded);
    Status _parse_encrypted_header(uint32_t* header_size);
    Status _parse_plaintext_header(const uint8_t** bytes, uint32_t* real_size);
    Status _validate_page_header(uint32_t header_size) const;
    void _reconcile_offset_index_location(uint64_t header_offset, uint32_t header_size);
    void _update_sequential_row_range();

    enum PageReaderState { INITIALIZED, HEADER_PARSED, DATA_LOADED };
    PageReaderState _state = INITIALIZED;
    PageStatistics _page_statistics;

    io::BufferedStreamReader* _reader = nullptr;
    io::IOContext* _io_ctx = nullptr;
    // current reader offset in file location.
    uint64_t _offset = 0;
    // this page offset in file location.
    uint64_t _start_offset = 0;
    uint64_t _end_offset = 0;
    uint64_t _next_header_offset = 0;
    // current page row range
    size_t _start_row = 0;
    size_t _end_row = 0;
    // total rows in this column chunk
    size_t _total_rows = 0;
    // Column metadata for this column chunk
    const tparquet::ColumnMetaData& _metadata;
    // Session-level parquet page cache options
    ParquetPageReadContext _page_read_ctx;
    // AAD ordinals count data pages only; dictionary pages do not consume ordinal zero.
    int32_t _next_crypto_page = 0;
    int32_t _crypto_page = 0;
    bool _crypto_dictionary = false;
    // A four-byte uncompressed value occupies 36 encrypted bytes. Offsets use 36 while the
    // existing decoder validates header.compressed_page_size=4 against the uncompressed size.
    int32_t _serialized_page_size = 0;
    DorisVector<uint8_t> _decrypted_page;
    bool _decrypted_page_active = false;
    bool _decrypted_release_pending = false;

    // for page index
    size_t _page_index = 0;
    const tparquet::OffsetIndex* _offset_index;

    tparquet::PageHeader _cur_page_header;
    bool _is_cache_payload_decompressed = true;

    // Page cache members
    ParquetPageCacheKeyBuilder _page_cache_key_builder;
    doris::PageCacheHandle _page_cache_handle;
    // stored header bytes when cache miss so we can insert header+payload into cache
    std::vector<uint8_t> _header_buf;
    // last parsed header size in bytes
    uint32_t _last_header_size = 0;
};

template <bool IN_COLLECTION, bool OFFSET_INDEX>
std::unique_ptr<PageReader<IN_COLLECTION, OFFSET_INDEX>> create_page_reader(
        io::BufferedStreamReader* reader, io::IOContext* io_ctx, uint64_t offset, uint64_t length,
        size_t total_rows, const tparquet::ColumnMetaData& metadata,
        const ParquetPageReadContext& ctx, const tparquet::OffsetIndex* offset_index = nullptr) {
    return std::make_unique<PageReader<IN_COLLECTION, OFFSET_INDEX>>(
            reader, io_ctx, offset, length, total_rows, metadata, ctx, offset_index);
}

/// Instantiated once in page_reader.cpp; suppresses per-TU implicit instantiation.
extern template class PageReader<true, true>;
extern template class PageReader<true, false>;
extern template class PageReader<false, true>;
extern template class PageReader<false, false>;

} // namespace doris::format::parquet::native
