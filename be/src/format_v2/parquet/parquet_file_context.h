// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//   http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <gen_cpp/parquet_types.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/status.h"
#include "format_v2/file_scan_context.h"
#include "format_v2/parquet/native_schema_desc.h"
#include "io/fs/file_reader.h"
#include "util/obj_lru_cache.h"

namespace doris::io {
struct FileDescription;
struct IOContext;
} // namespace doris::io

namespace doris {
class MemTrackerLimiter;
class RuntimeProfile;
class ShardedKVCache;
class TFileEncryptionInfo;
} // namespace doris

namespace doris::format::parquet {

struct NativeParquetPageIndex;
class ParquetFileCrypto;
class ParquetAdaptiveContext;

struct ParquetLocalReadAhead {
    size_t remaining;
    size_t max_per_column;
};

class AuthenticatedFooterCache;

// V2-owned footer/schema tree. Production planning and decoding consume this object directly;
// Arrow metadata is intentionally not materialized from the serialized footer.
class NativeParquetMetadata {
public:
    NativeParquetMetadata(tparquet::FileMetaData metadata, size_t parsed_size,
                          std::shared_ptr<const ParquetFileCrypto> crypto = nullptr);
    ~NativeParquetMetadata();
    NativeParquetMetadata(const NativeParquetMetadata&) = delete;
    NativeParquetMetadata& operator=(const NativeParquetMetadata&) = delete;

    Status charge_encrypted_footer(const TFileEncryptionInfo& info,
                                   AuthenticatedFooterCache* cache = nullptr,
                                   std::shared_ptr<MemTrackerLimiter> tracker = nullptr,
                                   const SplitPayloadCharge::FooterCache& reclaim = {});

    Status init_schema(bool enable_mapping_timestamp_tz, bool preserve_binary_uuid = false,
                       bool spatial_annotations_as_bytes = false);
    const tparquet::FileMetaData& to_thrift() const { return _metadata; }
    const NativeFieldDescriptor& schema() const { return _schema; }
    const std::shared_ptr<const ParquetFileCrypto>& encryption() const { return _crypto; }
    const std::vector<int64_t>& row_group_first_rows() const { return _row_group_first_rows; }
    size_t estimated_cache_bytes() const;
    size_t get_mem_size() const {
        return _parsed_size + _row_group_first_rows.capacity() * sizeof(int64_t);
    }

private:
    // Admission can run concurrently with eviction. Return the reservation only after
    // the metadata, schema and key owners that it covers have been destroyed.
    struct QueryCharge {
        std::shared_ptr<MemTrackerLimiter> tracker;
        int64_t bytes = 0;
        ~QueryCharge();
    } _query_charge;
    tparquet::FileMetaData _metadata;
    NativeFieldDescriptor _schema;
    std::vector<int64_t> _row_group_first_rows;
    size_t _parsed_size = 0;
    std::shared_ptr<const ParquetFileCrypto> _crypto;
};

// Physical children of one parent split share immutable footer metadata and synchronized adaptive
// hints. Every ParquetReader still owns its file, page-index, merge-reader, and row-group state.
struct ParquetSharedFileContext final : public FileContext {
    std::string file_identity;
    bool has_stable_identity = false;
    const NativeParquetMetadata* metadata = nullptr;
    std::shared_ptr<const NativeParquetMetadata> metadata_owner;
    ObjLRUCache::CacheHandle metadata_cache_handle;
    // Predicate-keyed adaptive state is shared only by children of one parent split.
    std::shared_ptr<ParquetAdaptiveContext> adaptive_scan_context;
};

struct ParquetPageCacheRange {
    int64_t offset = 0;
    int64_t size = 0;

    int64_t end_offset() const { return offset + size; }
};

struct ParquetPageCacheStats {
    int64_t read_count = 0;
    int64_t write_count = 0;
    int64_t compressed_write_count = 0;
    int64_t hit_count = 0;
    int64_t miss_count = 0;
    int64_t compressed_hit_count = 0;
};

namespace detail {

inline constexpr int64_t MAX_SERIALIZED_PARQUET_INDEX_BYTES = 64LL << 20;

Status validate_native_footer_size(uint32_t serialized_size, size_t file_size);

std::string build_native_file_cache_key(std::string_view fs_name, std::string_view path,
                                        int64_t description_mtime, int64_t reader_mtime,
                                        int64_t description_file_size, int64_t reader_file_size,
                                        bool is_immutable);

bool is_serialized_index_range_safe(size_t file_size, int64_t offset, int64_t length);

bool is_serialized_index_span_safe(int64_t span_offset, int64_t span_end);

// Keep only byte ranges that are safe to hand to FileReader implementations. Parquet metadata is
// expected to contain non-negative offsets and positive compressed sizes, but tests and corrupted
// footers can still feed invalid values. Example: [100, 64) is kept, while [-1, 64), [100, 0) and
// an offset+size overflow are ignored.
std::vector<ParquetPageCacheRange> valid_prefetch_ranges(
        const std::vector<ParquetPageCacheRange>& ranges);

// Average projected column-chunk size for one row group. V2 uses this signal to decide whether the
// row group is dominated by small random IOs before installing MergeRangeFileReader. Example:
// chunks of 512KB and 1MB average below SMALL_IO and are good merge-reader candidates, while two
// 8MB chunks should stay on the raw random-access reader.
size_t average_prefetch_range_size(const std::vector<ParquetPageCacheRange>& ranges);

// Decide whether native data-page ReadAt() should be routed through MergeRangeFileReader for the
// current row group. This is intentionally stricter than the background warm-up path:
// - no valid projected chunks -> nothing to merge;
// - in-memory file readers already avoid remote random IO;
// - average chunk size >= MergeRangeFileReader::SMALL_IO would make merged reading wasteful.
bool should_use_merge_range_reader(const std::vector<ParquetPageCacheRange>& ranges,
                                   size_t avg_io_size, bool is_in_memory_reader);

// HTTP range servers may reject an overlong range near EOF even after accepting the capability
// probe. Staging a bounded small HTTP object also turns all native page reads into memory copies.
bool should_stage_small_http_file(std::string_view path, size_t file_size,
                                  size_t in_memory_file_size);

} // namespace detail

struct ParquetFileContext {
    // Native metadata, index, and data-page paths share Doris' FileReader without transferring
    // ownership to an external metadata tree.
    io::FileReaderSPtr native_file;
    // Row-group-scoped view of native_file. Small remote chunks can use MergeRangeFileReader;
    // local files, in-memory files and large chunks keep native_file.
    io::FileReaderSPtr native_row_group_file;
    io::IOContext* native_io_ctx = nullptr;
    // V2-owned Thrift footer/schema used to construct native page/encoding readers. The shared
    // parent context owns either the parsed value or its process-cache handle.
    const NativeParquetMetadata* native_metadata = nullptr;
    std::shared_ptr<const ParquetSharedFileContext> shared_file_context;
    int64_t native_footer_read_calls = 0;
    int64_t native_footer_cache_hits = 0;
    bool native_page_cache_enabled = false;
    std::string native_page_cache_file_key;
    // Set once after the logical file schema is built. Per-request planning uses this guard so
    // ordinary files never enter Variant projection or shredded-statistics paths.
    bool contains_variant = false;

    Status open(io::FileReaderSPtr input_file_reader, io::IOContext* io_ctx, bool enable_page_cache,
                const io::FileDescription& file_description,
                bool enable_mapping_timestamp_tz = false, bool preserve_binary_uuid = false,
                const TFileEncryptionInfo* encryption_info = nullptr,
                std::shared_ptr<const FileContext> file_context = nullptr,
                bool spatial_annotations_as_bytes = false, ShardedKVCache* scan_cache = nullptr,
                std::shared_ptr<SplitPayloadCharge> footer_charge = nullptr);
    bool can_refine_physical_splits() const;
    Status load_native_offset_indexes(
            int row_group_id, const std::unordered_set<int>& leaf_column_ids,
            std::unordered_map<int, tparquet::OffsetIndex>* offset_indexes) const;
    Status load_native_page_indexes(int row_group_id,
                                    const std::unordered_set<int>& leaf_column_ids,
                                    std::unordered_map<int, NativeParquetPageIndex>* page_indexes,
                                    int64_t* read_time = nullptr,
                                    int64_t* parse_time = nullptr) const;
    // Best-effort asynchronous warm-up for Parquet column chunks. This only has an effect when
    // the underlying Doris file reader is a CachedRemoteFileReader; other readers keep the same
    // random-access behavior and simply skip prefetch.
    void prefetch_ranges(const std::vector<ParquetPageCacheRange>& ranges,
                         const io::IOContext* io_ctx);
    // Install the row-group-scoped MergeRangeFileReader on the native data-page path. Dictionary
    // probes must run before this method because their native ReadAt order is independent of the
    // sequential projected chunk ranges consumed by MergeRangeFileReader.
    bool set_native_random_access_ranges(const std::vector<ParquetPageCacheRange>& ranges,
                                         size_t avg_io_size, RuntimeProfile* profile,
                                         int64_t merge_read_slice_size);
    // Only local execution readers share this read-ahead budget. Zero keeps page-sized reads.
    // The ranges come from validated physical chunks in the current projection.
    std::optional<ParquetLocalReadAhead> local_read_ahead_budget(
            const std::vector<ParquetPageCacheRange>& ranges, int64_t merge_read_slice_size) const;
    bool is_local_file() const;
    const io::FileReaderSPtr& native_data_file() const {
        return native_row_group_file != nullptr ? native_row_group_file : native_file;
    }
    // Restore native ReadAt() to the base Doris file reader and flush merge-reader counters.
    void reset_random_access_ranges();
    ParquetPageCacheStats page_cache_stats() const;
    Status close();
};

} // namespace doris::format::parquet
