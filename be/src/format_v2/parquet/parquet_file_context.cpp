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

#include "format_v2/parquet/parquet_file_context.h"

#include <fmt/format.h>
#include <openssl/evp.h>

#include <algorithm>
#include <cstring>
#include <exception>
#include <limits>
#include <string_view>
#include <utility>

#include "common/cast_set.h"
#include "common/check.h"
#include "common/config.h"
#include "format/format_common.h"
#include "format_v2/parquet/parquet_crypto.h"
#include "format_v2/parquet/parquet_scan.h"
#include "format_v2/parquet/parquet_statistics.h"
#include "format_v2/parquet/reader/native/column_chunk_reader.h"
#include "gen_cpp/PlanNodes_types.h"
#include "io/cache/cached_remote_file_reader.h"
#include "io/file_factory.h"
#include "io/fs/buffered_reader.h"
#include "io/fs/file_meta_cache.h"
#include "io/fs/file_reader.h"
#include "io/fs/local_file_reader.h"
#include "io/fs/tracing_file_reader.h"
#include "io/io_common.h"
#include "runtime/exec_env.h"
#include "runtime/memory/mem_tracker_limiter.h"
#include "runtime/memory/thread_mem_tracker_mgr.h"
#include "runtime/thread_context.h"
#include "util/coding.h"
#include "util/lru_cache.h"
#include "util/slice.h"
#include "util/thrift_util.h"
#include "util/time.h"

namespace doris::format::parquet {

constexpr size_t V2_PARQUET_FOOTER_SIZE = 8;

NativeParquetMetadata::NativeParquetMetadata(tparquet::FileMetaData metadata, size_t parsed_size,
                                             std::shared_ptr<const ParquetFileCrypto> crypto)
        : _metadata(std::move(metadata)),
          _row_group_first_rows(_metadata.row_groups.size()),
          _parsed_size(parsed_size),
          _crypto(std::move(crypto)) {
    ExecEnv::GetInstance()->parquet_meta_tracker()->consume(get_mem_size());
}

NativeParquetMetadata::~NativeParquetMetadata() {
    if (!_query_charge.tracker) {
        ExecEnv::GetInstance()->parquet_meta_tracker()->release(get_mem_size());
    } else if (_crypto) {
        // An evicting scanner may hold a reservation for its next batch. Do not
        // fold another reader's map-node refunds into that private reservation.
        SCOPED_INIT_THREAD_CONTEXT();
        auto* manager = thread_context()->thread_mem_tracker_mgr.get();
        auto reserved = manager->take_reserved_memory();
        _crypto.reset();
        manager->flush_untracked_mem();
        manager->adopt_reserved_memory(std::move(reserved));
    }
}

NativeParquetMetadata::QueryCharge::~QueryCharge() {
    if (tracker) {
        tracker->release(bytes);
    }
}

// Estimate the shared key object and its control block separately from the
// ordered-map node. Only the latter is accounted by the active DorisAllocator.
static size_t retained_key_bytes(const TFileEncryptionInfo& info, bool include_nodes) {
    constexpr size_t KEY_OWNER_BYTES = 64;
    constexpr size_t MAP_NODE_BYTES = 64;
    size_t bytes = KEY_OWNER_BYTES + info.key.size() + info.aad_prefix.size();
    for (const auto& entry : info.column_keys) {
        bytes += KEY_OWNER_BYTES + entry.second.size() + (include_nodes ? MAP_NODE_BYTES : 0);
    }
    return bytes;
}

Status NativeParquetMetadata::charge_encrypted_footer(const TFileEncryptionInfo& info,
                                                      std::shared_ptr<MemTrackerLimiter> tracker) {
    // TopN reopens the file on an RPC worker whose own tracker outlives the query.
    SCOPED_INIT_THREAD_CONTEXT();
    const auto& allocator_tracker =
            thread_context()->thread_mem_tracker_mgr->limiter_mem_tracker_sptr();
    if (!tracker) {
        tracker = allocator_tracker;
    }
    // INSERT SELECT scans use the load limiter even when reading the same encrypted source.
    if (!tracker || (tracker->type() != MemTrackerLimiter::Type::QUERY &&
                     tracker->type() != MemTrackerLimiter::Type::LOAD)) {
        return Status::OK();
    }
    // Publish the previous split's buffered frees even for a footer without column keys.
    if (tracker == allocator_tracker) {
        thread_context()->thread_mem_tracker_mgr->flush_untracked_mem();
    }
    // A phase-two worker allocates the map on its own limiter. Include those nodes
    // in the query reservation only when its allocator has not already counted them.
    _query_charge.bytes =
            estimated_cache_bytes() + retained_key_bytes(info, tracker != allocator_tracker);
    if (!tracker->try_consume(_query_charge.bytes)) {
        return Status::MemoryLimitExceeded("Cannot retain {} bytes of encrypted Parquet metadata",
                                           _query_charge.bytes);
    }
    _query_charge.tracker = std::move(tracker);
    ExecEnv::GetInstance()->parquet_meta_tracker()->release(get_mem_size());
    return Status::OK();
}

size_t NativeParquetMetadata::estimated_cache_bytes() const {
    // Compact Thrift can encode a large vector of native objects in very few bytes. Charge
    // backing capacities separately, reserving the wire bytes twice for variable-length
    // payloads (encrypted chunks can retain both ciphertext and decoded strings).
    size_t bytes = sizeof(*this) + get_mem_size() + _parsed_size;
    auto capacity_bytes = [](const auto& values) { return values.capacity() * sizeof(values[0]); };
    bytes += capacity_bytes(_metadata.schema) + capacity_bytes(_metadata.row_groups) +
             capacity_bytes(_metadata.column_orders) + capacity_bytes(_metadata.key_value_metadata);
    // The native tree also copies names and owns field lookup, type and child nodes.
    for (const auto& field : _metadata.schema) {
        bytes += 2 * sizeof(NativeFieldSchema) + 256 + 6 * field.name.capacity();
    }
    for (const auto& group : _metadata.row_groups) {
        bytes += capacity_bytes(group.columns) + capacity_bytes(group.sorting_columns);
        for (const auto& chunk : group.columns) {
            const auto& column = chunk.meta_data;
            bytes +=
                    capacity_bytes(column.path_in_schema) + capacity_bytes(column.encodings) +
                    capacity_bytes(column.key_value_metadata) +
                    capacity_bytes(column.encoding_stats) +
                    capacity_bytes(column.size_statistics.repetition_level_histogram) +
                    capacity_bytes(column.size_statistics.definition_level_histogram) +
                    capacity_bytes(column.geospatial_statistics.geospatial_types) +
                    capacity_bytes(chunk.crypto_metadata.ENCRYPTION_WITH_COLUMN_KEY.path_in_schema);
        }
    }
    return bytes;
}

Status NativeParquetMetadata::init_schema(bool enable_mapping_timestamp_tz,
                                          bool preserve_binary_uuid,
                                          bool spatial_annotations_as_bytes) {
    _schema.set_enable_mapping_timestamp_tz(enable_mapping_timestamp_tz);
    _schema.set_preserve_binary_uuid(preserve_binary_uuid);
    _schema.set_spatial_annotations_as_bytes(spatial_annotations_as_bytes);
    RETURN_IF_ERROR(_schema.parse_from_thrift(_metadata.schema));
    // Native readers address projected leaves by stable DFS IDs. Assign them only on the private
    // v2 schema object so v1's cached schema lifecycle and numbering remain untouched.
    _schema.assign_ids();
    int64_t next_first_row = 0;
    for (size_t row_group_idx = 0; row_group_idx < _metadata.row_groups.size(); ++row_group_idx) {
        const auto& row_group = _metadata.row_groups[row_group_idx];
        if (row_group.num_rows < 0) {
            return Status::Corruption("Parquet row group {} has negative row count {}",
                                      row_group_idx, row_group.num_rows);
        }
        if (row_group.num_rows > std::numeric_limits<int64_t>::max() - next_first_row) {
            return Status::Corruption("Parquet row counts overflow at row group {}", row_group_idx);
        }
        // Generated children share this immutable prefix through the footer context. Recomputing
        // all prefixes in every exact-row-group child would turn R-way refinement into O(R^2).
        _row_group_first_rows[row_group_idx] = next_first_row;
        next_first_row += row_group.num_rows;
        if (row_group.columns.size() != _schema.physical_fields_size()) {
            // All v2 planners index chunks by the native DFS leaf order, so validate cardinality
            // once before any projection, prefetch, or decoder can perform indexed access.
            return Status::Corruption(
                    "Parquet row group {} has {} column chunks but schema has {} physical fields",
                    row_group_idx, row_group.columns.size(), _schema.physical_fields_size());
        }
        for (size_t column_idx = 0; column_idx < row_group.columns.size(); ++column_idx) {
            const auto& chunk = row_group.columns[column_idx];
            if (!chunk.__isset.meta_data) {
                return Status::Corruption("Parquet row group {} column {} has no metadata",
                                          row_group_idx, column_idx);
            }
            const auto* physical_field = _schema.get_physical_field(column_idx);
            if (chunk.meta_data.type != physical_field->physical_type) {
                return Status::Corruption(
                        "Parquet row group {} column {} physical type {} does not match schema {}",
                        row_group_idx, column_idx, tparquet::to_string(chunk.meta_data.type),
                        tparquet::to_string(physical_field->physical_type));
            }
            if (chunk.meta_data.num_values < 0) {
                return Status::Corruption(
                        "Parquet row group {} column {} has negative value count {}", row_group_idx,
                        column_idx, chunk.meta_data.num_values);
            }
            if (physical_field->repetition_level == 0 &&
                chunk.meta_data.num_values != row_group.num_rows) {
                // A flat leaf contributes one definition-level slot per row, including NULLs.
                // Reject a mismatched footer before metadata COUNT can treat it as cardinality.
                return Status::Corruption(
                        "Parquet row group {} flat column {} has {} values but {} rows",
                        row_group_idx, column_idx, chunk.meta_data.num_values, row_group.num_rows);
            }
        }
    }
    return Status::OK();
}

namespace detail {

Status validate_native_footer_size(uint32_t serialized_size, size_t file_size) {
    if (file_size < V2_PARQUET_FOOTER_SIZE ||
        serialized_size > file_size - V2_PARQUET_FOOTER_SIZE) {
        return Status::Corruption("Parquet v2 footer size {} exceeds file size {}", serialized_size,
                                  file_size);
    }
    const size_t metadata_size_limit = static_cast<size_t>(config::parquet_metadata_size_limit);
    if (serialized_size > metadata_size_limit) {
        return Status::Corruption("Parquet v2 footer size {} exceeds metadata limit {}",
                                  serialized_size, metadata_size_limit);
    }
    return Status::OK();
}

std::string build_native_file_cache_key(std::string_view fs_name, std::string_view path,
                                        int64_t description_mtime, int64_t reader_mtime,
                                        int64_t description_file_size, int64_t reader_file_size,
                                        bool is_immutable) {
    const int64_t mtime = description_mtime != 0 ? description_mtime : reader_mtime;
    if (mtime == 0 && !is_immutable) {
        // Unknown version is not a stable identity: an overwrite can preserve path and size while
        // changing both footer semantics and page bytes.
        return {};
    }
    const int64_t file_size = description_file_size >= 0 ? description_file_size : reader_file_size;
    return fmt::format("{}::{}::mtime={}::size={}", fs_name, path, mtime, file_size);
}

bool is_serialized_index_range_safe(size_t file_size, int64_t offset, int64_t length) {
    if (offset < 0 || length <= 0 || length > MAX_SERIALIZED_PARQUET_INDEX_BYTES ||
        static_cast<uint64_t>(offset) > file_size) {
        return false;
    }
    return static_cast<uint64_t>(length) <= file_size - static_cast<uint64_t>(offset);
}

bool is_serialized_index_span_safe(int64_t span_offset, int64_t span_end) {
    return span_offset >= 0 && span_end >= span_offset &&
           span_end - span_offset <= MAX_SERIALIZED_PARQUET_INDEX_BYTES;
}

std::vector<ParquetPageCacheRange> valid_prefetch_ranges(
        const std::vector<ParquetPageCacheRange>& ranges) {
    std::vector<ParquetPageCacheRange> valid_ranges;
    valid_ranges.reserve(ranges.size());
    for (const auto& range : ranges) {
        if (range.offset < 0 || range.size <= 0 ||
            range.offset > std::numeric_limits<int64_t>::max() - range.size) {
            continue;
        }
        valid_ranges.push_back(range);
    }
    return valid_ranges;
}

size_t average_prefetch_range_size(const std::vector<ParquetPageCacheRange>& ranges) {
    const auto valid_ranges = valid_prefetch_ranges(ranges);
    if (valid_ranges.empty()) {
        return 0;
    }
    size_t total_size = 0;
    for (const auto& range : valid_ranges) {
        total_size += static_cast<size_t>(range.size);
    }
    return total_size / valid_ranges.size();
}

bool should_use_merge_range_reader(const std::vector<ParquetPageCacheRange>& ranges,
                                   size_t avg_io_size, bool is_in_memory_reader) {
    return !is_in_memory_reader && !valid_prefetch_ranges(ranges).empty() &&
           avg_io_size < io::MergeRangeFileReader::SMALL_IO;
}

bool should_stage_small_http_file(std::string_view path, size_t file_size,
                                  size_t in_memory_file_size) {
    return file_size <= in_memory_file_size &&
           (path.starts_with("http://") || path.starts_with("https://"));
}

} // namespace detail

namespace {

constexpr uint8_t V2_PARQUET_MAGIC[4] = {'P', 'A', 'R', '1'};
constexpr size_t V2_INITIAL_FOOTER_READ_SIZE = 48 * 1024;

Status parse_native_parquet_footer(io::FileReaderSPtr file,
                                   std::unique_ptr<NativeParquetMetadata>* metadata,
                                   size_t* footer_size, io::IOContext* io_ctx,
                                   bool enable_mapping_timestamp_tz, bool preserve_binary_uuid,
                                   const TFileEncryptionInfo* encryption_info,
                                   bool spatial_annotations_as_bytes) {
    DORIS_CHECK(file != nullptr);
    DORIS_CHECK(metadata != nullptr);
    DORIS_CHECK(footer_size != nullptr);
    const size_t file_size = file->size();
    if (file_size < V2_PARQUET_FOOTER_SIZE) {
        return Status::Corruption("Parquet v2 file is too small for a footer: {}", file_size);
    }

    const size_t tail_size = std::min(file_size, V2_INITIAL_FOOTER_READ_SIZE);
    std::vector<uint8_t> tail(tail_size);
    size_t bytes_read = 0;
    RETURN_IF_ERROR(file->read_at(file_size - tail_size, Slice(tail.data(), tail.size()),
                                  &bytes_read, io_ctx));
    if (bytes_read != tail.size()) {
        return Status::Corruption("Short Parquet v2 footer read: expected {}, got {}", tail.size(),
                                  bytes_read);
    }
    const auto* magic = tail.data() + tail.size() - sizeof(V2_PARQUET_MAGIC);
    const bool encrypted = memcmp(magic, "PARE", 4) == 0;
    if (!encrypted && memcmp(magic, V2_PARQUET_MAGIC, sizeof(V2_PARQUET_MAGIC)) != 0) {
        return Status::Corruption("Invalid Parquet v2 footer magic in {}", file->path().native());
    }
    if (encrypted && encryption_info == nullptr) {
        return Status::InvalidArgument("File encryption [MISSING_KEY]");
    }

    const uint32_t serialized_size =
            decode_fixed32_le(tail.data() + tail.size() - V2_PARQUET_FOOTER_SIZE);
    // Keep the dedicated metadata limit independent of RPC serialization limits, and enforce it
    // before allocation so file-controlled footer sizes cannot create unbounded memory pressure.
    RETURN_IF_ERROR(detail::validate_native_footer_size(serialized_size, file_size));
    if ((encrypted || encryption_info != nullptr) &&
        serialized_size > MAX_ENCRYPTED_PARQUET_MODULE_BYTES) {
        return Status::Corruption("File encryption [INVALID_METADATA_SIZE]");
    }
    std::vector<uint8_t> serialized_metadata(serialized_size);
    if (serialized_size <= tail.size() - V2_PARQUET_FOOTER_SIZE) {
        const auto* metadata_start =
                tail.data() + tail.size() - V2_PARQUET_FOOTER_SIZE - serialized_size;
        memcpy(serialized_metadata.data(), metadata_start, serialized_size);
    } else {
        bytes_read = 0;
        RETURN_IF_ERROR(file->read_at(file_size - V2_PARQUET_FOOTER_SIZE - serialized_size,
                                      Slice(serialized_metadata.data(), serialized_metadata.size()),
                                      &bytes_read, io_ctx));
        if (bytes_read != serialized_metadata.size()) {
            return Status::Corruption("Short Parquet v2 metadata read: expected {}, got {}",
                                      serialized_metadata.size(), bytes_read);
        }
    }

    uint32_t thrift_size = serialized_size;
    tparquet::FileMetaData thrift_metadata;
    std::shared_ptr<ParquetFileCrypto> crypto;
    if (encrypted) {
        tparquet::FileCryptoMetaData crypto_metadata;
        RETURN_IF_ERROR(
                deserialize_crypto_metadata(serialized_metadata, &thrift_size, &crypto_metadata));
        RETURN_IF_ERROR(ParquetFileCrypto::create(*encryption_info, crypto_metadata, &crypto));
        DorisVector<uint8_t> plaintext;
        RETURN_IF_ERROR(crypto->decrypt_footer(std::span(serialized_metadata).subspan(thrift_size),
                                               &plaintext));
        uint32_t consumed = 0;
        RETURN_IF_ERROR(deserialize_crypto_metadata(plaintext, &consumed, &thrift_metadata));
        RETURN_IF_ERROR(validate_crypto_metadata_padding(plaintext, consumed));
    } else if (encryption_info != nullptr) {
        // Parse with bounded containers even before signature verification. A forged plaintext footer
        // must not allocate arbitrary native structures or supply statistics used by pruning.
        uint32_t consumed = 0;
        RETURN_IF_ERROR(
                deserialize_crypto_metadata(serialized_metadata, &consumed, &thrift_metadata));
        if (!thrift_metadata.__isset.encryption_algorithm) {
            return Status::InvalidArgument("File encryption [ENCRYPTED_FOOTER_REQUIRED]");
        }
        tparquet::FileCryptoMetaData crypto_metadata;
        crypto_metadata.__set_encryption_algorithm(thrift_metadata.encryption_algorithm);
        RETURN_IF_ERROR(ParquetFileCrypto::create(*encryption_info, crypto_metadata, &crypto));
        RETURN_IF_ERROR(
                crypto->verify_plaintext_footer(std::span(serialized_metadata).first(consumed),
                                                std::span(serialized_metadata).subspan(consumed)));
    } else {
        RETURN_IF_ERROR(deserialize_thrift_msg(serialized_metadata.data(), &thrift_size, true,
                                               &thrift_metadata));
        if (thrift_metadata.__isset.encryption_algorithm) {
            return Status::InvalidArgument("File encryption [MISSING_KEY]");
        }
    }
    if (crypto != nullptr) {
        size_t column_keys = 0;
        for (size_t row = 0; row < thrift_metadata.row_groups.size(); ++row) {
            auto& group = thrift_metadata.row_groups[row];
            const int ordinal = group.__isset.ordinal ? group.ordinal : static_cast<int>(row);
            for (size_t column = 0; column < group.columns.size(); ++column) {
                column_keys +=
                        group.columns[column].__isset.crypto_metadata &&
                        group.columns[column].crypto_metadata.__isset.ENCRYPTION_WITH_COLUMN_KEY;
                RETURN_IF_ERROR(crypto->decrypt_column_metadata(&group.columns[column], ordinal,
                                                                static_cast<int>(column)));
            }
        }
        RETURN_IF_ERROR(crypto->validate_column_key_count(column_keys));
    }
    auto parsed = std::make_unique<NativeParquetMetadata>(std::move(thrift_metadata),
                                                          serialized_size, std::move(crypto));
    RETURN_IF_ERROR(parsed->init_schema(enable_mapping_timestamp_tz, preserve_binary_uuid,
                                        spatial_annotations_as_bytes));
    *footer_size = V2_PARQUET_FOOTER_SIZE + serialized_size;
    *metadata = std::move(parsed);
    return Status::OK();
}

std::string build_page_cache_file_key(const io::FileReader& file_reader,
                                      const io::FileDescription& file_description) {
    return detail::build_native_file_cache_key(
            file_description.fs_name, file_reader.path().native(), file_description.mtime,
            file_reader.mtime(), file_description.file_size,
            static_cast<int64_t>(file_reader.size()), file_description.is_immutable);
}

} // namespace

bool ParquetFileContext::can_refine_physical_splits() const {
    // InMemoryFileReader lazily owns one whole-file buffer per reader. Publishing children would
    // reload and copy that complete HTTP object once per child, so keep its initialized reader.
    return native_file != nullptr &&
           typeid_cast<io::InMemoryFileReader*>(native_file.get()) == nullptr;
}

namespace {

Status encryption_cache_fingerprint(const TFileEncryptionInfo& info, std::string* fingerprint) {
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> digest(EVP_MD_CTX_new(),
                                                                   EVP_MD_CTX_free);
    auto number = [&](uint64_t value) {
        return EVP_DigestUpdate(digest.get(), &value, sizeof(value)) == 1;
    };
    auto bytes = [&](std::string_view value) {
        return number(value.size()) &&
               EVP_DigestUpdate(digest.get(), value.data(), value.size()) == 1;
    };
    // Stream the descriptor in place: concatenating a wide column-key map would create another
    // unwiped copy of all DEKs. Presence and length framing distinguish absent/empty fields.
    if (digest == nullptr || EVP_DigestInit_ex(digest.get(), EVP_sha256(), nullptr) != 1 ||
        !number(info.__isset.version) || !number(info.__isset.key) ||
        !number(info.__isset.aad_prefix) || !number(info.__isset.column_keys) ||
        !number(info.version) || !bytes(info.key) || !bytes(info.aad_prefix) ||
        !number(info.column_keys.size())) {
        return Status::InternalError("File encryption [CACHE_IDENTITY_FAILED]");
    }
    for (const auto& [ordinal, key] : info.column_keys) {
        if (!number(ordinal) || !bytes(key)) {
            return Status::InternalError("File encryption [CACHE_IDENTITY_FAILED]");
        }
    }
    unsigned char result[EVP_MAX_MD_SIZE];
    unsigned int length = 0;
    if (EVP_DigestFinal_ex(digest.get(), result, &length) != 1) {
        return Status::InternalError("File encryption [CACHE_IDENTITY_FAILED]");
    }
    fingerprint->assign(reinterpret_cast<const char*>(result), length);
    return Status::OK();
}

struct CachedFooter final : LRUCacheValueBase {
    std::shared_ptr<const NativeParquetMetadata> metadata;
};

} // namespace

Status ParquetFileContext::open(io::FileReaderSPtr input_file_reader, io::IOContext* io_ctx,
                                bool enable_page_cache, const io::FileDescription& file_description,
                                bool enable_mapping_timestamp_tz, bool preserve_binary_uuid,
                                const TFileEncryptionInfo* encryption_info,
                                std::shared_ptr<const FileContext> file_context,
                                bool spatial_annotations_as_bytes, ShardedKVCache* scan_cache,
                                std::shared_ptr<MemTrackerLimiter> footer_tracker) {
    DORIS_CHECK(input_file_reader != nullptr);
    contains_variant = false;
    if (detail::should_stage_small_http_file(input_file_reader->path().native(),
                                             input_file_reader->size(),
                                             config::in_memory_file_size)) {
        // A metadata-cache hit can make the first physical read start inside a tiny HTTP file.
        // Read it from byte zero once so EOF-range quirks cannot make warm scans less reliable
        // than cold scans, while keeping this compatibility policy entirely inside v2.
        native_file = std::make_shared<io::InMemoryFileReader>(std::move(input_file_reader));
    } else {
        native_file = std::move(input_file_reader);
    }
    native_io_ctx = io_ctx;

    // Footer and page bytes must use the same stable identity. In particular, fs_name separates
    // identical HDFS paths from different nameservices, while an unknown mutable version bypasses
    // both caches rather than reusing an overwritten file of the same size.
    auto* meta_cache = ExecEnv::GetInstance()->file_meta_cache();
    auto physical_cache_key = build_page_cache_file_key(*native_file, file_description);
    // Process caches remain plaintext-only. Authenticated reuse belongs to the scan and also
    // identifies its resolved DEKs, so one query's key can never authorize another query.
    auto meta_cache_key = encryption_info == nullptr ? physical_cache_key : std::string();
    const bool has_stable_meta_cache_identity = !meta_cache_key.empty();
    if (has_stable_meta_cache_identity) {
        // The discriminator prevents a v1 metadata value from being cast as the v2-owned type;
        // schema mapping flags participate because they change the cached native schema tree.
        meta_cache_key.append("\0v2", 3);
        meta_cache_key.push_back(static_cast<char>(enable_mapping_timestamp_tz));
        meta_cache_key.push_back(static_cast<char>(preserve_binary_uuid));
        meta_cache_key.push_back(static_cast<char>(spatial_annotations_as_bytes));
    }
    // A child must never consume a context from another physical file. Normalize optional FE
    // identity fields with reader values before validating the parent-provided context.
    const int64_t identity_mtime =
            file_description.mtime != 0 ? file_description.mtime : native_file->mtime();
    const int64_t identity_file_size = file_description.file_size >= 0
                                               ? file_description.file_size
                                               : cast_set<int64_t>(native_file->size());
    const auto identity_path = native_file->path().native();
    std::string file_identity = fmt::format(
            "fs[{}]={}::path[{}]={}::mtime={}::size={}::immutable={}::timestamp_tz={"
            "}::preserve_uuid={}::spatial_as_bytes={}",
            file_description.fs_name.size(), file_description.fs_name, identity_path.size(),
            identity_path, identity_mtime, identity_file_size, file_description.is_immutable,
            enable_mapping_timestamp_tz, preserve_binary_uuid, spatial_annotations_as_bytes);
    file_identity.append("::physical=").append(physical_cache_key);
    if (encryption_info != nullptr) {
        std::string fingerprint;
        RETURN_IF_ERROR(encryption_cache_fingerprint(*encryption_info, &fingerprint));
        file_identity.append("::encrypted=").append(fingerprint);
    } else {
        file_identity.append("::plaintext");
    }
    std::shared_ptr<const FileContext> resolved_context = std::move(file_context);
    if (resolved_context == nullptr) {
        auto loaded = std::make_shared<ParquetSharedFileContext>();
        // Only children of this parent share mutable predicate history. The scan LRU owns
        // immutable metadata alone, so adaptive snapshots cannot grow its retained weight.
        loaded->adaptive_scan_context = std::make_shared<ParquetAdaptiveContext>();
        loaded->file_identity = file_identity;
        // Keep encrypted parents out of row-group refinement: each child would otherwise
        // copy and hash the full per-file column-key map. Scan-local reuse is independent.
        loaded->has_stable_identity = has_stable_meta_cache_identity;
        auto parse = [&](std::unique_ptr<NativeParquetMetadata>* parsed) -> Status {
            size_t native_footer_size = 0;
            auto footer_status = parse_native_parquet_footer(
                    native_file, parsed, &native_footer_size, io_ctx, enable_mapping_timestamp_tz,
                    preserve_binary_uuid, encryption_info, spatial_annotations_as_bytes);
            if (!footer_status.ok()) {
                return footer_status.prepend(fmt::format("Failed to read Parquet footer for '{}': ",
                                                         native_file->path().native()));
            }
            ++native_footer_read_calls;
            if (encryption_info) {
                RETURN_IF_ERROR(
                        (*parsed)->charge_encrypted_footer(*encryption_info, footer_tracker));
            }
            return Status::OK();
        };
        if (encryption_info != nullptr && scan_cache != nullptr && !physical_cache_key.empty()) {
            constexpr uint32_t MAX_FOOTERS = 8;
            auto cache = scan_cache->get<LRUCache>("parquet-authenticated-footers", [] {
                auto lru = std::make_shared<LRUCache>(LRUCacheType::SIZE);
                lru->set_capacity(64ULL << 20);
                lru->set_element_count_capacity(MAX_FOOTERS);
                return lru;
            });
            const CacheKey key(file_identity);
            const auto hash = key.hash(key.data(), key.size(), 0);
            if (auto* handle = cache->lookup(key, hash)) {
                // Readers keep the immutable metadata without pinning the LRU entry.
                auto* value =
                        static_cast<CachedFooter*>(reinterpret_cast<LRUHandle*>(handle)->value);
                loaded->metadata_owner = value->metadata;
                cache->release(handle);
                ++native_footer_cache_hits;
            } else {
                // Concurrent misses may parse independently. Publish only a verified, charged footer.
                std::unique_ptr<NativeParquetMetadata> parsed;
                RETURN_IF_ERROR(parse(&parsed));
                loaded->metadata_owner = std::move(parsed);
                // SIZE accounts for the handle and key. An oversize footer stays reader-local.
                const auto charge = loaded->metadata_owner->estimated_cache_bytes() +
                                    sizeof(CachedFooter) +
                                    retained_key_bytes(*encryption_info, true);
                if (charge <= cache->max_entry_charge(key)) {
                    auto value = std::make_unique<CachedFooter>();
                    value->metadata = loaded->metadata_owner;
                    auto* inserted = cache->insert(key, hash, value.get(), charge);
                    value.release();
                    // If all victims were pinned, release() enforces only the byte limit.
                    // Drop this key to keep the scan within its entry limit.
                    if (cache->get_element_count() > MAX_FOOTERS) {
                        cache->erase(key, hash);
                    }
                    cache->release(inserted);
                }
            }
            loaded->metadata = loaded->metadata_owner.get();
        } else if (has_stable_meta_cache_identity && meta_cache != nullptr &&
                   meta_cache->enabled() &&
                   meta_cache->lookup(meta_cache_key, &loaded->metadata_cache_handle)) {
            loaded->metadata = loaded->metadata_cache_handle.data<NativeParquetMetadata>();
            ++native_footer_cache_hits;
        } else {
            std::unique_ptr<NativeParquetMetadata> parsed;
            RETURN_IF_ERROR(parse(&parsed));
            if (has_stable_meta_cache_identity && meta_cache != nullptr && meta_cache->enabled()) {
                meta_cache->insert(meta_cache_key, parsed.release(),
                                   &loaded->metadata_cache_handle);
                loaded->metadata = loaded->metadata_cache_handle.data<NativeParquetMetadata>();
            } else {
                loaded->metadata_owner = std::move(parsed);
                loaded->metadata = loaded->metadata_owner.get();
            }
        }
        resolved_context = std::move(loaded);
    }
    shared_file_context =
            std::dynamic_pointer_cast<const ParquetSharedFileContext>(resolved_context);
    if (shared_file_context == nullptr) {
        return Status::InvalidArgument("Parquet split has an incompatible file context");
    }
    if (shared_file_context->file_identity != file_identity) {
        return Status::InvalidArgument("Parquet split file context does not match file identity");
    }
    native_metadata = shared_file_context->metadata;
    DORIS_CHECK(native_metadata != nullptr);

    native_page_cache_enabled =
            encryption_info == nullptr && enable_page_cache && !physical_cache_key.empty();
    // Native page readers use the FileDescription-derived immutable identity directly.
    native_page_cache_file_key = std::move(physical_cache_key);
    return Status::OK();
}

namespace {
template <typename T>
Status parse_native_index(std::span<const uint8_t> bytes, ParquetColumnCrypto* crypto,
                          ParquetMetadataModule module, T* index, bool* parsed) {
    auto consumed = static_cast<uint32_t>(bytes.size());
    if (crypto == nullptr) {
        *parsed = deserialize_thrift_msg(bytes.data(), &consumed, true, index).ok();
        return Status::OK();
    }
    DorisVector<uint8_t> plaintext;
    RETURN_IF_ERROR(crypto->decrypt_metadata(module, bytes, &plaintext));
    RETURN_IF_ERROR(deserialize_crypto_metadata(plaintext, &consumed, index));
    RETURN_IF_ERROR(validate_crypto_metadata_padding(plaintext, consumed));
    *parsed = true;
    return Status::OK();
}
bool page_index_matches_encoding_stats(const tparquet::OffsetIndex& index,
                                       const tparquet::ColumnMetaData& metadata) {
    if (!metadata.__isset.encoding_stats) {
        return false;
    }
    auto remaining_pages = index.page_locations.size();
    for (const auto& statistics : metadata.encoding_stats) {
        if (statistics.page_type == tparquet::PageType::DATA_PAGE ||
            statistics.page_type == tparquet::PageType::DATA_PAGE_V2) {
            // Negative or excess counts cannot independently confirm the indexed page count.
            if (statistics.count < 0 || std::cmp_greater(statistics.count, remaining_pages)) {
                return false;
            }
            remaining_pages -= static_cast<size_t>(statistics.count);
        }
    }
    return remaining_pages == 0;
}
} // namespace

Status ParquetFileContext::load_native_offset_indexes(
        int row_group_id, const std::unordered_set<int>& leaf_column_ids,
        std::unordered_map<int, tparquet::OffsetIndex>* offset_indexes) const {
    DORIS_CHECK(offset_indexes != nullptr);
    offset_indexes->clear();
    if (leaf_column_ids.empty()) {
        return Status::OK();
    }
    const auto& thrift_metadata = native_metadata->to_thrift();
    if (row_group_id < 0 || row_group_id >= static_cast<int>(thrift_metadata.row_groups.size())) {
        return Status::Corruption("Invalid Parquet row group {} for OffsetIndex", row_group_id);
    }
    const auto& native_row_group = thrift_metadata.row_groups[row_group_id];
    const auto compat = native::parquet_reader_compat(
            thrift_metadata.__isset.created_by ? thrift_metadata.created_by : "");
    try {
        for (const int leaf_column_id : leaf_column_ids) {
            if (leaf_column_id < 0 ||
                leaf_column_id >= static_cast<int>(native_row_group.columns.size())) {
                return Status::Corruption("Invalid Parquet leaf {} for OffsetIndex",
                                          leaf_column_id);
            }
            const auto& column_chunk = native_row_group.columns[leaf_column_id];
            if (!column_chunk.__isset.offset_index_offset ||
                !column_chunk.__isset.offset_index_length) {
                continue;
            }
            const int64_t index_offset = column_chunk.offset_index_offset;
            const int64_t index_length = column_chunk.offset_index_length;
            if (!detail::is_serialized_index_range_safe(native_file->size(), index_offset,
                                                        index_length)) {
                // An absent index is optional; an authenticated descriptor with an impossible
                // range (for example offset -1) is corrupt and must fail before allocation or I/O.
                if (native_metadata->encryption() != nullptr) {
                    return Status::Corruption("File encryption [INVALID_INDEX_RANGE]");
                }
                continue;
            }
            std::shared_ptr<ParquetColumnCrypto> crypto;
            if (native_metadata->encryption() != nullptr) {
                RETURN_IF_ERROR(native_metadata->encryption()->column_crypto(
                        column_chunk, row_group_id, leaf_column_id, &crypto));
            }
            DorisVector<uint8_t> serialized_index(static_cast<size_t>(index_length));
            Slice index_slice(serialized_index.data(), serialized_index.size());
            size_t bytes_read = 0;
            const auto read_status =
                    native_file->read_at(index_offset, index_slice, &bytes_read, native_io_ctx);
            if (!read_status.ok() || bytes_read != serialized_index.size()) {
                if (crypto != nullptr) {
                    RETURN_IF_ERROR(read_status);
                    return Status::Corruption("File encryption [INDEX_READ_FAILED]");
                }
                continue;
            }
            tparquet::OffsetIndex native_index;
            bool parsed = false;
            RETURN_IF_ERROR(parse_native_index(serialized_index, crypto.get(),
                                               ParquetMetadataModule::OFFSET_INDEX, &native_index,
                                               &parsed));
            if (!parsed || native_index.page_locations.empty()) {
                if (crypto != nullptr) {
                    // An authenticated empty map cannot describe a non-empty column chunk.
                    return Status::Corruption("File encryption [INVALID_INDEX]");
                }
                continue;
            }
            native::ColumnChunkRange chunk_range;
            RETURN_IF_ERROR(native::compute_column_chunk_range(
                    native_row_group.columns[leaf_column_id].meta_data, native_file->size(),
                    compat.parquet_816_padding, &chunk_range));
            if (!native::validate_offset_index(
                        native_index, chunk_range,
                        native_row_group.columns[leaf_column_id].meta_data.data_page_offset,
                        native_row_group.num_rows)) {
                // Reject an authenticated skip map with an invalid physical rectangle. A location
                // outside its owning chunk must never determine a page's authenticated ordinal.
                if (crypto != nullptr) {
                    return Status::Corruption("File encryption [INVALID_INDEX]");
                }
                continue;
            }
            offset_indexes->emplace(leaf_column_id, std::move(native_index));
        }
    } catch (const std::exception&) {
        if (native_metadata->encryption() != nullptr) {
            return Status::Corruption("File encryption [INVALID_INDEX]");
        }
        // OffsetIndex is optional. Selected logical ranges still enforce correctness, while the
        // native reader conservatively falls back to sequential page traversal.
        offset_indexes->clear();
    }
    return Status::OK();
}

Status ParquetFileContext::load_native_page_indexes(
        int row_group_id, const std::unordered_set<int>& leaf_column_ids,
        std::unordered_map<int, NativeParquetPageIndex>* page_indexes, int64_t* read_time,
        int64_t* parse_time) const {
    DORIS_CHECK(page_indexes != nullptr);
    page_indexes->clear();
    if (leaf_column_ids.empty()) {
        return Status::OK();
    }
    const auto& thrift_metadata = native_metadata->to_thrift();
    if (row_group_id < 0 || row_group_id >= static_cast<int>(thrift_metadata.row_groups.size())) {
        return Status::Corruption("Invalid Parquet row group {} for PageIndex", row_group_id);
    }
    const auto& row_group = thrift_metadata.row_groups[row_group_id];
    const auto compat = native::parquet_reader_compat(
            thrift_metadata.__isset.created_by ? thrift_metadata.created_by : "");

    struct SerializedIndexRange {
        int leaf_column_id;
        int64_t offset;
        int64_t length;
    };
    struct PendingPageIndex {
        NativeParquetPageIndex indexes;
        bool has_column_index = false;
        bool has_offset_index = false;
        std::shared_ptr<ParquetColumnCrypto> crypto;
    };
    std::vector<SerializedIndexRange> column_index_ranges;
    std::vector<SerializedIndexRange> offset_index_ranges;
    std::unordered_map<int, PendingPageIndex> pending_indexes;

    auto valid_index_range = [&](int64_t offset, int64_t length) {
        return detail::is_serialized_index_range_safe(native_file->size(), offset, length);
    };

    for (const int leaf_column_id : leaf_column_ids) {
        if (leaf_column_id < 0 || leaf_column_id >= static_cast<int>(row_group.columns.size())) {
            return Status::Corruption("Invalid Parquet leaf {} for PageIndex", leaf_column_id);
        }
        const auto& chunk = row_group.columns[leaf_column_id];
        if (!chunk.__isset.column_index_offset || !chunk.__isset.column_index_length ||
            !chunk.__isset.offset_index_offset || !chunk.__isset.offset_index_length) {
            continue;
        }
        if (!valid_index_range(chunk.column_index_offset, chunk.column_index_length) ||
            !valid_index_range(chunk.offset_index_offset, chunk.offset_index_length)) {
            // The encrypted footer authenticated these locations; invalid ranges are corrupt
            // descriptors, while genuinely missing indexes above still retain all candidate rows.
            if (native_metadata->encryption() != nullptr) {
                return Status::Corruption("File encryption [INVALID_INDEX_RANGE]");
            }
            continue;
        }
        column_index_ranges.push_back(
                {leaf_column_id, chunk.column_index_offset, chunk.column_index_length});
        offset_index_ranges.push_back(
                {leaf_column_id, chunk.offset_index_offset, chunk.offset_index_length});
        auto& pending = pending_indexes[leaf_column_id];
        if (native_metadata->encryption() != nullptr) {
            RETURN_IF_ERROR(native_metadata->encryption()->column_crypto(
                    chunk, row_group_id, leaf_column_id, &pending.crypto));
        }
    }

    auto read_coalesced_indexes = [&](std::vector<SerializedIndexRange>* ranges,
                                      bool column_index) -> Status {
        std::sort(ranges->begin(), ranges->end(),
                  [](const auto& lhs, const auto& rhs) { return lhs.offset < rhs.offset; });
        size_t range_begin = 0;
        while (range_begin < ranges->size()) {
            const int64_t span_offset = (*ranges)[range_begin].offset;
            size_t range_end = range_begin + 1;
            int64_t span_end = (*ranges)[range_begin].offset + (*ranges)[range_begin].length;
            while (range_end < ranges->size() && (*ranges)[range_end].offset <= span_end) {
                const int64_t next_span_end = std::max(
                        span_end, (*ranges)[range_end].offset + (*ranges)[range_end].length);
                // A wide row group can have valid adjacent modules totaling more than one read's
                // budget. Split the I/O block before that limit instead of rejecting the file.
                if (!detail::is_serialized_index_span_safe(span_offset, next_span_end)) {
                    break;
                }
                span_end = next_span_end;
                ++range_end;
            }

            if (!detail::is_serialized_index_span_safe(span_offset, span_end)) {
                // Optional indexes share one allocation per contiguous footer block. Bound the
                // whole block so adjacent small descriptors cannot bypass the allocation budget.
                if (native_metadata->encryption() != nullptr) {
                    return Status::Corruption("File encryption [INVALID_INDEX_RANGE]");
                }
                range_begin = range_end;
                continue;
            }
            const int64_t span_length = span_end - span_offset;
            DorisVector<uint8_t> serialized(static_cast<size_t>(span_length));
            Slice slice(serialized.data(), serialized.size());
            size_t bytes_read = 0;
            Status read_status;
            int64_t read_time_sink = 0;
            {
                SCOPED_RAW_TIMER(read_time == nullptr ? &read_time_sink : read_time);
                read_status = native_file->read_at(span_offset, slice, &bytes_read, native_io_ctx);
            }
            if (read_status.ok() && bytes_read == serialized.size()) {
                for (size_t i = range_begin; i < range_end; ++i) {
                    const auto& range = (*ranges)[i];
                    auto pending = pending_indexes.find(range.leaf_column_id);
                    if (pending == pending_indexes.end()) {
                        continue;
                    }
                    uint32_t thrift_length = static_cast<uint32_t>(range.length);
                    const auto* thrift_data =
                            serialized.data() + static_cast<size_t>(range.offset - span_offset);
                    int64_t parse_time_sink = 0;
                    SCOPED_RAW_TIMER(parse_time == nullptr ? &parse_time_sink : parse_time);
                    const auto bytes = std::span(thrift_data, static_cast<size_t>(thrift_length));
                    if (column_index) {
                        RETURN_IF_ERROR(parse_native_index(bytes, pending->second.crypto.get(),
                                                           ParquetMetadataModule::COLUMN_INDEX,
                                                           &pending->second.indexes.column_index,
                                                           &pending->second.has_column_index));
                    } else {
                        RETURN_IF_ERROR(parse_native_index(bytes, pending->second.crypto.get(),
                                                           ParquetMetadataModule::OFFSET_INDEX,
                                                           &pending->second.indexes.offset_index,
                                                           &pending->second.has_offset_index));
                    }
                }
            }
            if (native_metadata->encryption() != nullptr &&
                (!read_status.ok() || bytes_read != serialized.size())) {
                RETURN_IF_ERROR(read_status);
                return Status::Corruption("File encryption [INDEX_READ_FAILED]");
            }
            range_begin = range_end;
        }
        return Status::OK();
    };

    // Parquet writers place each index kind in a contiguous block. Reading overlapping/adjacent
    // ranges as one span keeps cold small-file planning from paying two remote round trips per
    // projected leaf, while refusing gaps avoids amplifying reads from untrusted footer offsets.
    RETURN_IF_ERROR(read_coalesced_indexes(&column_index_ranges, true));
    RETURN_IF_ERROR(read_coalesced_indexes(&offset_index_ranges, false));

    for (auto& [leaf_column_id, pending] : pending_indexes) {
        const auto& chunk = row_group.columns[leaf_column_id];
        auto& indexes = pending.indexes;
        if (!pending.has_column_index || !pending.has_offset_index ||
            indexes.column_index.null_pages.size() != indexes.offset_index.page_locations.size()) {
            if (pending.crypto != nullptr) {
                // A decoded page bitmap must have one entry for every authenticated page location.
                return Status::Corruption("File encryption [INVALID_INDEX]");
            }
            continue;
        }
        native::ColumnChunkRange chunk_range;
        RETURN_IF_ERROR(native::compute_column_chunk_range(
                chunk.meta_data, native_file->size(), compat.parquet_816_padding, &chunk_range));
        if (!native::validate_offset_index(indexes.offset_index, chunk_range,
                                           chunk.meta_data.data_page_offset, row_group.num_rows)) {
            if (pending.crypto != nullptr) {
                // Invalid physical locations cannot supply authenticated page ordinals to a seek.
                return Status::Corruption("File encryption [INVALID_INDEX]");
            }
            continue;
        }
        // Byte coverage is insufficient: an entry can absorb an omitted page's bytes while
        // both indexes still agree. Require independent footer page counts before pruning.
        // Writers without these optional counts retain candidates without scanning every header;
        // retain OffsetIndex navigation and clear only unproven ColumnIndex statistics.
        if (!page_index_matches_encoding_stats(indexes.offset_index, chunk.meta_data)) {
            // Explicit authenticated counts must agree; genuinely absent counts stay optional.
            if (pending.crypto != nullptr && chunk.meta_data.__isset.encoding_stats) {
                return Status::Corruption("File encryption [INVALID_INDEX]");
            }
            indexes.column_index = {};
        }
        page_indexes->emplace(leaf_column_id, std::move(indexes));
    }
    return Status::OK();
}

void ParquetFileContext::prefetch_ranges(const std::vector<ParquetPageCacheRange>& ranges,
                                         const io::IOContext* io_ctx) {
    io::FileReaderSPtr reader = native_file;
    if (auto tracing_reader = std::dynamic_pointer_cast<io::TracingFileReader>(reader)) {
        reader = tracing_reader->inner_reader();
    }
    auto cached_reader = std::dynamic_pointer_cast<io::CachedRemoteFileReader>(reader);
    if (cached_reader == nullptr) {
        return;
    }
    const auto* prefetch_io_ctx = io_ctx != nullptr ? io_ctx : native_io_ctx;
    for (const auto& range : detail::valid_prefetch_ranges(ranges)) {
        cached_reader->prefetch_range(cast_set<size_t>(range.offset), cast_set<size_t>(range.size),
                                      prefetch_io_ctx);
    }
}

bool ParquetFileContext::is_local_file() const {
    auto* tracing = typeid_cast<io::TracingFileReader*>(native_file.get());
    const auto* underlying = tracing ? tracing->inner_reader().get() : native_file.get();
    return typeid_cast<const io::LocalFileReader*>(underlying) != nullptr;
}

std::optional<ParquetLocalReadAhead> ParquetFileContext::local_read_ahead_budget(
        const std::vector<ParquetPageCacheRange>& ranges, int64_t merge_read_slice_size) const {
    if (!is_local_file()) {
        return std::nullopt;
    }
    const auto group_limit =
            static_cast<size_t>(std::max(0, config::parquet_rowgroup_max_buffer_mb)) << 20;
    const auto column_limit = static_cast<size_t>(std::max(0, config::parquet_column_max_buffer_mb))
                              << 20;
    // Local streams bypass the merge reader but still honor its configured speculative I/O cap.
    // Reads for an individual page can exceed the cap when the decoder needs the page in full.
    const size_t slice_limit = merge_read_slice_size < 0 ? io::MergeRangeFileReader::READ_SLICE_SIZE
                                                         : cast_set<size_t>(merge_read_slice_size);
    const size_t max_per_column = std::min(column_limit, slice_limit);
    ParquetLocalReadAhead budget {ranges.empty() ? 0 : group_limit, max_per_column};
    auto remaining = group_limit;
    for (const auto& range : ranges) {
        const auto bytes = std::min(cast_set<size_t>(range.size), max_per_column);
        if (bytes > remaining) {
            // Each leaf retains its buffer for the row group. Use demand reads for wide scans
            // so the first batch doesn't retain a chunk-sized buffer for every projected leaf.
            budget.remaining = 0;
            break;
        }
        remaining -= bytes;
    }
    return budget;
}

bool ParquetFileContext::set_native_random_access_ranges(
        const std::vector<ParquetPageCacheRange>& ranges, size_t avg_io_size,
        RuntimeProfile* profile, int64_t merge_read_slice_size) {
    DORIS_CHECK(native_file != nullptr);
    if (!detail::should_use_merge_range_reader(
                ranges, avg_io_size,
                typeid_cast<io::InMemoryFileReader*>(native_file.get()) != nullptr)) {
        native_row_group_file = native_file;
        return false;
    }

    const auto valid_ranges = detail::valid_prefetch_ranges(ranges);
    std::vector<io::PrefetchRange> native_ranges;
    native_ranges.reserve(valid_ranges.size());
    for (const auto& range : valid_ranges) {
        native_ranges.emplace_back(cast_set<size_t>(range.offset),
                                   cast_set<size_t>(range.end_offset()));
    }
    std::ranges::sort(native_ranges, {}, &io::PrefetchRange::start_offset);
    if (is_local_file()) {
        const size_t slice_size = merge_read_slice_size < 0
                                          ? io::MergeRangeFileReader::READ_SLICE_SIZE
                                          : cast_set<size_t>(merge_read_slice_size);
        const size_t group_limit =
                static_cast<size_t>(std::max(0, config::parquet_rowgroup_max_buffer_mb)) << 20;
        // Use the shared buffer only when it can replace several adjacent physical reads
        // with one slice. Otherwise local streams can read directly into their own buffers.
        if (native_ranges.size() < 2 ||
            native_ranges.back().end_offset - native_ranges.front().start_offset >
                    std::min(slice_size, group_limit) ||
            std::ranges::adjacent_find(native_ranges, [](const auto& left, const auto& right) {
                return left.end_offset != right.start_offset;
            }) != native_ranges.end()) {
            native_row_group_file = native_file;
            return false;
        }
    }
    native_row_group_file = std::make_shared<io::MergeRangeFileReader>(
            profile, native_file, native_ranges, merge_read_slice_size);
    return true;
}

void ParquetFileContext::reset_random_access_ranges() {
    if (native_row_group_file != nullptr && native_row_group_file != native_file) {
        native_row_group_file->collect_profile_before_close();
    }
    native_row_group_file.reset();
}

ParquetPageCacheStats ParquetFileContext::page_cache_stats() const {
    return {};
}

Status ParquetFileContext::close() {
    if (native_row_group_file != nullptr && native_row_group_file != native_file) {
        native_row_group_file->collect_profile_before_close();
    }
    native_row_group_file.reset();
    native_metadata = nullptr;
    shared_file_context.reset();
    native_file.reset();
    native_io_ctx = nullptr;
    native_page_cache_enabled = false;
    native_page_cache_file_key.clear();
    contains_variant = false;
    return Status::OK();
}

} // namespace doris::format::parquet
