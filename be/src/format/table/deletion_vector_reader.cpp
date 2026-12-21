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

#include "format/table/deletion_vector_reader.h"

#include <openssl/crypto.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <list>
#include <mutex>
#include <new>
#include <unordered_map>
#include <utility>

#include "core/custom_allocator.h"
#include "format/format_common.h"
#include "gen_cpp/PlanNodes_types.h"
#include "util/coding.h"
#include "util/debug_points.h"
#include "util/sha.h"
#include "util/thrift_util.h"

#if __has_include(<parquet/encryption/encryption_internal.h>)
#include <arrow/util/secure_string.h>
#include <parquet/encryption/encryption_internal.h>
#endif

#include "rapidjson/document.h"
#include "rapidjson/stringbuffer.h"
#include "runtime/runtime_state.h"
#include "util/block_compression.h"

namespace doris {
namespace {

constexpr int64_t ICEBERG_DELETION_VECTOR_MIN_BYTES =
        static_cast<int64_t>(ICEBERG_DELETION_VECTOR_BLOB_OVERHEAD_BYTES);
constexpr int64_t PAIMON_DELETION_VECTOR_MIN_BYTES = 8;
constexpr size_t AGS_HEADER_BYTES = 8;
constexpr size_t AGS_BLOCK_BYTES = 1U << 20;
constexpr size_t AGS_TAG_NONCE_BYTES = 28;
constexpr size_t AGS_CIPHER_BLOCK_BYTES = AGS_BLOCK_BYTES + AGS_TAG_NONCE_BYTES;

enum class DeletionVectorSizeLimitStatus {
    DATA_QUALITY,
    NOT_SUPPORTED,
};

Status validate_deletion_vector_read_range(const char* description, int64_t offset, int64_t size,
                                           int64_t min_size, int64_t max_size,
                                           DeletionVectorSizeLimitStatus size_limit_status) {
    if (offset < 0) {
        return Status::DataQualityError("{} offset must be non-negative: {}", description, offset);
    }
    if (size < min_size) {
        return Status::DataQualityError("{} size too small: {}, minimum: {}", description, size,
                                        min_size);
    }
    if (size > max_size) {
        if (size_limit_status == DeletionVectorSizeLimitStatus::NOT_SUPPORTED) {
            return Status::NotSupported("{} size exceeds Doris supported limit: {}, limit: {}",
                                        description, size, max_size);
        }
        return Status::DataQualityError("{} size exceeds limit: {}, limit: {}", description, size,
                                        max_size);
    }
    if (offset > std::numeric_limits<int64_t>::max() - size) {
        return Status::DataQualityError("{} offset plus size overflows: offset {}, size {}",
                                        description, offset, size);
    }
    return Status::OK();
}

// A deletion vector belongs to the snapshot that planned its data file, so a missing one is never a
// stale file listing. The file scanners skip a data file whose reader reports NOT_FOUND when
// ignore_not_found_file_in_external_table is on. Example: a Paimon split reads data file F with
// deletion vector D1, and D1 is gone (expired with an older snapshot, or written under a partition
// name that is never found) while F is still live. NOT_FOUND would skip F and drop its surviving rows
// together with the deleted ones, so the query must fail instead.
Status missing_file_as_error(Status status, const std::string& path) {
    if (status.is<ErrorCode::NOT_FOUND>()) {
        return Status::InternalError("Deletion vector file is missing: path {}, {}", path,
                                     status.msg());
    }
    return status;
}

} // namespace

struct DeletionVectorReader::AuthenticatedBlock {
    DorisVector<uint8_t> plaintext;
    ~AuthenticatedBlock() { OPENSSL_cleanse(plaintext.data(), plaintext.size()); }
};

// One fixed outer-cache entry owns this eight-entry LRU. Zero-byte blocks and index overhead are
// bounded too; a per-block ShardedKVCache key would leave unbounded entries after plaintext eviction.
struct DeletionVectorReader::AuthenticatedBlockCache {
    using Entry = std::pair<std::string, std::shared_ptr<AuthenticatedBlock>>;
    std::mutex mutex;
    std::list<Entry> lru;
    std::unordered_map<std::string, std::list<Entry>::iterator> entries;

    std::shared_ptr<AuthenticatedBlock> get(const std::string& key) {
        std::lock_guard<std::mutex> lock(mutex);
        auto found = entries.find(key);
        // Cold blocks must be authenticated outside the cache lock so unrelated I/O can progress.
        if (found == entries.end()) {
            return nullptr;
        }
        lru.splice(lru.begin(), lru, found->second);
        return found->second->second;
    }

    std::shared_ptr<AuthenticatedBlock> put(const std::string& key,
                                            std::shared_ptr<AuthenticatedBlock> block) {
        std::lock_guard<std::mutex> lock(mutex);
        auto found = entries.find(key);
        // Concurrent readers may finish the same authentication; retain one successful block.
        if (found != entries.end()) {
            lru.splice(lru.begin(), lru, found->second);
            return found->second->second;
        }
        // Every AGS1 plaintext block is at most one MB; eight entries bound both payload and overhead.
        if (entries.size() == 8) {
            entries.erase(lru.back().first);
            lru.pop_back();
        }
        lru.emplace_front(key, std::move(block));
        try {
            DBUG_EXECUTE_IF("DeletionVectorReader.block_cache.index_allocation_failure",
                            { throw std::bad_alloc(); });
            entries.emplace(key, lru.begin());
        } catch (...) {
            // Map allocation can fail after the list insert. An orphan would let later concurrent
            // inserts bypass the eight-entry cap before the failed query finishes cancelling.
            lru.pop_front();
            throw;
        }
        return lru.front().second;
    }
};

struct DeletionVectorReader::EncryptionState {
    size_t logical_size = 0;
#if __has_include(<parquet/encryption/encryption_internal.h>)
    ::arrow::util::SecureString key;
    std::string aad_prefix;
    std::unique_ptr<::parquet::encryption::AesDecryptor> decryptor;
    DorisVector<uint8_t> ciphertext;
    std::shared_ptr<AuthenticatedBlock> block;
    size_t block_index = std::numeric_limits<size_t>::max();
    std::string identity;
#endif
};

Status validate_iceberg_deletion_vector_read_range(int64_t offset, int64_t size,
                                                   size_t& bytes_read) {
    RETURN_IF_ERROR(validate_deletion_vector_read_range(
            "Iceberg deletion vector", offset, size, ICEBERG_DELETION_VECTOR_MIN_BYTES,
            MAX_ICEBERG_DELETION_VECTOR_BYTES, DeletionVectorSizeLimitStatus::NOT_SUPPORTED));
    bytes_read = static_cast<size_t>(size);
    return Status::OK();
}

Status validate_paimon_deletion_vector_read_range(int64_t offset, int64_t size) {
    return validate_deletion_vector_read_range(
            "Paimon deletion vector", offset, size, PAIMON_DELETION_VECTOR_MIN_BYTES,
            MAX_PAIMON_DELETION_VECTOR_BYTES, DeletionVectorSizeLimitStatus::DATA_QUALITY);
}

DeletionVectorReader::~DeletionVectorReader() {
    // The file reader may retain the child IOContext. Destroy it before merging and before the
    // child statistics storage goes away.
    _file_reader.reset();
    _merge_io_statistics();
}

void DeletionVectorReader::_init_io_context() {
    if (_parent_io_ctx == nullptr) {
        return;
    }
    _reader_io_ctx = *_parent_io_ctx;
    _reader_io_ctx.file_cache_stats = &_file_cache_stats;
    _reader_io_ctx.file_reader_stats = &_file_reader_stats;
    _io_ctx = &_reader_io_ctx;
}

void DeletionVectorReader::_merge_io_statistics() {
    if (_statistics_merged || _parent_io_ctx == nullptr) {
        return;
    }
    if (_parent_io_ctx->file_cache_stats != nullptr) {
        _parent_io_ctx->file_cache_stats->merge_from(_file_cache_stats);
    }
    if (_parent_io_ctx->file_reader_stats != nullptr) {
        _parent_io_ctx->file_reader_stats->read_calls += _file_reader_stats.read_calls;
        _parent_io_ctx->file_reader_stats->read_bytes += _file_reader_stats.read_bytes;
        _parent_io_ctx->file_reader_stats->read_time_ns += _file_reader_stats.read_time_ns;
        _parent_io_ctx->file_reader_stats->read_rows += _file_reader_stats.read_rows;
    }
    _statistics_merged = true;
}

Status DeletionVectorReader::open() {
    if (_is_opened) [[unlikely]] {
        return Status::OK();
    }

    if (_desc.start_offset < 0 || _desc.size < 0) {
        return Status::DataQualityError(
                "Deletion vector range must be non-negative: path {}, offset {}, size {}",
                _desc.path, _desc.start_offset, _desc.size);
    }

    _init_system_properties();
    _init_file_description();
    RETURN_IF_ERROR(missing_file_as_error(_create_file_reader(), _desc.path));

    if (_desc.encryption_info != nullptr) {
        RETURN_IF_ERROR(_open_encryption());
    }
    RETURN_IF_ERROR(validate_file_range(_desc.start_offset, _desc.size));
    _is_opened = true;
    return Status::OK();
}

Status DeletionVectorReader::validate_file_range(size_t offset, size_t size) const {
    const size_t length = file_size();
    if (offset > length || size > length - offset) {
        return Status::DataQualityError(
                "Deletion vector range exceeds file size: path {}, offset {}, size {}, file size "
                "{}",
                _desc.path, offset, size, length);
    }
    return Status::OK();
}

size_t DeletionVectorReader::file_size() const {
    return _encryption != nullptr ? _encryption->logical_size : _file_reader->size();
}

Status DeletionVectorReader::read_at(size_t offset, Slice result) {
    RETURN_IF_ERROR(validate_file_range(offset, result.size));
    if (_encryption == nullptr) {
        return _read_physical(offset, result);
    }
#if __has_include(<parquet/encryption/encryption_internal.h>)
    size_t copied = 0;
    while (copied < result.size) {
        const size_t position = offset + copied;
        const size_t block = position / AGS_BLOCK_BYTES;
        RETURN_IF_ERROR(_decrypt_block(block));
        const size_t in_block = position % AGS_BLOCK_BYTES;
        const size_t count =
                std::min(result.size - copied, _encryption->block->plaintext.size() - in_block);
        memcpy(result.data + copied, _encryption->block->plaintext.data() + in_block, count);
        copied += count;
    }
    return Status::OK();
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status DeletionVectorReader::_open_encryption() {
    const auto& info = *_desc.encryption_info;
    if (!info.__isset.version || info.version != 2 || !info.__isset.key ||
        (info.key.size() != 16 && info.key.size() != 24 && info.key.size() != 32) ||
        !info.__isset.aad_prefix || info.aad_prefix.size() > 65536 || _desc.file_size <= 0 ||
        (info.__isset.column_keys && !info.column_keys.empty())) {
        return Status::InvalidArgument("File encryption [INVALID_DESCRIPTOR]");
    }
    const size_t physical_size = _file_reader->size();
    if (!std::cmp_equal(physical_size, _desc.file_size) ||
        physical_size < AGS_HEADER_BYTES + AGS_TAG_NONCE_BYTES) {
        return Status::Corruption("File encryption [INVALID_AGS1_SIZE]");
    }
    std::array<uint8_t, AGS_HEADER_BYTES> header;
    RETURN_IF_ERROR(_read_physical(0, {header.data(), header.size()}));
    if (memcmp(header.data(), "AGS1", 4) != 0 ||
        decode_fixed32_le(header.data() + 4) != AGS_BLOCK_BYTES) {
        return Status::Corruption("File encryption [INVALID_AGS1_HEADER]");
    }
    const size_t payload = physical_size - AGS_HEADER_BYTES;
    const size_t blocks = payload / AGS_CIPHER_BLOCK_BYTES;
    const size_t tail = payload % AGS_CIPHER_BLOCK_BYTES;
    if (tail != 0 && tail < AGS_TAG_NONCE_BYTES) {
        return Status::Corruption("File encryption [INVALID_AGS1_SIZE]");
    }
    if (blocks > std::numeric_limits<uint32_t>::max()) {
        return Status::NotSupported("File encryption [AGS1_BLOCK_ORDINAL_OUT_OF_RANGE]");
    }
#if __has_include(<parquet/encryption/encryption_internal.h>)
    try {
        _encryption = std::make_shared<EncryptionState>();
        _encryption->logical_size =
                blocks * AGS_BLOCK_BYTES + (tail == 0 ? 0 : tail - AGS_TAG_NONCE_BYTES);
        _encryption->key = ::arrow::util::SecureString(std::string(info.key));
        _encryption->aad_prefix = info.aad_prefix;
        // The query-owned cache must distinguish storage identity and each statement's resolved key,
        // not merely a path/range. Length prefixes make (path, key, AAD) concatenations unambiguous.
        std::string identity;
        ThriftSerializer serializer(false, 512);
        RETURN_IF_ERROR(serializer.serialize(&_params, &identity));
        auto append_identity = [&](std::string_view value) {
            identity.append(std::to_string(value.size())).append(":").append(value);
        };
        append_identity(_desc.path);
        append_identity(_desc.fs_name);
        append_identity(std::to_string(_desc.file_size));
        append_identity(std::to_string(_desc.modification_time));
        // Hash the existing key in place: concatenation could leave an unwiped key-bearing old
        // string buffer when a large AAD causes reallocation or when an allocation throws.
        SHA256Digest key_digest;
        key_digest.reset(info.key.data(), info.key.size());
        const auto key_hash = key_digest.digest();
        if (key_hash.empty()) {
            return Status::InternalError("Failed to hash deletion vector key");
        }
        append_identity(key_hash);
        append_identity(info.aad_prefix);
        SHA256Digest digest;
        digest.reset(identity.data(), identity.size());
        _encryption->identity = digest.digest();
        OPENSSL_cleanse(identity.data(), identity.size());
        if (_encryption->identity.empty()) {
            return Status::InternalError("Failed to hash deletion vector identity");
        }
        // Standalone readers have no query cache and retain only their current authenticated block.
        if (_cache != nullptr) {
            _block_cache = _cache->get<AuthenticatedBlockCache>(
                    "iceberg-authenticated-ags1-blocks",
                    [] { return std::make_shared<AuthenticatedBlockCache>(); });
        }
        // AGS1 frames each GCM block without Parquet's four-byte module length prefix.
        _encryption->decryptor = std::make_unique<::parquet::encryption::AesDecryptor>(
                ::parquet::ParquetCipher::AES_GCM_V1, static_cast<int32_t>(info.key.size()), true,
                false);
        if (_encryption->logical_size == 0) {
            RETURN_IF_ERROR(_decrypt_block(0));
        }
        return Status::OK();
    } catch (const Exception& failure) {
        return failure.to_status();
    } catch (const std::exception&) {
        return Status::Corruption("File encryption [AGS1_DECRYPTION_FAILED]");
    }
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status DeletionVectorReader::_decrypt_block(size_t index) {
#if __has_include(<parquet/encryption/encryption_internal.h>)
    // Cancellation also applies to a cache hit: no authenticated bytes may outlive the stopped read.
    if (UNLIKELY(_parent_io_ctx && _parent_io_ctx->should_stop)) {
        return Status::EndOfFile("stop read.");
    }
    // A DV can request several slices from the same AGS1 block even without a shared query cache.
    if (_encryption->block != nullptr && _encryption->block_index == index) {
        return Status::OK();
    }
    const std::string cache_key = _encryption->identity + ":" + std::to_string(index);
    // Only successful authentication publishes blocks; a different key/AAD cannot hit this entry.
    if (_block_cache != nullptr) {
        auto cached = _block_cache->get(cache_key);
        if (cached != nullptr) {
            _encryption->block = std::move(cached);
            _encryption->block_index = index;
            return Status::OK();
        }
    }
    const size_t physical_offset = AGS_HEADER_BYTES + index * AGS_CIPHER_BLOCK_BYTES;
    const size_t size = std::min(AGS_CIPHER_BLOCK_BYTES, _file_reader->size() - physical_offset);
    try {
        _encryption->ciphertext.resize(size);
        COUNTER_UPDATE(ADD_COUNTER(_profile, "EncryptedDeletionVectorBlocksRead", TUnit::UNIT), 1);
        RETURN_IF_ERROR(_read_physical(physical_offset, {_encryption->ciphertext.data(), size}));
        std::string aad = _encryption->aad_prefix;
        for (int byte = 0; byte < 4; ++byte) {
            aad.push_back(static_cast<char>((index >> (8 * byte)) & 255));
        }
        auto block = std::make_shared<AuthenticatedBlock>();
        block->plaintext.resize(size - AGS_TAG_NONCE_BYTES);
        const int32_t written = _encryption->decryptor->Decrypt(
                _encryption->ciphertext, _encryption->key.as_span(),
                {reinterpret_cast<const uint8_t*>(aad.data()), aad.size()}, block->plaintext);
        if (written != block->plaintext.size()) {
            return Status::Corruption("File encryption [INVALID_AGS1_PLAINTEXT_SIZE]");
        }
        _encryption->block = _block_cache != nullptr
                                     ? _block_cache->put(cache_key, std::move(block))
                                     : std::move(block);
        _encryption->block_index = index;
        return Status::OK();
    } catch (const Exception& failure) {
        return failure.to_status();
    } catch (const std::exception&) {
        _encryption->block.reset();
        return Status::Corruption("File encryption [AGS1_DECRYPTION_FAILED]");
    }
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status DeletionVectorReader::_read_physical(size_t offset, Slice result) {
    if (UNLIKELY(_parent_io_ctx && _parent_io_ctx->should_stop)) {
        return Status::EndOfFile("stop read.");
    }
    if (_io_ctx != nullptr) {
        _io_ctx->should_stop = _parent_io_ctx->should_stop;
    }
    size_t bytes_read = 0;
    RETURN_IF_ERROR(missing_file_as_error(
            _file_reader->read_at(offset, result, &bytes_read, _io_ctx), _desc.path));
    if (bytes_read != result.size) [[unlikely]] {
        return Status::IOError("Failed to read fully at offset {}, expected {}, got {}", offset,
                               result.size, bytes_read);
    }
    return Status::OK();
}

Status DeletionVectorReader::_create_file_reader() {
    if (UNLIKELY(_parent_io_ctx && _parent_io_ctx->should_stop)) {
        return Status::EndOfFile("stop read.");
    }

    _file_description.mtime = _desc.modification_time;
    // Keep DV blobs on the normal remote-file path. When file cache is enabled this creates a
    // CachedRemoteFileReader, so a Puffin/delete-file range is persisted in the disk File Cache;
    // the query-local decoded cache above it only owns the Roaring bitmap.
    io::FileReaderOptions reader_options =
            FileFactory::get_reader_options(_state->query_options(), _file_description);
    _file_reader = DORIS_TRY(io::DelegateReader::create_file_reader(
            _profile, _system_properties, _file_description, reader_options,
            io::DelegateReader::AccessMode::RANDOM, _io_ctx));
    return Status::OK();
}

void DeletionVectorReader::_init_file_description() {
    _file_description.path = _desc.path;
    _file_description.file_size = _desc.file_size;
    _file_description.fs_name = _desc.fs_name;
}

void DeletionVectorReader::_init_system_properties() {
    _system_properties.system_type = _params.file_type;
    _system_properties.properties = _params.properties;
    _system_properties.hdfs_params = _params.hdfs_params;
    if (_params.__isset.broker_addresses) {
        _system_properties.broker_addresses.assign(_params.broker_addresses.begin(),
                                                   _params.broker_addresses.end());
    }
}

} // namespace doris
