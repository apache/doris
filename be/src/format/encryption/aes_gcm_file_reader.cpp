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

#include "format/encryption/aes_gcm_file_reader.h"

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
#include "io/file_factory.h"
#include "io/io_common.h"
#include "runtime/runtime_state.h"
#include "util/coding.h"
#include "util/debug_points.h"
#include "util/defer_op.h"
#include "util/sha.h"
#include "util/thrift_util.h"

#if __has_include(<parquet/encryption/encryption_internal.h>)
#include <arrow/util/secure_string.h>
#include <parquet/encryption/encryption_internal.h>
#endif

namespace doris {
namespace {
constexpr size_t AGS_HEADER_BYTES = 8;
constexpr size_t AGS_BLOCK_BYTES = 1U << 20;
constexpr size_t AGS_TAG_NONCE_BYTES = 28;
constexpr size_t AGS_CIPHER_BLOCK_BYTES = AGS_BLOCK_BYTES + AGS_TAG_NONCE_BYTES;

struct AuthenticatedBlock {
    DorisVector<uint8_t> plaintext;
    ~AuthenticatedBlock() { OPENSSL_cleanse(plaintext.data(), plaintext.size()); }
};

// One fixed outer-cache entry owns this eight-entry LRU. Zero-byte blocks and index overhead are
// bounded too; a per-block ShardedKVCache key would leave unbounded entries after plaintext eviction.
struct AuthenticatedBlockCache {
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

#if __has_include(<parquet/encryption/encryption_internal.h>)
Status ags1_cache_identity(const AesGcmReadOptions& options, std::string* result) {
    // The query-owned cache must distinguish storage identity and each statement's resolved key,
    // not merely a path/range. Length prefixes make (path, key, AAD) concatenations unambiguous.
    std::string identity;
    Defer wipe_identity([&] { OPENSSL_cleanse(identity.data(), identity.size()); });
    ThriftSerializer serializer(false, 512);
    TFileScanRangeParams transport;
    transport.__set_file_type(options.properties.system_type);
    transport.__set_properties(options.properties.properties);
    transport.__set_hdfs_params(options.properties.hdfs_params);
    transport.__set_broker_addresses(options.properties.broker_addresses);
    RETURN_IF_ERROR(serializer.serialize(&transport, &identity));
    // Serialized transport properties can contain credentials. Hash them before appending identity.
    SHA256Digest transport_digest;
    transport_digest.reset(identity.data(), identity.size());
    OPENSSL_cleanse(identity.data(), identity.size());
    identity.assign(transport_digest.digest());
    if (identity.empty()) {
        return Status::InternalError("Failed to hash transport properties");
    }
    auto append_identity = [&](std::string_view value) {
        identity.append(std::to_string(value.size())).append(":").append(value);
    };
    append_identity(options.file.path);
    append_identity(options.file.fs_name);
    append_identity(std::to_string(options.file.file_size));
    append_identity(std::to_string(options.file.mtime));
    // Hash the existing key in place: concatenation could leave an unwiped key-bearing old
    // string buffer when a large AAD causes reallocation or when an allocation throws.
    SHA256Digest key_digest;
    key_digest.reset(options.encryption.key.data(), options.encryption.key.size());
    const auto key_hash = key_digest.digest();
    if (key_hash.empty()) {
        return Status::InternalError("Failed to hash encryption key");
    }
    append_identity(key_hash);
    append_identity(options.encryption.aad_prefix);
    SHA256Digest digest;
    digest.reset(identity.data(), identity.size());
    *result = digest.digest();
    if (result->empty()) {
        return Status::InternalError("Failed to hash file cache identity");
    }
    return Status::OK();
}
#endif

} // namespace

struct AesGcmFileReader::Impl {
    std::shared_ptr<AuthenticatedBlockCache> block_cache;
    RuntimeProfile::Counter* blocks_read = nullptr;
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

AesGcmFileReader::AesGcmFileReader(io::FileReaderSPtr input, RuntimeState* state)
        : _input(std::move(input)), _state(state), _impl(std::make_unique<Impl>()) {}

AesGcmFileReader::~AesGcmFileReader() = default;

Status AesGcmFileReader::create(io::FileReaderSPtr input, const AesGcmReadOptions& options,
                                const io::IOContext* io_ctx, io::FileReaderSPtr* output) {
    auto reader = std::shared_ptr<AesGcmFileReader>(
            new AesGcmFileReader(std::move(input), options.state));
    RETURN_IF_ERROR(reader->_open(options, io_ctx));
    *output = std::move(reader);
    return Status::OK();
}

Status AesGcmFileReader::close() {
    _impl.reset();
    return _input->close();
}
const io::Path& AesGcmFileReader::path() const {
    return _input->path();
}
size_t AesGcmFileReader::size() const {
    return _impl == nullptr ? 0 : _impl->logical_size;
}
bool AesGcmFileReader::closed() const {
    return _impl == nullptr || _input->closed();
}
int64_t AesGcmFileReader::mtime() const {
    return _input->mtime();
}
void AesGcmFileReader::_collect_profile_at_runtime() {
    _input->collect_profile_at_runtime();
}
void AesGcmFileReader::_collect_profile_before_close() {
    _input->collect_profile_before_close();
}

Status AesGcmFileReader::_check_stop(const io::IOContext* io_ctx) const {
    if (_state != nullptr && _state->is_cancelled()) {
        return _state->cancel_reason();
    }
    if (io_ctx != nullptr && io_ctx->should_stop) {
        return Status::EndOfFile("Encrypted file scan stopped");
    }
    return Status::OK();
}

Status AesGcmFileReader::_read_physical(size_t offset, Slice result, const io::IOContext* io_ctx) {
    RETURN_IF_ERROR(_check_stop(io_ctx));
    size_t bytes_read = 0;
    RETURN_IF_ERROR(_input->read_at(offset, result, &bytes_read, io_ctx));
    RETURN_IF_ERROR(_check_stop(io_ctx));
    if (bytes_read != result.size) {
        return Status::Corruption("File encryption [TRUNCATED_AGS1_BLOCK]");
    }
    return Status::OK();
}

Status AesGcmFileReader::read_at_impl(size_t offset, Slice result, size_t* bytes_read,
                                      const io::IOContext* io_ctx) {
    *bytes_read = 0;
    RETURN_IF_ERROR(_check_stop(io_ctx));
    if (closed()) {
        return Status::IOError("Encrypted file reader is closed");
    }
    const size_t length = size();
    if (offset >= length) {
        return Status::OK();
    }
#if __has_include(<parquet/encryption/encryption_internal.h>)
    const size_t requested = std::min(result.size, length - offset);
    size_t copied = 0;
    while (copied < requested) {
        const size_t position = offset + copied;
        RETURN_IF_ERROR(_decrypt_block(position / AGS_BLOCK_BYTES, io_ctx));
        const size_t in_block = position % AGS_BLOCK_BYTES;
        const size_t count =
                std::min(requested - copied, _impl->block->plaintext.size() - in_block);
        memcpy(result.data + copied, _impl->block->plaintext.data() + in_block, count);
        copied += count;
    }
    *bytes_read = copied;
    return Status::OK();
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}
Status AesGcmFileReader::_open(const AesGcmReadOptions& options, const io::IOContext* io_ctx) {
    RETURN_IF_ERROR(_check_stop(io_ctx));
    const auto& info = options.encryption;
    if (!info.__isset.version || info.version != 2 || !info.__isset.key ||
        (info.key.size() != 16 && info.key.size() != 24 && info.key.size() != 32) ||
        !info.__isset.aad_prefix || info.aad_prefix.size() > 65536 || options.file.file_size <= 0 ||
        (info.__isset.column_keys && !info.column_keys.empty())) {
        return Status::InvalidArgument("File encryption [INVALID_DESCRIPTOR]");
    }
    const size_t physical_size = _input->size();
    if (!std::cmp_equal(physical_size, options.file.file_size) ||
        physical_size < AGS_HEADER_BYTES + AGS_TAG_NONCE_BYTES) {
        return Status::Corruption("File encryption [INVALID_AGS1_SIZE]");
    }
    std::array<uint8_t, AGS_HEADER_BYTES> header;
    RETURN_IF_ERROR(_read_physical(0, {header.data(), header.size()}, io_ctx));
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
        _impl->logical_size =
                blocks * AGS_BLOCK_BYTES + (tail == 0 ? 0 : tail - AGS_TAG_NONCE_BYTES);
        _impl->key = ::arrow::util::SecureString(std::string(info.key));
        _impl->aad_prefix = info.aad_prefix;
        RETURN_IF_ERROR(ags1_cache_identity(options, &_impl->identity));
        // Standalone readers have no query cache and retain only their current authenticated block.
        if (options.cache != nullptr) {
            _impl->block_cache = options.cache->get<AuthenticatedBlockCache>(
                    "iceberg-authenticated-ags1-blocks",
                    [] { return std::make_shared<AuthenticatedBlockCache>(); });
        }
        // AGS1 frames each GCM block without Parquet's four-byte module length prefix.
        _impl->decryptor = std::make_unique<::parquet::encryption::AesDecryptor>(
                ::parquet::ParquetCipher::AES_GCM_V1, static_cast<int32_t>(info.key.size()), true,
                false);
        if (options.profile != nullptr) {
            _impl->blocks_read =
                    ADD_COUNTER(options.profile, options.blocks_read_counter, TUnit::UNIT);
        }
        if (_impl->logical_size == 0 || tail == AGS_TAG_NONCE_BYTES) {
            // An empty terminal block still authenticates EOF, including an exact-MB plaintext.
            RETURN_IF_ERROR(_decrypt_block(blocks, io_ctx));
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

Status AesGcmFileReader::_decrypt_block(size_t index, const io::IOContext* io_ctx) {
#if __has_include(<parquet/encryption/encryption_internal.h>)
    // Cancellation also applies to a cache hit: no authenticated bytes may outlive the stopped read.
    RETURN_IF_ERROR(_check_stop(io_ctx));
    // A logical reader can request several slices from the same AGS1 block even without a shared query cache.
    if (_impl->block != nullptr && _impl->block_index == index) {
        return Status::OK();
    }
    const std::string cache_key = _impl->identity + ":" + std::to_string(index);
    // Only successful authentication publishes blocks; a different key/AAD cannot hit this entry.
    if (_impl->block_cache != nullptr) {
        auto cached = _impl->block_cache->get(cache_key);
        if (cached != nullptr) {
            _impl->block = std::move(cached);
            _impl->block_index = index;
            return Status::OK();
        }
    }
    const size_t physical_offset = AGS_HEADER_BYTES + index * AGS_CIPHER_BLOCK_BYTES;
    const size_t size = std::min(AGS_CIPHER_BLOCK_BYTES, _input->size() - physical_offset);
    try {
        _impl->ciphertext.resize(size);
        // Standalone schema readers may omit profiling; authentication must not depend on metrics.
        if (_impl->blocks_read != nullptr) {
            COUNTER_UPDATE(_impl->blocks_read, 1);
        }
        RETURN_IF_ERROR(_read_physical(physical_offset, {_impl->ciphertext.data(), size}, io_ctx));
        std::string aad = _impl->aad_prefix;
        for (int byte = 0; byte < 4; ++byte) {
            aad.push_back(static_cast<char>((index >> (8 * byte)) & 255));
        }
        auto block = std::make_shared<AuthenticatedBlock>();
        block->plaintext.resize(size - AGS_TAG_NONCE_BYTES);
        const int32_t written = _impl->decryptor->Decrypt(
                _impl->ciphertext, _impl->key.as_span(),
                {reinterpret_cast<const uint8_t*>(aad.data()), aad.size()}, block->plaintext);
        if (written != block->plaintext.size()) {
            return Status::Corruption("File encryption [INVALID_AGS1_PLAINTEXT_SIZE]");
        }
        _impl->block = _impl->block_cache != nullptr
                               ? _impl->block_cache->put(cache_key, std::move(block))
                               : std::move(block);
        _impl->block_index = index;
        return Status::OK();
    } catch (const Exception& failure) {
        return failure.to_status();
    } catch (const std::exception&) {
        _impl->block.reset();
        return Status::Corruption("File encryption [AGS1_DECRYPTION_FAILED]");
    }
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

} // namespace doris
