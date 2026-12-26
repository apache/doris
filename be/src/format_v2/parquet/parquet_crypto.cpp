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

#include "format_v2/parquet/parquet_crypto.h"

#include <openssl/crypto.h>
#include <thrift/protocol/TCompactProtocol.h>
#include <thrift/transport/TBufferTransports.h>

#include <algorithm>
#include <limits>
#include <map>
#include <string>
#include <type_traits>
#include <utility>

#include "gen_cpp/PlanNodes_types.h"
#include "util/coding.h"
#include "util/defer_op.h"

#if __has_include(<parquet/encryption/encryption_internal.h>)
#include <arrow/util/secure_string.h>
#include <parquet/encryption/encryption_internal.h>
#endif

namespace doris::format::parquet {

#if __has_include(<parquet/encryption/encryption_internal.h>)
namespace crypto_detail {
// The externally linked Impl types share this key. An anonymous-namespace key makes GCC
// reject their members with -Wsubobject-linkage when this file is included in a unity build.
struct FileKey {
    ::arrow::util::SecureString key;
    std::shared_ptr<const std::string> file_aad;
};
} // namespace crypto_detail
#endif

namespace {

using apache::thrift::protocol::TCompactProtocol;
using apache::thrift::protocol::TList;
using apache::thrift::protocol::TMap;
using apache::thrift::protocol::TProtocolException;
using apache::thrift::protocol::TSet;
using apache::thrift::protocol::TType;
using apache::thrift::transport::TMemoryBuffer;

constexpr size_t MAX_FOOTER_NATIVE_ELEMENT_BYTES =
        std::max({sizeof(tparquet::ColumnChunk), sizeof(tparquet::SchemaElement),
                  sizeof(tparquet::RowGroup), sizeof(tparquet::ColumnMetaData)});
constexpr size_t MAX_INDEX_NATIVE_ELEMENT_BYTES =
        std::max({sizeof(std::string), sizeof(tparquet::PageLocation), sizeof(int64_t)});

class BoundedCryptoProtocol : public TCompactProtocol {
public:
    explicit BoundedCryptoProtocol(const std::shared_ptr<TMemoryBuffer>& transport, int limit,
                                   size_t max_element_size = MAX_FOOTER_NATIVE_ELEMENT_BYTES,
                                   int container_limit = 65536)
            : TCompactProtocol(transport, limit, container_limit),
              _max_element_size(max_element_size) {}

protected:
    void checkReadBytesAvailable(TList& list) override {
        TCompactProtocol::checkReadBytesAvailable(list);
        charge(list.size_, _max_element_size);
    }
    void checkReadBytesAvailable(TSet& set) override {
        TCompactProtocol::checkReadBytesAvailable(set);
        charge(set.size_, _max_element_size);
    }
    void checkReadBytesAvailable(TMap& map) override {
        TCompactProtocol::checkReadBytesAvailable(map);
        // Both the key and value containers contribute to the native allocation budget.
        charge(map.size_, _max_element_size);
        charge(map.size_, _max_element_size);
    }

    void charge(uint32_t count, size_t element_size) {
        // Generated readers resize their statically typed vectors without checking the wire element
        // type: a list advertised as BYTE can still allocate ColumnChunks. Charge every element at
        // its expected native size, independently of the wire type.
        if (count > _budget / element_size) {
            throw TProtocolException(TProtocolException::SIZE_LIMIT);
        }
        _budget -= count * element_size;
    }

private:
    const size_t _max_element_size;
    size_t _budget = MAX_ENCRYPTED_PARQUET_MODULE_BYTES;
};

class BoundedIndexProtocol final : public BoundedCryptoProtocol {
public:
    BoundedIndexProtocol(const std::shared_ptr<TMemoryBuffer>& transport, int limit,
                         bool column_index)
            // A 22,000-page nested column can have 66,000 histogram bins. Index lists are bounded
            // by native bytes, while the general/footer protocol retains its 65,536-element cap.
            : BoundedCryptoProtocol(
                      transport, limit, MAX_INDEX_NATIVE_ELEMENT_BYTES,
                      static_cast<int>(MAX_ENCRYPTED_PARQUET_MODULE_BYTES / sizeof(int64_t))),
              _column_index(column_index) {}

protected:
    using BoundedCryptoProtocol::checkReadBytesAvailable;

    uint32_t readStructBegin_virt(std::string& name) override {
        const auto bytes = TCompactProtocol::readStructBegin(name);
        ++_struct_depth;
        return bytes;
    }
    uint32_t readStructEnd_virt() override {
        const auto bytes = TCompactProtocol::readStructEnd();
        --_struct_depth;
        return bytes;
    }
    uint32_t readFieldBegin_virt(std::string& name, TType& type, int16_t& id) override {
        const auto bytes = TCompactProtocol::readFieldBegin(name, type, id);
        _field_type = type;
        _field_id = id;
        return bytes;
    }
    uint32_t skip_virt(TType type) override {
        // Thrift's template skip bypasses the virtual field/depth hooks. Its nested containers
        // must use the conservative root maximum rather than borrow a known field's smaller unit.
        const bool previous = std::exchange(_skipping, true);
        Defer restore {[this, previous] { _skipping = previous; }};
        return TCompactProtocol::skip(type);
    }
    void checkReadBytesAvailable(TList& list) override {
        TCompactProtocol::checkReadBytesAvailable(list);
        charge(list.size_, native_element_size());
    }

private:
    size_t native_element_size() const {
        if (_skipping || _struct_depth != 1 || _field_type != apache::thrift::protocol::T_LIST) {
            return MAX_INDEX_NATIVE_ELEMENT_BYTES;
        }
        // These are expected Parquet field IDs, not the untrusted advertised list element type.
        // Charging i64 histograms as strings would reject 3M counters needing only 24 MiB.
        if (_column_index) {
            switch (_field_id) {
            case 1: // null_pages: conservatively cover the packed bitmap's native words.
            case 5: // null_counts
            case 6: // repetition_level_histograms
            case 7: // definition_level_histograms
                return sizeof(int64_t);
            case 2: // min_values
            case 3: // max_values
                return sizeof(std::string);
            default:
                return MAX_INDEX_NATIVE_ELEMENT_BYTES;
            }
        }
        switch (_field_id) {
        case 1: // page_locations
            return sizeof(tparquet::PageLocation);
        case 2: // unencoded_byte_array_data_bytes
            return sizeof(int64_t);
        default:
            return MAX_INDEX_NATIVE_ELEMENT_BYTES;
        }
    }

    const bool _column_index;
    uint32_t _struct_depth = 0;
    TType _field_type = apache::thrift::protocol::T_STOP;
    int16_t _field_id = 0;
    bool _skipping = false;
};

template <typename T>
Status deserialize_bounded(std::span<const uint8_t> bytes, uint32_t* consumed, T* metadata) {
    if (bytes.empty() || bytes.size() > MAX_ENCRYPTED_PARQUET_MODULE_BYTES) {
        return Status::Corruption("File encryption [INVALID_METADATA_SIZE]");
    }
    try {
        auto configuration = std::make_shared<apache::thrift::TConfiguration>();
        configuration->setMaxMessageSize(static_cast<int>(bytes.size()));
        configuration->setRecursionLimit(64);
        auto transport = std::make_shared<TMemoryBuffer>(const_cast<uint8_t*>(bytes.data()),
                                                         static_cast<uint32_t>(bytes.size()),
                                                         TMemoryBuffer::OBSERVE, configuration);
        if constexpr (std::is_same_v<T, tparquet::ColumnIndex> ||
                      std::is_same_v<T, tparquet::OffsetIndex>) {
            BoundedIndexProtocol protocol(transport, static_cast<int>(bytes.size()),
                                          std::is_same_v<T, tparquet::ColumnIndex>);
            metadata->read(&protocol);
        } else {
            // Page headers keep their existing protocol and avoid index-only field tracking.
            BoundedCryptoProtocol protocol(transport, static_cast<int>(bytes.size()));
            metadata->read(&protocol);
        }
        *consumed = static_cast<uint32_t>(bytes.size()) - transport->available_read();
        return Status::OK();
    } catch (const Exception& e) {
        return e.to_status();
    } catch (const std::exception&) {
        // Thrift exceptions may quote binary fields, including footer key-retrieval metadata.
        return Status::Corruption("File encryption [INVALID_METADATA]");
    }
}

#if __has_include(<parquet/encryption/encryption_internal.h>)
Status decrypt_module(::parquet::encryption::AesDecryptor* decryptor,
                      const crypto_detail::FileKey& key, const std::string& aad,
                      std::span<const uint8_t> bytes, DorisVector<uint8_t>* plaintext) {
    if (bytes.size() < 4 || bytes.size() > MAX_ENCRYPTED_PARQUET_MODULE_BYTES ||
        decode_fixed32_le(bytes.data()) != bytes.size() - 4) {
        return Status::Corruption("File encryption [INVALID_MODULE_SIZE]");
    }
    try {
        const auto length = decryptor->PlaintextLength(static_cast<int32_t>(bytes.size()));
        plaintext->resize(length);
        auto aad_bytes = std::span(reinterpret_cast<const uint8_t*>(aad.data()), aad.size());
        const int32_t actual = decryptor->Decrypt(bytes, key.key.as_span(), aad_bytes,
                                                  std::span(plaintext->data(), plaintext->size()));
        if (actual != length) {
            return Status::Corruption("File encryption [INVALID_PLAINTEXT_SIZE]");
        }
        return Status::OK();
    } catch (const Exception& e) {
        return e.to_status();
    } catch (const std::exception&) {
        plaintext->clear();
        return Status::Corruption("File encryption [DECRYPTION_FAILED]");
    }
}
#endif
} // namespace

Status validate_crypto_metadata_padding(std::span<const uint8_t> bytes, uint32_t consumed) {
    DORIS_CHECK(consumed <= bytes.size());
    // parquet-mr Util.write encrypts the entire TMemoryBuffer backing array. A 28-byte header
    // can therefore contain 72 authenticated zero bytes from its initial 100-byte capacity.
    // The module framing/tag was already verified; only this writer's zero padding is accepted.
    const auto padding = bytes.subspan(consumed);
    if (!std::ranges::all_of(padding, [](uint8_t value) { return value == 0; })) {
        return Status::Corruption("File encryption [TRAILING_METADATA]");
    }
    return Status::OK();
}

Status deserialize_crypto_metadata(std::span<const uint8_t> bytes, uint32_t* consumed,
                                   tparquet::FileCryptoMetaData* metadata) {
    return deserialize_bounded(bytes, consumed, metadata);
}
Status deserialize_crypto_metadata(std::span<const uint8_t> bytes, uint32_t* consumed,
                                   tparquet::FileMetaData* metadata) {
    return deserialize_bounded(bytes, consumed, metadata);
}
Status deserialize_crypto_metadata(std::span<const uint8_t> bytes, uint32_t* consumed,
                                   tparquet::PageHeader* metadata) {
    return deserialize_bounded(bytes, consumed, metadata);
}

Status deserialize_crypto_metadata(std::span<const uint8_t> bytes, uint32_t* consumed,
                                   tparquet::ColumnMetaData* metadata) {
    return deserialize_bounded(bytes, consumed, metadata);
}
Status deserialize_crypto_metadata(std::span<const uint8_t> bytes, uint32_t* consumed,
                                   tparquet::ColumnIndex* metadata) {
    return deserialize_bounded(bytes, consumed, metadata);
}
Status deserialize_crypto_metadata(std::span<const uint8_t> bytes, uint32_t* consumed,
                                   tparquet::OffsetIndex* metadata) {
    return deserialize_bounded(bytes, consumed, metadata);
}
Status deserialize_crypto_metadata(std::span<const uint8_t> bytes, uint32_t* consumed,
                                   tparquet::BloomFilterHeader* metadata) {
    return deserialize_bounded(bytes, consumed, metadata);
}

struct ParquetFileCrypto::Impl {
#if __has_include(<parquet/encryption/encryption_internal.h>)
    std::shared_ptr<const crypto_detail::FileKey> key;
    ::parquet::ParquetCipher::type cipher = ::parquet::ParquetCipher::AES_GCM_V1;
    DorisMap<int32_t, std::shared_ptr<const crypto_detail::FileKey>> column_keys;
#endif
};
struct ParquetColumnCrypto::Impl {
#if __has_include(<parquet/encryption/encryption_internal.h>)
    std::shared_ptr<const crypto_detail::FileKey> key;
    std::unique_ptr<::parquet::encryption::AesDecryptor> header;
    std::unique_ptr<::parquet::encryption::AesDecryptor> data;
    int16_t row_group;
    int16_t column;
#endif
};

ParquetFileCrypto::ParquetFileCrypto(std::unique_ptr<Impl> impl) : _impl(std::move(impl)) {}
ParquetFileCrypto::~ParquetFileCrypto() = default;
ParquetColumnCrypto::ParquetColumnCrypto(std::unique_ptr<Impl> impl) : _impl(std::move(impl)) {}
ParquetColumnCrypto::~ParquetColumnCrypto() = default;

Status ParquetFileCrypto::create(const TFileEncryptionInfo& info,
                                 const tparquet::FileCryptoMetaData& metadata,
                                 std::shared_ptr<ParquetFileCrypto>* crypto) {
    if (!info.__isset.version || (info.version != 1 && info.version != 2) || !info.__isset.key ||
        (info.key.size() != 16 && info.key.size() != 24 && info.key.size() != 32) ||
        !info.__isset.aad_prefix || info.aad_prefix.size() > 65536) {
        return Status::InvalidArgument("File encryption [INVALID_DESCRIPTOR]");
    }
    if (info.__isset.column_keys) {
        if (info.version != 2 || info.column_keys.size() > 65536) {
            return Status::InvalidArgument("File encryption [INVALID_COLUMN_KEYS]");
        }
        for (const auto& [ordinal, key] : info.column_keys) {
            if (ordinal < 0 || (ordinal & 65535) > 32767 ||
                (key.size() != 16 && key.size() != 24 && key.size() != 32)) {
                return Status::InvalidArgument("File encryption [INVALID_COLUMN_KEYS]");
            }
        }
    }
    const auto& algorithm = metadata.encryption_algorithm;
    if (algorithm.__isset.AES_GCM_V1 == algorithm.__isset.AES_GCM_CTR_V1) {
        return Status::NotSupported("File encryption [UNSUPPORTED_CIPHER]");
    }
    std::string file_aad;
    const auto validate_aad = [&](const auto& aes) -> Status {
        if (!aes.__isset.aad_file_unique || aes.aad_file_unique.size() != 8) {
            return Status::Corruption("File encryption [INVALID_FILE_AAD]");
        }
        if (aes.supply_aad_prefix && info.aad_prefix.empty()) {
            return Status::InvalidArgument("File encryption [MISSING_AAD]");
        }
        if ((!aes.aad_prefix.empty() && aes.aad_prefix != info.aad_prefix) ||
            (aes.aad_prefix.empty() && !aes.supply_aad_prefix && !info.aad_prefix.empty())) {
            return Status::InvalidArgument("File encryption [AAD_MISMATCH]");
        }
        file_aad = info.aad_prefix + aes.aad_file_unique;
        return Status::OK();
    };
    RETURN_IF_ERROR(algorithm.__isset.AES_GCM_V1 ? validate_aad(algorithm.AES_GCM_V1)
                                                 : validate_aad(algorithm.AES_GCM_CTR_V1));
#if __has_include(<parquet/encryption/encryption_internal.h>)
    auto impl = std::make_unique<Impl>();
    auto key = std::make_shared<crypto_detail::FileKey>();
    key->key = ::arrow::util::SecureString(std::string(info.key));
    key->file_aad = std::make_shared<const std::string>(std::move(file_aad));
    impl->cipher = algorithm.__isset.AES_GCM_CTR_V1 ? ::parquet::ParquetCipher::AES_GCM_CTR_V1
                                                    : ::parquet::ParquetCipher::AES_GCM_V1;
    impl->key = key;
    if (info.__isset.column_keys) {
        for (const auto& [ordinal, bytes] : info.column_keys) {
            auto column_key = std::make_shared<crypto_detail::FileKey>();
            column_key->key = ::arrow::util::SecureString(std::string(bytes));
            // AAD can be 64 KiB: duplicating it per physical column would amplify a bounded key map into GiBs.
            column_key->file_aad = key->file_aad;
            impl->column_keys.emplace(ordinal, std::move(column_key));
        }
    }
    crypto->reset(new ParquetFileCrypto(std::move(impl)));
    return Status::OK();
#else
    // Older prebuilt dependency bundles do not install PME internals. They must continue to
    // reject encrypted files explicitly until rebuilt with PARQUET_REQUIRE_ENCRYPTION=ON.
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status ParquetFileCrypto::decrypt_footer(std::span<const uint8_t> bytes,
                                         DorisVector<uint8_t>* plaintext) const {
#if __has_include(<parquet/encryption/encryption_internal.h>)
    try {
        auto decryptor = ::parquet::encryption::AesDecryptor::Make(
                ::parquet::ParquetCipher::AES_GCM_V1, static_cast<int32_t>(_impl->key->key.size()),
                true);
        return decrypt_module(decryptor.get(), *_impl->key,
                              ::parquet::encryption::CreateFooterAad(*_impl->key->file_aad), bytes,
                              plaintext);
    } catch (const std::exception&) {
        return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
    }
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status ParquetFileCrypto::verify_plaintext_footer(std::span<const uint8_t> bytes,
                                                  std::span<const uint8_t> signature) const {
    if (signature.size() != 28 || bytes.size() > MAX_ENCRYPTED_PARQUET_MODULE_BYTES - 28) {
        return Status::Corruption("File encryption [INVALID_FOOTER_SIGNATURE]");
    }
#if __has_include(<parquet/encryption/encryption_internal.h>)
    try {
        ::parquet::encryption::AesEncryptor signer(::parquet::ParquetCipher::AES_GCM_V1,
                                                   static_cast<int32_t>(_impl->key->key.size()),
                                                   true, false);
        const std::string aad = ::parquet::encryption::CreateFooterAad(*_impl->key->file_aad);
        DorisVector<uint8_t> signed_footer(bytes.size() + 28);
        const int32_t written = signer.SignedFooterEncrypt(
                bytes, _impl->key->key.as_span(),
                {reinterpret_cast<const uint8_t*>(aad.data()), aad.size()}, signature.first(12),
                signed_footer);
        if (written != signed_footer.size() ||
            CRYPTO_memcmp(signed_footer.data() + signed_footer.size() - 16, signature.data() + 12,
                          16) != 0) {
            return Status::Corruption("File encryption [FOOTER_AUTHENTICATION_FAILED]");
        }
        return Status::OK();
    } catch (const Exception& failure) {
        return failure.to_status();
    } catch (const std::exception&) {
        return Status::Corruption("File encryption [FOOTER_AUTHENTICATION_FAILED]");
    }
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status ParquetFileCrypto::decrypt_column_metadata(tparquet::ColumnChunk* column, int row_group,
                                                  int column_ordinal) const {
    RETURN_IF_ERROR(validate_column(*column, row_group, column_ordinal));
    if (!column->__isset.encrypted_column_metadata) {
        return Status::OK();
    }
    std::shared_ptr<ParquetColumnCrypto> crypto;
    RETURN_IF_ERROR(column_crypto(*column, row_group, column_ordinal, &crypto));
    DORIS_CHECK(crypto != nullptr);
    const auto& ciphertext = column->encrypted_column_metadata;
    DorisVector<uint8_t> plaintext;
    RETURN_IF_ERROR(crypto->decrypt_metadata(
            ParquetMetadataModule::COLUMN_METADATA,
            {reinterpret_cast<const uint8_t*>(ciphertext.data()), ciphertext.size()}, &plaintext));
    tparquet::ColumnMetaData metadata;
    uint32_t consumed = 0;
    RETURN_IF_ERROR(deserialize_crypto_metadata(plaintext, &consumed, &metadata));
    RETURN_IF_ERROR(validate_crypto_metadata_padding(plaintext, consumed));
    if (column->crypto_metadata.__isset.ENCRYPTION_WITH_COLUMN_KEY &&
        metadata.path_in_schema !=
                column->crypto_metadata.ENCRYPTION_WITH_COLUMN_KEY.path_in_schema) {
        return Status::Corruption("File encryption [COLUMN_PATH_MISMATCH]");
    }
    column->__set_meta_data(metadata);
    return Status::OK();
}

Status ParquetFileCrypto::validate_column_key_count(size_t expected) const {
#if __has_include(<parquet/encryption/encryption_internal.h>)
    if (expected != _impl->column_keys.size()) {
        return Status::InvalidArgument("File encryption [INVALID_COLUMN_KEYS]");
    }
    return Status::OK();
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status ParquetFileCrypto::validate_column(const tparquet::ColumnChunk& column, int row_group,
                                          int column_ordinal) {
    if ((column.__isset.encrypted_column_metadata && !column.__isset.crypto_metadata) ||
        (column.__isset.crypto_metadata &&
         (column.crypto_metadata.__isset.ENCRYPTION_WITH_FOOTER_KEY ==
          column.crypto_metadata.__isset.ENCRYPTION_WITH_COLUMN_KEY))) {
        return Status::Corruption("File encryption [INVALID_COLUMN_METADATA]");
    }
    if (column.__isset.crypto_metadata &&
        column.crypto_metadata.__isset.ENCRYPTION_WITH_COLUMN_KEY &&
        (!column.__isset.encrypted_column_metadata ||
         column.crypto_metadata.ENCRYPTION_WITH_COLUMN_KEY.path_in_schema.empty())) {
        return Status::Corruption("File encryption [INVALID_COLUMN_METADATA]");
    }
    if (!column.__isset.crypto_metadata) {
        return Status::OK();
    }
    if (row_group < 0 || row_group > std::numeric_limits<int16_t>::max() || column_ordinal < 0 ||
        column_ordinal > std::numeric_limits<int16_t>::max()) {
        return Status::NotSupported("File encryption [ORDINAL_OUT_OF_RANGE]");
    }
    return Status::OK();
}

Status ParquetFileCrypto::column_crypto(const tparquet::ColumnChunk& column, int row_group,
                                        int column_ordinal,
                                        std::shared_ptr<ParquetColumnCrypto>* crypto) const {
    crypto->reset();
    RETURN_IF_ERROR(validate_column(column, row_group, column_ordinal));
    if (!column.__isset.crypto_metadata) {
        return Status::OK();
    }
#if __has_include(<parquet/encryption/encryption_internal.h>)
    try {
        auto impl = std::make_unique<ParquetColumnCrypto::Impl>();
        if (column.crypto_metadata.__isset.ENCRYPTION_WITH_COLUMN_KEY) {
            const auto key = _impl->column_keys.find((row_group << 16) | column_ordinal);
            if (key == _impl->column_keys.end()) {
                return Status::InvalidArgument("File encryption [MISSING_COLUMN_KEY]");
            }
            impl->key = key->second;
        } else {
            impl->key = _impl->key;
        }
        impl->row_group = static_cast<int16_t>(row_group);
        impl->column = static_cast<int16_t>(column_ordinal);
        impl->header = ::parquet::encryption::AesDecryptor::Make(
                ::parquet::ParquetCipher::AES_GCM_V1, static_cast<int32_t>(impl->key->key.size()),
                true);
        // AES_GCM_CTR_V1 still authenticates every metadata module with GCM; only page payloads use CTR.
        impl->data = ::parquet::encryption::AesDecryptor::Make(
                _impl->cipher, static_cast<int32_t>(impl->key->key.size()), false);
        crypto->reset(new ParquetColumnCrypto(std::move(impl)));
        return Status::OK();
    } catch (const std::exception&) {
        return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
    }
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status ParquetColumnCrypto::decrypt_metadata(ParquetMetadataModule module,
                                             std::span<const uint8_t> bytes,
                                             DorisVector<uint8_t>* plaintext) {
#if __has_include(<parquet/encryption/encryption_internal.h>)
    // Index and Bloom modules bind the physical column and row group, but have no page ordinal.
    // In particular, a ColumnIndex (6) cannot authenticate an OffsetIndex (7) for the same column.
    return decrypt_module(_impl->header.get(), *_impl->key,
                          ::parquet::encryption::CreateModuleAad(
                                  *_impl->key->file_aad, static_cast<int8_t>(module),
                                  _impl->row_group, _impl->column, -1),
                          bytes, plaintext);
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status ParquetColumnCrypto::plaintext_size(int32_t ciphertext_size, int32_t* size) const {
#if __has_include(<parquet/encryption/encryption_internal.h>)
    if (ciphertext_size < 0 ||
        std::cmp_greater(ciphertext_size, MAX_ENCRYPTED_PARQUET_MODULE_BYTES)) {
        return Status::Corruption("File encryption [INVALID_MODULE_SIZE]");
    }
    try {
        *size = _impl->data->PlaintextLength(ciphertext_size);
        return Status::OK();
    } catch (const std::exception&) {
        return Status::Corruption("File encryption [INVALID_MODULE_SIZE]");
    }
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status ParquetColumnCrypto::decrypt_header(std::span<const uint8_t> bytes, bool dictionary,
                                           int32_t page, DorisVector<uint8_t>* plaintext) {
#if __has_include(<parquet/encryption/encryption_internal.h>)
    if (page < 0 || page > std::numeric_limits<int16_t>::max()) {
        return Status::NotSupported("File encryption [ORDINAL_OUT_OF_RANGE]");
    }
    const auto module = dictionary ? ::parquet::encryption::kDictionaryPageHeader
                                   : ::parquet::encryption::kDataPageHeader;
    return decrypt_module(
            _impl->header.get(), *_impl->key,
            ::parquet::encryption::CreateModuleAad(*_impl->key->file_aad, module, _impl->row_group,
                                                   _impl->column, page),
            bytes, plaintext);
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

Status ParquetColumnCrypto::decrypt_page(std::span<const uint8_t> bytes, bool dictionary,
                                         int32_t page, DorisVector<uint8_t>* plaintext) {
#if __has_include(<parquet/encryption/encryption_internal.h>)
    const auto module =
            dictionary ? ::parquet::encryption::kDictionaryPage : ::parquet::encryption::kDataPage;
    return decrypt_module(
            _impl->data.get(), *_impl->key,
            ::parquet::encryption::CreateModuleAad(*_impl->key->file_aad, module, _impl->row_group,
                                                   _impl->column, page),
            bytes, plaintext);
#else
    return Status::NotSupported("File encryption [PME_DEPENDENCY_UNAVAILABLE]");
#endif
}

} // namespace doris::format::parquet
