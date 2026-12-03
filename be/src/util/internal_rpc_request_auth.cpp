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

#include "util/internal_rpc_request_auth.h"

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream.h>
#include <google/protobuf/message_lite.h>
#include <openssl/evp.h>
#include <openssl/x509.h>

#include <array>
#include <charconv>
#include <memory>
#include <string>
#include <system_error>

namespace doris {
namespace {

using DigestContext = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
using PublicKey = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;

class DigestOutputStream final : public google::protobuf::io::ZeroCopyOutputStream {
public:
    explicit DigestOutputStream(EVP_MD_CTX* context) : _context(context) {}

    bool Next(void** data, int* size) override {
        if (!flush()) {
            return false;
        }
        *data = _buffer.data();
        *size = static_cast<int>(_buffer.size());
        _used = *size;
        _count += *size;
        return true;
    }

    void BackUp(int count) override {
        _used -= count;
        _count -= count;
    }

    int64_t ByteCount() const override { return _count; }

    bool flush() {
        const bool ok = EVP_DigestUpdate(_context, _buffer.data(), _used) == 1;
        _used = 0;
        return ok;
    }

private:
    EVP_MD_CTX* _context;
    std::array<unsigned char, 4096> _buffer {};
    int _used = 0;
    int64_t _count = 0;
};

std::string encode_base64(std::string_view input) {
    std::string encoded(4 * ((input.size() + 2) / 3) + 1, '\0');
    const int size = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(encoded.data()),
                                     reinterpret_cast<const unsigned char*>(input.data()),
                                     static_cast<int>(input.size()));
    encoded.resize(size);
    return encoded;
}

bool decode_base64(std::string_view input, std::string* output) {
    // Both supported encodings are small and padded. Reject malformed, oversized or
    // non-canonical headers rather than feeding arbitrary allocations into OpenSSL.
    if (input.empty() || input.size() > 128 || input.size() % 4 != 0) {
        return false;
    }
    output->resize(input.size() / 4 * 3);
    int size = EVP_DecodeBlock(reinterpret_cast<unsigned char*>(output->data()),
                               reinterpret_cast<const unsigned char*>(input.data()),
                               static_cast<int>(input.size()));
    if (size < 0) {
        return false;
    }
    size -= input.back() == '=';
    size -= input.size() > 1 && input[input.size() - 2] == '=';
    output->resize(size);
    return encode_base64(*output) == input;
}

} // namespace

bool is_configured_rpc_public_key(std::string_view key, std::string_view trusted_keys) {
    if (key.empty()) {
        return false;
    }
    while (!trusted_keys.empty()) {
        const auto comma = trusted_keys.find(',');
        auto candidate = trusted_keys.substr(0, comma);
        const auto first = candidate.find_first_not_of(" \t");
        if (first != std::string_view::npos) {
            candidate = candidate.substr(first, candidate.find_last_not_of(" \t") - first + 1);
            if (candidate == key) {
                return true;
            }
        }
        if (comma == std::string_view::npos) {
            break;
        }
        trusted_keys.remove_prefix(comma + 1);
    }
    return false;
}

static bool verify_digest(std::string_view hash, std::string_view method, int64_t backend_id,
                          int32_t cluster_id, std::string_view public_key,
                          std::string_view timestamp, std::string_view signature, int64_t now_ms) {
    int64_t issued_at = 0;
    auto parsed = std::from_chars(timestamp.data(), timestamp.data() + timestamp.size(), issued_at);
    // Ordinary RPC authorizations expire. Validate range before
    // subtraction so even attacker-controlled INT64_MIN/MAX timestamps cannot overflow.
    if (parsed.ec != std::errc() || parsed.ptr != timestamp.data() + timestamp.size() ||
        issued_at < 0 || (method != "open_scanner" && issued_at < now_ms - 60000) ||
        issued_at > now_ms + 30000) {
        return false;
    }
    // Connectors persist one exported snapshot plan for later split opens and checkpoint
    // recovery. Its authority lasts until its FE key is revoked, not until a wall-clock TTL.
    std::string key_der;
    std::string signature_bytes;
    if (!decode_base64(public_key, &key_der) || !decode_base64(signature, &signature_bytes) ||
        key_der.size() != 44 || signature_bytes.size() != 64) {
        return false;
    }
    const auto* key_data = reinterpret_cast<const unsigned char*>(key_der.data());
    PublicKey key(d2i_PUBKEY(nullptr, &key_data, static_cast<long>(key_der.size())), EVP_PKEY_free);
    if (!key ||
        key_data != reinterpret_cast<const unsigned char*>(key_der.data() + key_der.size()) ||
        EVP_PKEY_id(key.get()) != EVP_PKEY_ED25519) {
        return false;
    }

    const std::string signed_data = "doris-rpc-v1\n" + std::string(method) + "\n" +
                                    std::to_string(backend_id) + "\n" + std::to_string(cluster_id) +
                                    "\n" + std::string(timestamp) + "\n" + encode_base64(hash);
    DigestContext verifier(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    return verifier &&
           EVP_DigestVerifyInit(verifier.get(), nullptr, nullptr, nullptr, key.get()) == 1 &&
           EVP_DigestVerify(verifier.get(),
                            reinterpret_cast<const unsigned char*>(signature_bytes.data()),
                            signature_bytes.size(),
                            reinterpret_cast<const unsigned char*>(signed_data.data()),
                            signed_data.size()) == 1;
}

bool verify_internal_rpc_request(const google::protobuf::MessageLite& request,
                                 std::string_view method, int64_t backend_id, int32_t cluster_id,
                                 std::string_view public_key, std::string_view timestamp,
                                 std::string_view signature, int64_t now_ms) {
    DigestContext digest(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!digest || EVP_DigestInit_ex(digest.get(), EVP_sha256(), nullptr) != 1) {
        return false;
    }
    DigestOutputStream stream(digest.get());
    {
        google::protobuf::io::CodedOutputStream output(&stream);
        output.SetSerializationDeterministic(true);
        if (!request.SerializeToCodedStream(&output) || output.HadError()) {
            return false;
        }
    }
    std::array<unsigned char, EVP_MAX_MD_SIZE> hash {};
    unsigned int hash_size = 0;
    if (!stream.flush() || EVP_DigestFinal_ex(digest.get(), hash.data(), &hash_size) != 1) {
        return false;
    }
    return verify_digest({reinterpret_cast<const char*>(hash.data()), hash_size}, method,
                         backend_id, cluster_id, public_key, timestamp, signature, now_ms);
}

bool verify_internal_rpc_bytes(std::string_view bytes, std::string_view method, int64_t backend_id,
                               int32_t cluster_id, std::string_view public_key,
                               std::string_view timestamp, std::string_view signature,
                               int64_t now_ms, std::string_view domain) {
    std::array<unsigned char, EVP_MAX_MD_SIZE> hash {};
    unsigned int hash_size = 0;
    DigestContext digest(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!digest || EVP_DigestInit_ex(digest.get(), EVP_sha256(), nullptr) != 1 ||
        EVP_DigestUpdate(digest.get(), domain.data(), domain.size()) != 1 ||
        EVP_DigestUpdate(digest.get(), bytes.data(), bytes.size()) != 1 ||
        EVP_DigestFinal_ex(digest.get(), hash.data(), &hash_size) != 1) {
        return false;
    }
    return verify_digest({reinterpret_cast<const char*>(hash.data()), hash_size}, method,
                         backend_id, cluster_id, public_key, timestamp, signature, now_ms);
}

} // namespace doris
