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

#include <openssl/evp.h>
#include <openssl/sha.h>

#include <memory>
#include <string_view>

namespace doris {

// Each reset() starts a new message. Call digest() once per message. An empty view
// indicates failure. A successful view remains valid until reset() or destruction.
using ShaCtx = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;

class SHA1Digest {
public:
    void reset(const void* data, size_t length);
    std::string_view digest();

private:
    ShaCtx _sha_ctx {nullptr, EVP_MD_CTX_free};
    char _reuse_hex[2 * SHA_DIGEST_LENGTH];
};

class SHA224Digest {
public:
    void reset(const void* data, size_t length);
    std::string_view digest();

private:
    ShaCtx _sha224_ctx {nullptr, EVP_MD_CTX_free};
    char _reuse_hex[2 * SHA224_DIGEST_LENGTH];
};

class SHA256Digest {
public:
    void reset(const void* data, size_t length);
    std::string_view digest();

private:
    ShaCtx _sha256_ctx {nullptr, EVP_MD_CTX_free};
    char _reuse_hex[2 * SHA256_DIGEST_LENGTH];
};

class SHA384Digest {
public:
    void reset(const void* data, size_t length);
    std::string_view digest();

private:
    ShaCtx _sha384_ctx {nullptr, EVP_MD_CTX_free};
    char _reuse_hex[2 * SHA384_DIGEST_LENGTH];
};

class SHA512Digest {
public:
    void reset(const void* data, size_t length);
    std::string_view digest();

private:
    ShaCtx _sha512_ctx {nullptr, EVP_MD_CTX_free};
    char _reuse_hex[2 * SHA512_DIGEST_LENGTH];
};
} // namespace doris
