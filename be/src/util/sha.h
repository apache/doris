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

#include <string_view>

namespace doris {

class SHA1Digest {
public:
    SHA1Digest();
    ~SHA1Digest();
    SHA1Digest(const SHA1Digest&) = delete;
    SHA1Digest& operator=(const SHA1Digest&) = delete;

    void reset(const void* data, size_t length);
    std::string_view digest();

private:
    EVP_MD_CTX* _sha_ctx;
    char _reuse_hex[2 * SHA_DIGEST_LENGTH];
};

class SHA224Digest {
public:
    SHA224Digest();
    ~SHA224Digest();
    SHA224Digest(const SHA224Digest&) = delete;
    SHA224Digest& operator=(const SHA224Digest&) = delete;

    void reset(const void* data, size_t length);
    std::string_view digest();

private:
    EVP_MD_CTX* _sha224_ctx;
    char _reuse_hex[2 * SHA224_DIGEST_LENGTH];
};

class SHA256Digest {
public:
    SHA256Digest();
    ~SHA256Digest();
    SHA256Digest(const SHA256Digest&) = delete;
    SHA256Digest& operator=(const SHA256Digest&) = delete;

    void reset(const void* data, size_t length);
    std::string_view digest();

private:
    EVP_MD_CTX* _sha256_ctx;
    char _reuse_hex[2 * SHA256_DIGEST_LENGTH];
};

class SHA384Digest {
public:
    SHA384Digest();
    ~SHA384Digest();
    SHA384Digest(const SHA384Digest&) = delete;
    SHA384Digest& operator=(const SHA384Digest&) = delete;

    void reset(const void* data, size_t length);
    std::string_view digest();

private:
    EVP_MD_CTX* _sha384_ctx;
    char _reuse_hex[2 * SHA384_DIGEST_LENGTH];
};

class SHA512Digest {
public:
    SHA512Digest();
    ~SHA512Digest();
    SHA512Digest(const SHA512Digest&) = delete;
    SHA512Digest& operator=(const SHA512Digest&) = delete;

    void reset(const void* data, size_t length);
    std::string_view digest();

private:
    EVP_MD_CTX* _sha512_ctx;
    char _reuse_hex[2 * SHA512_DIGEST_LENGTH];
};
} // namespace doris
