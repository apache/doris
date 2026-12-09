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

#include "util/sha.h"

#include <glog/logging.h>
#include <openssl/evp.h>

#include <string_view>

namespace doris {

constexpr static char dig_vec_lower[] = "0123456789abcdef";

SHA1Digest::SHA1Digest() : _sha_ctx(EVP_MD_CTX_new()) {
    CHECK(_sha_ctx != nullptr);
}
SHA1Digest::~SHA1Digest() {
    EVP_MD_CTX_free(_sha_ctx);
}

void SHA1Digest::reset(const void* data, size_t length) {
    EVP_DigestInit_ex(_sha_ctx, EVP_sha1(), nullptr);
    EVP_DigestUpdate(_sha_ctx, data, length);
}

std::string_view SHA1Digest::digest() {
    unsigned char buf[SHA_DIGEST_LENGTH] = {0};
    unsigned int len = 0;
    EVP_DigestFinal_ex(_sha_ctx, buf, &len);

    char* to = _reuse_hex;
    for (int i = 0; i < SHA_DIGEST_LENGTH; ++i) {
        *to++ = dig_vec_lower[buf[i] >> 4];
        *to++ = dig_vec_lower[buf[i] & 0x0F];
    }

    return std::string_view {_reuse_hex, _reuse_hex + 2 * SHA_DIGEST_LENGTH};
}

SHA224Digest::SHA224Digest() : _sha224_ctx(EVP_MD_CTX_new()) {
    CHECK(_sha224_ctx != nullptr);
}
SHA224Digest::~SHA224Digest() {
    EVP_MD_CTX_free(_sha224_ctx);
}

void SHA224Digest::reset(const void* data, size_t length) {
    EVP_DigestInit_ex(_sha224_ctx, EVP_sha224(), nullptr);
    EVP_DigestUpdate(_sha224_ctx, data, length);
}

std::string_view SHA224Digest::digest() {
    unsigned char buf[SHA224_DIGEST_LENGTH] = {0};
    unsigned int len = 0;
    EVP_DigestFinal_ex(_sha224_ctx, buf, &len);

    char* to = _reuse_hex;
    for (int i = 0; i < SHA224_DIGEST_LENGTH; ++i) {
        *to++ = dig_vec_lower[buf[i] >> 4];
        *to++ = dig_vec_lower[buf[i] & 0x0F];
    }

    return std::string_view {_reuse_hex, _reuse_hex + 2 * SHA224_DIGEST_LENGTH};
}

SHA256Digest::SHA256Digest() : _sha256_ctx(EVP_MD_CTX_new()) {
    CHECK(_sha256_ctx != nullptr);
}
SHA256Digest::~SHA256Digest() {
    EVP_MD_CTX_free(_sha256_ctx);
}

void SHA256Digest::reset(const void* data, size_t length) {
    EVP_DigestInit_ex(_sha256_ctx, EVP_sha256(), nullptr);
    EVP_DigestUpdate(_sha256_ctx, data, length);
}

std::string_view SHA256Digest::digest() {
    unsigned char buf[SHA256_DIGEST_LENGTH] = {0};
    unsigned int len = 0;
    EVP_DigestFinal_ex(_sha256_ctx, buf, &len);

    char* to = _reuse_hex;
    for (int i = 0; i < SHA256_DIGEST_LENGTH; ++i) {
        *to++ = dig_vec_lower[buf[i] >> 4];
        *to++ = dig_vec_lower[buf[i] & 0x0F];
    }

    return std::string_view {_reuse_hex, _reuse_hex + 2 * SHA256_DIGEST_LENGTH};
}

SHA384Digest::SHA384Digest() : _sha384_ctx(EVP_MD_CTX_new()) {
    CHECK(_sha384_ctx != nullptr);
}
SHA384Digest::~SHA384Digest() {
    EVP_MD_CTX_free(_sha384_ctx);
}

void SHA384Digest::reset(const void* data, size_t length) {
    EVP_DigestInit_ex(_sha384_ctx, EVP_sha384(), nullptr);
    EVP_DigestUpdate(_sha384_ctx, data, length);
}

std::string_view SHA384Digest::digest() {
    unsigned char buf[SHA384_DIGEST_LENGTH] = {0};
    unsigned int len = 0;
    EVP_DigestFinal_ex(_sha384_ctx, buf, &len);

    char* to = _reuse_hex;
    for (int i = 0; i < SHA384_DIGEST_LENGTH; ++i) {
        *to++ = dig_vec_lower[buf[i] >> 4];
        *to++ = dig_vec_lower[buf[i] & 0x0F];
    }

    return std::string_view {_reuse_hex, _reuse_hex + 2 * SHA384_DIGEST_LENGTH};
}

SHA512Digest::SHA512Digest() : _sha512_ctx(EVP_MD_CTX_new()) {
    CHECK(_sha512_ctx != nullptr);
}
SHA512Digest::~SHA512Digest() {
    EVP_MD_CTX_free(_sha512_ctx);
}

void SHA512Digest::reset(const void* data, size_t length) {
    EVP_DigestInit_ex(_sha512_ctx, EVP_sha512(), nullptr);
    EVP_DigestUpdate(_sha512_ctx, data, length);
}

std::string_view SHA512Digest::digest() {
    unsigned char buf[SHA512_DIGEST_LENGTH] = {0};
    unsigned int len = 0;
    EVP_DigestFinal_ex(_sha512_ctx, buf, &len);

    char* to = _reuse_hex;
    for (int i = 0; i < SHA512_DIGEST_LENGTH; ++i) {
        *to++ = dig_vec_lower[buf[i] >> 4];
        *to++ = dig_vec_lower[buf[i] & 0x0F];
    }

    return std::string_view {_reuse_hex, _reuse_hex + 2 * SHA512_DIGEST_LENGTH};
}

} // namespace doris
