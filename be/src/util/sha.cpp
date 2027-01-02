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

#include <span>
#include <string_view>

namespace doris {

constexpr static char dig_vec_lower[] = "0123456789abcdef";

static void reset_sha(ShaCtx& ctx, const EVP_MD* method, const void* data, size_t length) {
    if (!ctx) {
        ctx.reset(EVP_MD_CTX_new());
        if (!ctx) {
            return;
        }
    } else {
        // Reuse the algorithm selected on the first successful initialization.
        method = nullptr;
    }
    if (EVP_DigestInit_ex(ctx.get(), method, nullptr) != 1 ||
        EVP_DigestUpdate(ctx.get(), data, length) != 1) {
        ctx.reset();
    }
}

static std::string_view finalize_sha(ShaCtx& ctx, std::span<char> hex) {
    if (!ctx) {
        return {};
    }
    unsigned char buf[EVP_MAX_MD_SIZE];
    unsigned int len = 0;
    if (EVP_DigestFinal_ex(ctx.get(), buf, &len) != 1 || len * 2 != hex.size()) {
        ctx.reset();
        return {};
    }
    char* to = hex.data();
    for (unsigned int i = 0; i < len; ++i) {
        *to++ = dig_vec_lower[buf[i] >> 4];
        *to++ = dig_vec_lower[buf[i] & 0x0F];
    }
    return {hex.data(), hex.size()};
}

void SHA1Digest::reset(const void* data, size_t length) {
    reset_sha(_sha_ctx, EVP_sha1(), data, length);
}

std::string_view SHA1Digest::digest() {
    return finalize_sha(_sha_ctx, _reuse_hex);
}

void SHA224Digest::reset(const void* data, size_t length) {
    reset_sha(_sha224_ctx, EVP_sha224(), data, length);
}

std::string_view SHA224Digest::digest() {
    return finalize_sha(_sha224_ctx, _reuse_hex);
}

void SHA256Digest::reset(const void* data, size_t length) {
    reset_sha(_sha256_ctx, EVP_sha256(), data, length);
}

std::string_view SHA256Digest::digest() {
    return finalize_sha(_sha256_ctx, _reuse_hex);
}

void SHA384Digest::reset(const void* data, size_t length) {
    reset_sha(_sha384_ctx, EVP_sha384(), data, length);
}

std::string_view SHA384Digest::digest() {
    return finalize_sha(_sha384_ctx, _reuse_hex);
}

void SHA512Digest::reset(const void* data, size_t length) {
    reset_sha(_sha512_ctx, EVP_sha512(), data, length);
}

std::string_view SHA512Digest::digest() {
    return finalize_sha(_sha512_ctx, _reuse_hex);
}

} // namespace doris
