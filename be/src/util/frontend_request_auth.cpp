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

#include "util/frontend_request_auth.h"

#include <gen_cpp/internal_service.pb.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>

#include <memory>
#include <string>

namespace doris {

std::string frontend_fragment_metadata(const PExecPlanFragmentRequest& request) {
    auto version = request.has_version() ? request.version() : PFragmentRequestVersion::VERSION_1;
    return std::string(request.compact() ? "1:" : "0:") + std::to_string(version);
}

std::string frontend_start_metadata(const PExecPlanFragmentStartRequest& request) {
    return std::to_string(request.query_id().hi()) + ":" + std::to_string(request.query_id().lo());
}

std::string frontend_jdbc_metadata(const PJdbcTestConnectionRequest& request) {
    return std::to_string(request.jdbc_table_type());
}

Status verify_frontend_request_auth(std::string_view method, std::string_view payload,
                                    std::string_view metadata, const PFrontendRequestAuth& auth,
                                    std::string_view cluster_token, int64_t now_ms) {
    // An absent credential must not match an uninitialized BE, and an old signed request
    // must not remain a reusable executable payload after its five-minute delivery window.
    if (cluster_token.empty() || auth.signature().size() != 32 || !auth.has_timestamp_ms() ||
        auth.timestamp_ms() < now_ms - 300000 || auth.timestamp_ms() > now_ms + 30000) {
        return Status::NotAuthorized("Invalid or expired frontend request authentication");
    }
    std::string prefix = "doris-fe-rpc-v1\n" + std::string(method) + "\n" +
                         std::to_string(auth.timestamp_ms()) + "\n" +
                         std::to_string(metadata.size()) + "\n";
    std::unique_ptr<HMAC_CTX, decltype(&HMAC_CTX_free)> ctx(HMAC_CTX_new(), HMAC_CTX_free);
    unsigned char signature[EVP_MAX_MD_SIZE];
    unsigned int length = 0;
    auto update = [&](std::string_view value) {
        return HMAC_Update(ctx.get(), reinterpret_cast<const unsigned char*>(value.data()),
                           value.size());
    };
    // Crypto failures reject the operation; they must never fall back to unauthenticated execution.
    if (!ctx ||
        HMAC_Init_ex(ctx.get(), cluster_token.data(), static_cast<int>(cluster_token.size()),
                     EVP_sha256(), nullptr) != 1 ||
        update(prefix) != 1 || update(metadata) != 1 || update("\n") != 1 || update(payload) != 1 ||
        HMAC_Final(ctx.get(), signature, &length) != 1) {
        return Status::InternalError("Cannot verify frontend request authentication");
    }
    // Constant-time comparison avoids revealing the expected authenticator byte by byte.
    if (length != auth.signature().size() ||
        CRYPTO_memcmp(signature, auth.signature().data(), length) != 0) {
        return Status::NotAuthorized("Invalid or expired frontend request authentication");
    }
    return Status::OK();
}

} // namespace doris
