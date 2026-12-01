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

#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>
#include <openssl/evp.h>
#include <openssl/x509.h>

#include <array>
#include <memory>
#include <string>

namespace doris {
namespace {

TEST(InternalRpcTrustTest, MatchesOnlyWholeNonemptyConfiguredPublicKeys) {
    EXPECT_TRUE(is_configured_rpc_public_key("key-a", "key-a, key-b"));
    EXPECT_TRUE(is_configured_rpc_public_key("key-b", "key-a,\tkey-b "));
    EXPECT_FALSE(is_configured_rpc_public_key("key", "key-a,key-b"));
    EXPECT_FALSE(is_configured_rpc_public_key("", ", ,"));
    EXPECT_FALSE(is_configured_rpc_public_key("key-a", ""));
}

std::string encode(const unsigned char* bytes, size_t size) {
    std::string result(4 * ((size + 2) / 3) + 1, '\0');
    int length = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(result.data()), bytes,
                                 static_cast<int>(size));
    result.resize(length);
    return result;
}

class InternalRpcRequestAuthTest : public testing::Test {
protected:
    void SetUp() override {
        std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> generator(
                EVP_PKEY_CTX_new_id(EVP_PKEY_ED25519, nullptr), EVP_PKEY_CTX_free);
        ASSERT_NE(generator, nullptr);
        ASSERT_EQ(EVP_PKEY_keygen_init(generator.get()), 1);
        EVP_PKEY* key = nullptr;
        ASSERT_EQ(EVP_PKEY_keygen(generator.get(), &key), 1);
        _key.reset(key);
        unsigned char* der = nullptr;
        const int der_size = i2d_PUBKEY(_key.get(), &der);
        ASSERT_GT(der_size, 0);
        _public_key = encode(der, der_size);
        OPENSSL_free(der);
        _request.set_value("test payload");
        _signature = sign("test_jdbc_connection", 42, "1700000000000");
    }

    std::string sign(const std::string& method, int64_t target, const std::string& timestamp) {
        // Use the ordinary protobuf serialization as an independent reference for this map-free
        // message. Production hashes incrementally and must produce exactly the same digest.
        std::string body = _request.SerializeAsString();
        std::array<unsigned char, EVP_MAX_MD_SIZE> digest {};
        unsigned int digest_size = 0;
        EXPECT_EQ(EVP_Digest(body.data(), body.size(), digest.data(), &digest_size, EVP_sha256(),
                             nullptr),
                  1);
        std::string data = "doris-rpc-v1\n" + method + "\n" + std::to_string(target) + "\n7\n" +
                           timestamp + "\n" + encode(digest.data(), digest_size);
        std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context(EVP_MD_CTX_new(),
                                                                        EVP_MD_CTX_free);
        EXPECT_EQ(EVP_DigestSignInit(context.get(), nullptr, nullptr, nullptr, _key.get()), 1);
        std::array<unsigned char, 64> signature {};
        size_t signature_size = signature.size();
        EXPECT_EQ(EVP_DigestSign(context.get(), signature.data(), &signature_size,
                                 reinterpret_cast<const unsigned char*>(data.data()), data.size()),
                  1);
        return encode(signature.data(), signature_size);
    }

    bool verify(std::string_view method = "test_jdbc_connection", int64_t target = 42,
                std::string_view timestamp = "1700000000000", int64_t now = 1700000000000L,
                int32_t cluster_id = 7) {
        return verify_internal_rpc_request(_request, method, target, cluster_id, _public_key,
                                           timestamp, _signature, now);
    }

    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> _key {nullptr, EVP_PKEY_free};
    google::protobuf::StringValue _request;
    std::string _public_key;
    std::string _signature;
};

TEST_F(InternalRpcRequestAuthTest, AcceptsValidSignature) {
    EXPECT_TRUE(verify());
}

TEST_F(InternalRpcRequestAuthTest, RejectsPayloadMethodTargetAndTimeTampering) {
    EXPECT_FALSE(verify("test_jdbc_connection", 42, "1700000000000", 1700000000000L, 8));
    EXPECT_FALSE(verify("exec_plan_fragment"));
    EXPECT_FALSE(verify("test_jdbc_connection", 43));
    EXPECT_FALSE(verify("test_jdbc_connection", 42, "1700000000001"));
    _request.set_value("modified payload");
    EXPECT_FALSE(verify());
}

TEST_F(InternalRpcRequestAuthTest, RejectsExpiredFutureAndMalformedTimes) {
    EXPECT_TRUE(verify("test_jdbc_connection", 42, "1700000000000", 1700000060000L));
    EXPECT_FALSE(verify("test_jdbc_connection", 42, "1700000000000", 1700000060001L));
    EXPECT_TRUE(verify("test_jdbc_connection", 42, "1700000000000", 1699999970000L));
    EXPECT_FALSE(verify("test_jdbc_connection", 42, "1700000000000", 1699999969999L));
    for (const auto* timestamp : {"", "-1", "1700000000000x", "9223372036854775807",
                                  "-9223372036854775808", "9223372036854775808"}) {
        EXPECT_FALSE(verify("test_jdbc_connection", 42, timestamp));
    }
}

TEST_F(InternalRpcRequestAuthTest, RejectsMissingMalformedAndUnrelatedSignatures) {
    for (const auto* invalid : {"", "not base64", "====", "YWJj", "AAAA"}) {
        _signature = invalid;
        EXPECT_FALSE(verify());
    }
    _signature = sign("test_jdbc_connection", 42, "1700000000000");
    _signature[0] = _signature[0] == 'A' ? 'B' : 'A';
    EXPECT_FALSE(verify());
    _public_key.assign(256, 'A');
    EXPECT_FALSE(verify());
}

TEST_F(InternalRpcRequestAuthTest, PreservesExportedPlansForDelayedSplitOpens) {
    _signature = sign("open_scanner", 0, "1700000000000");
    const auto payload = _request.SerializeAsString();
    EXPECT_TRUE(verify_internal_rpc_bytes(payload, "open_scanner", 0, 7, _public_key,
                                          "1700000000000", _signature, 1700000900000L));
    EXPECT_TRUE(verify_internal_rpc_bytes(payload, "open_scanner", 0, 7, _public_key,
                                          "1700000000000", _signature, 1700086400000L));
    EXPECT_FALSE(verify_internal_rpc_bytes(payload, "open_scanner", 0, 7, _public_key,
                                           "1700000000000", _signature, 1699999969999L));
    EXPECT_FALSE(verify_internal_rpc_bytes(payload + "modified", "open_scanner", 0, 7, _public_key,
                                           "1700000000000", _signature, 1700000000000L));
}

TEST_F(InternalRpcRequestAuthTest, HashesAcrossManyBufferBoundaries) {
    for (const size_t size : {4090, 4096, 4097, 8192, 8193, 65536, 1048576}) {
        _request.set_value(std::string(size, 'x'));
        _signature = sign("test_jdbc_connection", 42, "1700000000000");
        EXPECT_TRUE(verify()) << size;
    }
}

} // namespace
} // namespace doris
