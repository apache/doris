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

#include <gen_cpp/Status_types.h>
#include <gen_cpp/internal_service.pb.h>
#include <gtest/gtest.h>

#include <limits>
#include <string>

namespace doris {
namespace {
constexpr int64_t SIGNED_AT = 1680000000000;
constexpr std::string_view KEY = "unit-test-cluster-secret";
constexpr std::string_view METADATA = "1:SELECT 1 /* 测试 */";
const std::string PAYLOAD(
        "\x00\x01\xff"
        "driver",
        9);

PFrontendRequestAuth signed_fixture() {
    PFrontendRequestAuth auth;
    auth.set_timestamp_ms(SIGNED_AT);
    // Independently calculated HMAC-SHA256 vector, also asserted by the FE test.
    constexpr unsigned char signature[] = {0x80, 0x29, 0xab, 0xdf, 0x31, 0xfe, 0x58, 0x00,
                                           0x0d, 0x4f, 0x85, 0x21, 0xfe, 0xfe, 0xce, 0xaf,
                                           0x2e, 0x7a, 0xe3, 0x00, 0xed, 0xb9, 0xfe, 0x92,
                                           0x00, 0x0f, 0xaa, 0xfc, 0xcb, 0xd0, 0x3e, 0x67};
    auth.set_signature(signature, sizeof(signature));
    return auth;
}
} // namespace

TEST(FrontendRequestAuthTest, AcceptsIndependentFeVectorWithinDeliveryWindow) {
    auto auth = signed_fixture();
    for (auto now : {SIGNED_AT - 30000, SIGNED_AT, SIGNED_AT + 300000}) {
        EXPECT_TRUE(verify_frontend_request_auth("test_jdbc_connection", PAYLOAD, METADATA, auth,
                                                 KEY, now)
                            .ok());
    }
}

TEST(FrontendRequestAuthTest, RejectsMissingInvalidExpiredOrModifiedCredentials) {
    auto verify = [](std::string_view method, std::string_view payload, std::string_view metadata,
                     const PFrontendRequestAuth& auth, std::string_view key, int64_t now) {
        EXPECT_EQ(verify_frontend_request_auth(method, payload, metadata, auth, key, now).code(),
                  TStatusCode::NOT_AUTHORIZED);
    };
    auto auth = signed_fixture();
    verify("test_jdbc_connection", PAYLOAD, METADATA, auth, "", SIGNED_AT);
    verify("test_jdbc_connection", PAYLOAD, METADATA, auth, "other cluster", SIGNED_AT);
    verify("exec_plan_fragment", PAYLOAD, METADATA, auth, KEY, SIGNED_AT);
    verify("test_jdbc_connection", "changed driver", METADATA, auth, KEY, SIGNED_AT);
    verify("test_jdbc_connection", PAYLOAD, "2:SELECT 1", auth, KEY, SIGNED_AT);
    verify("test_jdbc_connection", PAYLOAD, METADATA, auth, KEY, SIGNED_AT + 300001);
    verify("test_jdbc_connection", PAYLOAD, METADATA, auth, KEY, SIGNED_AT - 30001);
    verify("test_jdbc_connection", PAYLOAD, METADATA, PFrontendRequestAuth {}, KEY, SIGNED_AT);
    auth.set_timestamp_ms(std::numeric_limits<int64_t>::min());
    verify("test_jdbc_connection", PAYLOAD, METADATA, auth, KEY, SIGNED_AT);
    auth.set_timestamp_ms(std::numeric_limits<int64_t>::max());
    verify("test_jdbc_connection", PAYLOAD, METADATA, auth, KEY, SIGNED_AT);
    auth = signed_fixture();
    auth.mutable_signature()->at(0) ^= 1;
    verify("test_jdbc_connection", PAYLOAD, METADATA, auth, KEY, SIGNED_AT);
}

TEST(FrontendRequestAuthTest, MetadataMatchesFeLegacyDefaults) {
    PExecPlanFragmentRequest request;
    EXPECT_EQ(frontend_fragment_metadata(request), "0:1");
    request.set_compact(true);
    request.set_version(PFragmentRequestVersion::VERSION_3);
    EXPECT_EQ(frontend_fragment_metadata(request), "1:3");
}
TEST(FrontendRequestAuthTest, StartMetadataDoesNotSerializeIncompleteRequiredFields) {
    PExecPlanFragmentStartRequest request;
    EXPECT_EQ(frontend_start_metadata(request), "0:0");
    request.mutable_query_id()->set_hi(std::numeric_limits<int64_t>::min());
    request.mutable_query_id()->set_lo(std::numeric_limits<int64_t>::max());
    EXPECT_EQ(frontend_start_metadata(request), "-9223372036854775808:9223372036854775807");
}

} // namespace doris
