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

package org.apache.doris.rpc;

import org.apache.doris.proto.InternalService;
import org.apache.doris.proto.Types;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HexFormat;

class FrontendRequestAuthTest {
    @Test
    void matchesIndependentHmacVectorIncludingBinaryPayloadAndUtf8Metadata() {
        byte[] payload = new byte[] {0, 1, (byte) 255, 'd', 'r', 'i', 'v', 'e', 'r'};
        InternalService.PFrontendRequestAuth auth = FrontendRequestAuth.sign("test_jdbc_connection",
                ByteString.copyFrom(payload), "1:SELECT 1 /* 测试 */", "unit-test-cluster-secret", 1680000000000L);
        Assertions.assertEquals(1680000000000L, auth.getTimestampMs());
        Assertions.assertEquals("8029abdf31fe58000d4f8521fefeceaf2e7ae300edb9fe92000faafccbd03e67",
                HexFormat.of().formatHex(auth.getSignature().toByteArray()));
    }

    @Test
    void bindsMethodPayloadMetadataAndTimestamp() {
        ByteString payload = ByteString.copyFromUtf8("driver descriptor");
        String key = "unit-test-cluster-secret";
        ByteString expected = FrontendRequestAuth.sign("test_jdbc_connection", payload, "0:", key, 1)
                .getSignature();
        Assertions.assertNotEquals(expected,
                FrontendRequestAuth.sign("exec_plan_fragment", payload, "0:", key, 1).getSignature());
        Assertions.assertNotEquals(expected,
                FrontendRequestAuth.sign("test_jdbc_connection", ByteString.EMPTY, "0:", key, 1).getSignature());
        Assertions.assertNotEquals(expected,
                FrontendRequestAuth.sign("test_jdbc_connection", payload, "1:", key, 1).getSignature());
        Assertions.assertNotEquals(expected,
                FrontendRequestAuth.sign("test_jdbc_connection", payload, "0:", key, 2).getSignature());
        Assertions.assertThrows(IllegalStateException.class,
                () -> FrontendRequestAuth.sign("test_jdbc_connection", payload, "0:", "", 1));
    }

    @Test
    void startMetadataHandlesNegativeQueryIdsAndMissingFieldsWithoutSerialization() {
        Assertions.assertEquals("0:0", FrontendRequestAuth.startMetadata(
                InternalService.PExecPlanFragmentStartRequest.getDefaultInstance()));
        Assertions.assertEquals("-9223372036854775808:9223372036854775807", FrontendRequestAuth.startMetadata(
                InternalService.PExecPlanFragmentStartRequest.newBuilder().setQueryId(
                        Types.PUniqueId.newBuilder().setHi(Long.MIN_VALUE).setLo(Long.MAX_VALUE)).build()));
    }

    @Test
    void fragmentMetadataUsesTheSameLegacyDefaultsAsTheBackend() {
        Assertions.assertEquals("0:1", FrontendRequestAuth.fragmentMetadata(
                InternalService.PExecPlanFragmentRequest.getDefaultInstance()));
        Assertions.assertEquals("1:3", FrontendRequestAuth.fragmentMetadata(
                InternalService.PExecPlanFragmentRequest.newBuilder().setCompact(true)
                        .setVersion(InternalService.PFragmentRequestVersion.VERSION_3).build()));
    }
}
