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

import org.apache.doris.proto.InternalService.PExecPlanFragmentRequest;
import org.apache.doris.proto.InternalService.PExecPlanFragmentStartRequest;
import org.apache.doris.proto.InternalService.PFragmentRequestVersion;
import org.apache.doris.proto.InternalService.PFrontendRequestAuth;
import org.apache.doris.proto.InternalService.PJdbcTestConnectionRequest;

import com.google.protobuf.ByteString;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Authentication of executable FE payloads; driver code remains administrator-trusted. */
final class FrontendRequestAuth {
    private FrontendRequestAuth() {
    }

    static String fragmentMetadata(PExecPlanFragmentRequest request) {
        int version = request.hasVersion() ? request.getVersion().getNumber()
                : PFragmentRequestVersion.VERSION_1.getNumber();
        return (request.getCompact() ? "1" : "0") + ":" + version;
    }

    static String startMetadata(PExecPlanFragmentStartRequest request) {
        return request.getQueryId().getHi() + ":" + request.getQueryId().getLo();
    }

    static String jdbcMetadata(PJdbcTestConnectionRequest request) {
        return Integer.toString(request.getJdbcTableType());
    }

    static PFrontendRequestAuth sign(String method, ByteString payload, String metadata,
            String clusterToken, long timestampMs) {
        if (clusterToken == null || clusterToken.isEmpty()) {
            throw new IllegalStateException("Frontend request authentication requires an initialized cluster token");
        }
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(clusterToken.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            byte[] metadataBytes = metadata.getBytes(StandardCharsets.UTF_8);
            String prefix = "doris-fe-rpc-v1\n" + method + "\n" + timestampMs + "\n" + metadataBytes.length + "\n";
            mac.update(prefix.getBytes(StandardCharsets.UTF_8));
            mac.update(metadataBytes);
            mac.update((byte) '\n');
            // ByteString may be a rope: hash its buffers without copying a potentially large plan.
            for (ByteBuffer buffer : payload.asReadOnlyByteBufferList()) {
                mac.update(buffer);
            }
            return PFrontendRequestAuth.newBuilder().setTimestampMs(timestampMs)
                    .setSignature(ByteString.copyFrom(mac.doFinal())).build();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot authenticate frontend request", e);
        }
    }
}
