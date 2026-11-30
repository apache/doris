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

import com.google.protobuf.StringValue;
import io.grpc.Metadata;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.security.KeyFactory;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

class InternalRpcRequestSignerTest {
    @Test
    void signsMethodTargetTimeAndRequest() throws Exception {
        InternalRpcRequestSigner signer = new InternalRpcRequestSigner();
        StringValue request = StringValue.of("test payload");
        Metadata headers = signer.sign("test_jdbc_connection", 42, request, 1700000000000L);
        byte[] bytes = InternalRpcRequestSigner.signingBytes(
                "test_jdbc_connection", 42, request, "1700000000000");
        Signature verifier = Signature.getInstance("Ed25519");
        verifier.initVerify(KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(
                Base64.getDecoder().decode(signer.getPublicKey()))));
        verifier.update(bytes);
        Assertions.assertTrue(verifier.verify(Base64.getDecoder().decode(
                headers.get(InternalRpcRequestSigner.SIGNATURE))));
        Assertions.assertEquals("1700000000000", headers.get(InternalRpcRequestSigner.TIME));
        Assertions.assertEquals(signer.getPublicKey(), headers.get(InternalRpcRequestSigner.KEY));
        for (byte[] changed : new byte[][] {
                InternalRpcRequestSigner.signingBytes("exec_plan_fragment", 42, request, "1700000000000"),
                InternalRpcRequestSigner.signingBytes("test_jdbc_connection", 43, request, "1700000000000"),
                InternalRpcRequestSigner.signingBytes("test_jdbc_connection", 42,
                        StringValue.of("changed"), "1700000000000"),
                InternalRpcRequestSigner.signingBytes("test_jdbc_connection", 42, request, "1700000000001")}) {
            verifier.update(changed);
            Assertions.assertFalse(verifier.verify(Base64.getDecoder().decode(
                    headers.get(InternalRpcRequestSigner.SIGNATURE))));
        }
    }

    @Test
    void bytePayloadAndProtobufPayloadUseTheSameSignatureInput() {
        InternalRpcRequestSigner signer = new InternalRpcRequestSigner();
        StringValue request = StringValue.of("opaque scan plan");
        Metadata protobuf = signer.sign("open_scanner", 0, request, 1700000000000L);
        InternalRpcRequestSigner.Authorization bytes = signer.signBytes(
                "open_scanner", 0, request.toByteArray(), 1700000000000L);
        Assertions.assertEquals(protobuf.get(InternalRpcRequestSigner.KEY), bytes.publicKey());
        Assertions.assertEquals(protobuf.get(InternalRpcRequestSigner.TIME), bytes.timestamp());
        Assertions.assertEquals(protobuf.get(InternalRpcRequestSigner.SIGNATURE), bytes.signature());
    }

    @Test
    void independentProcessesHaveDifferentAuthorities() {
        Assertions.assertNotEquals(new InternalRpcRequestSigner().getPublicKey(),
                new InternalRpcRequestSigner().getPublicKey());
    }
}
