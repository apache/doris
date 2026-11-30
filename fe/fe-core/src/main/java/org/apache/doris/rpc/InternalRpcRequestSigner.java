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

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.MessageLite;
import io.grpc.Metadata;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.util.Base64;

/** Signs execution requests without giving a backend reusable FE credentials. */
public final class InternalRpcRequestSigner {
    static final Metadata.Key<String> KEY = Metadata.Key.of("x-doris-rpc-key", Metadata.ASCII_STRING_MARSHALLER);
    static final Metadata.Key<String> TIME = Metadata.Key.of("x-doris-rpc-time", Metadata.ASCII_STRING_MARSHALLER);
    static final Metadata.Key<String> SIGNATURE = Metadata.Key.of("x-doris-rpc-signature",
            Metadata.ASCII_STRING_MARSHALLER);
    private final KeyPair keyPair;

    private static class Holder {
        private static final InternalRpcRequestSigner INSTANCE = new InternalRpcRequestSigner();
    }

    public static InternalRpcRequestSigner getInstance() {
        return Holder.INSTANCE;
    }

    InternalRpcRequestSigner() {
        try {
            keyPair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot initialize internal RPC request signing", e);
        }
    }

    public String getPublicKey() {
        return Base64.getEncoder().encodeToString(keyPair.getPublic().getEncoded());
    }

    public Metadata sign(String method, long backendId, MessageLite request, long timestampMs) {
        String timestamp = Long.toString(timestampMs);
        try {
            return signData(signingBytes(method, backendId, request, timestamp), timestamp).headers();
        } catch (GeneralSecurityException | IOException e) {
            throw new IllegalStateException("Cannot sign internal RPC request", e);
        }
    }

    public Authorization signBytes(String method, long backendId, byte[] bytes, long timestampMs) {
        String timestamp = Long.toString(timestampMs);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(bytes);
            return signData(signatureInput(method, backendId, timestamp, digest), timestamp);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot sign external scan plan", e);
        }
    }

    public record Authorization(String publicKey, String timestamp, String signature) {
        Metadata headers() {
            Metadata headers = new Metadata();
            headers.put(KEY, publicKey);
            headers.put(TIME, timestamp);
            headers.put(SIGNATURE, signature);
            return headers;
        }
    }

    private Authorization signData(byte[] data, String timestamp) throws GeneralSecurityException {
        Signature signer = Signature.getInstance("Ed25519");
        signer.initSign(keyPair.getPrivate());
        signer.update(data);
        return new Authorization(getPublicKey(), timestamp, Base64.getEncoder().encodeToString(signer.sign()));
    }

    static byte[] signingBytes(String method, long backendId, MessageLite request, String timestamp)
            throws GeneralSecurityException, IOException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        // Plans and Group Commit batches can be large. Hash through a fixed buffer rather than
        // serializing a second full copy of the request alongside the gRPC message.
        CodedOutputStream output = CodedOutputStream.newInstance(
                new DigestOutputStream(OutputStream.nullOutputStream(), digest));
        output.useDeterministicSerialization();
        request.writeTo(output);
        output.flush();
        return signatureInput(method, backendId, timestamp, digest.digest());
    }

    private static byte[] signatureInput(String method, long backendId, String timestamp, byte[] digest) {
        String signed = "doris-rpc-v1\n" + method + "\n" + backendId + "\n" + timestamp + "\n"
                + Base64.getEncoder().encodeToString(digest);
        return signed.getBytes(StandardCharsets.UTF_8);
    }
}
