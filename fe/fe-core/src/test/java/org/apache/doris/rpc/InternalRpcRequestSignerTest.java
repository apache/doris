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

import org.apache.doris.common.Config;

import com.google.protobuf.StringValue;
import io.grpc.Metadata;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyFactory;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.concurrent.TimeUnit;

class InternalRpcRequestSignerTest {
    @Test
    void retainsSigningAuthorityAcrossProcessRestarts(@TempDir Path metadata) throws Exception {
        String first = runSigningProcess(metadata);
        Assertions.assertEquals(first, runSigningProcess(metadata));
        Assertions.assertNotEquals(first, runSigningProcess(metadata.resolve("another-frontend")));
        Assertions.assertEquals(PosixFilePermissions.fromString("rw-------"),
                Files.getPosixFilePermissions(metadata.resolve("internal-rpc-signing-key")));
        Assertions.assertEquals(first.split(":")[0].substring("RPC_KEY=".length()),
                Files.readString(metadata.resolve("internal-rpc-signing-key.pub")));
    }

    @Test
    void refusesCorruptOrExposedPersistedIdentity(@TempDir Path metadata) throws Exception {
        runSigningProcess(metadata);
        Path key = metadata.resolve("internal-rpc-signing-key");
        Files.setPosixFilePermissions(key, PosixFilePermissions.fromString("rw-r--r--"));
        Assertions.assertNotEquals(0, finishSigningProcess(startSigningProcess(metadata)).exitCode());
        Files.setPosixFilePermissions(key, PosixFilePermissions.fromString("rw-------"));
        byte[] corrupt = new byte[] {0, 0, 0, 7};
        Files.write(key, corrupt);
        Assertions.assertNotEquals(0, finishSigningProcess(startSigningProcess(metadata)).exitCode());
        Assertions.assertArrayEquals(corrupt, Files.readAllBytes(key));
    }

    @Test
    void concurrentProcessesUseTheSamePersistedIdentity(@TempDir Path metadata) throws Exception {
        Process first = startSigningProcess(metadata);
        Process second = startSigningProcess(metadata);
        ProcessResult a = finishSigningProcess(first);
        ProcessResult b = finishSigningProcess(second);
        Assertions.assertEquals(0, a.exitCode(), a.output());
        Assertions.assertEquals(0, b.exitCode(), b.output());
        Assertions.assertEquals(keyLine(a.output()), keyLine(b.output()));
    }

    private static String runSigningProcess(Path metadata) throws Exception {
        ProcessResult result = finishSigningProcess(startSigningProcess(metadata));
        Assertions.assertEquals(0, result.exitCode(), result.output());
        return keyLine(result.output());
    }

    private static String keyLine(String output) {
        return output.lines().filter(line -> line.startsWith("RPC_KEY=")).findFirst().orElseThrow();
    }

    private static Process startSigningProcess(Path metadata) throws Exception {
        return new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), SigningProcess.class.getName(), metadata.toString())
                .redirectErrorStream(true).start();
    }

    private static ProcessResult finishSigningProcess(Process process) throws Exception {
        try {
            Assertions.assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Signing process timed out");
            return new ProcessResult(process.exitValue(), new String(process.getInputStream().readAllBytes(),
                    java.nio.charset.StandardCharsets.UTF_8));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    private record ProcessResult(int exitCode, String output) {
    }

    public static class SigningProcess {
        public static void main(String[] args) {
            Config.meta_dir = args[0];
            InternalRpcRequestSigner signer = InternalRpcRequestSigner.getInstance();
            Metadata signature = signer.sign("exec_plan_fragment", 42, 7, StringValue.of("plan"), 1700000000000L);
            System.out.println("RPC_KEY=" + signer.getPublicKey() + ":" + signature.get(InternalRpcRequestSigner.SIGNATURE));
        }
    }

    @Test
    void signsMethodTargetTimeAndRequest() throws Exception {
        InternalRpcRequestSigner signer = new InternalRpcRequestSigner();
        StringValue request = StringValue.of("test payload");
        Metadata headers = signer.sign("test_jdbc_connection", 42, 7, request, 1700000000000L);
        byte[] bytes = InternalRpcRequestSigner.signingBytes(
                "test_jdbc_connection", 42, 7, request, "1700000000000");
        Signature verifier = Signature.getInstance("Ed25519");
        verifier.initVerify(KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(
                Base64.getDecoder().decode(signer.getPublicKey()))));
        verifier.update(bytes);
        Assertions.assertTrue(verifier.verify(Base64.getDecoder().decode(
                headers.get(InternalRpcRequestSigner.SIGNATURE))));
        Assertions.assertEquals("1700000000000", headers.get(InternalRpcRequestSigner.TIME));
        Assertions.assertEquals(signer.getPublicKey(), headers.get(InternalRpcRequestSigner.KEY));
        for (byte[] changed : new byte[][] {
                InternalRpcRequestSigner.signingBytes("test_jdbc_connection", 42, 8, request, "1700000000000"),
                InternalRpcRequestSigner.signingBytes("exec_plan_fragment", 42, 7, request, "1700000000000"),
                InternalRpcRequestSigner.signingBytes("test_jdbc_connection", 43, 7, request, "1700000000000"),
                InternalRpcRequestSigner.signingBytes("test_jdbc_connection", 42, 7,
                        StringValue.of("changed"), "1700000000000"),
                InternalRpcRequestSigner.signingBytes("test_jdbc_connection", 42, 7, request, "1700000000001")}) {
            verifier.update(changed);
            Assertions.assertFalse(verifier.verify(Base64.getDecoder().decode(
                    headers.get(InternalRpcRequestSigner.SIGNATURE))));
        }
    }

    @Test
    void reusesTheImmutablePublicKeyAcrossSignedRequests() {
        InternalRpcRequestSigner signer = new InternalRpcRequestSigner();
        String key = signer.getPublicKey();
        for (int i = 0; i < 10; i++) {
            Metadata headers = signer.sign("tablet_fetch_data", 42, 7, StringValue.of("payload"), i);
            Assertions.assertSame(key, signer.getPublicKey());
            Assertions.assertEquals(key, headers.get(InternalRpcRequestSigner.KEY));
            Assertions.assertSame(key, signer.signBytes("open_scanner", 0, 7, new byte[] {1}, i).publicKey());
        }
    }

    @Test
    void bytePayloadAndProtobufPayloadUseTheSameSignatureInput() {
        InternalRpcRequestSigner signer = new InternalRpcRequestSigner();
        StringValue request = StringValue.of("opaque scan plan");
        Metadata protobuf = signer.sign("open_scanner", 0, 7, request, 1700000000000L);
        InternalRpcRequestSigner.Authorization bytes = signer.signBytes(
                "open_scanner", 0, 7, request.toByteArray(), 1700000000000L);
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
