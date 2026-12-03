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

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.MessageLite;
import io.grpc.Metadata;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.DigestOutputStream;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.Set;

/** Signs execution requests without giving a backend reusable FE credentials. */
public final class InternalRpcRequestSigner {
    static final Metadata.Key<String> KEY = Metadata.Key.of("x-doris-rpc-key", Metadata.ASCII_STRING_MARSHALLER);
    static final Metadata.Key<String> TIME = Metadata.Key.of("x-doris-rpc-time", Metadata.ASCII_STRING_MARSHALLER);
    static final Metadata.Key<String> SIGNATURE = Metadata.Key.of("x-doris-rpc-signature",
            Metadata.ASCII_STRING_MARSHALLER);
    private final KeyPair keyPair;
    private final String publicKey;

    private static class Holder {
        private static final InternalRpcRequestSigner INSTANCE = loadFromMetadata();
    }

    public static InternalRpcRequestSigner getInstance() {
        return Holder.INSTANCE;
    }

    InternalRpcRequestSigner() {
        try {
            keyPair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            publicKey = Base64.getEncoder().encodeToString(keyPair.getPublic().getEncoded());
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot initialize internal RPC request signing", e);
        }
    }

    private InternalRpcRequestSigner(KeyPair pair) {
        keyPair = pair;
        publicKey = Base64.getEncoder().encodeToString(pair.getPublic().getEncoded());
    }

    private static InternalRpcRequestSigner loadFromMetadata() {
        Path directory = Path.of(Config.meta_dir);
        Path privateFile = directory.resolve("internal-rpc-signing-key");
        Set<PosixFilePermission> privateMode = PosixFilePermissions.fromString("rw-------");
        try {
            Files.createDirectories(directory);
            try (FileChannel lockChannel = FileChannel.open(directory.resolve("internal-rpc-signing-key.lock"),
                    Set.of(StandardOpenOption.CREATE, StandardOpenOption.WRITE),
                    PosixFilePermissions.asFileAttribute(privateMode));
                    FileLock lock = lockChannel.lock()) {
                KeyPair pair;
                if (Files.exists(privateFile, LinkOption.NOFOLLOW_LINKS)) {
                    // Replacing this identity on restart invalidates connector checkpoint plans
                    // and explicit cross-cluster trust. Corrupt or exposed keys must fail closed.
                    if (!Files.isRegularFile(privateFile, LinkOption.NOFOLLOW_LINKS)
                            || Files.size(privateFile) > 1024
                            || !privateMode.containsAll(Files.getPosixFilePermissions(privateFile))) {
                        throw new IOException("Invalid signing key file or permissions");
                    }
                    byte[] encoded;
                    try (InputStream file = Files.newInputStream(privateFile)) {
                        encoded = file.readNBytes(1025);
                    }
                    if (encoded.length > 1024) {
                        throw new IOException("Signing key file is too large");
                    }
                    try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(encoded))) {
                        if (input.readInt() != 1) {
                            throw new IOException("Unsupported signing key format");
                        }
                        KeyFactory factory = KeyFactory.getInstance("Ed25519");
                        pair = new KeyPair(factory.generatePublic(new X509EncodedKeySpec(
                                Base64.getDecoder().decode(input.readUTF()))),
                                factory.generatePrivate(new PKCS8EncodedKeySpec(
                                        Base64.getDecoder().decode(input.readUTF()))));
                        if (input.available() != 0) {
                            throw new IOException("Trailing signing key data");
                        }
                    }
                } else {
                    pair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
                    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                    try (DataOutputStream output = new DataOutputStream(bytes)) {
                        output.writeInt(1);
                        output.writeUTF(Base64.getEncoder().encodeToString(pair.getPublic().getEncoded()));
                        output.writeUTF(Base64.getEncoder().encodeToString(pair.getPrivate().getEncoded()));
                    }
                    writeAtomically(directory, privateFile, bytes.toByteArray(), privateMode);
                }
                InternalRpcRequestSigner signer = new InternalRpcRequestSigner(pair);
                // Check both halves before publishing an authority that could never verify its own requests.
                Signature check = Signature.getInstance("Ed25519");
                byte[] challenge = "doris-rpc-signing-key-check".getBytes(StandardCharsets.US_ASCII);
                check.initSign(pair.getPrivate());
                // SunEC does not verify an untouched Signature consistently; initialize its message explicitly.
                check.update(challenge);
                byte[] proof = check.sign();
                check.initVerify(pair.getPublic());
                check.update(challenge);
                if (!check.verify(proof)) {
                    throw new IOException("Signing key pair does not match");
                }
                writeAtomically(directory, directory.resolve("internal-rpc-signing-key.pub"),
                        signer.getPublicKey().getBytes(StandardCharsets.US_ASCII),
                        PosixFilePermissions.fromString("rw-r--r--"));
                return signer;
            }
        } catch (IOException | GeneralSecurityException | IllegalArgumentException e) {
            throw new IllegalStateException("Cannot load internal RPC signing identity", e);
        }
    }

    private static void writeAtomically(Path directory, Path destination, byte[] bytes,
            Set<PosixFilePermission> permissions) throws IOException {
        Path staged = Files.createTempFile(directory, "rpc-signing-", ".tmp",
                PosixFilePermissions.asFileAttribute(permissions));
        try {
            Files.write(staged, bytes);
            try (FileChannel channel = FileChannel.open(staged, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
            Files.move(staged, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            try (FileChannel parent = FileChannel.open(directory, StandardOpenOption.READ)) {
                parent.force(true);
            }
        } finally {
            Files.deleteIfExists(staged);
        }
    }

    public String getPublicKey() {
        // The identity is immutable; encoding here would allocate on every signed execution request.
        return publicKey;
    }

    public Metadata sign(String method, long backendId, int clusterId, MessageLite request, long timestampMs) {
        String timestamp = Long.toString(timestampMs);
        try {
            return signData(signingBytes(method, backendId, clusterId, request, timestamp), timestamp).headers();
        } catch (GeneralSecurityException | IOException e) {
            throw new IllegalStateException("Cannot sign internal RPC request", e);
        }
    }

    public Authorization signBytes(String method, long backendId, int clusterId, byte[] bytes, long timestampMs) {
        return signBytes(method, backendId, clusterId, bytes, timestampMs, new byte[0]);
    }

    public Authorization signBytes(String method, long backendId, int clusterId, byte[] bytes, long timestampMs,
            byte[] domain) {
        String timestamp = Long.toString(timestampMs);
        try {
            MessageDigest hasher = MessageDigest.getInstance("SHA-256");
            hasher.update(domain);
            byte[] digest = hasher.digest(bytes);
            return signData(signatureInput(method, backendId, clusterId, timestamp, digest), timestamp);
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

    static byte[] signingBytes(String method, long backendId, int clusterId, MessageLite request, String timestamp)
            throws GeneralSecurityException, IOException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        // Plans and Group Commit batches can be large. Hash through a fixed buffer rather than
        // serializing a second full copy of the request alongside the gRPC message.
        CodedOutputStream output = CodedOutputStream.newInstance(
                new DigestOutputStream(OutputStream.nullOutputStream(), digest));
        output.useDeterministicSerialization();
        request.writeTo(output);
        output.flush();
        return signatureInput(method, backendId, clusterId, timestamp, digest.digest());
    }

    private static byte[] signatureInput(String method, long backendId, int clusterId,
            String timestamp, byte[] digest) {
        String signed = "doris-rpc-v1\n" + method + "\n" + backendId + "\n" + clusterId + "\n" + timestamp + "\n"
                + Base64.getEncoder().encodeToString(digest);
        return signed.getBytes(StandardCharsets.UTF_8);
    }
}
