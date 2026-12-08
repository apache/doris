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

package org.apache.doris.connector.iceberg;

import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.aws.AwsClientFactories;
import org.apache.iceberg.aws.AwsClientFactory;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.HttpClientProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.util.SerializationUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectStreamClass;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

public class IcebergGlueS3AuthenticationTest {
    @Test
    void staticCredentialsStayWithTheirService() throws Exception {
        assertServiceCredentials(false, false, true);
    }

    @Test
    void sessionCredentialsStayWithTheirService() throws Exception {
        assertServiceCredentials(true, false, true);
    }

    @Test
    void explicitStorageProviderIsPreserved() throws Exception {
        assertServiceCredentials(false, true, true);
    }

    @Test
    void glueCredentialsRemainTheFallbackWithoutS3Keys() throws Exception {
        assertServiceCredentials(false, false, false);
        assertServiceCredentials(true, false, false);
    }

    private static void assertServiceCredentials(boolean sessionCredentials, boolean storageProvider,
            boolean storageKeys) throws Exception {
        try (RequestRecorder recorder = new RequestRecorder()) {
            Map<String, String> raw = new HashMap<>(Map.of(
                    "iceberg.catalog.type", "glue", "warehouse", "s3://bucket/warehouse",
                    "glue.access_key", "glue-test-ak", "glue.secret_key", "glue-test-sk",
                    "glue.region", "us-west-2", "glue.endpoint", recorder.endpoint(),
                    HttpClientProperties.CLIENT_TYPE, HttpClientProperties.CLIENT_TYPE_URLCONNECTION));
            FakeS3CompatibleStorageProperties storage = new FakeS3CompatibleStorageProperties("S3")
                    .accessKey("s3-test-ak").secretKey("s3-test-sk")
                    .endpoint(recorder.endpoint()).usePathStyle("true");
            if (sessionCredentials) {
                raw.put("aws.glue.session-token", "glue-test-token");
                storage.sessionToken("s3-test-token");
            }
            if (!storageKeys) {
                storage.accessKey("").secretKey("").sessionToken("");
            }
            raw.put(S3FileIOProperties.S3_CRT_ENABLED, "false");
            if (storageProvider) {
                raw.put(AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER, StorageCredentialsProvider.class.getName());
            }
            Map<String, String> options = IcebergCatalogFactory.buildCatalogProperties(
                    IcebergCatalogProperties.of(raw), Optional.of(storage), false);
            Map<String, String> originalOptions = new HashMap<>(options);
            AwsClientFactory factory = AwsClientFactories.from(options);
            try (GlueClient glue = factory.glue()) {
                Assertions.assertTrue(glue.getDatabases(b -> { }).databaseList().isEmpty());
            }
            Assertions.assertTrue(recorder.glueAuthorization.get().contains("Credential=glue-test-ak/"));
            Assertions.assertEquals(sessionCredentials ? "glue-test-token" : null, recorder.glueToken.get());

            S3FileIO fileIO = new S3FileIO();
            fileIO.initialize(options);
            try (S3FileIO restored = deserializeWithoutGlueObjects(SerializationUtil.serializeToBytes(fileIO))) {
                Assertions.assertEquals(8L, restored.newInputFile("s3://bucket/object").getLength());
            } finally {
                fileIO.close();
            }
            String storageAccessKey = storageProvider ? "provider-test-ak" : storageKeys ? "s3-test-ak" : "glue-test-ak";
            String storageToken = sessionCredentials ? storageKeys ? "s3-test-token" : "glue-test-token" : null;
            Assertions.assertTrue(recorder.s3Authorization.get().contains("Credential=" + storageAccessKey + "/"),
                    "S3 must use its own credentials after FileIO serialization");
            Assertions.assertEquals(storageToken, recorder.s3Token.get());
            try (S3Client s3 = factory.s3(); S3AsyncClient async = factory.s3Async()) {
                s3.headObject(b -> b.bucket("bucket").key("object"));
                Assertions.assertTrue(recorder.s3Authorization.get().contains("Credential=" + storageAccessKey + "/"));
                async.headObject(b -> b.bucket("bucket").key("object")).join();
                Assertions.assertTrue(recorder.s3Authorization.get().contains("Credential=" + storageAccessKey + "/"));
                Assertions.assertEquals(storageToken, recorder.s3Token.get());
            }
            Assertions.assertEquals(originalOptions, options);
        }
    }

    private static S3FileIO deserializeWithoutGlueObjects(byte[] bytes) throws Exception {
        // The serialized FileIO graph must not capture FE-only Glue factories or providers.
        try (ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(bytes)) {
            @Override
            protected Class<?> resolveClass(ObjectStreamClass descriptor) throws IOException, ClassNotFoundException {
                if (descriptor.getName().startsWith("org.apache.doris.connector.iceberg.glue.")) {
                    throw new ClassNotFoundException(descriptor.getName());
                }
                return super.resolveClass(descriptor);
            }
        }) {
            return (S3FileIO) input.readObject();
        }
    }

    public static class StorageCredentialsProvider implements AwsCredentialsProvider {
        public static StorageCredentialsProvider create() {
            return new StorageCredentialsProvider();
        }

        @Override
        public AwsCredentials resolveCredentials() {
            return AwsBasicCredentials.create("provider-test-ak", "provider-test-sk");
        }
    }

    private static final class RequestRecorder implements AutoCloseable {
        private final HttpServer server;
        private final AtomicReference<String> glueAuthorization = new AtomicReference<>();
        private final AtomicReference<String> glueToken = new AtomicReference<>();
        private final AtomicReference<String> s3Authorization = new AtomicReference<>();
        private final AtomicReference<String> s3Token = new AtomicReference<>();

        private RequestRecorder() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                try (exchange) {
                    exchange.getRequestBody().readAllBytes();
                    String authorization = exchange.getRequestHeaders().getFirst("Authorization");
                    String token = exchange.getRequestHeaders().getFirst("X-Amz-Security-Token");
                    if ("HEAD".equals(exchange.getRequestMethod())) {
                        s3Authorization.set(authorization);
                        s3Token.set(token);
                        exchange.getResponseHeaders().set("Content-Length", "8");
                        exchange.sendResponseHeaders(200, -1);
                    } else {
                        glueAuthorization.set(authorization);
                        glueToken.set(token);
                        byte[] response = "{\"DatabaseList\":[]}".getBytes(StandardCharsets.UTF_8);
                        exchange.getResponseHeaders().set("Content-Type", "application/x-amz-json-1.1");
                        exchange.sendResponseHeaders(200, response.length);
                        exchange.getResponseBody().write(response);
                    }
                }
            });
            server.start();
        }

        private String endpoint() {
            return "http://127.0.0.1:" + server.getAddress().getPort();
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }
}
