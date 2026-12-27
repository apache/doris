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

package org.apache.doris.datasource.property.metastore;

import com.google.common.collect.ImmutableMap;
import com.google.common.io.ByteStreams;
import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.aws.AwsClientFactories;
import org.apache.iceberg.aws.AwsClientFactory;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.aws.HttpClientProperties;
import org.apache.iceberg.aws.glue.GlueCatalog;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.util.SerializationUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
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
import java.util.concurrent.atomic.AtomicReference;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
public class IcebergGlueS3AuthenticationTest {
    private final Map<String, String> previousCredentials = new HashMap<>();

    @BeforeEach
    void setAmbientCredentials() {
        for (String key : new String[] {"aws.accessKeyId", "aws.secretAccessKey", "aws.sessionToken"}) {
            previousCredentials.put(key, System.getProperty(key));
            System.setProperty(key, "ambient-test-value");
        }
    }

    @AfterEach
    void restoreAmbientCredentials() {
        previousCredentials.forEach((key, value) -> {
            if (value == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, value);
            }
        });
    }

    @Test
    void staticCredentialsStayWithTheirService() throws Exception {
        assertServiceCredentials(ImmutableMap.of("s3.access_key", "s3-test-ak", "s3.secret_key", "s3-test-sk"),
                "s3-test-ak", null, null);
    }

    @Test
    void sessionCredentialsStayWithTheirService() throws Exception {
        assertServiceCredentials(ImmutableMap.of("s3.access_key", "s3-test-ak", "s3.secret_key", "s3-test-sk",
                "s3.session_token", "s3-test-token", "aws.glue.session-token", "glue-test-token"),
                "s3-test-ak", "s3-test-token", "glue-test-token");
    }

    @Test
    void explicitStorageProviderIsPreserved() throws Exception {
        assertServiceCredentials(ImmutableMap.of("s3.access_key", "s3-test-ak", "s3.secret_key", "s3-test-sk",
                "aws.glue.session-token", "glue-test-token",
                AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER, StorageCredentialsProvider.class.getName()),
                "provider-test-ak", null, "glue-test-token");
    }

    @Test
    void glueCredentialsRemainTheFallbackWithoutS3Keys() throws Exception {
        assertServiceCredentials(ImmutableMap.of(), "glue-test-ak", null, null);
        assertServiceCredentials(ImmutableMap.of("aws.glue.session-token", "glue-test-token"),
                "glue-test-ak", "glue-test-token", "glue-test-token");
    }

    @Test
    void permanentS3KeysDoNotInheritGlueSessionToken() throws Exception {
        assertServiceCredentials(ImmutableMap.of("s3.access_key", "s3-test-ak", "s3.secret_key", "s3-test-sk",
                "aws.glue.session-token", "glue-test-token"), "s3-test-ak", null, "glue-test-token");
    }

    @Test
    void s3SessionCredentialsDoNotChangePermanentGlueCredentials() throws Exception {
        assertServiceCredentials(ImmutableMap.of("s3.access_key", "s3-test-ak", "s3.secret_key", "s3-test-sk",
                "s3.session-token", "s3-test-token"), "s3-test-ak", "s3-test-token", null);
    }

    @Test
    void icebergS3AliasesTakePriorityOverGlueAliases() throws Exception {
        assertServiceCredentials(ImmutableMap.of("s3.access-key-id", "s3-test-ak", "s3.secret-access-key", "s3-test-sk",
                "s3.session-token", "s3-test-token", "aws.glue.session-token", "glue-test-token"),
                "s3-test-ak", "s3-test-token", "glue-test-token");
    }

    @Test
    void providerSpecificGlueTokenSurvivesFallback() throws Exception {
        assertServiceCredentials(ImmutableMap.of("client.credentials-provider.glue.session_token", "glue-test-token"),
                "glue-test-ak", "glue-test-token", "glue-test-token");
    }

    @Test
    void rawGlueTokenSurvivesFallback() throws Exception {
        assertServiceCredentials(ImmutableMap.of("glue.session_token", "glue-test-token"),
                "glue-test-ak", "glue-test-token", "glue-test-token");
    }

    private static void assertServiceCredentials(Map<String, String> credentials,
            String storageAccessKey, String storageToken, String glueToken) throws Exception {
        try (RequestRecorder recorder = new RequestRecorder(); TestGlueCatalog catalog = new TestGlueCatalog()) {
            Map<String, String> raw = new HashMap<>(ImmutableMap.of(
                    "iceberg.catalog.type", "glue", "warehouse", "s3://bucket/warehouse",
                    "glue.access_key", "glue-test-ak", "glue.secret_key", "glue-test-sk",
                    "glue.region", "us-west-2", "glue.endpoint", "https://glue.us-west-2.amazonaws.com",
                    "s3.region", "us-west-2", "s3.endpoint", recorder.endpoint(), "use_path_style", "true"));
            raw.putAll(credentials);
            raw.put(HttpClientProperties.CLIENT_TYPE, HttpClientProperties.CLIENT_TYPE_URLCONNECTION);
            raw.put(S3FileIOProperties.S3_CRT_ENABLED, "false");
            raw.put("s3.analytics-accelerator.enabled", "true");
            // Use production alias binding before the real GlueCatalog -> table operations -> FileIO path.
            IcebergGlueMetaStoreProperties properties = new IcebergGlueMetaStoreProperties(raw);
            properties.initNormalizeAndCheckProps();
            Map<String, String> options = new HashMap<>(raw);
            properties.configureGlueCatalog(options);
            // Production validates HTTPS endpoints. Only redirect the test client to the loopback recorder.
            options.put(AwsProperties.GLUE_CATALOG_ENDPOINT, recorder.endpoint());
            Map<String, String> originalOptions = new HashMap<>(options);
            AwsClientFactory factory = AwsClientFactories.from(options);
            catalog.initialize("test_catalog", new HashMap<>(options));
            Assertions.assertTrue(catalog.listNamespaces(Namespace.empty()).isEmpty());
            Assertions.assertTrue(recorder.glueAuthorization.get().contains("Credential=glue-test-ak/"));
            Assertions.assertEquals(glueToken, recorder.glueToken.get());

            S3FileIO fileIO = Assertions.assertInstanceOf(S3FileIO.class,
                    catalog.tableOperations(TableIdentifier.of("db", "table")).io());
            try (S3FileIO restored = deserializeWithoutGlueObjects(SerializationUtil.serializeToBytes(fileIO))) {
                Assertions.assertEquals(8L, restored.newInputFile("s3://bucket/object").getLength());
                Assertions.assertTrue(recorder.s3Authorization.get().contains("Credential=" + storageAccessKey + "/"));
                Assertions.assertEquals(storageToken, recorder.s3Token.get());
                // FileIO selects its own factory; the catalog adapter's async client is a different path.
                restored.asyncClient().headObject(b -> b.bucket("bucket").key("object")).join();
                Assertions.assertTrue(recorder.s3Authorization.get().contains("Credential=" + storageAccessKey + "/"),
                        "Restored FileIO async requests must use the configured storage identity");
                Assertions.assertEquals(storageToken, recorder.s3Token.get());
            }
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

    private static class TestGlueCatalog extends GlueCatalog {
        TableOperations tableOperations(TableIdentifier identifier) {
            return newTableOps(identifier);
        }
    }

    private static S3FileIO deserializeWithoutGlueObjects(byte[] bytes) throws Exception {
        // The serialized FileIO graph must not capture FE-only Glue factories or providers.
        try (ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(bytes)) {
            @Override
            protected Class<?> resolveClass(ObjectStreamClass descriptor) throws IOException, ClassNotFoundException {
                if (descriptor.getName().equals("org.apache.doris.datasource.iceberg.GlueAwsClientFactory")
                        || descriptor.getName().endsWith(".ConfigurationAWSCredentialsProvider2x")) {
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
                try {
                    ByteStreams.exhaust(exchange.getRequestBody());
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
                } finally {
                    exchange.close();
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
