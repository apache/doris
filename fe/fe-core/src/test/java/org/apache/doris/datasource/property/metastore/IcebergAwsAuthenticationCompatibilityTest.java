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

import org.apache.doris.datasource.iceberg.IcebergGlueExternalCatalog;
import org.apache.doris.datasource.iceberg.IcebergRestExternalCatalog;
import org.apache.doris.datasource.property.storage.S3Properties;

import com.amazonaws.glue.catalog.credentials.ConfigurationAWSCredentialsProvider2x;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.ByteStreams;
import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.glue.GlueCatalog;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOAwsClientFactory;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.util.SerializationUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectStreamClass;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class IcebergAwsAuthenticationCompatibilityTest {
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void restSignerAndStorageKeepTheirOwnCredentials(boolean session) throws Exception {
        AtomicReference<String> restIdentity = new AtomicReference<>();
        AtomicReference<String> restToken = new AtomicReference<>();
        AtomicReference<String> storageIdentity = new AtomicReference<>();
        AtomicReference<String> storageToken = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                ByteStreams.exhaust(exchange.getRequestBody());
                String identity = exchange.getRequestHeaders().getFirst("Authorization");
                String token = exchange.getRequestHeaders().getFirst("X-Amz-Security-Token");
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    storageIdentity.set(identity);
                    storageToken.set(token);
                    exchange.getResponseHeaders().set("Content-Length", "8");
                    exchange.sendResponseHeaders(200, -1);
                } else {
                    restIdentity.set(identity);
                    restToken.set(token);
                    String json = exchange.getRequestURI().getPath().endsWith("/config")
                            ? "{\"defaults\":{},\"overrides\":{}}" : "{\"namespaces\":[]}";
                    byte[] body = json.getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                }
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (RESTCatalog catalog = new RESTCatalog(); S3FileIO io = new S3FileIO()) {
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            Map<String, String> raw = new HashMap<>(ImmutableMap.of(
                    "iceberg.catalog.type", "rest", "iceberg.rest.uri", endpoint,
                    "iceberg.rest.signing-name", "glue", "iceberg.rest.signing-region", "us-west-2",
                    "iceberg.rest.sigv4-enabled", "true", "iceberg.rest.access-key-id", "rest-test-ak",
                    "iceberg.rest.secret-access-key", "rest-test-sk", "s3.access-key-id", "storage-test-ak",
                    "s3.secret-access-key", "storage-test-sk", "s3.region", "us-west-2"));
            raw.put("s3.endpoint", endpoint);
            raw.put("use_path_style", "true");
            raw.put("s3.crt.enabled", "false");
            if (session) {
                raw.put("iceberg.rest.session-token", "rest-test-token");
                raw.put("s3.session-token", "storage-test-token");
            }
            IcebergRestProperties properties = new IcebergRestProperties(raw);
            properties.initNormalizeAndCheckProps();
            Map<String, String> options = new HashMap<>(raw);
            options.putAll(properties.getIcebergRestCatalogProperties());
            properties.toFileIOProperties(ImmutableList.of(S3Properties.of(raw)), options, new Configuration(false));
            catalog.initialize("test_catalog", options);
            Assertions.assertTrue(catalog.listNamespaces(Namespace.empty()).isEmpty());
            Assertions.assertTrue(restIdentity.get().contains("Credential=rest-test-ak/"));
            Assertions.assertEquals(session ? "rest-test-token" : null, restToken.get());
            io.initialize(options);
            Assertions.assertEquals(8L, io.newInputFile("s3://bucket/object").getLength());
            Assertions.assertTrue(storageIdentity.get().contains("Credential=storage-test-ak/"));
            Assertions.assertEquals(session ? "storage-test-token" : null, storageToken.get());
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "unset"})
    void fileIoLazyConstructionDoesNotLoadFeGlueClasses(String selector) throws Exception {
        Map<String, String> raw = glue();
        if (!"unset".equals(selector)) {
            raw.put("s3.client-factory-impl", selector);
        }
        byte[] bytes;
        try (S3FileIO original = new S3FileIO()) {
            original.initialize(options(raw));
            bytes = SerializationUtil.serializeToBytes(original);
        }
        URL[] urls = Arrays.stream(System.getProperty("java.class.path").split(File.pathSeparator))
                .map(Paths::get).map(Path::toUri).map(uri -> {
                    try {
                        return uri.toURL();
                    } catch (java.net.MalformedURLException e) {
                        throw new IllegalArgumentException(e);
                    }
                }).toArray(URL[]::new);
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        try (URLClassLoader loader = new URLClassLoader(urls, ClassLoader.getSystemClassLoader().getParent()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.equals("org.apache.doris.datasource.iceberg.GlueAwsClientFactory")
                        || name.endsWith(".ConfigurationAWSCredentialsProvider2x")) {
                    throw new ClassNotFoundException(name);
                }
                return super.loadClass(name, resolve);
            }
        }; ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(bytes)) {
            @Override
            protected Class<?> resolveClass(ObjectStreamClass descriptor) throws IOException, ClassNotFoundException {
                return Class.forName(descriptor.getName(), false, loader);
            }
        }) {
            Thread.currentThread().setContextClassLoader(loader);
            Object restored = input.readObject();
            try {
                // Factory class names in the options are resolved after deserialization, on the first read.
                Assertions.assertNotNull(restored.getClass().getMethod("client").invoke(restored));
                Assertions.assertNotNull(restored.getClass().getMethod("asyncClient").invoke(restored));
            } finally {
                restored.getClass().getMethod("close").invoke(restored);
            }
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    @Test
    void implicitLakeFormationFactoryStillInitializes() throws Exception {
        // The Lake Formation factory also initializes STS through the SDK region chain.
        previousCredentials.put("aws.region", System.getProperty("aws.region"));
        System.setProperty("aws.region", "us-west-2");
        Map<String, String> raw = glue();
        raw.put("glue.lakeformation-enabled", "true");
        raw.put("client.assume-role.arn", "arn:aws:iam::123456789012:role/test-role");
        raw.put("client.assume-role.region", "us-west-2");
        raw.put("client.assume-role.tags.LakeFormationAuthorizedCaller", "true");
        try (GlueCatalog catalog = new GlueCatalog()) {
            catalog.initialize("test_catalog", options(raw));
        }
    }

    @Test
    void explicitS3FactoryReceivesItsLegacyProvider() {
        Map<String, String> raw = glue();
        raw.put("aws.glue.session-token", "glue-test-token");
        raw.put("s3.client-factory-impl", CustomS3Factory.class.getName());
        try (S3FileIO io = new S3FileIO()) {
            io.initialize(options(raw));
            AwsCredentialsIdentity identity = io.client().serviceClientConfiguration()
                    .credentialsProvider().resolveIdentity().join();
            Assertions.assertEquals("glue-test-ak", identity.accessKeyId());
            Assertions.assertEquals("glue-test-token",
                    ((software.amazon.awssdk.identity.spi.AwsSessionCredentialsIdentity) identity).sessionToken());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3.access_key", "s3.secret_key", "s3.session_token",
            "s3.access-key-id", "s3.secret-access-key", "s3.session-token"})
    void rejectsPartialStorageAtCreateAndAlterBeforeMutatingProperties(String key) {
        Map<String, String> current = glue();
        IcebergGlueExternalCatalog provider = new IcebergGlueExternalCatalog(1L, "fixture", null, current, "");
        Map<String, String> snapshot = new HashMap<>(current);
        Map<String, String> update = ImmutableMap.of(key, "partial-test-value");
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> provider.validatePropertiesBeforeUpdate(current, update));
        Assertions.assertEquals(snapshot, current);
        Map<String, String> candidate = new HashMap<>(current);
        candidate.putAll(update);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> new IcebergGlueExternalCatalog(2L, "fixture2", null, candidate, "").checkProperties());
        Assertions.assertDoesNotThrow(provider::checkProperties);
        Assertions.assertEquals("glue-test-ak", options(current).get("s3.access-key-id"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"iceberg.rest.session-token", "glue.session_token",
            "aws.glue.session-token", "client.credentials-provider.glue.session_token"})
    void rejectsTokenOnlyFallbackEvenWhenStorageInitializationIsDeferred(String alias) {
        Map<String, String> current = ImmutableMap.of(
                "type", "iceberg", "iceberg.catalog.type", "rest", "iceberg.rest.uri", "https://catalog.example.com",
                "iceberg.rest.vended-credentials-enabled", "true", "s3.region", "us-west-2");
        IcebergRestExternalCatalog catalog = new IcebergRestExternalCatalog(1L, "fixture", null, current, "");
        Assertions.assertDoesNotThrow(catalog::checkProperties);
        Map<String, String> update = ImmutableMap.of(alias, "fixture-token");
        Map<String, String> candidate = new HashMap<>(current);
        candidate.putAll(update);
        IllegalArgumentException storage = Assertions.assertThrows(IllegalArgumentException.class,
                () -> S3Properties.of(candidate));
        IllegalArgumentException create = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new IcebergRestExternalCatalog(2L, "fixture2", null, candidate, "").checkProperties());
        IllegalArgumentException alter = Assertions.assertThrows(IllegalArgumentException.class,
                () -> catalog.validatePropertiesBeforeUpdate(current, update));
        Assertions.assertEquals(storage.getMessage(), create.getMessage());
        Assertions.assertEquals(storage.getMessage(), alter.getMessage());
    }

    @Test
    void acceptsAtomicPairUpdateAndRotationWithExistingPartner() {
        Map<String, String> current = glue();
        IcebergGlueExternalCatalog provider = new IcebergGlueExternalCatalog(1L, "fixture", null, current, "");
        Map<String, String> update = ImmutableMap.of(
                "s3.access_key", "storage-test-ak", "s3.secret_key", "storage-test-sk");
        Assertions.assertDoesNotThrow(() -> provider.validatePropertiesBeforeUpdate(current, update));
        current.putAll(update);
        Assertions.assertDoesNotThrow(() -> provider.validatePropertiesBeforeUpdate(current,
                ImmutableMap.of("s3.access_key", "rotated-test-ak")));
    }

    @Test
    void explicitCatalogFactoryReceivesItsLegacyProvider() {
        Map<String, String> raw = glue();
        raw.put("client.factory", "example.CustomFactory");
        Map<String, String> options = options(raw);
        Assertions.assertEquals("example.CustomFactory", options.get("client.factory"));
        Assertions.assertEquals(ConfigurationAWSCredentialsProvider2x.class.getName(),
                options.get(AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER));
        Assertions.assertFalse(options.containsKey("s3.client-factory-impl"));
    }

    public static class CustomS3Factory implements S3FileIOAwsClientFactory {
        private Map<String, String> properties;

        @Override
        public void initialize(Map<String, String> options) {
            properties = new HashMap<>(options);
        }

        @Override
        public S3Client s3() {
            return S3Client.builder().region(Region.US_WEST_2)
                    .credentialsProvider(new AwsClientProperties(properties).credentialsProvider(null, null, null))
                    .build();
        }

        @Override
        public S3AsyncClient s3Async() {
            return S3AsyncClient.builder().region(Region.US_WEST_2)
                    .credentialsProvider(new AwsClientProperties(properties).credentialsProvider(null, null, null))
                    .build();
        }
    }

    private static Map<String, String> glue() {
        return new HashMap<>(ImmutableMap.of(
                "type", "iceberg", "iceberg.catalog.type", "glue", "warehouse", "s3://bucket/warehouse",
                "glue.access_key", "glue-test-ak", "glue.secret_key", "glue-test-sk",
                "glue.endpoint", "https://glue.us-west-2.amazonaws.com", "glue.region", "us-west-2",
                "s3.region", "us-west-2", "http-client.type", "urlconnection", "s3.crt.enabled", "false"));
    }

    private static Map<String, String> options(Map<String, String> raw) {
        IcebergGlueMetaStoreProperties properties = new IcebergGlueMetaStoreProperties(raw);
        properties.initNormalizeAndCheckProps();
        Map<String, String> options = new HashMap<>(raw);
        properties.configureGlueCatalog(options);
        return options;
    }
}
