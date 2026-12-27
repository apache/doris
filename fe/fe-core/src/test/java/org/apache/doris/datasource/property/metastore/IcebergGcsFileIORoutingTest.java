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

import org.apache.doris.cloud.security.DummySecurityChecker;
import org.apache.doris.cloud.security.SecurityChecker;
import org.apache.doris.common.DdlException;
import org.apache.doris.datasource.iceberg.IcebergRestExternalCatalog;
import org.apache.doris.datasource.property.storage.GCSProperties;
import org.apache.doris.datasource.property.storage.StorageProperties;

import com.google.auth.oauth2.OAuth2CredentialsWithRefresh;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.ByteStreams;
import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.gcp.gcs.PrefixAwareGcsFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.SerializationUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class IcebergGcsFileIORoutingTest {
    private static final String GCS = "org.apache.iceberg.gcp.gcs.GCSFileIO";
    private static final String HADOOP = "org.apache.iceberg.hadoop.HadoopFileIO";
    private static final String LOCATION = "gs://fixture-bucket/v1.metadata.json";
    private static final String KEY = Base64.getEncoder().encodeToString(new byte[32]);

    @ParameterizedTest
    @ValueSource(strings = {"gs.oauth2.token", "gcs.oauth2.token"})
    void invalidGlobalTokenCannotSelectHadoopOrAmbientCredentials(String key) throws Exception {
        for (String value : Arrays.asList(null, "", " ", "invalid secret token", "secret\nvalue")) {
            Map<String, String> properties = new HashMap<>();
            properties.put(key, value);
            try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
                io.setConf(new Configuration(false));
                io.initialize(properties);
                IllegalArgumentException failure = Assertions.assertThrows(IllegalArgumentException.class,
                        () -> io.ioClass(LOCATION));
                Assertions.assertEquals("Invalid vended GCS credential: " + key, failure.getMessage());
                Assertions.assertNull(failure.getCause());
                try (ResolvingFileIO restored = SerializationUtil.deserializeFromBytes(
                        SerializationUtil.serializeToBytes(io))) {
                    Assertions.assertEquals(failure.getMessage(), Assertions.assertThrows(
                            IllegalArgumentException.class, () -> restored.ioClass(LOCATION)).getMessage());
                }
            }
        }
    }

    @Test
    void validatesOnlyTheEffectiveTokenAfterScopeSelection() throws Exception {
        StorageCredential valid = StorageCredential.create("gs://fixture-bucket/private/",
                ImmutableMap.of("gcs.oauth2.token", "fixture-token"));
        StorageCredential invalid = StorageCredential.create("gs://fixture-bucket/",
                ImmutableMap.of("gcs.oauth2.token", "invalid secret token"));
        StorageCredential duplicate = StorageCredential.create(valid.prefix(), invalid.config());
        for (List<StorageCredential> credentials : ImmutableList.of(ImmutableList.of(invalid, valid), ImmutableList.of(valid, invalid),
                ImmutableList.of(invalid, duplicate, valid))) {
            try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
                io.setConf(new Configuration(false));
                io.initialize(ImmutableMap.of("gcs.oauth2.token", " "));
                io.setCredentials(credentials);
                Assertions.assertEquals(GCS, io.ioClass("gs://fixture-bucket/private/object").getName());
                Assertions.assertThrows(IllegalArgumentException.class,
                        () -> io.ioClass("gs://fixture-bucket/public/object"));
                Assertions.assertEquals("org.apache.iceberg.aws.s3.S3FileIO",
                        io.ioClass("s3://fixture-bucket/object").getName());
            }
        }
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(new Configuration(false));
            io.initialize(ImmutableMap.of("gcs.oauth2.token", "fixture-token"));
            io.setCredentials(ImmutableList.of(valid, duplicate));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> io.ioClass("gs://fixture-bucket/private/object"));
        }
    }

    @Test
    void validExpiredTokensRemainAvailableForSdkRefresh() throws Exception {
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(new Configuration(false));
            io.initialize(ImmutableMap.of("gcs.oauth2.token", "fixture-token", "gcs.oauth2.token-expires-at", "0"));
            Assertions.assertEquals(GCS, io.ioClass(LOCATION).getName());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readsOnlyTheSelectedScopeWithInvalidOtherExpiry(boolean invalidGlobal) throws Exception {
        AtomicInteger reads = new AtomicInteger();
        AtomicReference<String> expectedToken = new AtomicReference<>("selected-token");
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            // HttpExchange is not AutoCloseable on this module's Java 8 API surface.
            try {
                if (!("Bearer " + expectedToken.get()).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                reads.incrementAndGet();
                exchange.sendResponseHeaders(200, 1);
                exchange.getResponseBody().write(42);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
            original.setConf(new Configuration(false));
            Map<String, String> globals = new HashMap<>(ImmutableMap.of("gcs.project-id", "fixture-project",
                    "gcs.service.host", "http://127.0.0.1:" + server.getAddress().getPort()));
            if (invalidGlobal) {
                globals.put("gcs.oauth2.token-expires-at", "invalid-expiry");
            }
            original.initialize(globals);
            original.setCredentials(ImmutableList.of(StorageCredential.create("gs://another-bucket/",
                    ImmutableMap.of("gcs.oauth2.token-expires-at", "invalid-expiry")),
                    StorageCredential.create("gs://fixture-bucket/", ImmutableMap.of("gcs.oauth2.token", "selected-token",
                            "gcs.oauth2.token-expires-at", "4102444800000"))));
            try (ResolvingFileIO io = SerializationUtil.deserializeFromBytes(
                    SerializationUtil.serializeToBytes(original))) {
                Assertions.assertEquals(GCS, io.ioClass(LOCATION).getName());
                try (SeekableInputStream input = io.newInputFile(LOCATION, 1).newStream()) {
                    Assertions.assertEquals(42, input.read());
                }
                expectedToken.set("replacement-token");
                io.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/",
                        ImmutableMap.of("gcs.oauth2.token", "replacement-token",
                                "gcs.oauth2.token-expires-at", "4102444800000"))));
                try (SeekableInputStream input = io.newInputFile(LOCATION, 1).newStream()) {
                    Assertions.assertEquals(42, input.read());
                }
                try (ResolvingFileIO restored = SerializationUtil.deserializeFromBytes(
                        SerializationUtil.serializeToBytes(io))) {
                    try (SeekableInputStream input = restored.newInputFile(LOCATION, 1).newStream()) {
                        Assertions.assertEquals(42, input.read());
                    }
                }
                io.initialize(ImmutableMap.of("gcs.project-id", "fixture-project",
                        "gcs.service.host", "http://127.0.0.1:" + server.getAddress().getPort()));
                try (SeekableInputStream input = io.newInputFile(LOCATION, 1).newStream()) {
                    Assertions.assertEquals(42, input.read());
                }
                Assertions.assertEquals(4, reads.get());
            }
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void refreshKeepsTheSelectedPrefixWithMultipleScopes(boolean serialized, boolean duplicate) throws Exception {
        assertScopedRefresh(serialized, duplicate, null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"scope", "token", "expiry", "missing-token", "missing-expiry"})
    void refreshRejectsMissingOrInvalidSelectedScope(String invalid) throws Exception {
        assertScopedRefresh(true, false, invalid);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void optionsOnlyScopeRetainsTheInheritedTokensRefreshPolicy(boolean serialized) throws Exception {
        AtomicInteger refreshes = new AtomicInteger();
        AtomicInteger accepted = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/refresh", exchange -> {
            try {
                refreshes.incrementAndGet();
                byte[] body = JsonUtil.mapper().writeValueAsBytes(ImmutableMap.of("storage-credentials", ImmutableList.of(
                        ImmutableMap.of("prefix", "gs://fixture-bucket/", "config", ImmutableMap.of(
                                "gcs.oauth2.token", "fresh-inherited", "gcs.oauth2.token-expires-at",
                                Long.toString(System.currentTimeMillis() + 3600000))))));
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } finally {
                exchange.close();
            }
        });
        server.createContext("/", exchange -> {
            try {
                String query = exchange.getRequestURI().getRawQuery();
                boolean billing = (query != null && query.contains("userProject=fixture-billing"))
                        || "fixture-billing".equals(exchange.getRequestHeaders().getFirst("X-Goog-User-Project"));
                if (!"Bearer fresh-inherited".equals(exchange.getRequestHeaders().getFirst("Authorization")) || !billing) {
                    rejected.incrementAndGet();
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                accepted.incrementAndGet();
                exchange.sendResponseHeaders(200, 1);
                exchange.getResponseBody().write(42);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            original.setConf(new Configuration(false));
            original.initialize(ImmutableMap.of("gcs.project-id", "fixture-project", "gcs.service.host", endpoint,
                    CatalogProperties.URI, endpoint, "gcs.oauth2.refresh-credentials-endpoint", endpoint + "/refresh",
                    "gcs.oauth2.token", "expired-inherited", "gcs.oauth2.token-expires-at", "0"));
            // Storage options belong to this prefix, but its inherited token still belongs to the table.
            original.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/private/",
                    ImmutableMap.of("gcs.project-id", "fixture-project", "gcs.user-project", "fixture-billing"))));
            try (ResolvingFileIO io = serialized ? SerializationUtil.deserializeFromBytes(
                    SerializationUtil.serializeToBytes(original)) : original) {
                try (SeekableInputStream input = io.newInputFile("gs://fixture-bucket/private/object", 1).newStream()) {
                    Assertions.assertEquals(42, input.read());
                }
                Assertions.assertTrue(refreshes.get() > 0);
                Assertions.assertEquals(1, accepted.get());
                Assertions.assertEquals(0, rejected.get());
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void existingInputFilesKeepRefreshingCredentialsAndReleaseTheirOwner() throws Exception {
        AtomicInteger refreshes = new AtomicInteger();
        AtomicReference<String> token = new AtomicReference<>("initial-token");
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/refresh", exchange -> {
            try {
                refreshes.incrementAndGet();
                byte[] response = JsonUtil.mapper().writeValueAsBytes(ImmutableMap.of("storage-credentials", ImmutableList.of(
                        ImmutableMap.of("prefix", "gs://fixture-bucket/", "config", ImmutableMap.of("gcs.oauth2.token", "other-token")),
                        ImmutableMap.of("prefix", "gs://fixture-bucket/private/", "config", ImmutableMap.of(
                                "gcs.oauth2.token", "replacement-token", "gcs.oauth2.token-expires-at",
                                Long.toString(System.currentTimeMillis() + 3600000))))));
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } finally {
                exchange.close();
            }
        });
        server.createContext("/", exchange -> {
            try {
                String query = exchange.getRequestURI().getRawQuery();
                boolean billing = (query != null && query.contains("userProject=fixture-billing"))
                        || "fixture-billing".equals(exchange.getRequestHeaders().getFirst("X-Goog-User-Project"));
                if (!("Bearer " + token.get()).equals(exchange.getRequestHeaders().getFirst("Authorization"))
                        || !KEY.equals(exchange.getRequestHeaders().getFirst("X-Goog-Encryption-Key")) || !billing) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                exchange.sendResponseHeaders(200, 1);
                exchange.getResponseBody().write(42);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            Map<String, String> properties = ImmutableMap.of("gcs.project-id", "fixture-project", "gcs.service.host", endpoint,
                    CatalogProperties.URI, endpoint, "gcs.oauth2.refresh-credentials-endpoint", endpoint + "/refresh",
                    "gcs.oauth2.token", "initial-token", "gcs.oauth2.token-expires-at",
                    Long.toString(System.currentTimeMillis() + 3600000), "gcs.decryption-key", KEY,
                    "gcs.user-project", "fixture-billing");
            PrefixAwareGcsFileIO io = new PrefixAwareGcsFileIO(properties, "gs://fixture-bucket/private/");
            OAuth2CredentialsWithRefresh credentials;
            try (PrefixAwareGcsFileIO owner = io) {
                InputFile file = io.newInputFile("gs://fixture-bucket/private/object", 1);
                try (SeekableInputStream input = file.newStream()) {
                    Assertions.assertEquals(42, input.read());
                }
                credentials = (OAuth2CredentialsWithRefresh) io.client().getOptions().getCredentials();
                credentials.refresh();
                token.set("replacement-token");
                try (SeekableInputStream input = file.newStream()) {
                    Assertions.assertEquals(42, input.read());
                }
                Assertions.assertEquals(properties, io.properties());
                Assertions.assertThrows(UnsupportedOperationException.class, () -> io.properties().put("key", "value"));
            }
            Assertions.assertEquals("FileIO is closed",
                    Assertions.assertThrows(IllegalStateException.class, credentials::refresh).getMessage());
            Assertions.assertEquals(1, refreshes.get(), "A retired credential must not issue another refresh request");
            io.close();
        } finally {
            server.stop(0);
        }
    }

    private void assertScopedRefresh(boolean serialized, boolean duplicate, String invalid) throws Exception {
        AtomicInteger refreshes = new AtomicInteger();
        AtomicInteger accepted = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/refresh", exchange -> {
            try {
                refreshes.incrementAndGet();
                String expiry = Long.toString(System.currentTimeMillis() + 3600000);
                List<Map<String, Object>> scopes = new ArrayList<>();
                scopes.add(ImmutableMap.of("prefix", "gs://fixture-bucket/", "config",
                        ImmutableMap.of("gcs.oauth2.token", "fresh-broad", "gcs.oauth2.token-expires-at", expiry)));
                if (duplicate) {
                    scopes.add(ImmutableMap.of("prefix", "gs://fixture-bucket/private/", "config",
                            ImmutableMap.of("gcs.oauth2.token", "overridden-token", "gcs.oauth2.token-expires-at", "invalid")));
                }
                Map<String, String> narrow = new HashMap<>(ImmutableMap.of("gcs.oauth2.token", "fresh-narrow",
                        "gcs.oauth2.token-expires-at", expiry));
                if ("token".equals(invalid)) {
                    narrow.put("gcs.oauth2.token", "invalid refresh secret");
                } else if ("expiry".equals(invalid)) {
                    narrow.put("gcs.oauth2.token-expires-at", "invalid refresh secret");
                } else if ("missing-token".equals(invalid)) {
                    narrow.remove("gcs.oauth2.token");
                } else if ("missing-expiry".equals(invalid)) {
                    narrow.remove("gcs.oauth2.token-expires-at");
                }
                if (!"scope".equals(invalid)) {
                    scopes.add(ImmutableMap.of("prefix", "gs://fixture-bucket/private/", "config", narrow));
                }
                byte[] response = JsonUtil.mapper().writeValueAsBytes(ImmutableMap.of("storage-credentials", scopes));
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } finally {
                exchange.close();
            }
        });
        server.createContext("/", exchange -> {
            try {
                String path = URLDecoder.decode(exchange.getRequestURI().getRawPath(), StandardCharsets.UTF_8.name());
                String expected = path.contains("private/") ? "fresh-narrow" : "fresh-broad";
                if (!("Bearer " + expected).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                    rejected.incrementAndGet();
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                accepted.incrementAndGet();
                exchange.sendResponseHeaders(200, 1);
                exchange.getResponseBody().write(42);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
            original.setConf(new Configuration(false));
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            original.initialize(ImmutableMap.of("gcs.project-id", "fixture-project", "gcs.service.host", endpoint,
                    CatalogProperties.URI, endpoint, "gcs.oauth2.refresh-credentials-endpoint", endpoint + "/refresh",
                    "gs.access_key", "fixture-hmac-key"));
            original.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/",
                    ImmutableMap.of("gcs.oauth2.token", "expired-broad", "gcs.oauth2.token-expires-at", "0")),
                    StorageCredential.create("gs://fixture-bucket/private/",
                            ImmutableMap.of("gcs.oauth2.token", "expired-narrow", "gcs.oauth2.token-expires-at", "0"))));
            try (ResolvingFileIO io = serialized ? SerializationUtil.deserializeFromBytes(
                    SerializationUtil.serializeToBytes(original)) : original) {
                for (String object : ImmutableList.of("public/object", "private/object")) {
                    if (invalid != null && object.startsWith("private/")) {
                        java.io.IOException failure = Assertions.assertThrows(java.io.IOException.class, () -> {
                            try (SeekableInputStream input = io.newInputFile("gs://fixture-bucket/" + object, 1)
                                    .newStream()) {
                                input.read();
                            }
                        });
                        Assertions.assertFalse(failure.toString().contains("invalid refresh secret"));
                        Assertions.assertTrue(failure.getMessage().contains("GCS credential"), failure.toString());
                        continue;
                    }
                    try (SeekableInputStream input = io.newInputFile("gs://fixture-bucket/" + object, 1).newStream()) {
                        Assertions.assertEquals(42, input.read());
                    }
                }
                Assertions.assertEquals(invalid == null ? 2 : 1, accepted.get());
                Assertions.assertEquals(0, rejected.get());
                Assertions.assertTrue(refreshes.get() >= 2);
            }
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "io-impl", "iceberg.rest.io-impl"})
    void genericResolversRejectTableTokensEvenWithSdkOptions(String alias) {
        Map<String, String> raw = hmacProperties();
        raw.put("gcs.project-id", "fixture-project");
        if (!alias.isEmpty()) {
            raw.put(alias, ResolvingFileIO.class.getName());
        }
        GCSProperties storage = storage(raw);
        Map<String, String> options = options(raw, storage);
        Configuration conf = storage.getHadoopStorageConfig();
        properties(raw).preserveHadoopGcsFileIO(Collections.emptyList(), options, conf);
        options.put("gcs.oauth2.token", " ");
        try (ResolvingFileIO io = (ResolvingFileIO) ((IcebergRestProperties) properties(raw))
                .buildRestFileIO(options, conf)) {
            IllegalArgumentException failure = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> io.newInputFile(LOCATION));
            Assertions.assertEquals("Invalid vended GCS credential: gcs.oauth2.token", failure.getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcs.decryption-key", "gcs.encryption-key", "gcs.user-project", "gcs.service.host"})
    void hmacCannotSilentlyDiscardSdkOnlyOptionsOrSwitchToAdc(String key) {
        Configuration conf = new Configuration(false);
        conf.set("fs.gs.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(conf);
            io.initialize(ImmutableMap.of(key, "fixture-option", "gcs.project-id", "fixture-project"));
            IllegalArgumentException failure = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> io.newInputFile(LOCATION));
            Assertions.assertEquals("GCS option requires an explicit SDK storage identity: " + key,
                    failure.getMessage());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"rest", "hms", "jdbc", "hadoop", "glue"})
    void preservesExplicitChoicesAndNonRestDefaults(String flavor) {
        Map<String, String> raw = new HashMap<>(ImmutableMap.of("iceberg.catalog.type", flavor));
        Configuration conf = new Configuration(false);
        conf.set("fs.gs.impl", "example.GcsFileSystem");
        for (String selected : ImmutableList.of(GCS, HADOOP, "example.CustomFileIO")) {
            Map<String, String> options = new HashMap<>(ImmutableMap.of("io-impl", selected));
            properties(raw).preserveHadoopGcsFileIO(Collections.emptyList(), options, conf);
            Assertions.assertEquals(selected, options.get("io-impl"));
        }
        Map<String, String> defaults = new HashMap<>();
        properties(raw).preserveHadoopGcsFileIO(Collections.emptyList(), defaults, conf);
        Assertions.assertNull(defaults.get("io-impl"));
        if ("rest".equals(flavor)) {
            IcebergRestProperties rest = (IcebergRestProperties) properties(raw);
            try (FileIO io = rest.buildRestFileIO(defaults, conf)) {
                Assertions.assertInstanceOf(NativeGcsResolvingFileIO.class, io);
            }
        }

        Map<String, String> sdk = new HashMap<>(ImmutableMap.of("io-impl", ResolvingFileIO.class.getName(),
                "gcs.decryption-key", KEY));
        properties(raw).preserveHadoopGcsFileIO(Collections.emptyList(), sdk, conf);
        Assertions.assertEquals("rest".equals(flavor) ? ResolvingFileIO.class.getName()
                : NativeGcsResolvingFileIO.class.getName(), sdk.get("io-impl"));
        sdk.remove("gcs.decryption-key");
        properties(raw).preserveHadoopGcsFileIO(Collections.emptyList(), sdk,
                new Configuration(false));
        Assertions.assertEquals("rest".equals(flavor) ? ResolvingFileIO.class.getName()
                : NativeGcsResolvingFileIO.class.getName(), sdk.get("io-impl"));

        raw.put("iceberg.rest.vended-credentials-enabled", " true ");
        properties(raw).preserveHadoopGcsFileIO(Collections.emptyList(), sdk, conf);
        Assertions.assertEquals("rest".equals(flavor) ? ResolvingFileIO.class.getName()
                : NativeGcsResolvingFileIO.class.getName(), sdk.get("io-impl"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "io-impl", "iceberg.rest.io-impl"})
    void readsWithHmacWhileRestUsesGoogleAuthentication(String alias) throws Exception {
        byte[] content = "fixture-metadata".getBytes(StandardCharsets.UTF_8);
        AtomicReference<String> authorization = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
                exchange.getResponseHeaders().set("ETag", "\"fixture-etag\"");
                exchange.getResponseHeaders().set("Last-Modified", "Tue, 01 Jan 2019 00:00:00 GMT");
                exchange.getResponseHeaders().set("Content-Length", String.valueOf(content.length));
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(200, -1);
                } else {
                    exchange.sendResponseHeaders(200, content.length);
                    exchange.getResponseBody().write(content);
                }
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            Map<String, String> raw = hmacProperties();
            raw.put("gs.endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
            raw.put("gcs.project-id", "fixture-project");
            raw.put("iceberg.rest.security.type", "google");
            raw.put("gcp.auth.credentials-json", "{\"type\":\"service_account\"}");
            if (!alias.isEmpty()) {
                raw.put(alias, ResolvingFileIO.class.getName());
            }
            GCSProperties storage = storage(raw);
            Map<String, String> options = options(raw, storage);
            Configuration conf = storage.getHadoopStorageConfig();
            properties(raw).preserveHadoopGcsFileIO(Collections.emptyList(), options, conf);
            conf.set("fs.s3a.endpoint.region", "us-east-1");
            conf.setBoolean("fs.s3a.connection.ssl.enabled", false);
            conf.setInt("fs.s3a.retry.limit", 0);
            conf.setInt("fs.s3a.attempts.maximum", 1);
            conf.set("fs.s3a.bucket.probe", "0");
            String bucket = "routing-hmac-" + (alias.isEmpty() ? "default" : alias.contains(".") ? "alias" : "raw");
            String location = "gs://" + bucket + "/metadata.json";
            try (ResolvingFileIO io = (ResolvingFileIO) ((IcebergRestProperties) properties(raw))
                    .buildRestFileIO(options, conf)) {
                // Fail before opening if the wrong delegate would consult external credentials or storage.
                Assertions.assertEquals(HADOOP, io.ioClass(location).getName());
                try (SeekableInputStream input = io.newInputFile(location, content.length).newStream()) {
                    Assertions.assertArrayEquals(content, ByteStreams.toByteArray(input));
                }
                Assertions.assertNotNull(authorization.get());
                Assertions.assertTrue(authorization.get().contains("Credential=fixture-storage-key/"));
            }
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcs.decryption-key", "gcs.encryption-key", "gcs.user-project", "gcs.project-id",
            "gcs.client-lib-token", "gcs.service.host", "gcs.channel.read.chunk-size-bytes",
            "gcs.channel.write.chunk-size-bytes", "gcs.delete.batch-size", "gcs.analytics-core.enabled"})
    void preservesSdkOptionsAtInitialAndSerializedRuntimeSelection(String key) throws Exception {
        Map<String, String> raw = hmacProperties();
        raw.put(key, "fixture");
        raw.put("gcs.oauth2.token", "fixture-token");
        Map<String, String> properties = options(raw, storage(raw));
        try (ResolvingFileIO io = (ResolvingFileIO) ((IcebergRestProperties) properties(raw))
                .buildRestFileIO(properties, new Configuration(false))) {
            Assertions.assertEquals(GCS, io.ioClass(LOCATION).getName());
        }
        // A table response can add SDK options after the FE has selected the compatibility resolver.
        try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
            original.setConf(new Configuration(false));
            original.initialize(ImmutableMap.of(key, "fixture"));
            try (ResolvingFileIO restored = SerializationUtil.deserializeFromBytes(
                    SerializationUtil.serializeToBytes(original))) {
                Assertions.assertEquals(GCS, restored.ioClass(LOCATION).getName());
                Assertions.assertEquals("org.apache.iceberg.aws.s3.S3FileIO",
                        restored.ioClass("s3://fixture-bucket/object").getName());
                Assertions.assertEquals(HADOOP, restored.ioClass("file:///fixture").getName());
            }
        }
    }

    @Test
    void keepsSdkDefaultWhenNoHadoopIdentityIsConfigured() {
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(new Configuration(false));
            io.initialize(Collections.emptyMap());
            Assertions.assertEquals(GCS, io.ioClass(LOCATION).getName());
            Assertions.assertEquals("org.apache.iceberg.aws.s3.S3FileIO",
                    io.ioClass("s3://fixture-bucket/object").getName());
            Assertions.assertEquals(HADOOP, io.ioClass("file:///fixture").getName());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"gs://fixture-bucket/", "gs://another-bucket/", "s3://fixture-bucket/"})
    void honorsOnlyMatchingStorageCredentialOptions(String prefix) throws Exception {
        try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
            Configuration conf = new Configuration(false);
            conf.set("fs.gs.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
            original.setConf(conf);
            original.initialize(ImmutableMap.of());
            original.setCredentials(ImmutableList.of(StorageCredential.create(prefix, ImmutableMap.of("gcs.oauth2.token", "fixture-token"))));
            try (ResolvingFileIO restored = SerializationUtil.deserializeFromBytes(
                    SerializationUtil.serializeToBytes(original))) {
                Assertions.assertEquals(LOCATION.startsWith(prefix) ? GCS : HADOOP,
                        restored.ioClass(LOCATION).getName());
            }
        }
    }

    @Test
    void honorsTheLongestCredentialPrefixRegardlessOfOrder() throws Exception {
        String location = "gs://fixture-bucket/private/object";
        Map<String, String> hadoop = ImmutableMap.of("fs.gs.auth.type", "UNAUTHENTICATED");
        for (boolean narrowSdk : ImmutableList.of(false, true)) {
            StorageCredential broad = StorageCredential.create("gs://fixture-bucket/",
                    narrowSdk ? hadoop : ImmutableMap.of("gcs.oauth2.token", "fixture-token"));
            StorageCredential narrow = StorageCredential.create("gs://fixture-bucket/private/",
                    narrowSdk ? ImmutableMap.of("gcs.oauth2.token", "fixture-token") : hadoop);
            for (List<StorageCredential> credentials : ImmutableList.of(ImmutableList.of(broad, narrow), ImmutableList.of(narrow, broad),
                    ImmutableList.of(StorageCredential.create(narrow.prefix(), broad.config()), narrow))) {
                for (boolean globalSdk : ImmutableList.of(false, true)) {
                    try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
                        Configuration conf = new Configuration(false);
                        conf.set("fs.gs.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
                        original.setConf(conf);
                        original.initialize(globalSdk ? ImmutableMap.of("gcs.project-id", "fixture-project") : ImmutableMap.of());
                        original.setCredentials(credentials);
                        try (ResolvingFileIO restored = SerializationUtil.deserializeFromBytes(
                                SerializationUtil.serializeToBytes(original))) {
                            Assertions.assertEquals(narrowSdk ? GCS : HADOOP,
                                    restored.ioClass(location).getName());
                        }
                    }
                }
            }
        }
    }

    @Test
    void readsWithScopedSdkCredentialsAfterSerialization() throws Exception {
        Map<String, AtomicInteger> accepted = new ConcurrentHashMap<>();
        AtomicInteger rejected = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                String path = URLDecoder.decode(exchange.getRequestURI().getRawPath(), StandardCharsets.UTF_8.name());
                String object = path.substring(path.indexOf("/o/") + 3);
                String expected = object.startsWith("private/") ? "narrow-token" : "broad-token";
                if (!(path.startsWith("/storage/v1/b/fixture-bucket/o/")
                        || path.startsWith("/download/storage/v1/b/fixture-bucket/o/"))
                        || !("Bearer " + expected).equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                    rejected.incrementAndGet();
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                accepted.computeIfAbsent(object, ignored -> new AtomicInteger()).incrementAndGet();
                byte[] content = object.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, content.length);
                exchange.getResponseBody().write(content);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
            StorageCredential broad = StorageCredential.create("gs://fixture-bucket/",
                    ImmutableMap.of("gcs.project-id", "fixture-project", "gcs.service.host", endpoint,
                            "gcs.oauth2.token", "broad-token"));
            StorageCredential narrow = StorageCredential.create("gs://fixture-bucket/private/",
                    ImmutableMap.of("gcs.project-id", "fixture-project", "gcs.service.host", endpoint,
                            "gcs.oauth2.token", "narrow-token"));
            StorageCredential unrelated = StorageCredential.create("gs://another-bucket/",
                    ImmutableMap.of("gcs.oauth2.token", "unrelated-token"));
            StorageCredential overridden = StorageCredential.create(narrow.prefix(), broad.config());
            for (List<StorageCredential> credentials : ImmutableList.of(ImmutableList.of(broad, narrow, unrelated),
                    ImmutableList.of(narrow, unrelated, broad), ImmutableList.of(broad, overridden, unrelated, narrow))) {
                try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
                    original.setConf(new Configuration(false));
                    // Scoped-only SDK options must select the native reader even with no global gcs.* key.
                    original.initialize(ImmutableMap.of());
                    original.setCredentials(credentials);
                    try (ResolvingFileIO restored = SerializationUtil.deserializeFromBytes(
                            SerializationUtil.serializeToBytes(original))) {
                        for (String object : ImmutableList.of("public/object", "private/object")) {
                            String location = "gs://fixture-bucket/" + object;
                            Assertions.assertEquals(GCS, restored.ioClass(location).getName());
                            try (SeekableInputStream input = restored.newInputFile(location, object.length())
                                    .newStream()) {
                                Assertions.assertEquals(object, new String(ByteStreams.toByteArray(input),
                                        StandardCharsets.UTF_8));
                            }
                        }
                    }
                }
            }
            Assertions.assertEquals(3, accepted.get("public/object").get());
            Assertions.assertEquals(3, accepted.get("private/object").get());
            Assertions.assertEquals(0, rejected.get());
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void retainsCatalogHmacWhenTheSelectedScopeHasNoSdkOptions(boolean reverse, boolean refresh) throws Exception {
        byte[] content = "catalog-hmac-content".getBytes(StandardCharsets.UTF_8);
        AtomicInteger accepted = new AtomicInteger();
        AtomicInteger rejected = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                String authorization = exchange.getRequestHeaders().getFirst("Authorization");
                if (authorization == null || !authorization.startsWith("AWS4-HMAC-SHA256 ")
                        || !authorization.contains("Credential=fixture-storage-key/")) {
                    rejected.incrementAndGet();
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                exchange.getResponseHeaders().set("ETag", "\"fixture-etag\"");
                exchange.getResponseHeaders().set("Last-Modified", "Tue, 01 Jan 2019 00:00:00 GMT");
                exchange.getResponseHeaders().set("Content-Length", String.valueOf(content.length));
                if ("HEAD".equals(exchange.getRequestMethod())) {
                    exchange.sendResponseHeaders(200, -1);
                } else {
                    accepted.incrementAndGet();
                    exchange.sendResponseHeaders(200, content.length);
                    exchange.getResponseBody().write(content);
                }
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            Map<String, String> raw = hmacProperties();
            raw.put("gs.endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
            if (refresh) {
                raw.put("gcs.oauth2.refresh-credentials-endpoint", raw.get("gs.endpoint") + "/refresh");
                raw.put("gcs.oauth2.refresh-credentials-enabled", "true");
            }
            GCSProperties storage = storage(raw);
            Configuration conf = storage.getHadoopStorageConfig();
            conf.set("fs.s3a.endpoint.region", "us-east-1");
            conf.setBoolean("fs.s3a.connection.ssl.enabled", false);
            conf.setInt("fs.s3a.retry.limit", 0);
            conf.setInt("fs.s3a.attempts.maximum", 1);
            conf.set("fs.s3a.bucket.probe", "0");
            // HadoopFileIO does not consume scoped configs; the selected scope preserves the catalog identity.
            List<StorageCredential> credentials = new ArrayList<>(ImmutableList.of(
                    StorageCredential.create("gs://routing-mixed-" + reverse + "-" + refresh + "/",
                            ImmutableMap.of("gcs.oauth2.token", "broad-token")),
                    StorageCredential.create("gs://routing-mixed-" + reverse + "-" + refresh + "/private/",
                            ImmutableMap.of("fs.gs.auth.type", "UNAUTHENTICATED"))));
            if (reverse) {
                Collections.reverse(credentials);
            }
            try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
                original.setConf(conf);
                original.initialize(options(raw, storage));
                original.setCredentials(credentials);
                try (ResolvingFileIO restored = SerializationUtil.deserializeFromBytes(
                        SerializationUtil.serializeToBytes(original))) {
                    String location = "gs://routing-mixed-" + reverse + "-" + refresh + "/private/object";
                    Assertions.assertEquals(HADOOP, restored.ioClass(location).getName());
                    try (SeekableInputStream input = restored.newInputFile(location, content.length).newStream()) {
                        Assertions.assertArrayEquals(content, ByteStreams.toByteArray(input));
                    }
                }
            }
            Assertions.assertEquals(1, accepted.get());
            Assertions.assertEquals(0, rejected.get());
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @CsvSource({"storage.example.com,443", "https://storage.example.com:8443,8443", "http://storage.example.com,80"})
    void checksGcsHostBeforeCreatingOrUpdatingCatalog(String host, int port) throws Exception {
        AtomicInteger probes = new AtomicInteger();
        SecurityChecker previous = SecurityChecker.getInstance();
        SecurityChecker.setInstanceForTest(new DummySecurityChecker() {
            @Override
            public boolean isEnabled() {
                return true;
            }

            @Override
            protected void doConnect(String endpoint, int targetPort, int timeout) {
                Assertions.assertEquals("storage.example.com", endpoint);
                Assertions.assertEquals(port, targetPort);
                probes.incrementAndGet();
                throw new SecurityException("fixture rejection");
            }
        });
        try {
            Map<String, String> properties = hmacProperties();
            properties.put("gcs.service.host", host);
            IcebergRestExternalCatalog catalog = new IcebergRestExternalCatalog(1L, "fixture", null, properties, "");
            Assertions.assertThrows(DdlException.class, catalog::checkWhenCreating);
            Assertions.assertThrows(DdlException.class, () -> catalog.validatePropertiesBeforeUpdateUnlocked(
                    ImmutableMap.of(), ImmutableMap.of("gcs.service.host", host)));
            catalog.validatePropertiesBeforeUpdateUnlocked(properties, ImmutableMap.of("unrelated", "true"));
            Assertions.assertEquals(2, probes.get());
        } finally {
            SecurityChecker.setInstanceForTest(previous);
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {" ", "\t", "\u2003"})
    void blankHmacKeysPreserveOperatorAdcWithSdkOptions(String accessKey) throws Exception {
        Map<String, String> raw = hmacProperties();
        if (accessKey == null) {
            raw.remove("gs.access_key");
            raw.remove("gs.secret_key");
        } else {
            raw.put("gs.access_key", accessKey);
            raw.put("gs.secret_key", accessKey);
        }
        raw.put("gs.credential_provider_type", "DEFAULT");
        raw.put("gcs.user-project", "fixture-billing");
        // This release obtains native ADC from the effective Hadoop configuration.
        Configuration conf = operatorAdcConfiguration();
        try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
            original.setConf(conf);
            original.initialize(raw);
            Assertions.assertEquals(GCS, original.ioClass(LOCATION).getName());
            try (ResolvingFileIO restored = SerializationUtil.deserializeFromBytes(
                    SerializationUtil.serializeToBytes(original))) {
                Assertions.assertEquals(GCS, restored.ioClass(LOCATION).getName());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"gcs.decryption-key", "gcs.user-project", "gcs.service.host"})
    void equivalentHadoopAdcPreservesSdkStorageOptionsAfterSerialization(String key) throws Exception {
        Map<String, String> raw = hmacProperties();
        raw.remove("gs.access_key");
        raw.remove("gs.secret_key");
        raw.put("gs.credential_provider_type", "DEFAULT");
        String value = key.equals("gcs.decryption-key") ? KEY
                : key.equals("gcs.service.host") ? "https://storage.googleapis.com" : "fixture-billing";
        raw.put(key, value);
        // This release obtains native ADC from the effective Hadoop configuration.
        Configuration conf = operatorAdcConfiguration();
        try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
            original.setConf(conf);
            original.initialize(raw);
            Assertions.assertEquals(GCS, original.ioClass(LOCATION).getName());
            try (ResolvingFileIO restored = SerializationUtil.deserializeFromBytes(
                    SerializationUtil.serializeToBytes(original))) {
                Assertions.assertEquals(GCS, restored.ioClass(LOCATION).getName());
                Assertions.assertEquals(value, restored.properties().get(key));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fs.gs.auth.impersonation.service.account",
            "fs.gs.auth.impersonation.service.account.for.user.fixture",
            "fs.gs.auth.impersonation.service.account.for.group.fixture",
            "google.cloud.auth.impersonation.service.account",
            "google.cloud.auth.impersonation.service.account.for.user.fixture",
            "google.cloud.auth.impersonation.service.account.for.group.fixture"})
    void hadoopAdcImpersonationCannotBeReplacedByOperatorAdc(String property) {
        Configuration conf = operatorAdcConfiguration();
        conf.set(property, "target@fixture.iam.gserviceaccount.com");
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(conf);
            io.initialize(ImmutableMap.of("gcs.decryption-key", KEY));
            Assertions.assertThrows(IllegalArgumentException.class, () -> io.ioClass(LOCATION));
        }
    }

    @Test
    void replacingTheHadoopConfigurationRechecksAdcEquivalence() {
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(operatorAdcConfiguration());
            io.initialize(ImmutableMap.of("gcs.decryption-key", KEY));
            Assertions.assertEquals(GCS, io.ioClass(LOCATION).getName());
            Configuration custom = operatorAdcConfiguration();
            custom.set("fs.gs.impl", "example.CustomFileSystem");
            io.setConf(custom);
            Assertions.assertThrows(IllegalArgumentException.class, () -> io.ioClass(LOCATION));
            Configuration impersonated = operatorAdcConfiguration();
            impersonated.set("google.cloud.auth.impersonation.service.account.for.user.fixture", "target");
            io.setConf(impersonated);
            Assertions.assertThrows(IllegalArgumentException.class, () -> io.ioClass(LOCATION));
            io.setConf(operatorAdcConfiguration());
            Assertions.assertEquals(GCS, io.ioClass(LOCATION).getName());
        }
    }

    @Test
    void explicitlyClearedImpersonationKeepsOperatorAdc() {
        Configuration conf = operatorAdcConfiguration();
        conf.set("google.cloud.auth.impersonation.service.account", "target");
        conf.set("fs.gs.auth.impersonation.service.account", "");
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(conf);
            io.initialize(ImmutableMap.of("gcs.decryption-key", KEY));
            Assertions.assertEquals(GCS, io.ioClass(LOCATION).getName());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"fs.gs.token.server.url", "google.cloud.token.server.url"})
    void hadoopTokenServerOverridesCannotBeReplacedBySdkAdc(String property) {
        for (String value : ImmutableList.of("", "https://auth.example.com/token")) {
            Configuration conf = operatorAdcConfiguration();
            conf.set(property, value);
            try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
                io.setConf(conf);
                io.initialize(ImmutableMap.of("gcs.decryption-key", KEY));
                Assertions.assertThrows(IllegalArgumentException.class, () -> io.ioClass(LOCATION));
            }
        }
    }

    @Test
    void hadoopDelegationTokensCannotBeReplacedBySdkAdc() {
        Configuration conf = operatorAdcConfiguration();
        conf.set("fs.gs.delegation.token.binding", "example.TokenBinding");
        try (NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO()) {
            io.setConf(conf);
            io.initialize(ImmutableMap.of("gcs.decryption-key", KEY));
            Assertions.assertThrows(IllegalArgumentException.class, () -> io.ioClass(LOCATION));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void refreshControlsDoNotReplaceHmacOutsideTheOAuthScope(boolean refreshEnabled) throws Exception {
        try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
            Configuration conf = new Configuration(false);
            conf.set("fs.gs.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
            original.setConf(conf);
            original.initialize(ImmutableMap.of("gs.access_key", "fixture-key",
                    "gcs.oauth2.refresh-credentials-endpoint", "https://catalog.example.com/refresh",
                    "gcs.oauth2.refresh-credentials-enabled", Boolean.toString(refreshEnabled)));
            original.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/private/",
                    ImmutableMap.of("gcs.oauth2.token", "fixture-token"))));
            try (ResolvingFileIO io = SerializationUtil.deserializeFromBytes(
                    SerializationUtil.serializeToBytes(original))) {
                Assertions.assertEquals(GCS, io.ioClass("gs://fixture-bucket/private/object").getName());
                Assertions.assertEquals(HADOOP, io.ioClass("gs://fixture-bucket/public/object").getName());
            }
        }
    }

    private static Configuration operatorAdcConfiguration() {
        Configuration conf = new Configuration(false);
        conf.set("fs.gs.impl", "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem");
        conf.set("fs.gs.auth.type", "APPLICATION_DEFAULT");
        return conf;
    }

    @Test
    void readsCsekMetadataWithBillingAndVendedStorageAuthentication() throws Exception {
        Schema schema = new Schema(Types.NestedField.required(1, "value", Types.StringType.get()));
        TableMetadata metadata = TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(),
                SortOrder.unsorted(), "gs://fixture-bucket/table", ImmutableMap.of());
        byte[] content = TableMetadataParser.toJson(metadata).getBytes(StandardCharsets.UTF_8);
        String hash = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-256").digest(new byte[32]));
        AtomicInteger accepted = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try {
                String query = exchange.getRequestURI().getRawQuery();
                boolean billing = (query != null && query.contains("userProject=fixture-billing"))
                        || "fixture-billing".equals(exchange.getRequestHeaders().getFirst("X-Goog-User-Project"));
                boolean authorized = "Bearer fixture-storage-token".equals(
                        exchange.getRequestHeaders().getFirst("Authorization"));
                boolean key = KEY.equals(exchange.getRequestHeaders().getFirst("X-Goog-Encryption-Key"))
                        && hash.equals(exchange.getRequestHeaders().getFirst("X-Goog-Encryption-Key-Sha256"))
                        && "AES256".equals(exchange.getRequestHeaders().getFirst("X-Goog-Encryption-Algorithm"));
                if (!billing || !authorized || !key) {
                    exchange.sendResponseHeaders(403, -1);
                    return;
                }
                accepted.incrementAndGet();
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, content.length);
                exchange.getResponseBody().write(content);
            } finally {
                exchange.close();
            }
        });
        server.start();
        try {
            Map<String, String> properties = ImmutableMap.of("gcs.project-id", "fixture-project",
                    "gcs.service.host", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "gcs.decryption-key", KEY, "gcs.user-project", "fixture-billing");
            try (NativeGcsResolvingFileIO original = new NativeGcsResolvingFileIO()) {
                original.setConf(new Configuration(false));
                original.initialize(properties);
                original.setCredentials(ImmutableList.of(StorageCredential.create("gs://fixture-bucket/",
                        ImmutableMap.of("gcs.oauth2.token", "fixture-storage-token"))));
                try (ResolvingFileIO io = SerializationUtil.deserializeFromBytes(
                        SerializationUtil.serializeToBytes(original))) {
                    Assertions.assertEquals(GCS, io.ioClass(LOCATION).getName());
                    TableMetadata actual = TableMetadataParser.read(io.newInputFile(LOCATION, content.length));
                    Assertions.assertEquals("value", actual.schema().findField(1).name());
                    Assertions.assertEquals("gs://fixture-bucket/table", actual.location());
                    Assertions.assertTrue(accepted.get() > 0);
                }
            }
        } finally {
            server.stop(0);
        }
    }

    private static Map<String, String> hmacProperties() {
        // The release storage factory needs explicit GCS selection when no endpoint is supplied.
        return new HashMap<>(ImmutableMap.of("iceberg.catalog.type", "rest", "iceberg.rest.uri", "https://catalog.example.com",
                "warehouse", "gs://fixture-bucket/warehouse", "provider", "GCP",
                "gs.access_key", "fixture-storage-key", "gs.secret_key", "fixture-storage-secret",
                "use_path_style", "true", "iceberg.rest.vended-credentials-enabled", "false",
                "fs.gcs.support", "true"));
    }

    private static GCSProperties storage(Map<String, String> raw) {
        return (GCSProperties) StorageProperties.createPrimary(raw);
    }

    private static AbstractIcebergProperties properties(Map<String, String> raw) {
        if ("rest".equals(raw.get("iceberg.catalog.type"))) {
            IcebergRestProperties properties = new IcebergRestProperties(raw);
            properties.initNormalizeAndCheckProps();
            return properties;
        }
        return new AbstractIcebergProperties(raw) {
            @Override
            public String getIcebergCatalogType() {
                return raw.get("iceberg.catalog.type");
            }

            @Override
            protected org.apache.iceberg.catalog.Catalog initCatalog(String name,
                    Map<String, String> options, List<StorageProperties> storage) {
                throw new UnsupportedOperationException("routing fixture does not initialize a catalog");
            }
        };
    }

    private static Map<String, String> options(Map<String, String> raw, GCSProperties storage) {
        IcebergRestProperties properties = (IcebergRestProperties) properties(raw);
        Map<String, String> options = new HashMap<>(raw);
        options.putAll(properties.getIcebergRestCatalogProperties());
        properties.toFileIOProperties(ImmutableList.of(storage), options, storage.getHadoopStorageConfig());
        return options;
    }
}
