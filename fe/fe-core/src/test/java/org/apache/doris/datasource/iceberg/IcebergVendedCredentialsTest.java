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

package org.apache.doris.datasource.iceberg;

import org.apache.doris.common.DdlException;
import org.apache.doris.datasource.credentials.CredentialUtils;
import org.apache.doris.datasource.credentials.VendedCredentialsFactory;
import org.apache.doris.datasource.property.metastore.IcebergRestProperties;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.credentials.Credential;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadTableResponseParser;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.SerializationUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;

class IcebergVendedCredentialsTest {
    private static final String LOCATION = "s3://bucket/table";
    private static final String TABLE = "/v1/namespaces/db/tables/events";
    private static final String TOKEN = "s3.session-token";
    private static final String AGE = "iceberg.rest.vended-credentials-max-age-seconds";
    private final IcebergVendedCredentials manager =
            new IcebergVendedCredentials(Duration.ofMinutes(15), System::currentTimeMillis);
    private final AtomicLong clock = new AtomicLong(System.currentTimeMillis());
    private final Map<String, String> properties = new HashMap<>(ImmutableMap.of("iceberg.catalog.type", "rest",
            "rest.auth.type", "none", "iceberg.rest.vended-credentials-enabled", "true"));
    private final AtomicInteger loads = new AtomicInteger();
    private final AtomicInteger refreshes = new AtomicInteger();
    private final AtomicInteger notModified = new AtomicInteger();
    private final AtomicReference<String> signedToken = new AtomicReference<>();

    private String location = LOCATION;
    private boolean explicitEndpoint;
    private boolean configOnly;
    private String scopeSuffix = "/";
    private IcebergRestProperties rest;
    private volatile boolean rejectRefresh;
    private boolean tableAuth;
    private final Map<String, String> tableProperties = new HashMap<>();
    private final Map<String, String> options = new HashMap<>();
    private final Map<String, String> initial = new HashMap<>(credentials("initial", 1));
    private final Map<String, String> replacement = new HashMap<>(credentials("renewed", Long.MAX_VALUE));

    @ParameterizedTest
    @CsvSource({"s3,true", "s3,false", "s3a,true", "s3n,false"})
    void planAndSignedRequestShareOneRefresh(String scheme, boolean planFirst) throws Exception {
        location = scheme + "://bucket/table";
        withTable((catalog, table) -> {
            Assertions.assertEquals(0, refreshes.get());
            if (planFirst) {
                assertPlan(table);
            }
            assertSignedRead(table.io());
            assertPlan(table);
            Assertions.assertEquals(1, loads.get());
            assertDetachedRead(table);
            Table reloaded = catalog.loadTable(TableIdentifier.of("db", "events"));
            try {
                Assertions.assertEquals(1, notModified.get());
                assertPlan(reloaded);
                Assertions.assertEquals(1, refreshes.get());
            } finally {
                reloaded.io().close();
            }
        });
    }

    @Test
    void renewedSessionWinsOverEarlierAliases() throws Exception {
        options.put("s3.access_key", "id-initial");
        options.put("s3.secret_key", "key-initial");
        withTable((catalog, table) -> {
            assertSignedRead(table.io());
            assertPlan(table);
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void detachedReadUsesSnapshotWithoutExpiryOrSecondRefresh(boolean configOnly) throws Exception {
        this.configOnly = configOnly;
        explicitEndpoint = true;
        initial.remove("s3.session-token-expires-at-ms");
        replacement.remove("s3.session-token-expires-at-ms");
        withTable((catalog, table) -> {
            clock.addAndGet(Duration.ofMinutes(15).toMillis());
            assertSignedRead(table.io());
            assertDetachedRead(table);
        });
    }

    @Test
    void manifestTasksReuseTheTemplateUntilRotationAndCloseItWithTheTable() throws Exception {
        S3FileIO original = new S3FileIO();
        original.initialize(initial);
        AtomicReference<Map<String, String>> current = new AtomicReference<>(initial);
        Method replace = VendedS3FileIO.class.getDeclaredMethod("writeReplace");
        replace.setAccessible(true);
        Field closed = S3FileIO.class.getDeclaredField("isResourceClosed");
        closed.setAccessible(true);
        FileIO first;
        FileIO second;
        try (FileIO io = new VendedS3FileIO(original, LOCATION, initial, current::get)) {
            first = (FileIO) replace.invoke(io);
            Assertions.assertSame(first, replace.invoke(io));
            current.set(replacement);
            second = (FileIO) replace.invoke(io);
            Assertions.assertNotSame(first, second);
        }
        Assertions.assertTrue(((AtomicBoolean) closed.get(first)).get());
        Assertions.assertTrue(((AtomicBoolean) closed.get(second)).get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void externalPathsKeepTheOriginalConfigSession(boolean configOnly) throws Exception {
        this.configOnly = configOnly;
        if (!configOnly) {
            // The SDK matches raw prefixes. A sibling directory must still use the root session.
            scopeSuffix = "";
            options.putAll(credentials("root", Long.MAX_VALUE));
        }
        String expected = configOnly ? "initial" : "root";
        options.put("s3.access_key", "stale-id");
        options.put("s3.secret_key", "stale-key");
        options.put("s3.session_token", "stale-token");
        tableProperties.put("write.data.path", "s3://bucket/data/events");
        tableProperties.put("write.metadata.path", "s3://bucket/manifests/events");
        initial.put("s3.session-token-expires-at-ms", Long.toString(clock.get() + 120000));
        withTable((catalog, table) -> {
            assertSignedRead(table.io());
            Map<String, String> plan = scanProperties(table);
            Assertions.assertEquals("id-" + expected, plan.get("AWS_ACCESS_KEY"));
            Assertions.assertEquals("key-" + expected, plan.get("AWS_SECRET_KEY"));
            Assertions.assertEquals(expected, plan.get("AWS_TOKEN"));
            byte[] serialized = SerializationUtil.serializeToBytes(table.io());
            try (FileIO snapshot = SerializationUtil.deserializeFromBytes(serialized)) {
                assertSignedRead(snapshot);
                for (String path : ImmutableList.of("s3://bucket/manifests/events/a.avro",
                        "s3://bucket/table-other/a.avro")) {
                    for (FileIO io : ImmutableList.of(table.io(), snapshot)) {
                        signedToken.set(null);
                        Assertions.assertTrue(io.newInputFile(path).exists());
                        Assertions.assertEquals(expected, signedToken.get());
                    }
                }
            }
        });
    }

    @Test
    void unauthorizedRefreshRetiresOnlyTheRejectedTableSession() throws Exception {
        tableAuth = true;
        properties.put("rest.auth.type", "oauth2");
        properties.put("iceberg.rest.security.type", "oauth2");
        properties.put("iceberg.rest.oauth2.credential", "example:sample");
        properties.put("iceberg.rest.oauth2.token-refresh-enabled", "false");
        initial.put("s3.session-token-expires-at-ms", Long.toString(clock.get() + 120000));
        withTable((catalog, table) -> {
            Assertions.assertThrows(NotAuthorizedException.class,
                    () -> IcebergVendedCredentialsProvider.getInstance().extractRawVendedCredentials(table));
            TableIdentifier id = TableIdentifier.of("db", "events");
            Table next = catalog.loadTable(id);
            try {
                Assertions.assertEquals(0, notModified.get());
                assertPlan(next);
                // A late failure from the first query must leave the replacement response cached.
                Assertions.assertThrows(NotAuthorizedException.class,
                        () -> IcebergVendedCredentialsProvider.getInstance().extractRawVendedCredentials(table));
                Table again = catalog.loadTable(id);
                try {
                    Assertions.assertEquals(1, notModified.get());
                    assertPlan(again);
                } finally {
                    again.io().close();
                }
            } finally {
                next.io().close();
            }
        });
    }

    @Test
    void notModifiedDoesNotExtendMaxAgeWithoutExpiry() throws Exception {
        properties.put(AGE, "60");
        initial.remove("s3.session-token-expires-at-ms");
        replacement.remove("s3.session-token-expires-at-ms");
        withTable((catalog, table) -> {
            clock.addAndGet(59000);
            Table next = catalog.loadTable(TableIdentifier.of("db", "events"));
            try {
                Assertions.assertEquals(1, notModified.get());
                Assertions.assertEquals("initial", scanProperties(next).get("AWS_TOKEN"));
                Assertions.assertEquals(0, refreshes.get());
                clock.addAndGet(1000);
                assertPlan(next);
                Assertions.assertEquals(1, refreshes.get());
            } finally {
                next.io().close();
            }
        });
    }

    @Test
    void validatesMaxAgeOnCreateAndAlter() throws Exception {
        properties.put("type", "iceberg");
        properties.put("iceberg.rest.uri", "http://127.0.0.1:8181");
        properties.put(AGE, "60");
        IcebergRestExternalCatalog catalog = new IcebergRestExternalCatalog(1L, "fixture", null, properties, "");
        catalog.checkProperties();
        Assertions.assertTrue(catalog.isVendedCredentialsEnabled());
        for (String invalid : ImmutableList.of("0", "-1", "invalid", "2147483648")) {
            Map<String, String> changed = new HashMap<>(properties);
            changed.put(AGE, invalid);
            IcebergRestExternalCatalog other = new IcebergRestExternalCatalog(2L, "other", null, changed, "");
            DdlException error = Assertions.assertThrows(DdlException.class, other::checkProperties);
            Assertions.assertEquals(AGE + " must be positive", error.getDetailMessage());
            Assertions.assertThrows(DdlException.class,
                    () -> catalog.validatePropertiesBeforeUpdate(properties, ImmutableMap.of(AGE, invalid)));
        }
        Assertions.assertTrue(catalog.validatePropertiesBeforeUpdate(properties, ImmutableMap.of(AGE, "300")));
    }

    @Test
    void disabledVendingPreservesInactiveLegacyProperty() throws Exception {
        properties.put("iceberg.rest.vended-credentials-enabled", "false");
        properties.put(AGE, "default");
        withTable((catalog, table) -> Assertions.assertFalse(table.io() instanceof VendedS3FileIO));
    }

    @Test
    void failedRefreshCannotFallBackToCatalogCredentials() throws Exception {
        rejectRefresh = true;
        withTable((catalog, table) -> {
            IllegalStateException failure = Assertions.assertThrows(IllegalStateException.class,
                    () -> scanProperties(table));
            Assertions.assertInstanceOf(BadRequestException.class, failure.getCause());
            Assertions.assertEquals(1, refreshes.get());
            rejectRefresh = false;
            assertPlan(table);
        });
    }

    private void assertSignedRead(FileIO io) {
        signedToken.set(null);
        Assertions.assertTrue(io.newInputFile(location + "/metadata/a.avro").exists());
        Assertions.assertEquals("renewed", signedToken.get());
        Assertions.assertEquals(1, refreshes.get());
    }

    private void assertDetachedRead(Table table) {
        try (FileIO snapshot = SerializationUtil.deserializeFromBytes(SerializationUtil.serializeToBytes(table.io()))) {
            Assertions.assertFalse(snapshot instanceof VendedS3FileIO);
            Map<String, String> session = ((SupportsStorageCredentials) snapshot).credentials().get(0).config();
            Assertions.assertFalse(session.containsKey("s3.session-token-expires-at-ms"));
            Assertions.assertEquals("renewed", session.get(TOKEN));
            assertSignedRead(snapshot);
        }
    }

    private void withTable(BiConsumer<Catalog, Table> check) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String uri = "http://127.0.0.1:" + server.getAddress().getPort();
        options.put("s3.endpoint", uri);
        options.put("s3.path-style-access", "true");
        options.put("client.region", "us-east-1");
        if (explicitEndpoint) {
            options.put("client.refresh-credentials-endpoint", uri + TABLE + "/credentials");
        }
        server.createContext("/", this::respond);
        server.start();
        properties.put("iceberg.rest.uri", uri);
        if (tableAuth) {
            properties.put("iceberg.rest.oauth2.server-uri", uri + "/oauth");
        }
        rest = new IcebergRestProperties(properties) {
            @Override
            protected LongSupplier credentialClock() {
                return clock::get;
            }
        };
        try {
            rest.initNormalizeAndCheckProps();
            try (RESTCatalog catalog = (RESTCatalog) rest.initCatalog("fixture", new HashMap<>(), ImmutableList.of())) {
                Table table = catalog.loadTable(TableIdentifier.of("db", "events"));
                try {
                    check.accept(catalog, table);
                } finally {
                    table.io().close();
                }
            }
        } finally {
            server.stop(0);
        }
    }

    private TableMetadata metadata() {
        return TableMetadata.newTableMetadata(
                new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned(), SortOrder.unsorted(), location, tableProperties);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void coveringParentRequiresImplicitScope(boolean declared) {
        S3FileIO io = new S3FileIO();
        io.initialize(declared ? ImmutableMap.of() : initial);
        if (declared) {
            io.setCredentials(ImmutableList.of(StorageCredential.create(LOCATION, initial)));
        }
        ImmutableCredential parent = ImmutableCredential.builder().prefix("s3://bucket/").config(replacement).build();
        AtomicReference<ImmutableCredential> response = new AtomicReference<>(parent.withPrefix(LOCATION + "-other"));
        try (FileIO managed = manager.wrap(io, ImmutableMap.of(), metadata(), "path", true,
                () -> ImmutableList.of(response.get()))) {
            VendedS3FileIO vended = Assertions.assertInstanceOf(VendedS3FileIO.class, managed);
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            response.set(parent);
            if (declared) {
                Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            } else {
                Assertions.assertEquals("renewed", vended.currentProperties().get(TOKEN));
            }
        }
    }

    @Test
    void independentLoadsOfTheSameLocationNeverShareSessions() {
        for (String name : ImmutableList.of("first", "second")) {
            S3FileIO original = new S3FileIO();
            original.initialize(credentials(name, Long.MAX_VALUE));
            try (FileIO managed = manager.wrap(original, ImmutableMap.of(), metadata(), "path", true,
                    Assertions::fail)) {
                VendedS3FileIO vended = Assertions.assertInstanceOf(VendedS3FileIO.class, managed);
                Assertions.assertEquals(name, vended.currentProperties().get(TOKEN));
            }
        }
    }

    @Test
    void rejectInvalidRotationAndNeverMixSessions() {
        AtomicReference<List<Credential>> response = new AtomicReference<>(ImmutableList.of());
        Map<String, String> options = new HashMap<>(credentials("initial", 1));
        options.put("client.refresh-credentials-endpoint", "v1/table/credentials");
        options.put("s3.endpoint", "https://example.com");
        S3FileIO io = new S3FileIO();
        io.initialize(options);
        try (FileIO managed = manager.wrap(io, ImmutableMap.of(), metadata(), "v1/table/credentials",
                false, response::get)) {
            VendedS3FileIO vended = Assertions.assertInstanceOf(VendedS3FileIO.class, managed);
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            ImmutableCredential valid = ImmutableCredential.builder().prefix(LOCATION)
                    .config(credentials("next", Long.MAX_VALUE)).build();
            response.set(ImmutableList.of(valid.withPrefix(LOCATION + "2")));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            response.set(ImmutableList.of(valid, valid));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            response.set(ImmutableList.of(valid.withConfig(ImmutableMap.of(TOKEN, "partial"))));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            response.set(ImmutableList.of(valid.withConfig(credentials("stale", 1))));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            Map<String, String> next = new HashMap<>(valid.config());
            next.remove("s3.session-token-expires-at-ms");
            next.put("s3.endpoint", "https://other.example.com");
            response.set(ImmutableList.of(valid.withConfig(next)));
            Map<String, String> properties = vended.currentProperties();
            Assertions.assertEquals("next", properties.get(TOKEN));
            Assertions.assertFalse(properties.containsKey("s3.session-token-expires-at-ms"));
            Assertions.assertEquals("https://example.com", properties.get("s3.endpoint"));
        }
    }

    @Test
    void catalogSessionInheritedByTableIsNotVended() {
        Map<String, String> catalog = credentials("catalog", 1);
        try (S3FileIO io = new S3FileIO()) {
            io.initialize(catalog);
            Assertions.assertSame(io, manager.wrap(io, catalog, metadata(), "path", true, Assertions::fail));
        }
    }

    @Test
    void leaveUnsupportedScopesAndExplicitOverridesAlone() {
        StorageCredential scope = StorageCredential.create(LOCATION, credentials("initial", 1));
        try (S3FileIO io = new S3FileIO()) {
            io.initialize(ImmutableMap.of());
            io.setCredentials(ImmutableList.of(scope));
            Assertions.assertSame(io, manager.wrap(io, ImmutableMap.of(), metadata(), "path", false, Assertions::fail));
            io.setCredentials(ImmutableList.of(scope, scope));
            Assertions.assertSame(io, manager.wrap(io, ImmutableMap.of(), metadata(), "path", true, Assertions::fail));
            io.setCredentials(ImmutableList.of(StorageCredential.create(LOCATION + "2", scope.config())));
            Assertions.assertSame(io, manager.wrap(io, ImmutableMap.of(), metadata(), "path", true, Assertions::fail));
        }
        for (Map<String, String> overrides : ImmutableList.of(
                ImmutableMap.of("client.refresh-credentials-enabled", "false"),
                ImmutableMap.of("client.refresh-credentials-endpoint", "https://other.example.com/credentials"),
                ImmutableMap.of("rest.remote-signing.config", "{}"),
                ImmutableMap.of("s3.remote-signing-enabled", "true"))) {
            try (S3FileIO io = new S3FileIO()) {
                io.initialize(overrides);
                io.setCredentials(ImmutableList.of(scope));
                Assertions.assertSame(io,
                        manager.wrap(io, ImmutableMap.of(), metadata(), "path", true, Assertions::fail));
            }
        }
    }

    private Map<String, String> scanProperties(Table table) {
        return CredentialUtils.getBackendPropertiesFromStorageMap(
                VendedCredentialsFactory.getStoragePropertiesMapWithVendedCredentials(rest, ImmutableMap.of(), table));
    }

    private void assertPlan(Table table) {
        Map<String, String> plan = scanProperties(table);
        Assertions.assertEquals("id-renewed", plan.get("AWS_ACCESS_KEY"));
        Assertions.assertEquals("key-renewed", plan.get("AWS_SECRET_KEY"));
        Assertions.assertEquals("renewed", plan.get("AWS_TOKEN"));
    }

    private static Map<String, String> credentials(String token, long expiry) {
        return ImmutableMap.of("s3.access-key-id", "id-" + token, "s3.secret-access-key", "key-" + token,
                TOKEN, token, "s3.session-token-expires-at-ms", Long.toString(expiry));
    }

    private void respond(HttpExchange exchange) throws IOException {
        try {
            String body;
            switch (exchange.getRequestURI().getPath()) {
                case "/oauth":
                    body = JsonUtil.mapper().writeValueAsString(ImmutableMap.of("access_token", "catalog-session",
                            "token_type", "Bearer", "expires_in", 3600));
                    break;
                case "/v1/config":
                    body = "{\"defaults\":{},\"overrides\":{},\"endpoints\":["
                            + "\"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}\","
                            + "\"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials\"]}";
                    break;
                case TABLE:
                    loads.incrementAndGet();
                    // Iceberg 1.11 looks up the exact spelling. Headers.set normalizes it to "Etag".
                    exchange.getResponseHeaders().putAll(ImmutableMap.of("ETag", ImmutableList.of("\"stable\"")));
                    if ("\"stable\"".equals(exchange.getRequestHeaders().getFirst("If-None-Match"))) {
                        notModified.incrementAndGet();
                        exchange.sendResponseHeaders(304, -1);
                        return;
                    }
                    if (tableAuth) {
                        options.put("token", loads.get() == 1 ? "first-session" : "next-session");
                    }
                    LoadTableResponse.Builder response = LoadTableResponse.builder()
                            .withTableMetadata(metadata()).addAllConfig(options);
                    if (configOnly) {
                        response.addAllConfig(initial);
                    } else {
                        response.addCredential(ImmutableCredential.builder().prefix(location + scopeSuffix)
                                .config(initial).build());
                    }
                    body = LoadTableResponseParser.toJson(response.build());
                    break;
                case TABLE + "/credentials":
                    refreshes.incrementAndGet();
                    if (tableAuth && !"Bearer next-session".equals(
                            exchange.getRequestHeaders().getFirst("Authorization"))) {
                        exchange.sendResponseHeaders(401, -1);
                        return;
                    }
                    if (rejectRefresh) {
                        exchange.sendResponseHeaders(400, -1);
                        return;
                    }
                    body = JsonUtil.mapper().writeValueAsString(ImmutableMap.of("storage-credentials",
                            ImmutableList.of(ImmutableMap.of("prefix", location + "/", "config", replacement))));
                    break;
                case "/bucket/table-other/a.avro":
                case "/bucket/manifests/events/a.avro":
                case "/bucket/table/metadata/a.avro":
                    signedToken.set(exchange.getRequestHeaders().getFirst("x-amz-security-token"));
                    exchange.sendResponseHeaders(200, -1);
                    return;
                default:
                    exchange.sendResponseHeaders(404, -1);
                    return;
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
        } finally {
            exchange.close();
        }
    }
}
