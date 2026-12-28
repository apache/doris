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

import org.apache.doris.filesystem.s3.S3FileSystemProperties;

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
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

class IcebergVendedCredentialsTest {
    private static final String LOCATION = "s3://bucket/table";
    private static final String TABLE = "/v1/namespaces/db/tables/events";
    private static final String TOKEN = "s3.session-token";
    private static final String AGE = "iceberg.rest.vended-credentials-max-age-seconds";
    private final AtomicLong clock = new AtomicLong(System.currentTimeMillis());
    private final Map<String, String> properties = new HashMap<>(Map.of("iceberg.catalog.type", "rest",
            "rest.auth.type", "none", "iceberg.rest.vended-credentials-enabled", "true"));
    private final AtomicInteger loads = new AtomicInteger();
    private final AtomicInteger refreshes = new AtomicInteger();
    private final AtomicInteger notModified = new AtomicInteger();
    private final AtomicReference<String> signedToken = new AtomicReference<>();

    private String location = LOCATION;
    private boolean explicitEndpoint;
    private boolean configOnly;
    private boolean rejectRefresh;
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
                IcebergConnector.cachedTableCleanup(reloaded, "rest").run();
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
        var closed = S3FileIO.class.getDeclaredField("isResourceClosed");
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

    @Test
    void externalPathsKeepTheOriginalConfigSession() throws Exception {
        configOnly = true;
        options.put("s3.access_key", "stale-id");
        options.put("s3.secret_key", "stale-key");
        options.put("s3.session_token", "stale-token");
        tableProperties.put("write.data.path", "s3://bucket/data/events");
        tableProperties.put("write.metadata.path", "s3://bucket/manifests/events");
        initial.put("s3.session-token-expires-at-ms", Long.toString(clock.get() + 120000));
        withTable((catalog, table) -> {
            assertSignedRead(table.io());
            Map<String, String> plan = scanProperties(table, new IcebergTableHandle("db", "events"), "initial");
            Assertions.assertEquals("id-initial", plan.get("location.AWS_ACCESS_KEY"));
            Assertions.assertEquals("key-initial", plan.get("location.AWS_SECRET_KEY"));
            Assertions.assertEquals("initial", plan.get("location.AWS_TOKEN"));
            byte[] serialized = SerializationUtil.serializeToBytes(table.io());
            try (FileIO snapshot = SerializationUtil.deserializeFromBytes(serialized)) {
                assertSignedRead(snapshot);
                for (String path : List.of("s3://bucket/manifests/events/a.avro", "s3://bucket/table-other/a.avro")) {
                    for (FileIO io : List.of(table.io(), snapshot)) {
                        signedToken.set(null);
                        Assertions.assertTrue(io.newInputFile(path).exists());
                        Assertions.assertEquals("initial", signedToken.get());
                    }
                }
            }
        });
    }

    @Test
    void laterDataAndDeleteRequestsRefreshWithoutMutatingIssuedScanProperties() throws Exception {
        properties.put(AGE, "60");
        initial.remove("s3.session-token-expires-at-ms");
        replacement.remove("s3.session-token-expires-at-ms");
        withTable((catalog, table) -> {
            Assertions.assertTrue(table.io().newInputFile(location + "/metadata/a.avro").exists());
            Assertions.assertEquals("initial", signedToken.get());
            IcebergTableHandle handle = new IcebergTableHandle("db", "events");
            Map<String, String> first = scanProperties(table, handle, "initial");
            clock.addAndGet(60001);
            for (String path : List.of("/data/rows.parquet", "/data/deletes.parquet")) {
                signedToken.set(null);
                Assertions.assertTrue(table.io().newInputFile(location + path).exists());
                Assertions.assertEquals("renewed", signedToken.get());
            }
            assertPlan(table);
            Assertions.assertEquals(1, refreshes.get());
            // A later batch must not rewrite a range already sent to a reader.
            Assertions.assertEquals("initial", first.get("location.AWS_TOKEN"));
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
                    () -> IcebergScanPlanProvider.extractVendedToken(table, true));
            TableIdentifier id = TableIdentifier.of("db", "events");
            Table next = catalog.loadTable(id);
            try {
                Assertions.assertEquals(0, notModified.get());
                assertPlan(next);
                // A late failure from the first query must leave the replacement response cached.
                Assertions.assertThrows(NotAuthorizedException.class,
                        () -> IcebergScanPlanProvider.extractVendedToken(table, true));
                Table again = catalog.loadTable(id);
                try {
                    Assertions.assertEquals(1, notModified.get());
                    assertPlan(again);
                } finally {
                    IcebergConnector.cachedTableCleanup(again, "rest").run();
                }
            } finally {
                IcebergConnector.cachedTableCleanup(next, "rest").run();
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
                Assertions.assertEquals("initial", IcebergScanPlanProvider.extractVendedToken(next, true).get(TOKEN));
                Assertions.assertEquals(0, refreshes.get());
                clock.addAndGet(1000);
                assertPlan(next);
                Assertions.assertEquals(1, refreshes.get());
            } finally {
                IcebergConnector.cachedTableCleanup(next, "rest").run();
            }
        });
    }

    @Test
    void inactiveLegacyRestAgeAllowsRebuildButFailsNewDdl() throws Exception {
        properties.put("iceberg.rest.vended-credentials-enabled", "false");
        properties.put(AGE, "default");
        withTable((catalog, table) -> {
            Assertions.assertFalse(IcebergScanPlanProvider.restVendedCredentialsEnabled(properties));
            IcebergConnectorProvider provider = new IcebergConnectorProvider();
            Assertions.assertThrows(IllegalArgumentException.class, () -> provider.validateProperties(properties));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> provider.validatePropertiesForUpdate(properties, Map.of(AGE, "invalid")));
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

    @Test
    void skipRefreshOnlyForStorageFreePlans() throws Exception {
        rejectRefresh = true;
        withTable((catalog, table) -> {
            IcebergTableHandle handle = new IcebergTableHandle("db", "events");
            scanProperties(table, IcebergTableHandle.forSystemTable("db", "events", "labels", -1, null, -1));
            scanProperties(table, handle.withSnapshot(-1, null, -1));
            Assertions.assertEquals(0, refreshes.get());
            Assertions.assertThrows(BadRequestException.class, () -> scanProperties(table, handle));
            Assertions.assertEquals(1, refreshes.get());
        });
    }

    @Test
    void inactiveRestPropertyCannotBreakHadoopRebuild() throws IOException {
        IcebergConnectorProvider provider = new IcebergConnectorProvider();
        Map<String, String> current = new HashMap<>(Map.of("iceberg.catalog.type", "hadoop",
                "warehouse", "file:///warehouse"));
        Map<String, String> update = Map.of(AGE, "default");
        provider.validatePropertiesForUpdate(current, update);
        current.putAll(update);
        try (IcebergConnector connector = new IcebergConnector(current, new RecordingConnectorContext())) {
            Assertions.assertFalse(connector.isUserSessionEnabled());
        }
    }

    @Test
    void rebuiltSessionHonorsLastAcceptedAgeWithoutExpiry() throws Exception {
        IcebergConnectorProvider provider = new IcebergConnectorProvider();
        initial.remove("s3.session-token-expires-at-ms");
        replacement.remove("s3.session-token-expires-at-ms");
        properties.put(AGE, "60");
        provider.validateProperties(properties);
        assertRefreshAge(60);
        Map<String, String> update = Map.of(AGE, "300");
        provider.validatePropertiesForUpdate(properties, update);
        properties.putAll(update);
        assertRefreshAge(300);
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> provider.validatePropertiesForUpdate(properties, Map.of(AGE, "-1")));
        assertRefreshAge(300);
    }

    private void assertRefreshAge(int seconds) throws Exception {
        withTable((catalog, table) -> {
            int before = refreshes.get();
            for (String expected : List.of("initial", "renewed")) {
                clock.addAndGet(seconds * 1000L - 1);
                Assertions.assertEquals(expected, IcebergScanPlanProvider.extractVendedToken(table, true).get(TOKEN));
                Assertions.assertEquals(before, refreshes.get());
                clock.incrementAndGet();
                assertPlan(table);
                before++;
                Assertions.assertEquals(before, refreshes.get());
            }
        });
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
        try (IcebergConnector connector = new IcebergConnector(Map.copyOf(properties),
                new RecordingConnectorContext(), clock::get)) {
            Method get = IcebergConnector.class.getDeclaredMethod("getOrCreateCatalog");
            get.setAccessible(true);
            Catalog catalog = (Catalog) get.invoke(connector);
            Table table = catalog.loadTable(TableIdentifier.of("db", "events"));
            try {
                check.accept(catalog, table);
            } finally {
                IcebergConnector.cachedTableCleanup(table, "rest").run();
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
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15), System::currentTimeMillis);
        S3FileIO io = new S3FileIO();
        io.initialize(declared ? Map.of() : initial);
        if (declared) {
            io.setCredentials(List.of(StorageCredential.create(LOCATION, initial)));
        }
        var parent = ImmutableCredential.builder().prefix("s3://bucket/").config(replacement).build();
        var response = new AtomicReference<>(parent.withPrefix(LOCATION + "-other"));
        try (FileIO managed = manager.wrap(io, Map.of(), metadata(), "path", true,
                () -> List.of(response.get()))) {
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
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15), System::currentTimeMillis);
        for (String name : List.of("first", "second")) {
            S3FileIO original = new S3FileIO();
            original.initialize(credentials(name, Long.MAX_VALUE));
            try (FileIO managed = manager.wrap(original, Map.of(), metadata(), "path", true, Assertions::fail)) {
                VendedS3FileIO vended = Assertions.assertInstanceOf(VendedS3FileIO.class, managed);
                Assertions.assertEquals(name, vended.currentProperties().get(TOKEN));
            }
        }
    }

    @Test
    void rejectInvalidRotationAndNeverMixSessions() {
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15), System::currentTimeMillis);
        var response = new AtomicReference<List<Credential>>(List.of());
        Map<String, String> options = new HashMap<>(credentials("initial", 1));
        options.put("client.refresh-credentials-endpoint", "v1/table/credentials");
        options.put("s3.endpoint", "https://example.com");
        S3FileIO io = new S3FileIO();
        io.initialize(options);
        try (FileIO managed = manager.wrap(io, Map.of(), metadata(), "v1/table/credentials",
                false, response::get)) {
            VendedS3FileIO vended = Assertions.assertInstanceOf(VendedS3FileIO.class, managed);
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            var valid = ImmutableCredential.builder().prefix(LOCATION).config(credentials("next", Long.MAX_VALUE))
                    .build();
            response.set(List.of(valid.withPrefix(LOCATION + "2")));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            response.set(List.of(valid, valid));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            response.set(List.of(valid.withConfig(Map.of(TOKEN, "partial"))));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            response.set(List.of(valid.withConfig(credentials("stale", 1))));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            Map<String, String> next = new HashMap<>(valid.config());
            next.remove("s3.session-token-expires-at-ms");
            next.put("s3.endpoint", "https://other.example.com");
            response.set(List.of(valid.withConfig(next)));
            Map<String, String> properties = vended.currentProperties();
            Assertions.assertEquals("next", properties.get(TOKEN));
            Assertions.assertFalse(properties.containsKey("s3.session-token-expires-at-ms"));
            Assertions.assertEquals("https://example.com", properties.get("s3.endpoint"));
        }
    }

    @Test
    void catalogSessionInheritedByTableIsNotVended() {
        Map<String, String> catalog = credentials("catalog", 1);
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15), System::currentTimeMillis);
        try (S3FileIO io = new S3FileIO()) {
            io.initialize(catalog);
            Assertions.assertSame(io, manager.wrap(io, catalog, metadata(), "path", true, Assertions::fail));
        }
    }

    @Test
    void leaveUnsupportedScopesAndExplicitOverridesAlone() {
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15), System::currentTimeMillis);
        var scope = StorageCredential.create(LOCATION, credentials("initial", 1));
        try (S3FileIO io = new S3FileIO()) {
            io.initialize(Map.of());
            io.setCredentials(List.of(scope));
            Assertions.assertSame(io, manager.wrap(io, Map.of(), metadata(), "path", false, Assertions::fail));
            io.setCredentials(List.of(scope, scope));
            Assertions.assertSame(io, manager.wrap(io, Map.of(), metadata(), "path", true, Assertions::fail));
            io.setCredentials(List.of(StorageCredential.create(LOCATION + "2", scope.config())));
            Assertions.assertSame(io, manager.wrap(io, Map.of(), metadata(), "path", true, Assertions::fail));
        }
        for (Map<String, String> overrides : List.of(Map.of("client.refresh-credentials-enabled", "false"),
                Map.of("client.refresh-credentials-endpoint", "https://other.example.com/credentials"),
                Map.of("s3.remote-signing-enabled", "true"))) {
            try (S3FileIO io = new S3FileIO()) {
                io.initialize(overrides);
                io.setCredentials(List.of(scope));
                Assertions.assertSame(io, manager.wrap(io, Map.of(), metadata(), "path", true, Assertions::fail));
            }
        }
    }

    private static Map<String, String> scanProperties(Table table, IcebergTableHandle handle) {
        return scanProperties(table, handle, "renewed");
    }

    private static Map<String, String> scanProperties(Table table, IcebergTableHandle handle, String expected) {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        RecordingConnectorContext context = new RecordingConnectorContext();
        context.vendConverter = raw -> {
            Assertions.assertEquals(expected, raw.get(TOKEN));
            Assertions.assertEquals("id-" + expected, raw.get("s3.access-key-id"));
            Assertions.assertEquals("key-" + expected, raw.get("s3.secret-access-key"));
            return S3FileSystemProperties.of(raw).toMap();
        };
        IcebergCatalogProperties properties = IcebergCatalogProperties.of(Map.of(
                "iceberg.catalog.type", "rest", "iceberg.rest.vended-credentials-enabled", "true"));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties, ops, context);
        return provider.getScanNodeProperties(null, handle, List.of(), Optional.empty());
    }

    private static void assertPlan(Table table) {
        Map<String, String> plan = scanProperties(table, new IcebergTableHandle("db", "events"));
        Assertions.assertEquals("id-renewed", plan.get("location.AWS_ACCESS_KEY"));
        Assertions.assertEquals("key-renewed", plan.get("location.AWS_SECRET_KEY"));
        Assertions.assertEquals("renewed", plan.get("location.AWS_TOKEN"));
    }

    private static Map<String, String> credentials(String token, long expiry) {
        return Map.of("s3.access-key-id", "id-" + token, "s3.secret-access-key", "key-" + token,
                TOKEN, token, "s3.session-token-expires-at-ms", Long.toString(expiry));
    }

    private void respond(HttpExchange exchange) throws IOException {
        try (exchange) {
            String body;
            switch (exchange.getRequestURI().getPath()) {
                case "/oauth":
                    body = JsonUtil.mapper().writeValueAsString(Map.of("access_token", "catalog-session",
                            "token_type", "Bearer", "expires_in", 3600));
                    break;
                case "/v1/config":
                    body = "{\"defaults\":{},\"overrides\":{},\"endpoints\":["
                            + "\"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}\","
                            + "\"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials\"]}";
                    break;
                case TABLE:
                    loads.incrementAndGet();
                    exchange.getResponseHeaders().set("ETag", "\"stable\"");
                    if ("\"stable\"".equals(exchange.getRequestHeaders().getFirst("If-None-Match"))) {
                        notModified.incrementAndGet();
                        exchange.sendResponseHeaders(304, -1);
                        return;
                    }
                    if (tableAuth) {
                        options.put("token", loads.get() == 1 ? "first-session" : "next-session");
                    }
                    var response = LoadTableResponse.builder().withTableMetadata(metadata()).addAllConfig(options);
                    if (configOnly) {
                        response.addAllConfig(initial);
                    } else {
                        response.addCredential(ImmutableCredential.builder().prefix(location + "/")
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
                    body = JsonUtil.mapper().writeValueAsString(Map.of("storage-credentials",
                            List.of(Map.of("prefix", location + "/", "config", replacement))));
                    break;
                case "/bucket/table-other/a.avro":
                case "/bucket/manifests/events/a.avro":
                case "/bucket/table/data/rows.parquet":
                case "/bucket/table/data/deletes.parquet":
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
        }
    }
}
