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

import org.apache.doris.filesystem.gcs.GcsFileSystemProperties;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.gcp.gcs.GCSFileIO;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.NativeGcsResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.rest.auth.OAuth2Properties;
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

class IcebergGcsVendedCredentialsTest {
    private static final String LOCATION = "gs://bucket/table";
    private static final String TABLE = "/v1/namespaces/db/tables/events";
    private static final String AGE = "iceberg.rest.vended-credentials-max-age-seconds";

    private final AtomicLong clock = new AtomicLong(System.currentTimeMillis());
    private final Map<String, String> properties = new HashMap<>(Map.of(
            "iceberg.catalog.type", "rest",
            "rest.auth.type", "none",
            "iceberg.rest.vended-credentials-enabled", "true"));
    private final AtomicInteger loads = new AtomicInteger();
    private final AtomicInteger refreshes = new AtomicInteger();
    private final AtomicInteger notModified = new AtomicInteger();
    private final AtomicReference<String> signedAuth = new AtomicReference<>();

    private boolean explicitEndpoint;
    private boolean configOnly;
    private boolean rejectRefresh;
    private boolean tableAuth;
    private final Map<String, String> tableProperties = new HashMap<>();
    private final Map<String, String> options = new HashMap<>();
    private final Map<String, String> initial = new HashMap<>(credentials("ya29.initial", 1L));
    private final Map<String, String> replacement = new HashMap<>(credentials("ya29.renewed", 4102444800000L));

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void planAndSignedRequestShareOneRefresh(boolean planFirst) throws Exception {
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

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void detachedReadUsesSnapshotWithoutExpiryOrRefreshEndpoint(boolean configOnly) throws Exception {
        this.configOnly = configOnly;
        explicitEndpoint = true;
        initial.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
        replacement.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
        withTable((catalog, table) -> {
            clock.addAndGet(Duration.ofMinutes(15).toMillis());
            assertSignedRead(table.io());
            assertDetachedRead(table);
        });
    }

    @Test
    void manifestTasksReuseTemplateUntilRotationAndCloseItWithTable() throws Exception {
        GCSFileIO original = new GCSFileIO();
        original.initialize(initial);
        AtomicReference<Map<String, String>> current = new AtomicReference<>(initial);
        Method replace = VendedFileIO.class.getDeclaredMethod("writeReplace");
        replace.setAccessible(true);
        var closed = GCSFileIO.class.getDeclaredField("isResourceClosed");
        closed.setAccessible(true);
        FileIO first;
        FileIO second;
        try (FileIO io = VendedFileIO.forGcs(original, LOCATION, initial, current::get)) {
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
    void externalPathsKeepOriginalConfigSession() throws Exception {
        configOnly = true;
        tableProperties.put("write.data.path", "gs://bucket/data/events");
        tableProperties.put("write.metadata.path", "gs://bucket/manifests/events");
        // Keep the initial token outside OAuth2Credentials' 3m45s wall-clock refresh margin so
        // external paths delegated to the unmodified SDK FileIO remain usable, while advancing
        // the test clock into REFRESH_AHEAD (5 min) to rotate the table-scoped VendedFileIO.
        long initialExpiry = clock.get() + Duration.ofHours(1).toMillis();
        initial.put(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT, Long.toString(initialExpiry));
        withTable((catalog, table) -> {
            clock.set(initialExpiry - Duration.ofMinutes(2).toMillis());
            assertSignedRead(table.io());
            Map<String, String> plan = scanProperties(table, new IcebergTableHandle("db", "events"), "ya29.initial");
            Assertions.assertEquals("ACCESS_TOKEN", plan.get("location.gs.credential_provider_type"));
            Assertions.assertEquals("ya29.initial", plan.get("location.gs.oauth2.token"));
            byte[] serialized = SerializationUtil.serializeToBytes(table.io());
            try (FileIO snapshot = SerializationUtil.deserializeFromBytes(serialized)) {
                assertSignedRead(snapshot);
                for (String path : List.of("gs://bucket/manifests/events/a.avro",
                        "gs://bucket/table-other/a.avro")) {
                    for (FileIO io : List.of(table.io(), snapshot)) {
                        signedAuth.set(null);
                        Assertions.assertTrue(io.newInputFile(path).exists());
                        Assertions.assertEquals("Bearer ya29.initial", signedAuth.get());
                    }
                }
            }
        });
    }

    @Test
    void unauthorizedRefreshRetiresOnlyRejectedTableSession() throws Exception {
        tableAuth = true;
        properties.put("rest.auth.type", "oauth2");
        properties.put("iceberg.rest.security.type", "oauth2");
        properties.put("iceberg.rest.oauth2.credential", "example:sample");
        properties.put("iceberg.rest.oauth2.token-refresh-enabled", "false");
        initial.put(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT, Long.toString(clock.get() + 120000L));
        withTable((catalog, table) -> {
            Assertions.assertThrows(NotAuthorizedException.class,
                    () -> IcebergScanPlanProvider.extractVendedToken(table, true));
            TableIdentifier id = TableIdentifier.of("db", "events");
            Table next = catalog.loadTable(id);
            try {
                Assertions.assertEquals(0, notModified.get());
                assertPlan(next);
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
        initial.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
        replacement.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
        withTable((catalog, table) -> {
            clock.addAndGet(59000L);
            Table next = catalog.loadTable(TableIdentifier.of("db", "events"));
            try {
                Assertions.assertEquals(1, notModified.get());
                Assertions.assertEquals("ya29.initial",
                        IcebergScanPlanProvider.extractVendedToken(next, true).get("gs.oauth2.token"));
                Assertions.assertEquals(0, refreshes.get());
                clock.addAndGet(1000L);
                assertPlan(next);
                Assertions.assertEquals(1, refreshes.get());
            } finally {
                IcebergConnector.cachedTableCleanup(next, "rest").run();
            }
        });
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
    void explicitGcsFileIoRefreshesAndReadsDetachedSnapshot() throws Exception {
        properties.put(CatalogProperties.FILE_IO_IMPL, GCSFileIO.class.getName());
        withTable((catalog, table) -> {
            Assertions.assertInstanceOf(VendedFileIO.class, table.io());
            assertSignedRead(table.io());
            assertPlan(table);
            assertDetachedRead(table);
        });
    }

    @Test
    void rejectHadoopFileIoOnStandardStorageCredentialsResponse() throws Exception {
        properties.put(CatalogProperties.FILE_IO_IMPL, HadoopFileIO.class.getName());
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String uri = "http://127.0.0.1:" + server.getAddress().getPort();
        options.put(GCPProperties.GCS_SERVICE_HOST, uri);
        options.put(GCPProperties.GCS_PROJECT_ID, "test-project");
        server.createContext("/", this::respond);
        server.start();
        properties.put("iceberg.rest.uri", uri);
        try (IcebergConnector connector = new IcebergConnector(Map.copyOf(properties),
                new RecordingConnectorContext(), clock::get)) {
            Method get = IcebergConnector.class.getDeclaredMethod("getOrCreateCatalog");
            get.setAccessible(true);
            Catalog catalog = (Catalog) get.invoke(connector);
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> catalog.loadTable(TableIdentifier.of("db", "events")));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectHadoopFileIoAndUnsupportedOverrides() {
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15), System::currentTimeMillis);
        try (HadoopFileIO hadoop = new HadoopFileIO()) {
            hadoop.initialize(Map.of(GCPProperties.GCS_OAUTH2_TOKEN, "ya29.initial"));
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> manager.wrap(hadoop, Map.of(), metadata(), "path", true, Assertions::fail));
        }

        LoadTableResponse storageCredsOnly = LoadTableResponse.builder()
                .withTableMetadata(metadata())
                .addCredential(ImmutableCredential.builder().prefix(LOCATION + "/").config(initial).build())
                .build();
        Assertions.assertThrows(IllegalArgumentException.class, () -> manager.validateLoadTableResponse(
                Map.of(CatalogProperties.FILE_IO_IMPL, HadoopFileIO.class.getName()), storageCredsOnly));
        Assertions.assertDoesNotThrow(() -> manager.validateLoadTableResponse(
                Map.of(CatalogProperties.FILE_IO_IMPL, NativeGcsResolvingFileIO.class.getName()), storageCredsOnly));
        LoadTableResponse nonVended = LoadTableResponse.builder().withTableMetadata(metadata()).build();
        Assertions.assertDoesNotThrow(() -> manager.validateLoadTableResponse(
                Map.of(CatalogProperties.FILE_IO_IMPL, HadoopFileIO.class.getName()), nonVended));

        var scope = StorageCredential.create(LOCATION, credentials("ya29.initial", 1L));
        for (Map<String, String> overrides : List.of(
                Map.of(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED, "false"),
                Map.of(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT,
                        "https://other.example.com/credentials"),
                Map.of(GCPProperties.GCS_NO_AUTH, "true"),
                Map.of(GCPProperties.GCS_IMPERSONATE_SERVICE_ACCOUNT, "sa@proj.iam.gserviceaccount.com"))) {
            try (GCSFileIO io = new GCSFileIO()) {
                io.initialize(overrides);
                io.setCredentials(List.of(scope));
                Assertions.assertSame(io, manager.wrap(io, Map.of(), metadata(), "path", true, Assertions::fail));
            }
        }

        Map<String, String> catalog = credentials("ya29.catalog", 1L);
        try (GCSFileIO io = new GCSFileIO()) {
            io.initialize(catalog);
            Assertions.assertSame(io, manager.wrap(io, catalog, metadata(), "path", true, Assertions::fail));
        }
    }

    @Test
    void rejectInvalidRotationAndNeverMixSessions() {
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15), System::currentTimeMillis);
        var response = new AtomicReference<List<Credential>>(List.of());
        Map<String, String> opts = new HashMap<>(credentials("ya29.initial", 1L));
        opts.put(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT, "v1/table/credentials");
        opts.put(GCPProperties.GCS_SERVICE_HOST, "https://storage.googleapis.com");
        GCSFileIO io = new GCSFileIO();
        io.initialize(opts);
        try (FileIO managed = manager.wrap(io, Map.of(), metadata(), "v1/table/credentials",
                false, response::get)) {
            VendedFileIO vended = Assertions.assertInstanceOf(VendedFileIO.class, managed);
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            var valid = ImmutableCredential.builder().prefix(LOCATION)
                    .config(credentials("ya29.next", 4102444800000L)).build();
            response.set(List.of(valid.withPrefix(LOCATION + "2")));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            response.set(List.of(valid, valid));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            response.set(List.of(valid.withConfig(Map.of(GCPProperties.GCS_OAUTH2_TOKEN, "bad token"))));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);
            response.set(List.of(valid.withConfig(credentials("ya29.stale", 1L))));
            Assertions.assertThrows(IllegalStateException.class, vended::currentProperties);

            Map<String, String> next = new HashMap<>(valid.config());
            next.remove(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT);
            next.put(GCPProperties.GCS_SERVICE_HOST, "https://other.example.com");
            response.set(List.of(valid.withConfig(next)));
            Map<String, String> props = vended.currentProperties();
            Assertions.assertEquals("ya29.next", props.get(GCPProperties.GCS_OAUTH2_TOKEN));
            Assertions.assertFalse(props.containsKey(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT));
            Assertions.assertEquals("https://storage.googleapis.com", props.get(GCPProperties.GCS_SERVICE_HOST));
        }
    }

    @Test
    void normalizeAndOverlayClearConflictingStaticCredentialsAndMatchLongestPrefix() {
        NativeGcsResolvingFileIO io = new NativeGcsResolvingFileIO();
        io.initialize(Map.of(
                "gs.access_key", "static-ak",
                "gs.secret_key", "static-sk",
                "gs.impersonation_service_account", "sa@proj.iam.gserviceaccount.com",
                "fs.gs.auth.type", "APPLICATION_DEFAULT",
                "fs.gs.storage.root.url", "https://storage.googleapis.com",
                "fs.s3.support", "true",
                GCPProperties.GCS_SERVICE_HOST, "https://storage.us-central1.rep.googleapis.com"));
        io.setCredentials(List.of(
                StorageCredential.create("gs://bucket/", credentials("ya29.root", 4102444800000L)),
                StorageCredential.create("gs://bucket/table/data/", credentials("ya29.nested", 4102444800000L))));
        FakeIcebergTable table = new FakeIcebergTable("db.events",
                new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned(), LOCATION, Map.of());
        table.setIo(io);
        try {
            Map<String, String> matched = IcebergScanPlanProvider.extractVendedToken(
                    table, true, "gs://bucket/table/data/file.parquet");
            Assertions.assertEquals("ACCESS_TOKEN", matched.get("gs.credential_provider_type"));
            Assertions.assertEquals("ya29.nested", matched.get("gs.oauth2.token"));
            Assertions.assertEquals("https://storage.us-central1.rep.googleapis.com", matched.get("gs.endpoint"));
            Assertions.assertFalse(matched.containsKey("gs.access_key"));
            Assertions.assertFalse(matched.containsKey("gs.impersonation_service_account"));
            Assertions.assertFalse(matched.containsKey("fs.gs.auth.type"));
            Assertions.assertFalse(matched.containsKey("fs.s3.support"));

            Map<String, String> unmatched = IcebergScanPlanProvider.extractVendedToken(
                    table, true, "gs://other-bucket/table/data/file.parquet");
            Assertions.assertEquals("static-ak", unmatched.get("gs.access_key"));
            Assertions.assertFalse(unmatched.containsKey("gs.oauth2.token"));

            Map<String, String> beTarget = new HashMap<>(Map.of(
                    "location.AWS_ACCESS_KEY", "static-ak",
                    "location.AWS_SECRET_KEY", "static-sk",
                    "location.gs.impersonation_service_account", "sa@proj.iam.gserviceaccount.com",
                    "location.AWS_ENDPOINT", "https://storage.googleapis.com"));
            IcebergVendedCredentials.applyVendedBackendOverlay(beTarget, "location.",
                    GcsFileSystemProperties.of(matched).toMap());
            Assertions.assertEquals("ACCESS_TOKEN", beTarget.get("location.gs.credential_provider_type"));
            Assertions.assertEquals("ya29.nested", beTarget.get("location.gs.oauth2.token"));
            Assertions.assertFalse(beTarget.containsKey("location.AWS_ACCESS_KEY"));
            Assertions.assertFalse(beTarget.containsKey("location.gs.impersonation_service_account"));
            Assertions.assertEquals("https://storage.us-central1.rep.googleapis.com",
                    beTarget.get("location.AWS_ENDPOINT"));
        } finally {
            io.close();
        }
    }

    private void assertSignedRead(FileIO io) {
        signedAuth.set(null);
        Assertions.assertTrue(io.newInputFile(LOCATION + "/metadata/a.avro").exists());
        Assertions.assertEquals("Bearer ya29.renewed", signedAuth.get());
        Assertions.assertEquals(1, refreshes.get());
    }

    private void assertDetachedRead(Table table) {
        try (FileIO snapshot = SerializationUtil.deserializeFromBytes(
                SerializationUtil.serializeToBytes(table.io()))) {
            Assertions.assertFalse(snapshot instanceof VendedFileIO);
            Assertions.assertFalse(snapshot.properties().containsKey(OAuth2Properties.TOKEN));
            Assertions.assertFalse(snapshot.properties().containsKey("rest.auth.oauth2.credential"));
            Assertions.assertFalse(snapshot.properties().containsKey("header.Authorization"));
            Assertions.assertFalse(snapshot.properties().containsKey("iceberg.rest.oauth2.credential"));
            Assertions.assertFalse(snapshot.properties().containsKey(
                    GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT));
            Map<String, String> session = ((SupportsStorageCredentials) snapshot).credentials().get(0).config();
            Assertions.assertFalse(session.containsKey(GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT));
            Assertions.assertFalse(session.containsKey(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT));
            Assertions.assertEquals("false", session.get(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED));
            Assertions.assertEquals("ya29.renewed", session.get(GCPProperties.GCS_OAUTH2_TOKEN));
            assertSignedRead(snapshot);
        }
    }

    private void withTable(BiConsumer<Catalog, Table> check) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String uri = "http://127.0.0.1:" + server.getAddress().getPort();
        options.put(GCPProperties.GCS_SERVICE_HOST, uri);
        options.put(GCPProperties.GCS_PROJECT_ID, "test-project");
        options.put("rest.auth.oauth2.credential", "secret-client:secret-pass");
        options.put("header.Authorization", "Bearer catalog-header-secret");
        options.put("iceberg.rest.oauth2.credential", "doris-client:doris-pass");
        if (explicitEndpoint) {
            options.put(GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT, uri + TABLE + "/credentials");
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
                PartitionSpec.unpartitioned(), SortOrder.unsorted(), LOCATION, tableProperties);
    }

    private static Map<String, String> scanProperties(Table table, IcebergTableHandle handle) {
        return scanProperties(table, handle, "ya29.renewed");
    }

    private static Map<String, String> scanProperties(Table table, IcebergTableHandle handle, String expected) {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        RecordingConnectorContext context = new RecordingConnectorContext();
        context.vendConverter = raw -> {
            Assertions.assertEquals("ACCESS_TOKEN", raw.get("gs.credential_provider_type"));
            Assertions.assertEquals(expected, raw.get("gs.oauth2.token"));
            return GcsFileSystemProperties.of(raw).toMap();
        };
        IcebergCatalogProperties props = IcebergCatalogProperties.of(Map.of(
                "iceberg.catalog.type", "rest", "iceberg.rest.vended-credentials-enabled", "true"));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(props, ops, context);
        return provider.getScanNodeProperties(null, handle, List.of(), Optional.empty());
    }

    private static void assertPlan(Table table) {
        Map<String, String> plan = scanProperties(table, new IcebergTableHandle("db", "events"));
        Assertions.assertEquals("ACCESS_TOKEN", plan.get("location.gs.credential_provider_type"));
        Assertions.assertEquals("ya29.renewed", plan.get("location.gs.oauth2.token"));
    }

    private static Map<String, String> credentials(String token, long expiry) {
        return Map.of(
                GCPProperties.GCS_OAUTH2_TOKEN, token,
                GCPProperties.GCS_OAUTH2_TOKEN_EXPIRES_AT, Long.toString(expiry));
    }

    private void respond(HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            String body;
            if ("/oauth".equals(path)) {
                body = JsonUtil.mapper().writeValueAsString(Map.of("access_token", "catalog-session",
                        "token_type", "Bearer", "expires_in", 3600));
            } else if ("/v1/config".equals(path)) {
                body = "{\"defaults\":{},\"overrides\":{},\"endpoints\":["
                        + "\"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}\","
                        + "\"GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials\"]}";
            } else if (TABLE.equals(path)) {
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
                    response.addCredential(ImmutableCredential.builder().prefix(LOCATION + "/")
                            .config(initial).build());
                }
                body = LoadTableResponseParser.toJson(response.build());
            } else if ((TABLE + "/credentials").equals(path)) {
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
                        List.of(Map.of("prefix", LOCATION + "/", "config", replacement))));
            } else if (path.startsWith("/storage/v1/b/bucket/o/")) {
                signedAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
                body = "{\"bucket\":\"bucket\",\"name\":\"table/metadata/a.avro\",\"size\":\"0\"}";
            } else {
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
