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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class IcebergVendedCredentialsTest {
    private static final String LOCATION = "s3://bucket/table";
    private static final String TABLE = "/v1/namespaces/db/tables/events";
    private static final String TOKEN = "s3.session-token";
    private final AtomicInteger loads = new AtomicInteger();
    private final AtomicInteger refreshes = new AtomicInteger();
    private final AtomicInteger notModified = new AtomicInteger();
    private final AtomicReference<String> signedToken = new AtomicReference<>();

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void planAndSignedRequestShareOneRefresh(boolean planFirst) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        String uri = "http://127.0.0.1:" + server.getAddress().getPort();
        server.createContext("/", exchange -> respond(exchange, uri));
        server.start();
        IcebergConnector connector = new IcebergConnector(Map.of("iceberg.catalog.type", "rest",
                "iceberg.rest.uri", uri, "rest.auth.type", "none", "iceberg.rest.vended-credentials-enabled", "true"),
                new RecordingConnectorContext());
        try {
            Method get = IcebergConnector.class.getDeclaredMethod("getOrCreateCatalog");
            get.setAccessible(true);
            Catalog catalog = (Catalog) get.invoke(connector);
            Table table = catalog.loadTable(TableIdentifier.of("db", "events"));
            try {
                Assertions.assertEquals(0, refreshes.get());
                if (planFirst) {
                    assertPlan(table);
                }
                Assertions.assertTrue(table.io().newInputFile(LOCATION + "/metadata/a.avro").exists());
                Assertions.assertEquals("renewed", signedToken.get());
                assertPlan(table);
                Assertions.assertEquals(1, refreshes.get());
                Assertions.assertEquals(1, loads.get());
                try (FileIO snapshot = SerializationUtil.deserializeFromBytes(
                        SerializationUtil.serializeToBytes(table.io()))) {
                    Assertions.assertFalse(snapshot instanceof VendedS3FileIO);
                    Assertions.assertEquals("renewed",
                            ((SupportsStorageCredentials) snapshot).credentials().get(0).config().get(TOKEN));
                }
                Table reloaded = catalog.loadTable(TableIdentifier.of("db", "events"));
                try {
                    Assertions.assertEquals(1, notModified.get());
                    assertPlan(reloaded);
                    Assertions.assertEquals(1, refreshes.get());
                } finally {
                    IcebergConnector.cachedTableCleanup(reloaded, "rest").run();
                }
            } finally {
                IcebergConnector.cachedTableCleanup(table, "rest").run();
            }
        } finally {
            connector.close();
            server.stop(0);
        }
    }

    private static TableMetadata metadata() {
        return TableMetadata.newTableMetadata(
                new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned(), SortOrder.unsorted(), LOCATION, Map.of());
    }

    @Test
    void independentLoadsOfTheSameLocationNeverShareSessions() {
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15));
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
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15));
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
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15));
        try (S3FileIO io = new S3FileIO()) {
            io.initialize(catalog);
            Assertions.assertSame(io, manager.wrap(io, catalog, metadata(), "path", true, Assertions::fail));
        }
    }

    @Test
    void leaveUnsupportedScopesAndExplicitOverridesAlone() {
        var manager = new IcebergVendedCredentials(Duration.ofMinutes(15));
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

    private static void assertPlan(Table table) {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        RecordingConnectorContext context = new RecordingConnectorContext();
        IcebergCatalogProperties properties = IcebergCatalogProperties.of(Map.of(
                "iceberg.catalog.type", "rest", "iceberg.rest.vended-credentials-enabled", "true"));
        IcebergScanPlanProvider provider = new IcebergScanPlanProvider(properties, ops, context);
        provider.getScanNodeProperties(null, new IcebergTableHandle("db", "events"), List.of(), Optional.empty());
        Map<String, String> plan = context.lastVendRequest;
        Assertions.assertEquals("renewed", plan.get(TOKEN));
        Assertions.assertEquals("id-renewed", plan.get("s3.access-key-id"));
        Assertions.assertEquals("key-renewed", plan.get("s3.secret-access-key"));
    }

    private static Map<String, String> credentials(String token, long expiry) {
        return Map.of("s3.access-key-id", "id-" + token, "s3.secret-access-key", "key-" + token,
                TOKEN, token, "s3.session-token-expires-at-ms", Long.toString(expiry));
    }

    private void respond(HttpExchange exchange, String uri) throws IOException {
        try (exchange) {
            String body;
            switch (exchange.getRequestURI().getPath()) {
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
                    body = LoadTableResponseParser.toJson(LoadTableResponse.builder().withTableMetadata(metadata())
                            .addAllConfig(Map.of("s3.endpoint", uri, "s3.path-style-access", "true",
                                    "client.region", "us-east-1"))
                            .addCredential(ImmutableCredential.builder().prefix(LOCATION + "/")
                                    .config(credentials("initial", 1)).build()).build());
                    break;
                case TABLE + "/credentials":
                    refreshes.incrementAndGet();
                    body = JsonUtil.mapper().writeValueAsString(Map.of("storage-credentials",
                            List.of(Map.of("prefix", LOCATION + "/", "config",
                                    credentials("renewed", System.currentTimeMillis() + 3600000)))));
                    break;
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
