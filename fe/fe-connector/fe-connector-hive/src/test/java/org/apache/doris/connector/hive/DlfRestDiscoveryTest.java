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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTableNotFoundException;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

class DlfRestDiscoveryTest {
    private static final String VPC_ROOT = "https://region-a-vpc.dlf.aliyuncs.com";
    private final Map<String, String> props = HiveDlfCatalogPropertiesTest.dlfProperties();
    private final ConnectorSession session = new ScopeSession(12L, "query", new TestStatementScope());
    private final AtomicInteger catalogLookups = new AtomicInteger();
    private final AtomicInteger lookups = new AtomicInteger();
    private volatile boolean denyCatalog;
    private volatile String eventsType = "PAIMON";
    private HttpServer server;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/dlf/v1/", this::respond);
        server.start();
        props.put("hive.metastore.type", "dlf-rest");
        props.put("dlf.endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
        props.put("warehouse", "lake");
        props.remove("dlf.catalog_id");
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    @Test
    void discoversBothFormatsByTableAndReusesTheStatementLookup() throws IOException {
        Map<String, Map<String, String>> options = new HashMap<>();
        FakeConnectorContext context = new FakeConnectorContext() {
            @Override
            public Connector createSiblingConnector(String type, Map<String, String> properties) {
                options.put(type, properties);
                return new TablePlugin();
            }
        };
        props.put("dlf.rest.endpoint", VPC_ROOT);
        props.put("paimon.metastore", "jdbc");
        props.put("iceberg.rest.uri", "https://other.example.test");
        try (HiveConnector gateway = new HiveConnector(props, context)) {
            ConnectorMetadata md = gateway.getMetadata(session);
            Assertions.assertEquals(List.of("db", "archive"), md.listDatabaseNames(session));
            Assertions.assertTrue(md.databaseExists(session, "db"));
            Assertions.assertEquals(List.of("events", "history"), md.listTableNames(session, "db"));
            Assertions.assertTrue(options.isEmpty());
            Assertions.assertTrue(md.getTableHandle(session, "db", "events").isPresent());
            Assertions.assertTrue(md.getTableHandle(session, "db", "events").isPresent());
            Assertions.assertEquals(1, lookups.get());
            Map<String, String> paimon = options.get("paimon");
            Assertions.assertEquals("rest", paimon.get("paimon.catalog.type"));
            Assertions.assertEquals("lake", paimon.get("warehouse"));
            Assertions.assertEquals(VPC_ROOT, paimon.get("paimon.rest.uri"));
            Assertions.assertEquals("dlf", paimon.get("paimon.rest.token.provider"));
            Assertions.assertEquals("test-session-token", paimon.get("paimon.rest.dlf.security-token"));
            Assertions.assertFalse(paimon.containsKey("paimon.metastore"));
            Assertions.assertFalse(options.containsKey("iceberg"));

            Assertions.assertTrue(md.getTableHandle(session, "db", "history").isPresent());
            Map<String, String> iceberg = options.get("iceberg");
            Assertions.assertEquals("rest", iceberg.get("iceberg.catalog.type"));
            Assertions.assertEquals("lake", iceberg.get("warehouse"));
            Assertions.assertEquals(VPC_ROOT + "/iceberg", iceberg.get("iceberg.rest.uri"));
            Assertions.assertEquals("DlfNext", iceberg.get("iceberg.rest.signing-name"));
            Assertions.assertEquals("test-session-token", iceberg.get("iceberg.rest.session-token"));
            Assertions.assertEquals("true", iceberg.get("iceberg.rest.vended-credentials-enabled"));
            Assertions.assertEquals(2, lookups.get());

            eventsType = "ICEBERG";
            gateway.invalidateTable("db", "events");
            ConnectorSession next = new ScopeSession(12L, "next", new TestStatementScope());
            Assertions.assertSame(md.getTableHandle(session, "db", "history").orElseThrow(),
                    gateway.getMetadata(next).getTableHandle(next, "db", "events").orElseThrow());
            Assertions.assertEquals(3, lookups.get());
        }
    }

    @Test
    void distinguishesMissingUnsupportedAndForbiddenTables() throws IOException {
        try (HiveConnector gateway = new HiveConnector(props, new FakeConnectorContext())) {
            ConnectorMetadata md = gateway.getMetadata(session);
            Assertions.assertFalse(md.databaseExists(session, "missing"));
            Assertions.assertTrue(md.getTableHandle(session, "db", "missing").isEmpty());
            ConnectorTableNotFoundException missing = Assertions.assertThrows(ConnectorTableNotFoundException.class,
                    () -> md.getTableComment(session, "db", "missing"));
            Assertions.assertEquals("db", missing.getDatabaseName());
            Assertions.assertEquals("missing", missing.getTableName());
            Assertions.assertNotNull(missing.getCause());
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> md.getTableHandle(session, "db", "denied")).getMessage().contains("403"));
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> md.getTableHandle(session, "db", "objects")).getMessage().contains("OBJECT"));
        }
    }

    @Test
    void refreshCatalogResolvesTheNameAgainAndBrokenPaginationStops() throws IOException {
        try (HiveConnector gateway = new HiveConnector(props, new FakeConnectorContext())) {
            ConnectorMetadata md = gateway.getMetadata(session);
            Assertions.assertTrue(md.databaseExists(session, "db"));
            Assertions.assertTrue(md.databaseExists(session, "db"));
            Assertions.assertEquals(1, catalogLookups.get());
            gateway.invalidateAll();
            Assertions.assertTrue(md.databaseExists(session, "db"));
            Assertions.assertEquals(2, catalogLookups.get());
            Assertions.assertThrows(DorisConnectorException.class, () -> md.listTableNames(session, "loop"));
        }
    }

    @Test
    void retriesFailedCatalogDiscoveryWithoutTreatingItAsAnEmptyWarehouse() throws IOException {
        try (HiveConnector gateway = new HiveConnector(props, new FakeConnectorContext())) {
            ConnectorMetadata md = gateway.getMetadata(session);
            denyCatalog = true;
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> md.databaseExists(session, "db")).getMessage().contains("403"));
            denyCatalog = false;
            Assertions.assertTrue(md.databaseExists(session, "db"));
            Assertions.assertEquals(2, catalogLookups.get());
        }
    }

    @Test
    void stalledCatalogLookupTimesOutForBothWaitersAndCanRetry() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        String path = "/dlf/v1/catalogs/lake";
        server.createContext(path, exchange -> {
            received.countDown();
            try {
                release.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                exchange.close();
            }
        });
        ExecutorService callers = Executors.newFixedThreadPool(2);
        try (DlfRestClient client = new DlfRestClient(DlfRestProperties.of(props), Duration.ofSeconds(1))) {
            Future<?> first = callers.submit(client::listDatabases);
            Assertions.assertTrue(received.await(5, TimeUnit.SECONDS));
            Future<?> second = callers.submit(client::listDatabases);
            // Both callers observe the same SDK timeout from the shared lookup.
            Assertions.assertSame(catalogTimeout(first), catalogTimeout(second));
            server.removeContext(path);
            release.countDown();
            Assertions.assertEquals(List.of("db", "archive"), client.listDatabases());
        } finally {
            release.countDown();
            callers.shutdownNow();
        }
    }

    private static SocketTimeoutException catalogTimeout(Future<?> caller) {
        ExecutionException failure = Assertions.assertThrows(ExecutionException.class,
                () -> caller.get(8, TimeUnit.SECONDS));
        Assertions.assertInstanceOf(DorisConnectorException.class, failure.getCause());
        return Assertions.assertInstanceOf(SocketTimeoutException.class, failure.getCause().getCause());
    }

    @Test
    void createAndDropNeverReachTheReader() throws IOException {
        props.put("dlf.rest.endpoint", VPC_ROOT);
        props.put("iceberg.rest.drop-with-purge-enabled", "false");
        FakeConnectorContext context = new FakeConnectorContext() {
            @Override
            public Connector createSiblingConnector(String type, Map<String, String> properties) {
                return new TablePlugin();
            }
        };
        try (HiveConnector gateway = new HiveConnector(props, context)) {
            ConnectorMetadata md = gateway.getMetadata(session);
            ConnectorCreateTableRequest request = ConnectorCreateTableRequest.builder()
                    .dbName("db").tableName("new_table").engineName("paimon").build();
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> md.createTable(session, request)).getMessage().contains("DLF REST"));
            for (String table : List.of("history", "events")) {
                ConnectorTableHandle handle = md.getTableHandle(session, "db", table).orElseThrow();
                DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                        () -> md.dropTable(session, handle));
                Assertions.assertTrue(error.getMessage().contains("DLF REST"), error.getMessage());
            }
        }
    }

    @Test
    void onlyIcebergRequiresTheRegionalVpcReader() {
        props.put("dlf.endpoint", "https://dlfnext.region-a.aliyuncs.com");
        DlfRestProperties rest = DlfRestProperties.of(props);
        Assertions.assertEquals(props.get("dlf.endpoint"),
                rest.siblingProperties(HiveTableType.PAIMON).get("paimon.rest.uri"));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> rest.siblingProperties(HiveTableType.ICEBERG));
        props.put("dlf.rest.endpoint", "https://region-b-vpc.dlf.aliyuncs.com");
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DlfRestProperties.of(props).siblingProperties(HiveTableType.ICEBERG));
    }

    @Test
    void canonicalCredentialsAndBareEndpointApplyToBothReaders() {
        props.put("dlf.catalog.endpoint", "region-a-vpc.dlf.aliyuncs.com");
        props.remove("dlf.endpoint");
        props.put("dlf.catalog.accessKeyId", props.remove("dlf.access_key"));
        props.put("dlf.catalog.accessKeySecret", props.remove("dlf.secret_key"));
        props.remove("dlf.session_token");
        DlfRestProperties rest = HiveCatalogProperties.of(props).dlfRest();
        Map<String, String> iceberg = rest.siblingProperties(HiveTableType.ICEBERG);
        Map<String, String> paimon = rest.siblingProperties(HiveTableType.PAIMON);
        Assertions.assertEquals(VPC_ROOT + "/iceberg", iceberg.get("iceberg.rest.uri"));
        Assertions.assertEquals(VPC_ROOT, paimon.get("paimon.rest.uri"));
        Assertions.assertEquals("test-access-key", paimon.get("paimon.rest.dlf.access-key-id"));
        Assertions.assertEquals("test-secret-key", iceberg.get("iceberg.rest.secret-access-key"));
        Assertions.assertFalse(iceberg.containsKey("iceberg.rest.session-token"));
        Assertions.assertFalse(paimon.containsKey("paimon.rest.dlf.security-token"));
    }

    @Test
    void separateVpcRootOnlyAppliesToReaders() {
        props.put("dlf.rest.endpoint", VPC_ROOT + "/");
        DlfRestProperties rest = HiveCatalogProperties.of(props).dlfRest();
        Assertions.assertEquals(props.get("dlf.endpoint"), rest.endpoint().toString());
        Assertions.assertEquals(VPC_ROOT,
                rest.siblingProperties(HiveTableType.PAIMON).get("paimon.rest.uri"));
        Assertions.assertEquals(VPC_ROOT + "/iceberg",
                rest.siblingProperties(HiveTableType.ICEBERG).get("iceberg.rest.uri"));
        props.put("dlf.rest.endpoint", VPC_ROOT + "/iceberg");
        Assertions.assertThrows(IllegalArgumentException.class, () -> HiveCatalogProperties.of(props));
    }

    @Test
    void validatesRestConfigurationWithoutOpeningTheClient() {
        for (String key : List.of("dlf.endpoint", "dlf.region", "dlf.access_key", "dlf.secret_key", "warehouse")) {
            Map<String, String> invalid = new HashMap<>(props);
            invalid.remove(key);
            IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> HiveCatalogProperties.of(invalid));
            Assertions.assertTrue(error.getMessage().contains(key), error.getMessage());
        }
        props.put("hive.enable_hms_events_incremental_sync", "true");
        Assertions.assertThrows(IllegalArgumentException.class, () -> HiveCatalogProperties.of(props));
        props.remove("hive.enable_hms_events_incremental_sync");
        props.put("dlf.endpoint", "https://example.test/iceberg");
        Assertions.assertThrows(IllegalArgumentException.class, () -> HiveCatalogProperties.of(props));
    }

    private void respond(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        boolean next = exchange.getRequestURI().getQuery() != null;
        String body;
        int status = 200;
        if (path.equals("/dlf/v1/catalogs/lake")) {
            catalogLookups.incrementAndGet();
            status = denyCatalog ? 403 : 200;
            body = denyCatalog ? "{\"Code\":\"Forbidden\"}"
                    : "{\"id\":\"clg-test\",\"name\":\"lake\",\"type\":\"PAIMON\"}";
        } else if (path.equals("/dlf/v1/clg-test/databases")) {
            body = next ? "{\"databases\":[\"archive\"]}" : "{\"databases\":[\"db\"],\"nextPageToken\":\"two\"}";
        } else if (path.equals("/dlf/v1/clg-test/databases/loop/tables")) {
            body = "{\"tables\":[],\"nextPageToken\":\"stuck\"}";
        } else if (path.equals("/dlf/v1/clg-test/databases/missing")) {
            status = 404;
            body = "{\"Code\":\"NotFound\"}";
        } else if (path.equals("/dlf/v1/clg-test/databases/db")) {
            body = "{\"name\":\"db\"}";
        } else if (path.equals("/dlf/v1/clg-test/databases/db/tables")) {
            body = next ? "{\"tables\":[\"history\"]}" : "{\"tables\":[\"events\"],\"nextPageToken\":\"two\"}";
        } else if (path.startsWith("/dlf/v1/clg-test/databases/db/tables/")) {
            lookups.incrementAndGet();
            String name = path.substring(path.lastIndexOf('/') + 1);
            if (name.equals("missing") || name.equals("denied")) {
                status = name.equals("missing") ? 404 : 403;
                body = "{\"Code\":\"Rejected\",\"Message\":\"request rejected\"}";
            } else {
                String type = name.equals("events") ? eventsType : name.equals("history") ? "ICEBERG" : "OBJECT";
                body = "{\"type\":\"" + type + "\"}";
            }
        } else {
            status = 400;
            body = "{}";
        }
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (var output = exchange.getResponseBody()) {
            output.write(bytes);
        }
    }

    private static final class TablePlugin implements Connector, ConnectorMetadata {
        private final ConnectorTableHandle handle = new ConnectorTableHandle() { };

        @Override
        public void close() {
        }

        @Override
        public void dropTable(ConnectorSession session, ConnectorTableHandle handle) {
            Assertions.fail("DLF REST must reject DROP TABLE before calling the reader");
        }

        @Override
        public boolean ownsHandle(ConnectorTableHandle candidate) {
            return candidate == handle;
        }

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            return this;
        }

        @Override
        public Optional<ConnectorTableHandle> getTableHandle(ConnectorSession session, String db, String table) {
            return Optional.of(handle);
        }
    }
}
