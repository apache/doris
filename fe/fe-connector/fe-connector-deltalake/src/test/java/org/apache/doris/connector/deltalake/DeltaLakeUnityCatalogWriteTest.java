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


package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.metastore.deltalake.uc.UnityCatalogProperties;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorStatementScope;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionSpec;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TDeltaLakeCommitData;
import org.apache.doris.thrift.TDeltaLakeCommitEntryType;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.delta.kernel.defaults.engine.DefaultEngine;
import org.apache.hadoop.conf.Configuration;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

class DeltaLakeUnityCatalogWriteTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String API = "/api/2.1/unity-catalog/";
    private static final String PRIVATE_BODY = "private-response";
    @TempDir
    Path warehouse;
    private HttpServer server;
    private Map<String, String> props;
    private String location;
    private final AtomicBoolean registered = new AtomicBoolean();
    private final AtomicBoolean denyWrite = new AtomicBoolean();
    private static final String MANAGED_ID = "acbb93c2-996a-445b-9885-e63027aa051c";
    private static final String DELTA_API = "delta/v1/catalogs/main/schemas/db/";
    private final AtomicBoolean failAfterRatify = new AtomicBoolean();
    private final AtomicBoolean failManagedRead = new AtomicBoolean();
    private final AtomicBoolean cloudStage = new AtomicBoolean();
    private final AtomicBoolean managed = new AtomicBoolean();
    private final AtomicInteger stagedConflicts = new AtomicInteger();
    private final AtomicBoolean loseResponse = new AtomicBoolean();
    private final AtomicBoolean conflictAfterRatify = new AtomicBoolean();
    private final AtomicInteger finalizeStatus = new AtomicInteger(200);
    private final AtomicBoolean finalizeBeforeError = new AtomicBoolean();
    private final AtomicInteger catalogVersion = new AtomicInteger();
    private final AtomicInteger backfilled = new AtomicInteger();
    private final List<JsonNode> pending = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger pathGrantStatus = new AtomicInteger(403);
    private final AtomicInteger registrationStatus = new AtomicInteger(200);
    private volatile Map<String, String> rivalPartition = Map.of();

    @FunctionalInterface
    private interface DeleteCheckpoint {
        void run() throws IOException;
    }

    private DeleteCheckpoint beforeDelete = () -> { };
    private DeleteCheckpoint beforeRegistration = () -> { };
    private DeleteCheckpoint afterRatify = () -> { };

    private volatile String tableId = "registration";
    private String sourceFormat = "DELTA";
    private int tableGetStatus = 200;
    private final List<String> requests = Collections.synchronizedList(new ArrayList<>());

    @BeforeEach
    void open() throws Exception {
        location = Files.createDirectory(warehouse.resolve("table")).toUri().toString();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        props = Map.of("deltalake.catalog.type", "uc", UnityCatalogProperties.URI_KEY,
                "http://127.0.0.1:" + server.getAddress().getPort(), UnityCatalogProperties.NAMESPACE, "main",
                UnityCatalogProperties.TOKEN, "fixture-token");
        server.createContext(API, this::dispatch);
        server.start();
    }

    @AfterEach
    void close() {
        server.stop(0);
    }

    private void dispatch(HttpExchange exchange) throws IOException {
        try (exchange) {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath().substring(API.length());
            JsonNode payload = JSON.readTree(exchange.getRequestBody());
            requests.add(method + " " + path);
            switch (path) {
                case DELTA_API + "staging-tables" -> {
                    managed.set(true);
                    tableId = MANAGED_ID;
                    reply(exchange, 200, JSON.writeValueAsString(Map.of("table-id", MANAGED_ID,
                            "location", cloudStage.get() ? "s3://warehouse/staging/" + MANAGED_ID : location,
                            "table-type", "MANAGED", "required-properties", Map.of("delta.checkpointPolicy", "v2",
                                    "delta.enableInCommitTimestamps", "true", "io.unitycatalog.tableId", MANAGED_ID))));
                }
                case DELTA_API + "tables" -> {
                    if (finalizeStatus.get() == 200 || finalizeBeforeError.get()) {
                        registered.set(true);
                    }
                    reply(exchange, finalizeStatus.get(), "{}");
                }
                case DELTA_API + "tables/t" -> {
                    if ("GET".equals(method) && !registered.get()) {
                        reply(exchange, 404, "{}");
                    } else if ("GET".equals(method) && failManagedRead.getAndSet(false)) {
                        reply(exchange, 400, "{}");
                    } else if ("GET".equals(method)) {
                        var metadata = Map.of("table-uuid", tableId);
                        reply(exchange, 200, JSON.writeValueAsString(Map.of("metadata", metadata,
                                "latest-table-version", catalogVersion.get(), "commits", pending)));
                    } else {
                        ratify(exchange, payload);
                    }
                }
                case "tables" -> {
                    DeleteCheckpoint callback = beforeRegistration;
                    beforeRegistration = () -> { };
                    callback.run();
                    int status = registrationStatus.get();
                    if (status == 200) {
                        Path v0 = warehouse.resolve("table/_delta_log/00000000000000000000.json");
                        if (!"EXTERNAL".equals(payload.path("table_type").asText())
                                || !"DELTA".equals(payload.path("data_source_format").asText())
                                || !Files.isRegularFile(v0)) {
                            reply(exchange, 400, "{}");
                            return;
                        }
                        registered.set(true);
                    }
                    reply(exchange, status, status == 200 ? tableInfo() : PRIVATE_BODY);
                }
                case "tables/main.db.t" -> {
                    if ("DELETE".equals(method)) {
                        DeleteCheckpoint callback = beforeDelete;
                        beforeDelete = () -> { };
                        callback.run();
                        reply(exchange, registered.getAndSet(false) ? 200 : 404, "{}");
                    } else {
                        int status = tableGetStatus != 200 ? tableGetStatus : registered.get() ? 200 : 404;
                        reply(exchange, status, status == 200 ? tableInfo() : PRIVATE_BODY);
                    }
                }
                case "temporary-table-credentials" -> {
                    String op = payload.path("operation").asText();
                    requests.add(op);
                    reply(exchange, denyWrite.get() && "READ_WRITE".equals(op) ? 403 : 200, "{}");
                }
                case "delta/v1/staging-tables/" + MANAGED_ID + "/credentials" ->
                        reply(exchange, 403, PRIVATE_BODY);
                case "temporary-path-credentials" -> {
                    requests.add(payload.path("operation").asText() + " " + payload.path("url").asText());
                    int status = pathGrantStatus.get();
                    reply(exchange, status, status == 200 ? "{}" : PRIVATE_BODY);
                }
                case "schemas" -> reply(exchange, 201, "{}");
                default -> reply(exchange, 404, "{}");
            }
        }
    }

    private void ratify(HttpExchange exchange, JsonNode payload) throws IOException {
        for (JsonNode update : payload.path("updates")) {
            switch (update.path("action").asText()) {
                case "add-commit" -> {
                    JsonNode commit = update.get("commit");
                    if (pending.contains(commit)) {
                        reply(exchange, conflictAfterRatify.get() ? 409
                                : commit.path("version").asInt() == 1 ? 503 : 200, "{}");
                        return;
                    }
                    if (commit.path("version").asInt() != catalogVersion.get() + 1) {
                        reply(exchange, 409, "{}");
                        return;
                    }
                    if (stagedConflicts.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                        installRivalCommit(commit);
                        reply(exchange, 409, "{}");
                        return;
                    }
                    pending.add(commit);
                    catalogVersion.incrementAndGet();
                    if (conflictAfterRatify.get()) {
                        DeleteCheckpoint checkpoint = afterRatify;
                        afterRatify = () -> { };
                        checkpoint.run();
                        reply(exchange, 409, "{}");
                        return;
                    }
                    if (failAfterRatify.getAndSet(false)) {
                        failManagedRead.set(true);
                    }
                }
                case "set-latest-backfilled-version" -> {
                    backfilled.set(update.path("latest-published-version").asInt());
                    pending.removeIf(commit -> commit.path("version").asInt() <= backfilled.get());
                }
                default -> { }
            }
        }
        reply(exchange, loseResponse.getAndSet(false) ? 503 : 200, "{}");
    }

    private void installRivalCommit(JsonNode attempted) throws IOException {
        int version = catalogVersion.incrementAndGet();
        String name = String.format("%020d.12345678-1234-1234-1234-123456789abc.json", version);
        Path directory = warehouse.resolve("table/_delta_log/_staged_commits");
        long timestamp = attempted.path("timestamp").asLong();
        var info = Map.of("commitInfo", Map.of("inCommitTimestamp", timestamp, "timestamp", timestamp));
        var add = Map.of("add", Map.of("path", "other.parquet", "partitionValues", rivalPartition, "size", Files.exists(warehouse.resolve("table/other.parquet"))
                        ? Files.size(warehouse.resolve("table/other.parquet")) : 1L,
                "modificationTime", timestamp, "dataChange", true, "stats", "{\"numRecords\":1}"));
        Path winner = Files.writeString(directory.resolve(name),
                JSON.writeValueAsString(info) + "\n" + JSON.writeValueAsString(add) + "\n");
        ObjectNode reply = attempted.deepCopy();
        reply.put("file-name", name).put("file-size", Files.size(winner))
                .put("file-modification-timestamp", Files.getLastModifiedTime(winner).toMillis());
        pending.add(reply);
    }

    private String tableInfo() throws IOException {
        return JSON.writeValueAsString(Map.of("table_id", tableId, "table_type", managed.get() ? "MANAGED" : "EXTERNAL",
                "storage_location", location, "data_source_format", sourceFormat));
    }

    private static void reply(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private DeltaLakeUnityCatalog resolver() {
        return resolver("vended");
    }

    private DeltaLakeUnityCatalog resolver(String mode) {
        var settings = new HashMap<>(props);
        settings.put("deltalake.uc.storage.mode", mode);
        var properties = (UnityCatalogProperties) DeltaLakeCatalogProperties.of(settings).getMetastore();
        return new DeltaLakeUnityCatalog(properties, new Configuration(), new RecordingConnectorContext());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void creationIdentityMatchesManagedAndExternalV0AndRejectsAnAppendBeforeBinding(boolean catalogManaged)
            throws Exception {
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext());
                var metadata = connector.getMetadata(null)) {
            var request = DeltaLakeDdlTest.table("t");
            if (!catalogManaged) {
                request.properties(Map.of("location", location));
            }
            metadata.createTable(null, request.build());
            var receipt = (DeltaLakeCreation) metadata.getTableHandleForDdl(null, "db", "t").orElseThrow();
            Assertions.assertEquals(catalogManaged, receipt.reference().managed);
            Assertions.assertEquals(tableId, receipt.reference().registrationId);
            var writes = connector.getWritePlanProvider();
            int before = requests.size();
            String expected = writes.getWriteMetadataIdentity(TestingConnectorSession.receiptSession(), receipt);
            Assertions.assertEquals(before, requests.size(), "Receipt identity performed catalog IO");
            var initial = new TestingConnectorSession("initial");
            var handle = metadata.getTableHandle(initial, "db", "t").orElseThrow();
            Assertions.assertEquals(expected, writes.getWriteMetadataIdentity(initial, handle));
            appendManaged(connector, 1, false, false);
            var binding = new TestingConnectorSession("bind");
            var changed = metadata.getTableHandle(binding, "db", "t").orElseThrow();
            Assertions.assertEquals(1, ((DeltaLakeTableHandle) changed).getVersion());
            Assertions.assertNotEquals(expected, writes.getWriteMetadataIdentity(binding, changed));
            var bound = new WriteRequest(changed,
                    writes.getWriteColumns(binding, changed, Optional.empty()).orElseThrow(), expected);
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> writes.planWrite(binding, bound));
            Assertions.assertTrue(failure.getMessage().contains("write metadata changed after binding"),
                    failure::getMessage);
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, receipt));
            Assertions.assertTrue(registered.get());
            Assertions.assertTrue(Files.isRegularFile(
                    warehouse.resolve("table/part-00000-a-b-c-d-1.c000.snappy.parquet")));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void filesystemResolverClearlyRejectsUnityCatalogCreations(boolean catalogManaged) throws Exception {
        try (var fileIO = new DeltaLakeCtasRollbackTest.GuardedFileIO(); var uc = resolver()) {
            var engine = DeltaLakeEngine.create(fileIO);
            var request = DeltaLakeDdlTest.table("t");
            if (!catalogManaged) {
                request.properties(Map.of("location", location));
            }
            var receipt = uc.createTable(engine, request.build()).orElseThrow();
            var replacement = new DeltaLakeFileSystemTableResolver(warehouse.toString(), fileIO);
            int requestsBefore = requests.size();
            int storageBefore = fileIO.calls;
            fileIO.armed = true;
            Assertions.assertAll(
                    () -> DeltaLakeCtasRollbackTest.assertRejectedRollback(
                            () -> replacement.rollbackCreate(engine, receipt), logFile(0)),
                    () -> Assertions.assertEquals(requestsBefore, requests.size()),
                    () -> Assertions.assertEquals(storageBefore, fileIO.calls),
                    () -> Assertions.assertTrue(registered.get()));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void unityCatalogRetainsAForeignFilesystemCreationWithoutIo(boolean catalogManaged) throws Exception {
        try (var fileIO = new DeltaLakeCtasRollbackTest.GuardedFileIO(); var uc = resolver()) {
            var engine = DeltaLakeEngine.create(fileIO);
            var request = DeltaLakeDdlTest.table("t");
            if (!catalogManaged) {
                request.properties(Map.of("location", location));
            }
            uc.createTable(engine, request.build());
            Path filesystemRoot = Files.createDirectories(warehouse.resolve("filesystem/db")).getParent();
            var original = new DeltaLakeFileSystemTableResolver(filesystemRoot.toString(), fileIO);
            var receipt = original.createTable(engine, DeltaLakeDdlTest.table("t").build()).orElseThrow();
            byte[] ucV0 = Files.readAllBytes(logFile(0));
            int requestsBefore = requests.size();
            int storageBefore = fileIO.calls;
            fileIO.armed = true;
            DeltaLakeCtasRollbackTest.assertRejectedRollback(() -> uc.rollbackCreate(engine, receipt),
                    filesystemRoot.resolve("db/t/_delta_log/00000000000000000000.json"));
            Assertions.assertEquals(requestsBefore, requests.size());
            Assertions.assertEquals(storageBefore, fileIO.calls);
            Assertions.assertTrue(registered.get());
            Assertions.assertArrayEquals(ucV0, Files.readAllBytes(logFile(0)));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void restoreManagedSchemaRecoversRatifiedCommit(boolean checkpoint) throws Exception {
        try (var uc = resolver()) {
            var request = DeltaLakeDdlTest.table("t");
            if (checkpoint) {
                request.properties(Map.of("delta.checkpointInterval", "1"));
            }
            uc.createTable(DefaultEngine.create(new Configuration()), request.build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext());
                var metadata = connector.getMetadata(null)) {
            var session = new TestingConnectorSession("alter");
            var table = metadata.getTableHandle(session, "db", "t").orElseThrow();
            metadata.addColumn(session, table, new ConnectorColumn("added",
                    org.apache.doris.connector.spi.ConnectorType.of("INT"), "", true, null), null);
            Path pointer = logFile(1).resolveSibling("_last_checkpoint");
            if (checkpoint) {
                Assertions.assertEquals(1, JSON.readTree(Files.readString(pointer)).get("version").asLong());
            }
            var next = new TestingConnectorSession("restore");
            var current = metadata.getTableHandle(next, "db", "t").orElseThrow();
            conflictAfterRatify.set(true);
            connector.getProcedureOps().execute(next, current, "RESTORE", Map.of("version", "0"), null, List.of());
            Assertions.assertEquals(2, catalogVersion.get());
            Assertions.assertEquals(checkpoint, Files.exists(logFile(2)));
            if (checkpoint) {
                Assertions.assertEquals(2, JSON.readTree(Files.readString(pointer)).get("version").asLong());
            }
            var read = new TestingConnectorSession("after-restore");
            var restored = metadata.getTableHandle(read, "db", "t").orElseThrow();
            Assertions.assertFalse(metadata.getColumnHandles(read, restored).containsKey("added"));
        }
    }

    @Test
    void creationIdentityRejectsAReplacementRegistrationAtTheSameDeltaLocation() throws Exception {
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext());
                var metadata = connector.getMetadata(null)) {
            metadata.createTable(null, DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build());
            var receipt = metadata.getTableHandleForDdl(null, "db", "t").orElseThrow();
            var writes = connector.getWritePlanProvider();
            String expected = writes.getWriteMetadataIdentity(TestingConnectorSession.receiptSession(), receipt);
            byte[] v0 = Files.readAllBytes(logFile(0));
            tableId = "replacement-registration";
            var binding = new TestingConnectorSession("replacement");
            var handle = metadata.getTableHandle(binding, "db", "t").orElseThrow();
            Assertions.assertNotEquals(expected, writes.getWriteMetadataIdentity(binding, handle));
            var bound = new WriteRequest(handle,
                    writes.getWriteColumns(binding, handle, Optional.empty()).orElseThrow(), expected);
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> writes.planWrite(binding, bound));
            Assertions.assertTrue(failure.getMessage().contains("write metadata changed after binding"),
                    failure::getMessage);
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, receipt));
            Assertions.assertTrue(registered.get());
            Assertions.assertArrayEquals(v0, Files.readAllBytes(logFile(0)));
            Assertions.assertFalse(Files.exists(logFile(1)));
            Assertions.assertFalse(requests.contains("DELETE tables/main.db.t"));
        }
    }

    @Test
    void readAndWriteGrantsDoNotShareClientKeysOrPermitReadMutations() throws Exception {
        var credentials = Map.of("AWS_ACCESS_KEY", "id", "AWS_SECRET_KEY", "test", "AWS_TOKEN", "token");
        var read = new DeltaLakeVendedFileIO.Grant("table", credentials, 0, DeltaLakeVendedFileIO.AccessMode.READ);
        var write = new DeltaLakeVendedFileIO.Grant("table", credentials, 0,
                DeltaLakeVendedFileIO.AccessMode.READ_WRITE);
        Assertions.assertNotEquals(read, write);
        try (var clients = new DeltaLakeVendedFileIO.Clients(new Configuration(), new RecordingConnectorContext());
                var io = new DeltaLakeVendedFileIO(clients, read, () -> read)) {
            Assertions.assertThrows(IOException.class, () -> io.delete(location));
            try (var reader = clients.borrow(read); var writer = clients.borrow(write)) {
                Assertions.assertNotSame(reader, writer);
            }
        }
    }

    @Test
    void externalCreateAndDropLeaveExistingStorageAndGuardFailedRegistration() throws Exception {
        var engine = DefaultEngine.create(new Configuration());
        var request = DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build();
        try (var uc = resolver()) {
            uc.createDatabase("db", Map.of());
            uc.dropDatabase("missing", true, true);
            uc.createTable(engine, request);
            var ref = uc.tableLocation("db", "t").orElseThrow();
            var handle = new DeltaLakeTableHandle("db", "t", ref,
                    ref.load(engine, uc, "db", "t", Optional.empty()));
            uc.dropTable(engine, handle);
            Assertions.assertFalse(registered.get());
            Assertions.assertTrue(Files.isRegularFile(warehouse.resolve("table/_delta_log/00000000000000000000.json")));
            Assertions.assertTrue(requests.contains("DELETE schemas/main.missing"));
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,replacement", "false,append", "true,replacement", "true,append"})
    void rollbackCannotUnregisterACompetitorAfterItsFinalCheck(boolean catalogManaged, String change)
            throws Exception {
        try (var fileIO = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext());
                var uc = resolver()) {
            var engine = DeltaLakeEngine.create(fileIO);
            var request = DeltaLakeDdlTest.table("t");
            if (!catalogManaged) {
                request.properties(Map.of("location", location));
            }
            var receipt = uc.createTable(engine, request.build()).orElseThrow();
            Path prepared = DeltaLakeCtasRollbackTest.prepareRivalData(warehouse.resolve("prepared.parquet"));
            AtomicInteger callbacks = new AtomicInteger();
            beforeDelete = () -> {
                callbacks.incrementAndGet();
                if ("replacement".equals(change)) {
                    tableId = "replacement-registration";
                } else {
                    Path root = warehouse.resolve("table");
                    Files.move(prepared, root.resolve("other.parquet"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                    long timestamp = System.currentTimeMillis() + 1;
                    if (catalogManaged) {
                        Files.createDirectories(root.resolve("_delta_log/_staged_commits"));
                        installRivalCommit(JSON.createObjectNode().put("version", 1).put("timestamp", timestamp));
                    } else {
                        var add = Map.of("add", Map.of("path", "other.parquet", "partitionValues", Map.of(),
                                "size", Files.size(root.resolve("other.parquet")), "modificationTime", timestamp,
                                "dataChange", true, "stats", "{\"numRecords\":1}"));
                        Files.writeString(logFile(1), JSON.writeValueAsString(add) + "\n");
                    }
                }
            };
            int requestsBefore = requests.size();
            var failure = Assertions.assertThrows(DorisConnectorException.class, () -> uc.rollbackCreate(engine, receipt));
            Assertions.assertTrue(failure.getMessage().contains("skipped"), failure::getMessage);
            Assertions.assertTrue(failure.getMessage().contains("DROP TABLE"));
            Assertions.assertEquals(0, callbacks.get(), "Rollback issued an unconditional DELETE");
            Assertions.assertEquals(requestsBefore, requests.size());
            Assertions.assertTrue(registered.get());
        }
    }

    @Test
    void rollbackUsesTheOriginalRegistrationAndDoesNotEraseExternalStorage() throws Exception {
        var engine = DefaultEngine.create(new Configuration());
        try (var uc = resolver()) {
            var request = DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build();
            var created = uc.createTable(engine, request).orElseThrow();
            tableId = "replacement";
            Assertions.assertThrows(DorisConnectorException.class, () -> uc.rollbackCreate(engine, created));
            Assertions.assertTrue(registered.get());
            tableId = "registration";
            Assertions.assertThrows(DorisConnectorException.class, () -> uc.rollbackCreate(engine, created));
            Assertions.assertTrue(registered.get());
            Assertions.assertTrue(Files.isDirectory(warehouse.resolve("table/_delta_log")));
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,pristine", "false,replacement", "false,append", "false,missing",
            "true,pristine", "true,replacement", "true,append", "true,missing"})
    void rollbackSkipsAllCatalogAndStorageAccess(boolean catalogManaged, String state) throws Exception {
        try (var fileIO = new DeltaLakeCtasRollbackTest.GuardedFileIO(); var uc = resolver()) {
            var engine = DeltaLakeEngine.create(fileIO);
            var request = DeltaLakeDdlTest.table("t");
            if (!catalogManaged) {
                request.properties(Map.of("location", location));
            }
            var receipt = uc.createTable(engine, request.build()).orElseThrow();
            if ("replacement".equals(state)) {
                tableId = "replacement-registration";
            } else if ("missing".equals(state)) {
                registered.set(false);
            } else if ("append".equals(state)) {
                Path prepared = DeltaLakeCtasRollbackTest.prepareRivalData(warehouse.resolve("rival.parquet"));
                if (catalogManaged) {
                    Files.move(prepared, warehouse.resolve("table/other.parquet"));
                    Files.createDirectories(warehouse.resolve("table/_delta_log/_staged_commits"));
                    installRivalCommit(JSON.createObjectNode().put("version", 1)
                            .put("timestamp", System.currentTimeMillis() + 1));
                } else {
                    DeltaLakeCtasRollbackTest.publishRival(warehouse.resolve("table"), prepared);
                }
                Assertions.assertEquals(1, receipt.reference().load(engine, uc, "db", "t", Optional.empty()).getVersion());
            }
            byte[] v0 = Files.readAllBytes(logFile(0));
            fileIO.getFileStatus(logFile(0).toString());
            Assertions.assertTrue(fileIO.calls > 0, "Storage counter did not observe its positive control");
            int storageBefore = fileIO.calls;
            int requestsBefore = requests.size();
            fileIO.armed = true;
            var failure = Assertions.assertThrows(DorisConnectorException.class, () -> uc.rollbackCreate(engine, receipt));
            Assertions.assertTrue(failure.getMessage().contains("atomic conditional table deletion"));
            Assertions.assertTrue(failure.getMessage().contains("DROP TABLE"));
            Assertions.assertEquals(storageBefore, fileIO.calls);
            Assertions.assertEquals(requestsBefore, requests.size());
            Assertions.assertArrayEquals(v0, Files.readAllBytes(logFile(0)));
            Assertions.assertEquals(!"missing".equals(state), registered.get());
        }
    }

    @Test
    void cacheInvalidationFailureIsSuppressedBehindTheRollbackHint() throws Exception {
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext());
                var metadata = connector.getMetadata(null)) {
            metadata.createTable(null, DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build());
            var receipt = metadata.getTableHandleForDdl(null, "db", "t").orElseThrow();
            DeltaLakeCtasRollbackTest.cache(connector).close();
            int before = requests.size();
            var failure = Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, receipt));
            Assertions.assertTrue(failure.getMessage().contains("skipped"));
            Assertions.assertTrue(failure.getMessage().contains("DROP TABLE"));
            Assertions.assertEquals(1, failure.getSuppressed().length);
            Assertions.assertInstanceOf(IllegalStateException.class, failure.getSuppressed()[0]);
            Assertions.assertTrue(failure.getSuppressed()[0].getMessage().contains("closed"));
            Assertions.assertEquals(before, requests.size());
            Assertions.assertTrue(registered.get());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {403, 409})
    void registrationFailureCannotDeleteV0AdoptedBeforeTheRejection(int status) throws Exception {
        registrationStatus.set(status);
        var captured = new java.util.concurrent.atomic.AtomicReference<byte[]>();
        AtomicInteger callbacks = new AtomicInteger();
        beforeRegistration = () -> {
            callbacks.incrementAndGet();
            captured.set(Files.readAllBytes(logFile(0)));
            registered.set(true);
            tableId = "adopter-registration";
        };
        try (var uc = resolver()) {
            var failure = Assertions.assertThrows(DorisConnectorException.class, () -> uc.createTable(
                    DefaultEngine.create(new Configuration()),
                    DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build()));
            Assertions.assertTrue(failure.getMessage().contains("HTTP " + status));
            Assertions.assertTrue(failure.getMessage().contains("automatic cleanup was skipped"));
            Assertions.assertFalse(failure.toString().contains(PRIVATE_BODY));
            Assertions.assertEquals(1, callbacks.get());
            Assertions.assertTrue(registered.get());
            Assertions.assertEquals("adopter-registration", tableId);
            Assertions.assertArrayEquals(captured.get(), Files.readAllBytes(logFile(0)));
            Assertions.assertFalse(requests.contains("DELETE tables/main.db.t"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsNonDeltaRegistrationBeforeAnyStorageOrGrant(boolean catalogManaged) throws Exception {
        registered.set(true);
        sourceFormat = "ICEBERG";
        try (var uc = resolver(); var io = new DeltaLakeCtasRollbackTest.GuardedFileIO()) {
            Assertions.assertTrue(uc.tableLocation("db", "t").isEmpty());
            requests.clear();
            io.armed = true;
            var request = DeltaLakeDdlTest.table("t");
            if (!catalogManaged) {
                request.properties(Map.of("location", location));
            }
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> uc.createTable(DeltaLakeEngine.create(io), request.build()));
            Assertions.assertTrue(failure.getMessage().contains("registration already exists"));
            Assertions.assertEquals(List.of("GET tables/main.db.t"), requests);
            Assertions.assertEquals(0, io.calls);
            Assertions.assertTrue(registered.get());
            Assertions.assertFalse(Files.exists(logFile(0)));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {403, 500})
    void registrationLookupFailureCannotInitializeStorage(int status) throws Exception {
        tableGetStatus = status;
        try (var uc = resolver(); var io = new DeltaLakeCtasRollbackTest.GuardedFileIO()) {
            io.armed = true;
            var failure = Assertions.assertThrows(DorisConnectorException.class, () -> uc.createTable(
                    DeltaLakeEngine.create(io), DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build()));
            Assertions.assertTrue(failure.getMessage().contains("HTTP " + status));
            Assertions.assertFalse(failure.toString().contains(PRIVATE_BODY));
            Assertions.assertEquals(List.of("GET tables/main.db.t"), requests);
            Assertions.assertEquals(0, io.calls);
            Assertions.assertFalse(Files.exists(logFile(0)));
        }
    }

    @Test
    void pathGrantDenialPreventsCloudInitialization() throws Exception {
        var engine = DefaultEngine.create(new Configuration());
        try (var uc = resolver()) {
            var request = DeltaLakeDdlTest.table("t").properties(Map.of("location", "s3a://warehouse/table%20name")).build();
            var error = Assertions.assertThrows(DorisConnectorException.class, () -> uc.createTable(engine, request));
            Assertions.assertFalse(error.toString().contains(PRIVATE_BODY));
            Assertions.assertEquals(List.of("GET tables/main.db.t", "POST temporary-path-credentials",
                    "PATH_CREATE_TABLE s3://warehouse/table%20name"), requests);
        }
    }

    @Test
    void managedCloudStagingUsesItsOwnReadWriteGrant() throws Exception {
        cloudStage.set(true);
        try (var uc = resolver()) {
            var denied = Assertions.assertThrows(DorisConnectorException.class, () -> uc.createTable(
                    DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build()));
            Assertions.assertTrue(denied.getMessage().contains("403"));
            Assertions.assertFalse(denied.getMessage().contains(PRIVATE_BODY));
            Assertions.assertEquals(List.of("GET tables/main.db.t", "POST " + DELTA_API + "staging-tables",
                    "GET delta/v1/staging-tables/" + MANAGED_ID + "/credentials"), requests);
        }
    }

    @Test
    void writePlanningReauthorizesACachedHandleAndCannotStartAfterRevocation() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()),
                    DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            var session = new TestingConnectorSession("a-b") {
                @Override
                public long allocateTransactionId() {
                    return 42;
                }
            };
            try (var metadata = connector.getMetadata(session);
                    ConnectorTransaction transaction = metadata.beginTransaction(session)) {
                var planner = connector.getWritePlanProvider();
                var table = metadata.getTableHandle(session, "db", "t").orElseThrow();
                Assertions.assertEquals(Set.of(WriteOperation.INSERT, WriteOperation.OVERWRITE,
                        WriteOperation.DELETE, WriteOperation.UPDATE, WriteOperation.MERGE,
                        WriteOperation.REWRITE),
                        planner.supportedOperations());
                var handle = new WriteRequest(table, planner.getWriteColumns(session, table, Optional.empty())
                        .orElseThrow(), planner.getWriteMetadataIdentity(session, table));
                denyWrite.set(true);
                var error = Assertions.assertThrows(DorisConnectorException.class, () -> planner.planWrite(session,
                        handle));
                Assertions.assertTrue(error.getMessage().contains("403"));
                Assertions.assertTrue(requests.containsAll(List.of("READ", "READ_WRITE")));
                try (var entries = Files.list(warehouse.resolve("table"))) {
                    Assertions.assertEquals(List.of("_delta_log"),
                            entries.map(p -> p.getFileName().toString()).toList());
                }
            }
        }
    }

    @Test
    void configuredExternalWriteUsesCatalogStorageOnlyAfterUnityCatalogAuthorization() throws Exception {
        String path = "s3://warehouse/table";
        Configuration conf = new Configuration();
        Map<String, String> configured = Map.of("AWS_ACCESS_KEY", "configured-id", "AWS_SECRET_KEY", "test");
        try (var uc = resolver("configured"); var io = new DeltaLakeFileIO(conf, new RecordingConnectorContext())) {
            var ref = new DeltaLakeTableReference(path, "registration", false);
            var engine = DefaultEngine.create(io);
            var write = uc.writeStorage(ref, engine, io, configured);
            Assertions.assertSame(engine, write.engine());
            Assertions.assertSame(io, write.io());
            Assertions.assertEquals(configured, write.backendProperties());
            Assertions.assertEquals(List.of("POST temporary-table-credentials", "READ_WRITE"), requests);

            var managedRef = new DeltaLakeTableReference(path, MANAGED_ID, true);
            var unsupported = Assertions.assertThrows(DorisConnectorException.class,
                    () -> uc.writeStorage(managedRef, engine, io, configured));
            Assertions.assertTrue(unsupported.getMessage().contains("require a UC EXTERNAL table"));
            denyWrite.set(true);
            var denied = Assertions.assertThrows(DorisConnectorException.class,
                    () -> uc.writeStorage(ref, engine, io, configured));
            Assertions.assertTrue(denied.getMessage().contains("403"));
        }
    }

    @Test
    void configuredExternalCreationUsesCatalogStorageAfterPathGrantWithoutAwsCredentials() throws Exception {
        var request = DeltaLakeDdlTest.table("t").properties(Map.of("location", "s3a://warehouse/table")).build();
        // Resolve authorized cloud storage to a local fixture, with no S3 connection or temporary credentials.
        try (var uc = resolver("configured");
                var io = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext()) {
                    @Override
                    public String resolvePath(String path) throws IOException {
                        return super.resolvePath(path.equals("s3://warehouse/table") ? location : path);
                    }
                }) {
            var engine = DefaultEngine.create(io);
            var denied = Assertions.assertThrows(DorisConnectorException.class, () -> uc.createTable(engine, request));
            Assertions.assertTrue(denied.getMessage().contains("403"));
            Assertions.assertFalse(Files.exists(logFile(0)));
            Assertions.assertFalse(requests.contains("POST tables"));

            pathGrantStatus.set(200);
            Assertions.assertTrue(uc.createTable(engine, request).isPresent());
            Assertions.assertTrue(Files.isRegularFile(logFile(0)));
            Assertions.assertTrue(registered.get());
            Assertions.assertEquals(List.of("GET tables/main.db.t", "POST temporary-path-credentials", "PATH_CREATE_TABLE s3://warehouse/table",
                    "GET tables/main.db.t", "POST temporary-path-credentials", "PATH_CREATE_TABLE s3://warehouse/table", "POST tables"),
                    requests);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {400, 403, 404, 409, 500})
    void externalRegistrationFailureRetainsPublishedV0(int status) throws Exception {
        registrationStatus.set(status);
        var request = DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build();
        if (status == 409) {
            String winner = Files.createDirectory(warehouse.resolve("winner")).toUri().toString();
            beforeRegistration = () -> {
                registered.set(true);
                location = winner;
            };
        }
        try (var uc = resolver()) {
            var error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> uc.createTable(DefaultEngine.create(new Configuration()), request));
            Assertions.assertTrue(error.getMessage().contains("HTTP " + status));
            Assertions.assertTrue(Files.isRegularFile(logFile(0)));
            Assertions.assertTrue(error.getMessage().contains("CREATE wrote v0"));
            Assertions.assertFalse(error.toString().contains(PRIVATE_BODY));
            Assertions.assertTrue(Files.isDirectory(warehouse.resolve("table")));
        }
    }

    @Test
    void registrationConflictPreservesV0AdoptedByConcurrentRegistration() throws Exception {
        registrationStatus.set(409);
        beforeRegistration = () -> registered.set(true);
        var request = DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build();
        try (var uc = resolver()) {
            var engine = DefaultEngine.create(new Configuration());
            var error = Assertions.assertThrows(DorisConnectorException.class, () -> uc.createTable(engine, request));
            Assertions.assertTrue(error.getMessage().contains("HTTP 409"));
            Assertions.assertTrue(Files.isRegularFile(logFile(0)));
            Assertions.assertTrue(registered.get());
        }
    }

    @Test
    void rejectsManagedRequiredPropertyConflictRegardlessOfKeyCase() throws Exception {
        var request = DeltaLakeDdlTest.table("t")
                .properties(Map.of("DELTA.ENABLEINCOMMITTIMESTAMPS", "false")).build();
        try (var uc = resolver()) {
            var error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> uc.createTable(DefaultEngine.create(new Configuration()), request));
            Assertions.assertEquals("Unity Catalog requires table property delta.enableInCommitTimestamps",
                    error.getMessage());
            Assertions.assertFalse(Files.exists(logFile(0)));
            Assertions.assertFalse(registered.get());
        }
    }

    @Test
    void writesMatchingManagedRequiredPropertyUnderCanonicalName() throws Exception {
        var request = DeltaLakeDdlTest.table("t")
                .properties(Map.of("DELTA.ENABLEINCOMMITTIMESTAMPS", "TrUE")).build();
        try (var uc = resolver()) {
            Assertions.assertTrue(uc.createTable(DefaultEngine.create(new Configuration()), request).isPresent());
            try (var rows = JSON.readerFor(JsonNode.class).<JsonNode>readValues(Files.readString(logFile(0)))) {
                while (rows.hasNextValue()) {
                    var row = rows.nextValue();
                    if (row.has("metaData")) {
                        var properties = row.path("metaData").path("configuration");
                        Assertions.assertEquals("true", properties.path("delta.enableInCommitTimestamps").asText());
                        Assertions.assertFalse(properties.has("DELTA.ENABLEINCOMMITTIMESTAMPS"));
                        return;
                    }
                }
            }
            Assertions.fail("Missing metadata in v0");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"append", "self-append", "overwrite", "delete-only"})
    void ratifiedOwnConflictRecoversWithoutAnotherManagedVersion(String mode) throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            appendManaged(connector, 1, false, false);
            conflictAfterRatify.set(true);
            if (!"delete-only".equals(mode)) {
                appendManaged(connector, 2, "overwrite".equals(mode), false, Map.of(), "self-append".equals(mode),
                        () -> { });
            } else {
                var session = new TestingConnectorSession("a-b") {
                    private ConnectorTransaction current;

                    @Override
                    public long allocateTransactionId() {
                        return 2;
                    }

                    @Override
                    public Optional<ConnectorTransaction> getCurrentTransaction() {
                        return Optional.ofNullable(current);
                    }

                    void bind(ConnectorTransaction tx) {
                        current = tx;
                    }
                };
                try (var metadata = connector.getMetadata(session); var tx = metadata.beginTransaction(session)) {
                    session.bind(tx);
                    var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
                    var provider = connector.getWritePlanProvider(handle);
                    provider.planWrite(session, new WriteRequest(handle, provider.getWriteColumns(session, handle,
                            Optional.empty()).orElseThrow(), provider.getWriteMetadataIdentity(session, handle),
                            true, Map.of()));
                    tx.commit();
                }
            }
            Assertions.assertEquals(2, catalogVersion.get(), "the confirmed commit must not be replayed at v3");
            Assertions.assertFalse(Files.exists(logFile(3)));
            Assertions.assertFalse(pending.stream().anyMatch(commit -> commit.path("version").asInt() > 2));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"registration", "path", "managed"})
    void ratifiedConflictWithChangedCatalogIdentityRemainsUnknown(String changed) throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            appendManaged(connector, 1, false, false);
            conflictAfterRatify.set(true);
            afterRatify = () -> {
                switch (changed) {
                    case "registration" -> tableId = "11111111-1111-1111-1111-111111111111";
                    case "path" -> location = warehouse.resolve("different").toUri().toString();
                    case "managed" -> managed.set(false);
                    default -> throw new AssertionError(changed);
                }
            };
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> appendManaged(connector, 2, false, false));
            Throwable cause = failure;
            while (!(cause instanceof java.sql.SQLException) && cause.getCause() != null) {
                cause = cause.getCause();
            }
            Assertions.assertInstanceOf(java.sql.SQLException.class, cause);
            Assertions.assertEquals("08007", ((java.sql.SQLException) cause).getSQLState());
            Assertions.assertEquals(2, catalogVersion.get());
            Assertions.assertTrue(Files.exists(warehouse.resolve("table/part-00000-a-b-c-d-2.c000.snappy.parquet")));
        }
    }

    @Test
    void ratifiedAlterConflictDoesNotApplyTheSchemaChangeTwice() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext());
                var metadata = connector.getMetadata(null)) {
            var session = new TestingConnectorSession("alter");
            var table = metadata.getTableHandle(session, "db", "t").orElseThrow();
            conflictAfterRatify.set(true);
            metadata.addColumn(session, table, new ConnectorColumn("added",
                    org.apache.doris.connector.spi.ConnectorType.of("INT"), "", true, null), null);
            Assertions.assertEquals(1, catalogVersion.get());
            var next = new TestingConnectorSession("after-alter");
            var current = metadata.getTableHandle(next, "db", "t").orElseThrow();
            Assertions.assertTrue(metadata.getColumnHandles(next, current).containsKey("added"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void managedCreateNeedsRatificationBeforeRecognizingV0(boolean ratified) throws Exception {
        finalizeStatus.set(503);
        finalizeBeforeError.set(ratified);
        try (var uc = resolver()) {
            if (ratified) {
                var receipt = uc.createTable(DefaultEngine.create(new Configuration()),
                        DeltaLakeDdlTest.table("t").build()).orElseThrow();
                var snapshot = receipt.reference().load(DefaultEngine.create(new Configuration()), uc,
                        "db", "t", Optional.of(0L));
                Assertions.assertEquals(DeltaKernelCompat.tableId(snapshot), receipt.id());
                Assertions.assertEquals(DeltaKernelCompat.writeFingerprint(snapshot), receipt.writeFingerprint());
            } else {
                var failure = Assertions.assertThrows(DorisConnectorException.class,
                        () -> uc.createTable(DefaultEngine.create(new Configuration()),
                                DeltaLakeDdlTest.table("t").build()));
                Throwable cause = failure;
                while (!(cause instanceof java.sql.SQLException) && cause.getCause() != null) {
                    cause = cause.getCause();
                }
                Assertions.assertInstanceOf(java.sql.SQLException.class, cause);
                Assertions.assertEquals("08007", ((java.sql.SQLException) cause).getSQLState());
            }
            Assertions.assertTrue(Files.exists(logFile(0)));
            Assertions.assertEquals(ratified, registered.get());
            Assertions.assertEquals(0, catalogVersion.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void managedSelfReadAppendRejectsAdvanceAndRatificationCollision(boolean atPublication) throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            appendManaged(connector, 1, false, false);
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> appendManaged(connector, 2, false, false, Map.of(), true, () -> {
                        if (atPublication) {
                            stagedConflicts.set(1);
                        } else {
                            appendManaged(connector, 3, false, true);
                        }
                    }));
            Assertions.assertTrue(failure.getMessage().contains("self-read"), failure::getMessage);
            Assertions.assertEquals(2, catalogVersion.get());
            Assertions.assertFalse(Files.exists(warehouse.resolve("table/part-00000-a-b-c-d-2.c000.snappy.parquet")));
        }
    }

    @Test
    void managedAppendExhaustsTenRebasesWithInsertDiagnostic() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            stagedConflicts.set(11);
            var error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> appendManaged(connector, 1, false, false));
            Assertions.assertEquals("Delta INSERT exhausted 10 retries", error.getMessage());
            Assertions.assertEquals(11, catalogVersion.get());
            Assertions.assertFalse(Files.exists(warehouse.resolve("table/part-00000-a-b-c-d-1.c000.snappy.parquet")));
        }
    }

    @Test
    void crossCatalogCoordinateLoadsUnbackfilledManagedVersionWithTheCallersOwnClient() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        try (var owner = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext());
                var caller = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext() {
                    @Override
                    public long getCatalogId() {
                        return 43;
                    }
                });
                var ownerMetadata = owner.getMetadata(null);
                var callerMetadata = caller.getMetadata(null)) {
            var ownerSession = new TestingConnectorSession("cross-catalog");
            ConnectorStatementScope scope = ownerSession.getStatementScope();
            var callerSession = new TestingConnectorSession("cross-catalog") {
                @Override
                public long getCatalogId() {
                    return 43;
                }

                @Override
                public ConnectorStatementScope getStatementScope() {
                    return scope;
                }
            };
            try {
                var first = ownerMetadata.getTableHandle(new TestingConnectorSession("warm-owner"),
                        "db", "t").orElseThrow();
                var second = callerMetadata.getTableHandle(new TestingConnectorSession("warm-caller"),
                        "db", "t").orElseThrow();
                appendManaged(owner, 1, false, true);
                Assertions.assertEquals(1, catalogVersion.get());
                Assertions.assertFalse(Files.exists(logFile(1)));
                String identity = owner.getWritePlanProvider(first).getWriteMetadataIdentity(ownerSession, first);
                Assertions.assertTrue(identity.contains(":1:"));
                int requestsBefore = requests.size();
                failManagedRead.set(true);
                Assertions.assertThrows(RuntimeException.class,
                        () -> callerMetadata.beginQuerySnapshot(callerSession, second));
                Assertions.assertFalse(failManagedRead.get(), "the caller must use its own managed client");
                Assertions.assertTrue(requests.size() > requestsBefore);
                var refreshed = (DeltaLakeTableHandle) callerMetadata.getTableHandle(
                        new TestingConnectorSession("after-failed-load"), "db", "t").orElseThrow();
                Assertions.assertEquals(1, refreshed.getVersion(), "failed alignment must invalidate cached v0");
                var pin = callerMetadata.beginQuerySnapshot(callerSession, second).orElseThrow();
                Assertions.assertEquals(1, pin.getSnapshotId());
                var aligned = (DeltaLakeTableHandle) callerMetadata.applySnapshot(callerSession, second, pin);
                var ownerPin = ownerMetadata.beginQuerySnapshot(ownerSession, first).orElseThrow();
                var ownerAligned = (DeltaLakeTableHandle) ownerMetadata.applySnapshot(ownerSession, first, ownerPin);
                Assertions.assertNotSame(ownerAligned.snapshot(null, null), aligned.snapshot(null, null));
                Assertions.assertFalse(Files.exists(logFile(1)), "reading must preserve the staged-commit path");
            } finally {
                scope.closeAll();
            }
        }
    }

    @Test
    void externalDeleteCannotPublishAfterItsWriteGrantIsRevoked() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()),
                    DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            appendManaged(connector, 1, false, false);
            var session = new TestingConnectorSession("e-f", Map.of("enable_strict_consistency_dml", "true")) {
                private ConnectorTransaction current;

                @Override
                public long allocateTransactionId() {
                    return 2;
                }

                @Override
                public Optional<ConnectorTransaction> getCurrentTransaction() {
                    return Optional.ofNullable(current);
                }
            };
            try (var metadata = connector.getMetadata(session); var txn = metadata.beginTransaction(session)) {
                session.current = txn;
                var table = metadata.getTableHandle(session, "db", "t").orElseThrow();
                metadata.validateRowLevelDmlMode(session, table, WriteOperation.DELETE);
                var planner = connector.getWritePlanProvider();
                String bound = planner.getWriteMetadataIdentity(session, table);
                connector.getScanPlanProvider(table).planScan(session, ConnectorScanRequest.builder(table,
                        List.of(DeltaLakeDeleteScan.Locator.INSTANCE)).build());
                var sink = planner.planWrite(session, new DeltaLakeDeleteCommitTest.Request(table, bound))
                        .getDataSink().getDeltalakeTableSink();
                String path = sink.getDeleteTargetFiles().keySet().iterator().next();
                var removal = new TDeltaLakeCommitData().setReferencedDataFilePath(path)
                        .setEntryType(TDeltaLakeCommitEntryType.REMOVE_WHOLE_FILE)
                        .setSourceNumRecords(1).setAffectedRows(1);
                txn.addCommitData(new TSerializer(new TBinaryProtocol.Factory()).serialize(removal));
                requests.clear();
                denyWrite.set(true);
                var failure = Assertions.assertThrows(DorisConnectorException.class, txn::commit);
                Assertions.assertTrue(failure.getMessage().contains("403"), failure::getMessage);
                Assertions.assertTrue(requests.contains("READ_WRITE"));
                Assertions.assertFalse(Files.exists(logFile(2)));
            }
        }
    }

    @Test
    void externalDeleteRequiresFreshWriteAuthorizationAndTheSameRegistration() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()),
                    DeltaLakeDdlTest.table("t").properties(Map.of("location", location)).build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            appendManaged(connector, 1, false, false);
            var session = new TestingConnectorSession("e-f");
            try (var metadata = connector.getMetadata(session)) {
                var table = metadata.getTableHandle(session, "db", "t").orElseThrow();
                metadata.validateRowLevelDmlMode(session, table, WriteOperation.DELETE);
                String bound = connector.getWritePlanProvider().getWriteMetadataIdentity(session, table);
                requests.clear();
                denyWrite.set(true);
                var denied = Assertions.assertThrows(DorisConnectorException.class,
                        () -> metadata.deleteUsingMetadata(session, table,
                                Optional.of(ConnectorLiteral.ofBoolean(true)), bound, () -> false));
                Assertions.assertTrue(denied.getMessage().contains("403"), denied::getMessage);
                Assertions.assertTrue(requests.contains("READ_WRITE"));
                denyWrite.set(false);
                tableId = "new-registration";
                Assertions.assertThrows(DorisConnectorException.class, () -> metadata.deleteUsingMetadata(
                        session, table, Optional.of(ConnectorLiteral.ofBoolean(true)), bound, () -> false));
                Assertions.assertTrue(Files.isRegularFile(logFile(1)));
                Assertions.assertFalse(Files.exists(logFile(2)));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"responseLost", "ratified409", "rival409", "reloadFailed", "replacedAfterRatify"})
    void deleteDistinguishesUnpublishedCatalogCommitsFromAStagingFile(String mode) throws Exception {
        try (var uc = resolver();
                var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
            appendManaged(connector, 1, false, false);
            var session = new TestingConnectorSession("e-f");
            try (var metadata = connector.getMetadata(session)) {
                var table = metadata.getTableHandle(session, "db", "t").orElseThrow();
                metadata.validateRowLevelDmlMode(session, table, WriteOperation.DELETE);
                String bound = connector.getWritePlanProvider().getWriteMetadataIdentity(session, table);
                switch (mode) {
                    case "responseLost" -> loseResponse.set(true);
                    case "ratified409" -> conflictAfterRatify.set(true);
                    case "rival409" -> stagedConflicts.set(1);
                    case "reloadFailed" -> failAfterRatify.set(true);
                    case "replacedAfterRatify" -> {
                        conflictAfterRatify.set(true);
                        afterRatify = () -> tableId = "replacement";
                    }
                    default -> throw new AssertionError(mode);
                }
                if ("rival409".equals(mode) || "replacedAfterRatify".equals(mode)) {
                    var failure = Assertions.assertThrows(DorisConnectorException.class,
                            () -> metadata.deleteUsingMetadata(session, table,
                                    Optional.of(ConnectorLiteral.ofBoolean(true)), bound, () -> false));
                    Assertions.assertTrue(failure.getMessage().contains("rival409".equals(mode)
                            ? "conflicts with version 2" : "state is unknown"), failure::getMessage);
                } else {
                    var count = metadata.deleteUsingMetadata(session, table,
                            Optional.of(ConnectorLiteral.ofBoolean(true)), bound, () -> false);
                    Assertions.assertEquals(1, count.orElseThrow());
                }
                Assertions.assertEquals(2, catalogVersion.get());
                Assertions.assertFalse(Files.exists(logFile(2)));
                Assertions.assertFalse(Files.exists(logFile(3)));
                String name = pending.stream().filter(item -> item.path("version").asLong() == 2)
                        .findFirst().orElseThrow().path("file-name").asText();
                String actual = Files.readString(warehouse.resolve("table/_delta_log/_staged_commits").resolve(name));
                Assertions.assertEquals(!"rival409".equals(mode), actual.contains("\"remove\""));
                Assertions.assertEquals(!"rival409".equals(mode), actual.contains("\"operation\":\"DELETE\""));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void publishedManagedCommitCreatesCheckpoint(boolean recover) throws Exception {
        var engine = DefaultEngine.create(new Configuration());
        try (var uc = resolver();
                var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            var creation = uc.createTable(engine, DeltaLakeDdlTest.table("t")
                    .properties(Map.of("delta.checkpointInterval", "1")).build()).orElseThrow();
            conflictAfterRatify.set(recover);
            appendManaged(connector, 1, false, false);
            Assertions.assertTrue(Files.isRegularFile(logFile(1)));
            Path log = logFile(1).getParent();
            JsonNode pointer = JSON.readTree(Files.readString(log.resolve("_last_checkpoint")));
            Assertions.assertEquals(1, pointer.get("version").asLong());
            Assertions.assertEquals(1, pointer.get("numOfAddFiles").asLong());
            Assertions.assertTrue(Files.isRegularFile(log.resolve(pointer.at("/v2Checkpoint/path").asText())));
            var snapshot = uc.managedWriteSnapshot(engine, "db", "t", creation.reference(), Optional.empty(), c -> c);
            Assertions.assertEquals(Optional.of(1L), snapshot.getLogSegment().getCheckpointVersionOpt());

            var session = new TestingConnectorSession("e-f");
            try (var metadata = connector.getMetadata(session)) {
                var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
                metadata.validateRowLevelDmlMode(session, handle, WriteOperation.DELETE);
                String binding = connector.getWritePlanProvider().getWriteMetadataIdentity(session, handle);
                conflictAfterRatify.set(recover);
                var rows = metadata.deleteUsingMetadata(session, handle,
                        Optional.of(ConnectorLiteral.ofBoolean(true)), binding, () -> false);
                Assertions.assertEquals(1, rows.orElseThrow());
            }
            Assertions.assertTrue(Files.isRegularFile(logFile(2)));
            pointer = JSON.readTree(Files.readString(log.resolve("_last_checkpoint")));
            Assertions.assertEquals(2, pointer.get("version").asLong());
            Assertions.assertEquals(0, pointer.get("numOfAddFiles").asLong());
            snapshot = uc.managedWriteSnapshot(engine, "db", "t", creation.reference(), Optional.empty(), c -> c);
            Assertions.assertEquals(Optional.of(2L), snapshot.getLogSegment().getCheckpointVersionOpt());
        }
    }

    @Test
    void managedCommitKeepsExplicitCdcAlongsideFileChangesBeforeBackfill() throws Exception {
        var engine = DefaultEngine.create(new Configuration());
        try (var uc = resolver();
                var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            var creation = uc.createTable(engine, DeltaLakeDdlTest.table("t")
                    .properties(Map.of("delta.enableChangeDataFeed", "true")).build()).orElseThrow();
            appendManaged(connector, 1, false, false);
            var base = uc.managedWriteSnapshot(engine, "db", "t", creation.reference(), Optional.empty(), c -> c);
            var handle = new DeltaLakeTableHandle("db", "t", creation.reference(), base);
            DeltaLakeDeleteActionsTest.publishMixed(engine, base, uc, handle);
            Assertions.assertEquals(2, catalogVersion.get());
            Assertions.assertFalse(Files.exists(logFile(2)));
            String file = pending.stream().filter(entry -> entry.path("version").asInt() == 2)
                    .findFirst().orElseThrow().path("file-name").asText();
            DeltaLakeDeleteActionsTest.assertMixed(warehouse.resolve("table/_delta_log/_staged_commits").resolve(file));
        }
    }

    @Test
    void managedCreateRatifiesAndRecoversAnUnpublishedCommitThenAdvertisesBackfill() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        Assertions.assertTrue(registered.get());
        Assertions.assertTrue(requests.contains("POST " + DELTA_API + "staging-tables"));
        Assertions.assertTrue(requests.contains("POST " + DELTA_API + "tables"));
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            for (int n = 1; n <= 5; n++) {
                appendManaged(connector, n, false, n == 1);
                Assertions.assertEquals(n, catalogVersion.get());
                if (n == 1) {
                    Assertions.assertFalse(Files.exists(logFile(1)));
                    Assertions.assertEquals(1, pending.size());
                }
            }
            Assertions.assertTrue(Files.isRegularFile(logFile(4)));
            Assertions.assertEquals(4, backfilled.get());
        }
    }

    @Test
    void catalogConflictRebasesAppendButRejectsOverlappingStagedOverwrite() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            stagedConflicts.set(1);
            appendManaged(connector, 1, false, false);
            Assertions.assertEquals(2, catalogVersion.get());
            Assertions.assertFalse(Files.exists(logFile(1)));
            stagedConflicts.set(1);
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> appendManaged(connector, 2, true, false));
            Assertions.assertTrue(failure.getMessage().contains("conflicts with OVERWRITE"), failure::getMessage);
            Assertions.assertEquals(3, catalogVersion.get());
            Assertions.assertFalse(Files.exists(warehouse.resolve("table/part-00000-a-b-c-d-2.c000.snappy.parquet")));
            Assertions.assertTrue(Files.exists(warehouse.resolve("table/part-00000-a-b-c-d-1.c000.snappy.parquet")));
        }
    }

    @Test
    void staticOverwriteCanRebaseAcrossAStagedAppendToAnotherPartition() throws Exception {
        try (var uc = resolver()) {
            var partition = DeltaLakeDdlTest.partition(ConnectorPartitionSpec.Style.IDENTITY, false, "ID");
            uc.createTable(DefaultEngine.create(new Configuration()),
                    DeltaLakeDdlTest.table("t").partitionSpec(partition).build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            rivalPartition = Map.of("ID", "2");
            stagedConflicts.set(1);
            appendManaged(connector, 1, true, false, Map.of("ID", "1"));
            Assertions.assertEquals(2, catalogVersion.get());
            Assertions.assertFalse(Files.exists(logFile(1)));
            Assertions.assertEquals(2, pending.size());
        }
    }

    @Test
    void failedReloadForPublicationDoesNotFailARatifiedWrite() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        try (var connector = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            for (int n = 1; n <= 4; n++) {
                failAfterRatify.set(n == 4);
                appendManaged(connector, n, false, false);
            }
            Assertions.assertFalse(failManagedRead.get());
            Assertions.assertEquals(4, catalogVersion.get());
            Assertions.assertFalse(Files.exists(logFile(4)));
            appendManaged(connector, 5, false, false);
            Assertions.assertTrue(Files.isRegularFile(logFile(4)));
        }
    }

    @Test
    void vacuumOnManagedTableGatesByPropertyAndProtectsUnbackfilledStagedCommits() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        Path orphan = warehouse.resolve("table/expired-orphan.parquet");
        Files.writeString(orphan, "orphan-bytes");
        Files.setLastModifiedTime(orphan,
                java.nio.file.attribute.FileTime.fromMillis(System.currentTimeMillis() - 30L * 24 * 3_600_000L));

        try (var gated = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            appendManaged(gated, 1, false, false);
            Assertions.assertFalse(Files.exists(logFile(1)));
            var session = new TestingConnectorSession("v-gated");
            try (var meta = gated.getMetadata(session)) {
                var handle = meta.getTableHandle(session, "db", "t").orElseThrow();
                var err = Assertions.assertThrows(DorisConnectorException.class,
                        () -> gated.getProcedureOps().execute(session, handle, "vacuum", Map.of(), null, List.of()));
                Assertions.assertTrue(err.getMessage().contains(DeltaLakeCatalogProperties.MANAGED_MAINTENANCE));
            }
            Assertions.assertTrue(Files.exists(orphan));
        }

        Map<String, String> enabledProps = new HashMap<>(props);
        enabledProps.put(DeltaLakeCatalogProperties.MANAGED_MAINTENANCE, "true");
        try (var enabled = new DeltaLakeConnectorProvider().create(enabledProps, new RecordingConnectorContext())) {
            var session = new TestingConnectorSession("v-enabled");
            try (var meta = enabled.getMetadata(session)) {
                var handle = meta.getTableHandle(session, "db", "t").orElseThrow();
                var dry = enabled.getProcedureOps().execute(
                        session, handle, "vacuum", Map.of("dry_run", "true"), null, List.of());
                Assertions.assertEquals(1, dry.getRows().size());
                Assertions.assertTrue(dry.getRows().get(0).get(0).endsWith("expired-orphan.parquet"));

                var run = enabled.getProcedureOps().execute(
                        session, handle, "vacuum", Map.of(), null, List.of());
                Assertions.assertEquals("1", run.getRows().get(0).get(1));
            }
            Assertions.assertFalse(Files.exists(orphan));
            Assertions.assertTrue(Files.exists(
                    warehouse.resolve("table/part-00000-a-b-c-d-1.c000.snappy.parquet")));
        }
    }

    @Test
    void optimizeOnManagedTableGatesByPropertyAndCommitsThroughUcCommitter() throws Exception {
        try (var uc = resolver()) {
            uc.createTable(DefaultEngine.create(new Configuration()), DeltaLakeDdlTest.table("t").build());
        }
        try (var gated = new DeltaLakeConnectorProvider().create(props, new RecordingConnectorContext())) {
            appendManaged(gated, 1, false, false);
            appendManaged(gated, 2, false, false);
            var session = new TestingConnectorSession("11-22");
            try (var meta = gated.getMetadata(session)) {
                var handle = meta.getTableHandle(session, "db", "t").orElseThrow();
                var err = Assertions.assertThrows(DorisConnectorException.class,
                        () -> gated.getProcedureOps().planRewrite(session, handle, "optimize",
                                Map.of(), null, List.of()));
                Assertions.assertTrue(err.getMessage().contains(DeltaLakeCatalogProperties.MANAGED_MAINTENANCE));
            }
        }

        Map<String, String> enabledProps = new HashMap<>(props);
        enabledProps.put(DeltaLakeCatalogProperties.MANAGED_MAINTENANCE, "true");
        try (var enabled = new DeltaLakeConnectorProvider().create(enabledProps, new RecordingConnectorContext())) {
            var session = new TestingConnectorSession("33-44") {
                @Override
                public long allocateTransactionId() {
                    return 99L;
                }
            };
            try (var meta = enabled.getMetadata(session)) {
                var handle = meta.getTableHandle(session, "db", "t").orElseThrow();
                var groups = enabled.getProcedureOps().planRewrite(
                        session, handle, "optimize", Map.of(), null, List.of());
                Assertions.assertEquals(1, groups.size());
                Assertions.assertEquals(2, groups.get(0).getDataFileCount());

                try (var tx = (DeltaLakeConnectorTransaction) meta.beginTransaction(session)) {
                    var groupSession = new TestingConnectorSession("55-66") {
                        @Override
                        public Optional<ConnectorTransaction> getCurrentTransaction() {
                            return Optional.of(tx);
                        }
                    };
                    groupSession.getStatementScope().computeIfAbsent(
                            org.apache.doris.connector.spi.procedure.ConnectorRewriteGroup.REWRITE_GROUP_ID_SCOPE_KEY,
                            () -> groups.get(0).getGroupId());
                    var planner = enabled.getWritePlanProvider();
                    var writeCols = planner.getWriteColumns(groupSession, handle, Optional.empty()).orElseThrow();
                    var boundCols = new java.util.ArrayList<>(writeCols);
                    boundCols.addAll(planner.getSyntheticWriteColumns(groupSession, handle));
                    var writeReq = new WriteRequest(handle, writeCols,
                            planner.getWriteMetadataIdentity(groupSession, handle), false, Map.of(),
                            org.apache.doris.connector.spi.handle.WriteOperation.REWRITE, boundCols);
                    var sink = planner.planWrite(groupSession, writeReq).getDataSink().getDeltalakeTableSink();

                    String outName = "part-00000-55-66-c-d-0.c000.snappy.parquet";
                    Path outDisk = warehouse.resolve("table/" + outName);
                    Files.write(outDisk, new byte[] {1, 2, 3, 4});
                    var commitData = new org.apache.doris.thrift.TDeltaLakeCommitData()
                            .setFilePath(sink.getOriginalOutputPath() + "/" + outName)
                            .setFileSize(Files.size(outDisk))
                            .setModificationTime(Files.getLastModifiedTime(outDisk).toMillis())
                            .setRowCount(2L)
                            .setPartitionValues(List.of())
                            .setPartitionNullMask(List.of());
                    tx.addCommitData(new org.apache.thrift.TSerializer(
                            new org.apache.thrift.protocol.TBinaryProtocol.Factory()).serialize(commitData));
                    tx.registerRewriteSourceFiles(groups.get(0).getDataFilePaths());
                    tx.commit();

                    var result = enabled.getProcedureOps()
                            .buildSessionRewriteResult(session, handle, "optimize", null, tx).orElseThrow();
                    Assertions.assertEquals("1", result.getRows().get(0).get(1));
                    Assertions.assertEquals("2", result.getRows().get(0).get(2));
                }
            }
            Assertions.assertEquals(3, catalogVersion.get());
        }
    }

    private java.nio.file.Path logFile(int version) {
        return warehouse.resolve("table/_delta_log").resolve(String.format("%020d.json", version));
    }

    private void appendManaged(Connector connector, int sequence, boolean overwrite, boolean lose) throws Exception {
        appendManaged(connector, sequence, overwrite, lose, Map.of());
    }

    private void appendManaged(Connector connector, int sequence, boolean overwrite, boolean lose,
            Map<String, String> spec) throws Exception {
        appendManaged(connector, sequence, overwrite, lose, spec, false, () -> { });
    }

    @FunctionalInterface
    private interface CommitCheckpoint {
        void run() throws Exception;
    }

    private void appendManaged(Connector connector, int sequence, boolean overwrite, boolean lose,
            Map<String, String> spec, boolean selfRead, CommitCheckpoint checkpoint) throws Exception {
        var session = new TestingConnectorSession("a-b") {
            private ConnectorTransaction current;

            @Override
            public long allocateTransactionId() {
                return sequence;
            }

            @Override
            public Optional<ConnectorTransaction> getCurrentTransaction() {
                return Optional.ofNullable(current);
            }

            TestingConnectorSession bindTransaction(ConnectorTransaction tx) {
                current = tx;
                return this;
            }
        };
        try (var metadata = connector.getMetadata(session);
                var transaction = metadata.beginTransaction(session)) {
            session.bindTransaction(transaction);
            var planner = connector.getWritePlanProvider();
            var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
            var sink = planner.planWrite(session, new WriteRequest(handle, planner.getWriteColumns(session, handle,
                    Optional.empty()).orElseThrow(), planner.getWriteMetadataIdentity(session, handle), overwrite, spec))
                    .getDataSink().getDeltalakeTableSink();
            String relative = (spec.isEmpty() ? "" : "ID=1/")
                    + "part-00000-a-b-c-d-" + sequence + ".c000.snappy.parquet";
            Path file = warehouse.resolve("table").resolve(relative);
            Files.createDirectories(file.getParent());
            Files.writeString(file, "test-file-status");
            String path = sink.getOriginalOutputPath() + "/" + relative;
            var data = new TDeltaLakeCommitData().setFilePath(path).setFileSize(Files.size(file))
                    .setRowCount(1).setModificationTime(Files.getLastModifiedTime(file).toMillis())
                    .setPartitionValues(spec.isEmpty() ? List.of() : List.of("1"))
                    .setPartitionNullMask(spec.isEmpty() ? List.of() : List.of(false));
            transaction.addCommitData(new TSerializer(new TBinaryProtocol.Factory()).serialize(data));
            if (selfRead) {
                var pin = metadata.beginQuerySnapshot(session, handle).orElseThrow();
                metadata.applySnapshot(session, handle, pin);
            }
            checkpoint.run();
            loseResponse.set(lose);
            transaction.commit();
            Assertions.assertTrue(Files.exists(file));
        }
    }

    private record WriteRequest(ConnectorTableHandle getTableHandle, List<ConnectorColumn> getColumns,
            String getBoundWriteMetadataIdentity, boolean isOverwrite, Map<String, String> getStaticPartitionSpec,
            org.apache.doris.connector.spi.handle.WriteOperation getWriteOperation,
            List<ConnectorColumn> getBoundTargetColumns)
            implements ConnectorWriteHandle {
        WriteRequest(ConnectorTableHandle handle, List<ConnectorColumn> columns, String identity,
                boolean overwrite, Map<String, String> spec) {
            this(handle, columns, identity, overwrite, spec,
                    org.apache.doris.connector.spi.handle.WriteOperation.INSERT, columns);
        }

        WriteRequest(ConnectorTableHandle handle, List<ConnectorColumn> columns, String identity) {
            this(handle, columns, identity, false, Map.of());
        }
    }
}
