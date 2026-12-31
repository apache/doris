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

import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionSpec;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.ConnectorTransaction;
import org.apache.doris.connector.spi.handle.ConnectorWriteHandle;
import org.apache.doris.connector.spi.handle.WriteOperation;
import org.apache.doris.connector.spi.pushdown.ConnectorLiteral;
import org.apache.doris.thrift.TDeltaLakeCommitData;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.services.glue.model.GlueException;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

class DeltaLakeGlueWriteTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String CATALOG = "123456789012";
    private static final String ACCESS_KEY = "fixture-access-key";
    private static final String SECRET_KEY = "fixture-secret-key";
    private static final String SESSION_TOKEN = "fixture-session-token";
    private static final String V0 = "_delta_log/00000000000000000000.json";

    @TempDir
    Path warehouse;
    private HttpServer server;
    private final Map<String, ObjectNode> databases = new ConcurrentHashMap<>();
    private final Map<String, ObjectNode> tables = new ConcurrentHashMap<>();
    private final List<Call> calls = new CopyOnWriteArrayList<>();

    @FunctionalInterface
    private interface DeleteCheckpoint {
        void run() throws IOException;
    }

    private DeleteCheckpoint beforeDelete = () -> { };

    @FunctionalInterface
    private interface RegistrationCheckpoint {
        void run(ObjectNode input) throws IOException;
    }

    private RegistrationCheckpoint beforeRegistration = input -> { };

    private volatile String createError;
    private volatile boolean denyUpdate;
    private volatile boolean denyGetTable;

    private record Call(String operation, JsonNode request, boolean signed) {
    }

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::glueRequest);
        server.start();
        databases.put("db", JSON.createObjectNode().put("Name", "db").put("LocationUri", uri("db")));
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
        Assertions.assertFalse(calls.isEmpty());
        Assertions.assertTrue(calls.stream().allMatch(Call::signed), "Expected signed Glue catalog requests");
        Assertions.assertTrue(calls.stream().allMatch(call -> CATALOG.equals(call.request().path("CatalogId")
                .asText())), "Expected CatalogId on every Glue request");
    }

    private Connector connect() {
        return new DeltaLakeConnectorProvider().create(Map.of("deltalake.catalog.type", "glue",
                "glue.endpoint", "http://127.0.0.1:" + server.getAddress().getPort(), "glue.region", "us-west-2",
                "glue.catalog_id", CATALOG, "glue.access_key", ACCESS_KEY, "glue.secret_key", SECRET_KEY,
                "glue.session_token", SESSION_TOKEN), new RecordingConnectorContext());
    }

    private String uri(String path) {
        return warehouse.resolve(path).toUri().toString();
    }

    private List<JsonNode> requests(String operation) {
        return calls.stream().filter(call -> operation.equals(call.operation())).map(Call::request).toList();
    }

    private void glueRequest(HttpExchange exchange) throws IOException {
        try (exchange) {
            var headers = exchange.getRequestHeaders();
            String signature = headers.getFirst("Authorization");
            boolean signed = signature != null && signature.startsWith("AWS4-HMAC-SHA256 Credential=" + ACCESS_KEY)
                    && signature.contains("/us-west-2/glue/aws4_request")
                    && SESSION_TOKEN.equals(headers.getFirst("X-Amz-Security-Token"));
            String op = headers.getFirst("X-Amz-Target").split("\\.")[1];
            JsonNode request = JSON.readTree(exchange.getRequestBody());
            calls.add(new Call(op, request, signed));
            String name = request.path("Name").asText();
            Map<String, ?> result = Map.of();
            String error = null;
            int status = 400;
            switch (op) {
                case "CreateDatabase" -> {
                    ObjectNode input = (ObjectNode) request.get("DatabaseInput");
                    databases.put(input.get("Name").asText(), input);
                }
                case "GetDatabase" -> {
                    if (databases.containsKey(name)) {
                        result = Map.of("Database", databases.get(name));
                    } else {
                        error = "EntityNotFoundException";
                    }
                }
                case "GetTables" -> {
                    if (databases.containsKey(request.path("DatabaseName").asText())) {
                        result = request.has("NextToken") ? Map.of("TableList", List.copyOf(tables.values()))
                                : Map.of("TableList", List.of(), "NextToken", "page-two");
                    } else {
                        error = "EntityNotFoundException";
                    }
                }
                case "DeleteDatabase" -> {
                    if (databases.remove(name) == null) {
                        error = "EntityNotFoundException";
                    } else {
                        tables.clear();
                    }
                }
                case "GetTable" -> {
                    if (denyGetTable) {
                        error = "AccessDeniedException";
                        status = 403;
                    } else if (tables.containsKey(name)) {
                        result = Map.of("Table", tables.get(name));
                    } else {
                        error = "EntityNotFoundException";
                    }
                }
                case "CreateTable" -> {
                    ObjectNode input = (ObjectNode) request.get("TableInput").deepCopy();
                    String table = input.path("Name").asText();
                    RegistrationCheckpoint callback = beforeRegistration;
                    beforeRegistration = ignored -> { };
                    callback.run(input);
                    switch (createError == null ? "" : createError) {
                        case "AlreadyExistsException" -> {
                            ((ObjectNode) input.get("Parameters")).removeAll().put("table_type", "ICEBERG");
                            tables.put(table, input.put("VersionId", "1"));
                            error = createError;
                            status = 409;
                        }
                        case "InternalServiceException" -> {
                            error = createError;
                            status = 500;
                        }
                        case "" -> tables.put(table, input.put("VersionId", "1"));
                        default -> error = createError;
                    }
                }
                case "UpdateTable" -> {
                    if (denyUpdate) {
                        error = "AccessDeniedException";
                    } else {
                        ObjectNode input = (ObjectNode) request.get("TableInput").deepCopy();
                        tables.put(input.path("Name").asText(), input.put("VersionId", "2"));
                    }
                }
                case "DeleteTable" -> {
                    DeleteCheckpoint callback = beforeDelete;
                    beforeDelete = () -> { };
                    callback.run();
                    tables.remove(name);
                }
                default -> error = "InvalidInputException";
            }
            if (error != null) {
                exchange.getResponseHeaders().set("X-Amzn-Errortype", error);
                // Verify that a service response echoing authorization data cannot reach diagnostics.
                result = Map.of("__type", error, "Message", signature + " " + SECRET_KEY + " " + SESSION_TOKEN);
            }
            byte[] payload = JSON.writeValueAsBytes(result);
            exchange.getResponseHeaders().set("Content-Type", "application/x-amz-json-1.1");
            exchange.sendResponseHeaders(error == null ? 200 : status, payload.length);
            exchange.getResponseBody().write(payload);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void resolvingWriteRulesReusesTheWriterRegistration(boolean generated) throws Exception {
        var session = new WriteSession(1);
        try (var connector = connect(); var metadata = connector.getMetadata(session)) {
            var create = DeltaLakeDdlTest.table("t");
            if (generated) {
                ConnectorType type = ConnectorType.of("INT");
                create.columns(List.of(new ConnectorColumn("id", type, "", false, null),
                        new ConnectorColumn("g", type, "", true, null))).generatedColumns(Map.of("g", "id + 1"));
            }
            metadata.createTable(null, create.build());
            var table = metadata.getTableHandle(session, "db", "t").orElseThrow();
            var writes = connector.getWritePlanProvider(table);
            var request = new WriteRequest(table, writes.getWriteColumns(session, table, Optional.empty())
                    .orElseThrow(), writes.getWriteMetadataIdentity(session, table), false);
            int reads = requests("GetTable").size();
            var rules = writes.getWriteRules(session, table, Optional.empty());
            Assertions.assertEquals(generated, rules.isPresent());
            Assertions.assertEquals(reads, requests("GetTable").size());
            // The later write fence still has to detect a changed catalog registration.
            ((ObjectNode) tables.get("t").get("StorageDescriptor")).put("Location", uri("moved"));
            var error = Assertions.assertThrows(DorisConnectorException.class, () -> writes.planWrite(session, request));
            Assertions.assertTrue(error.getMessage().contains("registration location changed"), error.getMessage());
        }
    }

    @Test
    void restoreRemovesOnlyDeletedDeltaParameters() throws Exception {
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            metadata.createTable(null, DeltaLakeDdlTest.table("t").build());
            var handle = metadata.getTableHandle(null, "db", "t").orElseThrow();
            metadata.setTableProperties(null, handle, Map.of("delta.appendOnly", "false"));
            ((ObjectNode) tables.get("t").get("Parameters")).put("crawler-key", "keep");
            var updated = metadata.getTableHandle(null, "db", "t").orElseThrow();
            connector.getProcedureOps().execute(null, updated, "restore", Map.of("version", "0"), null, List.of());
            var parameters = requests("UpdateTable").get(1).at("/TableInput/Parameters");
            Assertions.assertFalse(parameters.has("delta.appendOnly"));
            Assertions.assertEquals("keep", parameters.get("crawler-key").asText());
            Assertions.assertEquals("DELTA", parameters.get("table_type").asText());
        }
    }

    @Test
    void databaseDdlChecksEveryPageIncludingNonDeltaTables() throws Exception {
        Path marker = Files.writeString(Files.createDirectory(warehouse.resolve("db")).resolve("hive.data"), "hive");
        tables.put("hive", JSON.createObjectNode().put("Name", "hive"));
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            metadata.createDatabase(null, "archive",
                    Map.of("LOCATION", uri("archive"), "description", "warehouse", "owner", "test"));
            var archive = requests("CreateDatabase").get(0).path("DatabaseInput");
            Assertions.assertEquals(uri("archive"), archive.path("LocationUri").asText());
            Assertions.assertEquals("warehouse", archive.path("Description").asText());
            Assertions.assertEquals("test", archive.path("Parameters").path("owner").asText());
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createDatabase(null, " ", Map.of()));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createDatabase(null, "invalid", Map.of("location", "relative/path")));
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropDatabase(null, "db", false,
                    false));
            Assertions.assertEquals("page-two", requests("GetTables").get(1).path("NextToken").asText());
            Assertions.assertTrue(requests("DeleteDatabase").isEmpty());
            metadata.dropDatabase(null, "db", false, true);
            metadata.dropDatabase(null, "db", true, true);
            metadata.dropDatabase(null, "db", true, false);
            Assertions.assertFalse(databases.containsKey("db"));
            Assertions.assertEquals("hive", Files.readString(marker));
        }
    }

    @Test
    void createsV0AndRegistersHiveColumnsWithOrderedPartitions() throws Exception {
        var string = ConnectorType.of("STRING");
        var nested = ConnectorType.structOf(new ArrayList<>(List.of("key", "values")),
                List.of(ConnectorType.of("BIGINT"),
                        ConnectorType.arrayOf(ConnectorType.mapOf(string, ConnectorType.of("BOOLEAN")))),
                List.of(true, true), List.of("", ""));
        var columns = List.of(column("id", ConnectorType.of("INT")), column("p", string),
                column("event_date", ConnectorType.of("DATEV2")), column("event_time", ConnectorType.of("TIMESTAMPTZ")),
                column("local_time", ConnectorType.of("DATETIMEV2")), column("payload", ConnectorType.of("VARIANT")),
                column("price", ConnectorType.of("DECIMALV3", 19, 4)), column("nested", nested));
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            metadata.createTable(null, DeltaLakeDdlTest.table("typed").columns(columns).comment("glue table")
                    .partitionSpec(DeltaLakeDdlTest.partition(ConnectorPartitionSpec.Style.IDENTITY, false,
                            "event_date", "p"))
                    .properties(Map.of("LoCaTiOn", uri("explicit"), "delta.columnMapping.mode", "name",
                            "TABLE_TYPE", "delta", "custom", "value")).build());
            metadata.createTable(null, DeltaLakeDdlTest.table("derived").build());
            Assertions.assertTrue(Files.isRegularFile(warehouse.resolve("explicit").resolve(V0)));
            Assertions.assertTrue(Files.isRegularFile(warehouse.resolve("db/derived").resolve(V0)));
            var input = requests("CreateTable").get(0).path("TableInput");
            Assertions.assertEquals("EXTERNAL_TABLE", input.path("TableType").asText());
            Assertions.assertEquals("glue table", input.path("Description").asText());
            var params = input.path("Parameters");
            Assertions.assertEquals("DELTA", params.path("table_type").asText());
            Assertions.assertEquals("delta", params.path("spark.sql.sources.provider").asText());
            Assertions.assertEquals("TRUE", params.path("EXTERNAL").asText());
            Assertions.assertEquals("value", params.path("custom").asText());
            var storage = input.path("StorageDescriptor");
            String location = storage.path("Location").asText();
            Assertions.assertEquals(warehouse.resolve("explicit"), Path.of(URI.create(location)));
            Assertions.assertEquals("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    storage.path("InputFormat").asText());
            Assertions.assertEquals("org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    storage.path("OutputFormat").asText());
            Assertions.assertEquals("org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                    storage.at("/SerdeInfo/SerializationLibrary").asText());
            Assertions.assertEquals(location, storage.at("/SerdeInfo/Parameters/path").asText());
            Assertions.assertEquals("1", storage.at("/SerdeInfo/Parameters/serialization.format").asText());
            Assertions.assertEquals(List.of("id:int", "event_time:timestamp", "local_time:timestamp",
                    "payload:string", "price:decimal(19,4)",
                    "nested:struct<key:bigint,values:array<map<string,boolean>>>"),
                    hiveColumns(storage.path("Columns")));
            Assertions.assertEquals(List.of("event_date:date", "p:string"), hiveColumns(input.path("PartitionKeys")));
            byte[] v0 = Files.readAllBytes(warehouse.resolve("explicit").resolve(V0));
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.createTable(null,
                    DeltaLakeDdlTest.table("other").properties(Map.of("location", location)).build()));
            Assertions.assertArrayEquals(v0, Files.readAllBytes(warehouse.resolve("explicit").resolve(V0)));
            Assertions.assertEquals(2, requests("CreateTable").size());
        }
    }

    private static List<String> hiveColumns(JsonNode columns) {
        return StreamSupport.stream(columns.spliterator(), false).map(column -> column.path("Name").asText() + ":"
                + column.path("Type").asText()).toList();
    }

    @ParameterizedTest
    @ValueSource(strings = {"ICEBERG", "hive"})
    void rejectsExistingNonDeltaRegistrationBeforeResolvingStorage(String provider) throws Exception {
        ObjectNode existing = JSON.createObjectNode().put("Name", "t");
        existing.putObject("Parameters").put("table_type", provider);
        tables.put("t", existing);
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            Assertions.assertTrue(metadata.getTableHandle(null, "db", "t").isEmpty());
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, DeltaLakeDdlTest.table("t").build()));
            Assertions.assertTrue(failure.getMessage().contains("registration already exists"));
            Assertions.assertTrue(requests("GetDatabase").isEmpty());
            Assertions.assertTrue(requests("CreateTable").isEmpty());
            Assertions.assertEquals(existing, tables.get("t"));
            Assertions.assertFalse(Files.exists(warehouse.resolve("db/t")));
        }
    }

    @Test
    void deniedRegistrationLookupCannotInitializeStorage() throws Exception {
        denyGetTable = true;
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, DeltaLakeDdlTest.table("t").build()));
            Assertions.assertTrue(failure.getMessage().contains("AccessDeniedException"));
            assertRedacted(failure);
            Assertions.assertTrue(requests("GetDatabase").isEmpty());
            Assertions.assertTrue(requests("CreateTable").isEmpty());
            Assertions.assertFalse(Files.exists(warehouse.resolve("db/t")));
        }
    }

    @Test
    void rejectsInvalidLocationsAndGlueMarkersBeforeWritingV0() throws Exception {
        databases.put("empty", JSON.createObjectNode().put("Name", "empty"));
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            for (Map<String, String> props : List.of(Map.of("LOCATION", uri("one"), "location", uri("two")),
                    Map.of("location", uri("_symlink_format_manifest/table")),
                    Map.of("location", uri("t-__PLACEHOLDER__")), Map.of("location", "s3:///missing-bucket"),
                    Map.of("location", uri("one"), "Table_Type", "ICEBERG"))) {
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> metadata.createTable(null, DeltaLakeDdlTest.table("t").properties(props).build()));
            }
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, DeltaLakeDdlTest.table("t").dbName("empty").build()));
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.createTable(null,
                    DeltaLakeDdlTest.table("t").dbName("absent").properties(Map.of("location", uri("one"))).build()));
            Assertions.assertTrue(requests("CreateTable").isEmpty());
            try (var children = Files.list(warehouse)) {
                Assertions.assertEquals(0, children.count());
            }
        }
    }

    @Test
    void retainsV0AfterDefinitiveOrAmbiguousRegistrationFailure() throws Exception {
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            createError = "InvalidInputException";
            var rejection = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, DeltaLakeDdlTest.table("rejected").build()));
            Assertions.assertTrue(rejection.getMessage().contains("InvalidInputException"));
            assertRedacted(rejection);
            Assertions.assertTrue(Files.isRegularFile(warehouse.resolve("db/rejected").resolve(V0)));

            createError = "AlreadyExistsException";
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, DeltaLakeDdlTest.table("conflict").build()));
            Assertions.assertEquals("ICEBERG", tables.get("conflict").at("/Parameters/table_type").asText());
            Assertions.assertTrue(Files.isRegularFile(warehouse.resolve("db/conflict").resolve(V0)));

            createError = "InternalServiceException";
            var uncertain = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, DeltaLakeDdlTest.table("uncertain").build()));
            assertRedacted(uncertain);
            Assertions.assertTrue(Files.isRegularFile(warehouse.resolve("db/uncertain").resolve(V0)));
        }
    }

    private static void assertRedacted(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            String diagnostic = cause.toString();
            Assertions.assertTrue(Stream.of(ACCESS_KEY, SECRET_KEY, SESSION_TOKEN, "AWS4-HMAC-SHA256")
                    .noneMatch(diagnostic::contains), "Glue failure exposed fixture authorization data");
        }
    }

    @Test
    void alterPersistsDeltaAndUpdatesOnlyGlueSchemaAndTableProperties() throws Exception {
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            metadata.createTable(null, DeltaLakeDdlTest.table("t")
                    .properties(Map.of("x-original", "retained")).build());
            ObjectNode registered = tables.get("t");
            registered.put("Owner", "crawler").put("Retention", 60);
            ((ObjectNode) registered.get("Parameters")).put("crawler-key", "preserved");
            var storage = registered.get("StorageDescriptor").deepCopy();
            var handle = metadata.getTableHandle(null, "db", "t").orElseThrow();
            metadata.addColumns(null, handle, List.of(column("added", ConnectorType.of("STRING"))));
            var update = requests("UpdateTable").get(0);
            Assertions.assertEquals("1", update.path("VersionId").asText());
            var input = update.path("TableInput");
            Assertions.assertEquals("crawler", input.path("Owner").asText());
            Assertions.assertEquals(60, input.path("Retention").asInt());
            Assertions.assertEquals("EXTERNAL_TABLE", input.path("TableType").asText());
            Assertions.assertEquals("preserved", input.at("/Parameters/crawler-key").asText());
            Assertions.assertEquals("retained", input.at("/Parameters/x-original").asText());
            for (String key : List.of("InputFormat", "OutputFormat", "Location", "SerdeInfo")) {
                Assertions.assertEquals(storage.path(key), input.path("StorageDescriptor").path(key));
            }
            Assertions.assertEquals(List.of("ID:int", "added:string"),
                    hiveColumns(input.at("/StorageDescriptor/Columns")));

            var current = metadata.getTableHandle(null, "db", "t").orElseThrow();
            denyUpdate = true;
            metadata.addColumns(null, current, List.of(column("delta_only", ConnectorType.of("INT"))));
            Assertions.assertEquals(2, requests("UpdateTable").size());
            Assertions.assertEquals("2", requests("UpdateTable").get(1).path("VersionId").asText());
            var refreshed = metadata.getTableHandle(null, "db", "t").orElseThrow();
            Assertions.assertTrue(metadata.getTableSchema(null, refreshed).getColumns().stream()
                    .anyMatch(column -> column.getName().equals("delta_only")));
            Assertions.assertEquals(2, tables.get("t").at("/StorageDescriptor/Columns").size());
        }
    }

    private void checkV2Pointer(long version, long adds) throws IOException {
        Path log = warehouse.resolve("db/t/_delta_log");
        var pointer = JSON.readTree(Files.readString(log.resolve("_last_checkpoint")));
        Assertions.assertEquals(version, pointer.get("version").asLong());
        Assertions.assertEquals(adds, pointer.get("numOfAddFiles").asLong());
        Assertions.assertTrue(Files.isRegularFile(log.resolve(pointer.at("/v2Checkpoint/path").asText())));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void deleteOnlyChangesTheDeltaLogAndNeverUpdatesTheGlueRegistration(boolean v2) throws Exception {
        var session = new WriteSession(2);
        try (var connector = connect(); var metadata = connector.getMetadata(session)) {
            var request = DeltaLakeDdlTest.table("t");
            if (v2) {
                request.properties(Map.of("delta.checkpointPolicy", "v2", "delta.checkpointInterval", "1"));
            }
            metadata.createTable(null, request.build());
            Path original = write(connector, 1, false);
            if (v2) {
                checkV2Pointer(1, 1);
            }
            var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
            metadata.validateRowLevelDmlMode(session, handle, WriteOperation.DELETE);
            String binding = connector.getWritePlanProvider().getWriteMetadataIdentity(session, handle);
            long rows = metadata.deleteUsingMetadata(session, handle, Optional.of(ConnectorLiteral.ofBoolean(true)),
                    binding, () -> false).orElseThrow();
            Assertions.assertEquals(1, rows);
            Assertions.assertTrue(Files.isRegularFile(original));
            String log = Files.readString(warehouse.resolve("db/t/_delta_log/00000000000000000002.json"));
            if (v2) {
                checkV2Pointer(2, 0);
            }
            Assertions.assertTrue(log.contains("\"operation\":\"DELETE\""));
            Assertions.assertTrue(log.contains("\"remove\""));
            Assertions.assertTrue(requests("UpdateTable").isEmpty());
            Assertions.assertTrue(requests("DeleteTable").isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"version", "recreate", "relocate", "symlink", "manifest", "revoked"})
    void pinnedDeleteRejectsRegistrationChangesBeforePublication(String mode) throws Exception {
        var session = new WriteSession(2);
        try (var connector = connect(); var metadata = connector.getMetadata(session)) {
            metadata.createTable(null, DeltaLakeDdlTest.table("t").build());
            Path original = write(connector, 1, false);
            var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
            metadata.validateRowLevelDmlMode(session, handle, WriteOperation.DELETE);
            String binding = connector.getWritePlanProvider().getWriteMetadataIdentity(session, handle);
            var entry = tables.get("t");
            var storage = (ObjectNode) entry.get("StorageDescriptor");
            var log = warehouse.resolve("db/t/_delta_log");
            switch (mode) {
                case "version" -> entry.put("VersionId", "2");
                case "recreate" -> entry.put("CreateTime", 1000);
                case "relocate" -> storage.put("Location", uri("other"));
                case "symlink" -> {
                    Path directory = Files.move(log, log.resolveSibling("old-log"));
                    Files.createSymbolicLink(log, directory);
                }
                case "manifest" -> storage.put("InputFormat",
                        "org.apache.hadoop.hive.ql.io.SymlinkTextInputFormat");
                case "revoked" -> denyGetTable = true;
                default -> throw new AssertionError(mode);
            }
            Class<? extends RuntimeException> expected = "revoked".equals(mode)
                    ? GlueException.class : DorisConnectorException.class;
            var error = Assertions.assertThrows(expected, () -> metadata.deleteUsingMetadata(
                    session, handle, Optional.of(ConnectorLiteral.ofBoolean(true)), binding, () -> false));
            if ("revoked".equals(mode)) {
                Assertions.assertTrue(error.getMessage().contains("AccessDeniedException"));
                assertRedacted(error);
            }
            Assertions.assertFalse(Files.exists(log.resolve("00000000000000000002.json")));
            Assertions.assertTrue(Files.isRegularFile(original));
            Assertions.assertTrue(requests("UpdateTable").isEmpty());
        }
    }

    @Test
    void writesAndOverwritesThroughDeltaTransactionAndDropsOnlyRegistration() throws Exception {
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            // CREATE followed by a planned write exercises the same path as the INSERT phase of CTAS.
            metadata.createTable(null, DeltaLakeDdlTest.table("t").build());
            Path first = write(connector, 1, false);
            Path second = write(connector, 2, true);
            var root = warehouse.resolve("db/t");
            String overwrite = Files.readString(root.resolve("_delta_log/00000000000000000002.json"));
            Assertions.assertTrue(overwrite.contains("\"remove\"")
                    && overwrite.contains(first.getFileName().toString()));
            Assertions.assertTrue(overwrite.contains("\"add\"") && overwrite.contains(second.getFileName().toString()));

            var handle = metadata.getTableHandle(null, "db", "t").orElseThrow();
            ((ObjectNode) tables.get("t").get("Parameters")).removeAll().put("table_type", "ICEBERG");
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, handle));
            Assertions.assertTrue(requests("DeleteTable").isEmpty());
            ((ObjectNode) tables.get("t").get("Parameters")).put("table_type", "DELTA");
            metadata.dropTable(null, handle);
            Assertions.assertFalse(tables.containsKey("t"));
            Assertions.assertTrue(Files.isRegularFile(first));
            Assertions.assertTrue(Files.isRegularFile(second));
            Assertions.assertTrue(Files.isRegularFile(root.resolve(V0)));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"replacement", "append"})
    void rollbackCannotUnregisterACompetitorAfterItsFinalCheck(String change) throws Exception {
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            metadata.createTable(null, DeltaLakeDdlTest.table("t").build());
            var receipt = metadata.getTableHandleForDdl(null, "db", "t").orElseThrow();
            Path prepared = DeltaLakeCtasRollbackTest.prepareRivalData(warehouse.resolve("prepared.parquet"));
            var callbacks = new java.util.concurrent.atomic.AtomicInteger();
            beforeDelete = () -> {
                callbacks.incrementAndGet();
                if ("replacement".equals(change)) {
                    ObjectNode replacement = tables.get("t").deepCopy();
                    replacement.put("VersionId", "replacement-registration");
                    tables.put("t", replacement);
                } else {
                    Path root = warehouse.resolve("db/t");
                    Files.move(prepared, root.resolve("other.parquet"), java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                    var add = Map.of("add", Map.of("path", "other.parquet", "partitionValues", Map.of(),
                            "size", Files.size(root.resolve("other.parquet")), "modificationTime", 1L,
                            "dataChange", true, "stats", "{\"numRecords\":1}"));
                    Files.writeString(root.resolve("_delta_log/00000000000000000001.json"),
                            JSON.writeValueAsString(add) + "\n");
                }
            };
            int before = calls.size();
            var failure = Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, receipt));
            Assertions.assertTrue(failure.getMessage().contains("skipped"));
            Assertions.assertTrue(failure.getMessage().contains("DROP TABLE"));
            Assertions.assertEquals(0, callbacks.get(), "Rollback issued an unconditional DeleteTable");
            Assertions.assertEquals(before, calls.size());
            Assertions.assertTrue(tables.containsKey("t"));
        }
    }

    @Test
    void filesystemResolverCannotRollBackAGlueCreation() throws Exception {
        try (var glue = connect(); var original = glue.getMetadata(null)) {
            original.createTable(null, DeltaLakeDdlTest.table("t").build());
            var receipt = original.getTableHandleForDdl(null, "db", "t").orElseThrow();
            JsonNode registration = tables.get("t").deepCopy();
            int requestsBefore = calls.size();
            try (var filesystem = new DeltaLakeConnectorProvider().create(Map.of("warehouse", warehouse.toString()),
                    new RecordingConnectorContext()); var replacement = filesystem.getMetadata(null)) {
                Assertions.assertAll(
                        () -> DeltaLakeCtasRollbackTest.assertRejectedRollback(
                                () -> replacement.dropTable(null, receipt), warehouse.resolve("db/t").resolve(V0)),
                        () -> Assertions.assertEquals(registration, tables.get("t"), "Glue registration changed"),
                        () -> Assertions.assertEquals(requestsBefore, calls.size()));
            }
        }
    }

    @Test
    void glueRetainsAForeignFilesystemCreationWithoutCatalogRequests() throws Exception {
        Path filesystemRoot = Files.createDirectories(warehouse.resolve("filesystem/db")).getParent();
        try (var glue = connect(); var target = glue.getMetadata(null);
                var filesystem = new DeltaLakeConnectorProvider().create(
                        Map.of("warehouse", filesystemRoot.toString()), new RecordingConnectorContext());
                var original = filesystem.getMetadata(null)) {
            target.createTable(null, DeltaLakeDdlTest.table("t").build());
            original.createTable(null, DeltaLakeDdlTest.table("t").build());
            var receipt = original.getTableHandleForDdl(null, "db", "t").orElseThrow();
            JsonNode registration = tables.get("t").deepCopy();
            byte[] glueV0 = Files.readAllBytes(warehouse.resolve("db/t").resolve(V0));
            int requestsBefore = calls.size();
            DeltaLakeCtasRollbackTest.assertRejectedRollback(() -> target.dropTable(null, receipt),
                    filesystemRoot.resolve("db/t").resolve(V0));
            Assertions.assertEquals(requestsBefore, calls.size());
            Assertions.assertEquals(registration, tables.get("t"));
            Assertions.assertArrayEquals(glueV0, Files.readAllBytes(warehouse.resolve("db/t").resolve(V0)));
        }
    }

    @Test
    void retainsCtasRegistrationAndRejectsCatalogManagedWrites() throws Exception {
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            metadata.createTable(null, DeltaLakeDdlTest.table("pristine").build());
            var receipt = metadata.getTableHandleForDdl(null, "db", "pristine").orElseThrow();
            Assertions.assertInstanceOf(DeltaLakeCreation.class, receipt);
            Assertions.assertFalse(receipt instanceof DeltaLakeCreatedTable);
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, receipt));
            Assertions.assertTrue(tables.containsKey("pristine"));
            Assertions.assertTrue(Files.isRegularFile(warehouse.resolve("db/pristine").resolve(V0)));

            metadata.createTable(null, DeltaLakeDdlTest.table("t").build());
            var written = metadata.getTableHandleForDdl(null, "db", "t").orElseThrow();
            write(connector, 1, false);
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, written));
            Assertions.assertTrue(tables.containsKey("t"));
            Assertions.assertTrue(Files.isRegularFile(warehouse.resolve("db/t").resolve(V0)));

            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakeWriterFeatureCheck.check("db.t", DeltaLakeCatalogType.GLUE, 7,
                            Set.of("catalogManaged"), false, Stream.empty()));
            Assertions.assertTrue(failure.getMessage().contains("catalogManaged"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"replacement", "append", "path"})
    void creationIdentityMatchesV0AndProtectsTheChangedTarget(String change) throws Exception {
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            metadata.createTable(null, DeltaLakeDdlTest.table("t").build());
            var receipt = metadata.getTableHandleForDdl(null, "db", "t").orElseThrow();
            var writes = connector.getWritePlanProvider();
            int before = calls.size();
            String expected = writes.getWriteMetadataIdentity(TestingConnectorSession.receiptSession(), receipt);
            Assertions.assertEquals(before, calls.size(), "Receipt identity performed Glue IO");
            var initial = new TestingConnectorSession("initial");
            var original = metadata.getTableHandle(initial, "db", "t").orElseThrow();
            Assertions.assertEquals(expected, writes.getWriteMetadataIdentity(initial, original));
            Path root = warehouse.resolve("db/t");
            if ("append".equals(change)) {
                write(connector, 1, false);
            } else if ("replacement".equals(change)) {
                Files.move(root, warehouse.resolve("original"));
                tables.remove("t");
                metadata.createTable(null, DeltaLakeDdlTest.table("t").build());
            } else {
                Path moved = warehouse.resolve("new-location");
                Files.createDirectories(moved.resolve("_delta_log"));
                Files.copy(root.resolve(V0), moved.resolve(V0));
                ((ObjectNode) tables.get("t").get("StorageDescriptor")).put("Location", moved.toUri().toString());
                root = moved;
            }
            var protectedLog = root.resolve("append".equals(change)
                    ? "_delta_log/00000000000000000001.json" : V0);
            byte[] protectedBytes = Files.readAllBytes(protectedLog);
            var binding = new TestingConnectorSession("bind");
            var current = metadata.getTableHandle(binding, "db", "t").orElseThrow();
            Assertions.assertNotEquals(expected, writes.getWriteMetadataIdentity(binding, current));
            var bound = new WriteRequest(current,
                    writes.getWriteColumns(binding, current, Optional.empty()).orElseThrow(), expected, false);
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> writes.planWrite(binding, bound));
            Assertions.assertTrue(failure.getMessage().contains("write metadata changed after binding"),
                    failure::getMessage);
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, receipt));
            Assertions.assertTrue(tables.containsKey("t"));
            Assertions.assertArrayEquals(protectedBytes, Files.readAllBytes(protectedLog));
            Assertions.assertTrue(requests("DeleteTable").isEmpty());
            if ("append".equals(change)) {
                Assertions.assertTrue(Files.isRegularFile(root.resolve("part-00000-a-b-c-d-1.c000.snappy.parquet")));
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"pristine", "replacement", "append", "missing"})
    void rollbackSkipsAllCatalogAndStorageAccess(String state) throws Exception {
        var raw = new HashMap<String, String>();
        raw.put("deltalake.catalog.type", "glue");
        raw.put("glue.endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
        raw.put("glue.region", "us-west-2");
        raw.put("glue.catalog_id", CATALOG);
        raw.put("glue.access_key", ACCESS_KEY);
        raw.put("glue.secret_key", SECRET_KEY);
        raw.put("glue.session_token", SESSION_TOKEN);
        var properties = (org.apache.doris.connector.metastore.deltalake.glue.GlueCatalogProperties)
                DeltaLakeCatalogProperties.of(raw).getMetastore();
        try (var fileIO = new DeltaLakeCtasRollbackTest.GuardedFileIO();
                var glue = new DeltaLakeGlueCatalog(properties, fileIO)) {
            var engine = DeltaLakeEngine.create(fileIO);
            var receipt = glue.createTable(engine, DeltaLakeDdlTest.table("t").build()).orElseThrow();
            Path root = warehouse.resolve("db/t");
            if ("replacement".equals(state)) {
                tables.put("t", tables.get("t").deepCopy().put("VersionId", "replacement-registration"));
            } else if ("missing".equals(state)) {
                tables.remove("t");
            } else if ("append".equals(state)) {
                DeltaLakeCtasRollbackTest.publishRival(root,
                        DeltaLakeCtasRollbackTest.prepareRivalData(warehouse.resolve("rival.parquet")));
                Assertions.assertEquals(1, io.delta.kernel.TableManager.loadSnapshot(root.toString())
                        .build(engine).getVersion());
            }
            byte[] v0 = Files.readAllBytes(root.resolve(V0));
            fileIO.getFileStatus(root.resolve(V0).toString());
            Assertions.assertTrue(fileIO.calls > 0);
            int storageBefore = fileIO.calls;
            int requestsBefore = calls.size();
            fileIO.armed = true;
            var failure = Assertions.assertThrows(DorisConnectorException.class, () -> glue.rollbackCreate(engine, receipt));
            Assertions.assertTrue(failure.getMessage().contains("atomic conditional table deletion"));
            Assertions.assertTrue(failure.getMessage().contains("DROP TABLE"));
            Assertions.assertEquals(storageBefore, fileIO.calls);
            Assertions.assertEquals(requestsBefore, calls.size());
            Assertions.assertArrayEquals(v0, Files.readAllBytes(root.resolve(V0)));
            Assertions.assertEquals(!"missing".equals(state), tables.containsKey("t"));
        }
    }

    @Test
    void skippedRollbackStillInvalidatesAnOpenSnapshotCache() throws Exception {
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            metadata.createTable(null, DeltaLakeDdlTest.table("t").build());
            var receipt = metadata.getTableHandleForDdl(null, "db", "t").orElseThrow();
            var warm = metadata.getTableHandle(new TestingConnectorSession("warm"), "db", "t").orElseThrow();
            Assertions.assertEquals(0, ((DeltaLakeTableHandle) warm).getVersion());
            DeltaLakeCtasRollbackTest.publishRival(warehouse.resolve("db/t"),
                    DeltaLakeCtasRollbackTest.prepareRivalData(warehouse.resolve("external.parquet")));
            int before = calls.size();
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, receipt));
            Assertions.assertEquals(before, calls.size());
            var fresh = metadata.getTableHandle(new TestingConnectorSession("fresh"), "db", "t").orElseThrow();
            Assertions.assertEquals(1, ((DeltaLakeTableHandle) fresh).getVersion());
        }
    }

    @Test
    void failedRegistrationCannotDeleteV0AdoptedUnderAnotherName() throws Exception {
        var captured = new java.util.concurrent.atomic.AtomicReference<byte[]>();
        var callbacks = new java.util.concurrent.atomic.AtomicInteger();
        createError = "InvalidInputException";
        beforeRegistration = input -> {
            callbacks.incrementAndGet();
            captured.set(Files.readAllBytes(warehouse.resolve("db/t").resolve(V0)));
            tables.put("adopter", input.deepCopy().put("Name", "adopter").put("VersionId", "winner"));
        };
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, DeltaLakeDdlTest.table("t").build()));
            assertRedacted(failure);
            Assertions.assertTrue(failure.getMessage().contains("InvalidInputException"));
            Assertions.assertTrue(failure.getMessage().contains("automatic cleanup was skipped"));
            Assertions.assertEquals(1, callbacks.get());
            Assertions.assertTrue(tables.containsKey("adopter"));
            Assertions.assertFalse(tables.containsKey("t"));
            Assertions.assertArrayEquals(captured.get(), Files.readAllBytes(warehouse.resolve("db/t").resolve(V0)));
            Assertions.assertTrue(requests("DeleteTable").isEmpty());
        }
    }

    @Test
    void unknownServiceErrorCodesCannotEscapeSanitizedDiagnostics() throws Exception {
        createError = "UNTRUSTED_ERROR_CODE_SENTINEL";
        try (var connector = connect(); var metadata = connector.getMetadata(null)) {
            var failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, DeltaLakeDdlTest.table("t").build()));
            assertRedacted(failure);
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                Assertions.assertFalse(cause.toString().contains(createError));
            }
            Assertions.assertTrue(Files.isRegularFile(warehouse.resolve("db/t").resolve(V0)));
        }
    }

    private static ConnectorColumn column(String name, ConnectorType type) {
        return new ConnectorColumn(name, type, "", true, null);
    }

    private Path write(Connector connector, int sequence, boolean overwrite) throws Exception {
        var session = new WriteSession(sequence);
        try (var metadata = connector.getMetadata(session); var transaction = metadata.beginTransaction(session)) {
            session.transaction = transaction;
            var planner = connector.getWritePlanProvider();
            var handle = metadata.getTableHandle(session, "db", "t").orElseThrow();
            var request = new WriteRequest(handle, planner.getWriteColumns(session, handle, Optional.empty())
                    .orElseThrow(), planner.getWriteMetadataIdentity(session, handle), overwrite);
            var sink = planner.planWrite(session, request).getDataSink().getDeltalakeTableSink();
            String name = "part-00000-a-b-c-d-" + sequence + ".c000.snappy.parquet";
            Path file = Files.writeString(warehouse.resolve("db/t").resolve(name), "test-file-status");
            var data = new TDeltaLakeCommitData().setFilePath(sink.getOriginalOutputPath() + "/" + name)
                    .setFileSize(Files.size(file)).setRowCount(1)
                    .setModificationTime(Files.getLastModifiedTime(file).toMillis())
                    .setPartitionValues(List.of()).setPartitionNullMask(List.of());
            transaction.addCommitData(new TSerializer(new TBinaryProtocol.Factory()).serialize(data));
            transaction.commit();
            return file;
        }
    }

    private record WriteRequest(ConnectorTableHandle getTableHandle, List<ConnectorColumn> getColumns,
            String getBoundWriteMetadataIdentity, boolean isOverwrite) implements ConnectorWriteHandle {
        @Override
        public Map<String, String> getStaticPartitionSpec() {
            return Map.of();
        }
    }

    private static final class WriteSession extends TestingConnectorSession {
        private final long sequence;
        private ConnectorTransaction transaction;

        WriteSession(long sequence) {
            super("a-b");
            this.sequence = sequence;
        }

        @Override
        public long allocateTransactionId() {
            return sequence;
        }

        @Override
        public Optional<ConnectorTransaction> getCurrentTransaction() {
            return Optional.ofNullable(transaction);
        }
    }
}
