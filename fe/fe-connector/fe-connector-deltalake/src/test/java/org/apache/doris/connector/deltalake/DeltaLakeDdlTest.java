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
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorBucketSpec;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionField;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionSpec;
import org.apache.doris.connector.spi.ddl.ConnectorSortField;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.NamedColumnHandle;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

class DeltaLakeDdlTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String VERSION_ZERO = "_delta_log/00000000000000000000.json";
    private static final ConnectorColumn ID = new ConnectorColumn("ID", ConnectorType.of("INT"), "identifier",
            false, null);

    @TempDir
    Path warehouse;

    private Connector connect() {
        return new DeltaLakeConnectorProvider().create(Map.of("warehouse", warehouse.toString()),
                new RecordingConnectorContext());
    }

    static ConnectorCreateTableRequest.Builder table(String name) {
        return ConnectorCreateTableRequest.builder().dbName("db").tableName(name).columns(List.of(ID));
    }

    static ConnectorPartitionSpec partition(ConnectorPartitionSpec.Style style, boolean values, String... names) {
        return new ConnectorPartitionSpec(style, Arrays.stream(names)
                .map(n -> new ConnectorPartitionField(n, "identity", List.of())).toList(), values);
    }

    private Map<String, JsonNode> versionZero(String table) throws Exception {
        Map<String, JsonNode> actions = new LinkedHashMap<>();
        for (String line : Files.readAllLines(warehouse.resolve("db").resolve(table).resolve(VERSION_ZERO))) {
            JSON.readTree(line).fields().forEachRemaining(action -> actions.put(action.getKey(), action.getValue()));
        }
        return actions;
    }

    @Test
    void databaseLifecycleHonorsFlagsAndRejectsUnownedPaths() throws Exception {
        try (Connector connector = connect(); ConnectorMetadata metadata = connector.getMetadata(null)) {
            Assertions.assertFalse(metadata.databaseExists(null, "db"));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createDatabase(null, "../escape", Map.of()));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createDatabase(null, "custom", Map.of("location", warehouse.toString())));
            Assertions.assertFalse(Files.exists(warehouse.resolve("custom")));
            metadata.createDatabase(null, "db", Map.of());
            // FE implements IF NOT EXISTS with this metadata lookup before dispatching createDatabase.
            Assertions.assertTrue(metadata.databaseExists(null, "db"));
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.createDatabase(null, "db", Map.of()));
            Files.writeString(warehouse.resolve("db/foreign-file"), "keep");
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.dropDatabase(null, "db", false, false));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.dropDatabase(null, "../escape", true, true));
            Assertions.assertEquals("keep", Files.readString(warehouse.resolve("db/foreign-file")));
            metadata.createTable(null, table("t").build());
            metadata.dropDatabase(null, "db", false, true);
            Assertions.assertFalse(Files.exists(warehouse.resolve("db")));
            metadata.dropDatabase(null, "db", true, false);
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.dropDatabase(null, "db", false, false));
            metadata.createDatabase(null, "empty", Map.of());
            metadata.dropDatabase(null, "empty", false, false);
            Assertions.assertFalse(metadata.databaseExists(null, "empty"));
        }
    }

    @Test
    void createPersistsV0AndReturnsShowCreateAndDetailMetadata() throws Exception {
        try (Connector connector = connect(); ConnectorMetadata metadata = connector.getMetadata(null)) {
            metadata.createDatabase(null, "db", Map.of());
            List<ConnectorColumn> columns = List.of(ID,
                    new ConnectorColumn("ts", ConnectorType.of("DATETIMEV2", 6, 0), null, true, null),
                    new ConnectorColumn("bin", ConnectorType.of("VARBINARY"), null, true, null),
                    new ConnectorColumn("v", ConnectorType.of("VARIANT"), null, true, null));
            var request = table("events").columns(columns).comment("event history")
                    .partitionSpec(partition(ConnectorPartitionSpec.Style.LIST, false, "id"))
                    .properties(Map.of("delta.appendOnly", "true", "private.api.token", "hidden-value"));
            metadata.createTable(null, request.build());
            var actions = versionZero("events");
            JsonNode protocol = actions.get("protocol");
            Assertions.assertEquals(3, protocol.get("minReaderVersion").asInt());
            Assertions.assertEquals(7, protocol.get("minWriterVersion").asInt());
            Assertions.assertTrue(protocol.get("writerFeatures").toString().contains("\"timestampNtz\""));
            JsonNode v0 = actions.get("metaData");
            Assertions.assertEquals("event history", v0.get("description").asText());
            Assertions.assertEquals("[\"ID\"]", v0.get("partitionColumns").toString());
            JsonNode fields = JSON.readTree(v0.get("schemaString").asText()).get("fields");
            Assertions.assertEquals("identifier", fields.get(0).at("/metadata/comment").asText());
            Assertions.assertEquals("timestamp_ntz", fields.get(1).get("type").asText());
            Assertions.assertEquals("binary", fields.get(2).get("type").asText());
            Assertions.assertEquals("variant", fields.get(3).get("type").asText());
            Assertions.assertTrue(Files.isRegularFile(
                    warehouse.resolve("db/events/_delta_log/00000000000000000000.crc")));

            ConnectorTableHandle handle = metadata.getTableHandle(null, "db", "events").orElseThrow();
            ConnectorTableSchema schema = metadata.getTableSchema(null, handle);
            DeltaLakeConnectorProvider provider = new DeltaLakeConnectorProvider();
            Assertions.assertEquals("deltalake", provider.displayEngineName());
            Assertions.assertTrue(provider.acceptedCreateTableEngineNames().contains(provider.displayEngineName()));
            Assertions.assertTrue(connector.getCapabilities().contains(ConnectorCapability.SUPPORTS_SHOW_CREATE_DDL));
            Assertions.assertTrue(connector.getCapabilities()
                    .contains(ConnectorCapability.SUPPORTS_NESTED_COLUMN_SCHEMA_CHANGE));
            Assertions.assertEquals("identifier", schema.getColumns().get(0).getComment());
            Assertions.assertEquals("event history", metadata.getTableComment(null, "db", "events"));
            Assertions.assertEquals("ID", schema.getProperties().get(ConnectorTableSchema.PARTITION_COLUMNS_KEY));
            Assertions.assertEquals("PARTITION BY LIST (`ID`) ()",
                    schema.getProperties().get(ConnectorTableSchema.SHOW_PARTITION_CLAUSE_KEY));
            Assertions.assertEquals("true", schema.getProperties().get("delta.appendOnly"));
            Assertions.assertFalse(schema.getProperties().containsValue("hidden-value"));
            Assertions.assertFalse(schema.getProperties().containsKey(ConnectorTableSchema.SHOW_LOCATION_KEY));
            var detail = metadata.getSysTableHandle(null, handle, "detail").orElseThrow();
            var scan = ConnectorScanRequest.builder(detail, List.of(new NamedColumnHandle("description"))).build();
            TTableFormatFileDesc desc = new TTableFormatFileDesc();
            connector.getScanPlanProvider(detail).planScan(null, scan).get(0)
                    .populateRangeParams(desc, new TFileRangeDesc());
            Assertions.assertEquals("event history", desc.getDeltalakeParams().getSysTableBatch()
                    .getRows().get(0).getCells().get(0).getStringVal());

            metadata.createTable(null, request.ifNotExists(true).build());
            Assertions.assertFalse(Files.exists(warehouse.resolve("db/events/_delta_log/00000000000000000001.json")));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, request.ifNotExists(false).build()));
        }
    }

    @Test
    void exposesTargetFileSizeFromDeltaTableMetadata() throws Exception {
        DeltaLakeTestTables.commit(warehouse.resolve("db/t"), 0, "table-id", new StructType().add("id", LongType.LONG),
                List.of(), Map.of("minReaderVersion", 1, "minWriterVersion", 2),
                Map.of("delta.targetFileSize", "134217728"), null, null);
        try (Connector connector = connect(); ConnectorMetadata metadata = connector.getMetadata(null)) {
            ConnectorTableHandle handle = metadata.getTableHandle(null, "db", "t").orElseThrow();
            Assertions.assertEquals("134217728", metadata.getTableSchema(null, handle).getProperties()
                    .get("delta.targetFileSize"));
        }
    }

    @Test
    void collatedDdlRequiresExplicitBinarySemanticsAndPreservesMappedPaths() throws Exception {
        String mode = DeltaLakeCatalogProperties.COLLATION_MODE;
        String prefix = DeltaLakeCollations.PREFIX;
        Assertions.assertThrows(IllegalArgumentException.class, () -> DeltaLakeCatalogProperties.of(
                Map.of("warehouse", warehouse.toString(), mode, "automatic")));
        var label = new ConnectorColumn("Label", ConnectorType.of("STRING"), "", true, null);
        var list = new ConnectorColumn("xs", ConnectorType.arrayOf(ConnectorType.of("STRING"), true), "", true, null);
        var request = table("labels").columns(List.of(ID, label, list))
                .properties(Map.of("delta.columnMapping.mode", "name", prefix + "label", "spark.UTF8_LCASE",
                        prefix + "xs.element", "icu.UNICODE")).build();
        try (Connector connector = connect(); ConnectorMetadata metadata = connector.getMetadata(null)) {
            metadata.createDatabase(null, "db", Map.of());
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.createTable(null, request));
            Assertions.assertFalse(Files.exists(warehouse.resolve("db/labels")));
        }
        try (Connector connector = new DeltaLakeConnectorProvider().create(
                Map.of("warehouse", warehouse.toString(), mode, "UTF8_BINARY"), new RecordingConnectorContext());
                ConnectorMetadata metadata = connector.getMetadata(null)) {
            for (var invalid : List.of(Map.of(prefix + "ID", "spark.UTF8_LCASE"),
                    Map.of(prefix + "missing", "ICU.UNICODE"), Map.of(prefix + "label", "unknown.name"))) {
                Assertions.assertThrows(DorisConnectorException.class, () -> metadata.createTable(null,
                        table("bad").columns(List.of(ID, label)).properties(invalid).build()));
                Assertions.assertFalse(Files.exists(warehouse.resolve("db/bad")));
            }
            metadata.createTable(null, request);
            var actions = versionZero("labels");
            var features = actions.get("protocol").get("writerFeatures").toString();
            Assertions.assertTrue(features.contains("\"collations\""));
            Assertions.assertTrue(features.contains("\"domainMetadata\""));
            JsonNode fields = JSON.readTree(actions.get("metaData").get("schemaString").asText()).get("fields");
            Assertions.assertEquals("SPARK.UTF8_LCASE", fields.at("/1/metadata/__COLLATIONS/Label").textValue());
            Assertions.assertEquals("ICU.UNICODE", fields.at("/2/metadata/__COLLATIONS/xs.element").textValue());
            Assertions.assertFalse(actions.get("metaData").get("configuration").toString().contains(prefix));
            var handle = metadata.getTableHandle(null, "db", "labels").orElseThrow();
            metadata.renameColumn(null, handle, "xs", "names");
            metadata.modifyColumn(null, handle, label, ConnectorColumnPosition.FIRST);
            var updated = metadata.getTableHandle(null, "db", "labels").orElseThrow();
            var shown = metadata.getTableSchema(null, updated);
            Assertions.assertEquals("Label", shown.getColumns().get(0).getName());
            Assertions.assertEquals("SPARK.UTF8_LCASE", shown.getProperties().get(prefix + "Label"));
            Assertions.assertEquals("ICU.UNICODE", shown.getProperties().get(prefix + "names.element"));
            Assertions.assertFalse(shown.getProperties().containsKey(prefix + "xs.element"));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.setTableProperties(null, updated, Map.of(prefix + "Label", "icu.UNICODE")));
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.createTable(null, table("dual")
                    .columns(List.of(ID, label)).properties(Map.of(prefix + "label", "spark.UTF8_LCASE",
                            "delta.columnMapping.mode", "name", "delta.enableIcebergCompatV2", "true")).build()));
            Assertions.assertFalse(Files.exists(warehouse.resolve("db/dual").resolve(VERSION_ZERO)));
        }
        try (Connector connector = connect(); ConnectorMetadata metadata = connector.getMetadata(null)) {
            var handle = metadata.getTableHandle(null, "db", "labels").orElseThrow();
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.getTableSchema(null, handle));
        }
    }

    @Test
    void liquidClusteringIsStoredInItsDomainAndPreservesCase() throws Exception {
        try (Connector connector = connect(); ConnectorMetadata metadata = connector.getMetadata(null)) {
            metadata.createDatabase(null, "db", Map.of());
            metadata.createTable(null, table("clustered").columns(List.of(ID,
                    new ConnectorColumn("GroupKey", ConnectorType.of("STRING"), "", true, null)))
                    .properties(Map.of("DELTA.ClUsTeRiNgCoLuMnS", " id , groupKEY ")).build());
            var actions = versionZero("clustered");
            var domain = actions.get("domainMetadata");
            Assertions.assertEquals("delta.clustering", domain.get("domain").asText());
            var clustering = JSON.readTree(domain.get("configuration").asText()).get("clusteringColumns");
            Assertions.assertEquals("[[\"ID\"],[\"GroupKey\"]]", clustering.toString());
            Assertions.assertEquals("[]", actions.get("metaData").get("partitionColumns").toString());
            JsonNode configuration = actions.get("metaData").get("configuration");
            Assertions.assertFalse(configuration.has("DELTA.ClUsTeRiNgCoLuMnS"));
            Assertions.assertFalse(configuration.has("delta.clusteringColumns"));
        }
    }

    @Test
    void rejectsCaseInsensitiveDuplicatePropertiesBeforeCreatingTable() throws Exception {
        try (Connector connector = connect(); ConnectorMetadata metadata = connector.getMetadata(null)) {
            metadata.createDatabase(null, "db", Map.of());
            for (Map<String, String> duplicate : List.of(
                    Map.of("delta.appendOnly", "true", "delta.appendonly", "false"),
                    Map.of("DELTA.CLUSTERINGCOLUMNS", "ID", "delta.clusteringColumns", "ID"))) {
                DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                        () -> metadata.createTable(null, table("t").properties(duplicate).build()));
                Assertions.assertTrue(error.getMessage().contains("Duplicate Delta Lake table property"));
                Assertions.assertFalse(Files.exists(warehouse.resolve("db/t")));
            }
        }
    }

    @Test
    void rejectsUnsupportedCreateClausesBeforePublishing() throws Exception {
        try (Connector connector = connect(); ConnectorMetadata metadata = connector.getMetadata(null)) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, table("t").build()));
            metadata.createDatabase(null, "db", Map.of());
            for (var invalid : List.of(
                    table("../escape"), table("t").columns(List.of()),
                    table("t").columns(List.of(ID, new ConnectorColumn("id", ID.getType(), "", true, null))),
                    table("t").columns(List.of(new ConnectorColumn("n", ID.getType(), "", true, null, false, true))),
                    table("t").columns(List.of(
                            new ConnectorColumn("n", ID.getType(), "", true, null, false, false, true))),
                    table("t").columns(List.of(new ConnectorColumn("n", ID.getType(), "", true, "2147483648"))),
                    table("t").columns(List.of(ID.withDefaultValueSql("NULL"))),
                    table("t").bucketSpec(new ConnectorBucketSpec(List.of("id"), 4, "hash")),
                    table("t").sortOrder(List.of(new ConnectorSortField("id", true, false))),
                    table("t").properties(Map.of("location", warehouse.resolve("other").toString())),
                    table("t").partitionSpec(partition(ConnectorPartitionSpec.Style.RANGE, false, "id")),
                    table("t").partitionSpec(partition(ConnectorPartitionSpec.Style.TRANSFORM, false, "id")),
                    table("t").partitionSpec(partition(ConnectorPartitionSpec.Style.LIST, true, "id")),
                    table("t").partitionSpec(partition(ConnectorPartitionSpec.Style.IDENTITY, false, "ID", "id")),
                    table("t").partitionSpec(partition(ConnectorPartitionSpec.Style.IDENTITY, false, "missing")),
                    table("t").properties(Map.of("delta.clusteringColumns", "id"))
                            .partitionSpec(partition(ConnectorPartitionSpec.Style.LIST, false, "id")),
                    table("t").properties(Map.of("delta.clusteringColumns", "missing")),
                    table("t").properties(Map.of("delta.clusteringColumns", "ID,id")),
                    table("t").properties(Map.of("delta.columnMapping.maxColumnId", "8")),
                    table("t").properties(Map.of("delta.inCommitTimestampEnablementTimestamp", "1")),
                    table("t").properties(Map.of("delta.inCommitTimestampEnablementVersion", "1")),
                    table("t").properties(Map.of("delta.constraints.positive", "ID > 0")),
                    table("t").properties(Map.of("delta.feature.allowColumnDefaults", "disabled")),
                    table("t").properties(Map.of("delta.appendOnly", "invalid-boolean")))) {
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> metadata.createTable(null, invalid.build()), invalid.build().toString());
                Assertions.assertFalse(Files.exists(warehouse.resolve("db/t")), invalid.build().toString());
            }
            for (ConnectorType type : List.of(ConnectorType.arrayOf(ID.getType()),
                    ConnectorType.mapOf(ID.getType(), ID.getType()), ConnectorType.structOf(Arrays.asList("a"),
                            List.of(ID.getType())), ConnectorType.of("VARIANT"))) {
                var request = table("t").columns(List.of(new ConnectorColumn("key", type, "", true, null)))
                        .partitionSpec(partition(ConnectorPartitionSpec.Style.IDENTITY, false, "key")).build();
                Assertions.assertThrows(DorisConnectorException.class, () -> metadata.createTable(null, request));
                Assertions.assertFalse(Files.exists(warehouse.resolve("db/t")));
            }
        }
    }

    @Test
    void rejectsChecksInCreatePropertiesRegardlessOfCase() {
        for (String key : List.of("delta.constraints.p", "Delta.Constraints.Positive")) {
            var request = table("t").properties(Map.of(key, "ID > 0")).build();
            var error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakeDdl.createSpec(request, false));
            Assertions.assertTrue(error.getMessage().contains("CHECK constraints through table properties"));
        }
    }

    @Test
    void rejectsNonDeltaPathsAndInvalidatesCachedTableOnDrop() throws Exception {
        try (Connector connector = connect(); ConnectorMetadata metadata = connector.getMetadata(null)) {
            metadata.createDatabase(null, "db", Map.of());
            Path dir = Files.createDirectory(warehouse.resolve("db/foreign"));
            Files.createFile(dir.resolve("_delta_log"));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, table("foreign").ifNotExists(true).build()));
            Assertions.assertTrue(Files.isRegularFile(dir.resolve("_delta_log")));
            Files.createFile(warehouse.resolve("db/file"));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, table("file").ifNotExists(true).build()));
            metadata.createTable(null, table("t").build());
            var old = (DeltaLakeTableHandle) metadata.getTableHandle(
                    new TestingConnectorSession("before-drop"), "db", "t").orElseThrow();
            Path log = warehouse.resolve("db/t/_delta_log");
            Path backup = Files.move(log, warehouse.resolve("db/t/former-log"));
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, old));
            Assertions.assertTrue(Files.isRegularFile(backup.resolve("00000000000000000000.json")));
            Files.move(backup, log);
            metadata.dropTable(null, old);
            Assertions.assertFalse(Files.exists(warehouse.resolve("db/t")));
            Assertions.assertTrue(metadata.getTableHandle(null, "db", "t").isEmpty());
            metadata.createTable(null, table("t").build());
            var replacement = (DeltaLakeTableHandle) metadata.getTableHandle(
                    new TestingConnectorSession("after-recreate"), "db", "t").orElseThrow();
            Assertions.assertNotEquals(old.getTableId(), replacement.getTableId());
            Assertions.assertThrows(DorisConnectorException.class, () -> metadata.dropTable(null, old));
            Assertions.assertTrue(Files.exists(log));
        }
    }
}
