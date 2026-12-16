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

import org.apache.doris.connector.hms.HmsClient;
import org.apache.doris.connector.hms.HmsClientException;
import org.apache.doris.connector.hms.HmsDatabaseInfo;
import org.apache.doris.connector.hms.HmsPartitionInfo;
import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.hms.IcebergViewProperties;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTableNotFoundException;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.ConnectorViewDefinition;
import org.apache.doris.connector.spi.ConnectorViewMetadata;
import org.apache.doris.connector.spi.DorisConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Tests relation classification and the Hive connector's view SPI entry points. */
public class HiveConnectorMetadataViewTest {

    private static final String DB = "db";
    private static final String VIRTUAL_VIEW = "VIRTUAL_VIEW";

    private HiveConnectorMetadata metadataOf(FakeHmsClient client) {
        return new HiveConnectorMetadata(client, HiveTestProperties.minimal(), new FakeConnectorContext());
    }

    /** The catalog with iceberg.view.dialect-mode=true, which classifies HMS objects by their markers. */
    private static HiveCatalogProperties dialectModeProperties() {
        return HiveTestProperties.with(IcebergViewProperties.DIALECT_MODE, "true");
    }

    private HiveConnectorMetadata dialectModeMetadataOf(FakeHmsClient client) {
        return new HiveConnectorMetadata(client, dialectModeProperties(), new FakeConnectorContext());
    }

    private static ConnectorColumn col(String name, String typeName) {
        return new ConnectorColumn(name, ConnectorType.of(typeName), null, true, null);
    }

    /** A hive VIEW carrying a plain (non-Presto) expanded text and ordinary columns. */
    private static HmsTableInfo plainView(String name, String expandedText) {
        return HmsTableInfo.builder()
                .dbName(DB).tableName(name)
                .tableType(VIRTUAL_VIEW)
                .viewExpandedText(expandedText)
                .viewOriginalText(expandedText)
                .columns(Arrays.asList(col("id", "INT"), col("name", "STRING")))
                .parameters(Collections.emptyMap())
                .build();
    }

    /** A base table: no view text. */
    private static HmsTableInfo baseTable(String name) {
        return HmsTableInfo.builder()
                .dbName(DB).tableName(name)
                .tableType("MANAGED_TABLE")
                .columns(Arrays.asList(col("id", "INT")))
                .parameters(Collections.emptyMap())
                .build();
    }

    /** A Presto/Trino-authored hive view: sentinel expanded text + base64 JSON original text. */
    private static HmsTableInfo prestoView(String name, String originalSql) {
        String json = "{\"originalSql\":\"" + originalSql + "\",\"catalog\":\"hive\",\"schema\":\"db\"}";
        String base64 = Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));
        return HmsTableInfo.builder()
                .dbName(DB).tableName(name)
                .tableType(VIRTUAL_VIEW)
                .viewExpandedText("/* Presto View */")
                .viewOriginalText("/* Presto View: " + base64 + " */")
                .columns(Arrays.asList(col("id", "INT")))
                .parameters(Collections.emptyMap())
                .build();
    }

    @Test
    public void viewExistsTrueForViewFalseForBaseTableAndMissing() {
        FakeHmsClient client = new FakeHmsClient();
        client.put(plainView("v", "SELECT 1"));
        client.put(baseTable("t"));
        client.put(HmsTableInfo.builder().dbName(DB).tableName("iceberg_table").tableType("EXTERNAL_TABLE")
                .parameters(Map.of("table_type", "ICEBERG")).build());
        for (HiveConnectorMetadata metadata : List.of(metadataOf(client), dialectModeMetadataOf(client))) {
            Assertions.assertTrue(metadata.viewExists(null, DB, "v"), "a table with view text is a view");
            Assertions.assertFalse(metadata.viewExists(null, DB, "t"),
                    "a base table must NOT be a view (else DROP TABLE misroutes to dropView)");
            Assertions.assertFalse(metadata.viewExists(null, DB, "iceberg_table"));
            Assertions.assertFalse(metadata.viewExists(null, DB, "missing"));
        }
    }

    @Test
    public void viewExistsPropagatesMetastoreFailureInDialectMode() {
        FakeHmsClient client = new FakeHmsClient();
        HmsClientException failure = new HmsClientException("Metastore transport failed");
        client.failure = failure;

        Assertions.assertSame(failure, Assertions.assertThrows(HmsClientException.class,
                () -> dialectModeMetadataOf(client).viewExists(null, DB, "v")));
    }

    @Test
    public void viewExistsTreatsMetastoreFailureAsNoViewWithoutDialectMode() {
        FakeHmsClient client = new FakeHmsClient();
        client.failure = new HmsClientException("Metastore transport failed");

        Assertions.assertFalse(metadataOf(client).viewExists(null, DB, "v"), "the original rule answers false");
    }

    @Test
    public void withoutDialectModeIcebergViewsFollowTheOriginalViewTextRule() {
        FakeHmsClient client = new FakeHmsClient();
        client.put(icebergView("with_mirror", VIRTUAL_VIEW, "hdfs://warehouse/views/metadata.json", "SELECT 7"));
        client.put(icebergView("without_mirror", VIRTUAL_VIEW, "hdfs://warehouse/views/metadata.json", null));
        client.put(icebergView("wrong_hms_type", "EXTERNAL_TABLE", null, "SELECT 8"));
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, HiveTestProperties.minimal(), new FakeConnectorContext(), () -> {
                    throw new AssertionError("Without dialect mode an Iceberg view never reaches the Iceberg sibling");
                }, () -> {
                    throw new AssertionError("Not a Hudi table");
                }, handle -> {
                    throw new AssertionError("View operations do not need a scan handle");
                });
        ConnectorSession session = new ScopeSession(1L, "query", new TestStatementScope());

        // The copy of the SQL in the metastore makes it a Hive view; markers and their consistency are not read.
        Assertions.assertTrue(metadata.viewExists(session, DB, "with_mirror"));
        Assertions.assertEquals("SELECT 7", metadata.getViewDefinition(session, DB, "with_mirror").getSql());
        Assertions.assertEquals("SELECT 8", metadata.getViewDefinition(session, DB, "wrong_hms_type").getSql());
        Assertions.assertEquals(ConnectorViewMetadata.Kind.LEGACY,
                metadata.getViewMetadata(session, DB, "with_mirror").kind());
        // Without the copy it is not a view, and as a table it has no input format.
        Assertions.assertFalse(metadata.viewExists(session, DB, "without_mirror"));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.getTableHandle(session, DB, "without_mirror")).getMessage()
                .contains("input format is null"));
        metadata.dropView(session, DB, "with_mirror");
        Assertions.assertEquals(List.of("db.with_mirror"), client.droppedTables,
                "the metastore entry is dropped; the Iceberg metadata files are left alone");
    }

    @Test
    public void icebergViewsUseTheSiblingWithOrWithoutMirrorText() {
        FakeHmsClient client = new FakeHmsClient();
        client.put(icebergView("with_mirror", VIRTUAL_VIEW, "hdfs://warehouse/views/metadata.json", "SELECT 7"));
        client.put(icebergView("without_mirror", VIRTUAL_VIEW, "hdfs://warehouse/views/metadata.json", null));
        RecordingViewSibling sibling = new RecordingViewSibling();
        HiveConnectorMetadata metadata = new HiveConnectorMetadata(
                client, dialectModeProperties(), new FakeConnectorContext(), () -> sibling,
                () -> {
                    throw new AssertionError("An Iceberg view must use the Iceberg sibling");
                }, handle -> {
                    throw new AssertionError("View operations do not need a scan handle");
                });

        ConnectorSession session = new ScopeSession(1L, "query", new TestStatementScope());
        for (String view : List.of("with_mirror", "without_mirror")) {
            Assertions.assertTrue(metadata.viewExists(session, DB, view));
            Assertions.assertTrue(metadata.getTableHandle(session, DB, view).isEmpty());
            Assertions.assertSame(sibling.definition, metadata.getViewDefinition(session, DB, view));
            Assertions.assertSame(sibling.viewMetadata, metadata.getViewMetadata(session, DB, view));
            metadata.dropView(session, DB, view);
        }

        Assertions.assertEquals(2, client.getTableCalls, "each HMS relation is read once per statement");
        Assertions.assertEquals(1, sibling.metadataCalls, "both views share the sibling's statement metadata");
        Assertions.assertEquals(List.of("db.with_mirror", "db.with_mirror", "db.without_mirror",
                "db.without_mirror"), sibling.loaded);
        Assertions.assertEquals(List.of("db.with_mirror", "db.without_mirror"), sibling.dropped);
        Assertions.assertTrue(client.droppedTables.isEmpty());
    }

    @Test
    public void conflictingAndIncompleteIcebergMetadataFailBeforeRouting() {
        FakeHmsClient client = new FakeHmsClient();
        client.put(icebergView("wrong_hms_type", "EXTERNAL_TABLE", "hdfs://warehouse/views/metadata.json", "SELECT 7"));
        client.put(icebergView("missing_location", VIRTUAL_VIEW, null, "SELECT 7"));
        client.put(HmsTableInfo.builder().dbName(DB).tableName("table_marked_as_view").tableType(VIRTUAL_VIEW)
                .parameters(Map.of("table_type", "ICEBERG")).build());

        HiveConnectorMetadata metadata = dialectModeMetadataOf(client);
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.viewExists(null, DB, "wrong_hms_type")).getMessage().contains("Conflicting HMS types"));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.getViewDefinition(null, DB, "missing_location")).getMessage()
                .contains("metadata_location"));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.dropView(null, DB, "table_marked_as_view")).getMessage().contains("Conflicting HMS"));
        Assertions.assertTrue(client.droppedTables.isEmpty());
    }

    @Test
    public void traditionalViewCanBeIdentifiedBeforeReadingItsText() {
        FakeHmsClient client = new FakeHmsClient();
        client.put(HmsTableInfo.builder().dbName(DB).tableName("incomplete").tableType(VIRTUAL_VIEW).build());
        client.put(HmsTableInfo.builder().dbName(DB).tableName("text_only").viewOriginalText("SELECT 1").build());
        HiveConnectorMetadata metadata = dialectModeMetadataOf(client);

        Assertions.assertTrue(metadata.viewExists(null, DB, "incomplete"));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.getViewDefinition(null, DB, "incomplete")).getMessage().contains("no view definition"));
        Assertions.assertEquals("SELECT 1", metadata.getViewDefinition(null, DB, "text_only").getSql());
    }

    private static HmsTableInfo icebergView(String name, String hmsType, String metadataLocation, String mirror) {
        Map<String, String> parameters = new HashMap<>();
        parameters.put("table_type", "IcEbErG-ViEw");
        if (metadataLocation != null) {
            parameters.put("metadata_location", metadataLocation);
        }
        return HmsTableInfo.builder().dbName(DB).tableName(name).tableType(hmsType)
                .parameters(parameters).viewExpandedText(mirror).build();
    }

    @Test
    public void getViewDefinitionReturnsExpandedTextColumnsAndPlaceholderDialect() {
        FakeHmsClient client = new FakeHmsClient();
        client.put(plainView("v", "SELECT id, name FROM base"));
        HiveConnectorMetadata metadata = metadataOf(client);

        ConnectorViewDefinition def = metadata.getViewDefinition(null, DB, "v");
        Assertions.assertEquals("SELECT id, name FROM base", def.getSql(),
                "a plain view returns its expanded text verbatim");
        Assertions.assertEquals("hive", def.getDialect(), "dialect is the placeholder (fe-core never reads it)");
        Assertions.assertEquals(Arrays.asList("id", "name"),
                def.getColumns().stream().map(ConnectorColumn::getName).collect(Collectors.toList()),
                "view columns come from the metastore table columns (non-empty)");
    }

    @Test
    public void partitionedViewIncludesTrailingPartitionColumns() {
        FakeHmsClient client = new FakeHmsClient();
        client.put(HmsTableInfo.builder().dbName(DB).tableName("v").tableType(VIRTUAL_VIEW)
                .viewExpandedText("SELECT id, p FROM base")
                .columns(List.of(col("id", "INT")))
                .partitionKeys(List.of(col("p", "STRING"))).build());

        ConnectorViewDefinition def = metadataOf(client).getViewDefinition(null, DB, "v");
        Assertions.assertEquals(List.of("id", "p"), def.getColumns().stream().map(ConnectorColumn::getName).toList());
    }

    @Test
    public void getViewDefinitionDecodesPrestoBase64OriginalSql() {
        FakeHmsClient client = new FakeHmsClient();
        client.put(prestoView("pv", "SELECT * FROM employees"));
        HiveConnectorMetadata metadata = metadataOf(client);

        ConnectorViewDefinition def = metadata.getViewDefinition(null, DB, "pv");
        Assertions.assertEquals("SELECT * FROM employees", def.getSql(),
                "the sentinel expanded text is skipped and the base64 originalSql is decoded");
    }

    @Test
    public void getViewDefinitionFallsBackToRawOriginalOnMalformedBase64() {
        FakeHmsClient client = new FakeHmsClient();
        HmsTableInfo malformed = HmsTableInfo.builder()
                .dbName(DB).tableName("bad")
                .tableType(VIRTUAL_VIEW)
                .viewExpandedText("/* Presto View */")
                .viewOriginalText("/* Presto View: @@not-base64@@ */")
                .columns(Arrays.asList(col("id", "INT")))
                .parameters(Collections.emptyMap())
                .build();
        client.put(malformed);
        HiveConnectorMetadata metadata = metadataOf(client);

        ConnectorViewDefinition def = metadata.getViewDefinition(null, DB, "bad");
        Assertions.assertEquals("/* Presto View: @@not-base64@@ */", def.getSql(),
                "a decode failure falls back to the raw original text (legacy parity)");
    }

    @Test
    public void dropViewRoutesToMetastoreDropTable() {
        FakeHmsClient client = new FakeHmsClient();
        client.put(plainView("v", "SELECT 1"));
        HiveConnectorMetadata metadata = metadataOf(client);

        metadata.dropView(null, DB, "v");
        Assertions.assertEquals(Collections.singletonList(DB + ".v"), client.droppedTables,
                "a view drop is a metastore dropTable (hive has no separate drop-view)");
    }

    @Test
    public void listViewNamesIsEmptyToAvoidDoubleListing() {
        HiveConnectorMetadata metadata = metadataOf(new FakeHmsClient());
        Assertions.assertTrue(metadata.listViewNames(null, DB).isEmpty(),
                "hive listTableNames already includes views; listViewNames must be empty or SHOW TABLES doubles");
    }

    @Test
    public void connectorDeclaresSupportsView() {
        HiveConnector connector = new HiveConnector(HiveTestProperties.minimalMap(), new FakeConnectorContext());
        Assertions.assertTrue(connector.getCapabilities().contains(ConnectorCapability.SUPPORTS_VIEW),
                "the hive connector must declare SUPPORTS_VIEW so the generic view path lights up post-flip");
        Assertions.assertFalse(connector.getCapabilities().contains(ConnectorCapability.SUPPORTS_VIEW_METADATA),
                "views keep the original read path unless iceberg.view.dialect-mode is on");
        HiveConnector dialectMode = new HiveConnector(
                HiveTestProperties.mapWith(IcebergViewProperties.DIALECT_MODE, "true"), new FakeConnectorContext());
        Assertions.assertTrue(dialectMode.getCapabilities().contains(ConnectorCapability.SUPPORTS_VIEW_METADATA));
    }

    private static final class RecordingViewSibling implements Connector, ConnectorMetadata {
        private final ConnectorViewDefinition definition =
                new ConnectorViewDefinition("SELECT 42", "doris", List.of(col("value", "INT")));
        private final ConnectorViewMetadata viewMetadata = ConnectorViewMetadata.unversioned(
                ConnectorViewMetadata.Kind.ICEBERG_VIEW, DB, "sibling_view", definition);
        private final List<String> loaded = new ArrayList<>();
        private final List<String> dropped = new ArrayList<>();
        private int metadataCalls;

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            metadataCalls++;
            return this;
        }

        @Override
        public ConnectorViewDefinition getViewDefinition(ConnectorSession session, String dbName, String viewName) {
            loaded.add(dbName + "." + viewName);
            return definition;
        }

        @Override
        public ConnectorViewMetadata getViewMetadata(ConnectorSession session, String dbName, String viewName) {
            loaded.add(dbName + "." + viewName);
            return viewMetadata;
        }

        @Override
        public void dropView(ConnectorSession session, String dbName, String viewName) {
            dropped.add(dbName + "." + viewName);
        }

        @Override
        public void close() {
        }
    }

    /**
     * Recording fake {@link HmsClient}: serves prebuilt {@link HmsTableInfo}s by name (throwing
     * {@link HmsClientException} for an unknown name, like the real client) and records dropTable calls. All
     * other operations are unused by the view SPI and throw.
     */
    private static final class FakeHmsClient implements HmsClient {
        private final Map<String, HmsTableInfo> tables = new HashMap<>();
        private final List<String> droppedTables = new ArrayList<>();
        private int getTableCalls;
        private HmsClientException failure;

        void put(HmsTableInfo info) {
            tables.put(info.getTableName(), info);
        }

        @Override
        public HmsTableInfo getTable(String dbName, String tableName) {
            getTableCalls++;
            if (failure != null) {
                throw failure;
            }
            HmsTableInfo info = tables.get(tableName);
            if (info == null) {
                throw new HmsClientException("Table not found",
                        new ConnectorTableNotFoundException(dbName, tableName, null));
            }
            return info;
        }

        @Override
        public boolean tableExists(String dbName, String tableName) {
            return tables.containsKey(tableName);
        }

        @Override
        public void dropTable(String dbName, String tableName) {
            droppedTables.add(dbName + "." + tableName);
        }

        @Override
        public Map<String, String> getDefaultColumnValues(String dbName, String tableName) {
            return Collections.emptyMap();
        }

        @Override
        public List<String> listDatabases() {
            throw new UnsupportedOperationException();
        }

        @Override
        public HmsDatabaseInfo getDatabase(String dbName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> listTables(String dbName) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> listPartitionNames(String dbName, String tableName, int maxParts) {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<HmsPartitionInfo> getPartitions(String dbName, String tableName,
                List<String> partNames) {
            throw new UnsupportedOperationException();
        }

        @Override
        public HmsPartitionInfo getPartition(String dbName, String tableName, List<String> values) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close() {
        }
    }
}
