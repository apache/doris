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

import org.apache.doris.connector.hms.HmsTableInfo;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorTableStatistics;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.SiblingConnector;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;
import org.apache.doris.connector.spi.search.ConnectorSearch;
import org.apache.doris.connector.spi.search.ConnectorSearchLazyMaterialization;
import org.apache.doris.connector.spi.search.ConnectorSearchOps;
import org.apache.doris.connector.spi.search.ConnectorSearchRequest;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class HivePaimonSiblingTest {
    private static final String INPUT = "org.apache.paimon.hive.mapred.PaimonInputFormat";
    private static final String PARQUET = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat";
    private final ConnectorSession session = new ScopeSession(12L, "query", new TestStatementScope());
    private final RecordingContext context = new RecordingContext();

    private static HmsTableInfo table(String input, Map<String, String> parameters) {
        return HmsTableInfo.builder().dbName("db").tableName("t").tableType("EXTERNAL_TABLE")
                .inputFormat(input).parameters(parameters).build();
    }

    private HiveConnectorMetadata metadata(HiveConnector gateway) {
        return gateway.newMetadata(new HiveConnectorMetadataTableHandleDivertTest.FakeHmsClient(
                table(INPUT, Map.of("table_type", "PAIMON")), true));
    }

    @Test
    public void recognizesSdkAndHiveRegistrationsWithoutClaimingOrdinaryFiles() {
        Assertions.assertEquals(HiveTableType.PAIMON,
                HiveTableFormatDetector.detect(table(PARQUET, Map.of("table_type", "pAiMoN"))));
        Assertions.assertEquals(HiveTableType.PAIMON, HiveTableFormatDetector.detect(table(INPUT, Map.of())));
        Assertions.assertEquals(HiveTableType.PAIMON, HiveTableFormatDetector.detect(table(null,
                Map.of("storage_handler", "org.apache.paimon.hive.PaimonStorageHandler"))));
        Assertions.assertEquals(HiveTableType.HIVE, HiveTableFormatDetector.detect(table(PARQUET,
                Map.of("file.format", "paimon", "storage_handler", "example.PaimonStorageHandler"))));
        Assertions.assertEquals(HiveTableType.ICEBERG,
                HiveTableFormatDetector.detect(table(INPUT, Map.of("table_type", "ICEBERG"))));
        Assertions.assertEquals(HiveTableType.UNKNOWN,
                HiveTableFormatDetector.detect(table("example.PaimonInputFormat", Map.of())));
    }

    @Test
    public void gatewayPinsHmsAndPreservesCatalogOptions() throws Exception {
        Map<String, String> props = Map.of("uri", HiveTestProperties.METASTORE_URI,
                "warehouse", "hdfs://test/warehouse", "paimon.catalog.type", "jdbc",
                "paimon.metastore", "rest", "paimon.table-default.file.format", "orc",
                "enable.mapping.varbinary", "true", "hadoop.username", "hive");
        try (HiveConnector gateway = new HiveConnector(props, context)) {
            HiveConnectorMetadata md = metadata(gateway);
            Assertions.assertEquals(0, context.builds);
            ConnectorTableHandle handle = md.getTableHandle(session, "db", "t").orElseThrow();
            Assertions.assertSame(context.plugin.handle, handle);
            Assertions.assertEquals("hms", context.properties.get("paimon.catalog.type"));
            Assertions.assertFalse(context.properties.containsKey("paimon.metastore"));
            Assertions.assertEquals(HiveTestProperties.METASTORE_URI, context.properties.get("hive.metastore.uris"));
            for (String key : List.of("warehouse", "paimon.table-default.file.format",
                    "enable.mapping.varbinary", "hadoop.username")) {
                Assertions.assertEquals(props.get(key), context.properties.get(key));
            }
            Assertions.assertEquals("jdbc", props.get("paimon.catalog.type"));
            ConnectorTableSchema schema = md.getTableSchema(session, handle);
            Assertions.assertEquals("paimon", schema.getDelegation().connectorType());
            Assertions.assertEquals("identity", schema.getWriteMetadataIdentity());
            Assertions.assertEquals(Map.of("path", "/t"), schema.getProperties());
            Assertions.assertEquals(EnumSet.of(ConnectorCapability.SUPPORTS_SHOW_CREATE_DDL,
                    ConnectorCapability.SUPPORTS_PARTITION_STATS, ConnectorCapability.SUPPORTS_SCAN_PARAM_OPTIONS,
                    ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE), schema.getTableCapabilities());
            Assertions.assertFalse(gateway.getCapabilities().contains(ConnectorCapability.SUPPORTS_PARTITION_STATS));
            Assertions.assertEquals(1, context.plugin.metadataBuilds);
            md.getTableHandle(new ScopeSession(12L, "next", new TestStatementScope()), "db", "t");
            Assertions.assertEquals(2, context.plugin.metadataBuilds);
            Assertions.assertEquals(1, context.builds);
            gateway.invalidateTable("db", "t");
            gateway.invalidatePartition("db", "t", List.of("p=1"));
            gateway.invalidateDb("db");
            gateway.invalidateAll();
            Assertions.assertEquals(List.of("db.t", "db.t[p=1]", "db", "all"), context.plugin.invalidations);
        }
        Assertions.assertEquals(1, context.plugin.closes);
    }

    @Test
    public void dlfGatewayLoadsPaimonWithoutAThriftUri() throws Exception {
        Map<String, String> props = HiveDlfCatalogPropertiesTest.dlfProperties();
        props.put("warehouse", "oss://test-bucket/warehouse");
        props.put("oss.endpoint", "oss.example.test");
        props.put("paimon.catalog.type", "jdbc");
        props.put("Paimon.Metastore", "rest");
        props.put("paimon.dlf.catalog.id", "other-catalog");
        props.put("paimon.doris.dlf.client-pool.identity", "other-pool");
        props.put("paimon. dlf.catalog.id", "other-catalog");
        props.put("paimon. doris.dlf.client-pool.identity", "other-pool");
        props.put("Paimon.Dlf.catalog.endpoint", "other.example.test");
        props.put("paimon.warehouse", "file:///local");
        props.put("paimon.table-option.bucket", "4");
        try (HiveConnector gateway = new HiveConnector(props, context)) {
            HiveConnectorMetadata md = metadata(gateway);
            ConnectorTableHandle handle = md.getTableHandle(session, "db", "t").orElseThrow();
            Assertions.assertSame(context.plugin.handle, handle);
            Assertions.assertEquals("paimon", md.getTableSchema(session, handle).getDelegation().connectorType());
            Assertions.assertEquals("dlf", context.properties.get("paimon.catalog.type"));
            Assertions.assertFalse(context.properties.containsKey("Paimon.Metastore"));
            Assertions.assertFalse(context.properties.containsKey("paimon.dlf.catalog.id"));
            Assertions.assertFalse(context.properties.containsKey("paimon.doris.dlf.client-pool.identity"));
            Assertions.assertFalse(context.properties.containsKey("paimon. dlf.catalog.id"));
            Assertions.assertFalse(context.properties.containsKey("paimon. doris.dlf.client-pool.identity"));
            Assertions.assertFalse(context.properties.containsKey("Paimon.Dlf.catalog.endpoint"));
            Assertions.assertFalse(context.properties.containsKey("paimon.warehouse"));
            Assertions.assertEquals("4", context.properties.get("paimon.table-option.bucket"));
            for (String key : List.of("dlf.catalog_id", "dlf.endpoint", "dlf.access_key", "dlf.secret_key",
                    "dlf.session_token", "oss.endpoint", "warehouse")) {
                Assertions.assertEquals(props.get(key), context.properties.get(key));
            }
            Assertions.assertEquals("jdbc", props.get("paimon.catalog.type"));
        }
    }

    @Test
    public void dlfRequiresWarehouseOnlyWhenOpeningPaimon() throws Exception {
        try (HiveConnector gateway = new HiveConnector(HiveDlfCatalogPropertiesTest.dlfProperties(), context)) {
            HiveConnectorMetadata md = metadata(gateway);
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                    () -> md.getTableHandle(session, "db", "t"));
            Assertions.assertTrue(error.getMessage().contains("warehouse"), error.getMessage());
            Assertions.assertEquals(0, context.builds);
        }
    }

    @Test
    public void dlfRejectsInvalidWarehousesBeforeBuildingPaimon() throws Exception {
        for (String location : List.of("file:///local", "/local", "relative", "oss:///missing-bucket",
                "oss://", "oss://user@bucket/path", "hdfs://cluster/data")) {
            Map<String, String> props = HiveDlfCatalogPropertiesTest.dlfProperties();
            props.put("warehouse", location);
            try (HiveConnector gateway = new HiveConnector(props, context)) {
                HiveConnectorMetadata md = metadata(gateway);
                DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                        () -> md.getTableHandle(session, "db", "t"), location);
                Assertions.assertTrue(error.getMessage().contains("warehouse"), error.getMessage());
                Assertions.assertEquals(0, context.builds);
            }
        }
    }

    @Test
    public void dlfProxyModeDeterminesPaimonBackend() {
        Map<String, String> props = HiveDlfCatalogPropertiesTest.dlfProperties();
        props.put("warehouse", "oss://test-bucket/warehouse");
        props.put("dlf.proxy.mode", "DLF_ONLY");
        Assertions.assertEquals("dlf", PaimonSiblingProperties.synthesize(props).get("paimon.catalog.type"));

        props.remove("warehouse");
        props.put("paimon.warehouse", "hdfs://cluster/data");
        props.put("hive.metastore.uris", HiveTestProperties.METASTORE_URI);
        props.put("dlf.catalog.proxyMode", "METASTORE_DLF_SUCCESS");
        Map<String, String> sibling = PaimonSiblingProperties.synthesize(props);
        Assertions.assertEquals("hms", sibling.get("paimon.catalog.type"));
        Assertions.assertEquals("hdfs://cluster/data", sibling.get("paimon.warehouse"));
        Assertions.assertEquals(HiveTestProperties.METASTORE_URI, sibling.get("hive.metastore.uris"));
    }

    @Test
    public void forwardsScanPolicySnapshotStatisticsSearchAndCreationUnderSiblingLoader() throws Exception {
        Thread thread = Thread.currentThread();
        ClassLoader previous = thread.getContextClassLoader();
        ClassLoader caller = new ClassLoader(previous) { };
        try (HiveConnector gateway = new HiveConnector(HiveTestProperties.minimalMap(), context)) {
            thread.setContextClassLoader(caller);
            HiveConnectorMetadata md = metadata(gateway);
            ConnectorCreateTableRequest request = ConnectorCreateTableRequest.builder()
                    .dbName("db").tableName("t").engineName("paimon").build();
            md.createTable(session, request);
            Assertions.assertSame(request, context.plugin.metadata.created);
            ConnectorTableHandle handle = md.getTableHandle(session, "db", "t").orElseThrow();
            Assertions.assertFalse(md.supportsCastPredicatePushdown(session, handle));
            Assertions.assertTrue(md.supportsColumnHandleSnapshotPin(session, handle));
            Assertions.assertFalse(md.usesStatementSnapshotForOptions(session, handle,
                    Map.of("scan.snapshot-id", "7")));
            ConnectorMvccSnapshot pin = ConnectorMvccSnapshot.builder().snapshotId(7).schemaId(3).build();
            Assertions.assertEquals(7, md.getTableStatistics(session, handle, pin).orElseThrow().getRowCount());
            Assertions.assertEquals("paimon",
                    md.getTableSchema(session, handle, pin).getDelegation().connectorType());
            ConnectorSearch search = md.prepareSearch(session, handle, null);
            Assertions.assertSame(handle, search.getScanHandle());
            Assertions.assertSame(search, md.applyFilter(session, search, null));
            Assertions.assertTrue(context.plugin.metadata.filtered);
            Assertions.assertSame(caller, thread.getContextClassLoader());
            Assertions.assertEquals(1, context.plugin.metadataBuilds);
            HiveTableHandle hive = new HiveTableHandle.Builder("db", "native", HiveTableType.HIVE).build();
            Assertions.assertTrue(md.supportsCastPredicatePushdown(session, hive));
            Assertions.assertFalse(md.supportsColumnHandleSnapshotPin(session, hive));
            Assertions.assertThrows(DorisConnectorException.class, () -> md.prepareSearch(session, hive, null));
        } finally {
            thread.setContextClassLoader(previous);
        }
    }

    @Test
    public void missingPluginRetriesAndAnUnclaimedHandleNeverFallsBackToHive() throws Exception {
        HiveConnector gateway = new HiveConnector(HiveTestProperties.minimalMap(), context);
        HiveConnectorMetadata md = metadata(gateway);
        context.available = false;
        DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                () -> md.getTableHandle(session, "db", "t"));
        Assertions.assertTrue(failure.getMessage().contains("paimon"));
        context.available = true;
        context.plugin.claimsHandle = false;
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> md.getTableHandle(session, "db", "t")).getMessage().contains("ownsHandle"));
        context.plugin.claimsHandle = true;
        Assertions.assertSame(context.plugin.handle, md.getTableHandle(session, "db", "t").orElseThrow());
        gateway.close();
        gateway.close();
        Assertions.assertThrows(DorisConnectorException.class, () -> md.getTableHandle(session, "db", "t"));
        Assertions.assertEquals(2, context.builds);
        Assertions.assertEquals(1, context.plugin.closes);
    }

    @Test
    public void racingFirstLookupsShareOnePluginAndReleaseItOnce() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(4);
        CountDownLatch start = new CountDownLatch(1);
        try (HiveConnector gateway = new HiveConnector(HiveTestProperties.minimalMap(), context)) {
            List<Future<SiblingConnector>> results = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                results.add(pool.submit(() -> {
                    start.await();
                    return gateway.getOrCreateSibling(HiveTableType.PAIMON);
                }));
            }
            start.countDown();
            SiblingConnector first = results.get(0).get(10, TimeUnit.SECONDS);
            for (Future<SiblingConnector> result : results) {
                Assertions.assertSame(first, result.get(10, TimeUnit.SECONDS));
            }
            Assertions.assertEquals(1, context.builds);
        } finally {
            pool.shutdownNow();
        }
        Assertions.assertEquals(1, context.plugin.closes);
    }

    private static final class RecordingContext extends FakeConnectorContext {
        final Plugin plugin = new Plugin();
        int builds;
        boolean available = true;
        Map<String, String> properties;

        @Override
        public Connector createSiblingConnector(String type, Map<String, String> properties) {
            Assertions.assertEquals("paimon", type);
            builds++;
            this.properties = properties;
            return available ? plugin : null;
        }
    }

    private static final class Plugin implements Connector {
        final ConnectorTableHandle handle = new ConnectorTableHandle() { };
        final Metadata metadata = new Metadata(handle);
        final List<String> invalidations = new ArrayList<>();
        boolean claimsHandle = true;
        int metadataBuilds;
        int closes;

        @Override
        public boolean ownsHandle(ConnectorTableHandle candidate) {
            return claimsHandle && candidate == handle;
        }

        @Override
        public ConnectorMetadata getMetadata(ConnectorSession session) {
            Assertions.assertSame(getClass().getClassLoader(), Thread.currentThread().getContextClassLoader());
            metadataBuilds++;
            return metadata;
        }

        @Override
        public Set<ConnectorCapability> getCapabilities() {
            return EnumSet.of(ConnectorCapability.SUPPORTS_SHOW_CREATE_DDL,
                    ConnectorCapability.SUPPORTS_PARTITION_STATS,
                    ConnectorCapability.SUPPORTS_SCAN_PARAM_OPTIONS, ConnectorCapability.SUPPORTS_MVCC_SNAPSHOT);
        }

        @Override
        public void invalidateTable(String db, String table) {
            invalidations.add(db + "." + table);
        }

        @Override
        public void invalidatePartition(String db, String table, List<String> names) {
            invalidations.add(db + "." + table + names);
        }

        @Override
        public void invalidateDb(String db) {
            invalidations.add(db);
        }

        @Override
        public void invalidateAll() {
            invalidations.add("all");
        }

        @Override
        public void close() {
            closes++;
        }
    }

    private static final class Metadata implements ConnectorMetadata, ConnectorSearchOps {
        final ConnectorTableHandle handle;
        ConnectorCreateTableRequest created;
        boolean filtered;

        Metadata(ConnectorTableHandle handle) {
            this.handle = handle;
        }

        @Override
        public Optional<ConnectorTableHandle> getTableHandle(ConnectorSession session, String db, String name) {
            Assertions.assertSame(getClass().getClassLoader(), Thread.currentThread().getContextClassLoader());
            return Optional.of(handle);
        }

        @Override
        public void createTable(ConnectorSession session, ConnectorCreateTableRequest request) {
            created = request;
        }

        @Override
        public ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle handle) {
            return new ConnectorTableSchema("t", List.of(), "PAIMON", Map.of("path", "/t"),
                    Set.of(ConnectorCapability.SUPPORTS_NESTED_COLUMN_PRUNE), "identity");
        }

        @Override
        public boolean supportsColumnHandleSnapshotPin(ConnectorSession session) {
            return true;
        }

        @Override
        public boolean supportsCastPredicatePushdown(ConnectorSession session) {
            return false;
        }

        @Override
        public boolean usesStatementSnapshotForOptions(ConnectorSession session, ConnectorTableHandle handle,
                Map<String, String> options) {
            return !options.containsKey("scan.snapshot-id");
        }

        @Override
        public Optional<ConnectorTableStatistics> getTableStatistics(ConnectorSession session,
                ConnectorTableHandle handle, ConnectorMvccSnapshot snapshot) {
            return Optional.of(new ConnectorTableStatistics(snapshot.getSnapshotId(), 100));
        }

        @Override
        public ConnectorSearch prepareSearch(ConnectorSession session, ConnectorTableHandle handle,
                ConnectorSearchRequest request) {
            return new ConnectorSearch(handle, List.of(), 1, 0, ConnectorSearchLazyMaterialization.NONE);
        }

        @Override
        public ConnectorSearch applyFilter(ConnectorSession session, ConnectorSearch search,
                ConnectorExpression filter) {
            filtered = true;
            return search;
        }
    }
}
