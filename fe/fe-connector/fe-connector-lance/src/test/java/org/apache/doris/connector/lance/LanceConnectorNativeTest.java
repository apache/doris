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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.handle.NamedColumnHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.scan.ConnectorScanProfile;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.Dataset;
import org.lance.Ref;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The connector end to end on real datasets, through the SPI the engine calls: a filesystem catalog over a
 * local warehouse, the statement's version pin, time travel and the split plan BE receives.
 *
 * <p>Skips, loudly, where the native libraries cannot load; see {@link LanceNativeTestSupport}. The
 * versioned dataset is the one the BE Lance reader tests read: version 1 holds fragment 0, version 2 adds
 * fragment 1 and version 3 adds fragment 2, committed at 03:53:50.752131, .754294 and .755891 UTC on
 * 2026-07-20.
 */
class LanceConnectorNativeTest {

    @TempDir
    Path warehouse;

    private LanceConnector connector;
    private ConnectorMetadata metadata;
    private LanceTestSession session;
    private ConnectorTableHandle table;

    @BeforeEach
    void openCatalogOverTheVersionedDataset() throws Exception {
        LanceNativeTestSupport.requireNativeLibraries();
        LanceNativeTestSupport.copyDataset(LanceNativeTestSupport.VERSIONED_ALL_TYPES, warehouse);
        connector = open(warehouse);
        session = new LanceTestSession();
        metadata = connector.getMetadata(session);
        table = metadata.getTableHandle(session, "default", "all_types").get();
    }

    @AfterEach
    void closeCatalog() {
        if (connector != null) {
            connector.close();
        }
    }

    private static LanceConnector open(Path warehouse) {
        Map<String, String> properties = new HashMap<>();
        properties.put("type", "lance");
        properties.put("warehouse", warehouse.toString());
        return (LanceConnector) new LanceConnectorProvider().create(properties, new LanceTestContext());
    }

    /** Without a manifest table, the directory namespace finds datasets by listing the warehouse root. */
    @Test
    void theRootNamespaceIsTheDefaultDatabase() {
        Assertions.assertEquals(Collections.singletonList("default"), metadata.listDatabaseNames(session));
        Assertions.assertTrue(metadata.databaseExists(session, "default"));
        Assertions.assertFalse(metadata.databaseExists(session, "missing"));
        Assertions.assertEquals(Collections.singletonList("all_types"), metadata.listTableNames(session, "default"));
        Assertions.assertFalse(metadata.getTableHandle(session, "default", "missing").isPresent());
        Assertions.assertTrue(connector.testConnection(session).isSuccess());
    }

    @Test
    void namespaceAndTableDdlRoundTripThroughTheConnector() {
        metadata.createDatabase(session, "ddl_db", Collections.emptyMap());
        connector.invalidateAll();
        session = new LanceTestSession();
        Assertions.assertTrue(metadata.databaseExists(session, "ddl_db"));
        metadata.createTable(session, ConnectorCreateTableRequest.builder()
                .dbName("ddl_db").tableName("ddl_table")
                .columns(Collections.singletonList(new ConnectorColumn("id", ConnectorType.of("BIGINT"),
                        null, true, null))).build());
        connector.invalidateAll();
        session = new LanceTestSession();
        ConnectorTableHandle created = metadata.getTableHandle(session, "ddl_db", "ddl_table").get();
        Assertions.assertEquals("id", metadata.getTableSchema(session, created).getColumns().get(0).getName());
        metadata.addColumn(session, created, new ConnectorColumn("extra", ConnectorType.of("INT"), null, true, null),
                null);
        connector.invalidateAll();
        session = new LanceTestSession();
        Assertions.assertEquals(2, metadata.getTableSchema(session, created).getColumns().size());
        metadata.renameColumn(session, created, "EXTRA", "renamed");
        connector.invalidateAll();
        session = new LanceTestSession();
        Assertions.assertEquals("renamed", metadata.getTableSchema(session, created).getColumns().get(1).getName());
        metadata.dropColumn(session, created, "RENAMED");
        connector.invalidateAll();
        session = new LanceTestSession();
        Assertions.assertEquals(1, metadata.getTableSchema(session, created).getColumns().size());
        metadata.dropTable(session, created);
        connector.invalidateAll();
        session = new LanceTestSession();
        Assertions.assertFalse(metadata.getTableHandle(session, "ddl_db", "ddl_table").isPresent());
        metadata.dropDatabase(session, "ddl_db", false, false);
        connector.invalidateAll();
        session = new LanceTestSession();
        Assertions.assertFalse(metadata.databaseExists(session, "ddl_db"));
    }

    @Test
    void tablePropertiesAndCommentsSurviveColumnEvolution() {
        metadata.createTable(session, ConnectorCreateTableRequest.builder().dbName("default")
                .tableName("ddl_properties").comment("table comment")
                .properties(Collections.singletonMap("owner", "doris"))
                .columns(Arrays.asList(new ConnectorColumn("id", ConnectorType.of("BIGINT"),
                                "identifier", false, null),
                        new ConnectorColumn("score", ConnectorType.of("INT"), null, true, null))).build());
        connector.invalidateAll();
        session = new LanceTestSession();
        ConnectorTableHandle created = metadata.getTableHandle(session, "default", "ddl_properties").get();
        String ddl = metadata.renderShowCreateTableDdl(session, created).get();
        Assertions.assertTrue(ddl.contains("`id` BIGINT NOT NULL COMMENT \"identifier\""), ddl);
        Assertions.assertTrue(ddl.contains("COMMENT \"table comment\""), ddl);
        Assertions.assertTrue(ddl.contains("\"owner\" = \"doris\""), ddl);
        Assertions.assertFalse(ddl.contains(warehouse.toString()), ddl);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.modifyColumn(session, created,
                        new ConnectorColumn("score", ConnectorType.of("BIGINT"), null, false, null)
                                .withSpecified(true, false), null));
        Assertions.assertEquals(ConnectorType.of("INT"),
                column(metadata.getTableSchema(new LanceTestSession(), created), "score").getType());
        metadata.modifyColumn(session, created,
                new ConnectorColumn("score", ConnectorType.of("BIGINT"), null, true, null), null);
        connector.invalidateAll();
        session = new LanceTestSession();
        Assertions.assertEquals(ConnectorType.of("BIGINT"),
                column(metadata.getTableSchema(session, created), "score").getType());
        metadata.modifyColumn(session, created,
                new ConnectorColumn("score", ConnectorType.of("BIGINT"), null, false, null)
                        .withSpecified(true, false), null);
        connector.invalidateAll();
        session = new LanceTestSession();
        Assertions.assertFalse(column(metadata.getTableSchema(session, created), "score").isNullable());
        Assertions.assertTrue(metadata.renderShowCreateTableDdl(session, created).get()
                .contains("COMMENT \"table comment\""));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.renameTable(session, created, "renamed"));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.createDatabase(session, "default", Collections.emptyMap()));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.dropDatabase(session, "default", false, false));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> metadata.addColumn(session, created,
                        new ConnectorColumn("ID", ConnectorType.of("BIGINT"), null, true, null), null));
    }

    @Test
    void unchangedDecimalModifyKeepsTheType() {
        ConnectorColumn decimal = new ConnectorColumn("amount", ConnectorType.of("DECIMAL32", 9, 2), null,
                true, null);
        metadata.createTable(session, ConnectorCreateTableRequest.builder().dbName("default")
                .tableName("decimal_ddl").columns(Collections.singletonList(decimal)).build());
        connector.invalidateAll();
        session = new LanceTestSession();
        ConnectorTableHandle created = metadata.getTableHandle(session, "default", "decimal_ddl").get();
        Assertions.assertDoesNotThrow(() -> metadata.modifyColumn(session, created, decimal, null));
    }

    @Test
    void queryPinsTheNewestVersionAndReadsItsSchema() {
        ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(session, table).get();
        Assertions.assertEquals(3, pin.getSnapshotId());
        Assertions.assertEquals(pin.getSnapshotId(), pin.getSchemaId());
        Assertions.assertTrue(pin.isSchemaRetained());

        ConnectorTableSchema schema = metadata.getTableSchema(session, table);
        Assertions.assertEquals(27, schema.getColumns().size());
        ConnectorColumn rowId = schema.getColumns().get(0);
        Assertions.assertEquals("row_id", rowId.getName());
        Assertions.assertEquals(ConnectorType.of("BIGINT"), rowId.getType());
        Assertions.assertFalse(rowId.isNullable());
        Assertions.assertEquals(ConnectorType.of("TIMESTAMPTZ", 6, 0), column(schema, "timestamp_value").getType());
        Assertions.assertEquals(ConnectorType.of("DECIMALV3", 76, 38), column(schema, "decimal_76_38").getType());
        // No table properties: SHOW CREATE TABLE prints them unmasked.
        Assertions.assertTrue(schema.getProperties().isEmpty());
        Assertions.assertEquals(27, metadata.getColumnHandles(session, table).size());
        Assertions.assertEquals(4, metadata.getTableStatistics(session, table).get().getRowCount());

        Assertions.assertEquals(Arrays.asList(Arrays.asList(0L), Arrays.asList(1L), Arrays.asList(2L)),
                fragmentsOf(plan(metadata.applySnapshot(session, table, pin)), 3));
    }

    @Test
    void implicitSchemaPinSurvivesAnExternalSchemaCommitAndAFreshSession() {
        ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(session, table).get();
        try (Dataset writer = Dataset.open(warehouse.resolve("all_types.lance").toString())) {
            writer.dropColumns(Collections.singletonList("row_id"));
        }
        LanceTestSession later = new LanceTestSession();
        ConnectorMetadata laterMetadata = connector.getMetadata(later);
        Assertions.assertEquals(26, laterMetadata.getTableSchema(later, table).getColumns().size());
        Assertions.assertTrue(pin.isSchemaRetained());
        Assertions.assertEquals(3, pin.getSchemaId());
        ConnectorTableSchema retained = laterMetadata.getTableSchema(later, table, pin);
        Assertions.assertEquals(27, retained.getColumns().size());
        Assertions.assertEquals("row_id", retained.getColumns().get(0).getName());
        Assertions.assertEquals(27, laterMetadata.getColumnHandles(later, table, pin).size());
        Assertions.assertEquals(3, ((LanceTableHandle) laterMetadata.applySnapshot(later, table, pin))
                .getVersion().getAsLong());
    }

    @Test
    void historicalStatisticsPinAnUnpinnedHandleInAFreshSession() {
        ConnectorMvccSnapshot first = metadata.resolveTimeTravel(session, table,
                ConnectorTimeTravelSpec.snapshotId("1")).get();
        LanceTestSession statisticsSession = new LanceTestSession();
        ConnectorMetadata statistics = connector.getMetadata(statisticsSession);
        Assertions.assertEquals(4, statistics.getTableStatistics(statisticsSession, table).get().getRowCount());
        Assertions.assertEquals(1, statistics.getTableStatistics(statisticsSession, table, first).get().getRowCount());
    }

    @Test
    void forVersionAsOfPlansThatVersionsFragments() {
        Assertions.assertEquals(Collections.singletonList(Arrays.asList(0L)),
                fragmentsOf(plan(pin(ConnectorTimeTravelSpec.snapshotId("1"))), 1));
        Assertions.assertEquals(Arrays.asList(Arrays.asList(0L), Arrays.asList(1L)),
                fragmentsOf(plan(pin(ConnectorTimeTravelSpec.snapshotId("2"))), 2));
        // A version is a version however the engine classified the literal.
        Assertions.assertEquals(Collections.singletonList(Arrays.asList(0L)),
                fragmentsOf(plan(pin(ConnectorTimeTravelSpec.versionRef("1"))), 1));
        ConnectorMvccSnapshot first = metadata.resolveTimeTravel(session, table,
                ConnectorTimeTravelSpec.snapshotId("1")).get();
        Assertions.assertEquals(27, metadata.getTableSchema(session, table, first).getColumns().size());
        Assertions.assertEquals(1, metadata.getTableStatistics(session,
                metadata.applySnapshot(session, table, first)).get().getRowCount());
    }

    /** FOR TIME AS OF compares commit times in full, in the session time zone. */
    @Test
    void forTimeAsOfPicksTheVersionCommittedAtOrBeforeTheTime() {
        Assertions.assertEquals(1, versionAt("2026-07-20 03:53:50.753", "UTC"));
        Assertions.assertEquals(2, versionAt("2026-07-20 03:53:50.755", "UTC"));
        Assertions.assertEquals(3, versionAt("2026-07-20 03:53:51", "UTC"));
        Assertions.assertEquals(1, versionAt("2026-07-20 11:53:50.753", "Asia/Shanghai"));
        // Version 1 was committed 131 microseconds into this millisecond, so it is after it.
        Assertions.assertEquals("Lance table default.all_types has no version at or before '2026-07-20 03:53:50.752'",
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> versionAt("2026-07-20 03:53:50.752", "UTC")).getMessage());
        Assertions.assertEquals("Cannot parse Lance FOR TIME AS OF value '20260720', expected"
                        + " 'yyyy-MM-dd HH:mm:ss' or 'yyyy-MM-dd HH:mm:ss.SSS'",
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> versionAt("20260720", "UTC")).getMessage());
    }

    @Test
    void missingVersionTagAndBranchFailClearly() {
        DorisConnectorException missing = Assertions.assertThrows(DorisConnectorException.class,
                () -> pin(ConnectorTimeTravelSpec.snapshotId("9")));
        Assertions.assertEquals("Lance version 9 of default.all_types was not found", missing.getMessage());
        // A non-numeric FOR VERSION AS OF names a tag; a signed number is still an invalid version.
        Assertions.assertEquals("Lance tag 'v1' of default.all_types was not found",
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> pin(ConnectorTimeTravelSpec.versionRef("v1"))).getMessage());
        Assertions.assertEquals("Lance FOR VERSION AS OF requires a positive version, but was -1",
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> pin(ConnectorTimeTravelSpec.versionRef("-1"))).getMessage());
        Assertions.assertEquals("Lance tag 't1' of default.all_types was not found",
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> pin(ConnectorTimeTravelSpec.tag("t1"))).getMessage());
        Assertions.assertEquals("Lance branch 'b1' of default.all_types was not found",
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> pin(ConnectorTimeTravelSpec.branch("b1"))).getMessage());
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> pin(ConnectorTimeTravelSpec.incremental(Collections.singletonMap("startSnapshotId", "1"))))
                .getMessage().startsWith("Lance tables do not support INCREMENTAL scan parameters"));
    }

    /**
     * FOR VERSION AS OF and FOR TIME AS OF inside @branch (the engine qualifies the spec with the branch) resolve on
     * the branch's own chain, which starts at the version it was forked from; @branch(main) is the main chain. The
     * pin carries the branch back to applySnapshot.
     */
    @Test
    void snapshotsWithinABranchResolveOnTheBranchChain() {
        try (Dataset dataset = Dataset.open(warehouse.resolve("all_types.lance").toString());
                Dataset branch = dataset.createBranch("dev", Ref.ofMain(2))) {
            Assertions.assertEquals(2, branch.version());
        }
        ConnectorMvccSnapshot version = metadata.resolveTimeTravel(session, table,
                ConnectorTimeTravelSpec.snapshotId("2").withinBranch("dev")).get();
        Assertions.assertEquals(2, version.getSnapshotId());
        Assertions.assertEquals("dev", version.getProperties().get(LanceConnectorMetadata.BRANCH_PROPERTY));
        LanceTableHandle pinned = (LanceTableHandle) metadata.applySnapshot(session, table, version);
        Assertions.assertEquals(Optional.of("dev"), pinned.getBranch());
        Assertions.assertEquals(2, pinned.getVersion().getAsLong());
        // Main committed version 3 after the fork, so the branch has no version 3.
        Assertions.assertEquals("Lance version 3 of default.all_types@dev was not found",
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> pin(ConnectorTimeTravelSpec.snapshotId("3").withinBranch("dev"))).getMessage());
        // The fork, made just now, is the branch's only commit: main's commit times select nothing on it.
        ConnectorMvccSnapshot later = metadata.resolveTimeTravel(session, table,
                ConnectorTimeTravelSpec.timestamp("2099-01-01 00:00:00", false).withinBranch("dev")).get();
        Assertions.assertEquals(2, later.getSnapshotId());
        Assertions.assertEquals("dev", later.getProperties().get(LanceConnectorMetadata.BRANCH_PROPERTY));
        Assertions.assertEquals("Lance branch 'dev' of default.all_types has no version at or before"
                        + " '2026-07-20 03:53:51'; a branch only holds the versions from its creation on",
                Assertions.assertThrows(DorisConnectorException.class, () -> pin(
                        ConnectorTimeTravelSpec.timestamp("2026-07-20 03:53:51", false).withinBranch("dev")))
                        .getMessage());
        ConnectorMvccSnapshot main = metadata.resolveTimeTravel(session, table,
                ConnectorTimeTravelSpec.snapshotId("3").withinBranch("main")).get();
        Assertions.assertEquals(3, main.getSnapshotId());
        Assertions.assertFalse(main.getProperties().containsKey(LanceConnectorMetadata.BRANCH_PROPERTY));
    }

    /**
     * The profile of a scan counts each stage of the statement's metadata reads of its table, and its planning: the
     * query-begin pin reads the newest version, FOR TIME AS OF opens the newest version and checks out the one it
     * picks, which counts as version resolution, and the scan of the pinned version reuses the statement's first
     * read.
     */
    @Test
    void scanProfileCountsTheStatementsMetadataReadsAndItsPlanning() {
        ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(session, table).get();
        Assertions.assertEquals(2, metadata.resolveTimeTravel(session, table,
                ConnectorTimeTravelSpec.timestamp("2026-07-20 03:53:50.755", false)).get().getSnapshotId());
        plan(metadata.applySnapshot(session, table, pin));

        List<ConnectorScanProfile> profiles = connector.getScanPlanProvider().collectScanProfiles(session);
        Assertions.assertEquals(1, profiles.size());
        Assertions.assertEquals("Lance Metadata Metrics", profiles.get(0).getGroupName());
        Assertions.assertEquals("Table Scan (default.all_types)", profiles.get(0).getScanLabel());
        Map<String, String> counts = new HashMap<>(profiles.get(0).getMetrics());
        counts.keySet().removeIf(name -> name.endsWith("Time"));
        Map<String, String> expected = new HashMap<>();
        expected.put("MetadataReadCalls", "2");
        expected.put("MetadataReadFailures", "0");
        expected.put("SplitPlanningCalls", "1");
        expected.put("SplitPlanningFailures", "0");
        expected.put("TableAccessResolveCalls", "2");
        expected.put("DatasetOpenCalls", "2");
        expected.put("VersionResolveCalls", "2");
        expected.put("SchemaReadCalls", "2");
        expected.put("FragmentMetadataReadCalls", "2");
        Assertions.assertEquals(expected, counts);
        Assertions.assertTrue(connector.getScanPlanProvider().collectScanProfiles(session).isEmpty());
    }

    /** The regression dataset carries every type Lance tables map, including the additional ones. */
    @Test
    void projectingAnAdditionalTypeRaisesTheUpgradeFence(@TempDir Path regressionWarehouse) throws Exception {
        LanceNativeTestSupport.copyDataset(
                "docker/thirdparties/docker-compose/iceberg/scripts/preinstalled_data/lance/all_types.lance",
                regressionWarehouse);
        LanceConnector regression = open(regressionWarehouse);
        try {
            LanceTestSession statement = new LanceTestSession();
            ConnectorMetadata regressionMetadata = regression.getMetadata(statement);
            ConnectorTableHandle allTypes = regressionMetadata.applySnapshot(statement,
                    regressionMetadata.getTableHandle(statement, "default", "all_types").get(),
                    regressionMetadata.beginQuerySnapshot(statement,
                            regressionMetadata.getTableHandle(statement, "default", "all_types").get()).get());
            Assertions.assertNull(regression.getScanPlanProvider().getScanNodePropertiesResult(statement, allTypes,
                    Collections.singletonList(new NamedColumnHandle("row_id")), Optional.empty())
                    .getProperties().get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
            for (String column : Arrays.asList("null_col", "duration_ns_col", "json_col", "bfloat16_vector_col")) {
                Assertions.assertEquals("Additional Lance types", regression.getScanPlanProvider()
                        .getScanNodePropertiesResult(statement, allTypes,
                                Collections.singletonList(new NamedColumnHandle(column)), Optional.empty())
                        .getProperties().get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS), column);
            }
        } finally {
            regression.close();
        }
    }

    private long versionAt(String time, String sessionTimeZone) {
        LanceTestSession zoned = new LanceTestSession(sessionTimeZone);
        return connector.getMetadata(zoned).resolveTimeTravel(zoned, table,
                ConnectorTimeTravelSpec.timestamp(time, false)).get().getSnapshotId();
    }

    private ConnectorTableHandle pin(ConnectorTimeTravelSpec spec) {
        return metadata.applySnapshot(session, table, metadata.resolveTimeTravel(session, table, spec).get());
    }

    private List<ConnectorScanRange> plan(ConnectorTableHandle pinned) {
        return connector.getScanPlanProvider().planScan(session,
                ConnectorScanRequest.builder(pinned, Collections.emptyList()).build());
    }

    /** The fragments each range sends BE, checking every range is pinned to {@code version}. */
    private static List<List<Long>> fragmentsOf(List<ConnectorScanRange> ranges, long version) {
        List<List<Long>> fragments = new ArrayList<>();
        for (ConnectorScanRange range : ranges) {
            TTableFormatFileDesc formatDesc = new TTableFormatFileDesc();
            range.populateRangeParams(formatDesc, new TFileRangeDesc());
            Assertions.assertEquals(version, formatDesc.getLanceParams().getVersion());
            Assertions.assertTrue(formatDesc.getLanceParams().getDatasetUri().endsWith("all_types.lance"));
            fragments.add(formatDesc.getLanceParams().getFragmentIds());
        }
        return fragments;
    }

    private static ConnectorColumn column(ConnectorTableSchema schema, String name) {
        return schema.getColumns().stream().filter(c -> c.getName().equals(name)).findFirst().get();
    }
}
