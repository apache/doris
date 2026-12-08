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

import org.apache.doris.connector.spi.ConnectorCapability;
import org.apache.doris.connector.spi.ConnectorTableStatistics;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.Collections;
import java.util.Optional;

/**
 * Unit tests for FIX-H4: {@link IcebergConnectorMetadata#getTableStatistics}.
 *
 * <p>Without the override, IcebergConnectorMetadata inherited {@code ConnectorStatisticsOps}'s
 * {@code Optional.empty()}, so every iceberg base table reported row count -1 to the FE optimizer
 * (cardinality collapses to 1, join reorder disabled, SHOW TABLE STATUS = -1). The fix mirrors
 * {@code PaimonConnectorMetadata.getTableStatistics} in structure but uses the legacy iceberg FORMULA
 * ({@code IcebergUtils.getIcebergRowCount} -> {@code getCountFromSummary(summary, true)}: currentSnapshot
 * summary {@code total-records - total-position-deletes}, gated to UNKNOWN when equality deletes are present,
 * per upstream #64648). Tests run against a real {@link InMemoryCatalog} table (no Mockito), the
 * {@link RecordingIcebergCatalogOps} fake serving it through the seam.
 */
public class IcebergConnectorMetadataStatisticsTest {

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()));

    // ---------------------------------------------------------------------
    // Fixtures
    // ---------------------------------------------------------------------

    /** A fresh (empty) v2 InMemoryCatalog table db1.t1 — v2 so row-level delete files are legal. */
    private static Table newTable() {
        return newTable("2");
    }

    private static Table newTable(String formatVersion) {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        return catalog.createTable(
                TableIdentifier.of("db1", "t1"), SCHEMA, PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", formatVersion));
    }

    private static ObjectNode metadataJson(Table table) throws IOException {
        return (ObjectNode) JsonUtil.mapper().readTree(
                TableMetadataParser.toJson(((BaseTable) table).operations().current()));
    }

    private static Table tableFromMetadata(Table table, ObjectNode json) {
        return new BaseTable(new StaticTableOperations(
                TableMetadataParser.fromJson(json.toString()), table.io()), table.name());
    }

    private static DataFile dataFile(String path, long records) {
        return DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath(path).withFileSizeInBytes(100).withRecordCount(records)
                .withFormat(FileFormat.PARQUET).build();
    }

    private static DeleteFile positionDeletes(String path, long records) {
        return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                .ofPositionDeletes()
                .withPath(path).withFileSizeInBytes(50).withRecordCount(records)
                .withFormat(FileFormat.PARQUET).build();
    }

    private static DeleteFile equalityDeletes(String path, long records) {
        return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                .ofEqualityDeletes(1)
                .withPath(path).withFileSizeInBytes(50).withRecordCount(records)
                .withFormat(FileFormat.PARQUET).build();
    }

    private static IcebergConnectorMetadata metadataFor(Table table, RecordingIcebergCatalogOps ops) {
        ops.table = table;
        return new IcebergConnectorMetadata(ops, IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext());
    }

    private static ConnectorTableHandle handle() {
        return new IcebergTableHandle("db1", "t1");
    }

    // ---------------------------------------------------------------------
    // Tests
    // ---------------------------------------------------------------------

    @Test
    public void rowCountFromTotalRecords() {
        Table table = newTable();
        table.newAppend().appendFile(dataFile("/data/f1.parquet", 100)).commit();

        IcebergConnectorMetadata metadata = metadataFor(table, new RecordingIcebergCatalogOps());
        Optional<ConnectorTableStatistics> stats = metadata.getTableStatistics(null, handle());

        // WHY: a populated table must report its real row count, not UNKNOWN, or the CBO collapses cardinality
        // to 1 (the whole point of the fix).
        Assertions.assertTrue(stats.isPresent(), "a positive row count must be reported, not UNKNOWN");
        Assertions.assertEquals(100L, stats.get().getRowCount());
        // Legacy getIcebergRowCount computes ONLY row count; data size stays unknown (-1).
        Assertions.assertEquals(-1L, stats.get().getDataSize());
        ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(null, handle()).orElseThrow();
        Assertions.assertEquals(100L, pin.getRowCount());
        String version = table.uuid() + ":" + table.currentSnapshot().snapshotId() + ":" + table.schema().schemaId();
        Assertions.assertEquals(version, pin.getStatisticsVersion().orElseThrow());
        Assertions.assertNotEquals(pin, ConnectorMvccSnapshot.builder().snapshotId(pin.getSnapshotId())
                .schemaId(pin.getSchemaId()).retainSchema(true).statistics(100L, "other-table").build());
        Assertions.assertTrue(metadata.getTableSchema(null, handle()).getTableCapabilities()
                .contains(ConnectorCapability.SUPPORTS_BLOCK_AGGREGATION));
        Assertions.assertTrue(metadata.getTableSchema(null, handle(), pin).getTableCapabilities()
                .contains(ConnectorCapability.SUPPORTS_BLOCK_AGGREGATION));
    }

    @Test
    public void rowCountNetsOutPositionDeletes() {
        Table table = newTable();
        table.newAppend().appendFile(dataFile("/data/f1.parquet", 100)).commit();
        table.newRowDelta().addDeletes(positionDeletes("/data/pd1.parquet", 30)).commit();

        IcebergConnectorMetadata metadata = metadataFor(table, new RecordingIcebergCatalogOps());
        Optional<ConnectorTableStatistics> stats = metadata.getTableStatistics(null, handle());

        // WHY: legacy formula is total-records - total-position-deletes. MUTATION: dropping the subtraction
        // yields 100, not 70.
        Assertions.assertTrue(stats.isPresent());
        Assertions.assertEquals(70L, stats.get().getRowCount());
        Assertions.assertEquals(70L, metadata.beginQuerySnapshot(null, handle()).orElseThrow().getRowCount());
    }

    @ParameterizedTest
    @ValueSource(strings = {"invalid", "-1", "101"})
    public void unusablePositionDeleteCountLeavesThePinReadable(String deletes) throws IOException {
        Table table = newTable();
        table.newAppend().appendFile(dataFile("/data/f1.parquet", 100)).commit();
        ObjectNode json = metadataJson(table);
        ((ObjectNode) json.at("/snapshots/0/summary")).put("total-position-deletes", deletes);
        IcebergConnectorMetadata metadata = metadataFor(tableFromMetadata(table, json), new RecordingIcebergCatalogOps());

        Assertions.assertEquals(-1L, metadata.beginQuerySnapshot(null, handle()).orElseThrow().getRowCount());
    }

    @Test
    public void v1SnapshotWithoutUuidCanBePinnedWithoutStatisticsVersion() throws IOException {
        Table table = newTable("1");
        table.newAppend().appendFile(dataFile("/data/f1.parquet", 100)).commit();
        ObjectNode json = metadataJson(table);
        json.remove("table-uuid");
        IcebergConnectorMetadata metadata = metadataFor(tableFromMetadata(table, json), new RecordingIcebergCatalogOps());
        TestStatementScope scope = new TestStatementScope();
        try {
            ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(
                    new IcebergStatementScopeTest.ScopeSession(1L, "uuidless", scope), handle()).orElseThrow();
            Assertions.assertEquals(table.currentSnapshot().snapshotId(), pin.getSnapshotId());
            Assertions.assertEquals(100L, pin.getRowCount());
            Assertions.assertFalse(pin.getStatisticsVersion().isPresent());
        } finally {
            scope.closeAll();
        }
    }

    @Test
    public void emptyTableReportsUnknown() {
        Table table = newTable(); // no snapshot at all

        IcebergConnectorMetadata metadata = metadataFor(table, new RecordingIcebergCatalogOps());
        Optional<ConnectorTableStatistics> stats = metadata.getTableStatistics(null, handle());
        ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(null, handle()).orElseThrow();
        Assertions.assertEquals(-1L, pin.getRowCount());
        Assertions.assertFalse(pin.getStatisticsVersion().isPresent());

        // WHY: legacy getIcebergRowCount returns UNKNOWN when currentSnapshot() == null; the connector maps
        // that to empty so the FE keeps UNKNOWN.
        Assertions.assertFalse(stats.isPresent(), "an empty table (no snapshot) must degrade to UNKNOWN");
    }

    @Test
    public void zeroNetRowsReportUnknown() {
        Table table = newTable();
        table.newAppend().appendFile(dataFile("/data/f1.parquet", 100)).commit();
        table.newRowDelta().addDeletes(positionDeletes("/data/pd1.parquet", 100)).commit();

        Optional<ConnectorTableStatistics> stats =
                metadataFor(table, new RecordingIcebergCatalogOps()).getTableStatistics(null, handle());

        // WHY: net 0 rows must report UNKNOWN, not 0. Legacy data-table consumer was `rowCount > 0 ? .. : UNKNOWN`,
        // but the NEW consumer (PluginDrivenExternalTable.fetchRowCount) takes the value whenever >= 0 — so a 0
        // returned as Optional.of(0) would surface as 0. MUTATION: changing the `> 0` gate to `>= 0` surfaces 0.
        Assertions.assertFalse(stats.isPresent(), "0 net rows must map to UNKNOWN, not 0");
    }

    @Test
    public void systemTableReportsUnknownWithoutLoading() {
        Table table = newTable();
        table.newAppend().appendFile(dataFile("/data/f1.parquet", 100)).commit();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        IcebergConnectorMetadata metadata = metadataFor(table, ops);
        ConnectorTableHandle sysHandle = metadata.getSysTableHandle(null, handle(), "snapshots").get();

        Optional<ConnectorTableStatistics> stats = metadata.getTableStatistics(null, sysHandle);

        // WHY: legacy IcebergSysExternalTable.fetchRowCount is unconditionally UNKNOWN — a deliberate divergence
        // from paimon, which DOES report sys-table counts. A metadata table's "rows" are not data rows, and a
        // sys handle would otherwise load the BASE table and misreport its 100. MUTATION: removing the
        // isSystemTable() guard loads the base table -> present(100); the empty assertion fails. The null
        // lastLoadTable additionally proves the guard short-circuits BEFORE the seam load.
        Assertions.assertFalse(stats.isPresent(), "system tables must report UNKNOWN (legacy parity)");
        Assertions.assertNull(ops.lastLoadTable, "the sys-table guard must short-circuit before loadTable");
        ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(null, handle()).orElseThrow();
        Assertions.assertFalse(metadata.getTableSchema(null, sysHandle, pin).getTableCapabilities()
                .contains(ConnectorCapability.SUPPORTS_BLOCK_AGGREGATION));
    }

    @Test
    public void loadFailureDegradesToUnknown() {
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.throwOnLoadTable = true;
        IcebergConnectorMetadata metadata =
                new IcebergConnectorMetadata(ops, IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext());

        // WHY: a statistics miss must NEVER break query planning. MUTATION: letting the exception propagate
        // makes assertDoesNotThrow fail.
        Optional<ConnectorTableStatistics> stats = Assertions.assertDoesNotThrow(
                () -> metadata.getTableStatistics(null, handle()));
        Assertions.assertFalse(stats.isPresent(), "a load failure must degrade to UNKNOWN, not throw");
    }

    @Test
    public void equalityDeletesGateTableStatisticsToUnknown() {
        Table table = newTable();
        table.newAppend().appendFile(dataFile("/data/f1.parquet", 100)).commit();
        table.newRowDelta().addDeletes(equalityDeletes("/data/ed1.parquet", 5)).commit();

        IcebergConnectorMetadata metadata = metadataFor(table, new RecordingIcebergCatalogOps());
        Optional<ConnectorTableStatistics> stats = metadata.getTableStatistics(null, handle());

        // WHY: with equality deletes present the snapshot summary cannot net out the deleted rows, so
        // total-records (100) overstates the real count. Legacy getIcebergRowCount -> getCountFromSummary(
        // summary, true) (upstream #64648) gates such tables to UNKNOWN, and this connector's own COUNT(*)
        // pushdown (IcebergScanPlanProvider.getCountFromSummary) does the same; the table-stats path must match
        // or the two disagree and the CBO is fed an inflated count. MUTATION: dropping the
        // `!equalityDeletes.equals("0")` gate surfaces present(100) and this assertion fails.
        Assertions.assertFalse(stats.isPresent(),
                "equality deletes must gate table statistics to UNKNOWN (summary cannot net them out)");
        Assertions.assertEquals(-1L, metadata.beginQuerySnapshot(null, handle()).orElseThrow().getRowCount());
    }
}
