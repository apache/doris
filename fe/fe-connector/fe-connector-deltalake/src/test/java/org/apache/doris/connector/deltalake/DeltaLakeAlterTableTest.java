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

import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.spi.Connector;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPosition;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionField;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionSpec;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.Operation;
import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.defaults.engine.DefaultJsonHandler;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.internal.data.ScanStateRow;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TypeChange;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

class DeltaLakeAlterTableTest {
    private static final ConnectorType INT = ConnectorType.of("INT");
    private static final String MODE = "delta.columnMapping.mode";
    private static final String ID = "delta.columnMapping.id";
    private static final String PHYSICAL = "delta.columnMapping.physicalName";
    private static final String MAX_ID = "delta.columnMapping.maxColumnId";

    @TempDir
    Path warehouse;

    private Path table;
    private Connector connector;
    private ConnectorMetadata ddl;
    private DeltaLakeFileIO fileIO;
    private Engine engine;

    @BeforeEach
    void openCatalog() throws Exception {
        table = Files.createDirectories(warehouse.resolve("db")).resolve("table");
        connector = new DeltaLakeConnectorProvider().create(Map.of("warehouse", warehouse.toString()),
                new RecordingConnectorContext());
        ddl = connector.getMetadata(null);
        fileIO = new DeltaLakeFileIO(new Configuration(), new RecordingConnectorContext());
        engine = DefaultEngine.create(fileIO);
    }

    @AfterEach
    void closeCatalog() throws Exception {
        ddl.close();
        connector.close();
        fileIO.close();
    }

    private ConnectorTableHandle create(Map<String, String> properties, boolean partitioned) {
        ConnectorCreateTableRequest.Builder request = ConnectorCreateTableRequest.builder()
                .dbName("db").tableName("table").columns(List.of(column("Key"), column("Part")))
                .properties(properties);
        if (partitioned) {
            request.partitionSpec(new ConnectorPartitionSpec(ConnectorPartitionSpec.Style.IDENTITY,
                    List.of(new ConnectorPartitionField("Part", "identity", List.of()))));
        }
        ddl.createTable(null, request.build());
        return ddl.getTableHandle(null, "db", "table").orElseThrow();
    }

    private Snapshot latest() {
        return TableManager.loadSnapshot(table.toString()).build(engine);
    }

    private static ConnectorColumn column(String name) {
        return new ConnectorColumn(name, INT, "comment " + name, true, null);
    }

    @Test
    void addsNullableColumnsInOrderAndReplaysOldDataAsNull() throws Exception {
        ConnectorTableHandle handle = create(Map.of(), false);
        appendPhysicalRow(latest(), 7, 11);

        ddl.addColumn(null, handle, column("Tail"), null);
        ddl.addColumn(null, handle, column("Head"), ConnectorColumnPosition.FIRST);
        ddl.addColumn(null, handle, column("Middle"), ConnectorColumnPosition.after("kEy"));
        ddl.addColumns(null, handle, List.of(column("Batch1"), column("Batch2")));
        Snapshot after = latest();
        Assertions.assertEquals(List.of("Head", "Key", "Middle", "Part", "Tail", "Batch1", "Batch2"),
                after.getSchema().fieldNames());

        assertSingleDataRow(after, null, 7, null, 11, null, null, null);
    }

    private void appendPhysicalRow(Snapshot snapshot, int... row) throws Exception {
        Row state = snapshot.getScanBuilder().build().getScanState(engine);
        StructType physical = ScanStateRow.getPhysicalDataReadSchema(state);
        ColumnVector[] values = new ColumnVector[row.length];
        for (int i = 0; i < row.length; i++) {
            values[i] = VectorUtils.buildColumnVector(List.of(row[i]), IntegerType.INTEGER);
        }
        var batch = new FilteredColumnarBatch(new DefaultColumnarBatch(1, physical, values), Optional.empty());
        Path file = table.resolve("old.parquet");
        engine.getParquetHandler().writeParquetFileAtomically(file.toUri().toString(),
                Utils.singletonCloseableIterator(batch));
        Path commit = table.resolve(String.format("_delta_log/%020d.json", snapshot.getVersion() + 1));
        Files.writeString(commit, new ObjectMapper().writeValueAsString(Map.of("add", Map.of(
                "path", "old.parquet", "partitionValues", Map.of(), "size", Files.size(file),
                "modificationTime", Files.getLastModifiedTime(file).toMillis(), "dataChange", true))) + "\n");
    }

    private void assertSingleDataRow(Snapshot snapshot, Integer... expected) throws Exception {
        Scan scan = snapshot.getScanBuilder().build();
        Row state = scan.getScanState(engine);
        StructType readSchema = ScanStateRow.getPhysicalDataReadSchema(state);
        try (CloseableIterator<Row> scanFiles = Utils.intoRows(scan.getScanFiles(engine))) {
            Row scanFile = scanFiles.next();
            FileStatus oldFile = DeltaKernelCompat.fileStatus(scanFile);
            CloseableIterator<ColumnarBatch> physical = engine.getParquetHandler()
                    .readParquetFiles(Utils.singletonCloseableIterator(oldFile), readSchema, Optional.empty())
                    .map(FileReadResult::getData);
            try (CloseableIterator<Row> rows = Utils.intoRows(Scan.transformPhysicalData(
                    engine, state, scanFile, physical))) {
                Row row = rows.next();
                Assertions.assertEquals(expected.length, row.getSchema().length());
                for (int i = 0; i < expected.length; i++) {
                    if (expected[i] == null) {
                        Assertions.assertTrue(row.isNullAt(i), row.getSchema().at(i).getName());
                    } else {
                        Assertions.assertEquals(expected[i], row.getInt(i));
                    }
                }
                Assertions.assertFalse(rows.hasNext());
            }
            Assertions.assertFalse(scanFiles.hasNext());
        }
    }

    @Test
    void rejectsInvalidAddsWithoutPublishingAnyColumns() {
        ConnectorTableHandle handle = create(Map.of(), false);
        for (ConnectorColumn rejected : List.of(new ConnectorColumn("n", INT, "", false, null),
                new ConnectorColumn("d", INT, "", true, "0"), column("s").withDefaultValueSql("now()"),
                new ConnectorColumn("a", INT, "", true, null, false, true),
                new ConnectorColumn("g", INT, "", true, null, false, false, true), column("kEy"))) {
            Assertions.assertThrows(DorisConnectorException.class, () -> ddl.addColumn(null, handle, rejected, null));
        }
        for (String bad : List.of("has space", "has,comma", "has;semi", "has{brace", "has}brace",
                "has(paren", "has)paren", "has\nnewline", "has\ttab", "has=equal")) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> ddl.addColumn(null, handle, column(bad), null), bad);
        }
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.addColumn(null, handle, column("z"),
                ConnectorColumnPosition.after("missing")));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ddl.addColumns(null, handle, List.of(column("z"), column("Z"))));
        Assertions.assertEquals(0, latest().getVersion());
    }

    @Test
    void changesUnmappedCommentsAndUpgradesToNameMapping() {
        ConnectorTableHandle handle = create(Map.of(), false);
        ddl.modifyColumnComment(null, handle, ConnectorColumnPath.of("keY"), "new comment");
        Assertions.assertEquals("new comment", latest().getSchema().get("Key").getMetadata().getString("comment"));
        ddl.modifyColumnComment(null, handle, ConnectorColumnPath.of("KEY"), "");
        Assertions.assertFalse(latest().getSchema().get("Key").getMetadata().contains("comment"));
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> ddl.renameColumn(null, handle, "key", "renamed"));
        Assertions.assertTrue(error.getMessage().contains(MODE), error.getMessage());

        ddl.setTableProperties(null, handle, Map.of(MODE, "name"));
        Snapshot upgraded = latest();
        Assertions.assertEquals("name", upgraded.getTableProperties().get(MODE));
        for (StructField field : upgraded.getSchema().fields()) {
            Assertions.assertTrue(field.getMetadata().getLong(ID) > 0);
            // Upgrading a populated schema must preserve the physical names of already-written files.
            Assertions.assertEquals(field.getName(), field.getMetadata().getString(PHYSICAL));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"name", "id"})
    void mappedSchemaChangesPreservePhysicalIdentity(String mode) {
        ConnectorTableHandle handle = create(Map.of(MODE, mode), true);
        Snapshot before = latest();
        FieldMetadata old = before.getSchema().get("Key").getMetadata();
        long lastId = Long.parseLong(before.getTableProperties().get(MAX_ID));
        ddl.addColumns(null, handle, List.of(column("First"), column("Second")));
        Snapshot added = latest();
        FieldMetadata first = added.getSchema().get("First").getMetadata();
        FieldMetadata second = added.getSchema().get("Second").getMetadata();
        Assertions.assertTrue(first.getLong(ID) > lastId);
        Assertions.assertTrue(second.getLong(ID) > first.getLong(ID));
        Assertions.assertNotEquals(first.getString(PHYSICAL), second.getString(PHYSICAL));
        Assertions.assertFalse(first.getString(PHYSICAL).isEmpty());
        Assertions.assertFalse(second.getString(PHYSICAL).isEmpty());

        ddl.renameColumn(null, handle, "kEy", "Renamed");
        Assertions.assertEquals(old, latest().getSchema().get("Renamed").getMetadata());
        ddl.modifyColumnComment(null, handle, ConnectorColumnPath.of("renamed"), "updated");
        FieldMetadata expected = FieldMetadata.builder().fromMetadata(old).putString("comment", "updated").build();
        Assertions.assertEquals(expected, latest().getSchema().get("Renamed").getMetadata());
        ddl.modifyColumnComment(null, handle, ConnectorColumnPath.of("renamed"), null);
        Assertions.assertEquals(FieldMetadata.builder().fromMetadata(old).remove("comment").build(),
                latest().getSchema().get("Renamed").getMetadata());
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.renameColumn(null, handle, "FIRST", "second"));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.renameColumn(null, handle, "unknown", "x"));
        DorisConnectorException partition = Assertions.assertThrows(DorisConnectorException.class,
                () -> ddl.renameColumn(null, handle, "part", "other"));
        Assertions.assertTrue(partition.getMessage().contains("partition"), partition.getMessage());
        Assertions.assertEquals(List.of("Part"), latest().getPartitionColumnNames());
    }

    @ParameterizedTest
    @ValueSource(strings = {"name", "id"})
    void readdingARenamedColumnGetsItsOwnPhysicalColumn(String mode) throws Exception {
        ConnectorTableHandle handle = create(Map.of(MODE, mode), false);
        ddl.addColumn(null, handle, column("amount"), null);
        appendPhysicalRow(latest(), 7, 11, 23);
        ddl.renameColumn(null, handle, "amount", "old_amount");
        ddl.addColumn(null, handle, column("amount"), null);
        Snapshot after = latest();
        FieldMetadata old = after.getSchema().get("old_amount").getMetadata();
        FieldMetadata added = after.getSchema().get("amount").getMetadata();
        Assertions.assertNotEquals(old.getString(PHYSICAL), added.getString(PHYSICAL));
        Assertions.assertTrue(added.getLong(ID) > old.getLong(ID));
        assertSingleDataRow(after, 7, 11, 23, null);
    }

    @Test
    void addingAnExternallyDroppedColumnCannotExposeItsHistoricalParquetValues() throws Exception {
        ConnectorTableHandle handle = create(Map.of(), false);
        appendPhysicalRow(latest(), 7, 11);
        ddl.setTableProperties(null, handle, Map.of(MODE, "name"));
        Snapshot mapped = latest();
        Assertions.assertEquals("Part", mapped.getSchema().get("Part").getMetadata().getString(PHYSICAL));
        // An external Delta writer drops Part. Its physical field still exists in the active data file.
        mapped.buildUpdateTableTransaction("external", Operation.MANUAL_UPDATE)
                .withUpdatedSchema(new StructType().add(mapped.getSchema().get("Key")))
                .build(engine).commit(engine, CloseableIterable.emptyIterable());
        ddl.addColumn(null, handle, column("Part"), null);
        Snapshot after = latest();
        Assertions.assertNotEquals("Part", after.getSchema().get("Part").getMetadata().getString(PHYSICAL));
        assertSingleDataRow(after, 7, null);
    }

    @Test
    void rejectsUnsafePropertyChangesWithoutCommitting() {
        ConnectorTableHandle handle = create(Map.of(), false);
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.setTableProperties(null, handle, null));
        for (Map<String, String> rejected : List.of(Map.<String, String>of(), Map.of(MAX_ID, "999"),
                Map.of("delta.inCommitTimestampEnablementVersion", "12"),
                Map.of("delta.inCommitTimestampEnablementTimestamp", "1000"),
                Map.of("delta.clusteringColumns", "unknown"), Map.of("delta.constraints.positive", "Key > 0"),
                Map.of("delta.feature.checkConstraints", "supported"),
                Map.of("delta.feature.allowColumnDefaults", "invalid"),
                Map.of("delta.feature.geospatial", "supported"),
                Map.of("delta.feature.futureFeature", "supported"), Collections.<String, String>singletonMap(null, "x"),
                Collections.<String, String>singletonMap("x", null))) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> ddl.setTableProperties(null, handle, rejected), rejected::toString);
        }
        Map<String, String> duplicateKeys = Map.of("delta.appendOnly", "true", "delta.appendonly", "false");
        DorisConnectorException duplicate = Assertions.assertThrows(DorisConnectorException.class,
                () -> ddl.setTableProperties(null, handle, duplicateKeys));
        Assertions.assertTrue(duplicate.getMessage().contains("Duplicate Delta Lake table property"));
        Assertions.assertEquals(0, latest().getVersion());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3, 4})
    void retriesVersionConflictsAgainstTheLatestSchema(int winners) {
        ConnectorTableHandle handle = create(Map.of(), false);
        AtomicInteger attempts = new AtomicInteger();
        String tableId = ((DeltaLakeTableHandle) handle).getTableId();
        Executable losingWriter = () -> DeltaKernelCompat.updateSchema(engine, table.toString(), tableId, snapshot -> {
            int attempt = attempts.incrementAndGet();
            if (attempt <= winners) {
                // Commit after this writer has read the snapshot, before it attempts the same next version.
                ddl.addColumn(null, handle, column("winner" + attempt), null);
            }
            return snapshot.getSchema().add("retried", IntegerType.INTEGER, true);
        });
        List<String> expected = new ArrayList<>(List.of("Key", "Part"));
        for (int i = 1; i <= winners; i++) {
            expected.add("winner" + i);
        }
        if (winners <= 3) {
            Assertions.assertDoesNotThrow(losingWriter);
            expected.add("retried");
        } else {
            Assertions.assertThrows(DorisConnectorException.class, losingWriter);
        }
        Assertions.assertEquals(Math.min(winners + 1, 4), attempts.get());
        Assertions.assertEquals(expected, latest().getSchema().fieldNames());
    }

    @Test
    void refreshesCachedSchemaAfterStoragePublishesAlterAndLosesTheResponse() throws Exception {
        create(Map.of(), false);
        Map<String, String> raw = Map.of("warehouse", warehouse.toString(),
                "meta.cache.deltalake.latest.ttl-second", "-1");
        DeltaLakeCatalogProperties properties = DeltaLakeCatalogProperties.of(raw);
        AtomicInteger writes = new AtomicInteger();
        try (CatalogMetaCache cache = CatalogMetaCache.unmanaged();
                DeltaLakeRuntime runtime = new DeltaLakeRuntime(properties, new RecordingConnectorContext(),
                        io -> new DefaultEngine(io) {
                            @Override
                            public JsonHandler getJsonHandler() {
                                return new DefaultJsonHandler(io) {
                                    @Override
                                    public void writeJsonFileAtomically(String path, CloseableIterator<Row> rows,
                                            boolean overwrite) throws IOException {
                                        super.writeJsonFileAtomically(path, rows, overwrite);
                                        if (path.endsWith(".json")) {
                                            writes.incrementAndGet();
                                            throw new IOException("Lost storage response after publishing commit");
                                        }
                                    }
                                };
                            }
                        })) {
            ConnectorMetadata metadata = new DeltaLakeConnectorMetadata(runtime, properties,
                    new DeltaLakeSnapshotCache(cache, raw), new DeltaLakeStatisticsCache(cache, raw),
                    new DeltaLakePartitionFreshness(cache, raw), cache);
            TestingConnectorSession writer = new TestingConnectorSession("alter");
            DeltaLakeTableHandle original = (DeltaLakeTableHandle) metadata
                    .getTableHandle(writer, "db", "table").orElseThrow();
            Assertions.assertEquals(0, original.getVersion());
            Assertions.assertDoesNotThrow(() -> metadata.addColumn(writer, original, column("published"), null));
            Assertions.assertEquals(1, writes.get());
            Assertions.assertEquals(1, latest().getVersion());

            TestingConnectorSession reader = new TestingConnectorSession("next-statement");
            DeltaLakeTableHandle visible = (DeltaLakeTableHandle) metadata
                    .getTableHandle(reader, "db", "table").orElseThrow();
            Assertions.assertEquals(1, visible.getVersion());
            Assertions.assertTrue(metadata.getColumnHandles(reader, visible).containsKey("published"));
            Assertions.assertSame(original, metadata.getTableHandle(writer, "db", "table").orElseThrow());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"name", "id"})
    void dropReaddAndReorderDoNotExposeOldData(String mode) throws Exception {
        ConnectorTableHandle handle = create(Map.of(MODE, mode), false);
        appendPhysicalRow(latest(), 7, 11);
        Snapshot before = latest();
        FieldMetadata old = before.getSchema().get("Part").getMetadata();
        ddl.dropColumn(null, handle, "part");
        Assertions.assertEquals(before.getTableProperties().get(MAX_ID), latest().getTableProperties().get(MAX_ID));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.dropColumn(null, handle, "key"));
        ddl.addColumn(null, handle, column("Part"), null);
        ddl.reorderColumns(null, handle, List.of("part", "KEY"));
        Snapshot after = latest();
        FieldMetadata replacement = after.getSchema().get("Part").getMetadata();
        Assertions.assertTrue(replacement.getLong(ID) > old.getLong(ID));
        Assertions.assertNotEquals(old.getString(PHYSICAL), replacement.getString(PHYSICAL));
        int replacementId = Math.toIntExact(replacement.getLong(ID));
        Assertions.assertEquals(replacementId, DeltaLakeSchemaBuilder.columns(after, true, true).get(0).getUniqueId());
        Assertions.assertEquals(replacementId, DeltaLakeSchemaBuilder.writeColumns(after).get(0).getUniqueId());
        assertSingleDataRow(after, null, 7);
        assertSingleDataRow(before, 7, 11);
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name", "id"})
    void modifiesOnlySpecifiedAttributesAndPreservesWideningHistory(String mode) {
        ddl.createTable(null, ConnectorCreateTableRequest.builder().dbName("db").tableName("table")
                .columns(List.of(column("first"), new ConnectorColumn("x", INT, "original", false, null)))
                .properties(Map.of(MODE, mode, "delta.enableTypeWidening", "true")).build());
        ConnectorTableHandle handle = ddl.getTableHandle(null, "db", "table").orElseThrow();
        StructField before = latest().getSchema().get("x");
        ConnectorColumn wide = new ConnectorColumn("X", ConnectorType.of("BIGINT"), "", true, null);
        ddl.modifyColumn(null, handle, wide, ConnectorColumnPosition.FIRST);
        StructField first = latest().getSchema().at(0);
        Assertions.assertEquals("x", first.getName());
        Assertions.assertFalse(first.isNullable());
        Assertions.assertEquals("original", first.getMetadata().getString("comment"));
        Assertions.assertEquals(LongType.LONG, first.getDataType());
        Assertions.assertEquals(before.getMetadata().getString(PHYSICAL), first.getMetadata().getString(PHYSICAL));
        ConnectorColumn decimal = new ConnectorColumn("x", ConnectorType.of("DECIMALV3", 23, 3),
                "changed", true, null).withSpecified(true, true);
        ddl.modifyColumn(null, handle, decimal, ConnectorColumnPosition.after("FIRST"));
        StructField last = latest().getSchema().at(1);
        Assertions.assertTrue(last.isNullable());
        Assertions.assertEquals("changed", last.getMetadata().getString("comment"));
        Assertions.assertEquals(List.of(new TypeChange(IntegerType.INTEGER, LongType.LONG),
                new TypeChange(LongType.LONG, new DecimalType(23, 3))), last.getTypeChanges());
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.modifyColumn(null, handle, wide, null));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.modifyColumn(null, handle,
                new ConnectorColumn("x", decimal.getType(), "", false, null).withSpecified(true, false), null));
        Assertions.assertEquals(2, latest().getVersion());
    }

    @Test
    void rejectsDisabledWideningInvalidDecimalAndPartitionRemoval() {
        ConnectorTableHandle handle = create(Map.of(MODE, "name"), true);
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.dropColumn(null, handle, "Part"));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.modifyColumn(null, handle,
                new ConnectorColumn("key", ConnectorType.of("BIGINT"), "", true, null), null));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.setTableProperties(null, handle,
                Map.of(DeltaLakeDdl.CLUSTERING_COLUMNS, "Key")));
        ddl.setTableProperties(null, handle, Map.of("delta.enableTypeWidening", "true"));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.modifyColumn(null, handle,
                new ConnectorColumn("key", ConnectorType.of("DECIMALV3", 10, 1), "", true, null), null));
        Assertions.assertEquals(1, latest().getVersion());
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name", "id"})
    void evolvesNestedStructThroughMapAndArrayWithoutReplacingSiblings(String mode) {
        ConnectorTableHandle handle = create(Map.of(MODE, mode, "delta.enableTypeWidening", "true"), false);
        ConnectorType nested = ConnectorType.mapOf(INT, ConnectorType.arrayOf(
                ConnectorType.structOf(Collections.singletonList("A.B"), List.of(INT)), false), false);
        ddl.addColumn(null, handle, new ConnectorColumn("outer", nested, "map", true, null), null);
        StructField before = nestedStruct().at(0);
        ConnectorColumnPath added = nestedPath("extra");
        ddl.addNestedColumn(null, handle, added, column("extra"), ConnectorColumnPosition.FIRST);
        Assertions.assertEquals(before, nestedStruct().at(1));
        ddl.modifyColumnComment(null, handle, nestedPath("a.b"), "note");
        ddl.modifyNestedColumn(null, handle, nestedPath("a.b"),
                new ConnectorColumn("a.b", ConnectorType.of("BIGINT"), "", true, null),
                ConnectorColumnPosition.FIRST);
        StructField after = nestedStruct().at(0);
        Assertions.assertEquals(before.getMetadata().getLong(ID), after.getMetadata().getLong(ID));
        Assertions.assertEquals("note", after.getMetadata().getString("comment"));
        Assertions.assertEquals(List.of(new TypeChange(IntegerType.INTEGER, LongType.LONG)), after.getTypeChanges());
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ddl.addNestedColumn(null, handle, added, column("EXTRA"), null));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.modifyColumnComment(null, handle,
                ConnectorColumnPath.of(List.of("outer", "element", "extra")), "bad"));
        if ("none".equals(mode)) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> ddl.renameNestedColumn(null, handle, added, "renamed"));
            Assertions.assertThrows(DorisConnectorException.class, () -> ddl.dropNestedColumn(null, handle, added));
        } else {
            StructField extra = nestedStruct().at(1);
            ddl.renameNestedColumn(null, handle, added, "renamed");
            Assertions.assertEquals(extra.getMetadata(), nestedStruct().get("renamed").getMetadata());
            ddl.dropNestedColumn(null, handle, nestedPath("renamed"));
            Assertions.assertEquals(List.of(after), nestedStruct().fields());
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> ddl.dropNestedColumn(null, handle, nestedPath("A.B")));
        }
    }

    private static ConnectorColumnPath nestedPath(String leaf) {
        return ConnectorColumnPath.of(List.of("OUTER", "Value", "element", leaf));
    }

    private StructType nestedStruct() {
        MapType map = (MapType) latest().getSchema().get("outer").getDataType();
        ArrayType array = (ArrayType) map.getValueType();
        Assertions.assertFalse(map.isValueContainsNull());
        Assertions.assertFalse(array.containsNull());
        return (StructType) array.getElementType();
    }

    @Test
    void cannotRebaseAnEditOntoAReplacementWithTheSameName() {
        ConnectorTableHandle handle = create(Map.of(MODE, "name"), false);
        Snapshot before = latest();
        var target = DeltaKernelCompat.AlterTarget.filesystem(engine, table.toString(),
                DeltaKernelCompat.tableId(before));
        AtomicInteger attempts = new AtomicInteger();
        var error = Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaKernelCompat.editExistingSchema(target, snapshot -> {
                    if (attempts.incrementAndGet() == 1) {
                        ddl.dropColumn(null, handle, "Part");
                        ddl.addColumn(null, handle, column("Part"), null);
                    }
                    return new StructType().add(snapshot.getSchema().get("Key"));
                }));
        Assertions.assertTrue(error.getMessage().contains("schema changed"), error.getMessage());
        Assertions.assertEquals(1, attempts.get());
        Assertions.assertEquals(2, latest().getVersion());
        Assertions.assertNotEquals(before.getSchema().get("Part").getMetadata().getLong(ID),
                latest().getSchema().get("Part").getMetadata().getLong(ID));
    }

    @Test
    void schemaChangesPreserveStatisticsOnAnExistingClusteringKey() {
        String limit = "delta.dataSkippingNumIndexedCols";
        ConnectorTableHandle handle = create(Map.of(DeltaLakeDdl.CLUSTERING_COLUMNS, "Key", limit, "1"), false);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ddl.setTableProperties(null, handle, Map.of("delta.dataSkippingStatsColumns", "Part")));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ddl.reorderColumns(null, handle, List.of("Part", "Key")));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.setTableProperties(null, handle,
                Map.of(DeltaLakeDdl.CLUSTERING_COLUMNS, "Part")));
        Assertions.assertEquals(0, latest().getVersion());
        ddl.setTableProperties(null, handle, Map.of(limit, "2"));
        ddl.reorderColumns(null, handle, List.of("Part", "Key"));
        Assertions.assertEquals(2, latest().getVersion());
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name", "id"})
    void publishesDefaultsWithTheSchemaAndPreservesHistoricalNulls(String mode) throws Exception {
        ddl.createTable(null, ConnectorCreateTableRequest.builder().dbName("db").tableName("table")
                .columns(List.of(column("id"), new ConnectorColumn("value", INT, "old", true, "23")))
                .properties(Map.of(MODE, mode)).build());
        ConnectorTableHandle handle = ddl.getTableHandle(null, "db", "table").orElseThrow();
        Snapshot created = latest();
        Assertions.assertEquals(0, created.getVersion());
        Assertions.assertEquals(7, created.getProtocol().getMinWriterVersion());
        Assertions.assertTrue(created.getProtocol().getWriterFeatures().contains("allowColumnDefaults"));
        Assertions.assertFalse(created.getTableProperties().containsKey("delta.feature.allowColumnDefaults"));
        Assertions.assertEquals("23", created.getSchema().get("value").getMetadata().getString("CURRENT_DEFAULT"));
        appendPhysicalRow(created, 1, 13);
        ddl.addColumn(null, handle, column("n"), null);
        ddl.modifyColumn(null, handle, new ConnectorColumn("n", INT, "", true, "42"), null);
        ddl.modifyColumnComment(null, handle, ConnectorColumnPath.of("n"), "comment");
        Snapshot after = latest();
        Assertions.assertEquals("42", DeltaLakeSchemaBuilder.writeColumns(after).get(2).getDefaultValueSql());
        Assertions.assertEquals("23", DeltaLakeSchemaBuilder.writeColumns(after).get(1).getDefaultValueSql());
        assertSingleDataRow(after, 1, 13, null);
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.addColumn(null, handle,
                new ConnectorColumn("bad", INT, "", true, "2"), null));
        Assertions.assertEquals(4, latest().getVersion());
        ddl.modifyColumn(null, handle, column("n").withDefaultValueSql("NULL"), null);
        Assertions.assertFalse(latest().getSchema().get("n").getMetadata().contains("CURRENT_DEFAULT"));
        Assertions.assertTrue(latest().getProtocol().getWriterFeatures().contains("allowColumnDefaults"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name"})
    void firstDefaultUpgradesTheExistingTableInOneCommit(String mode) {
        ConnectorTableHandle handle = create(Map.of(MODE, mode), false);
        Snapshot original = latest();
        ddl.modifyColumn(null, handle, new ConnectorColumn("Key", INT, "", true, "7"), null);
        Snapshot updated = latest();
        Assertions.assertEquals(1, updated.getVersion());
        Assertions.assertTrue(original.getProtocol().canUpgradeTo(updated.getProtocol()));
        Assertions.assertEquals("7", updated.getSchema().get("Key").getMetadata().getString("CURRENT_DEFAULT"));
        Assertions.assertEquals(original.getSchema().get("Key").getMetadata().getLong(ID),
                updated.getSchema().get("Key").getMetadata().getLong(ID));
    }

    @Test
    void generatedColumnsAndPhysicalIdsArePublishedTogether() {
        ddl.createTable(null, ConnectorCreateTableRequest.builder().dbName("db").tableName("table")
                .columns(List.of(column("id"), column("derived"))).properties(Map.of(MODE, "name"))
                .generatedColumns(Map.of("derived", "id + 1")).build());
        Snapshot snapshot = latest();
        Assertions.assertEquals(0, snapshot.getVersion());
        StructField field = snapshot.getSchema().get("derived");
        Assertions.assertTrue(field.getMetadata().getLong(ID) > 0);
        Assertions.assertEquals("id + 1", field.getMetadata().getString("delta.generationExpression"));
        Assertions.assertTrue(snapshot.getProtocol().getMinWriterVersion() >= 4);
        Assertions.assertTrue(DeltaLakeWriteRules.required(snapshot));
    }

    private ConnectorTableHandle generatedTable(String mode) {
        ddl.createTable(null, ConnectorCreateTableRequest.builder().dbName("db").tableName("table")
                .columns(List.of(column("id"), column("derived"), column("spare")))
                .properties(Map.of(MODE, mode)).generatedColumns(Map.of("derived", "ID + 1")).build());
        return ddl.getTableHandle(null, "db", "table").orElseThrow();
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name", "id"})
    void generatedTablesKeepExpressionsAcrossIndependentChanges(String mode) {
        var handle = generatedTable(mode);
        var initial = latest();
        String key = DeltaLakeWriteRules.GENERATION;
        var derived = initial.getSchema().get("derived");
        ddl.addColumn(null, handle, column("n"), null);
        ddl.modifyColumnComment(null, handle, ConnectorColumnPath.of("id"), "input");
        ddl.modifyColumnComment(null, handle, ConnectorColumnPath.of("derived"), "output");
        ddl.reorderColumns(null, handle, List.of("n", "spare", "derived", "id"));
        ddl.modifyColumn(null, handle, new ConnectorColumn("n", INT, "", true, "42"), null);
        ddl.setTableProperties(null, handle, Map.of("delta.enableTypeWidening", "true"));
        if (!"none".equals(mode)) {
            ddl.renameColumn(null, handle, "spare", "renamed");
            ddl.dropColumn(null, handle, "renamed");
            for (String name : List.of("id", "derived")) {
                Assertions.assertThrows(DorisConnectorException.class, () -> ddl.dropColumn(null, handle, name));
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> ddl.renameColumn(null, handle, name, "newName"));
            }
        }
        for (String name : List.of("id", "derived")) {
            var wide = new ConnectorColumn(name, ConnectorType.of("BIGINT"), "", true, null);
            Assertions.assertThrows(DorisConnectorException.class, () -> ddl.modifyColumn(null, handle, wide, null));
        }
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.modifyColumn(null, handle,
                new ConnectorColumn("derived", INT, "", true, "7"), null));
        Snapshot after = latest();
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ddl.modifyColumn(null, handle, column("derived").withDefaultValueSql("NULL"), null));
        Assertions.assertEquals("none".equals(mode) ? 6 : 8, latest().getVersion());
        Assertions.assertEquals("42", after.getSchema().get("n").getMetadata().getString("CURRENT_DEFAULT"));
        var metadata = after.getSchema().get("derived").getMetadata();
        Assertions.assertEquals(derived.getMetadata().getLong(ID), metadata.getLong(ID));
        Assertions.assertEquals(derived.getMetadata().getString(key), metadata.getString(key));
        Assertions.assertEquals("output", metadata.getString("comment"));
        Assertions.assertTrue(initial.getProtocol().canUpgradeTo(after.getProtocol()));
        Assertions.assertTrue(after.getProtocol().getWriterFeatures().contains("generatedColumns"));
    }

    @Test
    void generatedPropertiesUseKernelMappingAndProtocolAndRollbackInvalidChanges() {
        var handle = generatedTable("none");
        Snapshot before = latest();
        ddl.setTableProperties(null, handle, Map.of(MODE, "name"));
        var mapped = latest();
        for (StructField field : mapped.getSchema().fields()) {
            Assertions.assertTrue(field.getMetadata().getLong(ID) > 0);
            Assertions.assertEquals(field.getName(), field.getMetadata().getString(PHYSICAL));
        }
        ddl.setTableProperties(null, handle, Map.of("delta.enableTypeWidening", "true"));
        var upgraded = latest();
        Assertions.assertEquals(2, upgraded.getVersion());
        Assertions.assertTrue(before.getProtocol().canUpgradeTo(upgraded.getProtocol()));
        Assertions.assertTrue(upgraded.getProtocol().getWriterFeatures().contains("generatedColumns"));
        Assertions.assertTrue(upgraded.getProtocol().getWriterFeatures().contains("typeWidening"));
        Assertions.assertEquals(mapped.getSchema(), upgraded.getSchema());
        Assertions.assertEquals("ID + 1", upgraded.getSchema().get("derived").getMetadata()
                .getString(DeltaLakeWriteRules.GENERATION));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.setTableProperties(null, handle,
                Map.of("delta.checkpointInterval", "invalid")));
        Assertions.assertEquals(upgraded.getVersion(), latest().getVersion());
        Assertions.assertEquals(upgraded.getMetadata().getConfiguration(), latest().getMetadata().getConfiguration());
    }

    private void remoteCheck(Snapshot current, StructType schema, String key, String sql) throws IOException {
        Map<String, String> properties = new java.util.HashMap<>(current.getTableProperties());
        properties.put(key, sql);
        var protocol = current.getProtocol();
        var writers = new java.util.TreeSet<String>();
        protocol.getImplicitlyAndExplicitlySupportedFeatures().forEach(f -> writers.add(f.featureName()));
        writers.add("checkConstraints");
        writers.add("invariants");
        Map<String, Object> updated = new java.util.HashMap<>(Map.of("minReaderVersion",
                protocol.getMinReaderVersion(), "minWriterVersion", 7, "writerFeatures", writers));
        if (protocol.getMinReaderVersion() == 3) {
            updated.put("readerFeatures", protocol.getReaderFeatures());
        }
        Path commit = DeltaLakeTestTables.commit(table, current.getVersion() + 1, DeltaKernelCompat.tableId(current),
                schema, List.of(), updated, properties, null, null);
        // The commit receipt can identify a competing metadata writer only by its transaction ID.
        String info = new ObjectMapper().writeValueAsString(Map.of("commitInfo",
                Map.of("txnId", java.util.UUID.randomUUID().toString(), "operation", "ADD CONSTRAINT")));
        Files.writeString(commit, info + "\n" + Files.readString(commit));
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "name", "id"})
    void preservesAllRulesOnIndependentEditsAndProtectsTheirLogicalDependencies(String mode) throws Exception {
        ddl.createTable(null, ConnectorCreateTableRequest.builder().dbName("db").tableName("table")
                .columns(List.of(new ConnectorColumn("x", INT, "", true, "7"), column("g"), column("owner"),
                        column("other"), column("checked")))
                .properties(Map.of(MODE, mode)).generatedColumns(Map.of("g", "x + 1")).build());
        var initial = latest();
        String invariant = "{ \"expression\" : { \"expression\" : \"other > 0\" } }";
        StructType schema = new StructType(initial.getSchema().fields().stream().map(field ->
                List.of("g", "owner").contains(field.getName()) ? field.withNewMetadata(FieldMetadata.builder()
                        .fromMetadata(field.getMetadata()).putString("delta.invariants", invariant).build()) : field)
                .toList());
        String key = "Delta.Constraints.MixedCase";
        String sql = "G > 0 AND checked > 0";
        remoteCheck(initial, schema, key, sql);
        var handle = ddl.getTableHandle(null, "db", "table").orElseThrow();
        ddl.addColumn(null, handle, column("spare"), null);
        ddl.modifyColumnComment(null, handle, ConnectorColumnPath.of("owner"), "documented");
        if ("none".equals(mode)) {
            ddl.setTableProperties(null, handle, Map.of(MODE, "name"));
        }
        var mapped = latest();
        ddl.setTableProperties(null, handle, Map.of("delta.enableTypeWidening", "true"));
        ddl.modifyColumn(null, handle, new ConnectorColumn("spare", ConnectorType.of("BIGINT"), "", true, null), null);
        var widened = latest();
        ddl.setTableProperties(null, handle, Map.of("delta.checkpointInterval", "5"));
        ddl.setTableProperties(null, handle, Map.of("delta.checkpointInterval", "5"));
        var after = latest();
        Assertions.assertEquals(widened.getSchema(), after.getSchema());
        Assertions.assertFalse(after.getSchema().get("spare").getTypeChanges().isEmpty());
        Assertions.assertTrue(initial.getProtocol().canUpgradeTo(after.getProtocol()));
        Assertions.assertTrue(after.getProtocol().getWriterFeatures().containsAll(
                List.of("checkConstraints", "invariants", "generatedColumns", "allowColumnDefaults", "typeWidening")));
        Assertions.assertEquals("7", after.getSchema().get("x").getMetadata().getString("CURRENT_DEFAULT"));
        Assertions.assertEquals("x + 1", after.getSchema().get("g").getMetadata()
                .getString(DeltaLakeWriteRules.GENERATION));
        for (String name : List.of("g", "owner")) {
            var attrs = after.getSchema().get(name).getMetadata();
            Assertions.assertEquals(invariant, attrs.getString("delta.invariants"));
            Assertions.assertEquals(mapped.getSchema().get(name).getMetadata().getLong(ID), attrs.getLong(ID));
            Assertions.assertEquals(mapped.getSchema().get(name).getMetadata().getString(PHYSICAL),
                    attrs.getString(PHYSICAL));
        }
        for (String name : List.of("owner", "other", "checked", "g", "x")) {
            Assertions.assertThrows(DorisConnectorException.class, () -> ddl.dropColumn(null, handle, name));
            Assertions.assertThrows(DorisConnectorException.class, () -> ddl.renameColumn(null, handle, name, "z"));
            var wide = new ConnectorColumn(name, ConnectorType.of("BIGINT"), "", true, null);
            Assertions.assertThrows(DorisConnectorException.class, () -> ddl.modifyColumn(null, handle, wide, null));
        }
        Assertions.assertThrows(DorisConnectorException.class, () ->
                ddl.setTableProperties(null, handle, Map.of("delta.checkpointInterval", "bad")));
        Assertions.assertEquals(after.getVersion(), latest().getVersion());
        ddl.renameColumn(null, handle, "spare", "unused");
        ddl.dropColumn(null, handle, "unused");
        Assertions.assertEquals(Map.of(key, sql), DeltaLakeWriteRules.checks(latest().getTableProperties()));
    }

    @Test
    void editingUnrelatedStructChildrenKeepsTheTopLevelInvariant() throws Exception {
        var parent = ConnectorType.structOf(Collections.singletonList("a"), List.of(INT));
        ddl.createTable(null, ConnectorCreateTableRequest.builder().dbName("db").tableName("table")
                .columns(List.of(column("x"), new ConnectorColumn("s", parent, "", true, null)))
                .properties(Map.of(MODE, "name")).build());
        var initial = latest();
        var owner = initial.getSchema().get("s");
        String json = "{\"expression\":{\"expression\":\"x > 0\"}}";
        var schema = new StructType().add(initial.getSchema().get("x")).add(owner.withNewMetadata(
                FieldMetadata.builder().fromMetadata(owner.getMetadata()).putString("delta.invariants", json).build()));
        remoteCheck(initial, schema, "delta.constraints.valid", "x < 100");
        var handle = ddl.getTableHandle(null, "db", "table").orElseThrow();
        var path = ConnectorColumnPath.of(List.of("s", "b"));
        ddl.addNestedColumn(null, handle, path, column("b"), null);
        ddl.renameNestedColumn(null, handle, path, "c");
        Assertions.assertEquals(json, latest().getSchema().get("s").getMetadata().getString("delta.invariants"));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.dropColumn(null, handle, "s"));
        Assertions.assertEquals(3, latest().getVersion());
    }

    @Test
    void untranslatableCheckBlocksDestructiveEditsButSurvivesMetadataOnlyChanges() throws Exception {
        var handle = create(Map.of(MODE, "name"), false);
        Snapshot initial = latest();
        remoteCheck(initial, initial.getSchema(), "delta.constraints.valid", "Key IN (1, 2)");
        ddl.addColumn(null, handle, column("spare"), null);
        ddl.modifyColumnComment(null, handle, ConnectorColumnPath.of("Key"), "updated");
        ddl.setTableProperties(null, handle, Map.of("delta.checkpointInterval", "5"));
        var before = latest();
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.dropColumn(null, handle, "spare"));
        Assertions.assertThrows(DorisConnectorException.class, () -> ddl.renameColumn(null, handle, "Part", "p"));
        var failure = Assertions.assertThrows(DorisConnectorException.class, () ->
                ddl.setTableProperties(null, handle, Map.of("DELTA.CONSTRAINTS.NEW", "Key > 0")));
        Assertions.assertTrue(failure.getMessage().contains("CHECK constraints through table properties"));
        Assertions.assertEquals(before.getVersion(), latest().getVersion());
        Assertions.assertEquals("Key IN (1, 2)", latest().getTableProperties().get("delta.constraints.valid"));
    }

    @Test
    void concurrentCheckAdditionIsSeenBeforeRetryingADrop() {
        create(Map.of(MODE, "name"), false);
        var target = DeltaKernelCompat.AlterTarget.filesystem(engine, table.toString(),
                DeltaKernelCompat.tableId(latest()));
        AtomicInteger attempts = new AtomicInteger();
        var failure = Assertions.assertThrows(DorisConnectorException.class, () ->
                DeltaKernelCompat.editExistingSchema(target, snapshot -> {
                    int attempt = attempts.incrementAndGet();
                    DeltaLakeColumnDependencies.checkChange(snapshot, ConnectorColumnPath.of("Part"));
                    if (attempt == 1) {
                        Assertions.assertDoesNotThrow(() ->
                                remoteCheck(snapshot, snapshot.getSchema(), "delta.constraints.c", "Part > 0"));
                    }
                    return new StructType().add(snapshot.getSchema().get("Key"));
                }));
        Assertions.assertTrue(failure.getMessage().contains("delta.constraints.c"), failure::getMessage);
        Assertions.assertEquals(2, attempts.get());
        Assertions.assertEquals(1L, latest().getVersion());
        Assertions.assertNotNull(latest().getSchema().get("Part"));
    }

    @Test
    void generatedDependenciesAreCheckedOnEachAttempt() {
        var handle = generatedTable("name");
        var target = DeltaKernelCompat.AlterTarget.filesystem(engine, table.toString(),
                DeltaKernelCompat.tableId(latest()));
        AtomicInteger attempts = new AtomicInteger();
        DeltaKernelCompat.editExistingSchema(target, snapshot -> {
            DeltaLakeColumnDependencies.checkChange(snapshot, ConnectorColumnPath.of("spare"));
            if (attempts.incrementAndGet() == 1) {
                ddl.setTableProperties(null, handle, Map.of("delta.checkpointInterval", "19"));
            }
            return new StructType().add(snapshot.getSchema().get("id")).add(snapshot.getSchema().get("derived"));
        });
        Assertions.assertEquals(2, attempts.get());
        Assertions.assertEquals(2, latest().getVersion());
        Assertions.assertEquals("19", latest().getTableProperties().get("delta.checkpointInterval"));
        Assertions.assertEquals(2, latest().getSchema().length());
    }

    @Test
    void rejectsInvalidPathsAndIncompleteReordersWithoutPublishing() {
        ConnectorTableHandle handle = create(Map.of(), false);
        ConnectorColumnPath nested = ConnectorColumnPath.of(List.of("s", "field"));
        for (Executable op : List.<Executable>of(() -> ddl.dropColumn(null, handle, "Key"),
                () -> ddl.modifyColumn(null, handle, column("unknown"), null),
                () -> ddl.modifyColumn(null, handle, column("key"), ConnectorColumnPosition.after("KEY")),
                () -> ddl.reorderColumns(null, handle, List.of("Part")),
                () -> ddl.reorderColumns(null, handle, List.of("Part", "part")),
                () -> ddl.reorderColumns(null, handle, List.of("Part", "Key", "missing")),
                () -> ddl.modifyColumnComment(null, handle, nested, "comment"),
                () -> ddl.addNestedColumn(null, handle, nested, column("field"), null),
                () -> ddl.dropNestedColumn(null, handle, nested),
                () -> ddl.renameNestedColumn(null, handle, nested, "other"),
                () -> ddl.modifyNestedColumn(null, handle, nested, column("field"), null))) {
            Assertions.assertThrows(DorisConnectorException.class, op);
        }
        for (Executable op : List.<Executable>of(() -> ddl.renameTable(null, handle, "other"),
                () -> ddl.truncateTable(null, handle, List.of()))) {
            DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class, op);
            Assertions.assertTrue(error.getMessage().contains("is not supported for Delta Lake yet"),
                    error.getMessage());
        }
        Assertions.assertEquals(0, latest().getVersion());
    }
}
