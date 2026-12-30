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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.MetaCacheGovernance;
import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorContext;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ForwardingConnectorContext;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.thrift.TFileScanRangeParams;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.ChainGroupReadTable;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.InstantiationUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

public class PaimonStatementSchemaTest {
    @Test
    public void replayedCatalogIgnoresUnknownReaderOption(@TempDir Path warehouse) throws Exception {
        checkReplayedCatalogOption(warehouse, "legacy.reader-option", "1");
    }

    @Test
    public void replayedCatalogIgnoresMalformedReaderOption(@TempDir Path warehouse) throws Exception {
        checkReplayedCatalogOption(warehouse, "read.batch-size", "invalid");
    }

    private void checkReplayedCatalogOption(Path warehouse, String legacyKey, String legacyValue) throws Exception {
        org.apache.paimon.fs.Path location = new org.apache.paimon.fs.Path(warehouse.toUri());
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(), location)) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .option("read.batch-size", "64").build(), false);
            append((FileStoreTable) catalog.getTable(id), GenericRow.of(1));
        }
        Map<String, String> properties = new java.util.HashMap<>();
        properties.put("paimon.catalog.type", "filesystem");
        properties.put("warehouse", warehouse.toUri().toString());
        properties.put("paimon.table-option." + legacyKey, legacyValue);
        properties.put("paimon.table-option.file-reader-async-threshold", "16 MB");
        Assertions.assertThrows(IllegalArgumentException.class, () -> PaimonTableOptions.extract(properties));
        // Restart reconstructs the connector from persisted properties without CREATE-time validation.
        for (int restart = 0; restart < 2; restart++) {
            try (PaimonConnector connector = new PaimonConnector(properties, new RecordingConnectorContext())) {
                setCatalog(connector, new FileSystemCatalog(LocalFileIO.create(), location));
                PaimonConnectorMetadata metadata = (PaimonConnectorMetadata) connector.getMetadata(null);
                PaimonTableHandle handle = (PaimonTableHandle) metadata.getTableHandle(null, "db", "t").get();
                PaimonTableHandle pinned = (PaimonTableHandle) metadata.applySnapshot(null, handle,
                        metadata.beginQuerySnapshot(null, handle).get());
                PaimonScanPlanProvider provider = (PaimonScanPlanProvider) connector.getScanPlanProvider();
                FileStoreTable scan = Assertions.assertDoesNotThrow(
                        () -> (FileStoreTable) provider.tables.resolveScanTable(pinned));
                Assertions.assertEquals("64", scan.options().get("read.batch-size"));
                Assertions.assertEquals("16 MB", scan.options().get("file-reader-async-threshold"));
                Assertions.assertEquals(Collections.singletonList(1), readIds(scan));
                Assertions.assertEquals(Collections.singletonList(1),
                        readIds((FileStoreTable) provider.tables.tableForBackend(pinned, scan)));
            }
        }
    }

    @Test
    public void retainedTableRejectsRecreationBeforeSchemaReadWithEqualId(@TempDir Path warehouse) throws Exception {
        checkRecreationBeforeSchemaRead(warehouse, false);
    }

    @Test
    public void retainedTableRejectsRecreationBeforeSchemaReadWithNewId(@TempDir Path warehouse) throws Exception {
        checkRecreationBeforeSchemaRead(warehouse, true);
    }

    private void checkRecreationBeforeSchemaRead(Path warehouse, boolean differentId) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("old_name", DataTypes.INT())
                    .option("read.batch-size", "128").build(), false);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(catalog.getTable(id));
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog) {
                @Override
                public Optional<PaimonSchemaSnapshot> latestSchema(Table table) {
                    // The handle already retains A, but the subsequent physical schema read observes B.
                    try {
                        catalog.dropTable(id, false);
                        catalog.createTable(id, Schema.newBuilder().column("new_name", DataTypes.INT())
                                .option("read.batch-size", "64").build(), false);
                        if (differentId) {
                            catalog.alterTable(id, Collections.singletonList(
                                    SchemaChange.addColumn("added", DataTypes.INT())), false);
                        }
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                    return super.latestSchema(table);
                }
            };
            PaimonCatalogProperties properties = PaimonCatalogProperties.of(Collections.emptyMap());
            PaimonConnectorMetadata metadata = new PaimonConnectorMetadata(
                    ops, properties, new RecordingConnectorContext());
            ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(null, handle).get();
            Assertions.assertEquals(differentId ? 1 : 0, pin.getSchemaId());
            Assertions.assertEquals("new_name", metadata.getTableSchema(null, handle, pin)
                    .getColumns().get(0).getName());
            PaimonTableHandle pinned = (PaimonTableHandle) metadata.applySnapshot(null, handle, pin);
            Assertions.assertTrue(Assertions.assertThrows(RuntimeException.class,
                    () -> new PaimonScanPlanProvider(properties, ops).tables.resolveScanTable(pinned))
                    .getMessage().contains("changed"));
        }
    }

    @Test
    public void latestPinSurvivesInsertScopeReset(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("old_name", DataTypes.INT()).build(), false);
            append((FileStoreTable) catalog.getTable(id), GenericRow.of(1));
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonCatalogProperties props = PaimonCatalogProperties.of(Collections.emptyMap());
            PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(1000);
            PaimonTableHandle old = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
            old.setPaimonTable(catalog.getTable(id));
            new PaimonConnectorMetadata(ops, props, new RecordingConnectorContext(), memo)
                    .getTableSchema(null, old, ConnectorMvccSnapshot.builder().snapshotId(1).schemaId(0)
                            .property("scan.snapshot-id", "1").build());
            Assertions.assertEquals(1, memo.size());
            catalog.dropTable(id, false);
            catalog.createTable(id, Schema.newBuilder().column("new_name", DataTypes.INT()).build(), false);
            PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(catalog.getTable(id));
            PaimonConnectorMetadata first = new PaimonConnectorMetadata(ops, props, new RecordingConnectorContext(), memo);
            ConnectorMvccSnapshot pin = first.beginQuerySnapshot(null, handle).get();
            Assertions.assertEquals("new_name", first.getTableSchema(null, handle, pin).getColumns().get(0).getName());
            // INSERT replanning retains the source pin but creates a fresh connector metadata scope.
            PaimonConnectorMetadata retry = new PaimonConnectorMetadata(ops, props, new RecordingConnectorContext(), memo);
            Assertions.assertTrue(retry.getColumnHandles(null, handle, pin).containsKey("new_name"));
            Assertions.assertEquals("new_name", retry.getTableSchema(null, handle, pin).getColumns().get(0).getName());
        }
    }

    @Test
    public void latestPinRejectsReplacementDuringStatement(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).build(), false);
            append((FileStoreTable) catalog.getTable(id), GenericRow.of(1));
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonCatalogProperties props = PaimonCatalogProperties.of(Collections.emptyMap());
            PaimonTableHandle first = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
            first.setPaimonTable(catalog.getTable(id));
            PaimonConnectorMetadata md = new PaimonConnectorMetadata(ops, props, new RecordingConnectorContext());
            ConnectorMvccSnapshot pin = md.beginQuerySnapshot(null, first).get();
            md.getTableSchema(null, first, pin);
            catalog.dropTable(id, false);
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).build(), false);
            append((FileStoreTable) catalog.getTable(id), GenericRow.of(2));
            PaimonTableHandle replacement = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
            replacement.setPaimonTable(catalog.getTable(id));
            Assertions.assertEquals(pin.getSchemaId(), ((FileStoreTable) replacement.getPaimonTable()).schema().id());
            ConnectorMvccSnapshot aliasPin = md.beginQuerySnapshot(null, replacement).get();
            Assertions.assertEquals(pin.getProperties(), aliasPin.getProperties());
            PaimonTableHandle scanHandle = (PaimonTableHandle) md.applySnapshot(null, replacement, pin);
            scanHandle.setPaimonTable(null);
            Assertions.assertTrue(Assertions.assertThrows(RuntimeException.class,
                    () -> new PaimonScanPlanProvider(props, ops).tables.resolveScanTable(scanHandle))
                    .getMessage().contains("changed"));
            Assertions.assertTrue(Assertions.assertThrows(RuntimeException.class,
                    () -> md.getColumnHandles(null, replacement, pin)).getMessage().contains("changed"));
        }
    }

    @Test
    public void latestPinRejectsRecreationWhileCapturingSchema(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("old_name", DataTypes.INT()).build(), false);
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog) {
                @Override
                public Optional<PaimonSchemaSnapshot> latestSchema(Table table) {
                    Optional<PaimonSchemaSnapshot> schema = super.latestSchema(table);
                    try {
                        catalog.dropTable(id, false);
                        catalog.createTable(id,
                                Schema.newBuilder().column("new_name", DataTypes.INT()).build(), false);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                    return schema;
                }
            };
            PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(catalog.getTable(id));
            PaimonConnectorMetadata md = new PaimonConnectorMetadata(ops,
                    PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext());
            Assertions.assertTrue(Assertions.assertThrows(RuntimeException.class,
                    () -> md.beginQuerySnapshot(null, handle)).getMessage().contains("changed"));
        }
    }

    @Test
    public void fallbackPinRejectsSameSchemaBranchRecreation(@TempDir Path warehouse) throws Exception {
        checkFallbackRecreation(warehouse, false);
    }

    @Test
    public void fallbackPinRejectsRecreationWithoutEligibleSnapshot(@TempDir Path warehouse) throws Exception {
        checkFallbackRecreation(warehouse, true);
    }

    private void checkFallbackRecreation(Path warehouse, boolean noEligibleSnapshot) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").build(), false);
            FileStoreTable main = (FileStoreTable) catalog.getTable(id);
            append(main, GenericRow.of(1));
            main.createBranch("backup");
            FileStoreTable fallback = main.switchToBranch("backup");
            append(fallback, GenericRow.of(2));
            append(main, GenericRow.of(3));
            if (noEligibleSnapshot) {
                // A fixed earlier timestamp exercises the SDK's FIRST_SNAPSHOT_ID selection.
                org.apache.paimon.fs.Path snapshotPath = main.snapshotManager().snapshotPath(2);
                String json = main.fileIO().readFileUtf8(snapshotPath);
                main.fileIO().overwriteFileUtf8(snapshotPath, json.replaceAll("\"timeMillis\"\\s*:\\s*\\d+",
                        "\"timeMillis\":0"));
                Assertions.assertNull(fallback.snapshotManager().earlierOrEqualTimeMills(0));
            }
            List<Integer> originalRows = readIds(fallback);
            PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(new FallbackReadFileStoreTable(main, fallback, true));
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonCatalogProperties props = PaimonCatalogProperties.of(Collections.emptyMap());
            PaimonConnectorMetadata md = new PaimonConnectorMetadata(ops, props, new RecordingConnectorContext());
            ConnectorMvccSnapshot pin = md.beginQuerySnapshot(null, handle).get();
            String oldSchema = fallback.schema().toString();
            main.branchManager().dropBranch("backup");
            main.createBranch("backup");
            FileStoreTable replacement = main.switchToBranch("backup");
            Assertions.assertEquals(oldSchema, replacement.schema().toString());
            Assertions.assertNotEquals(originalRows, readIds(replacement));
            handle.setPaimonTable(new FallbackReadFileStoreTable(main, replacement, true));
            PaimonTableHandle pinned = (PaimonTableHandle) md.applySnapshot(null, handle, pin);
            Assertions.assertTrue(Assertions.assertThrows(RuntimeException.class,
                    () -> new PaimonScanPlanProvider(props, ops).tables.resolveScanTable(pinned))
                    .getMessage().contains("changed"));
        }
    }

    @Test
    public void fallbackPinRejectsFirstAppendAfterAbsentSnapshot(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .primaryKey("id").option("bucket", "1").build(), false);
            FileStoreTable main = (FileStoreTable) catalog.getTable(id);
            main.createBranch("backup");
            FileStoreTable fallback = main.switchToBranch("backup");
            append(main, GenericRow.of(1));
            Assertions.assertNull(fallback.snapshotManager().latestSnapshotId());
            PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(new FallbackReadFileStoreTable(main, fallback, true));
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonCatalogProperties props = PaimonCatalogProperties.of(Collections.emptyMap());
            PaimonConnectorMetadata md = new PaimonConnectorMetadata(ops, props, new RecordingConnectorContext());
            ConnectorMvccSnapshot pin = md.beginQuerySnapshot(null, handle).get();
            append(fallback, GenericRow.of(2));
            PaimonTableHandle pinned = (PaimonTableHandle) md.applySnapshot(null, handle, pin);
            Assertions.assertTrue(Assertions.assertThrows(RuntimeException.class,
                    () -> new PaimonScanPlanProvider(props, ops).tables.resolveScanTable(pinned))
                    .getMessage().contains("changed"));
        }
    }

    @Test
    public void fallbackCapturesBothLatestSchemas(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("v", DataTypes.INT()).primaryKey("id").option("bucket", "1").build(), false);
            FileStoreTable main = (FileStoreTable) catalog.getTable(id);
            append(main, GenericRow.of(1, 10));
            main.createBranch("backup");
            FileStoreTable fallback = main.switchToBranch("backup");
            append(fallback, GenericRow.of(2, 20));
            main.schemaManager().commitChanges(SchemaChange.addColumn("added", DataTypes.INT()));
            fallback.schemaManager().commitChanges(SchemaChange.setOption("read.batch-size", "64"));
            fallback.schemaManager().commitChanges(SchemaChange.addColumn("added", DataTypes.INT()));
            PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(new FallbackReadFileStoreTable(main, fallback, true));
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonCatalogProperties props = PaimonCatalogProperties.of(Collections.emptyMap());
            PaimonConnectorMetadata md = new PaimonConnectorMetadata(ops, props, new RecordingConnectorContext());
            ConnectorMvccSnapshot pin = md.beginQuerySnapshot(null, handle).get();
            PaimonTableHandle pinned = (PaimonTableHandle) md.applySnapshot(null, handle, pin);
            // Later branch changes must not move the already captured fallback schema.
            fallback.schemaManager().commitChanges(SchemaChange.addColumn("later", DataTypes.INT()));
            FileStoreTable scan = (FileStoreTable) new PaimonScanPlanProvider(props, ops).tables.resolveScanTable(pinned);
            FallbackReadFileStoreTable pair = (FallbackReadFileStoreTable) scan;
            Assertions.assertEquals(1, pair.wrapped().schema().id());
            Assertions.assertEquals(2, pair.other().schema().id());
            Assertions.assertEquals(pair.wrapped().rowType(), pair.other().rowType());
            Assertions.assertEquals("backup", pair.other().coreOptions().branch());
            Assertions.assertTrue(readIds(scan).contains(1));
            Assertions.assertThrows(RuntimeException.class,
                    () -> PaimonScanParams.applyOptionsWithoutTimeTravel(main, pinned.getScanOptions()));
        }
    }

    @Test
    public void explicitCatalogOptionSurvivesEqualOldPhysicalValue(@TempDir Path warehouse) throws Exception {
        checkCatalogOptionPrecedence(warehouse.resolve("positive"), "128");
        checkCatalogOptionPrecedence(warehouse.resolve("invalid"), "0");
    }

    private void checkCatalogOptionPrecedence(Path warehouse, String physicalValue) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .option("read.batch-size", "64").build(), false);
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog,
                    Collections.singletonMap("read.batch-size", "64"));
            PaimonCatalogProperties props = PaimonCatalogProperties.of(
                    Collections.singletonMap("paimon.table-option.read.batch-size", "64"));
            PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(ops.getTable(id));
            catalog.alterTable(id, Collections.singletonList(SchemaChange.setOption("read.batch-size", physicalValue)), false);
            PaimonConnectorMetadata md = new PaimonConnectorMetadata(ops, props, new RecordingConnectorContext());
            PaimonTableHandle pinned = (PaimonTableHandle) md.applySnapshot(null, handle,
                    md.beginQuerySnapshot(null, handle).get());
            Table scan = new PaimonScanPlanProvider(props, ops).tables.resolveScanTable(pinned);
            Assertions.assertEquals("64", scan.options().get("read.batch-size"));
            Map<String, String> relationOptions = new java.util.HashMap<>(pinned.getScanOptions());
            relationOptions.put("read.batch-size", "32");
            Table relationScan = new PaimonScanPlanProvider(props, ops)
                    .tables.resolveScanTable(pinned.withScanOptions(relationOptions));
            Assertions.assertEquals("32", relationScan.options().get("read.batch-size"));
        }
    }

    @Test
    public void latestSchemaSurvivesExternalRecreationWithReusedId(@TempDir Path warehouse) throws Exception {
        checkExternalRecreation(warehouse, false, 0);
    }

    @Test
    public void newStatementReloadsAPinOfAReplacedTable(@TempDir Path warehouse) throws Exception {
        // The pin is cached when the table is re-created outside Doris, and its ids exist in the new table as well.
        // MUTATION: a new statement that keeps the cached pin -> "generation changed" on every retry -> red.
        for (long ttlSecond : new long[] {3600, -1}) {
            checkExternalRecreation(warehouse.resolve("schema" + ttlSecond), false, ttlSecond);
            checkExternalRecreation(warehouse.resolve("data" + ttlSecond), true, ttlSecond);
        }
    }

    @Test
    public void newStatementReadsAReplacedTableWhoseTableObjectIsCachedToo(@TempDir Path warehouse) throws Exception {
        // As in the connector, the table object and the pin are cached separately under one owner. The new table has
        // fewer snapshots, so the pinned one does not exist in it. MUTATION: reloading the pin but keeping the
        // statement's table object -> the scan refuses it -> red.
        for (long ttlSecond : new long[] {3600, -1}) {
            try (Catalog external = new FileSystemCatalog(LocalFileIO.create(),
                    new org.apache.paimon.fs.Path(warehouse.resolve("ttl" + ttlSecond).toUri()));
                    CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
                external.createDatabase("db", false);
                recreate(external, Schema.newBuilder().column("old_name", DataTypes.INT()).build(), 1, 2);
                PaimonCatalogOps ops = cachedOps(external, owner, ttlSecond);
                PaimonLatestSnapshotCache pins = new PaimonLatestSnapshotCache(owner, ttlSecond, 1000);
                Assertions.assertEquals("old_name[1, 2]", query(ops, pins));

                recreate(external, Schema.newBuilder().column("new_name", DataTypes.INT()).build(), 3);
                Assertions.assertEquals("new_name[3]", query(ops, pins));
                Assertions.assertEquals("new_name[3]", query(ops, pins));
            }
        }
    }

    @Test
    public void newStatementRefusesAReplacedTableWithOtherPartitionKeysOnce(@TempDir Path warehouse)
            throws Exception {
        // The statement's handle has the replaced table's partition keys, so it cannot go on with the new table. Its
        // retry starts from a new handle. MUTATION: going on with the old keys -> no exception -> red; keeping the
        // cached metadata -> the retry fails too -> red.
        try (Catalog external = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()));
                CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            external.createDatabase("db", false);
            recreate(external, Schema.newBuilder().column("id", DataTypes.INT()).column("p", DataTypes.INT())
                    .partitionKeys("p").build());
            PaimonCatalogOps ops = cachedOps(external, owner, -1);
            PaimonLatestSnapshotCache pins = new PaimonLatestSnapshotCache(owner, -1, 1000);
            Assertions.assertEquals("id[]", query(ops, pins));

            recreate(external, Schema.newBuilder().column("id", DataTypes.INT()).column("p", DataTypes.INT())
                    .partitionKeys("id").build());
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class, () -> query(ops, pins))
                    .getMessage().contains("retry the statement"));
            Assertions.assertEquals("id[]", query(ops, pins));
        }
    }

    @Test
    public void newStatementFailsOnADroppedTable(@TempDir Path warehouse) throws Exception {
        // MUTATION: reloading the pin through the cached table object -> an empty table instead of an error -> red.
        try (Catalog external = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()));
                CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            external.createDatabase("db", false);
            recreate(external, Schema.newBuilder().column("id", DataTypes.INT()).build(), 1);
            PaimonCatalogOps ops = cachedOps(external, owner, -1);
            PaimonLatestSnapshotCache pins = new PaimonLatestSnapshotCache(owner, -1, 1000);
            Assertions.assertEquals("id[1]", query(ops, pins));
            external.dropTable(Identifier.create("db", "t"), false);
            Assertions.assertInstanceOf(Catalog.TableNotExistException.class,
                    Assertions.assertThrows(RuntimeException.class, () -> query(ops, pins)).getCause());
        }
    }

    @Test
    public void newStatementReloadsAPinWhoseSnapshotExpired(@TempDir Path warehouse) throws Exception {
        // MUTATION: treating only a re-created table as outdated -> "Snapshot file ... does not exist" -> red.
        try (Catalog external = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()));
                CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            external.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            recreate(external, Schema.newBuilder().column("id", DataTypes.INT()).build(), 1);
            PaimonCatalogOps ops = cachedOps(external, owner, -1);
            PaimonLatestSnapshotCache pins = new PaimonLatestSnapshotCache(owner, -1, 1000);
            Assertions.assertEquals("id[1]", query(ops, pins));
            FileStoreTable table = (FileStoreTable) external.getTable(id);
            append(table, GenericRow.of(2));
            Assertions.assertEquals("id[1]", query(ops, pins), "the pin is kept while its snapshot exists");
            table.newExpireSnapshots().config(ExpireConfig.builder().snapshotRetainMax(1).snapshotRetainMin(1)
                    .snapshotTimeRetain(Duration.ZERO).build()).expire();
            Assertions.assertEquals("id[1, 2]", query(ops, pins));
        }
    }

    /** Drops {@code db.t} if it exists and creates it again with one snapshot per id, as another engine would. */
    private static void recreate(Catalog external, Schema schema, int... ids) throws Exception {
        Identifier id = Identifier.create("db", "t");
        external.dropTable(id, true);
        external.createTable(id, schema, false);
        for (int value : ids) {
            append((FileStoreTable) external.getTable(id), GenericRow.of(value));
        }
    }

    /** The catalog as the connector sees it, with table objects cached next to the pins of {@code owner}. */
    private static PaimonCatalogOps cachedOps(Catalog external, CatalogMetaCache owner, long ttlSecond) {
        return new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(new PaimonMetaCacheCatalog(
                external, owner, 1000, ttlSecond, new Options(), false, System::nanoTime));
    }

    /** Runs a new statement on {@code db.t}: the first column it binds and the ids it reads. */
    private static String query(PaimonCatalogOps ops, PaimonLatestSnapshotCache pins) throws Exception {
        PaimonConnectorMetadata metadata = latestMetadata(ops, pins);
        PaimonTableHandle handle = (PaimonTableHandle) metadata.getTableHandle(null, "db", "t").get();
        ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(null, handle).get();
        String column = metadata.getTableSchema(null, handle, pin).getColumns().get(0).getName();
        Table scan = new PaimonScanPlanProvider(PaimonCatalogProperties.of(Collections.emptyMap()), ops)
                .tables.resolveScanTable((PaimonTableHandle) metadata.applySnapshot(null, handle, pin));
        Assertions.assertEquals(column, scan.rowType().getFieldNames().get(0));
        return column + readIds(scan);
    }

    @Test
    public void noExpiryPinKeepsQueriesAndDescOnTheSchemaCachedWithTheSnapshot(@TempDir Path warehouse)
            throws Exception {
        // ttl-second=-1 keeps the latest pin until REFRESH. A query binds the schema cached with the snapshot, and
        // the unpinned read behind DESC (the FE schema cache) uses it too, so after an external rename both still
        // show old_name, and REFRESH moves both. MUTATION: a query reading the schema live -> bound_name while
        // DESC keeps old_name -> red.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("old_name", DataTypes.INT()).build(), false);
            append((FileStoreTable) catalog.getTable(id), GenericRow.of(1));
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonLatestSnapshotCache cache = new PaimonLatestSnapshotCache(-1, 1000);
            Assertions.assertEquals("old_name", queryColumn(catalog, id, ops, cache));
            Assertions.assertEquals("old_name", descColumn(catalog, id, ops, cache));

            catalog.alterTable(id, Collections.singletonList(
                    SchemaChange.renameColumn("old_name", "bound_name")), false);
            Assertions.assertEquals("old_name", queryColumn(catalog, id, ops, cache),
                    "a query binds the schema cached with the snapshot");
            Assertions.assertEquals("old_name", descColumn(catalog, id, ops, cache), "DESC reads the same schema");

            cache.invalidate(id);
            Assertions.assertEquals("bound_name", queryColumn(catalog, id, ops, cache));
            Assertions.assertEquals("bound_name", descColumn(catalog, id, ops, cache));
        }
    }

    @Test
    public void refreshedPinCarriesASchemaChangeWithoutANewSnapshot(@TempDir Path warehouse) throws Exception {
        // With a positive TTL the connector reloads the pin in the background. An external rename writes no data, so
        // the reloaded pin has the same snapshot id, and it must have the new schema. MUTATION: taking the schema
        // from the table object, which the connector caches too, instead of the table's schema files -> the pin keeps
        // old_name -> red.
        Queue<Runnable> refreshes = new ArrayDeque<>();
        MetaCacheGovernance.configureAutoRefresh(Duration.ofNanos(1), refreshes::add);
        try (Catalog external = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()));
                CatalogMetaCache tables = CatalogMetaCache.unmanaged();
                PaimonConnector connector = new PaimonConnector(
                        Map.of("paimon.catalog.type", "filesystem", "warehouse", warehouse.toUri().toString()),
                        new RecordingConnectorContext())) {
            external.createDatabase("db", false);
            recreate(external, Schema.newBuilder().column("old_name", DataTypes.INT()).build(), 1);
            setCatalog(connector, new PaimonMetaCacheCatalog(
                    external, tables, 1000, 3600, new Options(), false, System::nanoTime));
            ConnectorMvccSnapshot first = beginQuery(connector);
            Assertions.assertEquals("old_name", boundColumn(connector, first));

            external.alterTable(Identifier.create("db", "t"), Collections.singletonList(
                    SchemaChange.renameColumn("old_name", "new_name")), false);
            Assertions.assertEquals(first.getSchemaId(), beginQuery(connector).getSchemaId(),
                    "the cached pin serves while the refresh is queued");
            Assertions.assertEquals(1, refreshes.size());
            refreshes.poll().run();
            ConnectorMvccSnapshot refreshed = beginQuery(connector);
            Assertions.assertEquals(first.getSnapshotId(), refreshed.getSnapshotId());
            Assertions.assertNotEquals(first.getSchemaId(), refreshed.getSchemaId());
            Assertions.assertEquals("new_name", boundColumn(connector, refreshed));
        } finally {
            MetaCacheGovernance.configureAutoRefresh(null, null);
        }
    }

    /** The pin of a new statement on {@code db.t}. */
    private static ConnectorMvccSnapshot beginQuery(PaimonConnector connector) {
        ConnectorMetadata metadata = connector.getMetadata(null);
        return metadata.beginQuerySnapshot(null, metadata.getTableHandle(null, "db", "t").get()).get();
    }

    private static String boundColumn(PaimonConnector connector, ConnectorMvccSnapshot pin) {
        ConnectorMetadata metadata = connector.getMetadata(null);
        return metadata.getTableSchema(null, metadata.getTableHandle(null, "db", "t").get(), pin)
                .getColumns().get(0).getName();
    }

    private static void setCatalog(PaimonConnector connector, Catalog catalog) throws Exception {
        java.lang.reflect.Field catalogField = PaimonConnector.class.getDeclaredField("catalog");
        catalogField.setAccessible(true);
        catalogField.set(connector, catalog);
    }

    /** The first column a new statement binds: the schema of its query-begin pin. */
    private static String queryColumn(Catalog catalog, Identifier id, PaimonCatalogOps ops,
            PaimonLatestSnapshotCache cache) throws Exception {
        PaimonTableHandle handle = latestHandle(catalog, id);
        PaimonConnectorMetadata metadata = latestMetadata(ops, cache);
        ConnectorMvccSnapshot pin = metadata.beginQuerySnapshot(null, handle).get();
        return metadata.getTableSchema(null, handle, pin).getColumns().get(0).getName();
    }

    /** The first column of the unpinned schema read, which fe-core's FE schema cache (DESC) loads through. */
    private static String descColumn(Catalog catalog, Identifier id, PaimonCatalogOps ops,
            PaimonLatestSnapshotCache cache) throws Exception {
        PaimonTableHandle handle = latestHandle(catalog, id);
        return latestMetadata(ops, cache).getTableSchema(null, handle).getColumns().get(0).getName();
    }

    private static PaimonTableHandle latestHandle(Catalog catalog, Identifier id) throws Exception {
        PaimonTableHandle handle = new PaimonTableHandle(id.getDatabaseName(), id.getObjectName(),
                Collections.emptyList(), Collections.emptyList());
        handle.setPaimonTable(catalog.getTable(id));
        return handle;
    }

    private static PaimonConnectorMetadata latestMetadata(PaimonCatalogOps ops, PaimonLatestSnapshotCache cache) {
        return new PaimonConnectorMetadata(ops, PaimonCatalogProperties.of(Collections.emptyMap()),
                new RecordingConnectorContext(), new PaimonSchemaAtMemo(1000), cache);
    }

    @Test
    public void latestSchemaAndDataSurviveExternalRecreationWithReusedIds(@TempDir Path warehouse) throws Exception {
        checkExternalRecreation(warehouse, true, 0);
    }

    private void checkExternalRecreation(Path warehouse, boolean withData, long pinTtlSecond) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("old_name", DataTypes.INT()).build(), false);
            if (withData) {
                append((FileStoreTable) catalog.getTable(id), GenericRow.of(1));
            }
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonCatalogProperties props = PaimonCatalogProperties.of(Collections.emptyMap());
            PaimonSchemaAtMemo memo = new PaimonSchemaAtMemo(1000);
            PaimonLatestSnapshotCache cache = new PaimonLatestSnapshotCache(pinTtlSecond, 1000);
            PaimonTableHandle firstHandle = new PaimonTableHandle("db", "t",
                    Collections.emptyList(), Collections.emptyList());
            firstHandle.setPaimonTable(catalog.getTable(id));
            PaimonConnectorMetadata first = new PaimonConnectorMetadata(
                    ops, props, new RecordingConnectorContext(), memo, cache);
            ConnectorMvccSnapshot oldPin = first.beginQuerySnapshot(null, firstHandle).get();
            Assertions.assertEquals("old_name", first.getTableSchema(null, firstHandle, oldPin)
                    .getColumns().get(0).getName());
            // Warm the historical memo independently; latest reads must not reuse it after recreation.
            new PaimonConnectorMetadata(ops, props, new RecordingConnectorContext(), memo, cache)
                    .getTableSchema(null, firstHandle, ConnectorMvccSnapshot.builder()
                            .snapshotId(oldPin.getSnapshotId()).schemaId(oldPin.getSchemaId())
                            .property("scan.snapshot-id", "1").build());
            Assertions.assertEquals(1, memo.size());
            catalog.dropTable(id, false);
            catalog.createTable(id, Schema.newBuilder().column("new_name", DataTypes.INT()).build(), false);
            if (withData) {
                append((FileStoreTable) catalog.getTable(id), GenericRow.of(2));
            }
            PaimonTableHandle secondHandle = new PaimonTableHandle("db", "t",
                    Collections.emptyList(), Collections.emptyList());
            secondHandle.setPaimonTable(catalog.getTable(id));
            PaimonConnectorMetadata second = new PaimonConnectorMetadata(
                    ops, props, new RecordingConnectorContext(), memo, cache);
            ConnectorMvccSnapshot newPin = second.beginQuerySnapshot(null, secondHandle).get();
            Assertions.assertEquals(oldPin.getSchemaId(), newPin.getSchemaId());
            Assertions.assertEquals(oldPin.getSnapshotId(), newPin.getSnapshotId());
            PaimonTableHandle pinned = (PaimonTableHandle) second.applySnapshot(null, secondHandle, newPin);
            Table scan = new PaimonScanPlanProvider(props, ops).tables.resolveScanTable(pinned);
            Assertions.assertEquals("new_name", scan.rowType().getFieldNames().get(0));
            if (withData) {
                Assertions.assertEquals(Collections.singletonList(2), readIds((FileStoreTable) scan));
            }
            Assertions.assertTrue(second.getColumnHandles(null, secondHandle, newPin).containsKey("new_name"));
            Assertions.assertFalse(second.getColumnHandles(null, secondHandle, newPin).containsKey("old_name"));
            Assertions.assertEquals("new_name", second.getTableSchema(null, secondHandle, newPin)
                    .getColumns().get(0).getName(), "Recreated latest metadata must match the scan table");
        }
    }

    @Test
    public void latestCacheHitCapturesSchemaInsideAuth(@TempDir Path warehouse) throws Exception {
        checkAuthenticatedSchemaRead(warehouse, "capture");
    }

    @Test
    public void pinnedSchemaMaterializesInsideAuth(@TempDir Path warehouse) throws Exception {
        checkAuthenticatedSchemaRead(warehouse, "materialize");
    }

    @Test
    public void scanRestoresSchemaInsideAuth(@TempDir Path warehouse) throws Exception {
        checkAuthenticatedSchemaRead(warehouse, "restore");
    }

    @Test
    public void systemOptionsScanPropertiesRestoreSchemaInsideAuth(@TempDir Path warehouse) throws Exception {
        checkAuthenticatedSchemaRead(warehouse, "system-properties");
    }

    private static final class SchemaGuardFileIO extends LocalFileIO {
        // The FE-only assertion must not be serialized into the table sent to the backend.
        private final transient Runnable checkSchemaRead;

        private SchemaGuardFileIO(Runnable checkSchemaRead) {
            this.checkSchemaRead = checkSchemaRead;
        }

        @Override
        public SeekableInputStream newInputStream(org.apache.paimon.fs.Path path) throws IOException {
            if (checkSchemaRead != null && path.toString().contains("/schema")) {
                checkSchemaRead.run();
            }
            return super.newInputStream(path);
        }
    }

    private void checkAuthenticatedSchemaRead(Path warehouse, String operation) throws Exception {
        AtomicBoolean enforceScope = new AtomicBoolean();
        ThreadLocal<Boolean> authenticated = ThreadLocal.withInitial(() -> false);
        AtomicInteger reads = new AtomicInteger();
        ClassLoader pluginLoader = new ClassLoader(getClass().getClassLoader()) {};
        ClassLoader callerLoader = Thread.currentThread().getContextClassLoader();
        FileIO guarded = new SchemaGuardFileIO(() -> {
            if (enforceScope.get()) {
                Assertions.assertTrue(authenticated.get(), "schema FileIO must run inside auth");
                Assertions.assertSame(pluginLoader, Thread.currentThread().getContextClassLoader());
                reads.incrementAndGet();
            }
        });
        ConnectorContext context = new TcclPinningConnectorContext(
                new ForwardingConnectorContext(new RecordingConnectorContext()) {
                    @Override
                    public <T> T executeAuthenticated(Callable<T> task) throws Exception {
                        boolean previous = authenticated.get();
                        authenticated.set(true);
                        try {
                            return task.call();
                        } finally {
                            authenticated.set(previous);
                        }
                    }
                }, pluginLoader, () -> null);
        try (Catalog catalog = new FileSystemCatalog(guarded,
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("old_name", DataTypes.INT())
                    .option("scan.manifest.parallelism", "1").build(), false);
            FileStoreTable warm = (FileStoreTable) catalog.getTable(id);
            PaimonTableHandle handle = new PaimonTableHandle("db", "t",
                    Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(warm);
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonLatestSnapshotCache cache = new PaimonLatestSnapshotCache(100, 1000);
            PaimonCatalogProperties props = PaimonCatalogProperties.of(Collections.emptyMap());
            new PaimonConnectorMetadata(ops, props, context, new PaimonSchemaAtMemo(1000), cache)
                    .beginQuerySnapshot(null, handle);
            catalog.alterTable(id, Collections.singletonList(
                    SchemaChange.renameColumn("old_name", "bound_name")), false);
            long schemaId = ((FileStoreTable) catalog.getTable(id)).schema().id();
            PaimonConnectorMetadata metadata = new PaimonConnectorMetadata(
                    ops, props, context, new PaimonSchemaAtMemo(1000), cache);
            ConnectorMvccSnapshot snapshot = ConnectorMvccSnapshot.builder().snapshotId(-1L)
                    .schemaId(schemaId).build();
            if (operation.equals("system-properties")) {
                snapshot = metadata.resolveTimeTravel(null, handle, ConnectorTimeTravelSpec.options(
                        Collections.singletonMap("scan.plan-sort-partition", "true"), -1L)).get();
                handle = (PaimonTableHandle) metadata.getSysTableHandle(null, handle, "ro").get();
            }
            enforceScope.set(true);
            if (operation.equals("capture")) {
                // A cache hit pins the schema cached with the snapshot (the one before the rename) and reads its
                // schema file inside the authenticated, plugin-pinned context.
                Assertions.assertEquals(warm.schema().id(),
                        metadata.beginQuerySnapshot(null, handle).get().getSchemaId());
            } else if (operation.equals("materialize")) {
                Assertions.assertEquals("bound_name",
                        metadata.getTableSchema(null, handle, snapshot).getColumns().get(0).getName());
            } else {
                PaimonTableHandle pinned = (PaimonTableHandle) metadata.applySnapshot(null, handle, snapshot);
                PaimonScanPlanProvider provider = new PaimonScanPlanProvider(props, ops, context);
                // A planning-only @options alias binds the schema of the statement's latest pin, which the warm
                // cache still holds from before the rename; an explicit schema id restores that schema.
                String expectedName = operation.equals("system-properties") ? "old_name" : "bound_name";
                Assertions.assertEquals(Collections.singletonList(expectedName),
                        provider.tables.resolveScanTable(pinned).rowType().getFieldNames());
                if (operation.equals("system-properties")) {
                    // Exercise both source restorations without the pre-existing native history-dictionary IO.
                    Map<String, String> scanProperties = provider.getScanNodeProperties(
                            session(true), pinned, Collections.emptyList(), Optional.empty());
                    Assertions.assertTrue(scanProperties.get("paimon.options_json")
                            .contains("doris.serialized-system-source"));
                }
            }
            Assertions.assertTrue(reads.get() > 0, "the assertion must exercise real schema-file IO");
            Assertions.assertFalse(authenticated.get());
            Assertions.assertSame(callerLoader, Thread.currentThread().getContextClassLoader());
            enforceScope.set(false);
        }
    }

    @Test
    public void warmTableKeepsExactStatementSchema(@TempDir Path warehouse) throws Exception {
        checkSchemaMutation(warehouse, false, false);
    }

    @Test
    public void warmOptionsTableKeepsExactStatementSchema(@TempDir Path warehouse) throws Exception {
        checkSchemaMutation(warehouse, true, false);
    }

    @Test
    public void systemOptionsKeepsExactStatementSchema(@TempDir Path warehouse) throws Exception {
        checkSchemaMutation(warehouse, true, true);
    }

    @Test
    public void warmKeyRenameUsesBoundSchemaOptions(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("old_key", DataTypes.INT().notNull()).primaryKey("id", "old_key")
                    .option("bucket", "1").option("bucket-key", "old_key")
                    .option("sequence.field", "old_key").option("file.format", "parquet").build(), false);
            FileStoreTable warm = (FileStoreTable) catalog.getTable(id);
            append(warm, GenericRow.of(1, 10));
            warm = warm.copyWithoutTimeTravel(Collections.singletonMap("read.batch-size", "64"));
            catalog.alterTable(id, Collections.singletonList(
                    SchemaChange.renameColumn("old_key", "bound_key")), false);
            long boundId = ((FileStoreTable) catalog.getTable(id)).schema().id();
            catalog.alterTable(id, Collections.singletonList(
                    SchemaChange.renameColumn("bound_key", "later_key")), false);
            for (FileStoreTable loaded : Arrays.asList(warm, (FileStoreTable) catalog.getTable(id))) {
                FileStoreTable pinned = PaimonScanParams.applyOptionsWithoutTimeTravel(loaded,
                        PaimonScanParams.withBoundSchema(
                                PaimonScanParams.pinOptionsToSnapshot(Collections.emptyMap(), 1), boundId));
                Assertions.assertEquals("bound_key", pinned.options().get("bucket-key"));
                Assertions.assertEquals("bound_key", pinned.options().get("sequence.field"));
                Assertions.assertEquals(Collections.singletonList(1), readIds(pinned));
                if (loaded == warm) {
                    Assertions.assertEquals("64", pinned.options().get("read.batch-size"));
                }
            }
        }
    }

    @Test
    public void staleFallbackKeepsBranchProvenance(@TempDir Path warehouse) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.INT()).partitionKeys("id")
                    .option("file.format", "parquet").option("scan.manifest.parallelism", "1").build(), false);
            FileStoreTable warm = (FileStoreTable) catalog.getTable(id);
            warm.createBranch("backup");
            FileStoreTable fallback = warm.switchToBranch("backup");
            append(fallback, GenericRow.of(2, 20));
            append(warm, GenericRow.of(1, 10));
            catalog.alterTable(id, Collections.singletonList(SchemaChange.setOption("read.batch-size", "32")),
                    false);
            FileStoreTable latest = (FileStoreTable) catalog.getTable(id);
            FileStoreTable pinned = PaimonScanParams.applyOptionsWithoutTimeTravel(
                    new FallbackReadFileStoreTable(warm, fallback, true),
                    PaimonScanParams.withBoundSchema(
                            PaimonScanParams.pinOptionsToSnapshot(Collections.emptyMap(), 1), latest.schema().id()));
            FallbackReadFileStoreTable pair = (FallbackReadFileStoreTable) pinned;
            Assertions.assertEquals("backup", pair.other().coreOptions().branch());
            Assertions.assertEquals(fallback.schema().id(), pair.other().schema().id());
            Assertions.assertEquals(latest.schema().id(), pair.wrapped().schema().id());
            List<Integer> ids = readIds(pinned);
            Collections.sort(ids);
            Assertions.assertEquals(Arrays.asList(1, 2), ids);
        }
    }

    @Test
    public void statementPinPreservesPrimaryBranchPartitionPrecedence(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("value", DataTypes.INT()).partitionKeys("id")
                    .option("file.format", "parquet").build(), false);
            FileStoreTable main = (FileStoreTable) catalog.getTable(id);
            main.createBranch("primary");
            FileStoreTable primary = main.switchToBranch("primary");
            append(primary, GenericRow.of(1, 20));
            append(main, GenericRow.of(1, 10));
            FileStoreTable pair = new FallbackReadFileStoreTable(
                    main.copyWithoutTimeTravel(Collections.singletonMap("scan.primary-branch", "primary")),
                    primary, false);
            Map<String, String> pinned = new HashMap<>(PaimonScanParams.withBoundSchema(
                    PaimonScanParams.pinOptionsToSnapshot(Collections.emptyMap(), 1L), main.schema().id()));
            pinned.putAll(PaimonSchemaPin.capture(pair, main.schema().id(), 1L));

            FileStoreTable restored = PaimonScanParams.applyOptionsWithoutTimeTravel(pair, pinned);
            List<Integer> values = new ArrayList<>();
            for (Split split : restored.newReadBuilder().newScan().plan().splits()) {
                try (RecordReader<InternalRow> reader = restored.newReadBuilder().newRead().createReader(split)) {
                    reader.forEachRemaining(row -> values.add(row.getInt(1)));
                }
            }
            Assertions.assertEquals(Collections.singletonList(20), values);
        }
    }

    @Test
    public void statementPinKeepsTheChainOfAChainTable(@TempDir Path warehouse) throws Exception {
        // A chain table reads a partition its snapshot branch lacks as the latest earlier snapshot partition
        // merged with the delta branch, through a ChainGroupReadTable nested in its fallback pair. Restoring the
        // pinned fallback snapshots and schemas rebuilds every pair, so the group has to stay a group and still
        // read the chain. MUTATION: rebuilding the chain group as a plain fallback pair -> red.
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT().notNull())
                    .column("value", DataTypes.STRING()).column("seq", DataTypes.BIGINT())
                    .column("dt", DataTypes.STRING().notNull()).primaryKey("dt", "id").partitionKeys("dt")
                    .option("bucket", "1").option("sequence.field", "seq").option("file.format", "parquet")
                    .option("partition.timestamp-pattern", "$dt").option("partition.timestamp-formatter", "yyyyMMdd")
                    .build(), false);
            FileStoreTable main = (FileStoreTable) catalog.getTable(id);
            main.createBranch("snapshot");
            main.createBranch("delta");
            // A pin maps each branch to its latest snapshot no later than the one above it (main, then the snapshot
            // branch), as the SDK does; commit in that order so every row is visible at the pinned main snapshot.
            append(main.switchToBranch("delta"), chainRow(2, "b2", 2L, "20240102"));
            append(main.switchToBranch("delta"), chainRow(3, "c", 2L, "20240102"));
            append(main.switchToBranch("snapshot"), chainRow(1, "a", 1L, "20240101"));
            append(main.switchToBranch("snapshot"), chainRow(2, "b", 1L, "20240101"));
            append(main, chainRow(9, "z", 1L, "20231231"));
            List<SchemaChange> chainOptions = Arrays.asList(SchemaChange.setOption("chain-table.enabled", "true"),
                    SchemaChange.setOption("scan.fallback-snapshot-branch", "snapshot"),
                    SchemaChange.setOption("scan.fallback-delta-branch", "delta"));
            catalog.alterTable(id, chainOptions, false);
            catalog.alterTable(new Identifier("db", "t", "snapshot"), chainOptions, false);
            catalog.alterTable(new Identifier("db", "t", "delta"), chainOptions, false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);
            Assertions.assertInstanceOf(ChainGroupReadTable.class, ((FallbackReadFileStoreTable) table).other());
            long snapshotId = table.snapshotManager().latestSnapshotId();
            Map<String, String> pinned = new HashMap<>(PaimonScanParams.withBoundSchema(
                    PaimonScanParams.pinOptionsToSnapshot(Collections.emptyMap(), snapshotId), table.schema().id()));
            pinned.putAll(PaimonSchemaPin.capture(table, table.schema().id(), snapshotId));

            FileStoreTable restored = PaimonScanParams.applyOptionsWithoutTimeTravel(table, pinned);

            Assertions.assertInstanceOf(ChainGroupReadTable.class, ((FallbackReadFileStoreTable) restored).other());
            List<String> expected = Arrays.asList("20231231 9 z", "20240101 1 a", "20240101 2 b",
                    "20240102 1 a", "20240102 2 b2", "20240102 3 c");
            Assertions.assertEquals(expected, readChainRows(restored));
            Assertions.assertEquals(expected, readChainRows(table.copy(Collections.singletonMap(
                    "scan.snapshot-id", String.valueOf(snapshotId)))));
        }
    }

    private static GenericRow chainRow(int id, String value, long seq, String dt) {
        return GenericRow.of(id, BinaryString.fromString(value), seq, BinaryString.fromString(dt));
    }

    private static List<String> readChainRows(Table table) throws Exception {
        List<String> rows = new ArrayList<>();
        for (Split split : table.newReadBuilder().newScan().plan().splits()) {
            try (RecordReader<InternalRow> reader = table.newReadBuilder().newRead().createReader(split)) {
                reader.forEachRemaining(row -> rows.add(row.getString(3) + " " + row.getInt(0) + " "
                        + row.getString(1)));
            }
        }
        Collections.sort(rows);
        return rows;
    }

    private void checkSchemaMutation(Path warehouse, boolean options, boolean system) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .column("old_name", DataTypes.INT()).option("file.format", "parquet").build(), false);
            FileStoreTable warm = (FileStoreTable) catalog.getTable(id);
            append(warm, GenericRow.of(1, 10));
            catalog.alterTable(id, Collections.singletonList(
                    SchemaChange.renameColumn("old_name", "bound_name")), false);
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonConnectorMetadata metadata = new PaimonConnectorMetadata(ops,
                    PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext());
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            PaimonTableHandle handle = new PaimonTableHandle("db", "t",
                    Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(warm);
            ConnectorMvccSnapshot snapshot = metadata.beginQuerySnapshot(null, handle).get();
            if (options) {
                snapshot = metadata.resolveTimeTravel(null, handle, ConnectorTimeTravelSpec.options(
                        Collections.singletonMap("scan.plan-sort-partition", "true"),
                        snapshot.getSnapshotId())).get();
            }
            if (system) {
                handle = (PaimonTableHandle) metadata.getSysTableHandle(null, handle, "ro").get();
            }
            Assertions.assertTrue(metadata.getTableSchema(null, handle, snapshot).getColumns().stream()
                    .map(ConnectorColumn::getName).collect(Collectors.toList()).contains("bound_name"));
            // The second ALTER must not change a statement that already bound the first rename.
            catalog.alterTable(id, Collections.singletonList(
                    SchemaChange.renameColumn("bound_name", "later_name")), false);
            PaimonTableHandle pinned = (PaimonTableHandle) metadata.applySnapshot(null, handle, snapshot);
            Table scan = provider.tables.resolveScanTable(pinned);
            Assertions.assertEquals(Arrays.asList("id", "bound_name"), scan.rowType().getFieldNames());
            List<ConnectorColumnHandle> columns = Arrays.asList(new PaimonColumnHandle("id", 0),
                    new PaimonColumnHandle("bound_name", 1));
            Assertions.assertFalse(provider.planScan(session(),
                    ConnectorScanRequest.builder(pinned, columns).build()).isEmpty());
            Map<String, String> properties = provider.getScanNodeProperties(session(), pinned, columns,
                    Optional.empty());
            TFileScanRangeParams params = new TFileScanRangeParams();
            PaimonSchemaEvolution.applySchemaEvolutionParam(params, properties.get("paimon.schema_evolution"));
            Assertions.assertEquals("bound_name", params.getHistorySchemaInfo().get(0)
                    .getRootField().getFields().get(1).getFieldPtr().getName());
            Table backend = InstantiationUtil.deserializeObject(
                    InstantiationUtil.serializeObject(provider.tables.tableForBackend(pinned, scan)),
                    getClass().getClassLoader());
            Assertions.assertEquals(scan.rowType(), backend.rowType());
            Assertions.assertEquals(Collections.singletonList(1), readIds(backend));
        }
    }

    @Test
    public void branchCommitAfterResolutionIsInvisible(@TempDir Path warehouse) throws Exception {
        checkBranchMutation(warehouse, false);
    }

    @Test
    public void emptyBranchRemainsEmptyAfterFirstCommit(@TempDir Path warehouse) throws Exception {
        checkBranchMutation(warehouse, true);
    }

    @Test
    public void dataOnlySnapshotPinKeepsColumnsAddedAfterThatSnapshot(@TempDir Path warehouse)
            throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT()).build(), false);
            FileStoreTable initial = (FileStoreTable) catalog.getTable(id);
            append(initial, GenericRow.of(1));
            long readableSnapshot = initial.snapshotManager().latestSnapshotId();

            // Fluss permits a nullable ADD before the next tiering commit. The union's data fence still
            // points at the old snapshot, but slot binding and JNI serialization must use this schema.
            catalog.alterTable(id, Collections.singletonList(
                    SchemaChange.addColumn("added", DataTypes.INT())), false);
            FileStoreTable current = (FileStoreTable) catalog.getTable(id);
            PaimonTableHandle handle = new PaimonTableHandle(
                    "db", "t", Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(current);
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonCatalogProperties props = PaimonCatalogProperties.of(Collections.emptyMap());
            PaimonConnectorMetadata metadata = new PaimonConnectorMetadata(
                    ops, props, new RecordingConnectorContext());
            PaimonTableHandle pinned = (PaimonTableHandle) metadata.applySnapshot(
                    null, handle, ConnectorMvccSnapshot.builder().snapshotId(readableSnapshot).build());
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(props, ops);

            Table scan = provider.tables.resolveScanTable(pinned);
            Assertions.assertEquals(Arrays.asList("id", "added"), scan.rowType().getFieldNames());
            Assertions.assertEquals(Collections.singletonList(1), readIdsWithNullAddedColumn(scan),
                    "the native Paimon read must keep the current schema over the old data snapshot");
            Table backend = InstantiationUtil.deserializeObject(
                    InstantiationUtil.serializeObject(provider.tables.tableForBackend(pinned, scan)),
                    getClass().getClassLoader());
            Assertions.assertEquals(Arrays.asList("id", "added"), backend.rowType().getFieldNames());
            Assertions.assertEquals(Collections.singletonList(1), readIdsWithNullAddedColumn(backend),
                    "the table serialized to the JNI scanner must preserve the same schema and NULL fill");
        }
    }

    private void checkBranchMutation(Path warehouse, boolean empty) throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(),
                new org.apache.paimon.fs.Path(warehouse.toUri()))) {
            catalog.createDatabase("db", false);
            Identifier id = Identifier.create("db", "t");
            catalog.createTable(id, Schema.newBuilder().column("id", DataTypes.INT())
                    .option("file.format", "parquet").build(), false);
            FileStoreTable base = (FileStoreTable) catalog.getTable(id);
            base.branchManager().createBranch("dev");
            Identifier branchId = new Identifier("db", "t", "dev");
            FileStoreTable branch = (FileStoreTable) catalog.getTable(branchId);
            if (!empty) {
                append(branch, GenericRow.of(1));
            }
            catalog.alterTable(branchId, Collections.singletonList(
                    SchemaChange.addColumn("bound_name", DataTypes.INT())), false);
            PaimonCatalogOps ops = new PaimonCatalogOps.CatalogBackedPaimonCatalogOps(catalog);
            PaimonConnectorMetadata metadata = new PaimonConnectorMetadata(ops,
                    PaimonCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext());
            PaimonTableHandle handle = new PaimonTableHandle("db", "t",
                    Collections.emptyList(), Collections.emptyList());
            handle.setPaimonTable(base);
            ConnectorMvccSnapshot snapshot = metadata.resolveTimeTravel(null, handle,
                    ConnectorTimeTravelSpec.branch("dev")).get();
            catalog.alterTable(branchId, Collections.singletonList(
                    SchemaChange.renameColumn("bound_name", "later_name")), false);
            append((FileStoreTable) catalog.getTable(branchId), GenericRow.of(2, 20));
            PaimonTableHandle pinned = (PaimonTableHandle) metadata.applySnapshot(null, handle, snapshot);
            PaimonScanPlanProvider provider = new PaimonScanPlanProvider(
                    PaimonCatalogProperties.of(Collections.emptyMap()), ops);
            Assertions.assertEquals(Arrays.asList("id", "bound_name"),
                    provider.tables.resolveScanTable(pinned).rowType().getFieldNames());
            if (empty) {
                Assertions.assertTrue(provider.planScan(session(), ConnectorScanRequest.builder(pinned,
                        Collections.singletonList(new PaimonColumnHandle("id", 0))).build()).isEmpty());
            } else {
                Table scan = provider.tables.resolveScanTable(pinned);
                Assertions.assertEquals(Collections.singletonList(1), readIds(scan));
                Table backend = InstantiationUtil.deserializeObject(
                        InstantiationUtil.serializeObject(provider.tables.tableForBackend(pinned, scan)),
                        getClass().getClassLoader());
                Assertions.assertEquals(Collections.singletonList(1), readIds(backend));
            }
        }
    }

    private static void append(FileStoreTable table, GenericRow row) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite(); BatchTableCommit commit = builder.newCommit()) {
            write.write(row);
            commit.commit(write.prepareCommit());
        }
    }

    private static List<Integer> readIds(Table table) throws Exception {
        List<Integer> ids = new ArrayList<>();
        for (Split split : table.newReadBuilder().newScan().plan().splits()) {
            try (RecordReader<InternalRow> reader = table.newReadBuilder().newRead().createReader(split)) {
                reader.forEachRemaining(row -> ids.add(row.getInt(0)));
            }
        }
        Collections.sort(ids);
        return ids;
    }

    private static List<Integer> readIdsWithNullAddedColumn(Table table) throws Exception {
        List<Integer> ids = new ArrayList<>();
        for (Split split : table.newReadBuilder().newScan().plan().splits()) {
            try (RecordReader<InternalRow> reader = table.newReadBuilder().newRead().createReader(split)) {
                reader.forEachRemaining(row -> {
                    ids.add(row.getInt(0));
                    Assertions.assertTrue(row.isNullAt(1),
                            "a nullable column added after the data snapshot must be materialized as NULL");
                });
            }
        }
        Collections.sort(ids);
        return ids;
    }

    private static ConnectorSession session() {
        return session(false);
    }

    private static ConnectorSession session(boolean forceJni) {
        return new ConnectorSession() {
            @Override
            public String getQueryId() {
                return "q";
            }

            @Override
            public String getUser() {
                return "u";
            }

            @Override
            public String getTimeZone() {
                return "UTC";
            }

            @Override
            public String getLocale() {
                return "en_US";
            }

            @Override
            public long getCatalogId() {
                return 0;
            }

            @Override
            public String getCatalogName() {
                return "c";
            }

            @Override
            public <T> T getProperty(String name, Class<T> type) {
                return null;
            }

            @Override
            public Map<String, String> getCatalogProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Map<String, String> getSessionProperties() {
                return Collections.singletonMap("force_jni_scanner", Boolean.toString(forceJni));
            }
        };
    }

}
