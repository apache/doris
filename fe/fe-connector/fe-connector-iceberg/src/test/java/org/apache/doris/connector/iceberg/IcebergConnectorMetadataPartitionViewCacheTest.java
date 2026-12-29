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

import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.ConnectorMetadataCache;
import org.apache.doris.connector.cache.ConnectorTableKey;
import org.apache.doris.connector.cache.JvmSizeUtils;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartition;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorSqlCacheVersion;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

/**
 * PERF-06 tests for the cross-query DERIVED partition-view cache ("cache A", the generic
 * {@link ConnectorMetadataCache}) wired into {@link IcebergConnectorMetadata#getMvccPartitionView} /
 * {@link IcebergConnectorMetadata#listPartitions}. Uses the real {@link InMemoryCatalog} +
 * {@link RecordingIcebergCatalogOps} harness (no Mockito, no docker): the cache sits ABOVE the per-query build,
 * whose first step is {@code resolveTableForRead -> catalogOps.loadTable} (logged as {@code loadTable:db1.t1}).
 * The spec generation must be read before each lookup because an external spec-only commit changes neither the
 * snapshot nor schema id; object identity therefore proves a derived-cache hit while load counts prove generation
 * checks still happen. Tests that isolate cache A disable the raw partition cache (PERF-02).
 * The partition math and merge parity are covered by {@link IcebergPartitionUtilsTest}.
 */
public class IcebergConnectorMetadataPartitionViewCacheTest {

    private static final Schema PARTITIONED_SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()));

    /** A real db1.t1 partitioned by day(ts) carrying TWO snapshots (day=100, then +day=101). */
    private static final class TwoSnap {
        Table table;
        long s1;
        long s2;
        long schemaId;
    }

    private static TwoSnap twoSnapshotTable() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), PARTITIONED_SCHEMA, spec);
        table.newAppend().appendFile(dayFile(spec, "s3://b/db1/t1/f1.parquet", "ts_day=1970-04-11")).commit();
        TwoSnap f = new TwoSnap();
        f.s1 = table.currentSnapshot().snapshotId();
        table.newAppend().appendFile(dayFile(spec, "s3://b/db1/t1/f2.parquet", "ts_day=1970-04-12")).commit();
        f.s2 = table.currentSnapshot().snapshotId();
        f.schemaId = table.schema().schemaId();
        f.table = catalog.loadTable(TableIdentifier.of("db1", "t1"));
        Assertions.assertNotEquals(f.s1, f.s2, "two appends must create two distinct snapshots");
        return f;
    }

    private static org.apache.iceberg.DataFile dayFile(PartitionSpec spec, String path, String partitionPath) {
        return DataFiles.builder(spec)
                .withPath(path).withFileSizeInBytes(100).withRecordCount(1)
                .withPartitionPath(partitionPath).withFormat(FileFormat.PARQUET).build();
    }

    private static IcebergConnectorMetadata metadataWithMvccCache(RecordingIcebergCatalogOps ops,
            IcebergPartitionCache.RangeViews cache) {
        // 9-arg ctor: disabled latest-snapshot cache + null table/partition/comment caches so the loadTable count
        // reflects cache A alone; only the mvcc view cache under test is injected.
        return new IcebergConnectorMetadata(ops, IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), null, null, null, cache, null);
    }

    private static IcebergConnectorMetadata metadataWithListCache(RecordingIcebergCatalogOps ops,
            ConnectorMetadataCache<List<ConnectorPartitionInfo>> cache) {
        return new IcebergConnectorMetadata(ops, IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), null, null, null, null, cache);
    }

    private static IcebergTableHandle handle() {
        return new IcebergTableHandle("db1", "t1");
    }

    private static long loadCount(RecordingIcebergCatalogOps ops) {
        return ops.log.stream().filter(s -> s.equals("loadTable:db1.t1")).count();
    }

    private static IcebergPartitionCache.RangeViews mvccCache() {
        return new IcebergPartitionCache.RangeViews(CatalogMetaCache.unmanaged(), Collections.emptyMap());
    }

    private static ConnectorMetadataCache<List<ConnectorPartitionInfo>> listCache() {
        return new ConnectorMetadataCache<>("iceberg", "partition_view", Collections.emptyMap());
    }

    @Test
    public void sqlCacheVersionPinsMetadataAndDetectsSchemaChangesAndRollback() {
        TwoSnap f = twoSnapshotTable();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, mvccCache());
        IcebergTableHandle first = handle().withSnapshot(f.s1, null, f.schemaId);
        IcebergTableHandle second = handle().withSnapshot(f.s2, null, f.schemaId);
        IcebergStatementScopeTest.ScopeSession session = new IcebergStatementScopeTest.ScopeSession(
                1L, "cache-query", new TestStatementScope());
        ConnectorSqlCacheVersion v1 = md.getSqlCacheVersion(session, first).orElseThrow();
        ConnectorSqlCacheVersion v2 = md.getSqlCacheVersion(session, second).orElseThrow();
        Assertions.assertNotEquals(v1.getVersion(), v2.getVersion());
        Assertions.assertEquals(f.table.snapshot(f.s1).timestampMillis(), v1.getUpdateTimeMillis());
        Assertions.assertEquals(v2.getVersion(), md.getSqlCacheVersion(session,
                handle().withSnapshot(f.s2, "branch", f.schemaId)).orElseThrow().getVersion());
        f.table.updateSchema().addColumn("extra", Types.StringType.get()).commit();
        Assertions.assertEquals(v2.getVersion(), md.getSqlCacheVersion(session, second).orElseThrow().getVersion(),
                "an existing statement must not observe a later metadata-only commit");
        IcebergStatementScopeTest.ScopeSession next = new IcebergStatementScopeTest.ScopeSession(
                1L, "next-cache-query", new TestStatementScope());
        IcebergTableHandle evolved = handle().withSnapshot(f.s2, null, f.table.schema().schemaId());
        Assertions.assertNotEquals(v2.getVersion(), md.getSqlCacheVersion(next, evolved).orElseThrow().getVersion());
        // Snapshot ids are opaque; a rollback changes the identity even when its commit time is older.
        f.table.manageSnapshots().rollbackTo(f.s1).commit();
        IcebergStatementScopeTest.ScopeSession rollback = new IcebergStatementScopeTest.ScopeSession(
                1L, "rollback-query", new TestStatementScope());
        Assertions.assertNotEquals(v2.getVersion(), md.getSqlCacheVersion(rollback,
                handle().withSnapshot(f.s1, null, f.table.schema().schemaId())).orElseThrow().getVersion());
        Assertions.assertTrue(ops.log.stream().noneMatch(entry -> entry.startsWith("listPartitions")), ops.log.toString());
    }

    @Test
    public void encryptedSqlCacheVersionIsRejectedWithoutUnwrappingKeys() {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            Table query = fixture.queryTable();
            TableMetadata source = ((HasTableOperations) query).operations().current();
            TableMetadata published = TableMetadataParser.fromJson("memory:///v3.metadata.json",
                    TableMetadataParser.toJson(source));
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = new BaseTable(new StaticTableOperations(published, query.io()) {
                @Override
                public org.apache.iceberg.encryption.EncryptionManager encryption() {
                    return query.encryption();
                }
            }, "db1.t1");
            IcebergConnectorMetadata metadata = new IcebergConnectorMetadata(ops,
                    IcebergCatalogProperties.of(Map.of("iceberg.catalog.type", "hms")),
                    EncryptedManifestFixture.verifiedContext(), new IcebergLatestSnapshotCache(0L, 1),
                    null, null, null, mvccCache(), null);
            RuntimeException error = Assertions.assertThrows(RuntimeException.class,
                    () -> metadata.getSqlCacheVersion(null, handle()));
            Assertions.assertTrue(error.getMessage().contains("Iceberg encryption [SQL_CACHE_UNAVAILABLE]"),
                    error.getMessage());
            Assertions.assertEquals(0, fixture.unwraps.get(),
                    "Rejecting cache eligibility must not depend on initializing or unwrapping a KMS key");
        }
    }

    private static List<String> mvccNames(Optional<ConnectorMvccPartitionView> view) {
        return view.get().getPartitions().stream()
                .map(ConnectorMvccPartition::getName).collect(Collectors.toList());
    }

    @Test
    public void versionTokenAndListUseThePinnedSnapshot() {
        TwoSnap f = twoSnapshotTable();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        IcebergConnectorMetadata md = metadataWithListCache(ops, listCache());
        IcebergTableHandle first = handle().withSnapshot(f.s1, null, f.schemaId);
        IcebergTableHandle second = handle().withSnapshot(f.s2, null, f.schemaId);
        IcebergStatementScopeTest.ScopeSession session = new IcebergStatementScopeTest.ScopeSession(
                1L, "version-query", new TestStatementScope());
        String firstVersion = md.getPartitionViewVersion(session, first).orElseThrow();
        Assertions.assertEquals(firstVersion, md.getPartitionViewVersion(session,
                handle().withSnapshot(f.s1, "branch-alias", f.schemaId)).orElseThrow());
        Assertions.assertNotEquals(firstVersion, md.getPartitionViewVersion(session, second).orElseThrow());
        Assertions.assertFalse(md.getPartitionViewVersion(session, handle()).isPresent());
        Assertions.assertEquals(1, md.listPartitions(session, first, Optional.empty()).size());
        Assertions.assertEquals(2, md.listPartitions(session, second, Optional.empty()).size());
        // Metadata-only evolution must change the token even without a new data snapshot.
        f.table.updateSpec().addField("id").commit();
        Assertions.assertEquals(firstVersion, md.getPartitionViewVersion(session, first).orElseThrow(),
                "an existing statement must retain its metadata generation");
        IcebergStatementScopeTest.ScopeSession next = new IcebergStatementScopeTest.ScopeSession(
                1L, "next-query", new TestStatementScope());
        Assertions.assertNotEquals(firstVersion, md.getPartitionViewVersion(next, first).orElseThrow());
        Assertions.assertFalse(md.getPartitionViewVersion(null, first).isPresent());
        Assertions.assertEquals(f.s2, f.table.currentSnapshot().snapshotId());
    }

    @Test
    public void legacyV1ManifestPathsDoNotProveSpecAttribution() throws IOException {
        Table table = legacyV1RenamedDayTable();

        Snapshot origin = table.currentSnapshot();
        ManifestFile manifest = origin.dataManifests(table.io()).get(0);
        Assertions.assertEquals(1, manifest.partitionSpecId());
        TableOperations operations = ((HasTableOperations) table).operations();
        TableMetadata published = operations.current();
        ObjectNode metadata = (ObjectNode) JsonUtil.mapper().readTree(TableMetadataParser.toJson(published));
        ObjectNode snapshot = (ObjectNode) metadata.get("snapshots").get(0);
        snapshot.remove("manifest-list");
        snapshot.putArray("manifests").add(manifest.path());
        operations.commit(published, TableMetadataParser.fromJson(metadata));
        table.refresh();
        Assertions.assertNull(table.currentSnapshot().manifestListLocation());

        ConnectorMvccPartitionView embedded = IcebergPartitionUtils.buildMvccPartitionView(table, origin.snapshotId());

        // Fast append carries the legacy path-only descriptor forward into a real v1 manifest list.
        table.updateSpec().renameField("renamed_day", "ts_day").commit();
        Assertions.assertEquals(0, table.spec().specId());
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/current.parquet", "ts_day=2024-02-01")).commit();
        Snapshot current = table.currentSnapshot();
        Assertions.assertNotNull(current.manifestListLocation());
        ManifestFile inherited = current.dataManifests(table.io()).stream()
                .filter(file -> file.path().equals(manifest.path())).findFirst().orElseThrow();
        Assertions.assertEquals(0, inherited.partitionSpecId());
        Assertions.assertNull(inherited.existingFilesCount());
        ConnectorMvccPartitionView listed = IcebergPartitionUtils.buildMvccPartitionView(table, current.snapshotId());

        Assertions.assertAll(
                () -> Assertions.assertEquals(List.of("ts_day=19724"), mvccNames(Optional.of(embedded))),
                () -> Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN),
                        embedded.getPartitions().stream().map(ConnectorMvccPartition::getRowCount).toList()),
                () -> Assertions.assertEquals(List.of("ts_day=19724", "ts_day=19754"), mvccNames(Optional.of(listed))),
                () -> Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN),
                        listed.getPartitions().stream().map(ConnectorMvccPartition::getRowCount).toList()));
    }

    @Test
    public void countedLegacyV1ManifestKeepsUnknownBoundsAfterUpgrade() throws IOException {
        Table table = legacyV1RenamedDayTable();

        Snapshot original = table.currentSnapshot();
        ManifestFile originalManifest = original.dataManifests(table.io()).get(0);
        Assertions.assertEquals(1, originalManifest.partitionSpecId());
        // Iceberg 0.7 wrote file counts with the synthetic spec 0 but did not record row totals.
        String legacyList = copyV1ListWithSyntheticSpec(table.io(), original, false);
        replaceSnapshotManifestList(table, legacyList);
        ConnectorMvccPartitionView legacy = IcebergPartitionUtils.buildMvccPartitionView(table, original.snapshotId());

        table.updateProperties().set(TableProperties.FORMAT_VERSION, "2").commit();
        ConnectorMvccPartitionView upgradedLegacy = IcebergPartitionUtils.buildMvccPartitionView(
                table, original.snapshotId());

        // A new v2 list requires row totals. Include them in the old list for the copy-forward case.
        String copyForwardList = copyV1ListWithSyntheticSpec(table.io(), original, true);
        replaceSnapshotManifestList(table, copyForwardList);
        table.updateSpec().renameField("renamed_day", "ts_day").commit();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/new.parquet", "ts_day=2024-02-01")).commit();
        Snapshot upgraded = table.currentSnapshot();
        Assertions.assertTrue(upgraded.sequenceNumber() > 0);
        ManifestFile inherited = upgraded.dataManifests(table.io()).stream()
                .filter(manifest -> manifest.path().equals(originalManifest.path())).findFirst().orElseThrow();
        Assertions.assertEquals(0, inherited.partitionSpecId());
        Assertions.assertEquals(0, inherited.sequenceNumber());
        Assertions.assertEquals(1, inherited.addedFilesCount());
        Assertions.assertEquals(0, inherited.existingFilesCount());
        Assertions.assertEquals(0, inherited.deletedFilesCount());
        ConnectorMvccPartitionView modern = IcebergPartitionUtils.buildMvccPartitionView(table, upgraded.snapshotId());

        Assertions.assertAll(
                () -> Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN),
                        legacy.getPartitions().stream().map(ConnectorMvccPartition::getRowCount).toList()),
                () -> Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN),
                        upgradedLegacy.getPartitions().stream().map(ConnectorMvccPartition::getRowCount).toList()),
                () -> Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN),
                        modern.getPartitions().stream().map(ConnectorMvccPartition::getRowCount).toList()));
    }

    private static String copyV1ListWithSyntheticSpec(FileIO io, Snapshot snapshot, boolean keepRowTotals)
            throws IOException {
        String originalList = snapshot.manifestListLocation();
        String copy = originalList + (keepRowTotals ? ".with-rows.avro" : ".without-rows.avro");
        try (DataFileStream<GenericRecord> reader = new DataFileStream<>(
                    io.newInputFile(originalList).newStream(), new GenericDatumReader<>());
                DataFileWriter<GenericRecord> writer = new DataFileWriter<>(new GenericDatumWriter<>())) {
            writer.create(reader.getSchema(), io.newOutputFile(copy).create());
            GenericRecord descriptor = reader.next();
            descriptor.put("partition_spec_id", 0);
            if (!keepRowTotals) {
                descriptor.put("added_rows_count", null);
                descriptor.put("existing_rows_count", null);
                descriptor.put("deleted_rows_count", null);
            }
            writer.append(descriptor);
        }
        return copy;
    }

    private static void replaceSnapshotManifestList(Table table, String manifestList) throws IOException {
        TableOperations operations = ((HasTableOperations) table).operations();
        TableMetadata published = operations.current();
        ObjectNode metadata = (ObjectNode) JsonUtil.mapper().readTree(TableMetadataParser.toJson(published));
        ObjectNode snapshot = (ObjectNode) metadata.get("snapshots").get(0);
        snapshot.put("manifest-list", manifestList);
        operations.commit(published, TableMetadataParser.fromJson(metadata));
        table.refresh();
    }

    private static Table legacyV1RenamedDayTable() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec day = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(id, PARTITIONED_SCHEMA, day, Map.of(TableProperties.FORMAT_VERSION, "1"));
        table.updateSpec().renameField("ts_day", "renamed_day").commit();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/legacy.parquet", "renamed_day=2024-01-02"))
                .commit();
        return table;
    }

    @Test
    public void refsOnlyPartitionScanReusesTheManifestListAfterLoadingHistory() {
        assertRefsOnlyPartitionScanReusesManifestList(false);
    }

    @Test
    public void refsOnlyPartitionScanReusesTheManifestListWhenHistoryLoadsBeforeManifestPlanning() {
        assertRefsOnlyPartitionScanReusesManifestList(true);
    }

    private static void assertRefsOnlyPartitionScanReusesManifestList(boolean loadHistoryBeforeManifestPlanning) {
        TwoSnap f = twoSnapshotTable();
        TableMetadata published = ((HasTableOperations) f.table).operations().current();
        String metadataJson = TableMetadataParser.toJson(published);
        TableMetadata full = TableMetadataParser.fromJson(metadataJson);
        List<Snapshot> allSnapshots = full.snapshots();
        AtomicInteger opens = new AtomicInteger();
        AtomicInteger historyLoads = new AtomicInteger();
        TableMetadata refsOnly = TableMetadata.buildFrom(TableMetadata.buildFrom(published)
                        .suppressHistoricalSnapshots().build())
                .withMetadataLocation(published.metadataFileLocation())
                .setSnapshotsSupplier(() -> {
                    Assertions.assertEquals(loadHistoryBeforeManifestPlanning ? 0 : 1, opens.get(),
                            "manifest list opens at the point when history is loaded");
                    historyLoads.incrementAndGet();
                    return allSnapshots;
                })
                .discardChanges()
                .build();

        Snapshot beforePlanning = refsOnly.currentSnapshot();
        FileIO io = withInputStreamHook(f.table.io(), beforePlanning.manifestListLocation(), stream -> {
            opens.incrementAndGet();
            return stream;
        });
        Snapshot selected = loadHistoryBeforeManifestPlanning
                ? loadHistoryAtScanStart(beforePlanning, () -> refsOnly.snapshot(f.s1)) : beforePlanning;
        Table table = new BaseTable(new StaticTableOperations(refsOnly, io), f.table.name()) {
            @Override
            public Snapshot snapshot(long snapshotId) {
                Snapshot snapshot = super.snapshot(snapshotId);
                return snapshot == beforePlanning ? selected : snapshot;
            }
        };
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, f.s2);

        Assertions.assertEquals(1, historyLoads.get(), "resolve the unreferenced S1 snapshot once");
        Assertions.assertNotSame(beforePlanning, refsOnly.snapshot(f.s2), "history loading replaces S2");
        Assertions.assertEquals(1, opens.get(), "use the list already read by PARTITIONS");
        Assertions.assertEquals(List.of(1L, 1L),
                view.getPartitions().stream().map(ConnectorMvccPartition::getRowCount).toList());
    }

    private static Snapshot loadHistoryAtScanStart(Snapshot snapshot, Runnable loadHistory) {
        // SnapshotScan.planFiles reads the timestamp after the caller captures the snapshot and before
        // PARTITIONS looks up the snapshot for manifest enumeration. Load history in that window.
        return Snapshot.class.cast(Proxy.newProxyInstance(Snapshot.class.getClassLoader(),
                new Class<?>[] {Snapshot.class}, (proxy, method, args) -> {
                    if (method.getName().equals("timestampMillis")) {
                        loadHistory.run();
                    }
                    return method.invoke(snapshot, args);
                }));
    }

    @Test
    public void mixedSpecsKeepManifestBoundsAcrossCacheEviction() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec day = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(id, PARTITIONED_SCHEMA, day);
        table.newFastAppend().appendFile(DataFiles.builder(day).withPath("s3://b/day.parquet")
                .withFileSizeInBytes(100).withRecordCount(100).withPartitionPath("ts_day=2024-01-02")
                .withFormat(FileFormat.PARQUET).build()).commit();
        long origin = table.currentSnapshot().snapshotId();
        table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
        table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath("s3://b/month.parquet")
                .withFileSizeInBytes(100).withRecordCount(10).withPartitionPath("ts_month=648")
                .withFormat(FileFormat.PARQUET).build())
                .appendFile(dayFile(table.spec(), "s3://b/february.parquet", "ts_month=649")).commit();

        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = catalog.loadTable(id);
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        IcebergPartitionCache.RangeViews derived = mvccCache();
        IcebergConnectorMetadata md = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), null, raw, null, derived, null);
        long snapshotId = table.currentSnapshot().snapshotId();
        int schemaId = table.schema().schemaId();
        int specId = table.spec().specId();
        IcebergTableHandle pinned = handle().withSnapshot(snapshotId, null, schemaId);
        IcebergStatementScopeTest.ScopeSession before = new IcebergStatementScopeTest.ScopeSession(
                1L, "before-expiry", new TestStatementScope());
        String beforeVersion = md.getPartitionViewVersion(before, pinned).orElseThrow();
        ConnectorMvccPartitionView beforeView = md.getMvccPartitionView(before, pinned).orElseThrow();
        Assertions.assertEquals(List.of("ts_month=648", "ts_month=649"), mvccNames(Optional.of(beforeView)));
        // The month manifest covers both months, so its 11 rows contribute to each bound.
        // The historical day manifest contributes only to January's enclosing range.
        Assertions.assertEquals(List.of(111L, 11L),
                beforeView.getPartitions().stream().map(ConnectorMvccPartition::getRowCount).toList());
        // A historical snapshot whose manifests all belong to spec 0 still has a proven bound.
        IcebergTableHandle historical = handle().withSnapshot(origin, null, schemaId);
        Assertions.assertEquals(100, IcebergPartitionUtils.buildMvccPartitionView(ops.table,
                historical.getSnapshotId()).getPartitions().get(0).getRowCount());
        Assertions.assertEquals(1, raw.loadCountForTest());

        table.expireSnapshots().expireSnapshotId(origin).cleanExpiredFiles(false).commit();
        ops.table = catalog.loadTable(id);
        Assertions.assertEquals(snapshotId, ops.table.currentSnapshot().snapshotId());
        Assertions.assertEquals(schemaId, ops.table.schema().schemaId());
        Assertions.assertEquals(specId, ops.table.spec().specId());
        Assertions.assertNull(ops.table.snapshot(origin));
        IcebergStatementScopeTest.ScopeSession after = new IcebergStatementScopeTest.ScopeSession(
                1L, "after-expiry", new TestStatementScope());
        String afterVersion = md.getPartitionViewVersion(after, pinned).orElseThrow();
        Assertions.assertNotEquals(beforeVersion, afterVersion);
        Assertions.assertSame(beforeView, md.getMvccPartitionView(before, pinned).orElseThrow());

        ConnectorMvccPartitionView warm = md.getMvccPartitionView(after, pinned).orElseThrow();
        Assertions.assertNotSame(beforeView, warm, "a different metadata generation must reload both caches");
        Assertions.assertEquals(2, raw.loadCountForTest());

        derived.invalidateTable("db1", "t1");
        raw.invalidate(id);
        ConnectorMvccPartitionView cold = md.getMvccPartitionView(after, pinned).orElseThrow();
        Assertions.assertEquals(afterVersion, md.getPartitionViewVersion(after, pinned).orElseThrow());
        Assertions.assertEquals(mvccNames(Optional.of(warm)), mvccNames(Optional.of(cold)));
        for (int i = 0; i < warm.getPartitions().size(); i++) {
            ConnectorMvccPartition warmPartition = warm.getPartitions().get(i);
            ConnectorMvccPartition coldPartition = cold.getPartitions().get(i);
            Assertions.assertEquals(warmPartition.getLowerBound(), coldPartition.getLowerBound());
            Assertions.assertEquals(warmPartition.getUpperBound(), coldPartition.getUpperBound());
            Assertions.assertEquals(warmPartition.getRowCount(), coldPartition.getRowCount());
        }
    }

    @Test
    public void listingDoesNotBuildRangeStatisticsOrPopulateTheirCache() {
        TwoSnap f = twoSnapshotTable();
        Snapshot snapshot = f.table.snapshot(f.s2);
        AtomicInteger listLookups = new AtomicInteger();
        Snapshot counted = Snapshot.class.cast(Proxy.newProxyInstance(Snapshot.class.getClassLoader(),
                new Class<?>[] {Snapshot.class}, (proxy, method, args) -> {
                    if (method.getName().equals("allManifests")) {
                        listLookups.incrementAndGet();
                    }
                    return method.invoke(snapshot, args);
                }));
        BaseTable table = new BaseTable(((HasTableOperations) f.table).operations(), f.table.name()) {
            @Override
            public Snapshot snapshot(long id) {
                return id == f.s2 ? counted : super.snapshot(id);
            }
        };
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        IcebergPartitionCache cache = new IcebergPartitionCache(3600, 10);
        Assertions.assertEquals(2, IcebergPartitionUtils.listPartitions(table, id, cache).size());
        Assertions.assertEquals(2, IcebergPartitionUtils.listPartitionNames(table, id, cache).size());
        Assertions.assertEquals(1, listLookups.get(), "listing only reads the metadata required by PARTITIONS");

        Assertions.assertEquals(List.of(1L, 1L), rowCounts(
                IcebergPartitionUtils.buildMvccPartitionView(table, f.s2, id, cache)));
        Assertions.assertEquals(3, listLookups.get(),
                "the RANGE loader consults summaries on the same snapshot that planned PARTITIONS");
        Assertions.assertEquals(2, cache.loadCountForTest(), "LIST and pinned RANGE have distinct cached values");
        Assertions.assertEquals(List.of(1L, 1L), rowCounts(
                IcebergPartitionUtils.buildMvccPartitionView(table, f.s2, id, cache)));
        Assertions.assertEquals(3, listLookups.get(), "a cache hit does not consult summaries again");
    }

    @Test
    public void metadataOnlyUpgradeFencesRawAndDerivedRangeCaches() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:///warehouse"));
        catalog.createNamespace(Namespace.of("db1"));
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(id, PARTITIONED_SCHEMA, spec,
                Map.of(TableProperties.FORMAT_VERSION, "3"));
        table.newFastAppend().appendFile(dayFile(spec, "s3://b/jan.parquet", "ts_day=2024-01-31")).commit();
        table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/feb.parquet", "ts_month=649")).commit();

        long snapshotId = table.currentSnapshot().snapshotId();
        int schemaId = table.schema().schemaId();
        int specId = table.spec().specId();
        IcebergTableHandle pin = handle().withSnapshot(snapshotId, null, schemaId);
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        IcebergPartitionCache.RangeViews derived = mvccCache();
        IcebergConnectorMetadata md = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), null, raw, null, derived, null);
        ops.table = catalog.loadTable(id);
        String v3 = md.getPartitionViewVersion(scope("v3"), pin).orElseThrow();
        Assertions.assertEquals(List.of(1L, 1L), rowCounts(md.getMvccPartitionView(null, pin).orElseThrow()));

        table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
        ops.table = catalog.loadTable(id);
        Assertions.assertEquals(snapshotId, ops.table.currentSnapshot().snapshotId());
        Assertions.assertEquals(schemaId, ops.table.schema().schemaId());
        Assertions.assertEquals(specId, ops.table.spec().specId());
        Assertions.assertNotEquals(v3, md.getPartitionViewVersion(scope("v4"), pin).orElseThrow());

        List<Long> unknown = List.of(ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN);
        Assertions.assertEquals(unknown, rowCounts(md.getMvccPartitionView(null, pin).orElseThrow()),
                "a warm v3 derived view cannot serve v4");
        derived.invalidateTable("db1", "t1");
        Assertions.assertEquals(unknown, rowCounts(md.getMvccPartitionView(null, pin).orElseThrow()),
                "a warm raw cache must select v4 statistics when the derived entry is absent");
        raw.invalidate(id);
        Assertions.assertEquals(unknown, rowCounts(md.getMvccPartitionView(null, pin).orElseThrow()),
                "the v4 derived hit agrees after clearing the raw cache");
        derived.invalidateTable("db1", "t1");
        Assertions.assertEquals(unknown, rowCounts(md.getMvccPartitionView(null, pin).orElseThrow()),
                "the fully cold v4 result agrees");
    }

    @Test
    public void deferredMixedSpecHistoryNeverSuppliesBoundsOrAVersion() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec month = PartitionSpec.builderFor(PARTITIONED_SCHEMA).month("ts").build();
        Table table = catalog.createTable(id, PARTITIONED_SCHEMA, month);
        table.newFastAppend().appendFile(dayFile(month, "s3://b/month.parquet", "ts_month=648")).commit();
        long origin = table.currentSnapshot().snapshotId();
        table.updateSpec().removeField("ts_month").addField(Expressions.day("ts")).commit();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/day.parquet", "ts_day=2024-01-02"))
                .commit();

        TableMetadata published = ((HasTableOperations) table).operations().current();
        List<Snapshot> retained = TableMetadataParser.fromJson(TableMetadataParser.toJson(published)).snapshots();
        long pinned = table.currentSnapshot().snapshotId();
        IcebergTableHandle handle = handle().withSnapshot(pinned, null, table.schema().schemaId());
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, mvccCache());
        List<ConnectorMvccPartition> before = deferredView(md, ops, table, published, retained, handle, origin);
        List<Snapshot> expired = retained.stream().filter(snapshot -> snapshot.snapshotId() != origin).toList();
        List<ConnectorMvccPartition> after = deferredView(md, ops, table, published, expired, handle, origin);
        Assertions.assertEquals(1, before.size());
        Assertions.assertEquals(before.get(0).getLowerBound(), after.get(0).getLowerBound());
        Assertions.assertEquals(before.get(0).getUpperBound(), after.get(0).getUpperBound());
        Assertions.assertEquals(ConnectorPartitionInfo.UNKNOWN, before.get(0).getRowCount());
        Assertions.assertEquals(ConnectorPartitionInfo.UNKNOWN, after.get(0).getRowCount());
    }

    private static List<ConnectorMvccPartition> deferredView(IcebergConnectorMetadata md,
            RecordingIcebergCatalogOps ops, Table table, TableMetadata published, List<Snapshot> history,
            IcebergTableHandle handle, long origin) {
        TableMetadata partial = TableMetadata.buildFrom(TableMetadata.buildFrom(published)
                        .suppressHistoricalSnapshots().build())
                .withMetadataLocation(published.metadataFileLocation())
                .setSnapshotsSupplier(() -> history)
                .discardChanges()
                .build();
        StaticTableOperations operations = new StaticTableOperations(partial, table.io());
        ops.table = new BaseTable(new IcebergSnapshotTableOperations(operations, partial), table.name());
        // Hydrate before the partition calls. The original REFS provenance must survive hydration.
        Assertions.assertEquals(history.stream().anyMatch(snapshot -> snapshot.snapshotId() == origin),
                ops.table.snapshot(origin) != null);
        IcebergStatementScopeTest.ScopeSession session = scope("refs");
        Assertions.assertTrue(md.getPartitionViewVersion(session, handle).isEmpty());
        return md.getMvccPartitionView(session, handle).orElseThrow().getPartitions();
    }

    private static IcebergStatementScopeTest.ScopeSession scope(String label) {
        return new IcebergStatementScopeTest.ScopeSession(1L, label, new TestStatementScope());
    }

    private static List<Long> rowCounts(ConnectorMvccPartitionView view) {
        return view.getPartitions().stream().map(ConnectorMvccPartition::getRowCount).toList();
    }

    @Test
    public void manifestCloseFailureDoesNotCacheEmptyPartitionView() {
        TwoSnap f = twoSnapshotTable();
        String manifest = f.table.currentSnapshot().dataManifests(f.table.io()).get(0).path();
        IOException closeFailure = new IOException("injected Iceberg manifest close failure");
        AtomicBoolean failOnce = new AtomicBoolean(true);
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = new BaseTable(new StaticTableOperations(((BaseTable) f.table).operations().current(),
                manifestCloseFailingIO(f.table.io(), manifest, failOnce, closeFailure)), f.table.name());
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        IcebergConnectorMetadata md = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), null, raw, null, mvccCache(), null);
        IcebergTableHandle pinned = handle().withSnapshot(f.s2, null, f.schemaId);
        IcebergStatementScopeTest.ScopeSession session = new IcebergStatementScopeTest.ScopeSession(
                1L, "manifest-close", new TestStatementScope());
        String version = md.getPartitionViewVersion(session, pinned).orElseThrow();

        RuntimeException error = Assertions.assertThrows(RuntimeException.class,
                () -> md.getMvccPartitionView(session, pinned));
        Assertions.assertTrue(ExceptionUtils.getThrowableList(error).contains(closeFailure), error::toString);
        Assertions.assertEquals(0, raw.size());

        ConnectorMvccPartitionView recovered = md.getMvccPartitionView(session, pinned).orElseThrow();
        Assertions.assertEquals(version, md.getPartitionViewVersion(session, pinned).orElseThrow());
        Assertions.assertEquals(List.of(1L, 1L), recovered.getPartitions().stream()
                .map(ConnectorMvccPartition::getRowCount).collect(Collectors.toList()));
        Assertions.assertEquals(1, raw.size());
        Assertions.assertSame(recovered, md.getMvccPartitionView(session, pinned).orElseThrow());
    }

    private static FileIO manifestCloseFailingIO(FileIO delegate, String manifest, AtomicBoolean failOnce,
            IOException closeFailure) {
        return withInputStreamHook(delegate, manifest, stream -> new SeekableInputStream() {
            @Override
            public int read() throws IOException {
                return stream.read();
            }

            @Override
            public int read(byte[] bytes, int offset, int length) throws IOException {
                return stream.read(bytes, offset, length);
            }

            @Override
            public long getPos() throws IOException {
                return stream.getPos();
            }

            @Override
            public void seek(long position) throws IOException {
                stream.seek(position);
            }

            @Override
            public void close() throws IOException {
                stream.close();
                if (failOnce.compareAndSet(true, false)) {
                    throw closeFailure;
                }
            }
        });
    }

    private static FileIO withInputStreamHook(FileIO delegate, String observedPath,
            UnaryOperator<SeekableInputStream> hook) {
        return new FileIO() {
            @Override
            public Map<String, String> properties() {
                return Map.of(CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "false");
            }

            @Override
            public InputFile newInputFile(String path) {
                InputFile input = delegate.newInputFile(path);
                if (!observedPath.equals(path)) {
                    return input;
                }
                return new InputFile() {
                    @Override
                    public long getLength() {
                        return input.getLength();
                    }

                    @Override
                    public String location() {
                        return input.location();
                    }

                    @Override
                    public boolean exists() {
                        return input.exists();
                    }

                    @Override
                    public SeekableInputStream newStream() {
                        return hook.apply(input.newStream());
                    }
                };
            }

            @Override
            public OutputFile newOutputFile(String path) {
                return delegate.newOutputFile(path);
            }

            @Override
            public void deleteFile(String path) {
                delegate.deleteFile(path);
            }
        };
    }

    @Test
    public void derivedViewWeightsIncludeTailAtEveryPosition() {
        ConnectorTableKey key = new ConnectorTableKey("db", "table", 1L, 1L);
        String large = "x".repeat(1024 * 1024);
        long listBaseline = 0L;
        long mvccBaseline = 0L;
        for (int position : new int[] {-1, 0, 333, 998, 999}) {
            List<ConnectorPartitionInfo> listView = new ArrayList<>();
            List<ConnectorMvccPartition> mvccPartitions = new ArrayList<>();
            for (int index = 0; index < 1000; index++) {
                String value = index == position ? large : "x";
                listView.add(new ConnectorPartitionInfo("p=" + value,
                        Collections.singletonMap("p", value), Collections.emptyMap(),
                        Collections.singletonList(value), Collections.emptyList()));
                mvccPartitions.add(new ConnectorMvccPartition("p=" + value,
                        Collections.singletonList(value), Collections.singletonList(value), 1L));
            }
            long listBytes = IcebergCacheSizeEstimator.estimatePartitionInfoViewEntry(key, listView).getBytes();
            long mvccBytes = IcebergCacheSizeEstimator.estimateMvccPartitionViewEntry(
                    new IcebergPartitionCache.Key(TableIdentifier.of("db", "table"), 1L, 1, 1),
                    new ConnectorMvccPartitionView(ConnectorMvccPartitionView.Style.RANGE,
                            ConnectorMvccPartitionView.Freshness.SNAPSHOT_ID, mvccPartitions, 1L)).getBytes();
            if (position == -1) {
                listBaseline = listBytes;
                mvccBaseline = mvccBytes;
            } else {
                long nameGrowth = JvmSizeUtils.stringSize("p=" + large) - JvmSizeUtils.stringSize("p=x");
                long valueGrowth = JvmSizeUtils.stringSize(large) - JvmSizeUtils.stringSize("x");
                Assertions.assertEquals(listBaseline + nameGrowth + valueGrowth, listBytes);
                Assertions.assertEquals(mvccBaseline + nameGrowth + 2 * valueGrowth, mvccBytes);
            }
        }
    }

    @Test
    public void largePartitionViewsCanBeEstimatedWithoutTheReflectiveVisitLimit() {
        List<ConnectorPartitionInfo> listView = new ArrayList<>();
        List<ConnectorMvccPartition> mvccPartitions = new ArrayList<>();
        for (int index = 0; index < 20_000; index++) {
            String value = Integer.toString(index);
            listView.add(new ConnectorPartitionInfo("p=" + value,
                    Collections.singletonMap("p", value), Collections.emptyMap(),
                    Collections.singletonList(value), Collections.emptyList()));
            mvccPartitions.add(new ConnectorMvccPartition(
                    "p=" + value, Collections.singletonList(value),
                    Collections.singletonList(value), index));
        }
        ConnectorTableKey key = new ConnectorTableKey("db", "table", 1L, 1L);
        ConnectorMvccPartitionView mvccView = new ConnectorMvccPartitionView(
                ConnectorMvccPartitionView.Style.RANGE,
                ConnectorMvccPartitionView.Freshness.SNAPSHOT_ID, mvccPartitions, 1L);

        Assertions.assertTrue(IcebergCacheSizeEstimator.estimatePartitionInfoViewEntry(
                key, listView).isComplete());
        Assertions.assertTrue(IcebergCacheSizeEstimator.estimateMvccPartitionViewEntry(
                new IcebergPartitionCache.Key(TableIdentifier.of("db", "table"), 1L, 1, 1), mvccView).isComplete());
    }

    // ---------------------------------------------------------------------
    // getMvccPartitionView
    // ---------------------------------------------------------------------

    @Test
    public void getMvccPartitionViewCachesDerivedViewAcrossQueries() {
        // WHY: cache A must memoize the BUILT MVCC view keyed by snapshot/schema/spec generation, so a repeated
        // query on the same generation skips the derived rebuild. Resolving the live table is still required to
        // detect spec-only commits that do not change snapshot/schema ids.
        TwoSnap f = twoSnapshotTable();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        IcebergPartitionCache.RangeViews cache = mvccCache();
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, cache);

        Optional<ConnectorMvccPartitionView> first = md.getMvccPartitionView(null, handle());
        Optional<ConnectorMvccPartitionView> second = md.getMvccPartitionView(null, handle());

        Assertions.assertEquals(java.util.Arrays.asList("ts_day=100", "ts_day=101"), mvccNames(first));
        Assertions.assertEquals(mvccNames(first), mvccNames(second), "the cached view is returned verbatim");
        Assertions.assertSame(first.orElseThrow(), second.orElseThrow(),
                "a cache hit must return the same derived view instance");
        Assertions.assertEquals(2, loadCount(ops), "each lookup must resolve the live spec generation");
    }

    @Test
    public void getMvccPartitionViewDifferentSnapshotReEnumerates() {
        // WHY: pinning a different snapshot id yields a different cache key (time-travel must not serve another
        // snapshot's view), so each pin re-enumerates. MUTATION: keying on (db,table) only -> the S1 view would be
        // served for the S2 pin -> names/loadCount below red.
        TwoSnap f = twoSnapshotTable();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, mvccCache());

        IcebergTableHandle atS1 = handle().withSnapshot(f.s1, null, f.schemaId);
        IcebergTableHandle atS2 = handle().withSnapshot(f.s2, null, f.schemaId);
        List<String> namesS1 = mvccNames(md.getMvccPartitionView(null, atS1));
        List<String> namesS2 = mvccNames(md.getMvccPartitionView(null, atS2));

        Assertions.assertEquals(Collections.singletonList("ts_day=100"), namesS1);
        Assertions.assertEquals(java.util.Arrays.asList("ts_day=100", "ts_day=101"), namesS2);
        Assertions.assertEquals(2, loadCount(ops), "distinct snapshot keys must each enumerate");
    }

    @Test
    public void getMvccPartitionViewInvalidateTableForcesReEnumeration() {
        // WHY: REFRESH TABLE (Connector.invalidateTable -> cache.invalidateTable) must drop the cached view so the
        // next query re-enumerates live. MUTATION: invalidateTable not wired -> the second call hits the stale
        // entry -> loadCount stays 1 -> red.
        TwoSnap f = twoSnapshotTable();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        IcebergPartitionCache.RangeViews cache = mvccCache();
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, cache);

        md.getMvccPartitionView(null, handle());
        cache.invalidateTable("db1", "t1");
        md.getMvccPartitionView(null, handle());
        Assertions.assertEquals(2, loadCount(ops), "invalidateTable must force a re-enumeration");
    }

    @Test
    public void getMvccPartitionViewNullCacheEnumeratesEveryCall() {
        // The session=user analogue at the metadata level: a null cache (IcebergConnector passes null under
        // iceberg.rest.session=user) means compute directly every call -> loadTable on every query (no cross-query
        // sharing). MUTATION: defaulting to a shared cache when null was intended -> loadCount 1 -> red.
        TwoSnap f = twoSnapshotTable();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, null);
        md.getMvccPartitionView(null, handle());
        md.getMvccPartitionView(null, handle());
        Assertions.assertEquals(2, loadCount(ops), "a null (disabled) cache must re-enumerate every call");
    }

    @Test
    public void getMvccPartitionViewSpecOnlyCommitDoesNotReuseDerivedView() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        PartitionSpec daySpec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), PARTITIONED_SCHEMA, daySpec,
                Collections.singletonMap("format-version", "2"));
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, mvccCache());

        ConnectorMvccPartitionView before = md.getMvccPartitionView(null, handle()).orElseThrow();
        table.updateSpec().removeField("ts_day").addField("id").commit();
        ops.table = catalog.loadTable(TableIdentifier.of("db1", "t1"));
        ConnectorMvccPartitionView after = md.getMvccPartitionView(null, handle()).orElseThrow();

        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, before.getStyle());
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED, after.getStyle(),
                "a spec-only commit must not reuse the preceding derived partition view");
    }

    @Test
    public void resolvedEmptyPartitionViewIgnoresConcurrentFirstAppend() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), PARTITIONED_SCHEMA, spec);
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, null);
        ConnectorMvccSnapshot emptyPin = md.beginQuerySnapshot(null, handle()).orElseThrow();

        table.newAppend().appendFile(
                dayFile(spec, "s3://b/db1/t1/concurrent.parquet", "ts_day=1970-04-11")).commit();
        ops.table = catalog.loadTable(TableIdentifier.of("db1", "t1"));
        ConnectorTableHandle resolvedEmpty = md.applySnapshot(null, handle(), emptyPin);

        ConnectorMvccPartitionView view = md.getMvccPartitionView(null, resolvedEmpty).orElseThrow();

        // Data rows and freshness must describe the same query-begin generation after the first append.
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle());
        Assertions.assertTrue(view.getPartitions().isEmpty());
        Assertions.assertEquals(0L, view.getNewestUpdateMonotonicMarker());
    }

    @Test
    public void resolvedEmptyIdentityPartitionIgnoresConcurrentFirstAppend() {
        assertResolvedEmptyNonRangeIgnoresConcurrentFirstAppend(
                PartitionSpec.builderFor(PARTITIONED_SCHEMA).identity("id").build(), "id=7");
    }

    @Test
    public void resolvedEmptyBucketPartitionIgnoresConcurrentFirstAppend() {
        assertResolvedEmptyNonRangeIgnoresConcurrentFirstAppend(
                PartitionSpec.builderFor(PARTITIONED_SCHEMA).bucket("id", 8).build(), "id_bucket=0");
    }

    @Test
    public void resolvedEmptyPartitionStyleSurvivesConcurrentSpecEvolution() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        PartitionSpec daySpec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), PARTITIONED_SCHEMA, daySpec);
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, null);
        ConnectorMvccSnapshot emptyPin = md.beginQuerySnapshot(null, handle()).orElseThrow();

        table.updateSpec().removeField("ts_day").addField("id").commit();
        ops.table = catalog.loadTable(TableIdentifier.of("db1", "t1"));
        ConnectorTableHandle pinnedHandle = md.applySnapshot(null, handle(), emptyPin);
        ConnectorMvccPartitionView view = md.getMvccPartitionView(null, pinnedHandle).orElseThrow();

        Assertions.assertEquals(ConnectorMvccPartitionView.Style.RANGE, view.getStyle(),
                "an empty pin must retain the partition eligibility resolved at query begin");
        Assertions.assertTrue(view.getPartitions().isEmpty());
    }

    private static void assertResolvedEmptyNonRangeIgnoresConcurrentFirstAppend(
            PartitionSpec spec, String partitionPath) {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), PARTITIONED_SCHEMA, spec);
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, null);
        ConnectorMvccSnapshot emptyPin = md.beginQuerySnapshot(null, handle()).orElseThrow();

        table.newAppend().appendFile(
                dayFile(spec, "s3://b/db1/t1/concurrent.parquet", partitionPath)).commit();
        ops.table = catalog.loadTable(TableIdentifier.of("db1", "t1"));
        ConnectorTableHandle pinnedHandle = md.applySnapshot(null, handle(), emptyPin);

        ConnectorMvccPartitionView view = md.getMvccPartitionView(null, pinnedHandle).orElseThrow();
        Assertions.assertEquals(ConnectorMvccPartitionView.Style.UNPARTITIONED, view.getStyle());
        Assertions.assertTrue(view.getPartitions().isEmpty());
        Assertions.assertTrue(md.listPartitions(null, pinnedHandle, Optional.empty()).isEmpty(),
                "partition listing must preserve the same empty generation as the data scan");
    }

    // ---------------------------------------------------------------------
    // listPartitions
    // ---------------------------------------------------------------------

    @Test
    public void listPartitionsCachesDerivedListAcrossQueries() {
        // WHY: the empty-filter pruning path must memoize the built partition-info list while resolving the live
        // table on every lookup to detect spec-only commits.
        TwoSnap f = twoSnapshotTable();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        ConnectorMetadataCache<List<ConnectorPartitionInfo>> cache = listCache();
        IcebergConnectorMetadata md = metadataWithListCache(ops, cache);

        List<ConnectorPartitionInfo> first = md.listPartitions(null, handle(), Optional.empty());
        List<ConnectorPartitionInfo> second = md.listPartitions(null, handle(), Optional.empty());

        List<String> names = first.stream().map(ConnectorPartitionInfo::getPartitionName).collect(Collectors.toList());
        Assertions.assertEquals(java.util.Arrays.asList("ts_day=100", "ts_day=101"), names);
        Assertions.assertEquals(names,
                second.stream().map(ConnectorPartitionInfo::getPartitionName).collect(Collectors.toList()));
        Assertions.assertSame(first, second, "a cache hit must return the same derived list instance");
        Assertions.assertEquals(2, loadCount(ops), "each lookup must resolve the live spec generation");
    }

    @Test
    public void listPartitionsWithFilterBypassesCache() {
        // WHY: only the empty-filter pruning path is cached; a non-empty filter must BYPASS the cache and compute
        // directly (the pruning path always passes Optional.empty()). MUTATION: caching regardless of filter ->
        // the second filtered call hits -> loadCount 1 + cache.size 1 -> red.
        TwoSnap f = twoSnapshotTable();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        ConnectorMetadataCache<List<ConnectorPartitionInfo>> cache = listCache();
        IcebergConnectorMetadata md = metadataWithListCache(ops, cache);

        ConnectorExpression filter = Collections::emptyList; // any non-empty filter
        md.listPartitions(null, handle(), Optional.of(filter));
        md.listPartitions(null, handle(), Optional.of(filter));
        Assertions.assertEquals(2, loadCount(ops), "a present filter must bypass the cache (compute every call)");
        // A bypassed call must also NOT populate the cache: a following empty-filter (pruning) call must MISS
        // (loadCount 3), not be served from a filtered-populated entry.
        md.listPartitions(null, handle(), Optional.empty());
        Assertions.assertEquals(3, loadCount(ops), "the empty-filter call must miss (filtered calls never populate)");
    }

    @Test
    public void listPartitionsInvalidateAllForcesReEnumeration() {
        // WHY: REFRESH CATALOG (Connector.invalidateAll -> cache.invalidateAll) must drop the cached list.
        // MUTATION: invalidateAll not wired -> the second call hits -> loadCount stays 1 -> red.
        TwoSnap f = twoSnapshotTable();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        ConnectorMetadataCache<List<ConnectorPartitionInfo>> cache = listCache();
        IcebergConnectorMetadata md = metadataWithListCache(ops, cache);

        md.listPartitions(null, handle(), Optional.empty());
        cache.invalidateAll();
        md.listPartitions(null, handle(), Optional.empty());
        Assertions.assertEquals(2, loadCount(ops), "invalidateAll must force a re-enumeration");
    }

    @Test
    public void listPartitionsSpecOnlyCommitDoesNotReuseDerivedList() {
        TwoSnap f = twoSnapshotTable();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        IcebergConnectorMetadata md = metadataWithListCache(ops, listCache());

        Assertions.assertEquals(2, md.listPartitions(null, handle(), Optional.empty()).size());
        f.table.updateSpec().removeField("ts_day").commit();
        Assertions.assertTrue(md.listPartitions(null, handle(), Optional.empty()).isEmpty(),
                "a spec-only commit must not reuse a list built for the preceding partition spec");
    }
}
