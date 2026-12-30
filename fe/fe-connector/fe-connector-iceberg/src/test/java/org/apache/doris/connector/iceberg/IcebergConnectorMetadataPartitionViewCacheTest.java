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

import org.apache.doris.connector.cache.ConnectorMetadataCache;
import org.apache.doris.connector.cache.ConnectorTableKey;
import org.apache.doris.connector.cache.JvmSizeUtils;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartition;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorSqlCacheVersion;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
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
import org.apache.iceberg.PartitionData;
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
import org.apache.iceberg.util.SerializableSupplier;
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
        catalog.initialize("test", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:///warehouse"));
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
            ConnectorMetadataCache<ConnectorMvccPartitionView> cache) {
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

    private static ConnectorMetadataCache<ConnectorMvccPartitionView> mvccCache() {
        return new ConnectorMetadataCache<>("iceberg", "partition_view", Collections.emptyMap());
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
                () -> Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN), rowCounts(embedded)),
                () -> Assertions.assertEquals(List.of("ts_day=19724", "ts_day=19754"), mvccNames(Optional.of(listed))),
                () -> Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN),
                        rowCounts(listed)));
    }

    @Test
    public void countedLegacyV1ManifestKeepsUnknownEstimatesAfterUpgrade() throws IOException {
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
                () -> Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN), rowCounts(legacy)),
                () -> Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN), rowCounts(upgradedLegacy)),
                () -> Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN),
                        rowCounts(modern)));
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
    public void sideBranchAppendReusesMainPartitions() {
        TwoSnap f = twoSnapshotTable();
        Table table = f.table;
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        table.manageSnapshots().createBranch("other", f.s2).commit();
        AtomicInteger opens = new AtomicInteger();
        String manifest = table.currentSnapshot().dataManifests(table.io()).get(0).path();
        FileIO io = withInputStreamHook(table.io(), manifest, stream -> {
            opens.incrementAndGet();
            return stream;
        });
        Table before = freshMetadataRead(table, io);
        List<String> names = IcebergPartitionUtils.listPartitionNames(before, id, raw);
        String version = IcebergPartitionCache.metadataVersion(before, f.s2, f.schemaId).orElseThrow();
        table.newFastAppend().toBranch("other")
                .appendFile(dayFile(table.spec(), "s3://b/other.parquet", "ts_day=1970-04-13")).commit();
        Assertions.assertEquals(f.s2, table.currentSnapshot().snapshotId());
        Table after = freshMetadataRead(table, io);
        Assertions.assertEquals(names, IcebergPartitionUtils.listPartitionNames(after, id, raw));
        Assertions.assertEquals(1, raw.loadCountForTest(), "main must reuse its partition scan");
        Assertions.assertEquals(1, opens.get(), "main's manifest is opened only before the branch append");
        Assertions.assertEquals(version, IcebergPartitionCache.metadataVersion(after, f.s2, f.schemaId).orElseThrow());
    }

    private static Table freshMetadataRead(Table table, FileIO io) {
        TableMetadata current = ((HasTableOperations) table).operations().current();
        TableMetadata copy = TableMetadataParser.fromJson(current.metadataFileLocation(),
                TableMetadataParser.toJson(current));
        return new BaseTable(new StaticTableOperations(copy, io), table.name());
    }

    @Test
    public void manifestRewriteAtTheAppendTimestampDoesNotChangeMultiFileFreshness() throws IOException {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:///warehouse"));
        catalog.createNamespace(Namespace.of("db1"));
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(id, PARTITIONED_SCHEMA, spec);
        table.newFastAppend()
                .appendFile(dayFile(spec, "s3://b/one.parquet", "ts_day=1970-04-11"))
                .appendFile(dayFile(spec, "s3://b/two.parquet", "ts_day=1970-04-11")).commit();
        long origin = table.currentSnapshot().snapshotId();
        table.rewriteManifests().clusterBy(file -> file.location()).commit();
        long pin = table.currentSnapshot().snapshotId();
        Assertions.assertNotEquals(origin, pin);
        ConnectorMvccPartitionView view = readAfterManifestRewrite(table, id);
        Assertions.assertEquals(List.of(2L), rowCounts(view));
        Assertions.assertEquals(origin, view.getPartitions().get(0).getFreshnessValue());

        table.newFastAppend().appendFile(dayFile(spec, "s3://b/other.parquet", "ts_day=1970-04-12")).commit();
        ConnectorMvccPartitionView after = readAfterManifestRewrite(table, id);
        Assertions.assertEquals(List.of(2L, 1L), rowCounts(after));
        Assertions.assertEquals(origin, after.getPartitions().get(0).getFreshnessValue());
    }

    private static ConnectorMvccPartitionView readAfterManifestRewrite(Table table, TableIdentifier id)
            throws IOException {
        TableMetadata current = ((HasTableOperations) table).operations().current();
        ObjectNode json = (ObjectNode) JsonUtil.mapper().readTree(TableMetadataParser.toJson(current));
        var snapshots = json.withArray("snapshots");
        long time = snapshots.get(0).get("timestamp-ms").asLong();
        ((ObjectNode) snapshots.get(1)).put("timestamp-ms", time);
        if (snapshots.size() == 3) {
            ((ObjectNode) snapshots.get(2)).put("timestamp-ms", time + 1);
        }
        TableMetadata tied = TableMetadataParser.fromJson(current.metadataFileLocation(), json.toString());
        Table read = new BaseTable(new StaticTableOperations(tied, table.io()), table.name());
        return IcebergPartitionUtils.buildMvccPartitionView(read, read.currentSnapshot().snapshotId(), id, null);
    }

    @Test
    public void multiFileDayCannotChooseByManifestArrivalAfterUnrelatedExpiry() throws IOException {
        TwoSnap f = twoSnapshotTable();
        Table table = f.table;
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/more.parquet", "ts_day=1970-04-11")).commit();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/last.parquet", "ts_day=1970-04-13")).commit();
        long pin = table.currentSnapshot().snapshotId();
        var append = table.newFastAppend().stageOnly()
                .appendFile(dayFile(table.spec(), "s3://b/staged.parquet", "ts_day=1970-04-14"));
        long staged = append.apply().snapshotId();
        append.commit();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        IcebergPartitionUtils.listPartitionNames(withTiedOrigins(table), id, raw);
        table.expireSnapshots().expireSnapshotId(staged).cleanExpiredFiles(false).commit();
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(
                withTiedOrigins(table), pin, id, raw);
        // Both possible SDK winners are older than the selected snapshot. Neither can prove freshness.
        Assertions.assertEquals(pin, view.getPartitions().get(0).getFreshnessValue());
        Assertions.assertEquals(f.s2, view.getPartitions().get(1).getFreshnessValue());
        Assertions.assertEquals(List.of(2L, 1L, 1L), rowCounts(view));
        Assertions.assertEquals(2, raw.loadCountForTest());
    }

    private static Table withTiedOrigins(Table table) throws IOException {
        TableMetadata current = ((HasTableOperations) table).operations().current();
        ObjectNode json = (ObjectNode) JsonUtil.mapper().readTree(TableMetadataParser.toJson(current));
        var snapshots = json.withArray("snapshots");
        ((ObjectNode) snapshots.get(0)).put("timestamp-ms", snapshots.get(2).get("timestamp-ms").asLong());
        TableMetadata tied = TableMetadataParser.fromJson(current.metadataFileLocation(), json.toString());
        return new BaseTable(new StaticTableOperations(tied, table.io()), table.name());
    }

    @Test
    public void expiredNewerFileCannotRestoreTheOlderRefreshVersionOfTheSameDay() {
        TwoSnap f = twoSnapshotTable();
        Table table = f.table;
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/more.parquet", "ts_day=1970-04-11")).commit();
        long newer = table.currentSnapshot().snapshotId();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/last.parquet", "ts_day=1970-04-13")).commit();
        long pin = table.currentSnapshot().snapshotId();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        IcebergPartitionUtils.listPartitionNames(table, id, raw);
        table.expireSnapshots().expireSnapshotId(newer).cleanExpiredFiles(false).commit();

        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, pin, id, raw);
        Assertions.assertEquals(List.of(2L, 1L, 1L), rowCounts(view));
        Assertions.assertEquals(pin, view.getPartitions().get(0).getFreshnessValue(),
                "S1 is still present but cannot represent the additional file");
        Assertions.assertEquals(f.s2, view.getPartitions().get(1).getFreshnessValue(),
                "a single file with a known origin needs no additional refresh");
        Assertions.assertEquals(2, raw.loadCountForTest());
    }

    @Test
    public void failedHistoryLookupPreservesTheSchemaOfAnAlreadyBorrowedTag() {
        TwoSnap f = twoSnapshotTable();
        Table table = f.table;
        table.manageSnapshots().createTag("audit", f.s2).commit();
        table.updateSchema().renameColumn("id", "renamed_id").commit();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/next.parquet", "ts_day=1970-04-13")).commit();
        TableMetadata published = ((HasTableOperations) table).operations().current();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/last.parquet", "ts_day=1970-04-14")).commit();
        table.expireSnapshots().expireSnapshotId(published.currentSnapshot().snapshotId())
                .cleanExpiredFiles(false).commit();
        List<Snapshot> later = ((HasTableOperations) table).operations().current().snapshots();
        TableMetadata refs = refsOnlyMetadata(published, () -> later);
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = new BaseTable(new StaticTableOperations(refs, table.io()), table.name());
        IcebergTableCache tables = new IcebergTableCache(3600, 10);
        IcebergConnectorMetadata md = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), tables, new IcebergPartitionCache(3600, 10));
        IcebergStatementScopeTest.ScopeSession show = new IcebergStatementScopeTest.ScopeSession(
                1L, "show", new TestStatementScope());
        IcebergStatementScopeTest.ScopeSession read = new IcebergStatementScopeTest.ScopeSession(
                1L, "read", new TestStatementScope());
        try {
            ConnectorMvccSnapshot pin = md.resolveTimeTravel(read, handle(), ConnectorTimeTravelSpec.tag("audit"))
                    .orElseThrow();
            Assertions.assertEquals(f.s2, pin.getSnapshotId());
            Assertions.assertThrows(RuntimeException.class, () -> md.listPartitionNames(show, handle()));
            Assertions.assertNull(refs.currentSnapshot());
            Assertions.assertNotNull(refs.snapshot(f.s2));
            Assertions.assertAll(
                    () -> Assertions.assertEquals("id",
                            md.getTableSchema(read, handle(), pin).getColumns().get(0).getName()),
                    () -> Assertions.assertTrue(md.getColumnHandles(read, handle(), pin).containsKey("id")),
                    () -> Assertions.assertFalse(md.getColumnHandles(read, handle(), pin).containsKey("renamed_id")),
                    () -> Assertions.assertEquals(1, loadCount(ops)));
        } finally {
            show.getStatementScope().closeAll();
            read.getStatementScope().closeAll();
            tables.close();
        }
    }

    @Test
    public void failedHistoryLookupCannotPublishAnEmptyTableToTheNextQuery() {
        TwoSnap f = twoSnapshotTable();
        Table table = f.table;
        TableMetadata published = ((HasTableOperations) table).operations().current();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/last.parquet", "ts_day=1970-04-13")).commit();
        long latest = table.currentSnapshot().snapshotId();
        table.expireSnapshots().expireSnapshotId(f.s2).cleanExpiredFiles(false).commit();
        List<Snapshot> later = ((HasTableOperations) table).operations().current().snapshots();
        TableMetadata refs = refsOnlyMetadata(published, () -> later);
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = new BaseTable(new StaticTableOperations(refs, table.io()), table.name());
        IcebergTableCache tables = new IcebergTableCache(3600, 10);
        IcebergConnectorMetadata md = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), tables, new IcebergPartitionCache(3600, 10));
        IcebergStatementScopeTest.ScopeSession show = new IcebergStatementScopeTest.ScopeSession(
                1L, "show", new TestStatementScope());
        IcebergStatementScopeTest.ScopeSession read = new IcebergStatementScopeTest.ScopeSession(
                1L, "read", new TestStatementScope());
        try {
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                    () -> md.listPartitionNames(show, handle()));
            Assertions.assertTrue(failure.getMessage().contains("Cannot find current version"), failure::getMessage);
            // A statement that already acquired this response must also fail closed.
            Assertions.assertThrows(IllegalStateException.class,
                    () -> IcebergPartitionUtils.listPartitionNames(ops.table));
            show.getStatementScope().closeAll();
            ops.table = table;
            Assertions.assertEquals(latest, md.beginQuerySnapshot(read, handle()).orElseThrow().getSnapshotId());
            Assertions.assertEquals(2, loadCount(ops));
        } finally {
            show.getStatementScope().closeAll();
            read.getStatementScope().closeAll();
            tables.close();
        }
    }

    @Test
    public void showPartitionsDoesNotReplaceTheSharedCurrentSnapshotWithLaterHistory() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), PARTITIONED_SCHEMA, spec);
        table.newFastAppend().appendFile(dayFile(spec, "s3://b/s1.parquet", "ts_day=2024-01-02")).commit();
        TableMetadata published = ((HasTableOperations) table).operations().current();
        long first = published.currentSnapshot().snapshotId();
        table.newFastAppend().appendFile(dayFile(spec, "s3://b/s2.parquet", "ts_day=2024-01-03")).commit();
        table.expireSnapshots().expireSnapshotId(first).cleanExpiredFiles(false).commit();
        List<Snapshot> laterHistory = ((HasTableOperations) table).operations().current().snapshots();
        AtomicInteger requests = new AtomicInteger();
        TableMetadata refs = refsOnlyMetadata(published, () -> {
            requests.incrementAndGet();
            return laterHistory;
        });
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = new BaseTable(new StaticTableOperations(refs, table.io()), table.name());
        IcebergTableCache tables = new IcebergTableCache(3600, 10);
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        IcebergConnectorMetadata md = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), tables, raw);
        IcebergStatementScopeTest.ScopeSession show = new IcebergStatementScopeTest.ScopeSession(
                1L, "show", new TestStatementScope());
        IcebergStatementScopeTest.ScopeSession read = new IcebergStatementScopeTest.ScopeSession(
                1L, "read", new TestStatementScope());
        try {
            // The selected snapshot owns the only live file in the frozen table. Loading ALL here
            // would replace its snapshot map before Iceberg rejects the missing original snapshot.
            Assertions.assertAll(
                    () -> {
                        try {
                            Assertions.assertEquals(List.of("ts_day=19724"), md.listPartitionNames(show, handle()));
                        } finally {
                            show.getStatementScope().closeAll();
                        }
                    },
                    () -> Assertions.assertEquals(first, md.beginQuerySnapshot(read, handle()).orElseThrow()
                            .getSnapshotId(), "the next query must not pin an empty table"),
                    () -> Assertions.assertEquals(0, requests.get()),
                    () -> Assertions.assertEquals(1, loadCount(ops)));
        } finally {
            read.getStatementScope().closeAll();
            tables.close();
        }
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
        TableMetadata refsOnly = refsOnlyMetadata(published, () -> {
            Assertions.assertEquals(loadHistoryBeforeManifestPlanning ? 0 : 1, opens.get(),
                    "manifest list opens at the point when history is loaded");
            historyLoads.incrementAndGet();
            return allSnapshots;
        });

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
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        ConnectorMetadataCache<ConnectorMvccPartitionView> derived = mvccCache();
        IcebergConnectorMetadata md = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), null, raw, null, derived, null);
        IcebergTableHandle pin = handle().withSnapshot(f.s2, null, f.schemaId);
        IcebergStatementScopeTest.ScopeSession session = new IcebergStatementScopeTest.ScopeSession(
                1L, "refs", new TestStatementScope());
        md.getSqlCacheVersion(session, pin).orElseThrow();
        String version = md.getPartitionViewVersion(session, pin).orElseThrow();
        Assertions.assertEquals(0, historyLoads.get(), "cache tokens do not need partition history");
        Assertions.assertEquals(0, opens.get());

        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(table, f.s2);
        Assertions.assertEquals(1, historyLoads.get(), "resolve the unreferenced S1 snapshot once");
        Assertions.assertNotSame(beforePlanning, refsOnly.snapshot(f.s2), "history loading replaces S2");
        Assertions.assertEquals(1, opens.get(), "use the list already read by PARTITIONS");
        Assertions.assertEquals(List.of(1L, 1L), rowCounts(view));

        Assertions.assertEquals(version, md.getPartitionViewVersion(session, pin).orElseThrow());
        ConnectorMvccPartitionView cached = md.getMvccPartitionView(session, pin).orElseThrow();
        int opensAfterLoad = opens.get();
        Assertions.assertEquals(rowCounts(view), rowCounts(cached));
        // A conditional REST load can return a new table backed by the same response on HTTP 304.
        IcebergPartitionCache.recordRestResponse(refsOnly, refsOnly, true);
        ops.table = new BaseTable(new StaticTableOperations(refsOnly, io), f.table.name());
        IcebergStatementScopeTest.ScopeSession next = new IcebergStatementScopeTest.ScopeSession(
                1L, "refs-next", new TestStatementScope());
        Assertions.assertEquals(version, md.getPartitionViewVersion(next, pin).orElseThrow());
        Assertions.assertSame(cached, md.getMvccPartitionView(next, pin).orElseThrow());
        derived.invalidateTable("db1", "t1");
        Assertions.assertEquals(rowCounts(cached), rowCounts(md.getMvccPartitionView(next, pin).orElseThrow()));
        Assertions.assertEquals(1, historyLoads.get(), "one history request for the unreferenced origin");
        Assertions.assertEquals(opensAfterLoad, opens.get(), "both cache hits must reuse the loaded partitions");
        Assertions.assertEquals(1, raw.loadCountForTest());
    }

    @Test
    public void refsHistoryLoadedByRefreshFloorReusesTheLiveSpecManifestList() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), PARTITIONED_SCHEMA);
        table.updateSpec().addField(Expressions.day("ts")).commit();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/day1.parquet", "ts_day=2024-01-02")).commit();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/day2.parquet", "ts_day=2024-01-03")).commit();
        TableMetadata published = ((HasTableOperations) table).operations().current();
        List<Snapshot> all = TableMetadataParser.fromJson(TableMetadataParser.toJson(published)).snapshots();
        AtomicInteger opens = new AtomicInteger();
        AtomicInteger historyLoads = new AtomicInteger();
        TableMetadata refs = refsOnlyMetadata(published, () -> {
            Assertions.assertEquals(1, opens.get(), "check the live specs before walking parent snapshots");
            historyLoads.incrementAndGet();
            return all;
        });
        FileIO io = withInputStreamHook(table.io(), refs.currentSnapshot().manifestListLocation(), stream -> {
            opens.incrementAndGet();
            return stream;
        });
        Table read = new BaseTable(new StaticTableOperations(refs, io), table.name());
        ConnectorMvccPartitionView view = IcebergPartitionUtils.buildMvccPartitionView(read,
                refs.currentSnapshot().snapshotId());
        Assertions.assertEquals(List.of(1L, 1L), rowCounts(view));
        Assertions.assertEquals(1, historyLoads.get());
        Assertions.assertEquals(1, opens.get(), "the selected snapshot must survive a REST history replacement");
    }

    private static TableMetadata refsOnlyMetadata(
            TableMetadata published, SerializableSupplier<List<Snapshot>> history) {
        TableMetadata refs = TableMetadata.buildFrom(
                        TableMetadata.buildFrom(published).suppressHistoricalSnapshots().build())
                .withMetadataLocation(published.metadataFileLocation())
                .setSnapshotsSupplier(history)
                .discardChanges()
                .build();
        IcebergPartitionCache.recordRestResponse(refs, refs, true);
        return refs;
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

    private static Table mixedSpecTable(InMemoryCatalog catalog, TableIdentifier id) {
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        PartitionSpec day = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(id, PARTITIONED_SCHEMA, day);
        table.newFastAppend().appendFile(DataFiles.builder(day).withPath("s3://b/day.parquet")
                .withFileSizeInBytes(100).withRecordCount(100).withPartitionPath("ts_day=2024-01-02")
                .withFormat(FileFormat.PARQUET).build()).commit();
        table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
        table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath("s3://b/month.parquet")
                .withFileSizeInBytes(100).withRecordCount(10).withPartitionPath("ts_month=648")
                .withFormat(FileFormat.PARQUET).build()).commit();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/february.parquet", "ts_month=649")).commit();
        return table;
    }

    @Test
    public void refsHistoryExpirySeparatesPartitionVersionsWithinOnePublication() throws IOException {
        Table table = mixedSpecTable(new InMemoryCatalog(), TableIdentifier.of("db1", "t1"));
        TableMetadata published = ((HasTableOperations) table).operations().current();
        String json = TableMetadataParser.toJson(published);
        // The day and month appends can share one millisecond. Give the retained day a strictly
        // earlier timestamp so the test measures history expiry independently of tie ordering.
        ObjectNode history = (ObjectNode) JsonUtil.mapper().readTree(json);
        var snapshots = history.withArray("snapshots");
        ((ObjectNode) snapshots.get(0)).put("timestamp-ms", snapshots.get(1).get("timestamp-ms").asLong() - 1);
        List<Snapshot> full = TableMetadataParser.fromJson(history).snapshots();
        List<Snapshot> expired = TableMetadataParser.fromJson(json).snapshots().subList(1, full.size());
        long pin = published.currentSnapshot().snapshotId();
        AtomicInteger opens = new AtomicInteger();
        FileIO io = withInputStreamHook(table.io(), published.currentSnapshot().manifestListLocation(), stream -> {
            opens.incrementAndGet();
            return stream;
        });
        IcebergTableHandle pinned = handle().withSnapshot(pin, null, table.schema().schemaId());
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        IcebergConnectorMetadata md = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), null, raw, null, mvccCache(), null);

        // Independent REFS responses parse distinct snapshots, each with its own cached manifest list.
        // Both point to the same metadata file. Only the second ALL request misses S1.
        TableMetadata early = refsOnlyMetadata(published, () -> full);
        TableMetadata late = refsOnlyMetadata(
                TableMetadataParser.fromJson(published.metadataFileLocation(), json), () -> expired);
        ops.table = new BaseTable(new StaticTableOperations(early, io), table.name());
        IcebergStatementScopeTest.ScopeSession first = new IcebergStatementScopeTest.ScopeSession(
                1L, "early-history", new TestStatementScope());
        String version = md.getPartitionViewVersion(first, pinned).orElseThrow();
        Assertions.assertEquals(0, opens.get(), "version lookup must not enumerate partitions");
        ConnectorMvccPartitionView before = md.getMvccPartitionView(first, pinned).orElseThrow();
        Assertions.assertEquals(full.get(1).snapshotId(), before.getPartitions().get(0).getFreshnessValue());

        ops.table = new BaseTable(new StaticTableOperations(late, io), table.name());
        IcebergStatementScopeTest.ScopeSession second = new IcebergStatementScopeTest.ScopeSession(
                1L, "late-history", new TestStatementScope());
        Assertions.assertNotEquals(version, md.getPartitionViewVersion(second, pinned).orElseThrow());
        Assertions.assertEquals(md.getSqlCacheVersion(first, pinned).orElseThrow().getVersion(),
                md.getSqlCacheVersion(second, pinned).orElseThrow().getVersion());
        Assertions.assertEquals(1, opens.get());
        ConnectorMvccPartitionView after = md.getMvccPartitionView(second, pinned).orElseThrow();
        Assertions.assertEquals(pin, after.getPartitions().get(0).getFreshnessValue());
        Assertions.assertEquals(List.of(110L, 1L), rowCounts(after));
        Assertions.assertEquals(2, raw.loadCountForTest());
        Assertions.assertSame(before, md.getMvccPartitionView(first, pinned).orElseThrow());
        Assertions.assertEquals(2, opens.get(), "one manifest list per distinct history");
    }

    @Test
    public void mixedSpecsKeepMergedEstimatesAcrossCacheEviction() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = mixedSpecTable(catalog, id);
        long origin = table.history().get(0).snapshotId();

        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = catalog.loadTable(id);
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        ConnectorMetadataCache<ConnectorMvccPartitionView> derived = mvccCache();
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
        // January contains both the original day and the new month. February is independent.
        Assertions.assertEquals(List.of(110L, 1L), rowCounts(beforeView));
        // The historical pin predates the month spec.
        IcebergTableHandle historical = handle().withSnapshot(origin, null, schemaId);
        Assertions.assertEquals(100, IcebergPartitionUtils.buildMvccPartitionView(ops.table,
                historical.getSnapshotId()).getPartitions().get(0).getEstimatedRowCount());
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
        Assertions.assertNotSame(beforeView, warm);
        Assertions.assertEquals(rowCounts(beforeView), rowCounts(warm));
        Assertions.assertEquals(snapshotId, warm.getPartitions().get(0).getFreshnessValue());
        Assertions.assertEquals(2, raw.loadCountForTest());
        Assertions.assertSame(warm, md.getMvccPartitionView(after, pinned).orElseThrow());

        derived.invalidateTable("db1", "t1");
        Assertions.assertEquals(warm, md.getMvccPartitionView(after, pinned).orElseThrow());
        Assertions.assertEquals(2, raw.loadCountForTest(), "reuse raw partitions from this publication");
        derived.invalidateTable("db1", "t1");
        raw.invalidate(id);
        ConnectorMvccPartitionView cold = md.getMvccPartitionView(after, pinned).orElseThrow();
        Assertions.assertEquals(afterVersion, md.getPartitionViewVersion(after, pinned).orElseThrow());
        Assertions.assertEquals(warm, cold, "names, bounds, freshness and estimates must all match");
        Assertions.assertEquals(3, raw.loadCountForTest());
    }

    @Test
    public void expiredNullResolutionDoesNotReopenManifests() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        Table table = catalog.createTable(id, PARTITIONED_SCHEMA,
                PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build());
        table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
        table.newFastAppend().appendFile(DataFiles.builder(table.spec()).withPath("s3://b/null.parquet")
                .withPartition(new PartitionData(table.spec().partitionType())).withRecordCount(10)
                .withFileSizeInBytes(100).withFormat(FileFormat.PARQUET).build()).commit();
        long origin = table.currentSnapshot().snapshotId();
        table.updateSpec().removeField("ts_month").addField(Expressions.year("ts")).commit();
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/year.parquet", "ts_year=55")).commit();

        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = catalog.loadTable(id);
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        IcebergConnectorMetadata md = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), null, raw, null, mvccCache(), listCache());
        IcebergTableHandle pin = handle().withSnapshot(table.currentSnapshot().snapshotId(), null,
                table.schema().schemaId());
        List<ConnectorPartitionInfo> before = md.listPartitions(null, pin, Optional.empty());

        table.expireSnapshots().expireSnapshotId(origin).cleanExpiredMetadata(true).cleanExpiredFiles(false).commit();
        TableMetadata published = ((HasTableOperations) table).operations().current();
        List<ManifestFile> manifests = table.currentSnapshot().allManifests(table.io());
        Assertions.assertEquals(2, manifests.size());
        List<AtomicInteger> opens = new ArrayList<>();
        FileIO io = table.io();
        for (ManifestFile manifest : manifests) {
            AtomicInteger count = new AtomicInteger();
            opens.add(count);
            io = withInputStreamHook(io, manifest.path(), stream -> {
                count.incrementAndGet();
                return stream;
            });
        }
        ops.table = new BaseTable(new StaticTableOperations(published, io), table.name());
        List<ConnectorPartitionInfo> after = md.listPartitions(null, pin, Optional.empty());
        Assertions.assertNotSame(before, after);
        Assertions.assertSame(after, md.listPartitions(null, pin, Optional.empty()));
        List<String> names = List.of("ts_month=null", "ts_year=55");
        Assertions.assertEquals(names, after.stream().map(ConnectorPartitionInfo::getPartitionName).sorted().toList());
        Assertions.assertEquals(names, md.listPartitionNames(null, pin).stream().sorted().toList());
        Assertions.assertEquals(names, mvccNames(md.getMvccPartitionView(null, pin)));
        Assertions.assertEquals(2, raw.loadCountForTest(), "one shared load per metadata publication");
        Assertions.assertEquals(List.of(1, 1), opens.stream().map(AtomicInteger::get).toList());
    }

    @Test
    public void showListAndPinnedRangeShareRawPartitions() {
        TwoSnap f = twoSnapshotTable();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);

        Assertions.assertEquals(2, IcebergPartitionUtils.listPartitionNames(f.table, id, raw).size());
        Assertions.assertEquals(2, IcebergPartitionUtils.listPartitions(f.table, id, raw).size());
        Assertions.assertEquals(List.of(1L, 1L),
                rowCounts(IcebergPartitionUtils.buildMvccPartitionView(f.table, f.s2, id, raw)));
        Assertions.assertEquals(1, raw.loadCountForTest());
    }

    @Test
    public void unusedSpecCleanupKeepsTheSharedSnapshotEstimates() {
        TwoSnap f = twoSnapshotTable();
        f.table.updateSpec().removeField("ts_day").addNonDefaultSpec().commit();
        Assertions.assertEquals(2, f.table.specs().size());
        Assertions.assertTrue(IcebergPartitionUtils.isValidRelatedTable(f.table),
                "an unused layout must not disqualify the current time spec");

        TableIdentifier id = TableIdentifier.of("db1", "t1");
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        Assertions.assertEquals(2, IcebergPartitionUtils.listPartitionNames(f.table, id, raw).size());
        Assertions.assertEquals(List.of(1L, 1L),
                rowCounts(IcebergPartitionUtils.buildMvccPartitionView(f.table, f.s2, id, raw)));
        Assertions.assertEquals(1, raw.loadCountForTest());

        f.table.expireSnapshots().cleanExpiredMetadata(true).cleanExpiredFiles(false).commit();
        Assertions.assertEquals(1, f.table.specs().size());
        Assertions.assertEquals(0, f.table.spec().specId());
        Assertions.assertEquals(f.s2, f.table.currentSnapshot().snapshotId());
        Assertions.assertEquals(f.schemaId, f.table.schema().schemaId());
        Assertions.assertTrue(IcebergPartitionUtils.isValidRelatedTable(f.table));
        Assertions.assertEquals(List.of(1L, 1L),
                rowCounts(IcebergPartitionUtils.buildMvccPartitionView(f.table, f.s2, id, raw)));
        Assertions.assertEquals(2, raw.loadCountForTest(), "metadata publication changed");
    }

    @Test
    public void reusedDefaultSpecIdKeepsTheSharedSnapshotEstimates() {
        TwoSnap f = twoSnapshotTable();
        // Spec 1 has two fields. Warm SHOW while it is the default and has no files.
        f.table.updateSpec().addField("id").commit();
        Assertions.assertEquals(1, f.table.spec().specId());
        Assertions.assertFalse(IcebergPartitionUtils.isValidRelatedTable(f.table));
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        Assertions.assertEquals(2, IcebergPartitionUtils.listPartitionNames(f.table, id, raw).size());

        // Restore the original default, clean the unused spec, then reuse its ID for a time transform.
        f.table.updateSpec().removeField("id").commit();
        Assertions.assertEquals(0, f.table.spec().specId());
        f.table.expireSnapshots().cleanExpiredMetadata(true).cleanExpiredFiles(false).commit();
        Assertions.assertEquals(1, f.table.specs().size());
        f.table.updateSpec().removeField("ts_day").addField(Expressions.month("ts")).commit();
        Assertions.assertEquals(1, f.table.spec().specId());
        Assertions.assertEquals(f.s2, f.table.currentSnapshot().snapshotId());
        Assertions.assertEquals(f.schemaId, f.table.schema().schemaId());
        Assertions.assertTrue(IcebergPartitionUtils.isValidRelatedTable(f.table));
        Assertions.assertEquals(List.of(1L, 1L),
                rowCounts(IcebergPartitionUtils.buildMvccPartitionView(f.table, f.s2, id, raw)));
        Assertions.assertEquals(2, raw.loadCountForTest(), "metadata publication changed");
    }

    @Test
    public void metadataOnlyUpgradeSuppressesCachedRangeEstimates() {
        TwoSnap f = twoSnapshotTable();
        f.table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        IcebergPartitionCache raw = new IcebergPartitionCache(3600, 10);
        ConnectorMetadataCache<ConnectorMvccPartitionView> derived = mvccCache();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = f.table;
        IcebergConnectorMetadata md = new IcebergConnectorMetadata(ops,
                IcebergCatalogProperties.of(Collections.emptyMap()), new RecordingConnectorContext(),
                new IcebergLatestSnapshotCache(0L, 1), null, raw, null, derived, null);
        IcebergTableHandle pin = handle().withSnapshot(f.s2, null, f.schemaId);
        IcebergStatementScopeTest.ScopeSession oldV3 = new IcebergStatementScopeTest.ScopeSession(
                1L, "old-v3", new TestStatementScope());
        String v3Version = md.getPartitionViewVersion(oldV3, pin).orElseThrow();
        Assertions.assertEquals(List.of(1L, 1L), rowCounts(md.getMvccPartitionView(null, pin).orElseThrow()));

        f.table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
        Assertions.assertEquals(f.s2, f.table.currentSnapshot().snapshotId());
        Assertions.assertEquals(f.schemaId, f.table.schema().schemaId());
        IcebergStatementScopeTest.ScopeSession newV4 = new IcebergStatementScopeTest.ScopeSession(
                1L, "new-v4", new TestStatementScope());
        Assertions.assertNotEquals(v3Version, md.getPartitionViewVersion(newV4, pin).orElseThrow());
        List<Long> unknown = List.of(ConnectorPartitionInfo.UNKNOWN, ConnectorPartitionInfo.UNKNOWN);
        ConnectorMvccPartitionView v4 = md.getMvccPartitionView(newV4, pin).orElseThrow();
        Assertions.assertEquals(unknown, rowCounts(v4), "v4 must not reuse the cached v3 count");
        Assertions.assertSame(v4, md.getMvccPartitionView(newV4, pin).orElseThrow());
        Assertions.assertEquals(2, raw.loadCountForTest(), "v4 reads its own metadata publication");

        raw.invalidate(id);
        derived.invalidateTable("db1", "t1");
        Assertions.assertEquals(2, md.listPartitionNames(newV4, pin).size(), "warm the raw cache from v4 first");
        Assertions.assertEquals(unknown, rowCounts(md.getMvccPartitionView(newV4, pin).orElseThrow()));
        Assertions.assertEquals(v3Version, md.getPartitionViewVersion(oldV3, pin).orElseThrow());
        Assertions.assertEquals(List.of(1L, 1L),
                rowCounts(md.getMvccPartitionView(oldV3, pin).orElseThrow()));
        Assertions.assertEquals(4, raw.loadCountForTest(), "the old statement still reads the v3 publication");
    }

    private static List<Long> rowCounts(ConnectorMvccPartitionView view) {
        return view.getPartitions().stream().map(ConnectorMvccPartition::getEstimatedRowCount).toList();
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
        Assertions.assertEquals(List.of(1L, 1L), rowCounts(recovered));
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
            long mvccBytes = IcebergCacheSizeEstimator.estimateMvccPartitionViewEntry(key,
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
                key, mvccView).isComplete());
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
        ConnectorMetadataCache<ConnectorMvccPartitionView> cache = mvccCache();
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
        ConnectorMetadataCache<ConnectorMvccPartitionView> cache = mvccCache();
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
