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

import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.ConnectorMetadataCache;
import org.apache.doris.connector.cache.ConnectorTableKey;
import org.apache.doris.connector.cache.JvmSizeUtils;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartition;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.mvcc.ConnectorSqlCacheVersion;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.collect.ForwardingMap;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * PERF-06 tests for the cross-query DERIVED partition-view cache ("cache A", the generic
 * {@link ConnectorMetadataCache}) wired into {@link IcebergConnectorMetadata#getMvccPartitionView} /
 * {@link IcebergConnectorMetadata#listPartitions}. Uses the real {@link InMemoryCatalog} +
 * {@link RecordingIcebergCatalogOps} harness (no Mockito, no docker): the cache sits ABOVE the per-query build,
 * whose first step is {@code resolveTableForRead -> catalogOps.loadTable} (logged as {@code loadTable:db1.t1}).
 * The spec generation must be read before each lookup because an external spec-only commit changes neither the
 * snapshot nor schema id; object identity therefore proves a derived-cache hit while load counts prove generation
 * checks still happen. Unless a test checks sharing, the raw partition cache (PERF-02) is null, so object identity
 * comes directly from cache A. See {@link IcebergPartitionUtilsTest} for range and merge behavior.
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
    public void pinnedRowsFollowMasterFreshnessWithReversedAppendTimes() throws Exception {
        TwoSnap f = twoSnapshotTable();
        Table table = f.table;
        var original = dayFile(table.spec(), "s3://b/db1/t1/f1.parquet", "ts_day=1970-04-11");
        table.newFastAppend().appendFile(dayFile(table.spec(), "s3://b/more.parquet", "ts_day=1970-04-11")).commit();
        long more = table.currentSnapshot().snapshotId();
        TableMetadata published = ((HasTableOperations) table).operations().current();
        ObjectNode json = (ObjectNode) JsonUtil.mapper().readTree(TableMetadataParser.toJson(published));
        var snapshots = json.withArray("snapshots");
        long time = snapshots.get(0).get("timestamp-ms").asLong();
        ((ObjectNode) snapshots.get(2)).put("timestamp-ms", time - 1);
        TableMetadata reversed = TableMetadataParser.fromJson(published.metadataFileLocation(), json.toString());
        Table read = new BaseTable(new StaticTableOperations(reversed, table.io()), table.name());
        var before = IcebergPartitionUtils.buildMvccPartitionView(read, more).getPartitions().get(0);
        Assertions.assertEquals(2L, before.getEstimatedRowCount());
        Assertions.assertEquals(f.s1, before.getFreshnessValue(), "preserve the SDK timestamp winner");
        table.newOverwrite().deleteFile(original).commit();
        var after = IcebergPartitionUtils.buildMvccPartitionView(table, table.currentSnapshot().snapshotId())
                .getPartitions().get(0);
        Assertions.assertEquals(1L, after.getEstimatedRowCount());
        Assertions.assertEquals(more, after.getFreshnessValue());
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
    public void warmRangeDoesNotWalkRetainedSpecsAgain() {
        TwoSnap f = twoSnapshotTable();
        f.table.updateSpec().addField("id").commit();
        f.table.updateSpec().removeField("id").commit();
        AtomicInteger visits = new AtomicInteger();
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            IcebergTableCache tables = new IcebergTableCache(owner,
                    CacheSpec.ofWeight(true, 100L, 1000L, 10L * 1024L * 1024L), ignored -> () -> {
                    }, new IcebergCatalogResourceTracker());
            try (var lease = tables.borrow(TableIdentifier.of("db1", "t1"), () -> f.table)) {
                Table first = lease.snapshotReadTable();
                Table second = lease.snapshotReadTable();
                Assertions.assertNotSame(first.specs(), second.specs());
                var md = metadataWithMvccCache(new RecordingIcebergCatalogOps(), mvccCache());
                var pin = handle().withSnapshot(f.s2, null, f.schemaId);
                var cold = countedStatement(first, visits, "cold");
                var warm = countedStatement(second, visits, "warm");
                var view = md.getMvccPartitionView(cold, pin).orElseThrow();
                Assertions.assertEquals(List.of(1L, 1L), rowCounts(view));
                int coldVisits = visits.get();
                Assertions.assertTrue(coldVisits > 0);
                Assertions.assertSame(view, md.getMvccPartitionView(cold, pin).orElseThrow());
                Assertions.assertSame(view, md.getMvccPartitionView(warm, pin).orElseThrow());
                Assertions.assertEquals(coldVisits, visits.get());
            }
        }
    }

    private static IcebergStatementScopeTest.ScopeSession countedStatement(
            Table table, AtomicInteger visits, String queryId) {
        Map<Integer, PartitionSpec> specs = new ForwardingMap<>() {
            @Override
            protected Map<Integer, PartitionSpec> delegate() {
                return table.specs();
            }

            @Override
            public Collection<PartitionSpec> values() {
                visits.incrementAndGet();
                return super.values();
            }
        };
        // Install the observed borrower after statement freezing, which would otherwise replace the wrapper.
        var session = new IcebergStatementScopeTest.ScopeSession(1L, queryId, new TestStatementScope());
        ConnectorStatementScopes.resolveInStatement(session, IcebergStatementScope.TABLE_NAMESPACE,
                "db1", "t1", () -> new BaseTable(((HasTableOperations) table).operations(), table.name()) {
                    @Override
                    public Map<Integer, PartitionSpec> specs() {
                        return specs;
                    }
                });
        return session;
    }

    @Test
    public void upgradingLegacySnapshotKeepsWarmRangeWithoutRawCache() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        PartitionSpec day = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"), PARTITIONED_SCHEMA, day,
                Map.of(TableProperties.FORMAT_VERSION, "1"));
        table.newFastAppend().appendFile(dayFile(day, "s3://b/f1.parquet", "ts_day=1970-04-11")).commit();
        RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
        ops.table = table;
        IcebergConnectorMetadata md = metadataWithMvccCache(ops, mvccCache());
        IcebergTableHandle pin = handle().withSnapshot(table.currentSnapshot().snapshotId(), null,
                table.schema().schemaId());
        var legacy = md.getMvccPartitionView(null, pin).orElseThrow();
        Assertions.assertEquals(List.of(ConnectorPartitionInfo.UNKNOWN), rowCounts(legacy));
        table.updateProperties().set(TableProperties.FORMAT_VERSION, "2").commit();
        Assertions.assertSame(legacy, md.getMvccPartitionView(null, pin).orElseThrow());
    }

    @Test
    public void metadataOnlyUpgradeReusesCachedRangeEstimates() {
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

        raw.invalidate(id);
        f.table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
        Assertions.assertEquals(f.s2, f.table.currentSnapshot().snapshotId());
        Assertions.assertEquals(f.schemaId, f.table.schema().schemaId());
        IcebergStatementScopeTest.ScopeSession newV4 = new IcebergStatementScopeTest.ScopeSession(
                1L, "new-v4", new TestStatementScope());
        Assertions.assertNotEquals(v3Version, md.getPartitionViewVersion(newV4, pin).orElseThrow());
        ConnectorMvccPartitionView v4 = md.getMvccPartitionView(newV4, pin).orElseThrow();
        Assertions.assertEquals(List.of(1L, 1L), rowCounts(v4));
        Assertions.assertSame(v4, md.getMvccPartitionView(newV4, pin).orElseThrow());
        // Dictionary probes have no statement scope. A hit must return the same partition object.
        Assertions.assertSame(v4.getPartitions().get(0),
                md.getMvccPartitionView(null, pin).orElseThrow().getPartitions().get(0));
        Assertions.assertEquals(1, raw.loadCountForTest(), "format eligibility does not require another manifest scan");

        raw.invalidate(id);
        derived.invalidateTable("db1", "t1");
        Assertions.assertEquals(2, md.listPartitionNames(newV4, pin).size(), "warm the raw cache from v4 first");
        Assertions.assertEquals(List.of(1L, 1L), rowCounts(md.getMvccPartitionView(newV4, pin).orElseThrow()));
        Assertions.assertEquals(v3Version, md.getPartitionViewVersion(oldV3, pin).orElseThrow());
        Assertions.assertEquals(List.of(1L, 1L),
                rowCounts(md.getMvccPartitionView(oldV3, pin).orElseThrow()));
        Assertions.assertEquals(2, raw.loadCountForTest(), "the pinned v3 read can reuse the same physical counts");
    }

    private static List<Long> rowCounts(ConnectorMvccPartitionView view) {
        return view.getPartitions().stream().map(ConnectorMvccPartition::getEstimatedRowCount).toList();
    }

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
