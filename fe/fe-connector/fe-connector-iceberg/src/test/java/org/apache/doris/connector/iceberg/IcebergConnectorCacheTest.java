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
import org.apache.doris.connector.cache.MetaCacheGovernance;
import org.apache.doris.connector.spi.ConnectorMetadata;
import org.apache.doris.connector.spi.ConnectorPartitionInfo;

import org.apache.iceberg.DataFiles;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Tests IcebergConnector's T08 cache knobs: the latest-snapshot cache TTL resolution
 * ({@code meta.cache.iceberg.table.ttl-second}) and the REFRESH-TABLE invalidate hooks. The cache mechanics
 * themselves are covered by {@link IcebergLatestSnapshotCacheTest}; end-to-end behavior is gated by docker e2e.
 */
public class IcebergConnectorCacheTest {

    private static Map<String, String> props(String key, String value) {
        Map<String, String> m = new HashMap<>();
        if (value != null) {
            m.put(key, value);
        }
        return m;
    }

    @Test
    public void tableCacheTtlDefaultsTo24hWhenUnset() {
        // No meta.cache.iceberg.table.ttl-second -> the legacy with-cache catalog default (24h).
        // MUTATION: defaulting to 0 (no-cache) -> red.
        Assertions.assertEquals(IcebergConnector.DEFAULT_TABLE_CACHE_TTL_SECOND,
                IcebergConnector.resolveTableCacheTtlSecond(Collections.emptyMap()));
    }

    @Test
    public void tableCacheTtlZeroDisablesCaching() {
        // ttl-second=0 = the no-cache catalog (always read the latest snapshot live). MUTATION: not honoring 0
        // -> a write would not be seen until the default 24h TTL -> red.
        Assertions.assertEquals(0L,
                IcebergConnector.resolveTableCacheTtlSecond(props(IcebergConnector.TABLE_CACHE_TTL_SECOND, "0")));
    }

    @Test
    public void tableCacheTtlPositiveIsPassedThrough() {
        Assertions.assertEquals(3600L,
                IcebergConnector.resolveTableCacheTtlSecond(props(IcebergConnector.TABLE_CACHE_TTL_SECOND, "3600")));
    }

    @Test
    public void tableCacheTtlIgnoresUnparseableAndBlank() {
        // A malformed/blank value must not break catalog creation; fall back to the default.
        Assertions.assertEquals(IcebergConnector.DEFAULT_TABLE_CACHE_TTL_SECOND,
                IcebergConnector.resolveTableCacheTtlSecond(
                        props(IcebergConnector.TABLE_CACHE_TTL_SECOND, "not-a-number")));
        Assertions.assertEquals(IcebergConnector.DEFAULT_TABLE_CACHE_TTL_SECOND,
                IcebergConnector.resolveTableCacheTtlSecond(props(IcebergConnector.TABLE_CACHE_TTL_SECOND, "   ")));
    }

    @Test
    public void schemaTtlOverrideEmptyWhenUnset() {
        // No meta.cache.iceberg.table.ttl-second -> no override, so the engine-default schema-cache TTL applies
        // (mirrors PaimonConnector). MUTATION: returning a concrete value would wrongly override the engine
        // default for a plain (with-cache) catalog -> red.
        Assertions.assertEquals(OptionalLong.empty(),
                new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext())
                        .schemaCacheTtlSecondOverride());
    }

    @Test
    public void schemaTtlOverrideZeroDisablesSchemaCache() {
        // The no-cache catalog (meta.cache.iceberg.table.ttl-second=0) must drive schema.cache.ttl-second=0 so a
        // desc after external DDL reads FRESH schema (test_iceberg_table_cache line 251). MUTATION: not mapping
        // ttl-second here -> the no-cache catalog serves stale cached schema -> red.
        Assertions.assertEquals(OptionalLong.of(0L),
                new IcebergConnector(props(IcebergConnector.TABLE_CACHE_TTL_SECOND, "0"),
                        new RecordingConnectorContext()).schemaCacheTtlSecondOverride());
    }

    @Test
    public void schemaTtlOverridePositiveIsPassedThrough() {
        Assertions.assertEquals(OptionalLong.of(3600L),
                new IcebergConnector(props(IcebergConnector.TABLE_CACHE_TTL_SECOND, "3600"),
                        new RecordingConnectorContext()).schemaCacheTtlSecondOverride());
    }

    @Test
    public void schemaTtlOverrideIgnoresUnparseableValue() {
        // A malformed value must not break catalog schema caching; fall back to no override (engine default).
        Assertions.assertEquals(OptionalLong.empty(),
                new IcebergConnector(props(IcebergConnector.TABLE_CACHE_TTL_SECOND, "not-a-number"),
                        new RecordingConnectorContext()).schemaCacheTtlSecondOverride());
    }

    @Test
    public void metaCacheWeightLimitSeesCatalogAndEveryConsumedEntryLimit() throws Exception {
        // The SDK manifest content cache is derived on only when no Doris weight limit applies to the catalog. Keys
        // that create no budget (an entry this connector does not read, an unparsable persisted value) do not count.
        // MUTATION: checking only the catalog limit, or dropping an entry from the list -> red.
        assertMetaCacheWeightLimit(false, Collections.emptyMap());
        assertMetaCacheWeightLimit(true, props("meta.cache.max-weight", "128MB"));
        for (String entry : IcebergConnector.WEIGHTED_CACHE_ENTRIES) {
            assertMetaCacheWeightLimit(true, props("meta.cache.iceberg." + entry + ".max-weight", "16MB"));
        }
        assertMetaCacheWeightLimit(false, props("meta.cache.iceberg.snapshot.max-weight", "16MB"));
        assertMetaCacheWeightLimit(false, props("meta.cache.max-weight", "not-a-size"));
    }

    private static void assertMetaCacheWeightLimit(boolean expected, Map<String, String> properties)
            throws Exception {
        try (IcebergConnector connector = new IcebergConnector(properties, new RecordingConnectorContext())) {
            Assertions.assertEquals(expected, connector.hasMetaCacheWeightLimit(), properties.toString());
        }
    }

    @Test
    public void invalidateHooksAreNoThrowOnFreshConnector() {
        // Smoke: the REFRESH TABLE / REFRESH CATALOG hooks must be safe to call (they only touch the
        // connector-internal latest-snapshot cache; the actual invalidate semantics are in
        // IcebergLatestSnapshotCacheTest). MUTATION: an NPE on an empty cache -> red.
        IcebergConnector connector =
                new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertDoesNotThrow(() -> connector.invalidateTable("db1", "t1"));
        Assertions.assertDoesNotThrow(() -> connector.invalidateDb("db1"));
        Assertions.assertDoesNotThrow(connector::invalidateAll);
    }

    @Test
    public void latestSnapshotCacheDisabledForSessionUser() {
        // The latest-snapshot cache is an AUTHORIZATION-sensitive projection (snapshotId/schemaId) that
        // beginQuerySnapshot reads WITHOUT a preceding per-user loadTable, so a shared hit would bypass the
        // per-user authorization. It is disabled (null) under iceberg.rest.session=user (kept otherwise, incl.
        // vended-credentials, since a snapshot id carries no token). MUTATION: dropping the session=user gate ->
        // non-null for session -> red.
        Assertions.assertNotNull(
                new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext())
                        .latestSnapshotCacheForTest(),
                "a plain catalog builds the latest-snapshot cache");
        Map<String, String> vended = new HashMap<>();
        vended.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        vended.put("iceberg.rest.vended-credentials-enabled", "true");
        Assertions.assertNotNull(
                new IcebergConnector(vended, new RecordingConnectorContext()).latestSnapshotCacheForTest(),
                "a vended-credentials catalog still builds the latest-snapshot cache (an id carries no token)");
        Map<String, String> session = new HashMap<>();
        session.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        session.put("iceberg.rest.session", "user");
        Assertions.assertNull(
                new IcebergConnector(session, new RecordingConnectorContext()).latestSnapshotCacheForTest(),
                "a session=user catalog must NOT build the latest-snapshot cache (per-user authz bypass)");
    }

    @Test
    public void invalidateHooksAreNoThrowForSessionUserWithNulledCaches() {
        // Under session=user the latest-snapshot / partition / format caches are all null. The REFRESH hooks must
        // still be no-throw (the invalidate* methods null-guard each cache). MUTATION: an unguarded invalidate call
        // on a nulled cache -> NPE -> red.
        Map<String, String> session = new HashMap<>();
        session.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        session.put("iceberg.rest.session", "user");
        IcebergConnector connector = new IcebergConnector(session, new RecordingConnectorContext());
        Assertions.assertNull(connector.latestSnapshotCacheForTest());
        Assertions.assertNull(connector.partitionCacheForTest());
        Assertions.assertDoesNotThrow(() -> connector.invalidateTable("db1", "t1"));
        Assertions.assertDoesNotThrow(() -> connector.invalidateDb("db1"));
        Assertions.assertDoesNotThrow(connector::invalidateAll);
    }

    @Test
    public void refreshCatalogInvalidateAllDropsManifestCache() {
        // H-5: REFRESH CATALOG -> Connector.invalidateAll() must drop the connector's OWN manifest cache too
        // (legacy catalog-wide group.invalidateAll parity), not just the latest-snapshot cache. REFRESH TABLE
        // (invalidateTable) intentionally keeps manifest entries, so this is the catalog-level-only behavior.
        IcebergConnector connector =
                new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Table table = tableWithOneManifest();
        ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
        IcebergManifestCache manifestCache = connector.manifestCacheForTest();
        manifestCache.getManifestCacheValue(manifest, table);
        Assertions.assertEquals(1, manifestCache.size(), "the manifest is cached after a load");

        // REFRESH TABLE must NOT drop the manifest cache (path-keyed immutable content; legacy parity).
        // MUTATION: invalidateTable clearing the manifest cache -> size 0 here -> red.
        connector.invalidateTable("db1", "t1");
        Assertions.assertEquals(1, manifestCache.size(), "REFRESH TABLE keeps manifest entries");

        // REFRESH CATALOG drops it. MUTATION: removing manifestCache.invalidateAll() from invalidateAll ->
        // size stays 1 -> red.
        connector.invalidateAll();
        Assertions.assertEquals(0, manifestCache.size(), "REFRESH CATALOG flushes the manifest cache");
    }

    private static Table tableWithOneManifest() {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        Table table = catalog.createTable(TableIdentifier.of("db1", "t1"),
                new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned());
        table.newAppend()
                .appendFile(DataFiles.builder(PartitionSpec.unpartitioned())
                        .withPath("/data/f1.parquet").withFileSizeInBytes(100).withRecordCount(1).build())
                .commit();
        return table;
    }

    // ==================== PERF-01: cross-query table cache gate + invalidation ====================

    private static Table fakeTable(String name) {
        return new FakeIcebergTable(name,
                new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned(), "s3://b/" + name, Collections.emptyMap());
    }

    @Test
    public void weightLimitsReachEveryConnectorOwnedCache() throws Exception {
        long oneMb = 1024L * 1024L;
        Map<String, Long> catalogLimited = maxWeightsOf(props("meta.cache.max-weight", "1MB"));
        for (String cache : new String[] {"iceberg-table", "iceberg-latest-snapshot", "iceberg-partition",
                "iceberg-manifest", "iceberg-equality-delete-field-ids",
                "iceberg.mvcc-partition-view", "iceberg.list-partitions-view"}) {
            Assertions.assertEquals(Long.valueOf(oneMb), catalogLimited.get(cache),
                    "a catalog limit must bound " + cache);
        }

        Map<String, Long> manifestLimited = maxWeightsOf(props("meta.cache.iceberg.manifest.max-weight", "1MB"));
        Assertions.assertEquals(Long.valueOf(oneMb), manifestLimited.get("iceberg-manifest"));
        Assertions.assertEquals(Long.valueOf(-1L), manifestLimited.get("iceberg-table"),
                "an entry limit must bound only its own entry");

        Map<String, Long> viewLimited = maxWeightsOf(props("meta.cache.iceberg.partition_view.max-weight", "1MB"));
        Assertions.assertEquals(Long.valueOf(oneMb), viewLimited.get("iceberg.mvcc-partition-view"));
        Assertions.assertEquals(Long.valueOf(oneMb), viewLimited.get("iceberg.list-partitions-view"),
                "both physical partition views belong to the partition_view entry");
        Assertions.assertEquals(Long.valueOf(-1L), viewLimited.get("iceberg-partition"));

        // Only a REST vended-credentials catalog builds the comment cache; the catalog limit bounds it as well.
        Map<String, String> vended = props("meta.cache.max-weight", "1MB");
        vended.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        vended.put("iceberg.rest.vended-credentials-enabled", "true");
        Assertions.assertEquals(Long.valueOf(oneMb), maxWeightsOf(vended).get("iceberg-comment"),
                "a catalog limit must bound iceberg-comment");
    }

    /** MAX_WEIGHT of every cache one connector registers: its effective limit, or -1 when only count-bounded. */
    private static Map<String, Long> maxWeightsOf(Map<String, String> properties) throws Exception {
        // RecordingConnectorContext always reports catalog id 0, so tell this connector's owner apart by identity.
        List<CatalogMetaCache> before = MetaCacheGovernance.catalogCaches(0L);
        try (IcebergConnector connector = new IcebergConnector(properties, new RecordingConnectorContext())) {
            List<CatalogMetaCache> owners = new ArrayList<>(MetaCacheGovernance.catalogCaches(0L));
            owners.removeIf(owner -> before.stream().anyMatch(existing -> existing == owner));
            Assertions.assertEquals(1, owners.size());
            Map<String, Long> maxWeights = new HashMap<>();
            owners.get(0).entries().forEach((name, cache) -> maxWeights.put(name, cache.metrics().getMaxWeight()));
            return maxWeights;
        }
    }

    @Test
    public void crossQueryTableCacheEnabledForPlainCatalog() {
        // A plain catalog (no per-user session, no REST vended credentials) has query-independent credentials,
        // so the cross-query RAW-table cache is built and enabled at the default 24h TTL — restoring the legacy
        // IcebergExternalMetaCache table cache. MUTATION: leaving it null/disabled for a plain catalog -> the
        // 3~7x remote loadTable amplification is not collapsed across queries -> assert below red.
        IcebergTableCache cache =
                new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext()).tableCacheForTest();
        Assertions.assertNotNull(cache, "a plain catalog must build the cross-query table cache");
        Assertions.assertTrue(cache.isEnabled(), "the default 24h TTL enables the cache");
    }

    @Test
    public void zeroTableTtlKeepsConnectorLoadsLiveWithAndWithoutQuota() throws Exception {
        for (String ttl : new String[] {"0"}) {
            for (String quotaKey : new String[] {"", "meta.cache.max-weight",
                    "meta.cache.iceberg.table.max-weight"}) {
                Map<String, String> properties = props(IcebergConnector.TABLE_CACHE_TTL_SECOND, ttl);
                if (!quotaKey.isEmpty()) {
                    properties.put(quotaKey, "1MB");
                }
                try (IcebergConnector connector =
                        new IcebergConnector(properties, new RecordingConnectorContext())) {
                    IcebergTableCache tables = connector.tableCacheForTest();
                    IcebergLatestSnapshotCache snapshots = connector.latestSnapshotCacheForTest();
                    TableIdentifier id = TableIdentifier.of("db1", "t1");
                    AtomicInteger loads = new AtomicInteger();
                    Supplier<IcebergLatestSnapshotCache.CachedSnapshot> loader = () -> {
                        Table table = tables.getOrLoad(id, () -> fakeTable(
                                Integer.toString(loads.incrementAndGet())));
                        return new IcebergLatestSnapshotCache.CachedSnapshot(
                                Long.parseLong(table.name()), table.schema().schemaId());
                    };
                    Assertions.assertEquals(1L, snapshots.getOrLoad(id, loader).snapshotId);
                    Assertions.assertEquals(2L, snapshots.getOrLoad(id, loader).snapshotId);
                    Assertions.assertEquals(2, loads.get());
                    Assertions.assertFalse(tables.isEnabled(), ttl + " / " + quotaKey);
                    Assertions.assertEquals(0, tables.size());
                    Assertions.assertEquals(0, snapshots.size());
                    Assertions.assertFalse(connector.partitionCacheForTest().isEnabled());
                }
            }
        }
    }

    @Test
    public void noExpirationTableTtlKeepsEveryTableCacheOnLikeThePartitionTtl() throws Exception {
        // -1 means no expiration on the table knob too, as on the partition entry and every meta.cache ttl-second.
        // The partition entry inherits it when it has no TTL of its own. MUTATION: folding the table knob's -1 into
        // "disabled" -> table / partition caches off and the schema read live -> red.
        try (IcebergConnector connector = new IcebergConnector(
                props(IcebergConnector.TABLE_CACHE_TTL_SECOND, "-1"), new RecordingConnectorContext())) {
            Assertions.assertTrue(connector.tableCacheForTest().isEnabled());
            Assertions.assertTrue(connector.partitionCacheForTest().isEnabled());
            Assertions.assertEquals(OptionalLong.of(-1L), connector.schemaCacheTtlSecondOverride());
        }
    }

    @Test
    public void noExpirationTableTtlReadsTheSchemaLiveWhenEveryStatementLoadsTheTable() throws Exception {
        // REST vended credentials and iceberg.rest.session=user keep no cross-query table cache: every statement
        // loads the table, so queries bind the live schema whatever the TTL. At -1 the schema cache must read live
        // too, or DESC keeps listing a column that SELECT no longer binds after an external rename. A positive TTL
        // still passes through (DESC follows within the refresh interval). MUTATION: passing -1 through -> red.
        String[][] modes = {{"iceberg.rest.vended-credentials-enabled", "true"}, {"iceberg.rest.session", "user"}};
        for (String[] mode : modes) {
            Map<String, String> properties = new HashMap<>();
            properties.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
            properties.put(mode[0], mode[1]);
            properties.put(IcebergConnector.TABLE_CACHE_TTL_SECOND, "-1");
            try (IcebergConnector connector = new IcebergConnector(properties, new RecordingConnectorContext())) {
                Assertions.assertNull(connector.tableCacheForTest(), mode[0]);
                Assertions.assertEquals(OptionalLong.of(0L), connector.schemaCacheTtlSecondOverride(), mode[0]);
            }
            properties.put(IcebergConnector.TABLE_CACHE_TTL_SECOND, "600");
            try (IcebergConnector connector = new IcebergConnector(properties, new RecordingConnectorContext())) {
                Assertions.assertEquals(OptionalLong.of(600L), connector.schemaCacheTtlSecondOverride(), mode[0]);
            }
        }
    }

    @Test
    public void noExpirationTableTtlReadsSnapshotAndCommentLiveWhenEveryStatementLoadsTheTable() throws Exception {
        // With REST vended credentials a scan reads the table that its statement loaded. At -1 a kept snapshot would
        // not make queries repeatable; it would only tell an AUTO materialized view, whose task compares it, that
        // nothing changed until REFRESH. A positive TTL keeps both caches. MUTATION: handing the caches the table
        // entry's -1 -> the second statement gets the first snapshot and comment -> red.
        TableIdentifier id = TableIdentifier.of("db1", "t1");
        for (String ttl : new String[] {"-1", "600"}) {
            Map<String, String> properties = restProps(true, false);
            properties.put(IcebergConnector.TABLE_CACHE_TTL_SECOND, ttl);
            InMemoryCatalog catalog = new InMemoryCatalog();
            catalog.initialize("vended", Collections.emptyMap());
            catalog.createNamespace(Namespace.of("db1"));
            Table table = catalog.createTable(id, new Schema(Types.NestedField.required(1, "id",
                    Types.IntegerType.get())));
            table.updateProperties().set("comment", "first").commit();
            append(table, "first.parquet");
            long firstSnapshot = table.currentSnapshot().snapshotId();
            try (IcebergConnector connector = new IcebergConnector(properties, new RecordingConnectorContext())) {
                Field catalogField = IcebergConnector.class.getDeclaredField("icebergCatalog");
                catalogField.setAccessible(true);
                catalogField.set(connector, catalog);
                Assertions.assertEquals(firstSnapshot, pinnedSnapshotId(connector));
                Assertions.assertEquals("first", connector.getMetadata(null).getTableComment(null, "db1", "t1"));

                table.updateProperties().set("comment", "second").commit();
                append(table, "second.parquet");
                long secondSnapshot = table.currentSnapshot().snapshotId();
                boolean live = ttl.equals("-1");
                Assertions.assertEquals(live ? secondSnapshot : firstSnapshot, pinnedSnapshotId(connector), ttl);
                Assertions.assertEquals(live ? "second" : "first",
                        connector.getMetadata(null).getTableComment(null, "db1", "t1"), ttl);
            }
        }
    }

    /** The snapshot that a new statement pins {@code db1.t1} to. */
    private static long pinnedSnapshotId(IcebergConnector connector) {
        ConnectorMetadata metadata = connector.getMetadata(null);
        return metadata.beginQuerySnapshot(null, metadata.getTableHandle(null, "db1", "t1").orElseThrow())
                .orElseThrow().getSnapshotId();
    }

    private static void append(Table table, String path) {
        table.newAppend().appendFile(DataFiles.builder(table.spec()).withPath(path).withFormat("PARQUET")
                .withFileSizeInBytes(10).withRecordCount(1).build()).commit();
    }

    @Test
    public void schemaTtlOverrideReadsLiveForATtlBelowNoExpiration() {
        // DDL rejects a TTL below -1, but an HMS or Iceberg catalog created before that check can still carry one.
        // MUTATION: passing it through -> FE keeps the schema without expiry -> red.
        Assertions.assertEquals(OptionalLong.of(0L),
                new IcebergConnector(props(IcebergConnector.TABLE_CACHE_TTL_SECOND, "-2"),
                        new RecordingConnectorContext()).schemaCacheTtlSecondOverride());
    }

    @Test
    public void disabledTableEntryReadsSnapshotAndCommentLive() throws Exception {
        // table.enable=false and capacity=0 turn the table entry off, like ttl-second=0. The latest-snapshot
        // and comment caches take the table entry's keys, so they read live too, and the latest schema bypasses the
        // name-keyed schema cache. MUTATION: building them from ttl-second alone -> the first pin stays cached -> red.
        for (String[] off : new String[][] {
                {IcebergConnector.TABLE_CACHE_ENABLE, "false"}, {IcebergConnector.TABLE_CACHE_CAPACITY, "0"}}) {
            try (IcebergConnector connector =
                    new IcebergConnector(props(off[0], off[1]), new RecordingConnectorContext())) {
                IcebergLatestSnapshotCache snapshots = connector.latestSnapshotCacheForTest();
                TableIdentifier id = TableIdentifier.of("db1", "t1");
                AtomicInteger loads = new AtomicInteger();
                Supplier<IcebergLatestSnapshotCache.CachedSnapshot> loader =
                        () -> new IcebergLatestSnapshotCache.CachedSnapshot(loads.incrementAndGet(), 0L);
                Assertions.assertEquals(1L, snapshots.getOrLoad(id, loader).snapshotId);
                Assertions.assertEquals(2L, snapshots.getOrLoad(id, loader).snapshotId, off[0]);
                Assertions.assertEquals(0, snapshots.size());
                Assertions.assertFalse(connector.tableCacheForTest().isEnabled(), off[0]);
                Assertions.assertEquals(OptionalLong.of(0L), connector.schemaCacheTtlSecondOverride(), off[0]);
            }
            Map<String, String> vended = restProps(true, false);
            vended.put(off[0], off[1]);
            try (IcebergConnector connector = new IcebergConnector(vended, new RecordingConnectorContext())) {
                Assertions.assertFalse(connector.latestSnapshotCacheForTest().isEnabled(), off[0]);
                Assertions.assertFalse(connector.commentCacheForTest().isEnabled(), off[0]);
            }
        }
    }

    @Test
    public void tableEntryKeysExceptMaxWeightSizeSnapshotAndCommentCaches() throws Exception {
        // The table entry's ttl-second and capacity also size these caches. Its max-weight bounds the table cache
        // only; the catalog and FE-global limits still bound them. MUTATION: the fixed default capacity -> red;
        // handing them the whole table spec, max-weight included -> red.
        Map<String, String> properties = restProps(true, false);
        properties.put(IcebergConnector.TABLE_CACHE_TTL_SECOND, "600");
        properties.put(IcebergConnector.TABLE_CACHE_CAPACITY, "7");
        properties.put("meta.cache.iceberg.table.max-weight", "1MB");
        try (IcebergConnector connector = new IcebergConnector(properties, new RecordingConnectorContext())) {
            List.of(connector.latestSnapshotCacheForTest().cacheSpecForTest(),
                    connector.commentCacheForTest().cacheSpecForTest()).forEach(spec -> {
                        Assertions.assertTrue(spec.isCacheEnabled());
                        Assertions.assertEquals(600L, spec.getTtlSecond());
                        Assertions.assertEquals(7L, spec.getCapacity());
                        Assertions.assertFalse(spec.isWeightBounded());
                    });
            Assertions.assertEquals(OptionalLong.of(600L), connector.schemaCacheTtlSecondOverride());
        }
    }

    @Test
    public void crossQueryTableCacheDisabledForVendedCredentials() {
        // REST vended-credentials: the cached raw table's FileIO carries a server-vended token that expires
        // within the query (iceberg keeps it fresh by reloading the table each query). A 24h-TTL cross-query hit
        // would hand BE an expired token (403 mid-scan), so this layer MUST be off (null); the query-scoped fat
        // handle still dedups within one query. MUTATION: building the cache for a vended catalog -> non-null -> red.
        Map<String, String> vended = new HashMap<>();
        vended.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        vended.put("iceberg.rest.vended-credentials-enabled", "true");
        Assertions.assertNull(
                new IcebergConnector(vended, new RecordingConnectorContext()).tableCacheForTest(),
                "a REST vended-credentials catalog must NOT build the cross-query table cache");
    }

    @Test
    public void crossQueryTableCacheDisabledForPerUserSession() {
        // iceberg.rest.session=user: the cached raw table carries per-user delegated FileIO, so sharing it
        // across users would leak credentials. This layer MUST be off (null) — the fat handle keeps within-query
        // dedup. MUTATION: building the cache for a session=user catalog -> tableCacheForTest non-null -> red.
        Map<String, String> session = new HashMap<>();
        session.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        session.put("iceberg.rest.session", "user");
        Assertions.assertNull(
                new IcebergConnector(session, new RecordingConnectorContext()).tableCacheForTest(),
                "a per-user session catalog must NOT build the cross-query table cache");
    }

    @Test
    public void refreshHooksInvalidateCrossQueryTableCache() {
        // The REFRESH hooks must clear the cross-query table cache (else external DDL/writes would stay invisible
        // beyond the pin): REFRESH TABLE drops one table, REFRESH DATABASE drops that db's tables, REFRESH
        // CATALOG drops everything — mirroring the latest-snapshot cache. MUTATION: an invalidate* hook not
        // touching tableCache -> a stale entry survives -> a size assert below red.
        IcebergConnector connector =
                new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        IcebergTableCache cache = connector.tableCacheForTest();
        Assertions.assertNotNull(cache);

        cache.getOrLoad(TableIdentifier.of("db1", "t1"), () -> fakeTable("db1.t1"));
        cache.getOrLoad(TableIdentifier.of("db1", "t2"), () -> fakeTable("db1.t2"));
        cache.getOrLoad(TableIdentifier.of("db2", "t1"), () -> fakeTable("db2.t1"));
        Assertions.assertEquals(3, cache.size());

        connector.invalidateTable("db1", "t1");
        Assertions.assertEquals(2, cache.size(), "REFRESH TABLE drops only that table");

        connector.invalidateDb("db1");
        Assertions.assertEquals(1, cache.size(), "REFRESH DATABASE drops that db's remaining tables");

        connector.invalidateAll();
        Assertions.assertEquals(0, cache.size(), "REFRESH CATALOG drops everything");
    }

    @Test
    public void closeInvalidatesCrossQueryTableCache() throws Exception {
        IcebergConnector connector =
                new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        IcebergTableCache cache = connector.tableCacheForTest();
        cache.getOrLoad(TableIdentifier.of("db1", "t1"), () -> fakeTable("db1.t1"));
        Assertions.assertEquals(1, cache.size());

        connector.close();

        Assertions.assertEquals(0, cache.size(), "connector teardown must release its table-cache ownership");
    }

    @Test
    public void directTableCleanupOnlyClosesTableOwnedFileIO() {
        RecordingFileIO tableFileIO = new RecordingFileIO();
        FakeIcebergTable table = (FakeIcebergTable) fakeTable("rest.table");
        table.setIo(tableFileIO);

        IcebergConnector.cachedTableCleanup(table, IcebergCatalogProperties.TYPE_REST).run();
        Assertions.assertEquals(0, tableFileIO.closeCalls,
                "REST FileIO is owned by the retained REST catalog generation and its FileIOTracker");

        IcebergConnector.cachedTableCleanup(table, IcebergCatalogProperties.TYPE_GLUE).run();
        Assertions.assertEquals(1, tableFileIO.closeCalls);

        IcebergConnector.cachedTableCleanup(table, IcebergCatalogProperties.TYPE_S3_TABLES).run();
        Assertions.assertEquals(2, tableFileIO.closeCalls);
    }

    @Test
    public void restConfigOnlyTableFileIOIsOwnedByTable() {
        RecordingFileIO catalogFileIO = new RecordingFileIO();
        RecordingFileIO configOnlyTableFileIO = new RecordingFileIO();

        Assertions.assertFalse(IcebergConnector.shouldCloseTableFileIO(
                IcebergCatalogProperties.TYPE_REST, catalogFileIO, catalogFileIO));
        Assertions.assertTrue(IcebergConnector.shouldCloseTableFileIO(
                IcebergCatalogProperties.TYPE_REST, configOnlyTableFileIO, catalogFileIO));
    }

    private static final class RecordingFileIO implements FileIO {
        private int closeCalls;

        @Override
        public InputFile newInputFile(String path) {
            throw new UnsupportedOperationException("not used");
        }

        @Override
        public OutputFile newOutputFile(String path) {
            throw new UnsupportedOperationException("not used");
        }

        @Override
        public void deleteFile(String path) {
            throw new UnsupportedOperationException("not used");
        }

        @Override
        public void close() {
            closeCalls++;
        }
    }

    // ============ PERF-02: partition-view cache (session=user gated) + invalidation ============

    private static IcebergPartitionCache.Key partKey(String db, String tbl, long snapshotId) {
        return new IcebergPartitionCache.Key(TableIdentifier.of(db, tbl), snapshotId, 0, 0);
    }

    @Test
    public void partitionCacheBuiltUnlessSessionUser() {
        // The partition-view cache stores pure metadata (no FileIO/credential), so unlike the table cache it stays
        // built for a REST vended-credentials catalog (a partition list carries no token). But under
        // iceberg.rest.session=user it is an AUTHORIZATION-sensitive projection -- a shared (no user dimension) hit
        // would disclose one user's partitions to a "can-list-cannot-load" principal -- so it is disabled (null)
        // there, holding the "session=user => no live cross-query metadata cache" invariant.
        // MUTATION: dropping the session=user gate -> non-null for session -> red; gating on the vended flag ->
        // null for vended -> red.
        Assertions.assertNotNull(
                new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext()).partitionCacheForTest(),
                "a plain catalog builds the partition cache");
        Map<String, String> vended = new HashMap<>();
        vended.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        vended.put("iceberg.rest.vended-credentials-enabled", "true");
        Assertions.assertNotNull(
                new IcebergConnector(vended, new RecordingConnectorContext()).partitionCacheForTest(),
                "a vended-credentials catalog still builds the partition cache (metadata carries no credentials)");
        Map<String, String> session = new HashMap<>();
        session.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        session.put("iceberg.rest.session", "user");
        Assertions.assertNull(
                new IcebergConnector(session, new RecordingConnectorContext()).partitionCacheForTest(),
                "a session=user catalog must NOT build the partition cache (per-user authz must not be bypassed)");
    }

    @Test
    public void refreshHooksInvalidatePartitionCache() {
        // The REFRESH hooks must clear the partition-view cache too (else external DDL/writes would stay invisible
        // beyond the pin): REFRESH TABLE drops that table's snapshot entries, REFRESH DATABASE that db's, REFRESH
        // CATALOG everything. MUTATION: an invalidate* hook not touching partitionCache -> a stale entry survives
        // -> a size assert below red.
        IcebergConnector connector =
                new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        IcebergPartitionCache cache = connector.partitionCacheForTest();
        Assertions.assertNotNull(cache);
        cache.getOrLoad(partKey("db1", "t1", 1L), Collections::emptyList);
        cache.getOrLoad(partKey("db1", "t1", 2L), Collections::emptyList);
        cache.getOrLoad(partKey("db1", "t2", 1L), Collections::emptyList);
        cache.getOrLoad(partKey("db2", "t1", 1L), Collections::emptyList);
        Assertions.assertEquals(4, cache.size());

        connector.invalidateTable("db1", "t1");
        Assertions.assertEquals(2, cache.size(), "REFRESH TABLE drops both snapshot entries of db1.t1");

        connector.invalidateDb("db1");
        Assertions.assertEquals(1, cache.size(), "REFRESH DATABASE drops db1's remaining table");

        connector.invalidateAll();
        Assertions.assertEquals(0, cache.size(), "REFRESH CATALOG drops everything");
    }

    private static Map<String, String> restProps(boolean vended, boolean sessionUser) {
        Map<String, String> m = new HashMap<>();
        m.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        if (vended) {
            m.put("iceberg.rest.vended-credentials-enabled", "true");
        }
        if (sessionUser) {
            m.put("iceberg.rest.session", "user");
        }
        return m;
    }

    private static IcebergCommentCache commentCacheOf(Map<String, String> props) {
        return new IcebergConnector(props, new RecordingConnectorContext()).commentCacheForTest();
    }

    @Test
    public void commentCacheBuiltOnlyForVendedNonSessionCatalog() {
        // PERF-05: the comment cache fills the gap PERF-01's tableCache leaves for vended-credentials catalogs, but
        // ONLY when NOT session=user -- a session=user comment cache would serve one user's comment to another
        // whose per-user loadTable authorization was never checked (a metadata disclosure). Plain catalogs already
        // reuse tableCache for the comment path, so no comment cache there either.
        // Plain catalog -> null (tableCache covers the comment path; no redundant cache).
        Assertions.assertNull(commentCacheOf(Collections.emptyMap()),
                "a plain catalog must NOT build the comment cache (tableCache already serves it)");
        // Vended, non-session -> built (the one flavor it is safe + useful for).
        Assertions.assertNotNull(commentCacheOf(restProps(true, false)),
                "a vended-credentials (non-session) catalog must build the comment cache");
        // session=user -> null (per-user authorization must not be bypassed by a shared cache).
        Assertions.assertNull(commentCacheOf(restProps(false, true)),
                "a session=user catalog must NOT build the comment cache (per-user authz)");
        // vended AND session=user -> null (session=user wins; !isUserSessionEnabled() gates it off).
        Assertions.assertNull(commentCacheOf(restProps(true, true)),
                "vended + session=user must NOT build the comment cache (session=user takes precedence)");
    }

    @Test
    public void refreshHooksInvalidateCommentCache() {
        // The REFRESH hooks must clear the comment cache too (else an external ALTER comment stays invisible beyond
        // the pin): REFRESH TABLE drops that table, REFRESH DATABASE that db, REFRESH CATALOG everything. MUTATION:
        // an invalidate* hook not touching commentCache -> a stale comment survives -> a size assert below red.
        IcebergConnector connector = new IcebergConnector(restProps(true, false), new RecordingConnectorContext());
        IcebergCommentCache cache = connector.commentCacheForTest();
        Assertions.assertNotNull(cache);
        cache.getOrLoad(TableIdentifier.of("db1", "t1"), () -> "c1");
        cache.getOrLoad(TableIdentifier.of("db1", "t2"), () -> "c2");
        cache.getOrLoad(TableIdentifier.of("db2", "t1"), () -> "c3");
        Assertions.assertEquals(3, cache.size());

        connector.invalidateTable("db1", "t1");
        Assertions.assertEquals(2, cache.size(), "REFRESH TABLE drops db1.t1");

        connector.invalidateDb("db1");
        Assertions.assertEquals(1, cache.size(), "REFRESH DATABASE drops db1's remaining table");

        connector.invalidateAll();
        Assertions.assertEquals(0, cache.size(), "REFRESH CATALOG drops everything");
    }

    // ============ PERF-06: derived partition-view cache A (session=user gated) + invalidation ============

    @Test
    public void partitionViewCacheBuiltUnlessSessionUser() {
        // Cache A (the derived partition-view cache) stores pure metadata (a partition view carries no
        // FileIO/credential), so like the partition cache it stays built for a REST vended-credentials catalog. But
        // under iceberg.rest.session=user it is an AUTHORIZATION-sensitive projection -- a shared (no user
        // dimension) hit would disclose one user's partition view -- so BOTH typed instances are disabled (null)
        // there. MUTATION: dropping the session=user gate -> non-null for session -> red; gating on the vended flag
        // -> null for vended -> red.
        IcebergConnector plain = new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        Assertions.assertNotNull(plain.mvccPartitionViewCacheForTest(), "a plain catalog builds the MVCC view cache");
        Assertions.assertNotNull(plain.listPartitionsViewCacheForTest(),
                "a plain catalog builds the listPartitions view cache");
        Map<String, String> vended = new HashMap<>();
        vended.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        vended.put("iceberg.rest.vended-credentials-enabled", "true");
        IcebergConnector vendedConn = new IcebergConnector(vended, new RecordingConnectorContext());
        Assertions.assertNotNull(vendedConn.mvccPartitionViewCacheForTest(),
                "a vended-credentials catalog still builds the MVCC view cache (metadata carries no credentials)");
        Assertions.assertNotNull(vendedConn.listPartitionsViewCacheForTest(),
                "a vended-credentials catalog still builds the listPartitions view cache");
        Map<String, String> session = new HashMap<>();
        session.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        session.put("iceberg.rest.session", "user");
        IcebergConnector sessionConn = new IcebergConnector(session, new RecordingConnectorContext());
        Assertions.assertNull(sessionConn.mvccPartitionViewCacheForTest(),
                "a session=user catalog must NOT build the MVCC view cache (per-user authz must not be bypassed)");
        Assertions.assertNull(sessionConn.listPartitionsViewCacheForTest(),
                "a session=user catalog must NOT build the listPartitions view cache");
    }

    @Test
    public void refreshHooksInvalidatePartitionViewCache() {
        // The REFRESH hooks must clear cache A too (else external DDL/writes stay invisible beyond the pin): REFRESH
        // TABLE drops that table's snapshot entries, REFRESH DATABASE that db's, REFRESH CATALOG everything. Asserted
        // via a counting loader (the framework's size() is package-private): after invalidation the loader must run
        // again. MUTATION: an invalidate* hook not routed to the view cache -> the entry survives -> loader not
        // re-run -> a loads assert below red.
        IcebergConnector connector =
                new IcebergConnector(Collections.emptyMap(), new RecordingConnectorContext());
        ConnectorMetadataCache<List<ConnectorPartitionInfo>> cache = connector.listPartitionsViewCacheForTest();
        Assertions.assertNotNull(cache);
        int[] loads = {0};
        Supplier<List<ConnectorPartitionInfo>> loader = () -> {
            loads[0]++;
            return Collections.emptyList();
        };
        ConnectorTableKey db1t1 = new ConnectorTableKey("db1", "t1", 1L, 1L);
        ConnectorTableKey db1t2 = new ConnectorTableKey("db1", "t2", 1L, 1L);
        ConnectorTableKey db2t1 = new ConnectorTableKey("db2", "t1", 1L, 1L);

        // REFRESH TABLE db1.t1 -> only db1.t1 re-loads.
        cache.get(db1t1, loader);
        cache.get(db1t1, loader);
        Assertions.assertEquals(1, loads[0], "second get is a hit");
        connector.invalidateTable("db1", "t1");
        cache.get(db1t1, loader);
        Assertions.assertEquals(2, loads[0], "REFRESH TABLE forces a reload of db1.t1");

        // REFRESH DATABASE db1 -> db1.t2 re-loads; db2.t1 unaffected.
        cache.get(db1t2, loader);   // loads=3 (miss)
        cache.get(db2t1, loader);   // loads=4 (miss)
        cache.get(db1t2, loader);   // hit
        cache.get(db2t1, loader);   // hit
        Assertions.assertEquals(4, loads[0]);
        connector.invalidateDb("db1");
        cache.get(db2t1, loader);   // db2 untouched -> hit
        Assertions.assertEquals(4, loads[0], "REFRESH DATABASE db1 must NOT drop db2's entries");
        cache.get(db1t2, loader);   // db1.t2 dropped -> miss
        Assertions.assertEquals(5, loads[0], "REFRESH DATABASE db1 drops db1's entries");

        // REFRESH CATALOG -> everything re-loads.
        connector.invalidateAll();
        cache.get(db2t1, loader);
        Assertions.assertEquals(6, loads[0], "REFRESH CATALOG drops everything");
    }

    @Test
    public void invalidateHooksNoThrowForSessionUserPartitionViewCaches() {
        // Under session=user cache A's two instances are null; the invalidate hooks must null-guard them (no NPE).
        // MUTATION: an unguarded view-cache invalidate on a nulled field -> NPE -> red.
        Map<String, String> session = new HashMap<>();
        session.put(IcebergCatalogProperties.ICEBERG_CATALOG_TYPE, IcebergCatalogProperties.TYPE_REST);
        session.put("iceberg.rest.session", "user");
        IcebergConnector connector = new IcebergConnector(session, new RecordingConnectorContext());
        Assertions.assertNull(connector.mvccPartitionViewCacheForTest());
        Assertions.assertNull(connector.listPartitionsViewCacheForTest());
        Assertions.assertDoesNotThrow(() -> connector.invalidateTable("db1", "t1"));
        Assertions.assertDoesNotThrow(() -> connector.invalidateDb("db1"));
        Assertions.assertDoesNotThrow(connector::invalidateAll);
    }
}
