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
import org.apache.doris.connector.cache.MetaCacheGovernance;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccPartitionView;
import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics;
import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics.ColumnNdv;

import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unit tests for {@link IcebergLatestSnapshotCache} (mirrors PaimonLatestSnapshotCacheTest). The cache is now
 * backed by the shared {@link org.apache.doris.connector.cache.MetaCache} framework; these tests cover the
 * adapter's contract — within-TTL stability, the {@code ttl = 0} disable, and invalidation. Timed-expiry
 * mechanics are the framework's responsibility (the ttl→duration mapping is unit-tested in the framework
 * module's {@code CacheSpecTest}; Caffeine {@code expireAfterAccess} itself is the library's behavior), so they
 * are not re-proven here (no injectable clock).
 */
public class IcebergLatestSnapshotCacheTest {

    private static TableIdentifier id() {
        return TableIdentifier.of("db", "t");
    }

    @Test
    public void wideStatisticsFitWithinTheCacheBudget() {
        Map<Integer, ColumnNdv> columns = new HashMap<>();
        for (int id = 1; id <= 5100; id++) {
            columns.put(id, new ColumnNdv(id, 1000));
        }
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            IcebergLatestSnapshotCache cache = new IcebergLatestSnapshotCache(owner,
                    CacheSpec.ofWeight(true, 100, 10, 1024L * 1024L));
            IcebergLatestSnapshotCache.CachedSnapshot pin = cache.getOrLoad(id(),
                    () -> new IcebergLatestSnapshotCache.CachedSnapshot(1, 1,
                            ConnectorMvccPartitionView.Style.UNPARTITIONED,
                            new ConnectorSnapshotStatistics(10000, columns)));
            Assertions.assertSame(pin, cache.getOrLoad(id(), () -> Assertions.fail("Unexpected metadata reload")));
        }
    }

    @Test
    public void cachesWithinTtlAndServesStaleSnapshot() {
        AtomicInteger loads = new AtomicInteger();
        IcebergLatestSnapshotCache c = new IcebergLatestSnapshotCache(100, 1000);

        IcebergLatestSnapshotCache.CachedSnapshot first = c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return new IcebergLatestSnapshotCache.CachedSnapshot(1L, 11L);
        });
        // Second read within TTL must return the CACHED snapshot (1/11), NOT the new live one (2/22) -> this is
        // what pins a query to the old snapshot after an external write. MUTATION: serving live every call ->
        // returns 2/22 -> red.
        IcebergLatestSnapshotCache.CachedSnapshot second = c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return new IcebergLatestSnapshotCache.CachedSnapshot(2L, 22L);
        });
        Assertions.assertEquals(1L, first.snapshotId);
        Assertions.assertEquals(11L, first.schemaId);
        Assertions.assertEquals(1L, second.snapshotId, "within TTL the cached snapshot id must be served");
        // BOTH ids must be pinned atomically. MUTATION: caching only snapshotId and re-reading schemaId live ->
        // second.schemaId == 22 -> red. The paimon cache pins its pair the same way.
        Assertions.assertEquals(11L, second.schemaId, "within TTL the cached schema id must be served too");
        Assertions.assertEquals(1, loads.get(), "the live loader must run exactly once within TTL");
        Assertions.assertTrue(c.isEnabled());
    }

    @Test
    public void ttlZeroDisablesCachingAlwaysLive() {
        AtomicInteger loads = new AtomicInteger();
        IcebergLatestSnapshotCache c = new IcebergLatestSnapshotCache(0, 1000);
        c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return new IcebergLatestSnapshotCache.CachedSnapshot(1L, 11L);
        });
        IcebergLatestSnapshotCache.CachedSnapshot second = c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return new IcebergLatestSnapshotCache.CachedSnapshot(2L, 22L);
        });
        // ttl-second=0 (the no-cache catalog) must read live every time. MUTATION: caching despite ttl=0 ->
        // loads==1 / second==1 -> red.
        Assertions.assertEquals(2L, second.snapshotId, "ttl-second=0 must always read the live snapshot");
        Assertions.assertEquals(22L, second.schemaId);
        Assertions.assertEquals(2, loads.get());
        Assertions.assertFalse(c.isEnabled());
        Assertions.assertEquals(0, c.size(), "ttl-second=0 must not store anything");
    }

    @Test
    public void noExpirationTtlKeepsTheFirstLoad() {
        // ttl-second=-1 means no expiration (and no background refresh), like every meta.cache ttl-second.
        // MUTATION: folding -1 into "disabled" -> the second read loads again -> red.
        AtomicInteger loads = new AtomicInteger();
        IcebergLatestSnapshotCache c = new IcebergLatestSnapshotCache(-1, 1000);
        c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return new IcebergLatestSnapshotCache.CachedSnapshot(1L, 11L);
        });
        IcebergLatestSnapshotCache.CachedSnapshot second = c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return new IcebergLatestSnapshotCache.CachedSnapshot(2L, 22L);
        });
        Assertions.assertEquals(1L, second.snapshotId, "ttl-second=-1 keeps the pinned snapshot");
        Assertions.assertEquals(1, loads.get());
        Assertions.assertTrue(c.isEnabled());
    }

    @Test
    public void invalidateForcesReload() {
        AtomicInteger loads = new AtomicInteger();
        IcebergLatestSnapshotCache c = new IcebergLatestSnapshotCache(100, 1000);
        c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return new IcebergLatestSnapshotCache.CachedSnapshot(1L, 11L);
        });
        c.invalidate(id());
        // After REFRESH TABLE invalidation the next read goes live (sees 2). MUTATION: invalidate not clearing
        // -> returns cached 1 / loads==1 -> red.
        IcebergLatestSnapshotCache.CachedSnapshot after = c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return new IcebergLatestSnapshotCache.CachedSnapshot(2L, 22L);
        });
        Assertions.assertEquals(2L, after.snapshotId);
        Assertions.assertEquals(2, loads.get());
    }

    @Test
    public void invalidateAllClearsEverything() {
        IcebergLatestSnapshotCache c = new IcebergLatestSnapshotCache(100, 1000);
        c.getOrLoad(TableIdentifier.of("db", "t1"),
                () -> new IcebergLatestSnapshotCache.CachedSnapshot(1L, 11L));
        c.getOrLoad(TableIdentifier.of("db", "t2"),
                () -> new IcebergLatestSnapshotCache.CachedSnapshot(2L, 22L));
        Assertions.assertEquals(2, c.size());
        c.invalidateAll();
        Assertions.assertEquals(0, c.size());
    }

    @Test
    public void invalidateDbClearsOnlyThatDbsTables() {
        AtomicInteger loads = new AtomicInteger();
        IcebergLatestSnapshotCache c = new IcebergLatestSnapshotCache(100, 1000);
        c.getOrLoad(TableIdentifier.of("db1", "t1"),
                () -> new IcebergLatestSnapshotCache.CachedSnapshot(1L, 11L));
        c.getOrLoad(TableIdentifier.of("db1", "t2"),
                () -> new IcebergLatestSnapshotCache.CachedSnapshot(2L, 22L));
        c.getOrLoad(TableIdentifier.of("db2", "t1"),
                () -> new IcebergLatestSnapshotCache.CachedSnapshot(3L, 33L));
        Assertions.assertEquals(3, c.size());

        // REFRESH DATABASE db1 (or a Doris DROP DATABASE db1) must drop BOTH db1 tables and leave db2 intact.
        // MUTATION: invalidateDb a no-op (the inherited SPI default this fix replaces) -> db1.t1 still cached
        // -> loads stays 0 / after.snapshotId == 1 -> red.
        c.invalidateDb("db1");
        Assertions.assertEquals(1, c.size(), "only db2's single entry must survive");

        IcebergLatestSnapshotCache.CachedSnapshot afterDb1 = c.getOrLoad(TableIdentifier.of("db1", "t1"), () -> {
            loads.incrementAndGet();
            return new IcebergLatestSnapshotCache.CachedSnapshot(9L, 99L);
        });
        Assertions.assertEquals(9L, afterDb1.snapshotId, "db1.t1 must reload live after invalidateDb");
        Assertions.assertEquals(1, loads.get());

        // db2 was untouched: still the original pin, no reload.
        IcebergLatestSnapshotCache.CachedSnapshot db2 = c.getOrLoad(TableIdentifier.of("db2", "t1"), () -> {
            loads.incrementAndGet();
            return new IcebergLatestSnapshotCache.CachedSnapshot(7L, 77L);
        });
        Assertions.assertEquals(3L, db2.snapshotId, "db2 must keep its cached pin (not dropped by invalidateDb(db1))");
        Assertions.assertEquals(1, loads.get(), "db2 read must be a hit (no extra load)");
    }

    @Test
    public void dueReadReloadsTheSnapshotAndSchemaIdsWithTheCatalogLoader() throws Exception {
        // The connector builds this cache with a catalog-level loader, which a read after FE's refresh interval runs
        // in the background. MUTATION: no autoRefresh registration for the loader -> nothing queued, 1/11 stays ->
        // red.
        Queue<Runnable> refreshes = new ArrayDeque<>();
        MetaCacheGovernance.configureAutoRefresh(Duration.ofNanos(1), refreshes::add);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            ConnectorSnapshotStatistics statistics = new ConnectorSnapshotStatistics(100,
                    Map.of(1, new ColumnNdv(5, 1)));
            IcebergLatestSnapshotCache c = new IcebergLatestSnapshotCache(owner, CacheSpec.of(true, 100, 1000),
                    identifier -> new IcebergLatestSnapshotCache.CachedSnapshot(2L, 22L,
                            ConnectorMvccPartitionView.Style.UNPARTITIONED, statistics));
            c.getOrLoad(id(), () -> new IcebergLatestSnapshotCache.CachedSnapshot(1L, 11L));
            Thread.sleep(2);
            Assertions.assertEquals(1L, c.getOrLoad(id(),
                    () -> new IcebergLatestSnapshotCache.CachedSnapshot(3L, 33L)).snapshotId,
                    "the cached pin serves while its refresh is pending");
            Assertions.assertEquals(1, refreshes.size());
            Runnable refresh;
            while ((refresh = refreshes.poll()) != null) {
                refresh.run();
            }
            IcebergLatestSnapshotCache.CachedSnapshot refreshed = c.getOrLoad(id(),
                    () -> new IcebergLatestSnapshotCache.CachedSnapshot(3L, 33L));
            Assertions.assertEquals(2L, refreshed.snapshotId);
            Assertions.assertEquals(22L, refreshed.schemaId);
            Assertions.assertEquals(statistics, refreshed.statistics);
        } finally {
            MetaCacheGovernance.configureAutoRefresh(null, null);
        }
    }
}
