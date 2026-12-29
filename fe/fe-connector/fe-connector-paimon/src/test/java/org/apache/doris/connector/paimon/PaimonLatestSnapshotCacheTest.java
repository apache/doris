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

import org.apache.paimon.catalog.Identifier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unit tests for {@link PaimonLatestSnapshotCache} (data-snapshot caching, CI 973411). The cache is now backed
 * by the shared {@link org.apache.doris.connector.cache.MetaCache} framework; these tests cover the
 * adapter's contract — within-TTL stability, the {@code ttl = 0} disable, and invalidation. Timed-expiry
 * mechanics are the framework's responsibility (the ttl→duration mapping is unit-tested in the framework
 * module's {@code CacheSpecTest}; Caffeine {@code expireAfterAccess} itself is the library's behavior), so they
 * are not re-proven here (no injectable clock).
 */
public class PaimonLatestSnapshotCacheTest {

    private static Identifier id() {
        return Identifier.create("db", "t");
    }

    /** A pin whose schema id differs from its snapshot id, so a test can tell the two apart. */
    private static PaimonLatestSnapshotCache.LatestPin pin(long snapshotId) {
        return new PaimonLatestSnapshotCache.LatestPin(snapshotId, Optional.of(
                new PaimonCatalogOps.PaimonSchemaSnapshot(snapshotId + 100, Collections.emptyList(),
                        Collections.emptyList(), Collections.emptyList())));
    }

    @Test
    public void cachesWithinTtlAndServesStaleId() {
        AtomicInteger loads = new AtomicInteger();
        PaimonLatestSnapshotCache c = new PaimonLatestSnapshotCache(100, 1000);

        long first = c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return pin(1L);
        }).snapshotId;
        // Second read within TTL must return the CACHED id (1), NOT the new live id (2) -> this is what
        // pins the with-cache catalog to the old snapshot after an external write. MUTATION: serving live
        // every call -> returns 2 -> red.
        long second = c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return pin(2L);
        }).snapshotId;
        Assertions.assertEquals(1L, first);
        Assertions.assertEquals(1L, second, "within TTL the cached snapshot id must be served");
        // The schema id is cached with the snapshot id: a query binds it and DESC reads it, so both see one schema.
        Assertions.assertEquals(101L, c.getOrLoad(id(), () -> pin(2L)).schemaId(),
                "within TTL the schema id cached with the snapshot id must be served");
        Assertions.assertEquals(1, loads.get(), "the live loader must run exactly once within TTL");
        Assertions.assertTrue(c.isEnabled());
    }

    @Test
    public void ttlZeroDisablesCachingAlwaysLive() {
        AtomicInteger loads = new AtomicInteger();
        PaimonLatestSnapshotCache c = new PaimonLatestSnapshotCache(0, 1000);
        c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return pin(1L);
        });
        long second = c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return pin(2L);
        }).snapshotId;
        // ttl-second=0 (the no-cache catalog) must read live every time. MUTATION: caching despite ttl=0
        // -> loads==1 / second==1 -> red.
        Assertions.assertEquals(2L, second, "ttl-second=0 must always read the live id");
        Assertions.assertEquals(2, loads.get());
        Assertions.assertFalse(c.isEnabled());
        Assertions.assertEquals(0, c.size(), "ttl-second=0 must not store anything");
    }

    @Test
    public void noExpirationTtlPinsTheIdUntilInvalidated() {
        // ttl-second=-1 means no expiration (and no background refresh), like every meta.cache ttl-second: the pin
        // stays until REFRESH. MUTATION: folding -1 into "disabled" -> second read is live (2) -> red.
        AtomicInteger loads = new AtomicInteger();
        PaimonLatestSnapshotCache c = new PaimonLatestSnapshotCache(-1, 1000);
        c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return pin(1L);
        });
        long second = c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return pin(2L);
        }).snapshotId;
        Assertions.assertEquals(1L, second, "ttl-second=-1 keeps the pinned id");
        Assertions.assertEquals(1, loads.get());
        Assertions.assertTrue(c.isEnabled());
        c.invalidate(id());
        Assertions.assertEquals(3L, c.getOrLoad(id(), () -> pin(3L)).snapshotId, "REFRESH still moves it");
    }

    @Test
    public void hotPinIsRefreshedByTheCatalogLoaderAfterTheInterval() throws Exception {
        // A pinned id that keeps being read is reloaded in the background once it is older than FE's refresh
        // interval, by the connector's catalog-level loader rather than the query's. -1 never refreshes.
        // MUTATION: no autoRefresh on the definition -> nothing queued, id stays 1 -> red.
        Queue<Runnable> refreshes = new ArrayDeque<>();
        MetaCacheGovernance.configureAutoRefresh(Duration.ofNanos(1), refreshes::add);
        try {
            PaimonLatestSnapshotCache hot = new PaimonLatestSnapshotCache(
                    CatalogMetaCache.unmanaged(), 3600, 1000, identifier -> pin(42L));
            PaimonLatestSnapshotCache pinned = new PaimonLatestSnapshotCache(
                    CatalogMetaCache.unmanaged(), -1, 1000, identifier -> pin(42L));
            Assertions.assertEquals(1L, hot.getOrLoad(id(), () -> pin(1L)).snapshotId);
            Assertions.assertEquals(1L, pinned.getOrLoad(id(), () -> pin(1L)).snapshotId);
            Thread.sleep(2);
            Assertions.assertEquals(1L, hot.getOrLoad(id(), () -> pin(7L)).snapshotId,
                    "the stale pin serves while refreshing");
            Assertions.assertEquals(1L, pinned.getOrLoad(id(), () -> pin(7L)).snapshotId);
            Assertions.assertEquals(1, refreshes.size(), "only the positive TTL schedules a refresh");
            refreshes.poll().run();
            Assertions.assertEquals(42L, hot.getOrLoad(id(), () -> pin(7L)).snapshotId);
            Assertions.assertEquals(1L, pinned.getOrLoad(id(), () -> pin(7L)).snapshotId);
        } finally {
            MetaCacheGovernance.configureAutoRefresh(null, null);
        }
    }

    @Test
    public void invalidateForcesReload() {
        AtomicInteger loads = new AtomicInteger();
        PaimonLatestSnapshotCache c = new PaimonLatestSnapshotCache(100, 1000);
        c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return pin(1L);
        });
        c.invalidate(id());
        // After REFRESH TABLE invalidation the next read goes live (sees 2). MUTATION: invalidate not
        // clearing -> returns cached 1 / loads==1 -> red.
        long after = c.getOrLoad(id(), () -> {
            loads.incrementAndGet();
            return pin(2L);
        }).snapshotId;
        Assertions.assertEquals(2L, after);
        Assertions.assertEquals(2, loads.get());
    }

    @Test
    public void invalidateAllClearsEverything() {
        PaimonLatestSnapshotCache c = new PaimonLatestSnapshotCache(100, 1000);
        c.getOrLoad(Identifier.create("db", "t1"), () -> pin(1L));
        c.getOrLoad(Identifier.create("db", "t2"), () -> pin(2L));
        Assertions.assertEquals(2, c.size());
        c.invalidateAll();
        Assertions.assertEquals(0, c.size());
    }

    @Test
    public void invalidateDbClearsOnlyThatDbsTables() {
        AtomicInteger loads = new AtomicInteger();
        PaimonLatestSnapshotCache c = new PaimonLatestSnapshotCache(100, 1000);
        c.getOrLoad(Identifier.create("db1", "t1"), () -> pin(1L));
        c.getOrLoad(Identifier.create("db1", "t2"), () -> pin(2L));
        c.getOrLoad(Identifier.create("db2", "t1"), () -> pin(3L));
        Assertions.assertEquals(3, c.size());

        // REFRESH DATABASE db1 (or a Doris DROP DATABASE db1) must drop BOTH db1 tables and leave db2 intact.
        // MUTATION: invalidateDb a no-op (the inherited SPI default this fix replaces) -> db1.t1 still cached
        // -> loads stays 0 / after == 1 -> red.
        c.invalidateDb("db1");
        Assertions.assertEquals(1, c.size(), "only db2's single entry must survive");

        long afterDb1 = c.getOrLoad(Identifier.create("db1", "t1"), () -> {
            loads.incrementAndGet();
            return pin(9L);
        }).snapshotId;
        Assertions.assertEquals(9L, afterDb1, "db1.t1 must reload live after invalidateDb");
        Assertions.assertEquals(1, loads.get());

        long db2 = c.getOrLoad(Identifier.create("db2", "t1"), () -> {
            loads.incrementAndGet();
            return pin(7L);
        }).snapshotId;
        Assertions.assertEquals(3L, db2, "db2 must keep its cached id (not dropped by invalidateDb(db1))");
        Assertions.assertEquals(1, loads.get(), "db2 read must be a hit (no extra load)");
    }
}
