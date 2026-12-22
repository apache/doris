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

package org.apache.doris.connector.cache;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unit tests for {@link ConnectorMetadataCache} — the GENERIC (engine-agnostic) cache A of the
 * external-partition-derived-cache design (design doc {@code 2026-07-20-external-partition-derived-cache-design.md}
 * §5). Mirrors {@link org.apache.doris.connector.iceberg.IcebergPartitionCache}'s test shape (that class is the
 * iceberg-specific ancestor this generic framework is modeled on), but with a generic string value type ({@code V})
 * since this module must not depend on any engine-specific type. Covers: miss-then-hit, distinct-snapshot keying,
 * per-table / per-db / whole-cache invalidation, and the disabled-cache bypass (both {@code enable=false} and
 * {@code ttl-second=0}).
 */
public class ConnectorMetadataCacheTest {

    private static final String ENGINE = "testengine";

    private static ConnectorTableKey key(String db, String table, long snapshotId, long schemaId) {
        return new ConnectorTableKey(db, table, snapshotId, schemaId);
    }

    private static ConnectorTableKey key(
            String db, String table, long snapshotId, long schemaId, long metadataGeneration) {
        return new ConnectorTableKey(db, table, snapshotId, schemaId, metadataGeneration);
    }

    private static ConnectorMetadataCache<String> newCache() {
        return new ConnectorMetadataCache<>(ENGINE, "partition_view", new HashMap<>());
    }

    @Test
    public void missThenHitLoaderRunsOnceWithinTtl() {
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = newCache();

        String first = cache.get(key("db", "t", 5L, 1L), () -> {
            loads.incrementAndGet();
            return "view-v1";
        });
        // Second read of the SAME key must be served from cache, NOT re-invoke the loader -- this is the whole
        // point of memoizing the expensive partition enumeration across queries. MUTATION: always calling the
        // loader -> second != first / loads == 2 -> red.
        String second = cache.get(key("db", "t", 5L, 1L), () -> {
            loads.incrementAndGet();
            return "view-v2";
        });

        Assertions.assertEquals("view-v1", first);
        Assertions.assertEquals("view-v1", second, "within TTL the cached value must be served, not a fresh load");
        Assertions.assertEquals(1, loads.get(), "the loader must run exactly once for the same key");
        Assertions.assertTrue(cache.isEnabled());
    }

    @Test
    public void differentSnapshotIdIsADistinctEntry() {
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = newCache();

        cache.get(key("db", "t", 1L, 1L), () -> {
            loads.incrementAndGet();
            return "snap-1";
        });
        // A new commit yields a new snapshotId -> a distinct key -> the loader must run again. MUTATION: keying
        // by (db, table) only (ignoring snapshotId/schemaId) -> loads stays 1 / serves the stale snap-1 value.
        String second = cache.get(key("db", "t", 2L, 1L), () -> {
            loads.incrementAndGet();
            return "snap-2";
        });

        Assertions.assertEquals("snap-2", second);
        Assertions.assertEquals(2, loads.get(), "distinct snapshotId must trigger a distinct load");
    }

    @Test
    public void differentSchemaIdIsADistinctEntry() {
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = newCache();

        cache.get(key("db", "t", 1L, 1L), () -> {
            loads.incrementAndGet();
            return "schema-1";
        });
        // schemaId is part of the key too (paimon evolves schema independently of snapshot). MUTATION: dropping
        // schemaId from equals/hashCode -> this second call would incorrectly hit -> loads stays 1.
        String second = cache.get(key("db", "t", 1L, 2L), () -> {
            loads.incrementAndGet();
            return "schema-2";
        });

        Assertions.assertEquals("schema-2", second);
        Assertions.assertEquals(2, loads.get(), "distinct schemaId must trigger a distinct load");
    }

    @Test
    public void differentMetadataGenerationIsADistinctEntry() {
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = newCache();

        cache.get(key("db", "t", 1L, 1L, 10L), () -> "generation-10");
        String second = cache.get(key("db", "t", 1L, 1L, 11L), () -> {
            loads.incrementAndGet();
            return "generation-11";
        });

        // Some table metadata evolves independently of both snapshot and schema; treating this axis as part of
        // key identity prevents a connector from serving a derived view built for the preceding generation.
        Assertions.assertEquals("generation-11", second);
        Assertions.assertEquals(1, loads.get(), "a distinct metadata generation must trigger a distinct load");
    }

    @Test
    public void invalidateTableEvictsAllSnapshotsOfThatTableOnly() {
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = newCache();

        cache.get(key("db", "t", 1L, 1L), () -> "v1");
        cache.get(key("db", "t", 2L, 1L), () -> "v2");
        cache.get(key("db", "other", 1L, 1L), () -> "v3");

        // REFRESH TABLE db.t must drop BOTH snapshot entries of db.t and leave db.other intact. MUTATION:
        // invalidating a single (db, table, snapshotId) key instead of every snapshot of the table -> the
        // reload below would still hit the stale "v1".
        cache.invalidateTable("db", "t");

        String reload = cache.get(key("db", "t", 1L, 1L), () -> {
            loads.incrementAndGet();
            return "v1-reloaded";
        });
        Assertions.assertEquals("v1-reloaded", reload, "invalidateTable must force a fresh load for db.t");
        Assertions.assertEquals(1, loads.get());

        // db.other must be untouched by the db.t invalidation.
        AtomicInteger otherLoads = new AtomicInteger();
        String other = cache.get(key("db", "other", 1L, 1L), () -> {
            otherLoads.incrementAndGet();
            return "v3-should-not-reload";
        });
        Assertions.assertEquals("v3", other, "invalidateTable(db, t) must not touch db.other");
        Assertions.assertEquals(0, otherLoads.get());
    }

    @Test
    public void invalidateDbClearsOnlyThatDbsTables() {
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = newCache();

        cache.get(key("db1", "t1", 1L, 1L), () -> "a");
        cache.get(key("db1", "t2", 1L, 1L), () -> "b");
        cache.get(key("db2", "t1", 1L, 1L), () -> "c");

        // REFRESH DATABASE db1 must drop every table of db1 and leave db2 intact. MUTATION: invalidateDb acting
        // like invalidateAll (or a no-op) -> either db2 also reloads, or db1 does not.
        cache.invalidateDb("db1");

        String reloadedT1 = cache.get(key("db1", "t1", 1L, 1L), () -> {
            loads.incrementAndGet();
            return "a-reloaded";
        });
        Assertions.assertEquals("a-reloaded", reloadedT1);
        Assertions.assertEquals(1, loads.get());

        AtomicInteger db2Loads = new AtomicInteger();
        String db2Value = cache.get(key("db2", "t1", 1L, 1L), () -> {
            db2Loads.incrementAndGet();
            return "c-should-not-reload";
        });
        Assertions.assertEquals("c", db2Value, "invalidateDb(db1) must not touch db2");
        Assertions.assertEquals(0, db2Loads.get());
    }

    @Test
    public void invalidateAllClearsEveryEntry() {
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = newCache();

        cache.get(key("db1", "t1", 1L, 1L), () -> "a");
        cache.get(key("db2", "t2", 1L, 1L), () -> "b");

        cache.invalidateAll();

        String reloaded = cache.get(key("db1", "t1", 1L, 1L), () -> {
            loads.incrementAndGet();
            return "a-reloaded";
        });
        Assertions.assertEquals("a-reloaded", reloaded, "invalidateAll must drop every entry");
        Assertions.assertEquals(1, loads.get());
    }

    @Test
    public void enableFalseDisablesCacheAlwaysLoads() {
        AtomicInteger loads = new AtomicInteger();
        Map<String, String> props = new HashMap<>();
        props.put("meta.cache." + ENGINE + ".partition_view.enable", "false");
        ConnectorMetadataCache<String> cache = new ConnectorMetadataCache<>(ENGINE, "partition_view", props);

        String first = cache.get(key("db", "t", 5L, 1L), () -> {
            loads.incrementAndGet();
            return "v1";
        });
        // enable=false must bypass the cache entirely -- every call re-invokes the loader. MUTATION: ignoring the
        // enable=false property -> second call would return "v1" (cached) / loads would stay 1 -> red.
        String second = cache.get(key("db", "t", 5L, 1L), () -> {
            loads.incrementAndGet();
            return "v2";
        });

        Assertions.assertEquals("v1", first);
        Assertions.assertEquals("v2", second, "enable=false must call the loader on every get");
        Assertions.assertEquals(2, loads.get());
        Assertions.assertFalse(cache.isEnabled());
    }

    @Test
    public void ttlZeroDisablesCacheAlwaysLoads() {
        AtomicInteger loads = new AtomicInteger();
        Map<String, String> props = new HashMap<>();
        props.put("meta.cache." + ENGINE + ".partition_view.ttl-second", "0");
        ConnectorMetadataCache<String> cache = new ConnectorMetadataCache<>(ENGINE, "partition_view", props);

        cache.get(key("db", "t", 5L, 1L), () -> {
            loads.incrementAndGet();
            return "v1";
        });
        String second = cache.get(key("db", "t", 5L, 1L), () -> {
            loads.incrementAndGet();
            return "v2";
        });

        // ttl-second=0 is CacheSpec's explicit disable signal (distinct from -1 = "no expiration"). MUTATION:
        // treating ttl=0 as "no expiration" instead of "disabled" -> second call would return the cached "v1".
        Assertions.assertEquals("v2", second, "ttl-second=0 must always load live");
        Assertions.assertEquals(2, loads.get());
        Assertions.assertFalse(cache.isEnabled());
    }

    @Test
    public void capacityZeroDisablesCacheAlwaysLoads() {
        AtomicInteger loads = new AtomicInteger();
        Map<String, String> props = new HashMap<>();
        props.put("meta.cache." + ENGINE + ".partition_view.capacity", "0");
        ConnectorMetadataCache<String> cache = new ConnectorMetadataCache<>(ENGINE, "partition_view", props);

        cache.get(key("db", "t", 5L, 1L), () -> {
            loads.incrementAndGet();
            return "v1";
        });
        String second = cache.get(key("db", "t", 5L, 1L), () -> {
            loads.incrementAndGet();
            return "v2";
        });

        Assertions.assertEquals("v2", second, "capacity=0 must always load live");
        Assertions.assertEquals(2, loads.get());
        Assertions.assertFalse(cache.isEnabled());
    }

    @Test
    public void defaultsAreEnabledWithNoProperties() {
        // No meta.cache.<engine>.partition_view.* properties set at all -> the built-in default (TTL 86400s,
        // capacity 1000, ON) applies, matching IcebergPartitionCache's DEFAULT_TABLE_CACHE_CAPACITY. MUTATION:
        // defaulting to disabled -> isEnabled() would be false here.
        ConnectorMetadataCache<String> cache = new ConnectorMetadataCache<>(ENGINE, "partition_view", new HashMap<>());
        Assertions.assertTrue(cache.isEnabled(), "the cache must be ON by default with no override properties");
    }

    @Test
    public void loaderExceptionPropagatesUnwrappedAndIsNotCached() {
        ConnectorMetadataCache<String> cache = newCache();
        // A failed load (e.g. a remote enumeration RPC failure) must propagate to the caller verbatim and must
        // NOT poison the cache -- a transient failure should not make every subsequent query fail for the TTL.
        Assertions.assertThrows(IllegalStateException.class, () -> cache.get(key("db", "t", 5L, 1L), () -> {
            throw new IllegalStateException("boom");
        }));

        String recovered = cache.get(key("db", "t", 5L, 1L), () -> "recovered");
        Assertions.assertEquals("recovered", recovered, "a failed load must not be cached");
    }

    @Test
    public void derivedValueIsServedOnlyForTheSourceItWasDerivedFrom() {
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = newCache();

        // A value derived from the listing "v1", then a reader that holds the reloaded listing "v2": the cached value
        // is replaced, and readers of "v2" share the new one. MUTATION: serving the cached value unchecked, or not
        // caching the replacement -> red.
        Assertions.assertEquals("view of v1", derived(cache, "v1", loads));
        Assertions.assertEquals("view of v2", derived(cache, "v2", loads));
        Assertions.assertEquals("view of v2", derived(cache, "v2", loads));
        Assertions.assertEquals(2, loads.get(), "one load per source");

        // A slower reader that still holds "v1" gets the value of its own source, and does not leave it to others.
        Assertions.assertEquals("view of v1", derived(cache, "v1", loads));
        Assertions.assertEquals("view of v2", derived(cache, "v2", loads));
    }

    @Test
    public void valueLoadedMeanwhileFromAnotherSourceIsNotServed() {
        // While this reader finds the cached value outdated, a reader of the listing "v3" replaces it. This reader
        // must get the value of its own source and leave the other one cached. MUTATION: serving the second read
        // unchecked -> "view of v3" -> red.
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = newCache();
        derived(cache, "v1", loads);
        String served = cache.get(key("db", "t", -1L, -1L), value -> {
            if (value.equals("view of v1")) {
                derived(cache, "v3", loads);
            }
            return value.equals("view of v2");
        }, () -> "view of v2");
        Assertions.assertEquals("view of v2", served);
        loads.set(0);
        Assertions.assertEquals("view of v3", derived(cache, "v3", loads));
        Assertions.assertEquals(0, loads.get());
    }

    @Test
    public void readersOfTheSameNewSourceShareOneLoad() throws Exception {
        // Every reader finds the outdated value at once; only one of them derives the new one. MUTATION: each reader
        // loading for itself -> loads == READERS -> red.
        int readers = 8;
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = newCache();
        derived(cache, "v1", loads);
        loads.set(0);
        CyclicBarrier allReadTheOutdatedValue = new CyclicBarrier(readers);
        ExecutorService executor = Executors.newFixedThreadPool(readers);
        try {
            List<Future<String>> results = new ArrayList<>();
            for (int i = 0; i < readers; i++) {
                AtomicBoolean first = new AtomicBoolean(true);
                results.add(executor.submit(() -> cache.get(key("db", "t", -1L, -1L), value -> {
                    if (first.compareAndSet(true, false)) {
                        await(allReadTheOutdatedValue);
                    }
                    return value.equals("view of v2");
                }, () -> {
                    loads.incrementAndGet();
                    return "view of v2";
                })));
            }
            for (Future<String> result : results) {
                Assertions.assertEquals("view of v2", result.get(30, TimeUnit.SECONDS));
            }
        } finally {
            executor.shutdownNow();
        }
        Assertions.assertEquals(1, loads.get());
    }

    @Test
    public void disabledCacheDerivesOncePerRead() {
        AtomicInteger loads = new AtomicInteger();
        ConnectorMetadataCache<String> cache = new ConnectorMetadataCache<>(ENGINE, "partition_view",
                Collections.singletonMap("meta.cache." + ENGINE + ".partition_view.ttl-second", "0"));
        Assertions.assertEquals("view of v1", derived(cache, "v1", loads));
        Assertions.assertEquals("view of v2", derived(cache, "v2", loads));
        Assertions.assertEquals(2, loads.get());
    }

    /** Reads the value derived from {@code source}, as a caller that holds that source. */
    private static String derived(ConnectorMetadataCache<String> cache, String source, AtomicInteger loads) {
        return cache.get(key("db", "t", -1L, -1L), value -> value.equals("view of " + source), () -> {
            loads.incrementAndGet();
            return "view of " + source;
        });
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
