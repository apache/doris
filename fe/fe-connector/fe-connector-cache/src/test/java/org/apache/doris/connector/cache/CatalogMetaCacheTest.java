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

import java.lang.reflect.Modifier;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class CatalogMetaCacheTest {
    private static final CacheSpec SPEC = CacheSpec.of(true, CacheSpec.CACHE_NO_TTL, 100);
    // Refresh needs an expiring TTL: -1 means no expiration and therefore no refresh.
    private static final CacheSpec REFRESHING_SPEC = CacheSpec.of(true, 3_600, 100);

    @Test
    void deferredCleanupDetachesImmediatelyAndPreservesRecreatedValues() throws Exception {
        Object guard = new Object();
        AtomicInteger removals = new AtomicInteger();
        AtomicInteger lockedRemovals = new AtomicInteger();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, Object> cache = owner.create(MetaCacheDefinition.<String, Object>builder(
                    "deferred", SPEC, ignored -> ScopePath.table("db", "t"))
                    .removalListener((key, value, cause) -> {
                        if (Thread.holdsLock(guard)) {
                            lockedRemovals.incrementAndGet();
                        }
                        removals.incrementAndGet();
                    }).build());
            Object old = new Object();
            Object recreated = new Object();
            cache.put("t", old);
            MetaCacheCleanup.runDeferred(() -> {
                synchronized (guard) {
                    MetaCacheCleanup.runDeferred(() -> owner.invalidateTable("db", "t"));
                    Assertions.assertNull(cache.getIfPresent("t"));
                    Assertions.assertEquals(0, removals.get());
                    try {
                        // New publication can finish while physical cleanup of the old scope is pending.
                        worker.submit(() -> cache.put("t", recreated)).get(10, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        throw new AssertionError(e);
                    }
                    Assertions.assertSame(recreated, cache.getIfPresent("t"));
                }
            });
            Assertions.assertEquals(1, removals.get());
            Assertions.assertSame(recreated, cache.getIfPresent("t"));
            MetaCacheCleanup.runDeferred(() -> {
                synchronized (guard) {
                    Assertions.assertTrue(cache.observe("t", recreated).get().invalidateIfCurrent(() -> true));
                    Assertions.assertNull(cache.getIfPresent("t"));
                    Assertions.assertEquals(1, removals.get());
                }
            });
            Assertions.assertEquals(2, removals.get());
            Assertions.assertEquals(0, lockedRemovals.get());
        } finally {
            worker.shutdownNow();
        }
    }

    @Test
    void deferredCleanupDrainsAfterFailureAndKeepsOriginalException() {
        AtomicInteger cleaned = new AtomicInteger();
        IllegalStateException original = new IllegalStateException("action");
        IllegalArgumentException cleanupFailure = new IllegalArgumentException("cleanup");
        Assertions.assertSame(original, Assertions.assertThrows(IllegalStateException.class, () ->
                MetaCacheCleanup.runDeferred(() -> {
                    MetaCacheCleanup.execute(() -> {
                        throw cleanupFailure;
                    });
                    MetaCacheCleanup.execute(cleaned::incrementAndGet);
                    throw original;
                })));
        Assertions.assertEquals(1, cleaned.get());
        Assertions.assertArrayEquals(new Throwable[] {cleanupFailure}, original.getSuppressed());
        // The thread-local context is cleared even after failure.
        MetaCacheCleanup.execute(cleaned::incrementAndGet);
        Assertions.assertEquals(2, cleaned.get());
    }

    @Test
    void observationFinalActionSeesRetiredNamesAndAlsoRunsAfterAuthorizedFailure() throws Exception {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, Object> cache = owner.create(MetaCacheDefinition.<String, Object>builder(
                    "observed-final-action", SPEC, ignored -> ScopePath.catalog()).build());
            Object snapshot = new Object();
            cache.put("db", snapshot);
            MetaCache.Observation observed = cache.observe("db", snapshot).get();
            AtomicInteger finalized = new AtomicInteger();
            Runnable afterRetirement = () -> {
                try {
                    // A cache-only reader can check visibility without entering the held publication gate.
                    Assertions.assertNull(worker.submit(() -> cache.getIfPresent("db")).get(10, TimeUnit.SECONDS));
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
                finalized.incrementAndGet();
            };
            Assertions.assertFalse(observed.invalidateIfCurrent(() -> false, afterRetirement));
            Assertions.assertEquals(0, finalized.get());
            Assertions.assertSame(snapshot, cache.getIfPresent("db"));
            Assertions.assertTrue(observed.invalidateIfCurrent(() -> true, afterRetirement));
            Assertions.assertEquals(1, finalized.get());
            Assertions.assertFalse(observed.invalidateIfCurrent(() -> true, afterRetirement));
            cache.put("db", snapshot);
            Assertions.assertThrows(IllegalStateException.class, () ->
                    cache.observe("db", snapshot).get().invalidateIfCurrent(() -> {
                        throw new IllegalStateException("authorized cleanup failed");
                    }, afterRetirement));
            Assertions.assertEquals(2, finalized.get());
        } finally {
            worker.shutdownNow();
        }
    }

    @Test
    void observationRejectsReplacementScopeChangeAndSameInstanceReinsertion() {
        CatalogMetaCache owner = CatalogMetaCache.unmanaged();
        try {
            MetaCache<String, Object> cache = owner.create(MetaCacheDefinition.<String, Object>builder(
                    "observed", SPEC, ignored -> ScopePath.table("db", "t")).build());
            Object old = new Object();
            cache.put("t", old);
            MetaCache.Observation first = cache.observe("t", old).get();
            cache.put("t", new Object());
            Assertions.assertFalse(first.invalidateIfCurrent(() -> true));
            cache.put("t", old);
            Assertions.assertFalse(first.invalidateIfCurrent(() -> true));
            MetaCache.Observation beforeRefresh = cache.observe("t", old).get();
            owner.invalidateTable("db", "t");
            cache.put("t", old);
            Assertions.assertFalse(beforeRefresh.invalidateIfCurrent(() -> true));
            MetaCache.Observation current = cache.observe("t", old).get();
            Assertions.assertFalse(current.invalidateIfCurrent(() -> false));
            Assertions.assertSame(old, cache.getIfPresent("t"));
            Assertions.assertTrue(current.invalidateIfCurrent(() -> true));
            Assertions.assertNull(cache.getIfPresent("t"));
            cache.put("t", old);
            MetaCache.Observation beforeClose = cache.observe("t", old).get();
            owner.close();
            Assertions.assertFalse(beforeClose.invalidateIfCurrent(() -> true));
        } finally {
            owner.close();
        }
    }

    @Test
    void nestedObservationLeavesNamesIntactWhenObjectWasReplaced() {
        try (CatalogMetaCache namesOwner = CatalogMetaCache.unmanaged();
                CatalogMetaCache objectsOwner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, Object> names = namesOwner.create(MetaCacheDefinition.<String, Object>builder(
                    "names", SPEC, ignored -> ScopePath.catalog()).build());
            MetaCache<String, Object> objects = objectsOwner.create(MetaCacheDefinition.<String, Object>builder(
                    "objects", SPEC, ignored -> ScopePath.catalog()).build());
            Object snapshot = new Object();
            Object old = new Object();
            names.put("db", snapshot);
            objects.put("t", old);
            MetaCache.Observation nameObservation = names.observe("db", snapshot).get();
            MetaCache.Observation objectObservation = objects.observe("t", old).get();
            Object replacement = new Object();
            objects.put("t", replacement);
            AtomicInteger actions = new AtomicInteger();
            Assertions.assertFalse(nameObservation.invalidateIfCurrent(() ->
                    objectObservation.invalidateIfCurrent(() -> {
                        actions.incrementAndGet();
                        return true;
                    })));
            Assertions.assertSame(snapshot, names.getIfPresent("db"));
            Assertions.assertSame(replacement, objects.getIfPresent("t"));
            Assertions.assertEquals(0, actions.get());
            MetaCache.Observation currentObject = objects.observe("t", replacement).get();
            Assertions.assertThrows(IllegalStateException.class, () -> nameObservation.invalidateIfCurrent(() ->
                    currentObject.invalidateIfCurrent(() -> {
                        throw new IllegalStateException("dependency cleanup failed");
                    })));
            Assertions.assertNull(names.getIfPresent("db"));
            Assertions.assertNull(objects.getIfPresent("t"));
        }
    }

    @Test
    void observedRemovalFencesPreexistingBulkAndSingleLoads() throws Exception {
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, Object> cache = owner.create(MetaCacheDefinition.<String, Object>builder(
                    "objects", SPEC, ignored -> ScopePath.table("db", "t")).build());
            Object old = new Object();
            cache.put("t", old);
            try (MetaCache.BulkLoad<String, Object> bulk = cache.beginBulkLoad(ScopePath.database("db"))) {
                MetaCache.Observation observation = cache.observe("t", old).get();
                Assertions.assertTrue(observation.invalidateIfCurrent(() -> true));
                Assertions.assertFalse(bulk.publish("t", old));
                Assertions.assertNull(cache.getIfPresent("t"));
            }
            Future<Object> load = worker.submit(() -> cache.get("t", key -> {
                started.countDown();
                try {
                    Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
                return old;
            }));
            Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
            Object current = new Object();
            cache.put("t", current);
            Assertions.assertTrue(cache.observe("t", current).get().invalidateIfCurrent(() -> true));
            release.countDown();
            Assertions.assertSame(old, load.get(10, TimeUnit.SECONDS));
            Assertions.assertNull(cache.getIfPresent("t"));
        } finally {
            release.countDown();
            worker.shutdownNow();
        }
    }

    @Test
    void unmanagedOwnershipMustBeSelectedExplicitly() throws Exception {
        Assertions.assertTrue(Modifier.isPrivate(CatalogMetaCache.class.getDeclaredConstructor().getModifiers()));
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            Assertions.assertFalse(owner.hasEnclosingWeightLimit());
            Assertions.assertFalse(MetaCacheGovernance.catalogCaches(owner.catalogId()).contains(owner));
        }
    }

    @Test
    void tableInvalidationAutomaticallyCoversEveryPhysicalCache() {
        try (CatalogMetaCache catalog = CatalogMetaCache.unmanaged()) {
            MetaCache<TableKey, String> tableCache = catalog.create(tableDefinition("table"));
            MetaCache<TableKey, String> snapshotCache = catalog.create(tableDefinition("snapshot"));
            MetaCache<TableKey, String> futureCache = catalog.create(tableDefinition("future-derived-cache"));
            TableKey target = new TableKey("db", "table");
            TableKey sibling = new TableKey("db", "sibling");

            tableCache.put(target, "table-v1");
            snapshotCache.put(target, "snapshot-v1");
            futureCache.put(target, "future-v1");
            tableCache.put(sibling, "sibling-v1");

            catalog.invalidateTable("db", "table");

            Assertions.assertNull(tableCache.getIfPresent(target));
            Assertions.assertNull(snapshotCache.getIfPresent(target));
            Assertions.assertNull(futureCache.getIfPresent(target));
            Assertions.assertEquals("sibling-v1", tableCache.getIfPresent(sibling));
        }
    }

    @Test
    void databaseInvalidationCoversDescendantsButNotSiblingDatabase() {
        try (CatalogMetaCache catalog = CatalogMetaCache.unmanaged()) {
            MetaCache<TableKey, String> cache = catalog.create(tableDefinition("table"));
            TableKey first = new TableKey("db1", "table");
            TableKey second = new TableKey("db2", "table");
            cache.put(first, "first");
            cache.put(second, "second");

            catalog.invalidateDatabase("db1");

            Assertions.assertNull(cache.getIfPresent(first));
            Assertions.assertEquals("second", cache.getIfPresent(second));
        }
    }

    @Test
    void partitionInvalidationCoversCollectionAndSelectedPartitionsOnly() {
        try (CatalogMetaCache catalog = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> collection = catalog.create(MetaCacheDefinition
                    .<String, String>builder("partition-collection", SPEC,
                            ignored -> ScopePath.partitionCollection("db", "table"))
                    .build());
            MetaCache<String, String> partitions = catalog.create(MetaCacheDefinition
                    .<String, String>builder("partitions", SPEC,
                            partition -> ScopePath.partition("db", "table", partition))
                    .build());
            collection.put("all", "collection-v1");
            partitions.put("p1", "partition-1-v1");
            partitions.put("p2", "partition-2-v1");

            catalog.invalidatePartitions("db", "table", Arrays.asList("p1"));

            Assertions.assertNull(collection.getIfPresent("all"));
            Assertions.assertNull(partitions.getIfPresent("p1"));
            Assertions.assertEquals("partition-2-v1", partitions.getIfPresent("p2"));
            Assertions.assertEquals(1, catalog.metrics().getRegistrationCount());
        }
    }

    @Test
    void defaultAndContextualLoadersUseDefinitionScope() {
        AtomicInteger loads = new AtomicInteger();
        MetaCacheDefinition<TableKey, String> definition = MetaCacheDefinition
                .<TableKey, String>builder("table", SPEC, TableKey::scope)
                .loader(key -> "default-" + loads.incrementAndGet())
                .build();
        try (CatalogMetaCache catalog = CatalogMetaCache.unmanaged()) {
            MetaCache<TableKey, String> cache = catalog.create(definition);
            TableKey first = new TableKey("db", "first");
            TableKey second = new TableKey("db", "second");

            Assertions.assertEquals("default-1", cache.get(first));
            Assertions.assertEquals("default-1", cache.get(first));
            Assertions.assertEquals("contextual", cache.get(second, key -> "contextual"));
            Assertions.assertEquals(1, loads.get());
        }
    }

    @Test
    void disabledLoadUsesDiscardCallbackWithoutRemovingCallerOwnedValue() {
        AtomicReference<String> removed = new AtomicReference<>();
        AtomicReference<String> discarded = new AtomicReference<>();
        MetaCacheDefinition<TableKey, String> definition = MetaCacheDefinition
                .<TableKey, String>builder("disabled", CacheSpec.of(true, 0L, 100L), TableKey::scope)
                .removalListener((key, value, removalReason) -> removed.set(value))
                .discardListener((key, value) -> discarded.set(value))
                .build();
        try (CatalogMetaCache catalog = CatalogMetaCache.unmanaged()) {
            MetaCache<TableKey, String> cache = catalog.create(definition);

            Assertions.assertEquals("loaded", cache.get(
                    new TableKey("db", "table"), key -> "loaded"));
            Assertions.assertNull(removed.get());
            Assertions.assertEquals("loaded", discarded.get());
        }
    }

    @Test
    void rejectsMissingScopeDuplicateNamesAndUseAfterClose() {
        Assertions.assertThrows(NullPointerException.class,
                () -> MetaCacheDefinition.builder("missing-scope", SPEC, null).build());

        CatalogMetaCache catalog = CatalogMetaCache.unmanaged();
        catalog.create(tableDefinition("duplicate"));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> catalog.create(tableDefinition("duplicate")));
        catalog.close();
        Assertions.assertThrows(IllegalStateException.class,
                () -> catalog.create(tableDefinition("after-close")));
    }

    @Test
    void refreshReturnsCurrentValueAndPublishesReloadedValue() {
        AtomicInteger loads = new AtomicInteger();
        MetaCacheDefinition<TableKey, String> definition = MetaCacheDefinition
                .<TableKey, String>builder("refresh", REFRESHING_SPEC, TableKey::scope)
                .loader(key -> "v" + loads.incrementAndGet())
                .refreshAfterWrite(Duration.ofNanos(1), Runnable::run)
                .build();
        try (CatalogMetaCache catalog = CatalogMetaCache.unmanaged()) {
            MetaCache<TableKey, String> cache = catalog.create(definition);
            TableKey key = new TableKey("db", "table");

            Assertions.assertEquals("v1", cache.get(key));
            Assertions.assertEquals("v1", cache.get(key));
            Assertions.assertEquals("v2", cache.getIfPresent(key));
        }
    }

    @Test
    void invalidationDuringRefreshDiscardsTheReloadedValue() {
        AtomicInteger loads = new AtomicInteger();
        AtomicReference<String> removed = new AtomicReference<>();
        AtomicReference<String> discarded = new AtomicReference<>();
        CatalogMetaCache catalog = CatalogMetaCache.unmanaged();
        MetaCacheDefinition<TableKey, String> definition = MetaCacheDefinition
                .<TableKey, String>builder("refresh", REFRESHING_SPEC, TableKey::scope)
                .loader(key -> {
                    String loaded = "v" + loads.incrementAndGet();
                    if (loads.get() > 1) {
                        catalog.invalidateTable("db", "table");
                    }
                    return loaded;
                })
                .removalListener((key, value, reason) -> removed.set(value))
                .discardListener((key, value) -> discarded.set(value))
                .refreshAfterWrite(Duration.ofNanos(1), Runnable::run)
                .build();
        try (CatalogMetaCache ignored = catalog) {
            MetaCache<TableKey, String> cache = catalog.create(definition);
            TableKey key = new TableKey("db", "table");

            Assertions.assertEquals("v1", cache.get(key));
            Assertions.assertEquals("v1", cache.get(key));

            Assertions.assertNull(cache.getIfPresent(key));
            Assertions.assertEquals(2, loads.get());
            Assertions.assertEquals("v1", removed.get());
            Assertions.assertEquals("v2", discarded.get());
        }
    }

    @Test
    void identityRefreshPreservesThePublishedOwner() {
        Object value = new Object();
        AtomicInteger loads = new AtomicInteger();
        AtomicInteger removals = new AtomicInteger();
        MetaCacheDefinition<TableKey, Object> definition = MetaCacheDefinition
                .<TableKey, Object>builder("refresh", REFRESHING_SPEC, TableKey::scope)
                .loader(key -> {
                    loads.incrementAndGet();
                    return value;
                })
                .removalListener((key, removed, reason) -> removals.incrementAndGet())
                .refreshAfterWrite(Duration.ofNanos(1), Runnable::run)
                .build();
        try (CatalogMetaCache catalog = CatalogMetaCache.unmanaged()) {
            MetaCache<TableKey, Object> cache = catalog.create(definition);
            TableKey key = new TableKey("db", "table");

            Assertions.assertSame(value, cache.get(key));
            Assertions.assertSame(value, cache.get(key));
            Assertions.assertEquals(2, loads.get(), "the second read ran the refresh");
            Assertions.assertSame(value, cache.getIfPresent(key));
            Assertions.assertEquals(0, removals.get());
        }
    }

    @Test
    void rejectedIdentityRefreshIsRemovedExactlyOnce() {
        Object value = new Object();
        AtomicInteger loads = new AtomicInteger();
        AtomicInteger removals = new AtomicInteger();
        CatalogMetaCache catalog = CatalogMetaCache.unmanaged();
        MetaCacheDefinition<TableKey, Object> definition = MetaCacheDefinition
                .<TableKey, Object>builder("refresh", REFRESHING_SPEC, TableKey::scope)
                .loader(key -> {
                    if (loads.incrementAndGet() > 1) {
                        catalog.invalidateTable("db", "table");
                    }
                    return value;
                })
                .removalListener((key, removed, reason) -> removals.incrementAndGet())
                .discardListener((key, discarded) -> removals.incrementAndGet())
                .refreshAfterWrite(Duration.ofNanos(1), Runnable::run)
                .build();
        try (CatalogMetaCache ignored = catalog) {
            MetaCache<TableKey, Object> cache = catalog.create(definition);
            TableKey key = new TableKey("db", "table");

            Assertions.assertSame(value, cache.get(key));
            Assertions.assertSame(value, cache.get(key));
            Assertions.assertNull(cache.getIfPresent(key));
            Assertions.assertEquals(1, removals.get());
        }
    }

    @Test
    void closeReleasesRefreshAdmissionWhenQueuedWorkIsDiscarded() {
        AtomicInteger loads = new AtomicInteger();
        QueuedExecutor executor = new QueuedExecutor();
        MetaCacheDefinition<TableKey, String> definition = MetaCacheDefinition
                .<TableKey, String>builder("refresh", REFRESHING_SPEC, TableKey::scope)
                .loader(key -> "v" + loads.incrementAndGet())
                .refreshAfterWrite(Duration.ofNanos(1), executor)
                .build();
        CatalogMetaCache catalog = CatalogMetaCache.unmanaged();
        MetaCache<TableKey, String> cache = catalog.create(definition);
        TableKey key = new TableKey("db", "table");

        Assertions.assertEquals("v1", cache.get(key));
        Assertions.assertEquals("v1", cache.get(key));
        Assertions.assertEquals(1, executor.size());
        catalog.close();
        executor.discardNext();

        Assertions.assertEquals(1, loads.get());
        Assertions.assertEquals(0, catalog.metrics().getRegistrationCount());
        Assertions.assertEquals(0, catalog.metrics().getActiveLoadCount());
    }

    private static MetaCacheDefinition<TableKey, String> tableDefinition(String name) {
        return MetaCacheDefinition.<TableKey, String>builder(name, SPEC, TableKey::scope).build();
    }

    private static final class TableKey {
        private final String database;
        private final String table;

        private TableKey(String database, String table) {
            this.database = database;
            this.table = table;
        }

        private ScopePath scope() {
            return ScopePath.table(database, table);
        }
    }

    private static final class QueuedExecutor implements Executor {
        private final Queue<Runnable> tasks = new ArrayDeque<>();

        @Override
        public void execute(Runnable command) {
            tasks.add(command);
        }

        private int size() {
            return tasks.size();
        }

        private void runNext() {
            tasks.remove().run();
        }

        private void discardNext() {
            tasks.remove();
        }
    }
}
