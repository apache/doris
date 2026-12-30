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

package org.apache.doris.datasource.metacache;

import org.apache.doris.common.Config;
import org.apache.doris.connector.cache.CacheSpec;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class FeMetaCacheEntryTest {
    private static final CacheSpec ENABLED = CacheSpec.of(true, CacheSpec.CACHE_NO_TTL, 100L);

    @Test
    public void testLoadMutationAndStatsUseSharedRuntime() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicInteger loads = new AtomicInteger();
        try {
            FeMetaCacheEntry<String, Integer> entry = new FeMetaCacheEntry<>(
                    "objects", key -> loads.incrementAndGet(), ENABLED, executor, false, 8);

            Assertions.assertEquals(Integer.valueOf(1), entry.get("key"));
            Assertions.assertEquals(Integer.valueOf(1), entry.get("key"));
            Assertions.assertEquals(1, loads.get());
            Assertions.assertEquals(Integer.valueOf(2), entry.compute("key", (key, value) -> value + 1));
            Assertions.assertEquals(Integer.valueOf(2), entry.getIfPresent("key"));
            entry.invalidateKey("key");
            Assertions.assertNull(entry.getIfPresent("key"));

            MetaCacheEntryStats stats = entry.stats();
            Assertions.assertTrue(stats.isEffectiveEnabled());
            Assertions.assertEquals(1L, stats.getLoadSuccessCount());
            Assertions.assertTrue(stats.getRequestCount() >= 4L);
            Assertions.assertTrue(stats.getInvalidateCount() >= 1L);
            // Without a weight limit the entry reports -1 for every weight figure.
            Assertions.assertFalse(stats.isWeightBounded());
            Assertions.assertEquals(-1L, stats.getMaxWeight());
            Assertions.assertEquals(-1L, stats.getEstimatedWeight());
            Assertions.assertEquals(-1L, stats.getEvictionWeight());
            Assertions.assertEquals(-1L, stats.getWeightAdmissionRejectedCount());
            Assertions.assertEquals(-1L, stats.getCatalogMaxWeight());
            Assertions.assertEquals(-1L, stats.getCatalogEstimatedWeight());
            Assertions.assertEquals(-1L, stats.getGlobalMaxWeight());
            Assertions.assertEquals(-1L, stats.getGlobalEstimatedWeight());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testEntryIsBuiltWithAnyRefreshInterval() {
        // Every external catalog builds such entries for its names when it initializes. 200,000,000 minutes fit a
        // Duration but not its nanoseconds. MUTATION: Duration.ofMinutes(minutes) -> "long overflow" -> red.
        ExecutorService executor = Executors.newSingleThreadExecutor();
        long originalMinutes = Config.external_cache_refresh_time_minutes;
        try {
            for (long minutes : new long[] {-Long.MAX_VALUE, 0L, 200_000_000L, Long.MAX_VALUE}) {
                Config.external_cache_refresh_time_minutes = minutes;
                FeMetaCacheEntry<String, Integer> entry = new FeMetaCacheEntry<>(
                        "names", String::length, CacheSpec.of(true, 60L, 100L), executor, true);
                Assertions.assertEquals(Integer.valueOf(3), entry.get("key"), "minutes=" + minutes);
            }
        } finally {
            Config.external_cache_refresh_time_minutes = originalMinutes;
            executor.shutdownNow();
        }
    }

    @Test
    public void testRejectedWeightedMutationReturnsWithoutRetryingForever() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        String oversized = "x".repeat(2_048);
        try {
            FeMetaCacheEntry<String, String> entry = new FeMetaCacheEntry<>(
                    "objects", ignored -> "old",
                    CacheSpec.ofWeight(true, CacheSpec.CACHE_NO_TTL, 100L, 1_024L),
                    refreshExecutor, false);
            Assertions.assertEquals("old", entry.get("key"));

            Future<String> mutation = worker.submit(
                    () -> entry.compute("key", (key, value) -> oversized));

            Assertions.assertSame(oversized, mutation.get(3L, TimeUnit.SECONDS));
            Assertions.assertNull(entry.getIfPresent("key"));
            MetaCacheEntryStats stats = entry.stats();
            Assertions.assertTrue(stats.isWeightBounded());
            Assertions.assertEquals(1_024L, stats.getMaxWeight());
            Assertions.assertEquals(1L, stats.getWeightAdmissionRejectedCount());
            // The rejected mutation invalidated the old value; an invalidation is not an eviction.
            Assertions.assertEquals(0L, stats.getEvictionWeight());
        } finally {
            worker.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testContextualOnlyAndDisabledEntry() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            FeMetaCacheEntry<String, Integer> contextual = new FeMetaCacheEntry<>(
                    "contextual", null, ENABLED, executor, false, true);
            Assertions.assertThrows(UnsupportedOperationException.class, () -> contextual.get("key"));
            Assertions.assertEquals(Integer.valueOf(3), contextual.get("key", String::length));

            CacheSpec disabledSpec = CacheSpec.of(false, CacheSpec.CACHE_NO_TTL, 100L);
            AtomicInteger actions = new AtomicInteger();
            FeMetaCacheEntry<String, Integer> disabled = new FeMetaCacheEntry<>(
                    "disabled", String::length, disabledSpec, executor, false);
            Assertions.assertEquals(Integer.valueOf(3), disabled.getAndRunIfCurrent(
                    "key", (key, value) -> actions.incrementAndGet()));
            Assertions.assertEquals(1, actions.get());
            Assertions.assertNull(disabled.getIfPresent("key"));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testDisabledEntryDoesNotRetireTheReturnedValue() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicBoolean usable = new AtomicBoolean(true);
        try {
            CacheSpec disabledSpec = CacheSpec.of(true, 0L, 100L);
            FeMetaCacheEntry<String, AtomicBoolean> entry = FeMetaCacheEntry.withSyncRemovalListener(
                    "databases", ignored -> usable, disabledSpec, executor,
                    (key, value, cause) -> value.set(false));

            AtomicBoolean loaded = entry.get("db");

            Assertions.assertSame(usable, loaded);
            Assertions.assertTrue(loaded.get());
            Assertions.assertNull(entry.getIfPresent("db"));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testInvalidationDoesNotRetireARejectedMissValue() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch loadedBeforePublication = new CountDownLatch(1);
        CountDownLatch continuePublication = new CountDownLatch(1);
        AtomicBoolean usable = new AtomicBoolean(true);
        try {
            FeMetaCacheEntry<String, AtomicBoolean> entry = new FeMetaCacheEntry<String, AtomicBoolean>(
                    "databases", ignored -> usable, ENABLED, refreshExecutor, false, false, 1,
                    (key, value, cause) -> value.set(false)) {
                @Override
                void beforeManualCachePutForTest(String key, AtomicBoolean value) {
                    loadedBeforePublication.countDown();
                    await(continuePublication);
                }
            };

            Future<AtomicBoolean> load = worker.submit(() -> entry.get("db"));
            await(loadedBeforePublication);
            entry.invalidateKey("db");
            continuePublication.countDown();

            AtomicBoolean returned = load.get(3L, TimeUnit.SECONDS);
            Assertions.assertSame(usable, returned);
            Assertions.assertTrue(returned.get());
            Assertions.assertNull(entry.getIfPresent("db"));
        } finally {
            continuePublication.countDown();
            worker.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testMutationAndAuxiliaryIndexSharePublicationWindow() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        List<String> index = new ArrayList<>();
        try {
            FeMetaCacheEntry<String, Integer> entry = new FeMetaCacheEntry<>(
                    "objects", String::length, ENABLED, executor, false);

            entry.computeAndRun("table", (key, value) -> 5, () -> index.add("table"));
            Assertions.assertEquals(Integer.valueOf(5), entry.getIfPresent("table"));
            Assertions.assertEquals(List.of("table"), index);

            entry.invalidateKeyAndRun("table", index::clear);
            Assertions.assertNull(entry.getIfPresent("table"));
            Assertions.assertTrue(index.isEmpty());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testFailedFinalValidationDoesNotModifyCachedObject() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            FeMetaCacheEntry<String, Integer> entry = new FeMetaCacheEntry<>(
                    "objects", String::length, ENABLED, executor, false);
            entry.put("table", 1);

            Assertions.assertThrows(IllegalStateException.class,
                    () -> entry.computeWithCommitAction(
                            "table", (key, value) -> 2, () -> {
                                throw new IllegalStateException("identity conflict");
                            }));

            Assertions.assertEquals(Integer.valueOf(1), entry.getIfPresent("table"));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testConcurrentIdentityConflictPublishesOneConsistentPair() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        CountDownLatch prechecksComplete = new CountDownLatch(2);
        CountDownLatch startPublication = new CountDownLatch(1);
        try {
            FeMetaCacheEntry<String, Long> entry = new FeMetaCacheEntry<>(
                    "objects", key -> -1L, ENABLED, refreshExecutor, false);
            IdNameIndex index = new IdNameIndex("table");

            Future<Long> first = workers.submit(() -> publishIdentity(
                    entry, index, 1L, prechecksComplete, startPublication));
            Future<Long> second = workers.submit(() -> publishIdentity(
                    entry, index, 2L, prechecksComplete, startPublication));
            Assertions.assertTrue(prechecksComplete.await(3L, TimeUnit.SECONDS));
            startPublication.countDown();

            Long firstResult = resultOrNull(first);
            Long secondResult = resultOrNull(second);
            Assertions.assertTrue((firstResult == null) != (secondResult == null));

            long winner = firstResult == null ? secondResult : firstResult;
            long loser = winner == 1L ? 2L : 1L;
            Assertions.assertEquals(Long.valueOf(winner), entry.getIfPresent("table"));
            Assertions.assertEquals("table", index.getName(winner));
            Assertions.assertNull(index.getName(loser));
        } finally {
            startPublication.countDown();
            workers.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testConcurrentInvalidationRejectsStaleAuxiliaryIndexAction() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch valueLoaded = new CountDownLatch(1);
        CountDownLatch continueAction = new CountDownLatch(1);
        AtomicInteger actions = new AtomicInteger();
        try {
            FeMetaCacheEntry<String, Integer> entry = new FeMetaCacheEntry<String, Integer>(
                    "objects", String::length, ENABLED, refreshExecutor, false) {
                @Override
                protected void beforeCurrentValueActionForTest(String key, Integer value) {
                    valueLoaded.countDown();
                    await(continueAction);
                }
            };

            Future<Integer> load = worker.submit(() -> entry.getAndRunIfCurrent(
                    "table", (key, value) -> actions.incrementAndGet()));
            Assertions.assertTrue(valueLoaded.await(3L, TimeUnit.SECONDS));
            entry.invalidateKey("table");
            continueAction.countDown();

            Assertions.assertEquals(Integer.valueOf(5), load.get(3L, TimeUnit.SECONDS));
            Assertions.assertEquals(0, actions.get());
            Assertions.assertNull(entry.getIfPresent("table"));
            Assertions.assertEquals(0, entry.activeActionReferenceCountForTest());
        } finally {
            continueAction.countDown();
            worker.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testBulkInvalidationOrdersNewObjectAndIdPublication() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        CountDownLatch indexClearStarted = new CountDownLatch(1);
        CountDownLatch finishIndexClear = new CountDownLatch(1);
        CountDownLatch newLookupStarted = new CountDownLatch(1);
        Map<String, Integer> ids = new ConcurrentHashMap<>();
        try {
            FeMetaCacheEntry<String, Integer> entry = new FeMetaCacheEntry<>(
                    "objects", String::length, ENABLED, refreshExecutor, false);
            entry.getAndRunIfCurrent("old", (key, value) -> ids.put(key, value));

            Future<?> invalidate = workers.submit(() -> entry.invalidateAllAndRun(() -> {
                indexClearStarted.countDown();
                await(finishIndexClear);
                ids.clear();
            }));
            await(indexClearStarted);
            Future<Integer> newLookup = workers.submit(() -> {
                newLookupStarted.countDown();
                return entry.getAndRunIfCurrent("new", (key, value) -> ids.put(key, value));
            });
            await(newLookupStarted);
            finishIndexClear.countDown();

            invalidate.get(3L, TimeUnit.SECONDS);
            Assertions.assertEquals(Integer.valueOf(3), newLookup.get(3L, TimeUnit.SECONDS));
            Assertions.assertEquals(Integer.valueOf(3), entry.getIfPresent("new"));
            Assertions.assertEquals(Integer.valueOf(3), ids.get("new"));
            Assertions.assertFalse(ids.containsKey("old"));
        } finally {
            finishIndexClear.countDown();
            workers.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testColdValueRemainsHiddenUntilAuxiliaryIndexPublication() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService workers = Executors.newFixedThreadPool(2);
        CountDownLatch stripeHeld = new CountDownLatch(1);
        CountDownLatch releaseStripe = new CountDownLatch(1);
        CountDownLatch loaderStarted = new CountDownLatch(1);
        CountDownLatch releaseLoader = new CountDownLatch(1);
        CountDownLatch publicationReady = new CountDownLatch(1);
        List<String> index = new ArrayList<>();
        try {
            FeMetaCacheEntry<String, Integer> entry = new FeMetaCacheEntry<String, Integer>(
                    "objects", key -> {
                        loaderStarted.countDown();
                        await(releaseLoader);
                        return key.length();
                    }, ENABLED, refreshExecutor, false, 1) {
                @Override
                void beforePublicMutationWriteForTest(String key) {
                    if ("blocker".equals(key)) {
                        stripeHeld.countDown();
                        await(releaseStripe);
                    }
                }

                @Override
                protected void beforeCurrentValueActionForTest(String key, Integer value) {
                    publicationReady.countDown();
                }
            };

            Future<Integer> load = workers.submit(() -> entry.getAndRunIfCurrent(
                    "table", (key, value) -> index.add(key)));
            await(loaderStarted);
            Future<Integer> blocker = workers.submit(() -> entry.compute("blocker", (key, value) -> 1));
            await(stripeHeld);
            releaseLoader.countDown();
            await(publicationReady);

            Assertions.assertNull(entry.getIfPresent("table"));
            Assertions.assertTrue(index.isEmpty());

            releaseStripe.countDown();
            Assertions.assertEquals(Integer.valueOf(1), blocker.get(3L, TimeUnit.SECONDS));
            Assertions.assertEquals(Integer.valueOf(5), load.get(3L, TimeUnit.SECONDS));
            Assertions.assertEquals(Integer.valueOf(5), entry.getIfPresent("table"));
            Assertions.assertEquals(List.of("table"), index);
        } finally {
            releaseLoader.countDown();
            releaseStripe.countDown();
            workers.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testDatabaseNameRemapRetriesAfterConcurrentRefresh() throws Exception {
        assertNameRemapRetriesAfterConcurrentRefresh("databaseNames");
    }

    @Test
    public void testTableNameRemapRetriesAfterConcurrentRefresh() throws Exception {
        assertNameRemapRetriesAfterConcurrentRefresh("tableNames");
    }

    @Test
    public void testOuterNameRetryDoesNotRemoveIdentityPreservingObject() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch firstObjectPublished = new CountDownLatch(1);
        CountDownLatch continueNamePublication = new CountDownLatch(1);
        AtomicInteger nameAttempts = new AtomicInteger();
        AtomicInteger objectRemovals = new AtomicInteger();
        AtomicBoolean objectInitialized = new AtomicBoolean();
        Object database = new Object();
        try {
            FeMetaCacheEntry<String, Object> objects = FeMetaCacheEntry.withSyncRemovalListener(
                    "databases", ignored -> database, ENABLED, refreshExecutor, 1,
                    (key, value, cause) -> {
                        objectRemovals.incrementAndGet();
                        objectInitialized.set(false);
                    });
            FeMetaCacheEntry<String, Set<String>> names = new FeMetaCacheEntry<String, Set<String>>(
                    "databaseNames", key -> Set.of(), ENABLED, refreshExecutor, false, 1) {
                @Override
                void beforePublicMutationWriteForTest(String key) {
                    if (nameAttempts.incrementAndGet() == 1) {
                        firstObjectPublished.countDown();
                        await(continueNamePublication);
                    }
                }
            };
            names.putSharedForTest("names", Set.of("initial"));

            Future<Set<String>> update = worker.submit(() -> names.computeAfterValidation(
                    "names",
                    (key, current) -> {
                        Set<String> updated = new HashSet<>(current);
                        updated.add("incremental");
                        return Set.copyOf(updated);
                    },
                    () -> objects.computeAfterValidation(
                            "db", (key, current) -> database, () -> {
                            })));
            await(firstObjectPublished);
            Assertions.assertSame(database, objects.getIfPresent("db"));
            objectInitialized.set(true);

            // Model an auto-refresh replacing the outer name snapshot after the first nested object publish.
            // The outer CAS retries, so its validation republishes the already-current database identity.
            names.putSharedForTest("names", Set.of("initial", "refreshed"));
            continueNamePublication.countDown();

            Assertions.assertEquals(Set.of("initial", "refreshed", "incremental"),
                    update.get(3L, TimeUnit.SECONDS));
            Assertions.assertSame(database, objects.getIfPresent("db"));
            Assertions.assertTrue(objectInitialized.get());
            Assertions.assertEquals(0, objectRemovals.get());
            Assertions.assertEquals(2, nameAttempts.get());
        } finally {
            continueNamePublication.countDown();
            worker.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testOuterNameRetryDoesNotReplaceObjectLoadedAfterColdIdentityCommit() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch firstObjectCommitFinished = new CountDownLatch(1);
        CountDownLatch continueNamePublication = new CountDownLatch(1);
        AtomicInteger nameAttempts = new AtomicInteger();
        AtomicInteger objectRemovals = new AtomicInteger();
        AtomicBoolean queryDatabase = new AtomicBoolean(true);
        AtomicBoolean eventDatabase = new AtomicBoolean(true);
        AtomicBoolean objectEntryUpdated = new AtomicBoolean();
        IdNameIndex index = new IdNameIndex("database");
        try {
            FeMetaCacheEntry<String, AtomicBoolean> objects = FeMetaCacheEntry.withSyncRemovalListener(
                    "databases", ignored -> queryDatabase, ENABLED, refreshExecutor, 1,
                    (key, value, cause) -> {
                        objectRemovals.incrementAndGet();
                        value.set(false);
                    });
            FeMetaCacheEntry<String, Set<String>> names = new FeMetaCacheEntry<String, Set<String>>(
                    "databaseNames", key -> Set.of(), ENABLED, refreshExecutor, false, 1) {
                @Override
                void beforePublicMutationWriteForTest(String key) {
                    if (nameAttempts.incrementAndGet() == 1) {
                        firstObjectCommitFinished.countDown();
                        await(continueNamePublication);
                    }
                }
            };

            Future<Set<String>> update = worker.submit(() -> names.computeAfterValidation(
                    "names",
                    (key, current) -> current == null ? null : Set.of("database"),
                    () -> {
                        if (objectEntryUpdated.get()) {
                            return;
                        }
                        objects.computeWithCommitAction(
                                "database", (key, current) -> current == null ? null : eventDatabase,
                                () -> index.put(1L, "database"));
                        objectEntryUpdated.set(true);
                    }));
            await(firstObjectCommitFinished);
            Assertions.assertEquals("database", index.getName(1L));

            names.putSharedForTest("names", Set.of("database"));
            Assertions.assertSame(queryDatabase, objects.get("database"));
            continueNamePublication.countDown();

            Assertions.assertEquals(Set.of("database"), update.get(3L, TimeUnit.SECONDS));
            Assertions.assertSame(queryDatabase, objects.getIfPresent("database"));
            Assertions.assertTrue(queryDatabase.get());
            Assertions.assertEquals(0, objectRemovals.get());
            Assertions.assertEquals(2, nameAttempts.get());
        } finally {
            continueNamePublication.countDown();
            worker.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testInnerRetryReevaluatesObjectLoadedBeforeIdentityCommit() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch firstRemapCalculated = new CountDownLatch(1);
        CountDownLatch continueObjectPublication = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger objectRemovals = new AtomicInteger();
        AtomicBoolean queryDatabase = new AtomicBoolean(true);
        AtomicBoolean eventDatabase = new AtomicBoolean(true);
        try {
            FeMetaCacheEntry<String, AtomicBoolean> objects = new FeMetaCacheEntry<String, AtomicBoolean>(
                    "databases", ignored -> queryDatabase, ENABLED, refreshExecutor, false, false, 1,
                    (key, value, cause) -> {
                        objectRemovals.incrementAndGet();
                        value.set(false);
                    }) {
                @Override
                void beforePublicMutationWriteForTest(String key) {
                    if (attempts.incrementAndGet() == 1) {
                        firstRemapCalculated.countDown();
                        await(continueObjectPublication);
                    }
                }
            };

            Future<AtomicBoolean> update = worker.submit(() -> objects.computeWithCommitAction(
                    "database", (key, current) -> current == null ? null : eventDatabase, () -> {
                    }));
            await(firstRemapCalculated);
            objects.putSharedForTest("database", queryDatabase);
            continueObjectPublication.countDown();

            Assertions.assertSame(eventDatabase, update.get(3L, TimeUnit.SECONDS));
            Assertions.assertSame(eventDatabase, objects.getIfPresent("database"));
            Assertions.assertFalse(queryDatabase.get());
            Assertions.assertEquals(1, objectRemovals.get());
            Assertions.assertEquals(2, attempts.get());
        } finally {
            continueObjectPublication.countDown();
            worker.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testOuterNameRetryDoesNotReplayCompletedHotObjectCommit() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch firstObjectCommitFinished = new CountDownLatch(1);
        CountDownLatch continueNamePublication = new CountDownLatch(1);
        AtomicInteger nameAttempts = new AtomicInteger();
        AtomicInteger objectRemovals = new AtomicInteger();
        AtomicBoolean initialDatabase = new AtomicBoolean(true);
        AtomicBoolean eventDatabase = new AtomicBoolean(true);
        AtomicBoolean queryDatabase = new AtomicBoolean(true);
        AtomicBoolean objectEntryUpdated = new AtomicBoolean();
        try {
            FeMetaCacheEntry<String, AtomicBoolean> objects = FeMetaCacheEntry.withSyncRemovalListener(
                    "databases", ignored -> queryDatabase, ENABLED, refreshExecutor, 1,
                    (key, value, cause) -> {
                        objectRemovals.incrementAndGet();
                        value.set(false);
                    });
            FeMetaCacheEntry<String, Set<String>> names = new FeMetaCacheEntry<String, Set<String>>(
                    "databaseNames", key -> Set.of(), ENABLED, refreshExecutor, false, 1) {
                @Override
                void beforePublicMutationWriteForTest(String key) {
                    if (nameAttempts.incrementAndGet() == 1) {
                        firstObjectCommitFinished.countDown();
                        await(continueNamePublication);
                    }
                }
            };
            objects.put("database", initialDatabase);

            Future<Set<String>> update = worker.submit(() -> names.computeAfterValidation(
                    "names",
                    (key, current) -> Set.of("database"),
                    () -> {
                        if (objectEntryUpdated.get()) {
                            return;
                        }
                        objects.computeWithCommitAction("database", (key, current) -> eventDatabase, () -> {
                        });
                        objectEntryUpdated.set(true);
                    }));
            await(firstObjectCommitFinished);
            Assertions.assertSame(eventDatabase, objects.getIfPresent("database"));

            names.putSharedForTest("names", Set.of("database"));
            objects.invalidateKey("database");
            Assertions.assertFalse(eventDatabase.get());
            Assertions.assertSame(queryDatabase, objects.get("database"));
            continueNamePublication.countDown();

            Assertions.assertEquals(Set.of("database"), update.get(3L, TimeUnit.SECONDS));
            Assertions.assertSame(queryDatabase, objects.getIfPresent("database"));
            Assertions.assertTrue(queryDatabase.get());
            Assertions.assertEquals(2, objectRemovals.get());
            Assertions.assertEquals(2, nameAttempts.get());
        } finally {
            continueNamePublication.countDown();
            worker.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testFailedValidationDoesNotCancelCurrentAuxiliaryIndexAction() throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch valueLoaded = new CountDownLatch(1);
        CountDownLatch continueAction = new CountDownLatch(1);
        AtomicInteger actions = new AtomicInteger();
        try {
            FeMetaCacheEntry<String, Integer> entry = new FeMetaCacheEntry<String, Integer>(
                    "objects", String::length, ENABLED, refreshExecutor, false) {
                @Override
                protected void beforeCurrentValueActionForTest(String key, Integer value) {
                    valueLoaded.countDown();
                    await(continueAction);
                }
            };

            Future<Integer> load = worker.submit(() -> entry.getAndRunIfCurrent(
                    "table", (key, value) -> actions.incrementAndGet()));
            Assertions.assertTrue(valueLoaded.await(3L, TimeUnit.SECONDS));
            Assertions.assertThrows(IllegalStateException.class,
                    () -> entry.computeAfterValidation(
                            "table", (key, value) -> 6, () -> {
                                throw new IllegalStateException("identity conflict");
                            }));
            continueAction.countDown();

            Assertions.assertEquals(Integer.valueOf(5), load.get(3L, TimeUnit.SECONDS));
            Assertions.assertEquals(1, actions.get());
            Assertions.assertEquals(Integer.valueOf(5), entry.getIfPresent("table"));
        } finally {
            continueAction.countDown();
            worker.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    @Test
    public void testRemovalListenerAndLazyStripeAllocation() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        List<String> removals = new ArrayList<>();
        try {
            FeMetaCacheEntry<String, Integer> entry = FeMetaCacheEntry.withSyncRemovalListener(
                    "objects", String::length, ENABLED, executor, 8,
                    (key, value, cause) -> removals.add(key + "=" + value));
            Assertions.assertEquals(0, entry.initializedStripeCountForTest());
            entry.put("table", 5);
            Assertions.assertEquals(1, entry.initializedStripeCountForTest());
            entry.invalidateAll();
            Assertions.assertEquals(List.of("table=5"), removals);
        } finally {
            executor.shutdownNow();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(3L, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting for test latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static void assertNameRemapRetriesAfterConcurrentRefresh(String entryName) throws Exception {
        ExecutorService refreshExecutor = Executors.newSingleThreadExecutor();
        ExecutorService worker = Executors.newSingleThreadExecutor();
        CountDownLatch remapCalculated = new CountDownLatch(1);
        CountDownLatch continuePublication = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        try {
            FeMetaCacheEntry<String, Set<String>> entry = new FeMetaCacheEntry<String, Set<String>>(
                    entryName, key -> Set.of(), ENABLED, refreshExecutor, false, 1) {
                @Override
                void beforePublicMutationWriteForTest(String key) {
                    if (attempts.incrementAndGet() == 1) {
                        remapCalculated.countDown();
                        await(continuePublication);
                    }
                }
            };
            entry.putSharedForTest("names", Set.of("initial"));

            Future<Set<String>> remap = worker.submit(() -> entry.compute("names", (key, current) -> {
                Set<String> updated = new HashSet<>(current);
                updated.add("incremental");
                return Set.copyOf(updated);
            }));
            await(remapCalculated);
            entry.putSharedForTest("names", Set.of("initial", "refreshed"));
            continuePublication.countDown();

            Set<String> expected = Set.of("initial", "refreshed", "incremental");
            Assertions.assertEquals(expected, remap.get(3L, TimeUnit.SECONDS));
            Assertions.assertEquals(expected, entry.getIfPresent("names"));
            Assertions.assertEquals(2, attempts.get());
        } finally {
            continuePublication.countDown();
            worker.shutdownNow();
            refreshExecutor.shutdownNow();
        }
    }

    private static long publishIdentity(FeMetaCacheEntry<String, Long> entry, IdNameIndex index, long id,
            CountDownLatch prechecksComplete, CountDownLatch startPublication) {
        index.checkCanPut(id, "table");
        prechecksComplete.countDown();
        await(startPublication);
        return entry.computeWithCommitAction("table", (key, value) -> id, () -> index.put(id, "table"));
    }

    private static Long resultOrNull(Future<Long> future) throws Exception {
        try {
            return future.get(3L, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            Assertions.assertTrue(e.getCause() instanceof IllegalStateException);
            return null;
        }
    }
}
