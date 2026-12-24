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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Automatic refresh of definitions that declare {@link MetaCacheDefinition.Builder#autoRefresh()}: FE's interval
 * and executor, the definition's own loader, and the "no expiration means no refresh" rule.
 */
class MetaCacheAutoRefreshTest {
    private static final CacheSpec POSITIVE_TTL = CacheSpec.of(true, 3600, 10);

    private final Queue<Runnable> refreshes = new ArrayDeque<>();
    private final AtomicInteger catalogLoads = new AtomicInteger();

    @BeforeEach
    void installAutoRefresh() {
        // Any measurable age is past the interval; refreshes are queued and run by the test.
        MetaCacheGovernance.configureAutoRefresh(Duration.ofNanos(1), refreshes::add);
    }

    @AfterEach
    void removeAutoRefresh() {
        MetaCacheGovernance.configureAutoRefresh(null, null);
    }

    @Test
    void readAfterTheIntervalReloadsWithTheDefinitionLoaderNotTheReaders() throws Exception {
        // MUTATION: refreshing with the reader's loader -> the value becomes "request-2" -> red.
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> cache = owner.create(definition(POSITIVE_TTL).build());
            Assertions.assertTrue(cache.isAutoRefresh());
            Assertions.assertEquals("request-1", cache.get("k", ignored -> "request-1"));
            Thread.sleep(2);
            AtomicInteger readerLoads = new AtomicInteger();
            Assertions.assertEquals("request-1", cache.get("k", ignored -> {
                readerLoads.incrementAndGet();
                return "request-2";
            }), "a read returns the current value while the refresh is pending");
            Assertions.assertEquals(1, refreshes.size(), "the stale read schedules exactly one refresh");
            runRefreshes();
            Assertions.assertEquals("catalog-1", cache.getIfPresent("k"));
            Assertions.assertEquals(0, readerLoads.get(), "a refresh never runs the reader's loader");
        }
    }

    @Test
    void hitBeforeTheConfiguredIntervalSchedulesNothing() throws Exception {
        // The 1 ns interval of the other cases makes every hit due; this one pins that a cache takes FE's installed
        // interval. MUTATION: ignoring the installed interval (refreshing on every hit) -> a job is queued -> red.
        MetaCacheGovernance.configureAutoRefresh(Duration.ofHours(1), refreshes::add);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> cache = owner.create(definition(POSITIVE_TTL).build());
            Assertions.assertTrue(cache.isAutoRefresh());
            Assertions.assertEquals("request-1", cache.get("k", ignored -> "request-1"));
            Thread.sleep(2);
            Assertions.assertEquals("request-1", cache.get("k", ignored -> "request-2"));
            Assertions.assertEquals("request-1", cache.getIfPresentAndRefresh("k"));
            Assertions.assertTrue(refreshes.isEmpty(), "a value younger than the interval is not refreshed");
        }
    }

    @Test
    void noExpirationTtlIsNeverRefreshed() throws Exception {
        // MUTATION: ignoring the TTL when applying the automatic refresh -> a refresh is queued -> red.
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> cache = owner.create(
                    definition(CacheSpec.of(true, CacheSpec.CACHE_NO_TTL, 10)).build());
            Assertions.assertFalse(cache.isAutoRefresh());
            Assertions.assertEquals("catalog-1", cache.get("k"));
            Thread.sleep(2);
            Assertions.assertEquals("catalog-1", cache.get("k"));
            Assertions.assertTrue(refreshes.isEmpty());
            Assertions.assertEquals(1, catalogLoads.get());
        }
    }

    @Test
    void noExpirationTtlTurnsOffEveryRefreshNotOnlyTheAutomaticOne() throws Exception {
        // The rule lives in the cache itself, so a fixed refreshAfterWrite (FE's own caches) obeys it too.
        // MUTATION: deciding it only where the automatic refresh is applied -> the fixed one refreshes -> red.
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> pinned = owner.create(MetaCacheDefinition
                    .<String, String>builder("fixed-pinned", CacheSpec.of(true, CacheSpec.CACHE_NO_TTL, 10),
                            ignored -> ScopePath.catalog())
                    .loader(ignored -> "catalog-" + catalogLoads.incrementAndGet())
                    .refreshAfterWrite(Duration.ofNanos(1), refreshes::add).build());
            MetaCache<String, String> timed = owner.create(MetaCacheDefinition
                    .<String, String>builder("fixed-timed", POSITIVE_TTL, ignored -> ScopePath.catalog())
                    .loader(ignored -> "catalog-" + catalogLoads.incrementAndGet())
                    .refreshAfterWrite(Duration.ofNanos(1), refreshes::add).build());
            Assertions.assertFalse(pinned.isAutoRefresh());
            Assertions.assertTrue(timed.isAutoRefresh());
            pinned.get("k");
            timed.get("k");
            Thread.sleep(2);
            pinned.get("k");
            timed.get("k");
            Assertions.assertEquals(1, refreshes.size(), "only the expiring value is refreshed");
        }
    }

    @Test
    void negativePerValueTtlIsNeverRefreshedWhileOthersAre() throws Exception {
        // A per-value TTL below zero means no expiration for that value, so it is not refreshed either; a value
        // with a positive TTL in the same cache still is. MUTATION: dropping the per-value check -> 2 queued -> red.
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> cache = owner.create(definition(POSITIVE_TTL)
                    .accessTtlSeconds(value -> value.startsWith("pinned") ? -1 : 60).build());
            Assertions.assertTrue(cache.isAutoRefresh());
            cache.get("pinned", ignored -> "pinned");
            cache.get("timed", ignored -> "timed");
            Thread.sleep(2);
            Assertions.assertEquals("pinned", cache.get("pinned"));
            Assertions.assertEquals("timed", cache.get("timed"));
            Assertions.assertEquals(1, refreshes.size());
            runRefreshes();
            Assertions.assertEquals("pinned", cache.getIfPresent("pinned"));
            Assertions.assertEquals("catalog-1", cache.getIfPresent("timed"));
        }
    }

    @Test
    void disabledCacheReportsNoRefresh() {
        // Statistics show AUTO_REFRESH from this flag: a cache that is off (ttl 0) holds nothing to refresh.
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            Assertions.assertFalse(owner.create(definition(CacheSpec.of(true, 0, 10)).build()).isAutoRefresh());
        }
    }

    @Test
    void noInstalledIntervalMeansNoRefresh() throws Exception {
        MetaCacheGovernance.configureAutoRefresh(Duration.ZERO, refreshes::add);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> cache = owner.create(definition(POSITIVE_TTL).build());
            Assertions.assertFalse(cache.isAutoRefresh());
            cache.get("k");
            Thread.sleep(2);
            cache.get("k");
            Assertions.assertTrue(refreshes.isEmpty());
        }
    }

    @Test
    void loadScopedReadsWorkOnARefreshedCacheAndRefreshWithTheDefinitionLoader() throws Exception {
        // A request-owned loader cannot outlive its request, so it is safe on a refreshed cache only because the
        // refresh uses the definition's loader. MUTATION: keeping the old rejection -> IllegalStateException -> red.
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> cache = owner.create(definition(POSITIVE_TTL).build());
            Object request = new Object();
            Assertions.assertEquals("scoped", cache.getForLoadScope("k", request, ignored -> "scoped"));
            Thread.sleep(2);
            Assertions.assertEquals("scoped", cache.getForLoadScope("k", new Object(), ignored -> "other"));
            runRefreshes();
            Assertions.assertEquals("catalog-1", cache.getIfPresent("k"));
        }
    }

    @Test
    void bulkFilledCacheRefreshesWhenARefreshingProbeHits() throws Exception {
        // Readers that fill misses in bulk probe with getIfPresent; the refreshing probe schedules the refresh on a
        // due hit, the plain one never does. MUTATION: not scheduling from the probe -> nothing queued -> red.
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> cache = owner.create(definition(POSITIVE_TTL).build());
            cache.put("k", "bulk");
            Thread.sleep(2);
            Assertions.assertEquals("bulk", cache.getIfPresent("k"));
            Assertions.assertTrue(refreshes.isEmpty(), "a plain probe never refreshes");
            Assertions.assertEquals("bulk", cache.getIfPresentAndRefresh("k"));
            Assertions.assertNull(cache.getIfPresentAndRefresh("missing"), "a miss stays the reader's to fill");
            Assertions.assertEquals(1, refreshes.size());
            runRefreshes();
            Assertions.assertEquals("catalog-1", cache.getIfPresent("k"));
        }
    }

    @Test
    void pendingLoadsAreFencedByRefreshAndExactInvalidation() throws Exception {
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> cache = owner.create(definition(POSITIVE_TTL).build());
            cache.put("k", "initial");
            Thread.sleep(2);
            try (MetaCache.PendingLoad<String> early = cache.beginLoad("k");
                    MetaCache.PendingLoad<String> removed = cache.beginLoad("removed");
                    MetaCache.PendingLoad<String> sibling = cache.beginLoad("sibling")) {
                Assertions.assertEquals("initial", cache.getIfPresentAndRefresh("k"));
                runRefreshes();
                cache.invalidateKey("removed");
                Assertions.assertFalse(early.publish("late"));
                Assertions.assertFalse(removed.publish("invalidated"));
                Assertions.assertTrue(sibling.publish("unrelated"));
                Assertions.assertEquals("catalog-1", cache.getIfPresent("k"));
                Assertions.assertNull(cache.getIfPresent("removed"));
                Assertions.assertEquals("unrelated", cache.getIfPresent("sibling"));
            }
            Assertions.assertEquals(0, owner.metrics().getActiveLoadCount());
        }
    }

    @Test
    void aRejectedCandidateDoesNotFenceAnotherPendingLoad() {
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> cache = owner.create(definition(POSITIVE_TTL)
                    .retainIf(value -> !value.equals("oversized")).build());
            try (MetaCache.PendingLoad<String> first = cache.beginLoad("k");
                    MetaCache.PendingLoad<String> second = cache.beginLoad("k")) {
                Assertions.assertFalse(first.publish("oversized"));
                Assertions.assertTrue(second.publish("complete"));
                Assertions.assertEquals("complete", cache.getIfPresent("k"));
            }
        }
    }

    @Test
    void readerFilledCacheExpiresAtTheRefreshIntervalUnlessTtlIsNoExpiration() throws Exception {
        // MUTATION: not applying the interval as a maximum age -> the timed value survives -> red.
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> timed = owner.create(MetaCacheDefinition
                    .<String, String>builder("timed", POSITIVE_TTL, ignored -> ScopePath.catalog())
                    .expireAtRefreshInterval().build());
            MetaCache<String, String> pinned = owner.create(MetaCacheDefinition
                    .<String, String>builder("pinned", CacheSpec.of(true, CacheSpec.CACHE_NO_TTL, 10),
                            ignored -> ScopePath.catalog())
                    .expireAtRefreshInterval().build());
            Assertions.assertTrue(timed.isAutoRefresh());
            Assertions.assertFalse(pinned.isAutoRefresh());
            timed.put("k", "listed");
            pinned.put("k", "listed");
            Thread.sleep(2);
            Assertions.assertNull(timed.getIfPresent("k"), "older than the interval: the next reader lists again");
            Assertions.assertEquals("listed", pinned.getIfPresent("k"), "-1 sets no maximum age");
            Assertions.assertTrue(refreshes.isEmpty(), "nothing is refreshed in the background");
        }
    }

    @Test
    void maximumAgeCountsFromTheWriteNotFromTheLastRead() {
        // A listing that is scanned all the time must still be listed again once it is older than the interval.
        // MUTATION: expireAfterAccess(interval) -> the read just before the boundary keeps the value -> red.
        AtomicLong now = new AtomicLong();
        Duration interval = Duration.ofMinutes(10);
        ScopePath scope = ScopePath.table("db", "tbl");
        try (ScopedMetaCacheRegistry registry = new ScopedMetaCacheRegistry();
                ScopedMetaCache<String, String> cache = new ScopedMetaCache<>(registry, "listing", POSITIVE_TTL,
                        now::get, null, null, null, null, () -> { }, () -> { }, () -> { }, null, null,
                        value -> true, null, null, interval)) {
            cache.put("k", scope, "listed");
            now.set(interval.toNanos() - 1);
            Assertions.assertEquals("listed", cache.getIfPresent("k", scope), "not older than the interval yet");
            now.set(interval.toNanos());
            Assertions.assertNull(cache.getIfPresent("k", scope), "the read 1 ns ago does not extend the age");
        }
    }

    @Test
    void publishedRefreshFencesARequestOwnedLoadThatBeganBeforeIt() throws Exception {
        // Two requests load a cold key, each in its own scope. The first is delayed past the refresh interval: the
        // second publishes, and a refresh then publishes a newer value. The delayed request still gets its own
        // value, but must not bring it back over the refreshed one. MUTATION: no fence on a refresh publication ->
        // the cache goes back to "delayed" -> red.
        ExecutorService requests = Executors.newSingleThreadExecutor();
        CountDownLatch delayedLoadStarted = new CountDownLatch(1);
        CountDownLatch releaseDelayedLoad = new CountDownLatch(1);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            MetaCache<String, String> cache = owner.create(definition(POSITIVE_TTL).build());
            Future<String> delayed = requests.submit(() -> cache.getForLoadScope("k", new Object(), ignored -> {
                delayedLoadStarted.countDown();
                await(releaseDelayedLoad);
                return "delayed";
            }));
            await(delayedLoadStarted);
            Assertions.assertEquals("published", cache.getForLoadScope("k", new Object(), ignored -> "published"));
            Thread.sleep(2);
            Assertions.assertEquals("published", cache.get("k"));
            runRefreshes();
            Assertions.assertEquals("catalog-1", cache.getIfPresent("k"));
            releaseDelayedLoad.countDown();
            Assertions.assertEquals("delayed", delayed.get(10, TimeUnit.SECONDS), "the request keeps its own value");
            Assertions.assertEquals("catalog-1", cache.getIfPresent("k"));
        } finally {
            releaseDelayedLoad.countDown();
            requests.shutdownNow();
        }
    }

    @Test
    void automaticRefreshNeedsADefaultLoaderAndExcludesAFixedOne() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> MetaCacheDefinition
                .<String, String>builder("no-loader", POSITIVE_TTL, ignored -> ScopePath.catalog())
                .autoRefresh().build());
        Assertions.assertThrows(IllegalArgumentException.class, () -> definition(POSITIVE_TTL)
                .refreshAfterWrite(Duration.ofMinutes(1), Runnable::run).build());
        Assertions.assertThrows(IllegalArgumentException.class, () -> definition(POSITIVE_TTL)
                .expireAtRefreshInterval().build());
    }

    private MetaCacheDefinition.Builder<String, String> definition(CacheSpec spec) {
        Function<String, String> catalogLoader = ignored -> "catalog-" + catalogLoads.incrementAndGet();
        return MetaCacheDefinition.<String, String>builder("auto-refresh", spec, ignored -> ScopePath.catalog())
                .loader(catalogLoader)
                .autoRefresh();
    }

    private void runRefreshes() {
        Runnable refresh;
        while ((refresh = refreshes.poll()) != null) {
            refresh.run();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            Assertions.assertTrue(latch.await(10, TimeUnit.SECONDS), "timed out");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
