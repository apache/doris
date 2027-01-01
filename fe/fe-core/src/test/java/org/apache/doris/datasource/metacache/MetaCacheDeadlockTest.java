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
import org.apache.doris.common.ThreadPoolManager;
import org.apache.doris.connector.cache.CacheSpec;
import org.apache.doris.connector.cache.CatalogMetaCache;
import org.apache.doris.connector.cache.MetaCache;
import org.apache.doris.connector.cache.MetaCacheDefinition;
import org.apache.doris.connector.cache.MetaCacheGovernance;
import org.apache.doris.connector.cache.ScopePath;
import org.apache.doris.datasource.ExternalMetaCacheMgr;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tests for metadata cache operations with bounded executors.
 */
public class MetaCacheDeadlockTest {

    @Test
    public void testFullCommonRefreshQueueDoesNotBlockCacheHit() throws Exception {
        ThreadPoolExecutor pool = singleWorkerRefreshPool();
        CountDownLatch release = new CountDownLatch(1);
        try (CatalogMetaCache owner = CatalogMetaCache.unmanaged()) {
            AtomicInteger loads = new AtomicInteger();
            MetaCache<String, Integer> cache = owner.create(MetaCacheDefinition
                    .<String, Integer>builder("test", CacheSpec.of(true, 600, 10), key -> ScopePath.catalog())
                    .loader(key -> loads.incrementAndGet())
                    .refreshAfterWrite(Duration.ofNanos(1), pool)
                    .build());
            Assertions.assertEquals(1, cache.get("k"));

            // Keep the only worker busy until both reads finish, so no queue slot can open on its own.
            pool.submit(() -> release.await(30, TimeUnit.SECONDS));
            int capacity = pool.getQueue().remainingCapacity();
            for (int i = 0; i < capacity; i++) {
                pool.execute(() -> { });
            }
            Assertions.assertEquals(0, pool.getQueue().remainingCapacity());
            Assertions.assertTimeout(Duration.ofSeconds(2), () -> Assertions.assertEquals(1, cache.get("k")));
            Assertions.assertEquals(1, loads.get());

            // A rejected refresh must leave the key eligible for the next hit.
            pool.getQueue().clear();
            Assertions.assertEquals(1, cache.get("k"));
            Assertions.assertEquals(1, pool.getQueue().size());
            release.countDown();
            pool.submit(() -> { }).get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(2, cache.getIfPresent("k"));
        } finally {
            release.countDown();
            pool.shutdownNow();
        }
    }

    private static ThreadPoolExecutor singleWorkerRefreshPool() {
        int previous = Config.max_external_cache_loader_thread_pool_size;
        // Construct the real serving pool without changing the process-wide refresh policy.
        try (MockedStatic<MetaCacheGovernance> ignored = Mockito.mockStatic(MetaCacheGovernance.class)) {
            Config.max_external_cache_loader_thread_pool_size = 1;
            return (ThreadPoolExecutor) new ExternalMetaCacheMgr(false).commonRefreshExecutor();
        } finally {
            Config.max_external_cache_loader_thread_pool_size = previous;
        }
    }

    @Test
    public void testNestedInvalidateAllWithBoundedExecutor() throws InterruptedException {
        ExecutorService executor = new ThreadPoolExecutor(
                1, 1,
                0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(1),
                new ThreadPoolManager.BlockedPolicy("TestExecutor", 200)
        );

        CacheSpec cacheSpec = CacheSpec.of(true, CacheSpec.CACHE_NO_TTL, 100);
        FeMetaCacheEntry<String, String> tableCache = FeMetaCacheEntry.withSyncRemovalListener(
                "tableCache",
                key -> "table-" + key,
                cacheSpec,
                executor,
                (key, value, cause) -> {
                });
        for (int i = 0; i < 100; i++) {
            tableCache.put("table" + i, "table-" + i);
        }

        FeMetaCacheEntry<String, String> dbCache = FeMetaCacheEntry.withSyncRemovalListener(
                "databaseCache",
                key -> "db-" + key,
                CacheSpec.of(true, CacheSpec.CACHE_NO_TTL, 1),
                executor,
                (key, value, cause) -> tableCache.invalidateAll());
        dbCache.put("db0", "db-0");

        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(5);
        for (int i = 1; i <= 5; i++) {
            final int idx = i;
            new Thread(() -> {
                try {
                    startLatch.await();
                    dbCache.put("db" + idx, "db-" + idx);
                } catch (Exception e) {
                    // Ignore
                } finally {
                    doneLatch.countDown();
                }
            }).start();
        }

        startLatch.countDown();
        boolean completed = doneLatch.await(2, TimeUnit.SECONDS);

        executor.shutdown();
        boolean terminated = executor.awaitTermination(1, TimeUnit.SECONDS);

        Assertions.assertTrue(completed && terminated, "FeMetaCacheEntry deadlock detected. Ensure sync removal listeners use direct execution.");
    }
}
