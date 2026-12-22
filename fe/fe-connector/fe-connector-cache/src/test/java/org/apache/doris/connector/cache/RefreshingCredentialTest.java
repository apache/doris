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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

class RefreshingCredentialTest {
    private final AtomicLong now = new AtomicLong(100);

    private RefreshingCredential<Long> credential(long initial) {
        return new RefreshingCredential<>(initial, value -> value == 0 ? OptionalLong.empty() : OptionalLong.of(value),
                Duration.ofMillis(20), Duration.ofMillis(100), now::get);
    }

    @Test
    void expiryMarginAndUnknownLifetime() {
        RefreshingCredential<Long> cache = credential(180);
        now.set(159);
        Assertions.assertEquals(180L, cache.get(Assertions::fail));
        now.set(160);
        Assertions.assertEquals(0L, cache.get(() -> 0L));
        now.set(259);
        Assertions.assertEquals(0L, cache.get(Assertions::fail));
        now.set(260);
        Assertions.assertEquals(500L, cache.get(() -> 500L));
        now.set(360);
        Assertions.assertEquals(600L, cache.get(() -> 600L));
    }

    @Test
    void failedOrAlreadyExpiredResultsAreNeverPublished() {
        RefreshingCredential<Long> cache = credential(99);
        Assertions.assertThrows(IllegalArgumentException.class, () -> cache.get(() -> {
            throw new IllegalArgumentException();
        }));
        Assertions.assertThrows(IllegalStateException.class, () -> cache.get(() -> {
            now.set(120);
            return 110L;
        }));
        Assertions.assertEquals(130L, cache.get(() -> 130L));
        Assertions.assertEquals(130L, cache.get(Assertions::fail));
        now.set(130);
        Assertions.assertEquals(300L, cache.get(() -> 300L));
    }

    @Test
    void concurrentReadersShareRefreshOnlyWithinOneScope() throws Exception {
        RefreshingCredential<Long> cache = credential(100);
        RefreshingCredential<Long> other = credential(100);
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(8);
        try {
            List<Future<Long>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                results.add(executor.submit(() -> cache.get(() -> {
                    calls.incrementAndGet();
                    started.countDown();
                    try {
                        Assertions.assertTrue(release.await(10, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                    return 200L;
                })));
            }
            Assertions.assertTrue(started.await(10, TimeUnit.SECONDS));
            Assertions.assertEquals(300L, other.get(() -> 300L));
            release.countDown();
            for (Future<Long> result : results) {
                Assertions.assertEquals(200L, result.get(10, TimeUnit.SECONDS));
            }
            Assertions.assertEquals(1, calls.get());
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }
}
