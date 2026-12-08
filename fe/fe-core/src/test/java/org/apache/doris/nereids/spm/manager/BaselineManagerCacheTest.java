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

package org.apache.doris.nereids.spm.manager;

import org.apache.doris.cloud.rpc.VersionHelper.VersionReadTimeoutException;
import org.apache.doris.cloud.rpc.VersionReadDeadline;
import org.apache.doris.common.FeConstants;
import org.apache.doris.nereids.spm.BaselinePlan;
import org.apache.doris.nereids.spm.BaselineStatus;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.statistics.repository.ResultRow;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * The matching-path row cache (round-59 refactor):
 *
 * - memory holds the FULL bind_sql_hash set (knownHashes) plus, per hash, its complete
 *   row set only AFTER that hash was matched (or published locally);
 * - in the durable mode a cache miss reads the hash's rows from the internal table and
 *   caches them atomically (all rows of that hash, never a partial set);
 * - the cache is an LRU bounded by spm_baseline_cache_size, so the rows of one hash are
 *   evicted together;
 * - a failed read degrades that single match attempt and is never cached.
 */
public class BaselineManagerCacheTest {

    private final BaselineTestDoubles.TestBaselineStore store =
            new BaselineTestDoubles.TestBaselineStore();
    private final BaselineTestDoubles.TestClusterGateway gateway =
            new BaselineTestDoubles.TestClusterGateway();
    private BaselineManager manager;
    private int originalCacheSize;
    private boolean originalInternalSchemaDb;

    @BeforeEach
    public void setUp() {
        originalInternalSchemaDb = FeConstants.enableInternalSchemaDb;
        originalCacheSize = VariableMgr.getDefaultSessionVariable().getSpmBaselineCacheSize();
        manager = new BaselineManager(store, gateway, System::currentTimeMillis);
        BaselineManagerTestAccess.clear(manager);
    }

    @AfterEach
    public void tearDown() {
        BaselineManagerTestAccess.clear(manager);
        VariableMgr.getDefaultSessionVariable().setSpmBaselineCacheSize(originalCacheSize);
        FeConstants.enableInternalSchemaDb = originalInternalSchemaDb;
    }

    private static BaselinePlan row(long id, String digest, long hash, BaselineStatus status) {
        BaselinePlan p = new BaselinePlan();
        p.setId(id);
        p.setBindSql("SELECT 1 FROM t WHERE k = ?");
        p.setBindSqlDigest(digest);
        p.setBindSqlHash(hash);
        p.setPlanSql("SELECT 1 FROM t WHERE k = _spm_const_var(1)");
        p.setCost(1.0D);
        p.setQueryTimeMs(-1L);
        p.setStatus(status);
        return p;
    }

    private void enableCloudFixture() {
        FeConstants.enableInternalSchemaDb = true;
        store.durableOverride = true;
        store.snapshotUsesDurableHashReads = true;
        BaselineManagerTestAccess.enableDurableRefresh(manager);
    }

    private static BaselinePlan cloudRow(long id, String digest, long hash, BaselineStatus status) {
        BaselinePlan p = row(id, digest, hash, status);
        p.setBindSql("SELECT 1 FROM t WHERE k = 1");
        p.setPlanFrozen(true);
        return p;
    }

    @Test
    public void testShowSettlingDisableFenceInvalidatesColdRead() throws Exception {
        store.durableOverride = true;
        store.snapshotUsesDurableHashReads = true;
        BaselinePlan enabled = row(101L, "digest", 11L, BaselineStatus.ENABLED);
        BaselinePlan disabled = row(101L, "digest", 11L, BaselineStatus.DISABLED);
        store.snapshotReader = () -> Map.of(101L, enabled);
        manager.applyRefreshedBaselines(Map.of(101L, enabled));
        BaselineManagerTestAccess.recordPendingMutationFence(manager, 101L, BaselineStatus.DISABLED, 0L);
        CountDownLatch oldRowRead = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        store.byHashReader = hash -> {
            oldRowRead.countDown();
            try {
                Assertions.assertTrue(resume.await(10, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            return List.of(enabled);
        };
        FutureTask<List<BaselinePlan>> lookup = new FutureTask<>(() -> manager.findCandidateBaselines(
                "digest", 11L, System.currentTimeMillis() + 30000));
        Thread reader = new Thread(lookup, "spm-disable-cold-read");
        reader.start();
        try {
            Assertions.assertTrue(oldRowRead.await(10, TimeUnit.SECONDS));
            store.snapshotReader = () -> Map.of(101L, disabled);
            Assertions.assertEquals(BaselineStatus.DISABLED, manager.getAllBaselines().get(0).getStatus());
            Assertions.assertFalse(BaselineManagerTestAccess.hasPendingMutationFence(manager, 101L));
            store.byHashReader = hash -> List.of(disabled);
        } finally {
            resume.countDown();
            reader.join(10000);
        }
        Assertions.assertTrue(lookup.get(10, TimeUnit.SECONDS).isEmpty(), "discard the stale cold read");
        Assertions.assertTrue(manager.findCandidateBaselines("digest", 11L).isEmpty());
        Assertions.assertTrue(manager.findCandidateBaselines("digest", 11L).isEmpty(), "no stale warm hit");
    }

    @Test
    public void testAlterAbsentInvalidatesEvictedHashColdRead() throws Exception {
        store.durableOverride = true;
        VariableMgr.getDefaultSessionVariable().setSpmBaselineCacheSize(1);
        BaselinePlan old = row(41L, "digest", 11L, BaselineStatus.ENABLED);
        BaselinePlan peer = row(42L, "peer", 11L, BaselineStatus.ENABLED);
        BaselinePlan eviction = row(43L, "other", 12L, BaselineStatus.ENABLED);
        manager.applyRefreshedBaselines(Map.of(41L, old, 42L, peer, 43L, eviction));
        store.byHashReader = hash -> hash == 11L ? List.of(old, peer) : List.of(eviction);
        Assertions.assertEquals(List.of(old), manager.findCandidateBaselines("digest", 11L));
        Assertions.assertNotNull(BaselineManagerTestAccess.rawCacheGet(manager, 41L));

        CountDownLatch alterProbing = new CountDownLatch(1);
        CountDownLatch deleteVisible = new CountDownLatch(1);
        CountDownLatch coldRead = new CountDownLatch(1);
        CountDownLatch resumeCold = new CountDownLatch(1);
        AtomicBoolean deleted = new AtomicBoolean();
        store.byIdReader = id -> {
            // updateStatus already retained the cached row when it probes durable state.
            alterProbing.countDown();
            awaitLatch(deleteVisible);
            return deleted.get() ? List.of() : List.of(old);
        };
        store.byHashReader = hash -> {
            if (hash == 12L) {
                return List.of(eviction);
            }
            if (deleted.get()) {
                return List.of(peer);
            }
            // Snapshot the previous master's row before its delayed DELETE becomes visible.
            List<BaselinePlan> snapshot = List.of(old, peer);
            coldRead.countDown();
            awaitLatch(resumeCold);
            return snapshot;
        };

        FutureTask<Boolean> alter = new FutureTask<>(() -> manager.updateStatus(41L, BaselineStatus.DISABLED));
        FutureTask<List<BaselinePlan>> lookup = new FutureTask<>(() -> manager.findCandidateBaselines(
                "digest", 11L, System.currentTimeMillis() + 30000));
        Thread writer = new Thread(alter, "spm-absent-alter");
        Thread reader = new Thread(lookup, "spm-absent-cold-read");
        writer.start();
        try {
            Assertions.assertTrue(alterProbing.await(10, TimeUnit.SECONDS));
            Assertions.assertEquals(List.of(eviction), manager.findCandidateBaselines("other", 12L));
            Assertions.assertNull(BaselineManagerTestAccess.rawCacheGet(manager, 41L),
                    "LRU pressure evicted the hash while ALTER retained its row");
            reader.start();
            Assertions.assertTrue(coldRead.await(10, TimeUnit.SECONDS));
            deleted.set(true);
            deleteVisible.countDown();
            Assertions.assertFalse(alter.get(10, TimeUnit.SECONDS), "ALTER observes durable absence");
        } finally {
            deleteVisible.countDown();
            resumeCold.countDown();
            writer.join(10000);
            reader.join(10000);
        }

        Assertions.assertTrue(lookup.get(10, TimeUnit.SECONDS).isEmpty(),
                "the pre-delete cold read must not publish or return the absent baseline");
        Assertions.assertEquals(0, BaselineManagerTestAccess.cachedHashCountFor(manager, 11L));
        Assertions.assertTrue(manager.findCandidateBaselines("digest", 11L).isEmpty());
        Assertions.assertEquals(List.of(peer), manager.findCandidateBaselines("peer", 11L),
                "the surviving peer is reloaded and cached normally");
        Assertions.assertNull(BaselineManagerTestAccess.rawCacheGet(manager, 41L));
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            Assertions.assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    @Test
    public void testAlterAdoptionCannotResurrectFencedRowInWarmBucket() {
        store.durableOverride = true;
        VariableMgr.getDefaultSessionVariable().setSpmBaselineCacheSize(1);
        BaselinePlan enabled = row(41L, "digest", 11L, BaselineStatus.ENABLED);
        BaselinePlan other = row(42L, "digest", 11L, BaselineStatus.ENABLED);
        other.setPlanSql("SELECT 2 FROM t WHERE k = _spm_const_var(1)");
        BaselinePlan eviction = row(43L, "other", 12L, BaselineStatus.ENABLED);
        manager.applyRefreshedBaselines(Map.of(41L, enabled, 42L, other, 43L, eviction));
        // The durable store still reads ENABLED even after a successful DISABLE was published.
        store.byHashReader = hash -> hash == 11L ? List.of(enabled, other) : List.of(eviction);
        store.byIdReader = id -> id == 41L ? List.of(enabled) : List.of();
        Assertions.assertEquals(2, manager.findCandidateBaselines("digest", 11L).size());
        BaselinePlan cached = BaselineManagerTestAccess.rawCacheGet(manager, 41L);
        // Keep the old durable row independent of the mutable cached object.
        BaselinePlan stale = enabled.copyPersistedScalars();
        store.byHashReader = hash -> hash == 11L ? List.of(stale, other) : List.of(eviction);
        store.byIdReader = id -> id == 41L ? List.of(stale) : List.of();
        BaselineManagerTestAccess.publishStatusAndFence(manager, cached, BaselineStatus.DISABLED, 1L);
        Assertions.assertTrue(BaselineManagerTestAccess.isPendingMutationFenceConfirmed(manager, 41L));
        Assertions.assertEquals(1, manager.findCandidateBaselines("other", 12L).size());
        Assertions.assertEquals(0, BaselineManagerTestAccess.cachedHashCountFor(manager, 11L));
        List<BaselinePlan> candidates = manager.findCandidateBaselines("digest", 11L);
        Assertions.assertEquals(1, candidates.size());
        Assertions.assertEquals(42L, candidates.get(0).getId());
        Assertions.assertNull(BaselineManagerTestAccess.rawCacheGet(manager, 41L));

        Assertions.assertThrows(IllegalStateException.class,
                () -> manager.updateStatus(41L, BaselineStatus.ENABLED));
        Assertions.assertNull(BaselineManagerTestAccess.rawCacheGet(manager, 41L),
                "rejected ALTER must not insert the stale ENABLED row");
        store.byHashReader = hash -> {
            throw new AssertionError("warm bucket must not read durable rows again");
        };
        candidates = manager.findCandidateBaselines("digest", 11L);
        Assertions.assertEquals(1, candidates.size());
        Assertions.assertEquals(42L, candidates.get(0).getId());
    }

    @Test
    public void testCloudColdHashReadRequiresStableVersionsAndHotHitDoesNotReadVersions() {
        enableCloudFixture();
        AtomicLong version = new AtomicLong(1);
        AtomicInteger versionReads = new AtomicInteger();
        store.cloudVersionReader = () -> {
            versionReads.incrementAndGet();
            return Map.of(1L, version.get(), 2L, 1L, 3L, 1L);
        };
        BaselinePlan first = cloudRow(101L, "first", 11L, BaselineStatus.ENABLED);
        BaselinePlan second = cloudRow(102L, "second", 12L, BaselineStatus.ENABLED);
        store.snapshotReader = () -> Map.of(101L, first, 102L, second);
        store.byHashReader = h -> h == 11L ? List.of(first) : List.of(second);
        BaselineManagerTestAccess.prepareLoad(manager);
        manager.loadFromInternalTable();
        Assertions.assertEquals(0, BaselineManagerTestAccess.cachedHashCount(manager));
        Assertions.assertEquals(1, manager.findCandidateBaselines("first", 11L).size());
        int warmReads = versionReads.get();
        Assertions.assertEquals(1, manager.findCandidateBaselines("first", 11L).size());
        Assertions.assertEquals(warmReads, versionReads.get(), "hot reuse requires no Meta Service RPC");

        store.byHashReader = h -> {
            version.incrementAndGet();
            return List.of(second);
        };
        Assertions.assertTrue(manager.findCandidateBaselines("second", 12L).isEmpty());
        Assertions.assertTrue(manager.findCandidateBaselines("first", 11L).isEmpty(),
                "a conflicting Cloud read suspends GLOBAL replay, including old hot entries");
        store.byHashReader = h -> h == 11L ? List.of(first) : List.of(second);
        manager.refreshFromInternalTable();
        Assertions.assertEquals(1, manager.findCandidateBaselines("first", 11L).size());
        Assertions.assertEquals(1, manager.findCandidateBaselines("second", 12L).size());
    }

    @Test
    public void testCloudVersionMismatchDoesNotWaitForSnapshotPublicationLock() throws Exception {
        enableCloudFixture();
        AtomicLong version = new AtomicLong(1);
        store.cloudVersionReader = () -> Map.of(1L, version.get(), 2L, 1L, 3L, 1L);
        BaselinePlan hot = cloudRow(101L, "hot", 11L, BaselineStatus.ENABLED);
        BaselinePlan cold = cloudRow(102L, "cold", 12L, BaselineStatus.ENABLED);
        Map<Long, BaselinePlan> snapshot = Map.of(101L, hot, 102L, cold);
        store.snapshotReader = () -> snapshot;
        store.byHashReader = hash -> List.of(hot);
        BaselineManagerTestAccess.prepareLoad(manager);
        manager.loadFromInternalTable();
        Assertions.assertEquals(1, manager.findCandidateBaselines("hot", 11L).size());

        for (String publicationOrder : List.of("none", "old", "newer")) {
            CountDownLatch readStarted = new CountDownLatch(1);
            CountDownLatch finishRead = new CountDownLatch(1);
            store.byHashReader = hash -> {
                readStarted.countDown();
                awaitLatch(finishRead);
                return List.of(cold);
            };
            FutureTask<List<BaselinePlan>> lookup = new FutureTask<>(
                    () -> manager.findCandidateBaselines("cold", 12L, System.currentTimeMillis() + 10000));
            Thread reader = new Thread(lookup, "spm-cloud-mismatch");
            reader.start();
            Lock publication = BaselineManagerTestAccess.stateWriteLock(manager);
            try {
                Assertions.assertTrue(readStarted.await(5, TimeUnit.SECONDS));
                publication.lock();
                try {
                    // The old publication certifies V1 just before the remote write;
                    // the newer publication certifies V2 after it. Both advance the generation.
                    if ("old".equals(publicationOrder)) {
                        manager.refreshFromInternalTable();
                    }
                    version.incrementAndGet();
                    if ("newer".equals(publicationOrder)) {
                        manager.refreshFromInternalTable();
                    }
                    finishRead.countDown();
                    Assertions.assertTrue(lookup.get(2, TimeUnit.SECONDS).isEmpty(),
                            "the error path must not wait for the held publication lock");
                    Assertions.assertEquals("newer".equals(publicationOrder), manager.hasBaselines(),
                            "a publication must cover the observed version, not just advance generation");
                } finally {
                    publication.unlock();
                }
            } finally {
                finishRead.countDown();
                reader.join(10000);
            }
            store.byHashReader = hash -> hash == 11L ? List.of(hot) : List.of(cold);
            manager.refreshFromInternalTable();
            Assertions.assertEquals(1, manager.findCandidateBaselines("hot", 11L).size());
        }
    }

    @Test
    public void testWarmCacheDeadlineDuringSnapshotMerge() throws Exception {
        enableCloudFixture();
        BaselinePlan hot = cloudRow(101L, "hot", 11L, BaselineStatus.ENABLED);
        BaselinePlan other = cloudRow(102L, "other", 12L, BaselineStatus.ENABLED);
        store.snapshotReader = () -> Map.of(101L, hot, 102L, other);
        store.byHashReader = hash -> hash == 11L ? List.of(hot) : List.of(other);
        BaselineManagerTestAccess.prepareLoad(manager);
        manager.loadFromInternalTable();
        Assertions.assertEquals(1, manager.findCandidateBaselines("hot", 11L).size());
        Assertions.assertEquals(1, manager.findCandidateBaselines("other", 12L).size());

        CountDownLatch hashing = new CountDownLatch(1);
        CountDownLatch finishHashing = new CountDownLatch(1);
        CountDownLatch merging = new CountDownLatch(1);
        CountDownLatch finishMerge = new CountDownLatch(1);
        ReentrantLock cacheLock = BaselineManagerTestAccess.cacheLock(manager);
        ReentrantReadWriteLock.WriteLock writeLock = BaselineManagerTestAccess.stateWriteLock(manager);
        BaselinePlan fresh = Mockito.spy(other.copyPersistedScalars());
        AtomicBoolean firstHash = new AtomicBoolean(true);
        AtomicBoolean firstMerge = new AtomicBoolean(true);
        Mockito.doAnswer(invocation -> {
            if (writeLock.isHeldByCurrentThread()) {
                if (!cacheLock.isHeldByCurrentThread() && firstHash.compareAndSet(true, false)) {
                    hashing.countDown();
                    awaitLatch(finishHashing);
                } else if (cacheLock.isHeldByCurrentThread() && firstMerge.compareAndSet(true, false)) {
                    merging.countDown();
                    awaitLatch(finishMerge);
                }
            }
            return invocation.callRealMethod();
        }).when(fresh).getQueryId();

        long version = manager.getStateVersion();
        FutureTask<Boolean> publish = new FutureTask<>(() ->
                manager.applyRefreshedSnapshotIfUnchanged(version, Map.of(101L, hot, 102L, fresh)));
        Thread publisher = new Thread(publish, "spm-cache-merge-deadline");
        publisher.start();
        Thread lookupThread = null;
        try {
            Assertions.assertTrue(hashing.await(5, TimeUnit.SECONDS),
                    "whole-store signatures must be prepared outside the cache lock");
            Assertions.assertEquals(1, manager.findCandidateBaselines("hot", 11L,
                    System.currentTimeMillis() + 1000).size(), "signature preparation must not block a hot hit");
            finishHashing.countDown();
            Assertions.assertTrue(merging.await(5, TimeUnit.SECONDS));
            FutureTask<List<BaselinePlan>> lookup = new FutureTask<>(() ->
                    manager.findCandidateBaselines("hot", 11L, System.currentTimeMillis() + 100));
            lookupThread = new Thread(lookup, "spm-cache-merge-hot-lookup");
            lookupThread.start();
            Assertions.assertTrue(lookup.get(2, TimeUnit.SECONDS).isEmpty(),
                    "a short-budget lookup must return before the held cache merge ends");
        } finally {
            finishHashing.countDown();
            finishMerge.countDown();
            publisher.join(10000);
            if (lookupThread != null) {
                lookupThread.join(10000);
            }
        }
        Assertions.assertTrue(publish.get(5, TimeUnit.SECONDS));
        Assertions.assertEquals(1, manager.findCandidateBaselines("hot", 11L).size());
    }

    @Test
    public void testCloudMismatchDuringSnapshotMergeRemainsSuspended() throws Exception {
        enableCloudFixture();
        AtomicLong version = new AtomicLong(1);
        store.cloudVersionReader = () -> Map.of(1L, version.get(), 2L, 1L, 3L, 1L);
        BaselinePlan hot = cloudRow(101L, "hot", 11L, BaselineStatus.ENABLED);
        BaselinePlan cold = cloudRow(102L, "cold", 12L, BaselineStatus.ENABLED);
        store.snapshotReader = () -> Map.of(101L, hot, 102L, cold);
        store.byHashReader = hash -> List.of(hot);
        BaselineManagerTestAccess.prepareLoad(manager);
        manager.loadFromInternalTable();
        Assertions.assertEquals(1, manager.findCandidateBaselines("hot", 11L).size());

        CountDownLatch readStarted = new CountDownLatch(1);
        CountDownLatch finishRead = new CountDownLatch(1);
        store.byHashReader = hash -> {
            readStarted.countDown();
            awaitLatch(finishRead);
            return List.of(cold);
        };
        FutureTask<List<BaselinePlan>> lookup = new FutureTask<>(
                () -> manager.findCandidateBaselines("cold", 12L, System.currentTimeMillis() + 10000));
        Thread reader = new Thread(lookup, "spm-cloud-mismatch-during-merge");
        reader.start();

        CountDownLatch merging = new CountDownLatch(1);
        CountDownLatch finishMerge = new CountDownLatch(1);
        ReentrantReadWriteLock.WriteLock writeLock = BaselineManagerTestAccess.stateWriteLock(manager);
        BaselinePlan delayed = Mockito.spy(hot.copyPersistedScalars());
        AtomicBoolean first = new AtomicBoolean(true);
        Mockito.doAnswer(invocation -> {
            if (writeLock.isHeldByCurrentThread() && first.compareAndSet(true, false)) {
                // This getter runs in applyRefreshedBaselinesLocked, after final version validation.
                merging.countDown();
                awaitLatch(finishMerge);
            }
            return invocation.callRealMethod();
        }).when(delayed).getBindSqlHash();
        long oldVersion = manager.getStateVersion();
        FutureTask<Boolean> publish = new FutureTask<>(() ->
                manager.applyRefreshedSnapshotIfUnchanged(oldVersion, Map.of(101L, delayed, 102L, cold)));
        Thread publisher = new Thread(publish, "spm-cloud-old-publication");
        try {
            Assertions.assertTrue(readStarted.await(5, TimeUnit.SECONDS));
            publisher.start();
            Assertions.assertTrue(merging.await(5, TimeUnit.SECONDS));
            version.incrementAndGet();
            finishRead.countDown();
            Assertions.assertTrue(lookup.get(2, TimeUnit.SECONDS).isEmpty());
            Assertions.assertFalse(manager.hasBaselines());
            finishMerge.countDown();
            Assertions.assertTrue(publish.get(5, TimeUnit.SECONDS));
            Assertions.assertFalse(manager.hasBaselines(), "publishing V1 must not erase the V2 suspension");
            Assertions.assertTrue(manager.findCandidateBaselines("hot", 11L).isEmpty());
        } finally {
            finishRead.countDown();
            finishMerge.countDown();
            reader.join(10000);
            publisher.join(10000);
        }
        BaselinePlan disabled = hot.copyPersistedScalars();
        disabled.setStatus(BaselineStatus.DISABLED);
        store.snapshotReader = () -> Map.of(101L, disabled, 102L, cold);
        store.byHashReader = hash -> hash == 11L ? List.of(disabled) : List.of(cold);
        manager.refreshFromInternalTable();
        Assertions.assertTrue(manager.hasBaselines());
        Assertions.assertTrue(manager.findCandidateBaselines("hot", 11L).isEmpty());
        Assertions.assertEquals(1, manager.findCandidateBaselines("cold", 12L).size());
    }

    @Test
    public void testCloudColdReadDeadlineDoesNotSuspendHotReplay() {
        enableCloudFixture();
        store.cloudVersionReader = () -> Map.of(1L, 1L, 2L, 1L, 3L, 1L);
        BaselinePlan hot = cloudRow(101L, "hot", 11L, BaselineStatus.ENABLED);
        BaselinePlan cold = cloudRow(102L, "cold", 12L, BaselineStatus.ENABLED);
        store.snapshotReader = () -> Map.of(101L, hot, 102L, cold);
        store.byHashReader = h -> h == 11L ? List.of(hot) : List.of(cold);
        BaselineManagerTestAccess.prepareLoad(manager);
        manager.loadFromInternalTable();
        Assertions.assertEquals(1, manager.findCandidateBaselines("hot", 11L).size());

        List<Long> deadlines = new ArrayList<>();
        AtomicInteger byHashReads = new AtomicInteger();
        store.byHashTimedReader = (hash, timeoutSeconds) -> {
            Assertions.assertTrue(timeoutSeconds > 0 && timeoutSeconds <= 5);
            Assertions.assertEquals(deadlines.get(0).longValue(), VersionReadDeadline.currentReadDeadline());
            byHashReads.incrementAndGet();
            return List.of(cold);
        };
        // Timeout before SQL: no candidate read and no GLOBAL suspension.
        store.cloudVersionTimedReader = deadline -> {
            deadlines.add(deadline);
            throw new VersionReadTimeoutException();
        };
        long deadline = System.currentTimeMillis() + 5000;
        Assertions.assertTrue(manager.findCandidateBaselines("cold", 12L, deadline).isEmpty());
        Assertions.assertEquals(List.of(deadline), deadlines);
        Assertions.assertEquals(0, byHashReads.get());
        Assertions.assertEquals(1, manager.findCandidateBaselines("hot", 11L).size());

        // Timeout after SQL also discards the incomplete bucket without suspending hot entries.
        deadlines.clear();
        store.cloudVersionTimedReader = end -> {
            deadlines.add(end);
            if (deadlines.size() == 2) {
                throw new VersionReadTimeoutException();
            }
            return store.cloudVersionReader.get();
        };
        deadline = System.currentTimeMillis() + 5000;
        Assertions.assertTrue(manager.findCandidateBaselines("cold", 12L, deadline).isEmpty());
        Assertions.assertEquals(List.of(deadline, deadline), deadlines);
        Assertions.assertEquals(1, byHashReads.get());
        Assertions.assertEquals(1, manager.findCandidateBaselines("hot", 11L).size());

        // Retry proves no partial bucket was published and both RPCs share the new deadline.
        deadlines.clear();
        store.cloudVersionTimedReader = end -> {
            deadlines.add(end);
            return store.cloudVersionReader.get();
        };
        deadline = System.currentTimeMillis() + 5000;
        Assertions.assertEquals(1, manager.findCandidateBaselines("cold", 12L, deadline).size());
        Assertions.assertEquals(List.of(deadline, deadline), deadlines);
        Assertions.assertEquals(2, byHashReads.get());
        Assertions.assertEquals(Long.MAX_VALUE, VersionReadDeadline.currentReadDeadline());
    }

    @Test
    public void testCloudUnstableRefreshDoesNotPublishAndSuspendsOldCandidates() {
        enableCloudFixture();
        AtomicLong version = new AtomicLong(1);
        store.cloudVersionReader = () -> Map.of(1L, 1L, 2L, version.get(), 3L, 1L);
        BaselinePlan old = cloudRow(103L, "digest", 13L, BaselineStatus.ENABLED);
        store.snapshotReader = () -> Map.of(103L, old);
        store.byHashReader = h -> List.of(old);
        BaselineManagerTestAccess.prepareLoad(manager);
        manager.loadFromInternalTable();
        Assertions.assertEquals(0, BaselineManagerTestAccess.cachedHashCount(manager));
        Assertions.assertEquals(1, manager.findCandidateBaselines("digest", 13L).size());
        BaselinePlan disabled = cloudRow(103L, "digest", 13L, BaselineStatus.DISABLED);
        store.snapshotReader = () -> {
            version.incrementAndGet();
            return Map.of(103L, disabled);
        };
        manager.refreshFromInternalTable();
        Assertions.assertTrue(manager.findCandidateBaselines("digest", 13L).isEmpty());
        store.snapshotReader = () -> Map.of(103L, disabled);
        store.byHashReader = h -> List.of(disabled);
        manager.refreshFromInternalTable();
        Assertions.assertTrue(manager.findCandidateBaselines("digest", 13L).isEmpty());
        Assertions.assertEquals(BaselineStatus.DISABLED, manager.getBaseline(103L).getStatus());
    }

    /**
     * The load path keeps hashes only; the rows of a hash enter the cache exactly when
     * that hash is matched, and the LRU evicts whole hash entries.
     */
    @Test
    public void testOnlyMatchedRowsAreCachedAndLruEvictsWholeHashes() {
        store.durableOverride = true;
        VariableMgr.getDefaultSessionVariable().setSpmBaselineCacheSize(2);

        manager.applyRefreshedBaselines(Map.of(
                101L, row(101L, "digest_a", 0xA1L, BaselineStatus.ENABLED),
                102L, row(102L, "digest_b", 0xB2L, BaselineStatus.ENABLED),
                103L, row(103L, "digest_c", 0xC3L, BaselineStatus.ENABLED)));
        Assertions.assertEquals(0, BaselineManagerTestAccess.cachedHashCount(manager),
                "the loaded state keeps the hash set only, no rows");

        Map<Long, AtomicInteger> reads = new HashMap<>();
        store.byHashReader = hash -> {
            reads.computeIfAbsent(hash, h -> new AtomicInteger()).incrementAndGet();
            switch ((int) hash) {
                case 0xA1:
                    return List.of(row(101L, "digest_a", 0xA1L, BaselineStatus.ENABLED));
                case 0xB2:
                    return List.of(row(102L, "digest_b", 0xB2L, BaselineStatus.ENABLED));
                default:
                    return List.of(row(103L, "digest_c", 0xC3L, BaselineStatus.ENABLED));
            }
        };

        Assertions.assertEquals(1, manager.findCandidateBaselines("digest_a", 0xA1L).size());
        Assertions.assertEquals(1, BaselineManagerTestAccess.cachedHashCount(manager),
                "only the matched hash left a cache entry");

        // a second match of the SAME hash is served from the cache: no re-read
        Assertions.assertEquals(1, manager.findCandidateBaselines("digest_a", 0xA1L).size());
        Assertions.assertEquals(1, reads.get(0xA1L).get());

        // a second distinct hash fills the second slot, a third pushes the least recently
        // used entry (0xA1) out
        Assertions.assertEquals(1, manager.findCandidateBaselines("digest_b", 0xB2L).size());
        Assertions.assertEquals(1, manager.findCandidateBaselines("digest_c", 0xC3L).size());
        Assertions.assertEquals(2, BaselineManagerTestAccess.cachedHashCount(manager),
                "the capacity of 2 holds exactly two hash entries");
        Assertions.assertEquals(1, manager.findCandidateBaselines("digest_a", 0xA1L).size(),
                "the evicted hash is read again");
        Assertions.assertEquals(2, reads.get(0xA1L).get(),
                "0xA1 was evicted: its rows had to be read a second time");
        Assertions.assertEquals(1, reads.get(0xB2L).get(),
                "0xB2 was not touched after its own match: still cached");
        Assertions.assertEquals(2, BaselineManagerTestAccess.cachedHashCount(manager),
                "re-reading 0xA1 evicted the least recently used entry (0xB2)");
    }

    @Test
    public void testDropFindsRowAfterSnapshotMovesItToAnotherCachedHash() {
        BaselinePlan moved = row(301L, "moved", 2L, BaselineStatus.ENABLED);
        BaselinePlan oldBucketPeer = row(302L, "old-peer", 2L, BaselineStatus.ENABLED);
        BaselinePlan newBucketPeer = row(303L, "new-peer", 1L, BaselineStatus.ENABLED);
        manager.applyRefreshedBaselines(Map.of(301L, moved, 302L, oldBucketPeer, 303L, newBucketPeer));

        BaselinePlan replacement = row(301L, "moved", 1L, BaselineStatus.ENABLED);
        manager.applyRefreshedBaselines(Map.of(301L, replacement, 302L, oldBucketPeer, 303L, newBucketPeer));
        Assertions.assertEquals(List.of(replacement), manager.findCandidateBaselines("moved", 1L));
        Assertions.assertTrue(manager.findCandidateBaselines("moved", 2L).isEmpty());

        Assertions.assertTrue(manager.dropBaseline(301L));
        Assertions.assertTrue(manager.findCandidateBaselines("moved", 1L).isEmpty());
        Assertions.assertEquals(List.of(newBucketPeer), manager.findCandidateBaselines("new-peer", 1L));
        Assertions.assertEquals(List.of(oldBucketPeer), manager.findCandidateBaselines("old-peer", 2L));
    }

    /**
     * One hash entry carries EVERY row of that bind_sql (the reviewer requirement: the
     * cache of one bindSql must be complete): a second id of the same hash is served
     * from the same entry without another read - even when it does not participate in
     * the match (the disabled twin).
     */
    @Test
    public void testOneHashIsCachedCompletely() {
        store.durableOverride = true;
        BaselinePlan enabled = row(201L, "digest_x", 0xA1L, BaselineStatus.ENABLED);
        BaselinePlan disabled = row(202L, "digest_x", 0xA1L, BaselineStatus.DISABLED);
        disabled.setPlanSql("SELECT 1 FROM t WHERE k = _spm_const_var(2)");
        AtomicInteger reads = new AtomicInteger();
        store.byHashReader = hash -> {
            reads.incrementAndGet();
            return List.of(enabled, disabled);
        };
        manager.applyRefreshedBaselines(Map.of(201L, enabled, 202L, disabled));

        List<BaselinePlan> matched = manager.findCandidateBaselines("digest_x", 0xA1L);
        Assertions.assertEquals(1, matched.size(), "only the enabled twin is a candidate");
        Assertions.assertEquals(201L, matched.get(0).getId());
        Assertions.assertEquals(1, reads.get());

        Assertions.assertEquals(202L, manager.getBaseline(202L).getId(),
                "the disabled twin of the SAME hash was cached with the match");
        Assertions.assertEquals(1, reads.get(),
                "no second read: the entry holds the complete row set of the hash");
    }

    /**
     * Round-65 review: a handoff can leave the SAME baseline key at two ids (40 enabled /
     * 41 disabled). Snapshot publication hides the older allocation
     * (collapseDuplicateKeyRows), but the RAW by-hash read of a cache miss only chose one
     * winner per id - BOTH ids survived, the active-status filter then dropped the newer
     * DISABLED id 41 and the superseded ENABLED id 40 was replayed although
     * ALTER BASELINE PLAN 41 DISABLE had completed. The matching path must apply the
     * snapshot's cross-id collapse to its own read.
     */
    @Test
    public void testCrossIdSameKeyTwinsCollapseOnCacheMiss() {
        store.durableOverride = true;
        // the local state knows only the newer allocation (id 41, disabled)
        BaselinePlan disabled41 = row(41L, "digest_h", 0xD4L, BaselineStatus.DISABLED);
        manager.applyRefreshedBaselines(Map.of(41L, disabled41));
        Assertions.assertEquals(0, BaselineManagerTestAccess.cachedHashCount(manager),
                "precondition: a durable load keeps the hash only, no rows");

        // the raw read still serves the two allocations of the SAME key (identical
        // digest / planSql / fingerprint): only the id and the status differ
        BaselinePlan enabled40 = row(40L, "digest_h", 0xD4L, BaselineStatus.ENABLED);
        AtomicInteger reads = new AtomicInteger();
        store.byHashReader = hash -> {
            reads.incrementAndGet();
            return List.of(enabled40, disabled41);
        };

        Assertions.assertTrue(manager.findCandidateBaselines("digest_h", 0xD4L).isEmpty(),
                "the superseded ENABLED twin must not be replayed after id 41 was"
                        + " disabled");
        Assertions.assertEquals(1, reads.get(), "the read itself must have happened");
    }

    /**
     * A failing by-hash read degrades that single attempt (empty result) and must never
     * leave a partial / empty cache entry behind: the next match reads again.
     */
    @Test
    public void testFailedReadIsNeverCached() {
        store.durableOverride = true;
        AtomicInteger reads = new AtomicInteger();
        store.byHashReader = hash -> {
            reads.incrementAndGet();
            throw new RuntimeException("table unavailable");
        };
        manager.applyRefreshedBaselines(Map.of(
                301L, row(301L, "digest_e", 0xE1L, BaselineStatus.ENABLED)));

        Assertions.assertTrue(manager.findCandidateBaselines("digest_e", 0xE1L).isEmpty());
        Assertions.assertEquals(1, reads.get());
        Assertions.assertEquals(0, BaselineManagerTestAccess.cachedHashCount(manager),
                "a failed read leaves no cache entry");

        Assertions.assertTrue(manager.findCandidateBaselines("digest_e", 0xE1L).isEmpty());
        Assertions.assertEquals(2, reads.get(), "the miss was not negative-cached");
    }

    /**
     * The in-memory (non-durable) mode - the one FE unit tests and the seam-driven paths
     * run in - keeps whole rows in the cache, one complete entry per published hash.
     */
    @Test
    public void testInMemoryModeCachesPublishedHashesCompletely() {
        // the twins must differ in their stored plan: identical (digest, planSql) rows of
        // one key are merged by the duplicate-key collapse, not by the cache
        BaselinePlan active = row(401L, "digest_f", 0xF1L, BaselineStatus.ENABLED);
        BaselinePlan disabled = row(402L, "digest_f", 0xF1L, BaselineStatus.DISABLED);
        disabled.setPlanSql("SELECT 1 FROM t WHERE k = _spm_const_var(2)");
        manager.applyRefreshedBaselines(Map.of(401L, active, 402L, disabled));

        Assertions.assertEquals(1, BaselineManagerTestAccess.cachedHashCount(manager));
        Assertions.assertEquals(402L, manager.getBaseline(402L).getId());
        Assertions.assertEquals(1, manager.findCandidateBaselines("digest_f", 0xF1L).size());
        Assertions.assertEquals(2, manager.getAllBaselines().size());
    }

    // ==================== shallow snapshot decode + lazy trees ====================

    /**
     * The snapshot decode (the load / refresh loop, see
     * BaselineManager#collectSnapshotRows) is SHALLOW: it reads the persisted SCALARS
     * only, because the hash index, the mutation-fence settlement, the drop-tombstone
     * filter, the duplicate-key collapse and the id watermark need no parsed SQL - a
     * durable-mode load keeps the HASHES and never the rows, so rebuilding every row's
     * trees was pure load overhead. The row is MARKED instead, and its trees are rebuilt
     * when it enters the match cache (see the tests below).
     */
    @Test
    public void testSnapshotRowsAreDecodedShallowly() throws Exception {
        BaselinePlan decoded = decodeSnapshotRow(persistedRow(101L, "digest_a", 0xA1L,
                "select k from db.t1", "select k from db.t1 where k = 1",
                BaselineStatus.ENABLED));

        Assertions.assertTrue(decoded.isTreesPending(),
                "the snapshot decode marks the row: its transient trees are rebuilt lazily");
        Assertions.assertNull(decoded.getParameterizedBindPlan(),
                "the snapshot decode must not parse the bindSql");
        Assertions.assertNull(decoded.getParameterizedPlanPlan(),
                "the snapshot decode must not parse the planSql");
        // every scalar the load-time invariants read is present
        Assertions.assertEquals(101L, decoded.getId());
        Assertions.assertEquals("digest_a", decoded.getBindSqlDigest());
        Assertions.assertEquals(0xA1L, decoded.getBindSqlHash());
        Assertions.assertEquals(BaselineStatus.ENABLED, decoded.getStatus());
        Assertions.assertEquals("select k from db.t1", decoded.getBindSql());
        Assertions.assertEquals("select k from db.t1 where k = 1", decoded.getPlanSql());
        Assertions.assertEquals(1767225600000000L, decoded.getUpdateTime(),
                "the stored INSTANT is decoded at the column's microsecond precision"
                        + " for the fence / winner rules");
    }

    /**
     * A snapshot row that ENTERS a cached entry is deepened exactly there: the merged row
     * can serve the Level 3 match / the placeholder substitution, while the rows of hashes
     * that were never matched stay unparsed.
     */
    @Test
    public void testRowEnteringTheCacheIsDeepenedLazily() throws Exception {
        store.durableOverride = true;
        BaselinePlan seeded = row(101L, "digest_a", 0xA1L, BaselineStatus.ENABLED);
        // the load publishes the hash index; the durable mode keeps NO rows
        manager.applyRefreshedBaselines(Map.of(101L, seeded));
        Assertions.assertEquals(0, BaselineManagerTestAccess.cachedHashCount(manager),
                "precondition: the load kept the hash only");

        AtomicInteger reads = new AtomicInteger();
        store.byHashReader = hash -> {
            reads.incrementAndGet();
            return List.of(seeded);
        };
        Assertions.assertEquals(1, manager.findCandidateBaselines("digest_a", 0xA1L).size());
        Assertions.assertEquals(1, BaselineManagerTestAccess.cachedHashCount(manager));

        // the refresh hands the SAME hash a second row, decoded shallowly like the snapshot
        // loop does
        BaselinePlan shallow = decodeSnapshotRow(persistedRow(102L, "digest_b", 0xA1L,
                "select k from db.t2", "select k from db.t2 where k = 1",
                BaselineStatus.ENABLED));
        manager.applyRefreshedBaselines(Map.of(101L, seeded, 102L, shallow));

        Assertions.assertEquals(1, BaselineManagerTestAccess.cachedHashCount(manager),
                "the hash keeps its entry");
        Assertions.assertFalse(shallow.isTreesPending(),
                "the row entering the entry is deepened");
        Assertions.assertNotNull(shallow.getParameterizedBindPlan(),
                "a cached row must be able to serve the Level 3 match");
        Assertions.assertNotNull(shallow.getParameterizedPlanPlan(),
                "and the plan tree the placeholder substitution rewrites");
        Assertions.assertSame(seeded, manager.getBaseline(101L),
                "the unchanged row keeps its cached object");
        Assertions.assertEquals(1, reads.get(),
                "no by-hash re-read: the merge served the entry");
        Assertions.assertEquals(1, manager.findCandidateBaselines("digest_b", 0xA1L).size(),
                "the deepened row is a candidate now");
    }

    /**
     * A snapshot row whose trees cannot be rebuilt must never enter the cache: it cannot
     * serve a match (the substitution would run against a null tree), so it is skipped
     * exactly like the former eager snapshot parse skipped unparsable rows.
     */
    @Test
    public void testUnusableSnapshotRowNeverEntersTheCache() throws Exception {
        store.durableOverride = true;
        BaselinePlan seeded = row(101L, "digest_a", 0xA1L, BaselineStatus.ENABLED);
        // the load publishes the hash index; the durable mode keeps NO rows
        manager.applyRefreshedBaselines(Map.of(101L, seeded));
        store.byHashReader = hash -> List.of(seeded);
        Assertions.assertEquals(1, manager.findCandidateBaselines("digest_a", 0xA1L).size());

        BaselinePlan broken = decodeSnapshotRow(persistedRow(103L, "digest_bad", 0xA1L,
                "select k from", "select k from db.t3 where k = 1",
                BaselineStatus.ENABLED));
        manager.applyRefreshedBaselines(Map.of(101L, seeded, 103L, broken));

        Assertions.assertTrue(broken.isTreesPending(),
                "the trees of the unusable row stay unbuilt");
        Assertions.assertNull(broken.getParameterizedBindPlan());
        Assertions.assertEquals(1, BaselineManagerTestAccess.cachedHashCount(manager),
                "the hash entry survives the unusable row");
        Assertions.assertEquals(1, manager.findCandidateBaselines("digest_a", 0xA1L).size(),
                "the entry still serves the usable row");
        Assertions.assertTrue(manager.findCandidateBaselines("digest_bad", 0xA1L).isEmpty(),
                "the unusable row must never become a candidate");
    }

    /**
     * One spm_baselines row in the SNAPSHOT column order (see BaselineManager#SNAPSHOT_COLUMNS):
     * the TIMESTAMPTZ columns are read as epoch millis, the mode / provenance columns carry
     * the values a CREATE persists.
     */
    private static ResultRow persistedRow(long id, String digest, long hash, String bindSql,
            String planSql, BaselineStatus status) {
        return new ResultRow(List.of(
                String.valueOf(id),                            // id
                bindSql,                                       // bind_sql
                digest,                                        // bind_sql_digest
                String.valueOf(hash),                          // bind_sql_hash
                planSql,                                       // plan_sql
                "qid",                                         // query_id
                "1.0",                                         // cost
                "-1",                                          // query_time_ms
                "USER",                                        // source
                status.name(),                                 // status
                "1767225600000000",                               // create_time
                "1767225600000000",                               // update_time
                String.valueOf(SqlModeHelper.MODE_DEFAULT),    // sql_mode
                String.valueOf(SqlModeHelper.MODE_DEFAULT),    // plan_sql_mode
                "false",                                       // plan_frozen
                ""));                                           // schema_fingerprint
    }

    /** Decodes one persisted row through the production snapshot loop (shallow). */
    private static BaselinePlan decodeSnapshotRow(ResultRow persisted) throws Exception {
        Map<Long, List<BaselinePlan>> rowsById = BaselineManagerTestAccess.collectSnapshotRows(
                (pageStart, offset) -> pageStart == null ? List.of(persisted) : List.of(),
                1, new AtomicLong());
        return rowsById.values().iterator().next().get(0);
    }
}
