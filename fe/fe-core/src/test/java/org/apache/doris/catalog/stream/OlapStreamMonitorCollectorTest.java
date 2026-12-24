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

package org.apache.doris.catalog.stream;

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Reason;
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Result;
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Status;
import org.apache.doris.changelog.ChangelogMonitorSnapshot;
import org.apache.doris.changelog.ChangelogMonitorSnapshot.PartitionHealth;
import org.apache.doris.changelog.ChangelogMonitorSnapshot.StreamHealth;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.CloudTableStreamReadStateHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

class OlapStreamMonitorCollectorTest {
    @Test
    void collectsLocalStreamsInAscendingLockOrderAndHandlesLockTimeoutAndDisabledParity() throws Exception {
        long t1 = 285_000L;
        long nowMs = 300_000L;
        long refTso = TSOTimestamp.composePhysicalTimestamp(nowMs);
        long oldOffset = TSOTimestamp.composePhysicalTimestamp(100_000L); // 200s old -> expired under 60s TTL
        long recentWrite = TSOTimestamp.composePhysicalTimestamp(290_000L); // 10s ago

        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        TableStreamManager manager = Mockito.mock(TableStreamManager.class);
        TSOService tsoService = Mockito.mock(TSOService.class);
        OlapTable baseTable = Mockito.mock(OlapTable.class);
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        OlapTableStream missingBaseStream = Mockito.mock(OlapTableStream.class);
        OlapTableStream disabledStream = Mockito.mock(OlapTableStream.class);
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);
        Partition p3 = Mockito.mock(Partition.class);

        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(tsoService.getStatusSnapshot())
                .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso, nowMs, refTso));
        Set<Long> ids = new LinkedHashSet<>(List.of(100L, 101L, 102L));
        Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, ids));
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getFullName()).thenReturn("sales");
        Mockito.when(db.getTable(100L)).thenReturn(Optional.of(stream));
        Mockito.when(db.getTable(101L)).thenReturn(Optional.of(missingBaseStream));
        Mockito.when(db.getTable(102L)).thenReturn(Optional.of(disabledStream));

        // Base table ID (50) < stream ID (100): lock must be acquired baseTable -> stream.
        Mockito.when(baseTable.getId()).thenReturn(50L);
        Mockito.when(baseTable.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(baseTable.hasChangelog()).thenReturn(true);
        Mockito.when(baseTable.hasChangelogTtl()).thenReturn(true);
        Mockito.when(baseTable.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
        Mockito.when(baseTable.getPartitions()).thenReturn(List.of(p1, p2, p3));

        Mockito.when(stream.getId()).thenReturn(100L);
        Mockito.when(stream.getName()).thenReturn("orders_stream");
        Mockito.when(stream.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(stream.getBaseTableNullableQuiet()).thenReturn(baseTable);

        Mockito.when(missingBaseStream.getId()).thenReturn(101L);
        Mockito.when(missingBaseStream.getName()).thenReturn("orphan_stream");
        Mockito.when(missingBaseStream.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(missingBaseStream.getBaseTableNullableQuiet()).thenReturn(null);

        Mockito.when(disabledStream.getId()).thenReturn(102L);
        Mockito.when(disabledStream.getName()).thenReturn("disabled_stream");
        Mockito.when(disabledStream.isDisabled()).thenReturn(true);
        Mockito.when(disabledStream.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(disabledStream.getBaseTableNullableQuiet()).thenReturn(baseTable);

        // Round 1: p1 caught-up, p2 caught-up at oldOffset, p3 empty.
        Mockito.when(p1.getId()).thenReturn(10L);
        Mockito.when(p1.getName()).thenReturn("p1");
        Mockito.when(p1.hasData()).thenReturn(true);
        Mockito.when(p1.getTso()).thenReturn(oldOffset);
        Mockito.when(stream.getPartitionState(10L)).thenReturn(PartitionStreamState.initial().atOffset(oldOffset));

        Mockito.when(p2.getId()).thenReturn(20L);
        Mockito.when(p2.getName()).thenReturn("p2");
        Mockito.when(p2.hasData()).thenReturn(true);
        Mockito.when(p2.getTso()).thenReturn(oldOffset);
        Mockito.when(stream.getPartitionState(20L)).thenReturn(PartitionStreamState.initial().atOffset(oldOffset));

        Mockito.when(p3.getId()).thenReturn(30L);
        Mockito.when(p3.getName()).thenReturn("p3");
        Mockito.when(p3.hasData()).thenReturn(false);
        Mockito.when(p3.getTso()).thenReturn(-1L);
        Mockito.when(stream.getPartitionState(30L)).thenReturn(null);

        String previousCloudId = Config.cloud_unique_id;
        try {
            Config.cloud_unique_id = "";
            long refTso1 = TSOTimestamp.composePhysicalTimestamp(t1);
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso1, t1, refTso1));
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
            List<StreamHealth> round1 = OlapStreamMonitorCollector.collect(env, t1, tracker, Map.of(),
                    req -> Map.of());
            Assertions.assertEquals(3, round1.size());
            // Verify ascending lock order (baseTable 50 -> stream 100) and reverse unlock (stream -> baseTable).
            InOrder order = Mockito.inOrder(baseTable, stream);
            order.verify(baseTable).tryReadLock(OlapStreamMonitorCollector.LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            order.verify(stream).tryReadLock(OlapStreamMonitorCollector.LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            order.verify(stream).readUnlock();
            order.verify(baseTable).readUnlock();

            // Local disabled stream matches Cloud short-circuit parity (pendingAge=-1.0, STREAM_DISABLED).
            StreamHealth disabledHealth = round1.get(2);
            Assertions.assertTrue(disabledHealth.sampledSuccessfully());
            Assertions.assertEquals(-1.0, disabledHealth.pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(Reason.STREAM_DISABLED, disabledHealth.resumeResult().reason());

            // Round 2: writes arrive on p2 (expired offset) and p3 (no baseline); p1 remains caught-up old partition.
            // Caught-up at t1=285_000ms -> sampled at nowMs=300_000ms -> anchored at 285_000ms (age=15s).
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso, nowMs, refTso));
            Mockito.when(p2.getTso()).thenReturn(recentWrite);
            Mockito.when(p3.hasData()).thenReturn(true);
            Mockito.when(p3.getTso()).thenReturn(recentWrite);
            List<StreamHealth> round2 = OlapStreamMonitorCollector.collect(env, nowMs, tracker, Map.of(),
                    req -> Map.of());
            StreamHealth health = round2.get(0);
            Assertions.assertTrue(health.sampledSuccessfully());
            Assertions.assertEquals(15.0, health.pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(Status.CANNOT_RESUME, health.resumeResult().status());
            Assertions.assertEquals(Reason.TTL_EXPIRED, health.resumeResult().reason());
            Assertions.assertEquals(Status.RESUMABLE, health.partitions().get(10L).resumeResult().status());
            Assertions.assertEquals(Reason.TTL_EXPIRED, health.partitions().get(20L).resumeResult().reason());
            // p3 was observed empty with zero unpublished txns at t1=285s > cutoff=240s -> proven RESUMABLE.
            Assertions.assertEquals(Status.RESUMABLE, health.partitions().get(30L).resumeResult().status());

            // Missing base table reports BASE_TABLE_MISSING without calling WARN-logging getBaseTableNullable().
            StreamHealth orphan = round2.get(1);
            Assertions.assertEquals(Reason.BASE_TABLE_MISSING, orphan.resumeResult().reason());
            Mockito.verify(missingBaseStream, Mockito.never()).getBaseTableNullable();

            // Lock contention timeout preserves previous successful sample & timestamps, while clearing caughtUp.
            Map<Long, StreamHealth> prevById = Map.of(100L, health);
            Mockito.when(baseTable.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(false);
            List<StreamHealth> lockTimeout = OlapStreamMonitorCollector.collect(env, nowMs + 10_000L,
                    tracker, prevById, req -> Map.of());
            Assertions.assertEquals(nowMs, lockTimeout.get(0).sampleTimeMs());
            Assertions.assertTrue(lockTimeout.get(0).sampledSuccessfully());
            Assertions.assertFalse(lockTimeout.get(0).partitions().get(10L).caughtUp());
            Mockito.when(baseTable.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);

            // Mixed known (p2 anchored at 285_000ms) + unknown (p1 lagging after caughtUp cleared by timeout)
            // aggregates stream-level pendingAgeSeconds to -1.0.
            Mockito.when(p1.getTso()).thenReturn(recentWrite);
            List<StreamHealth> mixedUnknown = OlapStreamMonitorCollector.collect(env, nowMs + 20_000L,
                    tracker, prevById, req -> Map.of());
            Assertions.assertEquals(-1.0, mixedUnknown.get(0).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(-1.0, mixedUnknown.get(0).partitions().get(10L).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(15.0, mixedUnknown.get(0).partitions().get(20L).pendingAgeSeconds(), 1e-6);

            // Uninitialized TSO reports TSO_UNINITIALIZED on lagging partitions and does NOT latch wall-clock
            // caughtUpTimeMs for caught-up partitions.
            Mockito.when(p1.getTso()).thenReturn(oldOffset);
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(false, 0L, 0L, 0L));
            StreamPendingAgeTracker uninitTracker = new StreamPendingAgeTracker();
            List<StreamHealth> noTso = OlapStreamMonitorCollector.collect(env, nowMs,
                    uninitTracker, Map.of(), req -> Map.of());
            Assertions.assertEquals(Reason.TSO_UNINITIALIZED, noTso.get(0).resumeResult().reason());
            Assertions.assertFalse(noTso.get(0).partitions().get(10L).caughtUp());
            Assertions.assertEquals(0L, noTso.get(0).partitions().get(10L).caughtUpTimeMs());

            // Unpublished COMMITTED txn on baseTable suppresses new caughtUp anchoring on a fresh tracker,
            // while preserving an already-fresh prior caught-up anchor across a transient publish window.
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso, nowMs, refTso));
            GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
            Mockito.when(env.getGlobalTransactionMgr()).thenReturn(txnMgr);
            Mockito.when(db.getId()).thenReturn(1L);
            Mockito.when(txnMgr.hasCommittedTxnForTable(1L, 50L)).thenReturn(true);
            StreamPendingAgeTracker unpubTracker = new StreamPendingAgeTracker();
            List<StreamHealth> withUnpub = OlapStreamMonitorCollector.collect(env, nowMs,
                    unpubTracker, Map.of(), req -> Map.of());
            Assertions.assertEquals(0.0, withUnpub.get(0).partitions().get(10L).pendingAgeSeconds(), 1e-6);
            Assertions.assertFalse(withUnpub.get(0).partitions().get(10L).caughtUp());
            Assertions.assertEquals(0L, withUnpub.get(0).partitions().get(10L).caughtUpTimeMs());
            // When the unpublished txn + a newer write become visible, age reports unknown (-1.0) rather than
            // anchoring to the earlier caught-up observation time.
            Mockito.when(txnMgr.hasCommittedTxnForTable(1L, 50L)).thenReturn(false);
            Mockito.when(p1.getTso()).thenReturn(recentWrite);
            List<StreamHealth> afterUnpub = OlapStreamMonitorCollector.collect(env, nowMs + 10_000L,
                    unpubTracker, Map.of(), req -> Map.of());
            Assertions.assertEquals(-1.0, afterUnpub.get(0).partitions().get(10L).pendingAgeSeconds(), 1e-6);

            // When all partitions are lagging, hasCommittedTxnForTable() is skipped completely.
            Mockito.clearInvocations(txnMgr);
            OlapStreamMonitorCollector.collect(env, nowMs + 15_000L, unpubTracker, Map.of(), req -> Map.of());
            Mockito.verify(txnMgr, Mockito.never()).hasCommittedTxnForTable(Mockito.anyLong(), Mockito.anyLong());

            // Existing fresh caught-up anchor at t1 survives a transient unpublished-txn round without wiping it.
            Mockito.when(p1.getTso()).thenReturn(oldOffset);
            StreamPendingAgeTracker holdTracker = new StreamPendingAgeTracker();
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso1, t1, refTso1));
            Mockito.when(txnMgr.hasCommittedTxnForTable(1L, 50L)).thenReturn(false);
            OlapStreamMonitorCollector.collect(env, t1, holdTracker, Map.of(), req -> Map.of());
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso, nowMs, refTso));
            Mockito.when(txnMgr.hasCommittedTxnForTable(1L, 50L)).thenReturn(true);
            List<StreamHealth> transientUnpub = OlapStreamMonitorCollector.collect(env, nowMs,
                    holdTracker, Map.of(), req -> Map.of());
            Assertions.assertFalse(transientUnpub.get(0).partitions().get(10L).caughtUp());
            Mockito.when(txnMgr.hasCommittedTxnForTable(1L, 50L)).thenReturn(false);
            Mockito.when(p1.getTso()).thenReturn(recentWrite);
            List<StreamHealth> afterTransientUnpub = OlapStreamMonitorCollector.collect(env, nowMs,
                    holdTracker, Map.of(), req -> Map.of());
            Assertions.assertEquals(15.0, afterTransientUnpub.get(0).partitions().get(10L).pendingAgeSeconds(), 1e-6);
        } finally {
            Config.cloud_unique_id = previousCloudId;
        }
    }

    @Test
    void refreshesReferenceTsoForDelayedLocalStreamsInsteadOfUsingStaleRoundStartTso() {
        long tStart = 100_000L;
        long tDelayed = 160_000L;
        long tsoStart = TSOTimestamp.composePhysicalTimestamp(tStart);
        long tsoDelayed = TSOTimestamp.composePhysicalTimestamp(tDelayed);
        // Consumed offset at 50s, write at 80s, TTL 60s -> resumable at 100s (cutoff=40s), expired at 160s (cutoff=100s).
        long offset50s = TSOTimestamp.composePhysicalTimestamp(50_000L);
        long write80s = TSOTimestamp.composePhysicalTimestamp(80_000L);

        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        TableStreamManager manager = Mockito.mock(TableStreamManager.class);
        TSOService tsoService = Mockito.mock(TSOService.class);
        OlapTable base1 = Mockito.mock(OlapTable.class);
        OlapTable base2 = Mockito.mock(OlapTable.class);
        OlapTableStream s1 = Mockito.mock(OlapTableStream.class);
        OlapTableStream s2 = Mockito.mock(OlapTableStream.class);
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);

        AtomicLong curMs = new AtomicLong(tStart);
        AtomicLong curTso = new AtomicLong(tsoStart);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(tsoService.getStatusSnapshot()).thenAnswer(inv -> {
            long tso = curTso.get();
            long ms = curMs.get();
            return new TSOService.TSOStatusSnapshot(true, tso, ms, tso);
        });
        Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(101L, 102L))));
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getFullName()).thenReturn("sales");
        Mockito.when(db.getTable(101L)).thenReturn(Optional.of(s1));
        Mockito.when(db.getTable(102L)).thenReturn(Optional.of(s2));

        for (OlapTable b : List.of(base1, base2)) {
            Mockito.when(b.hasChangelog()).thenReturn(true);
            Mockito.when(b.hasChangelogTtl()).thenReturn(true);
            Mockito.when(b.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
        }
        Mockito.when(base1.getId()).thenReturn(51L);
        Mockito.when(base1.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(base1.getPartitions()).thenReturn(List.of(p1));
        Mockito.when(base2.getId()).thenReturn(52L);
        Mockito.when(base2.tryReadLock(Mockito.anyLong(), Mockito.any())).thenAnswer(inv -> {
            // Simulate 60s of prior lock waits advancing wall/monotonic clock and TSO before s2 is evaluated.
            curMs.set(tDelayed);
            curTso.set(tsoDelayed);
            return true;
        });
        Mockito.when(base2.getPartitions()).thenReturn(List.of(p2));

        Mockito.when(s1.getId()).thenReturn(101L);
        Mockito.when(s1.getName()).thenReturn("s_early");
        Mockito.when(s1.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(s1.getBaseTableNullableQuiet()).thenReturn(base1);
        Mockito.when(s1.getPartitionState(10L)).thenReturn(PartitionStreamState.initial().atOffset(offset50s));

        Mockito.when(s2.getId()).thenReturn(102L);
        Mockito.when(s2.getName()).thenReturn("s_delayed");
        Mockito.when(s2.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(s2.getBaseTableNullableQuiet()).thenReturn(base2);
        Mockito.when(s2.getPartitionState(20L)).thenReturn(PartitionStreamState.initial().atOffset(offset50s));

        Mockito.when(p1.getId()).thenReturn(10L);
        Mockito.when(p1.getName()).thenReturn("p1");
        Mockito.when(p1.hasData()).thenReturn(true);
        Mockito.when(p1.getTso()).thenReturn(write80s);

        Mockito.when(p2.getId()).thenReturn(20L);
        Mockito.when(p2.getName()).thenReturn("p2");
        Mockito.when(p2.hasData()).thenReturn(true);
        Mockito.when(p2.getTso()).thenReturn(write80s);

        String previousCloudId = Config.cloud_unique_id;
        try {
            Config.cloud_unique_id = "";
            List<StreamHealth> res = OlapStreamMonitorCollector.collect(env, curMs::get,
                    () -> TimeUnit.MILLISECONDS.toNanos(curMs.get()),
                    new StreamPendingAgeTracker(), Map.of(), req -> Map.of());
            Assertions.assertEquals(2, res.size());
            // s_early was evaluated at 100s (resumable), stamped 100s -> already expired at 160s under 45s window.
            Assertions.assertEquals(Status.RESUMABLE, res.get(0).resumeResult().status());
            Assertions.assertEquals(tStart, res.get(0).sampleTimeMs());
            Assertions.assertFalse(res.get(0).isFreshAt(
                    TimeUnit.MILLISECONDS.toNanos(tDelayed), TimeUnit.SECONDS.toNanos(45)));
            // s_delayed was evaluated at 160s with refreshed TSO (cutoff=100s > offset=50s) -> TTL_EXPIRED.
            Assertions.assertEquals(Status.CANNOT_RESUME, res.get(1).resumeResult().status());
            Assertions.assertEquals(Reason.TTL_EXPIRED, res.get(1).resumeResult().reason());
            Assertions.assertEquals(tDelayed, res.get(1).sampleTimeMs());
        } finally {
            Config.cloud_unique_id = previousCloudId;
        }
    }

    private static void stubLiveCommittedTsos(TSOService tsoService, LongSupplier tsoSupplier) {
        Mockito.doAnswer(inv -> {
            @SuppressWarnings("unchecked")
            Collection<Pair<Long, Long>> pairs = inv.getArgument(0);
            long tso = tsoSupplier.getAsLong();
            Map<Pair<Long, Long>, Long> map = new HashMap<>();
            for (Pair<Long, Long> pair : pairs) {
                map.put(pair, tso);
            }
            return map;
        }).when(tsoService).getLiveCommittedTsos(Mockito.any());
    }

    @Test
    void handlesCloudChunkingWideStreamsRateLimitOutagesAndFallbackBudget() {
        long t1 = 100_000L;
        long t2 = 120_000L;
        long writeTso = TSOTimestamp.composePhysicalTimestamp(95_000L);
        long preTso1 = TSOTimestamp.composePhysicalTimestamp(t1);
        long postTso1 = TSOTimestamp.composePhysicalTimestamp(t1 + 2_000L);
        long refTso2 = TSOTimestamp.composePhysicalTimestamp(t2);

        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        TableStreamManager manager = Mockito.mock(TableStreamManager.class);
        TSOService tsoService = Mockito.mock(TSOService.class);
        OlapTable baseTable = Mockito.mock(OlapTable.class);
        OlapTableStream s1 = Mockito.mock(OlapTableStream.class);
        OlapTableStream s2 = Mockito.mock(OlapTableStream.class);
        OlapTableStream sDisabled = Mockito.mock(OlapTableStream.class);
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);

        AtomicLong r1Tso = new AtomicLong(preTso1);
        AtomicLong r1Ms = new AtomicLong(t1);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(tsoService.getStatusSnapshot()).thenAnswer(inv ->
                new TSOService.TSOStatusSnapshot(true, r1Tso.get(), r1Ms.get(), r1Tso.get()));
        stubLiveCommittedTsos(tsoService, r1Tso::get);
        Set<Long> streamIds = new LinkedHashSet<>(List.of(101L, 102L, 103L));
        Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, streamIds));
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getFullName()).thenReturn("sales");
        Mockito.when(db.getTable(101L)).thenReturn(Optional.of(s1));
        Mockito.when(db.getTable(102L)).thenReturn(Optional.of(s2));
        Mockito.when(db.getTable(103L)).thenReturn(Optional.of(sDisabled));

        TableStreamBaseTableInfo baseInfo = Mockito.mock(TableStreamBaseTableInfo.class);
        Mockito.when(baseInfo.getDbId()).thenReturn(1L);
        Mockito.when(baseInfo.getTableId()).thenReturn(50L);

        for (OlapTableStream s : List.of(s1, s2, sDisabled)) {
            Mockito.when(s.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
            Mockito.when(s.getBaseTableNullableQuiet()).thenReturn(baseTable);
            Mockito.when(s.getBaseTableInfo()).thenReturn(baseInfo);
        }
        Mockito.when(s1.getId()).thenReturn(101L);
        Mockito.when(s1.getName()).thenReturn("s_ok");
        Mockito.when(s2.getId()).thenReturn(102L);
        Mockito.when(s2.getName()).thenReturn("s_bad");
        Mockito.when(sDisabled.getId()).thenReturn(103L);
        Mockito.when(sDisabled.getName()).thenReturn("s_disabled");
        Mockito.when(sDisabled.isDisabled()).thenReturn(true);

        Mockito.when(baseTable.getId()).thenReturn(50L);
        Mockito.when(baseTable.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(baseTable.hasChangelog()).thenReturn(true);
        Mockito.when(baseTable.hasChangelogTtl()).thenReturn(false);
        Mockito.when(baseTable.getPartitions()).thenReturn(List.of(p1));
        Mockito.when(p1.getId()).thenReturn(10L);
        Mockito.when(p1.getName()).thenReturn("p1");
        Mockito.when(p2.getId()).thenReturn(20L);
        Mockito.when(p2.getName()).thenReturn("p2");

        String previousCloudId = Config.cloud_unique_id;
        int previousBatchSize = Config.cloud_table_stream_create_partition_batch_size;
        try {
            Config.cloud_unique_id = "cloud_ut";
            Config.cloud_table_stream_create_partition_batch_size = 1000;
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();

            // Round 1: disabled stream (103) is short-circuited; pre-RPC TSO bounds freshness & caughtUpTimeMs
            // while post-RPC TSO (advanced during RPC) evaluates lagging pending age.
            AtomicInteger rpcCount = new AtomicInteger();
            AtomicLong wallClock = new AtomicLong(t1);
            AtomicLong nanoClock = new AtomicLong(TimeUnit.MILLISECONDS.toNanos(t1));
            List<StreamHealth> round1 = OlapStreamMonitorCollector.collect(env, wallClock::get, nanoClock::get,
                    tracker, Map.of(), req -> {
                        rpcCount.incrementAndGet();
                        Assertions.assertEquals(2, req.size());
                        wallClock.set(t1 + 2_000L);
                        nanoClock.set(TimeUnit.MILLISECONDS.toNanos(t1 + 2_000L));
                        r1Ms.set(t1 + 2_000L);
                        r1Tso.set(postTso1);
                        Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> resp =
                                new HashMap<>();
                        for (Cloud.TableStreamIdentityPB id : req.keySet()) {
                            Cloud.TableStreamPartitionReadStatePB.Builder pb =
                                    Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                            .setPartitionId(10L)
                                            .setEndTso(writeTso)
                                            .setVisibleVersion(2);
                            if (id.getStreamId() == 101L) {
                                pb.setOffsetState(Cloud.TableStreamOffsetStatePB
                                        .TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING).setOffsetTso(writeTso);
                            } else {
                                pb.setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                        .setOffsetTso(writeTso);
                            }
                            resp.put(id, Map.of(10L, pb.build()));
                        }
                        return resp;
                    });
            Assertions.assertEquals(1, rpcCount.get());
            Map<Long, StreamHealth> prevMap = new HashMap<>();
            round1.forEach(h -> prevMap.put(h.streamId(), h));
            Assertions.assertEquals(Reason.STREAM_DISABLED, prevMap.get(103L).resumeResult().reason());
            // Pre-RPC timestamp/TSO (t1=100s) bounds freshness & caughtUpTimeMs while post-RPC TSO (102s) evaluates lag.
            Assertions.assertEquals(t1, prevMap.get(101L).sampleTimeMs());
            Assertions.assertEquals(7.0, prevMap.get(101L).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(0.0, prevMap.get(102L).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(t1, prevMap.get(102L).partitions().get(10L).caughtUpTimeMs());

            // Round 2: logic batch failure retries individually; incomplete PB for 102 retains previous sampleTimeMs.
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso2, t2, refTso2));
            stubLiveCommittedTsos(tsoService, () -> refTso2);
            List<StreamHealth> round2 = OlapStreamMonitorCollector.collect(env, t2, tracker, prevMap, req -> {
                if (req.size() > 1) {
                    throw new UserException("batch logic error");
                }
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                if (id.getStreamId() == 102L) {
                    return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                            .setPartitionId(10L)
                            .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                            .setEndTso(writeTso)
                            .setVisibleVersion(2)
                            .build()));
                }
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(writeTso)
                        .setEndTso(writeTso)
                        .setVisibleVersion(2)
                        .build()));
            });
            Map<Long, StreamHealth> r2Map = new HashMap<>();
            round2.forEach(h -> r2Map.put(h.streamId(), h));
            Assertions.assertEquals(t2, r2Map.get(101L).sampleTimeMs());
            Assertions.assertEquals(t1, r2Map.get(102L).sampleTimeMs());

            // Round 3a: server-side MAX_QPS_LIMIT stops fallback AND stops remaining chunks (only 1 RPC total).
            Config.cloud_table_stream_create_partition_batch_size = 1;
            AtomicInteger rateLimitRpcs = new AtomicInteger();
            OlapStreamMonitorCollector.collect(env, t2, new StreamPendingAgeTracker(), Map.of(), req -> {
                rateLimitRpcs.incrementAndGet();
                throw new CloudTableStreamReadStateHelper.MetaServiceStatusException(
                        Cloud.MetaServiceCode.MAX_QPS_LIMIT, "rate limited");
            });
            Assertions.assertEquals(1, rateLimitRpcs.get());

            // Round 3b: FDB KV_TXN_TOO_OLD and RpcException both suppress per-stream fallback (1 RPC total).
            Config.cloud_table_stream_create_partition_batch_size = 1000;
            AtomicInteger fdbRpcs = new AtomicInteger();
            OlapStreamMonitorCollector.collect(env, t2, new StreamPendingAgeTracker(), Map.of(), req -> {
                fdbRpcs.incrementAndGet();
                throw new CloudTableStreamReadStateHelper.MetaServiceStatusException(
                        Cloud.MetaServiceCode.KV_TXN_TOO_OLD, "txn too old");
            });
            Assertions.assertEquals(1, fdbRpcs.get());

            AtomicInteger transportRpcs = new AtomicInteger();
            OlapStreamMonitorCollector.collect(env, t2, new StreamPendingAgeTracker(), Map.of(), req -> {
                transportRpcs.incrementAndGet();
                throw new UserException("rpc timeout", new RpcException("127.0.0.1", "DEADLINE_EXCEEDED"));
            });
            Assertions.assertEquals(1, transportRpcs.get());

            // Round 3c: Multi-chunk fallback budget cutoff stops remaining chunks when exhausted on a chunk's
            // last stream (batch_size=2 across 3 streams -> chunk1=[s1, s2], chunk2=[s4]).
            OlapTableStream s4 = Mockito.mock(OlapTableStream.class);
            Mockito.when(s4.getId()).thenReturn(104L);
            Mockito.when(s4.getName()).thenReturn("s_chunk2");
            Mockito.when(s4.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
            Mockito.when(s4.getBaseTableNullableQuiet()).thenReturn(baseTable);
            Mockito.when(s4.getBaseTableInfo()).thenReturn(baseInfo);
            Mockito.when(db.getTable(104L)).thenReturn(Optional.of(s4));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(101L, 102L, 104L))));
            Config.cloud_table_stream_create_partition_batch_size = 2;
            AtomicInteger budgetRpcs = new AtomicInteger();
            AtomicLong budgetNano = new AtomicLong(1_000_000L);
            OlapStreamMonitorCollector.collect(env, () -> t2, budgetNano::get, new StreamPendingAgeTracker(), Map.of(),
                    req -> {
                        int call = budgetRpcs.incrementAndGet();
                        if (call == 1) {
                            throw new UserException("chunk 1 batch logic error");
                        }
                        if (call == 2) {
                            // First singleton finishes fast (1s < 10s).
                            budgetNano.addAndGet(TimeUnit.SECONDS.toNanos(1));
                            throw new UserException("s1 logic error");
                        }
                        // Last singleton of chunk 1 pushes total fallback elapsed over 10s -> chunk 2 must be skipped.
                        budgetNano.addAndGet(TimeUnit.SECONDS.toNanos(15));
                        throw new UserException("s2 logic error");
                    });
            Assertions.assertEquals(3, budgetRpcs.get());

            // Round 3d: Cloud chunks advancing TSO during a slow round evaluate chunk 2 with post-RPC TSO.
            Mockito.when(baseTable.hasChangelogTtl()).thenReturn(true);
            Mockito.when(baseTable.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(101L, 102L))));
            Config.cloud_table_stream_create_partition_batch_size = 1;
            long cloudT1 = 100_000L;
            long cloudT2 = 160_000L;
            long offset50s = TSOTimestamp.composePhysicalTimestamp(50_000L);
            long write80s = TSOTimestamp.composePhysicalTimestamp(80_000L);
            AtomicLong cloudMs = new AtomicLong(cloudT1);
            AtomicLong cloudTso = new AtomicLong(TSOTimestamp.composePhysicalTimestamp(cloudT1));
            Mockito.when(tsoService.getStatusSnapshot()).thenAnswer(inv -> {
                long tso = cloudTso.get();
                long ms = cloudMs.get();
                return new TSOService.TSOStatusSnapshot(true, tso, ms, tso);
            });
            stubLiveCommittedTsos(tsoService, cloudTso::get);
            AtomicInteger chunkIdx = new AtomicInteger();
            List<StreamHealth> delayedCloud = OlapStreamMonitorCollector.collect(env, cloudMs::get,
                    () -> TimeUnit.MILLISECONDS.toNanos(cloudMs.get()),
                    new StreamPendingAgeTracker(), Map.of(), req -> {
                        int idx = chunkIdx.incrementAndGet();
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> resp =
                                Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                        .setPartitionId(10L)
                                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                        .setOffsetTso(offset50s)
                                        .setEndTso(write80s)
                                        .setVisibleVersion(2)
                                        .build()));
                        if (idx == 1) {
                            // Advance clock/TSO after chunk 1 completes and before chunk 2 starts.
                            cloudMs.set(cloudT2);
                            cloudTso.set(TSOTimestamp.composePhysicalTimestamp(cloudT2));
                        }
                        return resp;
                    });
            // Chunk 1 has pre-RPC freshness cloudT1 (expired by cloudT2) while post-RPC cutoff at cloudT2 (100s > 50s)
            // already detects TTL_EXPIRED; chunk 2 runs at cloudT2 and gets sampleTimeMs=cloudT2 + TTL_EXPIRED.
            Assertions.assertEquals(cloudT1, delayedCloud.get(0).sampleTimeMs());
            Assertions.assertEquals(Status.CANNOT_RESUME, delayedCloud.get(0).resumeResult().status());
            Assertions.assertEquals(Reason.TTL_EXPIRED, delayedCloud.get(0).resumeResult().reason());
            Assertions.assertEquals(Status.CANNOT_RESUME, delayedCloud.get(1).resumeResult().status());
            Assertions.assertEquals(Reason.TTL_EXPIRED, delayedCloud.get(1).resumeResult().reason());
            Assertions.assertEquals(cloudT2, delayedCloud.get(1).sampleTimeMs());

            // Round 4: Wide single stream exceeding batch size (2 partitions, batch size=1) preserves per-slice
            // TSO cutoffs & caughtUpTimeMs while using earliest slice sampleTimeNanos, and failing slice 1 or
            // slice 2 discards partial state and skips remaining slices.
            Mockito.when(baseTable.getPartitions()).thenReturn(List.of(p1, p2));
            Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, Set.of(101L)));
            Config.cloud_table_stream_create_partition_batch_size = 1;
            long slice1Ms = 100_000L;
            long sliceMidMs = 110_000L;
            long slice2Ms = 120_000L;
            long offset55s = TSOTimestamp.composePhysicalTimestamp(55_000L);
            long slice1Tso = TSOTimestamp.composePhysicalTimestamp(slice1Ms);
            long sliceMidTso = TSOTimestamp.composePhysicalTimestamp(sliceMidMs);
            long slice2Tso = TSOTimestamp.composePhysicalTimestamp(slice2Ms);
            AtomicLong wideMs = new AtomicLong(slice1Ms);
            AtomicLong wideTso = new AtomicLong(slice1Tso);
            Mockito.when(tsoService.getStatusSnapshot()).thenAnswer(inv -> {
                long tso = wideTso.get();
                long ms = wideMs.get();
                return new TSOService.TSOStatusSnapshot(true, tso, ms, tso);
            });
            stubLiveCommittedTsos(tsoService, wideTso::get);
            AtomicInteger wideRpcs = new AtomicInteger();
            List<StreamHealth> wideRes = OlapStreamMonitorCollector.collect(env, wideMs::get,
                    () -> TimeUnit.MILLISECONDS.toNanos(wideMs.get()),
                    new StreamPendingAgeTracker(), Map.of(), req -> {
                        int slice = wideRpcs.incrementAndGet();
                        Assertions.assertEquals(1, req.size());
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        Set<Long> partIds = req.get(id);
                        Assertions.assertEquals(1, partIds.size());
                        long pid = partIds.iterator().next();
                        if (slice == 1) {
                            // Slice 1 (p1): pre=100s, advances to 110s inside RPC -> post cutoff=50s < offset=55s
                            // (RESUMABLE), whereas Slice 2's post cutoff=60s > 55s would falsely expire p1.
                            wideMs.set(sliceMidMs);
                            wideTso.set(sliceMidTso);
                            return Map.of(id, Map.of(pid, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                    .setPartitionId(pid)
                                    .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                    .setOffsetTso(offset55s)
                                    .setEndTso(write80s)
                                    .setVisibleVersion(2)
                                    .build()));
                        }
                        // Slice 2 (p2): starts with pre=110s (> Slice 1's 100s) and advances to 120s inside RPC.
                        wideMs.set(slice2Ms);
                        wideTso.set(slice2Tso);
                        return Map.of(id, Map.of(pid, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                .setPartitionId(pid)
                                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                .setOffsetTso(write80s)
                                .setEndTso(write80s)
                                .setVisibleVersion(2)
                                .build()));
                    });
            Assertions.assertEquals(2, wideRpcs.get());
            Assertions.assertEquals(1, wideRes.size());
            Assertions.assertTrue(wideRes.get(0).sampledSuccessfully());
            Assertions.assertEquals(2, wideRes.get(0).partitions().size());
            // Stream freshness picks earliest slice (100s, not Slice 2's 110s); Slice 1 p1 stays RESUMABLE
            // (cutoff 50s < offset 55s); Slice 2 p2 caughtUpTimeMs uses its own pre-RPC TSO (110s, not 100s or 120s).
            Assertions.assertEquals(slice1Ms, wideRes.get(0).sampleTimeMs());
            Assertions.assertEquals(Status.RESUMABLE, wideRes.get(0).partitions().get(10L).resumeResult().status());
            Assertions.assertEquals(sliceMidMs, wideRes.get(0).partitions().get(20L).caughtUpTimeMs());

            // Round 5: In-flight Cloud commit registered in TSOTransactionTracker at t=100s bounds preRefTso
            // to pendingTso - 1 (99_999ms) even when currentTso is 120s, so subsequent writes at 100s & 125s
            // checked at 162s (TTL=60s, cutoff=102s) never understate pending age or falsely report RESUMABLE.
            Mockito.when(baseTable.getPartitions()).thenReturn(List.of(p1));
            Mockito.when(baseTable.hasChangelogTtl()).thenReturn(true);
            Mockito.when(baseTable.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
            Config.cloud_table_stream_create_partition_batch_size = 1000;
            long pendingTso100s = TSOTimestamp.composePhysicalTimestamp(100_000L);
            long currentTso120s = TSOTimestamp.composePhysicalTimestamp(120_000L);
            long writeTso125s = TSOTimestamp.composePhysicalTimestamp(125_000L);
            long currentTso162s = TSOTimestamp.composePhysicalTimestamp(162_000L);
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, currentTso120s, 120_000L, currentTso120s));
            stubLiveCommittedTsos(tsoService, () -> pendingTso100s - 1L);
            StreamPendingAgeTracker cloudPendingTracker = new StreamPendingAgeTracker();
            List<StreamHealth> cloudInFlightCaughtUp = OlapStreamMonitorCollector.collect(env, 120_000L,
                    cloudPendingTracker, Map.of(), req -> {
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                .setPartitionId(10L)
                                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                                .setEndTso(-1L)
                                .setVisibleVersion(1)
                                .build()));
                    });
            Assertions.assertEquals(99_999L,
                    cloudInFlightCaughtUp.get(0).partitions().get(10L).caughtUpTimeMs());

            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, currentTso162s, 162_000L, currentTso162s));
            stubLiveCommittedTsos(tsoService, () -> currentTso162s);
            List<StreamHealth> cloudAfterInFlightCommit = OlapStreamMonitorCollector.collect(env, 162_000L,
                    cloudPendingTracker, Map.of(), req -> {
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                .setPartitionId(10L)
                                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                                .setEndTso(writeTso125s)
                                .setVisibleVersion(3)
                                .build()));
                    });
            PartitionHealth cloudP1 = cloudAfterInFlightCommit.get(0).partitions().get(10L);
            Assertions.assertEquals(62.001, cloudP1.pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(Result.unknown(Reason.NO_BASELINE_OFFSET), cloudP1.resumeResult());

            // Failing on slice 1 skips slice 2 (only 1 RPC).
            Mockito.when(baseTable.getPartitions()).thenReturn(List.of(p1, p2));
            Mockito.when(baseTable.hasChangelogTtl()).thenReturn(false);
            Config.cloud_table_stream_create_partition_batch_size = 1;
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso2, t2, refTso2));
            stubLiveCommittedTsos(tsoService, () -> refTso2);
            AtomicInteger wideFail1Rpcs = new AtomicInteger();
            List<StreamHealth> wideFail1Res = OlapStreamMonitorCollector.collect(env, t2,
                    new StreamPendingAgeTracker(), Map.of(), req -> {
                        wideFail1Rpcs.incrementAndGet();
                        throw new UserException("partition missing during recycle");
                    });
            Assertions.assertEquals(1, wideFail1Rpcs.get());
            Assertions.assertFalse(wideFail1Res.get(0).sampledSuccessfully());

            // Failing on slice 2 discards slice 1's partial state and retains previous health cleanly.
            AtomicInteger wideFail2Rpcs = new AtomicInteger();
            List<StreamHealth> wideFail2Res = OlapStreamMonitorCollector.collect(env, t2 + 5_000L,
                    new StreamPendingAgeTracker(), Map.of(101L, wideRes.get(0)), req -> {
                        int call = wideFail2Rpcs.incrementAndGet();
                        if (call == 1) {
                            Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                            long pid = req.get(id).iterator().next();
                            return Map.of(id, Map.of(pid, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                    .setPartitionId(pid)
                                    .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                    .setOffsetTso(writeTso)
                                    .setEndTso(writeTso)
                                    .setVisibleVersion(2)
                                    .build()));
                        }
                        throw new UserException("slice 2 error");
                    });
            Assertions.assertEquals(2, wideFail2Rpcs.get());
            Assertions.assertEquals(slice1Ms, wideFail2Res.get(0).sampleTimeMs());
            Assertions.assertFalse(wideFail2Res.get(0).partitions().get(20L).caughtUp());
        } finally {
            Config.cloud_unique_id = previousCloudId;
            Config.cloud_table_stream_create_partition_batch_size = previousBatchSize;
        }
    }

    @Test
    void evaluatesLivePartitionWithAnchoredCaughtUpExpiredMismatchedAndNullSnapshots() {
        long nowMs = 300_000L;
        long nowNanos = TimeUnit.MILLISECONDS.toNanos(nowMs);
        long expireNanos = TimeUnit.SECONDS.toNanos(45);
        long refTso = TSOTimestamp.composePhysicalTimestamp(nowMs);
        long cutoffTso = TSOTimestamp.calculateCutoff(refTso, 60L); // 240_000ms
        long offset = TSOTimestamp.composePhysicalTimestamp(250_000L);
        long endTso = TSOTimestamp.composePhysicalTimestamp(299_000L);

        // Matching lagging anchor reuses older tracked anchor (260_000ms -> 40s age).
        PartitionHealth cachedLag = new PartitionHealth(10L, "p1", offset, false, 0L, 30.0,
                260_000L, 265_000L, Result.resumable());
        // Matching fresh caught-up snapshot at 285_000ms -> writes at 286s & 299s report 15s (not 1s from endTso).
        PartitionHealth cachedCaughtUp = new PartitionHealth(11L, "p2", offset, true, 285_000L, 0.0,
                0L, 0L, Result.resumable());
        StreamHealth freshStream = new StreamHealth("db", "s", 100L, true, 285_000L,
                TimeUnit.MILLISECONDS.toNanos(285_000L), 30.0, Result.resumable(),
                Map.of(10L, cachedLag, 11L, cachedCaughtUp));
        ChangelogMonitorSnapshot freshSnapshot = new ChangelogMonitorSnapshot(285_000L, List.of(),
                List.of(freshStream));

        OlapStreamMonitorCollector.LivePartitionDiagnostics matched = OlapStreamMonitorCollector.evaluateLivePartition(
                100L, 10L, Result.resumable(), true, cutoffTso, true, offset, null, endTso, 0L,
                nowMs, nowNanos, expireNanos, freshSnapshot);
        Assertions.assertEquals(40.0, matched.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(Status.RESUMABLE, matched.resumeResult().status());

        OlapStreamMonitorCollector.LivePartitionDiagnostics fromCaughtUp =
                OlapStreamMonitorCollector.evaluateLivePartition(100L, 11L, Result.resumable(), true,
                        cutoffTso, true, offset, null, endTso, 0L, nowMs, nowNanos, expireNanos, freshSnapshot);
        Assertions.assertEquals(15.0, fromCaughtUp.pendingAgeSeconds(), 1e-6);

        // Expired snapshot: caught-up observation must NOT be used (reports -1.0), whereas an already-anchored
        // lagging partition with unchanged baseline still retains its valid oldestPendingTimeMs (40.0s).
        StreamHealth staleStream = new StreamHealth("db", "s", 100L, true, 200_000L,
                TimeUnit.MILLISECONDS.toNanos(200_000L), 30.0, Result.resumable(),
                Map.of(10L, cachedLag, 11L, cachedCaughtUp));
        ChangelogMonitorSnapshot staleSnapshot = new ChangelogMonitorSnapshot(200_000L, List.of(),
                List.of(staleStream));
        OlapStreamMonitorCollector.LivePartitionDiagnostics staleCaughtUp =
                OlapStreamMonitorCollector.evaluateLivePartition(100L, 11L, Result.resumable(), true,
                        cutoffTso, true, offset, null, endTso, 0L, nowMs, nowNanos, expireNanos, staleSnapshot);
        Assertions.assertEquals(-1.0, staleCaughtUp.pendingAgeSeconds(), 1e-6);
        OlapStreamMonitorCollector.LivePartitionDiagnostics staleLagStillValid =
                OlapStreamMonitorCollector.evaluateLivePartition(100L, 10L, Result.resumable(), true,
                        cutoffTso, true, offset, null, endTso, 0L, nowMs, nowNanos, expireNanos, staleSnapshot);
        Assertions.assertEquals(40.0, staleLagStillValid.pendingAgeSeconds(), 1e-6);

        // Mismatched baseline (partial offset advance) or null snapshot on cold lag reports unknown (-1.0).
        long newerOffset = TSOTimestamp.composePhysicalTimestamp(270_000L);
        OlapStreamMonitorCollector.LivePartitionDiagnostics mismatched =
                OlapStreamMonitorCollector.evaluateLivePartition(100L, 10L, Result.resumable(), true,
                        cutoffTso, true, newerOffset, null, endTso, 0L, nowMs, nowNanos, expireNanos, freshSnapshot);
        Assertions.assertEquals(-1.0, mismatched.pendingAgeSeconds(), 1e-6);

        OlapStreamMonitorCollector.LivePartitionDiagnostics noSnapshot =
                OlapStreamMonitorCollector.evaluateLivePartition(100L, 10L, Result.resumable(), true,
                        cutoffTso, true, null, null, endTso, 0L, nowMs, nowNanos, expireNanos, null);
        Assertions.assertEquals(-1.0, noSnapshot.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(Reason.NO_BASELINE_OFFSET, noSnapshot.resumeResult().reason());
    }

    @Test
    void rotatesCloudStartPositionAfterRateLimitingAndStopsOnCancellation() {
        String previousCloudId = Config.cloud_unique_id;
        int previousBatchSize = Config.cloud_table_stream_create_partition_batch_size;
        try {
            Config.cloud_unique_id = "cloud_cluster_1";
            Config.cloud_table_stream_create_partition_batch_size = 1;

            Env env = Mockito.mock(Env.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            TableStreamManager manager = Mockito.mock(TableStreamManager.class);
            TSOService tsoService = Mockito.mock(TSOService.class);
            Database db = Mockito.mock(Database.class);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getTableStreamManager()).thenReturn(manager);
            Mockito.when(env.getTSOService()).thenReturn(tsoService);
            Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
            Mockito.when(db.getId()).thenReturn(1L);
            Mockito.when(db.getFullName()).thenReturn("test_db");

            long nowMs = 200_000L;
            long refTso = TSOTimestamp.composePhysicalTimestamp(nowMs);
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso, nowMs, refTso));
            stubLiveCommittedTsos(tsoService, () -> refTso);

            OlapTable base = Mockito.mock(OlapTable.class);
            Mockito.when(base.getId()).thenReturn(50L);
            Mockito.when(base.hasChangelog()).thenReturn(true);
            Mockito.when(base.hasChangelogTtl()).thenReturn(false);
            Mockito.when(base.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
            Partition p1 = Mockito.mock(Partition.class);
            Mockito.when(p1.getId()).thenReturn(10L);
            Mockito.when(p1.getName()).thenReturn("p1");
            Mockito.when(base.getPartitions()).thenReturn(List.of(p1));

            LinkedHashSet<Long> streamIds = new LinkedHashSet<>(List.of(101L, 102L, 103L));
            Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, streamIds));
            for (long sid : streamIds) {
                OlapTableStream stream = Mockito.mock(OlapTableStream.class);
                Mockito.when(stream.getId()).thenReturn(sid);
                Mockito.when(stream.getName()).thenReturn("s_" + sid);
                Mockito.when(stream.getBaseTableNullableQuiet()).thenReturn(base);
                TableStreamBaseTableInfo info = Mockito.mock(TableStreamBaseTableInfo.class);
                Mockito.when(info.getDbId()).thenReturn(1L);
                Mockito.when(info.getTableId()).thenReturn(50L);
                Mockito.when(stream.getBaseTableInfo()).thenReturn(info);
                Mockito.when(stream.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
                Mockito.when(db.getTable(sid)).thenReturn(Optional.of(stream));
            }

            // Two-round test with fixed allowance of 1 RPC per round before MAX_QPS_LIMIT:
            // Round 1 samples s_101, Round 2 rotates to s_102, Round 3 rotates to s_103.
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
            AtomicInteger allowance = new AtomicInteger();
            OlapStreamMonitorCollector.CloudStateFetcher limitedFetcher = req -> {
                if (allowance.getAndDecrement() <= 0) {
                    throw new CloudTableStreamReadStateHelper.MetaServiceStatusException(
                            Cloud.MetaServiceCode.MAX_QPS_LIMIT, "rate limited");
                }
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(refTso)
                        .setEndTso(refTso)
                        .setVisibleVersion(2)
                        .build()));
            };

            allowance.set(1);
            List<StreamHealth> r1 = OlapStreamMonitorCollector.collect(env, nowMs, tracker, Map.of(), limitedFetcher);
            Map<Long, StreamHealth> r1Map = new HashMap<>();
            r1.forEach(h -> r1Map.put(h.streamId(), h));
            Assertions.assertTrue(r1Map.get(101L).sampledSuccessfully());
            Assertions.assertFalse(r1Map.get(102L).sampledSuccessfully());
            Assertions.assertFalse(r1Map.get(103L).sampledSuccessfully());

            allowance.set(1);
            List<StreamHealth> r2 = OlapStreamMonitorCollector.collect(
                    env, nowMs + 1000L, tracker, Map.of(), limitedFetcher);
            Map<Long, StreamHealth> r2Map = new HashMap<>();
            r2.forEach(h -> r2Map.put(h.streamId(), h));
            Assertions.assertFalse(r2Map.get(101L).sampledSuccessfully());
            Assertions.assertTrue(r2Map.get(102L).sampledSuccessfully());
            Assertions.assertFalse(r2Map.get(103L).sampledSuccessfully());

            allowance.set(1);
            List<StreamHealth> r3 = OlapStreamMonitorCollector.collect(
                    env, nowMs + 2000L, tracker, Map.of(), limitedFetcher);
            Map<Long, StreamHealth> r3Map = new HashMap<>();
            r3.forEach(h -> r3Map.put(h.streamId(), h));
            Assertions.assertFalse(r3Map.get(101L).sampledSuccessfully());
            Assertions.assertFalse(r3Map.get(102L).sampledSuccessfully());
            Assertions.assertTrue(r3Map.get(103L).sampledSuccessfully());

            // Mid-round cancellation stops before issuing subsequent Cloud RPCs.
            AtomicBoolean cancelled = new AtomicBoolean(false);
            AtomicInteger rpcCount = new AtomicInteger(0);
            OlapStreamMonitorCollector.collect(env, () -> nowMs + 3000L, () -> TimeUnit.MILLISECONDS.toNanos(nowMs),
                    new StreamPendingAgeTracker(), Map.of(), req -> {
                        rpcCount.incrementAndGet();
                        cancelled.set(true);
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                .setPartitionId(10L)
                                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                .setOffsetTso(refTso)
                                .setEndTso(refTso)
                                .setVisibleVersion(2)
                                .build()));
                    }, null, cancelled::get);
            Assertions.assertEquals(1, rpcCount.get());
        } finally {
            Config.cloud_unique_id = previousCloudId;
            Config.cloud_table_stream_create_partition_batch_size = previousBatchSize;
        }
    }
}
