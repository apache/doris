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
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.rpc.RpcException;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

class OlapStreamMonitorCollectorTest {
    @Test
    void collectsLocalStreamsInAscendingLockOrderAndCoversEdgeCases() {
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
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);
        Partition p3 = Mockito.mock(Partition.class);

        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(tsoService.getStatusSnapshot())
                .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso, nowMs, refTso));
        Set<Long> ids = new LinkedHashSet<>(List.of(100L, 101L));
        Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, ids));
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getFullName()).thenReturn("sales");
        Mockito.when(db.getTable(100L)).thenReturn(Optional.of(stream));
        Mockito.when(db.getTable(101L)).thenReturn(Optional.of(missingBaseStream));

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

        // p1: caught-up old partition -> RESUMABLE (not falsely TTL_EXPIRED).
        Mockito.when(p1.getId()).thenReturn(10L);
        Mockito.when(p1.getName()).thenReturn("p1");
        Mockito.when(p1.hasData()).thenReturn(true);
        Mockito.when(p1.getTso()).thenReturn(oldOffset);
        Mockito.when(stream.getPartitionState(10L)).thenReturn(PartitionStreamState.initial().atOffset(oldOffset));

        // p2: lagging expired partition -> CANNOT_RESUME(TTL_EXPIRED).
        Mockito.when(p2.getId()).thenReturn(20L);
        Mockito.when(p2.getName()).thenReturn("p2");
        Mockito.when(p2.hasData()).thenReturn(true);
        Mockito.when(p2.getTso()).thenReturn(recentWrite);
        Mockito.when(stream.getPartitionState(20L)).thenReturn(PartitionStreamState.initial().atOffset(oldOffset));

        // p3: no baseline offset with recent write -> UNKNOWN(NO_BASELINE_OFFSET).
        Mockito.when(p3.getId()).thenReturn(30L);
        Mockito.when(p3.getName()).thenReturn("p3");
        Mockito.when(p3.hasData()).thenReturn(true);
        Mockito.when(p3.getTso()).thenReturn(recentWrite);
        Mockito.when(stream.getPartitionState(30L)).thenReturn(null);

        String previousCloudId = Config.cloud_unique_id;
        try {
            Config.cloud_unique_id = "";
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
            List<StreamHealth> result = OlapStreamMonitorCollector.collect(env, nowMs, tracker, Map.of(),
                    req -> Map.of());
            Assertions.assertEquals(2, result.size());

            // Verify ascending lock order (baseTable 50 -> stream 100) and reverse unlock (stream -> baseTable).
            InOrder order = Mockito.inOrder(baseTable, stream);
            order.verify(baseTable).tryReadLock(OlapStreamMonitorCollector.LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            order.verify(stream).tryReadLock(OlapStreamMonitorCollector.LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            order.verify(stream).readUnlock();
            order.verify(baseTable).readUnlock();

            StreamHealth health = result.get(0);
            Assertions.assertTrue(health.sampledSuccessfully());
            Assertions.assertEquals(nowMs, health.sampleTimeMs());
            Assertions.assertEquals(10.0, health.pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(Status.CANNOT_RESUME, health.resumeResult().status());
            Assertions.assertEquals(Reason.TTL_EXPIRED, health.resumeResult().reason());
            Assertions.assertEquals(Status.RESUMABLE, health.partitions().get(10L).resumeResult().status());
            Assertions.assertEquals(Reason.TTL_EXPIRED, health.partitions().get(20L).resumeResult().reason());
            Assertions.assertEquals(Reason.NO_BASELINE_OFFSET, health.partitions().get(30L).resumeResult().reason());

            // Missing base table reports BASE_TABLE_MISSING without calling WARN-logging getBaseTableNullable().
            StreamHealth orphan = result.get(1);
            Assertions.assertTrue(orphan.sampledSuccessfully());
            Assertions.assertEquals(Reason.BASE_TABLE_MISSING, orphan.resumeResult().reason());
            Mockito.verify(missingBaseStream, Mockito.never()).getBaseTableNullable();

            // Uninitialized TSO reports TSO_UNINITIALIZED on lagging partitions.
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(false, 0L, 0L, 0L));
            List<StreamHealth> noTso = OlapStreamMonitorCollector.collect(env, nowMs,
                    new StreamPendingAgeTracker(), Map.of(), req -> Map.of());
            Assertions.assertEquals(Reason.TSO_UNINITIALIZED, noTso.get(0).resumeResult().reason());
        } finally {
            Config.cloud_unique_id = previousCloudId;
        }
    }

    @Test
    void handlesCloudBatchChunkingIsolationTransportErrorsShortCircuitAndStates() {
        long t1 = 100_000L;
        long t2 = 120_000L;
        long writeTso = TSOTimestamp.composePhysicalTimestamp(95_000L);
        long refTso = TSOTimestamp.composePhysicalTimestamp(t2);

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

        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(tsoService.getStatusSnapshot())
                .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso, t2, refTso));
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

        String previousCloudId = Config.cloud_unique_id;
        int previousBatchSize = Config.cloud_table_stream_create_partition_batch_size;
        try {
            Config.cloud_unique_id = "cloud_ut";
            Config.cloud_table_stream_create_partition_batch_size = 1000;
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();

            // Round 1: disabled stream (103) is short-circuited locally and excluded from MetaService batch RPC.
            // s1 returns INITIAL_SNAPSHOT_PENDING, s2 returns CONSUMED.
            AtomicInteger rpcCount = new AtomicInteger();
            AtomicLong wallClock = new AtomicLong(t1);
            AtomicLong nanoClock = new AtomicLong(TimeUnit.MILLISECONDS.toNanos(t1));
            List<StreamHealth> round1 = OlapStreamMonitorCollector.collect(env, wallClock::get, nanoClock::get,
                    tracker, Map.of(), req -> {
                        rpcCount.incrementAndGet();
                        Assertions.assertEquals(2, req.size());
                        // Simulate RPC latency: post-RPC timestamp should be stamped on returned samples.
                        wallClock.set(t1 + 2_000L);
                        nanoClock.set(TimeUnit.MILLISECONDS.toNanos(t1 + 2_000L));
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
            Assertions.assertEquals(t1 + 2_000L, prevMap.get(101L).sampleTimeMs());
            Assertions.assertEquals(7.0, prevMap.get(101L).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(0.0, prevMap.get(102L).pendingAgeSeconds(), 1e-6);

            // Round 2: logic batch failure retries individually; incomplete PB for 102 retains previous sampleTimeMs.
            List<StreamHealth> round2 = OlapStreamMonitorCollector.collect(env, t2, tracker, prevMap, req -> {
                if (req.size() > 1) {
                    throw new UserException("batch logic error");
                }
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                if (id.getStreamId() == 102L) {
                    // Missing offsetTso -> treated as incomplete PB failure.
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
            Assertions.assertEquals(t1 + 2_000L, r2Map.get(102L).sampleTimeMs());
            Assertions.assertTrue(r2Map.get(102L).sampledSuccessfully());

            // Round 3: RpcException transport error skips per-stream fallback (only 1 RPC, no N+1 amplification).
            AtomicInteger transportRpcs = new AtomicInteger();
            List<StreamHealth> transportFail = OlapStreamMonitorCollector.collect(env, t2,
                    new StreamPendingAgeTracker(), Map.of(), req -> {
                        transportRpcs.incrementAndGet();
                        throw new UserException("rpc timeout", new RpcException("127.0.0.1", "DEADLINE_EXCEEDED"));
                    });
            Assertions.assertEquals(1, transportRpcs.get());
            Map<Long, StreamHealth> tfMap = new HashMap<>();
            transportFail.forEach(h -> tfMap.put(h.streamId(), h));
            Assertions.assertFalse(tfMap.get(101L).sampledSuccessfully());
            Assertions.assertFalse(tfMap.get(102L).sampledSuccessfully());
            Assertions.assertEquals(Reason.STREAM_DISABLED, tfMap.get(103L).resumeResult().reason());

            // Round 4: chunking splits 2 streams across 2 RPCs when batch size = 1 partition.
            Config.cloud_table_stream_create_partition_batch_size = 1;
            AtomicInteger chunkedRpcs = new AtomicInteger();
            OlapStreamMonitorCollector.collect(env, t2, new StreamPendingAgeTracker(), Map.of(), req -> {
                chunkedRpcs.incrementAndGet();
                Assertions.assertEquals(1, req.size());
                return Map.of();
            });
            Assertions.assertEquals(2, chunkedRpcs.get());
        } finally {
            Config.cloud_unique_id = previousCloudId;
            Config.cloud_table_stream_create_partition_batch_size = previousBatchSize;
        }
    }

    @Test
    void evaluatesLivePartitionWithMatchingMismatchedAndNullSnapshots() {
        long nowMs = 300_000L;
        long refTso = TSOTimestamp.composePhysicalTimestamp(nowMs);
        long cutoffTso = TSOTimestamp.calculateCutoff(refTso, 60L); // 240_000ms
        long offset = TSOTimestamp.composePhysicalTimestamp(250_000L);
        long endTso = TSOTimestamp.composePhysicalTimestamp(290_000L);

        // Matching baseline anchor in monitor snapshot reuses older tracked anchor (260_000ms -> 40s age).
        PartitionHealth cachedPart = new PartitionHealth(10L, "p1", offset, 30.0, 260_000L, Result.resumable());
        StreamHealth cachedStream = new StreamHealth("db", "s", 100L, true, 290_000L,
                TimeUnit.MILLISECONDS.toNanos(290_000L), 30.0, Result.resumable(), Map.of(10L, cachedPart));
        ChangelogMonitorSnapshot snapshot = new ChangelogMonitorSnapshot(290_000L, List.of(), List.of(cachedStream));

        OlapStreamMonitorCollector.LivePartitionDiagnostics matched = OlapStreamMonitorCollector.evaluateLivePartition(
                100L, 10L, 250_000L, Result.resumable(), true, cutoffTso, true, offset, null, endTso, 0L,
                nowMs, snapshot);
        Assertions.assertEquals(40.0, matched.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(Status.RESUMABLE, matched.resumeResult().status());

        // Mismatched baseline or null snapshot falls back to endTso physical time (290_000ms -> 10s age).
        long newerOffset = TSOTimestamp.composePhysicalTimestamp(270_000L);
        OlapStreamMonitorCollector.LivePartitionDiagnostics mismatched =
                OlapStreamMonitorCollector.evaluateLivePartition(100L, 10L, 250_000L, Result.resumable(), true,
                        cutoffTso, true, newerOffset, null, endTso, 0L, nowMs, snapshot);
        Assertions.assertEquals(10.0, mismatched.pendingAgeSeconds(), 1e-6);

        OlapStreamMonitorCollector.LivePartitionDiagnostics noSnapshot =
                OlapStreamMonitorCollector.evaluateLivePartition(100L, 10L, 250_000L, Result.resumable(), true,
                        cutoffTso, true, null, null, endTso, 0L, nowMs, null);
        Assertions.assertEquals(10.0, noSnapshot.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(Reason.NO_BASELINE_OFFSET, noSnapshot.resumeResult().reason());
    }
}
