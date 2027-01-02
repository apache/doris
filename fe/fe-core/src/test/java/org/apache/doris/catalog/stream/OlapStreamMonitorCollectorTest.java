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

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.changelog.ChangelogMonitorSnapshot.StreamHealth;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.CloudTableStreamReadStateHelper;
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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

class OlapStreamMonitorCollectorTest {
    @Test
    void collectsLocalStreamsInAscendingLockOrderAndHandlesLockTimeoutAndDisabledStreams() {
        long t1 = 285_000L;
        long nowMs = 300_000L;
        long refTso1 = TSOTimestamp.composePhysicalTimestamp(t1);
        long refTso = TSOTimestamp.composePhysicalTimestamp(nowMs);
        long oldOffset = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long recentWrite = TSOTimestamp.composePhysicalTimestamp(290_000L);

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
        Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(100L, 101L, 102L))));
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getFullName()).thenReturn("sales");
        Mockito.when(db.getTable(100L)).thenReturn(Optional.of(stream));
        Mockito.when(db.getTable(101L)).thenReturn(Optional.of(missingBaseStream));
        Mockito.when(db.getTable(102L)).thenReturn(Optional.of(disabledStream));

        // Base table ID (50) < stream ID (100): lock must be acquired baseTable -> stream.
        Mockito.when(baseTable.getId()).thenReturn(50L);
        Mockito.when(baseTable.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(baseTable.hasChangelog()).thenReturn(true);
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

        Mockito.when(p1.getId()).thenReturn(10L);
        Mockito.when(p1.hasData()).thenReturn(true);
        Mockito.when(p1.getTso()).thenReturn(oldOffset);
        Mockito.when(stream.getPartitionState(10L)).thenReturn(PartitionStreamState.initial().atOffset(oldOffset));

        Mockito.when(p2.getId()).thenReturn(20L);
        Mockito.when(p2.hasData()).thenReturn(true);
        Mockito.when(p2.getTso()).thenReturn(oldOffset);
        Mockito.when(stream.getPartitionState(20L)).thenReturn(PartitionStreamState.initial().atOffset(oldOffset));

        Mockito.when(p3.getId()).thenReturn(30L);
        Mockito.when(p3.hasData()).thenReturn(false);
        Mockito.when(p3.getTso()).thenReturn(-1L);
        Mockito.when(stream.getPartitionState(30L)).thenReturn(null);

        String previousCloudId = Config.cloud_unique_id;
        try {
            Config.cloud_unique_id = "";
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso1, t1, refTso1));
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
            List<StreamHealth> round1 = OlapStreamMonitorCollector.collect(env, t1, tracker, Map.of(),
                    req -> Map.of());
            Assertions.assertEquals(3, round1.size());
            InOrder order = Mockito.inOrder(baseTable, stream);
            order.verify(baseTable).tryReadLock(OlapStreamMonitorCollector.LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            order.verify(stream).tryReadLock(OlapStreamMonitorCollector.LOCK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            order.verify(stream).readUnlock();
            order.verify(baseTable).readUnlock();
            Assertions.assertEquals(-1.0, round1.get(1).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(-1.0, round1.get(2).pendingAgeSeconds(), 1e-6);
            Mockito.verify(missingBaseStream, Mockito.never()).getBaseTableNullable();

            // Round 2: writes arrive on p2 and p3; p1 stays caught up.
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

            // Lock timeout preserves previous sampleTimeMs while dropping caught-up observations in tracker.
            Map<Long, StreamHealth> prevById = Map.of(100L, health);
            Mockito.when(baseTable.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(false);
            List<StreamHealth> lockTimeout = OlapStreamMonitorCollector.collect(env, nowMs + 10_000L,
                    tracker, prevById, req -> Map.of());
            Assertions.assertEquals(nowMs, lockTimeout.get(0).sampleTimeMs());
            Mockito.when(baseTable.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);

            // Mixed known (p2) + unknown (p1 lagging after caughtUp dropped on timeout) aggregates to -1.0.
            Mockito.when(p1.getTso()).thenReturn(recentWrite);
            List<StreamHealth> mixedUnknown = OlapStreamMonitorCollector.collect(env, nowMs + 20_000L,
                    tracker, prevById, req -> Map.of());
            Assertions.assertEquals(-1.0, mixedUnknown.get(0).pendingAgeSeconds(), 1e-6);
        } finally {
            Config.cloud_unique_id = previousCloudId;
        }
    }

    @Test
    void handlesCloudBatchingOutagesRateLimitRotationAndCancellation() {
        String previousCloudId = Config.cloud_unique_id;
        int previousBatchSize = Config.cloud_table_stream_create_partition_batch_size;
        try {
            Config.cloud_unique_id = "cloud_ut";
            Config.cloud_table_stream_create_partition_batch_size = 1000;

            long t1 = 100_000L;
            long t2 = 120_000L;
            long writeTso = TSOTimestamp.composePhysicalTimestamp(95_000L);
            long refTso1 = TSOTimestamp.composePhysicalTimestamp(t1);
            long refTso2 = TSOTimestamp.composePhysicalTimestamp(t2);

            Env env = Mockito.mock(Env.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Database db = Mockito.mock(Database.class);
            TableStreamManager manager = Mockito.mock(TableStreamManager.class);
            TSOService tsoService = Mockito.mock(TSOService.class);
            OlapTable base = Mockito.mock(OlapTable.class);
            Partition p1 = Mockito.mock(Partition.class);

            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getTableStreamManager()).thenReturn(manager);
            Mockito.when(env.getTSOService()).thenReturn(tsoService);
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso1, t1, refTso1));
            Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
            Mockito.when(db.getFullName()).thenReturn("sales");

            Mockito.when(base.getId()).thenReturn(50L);
            Mockito.when(base.hasChangelog()).thenReturn(true);
            Mockito.when(base.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
            Mockito.when(p1.getId()).thenReturn(10L);
            Mockito.when(base.getPartitions()).thenReturn(List.of(p1));

            TableStreamBaseTableInfo baseInfo = Mockito.mock(TableStreamBaseTableInfo.class);
            Mockito.when(baseInfo.getDbId()).thenReturn(1L);
            Mockito.when(baseInfo.getTableId()).thenReturn(50L);

            OlapTableStream s1 = mockCloudStream(101L, "s1", base, baseInfo, false);
            OlapTableStream s2 = mockCloudStream(102L, "s2", base, baseInfo, false);
            OlapTableStream s3 = mockCloudStream(103L, "s3", base, baseInfo, false);
            OlapTableStream sDisabled = mockCloudStream(104L, "s_disabled", base, baseInfo, true);
            Mockito.when(db.getTable(101L)).thenReturn(Optional.of(s1));
            Mockito.when(db.getTable(102L)).thenReturn(Optional.of(s2));
            Mockito.when(db.getTable(103L)).thenReturn(Optional.of(s3));
            Mockito.when(db.getTable(104L)).thenReturn(Optional.of(sDisabled));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(101L, 102L, 104L))));

            // 1. Disabled stream is short-circuited; healthy streams sampled in 1 batch RPC.
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
            AtomicInteger rpcCount = new AtomicInteger();
            List<StreamHealth> r1 = OlapStreamMonitorCollector.collect(env, t1, tracker, Map.of(), req -> {
                rpcCount.incrementAndGet();
                Assertions.assertEquals(2, req.size());
                Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> resp =
                        new HashMap<>();
                for (Cloud.TableStreamIdentityPB id : req.keySet()) {
                    Cloud.TableStreamPartitionReadStatePB.Builder pb = Cloud.TableStreamPartitionReadStatePB
                            .newBuilder().setPartitionId(10L).setEndTso(writeTso).setVisibleVersion(2);
                    if (id.getStreamId() == 101L) {
                        pb.setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING)
                                .setOffsetTso(writeTso);
                    } else {
                        pb.setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                .setOffsetTso(writeTso);
                    }
                    resp.put(id, Map.of(10L, pb.build()));
                }
                return resp;
            });
            Assertions.assertEquals(1, rpcCount.get());
            Map<Long, StreamHealth> prevMap = toMap(r1);
            Assertions.assertEquals(5.0, prevMap.get(101L).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(0.0, prevMap.get(102L).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(-1.0, prevMap.get(104L).pendingAgeSeconds(), 1e-6);

            // 2. Batch logic failure retries individually; incomplete PB retains previous sampleTimeMs.
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso2, t2, refTso2));
            List<StreamHealth> r2 = OlapStreamMonitorCollector.collect(env, t2, tracker, prevMap, req -> {
                if (req.size() > 1) {
                    throw new UserException("batch logic error");
                }
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                if (id.getStreamId() == 102L) {
                    return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                            .setPartitionId(10L)
                            .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                            .setEndTso(writeTso).setVisibleVersion(2).build()));
                }
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(writeTso).setEndTso(writeTso).setVisibleVersion(2).build()));
            });
            Map<Long, StreamHealth> r2Map = toMap(r2);
            Assertions.assertEquals(t2, r2Map.get(101L).sampleTimeMs());
            Assertions.assertEquals(t1, r2Map.get(102L).sampleTimeMs());

            // 3. Service outage / transport errors suppress per-stream fallback (only 1 RPC).
            AtomicInteger outageRpcs = new AtomicInteger();
            OlapStreamMonitorCollector.collect(env, t2, new StreamPendingAgeTracker(), Map.of(), req -> {
                outageRpcs.incrementAndGet();
                throw new UserException("timeout", new RpcException("127.0.0.1", "DEADLINE_EXCEEDED"));
            });
            Assertions.assertEquals(1, outageRpcs.get());

            // 4. Multi-round fixed allowance (1 RPC/round before MAX_QPS_LIMIT) rotates starting stream.
            Config.cloud_table_stream_create_partition_batch_size = 1;
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(101L, 102L, 103L))));
            StreamPendingAgeTracker rotateTracker = new StreamPendingAgeTracker();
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
                        .setOffsetTso(refTso2).setEndTso(refTso2).setVisibleVersion(2).build()));
            };

            allowance.set(1);
            Map<Long, StreamHealth> rot1 = toMap(OlapStreamMonitorCollector.collect(
                    env, t2, rotateTracker, Map.of(), limitedFetcher));
            Assertions.assertTrue(rot1.get(101L).sampledSuccessfully());
            Assertions.assertFalse(rot1.get(102L).sampledSuccessfully());

            allowance.set(1);
            Map<Long, StreamHealth> rot2 = toMap(OlapStreamMonitorCollector.collect(
                    env, t2 + 1000L, rotateTracker, Map.of(), limitedFetcher));
            Assertions.assertFalse(rot2.get(101L).sampledSuccessfully());
            Assertions.assertTrue(rot2.get(102L).sampledSuccessfully());

            allowance.set(1);
            Map<Long, StreamHealth> rot3 = toMap(OlapStreamMonitorCollector.collect(
                    env, t2 + 2000L, rotateTracker, Map.of(), limitedFetcher));
            Assertions.assertTrue(rot3.get(103L).sampledSuccessfully());

            // 5. Mid-round cancellation stops before subsequent Cloud RPCs.
            AtomicBoolean cancelled = new AtomicBoolean(false);
            AtomicInteger cancelRpcs = new AtomicInteger();
            OlapStreamMonitorCollector.collect(env, () -> t2 + 3000L, () -> TimeUnit.MILLISECONDS.toNanos(t2),
                    new StreamPendingAgeTracker(), Map.of(), req -> {
                        cancelRpcs.incrementAndGet();
                        cancelled.set(true);
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                .setPartitionId(10L)
                                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                .setOffsetTso(refTso2).setEndTso(refTso2).setVisibleVersion(2).build()));
                    }, cancelled::get);
            Assertions.assertEquals(1, cancelRpcs.get());
        } finally {
            Config.cloud_unique_id = previousCloudId;
            Config.cloud_table_stream_create_partition_batch_size = previousBatchSize;
        }
    }

    @Test
    void slicesSingleWideStreamAcrossBatchLimitAndDropsPartialFailures() {
        String previousCloudId = Config.cloud_unique_id;
        int previousBatchSize = Config.cloud_table_stream_create_partition_batch_size;
        try {
            Config.cloud_unique_id = "cloud_ut";
            Config.cloud_table_stream_create_partition_batch_size = 1;

            long t1 = 100_000L;
            long t2 = 120_000L;
            long writeTso = TSOTimestamp.composePhysicalTimestamp(95_000L);
            long refTso1 = TSOTimestamp.composePhysicalTimestamp(t1);
            long refTso2 = TSOTimestamp.composePhysicalTimestamp(t2);

            Env env = Mockito.mock(Env.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Database db = Mockito.mock(Database.class);
            TableStreamManager manager = Mockito.mock(TableStreamManager.class);
            TSOService tsoService = Mockito.mock(TSOService.class);
            OlapTable base = Mockito.mock(OlapTable.class);
            Partition p1 = Mockito.mock(Partition.class);
            Partition p2 = Mockito.mock(Partition.class);

            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getTableStreamManager()).thenReturn(manager);
            Mockito.when(env.getTSOService()).thenReturn(tsoService);
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso1, t1, refTso1));
            Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
            Mockito.when(db.getFullName()).thenReturn("sales");

            Mockito.when(base.getId()).thenReturn(50L);
            Mockito.when(base.hasChangelog()).thenReturn(true);
            Mockito.when(base.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
            Mockito.when(p1.getId()).thenReturn(10L);
            Mockito.when(p2.getId()).thenReturn(20L);
            Mockito.when(base.getPartitions()).thenReturn(List.of(p1, p2));

            TableStreamBaseTableInfo baseInfo = Mockito.mock(TableStreamBaseTableInfo.class);
            Mockito.when(baseInfo.getDbId()).thenReturn(1L);
            Mockito.when(baseInfo.getTableId()).thenReturn(50L);

            OlapTableStream wideStream = mockCloudStream(201L, "wide_s", base, baseInfo, false);
            Mockito.when(db.getTable(201L)).thenReturn(Optional.of(wideStream));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(201L))));

            // 1. Single wide stream with limit + 1 (2 > 1) partitions is sliced into 2 sequential RPCs and merged.
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
            List<Set<Long>> requestedSlices = new ArrayList<>();
            List<StreamHealth> r1 = OlapStreamMonitorCollector.collect(env, t1, tracker, Map.of(), req -> {
                Assertions.assertEquals(1, req.size());
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                Set<Long> partIds = req.get(id);
                Assertions.assertEquals(1, partIds.size());
                requestedSlices.add(Set.copyOf(partIds));
                Long partId = partIds.iterator().next();
                Cloud.TableStreamPartitionReadStatePB.Builder pb = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(partId).setEndTso(writeTso).setVisibleVersion(2);
                if (partId == 10L) {
                    pb.setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                            .setOffsetTso(writeTso);
                } else {
                    pb.setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING)
                            .setOffsetTso(writeTso);
                }
                return Map.of(id, Map.of(partId, pb.build()));
            });
            Assertions.assertEquals(List.of(Set.of(10L), Set.of(20L)), requestedSlices);
            Map<Long, StreamHealth> prevMap = toMap(r1);
            StreamHealth h1 = prevMap.get(201L);
            Assertions.assertTrue(h1.sampledSuccessfully());
            Assertions.assertEquals(5.0, h1.pendingAgeSeconds(), 1e-6);

            // 2. Failure on slice 1 skips slice 2 and preserves prior sampleTimeMs.
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso2, t2, refTso2));
            AtomicInteger slice1FailRpcs = new AtomicInteger();
            Map<Long, StreamHealth> r2 = toMap(OlapStreamMonitorCollector.collect(
                    env, t2, tracker, prevMap, req -> {
                        slice1FailRpcs.incrementAndGet();
                        throw new UserException("slice 1 failure");
                    }));
            Assertions.assertEquals(1, slice1FailRpcs.get());
            Assertions.assertEquals(t1, r2.get(201L).sampleTimeMs());

            // 3. Failure on slice 2 discards partial slice-1 state and preserves prior sampleTimeMs.
            AtomicInteger slice2FailRpcs = new AtomicInteger();
            Map<Long, StreamHealth> r3 = toMap(OlapStreamMonitorCollector.collect(
                    env, t2, tracker, prevMap, req -> {
                        slice2FailRpcs.incrementAndGet();
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        Long partId = req.get(id).iterator().next();
                        if (partId == 20L) {
                            throw new UserException("slice 2 failure");
                        }
                        return Map.of(id, Map.of(partId, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                .setPartitionId(partId)
                                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                .setOffsetTso(writeTso).setEndTso(writeTso).setVisibleVersion(2).build()));
                    }));
            Assertions.assertEquals(2, slice2FailRpcs.get());
            Assertions.assertEquals(t1, r3.get(201L).sampleTimeMs());
        } finally {
            Config.cloud_unique_id = previousCloudId;
            Config.cloud_table_stream_create_partition_batch_size = previousBatchSize;
        }
    }

    @Test
    void doesNotAdvanceCaughtUpAnchorWhilePartitionHasUnpublishedCommit() {
        long t0 = 100_000L;
        long t1 = 105_000L;
        long t2 = 115_000L;
        long t3 = 130_000L;
        long offsetTso = TSOTimestamp.composePhysicalTimestamp(t0);
        long refTso1 = TSOTimestamp.composePhysicalTimestamp(t1);
        long refTso2 = TSOTimestamp.composePhysicalTimestamp(t2);
        long refTso3 = TSOTimestamp.composePhysicalTimestamp(t3);
        long publishedWriteTso = TSOTimestamp.composePhysicalTimestamp(117_000L);

        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        TableStreamManager manager = Mockito.mock(TableStreamManager.class);
        TSOService tsoService = Mockito.mock(TSOService.class);
        OlapTable baseTable = Mockito.mock(OlapTable.class);
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);

        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(100L))));
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getFullName()).thenReturn("sales");
        Mockito.when(db.getTable(100L)).thenReturn(Optional.of(stream));

        Mockito.when(baseTable.getId()).thenReturn(50L);
        Mockito.when(baseTable.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(baseTable.hasChangelog()).thenReturn(true);
        Mockito.when(baseTable.getPartitions()).thenReturn(List.of(p1, p2));

        Mockito.when(stream.getId()).thenReturn(100L);
        Mockito.when(stream.getName()).thenReturn("orders_stream");
        Mockito.when(stream.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(stream.getBaseTableNullableQuiet()).thenReturn(baseTable);

        // p1: caught up with no unpublished commit at t1; p2: already has an unpublished commit at t1.
        Mockito.when(p1.getId()).thenReturn(10L);
        Mockito.when(p1.hasData()).thenReturn(true);
        Mockito.when(p1.getTso()).thenReturn(offsetTso);
        Mockito.when(p1.getVisibleVersion()).thenReturn(2L);
        Mockito.when(p1.getCommittedVersion()).thenReturn(2L);
        Mockito.when(stream.getPartitionState(10L)).thenReturn(PartitionStreamState.initial().atOffset(offsetTso));

        Mockito.when(p2.getId()).thenReturn(20L);
        Mockito.when(p2.hasData()).thenReturn(true);
        Mockito.when(p2.getTso()).thenReturn(offsetTso);
        Mockito.when(p2.getVisibleVersion()).thenReturn(2L);
        Mockito.when(p2.getCommittedVersion()).thenReturn(3L);
        Mockito.when(stream.getPartitionState(20L)).thenReturn(PartitionStreamState.initial().atOffset(offsetTso));

        String previousCloudId = Config.cloud_unique_id;
        try {
            Config.cloud_unique_id = "";
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();

            // Round 1 (105s): p1 records proven caught-up anchor at 105s; p2 suppresses anchor (committed > visible).
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso1, t1, refTso1));
            StreamHealth r1 = OlapStreamMonitorCollector.collect(env, t1, tracker, Map.of(), req -> Map.of()).get(0);
            Assertions.assertEquals(0.0, r1.pendingAgeSeconds(), 1e-6);

            // Round 2 (115s): unpublished commit lands on p1 too; must preserve p1's 105s anchor (not push to 115s).
            Mockito.when(p1.getCommittedVersion()).thenReturn(3L);
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso2, t2, refTso2));
            StreamHealth r2 = OlapStreamMonitorCollector.collect(env, t2, tracker, Map.of(), req -> Map.of()).get(0);
            Assertions.assertEquals(0.0, r2.pendingAgeSeconds(), 1e-6);

            // Round 3 (130s): both 110s and 117s writes publish (endTso = 117s, committed == visible).
            // p2 has no proven anchor -> stream reports -1.0.
            Mockito.when(p1.getTso()).thenReturn(publishedWriteTso);
            Mockito.when(p1.getVisibleVersion()).thenReturn(4L);
            Mockito.when(p1.getCommittedVersion()).thenReturn(4L);
            Mockito.when(p2.getTso()).thenReturn(publishedWriteTso);
            Mockito.when(p2.getVisibleVersion()).thenReturn(4L);
            Mockito.when(p2.getCommittedVersion()).thenReturn(4L);
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso3, t3, refTso3));
            StreamHealth r3 = OlapStreamMonitorCollector.collect(env, t3, tracker, Map.of(), req -> Map.of()).get(0);
            Assertions.assertEquals(-1.0, r3.pendingAgeSeconds(), 1e-6);

            // Once p2 catches up, p1 must still be anchored at 105s -> 25.0s (not 15.0s from 115s).
            Mockito.when(stream.getPartitionState(20L))
                    .thenReturn(PartitionStreamState.initial().atOffset(publishedWriteTso));
            StreamHealth r4 = OlapStreamMonitorCollector.collect(env, t3, tracker, Map.of(), req -> Map.of()).get(0);
            Assertions.assertEquals(25.0, r4.pendingAgeSeconds(), 1e-6);
        } finally {
            Config.cloud_unique_id = previousCloudId;
        }
    }

    @Test
    void resumesPartiallySampledWideStreamAcrossRateLimitRoundsAndDiscardsExpiredPartials() {
        String previousCloudId = Config.cloud_unique_id;
        int previousBatchSize = Config.cloud_table_stream_create_partition_batch_size;
        int previousExpire = Config.changelog_monitor_snapshot_expire_seconds;
        try {
            Config.cloud_unique_id = "cloud_ut";
            Config.cloud_table_stream_create_partition_batch_size = 1;
            Config.changelog_monitor_snapshot_expire_seconds = 45;

            long t1 = 100_000L;
            long t2 = 115_000L;
            long t3 = 130_000L;
            long writeTso = TSOTimestamp.composePhysicalTimestamp(95_000L);
            long refTso1 = TSOTimestamp.composePhysicalTimestamp(t1);
            long refTso2 = TSOTimestamp.composePhysicalTimestamp(t2);
            long refTso3 = TSOTimestamp.composePhysicalTimestamp(t3);

            Env env = Mockito.mock(Env.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Database db = Mockito.mock(Database.class);
            TableStreamManager manager = Mockito.mock(TableStreamManager.class);
            TSOService tsoService = Mockito.mock(TSOService.class);
            OlapTable base = Mockito.mock(OlapTable.class);
            Partition p1 = Mockito.mock(Partition.class);
            Partition p2 = Mockito.mock(Partition.class);
            Partition p3 = Mockito.mock(Partition.class);

            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getTableStreamManager()).thenReturn(manager);
            Mockito.when(env.getTSOService()).thenReturn(tsoService);
            Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
            Mockito.when(db.getFullName()).thenReturn("sales");

            Mockito.when(base.getId()).thenReturn(50L);
            Mockito.when(base.hasChangelog()).thenReturn(true);
            Mockito.when(base.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
            Mockito.when(p1.getId()).thenReturn(10L);
            Mockito.when(p2.getId()).thenReturn(20L);
            Mockito.when(p3.getId()).thenReturn(30L);
            Mockito.when(base.getPartitions()).thenReturn(List.of(p1, p2, p3));

            TableStreamBaseTableInfo baseInfo = Mockito.mock(TableStreamBaseTableInfo.class);
            Mockito.when(baseInfo.getDbId()).thenReturn(1L);
            Mockito.when(baseInfo.getTableId()).thenReturn(50L);

            OlapTableStream wideStream = mockCloudStream(301L, "wide_3p", base, baseInfo, false);
            Mockito.when(db.getTable(301L)).thenReturn(Optional.of(wideStream));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(301L))));

            // 1-RPC/round allowance across 3 rounds collects all 3 slices within the 45s expiry window.
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
            AtomicInteger allowance = new AtomicInteger();
            List<Set<Long>> fetchedSlices = new ArrayList<>();
            OlapStreamMonitorCollector.CloudStateFetcher throttledFetcher = req -> {
                if (allowance.getAndDecrement() <= 0) {
                    throw new CloudTableStreamReadStateHelper.MetaServiceStatusException(
                            Cloud.MetaServiceCode.MAX_QPS_LIMIT, "rate limited");
                }
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                Set<Long> partIds = req.get(id);
                fetchedSlices.add(Set.copyOf(partIds));
                Long partId = partIds.iterator().next();
                Cloud.TableStreamPartitionReadStatePB.Builder pb = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(partId).setEndTso(writeTso).setVisibleVersion(2);
                if (partId == 30L) {
                    pb.setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_INITIAL_SNAPSHOT_PENDING)
                            .setOffsetTso(writeTso);
                } else {
                    pb.setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                            .setOffsetTso(writeTso);
                }
                return Map.of(id, Map.of(partId, pb.build()));
            };

            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso1, t1, refTso1));
            allowance.set(1);
            StreamHealth r1 = OlapStreamMonitorCollector.collect(
                    env, t1, tracker, Map.of(), throttledFetcher).get(0);
            Assertions.assertFalse(r1.sampledSuccessfully());

            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso2, t2, refTso2));
            allowance.set(1);
            StreamHealth r2 = OlapStreamMonitorCollector.collect(
                    env, t2, tracker, Map.of(), throttledFetcher).get(0);
            Assertions.assertFalse(r2.sampledSuccessfully());

            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso3, t3, refTso3));
            allowance.set(1);
            StreamHealth r3 = OlapStreamMonitorCollector.collect(
                    env, t3, tracker, Map.of(), throttledFetcher).get(0);
            Assertions.assertTrue(r3.sampledSuccessfully());
            Assertions.assertEquals(t1, r3.sampleTimeMs());
            Assertions.assertEquals(35.0, r3.pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(List.of(Set.of(10L), Set.of(20L), Set.of(30L)), fetchedSlices);

            // Expired partial (> 45s) is discarded and re-fetched from slice 1.
            fetchedSlices.clear();
            long t4 = 200_000L;
            long t5 = 250_000L;
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true,
                            TSOTimestamp.composePhysicalTimestamp(t4), t4,
                            TSOTimestamp.composePhysicalTimestamp(t4)));
            allowance.set(1);
            OlapStreamMonitorCollector.collect(env, t4, tracker, Map.of(), throttledFetcher);

            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true,
                            TSOTimestamp.composePhysicalTimestamp(t5), t5,
                            TSOTimestamp.composePhysicalTimestamp(t5)));
            allowance.set(1);
            OlapStreamMonitorCollector.collect(env, t5, tracker, Map.of(), throttledFetcher);
            Assertions.assertEquals(List.of(Set.of(10L), Set.of(10L)), fetchedSlices);
        } finally {
            Config.cloud_unique_id = previousCloudId;
            Config.cloud_table_stream_create_partition_batch_size = previousBatchSize;
            Config.changelog_monitor_snapshot_expire_seconds = previousExpire;
        }
    }

    @Test
    void rotatesTwoWideStreamsWithoutEvictingPartialsAndPreservesQuotaDeferredCaughtUpProof() {
        String previousCloudId = Config.cloud_unique_id;
        int previousBatchSize = Config.cloud_table_stream_create_partition_batch_size;
        int previousExpire = Config.changelog_monitor_snapshot_expire_seconds;
        try {
            Config.cloud_unique_id = "cloud_ut";
            Config.cloud_table_stream_create_partition_batch_size = 1;
            Config.changelog_monitor_snapshot_expire_seconds = 45;

            Env env = Mockito.mock(Env.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Database db = Mockito.mock(Database.class);
            TableStreamManager manager = Mockito.mock(TableStreamManager.class);
            TSOService tsoService = Mockito.mock(TSOService.class);
            OlapTable base = Mockito.mock(OlapTable.class);
            Partition p1 = Mockito.mock(Partition.class);
            Partition p2 = Mockito.mock(Partition.class);

            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getTableStreamManager()).thenReturn(manager);
            Mockito.when(env.getTSOService()).thenReturn(tsoService);
            Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
            Mockito.when(db.getFullName()).thenReturn("sales");

            Mockito.when(base.getId()).thenReturn(50L);
            Mockito.when(base.hasChangelog()).thenReturn(true);
            Mockito.when(base.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
            Mockito.when(p1.getId()).thenReturn(10L);
            Mockito.when(p2.getId()).thenReturn(20L);
            Mockito.when(base.getPartitions()).thenReturn(List.of(p1, p2));

            TableStreamBaseTableInfo baseInfo = Mockito.mock(TableStreamBaseTableInfo.class);
            Mockito.when(baseInfo.getDbId()).thenReturn(1L);
            Mockito.when(baseInfo.getTableId()).thenReturn(50L);

            // Part 1: Two 2-partition wide streams (A=401, B=402) with batch_size=1 and 1 permit/round.
            OlapTableStream sA = mockCloudStream(401L, "wide_a", base, baseInfo, false);
            OlapTableStream sB = mockCloudStream(402L, "wide_b", base, baseInfo, false);
            Mockito.when(db.getTable(401L)).thenReturn(Optional.of(sA));
            Mockito.when(db.getTable(402L)).thenReturn(Optional.of(sB));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(401L, 402L))));

            long writeTso = TSOTimestamp.composePhysicalTimestamp(95_000L);
            StreamPendingAgeTracker wideTracker = new StreamPendingAgeTracker();
            AtomicInteger allowance = new AtomicInteger();
            List<String> fetchedPairs = new ArrayList<>();
            OlapStreamMonitorCollector.CloudStateFetcher wideFetcher = req -> {
                if (allowance.getAndDecrement() <= 0) {
                    throw new CloudTableStreamReadStateHelper.MetaServiceStatusException(
                            Cloud.MetaServiceCode.MAX_QPS_LIMIT, "rate limited");
                }
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                Long partId = req.get(id).iterator().next();
                fetchedPairs.add(id.getStreamId() + ":" + partId);
                return Map.of(id, Map.of(partId, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(partId)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(writeTso).setEndTso(writeTso).setVisibleVersion(2).build()));
            };

            long[] wideTimes = new long[] {100_000L, 115_000L, 130_000L, 145_000L};
            Map<Long, StreamHealth> lastWide = Map.of();
            for (int round = 0; round < wideTimes.length; round++) {
                long t = wideTimes[round];
                long refTso = TSOTimestamp.composePhysicalTimestamp(t);
                Mockito.when(tsoService.getStatusSnapshot())
                        .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso, t, refTso));
                allowance.set(1);
                lastWide = toMap(OlapStreamMonitorCollector.collect(env, t, wideTracker, lastWide, wideFetcher));
                if (round == 1) {
                    Assertions.assertTrue(lastWide.get(401L).sampledSuccessfully());
                    Assertions.assertEquals(0.0, lastWide.get(401L).pendingAgeSeconds(), 1e-6);
                    Assertions.assertFalse(lastWide.get(402L).sampledSuccessfully());
                }
            }
            Assertions.assertTrue(lastWide.get(402L).sampledSuccessfully());
            Assertions.assertEquals(0.0, lastWide.get(402L).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(List.of("401:10", "401:20", "402:10", "402:20"), fetchedPairs);

            // Seed a live partial in wideTracker first so the empty-cloudTargets cleanup assertion is non-vacuous.
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(155_000L), 155_000L,
                    TSOTimestamp.composePhysicalTimestamp(155_000L)));
            allowance.set(1);
            OlapStreamMonitorCollector.collect(env, 155_000L, wideTracker, lastWide, wideFetcher);
            Assertions.assertFalse(wideTracker.getCloudPartialFetches().isEmpty());
            wideTracker.setNextCloudStreamIndex(1);

            // Empty cloudTargets (non-empty dbStreamMap with empty inner set) clears saved partials & index.
            Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, new LinkedHashSet<>()));
            OlapStreamMonitorCollector.collect(env, 160_000L, wideTracker, Map.of(), wideFetcher);
            Assertions.assertTrue(wideTracker.getCloudPartialFetches().isEmpty());
            Assertions.assertEquals(0, wideTracker.getNextCloudStreamIndex());

            // Part 2: Four 1-partition streams (501..504), batch_size=1, 2 permits/round.
            // Quota-deferred streams preserve their caught-up proof; non-outage failed streams still invalidate it.
            Mockito.when(base.getPartitions()).thenReturn(List.of(p1));
            OlapTableStream qA = mockCloudStream(501L, "q_a", base, baseInfo, false);
            OlapTableStream qB = mockCloudStream(502L, "q_b", base, baseInfo, false);
            OlapTableStream qC = mockCloudStream(503L, "q_c", base, baseInfo, false);
            OlapTableStream qD = mockCloudStream(504L, "q_d", base, baseInfo, false);
            Mockito.when(db.getTable(501L)).thenReturn(Optional.of(qA));
            Mockito.when(db.getTable(502L)).thenReturn(Optional.of(qB));
            Mockito.when(db.getTable(503L)).thenReturn(Optional.of(qC));
            Mockito.when(db.getTable(504L)).thenReturn(Optional.of(qD));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(501L, 502L, 503L, 504L))));

            long baseOffset = TSOTimestamp.composePhysicalTimestamp(90_000L);
            long newWriteTso = TSOTimestamp.composePhysicalTimestamp(120_000L);
            long laterWriteTso = TSOTimestamp.composePhysicalTimestamp(138_000L);
            StreamPendingAgeTracker quotaTracker = new StreamPendingAgeTracker();
            AtomicBoolean emitNewWrite = new AtomicBoolean(false);
            AtomicBoolean failStreamC = new AtomicBoolean(false);
            OlapStreamMonitorCollector.CloudStateFetcher quotaFetcher = req -> {
                if (allowance.getAndDecrement() <= 0) {
                    throw new CloudTableStreamReadStateHelper.MetaServiceStatusException(
                            Cloud.MetaServiceCode.MAX_QPS_LIMIT, "rate limited");
                }
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                if (failStreamC.get() && id.getStreamId() == 503L) {
                    throw new UserException("non-outage stream failure");
                }
                long endTso = emitNewWrite.get()
                        ? (id.getStreamId() == 503L ? laterWriteTso : newWriteTso)
                        : baseOffset;
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(baseOffset).setEndTso(endTso).setVisibleVersion(2).build()));
            };

            // Round 1 (100s): 2 permits -> A(501) and B(502) caught up; C(503) throttled.
            long qt1 = 100_000L;
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(qt1), qt1, TSOTimestamp.composePhysicalTimestamp(qt1)));
            allowance.set(2);
            Map<Long, StreamHealth> qr1 = toMap(OlapStreamMonitorCollector.collect(
                    env, qt1, quotaTracker, Map.of(), quotaFetcher));
            Assertions.assertEquals(0.0, qr1.get(501L).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(0.0, qr1.get(502L).pendingAgeSeconds(), 1e-6);

            // Round 2 (115s): 2 permits -> C(503) and D(504) caught up; A(501) throttled, B(502) deferred.
            long qt2 = 115_000L;
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(qt2), qt2, TSOTimestamp.composePhysicalTimestamp(qt2)));
            allowance.set(2);
            Map<Long, StreamHealth> qr2 = toMap(OlapStreamMonitorCollector.collect(
                    env, qt2, quotaTracker, qr1, quotaFetcher));
            Assertions.assertEquals(qt1, qr2.get(502L).sampleTimeMs());

            // Round 3 (130s): 2 permits -> A(501) and B(502) observe new write at 120s; both retain 100s proof -> 30s.
            emitNewWrite.set(true);
            long qt3 = 130_000L;
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(qt3), qt3, TSOTimestamp.composePhysicalTimestamp(qt3)));
            allowance.set(2);
            Map<Long, StreamHealth> qr3 = toMap(OlapStreamMonitorCollector.collect(
                    env, qt3, quotaTracker, qr2, quotaFetcher));
            Assertions.assertEquals(30.0, qr3.get(501L).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(30.0, qr3.get(502L).pendingAgeSeconds(), 1e-6);

            // Round 4 (135s): C(503) fails with a non-outage error -> its caught-up proof IS invalidated.
            failStreamC.set(true);
            long qt4 = 135_000L;
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(qt4), qt4, TSOTimestamp.composePhysicalTimestamp(qt4)));
            allowance.set(4);
            Map<Long, StreamHealth> qr4 = toMap(OlapStreamMonitorCollector.collect(
                    env, qt4, quotaTracker, qr3, quotaFetcher));
            Assertions.assertEquals(qt2, qr4.get(503L).sampleTimeMs());

            // Round 5 (140s): C(503) recovers with a new write -> reports -1.0 because failure invalidated caught-up.
            failStreamC.set(false);
            long qt5 = 140_000L;
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(qt5), qt5, TSOTimestamp.composePhysicalTimestamp(qt5)));
            allowance.set(4);
            Map<Long, StreamHealth> qr5 = toMap(OlapStreamMonitorCollector.collect(
                    env, qt5, quotaTracker, qr4, quotaFetcher));
            Assertions.assertEquals(-1.0, qr5.get(503L).pendingAgeSeconds(), 1e-6);

            // Round 6 (165s): D(504) was caught up at qt2=115s, deferred past 45s (> 160s), and now lags -> -1.0.
            // (Skip D on qt4/qt5 by using a fresh 2-stream deferral expiry check directly below.)
            StreamPendingAgeTracker expiryTracker = new StreamPendingAgeTracker();
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(501L, 502L))));
            emitNewWrite.set(false);
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(100_000L), 100_000L,
                    TSOTimestamp.composePhysicalTimestamp(100_000L)));
            allowance.set(2);
            Map<Long, StreamHealth> er1 = toMap(OlapStreamMonitorCollector.collect(
                    env, 100_000L, expiryTracker, Map.of(), quotaFetcher));
            Assertions.assertEquals(0.0, er1.get(502L).pendingAgeSeconds(), 1e-6);

            // Defer 502 across 115s and 130s (0 permits), then sample 502 with a new write at 150s (> 45s -> -1.0).
            for (long dt : new long[] {115_000L, 130_000L}) {
                Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                        TSOTimestamp.composePhysicalTimestamp(dt), dt, TSOTimestamp.composePhysicalTimestamp(dt)));
                allowance.set(0);
                er1 = toMap(OlapStreamMonitorCollector.collect(env, dt, expiryTracker, er1, quotaFetcher));
            }
            emitNewWrite.set(true);
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(150_000L), 150_000L,
                    TSOTimestamp.composePhysicalTimestamp(150_000L)));
            allowance.set(2);
            Map<Long, StreamHealth> erFinal = toMap(OlapStreamMonitorCollector.collect(
                    env, 150_000L, expiryTracker, er1, quotaFetcher));
            Assertions.assertEquals(-1.0, erFinal.get(502L).pendingAgeSeconds(), 1e-6);
        } finally {
            Config.cloud_unique_id = previousCloudId;
            Config.cloud_table_stream_create_partition_batch_size = previousBatchSize;
            Config.changelog_monitor_snapshot_expire_seconds = previousExpire;
        }
    }

    @Test
    void usesCloudCommittedTsoWatermarkPerSlicePreNanosAndCompletesThreeSliceRotation() {
        String previousCloudId = Config.cloud_unique_id;
        int previousBatchSize = Config.cloud_table_stream_create_partition_batch_size;
        int previousExpire = Config.changelog_monitor_snapshot_expire_seconds;
        try {
            Config.cloud_unique_id = "cloud_ut";
            Config.cloud_table_stream_create_partition_batch_size = 1;
            Config.changelog_monitor_snapshot_expire_seconds = 45;

            Env env = Mockito.mock(Env.class);
            InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
            Database db = Mockito.mock(Database.class);
            TableStreamManager manager = Mockito.mock(TableStreamManager.class);
            TSOService tsoService = Mockito.mock(TSOService.class);
            OlapTable base = Mockito.mock(OlapTable.class);
            Partition p1 = Mockito.mock(Partition.class);
            Partition p2 = Mockito.mock(Partition.class);
            Partition p3 = Mockito.mock(Partition.class);

            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getTableStreamManager()).thenReturn(manager);
            Mockito.when(env.getTSOService()).thenReturn(tsoService);
            Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
            Mockito.when(db.getFullName()).thenReturn("sales");

            Mockito.when(base.getId()).thenReturn(50L);
            Mockito.when(base.hasChangelog()).thenReturn(true);
            Mockito.when(base.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
            Mockito.when(p1.getId()).thenReturn(10L);
            Mockito.when(p2.getId()).thenReturn(20L);
            Mockito.when(p3.getId()).thenReturn(30L);

            TableStreamBaseTableInfo baseInfo = Mockito.mock(TableStreamBaseTableInfo.class);
            Mockito.when(baseInfo.getDbId()).thenReturn(1L);
            Mockito.when(baseInfo.getTableId()).thenReturn(50L);

            // 1. F-01: Cloud preRefTso uses committedTso (< currentTso), while postRefTso uses currentTso.
            Mockito.when(base.getPartitions()).thenReturn(List.of(p1));
            OlapTableStream sWatermark = mockCloudStream(601L, "s_wm", base, baseInfo, false);
            Mockito.when(db.getTable(601L)).thenReturn(Optional.of(sWatermark));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(601L))));

            long baseOffset = TSOTimestamp.composePhysicalTimestamp(100_000L);
            long t2Write = TSOTimestamp.composePhysicalTimestamp(118_000L);
            StreamPendingAgeTracker wmTracker = new StreamPendingAgeTracker();
            // Pre-RPC: currentTso=115s, committedTso=109s (in-flight txn at 110s); Post-RPC: currentTso=116s.
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(
                    new TSOService.TSOStatusSnapshot(true, TSOTimestamp.composePhysicalTimestamp(115_000L),
                            115_000L, TSOTimestamp.composePhysicalTimestamp(109_000L)),
                    new TSOService.TSOStatusSnapshot(true, TSOTimestamp.composePhysicalTimestamp(116_000L),
                            116_000L, TSOTimestamp.composePhysicalTimestamp(109_000L)));
            StreamHealth wm1 = OlapStreamMonitorCollector.collect(env, 115_000L, wmTracker, Map.of(), req -> {
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(baseOffset).setEndTso(baseOffset).setVisibleVersion(2).build()));
            }).get(0);
            Assertions.assertEquals(0.0, wm1.pendingAgeSeconds(), 1e-6);

            // At t=130s: committedTso=122s < currentTso=130s verifies postRefTso uses currentTso (130-109=21s, not 13s).
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(130_000L), 130_000L,
                    TSOTimestamp.composePhysicalTimestamp(122_000L)));
            StreamHealth wm2 = OlapStreamMonitorCollector.collect(env, 130_000L, wmTracker, Map.of(), req -> {
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(baseOffset).setEndTso(t2Write).setVisibleVersion(3).build()));
            }).get(0);
            Assertions.assertEquals(21.0, wm2.pendingAgeSeconds(), 1e-6);

            // 1b. Deducting pre-RPC boundLagMs expires lagged/nudged/boundary-stalled committedTso without
            // double-counting slow Cloud RPC duration.
            StreamPendingAgeTracker lagTracker = new StreamPendingAgeTracker();
            // Cold caught-up with committedTso=100s lagging currentTso=140s by 40s -> effectiveObservedNanos=100s.
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(140_000L), 140_000L,
                    TSOTimestamp.composePhysicalTimestamp(100_000L)));
            OlapStreamMonitorCollector.collect(env, 140_000L, lagTracker, Map.of(), req -> {
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(baseOffset).setEndTso(baseOffset).setVisibleVersion(2).build()));
            });
            // +1s-nudged committedTso=101s at t=141s -> effectiveObservedNanos=101s (still expires at 146s+1ms).
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(141_000L), 141_000L,
                    TSOTimestamp.composePhysicalTimestamp(101_000L)));
            OlapStreamMonitorCollector.collect(env, 141_000L, lagTracker, Map.of(), req -> {
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(baseOffset).setEndTso(baseOffset).setVisibleVersion(2).build()));
            });
            // At t=147s (46s > 45s from 101s), lag must report -1.0 rather than latching 101s until 186s.
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(147_000L), 147_000L,
                    TSOTimestamp.composePhysicalTimestamp(147_000L)));
            StreamHealth lagExpired = OlapStreamMonitorCollector.collect(env, 147_000L, lagTracker, Map.of(), req -> {
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(baseOffset).setEndTso(TSOTimestamp.composePhysicalTimestamp(146_000L))
                        .setVisibleVersion(3).build()));
            }).get(0);
            Assertions.assertEquals(-1.0, lagExpired.pendingAgeSeconds(), 1e-6);

            // Stalled committedTso=100_000ms crossing 45s boundary (preNanos=145_020ms, preCurrent=144_990ms)
            // sets effectiveObservedNanos=100_030ms so next round at 160s expires instead of extending to ~90s.
            StreamPendingAgeTracker boundaryTracker = new StreamPendingAgeTracker();
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(100_000L), 100_000L,
                    TSOTimestamp.composePhysicalTimestamp(100_000L)));
            OlapStreamMonitorCollector.collect(env, 100_000L, boundaryTracker, Map.of(), req -> {
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(baseOffset).setEndTso(baseOffset).setVisibleVersion(2).build()));
            });
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(144_990L), 144_990L,
                    TSOTimestamp.composePhysicalTimestamp(100_000L)));
            OlapStreamMonitorCollector.collect(env, 145_020L, boundaryTracker, Map.of(), req -> {
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(10L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(baseOffset).setEndTso(baseOffset).setVisibleVersion(2).build()));
            });
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(160_000L), 160_000L,
                    TSOTimestamp.composePhysicalTimestamp(160_000L)));
            StreamHealth boundaryExpired = OlapStreamMonitorCollector.collect(
                    env, 160_000L, boundaryTracker, Map.of(), req -> {
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                .setPartitionId(10L)
                                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                .setOffsetTso(baseOffset)
                                .setEndTso(TSOTimestamp.composePhysicalTimestamp(159_000L))
                                .setVisibleVersion(3).build()));
                    }).get(0);
            Assertions.assertEquals(-1.0, boundaryExpired.pendingAgeSeconds(), 1e-6);

            // Slow 20s Cloud RPC (preCurrent=preCommitted=100s, postCurrent=120s) must NOT double-count RPC time.
            StreamPendingAgeTracker slowRpcTracker = new StreamPendingAgeTracker();
            long[] clockMs = new long[] {100_000L};
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(
                    new TSOService.TSOStatusSnapshot(true, TSOTimestamp.composePhysicalTimestamp(100_000L),
                            100_000L, TSOTimestamp.composePhysicalTimestamp(100_000L)),
                    new TSOService.TSOStatusSnapshot(true, TSOTimestamp.composePhysicalTimestamp(120_000L),
                            120_000L, TSOTimestamp.composePhysicalTimestamp(120_000L)));
            OlapStreamMonitorCollector.collect(env, () -> clockMs[0], () -> TimeUnit.MILLISECONDS.toNanos(clockMs[0]),
                    slowRpcTracker, Map.of(), req -> {
                        clockMs[0] = 120_000L;
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                .setPartitionId(10L)
                                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                .setOffsetTso(baseOffset).setEndTso(baseOffset).setVisibleVersion(2).build()));
                    }, () -> false);
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(140_000L), 140_000L,
                    TSOTimestamp.composePhysicalTimestamp(140_000L)));
            StreamHealth slowRpcLag = OlapStreamMonitorCollector.collect(
                    env, 140_000L, slowRpcTracker, Map.of(), req -> {
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                .setPartitionId(10L)
                                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                .setOffsetTso(baseOffset)
                                .setEndTso(TSOTimestamp.composePhysicalTimestamp(135_000L))
                                .setVisibleVersion(3).build()));
                    }).get(0);
            Assertions.assertEquals(40.0, slowRpcLag.pendingAgeSeconds(), 1e-6);

            // 2. F-03: Later slice uses its own preNanos so expired caught-up proof on p2 cannot bypass 45s expiry.
            Mockito.when(base.getPartitions()).thenReturn(List.of(p1, p2));
            OlapTableStream sSlice = mockCloudStream(602L, "s_slice", base, baseInfo, false);
            Mockito.when(db.getTable(602L)).thenReturn(Optional.of(sSlice));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(602L))));
            StreamPendingAgeTracker sliceTracker = new StreamPendingAgeTracker();
            AtomicInteger sliceAllowance = new AtomicInteger();
            AtomicBoolean p2Write = new AtomicBoolean(false);
            long p2FreshWrite = TSOTimestamp.composePhysicalTimestamp(158_000L);
            OlapStreamMonitorCollector.CloudStateFetcher sliceFetcher = req -> {
                if (sliceAllowance.getAndDecrement() <= 0) {
                    throw new CloudTableStreamReadStateHelper.MetaServiceStatusException(
                            Cloud.MetaServiceCode.MAX_QPS_LIMIT, "rate limited");
                }
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                Long partId = req.get(id).iterator().next();
                long endTso = (partId == 20L && p2Write.get()) ? p2FreshWrite : baseOffset;
                return Map.of(id, Map.of(partId, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(partId)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(baseOffset).setEndTso(endTso).setVisibleVersion(2).build()));
            };
            // Round 0 (100s): p1 and p2 caught up.
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(100_000L), 100_000L,
                    TSOTimestamp.composePhysicalTimestamp(100_000L)));
            sliceAllowance.set(2);
            Assertions.assertEquals(0.0, OlapStreamMonitorCollector.collect(
                    env, 100_000L, sliceTracker, Map.of(), sliceFetcher).get(0).pendingAgeSeconds(), 1e-6);
            // Round 1 (115s): p1 fetched, p2 throttled -> saves {p1 @ 115s}.
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(115_000L), 115_000L,
                    TSOTimestamp.composePhysicalTimestamp(115_000L)));
            sliceAllowance.set(1);
            OlapStreamMonitorCollector.collect(env, 115_000L, sliceTracker, Map.of(), sliceFetcher);
            // Round 2 (160s): {p1 @ 115s} is still fresh (45s <= 45s), p2 fetched at 160s (60s > 45s since 100s) -> -1.
            p2Write.set(true);
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(160_000L), 160_000L,
                    TSOTimestamp.composePhysicalTimestamp(160_000L)));
            sliceAllowance.set(1);
            StreamHealth sliceDone = OlapStreamMonitorCollector.collect(
                    env, 160_000L, sliceTracker, Map.of(), sliceFetcher).get(0);
            Assertions.assertTrue(sliceDone.sampledSuccessfully());
            Assertions.assertEquals(-1.0, sliceDone.pendingAgeSeconds(), 1e-6);

            // 3. F-02: Two 3-slice streams (A=603, B=604) with 1 permit/round finish consecutively without livelock.
            Mockito.when(base.getPartitions()).thenReturn(List.of(p1, p2, p3));
            OlapTableStream s3A = mockCloudStream(603L, "s3_a", base, baseInfo, false);
            OlapTableStream s3B = mockCloudStream(604L, "s3_b", base, baseInfo, false);
            Mockito.when(db.getTable(603L)).thenReturn(Optional.of(s3A));
            Mockito.when(db.getTable(604L)).thenReturn(Optional.of(s3B));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(603L, 604L))));
            StreamPendingAgeTracker rot3Tracker = new StreamPendingAgeTracker();
            AtomicInteger rot3Allowance = new AtomicInteger();
            OlapStreamMonitorCollector.CloudStateFetcher rot3Fetcher = req -> {
                if (rot3Allowance.getAndDecrement() <= 0) {
                    throw new CloudTableStreamReadStateHelper.MetaServiceStatusException(
                            Cloud.MetaServiceCode.MAX_QPS_LIMIT, "rate limited");
                }
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                Long partId = req.get(id).iterator().next();
                return Map.of(id, Map.of(partId, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(partId)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(baseOffset).setEndTso(baseOffset).setVisibleVersion(2).build()));
            };
            Map<Long, StreamHealth> rot3Prev = Map.of();
            for (int r = 0; r < 6; r++) {
                long t = 100_000L + r * 15_000L;
                long ref = TSOTimestamp.composePhysicalTimestamp(t);
                Mockito.when(tsoService.getStatusSnapshot())
                        .thenReturn(new TSOService.TSOStatusSnapshot(true, ref, t, ref));
                rot3Allowance.set(1);
                rot3Prev = toMap(OlapStreamMonitorCollector.collect(env, t, rot3Tracker, rot3Prev, rot3Fetcher));
                if (r == 2) {
                    Assertions.assertTrue(rot3Prev.get(603L).sampledSuccessfully());
                    Assertions.assertFalse(rot3Prev.get(604L).sampledSuccessfully());
                }
            }
            Assertions.assertTrue(rot3Prev.get(603L).sampledSuccessfully());
            Assertions.assertTrue(rot3Prev.get(604L).sampledSuccessfully());

            // 4. Multi-stream expired-partial rotation: an unfinishable 5-slice stream rotates to a small stream
            // once its partial expires past 45s instead of hogging startOffset forever.
            Partition p4 = Mockito.mock(Partition.class);
            Partition p5 = Mockito.mock(Partition.class);
            Mockito.when(p4.getId()).thenReturn(40L);
            Mockito.when(p5.getId()).thenReturn(50L);
            OlapTable wideBase = Mockito.mock(OlapTable.class);
            Mockito.when(wideBase.getId()).thenReturn(51L);
            Mockito.when(wideBase.hasChangelog()).thenReturn(true);
            Mockito.when(wideBase.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
            Mockito.when(wideBase.getPartitions()).thenReturn(List.of(p1, p2, p3, p4, p5));
            OlapTable smallBase = Mockito.mock(OlapTable.class);
            Mockito.when(smallBase.getId()).thenReturn(52L);
            Mockito.when(smallBase.hasChangelog()).thenReturn(true);
            Mockito.when(smallBase.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
            Mockito.when(smallBase.getPartitions()).thenReturn(List.of(p1));
            OlapTableStream sWide5 = mockCloudStream(605L, "s_wide5", wideBase, baseInfo, false);
            OlapTableStream sSmall = mockCloudStream(606L, "s_small", smallBase, baseInfo, false);
            Mockito.when(db.getTable(605L)).thenReturn(Optional.of(sWide5));
            Mockito.when(db.getTable(606L)).thenReturn(Optional.of(sSmall));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(605L, 606L))));
            StreamPendingAgeTracker expRotTracker = new StreamPendingAgeTracker();
            Map<Long, StreamHealth> expRotRes = Map.of();
            for (int r = 0; r < 6; r++) {
                long t = 100_000L + r * 15_000L;
                long ref = TSOTimestamp.composePhysicalTimestamp(t);
                Mockito.when(tsoService.getStatusSnapshot())
                        .thenReturn(new TSOService.TSOStatusSnapshot(true, ref, t, ref));
                rot3Allowance.set(1);
                expRotRes = toMap(OlapStreamMonitorCollector.collect(env, t, expRotTracker, expRotRes, rot3Fetcher));
            }
            // Round 4 (t=160s) discards expired 605 partial and rotates nextCloudStreamIndex to 606 (index 1);
            // Round 5 (t=175s) completes 606 cleanly.
            Assertions.assertTrue(expRotRes.get(606L).sampledSuccessfully());

            // 5. Fallback non-outage failure + MAX_QPS_LIMIT skips failedStreams (non-zero index 1) for resumeAtStream.
            Config.cloud_table_stream_create_partition_batch_size = 3;
            OlapTableStream sOk = mockCloudStream(701L, "s_ok", smallBase, baseInfo, false);
            OlapTableStream sFail = mockCloudStream(702L, "s_fail", smallBase, baseInfo, false);
            OlapTableStream sRate = mockCloudStream(703L, "s_rate", smallBase, baseInfo, false);
            Mockito.when(db.getTable(701L)).thenReturn(Optional.of(sOk));
            Mockito.when(db.getTable(702L)).thenReturn(Optional.of(sFail));
            Mockito.when(db.getTable(703L)).thenReturn(Optional.of(sRate));
            Mockito.when(manager.copyDbStreamMap())
                    .thenReturn(Map.of(1L, new LinkedHashSet<>(List.of(701L, 702L, 703L))));
            StreamPendingAgeTracker fallbackTracker = new StreamPendingAgeTracker();
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(new TSOService.TSOStatusSnapshot(true,
                    TSOTimestamp.composePhysicalTimestamp(200_000L), 200_000L,
                    TSOTimestamp.composePhysicalTimestamp(200_000L)));
            OlapStreamMonitorCollector.collect(env, 200_000L, fallbackTracker, Map.of(), req -> {
                if (req.size() > 1) {
                    throw new UserException("batch logic error");
                }
                Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                if (id.getStreamId() == 701L) {
                    return Map.of(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                            .setPartitionId(10L)
                            .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                            .setOffsetTso(baseOffset).setEndTso(baseOffset).setVisibleVersion(2).build()));
                }
                if (id.getStreamId() == 702L) {
                    throw new UserException("stream 702 non-outage error");
                }
                throw new CloudTableStreamReadStateHelper.MetaServiceStatusException(
                        Cloud.MetaServiceCode.MAX_QPS_LIMIT, "rate limited on 703");
            });
            Assertions.assertEquals(2, fallbackTracker.getNextCloudStreamIndex());
        } finally {
            Config.cloud_unique_id = previousCloudId;
            Config.cloud_table_stream_create_partition_batch_size = previousBatchSize;
            Config.changelog_monitor_snapshot_expire_seconds = previousExpire;
        }
    }

    private static OlapTableStream mockCloudStream(long id, String name, OlapTable base,
            TableStreamBaseTableInfo baseInfo, boolean disabled) {
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        Mockito.when(stream.getId()).thenReturn(id);
        Mockito.when(stream.getName()).thenReturn(name);
        Mockito.when(stream.isDisabled()).thenReturn(disabled);
        Mockito.when(stream.getBaseTableNullableQuiet()).thenReturn(base);
        Mockito.when(stream.getBaseTableInfo()).thenReturn(baseInfo);
        Mockito.when(stream.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        return stream;
    }

    private static Map<Long, StreamHealth> toMap(List<StreamHealth> list) {
        Map<Long, StreamHealth> map = new HashMap<>();
        for (StreamHealth h : list) {
            map.put(h.streamId(), h);
        }
        return map;
    }
}
