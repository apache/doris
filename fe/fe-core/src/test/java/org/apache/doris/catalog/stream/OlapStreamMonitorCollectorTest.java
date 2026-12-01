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
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Status;
import org.apache.doris.changelog.ChangelogMonitorSnapshot.StreamHealth;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

class OlapStreamMonitorCollectorTest {
    @Test
    void collectsLocalStreamsAcrossPartitionsAndDetectsExpiration() {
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
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);

        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(tsoService.getStatusSnapshot())
                .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso, nowMs, refTso));
        Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, Set.of(100L)));
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getFullName()).thenReturn("sales");
        Mockito.when(db.getTable(100L)).thenReturn(Optional.of(stream));

        Mockito.when(stream.readLockIfExist()).thenReturn(true);
        Mockito.when(stream.getName()).thenReturn("orders_stream");
        Mockito.when(stream.getId()).thenReturn(100L);
        Mockito.when(stream.getBaseTableNullable()).thenReturn(baseTable);
        Mockito.when(baseTable.readLockIfExist()).thenReturn(true);
        Mockito.when(baseTable.hasChangelog()).thenReturn(true);
        Mockito.when(baseTable.hasChangelogTtl()).thenReturn(true);
        ChangelogConfig changelogConfig = new ChangelogConfig(true, 60L, false);
        Mockito.when(baseTable.getChangelogConfig()).thenReturn(changelogConfig);
        Mockito.when(baseTable.getPartitions()).thenReturn(List.of(p1, p2));

        Mockito.when(p1.getId()).thenReturn(10L);
        Mockito.when(p1.getName()).thenReturn("p1");
        Mockito.when(p1.hasData()).thenReturn(true);
        Mockito.when(p1.getTso()).thenReturn(recentWrite);
        Mockito.when(stream.getPartitionState(10L)).thenReturn(PartitionStreamState.initial().atOffset(recentWrite));

        Mockito.when(p2.getId()).thenReturn(20L);
        Mockito.when(p2.getName()).thenReturn("p2");
        Mockito.when(p2.hasData()).thenReturn(true);
        Mockito.when(p2.getTso()).thenReturn(recentWrite);
        Mockito.when(stream.getPartitionState(20L)).thenReturn(PartitionStreamState.initial().atOffset(oldOffset));

        String previousCloudId = Config.cloud_unique_id;
        try {
            Config.cloud_unique_id = "";
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
            List<StreamHealth> result = OlapStreamMonitorCollector.collect(env, nowMs, tracker, Map.of());
            Assertions.assertEquals(1, result.size());
            StreamHealth health = result.get(0);
            Assertions.assertTrue(health.sampledSuccessfully());
            Assertions.assertEquals(nowMs, health.sampleTimeMs());
            Assertions.assertEquals(10.0, health.pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(Status.CANNOT_RESUME, health.resumeResult().status());
            Assertions.assertEquals(Reason.TTL_EXPIRED, health.resumeResult().reason());
            Assertions.assertEquals(0.0, health.partitions().get(10L).pendingAgeSeconds(), 1e-6);
            Assertions.assertEquals(10.0, health.partitions().get(20L).pendingAgeSeconds(), 1e-6);
        } finally {
            Config.cloud_unique_id = previousCloudId;
        }
    }

    @Test
    void isolatesSingleCloudStreamFailureAndPreservesPreviousSampleTime() {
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
        Partition p1 = Mockito.mock(Partition.class);

        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(tsoService.getStatusSnapshot())
                .thenReturn(new TSOService.TSOStatusSnapshot(true, refTso, t2, refTso));
        Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, Set.of(101L, 102L)));
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getFullName()).thenReturn("sales");
        Mockito.when(db.getTable(101L)).thenReturn(Optional.of(s1));
        Mockito.when(db.getTable(102L)).thenReturn(Optional.of(s2));

        TableStreamBaseTableInfo baseInfo = Mockito.mock(TableStreamBaseTableInfo.class);
        Mockito.when(baseInfo.getDbId()).thenReturn(1L);
        Mockito.when(baseInfo.getTableId()).thenReturn(50L);

        for (OlapTableStream s : List.of(s1, s2)) {
            Mockito.when(s.readLockIfExist()).thenReturn(true);
            Mockito.when(s.getBaseTableNullable()).thenReturn(baseTable);
            Mockito.when(s.getBaseTableInfo()).thenReturn(baseInfo);
        }
        Mockito.when(s1.getId()).thenReturn(101L);
        Mockito.when(s1.getName()).thenReturn("s_ok");
        Mockito.when(s2.getId()).thenReturn(102L);
        Mockito.when(s2.getName()).thenReturn("s_bad");

        Mockito.when(baseTable.readLockIfExist()).thenReturn(true);
        Mockito.when(baseTable.hasChangelog()).thenReturn(true);
        Mockito.when(baseTable.hasChangelogTtl()).thenReturn(false);
        Mockito.when(baseTable.getPartitions()).thenReturn(List.of(p1));
        Mockito.when(p1.getId()).thenReturn(10L);
        Mockito.when(p1.getName()).thenReturn("p1");

        String previousCloudId = Config.cloud_unique_id;
        try {
            Config.cloud_unique_id = "cloud_ut";
            StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();

            // Round 1: batch succeeds for both streams.
            AtomicInteger rpcCount = new AtomicInteger();
            List<StreamHealth> round1 = OlapStreamMonitorCollector.collect(env, t1, tracker, Map.of(),
                    req -> {
                        rpcCount.incrementAndGet();
                        Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> resp =
                                new HashMap<>();
                        for (Cloud.TableStreamIdentityPB id : req.keySet()) {
                            resp.put(id, Map.of(10L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                    .setPartitionId(10L)
                                    .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                    .setOffsetTso(writeTso)
                                    .setEndTso(writeTso)
                                    .setVisibleVersion(2)
                                    .build()));
                        }
                        return resp;
                    });
            Assertions.assertEquals(1, rpcCount.get());
            Map<Long, StreamHealth> prevMap = new HashMap<>();
            round1.forEach(h -> prevMap.put(h.streamId(), h));
            Assertions.assertEquals(t1, prevMap.get(101L).sampleTimeMs());
            Assertions.assertEquals(t1, prevMap.get(102L).sampleTimeMs());

            // Round 2: batch fails, per-stream retry succeeds for 101 and fails for 102.
            List<StreamHealth> round2 = OlapStreamMonitorCollector.collect(env, t2, tracker, prevMap,
                    req -> {
                        if (req.size() > 1) {
                            throw new UserException("batch failed");
                        }
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        if (id.getStreamId() == 102L) {
                            throw new UserException("single stream failed");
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
            // Failing stream retains its previous successful sampleTimeMs (t1), NOT t2.
            Assertions.assertEquals(t1, r2Map.get(102L).sampleTimeMs());
            Assertions.assertTrue(r2Map.get(102L).sampledSuccessfully());

            // Failing stream with no prior sample reports sampledSuccessfully=false and -1.
            List<StreamHealth> coldFail = OlapStreamMonitorCollector.collect(env, t2, new StreamPendingAgeTracker(),
                    Map.of(), req -> {
                        throw new UserException("ms down");
                    });
            Assertions.assertEquals(2, coldFail.size());
            Assertions.assertTrue(coldFail.stream().noneMatch(StreamHealth::sampledSuccessfully));
            Assertions.assertTrue(coldFail.stream().allMatch(h -> h.pendingAgeSeconds() == -1.0
                    && h.resumeResult().status() == Status.UNKNOWN));
        } finally {
            Config.cloud_unique_id = previousCloudId;
        }
    }
}
