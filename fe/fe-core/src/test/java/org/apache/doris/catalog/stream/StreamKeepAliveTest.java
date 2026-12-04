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
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionKeepAlive;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.CloudTableStreamReadStateHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.EditLog.EditLogItem;
import org.apache.doris.persist.TableStreamCleanupInfo;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

public class StreamKeepAliveTest {

    @Test
    public void testEffectiveOffsetAndWrapperKeepAliveInLocalAndCloudModes() {
        long oldOffset = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long keepAliveTso = TSOTimestamp.composePhysicalTimestamp(150_000L);
        long otherOffset = TSOTimestamp.composePhysicalTimestamp(120_000L);

        Assertions.assertEquals(oldOffset, OlapTableStream.effectiveOffset(oldOffset, null));
        Assertions.assertEquals(keepAliveTso,
                OlapTableStream.effectiveOffset(oldOffset, new PartitionKeepAlive(oldOffset, keepAliveTso)));
        // Mismatched offset leaves keepAlive unused.
        Assertions.assertEquals(otherOffset,
                OlapTableStream.effectiveOffset(otherOffset, new PartitionKeepAlive(oldOffset, keepAliveTso)));
        // Older keepAlive never regresses effectiveOffset.
        Assertions.assertEquals(otherOffset,
                OlapTableStream.effectiveOffset(otherOffset, new PartitionKeepAlive(otherOffset, oldOffset)));

        // Gson round-trip preserves keepAlive and defaults absent legacy field to null.
        PartitionStreamState withKa = PartitionStreamState.initial().atOffset(oldOffset)
                .withKeepAlive(new PartitionKeepAlive(oldOffset, keepAliveTso));
        PartitionStreamState restored = GsonUtils.GSON.fromJson(
                GsonUtils.GSON.toJson(withKa), PartitionStreamState.class);
        Assertions.assertEquals(withKa, restored);
        PartitionStreamState legacy = GsonUtils.GSON.fromJson("{\"o\":" + oldOffset + ",\"ct\":-1}",
                PartitionStreamState.class);
        Assertions.assertNull(legacy.getKeepAlive());

        // Wrapper exposes keepAliveTso only when outputRange.first matches keepAlive.offset (Local & Cloud).
        Database db = Mockito.mock(Database.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(db.getId()).thenReturn(1L);
        Mockito.when(db.getFullName()).thenReturn("test_db");
        Mockito.when(db.getCatalog()).thenReturn(catalog);

        OlapTable base = Mockito.mock(OlapTable.class);
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);
        Mockito.when(base.getId()).thenReturn(10L);
        Mockito.when(base.getDatabase()).thenReturn(db);
        Mockito.when(base.getQualifiedDbName()).thenReturn("test_db");
        Mockito.when(base.getKeysType()).thenReturn(KeysType.UNIQUE_KEYS);
        Mockito.when(base.getPartitionInfo()).thenReturn(new PartitionInfo());
        Mockito.when(base.getDefaultDistributionInfo()).thenReturn(Mockito.mock(DistributionInfo.class));
        Mockito.when(base.getPartition(101L)).thenReturn(p1);
        Mockito.when(base.getPartition(102L)).thenReturn(p2);
        Mockito.when(p1.hasData()).thenReturn(true);
        Mockito.when(p1.getTso()).thenReturn(TSOTimestamp.composePhysicalTimestamp(160_000L));
        Mockito.when(p2.hasData()).thenReturn(true);
        Mockito.when(p2.getTso()).thenReturn(TSOTimestamp.composePhysicalTimestamp(160_000L));

        OlapTableStream stream = new OlapTableStream(20L, "s1", base);
        stream.writeLock();
        try {
            stream.unprotectedKeepAlive(Map.of(101L, oldOffset, 102L, oldOffset), keepAliveTso);
            // Set p1 at oldOffset (matches keepAlive) and p2 at otherOffset (mismatches keepAlive).
            OlapTableStreamUpdate update = new OlapTableStreamUpdate(Map.of(
                    101L, new OlapTableStreamUpdate.PartitionUpdate(null,
                            PartitionStreamState.initial().atOffset(oldOffset)
                                    .withKeepAlive(new PartitionKeepAlive(oldOffset, keepAliveTso))),
                    102L, new OlapTableStreamUpdate.PartitionUpdate(null,
                            PartitionStreamState.initial().atOffset(otherOffset)
                                    .withKeepAlive(new PartitionKeepAlive(oldOffset, keepAliveTso)))));
            stream.unprotectedUpdateStreamUpdate(update, 100L);
        } finally {
            stream.writeUnlock();
        }

        OlapTableStreamWrapper localWrapper = new OlapTableStreamWrapper(stream, base, List.of(101L, 102L));
        Assertions.assertEquals(keepAliveTso, localWrapper.getKeepAliveTso(101L));
        Assertions.assertNull(localWrapper.getKeepAliveTso(102L));

        // Cloud installCloudReadStates updates outputRange from MetaService while preserving captured keepAlives.
        OlapTableStreamWrapper cloudWrapper = new OlapTableStreamWrapper(stream, base, List.of(101L, 102L));
        cloudWrapper.installCloudReadStates(Map.of(
                101L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(101L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(oldOffset)
                        .setEndTso(TSOTimestamp.composePhysicalTimestamp(160_000L))
                        .setVisibleVersion(2)
                        .build(),
                102L, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                        .setPartitionId(102L)
                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                        .setOffsetTso(otherOffset)
                        .setEndTso(TSOTimestamp.composePhysicalTimestamp(160_000L))
                        .setVisibleVersion(2)
                        .build()));
        Assertions.assertEquals(keepAliveTso, cloudWrapper.getKeepAliveTso(101L));
        Assertions.assertNull(cloudWrapper.getKeepAliveTso(102L));
    }

    @Test
    public void testLocalKeepAliveConditionsAndReplay() {
        long oldOffset = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long freshOffset = TSOTimestamp.composePhysicalTimestamp(190_000L);
        long nowTso = TSOTimestamp.composePhysicalTimestamp(200_000L); // TTL=60s -> renewCutoff=170_000ms

        Database db = Mockito.mock(Database.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(db.getId()).thenReturn(1L);
        Mockito.when(db.getFullName()).thenReturn("test_db");
        Mockito.when(db.getCatalog()).thenReturn(catalog);

        OlapTable base = Mockito.mock(OlapTable.class);
        Mockito.when(base.getId()).thenReturn(10L);
        Mockito.when(base.getName()).thenReturn("base_t");
        Mockito.when(base.getDatabase()).thenReturn(db);
        Mockito.when(base.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(base.hasChangelogTtl()).thenReturn(true);
        Mockito.when(base.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));

        // p1: idle past ttl/2 -> MUST be kept alive.
        // p2: has new visible write (tso > offset) -> skipped.
        // p3: has unpublished committed txn (nextVersion > visibleVersion + 1) -> skipped.
        // p4: fresh offset within ttl/2 -> skipped.
        Partition p1 = mockPartition(101L, oldOffset, 2L, 3L);
        Partition p2 = mockPartition(102L, nowTso, 3L, 4L);
        Partition p3 = mockPartition(103L, oldOffset, 2L, 4L);
        Partition p4 = mockPartition(104L, freshOffset, 2L, 3L);
        Mockito.when(base.getPartition(101L)).thenReturn(p1);
        Mockito.when(base.getPartition(102L)).thenReturn(p2);
        Mockito.when(base.getPartition(103L)).thenReturn(p3);
        Mockito.when(base.getPartition(104L)).thenReturn(p4);

        OlapTableStream stream = Mockito.spy(new OlapTableStream(20L, "s1", base));
        Mockito.doReturn(base).when(stream).getBaseTableNullable();
        Mockito.doReturn(db).when(stream).getDatabase();
        stream.writeLock();
        try {
            OlapTableStreamUpdate init = new OlapTableStreamUpdate(Map.of(
                    101L, new OlapTableStreamUpdate.PartitionUpdate(null,
                            PartitionStreamState.initial().atOffset(oldOffset)),
                    102L, new OlapTableStreamUpdate.PartitionUpdate(null,
                            PartitionStreamState.initial().atOffset(oldOffset)),
                    103L, new OlapTableStreamUpdate.PartitionUpdate(null,
                            PartitionStreamState.initial().atOffset(oldOffset)),
                    104L, new OlapTableStreamUpdate.PartitionUpdate(null,
                            PartitionStreamState.initial().atOffset(freshOffset))));
            stream.unprotectedUpdateStreamUpdate(init, 1L);
        } finally {
            stream.writeUnlock();
        }

        Env env = Mockito.mock(Env.class);
        TSOService tsoService = Mockito.mock(TSOService.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        EditLogItem editLogItem = Mockito.mock(EditLogItem.class);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(tsoService.getStatusSnapshot())
                .thenReturn(new TSOService.TSOStatusSnapshot(true, nowTso, 200_000L, nowTso));
        ArgumentCaptor<TableStreamCleanupInfo> infoCaptor = ArgumentCaptor.forClass(TableStreamCleanupInfo.class);
        Mockito.when(editLog.logTableStreamCleanup(infoCaptor.capture())).thenReturn(editLogItem);

        TableStreamManager mgr = new TableStreamManager();
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedEnv.when(Env::getCurrentInternalCatalog).thenReturn(catalog);

            Optional<EditLogItem> result = mgr.keepAliveIdlePartitions(stream);
            Assertions.assertTrue(result.isPresent());
            Assertions.assertEquals(new PartitionKeepAlive(oldOffset, nowTso), stream.getKeepAlive(101L));
            Assertions.assertNull(stream.getKeepAlive(102L));
            Assertions.assertNull(stream.getKeepAlive(103L));
            Assertions.assertNull(stream.getKeepAlive(104L));

            // Replay into a fresh follower stream restores the exact keepAlive entry.
            OlapTableStream followerStream = new OlapTableStream(20L, "s1", base);
            Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
            Mockito.when(db.getTable(20L)).thenReturn(Optional.of(followerStream));
            TableStreamCleanupInfo replayed = GsonUtils.GSON.fromJson(
                    GsonUtils.GSON.toJson(infoCaptor.getValue()), TableStreamCleanupInfo.class);
            mgr.replayTableStreamCleanup(replayed);
            Assertions.assertEquals(new PartitionKeepAlive(oldOffset, nowTso), followerStream.getKeepAlive(101L));
        }
    }

    @Test
    public void testCloudKeepAliveFencesOnceBeforeBatchReadsAndSlicesWideStreams() throws Exception {
        long oldOffset = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long committedTso = TSOTimestamp.composePhysicalTimestamp(200_000L);

        Database db = Mockito.mock(Database.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(db.getId()).thenReturn(1L);
        Mockito.when(db.getFullName()).thenReturn("test_db");
        Mockito.when(db.getCatalog()).thenReturn(catalog);

        OlapTable base = Mockito.mock(OlapTable.class);
        Mockito.when(base.getId()).thenReturn(10L);
        Mockito.when(base.getName()).thenReturn("base_t");
        Mockito.when(base.getDatabase()).thenReturn(db);
        Mockito.when(base.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(base.hasChangelogTtl()).thenReturn(true);
        Mockito.when(base.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
        Mockito.when(base.getPartitionIds()).thenReturn(List.of(101L, 102L, 103L));

        OlapTableStream stream = Mockito.spy(new OlapTableStream(20L, "s_cloud", base));
        Mockito.doReturn(base).when(stream).getBaseTableNullable();
        Mockito.doReturn(db).when(stream).getDatabase();

        Env env = Mockito.mock(Env.class);
        TSOService tsoService = Mockito.mock(TSOService.class);
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        EditLogItem editLogItem = Mockito.mock(EditLogItem.class);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(env.getGlobalTransactionMgr()).thenReturn(txnMgr);
        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(tsoService.getStatusSnapshot())
                .thenReturn(new TSOService.TSOStatusSnapshot(true, committedTso, 200_000L, committedTso));
        Mockito.when(txnMgr.advanceTsoFence(committedTso)).thenReturn(committedTso);
        Mockito.when(editLog.logTableStreamCleanup(Mockito.any())).thenReturn(editLogItem);

        TableStreamManager mgr = new TableStreamManager();
        AtomicInteger readCalls = new AtomicInteger();
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<CloudTableStreamReadStateHelper> mockedHelper =
                        Mockito.mockStatic(CloudTableStreamReadStateHelper.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedHelper.when(() -> CloudTableStreamReadStateHelper.getReadStates(Mockito.any()))
                    .thenAnswer(inv -> {
                        readCalls.incrementAndGet();
                        @SuppressWarnings("unchecked")
                        Map<Cloud.TableStreamIdentityPB, Set<Long>> req = inv.getArgument(0);
                        Cloud.TableStreamIdentityPB id = req.keySet().iterator().next();
                        Map<Long, Cloud.TableStreamPartitionReadStatePB> states = new java.util.HashMap<>();
                        for (Long pid : req.get(id)) {
                            if (pid == 102L) {
                                // Lagging partition must be skipped.
                                states.put(pid, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                        .setPartitionId(pid)
                                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                        .setOffsetTso(oldOffset)
                                        .setEndTso(committedTso)
                                        .setVisibleVersion(3)
                                        .build());
                            } else {
                                states.put(pid, Cloud.TableStreamPartitionReadStatePB.newBuilder()
                                        .setPartitionId(pid)
                                        .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                                        .setOffsetTso(oldOffset)
                                        .setEndTso(oldOffset)
                                        .setVisibleVersion(2)
                                        .build());
                            }
                        }
                        return Map.of(id, states);
                    });

            // batchPartitions=2 slices the 3-partition stream into 2 RPCs while fencing MetaService only once.
            List<EditLogItem> items = mgr.keepAliveIdleCloudPartitions(List.of(stream), 2);
            Assertions.assertEquals(2, readCalls.get());
            Assertions.assertEquals(2, items.size());
            InOrder order = Mockito.inOrder(txnMgr, editLog);
            order.verify(txnMgr, Mockito.times(1)).advanceTsoFence(committedTso);
            order.verify(editLog, Mockito.times(2)).logTableStreamCleanup(Mockito.any());
            Assertions.assertEquals(new PartitionKeepAlive(oldOffset, committedTso), stream.getKeepAlive(101L));
            Assertions.assertNull(stream.getKeepAlive(102L));
            Assertions.assertEquals(new PartitionKeepAlive(oldOffset, committedTso), stream.getKeepAlive(103L));

            // When advanceTsoFence fails, no readStates RPC is issued and nothing is recorded.
            Mockito.when(txnMgr.advanceTsoFence(committedTso)).thenThrow(new UserException("fence failed"));
            readCalls.set(0);
            Assertions.assertTrue(mgr.keepAliveIdleCloudPartitions(List.of(stream), 2).isEmpty());
            Assertions.assertEquals(0, readCalls.get());
        }
    }

    @Test
    public void testDaemonWaitsForTsoInitAndEnumeratesAllStreamsDirectly() {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        TableStreamManager mgr = Mockito.mock(TableStreamManager.class);
        TSOService tsoService = Mockito.mock(TSOService.class);
        Database db = Mockito.mock(Database.class);
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);

        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(env.getTableStreamManager()).thenReturn(mgr);
        Mockito.when(mgr.copyDbStreamMap()).thenReturn(Map.of(1L, Set.of(20L)));
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getTable(20L)).thenReturn(Optional.of(stream));
        Mockito.when(mgr.keepAliveIdlePartitions(stream)).thenReturn(Optional.empty());

        boolean prevEnabled = Config.enable_stream_keepalive;
        boolean prevStreamEnabled = Config.enable_table_stream;
        int prevInterval = Config.stream_keepalive_interval_second;
        String prevCloud = Config.cloud_unique_id;
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Config.enable_table_stream = true;
            Config.enable_stream_keepalive = true;
            Config.stream_keepalive_interval_second = 600;
            Config.cloud_unique_id = "";
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedEnv.when(Env::getCurrentInternalCatalog).thenReturn(catalog);

            StreamKeepAliveDaemon daemon = new StreamKeepAliveDaemon();
            // TSO uninitialized -> skips without advancing lastRoundMs.
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(false, 0L, 0L, 0L));
            daemon.runAfterCatalogReady();
            Mockito.verify(mgr, Mockito.never()).keepAliveIdlePartitions(Mockito.any());

            // TSO initialized -> runs immediately on the first check, and does not run again before interval.
            long tso = TSOTimestamp.composePhysicalTimestamp(200_000L);
            Mockito.when(tsoService.getStatusSnapshot())
                    .thenReturn(new TSOService.TSOStatusSnapshot(true, tso, 200_000L, tso));
            daemon.runAfterCatalogReady();
            Mockito.verify(mgr, Mockito.times(1)).keepAliveIdlePartitions(stream);

            daemon.runAfterCatalogReady();
            Mockito.verify(mgr, Mockito.times(1)).keepAliveIdlePartitions(stream);
        } finally {
            Config.enable_stream_keepalive = prevEnabled;
            Config.enable_table_stream = prevStreamEnabled;
            Config.stream_keepalive_interval_second = prevInterval;
            Config.cloud_unique_id = prevCloud;
        }
    }

    @Test
    public void testCloudPerTableSafeTsoAndBatchIsolationAndMinTtlGuard() throws Exception {
        long oldOffset = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long globalCommittedTso = TSOTimestamp.composePhysicalTimestamp(105_000L); // stalled unrelated table
        long currentTso = TSOTimestamp.composePhysicalTimestamp(200_000L);

        Database db = Mockito.mock(Database.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(db.getId()).thenReturn(1L);
        Mockito.when(db.getCatalog()).thenReturn(catalog);

        OlapTable base1 = Mockito.mock(OlapTable.class);
        Mockito.when(base1.getId()).thenReturn(11L);
        Mockito.when(base1.getDatabase()).thenReturn(db);
        Mockito.when(base1.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(base1.hasChangelogTtl()).thenReturn(true);
        Mockito.when(base1.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
        Mockito.when(base1.getPartitionIds()).thenReturn(List.of(101L));

        OlapTable base2 = Mockito.mock(OlapTable.class);
        Mockito.when(base2.getId()).thenReturn(12L);
        Mockito.when(base2.getDatabase()).thenReturn(db);
        Mockito.when(base2.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(base2.hasChangelogTtl()).thenReturn(true);
        Mockito.when(base2.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
        Mockito.when(base2.getPartitionIds()).thenReturn(List.of(201L));

        OlapTable sub2sTtlBase = Mockito.mock(OlapTable.class);
        Mockito.when(sub2sTtlBase.getId()).thenReturn(13L);
        Mockito.when(sub2sTtlBase.getDatabase()).thenReturn(db);
        Mockito.when(sub2sTtlBase.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(sub2sTtlBase.hasChangelogTtl()).thenReturn(true);
        Mockito.when(sub2sTtlBase.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 1L, false));
        Mockito.when(sub2sTtlBase.getPartitionIds()).thenReturn(List.of(301L));

        OlapTableStream healthySpy = Mockito.spy(new OlapTableStream(21L, "s_healthy", base1));
        Mockito.doReturn(base1).when(healthySpy).getBaseTableNullable();
        Mockito.doReturn(db).when(healthySpy).getDatabase();

        OlapTableStream droppedSpy = Mockito.spy(new OlapTableStream(22L, "s_dropped", base2));
        Mockito.doReturn(base2).when(droppedSpy).getBaseTableNullable();
        Mockito.doReturn(db).when(droppedSpy).getDatabase();

        OlapTableStream shortTtlSpy = Mockito.spy(new OlapTableStream(23L, "s_short_ttl", sub2sTtlBase));
        Mockito.doReturn(sub2sTtlBase).when(shortTtlSpy).getBaseTableNullable();
        Mockito.doReturn(db).when(shortTtlSpy).getDatabase();

        Env env = Mockito.mock(Env.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        TSOService tsoService = Mockito.mock(TSOService.class);
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        EditLogItem editLogItem = Mockito.mock(EditLogItem.class);

        Mockito.when(env.getEditLog()).thenReturn(editLog);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(env.getGlobalTransactionMgr()).thenReturn(txnMgr);
        Mockito.when(editLog.logTableStreamCleanup(Mockito.any())).thenReturn(editLogItem);
        Mockito.when(tsoService.getStatusSnapshot())
                .thenReturn(new TSOService.TSOStatusSnapshot(true, currentTso, 200_000L, globalCommittedTso));
        Mockito.when(tsoService.getLiveCommittedTsos(Mockito.anySet()))
                .thenReturn(Map.of(Pair.of(1L, 11L), currentTso, Pair.of(1L, 12L), currentTso));
        Mockito.when(txnMgr.advanceTsoFence(globalCommittedTso)).thenReturn(globalCommittedTso);

        Cloud.TableStreamIdentityPB healthyId = Cloud.TableStreamIdentityPB.newBuilder()
                .setBaseDbId(1L).setBaseTableId(11L).setStreamDbId(1L).setStreamId(21L).build();
        Cloud.TableStreamIdentityPB droppedId = Cloud.TableStreamIdentityPB.newBuilder()
                .setBaseDbId(1L).setBaseTableId(12L).setStreamDbId(1L).setStreamId(22L).build();
        Cloud.TableStreamPartitionReadStatePB idleState = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                .setOffsetTso(oldOffset).setEndTso(oldOffset).build();

        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<CloudTableStreamReadStateHelper> mockedCloud =
                        Mockito.mockStatic(CloudTableStreamReadStateHelper.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            AtomicInteger transportCalls = new AtomicInteger();
            mockedCloud.when(() -> CloudTableStreamReadStateHelper.getReadStates(Mockito.anyMap()))
                    .thenAnswer(inv -> {
                        Map<Cloud.TableStreamIdentityPB, Set<Long>> req = inv.getArgument(0);
                        if (req.containsKey(droppedId)) {
                            throw new CloudTableStreamReadStateHelper.MetaServiceStatusException(
                                    Cloud.MetaServiceCode.VERSION_NOT_FOUND, "stream binding recycled");
                        }
                        return Map.of(healthyId, Map.of(101L, idleState));
                    });

            TableStreamManager mgr = new TableStreamManager();
            List<EditLogItem> items = mgr.keepAliveIdleCloudPartitions(
                    List.of(healthySpy, droppedSpy, shortTtlSpy), 10);
            // Batch failed due to binding-specific error on droppedSpy, isolated per stream: healthySpy still
            // renewed to currentTso (not capped at stalled globalCommittedTso), while shortTtlSpy (ttl=1s) skipped.
            Assertions.assertEquals(1, items.size());
            Assertions.assertEquals(currentTso, healthySpy.getKeepAlive(101L).getKeepAliveTso());
            Assertions.assertNull(droppedSpy.getKeepAlive(201L));
            Assertions.assertNull(shortTtlSpy.getKeepAlive(301L));
            Mockito.verify(txnMgr).advanceTsoFence(globalCommittedTso);

            // Transport/overload failure (non-MetaServiceStatusException) must NOT fan out to per-stream retries.
            mockedCloud.when(() -> CloudTableStreamReadStateHelper.getReadStates(Mockito.anyMap()))
                    .thenAnswer(inv -> {
                        transportCalls.incrementAndGet();
                        throw new UserException("rpc timeout");
                    });
            Assertions.assertTrue(mgr.keepAliveIdleCloudPartitions(List.of(healthySpy, droppedSpy), 10).isEmpty());
            Assertions.assertEquals(1, transportCalls.get());
        }
    }

    private static Partition mockPartition(long id, long tso, long visibleVersion, long nextVersion) {
        Partition p = Mockito.mock(Partition.class);
        Mockito.when(p.getId()).thenReturn(id);
        Mockito.when(p.getTso()).thenReturn(tso);
        Mockito.when(p.getVisibleVersion()).thenReturn(visibleVersion);
        Mockito.when(p.getNextVersion()).thenReturn(nextVersion);
        return p;
    }
}
