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

package org.apache.doris.changelog;

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.StreamPendingAgeTracker;
import org.apache.doris.catalog.stream.TableStreamManager;
import org.apache.doris.common.Config;
import org.apache.doris.common.ConfigBase;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.ivm.IvmRefreshSummary;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class ChangelogMonitorTest {
    @Test
    void publishesOnlyCompletedMasterSnapshots() {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        MTMV first = Mockito.mock(MTMV.class);
        MTMV second = Mockito.mock(MTMV.class);
        MTMV plainMv = Mockito.mock(MTMV.class);
        OlapTable plainTable = Mockito.mock(OlapTable.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(catalog.getDbs()).thenReturn(List.of(database));
        Mockito.when(database.getFullName()).thenReturn("sales");
        Mockito.when(database.getTables()).thenReturn(List.of(first, second, plainMv, plainTable));
        Mockito.when(first.isIvm()).thenReturn(true);
        Mockito.when(first.getId()).thenReturn(7L);
        Mockito.when(first.getName()).thenReturn("first");
        Mockito.when(first.getIvmRefreshMetricValues())
                .thenReturn(new IvmRefreshSummary.MetricValues(1, 1, 0, true, 0, 100, 200, 50));
        Mockito.when(second.isIvm()).thenReturn(true);
        Mockito.when(second.getId()).thenReturn(8L);
        Mockito.when(second.getName()).thenReturn("second");
        Mockito.when(second.getIvmRefreshMetricValues())
                .thenReturn(new IvmRefreshSummary.MetricValues(0, 0, 0, false, 0, 0, 0, 0));
        ChangelogMonitor monitor = new ChangelogMonitor(env);

        boolean enabled = Config.enable_changelog_monitor;
        int interval = Config.changelog_monitor_interval_seconds;
        try {
            Config.enable_changelog_monitor = true;
            Config.changelog_monitor_interval_seconds = 1;
            monitor.sample(0);
            Assertions.assertNull(monitor.getSnapshot());
            Mockito.verify(env, Mockito.never()).getInternalCatalog();

            Mockito.when(env.isMaster()).thenReturn(true);
            Assertions.assertNull(monitor.getSnapshot());
            monitor.sample(0);
            ChangelogMonitorSnapshot snapshot = monitor.getSnapshot();
            Assertions.assertEquals(List.of(7L, 8L),
                    snapshot.ivmRefreshes().stream().map(ChangelogMonitorSnapshot.IvmRefresh::mvId).toList());
            Assertions.assertSame(snapshot, monitor.getSnapshot());
            Mockito.verify(env).getInternalCatalog();

            Mockito.when(second.getIvmRefreshMetricValues()).thenThrow(new IllegalStateException("test failure"));
            monitor.sample(1_000_000_000L);
            Assertions.assertSame(snapshot, monitor.getSnapshot());

            Mockito.when(database.getTables()).thenReturn(List.of(first));
            Mockito.when(first.getName()).thenReturn("renamed");
            monitor.sample(2_000_000_000L);
            Assertions.assertEquals(List.of("renamed"),
                    monitor.getSnapshot().ivmRefreshes().stream()
                            .map(ChangelogMonitorSnapshot.IvmRefresh::mvName).toList());

            Config.enable_changelog_monitor = false;
            Assertions.assertNull(monitor.getSnapshot());
            monitor.reset();
            Config.enable_changelog_monitor = true;
            Assertions.assertNull(monitor.getSnapshot());
            monitor.sample(0);
            Assertions.assertNotNull(monitor.getSnapshot());
            Mockito.when(env.isMaster()).thenReturn(false);
            Assertions.assertNull(monitor.getSnapshot());
        } finally {
            Config.enable_changelog_monitor = enabled;
            Config.changelog_monitor_interval_seconds = interval;
        }
    }

    @Test
    void disablingThroughExperimentalConfigAliasClearsSnapshot() throws Exception {
        Env env = new Env(false) {
            @Override
            public boolean isMaster() {
                return true;
            }

            @Override
            public boolean isReady() {
                return true;
            }
        };
        ChangelogMonitor monitor = env.getChangelogMonitor();

        Field configField = Config.class.getField("enable_changelog_monitor");
        String alias = "experimental_enable_changelog_monitor";
        Map<String, Field> oldFields = ConfigBase.confFields;
        boolean enabled = Config.enable_changelog_monitor;
        try {
            ConfigBase.confFields = Map.of(alias, configField);
            Config.enable_changelog_monitor = true;
            monitor.sample(0);
            Assertions.assertNotNull(monitor.getSnapshot());

            env.setMutableConfigWithCallback(alias, "false");
            Assertions.assertNull(monitor.getSnapshot());
            env.setMutableConfigWithCallback(alias, "true");
            Assertions.assertNull(monitor.getSnapshot());

            monitor.sample(0);
            Assertions.assertNotNull(monitor.getSnapshot());
        } finally {
            Config.enable_changelog_monitor = enabled;
            ConfigBase.confFields = oldFields;
        }
    }

    @Test
    void computesSnapshotExpireWindowFromIntervalOrOverride() {
        int interval = Config.changelog_monitor_interval_seconds;
        int expire = Config.changelog_monitor_snapshot_expire_seconds;
        try {
            Config.changelog_monitor_interval_seconds = 15;
            Config.changelog_monitor_snapshot_expire_seconds = 0;
            Assertions.assertEquals(45_000L, ChangelogMonitor.getSnapshotExpireMs());
            Assertions.assertEquals(TimeUnit.MILLISECONDS.toNanos(45_000L), ChangelogMonitor.getSnapshotExpireNanos());

            Config.changelog_monitor_interval_seconds = 0;
            Config.changelog_monitor_snapshot_expire_seconds = 0;
            Assertions.assertEquals(3_000L, ChangelogMonitor.getSnapshotExpireMs());

            Config.changelog_monitor_interval_seconds = 20;
            Config.changelog_monitor_snapshot_expire_seconds = -1;
            Assertions.assertEquals(60_000L, ChangelogMonitor.getSnapshotExpireMs());

            Config.changelog_monitor_snapshot_expire_seconds = 90;
            Assertions.assertEquals(90_000L, ChangelogMonitor.getSnapshotExpireMs());
        } finally {
            Config.changelog_monitor_interval_seconds = interval;
            Config.changelog_monitor_snapshot_expire_seconds = expire;
        }
    }

    @Test
    void collectsOlapStreamsRetainsAnchorsAcrossRoundsClearsOnInactiveAndIsolatesFailures() {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        MTMV mv = Mockito.mock(MTMV.class);
        TableStreamManager manager = Mockito.mock(TableStreamManager.class);
        TSOService tsoService = Mockito.mock(TSOService.class);
        OlapTable baseTable = Mockito.mock(OlapTable.class);
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        Partition part = Mockito.mock(Partition.class);

        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.getTableStreamManager()).thenReturn(manager);
        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(catalog.getDbs()).thenReturn(List.of(db));
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getFullName()).thenReturn("sales");
        Mockito.when(db.getTables()).thenReturn(List.of(mv));
        Mockito.when(db.getTable(200L)).thenReturn(Optional.of(stream));
        Mockito.when(mv.isIvm()).thenReturn(true);
        Mockito.when(mv.getId()).thenReturn(7L);
        Mockito.when(mv.getName()).thenReturn("mv1");
        Mockito.when(mv.getIvmRefreshMetricValues())
                .thenReturn(new IvmRefreshSummary.MetricValues(0, 0, 0, false, 0, 0, 0, 0));
        Mockito.when(manager.copyDbStreamMap()).thenReturn(Map.of(1L, Set.of(200L)));

        long t0Offset = TSOTimestamp.composePhysicalTimestamp(1_000_000L);
        long t1Write = TSOTimestamp.composePhysicalTimestamp(1_010_000L);
        long t2Write = TSOTimestamp.composePhysicalTimestamp(1_024_000L);
        long refTso1 = TSOTimestamp.composePhysicalTimestamp(1_005_000L);
        long refTso2 = TSOTimestamp.composePhysicalTimestamp(1_015_000L);
        long refTso3 = TSOTimestamp.composePhysicalTimestamp(1_025_000L);
        long refTso4 = TSOTimestamp.composePhysicalTimestamp(1_029_000L);
        Mockito.when(tsoService.getStatusSnapshot()).thenReturn(
                new TSOService.TSOStatusSnapshot(true, refTso1, 1_005_000L, refTso1));

        Mockito.when(baseTable.getId()).thenReturn(100L);
        Mockito.when(baseTable.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(baseTable.hasChangelog()).thenReturn(true);
        Mockito.when(baseTable.hasChangelogTtl()).thenReturn(true);
        Mockito.when(baseTable.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
        Mockito.when(baseTable.getPartitions()).thenReturn(List.of(part));

        Mockito.when(stream.getId()).thenReturn(200L);
        Mockito.when(stream.getName()).thenReturn("s1");
        Mockito.when(stream.tryReadLock(Mockito.anyLong(), Mockito.any())).thenReturn(true);
        Mockito.when(stream.getBaseTableNullableQuiet()).thenReturn(baseTable);
        Mockito.when(stream.getPartitionState(10L))
                .thenReturn(OlapTableStream.PartitionStreamState.initial().atOffset(t0Offset));

        Mockito.when(part.getId()).thenReturn(10L);
        Mockito.when(part.getName()).thenReturn("p1");
        Mockito.when(part.hasData()).thenReturn(true);
        Mockito.when(part.getTso()).thenReturn(t0Offset);

        ChangelogMonitor monitor = new ChangelogMonitor(env);
        boolean enabled = Config.enable_changelog_monitor;
        int interval = Config.changelog_monitor_interval_seconds;
        String cloudUniqueId = Config.cloud_unique_id;
        try {
            Config.enable_changelog_monitor = true;
            Config.changelog_monitor_interval_seconds = 1;
            Config.cloud_unique_id = "";

            // Round 0 observes partition caught-up at 1_005_000ms.
            monitor.sample(TimeUnit.SECONDS.toNanos(1), 1_005_000L);
            Assertions.assertEquals(0.0, monitor.getSnapshot().findStreamHealth(200L).pendingAgeSeconds(), 1e-6);

            // Round 1 transitions caught-up -> lagging at 1_015_000ms -> anchors at caughtUpTimeMs 1_005_000ms (10s).
            Mockito.when(part.getTso()).thenReturn(t1Write);
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(
                    new TSOService.TSOStatusSnapshot(true, refTso2, 1_015_000L, refTso2));
            monitor.sample(TimeUnit.SECONDS.toNanos(2), 1_015_000L);
            ChangelogMonitorSnapshot snap1 = monitor.getSnapshot();
            Assertions.assertNotNull(snap1);
            ChangelogMonitorSnapshot.StreamHealth h1 = snap1.findStreamHealth(200L);
            Assertions.assertNotNull(h1);
            Assertions.assertEquals(10.0, h1.pendingAgeSeconds(), 1e-6);

            // Round 2 advances endTso to 1_024_000ms with same offset -> anchor preserved, age = 20s at refTso3.
            Mockito.when(part.getTso()).thenReturn(t2Write);
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(
                    new TSOService.TSOStatusSnapshot(true, refTso3, 1_025_000L, refTso3));
            monitor.sample(TimeUnit.SECONDS.toNanos(3), 1_025_000L);
            ChangelogMonitorSnapshot snap2 = monitor.getSnapshot();
            Assertions.assertEquals(20.0, snap2.findStreamHealth(200L).pendingAgeSeconds(), 1e-6);

            // Stream collector exception is isolated: IVM refresh metrics still update while prior stream health stays.
            Mockito.when(manager.copyDbStreamMap()).thenThrow(new IllegalStateException("stream mgr boom"));
            Mockito.when(mv.getName()).thenReturn("mv1_updated");
            monitor.sample(TimeUnit.SECONDS.toNanos(4), 1_026_000L);
            ChangelogMonitorSnapshot snap3 = monitor.getSnapshot();
            Assertions.assertEquals("mv1_updated", snap3.ivmRefreshes().get(0).mvName());
            Assertions.assertNotNull(snap3.findStreamHealth(200L));

            // IVM refresh exception is isolated: OLAP stream monitoring still samples fresh health while prior IVM
            // refreshes remain intact (does not starve stream monitoring or drop stream freshness).
            Mockito.doReturn(Map.of(1L, Set.of(200L))).when(manager).copyDbStreamMap();
            Mockito.when(mv.getIvmRefreshMetricValues()).thenThrow(new IllegalStateException("ivm boom"));
            Mockito.when(stream.getPartitionState(10L))
                    .thenReturn(OlapTableStream.PartitionStreamState.initial().atOffset(t2Write));
            monitor.sample(TimeUnit.SECONDS.toNanos(5), 1_027_000L);
            ChangelogMonitorSnapshot snapIvmFail = monitor.getSnapshot();
            Assertions.assertEquals("mv1_updated", snapIvmFail.ivmRefreshes().get(0).mvName());
            Assertions.assertEquals(0.0, snapIvmFail.findStreamHealth(200L).pendingAgeSeconds(), 1e-6);
            Mockito.doReturn(new IvmRefreshSummary.MetricValues(0, 0, 0, false, 0, 0, 0, 0))
                    .when(mv).getIvmRefreshMetricValues();

            // Round-level collector exception invalidates prior caught-up observations so recovery reports unknown (-1).
            Mockito.when(manager.copyDbStreamMap()).thenThrow(new IllegalStateException("stream mgr boom 2"));
            monitor.sample(TimeUnit.SECONDS.toNanos(6), 1_028_000L);

            Mockito.doReturn(Map.of(1L, Set.of(200L))).when(manager).copyDbStreamMap();
            Mockito.when(part.getTso()).thenReturn(refTso4);
            Mockito.when(tsoService.getStatusSnapshot()).thenReturn(
                    new TSOService.TSOStatusSnapshot(true, refTso4, 1_029_000L, refTso4));
            monitor.sample(TimeUnit.SECONDS.toNanos(7), 1_029_000L);
            Assertions.assertEquals(-1.0, monitor.getSnapshot().findStreamHealth(200L).pendingAgeSeconds(), 1e-6);

            // Disabling monitor clears pendingAgeTracker & lastStreamHealths; re-enabling on existing backlog
            // reports unknown (-1.0) rather than understating age from endTso.
            Config.enable_changelog_monitor = false;
            monitor.sample(TimeUnit.SECONDS.toNanos(8), 1_030_000L);
            Assertions.assertNull(monitor.getSnapshot());
            Config.enable_changelog_monitor = true;
            monitor.sample(TimeUnit.SECONDS.toNanos(9), 1_031_000L);
            Assertions.assertEquals(-1.0, monitor.getSnapshot().findStreamHealth(200L).pendingAgeSeconds(), 1e-6);

            // First-round IVM failure with no streams keeps getSnapshot() == null (preserves MERGE_BASE contract).
            monitor.reset();
            Mockito.doReturn(Map.of()).when(manager).copyDbStreamMap();
            Mockito.when(mv.getIvmRefreshMetricValues()).thenThrow(new IllegalStateException("first round ivm boom"));
            monitor.sample(TimeUnit.SECONDS.toNanos(10), 1_032_000L);
            Assertions.assertNull(monitor.getSnapshot());

            // Recover with stream 200L caught-up, then drop all streams while IVM throws:
            // dropped streams must NOT be resurrected while prior IVM refreshes stay intact.
            Mockito.doReturn(new IvmRefreshSummary.MetricValues(1, 1, 0, true, 0, 0, 0, 0))
                    .when(mv).getIvmRefreshMetricValues();
            Mockito.doReturn(Map.of(1L, Set.of(200L))).when(manager).copyDbStreamMap();
            Mockito.when(stream.getPartitionState(10L))
                    .thenReturn(OlapTableStream.PartitionStreamState.initial().atOffset(refTso4));
            monitor.sample(TimeUnit.SECONDS.toNanos(11), 1_033_000L);
            ChangelogMonitorSnapshot snapWithStream = monitor.getSnapshot();
            Assertions.assertNotNull(snapWithStream.findStreamHealth(200L));

            // Dual IVM + stream failure preserves prior snapshot sampleTimeMs.
            Mockito.when(mv.getIvmRefreshMetricValues()).thenThrow(new IllegalStateException("dual ivm boom"));
            Mockito.when(manager.copyDbStreamMap()).thenThrow(new IllegalStateException("dual stream boom"));
            monitor.sample(TimeUnit.SECONDS.toNanos(12), 1_050_000L);
            ChangelogMonitorSnapshot snapDualFail = monitor.getSnapshot();
            Assertions.assertEquals(1_033_000L, snapDualFail.sampleTimeMs());
            Assertions.assertEquals(1, snapDualFail.ivmRefreshes().size());

            // Dropping all streams during an IVM failure publishes empty streamHealths while keeping prior IVM metrics.
            Mockito.doReturn(Map.of()).when(manager).copyDbStreamMap();
            monitor.sample(TimeUnit.SECONDS.toNanos(13), 1_055_000L);
            ChangelogMonitorSnapshot snapAllDropped = monitor.getSnapshot();
            Assertions.assertTrue(snapAllDropped.streamHealths().isEmpty());
            Assertions.assertEquals(1, snapAllDropped.ivmRefreshes().size());

            // reset() also clears state.
            monitor.reset();
            Assertions.assertNull(monitor.getSnapshot());
        } finally {
            Config.enable_changelog_monitor = enabled;
            Config.changelog_monitor_interval_seconds = interval;
            Config.cloud_unique_id = cloudUniqueId;
        }
    }

    @Test
    void ivmMetricsAdvanceWhileAsyncStreamReadIsBlocked() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        MTMV mv = Mockito.mock(MTMV.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(catalog.getDbs()).thenReturn(List.of(database));
        Mockito.when(database.getFullName()).thenReturn("sales");
        Mockito.when(database.getTables()).thenReturn(List.of(mv));
        Mockito.when(mv.isIvm()).thenReturn(true);
        Mockito.when(mv.getId()).thenReturn(77L);
        Mockito.when(mv.getName()).thenReturn("mv_live");
        Mockito.when(mv.getIvmRefreshMetricValues())
                .thenReturn(new IvmRefreshSummary.MetricValues(0, 1, 0, true, 100L, 0, 0, 0));

        CountDownLatch streamStarted = new CountDownLatch(1);
        CountDownLatch releaseStream = new CountDownLatch(1);
        CountDownLatch streamFinished = new CountDownLatch(1);
        CountDownLatch secondStreamFinished = new CountDownLatch(1);
        AtomicInteger streamInvocations = new AtomicInteger(0);
        ChangelogMonitor monitor = new ChangelogMonitor(env, (e, wall, nano, tracker, prior, cancelled) -> {
            int invocation = streamInvocations.incrementAndGet();
            if (invocation == 1) {
                streamStarted.countDown();
                try {
                    releaseStream.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
                ChangelogMonitorSnapshot.StreamHealth health = new ChangelogMonitorSnapshot.StreamHealth(
                        "sales", "s1", 300L, true, 5_000L, 5_000_000_000L, 0.0);
                streamFinished.countDown();
                return List.of(health);
            }
            ChangelogMonitorSnapshot.StreamHealth health = new ChangelogMonitorSnapshot.StreamHealth(
                    "sales", "s1", 300L, true, 6_000L, 6_000_000_000L, 1.0);
            secondStreamFinished.countDown();
            return List.of(health);
        });

        boolean enabled = Config.enable_changelog_monitor;
        int interval = Config.changelog_monitor_interval_seconds;
        try {
            Config.enable_changelog_monitor = true;
            Config.changelog_monitor_interval_seconds = 1;

            // Tick 1: IVM publishes immediately even while stream collector is blocked.
            monitor.sampleAsyncStream(0L, () -> 1_000L, () -> 0L);
            Assertions.assertTrue(streamStarted.await(5, TimeUnit.SECONDS));
            ChangelogMonitorSnapshot snap1 = monitor.getSnapshot();
            Assertions.assertNotNull(snap1);
            Assertions.assertEquals(1, snap1.ivmRefreshes().size());
            Assertions.assertEquals(100L, snap1.ivmRefreshes().get(0).values().lastRefreshDurationMs());

            // Ticks 2 & 3 while stream collector is STILL blocked: IVM advances without launching a 2nd stream round.
            Mockito.when(mv.getIvmRefreshMetricValues())
                    .thenReturn(new IvmRefreshSummary.MetricValues(0, 2, 0, true, 250L, 0, 0, 0));
            monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(1), () -> 2_000L,
                    () -> TimeUnit.SECONDS.toNanos(1));
            ChangelogMonitorSnapshot snap2 = monitor.getSnapshot();
            Assertions.assertNotNull(snap2);
            Assertions.assertEquals(250L, snap2.ivmRefreshes().get(0).values().lastRefreshDurationMs());

            Mockito.when(mv.getIvmRefreshMetricValues())
                    .thenReturn(new IvmRefreshSummary.MetricValues(0, 3, 0, true, 300L, 0, 0, 0));
            monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(2), () -> 3_000L,
                    () -> TimeUnit.SECONDS.toNanos(2));
            ChangelogMonitorSnapshot snap3Due = monitor.getSnapshot();
            Assertions.assertEquals(300L, snap3Due.ivmRefreshes().get(0).values().lastRefreshDurationMs());
            Assertions.assertEquals(1, streamInvocations.get());

            // Release blocked stream read: stream health merges with latest IVM snapshot.
            releaseStream.countDown();
            Assertions.assertTrue(streamFinished.await(5, TimeUnit.SECONDS));
            long deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline
                    && monitor.getSnapshot().findStreamHealth(300L) == null) {
                Thread.sleep(20);
            }
            ChangelogMonitorSnapshot snap3 = monitor.getSnapshot();
            Assertions.assertNotNull(snap3.findStreamHealth(300L));
            Assertions.assertEquals(5_000L, snap3.findStreamHealth(300L).sampleTimeMs());
            Assertions.assertEquals(300L, snap3.ivmRefreshes().get(0).values().lastRefreshDurationMs());

            // After round 1 completes, a subsequent due tick launches round 2 cleanly.
            deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline) {
                monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(3), () -> 4_000L,
                        () -> TimeUnit.SECONDS.toNanos(3));
                if (secondStreamFinished.await(20, TimeUnit.MILLISECONDS)) {
                    break;
                }
            }
            Assertions.assertEquals(0, secondStreamFinished.getCount());
            deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline
                    && monitor.getSnapshot().findStreamHealth(300L).sampleTimeMs() != 6_000L) {
                Thread.sleep(20);
            }
            Assertions.assertEquals(2, streamInvocations.get());
            Assertions.assertEquals(6_000L, monitor.getSnapshot().findStreamHealth(300L).sampleTimeMs());
        } finally {
            releaseStream.countDown();
            Config.enable_changelog_monitor = enabled;
            Config.changelog_monitor_interval_seconds = interval;
        }
    }

    @Test
    void asyncFailurePathsPreservePriorStateAndInvalidateCaughtUp() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        MTMV mv = Mockito.mock(MTMV.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(catalog.getDbs()).thenReturn(List.of(database));
        Mockito.when(database.getFullName()).thenReturn("sales");
        Mockito.when(database.getTables()).thenReturn(List.of(mv));
        Mockito.when(mv.isIvm()).thenReturn(true);
        Mockito.when(mv.getId()).thenReturn(88L);
        Mockito.when(mv.getName()).thenReturn("mv_async_err");
        Mockito.when(mv.getIvmRefreshMetricValues())
                .thenReturn(new IvmRefreshSummary.MetricValues(0, 1, 0, true, 100L, 0, 0, 0));

        long tso1 = TSOTimestamp.composePhysicalTimestamp(1_000L);
        long tso2 = TSOTimestamp.composePhysicalTimestamp(3_500L);
        AtomicInteger streamRound = new AtomicInteger(0);
        CountDownLatch round3Thrown = new CountDownLatch(1);
        CountDownLatch round4Done = new CountDownLatch(1);
        ChangelogMonitor monitor = new ChangelogMonitor(env, (e, wall, nano, tracker, prior, cancelled) -> {
            int round = streamRound.incrementAndGet();
            if (round <= 2) {
                long sampleMs = round == 1 ? 1_000L : 2_000L;
                long sampleNs = TimeUnit.SECONDS.toNanos(round - 1);
                StreamPendingAgeTracker.Round ageRound = tracker.beginRound();
                StreamPendingAgeTracker.AgeMeasurement age = ageRound.recordPartition(
                        500L, 10L, true, tso1, null, tso1, 0L, sampleMs, sampleMs, sampleNs);
                ageRound.commit();
                return List.of(new ChangelogMonitorSnapshot.StreamHealth(
                        "sales", "s_async", 500L, true, sampleMs, sampleNs, age.pendingAgeSeconds()));
            }
            if (round == 3) {
                round3Thrown.countDown();
                throw new IllegalStateException("async stream boom");
            }
            StreamPendingAgeTracker.Round ageRound = tracker.beginRound();
            StreamPendingAgeTracker.AgeMeasurement age = ageRound.recordPartition(
                    500L, 10L, true, tso1, null, tso2, 0L, 4_000L, 4_000L, TimeUnit.SECONDS.toNanos(3));
            ageRound.commit();
            round4Done.countDown();
            return List.of(new ChangelogMonitorSnapshot.StreamHealth(
                    "sales", "s_async", 500L, true, 4_000L, TimeUnit.SECONDS.toNanos(3), age.pendingAgeSeconds()));
        });

        boolean enabled = Config.enable_changelog_monitor;
        int interval = Config.changelog_monitor_interval_seconds;
        try {
            Config.enable_changelog_monitor = true;
            Config.changelog_monitor_interval_seconds = 1;

            // Round 1: establish baseline IVM + caught-up stream state.
            monitor.sampleAsyncStream(0L, () -> 1_000L, () -> 0L);
            long deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline
                    && (monitor.getSnapshot() == null || monitor.getSnapshot().findStreamHealth(500L) == null)) {
                Thread.sleep(20);
            }
            Assertions.assertEquals(100L, monitor.getSnapshot().ivmRefreshes().get(0).values().lastRefreshDurationMs());
            Assertions.assertEquals(0.0, monitor.getSnapshot().findStreamHealth(500L).pendingAgeSeconds(), 1e-6);

            // Round 2: collectAndPublishIvm() throws; prior IVM values preserved while async stream still advances.
            Mockito.when(mv.getIvmRefreshMetricValues()).thenThrow(new IllegalStateException("async ivm boom"));
            deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline) {
                monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(1), () -> 2_000L,
                        () -> TimeUnit.SECONDS.toNanos(1));
                ChangelogMonitorSnapshot snap = monitor.getSnapshot();
                if (snap != null && snap.findStreamHealth(500L) != null
                        && snap.findStreamHealth(500L).sampleTimeMs() == 2_000L) {
                    break;
                }
                Thread.sleep(20);
            }
            Assertions.assertEquals(100L, monitor.getSnapshot().ivmRefreshes().get(0).values().lastRefreshDurationMs());
            Assertions.assertEquals(2_000L, monitor.getSnapshot().findStreamHealth(500L).sampleTimeMs());

            // Round 3: collectAndPublishStream() throws; prior stream health preserved and caught-up invalidated.
            Mockito.doReturn(new IvmRefreshSummary.MetricValues(0, 2, 0, true, 200L, 0, 0, 0))
                    .when(mv).getIvmRefreshMetricValues();
            deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline) {
                monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(2), () -> 3_000L,
                        () -> TimeUnit.SECONDS.toNanos(2));
                if (round3Thrown.await(20, TimeUnit.MILLISECONDS)) {
                    break;
                }
            }
            Assertions.assertEquals(0, round3Thrown.getCount());
            Assertions.assertEquals(200L, monitor.getSnapshot().ivmRefreshes().get(0).values().lastRefreshDurationMs());
            Assertions.assertEquals(2_000L, monitor.getSnapshot().findStreamHealth(500L).sampleTimeMs());

            // Round 4: lagging write after round 3 failure must report unknown (-1.0) since caught-up was invalidated.
            deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline) {
                monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(3), () -> 4_000L,
                        () -> TimeUnit.SECONDS.toNanos(3));
                if (round4Done.await(20, TimeUnit.MILLISECONDS)) {
                    break;
                }
            }
            Assertions.assertEquals(0, round4Done.getCount());
            deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline
                    && monitor.getSnapshot().findStreamHealth(500L).sampleTimeMs() != 4_000L) {
                Thread.sleep(20);
            }
            Assertions.assertEquals(4_000L, monitor.getSnapshot().findStreamHealth(500L).sampleTimeMs());
            Assertions.assertEquals(-1.0, monitor.getSnapshot().findStreamHealth(500L).pendingAgeSeconds(), 1e-6);
        } finally {
            Config.enable_changelog_monitor = enabled;
            Config.changelog_monitor_interval_seconds = interval;
        }
    }

    @Test
    void disableOrResetSignalsCancellationToInFlightStreamRound() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbs()).thenReturn(List.of());

        CountDownLatch round1Started = new CountDownLatch(1);
        CountDownLatch releaseRound1 = new CountDownLatch(1);
        CountDownLatch round1ExitedEarly = new CountDownLatch(1);
        CountDownLatch round2Finished = new CountDownLatch(1);
        AtomicInteger roundCounter = new AtomicInteger(0);

        ChangelogMonitor monitor = new ChangelogMonitor(env, (e, wall, nano, tracker, prior, cancelled) -> {
            int round = roundCounter.incrementAndGet();
            if (round == 1) {
                round1Started.countDown();
                try {
                    releaseRound1.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                if (cancelled.getAsBoolean()) {
                    round1ExitedEarly.countDown();
                    return List.of();
                }
            }
            ChangelogMonitorSnapshot.StreamHealth health = new ChangelogMonitorSnapshot.StreamHealth(
                    "db", "s_fresh", 401L, true, wall.getAsLong(), nano.getAsLong(), 0.0);
            round2Finished.countDown();
            return List.of(health);
        });

        boolean enabled = Config.enable_changelog_monitor;
        int interval = Config.changelog_monitor_interval_seconds;
        try {
            Config.enable_changelog_monitor = true;
            Config.changelog_monitor_interval_seconds = 1;

            monitor.sampleAsyncStream(0L, () -> 1_000L, () -> 0L);
            Assertions.assertTrue(round1Started.await(5, TimeUnit.SECONDS));

            // Reset-only while still enabled signals cancellation to round 1.
            monitor.reset();
            releaseRound1.countDown();
            Assertions.assertTrue(round1ExitedEarly.await(5, TimeUnit.SECONDS));

            monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(2), () -> 2_000L,
                    () -> TimeUnit.SECONDS.toNanos(2));
            Assertions.assertTrue(round2Finished.await(5, TimeUnit.SECONDS));
            long deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline
                    && (monitor.getSnapshot() == null || monitor.getSnapshot().findStreamHealth(401L) == null)) {
                Thread.sleep(20);
            }
            Assertions.assertNotNull(monitor.getSnapshot());
            Assertions.assertNotNull(monitor.getSnapshot().findStreamHealth(401L));
        } finally {
            releaseRound1.countDown();
            Config.enable_changelog_monitor = enabled;
            Config.changelog_monitor_interval_seconds = interval;
        }
    }

    @Test
    void asyncZeroStreamIvmFailureAndDisableWithoutResetSwapStateCleanly() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        MTMV mv = Mockito.mock(MTMV.class);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(catalog.getDbs()).thenReturn(List.of(database));
        Mockito.when(database.getFullName()).thenReturn("sales");
        Mockito.when(database.getTables()).thenReturn(List.of(mv));
        Mockito.when(mv.isIvm()).thenReturn(true);
        Mockito.when(mv.getId()).thenReturn(99L);
        Mockito.when(mv.getName()).thenReturn("mv_zero_stream");

        AtomicInteger collectorCall = new AtomicInteger(0);
        CountDownLatch call1Done = new CountDownLatch(1);
        CountDownLatch call2Done = new CountDownLatch(1);
        CountDownLatch call3Done = new CountDownLatch(1);
        CountDownLatch call4Done = new CountDownLatch(1);
        CountDownLatch call5Done = new CountDownLatch(1);
        CountDownLatch disableRoundStarted = new CountDownLatch(1);
        CountDownLatch releaseDisableRound = new CountDownLatch(1);
        CountDownLatch disableRoundDone = new CountDownLatch(1);
        CountDownLatch postReenableDone = new CountDownLatch(1);
        AtomicBoolean disableSawCancel = new AtomicBoolean(false);
        AtomicReference<StreamPendingAgeTracker> disableRoundTracker = new AtomicReference<>();
        AtomicReference<StreamPendingAgeTracker> postReenableTracker = new AtomicReference<>();

        ChangelogMonitor monitor = new ChangelogMonitor(env, (e, wall, nano, tracker, prior, cancelled) -> {
            int call = collectorCall.incrementAndGet();
            if (call == 1) {
                call1Done.countDown();
                return List.of();
            }
            if (call == 2) {
                call2Done.countDown();
                return List.of();
            }
            if (call == 3) {
                call3Done.countDown();
                return List.of();
            }
            if (call == 4) {
                call4Done.countDown();
                return List.of(new ChangelogMonitorSnapshot.StreamHealth(
                        "sales", "s_drop", 601L, true, wall.getAsLong(), nano.getAsLong(), 0.0));
            }
            if (call == 5) {
                call5Done.countDown();
                return List.of();
            }
            if (call == 6) {
                disableRoundTracker.set(tracker);
                disableRoundStarted.countDown();
                try {
                    releaseDisableRound.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                disableSawCancel.set(cancelled.getAsBoolean());
                // Simulate a late write into the old tracker right as cancellation fires.
                tracker.setNextCloudStreamIndex(7);
                disableRoundDone.countDown();
                return List.of();
            }
            postReenableTracker.set(tracker);
            postReenableDone.countDown();
            return List.of(new ChangelogMonitorSnapshot.StreamHealth(
                    "sales", "s_fresh", 602L, true, wall.getAsLong(), nano.getAsLong(), 0.0));
        });

        boolean enabled = Config.enable_changelog_monitor;
        int interval = Config.changelog_monitor_interval_seconds;
        try {
            Config.enable_changelog_monitor = true;
            Config.changelog_monitor_interval_seconds = 1;

            // 1. Tick 1: 0-stream IVM failure keeps getSnapshot() == null even after async stream finishes.
            Mockito.when(mv.getIvmRefreshMetricValues()).thenThrow(new IllegalStateException("tick1 ivm boom"));
            monitor.sampleAsyncStream(0L, () -> 1_000L, () -> 0L);
            Assertions.assertTrue(call1Done.await(5, TimeUnit.SECONDS));
            monitor.awaitStreamExecutorIdleForTest();
            Assertions.assertNull(monitor.getSnapshot());

            // 2. Tick 2: IVM succeeds at 2_000ms.
            Mockito.doReturn(new IvmRefreshSummary.MetricValues(0, 1, 0, true, 120L, 0, 0, 0))
                    .when(mv).getIvmRefreshMetricValues();
            long deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline) {
                monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(1), () -> 2_000L,
                        () -> TimeUnit.SECONDS.toNanos(1));
                if (call2Done.await(20, TimeUnit.MILLISECONDS)) {
                    break;
                }
            }
            Assertions.assertEquals(0, call2Done.getCount());
            Assertions.assertEquals(2_000L, monitor.getSnapshot().sampleTimeMs());

            // 3. Tick 3: 0-stream IVM failure preserves exact prior sampleTimeMs (2_000ms).
            Mockito.when(mv.getIvmRefreshMetricValues()).thenThrow(new IllegalStateException("tick3 ivm boom"));
            deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline) {
                monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(2), () -> 3_000L,
                        () -> TimeUnit.SECONDS.toNanos(2));
                if (call3Done.await(20, TimeUnit.MILLISECONDS)) {
                    break;
                }
            }
            Assertions.assertEquals(0, call3Done.getCount());
            monitor.awaitStreamExecutorIdleForTest();
            Assertions.assertEquals(2_000L, monitor.getSnapshot().sampleTimeMs());

            // 4. Tick 4: a stream appears, then Tick 5 drops all streams during IVM failure -> clears streamHealths.
            deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline) {
                monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(3), () -> 4_000L,
                        () -> TimeUnit.SECONDS.toNanos(3));
                if (call4Done.await(20, TimeUnit.MILLISECONDS)
                        && monitor.getSnapshot().findStreamHealth(601L) != null) {
                    break;
                }
            }
            Assertions.assertNotNull(monitor.getSnapshot().findStreamHealth(601L));

            deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline) {
                monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(4), () -> 5_000L,
                        () -> TimeUnit.SECONDS.toNanos(4));
                if (call5Done.await(20, TimeUnit.MILLISECONDS)
                        && monitor.getSnapshot().streamHealths().isEmpty()) {
                    break;
                }
            }
            Assertions.assertTrue(monitor.getSnapshot().streamHealths().isEmpty());
            Assertions.assertEquals(1, monitor.getSnapshot().ivmRefreshes().size());

            // 5. Disable via config + sampleAsyncStream() (WITHOUT reset()) swaps SamplingState and isolates tracker.
            Mockito.doReturn(new IvmRefreshSummary.MetricValues(0, 2, 0, true, 150L, 0, 0, 0))
                    .when(mv).getIvmRefreshMetricValues();
            deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline) {
                monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(5), () -> 6_000L,
                        () -> TimeUnit.SECONDS.toNanos(5));
                if (disableRoundStarted.await(20, TimeUnit.MILLISECONDS)) {
                    break;
                }
            }
            Assertions.assertEquals(0, disableRoundStarted.getCount());

            Config.enable_changelog_monitor = false;
            monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(6), () -> 7_000L,
                    () -> TimeUnit.SECONDS.toNanos(6));
            releaseDisableRound.countDown();
            Assertions.assertTrue(disableRoundDone.await(5, TimeUnit.SECONDS));
            Assertions.assertTrue(disableSawCancel.get());

            // Re-enable without reset(): fresh SamplingState has a distinct clean tracker (nextCloudStreamIndex == 0).
            Config.enable_changelog_monitor = true;
            monitor.sampleAsyncStream(TimeUnit.SECONDS.toNanos(7), () -> 8_000L,
                    () -> TimeUnit.SECONDS.toNanos(7));
            Assertions.assertTrue(postReenableDone.await(5, TimeUnit.SECONDS));
            Assertions.assertNotSame(disableRoundTracker.get(), postReenableTracker.get());
            Assertions.assertEquals(0, postReenableTracker.get().getNextCloudStreamIndex());
        } finally {
            releaseDisableRound.countDown();
            Config.enable_changelog_monitor = enabled;
            Config.changelog_monitor_interval_seconds = interval;
        }
    }

    @Test
    void cancellationLatchesMonotonicallyAcrossConfigFlapWithoutPublishingStaleResults() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.isReady()).thenReturn(true);
        Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
        Mockito.when(catalog.getDbs()).thenReturn(List.of());

        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch observeFalse = new CountDownLatch(1);
        CountDownLatch sawFalse = new CountDownLatch(1);
        CountDownLatch observeReenabled = new CountDownLatch(1);
        AtomicBoolean secondCheckRemainedCancelled = new AtomicBoolean(false);

        ChangelogMonitor monitor = new ChangelogMonitor(env, (e, wall, nano, tracker, prior, cancelled) -> {
            started.countDown();
            try {
                observeFalse.await(5, TimeUnit.SECONDS);
                boolean first = cancelled.getAsBoolean();
                sawFalse.countDown();
                observeReenabled.await(5, TimeUnit.SECONDS);
                secondCheckRemainedCancelled.set(first && cancelled.getAsBoolean());
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
            return List.of(new ChangelogMonitorSnapshot.StreamHealth(
                    "sales", "s_stale", 701L, true, 1_000L, 0L, 0.0));
        });

        boolean enabled = Config.enable_changelog_monitor;
        int interval = Config.changelog_monitor_interval_seconds;
        try {
            Config.enable_changelog_monitor = true;
            Config.changelog_monitor_interval_seconds = 1;

            monitor.sampleAsyncStream(0L, () -> 1_000L, () -> 0L);
            Assertions.assertTrue(started.await(5, TimeUnit.SECONDS));

            // Flip enable_changelog_monitor false -> worker observes cancelled==true -> flip back true before return.
            Config.enable_changelog_monitor = false;
            observeFalse.countDown();
            Assertions.assertTrue(sawFalse.await(5, TimeUnit.SECONDS));
            Config.enable_changelog_monitor = true;
            observeReenabled.countDown();

            monitor.awaitStreamExecutorIdleForTest();
            Assertions.assertTrue(secondCheckRemainedCancelled.get());
            Assertions.assertNull(monitor.getSnapshot().findStreamHealth(701L));
        } finally {
            observeFalse.countDown();
            observeReenabled.countDown();
            Config.enable_changelog_monitor = enabled;
            Config.changelog_monitor_interval_seconds = interval;
        }
    }
}
