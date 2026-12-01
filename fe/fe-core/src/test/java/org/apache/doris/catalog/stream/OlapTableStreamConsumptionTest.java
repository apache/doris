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
import org.apache.doris.changelog.ChangelogMonitor;
import org.apache.doris.changelog.ChangelogMonitorSnapshot;
import org.apache.doris.changelog.ChangelogMonitorSnapshot.PartitionHealth;
import org.apache.doris.changelog.ChangelogMonitorSnapshot.StreamHealth;
import org.apache.doris.common.Config;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.thrift.TRow;
import org.apache.doris.tso.TSOService;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class OlapTableStreamConsumptionTest {

    @Test
    public void testUnitSelectorRunsAfterReleasingBaseTableLock() {
        OlapTable table = Mockito.mock(OlapTable.class);
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);
        AtomicBoolean tableLocked = new AtomicBoolean(false);
        Mockito.when(table.readLockIfExist()).thenAnswer(invocation -> {
            tableLocked.set(true);
            return true;
        });
        Mockito.doAnswer(invocation -> {
            tableLocked.set(false);
            return null;
        }).when(table).readUnlock();
        Mockito.when(table.getPartitions()).thenReturn(List.of(p1, p2));
        Mockito.when(p1.getName()).thenReturn("p1");
        Mockito.when(p2.getName()).thenReturn("p2");
        Mockito.when(p1.getId()).thenReturn(1L);
        Mockito.when(p2.getId()).thenReturn(2L);

        OlapTableStream stream = Mockito.spy(new OlapTableStream());
        Mockito.doReturn(table).when(stream).getBaseTableNullable();
        List<TRow> rows = new ArrayList<>();

        stream.fillTableStreamConsumptionInfo(rows, unit -> {
            Assertions.assertFalse(tableLocked.get());
            return false;
        });

        Assertions.assertTrue(rows.isEmpty());
    }

    @Test
    public void testLocalSnapshotReleasesAscendingLocksBeforeUnitFilterAndMonitoringEvaluation() {
        long nowMs = 300_000L;
        long refTso = TSOTimestamp.composePhysicalTimestamp(nowMs);
        long oldOffset = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long recentWrite = TSOTimestamp.composePhysicalTimestamp(290_000L);

        OlapTable table = Mockito.mock(OlapTable.class);
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);
        AtomicBoolean tableLocked = new AtomicBoolean(false);
        Mockito.doAnswer(inv -> {
            tableLocked.set(true);
            return null;
        }).when(table).readLock();
        Mockito.doAnswer(inv -> {
            tableLocked.set(false);
            return null;
        }).when(table).readUnlock();
        Mockito.when(table.getId()).thenReturn(50L);
        Mockito.when(table.hasChangelog()).thenReturn(true);
        Mockito.when(table.hasChangelogTtl()).thenReturn(true);
        Mockito.when(table.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
        Mockito.when(table.getPartitions()).thenReturn(List.of(p1, p2));

        Mockito.when(p1.getId()).thenReturn(1L);
        Mockito.when(p1.getName()).thenReturn("p1");
        Mockito.when(p1.hasData()).thenReturn(true);
        Mockito.when(p1.getTso()).thenReturn(recentWrite);
        Mockito.when(p2.getId()).thenReturn(2L);
        Mockito.when(p2.getName()).thenReturn("p2");
        Mockito.when(p2.hasData()).thenReturn(true);
        Mockito.when(p2.getTso()).thenReturn(recentWrite);

        OlapTableStream stream = Mockito.spy(new OlapTableStream());
        Mockito.doReturn(100L).when(stream).getId();
        Mockito.doReturn(table).when(stream).getBaseTableNullable();
        Mockito.doReturn(OlapTableStream.PartitionStreamState.initial().atOffset(oldOffset))
                .when(stream).getPartitionState(1L);
        Mockito.doReturn(OlapTableStream.PartitionStreamState.initial().atOffset(recentWrite))
                .when(stream).getPartitionState(2L);

        OlapTableStream.LocalStreamConsumptionSnapshot snapshot =
                stream.snapshotLocalStreamConsumption(true);
        Assertions.assertNotNull(snapshot);
        Assertions.assertFalse(tableLocked.get());
        InOrder order = Mockito.inOrder(table, stream);
        order.verify(table).readLock();
        order.verify(stream).readLock();
        order.verify(stream).readUnlock();
        order.verify(table).readUnlock();

        List<TRow> rows = new ArrayList<>();
        TableStreamManager.StreamConsumptionSelector unitSelector = new TableStreamManager.StreamConsumptionSelector() {
            @Override
            public boolean test(String dbName, String streamName, long streamId, String unit) {
                Assertions.assertFalse(tableLocked.get());
                return "p1".equals(unit);
            }

            @Override
            public boolean hasUnitFilter() {
                return true;
            }
        };
        // Passing post-lock refTso at appendRows() computes TTL cutoff after lock release (not pre-lock).
        snapshot.appendRows(rows, "db1", "s1", unitSelector, true, refTso, nowMs, 0L, 45_000_000_000L, null);
        Assertions.assertEquals(1, rows.size());
        TRow row = rows.get(0);
        Assertions.assertEquals(10, row.getColumnValue().size());
        Assertions.assertEquals("p1", row.getColumnValue().get(3).getStringVal());
        // Cold lag without prior monitor snapshot reports unknown pending age (-1.0) and TTL_EXPIRED.
        Assertions.assertEquals(-1.0, row.getColumnValue().get(7).getDoubleVal(), 1e-6);
        Assertions.assertTrue(row.getColumnValue().get(8).isSetLongVal());
        Assertions.assertEquals(0L, row.getColumnValue().get(8).getLongVal());
        Assertions.assertEquals("TTL_EXPIRED", row.getColumnValue().get(9).getStringVal());

        // Evaluating the same unlocked snapshot against an earlier refTso (120s, cutoff=60s < oldOffset=100s)
        // proves cutoffTso is derived dynamically from the post-lock referenceTso passed to appendRows().
        List<TRow> earlyRows = new ArrayList<>();
        long earlyRefTso = TSOTimestamp.composePhysicalTimestamp(120_000L);
        snapshot.appendRows(earlyRows, "db1", "s1", unitSelector, true, earlyRefTso, 120_000L,
                0L, 45_000_000_000L, null);
        Assertions.assertEquals(1, earlyRows.size());
        Assertions.assertEquals(1L, earlyRows.get(0).getColumnValue().get(8).getLongVal());
        Assertions.assertEquals("", earlyRows.get(0).getColumnValue().get(9).getStringVal());
    }

    @Test
    public void testLocalTableStreamManagerRefreshesTsoAndMonitorSnapshotAfterPerStreamLocks() throws Exception {
        long t1 = 100_000L;
        long t2 = 160_000L;
        long tso1 = TSOTimestamp.composePhysicalTimestamp(t1);
        long tso2 = TSOTimestamp.composePhysicalTimestamp(t2);
        // Consumed offset at 50s, write at 80s, TTL 60s -> resumable at t1 (cutoff=40s), expired at t2 (cutoff=100s).
        long offset50s = TSOTimestamp.composePhysicalTimestamp(50_000L);
        long write80s = TSOTimestamp.composePhysicalTimestamp(80_000L);

        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        TSOService tsoService = Mockito.mock(TSOService.class);
        ChangelogMonitor monitor = Mockito.mock(ChangelogMonitor.class);

        OlapTable base1 = Mockito.mock(OlapTable.class);
        OlapTable base2 = Mockito.mock(OlapTable.class);
        Partition p1 = Mockito.mock(Partition.class);
        Partition p2 = Mockito.mock(Partition.class);

        Mockito.when(db.getId()).thenReturn(1L);
        Mockito.when(db.getCatalog()).thenReturn(catalog);
        for (OlapTable base : List.of(base1, base2)) {
            Mockito.when(base.getDatabase()).thenReturn(db);
            Mockito.when(base.hasChangelog()).thenReturn(true);
            Mockito.when(base.hasChangelogTtl()).thenReturn(true);
            Mockito.when(base.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
        }
        Mockito.when(base1.getId()).thenReturn(51L);
        Mockito.when(base1.getPartitions()).thenReturn(List.of(p1));
        Mockito.when(base2.getId()).thenReturn(52L);
        Mockito.when(base2.getPartitions()).thenReturn(List.of(p2));

        Mockito.when(p1.getId()).thenReturn(10L);
        Mockito.when(p1.getName()).thenReturn("p1");
        Mockito.when(p1.hasData()).thenReturn(true);
        Mockito.when(p1.getTso()).thenReturn(write80s);
        Mockito.when(p2.getId()).thenReturn(20L);
        Mockito.when(p2.getName()).thenReturn("p2");
        Mockito.when(p2.hasData()).thenReturn(true);
        Mockito.when(p2.getTso()).thenReturn(write80s);

        OlapTableStream s1 = Mockito.spy(new OlapTableStream(101L, "s_early", base1));
        Mockito.doReturn(base1).when(s1).getBaseTableNullable();
        Mockito.doReturn(OlapTableStream.PartitionStreamState.initial().atOffset(offset50s))
                .when(s1).getPartitionState(10L);

        AtomicLong curMs = new AtomicLong(t1);
        AtomicLong curTso = new AtomicLong(tso1);
        AtomicReference<ChangelogMonitorSnapshot> curMonitorSnap = new AtomicReference<>(null);
        // Updated monitor snapshot installed while waiting on stream 2's readLock anchors p2 at 75_000ms (85s age).
        PartitionHealth p2Cached = new PartitionHealth(20L, "p2", offset50s, false, 0L, 15.0,
                75_000L, 80_000L, StreamResumabilityChecker.Result.resumable());
        ChangelogMonitorSnapshot refreshedSnap = new ChangelogMonitorSnapshot(t2, List.of(),
                List.of(new StreamHealth("db1", "s_delayed", 102L, true, t2, System.nanoTime(),
                        15.0, StreamResumabilityChecker.Result.resumable(), Map.of(20L, p2Cached))));

        OlapTableStream s2 = Mockito.spy(new OlapTableStream(102L, "s_delayed", base2));
        Mockito.doReturn(base2).when(s2).getBaseTableNullable();
        Mockito.doReturn(OlapTableStream.PartitionStreamState.initial().atOffset(offset50s))
                .when(s2).getPartitionState(20L);
        Mockito.doAnswer(inv -> {
            inv.callRealMethod();
            curMs.set(t2);
            curTso.set(tso2);
            curMonitorSnap.set(refreshedSnap);
            return null;
        }).when(s2).readLock();

        Mockito.when(env.getTSOService()).thenReturn(tsoService);
        Mockito.when(env.getChangelogMonitor()).thenReturn(monitor);
        Mockito.when(tsoService.getStatusSnapshot()).thenAnswer(inv ->
                new TSOService.TSOStatusSnapshot(true, curTso.get(), curMs.get(), curTso.get()));
        Mockito.when(monitor.getSnapshot()).thenAnswer(inv -> curMonitorSnap.get());
        Mockito.when(catalog.getDb(1L)).thenReturn(Optional.of(db));
        Mockito.when(db.getFullName()).thenReturn("db1");
        Mockito.when(db.getTable(101L)).thenReturn(Optional.of(s1));
        Mockito.when(db.getTable(102L)).thenReturn(Optional.of(s2));

        TableStreamManager manager = Mockito.spy(new TableStreamManager());
        Mockito.doReturn(Map.of(1L, new LinkedHashSet<>(List.of(101L, 102L)))).when(manager).copyDbStreamMap();

        String previousCloudId = Config.cloud_unique_id;
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class)) {
            Config.cloud_unique_id = "";
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedEnv.when(Env::getCurrentInternalCatalog).thenReturn(catalog);

            List<TRow> rows = new ArrayList<>();
            manager.fillStreamConsumptionValuesMetadataResult(rows, null, true);
            Assertions.assertEquals(2, rows.size());

            // Stream 1 evaluated at t1 (cutoff=40s < offset=50s) with null monitor snapshot -> RESUMABLE, age=-1.0.
            TRow row1 = rows.get(0);
            Assertions.assertEquals("s_early", row1.getColumnValue().get(1).getStringVal());
            Assertions.assertEquals(-1.0, row1.getColumnValue().get(7).getDoubleVal(), 1e-6);
            Assertions.assertEquals(1L, row1.getColumnValue().get(8).getLongVal());
            Assertions.assertEquals("", row1.getColumnValue().get(9).getStringVal());

            // Stream 2 evaluated after acquiring its readLock: post-lock TSO=160s detects TTL_EXPIRED and
            // refreshed monitor snapshot supplies the 75_000ms anchor -> pendingAge = (160s - 75s) = 85.0s.
            TRow row2 = rows.get(1);
            Assertions.assertEquals("s_delayed", row2.getColumnValue().get(1).getStringVal());
            Assertions.assertEquals(85.0, row2.getColumnValue().get(7).getDoubleVal(), 1e-6);
            Assertions.assertEquals(0L, row2.getColumnValue().get(8).getLongVal());
            Assertions.assertEquals("TTL_EXPIRED", row2.getColumnValue().get(9).getStringVal());
        } finally {
            Config.cloud_unique_id = previousCloudId;
        }
    }
}
