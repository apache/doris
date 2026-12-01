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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.thrift.TRow;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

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
}
