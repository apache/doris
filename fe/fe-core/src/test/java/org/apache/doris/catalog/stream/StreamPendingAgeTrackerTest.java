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

import org.apache.doris.catalog.stream.StreamPendingAgeTracker.AgeMeasurement;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class StreamPendingAgeTrackerTest {
    @Test
    void tracksIdleThenWriteContinuousWritesAndReportsUnknownOnColdOrPartialLag() {
        StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
        long oldOffset = TSOTimestamp.composePhysicalTimestamp(1_000_000L);

        // Cold tracker seeing an existing backlog (no prior caught-up observation) reports unknown (-1.0)
        // rather than understating an older backlog from the latest endTso.
        long preRestartWrite = TSOTimestamp.composePhysicalTimestamp(4_990_000L);
        StreamPendingAgeTracker.Round r0 = tracker.beginRound();
        AgeMeasurement coldLag = r0.recordPartition(1L, 10L, true, oldOffset, null, preRestartWrite, 0L, 5_000_000L);
        r0.commit();
        Assertions.assertEquals(-1.0, coldLag.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(0L, coldLag.oldestPendingTimeMs());
        Assertions.assertFalse(coldLag.caughtUp());

        // Round 1: consumer catches up after long idle period.
        StreamPendingAgeTracker.Round r1 = tracker.beginRound();
        AgeMeasurement caughtUp = r1.recordPartition(
                1L, 10L, true, preRestartWrite, null, preRestartWrite, 0L, 5_000_000L);
        r1.commit();
        Assertions.assertEquals(0.0, caughtUp.pendingAgeSeconds());
        Assertions.assertTrue(caughtUp.caughtUp());

        // Round 2: first write after caught-up lands at 5_010_000ms; sampled at 5_015_000ms -> age = 5s.
        long firstWriteTso = TSOTimestamp.composePhysicalTimestamp(5_010_000L);
        StreamPendingAgeTracker.Round r2 = tracker.beginRound();
        AgeMeasurement firstWrite = r2.recordPartition(
                1L, 10L, true, preRestartWrite, null, firstWriteTso, 0L, 5_015_000L);
        r2.commit();
        Assertions.assertEquals(5.0, firstWrite.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(5_010_000L, firstWrite.oldestPendingTimeMs());

        // Round 3: continuous writes advance endTso to 5_029_000ms while offset stays unchanged -> age = 20s.
        long secondWriteTso = TSOTimestamp.composePhysicalTimestamp(5_029_000L);
        StreamPendingAgeTracker.Round r3 = tracker.beginRound();
        AgeMeasurement continuous = r3.recordPartition(
                1L, 10L, true, preRestartWrite, null, secondWriteTso, 0L, 5_030_000L);
        r3.commit();
        Assertions.assertEquals(20.0, continuous.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(5_010_000L, continuous.oldestPendingTimeMs());

        // Round 3b: partial offset advance (offset moves to firstWriteTso while still lagging behind endTso)
        // cannot establish the earliest remaining unconsumed write -> reports unknown (-1.0).
        long partialEndTso = TSOTimestamp.composePhysicalTimestamp(5_034_000L);
        StreamPendingAgeTracker.Round r3b = tracker.beginRound();
        AgeMeasurement partial = r3b.recordPartition(
                1L, 10L, true, firstWriteTso, null, partialEndTso, 0L, 5_036_000L);
        r3b.commit();
        Assertions.assertEquals(-1.0, partial.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(0L, partial.oldestPendingTimeMs());

        // Round 4: consumer catches up to partialEndTso -> age resets to 0.
        StreamPendingAgeTracker.Round r4 = tracker.beginRound();
        AgeMeasurement afterCatchup = r4.recordPartition(
                1L, 10L, true, partialEndTso, null, partialEndTso, 0L, 5_045_000L);
        r4.commit();
        Assertions.assertEquals(0.0, afterCatchup.pendingAgeSeconds());

        // Round 5: another write at 5_050_000ms after caught-up anchors cleanly at 5_050_000ms.
        long thirdWriteTso = TSOTimestamp.composePhysicalTimestamp(5_050_000L);
        StreamPendingAgeTracker.Round r5 = tracker.beginRound();
        AgeMeasurement nextWrite = r5.recordPartition(
                1L, 10L, true, partialEndTso, null, thirdWriteTso, 0L, 5_060_000L);
        r5.commit();
        Assertions.assertEquals(10.0, nextWrite.pendingAgeSeconds(), 1e-6);
    }

    @Test
    void retainsAnchorsOnStreamFailureAndHandlesInitialSnapshot() {
        StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
        long histTso = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long endTso = TSOTimestamp.composePhysicalTimestamp(120_000L);

        // Initial snapshot is exact even on cold tracker.
        StreamPendingAgeTracker.Round r1 = tracker.beginRound();
        AgeMeasurement hist = r1.recordPartition(2L, 20L, true, null, histTso, endTso, 0L, 125_000L);
        r1.commit();
        Assertions.assertEquals(25.0, hist.pendingAgeSeconds(), 1e-6);

        // Round 2 fails to sample stream 2 -> retainPreviousForStream keeps its anchor.
        StreamPendingAgeTracker.Round r2 = tracker.beginRound();
        r2.retainPreviousForStream(2L);
        r2.commit();

        // Round 3 recovers -> anchor at 100_000ms is still preserved.
        StreamPendingAgeTracker.Round r3 = tracker.beginRound();
        AgeMeasurement recovered = r3.recordPartition(2L, 20L, true, null, histTso, endTso, 0L, 140_000L);
        r3.commit();
        Assertions.assertEquals(40.0, recovered.pendingAgeSeconds(), 1e-6);
    }

    @Test
    void handlesEmptyPartitionDroppedPartitionGcClearAndTsoClockDomain() {
        StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
        long offset = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long write1 = TSOTimestamp.composePhysicalTimestamp(110_000L);
        long write2 = TSOTimestamp.composePhysicalTimestamp(120_000L);

        // Empty partition transitions cleanly to lagging on first write.
        StreamPendingAgeTracker.Round r0 = tracker.beginRound();
        AgeMeasurement empty = r0.recordPartition(1L, 10L, false, null, null, -1L, 0L, 105_000L);
        Assertions.assertEquals(0.0, empty.pendingAgeSeconds());
        // Record partition 11 as caught-up at offset, then lagging at write1.
        r0.recordPartition(1L, 11L, true, offset, null, offset, 0L, 105_000L);
        r0.commit();

        StreamPendingAgeTracker.Round r1 = tracker.beginRound();
        AgeMeasurement p10FirstWrite = r1.recordPartition(1L, 10L, true, null, null, write1, 0L, 115_000L);
        AgeMeasurement p11FirstWrite = r1.recordPartition(1L, 11L, true, offset, null, write1, 0L, 115_000L);
        r1.commit();
        Assertions.assertEquals(5.0, p10FirstWrite.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(5.0, p11FirstWrite.pendingAgeSeconds(), 1e-6);

        // Omitting partition 11 in next round GCs its anchor -> reappearing lagging without caught-up is unknown (-1).
        StreamPendingAgeTracker.Round r2 = tracker.beginRound();
        r2.recordPartition(1L, 10L, true, null, null, write2, 0L, 125_000L);
        r2.commit();

        StreamPendingAgeTracker.Round r3 = tracker.beginRound();
        AgeMeasurement p11Reappeared = r3.recordPartition(1L, 11L, true, offset, null, write2, 0L, 125_000L);
        // p10 still retains write1 anchor (110_000ms -> 15s age).
        AgeMeasurement p10StillAnchored = r3.recordPartition(1L, 10L, true, null, null, write2, 0L, 125_000L);
        r3.commit();
        Assertions.assertEquals(-1.0, p11Reappeared.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(15.0, p10StillAnchored.pendingAgeSeconds(), 1e-6);

        // clear() drops p10's write1 anchor -> next round without caught-up reports unknown (-1), proving clear() worked.
        tracker.clear();
        StreamPendingAgeTracker.Round r4 = tracker.beginRound();
        r4.retainPreviousForStream(1L);
        AgeMeasurement afterClear = r4.recordPartition(1L, 10L, true, null, null, write2, 0L, 130_000L);
        r4.commit();
        Assertions.assertEquals(-1.0, afterClear.pendingAgeSeconds(), 1e-6);

        // TSO physical time is NOT clamped down to lagging wall clock (protects TTL comparisons under NTP backward step).
        long futureTso = TSOTimestamp.composePhysicalTimestamp(200_000L);
        Assertions.assertEquals(200_000L, StreamPendingAgeTracker.tsoTimeMs(futureTso, 0L));
        // Fallback to visible time only when TSO has 0 physical time.
        Assertions.assertEquals(90_000L, StreamPendingAgeTracker.tsoTimeMs(100L, 90_000L));
        Assertions.assertEquals(0L, StreamPendingAgeTracker.tsoTimeMs(100L, 0L));
    }
}
