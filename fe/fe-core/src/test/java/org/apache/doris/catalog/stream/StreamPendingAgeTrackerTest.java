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
    void tracksIdleThenWriteAndContinuousWritesWithoutMaskingBacklog() {
        StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
        long oldOffset = TSOTimestamp.composePhysicalTimestamp(1_000_000L);

        // Round 1: caught up after long idle period.
        StreamPendingAgeTracker.Round r1 = tracker.beginRound();
        AgeMeasurement caughtUp = r1.recordPartition(1L, 10L, true, oldOffset, null, oldOffset, 0L, 5_000_000L);
        r1.commit();
        Assertions.assertEquals(0.0, caughtUp.pendingAgeSeconds());

        // Round 2: first write after 4000s idle lands at 5_010_000ms; sampled at 5_015_000ms -> age = 5s (not 4015s).
        long firstWriteTso = TSOTimestamp.composePhysicalTimestamp(5_010_000L);
        StreamPendingAgeTracker.Round r2 = tracker.beginRound();
        AgeMeasurement firstWrite = r2.recordPartition(1L, 10L, true, oldOffset, null, firstWriteTso, 0L, 5_015_000L);
        r2.commit();
        Assertions.assertEquals(5.0, firstWrite.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(5_010_000L, firstWrite.oldestPendingTimeMs());

        // Round 3: continuous writes advance endTso to 5_029_000ms while offset stays at oldOffset -> age = 20s.
        long secondWriteTso = TSOTimestamp.composePhysicalTimestamp(5_029_000L);
        StreamPendingAgeTracker.Round r3 = tracker.beginRound();
        AgeMeasurement continuous = r3.recordPartition(1L, 10L, true, oldOffset, null, secondWriteTso, 0L, 5_030_000L);
        r3.commit();
        Assertions.assertEquals(20.0, continuous.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(5_010_000L, continuous.oldestPendingTimeMs());

        // Round 3b: partial offset advance re-anchors on the new baseline.
        long partialEndTso = TSOTimestamp.composePhysicalTimestamp(5_034_000L);
        StreamPendingAgeTracker.Round r3b = tracker.beginRound();
        AgeMeasurement partial = r3b.recordPartition(1L, 10L, true, firstWriteTso, null, partialEndTso, 0L, 5_036_000L);
        r3b.commit();
        Assertions.assertEquals(2.0, partial.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(5_034_000L, partial.oldestPendingTimeMs());

        // Round 4: consumer catches up to partialEndTso -> age resets to 0.
        StreamPendingAgeTracker.Round r4 = tracker.beginRound();
        AgeMeasurement afterCatchup = r4.recordPartition(
                1L, 10L, true, partialEndTso, null, partialEndTso, 0L, 5_045_000L);
        r4.commit();
        Assertions.assertEquals(0.0, afterCatchup.pendingAgeSeconds());

        // Round 5: another write at 5_050_000ms anchors cleanly at 5_050_000ms.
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
    void handlesEmptyPartitionDroppedPartitionGcClearAndAnchorFallbacks() {
        StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
        long offset = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long write1 = TSOTimestamp.composePhysicalTimestamp(110_000L);
        long write2 = TSOTimestamp.composePhysicalTimestamp(120_000L);

        // Empty partition reports 0.0 regardless of offset/endTso.
        StreamPendingAgeTracker.Round r0 = tracker.beginRound();
        AgeMeasurement empty = r0.recordPartition(1L, 10L, false, null, null, write1, 0L, 150_000L);
        Assertions.assertEquals(0.0, empty.pendingAgeSeconds());
        // Record partition 11 so we can verify GC when omitted in the next round.
        r0.recordPartition(1L, 11L, true, offset, null, write1, 0L, 115_000L);
        r0.commit();

        // Next round omits partition 11 (simulating dropped partition) -> anchor is GC'd.
        StreamPendingAgeTracker.Round r1 = tracker.beginRound();
        r1.commit();
        StreamPendingAgeTracker.Round r2 = tracker.beginRound();
        AgeMeasurement reappeared = r2.recordPartition(1L, 11L, true, offset, null, write2, 0L, 125_000L);
        r2.commit();
        Assertions.assertEquals(5.0, reappeared.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(120_000L, reappeared.oldestPendingTimeMs());

        // clear() drops all anchors.
        tracker.clear();
        StreamPendingAgeTracker.Round r3 = tracker.beginRound();
        r3.retainPreviousForStream(1L);
        AgeMeasurement afterClear = r3.recordPartition(1L, 11L, true, offset, null, write2, 0L, 130_000L);
        r3.commit();
        Assertions.assertEquals(10.0, afterClear.pendingAgeSeconds(), 1e-6);

        // Fallback chain: fallbackVisibleTimeMs when endTso has 0 physical time, then sampleTimeMs; clock skew clamped.
        Assertions.assertEquals(90_000L, StreamPendingAgeTracker.anchorTimeMs(null, 100L, 90_000L, 100_000L));
        Assertions.assertEquals(100_000L, StreamPendingAgeTracker.anchorTimeMs(null, 100L, 0L, 100_000L));
        // Future TSO clamped to sampleTimeMs so age is never negative.
        long futureTso = TSOTimestamp.composePhysicalTimestamp(200_000L);
        Assertions.assertEquals(100_000L, StreamPendingAgeTracker.anchorTimeMs(null, futureTso, 0L, 100_000L));
    }
}
