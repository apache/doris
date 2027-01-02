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

import java.util.concurrent.TimeUnit;

class StreamPendingAgeTrackerTest {
    private static final long EXPIRE_NANOS = TimeUnit.SECONDS.toNanos(45);

    @Test
    void tracksIdleThenWriteMultiWriteIntervalContinuousWritesAndUnknownOnColdOrPartialLag() {
        StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
        long oldOffset = TSOTimestamp.composePhysicalTimestamp(1_000_000L);

        // Cold tracker seeing an existing backlog (no prior caught-up observation) reports unknown (-1.0)
        // rather than understating an older backlog from the latest endTso, while recording proven write time.
        long preRestartWrite = TSOTimestamp.composePhysicalTimestamp(4_990_000L);
        StreamPendingAgeTracker.Round r0 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement coldLag = r0.recordPartition(1L, 10L, true, oldOffset, null, preRestartWrite, 0L,
                5_000_000L, 5_000_000L, TimeUnit.MILLISECONDS.toNanos(5_000_000L));
        r0.commit();
        Assertions.assertEquals(-1.0, coldLag.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(0L, coldLag.oldestPendingTimeMs());
        Assertions.assertFalse(coldLag.caughtUp());

        // Round 1: consumer catches up at 5_000_000ms.
        StreamPendingAgeTracker.Round r1 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement caughtUp = r1.recordPartition(1L, 10L, true, preRestartWrite, null, preRestartWrite, 0L,
                5_000_000L, 5_000_000L, TimeUnit.MILLISECONDS.toNanos(5_000_000L));
        r1.commit();
        Assertions.assertEquals(0.0, caughtUp.pendingAgeSeconds());
        Assertions.assertTrue(caughtUp.caughtUp());
        Assertions.assertEquals(5_000_000L, caughtUp.caughtUpTimeMs());

        // Round 2: writes land at 5_001_000ms and 5_014_000ms (endTso=5_014_000ms); sampled at 5_015_000ms.
        // Anchoring to caughtUpTimeMs (5_000_000ms) reports 15.0s instead of understating to 1.0s.
        long latestBurstWriteTso = TSOTimestamp.composePhysicalTimestamp(5_014_000L);
        StreamPendingAgeTracker.Round r2 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement firstWrite = r2.recordPartition(1L, 10L, true, preRestartWrite, null, latestBurstWriteTso, 0L,
                5_015_000L, 5_015_000L, TimeUnit.MILLISECONDS.toNanos(5_015_000L));
        r2.commit();
        Assertions.assertEquals(15.0, firstWrite.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(5_000_000L, firstWrite.oldestPendingTimeMs());

        // Round 3: continuous writes advance endTso to 5_029_000ms while offset stays unchanged -> age = 30s.
        long secondWriteTso = TSOTimestamp.composePhysicalTimestamp(5_029_000L);
        StreamPendingAgeTracker.Round r3 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement continuous = r3.recordPartition(1L, 10L, true, preRestartWrite, null, secondWriteTso, 0L,
                5_030_000L, 5_030_000L, TimeUnit.MILLISECONDS.toNanos(5_030_000L));
        r3.commit();
        Assertions.assertEquals(30.0, continuous.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(5_000_000L, continuous.oldestPendingTimeMs());

        // Round 3b: partial offset advance (offset moves to latestBurstWriteTso while still lagging behind endTso)
        // cannot establish the earliest remaining unconsumed write -> reports unknown (-1.0).
        long partialEndTso = TSOTimestamp.composePhysicalTimestamp(5_034_000L);
        StreamPendingAgeTracker.Round r3b = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement partial = r3b.recordPartition(1L, 10L, true, latestBurstWriteTso, null, partialEndTso, 0L,
                5_036_000L, 5_036_000L, TimeUnit.MILLISECONDS.toNanos(5_036_000L));
        r3b.commit();
        Assertions.assertEquals(-1.0, partial.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(0L, partial.oldestPendingTimeMs());

        // Round 4: consumer catches up to partialEndTso at 5_045_000ms -> age resets to 0.
        StreamPendingAgeTracker.Round r4 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement afterCatchup = r4.recordPartition(1L, 10L, true, partialEndTso, null, partialEndTso, 0L,
                5_045_000L, 5_045_000L, TimeUnit.MILLISECONDS.toNanos(5_045_000L));
        r4.commit();
        Assertions.assertEquals(0.0, afterCatchup.pendingAgeSeconds());

        // Round 5: write at 5_050_000ms after caught-up anchors at 5_045_000ms (age = 15s at 5_060_000ms).
        long thirdWriteTso = TSOTimestamp.composePhysicalTimestamp(5_050_000L);
        StreamPendingAgeTracker.Round r5 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement nextWrite = r5.recordPartition(1L, 10L, true, partialEndTso, null, thirdWriteTso, 0L,
                5_060_000L, 5_060_000L, TimeUnit.MILLISECONDS.toNanos(5_060_000L));
        r5.commit();
        Assertions.assertEquals(15.0, nextWrite.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(5_045_000L, nextWrite.oldestPendingTimeMs());
    }

    @Test
    void retainsLaggingAnchorsAcrossFailuresDropsCaughtUpOnFailuresAndHandlesInitialSnapshot() {
        StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
        long offset = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long write1 = TSOTimestamp.composePhysicalTimestamp(114_000L);
        long write2 = TSOTimestamp.composePhysicalTimestamp(130_000L);
        long histTso = TSOTimestamp.composePhysicalTimestamp(100_000L);

        // Stream 1 (incremental): p10 transitions caught-up -> lagging, p11 stays caught-up.
        // Stream 2 (initial snapshot): exact historicalTso anchor even on cold start.
        StreamPendingAgeTracker.Round r0 = tracker.beginRound(EXPIRE_NANOS);
        r0.recordPartition(1L, 10L, true, offset, null, offset, 0L, 100_000L, 100_000L,
                TimeUnit.MILLISECONDS.toNanos(100_000L));
        r0.recordPartition(1L, 11L, true, offset, null, offset, 0L, 100_000L, 100_000L,
                TimeUnit.MILLISECONDS.toNanos(100_000L));
        AgeMeasurement hist = r0.recordPartition(2L, 20L, true, null, histTso, write1, 0L,
                125_000L, 125_000L, TimeUnit.MILLISECONDS.toNanos(125_000L));
        r0.commit();
        Assertions.assertEquals(25.0, hist.pendingAgeSeconds(), 1e-6);

        StreamPendingAgeTracker.Round r1 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement p10Lag = r1.recordPartition(1L, 10L, true, offset, null, write1, 0L,
                115_000L, 115_000L, TimeUnit.MILLISECONDS.toNanos(115_000L));
        r1.recordPartition(1L, 11L, true, offset, null, offset, 0L, 115_000L, 115_000L,
                TimeUnit.MILLISECONDS.toNanos(115_000L));
        r1.commit();
        Assertions.assertEquals(15.0, p10Lag.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(100_000L, p10Lag.oldestPendingTimeMs());

        // Round 2 fails to sample stream 1 -> retainPreviousForStream keeps p10's lagging anchor (100_000ms)
        // AND drops p11's caughtUp=true observation so writes during an outage cannot pin a stale anchor.
        StreamPendingAgeTracker.Round r2 = tracker.beginRound(EXPIRE_NANOS);
        r2.retainPreviousForStream(1L);
        r2.commit();

        // Round 3 recovers after a long gap (endTso=write2 at 140_000ms):
        // p10 retains its 100_000ms lagging anchor (age=40s) and 114_000ms proven write;
        // p11 reports unknown (-1.0) because its pre-failure caughtUp observation was dropped.
        StreamPendingAgeTracker.Round r3 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement p10Recovered = r3.recordPartition(1L, 10L, true, offset, null, write2, 0L,
                140_000L, 140_000L, TimeUnit.MILLISECONDS.toNanos(140_000L));
        AgeMeasurement p11Recovered = r3.recordPartition(1L, 11L, true, offset, null, write2, 0L,
                140_000L, 140_000L, TimeUnit.MILLISECONDS.toNanos(140_000L));
        r3.commit();
        Assertions.assertEquals(40.0, p10Recovered.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(100_000L, p10Recovered.oldestPendingTimeMs());
        Assertions.assertEquals(-1.0, p11Recovered.pendingAgeSeconds(), 1e-6);

        // invalidateCaughtUpObservations() drops caught-up observations while keeping lagging anchors.
        StreamPendingAgeTracker.Round r4 = tracker.beginRound(EXPIRE_NANOS);
        r4.recordPartition(1L, 10L, true, offset, null, write2, 0L, 145_000L, 145_000L,
                TimeUnit.MILLISECONDS.toNanos(145_000L));
        r4.recordPartition(1L, 11L, true, write2, null, write2, 0L, 145_000L, 145_000L,
                TimeUnit.MILLISECONDS.toNanos(145_000L));
        r4.commit();
        tracker.invalidateCaughtUpObservations();

        long write3 = TSOTimestamp.composePhysicalTimestamp(155_000L);
        StreamPendingAgeTracker.Round r5 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement p10AfterInvalidate = r5.recordPartition(1L, 10L, true, offset, null, write3, 0L,
                160_000L, 160_000L, TimeUnit.MILLISECONDS.toNanos(160_000L));
        AgeMeasurement p11AfterInvalidate = r5.recordPartition(1L, 11L, true, write2, null, write3, 0L,
                160_000L, 160_000L, TimeUnit.MILLISECONDS.toNanos(160_000L));
        r5.commit();
        Assertions.assertEquals(60.0, p10AfterInvalidate.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(-1.0, p11AfterInvalidate.pendingAgeSeconds(), 1e-6);
    }

    @Test
    void handlesEmptyPartitionUnboundedCaughtUpStaleCaughtUpGcClearAndTsoClockDomain() {
        StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
        long offset = TSOTimestamp.composePhysicalTimestamp(100_000L);
        long write1 = TSOTimestamp.composePhysicalTimestamp(110_000L);
        long write2 = TSOTimestamp.composePhysicalTimestamp(120_000L);

        // Empty partition transitions cleanly to lagging on first write within freshness window.
        StreamPendingAgeTracker.Round r0 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement empty = r0.recordPartition(1L, 10L, false, null, null, -1L, 0L,
                105_000L, 105_000L, TimeUnit.MILLISECONDS.toNanos(105_000L));
        Assertions.assertEquals(0.0, empty.pendingAgeSeconds());
        // Record partition 11 as caught-up at offset, partition 12 for stale-caught-up expiration check,
        // and partition 13 with caughtUpTsoTimeMs=0L (uninitialized TSO or unpublished txn -> suppresses anchor).
        r0.recordPartition(1L, 11L, true, offset, null, offset, 0L, 105_000L, 105_000L,
                TimeUnit.MILLISECONDS.toNanos(105_000L));
        r0.recordPartition(1L, 12L, true, offset, null, offset, 0L, 105_000L, 105_000L,
                TimeUnit.MILLISECONDS.toNanos(105_000L));
        AgeMeasurement p13Unbounded = r0.recordPartition(1L, 13L, true, offset, null, offset, 0L, 105_000L, 0L,
                TimeUnit.MILLISECONDS.toNanos(105_000L));
        Assertions.assertEquals(0.0, p13Unbounded.pendingAgeSeconds());
        Assertions.assertFalse(p13Unbounded.caughtUp());
        r0.commit();

        StreamPendingAgeTracker.Round r1 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement p10FirstWrite = r1.recordPartition(1L, 10L, true, null, null, write1, 0L,
                115_000L, 115_000L, TimeUnit.MILLISECONDS.toNanos(115_000L));
        AgeMeasurement p11FirstWrite = r1.recordPartition(1L, 11L, true, offset, null, write1, 0L,
                115_000L, 115_000L, TimeUnit.MILLISECONDS.toNanos(115_000L));
        // Stale caught-up observation (> 45s elapsed) refuses to anchor and reports unknown (-1.0).
        AgeMeasurement p12StaleCaughtUp = r1.recordPartition(1L, 12L, true, offset, null, write1, 0L,
                160_000L, 160_000L, TimeUnit.MILLISECONDS.toNanos(160_000L));
        // Partition 13 had no TSO-domain caughtUp bound -> reports unknown (-1.0) on first lag.
        AgeMeasurement p13LagAfterUnbounded = r1.recordPartition(1L, 13L, true, offset, null, write1, 0L,
                115_000L, 115_000L, TimeUnit.MILLISECONDS.toNanos(115_000L));
        r1.commit();
        Assertions.assertEquals(10.0, p10FirstWrite.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(10.0, p11FirstWrite.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(-1.0, p12StaleCaughtUp.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(-1.0, p13LagAfterUnbounded.pendingAgeSeconds(), 1e-6);

        // Fresh prior caught-up anchor (observed at t=105s) is preserved unchanged across a transient
        // caughtUpTsoTimeMs=0 round (e.g., unpublished txn on another partition) without extending its expiry.
        StreamPendingAgeTracker preserveTracker = new StreamPendingAgeTracker();
        StreamPendingAgeTracker.Round pR0 = preserveTracker.beginRound(EXPIRE_NANOS);
        pR0.recordPartition(1L, 20L, true, offset, null, offset, 0L, 105_000L, 105_000L,
                TimeUnit.MILLISECONDS.toNanos(105_000L));
        pR0.recordPartition(1L, 21L, true, offset, null, offset, 0L, 105_000L, 105_000L,
                TimeUnit.MILLISECONDS.toNanos(105_000L));
        pR0.commit();

        StreamPendingAgeTracker.Round pR1 = preserveTracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement p20Held = pR1.recordPartition(1L, 20L, true, offset, null, offset, 0L, 125_000L, 0L,
                TimeUnit.MILLISECONDS.toNanos(125_000L));
        AgeMeasurement p21Held = pR1.recordPartition(1L, 21L, true, offset, null, offset, 0L, 125_000L, 0L,
                TimeUnit.MILLISECONDS.toNanos(125_000L));
        pR1.commit();
        Assertions.assertEquals(0.0, p20Held.pendingAgeSeconds(), 1e-6);
        Assertions.assertFalse(p20Held.caughtUp());
        Assertions.assertFalse(p21Held.caughtUp());

        // At t=140s (35s <= 45s from original t=105s observation): p20 still anchors to 105_000ms (age=35s).
        // At t=155s (50s > 45s from original t=105s, even though only 30s from t=125s): p21 expires to -1.0.
        StreamPendingAgeTracker.Round pR2 = preserveTracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement p20StillValid = pR2.recordPartition(1L, 20L, true, offset, null, write2, 0L,
                140_000L, 140_000L, TimeUnit.MILLISECONDS.toNanos(140_000L));
        AgeMeasurement p21Expired = pR2.recordPartition(1L, 21L, true, offset, null, write2, 0L,
                155_000L, 155_000L, TimeUnit.MILLISECONDS.toNanos(155_000L));
        pR2.commit();
        Assertions.assertEquals(35.0, p20StillValid.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(105_000L, p20StillValid.oldestPendingTimeMs());
        Assertions.assertEquals(-1.0, p21Expired.pendingAgeSeconds(), 1e-6);

        // Omitting partition 11 in next round GCs its anchor -> reappearing lagging without caught-up is unknown (-1).
        StreamPendingAgeTracker.Round r2 = tracker.beginRound(EXPIRE_NANOS);
        r2.recordPartition(1L, 10L, true, null, null, write2, 0L, 125_000L, 125_000L,
                TimeUnit.MILLISECONDS.toNanos(125_000L));
        r2.commit();

        StreamPendingAgeTracker.Round r3 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement p11Reappeared = r3.recordPartition(1L, 11L, true, offset, null, write2, 0L,
                125_000L, 125_000L, TimeUnit.MILLISECONDS.toNanos(125_000L));
        // p10 still retains 105_000ms anchor (20s age at 125_000ms).
        AgeMeasurement p10StillAnchored = r3.recordPartition(1L, 10L, true, null, null, write2, 0L,
                125_000L, 125_000L, TimeUnit.MILLISECONDS.toNanos(125_000L));
        r3.commit();
        Assertions.assertEquals(-1.0, p11Reappeared.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(20.0, p10StillAnchored.pendingAgeSeconds(), 1e-6);

        // clear() drops p10's anchor -> next round without caught-up reports unknown (-1), proving clear() worked.
        tracker.clear();
        StreamPendingAgeTracker.Round r4 = tracker.beginRound(EXPIRE_NANOS);
        r4.retainPreviousForStream(1L);
        AgeMeasurement afterClear = r4.recordPartition(1L, 10L, true, null, null, write2, 0L,
                130_000L, 130_000L, TimeUnit.MILLISECONDS.toNanos(130_000L));
        r4.commit();
        Assertions.assertEquals(-1.0, afterClear.pendingAgeSeconds(), 1e-6);

        // TSO physical time is NOT clamped down to lagging wall clock (protects TTL comparisons under NTP backward step).
        long futureTso = TSOTimestamp.composePhysicalTimestamp(200_000L);
        Assertions.assertEquals(200_000L, StreamPendingAgeTracker.tsoTimeMs(futureTso, 0L));
        // Fallback to visible time only when TSO has 0 physical time.
        Assertions.assertEquals(90_000L, StreamPendingAgeTracker.tsoTimeMs(100L, 90_000L));
        Assertions.assertEquals(0L, StreamPendingAgeTracker.tsoTimeMs(100L, 0L));
    }

    @Test
    void handlesObservedWriteEarlierThanCaughtUpStalledBoundAndDeferredRetentionExpiry() {
        StreamPendingAgeTracker tracker = new StreamPendingAgeTracker();
        long offset = TSOTimestamp.composePhysicalTimestamp(100_000L);

        // 1. observedWriteTimeMs < previous.caughtUpTimeMs() uses observedWriteTimeMs in Math.min.
        StreamPendingAgeTracker.Round r0 = tracker.beginRound(EXPIRE_NANOS);
        r0.recordPartition(1L, 10L, true, offset, null, offset, 0L,
                110_000L, 110_000L, TimeUnit.MILLISECONDS.toNanos(110_000L));
        // 2. Partition 20 starts caught up at 100s; subsequent stalled committedTso (still 100s) must not extend TTL.
        r0.recordPartition(1L, 20L, true, offset, null, offset, 0L,
                100_000L, 100_000L, TimeUnit.MILLISECONDS.toNanos(100_000L));
        // 3. Partition 30 receives a stale pre-failover committedTso (referenceTimeMs - caughtUpTsoTimeMs > 45s).
        AgeMeasurement staleBound = r0.recordPartition(1L, 30L, true, offset, null, offset, 0L,
                200_000L, 100_000L, TimeUnit.MILLISECONDS.toNanos(200_000L));
        Assertions.assertEquals(0.0, staleBound.pendingAgeSeconds(), 1e-6);
        Assertions.assertFalse(staleBound.caughtUp());
        // 4. Stream 2 tests retainPreviousUnchangedForStream() preserving caught-up without extending expiry.
        r0.recordPartition(2L, 40L, true, offset, null, offset, 0L,
                100_000L, 100_000L, TimeUnit.MILLISECONDS.toNanos(100_000L));
        r0.commit();

        long earlierWrite = TSOTimestamp.composePhysicalTimestamp(105_000L);
        long freshWrite = TSOTimestamp.composePhysicalTimestamp(120_000L);
        StreamPendingAgeTracker.Round r1 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement p10Min = r1.recordPartition(1L, 10L, true, offset, null, earlierWrite, 0L,
                125_000L, 125_000L, TimeUnit.MILLISECONDS.toNanos(125_000L));
        // Stalled committedTso=100s at t=130s must NOT refresh observedNanos from 100s to 130s.
        AgeMeasurement p20Stalled = r1.recordPartition(1L, 20L, true, offset, null, offset, 0L,
                130_000L, 100_000L, TimeUnit.MILLISECONDS.toNanos(130_000L));
        // Stale pre-failover committedTso on p30 left no anchor -> lag reports -1.0.
        AgeMeasurement p30Lag = r1.recordPartition(1L, 30L, true, offset, null, freshWrite, 0L,
                205_000L, 205_000L, TimeUnit.MILLISECONDS.toNanos(205_000L));
        r1.retainPreviousUnchangedForStream(2L);
        r1.commit();

        Assertions.assertEquals(105_000L, p10Min.oldestPendingTimeMs());
        Assertions.assertEquals(20.0, p10Min.pendingAgeSeconds(), 1e-6);
        Assertions.assertFalse(p20Stalled.caughtUp());
        Assertions.assertEquals(-1.0, p30Lag.pendingAgeSeconds(), 1e-6);

        // At t=150s (50s > 45s since t=100s): both p20 (stalled) and stream 2 p40 (deferred unchanged) expire to -1.0.
        StreamPendingAgeTracker.Round r2 = tracker.beginRound(EXPIRE_NANOS);
        AgeMeasurement p20Expired = r2.recordPartition(1L, 20L, true, offset, null, freshWrite, 0L,
                150_000L, 150_000L, TimeUnit.MILLISECONDS.toNanos(150_000L));
        AgeMeasurement p40Expired = r2.recordPartition(2L, 40L, true, offset, null, freshWrite, 0L,
                150_000L, 150_000L, TimeUnit.MILLISECONDS.toNanos(150_000L));
        r2.commit();
        Assertions.assertEquals(-1.0, p20Expired.pendingAgeSeconds(), 1e-6);
        Assertions.assertEquals(-1.0, p40Expired.pendingAgeSeconds(), 1e-6);
    }
}
