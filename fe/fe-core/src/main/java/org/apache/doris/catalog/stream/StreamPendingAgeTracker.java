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

import org.apache.doris.tso.TSOTimestamp;

import java.util.HashMap;
import java.util.Map;

/**
 * Lightweight in-memory per-(stream, partition) pending anchor tracker.
 *
 * <p>Records caught-up observations and single pending anchors per lagging partition so continuous
 * base-table writes do not mask backlog and idle-then-write partitions report actual write age.
 * When a partition already lags on a cold tracker or after a partial offset advance without prior
 * caught-up observation, pending age is reported as unknown ({@code -1.0}) rather than understating
 * an older backlog from the latest {@code endTso}.
 */
public final class StreamPendingAgeTracker {
    public record PendingAnchor(long baselineOffset, boolean caughtUp, long oldestPendingTimeMs) {
    }

    public record AgeMeasurement(double pendingAgeSeconds, long oldestPendingTimeMs, boolean caughtUp) {
    }

    // Outer key: streamId, inner key: partitionId.
    private Map<Long, Map<Long, PendingAnchor>> anchorsByStream = new HashMap<>();

    /** Begin building the next round's active anchor map; dropped streams/partitions are naturally GC'd. */
    public Round beginRound() {
        return new Round(this, anchorsByStream);
    }

    public void clear() {
        anchorsByStream = new HashMap<>();
    }

    public static final class Round {
        private final StreamPendingAgeTracker owner;
        private final Map<Long, Map<Long, PendingAnchor>> previousAnchorsByStream;
        private final Map<Long, Map<Long, PendingAnchor>> nextAnchorsByStream = new HashMap<>();

        private Round(StreamPendingAgeTracker owner, Map<Long, Map<Long, PendingAnchor>> previousAnchorsByStream) {
            this.owner = owner;
            this.previousAnchorsByStream = previousAnchorsByStream;
        }

        /**
         * Compute the pending age of one partition and update its observation/anchor for the next round.
         *
         * @param referenceTimeMs current reference time in the TSO physical-time domain (or wall clock if
         *                        TSO is uninitialized), used only to compute elapsed seconds.
         */
        public AgeMeasurement recordPartition(long streamId, long partitionId, boolean hasData,
                Long offset, Long historicalTso, long endTso, long fallbackVisibleTimeMs, long referenceTimeMs) {
            long baseline = baselineKey(offset, historicalTso);
            if (isCaughtUp(hasData, offset, historicalTso, endTso)) {
                nextAnchorsByStream.computeIfAbsent(streamId, k -> new HashMap<>())
                        .put(partitionId, new PendingAnchor(baseline, true, 0L));
                return new AgeMeasurement(0.0, 0L, true);
            }
            Map<Long, PendingAnchor> prevStreamAnchors = previousAnchorsByStream.get(streamId);
            PendingAnchor previous = prevStreamAnchors == null ? null : prevStreamAnchors.get(partitionId);
            long oldestPendingTimeMs = 0L;
            if (historicalTso != null && historicalTso > 0) {
                // Initial snapshot reads the base table at historicalTso, which is exact even on cold start.
                oldestPendingTimeMs = tsoTimeMs(historicalTso, 0L);
            } else if (previous != null && previous.baselineOffset() == baseline) {
                if (!previous.caughtUp() && previous.oldestPendingTimeMs() > 0) {
                    oldestPendingTimeMs = previous.oldestPendingTimeMs();
                } else if (previous.caughtUp()) {
                    // Transitioned from caught-up to lagging on the same baseline: anchor from first observed write.
                    oldestPendingTimeMs = tsoTimeMs(endTso, fallbackVisibleTimeMs);
                }
            }
            if (oldestPendingTimeMs <= 0) {
                // Cold start with existing backlog or partial offset advance without catching up: unknown age.
                nextAnchorsByStream.computeIfAbsent(streamId, k -> new HashMap<>())
                        .put(partitionId, new PendingAnchor(baseline, false, 0L));
                return new AgeMeasurement(-1.0, 0L, false);
            }
            nextAnchorsByStream.computeIfAbsent(streamId, k -> new HashMap<>())
                    .put(partitionId, new PendingAnchor(baseline, false, oldestPendingTimeMs));
            double ageSeconds = Math.max(0.0, (referenceTimeMs - oldestPendingTimeMs) / 1000.0);
            return new AgeMeasurement(ageSeconds, oldestPendingTimeMs, false);
        }

        /** Preserve previous anchors for a stream whose sampling failed in this round in O(1) lookup. */
        public void retainPreviousForStream(long streamId) {
            Map<Long, PendingAnchor> prevStreamAnchors = previousAnchorsByStream.get(streamId);
            if (prevStreamAnchors != null && !prevStreamAnchors.isEmpty()) {
                nextAnchorsByStream.put(streamId, new HashMap<>(prevStreamAnchors));
            }
        }

        public void commit() {
            owner.anchorsByStream = nextAnchorsByStream;
        }
    }

    public static boolean isCaughtUp(boolean hasData, Long offset, Long historicalTso, long endTso) {
        if (!hasData) {
            return true;
        }
        return historicalTso == null && offset != null && offset >= 0 && offset == endTso;
    }

    public static long baselineKey(Long offset, Long historicalTso) {
        if (historicalTso != null) {
            // Distinguish initial-snapshot baselines from consumed offsets using negative encoding.
            return historicalTso >= 0 ? -(historicalTso + 2L) : Long.MIN_VALUE;
        }
        return offset != null && offset >= 0 ? offset : -1L;
    }

    /**
     * Extract physical time in the TSO domain without clamping against local wall clock so NTP backward
     * steps cannot pull pending anchors before TSO-domain TTL cutoffs.
     */
    public static long tsoTimeMs(long tso, long fallbackVisibleTimeMs) {
        if (tso > 0) {
            long physMs = TSOTimestamp.extractPhysicalTime(tso);
            if (physMs > 0) {
                return physMs;
            }
        }
        return fallbackVisibleTimeMs > 0 ? fallbackVisibleTimeMs : 0L;
    }
}
