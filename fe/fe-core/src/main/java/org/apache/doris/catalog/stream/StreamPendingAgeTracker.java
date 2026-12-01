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
 * <p>Keeps one anchor per lagging partition so continuous base-table writes do not mask backlog
 * and idle-then-write partitions report the actual write age rather than the idle duration.
 */
public final class StreamPendingAgeTracker {
    public record PendingAnchor(long baselineOffset, long oldestPendingTimeMs) {
    }

    public record AgeMeasurement(double pendingAgeSeconds, long oldestPendingTimeMs) {
    }

    // Outer key: streamId, inner key: partitionId.
    private Map<Long, Map<Long, PendingAnchor>> anchorsByStream = new HashMap<>();

    /** Begin building the next round's active anchor map; dropped or caught-up partitions are naturally GC'd. */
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
         * Compute the pending age of one partition and update its anchor for the next round.
         */
        public AgeMeasurement recordPartition(long streamId, long partitionId, boolean hasData,
                Long offset, Long historicalTso, long endTso, long fallbackVisibleTimeMs, long sampleTimeMs) {
            if (isCaughtUp(hasData, offset, historicalTso, endTso)) {
                return new AgeMeasurement(0.0, 0L);
            }
            long baseline = baselineKey(offset, historicalTso);
            Map<Long, PendingAnchor> prevStreamAnchors = previousAnchorsByStream.get(streamId);
            PendingAnchor previous = prevStreamAnchors == null ? null : prevStreamAnchors.get(partitionId);
            long oldestPendingTimeMs;
            if (previous != null && previous.baselineOffset() == baseline) {
                oldestPendingTimeMs = previous.oldestPendingTimeMs();
            } else {
                oldestPendingTimeMs = anchorTimeMs(historicalTso, endTso, fallbackVisibleTimeMs, sampleTimeMs);
            }
            if (oldestPendingTimeMs <= 0) {
                return new AgeMeasurement(-1.0, 0L);
            }
            nextAnchorsByStream.computeIfAbsent(streamId, k -> new HashMap<>())
                    .put(partitionId, new PendingAnchor(baseline, oldestPendingTimeMs));
            double ageSeconds = Math.max(0.0, (sampleTimeMs - oldestPendingTimeMs) / 1000.0);
            return new AgeMeasurement(ageSeconds, oldestPendingTimeMs);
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

    public static long anchorTimeMs(Long historicalTso, long endTso, long fallbackVisibleTimeMs, long sampleTimeMs) {
        if (historicalTso != null && historicalTso > 0) {
            long histMs = TSOTimestamp.extractPhysicalTime(historicalTso);
            if (histMs > 0) {
                return Math.min(sampleTimeMs, histMs);
            }
        }
        if (endTso > 0) {
            long endMs = TSOTimestamp.extractPhysicalTime(endTso);
            if (endMs > 0) {
                return Math.min(sampleTimeMs, endMs);
            }
        }
        if (fallbackVisibleTimeMs > 0) {
            return Math.min(sampleTimeMs, fallbackVisibleTimeMs);
        }
        return sampleTimeMs;
    }
}
