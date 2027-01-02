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

import org.apache.doris.changelog.ChangelogMonitor;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.tso.TSOTimestamp;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Lightweight in-memory per-(stream, partition) pending anchor tracker.
 *
 * <p>Records caught-up observations (with TSO-domain time and monotonic freshness timestamp) and single
 * pending anchors per lagging partition so continuous base-table writes do not mask backlog. On a fresh
 * caught-up-to-lagging transition, pending age anchors at {@code min(caughtUpTimeMs, endTsoTimeMs)} so
 * multiple writes landing between two sampling ticks never understate the oldest pending write. Cold-start
 * lag, partial offset advances, or lag after a monitoring outage/stale caught-up observation report unknown
 * ({@code -1.0}).
 */
public final class StreamPendingAgeTracker {
    public record PendingAnchor(long baselineOffset, boolean caughtUp, long caughtUpTimeMs,
            long caughtUpObservedNanos, long oldestPendingTimeMs) {
    }

    public record AgeMeasurement(double pendingAgeSeconds, long oldestPendingTimeMs,
            boolean caughtUp, long caughtUpTimeMs) {
    }

    // Outer key: streamId, inner key: partitionId.
    private Map<Long, Map<Long, PendingAnchor>> anchorsByStream = new HashMap<>();
    // Starting stream index for the next Cloud chunked fetch round after rate-limit / budget truncation.
    private int nextCloudStreamIndex;
    // Fresh partial slice progress per wide Cloud stream interrupted by rate limiting.
    private Map<Cloud.TableStreamIdentityPB, OlapStreamMonitorCollector.CloudFetchResult> cloudPartialFetches =
            new HashMap<>();

    /** Begin building the next round's active anchor map; dropped streams/partitions are naturally GC'd. */
    public Round beginRound() {
        return beginRound(ChangelogMonitor.getSnapshotExpireNanos());
    }

    public Round beginRound(long caughtUpExpireNanos) {
        return new Round(this, anchorsByStream, caughtUpExpireNanos);
    }

    public void clear() {
        anchorsByStream = new HashMap<>();
        nextCloudStreamIndex = 0;
        cloudPartialFetches = new HashMap<>();
    }

    public int getNextCloudStreamIndex() {
        return nextCloudStreamIndex;
    }

    public void setNextCloudStreamIndex(int nextCloudStreamIndex) {
        this.nextCloudStreamIndex = Math.max(0, nextCloudStreamIndex);
    }

    Map<Cloud.TableStreamIdentityPB, OlapStreamMonitorCollector.CloudFetchResult> getCloudPartialFetches() {
        return cloudPartialFetches;
    }

    void setCloudPartialFetches(
            Map<Cloud.TableStreamIdentityPB, OlapStreamMonitorCollector.CloudFetchResult> cloudPartialFetches) {
        this.cloudPartialFetches = cloudPartialFetches;
    }

    /** Drop caught-up observations after a round-level failure while retaining already-lagging anchors. */
    public void invalidateCaughtUpObservations() {
        cloudPartialFetches = new HashMap<>();
        Map<Long, Map<Long, PendingAnchor>> filtered = new HashMap<>();
        for (Map.Entry<Long, Map<Long, PendingAnchor>> streamEntry : anchorsByStream.entrySet()) {
            Map<Long, PendingAnchor> retained = filterLaggingAnchors(streamEntry.getValue());
            if (!retained.isEmpty()) {
                filtered.put(streamEntry.getKey(), retained);
            }
        }
        anchorsByStream = filtered;
    }

    private static Map<Long, PendingAnchor> filterLaggingAnchors(Map<Long, PendingAnchor> streamAnchors) {
        Map<Long, PendingAnchor> retained = new HashMap<>();
        for (Map.Entry<Long, PendingAnchor> entry : streamAnchors.entrySet()) {
            PendingAnchor anchor = entry.getValue();
            if (!anchor.caughtUp() && anchor.oldestPendingTimeMs() > 0) {
                retained.put(entry.getKey(), anchor);
            }
        }
        return retained;
    }

    public static final class Round {
        private final StreamPendingAgeTracker owner;
        private final Map<Long, Map<Long, PendingAnchor>> previousAnchorsByStream;
        private final long caughtUpExpireNanos;
        private final Map<Long, Map<Long, PendingAnchor>> nextAnchorsByStream = new HashMap<>();

        private Round(StreamPendingAgeTracker owner, Map<Long, Map<Long, PendingAnchor>> previousAnchorsByStream,
                long caughtUpExpireNanos) {
            this.owner = owner;
            this.previousAnchorsByStream = previousAnchorsByStream;
            this.caughtUpExpireNanos = caughtUpExpireNanos;
        }

        /**
         * Compute the pending age of one partition and update its observation/anchor for the next round.
         *
         * @param referenceTimeMs  current reference time in the TSO physical-time domain (or wall clock if
         *                         TSO is uninitialized), used to compute elapsed seconds.
         * @param caughtUpTsoTimeMs TSO-domain lower-bound timestamp guaranteeing no unconsumed writes exist at
         *                         or before this time ({@code <= 0} when TSO is uninitialized or unpublished
         *                         committed transactions exist on the base table, suppressing caught-up anchoring).
         * @param sampleTimeNanos  monotonic sample timestamp used to gate freshness of prior caught-up observations.
         */
        public AgeMeasurement recordPartition(long streamId, long partitionId, boolean hasData,
                Long offset, Long historicalTso, long endTso, long fallbackVisibleTimeMs, long referenceTimeMs,
                long caughtUpTsoTimeMs, long sampleTimeNanos) {
            return recordPartition(streamId, partitionId, hasData, offset, historicalTso, endTso,
                    fallbackVisibleTimeMs, referenceTimeMs, caughtUpTsoTimeMs, sampleTimeNanos, 0L);
        }

        public AgeMeasurement recordPartition(long streamId, long partitionId, boolean hasData,
                Long offset, Long historicalTso, long endTso, long fallbackVisibleTimeMs, long referenceTimeMs,
                long caughtUpTsoTimeMs, long sampleTimeNanos, long caughtUpBoundLagMs) {
            long baseline = baselineKey(offset, historicalTso);
            if (isCaughtUp(hasData, offset, historicalTso, endTso)) {
                Map<Long, PendingAnchor> prevStream = previousAnchorsByStream.get(streamId);
                PendingAnchor prev = prevStream == null ? null : prevStream.get(partitionId);
                boolean hasFreshPrevCaughtUp = prev != null && prev.caughtUp() && prev.baselineOffset() == baseline
                        && prev.caughtUpTimeMs() > 0
                        && sampleTimeNanos - prev.caughtUpObservedNanos() <= caughtUpExpireNanos;
                long clampedLagMs = Math.max(0L, caughtUpBoundLagMs);
                long expireMs = TimeUnit.NANOSECONDS.toMillis(caughtUpExpireNanos);
                long effectiveObservedNanos = sampleTimeNanos - TimeUnit.MILLISECONDS.toNanos(clampedLagMs);
                boolean freshCaughtUpBound = caughtUpTsoTimeMs > 0
                        && clampedLagMs <= expireMs
                        && (referenceTimeMs <= 0 || referenceTimeMs - caughtUpTsoTimeMs <= expireMs);
                boolean advancingBound = !hasFreshPrevCaughtUp || caughtUpTsoTimeMs > prev.caughtUpTimeMs();
                if (freshCaughtUpBound && advancingBound) {
                    nextAnchorsByStream.computeIfAbsent(streamId, k -> new HashMap<>())
                            .put(partitionId, new PendingAnchor(
                                    baseline, true, caughtUpTsoTimeMs, effectiveObservedNanos, 0L));
                    return new AgeMeasurement(0.0, 0L, true, caughtUpTsoTimeMs);
                }
                if (hasFreshPrevCaughtUp) {
                    // Carry forward a still-fresh caught-up anchor unchanged (without extending its expiry)
                    // so transient publish windows, stalled committedTso, or TSO gaps do not wipe or falsely
                    // refresh an already-proven lower bound.
                    nextAnchorsByStream.computeIfAbsent(streamId, k -> new HashMap<>()).put(partitionId, prev);
                }
                // TSO uninitialized, stale/stalled committedTso, or unpublished committed txns exist: report 0.0
                // while caught up without recording or refreshing a caught-up observation.
                return new AgeMeasurement(0.0, 0L, false, 0L);
            }
            Map<Long, PendingAnchor> prevStreamAnchors = previousAnchorsByStream.get(streamId);
            PendingAnchor previous = prevStreamAnchors == null ? null : prevStreamAnchors.get(partitionId);
            long observedWriteTimeMs = tsoTimeMs(endTso, fallbackVisibleTimeMs);
            long oldestPendingTimeMs = 0L;
            if (historicalTso != null && historicalTso > 0) {
                // Initial snapshot reads the base table at historicalTso, which is exact even on cold start.
                oldestPendingTimeMs = tsoTimeMs(historicalTso, 0L);
            } else if (previous != null && previous.baselineOffset() == baseline) {
                if (!previous.caughtUp() && previous.oldestPendingTimeMs() > 0) {
                    oldestPendingTimeMs = previous.oldestPendingTimeMs();
                } else if (previous.caughtUp() && previous.caughtUpTimeMs() > 0
                        && sampleTimeNanos - previous.caughtUpObservedNanos() <= caughtUpExpireNanos) {
                    // Fresh caught-up -> lagging transition: every unconsumed write arrived after caughtUpTimeMs,
                    // so min(caughtUpTimeMs, observedWriteTimeMs) conservatively bounds pending age without
                    // understating when multiple writes land between two sampling ticks.
                    oldestPendingTimeMs = observedWriteTimeMs > 0
                            ? Math.min(previous.caughtUpTimeMs(), observedWriteTimeMs)
                            : previous.caughtUpTimeMs();
                }
            }
            nextAnchorsByStream.computeIfAbsent(streamId, k -> new HashMap<>())
                    .put(partitionId, new PendingAnchor(baseline, false, 0L, 0L, oldestPendingTimeMs));
            if (oldestPendingTimeMs <= 0) {
                return new AgeMeasurement(-1.0, 0L, false, 0L);
            }
            double ageSeconds = Math.max(0.0, (referenceTimeMs - oldestPendingTimeMs) / 1000.0);
            return new AgeMeasurement(ageSeconds, oldestPendingTimeMs, false, 0L);
        }

        /**
         * Preserve already-lagging anchors for a stream whose sampling failed in this round in O(1) stream lookup.
         * Caught-up observations are dropped because writes may arrive during the monitoring gap.
         */
        public void retainPreviousForStream(long streamId) {
            Map<Long, PendingAnchor> prevStreamAnchors = previousAnchorsByStream.get(streamId);
            if (prevStreamAnchors == null || prevStreamAnchors.isEmpty()) {
                return;
            }
            Map<Long, PendingAnchor> retained = filterLaggingAnchors(prevStreamAnchors);
            if (!retained.isEmpty()) {
                nextAnchorsByStream.put(streamId, retained);
            }
        }

        /**
         * Preserve all previous anchors (including still-fresh caught-up observations without extending their
         * expiry) for a stream deferred by Cloud rate limiting rather than a failed read.
         */
        public void retainPreviousUnchangedForStream(long streamId) {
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
