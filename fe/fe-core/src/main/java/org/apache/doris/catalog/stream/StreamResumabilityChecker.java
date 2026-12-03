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

import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.tso.TSOTimestamp;

/**
 * Shared checkpoint resumability rules for OLAP table streams, used by both the scan rewrite path
 * and stream monitoring / consumption diagnostics.
 */
public final class StreamResumabilityChecker {
    private StreamResumabilityChecker() {
    }

    public enum Status {
        RESUMABLE(1),
        CANNOT_RESUME(0),
        UNKNOWN(-1);

        private final int code;

        Status(int code) {
            this.code = code;
        }

        public int code() {
            return code;
        }
    }

    public enum Reason {
        NONE(""),
        BASE_TABLE_MISSING("BASE_TABLE_MISSING"),
        STREAM_DISABLED("STREAM_DISABLED"),
        STREAM_STALE("STREAM_STALE"),
        CHANGELOG_DISABLED("CHANGELOG_DISABLED"),
        TTL_EXPIRED("TTL_EXPIRED"),
        NO_BASELINE_OFFSET("NO_BASELINE_OFFSET"),
        TSO_UNINITIALIZED("TSO_UNINITIALIZED"),
        STATE_UNAVAILABLE("STATE_UNAVAILABLE");

        private final String code;

        Reason(String code) {
            this.code = code;
        }

        public String code() {
            return code;
        }
    }

    public record Result(Status status, Reason reason) {
        public static Result resumable() {
            return new Result(Status.RESUMABLE, Reason.NONE);
        }

        public static Result cannotResume(Reason reason) {
            return new Result(Status.CANNOT_RESUME, reason);
        }

        public static Result unknown(Reason reason) {
            return new Result(Status.UNKNOWN, reason);
        }
    }

    /** Compute the inclusive TTL expiration cutoff TSO, or null if TTL is disabled or referenceTso is unavailable. */
    public static Long calculateCutoffTso(OlapTable baseTable, Long referenceTso) {
        if (baseTable == null || !baseTable.hasChangelogTtl()) {
            return null;
        }
        if (referenceTso == null || referenceTso <= 0) {
            return null;
        }
        return TSOTimestamp.calculateCutoff(referenceTso, baseTable.getChangelogConfig().getTtlSeconds());
    }

    /** Check stream-wide prerequisites before inspecting individual partitions. */
    public static Result checkStreamLevel(OlapTableStream stream, OlapTable baseTable) {
        if (stream.isDisabled()) {
            return Result.cannotResume(Reason.STREAM_DISABLED);
        }
        if (stream.isStale()) {
            return Result.cannotResume(Reason.STREAM_STALE);
        }
        if (baseTable == null || baseTable.isDropped) {
            return Result.cannotResume(Reason.BASE_TABLE_MISSING);
        }
        if (!baseTable.hasChangelog()) {
            return Result.cannotResume(Reason.CHANGELOG_DISABLED);
        }
        return Result.resumable();
    }

    /**
     * Whether {@code NormalizeOlapTableStreamScan.applyChangelogTtl()} rejects an expired start TSO for this
     * stream instead of clipping it to the first retained TSO.
     */
    public static boolean rejectsExpiredStart(OlapTableStream stream, OlapTable baseTable) {
        if (stream == null || baseTable == null) {
            return true;
        }
        String streamName = stream.getName();
        if (streamName != null && streamName.startsWith(IvmUtil.IVM_STREAM_PREFIX)) {
            return true;
        }
        BaseTableStream.StreamScanType effectiveScanType = baseTable.getKeysType() == KeysType.DUP_KEYS
                ? BaseTableStream.StreamScanType.APPEND_ONLY
                : stream.getStreamScanType();
        return effectiveScanType == null || effectiveScanType == BaseTableStream.StreamScanType.MIN_DELTA;
    }

    /**
     * Evaluate whether one partition checkpoint can resume completely without losing changes.
     */
    public static Result checkPartition(boolean hasChangelogTtl, Long cutoffTso, boolean hasData,
            Long offset, Long historicalTso, long endTso, long oldestPendingTimeMs, long provenOldestWriteTimeMs) {
        return checkPartition(hasChangelogTtl, cutoffTso, 0L, true, hasData, offset, historicalTso, endTso,
                oldestPendingTimeMs, provenOldestWriteTimeMs);
    }

    /**
     * Evaluate whether one partition checkpoint can resume completely without losing changes.
     *
     * <p>For scan modes that reject an expired start TSO (MIN_DELTA and IVM streams), any expired positive
     * offset reports {@link Status#CANNOT_RESUME} ({@link Reason#TTL_EXPIRED}). For clipping modes (user
     * APPEND_ONLY / DETAIL streams), an expired start TSO only loses pending changes if unconsumed writes
     * landed at or before the cutoff; pending-write bounds establish whether all pending writes are retained
     * or report {@link Status#UNKNOWN} when completeness cannot be proven. When TTL was previously extended,
     * {@code priorCleanupCutoffTso} guards against claiming resumability over records that earlier compaction
     * could already have physically removed.
     */
    public static Result checkPartition(boolean hasChangelogTtl, Long cutoffTso, long priorCleanupCutoffTso,
            boolean rejectExpiredStart, boolean hasData, Long offset, Long historicalTso, long endTso,
            long oldestPendingTimeMs, long provenOldestWriteTimeMs) {
        // Initial-snapshot partitions read the base table directly and do not depend on changelog retention.
        if (historicalTso != null) {
            return Result.resumable();
        }
        if (!hasData) {
            return Result.resumable();
        }
        // Caught-up partitions (offset == endTso) are skipped by incremental scans and do not read changelog.
        if (StreamPendingAgeTracker.isCaughtUp(hasData, offset, historicalTso, endTso)) {
            return Result.resumable();
        }
        if (!hasChangelogTtl) {
            return Result.resumable();
        }
        if (cutoffTso == null) {
            return Result.unknown(Reason.TSO_UNINITIALIZED);
        }
        long cutoffMs = TSOTimestamp.extractPhysicalTime(cutoffTso);
        long priorCleanupCutoffMs = priorCleanupCutoffTso > 0
                ? TSOTimestamp.extractPhysicalTime(priorCleanupCutoffTso) : 0L;
        long effectiveRetainedCutoffMs = Math.max(cutoffMs, priorCleanupCutoffMs);

        if (offset != null && offset >= 0) {
            Long startTso = TSOTimestamp.toExclusiveBound(offset);
            if (ChangelogUtils.isStartTsoExpired(startTso, cutoffTso)) {
                if (rejectExpiredStart) {
                    return Result.cannotResume(Reason.TTL_EXPIRED);
                }
                // Clipping mode (user APPEND_ONLY / DETAIL): check whether any pending write is skipped.
                if (endTso >= 0 && endTso <= cutoffTso) {
                    return Result.cannotResume(Reason.TTL_EXPIRED);
                }
                if (provenOldestWriteTimeMs > 0 && provenOldestWriteTimeMs <= cutoffMs) {
                    return Result.cannotResume(Reason.TTL_EXPIRED);
                }
                if (oldestPendingTimeMs > 0 && oldestPendingTimeMs > effectiveRetainedCutoffMs) {
                    return Result.resumable();
                }
                return Result.unknown(Reason.STATE_UNAVAILABLE);
            }
            if (priorCleanupCutoffTso > 0 && ChangelogUtils.isStartTsoExpired(startTso, priorCleanupCutoffTso)) {
                // Current TTL cutoff moved earlier after a TTL extension, but prior compaction under the
                // shorter TTL may have already removed pending records at or before priorCleanupCutoffTso.
                if (oldestPendingTimeMs > 0 && oldestPendingTimeMs > priorCleanupCutoffMs) {
                    return Result.resumable();
                }
                return Result.unknown(Reason.STATE_UNAVAILABLE);
            }
            return Result.resumable();
        }
        // Partition has data but no positive consumption baseline (newly added, empty at stream creation,
        // or promoted/recovered). Use the two-sided TSO-domain interval [oldestPendingTimeMs, provenOldestWriteTimeMs]:
        // - provenOldestWriteTimeMs (actual observed write) <= cutoffMs proves TTL_EXPIRED (no false expired).
        // - oldestPendingTimeMs (proven lower bound from a verified caught-up observation with zero unpublished
        //   committed transactions) > effectiveRetainedCutoffMs proves all unconsumed writes are retained.
        // - Otherwise (cold start, unpublished pre-creation txn, REPLACE/RECOVER PARTITION, or straddling cutoff)
        //   retention is unproven -> UNKNOWN (NO_BASELINE_OFFSET).
        if (endTso >= 0 && endTso <= cutoffTso) {
            return Result.cannotResume(Reason.TTL_EXPIRED);
        }
        if (provenOldestWriteTimeMs > 0 && provenOldestWriteTimeMs <= cutoffMs) {
            return Result.cannotResume(Reason.TTL_EXPIRED);
        }
        if (oldestPendingTimeMs > 0 && oldestPendingTimeMs > effectiveRetainedCutoffMs) {
            return Result.resumable();
        }
        return Result.unknown(Reason.NO_BASELINE_OFFSET);
    }

    /** Combine partition results into one stream-level status (CANNOT_RESUME > UNKNOWN > RESUMABLE). */
    public static Result merge(Result current, Result next) {
        if (current.status() == Status.CANNOT_RESUME) {
            return current;
        }
        if (next.status() == Status.CANNOT_RESUME) {
            return next;
        }
        if (current.status() == Status.UNKNOWN) {
            return current;
        }
        if (next.status() == Status.UNKNOWN) {
            return next;
        }
        return Result.resumable();
    }
}
