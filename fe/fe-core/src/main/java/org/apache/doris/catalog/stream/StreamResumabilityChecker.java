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
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Table;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.tso.TSOTimestamp;

import java.util.List;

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
     * Whether this stream is owned by an IVM materialized view (whose unconsumed partitions read
     * the base table directly via {@code NormalizeOlapTableStreamScan.filterConsumedPartitionIds()}).
     * Verifies actual MTMV ownership rather than matching the naming prefix alone.
     */
    public static boolean isIvmStream(OlapTableStream stream, OlapTable baseTable) {
        if (stream == null || baseTable == null) {
            return false;
        }
        String streamName = stream.getName();
        if (streamName == null || !streamName.startsWith(IvmUtil.IVM_STREAM_PREFIX)) {
            return false;
        }
        int idStart = IvmUtil.IVM_STREAM_PREFIX.length();
        int idEnd = streamName.indexOf('_', idStart);
        if (idEnd <= idStart) {
            return false;
        }
        long mvId;
        try {
            mvId = Long.parseLong(streamName.substring(idStart, idEnd));
        } catch (NumberFormatException e) {
            return false;
        }
        DatabaseIf<?> db = stream.getDatabase();
        if (!(db instanceof Database internalDb)) {
            return false;
        }
        Table candidate = internalDb.getTableNullable(mvId);
        if (!(candidate instanceof MTMV mv) || !mv.isIvm()) {
            return false;
        }
        // Resolve the base database by its stable ID first so a concurrent renameDatabase() cannot
        // cause baseTable.getDatabase() to return null and throw NPE from getFullQualifiers().
        DatabaseIf<?> baseDb = null;
        if (stream.getBaseTableInfo() != null && internalDb.getCatalog() != null) {
            baseDb = internalDb.getCatalog().getDbNullable(stream.getBaseTableInfo().getDbId());
        }
        if (baseDb == null) {
            baseDb = baseTable.getDatabase();
        }
        if (baseDb == null || baseDb.getCatalog() == null || baseTable.getName() == null) {
            return false;
        }
        List<String> qualifiers = List.of(baseDb.getCatalog().getName(), baseDb.getFullName(), baseTable.getName());
        return streamName.equals(IvmUtil.streamName(mvId, qualifiers));
    }

    /**
     * Whether {@code NormalizeOlapTableStreamScan.applyChangelogTtl()} rejects an expired start TSO for this
     * stream instead of clipping it to the first retained TSO.
     */
    public static boolean rejectsExpiredStart(OlapTableStream stream, OlapTable baseTable) {
        if (stream == null || baseTable == null) {
            return true;
        }
        if (isIvmStream(stream, baseTable)) {
            return true;
        }
        BaseTableStream.StreamScanType effectiveScanType = baseTable.getKeysType() == KeysType.DUP_KEYS
                ? BaseTableStream.StreamScanType.APPEND_ONLY
                : stream.getStreamScanType();
        return effectiveScanType == null || effectiveScanType == BaseTableStream.StreamScanType.MIN_DELTA;
    }

    /**
     * Whether this stream filters out non-append operations (DELETE / UPDATE) from the changelog,
     * meaning an expired write timestamp alone cannot prove an emitted append row was lost.
     */
    public static boolean mayFilterOutWrites(OlapTableStream stream, OlapTable baseTable) {
        if (stream == null || baseTable == null || isIvmStream(stream, baseTable)) {
            return false;
        }
        return baseTable.getKeysType() != KeysType.DUP_KEYS
                && stream.getStreamScanType() == BaseTableStream.StreamScanType.APPEND_ONLY;
    }

    /**
     * Evaluate whether one partition checkpoint can resume completely without losing changes.
     */
    public static Result checkPartition(boolean hasChangelogTtl, Long cutoffTso, boolean hasData,
            Long offset, Long historicalTso, long endTso, long oldestPendingTimeMs, long provenOldestWriteTimeMs) {
        return checkPartition(hasChangelogTtl, cutoffTso, 0L, true, false, false, hasData, offset,
                historicalTso, endTso, oldestPendingTimeMs, provenOldestWriteTimeMs);
    }

    public static Result checkPartition(boolean hasChangelogTtl, Long cutoffTso, long priorCleanupCutoffTso,
            boolean rejectExpiredStart, boolean hasData, Long offset, Long historicalTso, long endTso,
            long oldestPendingTimeMs, long provenOldestWriteTimeMs) {
        return checkPartition(hasChangelogTtl, cutoffTso, priorCleanupCutoffTso, rejectExpiredStart,
                false, false, hasData, offset, historicalTso, endTso, oldestPendingTimeMs, provenOldestWriteTimeMs);
    }

    /**
     * Evaluate whether one partition checkpoint can resume completely without losing changes.
     */
    public static Result checkPartition(boolean hasChangelogTtl, Long cutoffTso, long priorCleanupCutoffTso,
            boolean rejectExpiredStart, boolean isIvmStream, boolean mayFilterOutWrites,
            boolean hasData, Long offset, Long historicalTso, long endTso,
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
        // An IVM partition with no consumed baseline is routed to a base-table scan by
        // NormalizeOlapTableStreamScan.filterConsumedPartitionIds(), so changelog TTL does not apply.
        if (isIvmStream && (offset == null || offset < 0)) {
            return Result.resumable();
        }
        if (!hasChangelogTtl) {
            return Result.resumable();
        }
        if (cutoffTso == null) {
            return Result.unknown(Reason.TSO_UNINITIALIZED);
        }
        long cutoffMs = TSOTimestamp.extractPhysicalTime(cutoffTso);
        boolean unknownPriorCleanup = priorCleanupCutoffTso == ChangelogConfig.PRIOR_CLEANUP_CUTOFF_UNKNOWN;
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
                    return mayFilterOutWrites
                            ? Result.unknown(Reason.STATE_UNAVAILABLE)
                            : Result.cannotResume(Reason.TTL_EXPIRED);
                }
                if (provenOldestWriteTimeMs > 0 && provenOldestWriteTimeMs <= cutoffMs) {
                    return mayFilterOutWrites
                            ? Result.unknown(Reason.STATE_UNAVAILABLE)
                            : Result.cannotResume(Reason.TTL_EXPIRED);
                }
                if (!unknownPriorCleanup && oldestPendingTimeMs > 0
                        && oldestPendingTimeMs > effectiveRetainedCutoffMs) {
                    return Result.resumable();
                }
                return Result.unknown(Reason.STATE_UNAVAILABLE);
            }
            if (unknownPriorCleanup) {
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
        // Non-IVM partition with data but no positive consumption baseline.
        if (endTso >= 0 && endTso <= cutoffTso) {
            return mayFilterOutWrites
                    ? Result.unknown(Reason.STATE_UNAVAILABLE)
                    : Result.cannotResume(Reason.TTL_EXPIRED);
        }
        if (provenOldestWriteTimeMs > 0 && provenOldestWriteTimeMs <= cutoffMs) {
            return mayFilterOutWrites
                    ? Result.unknown(Reason.STATE_UNAVAILABLE)
                    : Result.cannotResume(Reason.TTL_EXPIRED);
        }
        if (!unknownPriorCleanup && oldestPendingTimeMs > 0 && oldestPendingTimeMs > effectiveRetainedCutoffMs) {
            return Result.resumable();
        }
        return Result.unknown(unknownPriorCleanup ? Reason.STATE_UNAVAILABLE : Reason.NO_BASELINE_OFFSET);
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
