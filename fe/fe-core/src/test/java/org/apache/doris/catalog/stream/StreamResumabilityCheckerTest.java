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
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Reason;
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Result;
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Status;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

class StreamResumabilityCheckerTest {
    @Test
    void checksStreamLevelPrerequisitesAndCutoffCalculation() {
        OlapTableStream stream = Mockito.mock(OlapTableStream.class);
        OlapTable table = Mockito.mock(OlapTable.class);

        Mockito.when(stream.isDisabled()).thenReturn(true);
        Assertions.assertEquals(Result.cannotResume(Reason.STREAM_DISABLED),
                StreamResumabilityChecker.checkStreamLevel(stream, table));

        Mockito.when(stream.isDisabled()).thenReturn(false);
        Mockito.when(stream.isStale()).thenReturn(true);
        Assertions.assertEquals(Result.cannotResume(Reason.STREAM_STALE),
                StreamResumabilityChecker.checkStreamLevel(stream, table));

        Mockito.when(stream.isStale()).thenReturn(false);
        Assertions.assertEquals(Result.cannotResume(Reason.BASE_TABLE_MISSING),
                StreamResumabilityChecker.checkStreamLevel(stream, null));

        table.isDropped = true;
        Assertions.assertEquals(Result.cannotResume(Reason.BASE_TABLE_MISSING),
                StreamResumabilityChecker.checkStreamLevel(stream, table));
        table.isDropped = false;

        Mockito.when(table.hasChangelog()).thenReturn(false);
        Assertions.assertEquals(Result.cannotResume(Reason.CHANGELOG_DISABLED),
                StreamResumabilityChecker.checkStreamLevel(stream, table));

        Mockito.when(table.hasChangelog()).thenReturn(true);
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkStreamLevel(stream, table));

        // calculateCutoffTso edge cases: null table, TTL disabled, null/non-positive referenceTso, valid TTL.
        Assertions.assertNull(StreamResumabilityChecker.calculateCutoffTso(null, 100L));
        Mockito.when(table.hasChangelogTtl()).thenReturn(false);
        Assertions.assertNull(StreamResumabilityChecker.calculateCutoffTso(table, 100L));
        Mockito.when(table.hasChangelogTtl()).thenReturn(true);
        Mockito.when(table.getChangelogConfig()).thenReturn(new ChangelogConfig(true, 60L, false));
        Assertions.assertNull(StreamResumabilityChecker.calculateCutoffTso(table, null));
        Assertions.assertNull(StreamResumabilityChecker.calculateCutoffTso(table, 0L));
        Assertions.assertNull(StreamResumabilityChecker.calculateCutoffTso(table, -5L));
        long refTso = TSOTimestamp.composePhysicalTimestamp(200_000L);
        Assertions.assertEquals(TSOTimestamp.calculateCutoff(refTso, 60L),
                StreamResumabilityChecker.calculateCutoffTso(table, refTso));
    }

    @Test
    void checksPartitionTtlBoundariesConsistentWithScan() {
        long refTso = TSOTimestamp.composePhysicalTimestamp(200_000L);
        long cutoffTso = TSOTimestamp.calculateCutoff(refTso, 60);
        long expiredOffset = cutoffTso - 1;
        long boundaryOffset = cutoffTso;
        long retainedOffset = TSOTimestamp.nextTso(cutoffTso);

        // Exact boundary matches ChangelogUtils.isStartTsoExpired / effectiveStartTso.
        Assertions.assertTrue(ChangelogUtils.isStartTsoExpired(
                TSOTimestamp.toExclusiveBound(expiredOffset), cutoffTso));
        Assertions.assertFalse(ChangelogUtils.isStartTsoExpired(
                TSOTimestamp.toExclusiveBound(boundaryOffset), cutoffTso));

        // Lagging partition past cutoff is CANNOT_RESUME; caught-up historical partition (offset == endTso) is RESUMABLE.
        Assertions.assertEquals(Result.cannotResume(Reason.TTL_EXPIRED),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        expiredOffset, null, refTso, 0L, 0L));
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        expiredOffset, null, expiredOffset, 0L, 0L));
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        boundaryOffset, null, refTso, 0L, 0L));
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        retainedOffset, null, refTso, 0L, 0L));

        // Initial snapshot reads base table directly even if historicalTso < cutoffTso.
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        null, expiredOffset, refTso, 0L, 0L));

        // Empty partition or TTL disabled is always resumable.
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, false,
                        expiredOffset, null, -1L, 0L, 0L));
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(false, null, true,
                        expiredOffset, null, refTso, 0L, 0L));

        // TTL enabled without initialized reference TSO is unknown when lagging, resumable when caught up.
        Assertions.assertEquals(Result.unknown(Reason.TSO_UNINITIALIZED),
                StreamResumabilityChecker.checkPartition(true, null, true,
                        retainedOffset, null, refTso, 0L, 0L));
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, null, true,
                        retainedOffset, null, retainedOffset, 0L, 0L));
    }

    @Test
    void checksNoBaselineOffsetCasesAndMergePrecedence() {
        long refTso = TSOTimestamp.composePhysicalTimestamp(200_000L);
        long cutoffTso = TSOTimestamp.calculateCutoff(refTso, 60); // cutoff at 140_000 ms

        // All writes already before cutoff.
        Assertions.assertEquals(Result.cannotResume(Reason.TTL_EXPIRED),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        null, null, cutoffTso, 0L, 0L));

        // Proven write outside retention window proves TTL_EXPIRED; a fresh observed write alone without
        // a proven lower bound (cold start, unpublished txn, or REPLACE/RECOVER PARTITION) stays UNKNOWN.
        Assertions.assertEquals(Result.cannotResume(Reason.TTL_EXPIRED),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        null, null, refTso, 0L, 130_000L));
        Assertions.assertEquals(Result.unknown(Reason.NO_BASELINE_OFFSET),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        null, null, refTso, 0L, 150_000L));
        Assertions.assertEquals(Result.unknown(Reason.NO_BASELINE_OFFSET),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        -1L, null, refTso, 0L, 180_000L));

        // Two-sided interval [oldestPendingTimeMs, provenOldestWriteTimeMs] around cutoffMs=140_000ms:
        // 1) Lower bound strictly inside TTL (150_000 > 140_000) proves RESUMABLE.
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        -1L, null, refTso, 150_000L, 180_000L));
        // 2) Interval straddling cutoff (130_000 <= 140_000 < 180_000) or exact lower-bound equality
        //    (oldestPendingTimeMs == cutoffMs = 140_000): neither expired nor proven retained -> UNKNOWN.
        Assertions.assertEquals(Result.unknown(Reason.NO_BASELINE_OFFSET),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        -1L, null, refTso, 130_000L, 180_000L));
        Assertions.assertEquals(Result.unknown(Reason.NO_BASELINE_OFFSET),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        -1L, null, refTso, 140_000L, 180_000L));
        // 3) Proven write <= cutoff (strictly below or exact equality at 140_000) -> CANNOT_RESUME (TTL_EXPIRED).
        Assertions.assertEquals(Result.cannotResume(Reason.TTL_EXPIRED),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        -1L, null, refTso, 120_000L, 130_000L));
        Assertions.assertEquals(Result.cannotResume(Reason.TTL_EXPIRED),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        -1L, null, refTso, 130_000L, 140_000L));

        // Merge precedence: CANNOT_RESUME > UNKNOWN > RESUMABLE.
        Result resumable = Result.resumable();
        Result unknown = Result.unknown(Reason.NO_BASELINE_OFFSET);
        Result expired = Result.cannotResume(Reason.TTL_EXPIRED);
        Assertions.assertEquals(Status.RESUMABLE, StreamResumabilityChecker.merge(resumable, resumable).status());
        Assertions.assertEquals(Status.UNKNOWN, StreamResumabilityChecker.merge(resumable, unknown).status());
        Assertions.assertEquals(Status.UNKNOWN, StreamResumabilityChecker.merge(unknown, resumable).status());
        Assertions.assertEquals(Status.CANNOT_RESUME, StreamResumabilityChecker.merge(unknown, expired).status());
        Assertions.assertEquals(Status.CANNOT_RESUME, StreamResumabilityChecker.merge(expired, unknown).status());
    }

    @Test
    public void testClippingModeAndPriorCleanupCutoffAfterTtlExtension() {
        long refTso = TSOTimestamp.composeRealTso(200_000L, 0L);
        long cutoffTso = TSOTimestamp.calculateCutoff(refTso, 60L); // 140_000ms
        long expiredOffset = TSOTimestamp.composeRealTso(100_000L, 0L);
        long freshEndTso = TSOTimestamp.composeRealTso(190_000L, 0L);

        // 1. Clipping mode (user APPEND_ONLY / DETAIL, rejectExpiredStart=false):
        //    Expired offset with all pending writes proven fresh (oldestPendingTimeMs=150_000 > cutoff=140_000)
        //    does not skip any pending change -> RESUMABLE.
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, 0L, false, true,
                        expiredOffset, null, freshEndTso, 150_000L, 190_000L));

        //    Clipping mode without a proven fresh lower bound (e.g. cold start) -> UNKNOWN.
        Assertions.assertEquals(Result.unknown(Reason.STATE_UNAVAILABLE),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, 0L, false, true,
                        expiredOffset, null, freshEndTso, 0L, 190_000L));

        //    Clipping mode with a proven expired pending write -> CANNOT_RESUME (TTL_EXPIRED).
        Assertions.assertEquals(Result.cannotResume(Reason.TTL_EXPIRED),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, 0L, false, true,
                        expiredOffset, null, freshEndTso, 120_000L, 130_000L));

        //    Rejecting mode (MIN_DELTA / IVM, rejectExpiredStart=true) still rejects expired offset.
        Assertions.assertEquals(Result.cannotResume(Reason.TTL_EXPIRED),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, 0L, true, true,
                        expiredOffset, null, freshEndTso, 150_000L, 190_000L));

        // 2. Extended TTL with priorCleanupCutoffTso:
        //    Checkpoint at t=10s, initial TTL=30s ran up to t=100s (priorCleanupCutoffTso=70s),
        //    then TTL extended to 120s so currentCutoffTso < 10s.
        long extendedNowTso = TSOTimestamp.composeRealTso(100_000L, 0L);
        long extendedCutoffTso = TSOTimestamp.calculateCutoff(extendedNowTso, 120L);
        long priorCleanupCutoffTso = TSOTimestamp.calculateCutoff(extendedNowTso, 30L); // 70_000ms
        long checkpointAt10s = TSOTimestamp.composeRealTso(10_000L, 0L);
        long writeAt90s = TSOTimestamp.composeRealTso(90_000L, 0L);

        //    Unproven whether writes in (10s, 70s] were compacted -> UNKNOWN (STATE_UNAVAILABLE).
        Assertions.assertEquals(Result.unknown(Reason.STATE_UNAVAILABLE),
                StreamResumabilityChecker.checkPartition(true, extendedCutoffTso, priorCleanupCutoffTso,
                        true, true, checkpointAt10s, null, writeAt90s, 20_000L, 90_000L));

        //    Proven all pending writes landed after priorCleanupCutoffTso (80s > 70s) -> RESUMABLE.
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, extendedCutoffTso, priorCleanupCutoffTso,
                        true, true, checkpointAt10s, null, writeAt90s, 80_000L, 90_000L));

        //    Checkpoint strictly after priorCleanupCutoffTso (75s > 70s) -> RESUMABLE.
        long checkpointAt75s = TSOTimestamp.composeRealTso(75_000L, 0L);
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, extendedCutoffTso, priorCleanupCutoffTso,
                        true, true, checkpointAt75s, null, writeAt90s, 0L, 90_000L));

        // 3. IVM partition without a baseline offset reads base table directly -> RESUMABLE even after TTL.
        long expiredWrite = TSOTimestamp.composeRealTso(110_000L, 0L);
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, 0L, true, true, false,
                        true, -1L, null, expiredWrite, 0L, 110_000L));

        // 4. Unique-key APPEND_ONLY stream (mayFilterOutWrites=true) cannot distinguish expired DELETE/UPDATE
        //    from APPEND -> UNKNOWN instead of false TTL_EXPIRED.
        Assertions.assertEquals(Result.unknown(Reason.STATE_UNAVAILABLE),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, 0L, false, false, true,
                        true, expiredOffset, null, expiredWrite, 0L, 110_000L));

        // 5. Ordinary user stream that merely starts with __doris_ivm_stream_ prefix is NOT treated as IVM.
        OlapTableStream spoofedStream = Mockito.mock(OlapTableStream.class);
        OlapTable dupBase = Mockito.mock(OlapTable.class);
        Mockito.when(spoofedStream.getName()).thenReturn("__doris_ivm_stream_example");
        Assertions.assertFalse(StreamResumabilityChecker.isIvmStream(spoofedStream, dupBase));
    }

    @Test
    void resolvesBaseDatabaseByStableIdDuringDatabaseRename() {
        long mvId = 8801L;
        long baseDbId = 42L;
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Mockito.when(catalog.getName()).thenReturn("internal");

        Database mvDb = Mockito.mock(Database.class);
        Mockito.when(mvDb.getCatalog()).thenReturn(catalog);
        MTMV ivmMv = Mockito.mock(MTMV.class);
        Mockito.when(ivmMv.isIvm()).thenReturn(true);
        Mockito.when(mvDb.getTableNullable(mvId)).thenReturn(ivmMv);

        Database baseDb = Mockito.mock(Database.class);
        Mockito.when(baseDb.getCatalog()).thenReturn(catalog);
        Mockito.when(baseDb.getFullName()).thenReturn("base_db");
        Mockito.when(catalog.getDbNullable(baseDbId)).thenReturn(baseDb);

        // Simulate concurrent InternalCatalog.renameDatabase(): baseTable.getDatabase() returns null
        // while the catalog map still resolves the database by its immutable ID.
        OlapTable baseTable = Mockito.mock(OlapTable.class);
        Mockito.when(baseTable.getName()).thenReturn("base_tbl");
        Mockito.when(baseTable.getDatabase()).thenReturn(null);

        OlapTableStream ivmStream = Mockito.mock(OlapTableStream.class);
        String expectedName = IvmUtil.streamName(mvId, List.of("internal", "base_db", "base_tbl"));
        Mockito.when(ivmStream.getName()).thenReturn(expectedName);
        Mockito.when(ivmStream.getDatabase()).thenReturn(mvDb);
        TableStreamBaseTableInfo baseInfo = Mockito.mock(TableStreamBaseTableInfo.class);
        Mockito.when(baseInfo.getDbId()).thenReturn(baseDbId);
        Mockito.when(ivmStream.getBaseTableInfo()).thenReturn(baseInfo);

        Assertions.assertTrue(StreamResumabilityChecker.isIvmStream(ivmStream, baseTable));

        // If the base database is also gone by ID, returns false cleanly without NPE.
        Mockito.when(catalog.getDbNullable(baseDbId)).thenReturn(null);
        Assertions.assertFalse(StreamResumabilityChecker.isIvmStream(ivmStream, baseTable));
    }
}
