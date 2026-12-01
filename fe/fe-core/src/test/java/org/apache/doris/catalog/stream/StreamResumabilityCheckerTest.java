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

import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Reason;
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Result;
import org.apache.doris.catalog.stream.StreamResumabilityChecker.Status;
import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.tso.TSOTimestamp;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class StreamResumabilityCheckerTest {
    @Test
    void checksStreamLevelPrerequisites() {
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

        Mockito.when(table.hasChangelog()).thenReturn(false);
        Assertions.assertEquals(Result.cannotResume(Reason.CHANGELOG_DISABLED),
                StreamResumabilityChecker.checkStreamLevel(stream, table));

        Mockito.when(table.hasChangelog()).thenReturn(true);
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkStreamLevel(stream, table));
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

        Assertions.assertEquals(Result.cannotResume(Reason.TTL_EXPIRED),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        expiredOffset, null, refTso, 0L, 0L));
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

        // TTL enabled without initialized reference TSO is unknown.
        Assertions.assertEquals(Result.unknown(Reason.TSO_UNINITIALIZED),
                StreamResumabilityChecker.checkPartition(true, null, true,
                        retainedOffset, null, refTso, 0L, 0L));
    }

    @Test
    void checksNoBaselineOffsetCasesAndMergePrecedence() {
        long refTso = TSOTimestamp.composePhysicalTimestamp(200_000L);
        long cutoffTso = TSOTimestamp.calculateCutoff(refTso, 60); // cutoff at 140_000 ms

        // All writes already before cutoff.
        Assertions.assertEquals(Result.cannotResume(Reason.TTL_EXPIRED),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        null, null, cutoffTso, 0L, 0L));

        // Tracked pending anchor inside retention window vs outside.
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        null, null, refTso, 0L, 150_000L));
        Assertions.assertEquals(Result.cannotResume(Reason.TTL_EXPIRED),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        null, null, refTso, 0L, 130_000L));

        // Explicit -1 sentinel from empty-at-creation partition when stream was created within TTL.
        Assertions.assertEquals(Result.resumable(),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        -1L, null, refTso, 150_000L, 0L));

        // Missing baseline with no proof of first write time is unknown.
        Assertions.assertEquals(Result.unknown(Reason.NO_BASELINE_OFFSET),
                StreamResumabilityChecker.checkPartition(true, cutoffTso, true,
                        null, null, refTso, 100_000L, 0L));

        // Merge precedence: CANNOT_RESUME > UNKNOWN > RESUMABLE.
        Result resumable = Result.resumable();
        Result unknown = Result.unknown(Reason.NO_BASELINE_OFFSET);
        Result expired = Result.cannotResume(Reason.TTL_EXPIRED);
        Assertions.assertEquals(Status.UNKNOWN, StreamResumabilityChecker.merge(resumable, unknown).status());
        Assertions.assertEquals(Status.CANNOT_RESUME, StreamResumabilityChecker.merge(unknown, expired).status());
        Assertions.assertEquals(Status.CANNOT_RESUME, StreamResumabilityChecker.merge(expired, unknown).status());
    }
}
