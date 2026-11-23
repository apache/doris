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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.stream.BaseTableStream.StreamScanType;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStream.PartitionStreamState;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.mtmv.MTMVBaseVersions;
import org.apache.doris.mtmv.MTMVPartitionInfo;
import org.apache.doris.mtmv.MTMVPartitionInfo.MTMVPartitionType;
import org.apache.doris.mtmv.MTMVPlanUtil.QueryAnalysisResult;
import org.apache.doris.mtmv.MTMVPropertyUtil;
import org.apache.doris.mtmv.MTMVRefreshContext;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.mtmv.MTMVStatus;
import org.apache.doris.mtmv.ivm.IvmAutoRefreshCost.Assessment;
import org.apache.doris.mtmv.ivm.IvmAutoRefreshCost.Cost;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.commands.info.RefreshMTMVInfo.RefreshMode;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

class IvmAutoRefreshCostTest {
    private static final long CHANGELOG_INDEX_ID = 12;
    private static final long FIRST_OFFSET = 200;
    private static final long END_TSO = 201;

    private final MTMV mv = mock(MTMV.class);
    private final OlapTable base = mock(OlapTable.class);
    private final OlapTableStream stream = mock(OlapTableStream.class);
    private final MTMVRefreshContext context = mock(MTMVRefreshContext.class);
    private final QueryAnalysisResult analysis = mock(QueryAnalysisResult.class);
    private final Partition changedBase = partition("bp1", 100L, 3L, END_TSO);
    private final Partition unchangedBase = partition("bp2", 101L, 2L, FIRST_OFFSET);
    private final Partition changedMv = partition("mp1", 201L, 2L, FIRST_OFFSET);
    private final Partition unchangedMv = partition("mp2", 202L, 2L, FIRST_OFFSET);

    @BeforeEach
    void setUp() {
        MTMVPartitionInfo partitionInfo = mock(MTMVPartitionInfo.class);
        when(partitionInfo.getPartitionType()).thenReturn(MTMVPartitionType.FOLLOW_BASE_TABLE);
        when(mv.getMvPartitionInfo()).thenReturn(partitionInfo);
        when(mv.getId()).thenReturn(2L);
        when(mv.isIvm()).thenReturn(true);
        when(mv.getStatus()).thenReturn(new MTMVStatus(MTMVState.NORMAL, null));
        when(mv.hasRefreshSnapshot()).thenReturn(true);
        when(mv.hasSucceededIvmRefresh()).thenReturn(true);
        when(mv.getPartitionNames()).thenReturn(Set.of("mp1", "mp2"));
        when(mv.getPartition("mp1")).thenReturn(changedMv);
        when(mv.getPartition("mp2")).thenReturn(unchangedMv);

        MaterializedIndexMeta changelogIndex = mock(MaterializedIndexMeta.class);
        when(changelogIndex.getIndexId()).thenReturn(CHANGELOG_INDEX_ID);
        when(base.getChangelogIndexMeta()).thenReturn(changelogIndex);
        when(base.getId()).thenReturn(1L);
        when(base.hasChangelog()).thenReturn(true);
        when(base.getEnableUniqueKeyMergeOnWrite()).thenReturn(true);
        when(base.getPartitionNames()).thenReturn(Set.of("bp1", "bp2"));
        when(base.getPartition("bp1")).thenReturn(changedBase);
        when(base.getPartition("bp2")).thenReturn(unchangedBase);

        when(analysis.hasSingleOlapScan()).thenReturn(true);
        when(analysis.getAllLevelTables()).thenReturn(Set.of(base));
        when(analysis.getOneLevelTables()).thenReturn(Set.of(base));
        when(context.getMtmv()).thenReturn(mv);
        when(context.getPartitionMappings()).thenReturn(Map.of(
                "mp1", Map.of(base, Set.of("bp1")), "mp2", Map.of(base, Set.of("bp2"))));
        when(context.getBaseVersions()).thenReturn(
                new MTMVBaseVersions(Map.of(), Map.of(base, Map.of("bp1", 3L, "bp2", 2L))));

        when(stream.getStreamScanType()).thenReturn(StreamScanType.MIN_DELTA);
        when(stream.snapshotPartitionStates(List.of(100L, 101L))).thenReturn(Map.of(
                100L, baseline(FIRST_OFFSET), 101L, baseline(FIRST_OFFSET)));
        MaterializedIndex baseIndex = index(1000L, 10_000L);
        MaterializedIndex viewIndex = index(1000L, 8000L);
        when(changedBase.getBaseIndex()).thenReturn(baseIndex);
        when(changedMv.getBaseIndex()).thenReturn(viewIndex);
        reportChangelog(110L, 2200L);
    }

    @Test
    void prefersIncrementalForSmallRange() {
        Assessment assessment = assess(Set.of("mp1"));
        Assertions.assertFalse(assessment.prefersPartitions());
        Assertions.assertEquals(1, assessment.partitionCount());
        IvmAutoRefreshCost.Comparison costs = assessment.comparison().orElseThrow();
        Assertions.assertEquals(RefreshMode.INCREMENTAL, costs.preferred());
        // Ten physical change records, each 20 bytes. Their BEFORE and AFTER rows write 20 x 8 bytes.
        Assertions.assertEquals(new Cost(200L, 160L, 160L), costs.incremental());
        Assertions.assertEquals(new Cost(10_000L, 8000L, 8000L), costs.rebuild());
    }

    @Test
    void prefersPartitionRebuildForLargeRange() {
        reportChangelog(1100L, 22_000L);
        Assessment assessment = assess(Set.of("mp1"));
        Assertions.assertTrue(assessment.prefersPartitions());
        Assertions.assertTrue(assessment.explain(true).contains("Recommendation: PARTITIONS"));
        Assertions.assertTrue(assessment.explain(false).contains("Cost-based selection enabled: false"));
    }

    @Test
    void accountsForAggregateStateRead() {
        when(analysis.containsAggregate()).thenReturn(true);
        IvmAutoRefreshCost.Comparison costs = assess(Set.of("mp1")).comparison().orElseThrow();
        Assertions.assertEquals(8200L, costs.incremental().readBytes());
    }

    @Test
    void costsAppendOnlyChangesWithoutBeforeRows() {
        when(base.getEnableUniqueKeyMergeOnWrite()).thenReturn(false);
        IvmAutoRefreshCost.Comparison costs = assess(Set.of("mp1")).comparison().orElseThrow();
        Assertions.assertEquals(new Cost(200L, 80L, 80L), costs.incremental());
    }

    @Test
    void keepsDefaultOrderWhenStreamIsCaughtUp() {
        when(changedBase.getTso()).thenReturn(FIRST_OFFSET);
        assertUnavailable(assess(Set.of()), "No pending Stream changes");
    }

    @Test
    void refusesDifferentPartitionScopes() {
        assertUnavailable(assess(Set.of("mp1", "mp2")), "different partitions");
        assertUnavailable(assess(Set.of("mp2")), "different partitions");
        assertUnavailable(assess(Set.of()), "different partitions");
    }

    @Test
    void refusesPartitionVersionDrift() {
        when(changedBase.getVisibleVersion()).thenReturn(4L);
        when(changedBase.getCommittedVersion()).thenReturn(4L);
        assertUnavailable(assess(Set.of("mp1")), "versions");
    }

    @Test
    void refusesPendingPublishOnEitherTable() {
        when(changedBase.getCommittedVersion()).thenReturn(4L);
        assertUnavailable(assess(Set.of("mp1")), "publish");
        when(changedBase.getCommittedVersion()).thenReturn(3L);
        when(changedMv.getCommittedVersion()).thenReturn(3L);
        assertUnavailable(assess(Set.of("mp1")), "publish");
    }

    @Test
    void refusesMissingConsumptionBaseline() {
        when(stream.snapshotPartitionStates(List.of(100L, 101L))).thenReturn(
                Map.of(101L, baseline(FIRST_OFFSET)));
        assertUnavailable(assess(Set.of("mp1")), "consumed offset");
    }

    @Test
    void refusesInitialSnapshotStillWaitingToBeConsumed() {
        PartitionStreamState pending = PartitionStreamState.restored(null, 1L, FIRST_OFFSET, 1000L, 100L);
        when(stream.snapshotPartitionStates(List.of(100L, 101L))).thenReturn(
                Map.of(100L, pending, 101L, baseline(FIRST_OFFSET)));
        assertUnavailable(assess(Set.of("mp1")), "consumed offset");
    }

    @Test
    void refusesExpiredChangelogWindow() {
        ChangelogConfig changelog = mock(ChangelogConfig.class);
        when(changelog.getTtlSeconds()).thenReturn(3600L);
        when(base.hasChangelogTtl()).thenReturn(true);
        when(base.getChangelogConfig()).thenReturn(changelog);
        assertUnavailable(assess(Set.of("mp1")), "outside retention");
    }

    @Test
    void addsOnlyCostsOfChangedPartitions() {
        when(unchangedBase.getTso()).thenReturn(END_TSO);
        MaterializedIndex baseIndex = index(1000L, 10_000L);
        MaterializedIndex viewIndex = index(1000L, 8000L);
        MaterializedIndex changelog = index(120L, 2400L);
        when(unchangedBase.getBaseIndex()).thenReturn(baseIndex);
        when(unchangedBase.getIndex(CHANGELOG_INDEX_ID)).thenReturn(changelog);
        when(unchangedMv.getBaseIndex()).thenReturn(viewIndex);

        Assessment assessment = assess(Set.of("mp1", "mp2"));
        IvmAutoRefreshCost.Comparison costs = assessment.comparison().orElseThrow();
        Assertions.assertEquals(2, assessment.partitionCount());
        Assertions.assertEquals(new Cost(600L, 480L, 480L), costs.incremental());
        Assertions.assertEquals(new Cost(20_000L, 16_000L, 16_000L), costs.rebuild());
    }

    @Test
    void refusesUnreportedOrNonIncreasingChangelogCounts() {
        MaterializedIndex unreported = mock(MaterializedIndex.class);
        when(changedBase.getIndex(CHANGELOG_INDEX_ID)).thenReturn(unreported);
        assertUnavailable(assess(Set.of("mp1")), "row counts");
        reportChangelog(99L, 1980L);
        assertUnavailable(assess(Set.of("mp1")), "row counts");
        reportChangelog(100L, 2000L);
        assertUnavailable(assess(Set.of("mp1")), "row counts");
    }

    @Test
    void refusesPartialOrNonBijectiveMapping() {
        when(base.getPartitionNames()).thenReturn(Set.of("bp1", "bp2", "bp3"));
        assertUnavailable(assess(Set.of("mp1")), "one-to-one mapping");
        when(base.getPartitionNames()).thenReturn(Set.of("bp1", "bp2"));
        when(context.getPartitionMappings()).thenReturn(Map.of(
                "mp1", Map.of(base, Set.of("bp1")), "mp2", Map.of(base, Set.of("bp1"))));
        assertUnavailable(assess(Set.of("mp1")), "one-to-one mapping");
    }

    @Test
    void refusesNonlinearPlanOrInvalidViewBaseline() {
        when(analysis.hasSingleOlapScan()).thenReturn(false);
        assertUnavailable(assess(Set.of("mp1")), "single native OLAP scan");
        when(analysis.hasSingleOlapScan()).thenReturn(true);
        when(mv.getPartitionsNeedingRebuild()).thenReturn(Set.of("mp1"));
        assertUnavailable(assess(Set.of("mp1")), "needs a refresh baseline");
    }

    @Test
    void defaultsToExistingOrderOnTieOrSaturatedEstimates() {
        Cost cost = new Cost(30, 10, 10);
        Assertions.assertFalse(IvmAutoRefreshCost.compareScopes(Set.of("mp1"), Set.of("mp1"), cost, cost)
                .prefersPartitions());
        Cost huge = new Cost(Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE);
        Assertions.assertEquals(Long.MAX_VALUE, huge.totalBytes());
        Assertions.assertEquals(huge, huge.plus(cost));
    }

    @Test
    void optInPropertyDefaultsOffAndRejectsNonBooleanValues() {
        Assertions.assertFalse(new MTMV().isIvmCostBasedAutoRefreshEnabled());
        String property = PropertyAnalyzer.PROPERTIES_IVM_COST_BASED_AUTO_REFRESH;
        Assertions.assertTrue(MTMVPropertyUtil.MV_PROPERTY_KEYS.contains(property));
        Assertions.assertDoesNotThrow(() -> MTMVPropertyUtil.analyzeProperty(property, "true"));
        Assertions.assertDoesNotThrow(() -> MTMVPropertyUtil.analyzeProperty(property, "false"));
        Assertions.assertThrows(AnalysisException.class, () -> MTMVPropertyUtil.analyzeProperty(property, "other"));
    }

    private Assessment assess(Set<String> partitions) {
        try (MockedStatic<IvmUtil> ivmUtil = mockStatic(IvmUtil.class)) {
            ivmUtil.when(() -> IvmUtil.getIvmStream(mv, base)).thenReturn(stream);
            return IvmAutoRefreshCost.assess(context, analysis, partitions);
        }
    }

    private void reportChangelog(long rows, long bytes) {
        MaterializedIndex reported = index(rows, bytes);
        when(changedBase.getIndex(CHANGELOG_INDEX_ID)).thenReturn(reported);
    }

    private static void assertUnavailable(Assessment assessment, String reason) {
        Assertions.assertTrue(assessment.comparison().isEmpty());
        Assertions.assertFalse(assessment.prefersPartitions());
        Assertions.assertTrue(assessment.explain(true).contains("Recommendation: DEFAULT"));
        Assertions.assertTrue(assessment.reason().contains(reason), assessment.reason());
    }

    private static PartitionStreamState baseline(long offset) {
        return PartitionStreamState.restored(offset, 1L, null, 1000L, 100L);
    }

    private static Partition partition(String name, long id, long version, long tso) {
        Partition partition = mock(Partition.class);
        when(partition.getName()).thenReturn(name);
        when(partition.getId()).thenReturn(id);
        when(partition.getVisibleVersion()).thenReturn(version);
        when(partition.getCommittedVersion()).thenReturn(version);
        when(partition.getTso()).thenReturn(tso);
        when(partition.hasData()).thenReturn(true);
        return partition;
    }

    private static MaterializedIndex index(long rows, long bytes) {
        MaterializedIndex index = mock(MaterializedIndex.class);
        when(index.getRowCountReported()).thenReturn(true);
        when(index.getRowCount()).thenReturn(rows);
        when(index.getDataSize(true, false)).thenReturn(bytes);
        return index;
    }
}
