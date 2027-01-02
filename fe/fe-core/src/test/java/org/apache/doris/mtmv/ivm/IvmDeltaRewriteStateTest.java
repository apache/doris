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

import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.ChangelogConfig;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.LocalTablet;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.MaterializedIndexMeta;
import org.apache.doris.catalog.OlapChangelogTableWrapper;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.OlapTableWrapper;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.RandomDistributionInfo;
import org.apache.doris.catalog.SinglePartitionInfo;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.Type;
import org.apache.doris.catalog.stream.OlapTableStream;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.catalog.stream.StreamReadMode;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.CloudTableStreamReadStateHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.rules.analysis.CloudTableStreamReadStateHook;
import org.apache.doris.nereids.rules.rewrite.NormalizeOlapTableStreamScan;
import org.apache.doris.nereids.rules.rewrite.PruneEmptyPartition;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TStorageMedium;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

class IvmDeltaRewriteStateTest extends IvmDeltaTestBase {

    @Test
    void testSequenceEncodesSequencePrefixAndDeltaIndex() {
        IvmDeltaRewriteState state = new IvmDeltaRewriteState(
                ImmutableMap.of(), false, 7L, BigIntType.INSTANCE, ImmutableMap.of());

        for (int i = 0; i < 5; i++) {
            state.nextDeltaIndex();
        }
        Assertions.assertEquals((7L << 11) | (5L << 1) | 1,
                ((BigIntLiteral) state.toSequence(state.nextDeltaIndex())).getValue());
    }

    @Test
    void testCreateDeltaScanRestrictsToWindowPartitions() {
        OlapTable table = buildMultiPartitionTable(3);
        OlapTableStream stream = registerTestStream(table, 1L);
        IvmDeltaRewriteState state = new IvmDeltaRewriteState(
                ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE,
                ImmutableMap.of(table, ImmutableList.of(partitionId(table, 2), partitionId(table, 3))));

        Optional<LogicalOlapTableStreamScan> deltaScan = state.createDeltaScan(
                new LogicalOlapScan(PlanConstructor.getNextRelationId(), table, ImmutableList.of("test_db")));
        Assertions.assertTrue(deltaScan.isPresent());
        Assertions.assertEquals(ImmutableList.of(partitionId(table, 2), partitionId(table, 3)),
                deltaScan.get().getSelectedPartitionIds());
    }

    @Test
    void testRestrictWindowLeavesUnlimitedScanUnchanged() {
        OlapTable table = buildMultiPartitionTable(3);
        OlapTableStream stream = registerTestStream(table, 1L);
        IvmDeltaRewriteState state = new IvmDeltaRewriteState(
                ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE, ImmutableMap.of());

        LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
        Assertions.assertSame(scan, state.restrictWindow(scan));
    }

    @Test
    void testRestrictWindowAppliesToExcludedTable() {
        // An excluded table (not in the streams map) still gets its snapshot side windowed.
        OlapTable table = buildMultiPartitionTable(3);
        IvmDeltaRewriteState state = new IvmDeltaRewriteState(
                ImmutableMap.of(), false, 1L, BigIntType.INSTANCE,
                ImmutableMap.of(table, ImmutableList.of(partitionId(table, 3))));

        LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
        Assertions.assertTrue(state.isExcluded(scan));
        LogicalOlapScan restricted = state.restrictWindow(scan);
        Assertions.assertEquals(ImmutableList.of(partitionId(table, 3)), restricted.getSelectedPartitionIds());
    }

    @Test
    void testCreateDeltaScanNarrowsTabletsToWindowPartitions() {
        OlapTable table = buildMultiPartitionTable(3);
        addTablet(table, 1, 1001L);
        addTablet(table, 2, 1002L);
        addTablet(table, 3, 1003L);
        OlapTableStream stream = registerTestStream(table, 1L);
        IvmDeltaRewriteState state = new IvmDeltaRewriteState(
                ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE,
                ImmutableMap.of(table, ImmutableList.of(partitionId(table, 2), partitionId(table, 3))));

        LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"))
                .withSelectedTabletIds(ImmutableList.of(1001L, 1002L, 1003L));
        Optional<LogicalOlapTableStreamScan> deltaScan = state.createDeltaScan(scan);
        Assertions.assertTrue(deltaScan.isPresent());
        // Tablet 1001 belongs to partition 1 (outside the window) and is dropped.
        Assertions.assertEquals(ImmutableList.of(1002L, 1003L), deltaScan.get().getSelectedTabletIds());
    }

    @Test
    void testRestrictWindowIntersectsExistingSelection() {
        OlapTable table = buildMultiPartitionTable(3);
        OlapTableStream stream = registerTestStream(table, 1L);
        IvmDeltaRewriteState state = new IvmDeltaRewriteState(
                ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE,
                ImmutableMap.of(table, ImmutableList.of(partitionId(table, 2), partitionId(table, 3))));

        // Pre-existing selection p1+p2 intersects the window p2+p3 -> p2 only.
        LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"))
                .withSelectedPartitionIds(ImmutableList.of(partitionId(table, 1), partitionId(table, 2)));
        LogicalOlapScan restricted = state.restrictWindow(scan);
        Assertions.assertEquals(ImmutableList.of(partitionId(table, 2)), restricted.getSelectedPartitionIds());
    }

    @Test
    void testRestrictWindowRestrictsAllPartitionsSelection() {
        OlapTable table = buildMultiPartitionTable(3);
        OlapTableStream stream = registerTestStream(table, 1L);
        IvmDeltaRewriteState state = new IvmDeltaRewriteState(
                ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE,
                ImmutableMap.of(table, ImmutableList.of(partitionId(table, 3))));

        LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
        LogicalOlapScan restricted = state.restrictWindow(scan);
        Assertions.assertEquals(ImmutableList.of(partitionId(table, 3)), restricted.getSelectedPartitionIds());
    }

    private OlapTable buildMultiPartitionTable(int partitionCount) {
        OlapTable table = PlanConstructor.newOlapTable(0, "t1", 0);
        for (int i = 1; i <= partitionCount; i++) {
            long partitionId = table.getId() * 100 + i;
            Partition partition = new Partition(partitionId, "p" + i,
                    new MaterializedIndex(table.getBaseIndexId(), MaterializedIndex.IndexState.NORMAL),
                    new RandomDistributionInfo(1));
            table.addPartition(partition);
        }
        enableChangelog(table);
        table.setQualifiedDbName("test_db");
        return table;
    }

    private long partitionId(OlapTable table, int partitionIndex) {
        return table.getPartition("p" + partitionIndex).getId();
    }

    private void addTablet(OlapTable table, int partitionIndex, long tabletId) {
        Partition partition = table.getPartition("p" + partitionIndex);
        MaterializedIndex index = partition.getBaseIndex();
        index.addTablet(new LocalTablet(tabletId),
                new TabletMeta(1L, table.getId(), partition.getId(), index.getId(), 0, TStorageMedium.HDD, true));
    }

    @Test
    void testLargeIntSequenceEncodesSequencePrefixAndDeltaIndex() {
        IvmDeltaRewriteState state = new IvmDeltaRewriteState(
                ImmutableMap.of(), false, 7L, LargeIntType.INSTANCE, ImmutableMap.of());

        for (int i = 0; i < 3; i++) {
            state.nextDeltaIndex();
        }
        LargeIntLiteral sequence = (LargeIntLiteral) state.toSequence(state.nextDeltaIndex());
        Assertions.assertEquals(java.math.BigInteger.valueOf(7).shiftLeft(75)
                .or(java.math.BigInteger.valueOf(3).shiftLeft(65)).or(java.math.BigInteger.ONE), sequence.getValue());
    }

    @Test
    void testSequenceRejectsTooManyDeltaScans() {
        IvmDeltaRewriteState state = new IvmDeltaRewriteState(
                ImmutableMap.of(), false, 1L, BigIntType.INSTANCE, ImmutableMap.of());

        for (int i = 0; i < 1024; i++) {
            state.nextDeltaIndex();
        }
        IvmException exception = Assertions.assertThrows(IvmException.class, state::nextDeltaIndex);
        Assertions.assertTrue(exception.getMessage().contains("too many delta scans"));
    }

    @Test
    void testExcludedTableDoesNotCreateDeltaScan() {
        IvmDeltaRewriteState state = new IvmDeltaRewriteState(
                ImmutableMap.of(), false, 1L, BigIntType.INSTANCE, ImmutableMap.of());

        Assertions.assertTrue(state.isExcluded(buildScan()));
        Assertions.assertFalse(state.createDeltaScan(buildScan()).isPresent());
    }

    @Test
    void testCloudReadStatesDriveDeltaPostSnapshotHeuristicsAndRewritePipeline() {
        OlapTable table = buildUniqueMowChangelogTable(901L, "t_cloud_mow");
        Partition p1 = table.getPartition("p1");
        p1.getIndex(table.getBaseIndexId()).setRowCount(100L);
        String originalCloudUniqueId = Config.cloud_unique_id;
        boolean originalRunningUnitTest = FeConstants.runningUnitTest;
        ConnectContext previousCtx = ConnectContext.get();
        try {
            // Partition.hasData() returns true unconditionally while FeConstants.runningUnitTest is true.
            FeConstants.runningUnitTest = false;
            // Simulate a stale local partition cache stuck at PARTITION_INIT_VERSION (hasData() == false).
            p1.setVisibleVersionAndTime(Partition.PARTITION_INIT_VERSION, 0L);
            Assertions.assertFalse(p1.hasData());

            OlapTableStream stream = registerTestStream(table, 1L);
            LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                    ImmutableList.of("test_db"));

            // 1. Non-cloud mode: stale/empty local partition skips delta scan.
            Config.cloud_unique_id = "";
            IvmDeltaRewriteState localState = new IvmDeltaRewriteState(
                    ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE, ImmutableMap.of());
            Assertions.assertFalse(localState.createDeltaScan(scan).isPresent());

            // 2. Cloud mode with genuinely empty MetaService partition (v=1) short-circuits delta scan.
            Config.cloud_unique_id = "test_cloud_unique_id";
            Cloud.TableStreamPartitionReadStatePB emptyMsState = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                    .setPartitionId(p1.getId())
                    .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                    .setEndTso(-1L)
                    .setVisibleVersion(Partition.PARTITION_INIT_VERSION)
                    .build();
            IvmDeltaRewriteState cloudEmptyState = new IvmDeltaRewriteState(
                    ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE, ImmutableMap.of(),
                    ImmutableMap.of(table, ImmutableMap.of(p1.getId(), emptyMsState)));
            Assertions.assertFalse(cloudEmptyState.createDeltaScan(scan).isPresent());

            // 3. Cloud mode with caught-up MetaService partition (v=2, offset == end) short-circuits delta scan.
            Cloud.TableStreamPartitionReadStatePB caughtUpMsState = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                    .setPartitionId(p1.getId())
                    .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                    .setOffsetTso(2000L)
                    .setEndTso(2000L)
                    .setVisibleVersion(2L)
                    .build();
            IvmDeltaRewriteState cloudCaughtUpState = new IvmDeltaRewriteState(
                    ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE, ImmutableMap.of(),
                    ImmutableMap.of(table, ImmutableMap.of(p1.getId(), caughtUpMsState)));
            Assertions.assertFalse(cloudCaughtUpState.createDeltaScan(scan).isPresent());

            // 4. Cloud mode with stale local v=1 cache vs MetaService v=2 (consumed with pending delta):
            //    delta scan is created with pre-installed cloud states, postSnapshot is pinned to v=2,
            //    and heuristics (requiresSnapshotRebuild / estimatePreSnapshotRebuildRows) see pending rebuild.
            Cloud.TableStreamPartitionReadStatePB pendingConsumedMsState =
                    Cloud.TableStreamPartitionReadStatePB.newBuilder()
                            .setPartitionId(p1.getId())
                            .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                            .setOffsetTso(1000L)
                            .setEndTso(2000L)
                            .setVisibleVersion(2L)
                            .build();
            IvmDeltaRewriteState cloudPendingState = new IvmDeltaRewriteState(
                    ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE, ImmutableMap.of(),
                    ImmutableMap.of(table, ImmutableMap.of(p1.getId(), pendingConsumedMsState)));

            Optional<LogicalOlapTableStreamScan> deltaScanOpt = cloudPendingState.createDeltaScan(scan);
            Assertions.assertTrue(deltaScanOpt.isPresent());
            LogicalOlapTableStreamScan deltaScan = deltaScanOpt.get();
            Assertions.assertTrue(deltaScan.getTable().hasCloudReadStates());
            Assertions.assertEquals(ImmutableList.of(p1.getId()), deltaScan.getSelectedPartitionIds());

            // preSnapshot and heuristics use pre-fetched cloud states even though local stream state is empty.
            LogicalOlapTableStreamScan preSnapScan =
                    (LogicalOlapTableStreamScan) cloudPendingState.createSnapshotScan(scan, true);
            Assertions.assertTrue(preSnapScan.getTable().hasCloudReadStates());
            Assertions.assertTrue(cloudPendingState.requiresSnapshotRebuild(preSnapScan));
            Assertions.assertEquals(100L, cloudPendingState.estimatePreSnapshotRebuildRows(scan));

            // postSnapshot stays a plain unwrapped LogicalOlapScan over the base table.
            LogicalPlan postSnapPlan = cloudPendingState.createSnapshotScan(scan, false);
            Assertions.assertTrue(postSnapPlan instanceof LogicalOlapScan);
            LogicalOlapScan postSnapScan = (LogicalOlapScan) postSnapPlan;
            Assertions.assertSame(table, postSnapScan.getTable());

            // 5. End-to-end Rewriter topDown(PruneEmptyPartition, NormalizeOlapTableStreamScan) over stale v=1 cache
            //    with IvmRewriteContext installed on StatementContext, verifying exact lowered wrapper classes:
            //    - consumed deltaScan -> OlapChangelogTableWrapper
            //    - unconsumed deltaScan (UNKNOWN v=2) -> OlapTableWrapper (IVM base-table redirect, NOT changelog)
            //    - consumed preSnapshot -> OlapTableWrapper + OlapChangelogTableWrapper (MOW snapshot rebuild)
            //    - RESET -> OlapTableWrapper
            ConnectContext ctx = MemoTestUtils.createConnectContext();
            ctx.setThreadLocalInfo();
            MTMV mtmv = buildMtmvFromPlan(scan.getOutput());
            mtmv.setId(1L);
            assertSurvivesTopDownPruneAndNormalize(ctx, mtmv, deltaScan, p1.getId(),
                    Set.of(OlapChangelogTableWrapper.class));
            assertSurvivesTopDownPruneAndNormalize(ctx, mtmv, preSnapScan, p1.getId(),
                    Set.of(OlapTableWrapper.class, OlapChangelogTableWrapper.class));

            Cloud.TableStreamPartitionReadStatePB unknownPendingV2 =
                    Cloud.TableStreamPartitionReadStatePB.newBuilder()
                            .setPartitionId(p1.getId())
                            .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                            .setEndTso(2000L)
                            .setVisibleVersion(2L)
                            .build();
            IvmDeltaRewriteState cloudUnknownState = new IvmDeltaRewriteState(
                    ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE, ImmutableMap.of(),
                    ImmutableMap.of(table, ImmutableMap.of(p1.getId(), unknownPendingV2)));
            LogicalOlapTableStreamScan unconsumedDeltaScan = cloudUnknownState.createDeltaScan(scan).orElseThrow();
            assertSurvivesTopDownPruneAndNormalize(ctx, mtmv, unconsumedDeltaScan, p1.getId(),
                    Set.of(OlapTableWrapper.class));
            assertSurvivesTopDownPruneAndNormalize(ctx, mtmv,
                    unconsumedDeltaScan.withReadMode(StreamReadMode.RESET), p1.getId(),
                    Set.of(OlapTableWrapper.class));

            // 6. Sentinel CONSUMED(-1) heuristics: no real baseline -> no snapshot rebuild, 0 rebuild rows.
            Cloud.TableStreamPartitionReadStatePB sentinelConsumedV2 =
                    Cloud.TableStreamPartitionReadStatePB.newBuilder()
                            .setPartitionId(p1.getId())
                            .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_CONSUMED)
                            .setOffsetTso(-1L)
                            .setEndTso(2000L)
                            .setVisibleVersion(2L)
                            .build();
            IvmDeltaRewriteState sentinelState = new IvmDeltaRewriteState(
                    ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE, ImmutableMap.of(),
                    ImmutableMap.of(table, ImmutableMap.of(p1.getId(), sentinelConsumedV2)));
            LogicalOlapTableStreamScan sentinelPreSnap =
                    (LogicalOlapTableStreamScan) sentinelState.createSnapshotScan(scan, true);
            Assertions.assertFalse(sentinelState.requiresSnapshotRebuild(sentinelPreSnap));
            Assertions.assertEquals(0L, sentinelState.estimatePreSnapshotRebuildRows(scan));

            // 7. Duplicate selectedPartitionIds (e.g., PARTITION(p1, p1)) do not crash installCloudReadStates.
            LogicalOlapScan dupPartScan = scan.withSelectedPartitionIds(ImmutableList.of(p1.getId(), p1.getId()));
            LogicalOlapTableStreamScan dupDelta = cloudPendingState.createDeltaScan(dupPartScan).orElseThrow();
            Assertions.assertTrue(dupDelta.getTable().hasCloudReadStates());
            LogicalOlapTableStreamScan dupPreSnap =
                    (LogicalOlapTableStreamScan) cloudPendingState.createSnapshotScan(dupPartScan, true);
            Assertions.assertTrue(dupPreSnap.getTable().hasCloudReadStates());

            // 8. Window-produced empty selection returns false from requiresSnapshotRebuild instead of expanding
            //    to all table partitions; missing cloud read state fails fast with NullPointerException.
            IvmDeltaRewriteState emptyWindowState = new IvmDeltaRewriteState(
                    ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE,
                    ImmutableMap.of(table, ImmutableList.of()),
                    ImmutableMap.of(table, ImmutableMap.of(p1.getId(), pendingConsumedMsState)));
            LogicalOlapTableStreamScan emptySelectedPreSnap = (LogicalOlapTableStreamScan) emptyWindowState
                    .createSnapshotScan(scan.withSelectedPartitionIds(ImmutableList.of()), true);
            Assertions.assertFalse(emptyWindowState.requiresSnapshotRebuild(emptySelectedPreSnap));

            IvmDeltaRewriteState missingState = new IvmDeltaRewriteState(
                    ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE, ImmutableMap.of(),
                    ImmutableMap.of(table, ImmutableMap.of()));
            Assertions.assertThrows(NullPointerException.class, () -> missingState.createDeltaScan(scan));
            Assertions.assertThrows(NullPointerException.class, () -> missingState.createSnapshotScan(scan, true));
        } finally {
            Config.cloud_unique_id = originalCloudUniqueId;
            FeConstants.runningUnitTest = originalRunningUnitTest;
            if (previousCtx != null) {
                previousCtx.setThreadLocalInfo();
            } else {
                ConnectContext.remove();
            }
        }
    }

    private void assertSurvivesTopDownPruneAndNormalize(ConnectContext ctx, MTMV mtmv, Plan inputPlan,
            long expectedPartitionId, Set<Class<?>> expectedWrapperClasses) {
        CascadesContext cascadesContext = MemoTestUtils.createCascadesContext(ctx, inputPlan);
        cascadesContext.getStatementContext().setIvmRewriteContext(
                Optional.of(IvmRewriteContext.incremental(mtmv, Collections.emptyMap())));
        cascadesContext.getStatementContext().getOrRegisterChangelogReferenceTso(() -> 2000L);
        Plan rewritten = PlanChecker.from(cascadesContext)
                .applyTopDown(new PruneEmptyPartition(), new NormalizeOlapTableStreamScan())
                .getCascadesContext().getRewritePlan();
        Assertions.assertTrue(rewritten.collectToList(LogicalEmptyRelation.class::isInstance).isEmpty(),
                "Stale local v=1 cache must not prune cloud scan to LogicalEmptyRelation: " + rewritten.treeString());
        List<LogicalOlapScan> loweredScans = rewritten.collectToList(LogicalOlapScan.class::isInstance);
        Assertions.assertFalse(loweredScans.isEmpty(),
                "Expected lowered LogicalOlapScan after topDown prune+normalize: " + rewritten.treeString());
        Set<Class<?>> actualWrapperClasses = loweredScans.stream()
                .map(s -> s.getTable().getClass())
                .collect(Collectors.toSet());
        Assertions.assertEquals(expectedWrapperClasses, actualWrapperClasses,
                "Unexpected lowered wrapper classes in plan: " + rewritten.treeString());
        for (LogicalOlapScan lowered : loweredScans) {
            Assertions.assertEquals(ImmutableList.of(expectedPartitionId), lowered.getSelectedPartitionIds());
            Assertions.assertTrue(((OlapTableWrapper) lowered.getTable()).hasFixedVisibleVersions());
        }
    }

    @Test
    void testCloudIvmDeltaRewriteHelperPreSnapshotAndScalarAgg() {
        OlapTable table = buildUniqueMowChangelogTable(910L, "t_scalar_agg");
        Partition p1 = table.getPartition("p1");
        OlapTableStream stream = registerTestStream(table, 200L);
        LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));

        String originalCloudUniqueId = Config.cloud_unique_id;
        boolean originalRunningUnitTest = FeConstants.runningUnitTest;
        ConnectContext previousCtx = ConnectContext.get();
        try {
            FeConstants.runningUnitTest = false;
            p1.setVisibleVersionAndTime(Partition.PARTITION_INIT_VERSION, 0L);
            Config.cloud_unique_id = "test_cloud_unique_id";

            Cloud.TableStreamPartitionReadStatePB pendingV2 = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                    .setPartitionId(p1.getId())
                    .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                    .setEndTso(2000L)
                    .setVisibleVersion(2L)
                    .build();
            IvmDeltaRewriteState pendingState = new IvmDeltaRewriteState(
                    ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE, ImmutableMap.of(),
                    ImmutableMap.of(table, ImmutableMap.of(p1.getId(), pendingV2)));

            // IvmDeltaRewriteHelper#preSnapshot installs cloud read states; postSnapshot stays a plain OlapScan.
            Pair<Plan, Map<Slot, Slot>> preSnap = IvmDeltaRewriteHelper.INSTANCE.preSnapshot(scan, pendingState);
            List<LogicalOlapTableStreamScan> preScans = preSnap.first
                    .collectToList(LogicalOlapTableStreamScan.class::isInstance);
            Assertions.assertEquals(1, preScans.size());
            Assertions.assertTrue(preScans.get(0).getTable().hasCloudReadStates());

            Pair<Plan, Map<Slot, Slot>> postSnap = IvmDeltaRewriteHelper.INSTANCE.postSnapshot(scan, pendingState);
            List<LogicalOlapScan> postScans = postSnap.first.collectToList(LogicalOlapScan.class::isInstance);
            Assertions.assertEquals(1, postScans.size());
            Assertions.assertSame(table, postScans.get(0).getTable());

            // IvmDeltaRewriter on scalar aggregate: empty MS v=1 returns empty, pending MS v=2 over stale v=1 emits.
            LogicalAggregate<LogicalOlapScan> scalarAgg = new LogicalAggregate<>(
                    ImmutableList.of(), ImmutableList.of(new Alias(new Count(), "cnt")), scan);
            PlanBundle aggBundle = normalizeAggPlan(scalarAgg);
            MTMV aggMtmv = buildMtmvFromPlan(aggBundle.normalizedPlan.getOutput());
            aggMtmv.setId(201L);
            IvmIncrRefreshContext aggRefreshCtx = new IvmIncrRefreshContext(
                    aggMtmv, aggBundle.connectContext, aggBundle.rewriteResult, false);
            Cloud.TableStreamPartitionReadStatePB emptyV1 = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                    .setPartitionId(p1.getId())
                    .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                    .setEndTso(-1L)
                    .setVisibleVersion(Partition.PARTITION_INIT_VERSION)
                    .build();
            IvmDeltaRewriteState emptyAggState = new IvmDeltaRewriteState(
                    ImmutableMap.of(table, stream), false, 1L, BigIntType.INSTANCE, ImmutableMap.of(),
                    ImmutableMap.of(table, ImmutableMap.of(p1.getId(), emptyV1)));
            Assertions.assertFalse(new IvmDeltaRewriter().rewriteDelta(
                    aggBundle.normalizedPlan, aggRefreshCtx, emptyAggState).isPresent());
            Assertions.assertTrue(new IvmDeltaRewriter().rewriteDelta(
                    aggBundle.normalizedPlan, aggRefreshCtx, pendingState).isPresent());
        } finally {
            Config.cloud_unique_id = originalCloudUniqueId;
            FeConstants.runningUnitTest = originalRunningUnitTest;
            if (previousCtx != null) {
                previousCtx.setThreadLocalInfo();
            } else {
                ConnectContext.remove();
            }
        }
    }

    @Test
    void testForUniqueKeysPreFetchesCloudReadStatesOnceAndHookIsNoOp() throws Exception {
        OlapTable table = buildMultiPartitionTable(1);
        Partition p1 = table.getPartition("p1");
        OlapTableStream stream = registerTestStream(table, 100L);
        LogicalOlapScan scan = new LogicalOlapScan(PlanConstructor.getNextRelationId(), table,
                ImmutableList.of("test_db"));
        ConnectContext ctx = MemoTestUtils.createConnectContext();
        ctx.setStatementContext(new StatementContext());
        MTMV mtmv = buildMtmvFromPlan(scan.getOutput());
        mtmv.setId(100L);
        IvmIncrRefreshContext refreshCtx = new IvmIncrRefreshContext(
                mtmv, ctx, "REFRESH", ignored -> {}, ignored -> {});
        String originalCloudUniqueId = Config.cloud_unique_id;
        boolean originalRunningUnitTest = FeConstants.runningUnitTest;
        try {
            FeConstants.runningUnitTest = false;
            p1.setVisibleVersionAndTime(Partition.PARTITION_INIT_VERSION, 0L);
            Config.cloud_unique_id = "test_cloud_unique_id";

            Cloud.TableStreamIdentityPB identity = OlapTableStreamWrapper.buildCloudIdentity(stream);
            Cloud.TableStreamPartitionReadStatePB p1Pending = Cloud.TableStreamPartitionReadStatePB.newBuilder()
                    .setPartitionId(p1.getId())
                    .setOffsetState(Cloud.TableStreamOffsetStatePB.TABLE_STREAM_OFFSET_UNKNOWN)
                    .setEndTso(2000L)
                    .setVisibleVersion(2L)
                    .build();

            try (MockedStatic<CloudTableStreamReadStateHelper> helperMock =
                    Mockito.mockStatic(CloudTableStreamReadStateHelper.class)) {
                helperMock.when(() -> CloudTableStreamReadStateHelper.getReadStates(Mockito.anyMap()))
                        .thenReturn(Map.of(identity, Map.of(p1.getId(), p1Pending)));

                IvmDeltaRewriteState state = IvmDeltaRewriteState.forUniqueKeys(
                        scan, refreshCtx, 1L, ImmutableMap.of());
                LogicalOlapTableStreamScan deltaScan = state.createDeltaScan(scan).orElseThrow();
                Assertions.assertTrue(deltaScan.getTable().hasCloudReadStates());
                // CloudTableStreamReadStateHook sees already-installed states and issues no second RPC.
                CloudTableStreamReadStateHook.installReadStates(deltaScan);
                helperMock.verify(() -> CloudTableStreamReadStateHelper.getReadStates(Mockito.anyMap()),
                        Mockito.times(1));

                // forAppendOnlyDup also pre-fetches cloud read states once and skips a second RPC in the hook.
                IvmDeltaRewriteState dupState = IvmDeltaRewriteState.forAppendOnlyDup(
                        scan, refreshCtx, ImmutableMap.of());
                LogicalOlapTableStreamScan dupDeltaScan = dupState.createDeltaScan(scan).orElseThrow();
                Assertions.assertTrue(dupDeltaScan.getTable().hasCloudReadStates());
                CloudTableStreamReadStateHook.installReadStates(dupDeltaScan);
                helperMock.verify(() -> CloudTableStreamReadStateHelper.getReadStates(Mockito.anyMap()),
                        Mockito.times(2));
            }
        } finally {
            Config.cloud_unique_id = originalCloudUniqueId;
            FeConstants.runningUnitTest = originalRunningUnitTest;
        }
    }

    private OlapTable buildUniqueMowChangelogTable(long tableId, String tableName) {
        long baseIndexId = tableId * 10 + 1;
        Column k1 = new Column("k1", PrimitiveType.INT);
        k1.setIsKey(true);
        Column v1 = new Column("v1", PrimitiveType.INT);
        v1.setIsKey(false);
        Column commitTso = new Column(Column.COMMIT_TSO_COL, Type.BIGINT, false, AggregateType.NONE,
                false, "commit tso", false);
        List<Column> baseSchema = Lists.newArrayList(k1, v1, commitTso);

        OlapTable table = new OlapTable(tableId, tableName, baseSchema, KeysType.UNIQUE_KEYS,
                new SinglePartitionInfo(), new RandomDistributionInfo(1));
        table.setQualifiedDbName("test_db");
        table.setBaseIndexId(baseIndexId);
        table.setEnableUniqueKeyMergeOnWrite(true);
        table.setIndexMeta(baseIndexId, tableName, baseSchema, 1, 1, (short) 1,
                TStorageType.COLUMN, KeysType.UNIQUE_KEYS);

        table.setChangelogConfig(new ChangelogConfig(true, ChangelogConfig.TTL_SECONDS, true));
        long changelogIndexId = tableId * 10 + 2;
        List<Column> changelogSchema = table.generateTableChangelogSchema();
        MaterializedIndexMeta changelogIndexMeta = new MaterializedIndexMeta(changelogIndexId, changelogSchema,
                1, 1, (short) 1, TStorageType.COLUMN, KeysType.DUP_KEYS, null, null, null, null);
        changelogIndexMeta.initSchemaColumnUniqueId();
        table.setChangelogIndexMeta(changelogIndexMeta, "changelog");
        table.rebuildFullSchema();

        long partitionId = tableId * 100 + 1;
        Partition partition = new Partition(partitionId, "p1",
                new MaterializedIndex(baseIndexId, MaterializedIndex.IndexState.NORMAL),
                new RandomDistributionInfo(1));
        partition.setVisibleVersionAndTime(Partition.PARTITION_INIT_VERSION + 1, 100L, 100L);
        table.addPartition(partition);
        return table;
    }
}
