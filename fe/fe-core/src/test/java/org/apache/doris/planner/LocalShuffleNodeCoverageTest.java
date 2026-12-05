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

package org.apache.doris.planner;

import org.apache.doris.analysis.AggregateInfo;
import org.apache.doris.analysis.AssertNumRowsElement;
import org.apache.doris.analysis.BinaryPredicate;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.ExprToThriftVisitor;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.FunctionParams;
import org.apache.doris.analysis.GroupingInfo;
import org.apache.doris.analysis.JoinOperator;
import org.apache.doris.analysis.OrderByElement;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.SortInfo;
import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.AggregateFunction;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Function;
import org.apache.doris.catalog.FunctionName;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.datasource.scan.FileQueryScanNode;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.trees.plans.PartitionTopnPhase;
import org.apache.doris.nereids.trees.plans.WindowFuncType;
import org.apache.doris.nereids.trees.plans.distribute.DistributedPlan;
import org.apache.doris.nereids.trees.plans.distribute.FragmentIdMapping;
import org.apache.doris.nereids.trees.plans.distribute.PipelineDistributedPlan;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendWorker;
import org.apache.doris.nereids.trees.plans.distribute.worker.job.AssignedJob;
import org.apache.doris.planner.LocalExchangeNode.LocalExchangeType;
import org.apache.doris.planner.LocalExchangeNode.LocalExchangeTypeRequire;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.protocol.ProtocolAdapter;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TExpr;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TFunction;
import org.apache.doris.thrift.TFunctionName;
import org.apache.doris.thrift.TPartitionType;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TScanRangeLocations;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

public class LocalShuffleNodeCoverageTest {
    private static final AtomicInteger NEXT_ID = new AtomicInteger(1);

    @Test
    public void testRequireSpecificAutoRequireHashPreservesSpecificHash() {
        // Pass-through operators (union / streaming agg / sort) forward their parent's specific
        // hash requirement downward via autoRequireHash() while leaving row placement to their
        // children. Every hash flavour must be forwarded unchanged: degrading a specific
        // LOCAL_EXECUTION_HASH_SHUFFLE requirement to the generic RequireHash would let a
        // bucket-distributed child satisfy it and keep its bucket placement while the operator
        // still advertised LOCAL_EXECUTION_HASH_SHUFFLE upward, so a bucket join upgraded to
        // local hash above it would skip its realign local exchange and compute wrong results.
        for (LocalExchangeType hashType : new LocalExchangeType[] {
                LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE,
                LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE,
                LocalExchangeType.BUCKET_HASH_SHUFFLE}) {
            LocalExchangeNode.RequireSpecific require = new LocalExchangeNode.RequireSpecific(hashType);
            LocalExchangeTypeRequire forwarded = require.autoRequireHash();
            Assertions.assertSame(require, forwarded,
                    "specific hash require " + hashType + " must be forwarded unchanged");
            Assertions.assertEquals(hashType, forwarded.preferType());
        }

        // A non-hash specific require still relaxes to the generic RequireHash, whose preferType
        // is GLOBAL_EXECUTION_HASH_SHUFFLE.
        LocalExchangeTypeRequire relaxed =
                new LocalExchangeNode.RequireSpecific(LocalExchangeType.PASSTHROUGH).autoRequireHash();
        Assertions.assertEquals(LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE, relaxed.preferType());
    }

    @Test
    public void testSelectNode() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();

        TrackingPlanNode childNoop = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        SelectNode selectWithNoopChild = new SelectNode(nextPlanNodeId(), childNoop);
        Pair<PlanNode, LocalExchangeType> output = selectWithNoopChild.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());

        // resolveExchangeType with RequireHash always returns LOCAL_EXECUTION_HASH_SHUFFLE
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second);
        Assertions.assertEquals(LocalExchangeNode.RequireHash.class, childNoop.lastRequire.getClass());
        assertChildLocalExchangeType(selectWithNoopChild, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        TrackingPlanNode childBucket = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.BUCKET_HASH_SHUFFLE);
        SelectNode selectWithBucketChild = new SelectNode(nextPlanNodeId(), childBucket);
        Pair<PlanNode, LocalExchangeType> bucketOutput = selectWithBucketChild.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.BUCKET_HASH_SHUFFLE, bucketOutput.second);
        Assertions.assertSame(childBucket, selectWithBucketChild.getChild(0));
    }

    @Test
    public void testRepeatNode() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();
        GroupingInfo groupingInfo = Mockito.mock(GroupingInfo.class);
        TupleDescriptor outputTuple = new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement()));
        Mockito.when(groupingInfo.getOutputTupleDesc()).thenReturn(outputTuple);
        Mockito.when(groupingInfo.getPreRepeatExprs()).thenReturn(Collections.emptyList());

        TrackingPlanNode childNoop = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        RepeatNode repeatNode = new RepeatNode(nextPlanNodeId(), childNoop, groupingInfo,
                Collections.singletonList(Collections.emptySet()), Collections.emptySet(),
                Collections.singletonList(Collections.emptyList()));
        Pair<PlanNode, LocalExchangeType> output = repeatNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        // RepeatNode must NOT forward the parent's HASH require to its child: it recurses
        // with noRequire (so no hash LE is pushed below the Repeat) and reports the child's
        // own distribution (NOOP) so the parent places the hash LE ABOVE the Repeat instead.
        // Pre-fix this forwarded RequireHash and inserted a LOCAL_HASH LE below the Repeat
        // (tpcds q67 skew).
        Assertions.assertEquals(LocalExchangeNode.NoRequire.class, childNoop.lastRequire.getClass());
        Assertions.assertEquals(LocalExchangeType.NOOP, output.second);
        Assertions.assertSame(childNoop, repeatNode.getChild(0));
    }

    @Test
    public void testTableFunctionNode() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();
        TrackingPlanNode childNoop = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TableFunctionNode tableFunctionNode = new TableFunctionNode(nextPlanNodeId(), childNoop,
                new TupleId(NEXT_ID.getAndIncrement()), new ArrayList<>(), new ArrayList<>(), new ArrayList<>());

        // TableFunctionNode always requires PASSTHROUGH from child and outputs NOOP.
        // This mirrors BE's TableFunctionOperatorX::required_data_distribution() override.
        // Parent's requireHash is ignored — TableFunction's own PASSTHROUGH requirement takes precedence.
        Pair<PlanNode, LocalExchangeType> output = tableFunctionNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, output.second);
        assertChildLocalExchangeType(tableFunctionNode, 0, LocalExchangeType.PASSTHROUGH);
    }

    @Test
    public void testPartitionSortNode() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();
        SortInfo sortInfo = Mockito.mock(SortInfo.class);
        TupleDescriptor sortTuple = new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement()));
        Mockito.when(sortInfo.getOrderingExprs()).thenReturn(Collections.emptyList());
        Mockito.when(sortInfo.getIsAscOrder()).thenReturn(Collections.emptyList());
        Mockito.when(sortInfo.getSortTupleDescriptor()).thenReturn(sortTuple);

        TrackingPlanNode childNoop = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        PartitionSortNode globalTopnNode = new PartitionSortNode(nextPlanNodeId(), childNoop,
                WindowFuncType.ROW_NUMBER, Collections.emptyList(), sortInfo, false, 1,
                PartitionTopnPhase.TWO_PHASE_GLOBAL_PTOPN);
        Pair<PlanNode, LocalExchangeType> globalOutput = globalTopnNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.noRequire());
        // enforceRequire resolves RequireHash to LOCAL_EXECUTION_HASH_SHUFFLE (FE-planned always uses LOCAL)
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, globalOutput.second);
        assertChildLocalExchangeType(globalTopnNode, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        TrackingPlanNode childNoop2 = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        PartitionSortNode passthroughNode = new PartitionSortNode(nextPlanNodeId(), childNoop2,
                WindowFuncType.ROW_NUMBER, Collections.emptyList(), sortInfo, false, 1,
                PartitionTopnPhase.TWO_PHASE_LOCAL_PTOPN);
        Pair<PlanNode, LocalExchangeType> passthroughOutput = passthroughNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeType.PASSTHROUGH, passthroughOutput.second);
        assertChildLocalExchangeType(passthroughNode, 0, LocalExchangeType.PASSTHROUGH);
    }

    @Test
    public void testMaterializationNode() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();
        TrackingPlanNode childNoop = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TupleDescriptor tupleDescriptor = new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement()));
        TestMaterializationNode node = new TestMaterializationNode(nextPlanNodeId(), tupleDescriptor, childNoop);

        // MaterializationNode.isSerialNode() returns true.  Without a fragment context,
        // isSerialOperatorOnBe() returns false (fragment == null guard), so the framework
        // does not skip the Layer 1 check and inserts a LocalExchange(PASSTHROUGH) to satisfy
        // MaterializationNode's requirePassthrough() requirement on its child.
        // In production with fragment.useSerialSource=true, isSerialOperatorOnBe would be
        // true and the framework would skip the LE — the test exercises the fragment-less
        // unit-test path which reflects the BE behavior when the fragment is not in
        // serial-source mode.
        Pair<PlanNode, LocalExchangeType> output = node.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.PASSTHROUGH, output.second);
        Assertions.assertInstanceOf(LocalExchangeNode.class, node.getChild(0));
    }

    @Test
    public void testCteAndRecursiveNodesAndEmptySet() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();

        CTEScanNode cteScanNode = new CTEScanNode(ScanContext.EMPTY);
        Pair<PlanNode, LocalExchangeType> cteOutput = cteScanNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, cteOutput.second);

        RecursiveCteScanNode recursiveScanNode = new RecursiveCteScanNode("r", nextPlanNodeId(),
                new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement())));
        Pair<PlanNode, LocalExchangeType> recursiveScanOutput = recursiveScanNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, recursiveScanOutput.second);

        EmptySetNode emptySetNode = new EmptySetNode(nextPlanNodeId(),
                new ArrayList<>(Collections.singletonList(new TupleId(NEXT_ID.getAndIncrement()))));
        Pair<PlanNode, LocalExchangeType> emptyOutput = emptySetNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, emptyOutput.second);

        TrackingPlanNode recursiveChild = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        RecursiveCteNode recursiveNode = new RecursiveCteNode(nextPlanNodeId(), new TupleId(NEXT_ID.getAndIncrement()),
                "r", true);
        recursiveNode.addChild(recursiveChild);
        Pair<PlanNode, LocalExchangeType> recursiveOutput = recursiveNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, recursiveOutput.second);
        Assertions.assertEquals(LocalExchangeNode.NoRequire.class, recursiveChild.lastRequire.getClass());
    }

    @Test
    public void testHashJoinNodeBranches() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();
        List<Expr> eqConjuncts = Collections.singletonList(Mockito.mock(BinaryPredicate.class));

        TrackingPlanNode probe = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode build = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode broadcastJoin = new HashJoinNode(nextPlanNodeId(), probe, build, JoinOperator.INNER_JOIN,
                eqConjuncts, Collections.emptyList(), null, null, false);
        broadcastJoin.setDistributionMode(DistributionMode.BROADCAST);
        Pair<PlanNode, LocalExchangeType> broadcastOutput = broadcastJoin.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, broadcastOutput.second);
        Assertions.assertSame(probe, broadcastJoin.getChild(0));
        Assertions.assertSame(build, broadcastJoin.getChild(1));

        TrackingPlanNode probe2 = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode build2 = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode bucketJoin = new HashJoinNode(nextPlanNodeId(), probe2, build2, JoinOperator.INNER_JOIN,
                eqConjuncts, Collections.emptyList(), null, null, false);
        bucketJoin.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        Pair<PlanNode, LocalExchangeType> bucketOutput = bucketJoin.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.BUCKET_HASH_SHUFFLE, bucketOutput.second);
        assertChildLocalExchangeType(bucketJoin, 0, LocalExchangeType.BUCKET_HASH_SHUFFLE);
        assertChildLocalExchangeType(bucketJoin, 1, LocalExchangeType.BUCKET_HASH_SHUFFLE);

        TrackingScanNode probeScan = new TrackingScanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode buildPlan = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode hashJoin = new HashJoinNode(nextPlanNodeId(), probeScan, buildPlan, JoinOperator.INNER_JOIN,
                eqConjuncts, Collections.emptyList(), null, null, false);
        hashJoin.setDistributionMode(DistributionMode.PARTITIONED);
        Pair<PlanNode, LocalExchangeType> hashOutput = hashJoin.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        // PARTITIONED join requires GLOBAL hash to match cross-fragment exchange
        Assertions.assertEquals(LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE, hashOutput.second);
        assertChildLocalExchangeType(hashJoin, 0, LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE);
        assertChildLocalExchangeType(hashJoin, 1, LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE);

        // PARTITIONED join with probe child already providing GLOBAL hash
        // (e.g. upstream ExchangeNode) should satisfy requireGlobalExecutionHash without
        // inserting a new exchange.
        TrackingPlanNode probeGlobal = new TrackingPlanNode(nextPlanNodeId(),
                LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE);
        TrackingPlanNode buildGlobal = new TrackingPlanNode(nextPlanNodeId(),
                LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE);
        HashJoinNode partitionedSatisfied = new HashJoinNode(nextPlanNodeId(), probeGlobal, buildGlobal,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        partitionedSatisfied.setDistributionMode(DistributionMode.PARTITIONED);
        Pair<PlanNode, LocalExchangeType> satisfiedOutput = partitionedSatisfied.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE, satisfiedOutput.second);
        Assertions.assertSame(probeGlobal, partitionedSatisfied.getChild(0),
                "no exchange should be inserted when child already provides GLOBAL hash");
        Assertions.assertSame(buildGlobal, partitionedSatisfied.getChild(1));

        // PARTITIONED join with serial source falls back to LOCAL hash
        // because GLOBAL shuffle_idx_to_instance_idx is incomplete for serial exchange.
        TrackingScanNode probeSerial = new TrackingScanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode buildSerial = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode serialPartitioned = new HashJoinNode(nextPlanNodeId(), probeSerial, buildSerial,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        serialPartitioned.setDistributionMode(DistributionMode.PARTITIONED);
        serialPartitioned.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(serialPartitioned.fragment.useSerialSource(Mockito.any())).thenReturn(true);
        Pair<PlanNode, LocalExchangeType> serialPartOutput = serialPartitioned.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, serialPartOutput.second);
        assertChildLocalExchangeType(serialPartitioned, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        assertChildLocalExchangeType(serialPartitioned, 1, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        TrackingPlanNode probe3 = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode build3 = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode nullAwareJoin = new HashJoinNode(nextPlanNodeId(), probe3, build3,
                JoinOperator.NULL_AWARE_LEFT_ANTI_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        Pair<PlanNode, LocalExchangeType> nullAwareOutput = nullAwareJoin.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, nullAwareOutput.second);
        Assertions.assertSame(probe3, nullAwareJoin.getChild(0));
        Assertions.assertSame(build3, nullAwareJoin.getChild(1));

        SerialTrackingPlanNode serialProbe = new SerialTrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        serialProbe.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(serialProbe.fragment.useSerialSource(Mockito.any())).thenReturn(true);
        TrackingPlanNode nonSerialBuild = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        nonSerialBuild.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(nonSerialBuild.fragment.useSerialSource(Mockito.any())).thenReturn(true);
        HashJoinNode serialProbeBroadcast = new HashJoinNode(nextPlanNodeId(), serialProbe, nonSerialBuild,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        serialProbeBroadcast.setDistributionMode(DistributionMode.BROADCAST);
        // BROADCAST serial check uses fragment.useSerialSource() on the HashJoinNode itself
        serialProbeBroadcast.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(serialProbeBroadcast.fragment.useSerialSource(Mockito.any())).thenReturn(true);
        Pair<PlanNode, LocalExchangeType> serialProbeOutput = serialProbeBroadcast.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.PASSTHROUGH, serialProbeOutput.second);
        assertChildLocalExchangeType(serialProbeBroadcast, 0, LocalExchangeType.PASSTHROUGH);
        Assertions.assertSame(nonSerialBuild, serialProbeBroadcast.getChild(1));

        TrackingPlanNode nonSerialProbe = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        nonSerialProbe.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(nonSerialProbe.fragment.useSerialSource(Mockito.any())).thenReturn(true);
        SerialTrackingPlanNode serialBuild = new SerialTrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        serialBuild.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(serialBuild.fragment.useSerialSource(Mockito.any())).thenReturn(true);
        HashJoinNode serialBuildBroadcast = new HashJoinNode(nextPlanNodeId(), nonSerialProbe, serialBuild,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        serialBuildBroadcast.setDistributionMode(DistributionMode.BROADCAST);
        serialBuildBroadcast.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(serialBuildBroadcast.fragment.useSerialSource(Mockito.any())).thenReturn(true);
        Pair<PlanNode, LocalExchangeType> serialBuildOutput = serialBuildBroadcast.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, serialBuildOutput.second);
        Assertions.assertSame(nonSerialProbe, serialBuildBroadcast.getChild(0));
        assertChildLocalExchangeType(serialBuildBroadcast, 1, LocalExchangeType.PASS_TO_ONE);
    }

    private static List<List<Expr>> mockDistributeExprLists() {
        return Lists.newArrayList(
                Collections.singletonList(Mockito.mock(SlotRef.class)),
                Collections.singletonList(Mockito.mock(SlotRef.class)));
    }

    @Test
    public void testHashJoinBucketUpgradeToLocalHash() {
        List<Expr> eqConjuncts = Collections.singletonList(Mockito.mock(BinaryPredicate.class));

        // 1. Eligible fragment + parent doesn't need bucket → both sides re-distributed
        //    with LOCAL_EXECUTION_HASH_SHUFFLE, output reports LOCAL hash.
        PlanTranslatorContext upgradeCtx = new PlanTranslatorContext();
        upgradeCtx.setCurrentFragmentBucketUpgradeEligible(true);
        TrackingPlanNode probeBucket = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.BUCKET_HASH_SHUFFLE);
        TrackingPlanNode buildNoop = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode upgradedJoin = new HashJoinNode(nextPlanNodeId(), probeBucket, buildNoop,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        upgradedJoin.setChildrenDistributeExprLists(mockDistributeExprLists());
        upgradedJoin.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        Pair<PlanNode, LocalExchangeType> upgradedOutput = upgradedJoin.enforceAndDeriveLocalExchange(
                upgradeCtx, null, LocalExchangeTypeRequire.requireHash());
        // BUCKET claim must NOT satisfy the upgrade's requireSpecific(LOCAL_EXECUTION_HASH):
        // an LE is inserted on both sides.
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, upgradedOutput.second);
        assertChildLocalExchangeType(upgradedJoin, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        assertChildLocalExchangeType(upgradedJoin, 1, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        // 2. Child already providing LOCAL hash satisfies the upgraded require — no extra LE.
        PlanTranslatorContext satisfiedCtx = new PlanTranslatorContext();
        satisfiedCtx.setCurrentFragmentBucketUpgradeEligible(true);
        TrackingPlanNode probeLocal = new TrackingPlanNode(nextPlanNodeId(),
                LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        TrackingPlanNode buildLocal = new TrackingPlanNode(nextPlanNodeId(),
                LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        HashJoinNode satisfiedJoin = new HashJoinNode(nextPlanNodeId(), probeLocal, buildLocal,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        satisfiedJoin.setChildrenDistributeExprLists(mockDistributeExprLists());
        satisfiedJoin.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        Pair<PlanNode, LocalExchangeType> satisfiedUpgrade = satisfiedJoin.enforceAndDeriveLocalExchange(
                satisfiedCtx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, satisfiedUpgrade.second);
        Assertions.assertSame(probeLocal, satisfiedJoin.getChild(0));
        Assertions.assertSame(buildLocal, satisfiedJoin.getChild(1));

        // 3. Parent requires bucket distribution (upper bucket join) → no upgrade even when
        //    the fragment is eligible: children keep BUCKET_HASH_SHUFFLE.
        PlanTranslatorContext parentBucketCtx = new PlanTranslatorContext();
        parentBucketCtx.setCurrentFragmentBucketUpgradeEligible(true);
        TrackingPlanNode probeForBucketParent = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode buildForBucketParent = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode bucketParentJoin = new HashJoinNode(nextPlanNodeId(), probeForBucketParent,
                buildForBucketParent, JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(),
                null, null, false);
        bucketParentJoin.setChildrenDistributeExprLists(mockDistributeExprLists());
        bucketParentJoin.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        Pair<PlanNode, LocalExchangeType> bucketParentOutput = bucketParentJoin.enforceAndDeriveLocalExchange(
                parentBucketCtx, null, LocalExchangeTypeRequire.requireBucketHash());
        Assertions.assertEquals(LocalExchangeType.BUCKET_HASH_SHUFFLE, bucketParentOutput.second);
        assertChildLocalExchangeType(bucketParentJoin, 0, LocalExchangeType.BUCKET_HASH_SHUFFLE);
        assertChildLocalExchangeType(bucketParentJoin, 1, LocalExchangeType.BUCKET_HASH_SHUFFLE);

        // 4. Fragment not eligible (ratio gate failed / not a pooled bucket fragment) →
        //    existing behavior untouched.
        PlanTranslatorContext ineligibleCtx = new PlanTranslatorContext();
        TrackingPlanNode probeIneligible = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode buildIneligible = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode ineligibleJoin = new HashJoinNode(nextPlanNodeId(), probeIneligible, buildIneligible,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        ineligibleJoin.setChildrenDistributeExprLists(mockDistributeExprLists());
        ineligibleJoin.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        Pair<PlanNode, LocalExchangeType> ineligibleOutput = ineligibleJoin.enforceAndDeriveLocalExchange(
                ineligibleCtx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.BUCKET_HASH_SHUFFLE, ineligibleOutput.second);
        assertChildLocalExchangeType(ineligibleJoin, 0, LocalExchangeType.BUCKET_HASH_SHUFFLE);
        assertChildLocalExchangeType(ineligibleJoin, 1, LocalExchangeType.BUCKET_HASH_SHUFFLE);

        // 5. Stacked bucket joins: the whole chain upgrades. The inner join (direct probe
        //    child of the upgraded one) also upgrades its children to LOCAL hash, but
        //    reports NOOP output so the outer join always inserts its own re-align LE
        //    (keys may differ between levels).
        PlanTranslatorContext stackedCtx = new PlanTranslatorContext();
        stackedCtx.setCurrentFragmentBucketUpgradeEligible(true);
        TrackingPlanNode innerProbe = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode innerBuild = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode innerJoin = new HashJoinNode(nextPlanNodeId(), innerProbe, innerBuild,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        innerJoin.setChildrenDistributeExprLists(mockDistributeExprLists());
        innerJoin.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        TrackingPlanNode outerBuild = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode outerJoin = new HashJoinNode(nextPlanNodeId(), innerJoin, outerBuild,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        outerJoin.setChildrenDistributeExprLists(mockDistributeExprLists());
        outerJoin.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        Pair<PlanNode, LocalExchangeType> stackedOutput = outerJoin.enforceAndDeriveLocalExchange(
                stackedCtx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, stackedOutput.second);
        // outer upgraded: probe side wrapped with LOCAL hash LE (re-aligning inner's output)
        assertChildLocalExchangeType(outerJoin, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        assertChildLocalExchangeType(outerJoin, 1, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        // inner upgraded too (whole-chain): its children get LOCAL hash LEs
        assertChildLocalExchangeType(innerJoin, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        assertChildLocalExchangeType(innerJoin, 1, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        // 6. Colocate join takes the same upgrade path.
        PlanTranslatorContext colocateCtx = new PlanTranslatorContext();
        colocateCtx.setCurrentFragmentBucketUpgradeEligible(true);
        TrackingPlanNode colocateProbe = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode colocateBuild = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode colocateJoin = new HashJoinNode(nextPlanNodeId(), colocateProbe, colocateBuild,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        colocateJoin.setChildrenDistributeExprLists(mockDistributeExprLists());
        colocateJoin.setColocate(true, "test");
        Pair<PlanNode, LocalExchangeType> colocateOutput = colocateJoin.enforceAndDeriveLocalExchange(
                colocateCtx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, colocateOutput.second);
        assertChildLocalExchangeType(colocateJoin, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        assertChildLocalExchangeType(colocateJoin, 1, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        // 7. Missing distribute exprs → no upgrade (the LOCAL hash LE would have no keys).
        PlanTranslatorContext noExprCtx = new PlanTranslatorContext();
        noExprCtx.setCurrentFragmentBucketUpgradeEligible(true);
        TrackingPlanNode probeNoExpr = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode buildNoExpr = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashJoinNode noExprJoin = new HashJoinNode(nextPlanNodeId(), probeNoExpr, buildNoExpr,
                JoinOperator.INNER_JOIN, eqConjuncts, Collections.emptyList(), null, null, false);
        noExprJoin.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        Pair<PlanNode, LocalExchangeType> noExprOutput = noExprJoin.enforceAndDeriveLocalExchange(
                noExprCtx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.BUCKET_HASH_SHUFFLE, noExprOutput.second);
        assertChildLocalExchangeType(noExprJoin, 0, LocalExchangeType.BUCKET_HASH_SHUFFLE);
        assertChildLocalExchangeType(noExprJoin, 1, LocalExchangeType.BUCKET_HASH_SHUFFLE);
    }


    @Test
    public void testShouldUpgradeBucketParallelismGate() {
        // ratio <= 1 (including 0 and negatives) always disables — the knob doubles as the
        // off switch: requiring at most 1x parallelism gain means no gain.
        Assertions.assertFalse(AddLocalExchange.shouldUpgradeBucketParallelism(0, 16, 8));
        Assertions.assertFalse(AddLocalExchange.shouldUpgradeBucketParallelism(-1, 16, 8));
        Assertions.assertFalse(AddLocalExchange.shouldUpgradeBucketParallelism(1.0, 16, 8));
        // active threshold: instances must exceed buckets-with-data × ratio
        Assertions.assertTrue(AddLocalExchange.shouldUpgradeBucketParallelism(1.5, 16, 8));
        Assertions.assertFalse(AddLocalExchange.shouldUpgradeBucketParallelism(1.5, 12, 8));
        Assertions.assertFalse(AddLocalExchange.shouldUpgradeBucketParallelism(2.0, 16, 8));
        Assertions.assertTrue(AddLocalExchange.shouldUpgradeBucketParallelism(1.5, 256, 8));
        // no buckets with data → nothing to upgrade
        Assertions.assertFalse(AddLocalExchange.shouldUpgradeBucketParallelism(1.5, 16, 0));
    }

    @Test
    public void testLocalExchangeNodeIsNotSerializedAsSerialOperator() {
        SerialTrackingScanNode serialScan = new SerialTrackingScanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        LocalExchangeNode localExchangeNode = new LocalExchangeNode(nextPlanNodeId(), serialScan,
                LocalExchangeType.PASSTHROUGH);
        localExchangeNode.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(localExchangeNode.fragment.hasSerialScanNode()).thenReturn(true);
        Mockito.when(localExchangeNode.fragment.useSerialSource(Mockito.any())).thenReturn(true);

        TPlanNode thriftNode = new TPlanNode();
        localExchangeNode.toThrift(thriftNode);

        Assertions.assertFalse(thriftNode.isIsSerialOperator(),
                "local exchange source pipeline should not be marked serial in thrift");
    }

    @Test
    public void testLayer1SkipUsesIsSerialOperatorOnBeNotIsSerialNode() {
        // Guard against regression of the isSerialNode -> isSerialOperatorOnBe fix
        // (PR #63366 review feedback).  When a node's isSerialNode()=true but its
        // fragment is NOT in serial-source mode (fragment.useSerialSource(ctx)=false),
        // BE's Thrift `is_serial_operator` flag is false, so BE's
        // Pipeline::need_to_local_exchange does NOT skip local exchange.
        //
        // The FE framework must mirror that — both the serial-ancestor propagation
        // (enforceRequire step 1) and the Layer 1 skip (enforceRequire step 4b)
        // must consult isSerialOperatorOnBe(ctx), not the raw isSerialNode().
        // Otherwise we over-skip required LocalExchanges in fragments where
        // ignore_storage_data_distribution=false / NAAJ / query-cache disables
        // serial-source mode at the fragment level.
        //
        // Setup: a node with isSerialNode()=true but fragment.useSerialSource(ctx)=false.
        // It declares requireHash on its child whose output is NOOP.  If Layer 1 used
        // the raw isSerialNode(), the framework would skip LE.  With the fix it must
        // insert a LocalExchange(LOCAL_EXECUTION_HASH_SHUFFLE).
        PlanTranslatorContext ctx = new PlanTranslatorContext();
        TrackingPlanNode childNoop = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        SerialNodeInNonSerialFragment parent = new SerialNodeInNonSerialFragment(
                nextPlanNodeId(), childNoop);
        parent.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(parent.fragment.useSerialSource(Mockito.any())).thenReturn(false);

        Pair<PlanNode, LocalExchangeType> output = parent.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.noRequire());

        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second);
        Assertions.assertInstanceOf(LocalExchangeNode.class, parent.getChild(0),
                "Layer 1 must NOT skip LE when fragment.useSerialSource=false, "
                        + "even if isSerialNode()=true — BE treats the node as non-serial.");
    }

    @Test
    public void testPassToOneBoundaryKeepsParallelSubtreeLocalExchange() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();
        TrackingPlanNode leaf = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        HashRequiringPlanNode parallelSubtree = new HashRequiringPlanNode(nextPlanNodeId(), leaf);
        SerialPipelineBoundaryNode serialParent = new SerialPipelineBoundaryNode(
                nextPlanNodeId(), parallelSubtree);
        serialParent.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(serialParent.fragment.useSerialSource(Mockito.any())).thenReturn(true);

        Pair<PlanNode, LocalExchangeType> output = serialParent.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.noRequire());

        Assertions.assertEquals(LocalExchangeType.PASS_TO_ONE, output.second);
        assertChildLocalExchangeType(serialParent, 0, LocalExchangeType.PASS_TO_ONE);
        Assertions.assertSame(parallelSubtree, serialParent.getChild(0).getChild(0));
        assertChildLocalExchangeType(parallelSubtree, 0,
                LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testNestedLoopJoinNodeBranches() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();
        List<TupleId> tupleIds = Lists.newArrayList(new TupleId(NEXT_ID.getAndIncrement()));

        TrackingPlanNode probe = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode build = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        NestedLoopJoinNode defaultJoin = new NestedLoopJoinNode(nextPlanNodeId(), probe, build, tupleIds,
                JoinOperator.INNER_JOIN, false);
        defaultJoin.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(defaultJoin.fragment.useSerialSource(Mockito.any())).thenReturn(false);
        Pair<PlanNode, LocalExchangeType> defaultOutput = defaultJoin.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.ADAPTIVE_PASSTHROUGH, defaultOutput.second);
        assertChildLocalExchangeType(defaultJoin, 0, LocalExchangeType.ADAPTIVE_PASSTHROUGH);
        Assertions.assertSame(build, defaultJoin.getChild(1));

        TrackingScanNode probeScan = new TrackingScanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode buildNoop = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        NestedLoopJoinNode serialSourceJoin = new NestedLoopJoinNode(nextPlanNodeId(), probeScan, buildNoop,
                Lists.newArrayList(new TupleId(NEXT_ID.getAndIncrement())), JoinOperator.INNER_JOIN, false);
        serialSourceJoin.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(serialSourceJoin.fragment.useSerialSource(Mockito.any())).thenReturn(true);
        Pair<PlanNode, LocalExchangeType> serialOutput = serialSourceJoin.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeType.ADAPTIVE_PASSTHROUGH, serialOutput.second);
        assertChildLocalExchangeType(serialSourceJoin, 0, LocalExchangeType.ADAPTIVE_PASSTHROUGH);
        assertChildLocalExchangeType(serialSourceJoin, 1, LocalExchangeType.BROADCAST);

        // RIGHT_OUTER/FULL_OUTER: probe side must use NOOP (serial processing for unmatched rows).
        // BE: NestedLoopJoinProbeOperatorX returns NOOP for these join types.
        TrackingPlanNode probeRight = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode buildRight = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        NestedLoopJoinNode rightOuterJoin = new NestedLoopJoinNode(nextPlanNodeId(), probeRight, buildRight,
                Lists.newArrayList(new TupleId(NEXT_ID.getAndIncrement())),
                JoinOperator.RIGHT_OUTER_JOIN, false);
        rightOuterJoin.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(rightOuterJoin.fragment.useSerialSource(Mockito.any())).thenReturn(false);
        Pair<PlanNode, LocalExchangeType> rightOuterOutput = rightOuterJoin.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, rightOuterOutput.second);
        Assertions.assertSame(probeRight, rightOuterJoin.getChild(0));

        TrackingPlanNode probe2 = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode build2 = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        NestedLoopJoinNode nullAwareJoin = new NestedLoopJoinNode(nextPlanNodeId(), probe2, build2,
                Lists.newArrayList(new TupleId(NEXT_ID.getAndIncrement())),
                JoinOperator.NULL_AWARE_LEFT_ANTI_JOIN, false);
        nullAwareJoin.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(nullAwareJoin.fragment.useSerialSource(Mockito.any())).thenReturn(false);
        Pair<PlanNode, LocalExchangeType> nullAwareOutput = nullAwareJoin.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, nullAwareOutput.second);
    }

    @Test
    public void testSetOperationAndAssertNumRowsNode() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();

        UnionNode unionNode = new UnionNode(nextPlanNodeId(), new TupleId(NEXT_ID.getAndIncrement()));
        TrackingPlanNode unionChild = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        unionNode.addChild(unionChild);
        // UnionNode propagates parent hash require to children only when a downstream operator
        // requires shuffle for correctness. Simulate that via the context flag.
        ctx.setHasShuffleForCorrectnessAncestor(unionNode, true);
        Pair<PlanNode, LocalExchangeType> unionOutput = unionNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        // The single branch really is re-partitioned by LOCAL_EXECUTION_HASH_SHUFFLE (it claimed
        // NOOP, so enforceRequire inserted the exchange), so advertising that type is truthful.
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, unionOutput.second);
        Assertions.assertEquals(LocalExchangeNode.RequireHash.class, unionChild.lastRequire.getClass());

        // A branch that already is on a hash placement is reported as-is instead of being
        // relabelled: the union claimed LOCAL_EXECUTION_HASH_SHUFFLE unconditionally before, which
        // was a claim about data that never moved.
        UnionNode passthroughUnion = new UnionNode(nextPlanNodeId(), new TupleId(NEXT_ID.getAndIncrement()));
        TrackingPlanNode globalHashChild = new TrackingPlanNode(nextPlanNodeId(),
                LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE);
        passthroughUnion.addChild(globalHashChild);
        ctx.setHasShuffleForCorrectnessAncestor(passthroughUnion, true);
        Pair<PlanNode, LocalExchangeType> passthroughOutput = passthroughUnion
                .enforceAndDeriveLocalExchange(ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE, passthroughOutput.second);
        Assertions.assertSame(globalHashChild, passthroughUnion.getChild(0));

        // Bucket-shuffle UnionNode under a shuffle-for-correctness consumer: the branches are
        // aligned by the basic child's storage bucket function, so the union must require
        // BUCKET_HASH_SHUFFLE from every branch instead of the generic hash. With the generic
        // require the branch arriving through a bucket-shuffle exchange satisfies it and keeps
        // its bucket placement while a serial (NOOP-claim) branch is re-partitioned by execution
        // hash, splitting one key across two pipeline tasks (duplicate row_number()=1).
        UnionNode bucketUnion = new UnionNode(nextPlanNodeId(), new TupleId(NEXT_ID.getAndIncrement()));
        bucketUnion.setColocate(false);
        bucketUnion.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        TrackingPlanNode bucketUnionLeft = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode bucketUnionRight = new TrackingPlanNode(nextPlanNodeId(),
                LocalExchangeType.BUCKET_HASH_SHUFFLE);
        bucketUnion.addChild(bucketUnionLeft);
        bucketUnion.addChild(bucketUnionRight);
        ctx.setHasShuffleForCorrectnessAncestor(bucketUnion, true);
        Pair<PlanNode, LocalExchangeType> bucketUnionOutput = bucketUnion.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.BUCKET_HASH_SHUFFLE, bucketUnionOutput.second);
        // the serial branch is re-aligned by bucket hash ...
        assertChildLocalExchangeType(bucketUnion, 0, LocalExchangeType.BUCKET_HASH_SHUFFLE);
        // ... and the branch that already is bucket-distributed keeps its placement untouched
        Assertions.assertSame(bucketUnionRight, bucketUnion.getChild(1));

        // Without a downstream shuffle-for-correctness consumer a bucket-shuffle union still
        // requires nothing: UNION ALL only concatenates, so no branch has to move.
        UnionNode bucketUnionNoConsumer = new UnionNode(nextPlanNodeId(),
                new TupleId(NEXT_ID.getAndIncrement()));
        bucketUnionNoConsumer.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        TrackingPlanNode noConsumerChild = new TrackingPlanNode(nextPlanNodeId(),
                LocalExchangeType.BUCKET_HASH_SHUFFLE);
        bucketUnionNoConsumer.addChild(noConsumerChild);
        Pair<PlanNode, LocalExchangeType> noConsumerOutput = bucketUnionNoConsumer.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, noConsumerOutput.second);
        Assertions.assertSame(noConsumerChild, bucketUnionNoConsumer.getChild(0));

        IntersectNode intersectNode = new IntersectNode(nextPlanNodeId(), new TupleId(NEXT_ID.getAndIncrement()));
        intersectNode.setColocate(false);
        TrackingScanNode left = new TrackingScanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode right = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        intersectNode.addChild(left);
        intersectNode.addChild(right);
        Pair<PlanNode, LocalExchangeType> intersectOutput = intersectNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        // PARTITIONED intersect requires GLOBAL hash
        Assertions.assertEquals(LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE, intersectOutput.second);
        assertChildLocalExchangeType(intersectNode, 0, LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE);
        assertChildLocalExchangeType(intersectNode, 1, LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE);

        // Colocated ExceptNode with OlapScan children: OlapScan already provides BUCKET_HASH_SHUFFLE,
        // so requireBucketHash() is satisfied and no LocalExchangeNode is inserted.
        ExceptNode exceptNode = new ExceptNode(nextPlanNodeId(), new TupleId(NEXT_ID.getAndIncrement()));
        exceptNode.setColocate(true);
        FakeOlapScanNode exceptLeft = new FakeOlapScanNode(nextPlanNodeId());
        FakeOlapScanNode exceptRight = new FakeOlapScanNode(nextPlanNodeId());
        exceptNode.addChild(exceptLeft);
        exceptNode.addChild(exceptRight);
        Pair<PlanNode, LocalExchangeType> exceptOutput = exceptNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.BUCKET_HASH_SHUFFLE, exceptOutput.second);
        // OlapScan already satisfies requireBucketHash(), so children are passed through unchanged.
        Assertions.assertSame(exceptLeft, exceptNode.getChild(0));
        Assertions.assertSame(exceptRight, exceptNode.getChild(1));

        // Bucket-shuffle IntersectNode (not colocated): exercises the `|| isBucketShuffle()` leg.
        // Every child is distributed by the basic child's storage bucket function (via bucket-shuffle
        // exchanges), so the output is BUCKET_HASH_SHUFFLE and each serial (NOOP) child is re-aligned
        // with a BUCKET_HASH_SHUFFLE local exchange. Without the isBucketShuffle() branch this would
        // fall into the partitioned (GLOBAL hash) leg and re-partition one side by a different hash
        // function, breaking alignment. setColocate(false) keeps isColocated() false (SetOperationNode
        // returns false immediately when isColocate() is false), so the branch is reached through
        // isBucketShuffle() alone.
        IntersectNode bucketIntersect = new IntersectNode(nextPlanNodeId(),
                new TupleId(NEXT_ID.getAndIncrement()));
        bucketIntersect.setColocate(false);
        bucketIntersect.setDistributionMode(DistributionMode.BUCKET_SHUFFLE);
        TrackingPlanNode bucketLeft = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        TrackingPlanNode bucketRight = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        bucketIntersect.addChild(bucketLeft);
        bucketIntersect.addChild(bucketRight);
        Pair<PlanNode, LocalExchangeType> bucketIntersectOutput = bucketIntersect.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.BUCKET_HASH_SHUFFLE, bucketIntersectOutput.second);
        assertChildLocalExchangeType(bucketIntersect, 0, LocalExchangeType.BUCKET_HASH_SHUFFLE);
        assertChildLocalExchangeType(bucketIntersect, 1, LocalExchangeType.BUCKET_HASH_SHUFFLE);

        TrackingPlanNode assertChild = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        AssertNumRowsElement assertElement = Mockito.mock(AssertNumRowsElement.class);
        Mockito.when(assertElement.getDesiredNumOfRows()).thenReturn(1L);
        Mockito.when(assertElement.getSubqueryString()).thenReturn("subquery");
        Mockito.when(assertElement.getAssertion()).thenReturn(AssertNumRowsElement.Assertion.EQ);
        AssertNumRowsNode assertNode = new AssertNumRowsNode(nextPlanNodeId(), assertChild,
                assertElement, new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement())));
        // AssertNumRowsNode.isSerialNode()=true.  Without a fragment context,
        // isSerialOperatorOnBe()=false so the framework falls through Layer 1 and inserts
        // a LocalExchange(PASSTHROUGH) — same fragment-less rationale as the
        // MaterializationNode test above.  In production with fragment.useSerialSource=true
        // the LE would be skipped.
        Pair<PlanNode, LocalExchangeType> assertOutput = assertNode.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.PASSTHROUGH, assertOutput.second);
        Assertions.assertInstanceOf(LocalExchangeNode.class, assertNode.getChild(0));
    }

    @Test
    public void testSortNodeBranches() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();
        SortInfo sortInfo = mockSortInfo();

        TrackingPlanNode mergeChild = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        SortNode mergeSort = new SortNode(nextPlanNodeId(), mergeChild, sortInfo, false);
        mergeSort.setMergeByExchange();
        Pair<PlanNode, LocalExchangeType> mergeOutput = mergeSort.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeType.PASSTHROUGH, mergeOutput.second);
        assertChildLocalExchangeType(mergeSort, 0, LocalExchangeType.PASSTHROUGH);

        // Non-merge, non-analytic SortNode: isSerialNode()=true → enforceChild skips exchange.
        // Output is still PASSTHROUGH (hardcoded for useSerialSource + ScanNode child).
        SerialTrackingScanNode serialScan = new SerialTrackingScanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        SortNode scanSort = new SortNode(nextPlanNodeId(), serialScan, sortInfo, false);
        PlanFragment serialSortFragment = Mockito.mock(PlanFragment.class);
        Mockito.when(serialSortFragment.useSerialSource(Mockito.any())).thenReturn(true);
        scanSort.setFragment(serialSortFragment);
        serialScan.setFragment(serialSortFragment);
        Pair<PlanNode, LocalExchangeType> scanOutput = scanSort.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.noRequire());
        // Non-merge, non-analytic SortNode: isSerialNode()=true, requireChild=noRequire,
        // outputType=NOOP. enforceRequire shouldSkipLE skips because Sort itself is serial.
        Assertions.assertEquals(LocalExchangeType.NOOP, scanOutput.second);
        // SortNode is serial → enforceRequire skips exchange → child unchanged.
        Assertions.assertSame(serialScan, scanSort.getChild(0));

        // Analytic sort (mergeByexchange=false): sort before analytic with partition + orderBy.
        // AnalyticEvalNode returns NOOP (non-serial, has partition+order), SortNode enforceChild
        // inserts LOCAL_EXECUTION_HASH_SHUFFLE (RequireHash → resolveExchangeType → LOCAL).
        AnalyticEvalNode analyticChild = new AnalyticEvalNode(nextPlanNodeId(),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP),
                Collections.emptyList(), Collections.singletonList(Mockito.mock(Expr.class)),
                Collections.singletonList(new OrderByElement(Mockito.mock(Expr.class), true, true)),
                null, new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement())));
        analyticChild.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(analyticChild.fragment.useSerialSource(Mockito.any())).thenReturn(false);
        SortNode analyticSort = new SortNode(nextPlanNodeId(), analyticChild, sortInfo, false);
        analyticSort.setIsAnalyticSort(true);  // Must set for isSerialNode() to return false
        Pair<PlanNode, LocalExchangeType> analyticOutput = analyticSort.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, analyticOutput.second);
        assertChildLocalExchangeType(analyticSort, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        // Outer merge-sort above analytic (mergeByexchange=true): BE SortSink._merge_by_exchange=true → PASSTHROUGH.
        // Should NOT insert GLOBAL_HASH even though child is AnalyticEvalNode.
        AnalyticEvalNode analyticChild2 = new AnalyticEvalNode(nextPlanNodeId(),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP),
                Collections.emptyList(), Collections.emptyList(), Collections.emptyList(),
                null, new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement())));
        analyticChild2.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(analyticChild2.fragment.useSerialSource(Mockito.any())).thenReturn(false);
        SortNode mergeAnalyticSort = new SortNode(nextPlanNodeId(), analyticChild2, sortInfo, false);
        mergeAnalyticSort.setMergeByExchange();
        Pair<PlanNode, LocalExchangeType> mergeAnalyticOutput = mergeAnalyticSort.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.PASSTHROUGH, mergeAnalyticOutput.second);
    }

    @Test
    public void testAnalyticEvalNodeBranches() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();

        TrackingPlanNode noPartitionChild = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        AnalyticEvalNode noPartition = new AnalyticEvalNode(nextPlanNodeId(), noPartitionChild,
                Collections.emptyList(), Collections.emptyList(), Collections.emptyList(),
                null, new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement())));
        // No partition → isSerialNode()=true → returns NOOP (serial nodes let framework handle).
        Pair<PlanNode, LocalExchangeType> noPartitionOutput = noPartition.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, noPartitionOutput.second);
        Assertions.assertSame(noPartitionChild, noPartition.getChild(0));

        // A serial analytic consumer over a parallel subtree needs the generic
        // parallel-to-serial boundary inserted by PlanNode.enforceRequire. The analytic
        // special case may remove a redundant exchange directly above a serial Exchange,
        // but must retain this PASS_TO_ONE gather.
        TrackingPlanNode parallelChild = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        AnalyticEvalNode serialOverParallel = new AnalyticEvalNode(nextPlanNodeId(), parallelChild,
                Collections.emptyList(), Collections.emptyList(), Collections.emptyList(),
                null, new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement())));
        PlanFragment serialAnalyticFragment = Mockito.mock(PlanFragment.class);
        Mockito.when(serialAnalyticFragment.useSerialSource(Mockito.any())).thenReturn(true);
        serialOverParallel.setFragment(serialAnalyticFragment);
        parallelChild.setFragment(serialAnalyticFragment);
        Pair<PlanNode, LocalExchangeType> serialOverParallelOutput
                = serialOverParallel.enforceAndDeriveLocalExchange(
                        ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeType.NOOP, serialOverParallelOutput.second);
        assertChildLocalExchangeType(serialOverParallel, 0, LocalExchangeType.PASS_TO_ONE);

        // Analytic with partition but no orderBy, non-colocated → noRequire/NOOP.
        // (Non-colocated analytic relies on parent SortNode to handle distribution.)
        TrackingScanNode hashChild = new TrackingScanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        AnalyticEvalNode hashAnalytic = new AnalyticEvalNode(nextPlanNodeId(), hashChild,
                Collections.emptyList(), Collections.singletonList(Mockito.mock(Expr.class)),
                Collections.emptyList(), null, new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement())));
        Pair<PlanNode, LocalExchangeType> hashOutput = hashAnalytic.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, hashOutput.second);
        // No exchange inserted — child remains unchanged.
        Assertions.assertSame(hashChild, hashAnalytic.getChild(0));

        SerialTrackingScanNode serialScan = new SerialTrackingScanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        AnalyticEvalNode orderedAnalytic = new AnalyticEvalNode(nextPlanNodeId(), serialScan,
                Collections.emptyList(), Collections.singletonList(Mockito.mock(Expr.class)),
                Collections.singletonList(new OrderByElement(Mockito.mock(Expr.class), true, true)),
                null, new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement())));
        PlanFragment orderedAnalyticFragment = Mockito.mock(PlanFragment.class);
        Mockito.when(orderedAnalyticFragment.useSerialSource(Mockito.any())).thenReturn(true);
        orderedAnalytic.setFragment(orderedAnalyticFragment);
        serialScan.setFragment(orderedAnalyticFragment);
        Pair<PlanNode, LocalExchangeType> orderedOutput = orderedAnalytic.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeType.PASSTHROUGH, orderedOutput.second);
        assertChildLocalExchangeType(orderedAnalytic, 0, LocalExchangeType.PASSTHROUGH);
    }

    @Test
    public void testExchangeNodeBranches() {
        PlanTranslatorContext ctx = new PlanTranslatorContext();

        ExchangeNode hashExchange = new ExchangeNode(nextPlanNodeId(),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP));
        hashExchange.setPartitionType(TPartitionType.HASH_PARTITIONED);
        Pair<PlanNode, LocalExchangeType> hashOutput = hashExchange.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeType.GLOBAL_EXECUTION_HASH_SHUFFLE, hashOutput.second);

        ExchangeNode bucketExchange = new ExchangeNode(nextPlanNodeId(),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP));
        bucketExchange.setPartitionType(TPartitionType.BUCKET_SHFFULE_HASH_PARTITIONED);
        Pair<PlanNode, LocalExchangeType> bucketOutput = bucketExchange.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeType.BUCKET_HASH_SHUFFLE, bucketOutput.second);

        ExchangeNode noopExchange = new ExchangeNode(nextPlanNodeId(),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP));
        noopExchange.setPartitionType(TPartitionType.UNPARTITIONED);
        Pair<PlanNode, LocalExchangeType> noopOutput = noopExchange.enforceAndDeriveLocalExchange(
                ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeType.NOOP, noopOutput.second);
    }

    @Test
    public void testAggregationNodeDistinctFinalizeRequiresHash() {
        // count(distinct k) without group-by: the finalize merge agg emits per-instance
        // scalar values that the parent sums (sum0(multi_distinct_count(...)) above), so
        // the input must be hash-partitioned by the distinct key. Pre-fix this agg got
        // NoRequire and a PASSTHROUGH local exchange below scattered same-key rows across
        // instances → the parent double-counted (result = correct × task count).
        for (String fn : new String[] {"multi_distinct_count", "multi_distinct_sum",
                "multi_distinct_group_concat"}) {
            AggContext agg = buildAggContext(Collections.singletonList(multiDistinctFunction(fn)), /* groupByExprs */ true,
                    /* merge */ true, /* needsFinalize */ true, LocalExchangeType.NOOP, KEYED_DISTRIBUTE_EXPRS);
            Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                    agg.ctx, null, LocalExchangeTypeRequire.noRequire());
            Assertions.assertEquals(LocalExchangeNode.RequireHash.class, agg.child.lastRequire.getClass(),
                    fn + " finalize agg must require hash input");
            Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second);
            assertChildLocalExchangeType(agg.node, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        }
    }

    @Test
    public void testAggregationNodeDistinctFinalizeWithParentHashRequirement() {
        // A parent that already requires hash must not change the agg's own hash demand.
        AggContext agg = buildAggContext(Collections.singletonList(multiDistinctFunction("multi_distinct_count")), /* groupByExprs */ true,
                /* merge */ true, /* needsFinalize */ true, LocalExchangeType.NOOP, KEYED_DISTRIBUTE_EXPRS);
        Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                agg.ctx, null, LocalExchangeTypeRequire.requireHash());
        Assertions.assertEquals(LocalExchangeNode.RequireHash.class, agg.child.lastRequire.getClass());
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second);
        assertChildLocalExchangeType(agg.node, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testAggregationNodeDirectMultiDistinctNoKeyStaysNoRequire() {
        // A directly called scalar multi_distinct_count(col) has isDistinct=false and
        // no child distribute exprs (SplitAggWithoutDistinct builds a LOCAL aggregate
        // without partition exprs). It must NOT be given a HASH requirement — a
        // zero-key HASH exchange would collapse the whole input onto one task per BE.
        AggContext agg = buildAggContext(Collections.singletonList(multiDistinctFunction("multi_distinct_count")),
                /* groupByExprs */ true, /* merge */ true, /* needsFinalize */ true,
                LocalExchangeType.NOOP, null);
        Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                agg.ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeNode.NoRequire.class, agg.child.lastRequire.getClass(),
                "direct multi_distinct with no effective key must stay NoRequire");
        Assertions.assertEquals(LocalExchangeType.NOOP, output.second);
        Assertions.assertSame(agg.child, agg.node.getChild(0));
    }

    @Test
    public void testAggregationNodeNoPartitionNonFinalizeBaseClassRequire() {
        // COUNT(*)-style non-finalize (LOCAL) agg: no partition requirement, so
        // the non-finalize arm of the first branch falls back to base class
        // behavior (NOOP for a non-serial child). The agg exprs are non-empty
        // (a plain count function) so the AggSink branch is exercised rather
        // than DistinctStreamingAgg.
        AggContext agg = buildAggContext(
                Collections.singletonList(plainAggregateFunction("count")), /* groupByExprs */ true,
                /* merge */ false, /* needsFinalize */ false, LocalExchangeType.NOOP, null);
        Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                agg.ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeNode.NoRequire.class, agg.child.lastRequire.getClass());
        Assertions.assertEquals(LocalExchangeType.NOOP, output.second);
        Assertions.assertSame(agg.child, agg.node.getChild(0));
    }

    @Test
    public void testAggregationNodeNoPartitionFinalizeStaysNoRequire() {
        // COUNT(*)-style agg (no group keys, no DISTINCT aggregates) genuinely has no
        // partition requirement: the input distribution is irrelevant.
        AggContext agg = buildAggContext(Collections.singletonList(plainAggregateFunction("count")), /* groupByExprs */ true,
                /* merge */ true, /* needsFinalize */ true, LocalExchangeType.NOOP, null);
        Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                agg.ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeNode.NoRequire.class, agg.child.lastRequire.getClass());
        Assertions.assertEquals(LocalExchangeType.NOOP, output.second);
        Assertions.assertSame(agg.child, agg.node.getChild(0));
    }

    @Test
    public void testAggregationNodeDistinctLocalPhaseDefaultLeRequiresHash() {
        // LOCAL (FIRST/SECOND, non-merge, non-finalize) phase of a distinct agg with the
        // default enable_local_exchange_before_agg=true: BE requires HASH here
        // (partition_exprs non-empty), so the FE must mirror that.
        AggContext agg = buildAggContext(Collections.singletonList(multiDistinctFunction("multi_distinct_count")), /* groupByExprs */ true,
                /* merge */ false, /* needsFinalize */ false, LocalExchangeType.NOOP, KEYED_DISTRIBUTE_EXPRS);
        Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                agg.ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeNode.RequireHash.class, agg.child.lastRequire.getClass(),
                "LOCAL distinct phase with default LE requires hash");
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second);
        assertChildLocalExchangeType(agg.node, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testAggregationNodeDistinctLocalPhaseWithLeDisabledStaysNoRequire() {
        // LOCAL distinct phase + enable_local_exchange_before_agg=false → base class
        // behavior (NOOP for a non-serial child that keeps the key distribution): user
        // explicitly opted out of pre-agg LE.
        AggContext agg = buildAggContext(Collections.singletonList(multiDistinctFunction("multi_distinct_count")), /* groupByExprs */ true,
                /* merge */ false, /* needsFinalize */ false, LocalExchangeType.NOOP, KEYED_DISTRIBUTE_EXPRS);
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.enableLocalExchangeBeforeAgg = false;
        Mockito.when(agg.connectContext.getSessionVariable()).thenReturn(sessionVariable);
        Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                agg.ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeNode.NoRequire.class, agg.child.lastRequire.getClass(),
                "LOCAL distinct phase with LE disabled keeps no alignment requirement");
        Assertions.assertEquals(LocalExchangeType.NOOP, output.second);
        Assertions.assertSame(agg.child, agg.node.getChild(0));
    }

    @Test
    public void testAggregationNodeDistinctFirstMergeRequiresHash() {
        // FIRST_MERGE (correctness-required) keeps the hash demand even when the
        // user opts out of pre-agg local exchanges (enable_local_exchange_before_agg
        // = false): removing the !isMerge() exemption must not weaken it.
        AggContext agg = buildAggContext(Collections.singletonList(multiDistinctFunction("multi_distinct_count")), /* groupByExprs */ true,
                /* merge */ true, /* needsFinalize */ false, LocalExchangeType.NOOP, KEYED_DISTRIBUTE_EXPRS);
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.enableLocalExchangeBeforeAgg = false;
        Mockito.when(agg.connectContext.getSessionVariable()).thenReturn(sessionVariable);
        Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                agg.ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeNode.RequireHash.class, agg.child.lastRequire.getClass(),
                "FIRST_MERGE must keep the hash demand with enable_local_exchange_before_agg=false");
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second);
        assertChildLocalExchangeType(agg.node, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testAggregationNodeGroupByFinalizeRequiresHash() {
        // GROUP BY finalize agg requires hash input; when the parent has no hash
        // requirement the semantic partition exprs (group keys) drive the decision.
        AggContext agg = buildAggContext(Collections.singletonList(plainAggregateFunction("count")), /* groupByExprs */ false,
                /* merge */ true, /* needsFinalize */ true, LocalExchangeType.NOOP, null);
        Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                agg.ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeNode.RequireHash.class, agg.child.lastRequire.getClass());
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second);
        assertChildLocalExchangeType(agg.node, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testAggregationNodeGroupByLocalPhaseWithLeDisabledStaysNoRequire() {
        // GROUP BY local phase + enable_local_exchange_before_agg=false → base class
        // behavior (NOOP for a non-serial child that keeps the key distribution): user
        // explicitly opted out of pre-agg LE.
        // aggExprs is non-empty so the AggSink branch is exercised (an empty aggExprs
        // would route through DistinctStreamingAgg with its own hash logic).
        AggContext agg = buildAggContext(Collections.singletonList(multiDistinctFunction("multi_distinct_count")), /* groupByExprs */ false,
                /* merge */ false, /* needsFinalize */ false, LocalExchangeType.NOOP, KEYED_DISTRIBUTE_EXPRS);
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.enableLocalExchangeBeforeAgg = false;
        Mockito.when(agg.connectContext.getSessionVariable()).thenReturn(sessionVariable);
        Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                agg.ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeNode.NoRequire.class, agg.child.lastRequire.getClass());
        Assertions.assertEquals(LocalExchangeType.NOOP, output.second);
        Assertions.assertSame(agg.child, agg.node.getChild(0));
    }

    @Test
    public void testAggregationNodeRequiresShuffleForCorrectness() {
        // Mirrors BE is_shuffled_operator(): finalize agg with partition exprs
        // (group keys or DISTINCT aggregates) needs hash-distributed input.
        AggContext distinctAgg = buildAggContext(Collections.singletonList(multiDistinctFunction("multi_distinct_count")),
                /* groupByExprs */ true, /* merge */ true, /* needsFinalize */ true,
                LocalExchangeType.NOOP, KEYED_DISTRIBUTE_EXPRS);
        Assertions.assertTrue(distinctAgg.node.requiresShuffleForCorrectness(),
                "distinct finalize agg must require shuffle for correctness");

        AggContext noPartitionAgg = buildAggContext(Collections.singletonList(plainAggregateFunction("count")), /* groupByExprs */ true,
                /* merge */ true, /* needsFinalize */ true, LocalExchangeType.NOOP, null);
        Assertions.assertFalse(noPartitionAgg.node.requiresShuffleForCorrectness(),
                "COUNT(*) finalize agg has no partition requirement");

        AggContext groupByAgg = buildAggContext(Collections.singletonList(plainAggregateFunction("count")), /* groupByExprs */ false,
                /* merge */ true, /* needsFinalize */ true, LocalExchangeType.NOOP, null);
        Assertions.assertTrue(groupByAgg.node.requiresShuffleForCorrectness(),
                "GROUP BY finalize agg must require shuffle for correctness");

        AggContext localAgg = buildAggContext(Collections.singletonList(multiDistinctFunction("multi_distinct_count")),
                /* groupByExprs */ true, /* merge */ false, /* needsFinalize */ false,
                LocalExchangeType.NOOP, KEYED_DISTRIBUTE_EXPRS);
        Assertions.assertFalse(localAgg.node.requiresShuffleForCorrectness(),
                "non-finalize agg does not require shuffle for correctness");
    }

    @Test
    public void testAggregationNodeInheritedShuffleUsesChildDistributeExprs() {
        // An intermediate agg that inherits a shuffle-for-correctness ancestor (e.g.
        // DISTINCT_GLOBAL/FIRST_MERGE chain above a Union) keeps the child distribute
        // exprs as its hash key even though the agg itself has no DISTINCT functions.
        // The grouping key is deliberately different from the child distribution key:
        // dropping the inherited state or selecting the grouping key must fail this test.
        Expr groupingExpr = Mockito.mock(Expr.class, "groupingExpr");
        Expr childDistributeExpr = Mockito.mock(Expr.class, "childDistributeExpr");
        List<Expr> childDistributeExprs = Collections.singletonList(childDistributeExpr);
        AggContext agg = buildAggContext(
                Collections.singletonList(plainAggregateFunction("count")),
                Collections.singletonList(groupingExpr), /* merge */ true,
                /* needsFinalize */ false, LocalExchangeType.NOOP, childDistributeExprs);
        Mockito.when(agg.ctx.hasShuffleForCorrectnessAncestor(agg.node)).thenReturn(true);
        Pair<PlanNode, LocalExchangeType> output = agg.node.enforceAndDeriveLocalExchange(
                agg.ctx, null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeNode.RequireHash.class, agg.child.lastRequire.getClass(),
                "inherited shuffle ancestor must keep the hash demand");
        Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second);
        assertChildLocalExchangeType(agg.node, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        LocalExchangeNode exchangeNode = (LocalExchangeNode) agg.node.getChild(0);
        Assertions.assertEquals(childDistributeExprs, exchangeNode.getDistributeExprLists(),
                "inherited intermediate agg must hash by the child's distribution key");
        Assertions.assertNotEquals(Collections.singletonList(groupingExpr), exchangeNode.getDistributeExprLists(),
                "the grouping key must not replace the inherited child distribution key");
    }

    /** Build the file scan -> local SUM fragment after the group slots have been renumbered. */
    private static class FilePartialAggregatePlan {
        final SessionVariable session = new SessionVariable();
        final AtomicInteger inputEstimates = new AtomicInteger();
        final PlanTranslatorContext ctx = Mockito.spy(new PlanTranslatorContext());
        final AggregateInfo info = Mockito.mock(AggregateInfo.class);
        final FunctionCallExpr sum = plainAggregateFunction("sum");
        final TupleDescriptor input = new TupleDescriptor(new TupleId(19));
        final TupleDescriptor output = new TupleDescriptor(new TupleId(71));
        final SlotRef inputKey = addStringSlot(input, 93);
        final SlotRef inputStatus = addStringSlot(input, 101);
        final SlotRef outputKey = addStringSlot(output, 14);
        final SlotRef outputStatus = addStringSlot(output, 32);
        final AggregationNode agg;
        final FileQueryScanNode scan;
        final DataStreamSink sink = new DataStreamSink(nextPlanNodeId());
        final PlanFragment fragment;

        FilePartialAggregatePlan() {
            session.setEnableLocalShufflePlanner(true);
            session.setEnableLocalShuffle(true);
            ConnectContext connect = Mockito.mock(ConnectContext.class);
            ProtocolAdapter protocol = Mockito.mock(ProtocolAdapter.class);
            Mockito.when(connect.getProtocolAdapter()).thenReturn(protocol);
            Mockito.when(protocol.canRetryQuery(connect)).thenReturn(true);
            Mockito.when(connect.getSessionVariable()).thenReturn(session);
            Mockito.doReturn(connect).when(ctx).getConnectContext();
            Env env = Mockito.mock(Env.class);
            Mockito.when(connect.getEnv()).thenReturn(env);
            Mockito.when(env.isMaster()).thenReturn(true);
            ctx.setBlockAggregationEligible(true);

            scan = Mockito.mock(FileQueryScanNode.class, Mockito.withSettings()
                    .useConstructor(nextPlanNodeId(), input, "FILE_SCAN", ScanContext.EMPTY, false, session)
                    .defaultAnswer(Mockito.CALLS_REAL_METHODS));
            PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
            Mockito.when(table.hasPinnedIcebergDataSchema()).thenReturn(true);
            input.setTable(table);
            Mockito.doReturn(true).when(scan).isSerialNode();
            Mockito.doReturn(true).when(scan).isSerialOperatorOnBe(connect);

            AggregateFunction fn = Mockito.mock(AggregateFunction.class);
            Mockito.when(fn.getBinaryType()).thenReturn(Function.BinaryType.BUILTIN);
            Mockito.when(sum.getFn()).thenReturn(fn);
            Mockito.when(fn.getArgs()).thenReturn(new Type[] {Type.DECIMAL64});
            Mockito.when(fn.getReturnType()).thenReturn(Type.DECIMAL256);
            Mockito.when(sum.getParams()).thenReturn(new FunctionParams(false, Collections.emptyList()));
            Mockito.when(info.getOutputTupleId()).thenReturn(output.getId());
            Mockito.when(info.getOutputTupleDesc()).thenReturn(output);
            Mockito.when(info.isFirstPhase()).thenReturn(true);
            Mockito.when(info.getGroupingExprs()).thenReturn(Lists.newArrayList(inputKey, inputStatus));
            Mockito.when(info.getAggregateExprs()).thenReturn(Lists.newArrayList(sum));
            agg = new AggregationNode(nextPlanNodeId(), scan, info);
            agg.unsetNeedsFinalize();
            agg.setUseStreamingPreagg(true);
            setEstimates(4, 2_097_152);
            fragment = new PlanFragment(new PlanFragmentId(5), agg, DataPartition.RANDOM);
            fragment.setSink(sink);
            partitionBy(outputKey, outputStatus);
        }

        private static SlotRef addStringSlot(TupleDescriptor tuple, int slotId) {
            SlotDescriptor slot = new SlotDescriptor(new SlotId(slotId), tuple.getId());
            slot.setType(Type.STRING);
            tuple.addSlot(slot);
            return new SlotRef(slot);
        }

        void setEstimates(double groups, double rows) {
            ctx.setBlockAggregationInputRows(agg.getId(), groups, () -> {
                inputEstimates.incrementAndGet();
                return rows;
            });
        }

        void partitionBy(Expr first, Expr second) {
            DataPartition partition = new DataPartition(TPartitionType.HASH_PARTITIONED,
                    Lists.newArrayList(first, second));
            fragment.setOutputPartition(partition);
            sink.setOutputPartition(partition);
        }

        void assertExchange(LocalExchangeType expected) {
            agg.enforceAndDeriveLocalExchange(ctx, null, LocalExchangeTypeRequire.noRequire());
            assertChildLocalExchangeType(agg, 0, expected);
        }
    }

    @Test
    public void testLowCardinalityFilePartialAggregateUsesPassthrough() {
        new FilePartialAggregatePlan().assertExchange(LocalExchangeType.PASSTHROUGH);
    }

    @Test
    public void testFilePartialAggregateRetainsHashForOtherConnectorsAndCache() {
        FilePartialAggregatePlan otherConnector = new FilePartialAggregatePlan();
        otherConnector.input.setTable(Mockito.mock(PluginDrivenExternalTable.class));
        otherConnector.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        FilePartialAggregatePlan cached = new FilePartialAggregatePlan();
        cached.agg.setQueryCacheCandidate(true);
        cached.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testFilePartialAggregateRetainsHashForVersionedScans() {
        for (TableSnapshot snapshot : List.of(TableSnapshot.versionOf("123"), TableSnapshot.timeOf("2026-01-01"))) {
            FilePartialAggregatePlan plan = new FilePartialAggregatePlan();
            plan.scan.setQueryTableSnapshot(snapshot);
            plan.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        }
        FilePartialAggregatePlan branch = new FilePartialAggregatePlan();
        branch.scan.setScanParams(new TableScanParams("options", Map.of("branch", "dev"), Collections.emptyList()));
        branch.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testFilePartialAggregateRetainsHashForOtherOutgoingKeys() {
        FilePartialAggregatePlan reordered = new FilePartialAggregatePlan();
        reordered.partitionBy(reordered.outputStatus, reordered.outputKey);
        reordered.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        FilePartialAggregatePlan wrongTuple = new FilePartialAggregatePlan();
        SlotRef sameIdInOtherTuple = FilePartialAggregatePlan.addStringSlot(
                wrongTuple.input, wrongTuple.outputKey.getSlotId().asInt());
        wrongTuple.partitionBy(sameIdInOtherTuple, wrongTuple.outputStatus);
        wrongTuple.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        FilePartialAggregatePlan broadcast = new FilePartialAggregatePlan();
        broadcast.sink.setOutputPartition(DataPartition.UNPARTITIONED);
        broadcast.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testFilePartialAggregateSingleWorkerAndFourAssignedTasks() {
        FilePartialAggregatePlan eligible = new FilePartialAggregatePlan();
        assertFilePartialAggregateDistribution(eligible, 4, List.of(8), true, true, false,
                Mockito.mock(ResultSink.class), LocalExchangeType.PASSTHROUGH);
        Assertions.assertEquals(1, eligible.inputEstimates.get());
        assertFilePartialAggregateDistribution(4, List.of(2), LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        assertFilePartialAggregateDistribution(3, List.of(8), LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        assertFilePartialAggregateDistribution(8, List.of(4), LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        assertFilePartialAggregateDistribution(4, List.of(8, 8), LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        assertFilePartialAggregateDistribution(4, List.of(1), LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testOnlyMatchingBackendCanReceiveDistributedStates() {
        LocalExchangeType hash = LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE;
        assertFilePartialAggregateDistribution(4, List.of(4), false, true, false, hash);
        assertFilePartialAggregateDistribution(4, List.of(4), true, false, false, hash);
        assertFilePartialAggregateDistribution(4, List.of(4), true, true, true, hash);
    }

    @Test
    public void testFilePartialAggregateRetainsHashForWriteSinks() {
        for (DataSink sink : List.of(Mockito.mock(OlapTableSink.class), Mockito.mock(TVFTableSink.class),
                Mockito.mock(ResultFileSink.class))) {
            assertFilePartialAggregateDistribution(new FilePartialAggregatePlan(), 4, List.of(8), true, true, false,
                    sink, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        }
    }

    @Test
    public void testFilePartialAggregateRetainsHashWhenProtocolCannotRetry() {
        FilePartialAggregatePlan plan = new FilePartialAggregatePlan();
        ConnectContext connect = plan.ctx.getConnectContext();
        Mockito.when(connect.getProtocolAdapter().canRetryQuery(connect)).thenReturn(false);
        assertFilePartialAggregateDistribution(plan, 4, List.of(8), true, true, false, Mockito.mock(ResultSink.class),
                LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testBlockAggregationSkipsInputEstimateWhenShuffleDisabledOrHashForced() {
        FilePartialAggregatePlan plannerOff = new FilePartialAggregatePlan();
        plannerOff.session.setEnableLocalShufflePlanner(false);
        assertFilePartialAggregateDistribution(plannerOff, 4, List.of(8), true, true, false,
                Mockito.mock(ResultSink.class), LocalExchangeType.NOOP);
        Assertions.assertEquals(0, plannerOff.inputEstimates.get());

        FilePartialAggregatePlan shuffleOff = new FilePartialAggregatePlan();
        shuffleOff.session.setEnableLocalShuffle(false);
        assertFilePartialAggregateDistribution(shuffleOff, 4, List.of(8), true, true, false,
                Mockito.mock(ResultSink.class), LocalExchangeType.NOOP);
        Assertions.assertEquals(0, shuffleOff.inputEstimates.get());

        FilePartialAggregatePlan forced = new FilePartialAggregatePlan();
        forced.session.enableLocalExchangeBeforeStreamingAgg = true;
        assertFilePartialAggregateDistribution(forced, 4, List.of(8), true, true, false,
                Mockito.mock(ResultSink.class), LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        Assertions.assertEquals(0, forced.inputEstimates.get());
    }

    @Test
    public void testFilePartialAggregateRetainsHashAfterReplan() {
        FilePartialAggregatePlan plan = new FilePartialAggregatePlan();
        StatementContext statement = Mockito.mock(StatementContext.class);
        Mockito.when(statement.isAdaptiveDecimalReplan()).thenReturn(true);
        Mockito.when(plan.ctx.getConnectContext().getStatementContext()).thenReturn(statement);
        assertFilePartialAggregateDistribution(plan, 4, List.of(8), true, true, false, Mockito.mock(ResultSink.class),
                LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        Assertions.assertEquals(0, plan.inputEstimates.get());
    }

    private void assertFilePartialAggregateDistribution(int instancesPerWorker, List<Integer> capacities,
            LocalExchangeType expected) {
        assertFilePartialAggregateDistribution(instancesPerWorker, capacities, true, true, false, expected);
    }

    private void assertFilePartialAggregateDistribution(int instancesPerWorker, List<Integer> capacities,
            boolean capable, boolean leader, boolean separateReceiver, LocalExchangeType expected) {
        assertFilePartialAggregateDistribution(new FilePartialAggregatePlan(), instancesPerWorker, capacities,
                capable, leader, separateReceiver, Mockito.mock(ResultSink.class), expected);
    }

    private void assertFilePartialAggregateDistribution(FilePartialAggregatePlan plan, int instancesPerWorker,
            List<Integer> capacities, boolean capable, boolean leader, boolean separateReceiver, DataSink finalSink,
            LocalExchangeType expected) {
        Mockito.when(plan.ctx.getConnectContext().getEnv().isMaster()).thenReturn(leader);
        List<AssignedJob> instances = new ArrayList<>();
        for (int capacity : capacities) {
            Backend backend = Mockito.mock(Backend.class);
            Mockito.when(backend.getId()).thenReturn((long) instances.size() + 1);
            Mockito.when(backend.getPipelineExecutorSize()).thenReturn(capacity);
            Mockito.when(backend.getCputCores()).thenReturn(8);
            Mockito.when(backend.isAdaptiveDecimalAggV1Supported()).thenReturn(capable);
            AssignedJob job = Mockito.mock(AssignedJob.class);
            Mockito.when(job.getAssignedWorker()).thenReturn(new BackendWorker(0, backend));
            instances.addAll(Collections.nCopies(instancesPerWorker, job));
        }
        PipelineDistributedPlan assigned = Mockito.mock(PipelineDistributedPlan.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(assigned.getInstanceJobs()).thenReturn(instances);
        Mockito.when(assigned.getFragmentJob().getFragment()).thenReturn(plan.fragment);
        FragmentIdMapping<DistributedPlan> fragments = new FragmentIdMapping<>();
        fragments.put(plan.fragment.getFragmentId(), assigned);
        // Include a real producer-to-merge state channel so we also check both aggregate flags.
        Function sumFn = plan.sum.getFn();
        Mockito.when(sumFn.getReturnType()).thenReturn(Type.DECIMAL128);
        Mockito.when(plan.info.getMaterializedAggregateExprs()).thenReturn(Lists.newArrayList(plan.sum));
        SlotRef sumState = FilePartialAggregatePlan.addStringSlot(plan.output, 174);
        FunctionCallExpr mergeSum = plainAggregateFunction("sum");
        Mockito.when(mergeSum.getFn()).thenReturn(sumFn);
        Mockito.when(mergeSum.isMergeAggFn()).thenReturn(true);
        Mockito.when(mergeSum.getChildren()).thenReturn(Lists.newArrayList(sumState));
        Mockito.when(mergeSum.getChild(0)).thenReturn(sumState);
        AggregateInfo mergeInfo = Mockito.mock(AggregateInfo.class);
        Mockito.when(mergeInfo.isMerge()).thenReturn(true);
        Mockito.when(mergeInfo.getOutputTupleId()).thenReturn(new TupleId(88));
        Mockito.when(mergeInfo.getAggregateExprs()).thenReturn(Lists.newArrayList(mergeSum));
        Mockito.when(mergeInfo.getMaterializedAggregateExprs()).thenReturn(Lists.newArrayList(mergeSum));
        ExchangeNode exchange = new ExchangeNode(nextPlanNodeId(), plan.agg);
        AggregationNode merge = new AggregationNode(nextPlanNodeId(), exchange, mergeInfo);
        PlanFragment top = new PlanFragment(new PlanFragmentId(9), merge, DataPartition.RANDOM);
        top.setSink(finalSink);
        plan.fragment.setDestination(exchange);

        AssignedJob receiverJob = instances.get(0);
        if (separateReceiver) {
            Backend receiver = Mockito.mock(Backend.class);
            Mockito.when(receiver.getId()).thenReturn(7L);
            receiverJob = Mockito.mock(AssignedJob.class);
            Mockito.when(receiverJob.getAssignedWorker()).thenReturn(new BackendWorker(0, receiver));
        }
        PipelineDistributedPlan receiverPlan = Mockito.mock(PipelineDistributedPlan.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(receiverPlan.getInstanceJobs()).thenReturn(List.of(receiverJob));
        Mockito.when(receiverPlan.getFragmentJob().getFragment()).thenReturn(top);
        fragments.put(top.getFragmentId(), receiverPlan);
        CascadesContext cascades = Mockito.mock(CascadesContext.class);
        Mockito.doReturn(plan.ctx.getConnectContext()).when(cascades).getConnectContext();
        NereidsPlanner planner = Mockito.mock(NereidsPlanner.class, Mockito.CALLS_REAL_METHODS);
        Deencapsulation.setField(planner, "cascadesContext", cascades);
        Deencapsulation.setField(planner, "distributedPlans", fragments);
        Deencapsulation.setField(planner, "planTranslatorContext", plan.ctx);
        Deencapsulation.invoke(planner, "addLocalExchangeAfterDistribute");
        if (expected == LocalExchangeType.NOOP) {
            Assertions.assertSame(plan.scan, plan.agg.getChild(0));
        } else {
            assertChildLocalExchangeType(plan.agg, 0, expected);
        }
        boolean adaptive = expected == LocalExchangeType.PASSTHROUGH;
        Assertions.assertEquals(adaptive, plan.agg.usesAdaptiveDecimalStates());
        Assertions.assertEquals(adaptive, merge.usesAdaptiveDecimalStates());
        Assertions.assertEquals(adaptive, plan.fragment.getAdaptiveDecimalBackend() != null);
        assertSumWireSignature(plan.agg, plan.sum, adaptive);
        assertSumWireSignature(merge, mergeSum, adaptive);
    }

    private void assertSumWireSignature(AggregationNode node, FunctionCallExpr sum, boolean adaptive) {
        String sqlSignature = "sum(decimalv3(15,2))";
        TFunction sqlFn = new TFunction().setName(new TFunctionName().setFunctionName("sum"))
                .setSignature(sqlSignature);
        TExpr sqlExpr = new TExpr(List.of(new TExprNode().setFn(sqlFn)));
        try (MockedStatic<ExprToThriftVisitor> visitor = Mockito.mockStatic(ExprToThriftVisitor.class)) {
            visitor.when(() -> ExprToThriftVisitor.treeToThrift(sum)).thenReturn(sqlExpr);
            TPlanNode wire = new TPlanNode();
            node.toThrift(wire);
            TFunction sent = wire.agg_node.aggregate_functions.get(0).nodes.get(0).fn;
            Assertions.assertEquals(adaptive ? "__doris_adaptive_decimal_sum" : "sum", sent.name.function_name);
            Assertions.assertEquals(adaptive ? "__doris_adaptive_decimal_sum" : sqlSignature, sent.signature);
        }
    }

    @Test
    public void testFilePartialAggregateRetainsHashForUnknownOrTooManyGroups() {
        for (double count : new double[] {Double.NaN, 4.1, 4096}) {
            FilePartialAggregatePlan plan = new FilePartialAggregatePlan();
            plan.setEstimates(count, 2_097_152);
            plan.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
            Assertions.assertEquals(0, plan.inputEstimates.get());
        }
        FilePartialAggregatePlan fewerDrivers = new FilePartialAggregatePlan();
        fewerDrivers.ctx.setBlockAggregationEligible(false);
        fewerDrivers.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testFilePartialAggregateChecksRowsEnteringTheAggregate() {
        for (double rows : List.of(-1.0, Double.NaN, Double.POSITIVE_INFINITY, 4096.0, 2_097_151.0)) {
            FilePartialAggregatePlan plan = new FilePartialAggregatePlan();
            plan.setEstimates(4, rows);
            plan.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
            Assertions.assertEquals(1, plan.inputEstimates.get());
        }
        // This is the unfloored F-08 estimate. A matching Decimal reducer must still use hash
        // and ordinary states when the local producer has only one block of qualifying input.
        FilePartialAggregatePlan narrow = new FilePartialAggregatePlan();
        narrow.setEstimates(4, 4096);
        assertFilePartialAggregateDistribution(narrow, 4, List.of(8), true, true, false,
                Mockito.mock(ResultSink.class), LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        Assertions.assertEquals(1, narrow.inputEstimates.get());
        FilePartialAggregatePlan atThreshold = new FilePartialAggregatePlan();
        atThreshold.setEstimates(4, 2_097_152);
        atThreshold.assertExchange(LocalExchangeType.PASSTHROUGH);
        Assertions.assertEquals(2_097_152d,
                atThreshold.ctx.getBlockAggregationInputRows(atThreshold.agg.getId()).get());
        Assertions.assertEquals(1, atThreshold.inputEstimates.get());
    }

    @Test
    public void testFilePartialAggregateMatchesStateBySlotNotMergeOrder() {
        FilePartialAggregatePlan plan = new FilePartialAggregatePlan();
        FunctionCallExpr avg = plainAggregateFunction("avg");
        Function sumFn = plan.sum.getFn();
        Mockito.when(sumFn.getArgs()).thenReturn(new Type[] {Type.DECIMAL64});
        Mockito.when(sumFn.getReturnType()).thenReturn(Type.DECIMAL128);
        Mockito.when(avg.getFn()).thenReturn(sumFn);
        Mockito.when(plan.info.getAggregateExprs()).thenReturn(Lists.newArrayList(plan.sum, avg));
        SlotRef sumState = FilePartialAggregatePlan.addStringSlot(plan.output, 174);
        SlotRef avgState = FilePartialAggregatePlan.addStringSlot(plan.output, 156);

        ExchangeNode ex = new ExchangeNode(nextPlanNodeId(), plan.agg);
        AggregateInfo mi = Mockito.mock(AggregateInfo.class);
        Mockito.when(mi.isMerge()).thenReturn(true);
        Mockito.when(mi.getOutputTupleId()).thenReturn(new TupleId(88));
        FunctionCallExpr mergeAvg = plainAggregateFunction("avg");
        FunctionCallExpr mergeSum = plainAggregateFunction("sum");
        for (FunctionCallExpr m : List.of(mergeAvg, mergeSum)) {
            Mockito.when(m.getFn()).thenReturn(sumFn);
            Mockito.when(m.isMergeAggFn()).thenReturn(true);
        }
        Mockito.when(mergeAvg.getChildren()).thenReturn(Lists.newArrayList(avgState));
        Mockito.when(mergeAvg.getChild(0)).thenReturn(avgState);
        Mockito.when(mergeSum.getChildren()).thenReturn(Lists.newArrayList(sumState));
        Mockito.when(mergeSum.getChild(0)).thenReturn(sumState);
        Mockito.when(mi.getAggregateExprs()).thenReturn(Lists.newArrayList(mergeAvg, mergeSum));
        AggregationNode merge = new AggregationNode(nextPlanNodeId(), ex, mi);
        new PlanFragment(new PlanFragmentId(9), merge, DataPartition.RANDOM);
        plan.fragment.setDestination(ex);
        Assertions.assertSame(merge, plan.agg.matchingDecimalMerge());

        Mockito.when(mergeAvg.getChild(0)).thenReturn(sumState);
        Assertions.assertNull(plan.agg.matchingDecimalMerge());
        Mockito.when(mergeAvg.getChild(0)).thenReturn(avgState);
        Mockito.when(mergeSum.getChild(0)).thenReturn(FilePartialAggregatePlan.addStringSlot(plan.input, 174));
        Assertions.assertNull(plan.agg.matchingDecimalMerge());
    }

    @Test
    public void testFilePartialAggregateRetainsHashForLimitsAndExplicitShuffle() {
        FilePartialAggregatePlan limited = new FilePartialAggregatePlan();
        limited.agg.setLimit(1);
        limited.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        FilePartialAggregatePlan forced = new FilePartialAggregatePlan();
        forced.session.enableLocalExchangeBeforeStreamingAgg = true;
        forced.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testFilePartialAggregateChecksSumAndAvgInputTypes() {
        for (String name : List.of("sum", "avg")) {
            for (Type input : List.of(Type.FLOAT, Type.DOUBLE, Type.DECIMALV2)) {
                FilePartialAggregatePlan plan = new FilePartialAggregatePlan();
                Mockito.when(plan.sum.getFnName().getFunction()).thenReturn(name);
                Mockito.when(plan.sum.getFn().getArgs()).thenReturn(new Type[] {input});
                plan.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
            }
            for (Type input : List.of(Type.TINYINT, Type.SMALLINT, Type.INT, Type.BIGINT, Type.LARGEINT)) {
                FilePartialAggregatePlan plan = new FilePartialAggregatePlan();
                Mockito.when(plan.sum.getFnName().getFunction()).thenReturn(name);
                Mockito.when(plan.sum.getFn().getArgs()).thenReturn(new Type[] {input});
                plan.assertExchange("avg".equals(name) && input == Type.BIGINT ? LocalExchangeType.PASSTHROUGH
                        : LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
            }

            FilePartialAggregatePlan wide = new FilePartialAggregatePlan();
            Mockito.when(wide.sum.getFnName().getFunction()).thenReturn(name);
            Mockito.when(wide.sum.getFn().getArgs()).thenReturn(new Type[] {Type.DECIMAL256});
            Mockito.when(wide.sum.getFn().getReturnType()).thenReturn(Type.DECIMAL256);
            wide.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

            for (Type input : List.of(Type.DECIMAL64, Type.DECIMAL128)) {
                for (Type result : List.of(Type.DECIMAL128, Type.DECIMAL256)) {
                    FilePartialAggregatePlan plan = new FilePartialAggregatePlan();
                    Mockito.when(plan.sum.getFnName().getFunction()).thenReturn(name);
                    Mockito.when(plan.sum.getFn().getArgs()).thenReturn(new Type[] {input});
                    Mockito.when(plan.sum.getFn().getReturnType()).thenReturn(result);
                    plan.assertExchange(result == Type.DECIMAL128
                            ? LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE : LocalExchangeType.PASSTHROUGH);
                }
            }
        }

        FilePartialAggregatePlan countStar = new FilePartialAggregatePlan();
        Mockito.when(countStar.sum.getFnName().getFunction()).thenReturn("count");
        Mockito.when(countStar.sum.getFn().getArgs()).thenReturn(new Type[0]);
        countStar.assertExchange(LocalExchangeType.PASSTHROUGH);
    }

    @Test
    public void testFilePartialAggregateRetainsHashForOrderSensitiveAggregate() {
        FilePartialAggregatePlan plan = new FilePartialAggregatePlan();
        FunctionName fnName = plan.sum.getFnName();
        Mockito.when(fnName.getFunction()).thenReturn("group_concat");
        plan.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        FilePartialAggregatePlan distinct = new FilePartialAggregatePlan();
        Mockito.when(distinct.sum.getParams()).thenReturn(new FunctionParams(true, Collections.emptyList()));
        distinct.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);

        FilePartialAggregatePlan ordered = new FilePartialAggregatePlan();
        OrderByElement ordering = Mockito.mock(OrderByElement.class);
        Mockito.when(ordered.sum.getOrderByElements()).thenReturn(Collections.singletonList(ordering));
        ordered.assertExchange(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
    }

    @Test
    public void testStreamingPreAggKeepsChildDistributionByDefault() {
        // enable_local_exchange_before_streaming_agg=false (default) mirrors BE
        // StreamingAggOperatorX after #66222: when the child keeps the local key distribution,
        // the streaming preagg inherits it instead of asking for a hash local exchange.
        TrackingPlanNode child = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        AggregationNode agg = buildStreamingPreAgg(child);
        Pair<PlanNode, LocalExchangeType> output = agg.enforceAndDeriveLocalExchange(
                mockTranslatorContext(new SessionVariable()), null, LocalExchangeTypeRequire.noRequire());
        Assertions.assertEquals(LocalExchangeNode.NoRequire.class, child.lastRequire.getClass());
        Assertions.assertEquals(LocalExchangeType.NOOP, output.second);
        Assertions.assertSame(child, agg.getChild(0));
    }

    @Test
    public void testStreamingPreAggRequiresHashWhenSwitchEnabled() {
        // enable_local_exchange_before_streaming_agg=true asks for the hash local exchange.
        // enable_local_exchange_before_agg no longer applies to streaming aggregation, so turning
        // it off must not drop that hash requirement.
        for (boolean enableLeBeforeAgg : new boolean[] {true, false}) {
            SessionVariable sessionVariable = new SessionVariable();
            sessionVariable.enableLocalExchangeBeforeStreamingAgg = true;
            sessionVariable.enableLocalExchangeBeforeAgg = enableLeBeforeAgg;
            TrackingPlanNode child = new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
            AggregationNode agg = buildStreamingPreAgg(child);
            Pair<PlanNode, LocalExchangeType> output = agg.enforceAndDeriveLocalExchange(
                    mockTranslatorContext(sessionVariable), null, LocalExchangeTypeRequire.noRequire());
            Assertions.assertEquals(LocalExchangeNode.RequireHash.class, child.lastRequire.getClass(),
                    "enable_local_exchange_before_agg=" + enableLeBeforeAgg);
            Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second);
            assertChildLocalExchangeType(agg, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
        }
    }

    @Test
    public void testStreamingPreAggRequiresHashWhenChildBreaksKeyDistribution() {
        // Mirrors BE child_breaks_local_key_distribution(): with the switch off (default), the
        // streaming preagg still reshuffles by its grouping keys after a child that is serial, or
        // whose own BE operator requires a non-hash local exchange.
        SessionVariable sessionVariable = new SessionVariable();
        // The hash join case below needs the streaming agg's hash-join passthrough rule off.
        sessionVariable.enableStreamingAggHashJoinForcePassthrough = false;
        sessionVariable.enableBroadcastJoinForcePassthrough = true;

        for (PlanNode child : childrenThatBreakKeyDistribution()) {
            AggregationNode agg = buildStreamingPreAgg(child);
            Pair<PlanNode, LocalExchangeType> output = agg.enforceAndDeriveLocalExchange(
                    mockTranslatorContext(sessionVariable), null, LocalExchangeTypeRequire.noRequire());
            String name = child.getClass().getSimpleName();
            Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second, name);
            assertChildLocalExchangeType(agg, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
            Assertions.assertSame(child, agg.getChild(0).getChild(0), name);
        }
    }

    @Test
    public void testAggSinkLocalPhaseRequiresHashWhenChildBreaksKeyDistribution() {
        // Mirrors BE AggSinkOperatorX after #63766: with enable_local_exchange_before_agg=false the
        // LOCAL (non-merge, non-finalize) phase falls back to the base class only while the child
        // keeps the local key distribution. After a child that is serial, or whose own BE operator
        // requires a non-hash local exchange, it still hashes by its grouping keys.
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.enableLocalExchangeBeforeAgg = false;
        sessionVariable.enableBroadcastJoinForcePassthrough = true;

        for (PlanNode child : childrenThatBreakKeyDistribution()) {
            AggregationNode agg = buildLocalPhaseAgg(child,
                    Collections.singletonList(plainAggregateFunction("count")), /* streaming */ false);
            Pair<PlanNode, LocalExchangeType> output = agg.enforceAndDeriveLocalExchange(
                    mockTranslatorContext(sessionVariable), null, LocalExchangeTypeRequire.noRequire());
            String name = child.getClass().getSimpleName();
            Assertions.assertEquals(LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE, output.second, name);
            assertChildLocalExchangeType(agg, 0, LocalExchangeType.LOCAL_EXECUTION_HASH_SHUFFLE);
            Assertions.assertSame(child, agg.getChild(0).getChild(0), name);
        }
    }

    @Test
    public void testDistinctStreamingPreAggFollowsForcePassthroughWhenChildBreaksKeyDistribution() {
        // Mirrors BE DistinctStreamingAggOperatorX after #63766: with
        // enable_local_exchange_before_agg=false a streaming distinct preagg falls back to the base
        // class only while the child keeps the local key distribution. After a child that breaks
        // it, the preagg follows the same rule as with the switch on, which is never a hash:
        // PASSTHROUGH when enable_distinct_streaming_agg_force_passthrough is on, else the base
        // class. The joins and AssertNumRows already report a passthrough output that satisfies a
        // PASSTHROUGH requirement, so only the table function (NOOP output) gets a new exchange.
        for (boolean forcePassthrough : new boolean[] {true, false}) {
            SessionVariable sessionVariable = new SessionVariable();
            sessionVariable.enableLocalExchangeBeforeAgg = false;
            sessionVariable.enableBroadcastJoinForcePassthrough = true;
            sessionVariable.enableDistinctStreamingAggForcePassthrough = forcePassthrough;

            for (PlanNode child : childrenThatBreakKeyDistribution()) {
                AggregationNode agg = buildLocalPhaseAgg(child, Collections.emptyList(), /* streaming */ true);
                agg.enforceAndDeriveLocalExchange(
                        mockTranslatorContext(sessionVariable), null, LocalExchangeTypeRequire.noRequire());
                String name = child.getClass().getSimpleName() + ", force passthrough " + forcePassthrough;
                // The base class also asks for PASSTHROUGH over the serial child.
                if (child instanceof SerialTrackingPlanNode
                        || (forcePassthrough && child instanceof TableFunctionNode)) {
                    assertChildLocalExchangeType(agg, 0, LocalExchangeType.PASSTHROUGH);
                    Assertions.assertSame(child, agg.getChild(0).getChild(0), name);
                } else {
                    Assertions.assertSame(child, agg.getChild(0), name);
                }
            }
        }
    }

    @Test
    public void testStreamingPreAggKeepsDistributionOfJoinsThatKeepKeys() {
        // The join probes that BE leaves on NOOP do not break the key distribution, so the
        // default streaming preagg adds no local exchange above them: a null-aware anti nested
        // loop join, a right outer nested loop join outside a serial-source fragment, and a
        // broadcast hash join that is not forced to passthrough over a non-serial probe.
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.enableStreamingAggHashJoinForcePassthrough = false;
        sessionVariable.enableBroadcastJoinForcePassthrough = false;

        List<PlanNode> joins = new ArrayList<>();
        for (JoinOperator joinOp : new JoinOperator[] {JoinOperator.NULL_AWARE_LEFT_ANTI_JOIN,
                JoinOperator.RIGHT_OUTER_JOIN}) {
            NestedLoopJoinNode nestedLoopJoin = new NestedLoopJoinNode(nextPlanNodeId(),
                    new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP),
                    new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP),
                    Lists.newArrayList(new TupleId(NEXT_ID.getAndIncrement())), joinOp, false);
            nestedLoopJoin.fragment = Mockito.mock(PlanFragment.class);
            Mockito.when(nestedLoopJoin.fragment.useSerialSource(Mockito.any())).thenReturn(false);
            joins.add(nestedLoopJoin);
        }
        HashJoinNode broadcastJoin = new HashJoinNode(nextPlanNodeId(),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP), JoinOperator.INNER_JOIN,
                Collections.singletonList(Mockito.mock(BinaryPredicate.class)), Collections.emptyList(),
                null, null, false);
        broadcastJoin.setDistributionMode(DistributionMode.BROADCAST);
        joins.add(broadcastJoin);

        for (PlanNode join : joins) {
            AggregationNode agg = buildStreamingPreAgg(join);
            Pair<PlanNode, LocalExchangeType> output = agg.enforceAndDeriveLocalExchange(
                    mockTranslatorContext(sessionVariable), null, LocalExchangeTypeRequire.noRequire());
            String name = join.getClass().getSimpleName() + " " + ((JoinNodeBase) join).getJoinOp();
            Assertions.assertEquals(LocalExchangeType.NOOP, output.second, name);
            Assertions.assertSame(join, agg.getChild(0), name);
        }
    }


    /** A non-empty child distribute expr list, as fragment planning sets for a keyed DISTINCT agg. */
    private static final List<Expr> KEYED_DISTRIBUTE_EXPRS =
            Collections.singletonList(Mockito.mock(Expr.class));

    private static class AggContext {
        final AggregationNode node;
        final PlanTranslatorContext ctx;
        final TrackingPlanNode child;
        final ConnectContext connectContext;

        AggContext(AggregationNode node, PlanTranslatorContext ctx, TrackingPlanNode child,
                ConnectContext connectContext) {
            this.node = node;
            this.ctx = ctx;
            this.child = child;
            this.connectContext = connectContext;
        }
    }

    /**
     * noGroupByExprs == true → no group keys (mirrors the scalar COUNT(DISTINCT));
     * distributeExprs != null → the plan set child distribute exprs for this agg
     * (as fragment planning does for a DISTINCT agg), which is what makes
     * hasPartitionRequirement() true for a keyed agg.
     */
    private static AggContext buildAggContext(List<FunctionCallExpr> aggExprs, boolean noGroupByExprs,
            boolean merge, boolean needsFinalize, LocalExchangeType childProvided,
            List<Expr> distributeExprs) {
        List<Expr> groupingExprs = noGroupByExprs
                ? Collections.emptyList() : Collections.singletonList(Mockito.mock(Expr.class));
        return buildAggContext(aggExprs, groupingExprs, merge, needsFinalize,
                childProvided, distributeExprs);
    }

    private static AggContext buildAggContext(List<FunctionCallExpr> aggExprs, List<Expr> groupingExprs,
            boolean merge, boolean needsFinalize, LocalExchangeType childProvided,
            List<Expr> distributeExprs) {
        PlanTranslatorContext ctx = mockTranslatorContext(new SessionVariable());

        AggregateInfo aggInfo = Mockito.mock(AggregateInfo.class);
        Mockito.when(aggInfo.getOutputTupleId()).thenReturn(new TupleId(NEXT_ID.getAndIncrement()));
        Mockito.when(aggInfo.getGroupingExprs()).thenReturn(new ArrayList<>(groupingExprs));
        Mockito.when(aggInfo.getAggregateExprs()).thenReturn(new ArrayList<>(aggExprs));
        Mockito.when(aggInfo.isMerge()).thenReturn(merge);

        TrackingPlanNode child = new TrackingPlanNode(nextPlanNodeId(), childProvided);
        AggregationNode agg = new AggregationNode(nextPlanNodeId(), child, aggInfo);
        if (distributeExprs != null) {
            agg.setChildrenDistributeExprLists(Collections.singletonList(distributeExprs));
        }
        if (!needsFinalize) {
            agg.unsetNeedsFinalize();
        }
        return new AggContext(agg, ctx, child, ctx.getConnectContext());
    }

    private static PlanTranslatorContext mockTranslatorContext(SessionVariable sessionVariable) {
        PlanTranslatorContext ctx = Mockito.mock(PlanTranslatorContext.class);
        ConnectContext connectContext = Mockito.mock(ConnectContext.class);
        Mockito.when(connectContext.getSessionVariable()).thenReturn(sessionVariable);
        Mockito.when(ctx.getConnectContext()).thenReturn(connectContext);
        return ctx;
    }

    /** A LOCAL-phase streaming preagg with one grouping key over {@code child}. */
    private static AggregationNode buildStreamingPreAgg(PlanNode child) {
        return buildLocalPhaseAgg(child, Collections.singletonList(plainAggregateFunction("count")),
                /* streaming */ true);
    }

    /**
     * A LOCAL-phase (non-merge, non-finalize) agg with one grouping key over {@code child}: a
     * DistinctStreamingAgg without aggregate functions, otherwise a streaming preagg or an AggSink.
     */
    private static AggregationNode buildLocalPhaseAgg(PlanNode child, List<FunctionCallExpr> aggExprs,
            boolean streaming) {
        AggregateInfo aggInfo = Mockito.mock(AggregateInfo.class);
        Mockito.when(aggInfo.getOutputTupleId()).thenReturn(new TupleId(NEXT_ID.getAndIncrement()));
        Mockito.when(aggInfo.getGroupingExprs()).thenReturn(Lists.newArrayList(Mockito.mock(Expr.class)));
        Mockito.when(aggInfo.getAggregateExprs()).thenReturn(new ArrayList<>(aggExprs));
        AggregationNode agg = new AggregationNode(nextPlanNodeId(), child, aggInfo);
        agg.unsetNeedsFinalize();
        agg.setUseStreamingPreagg(streaming);
        return agg;
    }

    /**
     * One child of each kind that breaks the local key distribution on BE: a serial child, and the
     * operators whose own BE required_data_distribution() is a non-hash local exchange. The
     * broadcast hash join breaks it only with enable_broadcast_join_force_passthrough on.
     */
    private static List<PlanNode> childrenThatBreakKeyDistribution() {
        SerialTrackingPlanNode serialChild = new SerialTrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP);
        serialChild.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(serialChild.fragment.useSerialSource(Mockito.any())).thenReturn(true);

        NestedLoopJoinNode nestedLoopJoin = new NestedLoopJoinNode(nextPlanNodeId(),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP),
                Lists.newArrayList(new TupleId(NEXT_ID.getAndIncrement())), JoinOperator.INNER_JOIN, false);
        nestedLoopJoin.fragment = Mockito.mock(PlanFragment.class);
        Mockito.when(nestedLoopJoin.fragment.useSerialSource(Mockito.any())).thenReturn(false);

        HashJoinNode broadcastJoin = new HashJoinNode(nextPlanNodeId(),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP), JoinOperator.INNER_JOIN,
                Collections.singletonList(Mockito.mock(BinaryPredicate.class)), Collections.emptyList(),
                null, null, false);
        broadcastJoin.setDistributionMode(DistributionMode.BROADCAST);

        TableFunctionNode tableFunction = new TableFunctionNode(nextPlanNodeId(),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP),
                new TupleId(NEXT_ID.getAndIncrement()), new ArrayList<>(), new ArrayList<>(), new ArrayList<>());

        AssertNumRowsElement assertElement = Mockito.mock(AssertNumRowsElement.class);
        Mockito.when(assertElement.getAssertion()).thenReturn(AssertNumRowsElement.Assertion.EQ);
        AssertNumRowsNode assertNumRows = new AssertNumRowsNode(nextPlanNodeId(),
                new TrackingPlanNode(nextPlanNodeId(), LocalExchangeType.NOOP), assertElement,
                new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement())));

        return Lists.newArrayList(serialChild, nestedLoopJoin, broadcastJoin, tableFunction, assertNumRows);
    }

    private static FunctionCallExpr plainAggregateFunction(String functionName) {
        FunctionCallExpr fce = Mockito.mock(FunctionCallExpr.class);
        FunctionName fnName = Mockito.mock(FunctionName.class);
        Mockito.when(fnName.getFunction()).thenReturn(functionName);
        Mockito.when(fce.getFnName()).thenReturn(fnName);
        return fce;
    }

    private static FunctionCallExpr multiDistinctFunction(String functionName) {
        FunctionCallExpr fce = Mockito.mock(FunctionCallExpr.class);
        FunctionName fnName = Mockito.mock(FunctionName.class);
        Mockito.when(fnName.getFunction()).thenReturn(functionName);
        Mockito.when(fce.getFnName()).thenReturn(fnName);
        return fce;
    }

    private static PlanNodeId nextPlanNodeId() {
        return new PlanNodeId(NEXT_ID.getAndIncrement());
    }

    private static void assertChildLocalExchangeType(PlanNode node, int index, LocalExchangeType expectedType) {
        Assertions.assertTrue(node.getChild(index) instanceof LocalExchangeNode,
                "expected child " + index + " to be LocalExchangeNode");
        LocalExchangeNode exchangeNode = (LocalExchangeNode) node.getChild(index);
        Assertions.assertEquals(expectedType, exchangeNode.getExchangeType());
    }

    private static SortInfo mockSortInfo() {
        SortInfo sortInfo = Mockito.mock(SortInfo.class);
        TupleDescriptor sortTuple = new TupleDescriptor(new TupleId(NEXT_ID.getAndIncrement()));
        Mockito.when(sortInfo.getOrderingExprs()).thenReturn(Collections.emptyList());
        Mockito.when(sortInfo.getIsAscOrder()).thenReturn(Collections.emptyList());
        Mockito.when(sortInfo.getSortTupleDescriptor()).thenReturn(sortTuple);
        return sortInfo;
    }

    /**
     * Helper for testLayer1SkipUsesIsSerialOperatorOnBeNotIsSerialNode: a PlanNode that
     * reports isSerialNode()=true but whose fragment can be mocked to return
     * useSerialSource=false, exercising the discrepancy the review fix targets.
     */
    private static class SerialNodeInNonSerialFragment extends PlanNode {
        SerialNodeInNonSerialFragment(PlanNodeId id, PlanNode child) {
            super(id, Lists.newArrayList(new TupleId(id.asInt() + 20000)),
                    "SERIAL_NODE_IN_NON_SERIAL_FRAGMENT");
            children.add(child);
        }

        @Override
        public boolean isSerialNode() {
            return true;
        }

        @Override
        public Pair<PlanNode, LocalExchangeType> enforceAndDeriveLocalExchange(
                PlanTranslatorContext translatorContext, PlanNode parent,
                LocalExchangeTypeRequire parentRequire) {
            // Require hash so the satisfy() check fails on the child's NOOP output,
            // forcing the framework into Layer 1 — which is where the
            // isSerialNode/isSerialOperatorOnBe choice matters.
            Pair<PlanNode, LocalExchangeType> result = enforceRequire(translatorContext,
                    children.get(0), 0, LocalExchangeTypeRequire.requireHash());
            children = Lists.newArrayList(result.first);
            return Pair.of(this, result.second);
        }

        @Override
        protected void toThrift(TPlanNode msg) {
        }

        @Override
        public String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
            return "";
        }
    }

    private static class SerialPipelineBoundaryNode extends PlanNode {
        SerialPipelineBoundaryNode(PlanNodeId id, PlanNode child) {
            super(id, Lists.newArrayList(new TupleId(id.asInt() + 30000)),
                    "SERIAL_PIPELINE_BOUNDARY");
            children.add(child);
        }

        @Override
        public boolean isSerialNode() {
            return true;
        }

        @Override
        protected boolean shouldResetSerialFlagForChild(int childIndex) {
            return true;
        }

        @Override
        public Pair<PlanNode, LocalExchangeType> enforceAndDeriveLocalExchange(
                PlanTranslatorContext translatorContext, PlanNode parent,
                LocalExchangeTypeRequire parentRequire) {
            Pair<PlanNode, LocalExchangeType> result = enforceRequire(translatorContext,
                    children.get(0), 0, LocalExchangeTypeRequire.noRequire());
            children = Lists.newArrayList(result.first);
            return Pair.of(this, result.second);
        }

        @Override
        protected void toThrift(TPlanNode msg) {
        }

        @Override
        public String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
            return "";
        }
    }

    private static class HashRequiringPlanNode extends PlanNode {
        HashRequiringPlanNode(PlanNodeId id, PlanNode child) {
            super(id, Lists.newArrayList(new TupleId(id.asInt() + 40000)), "HASH_REQUIRING");
            children.add(child);
        }

        @Override
        public Pair<PlanNode, LocalExchangeType> enforceAndDeriveLocalExchange(
                PlanTranslatorContext translatorContext, PlanNode parent,
                LocalExchangeTypeRequire parentRequire) {
            Pair<PlanNode, LocalExchangeType> result = enforceRequire(translatorContext,
                    children.get(0), 0, LocalExchangeTypeRequire.requireHash());
            children = Lists.newArrayList(result.first);
            return Pair.of(this, result.second);
        }

        @Override
        protected void toThrift(TPlanNode msg) {
        }

        @Override
        public String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
            return "";
        }
    }

    private static class TrackingPlanNode extends PlanNode {
        private final LocalExchangeType providedType;
        private LocalExchangeTypeRequire lastRequire;

        TrackingPlanNode(PlanNodeId id, LocalExchangeType providedType) {
            super(id, Lists.newArrayList(new TupleId(id.asInt() + 10000)), "TRACKING");
            this.providedType = providedType;
        }

        @Override
        public Pair<PlanNode, LocalExchangeType> enforceAndDeriveLocalExchange(
                PlanTranslatorContext translatorContext, PlanNode parent, LocalExchangeTypeRequire parentRequire) {
            this.lastRequire = parentRequire;
            return Pair.of(this, providedType);
        }

        @Override
        protected void toThrift(TPlanNode msg) {
        }

        @Override
        public String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
            return "";
        }
    }

    private static class SerialTrackingPlanNode extends TrackingPlanNode {
        SerialTrackingPlanNode(PlanNodeId id, LocalExchangeType providedType) {
            super(id, providedType);
        }

        @Override
        public boolean isSerialNode() {
            return true;
        }
    }

    private static class TrackingScanNode extends ScanNode {
        private final LocalExchangeType providedType;
        private LocalExchangeTypeRequire lastRequire;

        TrackingScanNode(PlanNodeId id, LocalExchangeType providedType) {
            super(id, new TupleDescriptor(new TupleId(id.asInt() + 20000)), "TRACKING_SCAN", ScanContext.EMPTY);
            this.providedType = providedType;
        }

        @Override
        public Pair<PlanNode, LocalExchangeType> enforceAndDeriveLocalExchange(
                PlanTranslatorContext translatorContext, PlanNode parent, LocalExchangeTypeRequire parentRequire) {
            this.lastRequire = parentRequire;
            return Pair.of(this, providedType);
        }

        @Override
        protected void createScanRangeLocations() throws UserException {
        }

        @Override
        public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
            return Collections.emptyList();
        }

        @Override
        protected void toThrift(TPlanNode msg) {
        }

        @Override
        public String getNodeExplainString(String prefix, TExplainLevel detailLevel) {
            return "";
        }
    }

    private static class SerialTrackingScanNode extends TrackingScanNode {
        SerialTrackingScanNode(PlanNodeId id, LocalExchangeType providedType) {
            super(id, providedType);
        }

        @Override
        public boolean isSerialNode() {
            return true;
        }
    }

    private static class FakeOlapScanNode extends OlapScanNode {
        FakeOlapScanNode(PlanNodeId id) {
            super(id, mockTupleDescriptor(id), "FAKE_OLAP_SCAN", ScanContext.EMPTY);
        }

        @Override
        protected void createScanRangeLocations() throws UserException {
        }

        @Override
        public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
            return Collections.emptyList();
        }

        private static TupleDescriptor mockTupleDescriptor(PlanNodeId id) {
            TupleDescriptor desc = Mockito.mock(TupleDescriptor.class);
            org.apache.doris.catalog.OlapTable table = Mockito.mock(org.apache.doris.catalog.OlapTable.class);
            Mockito.when(desc.getId()).thenReturn(new TupleId(id.asInt() + 30000));
            Mockito.when(desc.getTable()).thenReturn(table);
            Mockito.when(desc.getSlots()).thenReturn(new ArrayList<SlotDescriptor>());
            Mockito.when(table.getDistributionColumnNames()).thenReturn(Collections.emptySet());
            return desc;
        }
    }

    private static class TestMaterializationNode extends MaterializationNode {
        TestMaterializationNode(PlanNodeId id, TupleDescriptor desc, PlanNode child) {
            super(id, desc, child);
        }

        @Override
        public void initNodeInfo() {
        }
    }
}
