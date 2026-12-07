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

package org.apache.doris.nereids.properties;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.plugin.ConnectorWritePlanContext;
import org.apache.doris.datasource.plugin.PluginDrivenExternalTable;
import org.apache.doris.nereids.hint.DistributeHint;
import org.apache.doris.nereids.hint.Hint;
import org.apache.doris.nereids.hint.JoinSkewInfo;
import org.apache.doris.nereids.jobs.JobContext;
import org.apache.doris.nereids.memo.Group;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.memo.GroupId;
import org.apache.doris.nereids.properties.DistributionSpecHash.ShuffleType;
import org.apache.doris.nereids.rules.implementation.LogicalWindowToPhysicalWindow.WindowFrameGroup;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.AssertNumRowsElement;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.WindowFrame;
import org.apache.doris.nereids.trees.expressions.WindowFrame.FrameBoundary;
import org.apache.doris.nereids.trees.expressions.WindowFrame.FrameUnitsType;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateParam;
import org.apache.doris.nereids.trees.expressions.functions.window.RowNumber;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.plans.AggMode;
import org.apache.doris.nereids.trees.plans.AggPhase;
import org.apache.doris.nereids.trees.plans.DistributeType;
import org.apache.doris.nereids.trees.plans.GroupPlan;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalAssertNumRows;
import org.apache.doris.nereids.trees.plans.physical.PhysicalConnectorTableSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalExternalRowLevelMergeSink;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalNestedLoopJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalWindow;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.BitSet;
import java.util.List;
import java.util.Optional;

class RequestPropertyDeriverTest {

    GroupExpression ge = new GroupExpression(
            new LogicalOneRowRelation(
                    new RelationId(1),
                    ImmutableList.of(new Alias(Literal.of(1)))
            ),
            ImmutableList.of()
    );

    GroupPlan groupPlan = new GroupPlan(
            new Group(GroupId.createGenerator().getNextId(),
                    ge.getPlan().getLogicalProperties()
            )
    );

    LogicalProperties logicalProperties = Mockito.mock(LogicalProperties.class);

    ConnectContext connectContext = Mockito.mock(ConnectContext.class);

    Group group = Mockito.mock(Group.class);

    JobContext jobContext = Mockito.mock(JobContext.class);

    @SuppressWarnings("ResultOfMethodCallIgnored")
    @BeforeEach
    public void setUp() {
        Mockito.when(jobContext.getRequiredProperties()).thenReturn(PhysicalProperties.ANY);
    }

    // #66112: enable_strict_consistency_dml is an OPTIONAL consistency knob for UPDATE, but the SQL MERGE
    // cardinality rule ("a target row matched by more than one source row is an error") is mandatory. BE can
    // only detect the duplicates when the plan keeps the sink's required distribution, so turning the knob off
    // must NOT relax a MERGE to PhysicalProperties.ANY. Both polarities are pinned: with the knob off, an
    // UPDATE still relaxes (otherwise the knob would be dead) and a MERGE still requires.
    @Test
    void testExternalRowLevelMergeSinkKeepsMergeDistributionWhenStrictConsistencyDmlIsOff() {
        Assertions.assertEquals(
                ImmutableList.of(ImmutableList.of(PhysicalProperties.GATHER)),
                requestChildrenPropertiesForMergeSink(true, false),
                "a SQL MERGE must keep the sink's required distribution even with strict-consistency DML off");
        Assertions.assertEquals(
                ImmutableList.of(ImmutableList.of(PhysicalProperties.ANY)),
                requestChildrenPropertiesForMergeSink(false, false),
                "an UPDATE has no cardinality rule, so strict-consistency DML off still relaxes it to ANY");
    }

    private List<List<PhysicalProperties>> requestChildrenPropertiesForMergeSink(
            boolean requireMergeCardinalityCheck, boolean enableStrictConsistencyDml) {
        ConnectContext ctx = new ConnectContext();
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.enableStrictConsistencyDml = enableStrictConsistencyDml;
        ctx.setSessionVariable(sessionVariable);

        PhysicalExternalRowLevelMergeSink<GroupPlan> sink = new PhysicalExternalRowLevelMergeSink<>(
                Mockito.mock(ExternalDatabase.class), Mockito.mock(ExternalTable.class),
                ImmutableList.<Column>of(), ImmutableList.of(), requireMergeCardinalityCheck,
                Optional.empty(), logicalProperties, groupPlan);
        GroupExpression groupExpression = new GroupExpression(sink);
        new Group(null, groupExpression, null);

        return new RequestPropertyDeriver(ctx, jobContext).getRequestChildrenPropertyList(groupExpression);
    }

    // The connector sink's required physical properties carry a writer-correctness contract: the MaxCompute
    // Storage API closes a partition writer as soon as a different partition value appears, so a
    // dynamic-partition write must be hash-distributed and locally sorted by the partition columns.
    // enable_strict_consistency_dml is an optional replica-consistency knob (and is forced off in cloud
    // mode), so it may relax only the generic SINK_RANDOM_PARTITIONED preference -- never the connector's
    // own contract. Both polarities are pinned so a future "unify the gates" change cannot silently drop
    // the connector's distribution + local sort.
    @Test
    void testConnectorTableSinkKeepsWriterContractWhenStrictConsistencyDmlIsOff() {
        PhysicalConnectorTableSink<Plan> dynamicPartitionSink = testConnectorSink(true);
        PhysicalProperties dynamicPartitionWrite = dynamicPartitionSink.getRequirePhysicalProperties();
        Assertions.assertEquals(
                ImmutableList.of(ImmutableList.of(dynamicPartitionWrite)),
                requestChildrenPropertiesForConnectorSink(dynamicPartitionSink, false),
                "a dynamic-partition connector write must keep its distribution + local sort even with "
                        + "strict-consistency DML off");
        Assertions.assertEquals(
                ImmutableList.of(ImmutableList.of(dynamicPartitionWrite)),
                requestChildrenPropertiesForConnectorSink(dynamicPartitionSink, true),
                "strict-consistency DML on must not change the connector's writer contract");

        PhysicalConnectorTableSink<Plan> parallelSink = testConnectorSink(false);
        PhysicalProperties parallelWrite = parallelSink.getRequirePhysicalProperties();
        Assertions.assertEquals(PhysicalProperties.SINK_RANDOM_PARTITIONED, parallelWrite,
                "a non-partitioned parallel write falls back to the generic random preference");
        Assertions.assertEquals(
                ImmutableList.of(ImmutableList.of(PhysicalProperties.ANY)),
                requestChildrenPropertiesForConnectorSink(parallelSink, false),
                "with strict-consistency DML off only the generic random parallel-write preference relaxes");
        Assertions.assertEquals(
                ImmutableList.of(ImmutableList.of(parallelWrite)),
                requestChildrenPropertiesForConnectorSink(parallelSink, true),
                "with strict-consistency DML on the generic random parallel-write preference is kept");
    }

    private List<List<PhysicalProperties>> requestChildrenPropertiesForConnectorSink(
            PhysicalConnectorTableSink<Plan> sink, boolean enableStrictConsistencyDml) {
        ConnectContext ctx = new ConnectContext();
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.enableStrictConsistencyDml = enableStrictConsistencyDml;
        ctx.setSessionVariable(sessionVariable);

        GroupExpression groupExpression = new GroupExpression(sink);
        new Group(null, groupExpression, null);

        return new RequestPropertyDeriver(ctx, jobContext).getRequestChildrenPropertyList(groupExpression);
    }

    /**
     * A MaxCompute-like connector sink: a non-empty partition column list makes the write a
     * dynamic-partition write (partition hash + local sort), an empty one keeps the plain parallel write.
     * Built through the public constructor (a real connector is still mocked out) so the resulting plan can
     * be wrapped in a {@link GroupExpression}.
     */
    private static PhysicalConnectorTableSink<Plan> testConnectorSink(boolean dynamicPartition) {
        Column dataColumn = new Column("data", PrimitiveType.INT);
        Column partColumn = new Column("part", PrimitiveType.INT);
        List<Column> fullSchema = ImmutableList.of(dataColumn, partColumn);
        List<Column> partitionColumns = dynamicPartition ? ImmutableList.of(partColumn) : ImmutableList.of();

        PluginDrivenExternalTable table = Mockito.mock(PluginDrivenExternalTable.class);
        ConnectorWritePlanContext writePlanContext = Mockito.mock(ConnectorWritePlanContext.class);
        Mockito.when(writePlanContext.requiresParallelWrite()).thenReturn(true);
        Mockito.when(writePlanContext.requiresPartitionLocalSort()).thenReturn(true);
        Mockito.when(writePlanContext.requiresPartitionHashWrite()).thenReturn(false);
        Mockito.when(writePlanContext.getDistribution()).thenReturn(Optional.empty());
        Mockito.when(table.resolveWritePlanContext()).thenReturn(writePlanContext);
        Mockito.when(table.getPartitionColumns()).thenReturn(partitionColumns);
        Mockito.when(table.getFullSchema()).thenReturn(fullSchema);

        Plan child = Mockito.mock(Plan.class);
        Mockito.when(child.getOutput()).thenReturn(ImmutableList.of(
                new SlotReference("data", IntegerType.INSTANCE),
                new SlotReference("part", IntegerType.INSTANCE)));
        Mockito.when(child.getAllChildrenTypes()).thenReturn(new BitSet());
        Mockito.when(child.depth()).thenReturn(1);

        return new PhysicalConnectorTableSink<>(
                Mockito.mock(ExternalDatabase.class), table, fullSchema, partitionColumns, fullSchema,
                ImmutableList.of(), Optional.empty(),
                new LogicalProperties(child::getOutput, () -> DataTrait.EMPTY_TRAIT), false, child);
    }

    @Test
    void testNestedLoopJoin() {
        PhysicalNestedLoopJoin<GroupPlan, GroupPlan> join = new PhysicalNestedLoopJoin<>(JoinType.CROSS_JOIN,
                ExpressionUtils.EMPTY_CONDITION, ExpressionUtils.EMPTY_CONDITION, Optional.empty(), logicalProperties,
                groupPlan,
                groupPlan);
        GroupExpression groupExpression = new GroupExpression(join);
        new Group(null, groupExpression, null);

        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);

        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(PhysicalProperties.ANY, PhysicalProperties.REPLICATED));
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testShuffleHashJoin() {
        SlotReference leftKey = new SlotReference("left", IntegerType.INSTANCE);
        SlotReference rightKey = new SlotReference("right", IntegerType.INSTANCE);
        GroupPlan leftPlan = new GroupPlan(new Group(GroupId.createGenerator().getNextId(),
                new GroupExpression(new LogicalOneRowRelation(new RelationId(2), ImmutableList.of(leftKey)))
                        .getPlan().getLogicalProperties()));
        GroupPlan rightPlan = new GroupPlan(new Group(GroupId.createGenerator().getNextId(),
                new GroupExpression(new LogicalOneRowRelation(new RelationId(3), ImmutableList.of(rightKey)))
                        .getPlan().getLogicalProperties()));
        PhysicalHashJoin<GroupPlan, GroupPlan> join = new PhysicalHashJoin<>(JoinType.RIGHT_OUTER_JOIN,
                ImmutableList.of(new EqualTo(leftKey, rightKey)), ExpressionUtils.EMPTY_CONDITION,
                new DistributeHint(DistributeType.NONE), Optional.empty(), logicalProperties, leftPlan, rightPlan);
        GroupExpression groupExpression = new GroupExpression(join, Lists.newArrayList(group, group));
        new Group(null, groupExpression, null);

        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);

        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(
                new PhysicalProperties(
                        new DistributionSpecHash(Lists.newArrayList(leftKey.getExprId()), ShuffleType.REQUIRE)),
                new PhysicalProperties(new DistributionSpecHash(Lists.newArrayList(rightKey.getExprId()),
                        ShuffleType.REQUIRE))
        ));
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testCopiedShuffleHintReportsPhysicalSuccessWithoutSalting() {
        SlotReference leftKey = new SlotReference("left", IntegerType.INSTANCE);
        SlotReference rightKey = new SlotReference("right", IntegerType.INSTANCE);
        GroupPlan leftPlan = new GroupPlan(new Group(GroupId.createGenerator().getNextId(),
                new GroupExpression(new LogicalOneRowRelation(new RelationId(2), ImmutableList.of(leftKey)))
                        .getPlan().getLogicalProperties()));
        GroupPlan rightPlan = new GroupPlan(new Group(GroupId.createGenerator().getNextId(),
                new GroupExpression(new LogicalOneRowRelation(new RelationId(3), ImmutableList.of(rightKey)))
                        .getPlan().getLogicalProperties()));
        DistributeHint statementHint = new DistributeHint(DistributeType.SHUFFLE_RIGHT,
                new JoinSkewInfo(leftKey, ImmutableList.of(new NullLiteral(IntegerType.INSTANCE)), false));
        DistributeHint copiedHint = new DistributeHint(DistributeType.SHUFFLE_RIGHT, statementHint.getSkewInfo());
        copiedHint.setHintWhichWasCopied(statementHint);
        PhysicalHashJoin<GroupPlan, GroupPlan> join = new PhysicalHashJoin<>(JoinType.INNER_JOIN,
                ImmutableList.of(new EqualTo(leftKey, rightKey)), ExpressionUtils.EMPTY_CONDITION,
                copiedHint, Optional.empty(), logicalProperties, leftPlan, rightPlan);
        GroupExpression groupExpression = new GroupExpression(join, Lists.newArrayList(group, group));
        new Group(null, groupExpression, null);

        new RequestPropertyDeriver(null, jobContext).getRequestChildrenPropertyList(groupExpression);
        Assertions.assertEquals(Hint.HintStatus.SUCCESS, statementHint.getStatus());
        Assertions.assertFalse(statementHint.isSuccessInSkewRewrite());
        Assertions.assertEquals("[shuffle]", statementHint.getExplainString());

        // A different copy may have been salted; subsequent physical shuffle success must
        // not reset the statement's successful salt status.
        statementHint.setSkewInfo(statementHint.getSkewInfo().withSuccessInSaltJoin(true));
        new RequestPropertyDeriver(null, jobContext).getRequestChildrenPropertyList(groupExpression);
        Assertions.assertTrue(statementHint.isSuccessInSkewRewrite());
        Assertions.assertFalse(copiedHint.isSuccessInSkewRewrite());
    }

    @Test
    void testShuffleOrBroadcastHashJoin() {
        try (MockedStatic<ConnectContext> mockedConnectContext = Mockito.mockStatic(ConnectContext.class)) {
            ConnectContext testConnectContext = new ConnectContext();
            SessionVariable sessionVariable = new SessionVariable();
            testConnectContext.setSessionVariable(sessionVariable);
            mockedConnectContext.when(ConnectContext::get).thenReturn(testConnectContext);
            SlotReference leftKey = new SlotReference("left", IntegerType.INSTANCE);
            SlotReference rightKey = new SlotReference("right", IntegerType.INSTANCE);
            GroupPlan leftPlan = new GroupPlan(new Group(GroupId.createGenerator().getNextId(),
                    new GroupExpression(new LogicalOneRowRelation(new RelationId(4), ImmutableList.of(leftKey)))
                            .getPlan().getLogicalProperties()));
            GroupPlan rightPlan = new GroupPlan(new Group(GroupId.createGenerator().getNextId(),
                    new GroupExpression(new LogicalOneRowRelation(new RelationId(5), ImmutableList.of(rightKey)))
                            .getPlan().getLogicalProperties()));
            PhysicalHashJoin<GroupPlan, GroupPlan> join = new PhysicalHashJoin<>(JoinType.INNER_JOIN,
                    ImmutableList.of(new EqualTo(leftKey, rightKey)), ExpressionUtils.EMPTY_CONDITION,
                    new DistributeHint(DistributeType.NONE), Optional.empty(), logicalProperties, leftPlan, rightPlan);
            Group leftGroup = Mockito.mock(Group.class);
            Group rightGroup = Mockito.mock(Group.class);
            org.apache.doris.statistics.model.Statistics stats = Mockito.mock(org.apache.doris.statistics.model.Statistics.class);
            Mockito.when(stats.computeSize(Mockito.anyList())).thenReturn(1D);
            Mockito.when(stats.getRowCount()).thenReturn(1D);
            Mockito.when(leftGroup.getStatistics()).thenReturn(stats);
            Mockito.when(rightGroup.getStatistics()).thenReturn(stats);
            GroupExpression groupExpression = new GroupExpression(join, Lists.newArrayList(leftGroup, rightGroup));
            new Group(null, groupExpression, null);

            RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
            List<List<PhysicalProperties>> actual
                    = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);

            List<List<PhysicalProperties>> expected = Lists.newArrayList();
            expected.add(Lists.newArrayList(
                    new PhysicalProperties(
                            new DistributionSpecHash(Lists.newArrayList(leftKey.getExprId()), ShuffleType.REQUIRE)),
                    new PhysicalProperties(new DistributionSpecHash(Lists.newArrayList(rightKey.getExprId()),
                            ShuffleType.REQUIRE))
            ));
            expected.add(Lists.newArrayList(PhysicalProperties.ANY, PhysicalProperties.REPLICATED));
            Assertions.assertEquals(expected, actual);
        }
    }

    @Test
    void testLocalAggregate() {
        SlotReference key = new SlotReference("col1", IntegerType.INSTANCE);
        PhysicalHashAggregate<GroupPlan> aggregate = new PhysicalHashAggregate<>(
                Lists.newArrayList(key),
                Lists.newArrayList(key),
                new AggregateParam(AggPhase.LOCAL, AggMode.INPUT_TO_RESULT),
                true,
                logicalProperties,
                false,
                groupPlan
        );
        GroupExpression groupExpression = new GroupExpression(aggregate);
        new Group(null, groupExpression, null);
        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);
        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(PhysicalProperties.ANY));
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testGlobalAggregate() {
        SlotReference key = new SlotReference("col1", IntegerType.INSTANCE);
        PhysicalHashAggregate<GroupPlan> aggregate = new PhysicalHashAggregate<>(
                Lists.newArrayList(key),
                Lists.newArrayList(key),
                new AggregateParam(AggPhase.GLOBAL, AggMode.BUFFER_TO_RESULT),
                true,
                logicalProperties,
                false,
                groupPlan
        );
        GroupExpression groupExpression = new GroupExpression(aggregate);
        new Group(null, groupExpression, null);
        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);
        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(PhysicalProperties.createHash(new DistributionSpecHash(
                Lists.newArrayList(key.getExprId()),
                ShuffleType.REQUIRE
        ))));
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testGlobalAggregateWithoutPartition() {
        SlotReference key = new SlotReference("col1", IntegerType.INSTANCE);
        PhysicalHashAggregate<GroupPlan> aggregate = new PhysicalHashAggregate<>(
                Lists.newArrayList(),
                Lists.newArrayList(key),
                new AggregateParam(AggPhase.GLOBAL, AggMode.BUFFER_TO_RESULT),
                true,
                logicalProperties,
                false,
                groupPlan
        );
        GroupExpression groupExpression = new GroupExpression(aggregate);
        new Group(null, groupExpression, null);
        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);
        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(PhysicalProperties.GATHER));
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testAssertNumRows() {
        PhysicalAssertNumRows<GroupPlan> assertNumRows = new PhysicalAssertNumRows<>(
                new AssertNumRowsElement(1, "", AssertNumRowsElement.Assertion.EQ),
                logicalProperties,
                groupPlan
        );
        GroupExpression groupExpression = new GroupExpression(assertNumRows);
        new Group(null, groupExpression, null);
        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);
        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(PhysicalProperties.GATHER));
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testWindowWithPartitionKeyAndOrderKey() {
        SlotReference col1 = new SlotReference("col1", IntegerType.INSTANCE);
        SlotReference col2 = new SlotReference("col2", IntegerType.INSTANCE);
        Expression rowNumber = new RowNumber();
        WindowExpression windowExpression = new WindowExpression(rowNumber, ImmutableList.of(col1),
                ImmutableList.of(new OrderExpression(new OrderKey(col2, true, false))),
                new WindowFrame(FrameUnitsType.RANGE,
                        FrameBoundary.newPrecedingBoundary(), FrameBoundary.newCurrentRowBoundary()));
        Alias alias = new Alias(windowExpression);
        WindowFrameGroup windowFrameGroup = new WindowFrameGroup(alias);
        PhysicalWindow<GroupPlan> window = new PhysicalWindow<>(windowFrameGroup, null,
                ImmutableList.of(alias), false, logicalProperties, groupPlan);
        GroupExpression groupExpression = new GroupExpression(window);
        new Group(null, groupExpression, null);
        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);
        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(PhysicalProperties.createHash(ImmutableList.of(col1.getExprId()), ShuffleType.REQUIRE).withOrderSpec(
                new OrderSpec(ImmutableList.of(new OrderKey(col1, true, false), new OrderKey(col2, true, false)))
        )));
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testWindowWithPartitionKeyAndNoOrderKey() {
        SlotReference col1 = new SlotReference("col1", IntegerType.INSTANCE);
        Expression rowNumber = new RowNumber();
        WindowExpression windowExpression = new WindowExpression(rowNumber, ImmutableList.of(col1),
                ImmutableList.of(),
                new WindowFrame(FrameUnitsType.RANGE,
                        FrameBoundary.newPrecedingBoundary(), FrameBoundary.newCurrentRowBoundary()));
        Alias alias = new Alias(windowExpression);
        WindowFrameGroup windowFrameGroup = new WindowFrameGroup(alias);
        PhysicalWindow<GroupPlan> window = new PhysicalWindow<>(windowFrameGroup, null,
                ImmutableList.of(alias), false, logicalProperties, groupPlan);
        GroupExpression groupExpression = new GroupExpression(window);
        new Group(null, groupExpression, null);
        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);
        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(PhysicalProperties.createHash(ImmutableList.of(col1.getExprId()), ShuffleType.REQUIRE).withOrderSpec(
                new OrderSpec(ImmutableList.of(new OrderKey(col1, true, false)))
        )));
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testWindowWithNoPartitionKeyAndOrderKey() {
        SlotReference col2 = new SlotReference("col2", IntegerType.INSTANCE);
        Expression rowNumber = new RowNumber();
        WindowExpression windowExpression = new WindowExpression(rowNumber, ImmutableList.of(),
                ImmutableList.of(new OrderExpression(new OrderKey(col2, true, false))),
                new WindowFrame(FrameUnitsType.RANGE,
                        FrameBoundary.newPrecedingBoundary(), FrameBoundary.newCurrentRowBoundary()));
        Alias alias = new Alias(windowExpression);
        WindowFrameGroup windowFrameGroup = new WindowFrameGroup(alias);
        PhysicalWindow<GroupPlan> window = new PhysicalWindow<>(windowFrameGroup, null,
                ImmutableList.of(alias), false, logicalProperties, groupPlan);
        GroupExpression groupExpression = new GroupExpression(window);
        new Group(null, groupExpression, null);
        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);
        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(PhysicalProperties.GATHER.withOrderSpec(
                new OrderSpec(ImmutableList.of(new OrderKey(col2, true, false)))
        )));
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testWindowWithNoPartitionKeyAndNoOrderKey() {
        Expression rowNumber = new RowNumber();
        WindowExpression windowExpression = new WindowExpression(rowNumber, ImmutableList.of(),
                ImmutableList.of(),
                new WindowFrame(FrameUnitsType.RANGE,
                        FrameBoundary.newPrecedingBoundary(), FrameBoundary.newCurrentRowBoundary()));
        Alias alias = new Alias(windowExpression);
        WindowFrameGroup windowFrameGroup = new WindowFrameGroup(alias);
        PhysicalWindow<GroupPlan> window = new PhysicalWindow<>(windowFrameGroup, null,
                ImmutableList.of(alias), false, logicalProperties, groupPlan);
        GroupExpression groupExpression = new GroupExpression(window);
        new Group(null, groupExpression, null);
        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(null, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);
        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(PhysicalProperties.GATHER));
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testAggregateWithAggShuffleUseParentKeyDisabled() {
        // Create ConnectContext with aggShuffleUseParentKey = false
        ConnectContext testConnectContext = MemoTestUtils.createConnectContext();
        testConnectContext.getSessionVariable().aggShuffleUseParentKey = false;
        testConnectContext.getSessionVariable().setBeNumberForTest(3);

        SlotReference key1 = new SlotReference(new ExprId(0), "col1", IntegerType.INSTANCE, true, ImmutableList.of());
        SlotReference key2 = new SlotReference(new ExprId(1), "col2", IntegerType.INSTANCE, true, ImmutableList.of());
        PhysicalHashAggregate<GroupPlan> aggregate = new PhysicalHashAggregate<>(
                Lists.newArrayList(key1, key2),
                Lists.newArrayList(key1, key2),
                new AggregateParam(AggPhase.GLOBAL, AggMode.BUFFER_TO_RESULT),
                true,
                logicalProperties,
                false,
                groupPlan
        );
        GroupExpression groupExpression = new GroupExpression(aggregate);
        new Group(null, groupExpression, null);

        // Create a parent hash distribution with key1 only
        PhysicalProperties parentProperties = PhysicalProperties.createHash(
                Lists.newArrayList(key1.getExprId()), ShuffleType.REQUIRE);

        Mockito.when(jobContext.getRequiredProperties()).thenReturn(parentProperties);

        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(testConnectContext, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);

        // When aggShuffleUseParentKey is false, should only use all groupByExpressions (key1, key2)
        // and not use parent key (key1) separately
        List<List<PhysicalProperties>> expected = Lists.newArrayList();
        expected.add(Lists.newArrayList(PhysicalProperties.createHash(
                Lists.newArrayList(key1.getExprId(), key2.getExprId()), ShuffleType.REQUIRE)));
        Assertions.assertEquals(1, actual.size());
        Assertions.assertEquals(expected, actual);
    }

    @Test
    void testAggregateWithAggShuffleUseParentKeyEnabled() {
        // Create ConnectContext with aggShuffleUseParentKey = true (default value)
        ConnectContext testConnectContext = MemoTestUtils.createConnectContext();
        testConnectContext.getSessionVariable().aggShuffleUseParentKey = true;
        testConnectContext.getSessionVariable().setBeNumberForTest(3);

        SlotReference key1 = new SlotReference(new ExprId(0), "col1", IntegerType.INSTANCE, true, ImmutableList.of());
        SlotReference key2 = new SlotReference(new ExprId(1), "col2", IntegerType.INSTANCE, true, ImmutableList.of());
        PhysicalHashAggregate<GroupPlan> aggregate = new PhysicalHashAggregate<>(
                Lists.newArrayList(key1, key2),
                Lists.newArrayList(key1, key2),
                new AggregateParam(AggPhase.GLOBAL, AggMode.BUFFER_TO_RESULT),
                true,
                logicalProperties,
                false,
                groupPlan
        );
        GroupExpression groupExpression = new GroupExpression(aggregate) {
            @Override
            public org.apache.doris.statistics.model.Statistics childStatistics(int idx) {
                return null;
            }
        };
        new Group(null, groupExpression, null);

        // Create a parent hash distribution with key1 only
        PhysicalProperties parentProperties = PhysicalProperties.createHash(
                Lists.newArrayList(key1.getExprId()), ShuffleType.REQUIRE);

        Mockito.when(jobContext.getRequiredProperties()).thenReturn(parentProperties);

        RequestPropertyDeriver requestPropertyDeriver = new RequestPropertyDeriver(testConnectContext, jobContext);
        List<List<PhysicalProperties>> actual
                = requestPropertyDeriver.getRequestChildrenPropertyList(groupExpression);

        // When aggShuffleUseParentKey is true, shouldUseParent may return true
        // If shouldUseParent returns true, it will add parent key (key1) first, then all groupByExpressions (key1, key2)
        Assertions.assertEquals(2, actual.size(), "Should have at least one property request");
        PhysicalProperties parentProp = PhysicalProperties.createHash(
                Lists.newArrayList(key1.getExprId()), ShuffleType.REQUIRE);
        PhysicalProperties aggProp = PhysicalProperties.createHash(
                Lists.newArrayList(key1.getExprId(), key2.getExprId()), ShuffleType.REQUIRE);
        Assertions.assertTrue(actual.contains(ImmutableList.of(aggProp)) && actual.contains(ImmutableList.of(parentProp)));
    }
}
