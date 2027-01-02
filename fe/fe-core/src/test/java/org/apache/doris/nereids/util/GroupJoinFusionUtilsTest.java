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

package org.apache.doris.nereids.util;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.AggregateExpression;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.SessionVarGuardExpr;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateParam;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Random;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.algebra.Aggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashAggregate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalHashJoin;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalProject;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

class GroupJoinFusionUtilsTest {

    @Test
    void testCrossSideAggregationEligibleWithoutImplementationSelection() {
        SlotReference leftKey = new SlotReference("left_key", IntegerType.INSTANCE);
        SlotReference rightKey = new SlotReference("right_key", IntegerType.INSTANCE);
        SlotReference leftValue = new SlotReference("left_value", IntegerType.INSTANCE);
        SlotReference rightValue = new SlotReference("right_value", IntegerType.INSTANCE);
        PhysicalPlan left = Mockito.mock(PhysicalPlan.class);
        PhysicalPlan right = Mockito.mock(PhysicalPlan.class);
        Mockito.when(left.getOutputSet()).thenReturn(Set.of(leftKey, leftValue));
        Mockito.when(right.getOutputSet()).thenReturn(Set.of(rightKey, rightValue));
        PhysicalHashJoin<?, ?> join = Mockito.mock(PhysicalHashJoin.class);
        Mockito.doReturn(left).when(join).left();
        Mockito.doReturn(right).when(join).right();
        Mockito.when(join.getJoinType()).thenReturn(JoinType.INNER_JOIN);
        Mockito.when(join.getOtherJoinConjuncts()).thenReturn(List.of());
        EqualTo conjunct = new EqualTo(leftKey, rightKey);
        Mockito.when(join.getHashJoinConjuncts()).thenReturn(List.of(conjunct));
        AggregateExpression sum = new AggregateExpression(
                new Sum(new Add(leftValue, rightValue)), AggregateParam.GLOBAL_RESULT);
        PhysicalHashAggregate<?> aggregate = Mockito.mock(PhysicalHashAggregate.class);
        Mockito.when(aggregate.getAggregateParam()).thenReturn(AggregateParam.GLOBAL_RESULT);
        Mockito.when(aggregate.getGroupByExpressions()).thenReturn(List.of(leftKey));
        Mockito.when(aggregate.getOutputExpressions()).thenReturn(List.of(leftKey, new Alias(sum, "sum")));
        Mockito.when(aggregate.getInputSlots()).thenReturn(Set.of(leftKey, leftValue, rightValue));

        Assertions.assertEquals(List.of(conjunct),
                GroupJoinFusionUtils.alignedConjunctsForGroupJoin(aggregate, null, join));
        Mockito.when(join.getFilterConjuncts()).thenReturn(List.of(conjunct));
        Assertions.assertNull(GroupJoinFusionUtils.alignedConjunctsForGroupJoin(aggregate, null, join));
        Mockito.when(join.getFilterConjuncts()).thenReturn(List.of());
        Mockito.when(join.getJoinType()).thenReturn(JoinType.CROSS_JOIN);
        Assertions.assertNull(GroupJoinFusionUtils.alignedConjunctsForGroupJoin(aggregate, null, join));
        Mockito.when(join.getJoinType()).thenReturn(JoinType.INNER_JOIN);
        Mockito.when(aggregate.getAggregateParam()).thenReturn(AggregateParam.LOCAL_BUFFER);
        Assertions.assertNull(GroupJoinFusionUtils.alignedConjunctsForGroupJoin(aggregate, null, join));
    }

    @Test
    void testUnsupportedKeyTypesFallbackBeforePartitioning() {
        for (DataType type : List.of(FloatType.INSTANCE, DoubleType.INSTANCE,
                ArrayType.of(DoubleType.INSTANCE), VariantType.INSTANCE)) {
            SlotReference leftKey = new SlotReference("left_key", type);
            SlotReference rightKey = new SlotReference("right_key", type);
            SlotReference value = new SlotReference("value", IntegerType.INSTANCE);
            PhysicalPlan left = Mockito.mock(PhysicalPlan.class);
            PhysicalPlan right = Mockito.mock(PhysicalPlan.class);
            Mockito.when(left.getOutputSet()).thenReturn(Set.of(leftKey, value));
            Mockito.when(right.getOutputSet()).thenReturn(Set.of(rightKey));
            PhysicalHashJoin<?, ?> join = Mockito.mock(PhysicalHashJoin.class);
            Mockito.doReturn(left).when(join).left();
            Mockito.doReturn(right).when(join).right();
            Mockito.when(join.getJoinType()).thenReturn(JoinType.INNER_JOIN);
            Mockito.when(join.getHashJoinConjuncts()).thenReturn(List.of(new EqualTo(leftKey, rightKey)));
            PhysicalHashAggregate<?> aggregate = Mockito.mock(PhysicalHashAggregate.class);
            Mockito.when(aggregate.getAggregateParam()).thenReturn(AggregateParam.GLOBAL_RESULT);
            Mockito.when(aggregate.getGroupByExpressions()).thenReturn(List.of(leftKey));
            Mockito.when(aggregate.getOutputExpressions()).thenReturn(List.of(leftKey,
                    new Alias(new AggregateExpression(new Sum(value), AggregateParam.GLOBAL_RESULT), "sum")));
            Mockito.when(aggregate.getInputSlots()).thenReturn(Set.of(leftKey, value));
            Assertions.assertNull(GroupJoinFusionUtils.alignedConjunctsForGroupJoin(aggregate, null, join));
        }
    }

    @Test
    void testJoinProjectInliningPreservesOutputIdentity() {
        SlotReference key = new SlotReference("k", IntegerType.INSTANCE);
        SlotReference left = new SlotReference("left", IntegerType.INSTANCE);
        SlotReference right = new SlotReference("right", IntegerType.INSTANCE);
        Alias computed = new Alias(new Add(left, right), "computed");
        Alias output = new Alias(new Add(computed.toSlot(), left), "result");
        Aggregate<?> aggregate = Mockito.mock(Aggregate.class);
        Mockito.when(aggregate.getGroupByExpressions()).thenReturn(List.of(key));
        Mockito.when(aggregate.getOutputExpressions()).thenReturn(List.of(output));
        AtomicReference<List<NamedExpression>> rewritten = new AtomicReference<>();
        Mockito.when(aggregate.withAggOutput(Mockito.anyList())).thenAnswer(invocation -> {
            rewritten.set(invocation.getArgument(0));
            return aggregate;
        });
        PhysicalProject<?> project = Mockito.mock(PhysicalProject.class);
        Mockito.when(project.getProjects()).thenReturn(List.of(key, left, computed));
        Assertions.assertSame(aggregate, GroupJoinFusionUtils.inlineJoinBasedProject(aggregate, project));
        Alias actual = (Alias) rewritten.get().get(0);
        Assertions.assertEquals(output.getExprId(), actual.getExprId());
        Assertions.assertEquals(new Add(computed.child(), left), actual.child());
        Assertions.assertEquals(Set.of(left, right), actual.getInputSlots());
    }

    @Test
    void testRepeatedSlotInSingleAggregateKeepsProjection() {
        SlotReference key = new SlotReference("k", IntegerType.INSTANCE);
        Alias computed = new Alias(new Add(key, key), "computed");
        Alias output = new Alias(new AggregateExpression(
                new Sum(new Add(computed.toSlot(), computed.toSlot())), AggregateParam.GLOBAL_RESULT), "result");
        Aggregate<?> aggregate = Mockito.mock(Aggregate.class);
        Mockito.when(aggregate.getGroupByExpressions()).thenReturn(List.of(key));
        Mockito.when(aggregate.getOutputExpressions()).thenReturn(List.of(output));
        Mockito.doReturn(aggregate).when(aggregate).withAggOutput(Mockito.anyList());
        PhysicalProject<?> project = Mockito.mock(PhysicalProject.class);
        Mockito.when(project.getProjects()).thenReturn(List.of(key, computed));
        Assertions.assertNull(GroupJoinFusionUtils.inlineJoinBasedProject(aggregate, project));

        Alias literal = new Alias(computed.getExprId(), new IntegerLiteral(1), "constant");
        Mockito.when(project.getProjects()).thenReturn(List.of(key, literal));
        Assertions.assertSame(aggregate, GroupJoinFusionUtils.inlineJoinBasedProject(aggregate, project));
    }

    @Test
    void testSharedCalculationAcrossAliasesBeforeProjectionCse() {
        SlotReference left = new SlotReference("left", IntegerType.INSTANCE);
        SlotReference right = new SlotReference("right", IntegerType.INSTANCE);
        Alias x = new Alias(new Add(left, right), "x");
        Alias y = new Alias(new Add(left, right), "y");
        PhysicalEmptyRelation child = new PhysicalEmptyRelation(new RelationId(1), List.of(left, right), null);
        PhysicalProject<?> project = new PhysicalProject<>(List.of(left, x, y), null, child);
        Aggregate<?> aggregate = Mockito.mock(Aggregate.class);
        Mockito.when(aggregate.getGroupByExpressions()).thenReturn(List.of(left));
        Mockito.when(aggregate.getOutputExpressions()).thenReturn(List.of(
                new Alias(new AggregateExpression(new Sum(x.toSlot()), AggregateParam.GLOBAL_RESULT), "sx"),
                new Alias(new AggregateExpression(new Sum(y.toSlot()), AggregateParam.GLOBAL_RESULT), "sy")));
        Mockito.doReturn(aggregate).when(aggregate).withAggOutput(Mockito.anyList());
        Assertions.assertFalse(project.hasMultiLayerProjection());
        Assertions.assertNull(GroupJoinFusionUtils.inlineJoinBasedProject(aggregate, project));
    }

    @Test
    void testJoinProjectRejectsComputedGroupingAndNestedVolatileExpression() {
        SlotReference key = new SlotReference("k", IntegerType.INSTANCE);
        Alias computed = new Alias(new Add(key, key), "computed");
        Aggregate<?> aggregate = Mockito.mock(Aggregate.class);
        Mockito.when(aggregate.getGroupByExpressions()).thenReturn(List.of(computed.toSlot()));
        PhysicalProject<?> project = Mockito.mock(PhysicalProject.class);
        Mockito.when(project.getProjects()).thenReturn(List.of(computed));
        Assertions.assertNull(GroupJoinFusionUtils.inlineJoinBasedProject(aggregate, project));
        Alias volatileOutput = new Alias(new Add(new Random(), new Random()), "volatile");
        Mockito.when(aggregate.getGroupByExpressions()).thenReturn(List.of(key));
        Mockito.when(project.getProjects()).thenReturn(List.of(key, volatileOutput));
        Assertions.assertNull(GroupJoinFusionUtils.inlineJoinBasedProject(aggregate, project));
        Alias errorCheck = new Alias(
                new AssertTrue(BooleanLiteral.TRUE, new StringLiteral("check")), "checked");
        Mockito.when(project.getProjects()).thenReturn(List.of(key, errorCheck));
        Assertions.assertNull(GroupJoinFusionUtils.inlineJoinBasedProject(aggregate, project));
    }

    @Test
    void testSessionVarGuardExpressionRejectsFusion() {
        SlotReference leftKey = new SlotReference("left_key", IntegerType.INSTANCE);
        SlotReference rightKey = new SlotReference("right_key", IntegerType.INSTANCE);
        SlotReference leftValue = new SlotReference("left_value", IntegerType.INSTANCE);
        PhysicalPlan left = Mockito.mock(PhysicalPlan.class);
        PhysicalPlan right = Mockito.mock(PhysicalPlan.class);
        Mockito.when(left.getOutputSet()).thenReturn(Set.of(leftKey, leftValue));
        Mockito.when(right.getOutputSet()).thenReturn(Set.of(rightKey));
        PhysicalHashJoin<?, ?> join = Mockito.mock(PhysicalHashJoin.class);
        Mockito.doReturn(left).when(join).left();
        Mockito.doReturn(right).when(join).right();
        Mockito.when(join.getJoinType()).thenReturn(JoinType.INNER_JOIN);
        Mockito.when(join.getOtherJoinConjuncts()).thenReturn(List.of());
        EqualTo conjunct = new EqualTo(leftKey, rightKey);
        Mockito.when(join.getHashJoinConjuncts()).thenReturn(List.of(conjunct));
        AggregateExpression sum = new AggregateExpression(
                new Sum(leftValue), AggregateParam.GLOBAL_RESULT);
        PhysicalHashAggregate<?> aggregate = Mockito.mock(PhysicalHashAggregate.class);
        Mockito.when(aggregate.getAggregateParam()).thenReturn(AggregateParam.GLOBAL_RESULT);
        Mockito.when(aggregate.getGroupByExpressions()).thenReturn(List.of(leftKey));
        Mockito.when(aggregate.getInputSlots()).thenReturn(Set.of(leftKey, leftValue));

        // Unguarded aggregate over the join is eligible.
        Mockito.when(aggregate.getOutputExpressions())
                .thenReturn(List.of(leftKey, new Alias(sum, "sum")));
        Assertions.assertEquals(List.of(conjunct),
                GroupJoinFusionUtils.alignedConjunctsForGroupJoin(aggregate, null, join));

        // A view/MV output bound under a different result-affecting session variable (e.g.
        // enable_decimal256) is wrapped in SessionVarGuardExpr. Fusing it would translate the bare
        // aggregate and compute its signature with the caller's variables, so it must stay on the
        // regular HashJoin + Aggregate path.
        SessionVarGuardExpr guarded = new SessionVarGuardExpr(
                sum, Map.of("enable_decimal256", "true"));
        Mockito.when(aggregate.getOutputExpressions())
                .thenReturn(List.of(leftKey, new Alias(guarded, "sum")));
        Assertions.assertNull(
                GroupJoinFusionUtils.alignedConjunctsForGroupJoin(aggregate, null, join));
    }

    @Test
    void testBackendCapabilityGateForMixedVersionCluster() {
        ConnectContext connectContext = Mockito.mock(ConnectContext.class);
        StatementContext statementContext = Mockito.mock(StatementContext.class);
        Mockito.when(connectContext.getStatementContext()).thenReturn(statementContext);
        Env env = Mockito.mock(Env.class);
        Mockito.when(connectContext.getEnv()).thenReturn(env);
        SystemInfoService systemInfoService = Mockito.mock(SystemInfoService.class);
        Mockito.when(env.getClusterInfo()).thenReturn(systemInfoService);
        Mockito.when(systemInfoService.getAllBackendByCurrentCluster(true)).thenReturn(List.of(1L));
        Backend backend = Mockito.mock(Backend.class);
        Mockito.when(systemInfoService.getBackend(1L)).thenReturn(backend);
        Mockito.when(statementContext.hasBeExecVersion()).thenReturn(true);

        // Backends with unified nullable aggregation can still predate GROUP_JOIN_NODE.
        Mockito.when(statementContext.getBeExecVersion())
                .thenReturn(Config.UNIFIED_NULLABLE_AGGREGATION_MIN_BE_EXEC_VERSION);
        Assertions.assertFalse(GroupJoinFusionUtils.isSupportedByCluster(connectContext));

        // New enough exec version and only upgraded backends.
        Mockito.when(statementContext.getBeExecVersion())
                .thenReturn(Config.GROUP_JOIN_MIN_BE_EXEC_VERSION);
        Mockito.when(backend.isSmoothUpgradeSrc()).thenReturn(false);
        Assertions.assertTrue(GroupJoinFusionUtils.isSupportedByCluster(connectContext));

        // A smooth-upgrade source is the old process of a same-node blue/green upgrade: it is
        // still query-eligible although the cluster exec version already moved on.
        Mockito.when(backend.isSmoothUpgradeSrc()).thenReturn(true);
        Assertions.assertFalse(GroupJoinFusionUtils.isSupportedByCluster(connectContext));
    }
}
