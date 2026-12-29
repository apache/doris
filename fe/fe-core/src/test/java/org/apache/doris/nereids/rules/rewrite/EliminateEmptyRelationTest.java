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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.common.Pair;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.AssertNumRowsElement;
import org.apache.doris.nereids.trees.expressions.AssertNumRowsElement.Assertion;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.AssertTrue;
import org.apache.doris.nereids.trees.expressions.functions.window.RowNumber;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalAssertNumRows;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.logical.LogicalCTEProducer;
import org.apache.doris.nereids.trees.plans.logical.LogicalEmptyRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPartitionTopN;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.util.LogicalPlanBuilder;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Tests for {@link EliminateEmptyRelation}.
 */
class EliminateEmptyRelationTest implements MemoPatternMatchSupported {
    private static final LogicalOlapScan scan1 = PlanConstructor.newLogicalOlapScan(0, "t1", 0);

    @Test
    void testWindowAndPartitionTopNOnEmptyRelation() {
        LogicalEmptyRelation empty = emptyRelation();
        WindowExpression rank = new WindowExpression(new RowNumber(),
                ImmutableList.of(empty.getOutput().get(0)), ImmutableList.of());
        LogicalWindow<?> window = new LogicalWindow<>(ImmutableList.of(new Alias(rank, "rank")),
                new LogicalPartitionTopN<>(rank, false, 1, empty));

        Plan rewritten = eliminateEmptyRelation(window);
        Assertions.assertInstanceOf(LogicalEmptyRelation.class, rewritten);
        Assertions.assertEquals(window.getOutput(), rewritten.getOutput());
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"LEFT_ANTI_JOIN", "RIGHT_ANTI_JOIN"})
    void testAntiJoinWithEmptyOutputSide(JoinType joinType) {
        LogicalPlan join = antiJoin(joinType, emptyRelation(), scan1);
        Plan rewritten = eliminateEmptyRelation(join);
        Assertions.assertInstanceOf(LogicalEmptyRelation.class, rewritten);
        Assertions.assertEquals(join.getOutput(), rewritten.getOutput());
        for (int i = 0; i < join.getOutput().size(); i++) {
            Assertions.assertEquals(join.getOutput().get(i).getDataType(), rewritten.getOutput().get(i).getDataType());
            Assertions.assertEquals(join.getOutput().get(i).nullable(), rewritten.getOutput().get(i).nullable());
        }
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"LEFT_ANTI_JOIN", "RIGHT_ANTI_JOIN"})
    void testAntiJoinWithEmptyOtherSide(JoinType joinType) {
        Assertions.assertInstanceOf(LogicalJoin.class,
                eliminateEmptyRelation(antiJoin(joinType, scan1, emptyRelation())));
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"LEFT_ANTI_JOIN", "RIGHT_ANTI_JOIN"})
    void testAntiJoinWithBothSidesEmpty(JoinType joinType) {
        LogicalPlan join = antiJoin(joinType, emptyRelation(), emptyRelation());
        Plan rewritten = eliminateEmptyRelation(join);
        Assertions.assertInstanceOf(LogicalEmptyRelation.class, rewritten);
        Assertions.assertEquals(join.getOutput(), rewritten.getOutput());
    }

    @Test
    void testEmptyAntiMarkJoinNotEliminated() {
        LogicalPlan join = new LogicalPlanBuilder(emptyRelation())
                .markJoin(scan1, JoinType.LEFT_ANTI_JOIN, Pair.of(0, 0)).build();
        Assertions.assertInstanceOf(LogicalJoin.class, eliminateEmptyRelation(join));
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"LEFT_ANTI_JOIN", "RIGHT_ANTI_JOIN"})
    void testEmptyAntiJoinPreservesNestedAssertNumRows(JoinType joinType) {
        LogicalPlan checked = new LogicalPlanBuilder(new LogicalAssertNumRows<>(
                new AssertNumRowsElement(1, "", Assertion.EQ), scan1)).projectAll().build();
        Assertions.assertInstanceOf(LogicalJoin.class,
                eliminateEmptyRelation(antiJoin(joinType, emptyRelation(), checked)));
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"LEFT_ANTI_JOIN", "RIGHT_ANTI_JOIN"})
    void testEmptyAntiJoinPreservesNonMovableProject(JoinType joinType) {
        LogicalPlan checked = new LogicalPlanBuilder(scan1).projectExprs(ImmutableList.of(
                new Alias(new AssertTrue(BooleanLiteral.FALSE, new VarcharLiteral("must fail"))))).build();
        Assertions.assertInstanceOf(LogicalJoin.class,
                eliminateEmptyRelation(antiJoin(joinType, emptyRelation(), checked)));
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"LEFT_ANTI_JOIN", "RIGHT_ANTI_JOIN"})
    void testEmptyAntiJoinPreservesNonMovableCondition(JoinType joinType) {
        LogicalPlan join = antiJoin(joinType, emptyRelation(), scan1);
        LogicalPlan checked = new LogicalPlanBuilder((LogicalPlan) join.child(0))
                .join((LogicalPlan) join.child(1), joinType, ImmutableList.of(), ImmutableList.of(
                        new AssertTrue(BooleanLiteral.FALSE, new VarcharLiteral("must fail")))).build();
        Assertions.assertInstanceOf(LogicalJoin.class, eliminateEmptyRelation(checked));
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"LEFT_ANTI_JOIN", "RIGHT_ANTI_JOIN"})
    void testEmptyAntiJoinPreservesCteNonMovableProject(JoinType joinType) {
        ConnectContext context = MemoTestUtils.createStatementContext("").getConnectContext();
        LogicalPlan checked = new LogicalPlanBuilder(scan1).projectExprs(ImmutableList.of(
                new Alias(new AssertTrue(BooleanLiteral.FALSE, new VarcharLiteral("must fail"))))).build();
        LogicalPlan join = antiJoin(joinType, emptyRelation(), cteConsumer(context, checked));
        Assertions.assertInstanceOf(LogicalJoin.class, eliminateEmptyRelation(context, join));
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"LEFT_ANTI_JOIN", "RIGHT_ANTI_JOIN"})
    void testEmptyAntiJoinPreservesCteAssertNumRows(JoinType joinType) {
        ConnectContext context = MemoTestUtils.createStatementContext("").getConnectContext();
        LogicalPlan checked = new LogicalAssertNumRows<>(new AssertNumRowsElement(1, "", Assertion.EQ), scan1);
        LogicalPlan join = antiJoin(joinType, emptyRelation(), cteConsumer(context, checked));
        Assertions.assertInstanceOf(LogicalJoin.class, eliminateEmptyRelation(context, join));
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"LEFT_ANTI_JOIN", "RIGHT_ANTI_JOIN"})
    void testEmptyAntiJoinPreservesNestedCteChecks(JoinType joinType) {
        ConnectContext context = MemoTestUtils.createStatementContext("").getConnectContext();
        LogicalPlan checked = new LogicalPlanBuilder(scan1).projectExprs(ImmutableList.of(
                new Alias(new AssertTrue(BooleanLiteral.FALSE, new VarcharLiteral("must fail"))))).build();
        LogicalPlan outer = new LogicalPlanBuilder(cteConsumer(context, checked)).projectAll().build();
        LogicalPlan join = antiJoin(joinType, emptyRelation(), cteConsumer(context, outer));
        Assertions.assertInstanceOf(LogicalJoin.class, eliminateEmptyRelation(context, join));
    }

    @ParameterizedTest
    @EnumSource(value = JoinType.class, names = {"LEFT_ANTI_JOIN", "RIGHT_ANTI_JOIN"})
    void testEmptyAntiJoinEliminatesPureCte(JoinType joinType) {
        ConnectContext context = MemoTestUtils.createStatementContext("").getConnectContext();
        LogicalCTEConsumer first = cteConsumer(context, scan1);
        LogicalCTEConsumer second = new LogicalCTEConsumer(PlanConstructor.getNextRelationId(), first.getCteId(),
                "c", context.getStatementContext().getCteProducerByCteId(first.getCteId()));
        LogicalPlan other = new LogicalPlanBuilder(first).joinEmptyOn(second, JoinType.CROSS_JOIN).build();
        Assertions.assertInstanceOf(LogicalEmptyRelation.class,
                eliminateEmptyRelation(context, antiJoin(joinType, emptyRelation(), other)));
    }

    @Test
    void testEmptyAntiJoinPropagatesThroughProjectAndNestedUnion() {
        LogicalPlan left = new LogicalPlanBuilder(antiJoin(JoinType.LEFT_ANTI_JOIN, emptyRelation(), scan1))
                .projectAll().build();
        LogicalPlan right = antiJoin(JoinType.RIGHT_ANTI_JOIN, emptyRelation(),
                PlanConstructor.newLogicalOlapScan(1, "t2", 0));
        LogicalPlan nested = union(left, right);
        LogicalPlan root = union(nested, antiJoin(JoinType.LEFT_ANTI_JOIN, emptyRelation(),
                PlanConstructor.newLogicalOlapScan(2, "t3", 0)));
        Plan rewritten = eliminateEmptyRelation(root);
        Assertions.assertInstanceOf(LogicalEmptyRelation.class, rewritten);
        Assertions.assertEquals(root.getOutput(), rewritten.getOutput());
    }

    private LogicalEmptyRelation emptyRelation() {
        return new LogicalEmptyRelation(PlanConstructor.getNextRelationId(), ImmutableList.of(
                new SlotReference("k", IntegerType.INSTANCE, false),
                new SlotReference("v", StringType.INSTANCE, true)));
    }

    private LogicalPlan antiJoin(JoinType joinType, LogicalPlan outputSide, LogicalPlan otherSide) {
        if (joinType == JoinType.LEFT_ANTI_JOIN) {
            return new LogicalPlanBuilder(outputSide).joinEmptyOn(otherSide, joinType).build();
        }
        return new LogicalPlanBuilder(otherSide).joinEmptyOn(outputSide, joinType).build();
    }

    private LogicalUnion union(LogicalPlan left, LogicalPlan right) {
        return new LogicalUnion(Qualifier.ALL, new ArrayList<>(left.getOutput()),
                ImmutableList.of(left.getOutput().stream().map(SlotReference.class::cast).collect(Collectors.toList()),
                        right.getOutput().stream().map(SlotReference.class::cast).collect(Collectors.toList())),
                ImmutableList.of(), false, ImmutableList.of(left, right));
    }

    private Plan eliminateEmptyRelation(LogicalPlan plan) {
        return PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyBottomUp(new EliminateEmptyRelation()).getPlan();
    }

    private Plan eliminateEmptyRelation(ConnectContext context, LogicalPlan plan) {
        return PlanChecker.from(MemoTestUtils.createCascadesContext(context.getStatementContext(), plan))
                .applyBottomUp(new EliminateEmptyRelation()).getPlan();
    }

    private LogicalCTEConsumer cteConsumer(ConnectContext context, LogicalPlan body) {
        CTEId cteId = context.getStatementContext().getNextCTEId();
        LogicalCTEProducer<LogicalPlan> producer = new LogicalCTEProducer<>(cteId, body);
        context.getStatementContext().setCteProducer(cteId, producer);
        return new LogicalCTEConsumer(PlanConstructor.getNextRelationId(), cteId, "c", producer);
    }

    @Test
    void testEliminateUnionEmptyChild() {
        List<SlotReference> emptyOutput = new ArrayList<>();
        emptyOutput.add(new SlotReference("k", IntegerType.INSTANCE));
        emptyOutput.add(new SlotReference("v", StringType.INSTANCE));
        LogicalEmptyRelation emptyRelation = new LogicalEmptyRelation(new RelationId(1000), emptyOutput);

        List<Plan> children = new ArrayList<>();
        children.add(scan1);
        children.add(emptyRelation);

        List<Slot> scan1Output = scan1.getOutput();

        List<NamedExpression> unionOutput = new ArrayList<>();
        unionOutput.add(scan1Output.get(1));
        unionOutput.add(scan1Output.get(0));

        List<List<SlotReference>> regularOutput = new ArrayList<>();
        regularOutput.add(Lists.newArrayList((SlotReference) scan1Output.get(1), (SlotReference) scan1Output.get(0)));
        regularOutput.add(Lists.newArrayList(emptyOutput.get(1), emptyOutput.get(0)));

        List<List<NamedExpression>> constantExprsList = new ArrayList<>();
        LogicalPlan union = new LogicalUnion(Qualifier.ALL, unionOutput, regularOutput, constantExprsList,
                false, children);

        PlanChecker checker = PlanChecker.from(MemoTestUtils.createConnectContext(), union)
                .applyTopDown(new EliminateEmptyRelation());
        Plan plan = checker.getPlan();
        System.out.println(plan.treeString());
        /*
         * LogicalProject[16] ( distinct=false, projects=[name#10003 AS `name`#10003, id#10002 AS `id`#10002] )
         * +--LogicalOlapScan ( qualified=db.t1, indexName=<index_not_selected>, selectedIndexId=-1, preAgg=UNSET, operativeCol=[] )
         */
        //make sure project matches output column to the correct child output column
        checker.matches(logicalProject().when(project -> {
            NamedExpression name = project.getProjects().get(0);
            Assertions.assertEquals("name", name.getName());
            Assertions.assertInstanceOf(SlotReference.class, name.child(0));
            Assertions.assertEquals("name", name.child(0).getExpressionName());
            return true;
        }));
    }

    @Test
    void testJoinOnEmptyWithAssertNumRowsNotEliminated() {
        // CrossJoin(LogicalAssertNumRows(oneRow), EmptyRelation). The empty side means the join result is empty,
        // but the left subtree contains a scalar cardinality check that must still run, so the join must not be
        // replaced with an empty relation.
        Plan oneRowRelation = new LogicalPlanBuilder(scan1).limit(1).build();
        AssertNumRowsElement assertElement = new AssertNumRowsElement(1, "", Assertion.EQ);
        LogicalAssertNumRows<Plan> assertNumRows = new LogicalAssertNumRows<>(assertElement, oneRowRelation);

        List<SlotReference> emptyOutput = new ArrayList<>();
        emptyOutput.add(new SlotReference("k2", IntegerType.INSTANCE));
        LogicalEmptyRelation emptyRelation = new LogicalEmptyRelation(new RelationId(1000), emptyOutput);

        LogicalPlan join = new LogicalPlanBuilder(assertNumRows)
                .joinEmptyOn(emptyRelation, JoinType.CROSS_JOIN)
                .build();

        Plan plan = PlanChecker.from(MemoTestUtils.createConnectContext(), join)
                .applyTopDown(new EliminateEmptyRelation())
                .getPlan();
        System.out.println(plan.treeString());
        Assertions.assertTrue(plan instanceof LogicalJoin,
                () -> "join with LogicalAssertNumRows subtree should not be eliminated, but got: " + plan.treeString());
    }

    @Test
    void testJoinOnEmptyWithoutSideEffectEliminated() {
        // CrossJoin(scan, EmptyRelation) with no side-effecting check in the subtree: safe to replace with empty.
        List<SlotReference> emptyOutput = new ArrayList<>();
        emptyOutput.add(new SlotReference("k2", IntegerType.INSTANCE));
        LogicalEmptyRelation emptyRelation = new LogicalEmptyRelation(new RelationId(1000), emptyOutput);

        LogicalPlan join = new LogicalPlanBuilder(scan1)
                .joinEmptyOn(emptyRelation, JoinType.CROSS_JOIN)
                .build();

        Plan plan = PlanChecker.from(MemoTestUtils.createConnectContext(), join)
                .applyTopDown(new EliminateEmptyRelation())
                .getPlan();
        System.out.println(plan.treeString());
        Assertions.assertTrue(plan instanceof LogicalEmptyRelation,
                () -> "join without side effect should be eliminated, but got: " + plan.treeString());
    }
}
