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

package org.apache.doris.nereids.spm;

import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.rules.rewrite.InferPredicates;
import org.apache.doris.nereids.rules.rewrite.PullUpPredicates;
import org.apache.doris.nereids.spm.placeholder.SpmConstList;
import org.apache.doris.nereids.spm.placeholder.SpmConstVar;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.LessThan;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.NullSafeEqual;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Abs;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Random;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TinyIntLiteral;
import org.apache.doris.nereids.trees.plans.JoinType;
import org.apache.doris.nereids.trees.plans.LimitPhase;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation.Qualifier;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalJoin;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalUnion;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanConstructor;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Set;

class SPMCaptureRulesTest {
    private final LogicalOlapScan left = PlanConstructor.newLogicalOlapScan(10, "lhs", 0);
    private final LogicalOlapScan right = PlanConstructor.newLogicalOlapScan(11, "rhs", 0);
    private final Slot a = left.getOutput().get(0);
    private final Slot b = right.getOutput().get(0);
    private final Expression marker = SpmConstVar.of(7, new IntegerLiteral(19));

    @Test
    void fixedNullIgnoresOnlyImplicitConversions() {
        SpmConstVar fixed = SpmConstVar.of(1, new NullLiteral());
        Cast implicit = new Cast(fixed, IntegerType.INSTANCE);
        Assertions.assertTrue(SpmConstVar.isFixedNull(implicit));
        Assertions.assertFalse(SpmConstVar.isFixedNull(new Cast(fixed, IntegerType.INSTANCE, true)));
        Assertions.assertFalse(SpmConstVar.isFixedNull(implicit.withSpmSemanticCast()));
        Assertions.assertFalse(SpmConstVar.isFixedNull(new SpmConstVar(1, new NullLiteral(), true, true)));
        Assertions.assertFalse(SpmConstVar.isFixedNull(marker));
    }

    @Test
    void propagateOnlyConstrainedKeysAndKeepTheDeclaredType() {
        Expression value = new Cast(SpmConstVar.of(5, new TinyIntLiteral((byte) 2)), IntegerType.INSTANCE);
        LogicalFilter<?> filter = new LogicalFilter<>(Set.of(new EqualTo(a, value)), left);
        Slot name = left.getOutput().get(1);
        LogicalAggregate<?> agg = new LogicalAggregate<>(List.of(a, name), List.of(a, name), filter);
        Cast projected = (Cast) SPMCaptureRules.constantGroupKeys(agg).get(a);
        Assertions.assertTrue(projected.isSpmSemanticCast());
        Assertions.assertSame(value.child(0), projected.child());
        Assertions.assertFalse(SPMCaptureRules.groupedByPartition(agg, Set.of(a)));
        Assertions.assertTrue(SPMCaptureRules.groupedByPartition(agg, Set.of(a, name)));
        Assertions.assertFalse(SPMCaptureRules.groupedByPartition(filter, Set.of(a)));
        LogicalJoin<?, ?> outer = new LogicalJoin<>(JoinType.RIGHT_OUTER_JOIN, filter, right, null);
        Assertions.assertTrue(SPMCaptureRules.constantGroupKeys(
                new LogicalAggregate<>(List.of(a, name), List.of(a, name), outer)).isEmpty());
    }

    @Test
    void typeStabilityRequiresAReplayableTarget() {
        Cast implicit = new Cast(marker, IntegerType.INSTANCE);
        Assertions.assertFalse(SPMCaptureRules.isTypeStable(left, marker));
        Assertions.assertFalse(SPMCaptureRules.isTypeStable(left, implicit));
        Assertions.assertFalse(SPMCaptureRules.isTypeStable(left, implicit.withSpmImplicitCoercion()));
        Assertions.assertTrue(SPMCaptureRules.isTypeStable(left, implicit.withSpmSemanticCast()));
        Assertions.assertTrue(SPMCaptureRules.isTypeStable(left, new Cast(marker, IntegerType.INSTANCE, true)));
        Assertions.assertTrue(SPMCaptureRules.isTypeStable(left, new IntegerLiteral(19)));
        Assertions.assertFalse(SPMCaptureRules.isTypeStable(left, new NullLiteral()));
        Assertions.assertFalse(SPMCaptureRules.isTypeStable(left, new Cast(new Add(a, marker),
                IntegerType.INSTANCE, true)));
    }

    @Test
    void traceCastsThroughProjectsForBothJoinAndSetKeys() {
        for (boolean explicit : List.of(false, true)) {
            Alias key = new Alias(new Cast(a, IntegerType.INSTANCE, explicit), "key");
            Plan project = new LogicalProject<>(List.of(key), left);
            Slot slot = key.toSlot();
            EqualTo equality = new EqualTo(slot, b);
            LogicalJoin<?, ?> join = new LogicalJoin<>(JoinType.INNER_JOIN, List.of(equality), project, right, null);
            Assertions.assertEquals(explicit, SPMCaptureRules.stableJoinEqualities(join).contains(equality));
            LogicalUnion union = new LogicalUnion(Qualifier.ALL, List.of(slot),
                    List.of(List.of((SlotReference) slot), List.of((SlotReference) b)),
                    List.of(), false, List.of(project, right));
            Assertions.assertEquals(explicit,
                    SPMCaptureRules.canPushThroughSetOperation(new EqualTo(slot, marker), union));
        }
    }

    @Test
    void setFiltersRequireStableBranchTypes() {
        LogicalUnion union = new LogicalUnion(Qualifier.ALL, List.of(a),
                List.of(List.of((SlotReference) a), List.of((SlotReference) b)),
                List.of(), false, List.of(left, right));
        Expression predicate = new EqualTo(a, marker);
        Assertions.assertTrue(SPMCaptureRules.canPushThroughSetOperation(predicate, union));
        Assertions.assertFalse(SPMCaptureRules.canPushThroughSetOperation(new NullSafeEqual(a, marker), union));
        Expression range = new GreaterThan(a, new Add(marker, marker));
        Assertions.assertTrue(SPMCaptureRules.canPushThroughSetOperation(range, union));
        LogicalUnion mixed = new LogicalUnion(Qualifier.ALL, List.of(a),
                List.of(List.of((SlotReference) a), List.of((SlotReference) right.getOutput().get(1))),
                List.of(), false, List.of(left, right));
        Assertions.assertFalse(SPMCaptureRules.canPushThroughSetOperation(predicate, mixed));
    }

    @Test
    void inferNonNullInputsWithoutFoldingMarkers() {
        CascadesContext context = MemoTestUtils.createCascadesContext(left);
        Expression sum = new Add(b, marker);
        Expression predicate = new LessThan(sum, a);

        Assertions.assertEquals(Set.of(a, b), ExpressionUtils.inferNotNullSlots(Set.of(predicate), context));
        Assertions.assertEquals(Set.of(b), ExpressionUtils.inferNotNullSlots(Set.of(predicate), Set.of(b), context));
        Assertions.assertEquals(Set.of(b), ExpressionUtils.inferNotNullSlots(
                Set.of(new GreaterThan(new Abs(new Cast(b, IntegerType.INSTANCE, true)), marker)), context));
        Assertions.assertSame(marker, sum.child(1));
        Assertions.assertFalse(predicate.foldable());
    }

    @Test
    void nullableAlternativesDoNotImplyNonNullInputs() {
        CascadesContext context = MemoTestUtils.createCascadesContext(left);
        Expression strict = new LessThan(b, marker);
        Expression fallback = SpmConstVar.of(8, new IntegerLiteral(0));
        Assertions.assertTrue(ExpressionUtils.inferNotNullSlots(Set.of(
                new NullSafeEqual(b, marker), new Or(strict, new IsNull(b)),
                new GreaterThan(new Coalesce(b, fallback), marker)), context).isEmpty());
        // A strict sibling still proves its own slot, even if the other argument can replace NULL.
        Expression mixed = new GreaterThan(new Coalesce(b, fallback), a);
        Assertions.assertEquals(Set.of(a), ExpressionUtils.inferNotNullSlots(Set.of(mixed), context));
    }

    @Test
    void falseRejectsAFilterRowButIsNotIgnoredByAnAggregate() {
        CascadesContext context = MemoTestUtils.createCascadesContext(left);
        Expression sum = new Add(a, marker);
        Expression predicate = new Not(new IsNull(sum));
        Assertions.assertEquals(Set.of(a), ExpressionUtils.inferNotNullSlots(Set.of(predicate), context));
        Assertions.assertTrue(ExpressionUtils.inferNotNullForNullIgnoringAggregate(
                Set.of(predicate), context).isEmpty());
        Assertions.assertEquals(Set.of(new Not(new IsNull(a))),
                ExpressionUtils.inferNotNullForNullIgnoringAggregate(Set.of(sum), context));
    }

    private Plan inferDuringCapture(Plan plan) {
        CascadesContext context = MemoTestUtils.createCascadesContext(plan);
        try (MockedStatic<SPMOptimizer> capture = Mockito.mockStatic(SPMOptimizer.class, Mockito.CALLS_REAL_METHODS)) {
            capture.when(SPMOptimizer::isCaptureInProgress).thenReturn(true);
            return new InferPredicates().rewriteRoot(plan, context.getCurrentJobContext());
        }
    }

    @Test
    void propagateOnlyToNonPreservedSideAndKeepMarker() {
        Plan source = new LogicalFilter<>(Set.of(new GreaterThan(marker, a)), left);
        for (JoinType type : List.of(JoinType.INNER_JOIN, JoinType.LEFT_SEMI_JOIN,
                JoinType.LEFT_OUTER_JOIN, JoinType.LEFT_ANTI_JOIN)) {
            Plan join = new LogicalJoin<>(type, List.of(new EqualTo(b, a)), source, right, null);
            Plan rewritten = inferDuringCapture(join);
            Assertions.assertSame(source, rewritten.child(0));
            LogicalFilter<?> filter = (LogicalFilter<?>) rewritten.child(1);
            Assertions.assertTrue(filter.getPredicate().isInferred());
            Assertions.assertInstanceOf(LessThan.class, filter.getPredicate());
            Assertions.assertSame(marker, filter.getPredicate().child(1));
            Assertions.assertEquals(b, filter.getPredicate().child(0));
            Assertions.assertSame(rewritten, inferDuringCapture(rewritten));
        }
        for (JoinType type : List.of(JoinType.RIGHT_OUTER_JOIN, JoinType.RIGHT_ANTI_JOIN,
                JoinType.NULL_AWARE_LEFT_ANTI_JOIN, JoinType.FULL_OUTER_JOIN)) {
            Plan join = new LogicalJoin<>(type, List.of(new EqualTo(a, b)), source, right, null);
            Assertions.assertSame(join, inferDuringCapture(join));
        }
        Expression bound = new Add(marker, SpmConstVar.of(8, new IntegerLiteral(2)));
        Plan upperBound = new LogicalFilter<>(Set.of(new LessThan(a, bound)), left);
        Plan inner = new LogicalJoin<>(JoinType.INNER_JOIN, List.of(new EqualTo(a, b)), upperBound, right, null);
        LogicalFilter<?> derived = (LogicalFilter<?>) inferDuringCapture(inner).child(1);
        Assertions.assertSame(bound, derived.getPredicate().child(1));
        Plan nullSafe = new LogicalJoin<>(JoinType.INNER_JOIN, List.of(new NullSafeEqual(a, b)), source, right, null);
        Assertions.assertSame(nullSafe, inferDuringCapture(nullSafe));
        Plan limited = new LogicalLimit<>(1, 0, LimitPhase.ORIGIN, right);
        Plan capped = new LogicalJoin<>(JoinType.INNER_JOIN, List.of(new EqualTo(a, b)), source, limited, null);
        Assertions.assertSame(capped, inferDuringCapture(capped));
    }

    @Test
    void pullUpNullableConstantsWithoutAssumingTheirValues() {
        Alias x = new Alias(marker, "x");
        Alias random = new Alias(new Random(), "r");
        Plan row = new LogicalOneRowRelation(StatementScopeIdGenerator.newRelationId(), List.of(x, random));
        Plan project = new LogicalProject<>(List.of(x, random), left);
        for (Plan plan : List.of(row, project)) {
            PullUpPredicates pull = new PullUpPredicates(false, MemoTestUtils.createCascadesContext(plan));
            Assertions.assertEquals(Set.of(new NullSafeEqual(x.toSlot(), marker)), plan.accept(pull, null));
        }
        Plan union = new LogicalUnion(Qualifier.ALL, List.of(a), List.of(),
                List.of(List.of(x), List.of(new Alias(new IntegerLiteral(3), "y"))), false, List.of());
        PullUpPredicates pull = new PullUpPredicates(false, MemoTestUtils.createCascadesContext(union));
        Expression values = new InPredicate(a, List.of(marker, new IntegerLiteral(3)));
        Assertions.assertEquals(Set.of(new Or(values, new IsNull(a))), union.accept(pull, null));
    }

    @Test
    void pullUpAggregateBoundAndKeepScalarEmptyInput() {
        Alias max = new Alias(new Max(a), "m");
        Plan filter = new LogicalFilter<>(Set.of(new GreaterThan(a, marker)), left);
        Plan scalar = new LogicalAggregate<>(List.of(), List.of(max), filter);
        PullUpPredicates pull = new PullUpPredicates(false, MemoTestUtils.createCascadesContext(scalar));
        Expression bound = new GreaterThan(max.toSlot(), marker);
        Assertions.assertEquals(Set.of(new Or(bound, new IsNull(max.toSlot()))), scalar.accept(pull, null));

        Plan grouped = new LogicalAggregate<>(List.of(left.getOutput().get(1)), List.of(max), filter);
        Plan join = new LogicalJoin<>(JoinType.INNER_JOIN, List.of(new EqualTo(max.toSlot(), b)), grouped, right, null);
        LogicalFilter<?> pushed = Assertions.assertInstanceOf(LogicalFilter.class, inferDuringCapture(join).child(1));
        Assertions.assertEquals(new GreaterThan(b, marker), pushed.getPredicate());
    }

    @Test
    void propagateWholeInListWithoutChangingItsScalarSemantics() {
        SpmConstList options = SpmConstList.of(9, List.of(new IntegerLiteral(1), new IntegerLiteral(3)));
        Assertions.assertFalse(options.isConstant());
        InPredicate in = new InPredicate(a, List.of(options));
        Plan filter = new LogicalFilter<>(Set.of(in), left);
        Plan join = new LogicalJoin<>(JoinType.INNER_JOIN, List.of(new EqualTo(a, b)), filter, right, null);
        LogicalFilter<?> pushed = Assertions.assertInstanceOf(LogicalFilter.class, inferDuringCapture(join).child(1));
        Assertions.assertEquals(new InPredicate(b, List.of(options)), pushed.getPredicate());
    }
}
