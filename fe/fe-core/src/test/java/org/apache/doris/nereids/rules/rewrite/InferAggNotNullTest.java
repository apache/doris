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

import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.Type;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.jobs.rewrite.TopDownVisitorRewriteJob;
import org.apache.doris.nereids.rules.FilteredRules;
import org.apache.doris.nereids.rules.Rule;
import org.apache.doris.nereids.trees.expressions.Add;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.Multiply;
import org.apache.doris.nereids.trees.expressions.Not;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.ArrayAgg;
import org.apache.doris.nereids.trees.expressions.functions.agg.Avg;
import org.apache.doris.nereids.trees.expressions.functions.agg.BitmapAgg;
import org.apache.doris.nereids.trees.expressions.functions.agg.CollectList;
import org.apache.doris.nereids.trees.expressions.functions.agg.Count;
import org.apache.doris.nereids.trees.expressions.functions.agg.CountByEnum;
import org.apache.doris.nereids.trees.expressions.functions.agg.DataSketchesHllUnionAgg;
import org.apache.doris.nereids.trees.expressions.functions.agg.GroupConcat;
import org.apache.doris.nereids.trees.expressions.functions.agg.MapAggV2;
import org.apache.doris.nereids.trees.expressions.functions.agg.Max;
import org.apache.doris.nereids.trees.expressions.functions.agg.Min;
import org.apache.doris.nereids.trees.expressions.functions.agg.NullIgnoringAggregateFunction;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum0;
import org.apache.doris.nereids.trees.expressions.functions.scalar.If;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.util.LogicalPlanBuilder;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanConstructor;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

class InferAggNotNullTest implements MemoPatternMatchSupported {
    private final LogicalOlapScan scan1 = PlanConstructor.newLogicalOlapScan(0, "t1", 0);

    @Test
    void testInferredNotNullGoesIntoItsOwnFilterAboveExistingFilter() {
        LogicalOlapScan scan = newWideNullableScan(2);
        Expression a = scan.getOutput().get(0);
        Expression b = scan.getOutput().get(1);
        Expression existingPredicate = new GreaterThan(a, new IntegerLiteral(0));
        for (boolean generated : ImmutableList.of(false, true)) {
            Expression bNotNull = new Not(new IsNull(b), generated);
            LogicalAggregate<?> aggregate = new LogicalAggregate<>(ImmutableList.of(),
                    ImmutableList.of(new Alias(new Sum(new Multiply(a, b)), "total")),
                    new LogicalFilter<>(ImmutableSet.of(bNotNull, existingPredicate), scan));
            CascadesContext context = MemoTestUtils.createCascadesContext(aggregate);
            Rule rule = new InferAggNotNull().build();

            LogicalAggregate<?> rewritten = (LogicalAggregate<?>) rule.transform(aggregate, context).get(0);
            LogicalFilter<?> filter = (LogicalFilter<?>) rewritten.child();
            Assertions.assertSame(aggregate.child(), filter.child());
            Assertions.assertEquals(ImmutableSet.of(new Not(new IsNull(a), true)), filter.getConjuncts());
            Assertions.assertSame(rewritten, rule.transform(rewritten, context).get(0));
        }
    }

    @Test
    void testInferMultipleInputsWithoutFilter() {
        LogicalOlapScan scan = newWideNullableScan(2);
        Expression a = scan.getOutput().get(0);
        Expression b = scan.getOutput().get(1);
        LogicalAggregate<?> aggregate = new LogicalAggregate<>(ImmutableList.of(),
                ImmutableList.of(new Alias(new Sum(new Multiply(a, b)), "total")), scan);
        CascadesContext context = MemoTestUtils.createCascadesContext(aggregate);
        Rule rule = new InferAggNotNull().build();

        LogicalAggregate<?> rewritten = (LogicalAggregate<?>) rule.transform(aggregate, context).get(0);
        LogicalFilter<?> filter = (LogicalFilter<?>) rewritten.child();
        Assertions.assertSame(scan, filter.child());
        Assertions.assertEquals(ImmutableSet.of(new Not(new IsNull(a), true),
                new Not(new IsNull(b), true)), filter.getConjuncts());
        Assertions.assertSame(rewritten, rule.transform(rewritten, context).get(0));
    }

    @Test
    void testKeepFilterWithAllInferredNotNullPredicates() {
        LogicalOlapScan scan = newWideNullableScan(2);
        Expression a = scan.getOutput().get(0);
        Expression b = scan.getOutput().get(1);
        LogicalAggregate<?> aggregate = new LogicalAggregate<>(ImmutableList.of(),
                ImmutableList.of(new Alias(new Sum(new Multiply(a, b)), "total")),
                new LogicalFilter<>(ImmutableSet.of(new Not(new IsNull(a)), new Not(new IsNull(b))), scan));
        CascadesContext context = MemoTestUtils.createCascadesContext(aggregate);

        Assertions.assertSame(aggregate, new InferAggNotNull().build().transform(aggregate, context).get(0));
    }

    @Test
    void testInferAfterEliminateAggCaseWhenIntoItsOwnFilter() {
        LogicalOlapScan scan = newWideNullableScan(2);
        Expression a = scan.getOutput().get(0);
        Expression b = scan.getOutput().get(1);
        Expression bNotNull = new Not(new IsNull(b));
        If conditional = new If(bNotNull, new Multiply(a, b), new NullLiteral(IntegerType.INSTANCE));
        LogicalAggregate<?> aggregate = new LogicalAggregate<>(ImmutableList.of(),
                ImmutableList.of(new Alias(new Sum(conditional), "total")), scan);
        CascadesContext context = MemoTestUtils.createCascadesContext(aggregate);
        Rule eliminateCase = new EliminateAggCaseWhen().build();
        Rule inferNotNull = new InferAggNotNull().build();

        // Check one rewrite first so a regression fails without entering an unbounded visitor loop.
        LogicalAggregate<?> withoutCase = (LogicalAggregate<?>) eliminateCase.transform(aggregate, context).get(0);
        LogicalAggregate<?> rewritten = (LogicalAggregate<?>) inferNotNull.transform(withoutCase, context).get(0);
        LogicalFilter<?> filter = (LogicalFilter<?>) rewritten.child();
        Assertions.assertSame(withoutCase.child(), filter.child());
        Assertions.assertEquals(ImmutableSet.of(new Not(new IsNull(a), true)), filter.getConjuncts());
        LogicalFilter<?> caseFilter = (LogicalFilter<?>) filter.child();
        Assertions.assertSame(scan, caseFilter.child());
        Assertions.assertEquals(ImmutableSet.of(bNotNull), caseFilter.getConjuncts());
        Assertions.assertSame(rewritten, inferNotNull.transform(rewritten, context).get(0));

        new TopDownVisitorRewriteJob(new FilteredRules(ImmutableList.of(eliminateCase, inferNotNull)), plan -> true)
                .execute(context.getCurrentJobContext());
        Assertions.assertTrue(rewritten.deepEquals(context.getRewritePlan()));
    }

    @Test
    void testInfer() {
        LogicalPlan plan = new LogicalPlanBuilder(scan1)
                .aggGroupUsingIndex(ImmutableList.of(),
                        ImmutableList.of(new Alias(new Count(true, scan1.getOutput().get(1)), "dnt")))
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyTopDown(new InferAggNotNull())
                .matches(
                        logicalAggregate(
                                logicalFilter().when(filter -> filter.getConjuncts().stream()
                                        .allMatch(e -> ((Not) e).isGeneratedIsNotNull()))
                        )
                );
    }

    @Test
    void testInferDataSketchesHllWithOptionalLgMaxK() {
        Expression sketch = scan1.getOutput().get(1);
        Not isNotNull = new Not(new IsNull(sketch), true);
        for (DataSketchesHllUnionAgg function : ImmutableList.of(
                new DataSketchesHllUnionAgg(sketch),
                new DataSketchesHllUnionAgg(sketch, new IntegerLiteral(8)))) {
            LogicalPlan plan = new LogicalPlanBuilder(scan1)
                    .aggGroupUsingIndex(ImmutableList.of(), ImmutableList.of(new Alias(function, "estimate")))
                    .build();

            PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                    .applyTopDown(new InferAggNotNull())
                    .matches(
                            logicalAggregate(
                                    logicalFilter(logicalOlapScan()).when(filter ->
                                            filter.getConjuncts().equals(ImmutableSet.of(isNotNull)))
                            ).when(agg -> agg.getAggregateFunctions().equals(ImmutableSet.of(function)))
                    );
        }
    }

    @Test
    void testNotInferWhenAggregateArgumentReturnsFalseForNullInput() {
        Expression isNotNull = new Not(new IsNull(scan1.getOutput().get(1)));
        LogicalPlan plan = new LogicalPlanBuilder(scan1)
                .aggGroupUsingIndex(ImmutableList.of(),
                        ImmutableList.of(new Alias(new Count(false, isNotNull), "cnt")))
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyTopDown(new InferAggNotNull())
                .matches(
                        logicalAggregate(
                                logicalOlapScan()
                        )
                );
    }

    @Test
    void testInferPutsItsNotNullAboveTheFilterThatHoldsTheOther() {
        // The filter under the aggregate already holds the not-null of c0. The not-null of c1 goes into a
        // filter of its own on top, and the filter below stays as it was written.
        LogicalOlapScan scan = newWideNullableScan(2);
        Expression c0 = scan.getOutput().get(0);
        Expression c1 = scan.getOutput().get(1);
        Expression written = new Not(new IsNull(c0));
        Expression generated = new Not(new IsNull(c1), true);
        LogicalPlan plan = new LogicalPlanBuilder(scan)
                .filter(written)
                .aggGroupUsingIndex(ImmutableList.of(),
                        ImmutableList.of(new Alias(new Sum(new Add(c0, c1)), "s")))
                .build();
        CascadesContext cascadesContext = MemoTestUtils.createCascadesContext(
                MemoTestUtils.createConnectContext(), plan);
        Rule rule = new InferAggNotNull().build();
        Assertions.assertTrue(rule.getPattern().matchPlanTree(plan));

        // One application at a time: run to a fixpoint, a rule that does not converge would not fail this
        // test, it would hang it.
        Plan once = rule.transform(plan, cascadesContext).get(0);
        Assertions.assertTrue(once.child(0) instanceof LogicalFilter, once.treeString());
        LogicalFilter<?> onTop = (LogicalFilter<?>) once.child(0);
        Assertions.assertEquals(ImmutableSet.of(generated), onTop.getConjuncts());
        Assertions.assertTrue(onTop.child() instanceof LogicalFilter, once.treeString());
        Assertions.assertEquals(ImmutableSet.of(written), ((LogicalFilter<?>) onTop.child()).getConjuncts());

        // The second application reads both filters and has nothing to add. Reading only the filter on top,
        // it generated the not-null of c0 again, then that of c1, and so on without end.
        Assertions.assertSame(once, rule.transform(once, cascadesContext).get(0));
    }

    @Test
    void testFilterUnderTheAggregateStillInfersItsOwnNotNulls() {
        // sum(c2) over filter(c0 + c1 > 0). The not-null of c2 that this rule generates must stay out of the
        // filter below: InferFilterNotNull skips a filter that holds a generated not-null, and the not-nulls
        // of c0 and c1 that it infers from the condition are what lets an outer join below become an inner one.
        LogicalOlapScan scan = newWideNullableScan(3);
        Expression c0 = scan.getOutput().get(0);
        Expression c1 = scan.getOutput().get(1);
        Expression c2 = scan.getOutput().get(2);
        Expression condition = new GreaterThan(new Add(c0, c1), new IntegerLiteral(0));
        LogicalPlan plan = new LogicalPlanBuilder(scan)
                .filter(condition)
                .aggGroupUsingIndex(ImmutableList.of(), ImmutableList.of(new Alias(new Sum(c2), "s")))
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyTopDown(new InferAggNotNull(), new InferFilterNotNull())
                .matches(
                        logicalAggregate(
                                logicalFilter(
                                        logicalFilter(logicalOlapScan()).when(below ->
                                                below.getConjuncts().equals(ImmutableSet.of(condition,
                                                        new Not(new IsNull(c0), true),
                                                        new Not(new IsNull(c1), true))))
                                ).when(onTop ->
                                        onTop.getConjuncts().equals(ImmutableSet.of(new Not(new IsNull(c2), true))))
                        )
                );
    }

    @Test
    void testNestedCaseConditionsUnderTheAggregateStillInferTheirNotNulls() {
        // sum(case when c0 + c1 > 0 then case when c2 > 0 then c3 end end). EliminateAggCaseWhen takes one level of
        // the CASE per application. The not-nulls of the outer condition must be inferred too: nothing else reads
        // c0 and c1, and their not-nulls are what lets an outer join below become an inner one.
        LogicalOlapScan scan = newWideNullableScan(4);
        Expression c0 = scan.getOutput().get(0);
        Expression c1 = scan.getOutput().get(1);
        Expression c2 = scan.getOutput().get(2);
        Expression c3 = scan.getOutput().get(3);
        Expression outerCondition = new GreaterThan(new Add(c0, c1), new IntegerLiteral(0));
        Expression innerCondition = new GreaterThan(c2, new IntegerLiteral(0));
        If innerCase = new If(innerCondition, c3, new NullLiteral(IntegerType.INSTANCE));
        If outerCase = new If(outerCondition, innerCase, new NullLiteral(IntegerType.INSTANCE));
        LogicalAggregate<?> aggregate = new LogicalAggregate<>(ImmutableList.of(),
                ImmutableList.of(new Alias(new Sum(outerCase), "total")), scan);
        CascadesContext context = MemoTestUtils.createCascadesContext(aggregate);
        Rule eliminateCase = new EliminateAggCaseWhen().build();

        // One application at a time, two levels and then nothing, so a rule that does not converge fails this test
        // instead of hanging it.
        Plan withoutCase = aggregate;
        for (int level = 0; level < 2; level++) {
            Plan next = eliminateCase.transform(withoutCase, context).get(0);
            Assertions.assertNotSame(withoutCase, next, withoutCase.treeString());
            withoutCase = next;
        }
        Assertions.assertSame(withoutCase, eliminateCase.transform(withoutCase, context).get(0),
                withoutCase.treeString());

        // InferAggNotNull and InferFilterNotNull in the order of their batch.
        CascadesContext inferContext = MemoTestUtils.createCascadesContext(withoutCase);
        new TopDownVisitorRewriteJob(new FilteredRules(ImmutableList.of(
                new InferAggNotNull().build(), new InferFilterNotNull().build())), node -> true)
                .execute(inferContext.getCurrentJobContext());
        Plan inferred = inferContext.getRewritePlan();

        Set<Expression> notNulls = ImmutableSet.of(new Not(new IsNull(c0), true), new Not(new IsNull(c1), true),
                new Not(new IsNull(c2), true));
        boolean found = false;
        for (Plan child = inferred.child(0); child instanceof LogicalFilter; child = child.child(0)) {
            found |= ((LogicalFilter<?>) child).getConjuncts().containsAll(notNulls);
        }
        Assertions.assertTrue(found, inferred.treeString());
    }

    @Test
    void testInferMultipleAggregateSameInput() {
        LogicalPlan plan = new LogicalPlanBuilder(scan1)
                .aggGroupUsingIndex(ImmutableList.of(),
                        ImmutableList.of(
                                new Alias(new Count(false, scan1.getOutput().get(1)), "count_k"),
                                new Alias(new Avg(scan1.getOutput().get(1)), "avg_k"),
                                new Alias(new Sum(scan1.getOutput().get(1)), "sum_k"),
                                new Alias(new Max(scan1.getOutput().get(1)), "max_k"),
                                new Alias(new Min(scan1.getOutput().get(1)), "min_k")))
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyTopDown(new InferAggNotNull())
                .matches(
                        logicalAggregate(
                                logicalFilter().when(filter -> filter.getConjuncts().size() == 1
                                        && filter.getConjuncts().stream()
                                        .allMatch(e -> ((Not) e).isGeneratedIsNotNull()))
                        )
                );
    }

    @Test
    void testNotInferForNullSensitiveAggregate() {
        LogicalPlan plan = new LogicalPlanBuilder(scan1)
                .aggGroupUsingIndex(ImmutableList.of(),
                        ImmutableList.of(new Alias(new ArrayAgg(scan1.getOutput().get(1)), "values")))
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyTopDown(new InferAggNotNull())
                .matches(
                        logicalAggregate(
                                logicalOlapScan()
                        )
                );
    }

    @Test
    void testAuditedNullInputContractMarkers() {
        Expression key = scan1.getOutput().get(0);
        Expression value = scan1.getOutput().get(1);

        List<AggregateFunction> nullIgnoring = ImmutableList.of(
                new Sum(value),
                new Sum0(value),
                new CollectList(value),
                new BitmapAgg(value));
        nullIgnoring.forEach(function -> Assertions.assertTrue(
                function instanceof NullIgnoringAggregateFunction,
                function.getName() + " must declare the audited null-row contract"));

        // NotNullableAggregateFunction does not imply that NULL argument rows can be removed.
        List<AggregateFunction> withoutClassWideProof = ImmutableList.of(
                new ArrayAgg(value),
                new MapAggV2(key, value),
                new CountByEnum(value),
                new GroupConcat(value));
        withoutClassWideProof.forEach(function -> Assertions.assertFalse(
                function instanceof NullIgnoringAggregateFunction,
                function.getName() + " must remain conservative until every mode is proven"));
    }

    @Test
    void testNullSensitiveAggregateBlocksCommonInference() {
        LogicalPlan plan = new LogicalPlanBuilder(scan1)
                .aggGroupUsingIndex(ImmutableList.of(),
                        ImmutableList.of(
                                new Alias(new Count(false, scan1.getOutput().get(1)), "count_k"),
                                new Alias(new ArrayAgg(scan1.getOutput().get(1)), "values")))
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyTopDown(new InferAggNotNull())
                .matches(
                        logicalAggregate(
                                logicalOlapScan()
                        )
                );
    }

    @Test
    void testNotInferMultipleAggregateDifferentInputs() {
        LogicalPlan plan = new LogicalPlanBuilder(scan1)
                .aggGroupUsingIndex(ImmutableList.of(),
                        ImmutableList.of(
                                new Alias(new Avg(scan1.getOutput().get(1)), "avg_k1"),
                                new Alias(new Sum(scan1.getOutput().get(0)), "sum_k2")))
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyTopDown(new InferAggNotNull())
                .matches(
                        logicalAggregate(
                                logicalOlapScan()
                        )
                );
    }

    @Test
    void testNotInferMultipleAggregateWithCountStar() {
        LogicalPlan plan = new LogicalPlanBuilder(scan1)
                .aggGroupUsingIndex(ImmutableList.of(),
                        ImmutableList.of(
                                new Alias(new Avg(scan1.getOutput().get(1)), "avg_k"),
                                new Alias(new Count(), "count_star")))
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyTopDown(new InferAggNotNull())
                .matches(
                        logicalAggregate(
                                logicalOlapScan()
                        )
                );
    }

    @Test
    void testCountStar() {
        LogicalPlan plan = new LogicalPlanBuilder(scan1)
                .aggGroupUsingIndex(ImmutableList.of(), ImmutableList.of(new Alias(new Count(), "dnt")))
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyTopDown(new InferAggNotNull())
                .printlnTree()
                .matches(
                        logicalAggregate(
                                logicalOlapScan()
                        )
                );
    }

    @Test
    void testInferPartialWhenArgsExceedSlotLimit() {
        // count(distinct c0..c32) has 33 nullable arguments. inferNotNull merges input slots up to
        // a 32-slot limit, so the first 32 arguments get a generated IS NOT NULL and the 33rd is
        // skipped. This partial-inference path is only reachable after the all-children cheapness
        // gate was removed from InferAggNotNull.
        LogicalOlapScan wideScan = newWideNullableScan(33);
        List<Expression> args = new ArrayList<>(wideScan.getOutput());

        LogicalPlan plan = new LogicalPlanBuilder(wideScan)
                .aggGroupUsingIndex(ImmutableList.of(),
                        ImmutableList.of(new Alias(
                                new Count(true, args.get(0), args.subList(1, 33).toArray(new Expression[0])),
                                "cnt")))
                .build();

        PlanChecker.from(MemoTestUtils.createConnectContext(), plan)
                .applyTopDown(new InferAggNotNull())
                .matches(
                        logicalAggregate(
                                logicalFilter().when(filter -> {
                                    Set<Expression> conjuncts = filter.getConjuncts();
                                    return conjuncts.size() == 32
                                            && conjuncts.stream().allMatch(e -> e instanceof Not
                                                    && ((Not) e).isGeneratedIsNotNull()
                                                    && ((Not) e).child() instanceof IsNull);
                                })
                        )
                );
    }

    @Test
    void testGetAggregateFunctionsStopsAtAggregateFunction() {
        // Use different agg function types for inner (Avg) and outer (Count),
        // so we can verify by instanceof regardless of how the plan builder
        // clones/transforms expressions internally.
        Avg inner = new Avg(scan1.getOutput().get(1));
        Count outer = new Count(false, inner);
        LogicalPlan plan = new LogicalPlanBuilder(scan1)
                .aggGroupUsingIndex(ImmutableList.of(), ImmutableList.of(new Alias(outer, "cnt")))
                .build();

        Set<AggregateFunction> aggregateFunctions = ((LogicalAggregate<?>) plan).getAggregateFunctions();
        System.out.println("aggregateFunctions: " + aggregateFunctions);
        Assertions.assertEquals(1, aggregateFunctions.size());
        Assertions.assertTrue(aggregateFunctions.stream().allMatch(f -> f instanceof Count),
                "should collect only the outer Count, got: " + aggregateFunctions);
    }

    private LogicalOlapScan newWideNullableScan(int columnCount) {
        List<Column> columns = new ArrayList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            columns.add(new Column("c" + i, Type.INT, false, AggregateType.NONE, true, "", ""));
        }
        OlapTable table = new OlapTable(100L, "wide", columns,
                KeysType.DUP_KEYS, new PartitionInfo(), null);
        table.setIndexMeta(-1, "wide", table.getFullSchema(), 0, 0, (short) 0,
                TStorageType.COLUMN, KeysType.DUP_KEYS);
        return new LogicalOlapScan(RelationId.createGenerator().getNextId(), table, ImmutableList.of("db"));
    }
}
